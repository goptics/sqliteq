import { randomBytes } from "node:crypto"
import { mkdirSync, realpathSync, statSync } from "node:fs"
import { basename, dirname, join, resolve as absPath } from "node:path"
import { openDb, patiently } from "./driver.ts"
import { drain, type OpenFile } from "./file.ts"
import { checkName, foldName } from "./names.ts"
import { handBack, startLoop, stopLoop, sweep } from "./owner.ts"
import { PriorityQueue, Queue } from "./queue.ts"

export { queueId } from "./names.ts"
export { PriorityQueue, Queue } from "./queue.ts"
export type { Batch, PendingItem } from "./queue.ts"
export { JobEndedError } from "./outcome.ts"
export type { JobOutcome, OutcomeState } from "./outcome.ts"
export { newWorkflowStore, WorkflowStore } from "./workflow.ts"
export type { WorkflowStoreOptions } from "./workflow.ts"

/** Settings shared by every queue of one store. */
export interface StoreOptions {
  /** Keep every queue as a table in one database file at the path. Default: a folder, one file per queue. */
  singleFile?: boolean
  /** WAL size, in 4 KB pages, that triggers a checkpoint. Default 1000, at least 1. */
  checkpointPages?: number
  /** How long this process may go without a heartbeat before others requeue its items. Default 30 000, at least 5 000. */
  heartbeatTimeoutMs?: number
}

export interface QueueOptions {
  /** Delete finished items (default), or keep them with their end as status. */
  removeOnComplete?: boolean
}

/** @internal The folder layout's workflow database. */
export const workflowsFile = "__sqliteq_workflows.db"
const minHeartbeatMs = 5000

// Keyed by resolved path: every spelling of one file meets one entry.
const registry = new Map<string, OpenFile>()

/** A queue manager on one folder (or one file with singleFile). */
export class Queues {
  readonly #root: string
  readonly #single: boolean
  readonly #pages: number
  readonly #heartbeatMs: number
  readonly #files = new Set<OpenFile>()
  #closed = false

  /** @internal Use open(). */
  constructor(root: string, single: boolean, pages: number, heartbeatMs: number) {
    this.#root = root
    this.#single = single
    this.#pages = pages
    this.#heartbeatMs = heartbeatMs
  }

  /** @internal The folder, or the file with singleFile. */
  get root(): string {
    return this.#root
  }

  /** @internal */
  get single(): boolean {
    return this.#single
  }

  /** @internal */
  get pages(): number {
    return this.#pages
  }

  /** @internal */
  get heartbeatMs(): number {
    return this.#heartbeatMs
  }

  /** @internal */
  get closed(): boolean {
    return this.#closed
  }

  newQueue(name: string, options?: QueueOptions): Queue {
    return this.#open(name, false, options)
  }

  newPriorityQueue(name: string, options?: QueueOptions): PriorityQueue {
    return this.#open(name, true, options) as PriorityQueue // openHandle builds one for a priority name
  }

  /** Releases every file this Queues opened; a file closes with its last holder. */
  close(): void {
    if (this.#closed) return
    this.#closed = true
    for (const f of this.#files) release(f)
    this.#files.clear()
  }

  #open(name: string, priority: boolean, options?: QueueOptions): Queue {
    if (this.#closed) throw new Error("sqliteq: queues are closed")
    let path = this.#root
    if (!this.#single) {
      checkName(name)
      path = resolvePath(join(this.#root, foldName(name) + ".db"))
    }
    const held = [...this.#files].find((f) => f.key === path)
    const file = held ?? acquire(path, this.#root, this.#pages, this.#heartbeatMs)
    try {
      const h = openHandle(file, name, priority, options?.removeOnComplete ?? true)
      this.#files.add(file)
      return h
    } catch (err) {
      if (!held) release(file)
      throw err
    }
  }
}

/**
 * Opens a queue manager. By default path is a folder, created if missing,
 * with one <name>.db file per queue. With singleFile, path is one database
 * file with every queue as a table; its folder must exist. Files open on the
 * first newQueue / newPriorityQueue for them.
 */
export function open(path: string, options: StoreOptions = {}): Queues {
  const pages = options.checkpointPages ?? 1000
  const heartbeatMs = options.heartbeatTimeoutMs ?? 30_000
  if (!Number.isInteger(pages) || pages < 1) {
    throw new Error(`sqliteq: checkpoint pages must be at least 1, got ${pages}`)
  }
  if (!(heartbeatMs >= minHeartbeatMs)) {
    throw new Error(`sqliteq: heartbeat timeout must be at least ${minHeartbeatMs}ms, got ${heartbeatMs}ms`)
  }
  const single = options.singleFile ?? false
  return new Queues(layout(path, single), single, pages, heartbeatMs)
}

// Checks path against the chosen layout and returns the store root.
function layout(path: string, single: boolean): string {
  const info = statSync(path, { throwIfNoEntry: false })
  if (single) {
    if (info?.isDirectory()) throw new Error(`sqliteq: ${path} is a folder; singleFile needs a file path`)
    if (basename(path) === workflowsFile) {
      throw new Error(`sqliteq: ${path} is the workflow store's file name; choose another`)
    }
    return resolvePath(path)
  }
  if (info && !info.isDirectory()) {
    throw new Error(`sqliteq: ${path} is a file; pass singleFile to open it as one database`)
  }
  const abs = absPath(path)
  mkdirSync(abs, { recursive: true })
  return realpathSync(abs)
}

/**
 * @internal Absolute path with symlinks resolved (the file's own too, once it
 * exists). The folder must exist.
 */
export function resolvePath(path: string): string {
  const abs = absPath(path)
  try {
    return realpathSync(abs)
  } catch {
    return join(realpathSync(dirname(abs)), basename(abs))
  }
}

/** @internal The registry entry for the resolved path, opened on first use; takes one reference. */
export function acquire(path: string, root: string, pages: number, heartbeatMs: number): OpenFile {
  const scope = "sqliteq:" + root
  const f = registry.get(path)
  if (f) {
    if (f.scope !== scope) throw new Error(`sqliteq: ${path} is already open under scope ${f.scope}, not ${scope}`)
    if (f.pages !== pages) {
      throw new Error(`sqliteq: ${path} is already open with checkpoint pages ${f.pages}, not ${pages}`)
    }
    if (f.heartbeatMs !== heartbeatMs) {
      throw new Error(`sqliteq: ${path} is already open with heartbeat timeout ${f.heartbeatMs}ms, not ${heartbeatMs}ms`)
    }
    f.refs++
    return f
  }
  const file = newFile(path, root, pages, heartbeatMs)
  registry.set(path, file)
  return file
}

/** @internal Every queue handle of the open files of scope in the registry, closed ones too. */
export function scopeHandles(scope: string): Queue[] {
  const out: Queue[] = []
  for (const f of registry.values()) if (f.scope === scope && !f.closed) out.push(...f.handles.values())
  return out
}

/** @internal A file under a new owner id, holding one reference; not in the registry. */
export function newFile(path: string, root: string, pages: number, heartbeatMs: number): OpenFile {
  return {
    key: path,
    scope: "sqliteq:" + root,
    db: openDb(path, pages),
    pages,
    heartbeatMs,
    refs: 1,
    handles: new Map(),
    owner: randomBytes(8).toString("hex"),
    closed: false,
    ops: [],
    flushing: false,
    rounds: 0,
    claimed: false,
    lastBeat: 0,
    seen: false,
    seenMoved: 0,
    recovered: new Set(),
    loop: null,
    sweeping: false,
  }
}

/**
 * @internal Drops one reference; the last one closes the handles, lands the
 * writes queued this turn, stops the sweep, hands this owner's unacked rows
 * back, and closes the database and the entry.
 */
export function release(f: OpenFile): void {
  if (--f.refs > 0) return
  if (registry.get(f.key) === f) registry.delete(f.key)
  if (f.closed) return // closed under it (a test's kill)
  for (const h of f.handles.values()) h.close()
  drain(f) // writes queued this turn still land
  stopLoop(f)
  handBack(f)
  f.closed = true
  f.db.close()
}

/**
 * @internal The handle for name in the file: the open one, or a new one
 * (also when the held one was closed, on the same table, as first named). A
 * table's first open sweeps it before the handle is handed out: rows of dead
 * owners, and processing rows an older version left with no owner, go back
 * to pending. The first table starts the file's sweep loop.
 */
export function openHandle(file: OpenFile, name: string, priority: boolean, removeOnComplete: boolean): Queue {
  const key = foldName(name)
  // Indexes, side tables and triggers are named <name>__sqliteq_*
  if (key.includes("__sqliteq_")) throw new Error(`sqliteq: queue name "${name}" must not contain __sqliteq_`)
  if (key.startsWith("sqlite_")) throw new Error(`sqliteq: queue name "${name}" must not start with sqlite_`)
  const cur = file.handles.get(key)
  if (cur) {
    if (cur.priority !== priority) {
      throw new Error(`sqliteq: "${name}" is already open as a ${cur.priority ? "priority queue" : "queue"}`)
    }
    if (!cur.closed) {
      if (cur.removeOnComplete !== removeOnComplete) {
        throw new Error(`sqliteq: "${name}" is already open with removeOnComplete ${cur.removeOnComplete}`)
      }
      return cur
    }
    name = cur.name
  }
  const h = priority
    ? new PriorityQueue(file, name, true, removeOnComplete)
    : new Queue(file, name, false, removeOnComplete)
  if (!file.recovered.has(key)) {
    let err: Error | null
    try {
      err = patiently(file.db, () => sweep(file, [h], true, false)).err
    } catch (e) {
      err = e as Error
    }
    if (err) {
      h.close()
      throw new Error(`sqliteq: failed to requeue unacknowledged rows: ${err.message}`, { cause: err })
    }
    file.recovered.add(key)
  }
  file.handles.set(key, h)
  startLoop(file)
  return h
}
