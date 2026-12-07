import { createHash } from "node:crypto"
import { mkdirSync, realpathSync, statSync } from "node:fs"
import { basename, dirname, join, resolve as absPath } from "node:path"
import { openDb, type DB } from "./driver.ts"
import { checkName, foldName } from "./names.ts"
import { initSchema } from "./schema.ts"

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

const workflowsFile = "__sqliteq_workflows.db"
const minHeartbeatMs = 5000

/** One open database file, shared by every Queues in the process that reaches it. */
interface OpenFile {
  key: string // resolved path
  scope: string
  db: DB
  pages: number
  heartbeatMs: number
  refs: number
  handles: Map<string, Queue> // folded queue name -> handle
}

// Keyed by resolved path: every spelling of one file meets one entry.
const registry = new Map<string, OpenFile>()

/**
 * sqliteq:<h>:fifo|prio:<name>, <h> the first 8 hex digits of the SHA-256 of
 * the file's resolved path: the same in every process (and in Go) on the file.
 */
export function queueId(path: string, name: string, priority: boolean): string {
  const h = createHash("sha256").update(path).digest("hex").slice(0, 8)
  return `sqliteq:${h}:${priority ? "prio" : "fifo"}:${foldName(name)}`
}

/** A queue's handle on its table. Phase 0: identity and schema only. */
export class Queue {
  readonly name: string
  readonly priority: boolean
  readonly removeOnComplete: boolean
  #closed = false
  readonly #file: OpenFile

  /** @internal */
  constructor(file: OpenFile, name: string, priority: boolean, removeOnComplete: boolean) {
    this.#file = file
    this.name = name
    this.priority = priority
    this.removeOnComplete = removeOnComplete
    initSchema(file.db, name, priority)
  }

  queueId(): string {
    return queueId(this.#file.key, this.name, this.priority)
  }

  /** "sqliteq:" + the store root. Queues of one root share a workflow store. */
  scopeId(): string {
    return this.#file.scope
  }

  get closed(): boolean {
    return this.#closed
  }

  /** Closes the handle for every holder. The file stays open for its Queues. */
  close(): void {
    this.#closed = true
  }
}

/** A priority queue: lower numbers first, equal priorities in insert order. */
export class PriorityQueue extends Queue {}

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

  newQueue(name: string, options?: QueueOptions): Queue {
    return this.#open(name, false, options)
  }

  newPriorityQueue(name: string, options?: QueueOptions): PriorityQueue {
    return this.#open(name, true, options)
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

// Absolute path with symlinks resolved (the file's own too, once it exists).
// The folder must exist.
function resolvePath(path: string): string {
  const abs = absPath(path)
  try {
    return realpathSync(abs)
  } catch {
    return join(realpathSync(dirname(abs)), basename(abs))
  }
}

function acquire(path: string, root: string, pages: number, heartbeatMs: number): OpenFile {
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
  const file: OpenFile = { key: path, scope, db: openDb(path, pages), pages, heartbeatMs, refs: 1, handles: new Map() }
  registry.set(path, file)
  return file
}

// Drops one reference; the last one closes the handles, the database and the entry.
function release(f: OpenFile): void {
  if (--f.refs > 0) return
  if (registry.get(f.key) === f) registry.delete(f.key)
  for (const h of f.handles.values()) h.close()
  f.db.close()
}

// The handle for name in the file: the open one, or a new one (also when
// the held one was closed, on the same table, as first named).
function openHandle(file: OpenFile, name: string, priority: boolean, removeOnComplete: boolean): Queue {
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
  file.handles.set(key, h)
  return h
}
