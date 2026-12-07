import { existsSync } from "node:fs"
import { join } from "node:path"
import type { StatementSync } from "node:sqlite"
import {
  DepFailedError,
  jsonByteLength,
  lookupWorkflowStore,
  NoResultError,
  registerWorkflowStore,
  ResultTooLargeError,
  ScopeMismatchError,
  unregisterWorkflowStore,
  validTaskName,
  validWorkflowId,
  WorkflowExistsError,
  WorkflowMachine,
  WorkflowNotFoundError,
  type Effect,
  type HostLocal,
  type MachineTask,
  type TaskEnd,
  type TaskPlan,
  type TaskRecord,
  type WorkflowCounter,
  type WorkflowInspector,
  type WorkflowKey,
  type WorkflowKeyLister,
  type WorkflowPlan,
  type WorkflowRecord,
  type WorkflowState,
  type WorkflowStore as StoreContract,
} from "@goptics/varmq"
import { immediate, patiently, retryBusy, type DB } from "./driver.ts"
import { write, type OpenFile } from "./file.ts"
import { text, type OutcomeState } from "./outcome.ts"
import { Queue } from "./queue.ts"
import { acquire, release, resolvePath, scopeHandles, workflowsFile, type Queues } from "./store.ts"
import { tagJobId, type WfTag } from "./tag.ts"

// Workflows (varmq spec/redis-storage.md 6.9 to 6.12) on SQLite, as Go
// sqliteq workflow.go and workflow_finish.go: same tables, statements and
// stored formats, so a Go and a TS store work on one file. Workflows, tasks,
// an outbox and purge intents live in __sqliteq_wf_* tables: in folder layout
// in their own file, <root>/__sqliteq_workflows.db; with singleFile, in the
// store's file. Each end loads the workflow in one write transaction and runs
// VarMQ's WorkflowMachine over it.
//
// Separate files share no transaction, so folder layout pushes what an end
// releases through the outbox: written in the workflow transaction, pushed
// into the queue once per job id, then deleted. The loop pushes leftovers. A
// duplicate push or a redelivered job is safe: the pre-run check (runnable)
// skips a task that already ended. With singleFile the end, the pushes and
// the ack are one transaction.
//
// Every write goes through the file's write(): sync statements in one
// IMMEDIATE transaction per loop turn, busy retried off the event loop (5 s
// budget). Reads are sync. One sync step blocks the event loop for at most
// the 20 ms busy timeout plus the statements of one round.

const defaultResultLimit = 64 << 10
const defaultRetentionMs = 7 * 24 * 3600_000

const wfWorkflows = `"__sqliteq_wf_workflows"`
const wfTasks = `"__sqliteq_wf_tasks"`
const wfOutbox = `"__sqliteq_wf_outbox"`
const wfPurged = `"__sqliteq_wf_purged"`

// How often the loop drops expired workflows.
const sweepWorkflowsEvery = 60_000
// Least time between the sweeps submit starts.
const sweepOnSubmit = 30_000
// Outbox rows one read takes, and the most one drain pushes (a backlog goes on next tick).
const drainBatch = 256
const drainCap = 2048
/** The reason of a task its queue's purge ended. */
export const purgeReason = "queue purged"

// Task time columns (contract v0.9.0), Unix ms, 0 when not reached; added to a table made before them.
const taskTimeCols = ["enqueued_at", "started_at", "finished_at", "undo_enqueued_at", "undo_started_at", "undo_finished_at"]

// How often the loop pushes leftover outbox rows; younger rows are left to
// the writer about to push them.
let recoverEvery = 1000

/** @internal Tests shorten the loop interval; returns the old one. Applies to stores opened after. */
export function setRecoverEvery(ms: number): number {
  const old = recoverEvery
  recoverEvery = ms
  return old
}

export interface WorkflowStoreOptions {
  /** Caps a task result at n bytes (default 64 KiB). A bigger one fails the task with ResultTooLargeError. */
  resultLimit?: number
  /** How long an ended workflow is kept, in ms (default 7 days, at least 1). A running one is kept until it ends. */
  retentionMs?: number
  /** The clock in Unix ms; tests inject a fake. */
  now?: () => number
}

interface Config {
  resultLimit: number
  retentionMs: number
  now: () => number
}

const defaults = (): Config => ({ resultLimit: defaultResultLimit, retentionMs: defaultRetentionMs, now: Date.now })

/** A loaded workflow: the machine over its rows, and what the machine does not keep. */
interface Flow {
  id: string
  m: WorkflowMachine
  created: number
  finished: number
  sizes: Map<string, number> // stored result length per task
}

/** What one task end did to its workflow. */
export interface EndResult {
  gone: boolean // no such workflow (expired): the item settles alone
  skip: boolean // the end names no task of this queue: the item settles alone
  refinish: boolean // the task had ended already: nothing changed
  targets: string[] // refinish: every push-target queue of the workflow
  minSeq: number // first outbox row written, 0 none
  pushed: string[] // singleFile: queues pushed into in the transaction
}

const noEnd = (): EndResult => ({ gone: false, skip: false, refinish: false, targets: [], minSeq: 0, pushed: [] })

interface OutRow {
  queueId: string
  jobId: string
  item: string
  priority: number
}

/** A purged workflow item whose end is still to be applied. seq 0: not stored. */
interface Intent {
  seq: number
  queueId: string
  tag: WfTag
}

type Row = Record<string, unknown>

const encoder = new TextEncoder()
const btoi = (b: boolean): number => (b ? 1 : 0)

function isJson(s: string): boolean {
  try {
    JSON.parse(s)
    return true
  } catch {
    return false
  }
}

const closedError = () => new Error("sqliteq: workflow store is closed")

/**
 * Opens the workflow store of qs and registers it for its scope (VarMQ's
 * registerWorkflowStore), so every queue of the same root can run workflow
 * tasks; a process that only runs workers needs this one call. Folder
 * layout: its own file, __sqliteq_workflows.db in the folder; singleFile:
 * tables of the store's file. A second store for the same root throws
 * ScopeRegisteredError. Sync: creates the tables (waits up to 5 s for a
 * foreign write lock). Leftover outbox rows of an earlier run are pushed in
 * the background (`opened`). Close it before qs.
 */
export function newWorkflowStore(qs: Queues, options: WorkflowStoreOptions = {}): WorkflowStore {
  const cfg = defaults()
  if (options.resultLimit !== undefined) {
    if (!Number.isInteger(options.resultLimit) || options.resultLimit <= 0) {
      throw new Error(`sqliteq: workflow result limit ${options.resultLimit} must be an integer above 0`)
    }
    cfg.resultLimit = options.resultLimit
  }
  if (options.retentionMs !== undefined) {
    if (!(options.retentionMs >= 1)) throw new Error(`sqliteq: workflow retention ${options.retentionMs}ms must be at least 1ms`)
    cfg.retentionMs = options.retentionMs
  }
  if (options.now) cfg.now = options.now
  if (qs.closed) throw new Error("sqliteq: queues are closed")

  const path = qs.single ? qs.root : resolvePath(join(qs.root, workflowsFile))
  const file = acquire(path, qs.root, qs.pages, qs.heartbeatMs)
  const st = new WorkflowStore(file, qs.single, cfg, () => release(file))
  try {
    st.init()
    registerWorkflowStore(st)
  } catch (err) {
    release(file)
    throw err
  }
  st.start()
  return st
}

/**
 * The workflow store of one Queues root: VarMQ's WorkflowStore, inspector,
 * key lister and counter. Make it with newWorkflowStore.
 */
export class WorkflowStore implements StoreContract, WorkflowInspector, WorkflowKeyLister, WorkflowCounter, HostLocal {
  readonly #file: OpenFile
  readonly #single: boolean
  readonly #scope: string
  readonly #cfg: Config
  readonly #release: () => void
  readonly #stmts = new Map<string, StatementSync>()
  readonly #warned = new Set<string>()
  #timer: ReturnType<typeof setInterval> | null = null
  #ticking = false
  #sweptAt = 0 // clock of the last sweep submit started
  #closed = false
  /** @internal Settles when the recovery of open is done. */
  opened: Promise<void> = Promise.resolve()

  /** @internal Use newWorkflowStore. */
  constructor(file: OpenFile, single: boolean, cfg: Config, release: () => void) {
    this.#file = file
    this.#single = single
    this.#scope = file.scope
    this.#cfg = cfg
    this.#release = release
  }

  /** @internal The file of the workflow tables. */
  get file(): OpenFile {
    return this.#file
  }

  /** @internal */
  get single(): boolean {
    return this.#single
  }

  /** @internal */
  get closed(): boolean {
    return this.#closed
  }

  get #db(): DB {
    return this.#file.db
  }

  #stmt(sql: string): StatementSync {
    let s = this.#stmts.get(sql)
    if (!s) this.#stmts.set(sql, (s = this.#db.prepare(sql)))
    return s
  }

  #now(): number {
    return this.#cfg.now()
  }

  /**
   * @internal Creates the tables in one transaction under the long busy
   * timeout, and adds the task time columns to a tasks table made before them.
   */
  init(): void {
    const db = this.#db
    try {
      patiently(db, () =>
        immediate(db, () => {
          for (const stmt of ddl) db.exec(stmt)
          for (const col of taskTimeCols) {
            if (db.prepare("SELECT 1 FROM pragma_table_info('__sqliteq_wf_tasks') WHERE name = ?").get(col) === undefined) {
              db.exec(`ALTER TABLE ${wfTasks} ADD COLUMN ${col} INTEGER NOT NULL DEFAULT 0`)
            }
          }
        }),
      )
    } catch (err) {
      throw new Error(`sqliteq: failed to create workflow tables: ${(err as Error).message}`, { cause: err })
    }
  }

  /** @internal Recovery of open in the background, then the loop. */
  start(): void {
    this.opened = this.recover(0)
    let lastSweep = this.#now()
    this.#timer = setInterval(() => {
      if (this.#ticking) return // a slow tick still runs: this one is dropped, as Go's ticker drops
      this.#ticking = true
      void (async () => {
        try {
          await this.recover(recoverEvery)
          const now = this.#now()
          if (!this.#closed && now - lastSweep >= sweepWorkflowsEvery) {
            lastSweep = now
            await this.sweep().catch((err) => this.#log("sweeping workflows", err))
          }
        } finally {
          this.#ticking = false
        }
      })()
    }, recoverEvery)
    this.#timer.unref()
  }

  /** "sqliteq:" + the store root, the same as its queues'. */
  scopeId(): string {
    return this.#scope
  }

  /** The scope is a path: the same path on another host is another store. */
  hostLocal(): void {}

  /** Unregisters the store, stops its loop and releases its file; the queues stay open. Again: nothing. */
  close(): void {
    if (this.#closed) return
    this.#closed = true
    if (this.#timer) clearInterval(this.#timer)
    this.#timer = null
    unregisterWorkflowStore(this)
    this.#release()
  }

  #check(): void {
    if (this.#closed || this.#file.closed) throw closedError()
  }

  #log(what: string, err: unknown): void {
    if (!this.#file.closed) console.error(`sqliteq: ${what}: ${(err as Error)?.message ?? err}`)
  }

  #warnOnce(key: string, msg: string): void {
    if (this.#warned.has(key)) return
    this.#warned.add(key)
    console.error(`sqliteq: workflow outbox ${key}: ${msg}`)
  }

  // The queue handle of id in this process: an open one first, else a closed
  // one (it can still finish its rows).
  // ponytail: scans the registry's handles of the scope per call; a map by id
  // if a process opens many queues.
  #queue(id: string): Queue | undefined {
    let closed: Queue | undefined
    for (const q of scopeHandles(this.#scope)) {
      if (q.queueId() !== id) continue
      if (!q.closed) return q
      closed = q
    }
    return closed
  }

  // IDs of the open queues of the scope in this process.
  #openIds(): string[] {
    return [...new Set(scopeHandles(this.#scope).filter((q) => !q.closed).map((q) => q.queueId()))]
  }

  // The queue of a plan's task or undo, in this scope.
  #planQueue(name: string, q: unknown, item: unknown): { q: Queue; item: string } {
    if (!(q instanceof Queue) || q.scopeId() !== this.#scope) {
      throw new ScopeMismatchError(`task "${name}" queue is not in sqliteq scope ${this.#scope}`)
    }
    if (typeof item !== "string" || item[0] !== "{" || !isJson(item)) {
      throw new Error(`varmq: task "${name}": item is not a JSON envelope`)
    }
    return { q, item }
  }

  /** Stores the plan and pushes its roots. A stored id is success when its plan hash is equal, else WorkflowExistsError. */
  async submit(p: WorkflowPlan, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted()
    if (p.tasks.length === 0) throw new Error(`varmq: workflow ${p.id} has no tasks`)
    if (!validWorkflowId(p.id)) throw new Error(`varmq: invalid workflow id "${p.id}"`)
    const names = new Set(p.tasks.map((t) => t.name))
    const seen = new Set<string>()
    const plan = p.tasks.map((tp) => {
      for (const d of tp.deps) {
        if (!names.has(d)) throw new Error(`varmq: task "${tp.name}" depends on "${d}", which is not in the workflow`)
      }
      if (!validTaskName(tp.name)) throw new Error(`varmq: invalid task name "${tp.name}"`)
      if (seen.has(tp.name)) throw new Error(`varmq: duplicate task name "${tp.name}"`)
      seen.add(tp.name)
      const t = this.#planQueue(tp.name, tp.queue, tp.item)
      const u = tp.undo ? this.#planQueue(tp.name + " undo", tp.undo.queue, tp.undo.item) : null
      // The handles' ids, not the plan's (Go: pl.qh.queue().id)
      const norm: TaskPlan = { ...tp, queueId: t.q.queueId() }
      if (tp.undo) norm.undo = { ...tp.undo, queueId: u!.q.queueId() }
      return { tp: norm, item: t.item, uitem: u?.item }
    })
    this.#check()

    let exists = false
    let mismatch = false
    let minSeq = 0
    const ok = await write(this.#file, () => {
      ;[exists, mismatch, minSeq] = [false, false, 0]
      this.#dropExpired(p.id)
      const have = this.#stmt(`SELECT hash FROM ${wfWorkflows} WHERE id = ?`).get(p.id)
      if (have) {
        if (have.hash === p.hash) exists = true
        else mismatch = true
        return true
      }
      const now = this.#now()
      this.#stmt(
        `INSERT INTO ${wfWorkflows} (id, hash, state, created_at, fail_fast, undo_on_cancel) VALUES (?, ?, 'running', ?, ?, ?)`,
      ).run(p.id, p.hash, now, btoi(p.failFast), btoi(p.undoOnCancel))
      const m = new WorkflowMachine({ ...p, tasks: plan.map((x) => x.tp) })
      const insert = this.#stmt(`INSERT INTO ${wfTasks} (workflow_id, name, ord, state, open, deps, always, queue_id, job_id, priority, item,
				   has_undo, undo_queue_id, undo_job_id, undo_item)
				  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
      plan.forEach(({ tp, item, uitem }, i) => {
        const t = m.tasks.get(tp.name)!
        insert.run(
          p.id, tp.name, i, t.state, t.open, JSON.stringify(tp.deps), btoi(tp.always), tp.queueId, tp.jobId, tp.priority,
          encoder.encode(item), btoi(tp.undo !== undefined), tp.undo?.queueId ?? "", tp.undo?.jobId ?? "",
          uitem === undefined ? null : encoder.encode(uitem),
        )
      })
      minSeq = this.#releaseIn({ id: p.id, m, created: now, finished: 0, sizes: new Map() }, m.roots).minSeq
      return true
    }, false)
    if (!ok) throw closedError()
    if (mismatch) throw new WorkflowExistsError(p.id)
    if (exists) return
    if (minSeq !== 0) await this.drain(`workflow_id = ? AND seq >= ?`, p.id, minSeq)
    const now = this.#now()
    if (now - this.#sweptAt >= sweepOnSubmit) {
      this.#sweptAt = now
      await this.sweep().catch((err) => this.#log("sweeping workflows", err))
    }
  }

  // Sets the finish time when fx ends the workflow, never before its start.
  #stamp(w: Flow, fx: Effect[]): void {
    if (fx.some((e) => e.end)) w.finished = Math.max(this.#now(), w.created)
  }

  /**
   * Turns the pushes of fx into rows (reading and clearing each task's stored
   * item, stamping its enqueue time) and delivers them, in the caller's
   * transaction. Folder layout: outbox rows. singleFile: straight into the
   * queues of this file, except those this process cannot reach (or whose job
   * id another job holds), which get outbox rows. enqueued_at is this release
   * time; a push that waits in the outbox keeps it.
   */
  #releaseIn(w: Flow, fx: Effect[]): { minSeq: number; pushed: string[] } {
    const rows: OutRow[] = []
    const now = this.#now()
    for (const e of fx) {
      if (e.push === undefined) continue
      const tp = w.m.tasks.get(e.push)!.plan
      const [col, set, row] = e.undo
        ? ["undo_item", "undo_enqueued_at = ?", { queueId: tp.undo!.queueId, jobId: tp.undo!.jobId, priority: 0 }]
        : ["item", "item = NULL, enqueued_at = ?", { queueId: tp.queueId, jobId: tp.jobId, priority: tp.priority }]
      const where = ` WHERE workflow_id = ? AND name = ?`
      const r = this.#stmt(`SELECT ${col} AS item FROM ${wfTasks}${where}`).get(w.id, e.push)
      if (!r || r.item === null) continue
      this.#stmt(`UPDATE ${wfTasks} SET ${set}${where}`).run(now, w.id, e.push)
      rows.push({ ...row, item: text(r.item) })
    }

    let minSeq = 0
    const pushed: string[] = []
    for (const r of rows) {
      if (this.#single) {
        // One transaction only on this connection: a handle of another file object waits in the outbox
        const q = this.#queue(r.queueId)
        if (q && !q.closed && q.file === this.#file) {
          if (q.pushIn(r.item, r.priority, r.jobId)) {
            if (!pushed.includes(r.queueId)) pushed.push(r.queueId)
            continue
          }
          this.#warnOnce(r.jobId, "job id is held by another job; the push stays in the outbox")
        }
      }
      const res = this.#stmt(
        `INSERT INTO ${wfOutbox} (workflow_id, queue_id, job_id, item, priority, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
      ).run(w.id, r.queueId, r.jobId, encoder.encode(r.item), r.priority, now)
      if (minSeq === 0) minSeq = Number(res.lastInsertRowid)
    }
    return { minSeq, pushed }
  }

  /**
   * @internal Pushes the outbox rows matching where into their queues and
   * deletes each pushed one. Only rows of queues open in this process are
   * read; others wait for a later recovery. Returns the queue ids pushed
   * into. Never throws.
   */
  async drain(where: string, ...args: (string | number)[]): Promise<string[]> {
    const ids: string[] = []
    const open = this.#openIds()
    if (open.length === 0) return ids
    const read = `SELECT seq, queue_id, job_id, item, priority FROM ${wfOutbox}
			WHERE seq > ? AND (${where}) AND queue_id IN (SELECT value FROM json_each(?)) ORDER BY seq LIMIT ${drainBatch}`
    let after = 0
    let total = 0
    for (;;) {
      if (this.#file.closed) return ids
      let batch: Row[]
      try {
        batch = await retryBusy(() => (this.#file.closed ? [] : this.#stmt(read).all(after, ...args, JSON.stringify(open))))
      } catch (err) {
        this.#log("reading workflow outbox", err)
        return ids
      }
      if (batch.length === 0) return ids
      total += batch.length
      after = Number(batch[batch.length - 1]!.seq)
      // Pushes of one queue file join one write round, in seq order
      const got = await Promise.all(
        batch.map(async (r) => {
          const q = this.#queue(r.queue_id as string)
          if (!q || q.closed) return false
          try {
            const ok = await q.pushWorkflow(text(r.item), Number(r.priority), r.job_id as string)
            if (ok === false) this.#warnOnce(r.job_id as string, "job id is held by another job; the row stays")
            return ok === true
          } catch (err) {
            this.#log(`pushing workflow job ${r.job_id as string}`, err)
            return false
          }
        }),
      )
      const done = batch.filter((_, i) => got[i])
      if (done.length > 0 && !this.#file.closed) {
        try {
          await write(this.#file, () => {
            const del = this.#stmt(`DELETE FROM ${wfOutbox} WHERE seq = ?`)
            for (const r of done) del.run(Number(r.seq))
            return true
          }, false)
          for (const r of done) if (!ids.includes(r.queue_id as string)) ids.push(r.queue_id as string)
        } catch (err) {
          this.#log("deleting workflow outbox rows", err) // pushed again later: once per id
        }
      }
      if (batch.length < drainBatch || total >= drainCap) return ids
    }
  }

  /**
   * @internal Names the unreachable queues once, applies purge intents, and
   * pushes outbox rows at least minAgeMs old. Never throws.
   */
  async recover(minAgeMs: number): Promise<void> {
    if (this.#closed || this.#file.closed) return
    try {
      this.#logUnreachable()
      await this.#applyIntents()
      if (this.#closed) return
      await this.drain(`created_at <= ?`, this.#now() - minAgeMs)
    } catch (err) {
      this.#log("recovering workflow outbox", err)
    }
  }

  // Names, once each, the queues of outbox rows no handle in this process has open.
  #logUnreachable(): void {
    const open = new Set(this.#openIds())
    for (const r of this.#stmt(`SELECT DISTINCT queue_id FROM ${wfOutbox}`).all()) {
      const id = r.queue_id as string
      if (!open.has(id)) this.#warnOnce(id, "queue is not open in this process; its rows wait")
    }
  }

  // Drops workflow id when it ended more than the retention ago (no sweep
  // ran yet), so a submit of the id starts a new workflow. In the caller's transaction.
  #dropExpired(id: string): void {
    const cut = this.#now() - this.#cfg.retentionMs
    for (const t of [wfTasks, wfOutbox]) {
      this.#stmt(`DELETE FROM ${t} WHERE workflow_id = ? AND EXISTS
			(SELECT 1 FROM ${wfWorkflows} WHERE id = ? AND finished_at IS NOT NULL AND finished_at <= ?)`).run(id, id, cut)
    }
    this.#stmt(`DELETE FROM ${wfWorkflows} WHERE id = ? AND finished_at IS NOT NULL AND finished_at <= ?`).run(id, cut)
  }

  /** @internal Drops workflows ended more than the retention ago, with their tasks and outbox rows. */
  async sweep(): Promise<void> {
    const cut = this.#now() - this.#cfg.retentionMs
    await write(this.#file, () => {
      const gone = `workflow_id IN (SELECT id FROM ${wfWorkflows} WHERE finished_at IS NOT NULL AND finished_at <= ?)`
      for (const t of [wfTasks, wfOutbox]) this.#stmt(`DELETE FROM ${t} WHERE ${gone}`).run(cut)
      this.#stmt(`DELETE FROM ${wfWorkflows} WHERE finished_at IS NOT NULL AND finished_at <= ?`).run(cut)
      return true
    }, false)
  }

  // Workflow id with its tasks (no items, no results), or null. Sync read.
  #load(id: string): Flow | null {
    const w = this.#stmt(
      `SELECT state, created_at, finished_at, fail_fast, undo_on_cancel, failed, cancelled FROM ${wfWorkflows} WHERE id = ?`,
    ).get(id)
    if (!w) return null
    const rows = this.#stmt(`SELECT name, state, reason, open, deps, always, queue_id, job_id, priority, COALESCE(length(result), 0) AS size,
		has_undo, undo_queue_id, undo_job_id, undo_state, undo_open, undo_reason,
		enqueued_at, started_at, finished_at, undo_enqueued_at, undo_started_at, undo_finished_at
		FROM ${wfTasks} WHERE workflow_id = ? ORDER BY ord`).all(id)
    const sizes = new Map<string, number>()
    const tasks = rows.map((r): MachineTask => {
      const name = r.name as string
      let deps: unknown
      try {
        deps = JSON.parse(r.deps as string)
      } catch (err) {
        throw new Error(`sqliteq: workflow ${id} task ${name}: bad deps: ${(err as Error).message}`, { cause: err })
      }
      const plan: TaskPlan = {
        name,
        jobId: r.job_id as string,
        queueId: r.queue_id as string,
        priority: Number(r.priority),
        hasPriority: false,
        deps: Array.isArray(deps) ? (deps as string[]) : [],
        always: Number(r.always) === 1,
      }
      if (Number(r.has_undo) === 1) plan.undo = { jobId: r.undo_job_id as string, queueId: r.undo_queue_id as string }
      sizes.set(name, Number(r.size))
      return {
        plan,
        state: r.state as MachineTask["state"],
        open: Number(r.open),
        reason: r.reason as string,
        undoState: r.undo_state as MachineTask["undoState"],
        undoOpen: Number(r.undo_open),
        undoReason: r.undo_reason as string,
        enqueued: Number(r.enqueued_at),
        started: Number(r.started_at),
        finished: Number(r.finished_at),
        undoEnqueued: Number(r.undo_enqueued_at),
        undoStarted: Number(r.undo_started_at),
        undoFinished: Number(r.undo_finished_at),
      }
    })
    const m = WorkflowMachine.hydrate(
      {
        state: w.state as WorkflowState,
        failFast: Number(w.fail_fast) === 1,
        undoOnCancel: Number(w.undo_on_cancel) === 1,
        failed: Number(w.failed) === 1,
        cancelled: Number(w.cancelled) === 1,
      },
      tasks,
    )
    return { id, m, created: Number(w.created_at), finished: w.finished_at === null ? 0 : Number(w.finished_at), sizes }
  }

  /**
   * Writes what the machine changed since snapshot orig, with the finish
   * times it stamped; result is the ending task's, written when that task
   * completed. Never touches enqueued_at or started_at.
   */
  #save(w: Flow, orig: Map<string, string>, task: string, result: string | undefined): void {
    const m = w.m
    if (orig.get("") !== flowKey(m)) {
      this.#stmt(`UPDATE ${wfWorkflows} SET state = ?, finished_at = ?, undo_on_cancel = ?, failed = ?, cancelled = ? WHERE id = ?`).run(
        m.state, w.finished > 0 ? w.finished : null, btoi(m.undoOnCancel), btoi(m.failed), btoi(m.cancelled), w.id,
      )
    }
    for (const name of m.order) {
      const t = m.tasks.get(name)!
      if (orig.get("t:" + name) === taskKey(t)) continue
      this.#stmt(`UPDATE ${wfTasks} SET state = ?, open = ?, reason = ?, finished_at = ?,
			undo_state = ?, undo_open = ?, undo_reason = ?, undo_finished_at = ? WHERE workflow_id = ? AND name = ?`).run(
        t.state, t.open, t.reason, t.finished, t.undoState, t.undoOpen, t.undoReason, t.undoFinished, w.id, name,
      )
      if (name === task && result && t.state === "completed") {
        this.#stmt(`UPDATE ${wfTasks} SET result = ? WHERE workflow_id = ? AND name = ?`).run(encoder.encode(result), w.id, name)
      }
    }
  }

  /**
   * @internal Applies end e of the task in queue queueId to its workflow, in
   * the caller's transaction (the first finish step): the machine, the
   * changed rows, and the release of what it makes ready.
   */
  endIn(queueId: string, e: TaskEnd): EndResult {
    const r = noEnd()
    const w = this.#load(e.workflow)
    if (!w) {
      r.gone = true
      return r
    }
    const t = w.m.tasks.get(e.task)
    const u = t?.plan.undo
    if (!t || (e.undo ? !u || u.queueId !== queueId : t.plan.queueId !== queueId)) {
      r.skip = true
      return r
    }
    const orig = snapshot(w.m)
    w.m.at = this.#now()
    const fx = w.m.finish(e)
    if (fx.length === 0 && !changed(w.m, orig)) {
      r.refinish = true
      r.targets = targets(w.m)
      return r
    }
    this.#stamp(w, fx)
    this.#save(w, orig, e.task, e.result)
    Object.assign(r, this.#releaseIn(w, fx))
    return r
  }

  /**
   * Settles the job (queueId, ackId) and applies the task end to its
   * workflow. Folder layout, 3 steps over 2 files: one transaction in the
   * workflow file records the end and writes what it releases to the outbox;
   * each row is pushed into its queue once per job id and deleted; the job is
   * acknowledged. A crash between the steps leaves rows the loop pushes, or a
   * job that is redelivered and skipped by the pre-run check. singleFile: one
   * transaction. Returns the queue ids it pushed into, or for a task that had
   * ended already every push-target queue of the workflow. A gone workflow,
   * or an end that names no task of this queue, settles the job with ok and
   * no ids. A completed result over the limit fails the task
   * (ResultTooLargeError); one that is not JSON is dropped. Never throws.
   */
  async finishTask(queueId: string, ackId: string, end: TaskEnd): Promise<{ pushed: string[]; ok: boolean }> {
    const fail = { pushed: [], ok: false }
    const q = this.#queue(queueId)
    if (!q) {
      console.error(`sqliteq: finish task ${end.workflow}/${end.task}: queue ${queueId} is not open in this process`)
      return fail
    }
    const e: TaskEnd = { ...end }
    let state: OutcomeState
    switch (e.outcome) {
      case "completed":
        state = "completed"
        e.reason = undefined
        if (e.undo || e.result === undefined) e.result = undefined
        else if (jsonByteLength(e.result) > this.#cfg.resultLimit) {
          ;[e.outcome, state, e.reason, e.result] = ["failed", "failed", new ResultTooLargeError().message, undefined]
        } else if (!isJson(e.result)) e.result = undefined
        break
      case "failed":
      case "cancelled":
        state = e.outcome
        e.result = undefined
        break
      default:
        console.error(`sqliteq: task ${e.workflow}/${e.task}: unknown outcome "${String(e.outcome)}"`)
        return fail
    }
    const reason = e.reason ?? ""

    const ack = async (): Promise<boolean> => {
      try {
        await q.settle(ackId, state, reason, e.result)
        return !q.file.closed
      } catch (err) {
        this.#log(`finishing workflow ${e.workflow} task ${e.task}: ack`, err)
        return false
      }
    }
    if (!validWorkflowId(e.workflow) || !validTaskName(e.task)) return (await ack()) ? { pushed: [], ok: true } : fail
    if (this.#closed) return fail

    let r = noEnd()
    let acked = false
    try {
      const ok = await write(this.#file, () => {
        acked = false
        r = this.endIn(queueId, e)
        // One file: the end, its pushes and the ack commit together
        if (this.#single && q.file === this.#file) acked = q.finishIn(ackId, state, reason, e.result) !== null
        return true
      }, false)
      if (!ok) return fail
    } catch (err) {
      this.#log(`finishing workflow ${e.workflow} task ${e.task}`, err)
      return fail
    }

    let pushed = r.pushed
    if (r.minSeq !== 0) {
      for (const id of await this.drain(`workflow_id = ? AND seq >= ?`, e.workflow, r.minSeq)) if (!pushed.includes(id)) pushed.push(id)
    }
    if (!acked && !(await ack())) return fail
    if (r.refinish) pushed = r.targets
    return { pushed, ok: true }
  }

  /** Cancels workflow id: waiting tasks now, queued ones at their pre-run check. undo undefined keeps the stored undoOnCancel. */
  async cancel(id: string, undo?: boolean, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted()
    if (!validWorkflowId(id)) throw new WorkflowNotFoundError(id)
    this.#check()
    let found = false
    let minSeq = 0
    const ok = await write(this.#file, () => {
      ;[found, minSeq] = [false, 0]
      const w = this.#load(id)
      if (!w) return true
      found = true
      const orig = snapshot(w.m)
      w.m.at = this.#now()
      const fx = w.m.cancel(undo ?? w.m.undoOnCancel)
      this.#stamp(w, fx)
      this.#save(w, orig, "", undefined)
      minSeq = this.#releaseIn(w, fx).minSeq
      return true
    }, false)
    if (!ok) throw closedError()
    if (!found) throw new WorkflowNotFoundError(id)
    if (minSeq !== 0) await this.drain(`workflow_id = ? AND seq >= ?`, id, minSeq)
  }

  /**
   * The pre-run check (spec 6.12), from a read. A yes then stamps the start
   * time of the task (undo: of its undo) while it is still pending; a failed
   * stamp is logged and the answer stays yes: the time is display data.
   */
  async runnable(workflowId: string, task: string, undo: boolean): Promise<boolean> {
    if (!validWorkflowId(workflowId)) throw new WorkflowNotFoundError(workflowId)
    this.#check()
    const r = await retryBusy(() => {
      this.#check()
      return this.#stmt(`SELECT w.state, w.fail_fast, w.failed, w.cancelled,
		COALESCE(t.state, '') AS tstate, COALESCE(t.undo_state, '') AS ustate, COALESCE(t.always, 0) AS always,
		COALESCE(t.has_undo, 0) AS has_undo, t.name IS NOT NULL AS found
		FROM ${wfWorkflows} w LEFT JOIN ${wfTasks} t ON t.workflow_id = w.id AND t.name = ? WHERE w.id = ?`).get(task, workflowId)
    })
    if (!r) throw new WorkflowNotFoundError(workflowId)
    if (Number(r.found) === 0) return false
    const ok = undo
      ? r.state === "compensating" && Number(r.has_undo) === 1 && r.ustate === "pending"
      : r.state === "running" && Number(r.cancelled) === 0 && !(Number(r.fail_fast) === 1 && Number(r.failed) === 1 && Number(r.always) === 0) &&
        r.tstate === "pending"
    if (!ok) return false
    const [col, stateCol] = undo ? ["undo_started_at", "undo_state"] : ["started_at", "state"]
    const now = this.#now()
    try {
      await write(this.#file, () => {
        this.#stmt(`UPDATE ${wfTasks} SET ${col} = ? WHERE workflow_id = ? AND name = ? AND ${stateCol} = 'pending'`).run(now, workflowId, task)
        return true
      }, true)
    } catch (err) {
      this.#log(`stamping start of workflow ${workflowId} task ${task}`, err)
    }
    return true
  }

  /** The stored result JSON of task: DepFailedError when it failed or was cancelled, NoResultError when it left none. */
  async depResult(workflowId: string, task: string): Promise<string> {
    if (!validWorkflowId(workflowId)) throw new WorkflowNotFoundError(workflowId)
    const r = await retryBusy(() => {
      this.#check()
      return this.#stmt(`SELECT t.state, t.result FROM ${wfWorkflows} w
		LEFT JOIN ${wfTasks} t ON t.workflow_id = w.id AND t.name = ? WHERE w.id = ?`).get(task, workflowId)
    })
    if (!r) throw new WorkflowNotFoundError(workflowId)
    if (r.state === "failed" || r.state === "cancelled") throw new DepFailedError()
    if (r.state === "completed" && r.result !== null) {
      const s = text(r.result)
      if (s.length > 0) return s
    }
    throw new NoResultError()
  }

  /** Workflow id as stored: tasks in Add order; an undo is waiting until compensation reaches it. */
  async record(id: string, signal?: AbortSignal): Promise<WorkflowRecord> {
    signal?.throwIfAborted()
    if (!validWorkflowId(id)) throw new WorkflowNotFoundError(id)
    const w = await retryBusy(() => {
      this.#check()
      return this.#load(id)
    })
    if (!w) throw new WorkflowNotFoundError(id)
    return recordOf(w)
  }

  /** Up to limit workflows in state ("" any), newest first then by id, skipping offset. */
  async workflows(state: WorkflowState | "", offset: number, limit: number): Promise<WorkflowRecord[]> {
    const out: WorkflowRecord[] = []
    for (const k of await this.workflowKeys(state, offset, limit)) {
      try {
        out.push(await this.record(k.id))
      } catch (err) {
        if (!(err instanceof WorkflowNotFoundError)) throw err // else swept since the listing
      }
    }
    return out
  }

  /** workflows without the records. */
  async workflowKeys(state: WorkflowState | "", offset: number, limit: number): Promise<WorkflowKey[]> {
    offset = Math.max(Math.floor(offset) || 0, 0)
    limit = Math.min(Math.max(Math.floor(limit) || 0, 0), 2 ** 31 - 1)
    if (limit === 0) return []
    const [where, args] = state === "" ? ["", []] : [" WHERE state = ?", [state]]
    const rows = await retryBusy(() => {
      this.#check()
      return this.#stmt(`SELECT id, created_at FROM ${wfWorkflows}${where} ORDER BY created_at DESC, id LIMIT ? OFFSET ?`).all(...args, limit, offset)
    })
    return rows.map((r) => ({ id: r.id as string, createdAt: Number(r.created_at) }))
  }

  /**
   * Stored workflows per state: the rows workflows lists. A state with none is absent.
   * ponytail: scans the state index; a counter row per state if stores get huge.
   */
  async workflowCounts(): Promise<Partial<Record<WorkflowState, number>>> {
    const rows = await retryBusy(() => {
      this.#check()
      return this.#stmt(`SELECT state, COUNT(*) AS n FROM ${wfWorkflows} GROUP BY state`).all()
    })
    const out: Partial<Record<WorkflowState, number>> = {}
    for (const r of rows) out[r.state as WorkflowState] = Number(r.n)
    return out
  }

  /**
   * @internal Stores an intent per tag before a purge deletes the rows, so a
   * crash after the delete loses no end: the loop applies leftovers. A
   * failed write is logged; the purge goes on with the ends its delete reads.
   */
  async recordPurge(q: Queue, tags: WfTag[]): Promise<Intent[]> {
    const out: Intent[] = []
    if (tags.length === 0 || this.#file.closed) return out
    try {
      await write(this.#file, () => {
        out.length = 0
        const ins = this.#stmt(`INSERT INTO ${wfPurged} (queue_id, workflow_id, task, undo, created_at) VALUES (?, ?, ?, ?, ?)`)
        for (const tag of tags) {
          const res = ins.run(q.queueId(), tag.wf, tag.task, btoi(tag.undo), this.#now())
          out.push({ seq: Number(res.lastInsertRowid), queueId: q.queueId(), tag })
        }
        return true
      }, false)
    } catch (err) {
      this.#log(`purge of ${q.name}: recording workflow ends`, err)
      return []
    }
    return out
  }

  /** @internal Applies the ends of items a purge of q removed: each intent, then the tags its delete read that no intent covers. */
  async endPurged(q: Queue, intents: Intent[], tags: WfTag[]): Promise<void> {
    const seen = new Set(intents.map((i) => tagKey(i.tag)))
    for (const tag of tags) if (!seen.has(tagKey(tag))) intents.push({ seq: 0, queueId: q.queueId(), tag })
    for (const i of intents) await this.#applyIntent(i)
  }

  // Ends the purged task as cancelled ("queue purged") and deletes the intent,
  // in one transaction. A task not in the queue, or one that had ended, changes nothing.
  async #applyIntent(i: Intent): Promise<void> {
    if (this.#file.closed) return
    let r = noEnd()
    try {
      await write(this.#file, () => {
        r = this.endIn(i.queueId, purgeEnd(i.tag))
        if (i.seq !== 0) this.#stmt(`DELETE FROM ${wfPurged} WHERE seq = ?`).run(i.seq)
        return true
      }, false)
    } catch (err) {
      this.#log(`purge: ending workflow ${i.tag.wf} task ${i.tag.task}`, err)
      return
    }
    if (r.minSeq !== 0) await this.drain(`workflow_id = ? AND seq >= ?`, i.tag.wf, r.minSeq)
  }

  // Applies the stored intents whose job row is gone from its queue: the
  // purge's delete committed. While the row is there the delete has not
  // committed yet, or the purge aborted and the job lives on: the intent
  // waits. Once that job ends normally its task has ended, and applying the
  // intent only deletes it.
  async #applyIntents(): Promise<void> {
    const list = this.#stmt(`SELECT seq, queue_id, workflow_id, task, undo FROM ${wfPurged} ORDER BY seq LIMIT ?`).all(drainBatch)
    for (const r of list) {
      if (this.#closed) return
      const q = this.#queue(r.queue_id as string)
      if (!q || q.file.closed) continue
      const tag: WfTag = { wf: r.workflow_id as string, task: r.task as string, undo: Number(r.undo) === 1 }
      let live: boolean
      try {
        live = q.holds(tagJobId(tag))
      } catch {
        continue // busy or closed: next tick
      }
      if (!live) await this.#applyIntent({ seq: Number(r.seq), queueId: q.queueId(), tag })
    }
  }
}

const tagKey = (t: WfTag): string => JSON.stringify([t.wf, t.task, t.undo])
const purgeEnd = (t: WfTag): TaskEnd => ({ workflow: t.wf, task: t.task, undo: t.undo, outcome: "cancelled", reason: purgeReason })

// What the machine changes: per task, and of the workflow (key "").
const taskKey = (t: MachineTask): string => JSON.stringify([t.state, t.undoState, t.open, t.undoOpen, t.reason, t.undoReason])
const flowKey = (m: WorkflowMachine): string => JSON.stringify([m.state, m.failed, m.cancelled, m.undoOnCancel])

function snapshot(m: WorkflowMachine): Map<string, string> {
  const s = new Map<string, string>([["", flowKey(m)]])
  for (const [name, t] of m.tasks) s.set("t:" + name, taskKey(t))
  return s
}

function changed(m: WorkflowMachine, orig: Map<string, string>): boolean {
  if (orig.get("") !== flowKey(m)) return true
  for (const [name, t] of m.tasks) if (orig.get("t:" + name) !== taskKey(t)) return true
  return false
}

// The queue ids a workflow can push into: every task's and undo's, once each, in task order.
function targets(m: WorkflowMachine): string[] {
  const ids: string[] = []
  for (const name of m.order) {
    const tp = m.tasks.get(name)!.plan
    for (const id of [tp.queueId, tp.undo?.queueId]) if (id !== undefined && !ids.includes(id)) ids.push(id)
  }
  return ids
}

function recordOf(w: Flow): WorkflowRecord {
  const m = w.m
  const r: WorkflowRecord = { id: w.id, state: m.state, createdAt: w.created, finishedAt: w.finished, undoOnCancel: m.undoOnCancel, tasks: [] }
  for (const name of m.order) {
    const t = m.tasks.get(name)!
    const tp = t.plan
    const tr: TaskRecord = {
      name,
      state: t.state,
      deps: [...tp.deps],
      queueId: tp.queueId,
      jobId: tp.jobId,
      always: tp.always,
      reason: t.reason,
      resultSize: w.sizes.get(name) ?? 0,
      enqueuedAt: t.enqueued,
      startedAt: t.started,
      finishedAt: t.finished,
    }
    if (tp.undo) {
      tr.undo = {
        name,
        state: t.undoState === "" ? "waiting" : t.undoState,
        queueId: tp.undo.queueId,
        jobId: tp.undo.jobId,
        reason: t.undoReason,
        enqueuedAt: t.undoEnqueued,
        startedAt: t.undoStarted,
        finishedAt: t.undoFinished,
      }
    }
    r.tasks.push(tr)
  }
  return r
}

/**
 * Purge of q (Queue.purge): a plain delete when the scope has no workflow
 * tables; else the purged workflow tasks end cancelled. singleFile, same
 * file object: the delete and the ends are one transaction. Else an intent
 * per queued task is stored in the workflow file first, and the loop applies
 * one a crash left.
 */
export async function purgeQueue(q: Queue): Promise<void> {
  let ps: { st: WorkflowStore; done: () => void } | null
  try {
    ps = purgeStore(q.file)
  } catch (err) {
    throw new Error(`sqliteq: purge of ${q.name}: jobs kept, workflow store not ready: ${(err as Error).message}`, { cause: err })
  }
  if (!ps) {
    await write(q.file, () => (q.purgeIn(), true), false, (ok) => ok && q.purged())
    return
  }
  const { st, done } = ps
  try {
    if (st.single && st.file === q.file) {
      let tags: WfTag[] = []
      await write(q.file, () => {
        tags = q.purgeIn()
        for (const tag of tags) st.endIn(q.queueId(), purgeEnd(tag))
        return true
      }, false, (ok) => ok && q.purged())
      for (const wf of new Set(tags.map((t) => t.wf))) await st.drain(`workflow_id = ?`, wf)
      return
    }
    const pending = await retryBusy(() => (q.file.closed ? [] : q.workflowTags()))
    const intents = await st.recordPurge(q, pending)
    let tags: WfTag[] = []
    await write(q.file, () => ((tags = q.purgeIn()), true), false, (ok) => ok && q.purged())
    await st.endPurged(q, intents, tags)
  } finally {
    done()
  }
}

// The store whose workflows a purge of the file must end: the registered
// one, else one opened for the purge when the scope's workflow tables exist
// (null when they do not). Throws when tables may exist but no store opens:
// the purge must keep the jobs, or their workflows stay running for ever.
function purgeStore(f: OpenFile): { st: WorkflowStore; done: () => void } | null {
  const none = () => {}
  const reg = lookupWorkflowStore(f.scope)
  if (reg instanceof WorkflowStore && !reg.closed) return { st: reg, done: none }
  const root = f.scope.slice("sqliteq:".length)
  if (root === f.key) {
    // singleFile: the queue's own file
    if (f.db.prepare(`SELECT 1 FROM sqlite_master WHERE name = '__sqliteq_wf_workflows'`).get() === undefined) return null
    const st = new WorkflowStore(f, true, defaults(), none)
    st.init() // tables of an older version get the columns this one reads
    return { st, done: none }
  }
  const path = resolvePath(join(root, workflowsFile))
  if (!existsSync(path)) return null
  const wf = acquire(path, root, f.pages, f.heartbeatMs)
  try {
    const st = new WorkflowStore(wf, false, defaults(), none)
    st.init()
    return { st, done: () => release(wf) }
  } catch (err) {
    release(wf)
    throw err
  }
}

// The tables, as Go's init (text verbatim: sqlite_master keeps it).
const ddl: string[] = [
		`CREATE TABLE IF NOT EXISTS ${wfWorkflows} (
			id TEXT PRIMARY KEY,
			hash TEXT NOT NULL,
			state TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			finished_at INTEGER,
			fail_fast INTEGER NOT NULL,
			undo_on_cancel INTEGER NOT NULL,
			failed INTEGER NOT NULL DEFAULT 0,
			cancelled INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE INDEX IF NOT EXISTS "__sqliteq_wf_workflows_created" ON ${wfWorkflows} (created_at DESC, id)`,
		`CREATE INDEX IF NOT EXISTS "__sqliteq_wf_workflows_finished" ON ${wfWorkflows} (finished_at) WHERE finished_at IS NOT NULL`,
		// state filter of the listing in order, and the counts
		`CREATE INDEX IF NOT EXISTS "__sqliteq_wf_workflows_state" ON ${wfWorkflows} (state, created_at DESC, id)`,
		`CREATE TABLE IF NOT EXISTS ${wfTasks} (
			workflow_id TEXT NOT NULL,
			name TEXT NOT NULL,
			ord INTEGER NOT NULL,
			state TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			result BLOB,
			open INTEGER NOT NULL DEFAULT 0,
			deps TEXT NOT NULL,
			always INTEGER NOT NULL,
			queue_id TEXT NOT NULL,
			job_id TEXT NOT NULL,
			priority INTEGER NOT NULL DEFAULT 0,
			item BLOB,
			has_undo INTEGER NOT NULL DEFAULT 0,
			undo_queue_id TEXT NOT NULL DEFAULT '',
			undo_job_id TEXT NOT NULL DEFAULT '',
			undo_item BLOB,
			undo_state TEXT NOT NULL DEFAULT '',
			undo_open INTEGER NOT NULL DEFAULT 0,
			undo_reason TEXT NOT NULL DEFAULT '',
			enqueued_at INTEGER NOT NULL DEFAULT 0,
			started_at INTEGER NOT NULL DEFAULT 0,
			finished_at INTEGER NOT NULL DEFAULT 0,
			undo_enqueued_at INTEGER NOT NULL DEFAULT 0,
			undo_started_at INTEGER NOT NULL DEFAULT 0,
			undo_finished_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (workflow_id, name)
		) WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS ${wfOutbox} (
			seq INTEGER PRIMARY KEY AUTOINCREMENT,
			workflow_id TEXT NOT NULL,
			queue_id TEXT NOT NULL,
			job_id TEXT NOT NULL,
			item BLOB NOT NULL,
			priority INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS ${wfPurged} (
			seq INTEGER PRIMARY KEY AUTOINCREMENT,
			queue_id TEXT NOT NULL,
			workflow_id TEXT NOT NULL,
			task TEXT NOT NULL,
			undo INTEGER NOT NULL,
			created_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS "__sqliteq_wf_outbox_workflow" ON ${wfOutbox} (workflow_id)`,
]
