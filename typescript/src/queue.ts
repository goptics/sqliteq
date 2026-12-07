import type { StatementSync } from "node:sqlite"
import { patiently, retryBusy, stamp } from "./driver.ts"
import { write, type OpenFile } from "./file.ts"
import { quoteIdent as q, queueId } from "./names.ts"
import { jobIDOf } from "./outcome.ts"
import { beat } from "./owner.ts"
import { highMark, initSchema } from "./schema.ts"

/** One item handed out by a dequeue, awaiting acknowledge or reject. */
export interface PendingItem {
  payload: string
  ackId: string
}

/** A batch claim: the items in queue order, and how many pend after (capped at 256). */
export interface Batch {
  items: PendingItem[]
  remaining: number
}

// Cap of the pending count a batch claim reports.
const remainingCap = 256

const encoder = new TextEncoder()
const decoder = new TextDecoder()

// The row id of an ack id, 0 for none. Only the canonical decimal of a
// positive id is accepted, so any other spelling acks nothing (Go parseAckID).
// ponytail: above 2^53 a number is not exact; such an id is never one of ours.
function parseAckID(s: string): number {
  if (!/^[1-9][0-9]*$/.test(s)) return 0
  const n = Number(s)
  return Number.isSafeInteger(n) ? n : 0
}

// BLOB payload -> string; Go may have stored a Go string as TEXT.
const text = (v: unknown): string => (typeof v === "string" ? v : decoder.decode(v as Uint8Array))

type SqlKey = "insertPlain" | "insert" | "claim" | "finKnown" | "fin" | "putJob" | "tally" | "count" | "countCapped" | "purge"

interface Claimed {
  id: number
  priority: number
  payload: string
}

/**
 * A queue on its table: FIFO here, priority in PriorityQueue. One object
 * carries every operation, as Go's *Queue does. Every method is async but
 * close().
 */
export class Queue {
  readonly name: string
  readonly priority: boolean
  readonly removeOnComplete: boolean
  /** @internal The quoted table name. */
  readonly table: string
  #closed = false
  readonly #hooks = new Set<(paused: boolean) => void>()
  readonly #file: OpenFile
  readonly #sql: Record<SqlKey, string>
  readonly #tables: string[] // table, jobs, cancelled: what purge empties
  readonly #stmts = new Map<SqlKey, StatementSync>()
  // row id -> job id ("" none) of the rows this object handed out and has not
  // settled. A finish of a job with no id then needs no payload read. Its
  // size is the unsettled count len() adds.
  readonly #ids = new Map<number, string>()

  /** @internal */
  constructor(file: OpenFile, name: string, priority: boolean, removeOnComplete: boolean) {
    this.#file = file
    this.name = name
    this.priority = priority
    this.removeOnComplete = removeOnComplete
    patiently(file.db, () => initSchema(file.db, name, priority))

    const t = q(name)
    this.table = t
    const jobs = q(name + "__sqliteq_jobs")
    const cancelled = q(name + "__sqliteq_cancelled")
    const meta = q(name + "__sqliteq_meta")
    this.#tables = [t, jobs, cancelled]
    const order = priority ? "priority, id" : "id"
    let cols = "data, status, ack, created_at, updated_at, job_id"
    let vals = "?1, 'pending', 0, ?2, ?3, ?4"
    let returning = "id, data, job_id"
    if (priority) [cols, vals, returning] = [cols + ", priority", vals + ", ?5", "id, priority, data, job_id"]
    // The pause row and a live cancel mark gate in the LIMIT, as in Go: a
    // bare "LIMIT ?" re-prepares on every bind in SQLite.
    const gate = `CASE WHEN EXISTS (SELECT 1 FROM ${meta} WHERE key = 'paused_at') OR EXISTS (SELECT 1 FROM ${cancelled} WHERE expires_at > ?) THEN 0 ELSE ? END`
    // Ends a processing row this owner claimed: deleted, or kept with its end as status
    const finKnown = removeOnComplete
      ? `DELETE FROM ${t} WHERE id = ? AND status = 'processing' AND owner = ?`
      : `UPDATE ${t} SET status = ?, ack = 1, updated_at = ? WHERE id = ? AND status = 'processing' AND owner = ?`
    this.#sql = {
      insertPlain: `INSERT INTO ${t} (${cols}) VALUES (${vals})`,
      // A repeat id makes no row (no AUTOINCREMENT step); the conflict clause is a backstop
      insert: `INSERT INTO ${t} (${cols}) SELECT ${vals} WHERE NOT EXISTS (SELECT 1 FROM ${t} WHERE job_id = ?4) ON CONFLICT (job_id) WHERE job_id IS NOT NULL DO NOTHING`,
      claim: `UPDATE ${t} SET status = 'processing', owner = ?, updated_at = ? WHERE id IN (SELECT id FROM ${t} WHERE status = 'pending' ORDER BY ${order} LIMIT ${gate}) RETURNING ${returning}`,
      finKnown,
      fin: finKnown + " RETURNING job_id, data",
      putJob: `INSERT OR REPLACE INTO ${jobs} (job_id, state, error, result, finished_at) VALUES (?, ?, ?, ?, ?)`,
      tally: `UPDATE ${meta} SET value = value + 1 WHERE key = ?`,
      // status = 'pending' literal, or SQLite skips the partial index
      count: `SELECT COUNT(*) AS n FROM ${t} WHERE status = 'pending'`,
      countCapped: `SELECT COUNT(*) AS n FROM (SELECT 1 FROM ${t} WHERE status = 'pending' LIMIT ${remainingCap})`,
      purge: `UPDATE ${meta} SET value = CASE key WHEN 'base' THEN ${highMark} ELSE 0 END WHERE key <> 'paused_at'`,
    }
  }

  // Prepared on first use, once per object.
  #stmt(key: SqlKey): StatementSync {
    let s = this.#stmts.get(key)
    if (!s) this.#stmts.set(key, (s = this.#file.db.prepare(this.#sql[key])))
    return s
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

  /** @internal Flush rounds the queue's file has run; fewer than writes when they batch. */
  get rounds(): number {
    return this.#file.rounds
  }

  /**
   * Stores a payload as a pending item. Resolves false when the queue is
   * closed or the id is held by a row (a repeat; Go says true). Rejects on an
   * I/O error. "" is no id: such adds never dedupe.
   */
  enqueue(payload: string, id: string): Promise<boolean> {
    return this.store(payload, 0, id)
  }

  /** @internal Shared by enqueue and the priority queue's enqueueWithPriority. */
  protected store(payload: string, priority: number, id: string): Promise<boolean> {
    if (this.#closed) return Promise.resolve(false)
    if (!Number.isSafeInteger(priority)) return Promise.reject(new RangeError(`sqliteq: priority must be an integer, got ${priority}`))
    // ponytail: wf: ids belong to workflow items; phase 5 ports workflowTag and
    // lets a matching item in. Until then every one is refused.
    if (id.startsWith("wf:")) return Promise.resolve(false)
    const data = encoder.encode(payload)
    const now = stamp(new Date())
    const jobId = id === "" ? null : id
    return write(this.#file, () => {
      const args = this.priority ? [data, now, now, jobId, priority] : [data, now, now, jobId]
      // One statement, so a round of one runs without a transaction
      return Number(this.#stmt(id === "" ? "insertPlain" : "insert").run(...args).changes) > 0
    }, true)
  }

  /** Moves the next pending item to processing and returns it, or null when none (or closed). */
  async dequeue(): Promise<{ payload: string; ackId: string } | null> {
    const [c] = await this.#claim(1)
    return c ? { payload: c.payload, ackId: String(c.id) } : null
  }

  /**
   * Moves up to max pending items to processing in one statement, in queue
   * order. remaining: the pending count after, capped at 256; 0 when nothing
   * was claimed.
   * ponytail: no gated claim yet. When the fast claim is empty, so is the
   * result. Phase 3 adds the pause refusal and the cancel-mark drops.
   */
  async dequeueBatchWithAckIds(max: number): Promise<Batch> {
    const rows = max >= 1 ? await this.#claim(Math.floor(max)) : []
    if (rows.length === 0) return { items: [], remaining: 0 }
    // The rows are claimed already: a failed count must not hide them. Report
    // items left, and the next pop finds out (as Go does)
    const remaining = await retryBusy(() => (this.#file.closed ? 0 : Number(this.#stmt("countCapped").get()!.n))).catch(() => 1)
    return { items: rows.map((c) => ({ payload: c.payload, ackId: String(c.id) })), remaining }
  }

  // The fast claim: one statement; claims nothing while the pause row or a live cancel mark exists.
  async #claim(n: number): Promise<Claimed[]> {
    if (this.#closed) return []
    const rows = await retryBusy(() => {
      if (this.#file.closed) return []
      // The owner row is live before a row carries the owner. A rerun after
      // a busy claim finds the beat fresh and skips it
      beat(this.#file)
      return this.#stmt("claim").all(this.#file.owner, stamp(new Date()), Date.now(), n) as Record<string, unknown>[]
    })
    const out = rows.map((r) => ({
      id: Number(r.id),
      priority: this.priority ? Number(r.priority) : 0,
      payload: text(r.data),
      once: (r.job_id ?? null) as string | null,
    }))
    for (const c of out) this.#ids.set(c.id, jobIDOf(c.once, c.payload))
    // RETURNING order is unspecified
    return out.sort((a, b) => a.priority - b.priority || a.id - b.id)
  }

  /**
   * Ends a processing row of this process as completed: deleted, or with
   * removeOnComplete false kept with status completed. True only when such a
   * row had the ack id.
   */
  acknowledge(ackId: string): Promise<boolean> {
    return this.#finish(ackId, "completed", "")
  }

  /** As acknowledge, ended as failed for good (never requeued), with reason as the job's error. */
  reject(ackId: string, reason: string): Promise<boolean> {
    return this.#finish(ackId, "failed", reason)
  }

  #finish(ackId: string, state: "completed" | "failed", reason: string): Promise<boolean> {
    const id = parseAckID(ackId)
    if (id === 0) return Promise.resolve(false)
    const jid = this.#ids.get(id) // undefined: not known, the row is read
    const now = new Date()
    // A completed job with no id is one statement: alone in its round, autocommit
    const solo = jid === "" && state === "completed"
    // The entry goes once the op is final: a refusal here means the row is
    // not ours any more (a re-finish, a purge), so it is no unsettled item
    return write(this.#file, () => this.#end(id, jid, state, reason, now), solo, () => void this.#ids.delete(id))
  }

  // Ends the row and records its outcome, in the caller's transaction (or autocommit for one statement).
  // ponytail: no retention trim of the outcome records (phase 3); the table grows.
  #end(id: number, jid: string | undefined, state: string, reason: string, now: Date): boolean {
    const args = this.removeOnComplete ? [id, this.#file.owner] : [state, stamp(now), id, this.#file.owner]
    let jobId: string
    if (jid !== undefined) {
      if (Number(this.#stmt("finKnown").run(...args).changes) === 0) return false
      jobId = jid
    } else {
      const row = this.#stmt("fin").get(...args) as Record<string, unknown> | undefined
      if (!row) return false
      jobId = jobIDOf((row.job_id ?? null) as string | null, text(row.data))
    }
    // result stays NULL until phase 4 (acknowledgeResult)
    if (jobId !== "") this.#stmt("putJob").run(jobId, state, state === "completed" ? null : reason, null, now.getTime())
    // completed derives from the rows (initMeta)
    if (state !== "completed") this.#stmt("tally").run("failed")
    return true
  }

  /**
   * Pending items plus the items this object handed out and not yet settled.
   * Go counts pending only; VarMQ's wait() must stay open while jobs run.
   * The processing rows of other processes (and of earlier objects) are not
   * scanned: there is no index on them.
   */
  async len(): Promise<number> {
    if (this.#file.closed) return 0
    const pending = await retryBusy(() => (this.#file.closed ? 0 : Number(this.#stmt("count").get()!.n)))
    return pending + this.#ids.size
  }

  /**
   * Deletes every row, outcome record and cancel mark of the queue, and
   * restarts its totals; a pause stays. One transaction, in order with the
   * file's other writes.
   * ponytail: no workflow handling (phase 5).
   */
  async purge(): Promise<void> {
    await write(this.#file, () => {
      for (const t of this.#tables) this.#file.db.exec(`DELETE FROM ${t}`)
      this.#stmt("purge").run(this.name)
      return true
    }, false, () => this.#ids.clear())
  }

  /** @internal The open file. */
  get file(): OpenFile {
    return this.#file
  }

  /**
   * fn(false) runs when a sweep put rows back (a dead owner's, or another
   * process's hand-back), so a bound VarMQ worker reads len() again and
   * pulls. Returns the cancel. fn must not block.
   * ponytail: borrows VarMQ's PauseNotifier hook, as Go does; no pause yet
   * (phase 3 adds pause and calls fn on its changes too). Upgrade path: a
   * wake interface of its own in VarMQ's contract.
   */
  onPauseChange(fn: (paused: boolean) => void): () => void {
    const h = (p: boolean) => fn(p) // one entry per call, as Go's pointer key
    this.#hooks.add(h)
    return () => void this.#hooks.delete(h)
  }

  /** @internal A sweep put rows back: drop stale handed-out ids, then call the hooks. */
  wake(): void {
    if (this.#closed) return
    this.#prune()
    for (const h of [...this.#hooks]) if (this.#hooks.has(h)) h(false)
  }

  // Drops the ids whose rows are not processing under this owner any more:
  // another process requeued them (this owner's row ran out: a stall), so
  // they count in pending now and len() must not count them twice. A later
  // finish of such a row reads it and returns false. By primary key; runs
  // only on a wake. A failed read keeps the ids: len() overcounts until the
  // job finishes.
  #prune(): void {
    if (this.#ids.size === 0) return
    try {
      const held = new Set(
        this.#file.db
          .prepare(`SELECT id FROM ${this.table} WHERE id IN (SELECT value FROM json_each(?)) AND status = 'processing' AND owner = ?`)
          .all(JSON.stringify([...this.#ids.keys()]), this.#file.owner)
          .map((r) => Number(r.id)),
      )
      for (const id of this.#ids.keys()) if (!held.has(id)) this.#ids.delete(id)
    } catch {
      // see above
    }
  }

  /**
   * Closes the handle for every holder: later enqueue resolves false, dequeue
   * null. acknowledge and reject still work, so running jobs can end. The
   * file stays open for its Queues.
   */
  close(): void {
    this.#closed = true
  }
}

/** A priority queue: lower numbers first, equal priorities in insert order. */
export class PriorityQueue extends Queue {
  /** Stores a payload at a priority (integer; enqueue stores at 0). */
  enqueueWithPriority(payload: string, priority: number, id: string): Promise<boolean> {
    return this.store(payload, priority, id)
  }
}
