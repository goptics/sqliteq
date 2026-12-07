import type { StatementSync } from "node:sqlite"
import type {
  CancelAcknowledgeable,
  CancelNotifier,
  IBatchAcknowledgeable,
  IPersistentPriorityQueue,
  IPersistentQueue,
  JobCanceller,
  OutcomeWatcher,
  PauseNotifier,
  QueueIdentity,
  QueueInspector,
  QueuePauser,
  ResultAcknowledgeable,
} from "@goptics/varmq"
import { immediate, patiently, retryBusy, stamp } from "./driver.ts"
import { write, type OpenFile } from "./file.ts"
import { quoteIdent as q, queueId } from "./names.ts"
import { listJobs, toStats, type JobRecord, type JobState, type QueueStats } from "./inspect.ts"
import { JobEndedError, jobIDOf, text, trim, trimEvery, type JobOutcome, type OutcomeState } from "./outcome.ts"
import { beat } from "./owner.ts"
import { highMark, initSchema } from "./schema.ts"
import { tagJobId, workflowTag, type WfTag } from "./tag.ts"
import { maxDrops, Watchers } from "./watch.ts"
import { purgeQueue } from "./workflow.ts"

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
// One cancel mark lasts this long.
const cancelTtlMs = 24 * 3600_000

const encoder = new TextEncoder()

// The row id of an ack id, 0 for none. Only the canonical decimal of a
// positive id is accepted, so any other spelling acks nothing (Go parseAckID).
// ponytail: above 2^53 a number is not exact; such an id is never one of ours.
function parseAckID(s: string): number {
  if (!/^[1-9][0-9]*$/.test(s)) return 0
  const n = Number(s)
  return Number.isSafeInteger(n) ? n : 0
}

type SqlKey =
  | "insertPlain" | "insert" | "claim" | "claimSlow" | "idle" | "isMarked" | "finKnown" | "fin" | "putJob" | "tally"
  | "stats" | "count" | "countCapped" | "purge" | "pause" | "resume" | "pausedAt" | "cancel" | "unmarkOld" | "outcome"
  | "heldData" | "wfTags" | "live"

interface Claimed {
  id: number
  priority: number
  payload: string
}

type Row = Record<string, unknown>

const listable = new Set<string>(["pending", "processing", "completed", "failed", "cancelled"])
const closedError = () => new Error("sqliteq: queue is closed")

/**
 * A queue on its table: FIFO here, priority in PriorityQueue. One object
 * carries every operation, as Go's *Queue does. Every method is async but
 * close().
 */
export class Queue
  implements
    IPersistentQueue,
    IBatchAcknowledgeable,
    ResultAcknowledgeable,
    CancelAcknowledgeable,
    OutcomeWatcher,
    JobCanceller,
    CancelNotifier,
    QueuePauser,
    PauseNotifier,
    QueueInspector,
    QueueIdentity
{
  readonly name: string
  readonly priority: boolean
  readonly removeOnComplete: boolean
  /** @internal The quoted table name. */
  readonly table: string
  #closed = false
  readonly #hooks = new Set<(paused: boolean) => void>()
  readonly #watchers: Watchers
  readonly #jobsTable: string
  #paused = false // the pause row as this object last saw it
  #records = 0 // outcome records written; every trimEvery-th trims
  readonly #file: OpenFile
  readonly #id: string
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
    this.#id = queueId(file.key, name, priority)
    patiently(file.db, () => initSchema(file.db, name, priority))

    const t = q(name)
    this.table = t
    const jobs = q(name + "__sqliteq_jobs")
    const cancelled = q(name + "__sqliteq_cancelled")
    const meta = q(name + "__sqliteq_meta")
    this.#jobsTable = jobs
    this.#watchers = new Watchers(
      file,
      { paused: () => this.#paused, pollPause: () => this.#pollPause(), retain: () => void this.retain().catch(() => {}) },
      jobs,
      cancelled,
    )
    this.#tables = [t, jobs, cancelled]
    const order = priority ? "priority, id" : "id"
    let cols = "data, status, ack, created_at, updated_at, job_id"
    let vals = "?1, 'pending', 0, ?2, ?3, ?4"
    let returning = "id, data, job_id"
    if (priority) [cols, vals, returning] = [cols + ", priority", vals + ", ?5", "id, priority, data, job_id"]
    // The pause row and a live cancel mark gate in the LIMIT, as in Go: a
    // bare "LIMIT ?" re-prepares on every bind in SQLite.
    const pausedAt = `SELECT 1 FROM ${meta} WHERE key = 'paused_at'`
    const gate = `CASE WHEN EXISTS (SELECT 1 FROM ${meta} WHERE key = 'paused_at') OR EXISTS (SELECT 1 FROM ${cancelled} WHERE expires_at > ?) THEN 0 ELSE ? END`
    // Ends a processing row this owner claimed: deleted, or kept with its end as status
    const finKnown = removeOnComplete
      ? `DELETE FROM ${t} WHERE id = ? AND status = 'processing' AND owner = ?`
      : `UPDATE ${t} SET status = ?, ack = 1, updated_at = ? WHERE id = ? AND status = 'processing' AND owner = ?`
    const pending = `SELECT id FROM ${t} WHERE status = 'pending'`
    this.#sql = {
      insertPlain: `INSERT INTO ${t} (${cols}) VALUES (${vals})`,
      // A repeat id makes no row (no AUTOINCREMENT step); the conflict clause is a backstop
      insert: `INSERT INTO ${t} (${cols}) SELECT ${vals} WHERE NOT EXISTS (SELECT 1 FROM ${t} WHERE job_id = ?4) ON CONFLICT (job_id) WHERE job_id IS NOT NULL DO NOTHING`,
      claim: `UPDATE ${t} SET status = 'processing', owner = ?, updated_at = ? WHERE id IN (${pending} ORDER BY ${order} LIMIT ${gate}) RETURNING ${returning}`,
      // The slow claim of a gated pop: the pause row is a WHERE here, marks are read per row
      claimSlow: `UPDATE ${t} SET status = 'processing', owner = ?, updated_at = ? WHERE id IN (${pending} AND NOT EXISTS (${pausedAt}) ORDER BY ${order} LIMIT ?) RETURNING ${returning}`,
      idle: `SELECT EXISTS (${pausedAt}) AS paused, EXISTS (${pending}) AS pending`,
      isMarked: `SELECT EXISTS (SELECT 1 FROM ${cancelled} WHERE job_id = ? AND expires_at > ?) AS m`,
      finKnown,
      fin: finKnown + " RETURNING job_id, data",
      putJob: `INSERT OR REPLACE INTO ${jobs} (job_id, state, error, result, finished_at) VALUES (?, ?, ?, ?, ?)`,
      tally: `UPDATE ${meta} SET value = value + 1 WHERE key = ?`,
      // One statement, one snapshot. Counts scan the table (as Go).
      // ponytail: the counts scan the table; index status if kept rows grow large.
      stats: `SELECT
		COUNT(*) FILTER (WHERE status = 'pending') AS pending,
		COUNT(*) FILTER (WHERE status = 'processing') AS processing,
		COUNT(*) FILTER (WHERE status = 'completed') AS completed,
		COUNT(*) FILTER (WHERE status IN ('failed', 'cancelled')) AS failed,
		${highMark} - COALESCE((SELECT value FROM ${meta} WHERE key = 'base'), 0) AS submitted,
		COALESCE((SELECT value FROM ${meta} WHERE key = 'failed'), 0) AS failed_total,
		COALESCE((SELECT value FROM ${meta} WHERE key = 'other'), 0) AS other,
		(SELECT value FROM ${meta} WHERE key = 'paused_at') AS paused_at
		FROM ${t}`,
      // status = 'pending' literal, or SQLite skips the partial index
      count: `SELECT COUNT(*) AS n FROM ${t} WHERE status = 'pending'`,
      countCapped: `SELECT COUNT(*) AS n FROM (SELECT 1 FROM ${t} WHERE status = 'pending' LIMIT ${remainingCap})`,
      pause: `INSERT OR IGNORE INTO ${meta} (key, value) VALUES ('paused_at', ?)`,
      resume: `DELETE FROM ${meta} WHERE key = 'paused_at'`,
      pausedAt,
      outcome: `SELECT state FROM ${jobs} WHERE job_id = ?`,
      unmarkOld: `DELETE FROM ${cancelled} WHERE expires_at <= ?`,
      cancel: `INSERT OR REPLACE INTO ${cancelled} (job_id, expires_at) VALUES (?, ?)`,
      purge: `UPDATE ${meta} SET value = CASE key WHEN 'base' THEN ${highMark} ELSE 0 END WHERE key <> 'paused_at'`,
      heldData: `SELECT data FROM ${t} WHERE job_id = ?`,
      // Queued and running items that may carry a workflow tag, in queue order (Go workflowTags)
      wfTags: `SELECT data FROM ${t} WHERE status IN ('pending', 'processing')
		AND (instr(CAST(data AS TEXT), '"wf"') > 0 OR instr(CAST(data AS TEXT), char(92)) > 0) ORDER BY ${order}`,
      live: `SELECT COUNT(*) AS n FROM ${t} WHERE job_id = ? AND status IN ('pending', 'processing')`,
    }
  }

  // Prepared on first use, once per object.
  #stmt(key: SqlKey): StatementSync {
    let s = this.#stmts.get(key)
    if (!s) this.#stmts.set(key, (s = this.#file.db.prepare(this.#sql[key])))
    return s
  }

  queueId(): string {
    return this.#id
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
    // A wf: id belongs to workflow items: a plain job may not hold one (Go enqueue)
    if (id.startsWith("wf:")) {
      const tag = workflowTag(payload)
      if (!tag || tagJobId(tag) !== id) return Promise.resolve(false)
    }
    const data = encoder.encode(payload)
    const now = stamp(new Date())
    const jobId = id === "" ? null : id
    return write(this.#file, () => {
      const args = this.priority ? [data, now, now, jobId, priority] : [data, now, now, jobId]
      // One statement, so a round of one runs without a transaction
      return Number(this.#stmt(id === "" ? "insertPlain" : "insert").run(...args).changes) > 0
    }, true)
  }

  /** Moves the next pending item to processing and returns it, or null when none (paused, or closed). */
  async dequeue(): Promise<{ payload: string; ackId: string } | null> {
    // A pop stopped at the drop cap has nothing yet: pop again, it can't report items left
    for (;;) {
      const { rows: [c], capped } = await this.#claim(1)
      if (c) return { payload: c.payload, ackId: String(c.id) }
      if (!capped) return null
    }
  }

  /**
   * Moves up to max pending items to processing in one statement, in queue
   * order. remaining: the pending count after, capped at 256; 0 when nothing
   * was claimed (paused too), 1 when a claim stopped at its cancel-drop cap
   * and items may wait still.
   */
  async dequeueBatchWithAckIds(max: number): Promise<Batch> {
    const { rows, capped } = max >= 1 ? await this.#claim(Math.floor(max)) : { rows: [], capped: false }
    const left = capped ? 1 : 0
    if (rows.length === 0) return { items: [], remaining: left }
    // The rows are claimed already: a failed count must not hide them. Report
    // items left, and the next pop finds out (as Go does)
    const remaining = await retryBusy(() => (this.#file.closed ? 0 : Number(this.#stmt("countCapped").get()!.n))).catch(() => 1)
    return { items: rows.map((c) => ({ payload: c.payload, ackId: String(c.id) })), remaining: Math.max(remaining, left) }
  }

  async #claim(n: number): Promise<{ rows: Claimed[]; capped: boolean }> {
    if (this.#closed) return { rows: [], capped: false }
    const { rows, capped } = await retryBusy(() => this.#claimNow(n))
    const out = rows.map((r) => ({
      id: Number(r.id),
      priority: this.priority ? Number(r.priority) : 0,
      payload: text(r.data),
      once: (r.job_id ?? null) as string | null,
    }))
    for (const c of out) this.#ids.set(c.id, jobIDOf(c.once, c.payload))
    // RETURNING order is unspecified
    return { rows: out.sort((a, b) => a.priority - b.priority || a.id - b.id), capped }
  }

  // Sync, one try; a busy throw leaves nothing changed (the fast claim is one
  // statement, the gated one a transaction), so retryBusy may rerun it.
  // The fast claim claims nothing while the pause row or a live cancel mark
  // exists. When it is empty, one read tells why: paused is refused, nothing
  // pending is empty. Else a mark is live (or another process lifted a pause
  // or mark in between): one transaction claims, drops each marked row it
  // claims (outcome cancelled) and claims again, at most maxDrops drops;
  // capped says it stopped there. Every check is in SQL, so a pause or
  // cancelJob from any process holds.
  // ponytail: a pause and resume, both between the fast claim and its read,
  // still make one empty pop look like a failure (as Go).
  #claimNow(n: number): { rows: Row[]; capped: boolean } {
    const none = { rows: [], capped: false }
    const f = this.#file
    if (f.closed) return none
    // The owner row is live before a row carries the owner. A rerun after
    // a busy claim finds the beat fresh and skips it
    beat(f)
    const now = new Date()
    const fast = this.#stmt("claim").all(f.owner, stamp(now), now.getTime(), n) as Row[]
    if (fast.length > 0) return { rows: fast, capped: false }
    const idle = this.#stmt("idle").get()!
    if (idle.paused) return this.#refused(none)
    if (!idle.pending) return none
    const got = immediate(f.db, () => this.#claimGated(n, now))
    return got.refused ? this.#refused(got) : got
  }

  // A pop the pause row refused: the cache follows at once, in the step of the read
  #refused<T>(out: T): T {
    this.#setPaused(true)
    return out
  }

  // The gated claim, in the caller's transaction.
  #claimGated(n: number, now: Date): { rows: Row[]; capped: boolean; refused: boolean } {
    const claim = this.#stmt("claimSlow")
    const marked = this.#stmt("isMarked")
    const at = stamp(now)
    const rows: Row[] = []
    let drops = 0
    while (rows.length < n && drops < maxDrops) {
      // No more than the drops left: a batch never passes the cap
      const got = claim.all(this.#file.owner, at, Math.min(n - rows.length, maxDrops - drops)) as Row[]
      if (got.length === 0) break
      for (const r of got) {
        const data = text(r.data)
        const jid = jobIDOf((r.job_id ?? null) as string | null, data)
        if (jid === "" || Number(marked.get(jid, now.getTime())!.m) !== 1 || isWorkflowItem(jid, data)) {
          rows.push(r)
          continue
        }
        this.#end(Number(r.id), jid, "cancelled", "cancelled", now)
        this.#stmt("tally").run("other") // neither completed nor failed
        drops++
      }
    }
    const capped = rows.length < n && drops >= maxDrops
    // The write lock is held: the row read is the one the claim saw
    const refused = rows.length === 0 && !capped && this.#stmt("pausedAt").get() !== undefined
    return { rows, capped, refused }
  }

  /**
   * Ends a processing row of this process as completed: deleted, or with
   * removeOnComplete false kept with status completed. True only when such a
   * row had the ack id.
   */
  acknowledge(ackId: string): Promise<boolean> {
    return this.#finish(ackId, "completed", "")
  }

  /**
   * As acknowledge, and keeps resultJson (valid JSON text) in the job's
   * outcome record: watchOutcome and jobs() report it. Invalid JSON resolves
   * false and changes nothing. A job with no id has no record: its result is
   * dropped, as Go.
   */
  acknowledgeResult(ackId: string, resultJson: string): Promise<boolean> {
    if (typeof resultJson !== "string") return Promise.resolve(false)
    try {
      JSON.parse(resultJson)
    } catch {
      return Promise.resolve(false)
    }
    return this.#finish(ackId, "completed", "", encoder.encode(resultJson))
  }

  /** As acknowledge, ended as failed for good (never requeued), with reason as the job's error. */
  reject(ackId: string, reason: string): Promise<boolean> {
    return this.#finish(ackId, "failed", reason)
  }

  /** As reject, ended as cancelled (a kept row gets status cancelled). */
  acknowledgeCancelled(ackId: string, reason: string): Promise<boolean> {
    return this.#finish(ackId, "cancelled", reason)
  }

  #finish(ackId: string, state: OutcomeState, reason: string, result: Uint8Array | null = null): Promise<boolean> {
    const id = parseAckID(ackId)
    if (id === 0) return Promise.resolve(false)
    const jid = this.#ids.get(id) // undefined: not known, the row is read
    const now = new Date()
    // A completed job with no id is one statement: alone in its round, autocommit
    const solo = jid === "" && state === "completed"
    // The entry goes once the op is final: a refusal here means the row is
    // not ours any more (a re-finish, a purge), so it is no unsettled item
    return write(
      this.#file,
      () => {
        if (!this.#end(id, jid, state, reason, now, result)) return false
        // completed derives from the rows (initMeta); cancelled counts as failed
        if (state !== "completed") this.#stmt("tally").run("failed")
        return true
      },
      solo,
      () => void this.#ids.delete(id),
    )
  }

  // Ends the row and records its outcome, in the caller's transaction (or autocommit for one statement).
  // A rerun after a rollback may advance #records once more: a trim a few records early, as Go.
  #end(id: number, jid: string | undefined, state: OutcomeState, reason: string, now: Date, result: Uint8Array | null = null): boolean {
    const args = this.removeOnComplete ? [id, this.#file.owner] : [state, stamp(now), id, this.#file.owner]
    let jobId: string
    if (jid !== undefined) {
      if (Number(this.#stmt("finKnown").run(...args).changes) === 0) return false
      jobId = jid
    } else {
      const row = this.#stmt("fin").get(...args) as Row | undefined
      if (!row) return false
      jobId = jobIDOf((row.job_id ?? null) as string | null, text(row.data))
    }
    if (jobId === "") return true
    this.#stmt("putJob").run(jobId, state, state === "completed" ? null : reason, result, now.getTime())
    // The first record of a queue object trims too: a short-lived process may write fewer than trimEvery
    if (++this.#records % trimEvery === 1) trim(this.#file.db, this.#jobsTable, now.getTime())
    return true
  }

  /**
   * Counts and totals, as Go's QueueStats. counts: rows per status, cancelled
   * under failed; kept rows only, so with removeOnComplete (default) completed
   * and failed counts stay 0. totals: adds stored, and jobs finished
   * (cancelled as failed) since the last purge; a job popped by dequeue, or a
   * waiting one dropped for a cancel, is in neither. paused is the file's row,
   * not this object's cache. Rejects when the queue is closed.
   */
  async queueStats(signal?: AbortSignal): Promise<QueueStats> {
    signal?.throwIfAborted()
    this.#open()
    const row = await retryBusy(() => (this.#file.closed ? null : this.#stmt("stats").get(this.name)))
    if (!row) throw closedError()
    return toStats(row)
  }

  /**
   * One page of jobs in state. pending: hand-out order; processing: row id
   * order; completed, failed (cancelled too, state "cancelled") and
   * cancelled: newest finish first. offset below 0 or limit below 1 gives an
   * empty page. Ended pages are the kept rows (removeOnComplete false); a job
   * with an outcome record also gets its errors and result. Rejects on a
   * closed queue and on "waiting" (no such state here).
   */
  async jobs(state: JobState, offset: number, limit: number, signal?: AbortSignal): Promise<JobRecord[]> {
    signal?.throwIfAborted()
    if (!listable.has(state)) throw new Error(`sqliteq: unknown job state "${state}"`)
    this.#open()
    if (!(offset >= 0) || !(limit >= 1)) return []
    const page = await retryBusy(() => (this.#file.closed ? null : listJobs(this.#file.db, this.table, this.#jobsTable, this.priority, state, offset, limit)))
    if (!page) throw closedError()
    return page
  }

  #open(): void {
    if (this.#closed || this.#file.closed) throw closedError()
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
   * restarts its totals; a pause stays. A purged workflow task or undo ends
   * cancelled ("queue purged"), so its workflow goes on (Go Purge). The
   * workflow store is the registered one, or one opened for the purge when
   * the scope has workflow tables. Rejects, deleting nothing, when they exist
   * but no store opens.
   */
  purge(): Promise<void> {
    return purgeQueue(this)
  }

  /**
   * @internal The purge's delete, in the caller's transaction: returns the
   * workflow tags of the queued and running items it deletes. Then call
   * purged() once the transaction committed.
   */
  purgeIn(): WfTag[] {
    const tags = this.workflowTags()
    for (const t of this.#tables) this.#file.db.exec(`DELETE FROM ${t}`)
    this.#stmt("purge").run(this.name)
    return tags
  }

  /** @internal Claimed rows are gone. */
  purged(): void {
    this.#ids.clear()
  }

  /** @internal Tags of the queued and running workflow items, in queue order. Sync read. */
  workflowTags(): WfTag[] {
    const tags: WfTag[] = []
    for (const r of this.#stmt("wfTags").all()) {
      const tag = workflowTag(text(r.data))
      if (tag) tags.push(tag)
    }
    return tags
  }

  /** @internal Whether a pending or processing row holds job id. Sync read. */
  holds(jobId: string): boolean {
    return Number(this.#stmt("live").get(jobId)!.n) > 0
  }

  /**
   * @internal A workflow item under its job id, in the caller's transaction
   * (Go enqueueTx). True when stored, or when the row holding the id is the
   * same workflow item (same wf, task and undo); false when another job holds
   * it. Throws on an I/O error.
   */
  pushIn(item: string, priority: number, id: string): boolean {
    const now = stamp(new Date())
    const data = encoder.encode(item)
    const args = this.priority ? [data, now, now, id, priority] : [data, now, now, id]
    if (Number(this.#stmt("insert").run(...args).changes) > 0) return true
    const held = this.#stmt("heldData").get(id)
    const have = held ? workflowTag(text(held.data)) : null
    const want = workflowTag(item)
    return have !== null && want !== null && have.wf === want.wf && have.task === want.task && have.undo === want.undo
  }

  /**
   * @internal pushIn in a write of its own. null: the queue or file is closed,
   * nothing stored.
   */
  async pushWorkflow(item: string, priority: number, id: string): Promise<boolean | null> {
    if (this.#closed) return null
    let ok: boolean | null = null
    await write(this.#file, () => {
      ok = this.pushIn(item, priority, id)
      return true
    }, false)
    return ok
  }

  /**
   * @internal Ends the processing row of ackId (as acknowledge, reject or
   * acknowledgeCancelled; result kept in its record), in the caller's
   * transaction. null: ackId is no row id. Else whether the row was ours.
   */
  finishIn(ackId: string, state: OutcomeState, reason: string, result?: string): boolean | null {
    const id = parseAckID(ackId)
    if (id === 0) return null
    const jid = this.#ids.get(id)
    // Taken even if the transaction rolls back: a rerun then reads the row
    this.#ids.delete(id)
    if (!this.#end(id, jid, state, reason, new Date(), result === undefined ? null : encoder.encode(result))) return false
    if (state !== "completed") this.#stmt("tally").run("failed")
    return true
  }

  /** @internal finishIn in a write of its own; false when no such row (or a closed file). */
  settle(ackId: string, state: OutcomeState, reason: string, result?: string): Promise<boolean> {
    return this.#finish(ackId, state, reason, result === undefined ? null : encoder.encode(result))
  }

  /** @internal The open file. */
  get file(): OpenFile {
    return this.#file
  }

  /**
   * fn(paused) runs each time this object sees the pause change: its own
   * pause or resume, a pop the pause row refused, or the poll (which reads
   * the row while the cache says paused, so a resume from another process
   * reaches it within 50 ms). fn(false) also runs, with no change, when a
   * sweep put rows back in an unpaused queue (a dead owner's, or another
   * process's hand-back), so a bound VarMQ worker reads len() again and
   * pulls. Returns the cancel. fn must not block.
   * ponytail: borrows VarMQ's PauseNotifier hook for that wake, as Go does.
   * Upgrade path: a wake interface of its own in VarMQ's contract.
   */
  onPauseChange(fn: (paused: boolean) => void): () => void {
    const h = (p: boolean) => fn(p) // one entry per call, as Go's pointer key
    this.#hooks.add(h)
    return () => void this.#hooks.delete(h)
  }

  /**
   * Stops every pop of the queue, in every process on the file, until
   * resume. Adds, acks, rejects and recovery work as before; purge keeps the
   * pause. Idempotent: the first pause time is kept. Resolves once the row
   * is stored.
   */
  pause(): Promise<void> {
    return this.#setPauseRow(true)
  }

  /** Undoes pause. Idempotent. */
  resume(): Promise<void> {
    return this.#setPauseRow(false)
  }

  /** Whether the queue is paused, as this object last saw it. No I/O. */
  paused(): boolean {
    return this.#paused
  }

  async #setPauseRow(p: boolean): Promise<void> {
    if (this.#closed) throw new Error("sqliteq: queue is closed")
    const ok = await write(
      this.#file,
      () => {
        if (p) this.#stmt("pause").run(Date.now())
        else this.#stmt("resume").run()
        return true
      },
      true,
      (ok) => ok && this.#setPaused(p),
    )
    if (!ok) throw new Error("sqliteq: file is closed")
  }

  // Sets the cache; on a change starts the poll (paused) and calls the hooks.
  // Every read and write of the row sets it in its own sync step, so a stale
  // read never overwrites a newer one.
  #setPaused(p: boolean): void {
    if (this.#paused === p) return
    this.#paused = p
    if (p) this.#watchers.ensure()
    this.#emit(p)
  }

  #emit(p: boolean): void {
    for (const h of [...this.#hooks]) {
      if (!this.#hooks.has(h)) continue
      try {
        h(p)
      } catch (err) {
        console.error(`sqliteq: pause hook of ${this.name}: ${(err as Error).message}`)
      }
    }
  }

  // The poll's read of the pause row
  #pollPause(): void {
    this.#setPaused(this.#stmt("pausedAt").get() !== undefined)
  }

  /**
   * @internal The poll's sweep: retention and expired cancel marks, in the
   * file's write order. Rejects when busy runs out; the next sweep goes on.
   */
  retain(): Promise<void> {
    return write(
      this.#file,
      () => {
        const now = Date.now()
        trim(this.#file.db, this.#jobsTable, now)
        this.#stmt("unmarkOld").run(now)
        return true
      },
      false,
    ).then(() => {})
  }

  /** @internal Whether the poll timer runs. */
  get polling(): boolean {
    return this.#watchers.polling
  }

  /**
   * fn runs once when job id completes, fails or is cancelled through any
   * queue object on this file, in this process or another. A record still
   * kept is reported even if it ended before the call (at the next turn). New
   * records are polled every 50 ms. After fn the watch ends; the returned
   * cancel stops it early. An empty id, or a closed queue, watches nothing.
   * close() drops watches without calling fn.
   */
  watchOutcome(id: string, fn: (outcome: JobOutcome) => void): () => void {
    return this.#closed ? () => {} : this.#watchers.watch(id, fn)
  }

  /**
   * Marks job id cancelled for 24 h. A waiting job is dropped by the pop that
   * would hand it out (outcome cancelled); onCancel hooks of every queue
   * object on the file learn of a running one, which ends only if its worker
   * stops it. Rejects with JobEndedError when its outcome record shows it
   * ended. An unknown id is marked too: a later enqueue of it is dropped,
   * unless one with an id stores it (that clears the mark).
   */
  async cancelJob(id: string): Promise<void> {
    if (id === "") throw new Error("sqliteq: empty job id")
    if (this.#closed) throw new Error("sqliteq: queue is closed")
    let ended = false
    const ok = await write(
      this.#file,
      () => {
        ended = this.#stmt("outcome").get(id) !== undefined // every record is an end
        if (ended) return false
        const now = Date.now()
        this.#stmt("unmarkOld").run(now)
        // REPLACE deletes an older mark of id, so the new one takes a new seq and reaches onCancel again
        this.#stmt("cancel").run(id, now + cancelTtlMs)
        return true
      },
      false,
    )
    if (ended) throw new JobEndedError()
    if (!ok) throw new Error("sqliteq: file is closed")
  }

  /**
   * fn gets the job id of each cancel request made after the call, through
   * any queue object on this file, until the returned stop. Marks are polled
   * every 50 ms. A mark gone by the poll (the job finished or was re-added)
   * is never reported. A closed queue, or a failed first read, reports
   * nothing.
   */
  onCancel(fn: (jobId: string) => void): () => void {
    return this.#closed ? () => {} : this.#watchers.onCancel(fn)
  }

  /** @internal A sweep put rows back: drop stale handed-out ids, then call the hooks (not while paused). */
  wake(): void {
    if (this.#closed) return
    this.#prune()
    if (!this.#paused) this.#emit(false)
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
   * file stays open for its Queues. Sync: closed on return; the promise is
   * IPersistentQueue's shape.
   */
  close(): Promise<void> {
    this.#closed = true
    this.#watchers.close()
    return Promise.resolve()
  }
}

// A valid workflow item under its tag's job id: a cancel mark never drops it,
// the workflow decides its end (Go markedDrop).
function isWorkflowItem(jid: string, data: string): boolean {
  const tag = workflowTag(data)
  return tag !== null && tagJobId(tag) === jid
}

/** A priority queue: lower numbers first, equal priorities in insert order. */
export class PriorityQueue extends Queue implements IPersistentPriorityQueue {
  /** Stores a payload at a priority (integer; enqueue stores at 0). */
  enqueueWithPriority(payload: string, priority: number, id: string): Promise<boolean> {
    return this.store(payload, priority, id)
  }
}
