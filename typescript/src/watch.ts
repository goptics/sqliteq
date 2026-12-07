import type { StatementSync } from "node:sqlite"
import { isBusy } from "./driver.ts"
import type { OpenFile } from "./file.ts"
import type { JobOutcome, OutcomeState } from "./outcome.ts"

// Outcome watches and cancel hooks of one queue object, and the one timer
// that serves them (Go outcome.go poll). SQLite has no pub/sub: the timer
// reads the outcome and cancel tables by seq, the pause row while the queue
// object's cache says paused, and sweeps retention. It runs only while a
// watch, a hook, or a paused cache needs it. Every read is sync: a busy one
// is skipped to the next tick.

const pollEvery = 50
const pollBatch = 1000 // rows one read returns; an outcome poll reads again until fewer
const sweepEvery = 60_000

/** Cap of the marks one cancel poll reads (and, as Go's, of the drops of one claim). */
export const maxDrops = 1000

interface Watch {
  fn: (o: JobOutcome) => void
  done: boolean
}

interface Hook {
  fn: (jobId: string) => void
  from: number // gets marks with seq above it
}

/** What the timer asks of its queue object. */
export interface Owner {
  paused(): boolean
  pollPause(): void
  retain(): void
}

const noop = (): void => {}
export class Watchers {
  readonly #file: OpenFile
  readonly #owner: Owner
  readonly #jobs: string
  readonly #cancelled: string
  readonly #byId = new Map<string, Set<Watch>>()
  readonly #hooks = new Set<Hook>()
  // Ids a by-id read must cover: a new watch's record may predate the cursor
  readonly #pending = new Set<string>()
  readonly #stmts = new Map<string, StatementSync>()
  #outSeq = 0 // newest outcome record seq a poll has read
  #lastSeq = 0 // newest cancel mark seq a poll has read
  #timer: ReturnType<typeof setInterval> | null = null
  #soon: ReturnType<typeof setImmediate> | null = null
  #swept = 0
  #closed = false

  constructor(file: OpenFile, owner: Owner, jobs: string, cancelled: string) {
    this.#file = file
    this.#owner = owner
    this.#jobs = jobs
    this.#cancelled = cancelled
  }

  #stmt(sql: string): StatementSync {
    let s = this.#stmts.get(sql)
    if (!s) this.#stmts.set(sql, (s = this.#file.db.prepare(sql)))
    return s
  }

  /**
   * fn runs once when job id completes, fails or is cancelled through any
   * queue object on the file, in this process or another. A record still
   * kept is reported even if it ended before the call (at the next turn). An
   * empty id, or a closed queue, watches nothing.
   */
  watch(id: string, fn: (o: JobOutcome) => void): () => void {
    if (id === "" || this.#closed || this.#file.closed) return noop
    if (this.#byId.size === 0) {
      // No poll moved the cursor while nothing was watched: start it at the
      // newest record. Older ones are this watch's by-id read
      try {
        this.#outSeq = Number(this.#stmt(`SELECT MAX(seq) AS m FROM ${this.#jobs}`).get()!.m ?? 0)
      } catch {
        // an older cursor reads more rows, never fewer
      }
    }
    const w: Watch = { fn, done: false }
    let set = this.#byId.get(id)
    if (!set) this.#byId.set(id, (set = new Set()))
    set.add(w)
    this.ensure()
    this.#pending.add(id)
    this.#soon ??= setImmediate(() => {
      this.#soon = null
      this.#quietly(() => this.#readPending())
    })
    return () => {
      if (w.done) return
      w.done = true
      const s = this.#byId.get(id)
      s?.delete(w)
      if (s?.size === 0) this.#byId.delete(id)
    }
  }

  /**
   * fn gets the job id of each cancel request made after the call, through
   * any queue object on the file, until the returned stop. A mark gone by the
   * poll (the job finished or was re-added) is never reported. A closed
   * queue, or a failed first read, reports nothing.
   */
  onCancel(fn: (jobId: string) => void): () => void {
    if (this.#closed || this.#file.closed) return noop
    let last: number
    try {
      last = Number(this.#stmt(`SELECT MAX(seq) AS m FROM ${this.#cancelled}`).get()!.m ?? 0)
    } catch {
      return noop // 0 would replay every live mark
    }
    const h: Hook = { fn, from: last }
    if (this.#hooks.size === 0) this.#lastSeq = last // no poll read marks for anyone since
    this.#hooks.add(h)
    this.ensure()
    return () => void this.#hooks.delete(h)
  }

  get polling(): boolean {
    return this.#timer !== null
  }

  /** Starts the timer if none runs. */
  ensure(): void {
    if (this.#timer || this.#closed) return
    this.#swept = Date.now()
    this.#timer = setInterval(() => this.#tick(), pollEvery)
    this.#timer.unref()
  }

  /** Drops every watch and hook without calling it, and stops the timer. */
  close(): void {
    this.#closed = true
    this.#stop()
    if (this.#soon) clearImmediate(this.#soon)
    this.#soon = null
    for (const set of this.#byId.values()) for (const w of set) w.done = true
    this.#byId.clear()
    this.#hooks.clear()
    this.#pending.clear()
  }

  #stop(): void {
    if (this.#timer) clearInterval(this.#timer)
    this.#timer = null
  }

  // A busy or failed read is tried again next tick (Go ignores them too)
  #quietly(fn: () => void): void {
    try {
      fn()
    } catch (err) {
      if (!isBusy(err) && !this.#file.closed) console.error(`sqliteq: poll of ${this.#jobs}: ${(err as Error).message}`)
    }
  }

  #tick(): void {
    if (this.#closed || this.#file.closed) return this.#stop()
    const paused = this.#owner.paused()
    if (this.#byId.size === 0 && this.#hooks.size === 0 && !paused) return this.#stop()
    if (this.#byId.size > 0) {
      this.#quietly(() => this.#pollOutcomes())
      this.#quietly(() => this.#readPending()) // ids the cursor skipped
    }
    if (this.#hooks.size > 0) this.#quietly(() => this.#pollCancels())
    if (paused) this.#quietly(() => this.#owner.pollPause())
    if (Date.now() - this.#swept >= sweepEvery) {
      this.#swept = Date.now()
      this.#owner.retain()
    }
  }

  // The records newer than the cursor, in pollBatch reads
  #pollOutcomes(): void {
    const read = this.#stmt(`SELECT seq, job_id, state, error, result FROM ${this.#jobs} WHERE seq > ? ORDER BY seq LIMIT ${pollBatch}`)
    for (;;) {
      const rows = read.all(this.#outSeq)
      if (rows.length === 0) return
      this.#outSeq = Math.max(this.#outSeq, Number(rows[rows.length - 1]!.seq))
      for (const r of rows) if (this.#byId.has(r.job_id as string)) this.#deliver(toOutcome(r))
      if (rows.length < pollBatch) return
    }
  }

  // The records of the pending ids still watched, in pollBatch chunks. A
  // failed read keeps its ids pending for the next tick. An id with no record
  // is dropped: its record, when written, is newer than the cursor.
  #readPending(): void {
    const ids = [...this.#pending].filter((id) => this.#byId.has(id))
    this.#pending.clear()
    for (let i = 0; i < ids.length; i += pollBatch) {
      const chunk = ids.slice(i, i + pollBatch)
      let rows: Record<string, unknown>[]
      try {
        rows = this.#byIds(chunk)
      } catch (err) {
        for (const id of ids.slice(i)) this.#pending.add(id)
        throw err
      }
      for (const r of rows) this.#deliver(toOutcome(r))
    }
  }

  // One prepared statement for any count, the ids as a JSON array.
  // ponytail: Go reads an id JSON would not round-trip (NUL, bad UTF-8) from
  // an IN list. node:sqlite reads such an id back cut or changed, and
  // differently per runtime, so its outcome could not be matched anyway.
  #byIds(ids: string[]): Record<string, unknown>[] {
    return this.#stmt(`SELECT job_id, state, error, result FROM ${this.#jobs} WHERE job_id IN (SELECT value FROM json_each(?))`).all(JSON.stringify(ids))
  }

  // Ends the watches of out.id: each fn runs once. The watches go first, so
  // an fn may watch the id again.
  #deliver(out: JobOutcome): void {
    const set = this.#byId.get(out.id)
    if (!set) return
    this.#byId.delete(out.id)
    for (const w of set) {
      if (w.done) continue
      w.done = true
      try {
        w.fn(out)
      } catch (err) {
        console.error(`sqliteq: outcome watch of ${out.id}: ${(err as Error).message}`)
      }
    }
  }

  // The live marks newer than the cursor go to the hooks whose from is below
  // them. One read of at most maxDrops per tick.
  #pollCancels(): void {
    const marks = this.#stmt(`SELECT seq, job_id FROM ${this.#cancelled} WHERE seq > ? AND expires_at > ? ORDER BY seq LIMIT ${maxDrops}`).all(
      this.#lastSeq,
      Date.now(),
    )
    if (marks.length === 0) return
    this.#lastSeq = Math.max(this.#lastSeq, Number(marks[marks.length - 1]!.seq))
    for (const h of [...this.#hooks]) {
      for (const m of marks) {
        if (!this.#hooks.has(h)) break // stopped by an earlier call
        if (Number(m.seq) <= h.from) continue
        try {
          h.fn(m.job_id as string)
        } catch (err) {
          console.error(`sqliteq: cancel hook of ${this.#jobs}: ${(err as Error).message}`)
        }
      }
    }
  }
}

// result: BLOB (Go) or TEXT
const decoder = new TextDecoder()

function toOutcome(r: Record<string, unknown>): JobOutcome {
  const out: JobOutcome = { id: r.job_id as string, state: r.state as OutcomeState }
  if (r.error !== null && r.error !== undefined) out.error = r.error as string
  if (r.result !== null && r.result !== undefined) {
    out.result = typeof r.result === "string" ? r.result : decoder.decode(r.result as Uint8Array)
  }
  return out
}
