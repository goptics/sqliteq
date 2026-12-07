import type { DB } from "./driver.ts"
import { jobIDOf, text } from "./outcome.ts"

// Queue inspection as Go sqliteq (inspect.go), shaped as VarMQ's TS
// QueueInspector. The types are local copies: this package has no import of
// @goptics/varmq yet.

export type JobState = "pending" | "processing" | "completed" | "failed" | "waiting" | "cancelled"

/** Jobs per state right now: kept rows only. cancelled counts under failed. */
export interface JobCounts {
  pending: number
  processing: number
  completed: number
  failed: number
}

/** Jobs since the queue's last purge (or first open). */
export interface JobTotals {
  submitted: number
  completed: number
  failed: number
}

/** pausedAt: Unix ms of the pause row, omitted when not paused. */
export interface QueueStats {
  counts: JobCounts
  totals: JobTotals
  paused: boolean
  pausedAt?: number
}

export interface JobError {
  attempt: number
  /** Unix ms. */
  at: number
  error: string
}

/** One job. Times are Unix ms, omitted when unknown. payload and result are parsed JSON. */
export interface JobRecord {
  id: string
  state: JobState
  payload: unknown
  enqueuedAt?: number
  startedAt?: number
  finishedAt?: number
  attempts: number
  errors?: JobError[]
  result?: unknown
  /** Byte length of the stored result JSON. */
  resultSize?: number
}

type Row = Record<string, unknown>

/** The stats row (queue.ts "stats" statement) as QueueStats. */
export function toStats(r: Row): QueueStats {
  const total = (v: number) => Math.max(v, 0) // below 0 only on a file a build without these counters changed
  const submitted = Number(r.submitted)
  const failed = Number(r.failed_total)
  const pending = Number(r.pending)
  const processing = Number(r.processing)
  const s: QueueStats = {
    counts: { pending, processing, completed: Number(r.completed), failed: Number(r.failed) },
    totals: {
      submitted: total(submitted),
      completed: total(submitted - pending - processing - failed - Number(r.other)),
      failed: total(failed),
    },
    paused: r.paused_at !== null,
  }
  if (s.paused && Number(r.paused_at) > 0) s.pausedAt = Number(r.paused_at)
  return s
}

// 2006-01-02[ T]15:04[:05[.fff]][+07:00], the layouts Go's driver reads (a trailing Z is cut first).
const stampRe = /^(\d{4})-(\d\d)-(\d\d)(?:[ T](\d\d):(\d\d)(?::(\d\d)(?:\.(\d+))?)?)?(?:([+-])(\d\d):(\d\d))?$/

/**
 * A created_at / updated_at value as Unix ms; 0 when NULL or not a time.
 * Text is the form Go writes (fraction optional); an integer is read as the
 * Go driver does: over 1e12 in ms, else in s.
 */
export function timeMs(v: unknown): number {
  if (typeof v === "number") return Math.abs(v) > 1e12 ? v : v * 1000
  if (typeof v !== "string") return 0
  const m = stampRe.exec(v.endsWith("Z") ? v.slice(0, -1) : v)
  if (!m) return 0
  const [, y, mo, d, h = "0", mi = "0", sec = "0", frac = "", sign, oh = "0", om = "0"] = m
  const ms = Date.UTC(+y!, +mo! - 1, +d!, +h, +mi, +sec, +frac.slice(0, 3).padEnd(3, "0"))
  return sign ? ms - (sign === "-" ? -1 : 1) * (+oh * 60 + +om) * 60_000 : ms
}

/**
 * Payload and enqueue time of a stored item: an envelope's data and
 * enqueued_at (an object with status and data keys, matched in any ASCII
 * case as Go does), else the item itself if it is JSON, else the item as a
 * string.
 * ponytail: payload is JSON.parse'd, so a number beyond a double loses
 * digits where Go keeps the bytes verbatim; Go also folds a few non-ASCII
 * letters in key names, this does not. Upgrade path: a scanner that slices
 * the source text, as outcome.ts envelopeId does.
 */
function unwrap(item: string): { payload: unknown; at: number } {
  let v: unknown
  try {
    v = JSON.parse(item)
  } catch {
    return { payload: item, at: 0 }
  }
  if (typeof v !== "object" || v === null || Array.isArray(v)) return { payload: v, at: 0 }
  let status = false
  let hasData = false
  let data: unknown
  let at: unknown
  for (const [k, x] of Object.entries(v)) {
    const key = k.toLowerCase()
    if (key === "status") status = true
    else if (key === "data") [hasData, data] = [true, x]
    else if (key === "enqueued_at") at = x
  }
  if (!status || !hasData) return { payload: v, at: 0 }
  return { payload: data, at: Number.isSafeInteger(at) ? (at as number) : 0 }
}

const pageOrder: Record<string, [where: string, order: string]> = {
  processing: ["status = 'processing'", "id"],
  completed: ["status = 'completed'", "updated_at DESC, id DESC"],
  failed: ["status IN ('failed', 'cancelled')", "updated_at DESC, id DESC"],
  cancelled: ["status = 'cancelled'", "updated_at DESC, id DESC"],
}

const encoder = new TextEncoder()

/**
 * Reads one page of jobs (sync, read only: safe to run again after a busy
 * failure). state is pending, processing, completed, failed or cancelled.
 * A job without an id, once handed out, goes by its row id (its ack id).
 * Attempts are 0 pending, else 1 (not counted); an ended row's start is lost.
 * ponytail: ended pages sort by updated_at, unindexed, and statements are
 * prepared per call; cache and index if kept rows or call rates grow.
 */
export function listJobs(
  db: DB,
  table: string,
  jobsTable: string,
  priority: boolean,
  state: JobState,
  offset: number,
  limit: number,
): JobRecord[] {
  const [where, order] = state === "pending" ? ["status = 'pending'", priority ? "priority, id" : "id"] : pageOrder[state]!
  const rows = db
    .prepare(`SELECT id, data, job_id, status, created_at, updated_at FROM ${table} WHERE ${where} ORDER BY ${order} LIMIT ? OFFSET ?`)
    .all(Math.min(Math.floor(limit), Number.MAX_SAFE_INTEGER), Math.floor(offset)) as Row[]

  const out: JobRecord[] = []
  const ended: JobRecord[] = [] // ended jobs with an id: outcome record lookup
  for (const r of rows) {
    const data = text(r.data)
    const { payload, at } = unwrap(data)
    const j: JobRecord = { id: jobIDOf((r.job_id ?? null) as string | null, data), state: r.status as JobState, payload, attempts: 0 }
    const enq = at || timeMs(r.created_at)
    if (enq > 0) j.enqueuedAt = enq
    if (state !== "pending") {
      j.attempts = 1
      const t = timeMs(r.updated_at)
      if (state === "processing") {
        if (t > 0) j.startedAt = t
      } else {
        if (t > 0) j.finishedAt = t
        if (j.id !== "") ended.push(j)
      }
      // A handed-out job with no id goes by its ack id
      if (j.id === "") j.id = String(r.id)
    }
    out.push(j)
  }
  if (ended.length > 0) addRecords(db, jobsTable, ended)
  return out
}

// Gives each job its outcome record's error and result, when the record has
// its state; retention may have trimmed the record.
function addRecords(db: DB, jobsTable: string, jobs: JobRecord[]): void {
  const recs = db
    .prepare(`SELECT job_id, state, error, result FROM ${jobsTable} WHERE job_id IN (SELECT value FROM json_each(?))`)
    .all(JSON.stringify(jobs.map((j) => j.id))) as Row[]
  const byId = new Map(recs.map((r) => [r.job_id as string, r]))
  for (const j of jobs) {
    const r = byId.get(j.id)
    if (!r || r.state !== j.state) continue
    if (r.error !== null) j.errors = [{ attempt: 1, at: j.finishedAt ?? 0, error: r.error as string }]
    if (r.result === null) continue
    // BLOB (Go and this port) or TEXT
    const json = text(r.result)
    try {
      j.result = JSON.parse(json)
      j.resultSize = typeof r.result === "string" ? encoder.encode(json).length : (r.result as Uint8Array).byteLength
    } catch {
      // not JSON: another writer's; no result shown
    }
  }
}
