import type { DB } from "./driver.ts"

// Job id of a stored row, and outcome records, as Go sqliteq (outcome.go).

/** How a job ended. */
export type OutcomeState = "completed" | "failed" | "cancelled"

/** How a job ended: one outcome record. result: the JSON text a result worker left. */
export interface JobOutcome {
  id: string
  state: OutcomeState
  error?: string
  result?: string
}

/**
 * What cancelJob rejects with for a job whose outcome record shows it ended.
 * VarMQ's own class of this name is what its handle catches by instanceof.
 * ponytail: this package has no import of @goptics/varmq yet, so the class
 * is local and an `instanceof` against VarMQ's fails. Upgrade path: import
 * the peer's class once the package depends on it.
 */
export class JobEndedError extends Error {
  constructor() {
    super("varmq: job already ended")
    this.name = "JobEndedError"
  }
}

// Retention (spec 5 defaults); cancelled records count as failed.
const keepCompleted = 1000
const keepCompletedAge = 24 * 3600_000
const keepFailed = 10000
const keepFailedAge = 7 * 24 * 3600_000
// The count limit never drops a record younger than this, so a burst can't
// trim one before a poll reads it.
const trimFloor = 60_000

/** Records written between two trims of a queue object; its first record trims too. */
export const trimEvery = 100

/**
 * Retention of the jobs table, in the caller's transaction: per state group,
 * records past the age limit and those past the newest N older than
 * trimFloor. Each group is a range of the group index, so the cost is
 * O(log n + N), never a walk of the table. now: Unix ms.
 */
export function trim(db: DB, jobs: string, now: number): void {
  const floor = now - trimFloor
  for (const [grp, keep, age] of [
    [0, keepCompleted, keepCompletedAge],
    [1, keepFailed, keepFailedAge],
  ] as const) {
    // The group expression is written as the index's, or SQLite does not use it
    const where = `(state <> 'completed') = ${grp}`
    const oldest = db.prepare(`SELECT MIN(finished_at) AS m FROM ${jobs} WHERE ${where}`).get()!.m
    if (oldest === null || Number(oldest) > floor) continue // ages >= trimFloor: nothing can go
    db.prepare(`DELETE FROM ${jobs} WHERE ${where} AND finished_at <= ?`).run(now - age)
    // The keep-th newest; ties on finished_at break by seq
    const nth = db
      .prepare(`SELECT finished_at, seq FROM ${jobs} WHERE ${where} ORDER BY finished_at DESC, seq DESC LIMIT 1 OFFSET ${keep - 1}`)
      .get()
    if (!nth) continue // keep or fewer
    const at = Number(nth.finished_at)
    db.prepare(`DELETE FROM ${jobs} WHERE ${where} AND finished_at <= ? AND (finished_at, seq) < (?, ?)`).run(Math.min(at, floor), at, Number(nth.seq))
  }
}

const decoder = new TextDecoder()

/** BLOB -> string; Go may have stored a Go string as TEXT. */
export const text = (v: unknown): string => (typeof v === "string" ? v : decoder.decode(v as Uint8Array))

/** Row's Job ID: the job_id column, else the envelope "id" of a JSON object payload; "" when none. */
export function jobIDOf(onceID: string | null, payload: string): string {
  if (onceID !== null) return onceID
  if (payload[0] !== "{") return ""
  // varmq's envelope of a job with no ID: "id" first and empty. Any parse
  // gives "" too, unless a later key folds to "id"
  if (payload.startsWith(noIDPrefix) && !mayBeIDKey(payload.slice(noIDPrefix.length))) return ""
  return envelopeId(payload)
}

const noIDPrefix = `{"id":""`

// A string that could be key "id": starts i, I or an escape. Conservative; false is exact.
function mayBeIDKey(s: string): boolean {
  for (let i = s.indexOf('"'); i >= 0 && i + 1 < s.length; i = s.indexOf('"', i + 1)) {
    const c = s[i + 1]
    if (c === "i" || c === "I" || c === "\\") return true
  }
  return false
}

const isIDKey = (k: string) => k.length === 2 && (k[0] === "i" || k[0] === "I") && (k[1] === "d" || k[1] === "D")

/**
 * What Go's json.Unmarshal into struct{ID string `json:"id"`} leaves in ID.
 * Keys match "id" in ASCII case; the last matching string key in document
 * order wins; null leaves ID alone; any other value type, or invalid JSON, is
 * an error, which jobIDOf reads as "". Checked against Go 1.27.
 * ponytail: JSON.parse only validates; a hand scan of the top-level keys gives
 * the document order it hides. Swap for a streaming parser if payloads get huge.
 */
function envelopeId(text: string): string {
  try {
    JSON.parse(text)
  } catch {
    return ""
  }
  const ws = /[ \t\n\r]*/y
  const skip = (i: number) => ((ws.lastIndex = i), ws.test(text), ws.lastIndex)
  let id = ""
  let i = skip(1)
  while (text[i] !== "}") {
    const keyEnd = stringEnd(text, i)
    const key = JSON.parse(text.slice(i, keyEnd)) as string
    i = skip(skip(keyEnd) + 1) // past the colon
    const end = valueEnd(text, i)
    if (isIDKey(key)) {
      if (text[i] === '"') id = JSON.parse(text.slice(i, end)) as string
      else if (text.slice(i, end) !== "null") return "" // type error
    }
    i = skip(end)
    if (text[i] === ",") i = skip(i + 1)
  }
  return id
}

// Index after the closing quote of the string at i.
function stringEnd(text: string, i: number): number {
  for (i++; text[i] !== '"'; i++) if (text[i] === "\\") i++
  return i + 1
}

// Index after the JSON value at i (the text is valid JSON).
function valueEnd(text: string, i: number): number {
  const c = text[i]
  if (c === '"') return stringEnd(text, i)
  if (c === "{" || c === "[") {
    let depth = 0
    for (; ; i++) {
      const d = text[i]
      if (d === '"') i = stringEnd(text, i) - 1
      else if (d === "{" || d === "[") depth++
      else if (d === "}" || d === "]") if (--depth === 0) return i + 1
    }
  }
  while (i < text.length && !",} \t\n\r".includes(text[i]!)) i++
  return i
}
