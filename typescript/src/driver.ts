import { DatabaseSync } from "node:sqlite"

export type DB = DatabaseSync

// Sync calls freeze the event loop while they wait on another process's
// write lock. So a file runs with a short busy timeout, and async paths
// retry from a timer.
const shortBusyMs = 20
const patientBusyMs = 5000
const retryStepMs = 25
const retryBudgetMs = 5000

/**
 * Opens a database file as Go sqliteq does: WAL, synchronous NORMAL, checkpoint
 * size. node:sqlite on Node and on Bun. Leaves the short busy timeout set.
 */
export function openDb(path: string, checkpointPages: number): DB {
  const db = new DatabaseSync(path)
  // Patient for the mode switch; schema init of a queue is patient too (patiently)
  db.exec(
    `PRAGMA busy_timeout=${patientBusyMs}; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=${checkpointPages}; PRAGMA busy_timeout=${shortBusyMs}`,
  )
  return db
}

/** Runs a sync fn (schema init) with the long busy timeout, then back to the short one. */
export function patiently<T>(db: DB, fn: () => T): T {
  db.exec(`PRAGMA busy_timeout=${patientBusyMs}`)
  try {
    return fn()
  } finally {
    db.exec(`PRAGMA busy_timeout=${shortBusyMs}`)
  }
}

/** Runs fn in one IMMEDIATE transaction; rolls back when it throws. */
export function immediate<T>(db: DB, fn: () => T): T {
  db.exec("BEGIN IMMEDIATE")
  try {
    const out = fn()
    db.exec("COMMIT")
    return out
  } catch (err) {
    try {
      db.exec("ROLLBACK")
    } catch {
      // the error that got us here is the one to report
    }
    throw err
  }
}

/** SQLITE_BUSY or SQLITE_LOCKED: Node and Bun set errcode; the message is the fallback. */
export function isBusy(err: unknown): boolean {
  if (typeof err !== "object" || err === null) return false
  const e = err as { errcode?: unknown; errno?: unknown; message?: unknown }
  for (const c of [e.errcode, e.errno]) {
    if (typeof c === "number" && ((c & 0xff) === 5 || (c & 0xff) === 6)) return true
  }
  return typeof e.message === "string" && e.message.includes("database is locked")
}

/**
 * Runs fn, which must be safe to run again after a busy failure (it changed
 * nothing). On busy, waits 25 ms off the event loop and tries again, for 5 s
 * in all; then rejects with the busy error.
 */
export async function retryBusy<T>(fn: () => T): Promise<T> {
  const start = Date.now()
  for (;;) {
    try {
      return fn()
    } catch (err) {
      if (!isBusy(err) || Date.now() - start >= retryBudgetMs) throw err
    }
    await new Promise((r) => setTimeout(r, retryStepMs))
  }
}

// created_at / updated_at as Go writes them: 2006-01-02 15:04:05.000+00:00, UTC.
export function stamp(d: Date): string {
  return d.toISOString().replace("T", " ").replace("Z", "+00:00")
}
