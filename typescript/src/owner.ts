import { immediate, patiently, retryBusy, stamp } from "./driver.ts"
import type { OpenFile } from "./file.ts"
import type { Queue } from "./queue.ts"

// Owners and heartbeats, as Go sqliteq owner.go (same SQL; a Go and a TS
// process share a file). Each file in a process has a random owner id,
// stored on every row it claims. An owner that claims keeps a row in
// __sqliteq_owners, renewed by the sweep; a process that never claims writes
// none. The sweep runs on a table's first open, then every hb/6: it drops
// owner rows that ran out and requeues processing rows whose owner has no
// live row. A sweep that dropped an owner or requeued rows moves
// __sqliteq_clock.moved; every process that sees it move reads its open
// tables once and wakes its queues. Times: wall clock, Unix ms.
//
// ponytail: the heartbeat timer runs on the main event loop. A sync handler
// that blocks longer than the timeout lets other processes take this owner
// for dead and run its held jobs again. beat() before a claim stops new rows
// going out under a dead owner, not the double run. Upgrade path: renew the
// owner row from a worker_thread with its own connection.

// A beat clears shifted: the owner is alive, so the next stall may move its
// heartbeat on again
const beatQuery = `INSERT INTO __sqliteq_owners (id, expires_at) VALUES (?, CAST(unixepoch('subsec') * 1000 AS INTEGER) + ?)
		ON CONFLICT (id) DO UPDATE SET expires_at = excluded.expires_at, shifted = 0`

// NULL NOT IN an empty set is true, so the ticker sweep names NOT NULL
const dead = "owner NOT IN (SELECT id FROM __sqliteq_owners WHERE expires_at > ?)"

/** Heartbeat timeout in whole ms, as Go's Duration.Milliseconds(). */
const hbMs = (f: OpenFile) => Math.trunc(f.heartbeatMs)

/** Sweep interval, ms. */
export const sweepEvery = (f: OpenFile) => f.heartbeatMs / 6

// Longest gap between two sweeps of the file that counts as normal.
// ponytail: the limit comes from this process's own timeout. A process with
// a short timeout that opens a file swept at a longer interval moves the
// heartbeats on once, which delays a reap by that gap. Upgrade path: keep
// the sweepers' interval in the clock row.
const gapLimit = (f: OpenFile) => Math.trunc(f.heartbeatMs / 3)

/**
 * Makes this owner's row live before a claim when it has none, or when its
 * last write is older than two sweep intervals: a process that froze must
 * not hand out rows under an owner that already looks dead. A sweep of no
 * table, so the gap guard runs before the row is written. Sync, one try;
 * throws (busy too) with nothing committed.
 */
export function beat(f: OpenFile): void {
  if (f.claimed && Date.now() - f.lastBeat <= 2 * Math.trunc(sweepEvery(f))) return
  const first = !f.claimed
  f.claimed = true
  try {
    sweepLocked(f, [], false, false, false)
  } catch (err) {
    f.claimed = !first
    throw err
  }
}

/** Result of a sweep that committed. err: tables whose requeue failed (read again next time). */
export interface Swept {
  wake: boolean
  err: Error | null
}

/**
 * One sweep; qs null is every handle of the file. full reads the tables
 * whatever the count says; legacy is a table's first open. wake: some
 * process dropped an owner or requeued rows since this one last looked.
 * Throws with nothing committed (busy, closed file); safe to run again.
 */
export function sweep(f: OpenFile, qs: Queue[] | null, legacy: boolean, full: boolean): Swept {
  if (f.closed) throw new Error("sqliteq: file is closed")
  const { moved, err } = sweepLocked(f, qs ?? [...f.handles.values()], legacy || full, legacy, f.seen)
  // A first open has no one to wake for its own table, and must not use up
  // a count the loop has not seen: the next tick reads the other tables
  if (legacy && f.seen) return { wake: false, err }
  const wake = f.seen && moved !== f.seenMoved
  if (err === null) {
    // a table that failed is read again at the next tick
    f.seen = true
    f.seenMoved = moved
  }
  return { wake, err }
}

/**
 * One IMMEDIATE transaction: moves the clock, renews this owner's row if it
 * has one, drops the owner rows that ran out. Reads the tables of qs only
 * when scan is set, when it dropped an owner row, or when track is set and
 * the count moved since f.seenMoved. Requeues unacked processing rows whose
 * owner has no live row; with legacy also those with no owner (older
 * versions). JS state changes only after the commit.
 *
 * Gap guard: a gap since the last sweep by any process above gapLimit (a
 * suspended host, a stopped process), or below -gapLimit (clock set back),
 * moves every heartbeat on by the gap first, once between two beats of its
 * owner. With no clock row yet, no owner is taken for dead.
 */
function sweepLocked(f: OpenFile, qs: Queue[], scan: boolean, legacy: boolean, track: boolean) {
  const db = f.db
  const errs: Error[] = []
  let now = 0
  const moved = immediate(db, () => {
    now = Date.now() // after BEGIN, which can wait for another process's write
    let moved = 0
    let reap = true
    // CAST: a value of another type must not fail every sweep for good
    const clock = db.prepare("SELECT CAST(swept_at AS INTEGER) AS swept, CAST(moved AS INTEGER) AS moved FROM __sqliteq_clock").get()
    if (!clock) reap = false
    else {
      moved = Number(clock.moved)
      const gap = now - Number(clock.swept)
      if (gap > gapLimit(f) || gap < -gapLimit(f)) {
        db.prepare("UPDATE __sqliteq_owners SET expires_at = expires_at + ?, shifted = 1 WHERE shifted = 0").run(gap)
      }
    }
    if (f.claimed) db.prepare(beatQuery).run(f.owner, hbMs(f))

    scan = scan || (track && moved !== f.seenMoved)
    if (reap && Number(db.prepare("DELETE FROM __sqliteq_owners WHERE expires_at <= ?").run(now).changes) > 0) {
      scan = true
      moved++ // the other processes read their tables too
    }

    let where = ""
    let args: number[] = []
    if (reap && legacy) [where, args] = ["(owner IS NULL OR " + dead + ")", [now]]
    else if (reap) [where, args] = ["owner IS NOT NULL AND " + dead, [now]]
    else if (legacy) where = "owner IS NULL"
    if (where !== "" && scan) {
      const at = stamp(new Date(now))
      let some = false
      for (const q of qs) {
        try {
          const sql = `UPDATE ${q.table} SET status = 'pending', owner = NULL, updated_at = ? WHERE status = 'processing' AND ack = 0 AND ${where}`
          if (Number(db.prepare(sql).run(at, ...args).changes) > 0) some = true
        } catch (err) {
          // a failed statement leaves the transaction open: the other tables go on
          errs.push(new Error(`${q.name}: ${(err as Error).message}`, { cause: err }))
        }
      }
      if (some) moved++
    }
    db.prepare(`INSERT INTO __sqliteq_clock (id, swept_at, moved) VALUES (1, ?, ?)
		ON CONFLICT (id) DO UPDATE SET swept_at = excluded.swept_at, moved = excluded.moved`).run(now, moved)
    return moved
  })
  if (f.claimed) f.lastBeat = now
  const err = errs.length === 0 ? null : errs.length === 1 ? errs[0]! : new AggregateError(errs, errs.map((e) => e.message).join("; "))
  return { moved, err }
}

/**
 * Sweeps the file every hb/6 until the last release, every 6th run a full
 * read of its tables, and wakes its queues when some process dropped a dead
 * owner or requeued rows. Runs in every process with a queue open, also one
 * that never claims: a consumer waiting on an empty queue must still get a
 * dead owner's rows. unref()'d: never keeps the process alive.
 */
export function startLoop(f: OpenFile): void {
  if (f.loop) return
  let n = 0
  f.loop = setInterval(() => {
    if (f.sweeping) return // a busy sweep still retrying: this tick is dropped, as Go's ticker drops
    f.sweeping = true
    // Once per timeout the tables are read whatever the count says: a row
    // can carry an owner whose row went without the count moving.
    // ponytail: one scan of each open table per timeout. Upgrade path: the
    // claim checks its owner row in the same statement.
    const full = ++n % 6 === 0
    void tick(f, full).finally(() => (f.sweeping = false))
  }, sweepEvery(f))
  f.loop.unref()
}

// A failed sweep (busy past the retry budget too) is logged and tried again at the next tick.
async function tick(f: OpenFile, full: boolean): Promise<void> {
  try {
    const r = await retryBusy(() => (f.closed ? null : sweep(f, null, false, full)))
    if (r?.err) console.error(`sqliteq: sweep of ${f.key}: ${r.err.message}`)
    if (r?.wake && !f.closed) for (const q of f.handles.values()) q.wake()
  } catch (err) {
    if (!f.closed) console.error(`sqliteq: sweep of ${f.key}: ${(err as Error).message}`)
  }
}

export function stopLoop(f: OpenFile): void {
  if (f.loop) clearInterval(f.loop)
  f.loop = null
}

/**
 * On the last release: this owner's unacked rows back to pending and its
 * owner row dropped, so a clean exit returns its jobs at once. Sync, under
 * the 5 s busy timeout (close() is sync). A failure changes nothing: the rows
 * return one timeout later.
 */
export function handBack(f: OpenFile): void {
  if (!f.claimed) return
  const db = f.db
  try {
    patiently(db, () =>
      immediate(db, () => {
        const now = stamp(new Date())
        let some = false
        for (const q of f.handles.values()) {
          const sql = `UPDATE ${q.table} SET status = 'pending', owner = NULL, updated_at = ? WHERE status = 'processing' AND ack = 0 AND owner = ?`
          if (Number(db.prepare(sql).run(now, f.owner).changes) > 0) some = true
        }
        // the other processes wake their queues
        if (some) db.exec("UPDATE __sqliteq_clock SET moved = moved + 1")
        db.prepare("DELETE FROM __sqliteq_owners WHERE id = ?").run(f.owner)
      }),
    )
  } catch {
    // rows return one timeout later
  }
}
