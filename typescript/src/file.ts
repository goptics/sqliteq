import { immediate, isBusy, retryBusy, type DB } from "./driver.ts"
import type { Queue } from "./queue.ts"

/** One open database file, shared by every Queues in the process that reaches it. */
export interface OpenFile {
  key: string // resolved path
  scope: string
  db: DB
  pages: number
  heartbeatMs: number
  refs: number
  handles: Map<string, Queue> // folded queue name -> handle
  /** Random per file per process; stored on every row this process claims. */
  owner: string
  closed: boolean
  // Write ops of every queue in the file wait here for the next flush.
  ops: WriteOp[]
  flushing: boolean // a flush is scheduled or running
  /** @internal Flush rounds run so far (a round is one commit, or one lone autocommit). */
  rounds: number
  // Owner and heartbeat (owner.ts)
  claimed: boolean // the owner row is written
  lastBeat: number // Unix ms of the last owner row write
  seen: boolean // seenMoved is set
  seenMoved: number // the file's __sqliteq_clock.moved at the last sweep
  recovered: Set<string> // folded queue names whose first-open sweep ran
  loop: ReturnType<typeof setInterval> | null // the sweep timer
  sweeping: boolean // a loop sweep is in flight
}

// The JS form of Go's group commit: one list per file, one flush per loop
// turn, one transaction per flush. 64 writes per commit measured ~10x one
// commit per write.
interface WriteOp {
  run(): boolean // runs the statements; no JS state changes here, a round may rerun it
  solo: boolean // one statement: may run as autocommit when alone
  after?(ok: boolean): void // JS state changes, once the op is final
  resolve(ok: boolean): void
  reject(err: unknown): void
}

// ponytail: a round takes at most this many ops, so one commit never holds
// the write lock for long. Tune from a benchmark.
const maxRound = 512

/** Queues a write for the file's next flush. Resolves false when the file is closed. */
export function write(file: OpenFile, run: () => boolean, solo: boolean, after?: (ok: boolean) => void): Promise<boolean> {
  if (file.closed) return Promise.resolve(false)
  return new Promise((resolve, reject) => {
    file.ops.push({ run, solo, after, resolve, reject })
    if (!file.flushing) {
      file.flushing = true
      setImmediate(() => void flush(file))
    }
  })
}

async function flush(file: OpenFile): Promise<void> {
  // Ops queued during a round join the next one of this loop
  try {
    while (file.ops.length > 0) await round(file, file.ops.splice(0, maxRound))
  } finally {
    file.flushing = false // a throw here must not strand later writes
  }
}

function runAlone(db: DB, op: WriteOp): boolean {
  return op.solo ? op.run() : immediate(db, op.run)
}

function final(op: WriteOp, ok: boolean): void {
  try {
    op.after?.(ok)
  } finally {
    op.resolve(ok)
  }
}

async function round(file: OpenFile, ops: WriteOp[]): Promise<void> {
  file.rounds++
  let oks: boolean[] | null | undefined
  try {
    // A closed file may not be touched: drain() settled what it could
    oks = await retryBusy(() => {
      if (file.closed) return null
      return ops.length === 1 ? [runAlone(file.db, ops[0]!)] : immediate(file.db, () => ops.map((o) => o.run()))
    })
  } catch (err) {
    // Busy ran out: every op would wait that long again. One op alone: its own error
    if (isBusy(err) || ops.length === 1) return void ops.forEach((o) => o.reject(err))
  }
  if (oks === null) return void ops.forEach((o) => o.resolve(false))
  if (oks) return oks.forEach((ok, i) => final(ops[i]!, ok))
  // The shared transaction failed and rolled back: one bad op must fail alone
  for (const op of ops) {
    try {
      const ok = await retryBusy(() => (file.closed ? false : runAlone(file.db, op)))
      final(op, ok)
    } catch (err) {
      op.reject(err)
    }
  }
}

/** Runs the queued writes at once, one try, before the database closes. */
export function drain(file: OpenFile): void {
  const ops = file.ops.splice(0)
  if (ops.length === 0) return
  try {
    const oks = ops.length === 1 ? [runAlone(file.db, ops[0]!)] : immediate(file.db, () => ops.map((o) => o.run()))
    ops.forEach((op, i) => final(op, oks[i]!))
  } catch (err) {
    ops.forEach((op) => op.reject(err))
  }
}
