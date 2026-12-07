import { strict as assert } from "node:assert"
import { spawn } from "node:child_process"
import { mkdtempSync, realpathSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { pathToFileURL } from "node:url"
import { DatabaseSync } from "node:sqlite"
import { open, type JobOutcome, type PriorityQueue, type Queue, type Queues } from "../src/index.ts"
import { newFile, openHandle, release } from "../src/store.ts"

// Shared by the phase 3 test files (outcome, cancel, pause).

/** A varmq job envelope with an id, as the worker writes it. */
export const job = (id: string): string => JSON.stringify({ id, status: "Created", data: null, enqueued_at: 0 })

/** Polls pred until true; fails after ms. Not a fixed sleep: it returns as soon as pred holds. */
export async function until(pred: () => boolean, what: string, ms = 10_000): Promise<void> {
  const end = Date.now() + ms
  while (!pred()) {
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}`)
    await new Promise((r) => setTimeout(r, 5))
  }
}

export interface Env {
  dir: string
  path: string
  qs: Queues
  q: Queue
  pq: PriorityQueue
  /** The same queue through a second file object on the path: another owner, as another process. */
  other(): Queue
  sql(query: string, ...args: (string | number)[]): Record<string, any>[]
  exec(query: string): void
}

// A temp folder with queue "q" (file q.db); removed afterwards.
export async function withQueue(fn: (e: Env) => Promise<void>, o: { prio?: boolean; removeOnComplete?: boolean } = {}): Promise<void> {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-p3-")))
  const path = join(dir, "q.db")
  const qs = open(dir)
  const opts = { removeOnComplete: o.removeOnComplete }
  const q = o.prio ? qs.newPriorityQueue("q", opts) : qs.newQueue("q", opts)
  const extra: (() => void)[] = []
  const raw = <T>(f: (db: DatabaseSync) => T): T => {
    const db = new DatabaseSync(path)
    db.exec("PRAGMA busy_timeout=2000")
    try {
      return f(db)
    } finally {
      db.close()
    }
  }
  try {
    await fn({
      dir,
      path,
      qs,
      q,
      pq: q as PriorityQueue,
      other() {
        const f = q.file
        const g = newFile(f.key, f.scope.slice("sqliteq:".length), f.pages, f.heartbeatMs)
        extra.push(() => release(g))
        return openHandle(g, q.name, q.priority, q.removeOnComplete)
      },
      sql: (query, ...args) => raw((db) => db.prepare(query).all(...args).map((r) => ({ ...r }))),
      exec: (query) => raw((db) => db.exec(query)),
    })
  } finally {
    for (const c of extra) c()
    qs.close()
    rmSync(dir, { recursive: true, force: true })
  }
}

/** Claims the next item and returns its ack id. */
export async function claim(q: Queue): Promise<string> {
  const c = await q.dequeue()
  assert.ok(c, "expected an item")
  return c.ackId
}

/** Resolves with the outcome of id, or fails after ms. */
export function outcomeOf(q: Queue, id: string, ms = 10_000): Promise<JobOutcome> {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`no outcome of ${id}`)), ms)
    q.watchOutcome(id, (o) => {
      clearTimeout(t)
      resolve(o)
    })
  })
}

/** Collects the outcomes a watch of id gets. */
export function collect(q: Queue, id: string): { got: JobOutcome[]; stop: () => void } {
  const got: JobOutcome[] = []
  const stop = q.watchOutcome(id, (o) => got.push(o))
  return { got, stop }
}

let barrierN = 0
/**
 * Resolves once the poll has read a record written now: every record written
 * before it was read in the same pass or an earlier one. A "nothing reported"
 * check runs after it, with no fixed sleep. Writes the record itself, so the
 * queue's items stay as they are.
 */
export async function barrier(q: Queue): Promise<void> {
  const id = `barrier-${++barrierN}`
  const done = outcomeOf(q, id)
  q.file.db.prepare(`INSERT INTO "${q.name}__sqliteq_jobs" (job_id, state, finished_at) VALUES (?, 'completed', ?)`).run(id, Date.now())
  await done
}

/** Runs a script in a child of the current runtime; the script reads $DB and $MOD. */
export function child(script: string, env: Record<string, string>) {
  const p = spawn(process.execPath, ["-e", script], { env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "inherit"] })
  let buf = ""
  const lines: string[] = []
  const waiting: (() => void)[] = []
  p.stdout.on("data", (d) => {
    buf += d
    for (let i = buf.indexOf("\n"); i >= 0; i = buf.indexOf("\n")) {
      lines.push(buf.slice(0, i))
      buf = buf.slice(i + 1)
    }
    waiting.splice(0).forEach((w) => w())
  })
  const exited = new Promise<number | null>((r) => p.on("exit", r))
  return {
    send: (s: string) => p.stdin.write(s + "\n"),
    end: () => p.stdin.end(),
    exited,
    async line(): Promise<string> {
      while (lines.length === 0) await new Promise<void>((r) => waiting.push(r))
      return lines.shift()!
    },
  }
}

export const modUrl = (): string => pathToFileURL(join(import.meta.dirname, "..", "src", "index.js")).href

/** Sends cmd to a child until its one-line answer satisfies ok; fails after ms. */
export async function ask(p: ReturnType<typeof child>, cmd: string, ok: (line: string) => boolean, ms = 10_000): Promise<string> {
  const end = Date.now() + ms
  for (;;) {
    p.send(cmd)
    const line = await p.line()
    if (ok(line)) return line
    if (Date.now() > end) assert.fail(`${cmd}: no answer that satisfies the check, last ${line}`)
    await new Promise((r) => setTimeout(r, 10))
  }
}
