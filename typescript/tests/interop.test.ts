import { after, before, describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { spawn, spawnSync, type ChildProcess } from "node:child_process"
import { mkdtempSync, readdirSync, realpathSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { pathToFileURL } from "node:url"
import { DatabaseSync } from "node:sqlite"
import { newWorkflowStore, open, Queues, type JobOutcome, type PriorityQueue, type Queue } from "../src/index.ts"

// Go <-> TypeScript on shared files: a helper built from interop/ (a nested Go
// module over the repo's Go library) opens the same files as this process or a
// TypeScript child. Skipped when `go` is not on PATH, unless SQLITEQ_INTEROP=1
// (CI): then a missing go or a failed build fails the suite.

const here = import.meta.dirname.replace(/[\\/]\.test-build(?=[\\/]tests$)/, "")
const interopDir = join(here, "..", "interop")
const bin = join(interopDir, ".bin", process.platform === "win32" ? "interop.exe" : "interop")
const strict = process.env.SQLITEQ_INTEROP === "1"
const haveGo = spawnSync("go", ["version"]).status === 0
const mod = pathToFileURL(join(import.meta.dirname, "..", "src", "index.js")).href

const GO_HB = 5000 // Go's least heartbeat timeout
const TS_HB = 1000 // TS side's short one, as owner.test: Queues skips open()'s floor
const layouts = ["folder", "single"] as const
type Layout = (typeof layouts)[number]

/** Polls pred until true, not a fixed sleep; fails after ms. */
async function until(what: string, pred: () => boolean | Promise<boolean>, ms = 15_000): Promise<void> {
  for (const end = Date.now() + ms; !(await pred()); await new Promise((r) => setTimeout(r, 10))) {
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}`)
  }
}

/** A child process with line-wise stdout; every one is killed in cleanup. */
const procs = new Set<Proc>()
class Proc {
  readonly p: ChildProcess
  readonly lines: string[] = []
  readonly exited: Promise<number | null>
  #buf = ""
  #waiting: (() => void)[] = []
  #gone = false

  constructor(cmd: string, args: string[], env: Record<string, string> = {}) {
    this.p = spawn(cmd, args, { env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "inherit"] })
    this.p.stdout!.on("data", (d) => {
      this.#buf += d
      for (let i = this.#buf.indexOf("\n"); i >= 0; i = this.#buf.indexOf("\n")) {
        this.lines.push(this.#buf.slice(0, i))
        this.#buf = this.#buf.slice(i + 1)
      }
      this.#wake()
    })
    this.exited = new Promise((r) => this.p.on("exit", (c) => ((this.#gone = true), this.#wake(), r(c))))
    procs.add(this)
  }

  #wake() {
    this.#waiting.splice(0).forEach((w) => w())
  }

  /** Next stdout line that satisfies pick (others stay queued); fails when the process ends or after ms. */
  async next(pick: (l: string) => boolean = () => true, ms = 15_000): Promise<string> {
    for (const end = Date.now() + ms; ; ) {
      const i = this.lines.findIndex(pick)
      if (i >= 0) return this.lines.splice(i, 1)[0]!
      if (this.#gone) assert.fail("process ended before the expected line")
      if (Date.now() > end) assert.fail("timed out waiting for a line")
      await new Promise<void>((r) => {
        this.#waiting.push(r)
        setTimeout(r, 50)
      })
    }
  }

  /** SIGKILL: no close, no hand-back. */
  async kill(): Promise<void> {
    this.p.kill("SIGKILL")
    await this.exited
  }
}

/** The Go helper's `serve` subcommand: one reply per command, events on the side. */
class Go extends Proc {
  events: any[] = []

  static async start(layout: Layout, root: string): Promise<Go> {
    const g = new Go(bin, ["serve", layout, root, `${GO_HB}ms`])
    assert.equal(await g.next((l) => l.startsWith("r ")), `r "ready"`)
    return g
  }

  /** Sends a command and returns its parsed reply. */
  async cmd(line: string): Promise<any> {
    this.p.stdin!.write(line + "\n")
    return JSON.parse((await this.next((l) => l.startsWith("r "))).slice(2))
  }

  /** The first event that satisfies pred. */
  async event(pred: (e: any) => boolean): Promise<any> {
    const l = await this.next((l) => l.startsWith("e ") && pred(JSON.parse(l.slice(2))))
    return JSON.parse(l.slice(2))
  }

  /** Clean close of the Go store, then the process ends. */
  async close(): Promise<void> {
    await this.cmd("close")
    assert.equal(await this.exited, 0)
  }
}

/** A child of this runtime with a TS store: opens "q" in $ROOT, adds k1..k3, claims two, prints "claimed", then $THEN. */
const tsHolder = (layout: Layout, root: string, then: "close" | "live") =>
  new Proc(
    process.execPath,
    [
      "-e",
      `(async () => {
        const { Queues } = await import(process.env.MOD)
        const qs = new Queues(process.env.ROOT, process.env.LAYOUT === "single", 1000, ${TS_HB})
        const q = qs.newQueue("q")
        for (const id of ["k1", "k2", "k3"]) await q.enqueue(${envelope.toString()}(id), id)
        await q.dequeue(); await q.dequeue()
        console.log("claimed")
        if (process.env.THEN === "close") qs.close(); else process.stdin.resume()
      })()`,
    ],
    { MOD: mod, ROOT: root, LAYOUT: layout, THEN: then },
  )

/** The envelope the Go helper writes, byte for byte. */
function envelope(id: string): string {
  return `{"id":${JSON.stringify(id)},"status":"Created","data":${JSON.stringify(id)},"enqueued_at":1700000000000}`
}

interface T {
  layout: Layout
  dir: string
  /** The store root: the folder, or the one file. */
  root: string
  /** The database file of queue name (lower-cased in the folder layout). */
  file(name: string): string
  ts(opts?: { hb?: number }): Queues
  go(): Promise<Go>
  /** Kills p in cleanup. */
  own<P extends Proc>(p: P): P
  sql(file: string, query: string, ...args: (string | number)[]): Record<string, any>[]
}

/** A temp store per layout; everything it started is closed or killed and removed afterwards. */
async function withStore(layout: Layout, fn: (t: T) => Promise<void>): Promise<void> {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-interop-")))
  const root = layout === "single" ? join(dir, "all.db") : dir
  const closers: (() => void)[] = []
  const t: T = {
    layout,
    dir,
    root,
    file: (name) => (layout === "single" ? root : join(dir, name.toLowerCase() + ".db")),
    ts(opts) {
      const qs = opts?.hb ? new Queues(root, layout === "single", 1000, opts.hb) : open(root, { singleFile: layout === "single" })
      closers.push(() => qs.close())
      return qs
    },
    own(p) {
      closers.push(() => p.p.kill("SIGKILL"))
      return p
    },
    async go() {
      const g = await Go.start(layout, root)
      closers.push(() => g.p.kill("SIGKILL"))
      return g
    },
    sql(file, query, ...args) {
      const db = new DatabaseSync(file)
      db.exec("PRAGMA busy_timeout=2000")
      try {
        return db.prepare(query).all(...args).map((r) => ({ ...r }))
      } finally {
        db.close()
      }
    },
  }
  try {
    await fn(t)
  } finally {
    for (const c of closers.reverse()) {
      try {
        c()
      } catch {
        // already closed
      }
    }
    rmSync(dir, { recursive: true, force: true })
  }
}

const each = (fn: (t: T) => Promise<void>) => () => Promise.all(layouts.map((l) => withStore(l, fn)))

/** Drains q with acks; the ids in claim order. */
async function drainTs(q: Queue): Promise<string[]> {
  const ids: string[] = []
  for (let c = await q.dequeue(); c; c = await q.dequeue()) {
    ids.push(JSON.parse(c.payload).id)
    assert.equal(await q.acknowledge(c.ackId), true)
  }
  return ids
}

const outcomeOf = (q: Queue, id: string, ms = 15_000): Promise<JobOutcome> =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`no outcome of ${id}`)), ms)
    q.watchOutcome(id, (o) => (clearTimeout(timer), resolve(o)))
  })

const j = (v: unknown) => JSON.parse(JSON.stringify(v))

// Go's JSON has snake_case keys (paused_at, enqueued_at ...); VarMQ's TS types use camelCase. Same names otherwise.
const camel = (v: any): any =>
  Array.isArray(v) ? v.map(camel) : v && typeof v === "object" && !("by" in v) ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k.replace(/_(\w)/g, (_, c) => c.toUpperCase()), k === "payload" ? x : camel(x)])) : v

const skipped = !haveGo && !strict

// Built at load, not in a hook: a cold cgo build of go-sqlite3 takes tens of
// seconds and Bun gives a hook 5 s.
let buildErr = ""
if (!skipped) {
  rmSync(bin, { force: true }) // no stale binary behind a failed build
  const r = spawnSync("go", ["build", "-o", bin, "."], { cwd: interopDir, encoding: "utf8" })
  if (r.error) buildErr = `go interop: cannot run go: ${r.error.message}`
  else if (r.status !== 0) buildErr = `go interop: build failed\n${r.stdout}${r.stderr}`
}
;(skipped ? describe.skip : describe)("go interop", () => {
  before(() => {
    if (buildErr) throw new Error(buildErr) // strict: a missing go or a failed build fails the suite
  })
  after(() => {
    for (const p of procs) p.p.kill("SIGKILL")
  })

  for (const layout of layouts) {
    describe(layout, () => {
      test("schema: a TS store has the files and sqlite_master of a Go store", async () => {
        await withStore(layout, async (g) => {
          await withStore(layout, async (t) => {
            const r = spawnSync(bin, ["schema", layout, g.root], { encoding: "utf8" })
            assert.equal(r.status, 0, r.stderr)
            const want: Record<string, string[]> = JSON.parse(r.stdout)

            const qs = t.ts()
            qs.newQueue("Tasks")
            qs.newPriorityQueue("prio")
            const st = newWorkflowStore(qs)
            await st.opened
            st.close()
            qs.close()

            const dump = (file: string) =>
              t
                .sql(file, "SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name")
                .map((x) => `${x.type} ${x.name} ${x.sql}`.replace(/\s+/g, " "))
            const files = layout === "single" ? ["all.db"] : readdirSync(t.dir).filter((f) => f.endsWith(".db")).sort()
            assert.deepEqual(files, Object.keys(want).sort())
            const got = Object.fromEntries(files.map((f) => [f, dump(join(t.dir, f))]))
            const wantNorm = Object.fromEntries(Object.entries(want).map(([f, rows]) => [f, rows.map((x) => x.replace(/\s+/g, " "))]))
            assert.deepEqual(got, wantNorm)
          })
        })
      })

      test("items: FIFO order, both directions", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const q = qs.newQueue("Tasks")
          await g.cmd("open Tasks fifo remove")
          for (const id of ["a", "b", "c"]) assert.equal(await g.cmd(`enqueue Tasks ${id}`), true)
          const first = await q.dequeue()
          assert.equal(first?.payload, envelope("a"), "payload bytes as Go wrote them")
          assert.equal(await q.acknowledge(first!.ackId), true)
          assert.deepEqual(await drainTs(q), ["b", "c"])
          assert.equal(await g.cmd("len Tasks"), 0)

          for (const id of ["d", "e", "f"]) assert.equal(await q.enqueue(envelope(id), id), true)
          const got = await g.cmd("dequeue Tasks 1")
          assert.equal(got[0].payload, envelope("d"), "payload bytes as TS wrote them")
          assert.equal(await g.cmd(`ack Tasks ${got[0].ack}`), true)
          assert.deepEqual(await g.cmd("drain Tasks ack"), ["e", "f"])
          assert.equal(await q.len(), 0)
          await g.close()
        })
      })

      test("items: priority order, lower first, ties in insert order, both directions", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const pq = qs.newPriorityQueue("prio") as PriorityQueue
          await g.cmd("open prio prio remove")
          for (const [id, p] of [["x", 3], ["y", 1], ["z", 2], ["y2", 1]] as const) {
            assert.equal(await g.cmd(`enqueue prio ${id} ${p}`), true)
          }
          assert.deepEqual(await drainTs(pq), ["y", "y2", "z", "x"])
          for (const [id, p] of [["m", 5], ["n", 1], ["o", 3], ["n2", 1]] as const) {
            assert.equal(await pq.enqueueWithPriority(envelope(id), p, id), true)
          }
          assert.deepEqual(await g.cmd("drain prio ack"), ["n", "n2", "o", "m"])
          await g.close()
        })
      })

      test("items: enqueue-once by job id holds across languages", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const q = qs.newQueue("Tasks")
          const pq = qs.newPriorityQueue("prio") as PriorityQueue
          await g.cmd("open Tasks fifo remove")
          await g.cmd("open prio prio remove")
          // Go first, then TS repeats; TS first, then Go repeats. A repeat adds nothing.
          await g.cmd("enqueue Tasks dup1")
          assert.equal(await q.enqueue(envelope("dup1"), "dup1"), false, "TS says false for a repeat, Go says true")
          assert.equal(await q.enqueue(envelope("dup2"), "dup2"), true)
          await g.cmd("enqueue Tasks dup2")
          assert.equal(await q.len(), 2)
          assert.equal(await g.cmd("len Tasks"), 2)
          // a repeat keeps the stored priority
          await g.cmd("enqueue prio p1 5")
          await g.cmd("enqueue prio p2 3")
          assert.equal(await pq.enqueueWithPriority(envelope("p1"), 1, "p1"), false)
          assert.deepEqual(await drainTs(pq), ["p2", "p1"])
          // a held (processing) id still refuses; once acked it may be added again
          const held = await g.cmd("dequeue Tasks 1")
          assert.equal(held[0].id, "dup1")
          assert.equal(await q.enqueue(envelope("dup1"), "dup1"), false)
          assert.equal(await g.cmd(`ack Tasks ${held[0].ack}`), true)
          assert.equal(await q.enqueue(envelope("dup1"), "dup1"), true)
          await g.close()
        })
      })

      test("pause set by one side is seen by the other, both directions", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const q = qs.newQueue("Tasks")
          await g.cmd("open Tasks fifo remove")
          const hook: boolean[] = []
          q.onPauseChange((p) => hook.push(p))
          await q.enqueue(envelope("a"), "a")
          await q.enqueue(envelope("b"), "b")

          assert.equal(await g.cmd("pause Tasks"), "ok")
          assert.equal(await q.dequeue(), null, "a paused queue hands out nothing") // the refused pop shows the pause
          assert.equal(q.paused(), true)
          assert.equal(await g.cmd("dequeue Tasks 1").then((x) => x.length), 0)
          assert.equal((await q.queueStats()).paused, true)
          assert.equal(await g.cmd("resume Tasks"), "ok")
          await until("TS sees Go's resume", () => !q.paused())
          assert.ok(hook.includes(true) && hook.at(-1) === false, `pause hook saw ${hook}`)
          const it = await q.dequeue()
          assert.equal(JSON.parse(it!.payload).id, "a")
          assert.equal(await q.acknowledge(it!.ackId), true)

          await q.pause()
          assert.equal((await g.cmd("dequeue Tasks 1")).length, 0)
          assert.equal(await g.cmd("paused Tasks"), true)
          assert.equal((await g.cmd("stats Tasks")).paused, true)
          await q.resume()
          await until("Go sees TS's resume", async () => (await g.cmd("paused Tasks")) === false)
          assert.deepEqual(await g.cmd("drain Tasks ack"), ["b"])
          await g.close()
        })
      })

      test("cancel: a pending job is dropped by the other language's pop, both directions", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const q = qs.newQueue("Tasks")
          await g.cmd("open Tasks fifo remove")
          await g.cmd("watch Tasks c1")
          for (const id of ["a", "c1", "b"]) await g.cmd(`enqueue Tasks ${id}`)
          await q.cancelJob("c1") // TS cancels, TS pops: the pop drops it
          assert.deepEqual(await drainTs(q), ["a", "b"])
          assert.equal((await g.event((e) => e.id === "c1")).state, "cancelled")

          const seen = outcomeOf(q, "c2")
          for (const id of ["c2", "d"]) await q.enqueue(envelope(id), id)
          assert.equal(await g.cmd("cancel Tasks c2"), "ok")
          assert.deepEqual(await drainGo(g), ["d"]) // Go cancels, Go pops
          assert.equal((await seen).state, "cancelled")

          // Go cancels, TS pops
          const seen2 = g.event((e) => e.id === "c3")
          await g.cmd("watch Tasks c3")
          for (const id of ["c3", "e"]) await g.cmd(`enqueue Tasks ${id}`)
          assert.equal(await g.cmd("cancel Tasks c3"), "ok")
          assert.deepEqual(await drainTs(q), ["e"])
          assert.equal((await seen2).state, "cancelled")
          await g.close()
        })
      })

      test("cancel: a running job learns of it and ends cancelled, both directions", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const q = qs.newQueue("Tasks")
          await g.cmd("open Tasks fifo remove")
          await g.cmd("oncancel Tasks")
          await g.cmd("watch Tasks r1")
          await g.cmd("watch Tasks r2")

          // running in Go, cancelled from TS
          await g.cmd("enqueue Tasks r1")
          const [run] = await g.cmd("dequeue Tasks 1")
          const done = outcomeOf(q, "r1")
          await q.cancelJob("r1")
          await g.event((e) => e.cancel === "r1")
          assert.equal(await g.cmd(`cancelled Tasks ${run.ack}`), true)
          assert.equal((await done).state, "cancelled")
          assert.equal((await g.event((e) => e.id === "r1")).state, "cancelled")

          // running in TS, cancelled from Go
          await q.enqueue(envelope("r2"), "r2")
          const held = await q.dequeue()
          const hit = new Promise<string>((r) => q.onCancel(r))
          assert.equal(await g.cmd("cancel Tasks r2"), "ok")
          assert.equal(await hit, "r2")
          assert.equal(await q.acknowledgeCancelled(held!.ackId, "stop"), true)
          assert.deepEqual(await g.event((e) => e.id === "r2"), { id: "r2", state: "cancelled", error: "stop" })
          await g.close()
        })
      })

      test("outcomes: a result or failure written by one side is read by the other's watcher", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const q = qs.newQueue("Tasks")
          await g.cmd("open Tasks fifo remove")

          // Go ends, TS watches
          const ok = outcomeOf(q, "o1")
          const bad = outcomeOf(q, "o2")
          await g.cmd("enqueue Tasks o1")
          await g.cmd("enqueue Tasks o2")
          const [a, b] = await g.cmd("dequeue Tasks 2")
          assert.equal(await g.cmd(`result Tasks ${a.ack} {"by":"go","n":1}`), true)
          assert.equal(await g.cmd(`reject Tasks ${b.ack} go says no`), true)
          assert.deepEqual(j(await ok), { id: "o1", state: "completed", result: '{"by":"go","n":1}' })
          assert.deepEqual(j(await bad), { id: "o2", state: "failed", error: "go says no" })

          // TS ends, Go watches
          await g.cmd("watch Tasks o3")
          await g.cmd("watch Tasks o4")
          await q.enqueue(envelope("o3"), "o3")
          await q.enqueue(envelope("o4"), "o4")
          const c = await q.dequeue()
          const d = await q.dequeue()
          assert.equal(await q.acknowledgeResult(c!.ackId, '{"by":"ts","s":"é"}'), true)
          assert.equal(await q.reject(d!.ackId, "ts says no"), true)
          assert.deepEqual(await g.event((e) => e.id === "o3"), { id: "o3", state: "completed", result: { by: "ts", s: "é" } })
          assert.deepEqual(await g.event((e) => e.id === "o4"), { id: "o4", state: "failed", error: "ts says no" })
          await g.close()
        })
      })

      test("inspection: queueStats and job pages from TS equal Go's on the same file", async () => {
        await withStore(layout, async (t) => {
          const g = await t.go()
          const qs = t.ts()
          const q = qs.newQueue("Tasks", { removeOnComplete: false })
          await g.cmd("open Tasks fifo keep")
          for (const id of "abcde") await q.enqueue(envelope(id), id)
          for (const id of "fg") await g.cmd(`enqueue Tasks ${id}`)
          const [a, b, c] = [await q.dequeue(), await q.dequeue(), await q.dequeue()]
          await q.acknowledge(a!.ackId)
          await q.acknowledgeResult(b!.ackId, '{"n":1,"s":"é"}')
          await q.reject(c!.ackId, "boom")
          await q.cancelJob("f")
          const [d, e] = await g.cmd("dequeue Tasks 2") // d, e: f is not next... e then drops f
          assert.deepEqual([d.id, e.id], ["d", "e"])
          assert.equal(await g.cmd(`reject Tasks ${e.ack} late`), true)
          const [gg] = await g.cmd("dequeue Tasks 1") // drops f, claims g
          assert.equal(gg.id, "g")
          await g.cmd("enqueue Tasks h")

          assert.deepEqual(j(await q.queueStats()), camel(await g.cmd("stats Tasks")))
          const states = ["pending", "processing", "completed", "failed", "cancelled"] as const
          // Difference: TS fills result and resultSize of a completed record from its outcome record; Go's Jobs does not.
          const noResult = (rs: any[]) => rs.map(({ result, resultSize, ...r }) => r)
          const done = j(await q.jobs("completed", 0, 50)).find((r: any) => r.id === "b")
          assert.deepEqual([done.result, done.resultSize], [{ n: 1, s: "é" }, 16])
          for (const s of states) {
            assert.deepEqual(noResult(j(await q.jobs(s, 0, 50))), camel(await g.cmd(`jobs Tasks ${s} 0 50`)), s)
          }
          assert.deepEqual(j(await q.jobs("failed", 1, 1)), camel(await g.cmd("jobs Tasks failed 1 1")), "a page")
          const ids = await Promise.all(states.map((s) => q.jobs(s, 0, 50).then((r) => r.map((x) => x.id))))
          assert.deepEqual(ids, [["h"], ["d", "g"], ["b", "a"], ["f", "e", "c"], ["f"]], "the failed page lists cancelled jobs too, in Go as in TS")
          assert.deepEqual(j(await q.queueStats()).counts, { pending: 1, processing: 2, completed: 2, failed: 3 }) // failed counts the cancelled f
          await g.close()
        })
      })

      test("workflows: both languages submit and run tasks of two queues at once; none refused", { timeout: 60_000 }, async () => {
        await withStore(layout, async (t) => {
          const n = 15
          const goWf = t.own(new Proc(bin, ["workflow", layout, t.root, "g", String(n), String(2 * n)]))
          const qs = t.ts()
          const qa = qs.newQueue("qa")
          const qb = qs.newQueue("qb")
          const st = newWorkflowStore(qs)
          await st.opened
          const item = (wf: string, task: string) => `{"id":"wf:${wf}:${task}","status":"Created","data":1,"enqueued_at":0,"wf":"${wf}","task":"${task}"}`
          for (let i = 0; i < n; i++) {
            const id = `t${i}`
            const task = (name: string, q: Queue, deps: string[] = []) => ({
              name, jobId: `wf:${id}:${name}`, queueId: q.queueId(), priority: 0, hasPriority: false, deps, always: false, queue: q, item: item(id, name),
            })
            await st.submit({ id, hash: "h", failFast: false, undoOnCancel: false, tasks: [task("a", qa), task("b", qb, ["a"]), task("c", qa, ["b"]), task("d", qb, ["c"])] })
          }
          let done = 0
          let refused = 0
          const completed = async () => (await st.workflows("completed", 0, 100)).length
          for (const end = Date.now() + 40_000; Date.now() < end; ) {
            const got = await qa.dequeue()
            if (!got) {
              if ((await completed()) === 2 * n) break
              await new Promise((r) => setTimeout(r, 5))
              continue
            }
            const env = JSON.parse(got.payload)
            const r = await st.finishTask(qa.queueId(), got.ackId, { workflow: env.wf, task: env.task, undo: false, outcome: "completed", result: '{"by":"ts"}' })
            r.ok ? done++ : refused++
          }
          assert.equal(await goWf.next((l) => l === "submitted"), "submitted")
          assert.equal(await goWf.next((l) => l.startsWith("finished ")), `finished ${4 * n} 0`, "Go ran every task of qb, none refused")
          assert.equal(await goWf.exited, 0)
          assert.deepEqual([done, refused], [4 * n, 0], "TS ran every task of qa, none refused")
          assert.equal(await completed(), 2 * n)
          assert.deepEqual(j(await st.workflowCounts()), { completed: 2 * n })
          assert.equal(await st.depResult("g0", "a"), '{"by":"ts"}')
          assert.equal(await st.depResult("t0", "b"), '{"by":"go"}')
          st.close()
        })
      })
    })
  }

  describe("owner death", () => {
    test("a Go owner killed with rows claimed: TS gets them back after the timeout, not before", { timeout: 60_000 }, async () => {
      await each(async (t) => {
        const g = await t.go()
        const qs = t.ts({ hb: TS_HB })
        const q = qs.newQueue("q") // never claims: a survivor
        await g.cmd("open q fifo remove")
        for (const id of ["k1", "k2", "k3"]) await g.cmd(`enqueue q ${id}`)
        assert.equal((await g.cmd("dequeue q 2")).length, 2)
        const start = Date.now()
        const swept = () => Number(t.sql(t.file("q"), "SELECT swept_at FROM __sqliteq_clock")[0]?.swept_at ?? 0)
        await until("TS sweeps past Go's timeout", () => swept() > start + GO_HB + 500) // Go beats; its rows stay
        assert.equal(await q.len(), 1)
        assert.deepEqual(t.sql(t.file("q"), `SELECT COUNT(*) AS n FROM "q" WHERE status = 'processing'`)[0], { n: 2 })
        await g.kill()
        const killed = Date.now()
        await until("rows back pending", async () => (await q.len()) === 3)
        assert.ok(Date.now() - killed < GO_HB + 5000, "within a timeout of the kill, plus slack")
        assert.deepEqual(t.sql(t.file("q"), `SELECT COUNT(*) AS n FROM "q" WHERE status = 'pending' AND owner IS NULL`)[0], { n: 3 })
        assert.deepEqual((await drainTs(q)).sort(), ["k1", "k2", "k3"])
      })()
    })

    test("a TS owner killed with rows claimed: Go gets them back after the timeout", { timeout: 60_000 }, async () => {
      await each(async (t) => {
        const g = await t.go()
        await g.cmd("open q fifo remove") // never claims: a survivor
        const c = t.own(tsHolder(t.layout, t.root, "live"))
        assert.equal(await c.next(), "claimed")
        assert.equal((await g.cmd("stats q")).counts.processing, 2)
        await c.kill()
        await until("Go reaps the killed TS owner", async () => (await g.cmd("stats q")).counts.pending === 3)
        assert.equal((await g.cmd("stats q")).counts.processing, 0)
        assert.deepEqual((await g.cmd("drain q ack")).sort(), ["k1", "k2", "k3"])
        await g.close()
      })()
    })

    test("a clean close hands rows back at once, in both directions", async () => {
      await each(async (t) => {
        // TS child claims and closes
        const g = await t.go()
        await g.cmd("open q fifo remove")
        const c = t.own(tsHolder(t.layout, t.root, "close"))
        assert.equal(await c.next(), "claimed")
        assert.equal(await c.exited, 0)
        assert.equal((await g.cmd("stats q")).counts.pending, 3, "no wait for a timeout")
        assert.equal(t.sql(t.file("q"), "SELECT COUNT(*) AS n FROM __sqliteq_owners")[0]!.n, 0, "its owner row is dropped")
        assert.deepEqual((await g.cmd("drain q ack")).sort(), ["k1", "k2", "k3"])

        // Go claims and closes
        const qs = t.ts({ hb: 30_000 })
        const q = qs.newQueue("q")
        for (const id of ["m1", "m2"]) await g.cmd(`enqueue q ${id}`)
        assert.equal((await g.cmd("dequeue q 2")).length, 2)
        assert.equal(await q.len(), 0)
        await g.close()
        assert.equal(await q.len(), 2, "no wait for a timeout")
        assert.deepEqual(t.sql(t.file("q"), `SELECT COUNT(*) AS n FROM "q" WHERE status = 'pending' AND owner IS NULL`)[0], { n: 2 })
        assert.deepEqual((await drainTs(q)).sort(), ["m1", "m2"])
      })()
    })
  })
})

/** Drains Go's queue Tasks with acks. */
const drainGo = (g: Go): Promise<string[]> => g.cmd("drain Tasks ack")
