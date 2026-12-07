import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { spawn } from "node:child_process"
import { mkdtempSync, realpathSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { pathToFileURL } from "node:url"
import { DatabaseSync } from "node:sqlite"
import { Queues, type PriorityQueue, type Queue } from "../src/index.ts"
import { stopLoop, sweep } from "../src/owner.ts"
import { newFile, openHandle, release } from "../src/store.ts"
import type { OpenFile } from "../src/file.ts"

// Ports of Go sqliteq owner_test.go. Short timeouts come from the Queues
// constructor, which skips open()'s 5 s floor, as Go's fastStore sets the
// config field past New.

const hour = 3_600_000
const defaultHb = 30_000

interface Variant {
  name: string
  priority?: boolean
  single?: boolean
  removeOnComplete?: boolean
}

// The queue kinds and layouts every owner case runs on.
const variants: Variant[] = [
  { name: "fifo" },
  { name: "priority", priority: true },
  { name: "keep", removeOnComplete: false },
  { name: "single file", single: true },
]

interface T {
  dir: string
  defer(fn: () => void): void
}

async function withTmp(fn: (t: T) => Promise<void>): Promise<void> {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-owner-")))
  const cleanups: (() => void)[] = []
  try {
    await fn({ dir, defer: (c) => cleanups.push(c) })
  } finally {
    for (const c of cleanups.reverse()) {
      try {
        c()
      } catch {
        // a killed file, closed already
      }
    }
    rmSync(dir, { recursive: true, force: true })
  }
}

// A store with timeout hb and queue "q" of variant v.
function store(t: T, hb: number, v: Variant = { name: "fifo" }): { qs: Queues; a: Queue; path: string } {
  const root = v.single ? join(t.dir, "one.db") : t.dir
  const qs = new Queues(root, v.single ?? false, 1000, hb)
  t.defer(() => qs.close())
  const opts = { removeOnComplete: v.removeOnComplete }
  const a = v.priority ? (qs.newPriorityQueue("q", opts) as PriorityQueue) : qs.newQueue("q", opts)
  return { qs, a, path: v.single ? root : join(root, "q.db") }
}

// The same queue through a second file object on the path: another owner, as another process.
function other(t: T, q: Queue): Queue {
  const f = q.file
  const g = newFile(f.key, f.scope.slice("sqliteq:".length), f.pages, f.heartbeatMs)
  t.defer(() => release(g))
  return openHandle(g, q.name, q.priority, q.removeOnComplete)
}

// Stops f as a killed process stops: no hand-back; its owner row and processing rows stay.
function kill(f: OpenFile): void {
  stopLoop(f)
  f.closed = true
  f.db.close()
}

async function claim1(q: Queue): Promise<string> {
  assert.equal(await q.enqueue("job", ""), true)
  const it = await q.dequeue()
  assert.ok(it, "claim failed")
  return it.ackId
}

// Raw access from a connection of its own.
function raw(path: string) {
  const use = <R>(f: (db: DatabaseSync) => R): R => {
    const db = new DatabaseSync(path)
    db.exec("PRAGMA busy_timeout=2000")
    try {
      return f(db)
    } finally {
      db.close()
    }
  }
  return {
    all: (sql: string, ...args: (string | number)[]) => use((db) => db.prepare(sql).all(...args) as Record<string, any>[]),
    exec: (sql: string, ...args: (string | number)[]) => void use((db) => db.prepare(sql).run(...args)),
    row(): { status: string; owner: string | null } {
      const r = this.all(`SELECT status, owner FROM "q"`)
      assert.equal(r.length, 1)
      return r[0] as { status: string; owner: string | null }
    },
    owners: (): number => Number(use((db) => db.prepare("SELECT COUNT(*) AS n FROM __sqliteq_owners").get()!.n)),
    sweptAt: (): number => Number(use((db) => db.prepare("SELECT swept_at FROM __sqliteq_clock").get()?.swept_at ?? 0)),
  }
}

async function eventually(what: string, cond: () => boolean | Promise<boolean>, ms = 10_000): Promise<void> {
  for (const end = Date.now() + ms; Date.now() < end; await new Promise((r) => setTimeout(r, 10))) {
    if (await cond()) return
  }
  assert.fail(`timed out: ${what}`)
}

// Waits until some sweep of the file ran past start + ms: a check that something did not happen, by the file's clock.
const sweptPast = (path: string, at: number) => eventually(`a sweep past ${at}`, () => raw(path).sweptAt() > at)

const brokenClock = "CREATE TRIGGER nope BEFORE UPDATE ON __sqliteq_clock BEGIN SELECT RAISE(ABORT, 'nope'); END"

describe("owner row", () => {
  test("a process that never claims writes none; the first claim, also an empty one, writes it", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      await a.enqueue("x", "")
      await a.len()
      sweep(a.file, [a], false, false)
      assert.equal(raw(path).owners(), 0)
      assert.equal(a.file.claimed, false)
      await a.dequeue()
      assert.equal(raw(path).owners(), 1)
      const [o] = raw(path).all("SELECT id, typeof(expires_at) AS e FROM __sqliteq_owners")
      assert.deepEqual({ ...o }, { id: a.file.owner, e: "integer" })
      const [c] = raw(path).all("SELECT typeof(swept_at) AS s, typeof(moved) AS m FROM __sqliteq_clock")
      assert.deepEqual({ ...c }, { s: "integer", m: "integer" })
      assert.equal(raw(path).row().owner, a.file.owner)
    })
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      assert.equal(await a.dequeue(), null)
      assert.equal(raw(path).owners(), 1, "an empty claim is a consumer's")
    })
  })

  test("two files: an owner each, a row only in the file this process claims from", async () => {
    await withTmp(async (t) => {
      const qs = new Queues(t.dir, false, 1000, defaultHb)
      t.defer(() => qs.close())
      const x = qs.newQueue("x")
      const y = qs.newQueue("y")
      assert.notEqual(x.file.owner, y.file.owner)
      await x.enqueue("a", "")
      await x.dequeue()
      assert.deepEqual(raw(join(t.dir, "x.db")).all("SELECT id FROM __sqliteq_owners").map((r) => r.id), [x.file.owner])
      assert.equal(raw(join(t.dir, "y.db")).owners(), 0)
      await y.dequeue()
      assert.deepEqual(raw(join(t.dir, "y.db")).all("SELECT id FROM __sqliteq_owners").map((r) => r.id), [y.file.owner])
    })
  })

  test("a process that froze past two intervals beats before it claims again", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      await claim1(a)
      a.file.lastBeat -= hour
      raw(path).exec("DELETE FROM __sqliteq_owners") // another process reaped it
      await claim1(a)
      const [r] = raw(path).all("SELECT expires_at FROM __sqliteq_owners WHERE id = ?", a.file.owner)
      assert.ok(r, "the owner row is back before the claim")
      const left = Number(r.expires_at) - Date.now()
      assert.ok(left > 20_000 && left <= 31_000, `left ${left} ms`)
    })
  })

  test("a claim whose beat fails takes no row and leaves the owner unclaimed", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      await a.enqueue("job", "")
      raw(path).exec(brokenClock)
      await assert.rejects(a.dequeue(), /nope/)
      assert.equal(a.file.claimed, false)
      assert.equal(raw(path).row().status, "pending")
      raw(path).exec("DROP TRIGGER nope")
      assert.ok(await a.dequeue())
    })
  })
})

describe("sweep", () => {
  for (const v of variants) {
    test(`another owner's sweeps leave a live owner's row alone (${v.name})`, async () => {
      await withTmp(async (t) => {
        const hb = 300
        const { a, path } = store(t, hb, v)
        const ack = await claim1(a)
        const b = other(t, a)
        await sweptPast(path, Date.now() + 2 * hb) // both sweep, a beats
        assert.deepEqual({ ...raw(path).row() }, { status: "processing", owner: a.file.owner })
        assert.equal(await b.len(), 0)
        assert.equal(await a.acknowledge(ack), true)
      })
    })

    test(`a survivor that never claims gets a killed owner's row back within a timeout, and is woken (${v.name})`, async () => {
      await withTmp(async (t) => {
        const hb = 300
        const { a, path } = store(t, hb, v)
        const woke: boolean[] = []
        const cancel = a.onPauseChange((p) => woke.push(p))
        const b = other(t, a)
        await claim1(b)
        kill(b.file)
        assert.equal(raw(path).row().status, "processing")
        const start = Date.now()
        await eventually("dead owner's row pending", async () => (await a.len()) === 1)
        assert.ok(Date.now() - start < 5000)
        assert.equal(raw(path).row().owner, null)
        await eventually("hook woken", () => woke.length > 0)
        assert.ok(woke.every((p) => p === false))
        cancel()
        assert.equal(a.file.claimed, false, "no owner row before the first claim")
        const it = await a.dequeue()
        assert.ok(it && (await a.acknowledge(it.ackId)))
        await eventually("dead owner's row dropped", () => raw(path).owners() === 1)
      })
    })
  }

  test("after a crash the restarted process gets its old rows back one timeout later, not at open", async () => {
    await withTmp(async (t) => {
      const hb = 300
      const { qs, a } = store(t, hb)
      await claim1(a)
      kill(a.file)
      qs.close()
      const { a: again } = store(t, hb)
      assert.equal(await again.len(), 0)
      await eventually("old row pending", async () => (await again.len()) === 1)
    })
  })

  test("processes gone before their second sweep still reap: a heartbeat moves on once", async () => {
    await withTmp(async (t) => {
      const hb = 600
      const { a } = store(t, hb)
      await claim1(a)
      const { key, scope, pages } = a.file
      kill(a.file)
      for (let i = 0; ; i++) {
        await new Promise((r) => setTimeout(r, hb / 2)) // above the gap limit
        const f = newFile(key, scope.slice("sqliteq:".length), pages, hb)
        const n = await openHandle(f, "q", false, true).len()
        release(f)
        if (n === 1) return
        assert.ok(i < 10, "the dead owner's row is back within a few opens")
      }
    })
  })

  test("a requeue by another owner's sweep or hand-back wakes this one's next sweep once", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      const wakes = (q: Queue) => sweep(q.file, [q], false, false).wake
      assert.equal(wakes(a), false)
      const observer = other(t, a)
      const dead = other(t, a)
      await claim1(dead)
      kill(dead.file)
      raw(path).exec("UPDATE __sqliteq_owners SET expires_at = 0")
      wakes(observer) // requeues
      assert.equal(await a.len(), 1)
      assert.equal(wakes(a), true)
      assert.equal(wakes(a), false)

      const leaver = other(t, a)
      assert.ok(await leaver.dequeue())
      release(leaver.file)
      assert.equal(await a.len(), 1)
      assert.equal(wakes(a), true)
    })
  })

  test("opening another table does not use up a requeue the loop has not seen", async () => {
    await withTmp(async (t) => {
      const { qs, a, path } = store(t, defaultHb, { name: "single", single: true })
      const observer = other(t, a)
      const dead = other(t, a)
      await claim1(dead)
      kill(dead.file)
      raw(path).exec("UPDATE __sqliteq_owners SET expires_at = 0")
      sweep(observer.file, [observer], false, false)
      qs.newQueue("y")
      assert.equal(sweep(a.file, [a], false, false).wake, true)
    })
  })

  test("a processing row with no owner (older version) goes back on a table's first open only", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      raw(path).exec(`INSERT INTO "q" (data, status, ack) VALUES (x'00', 'processing', 0)`)
      sweep(a.file, [a], false, false)
      assert.equal(raw(path).row().status, "processing")
      other(t, a)
      assert.equal(raw(path).row().status, "pending")
    })
  })

  test("no dead owner: no table read; a full read or another process's reap makes it read", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      const db = raw(path)
      db.exec(`INSERT INTO "q" (data, status, ack, owner) VALUES (x'00', 'processing', 0, 'gone')`)
      sweep(a.file, [a], false, false)
      assert.equal(db.row().status, "processing")
      sweep(a.file, null, false, true) // the loop's read once per timeout
      assert.equal(db.row().status, "pending")
      db.exec(`UPDATE "q" SET status = 'processing', owner = 'gone'`)
      sweep(a.file, [a], false, false)
      const b = other(t, a)
      db.exec(`UPDATE "q" SET status = 'pending'`)
      db.exec("INSERT INTO __sqliteq_owners (id, expires_at) VALUES ('dead', 0)")
      sweep(b.file, [b], false, false)
      db.exec(`UPDATE "q" SET status = 'processing', owner = 'gone'`)
      sweep(a.file, [a], false, false)
      assert.equal(db.row().status, "pending", "the count made this process read its table")
    })
  })

  test("a failed table does not stop the sweep; a failed clock write commits nothing", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      const db = raw(path)
      db.exec(`INSERT INTO "q" (data, status, ack, owner) VALUES (x'00', 'processing', 0, 'gone')`)
      const ghost = { table: `"nope"`, name: "nope" } as unknown as Queue
      const r = sweep(a.file, [ghost, a], false, true)
      assert.match(String(r.err?.message), /^nope: no such table/)
      assert.equal(db.row().status, "pending")
      db.exec(`UPDATE "q" SET status = 'processing', owner = 'gone'`)
      db.exec(brokenClock)
      assert.throws(() => sweep(a.file, [a], false, true), /nope/)
      assert.equal(db.row().status, "processing")
    })
  })

  test("the loop logs a failed sweep and sweeps again at the next tick", async () => {
    const logged: string[] = []
    const orig = console.error
    console.error = (...args: unknown[]) => void logged.push(args.join(" "))
    try {
      await withTmp(async (t) => {
        const { a, path } = store(t, 60)
        raw(path).exec(brokenClock)
        await eventually("the failed sweep is logged", () => logged.some((l) => l.startsWith("sqliteq: sweep of")))
        raw(path).exec("DROP TRIGGER nope")
        await claim1(a)
        const b = other(t, a)
        kill(a.file)
        await eventually("the loop sweeps again", () => raw(path).row().status === "pending")
        void b
      })
    } finally {
      console.error = orig
    }
  })

  test("a row of this object requeued by another process leaves len counting it once", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      const ack = await claim1(a)
      raw(path).exec("UPDATE __sqliteq_owners SET expires_at = 0 WHERE id = ?", a.file.owner) // a froze
      other(t, a) // its first open requeues
      assert.equal(await a.len(), 2, "pending 1 + handed out 1, before a sees it")
      let woke = 0
      a.onPauseChange(() => woke++)
      assert.equal(sweep(a.file, null, false, false).wake, true)
      a.wake()
      assert.equal(woke, 1)
      assert.equal(await a.len(), 1)
      assert.equal(await a.acknowledge(ack), false, "a stale ack")
    })
  })
})

describe("gap guard", () => {
  // a sees b's killed owner row.
  async function setup(t: T) {
    const { a, path } = store(t, defaultHb)
    const b = other(t, a)
    await claim1(b)
    kill(b.file)
    return { a, path, dead: b.file.owner, db: raw(path) }
  }
  const sweepRead = (a: Queue, db: ReturnType<typeof raw>) => {
    sweep(a.file, [a], false, false)
    const [o] = db.all("SELECT expires_at FROM __sqliteq_owners")
    return { status: db.row().status, expires: Number(o?.expires_at ?? 0) }
  }

  test("a long gap moves heartbeats on once: no reap; a second gap moves nothing", async () => {
    await withTmp(async (t) => {
      const { a, db, dead } = await setup(t)
      let now = Date.now()
      db.exec("UPDATE __sqliteq_clock SET swept_at = ?", now - hour)
      db.exec("UPDATE __sqliteq_owners SET expires_at = ? WHERE id = ?", now - hour + 1000, dead)
      const r = sweepRead(a, db)
      assert.equal(r.status, "processing")
      assert.ok(r.expires >= now, `expires ${r.expires - now} ms from now`)
      now = Date.now()
      db.exec("UPDATE __sqliteq_clock SET swept_at = ?", now - hour)
      db.exec("UPDATE __sqliteq_owners SET expires_at = ?", now - 1)
      assert.equal(sweepRead(a, db).status, "pending")
      assert.equal(db.owners(), 0)
    })
  })

  test("a clock set back moves heartbeats back with it", async () => {
    await withTmp(async (t) => {
      const { a, db, dead } = await setup(t)
      const now = Date.now()
      db.exec("UPDATE __sqliteq_clock SET swept_at = ?", now + hour)
      db.exec("UPDATE __sqliteq_owners SET expires_at = ? WHERE id = ?", now + hour + 1000, dead)
      const r = sweepRead(a, db)
      assert.equal(r.status, "processing")
      assert.ok(r.expires >= now && r.expires <= now + 10_000, `expires ${r.expires - now} ms from now`)
    })
  })

  test("a first claim right after the clock went back is not moved with it", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      const b = other(t, a)
      raw(path).exec("UPDATE __sqliteq_clock SET swept_at = ?", Date.now() + hour)
      const ack = await claim1(b)
      sweep(a.file, [a], false, false)
      assert.equal(raw(path).row().status, "processing")
      assert.equal(await b.acknowledge(ack), true)
    })
  })

  test("an unreadable clock is repaired; no clock row takes no owner for dead", async () => {
    await withTmp(async (t) => {
      const { a, db } = await setup(t)
      db.exec("UPDATE __sqliteq_clock SET swept_at = 'x'")
      assert.equal(sweep(a.file, [a], false, false).err, null)
      db.exec("DELETE FROM __sqliteq_clock")
      db.exec("UPDATE __sqliteq_owners SET expires_at = 0")
      assert.equal(sweepRead(a, db).status, "processing")
      assert.equal(sweepRead(a, db).status, "pending", "the next sweep reaps")
    })
  })
})

describe("hand-back", () => {
  for (const v of variants) {
    test(`the last close hands rows back, drops the owner row and stops the loop (${v.name})`, async () => {
      await withTmp(async (t) => {
        const { qs, a, path } = store(t, defaultHb, v)
        const ack = await claim1(a)
        await claim1(a)
        assert.equal(await a.acknowledge(ack), true)
        const f = a.file
        assert.ok(f.loop)
        qs.close()
        assert.equal(f.loop, null)
        const [r] = raw(path).all(
          `SELECT COUNT(*) FILTER (WHERE status = 'pending') AS pending, COUNT(owner) FILTER (WHERE status <> 'completed') AS owned FROM "q"`,
        )
        assert.deepEqual([Number(r!.pending), Number(r!.owned), raw(path).owners()], [1, 0, 0])
      })
    })
  }

  test("a hand-back that fails changes nothing: the rows return one timeout later", async () => {
    await withTmp(async (t) => {
      const { qs, a, path } = store(t, defaultHb)
      await claim1(a)
      raw(path).exec("DROP TABLE __sqliteq_owners")
      const owner = a.file.owner
      qs.close()
      assert.deepEqual({ ...raw(path).row() }, { status: "processing", owner })
    })
  })
})

// A child of the current runtime running script; reads $DB and $MOD.
function child(script: string, env: Record<string, string>) {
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
    p,
    exited,
    async line(): Promise<string> {
      while (lines.length === 0) await new Promise<void>((r) => waiting.push(r))
      return lines.shift()!
    },
  }
}

const mod = () => pathToFileURL(join(import.meta.dirname, "..", "src", "index.js")).href

// Child: opens queue q in $DB with timeout $HB, adds and claims "7", prints "claimed", then $THEN.
const claimer = (then: string) => `(async () => {
  const { Queues } = await import(process.env.MOD)
  const qs = new Queues(process.env.DB, false, 1000, Number(process.env.HB))
  const q = qs.newQueue("q")
  await q.enqueue("7", "")
  if (!(await q.dequeue())) throw new Error("no claim")
  console.log("claimed")
  ${then}
})()`

describe("another process", () => {
  test("a live process's row stays; once it is killed the survivor, which never claimed, gets it and is woken", async () => {
    await withTmp(async (t) => {
      const hb = 1000
      const { a, path } = store(t, hb)
      const woke: boolean[] = []
      a.onPauseChange((p) => woke.push(p))
      const c = child(claimer("process.stdin.resume() // alive until killed"), { DB: t.dir, MOD: mod(), HB: String(hb) })
      t.defer(() => c.p.kill("SIGKILL"))
      assert.equal(await c.line(), "claimed")
      await sweptPast(path, Date.now() + 1.5 * hb) // past one timeout, the child alive
      assert.equal(raw(path).row().status, "processing")
      assert.equal(await a.len(), 0)
      assert.equal(woke.length, 0)

      c.p.kill("SIGKILL")
      await c.exited
      await eventually("the killed owner's row back", async () => (await a.len()) === 1, 15_000)
      await eventually("woken", () => woke.length > 0)
      assert.equal((await a.dequeue())?.payload, "7")
    })
  })

  test("a clean close in another process returns its rows at once", async () => {
    await withTmp(async (t) => {
      const { a, path } = store(t, defaultHb)
      const c = child(claimer("qs.close()"), { DB: t.dir, MOD: mod(), HB: String(defaultHb) })
      assert.equal(await c.line(), "claimed")
      assert.equal(await c.exited, 0)
      assert.equal(raw(path).row().status, "pending")
      assert.equal(raw(path).owners(), 0)
      assert.equal(sweep(a.file, null, false, false).wake, true)
      assert.equal(await a.len(), 1)
    })
  })

  test("a process with a queue open and no close exits on its own: the sweep timer is unref'd", async () => {
    await withTmp(async (t) => {
      const c = child(claimer(""), { DB: t.dir, MOD: mod(), HB: "1000" })
      assert.equal(await c.line(), "claimed")
      assert.equal(await c.exited, 0)
    })
  })
})
