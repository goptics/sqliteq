import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { immediate } from "../src/driver.ts"
import { trim } from "../src/outcome.ts"
import { ask, barrier, child, claim, collect, job, modUrl, outcomeOf, until, withQueue } from "./helpers.ts"

// Ports of the Go sqliteq outcome tests (queue_test.go, outcome.go): records,
// watches, retention. A second owner (other()) stands for another process.

const n = (v: unknown) => Number(v)
const jobsOf = (q: { name: string }) => `"${q.name}__sqliteq_jobs"`

describe("outcome records and watches", () => {
  test("completed, failed: each ends its watch once, with the record's fields", async () => {
    await withQueue(async ({ q, sql }) => {
      const cases: [string, (ack: string) => Promise<boolean>, object][] = [
        ["ack", (a) => q.acknowledge(a), { id: "ack", state: "completed" }],
        ["rej", (a) => q.reject(a, "boom"), { id: "rej", state: "failed", error: "boom" }],
      ]
      for (const [id, finish, want] of cases) {
        const c = collect(q, id)
        await q.enqueue(job(id), "")
        const ack = await claim(q)
        await barrier(q)
        assert.deepEqual(c.got, [], `${id}: reported before its end`)
        assert.equal(await finish(ack), true)
        await until(() => c.got.length > 0, `outcome of ${id}`)
        await barrier(q)
        assert.deepEqual(c.got, [want]) // once
      }
      // A job with no id writes no record: two above, none for this one
      await q.enqueue("plain", "")
      await q.acknowledge(await claim(q))
      assert.equal(sql(`SELECT COUNT(*) AS n FROM ${jobsOf(q)} WHERE job_id NOT LIKE 'barrier-%'`)[0]!.n, 2)
    })
  })

  test("the record is as Go writes it", async () => {
    await withQueue(async ({ q, sql }) => {
      const before = Date.now()
      await q.enqueue(job("a"), "")
      await q.acknowledge(await claim(q))
      await q.enqueue(job("b"), "")
      await q.reject(await claim(q), "why")
      const rows = sql(`SELECT job_id, state, error, result, finished_at FROM ${jobsOf(q)} ORDER BY seq`)
      assert.deepEqual(rows.map((r) => [r.job_id, r.state, r.error, r.result]), [["a", "completed", null, null], ["b", "failed", "why", null]])
      for (const r of rows) assert.ok(n(r.finished_at) >= before && n(r.finished_at) <= Date.now())
      assert.equal(typeof rows[0]!.finished_at, "number")
    })
  })

  test("a job with only an EnqueueOnce id (raw payload) has an outcome", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue("raw", "once-id")
      const done = outcomeOf(q, "once-id")
      await q.acknowledge(await claim(q))
      assert.deepEqual(await done, { id: "once-id", state: "completed" })
    })
  })

  test("an outcome kept before the watch is reported; cancel stops a watch", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue(job("early"), "")
      await q.reject(await claim(q), "late watcher")
      assert.deepEqual(await outcomeOf(q, "early"), { id: "early", state: "failed", error: "late watcher" })

      const c = collect(q, "never")
      c.stop()
      c.stop()
      await q.enqueue(job("never"), "")
      await q.acknowledge(await claim(q))
      await barrier(q)
      assert.deepEqual(c.got, [])
    })
  })

  test("close drops watches without calling them and stops the poll; a closed queue watches nothing", async () => {
    await withQueue(async ({ q }) => {
      const c = collect(q, "x")
      assert.equal(q.polling, true)
      q.close()
      assert.equal(q.polling, false)
      const late = collect(q, "y")
      q.file.db.prepare(`INSERT INTO ${jobsOf(q)} (job_id, state, finished_at) VALUES ('x', 'completed', 1), ('y', 'completed', 1)`).run()
      assert.equal(q.polling, false)
      await new Promise((r) => setTimeout(r, 120)) // two poll periods: a live poll would have fired
      assert.deepEqual([c.got, late.got], [[], []])
    })
  })

  test("the poll runs while something watches, and stops after", async () => {
    await withQueue(async ({ q }) => {
      assert.equal(q.polling, false)
      const stop = q.watchOutcome("x", () => {})
      assert.equal(q.polling, true)
      stop()
      await until(() => !q.polling, "the poll to stop")
      const off = q.onCancel(() => {})
      assert.equal(q.polling, true)
      off()
      await until(() => !q.polling, "the poll to stop")
    })
  })

  test("re-add with an id drops the old record: the earlier run is not reported", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.enqueue(job("r"), "r")
      await q.acknowledge(await claim(q))
      assert.equal(sql(`SELECT COUNT(*) AS n FROM ${jobsOf(q)}`)[0]!.n, 1)
      await q.enqueue(job("r"), "r")
      assert.equal(sql(`SELECT COUNT(*) AS n FROM ${jobsOf(q)}`)[0]!.n, 0)
      const c = collect(q, "r")
      await barrier(q)
      assert.deepEqual(c.got, [])
      await q.acknowledge(await claim(q))
      await until(() => c.got.length === 1, "the new run's outcome")
    })
  })

  test("a result and an error read from rows as Go wrote them (BLOB and TEXT)", async () => {
    await withQueue(async ({ q }) => {
      const db = q.file.db
      const put = db.prepare(`INSERT INTO ${jobsOf(q)} (job_id, state, error, result, finished_at) VALUES (?, ?, ?, ?, 1)`)
      put.run("blob", "completed", null, new TextEncoder().encode('{"n":42}'))
      put.run("text", "completed", null, '"ok"')
      put.run("fail", "cancelled", "stopped", null)
      assert.deepEqual(await outcomeOf(q, "blob"), { id: "blob", state: "completed", result: '{"n":42}' })
      assert.deepEqual(await outcomeOf(q, "text"), { id: "text", state: "completed", result: '"ok"' })
      assert.deepEqual(await outcomeOf(q, "fail"), { id: "fail", state: "cancelled", error: "stopped" })
    })
  })

  test("many watches of kept records are all reported (by-id reads in chunks)", async () => {
    await withQueue(async ({ q }) => {
      const count = 2500
      const db = q.file.db
      immediate(db, () => {
        const put = db.prepare(`INSERT INTO ${jobsOf(q)} (job_id, state, finished_at) VALUES (?, 'completed', 1)`)
        for (let i = 0; i < count; i++) put.run(`m${i}`)
      })
      const seen = new Set<string>()
      for (let i = 0; i < count; i++) q.watchOutcome(`m${i}`, (o) => seen.add(o.id))
      await until(() => seen.size === count, "every record")
    })
  })

  test("a throwing fn does not stop the other watches", async () => {
    await withQueue(async ({ q }) => {
      const errs: string[] = []
      const log = console.error
      console.error = (m: string) => void errs.push(m)
      try {
        q.watchOutcome("x", () => {
          throw new Error("bad fn")
        })
        const ok = outcomeOf(q, "x")
        q.file.db.prepare(`INSERT INTO ${jobsOf(q)} (job_id, state, finished_at) VALUES ('x', 'completed', 1)`).run()
        await ok
      } finally {
        console.error = log
      }
      assert.equal(errs.length, 1)
    })
  })
})

describe("kept rows", () => {
  test("each end keeps its row with its status", async () => {
    await withQueue(async ({ q, sql }) => {
      for (const id of ["c", "f", "x"]) await q.enqueue(job(id), "")
      const [ac, af, ax] = [await claim(q), await claim(q), await claim(q)]
      assert.equal(await q.acknowledge(ac), true)
      assert.equal(await q.reject(af, "no"), true)
      assert.equal(await q.acknowledgeCancelled(ax, "stop"), true)
      assert.deepEqual(sql(`SELECT status, ack FROM "q" ORDER BY id`).map((r) => [r.status, n(r.ack)]), [["completed", 1], ["failed", 1], ["cancelled", 1]])
      assert.deepEqual(await outcomeOf(q, "x"), { id: "x", state: "cancelled", error: "stop" })
      // a second finish of the same row is refused
      assert.equal(await q.acknowledgeCancelled(ax, "again"), false)
    }, { removeOnComplete: false })
  })

  test("acknowledgeCancelled on a deleted-on-complete queue records the outcome and counts as failed", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.enqueue(job("x"), "")
      assert.equal(await q.acknowledgeCancelled(await claim(q), "stop"), true)
      assert.equal(sql(`SELECT COUNT(*) AS n FROM "q"`)[0]!.n, 0)
      assert.deepEqual(sql(`SELECT state, error FROM ${jobsOf(q)}`), [{ state: "cancelled", error: "stop" }])
      assert.equal(sql(`SELECT value FROM "q__sqliteq_meta" WHERE key = 'failed'`)[0]!.value, 1)
    })
  })
})

describe("across processes", () => {
  test("an outcome written by another owner resolves this one's watch", async () => {
    await withQueue(async ({ q, other }) => {
      const b = other()
      const done = outcomeOf(q, "x")
      await q.enqueue(job("x"), "")
      await b.acknowledge(await claim(b))
      assert.deepEqual(await done, { id: "x", state: "completed" })
    })
  })

  test("a real second process ends a watch, and sees the cancel and the pause of this one", async () => {
    await withQueue(async ({ dir, q }) => {
      const p = child(
        `(async () => {
           const { open } = await import(process.env.MOD)
           const qs = open(process.env.DB)
           const q = qs.newQueue("q")
           const cancels = []
           q.onCancel((id) => cancels.push(id))
           console.log("ready")
           let buf = ""
           process.stdin.on("data", async (d) => {
             buf += d
             for (let i = buf.indexOf("\\n"); i >= 0; i = buf.indexOf("\\n")) {
               const cmd = buf.slice(0, i)
               buf = buf.slice(i + 1)
               if (cmd === "ack") { await q.acknowledge((await q.dequeue()).ackId); console.log("acked") }
               else if (cmd === "cancels") console.log(JSON.stringify(cancels))
               else if (cmd === "pop") console.log(JSON.stringify(await q.dequeue()))
               else if (cmd === "cancel") { await q.cancelJob("remote"); console.log("cancelled") }
               else if (cmd === "pause") { await q.pause(); console.log("paused") }
               else if (cmd === "resume") { await q.resume(); console.log("resumed") }
               else if (cmd === "quit") { qs.close(); process.exit(0) }
             }
           })
         })()`,
        { DB: dir, MOD: modUrl() },
      )
      try {
        assert.equal(await p.line(), "ready")

        // outcome: the child finishes a job this process watches
        const done = outcomeOf(q, "x")
        await q.enqueue(job("x"), "")
        p.send("ack")
        assert.equal(await p.line(), "acked")
        assert.deepEqual(await done, { id: "x", state: "completed" })

        // cancel: this process marks, the child's hook hears it
        await q.cancelJob("running")
        assert.deepEqual(JSON.parse(await ask(p, "cancels", (l) => l.includes("running"))), ["running"])

        // cancel the other way: the child marks, this process's hook hears it
        const mine: string[] = []
        q.onCancel((id) => mine.push(id))
        p.send("cancel")
        assert.equal(await p.line(), "cancelled")
        await until(() => mine.includes("remote"), "the child's cancel")

        // pause: this process pauses; the child's pop is refused; resume lets it pop
        await q.enqueue(job("y"), "")
        await q.pause()
        p.send("pop")
        assert.equal(await p.line(), "null")
        await q.resume()
        const popped = await ask(p, "pop", (l) => l !== "null")
        assert.equal(JSON.parse(popped).payload, job("y"))
      } finally {
        p.send("quit")
        await p.exited
      }
    })
  })
})

describe("retention", () => {
  const min = 60_000
  const day = 24 * 60 * min
  const put = (db: any, jobs: string, id: string, state: string, at: number) =>
    db.prepare(`INSERT INTO ${jobs} (job_id, state, finished_at) VALUES (?, ?, ?)`).run(id, state, at)
  const count = (sql: Function, jobs: string, where = "1") => n(sql(`SELECT COUNT(*) AS n FROM ${jobs} WHERE ${where}`)[0]!.n)

  test("age and count limits per group; the count limit spares records younger than a minute", async () => {
    await withQueue(async ({ q, sql }) => {
      const db = q.file.db
      const jobs = jobsOf(q)
      const now = Date.now()
      immediate(db, () => {
        for (let i = 0; i < 1005; i++) put(db, jobs, `fresh${i}`, "completed", now)
        trim(db, jobs, now)
      })
      assert.equal(count(sql, jobs), 1005)
      db.exec(`DELETE FROM ${jobs}`)

      immediate(db, () => {
        for (let i = 0; i < 1005; i++) put(db, jobs, `c${i}`, "completed", now - 2 * min + i)
        put(db, jobs, "old", "failed", now - 7 * day)
        put(db, jobs, "new", "cancelled", now)
        trim(db, jobs, now)
      })
      assert.equal(count(sql, jobs), 1001)
      assert.equal(sql(`SELECT job_id FROM ${jobs} WHERE state = 'completed' ORDER BY finished_at LIMIT 1`)[0]!.job_id, "c5")
      assert.equal(count(sql, jobs, "job_id = 'old'"), 0)
    })
  })

  test("ties on finished_at keep exactly N, newest by seq; failed and cancelled are one group", async () => {
    await withQueue(async ({ q, sql }) => {
      const db = q.file.db
      const jobs = jobsOf(q)
      const now = Date.now()
      const at = now - 2 * min
      immediate(db, () => {
        for (let i = 0; i < 1005; i++) put(db, jobs, `c${i}`, "completed", at)
        for (let i = 0; i < 10003; i++) put(db, jobs, `f${i}`, i % 2 === 1 ? "cancelled" : "failed", at)
        trim(db, jobs, now)
      })
      assert.equal(count(sql, jobs, "state = 'completed'"), 1000)
      assert.equal(count(sql, jobs, "state <> 'completed'"), 10000)
      for (const gone of ["c0", "c4", "f0", "f2"]) assert.equal(count(sql, jobs, `job_id = '${gone}'`), 0, gone)
    })
  })

  test("a queue object's first record trims", async () => {
    await withQueue(async ({ q, other, sql }) => {
      const jobs = jobsOf(q)
      put(q.file.db, jobs, "stale", "completed", Date.now() - 2 * day)
      const b = other() // records counter at 0
      await b.enqueue(job("one"), "")
      await b.acknowledge(await claim(b))
      assert.equal(count(sql, jobs, "job_id = 'stale'"), 0)
      // the second record of the same object does not
      put(q.file.db, jobs, "stale2", "completed", Date.now() - 2 * day)
      await b.enqueue(job("two"), "")
      await b.acknowledge(await claim(b))
      assert.equal(count(sql, jobs, "job_id = 'stale2'"), 1)
    })
  })

  test("the sweep trims by age and drops expired cancel marks", async () => {
    await withQueue(async ({ q, sql }) => {
      const jobs = jobsOf(q)
      const old = Date.now() - 7 * day
      put(q.file.db, jobs, "old", "failed", old)
      put(q.file.db, jobs, "new", "failed", Date.now())
      q.file.db.prepare(`INSERT INTO "q__sqliteq_cancelled" (job_id, expires_at) VALUES ('gone', ?)`).run(old)
      await q.cancelJob("live")
      await q.retain()
      assert.equal(count(sql, jobs), 1)
      assert.deepEqual(sql(`SELECT job_id FROM "q__sqliteq_cancelled"`), [{ job_id: "live" }])
    })
  })

  test("purge clears records and marks", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.enqueue(job("done"), "")
      await q.acknowledge(await claim(q))
      await q.cancelJob("later")
      await q.purge()
      assert.equal(count(sql, jobsOf(q)), 0)
      assert.equal(count(sql, `"q__sqliteq_cancelled"`), 0)
      await q.enqueue(job("later"), "")
      assert.ok(await q.dequeue(), "the purged mark is gone")
    })
  })
})
