import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { JobEndedError } from "../src/index.ts"
import { barrier, claim, collect, job, outcomeOf, until, withQueue } from "./helpers.ts"

// Ports of the Go sqliteq cancel tests (queue_test.go, cancel.go): marks,
// the gated claim, onCancel. A second owner (other()) stands for another process.

const n = (v: unknown) => Number(v)
const marks = (sql: Function) => n(sql(`SELECT COUNT(*) AS n FROM "q__sqliteq_cancelled"`)[0]!.n)

describe("cancelJob", () => {
  test("rejects an empty id, a closed queue, and a job whose record shows it ended", async () => {
    await withQueue(async ({ q }) => {
      await assert.rejects(q.cancelJob(""), /empty job id/)
      await q.enqueue(job("a"), "")
      await q.acknowledge(await claim(q))
      await assert.rejects(q.cancelJob("a"), (e: Error) => e instanceof JobEndedError && e.name === "JobEndedError")
      q.close()
      await assert.rejects(q.cancelJob("x"), /closed/)
    })
  })

  test("a mark is stored with a 24 h expiry; an expired one is dropped by the next cancel", async () => {
    await withQueue(async ({ q, sql }) => {
      const before = Date.now()
      await q.cancelJob("a")
      const [row] = sql(`SELECT job_id, expires_at FROM "q__sqliteq_cancelled"`)
      assert.equal(row!.job_id, "a")
      const ttl = n(row!.expires_at) - before
      assert.ok(ttl >= 24 * 3600_000 && ttl < 24 * 3600_000 + 5000, `ttl ${ttl}`)
      q.file.db.exec(`UPDATE "q__sqliteq_cancelled" SET expires_at = 1`)
      await q.cancelJob("b")
      assert.deepEqual(sql(`SELECT job_id FROM "q__sqliteq_cancelled"`), [{ job_id: "b" }])
    })
  })

  test("a waiting job is dropped by every pop, with outcome cancelled", async () => {
    await withQueue(async ({ q, sql }) => {
      for (const id of ["a", "b", "c", "d", "e"]) await q.enqueue(job(id), "")
      await q.enqueue("raw", "f") // an id from the add, not JSON
      await q.enqueue("g", "")
      const a = collect(q, "a")
      const f = collect(q, "f")
      for (const id of ["a", "c", "d", "f"]) await q.cancelJob(id)

      assert.equal((await q.dequeue())!.payload, job("b"))
      const batch = await q.dequeueBatchWithAckIds(2)
      assert.deepEqual(batch.items.map((i) => i.payload), [job("e"), "g"])
      await until(() => a.got.length > 0 && f.got.length > 0, "both outcomes")
      assert.deepEqual(a.got, [{ id: "a", state: "cancelled", error: "cancelled" }])
      assert.equal(f.got[0]!.state, "cancelled")
      assert.equal(n(sql(`SELECT COUNT(*) AS n FROM "q" WHERE status = 'cancelled'`)[0]!.n), 4)
      assert.equal(await q.dequeue(), null)
      assert.equal(marks(sql), 0)
      // cancelled counts as failed in the tally? no: drops are "other"
      assert.deepEqual(sql(`SELECT key, value FROM "q__sqliteq_meta" WHERE key IN ('failed', 'other') ORDER BY key`), [{ key: "failed", value: 0 }, { key: "other", value: 4 }])
    }, { removeOnComplete: false })
  })

  test("a marked item alone: the pop returns nothing, drops it, leaves no mark", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.enqueue(job("x"), "")
      await q.cancelJob("x")
      assert.equal(await q.dequeue(), null)
      assert.equal(await q.len(), 0)
      assert.equal(marks(sql), 0)
      assert.equal((await outcomeOf(q, "x")).state, "cancelled")
    })
  })

  test("a mark on another id sends the pop down the gated path, which still hands out the rest", async () => {
    await withQueue(async ({ q }) => {
      await q.cancelJob("elsewhere")
      await q.enqueue(job("a"), "")
      await q.enqueue(job("b"), "")
      const batch = await q.dequeueBatchWithAckIds(5)
      assert.deepEqual(batch.items.map((i) => i.payload), [job("a"), job("b")])
      assert.equal(batch.remaining, 0)
    })
  })

  test("the gated claim of a priority queue keeps priority order", async () => {
    await withQueue(async ({ pq }) => {
      await pq.enqueueWithPriority(job("lo"), 5, "")
      await pq.enqueueWithPriority(job("dead"), 1, "")
      await pq.enqueueWithPriority(job("hi"), 2, "")
      await pq.cancelJob("dead")
      const batch = await pq.dequeueBatchWithAckIds(5)
      assert.deepEqual(batch.items.map((i) => i.payload), [job("hi"), job("lo")])
    }, { prio: true })
  })

  test("an expired mark drops nothing", async () => {
    await withQueue(async ({ q }) => {
      await q.cancelJob("old")
      q.file.db.exec(`UPDATE "q__sqliteq_cancelled" SET expires_at = 1`)
      await q.enqueue(job("old"), "")
      assert.equal((await q.dequeue())!.payload, job("old"))
    })
  })

  test("a mark made by another owner holds in this one's pop", async () => {
    await withQueue(async ({ q, other }) => {
      const b = other()
      await q.enqueue(job("x"), "")
      await q.enqueue(job("y"), "")
      await b.cancelJob("x")
      assert.equal((await q.dequeue())!.payload, job("y"))
    })
  })

  test("a drop stops at the cap: the batch reports 1 left, and a single pop goes on", { timeout: 60_000 }, async () => {
    await withQueue(async ({ q, sql }) => {
      const cap = 1000
      for (let i = 0; i < cap; i++) {
        await q.enqueue(job(`m${i}`), "")
        await q.cancelJob(`m${i}`)
      }
      await q.enqueue("plain", "")
      assert.deepEqual(await q.dequeueBatchWithAckIds(1), { items: [], remaining: 1 })
      assert.equal((await q.dequeue()) === null, false, "the next pop reaches the plain item")
      assert.equal(n(sql(`SELECT COUNT(*) AS n FROM "q__sqliteq_jobs"`)[0]!.n), cap)

      for (let i = 0; i < cap + 1; i++) {
        await q.enqueue(job(`s${i}`), "")
        await q.cancelJob(`s${i}`)
      }
      await q.enqueue("plain2", "")
      assert.equal((await q.dequeue())!.payload, "plain2") // pops again past the cap
    })
  })

  test("a Go workflow item with a mark is not dropped", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.enqueue(JSON.stringify({ id: "wf:w:t", wf: "w", task: "t", data: null }), "")
      q.file.db.prepare(`INSERT INTO "q__sqliteq_cancelled" (job_id, expires_at) VALUES ('wf:w:t', ?)`).run(Date.now() + 60_000)
      assert.ok(await q.dequeue())
      assert.equal(marks(sql), 1) // the workflow decides its end; the mark stays
    })
  })
})

describe("re-add and purge", () => {
  test("a stored id drops its mark; a repeat id changes nothing; an unknown id is marked", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.cancelJob("r")
      assert.equal(await q.enqueue(job("r"), "r"), true)
      assert.equal(marks(sql), 0, "the re-add dropped the mark")
      assert.equal((await q.dequeue())!.payload, job("r"))

      await q.enqueue(job("s"), "s")
      await q.cancelJob("s")
      assert.equal(await q.enqueue(job("s"), "s"), false) // repeat: the row is still there
      assert.equal(marks(sql), 1)
      assert.equal(await q.dequeue(), null) // dropped
      assert.equal((await outcomeOf(q, "s")).state, "cancelled")
    })
  })
})

describe("onCancel", () => {
  test("reports marks made after it, not before; stop ends it", async () => {
    await withQueue(async ({ q }) => {
      await q.cancelJob("old")
      const ids: string[] = []
      const stop = q.onCancel((id) => ids.push(id))
      await q.cancelJob("new")
      await until(() => ids.length > 0, "the hook")
      assert.deepEqual(ids, ["new"])
      stop()
      await q.cancelJob("after")
      const tail: string[] = []
      q.onCancel((id) => tail.push(id))
      await q.cancelJob("tail")
      await until(() => tail.length > 0, "the later hook")
      assert.deepEqual(ids, ["new"])
    })
  })

  test("a repeat cancel reaches the hook again; an expired or cleared mark is not reported", async () => {
    await withQueue(async ({ q }) => {
      const ids: string[] = []
      q.onCancel((id) => ids.push(id))
      await q.cancelJob("x")
      await until(() => ids.length === 1, "the first")
      await q.cancelJob("x") // REPLACE: a new seq
      await until(() => ids.length === 2, "the repeat")
      // a mark an ended job's record clears before the poll reads it
      await q.cancelJob("gone")
      q.file.db.exec(`DELETE FROM "q__sqliteq_cancelled" WHERE job_id = 'gone'`)
      await q.cancelJob("last")
      await until(() => ids.includes("last"), "the last")
      assert.deepEqual(ids, ["x", "x", "last"])
    })
  })

  test("a hook that stops another, or throws, does not break the rest", async () => {
    await withQueue(async ({ q }) => {
      const ids: string[] = []
      let stopB = () => {}
      q.onCancel(() => stopB())
      stopB = q.onCancel((id) => ids.push("b:" + id))
      const log = console.error
      console.error = () => {}
      try {
        q.onCancel(() => {
          throw new Error("bad hook")
        })
        q.onCancel((id) => ids.push("c:" + id))
        await q.cancelJob("x")
        await until(() => ids.includes("c:x"), "hook c")
      } finally {
        console.error = log
      }
      assert.deepEqual(ids, ["c:x"])
    })
  })

  test("a closed queue reports nothing", async () => {
    await withQueue(async ({ q }) => {
      const ids: string[] = []
      q.close()
      q.onCancel((id) => ids.push(id))
      assert.equal(q.polling, false)
      assert.deepEqual(ids, [])
    })
  })
})

describe("across processes", () => {
  test("a cancel by one owner reaches the other's onCancel; the finish clears the mark", async () => {
    await withQueue(async ({ q, other, sql }) => {
      const b = other()
      const ids: string[] = []
      q.onCancel((id) => ids.push(id))
      await b.enqueue(job("run"), "")
      const ack = await claim(b)
      const done = outcomeOf(b, "run")
      await b.cancelJob("run")
      await until(() => ids.length > 0, "the other owner's hook")
      assert.deepEqual(ids, ["run"])
      assert.equal(await b.acknowledgeCancelled(ack, "stopped"), true)
      assert.deepEqual(await done, { id: "run", state: "cancelled", error: "stopped" })
      assert.equal(marks(sql), 0)
      await assert.rejects(q.cancelJob("run"), JobEndedError)
      await barrier(q)
    })
  })
})
