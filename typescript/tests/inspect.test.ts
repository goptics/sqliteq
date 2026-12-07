import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { open, type JobRecord, type Queue } from "../src/index.ts"
import { claim, job, outcomeOf, withQueue } from "./helpers.ts"

// Ports of the Go sqliteq inspection tests (queue_test.go, totals_test.go,
// priority_queue_test.go). A second owner (other()) stands for another process.

const zero = { counts: { pending: 0, processing: 0, completed: 0, failed: 0 }, totals: { submitted: 0, completed: 0, failed: 0 }, paused: false }
const ids = (js: JobRecord[]) => js.map((j) => j.id)
const T = (sec: number) => `2024-06-01 00:00:${String(sec).padStart(2, "0")}.000+00:00`
const tMs = (sec: number) => Date.UTC(2024, 5, 1, 0, 0, sec)
// A kept row's end time, set by hand: two finishes in one ms would tie otherwise
const endedAt = (sql: Function, ack: string, sec: number) => sql(`UPDATE "q" SET updated_at = ? WHERE id = ?`, T(sec), Number(ack))

describe("queueStats", () => {
  for (const keep of [false, true]) {
    test(`counts and totals, any process (keep ended rows: ${keep})`, async () => {
      await withQueue(async ({ q, other }) => {
        for (const id of ["a", "b", "c", "d", "e"]) await q.enqueue(job(id), "")
        await q.enqueue(job("f"), "f")
        await q.enqueue(job("f"), "f") // repeat: not submitted
        await q.cancelJob("d")
        const a = await claim(q)
        const b = await claim(q)
        const c = await claim(q)
        await claim(q) // drops d (cancelled, in no total), hands out e
        await q.acknowledge(a)
        await q.reject(b, "boom")
        await q.acknowledgeCancelled(c, "stop")

        const k = keep ? 1 : 0
        const want = {
          counts: { pending: 1, processing: 1, completed: k, failed: 3 * k },
          totals: { submitted: 6, completed: 1, failed: 2 },
          paused: false,
        }
        assert.deepEqual(await q.queueStats(), want)
        assert.deepEqual(await other().queueStats(), want)

        await q.purge()
        assert.deepEqual(await q.queueStats(), zero)
      }, { removeOnComplete: !keep })
    })
  }

  test("totals: a repeat id is no add; every object on the file reads the same; purge restarts them", async () => {
    await withQueue(async ({ q, other }) => {
      const o = other()
      for (const id of ["a", "b", "c", "d", "e"]) await q.enqueue(job(id), id)
      await o.enqueue(job("a"), "a")
      await q.enqueue(job("b"), "b")
      await q.cancelJob("b")
      await claim(q) // a: no finish
      const c = await claim(o) // drops b, claims c
      const d = await claim(q)
      const e = await claim(o)
      assert.ok(await q.acknowledge(d) && await o.reject(e, "x") && await o.acknowledge(c))
      const want = { submitted: 5, completed: 2, failed: 1 }
      assert.deepEqual((await q.queueStats()).totals, want)
      assert.deepEqual((await o.queueStats()).totals, want)

      await q.purge()
      await q.enqueue(job("f"), "f")
      await q.enqueue(job("f"), "f")
      await q.acknowledge(await claim(q))
      assert.deepEqual((await o.queueStats()).totals, { submitted: 1, completed: 1, failed: 0 })
    })
  })

  test("totals and counts survive closing and reopening the store", async () => {
    await withQueue(async ({ q, qs, dir }) => {
      for (const id of ["a", "b", "c"]) await q.enqueue(job(id), "")
      await q.acknowledge(await claim(q))
      await q.reject(await claim(q), "x")
      const before = await q.queueStats()
      qs.close()
      const qs2 = open(dir)
      try {
        assert.deepEqual(await qs2.newQueue("q", { removeOnComplete: false }).queueStats(), before)
      } finally {
        qs2.close()
      }
      assert.deepEqual(before.totals, { submitted: 3, completed: 1, failed: 1 })
    }, { removeOnComplete: false })
  })

  test("a finish that ends no row counts nothing", async () => {
    for (const keep of [false, true]) {
      await withQueue(async ({ q }) => {
        await q.enqueue(job("a"), "")
        const ack = await claim(q)
        assert.equal(await q.acknowledge(ack), true)
        assert.equal(await q.acknowledge(ack) || await q.reject(ack, "x") || await q.acknowledgeCancelled(ack, "x") || await q.acknowledge("garbage") || await q.reject("999", "x"), false)
        assert.deepEqual((await q.queueStats()).totals, { submitted: 1, completed: 1, failed: 0 })
      }, { removeOnComplete: !keep })
    }
  })

  test("totals are seeded from the rows when the meta table is gone (cancelled as failed)", async () => {
    await withQueue(async ({ q, exec, other }) => {
      for (const id of ["a", "b", "c", "d"]) await q.enqueue(job(id), "")
      const [a, b, c] = [await claim(q), await claim(q), await claim(q)]
      await q.acknowledge(a)
      await q.reject(b, "boom")
      await q.acknowledgeCancelled(c, "stop")
      exec(`DROP TABLE "q__sqliteq_meta"`)
      assert.deepEqual((await other().queueStats()).totals, { submitted: 4, completed: 1, failed: 2 })
    }, { removeOnComplete: false })
  })

  test("a priority queue's repeat id is no add either", async () => {
    await withQueue(async ({ pq }) => {
      await pq.enqueueWithPriority(job("a"), 5, "a")
      await pq.enqueueWithPriority(job("a"), 1, "a")
      await pq.enqueueWithPriority(job("b"), 3, "")
      assert.deepEqual(ids(await pq.jobs("pending", 0, 10)), ["b", "a"])
      await pq.acknowledge(await claim(pq))
      assert.deepEqual((await pq.queueStats()).totals, { submitted: 2, completed: 1, failed: 0 })
    }, { prio: true })
  })

  test("paused and pausedAt are the file's row, seen by another object", async () => {
    await withQueue(async ({ q, other, sql }) => {
      const before = Date.now()
      await q.pause()
      const o = other()
      const s = await o.queueStats()
      assert.equal(s.paused, true)
      assert.equal(s.pausedAt, Number(sql(`SELECT value FROM "q__sqliteq_meta" WHERE key = 'paused_at'`)[0]!.value))
      assert.ok(s.pausedAt! >= before && s.pausedAt! <= Date.now())
      await q.resume()
      const r = await o.queueStats()
      assert.equal(r.paused, false)
      assert.equal("pausedAt" in r, false)
    })
  })

  test("a closed queue, and an aborted signal, reject", async () => {
    await withQueue(async ({ q }) => {
      await assert.rejects(q.queueStats(AbortSignal.abort()))
      await assert.rejects(q.jobs("pending", 0, 1, AbortSignal.abort()))
      q.close()
      await assert.rejects(q.queueStats(), /closed/)
      await assert.rejects(q.jobs("pending", 0, 1), /closed/)
    })
  })
})

describe("jobs", () => {
  test("each state pages in its order; payload is the envelope's data", async () => {
    await withQueue(async ({ q, sql }) => {
      const before = Date.now()
      const env = `{"id":"a","status":"Created","data":{"n":1.000000000000001},"enqueued_at":7}`
      await q.enqueue(env, "")
      await q.enqueue("plain", "")
      await q.enqueue("[1,2]", "")
      for (const id of ["b", "c", "d", "e", "f"]) await q.enqueue(job(id), "")
      assert.deepEqual(ids(await q.jobs("pending", 0, 100)), ["a", "", "", "b", "c", "d", "e", "f"])
      const page = await q.jobs("pending", 0, 3)
      assert.deepEqual(page[0], { id: "a", state: "pending", payload: { n: 1.000000000000001 }, enqueuedAt: 7, attempts: 0 })
      assert.equal(page[1]!.payload, "plain")
      assert.ok(page[1]!.enqueuedAt! >= before, "enqueuedAt from the row")
      assert.deepEqual(page[2]!.payload, [1, 2])
      assert.deepEqual(ids(await q.jobs("pending", 6, 5)), ["e", "f"])

      const acks: string[] = []
      for (let i = 0; i < 7; i++) acks.push(await claim(q)) // a, plain, [1,2], b, c, d, e
      await q.acknowledge(acks[0]!)
      await q.reject(acks[1]!, "no id")
      await q.reject(acks[3]!, "boom")
      await q.acknowledgeCancelled(acks[4]!, "stopped")
      await q.acknowledge(acks[5]!)
      ;[acks[0]!, acks[1]!, acks[3]!, acks[4]!, acks[5]!].forEach((a, i) => endedAt(sql, a, i + 1))

      // A running job without an id shows its ack id
      const proc = await q.jobs("processing", 0, 10)
      assert.deepEqual(ids(proc), [acks[2], "e"])
      for (const j of proc) {
        assert.equal(j.state, "processing")
        assert.equal(j.attempts, 1)
        assert.ok(j.startedAt! >= before && j.finishedAt === undefined)
      }

      assert.deepEqual(ids(await q.jobs("completed", 0, 10)), ["d", "a"])
      const failed = await q.jobs("failed", 0, 10)
      assert.deepEqual(ids(failed), ["c", "b", acks[1]])
      assert.equal(failed[0]!.state, "cancelled")
      assert.deepEqual(failed[0]!.errors, [{ attempt: 1, at: tMs(4), error: "stopped" }])
      assert.equal(failed[1]!.state, "failed")
      assert.equal(failed[1]!.finishedAt, tMs(3))
      assert.equal(failed[1]!.attempts, 1)
      assert.deepEqual(failed[1]!.errors, [{ attempt: 1, at: tMs(3), error: "boom" }])
      assert.equal(failed[2]!.errors, undefined, "no outcome record without an id")
      assert.deepEqual(ids(await q.jobs("failed", 1, 1)), ["b"])
      assert.deepEqual(ids(await q.jobs("cancelled", 0, 10)), ["c"])
    }, { removeOnComplete: false })
  })

  test("completed, failed and cancelled pages sort by finish, not by add", async () => {
    await withQueue(async ({ q, sql }) => {
      for (const id of ["a", "b", "c", "d", "e", "f"]) await q.enqueue(job(id), "")
      const acks: string[] = []
      for (let i = 0; i < 6; i++) acks.push(await claim(q))
      await q.acknowledge(acks[1]!)
      await q.acknowledge(acks[0]!)
      await q.reject(acks[3]!, "x")
      await q.reject(acks[2]!, "x")
      await q.acknowledgeCancelled(acks[5]!, "x")
      await q.acknowledgeCancelled(acks[4]!, "y")
      ;[1, 0, 3, 2, 5, 4].forEach((i, n) => endedAt(sql, acks[i]!, n + 1))
      assert.deepEqual(ids(await q.jobs("completed", 0, 10)), ["a", "b"])
      assert.deepEqual(ids(await q.jobs("failed", 0, 10)), ["e", "f", "c", "d"])
      const cancelled = await q.jobs("cancelled", 0, 10)
      assert.deepEqual(ids(cancelled), ["e", "f"])
      assert.equal(cancelled[0]!.state, "cancelled")
      assert.equal(cancelled[0]!.errors![0]!.error, "y")
    }, { removeOnComplete: false })
  })

  test("a tie in finish time breaks by row id, newest first", async () => {
    await withQueue(async ({ q, sql }) => {
      for (const id of ["a", "b", "c"]) await q.enqueue(job(id), "")
      for (let i = 0; i < 3; i++) await q.acknowledge(await claim(q))
      sql(`UPDATE "q" SET updated_at = ?`, T(1))
      assert.deepEqual(ids(await q.jobs("completed", 0, 10)), ["c", "b", "a"])
    }, { removeOnComplete: false })
  })

  test("a priority queue lists pending by priority, then insert order, and pages", async () => {
    await withQueue(async ({ pq }) => {
      await pq.enqueueWithPriority(job("low"), 5, "")
      await pq.enqueueWithPriority(job("high"), 1, "")
      await pq.enqueueWithPriority(job("mid"), 3, "mid")
      await pq.enqueueWithPriority(job("high2"), 1, "")
      assert.deepEqual(ids(await pq.jobs("pending", 0, 10)), ["high", "high2", "mid", "low"])
      assert.deepEqual(ids(await pq.jobs("pending", 1, 2)), ["high2", "mid"])
      const s = await pq.queueStats()
      assert.equal(s.counts.pending, 4)
      assert.equal(s.totals.submitted, 4)
    }, { prio: true })
  })

  test("with removeOnComplete (default) ended pages are empty, totals still count", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue(job("a"), "")
      await q.acknowledge(await claim(q))
      assert.deepEqual(await q.jobs("completed", 0, 10), [])
      const s = await q.queueStats()
      assert.deepEqual([s.counts.completed, s.totals.completed], [0, 1])
    })
  })

  test("bad paging gives an empty page; an unknown state rejects", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue(job("a"), "")
      for (const [o, l] of [[0, 0], [0, -1], [-1, 5], [0, NaN], [5, 5]] as const) assert.deepEqual(await q.jobs("pending", o, l), [], `${o},${l}`)
      assert.equal((await q.jobs("pending", 0, Infinity)).length, 1)
      await assert.rejects(q.jobs("bogus" as any, 0, 10), /unknown job state/)
      await assert.rejects(q.jobs("waiting", 0, 10), /unknown job state/)
    })
  })

  test("another object on the file lists the same rows", async () => {
    await withQueue(async ({ q, other }) => {
      await q.enqueue(job("a"), "")
      assert.deepEqual(ids(await other().jobs("pending", 0, 10)), ["a"])
    })
  })
})

describe("result", () => {
  test("acknowledgeResult round trip: BLOB in the record, watchOutcome, jobs()", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.enqueue(job("r"), "")
      const ack = await claim(q)
      const done = outcomeOf(q, "r")
      const json = `{"sum":[1,2,3],"ok":true}`
      assert.equal(await q.acknowledgeResult(ack, json), true)
      assert.deepEqual(await done, { id: "r", state: "completed", result: json })
      assert.equal(sql(`SELECT typeof(result) AS t FROM "q__sqliteq_jobs"`)[0]!.t, "blob", "as Go stores it")
      assert.deepEqual(await outcomeOf(q, "r"), { id: "r", state: "completed", result: json }, "late watch reads the kept record")
      const [j] = await q.jobs("completed", 0, 1)
      assert.deepEqual(j!.result, { sum: [1, 2, 3], ok: true })
      assert.equal(j!.resultSize, Buffer.byteLength(json))
    }, { removeOnComplete: false })
  })

  test("a result with multi-byte text keeps its byte size", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue(job("u"), "")
      assert.equal(await q.acknowledgeResult(await claim(q), `"héllo ✓"`), true)
      const [j] = await q.jobs("completed", 0, 1)
      assert.equal(j!.result, "héllo ✓")
      assert.equal(j!.resultSize, Buffer.byteLength(`"héllo ✓"`))
    }, { removeOnComplete: false })
  })

  test("a result that is a JSON null or scalar is kept", async () => {
    await withQueue(async ({ q }) => {
      for (const [id, json] of [["n", "null"], ["z", "0"]] as const) {
        await q.enqueue(job(id), "")
        await q.acknowledgeResult(await claim(q), json)
      }
      const got = Object.fromEntries((await q.jobs("completed", 0, 10)).map((j) => [j.id, [j.result, j.resultSize]]))
      assert.deepEqual(got, { n: [null, 4], z: [0, 1] })
    }, { removeOnComplete: false })
  })

  test("invalid JSON fails and changes nothing", async () => {
    await withQueue(async ({ q, sql }) => {
      await q.enqueue(job("a"), "")
      const ack = await claim(q)
      for (const bad of ["{nope", "", " ", "undefined", 5 as any]) assert.equal(await q.acknowledgeResult(ack, bad), false, String(bad))
      assert.equal(sql(`SELECT COUNT(*) AS n FROM "q" WHERE status = 'processing'`)[0]!.n, 1)
      assert.equal(sql(`SELECT COUNT(*) AS n FROM "q__sqliteq_jobs"`)[0]!.n, 0)
      assert.equal(await q.acknowledge(ack), true)
    })
  })

  test("a stale or unknown ack id fails; a job with no id drops its result without error", async () => {
    await withQueue(async ({ q, sql }) => {
      assert.equal(await q.acknowledgeResult("999", "1"), false)
      assert.equal(await q.acknowledgeResult("garbage", "1"), false)
      await q.enqueue("plain", "")
      const ack = await claim(q)
      assert.equal(await q.acknowledgeResult(ack, "1"), true)
      assert.equal(await q.acknowledgeResult(ack, "1"), false)
      assert.equal(sql(`SELECT COUNT(*) AS n FROM "q__sqliteq_jobs"`)[0]!.n, 0)
      assert.equal((await q.queueStats()).totals.completed, 1)
    })
  })

  test("a record whose result is TEXT (another writer) reads too; one that is not JSON shows none", async () => {
    await withQueue(async ({ q, sql }) => {
      for (const id of ["t", "x"]) {
        await q.enqueue(job(id), "")
        await q.acknowledge(await claim(q))
      }
      sql(`UPDATE "q__sqliteq_jobs" SET result = '{"a":1}' WHERE job_id = 't'`)
      sql(`UPDATE "q__sqliteq_jobs" SET result = 'not json' WHERE job_id = 'x'`)
      const got = Object.fromEntries((await q.jobs("completed", 0, 10)).map((j) => [j.id, j]))
      assert.deepEqual(got.t!.result, { a: 1 })
      assert.equal(got.t!.resultSize, 7)
      assert.equal("result" in got.x!, false)
    }, { removeOnComplete: false })
  })

  test("a failed job has no result and its error is read", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue(job("f"), "")
      await q.reject(await claim(q), "bad")
      const [j] = await q.jobs("failed", 0, 1)
      assert.equal(j!.errors![0]!.error, "bad")
      assert.equal("result" in j!, false)
    }, { removeOnComplete: false })
  })
})

describe("stored forms Go and older builds write", () => {
  const at = (sec: number, ms = 0) => Date.UTC(2024, 0, 2, 3, 4, sec, ms)
  const insert = (sql: Function, id: string, status: string, created: unknown, updated: unknown) =>
    sql(`INSERT INTO "q" (data, status, created_at, updated_at, job_id) VALUES (?, ?, ?, ?, ?)`, job(id), status, created, updated, id)

  test("created_at and updated_at as text (fraction dropped, trimmed, any offset) or integer", async () => {
    await withQueue(async ({ q, sql }) => {
      const cases: [string, unknown, number][] = [
        ["frac3", "2024-01-02 03:04:05.123+00:00", at(5, 123)],
        ["frac1", "2024-01-02 03:04:05.5+00:00", at(5, 500)], // Go drops trailing zeros
        ["nofrac", "2024-01-02 03:04:05+00:00", at(5)],
        ["frac9", "2024-01-02 03:04:05.123456789+00:00", at(5, 123)],
        ["plus6", "2024-01-02 03:04:05.000+06:00", at(5) - 6 * 3600_000],
        ["minus5", "2024-01-02 03:04:05-05:30", at(5) + 5.5 * 3600_000],
        ["t", "2024-01-02T03:04:05Z", at(5)],
        ["nozone", "2024-01-02 03:04:05.250", at(5, 250)],
        ["minute", "2024-01-02 03:04", at(0)],
        ["date", "2024-01-02", Date.UTC(2024, 0, 2)],
        ["intms", 1_700_000_000_123, 1_700_000_000_123],
        ["intsec", 1_700_000_000, 1_700_000_000_000],
      ]
      for (const [id, v] of cases) insert(sql, id, "completed", v, v)
      insert(sql, "null", "completed", null, null)
      insert(sql, "junk", "completed", "yesterday", "noon")
      const got = Object.fromEntries((await q.jobs("completed", 0, 100)).map((j) => [j.id, j]))
      for (const [id, , want] of cases) {
        assert.equal(got[id]!.enqueuedAt, want, `${id} enqueuedAt`)
        assert.equal(got[id]!.finishedAt, want, `${id} finishedAt`)
      }
      for (const id of ["null", "junk"]) {
        assert.equal("enqueuedAt" in got[id]!, false, id)
        assert.equal("finishedAt" in got[id]!, false, id)
      }
    }, { removeOnComplete: false })
  })

  test("a processing row's start comes from updated_at; a pending row has none", async () => {
    await withQueue(async ({ q, sql }) => {
      insert(sql, "p", "processing", "2024-01-02 03:04:05+00:00", "2024-01-02 03:04:09+00:00")
      insert(sql, "w", "pending", "2024-01-02 03:04:05+00:00", "2024-01-02 03:04:09+00:00")
      const [p] = await q.jobs("processing", 0, 1)
      assert.deepEqual([p!.startedAt, p!.finishedAt, p!.enqueuedAt], [at(9), undefined, at(5)])
      const [w] = await q.jobs("pending", 0, 1)
      assert.deepEqual([w!.startedAt, w!.finishedAt, w!.attempts], [undefined, undefined, 0])
    })
  })

  test("what this port writes reads back as the time it was written", async () => {
    await withQueue(async ({ q }: { q: Queue }) => {
      const before = Date.now()
      await q.enqueue("x", "")
      await q.acknowledge(await claim(q))
      const [j] = await q.jobs("completed", 0, 1)
      for (const t of [j!.enqueuedAt!, j!.finishedAt!]) assert.ok(t >= before && t <= Date.now())
    }, { removeOnComplete: false })
  })

  test("payload: envelope keys match in any case, null data is a payload, an item without both is itself", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue(`{"Status":"Created","DATA":{"k":1},"Enqueued_At":9}`, "")
      await q.enqueue(`{"status":"Created","data":null}`, "")
      await q.enqueue(`{"status":"Created"}`, "")
      await q.enqueue(`{"data":1,"enqueued_at":"x"}`, "")
      await q.enqueue(`  {"status":1,"data":2,"enqueued_at":1.5}`, "")
      await q.enqueue("{broken", "")
      const got = await q.jobs("pending", 0, 10)
      assert.deepEqual(got.map((j) => j.payload), [{ k: 1 }, null, { status: "Created" }, { data: 1, enqueued_at: "x" }, 2, "{broken"])
      assert.equal(got[0]!.enqueuedAt, 9)
      assert.ok(got[4]!.enqueuedAt! > 1, "a non-integer enqueued_at falls back to the row")
    })
  })
})
