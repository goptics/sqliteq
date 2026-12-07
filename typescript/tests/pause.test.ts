import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { job, until, withQueue } from "./helpers.ts"

// Ports of the Go sqliteq pause tests (queue_test.go, pause.go).

const row = (sql: Function) => sql(`SELECT key, value FROM "q__sqliteq_meta" WHERE key = 'paused_at'`)

// A pop the pause row refuses, as the contract needs: nothing out, paused() true after.
async function refused(q: any): Promise<void> {
  assert.equal(await q.dequeue(), null)
  assert.deepEqual(await q.dequeueBatchWithAckIds(5), { items: [], remaining: 0 })
  assert.equal(q.paused(), true)
}

describe("pause", () => {
  for (const marked of [false, true]) {
    test(`pause, resume, hooks, adds while paused (live mark: ${marked})`, async () => {
      await withQueue(async ({ q, sql }) => {
        if (marked) await q.cancelJob("other") // gated pops
        const calls: boolean[] = []
        const stop = q.onPauseChange((p) => calls.push(p))
        for (const id of ["a", "b", "c"]) await q.enqueue(job(id), "")

        assert.equal(q.paused(), false)
        await q.pause()
        assert.equal(q.paused(), true)
        const first = row(sql)
        assert.equal(first.length, 1)
        await new Promise((r) => setTimeout(r, 3)) // a later Date.now()
        await q.pause()
        assert.deepEqual(row(sql), first, "a second pause keeps the first time")
        await refused(q)
        assert.equal(await q.enqueue("added while paused", ""), true)
        assert.equal(await q.len(), 4)

        await q.resume()
        await q.resume()
        assert.equal(q.paused(), false)
        assert.equal(row(sql).length, 0)
        assert.ok(await q.dequeue(), "pops go on after the resume")
        assert.deepEqual(calls, [true, false])
        stop()
      })
    })
  }

  test("the pause row is as Go stores it: paused_at, integer ms", async () => {
    await withQueue(async ({ q, sql }) => {
      const before = Date.now()
      await q.pause()
      const [r] = row(sql)
      assert.equal(typeof r!.value, "number")
      assert.ok(Number(r!.value) >= before && Number(r!.value) <= Date.now())
    })
  })

  test("a pause row written by hand (as Go) stops the pop; the refusal sets paused() and calls the hook", async () => {
    await withQueue(async ({ q, exec }) => {
      const calls: boolean[] = []
      q.onPauseChange((p) => calls.push(p))
      await q.enqueue(job("a"), "")
      exec(`INSERT INTO "q__sqliteq_meta" (key, value) VALUES ('paused_at', 1)`)
      assert.equal(q.paused(), false) // the cache waits for a pop or the poll
      await refused(q)
      assert.deepEqual(calls, [true])
      assert.equal(await q.len(), 1)
    })
  })

  test("a refusal with a live mark takes the gated path and still refuses", async () => {
    await withQueue(async ({ q }) => {
      await q.enqueue(job("a"), "")
      await q.cancelJob("zzz")
      await q.pause()
      await refused(q)
      assert.equal(await q.len(), 1)
    })
  })

  test("a pause survives a reopen and purge; a closed queue refuses pause and resume", async () => {
    await withQueue(async ({ q, qs, dir, sql }) => {
      await q.enqueue("x", "")
      await q.pause()
      const at = row(sql)
      await q.purge()
      assert.deepEqual(row(sql), at)
      assert.deepEqual(sql(`SELECT key, value FROM "q__sqliteq_meta" WHERE key <> 'paused_at' AND key <> 'base' ORDER BY key`), [{ key: "failed", value: 0 }, { key: "other", value: 0 }])
      await q.enqueue("y", "")
      qs.close()

      const { open } = await import("../src/index.ts")
      const qs2 = open(dir)
      try {
        const q2 = qs2.newQueue("q")
        await refused(q2)
        await q2.resume()
        assert.equal((await q2.dequeue())!.payload, "y")
        q2.close()
        await assert.rejects(q2.pause(), /closed/)
        await assert.rejects(q2.resume(), /closed/)
      } finally {
        qs2.close()
      }
    })
  })

  test("a priority queue pauses too", async () => {
    await withQueue(async ({ pq }) => {
      await pq.enqueueWithPriority("a", 1, "")
      await pq.pause()
      await refused(pq)
      await pq.resume()
      assert.equal((await pq.dequeue())!.payload, "a")
    }, { prio: true })
  })

  test("a stopped hook is not called; a throwing hook does not block the next", async () => {
    await withQueue(async ({ q }) => {
      const calls: boolean[] = []
      q.onPauseChange((p) => calls.push(p))
      q.onPauseChange(() => assert.fail("a stopped hook was called"))()
      const log = console.error
      console.error = () => {}
      try {
        q.onPauseChange(() => {
          throw new Error("bad hook")
        })
        await q.pause()
        await q.resume()
      } finally {
        console.error = log
      }
      assert.deepEqual(calls, [true, false])
    })
  })

  test("wake calls the hooks with false on a running queue, and nothing on a paused one", async () => {
    await withQueue(async ({ q }) => {
      const calls: boolean[] = []
      q.onPauseChange((p) => calls.push(p))
      q.wake()
      assert.deepEqual(calls, [false])
      await q.pause()
      q.wake()
      assert.deepEqual(calls, [false, true])
    })
  })
})

describe("pause across processes", () => {
  test("another owner's pause stops this one's pops at once; its resume reaches paused() and the hooks by the poll", async () => {
    await withQueue(async ({ q, other }) => {
      const b = other()
      const calls: boolean[] = []
      q.onPauseChange((p) => calls.push(p))
      for (const id of ["a", "b"]) await q.enqueue(job(id), "")

      await b.pause()
      assert.equal(q.paused(), false, "the cache waits for a pop or the poll")
      await refused(q)
      assert.equal(q.polling, true, "a paused cache starts the poll")

      await b.resume()
      await until(() => !q.paused(), "the poll to see the resume")
      await until(() => calls.length === 2, "the resume hook")
      assert.deepEqual(calls, [true, false])
      assert.ok(await q.dequeue(), "pops go on")
      await until(() => !q.polling, "the poll to stop")
    })
  })

  test("a pause by this owner is seen at once by its own paused(); the other owner learns by its first refused pop", async () => {
    await withQueue(async ({ q, other }) => {
      const b = other()
      await q.enqueue(job("a"), "")
      await q.pause()
      assert.equal(b.paused(), false)
      assert.equal(await b.dequeue(), null)
      assert.equal(b.paused(), true)
    })
  })

  test("a pop racing the owner's own resume cannot leave a stale paused()", async () => {
    await withQueue(async ({ q, other }) => {
      const b = other()
      await q.enqueue(job("a"), "")
      await b.pause()
      const pop = q.dequeue() // reads the row: paused
      const res = b.resume()
      await Promise.all([pop, res])
      // whichever came last, paused() follows the row
      await until(() => !q.paused(), "paused() to follow the resume")
    })
  })
})
