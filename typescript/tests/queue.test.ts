import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { spawn } from "node:child_process"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { pathToFileURL } from "node:url"
import { DatabaseSync } from "node:sqlite"
import { open, type PriorityQueue, type Queue, type Queues } from "../src/index.ts"
import { jobIDOf } from "../src/outcome.ts"

interface Ctx {
  dir: string
  file: string
  qs: Queues
  q: Queue
  pq: PriorityQueue // the queue, when made with prio
  /** Rows of a raw query on the file, from a second connection. */
  sql(query: string, ...args: (string | number)[]): Record<string, any>[]
  exec(query: string): void
}

// A temp folder with one queue "q" (file q.db); removed afterwards.
async function scenario(
  fn: (c: Ctx) => Promise<void>,
  o: { prio?: boolean; removeOnComplete?: boolean; single?: boolean } = {},
): Promise<void> {
  const dir = mkdtempSync(join(tmpdir(), "sqliteq-ts-"))
  const file = o.single ? join(dir, "all.db") : join(dir, "q.db")
  const qs = open(o.single ? file : dir, { singleFile: o.single })
  const qopts = { removeOnComplete: o.removeOnComplete }
  const q = o.prio ? qs.newPriorityQueue("q", qopts) : qs.newQueue("q", qopts)
  const raw = <T>(f: (db: DatabaseSync) => T): T => {
    const db = new DatabaseSync(file)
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
      file,
      qs,
      q,
      pq: q as PriorityQueue,
      sql: (query, ...args) => raw((db) => db.prepare(query).all(...args) as Record<string, any>[]),
      exec: (query) => raw((db) => db.exec(query)),
    })
  } finally {
    qs.close()
    rmSync(dir, { recursive: true, force: true })
  }
}

const env = (id: string, data: unknown = 1) => JSON.stringify({ id, status: "Created", data, enqueued_at: "2026-01-01T00:00:00Z" })
const n = (v: unknown) => Number(v)

async function drainAll(q: Queue): Promise<string[]> {
  const out: string[] = []
  for (let it = await q.dequeue(); it; it = await q.dequeue()) out.push(it.payload)
  return out
}

describe("order", () => {
  test("FIFO order, canonical decimal ack ids, empty gives null", async () => {
    await scenario(async ({ q }) => {
      assert.equal(await q.dequeue(), null)
      for (const p of ["a", "b", "c"]) assert.equal(await q.enqueue(p, ""), true)
      const got = [await q.dequeue(), await q.dequeue(), await q.dequeue()]
      assert.deepEqual(got.map((i) => i?.payload), ["a", "b", "c"])
      for (const i of got) assert.match(i!.ackId, /^[1-9][0-9]*$/)
      assert.equal(await q.dequeue(), null)
    })
  })

  test("priority: lower first, ties in insert order; enqueue is priority 0", async () => {
    await scenario(async ({ pq }) => {
      await pq.enqueueWithPriority("e", 5, "")
      await pq.enqueueWithPriority("a", 1, "")
      await pq.enqueueWithPriority("b", 1, "")
      await pq.enqueue("z", "")
      await pq.enqueueWithPriority("neg", -3, "")
      assert.deepEqual(await drainAll(pq), ["neg", "z", "a", "b", "e"])
      await assert.rejects(pq.enqueueWithPriority("x", 1.5, ""), RangeError)
    }, { prio: true })
  })

  test("batch claim: queue order, remaining counts what is left", async () => {
    await scenario(async ({ q }) => {
      assert.deepEqual(await q.dequeueBatchWithAckIds(5), { items: [], remaining: 0 })
      await Promise.all(Array.from({ length: 20 }, (_, i) => q.enqueue(`p${i}`, "")))
      const a = await q.dequeueBatchWithAckIds(5)
      assert.deepEqual(a.items.map((i) => i.payload), ["p0", "p1", "p2", "p3", "p4"])
      assert.equal(a.remaining, 15)
      assert.deepEqual(await q.dequeueBatchWithAckIds(0), { items: [], remaining: 0 })
      const b = await q.dequeueBatchWithAckIds(100)
      assert.equal(b.items.length, 15)
      assert.equal(b.items[0]!.payload, "p5")
      assert.equal(b.remaining, 0)
      assert.equal(new Set([...a.items, ...b.items].map((i) => i.ackId)).size, 20)
    })
  })

  test("batch claim of a priority queue is sorted by priority then id; remaining is capped at 256", async () => {
    await scenario(async ({ pq }) => {
      await pq.enqueueWithPriority("c", 2, "")
      await pq.enqueueWithPriority("a", 0, "")
      await pq.enqueueWithPriority("d", 2, "")
      await pq.enqueueWithPriority("b", 1, "")
      const b = await pq.dequeueBatchWithAckIds(4)
      assert.deepEqual(b.items.map((i) => i.payload), ["a", "b", "c", "d"])

      await Promise.all(Array.from({ length: 300 }, (_, i) => pq.enqueue(`m${i}`, "")))
      const c = await pq.dequeueBatchWithAckIds(10)
      assert.equal(c.items.length, 10)
      assert.equal(c.remaining, 256)
    }, { prio: true })
  })

  test("payloads round-trip as written: UTF-8, non-JSON, and TEXT stored by Go", async () => {
    await scenario(async ({ q, exec }) => {
      await q.enqueue("héllo ✓ 日本", "")
      await q.enqueue("{not json", "")
      exec(`INSERT INTO "q" (data, status, ack, created_at, updated_at) VALUES ('from go', 'pending', 0, 'x', 'x')`)
      assert.deepEqual(await drainAll(q), ["héllo ✓ 日本", "{not json", "from go"])
    })
  })
})

describe("dedup", () => {
  test("a repeat id resolves false and stores one row; adds without id never dedupe", async () => {
    await scenario(async ({ q, sql }) => {
      assert.equal(await q.enqueue("one", "k"), true)
      assert.equal(await q.enqueue("two", "k"), false)
      assert.equal(n(sql(`SELECT COUNT(*) AS n FROM "q"`)[0]!.n), 1)
      assert.equal(await q.enqueue("x", ""), true)
      assert.equal(await q.enqueue("x", ""), true)
      assert.deepEqual(sql(`SELECT job_id FROM "q" ORDER BY id`).map((r) => r.job_id), ["k", null, null])
      assert.equal((await q.dequeue())!.payload, "one")
    })
  })

  test("the id stays held while processing, and frees after an ack (default)", async () => {
    await scenario(async ({ q }) => {
      await q.enqueue("one", "k")
      const it = (await q.dequeue())!
      assert.equal(await q.enqueue("again", "k"), false)
      assert.equal(await q.acknowledge(it.ackId), true)
      assert.equal(await q.enqueue("again", "k"), true)
    })
  })

  test("with removeOnComplete false the id stays held after ack and reject", async () => {
    await scenario(async ({ q, sql }) => {
      await q.enqueue("one", "k")
      await q.acknowledge((await q.dequeue())!.ackId)
      assert.equal(await q.enqueue("again", "k"), false)
      await q.enqueue("two", "j")
      await q.reject((await q.dequeue())!.ackId, "bad")
      assert.equal(await q.enqueue("again", "j"), false)
      assert.equal(n(sql(`SELECT COUNT(*) AS n FROM "q"`)[0]!.n), 2)
    }, { removeOnComplete: false })
  })

  test("the readd trigger drops an old outcome record when the id is stored again", async () => {
    await scenario(async ({ q, sql }) => {
      await q.enqueue(env("x"), "x")
      await q.acknowledge((await q.dequeue())!.ackId)
      assert.equal(sql(`SELECT * FROM "q__sqliteq_jobs"`).length, 1)
      assert.equal(await q.enqueue(env("x"), "x"), true)
      assert.equal(sql(`SELECT * FROM "q__sqliteq_jobs"`).length, 0)
    })
  })

  test("priority: a repeat keeps the stored priority; wf: ids are refused", async () => {
    await scenario(async ({ pq, sql }) => {
      assert.equal(await pq.enqueueWithPriority("a", 4, "k"), true)
      assert.equal(await pq.enqueueWithPriority("b", 1, "k"), false)
      assert.equal(n(sql(`SELECT priority AS p FROM "q"`)[0]!.p), 4)
      assert.equal(await pq.enqueue("w", "wf:flow:task"), false)
      assert.equal(sql(`SELECT * FROM "q"`).length, 1)
    }, { prio: true })
  })
})

describe("acknowledge and reject", () => {
  test("the second ack is false; wrong ack ids are false", async () => {
    await scenario(async ({ q }) => {
      await q.enqueue("a", "")
      const it = (await q.dequeue())!
      for (const bad of ["0", "01", "-1", "abc", "", "1.5", " 1", "1e2", "99999999999999999999999"]) {
        assert.equal(await q.acknowledge(bad), false, `ack ${JSON.stringify(bad)}`)
        assert.equal(await q.reject(bad, "r"), false, `reject ${JSON.stringify(bad)}`)
      }
      assert.equal(await q.acknowledge(String(Number(it.ackId) + 1000)), false)
      assert.equal(await q.acknowledge(it.ackId), true)
      assert.equal(await q.acknowledge(it.ackId), false)
      assert.equal(await q.reject(it.ackId, "late"), false)
    })
  })

  test("a pending item is not acked; an ack of another owner is false", async () => {
    await scenario(async ({ q, exec, sql }) => {
      await q.enqueue("a", "")
      await q.enqueue("b", "")
      const [a, b] = [(await q.dequeue())!, (await q.dequeue())!]
      await q.enqueue("pending", "")
      assert.equal(await q.acknowledge("3"), false) // row 3 is pending
      exec(`UPDATE "q" SET owner = 'someoneelse' WHERE id = ${a.ackId}`)
      assert.equal(await q.acknowledge(a.ackId), false)
      assert.equal(await q.reject(a.ackId, "x"), false)
      assert.equal(sql(`SELECT * FROM "q" WHERE id = ${a.ackId}`).length, 1)
      assert.equal(await q.len(), 2) // pending + b; a is not ours any more, so not counted
      assert.equal(await q.acknowledge(b.ackId), true)
    })
  })

  test("kept rows get status and ack = 1; deleted by default", async () => {
    await scenario(async ({ q, sql }) => {
      await q.enqueue("a", "")
      await q.enqueue("b", "")
      await q.enqueue("c", "")
      const [a, b] = [(await q.dequeue())!, (await q.dequeue())!]
      assert.equal(await q.acknowledge(a.ackId), true)
      assert.equal(await q.reject(b.ackId, "boom"), true)
      const rows = sql(`SELECT id, status, ack FROM "q" ORDER BY id`)
      assert.deepEqual(rows.map((r) => [n(r.id), r.status, n(r.ack)]), [
        [n(a.ackId), "completed", 1],
        [n(b.ackId), "failed", 1],
        [3, "pending", 0],
      ])
    }, { removeOnComplete: false })
    await scenario(async ({ q, sql }) => {
      await q.enqueue("a", "")
      await q.acknowledge((await q.dequeue())!.ackId)
      assert.equal(sql(`SELECT * FROM "q"`).length, 0)
    })
  })

  test("outcome records: by column id, by envelope id (any case), none without an id", async () => {
    await scenario(async ({ q, sql }) => {
      await q.enqueue("not an envelope", "col") // job_id column
      await q.enqueue(env("env"), "") // envelope id
      await q.enqueue(JSON.stringify({ ID: "upper" }), "")
      await q.enqueue(env(""), "") // no id
      await q.enqueue("{not json", "") // no id
      await q.enqueue(env("bad"), "")
      const items = await q.dequeueBatchWithAckIds(6)
      const [c, e, u, none1, none2, bad] = items.items
      for (const i of [c, e, u, none1, none2]) assert.equal(await q.acknowledge(i!.ackId), true)
      assert.equal(await q.reject(bad!.ackId, "went wrong"), true)
      const recs = sql(`SELECT job_id, state, error, result, finished_at FROM "q__sqliteq_jobs" ORDER BY seq`)
      assert.deepEqual(recs.map((r) => [r.job_id, r.state, r.error, r.result]), [
        ["col", "completed", null, null],
        ["env", "completed", null, null],
        ["upper", "completed", null, null],
        ["bad", "failed", "went wrong", null],
      ])
      assert.ok(Math.abs(n(recs[0]!.finished_at) - Date.now()) < 10_000)
    })
  })

  test("a finish that was not cached reads the row: through a new handle on the table", async () => {
    await scenario(async ({ q, qs, sql }) => {
      await q.enqueue(env("late"), "")
      await q.enqueue("plain", "")
      const [a, b] = (await q.dequeueBatchWithAckIds(2)).items
      q.close()
      const fresh = qs.newQueue("q") // a closed handle is replaced: same table, same owner, empty id cache
      assert.notEqual(fresh, q)
      assert.equal(await fresh.acknowledge(a!.ackId), true)
      assert.equal(await fresh.acknowledge(b!.ackId), true)
      assert.deepEqual(sql(`SELECT job_id FROM "q__sqliteq_jobs"`).map((r) => r.job_id), ["late"])
    })
  })

  test("reject bumps meta failed; ack does not", async () => {
    await scenario(async ({ q, sql }) => {
      const failed = () => n(sql(`SELECT value FROM "q__sqliteq_meta" WHERE key = 'failed'`)[0]!.value)
      for (const p of ["a", "b", "c"]) await q.enqueue(p, "")
      const [a, b, c] = (await q.dequeueBatchWithAckIds(3)).items
      await q.acknowledge(a!.ackId)
      assert.equal(failed(), 0)
      await q.reject(b!.ackId, "x")
      await q.reject(c!.ackId, "y")
      assert.equal(failed(), 2)
      assert.equal(await q.reject(c!.ackId, "again"), false)
      assert.equal(failed(), 2)
    })
  })
})

describe("jobIDOf (Go's json.Unmarshal into {ID string `json:\"id\"`})", () => {
  const cases: [string, string][] = [
    [`{"id":""}`, ""],
    [`{"id":"a"}`, "a"],
    [`{"ID":"a"}`, "a"],
    [`{"Id":"a"}`, "a"],
    [`{"iD":"a"}`, "a"],
    [`{"\\u0049d":"a"}`, "a"], // escaped key
    [`{"id":"","Id":"q"}`, "q"], // later key folds to id
    [`{"id":"a","ID":"b"}`, "b"], // last string wins
    [`{"ID":"b","id":"a"}`, "a"],
    [`{"id":"a","id":"c"}`, "c"],
    [`{"id":"a","id":null}`, "a"], // null leaves it
    [`{"id":null}`, ""],
    [`{"id":5}`, ""], // non-string
    [`{"id":"a","ID":5}`, ""], // an error anywhere gives ""
    [`{"id":{"id":"z"}}`, ""],
    [`{"x":{"id":"z"},"id":"y"}`, "y"], // nested keys do not count
    [`{"x":["id",{"id":"z"}], "id" : "y" }`, "y"],
    [`{"İd":"x"}`, ""], // no Unicode folding of i
    [`{"id ":"a"}`, ""],
    [`{"id":"é\\n"}`, "é\n"],
    [`{"id":"a"} x`, ""], // trailing data
    [`  {"id":"a"}`, ""], // not an object at byte 0
    [`[1]`, ""],
    [`{not json`, ""],
    [``, ""],
    [`{"id":"a",}`, ""],
  ]
  for (const [input, want] of cases) {
    test(JSON.stringify(input), () => assert.equal(jobIDOf(null, input), want))
  }
  test("the column id wins, even empty", () => {
    assert.equal(jobIDOf("col", `{"id":"env"}`), "col")
    assert.equal(jobIDOf("", `{"id":"env"}`), "")
  })
})

describe("the VarMQ adapter contract", () => {
  test("stores one item, pops it with an ack id, acknowledges it", async () => {
    await scenario(async ({ q }) => {
      assert.equal(await q.enqueue(env("a"), "a"), true)
      assert.equal(await q.len(), 1)
      const item = (await q.dequeue())!
      assert.ok(item)
      assert.equal(await q.acknowledge(item.ackId), true)
      assert.equal(await q.len(), 0)
      assert.equal(await q.acknowledge(item.ackId), false)
    })
  })

  test("reject settles the item and never requeues it", async () => {
    await scenario(async ({ q }) => {
      await q.enqueue(env("a"), "a")
      const item = (await q.dequeue())!
      assert.equal(await q.reject(item.ackId, "bad data"), true)
      assert.equal(await q.len(), 0)
      assert.equal(await q.dequeue(), null)
      assert.equal(await q.reject(item.ackId, "again"), false)
    })
  })

  test("a handed-out item counts in len until it settles, and is not handed out twice", async () => {
    for (const settle of ["acknowledge", "reject"] as const) {
      await scenario(async ({ q }) => {
        await q.enqueue(env("a"), "a")
        const item = (await q.dequeue())!
        assert.equal(await q.len(), 1)
        assert.equal(await q.dequeue(), null)
        assert.equal(await (settle === "reject" ? q.reject(item.ackId, "x") : q.acknowledge(item.ackId)), true)
        assert.equal(await q.len(), 0)
      })
    }
  })

  test("a malformed payload stays unsettled without blocking later pops", async () => {
    await scenario(async ({ q }) => {
      await q.enqueue("{not json", "bad")
      await q.enqueue(env("good", 2), "good")
      const bad = (await q.dequeue())!
      assert.equal(bad.payload, "{not json")
      const good = (await q.dequeue())!
      assert.equal(JSON.parse(good.payload).data, 2)
      assert.equal(await q.acknowledge(good.ackId), true)
      assert.equal(await q.len(), 1) // the malformed item is still handed out and unsettled
    })
  })
})

describe("len, purge, close", () => {
  test("len = pending + handed out and unsettled", async () => {
    await scenario(async ({ q }) => {
      assert.equal(await q.len(), 0)
      for (const p of ["a", "b", "c"]) await q.enqueue(p, "")
      assert.equal(await q.len(), 3)
      const a = (await q.dequeue())!
      assert.equal(await q.len(), 3)
      await q.acknowledge(a.ackId)
      assert.equal(await q.len(), 2)
      await q.dequeueBatchWithAckIds(2)
      assert.equal(await q.len(), 2)
    })
  })

  test("purge empties rows, records and marks, resets the totals, frees ids; a pause stays", async () => {
    await scenario(async ({ q, sql, exec }) => {
      await q.enqueue(env("x"), "x")
      await q.enqueue(env("y"), "y")
      await q.enqueue(env("z"), "z")
      const [a, b] = (await q.dequeueBatchWithAckIds(2)).items
      await q.acknowledge(a!.ackId)
      await q.reject(b!.ackId, "r")
      exec(`INSERT INTO "q__sqliteq_cancelled" (job_id, expires_at) VALUES ('m', 99999999999999)`)
      exec(`INSERT INTO "q__sqliteq_meta" (key, value) VALUES ('paused_at', 5)`)
      assert.equal(await q.len(), 1)

      await q.purge()
      for (const t of ["q", "q__sqliteq_jobs", "q__sqliteq_cancelled"]) assert.equal(sql(`SELECT * FROM "${t}"`).length, 0, t)
      const meta = Object.fromEntries(sql(`SELECT key, value FROM "q__sqliteq_meta"`).map((r) => [r.key, n(r.value)]))
      const mark = n(sql(`SELECT seq FROM sqlite_sequence WHERE name = 'q'`)[0]!.seq)
      assert.deepEqual(meta, { base: mark, failed: 0, other: 0, paused_at: 5 })
      assert.equal(await q.len(), 0) // the unsettled count reset too
      assert.equal(await q.acknowledge(a!.ackId), false)
      exec(`DELETE FROM "q__sqliteq_meta" WHERE key = 'paused_at'`)
      assert.equal(await q.enqueue(env("x"), "x"), true)
      assert.equal(await q.len(), 1)
    })
  })

  test("close: enqueue false, dequeue null, batch empty; acks of running jobs still work", async () => {
    await scenario(async ({ q }) => {
      await q.enqueue("a", "")
      await q.enqueue("b", "")
      const a = (await q.dequeue())!
      q.close()
      assert.equal(q.closed, true)
      assert.equal(await q.enqueue("c", ""), false)
      assert.equal(await q.enqueue("c", "id"), false)
      assert.equal(await q.dequeue(), null)
      assert.deepEqual(await q.dequeueBatchWithAckIds(5), { items: [], remaining: 0 })
      assert.equal(await q.len(), 2) // b pends; a is handed out and still unsettled
      assert.equal(await q.acknowledge(a.ackId), true)
      assert.equal(await q.len(), 1)
    })
  })

  test("after Queues.close(): false, null, empty, 0, never a throw", async () => {
    await scenario(async ({ q, qs }) => {
      await q.enqueue("a", "")
      const a = (await q.dequeue())!
      await q.enqueue("b", "")
      qs.close()
      assert.equal(await q.enqueue("c", ""), false)
      assert.equal(await q.enqueue("c", "id"), false)
      assert.equal(await q.dequeue(), null)
      assert.deepEqual(await q.dequeueBatchWithAckIds(5), { items: [], remaining: 0 })
      assert.equal(await q.len(), 0)
      assert.equal(await q.acknowledge(a.ackId), false)
      assert.equal(await q.reject(a.ackId, "r"), false)
      await q.purge()
    })
  })

  test("writes queued in the turn Queues.close() runs land", async () => {
    await scenario(async ({ dir, q, qs }) => {
      const p = q.enqueue("late", "")
      qs.close()
      assert.equal(await p, true)
      const again = open(dir)
      assert.equal(await again.newQueue("q").len(), 1)
      again.close()
    })
  })
})

describe("write batching", () => {
  test("concurrent enqueues share commits", async () => {
    await scenario(async ({ q, sql }) => {
      const before = q.rounds
      const oks = await Promise.all(Array.from({ length: 200 }, (_, i) => q.enqueue(`p${i}`, i % 2 ? `id${i}` : "")))
      assert.ok(oks.every(Boolean))
      const rounds = q.rounds - before
      assert.ok(rounds >= 1 && rounds < 20, `rounds ${rounds}`)
      assert.equal(n(sql(`SELECT COUNT(*) AS n FROM "q"`)[0]!.n), 200)
      assert.equal(await q.enqueue("one more", ""), true) // a lone op is a round of its own
      assert.equal(q.rounds - before, rounds + 1)
    })
  })

  test("acks share commits too, and results stay per op", async () => {
    await scenario(async ({ q }) => {
      for (let i = 0; i < 60; i++) await q.enqueue(env(`j${i}`), "")
      const { items } = await q.dequeueBatchWithAckIds(60)
      const before = q.rounds
      const oks = await Promise.all([...items.map((i) => q.acknowledge(i.ackId)), q.acknowledge("999999")])
      assert.deepEqual(oks, [...items.map(() => true), false])
      assert.ok(q.rounds - before < 5)
      assert.equal(await q.len(), 0)
    })
  })

  test("queues of one file share a round", async () => {
    await scenario(async ({ qs, q }) => {
      const other = qs.newQueue("other")
      const before = q.rounds
      const oks = await Promise.all([q.enqueue("a", ""), other.enqueue("b", ""), q.enqueue("c", "k"), other.enqueue("d", "k")])
      assert.deepEqual(oks, [true, true, true, true])
      assert.equal(q.rounds - before, 1)
    }, { single: true })
  })

  test("an op that fails inside a shared round fails alone", async () => {
    await scenario(async ({ q, sql, exec }) => {
      exec(`CREATE TRIGGER boom BEFORE INSERT ON "q" WHEN NEW.data = CAST('boom' AS BLOB) BEGIN SELECT RAISE(ABORT, 'boom'); END`)
      const res = await Promise.allSettled(["a", "b", "boom", "c", "d"].map((p) => q.enqueue(p, "")))
      assert.deepEqual(res.map((r) => r.status), ["fulfilled", "fulfilled", "rejected", "fulfilled", "fulfilled"])
      assert.match(String((res[2] as PromiseRejectedResult).reason), /boom/)
      assert.deepEqual(sql(`SELECT CAST(data AS TEXT) AS d FROM "q" ORDER BY id`).map((r) => r.d), ["a", "b", "c", "d"])
      // alone, the same op rejects as well
      await assert.rejects(q.enqueue("boom", ""), /boom/)
      assert.equal(await q.enqueue("e", ""), true)
    })
  })
})

describe("file format", () => {
  test("rows look as Go writes them", async () => {
    await scenario(async ({ q, sql }) => {
      await q.enqueue("héllo", "")
      await q.enqueue("two", "id2")
      const rows = sql(`SELECT id, typeof(data) AS t, length(data) AS bytes, status, ack, created_at, updated_at, job_id, owner FROM "q" ORDER BY id`)
      const [a, b] = rows
      assert.equal(a!.t, "blob")
      assert.equal(n(a!.bytes), 6) // bytes, not characters
      assert.equal(a!.status, "pending")
      assert.equal(n(a!.ack), 0)
      for (const col of ["created_at", "updated_at"]) assert.match(String(a![col]), /^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}\+00:00$/)
      assert.equal(a!.job_id, null)
      assert.equal(a!.owner, null)
      assert.equal(b!.job_id, "id2")
      assert.ok(Math.abs(Date.parse(String(a!.created_at).replace(" ", "T")) - Date.now()) < 10_000)

      await q.dequeue()
      const [c] = sql(`SELECT status, owner, updated_at FROM "q" WHERE id = ${a!.id}`)
      assert.equal(c!.status, "processing")
      assert.match(String(c!.owner), /^[0-9a-f]{16}$/)
      assert.match(String(c!.updated_at), /^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}\+00:00$/)
    })
  })

  test("a priority row carries its priority; the owner is one per process", async () => {
    await scenario(async ({ pq, sql }) => {
      await pq.enqueueWithPriority("a", 7, "")
      await pq.enqueueWithPriority("b", 2, "")
      await pq.dequeueBatchWithAckIds(2)
      const rows = sql(`SELECT priority, owner FROM "q" ORDER BY id`)
      assert.deepEqual(rows.map((r) => n(r.priority)), [7, 2])
      assert.equal(rows[0]!.owner, rows[1]!.owner)
    }, { prio: true })
  })
})

// Runs a script in a child of the current runtime. The script reads $DB (and $MOD).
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
    end: (s: string) => p.stdin.end(s), // the child exits once its stdin closes and its work ends
    exited,
    async line(): Promise<string> {
      while (lines.length === 0) await new Promise<void>((r) => waiting.push(r))
      return lines.shift()!
    },
  }
}

describe("another process", () => {
  test("a write waits out another process's lock without freezing the event loop", async () => {
    await scenario(async ({ q, file }) => {
      const holder = child(
        `const { DatabaseSync } = require("node:sqlite")
         const db = new DatabaseSync(process.env.DB)
         db.exec("PRAGMA busy_timeout=5000; BEGIN IMMEDIATE")
         console.log("locked")
         setTimeout(() => { db.exec("COMMIT"); db.close() }, 300)`,
        { DB: file },
      )
      assert.equal(await holder.line(), "locked")
      let last = Date.now()
      let worst = 0
      let ticks = 0
      const timer = setInterval(() => {
        const now = Date.now()
        worst = Math.max(worst, now - last)
        last = now
        ticks++
      }, 10)
      const start = Date.now()
      const ok = await q.enqueue("waited", "")
      const took = Date.now() - start
      worst = Math.max(worst, Date.now() - last) // a frozen loop shows here: no tick ran
      clearInterval(timer)
      assert.equal(ok, true)
      assert.ok(took >= 200, `took ${took} ms: did the lock hold?`)
      assert.ok(ticks >= 10, `only ${ticks} timer ticks while waiting ${took} ms`)
      assert.ok(worst < 150, `event loop stalled ${worst} ms`)
      await holder.exited
      assert.equal((await q.dequeue())!.payload, "waited")
    })
  })

  test("two processes claim one queue: every row once", async () => {
    await scenario(async ({ dir, q }) => {
      await Promise.all(Array.from({ length: 200 }, (_, i) => q.enqueue(`p${i}`, "")))
      const mod = pathToFileURL(join(import.meta.dirname, "..", "src", "index.js")).href
      const other = child(
        `(async () => {
           const { open } = await import(process.env.MOD)
           const qs = open(process.env.DB)
           const q = qs.newQueue("q")
           console.log("ready")
           process.stdin.once("data", async () => {
             console.log("claiming")
             const ids = []
             for (let b = await q.dequeueBatchWithAckIds(3); b.items.length; b = await q.dequeueBatchWithAckIds(3)) {
               ids.push(...b.items.map((i) => i.ackId))
               await new Promise((r) => setTimeout(r, 1))
             }
             // exit with no close: a clean close hands the rows back and the parent claims them again
             process.stdout.write(JSON.stringify(ids) + "\\n", () => process.exit(0))
           })
         })()`,
        { DB: dir, MOD: mod },
      )
      assert.equal(await other.line(), "ready")
      other.end("go\n")
      assert.equal(await other.line(), "claiming")
      const mine: string[] = []
      for (let b = await q.dequeueBatchWithAckIds(3); b.items.length; b = await q.dequeueBatchWithAckIds(3)) {
        mine.push(...b.items.map((i) => i.ackId))
        await new Promise((r) => setTimeout(r, 1)) // let the other process in: a tight loop would keep the lock
      }
      const theirs = JSON.parse(await other.line()) as string[]
      await other.exited
      assert.ok(mine.length > 0 && theirs.length > 0, `claimed ${mine.length} here, ${theirs.length} there`)
      assert.equal(mine.length + theirs.length, 200)
      assert.equal(new Set([...mine, ...theirs]).size, 200)
      assert.ok(mine.every((id) => !theirs.includes(id)))
    })
  })
})
