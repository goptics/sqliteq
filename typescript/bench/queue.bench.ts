// sqliteq bench: plain timing loop, public API only. Same shapes as the Go
// bench_test.go (claim, ack, batch pop of 64 over a 100k backlog), plus enqueue
// and one varmq worker end to end.
//   npm run bench        (node)
//   npm run bench:bun    (bun)
// Data lives in BENCH_DIR, else .bench-data/ in the package (never tmpfs), and is removed after the run.
// Compare runs on one machine only; numbers move with disk and load.
import { mkdirSync, rmSync } from "node:fs"
import { join } from "node:path"
import { DatabaseSync } from "node:sqlite"
import { Worker } from "@goptics/varmq"
import { open, type Queue } from "../src/index.ts"

const backlog = 100_000
const N = 20_000 // ops per row; ponytail: fixed count, not Go's adaptive b.N; upgrade: loop until a min duration
const burst = 256 // promises issued in one loop turn by the concurrent rows
const root = join(process.env.BENCH_DIR ?? join(import.meta.dirname, "..", ".bench-data"), `run-${process.pid}`)
const payload = JSON.stringify({ id: "", status: "Created", data: "x".repeat(100), enqueued_at: 0 })

type Row = [name: string, ops: number, ms: number]
const rows: Row[] = []
const time = async (name: string, ops: number, fn: () => Promise<void>) => {
  const t = performance.now()
  await fn()
  rows.push([name, ops, performance.now() - t])
}

let seq = 0
/** A fresh store with one queue; `fill` pending rows go in by one SQL statement over a raw connection, as in Go. */
function fresh(fill = 0): { q: Queue; close: () => void } {
  const dir = join(root, String(seq++))
  const qs = open(dir)
  const q = qs.newQueue("bench")
  if (fill > 0) {
    const raw = new DatabaseSync(join(dir, "bench.db"))
    raw.exec("PRAGMA busy_timeout=5000")
    raw
      .prepare(
        `INSERT INTO bench (data, status, ack, created_at, updated_at)
		WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?)
		SELECT x'6a6f62', 'pending', 0, 0, 0 FROM c`,
      )
      .run(fill)
    raw.close()
  }
  return { q, close: () => qs.close() }
}

async function micro(): Promise<void> {
  {
    const { q, close } = fresh(N + backlog)
    await time("claim", N, async () => {
      for (let i = 0; i < N; i++) if (!(await q.dequeue())) throw new Error("empty")
    })
    close()
  }
  {
    const { q, close } = fresh(N + backlog)
    const acks: string[] = []
    for (let left = N; left > 0; ) {
      const b = await q.dequeueBatchWithAckIds(Math.min(64, left))
      if (b.items.length === 0) throw new Error("empty")
      for (const it of b.items) acks.push(it.ackId)
      left -= b.items.length
    }
    await time("ack", N, async () => {
      for (const id of acks) if (!(await q.acknowledge(id))) throw new Error("not acknowledged")
    })
    close()
  }
  {
    const { q, close } = fresh(N + backlog)
    await time("batch pop 64 (per item)", N, async () => {
      for (let left = N; left > 0; ) {
        const b = await q.dequeueBatchWithAckIds(Math.min(64, left))
        if (b.items.length === 0) throw new Error("empty")
        left -= b.items.length
      }
    })
    close()
  }
  {
    const { q, close } = fresh()
    await time("enqueue, awaited", 2000, async () => {
      for (let i = 0; i < 2000; i++) await q.enqueue(payload, "")
    })
    close()
  }
  {
    const { q, close } = fresh()
    await time(`enqueue, ${burst} per loop turn`, N, async () => {
      for (let i = 0; i < N; i += burst) {
        await Promise.all(Array.from({ length: burst }, () => q.enqueue(payload, "")))
      }
    })
    close()
  }
}

/** add -> run -> ack of N trivial jobs through a varmq worker; the clock covers adds until the worker drains. */
async function endToEnd(concurrency: number): Promise<void> {
  const { q, close } = fresh()
  const worker = new Worker<number>(() => {}, concurrency)
  const queue = worker.withQueue(q)
  await time(`varmq worker, c=${concurrency} (jobs)`, N, async () => {
    for (let i = 0; i < N; i += burst) {
      await Promise.all(Array.from({ length: burst }, (_, j) => queue.add(i + j)))
    }
    await worker.wait()
  })
  await worker.stopAndWait()
  close()
}

mkdirSync(root, { recursive: true })
try {
  await micro()
  await endToEnd(1)
  await endToEnd(64)
} finally {
  rmSync(root, { recursive: true, force: true })
}

const rt = "Bun" in globalThis ? `bun ${(globalThis as unknown as { Bun: { version: string } }).Bun.version}` : `node ${process.versions.node}`
const sqlite = new DatabaseSync(":memory:").prepare("SELECT sqlite_version() AS v").get()?.v
console.log(`${rt} | sqlite ${sqlite} | ${process.platform}/${process.arch} | data ${process.env.BENCH_DIR ?? ".bench-data"}\n`)
const w = Math.max(...rows.map((r) => r[0].length))
console.log(`${"bench".padEnd(w)}  ${"ops".padStart(7)}  ${"ops/s".padStart(10)}  ${"ns/op".padStart(10)}`)
for (const [name, ops, ms] of rows) {
  console.log(`${name.padEnd(w)}  ${String(ops).padStart(7)}  ${Math.round(ops / (ms / 1000)).toString().padStart(10)}  ${Math.round((ms * 1e6) / ops).toString().padStart(10)}`)
}
