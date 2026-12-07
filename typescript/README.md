# @goptics/sqliteq

Durable job queues for TypeScript, stored in SQLite. The TypeScript port of Go [sqliteq](../README.md) and a storage adapter for [VarMQ](https://github.com/goptics/varmq).

FIFO and priority queues in a SQLite file: no server to run, jobs survive restarts, several processes on one host share a queue. The file format is the one Go sqliteq v0.4.0 writes, so a Go process and a TypeScript process can work on one file at the same time.

## Features

- FIFO and priority queues, one file per queue or all in one
- Acknowledge and reject; a dead process's jobs return to the queue
- Enqueue once per job ID
- Batch claims in one statement
- Job outcome, cancel and pause, across processes
- VarMQ workflows that survive a restart
- Node and Bun, driver `node:sqlite`, no runtime dependency

## Install

Not published yet: version is `0.0.0` and `@goptics/varmq` (TypeScript) is not on npm. Build from source:

```bash
git clone https://github.com/goptics/sqliteq
git clone -b feat/typescript-port https://github.com/goptics/varmq    # side by side; branch until merged to main
cd varmq/typescript && npm install --no-package-lock && npm run build
cd ../../sqliteq/typescript && npm install --no-package-lock
```

The dev dependency is `file:../../varmq/typescript`, hence the side-by-side clones. `bun install` copies the core instead of linking it.

Needs Node >= 22.13 or Bun >= 1.4.4. Both use `node:sqlite`. It is experimental in Node 22: Node prints an `ExperimentalWarning`. Silence it with `--no-warnings=ExperimentalWarning`.

`@goptics/varmq` is a peer dependency, for `Worker` and workflows.

## Quick start

```ts
import { open } from "@goptics/sqliteq"

const qs = open("data") // folder; one <name>.db per queue
const q = qs.newQueue("jobs")

await q.enqueue("hello", "") // payload, job ID ("" = none)
const item = await q.dequeue()
if (item) {
  console.log(item.payload)
  await q.acknowledge(item.ackId)
}

qs.close()
```

Payloads are strings. `dequeue` moves the item to `processing` and returns `{ payload, ackId }`, or `null` when none is pending.

## Usage

### Priority

Lower number first. Equal priorities keep insert order.

```ts
const pq = qs.newPriorityQueue("emails")
await pq.enqueueWithPriority("newsletter", 3, "")
await pq.enqueueWithPriority("password reset", 1, "")

const item = await pq.dequeue() // "password reset"
```

### Acknowledge

A job you do not acknowledge returns to the queue if its process dies.

```ts
const item = await q.dequeue()
if (item) {
  try {
    await handle(item.payload)
    await q.acknowledge(item.ackId)
  } catch (err) {
    await q.reject(item.ackId, String(err)) // failed for good, not requeued
  }
}
```

Batch: `dequeueBatchWithAckIds(max)` claims up to `max` items in one statement and returns `{ items, remaining }`. `remaining` is the pending count after, capped at 256.

```ts
const { items, remaining } = await q.dequeueBatchWithAckIds(64)
```

### Enqueue once

```ts
await q.enqueue("send invoice 42", "invoice-42") // true, stored
await q.enqueue("send invoice 42", "invoice-42") // false, nothing stored
```

The ID is held while its row exists.

### With VarMQ worker

```ts
import { Worker } from "@goptics/varmq"

const worker = new Worker<string>((job) => {
  console.log(job.data)
})
const queue = worker.withQueue(qs.newQueue("jobs"))

await queue.add("hello")
await queue.add("once", { jobId: "job-1" }) // job ID: enqueue once
await worker.wait()
await worker.stopAndWait()
```

Outcome, cancel, pause and inspection then work through VarMQ and its REST API. Use `withPriorityQueue` for a priority queue.

### Workflows

```ts
import { ErrWorker, Workflow } from "@goptics/varmq"
import { newWorkflowStore } from "@goptics/sqliteq"

const resize = qs.newQueue("resize")
const publish = qs.newQueue("publish")
const store = newWorkflowStore(qs)

const worker = new ErrWorker<string>(async (job) => {
  console.log(job.data)
  return null
})

const wf = new Workflow(store, { id: "photo-1" })
const a = wf.add("resize", worker.withQueue(resize), "photo.jpg")
wf.add("publish", worker.withQueue(publish), "photo.jpg").after(a)

await wf.submit()
const record = await wf.wait()

await worker.stopAndWait()
store.close() // before qs.close()
```

The store registers itself for its root. A process that only runs workers needs this one call. Results between tasks, undo and the rest of the API: VarMQ [workflows](https://github.com/goptics/varmq/blob/main/typescript/docs/workflows.md).

## Options

`open(path, options)`:

| Option | Default | Effect |
|---|---|---|
| `singleFile` | `false` (folder) | `path` is one file holding every queue; its folder must exist |
| `checkpointPages` | `1000` | WAL pages before a checkpoint; `10000` trades disk (about 41 MB) for throughput |
| `heartbeatTimeoutMs` | `30000` | How long until a silent process's jobs are requeued; min `5000` |

`newQueue(name, options)` / `newPriorityQueue(name, options)`:

| Option | Default | Effect |
|---|---|---|
| `removeOnComplete` | `true` | `false` keeps finished rows as `completed` / `failed` / `cancelled` |

`newWorkflowStore(qs, options)`:

| Option | Default | Effect |
|---|---|---|
| `resultLimit` | `65536` | Bytes of one task result; bigger fails the task with `ResultTooLargeError` |
| `retentionMs` | 7 days | How long an ended workflow is kept; min `1` |

Every `open` on one file in a process must use the same `checkpointPages` and `heartbeatTimeoutMs`.

Other calls on a queue: `len()`, `purge()`, `pause()`, `resume()`, `paused()`, `cancelJob(id)`, `watchOutcome(id, fn)`, `queueStats()`, `jobs(state, offset, limit)`, `close()`.

## Guarantees

| Call | Guarantee |
|---|---|
| `dequeue`, `dequeueBatchWithAckIds` | At least once: unacked jobs return after the heartbeat timeout |
| `enqueue` with an ID | Once per ID while its row exists |
| `enqueue` | Survives a process crash once the promise resolves `true` |
| `acknowledge`, `reject` | The finish and its outcome record commit together |

## Limits

- At least once, not exactly once: make handlers idempotent.
- No visibility timeout: a hung job keeps its slot while its process lives.
- A handler that blocks the event loop longer than the heartbeat timeout can lose its claim. The job then runs twice. Keep handlers async. Heartbeat in a worker thread is the upgrade path.
- Sync `open`/`close` and workflow table creation block the event loop up to 5 s on a busy file.
- Cross-process events (outcome, cancel, resume) arrive by polling, within about 50 ms. A same-process outcome or cancel watch is also seen at the 50 ms poll.
- Payload numbers beyond double precision lose digits in `JSON.parse` (inspection).
- One host only; SQLite WAL does not work over a network file system.
- No retry limit or dead-letter queue.
- Upgrade every process that shares a file at the same time (same rule as Go v0.4).

## Sharing files with Go

Same on-disk format as Go sqliteq v0.4.0, both layouts (folder and single file). A Go and a TypeScript process can use one file at the same time: queues, priority queues, owner heartbeat and sweep, pause, cancel, outcomes, inspection, workflow store. `tests/interop.test.ts` runs 23 tests against the Go library. It needs `go` on `PATH` and is skipped without it; `SQLITEQ_INTEROP=1` makes a missing `go` a failure.

Differences from Go:

| | TypeScript | Go |
|---|---|---|
| `close()` on a queue | Returns a `Promise` | Returns `error` |
| Repeated enqueue once of a held ID | `false` | `true` |
| Inspection keys | camelCase | snake_case in JSON |
| `jobs()` on completed records | Fills `result` and `resultSize` | Does not |
| `purge()` with workflow tables but no workflow store open | Rejects | Logs |
| Busy file | 20 ms SQLite busy timeout, then async retry up to 5 s | Blocks up to 5 s |
| Heartbeat | Runs on the main event loop | Own goroutine |

## Benchmark

`npm run bench` (Node), `npm run bench:bun` (Bun). Data goes on real disk; set `BENCH_DIR` to move it. Machine: i7-13700, Linux, NVMe, under other load: single runs, about ±25% between runs. Go and TypeScript are in the same range; the table implies no order.

| ops/s | Node 22.23.2 (SQLite 3.51.3) | Bun 1.4.5 (SQLite 3.54.1) | Go 1.27 (mattn/go-sqlite3) |
|---|---|---|---|
| claim | 16,113 | 15,222 | 11,226 |
| ack | 20,072 | 17,320 | 19,718 |
| batch pop 64, per item | 215,980 | 244,858 | 164,745 |
| enqueue, awaited one by one | 10,826 | 8,483 | - |
| enqueue, 256 per loop turn | 181,536 | 160,367 | - |
| VarMQ worker, concurrency 1 (jobs/s) | 5,178 | 5,108 | - |
| VarMQ worker, concurrency 64 (jobs/s) | 64,200 | 64,836 | - |

An awaited enqueue is one commit per call. All writes issued in one event-loop turn share one transaction, so a burst pays one commit.

## Development

```bash
npm run typecheck
npm run test:node   # 251 tests
npm run test:bun    # 251 tests
npm run build
```

Sources in `src/`, tests in `tests/`, benchmark in `bench/`, Go interop helper in `interop/`.
