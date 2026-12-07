<div align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./assets/text-logo-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="./assets/text-logo.svg">
  <img alt="sqliteq" width="320px" src="./assets/text-logo.svg">
</picture>

<p>Durable job queues for Go, stored in SQLite.</p>

<p>
  <a href="https://pkg.go.dev/github.com/goptics/sqliteq"><img src="https://img.shields.io/badge/go-reference-00ADD8?style=flat-square&logo=go" alt="Go Reference"></a>
  <a href="https://github.com/goptics/sqliteq/actions/workflows/sqliteq.yml"><img src="https://img.shields.io/github/actions/workflow/status/goptics/sqliteq/sqliteq.yml?branch=main&style=flat-square&label=CI" alt="CI"></a>
  <a href="https://codecov.io/gh/goptics/sqliteq"><img src="https://img.shields.io/codecov/c/github/goptics/sqliteq?style=flat-square" alt="Codecov"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue?style=flat-square" alt="MIT"></a>
</p>
</div>

sqliteq gives you FIFO and priority queues in a SQLite file: no server to run, jobs survive restarts, and several processes on one host can share a queue. It is also the SQLite storage adapter for [VarMQ](https://github.com/goptics/varmq).

## Features

- FIFO and priority queues, one file per queue or all in one
- Acknowledge and reject; a dead process's jobs return to the queue
- Enqueue once per job ID
- Batch claims in one statement
- Job outcome, cancel and pause, across processes
- VarMQ workflows that survive a restart

## Install

```bash
go get github.com/goptics/sqliteq
```

Needs Go 1.27+ and cgo (`CGO_ENABLED=1`, a C compiler) for [mattn/go-sqlite3](https://github.com/mattn/go-sqlite3).

## Quick start

```go
package main

import (
	"fmt"
	"log"

	"github.com/goptics/sqliteq"
)

func main() {
	qs, err := sqliteq.New("data") // folder; one <name>.db per queue
	if err != nil {
		log.Fatal(err)
	}
	defer qs.Close()

	q, err := qs.NewQueue("jobs")
	if err != nil {
		log.Fatal(err)
	}

	q.Enqueue([]byte("hello"))

	if item, ok := q.Dequeue(); ok {
		fmt.Println(string(item.([]byte)))
	}
}
```

## Usage

### Priority

Lower number first.

```go
pq, _ := qs.NewPriorityQueue("emails")
pq.Enqueue([]byte("newsletter"), 3)
pq.Enqueue([]byte("password reset"), 1)

item, _ := pq.Dequeue() // "password reset"
```

### Acknowledge

A job you don't acknowledge returns to the queue if its process dies.

```go
item, ok, ackID := q.DequeueWithAckId()
if ok {
	if err := process(item); err != nil {
		q.Reject(ackID, err.Error()) // failed for good, not requeued
	} else {
		q.Acknowledge(ackID)
	}
}
```

Batch: `q.DequeueBatchWithAckIds(items, ackIDs)` claims as many as both slices hold, in one statement.

### Enqueue once

```go
q.EnqueueOnce([]byte("send invoice 42"), "invoice-42") // stored
q.EnqueueOnce([]byte("send invoice 42"), "invoice-42") // true, nothing stored
```

### With VarMQ

```go
q, _ := qs.NewQueue("jobs")

worker := varmq.NewWorker(func(j varmq.Job[string]) {
	fmt.Println(j.Data())
})
defer worker.WaitAndStop()

worker.WithQueue(q).Add("hello")
```

Outcome, cancel, pause and inspection then work through VarMQ and its REST API. Needs VarMQ v1.11.0 or later.

### Workflows

```go
store, _ := sqliteq.NewWorkflowStore(qs)
defer store.Close() // before qs.Close

worker := varmq.NewErrWorker(func(j varmq.Job[string]) error { return nil })
defer worker.WaitAndStop()

wf := varmq.NewWorkflow(store)
a := wf.Add("resize", worker.WithQueue(resize), "photo.jpg")
wf.Add("publish", worker.WithQueue(publish), "photo.jpg").After(a)

wf.Submit(ctx)
record, _ := wf.Wait()
```

Full program: [example/workflow_example.go](example/workflow_example.go).

## Options

| Option | On | Default | Effect |
|---|---|---|---|
| `WithSingleFile()` | `New` | folder | `path` is one file holding every queue |
| `WithCheckpointPages(n)` | `New` | `1000` | WAL pages before a checkpoint; `10000` trades disk (about 41 MB) for throughput |
| `WithHeartbeatTimeout(d)` | `New` | `30s` | How long until a silent process's jobs are requeued; min `5s` |
| `WithRemoveOnComplete(false)` | `NewQueue` | `true` | Keep finished rows as `completed` / `failed` / `cancelled` |

## Guarantees

| Call | Guarantee |
|---|---|
| `DequeueWithAckId`, `DequeueBatchWithAckIds` | At least once: unacked jobs return after the heartbeat timeout |
| `Dequeue` | At most once: deleted when returned |
| `EnqueueOnce` | Once per ID while its row exists |
| `Enqueue` | Survives a process crash once it returns true |
| `Acknowledge`, `Reject` | The finish and its outcome record commit together |

## Limits

- At least once, not exactly once: make handlers idempotent.
- No visibility timeout: a hung job keeps its slot while its process lives.
- After a crash, jobs return one heartbeat timeout later, also on an immediate restart.
- Cross-process events (outcome, cancel, resume) arrive by polling, within about 50 ms.
- One host only; SQLite WAL does not work over a network file system.
- No retry limit or dead-letter queue.
- Upgrade every process that shares a file at the same time.

## Docs

- [API reference](https://pkg.go.dev/github.com/goptics/sqliteq): every method, layouts, job IDs, retention
- [Examples](example/): queue, priority queue, workflow; more on [pkg.go.dev](https://pkg.go.dev/github.com/goptics/sqliteq#pkg-examples)
- [Design](docs/design.md): schema, recovery, workflow store internals
- [Upgrading](UPGRADING.md) from v0.2 and v0.3
- [Changelog](CHANGELOG.md)

## TypeScript

A TypeScript port lives in [typescript/](typescript/README.md) (`@goptics/sqliteq`, Node and Bun). It shares database files with this library: a Go and a TypeScript process can use one file at the same time. Not published yet.

## Contributing

Issues and pull requests are welcome. Run `go test -race ./...` before you send one; it needs cgo.

## License

[MIT](LICENSE)
