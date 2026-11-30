# sqliteq design

How sqliteq stores queues, recovers jobs and runs workflows. For the API, see [godoc](https://pkg.go.dev/github.com/goptics/sqliteq).

## Queue table

One table per queue:

| Column | Meaning |
|---|---|
| `id` | `AUTOINCREMENT` key. Hand-out order is `id`; priority queues use `priority, id`. The ack ID is this id in decimal. |
| `priority` | Priority queues only. Lower first. Added when an older table opens as a priority queue. |
| `data` | The item. |
| `status` | `pending`, `processing`; on kept rows `completed`, `failed` or `cancelled`. |
| `ack` | 1 once finished and kept (`WithRemoveOnComplete(false)`). A sweep requeues only `processing` rows with `ack` 0. |
| `ack_id` | Left from v0.2 so old tables need no rebuild. Unused. |
| `job_id` | `EnqueueOnce` id, unique among rows that have one; NULL otherwise. |
| `owner` | Owner id of the claiming process; NULL while pending and on older rows. |
| `created_at`, `updated_at` | Added, last changed. |

Indexes: a partial index on pending rows in hand-out order, and a unique partial index on `job_id`. Processing rows have no index, so a claim and an ack maintain nothing extra.

Side tables per queue `<name>`:

- `<name>__sqliteq_meta`: the pause row and rare-path counters (failed, popped, dropped). Submitted derives from the `AUTOINCREMENT` high mark, so adds and acks write no meta row.
- `<name>__sqliteq_jobs`: one outcome record per job ID (`seq`, `job_id`, `state`, `error`, `result`, `finished_at`). `seq` is `AUTOINCREMENT`, so a poll reading above its last `seq` sees every new record. Index `<name>__sqliteq_jobs_group` serves retention.
- `<name>__sqliteq_cancelled`: cancel marks (`seq`, `job_id`, `expires_at`). A repeat cancel gets a new `seq`, so hooks hear it again.

Triggers:

- `<name>__sqliteq_readd`: when `EnqueueOnce` stores an ID, deletes that ID's record and mark. A repeat stores nothing and fires nothing.
- `<name>__sqliteq_unmark`: on each new record, deletes the job's mark.

Per database file: `__sqliteq_owners` (one heartbeat row per claiming process: `id`, `expires_at`, `shifted`) and `__sqliteq_clock` (last sweep time, requeue count).

## Statements

- A claim or pop is one `UPDATE ... RETURNING` / `DELETE ... RETURNING`.
- The fast claim and fast pop (no live mark) check the pause row and live cancel marks in their `LIMIT` (0 while either exists), not in the `WHERE`, and the claim's batch size is no bare bound `LIMIT ?`, which SQLite folds into the plan and re-prepares on every bind. The gated claim and pop, used while a mark is live, check the pause in the `WHERE`.
- While a mark is live, a pop runs in a transaction and drops marked items it meets, at most 1000 per transaction. A single pop then goes on; a batch pop reports an item left.
- A claim stores the owner id; every finish matches it (`AND owner = ?`).
- A finish runs in a transaction with its outcome record. A completed job without an ID, alone in its commit round, writes no record and runs as one autocommit statement.
- Concurrent `Enqueue` and `Acknowledge` calls on one file share one transaction (group commit). Each call keeps its own result; if the shared transaction fails, each retries alone.
- Writes to one file take one lock in the process, so they queue in Go, not in SQLite's busy handler. `Len` and `Values` skip it.
- Transactions begin `IMMEDIATE` (`_txlock=immediate`): a read-then-write transaction waits for the write lock instead of failing with `SQLITE_BUSY`.
- Four statements prepare at open; the rest on first use.

## Recovery by owner

Each process has a random owner id per file. Every claimed item carries it.

- **Heartbeat.** A process that claims keeps a row in `__sqliteq_owners`, renewed every sixth of the timeout (`WithHeartbeatTimeout`, 30s default, 5s minimum). Producers, inspectors and pausers write none. The first claim, and a claim after a stall of two sweep intervals, runs a sweep first.
- **Sweep.** One goroutine per open file, in every process with a queue open on it. Each sixth of the timeout it renews the heartbeat and deletes expired ones, in one transaction on the two small tables. When it deletes one, it moves the requeue count in `__sqliteq_clock`. Each process that sees the count move puts the processing items of dead owners in its open queues back to pending, then wakes its bound VarMQ workers. A queue's first open, and once per timeout as a safety net, also scan its table.
- **Dead process.** Its items return about one timeout after its last heartbeat, in any process with the queue open. No reopen needed.
- **Restart after a crash.** The old heartbeat must run out first: about one timeout after restart. Lower the timeout for faster return.
- **Clean exit.** Closing a file (last `Queues`; under `WithSingleFile` also the `WorkflowStore`) requeues the process's own items at once and deletes its heartbeat. A job still running then runs again.
- **Lost item.** A finish from a process that lost the item returns false. Limit: a process frozen past the timeout that claimed the same item again can end the second run with the first run's ack. No attempt counter.
- **Stalls and clock steps.** If no process swept for over a third of the timeout (suspended host), or the clock went back, every heartbeat shifts by the gap first, once per heartbeat until its owner renews. A second stall before that renewal can make a live process look dead, and its jobs run twice. Liveness uses one host's wall clock.
- **Busy timeout.** A renewal can wait up to 5s behind another process's write. Keep the timeout well above that. Processes with different timeouts can share a file; a short-timeout process can delay a dead process's items by one sweep gap.
- **Versions.** Older versions requeue every processing item on open and write no owner. Upgrade every process of a file together.

## Polling

SQLite has no pub/sub. One poll goroutine per queue object reads new outcome records and cancel marks every 50ms, and the pause row while its cache says paused. It runs only while the object has watches, `OnCancel` hooks or a paused cache. It also applies retention and deletes expired marks once a minute; a queue object applies retention in the finish transaction of its first record and every 100th after.

## Process registry

The registry key is the file's real path (absolute, symlinks resolved). Every `New` reaching one file shares one pool and one write lock. On macOS the key keeps the letter case you pass, so `Data` and `data` are two entries for one folder; spell paths the same way. On Windows, Go resolves existing paths to their on-disk case.

Everything in a process that reaches one file must use the same `WithCheckpointPages` and `WithHeartbeatTimeout`; a `NewQueue` that reaches a file open with another value returns an error. `New` opens no file, so it cannot detect this.

## Checkpoints

SQLite appends writes to the WAL and folds them into the database in a checkpoint. `WithCheckpointPages(n)` sets the WAL size (pages of 4 KB) that triggers one; default 1000 (about 4 MB), SQLite's own. The checkpoint runs inside the commit of the write that crosses it, holding the write lock, so that write (an add, claim, ack or purge) waits for a disk sync. 10000 pages (about 41 MB) makes those waits rarer: lower add tail latency, higher throughput, larger WAL on disk.

WAL mode with `synchronous=NORMAL`: a job whose `Enqueue` returned true survives a process crash. A power loss or OS crash can lose the last commits not yet synced; the database stays consistent.

## Inspection

- Counts: rows per `status`, one statement. Cancelled counts as failed. Completed and failed rows exist only with `WithRemoveOnComplete(false)`; kept rows have no retention.
- Totals: `submitted` counts stored adds (a repeat `EnqueueOnce` is not one); `completed` and `failed` count finishes; `AcknowledgeCancelled` counts as failed; a job dropped for a cancel counts as neither. `Purge` resets them. An older table starts from the rows it holds, so jobs deleted before the upgrade are missing.
- Jobs: pending in hand-out order, processing by ack ID, ended newest first (failed includes cancelled). `payload` is the VarMQ envelope's `data`, or the item itself. Attempts are not counted: 0 pending, 1 after. A kept row loses its start time when it ends.
- sqliteq has no `JobReader`, so VarMQ's `GET /queues/{id}/jobs/{jobId}` answers 501.

## VarMQ binding

- A worker whose only source is a sqliteq queue claims through `DequeueBatchWithAckIds`: one statement for all free slots. A worker bound to several queues claims one job per call.
- A job added with an ID you give (`WithJobId`, `Item.ID`) goes through `EnqueueOnce`; one from `WithJobIdGenerator` goes through `Enqueue`.
- sqliteq imports VarMQ's `contract` module; it imports VarMQ itself only in tests.

## Workflow store

`NewWorkflowStore(qs)` registers a `contract.WorkflowStore` for the scope of `qs` (`ScopeID()`: `sqliteq:` plus the folder, or the file under `WithSingleFile`, symlinks resolved). All queues of a workflow share that scope. One store per scope per process; a second returns `contract.ErrScopeRegistered`. A file open under one scope cannot open under another.

Tables `__sqliteq_wf_workflows`, `__sqliteq_wf_tasks`, `__sqliteq_wf_outbox`: in their own file `__sqliteq_workflows.db` in the folder layout, in the store file under `WithSingleFile` (which refuses that file name). Task records carry enqueued, started and finished times (Unix ms, 0 when not reached).

**Finishing a task, folder layout.** Two files cannot share a transaction, so `FinishTask` runs three steps:

1. One transaction in the workflow file records the end and result, and writes each released task to the outbox.
2. Each outbox row is pushed with `EnqueueOnce` under job ID `wf:<id>:<task>`, then deleted.
3. The job is acknowledged in its queue.

A recovery loop pushes leftover outbox rows at open and every second. A crash between steps is safe: a double push stores one job while the first is queued; once that job is gone, the pre-run check (`Runnable`) skips a task that already ended. Under `WithSingleFile` all three steps are one transaction, and a push into a queue no client has open becomes an outbox row.

**Limits.**

- The loop cannot wake workers; a pushed task starts when a worker next polls.
- The loop pushes only into queues some client in this process has open; others wait, logged once per queue.
- `wf:` job IDs are reserved. If an older row holds one, the push stays in the outbox, logged once.
- Waiting tasks' items and undo items stay in the workflow file until pushed or expired.
- A cancel mark never drops a valid workflow item. `Purge` ends purged workflow tasks as cancelled (`queue purged`); the workflow goes on. Folder layout: `Purge` stores an intent first, and the loop applies one a crash left, only once the job's row is gone. An item whose JSON keys differ only in case (`WF` next to `wf`) is a plain job.
