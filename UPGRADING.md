# Upgrading

## From v0.3

- Requires Go 1.27: `go.mod` requires VarMQ, which needs it.
- A queue name must not contain `__sqliteq_`. Rename such a queue first, or it fails to open.
- The first open of a queue adds `<name>__sqliteq_meta`, `<name>__sqliteq_jobs`, `<name>__sqliteq_cancelled`, their triggers, the `owner` column, and the file tables `__sqliteq_owners` and `__sqliteq_clock`. Data is kept. Processing rows from v0.3 carry no owner and go back to pending on that open.
- Upgrade every process of a file at the same time. An older process requeues the jobs of live processes when it opens a queue.
- After a crash, unacknowledged items return one heartbeat timeout (30s default) after the dead process's last heartbeat, not at the next open. A clean `Close` returns them at once.
- `OnPauseChange` hooks also get `false` when a sweep puts items back into an unpaused queue.

## From v0.2

- `New` returns `(Queues, error)` instead of panicking, and takes store options. `NewQueue` and `NewPriorityQueue` keep their signatures.
- `New(path)` treats `path` as a folder, one file per queue. Add `WithSingleFile()` to keep reading a v0.2 file.
- `path` is a file system path, not a DSN. `file:` URIs and `:memory:` are literal file names; `?` or `#` in the path is an error.
- The same name returns the same handle while it is open, so `Queue.Close` closes it for every holder. Asking for it with other options, or as the other queue kind, is an error.
- A v0.2 table migrates on open: old indexes become a partial index on pending rows, and a `job_id` column with a unique index is added. Data is kept.
- Ack IDs are row IDs. A v0.2 ack ID no longer matches and returns false.
- Items come out in `id` order (priority queues: `priority`, then `id`), not `created_at`.
- `RequeueNoAckRows` is gone. Recovery is by owner and heartbeat; see [docs/design.md](docs/design.md#recovery-by-owner).
