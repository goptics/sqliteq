// Package sqliteq provides SQLite-backed FIFO and priority queues, and the
// storage adapter for VarMQ (github.com/goptics/varmq).
//
// # Layout
//
// New(path) treats path as a folder with one <name>.db file per queue, so
// busy queues never share a write lock. With WithSingleFile, path is one
// database file and each queue is a table in it (the v0.2 layout); the file
// is created, but its folder must exist. Without WithSingleFile, a path that
// is an existing file is an error. Files open on the first NewQueue or
// NewPriorityQueue for them.
//
// Every New in a process that reaches the same file (path made absolute,
// symlinks resolved) shares one connection pool and write lock, and gets the
// same queue handle for the same name. The file closes with the last Queues
// that holds it.
//
// # Queue names
//
// Names are case-insensitive: Jobs and jobs are one queue. In the folder
// layout a name is a file name, so it may only hold A-Z a-z 0-9 . _ -. In
// both layouts a name must not start with sqlite_ or contain __sqliteq_.
// sqliteq does not check Windows device names (CON, NUL, COM1 ...).
//
// # Items
//
// An item is any value database/sql stores ([]byte, string, numbers);
// Enqueue returns false for others. Items come back as []byte.
//
// # Acknowledgments and recovery
//
// DequeueWithAckId and DequeueBatchWithAckIds move items to processing under
// the owner id of this process. Acknowledge, Reject and the other finishes
// match that owner. Each process that dequeues keeps a heartbeat in the file;
// when it stops renewing it (WithHeartbeatTimeout, 30s by default), any
// process with the queue open puts its unacknowledged items back to pending.
// A clean Queues.Close puts back its own items at once. There is no
// visibility timeout: a job runs as long as its process lives. Upgrade every
// process of a file together: older versions requeue items on open and write
// no owner.
//
// # Job IDs
//
// A job has an ID when it was added with EnqueueOnce, or when its item is a
// JSON object with an "id" field (VarMQ jobs with an ID are). Only a job with
// an ID gets an outcome (WatchOutcome) or can be cancelled (CancelJob).
// Whoever writes an item controls its id, so accept items from trusted
// producers only, and authorize callers of CancelJob: any ID can be marked.
//
// An EnqueueOnce id is held while its row exists: pending, processing, or
// kept completed or failed with WithRemoveOnComplete(false). Dequeue, and an
// ack or reject with the default remove-on-complete, delete the row and free
// the id. Purge frees every id. Use globally unique ids (UUID, nanoid), never
// a per-process counter.
//
// # Outcome records
//
// Each finish of a job with an ID writes an outcome record in the same
// transaction. Records are kept by count and age: completed 1000 / 24h,
// failed and cancelled 10000 / 7 days; the count limit spares records under
// one minute old. A cancel mark lasts 24h. Watches, OnCancel hooks and a
// paused cache poll the file every 50ms, since SQLite has no push.
//
// # Processes
//
// Many processes on one host can share a file; SQLite orders their writes.
// A pause, cancel, outcome or Resume reaches the others within 50ms. A worker
// is not woken when another process adds a job. WAL mode does not work over
// a network file system.
//
// docs/design.md in the repository covers the schema, the sweep and the
// workflow store's internals.
package sqliteq
