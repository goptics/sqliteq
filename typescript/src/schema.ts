import { immediate, type DB } from "./driver.ts"
import { quoteIdent as q } from "./names.ts"

// Schema of one queue, statement for statement as Go sqliteq (queue.go,
// owner.go, outcome.go, inspect.go) so both languages open one file.

/** Creates or migrates the queue's table, indexes, side tables and triggers. */
export function initSchema(db: DB, name: string, priority: boolean): void {
  immediate(db, () => {
    initTable(db, name, priority)
    migrateIndexes(db, name, priority)
    addColumn(db, name, "job_id", "TEXT")
    db.exec(
      `CREATE UNIQUE INDEX IF NOT EXISTS ${q(name + "__sqliteq_job_id")} ON ${q(name)} (job_id) WHERE job_id IS NOT NULL`,
    )
    addColumn(db, name, "owner", "TEXT")
    initOwners(db)
    initSidecars(db, name)
    initMeta(db, name)
  })
}

function hasColumn(db: DB, table: string, column: string): boolean {
  return db.prepare("SELECT 1 FROM pragma_table_info(?) WHERE name = ?").get(table, column) !== undefined
}

function addColumn(db: DB, table: string, column: string, type: string): void {
  if (!hasColumn(db, table, column)) db.exec(`ALTER TABLE ${q(table)} ADD COLUMN ${column} ${type}`)
}

// The table as v0.2 defines it, so old tables need no rebuild.
function initTable(db: DB, name: string, priority: boolean): void {
  db.exec(`
	CREATE TABLE IF NOT EXISTS ${q(name)} (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		data BLOB NOT NULL,
		status TEXT NOT NULL,
		ack_id TEXT UNIQUE,
		ack BOOLEAN DEFAULT 0,
		created_at TIMESTAMP,
		updated_at TIMESTAMP
	)`)
  if (priority) addColumn(db, name, "priority", "INTEGER NOT NULL DEFAULT 0")
}

// Drops the v0.2 indexes; makes the one partial index on pending rows match
// the queue order (a table last used as the other kind gets it rebuilt).
function migrateIndexes(db: DB, name: string, priority: boolean): void {
  for (const suffix of ["_status_idx", "_status_ack_idx", "_ack_id_idx", "_priority_idx"]) {
    db.exec(`DROP INDEX IF EXISTS ${q(name + suffix)}`)
  }
  const index = name + "__sqliteq_pending"
  const order = priority ? "priority, id" : "id"
  const cols = db
    .prepare("SELECT name FROM pragma_index_info(?) ORDER BY seqno")
    .all(index)
    .map((r) => r.name)
    .join(", ")
  if (cols === order) return
  if (cols !== "") db.exec(`DROP INDEX ${q(index)}`)
  db.exec(`CREATE INDEX ${q(index)} ON ${q(name)} (${order}) WHERE status = 'pending'`)
}

// Per file: one heartbeat row per claiming process, and the sweep clock.
function initOwners(db: DB): void {
  db.exec(
    `CREATE TABLE IF NOT EXISTS __sqliteq_owners (id TEXT PRIMARY KEY NOT NULL, expires_at INTEGER NOT NULL, shifted INTEGER NOT NULL DEFAULT 0)`,
  )
  db.exec(
    `CREATE TABLE IF NOT EXISTS __sqliteq_clock (id INTEGER PRIMARY KEY CHECK (id = 1), swept_at INTEGER NOT NULL, moved INTEGER NOT NULL DEFAULT 0)`,
  )
}

// Outcome records, cancel marks, and the triggers that clear them.
function initSidecars(db: DB, name: string): void {
  const table = q(name)
  const jobs = q(name + "__sqliteq_jobs")
  const cancelled = q(name + "__sqliteq_cancelled")
  db.exec(`CREATE TABLE IF NOT EXISTS ${jobs} (
			seq INTEGER PRIMARY KEY AUTOINCREMENT,
			job_id TEXT NOT NULL UNIQUE,
			state TEXT NOT NULL,
			error TEXT,
			result BLOB,
			finished_at INTEGER NOT NULL
		)`)
  db.exec(
    `CREATE INDEX IF NOT EXISTS ${q(name + "__sqliteq_jobs_group")} ON ${jobs} ((state <> 'completed'), finished_at)`,
  )
  db.exec(`DROP INDEX IF EXISTS ${q(name + "__sqliteq_jobs_finished")}`) // earlier builds
  db.exec(`CREATE TABLE IF NOT EXISTS ${cancelled} (
			seq INTEGER PRIMARY KEY AUTOINCREMENT,
			job_id TEXT NOT NULL UNIQUE,
			expires_at INTEGER NOT NULL
		)`)
  db.exec(`CREATE INDEX IF NOT EXISTS ${q(name + "__sqliteq_cancelled_expires")} ON ${cancelled} (expires_at)`)
  // A stored id drops its earlier record and mark; a repeat id inserts
  // nothing and fires nothing.
  db.exec(`CREATE TRIGGER IF NOT EXISTS ${q(name + "__sqliteq_readd")} AFTER INSERT ON ${table} WHEN NEW.job_id IS NOT NULL BEGIN
			DELETE FROM ${jobs} WHERE job_id = NEW.job_id;
			DELETE FROM ${cancelled} WHERE job_id = NEW.job_id;
		END`)
  db.exec(`CREATE TRIGGER IF NOT EXISTS ${q(name + "__sqliteq_unmark")} AFTER INSERT ON ${jobs} BEGIN
			DELETE FROM ${cancelled} WHERE job_id = NEW.job_id;
		END`)
}

/** SQL of the table's AUTOINCREMENT high mark; binds the queue name once. */
export const highMark = `COALESCE((SELECT seq FROM sqlite_sequence WHERE name = ? COLLATE NOCASE), 0)`

// Meta: key -> integer. submitted = high mark - base; failed and other are
// counted by the rare paths; completed derives. An older table starts from
// the rows it holds; an earlier build's per-write counters are converted.
function initMeta(db: DB, name: string): void {
  const table = q(name)
  const meta = q(name + "__sqliteq_meta")
  db.exec(`CREATE TABLE IF NOT EXISTS ${meta} (key TEXT PRIMARY KEY, value INTEGER NOT NULL)`)

  const value = (key: string) =>
    db.prepare(`SELECT value FROM ${meta} WHERE key = ?`).get(key)?.value as number | undefined
  if (value("base") === undefined) {
    const now = db
      .prepare(
        `SELECT ${highMark} AS mark, COUNT(*) AS n,
			COUNT(*) FILTER (WHERE status = 'pending') AS pending, COUNT(*) FILTER (WHERE status = 'processing') AS processing,
			COUNT(*) FILTER (WHERE status IN ('failed', 'cancelled')) AS failed FROM ${table}`,
      )
      .get(name) as Record<"mark" | "n" | "pending" | "processing" | "failed", number>
    let { n: rows, failed } = now
    let other = 0
    const sub = value("submitted")
    if (sub !== undefined) {
      // Earlier build: keep its totals as they read now
      const fail = value("failed") ?? 0
      rows = sub
      failed = fail
      other = sub - now.pending - now.processing - fail - (value("completed") ?? 0)
    }
    const put = db.prepare(`INSERT OR REPLACE INTO ${meta} (key, value) VALUES (?, ?)`)
    put.run("base", now.mark - rows)
    put.run("failed", failed)
    put.run("other", other)
    db.exec(`DELETE FROM ${meta} WHERE key IN ('submitted', 'completed')`)
  }
  // Counter triggers of earlier builds: any trigger on the queue table slows every write
  db.exec(`DROP TRIGGER IF EXISTS ${q(name + "__sqliteq_submitted")}`)
  db.exec(`DROP TRIGGER IF EXISTS ${q(name + "__sqliteq_popped")}`)
}
