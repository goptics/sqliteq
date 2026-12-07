import { DatabaseSync } from "node:sqlite"

export type DB = DatabaseSync

/**
 * Opens a database file as Go sqliteq does: WAL, synchronous NORMAL, busy
 * timeout, checkpoint size. node:sqlite on Node and on Bun.
 */
export function openDb(path: string, checkpointPages: number): DB {
  const db = new DatabaseSync(path)
  // ponytail: 5s busy timeout blocks the event loop behind another process's
  // write. Upgrade path: short timeout + async retry in the write path.
  db.exec(
    `PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=${checkpointPages}`,
  )
  return db
}

/** Runs fn in one IMMEDIATE transaction; rolls back when it throws. */
export function immediate<T>(db: DB, fn: () => T): T {
  db.exec("BEGIN IMMEDIATE")
  try {
    const out = fn()
    db.exec("COMMIT")
    return out
  } catch (err) {
    db.exec("ROLLBACK")
    throw err
  }
}
