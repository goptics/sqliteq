import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { mkdtempSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync, existsSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { DatabaseSync } from "node:sqlite"
import { open, queueId } from "../src/index.ts"

const here = import.meta.dirname.replace(/[\\/]\.test-build(?=[\\/]tests$)/, "")
const goSchema = JSON.parse(readFileSync(join(here, "fixtures", "go-schema.json"), "utf8")) as Record<
  "fifo" | "prio",
  { type: string; name: string; sql: string }[]
>

function tmp(): string {
  return mkdtempSync(join(tmpdir(), "sqliteq-ts-"))
}

// sqlite_master as [type, name, sql] with whitespace collapsed, by name.
function schema(file: string): string[] {
  const db = new DatabaseSync(file, { readOnly: true })
  const rows = db.prepare("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name").all()
  db.close()
  return rows.map((r) => `${r.type} ${r.name} ${String(r.sql).replace(/\s+/g, " ")}`)
}

function columns(db: DatabaseSync, sql: string, ...args: string[]): string[] {
  return db.prepare(sql).all(...args).map((r) => String(r.name))
}

describe("schema", () => {
  test("a new table matches the one Go sqliteq creates", () => {
    const dir = tmp()
    const qs = open(dir)
    qs.newQueue("Tasks")
    qs.newPriorityQueue("prio")
    qs.close()
    for (const [kind, file] of [["fifo", "tasks.db"], ["prio", "prio.db"]] as const) {
      const want = goSchema[kind].map((r) => `${r.type} ${r.name} ${r.sql.replace(/\s+/g, " ")}`)
      assert.deepStrictEqual(schema(join(dir, file)), want)
    }
    const db = new DatabaseSync(join(dir, "tasks.db"))
    const meta = db.prepare(`SELECT key, value FROM "Tasks__sqliteq_meta" ORDER BY key`).all()
    assert.deepStrictEqual(meta.map((r) => `${r.key}=${r.value}`), ["base=0", "failed=0", "other=0"])
    assert.strictEqual(Object.values(db.prepare("PRAGMA journal_mode").get()!)[0], "wal")
    db.close()
    rmSync(dir, { recursive: true })
  })

  test("opening twice changes nothing", () => {
    const dir = tmp()
    open(dir).newQueue("jobs")
    const before = schema(join(dir, "jobs.db"))
    const qs = open(dir)
    qs.newQueue("jobs")
    qs.close()
    assert.deepStrictEqual(schema(join(dir, "jobs.db")), before)
    rmSync(dir, { recursive: true })
  })

  // The v0.2.3 schema, as Go's migration_test.go pastes it.
  function writeV023(path: string, name: string, priority: boolean): void {
    const db = new DatabaseSync(path)
    db.exec(`CREATE TABLE "${name}" (id INTEGER PRIMARY KEY AUTOINCREMENT, data BLOB NOT NULL, status TEXT NOT NULL,
      ack_id TEXT UNIQUE, ack BOOLEAN DEFAULT 0, created_at TIMESTAMP, updated_at TIMESTAMP);
      CREATE INDEX "${name}_status_idx" ON "${name}" (status, created_at);
      CREATE INDEX "${name}_status_ack_idx" ON "${name}" (status, ack);
      CREATE INDEX "${name}_ack_id_idx" ON "${name}" (ack_id);`)
    if (priority) {
      db.exec(`ALTER TABLE "${name}" ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;
        CREATE INDEX "${name}_priority_idx" ON "${name}" (priority ASC, created_at ASC)`)
    }
    const ins = db.prepare(`INSERT INTO "${name}" (data, status, ack_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)`)
    for (let i = 1; i <= 5; i++) {
      const at = `2025-01-01 00:00:${60 - i}+00:00`
      ins.run(`item-${i}`, i % 2 === 0 ? "processing" : "pending", i % 2 === 0 ? `cuid${i}` : null, at, at)
    }
    db.exec(`DELETE FROM "${name}" WHERE id = 5`) // high mark 5, 4 rows: base must be 1
    db.close()
  }

  for (const priority of [false, true]) {
    test(`a v0.2 ${priority ? "priority " : ""}table migrates and keeps its rows`, () => {
      const dir = tmp()
      const file = join(dir, "old.db")
      writeV023(file, "work", priority)
      const qs = open(file, { singleFile: true })
      if (priority) qs.newPriorityQueue("work")
      else qs.newQueue("work")
      qs.close()

      const db = new DatabaseSync(file)
      const indexes = columns(db, "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'work%'")
      assert.deepStrictEqual(indexes.sort(), ["work__sqliteq_cancelled_expires", "work__sqliteq_job_id", "work__sqliteq_jobs_group", "work__sqliteq_pending"])
      assert.deepStrictEqual(
        columns(db, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", "work__sqliteq_pending"),
        priority ? ["priority", "id"] : ["id"],
      )
      const cols = columns(db, "SELECT name FROM pragma_table_info(?)", "work")
      assert.ok(cols.includes("job_id") && cols.includes("owner"))
      const rows = db.prepare(`SELECT id, CAST(data AS TEXT) AS data, status, job_id, owner FROM "work" ORDER BY id`).all()
      // The first open requeues processing rows with no owner (claimed by an older version), as Go
      assert.deepStrictEqual(rows.map((r) => `${r.id}:${r.data}:${r.status}:${r.job_id}:${r.owner}`), [
        "1:item-1:pending:null:null",
        "2:item-2:pending:null:null",
        "3:item-3:pending:null:null",
        "4:item-4:pending:null:null",
      ])
      assert.strictEqual(db.prepare(`SELECT value FROM "work__sqliteq_meta" WHERE key = 'base'`).get()!.value, 1)
      db.close()
      rmSync(dir, { recursive: true })
    })
  }

  test("the pending index follows the queue kind", () => {
    const dir = tmp()
    const file = join(dir, "one.db")
    const order = () => {
      const db = new DatabaseSync(file)
      const cols = columns(db, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", "q__sqliteq_pending")
      db.close()
      return cols.join(",")
    }
    let qs = open(file, { singleFile: true })
    qs.newQueue("q")
    qs.close()
    assert.strictEqual(order(), "id")
    qs = open(file, { singleFile: true })
    qs.newPriorityQueue("q")
    qs.close()
    assert.strictEqual(order(), "priority,id")
    qs = open(file, { singleFile: true })
    qs.newQueue("q")
    qs.close()
    assert.strictEqual(order(), "id")
    rmSync(dir, { recursive: true })
  })

  test("an earlier build's per-write counters are converted", () => {
    const dir = tmp()
    const file = join(dir, "one.db")
    let qs = open(file, { singleFile: true })
    qs.newQueue("q")
    qs.close()
    const db = new DatabaseSync(file)
    db.exec(`DELETE FROM "q__sqliteq_meta";
      INSERT INTO "q__sqliteq_meta" VALUES ('submitted', 10), ('completed', 6), ('failed', 1);
      INSERT INTO "q" (data, status) VALUES ('a', 'pending'), ('b', 'processing')`)
    db.close()
    qs = open(file, { singleFile: true })
    qs.newQueue("q")
    qs.close()
    const after = new DatabaseSync(file)
    const meta = after.prepare(`SELECT key, value FROM "q__sqliteq_meta" ORDER BY key`).all()
    // submitted 10 = mark 2 - base; other = 10 - 1 pending - 1 processing - 1 failed - 6 completed
    assert.deepStrictEqual(meta.map((r) => `${r.key}=${r.value}`), ["base=-8", "failed=1", "other=1"])
    after.close()
    rmSync(dir, { recursive: true })
  })
})

describe("layout", () => {
  test("folder layout makes one lower-cased file per queue", () => {
    const dir = join(tmp(), "nested", "store")
    const qs = open(dir)
    qs.newQueue("Emails")
    qs.newPriorityQueue("jobs.v2")
    assert.ok(existsSync(join(dir, "emails.db")) && existsSync(join(dir, "jobs.v2.db")))
    qs.close()
  })

  test("layout and name errors", () => {
    const dir = tmp()
    const file = join(dir, "a.db")
    writeFileSync(file, "")
    assert.throws(() => open(file), /is a file; pass singleFile/)
    assert.throws(() => open(dir, { singleFile: true }), /is a folder/)
    assert.throws(() => open(join(dir, "__sqliteq_workflows.db"), { singleFile: true }), /workflow store's file name/)
    assert.throws(() => open(join(dir, "missing", "x.db"), { singleFile: true }), /ENOENT/)
    assert.throws(() => open(dir, { checkpointPages: 0 }), /checkpoint pages/)
    assert.throws(() => open(dir, { heartbeatTimeoutMs: 4999 }), /heartbeat timeout/)
    const qs = open(dir)
    for (const bad of ["", "a/b", "a b", "sqlite_x", "x__sqliteq_y", "../up"]) {
      assert.throws(() => qs.newQueue(bad), /sqliteq: queue name/, bad)
    }
    const single = open(join(dir, "s.db"), { singleFile: true })
    single.newQueue("any name / goes") // a table name, not a file name
    assert.throws(() => single.newQueue("X__SQLITEQ_y"), /must not contain __sqliteq_/)
    assert.throws(() => single.newQueue("SQLite_x"), /must not start with sqlite_/)
    qs.close()
    single.close()
    assert.throws(() => qs.newQueue("late"), /queues are closed/)
    rmSync(dir, { recursive: true })
  })
})

describe("registry", () => {
  test("one name is one handle, in any letter case, from any open of the file", () => {
    const dir = tmp()
    const a = open(dir)
    const b = open(dir)
    const q = a.newQueue("Jobs")
    assert.strictEqual(a.newQueue("jobs"), q)
    assert.strictEqual(b.newQueue("JOBS"), q)
    assert.throws(() => b.newPriorityQueue("jobs"), /already open as a queue/)
    assert.throws(() => b.newQueue("jobs", { removeOnComplete: false }), /already open with removeOnComplete true/)
    a.close()
    assert.strictEqual(q.closed, false) // b still holds the file
    b.close()
    assert.strictEqual(q.closed, true)
    const c = open(dir)
    const again = c.newQueue("jobs", { removeOnComplete: false })
    assert.notStrictEqual(again, q)
    assert.strictEqual(again.removeOnComplete, false)
    c.close()
    rmSync(dir, { recursive: true })
  })

  test("a closed handle is replaced on the same table, as first named", () => {
    const dir = tmp()
    const qs = open(join(dir, "s.db"), { singleFile: true })
    const q = qs.newQueue("Jobs")
    q.close()
    const next = qs.newQueue("jobs")
    assert.notStrictEqual(next, q)
    assert.strictEqual(next.name, "Jobs")
    qs.close()
    rmSync(dir, { recursive: true })
  })

  test("a symlinked path reaches the same file; other settings are refused", () => {
    const base = tmp()
    const real = join(base, "real")
    mkdirSync(real)
    symlinkSync(real, join(base, "link"))
    const a = open(real)
    const q = a.newQueue("jobs")
    const viaLink = open(join(base, "link"))
    assert.strictEqual(viaLink.newQueue("jobs"), q)
    assert.strictEqual(q.scopeId(), "sqliteq:" + real)
    assert.throws(() => open(real, { checkpointPages: 5000 }).newQueue("jobs"), /already open with checkpoint pages 1000/)
    assert.throws(() => open(real, { heartbeatTimeoutMs: 6000 }).newQueue("jobs"), /already open with heartbeat timeout/)
    a.close()
    viaLink.close()
    rmSync(base, { recursive: true })
  })

  test("queueId matches Go's for the same path", () => {
    // From a Go-made workflow record: sqliteq:cd1c3f31:fifo:resize
    const path = "/home/fahim/Projects/goptics/varmq/tasks/sqliteq-ts-spike/data/folder/resize.db"
    assert.strictEqual(queueId(path, "Resize", false), "sqliteq:cd1c3f31:fifo:resize")
    assert.strictEqual(queueId(path, "resize", true), "sqliteq:cd1c3f31:prio:resize")
    const dir = tmp()
    const qs = open(dir)
    const q = qs.newPriorityQueue("P")
    assert.strictEqual(q.queueId(), queueId(join(dir, "p.db"), "p", true))
    qs.close()
    rmSync(dir, { recursive: true })
  })
})
