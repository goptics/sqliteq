import { describe, test } from "node:test"
import { strict as assert } from "node:assert"
import { spawn } from "node:child_process"
import { existsSync, mkdtempSync, realpathSync, rmSync, unlinkSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { pathToFileURL } from "node:url"
import { DatabaseSync } from "node:sqlite"
import {
  DepFailedError,
  lookupWorkflowStore,
  NoResultError,
  ResultTooLargeError,
  ScopeMismatchError,
  ScopeRegisteredError,
  TaskContext,
  Worker,
  Workflow,
  WorkflowExistsError,
  WorkflowNotFoundError,
  workflowStores,
  type TaskEnd,
  type TaskPlan,
  type TaskRecord,
  type WorkflowPlan,
  type WorkflowRecord,
  type WorkflowState,
} from "@goptics/varmq"
import { newWorkflowStore, open, Queues, type PriorityQueue, type Queue, type WorkflowStore, type WorkflowStoreOptions } from "../src/index.ts"
import { write } from "../src/file.ts"
import { workflowTag } from "../src/tag.ts"
import { purgeReason, setRecoverEvery, type EndResult } from "../src/workflow.ts"

// Ports of Go sqliteq's workflow tests (queue_test.go TestWorkflow*,
// migration_test.go TestMigrateWorkflowTaskTimes), plus end-to-end runs with
// VarMQ workers and crash points in a child process.

interface Env {
  dir: string
  root: string
  single: boolean
  qs: Queues
  a: Queue
  b: Queue
  p: PriorityQueue
  st: WorkflowStore
  defer(fn: () => void): void
}

async function withWf(single: boolean, fn: (e: Env) => Promise<void>, opts: WorkflowStoreOptions = {}, hb = 30_000): Promise<void> {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-wf-")))
  const root = single ? join(dir, "all.db") : dir
  const qs = new Queues(root, single, 1000, hb)
  const cleanups: (() => void)[] = []
  const e: Env = {
    dir,
    root,
    single,
    qs,
    a: qs.newQueue("a"),
    b: qs.newQueue("b"),
    p: qs.newPriorityQueue("p"),
    st: newWorkflowStore(qs, opts),
    defer: (c) => cleanups.push(c),
  }
  try {
    await e.st.opened
    await fn(e)
  } finally {
    for (const c of cleanups.reverse()) c()
    e.st.close()
    qs.close()
    rmSync(dir, { recursive: true, force: true })
  }
}

const layouts = [false, true]
const name = (single: boolean) => (single ? "single" : "folder")

/** The envelope of task (or its undo) of workflow wf, as VarMQ writes it. */
function wfItem(wf: string, task: string, undo: boolean): string {
  const id = `wf:${wf}:${task}${undo ? ":undo" : ""}`
  return `{"id":"${id}","status":"Created","data":1,"wf":"${wf}","task":"${task}"${undo ? `,"undo":true` : ""}}`
}

function planTask(wf: string, task: string, q: unknown, ...deps: string[]): TaskPlan {
  const queueId = (q as Queue)?.queueId?.() ?? ""
  return { name: task, jobId: `wf:${wf}:${task}`, queueId, queue: q, priority: 0, hasPriority: false, deps, always: false, item: wfItem(wf, task, false) }
}

function withUndo(tp: TaskPlan, wf: string, q: Queue): TaskPlan {
  return { ...tp, undo: { jobId: tp.jobId + ":undo", queueId: q.queueId(), queue: q, item: wfItem(wf, tp.name, true) } }
}

const planWF = (id: string, ...tasks: TaskPlan[]): WorkflowPlan => ({ id, hash: id + "-hash", failFast: false, undoOnCancel: false, tasks })

const done = (wf: string, task: string, result?: string): TaskEnd => ({ workflow: wf, task, outcome: "completed", ...(result === undefined ? {} : { result }) })
const failed = (wf: string, task: string, reason = ""): TaskEnd => ({ workflow: wf, task, outcome: "failed", reason })
const cancelled = (wf: string, task: string, reason = ""): TaskEnd => ({ workflow: wf, task, outcome: "cancelled", reason })

/** Claims the next job of q: its task name and ack id. */
async function take(q: Queue): Promise<{ task: string; ack: string }> {
  const it = await q.dequeue()
  assert.ok(it, `expected a job to take in ${q.name}`)
  const tag = workflowTag(it.payload)
  assert.ok(tag, `expected a workflow item, got ${it.payload}`)
  return { task: tag.task, ack: it.ackId }
}

async function finish(st: WorkflowStore, q: Queue, ack: string, end: TaskEnd): Promise<string[]> {
  const r = await st.finishTask(q.queueId(), ack, end)
  assert.ok(r.ok, `finishTask ${JSON.stringify(end)} failed`)
  return r.pushed
}

const states = (r: WorkflowRecord): string => r.tasks.map((t) => `${t.name}=${t.state}`).join(" ")
const stateOf = async (st: WorkflowStore, id: string): Promise<string> => states(await st.record(id))
const pending = async (q: Queue): Promise<number> => (await q.queueStats()).counts.pending
const processing = async (q: Queue): Promise<number> => (await q.queueStats()).counts.processing
const count = (st: WorkflowStore, table: string): number => Number(st.file.db.prepare(`SELECT COUNT(*) AS n FROM "${table}"`).get()!.n)
const outbox = (st: WorkflowStore) => count(st, "__sqliteq_wf_outbox")
const intents = (st: WorkflowStore) => count(st, "__sqliteq_wf_purged")
const sorted = (xs: string[]) => [...xs].sort()

/** The first finish step alone: the workflow transaction (a crash comes after it). */
async function endStep(st: WorkflowStore, q: Queue, end: TaskEnd): Promise<EndResult> {
  let r: EndResult | undefined
  assert.ok(await write(st.file, () => ((r = st.endIn(q.queueId(), end)), true), false))
  return r!
}

/** Puts q's processing rows back to pending, as a restart's sweep does for a dead owner. */
function requeue(q: Queue): void {
  q.file.db.exec(`UPDATE "${q.name}" SET status = 'pending', owner = NULL WHERE status = 'processing'`)
}

async function eventually(what: string, pred: () => boolean | Promise<boolean>, ms = 10_000): Promise<void> {
  const end = Date.now() + ms
  while (!(await pred())) {
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}`)
    await new Promise((r) => setTimeout(r, 5))
  }
}

describe("workflow store", () => {
  for (const single of layouts) {
    test(`registers for the queues' scope, one per scope; close unregisters (${name(single)})`, () =>
      withWf(single, async (e) => {
        const scope = e.a.scopeId()
        assert.ok(scope.startsWith("sqliteq:/"))
        assert.equal(e.p.scopeId(), scope)
        assert.equal(e.st.scopeId(), scope)
        assert.equal(scope.endsWith("all.db"), single, "the file is the scope root only with singleFile")
        assert.equal(lookupWorkflowStore(scope), e.st)
        assert.throws(() => newWorkflowStore(e.qs), ScopeRegisteredError)
        assert.equal(existsSync(join(e.dir, "__sqliteq_workflows.db")), !single, "own file only in folder layout")
        e.st.close()
        assert.equal(lookupWorkflowStore(scope), undefined)
        e.st.close() // again: nothing
        e.st.hostLocal()
        const st2 = newWorkflowStore(e.qs)
        assert.equal(lookupWorkflowStore(scope), st2)
        st2.close()
      }))
  }

  test("options are checked", async () => {
    const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-wf-")))
    const qs = open(dir)
    try {
      for (const bad of [{ resultLimit: 0 }, { resultLimit: 1.5 }, { retentionMs: 0 }, { retentionMs: Number.NaN }]) {
        assert.throws(() => newWorkflowStore(qs, bad), /sqliteq: workflow/, JSON.stringify(bad))
      }
      assert.equal(workflowStores().length, 0, "no leftover store")
    } finally {
      qs.close()
      rmSync(dir, { recursive: true, force: true })
    }
    assert.throws(() => newWorkflowStore(qs), /queues are closed/)
  })

  // A chain across fifo and priority queues: submit pushes the root, each
  // finish pushes the next task and returns its queue, results flow through
  // depResult, a re-finish returns every push target.
  for (const single of layouts) {
    test(`happy path (${name(single)})`, () =>
      withWf(single, async (e) => {
        const plan = planWF("w1", planTask("w1", "t1", e.a), planTask("w1", "t2", e.p, "t1"), planTask("w1", "t3", e.b, "t2"))
        plan.tasks[1]!.priority = 5
        await e.st.submit(plan)
        await e.st.submit(plan) // same plan: success
        await assert.rejects(e.st.submit({ ...plan, hash: "other" }), WorkflowExistsError)
        assert.deepEqual([await pending(e.a), await pending(e.p), await pending(e.b)], [1, 0, 0], "only the root pushed")
        assert.equal(await stateOf(e.st, "w1"), "t1=pending t2=waiting t3=waiting")
        for (const [task, want] of [["t1", true], ["t2", false], ["nope", false]] as const) {
          assert.equal(await e.st.runnable("w1", task, false), want, task)
        }
        await assert.rejects(e.st.runnable("missing", "t1", false), WorkflowNotFoundError)
        await assert.rejects(e.st.depResult("w1", "t1"), NoResultError)

        let { task, ack } = await take(e.a)
        assert.equal(task, "t1")
        assert.deepEqual(await finish(e.st, e.a, ack, done("w1", "t1", `{"n":1}`)), [e.p.queueId()])
        assert.equal(await e.st.depResult("w1", "t1"), `{"n":1}`)
        let r = await e.st.record("w1")
        assert.equal(r.tasks[0]!.resultSize, 7)
        assert.equal(states(r), "t1=completed t2=pending t3=waiting")
        assert.equal(await pending(e.a), 0)
        assert.equal(await processing(e.a), 0, "the job is settled")
        assert.equal(await e.a.len(), 0)
        assert.equal(outbox(e.st), 0)

        ;({ task, ack } = await take(e.p))
        await finish(e.st, e.p, ack, done("w1", task))
        ;({ task, ack } = await take(e.b))
        await finish(e.st, e.b, ack, done("w1", task, "not json"))
        r = await e.st.record("w1")
        assert.equal(r.state, "completed")
        assert.ok(r.finishedAt! >= r.createdAt && r.finishedAt! > 0)
        await assert.rejects(e.st.depResult("w1", "t3"), NoResultError, "a non-JSON result is dropped")

        // A re-finish changes nothing and names every push target
        const pushed = await finish(e.st, e.a, "999", done("w1", "t1", `{"n":2}`))
        assert.deepEqual(sorted(pushed), sorted([e.a.queueId(), e.p.queueId(), e.b.queueId()]))
        assert.equal(await e.st.depResult("w1", "t1"), `{"n":1}`, "the first result is kept")
      }))
  }

  test("submit refuses a bad plan and stores nothing", () =>
    withWf(false, async (e) => {
      const odir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-wf-")))
      const other = open(odir)
      e.defer(() => (other.close(), rmSync(odir, { recursive: true, force: true })))
      const oq = other.newQueue("a")
      const bad: Record<string, WorkflowPlan> = {
        empty: { id: "x", hash: "h", failFast: false, undoOnCancel: false, tasks: [] },
        "bad id": planWF("a b", planTask("a b", "t", e.a)),
        index: planWF("index", planTask("index", "t", e.a)),
        "bad task": planWF("x", planTask("x", "t t", e.a)),
        "other scope": planWF("x", planTask("x", "t", oq)),
        "not a queue": planWF("x", planTask("x", "t", "q")),
        "bad item": planWF("x", { ...planTask("x", "t", e.a), item: "[1]" }),
        "not json": planWF("x", { ...planTask("x", "t", e.a), item: "{nope" }),
        "dup name": planWF("x", planTask("x", "t", e.a), planTask("x", "t", e.a)),
        "ghost dep": planWF("x", planTask("x", "t", e.a, "ghost")),
      }
      for (const [what, plan] of Object.entries(bad)) await assert.rejects(e.st.submit(plan), Error, what)
      await assert.rejects(e.st.submit(bad["other scope"]!), ScopeMismatchError)
      await assert.rejects(e.st.record("x"), WorkflowNotFoundError)
      assert.equal(await e.a.len(), 0, "nothing pushed")
    }))

  // Failure follows the dependency policy; failFast cancels waiting tasks; an
  // undo runs in reverse order once the run is over.
  for (const single of layouts) {
    test(`failure, compensation and failFast (${name(single)})`, () =>
      withWf(single, async (e) => {
        await e.st.submit(
          planWF("w2", withUndo(planTask("w2", "a", e.a), "w2", e.b), withUndo(planTask("w2", "b", e.a, "a"), "w2", e.b), planTask("w2", "c", e.a, "b")),
        )
        let { ack } = await take(e.a)
        await finish(e.st, e.a, ack, done("w2", "a"))
        ;({ ack } = await take(e.a))
        await finish(e.st, e.a, ack, done("w2", "b"))
        ;({ ack } = await take(e.a))
        const pushed = await finish(e.st, e.a, ack, failed("w2", "c", "boom"))
        let r = await e.st.record("w2")
        assert.equal(r.state, "compensating")
        assert.equal(r.tasks[2]!.reason, "boom")
        assert.deepEqual(pushed, [e.b.queueId()])
        assert.equal(await pending(e.b), 1, "b's undo first: a's waits for it")
        let task: string
        ;({ task, ack } = await take(e.b))
        assert.equal(task, "b")
        assert.equal(await e.st.runnable("w2", "b", true), true)
        assert.equal(await e.st.runnable("w2", "a", true), false)
        await finish(e.st, e.b, ack, { ...done("w2", "b"), undo: true })
        ;({ task, ack } = await take(e.b))
        assert.equal(task, "a")
        await finish(e.st, e.b, ack, { ...failed("w2", "a", "undo broke"), undo: true })
        r = await e.st.record("w2")
        assert.equal(r.state, "compensation_failed")
        assert.equal(r.tasks[0]!.undo!.state, "failed")
        assert.equal(r.tasks[0]!.undo!.reason, "undo broke")

        const ff = planWF("w3", planTask("w3", "a", e.a), planTask("w3", "b", e.a), planTask("w3", "c", e.a, "a"))
        ff.failFast = true
        await e.st.submit(ff)
        ;({ ack } = await take(e.a))
        await finish(e.st, e.a, ack, failed("w3", "a"))
        assert.equal(await stateOf(e.st, "w3"), "a=failed b=pending c=cancelled")
        assert.equal(await e.st.runnable("w3", "b", false), false, "b stopped by failFast")
      }))
  }

  for (const single of layouts) {
    test(`cancel, with and without compensation (${name(single)})`, () =>
      withWf(single, async (e) => {
        await assert.rejects(e.st.cancel("missing"), WorkflowNotFoundError)
        await assert.rejects(e.st.cancel("bad id"), WorkflowNotFoundError)
        await e.st.submit(planWF("w1", withUndo(planTask("w1", "a", e.a), "w1", e.b), planTask("w1", "b", e.a, "a")))
        await e.st.cancel("w1", true)
        let r = await e.st.record("w1")
        assert.equal(states(r), "a=pending b=cancelled")
        assert.equal(r.undoOnCancel, true)
        assert.equal(r.state, "running")
        assert.equal(await e.st.runnable("w1", "a", false), false, "the queued task is stopped by the cancel")
        await e.st.cancel("w1") // again: nothing
        // The pre-run check finishes it cancelled; no task completed, so no undo
        let { ack } = await take(e.a)
        await finish(e.st, e.a, ack, cancelled("w1", "a", "workflow cancelled"))
        r = await e.st.record("w1")
        assert.equal(r.state, "cancelled")
        assert.ok(r.finishedAt! > 0)
        await assert.rejects(e.st.depResult("w1", "a"), DepFailedError)

        // A completed task with an undo: compensation as the cancel says
        for (const [id, undo, want] of [["u1", true, "compensated"], ["u2", false, "cancelled"]] as const) {
          await e.st.submit(planWF(id, withUndo(planTask(id, "a", e.a), id, e.b), planTask(id, "b", e.a, "a")))
          ;({ ack } = await take(e.a))
          await finish(e.st, e.a, ack, done(id, "a"))
          await e.st.cancel(id, undo)
          ;({ ack } = await take(e.a))
          assert.equal(await e.st.runnable(id, "b", false), false)
          await finish(e.st, e.a, ack, cancelled(id, "b", "workflow cancelled"))
          if (undo) {
            assert.equal((await e.st.record(id)).state, "compensating")
            ;({ ack } = await take(e.b))
            await finish(e.st, e.b, ack, { ...done(id, "a"), undo: true })
          } else {
            assert.equal((await e.st.record(id)).tasks[0]!.undo!.state, "waiting", "the undo is never reached")
            assert.equal(await pending(e.b), 0)
          }
          assert.equal((await e.st.record(id)).state, want, id)
        }
      }))
  }

  test("a completed result over the limit fails the task", () =>
    withWf(
      false,
      async (e) => {
        await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.a, "a")))
        const { ack } = await take(e.a)
        await finish(e.st, e.a, ack, done("w1", "a", `{"big":"0123456789"}`))
        const r = await e.st.record("w1")
        assert.equal(r.tasks[0]!.state, "failed")
        assert.equal(r.tasks[0]!.reason, new ResultTooLargeError().message)
        assert.equal(r.tasks[0]!.resultSize, 0)
        assert.equal(states(r), "a=failed b=cancelled")
      },
      { resultLimit: 8 },
    ))

  // Crash after step 1: the end and its pushes are in the outbox only; recovery pushes them.
  test("crash after the workflow transaction: recovery pushes, the redelivery is skipped", () =>
    withWf(false, async (e) => {
      await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
      await take(e.a)
      const r = await endStep(e.st, e.a, done("w1", "a", "1"))
      assert.notEqual(r.minSeq, 0)
      assert.equal(outbox(e.st), 1)
      assert.equal(await pending(e.b), 0)
      await e.st.recover(0)
      assert.equal(outbox(e.st), 0)
      assert.equal(await pending(e.b), 1)
      // The job is redelivered after the restart, skipped by the pre-run check
      requeue(e.a)
      const { task, ack } = await take(e.a)
      assert.equal(await e.st.runnable("w1", task, false), false)
      await finish(e.st, e.a, ack, cancelled("w1", "a", "workflow cancelled"))
      assert.equal(await stateOf(e.st, "w1"), "a=completed b=pending")
      assert.equal(await pending(e.b), 1)
      assert.equal(await processing(e.a), 0)
    }))

  test("leftover outbox rows are pushed when a store opens", () =>
    withWf(false, async (e) => {
      await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
      await take(e.a)
      await endStep(e.st, e.a, done("w1", "a"))
      e.st.close()
      e.st = newWorkflowStore(e.qs)
      await e.st.opened
      assert.equal(await pending(e.b), 1)
      assert.equal(outbox(e.st), 0)
    }))

  test("the loop pushes rows a writer left, once older than the interval", async () => {
    const old = setRecoverEvery(20)
    try {
      await withWf(false, async (e) => {
        await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
        await take(e.a)
        await endStep(e.st, e.a, done("w1", "a"))
        await eventually("the loop's push", async () => (await pending(e.b)) === 1)
      })
    } finally {
      setRecoverEvery(old)
    }
  })

  // Crash after step 2: a duplicate push of the same job id stores nothing.
  test("crash after the push: a duplicate push stores nothing, the redelivery settles", () =>
    withWf(false, async (e) => {
      await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
      await take(e.a)
      const r = await endStep(e.st, e.a, done("w1", "a"))
      const row = e.st.file.db.prepare(`SELECT job_id, item, priority FROM "__sqliteq_wf_outbox" WHERE workflow_id = ? AND seq >= ?`).get("w1", r.minSeq)!
      assert.deepEqual(await e.st.drain(`workflow_id = ? AND seq >= ?`, "w1", r.minSeq), [e.b.queueId()]) // step 2 done, the crash comes before the ack
      const item = new TextDecoder().decode(row.item as Uint8Array)
      assert.equal(await e.b.pushWorkflow(item, Number(row.priority), row.job_id as string), true, "same workflow item: ok")
      assert.equal(await pending(e.b), 1, "stored once")
      requeue(e.a)
      const { ack } = await take(e.a)
      assert.deepEqual(sorted(await finish(e.st, e.a, ack, cancelled("w1", "a"))), sorted([e.a.queueId(), e.b.queueId()]), "a re-finish names every target")
      assert.equal(await pending(e.b), 1)
      assert.equal(await e.a.len(), 0)
    }))

  // singleFile: the end and the ack are one transaction. A push target this
  // process cannot reach gets an outbox row in that transaction; the loop
  // pushes it once the queue is open.
  test("single file: one transaction; an unreachable queue waits in the outbox", () =>
    withWf(true, async (e) => {
      await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
      assert.equal(outbox(e.st), 0, "every queue reachable: no outbox row")
      const { ack } = await take(e.a)
      await e.b.close()
      const r = await e.st.finishTask(e.a.queueId(), ack, done("w1", "a"))
      assert.deepEqual(r, { pushed: [], ok: true })
      assert.equal(await stateOf(e.st, "w1"), "a=completed b=pending")
      assert.equal(outbox(e.st), 1)
      assert.equal(await processing(e.a), 0, "acknowledged")
      // Opened again, here by a second Queues of the root: the loop pushes the row
      const other = new Queues(e.root, true, 1000, 30_000)
      e.defer(() => other.close())
      const b2 = other.newQueue("b")
      await e.st.recover(0)
      assert.equal(outbox(e.st), 0)
      assert.equal(await pending(b2), 1)
    }))

  for (const single of layouts) {
    test(`finishTask finds a queue opened by another Queues of the scope (${name(single)})`, () =>
      withWf(single, async (e) => {
        const other = new Queues(e.root, single, 1000, 30_000)
        e.defer(() => other.close())
        const c = other.newQueue("c")
        await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "c", c, "a")))
        const { ack } = await take(e.a)
        await finish(e.st, e.a, ack, done("w1", "a"))
        assert.equal(await pending(c), 1)
      }))
  }

  // A plain job cannot hold a wf: job id, and a row that already holds one is not taken for the workflow's push.
  for (const single of layouts) {
    test(`a wf: job id held by a plain job (${name(single)})`, () =>
      withWf(single, async (e) => {
        const plain = JSON.stringify({ id: "wf:w1:a", status: "Created", data: null, enqueued_at: 0 })
        assert.equal(await e.a.enqueue(plain, "wf:w1:a"), false)
        assert.equal(await e.a.enqueue(wfItem("w1", "other", false), "wf:w1:a"), false)
        // A row planted by an older version, before the guard
        e.a.file.db
          .prepare(`INSERT INTO "a" (data, status, ack, created_at, updated_at, job_id) VALUES (?, 'pending', 0, 0, 0, 'wf:w1:a')`)
          .run(new TextEncoder().encode(plain))
        await e.st.submit(planWF("w1", planTask("w1", "a", e.a)))
        assert.equal(outbox(e.st), 1, "the push stays in the outbox")
        assert.equal(await pending(e.a), 1)
        await e.st.recover(0)
        assert.equal(outbox(e.st), 1, "while the job id is held")
      }))
  }

  test("an ended, expired, unswept workflow does not block a submit of its id", () => {
    let clock = Date.now()
    return withWf(
      false,
      async (e) => {
        await e.st.submit(planWF("w2", planTask("w2", "a", e.a)))
        const { ack } = await take(e.a)
        await finish(e.st, e.a, ack, done("w2", "a"))
        clock += 2 * 3_600_000
        await e.st.submit({ ...planWF("w2", planTask("w2", "a", e.a)), hash: "new" })
        assert.equal(await stateOf(e.st, "w2"), "a=pending")
      },
      { retentionMs: 3_600_000, now: () => clock },
    )
  })

  // Purge with no store registered still ends the purged workflow tasks, from
  // the workflow tables on disk; with singleFile in one transaction.
  for (const single of layouts) {
    test(`purge with no store open (${name(single)})`, () =>
      withWf(single, async (e) => {
        const plan = planWF("w1", planTask("w1", "a", e.a), planTask("w1", "z", e.b, "a"))
        plan.tasks[1]!.always = true
        await e.st.submit(plan)
        e.st.close() // unregisters; the tables stay
        await e.a.purge()
        assert.equal(await pending(e.b), 1, "the always task pushed")
        e.st = newWorkflowStore(e.qs)
        assert.equal(await stateOf(e.st, "w1"), "a=cancelled z=pending")
      }))
  }

  test("folder layout: a purge intent a crash left is applied by the recovery", () =>
    withWf(false, async (e) => {
      await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
      await e.st.recordPurge(e.a, [{ wf: "w1", task: "a", undo: false }]) // the crash comes after this
      assert.ok(await write(e.a.file, () => (e.a.purgeIn(), true), false))
      await e.st.recover(0)
      assert.equal(await stateOf(e.st, "w1"), "a=cancelled b=cancelled")
      assert.equal(intents(e.st), 0)
    }))

  for (const single of layouts) {
    test(`ended workflows are swept after the retention, running ones kept (${name(single)})`, () => {
      let clock = Date.now()
      return withWf(
        single,
        async (e) => {
          for (const id of ["ended", "running"]) await e.st.submit(planWF(id, planTask(id, "a", e.a)))
          let { ack } = await take(e.a)
          await finish(e.st, e.a, ack, done("ended", "a", "1"))
          clock += 30 * 60_000
          await e.st.sweep()
          await e.st.record("ended") // kept inside the retention
          clock += 2 * 3_600_000
          await e.st.sweep()
          await assert.rejects(e.st.record("ended"), WorkflowNotFoundError)
          await e.st.record("running")
          assert.equal(Number(e.st.file.db.prepare(`SELECT COUNT(*) AS n FROM "__sqliteq_wf_tasks" WHERE workflow_id = 'ended'`).get()!.n), 0)
          // A finish of a gone workflow settles the job and returns ok
          await e.st.submit(planWF("gone", planTask("gone", "a", e.a)))
          ;({ ack } = await take(e.a))
          e.st.file.db.exec(`DELETE FROM "__sqliteq_wf_workflows" WHERE id = 'gone'`)
          assert.deepEqual(await e.st.finishTask(e.a.queueId(), ack, done("gone", "a")), { pushed: [], ok: true })
          assert.equal(await processing(e.a), 0)
        },
        { retentionMs: 3_600_000, now: () => clock },
      )
    })
  }

  test("listing: newest first then by id, pages, state filter", () => {
    let clock = 1_000_000
    return withWf(
      false,
      async (e) => {
        for (const id of ["b", "a", "c"]) {
          await e.st.submit(planWF(id, planTask(id, "t", e.a)))
          if (id === "a") clock++ // c is newer; a and b share a ms
        }
        const { ack } = await take(e.a)
        await finish(e.st, e.a, ack, done("b", "t"))
        const ids = async (state: WorkflowState | "", off: number, lim: number): Promise<string> => {
          const keys = await e.st.workflowKeys(state, off, lim)
          const recs = await e.st.workflows(state, off, lim)
          assert.deepEqual(
            recs.map((r) => ({ id: r.id, createdAt: r.createdAt })),
            keys,
          )
          return keys.map((k) => k.id).join(",")
        }
        assert.equal(await ids("", 0, 10), "c,a,b")
        assert.equal(await ids("", 1, 1), "a")
        assert.equal(await ids("completed", 0, 10), "b")
        assert.equal(await ids("", 0, 0), "")
        assert.equal(await ids("", -3, -1), "")
      },
      { now: () => clock },
    )
  })

  test("workflowTag: Go's rule, keys folded as encoding/json folds them", () => {
    for (const [what, item, ok] of [
      ["task", `{"id":"wf:w:t","wf":"w","task":"t"}`, true],
      ["undo", `{"id":"wf:w:t:undo","wf":"w","task":"t","undo":true}`, true],
      ["undo false", `{"id":"wf:w:t","wf":"w","task":"t","undo":false}`, true],
      ["undo null", `{"id":"wf:w:t","wf":"w","task":"t","undo":null}`, true],
      ["undo not bool", `{"id":"wf:w:t","wf":"w","task":"t","undo":1}`, false],
      ["plain", `{"id":"x","data":1}`, false],
      ["wrong id", `{"id":"wf:w:u","wf":"w","task":"t"}`, false],
      ["missing :undo", `{"id":"wf:w:t","wf":"w","task":"t","undo":true}`, false],
      ["bad names", `{"id":"wf:w w:t","wf":"w w","task":"t"}`, false],
      ["index", `{"id":"wf:index:t","wf":"index","task":"t"}`, false],
      ["upper WF", `{"id":"wf:w:t","wf":"w","WF":"x","task":"t"}`, false],
      ["upper Task", `{"id":"wf:w:t","wf":"w","Task":"t"}`, false],
      ["dotted I", `{"İd":"x","id":"wf:w:t","wf":"w","task":"t"}`, true],
      ["Id", `{"Id":"wf:w:t","id":"wf:w:t","wf":"w","task":"t"}`, false],
      ["long s", `{"id":"wf:w:t","wf":"w","taſk":"t","task":"t"}`, false],
      ["kelvin", `{"id":"wf:w:t","wf":"w","tasK":"t","task":"t"}`, false],
      ["not object", `[1]`, false],
      ["wf number", `{"id":"wf:w:t","wf":1,"task":"t"}`, false],
    ] as const) {
      assert.equal(workflowTag(item) !== null, ok, what)
    }
  })

  // A cancel mark never drops a valid workflow item, whichever pop takes it;
  // task JSON whose keys differ in case is a plain job.
  for (const single of layouts) {
    test(`a workflow item survives a cancel mark (${name(single)})`, () =>
      withWf(single, async (e) => {
        await e.st.submit(planWF("w1", planTask("w1", "a", e.a)))
        await e.a.cancelJob("wf:w1:a")
        assert.ok(await e.a.dequeue(), "the marked workflow item is handed out")
        // An envelope whose id does not match its tag is a plain job: refused a wf: id
        assert.equal(await e.a.enqueue(`{"id":"wf:w1:x","status":"Created","data":1,"wf":"w1","task":"y"}`, "wf:w1:x"), false)
        assert.equal(await e.a.enqueue(`{"id":"wf:w1:b","status":"Created","data":1,"WF":"w1","wf":"w1","task":"b"}`, "wf:w1:b"), false)
        // A case-variant envelope under a plain id is a plain job: the mark drops it
        assert.equal(await e.a.enqueue(`{"id":"wf:w1:b","status":"Created","data":1,"WF":"w1","wf":"w1","task":"b"}`, ""), true)
        await e.a.cancelJob("wf:w1:b")
        assert.equal(await e.a.dequeue(), null, "dropped as a plain job")
        assert.equal(await e.a.enqueue(wfItem("w1", "c", false), "wf:w1:c"), true, "a matching item is accepted")
        await e.a.cancelJob("wf:w1:c")
        const got = await e.a.dequeueBatchWithAckIds(2)
        assert.equal(got.items.length, 1, "the batch pop hands out the marked workflow item")
      }))
  }

  // A purged workflow task ends cancelled; its workflow goes on and what that releases is pushed after the delete.
  for (const single of layouts) {
    test(`purge ends the purged tasks cancelled (${name(single)})`, () =>
      withWf(single, async (e) => {
        const plan = planWF("w1", planTask("w1", "a", e.a), planTask("w1", "n", e.a, "a"), planTask("w1", "z", e.b, "a"))
        plan.tasks[2]!.always = true
        await e.st.submit(plan)
        await e.a.purge()
        let r = await e.st.record("w1")
        assert.equal(states(r), "a=cancelled n=cancelled z=pending")
        assert.equal(r.tasks[0]!.reason, purgeReason)
        assert.equal(await pending(e.b), 1, "the always task pushed into b")
        assert.equal(await e.a.len(), 0)
        assert.equal(intents(e.st), 0)
        const { task, ack } = await take(e.b)
        await finish(e.st, e.b, ack, done("w1", task))
        assert.equal((await e.st.record("w1")).state, "failed", "a cancelled end before any cancel is a failure")
        await e.b.purge() // nothing of a workflow left: changes nothing
        r = await e.st.record("w1")
        assert.equal(r.state, "failed")
      }))
  }

  // The loop applies a purge intent only once the job row is gone: a purge
  // slower than the tick waits, and an aborted purge whose job then ran leaves the task alone.
  test("a purge intent waits for the delete", () =>
    withWf(false, async (e) => {
      await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
      await e.st.submit(planWF("w2", planTask("w2", "a", e.a)))
      await e.st.recordPurge(e.a, [
        { wf: "w1", task: "a", undo: false },
        { wf: "w2", task: "a", undo: false },
      ])
      await e.st.recover(0) // the delete has not committed
      assert.equal(await stateOf(e.st, "w1"), "a=pending b=waiting")
      assert.equal(intents(e.st), 2)
      // w2's purge aborted and its job ran; w1's delete commits
      e.a.file.db.exec(`DELETE FROM "a" WHERE job_id = 'wf:w1:a'`)
      const { ack } = await take(e.a)
      await finish(e.st, e.a, ack, done("w2", "a"))
      await e.st.recover(0)
      assert.equal(await stateOf(e.st, "w1"), "a=cancelled b=cancelled")
      assert.equal((await e.st.record("w2")).state, "completed")
      assert.equal(intents(e.st), 0)
    }))

  // workflowCounts counts the stored workflows per state, as the listing sees them.
  for (const single of layouts) {
    test(`workflowCounts follows ends, purge and sweep (${name(single)})`, () => {
      let clock = Date.now()
      return withWf(
        single,
        async (e) => {
          const check = async (what: string, want: Partial<Record<WorkflowState, number>>) => {
            const got = await e.st.workflowCounts()
            assert.deepEqual(got, want, what)
            for (const s of ["running", "completed", "failed", "compensating", "compensated", "compensation_failed", "cancelled"] as const) {
              assert.equal((await e.st.workflowKeys(s, 0, 100)).length, got[s] ?? 0, `${what}: ${s}`)
            }
          }
          await check("empty store", {})
          for (const id of ["run", "done", "done2", "fail", "cancel"]) await e.st.submit(planWF(id, planTask(id, "a", e.a)))
          await e.st.submit(planWF("undo", withUndo(planTask("undo", "a", e.a), "undo", e.b), planTask("undo", "z", e.a, "a")))
          await check("submitted", { running: 6 })

          await take(e.a) // run: taken, never finished
          for (const end of [done("done", "a"), done("done2", "a"), failed("fail", "a"), cancelled("cancel", "a"), done("undo", "a"), failed("undo", "z")]) {
            if (end.workflow === "cancel") await e.st.cancel("cancel")
            const { ack } = await take(e.a)
            await finish(e.st, e.a, ack, end)
          }
          await check("ended", { running: 1, completed: 2, failed: 1, cancelled: 1, compensating: 1 })
          const { ack } = await take(e.b)
          await finish(e.st, e.b, ack, { ...done("undo", "a"), undo: true })
          await check("compensated", { running: 1, completed: 2, failed: 1, cancelled: 1, compensated: 1 })
          await e.a.purge() // ends run's task cancelled: the workflow fails
          await check("purged", { completed: 2, failed: 2, cancelled: 1, compensated: 1 })
          await e.st.submit(planWF("late", planTask("late", "a", e.a)))
          clock += 2 * 3_600_000
          await e.st.sweep()
          await check("swept", { running: 1 })

          // the count is an index scan
          const plan = e.st.file.db.prepare(`EXPLAIN QUERY PLAN SELECT state, COUNT(*) FROM "__sqliteq_wf_workflows" GROUP BY state`).all()
          assert.ok(plan.some((r) => String(r.detail).includes("__sqliteq_wf_workflows_state")), JSON.stringify(plan))
        },
        { retentionMs: 3_600_000, now: () => clock },
      )
    })
  }

  // A task record carries when it was pushed, when the pre-run check last
  // let it run and when it ended; so does its undo. A refused or unknown check writes nothing.
  for (const single of layouts) {
    test(`task times (${name(single)})`, () => {
      let clock = 1_000_000
      const tick = () => (clock += 1000)
      return withWf(
        single,
        async (e) => {
          const task = async (wf: string, n: string): Promise<TaskRecord> => (await e.st.record(wf)).tasks.find((t) => t.name === n)!
          const times = (tr: TaskRecord) => [tr.enqueuedAt, tr.startedAt, tr.finishedAt]
          const runnable = async (wf: string, n: string, undo: boolean, want: boolean) => assert.equal(await e.st.runnable(wf, n, undo), want, `${wf}/${n} ${undo}`)

          const t0 = clock
          await e.st.submit(planWF("w", withUndo(planTask("w", "a", e.a), "w", e.b), planTask("w", "b", e.a, "a"), planTask("w", "c", e.a, "b")))
          assert.deepEqual(times(await task("w", "a")), [t0, 0, 0], "root pushed at submit")
          assert.deepEqual(times(await task("w", "b")), [0, 0, 0])
          assert.deepEqual(times((await task("w", "a")).undo!), [0, 0, 0])

          tick()
          await runnable("w", "a", false, true)
          const t1 = tick()
          await runnable("w", "a", false, true)
          await runnable("w", "b", false, false)
          assert.deepEqual(times(await task("w", "a")), [t0, t1, 0], "the last yes wins")
          assert.deepEqual(times(await task("w", "b")), [0, 0, 0], "a refused check stamps nothing")

          const t2 = tick()
          let { ack } = await take(e.a)
          await finish(e.st, e.a, ack, done("w", "a"))
          assert.deepEqual(times(await task("w", "a")), [t0, t1, t2])
          assert.deepEqual(times(await task("w", "b")), [t2, 0, 0], "released by a's end")

          const t3 = tick()
          ;({ ack } = await take(e.a))
          await finish(e.st, e.a, ack, failed("w", "b"))
          assert.deepEqual(times(await task("w", "b")), [t2, 0, t3])
          assert.deepEqual(times(await task("w", "c")), [0, 0, t3], "cancelled while waiting")
          assert.deepEqual(times((await task("w", "a")).undo!), [t3, 0, 0], "undo pushed")

          const t4 = tick()
          await runnable("w", "a", false, false)
          await runnable("w", "a", true, true)
          const t5 = tick()
          ;({ ack } = await take(e.b))
          await finish(e.st, e.b, ack, { ...done("w", "a"), undo: true })
          assert.deepEqual(times((await task("w", "a")).undo!), [t3, t4, t5])
          assert.deepEqual(times(await task("w", "a")), [t0, t1, t2], "the undo leaves the task's own times")

          await e.st.submit(planWF("x", planTask("x", "a", e.a), planTask("x", "b", e.a, "a")))
          const t6 = tick()
          await e.st.cancel("x")
          await runnable("x", "a", false, false)
          assert.deepEqual(times(await task("x", "b")), [0, 0, t6], "cancelled by cancel")
          assert.deepEqual(times(await task("x", "a")), [t5, 0, 0], "queued under a cancel")
          const t7 = tick()
          ;({ ack } = await take(e.a))
          await finish(e.st, e.a, ack, cancelled("x", "a"))
          assert.deepEqual(times(await task("x", "a")), [t5, 0, t7])

          const ff = planWF("f", planTask("f", "a", e.a), planTask("f", "b", e.a), planTask("f", "c", e.a, "b"))
          ff.failFast = true
          await e.st.submit(ff)
          const t8 = tick()
          ;({ ack } = await take(e.a))
          await finish(e.st, e.a, ack, failed("f", "a"))
          assert.deepEqual(times(await task("f", "c")), [0, 0, t8], "dropped by failFast")
          assert.deepEqual(times(await task("f", "b")), [t7, 0, 0], "queued, stopped")

          const rows = () => count(e.st, "__sqliteq_wf_workflows") + count(e.st, "__sqliteq_wf_tasks")
          const before = rows()
          for (const undo of [false, true]) {
            await assert.rejects(e.st.runnable("ghost", "a", undo), WorkflowNotFoundError)
            await runnable("f", "ghost", undo, false)
          }
          assert.equal(rows(), before, "no row made by a check")
        },
        { now: () => clock },
      )
    })
  }

  // Folder layout, workflow file there but no store can open it: purge keeps
  // the jobs. No workflow file, or a single file with no workflow tables: a plain purge.
  test("purge keeps the jobs when the workflow file cannot open", async () => {
    const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-wf-")))
    try {
      const qs = open(dir)
      try {
        const a = qs.newQueue("a")
        await a.enqueue("j1", "")
        await a.enqueue("j2", "")
        const wfPath = join(dir, "__sqliteq_workflows.db")
        writeFileSync(wfPath, "not a database ".repeat(512))
        await assert.rejects(a.purge(), /jobs kept/)
        assert.equal(await a.len(), 2)
        unlinkSync(wfPath)
        await a.purge()
        assert.equal(await a.len(), 0)
      } finally {
        qs.close()
      }
      const one = open(join(dir, "all.db"), { singleFile: true })
      try {
        const a = one.newQueue("a")
        await a.enqueue("j1", "")
        await a.purge()
        assert.equal(await a.len(), 0)
      } finally {
        one.close()
      }
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  // Workflow tables of contract v0.8.0 (no task time columns) open: the
  // columns are added, old rows read 0, the old workflow goes on.
  for (const single of layouts) {
    test(`v0.8.0 workflow tables migrate on open and on a purge (${name(single)})`, async () => {
      for (const via of ["open", "purge"]) {
        const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-wf-")))
        const root = single ? join(dir, "all.db") : dir
        const qs = new Queues(root, single, 1000, 30_000)
        let st: WorkflowStore | undefined
        try {
          const a = qs.newQueue("a")
          const db = new DatabaseSync(single ? root : join(dir, "__sqliteq_workflows.db"))
          db.exec(v08WorkflowTables)
          db.exec(`INSERT INTO "__sqliteq_wf_workflows" (id, hash, state, created_at, fail_fast, undo_on_cancel) VALUES ('old', 'h', 'running', 1000, 0, 0)`)
          const ins = db.prepare(`INSERT INTO "__sqliteq_wf_tasks" (workflow_id, name, ord, state, open, deps, always, queue_id, job_id, item)
			VALUES ('old', ?, ?, ?, ?, ?, 0, ?, ?, ?)`)
          ins.run("a", 0, "completed", 0, "[]", a.queueId(), "wf:old:a", null)
          ins.run("b", 1, "pending", 0, `["a"]`, a.queueId(), "wf:old:b", null)
          ins.run("c", 2, "waiting", 1, `["b"]`, a.queueId(), "wf:old:c", new TextEncoder().encode(wfItem("old", "c", false)))
          db.close()
          assert.equal(await a.enqueue(wfItem("old", "b", false), "wf:old:b"), true)

          if (via === "purge") {
            await a.purge() // no store open: the one opened for the purge migrates the tables
            st = newWorkflowStore(qs)
            const r = await st.record("old")
            assert.equal(states(r), "a=completed b=cancelled c=cancelled")
            assert.equal(r.state, "failed")
            assert.ok(r.tasks[1]!.finishedAt! > 0 && r.tasks[2]!.finishedAt! > 0 && r.tasks[1]!.enqueuedAt === 0)
            continue
          }
          st = newWorkflowStore(qs)
          for (const col of ["enqueued_at", "started_at", "finished_at", "undo_enqueued_at", "undo_started_at", "undo_finished_at"]) {
            assert.ok(st.file.db.prepare(`SELECT 1 FROM pragma_table_info('__sqliteq_wf_tasks') WHERE name = ?`).get(col), col)
          }
          let r = await st.record("old")
          assert.equal(states(r), "a=completed b=pending c=waiting")
          for (const t of r.tasks) assert.deepEqual([t.enqueuedAt, t.startedAt, t.finishedAt], [0, 0, 0], t.name)
          assert.deepEqual(await st.workflowCounts(), { running: 1 })
          st.close()
          st = newWorkflowStore(qs) // reopened: nothing to add
          assert.equal(await st.runnable("old", "b", false), true)
          const { ack } = await take(a)
          await finish(st, a, ack, done("old", "b"))
          r = await st.record("old")
          assert.equal(states(r), "a=completed b=completed c=pending")
          const [ta, tb, tc] = r.tasks
          assert.deepEqual([ta!.enqueuedAt, ta!.startedAt, ta!.finishedAt], [0, 0, 0])
          assert.ok(tb!.enqueuedAt === 0 && tb!.startedAt! > 0 && tb!.finishedAt! > 0 && tc!.enqueuedAt! > 0)
          assert.equal(await pending(a), 1)
        } finally {
          st?.close()
          qs.close()
          rmSync(dir, { recursive: true, force: true })
        }
      }
    })
  }

  // Closed and reopened: the workflow goes on from the files.
  for (const single of layouts) {
    test(`reopen: a workflow goes on after the store and queues reopen (${name(single)})`, async () => {
      const dir = realpathSync(mkdtempSync(join(tmpdir(), "sqliteq-wf-")))
      const root = single ? join(dir, "all.db") : dir
      try {
        let qs = new Queues(root, single, 1000, 30_000)
        let a = qs.newQueue("a")
        let st = newWorkflowStore(qs)
        await st.submit(planWF("w", planTask("w", "x", a), planTask("w", "y", a, "x")))
        const { ack } = await take(a)
        await finish(st, a, ack, done("w", "x", `"r"`))
        st.close()
        qs.close()

        qs = new Queues(root, single, 1000, 30_000)
        a = qs.newQueue("a")
        st = newWorkflowStore(qs)
        try {
          assert.equal(await st.depResult("w", "x"), `"r"`)
          const { task, ack: ack2 } = await take(a)
          assert.equal(task, "y")
          await finish(st, a, ack2, done("w", "y"))
          assert.equal((await st.record("w")).state, "completed")
        } finally {
          st.close()
          qs.close()
        }
      } finally {
        rmSync(dir, { recursive: true, force: true })
      }
    })
  }
})

describe("workflows with VarMQ workers", () => {
  // End to end: a Workflow of the core bound to sqliteq queues and this store, tasks run by real workers.
  for (const single of layouts) {
    test(`a workflow runs to completion with results passed on (${name(single)})`, () =>
      withWf(single, async (e) => {
        const order: string[] = []
        const wa = new Worker<number>(() => void order.push("a"))
        const wb = new Worker<number>(async (j) => {
          const ctx = TaskContext.from(j)!
          order.push(`b:${await ctx.result<number>("c")}`)
        })
        const { ResultWorker } = await import("@goptics/varmq")
        const wc = new ResultWorker<number, number>((j) => j.data * 10)
        e.defer(() => (wa.stop(), wb.stop(), wc.stop()))
        const qa = wa.withQueue(e.a)
        const qb = wb.withQueue(e.b)
        const qc = wc.withQueue(e.p)

        const wf = new Workflow(e.st, { id: "w1" })
        const ta = wf.add("a", qa, 1)
        const tc = wf.add("c", qc, 4).after(ta)
        wf.add("b", qb, 2).after(tc)
        await wf.submit()
        const r = await wf.wait({ signal: AbortSignal.timeout(10_000) })
        assert.equal(r.state, "completed")
        assert.deepEqual(order, ["a", "b:40"])
        assert.equal(outbox(e.st), 0)
        assert.deepEqual([await e.a.len(), await e.b.len(), await e.p.len()], [0, 0, 0])
      }))
  }

  test("a failing task runs the undos of the completed ones (folder)", () =>
    withWf(false, async (e) => {
      const ran: string[] = []
      const wa = new Worker<string>((j) => void ran.push(j.data))
      const { ErrWorker } = await import("@goptics/varmq")
      const wb = new ErrWorker<string>((j) => (ran.push(j.data), new Error("boom")))
      e.defer(() => (wa.stop(), wb.stop()))
      const qa = wa.withQueue(e.a)
      const qb = wb.withQueue(e.b)
      const wf = new Workflow(e.st, { id: "saga" })
      const pay = wf.add("pay", qa, "pay").undo(qa, "refund")
      wf.add("ship", qb, "ship").after(pay)
      await wf.submit()
      const r = await wf.wait({ signal: AbortSignal.timeout(10_000) })
      assert.equal(r.state, "compensated")
      assert.equal(r.tasks[1]!.reason, "boom")
      assert.deepEqual(ran, ["pay", "ship", "refund"])
    }))
})

// A child of the current runtime; the script reads $DIR, $MOD (this package) and $CORE (@goptics/varmq).
function child(script: string, env: Record<string, string>) {
  const p = spawn(process.execPath, ["-e", script], { env: { ...process.env, NODE_NO_WARNINGS: "1", ...env }, stdio: ["pipe", "pipe", "inherit"] })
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
  let gone = false
  const exited = new Promise<number | null>((r) =>
    p.on("exit", (c) => {
      gone = true
      waiting.splice(0).forEach((w) => w())
      r(c)
    }),
  )
  return {
    p,
    exited,
    async line(): Promise<string> {
      while (lines.length === 0) {
        if (gone) throw new Error(`child exited with ${p.exitCode ?? p.signalCode} before a line`)
        await new Promise<void>((r) => waiting.push(r))
      }
      return lines.shift()!
    },
  }
}

const src = (f: string) => pathToFileURL(join(import.meta.dirname, "..", "src", f)).href
const core = () => import.meta.resolve("@goptics/varmq")

describe("another process", () => {
  test("workers in a child process run a workflow this process submitted", () =>
    withWf(false, async (e) => {
      const c = child(
        `(async () => {
  const { Queues, newWorkflowStore } = await import(process.env.MOD)
  const { Worker } = await import(process.env.CORE)
  const qs = new Queues(process.env.DIR, false, 1000, 30000)
  const st = newWorkflowStore(qs)
  for (const n of ["a", "b"]) new Worker((j) => console.log("ran " + j.data)).withQueue(qs.newQueue(n))
  console.log("ready")
  process.stdin.on("end", () => { st.close(); qs.close(); process.exit(0) })
  process.stdin.resume()
})()`,
        { DIR: e.dir, MOD: src("index.js"), CORE: core() },
      )
      e.defer(() => c.p.kill("SIGKILL"))
      assert.equal(await c.line(), "ready")
      const wf = new Workflow(e.st, { id: "x" })
      // The parent's facades only produce: no worker here takes the jobs
      const { ProducerQueue } = await import("@goptics/varmq")
      const pa = new ProducerQueue<number>(e.a)
      const pb = new ProducerQueue<number>(e.b)
      const t1 = wf.add("one", pa, 1)
      wf.add("two", pb, 2).after(t1)
      await wf.submit()
      const r = await wf.wait({ signal: AbortSignal.timeout(15_000) })
      assert.equal(r.state, "completed")
      assert.deepEqual([await c.line(), await c.line()], ["ran 1", "ran 2"])
      c.p.stdin!.end()
      assert.equal(await c.exited, 0)
    }))

  // A child claims the root, runs finish steps up to a point, and is killed
  // there. This process recovers: pushes leftovers, gets the dead owner's
  // row back, and the pre-run check skips the redelivered job.
  for (const [point, steps] of [
    ["after the workflow transaction", "1"],
    ["after the push", "2"],
    ["after the ack", "3"],
  ] as const) {
    test(`killed ${point}: recovery finishes the step's work once`, () =>
      withWf(
        false,
        async (e) => {
          await e.st.submit(planWF("w1", planTask("w1", "a", e.a), planTask("w1", "b", e.b, "a")))
          const c = child(
            `(async () => {
  const { Queues, newWorkflowStore } = await import(process.env.MOD)
  const { write } = await import(process.env.FILE)
  const qs = new Queues(process.env.DIR, false, 1000, 1000)
  const a = qs.newQueue("a"), b = qs.newQueue("b")
  const st = newWorkflowStore(qs)
  await st.opened
  const it = await a.dequeue()
  const end = { workflow: "w1", task: "a", outcome: "completed", result: "1" }
  if (process.env.STEPS === "3") await st.finishTask(a.queueId(), it.ackId, end)
  else {
    let r
    await write(st.file, () => ((r = st.endIn(a.queueId(), end)), true), false)
    if (process.env.STEPS === "2") await st.drain("workflow_id = ? AND seq >= ?", "w1", r.minSeq)
  }
  console.log("done")
  process.stdin.resume() // alive until killed
})()`,
            { DIR: e.dir, MOD: src("index.js"), FILE: src("file.js"), STEPS: steps },
          )
          e.defer(() => c.p.kill("SIGKILL"))
          assert.equal(await c.line(), "done")
          c.p.kill("SIGKILL")
          await c.exited

          assert.equal(await stateOf(e.st, "w1"), "a=completed b=pending")
          await e.st.recover(0)
          assert.equal(outbox(e.st), 0)
          assert.equal(await pending(e.b), 1, "b pushed once")
          if (steps === "3") {
            assert.equal(await processing(e.a), 0, "acked by the child")
            return
          }
          assert.equal(await processing(e.a), 1, "the dead owner's row")
          await eventually("the dead owner's row back", async () => (await pending(e.a)) === 1, 15_000)
          const { ack } = await take(e.a)
          assert.equal(await e.st.runnable("w1", "a", false), false, "the redelivery is skipped")
          await finish(e.st, e.a, ack, cancelled("w1", "a", "workflow cancelled"))
          assert.equal(await stateOf(e.st, "w1"), "a=completed b=pending")
          assert.equal(await e.st.depResult("w1", "a"), "1")
          assert.equal(await e.a.len(), 0)
          assert.equal(await pending(e.b), 1)
        },
        {},
        1000,
      ))
  }
})

const v08WorkflowTables = `
	CREATE TABLE "__sqliteq_wf_workflows" (
		id TEXT PRIMARY KEY,
		hash TEXT NOT NULL,
		state TEXT NOT NULL,
		created_at INTEGER NOT NULL,
		finished_at INTEGER,
		fail_fast INTEGER NOT NULL,
		undo_on_cancel INTEGER NOT NULL,
		failed INTEGER NOT NULL DEFAULT 0,
		cancelled INTEGER NOT NULL DEFAULT 0
	);
	CREATE INDEX "__sqliteq_wf_workflows_created" ON "__sqliteq_wf_workflows" (created_at DESC, id);
	CREATE INDEX "__sqliteq_wf_workflows_finished" ON "__sqliteq_wf_workflows" (finished_at) WHERE finished_at IS NOT NULL;
	CREATE TABLE "__sqliteq_wf_tasks" (
		workflow_id TEXT NOT NULL,
		name TEXT NOT NULL,
		ord INTEGER NOT NULL,
		state TEXT NOT NULL,
		reason TEXT NOT NULL DEFAULT '',
		result BLOB,
		open INTEGER NOT NULL DEFAULT 0,
		deps TEXT NOT NULL,
		always INTEGER NOT NULL,
		queue_id TEXT NOT NULL,
		job_id TEXT NOT NULL,
		priority INTEGER NOT NULL DEFAULT 0,
		item BLOB,
		has_undo INTEGER NOT NULL DEFAULT 0,
		undo_queue_id TEXT NOT NULL DEFAULT '',
		undo_job_id TEXT NOT NULL DEFAULT '',
		undo_item BLOB,
		undo_state TEXT NOT NULL DEFAULT '',
		undo_open INTEGER NOT NULL DEFAULT 0,
		undo_reason TEXT NOT NULL DEFAULT '',
		PRIMARY KEY (workflow_id, name)
	) WITHOUT ROWID;
	CREATE TABLE "__sqliteq_wf_outbox" (
		seq INTEGER PRIMARY KEY AUTOINCREMENT,
		workflow_id TEXT NOT NULL,
		queue_id TEXT NOT NULL,
		job_id TEXT NOT NULL,
		item BLOB NOT NULL,
		priority INTEGER NOT NULL DEFAULT 0,
		created_at INTEGER NOT NULL
	);
	CREATE TABLE "__sqliteq_wf_purged" (
		seq INTEGER PRIMARY KEY AUTOINCREMENT,
		queue_id TEXT NOT NULL,
		workflow_id TEXT NOT NULL,
		task TEXT NOT NULL,
		undo INTEGER NOT NULL,
		created_at INTEGER NOT NULL
	);
	CREATE INDEX "__sqliteq_wf_outbox_workflow" ON "__sqliteq_wf_outbox" (workflow_id);
`
