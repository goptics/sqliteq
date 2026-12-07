// Helper for the Go<->TypeScript interop tests (typescript/tests/interop.test.ts).
// Not part of the library: a nested module, built by the test.
//
//	interop schema   <layout> <path>
//	interop serve    <layout> <path> <heartbeat>
//	interop workflow <layout> <path> <prefix> <n> <total>
//
// layout is "folder" or "single". serve reads one command per line on stdin
// and writes one reply line "r <json>" per command; asynchronous events are
// "e <json>" lines. The first reply is "r \"ready\"".
package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goptics/sqliteq"
	"github.com/goptics/varmq/contract"
	_ "github.com/mattn/go-sqlite3"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "interop:", err)
		os.Exit(1)
	}
}

func openStore(layout, path string, opts ...sqliteq.StoreOption) sqliteq.Queues {
	if layout == "single" {
		opts = append(opts, sqliteq.WithSingleFile())
	}
	qs, err := sqliteq.New(path, opts...)
	must(err)
	return qs
}

func main() {
	if len(os.Args) < 4 {
		must(fmt.Errorf("usage: interop schema|serve|workflow <layout> <path> ..."))
	}
	layout, path, rest := os.Args[2], os.Args[3], os.Args[4:]
	switch os.Args[1] {
	case "schema":
		schema(layout, path)
	case "serve":
		hb, err := time.ParseDuration(rest[0])
		must(err)
		serve(layout, path, hb)
	case "workflow":
		n, _ := strconv.Atoi(rest[1])
		total, _ := strconv.Atoi(rest[2])
		workflow(layout, path, rest[0], n, total)
	default:
		must(fmt.Errorf("unknown subcommand %q", os.Args[1]))
	}
}

// schema creates a FIFO queue "Tasks", a priority queue "prio" and the
// workflow store, then prints sqlite_master of every database file as JSON.
func schema(layout, path string) {
	qs := openStore(layout, path)
	_, err := qs.NewQueue("Tasks")
	must(err)
	_, err = qs.NewPriorityQueue("prio")
	must(err)
	st, err := sqliteq.NewWorkflowStore(qs)
	must(err)
	st.Close()
	must(qs.Close())

	files := []string{path}
	if layout == "folder" {
		files, err = filepath.Glob(filepath.Join(path, "*.db"))
		must(err)
	}
	out := map[string][]string{}
	for _, f := range files {
		db, err := sql.Open("sqlite3", "file:"+f+"?mode=ro")
		must(err)
		rows, err := db.Query("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name")
		must(err)
		var lines []string
		for rows.Next() {
			var t, n, s string
			must(rows.Scan(&t, &n, &s))
			lines = append(lines, t+" "+n+" "+s)
		}
		must(rows.Err())
		rows.Close()
		db.Close()
		out[filepath.Base(f)] = lines
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}

type queue struct {
	*sqliteq.Queue
	pq *sqliteq.PriorityQueue
}

var (
	outMu sync.Mutex
	idRe  = regexp.MustCompile(`"id":"([^"]*)"`)
)

func emit(kind string, v any) {
	b, _ := json.Marshal(v)
	outMu.Lock()
	fmt.Printf("%s %s\n", kind, b)
	outMu.Unlock()
}

func okOrErr(err error) string {
	if err != nil {
		return err.Error()
	}
	return "ok"
}

func envelope(id string) []byte {
	return []byte(fmt.Sprintf(`{"id":%q,"status":"Created","data":%q,"enqueued_at":1700000000000}`, id, id))
}

func idOf(v any) string {
	if m := idRe.FindSubmatch(v.([]byte)); m != nil {
		return string(m[1])
	}
	return ""
}

func serve(layout, path string, hb time.Duration) {
	qs := openStore(layout, path, sqliteq.WithHeartbeatTimeout(hb))
	queues := map[string]queue{}
	ctx := context.Background()
	emit("r", "ready")
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		cmd, args := f[0], f[1:]
		if cmd == "close" {
			must(qs.Close())
			emit("r", true)
			return
		}
		if cmd == "open" { // open <name> fifo|prio keep|remove
			opt := sqliteq.WithRemoveOnComplete(args[2] == "remove")
			if args[1] == "prio" {
				pq, err := qs.NewPriorityQueue(args[0], opt)
				must(err)
				queues[args[0]] = queue{pq.Queue, pq}
			} else {
				q, err := qs.NewQueue(args[0], opt)
				must(err)
				queues[args[0]] = queue{Queue: q}
			}
			emit("r", true)
			continue
		}
		q := queues[args[0]]
		args = args[1:]
		switch cmd {
		case "enqueue": // enqueue <q> <id> [priority]
			if q.pq != nil {
				p, _ := strconv.Atoi(args[1])
				emit("r", q.pq.EnqueueOnce(envelope(args[0]), p, args[0]))
			} else {
				emit("r", q.EnqueueOnce(envelope(args[0]), args[0]))
			}
		case "dequeue": // dequeue <q> <n>: claim n, keep them
			n, _ := strconv.Atoi(args[0])
			got := []map[string]string{}
			for i := 0; i < n; i++ {
				v, ok, ack := q.DequeueWithAckId()
				if !ok {
					break
				}
				got = append(got, map[string]string{"id": idOf(v), "ack": ack, "payload": string(v.([]byte))})
			}
			emit("r", got)
		case "drain": // drain <q> ack|result: claim and end every item in turn
			ids := []string{}
			for {
				v, ok, ack := q.DequeueWithAckId()
				if !ok {
					break
				}
				if args[0] == "result" {
					q.AcknowledgeResult(ack, []byte(`{"by":"go"}`))
				} else {
					q.Acknowledge(ack)
				}
				ids = append(ids, idOf(v))
			}
			emit("r", ids)
		case "ack":
			emit("r", q.Acknowledge(args[0]))
		case "result": // result <q> <ack> <json>
			emit("r", q.AcknowledgeResult(args[0], []byte(strings.Join(args[1:], " "))))
		case "reject": // reject <q> <ack> <reason>
			emit("r", q.Reject(args[0], strings.Join(args[1:], " ")))
		case "cancelled": // cancelled <q> <ack>
			emit("r", q.AcknowledgeCancelled(args[0], "cancelled by test"))
		case "pause":
			emit("r", okOrErr(q.Pause()))
		case "resume":
			emit("r", okOrErr(q.Resume()))
		case "paused":
			emit("r", q.Paused())
		case "len":
			emit("r", q.Len())
		case "cancel":
			emit("r", okOrErr(q.CancelJob(args[0])))
		case "watch": // watch <q> <id>: event per outcome
			q.WatchOutcome(args[0], func(o contract.JobOutcome) { emit("e", o) })
			emit("r", true)
		case "oncancel": // event per cancel mark of a running job
			q.OnCancel(func(id string) { emit("e", map[string]string{"cancel": id}) })
			emit("r", true)
		case "stats":
			st, err := q.QueueStats(ctx)
			must(err)
			emit("r", st)
		case "jobs": // jobs <q> <state> <offset> <limit>
			off, _ := strconv.Atoi(args[1])
			lim, _ := strconv.Atoi(args[2])
			js, err := q.Jobs(ctx, contract.JobState(args[0]), off, lim)
			must(err)
			if js == nil {
				js = []contract.JobRecord{}
			}
			emit("r", js)
		default:
			must(fmt.Errorf("unknown command %q", cmd))
		}
	}
	qs.Close()
}

func wfItem(wf, task string) []byte {
	return []byte(`{"id":"wf:` + wf + `:` + task + `","status":"Created","data":1,"enqueued_at":0,"wf":"` + wf + `","task":"` + task + `"}`)
}

// workflow submits n workflows <prefix>0.. over queues qa and qb (a->b->c->d,
// a and c on qa, b and d on qb), runs the tasks of qb, and stops when total
// workflows of the file are completed. Prints "submitted", then "finished <done> <refused>".
func workflow(layout, path, prefix string, n, total int) {
	qs := openStore(layout, path)
	qa, err := qs.NewQueue("qa")
	must(err)
	qb, err := qs.NewQueue("qb")
	must(err)
	st, err := sqliteq.NewWorkflowStore(qs)
	must(err)
	ctx := context.Background()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%s%d", prefix, i)
		t := func(name string, q *sqliteq.Queue, deps ...string) contract.TaskPlan {
			return contract.TaskPlan{Name: name, JobID: "wf:" + id + ":" + name, QueueID: q.QueueID(), Queue: q, Deps: deps, Item: wfItem(id, name)}
		}
		must(st.Submit(ctx, contract.WorkflowPlan{ID: id, Hash: "h", Tasks: []contract.TaskPlan{t("a", qa), t("b", qb, "a"), t("c", qa, "b"), t("d", qb, "c")}}))
	}
	fmt.Println("submitted")
	done, bad := 0, 0
	for end := time.Now().Add(40 * time.Second); time.Now().Before(end); {
		v, ok, ack := qb.DequeueWithAckId()
		if !ok {
			if c, _ := st.WorkflowCounts(ctx); c[contract.WorkflowState("completed")] == int64(total) {
				break
			}
			time.Sleep(5 * time.Millisecond)
			continue
		}
		var env struct{ WF, Task string }
		json.Unmarshal(v.([]byte), &env)
		if _, ok := st.FinishTask(qb.QueueID(), ack, contract.TaskEnd{Workflow: env.WF, Task: env.Task, Outcome: contract.Outcome("completed"), Result: []byte(`{"by":"go"}`)}); ok {
			done++
		} else {
			bad++
		}
	}
	fmt.Printf("finished %d %d\n", done, bad)
	st.Close()
	qs.Close()
}
