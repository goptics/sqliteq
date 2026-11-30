package sqliteq_test

import (
	"errors"
	"fmt"
	"log"

	"github.com/goptics/sqliteq"
	"github.com/goptics/varmq/contract"
)

func process(any) error { return nil }

// Claim up to len(items) jobs per statement until the queue is empty.
func ExampleQueue_DequeueBatchWithAckIds() {
	qs, err := sqliteq.New("data")
	if err != nil {
		log.Fatal(err)
	}
	defer qs.Close()
	q, _ := qs.NewQueue("jobs")

	items := make([]any, 8)
	ackIDs := make([]string, 8)
	for {
		n, remaining, err := q.DequeueBatchWithAckIds(items, ackIDs)
		for i := range n {
			if err := process(items[i]); err != nil {
				q.Reject(ackIDs[i], err.Error())
			} else {
				q.Acknowledge(ackIDs[i])
			}
		}
		if err != nil || remaining == 0 {
			break
		}
	}
}

// Watch how a job with an ID ends, from any process on the file.
func ExampleQueue_WatchOutcome() {
	qs, _ := sqliteq.New("data")
	defer qs.Close()
	q, _ := qs.NewQueue("jobs")

	q.EnqueueOnce([]byte(`{"total":0}`), "job-42")

	cancel := q.WatchOutcome("job-42", func(o contract.JobOutcome) {
		fmt.Println(o.State, o.Error, string(o.Result))
	})
	defer cancel()

	_, _, ackID := q.DequeueWithAckId()
	q.AcknowledgeResult(ackID, []byte(`{"total":42}`)) // result must be JSON
}

// Cancel a job: a waiting one is dropped, a running one is told to stop.
func ExampleQueue_CancelJob() {
	qs, _ := sqliteq.New("data")
	defer qs.Close()
	q, _ := qs.NewQueue("jobs")

	stop := q.OnCancel(func(jobID string) {
		fmt.Println("stop", jobID) // stop the running job, then AcknowledgeCancelled
	})
	defer stop()

	if err := q.CancelJob("job-42"); errors.Is(err, contract.ErrJobEnded) {
		fmt.Println("already ended")
	}
}
