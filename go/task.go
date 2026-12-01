package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Task is one unit of work: a batch of comma-separated integer readings to summarize.
type Task struct {
	ID      int
	Payload string
}

// Result is the outcome of one task, written as one line of the results file.
type Result struct {
	TaskID   int
	Worker   string
	OK       bool
	Attempts int
	Detail   string
}

// Line formats the result exactly like the Java version does.
func (r Result) Line() string {
	status := "OK"
	if !r.OK {
		status = "FAILED"
	}
	return fmt.Sprintf("task=%02d worker=%s status=%s attempts=%d %s",
		r.TaskID, r.Worker, status, r.Attempts, r.Detail)
}

// ProcessingError describes why a task failed. Retryable failures may succeed later.
type ProcessingError struct {
	Msg       string
	Retryable bool
	Err       error
}

func (e *ProcessingError) Error() string { return e.Msg }
func (e *ProcessingError) Unwrap() error { return e.Err }

// GenerateTasks builds the same deterministic task set as the Java version:
//
//	id % 9 == 0  -> malformed number in the payload (permanent failure)
//	id % 11 == 0 -> empty batch (permanent failure)
//	id % 7 == 0  -> succeeds, but its first attempt hits a simulated timeout (retried)
func GenerateTasks(count int) []Task {
	tasks := make([]Task, 0, count)
	for id := 1; id <= count; id++ {
		tasks = append(tasks, Task{ID: id, Payload: payloadFor(id)})
	}
	return tasks
}

func payloadFor(id int) string {
	switch {
	case id%9 == 0:
		return "17,x9,4"
	case id%11 == 0:
		return ""
	}
	values := make([]string, 5)
	for k := range values {
		values[k] = strconv.Itoa((id*37 + k*53) % 100)
	}
	return strings.Join(values, ",")
}

func isFlaky(id int) bool { return id%7 == 0 }

// processTask is the simulated computation: wait 150-300 ms, then parse and summarize.
// It returns ctx.Err() if the run is cancelled while the task is in progress.
func processTask(ctx context.Context, t Task, attempt int, worker string) (Result, error) {
	timer := time.NewTimer(time.Duration(150+(t.ID%4)*50) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}

	if isFlaky(t.ID) && attempt == 1 {
		return Result{}, &ProcessingError{Msg: "simulated upstream timeout", Retryable: true}
	}
	if t.Payload == "" {
		return Result{}, &ProcessingError{Msg: "empty data batch"}
	}

	parts := strings.Split(t.Payload, ",")
	sum, minV, maxV := 0, 0, 0
	for i, p := range parts {
		v, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil {
			return Result{}, &ProcessingError{Msg: fmt.Sprintf("malformed value '%s'", p), Err: err}
		}
		if i == 0 || v < minV {
			minV = v
		}
		if i == 0 || v > maxV {
			maxV = v
		}
		sum += v
	}
	detail := fmt.Sprintf("values=%d sum=%d min=%d max=%d avg=%.2f",
		len(parts), sum, minV, maxV, float64(sum)/float64(len(parts)))
	return Result{TaskID: t.ID, Worker: worker, OK: true, Attempts: attempt, Detail: detail}, nil
}
