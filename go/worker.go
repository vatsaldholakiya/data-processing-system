package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const maxAttempts = 3

// worker pulls tasks until the queue is closed and empty (or the run is cancelled),
// processes each one and sends the result to the collector. Deferred calls run on
// every exit path, so the WaitGroup is always released and the exit is always logged.
func worker(ctx context.Context, name string, q *TaskQueue, results chan<- Result,
	handled *int, wg *sync.WaitGroup) {
	defer wg.Done()
	logger.Info(name, "started")
	defer func() { logger.Info(name, "completed, handled %d", *handled) }()

	for {
		task, err := q.GetTask(ctx)
		if errors.Is(err, ErrQueueEmpty) {
			logger.Info(name, "queue closed and empty; finishing")
			return
		}
		if err != nil {
			logger.Warn(name, "stopping early: %v", err)
			return
		}

		res, err := processWithRetry(ctx, name, task)
		if err != nil {
			logger.Warn(name, "stopping early: %v (task %02d not recorded)", err, task.ID)
			return
		}
		results <- res
		*handled++
	}
}

// processWithRetry retries retryable failures with a growing backoff. A permanent
// failure becomes a FAILED result (nil error); only cancellation returns an error.
func processWithRetry(ctx context.Context, name string, t Task) (Result, error) {
	for attempt := 1; ; attempt++ {
		res, err := safeProcess(ctx, t, attempt, name)
		if err == nil {
			logger.Info(name, "task %02d OK (attempt %d)", t.ID, attempt)
			return res, nil
		}

		var perr *ProcessingError
		if !errors.As(err, &perr) {
			return Result{}, err // context cancelled or deadline exceeded
		}
		if perr.Retryable && attempt < maxAttempts {
			backoff := time.Duration(100*attempt) * time.Millisecond
			logger.Warn(name, "task %02d attempt %d failed: %v; retrying in %v", t.ID, attempt, perr, backoff)
			select {
			case <-time.After(backoff):
				continue
			case <-ctx.Done():
				return Result{}, ctx.Err()
			}
		}

		logger.Error(name, "task %02d FAILED: %v", t.ID, perr)
		return Result{TaskID: t.ID, Worker: name, OK: false, Attempts: attempt,
			Detail: fmt.Sprintf("error=%q", perr.Msg)}, nil
	}
}

// safeProcess turns a panic inside processTask into an ordinary error, so one bad
// task cannot crash the worker (or the whole program).
func safeProcess(ctx context.Context, t Task, attempt int, name string) (res Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &ProcessingError{Msg: fmt.Sprintf("recovered from panic: %v", r)}
		}
	}()
	return processTask(ctx, t, attempt, name)
}
