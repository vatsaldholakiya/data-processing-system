package main

import (
	"context"
	"errors"
	"sync"
)

// ErrQueueClosed is returned by AddTask after Close has been called.
var ErrQueueClosed = errors.New("queue is closed")

// ErrQueueEmpty is returned by GetTask once the queue is closed and drained:
// the signal for a worker to stop.
var ErrQueueEmpty = errors.New("queue is closed and empty")

// TaskQueue is a concurrency-safe FIFO queue backed by a buffered channel.
// The channel does the hand-off between goroutines; the RWMutex only makes
// sure no AddTask can send on the channel after Close has closed it, which
// would otherwise panic.
type TaskQueue struct {
	tasks  chan Task
	mu     sync.RWMutex
	closed bool
}

// NewTaskQueue creates a queue that buffers up to capacity tasks.
func NewTaskQueue(capacity int) *TaskQueue {
	return &TaskQueue{tasks: make(chan Task, capacity)}
}

// AddTask queues a task, waiting if the buffer is full. It gives up with
// ctx.Err() if the run is cancelled first.
func (q *TaskQueue) AddTask(ctx context.Context, t Task) error {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return ErrQueueClosed
	}
	select {
	case q.tasks <- t:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetTask returns the next task, waiting while the queue is empty.
// It returns ErrQueueEmpty when the queue is closed and drained,
// or ctx.Err() if the run is cancelled first.
func (q *TaskQueue) GetTask(ctx context.Context) (Task, error) {
	select {
	case t, ok := <-q.tasks:
		if !ok {
			return Task{}, ErrQueueEmpty
		}
		return t, nil
	case <-ctx.Done():
		return Task{}, ctx.Err()
	}
}

// Close marks the end of input. Tasks already queued can still be read;
// closing the channel wakes every waiting worker. Safe to call more than once.
func (q *TaskQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.tasks)
	}
}
