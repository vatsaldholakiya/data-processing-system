package main

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
)

// ResultWriter owns the results file and the in-memory results map.
// Only the Collect goroutine touches them while the run is active, so no lock
// is needed: workers hand results over a channel instead of sharing memory.
type ResultWriter struct {
	path       string
	file       *os.File
	buf        *bufio.Writer
	recorded   map[int]Result
	duplicates int
	writeErr   error
	closed     bool
}

// OpenResultWriter creates (or truncates) the results file before any worker starts.
func OpenResultWriter(path string) (*ResultWriter, error) {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create output directory: %w", err)
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("open results file: %w", err)
	}
	return &ResultWriter{path: path, file: f, buf: bufio.NewWriter(f), recorded: make(map[int]Result)}, nil
}

// Collect records results until the channel is closed, then closes done.
// A task id that was already recorded is rejected, guarding against redundant entries.
func (rw *ResultWriter) Collect(in <-chan Result, done chan<- struct{}) {
	defer close(done)
	for r := range in {
		if _, dup := rw.recorded[r.TaskID]; dup {
			rw.duplicates++
			logger.Warn("collector", "duplicate result for task %02d rejected", r.TaskID)
			continue
		}
		rw.recorded[r.TaskID] = r
		if rw.writeErr != nil {
			continue // keep collecting in memory after a write failure
		}
		if _, err := rw.buf.WriteString(r.Line() + "\n"); err != nil {
			rw.writeErr = err
			logger.Error("collector", "write to %s failed, keeping results in memory only: %v", rw.path, err)
		}
	}
}

// Close flushes buffered lines and closes the file. It is safe to call twice,
// so main can both defer it and call it explicitly to check the error.
func (rw *ResultWriter) Close() error {
	if rw.closed {
		return nil
	}
	rw.closed = true
	flushErr := rw.buf.Flush()
	closeErr := rw.file.Close()
	if flushErr != nil {
		rw.writeErr = flushErr
		return fmt.Errorf("flush %s: %w", rw.path, flushErr)
	}
	if closeErr != nil {
		rw.writeErr = closeErr
		return fmt.Errorf("close %s: %w", rw.path, closeErr)
	}
	return nil
}
