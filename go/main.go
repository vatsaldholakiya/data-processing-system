// Command dataprocessing runs the multi-worker Data Processing System in Go.
//
//	go run . [--workers N] [--tasks N] [--output FILE] [--timeout-ms MS]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const producerGap = 25 * time.Millisecond

func main() {
	os.Exit(run()) // run returns first, so its deferred cleanup always executes
}

func run() int {
	workers := flag.Int("workers", 3, "number of worker goroutines")
	numTasks := flag.Int("tasks", 12, "number of tasks to generate")
	output := flag.String("output", filepath.Join("output", "go-results.txt"), "results file")
	timeoutMs := flag.Int("timeout-ms", 10000, "stop workers after this many milliseconds")
	flag.Parse()
	if *workers <= 0 || *numTasks <= 0 || *timeoutMs <= 0 {
		fmt.Fprintln(os.Stderr, "error: --workers, --tasks and --timeout-ms must be positive")
		flag.Usage()
		return 64
	}

	closeLog := setupLogging(filepath.Join("logs", "go-run.log"))
	defer closeLog()

	start := time.Now()
	logger.Info("main", "Data Processing System (Go) | workers=%d tasks=%d output=%s timeout=%dms",
		*workers, *numTasks, *output, *timeoutMs)

	rw, err := OpenResultWriter(*output)
	if err != nil {
		logger.Error("main", "cannot open output file '%s': %v", *output, err)
		logger.Error("main", "no workers started; exiting with code 1")
		return 1
	}
	defer rw.Close() // safety net; the explicit Close below reports errors

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutMs)*time.Millisecond)
	defer cancel()
	go func() {
		<-ctx.Done()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			logger.Warn("main", "timeout of %d ms reached; cancelling workers", *timeoutMs)
		}
	}()

	tasks := GenerateTasks(*numTasks)
	queue := NewTaskQueue(4)                 // small buffer: the producer waits if workers fall behind
	results := make(chan Result, len(tasks)) // room for every result, so workers never block on send
	collectorDone := make(chan struct{})
	go rw.Collect(results, collectorDone)

	var wg sync.WaitGroup
	handled := make([]int, *workers) // each worker writes only its own slot
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go worker(ctx, fmt.Sprintf("worker-%d", i+1), queue, results, &handled[i], &wg)
	}

	queued := 0
	for _, t := range tasks { // the main goroutine is the producer
		if err := queue.AddTask(ctx, t); err != nil {
			logger.Warn("main", "producer stopped after %d tasks: %v", queued, err)
			break
		}
		queued++
		time.Sleep(producerGap)
	}
	queue.Close()
	logger.Info("main", "producer queued %d tasks; queue closed", queued)

	wg.Wait()       // 1. every worker has returned
	close(results)  // 2. no sender is left, so closing is safe
	<-collectorDone // 3. the collector has drained the channel

	if err := rw.Close(); err != nil {
		logger.Error("main", "could not flush or close '%s': %v", *output, err)
	}
	return printSummary(tasks, rw, handled, start)
}

func printSummary(tasks []Task, rw *ResultWriter, handled []int, start time.Time) int {
	var failed, missing []int
	ok := 0
	perWorker := map[string]int{}
	for _, t := range tasks {
		r, found := rw.recorded[t.ID]
		switch {
		case !found:
			missing = append(missing, t.ID)
		case r.OK:
			ok++
		default:
			failed = append(failed, t.ID)
		}
		if found {
			perWorker[r.Worker]++
		}
	}
	total := 0
	for _, n := range handled {
		total += n
	}

	fmt.Println()
	fmt.Println("========== Summary (Go) ==========")
	fmt.Printf("Tasks submitted   : %d\n", len(tasks))
	fmt.Printf("Succeeded         : %d\n", ok)
	fmt.Printf("Failed            : %d%s\n", len(failed), idList(failed))
	fmt.Printf("Not processed     : %d%s\n", len(missing), idList(missing))
	fmt.Printf("Duplicates        : %d\n", rw.duplicates)
	fmt.Printf("Handled by worker : %s (total %d)\n", workerList(perWorker), total)
	fmt.Printf("Elapsed           : %.2f s\n", time.Since(start).Seconds())
	fmt.Printf("Results file      : %s\n", rw.path)

	if len(missing) == 0 && rw.duplicates == 0 && rw.writeErr == nil {
		fmt.Println("Check: every task recorded exactly once")
		return 0
	}
	fmt.Println("Check: run incomplete (see warnings above)")
	return 2
}

func idList(ids []int) string {
	if len(ids) == 0 {
		return ""
	}
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprintf("%02d", id)
	}
	return " [" + strings.Join(parts, ", ") + "]"
}

func workerList(m map[string]int) string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = fmt.Sprintf("%s=%d", name, m[name])
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// ---- logging -------------------------------------------------------------

// Logger writes "10:15:02.123 INFO  [worker-2] message" lines. The standard
// log.Logger serializes writes internally, so goroutines can share it safely.
type Logger struct{ out *log.Logger }

var logger = &Logger{out: log.New(os.Stdout, "", 0)}

func (l *Logger) write(level, who, format string, args ...any) {
	l.out.Printf("%s %-5s [%s] %s", time.Now().Format("15:04:05.000"), level, who, fmt.Sprintf(format, args...))
}
func (l *Logger) Info(who, format string, args ...any)  { l.write("INFO", who, format, args...) }
func (l *Logger) Warn(who, format string, args ...any)  { l.write("WARN", who, format, args...) }
func (l *Logger) Error(who, format string, args ...any) { l.write("ERROR", who, format, args...) }

// setupLogging mirrors log lines to a file. If the file cannot be opened the
// program keeps going with console logging only. The returned func closes the file.
func setupLogging(path string) func() {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		logger.Warn("main", "log file %s unavailable, console only: %v", path, err)
		return func() {}
	}
	f, err := os.Create(path)
	if err != nil {
		logger.Warn("main", "log file %s unavailable, console only: %v", path, err)
		return func() {}
	}
	logger.out.SetOutput(io.MultiWriter(os.Stdout, f))
	return func() { f.Close() }
}
