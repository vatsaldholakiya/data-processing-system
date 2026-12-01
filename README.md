# Data Processing System (Java and Go)

A multi-worker data processing system written twice: once in Java with locks and an
`ExecutorService`, once in Go with goroutines and channels. A producer fills a shared
task queue, a pool of workers processes the tasks in parallel with a simulated delay,
and the results go to a shared results store and an output file. Course project for
MSCS 632 (Advanced Programming Languages).

Each task is a batch of comma-separated readings; a worker parses the batch and
reports its count, sum, min, max and average. Both versions use the same
deterministic task set, so they produce the same results.

## What it demonstrates

| Requirement | Java | Go |
| --- | --- | --- |
| Shared queue with `addTask` / `getTask` | `SharedTaskQueue`: `ReentrantLock` + `Condition` | `TaskQueue`: buffered channel + `RWMutex` guard |
| Worker management | `Executors.newFixedThreadPool`, `Callable<Integer>` | goroutines + `sync.WaitGroup` |
| Shared output resource | `ResultStore`: `synchronized` methods, file via `BufferedWriter` | `ResultWriter`: one collector goroutine owns the file |
| Safe termination | `queue.close()`, `shutdown()`, `awaitTermination()`, `shutdownNow()` | `queue.Close()`, `wg.Wait()`, `close(results)`, `context.WithTimeout` |
| No missed or duplicate entries | Duplicate ids rejected; summary lists missing ids | Same |
| Error handling | `try`/`catch` for `QueueClosedException`, `InterruptedException`, `IOException`, `TaskProcessingException` | Returned `error` values, `errors.Is`/`errors.As`, `defer`, `recover` |
| Logging | `java.util.logging` to console and `logs/java-run.log` | `log` to console and `logs/go-run.log` |

Extras: retry with backoff for transient failures, a run timeout, a final check that
every task was recorded exactly once, and identical output formats in both languages.

## Fault injection (built into the task set)

| Task ids | Fault | Outcome |
| --- | --- | --- |
| multiples of 7 | first attempt hits a simulated upstream timeout | retried, then OK |
| multiples of 9 | malformed value `x9` in the batch | FAILED, logged as an error |
| multiples of 11 | empty batch | FAILED, logged as an error |

## Run it

Needs Java 11+ and Go 1.20+. A GitHub Codespace already has both.

```bash
# Java
cd java
javac -d out src/dps/*.java
java -cp out dps.DataProcessingSystem

# Go
cd go
go build -o dps .
./dps
```

Options (same in both): `--workers N` (default 3), `--tasks N` (default 12),
`--output FILE`, `--timeout-ms MS` (default 10000).

Error-handling demos:

```bash
# File I/O error: the output path is a directory, so the file cannot be opened
java -cp out dps.DataProcessingSystem --output /tmp
./dps --output /tmp

# Timeout: workers are interrupted (Java) or cancelled (Go) and exit cleanly
java -cp out dps.DataProcessingSystem --timeout-ms 600
./dps --timeout-ms 600

# Go race detector: no data races reported
go run -race .
```

Exit codes: `0` all tasks recorded once, `1` output file could not be opened,
`2` run incomplete (timeout, duplicates or a write failure), `64` bad arguments.

## Layout

```
java/src/dps/
  DataProcessingSystem.java  entry point, producer, pool, shutdown, summary
  SharedTaskQueue.java       lock-based queue (addTask / getTask / close)
  Worker.java                worker loop, retry, exception handling
  ResultStore.java           synchronized results list + results file
  TaskProcessor.java         simulated work (delay, parse, summarize)
  Task.java, Result.java, TaskFactory.java, LogSetup.java,
  QueueClosedException.java, TaskProcessingException.java
go/
  main.go                    entry point, producer, WaitGroup, shutdown, summary, logging
  queue.go                   channel-based queue (AddTask / GetTask / Close)
  worker.go                  worker loop, retry, panic recovery
  results.go                 collector goroutine + results file
  task.go                    task set, simulated work, error type
```
