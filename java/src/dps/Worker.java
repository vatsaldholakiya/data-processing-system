package dps;

import java.util.concurrent.Callable;
import java.util.logging.Logger;

/**
 * A worker pulls tasks from the shared queue until the queue is closed and empty,
 * processes each one, and records the result. It returns how many tasks it handled.
 */
public class Worker implements Callable<Integer> {
    private static final Logger LOG = Logger.getLogger(Worker.class.getName());
    static final int MAX_ATTEMPTS = 3;

    private final SharedTaskQueue queue;
    private final ResultStore store;

    public Worker(SharedTaskQueue queue, ResultStore store) {
        this.queue = queue;
        this.store = store;
    }

    @Override
    public Integer call() {
        String name = Thread.currentThread().getName();
        int handled = 0;
        LOG.info("started");
        try {
            while (true) {
                Task task = queue.getTask();          // blocks until a task arrives or the queue closes
                Result result = processWithRetry(task, name);
                store.record(result);
                handled++;
            }
        } catch (QueueClosedException e) {
            LOG.info("queue closed and empty; finishing");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();       // restore the flag for the executor
            LOG.warning("interrupted; stopping early");
        } catch (RuntimeException e) {
            LOG.severe("unexpected error, worker stopping: " + e);
        } finally {
            LOG.info("completed, handled " + handled);
        }
        return handled;
    }

    private Result processWithRetry(Task task, String name) throws InterruptedException {
        while (true) {
            int attempt = task.nextAttempt();
            try {
                Result result = TaskProcessor.process(task, name);
                LOG.info(task + " OK (attempt " + attempt + ")");
                return result;
            } catch (TaskProcessingException e) {
                if (e.isRetryable() && attempt < MAX_ATTEMPTS) {
                    long backoff = 100L * attempt;
                    LOG.warning(task + " attempt " + attempt + " failed: " + e.getMessage()
                            + "; retrying in " + backoff + " ms");
                    Thread.sleep(backoff);
                } else {
                    LOG.severe(task + " FAILED: " + e.getMessage());
                    return Result.failure(task, name, e.getMessage());
                }
            }
        }
    }
}
