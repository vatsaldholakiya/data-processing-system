package dps;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe FIFO queue shared by the producer and all workers.
 *
 * One ReentrantLock guards the deque and the closed flag. Workers wait on the
 * notEmpty condition, which releases the lock while waiting, so a waiting worker
 * never blocks the producer. The lock is always released in a finally block and
 * no other lock is taken while it is held, which rules out lock-ordering deadlocks.
 */
public class SharedTaskQueue {
    private final Deque<Task> tasks = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock(true); // fair: waiting workers served in order
    private final Condition notEmpty = lock.newCondition();
    private boolean closed;

    /** Adds a task and wakes one waiting worker. */
    public void addTask(Task task) {
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("queue is closed; cannot add " + task);
            }
            tasks.addLast(task);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes and returns the next task, waiting while the queue is empty.
     *
     * @throws QueueClosedException when the queue is closed and has no tasks left
     * @throws InterruptedException when the worker is interrupted while waiting
     */
    public Task getTask() throws QueueClosedException, InterruptedException {
        lock.lockInterruptibly();
        try {
            while (tasks.isEmpty()) {
                if (closed) {
                    throw new QueueClosedException("queue is closed and empty");
                }
                notEmpty.await();
            }
            return tasks.pollFirst();
        } finally {
            lock.unlock();
        }
    }

    /** Marks the end of input and wakes every waiting worker so each can exit. */
    public void close() {
        lock.lock();
        try {
            closed = true;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
