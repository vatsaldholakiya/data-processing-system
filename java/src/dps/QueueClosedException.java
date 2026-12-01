package dps;

/** Thrown by getTask() when the queue is closed and empty: the signal for a worker to stop. */
public class QueueClosedException extends Exception {
    private static final long serialVersionUID = 1L;

    public QueueClosedException(String message) {
        super(message);
    }
}
