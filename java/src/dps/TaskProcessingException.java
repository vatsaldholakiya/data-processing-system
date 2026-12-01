package dps;

/** Raised when a task cannot be processed. Retryable failures may succeed on a later attempt. */
public class TaskProcessingException extends Exception {
    private static final long serialVersionUID = 1L;
    private final boolean retryable;

    public TaskProcessingException(String message, boolean retryable, Throwable cause) {
        super(message, cause);
        this.retryable = retryable;
    }

    public boolean isRetryable() { return retryable; }
}
