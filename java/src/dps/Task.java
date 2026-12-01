package dps;

/**
 * One unit of work: a batch of comma-separated integer readings to summarize.
 * A task is held by exactly one worker at a time, so its attempt counter
 * needs no extra synchronization.
 */
public final class Task {
    private final int id;
    private final String payload;
    private int attempts;

    public Task(int id, String payload) {
        this.id = id;
        this.payload = payload;
    }

    public int getId() { return id; }
    public String getPayload() { return payload; }
    public int getAttempts() { return attempts; }
    public int nextAttempt() { return ++attempts; }

    @Override
    public String toString() {
        return String.format("task %02d", id);
    }
}
