package dps;

import java.util.Locale;

/** Outcome of one task, written as one line of the results file. */
public final class Result {
    private final int taskId;
    private final String worker;
    private final boolean ok;
    private final int attempts;
    private final String detail;

    private Result(int taskId, String worker, boolean ok, int attempts, String detail) {
        this.taskId = taskId;
        this.worker = worker;
        this.ok = ok;
        this.attempts = attempts;
        this.detail = detail;
    }

    public static Result success(Task t, String worker, int count, long sum, int min, int max) {
        String detail = String.format(Locale.ROOT, "values=%d sum=%d min=%d max=%d avg=%.2f",
                count, sum, min, max, (double) sum / count);
        return new Result(t.getId(), worker, true, t.getAttempts(), detail);
    }

    public static Result failure(Task t, String worker, String error) {
        return new Result(t.getId(), worker, false, t.getAttempts(), "error=\"" + error + "\"");
    }

    public int getTaskId() { return taskId; }
    public String getWorker() { return worker; }
    public boolean isOk() { return ok; }

    public String toLine() {
        return String.format("task=%02d worker=%s status=%s attempts=%d %s",
                taskId, worker, ok ? "OK" : "FAILED", attempts, detail);
    }
}
