package dps;

/** The simulated computation: parse a batch of readings and summarize it. */
public final class TaskProcessor {
    private TaskProcessor() { }

    /** Simulated work time: 150-300 ms depending on the task id. */
    static long delayMillis(int taskId) {
        return 150 + (taskId % 4) * 50L;
    }

    public static Result process(Task task, String worker)
            throws TaskProcessingException, InterruptedException {
        Thread.sleep(delayMillis(task.getId())); // InterruptedException propagates to the worker

        if (TaskFactory.isFlaky(task.getId()) && task.getAttempts() == 1) {
            throw new TaskProcessingException("simulated upstream timeout", true, null);
        }
        String payload = task.getPayload();
        if (payload == null || payload.isEmpty()) {
            throw new TaskProcessingException("empty data batch", false, null);
        }

        String[] parts = payload.split(",");
        long sum = 0;
        int min = Integer.MAX_VALUE;
        int max = Integer.MIN_VALUE;
        for (String part : parts) {
            int value;
            try {
                value = Integer.parseInt(part.trim());
            } catch (NumberFormatException e) {
                throw new TaskProcessingException("malformed value '" + part + "'", false, e);
            }
            sum += value;
            min = Math.min(min, value);
            max = Math.max(max, value);
        }
        return Result.success(task, worker, parts.length, sum, min, max);
    }
}
