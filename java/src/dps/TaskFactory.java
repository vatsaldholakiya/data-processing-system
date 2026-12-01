package dps;

import java.util.ArrayList;
import java.util.List;

/**
 * Builds a deterministic set of tasks so the Java and Go versions process
 * identical data. A few tasks are deliberately faulty to exercise error handling:
 *   id % 9 == 0  -> malformed number in the payload (permanent failure)
 *   id % 11 == 0 -> empty batch (permanent failure)
 *   id % 7 == 0  -> succeeds, but its first attempt hits a simulated timeout (retried)
 */
public final class TaskFactory {
    private TaskFactory() { }

    public static List<Task> generate(int count) {
        List<Task> tasks = new ArrayList<>();
        for (int id = 1; id <= count; id++) {
            tasks.add(new Task(id, payloadFor(id)));
        }
        return tasks;
    }

    private static String payloadFor(int id) {
        if (id % 9 == 0) {
            return "17,x9,4";
        }
        if (id % 11 == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int k = 0; k < 5; k++) {
            if (k > 0) sb.append(',');
            sb.append((id * 37 + k * 53) % 100);
        }
        return sb.toString();
    }

    public static boolean isFlaky(int id) {
        return id % 7 == 0;
    }
}
