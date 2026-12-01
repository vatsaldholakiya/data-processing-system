package dps;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * Entry point. The main thread produces tasks into the shared queue while a
 * fixed pool of workers consumes them. Usage:
 *   java -cp out dps.DataProcessingSystem [--workers N] [--tasks N] [--output FILE] [--timeout-ms MS]
 */
public final class DataProcessingSystem {
    private static final Logger LOG = Logger.getLogger(DataProcessingSystem.class.getName());
    private static final long PRODUCER_GAP_MS = 25;

    private DataProcessingSystem() { }

    public static void main(String[] args) {
        Config cfg;
        try {
            cfg = Config.parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.err.println(Config.USAGE);
            System.exit(64);
            return;
        }
        LogSetup.configure(Paths.get("logs", "java-run.log"));
        System.exit(run(cfg));
    }

    static int run(Config cfg) {
        long start = System.nanoTime();
        LOG.info(String.format("Data Processing System (Java) | workers=%d tasks=%d output=%s timeout=%dms",
                cfg.workers, cfg.tasks, cfg.output, cfg.timeoutMs));

        ResultStore store;
        try {
            store = ResultStore.open(cfg.output);
        } catch (IOException e) {
            LOG.severe("cannot open output file '" + cfg.output + "': " + e);
            LOG.severe("no workers started; exiting with code 1");
            return 1;
        }

        List<Task> tasks = TaskFactory.generate(cfg.tasks);
        SharedTaskQueue queue = new SharedTaskQueue();
        ExecutorService pool = Executors.newFixedThreadPool(cfg.workers, new WorkerThreadFactory());
        int handled = 0;

        try (store) {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < cfg.workers; i++) {
                futures.add(pool.submit(new Worker(queue, store)));
            }
            for (Task task : tasks) {                     // the main thread is the producer
                queue.addTask(task);
                Thread.sleep(PRODUCER_GAP_MS);
            }
            queue.close();
            LOG.info("producer queued " + tasks.size() + " tasks; queue closed");

            pool.shutdown();                              // accept no new work; let workers drain the queue
            long remaining = cfg.timeoutMs - elapsedMillis(start);
            if (!pool.awaitTermination(Math.max(remaining, 0), TimeUnit.MILLISECONDS)) {
                LOG.warning("timeout of " + cfg.timeoutMs + " ms reached; interrupting workers");
                pool.shutdownNow();                       // interrupts workers blocked in sleep() or await()
                pool.awaitTermination(2, TimeUnit.SECONDS);
            }
            for (Future<Integer> f : futures) {
                try {
                    handled += f.get();
                } catch (ExecutionException e) {
                    LOG.severe("worker failed: " + e.getCause());
                }
            }
        } catch (IOException e) {
            LOG.severe("could not flush or close '" + cfg.output + "': " + e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.severe("main thread interrupted; shutting down");
        } finally {
            pool.shutdownNow();                           // no-op after a clean finish; no thread outlives main
        }
        return printSummary(tasks, store, handled, start);
    }

    private static int printSummary(List<Task> tasks, ResultStore store, int handled, long start) {
        Set<Integer> recorded = store.recordedIds();
        Set<Integer> missing = new TreeSet<>();
        for (Task t : tasks) {
            if (!recorded.contains(t.getId())) missing.add(t.getId());
        }
        Set<Integer> failed = new TreeSet<>();
        Map<String, Integer> perWorker = new TreeMap<>();
        int ok = 0;
        for (Result r : store.snapshot()) {
            if (r.isOk()) ok++; else failed.add(r.getTaskId());
            perWorker.merge(r.getWorker(), 1, Integer::sum);
        }

        System.out.println();
        System.out.println("========== Summary (Java) ==========");
        System.out.printf("Tasks submitted   : %d%n", tasks.size());
        System.out.printf("Succeeded         : %d%n", ok);
        System.out.printf("Failed            : %d%s%n", failed.size(), ids(failed));
        System.out.printf("Not processed     : %d%s%n", missing.size(), ids(missing));
        System.out.printf("Duplicates        : %d%n", store.duplicates());
        System.out.printf("Handled by worker : %s (total %d)%n", perWorker, handled);
        System.out.printf("Elapsed           : %.2f s%n", elapsedMillis(start) / 1000.0);
        System.out.printf("Results file      : %s%n", store.path());

        boolean clean = missing.isEmpty() && store.duplicates() == 0 && !store.writeFailed();
        System.out.println(clean
                ? "Check: every task recorded exactly once"
                : "Check: run incomplete (see warnings above)");
        return clean ? 0 : 2;
    }

    private static String ids(Set<Integer> ids) {
        if (ids.isEmpty()) return "";
        StringBuilder sb = new StringBuilder(" [");
        for (int id : ids) {
            if (sb.length() > 2) sb.append(", ");
            sb.append(String.format("%02d", id));
        }
        return sb.append(']').toString();
    }

    private static long elapsedMillis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    /** Names pool threads worker-1, worker-2, ... so the logs show who did what. */
    private static final class WorkerThreadFactory implements ThreadFactory {
        private final AtomicInteger next = new AtomicInteger(1);

        @Override
        public Thread newThread(Runnable r) {
            return new Thread(r, "worker-" + next.getAndIncrement());
        }
    }

    /** Command-line options with defaults. */
    static final class Config {
        static final String USAGE =
                "usage: java -cp out dps.DataProcessingSystem [--workers N] [--tasks N] [--output FILE] [--timeout-ms MS]";
        int workers = 3;
        int tasks = 12;
        Path output = Paths.get("output", "java-results.txt");
        long timeoutMs = 10_000;

        static Config parse(String[] args) {
            Config c = new Config();
            for (int i = 0; i < args.length; i++) {
                String flag = args[i];
                if (flag.equals("--help") || flag.equals("-h")) {
                    throw new IllegalArgumentException("help requested");
                }
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("missing value for " + flag);
                }
                String value = args[++i];
                switch (flag) {
                    case "--workers": c.workers = positive(flag, value); break;
                    case "--tasks": c.tasks = positive(flag, value); break;
                    case "--output": c.output = Paths.get(value); break;
                    case "--timeout-ms": c.timeoutMs = positive(flag, value); break;
                    default: throw new IllegalArgumentException("unknown option " + flag);
                }
            }
            return c;
        }

        private static int positive(String flag, String value) {
            try {
                int n = Integer.parseInt(value);
                if (n <= 0) throw new NumberFormatException();
                return n;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(flag + " needs a positive whole number, got '" + value + "'");
            }
        }
    }
}
