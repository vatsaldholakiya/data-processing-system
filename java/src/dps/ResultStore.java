package dps;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Logger;

/**
 * Shared output resource: an in-memory results list plus a results file.
 *
 * Every public method is synchronized on this object, so only one worker at a
 * time can append to the list or write to the file. A task id that has already
 * been recorded is rejected, which guards against redundant entries.
 */
public class ResultStore implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(ResultStore.class.getName());

    private final Path path;
    private final BufferedWriter writer;
    private final List<Result> results = new ArrayList<>();
    private final Set<Integer> recordedIds = new HashSet<>();
    private int duplicates;
    private boolean writeFailed;

    private ResultStore(Path path, BufferedWriter writer) {
        this.path = path;
        this.writer = writer;
    }

    /** Opens (or truncates) the results file. Fails fast with IOException before any worker starts. */
    public static ResultStore open(Path path) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8);
        return new ResultStore(path, writer);
    }

    /** Records one result. Returns false if this task id was already recorded. */
    public synchronized boolean record(Result result) {
        if (!recordedIds.add(result.getTaskId())) {
            duplicates++;
            LOG.warning(String.format("duplicate result for task %02d rejected", result.getTaskId()));
            return false;
        }
        results.add(result);
        if (!writeFailed) {
            try {
                writer.write(result.toLine());
                writer.newLine();
            } catch (IOException e) {
                writeFailed = true; // keep collecting in memory; report the failure once
                LOG.severe("write to " + path + " failed, keeping results in memory only: " + e.getMessage());
            }
        }
        return true;
    }

    public synchronized List<Result> snapshot() { return new ArrayList<>(results); }
    public synchronized Set<Integer> recordedIds() { return new HashSet<>(recordedIds); }
    public synchronized int duplicates() { return duplicates; }
    public synchronized boolean writeFailed() { return writeFailed; }
    public Path path() { return path; }

    /** Flushes and closes the file; called automatically by try-with-resources. */
    @Override
    public synchronized void close() throws IOException {
        writer.close();
    }
}
