package dps;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.logging.FileHandler;
import java.util.logging.Formatter;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.StreamHandler;

/** Sends java.util.logging output to the console and to a log file, one line per event. */
final class LogSetup {
    private LogSetup() { }

    static void configure(Path logFile) {
        Logger root = Logger.getLogger("");
        for (Handler h : root.getHandlers()) {
            root.removeHandler(h);
        }
        Formatter formatter = new LineFormatter();
        StreamHandler console = new StreamHandler(System.out, formatter) {
            @Override
            public synchronized void publish(LogRecord record) {
                super.publish(record);
                flush(); // show each line immediately
            }
        };
        root.addHandler(console);

        try {
            Path parent = logFile.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            FileHandler file = new FileHandler(logFile.toString(), false);
            file.setFormatter(formatter);
            root.addHandler(file);
        } catch (IOException e) {
            root.warning("log file " + logFile + " unavailable, console only: " + e.getMessage());
        }
    }

    /** Format: 10:15:02.123 INFO  [worker-2] message */
    private static final class LineFormatter extends Formatter {
        private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

        @Override
        public String format(LogRecord r) {
            String time = LocalTime.ofInstant(r.getInstant(), ZoneId.systemDefault()).format(TIME);
            return String.format("%s %-5s [%s] %s%n", time, label(r.getLevel()),
                    Thread.currentThread().getName(), formatMessage(r));
        }

        private static String label(Level level) {
            if (level.intValue() >= Level.SEVERE.intValue()) return "ERROR";
            if (level.intValue() >= Level.WARNING.intValue()) return "WARN";
            return "INFO";
        }
    }
}
