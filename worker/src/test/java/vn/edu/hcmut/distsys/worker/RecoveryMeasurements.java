package vn.edu.hcmut.distsys.worker;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Poll-observed elapsed durations; generated CSV is evidence, not a performance assertion. */
final class RecoveryMeasurements {
    static final String HEADER = "scenario,run,metric,value_ms,old_leader,new_leader,worker,attempt\n";
    private final Path output;
    private final String run;
    private final LongSupplier clock;

    RecoveryMeasurements() {
        this(Path.of(System.getProperty("nam06.metrics.path", "target/nam06-recovery-metrics.csv")),
                System.getProperty("nam06.run.id", UUID.randomUUID().toString()), System::nanoTime);
    }

    RecoveryMeasurements(Path output, String run, LongSupplier clock) {
        this.output = output;
        this.run = run;
        this.clock = clock;
    }

    long start() { return clock.getAsLong(); }

    void record(String scenario, String metric, long started, String oldLeader, String newLeader, String worker, int attempt) {
        long elapsed = clock.getAsLong() - started;
        if (elapsed < 0) throw new IllegalArgumentException("Measurement clock moved backwards");
        String row = String.join(",", List.of(scenario, run, metric,
                Long.toString(TimeUnit.NANOSECONDS.toMillis(elapsed)), oldLeader, newLeader, worker,
                Integer.toString(attempt)).stream().map(RecoveryMeasurements::csv).toList()) + "\n";
        append(output, row);
        System.out.print("RECOVERY_METRIC " + row);
    }

    private static synchronized void append(Path path, String row) {
        try {
            Path parent = path.toAbsolutePath().getParent();
            Files.createDirectories(parent);
            boolean header = !Files.exists(path) || Files.size(path) == 0;
            Files.writeString(path, (header ? HEADER : "") + row, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    private static String csv(String value) {
        return value.chars().anyMatch(c -> c == ',' || c == '"' || c == '\n' || c == '\r')
                ? "\"" + value.replace("\"", "\"\"") + "\"" : value;
    }
}
