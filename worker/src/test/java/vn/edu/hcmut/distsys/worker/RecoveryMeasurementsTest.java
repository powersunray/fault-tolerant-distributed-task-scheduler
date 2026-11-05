package vn.edu.hcmut.distsys.worker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class RecoveryMeasurementsTest {
    @TempDir Path temporary;
    @Test void recordsMonotonicMillisecondsAndAppendsOneCsvHeader() throws Exception {
        var ticks = new AtomicLong(100);
        Path file = temporary.resolve("metrics.csv");
        var measurements = new RecoveryMeasurements(file, "run-1", ticks::get);
        long started = measurements.start();
        ticks.addAndGet(TimeUnit.MILLISECONDS.toNanos(123));
        measurements.record("leader-failure", "leader_kill_to_completion_ms", started, "node-1", "node-2", "worker,1", 1);
        measurements.record("leader-failure", "leader_kill_to_completion_ms", started, "node-1", "node-2", "worker,1", 1);
        var lines = Files.readAllLines(file);
        assertEquals(3, lines.size());
        assertEquals(RecoveryMeasurements.HEADER.strip(), lines.getFirst());
        assertEquals("leader-failure,run-1,leader_kill_to_completion_ms,123,node-1,node-2,\"worker,1\",1", lines.get(1));
    }
    @Test void refusesNegativeElapsedTimeRatherThanInventingAValue() {
        var ticks = new AtomicLong(100);
        var measurements = new RecoveryMeasurements(temporary.resolve("metrics.csv"), "run", ticks::get);
        long started = measurements.start(); ticks.set(99);
        assertThrows(IllegalArgumentException.class,
                () -> measurements.record("scenario", "metric", started, "", "", "", 1));
    }
}
