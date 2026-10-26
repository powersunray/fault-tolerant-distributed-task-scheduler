package vn.edu.hcmut.distsys.scheduler.worker;

import org.junit.jupiter.api.Test;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class WorkerLivenessTest {
    @Test
    void transitionsAtExactBoundariesAndHeartbeatRestoresHealth() {
        var ticks = new AtomicLong();
        var clock = Clock.fixed(Instant.parse("2026-10-17T00:00:00Z"), ZoneOffset.UTC);
        var registry = new WorkerRegistry(new WorkerLivenessConfig(100, 200, 10), clock, ticks::get);
        var original = registry.register("worker", "localhost", 50061);
        assertEquals(clock.instant(), original.lastSeenAt());
        ticks.set(TimeUnit.MILLISECONDS.toNanos(99));
        assertEquals(1, registry.listHealthyWorkers().size());
        ticks.set(TimeUnit.MILLISECONDS.toNanos(100));
        assertEquals(WorkerStatus.SUSPECTED, registry.findById("worker").orElseThrow().status());
        assertTrue(registry.listHealthyWorkers().isEmpty());
        ticks.set(TimeUnit.MILLISECONDS.toNanos(200));
        assertEquals(WorkerStatus.UNAVAILABLE, registry.findById("worker").orElseThrow().status());
        assertEquals(WorkerStatus.HEALTHY, original.status());
        assertTrue(registry.heartbeat("worker"));
        assertEquals(WorkerStatus.HEALTHY, registry.findById("worker").orElseThrow().status());
        ticks.set(TimeUnit.MILLISECONDS.toNanos(299));
        assertEquals(1, registry.listHealthyWorkers().size());
        assertFalse(registry.heartbeat("unknown"));
        assertEquals(1, registry.listWorkers().size());
    }

    @Test
    void reregistrationResetsTimeoutAndAddressWithoutDuplicating() {
        var ticks = new AtomicLong();
        var registry = new WorkerRegistry(new WorkerLivenessConfig(100, 200, 10), Clock.systemUTC(), ticks::get);
        registry.register("worker", "old", 50061);
        ticks.set(TimeUnit.SECONDS.toNanos(5));
        registry.refreshLiveness();
        registry.register("worker", "new", 50062);
        assertEquals(1, registry.listHealthyWorkers().size());
        assertEquals("new", registry.findById("worker").orElseThrow().host());
        assertEquals(50062, registry.findById("worker").orElseThrow().port());
    }

    @Test
    void validatesLivenessConfiguration() {
        assertEquals(new WorkerLivenessConfig(100, 200, 10), WorkerLivenessConfig.from(Map.of(
                "WORKER_SUSPECT_TIMEOUT_MS", "100", "WORKER_FAILURE_TIMEOUT_MS", "200", "WORKER_LIVENESS_CHECK_MS", "10")));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLivenessConfig(0, 200, 10));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLivenessConfig(100, 100, 10));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLivenessConfig(100, 200, 101));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLivenessConfig(100, 86400001, 10));
    }
}
