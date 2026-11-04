package vn.edu.hcmut.distsys.worker;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class WorkerConfigTest {
    @Test
    void parsesOrderedClusterEndpointsAndRejectsAmbiguousLegacyConfiguration() {
        var config = WorkerConfig.from(new String[0], Map.of("SCHEDULER_ADDRESSES",
                " node-b@host-b:50052 , node-a@host-a:50051 "));
        assertEquals(java.util.List.of("node-b", "node-a"), config.schedulers().stream().map(e -> e.id()).toList());
        assertEquals(3, WorkerConfig.from(new String[0], Map.of()).schedulers().size());
        for (String invalid : java.util.List.of("", " ", "a@host:1,", "a@host:0", "a@host:1,a@other:2")) {
            assertThrows(IllegalArgumentException.class,
                    () -> WorkerConfig.from(new String[0], Map.of("SCHEDULER_ADDRESSES", invalid)));
        }
        for (String legacy : java.util.List.of("SCHEDULER_HOST", "SCHEDULER_PORT")) {
            assertThrows(IllegalArgumentException.class, () -> WorkerConfig.from(new String[0],
                    Map.of("SCHEDULER_ADDRESSES", "a@host:1", legacy, "ignored")));
        }
        assertThrows(UnsupportedOperationException.class, () -> config.schedulers().clear());
    }

    @Test
    void readsEnvironmentAndPreservesLegacyArgumentPrecedence() {
        var environment = Map.of("WORKER_ID", "env-worker", "WORKER_PORT", "50070",
                "WORKER_HOST", "worker.example", "SCHEDULER_HOST", "scheduler.example",
                "SCHEDULER_PORT", "51051", "WORKER_REGISTRATION_TIMEOUT_MS", "250",
                "WORKER_REGISTRATION_RETRY_MS", "100");
        var config = WorkerConfig.from(new String[0], environment);
        assertEquals(new WorkerConfig("env-worker", "worker.example", 50070, "scheduler.example", 51051, 250, 100), config);
        var overridden = WorkerConfig.from(new String[]{"50071", "cli-worker"}, environment);
        assertEquals("cli-worker", overridden.workerId());
        assertEquals(50071, overridden.port());
        assertEquals("worker.example", overridden.host());
    }

    @Test
    void rejectsBadConfigurationBeforeStartingServer() {
        for (var entry : Map.of("WORKER_ID", " ", "WORKER_HOST", "http://host", "WORKER_PORT", "0",
                "SCHEDULER_HOST", "", "SCHEDULER_PORT", "65536", "WORKER_REGISTRATION_TIMEOUT_MS", "0",
                "WORKER_REGISTRATION_RETRY_MS", "-1").entrySet()) {
            assertThrows(IllegalArgumentException.class,
                    () -> WorkerConfig.from(new String[0], Map.of(entry.getKey(), entry.getValue())));
        }
        assertThrows(IllegalArgumentException.class, () -> WorkerConfig.from(new String[]{"1", "w", "extra"}, Map.of()));
    }
}
