package vn.edu.hcmut.distsys.scheduler.worker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class WorkerRegistryTest {
    @Test
    void listsThreeWorkersInStableOrderWithImmutableSnapshots() {
        var registry = new WorkerRegistry();
        registry.register("worker-3", "worker-3", 50063);
        registry.register("worker-1", "worker-1", 50061);
        registry.register("worker-2", "worker-2", 50062);
        var snapshot = registry.listWorkers();
        assertEquals(List.of("worker-1", "worker-2", "worker-3"),
                snapshot.stream().map(WorkerRecord::workerId).toList());
        assertEquals(snapshot, registry.listHealthyWorkers());
        assertTrue(snapshot.stream().allMatch(worker -> worker.status() == WorkerStatus.HEALTHY));
        assertThrows(UnsupportedOperationException.class, snapshot::clear);
        registry.register("worker-1", "new-host", 51061);
        assertEquals("worker-1", snapshot.getFirst().host());
        assertEquals("new-host", registry.findById("worker-1").orElseThrow().host());
        assertEquals(51061, registry.findById("worker-1").orElseThrow().port());
        assertEquals(3, registry.listWorkers().size());
        assertTrue(registry.findById("unknown").isEmpty());
    }

    @Test
    void invalidReplacementPreservesExistingRegistration() {
        var registry = new WorkerRegistry();
        var original = registry.register("worker", "localhost", 50061);
        assertThrows(IllegalArgumentException.class, () -> registry.register("worker", "localhost", 0));
        assertThrows(IllegalArgumentException.class, () -> registry.register("worker", "", 50061));
        assertThrows(IllegalArgumentException.class, () -> registry.register(" ", "localhost", 50061));
        assertEquals(original, registry.findById("worker").orElseThrow());
    }

    @Test
    void concurrentDuplicateRegistrationsKeepOneCoherentRecordPerId() throws Exception {
        var registry = new WorkerRegistry();
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(8)) {
            var futures = new ArrayList<Future<?>>();
            for (int i = 0; i < 100; i++) {
                int index = i;
                futures.add(executor.submit(() -> {
                    start.await();
                    registry.register("worker-" + index % 3, "host-" + index, 50000 + index);
                    return null;
                }));
            }
            start.countDown();
            for (var future : futures) {
                future.get();
            }
        }
        assertEquals(3, registry.listWorkers().size());
        for (var worker : registry.listWorkers()) {
            assertEquals(50000 + Integer.parseInt(worker.host().substring(5)), worker.port());
        }
    }
}
