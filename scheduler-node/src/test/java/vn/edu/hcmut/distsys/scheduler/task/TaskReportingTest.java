package vn.edu.hcmut.distsys.scheduler.task;

import org.junit.jupiter.api.Test;
import java.util.concurrent.Executors;
import java.util.concurrent.Callable;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class TaskReportingTest {
    @Test
    void validatesOwnershipAttemptAndLifecycle() {
        var tasks = new InMemoryTaskRepository();
        tasks.create("task", "request", "FIBONACCI 10");
        assertFalse(tasks.reportStarted("task", "worker", 1));
        tasks.assign("task", "worker", 1);
        assertFalse(tasks.reportStarted("task", "other", 1));
        assertFalse(tasks.reportStarted("task", "worker", 2));
        assertFalse(tasks.reportResult("task", "worker", 1, true, "55"));
        assertTrue(tasks.reportStarted("task", "worker", 1));
        assertTrue(tasks.reportStarted("task", "worker", 1));
        tasks.transition("task", TaskState.PENDING);
        tasks.assign("task", "worker", 2);
        assertFalse(tasks.reportResult("task", "worker", 1, true, "old"));
        assertTrue(tasks.reportStarted("task", "worker", 2));
        assertTrue(tasks.reportResult("task", "worker", 2, false, "invalid payload"));
        assertFalse(tasks.reportResult("task", "worker", 2, true, "late"));
        var result = tasks.findByTaskId("task").orElseThrow();
        assertEquals(TaskState.FAILED, result.state());
        assertEquals("invalid payload", result.result());
        assertFalse(tasks.reportStarted("missing", "worker", 1));
    }

    @Test
    void concurrentTerminalResultsApplyOnlyOnce() throws Exception {
        var tasks = new InMemoryTaskRepository();
        tasks.create("task", "request", "FIBONACCI 10");
        tasks.assign("task", "worker", 1);
        tasks.reportStarted("task", "worker", 1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            Callable<Boolean> report = () -> tasks.reportResult("task", "worker", 1, true, "55");
            var futures = executor.invokeAll(List.of(report, report));
            assertNotEquals(futures.get(0).get(), futures.get(1).get());
        }
        assertEquals("55", tasks.findByTaskId("task").orElseThrow().result());
    }
}
