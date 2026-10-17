package vn.edu.hcmut.distsys.worker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskStatus;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class TaskExecutionEngineTest {
    @Test
    void boundsQueueAndDeduplicatesActiveAttempts() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var finished = new CountDownLatch(2);
        var starts = new AtomicInteger();
        TaskReporter reporter = new TaskReporter() {
            public boolean started(Task task) throws InterruptedException {
                starts.incrementAndGet();
                entered.countDown();
                release.await();
                return true;
            }
            public boolean completed(Task task, boolean success, String result) {
                finished.countDown();
                return true;
            }
        };
        try (var engine = new TaskExecutionEngine("worker", reporter, new ExecutionConfig(1, 1, 1000, 10))) {
            Task first = task("first");
            assertTrue(engine.accept(first));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(engine.accept(first));
            assertFalse(engine.accept(first.toBuilder().setPayload("FIBONACCI 2").build()));
            assertTrue(engine.accept(task("second")));
            assertFalse(engine.accept(task("third")));
            assertFalse(engine.accept(first.toBuilder().setAssignedWorkerId("other").build()));
            assertFalse(engine.accept(first.toBuilder().setAttempt(0).build()));
            assertFalse(engine.accept(first.toBuilder().setStatus(TaskStatus.PENDING).build()));
            release.countDown();
            assertTrue(finished.await(3, TimeUnit.SECONDS));
            assertEquals(2, starts.get());
        }
    }

    @Test
    void shutdownInterruptsExecutionWithoutReportingFalseSuccess() throws Exception {
        var started = new CountDownLatch(1);
        var reports = new AtomicInteger();
        TaskReporter reporter = new TaskReporter() {
            public boolean started(Task task) { started.countDown(); return true; }
            public boolean completed(Task task, boolean success, String result) { reports.incrementAndGet(); return true; }
        };
        var engine = new TaskExecutionEngine("worker", reporter, new ExecutionConfig(1, 1, 1000, 10));
        try {
            assertTrue(engine.accept(task("sleep").toBuilder().setPayload("SLEEP 60000").build()));
            assertTrue(started.await(3, TimeUnit.SECONDS));
        } finally {
            engine.close();
        }
        assertFalse(engine.accept(task("next")));
        assertEquals(0, reports.get());
    }

    private Task task(String id) {
        return Task.newBuilder().setTaskId(id).setAssignedWorkerId("worker").setAttempt(1)
                .setStatus(TaskStatus.ASSIGNED).setPayload("FIBONACCI 10").build();
    }
}
