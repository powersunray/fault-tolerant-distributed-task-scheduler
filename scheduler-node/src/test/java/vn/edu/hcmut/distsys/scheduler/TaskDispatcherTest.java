package vn.edu.hcmut.distsys.scheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class TaskDispatcherTest {
    private final InMemoryTaskRepository repository = new InMemoryTaskRepository(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
    private final WorkerRegistry registry = new WorkerRegistry();

    @Test
    void noWorkersLeavesTaskPendingAndNoTasksMakesNoRpc() {
        var task = repository.create("task", "request", "payload");
        try (var dispatcher = new TaskDispatcher(repository, registry, 100, (worker, assignment) -> {
            fail("No worker should be selected");
            return true;
        })) {
            dispatcher.dispatchOnce();
            assertSame(task, repository.findByTaskId(task.taskId()).orElseThrow());
        }
        registry.register("worker", "localhost", 1234);
        try (var dispatcher = new TaskDispatcher(new InMemoryTaskRepository(), registry, 100, (worker, assignment) -> {
            fail("No task should be selected");
            return true;
        })) {
            dispatcher.dispatchOnce();
        }
    }

    @Test
    void rotatesInWorkerIdOrderAcrossCycles() {
        registry.register("worker-c", "localhost", 1236);
        registry.register("worker-a", "localhost", 1234);
        registry.register("worker-b", "localhost", 1235);
        List<String> selected = new ArrayList<>();
        try (var dispatcher = new TaskDispatcher(repository, registry, 100, (worker, task) -> {
            assertEquals(worker.workerId(), task.assignedWorkerId());
            assertEquals(1, task.attempt());
            assertEquals(TaskState.ASSIGNED, task.state());
            selected.add(worker.workerId());
            return true;
        })) {
            for (int i = 0; i < 7; i++) repository.create("task-" + i, "request-" + i, "payload");
            dispatcher.dispatchOnce();
            repository.create("task-7", "request-7", "payload");
            dispatcher.dispatchOnce();
            dispatcher.dispatchOnce();
        }
        assertEquals(List.of("worker-a", "worker-b", "worker-c", "worker-a", "worker-b", "worker-c", "worker-a", "worker-b"), selected);
    }

    @Test
    void failedDeliveryIsTriedOnlyOncePerCycleAndNextAssignmentUsesNextAttempt() {
        registry.register("worker", "localhost", 1234);
        repository.create("task", "request", "payload");
        List<Integer> attempts = new ArrayList<>();
        try (var dispatcher = new TaskDispatcher(repository, registry, 100, (worker, task) -> {
            attempts.add(task.attempt());
            return attempts.size() > 1;
        })) {
            dispatcher.dispatchOnce();
            var pending = repository.findByTaskId("task").orElseThrow();
            assertEquals(TaskState.PENDING, pending.state());
            assertEquals(1, pending.attempt());
            assertNull(pending.assignedWorkerId());
            assertEquals(List.of(1), attempts);
            dispatcher.dispatchOnce();
            assertEquals(List.of(1, 2), attempts);
            assertEquals(TaskState.ASSIGNED, repository.findByTaskId("task").orElseThrow().state());
        }
    }

    @Test
    void oneFailureDoesNotPreventOtherTasksFromBeingDispatched() {
        registry.register("worker", "localhost", 1234);
        repository.create("a", "ra", "payload");
        repository.create("b", "rb", "payload");
        try (var dispatcher = new TaskDispatcher(repository, registry, 100, (worker, task) -> {
            if (task.taskId().equals("a")) throw new IllegalStateException("delivery failed");
            return true;
        })) {
            dispatcher.dispatchOnce();
        }
        assertEquals(TaskState.PENDING, repository.findByTaskId("a").orElseThrow().state());
        assertEquals(TaskState.ASSIGNED, repository.findByTaskId("b").orElseThrow().state());
    }

    @Test
    void separateDispatchersCannotDeliverTheSamePendingTaskTwice() throws Exception {
        registry.register("worker", "localhost", 1234);
        repository.create("task", "request", "payload");
        CountDownLatch delivering = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger deliveries = new AtomicInteger();
        TaskDispatcher.AssignmentSender sender = (worker, task) -> {
            deliveries.incrementAndGet();
            delivering.countDown();
            try {
                assertTrue(release.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException exception) {
                throw new AssertionError(exception);
            }
            return true;
        };
        try (var first = new TaskDispatcher(repository, registry, 100, sender);
             var second = new TaskDispatcher(repository, registry, 100, sender);
             var executor = Executors.newSingleThreadExecutor()) {
            var inFlight = executor.submit(first::dispatchOnce);
            try {
                assertTrue(delivering.await(5, TimeUnit.SECONDS));
                first.dispatchOnce();
                second.dispatchOnce();
                assertEquals(1, deliveries.get());
            } finally {
                release.countDown();
            }
            inFlight.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void lifecycleUsesFixedDelayAndTerminatesItsThread() throws Exception {
        registry.register("worker", "localhost", 1234);
        repository.create("first", "r1", "payload");
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch second = new CountDownLatch(1);
        AtomicReference<Thread> dispatchThread = new AtomicReference<>();
        try (var dispatcher = new TaskDispatcher(repository, registry, TimeUnit.HOURS.toMillis(1), (worker, task) -> {
            dispatchThread.set(Thread.currentThread());
            if (task.taskId().equals("first")) first.countDown();
            else second.countDown();
            return true;
        })) {
            dispatcher.start();
            dispatcher.start();
            assertTrue(first.await(5, TimeUnit.SECONDS));
            repository.create("second", "r2", "payload");
            assertFalse(second.await(100, TimeUnit.MILLISECONDS), "Must wait for the configured next cycle");
            dispatcher.close();
            dispatchThread.get().join(1000);
            assertFalse(dispatchThread.get().isAlive());
            assertThrows(IllegalStateException.class, dispatcher::start);
        }
    }

    @Test
    void validatesTimingAndCloseBeforeStartIsSafe() {
        assertThrows(IllegalArgumentException.class, () -> new TaskDispatcher(repository, registry, 0, 100));
        assertThrows(IllegalArgumentException.class, () -> new TaskDispatcher(repository, registry, 100, 0));
        var dispatcher = new TaskDispatcher(repository, registry, 100, 100);
        dispatcher.close();
        dispatcher.close();
        assertThrows(IllegalStateException.class, dispatcher::start);
    }
}
