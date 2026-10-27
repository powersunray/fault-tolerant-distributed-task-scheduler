package vn.edu.hcmut.distsys.scheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.Role;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class TaskDispatcherLeaderTest {
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
    private final WorkerRegistry workers = new WorkerRegistry();
    private final CoordinationState coordination = new CoordinationState("node-1");
    private final TaskRetryPolicy retryPolicy = new TaskRetryPolicy(3);

    @ParameterizedTest
    @EnumSource(value = Role.class, names = {"FOLLOWER", "CANDIDATE"})
    void nonLeaderCannotClaimSendOrExhaustTasks(Role role) {
        if (role == Role.CANDIDATE) coordination.becomeCandidate();
        workers.register("worker", "localhost", 1234);
        var pending = tasks.create("task", "request", "payload");
        tasks.create("exhausted", "request-2", "payload");
        tasks.assign("exhausted", "worker", 3);
        var exhausted = tasks.transition("exhausted", TaskState.PENDING);
        try (var dispatcher = dispatcher((worker, task) -> {
            fail("Non-leader must not send an assignment");
            return true;
        }, LeaderAuthority.forNode(coordination))) {
            dispatcher.dispatchOnce();
        }
        assertSame(pending, tasks.findByTaskId("task").orElseThrow());
        assertSame(exhausted, tasks.findByTaskId("exhausted").orElseThrow());
    }

    @Test
    void sameDispatcherObservesElectionAndStepDownWithoutRestart() {
        workers.register("worker", "localhost", 1234);
        tasks.create("task", "request", "payload");
        AtomicInteger sent = new AtomicInteger();
        try (var dispatcher = dispatcher((worker, task) -> {
            assertFalse(Thread.holdsLock(coordination), "Assignment RPC must be outside the role lock");
            sent.incrementAndGet();
            return true;
        }, LeaderAuthority.forNode(coordination))) {
            dispatcher.dispatchOnce();
            becomeLeader();
            dispatcher.dispatchOnce();
            assertEquals(1, sent.get());
            assertEquals(1, tasks.findByTaskId("task").orElseThrow().attempt());
            coordination.observeTerm(2);
            var waiting = tasks.create("waiting", "request-2", "payload");
            dispatcher.dispatchOnce();
            assertSame(waiting, tasks.findByTaskId("waiting").orElseThrow());
            assertEquals(1, sent.get());
            becomeLeader();
            dispatcher.dispatchOnce();
            assertEquals(2, sent.get());
        }
    }

    @Test
    void stepDownDuringDeliveryStopsTheRestOfTheCycle() {
        workers.register("worker", "localhost", 1234);
        tasks.create("a", "request-a", "payload");
        var waiting = tasks.create("b", "request-b", "payload");
        tasks.create("z", "request-z", "payload");
        tasks.assign("z", "worker", 3);
        var exhausted = tasks.transition("z", TaskState.PENDING);
        becomeLeader();
        AtomicInteger sent = new AtomicInteger();
        try (var dispatcher = dispatcher((worker, task) -> {
            sent.incrementAndGet();
            coordination.observeTerm(2);
            return true;
        }, LeaderAuthority.forNode(coordination))) {
            dispatcher.dispatchOnce();
        }
        assertEquals(1, sent.get());
        assertSame(waiting, tasks.findByTaskId("b").orElseThrow());
        assertSame(exhausted, tasks.findByTaskId("z").orElseThrow());
    }

    @Test
    void authorityLostAfterClaimCompensatesExactAssignmentWithoutDelivery() {
        workers.register("worker", "localhost", 1234);
        tasks.create("task", "request", "payload");
        // This seam loses authority exactly when the repository stores the claim.
        LeaderAuthority authority = () -> tasks.findByTaskId("task").orElseThrow().state() == TaskState.PENDING;
        try (var dispatcher = dispatcher((worker, task) -> {
            fail("A known follower must not send the claimed assignment");
            return true;
        }, authority)) {
            dispatcher.dispatchOnce();
        }
        var requeued = tasks.findByTaskId("task").orElseThrow();
        assertEquals(TaskState.PENDING, requeued.state());
        assertEquals(1, requeued.attempt());
        assertNull(requeued.assignedWorkerId());
    }

    private void becomeLeader() {
        assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
    }

    private TaskDispatcher dispatcher(TaskDispatcher.AssignmentSender sender, LeaderAuthority authority) {
        return new TaskDispatcher(tasks, workers, 100, sender, retryPolicy, authority);
    }
}
