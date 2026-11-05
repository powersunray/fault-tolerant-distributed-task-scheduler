package vn.edu.hcmut.distsys.scheduler.replication;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.ElectionManager;
import vn.edu.hcmut.distsys.scheduler.coordination.InMemoryNetwork;
import vn.edu.hcmut.distsys.scheduler.coordination.PeerClient;
import vn.edu.hcmut.distsys.scheduler.coordination.Role;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** Three real nodes (election, log, state machine) over the in-memory network. */
@Timeout(60)
class ReplicationClusterTest {
    private static final List<String> IDS = List.of("node-1", "node-2", "node-3");
    private static final TaskRetryPolicy POLICY = new TaskRetryPolicy(3);

    private final InMemoryNetwork network = new InMemoryNetwork();
    private final Map<String, Node> nodes = new LinkedHashMap<>();
    private final List<ScheduledExecutorService> timers = new ArrayList<>();

    private record Node(String id, CoordinationState state, InMemoryTaskRepository tasks,
                        ReplicatedTaskLog log, TaskCommands commands, ElectionManager election) {
    }

    @AfterEach
    void tearDown() {
        nodes.values().forEach(node -> node.election().stop());
        timers.forEach(ScheduledExecutorService::shutdownNow);
        network.close();
    }

    @Test
    void committedTaskReachesEveryNodeBeforeAndAfterCommitIndexPropagates() throws Exception {
        startCluster(1_000);
        Node leader = awaitReadyLeader();

        TaskRecord task = leader.commands().submit("req", "payload").get(5, TimeUnit.SECONDS);

        assertEquals(TaskState.PENDING, leader.tasks().findByTaskId(task.taskId()).orElseThrow().state());
        awaitEverywhere(task.taskId(), TaskState.PENDING, 0);
        for (Node node : nodes.values()) {
            // The leader's settled ID and timestamps, not values each node generated itself.
            assertEquals(task, node.tasks().findByTaskId(task.taskId()).orElseThrow());
        }
    }

    @Test
    void committedTaskSurvivesLeaderFailureAndKeepsItsAttempts() throws Exception {
        startCluster(1_000);
        Node oldLeader = awaitReadyLeader();
        TaskRecord submitted = oldLeader.commands().submit("req", "payload").get(5, TimeUnit.SECONDS);
        TaskRecord assigned = oldLeader.commands().claim(submitted.taskId(), "worker", POLICY)
                .get(5, TimeUnit.SECONDS).orElseThrow();
        assertEquals(1, assigned.attempt());
        // Replication to a majority, not this node's knowledge, is what must save the task.
        network.disconnect(oldLeader.id());

        Node newLeader = awaitReadyLeaderOtherThan(oldLeader);

        assertEquals(assigned, newLeader.tasks().findByTaskId(submitted.taskId()).orElseThrow());
        // A retry of the same client request after failover finds the task, not a duplicate.
        assertEquals(submitted.taskId(),
                newLeader.commands().submit("req", "payload").get(5, TimeUnit.SECONDS).taskId());
        // The next attempt continues from the committed attempt number.
        assertTrue(newLeader.commands().reportStarted(submitted.taskId(), "worker", 1).get(5, TimeUnit.SECONDS));
        assertTrue(newLeader.commands().reportResult(submitted.taskId(), "worker", 1, true, "done").get(5, TimeUnit.SECONDS));
        assertEquals(TaskState.COMPLETED, newLeader.tasks().findByTaskId(submitted.taskId()).orElseThrow().state());
    }

    @Test
    void cutOffLeaderCannotCommitAndItsEntryIsDiscardedOnReturn() throws Exception {
        startCluster(300);
        Node oldLeader = awaitReadyLeader();
        network.disconnect(oldLeader.id());

        var failure = assertThrows(ExecutionException.class,
                () -> oldLeader.commands().submit("lost", "payload").get(10, TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof TimeoutException || failure.getCause() instanceof NotLeaderException);
        assertTrue(oldLeader.tasks().findByClientRequestId("lost").isEmpty());

        Node newLeader = awaitReadyLeaderOtherThan(oldLeader);
        TaskRecord kept = newLeader.commands().submit("kept", "payload").get(5, TimeUnit.SECONDS);
        network.reconnect(oldLeader.id());

        await(() -> oldLeader.tasks().findByTaskId(kept.taskId()).isPresent(), "old leader did not catch up");
        assertEquals(Role.FOLLOWER, oldLeader.state().snapshot().role());
        assertTrue(oldLeader.tasks().findByClientRequestId("lost").isEmpty(), "uncommitted entry was applied");
    }

    @Test
    void laggingFollowerCatchesUpWhenItReconnects() throws Exception {
        startCluster(1_000);
        Node leader = awaitReadyLeader();
        Node follower = nodes.values().stream().filter(node -> node != leader).findFirst().orElseThrow();
        network.disconnect(follower.id());
        // Still a majority of 2: commits continue without this follower.
        var ids = new ArrayList<String>();
        for (int i = 0; i < 5; i++) {
            ids.add(leader.commands().submit("req-" + i, "p").get(5, TimeUnit.SECONDS).taskId());
        }
        assertTrue(follower.tasks().findByTaskId(ids.getFirst()).isEmpty());

        network.reconnect(follower.id());

        for (String id : ids) {
            await(() -> follower.tasks().findByTaskId(id).isPresent(), "follower did not catch up");
        }
    }

    @Test
    void concurrentDuplicateSubmissionsCommitOneTask() throws Exception {
        startCluster(1_000);
        Node leader = awaitReadyLeader();

        var first = leader.commands().submit("same", "payload");
        var second = leader.commands().submit("same", "payload");

        assertEquals(first.get(5, TimeUnit.SECONDS).taskId(), second.get(5, TimeUnit.SECONDS).taskId());
        var conflict = leader.commands().submit("race", "one");
        // A committed key rejects synchronously; an in-flight conflict rejects through its future.
        var failure = assertThrows(IllegalArgumentException.class, () -> {
            try {
                leader.commands().submit("race", "two").get(5, TimeUnit.SECONDS);
            } catch (ExecutionException exception) {
                throw assertInstanceOf(IllegalArgumentException.class, exception.getCause());
            }
        });
        assertEquals("client_request_id already exists with a different payload", failure.getMessage());
        TaskRecord accepted = conflict.get(5, TimeUnit.SECONDS);
        assertEquals("one", accepted.payload());
        assertEquals(accepted, leader.tasks().findByClientRequestId("race").orElseThrow());
        assertEquals(2, leader.tasks().listPendingTasks().size());
    }

    @Test
    void racingResultAndRequeueResolveTheSameWayOnEveryNode() throws Exception {
        startCluster(1_000);
        Node leader = awaitReadyLeader();
        TaskRecord submitted = leader.commands().submit("req", "payload").get(5, TimeUnit.SECONDS);
        leader.commands().claim(submitted.taskId(), "worker", POLICY).get(5, TimeUnit.SECONDS).orElseThrow();
        leader.commands().reportStarted(submitted.taskId(), "worker", 1).get(5, TimeUnit.SECONDS);
        TaskRecord running = leader.tasks().findByTaskId(submitted.taskId()).orElseThrow();

        // Both decided from the same RUNNING view; whichever is first in the log wins.
        var result = leader.commands().reportResult(submitted.taskId(), "worker", 1, true, "done");
        var requeue = leader.commands().requeue(running);

        assertTrue(result.get(5, TimeUnit.SECONDS));
        assertFalse(requeue.get(5, TimeUnit.SECONDS));
        awaitEverywhere(submitted.taskId(), TaskState.COMPLETED, 1);
    }

    @Test
    void stoppedFollowerRestartsEmptyAndConverges() throws Exception {
        startCluster(1_000);
        Node leader = awaitReadyLeader();
        Node follower = nodes.values().stream().filter(node -> node != leader).findFirst().orElseThrow();
        TaskRecord before = leader.commands().submit("before", "p").get(5, TimeUnit.SECONDS);
        await(() -> follower.tasks().findByTaskId(before.taskId()).isPresent(), "follower missed the first task");
        stop(follower);

        TaskRecord during = leader.commands().submit("during", "p").get(5, TimeUnit.SECONDS);
        leader.commands().claim(during.taskId(), "worker", POLICY).get(5, TimeUnit.SECONDS).orElseThrow();
        Node restarted = startNode(follower.id(), 1_000, 99);
        assertEquals(0, restarted.log().lastLogIndex(), "a restart loses the in-memory log");
        restarted.election().start();

        for (String id : List.of(before.taskId(), during.taskId())) {
            await(() -> leader.tasks().findByTaskId(id).equals(restarted.tasks().findByTaskId(id)),
                    "restarted follower did not converge on " + id);
        }
        assertEquals(Role.FOLLOWER, restarted.state().snapshot().role());
    }

    @Test
    void restartedEmptyNodeCannotWinOverACommittedLogWhenTheLeaderDies() throws Exception {
        startCluster(1_000);
        Node leader = awaitReadyLeader();
        List<Node> others = nodes.values().stream().filter(node -> node != leader).toList();
        Node survivor = others.get(0);
        Node stale = others.get(1);
        stop(stale);
        TaskRecord task = leader.commands().submit("req", "p").get(5, TimeUnit.SECONDS);

        // Only the survivor and the leader hold the task. The leader dies as the empty node returns.
        network.disconnect(leader.id());
        Node restarted = startNode(stale.id(), 1_000, 99);
        restarted.election().start();

        Node newLeader = awaitReadyLeaderOtherThan(leader);
        assertEquals(survivor.id(), newLeader.id(), "an empty log must not win the vote of a node holding entries");
        assertTrue(newLeader.tasks().findByTaskId(task.taskId()).isPresent());
        await(() -> restarted.tasks().findByTaskId(task.taskId()).isPresent(), "restarted node did not converge");
    }

    private void startCluster(long commitTimeoutMs) {
        for (int i = 0; i < IDS.size(); i++) {
            startNode(IDS.get(i), commitTimeoutMs, i);
        }
        nodes.values().forEach(node -> node.election().start());
    }

    /** A new process for {@code id}: no term, vote, log or task state. Not started yet. */
    private Node startNode(String id, long commitTimeoutMs, long seed) {
        List<PeerClient> peers = IDS.stream()
                .filter(other -> !other.equals(id))
                .map(other -> network.client(id, other))
                .toList();
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        timers.add(timer);
        var state = new CoordinationState(id);
        var tasks = new InMemoryTaskRepository();
        var log = new ReplicatedTaskLog(state, peers, tasks, timer, commitTimeoutMs);
        var election = new ElectionManager(state, peers, log, 150, 300, 30,
                new Random(seed), timer, (nodeId, term) -> { });
        network.register(id, election);
        network.reconnect(id);
        Node node = new Node(id, state, tasks, log, new TaskCommands(tasks, log), election);
        nodes.put(id, node);
        return node;
    }

    private void stop(Node node) {
        network.disconnect(node.id());
        node.election().stop();
    }

    private Node awaitReadyLeader() throws InterruptedException {
        return awaitReadyLeaderOtherThan(null);
    }

    private Node awaitReadyLeaderOtherThan(Node excluded) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            for (Node node : nodes.values()) {
                if (node != excluded && node.log().isReady()) {
                    return node;
                }
            }
            Thread.sleep(10);
        }
        return fail("no ready leader");
    }

    private void awaitEverywhere(String taskId, TaskState expected, int attempt) throws InterruptedException {
        for (Node node : nodes.values()) {
            await(() -> node.tasks().findByTaskId(taskId)
                    .filter(task -> task.state() == expected && task.attempt() == attempt).isPresent(),
                    node.id() + " did not reach " + expected);
        }
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.sleep(10);
        }
    }
}
