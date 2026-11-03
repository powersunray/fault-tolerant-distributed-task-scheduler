package vn.edu.hcmut.distsys.scheduler;

import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.PeerClient;
import vn.edu.hcmut.distsys.scheduler.replication.ReplicatedTaskLog;
import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** The dispatcher on a real log: nothing reaches a worker until a majority holds the assignment. */
class TaskDispatcherReplicationTest {
    private final CoordinationState coordination = new CoordinationState("node-1");
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
    private final WorkerRegistry workers = new WorkerRegistry();
    private final AtomicInteger delivered = new AtomicInteger();

    private TaskDispatcher dispatcher(ReplicatedTaskLog log, TaskCommands commands) {
        return new TaskDispatcher(tasks, commands, workers, 100, (worker, task) -> {
            assertEquals(TaskState.ASSIGNED, tasks.findByTaskId(task.taskId()).orElseThrow().state(),
                    "assignment must be committed and applied before delivery");
            delivered.incrementAndGet();
            return true;
        }, new TaskRetryPolicy(3), LeaderAuthority.forNode(coordination, log::isReady));
    }

    private void lead(ReplicatedTaskLog log) {
        synchronized (coordination) {
            assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
            log.onElected(1);
        }
    }

    @Test
    void withAMajorityTheAssignmentCommitsThenIsDelivered() throws Exception {
        var log = new ReplicatedTaskLog(coordination, List.of(new Peer("node-2", true), new Peer("node-3", false)),
                tasks, Runnable::run, 5_000);
        var commands = new TaskCommands(tasks, log);
        workers.register("worker", "localhost", 1234);
        lead(log);
        log.replicate(1);
        var task = commands.submit("req", "p").get();

        try (var dispatcher = dispatcher(log, commands)) {
            dispatcher.dispatchOnce();
        }

        assertEquals(1, delivered.get());
        assertEquals(TaskState.ASSIGNED, tasks.findByTaskId(task.taskId()).orElseThrow().state());
    }

    @Test
    void withoutAMajorityNothingIsDeliveredAndStateDoesNotChange() throws Exception {
        var answering = new Peer("node-2", true);
        var log = new ReplicatedTaskLog(coordination, List.of(answering, new Peer("node-3", false)),
                tasks, Runnable::run, 50);
        var commands = new TaskCommands(tasks, log);
        workers.register("worker", "localhost", 1234);
        lead(log);
        log.replicate(1);
        var task = commands.submit("req", "p").get();
        answering.answers = false; // majority lost after the task committed

        try (var dispatcher = dispatcher(log, commands)) {
            dispatcher.dispatchOnce();
        }

        assertEquals(0, delivered.get());
        var current = tasks.findByTaskId(task.taskId()).orElseThrow();
        assertEquals(TaskState.PENDING, current.state());
        assertEquals(0, current.attempt());
    }

    @Test
    void newLeaderDoesNotDispatchUntilItsNoOpCommits() throws Exception {
        var log = new ReplicatedTaskLog(coordination, List.of(new Peer("node-2", false), new Peer("node-3", false)),
                tasks, Runnable::run, 50);
        var commands = new TaskCommands(tasks, log);
        workers.register("worker", "localhost", 1234);
        tasks.create("known", "req", "p");
        lead(log);

        try (var dispatcher = dispatcher(log, commands)) {
            dispatcher.dispatchOnce();
        }

        assertEquals(0, delivered.get());
        assertEquals(TaskState.PENDING, tasks.findByTaskId("known").orElseThrow().state());
        assertEquals(1, log.lastLogIndex(), "only the no-op: not ready means no proposals");
    }

    /** Acknowledges everything it is sent, or stays silent like a partitioned node. */
    private static final class Peer implements PeerClient {
        private final String id;
        volatile boolean answers;

        Peer(String id, boolean answers) {
            this.id = id;
            this.answers = answers;
        }

        @Override
        public String peerId() {
            return id;
        }

        @Override
        public CompletableFuture<VoteResponse> requestVote(VoteRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest request) {
            if (!answers) {
                return CompletableFuture.failedFuture(new RuntimeException("unreachable"));
            }
            return CompletableFuture.completedFuture(AppendEntriesResponse.newBuilder()
                    .setAccepted(true).setCurrentTerm(request.getTerm()).build());
        }

        @Override
        public void close() {
        }
    }
}
