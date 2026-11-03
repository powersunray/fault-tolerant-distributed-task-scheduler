package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.GetTaskStatusRequest;
import vn.edu.hcmut.distsys.proto.GetTaskStatusResponse;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.PeerClient;
import vn.edu.hcmut.distsys.scheduler.replication.ReplicatedTaskLog;
import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

/** What a client sees from a leader on a real log: nothing before commit or before it is complete. */
class ClientReplicationTest {
    private final CoordinationState coordination = new CoordinationState("node-1");
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
    private final ManualPeer peer = new ManualPeer();
    private final ReplicatedTaskLog log = new ReplicatedTaskLog(coordination, List.of(peer, new ManualPeer()),
            tasks, Runnable::run, 60_000);
    private final ClientSchedulerServiceImpl service =
            new ClientSchedulerServiceImpl(tasks, coordination, new TaskCommands(tasks, log));

    private void lead() {
        synchronized (coordination) {
            assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
            log.onElected(1);
        }
        log.replicate(1);
    }

    @Test
    void newLeaderAnswersStatusOnlyOnceItsNoOpCommits() {
        lead();
        tasks.create("known", "req", "p");

        var early = new Recorder<GetTaskStatusResponse>();
        service.getTaskStatus(GetTaskStatusRequest.newBuilder().setTaskId("known").build(), early);
        assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(early.error).getCode(),
                "NOT_FOUND here could be false: older entries may still be unapplied");

        peer.accept();
        var late = new Recorder<GetTaskStatusResponse>();
        service.getTaskStatus(GetTaskStatusRequest.newBuilder().setTaskId("known").build(), late);
        assertEquals("known", late.values.getFirst().getTask().getTaskId());
    }

    @Test
    void submitIsAnsweredOnlyAfterCommit() {
        lead();
        peer.accept();
        var submit = new Recorder<SubmitTaskResponse>();
        service.submitTask(SubmitTaskRequest.newBuilder().setClientRequestId("req").setPayload("p").build(), submit);
        assertTrue(submit.values.isEmpty());
        assertFalse(submit.completed);
        assertTrue(tasks.findByClientRequestId("req").isEmpty());

        peer.accept();

        assertTrue(submit.completed);
        assertEquals(tasks.findByClientRequestId("req").orElseThrow().taskId(), submit.values.getFirst().getTaskId());
    }

    private static final class Recorder<T> implements StreamObserver<T> {
        final List<T> values = new ArrayList<>();
        Throwable error;
        boolean completed;

        @Override
        public void onNext(T value) {
            values.add(value);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
            completed = true;
        }
    }

    private static final class ManualPeer implements PeerClient {
        private static int next = 2;
        private final String id = "node-" + next++;
        private final List<CompletableFuture<AppendEntriesResponse>> pending = new ArrayList<>();

        void accept() {
            pending.removeFirst().complete(AppendEntriesResponse.newBuilder().setAccepted(true).setCurrentTerm(1).build());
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
            var future = new CompletableFuture<AppendEntriesResponse>();
            pending.add(future);
            return future;
        }

        @Override
        public void close() {
        }
    }
}
