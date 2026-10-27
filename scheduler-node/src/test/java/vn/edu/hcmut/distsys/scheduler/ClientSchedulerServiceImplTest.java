package vn.edu.hcmut.distsys.scheduler;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.GetTaskStatusRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;
import vn.edu.hcmut.distsys.proto.TaskStatus;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Real loopback gRPC calls exercise serialization, concurrent handlers, and wire error codes. */
@Timeout(20)
class ClientSchedulerServiceImplTest {
    private final InMemoryTaskRepository repository = new InMemoryTaskRepository();
    private final CoordinationState coordination = new CoordinationState("node-1");
    private Server server;
    private ManagedChannel channel;
    private ClientSchedulerServiceGrpc.ClientSchedulerServiceBlockingStub stub;

    @BeforeEach
    void startServer() throws Exception {
        assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
        server = ServerBuilder.forPort(0)
                .addService(new ClientSchedulerServiceImpl(repository, coordination)).build().start();
        channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        stub = ClientSchedulerServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stopServer() throws Exception {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (server != null) {
            server.shutdownNow();
        }
        if (channel != null) {
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
        }
        if (server != null) {
            assertTrue(server.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void newSubmissionCreatesPendingTaskWithSchedulerGeneratedId() {
        var response = submit("request", " opaque \n");
        assertDoesNotThrow(() -> UUID.fromString(response.getTaskId()));
        assertEquals(TaskStatus.PENDING, response.getStatus());
        assertEquals("node-1", response.getLeaderId());
        var task = repository.findByTaskId(response.getTaskId()).orElseThrow();
        assertEquals("request", task.clientRequestId());
        assertEquals(" opaque \n", task.payload());
        assertEquals(TaskState.PENDING, task.state());
        assertSame(task, repository.findByClientRequestId("request").orElseThrow());
    }

    @Test
    void followerRejectsSubmissionWithKnownLeaderAndPreservesRepository() {
        var existing = repository.create("existing", "existing-request", "payload");
        var pending = repository.listPendingTasks();
        coordination.acceptLeader(3, "node-2");
        var error = assertThrows(StatusRuntimeException.class, () -> submit("request", "payload"));
        assertNotLeader(error, "node-2");
        assertTrue(repository.findByClientRequestId("request").isEmpty());
        assertEquals(pending, repository.listPendingTasks());
        assertSame(existing, repository.findByTaskId("existing").orElseThrow());
        assertNotLeader(assertThrows(StatusRuntimeException.class,
                () -> submit("existing-request", "conflicting payload")), "node-2");
        assertNotLeader(assertThrows(StatusRuntimeException.class, () -> submit("", "payload")), "node-2");
    }

    @Test
    void duplicateSubmissionReturnsSameLogicalTaskAndCurrentState() {
        var first = submit("request", "payload");
        var original = repository.findByTaskId(first.getTaskId()).orElseThrow();
        assertEquals(first, submit("request", "payload"));
        assertSame(original, repository.findByClientRequestId("request").orElseThrow());
        repository.transition(first.getTaskId(), TaskState.FAILED);
        var duplicate = submit("request", "payload");
        assertEquals(first.getTaskId(), duplicate.getTaskId());
        assertEquals(TaskStatus.FAILED, duplicate.getStatus());
    }

    @Test
    void differentRequestIdsCreateDistinctTasks() {
        assertNotEquals(submit("request-1", "payload").getTaskId(), submit("request-2", "payload").getTaskId());
    }

    @Test
    void conflictingPayloadReturnsInvalidArgumentAndPreservesOriginal() {
        var first = submit("request", "payload");
        var original = repository.findByTaskId(first.getTaskId()).orElseThrow();
        var error = assertThrows(StatusRuntimeException.class, () -> submit("request", "payload "));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        assertSame(original, repository.findByClientRequestId("request").orElseThrow());
        assertEquals(first, submit("request", "payload"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "\t\n"})
    void blankRequestIdReturnsInvalidArgument(String id) {
        var error = assertThrows(StatusRuntimeException.class, () -> submit(id, "payload"));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        assertTrue(repository.findByClientRequestId(id).isEmpty());
    }

    @Test
    void emptyPayloadIsAcceptedAsOpaqueData() {
        var response = submit("request", "");
        assertEquals("", repository.findByTaskId(response.getTaskId()).orElseThrow().payload());
    }

    @Test
    void getTaskStatusReturnsCurrentRepositoryState() {
        var submitted = submit("request", "payload");
        var query = GetTaskStatusRequest.newBuilder().setTaskId(submitted.getTaskId()).build();
        assertEquals(TaskStatus.PENDING, stub.withDeadlineAfter(5, TimeUnit.SECONDS).getTaskStatus(query).getTask().getStatus());
        repository.assign(submitted.getTaskId(), "worker", 1);
        repository.transition(submitted.getTaskId(), TaskState.RUNNING);
        var actual = stub.withDeadlineAfter(5, TimeUnit.SECONDS).getTaskStatus(query).getTask();
        var expected = repository.findByTaskId(submitted.getTaskId()).orElseThrow();
        assertEquals(expected.taskId(), actual.getTaskId());
        assertEquals(expected.payload(), actual.getPayload());
        assertEquals(TaskStatus.RUNNING, actual.getStatus());
        assertEquals(expected.assignedWorkerId(), actual.getAssignedWorkerId());
        assertEquals(expected.attempt(), actual.getAttempt());
        repository.complete(expected.taskId(), "output");
        assertEquals(TaskStatus.COMPLETED, stub.withDeadlineAfter(5, TimeUnit.SECONDS).getTaskStatus(query).getTask().getStatus());
    }

    @Test
    void unknownTaskReturnsNotFound() {
        var query = GetTaskStatusRequest.newBuilder().setTaskId("unknown").build();
        var error = assertThrows(StatusRuntimeException.class,
                () -> stub.withDeadlineAfter(5, TimeUnit.SECONDS).getTaskStatus(query));
        assertEquals(Status.Code.NOT_FOUND, error.getStatus().getCode());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "\t\n"})
    void blankTaskIdReturnsInvalidArgument(String id) {
        var query = GetTaskStatusRequest.newBuilder().setTaskId(id).build();
        var error = assertThrows(StatusRuntimeException.class,
                () -> stub.withDeadlineAfter(5, TimeUnit.SECONDS).getTaskStatus(query));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
    }

    @Test
    void concurrentDuplicateSubmissionsConvergeOnOneTask() throws Exception {
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(8)) {
            List<Future<SubmitTaskResponse>> futures = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    return submit("request", "payload");
                }));
            }
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            var ids = new HashSet<String>();
            for (var future : futures) {
                var response = future.get(5, TimeUnit.SECONDS);
                assertEquals(TaskStatus.PENDING, response.getStatus());
                ids.add(response.getTaskId());
            }
            assertEquals(1, ids.size());
            assertEquals(repository.findByClientRequestId("request").orElseThrow().taskId(), ids.iterator().next());
        }
    }

    private SubmitTaskResponse submit(String id, String payload) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS).submitTask(SubmitTaskRequest.newBuilder()
                .setClientRequestId(id).setPayload(payload).build());
    }

    @Test
    void candidateAndUnknownLeaderFollowerRejectWithoutInventingHints() {
        coordination.observeTerm(2);
        assertNotLeader(assertThrows(StatusRuntimeException.class, () -> submit("request", "payload")), null);
        coordination.becomeCandidate();
        assertNotLeader(assertThrows(StatusRuntimeException.class, () -> submit("request", "payload")), null);
        var query = GetTaskStatusRequest.newBuilder().setTaskId("unknown").build();
        assertNotLeader(assertThrows(StatusRuntimeException.class, () -> stub.getTaskStatus(query)), null);
        assertTrue(repository.findByClientRequestId("request").isEmpty());
        assertTrue(repository.listPendingTasks().isEmpty());
    }

    @Test
    void followerRoutesQueriesInsteadOfReturningProcessLocalNotFound() {
        var existing = repository.create("existing", "request", "payload");
        coordination.acceptLeader(2, "node-2");
        for (String id : List.of("existing", "unknown", "")) {
            var query = GetTaskStatusRequest.newBuilder().setTaskId(id).build();
            assertNotLeader(assertThrows(StatusRuntimeException.class, () -> stub.getTaskStatus(query)), "node-2");
        }
        assertSame(existing, repository.findByTaskId("existing").orElseThrow());
    }

    @Test
    void roleChangesAreObservedByTheSameServiceInstance() {
        var first = submit("request", "payload");
        coordination.acceptLeader(2, "node-2");
        assertNotLeader(assertThrows(StatusRuntimeException.class, () -> submit("request", "payload")), "node-2");
        long nextTerm = coordination.becomeCandidate().orElseThrow();
        assertNotLeader(assertThrows(StatusRuntimeException.class, () -> submit("request", "payload")), null);
        assertTrue(coordination.becomeLeader(nextTerm));
        assertEquals(first.getTaskId(), submit("request", "payload").getTaskId());
        assertEquals("node-1", submit("request", "payload").getLeaderId());
        assertEquals(first.getTaskId(), stub.getTaskStatus(GetTaskStatusRequest.newBuilder()
                .setTaskId(first.getTaskId()).build()).getTask().getTaskId());
    }

    private static void assertNotLeader(StatusRuntimeException error, String leader) {
        assertEquals(Status.Code.FAILED_PRECONDITION, error.getStatus().getCode());
        assertEquals("NOT_LEADER", error.getStatus().getDescription());
        assertNotNull(error.getTrailers());
        assertEquals(leader, error.getTrailers().get(LeaderRouting.LEADER_ID));
    }
}
