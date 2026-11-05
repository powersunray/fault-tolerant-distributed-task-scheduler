package vn.edu.hcmut.distsys.scheduler;

import io.grpc.*;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.PeerClient;
import vn.edu.hcmut.distsys.scheduler.replication.*;
import vn.edu.hcmut.distsys.scheduler.task.*;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class WorkerSchedulerAuthorityTest {
    private final WorkerRegistry registry = new WorkerRegistry();
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
    private final CoordinationState state = new CoordinationState("node-1");
    private final AtomicBoolean ready = new AtomicBoolean(true);
    private final CountDownLatch proposed = new CountDownLatch(1);
    private volatile Function<TaskEvent, CompletableFuture<TaskEventOutcome>> proposal = TaskEventProposer.local(tasks)::propose;
    private final TaskEventProposer proposer = new TaskEventProposer() {
        public boolean isReady() { return ready.get(); }
        public CompletableFuture<TaskEventOutcome> propose(TaskEvent event) {
            proposed.countDown();
            return proposal.apply(event);
        }
    };
    private final WorkerSchedulerServiceImpl service = new WorkerSchedulerServiceImpl(registry,
            new TaskCommands(tasks, proposer), state, LeaderAuthority.forNode(state, proposer::isReady));
    private Server server;
    private ManagedChannel channel;
    private WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub stub;

    @BeforeEach void start() throws Exception {
        server = ServerBuilder.forPort(0).addService(service).build().start();
        channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        stub = WorkerSchedulerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    @AfterEach void stop() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    private void lead() { assertTrue(state.becomeLeader(state.becomeCandidate().orElseThrow())); }
    private WorkerRegistrationRequest registration() {
        return WorkerRegistrationRequest.newBuilder().setWorkerId("worker").setHost("localhost").setPort(50061).build();
    }
    private TaskStartedRequest started() {
        return TaskStartedRequest.newBuilder().setWorkerId("worker").setTaskId("task").setAttempt(1).build();
    }
    private TaskResultRequest result() {
        return TaskResultRequest.newBuilder().setWorkerId("worker").setTaskId("task").setAttempt(1)
                .setSuccess(true).setResult("55").build();
    }
    private void assigned() { tasks.create("task", "request", "FIBONACCI 10"); tasks.assign("task", "worker", 1); }

    @ParameterizedTest
    @ValueSource(strings = {"follower-known", "follower-unknown", "candidate", "unready"})
    void allNonAuthoritativeRolesRejectEveryRpcBeforeValidationWithoutMutation(String role) {
        if (role.equals("follower-known")) state.acceptLeader(2, "node-2");
        if (role.equals("candidate")) state.becomeCandidate();
        if (role.equals("unready")) { lead(); ready.set(false); }
        registry.register("worker", "localhost", 50061);
        assigned();
        var worker = registry.findById("worker").orElseThrow();
        var task = tasks.findByTaskId("task").orElseThrow();
        List<Runnable> calls = List.of(
                () -> stub.registerWorker(registration()),
                () -> stub.sendHeartbeat(WorkerHeartbeatRequest.newBuilder().setWorkerId("worker").build()),
                () -> stub.reportTaskStarted(started()), () -> stub.reportTaskResult(result()),
                () -> stub.registerWorker(WorkerRegistrationRequest.getDefaultInstance()),
                () -> stub.reportTaskStarted(TaskStartedRequest.getDefaultInstance()));
        for (var call : calls) {
            var error = assertThrows(StatusRuntimeException.class, call::run);
            assertEquals(Status.Code.FAILED_PRECONDITION, error.getStatus().getCode());
            assertEquals("NOT_LEADER", error.getStatus().getDescription());
            assertEquals(role.equals("follower-known") ? "node-2" : null,
                    error.getTrailers().get(LeaderRouting.LEADER_ID));
        }
        assertSame(worker, registry.findById("worker").orElseThrow());
        assertSame(task, tasks.findByTaskId("task").orElseThrow());
        assertEquals(1, proposed.getCount());
    }

    @Test void readyLeaderRegistersAndDistinguishesUnknownHeartbeats() {
        lead();
        assertFalse(stub.sendHeartbeat(WorkerHeartbeatRequest.newBuilder().setWorkerId("worker").build()).getAccepted());
        assertTrue(stub.registerWorker(registration()).getAccepted());
        assertTrue(stub.sendHeartbeat(WorkerHeartbeatRequest.newBuilder().setWorkerId("worker").build()).getAccepted());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                () -> stub.registerWorker(WorkerRegistrationRequest.getDefaultInstance())).getStatus().getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                () -> stub.sendHeartbeat(WorkerHeartbeatRequest.getDefaultInstance())).getStatus().getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                () -> stub.reportTaskResult(TaskResultRequest.getDefaultInstance())).getStatus().getCode());
    }

    @Test void sameServiceObservesReadinessAndStepDownWithoutReconstruction() {
        lead(); ready.set(false);
        assertThrows(StatusRuntimeException.class, () -> stub.registerWorker(registration()));
        ready.set(true);
        assertTrue(stub.registerWorker(registration()).getAccepted());
        var worker = registry.findById("worker").orElseThrow();
        state.acceptLeader(2, "node-2");
        var error = assertThrows(StatusRuntimeException.class,
                () -> stub.sendHeartbeat(WorkerHeartbeatRequest.newBuilder().setWorkerId("worker").build()));
        assertEquals("node-2", LeaderRouting.leaderHint(error).orElseThrow());
        assertSame(worker, registry.findById("worker").orElseThrow());
    }

    @Test void lostStartAckIsIdempotentAndTerminalDuplicatesRemainDefinitive() {
        lead(); assigned();
        assertTrue(stub.reportTaskStarted(started()).getAccepted());
        var running = tasks.findByTaskId("task").orElseThrow();
        assertTrue(stub.reportTaskStarted(started()).getAccepted());
        assertSame(running, tasks.findByTaskId("task").orElseThrow());
        assertFalse(stub.reportTaskResult(result().toBuilder().setAttempt(2).build()).getAccepted());
        assertFalse(stub.reportTaskResult(result().toBuilder().setWorkerId("wrong").build()).getAccepted());
        assertSame(running, tasks.findByTaskId("task").orElseThrow());
        assertTrue(stub.reportTaskResult(result()).getAccepted());
        var completed = tasks.findByTaskId("task").orElseThrow();
        assertFalse(stub.reportTaskResult(result()).getAccepted());
        assertSame(completed, tasks.findByTaskId("task").orElseThrow());
    }

    @ParameterizedTest
    @ValueSource(strings = {"started-not-leader", "result-not-leader", "started-timeout", "result-timeout", "started-internal", "result-internal"})
    void asynchronousProposalFailuresHaveDistinctWireSemantics(String scenario) throws Exception {
        lead(); assigned();
        var pending = new CompletableFuture<TaskEventOutcome>();
        proposal = event -> pending;
        try (var executor = Executors.newSingleThreadExecutor()) {
            var response = executor.submit(() -> scenario.startsWith("started")
                    ? stub.reportTaskStarted(started()).getAccepted() : stub.reportTaskResult(result()).getAccepted());
            assertTrue(proposed.await(5, TimeUnit.SECONDS));
            assertFalse(response.isDone());
            Throwable failure = scenario.endsWith("not-leader") ? new NotLeaderException("node-3")
                    : scenario.endsWith("timeout") ? new TimeoutException() : new IllegalStateException("internal details");
            pending.completeExceptionally(failure);
            var error = assertInstanceOf(StatusRuntimeException.class,
                    assertThrows(ExecutionException.class, () -> response.get(5, TimeUnit.SECONDS)).getCause());
            if (failure instanceof NotLeaderException) {
                assertEquals(Status.Code.FAILED_PRECONDITION, error.getStatus().getCode());
                assertEquals("NOT_LEADER", error.getStatus().getDescription());
                assertEquals("node-3", LeaderRouting.leaderHint(error).orElseThrow());
            } else {
                assertEquals(failure instanceof TimeoutException ? Status.Code.UNAVAILABLE : Status.Code.INTERNAL,
                        error.getStatus().getCode());
                assertFalse(error.getStatus().getDescription().contains("internal details"));
            }
        }
        assertEquals(TaskState.ASSIGNED, tasks.findByTaskId("task").orElseThrow().state());
    }

    @Test void actualMajorityLossCannotCommitAWorkerReport() {
        lead(); assigned();
        var answers = new AtomicBoolean(true);
        PeerClient peer = new PeerClient() {
            public String peerId() { return "node-2"; }
            public CompletableFuture<VoteResponse> requestVote(VoteRequest r) { return new CompletableFuture<>(); }
            public CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest r) {
                return answers.get() ? CompletableFuture.completedFuture(AppendEntriesResponse.newBuilder()
                        .setAccepted(true).setCurrentTerm(1).build()) : new CompletableFuture<>();
            }
            public void close() { }
        };
        var log = new ReplicatedTaskLog(state, List.of(peer), tasks, Runnable::run, 100);
        log.onElected(1); log.replicate(1);
        assertTrue(log.isReady());
        answers.set(false);
        proposal = log::propose;
        var before = tasks.findByTaskId("task").orElseThrow();
        var error = assertThrows(StatusRuntimeException.class, () -> stub.reportTaskStarted(started()));
        assertEquals(Status.Code.UNAVAILABLE, error.getStatus().getCode());
        assertSame(before, tasks.findByTaskId("task").orElseThrow());
    }

    @Test void authorityMutationAndStepDownAreSerializedButResponseIsOutsideMonitor() throws Exception {
        lead();
        var checked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var attempted = new CountDownLatch(1);
        var service = new WorkerSchedulerServiceImpl(registry, new TaskCommands(tasks, proposer), state,
                LeaderAuthority.forNode(state, () -> {
                    checked.countDown();
                    try { assertTrue(release.await(5, TimeUnit.SECONDS)); }
                    catch (InterruptedException e) { throw new AssertionError(e); }
                    return true;
                }));
        var responded = new AtomicBoolean();
        try (var executor = Executors.newFixedThreadPool(2)) {
            var registration = executor.submit(() -> service.registerWorker(registration(), new StreamObserver<>() {
                public void onNext(WorkerRegistrationResponse r) { assertFalse(Thread.holdsLock(state)); responded.set(true); }
                public void onCompleted() { assertFalse(Thread.holdsLock(state)); }
                public void onError(Throwable e) { fail(e); }
            }));
            assertTrue(checked.await(5, TimeUnit.SECONDS));
            var stepDown = executor.submit(() -> { attempted.countDown(); state.observeTerm(2); });
            assertTrue(attempted.await(5, TimeUnit.SECONDS));
            assertFalse(stepDown.isDone());
            release.countDown();
            registration.get(5, TimeUnit.SECONDS); stepDown.get(5, TimeUnit.SECONDS);
        } finally { release.countDown(); }
        assertTrue(responded.get());
        assertTrue(registry.findById("worker").isPresent());
    }
}
