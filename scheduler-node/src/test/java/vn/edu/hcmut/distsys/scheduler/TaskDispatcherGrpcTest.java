package vn.edu.hcmut.distsys.scheduler;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SchedulerWorkerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.TaskAssignmentRequest;
import vn.edu.hcmut.distsys.proto.TaskAssignmentResponse;
import vn.edu.hcmut.distsys.proto.TaskStatus;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationRequest;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class TaskDispatcherGrpcTest {
    private final InMemoryTaskRepository repository = new InMemoryTaskRepository();
    private final WorkerRegistry registry = new WorkerRegistry();
    private final BlockingQueue<TaskAssignmentRequest> received = new LinkedBlockingQueue<>();
    private final List<ManagedChannel> channels = new CopyOnWriteArrayList<>();
    private Server workerServer;
    private volatile BiConsumer<TaskAssignmentRequest, StreamObserver<TaskAssignmentResponse>> response =
            (request, observer) -> {
                observer.onNext(TaskAssignmentResponse.newBuilder().setAccepted(true).build());
                observer.onCompleted();
            };

    @BeforeEach
    void startWorker() throws Exception {
        workerServer = ServerBuilder.forPort(0)
                .addService(new SchedulerWorkerServiceGrpc.SchedulerWorkerServiceImplBase() {
                    @Override
                    public void assignTask(TaskAssignmentRequest request, StreamObserver<TaskAssignmentResponse> observer) {
                        received.add(request);
                        response.accept(request, observer);
                    }
                }).build().start();
    }

    @AfterEach
    void stopWorkerAndCheckChannels() throws Exception {
        if (workerServer != null) workerServer.shutdownNow();
        for (var channel : channels) {
            assertTrue(channel.isShutdown(), "Each assignment must close its channel");
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
        }
        if (workerServer != null) assertTrue(workerServer.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    void acceptedAssignmentReachesAdvertisedEndpointWithExpectedMetadata() throws Exception {
        var task = repository.create("task", "request", " opaque payload ");
        registerWorker();
        try (var dispatcher = dispatcher(3000)) {
            dispatcher.dispatchOnce();
            var request = received.poll(3, TimeUnit.SECONDS);
            assertNotNull(request);
            assertEquals(task.taskId(), request.getTask().getTaskId());
            assertEquals(task.payload(), request.getTask().getPayload());
            assertEquals(TaskStatus.ASSIGNED, request.getTask().getStatus());
            assertEquals("worker", request.getTask().getAssignedWorkerId());
            assertEquals(1, request.getTask().getAttempt());
            assertEquals(TaskState.ASSIGNED, repository.findByTaskId("task").orElseThrow().state());
            dispatcher.dispatchOnce();
            assertTrue(received.isEmpty());
        }
    }

    @Test
    void rejectionRequeuesAndNextCycleConsumesAnotherAttempt() {
        response = (request, observer) -> {
            observer.onNext(TaskAssignmentResponse.newBuilder().setAccepted(false).build());
            observer.onCompleted();
        };
        repository.create("task", "request", "payload");
        registerWorker();
        try (var dispatcher = dispatcher(3000)) {
            dispatcher.dispatchOnce();
            assertRequeued(1);
            assertEquals(1, received.size());
            dispatcher.dispatchOnce();
            assertRequeued(2);
            assertEquals(2, received.size());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"UNAVAILABLE", "INTERNAL"})
    void rpcErrorsRequeueWithoutRetryingInTheSameCycle(Status.Code code) {
        response = (request, observer) -> observer.onError(Status.fromCode(code).asRuntimeException());
        repository.create("task", "request", "payload");
        registerWorker();
        try (var dispatcher = dispatcher(3000)) {
            dispatcher.dispatchOnce();
            assertRequeued(1);
            assertEquals(1, received.size());
        }
    }

    @Test
    void missingAcknowledgementHitsDeadlineAndRequeues() {
        response = (request, observer) -> { /* Deliberately withhold the ACK to exercise the RPC deadline. */ };
        repository.create("task", "request", "payload");
        registerWorker();
        try (var dispatcher = dispatcher(1000)) {
            dispatcher.dispatchOnce();
            assertRequeued(1);
            assertEquals(1, received.size());
        }
    }

    @Test
    void shutdownCancelsInflightAssignmentRequeuesAndReleasesResources() throws Exception {
        response = (request, observer) -> { /* Hold the RPC until dispatcher shutdown cancels it. */ };
        repository.create("task", "request", "payload");
        registerWorker();
        try (var dispatcher = dispatcher(30000)) {
            dispatcher.start();
            assertNotNull(received.poll(5, TimeUnit.SECONDS));
            dispatcher.close();
            assertRequeued(1);
        }
    }

    @Test
    void workerRegistrationAndClientSubmissionFeedTheSharedDispatcher() throws Exception {
        var coordination = new CoordinationState("node-1");
        assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
        Server scheduler = ServerBuilder.forPort(0)
                .addService(new ClientSchedulerServiceImpl(repository, coordination))
                .addService(new WorkerSchedulerServiceImpl(registry)).build().start();
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", scheduler.getPort()).usePlaintext().build();
        try (var dispatcher = dispatcher(3000)) {
            dispatcher.start();
            var registration = WorkerRegistrationRequest.newBuilder().setWorkerId("worker")
                    .setHost("localhost").setPort(workerServer.getPort()).build();
            assertTrue(WorkerSchedulerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS)
                    .registerWorker(registration).getAccepted());
            var submitted = ClientSchedulerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS)
                    .submitTask(SubmitTaskRequest.newBuilder().setClientRequestId("client-request").setPayload("payload").build());
            var assignment = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(assignment);
            assertEquals(submitted.getTaskId(), assignment.getTask().getTaskId());
            assertEquals("payload", assignment.getTask().getPayload());
            assertEquals(1, assignment.getTask().getAttempt());
            assertEquals("worker", repository.findByTaskId(submitted.getTaskId()).orElseThrow().assignedWorkerId());
        } finally {
            channel.shutdownNow();
            scheduler.shutdownNow();
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private void registerWorker() {
        registry.register("worker", "localhost", workerServer.getPort());
    }

    @ParameterizedTest
    @EnumSource(CleanupFailure.class)
    void successfulAcknowledgementIsNotRequeuedWhenCleanupFails(CleanupFailure failure) {
        repository.create("task", "request", "payload");
        registerWorker();
        var client = new GrpcTaskAssignmentClient(3000, (host, port) -> {
            var delegate = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
            channels.add(delegate);
            return new ManagedChannel() {
                @Override
                public ManagedChannel shutdown() {
                    delegate.shutdown();
                    return this;
                }

                @Override
                public ManagedChannel shutdownNow() {
                    delegate.shutdownNow();
                    if (failure == CleanupFailure.SHUTDOWN_EXCEPTION) {
                        throw new IllegalStateException("Simulated shutdown failure");
                    }
                    return this;
                }

                @Override
                public boolean isShutdown() {
                    return delegate.isShutdown();
                }

                @Override
                public boolean isTerminated() {
                    return delegate.isTerminated();
                }

                @Override
                public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
                    return switch (failure) {
                        case TERMINATION_TIMEOUT -> false;
                        case TERMINATION_EXCEPTION -> throw new IllegalStateException("Simulated termination failure");
                        case INTERRUPTION -> throw new InterruptedException("Simulated cleanup interruption");
                        case SHUTDOWN_EXCEPTION -> throw new AssertionError("Shutdown should already have failed");
                    };
                }

                @Override
                public <RequestT, ResponseT> ClientCall<RequestT, ResponseT> newCall(
                        MethodDescriptor<RequestT, ResponseT> method, CallOptions options) {
                    return delegate.newCall(method, options);
                }

                @Override
                public String authority() {
                    return delegate.authority();
                }
            };
        });
        try (var dispatcher = new TaskDispatcher(repository, registry, 50, client)) {
            dispatcher.dispatchOnce();
            assertEquals(failure == CleanupFailure.INTERRUPTION, Thread.currentThread().isInterrupted());
            var assigned = repository.findByTaskId("task").orElseThrow();
            assertEquals(TaskState.ASSIGNED, assigned.state());
            assertEquals("worker", assigned.assignedWorkerId());
            assertEquals(1, assigned.attempt());
            dispatcher.dispatchOnce();
            assertSame(assigned, repository.findByTaskId("task").orElseThrow());
            assertEquals(1, received.size());
        } finally {
            // The simulated interruption must not affect JUnit or the real-channel teardown.
            Thread.interrupted();
        }
    }

    private enum CleanupFailure {
        TERMINATION_TIMEOUT, TERMINATION_EXCEPTION, INTERRUPTION, SHUTDOWN_EXCEPTION
    }

    private TaskDispatcher dispatcher(long timeoutMs) {
        var client = new GrpcTaskAssignmentClient(timeoutMs, (host, port) -> {
            var channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
            channels.add(channel);
            return channel;
        });
        return new TaskDispatcher(repository, registry, 50, client);
    }

    private void assertRequeued(int attempt) {
        var task = repository.findByTaskId("task").orElseThrow();
        assertEquals(TaskState.PENDING, task.state());
        assertNull(task.assignedWorkerId());
        assertEquals(attempt, task.attempt());
    }
}
