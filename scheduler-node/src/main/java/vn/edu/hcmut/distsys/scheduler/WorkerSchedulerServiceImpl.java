package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.replication.NotLeaderException;
import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.replication.TaskEventProposer;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Worker RPCs use ready-leader authority; task reports answer only after commit. */
public final class WorkerSchedulerServiceImpl extends WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase {
    private static final Logger LOGGER = Logger.getLogger(WorkerSchedulerServiceImpl.class.getName());
    private final WorkerRegistry registry;
    private final TaskCommands commands;
    private final CoordinationState coordination;
    private final LeaderAuthority authority;

    /** Lower-level/test helper: always authorized, reports apply without a log. */
    public WorkerSchedulerServiceImpl(WorkerRegistry registry) {
        this(registry, new InMemoryTaskRepository());
    }

    /** Lower-level/test helper: always authorized, reports apply without a log. */
    public WorkerSchedulerServiceImpl(WorkerRegistry registry, InMemoryTaskRepository tasks) {
        this(registry, new TaskCommands(tasks, TaskEventProposer.local(tasks)));
    }

    /** Lower-level/test helper; production must inject coordination and ready-leader authority. */
    public WorkerSchedulerServiceImpl(WorkerRegistry registry, TaskCommands commands) {
        this(registry, commands, null, () -> true);
    }

    public WorkerSchedulerServiceImpl(WorkerRegistry registry, TaskCommands commands,
                                      CoordinationState coordination, LeaderAuthority authority) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.commands = Objects.requireNonNull(commands, "commands");
        this.coordination = coordination;
        this.authority = Objects.requireNonNull(authority, "authority");
    }

    @Override
    public void registerWorker(WorkerRegistrationRequest request, StreamObserver<WorkerRegistrationResponse> observer) {
        try {
            var worker = authorized(() -> registry.register(request.getWorkerId(), request.getHost(), request.getPort()));
            System.out.println("[Scheduler] Registered worker: " + worker);
            respond(observer, WorkerRegistrationResponse.newBuilder().setAccepted(true).build());
        } catch (RuntimeException exception) {
            fail(observer, exception);
        }
    }

    @Override
    public void sendHeartbeat(WorkerHeartbeatRequest request, StreamObserver<WorkerHeartbeatResponse> observer) {
        try {
            boolean accepted = authorized(() -> {
                if (request.getWorkerId().isBlank()) throw new IllegalArgumentException("worker_id must not be blank");
                return registry.heartbeat(request.getWorkerId());
            });
            respond(observer, WorkerHeartbeatResponse.newBuilder().setAccepted(accepted).build());
        } catch (RuntimeException exception) {
            fail(observer, exception);
        }
    }

    @Override
    public void reportTaskStarted(TaskStartedRequest request, StreamObserver<TaskStartedResponse> observer) {
        report(() -> {
            validAttempt(request.getWorkerId(), request.getTaskId(), request.getAttempt());
            return commands.reportStarted(request.getTaskId(), request.getWorkerId(), request.getAttempt());
        }, observer, accepted -> TaskStartedResponse.newBuilder().setAccepted(accepted).build());
    }

    @Override
    public void reportTaskResult(TaskResultRequest request, StreamObserver<TaskResultResponse> observer) {
        report(() -> {
            validAttempt(request.getWorkerId(), request.getTaskId(), request.getAttempt());
            return commands.reportResult(request.getTaskId(), request.getWorkerId(), request.getAttempt(),
                    request.getSuccess(), request.getResult());
        }, observer, accepted -> {
            System.out.println("[Scheduler] Task result taskId=" + request.getTaskId()
                    + " attempt=" + request.getAttempt() + " success=" + request.getSuccess() + " accepted=" + accepted);
            return TaskResultResponse.newBuilder().setAccepted(accepted).build();
        });
    }

    private <T> T authorized(Supplier<T> operation) {
        // Production whileLeader shares the role/readiness monitor with step-down. No wait or RPC here.
        return authority.whileLeader(operation).orElseThrow(() -> routingFailure(
                coordination == null ? null : coordination.snapshot().leaderId()));
    }

    private <T> void report(Supplier<CompletableFuture<Boolean>> proposal, StreamObserver<T> observer,
                            Function<Boolean, T> response) {
        CompletableFuture<Boolean> committed;
        try {
            committed = authorized(proposal);
        } catch (RuntimeException exception) {
            fail(observer, exception);
            return;
        }
        // Both completion and response delivery are outside the authority monitor.
        committed.whenComplete((accepted, error) -> {
            if (error != null) fail(observer, TaskCommands.unwrap(error));
            else respond(observer, response.apply(accepted));
        });
    }

    private StatusRuntimeException routingFailure(String hint) {
        if (coordination != null && coordination.nodeId().equals(hint) && !commands.isReady()) hint = null;
        return LeaderRouting.notLeader(hint);
    }

    private void fail(StreamObserver<?> observer, Throwable error) {
        if (error instanceof NotLeaderException notLeader) {
            observer.onError(routingFailure(notLeader.leaderHint()));
        } else if (error instanceof StatusRuntimeException status) {
            observer.onError(status);
        } else if (error instanceof IllegalArgumentException) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException());
        } else if (error instanceof TimeoutException) {
            observer.onError(Status.UNAVAILABLE.withDescription("Report commit not confirmed by a majority").asRuntimeException());
        } else {
            LOGGER.log(Level.SEVERE, "Worker scheduler operation failed", error);
            observer.onError(Status.INTERNAL.withDescription("Worker scheduler operation failed").asRuntimeException());
        }
    }

    private static void validAttempt(String workerId, String taskId, int attempt) {
        if (workerId.isBlank() || taskId.isBlank() || attempt <= 0) {
            throw new IllegalArgumentException("worker_id, task_id and positive attempt required");
        }
    }

    private static <T> void respond(StreamObserver<T> observer, T value) {
        observer.onNext(value);
        observer.onCompleted();
    }
}
