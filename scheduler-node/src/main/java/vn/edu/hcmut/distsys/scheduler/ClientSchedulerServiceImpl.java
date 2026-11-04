package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;
import vn.edu.hcmut.distsys.proto.GetTaskStatusRequest;
import vn.edu.hcmut.distsys.proto.GetTaskStatusResponse;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.Role;
import vn.edu.hcmut.distsys.scheduler.replication.NotLeaderException;
import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.replication.TaskEventProposer;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Leader-routed client RPCs. A submission is answered only after it commits; a client that
 * gets UNAVAILABLE retries with the same client_request_id, which cannot create a second task.
 */
public final class ClientSchedulerServiceImpl
        extends ClientSchedulerServiceGrpc.ClientSchedulerServiceImplBase {
    private static final Logger LOGGER = Logger.getLogger(ClientSchedulerServiceImpl.class.getName());
    private final InMemoryTaskRepository repository;
    private final CoordinationState coordination;
    private final TaskCommands commands;

    /** Lower-level entry point: submissions apply without a log. */
    public ClientSchedulerServiceImpl(InMemoryTaskRepository repository, CoordinationState coordination) {
        this(repository, coordination, new TaskCommands(repository, TaskEventProposer.local(repository)));
    }

    public ClientSchedulerServiceImpl(InMemoryTaskRepository repository, CoordinationState coordination,
                                      TaskCommands commands) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.coordination = Objects.requireNonNull(coordination, "coordination");
        this.commands = Objects.requireNonNull(commands, "commands");
    }

    @Override
    public void submitTask(
            SubmitTaskRequest request,
            StreamObserver<SubmitTaskResponse> responseObserver) {

        CompletableFuture<TaskRecord> submitted;
        try {
            // Serialize the short authority check/proposal with step-down, never the commit wait.
            synchronized (coordination) {
                requireLeader();
                submitted = commands.submit(request.getClientRequestId(), request.getPayload());
            }
        } catch (StatusRuntimeException exception) {
            responseObserver.onError(exception);
            return;
        } catch (IllegalArgumentException exception) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(exception.getMessage()).asRuntimeException());
            return;
        } catch (RuntimeException exception) {
            reportInternalError(responseObserver, exception);
            return;
        }
        submitted.whenComplete((task, error) -> {
            if (error != null) {
                reportSubmitFailure(responseObserver, TaskCommands.unwrap(error));
                return;
            }
            responseObserver.onNext(SubmitTaskResponse.newBuilder()
                    .setTaskId(task.taskId())
                    .setStatus(TaskProtoMapper.toProto(task.state()))
                    .setLeaderId(coordination.nodeId())
                    .build());
            responseObserver.onCompleted();
        });
    }

    @Override
    public void getTaskStatus(GetTaskStatusRequest request, StreamObserver<GetTaskStatusResponse> responseObserver) {
        GetTaskStatusResponse response;
        try {
            synchronized (coordination) {
                requireLeader();
                if (!commands.isReady()) {
                    // Leading, but entries of older terms may still be unapplied here.
                    throw Status.UNAVAILABLE.withDescription("Leader is still catching up").asRuntimeException();
                }
                if (request.getTaskId().isBlank()) {
                    throw Status.INVALID_ARGUMENT.withDescription("task_id must not be blank").asRuntimeException();
                }
                var task = repository.findByTaskId(request.getTaskId()).orElseThrow(
                        () -> Status.NOT_FOUND.withDescription("Task not found").asRuntimeException());
                response = GetTaskStatusResponse.newBuilder().setTask(TaskProtoMapper.toProto(task)).build();
            }
        } catch (StatusRuntimeException exception) {
            responseObserver.onError(exception);
            return;
        } catch (RuntimeException exception) {
            reportInternalError(responseObserver, exception);
            return;
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    /** Caller holds the coordination monitor until its local repository operation finishes. */
    private void requireLeader() {
        var snapshot = coordination.snapshot();
        if (snapshot.role() != Role.LEADER) {
            throw LeaderRouting.notLeader(snapshot.leaderId());
        }
    }

    private void reportSubmitFailure(StreamObserver<?> observer, Throwable error) {
        if (error instanceof IllegalArgumentException) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException());
        } else if (error instanceof NotLeaderException notLeader) {
            observer.onError(LeaderRouting.notLeader(notLeader.leaderHint()));
        } else if (error instanceof TimeoutException) {
            observer.onError(Status.UNAVAILABLE.withDescription("Commit not confirmed by a majority").asRuntimeException());
        } else {
            LOGGER.log(Level.SEVERE, "Client scheduler operation failed", error);
            observer.onError(Status.INTERNAL.withDescription("Scheduler operation failed").asRuntimeException());
        }
    }

    /** Unexpected storage/mapping failures expose no internal details to clients. */
    private static void reportInternalError(StreamObserver<?> observer, RuntimeException exception) {
        LOGGER.log(Level.SEVERE, "Client scheduler operation failed", exception);
        observer.onError(Status.INTERNAL.withDescription("Scheduler operation failed").asRuntimeException());
    }
}
