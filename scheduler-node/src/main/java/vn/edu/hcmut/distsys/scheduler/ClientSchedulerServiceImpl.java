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
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;

import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Leader-routed client RPCs over process-local state, pending HUY-04 replication. */
public final class ClientSchedulerServiceImpl
        extends ClientSchedulerServiceGrpc.ClientSchedulerServiceImplBase {
    private static final Logger LOGGER = Logger.getLogger(ClientSchedulerServiceImpl.class.getName());
    private final InMemoryTaskRepository repository;
    private final CoordinationState coordination;

    public ClientSchedulerServiceImpl(InMemoryTaskRepository repository, CoordinationState coordination) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.coordination = Objects.requireNonNull(coordination, "coordination");
    }

    @Override
    public void submitTask(
            SubmitTaskRequest request,
            StreamObserver<SubmitTaskResponse> responseObserver) {

        SubmitTaskResponse response;
        try {
            // Serialize the short authority check/mutation with step-down, never the RPC response.
            synchronized (coordination) {
                requireLeader();
                var task = repository.createOrGetExisting(request.getClientRequestId(), request.getPayload());
                response = SubmitTaskResponse.newBuilder()
                        .setTaskId(task.taskId())
                        .setStatus(TaskProtoMapper.toProto(task.state()))
                        .setLeaderId(coordination.nodeId())
                        .build();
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
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void getTaskStatus(GetTaskStatusRequest request, StreamObserver<GetTaskStatusResponse> responseObserver) {
        GetTaskStatusResponse response;
        try {
            synchronized (coordination) {
                requireLeader();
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

    /** Unexpected storage/mapping failures expose no internal details to clients. */
    private static void reportInternalError(StreamObserver<?> observer, RuntimeException exception) {
        LOGGER.log(Level.SEVERE, "Client scheduler operation failed", exception);
        observer.onError(Status.INTERNAL.withDescription("Scheduler operation failed").asRuntimeException());
    }
}
