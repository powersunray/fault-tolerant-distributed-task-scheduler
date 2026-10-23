package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;
import vn.edu.hcmut.distsys.proto.GetTaskStatusRequest;
import vn.edu.hcmut.distsys.proto.GetTaskStatusResponse;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Repository-backed client RPCs; leader authorization and redirection are deferred to NAM-05. */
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
            var task = repository.createOrGetExisting(request.getClientRequestId(), request.getPayload());
            // leader_id is the leader this node currently knows; unset during an election.
            String knownLeader = coordination.snapshot().leaderId();
            response = SubmitTaskResponse.newBuilder()
                    .setTaskId(task.taskId())
                    .setStatus(TaskProtoMapper.toProto(task.state()))
                    .setLeaderId(knownLeader == null ? "" : knownLeader)
                    .build();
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
            if (request.getTaskId().isBlank()) {
                responseObserver.onError(Status.INVALID_ARGUMENT.withDescription("task_id must not be blank").asRuntimeException());
                return;
            }
            var task = repository.findByTaskId(request.getTaskId());
            if (task.isEmpty()) {
                responseObserver.onError(Status.NOT_FOUND.withDescription("Task not found").asRuntimeException());
                return;
            }
            response = GetTaskStatusResponse.newBuilder().setTask(TaskProtoMapper.toProto(task.get())).build();
        } catch (RuntimeException exception) {
            reportInternalError(responseObserver, exception);
            return;
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    /** Unexpected storage/mapping failures expose no internal details to clients. */
    private static void reportInternalError(StreamObserver<?> observer, RuntimeException exception) {
        LOGGER.log(Level.SEVERE, "Client scheduler operation failed", exception);
        observer.onError(Status.INTERNAL.withDescription("Scheduler operation failed").asRuntimeException());
    }
}
