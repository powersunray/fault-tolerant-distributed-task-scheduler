package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationRequest;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationResponse;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.TaskStartedRequest;
import vn.edu.hcmut.distsys.proto.TaskStartedResponse;
import vn.edu.hcmut.distsys.proto.TaskResultRequest;
import vn.edu.hcmut.distsys.proto.TaskResultResponse;
import vn.edu.hcmut.distsys.proto.WorkerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.WorkerHeartbeatResponse;
import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.replication.TaskEventProposer;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

public final class WorkerSchedulerServiceImpl extends WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase {
    private final WorkerRegistry registry;
    private final TaskCommands commands;

    public WorkerSchedulerServiceImpl(WorkerRegistry registry) {
        this(registry, new InMemoryTaskRepository());
    }

    /** Lower-level entry point: reports apply without a log. */
    public WorkerSchedulerServiceImpl(WorkerRegistry registry, InMemoryTaskRepository tasks) {
        this(registry, new TaskCommands(tasks, TaskEventProposer.local(tasks)));
    }

    public WorkerSchedulerServiceImpl(WorkerRegistry registry, TaskCommands commands) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.commands = Objects.requireNonNull(commands, "commands");
    }

    @Override
    public void reportTaskStarted(TaskStartedRequest request, StreamObserver<TaskStartedResponse> observer) {
        if (!validAttempt(request.getWorkerId(), request.getTaskId(), request.getAttempt(), observer)) return;
        reply(commands.reportStarted(request.getTaskId(), request.getWorkerId(), request.getAttempt()), observer,
                accepted -> {
                    observer.onNext(TaskStartedResponse.newBuilder().setAccepted(accepted).build());
                    observer.onCompleted();
                });
    }

    @Override
    public void reportTaskResult(TaskResultRequest request, StreamObserver<TaskResultResponse> observer) {
        if (!validAttempt(request.getWorkerId(), request.getTaskId(), request.getAttempt(), observer)) return;
        reply(commands.reportResult(request.getTaskId(), request.getWorkerId(), request.getAttempt(),
                request.getSuccess(), request.getResult()), observer, accepted -> {
            System.out.println("[Scheduler] Task result taskId=" + request.getTaskId()
                    + " attempt=" + request.getAttempt() + " success=" + request.getSuccess() + " accepted=" + accepted);
            observer.onNext(TaskResultResponse.newBuilder().setAccepted(accepted).build());
            observer.onCompleted();
        });
    }

    /**
     * Answers after commit. Not leading, or no majority in time, is UNAVAILABLE: the worker keeps
     * its report and retries, and the conditional event makes a repeated report harmless.
     */
    private void reply(CompletableFuture<Boolean> committed, StreamObserver<?> observer, Consumer<Boolean> respond) {
        committed.whenComplete((accepted, error) -> {
            if (error != null) {
                observer.onError(Status.UNAVAILABLE.withDescription("Report not committed: "
                        + TaskCommands.unwrap(error).getMessage()).asRuntimeException());
                return;
            }
            respond.accept(accepted);
        });
    }

    private boolean validAttempt(String workerId, String taskId, int attempt, StreamObserver<?> observer) {
        if (workerId.isBlank() || taskId.isBlank() || attempt <= 0) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription("worker_id, task_id and positive attempt required")
                    .asRuntimeException());
            return false;
        }
        return true;
    }

    @Override
    public void sendHeartbeat(WorkerHeartbeatRequest request, StreamObserver<WorkerHeartbeatResponse> observer) {
        if (request.getWorkerId().isBlank()) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription("worker_id must not be blank").asRuntimeException());
            return;
        }
        observer.onNext(WorkerHeartbeatResponse.newBuilder().setAccepted(registry.heartbeat(request.getWorkerId())).build());
        observer.onCompleted();
    }

    @Override
    public void registerWorker(WorkerRegistrationRequest request,
                               StreamObserver<WorkerRegistrationResponse> responseObserver) {
        try {
            registry.register(request.getWorkerId(), request.getHost(), request.getPort());
        } catch (IllegalArgumentException exception) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(exception.getMessage()).asRuntimeException());
            return;
        }
        System.out.println("[Scheduler] Registered workers: " + registry.listWorkers());
        responseObserver.onNext(WorkerRegistrationResponse.newBuilder().setAccepted(true).build());
        responseObserver.onCompleted();
    }
}
