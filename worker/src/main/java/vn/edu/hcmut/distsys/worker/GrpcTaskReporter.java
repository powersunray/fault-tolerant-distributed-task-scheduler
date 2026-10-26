package vn.edu.hcmut.distsys.worker;

import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskStartedRequest;
import vn.edu.hcmut.distsys.proto.TaskResultRequest;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

public final class GrpcTaskReporter implements TaskReporter {
    private final String workerId;
    private final ExecutionConfig config;
    private final WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub stub;

    public GrpcTaskReporter(Channel channel, String workerId, ExecutionConfig config) {
        this.workerId = workerId;
        this.config = config;
        stub = WorkerSchedulerServiceGrpc.newBlockingStub(channel);
    }

    @Override
    public boolean started(Task task) throws InterruptedException {
        var request = TaskStartedRequest.newBuilder().setWorkerId(workerId)
                .setTaskId(task.getTaskId()).setAttempt(task.getAttempt()).build();
        return retry(() -> stub.withDeadlineAfter(config.rpcTimeoutMs(), TimeUnit.MILLISECONDS)
                .reportTaskStarted(request).getAccepted());
    }

    @Override
    public boolean completed(Task task, boolean success, String result) throws InterruptedException {
        var request = TaskResultRequest.newBuilder().setWorkerId(workerId).setTaskId(task.getTaskId())
                .setAttempt(task.getAttempt()).setSuccess(success).setResult(result).build();
        return retry(() -> stub.withDeadlineAfter(config.rpcTimeoutMs(), TimeUnit.MILLISECONDS)
                .reportTaskResult(request).getAccepted());
    }

    private boolean retry(BooleanSupplier operation) throws InterruptedException {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                return operation.getAsBoolean();
            } catch (StatusRuntimeException exception) {
                var code = exception.getStatus().getCode();
                if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) throw exception;
                Thread.sleep(config.retryMs());
            }
        }
        throw new InterruptedException();
    }
}
