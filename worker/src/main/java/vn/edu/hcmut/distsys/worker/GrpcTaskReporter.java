package vn.edu.hcmut.distsys.worker;

import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskStartedRequest;
import vn.edu.hcmut.distsys.proto.TaskResultRequest;

/** Builds each immutable report once; routing never changes the task's execution identity. */
public final class GrpcTaskReporter implements TaskReporter {
    private final String workerId;
    private final LeaderAwareWorkerSchedulerClient scheduler;

    public GrpcTaskReporter(LeaderAwareWorkerSchedulerClient scheduler, String workerId) {
        this.workerId = workerId;
        this.scheduler = scheduler;
    }

    @Override
    public boolean started(Task task) throws InterruptedException {
        var request = TaskStartedRequest.newBuilder().setWorkerId(workerId)
                .setTaskId(task.getTaskId()).setAttempt(task.getAttempt()).build();
        return scheduler.reportTaskStarted(request);
    }

    @Override
    public boolean completed(Task task, boolean success, String result) throws InterruptedException {
        var request = TaskResultRequest.newBuilder().setWorkerId(workerId).setTaskId(task.getTaskId())
                .setAttempt(task.getAttempt()).setSuccess(success).setResult(result).build();
        return scheduler.reportTaskResult(request);
    }
}
