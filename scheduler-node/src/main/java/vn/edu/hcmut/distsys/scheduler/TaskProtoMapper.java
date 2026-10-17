package vn.edu.hcmut.distsys.scheduler;

import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskStatus;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;

/** Transport mapping stays outside the domain; only fields in the current contract are exposed. */
final class TaskProtoMapper {
    private TaskProtoMapper() {
    }

    static TaskStatus toProto(TaskState state) {
        return switch (state) {
            case PENDING -> TaskStatus.PENDING;
            case ASSIGNED -> TaskStatus.ASSIGNED;
            case RUNNING -> TaskStatus.RUNNING;
            case COMPLETED -> TaskStatus.COMPLETED;
            case FAILED -> TaskStatus.FAILED;
        };
    }

    static Task toProto(TaskRecord task) {
        var builder = Task.newBuilder()
                .setTaskId(task.taskId())
                .setPayload(task.payload())
                .setStatus(toProto(task.state()))
                .setAttempt(task.attempt());
        if (task.assignedWorkerId() != null) {
            builder.setAssignedWorkerId(task.assignedWorkerId());
        }
        if (task.result() != null) {
            builder.setResult(task.result());
        }
        return builder.build();
    }
}
