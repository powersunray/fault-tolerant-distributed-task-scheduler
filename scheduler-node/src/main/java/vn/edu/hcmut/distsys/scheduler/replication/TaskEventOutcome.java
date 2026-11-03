package vn.edu.hcmut.distsys.scheduler.replication;

import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;

/**
 * What applying one event did: whether its condition held, and the task after applying
 * (null if the event names no known task or carries no task).
 */
public record TaskEventOutcome(boolean effective, TaskRecord task) {
}
