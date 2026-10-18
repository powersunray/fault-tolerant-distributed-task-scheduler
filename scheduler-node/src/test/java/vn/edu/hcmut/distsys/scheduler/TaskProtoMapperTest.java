package vn.edu.hcmut.distsys.scheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import vn.edu.hcmut.distsys.proto.TaskStatus;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class TaskProtoMapperTest {
    @ParameterizedTest
    @CsvSource({"PENDING,PENDING", "ASSIGNED,ASSIGNED", "RUNNING,RUNNING", "COMPLETED,COMPLETED", "FAILED,FAILED"})
    void mapsEveryDomainState(TaskState state, TaskStatus status) {
        assertEquals(status, TaskProtoMapper.toProto(state));
    }

    @Test
    void mapsPendingAndAssignedMetadata() {
        var pending = TaskRecord.pending("task", "request", " opaque \n", Instant.EPOCH);
        var proto = TaskProtoMapper.toProto(pending);
        assertEquals("task", proto.getTaskId());
        assertEquals(" opaque \n", proto.getPayload());
        assertEquals(TaskStatus.PENDING, proto.getStatus());
        assertEquals("", proto.getAssignedWorkerId());
        assertEquals(0, proto.getAttempt());
        var assigned = TaskProtoMapper.toProto(pending.assign("worker", 3, Instant.EPOCH));
        assertEquals(TaskStatus.ASSIGNED, assigned.getStatus());
        assertEquals("worker", assigned.getAssignedWorkerId());
        assertEquals(3, assigned.getAttempt());
    }
}
