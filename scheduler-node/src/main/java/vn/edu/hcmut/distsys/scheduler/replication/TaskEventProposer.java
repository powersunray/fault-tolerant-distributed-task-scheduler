package vn.edu.hcmut.distsys.scheduler.replication;

import vn.edu.hcmut.distsys.proto.TaskEvent;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.concurrent.CompletableFuture;

/** The only way scheduler code changes task state: an event goes in, its applied outcome comes out. */
public interface TaskEventProposer {

    /**
     * Completes with the outcome once the event is committed and applied here. Completes
     * exceptionally with {@link NotLeaderException} if this node cannot lead the event to
     * commit, or with a {@link java.util.concurrent.TimeoutException} if no majority
     * confirmed in time; then the event may still commit later (result unknown).
     */
    CompletableFuture<TaskEventOutcome> propose(TaskEvent event);

    /** True if this node may serve state: it leads, and holds everything committed before its term. */
    boolean isReady();

    /** Applies at once with no log and no authority check. For lower-level callers and tests only. */
    static TaskEventProposer local(InMemoryTaskRepository tasks) {
        return new TaskEventProposer() {
            @Override
            public CompletableFuture<TaskEventOutcome> propose(TaskEvent event) {
                return CompletableFuture.completedFuture(TaskEventApplier.apply(tasks, event));
            }

            @Override
            public boolean isReady() {
                return true;
            }
        };
    }
}
