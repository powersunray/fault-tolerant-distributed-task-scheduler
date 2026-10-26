package vn.edu.hcmut.distsys.worker;

import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskStatus;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class TaskExecutionEngine implements AutoCloseable {
    private record Attempt(String taskId, int number) {}
    private final String workerId;
    private final TaskReporter reporter;
    private final DemoTaskExecutor executor = new DemoTaskExecutor();
    private final ThreadPoolExecutor pool;
    private final Map<Attempt, Task> active = new HashMap<>();

    public TaskExecutionEngine(String workerId, TaskReporter reporter, ExecutionConfig config) {
        this.workerId = workerId;
        this.reporter = reporter;
        pool = new ThreadPoolExecutor(config.threads(), config.threads(), 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()));
    }

    public synchronized boolean accept(Task task) {
        if (pool.isShutdown() || task.getTaskId().isBlank() || task.getAttempt() <= 0
                || !workerId.equals(task.getAssignedWorkerId()) || task.getStatus() != TaskStatus.ASSIGNED) return false;
        var key = new Attempt(task.getTaskId(), task.getAttempt());
        Task existing = active.get(key);
        if (existing != null) return existing.equals(task);
        active.put(key, task);
        try {
            pool.execute(() -> run(key, task));
            return true;
        } catch (RejectedExecutionException exception) {
            active.remove(key);
            return false;
        }
    }

    private void run(Attempt key, Task task) {
        try {
            if (!reporter.started(task)) return;
            System.out.println("[Worker " + workerId + "] RUNNING taskId=" + task.getTaskId() + " attempt=" + task.getAttempt());
            String result;
            boolean success;
            try {
                result = executor.execute(task.getPayload());
                success = true;
            } catch (IllegalArgumentException exception) {
                result = exception.getMessage();
                success = false;
            }
            boolean accepted = reporter.completed(task, success, result);
            System.out.println("[Worker " + workerId + "] Result taskId=" + task.getTaskId()
                    + " success=" + success + " accepted=" + accepted);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException exception) {
            System.err.println("[Worker " + workerId + "] Reporting failed taskId=" + task.getTaskId()
                    + " error=" + exception.getMessage());
        } finally {
            synchronized (this) {
                active.remove(key);
            }
        }
    }

    @Override
    public void close() {
        pool.shutdownNow();
    }
}
