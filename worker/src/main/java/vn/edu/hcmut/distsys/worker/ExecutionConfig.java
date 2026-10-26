package vn.edu.hcmut.distsys.worker;

import java.util.Map;

public record ExecutionConfig(int threads, int queueCapacity, long rpcTimeoutMs, long retryMs) {
    public ExecutionConfig {
        if (threads < 1 || threads > 64 || queueCapacity < 1 || queueCapacity > 10000
                || rpcTimeoutMs < 1 || retryMs < 1) throw new IllegalArgumentException("Invalid execution configuration");
    }

    public static ExecutionConfig from(Map<String, String> environment) {
        return new ExecutionConfig(Integer.parseInt(environment.getOrDefault("WORKER_EXECUTION_THREADS", "1")),
                Integer.parseInt(environment.getOrDefault("WORKER_TASK_QUEUE_CAPACITY", "16")),
                Long.parseLong(environment.getOrDefault("WORKER_REPORT_TIMEOUT_MS", "3000")),
                Long.parseLong(environment.getOrDefault("WORKER_REPORT_RETRY_MS", "1000")));
    }
}
