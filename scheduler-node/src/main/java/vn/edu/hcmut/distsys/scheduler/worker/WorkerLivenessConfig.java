package vn.edu.hcmut.distsys.scheduler.worker;

import java.util.Map;

public record WorkerLivenessConfig(long suspectTimeoutMs, long failureTimeoutMs, long checkIntervalMs) {
    public WorkerLivenessConfig {
        if (suspectTimeoutMs < 1 || failureTimeoutMs <= suspectTimeoutMs || checkIntervalMs < 1
                || failureTimeoutMs > 86400000 || checkIntervalMs > suspectTimeoutMs) {
            throw new IllegalArgumentException("Require 0 < check interval <= suspect timeout < failure timeout <= 1 day");
        }
    }

    public static WorkerLivenessConfig from(Map<String, String> environment) {
        return new WorkerLivenessConfig(
                Long.parseLong(environment.getOrDefault("WORKER_SUSPECT_TIMEOUT_MS", "1500")),
                Long.parseLong(environment.getOrDefault("WORKER_FAILURE_TIMEOUT_MS", "3000")),
                Long.parseLong(environment.getOrDefault("WORKER_LIVENESS_CHECK_MS", "250")));
    }
}
