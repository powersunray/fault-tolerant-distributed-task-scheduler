package vn.edu.hcmut.distsys.worker;

import java.util.Map;

public record HeartbeatConfig(long intervalMs, long rpcTimeoutMs) {
    public HeartbeatConfig {
        if (intervalMs < 1 || rpcTimeoutMs < 1 || intervalMs > 86400000 || rpcTimeoutMs > 86400000) {
            throw new IllegalArgumentException("Heartbeat interval and deadline must be positive and at most one day");
        }
    }

    public static HeartbeatConfig from(Map<String, String> environment) {
        return new HeartbeatConfig(Long.parseLong(environment.getOrDefault("WORKER_HEARTBEAT_INTERVAL_MS", "500")),
                Long.parseLong(environment.getOrDefault("WORKER_HEARTBEAT_TIMEOUT_MS", "500")));
    }
}
