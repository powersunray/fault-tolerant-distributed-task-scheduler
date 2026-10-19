package vn.edu.hcmut.distsys.worker;

import java.util.Map;

public record WorkerConfig(String workerId, String host, int port, String schedulerHost,
                           int schedulerPort, long registrationTimeoutMs, long registrationRetryMs) {
    public WorkerConfig {
        if (workerId == null || workerId.isBlank() || !workerId.equals(workerId.strip())) {
            throw new IllegalArgumentException("WORKER_ID must be nonblank without surrounding whitespace");
        }
        validateHost(host, "WORKER_HOST");
        validateHost(schedulerHost, "SCHEDULER_HOST");
        if (port < 1 || port > 65535 || schedulerPort < 1 || schedulerPort > 65535) {
            throw new IllegalArgumentException("Ports must be between 1 and 65535");
        }
        if (registrationTimeoutMs <= 0 || registrationRetryMs <= 0) {
            throw new IllegalArgumentException("Registration timeout and retry interval must be positive");
        }
    }

    public static WorkerConfig from(String[] args, Map<String, String> environment) {
        if (args.length > 2) {
            throw new IllegalArgumentException("Usage: WorkerServer [port] [workerId]");
        }
        return new WorkerConfig(
                args.length > 1 ? args[1] : environment.getOrDefault("WORKER_ID", "worker-1"),
                environment.getOrDefault("WORKER_HOST", "localhost"),
                Integer.parseInt(args.length > 0 ? args[0] : environment.getOrDefault("WORKER_PORT", "50061")),
                environment.getOrDefault("SCHEDULER_HOST", "localhost"),
                Integer.parseInt(environment.getOrDefault("SCHEDULER_PORT", "50051")),
                Long.parseLong(environment.getOrDefault("WORKER_REGISTRATION_TIMEOUT_MS", "3000")),
                Long.parseLong(environment.getOrDefault("WORKER_REGISTRATION_RETRY_MS", "1000")));
    }

    private static void validateHost(String host, String name) {
        if (host == null || host.isBlank() || host.chars().anyMatch(Character::isWhitespace)
                || host.contains("://") || host.contains("/")) {
            throw new IllegalArgumentException(name + " must be a hostname or IP address, not a URI");
        }
    }
}
