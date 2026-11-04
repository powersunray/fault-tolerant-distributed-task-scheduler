package vn.edu.hcmut.distsys.worker;

import vn.edu.hcmut.distsys.rpc.SchedulerEndpoint;
import vn.edu.hcmut.distsys.rpc.SchedulerEndpoints;

import java.util.List;
import java.util.Map;

public record WorkerConfig(String workerId, String host, int port, List<SchedulerEndpoint> schedulers,
                           long registrationTimeoutMs, long registrationRetryMs) {
    public WorkerConfig {
        if (workerId == null || workerId.isBlank() || !workerId.equals(workerId.strip())) {
            throw new IllegalArgumentException("WORKER_ID must be nonblank without surrounding whitespace");
        }
        validateHost(host, "WORKER_HOST");
        if (port < 1 || port > 65535) throw new IllegalArgumentException("Port must be between 1 and 65535");
        schedulers = SchedulerEndpoints.validate(schedulers);
        if (registrationTimeoutMs <= 0 || registrationRetryMs <= 0) {
            throw new IllegalArgumentException("Registration timeout and retry interval must be positive");
        }
    }

    /** Compatibility for single-scheduler callers; this configuration cannot fail over. */
    public WorkerConfig(String workerId, String host, int port, String schedulerHost, int schedulerPort,
                        long registrationTimeoutMs, long registrationRetryMs) {
        this(workerId, host, port, List.of(new SchedulerEndpoint("legacy", schedulerHost, schedulerPort)),
                registrationTimeoutMs, registrationRetryMs);
    }

    public static WorkerConfig from(String[] args, Map<String, String> environment) {
        if (args.length > 2) throw new IllegalArgumentException("Usage: WorkerServer [port] [workerId]");
        boolean addresses = environment.containsKey("SCHEDULER_ADDRESSES");
        boolean legacy = environment.containsKey("SCHEDULER_HOST") || environment.containsKey("SCHEDULER_PORT");
        if (addresses && legacy) {
            throw new IllegalArgumentException("SCHEDULER_ADDRESSES cannot be combined with SCHEDULER_HOST/SCHEDULER_PORT");
        }
        var endpoints = legacy ? List.of(new SchedulerEndpoint("legacy",
                environment.getOrDefault("SCHEDULER_HOST", "localhost"),
                Integer.parseInt(environment.getOrDefault("SCHEDULER_PORT", "50051"))))
                : SchedulerEndpoints.parse(environment.getOrDefault("SCHEDULER_ADDRESSES", SchedulerEndpoints.LOCAL_DEFAULT));
        return new WorkerConfig(
                args.length > 1 ? args[1] : environment.getOrDefault("WORKER_ID", "worker-1"),
                environment.getOrDefault("WORKER_HOST", "localhost"),
                Integer.parseInt(args.length > 0 ? args[0] : environment.getOrDefault("WORKER_PORT", "50061")), endpoints,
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
