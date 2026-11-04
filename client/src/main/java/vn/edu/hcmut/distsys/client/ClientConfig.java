package vn.edu.hcmut.distsys.client;

import java.util.List;
import java.util.Map;
import vn.edu.hcmut.distsys.rpc.SchedulerEndpoint;
import vn.edu.hcmut.distsys.rpc.SchedulerEndpoints;

/** Ordered scheduler endpoints and bounded per-operation retry timing. */
public record ClientConfig(List<SchedulerEndpoint> schedulers, long rpcTimeoutMs,
                           long retryTimeoutMs, long retryBackoffMs) {
    public static final String DEFAULT_ADDRESSES =
            SchedulerEndpoints.LOCAL_DEFAULT;

    public ClientConfig {
        schedulers = SchedulerEndpoints.validate(schedulers);
        validateTiming("CLIENT_RPC_TIMEOUT_MS", rpcTimeoutMs);
        validateTiming("CLIENT_RETRY_TIMEOUT_MS", retryTimeoutMs);
        validateTiming("CLIENT_RETRY_BACKOFF_MS", retryBackoffMs);
    }

    public static ClientConfig from(Map<String, String> environment) {
        String addresses = environment.getOrDefault("SCHEDULER_ADDRESSES", DEFAULT_ADDRESSES);
        return new ClientConfig(SchedulerEndpoints.parse(addresses), timing(environment, "CLIENT_RPC_TIMEOUT_MS", 1000),
                timing(environment, "CLIENT_RETRY_TIMEOUT_MS", 10000),
                timing(environment, "CLIENT_RETRY_BACKOFF_MS", 200));
    }

    private static long timing(Map<String, String> environment, String name, long fallback) {
        String raw = environment.getOrDefault(name, Long.toString(fallback));
        try {
            if (raw == null) throw new NumberFormatException("null");
            return Long.parseLong(raw.strip());
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(name + " must be a positive integer in milliseconds", exception);
        }
    }

    private static void validateTiming(String name, long value) {
        if (value < 1 || value > 86400000) {
            throw new IllegalArgumentException(name + " must be between 1 and 86400000 milliseconds");
        }
    }
}
