package vn.edu.hcmut.distsys.client;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Ordered scheduler endpoints and bounded per-operation retry timing. */
public record ClientConfig(List<SchedulerEndpoint> schedulers, long rpcTimeoutMs,
                           long retryTimeoutMs, long retryBackoffMs) {
    public static final String DEFAULT_ADDRESSES =
            "node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053";

    public ClientConfig {
        schedulers = List.copyOf(schedulers);
        if (schedulers.isEmpty()) {
            throw new IllegalArgumentException("SCHEDULER_ADDRESSES must contain at least one endpoint");
        }
        var ids = new HashSet<String>();
        for (var endpoint : schedulers) {
            if (!ids.add(endpoint.id())) {
                throw new IllegalArgumentException("Duplicate scheduler ID in SCHEDULER_ADDRESSES: " + endpoint.id());
            }
        }
        validateTiming("CLIENT_RPC_TIMEOUT_MS", rpcTimeoutMs);
        validateTiming("CLIENT_RETRY_TIMEOUT_MS", retryTimeoutMs);
        validateTiming("CLIENT_RETRY_BACKOFF_MS", retryBackoffMs);
    }

    public static ClientConfig from(Map<String, String> environment) {
        String addresses = environment.getOrDefault("SCHEDULER_ADDRESSES", DEFAULT_ADDRESSES);
        if (addresses == null || addresses.isBlank()) {
            throw new IllegalArgumentException("SCHEDULER_ADDRESSES must not be blank");
        }
        var endpoints = new ArrayList<SchedulerEndpoint>();
        for (String entry : addresses.split(",", -1)) {
            String[] parts = entry.strip().split("@", -1);
            String[] address = parts.length == 2 ? parts[1].split(":", -1) : new String[0];
            if (address.length != 2) {
                throw new IllegalArgumentException("Invalid SCHEDULER_ADDRESSES entry, expected id@host:port: " + entry);
            }
            try {
                endpoints.add(new SchedulerEndpoint(parts[0].strip(), address[0].strip(),
                        Integer.parseInt(address[1].strip())));
            } catch (IllegalArgumentException exception) {
                throw new IllegalArgumentException("Invalid SCHEDULER_ADDRESSES entry: " + entry, exception);
            }
        }
        return new ClientConfig(endpoints, timing(environment, "CLIENT_RPC_TIMEOUT_MS", 1000),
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
