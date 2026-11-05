package vn.edu.hcmut.distsys.rpc;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Ordered, caller-reachable scheduler addresses, independent of scheduler PEER_LIST. */
public final class SchedulerEndpoints {
    public static final String LOCAL_DEFAULT =
            "node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053";

    private SchedulerEndpoints() {
    }

    public static List<SchedulerEndpoint> parse(String addresses) {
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
        return validate(endpoints);
    }

    public static List<SchedulerEndpoint> validate(List<SchedulerEndpoint> endpoints) {
        var copy = List.copyOf(endpoints);
        if (copy.isEmpty()) {
            throw new IllegalArgumentException("SCHEDULER_ADDRESSES must contain at least one endpoint");
        }
        var ids = new HashSet<String>();
        for (var endpoint : copy) {
            if (!ids.add(endpoint.id())) {
                throw new IllegalArgumentException("Duplicate scheduler ID in SCHEDULER_ADDRESSES: " + endpoint.id());
            }
        }
        return copy;
    }
}
