package vn.edu.hcmut.distsys.client;

/** Client-reachable address; deliberately independent of the scheduler's PEER_LIST. */
public record SchedulerEndpoint(String id, String host, int port) {
    public SchedulerEndpoint {
        if (id == null || id.isBlank() || id.chars().anyMatch(Character::isWhitespace)
                || id.contains("@") || id.contains(":") || id.contains(",")) {
            throw new IllegalArgumentException("Scheduler ID must be nonblank without separators or whitespace");
        }
        if (host == null || host.isBlank() || host.chars().anyMatch(Character::isWhitespace)
                || host.contains("/") || host.contains(":") || host.contains("@") || host.contains(",")) {
            throw new IllegalArgumentException("Scheduler host must be a hostname or IPv4 address");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Scheduler port must be between 1 and 65535");
        }
    }
}
