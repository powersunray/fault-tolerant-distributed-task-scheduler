package vn.edu.hcmut.distsys.scheduler.worker;

import java.util.Objects;

public record WorkerRecord(String workerId, String host, int port, WorkerStatus status) {
    public WorkerRecord {
        if (workerId == null || workerId.isBlank() || !workerId.equals(workerId.strip())) {
            throw new IllegalArgumentException("workerId must be nonblank without surrounding whitespace");
        }
        if (host == null || host.isBlank() || host.chars().anyMatch(Character::isWhitespace)
                || host.contains("://") || host.contains("/")) {
            throw new IllegalArgumentException("host must be a hostname or IP address, not a URI");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be between 1 and 65535");
        }
        Objects.requireNonNull(status, "status");
    }
}
