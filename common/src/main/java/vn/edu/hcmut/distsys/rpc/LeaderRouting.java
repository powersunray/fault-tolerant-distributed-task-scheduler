package vn.edu.hcmut.distsys.rpc;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.Optional;

/** Shared client/scheduler wire contract; endpoint addresses remain client configuration. */
public final class LeaderRouting {
    public static final String NOT_LEADER = "NOT_LEADER";
    public static final Metadata.Key<String> LEADER_ID =
            Metadata.Key.of("leader-id", Metadata.ASCII_STRING_MARSHALLER);

    private LeaderRouting() {
    }

    public static StatusRuntimeException notLeader(String leaderId) {
        var trailers = new Metadata();
        if (leaderId != null && !leaderId.isBlank()) {
            trailers.put(LEADER_ID, leaderId);
        }
        return Status.FAILED_PRECONDITION.withDescription(NOT_LEADER).asRuntimeException(trailers);
    }

    public static boolean isNotLeader(StatusRuntimeException error) {
        return error.getStatus().getCode() == Status.Code.FAILED_PRECONDITION
                && NOT_LEADER.equals(error.getStatus().getDescription());
    }

    public static Optional<String> leaderHint(StatusRuntimeException error) {
        return Optional.ofNullable(error.getTrailers()).map(trailers -> trailers.get(LEADER_ID))
                .filter(id -> !id.isBlank());
    }
}
