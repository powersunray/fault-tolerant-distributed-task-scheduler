package vn.edu.hcmut.distsys.scheduler.replication;

/** A mutation reached a node that is not leader, or its entry was overwritten by a newer leader. */
public final class NotLeaderException extends RuntimeException {
    private final String leaderHint;

    public NotLeaderException(String leaderHint) {
        super("NOT_LEADER");
        this.leaderHint = leaderHint;
    }

    /** The node believed to lead, or null if unknown. */
    public String leaderHint() {
        return leaderHint;
    }
}
