package vn.edu.hcmut.distsys.scheduler.coordination;

/**
 * Result of a leader heartbeat: whether it was accepted, the receiver's term after deciding,
 * and whether the sender became this node's known leader with this heartbeat.
 */
public record HeartbeatDecision(boolean accepted, long currentTerm, boolean newLeader) {
}
