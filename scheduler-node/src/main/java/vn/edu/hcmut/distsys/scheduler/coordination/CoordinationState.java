package vn.edu.hcmut.distsys.scheduler.coordination;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * Coordination state of one scheduler node: role, current term, vote in the current
 * term, and the known leader.
 *
 * <p>All fields are guarded by this object's monitor and every transition is one
 * synchronized method, so these invariants hold whenever the lock is free:
 * <ul>
 *   <li>{@code role == LEADER} implies {@code leaderId == nodeId};</li>
 *   <li>{@code currentTerm} never decreases;</li>
 *   <li>{@code votedFor} changes only when {@code currentTerm} increases, or from
 *       {@code null} to a candidate.</li>
 * </ul>
 * Callers must not make RPCs while holding this lock; the methods here never do.
 *
 * <p>Term and vote live in memory only (see TECHNICAL_SPEC section 9.2).
 */
public final class CoordinationState {

    private final String nodeId;

    private Role role = Role.FOLLOWER;
    private long currentTerm = 0;
    private String votedFor;
    private String leaderId;

    public CoordinationState(String nodeId) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
    }

    public String nodeId() {
        return nodeId;
    }

    public synchronized CoordinationSnapshot snapshot() {
        return new CoordinationSnapshot(role, currentTerm, votedFor, leaderId);
    }

    /**
     * Election timeout fired: start a new term as candidate and vote for this node.
     *
     * @return the new term, or empty if this node is leader (leaders do not start elections)
     */
    public synchronized OptionalLong becomeCandidate() {
        if (role == Role.LEADER) {
            return OptionalLong.empty();
        }
        currentTerm++;
        role = Role.CANDIDATE;
        votedFor = nodeId;
        leaderId = null;
        return OptionalLong.of(currentTerm);
    }

    /**
     * Any message from another node carries its term. A higher term means this node is
     * out of date: adopt the term and step down to follower, with no vote yet in it.
     *
     * @return true if the term increased
     */
    public synchronized boolean observeTerm(long term) {
        if (term <= currentTerm) {
            return false;
        }
        currentTerm = term;
        role = Role.FOLLOWER;
        votedFor = null;
        leaderId = null;
        return true;
    }

    /**
     * A node claiming leadership for {@code term} contacted this node.
     *
     * @return false if {@code term} is older than ours; the caller should reject the
     *         message and reply with our current term so the sender steps down
     */
    public synchronized boolean acceptLeader(long term, String leader) {
        if (term < currentTerm) {
            return false;
        }
        observeTerm(term);
        if (role == Role.LEADER) {
            // Election safety violated: only one leader may exist per term.
            throw new IllegalStateException(
                    "two leaders in term " + term + ": " + nodeId + " and " + leader);
        }
        role = Role.FOLLOWER;
        leaderId = leader;
        return true;
    }

    /**
     * A heartbeat from {@code leader} for {@code term}. A stale term is rejected so the
     * sender learns our term and steps down; otherwise the sender is this node's leader.
     */
    public synchronized HeartbeatDecision handleHeartbeat(long term, String leader) {
        String previousLeader = leaderId;
        boolean accepted = acceptLeader(term, leader);
        boolean newLeader = accepted && !leader.equals(previousLeader);
        return new HeartbeatDecision(accepted, currentTerm, newLeader);
    }

    /** A vote decision where the log rule does not matter (a node with an empty log, or a test). */
    public synchronized VoteDecision handleVoteRequest(long term, String candidateId) {
        return handleVoteRequest(term, candidateId, true);
    }

    /**
     * Decide a RequestVote from {@code candidateId} for {@code term}. At most one vote is
     * granted per term: the check and the recording of the vote happen under one lock.
     * A higher term is adopted even if the vote is refused.
     *
     * @param candidateLogUpToDate whether the candidate's log is at least as up-to-date as
     *        this node's (spec 9.4); the caller decides it while holding this monitor
     */
    public synchronized VoteDecision handleVoteRequest(long term, String candidateId, boolean candidateLogUpToDate) {
        observeTerm(term);
        boolean granted = term == currentTerm
                && candidateLogUpToDate
                && (votedFor == null || votedFor.equals(candidateId));
        if (granted) {
            votedFor = candidateId;
        }
        return new VoteDecision(granted, currentTerm);
    }

    /**
     * Votes from a majority arrived for {@code electionTerm}. Votes travel over the
     * network and may arrive late, so leadership is taken only if this node is still a
     * candidate in that same term.
     *
     * @return true if this node became leader
     */
    public synchronized boolean becomeLeader(long electionTerm) {
        if (role != Role.CANDIDATE || currentTerm != electionTerm) {
            return false;
        }
        role = Role.LEADER;
        leaderId = nodeId;
        return true;
    }
}
