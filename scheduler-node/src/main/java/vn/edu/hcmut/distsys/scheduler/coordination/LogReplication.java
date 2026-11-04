package vn.edu.hcmut.distsys.scheduler.coordination;

import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;

/**
 * What election and heartbeats need from the replicated log. Its state is guarded by the
 * {@link CoordinationState} monitor, so a vote decision or an append sees role, term and
 * log change together. Methods marked below must be called with that monitor held.
 */
public interface LogReplication {

    /** Caller holds the coordination monitor. */
    long lastLogIndex();

    /** Caller holds the coordination monitor. */
    long lastLogTerm();

    /** This node just became leader of {@code term}. Caller holds the coordination monitor. */
    void onElected(long term);

    /**
     * Validate and store entries from the accepted leader of the request's term.
     * Caller holds the coordination monitor.
     *
     * @return false if the log does not contain the request's previous entry
     */
    boolean appendFromLeader(AppendEntriesRequest request);

    /** One round to every peer: missing entries, or an empty request as heartbeat. No lock held. */
    void replicate(long term);
}
