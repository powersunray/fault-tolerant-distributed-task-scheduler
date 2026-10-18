package vn.edu.hcmut.distsys.scheduler.coordination;

/**
 * Consistent view of a node's coordination state, taken under one lock acquisition.
 * Use it whenever more than one field is needed together (for example role and term).
 */
public record CoordinationSnapshot(Role role, long currentTerm, String votedFor, String leaderId) {
}
