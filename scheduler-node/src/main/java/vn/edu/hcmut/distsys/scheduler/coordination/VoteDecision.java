package vn.edu.hcmut.distsys.scheduler.coordination;

/** Result of a vote request: whether the vote was granted, and the voter's term after deciding. */
public record VoteDecision(boolean granted, long currentTerm) {
}
