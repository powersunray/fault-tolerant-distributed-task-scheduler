package vn.edu.hcmut.distsys.scheduler.coordination;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CoordinationStateTest {

    private static final String SELF = "node-1";

    private final CoordinationState state = new CoordinationState(SELF);

    @Test
    void startsAsFollowerInTermZeroWithNoVoteAndNoLeader() {
        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 0, null, null), state.snapshot());
    }

    @Test
    void becomeCandidateIncrementsTermAndVotesForSelf() {
        assertEquals(1, state.becomeCandidate().getAsLong());

        assertEquals(new CoordinationSnapshot(Role.CANDIDATE, 1, SELF, null), state.snapshot());
        assertInvariants(state.snapshot());
    }

    @Test
    void repeatedCandidacyStartsANewTermEachTime() {
        state.becomeCandidate();
        assertEquals(2, state.becomeCandidate().getAsLong());
        assertEquals(SELF, state.snapshot().votedFor());
    }

    @Test
    void leaderDoesNotStartAnElection() {
        long term = state.becomeCandidate().getAsLong();
        state.becomeLeader(term);

        assertTrue(state.becomeCandidate().isEmpty());
        assertEquals(new CoordinationSnapshot(Role.LEADER, term, SELF, SELF), state.snapshot());
    }

    @Test
    void higherTermMakesNodeFollowerWithNoVoteAndNoLeader() {
        long term = state.becomeCandidate().getAsLong();
        state.becomeLeader(term);

        assertTrue(state.observeTerm(5));

        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 5, null, null), state.snapshot());
    }

    @Test
    void equalOrLowerTermIsIgnored() {
        state.observeTerm(5);
        state.becomeCandidate(); // term 6, voted for self

        assertFalse(state.observeTerm(6));
        assertFalse(state.observeTerm(3));

        assertEquals(new CoordinationSnapshot(Role.CANDIDATE, 6, SELF, null), state.snapshot());
    }

    @Test
    void candidateAcceptsLeaderOfSameTermAndKeepsItsVote() {
        long term = state.becomeCandidate().getAsLong();

        assertTrue(state.acceptLeader(term, "node-2"));

        // The vote for self in this term must survive: resetting it would allow a second vote.
        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, term, SELF, "node-2"), state.snapshot());
    }

    @Test
    void leaderOfHigherTermIsAcceptedAndVoteIsCleared() {
        state.becomeCandidate(); // term 1

        assertTrue(state.acceptLeader(3, "node-2"));

        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 3, null, "node-2"), state.snapshot());
    }

    @Test
    void leaderOfStaleTermIsRejectedWithoutChangingState() {
        state.observeTerm(4);
        CoordinationSnapshot before = state.snapshot();

        assertFalse(state.acceptLeader(3, "node-2"));

        assertEquals(before, state.snapshot());
    }

    @Test
    void secondLeaderInSameTermIsTreatedAsSafetyViolation() {
        long term = state.becomeCandidate().getAsLong();
        state.becomeLeader(term);

        assertThrows(IllegalStateException.class, () -> state.acceptLeader(term, "node-2"));
    }

    @Test
    void candidateBecomesLeaderForItsOwnTerm() {
        long term = state.becomeCandidate().getAsLong();

        assertTrue(state.becomeLeader(term));

        assertEquals(new CoordinationSnapshot(Role.LEADER, term, SELF, SELF), state.snapshot());
        assertInvariants(state.snapshot());
    }

    @Test
    void lateMajorityForOldTermDoesNotMakeLeader() {
        long oldTerm = state.becomeCandidate().getAsLong();
        state.observeTerm(oldTerm + 1); // a newer term arrived before the votes

        assertFalse(state.becomeLeader(oldTerm));
        assertEquals(Role.FOLLOWER, state.snapshot().role());
    }

    @Test
    void followerCannotBecomeLeaderWithoutStandingAsCandidate() {
        assertFalse(state.becomeLeader(0));
        assertEquals(Role.FOLLOWER, state.snapshot().role());
    }

    @Test
    void firstHeartbeatFromLeaderIsAcceptedAsNewLeader() {
        assertEquals(new HeartbeatDecision(true, 2, true), state.handleHeartbeat(2, "node-2"));
        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 2, null, "node-2"), state.snapshot());
    }

    @Test
    void repeatedHeartbeatFromSameLeaderIsNotANewLeader() {
        state.handleHeartbeat(2, "node-2");

        assertEquals(new HeartbeatDecision(true, 2, false), state.handleHeartbeat(2, "node-2"));
    }

    @Test
    void heartbeatFromOlderTermIsRejectedWithOurTerm() {
        state.observeTerm(5);

        assertEquals(new HeartbeatDecision(false, 5, false), state.handleHeartbeat(4, "node-2"));
        assertNull(state.snapshot().leaderId());
    }

    @Test
    void grantsFirstVoteRequestOfNewTermAndAdoptsTheTerm() {
        assertEquals(new VoteDecision(true, 2), state.handleVoteRequest(2, "node-2"));

        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 2, "node-2", null), state.snapshot());
    }

    @Test
    void grantsAtMostOneCandidatePerTerm() {
        state.handleVoteRequest(2, "node-2");

        assertEquals(new VoteDecision(false, 2), state.handleVoteRequest(2, "node-3"));
        assertEquals("node-2", state.snapshot().votedFor());
    }

    @Test
    void repeatedRequestFromSameCandidateIsGrantedAgain() {
        // A retried RPC must get the same answer, not look like a second vote.
        state.handleVoteRequest(2, "node-2");

        assertEquals(new VoteDecision(true, 2), state.handleVoteRequest(2, "node-2"));
    }

    @Test
    void rejectsVoteRequestFromOlderTerm() {
        state.observeTerm(5);

        assertEquals(new VoteDecision(false, 5), state.handleVoteRequest(4, "node-2"));
        assertNull(state.snapshot().votedFor());
    }

    @Test
    void candidateDoesNotVoteForRivalInItsOwnTerm() {
        long term = state.becomeCandidate().getAsLong();

        assertEquals(new VoteDecision(false, term), state.handleVoteRequest(term, "node-2"));
        assertEquals(Role.CANDIDATE, state.snapshot().role());
    }

    @Test
    void higherTermVoteRequestMakesLeaderStepDownAndVote() {
        long term = state.becomeCandidate().getAsLong();
        state.becomeLeader(term);

        assertEquals(new VoteDecision(true, term + 1), state.handleVoteRequest(term + 1, "node-2"));
        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, term + 1, "node-2", null), state.snapshot());
    }

    @Test
    void invariantsHoldUnderConcurrentTransitions() throws Exception {
        int threads = 8;
        int operationsPerThread = 20_000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        // First vote seen for each term; a different vote later in the same term breaks invariant 3.
        Map<Long, String> firstVoteByTerm = new ConcurrentHashMap<>();
        List<Future<?>> results = new ArrayList<>();

        for (int t = 0; t < threads; t++) {
            long seed = t;
            results.add(pool.submit(() -> {
                Random random = new Random(seed);
                start.await();
                long lastTermSeen = 0;
                for (int i = 0; i < operationsPerThread; i++) {
                    long current = state.snapshot().currentTerm();
                    switch (random.nextInt(5)) {
                        case 0 -> state.becomeCandidate();
                        case 1 -> state.observeTerm(current + random.nextInt(2));
                        case 2 -> state.becomeLeader(current);
                        case 3 -> state.handleVoteRequest(current + random.nextInt(2), "node-" + (2 + random.nextInt(3)));
                        default -> {
                            try {
                                state.acceptLeader(current + 1, "node-2");
                            } catch (IllegalStateException expected) {
                                // Another thread may have made this node leader of current+1 in
                                // between; "node-2 also leads that term" is then a simulated
                                // two-leader case, which acceptLeader must refuse.
                            }
                        }
                    }
                    CoordinationSnapshot s = state.snapshot();
                    assertInvariants(s);
                    assertTrue(s.currentTerm() >= lastTermSeen, "term decreased");
                    lastTermSeen = s.currentTerm();
                    if (s.votedFor() != null) {
                        String first = firstVoteByTerm.putIfAbsent(s.currentTerm(), s.votedFor());
                        if (first != null) {
                            assertEquals(first, s.votedFor(), "vote changed within term " + s.currentTerm());
                        }
                    }
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> result : results) {
            result.get(30, TimeUnit.SECONDS); // rethrows any assertion failure from the worker
        }
        pool.shutdown();
    }

    private static void assertInvariants(CoordinationSnapshot s) {
        if (s.role() == Role.LEADER) {
            assertEquals(SELF, s.leaderId(), "leader must know itself as leader");
        }
        if (s.role() == Role.CANDIDATE) {
            assertEquals(SELF, s.votedFor(), "candidate must have voted for itself");
            assertNull(s.leaderId(), "candidate must not know a leader");
        }
    }
}
