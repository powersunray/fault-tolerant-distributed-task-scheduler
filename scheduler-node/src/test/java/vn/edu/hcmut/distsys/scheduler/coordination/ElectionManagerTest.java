package vn.edu.hcmut.distsys.scheduler.coordination;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Election logic with scripted peers. The election timer is set to one hour and each test
 * fires the timeout by hand, so nothing depends on real timing.
 */
class ElectionManagerTest {

    private static final int NEVER_MS = 3_600_000;

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final CoordinationState state = new CoordinationState("node-1");
    private final List<Long> electedTerms = new ArrayList<>();
    private ElectionManager election;

    @AfterEach
    void tearDown() {
        if (election != null) {
            election.stop();
        }
        timer.shutdownNow();
    }

    @Test
    void majorityIsComputedOverWholeCluster() {
        assertEquals(2, newElection(peers(2, ScriptedPeer::grant)).majority()); // 3 nodes
        assertEquals(3, newElection(peers(4, ScriptedPeer::grant)).majority()); // 5 nodes
        assertEquals(2, newElection(peers(1, ScriptedPeer::grant)).majority()); // 2 nodes
    }

    @Test
    void timeoutStartsElectionAndAsksEveryPeerForItsVoteInTheNewTerm() {
        List<ScriptedPeer> peers = peers(2, ScriptedPeer::deny);
        startElection(peers).onElectionTimeout();

        for (ScriptedPeer peer : peers) {
            assertEquals(List.of(VoteRequest.newBuilder().setCandidateId("node-1").setTerm(1).build()),
                    peer.requests);
        }
        assertEquals(new CoordinationSnapshot(Role.CANDIDATE, 1, "node-1", null), state.snapshot());
    }

    @Test
    void oneGrantedVotePlusOwnVoteWinsInThreeNodeCluster() {
        startElection(List.of(ScriptedPeer.grant("node-2"), ScriptedPeer.deny("node-3"))).onElectionTimeout();

        assertEquals(Role.LEADER, state.snapshot().role());
        assertEquals(List.of(1L), electedTerms);
    }

    @Test
    void noMajorityLeavesNodeCandidate() {
        startElection(peers(2, ScriptedPeer::deny)).onElectionTimeout();

        assertEquals(Role.CANDIDATE, state.snapshot().role());
        assertTrue(electedTerms.isEmpty());
    }

    @Test
    void unreachablePeersCountAsNoVote() {
        startElection(peers(2, ScriptedPeer::unreachable)).onElectionTimeout();

        assertEquals(Role.CANDIDATE, state.snapshot().role());
    }

    @Test
    void sameVoterCountsOnlyOnceEvenIfItAnswersTwice() {
        // 5-node cluster needs 3 votes; node-2 answering twice must not supply the third.
        ScriptedPeer twice = ScriptedPeer.grant("node-2");
        ScriptedPeer twiceAgain = new ScriptedPeer("node-2", request -> grantResponse(request.getTerm()));
        startElection(List.of(twice, twiceAgain, ScriptedPeer.deny("node-4"), ScriptedPeer.deny("node-5")))
                .onElectionTimeout();

        assertEquals(Role.CANDIDATE, state.snapshot().role());
    }

    @Test
    void higherTermInResponseMakesCandidateStepDown() {
        ScriptedPeer newer = new ScriptedPeer("node-2", request ->
                CompletableFuture.completedFuture(
                        VoteResponse.newBuilder().setVoteGranted(false).setCurrentTerm(7).build()));
        startElection(List.of(newer, ScriptedPeer.deny("node-3"))).onElectionTimeout();

        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 7, null, null), state.snapshot());
    }

    @Test
    void voteArrivingAfterNodeMovedToNewerTermDoesNotMakeLeader() {
        CompletableFuture<VoteResponse> slowVote = new CompletableFuture<>();
        ScriptedPeer slow = new ScriptedPeer("node-2", request -> slowVote);
        startElection(List.of(slow, ScriptedPeer.deny("node-3"))).onElectionTimeout(); // term 1

        state.observeTerm(2); // a newer term arrives first
        slowVote.complete(grantResponse(1).join()); // then the term-1 vote

        assertEquals(Role.FOLLOWER, state.snapshot().role());
        assertTrue(electedTerms.isEmpty());
    }

    @Test
    void leaderDoesNotStartNewElectionOnTimeout() {
        List<ScriptedPeer> peers = peers(2, ScriptedPeer::grant);
        ElectionManager manager = startElection(peers);
        manager.onElectionTimeout(); // wins term 1

        manager.onElectionTimeout();

        assertEquals(new CoordinationSnapshot(Role.LEADER, 1, "node-1", "node-1"), state.snapshot());
        assertEquals(1, peers.get(0).requests.size());
    }

    @Test
    void grantingAVoteAnswersWithVoterTerm() {
        ElectionManager manager = startElection(List.of());

        VoteResponse response = manager.handleRequestVote(
                VoteRequest.newBuilder().setCandidateId("node-2").setTerm(4).build());

        assertTrue(response.getVoteGranted());
        assertEquals(4, response.getCurrentTerm());
    }

    @Test
    void stoppedManagerIgnoresTimeout() {
        ElectionManager manager = startElection(peers(2, ScriptedPeer::grant));
        manager.stop();

        manager.onElectionTimeout();

        assertEquals(0, state.snapshot().currentTerm());
        assertFalse(state.snapshot().role() == Role.LEADER);
    }

    @Test
    void newLeaderSendsHeartbeatToEveryPeerImmediately() {
        List<ScriptedPeer> peers = peers(2, ScriptedPeer::grant);
        startElection(peers).onElectionTimeout(); // wins term 1

        SchedulerHeartbeatRequest expected =
                SchedulerHeartbeatRequest.newBuilder().setLeaderId("node-1").setTerm(1).build();
        for (ScriptedPeer peer : peers) {
            assertEquals(List.of(expected), peer.heartbeats);
        }
    }

    @Test
    void leaderStepsDownWhenHeartbeatReplyCarriesHigherTerm() {
        ScriptedPeer newer = ScriptedPeer.grant("node-2").answeringHeartbeatsWithTerm(5);
        startElection(List.of(newer, ScriptedPeer.grant("node-3"))).onElectionTimeout();

        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 5, null, null), state.snapshot());
    }

    @Test
    void followerAcceptsHeartbeatAndRecordsLeader() {
        ElectionManager manager = startElection(List.of());

        SchedulerHeartbeatResponse response = manager.handleHeartbeat(
                SchedulerHeartbeatRequest.newBuilder().setLeaderId("node-2").setTerm(3).build());

        assertTrue(response.getAccepted());
        assertEquals(3, response.getCurrentTerm());
        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 3, null, "node-2"), state.snapshot());
    }

    @Test
    void candidateReturnsToFollowerOnHeartbeatFromWinnerOfSameTerm() {
        ElectionManager manager = startElection(peers(2, ScriptedPeer::deny));
        manager.onElectionTimeout(); // candidate in term 1

        assertTrue(manager.handleHeartbeat(
                SchedulerHeartbeatRequest.newBuilder().setLeaderId("node-2").setTerm(1).build()).getAccepted());
        assertEquals(new CoordinationSnapshot(Role.FOLLOWER, 1, "node-1", "node-2"), state.snapshot());
    }

    @Test
    void staleHeartbeatIsRejectedWithCurrentTerm() {
        ElectionManager manager = startElection(List.of());
        state.observeTerm(4);

        SchedulerHeartbeatResponse response = manager.handleHeartbeat(
                SchedulerHeartbeatRequest.newBuilder().setLeaderId("node-2").setTerm(3).build());

        assertFalse(response.getAccepted());
        assertEquals(4, response.getCurrentTerm());
        assertEquals(null, state.snapshot().leaderId());
    }

    private ElectionManager startElection(List<ScriptedPeer> peers) {
        ElectionManager manager = newElection(peers);
        manager.start();
        return manager;
    }

    private ElectionManager newElection(List<ScriptedPeer> peers) {
        election = new ElectionManager(state, new ArrayList<>(peers), NEVER_MS, NEVER_MS, NEVER_MS,
                new Random(1), timer, (nodeId, term) -> electedTerms.add(term));
        return election;
    }

    private static List<ScriptedPeer> peers(int count, Function<String, ScriptedPeer> factory) {
        List<ScriptedPeer> peers = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            peers.add(factory.apply("node-" + (i + 2)));
        }
        return peers;
    }

    private static CompletableFuture<VoteResponse> grantResponse(long term) {
        return CompletableFuture.completedFuture(
                VoteResponse.newBuilder().setVoteGranted(true).setCurrentTerm(term).build());
    }

    /**
     * Peer whose answer to each vote request is decided by a script; it accepts heartbeats
     * unless given a heartbeat script. Records every request.
     */
    private static final class ScriptedPeer implements PeerClient {
        private final String id;
        private final Function<VoteRequest, CompletableFuture<VoteResponse>> script;
        private Function<SchedulerHeartbeatRequest, CompletableFuture<SchedulerHeartbeatResponse>> heartbeatScript =
                request -> CompletableFuture.completedFuture(SchedulerHeartbeatResponse.newBuilder()
                        .setAccepted(true).setCurrentTerm(request.getTerm()).build());
        final List<VoteRequest> requests = new ArrayList<>();
        final List<SchedulerHeartbeatRequest> heartbeats = new ArrayList<>();

        ScriptedPeer(String id, Function<VoteRequest, CompletableFuture<VoteResponse>> script) {
            this.id = id;
            this.script = script;
        }

        ScriptedPeer answeringHeartbeatsWithTerm(long term) {
            heartbeatScript = request -> CompletableFuture.completedFuture(SchedulerHeartbeatResponse.newBuilder()
                    .setAccepted(false).setCurrentTerm(term).build());
            return this;
        }

        @Override
        public CompletableFuture<SchedulerHeartbeatResponse> sendHeartbeat(SchedulerHeartbeatRequest request) {
            heartbeats.add(request);
            return heartbeatScript.apply(request);
        }

        static ScriptedPeer grant(String id) {
            return new ScriptedPeer(id, request -> grantResponse(request.getTerm()));
        }

        static ScriptedPeer deny(String id) {
            return new ScriptedPeer(id, request -> CompletableFuture.completedFuture(
                    VoteResponse.newBuilder().setVoteGranted(false).setCurrentTerm(request.getTerm()).build()));
        }

        static ScriptedPeer unreachable(String id) {
            return new ScriptedPeer(id, request -> CompletableFuture.failedFuture(new RuntimeException("timeout")));
        }

        @Override
        public String peerId() {
            return id;
        }

        @Override
        public CompletableFuture<VoteResponse> requestVote(VoteRequest request) {
            requests.add(request);
            return script.apply(request);
        }

        @Override
        public void close() {
        }
    }
}
