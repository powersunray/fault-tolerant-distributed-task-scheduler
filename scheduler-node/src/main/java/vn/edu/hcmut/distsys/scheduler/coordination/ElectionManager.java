package vn.edu.hcmut.distsys.scheduler.coordination;

import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;

import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Quorum leader election and leader heartbeats for one scheduler node (spec sections 9, 11.1).
 *
 * <p>A randomized election timer runs on {@code timer}. When it fires on a non-leader, the
 * node becomes candidate for a new term and asks every peer for a vote. Votes are collected
 * as a set of voter IDs per election, so a repeated response can never count twice; a
 * majority of the full cluster makes the node leader if it is still candidate in that term.
 *
 * <p>A leader sends heartbeats to every peer immediately and then every heartbeat interval.
 * A follower that accepts a heartbeat restarts its election timer, so it only starts an
 * election when heartbeats stop (leader suspected failed). Any request or response carrying
 * a higher term makes the node step down; a stepped-down leader stops sending heartbeats on
 * its next tick.
 *
 * <p>Locking: all state changes go through {@link CoordinationState}, whose lock is held
 * only for the duration of one transition. RPCs are sent and answered outside that lock.
 * The timer handles are guarded by this object's monitor; the two locks are never nested.
 */
public final class ElectionManager {

    /** Notified when this node wins an election. Called outside any lock. */
    @FunctionalInterface
    public interface LeadershipListener {
        void onElectedLeader(String nodeId, long term);
    }

    private final CoordinationState state;
    private final List<PeerClient> peers;
    private final int electionTimeoutMinMs;
    private final int electionTimeoutMaxMs;
    private final int heartbeatIntervalMs;
    private final Random random;
    private final ScheduledExecutorService timer;
    private final LeadershipListener listener;
    private final int majority;

    private ScheduledFuture<?> electionTimeout;
    private ScheduledFuture<?> heartbeats;
    private long heartbeatTerm;
    private boolean running;

    public ElectionManager(
            CoordinationState state,
            List<PeerClient> peers,
            int electionTimeoutMinMs,
            int electionTimeoutMaxMs,
            int heartbeatIntervalMs,
            Random random,
            ScheduledExecutorService timer,
            LeadershipListener listener) {
        this.state = Objects.requireNonNull(state, "state");
        this.peers = List.copyOf(peers);
        this.electionTimeoutMinMs = electionTimeoutMinMs;
        this.electionTimeoutMaxMs = electionTimeoutMaxMs;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.random = Objects.requireNonNull(random, "random");
        this.timer = Objects.requireNonNull(timer, "timer");
        this.listener = Objects.requireNonNull(listener, "listener");
        this.majority = (this.peers.size() + 1) / 2 + 1;
    }

    /** Cluster size including this node, divided by two, plus one. */
    public int majority() {
        return majority;
    }

    public synchronized void start() {
        running = true;
        resetElectionTimer();
    }

    private synchronized boolean isRunning() {
        return running;
    }

    public synchronized void stop() {
        running = false;
        if (electionTimeout != null) {
            electionTimeout.cancel(false);
            electionTimeout = null;
        }
        if (heartbeats != null) {
            heartbeats.cancel(false);
            heartbeats = null;
        }
    }

    /**
     * Restart the election timer with a fresh random timeout in [min, max]. Called when an
     * election starts (so a failed one is retried) and whenever this node grants a vote.
     */
    public synchronized void resetElectionTimer() {
        if (!running) {
            return;
        }
        if (electionTimeout != null) {
            electionTimeout.cancel(false);
        }
        long delayMs = electionTimeoutMinMs
                + random.nextInt(electionTimeoutMaxMs - electionTimeoutMinMs + 1);
        electionTimeout = timer.schedule(this::onElectionTimeout, delayMs, TimeUnit.MILLISECONDS);
    }

    /** Server side of RequestVote. */
    public VoteResponse handleRequestVote(VoteRequest request) {
        VoteDecision decision = state.handleVoteRequest(request.getTerm(), request.getCandidateId());
        if (decision.granted()) {
            // A node that just voted should give that candidate time to win before
            // starting its own election.
            resetElectionTimer();
        }
        return VoteResponse.newBuilder()
                .setVoteGranted(decision.granted())
                .setCurrentTerm(decision.currentTerm())
                .build();
    }

    /** Server side of SendHeartbeat. */
    public SchedulerHeartbeatResponse handleHeartbeat(SchedulerHeartbeatRequest request) {
        HeartbeatDecision decision = state.handleHeartbeat(request.getTerm(), request.getLeaderId());
        if (decision.accepted()) {
            resetElectionTimer(); // the leader is alive: postpone our own election
            if (decision.newLeader()) {
                System.out.println("[Heartbeat] " + state.nodeId() + " following leader "
                        + request.getLeaderId() + " for term " + decision.currentTerm());
            }
        }
        return SchedulerHeartbeatResponse.newBuilder()
                .setAccepted(decision.accepted())
                .setCurrentTerm(decision.currentTerm())
                .build();
    }

    /** Election timeout fired. Package-private so tests can trigger it without waiting. */
    void onElectionTimeout() {
        if (!isRunning()) {
            return; // stopped while this timeout was already firing
        }
        OptionalLong candidateTerm = state.becomeCandidate();
        // Re-arm in every case: a failed (split) election is retried after a new random
        // delay, and a leader that later steps down must not be left without a timer.
        resetElectionTimer();
        if (candidateTerm.isEmpty()) {
            return;
        }
        long term = candidateTerm.getAsLong();
        System.out.println("[Election] " + state.nodeId()
                + " election timeout, leader suspected; starting election for term " + term);
        startElection(term);
    }

    private void startElection(long term) {
        Set<String> votes = ConcurrentHashMap.newKeySet();
        votes.add(state.nodeId());
        if (votes.size() >= majority) {
            becomeLeaderIfStillCandidate(term, votes);
            return;
        }
        VoteRequest request = VoteRequest.newBuilder()
                .setCandidateId(state.nodeId())
                .setTerm(term)
                .build();
        for (PeerClient peer : peers) {
            peer.requestVote(request).whenComplete((response, error) -> {
                if (error != null) {
                    return; // no answer in time: suspected unreachable, nothing to count
                }
                onVoteResponse(term, peer.peerId(), response, votes);
            });
        }
    }

    private void onVoteResponse(long term, String voterId, VoteResponse response, Set<String> votes) {
        if (state.observeTerm(response.getCurrentTerm())) {
            System.out.println("[Election] " + state.nodeId() + " stepped down: " + voterId
                    + " is in term " + response.getCurrentTerm());
            return;
        }
        if (!response.getVoteGranted()) {
            return;
        }
        votes.add(voterId);
        if (votes.size() >= majority) {
            becomeLeaderIfStillCandidate(term, votes);
        }
    }

    private void becomeLeaderIfStillCandidate(long term, Set<String> votes) {
        if (state.becomeLeader(term)) {
            System.out.println("[Election] " + state.nodeId() + " became LEADER for term " + term
                    + " with votes from " + votes);
            startHeartbeats(term);
            listener.onElectedLeader(state.nodeId(), term);
        }
    }

    /**
     * Assert leadership right away, before any peer's election timer can fire, then keep
     * sending heartbeats every interval while this node is still leader of {@code term}.
     */
    private void startHeartbeats(long term) {
        sendHeartbeats(term);
        synchronized (this) {
            // A newer election may install its loop while this term's initial send is in flight.
            if (!running || term < heartbeatTerm) {
                return;
            }
            if (heartbeats != null) {
                heartbeats.cancel(false);
            }
            heartbeatTerm = term;
            heartbeats = timer.scheduleAtFixedRate(() -> heartbeatTick(term),
                    heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
        }
    }

    private void heartbeatTick(long term) {
        CoordinationSnapshot snapshot = state.snapshot();
        if (snapshot.role() != Role.LEADER || snapshot.currentTerm() != term) {
            cancelHeartbeats(term); // stepped down since the last tick
            return;
        }
        sendHeartbeats(term);
    }

    private synchronized void cancelHeartbeats(long term) {
        // Only the loop of this term: a newer term may already have started its own loop.
        if (heartbeats != null && heartbeatTerm == term) {
            heartbeats.cancel(false);
            heartbeats = null;
        }
    }

    /** One heartbeat round to every peer. Package-private so tests can trigger it. */
    void sendHeartbeats(long term) {
        SchedulerHeartbeatRequest request = SchedulerHeartbeatRequest.newBuilder()
                .setLeaderId(state.nodeId())
                .setTerm(term)
                .build();
        for (PeerClient peer : peers) {
            peer.sendHeartbeat(request).whenComplete((response, error) -> {
                if (error != null) {
                    return; // no answer in time: peer suspected unreachable, keep sending
                }
                if (state.observeTerm(response.getCurrentTerm())) {
                    System.out.println("[Heartbeat] " + state.nodeId() + " stepped down: "
                            + peer.peerId() + " is in term " + response.getCurrentTerm());
                }
            });
        }
    }
}
