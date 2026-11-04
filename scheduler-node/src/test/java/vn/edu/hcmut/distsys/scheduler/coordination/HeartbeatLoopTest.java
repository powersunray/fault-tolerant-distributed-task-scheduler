package vn.edu.hcmut.distsys.scheduler.coordination;

import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.replication.ReplicatedTaskLog;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Deterministic interleavings of heartbeat startup/ticks with a newer election. */
class HeartbeatLoopTest {
    private static final int NEVER_MS = 3_600_000;

    @Test
    void delayedOldStartupCannotReplaceNewerHeartbeatLoop() {
        var state = new CoordinationState("node-1");
        var peer = new ScriptedPeer();
        try (var timer = new RecordingTimer()) {
            var election = election(state, peer, timer);
            try {
                peer.onHeartbeat = request -> {
                    if (request.getTerm() == 1) {
                        // Term 1's initial send is still on the stack when term 3 wins
                        // and installs its loop. No sleeps or real RPC races are needed.
                        state.observeTerm(2);
                        election.onElectionTimeout();
                    }
                };
                election.start();
                election.onElectionTimeout();

                assertEquals(Role.LEADER, state.snapshot().role());
                assertEquals(3, state.snapshot().currentTerm());
                assertFalse(timer.loops.getFirst().isCancelled(), "Term 3 heartbeat loop was cancelled by term 1");
                assertEquals(1, timer.loops.size(), "The delayed old term must not install another loop");
            } finally {
                election.stop();
            }
        }
    }

    @Test
    void oldTickCannotCancelNewerHeartbeatLoop() {
        var state = new CoordinationState("node-1");
        var peer = new ScriptedPeer();
        try (var timer = new RecordingTimer()) {
            var election = election(state, peer, timer);
            try {
                election.start();
                election.onElectionTimeout();
                Runnable oldTick = timer.ticks.getFirst();
                state.observeTerm(2);
                election.onElectionTimeout();

                oldTick.run();

                assertEquals(2, timer.loops.size());
                assertFalse(timer.loops.getLast().isCancelled());
                assertEquals(Role.LEADER, state.snapshot().role());
                assertEquals(3, state.snapshot().currentTerm());
            } finally {
                election.stop();
            }
        }
    }

    private static ElectionManager election(CoordinationState state, PeerClient peer, RecordingTimer timer) {
        var log = new ReplicatedTaskLog(state, List.of(peer), new InMemoryTaskRepository(), Runnable::run, 1_000);
        return new ElectionManager(state, List.of(peer), log, NEVER_MS, NEVER_MS, NEVER_MS,
                new Random(1), timer, (nodeId, term) -> { });
    }

    private static final class RecordingTimer extends ScheduledThreadPoolExecutor {
        private final List<ScheduledFuture<?>> loops = new ArrayList<>();
        private final List<Runnable> ticks = new ArrayList<>();

        private RecordingTimer() {
            super(1);
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
            var future = super.scheduleAtFixedRate(command, initialDelay, period, unit);
            loops.add(future);
            ticks.add(command);
            return future;
        }
    }

    private static final class ScriptedPeer implements PeerClient {
        private Consumer<AppendEntriesRequest> onHeartbeat = request -> { };

        @Override
        public String peerId() {
            return "node-2";
        }

        @Override
        public CompletableFuture<VoteResponse> requestVote(VoteRequest request) {
            return CompletableFuture.completedFuture(VoteResponse.newBuilder()
                    .setVoteGranted(true).setCurrentTerm(request.getTerm()).build());
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest request) {
            onHeartbeat.accept(request);
            return CompletableFuture.completedFuture(AppendEntriesResponse.newBuilder()
                    .setAccepted(true).setCurrentTerm(request.getTerm()).build());
        }

        @Override
        public void close() {
        }
    }
}
