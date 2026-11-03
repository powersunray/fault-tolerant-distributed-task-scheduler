package vn.edu.hcmut.distsys.scheduler.replication;

import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.LogEntry;
import vn.edu.hcmut.distsys.proto.NoOpEvent;
import vn.edu.hcmut.distsys.proto.TaskEvent;
import vn.edu.hcmut.distsys.proto.TaskSubmittedEvent;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.PeerClient;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Log rules with scripted peers on the caller's thread, so every interleaving is explicit. */
class ReplicatedTaskLogTest {
    private final CoordinationState state = new CoordinationState("node-1");
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();

    private ReplicatedTaskLog logWith(PeerClient... peers) {
        return new ReplicatedTaskLog(state, List.of(peers), tasks, Runnable::run, 60_000);
    }

    private void lead(ReplicatedTaskLog log) {
        synchronized (state) {
            assertTrue(state.becomeLeader(state.becomeCandidate().orElseThrow()));
            log.onElected(state.snapshot().currentTerm());
        }
    }

    private static TaskEvent submitted(String id) {
        return TaskEvent.newBuilder().setSubmitted(TaskSubmittedEvent.newBuilder()
                .setTaskId(id).setClientRequestId("req-" + id).setPayload("p").setAtMs(1)).build();
    }

    private static LogEntry entry(long index, long term, TaskEvent event) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).setEvent(event).build();
    }

    private static TaskEvent noOp() {
        return TaskEvent.newBuilder().setNoOp(NoOpEvent.getDefaultInstance()).build();
    }

    private static AppendEntriesRequest append(long term, long prevIndex, long prevTerm, long commit, LogEntry... entries) {
        return AppendEntriesRequest.newBuilder().setLeaderId("node-2").setTerm(term)
                .setPrevLogIndex(prevIndex).setPrevLogTerm(prevTerm).setLeaderCommit(commit)
                .addAllEntries(List.of(entries)).build();
    }

    // --- follower append validation ---

    @Test
    void rejectsWhenPreviousEntryIsMissing() {
        var log = logWith();
        assertFalse(log.appendFromLeader(append(1, 1, 1, 0, entry(2, 1, noOp()))));
        assertEquals(0, log.lastLogIndex());
    }

    @Test
    void rejectsWhenPreviousEntryHasAnotherTerm() {
        var log = logWith();
        assertTrue(log.appendFromLeader(append(1, 0, 0, 0, entry(1, 1, noOp()))));
        assertFalse(log.appendFromLeader(append(2, 1, 2, 0, entry(2, 2, noOp()))));
        assertEquals(1, log.lastLogIndex());
    }

    @Test
    void conflictingSuffixIsReplacedButMatchingEntriesAreKept() {
        var log = logWith();
        assertTrue(log.appendFromLeader(append(1, 0, 0, 0, entry(1, 1, noOp()), entry(2, 1, noOp()), entry(3, 1, noOp()))));
        assertTrue(log.appendFromLeader(append(2, 1, 1, 0, entry(2, 2, noOp()))));
        assertEquals(2, log.lastLogIndex());
        assertEquals(2, log.lastLogTerm());
    }

    @Test
    void reorderedOlderRequestDoesNotTruncateNewerEntries() {
        var log = logWith();
        assertTrue(log.appendFromLeader(append(1, 0, 0, 0, entry(1, 1, noOp()), entry(2, 1, noOp()))));
        assertTrue(log.appendFromLeader(append(1, 0, 0, 0, entry(1, 1, noOp()))));
        assertEquals(2, log.lastLogIndex());
    }

    @Test
    void commitIsCappedAtLastEntryThisRequestVerified() {
        var log = logWith();
        assertTrue(log.appendFromLeader(append(1, 0, 0, 0, entry(1, 1, noOp()), entry(2, 1, noOp()))));
        // Leader committed 5, but only index 1 is known to match the leader here.
        assertTrue(log.appendFromLeader(append(1, 0, 0, 5, entry(1, 1, noOp()))));
        assertEquals(1, log.commitIndex());
    }

    @Test
    void committedEntriesAreAppliedInOrderAndUncommittedOnesAreNot() {
        var log = logWith();
        assertTrue(log.appendFromLeader(append(1, 0, 0, 1, entry(1, 1, submitted("a")), entry(2, 1, submitted("b")))));
        assertTrue(tasks.findByTaskId("a").isPresent());
        assertTrue(tasks.findByTaskId("b").isEmpty(), "index 2 is not committed");
    }

    @Test
    void refusesToOverwriteACommittedEntry() {
        var log = logWith();
        assertTrue(log.appendFromLeader(append(1, 0, 0, 1, entry(1, 1, noOp()))));
        assertThrows(IllegalStateException.class, () -> log.appendFromLeader(append(2, 0, 0, 0, entry(1, 2, noOp()))));
    }

    // --- majority commit on the leader ---

    @Test
    void entryCommitsOnlyAfterMajorityAndAnswersThenWithTheAppliedTask() throws Exception {
        var peer2 = new ManualPeer("node-2");
        var peer3 = new ManualPeer("node-3");
        var peer4 = new ManualPeer("node-4");
        var peer5 = new ManualPeer("node-5");
        var log = logWith(peer2, peer3, peer4, peer5);
        lead(log);
        log.replicate(1);
        CompletableFuture<TaskEventOutcome> proposal = log.propose(submitted("a"));

        peer2.acceptAll(1); // the no-op
        peer2.acceptAll(1); // the proposal
        peer3.acceptAll(1); // the no-op: index 1 commits, index 2 is on 2 of 5 nodes
        assertEquals(1, log.commitIndex());
        assertFalse(proposal.isDone(), "2 of 5 copies is not a majority");
        assertTrue(tasks.findByTaskId("a").isEmpty());

        peer3.acceptAll(1);
        assertTrue(proposal.isDone());
        assertEquals("a", proposal.get().task().taskId());
        assertEquals(2, log.commitIndex());
    }

    @Test
    void entryOfOlderTermIsNotCommittedByCountingReplicas() {
        // Raft section 5.4.2 (Figure 8): a majority holding an old entry does not make it safe.
        var peer2 = new ManualPeer("node-2");
        var peer3 = new ManualPeer("node-3");
        var log = logWith(peer2, peer3);
        // A full batch of term-1 entries, so one request can carry only old entries.
        for (int i = 1; i <= 100; i++) {
            assertTrue(log.appendFromLeader(append(1, i - 1, i == 1 ? 0 : 1, 0, entry(i, 1, submitted("old-" + i)))));
        }
        state.observeTerm(1);
        lead(log); // term 2; no-op at index 101
        log.replicate(2);
        peer2.answer(AppendEntriesResponse.newBuilder().setAccepted(false).setCurrentTerm(2).build());
        assertEquals(100, peer2.requests.getLast().getEntriesCount());
        assertTrue(peer2.requests.getLast().getEntries(99).getEvent().hasSubmitted());

        peer2.acceptAll(2); // now 2 of 3 nodes hold indexes 1..100, none of them from term 2

        assertEquals(0, log.commitIndex());
        assertTrue(tasks.findByTaskId("old-1").isEmpty());

        peer2.acceptAll(2); // the no-op reaches a majority: everything before it commits with it

        assertEquals(101, log.commitIndex());
        assertTrue(tasks.findByTaskId("old-1").isPresent());
    }

    @Test
    void currentTermEntryCommitsEarlierTermEntryWithIt() {
        var peer2 = new ManualPeer("node-2");
        var peer3 = new ManualPeer("node-3");
        var log = logWith(peer2, peer3);
        assertTrue(log.appendFromLeader(append(1, 0, 0, 0, entry(1, 1, submitted("old")))));
        state.observeTerm(1);
        lead(log);
        log.replicate(2);
        assertFalse(log.isReady(), "the no-op has not committed yet");

        peer2.acceptAll(2);

        assertEquals(2, log.commitIndex());
        assertTrue(tasks.findByTaskId("old").isPresent());
        assertTrue(log.isReady());
    }

    @Test
    void nonLeaderCannotPropose() throws Exception {
        var log = logWith(new ManualPeer("node-2"));
        var failure = assertThrows(ExecutionException.class, () -> log.propose(submitted("a")).get(1, TimeUnit.SECONDS));
        assertInstanceOf(NotLeaderException.class, failure.getCause());
        assertEquals(0, log.lastLogIndex());
    }

    @Test
    void higherTermInResponseStepsDownAndStopsCommitting() {
        var peer2 = new ManualPeer("node-2");
        var log = logWith(peer2, new ManualPeer("node-3"));
        lead(log);
        log.replicate(1);
        peer2.answer(AppendEntriesResponse.newBuilder().setAccepted(false).setCurrentTerm(9).build());
        assertEquals(9, state.snapshot().currentTerm());
        assertFalse(log.isReady());
        assertEquals(0, log.commitIndex());
    }

    @Test
    void proposalWithoutMajorityTimesOutAndEntryStaysUncommitted() {
        var log = new ReplicatedTaskLog(state, List.of(new ManualPeer("node-2"), new ManualPeer("node-3")),
                tasks, Runnable::run, 50);
        lead(log);
        var failure = assertThrows(ExecutionException.class, () -> log.propose(submitted("a")).get(5, TimeUnit.SECONDS));
        assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
        assertTrue(tasks.findByTaskId("a").isEmpty());
    }

    @Test
    void overwrittenProposalFailsAndIsNotCompletedByTheNewEntryAtItsIndex() throws Exception {
        var log = logWith(new ManualPeer("node-2"), new ManualPeer("node-3"));
        lead(log); // no-op at index 1, term 1
        CompletableFuture<TaskEventOutcome> proposal = log.propose(submitted("mine"));

        // A newer leader that never saw index 2 overwrites it, and commits its own entry there.
        synchronized (state) {
            state.handleHeartbeat(2, "node-2");
            assertTrue(log.appendFromLeader(append(2, 1, 1, 2, entry(2, 2, submitted("theirs")))));
        }

        var failure = assertThrows(ExecutionException.class, () -> proposal.get(1, TimeUnit.SECONDS));
        assertInstanceOf(NotLeaderException.class, failure.getCause());
        assertEquals("node-2", ((NotLeaderException) failure.getCause()).leaderHint());
        assertTrue(tasks.findByTaskId("mine").isEmpty());
        assertTrue(tasks.findByTaskId("theirs").isPresent());
    }

    // --- catch-up ---

    @Test
    void rejectionWithFollowerLengthSkipsDirectlyToWhatItNeeds() {
        var peer2 = new ManualPeer("node-2");
        var log = logWith(peer2, new ManualPeer("node-3"));
        // This node holds five old entries before it leads.
        for (int i = 1; i <= 5; i++) {
            assertTrue(log.appendFromLeader(append(1, i - 1, i == 1 ? 0 : 1, 0, entry(i, 1, noOp()))));
        }
        state.observeTerm(1);
        lead(log);
        log.replicate(2);
        assertEquals(5, peer2.requests.getLast().getPrevLogIndex());

        peer2.answer(AppendEntriesResponse.newBuilder().setAccepted(false).setCurrentTerm(2).setLastLogIndex(2).build());

        assertEquals(2, peer2.requests.getLast().getPrevLogIndex());
        assertEquals(4, peer2.requests.getLast().getEntriesCount(), "indexes 3, 4, 5 and the no-op");
    }

    @Test
    void followerThatRestartedEmptyIsSentEverythingAgain() {
        var peer2 = new ManualPeer("node-2");
        var peer3 = new ManualPeer("node-3");
        var log = logWith(peer2, peer3);
        lead(log);
        log.replicate(1);
        peer2.acceptAll(1);
        log.propose(submitted("a"));
        peer3.acceptAll(1);

        // Peer 2 restarted: it refuses prev index 1 and reports an empty log.
        peer2.answer(AppendEntriesResponse.newBuilder().setAccepted(false).setCurrentTerm(1).setLastLogIndex(0).build());

        assertEquals(0, peer2.requests.getLast().getPrevLogIndex());
        assertEquals(2, peer2.requests.getLast().getEntriesCount());
    }

    /** Records requests and answers only when the test says so. */
    private static final class ManualPeer implements PeerClient {
        private final String id;
        final List<AppendEntriesRequest> requests = new ArrayList<>();
        private final List<CompletableFuture<AppendEntriesResponse>> pending = new ArrayList<>();

        ManualPeer(String id) {
            this.id = id;
        }

        void acceptAll(long term) {
            answer(AppendEntriesResponse.newBuilder().setAccepted(true).setCurrentTerm(term).build());
        }

        void answer(AppendEntriesResponse response) {
            pending.removeFirst().complete(response);
        }

        @Override
        public String peerId() {
            return id;
        }

        @Override
        public CompletableFuture<VoteResponse> requestVote(VoteRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest request) {
            requests.add(request);
            var future = new CompletableFuture<AppendEntriesResponse>();
            pending.add(future);
            return future;
        }

        @Override
        public void close() {
        }
    }
}
