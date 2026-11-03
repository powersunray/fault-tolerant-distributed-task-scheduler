package vn.edu.hcmut.distsys.scheduler.replication;

import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.LogEntry;
import vn.edu.hcmut.distsys.proto.NoOpEvent;
import vn.edu.hcmut.distsys.proto.TaskEvent;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.LogReplication;
import vn.edu.hcmut.distsys.scheduler.coordination.PeerClient;
import vn.edu.hcmut.distsys.scheduler.coordination.Role;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Replicated scheduler-state log with majority commit (spec section 10). The repository is
 * written only here, by applying committed entries in index order, so every node that has
 * applied index N holds the same task state.
 *
 * <p>Locking: all log state is guarded by the {@link CoordinationState} monitor, so role, term
 * and log change together. Lock order is coordination -> repository. RPCs and future completions
 * never run under the monitor: they go through {@code sender}, which must not run tasks inline
 * in production; an inline executor is only for single-threaded tests.
 *
 * <p>The log is in memory only: a restarted node rejoins empty and is caught up by the leader.
 * See spec section 10.6 for what that gives up.
 */
public final class ReplicatedTaskLog implements LogReplication, TaskEventProposer {
    private static final Logger LOGGER = Logger.getLogger(ReplicatedTaskLog.class.getName());
    private static final int MAX_ENTRIES_PER_REQUEST = 100;

    private final CoordinationState state;
    private final List<PeerClient> peers;
    private final InMemoryTaskRepository tasks;
    private final Executor sender;
    private final long commitTimeoutMs;
    private final int majority;

    private final List<LogEntry> log = new ArrayList<>();
    private final Map<Long, CompletableFuture<TaskEventOutcome>> waiters = new ConcurrentHashMap<>();
    private final Map<String, PeerProgress> progress = new HashMap<>();
    private long commitIndex;
    private long leaderTerm;
    private long readyIndex;

    public ReplicatedTaskLog(CoordinationState state, List<PeerClient> peers, InMemoryTaskRepository tasks,
                             Executor sender, long commitTimeoutMs) {
        this.state = Objects.requireNonNull(state, "state");
        this.peers = List.copyOf(peers);
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.sender = Objects.requireNonNull(sender, "sender");
        this.commitTimeoutMs = commitTimeoutMs;
        this.majority = (this.peers.size() + 1) / 2 + 1;
    }

    @Override
    public CompletableFuture<TaskEventOutcome> propose(TaskEvent event) {
        Objects.requireNonNull(event, "event");
        CompletableFuture<TaskEventOutcome> waiter = new CompletableFuture<>();
        long term;
        List<Runnable> completions;
        synchronized (state) {
            var snapshot = state.snapshot();
            if (snapshot.role() != Role.LEADER || leaderTerm != snapshot.currentTerm()) {
                return CompletableFuture.failedFuture(new NotLeaderException(snapshot.leaderId()));
            }
            term = snapshot.currentTerm();
            long index = lastLogIndex() + 1;
            log.add(LogEntry.newBuilder().setIndex(index).setTerm(term).setEvent(event).build());
            waiters.put(index, waiter);
            waiter.whenComplete((outcome, error) -> waiters.remove(index, waiter));
            completions = advanceCommit();
        }
        sender.execute(() -> {
            completions.forEach(Runnable::run);
            replicate(term);
        });
        return waiter.orTimeout(commitTimeoutMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public boolean isReady() {
        synchronized (state) {
            var snapshot = state.snapshot();
            return snapshot.role() == Role.LEADER && leaderTerm == snapshot.currentTerm()
                    && commitIndex >= readyIndex;
        }
    }

    @Override
    public long lastLogIndex() {
        synchronized (state) {
            return log.size();
        }
    }

    @Override
    public long lastLogTerm() {
        synchronized (state) {
            return termAt(log.size());
        }
    }

    public long commitIndex() {
        synchronized (state) {
            return commitIndex;
        }
    }

    /**
     * Commit only advances over entries of the leader's own term, and an older leader's entries
     * may be uncommitted here. The no-op gives this term an entry to commit, which commits all
     * entries before it, and marks the point after which this leader's state is complete.
     */
    @Override
    public void onElected(long term) {
        synchronized (state) {
            leaderTerm = term;
            progress.clear();
            for (PeerClient peer : peers) {
                progress.put(peer.peerId(), new PeerProgress(log.size() + 1));
            }
            readyIndex = log.size() + 1;
            log.add(LogEntry.newBuilder()
                    .setIndex(readyIndex)
                    .setTerm(term)
                    .setEvent(TaskEvent.newBuilder().setNoOp(NoOpEvent.getDefaultInstance()))
                    .build());
            deliver(advanceCommit());
        }
    }

    @Override
    public boolean appendFromLeader(AppendEntriesRequest request) {
        synchronized (state) {
            long prevIndex = request.getPrevLogIndex();
            if (prevIndex > log.size() || termAt(prevIndex) != request.getPrevLogTerm()) {
                return false;
            }
            for (LogEntry entry : request.getEntriesList()) {
                long index = entry.getIndex();
                if (index <= log.size() && termAt(index) == entry.getTerm()) {
                    continue; // already stored: a retry or an out-of-order older request
                }
                if (index <= log.size()) {
                    truncateFrom(index);
                }
                log.add(entry);
            }
            long lastNew = prevIndex + request.getEntriesCount();
            long newCommit = Math.min(request.getLeaderCommit(), lastNew);
            if (newCommit > commitIndex) {
                deliver(commitUpTo(newCommit));
            }
            return true;
        }
    }

    /** Keeps a stale or conflicting suffix out; committed entries can never be in it. */
    private void truncateFrom(long index) {
        if (index <= commitIndex) {
            throw new IllegalStateException("Refusing to overwrite committed index " + index
                    + " (commit index " + commitIndex + ")");
        }
        List<Runnable> failures = new ArrayList<>();
        String leader = state.snapshot().leaderId();
        for (long i = index; i <= log.size(); i++) {
            // Removed now: a new entry at this index must not complete the old proposal.
            var waiter = waiters.remove(i);
            if (waiter != null) {
                failures.add(() -> waiter.completeExceptionally(new NotLeaderException(leader)));
            }
        }
        log.subList((int) index - 1, log.size()).clear();
        deliver(failures);
    }

    @Override
    public void replicate(long term) {
        peers.forEach(peer -> sendTo(peer, term));
    }

    /** At most one request per peer is in flight; its response triggers the next if more is due. */
    private void sendTo(PeerClient peer, long term) {
        AppendEntriesRequest request;
        PeerProgress peerProgress;
        synchronized (state) {
            var snapshot = state.snapshot();
            if (snapshot.role() != Role.LEADER || snapshot.currentTerm() != term || leaderTerm != term) {
                return;
            }
            peerProgress = progress.get(peer.peerId());
            if (peerProgress.inFlight) {
                return;
            }
            peerProgress.inFlight = true;
            request = buildRequest(term, peerProgress.nextIndex);
        }
        CompletableFuture<AppendEntriesResponse> call;
        try {
            call = peer.appendEntries(request);
        } catch (RuntimeException exception) {
            call = CompletableFuture.failedFuture(exception);
        }
        call.whenComplete((response, error) -> onResponse(peer, peerProgress, term, request, response, error));
    }

    private AppendEntriesRequest buildRequest(long term, long nextIndex) {
        long prevIndex = nextIndex - 1;
        int to = (int) Math.min(log.size(), prevIndex + MAX_ENTRIES_PER_REQUEST);
        return AppendEntriesRequest.newBuilder()
                .setLeaderId(state.nodeId())
                .setTerm(term)
                .setPrevLogIndex(prevIndex)
                .setPrevLogTerm(termAt(prevIndex))
                .addAllEntries(log.subList((int) prevIndex, to))
                .setLeaderCommit(commitIndex)
                .build();
    }

    private void onResponse(PeerClient peer, PeerProgress peerProgress, long term, AppendEntriesRequest request,
                            AppendEntriesResponse response, Throwable error) {
        boolean sendMore;
        List<Runnable> completions = List.of();
        synchronized (state) {
            peerProgress.inFlight = false;
            if (error != null) {
                return; // no answer in time: peer suspected unreachable, the next round retries
            }
            if (state.observeTerm(response.getCurrentTerm())) {
                System.out.println("[Replication] " + state.nodeId() + " stepped down: "
                        + peer.peerId() + " is in term " + response.getCurrentTerm());
                return;
            }
            var snapshot = state.snapshot();
            if (snapshot.role() != Role.LEADER || snapshot.currentTerm() != term || leaderTerm != term) {
                return;
            }
            if (response.getAccepted()) {
                long acknowledged = request.getPrevLogIndex() + request.getEntriesCount();
                peerProgress.matchIndex = Math.max(peerProgress.matchIndex, acknowledged);
                peerProgress.nextIndex = peerProgress.matchIndex + 1;
                completions = advanceCommit();
                sendMore = peerProgress.nextIndex <= log.size();
            } else {
                // A follower shorter than its match index restarted and lost its log (section 10.6).
                peerProgress.matchIndex = Math.min(peerProgress.matchIndex, response.getLastLogIndex());
                peerProgress.nextIndex = Math.max(1,
                        Math.min(peerProgress.nextIndex - 1, response.getLastLogIndex() + 1));
                sendMore = true;
            }
        }
        completions.forEach(Runnable::run);
        if (sendMore) {
            sendTo(peer, term);
        }
    }

    /** Leader only. An older term's entry commits only through a later entry of this term. */
    private List<Runnable> advanceCommit() {
        var snapshot = state.snapshot();
        if (snapshot.role() != Role.LEADER || leaderTerm != snapshot.currentTerm()) {
            return List.of();
        }
        for (long n = log.size(); n > commitIndex; n--) {
            if (termAt(n) != leaderTerm) {
                break; // terms never decrease going forward, so nothing earlier is of this term
            }
            int replicas = 1;
            for (PeerProgress peerProgress : progress.values()) {
                if (peerProgress.matchIndex >= n) {
                    replicas++;
                }
            }
            if (replicas >= majority) {
                return commitUpTo(n);
            }
        }
        return List.of();
    }

    /** Applies in index order and returns the waiter completions to run outside the monitor. */
    private List<Runnable> commitUpTo(long newCommit) {
        List<Runnable> completions = new ArrayList<>();
        for (long index = commitIndex + 1; index <= newCommit; index++) {
            TaskEventOutcome outcome;
            try {
                outcome = TaskEventApplier.apply(tasks, log.get((int) index - 1).getEvent());
            } catch (RuntimeException exception) {
                // Events are conditional, so this is a bug; other nodes hit it at the same index.
                LOGGER.log(Level.SEVERE, "Applying log index " + index + " failed", exception);
                outcome = new TaskEventOutcome(false, null);
            }
            var waiter = waiters.get(index);
            if (waiter != null) {
                TaskEventOutcome result = outcome;
                completions.add(() -> waiter.complete(result));
            }
        }
        commitIndex = newCommit;
        return completions;
    }

    private void deliver(List<Runnable> completions) {
        if (!completions.isEmpty()) {
            sender.execute(() -> completions.forEach(Runnable::run));
        }
    }

    private long termAt(long index) {
        return index == 0 ? 0 : log.get((int) index - 1).getTerm();
    }

    private static final class PeerProgress {
        long nextIndex;
        long matchIndex;
        boolean inFlight;

        PeerProgress(long nextIndex) {
            this.nextIndex = nextIndex;
        }
    }
}
