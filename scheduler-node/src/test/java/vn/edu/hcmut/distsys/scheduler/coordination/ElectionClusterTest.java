package vn.edu.hcmut.distsys.scheduler.coordination;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.scheduler.replication.ReplicatedTaskLog;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Three ElectionManagers with real timers and heartbeats on an in-memory network
 * (HUY-02 and HUY-03 acceptance). Every test also checks election safety: at most one
 * leader per term.
 */
class ElectionClusterTest {

    private static final List<String> IDS = List.of("node-1", "node-2", "node-3");
    private static final int TIMEOUT_MIN_MS = 150;
    private static final int TIMEOUT_MAX_MS = 300;
    private static final int HEARTBEAT_MS = 30;

    private final InMemoryNetwork network = new InMemoryNetwork();
    private final Map<String, ElectionManager> elections = new ConcurrentHashMap<>();
    private final Map<String, CoordinationState> states = new ConcurrentHashMap<>();
    private final List<ScheduledExecutorService> timers = new ArrayList<>();
    private final Map<Long, Set<String>> leadersByTerm = new ConcurrentHashMap<>();
    /** Terms in the order elections were won. */
    private final BlockingQueue<Long> electedTerms = new LinkedBlockingQueue<>();

    @AfterEach
    void tearDown() {
        elections.values().forEach(ElectionManager::stop);
        timers.forEach(ScheduledExecutorService::shutdownNow);
        network.close();
        leadersByTerm.forEach((term, leaders) ->
                assertEquals(1, leaders.size(), "term " + term + " had leaders " + leaders));
    }

    @RepeatedTest(10)
    void electsOneLeaderAndKeepsItWhileHeartbeatsFlow(RepetitionInfo repetition) throws Exception {
        startCluster(repetition.getCurrentRepetition());

        assertNotNull(electedTerms.poll(5, TimeUnit.SECONDS), "no leader elected");
        awaitSettled();
        // Heartbeats reset every follower's timer, so once settled no further election
        // should happen during several election timeouts.
        assertNull(electedTerms.poll(4 * TIMEOUT_MAX_MS, TimeUnit.MILLISECONDS),
                "leadership changed although the leader was healthy");
    }

    @RepeatedTest(10)
    void killingTheLeaderElectsAnotherLeader(RepetitionInfo repetition) throws Exception {
        startCluster(repetition.getCurrentRepetition());
        assertNotNull(electedTerms.poll(5, TimeUnit.SECONDS), "no leader elected");
        awaitSettled();
        long firstTerm = latestTerm();
        String firstLeader = leaderOf(firstTerm);

        elections.get(firstLeader).stop();
        network.disconnect(firstLeader);

        Long nextTerm = electedTerms.poll(5, TimeUnit.SECONDS);
        assertNotNull(nextTerm, "no new leader after the leader was killed");
        assertTrue(nextTerm > firstTerm);
        assertNotEquals(firstLeader, leaderOf(nextTerm));
    }

    @Test
    void reconnectedOldLeaderStepsDownToNewLeader() throws Exception {
        startCluster(1);
        assertNotNull(electedTerms.poll(5, TimeUnit.SECONDS), "no leader elected");
        awaitSettled();
        long firstTerm = latestTerm();
        String oldLeader = leaderOf(firstTerm);

        network.disconnect(oldLeader); // still running and still believes it leads
        long newTerm = electedTerms.poll(5, TimeUnit.SECONDS);
        String newLeader = leaderOf(newTerm);
        assertEquals(Role.LEADER, states.get(oldLeader).snapshot().role());

        network.reconnect(oldLeader);

        // A higher-term reply makes it step down first; the new leader's next heartbeat
        // then tells it who leads.
        awaitTrue(() -> {
            CoordinationSnapshot s = states.get(oldLeader).snapshot();
            return s.role() == Role.FOLLOWER && s.currentTerm() >= newTerm && newLeader.equals(s.leaderId());
        }, "old leader did not step down and follow the new leader after reconnecting");
    }

    @Test
    void majorityElectsWhileOneNodeIsCutOff() throws Exception {
        network.disconnect("node-3");
        startCluster(1);

        assertNotNull(electedTerms.poll(5, TimeUnit.SECONDS), "majority could not elect a leader");
        awaitSettled();
        long term = latestTerm();
        assertNotEquals("node-3", leaderOf(term));
        assertNull(electedTerms.poll(4 * TIMEOUT_MAX_MS, TimeUnit.MILLISECONDS),
                "isolated node disturbed the majority's leader");
    }

    @Test
    void minorityCannotElectALeader() throws Exception {
        network.disconnect("node-2");
        network.disconnect("node-3");
        startCluster(1);

        // Every node is alone: no one can collect 2 of 3 votes, however long we wait.
        assertNull(electedTerms.poll(1, TimeUnit.SECONDS), "a leader was elected without a majority");
    }

    private void startCluster(long seed) {
        for (int i = 0; i < IDS.size(); i++) {
            String id = IDS.get(i);
            List<PeerClient> peers = IDS.stream()
                    .filter(other -> !other.equals(id))
                    .map(other -> network.client(id, other))
                    .toList();
            ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
            CoordinationState state = new CoordinationState(id);
            var log = new ReplicatedTaskLog(state, peers, new InMemoryTaskRepository(), timer, 2_000);
            ElectionManager election = new ElectionManager(
                    state, peers, log, TIMEOUT_MIN_MS, TIMEOUT_MAX_MS, HEARTBEAT_MS,
                    new Random(seed * 31 + i), timer,
                    (nodeId, term) -> {
                        leadersByTerm.computeIfAbsent(term, t -> ConcurrentHashMap.newKeySet()).add(nodeId);
                        electedTerms.add(term);
                    });
            network.register(id, election);
            timers.add(timer);
            states.put(id, state);
            elections.put(id, election);
        }
        elections.values().forEach(ElectionManager::start);
    }

    /**
     * Right after start, two nodes may time out within milliseconds of each other and run
     * back-to-back elections (normal Raft behavior). Wait until one election timeout passes
     * with no new leader before measuring stability.
     */
    private void awaitSettled() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (electedTerms.poll(TIMEOUT_MAX_MS, TimeUnit.MILLISECONDS) != null) {
            // Another election happened; keep waiting for a quiet period, but fail rather
            // than hang if leadership never stabilizes (for example, broken heartbeats).
            assertFalse(System.nanoTime() > deadline, "leadership never settled: elections kept happening");
        }
    }

    private long latestTerm() {
        return leadersByTerm.keySet().stream().mapToLong(Long::longValue).max().orElseThrow();
    }

    private String leaderOf(long term) {
        Set<String> leaders = leadersByTerm.get(term);
        assertEquals(1, leaders.size(), "term " + term + " had leaders " + leaders);
        return leaders.iterator().next();
    }

    private static void awaitTrue(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertFalse(System.nanoTime() > deadline, message);
            Thread.sleep(10);
        }
    }
}
