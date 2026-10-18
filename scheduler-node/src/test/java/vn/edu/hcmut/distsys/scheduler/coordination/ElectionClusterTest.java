package vn.edu.hcmut.distsys.scheduler.coordination;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Three ElectionManagers with real randomized timers on an in-memory network (HUY-02
 * acceptance: exactly one leader per term, repeated). Timeouts are short so many terms run
 * in each test. Without heartbeats (HUY-03) leadership moves to a new term every timeout,
 * which exercises election safety over many terms per run.
 */
class ElectionClusterTest {

    private static final List<String> IDS = List.of("node-1", "node-2", "node-3");
    private static final int TIMEOUT_MIN_MS = 50;
    private static final int TIMEOUT_MAX_MS = 100;

    private final InMemoryNetwork network = new InMemoryNetwork();
    private final List<ElectionManager> elections = new ArrayList<>();
    private final List<ScheduledExecutorService> timers = new ArrayList<>();
    private final Map<Long, Set<String>> leadersByTerm = new ConcurrentHashMap<>();

    @AfterEach
    void tearDown() {
        elections.forEach(ElectionManager::stop);
        timers.forEach(ScheduledExecutorService::shutdownNow);
        network.close();
    }

    @RepeatedTest(20)
    void electsExactlyOneLeaderPerTerm(RepetitionInfo repetition) throws Exception {
        CountDownLatch fiveElections = startCluster(repetition.getCurrentRepetition(), 5);

        assertTrue(fiveElections.await(10, TimeUnit.SECONDS), "cluster did not elect leaders");
        assertAtMostOneLeaderPerTerm();
    }

    @Test
    void majorityKeepsElectingWhileOneNodeIsCutOff() throws Exception {
        network.disconnect("node-3");
        CountDownLatch fiveElections = startCluster(1, 5);

        assertTrue(fiveElections.await(10, TimeUnit.SECONDS), "majority could not elect a leader");
        assertAtMostOneLeaderPerTerm();
        leadersByTerm.values().forEach(leaders ->
                assertFalse(leaders.contains("node-3"), "isolated node cannot win a majority"));
    }

    @Test
    void minorityCannotElectALeader() throws Exception {
        network.disconnect("node-2");
        network.disconnect("node-3");
        CountDownLatch anyElection = startCluster(1, 1);

        // Every node is alone: no one can collect 2 of 3 votes, however long we wait.
        assertFalse(anyElection.await(1, TimeUnit.SECONDS), "a leader was elected without a majority");
    }

    /** Starts the three nodes; the latch counts down once per election won. */
    private CountDownLatch startCluster(long seed, int electionsToWaitFor) {
        CountDownLatch elected = new CountDownLatch(electionsToWaitFor);
        for (int i = 0; i < IDS.size(); i++) {
            String id = IDS.get(i);
            List<PeerClient> peers = IDS.stream()
                    .filter(other -> !other.equals(id))
                    .map(other -> network.client(id, other))
                    .toList();
            ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
            ElectionManager election = new ElectionManager(
                    new CoordinationState(id), peers, TIMEOUT_MIN_MS, TIMEOUT_MAX_MS,
                    new Random(seed * 31 + i), timer,
                    (nodeId, term) -> {
                        leadersByTerm.computeIfAbsent(term, t -> ConcurrentHashMap.newKeySet()).add(nodeId);
                        elected.countDown();
                    });
            network.register(id, election);
            timers.add(timer);
            elections.add(election);
        }
        elections.forEach(ElectionManager::start);
        return elected;
    }

    private void assertAtMostOneLeaderPerTerm() {
        leadersByTerm.forEach((term, leaders) ->
                assertEquals(1, leaders.size(), "term " + term + " had leaders " + leaders));
    }
}
