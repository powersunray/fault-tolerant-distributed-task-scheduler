package vn.edu.hcmut.distsys.worker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskStatus;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * HUY-06 leader-failure experiment on three packaged scheduler JVMs (no workers).
 *
 * <p>Each round kills the ready leader, waits for a replacement ready leader, checks that every
 * task committed so far is still visible with its committed state, restarts the old leader with
 * an empty log and waits until its local state converges to the leader's commit index. Across
 * all rounds and process generations, every term may have at most one elected leader.
 *
 * <p>{@code -Dhuy06.rounds} sets the number of failover rounds (default 3); timings go to the
 * shared NAM-06 measurement CSV under scenario {@code election-failover}.
 */
@Timeout(300)
class LeaderFailoverProcessIT {
    private static final Pattern ELECTED = Pattern.compile("\\[Election\\] (node-\\d+) became LEADER for term (\\d+)");

    @TempDir Path temporary;

    @Test void repeatedLeaderFailuresKeepCommittedStateAndOneLeaderPerTerm() throws Exception {
        int rounds = Integer.getInteger("huy06.rounds", 3);
        try (var cluster = new ProcessCluster(temporary, 0)) {
            var measurements = new RecoveryMeasurements();
            try {
                cluster.start(false);
                List<Task> committed = new ArrayList<>();
                for (int round = 1; round <= rounds; round++) {
                    // A fresh committed entry in every round, so each restart has something to catch up on.
                    String id = cluster.submit("failover-round-" + round, "SLEEP 10").getTaskId();
                    committed.add(cluster.awaitTask(id, t -> t.getStatus() == TaskStatus.PENDING, "committed submission"));

                    String oldLeader = cluster.awaitReadyLeader();
                    long oldTerm = latestElectedTerm(cluster, oldLeader);
                    long killed = measurements.start();
                    cluster.stopScheduler(oldLeader);
                    String newLeader = cluster.awaitReplacement(oldLeader);
                    measurements.record("election-failover", "leader_kill_to_new_leader_ms", killed,
                            oldLeader, newLeader, "", round);
                    long newTerm = latestElectedTerm(cluster, newLeader);
                    assertTrue(newTerm > oldTerm, "replacement must lead a newer term");

                    for (Task task : committed) {
                        assertEquals(task, cluster.query(task.getTaskId()),
                                "committed task changed or was lost across failover in round " + round);
                    }

                    long barrier = cluster.commitIndex(newLeader);
                    long restarted = measurements.start();
                    cluster.startScheduler(oldLeader);
                    cluster.await(() -> cluster.log(oldLeader).contains("ready=false commitIndex=0 lastLogIndex=0"),
                            "old leader restarts with an empty log");
                    for (Task task : committed) cluster.awaitConverged(oldLeader, task, barrier);
                    measurements.record("election-failover", "old_leader_restart_to_catchup_ms", restarted,
                            oldLeader, newLeader, "", round);
                    System.out.println("HUY06_FAILOVER round=" + round + " old=" + oldLeader + " old_term=" + oldTerm
                            + " new=" + newLeader + " new_term=" + newTerm + " terms_used=" + (newTerm - oldTerm)
                            + " commit_barrier=" + barrier + " committed_tasks=" + committed.size());
                }
                assertOneLeaderPerTerm(cluster.schedulerLogLines());
                System.out.println("SCENARIO_ELECTION_FAILOVER PASSED rounds=" + rounds);
            } catch (Throwable error) { cluster.dumpLogs(); throw error; }
        }
    }

    private static long latestElectedTerm(ProcessCluster cluster, String leader) {
        long term = -1;
        Matcher matcher = ELECTED.matcher(cluster.log(leader));
        while (matcher.find()) term = Math.max(term, Long.parseLong(matcher.group(2)));
        assertTrue(term > 0, leader + " is ready but logged no election win");
        return term;
    }

    private static void assertOneLeaderPerTerm(List<String> lines) {
        Map<Long, String> leaderByTerm = new HashMap<>();
        for (String line : lines) {
            Matcher matcher = ELECTED.matcher(line);
            if (!matcher.find()) continue;
            long term = Long.parseLong(matcher.group(2));
            String previous = leaderByTerm.putIfAbsent(term, matcher.group(1));
            assertTrue(previous == null || previous.equals(matcher.group(1)),
                    "term " + term + " had leaders " + previous + " and " + matcher.group(1));
        }
        assertFalse(leaderByTerm.isEmpty(), "no election was logged");
    }
}
