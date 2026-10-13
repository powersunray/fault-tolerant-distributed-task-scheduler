package vn.edu.hcmut.distsys.scheduler.config;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import org.junit.jupiter.api.Test;

public class TestSchedulerConfig {
    @Test
    void testSchedulerConfigParsing() {
        Map<String, String> env = Map.of(
            "NODE_ID", "node-1",
            "PORT", "8080",
            "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082",
            "HEARTBEAT_INTERVAL_MS", "1000",
            "ELECTION_TIMEOUT_MIN_MS", "1500",
            "ELECTION_TIMEOUT_MAX_MS", "3000"
        );
        
        SchedulerConfig config = SchedulerConfig.parse(env);

        assertEquals("node-1", config.nodeId());
        assertEquals(8080, config.port());
        assertEquals(2, config.peerList().size());
        assertEquals("node-2", config.peerList().get(0).id());
        assertEquals("scheduler-2", config.peerList().get(0).host());
        assertEquals(8081, config.peerList().get(0).port());
        assertEquals("node-3", config.peerList().get(1).id());
        assertEquals("scheduler-3", config.peerList().get(1).host());
        assertEquals(8082, config.peerList().get(1).port());
        assertEquals(1000, config.heartbeatIntervalMs());
        assertEquals(1500, config.electionTimeoutMinMs());
        assertEquals(3000, config.electionTimeoutMaxMs());
    }
}
