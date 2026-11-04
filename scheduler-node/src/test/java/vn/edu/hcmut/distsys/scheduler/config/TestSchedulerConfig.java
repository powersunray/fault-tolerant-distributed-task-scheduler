package vn.edu.hcmut.distsys.scheduler.config;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestSchedulerConfig {
    @Test
    void parsesAllFieldsFromValidEnv() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "8080",
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082",
                "HEARTBEAT_INTERVAL_MS", "1000",
                "ELECTION_TIMEOUT_MIN_MS", "2000",
                "ELECTION_TIMEOUT_MAX_MS", "4000");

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
        assertEquals(2000, config.electionTimeoutMinMs());
        assertEquals(4000, config.electionTimeoutMaxMs());
    }
    
    @Test
    void appliesDefaultsWhenOptionalVarsMissing() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082");

        SchedulerConfig config = SchedulerConfig.parse(env);

        assertEquals(50051, config.port());
        assertEquals(500, config.heartbeatIntervalMs());
        assertEquals(1500, config.electionTimeoutMinMs());
        assertEquals(3000, config.electionTimeoutMaxMs());
    }

    @Test
    void parsesMissingNodeId() {
        Map<String, String> env = Map.of(
                "PORT", "8080",
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082");

        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("NODE_ID"));
    }

    @Test 
    void parsesMissingPeerList() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "8080");

        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("PEER_LIST"));
    }

    @Test
    void parsesBlankNodeId() {
        Map<String, String> env = Map.of(
                "NODE_ID", "       \r\n\t",
                "PORT", "8080",
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082");
        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("NODE_ID"));
    }

    @Test
    void numberFormatExceptions() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "not-a-number",
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082");

        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("PORT"));
        assertInstanceOf(NumberFormatException.class, e.getCause());
    }

    @Test 
    void invalidHeartbeatInterval() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "8080",
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082",
                "HEARTBEAT_INTERVAL_MS", "-5");

        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("HEARTBEAT_INTERVAL_MS"));
    }
    
    @Test
    void blankPort() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "   \r\n\t",
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082");

        SchedulerConfig config = SchedulerConfig.parse(env);
        assertEquals(50051, config.port());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "0",
        "65536",
    })
    void invalidPort(String input) {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", input,
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082");

        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("PORT"));
    }
    
    @ParameterizedTest
    @ValueSource(strings = {"1", "65535"})
    void validPort(String input) {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", input,
                "PEER_LIST", "node-2@scheduler-2:8081,node-3@scheduler-3:8082");
        SchedulerConfig config = SchedulerConfig.parse(env);
        assertEquals(Integer.parseInt(input), config.port());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "node-2scheduler-2:8081",
        "node-2@scheduler-2", // no port
        "node-2@scheduler-2:abc", // invalid port
        "node-2@scheduler-2:8081,", // trailing comma
        "@scheduler-2:8081",
        "node-2@:8081",
        "node-2@scheduler-2:",
        "node-2@scheduler-2:99999",
        "a@b@c:8081"
    })
    void invalidPeer(String input) {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "8080",
                "PEER_LIST", input);
        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("PEER_LIST"));
    }
    
    @Test 
    void validPeerWithSpaces() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "8080",
                "PEER_LIST", " node-2@scheduler-2:8081 , node-3@scheduler-3:8082 ");
        SchedulerConfig config = SchedulerConfig.parse(env);
        assertEquals(2, config.peerList().size());
        assertEquals("node-2", config.peerList().get(0).id());
        assertEquals("node-3", config.peerList().get(1).id());
        assertEquals(8081, config.peerList().get(0).port());
    }
    
    @Test
    void duplicateNodeIdInPeerList() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "8080",
                "PEER_LIST", "node-2@scheduler-2:8081,node-2@scheduler-3:8082");
        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("node-2"));
    }

    @Test
    void selfNodeIdInPeerList() {
        Map<String, String> env = Map.of(
                "NODE_ID", "node-1",
                "PORT", "8080",
                "PEER_LIST", "node-1@scheduler-1:8081,node-2@scheduler-2:8082");
        ConfigException e = assertThrows(ConfigException.class, () -> SchedulerConfig.parse(env));
        assertTrue(e.getMessage().contains("node-1"));
    }

    @Test 
    void duplicateNodeIdInDirectConstruction() {
        assertThrows(ConfigException.class, () -> new SchedulerConfig(
                "node-1", 50051, List.of(new PeerAddress("node-2", "a", 1), new PeerAddress("node-2", "b", 2)), 500,
                1500, 3000, 3000));
    }
    
    @ParameterizedTest(name = "heartbeat={0}, min={1}, max={2} -> rejected by {3}")
      @CsvSource({
          // heartbeat, min,  max,  rule that must fire
          "500,         2000, 2000, ELECTION_TIMEOUT_MIN_MS",   // min equals max
          "500,         3000, 1500, ELECTION_TIMEOUT_MIN_MS",   // min above max
          "1500,        1500, 3000, HEARTBEAT_INTERVAL_MS",     // heartbeat equals min
          "2000,        1500, 3000, HEARTBEAT_INTERVAL_MS"      // heartbeat above min
      })
      void rejectsInvalidTimeoutRelations(int heartbeat, int min, int max, String expectedVar) {
          ConfigException e = assertThrows(ConfigException.class, () -> new SchedulerConfig(
                  "node-1", 50051, List.of(new PeerAddress("node-2", "a", 1)), heartbeat, min, max, 3000));
          assertTrue(e.getMessage().startsWith(expectedVar));
      }

      @Test
      void acceptsTimeoutsJustInsideBoundaries() {
          SchedulerConfig config = new SchedulerConfig(
                  "node-1", 50051, List.of(new PeerAddress("node-2", "a", 1)), 1499, 1500, 1501, 3000);

          assertEquals(1499, config.heartbeatIntervalMs());
          assertEquals(1500, config.electionTimeoutMinMs());
          assertEquals(1501, config.electionTimeoutMaxMs());
      }
}
