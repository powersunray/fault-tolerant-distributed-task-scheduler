package vn.edu.hcmut.distsys.scheduler.config;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public record SchedulerConfig(
    String nodeId,
    int port,
    List<PeerAddress> peerList,
    int heartbeatIntervalMs,
    int electionTimeoutMinMs,
    int electionTimeoutMaxMs
) {
    public static final int DEFAULT_PORT = 50051;
    public static final int DEFAULT_HEARTBEAT_INTERVAL_MS = 500;
    public static final int DEFAULT_ELECTION_TIMEOUT_MIN_MS = 1500;
    public static final int DEFAULT_ELECTION_TIMEOUT_MAX_MS = 3000;
    
    public SchedulerConfig {
        peerList = List.copyOf(peerList);
    }

    public static SchedulerConfig parse(Map<String, String> configMap) {        
        return new SchedulerConfig(
            required(configMap, "NODE_ID"),
            optionalInt(configMap, "PORT", DEFAULT_PORT, 1, 65535),
            parsePeers(required(configMap, "PEER_LIST")),
            optionalInt(configMap, "HEARTBEAT_INTERVAL_MS", DEFAULT_HEARTBEAT_INTERVAL_MS, 1, Integer.MAX_VALUE),
            optionalInt(configMap, "ELECTION_TIMEOUT_MIN_MS", DEFAULT_ELECTION_TIMEOUT_MIN_MS, 1, Integer.MAX_VALUE),
            optionalInt(configMap, "ELECTION_TIMEOUT_MAX_MS", DEFAULT_ELECTION_TIMEOUT_MAX_MS, 1, Integer.MAX_VALUE)
        );
    }

    private static List<PeerAddress> parsePeers(String peerList) {
        return Arrays.stream(peerList.split(",")).map(peer -> {
            List<String> parts = Arrays.asList(peer.split("@"));
            List<String> addressParts = Arrays.asList(parts.get(1).split(":"));
            return new PeerAddress(parts.get(0), addressParts.get(0), Integer.parseInt(addressParts.get(1)));
        }).toList();
    }

    private static String required(Map<String, String> map, String key) {
        if (!map.containsKey(key) || map.get(key) == null || map.get(key).isBlank())
            throw new ConfigException("Missing required config: " + key);
        return map.get(key);
    }
    
    private static int optionalInt(Map<String, String> map, String key, int defaultValue, int min, int max) {
        if (map.get(key) == null || map.get(key).isBlank()) {
            return defaultValue;
        }
        
        try {
            int value = Integer.parseInt((map.get(key)).trim());
            if (value < min || value > max) {
                throw new ConfigException(key + " must be between " + min + " and " + max + ", got " + value);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new ConfigException("Invalid value for " + key + ": " + map.get(key), e);
        }
    }
}