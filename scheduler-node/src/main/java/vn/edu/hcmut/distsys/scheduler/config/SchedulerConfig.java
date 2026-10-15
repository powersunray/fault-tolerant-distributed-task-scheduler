package vn.edu.hcmut.distsys.scheduler.config;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public record SchedulerConfig(
    String nodeId,
    int port,
    List<PeerAddress> peerList,
    long heartbeatIntervalMs,
    long electionTimeoutMinMs,
    long electionTimeoutMaxMs
) {
    public static final int DEFAULT_PORT = 50051;
    public static final long DEFAULT_HEARTBEAT_INTERVAL_MS = 500;
    public static final long DEFAULT_ELECTION_TIMEOUT_MIN_MS = 1500;
    public static final long DEFAULT_ELECTION_TIMEOUT_MAX_MS = 3000;
    
    public SchedulerConfig {
        peerList = List.copyOf(peerList);
    }

    public static SchedulerConfig parse(Map<String, String> configMap) {        
        return new SchedulerConfig(
            required(configMap, "NODE_ID"),
            Integer.parseInt(configMap.getOrDefault("PORT", DEFAULT_PORT + "")),
            parsePeers(required(configMap, "PEER_LIST")),
            Long.parseLong(configMap.getOrDefault("HEARTBEAT_INTERVAL_MS", DEFAULT_HEARTBEAT_INTERVAL_MS + "")),
            Long.parseLong(configMap.getOrDefault("ELECTION_TIMEOUT_MIN_MS", DEFAULT_ELECTION_TIMEOUT_MIN_MS + "")),
            Long.parseLong(configMap.getOrDefault("ELECTION_TIMEOUT_MAX_MS", DEFAULT_ELECTION_TIMEOUT_MAX_MS + ""))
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
}