package vn.edu.hcmut.distsys.scheduler.config;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
public record SchedulerConfig(
    String nodeId,
    int port,
    List<PeerAddress> peerList,
    int heartbeatIntervalMs,
    int electionTimeoutMinMs,
    int electionTimeoutMaxMs,
    int commitTimeoutMs
) {
    public static final int DEFAULT_PORT = 50051;
    public static final int DEFAULT_HEARTBEAT_INTERVAL_MS = 500;
    public static final int DEFAULT_ELECTION_TIMEOUT_MIN_MS = 1500;
    public static final int DEFAULT_ELECTION_TIMEOUT_MAX_MS = 3000;
    public static final int DEFAULT_COMMIT_TIMEOUT_MS = 3000;
    
    public SchedulerConfig {
        peerList = List.copyOf(peerList);
        Set<String> seenIds = new java.util.HashSet<>();
        for (PeerAddress peer : peerList) {
            if (peer.id().equals(nodeId)) {
                throw new ConfigException("PEER_LIST contains self node ID: " + nodeId);
            }
            if (!seenIds.add(peer.id())) {
                throw new ConfigException("Duplicate node ID in PEER_LIST: " + peer.id());
            }
        }
        if (electionTimeoutMinMs >= electionTimeoutMaxMs) {
            throw new ConfigException("ELECTION_TIMEOUT_MIN_MS " + electionTimeoutMinMs + " must be less than ELECTION_TIMEOUT_MAX_MS " + electionTimeoutMaxMs);
        }
        if (heartbeatIntervalMs >= electionTimeoutMinMs) {
            throw new ConfigException("HEARTBEAT_INTERVAL_MS " + heartbeatIntervalMs + " must be less than ELECTION_TIMEOUT_MIN_MS " + electionTimeoutMinMs);
        }
    }

    public static SchedulerConfig parse(Map<String, String> configMap) {        
        return new SchedulerConfig(
            required(configMap, "NODE_ID"),
            optionalInt(configMap, "PORT", DEFAULT_PORT, 1, 65535),
            parsePeers(required(configMap, "PEER_LIST")),
            optionalInt(configMap, "HEARTBEAT_INTERVAL_MS", DEFAULT_HEARTBEAT_INTERVAL_MS, 1, Integer.MAX_VALUE),
            optionalInt(configMap, "ELECTION_TIMEOUT_MIN_MS", DEFAULT_ELECTION_TIMEOUT_MIN_MS, 1, Integer.MAX_VALUE),
            optionalInt(configMap, "ELECTION_TIMEOUT_MAX_MS", DEFAULT_ELECTION_TIMEOUT_MAX_MS, 1, Integer.MAX_VALUE),
            optionalInt(configMap, "COMMIT_TIMEOUT_MS", DEFAULT_COMMIT_TIMEOUT_MS, 1, Integer.MAX_VALUE)
        );
    }

    private static List<PeerAddress> parsePeers(String peerList) {
        List<PeerAddress> peers = new java.util.ArrayList<>();
        String[] entries = peerList.split(",", -1);
        for (String entry : entries) {
            String e = entry.trim();
            if (e.isBlank()) {
                throw new ConfigException("Empty peer entry in PEER_LIST");
            }
            peers.add(parsePeer(e));
        }
        return peers;
    }

    private static PeerAddress parsePeer(String peer) {
        List<String> parts = Arrays.asList(peer.split("@", -1));
        if (parts.size() != 2 || parts.get(0).isBlank() || parts.get(1).isBlank()) {
            throw new ConfigException("Invalid PEER_LIST format: " + peer);
        }
        List<String> addressParts = Arrays.asList(parts.get(1).split(":", -1));
        if (addressParts.size() != 2 || addressParts.get(0).isBlank() || addressParts.get(1).isBlank()) {
            throw new ConfigException("Invalid PEER_LIST format: " + peer);
        }
        int port = parseIntInRange("PEER_LIST port of " + peer, addressParts.get(1), 1, 65535);
        return new PeerAddress(parts.get(0), addressParts.get(0), port);
    }

    private static String required(Map<String, String> map, String key) {
        if (!map.containsKey(key) || map.get(key) == null || map.get(key).isBlank())
            throw new ConfigException("Missing required config: " + key);
        return map.get(key);
    }

    private static int parseIntInRange(String name, String raw, int min, int max) {
        try {
            int value = Integer.parseInt(raw.trim());
            if (value < min || value > max) {
                throw new ConfigException(name + " must be between " + min + " and " + max + ", got " + raw);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new ConfigException(name + " must be a number, got '" + raw + "'", e);
        }
    }
    
    private static int optionalInt(Map<String, String> map, String key, int defaultValue, int min, int max) {
        if (map.get(key) == null || map.get(key).isBlank()) {
            return defaultValue;
        }
        return parseIntInRange(key, map.get(key), min, max);
    }
}