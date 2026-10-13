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
    public SchedulerConfig {
        peerList = List.copyOf(peerList);
    }

    public static SchedulerConfig parse(Map<String, String> configMap) {
        return new SchedulerConfig(
            configMap.get("NODE_ID"),
            Integer.parseInt(configMap.get("PORT")),
            parsePeers(configMap.get("PEER_LIST")),
            Long.parseLong(configMap.get("HEARTBEAT_INTERVAL_MS")),
            Long.parseLong(configMap.get("ELECTION_TIMEOUT_MIN_MS")),
            Long.parseLong(configMap.get("ELECTION_TIMEOUT_MAX_MS"))
        );
    }

    private static List<PeerAddress> parsePeers(String peerList) {
        return Arrays.stream(peerList.split(",")).map(peer -> {
            List<String> parts = Arrays.asList(peer.split("@"));
            List<String> addressParts = Arrays.asList(parts.get(1).split(":"));
            return new PeerAddress(parts.get(0), addressParts.get(0), Integer.parseInt(addressParts.get(1)));
        }).toList();
    }
}