package vn.edu.hcmut.distsys.scheduler.coordination;

import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Test stand-in for the gRPC network between scheduler nodes. Requests are delivered
 * asynchronously on another thread, like real RPCs. A disconnected node neither sends nor
 * receives: its calls fail, as a timed-out RPC would.
 */
final class InMemoryNetwork implements AutoCloseable {

    private final Map<String, ElectionManager> nodes = new ConcurrentHashMap<>();
    private final Set<String> disconnected = ConcurrentHashMap.newKeySet();
    private final ExecutorService delivery = Executors.newCachedThreadPool();

    void register(String nodeId, ElectionManager election) {
        nodes.put(nodeId, election);
    }

    void disconnect(String nodeId) {
        disconnected.add(nodeId);
    }

    PeerClient client(String from, String to) {
        return new PeerClient() {
            @Override
            public String peerId() {
                return to;
            }

            @Override
            public CompletableFuture<VoteResponse> requestVote(VoteRequest request) {
                if (disconnected.contains(from) || disconnected.contains(to)) {
                    return CompletableFuture.failedFuture(new RuntimeException("unreachable: " + to));
                }
                return CompletableFuture.supplyAsync(() -> nodes.get(to).handleRequestVote(request), delivery);
            }

            @Override
            public void close() {
            }
        };
    }

    @Override
    public void close() {
        delivery.shutdownNow();
    }
}
