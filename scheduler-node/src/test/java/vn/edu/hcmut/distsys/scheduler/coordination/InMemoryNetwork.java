package vn.edu.hcmut.distsys.scheduler.coordination;

import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

/**
 * Test stand-in for the gRPC network between scheduler nodes. Requests are delivered
 * asynchronously on another thread, like real RPCs. A disconnected node neither sends nor
 * receives: its calls fail, as a timed-out RPC would.
 */
public final class InMemoryNetwork implements AutoCloseable {

    private final Map<String, ElectionManager> nodes = new ConcurrentHashMap<>();
    private final Set<String> disconnected = ConcurrentHashMap.newKeySet();
    private final ExecutorService delivery = Executors.newCachedThreadPool();

    public void register(String nodeId, ElectionManager election) {
        nodes.put(nodeId, election);
    }

    public void disconnect(String nodeId) {
        disconnected.add(nodeId);
    }

    public void reconnect(String nodeId) {
        disconnected.remove(nodeId);
    }

    public PeerClient client(String from, String to) {
        return new PeerClient() {
            @Override
            public String peerId() {
                return to;
            }

            @Override
            public CompletableFuture<VoteResponse> requestVote(VoteRequest request) {
                return deliver(from, to, target -> target.handleRequestVote(request));
            }

            @Override
            public CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest request) {
                return deliver(from, to, target -> target.handleAppendEntries(request));
            }

            @Override
            public void close() {
            }
        };
    }

    private <T> CompletableFuture<T> deliver(String from, String to, Function<ElectionManager, T> call) {
        if (disconnected.contains(from) || disconnected.contains(to)) {
            return CompletableFuture.failedFuture(new RuntimeException("unreachable: " + to));
        }
        return CompletableFuture.supplyAsync(() -> call.apply(nodes.get(to)), delivery);
    }

    @Override
    public void close() {
        delivery.shutdownNow();
    }
}
