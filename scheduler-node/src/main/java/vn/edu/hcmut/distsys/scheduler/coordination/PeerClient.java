package vn.edu.hcmut.distsys.scheduler.coordination;

import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;

import java.util.concurrent.CompletableFuture;

/**
 * Outgoing coordination calls to one peer scheduler node. Calls are asynchronous: the
 * future completes exceptionally if the peer does not answer in time, which callers treat
 * as a suspected failure, not proof that the peer is down.
 */
public interface PeerClient extends AutoCloseable {

    String peerId();

    CompletableFuture<VoteResponse> requestVote(VoteRequest request);

    CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest request);

    @Override
    void close();
}
