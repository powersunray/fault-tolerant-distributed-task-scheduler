package vn.edu.hcmut.distsys.scheduler.coordination;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.SchedulerCoordinationServiceGrpc;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.config.PeerAddress;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** {@link PeerClient} over gRPC. Every call has a deadline so a silent peer cannot block an election. */
public final class GrpcPeerClient implements PeerClient {

    private final String peerId;
    private final ManagedChannel channel;
    private final SchedulerCoordinationServiceGrpc.SchedulerCoordinationServiceStub stub;
    private final long rpcTimeoutMs;

    public GrpcPeerClient(PeerAddress peer, long rpcTimeoutMs) {
        this.peerId = peer.id();
        this.channel = ManagedChannelBuilder.forAddress(peer.host(), peer.port())
                .usePlaintext()
                .build();
        this.stub = SchedulerCoordinationServiceGrpc.newStub(channel);
        this.rpcTimeoutMs = rpcTimeoutMs;
    }

    @Override
    public String peerId() {
        return peerId;
    }

    @Override
    public CompletableFuture<VoteResponse> requestVote(VoteRequest request) {
        CompletableFuture<VoteResponse> result = new CompletableFuture<>();
        stub.withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
                .requestVote(request, new StreamObserver<>() {
                    @Override
                    public void onNext(VoteResponse value) {
                        result.complete(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        result.completeExceptionally(t);
                    }

                    @Override
                    public void onCompleted() {
                        // unary call: the value already arrived in onNext
                    }
                });
        return result;
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
