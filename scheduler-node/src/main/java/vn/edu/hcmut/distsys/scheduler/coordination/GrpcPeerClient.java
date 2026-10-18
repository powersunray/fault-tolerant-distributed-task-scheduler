package vn.edu.hcmut.distsys.scheduler.coordination;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.SchedulerCoordinationServiceGrpc;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.config.PeerAddress;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** {@link PeerClient} over gRPC. Every call has a deadline so a silent peer cannot block the caller. */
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
        FutureObserver<VoteResponse> observer = new FutureObserver<>();
        stub.withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS).requestVote(request, observer);
        return observer.result;
    }

    @Override
    public CompletableFuture<SchedulerHeartbeatResponse> sendHeartbeat(SchedulerHeartbeatRequest request) {
        FutureObserver<SchedulerHeartbeatResponse> observer = new FutureObserver<>();
        stub.withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS).sendHeartbeat(request, observer);
        return observer.result;
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }

    /** Completes a future with the single response of a unary call, or with its error. */
    private static final class FutureObserver<T> implements StreamObserver<T> {
        final CompletableFuture<T> result = new CompletableFuture<>();

        @Override
        public void onNext(T value) {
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
    }
}
