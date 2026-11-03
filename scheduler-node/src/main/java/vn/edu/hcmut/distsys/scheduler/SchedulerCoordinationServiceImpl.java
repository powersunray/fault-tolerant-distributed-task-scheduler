package vn.edu.hcmut.distsys.scheduler;

import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.AppendEntriesRequest;
import vn.edu.hcmut.distsys.proto.AppendEntriesResponse;
import vn.edu.hcmut.distsys.proto.SchedulerCoordinationServiceGrpc;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.coordination.ElectionManager;

/** Scheduler-to-scheduler RPCs: RequestVote, and AppendEntries for replication and heartbeat. */
public class SchedulerCoordinationServiceImpl
        extends SchedulerCoordinationServiceGrpc.SchedulerCoordinationServiceImplBase {

    private final ElectionManager election;

    public SchedulerCoordinationServiceImpl(ElectionManager election) {
        this.election = election;
    }

    @Override
    public void requestVote(VoteRequest request, StreamObserver<VoteResponse> responseObserver) {
        responseObserver.onNext(election.handleRequestVote(request));
        responseObserver.onCompleted();
    }

    @Override
    public void appendEntries(
            AppendEntriesRequest request,
            StreamObserver<AppendEntriesResponse> responseObserver) {
        responseObserver.onNext(election.handleAppendEntries(request));
        responseObserver.onCompleted();
    }
}
