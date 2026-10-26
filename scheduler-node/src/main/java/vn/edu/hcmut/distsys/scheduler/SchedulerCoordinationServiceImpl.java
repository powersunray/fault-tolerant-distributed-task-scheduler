package vn.edu.hcmut.distsys.scheduler;

import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.SchedulerCoordinationServiceGrpc;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.coordination.ElectionManager;

/**
 * Scheduler-to-scheduler RPCs. RequestVote (HUY-02) and SendHeartbeat (HUY-03) are
 * implemented; ReplicateTaskState still returns UNIMPLEMENTED until HUY-04.
 */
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
    public void sendHeartbeat(
            SchedulerHeartbeatRequest request,
            StreamObserver<SchedulerHeartbeatResponse> responseObserver) {
        responseObserver.onNext(election.handleHeartbeat(request));
        responseObserver.onCompleted();
    }
}
