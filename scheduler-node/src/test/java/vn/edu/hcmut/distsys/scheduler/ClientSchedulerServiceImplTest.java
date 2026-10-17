package vn.edu.hcmut.distsys.scheduler;

import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClientSchedulerServiceImplTest {

    @Test
    void submitTaskReportsConfiguredNodeIdAsLeader() {
        ClientSchedulerServiceImpl service = new ClientSchedulerServiceImpl("node-2");
        RecordingObserver observer = new RecordingObserver();

        service.submitTask(
                SubmitTaskRequest.newBuilder().setClientRequestId("req-1").setPayload("p").build(),
                observer);

        assertEquals(1, observer.responses.size());
        assertEquals("node-2", observer.responses.get(0).getLeaderId());
        assertTrue(observer.completed);
    }

    /** Captures what the service sends back, in place of a real gRPC call. */
    private static class RecordingObserver implements StreamObserver<SubmitTaskResponse> {
        final List<SubmitTaskResponse> responses = new ArrayList<>();
        boolean completed;

        @Override
        public void onNext(SubmitTaskResponse value) {
            responses.add(value);
        }

        @Override
        public void onError(Throwable t) {
            throw new AssertionError("unexpected error", t);
        }

        @Override
        public void onCompleted() {
            completed = true;
        }
    }
}
