package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import vn.edu.hcmut.distsys.proto.*;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class GrpcTaskReporterTest {
    @Test
    void retriesUncertainDeliveryWithoutChangingAttemptOrResult() throws Exception {
        var starts = new AtomicInteger();
        var reports = new AtomicInteger();
        var first = new AtomicReference<TaskResultRequest>();
        var second = new AtomicReference<TaskResultRequest>();
        var server = ServerBuilder.forPort(0).addService(new WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase() {
            public void registerWorker(WorkerRegistrationRequest request, StreamObserver<WorkerRegistrationResponse> observer) {
                assertEquals("worker", request.getWorkerId());
                observer.onNext(WorkerRegistrationResponse.newBuilder().setAccepted(true).build());
                observer.onCompleted();
            }
            public void reportTaskStarted(TaskStartedRequest request, StreamObserver<TaskStartedResponse> observer) {
                if (starts.incrementAndGet() == 1) observer.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
                else {
                    observer.onNext(TaskStartedResponse.newBuilder().setAccepted(true).build());
                    observer.onCompleted();
                }
            }
            public void reportTaskResult(TaskResultRequest request, StreamObserver<TaskResultResponse> observer) {
                if (reports.incrementAndGet() == 1) {
                    first.set(request);
                    observer.onError(Status.UNAVAILABLE.asRuntimeException());
                } else {
                    second.set(request);
                    observer.onNext(TaskResultResponse.newBuilder().setAccepted(false).build());
                    observer.onCompleted();
                }
            }
        }).build().start();
        var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        var config = new WorkerConfig("worker", "localhost", 50061, "localhost", server.getPort(), 1000, 1);
        try (var scheduler = new LeaderAwareWorkerSchedulerClient(config, new HeartbeatConfig(500, 500),
                new ExecutionConfig(1, 1, 1000, 1), java.util.Map.of("legacy", channel), false, Thread::sleep)) {
            var reporter = new GrpcTaskReporter(scheduler, "worker");
            var task = Task.newBuilder().setTaskId("task").setAttempt(2).build();
            assertTrue(reporter.started(task));
            assertFalse(reporter.completed(task, true, "55"));
            assertEquals(2, starts.get());
            assertEquals(2, reports.get());
            assertEquals(first.get(), second.get());
            assertEquals("worker", second.get().getWorkerId());
            assertEquals(2, second.get().getAttempt());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
