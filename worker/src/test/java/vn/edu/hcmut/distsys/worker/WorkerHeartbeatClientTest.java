package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import vn.edu.hcmut.distsys.proto.*;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class WorkerHeartbeatClientTest {
    @Test
    void survivesRpcFailureAndReregistersUnknownWorker() throws Exception {
        var calls = new AtomicInteger();
        var registration = new AtomicReference<WorkerRegistrationRequest>();
        var server = ServerBuilder.forPort(0).addService(new WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase() {
            public void sendHeartbeat(WorkerHeartbeatRequest request, StreamObserver<WorkerHeartbeatResponse> observer) {
                if (calls.incrementAndGet() == 1) observer.onError(Status.UNAVAILABLE.asRuntimeException());
                else {
                    observer.onNext(WorkerHeartbeatResponse.newBuilder().setAccepted(registration.get() != null).build());
                    observer.onCompleted();
                }
            }
            public void registerWorker(WorkerRegistrationRequest request, StreamObserver<WorkerRegistrationResponse> observer) {
                registration.set(request);
                observer.onNext(WorkerRegistrationResponse.newBuilder().setAccepted(true).build());
                observer.onCompleted();
            }
        }).build().start();
        var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        try (var heartbeat = new WorkerHeartbeatClient(channel, config(server.getPort()), new HeartbeatConfig(10, 1000))) {
            heartbeat.sendOnce();
            assertNull(registration.get());
            heartbeat.sendOnce();
            assertEquals("worker", registration.get().getWorkerId());
            assertEquals("advertised", registration.get().getHost());
            assertEquals(50061, registration.get().getPort());
            heartbeat.sendOnce();
            assertEquals(3, calls.get());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void stalledRpcHasDeadlineAndPeriodicLoopContinues() throws Exception {
        var received = new CountDownLatch(2);
        var server = ServerBuilder.forPort(0).addService(new WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase() {
            public void sendHeartbeat(WorkerHeartbeatRequest request, StreamObserver<WorkerHeartbeatResponse> observer) {
                received.countDown();
            }
        }).build().start();
        var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        try (var heartbeat = new WorkerHeartbeatClient(channel, config(server.getPort()), new HeartbeatConfig(10, 200))) {
            heartbeat.start();
            heartbeat.start();
            assertTrue(received.await(5, TimeUnit.SECONDS));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void validatesConfig() {
        assertEquals(new HeartbeatConfig(100, 200), HeartbeatConfig.from(Map.of(
                "WORKER_HEARTBEAT_INTERVAL_MS", "100", "WORKER_HEARTBEAT_TIMEOUT_MS", "200")));
        assertThrows(IllegalArgumentException.class, () -> new HeartbeatConfig(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new HeartbeatConfig(1, -1));
    }

    private WorkerConfig config(int schedulerPort) {
        return new WorkerConfig("worker", "advertised", 50061, "localhost", schedulerPort, 1000, 10);
    }
}
