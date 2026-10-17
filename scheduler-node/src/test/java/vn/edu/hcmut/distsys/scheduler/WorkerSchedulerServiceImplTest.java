package vn.edu.hcmut.distsys.scheduler;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationRequest;
import vn.edu.hcmut.distsys.proto.WorkerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class WorkerSchedulerServiceImplTest {
    private final WorkerRegistry registry = new WorkerRegistry();
    private Server server;
    private ManagedChannel channel;
    private WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub stub;

    @BeforeEach
    void start() throws Exception {
        server = ServerBuilder.forPort(0).addService(new WorkerSchedulerServiceImpl(registry)).build().start();
        channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        stub = WorkerSchedulerServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stop() throws Exception {
        if (channel != null) channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        if (server != null) server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void registersThreeWorkersAndUpdatesDuplicateAddressOverGrpc() {
        for (int i = 1; i <= 3; i++) {
            assertTrue(stub.withDeadlineAfter(3, TimeUnit.SECONDS)
                    .registerWorker(request("worker-" + i, "worker-" + i, 50060 + i)).getAccepted());
        }
        assertTrue(stub.registerWorker(request("worker-1", "worker-1", 50061)).getAccepted());
        assertEquals(3, registry.listHealthyWorkers().size());
        stub.registerWorker(request("worker-1", "replacement", 51061));
        assertEquals(3, registry.listWorkers().size());
        assertEquals("replacement", registry.findById("worker-1").orElseThrow().host());
        assertEquals(51061, registry.findById("worker-1").orElseThrow().port());
    }

    @Test
    void heartbeatUsesArrivalTimeAndDoesNotInventUnknownWorkers() {
        assertFalse(stub.sendHeartbeat(WorkerHeartbeatRequest.newBuilder().setWorkerId("unknown").build()).getAccepted());
        stub.registerWorker(request("worker", "localhost", 50061));
        var before = registry.findById("worker").orElseThrow().lastSeenAt();
        assertTrue(stub.sendHeartbeat(WorkerHeartbeatRequest.newBuilder().setWorkerId("worker")
                .setTimestampMs(Long.MAX_VALUE).build()).getAccepted());
        var after = registry.findById("worker").orElseThrow().lastSeenAt();
        assertFalse(after.isBefore(before));
        assertTrue(after.isBefore(java.time.Instant.now().plusSeconds(1)));
        var error = assertThrows(StatusRuntimeException.class,
                () -> stub.sendHeartbeat(WorkerHeartbeatRequest.getDefaultInstance()));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
    }

    @Test
    void rejectsInvalidWireRequestsWithoutChangingRegistry() {
        for (var invalid : List.of(request("", "host", 1), request("w", " ", 1),
                request("w", "http://host", 1), request("w", "host", 0),
                request("w", "host", -1), request("w", "host", 65536))) {
            var error = assertThrows(StatusRuntimeException.class, () -> stub.registerWorker(invalid));
            assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        }
        assertTrue(registry.listWorkers().isEmpty());
    }

    private WorkerRegistrationRequest request(String id, String host, int port) {
        return WorkerRegistrationRequest.newBuilder().setWorkerId(id).setHost(host).setPort(port).build();
    }
}
