package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationRequest;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationResponse;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class WorkerRegistrationClientTest {
    private Server server;
    private ManagedChannel channel;

    @AfterEach
    void stop() throws Exception {
        if (channel != null) channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        if (server != null) server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void retriesTransientFailuresAndSendsConfiguredIdentity() throws Exception {
        var calls = new AtomicInteger();
        var received = new AtomicReference<WorkerRegistrationRequest>();
        var client = start((request, observer) -> {
            received.set(request);
            switch (calls.incrementAndGet()) {
                case 1 -> observer.onError(Status.UNAVAILABLE.asRuntimeException());
                case 2 -> observer.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
                default -> {
                    observer.onNext(WorkerRegistrationResponse.newBuilder().setAccepted(true).build());
                    observer.onCompleted();
                }
            }
        }, 1);
        client.register();
        assertEquals(3, calls.get());
        assertEquals("configured-worker", received.get().getWorkerId());
        assertEquals("advertised-host", received.get().getHost());
        assertEquals(51061, received.get().getPort());
    }

    @Test
    void doesNotRetryPermanentRpcErrors() throws Exception {
        var calls = new AtomicInteger();
        var client = start((request, observer) -> {
            calls.incrementAndGet();
            observer.onError(Status.INVALID_ARGUMENT.asRuntimeException());
        }, 1);
        var error = assertThrows(StatusRuntimeException.class, client::register);
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        assertEquals(1, calls.get());
    }

    @Test
    void rejectedRegistrationFailsExplicitly() throws Exception {
        var client = start((request, observer) -> {
            observer.onNext(WorkerRegistrationResponse.getDefaultInstance());
            observer.onCompleted();
        }, 1);
        assertThrows(IllegalStateException.class, client::register);
    }

    @Test
    void retryLoopCanBeInterruptedDuringShutdown() throws Exception {
        var called = new CountDownLatch(1);
        var finished = new CountDownLatch(1);
        var client = start((request, observer) -> {
            observer.onError(Status.UNAVAILABLE.asRuntimeException());
            called.countDown();
        }, 60000);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var future = executor.submit(() -> {
                try {
                    client.register();
                } catch (InterruptedException | StatusRuntimeException ignored) {
                } finally {
                    finished.countDown();
                }
            });
            assertTrue(called.await(5, TimeUnit.SECONDS));
            future.cancel(true);
            assertTrue(finished.await(5, TimeUnit.SECONDS));
        }
    }

    private WorkerRegistrationClient start(
            BiConsumer<WorkerRegistrationRequest, StreamObserver<WorkerRegistrationResponse>> handler,
            long retryMs) throws Exception {
        server = ServerBuilder.forPort(0).addService(new WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase() {
            @Override
            public void registerWorker(WorkerRegistrationRequest request,
                                       StreamObserver<WorkerRegistrationResponse> observer) {
                handler.accept(request, observer);
            }
        }).build().start();
        channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        return new WorkerRegistrationClient(channel,
                new WorkerConfig("configured-worker", "advertised-host", 51061, "localhost", server.getPort(), 3000, retryMs));
    }
}
