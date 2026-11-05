package vn.edu.hcmut.distsys.worker;

import io.grpc.*;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;
import vn.edu.hcmut.distsys.rpc.SchedulerEndpoint;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class LeaderAwareWorkerSchedulerClientTest {
    private final List<String> calls = Collections.synchronizedList(new ArrayList<>());
    private final List<Node> nodes = new ArrayList<>();
    private final List<LeaderAwareWorkerSchedulerClient> clients = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();

    @AfterEach void stop() throws Exception {
        nodes.forEach(node -> { node.registrationRelease.countDown(); node.heartbeatRelease.countDown(); });
        clients.forEach(LeaderAwareWorkerSchedulerClient::close);
        for (var channel : channels) assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
        for (var node : nodes) node.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    private Node node(String id) throws Exception {
        Node node = new Node(id); nodes.add(node); return node;
    }
    private LeaderAwareWorkerSchedulerClient client(Node... endpoints) {
        return client(ms -> { throw new AssertionError("Unexpected second routing round"); }, endpoints);
    }
    private LeaderAwareWorkerSchedulerClient client(LeaderAwareWorkerSchedulerClient.Sleeper sleeper, Node... endpoints) {
        var addresses = new ArrayList<SchedulerEndpoint>();
        var map = new LinkedHashMap<String, ManagedChannel>();
        for (var node : endpoints) {
            addresses.add(new SchedulerEndpoint(node.id, "localhost", node.server.getPort()));
            var channel = ManagedChannelBuilder.forAddress("localhost", node.server.getPort()).usePlaintext().build();
            channels.add(channel); map.put(node.id, channel);
        }
        var config = new WorkerConfig("worker", "advertised", 50061, addresses, 1000, 1);
        var client = new LeaderAwareWorkerSchedulerClient(config, new HeartbeatConfig(10, 300),
                new ExecutionConfig(1, 16, 1000, 1), map, true, sleeper);
        clients.add(client); return client;
    }
    private TaskStartedRequest started() {
        return TaskStartedRequest.newBuilder().setWorkerId("worker").setTaskId("task").setAttempt(2).build();
    }
    private TaskResultRequest result() {
        return TaskResultRequest.newBuilder().setWorkerId("worker").setTaskId("task").setAttempt(2)
                .setSuccess(true).setResult("55").build();
    }
    private WorkerHeartbeatRequest heartbeat() {
        return WorkerHeartbeatRequest.newBuilder().setWorkerId("worker").setTimestampMs(123).build();
    }

    @Test void followerFirstUsesHintAndAllOperationsShareTheSuccessfulLeader() throws Exception {
        var first = node("first"); first.leader = false; first.hint = "third";
        var second = node("second"); second.leader = false;
        var third = node("third");
        var client = client(first, second, third);
        client.registerWorker();
        assertEquals(List.of("first:register", "third:register"), calls);
        assertTrue(client.sendHeartbeat(heartbeat()));
        assertTrue(client.reportTaskStarted(started()));
        assertTrue(client.reportTaskResult(result()));
        assertFalse(calls.stream().anyMatch(call -> call.startsWith("second:")));
        assertEquals(1, third.registrations.get());
    }

    @ParameterizedTest @ValueSource(strings = {"", "unknown", "second"})
    void absentUnknownOrUnreachableHintsDoNotTrapRegistration(String hint) throws Exception {
        var first = node("first"); first.leader = false; first.hint = hint;
        var second = node("second");
        var third = node("third");
        // Capture configured port before shutting down the hinted endpoint.
        var client = client(first, second, third);
        second.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        client.registerWorker();
        assertTrue(third.known.get());
        assertEquals(1, first.registrations.get());
    }

    @Test void cyclicHintsVisitEachEndpointOncePerHeartbeatCycle() throws Exception {
        var a = node("a"); a.leader = false; a.hint = "b";
        var b = node("b"); b.leader = false; b.hint = "a";
        var c = node("c"); c.leader = false; c.hint = "unknown";
        var error = assertThrows(StatusRuntimeException.class, () -> client(a, b, c).sendHeartbeat(heartbeat()));
        assertTrue(LeaderRouting.isNotLeader(error));
        assertEquals(List.of("a:heartbeat", "b:heartbeat", "c:heartbeat"), calls);
    }

    @Test void unknownWorkerHeartbeatRegistersOnTheSameLeaderWithoutFallback() throws Exception {
        var leader = node("leader"); var other = node("other");
        var client = client(leader, other);
        assertFalse(client.sendHeartbeat(heartbeat()));
        assertEquals(List.of("leader:heartbeat", "leader:register"), calls);
        assertTrue(client.sendHeartbeat(heartbeat()));
        assertEquals("worker", leader.registration.getWorkerId());
        assertEquals("advertised", leader.registration.getHost());
        assertEquals(50061, leader.registration.getPort());
    }

    @Test void registrationRedirectAfterUnknownHeartbeatResumesDiscovery() throws Exception {
        var a = node("a"); var b = node("b");
        a.registrationError = LeaderRouting.notLeader("b");
        var client = client(a, b);
        assertFalse(client.sendHeartbeat(heartbeat()));
        assertTrue(b.known.get());
        assertEquals(List.of("a:heartbeat", "a:register", "b:heartbeat", "b:register"), calls);
    }

    @ParameterizedTest @CsvSource({"start,UNAVAILABLE", "result,UNAVAILABLE", "start,DEADLINE_EXCEEDED", "result,DEADLINE_EXCEEDED"})
    void reportsRetainTheirExactRequestAcrossTransportFailuresAndRedirects(String operation, Status.Code transientCode) throws Exception {
        var a = node("a"); var b = node("b"); var c = node("c");
        a.reportError = Status.fromCode(transientCode).asRuntimeException();
        b.reportError = LeaderRouting.notLeader("c");
        var client = client(a, b, c);
        if (operation.equals("start")) assertTrue(client.reportTaskStarted(started()));
        else assertTrue(client.reportTaskResult(result()));
        for (var n : nodes) {
            assertEquals(1, n.registrations.get(), "Each new reporting destination must know this worker");
            assertEquals(operation.equals("start") ? started() : result(), n.reports.getFirst());
        }
    }

    @ParameterizedTest @ValueSource(strings = {"start", "result"})
    void definitiveFalseNeverSeeksAnotherScheduler(String operation) throws Exception {
        var a = node("a"); a.reportAccepted = false;
        var b = node("b");
        var client = client(a, b);
        if (operation.equals("start")) assertFalse(client.reportTaskStarted(started()));
        else assertFalse(client.reportTaskResult(result()));
        assertEquals(0, b.registrations.get());
        assertTrue(b.reports.isEmpty());
    }

    @Test void permanentApplicationErrorAndRegistrationFalseAreNotRoutingFailures() throws Exception {
        var a = node("a"); var b = node("b");
        a.reportError = Status.INVALID_ARGUMENT.asRuntimeException();
        var client = client(a, b);
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                () -> client.reportTaskResult(result())).getStatus().getCode());
        a.registrationAccepted = false;
        assertThrows(IllegalStateException.class, client::registerWorker);
        assertEquals(0, b.registrations.get());
    }

    @Test void heartbeatAndReportingShareOneRegistrationInFlight() throws Exception {
        var a = node("a"); a.blockRegistration = true;
        var client = client(a);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var beat = executor.submit(() -> client.sendHeartbeat(heartbeat()));
            assertTrue(a.registrationEntered.await(5, TimeUnit.SECONDS));
            var reportEntered = new CountDownLatch(1);
            var report = executor.submit(() -> { reportEntered.countDown(); return client.reportTaskStarted(started()); });
            assertTrue(reportEntered.await(5, TimeUnit.SECONDS));
            assertFalse(report.isDone());
            a.registrationRelease.countDown();
            assertFalse(beat.get(5, TimeUnit.SECONDS));
            assertTrue(report.get(5, TimeUnit.SECONDS));
            assertEquals(1, a.registrations.get());
        } finally { a.registrationRelease.countDown(); }
    }

    @Test void heartbeatIsIndependentOfAResultWaitingForCommitAndShutdownCancelsThatWait() throws Exception {
        var a = node("a"); a.stallReport = true;
        var client = client(a);
        client.registerWorker();
        try (var executor = Executors.newSingleThreadExecutor()) {
            var report = executor.submit(() -> {
                try { client.reportTaskResult(result()); fail("Expected routing shutdown"); return false; }
                catch (InterruptedException expected) { return Thread.currentThread().isInterrupted(); }
            });
            assertTrue(a.reportEntered.await(5, TimeUnit.SECONDS));
            assertTrue(client.sendHeartbeat(heartbeat()));
            assertFalse(report.isDone());
            client.close();
            assertTrue(report.get(5, TimeUnit.SECONDS));
        }
    }

    @Test void lateOldLeaderHeartbeatCannotOverwriteTheNewReportingDestination() throws Exception {
        var a = node("a"); var b = node("b");
        var client = client(a, b);
        client.registerWorker(); a.blockHeartbeat = true;
        try (var executor = Executors.newSingleThreadExecutor()) {
            var oldHeartbeat = executor.submit(() -> client.sendHeartbeat(heartbeat()));
            assertTrue(a.heartbeatEntered.await(5, TimeUnit.SECONDS));
            a.reportError = LeaderRouting.notLeader("b");
            assertTrue(client.reportTaskResult(result()));
            a.heartbeatRelease.countDown();
            assertTrue(oldHeartbeat.get(5, TimeUnit.SECONDS));
            calls.clear();
            assertTrue(client.sendHeartbeat(heartbeat()));
            assertEquals(List.of("b:heartbeat"), calls);
        } finally { a.heartbeatRelease.countDown(); }
    }

    @ParameterizedTest @ValueSource(strings = {"registration", "start", "result"})
    void workerLifetimeRetriesStopOnCloseDuringBackoff(String operation) throws Exception {
        var a = node("a"); a.registrationError = Status.UNAVAILABLE.asRuntimeException();
        var backingOff = new CountDownLatch(1);
        var client = client(ms -> { backingOff.countDown(); new CountDownLatch(1).await(); }, a);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var stopped = executor.submit(() -> {
                try {
                    if (operation.equals("registration")) client.registerWorker();
                    else if (operation.equals("start")) client.reportTaskStarted(started());
                    else client.reportTaskResult(result());
                    return false;
                } catch (InterruptedException expected) { return Thread.currentThread().isInterrupted(); }
            });
            assertTrue(backingOff.await(5, TimeUnit.SECONDS));
            client.close();
            assertTrue(stopped.get(5, TimeUnit.SECONDS));
        }
        assertTrue(channels.stream().allMatch(ManagedChannel::isTerminated));
    }

    private final class Node extends WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase {
        final String id;
        final Server server;
        final AtomicBoolean known = new AtomicBoolean();
        final AtomicInteger registrations = new AtomicInteger();
        final List<Object> reports = Collections.synchronizedList(new ArrayList<>());
        final CountDownLatch registrationEntered = new CountDownLatch(1), registrationRelease = new CountDownLatch(1);
        final CountDownLatch heartbeatEntered = new CountDownLatch(1), heartbeatRelease = new CountDownLatch(1);
        final CountDownLatch reportEntered = new CountDownLatch(1);
        volatile boolean leader = true, registrationAccepted = true, reportAccepted = true;
        volatile boolean blockRegistration, blockHeartbeat, stallReport;
        volatile String hint;
        volatile StatusRuntimeException registrationError, reportError;
        volatile WorkerRegistrationRequest registration;
        Node(String id) throws Exception { this.id = id; server = ServerBuilder.forPort(0).addService(this).build().start(); }
        boolean reject(StreamObserver<?> observer) {
            if (leader) return false;
            observer.onError(LeaderRouting.notLeader(hint)); return true;
        }
        void await(CountDownLatch latch) {
            try { assertTrue(latch.await(5, TimeUnit.SECONDS)); }
            catch (InterruptedException e) { throw new AssertionError(e); }
        }
        public void registerWorker(WorkerRegistrationRequest request, StreamObserver<WorkerRegistrationResponse> observer) {
            calls.add(id + ":register"); registrations.incrementAndGet();
            if (reject(observer)) return;
            if (registrationError != null) { observer.onError(registrationError); return; }
            registrationEntered.countDown(); if (blockRegistration) await(registrationRelease);
            registration = request; known.set(registrationAccepted);
            observer.onNext(WorkerRegistrationResponse.newBuilder().setAccepted(registrationAccepted).build()); observer.onCompleted();
        }
        public void sendHeartbeat(WorkerHeartbeatRequest request, StreamObserver<WorkerHeartbeatResponse> observer) {
            calls.add(id + ":heartbeat");
            if (reject(observer)) return;
            heartbeatEntered.countDown(); if (blockHeartbeat) await(heartbeatRelease);
            observer.onNext(WorkerHeartbeatResponse.newBuilder().setAccepted(known.get()).build()); observer.onCompleted();
        }
        public void reportTaskStarted(TaskStartedRequest request, StreamObserver<TaskStartedResponse> observer) {
            calls.add(id + ":start"); reports.add(request); reportEntered.countDown();
            if (reportError != null) { observer.onError(reportError); return; }
            if (stallReport) return;
            observer.onNext(TaskStartedResponse.newBuilder().setAccepted(reportAccepted).build()); observer.onCompleted();
        }
        public void reportTaskResult(TaskResultRequest request, StreamObserver<TaskResultResponse> observer) {
            calls.add(id + ":result"); reports.add(request); reportEntered.countDown();
            if (reportError != null) { observer.onError(reportError); return; }
            if (stallReport) return;
            observer.onNext(TaskResultResponse.newBuilder().setAccepted(reportAccepted).build()); observer.onCompleted();
        }
    }
}
