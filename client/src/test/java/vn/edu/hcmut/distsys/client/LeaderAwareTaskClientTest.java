package vn.edu.hcmut.distsys.client;

import vn.edu.hcmut.distsys.rpc.SchedulerEndpoint;

import io.grpc.*;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.scheduler.ClientSchedulerServiceImpl;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/** Real RPC transport with deterministic role changes and an injectable retry clock. */
@Timeout(20)
class LeaderAwareTaskClientTest {
    private final List<Node> nodes = new ArrayList<>();
    private final List<Server> servers = new ArrayList<>();
    private final List<LeaderAwareTaskClient> clients = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final List<String> submissions = new CopyOnWriteArrayList<>();

    @AfterEach
    void closeResources() throws Exception {
        clients.forEach(LeaderAwareTaskClient::close);
        servers.forEach(Server::shutdownNow);
        for (var channel : channels) {
            assertTrue(channel.isShutdown());
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
        }
        for (var server : servers) assertTrue(server.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    void sameClientFollowsAHintAndContinuesAfterCachedLeaderDies() throws Exception {
        var first = node("entry");
        var initialLeader = node("initial");
        var nextLeader = node("replacement");
        elect(initialLeader);
        var client = client(config(1000, 10000, 100), nanos -> { });
        var oldTask = client.submitTask(request("first-request"));
        assertEquals("initial", oldTask.getLeaderId());
        assertEquals(List.of("entry", "initial"), submissions);
        assertEquals(oldTask.getTaskId(), client.getTaskStatus(query(oldTask.getTaskId())).getTask().getTaskId());
        assertEquals(0, first.queries.get(), "Successful leader should be cached");

        initialLeader.server.shutdownNow();
        assertTrue(initialLeader.server.awaitTermination(5, TimeUnit.SECONDS));
        elect(nextLeader);
        var newTask = client.submitTask(request("second-request"));

        assertEquals("replacement", newTask.getLeaderId());
        assertEquals(List.of("entry", "initial", "entry", "replacement"), submissions);
        assertEquals(newTask, client.submitTask(request("second-request")));
        var notFound = assertThrows(StatusRuntimeException.class, () -> client.getTaskStatus(query(oldTask.getTaskId())));
        assertEquals(Status.Code.NOT_FOUND, notFound.getStatus().getCode(), "Task state is not replicated across leaders");
    }

    @Test
    void queryFollowsLeaderRatherThanReadingAFollowerRepository() throws Exception {
        node("follower");
        var leader = node("leader");
        node("other");
        elect(leader);
        var task = leader.tasks.create("task", "request", "payload");
        var client = client(config(1000, 10000, 100), nanos -> { });
        assertEquals(task.taskId(), client.getTaskStatus(query("task")).getTask().getTaskId());
        assertEquals(1, nodes.getFirst().queries.get());
        assertEquals(1, leader.queries.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void missingOrUnknownHintFallsBackInConfiguredOrder(boolean unknown) throws Exception {
        var first = node("first");
        node("second");
        var leader = node("third");
        if (unknown) first.state.acceptLeader(1, "not-configured");
        leader.state.becomeLeader(leader.state.becomeCandidate().orElseThrow());
        var client = client(config(1000, 10000, 100), nanos -> { });
        assertEquals("third", client.submitTask(request("request")).getLeaderId());
        assertEquals(List.of("first", "second", "third"), submissions);
        assertEquals(3, channels.size(), "Unknown hints must never create another channel");
    }

    @Test
    void staleHintToUnreachableSchedulerDoesNotPreventFallback() throws Exception {
        var first = node("first");
        var unavailable = node("unavailable");
        var leader = node("third");
        first.state.acceptLeader(1, "unavailable");
        var config = config(1000, 10000, 100);
        unavailable.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        leader.state.becomeLeader(leader.state.becomeCandidate().orElseThrow());
        var client = client(config, nanos -> { });
        assertEquals("third", client.submitTask(request("request")).getLeaderId());
        assertEquals(List.of("first", "third"), submissions);
    }

    @Test
    void retriesThroughAnElectionWindowWithoutChangingConfigurationOrRequest() throws Exception {
        node("first");
        node("second");
        var leader = node("third");
        AtomicInteger pauses = new AtomicInteger();
        var client = client(config(1000, 10000, 100), nanos -> {
            if (pauses.incrementAndGet() == 1) elect(leader);
        });
        var request = request("stable-id");
        assertEquals("third", client.submitTask(request).getLeaderId());
        assertEquals(1, pauses.get());
        for (var node : nodes) assertTrue(node.requests.stream().allMatch(request::equals));
    }

    @Test
    void cyclicStaleHintsCannotPreventFallbackToTheRemainingEndpoint() throws Exception {
        var first = node("first");
        var second = node("second");
        var leader = node("third");
        first.state.acceptLeader(1, "second");
        second.state.acceptLeader(1, "first");
        leader.state.becomeLeader(leader.state.becomeCandidate().orElseThrow());
        var client = client(config(1000, 10000, 100), nanos -> fail("Cyclic hints must not prevent this round completing"));
        assertEquals("third", client.submitTask(request("request")).getLeaderId());
        assertEquals(List.of("first", "second", "third"), submissions);
    }

    @Test
    void ambiguousLostAckRetriesTheSameRequestAndDeduplicatesOnThatLeader() throws Exception {
        node("first");
        node("second");
        var leader = node("third");
        elect(leader);
        leader.dropNextSubmission.set(true);
        var request = request("same-id-and-payload");
        var client = client(config(1000, 10000, 100), nanos -> { });
        var response = client.submitTask(request);
        assertEquals(List.of(request, request), leader.requests);
        assertEquals(1, leader.tasks.listPendingTasks().size());
        assertEquals(response.getTaskId(), leader.tasks.findByClientRequestId(request.getClientRequestId()).orElseThrow().taskId());
    }

    @Test
    void leaderValidationErrorsAreNotRetried() throws Exception {
        node("first");
        var leader = node("second");
        node("third");
        elect(leader);
        var client = client(config(1000, 10000, 100), nanos -> fail("Application errors must not trigger backoff"));
        var error = assertThrows(StatusRuntimeException.class, () -> client.submitTask(request("")));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        assertEquals(List.of("first", "second"), submissions);
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"UNAVAILABLE", "DEADLINE_EXCEEDED"})
    void transientRpcErrorsTryOtherConfiguredEndpoints(Status.Code code) throws Exception {
        var failing = failingEndpoint("failing", code, false);
        var leader = node("leader");
        leader.state.becomeLeader(leader.state.becomeCandidate().orElseThrow());
        var config = new ClientConfig(List.of(failing, leader.endpoint()), 1000, 10000, 100);
        var client = client(config, nanos -> fail("Fallback within a round should not wait"));
        assertEquals("leader", client.submitTask(request("request")).getLeaderId());
    }

    @Test
    void silentEndpointHasAFiniteDeadlineAndFallsBack() throws Exception {
        var silent = failingEndpoint("silent", Status.Code.DEADLINE_EXCEEDED, true);
        var leader = node("leader");
        leader.state.becomeLeader(leader.state.becomeCandidate().orElseThrow());
        var client = client(new ClientConfig(List.of(silent, leader.endpoint()), 200, 10000, 100), nanos -> { });
        assertEquals("leader", client.submitTask(request("request")).getLeaderId());
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"INVALID_ARGUMENT", "NOT_FOUND", "PERMISSION_DENIED", "FAILED_PRECONDITION"})
    void unrelatedApplicationErrorsAreNotMistakenForNotLeader(Status.Code code) throws Exception {
        var endpoint = failingEndpoint("application-error", code, false);
        var client = client(new ClientConfig(List.of(endpoint), 1000, 10000, 100),
                nanos -> fail("Non-transient application error was retried"));
        var error = assertThrows(StatusRuntimeException.class, () -> client.submitTask(request("request")));
        assertEquals(code, error.getStatus().getCode());
        assertEquals("APPLICATION_ERROR", error.getStatus().getDescription());
    }

    @Test
    void missingLeaderStopsAtOverallDeadlineWithDeterministicBackoff() throws Exception {
        node("first");
        node("second");
        node("third");
        AtomicInteger pauses = new AtomicInteger();
        var client = client(config(1000, 1000, 250), nanos -> pauses.incrementAndGet());
        var error = assertThrows(StatusRuntimeException.class, () -> client.submitTask(request("request")));
        assertEquals(Status.Code.DEADLINE_EXCEEDED, error.getStatus().getCode());
        assertEquals(4, pauses.get());
        assertEquals(12, submissions.size());
    }

    @Test
    void interruptionStopsRetriesAndPreservesTheInterruptFlag() throws Exception {
        node("first");
        var client = client(config(1000, 10000, 100), nanos -> {
            throw new InterruptedException("test interruption");
        });
        try {
            assertThrows(InterruptedException.class, () -> client.submitTask(request("request")));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    private LeaderAwareTaskClient client(ClientConfig config, LeaderAwareTaskClient.Sleeper onPause) {
        var clock = new AtomicLong();
        var client = new LeaderAwareTaskClient(config, clock::get, nanos -> {
            onPause.sleep(nanos);
            clock.addAndGet(nanos);
        }, endpoint -> {
            var channel = ManagedChannelBuilder.forAddress(endpoint.host(), endpoint.port()).usePlaintext().build();
            channels.add(channel);
            return channel;
        });
        clients.add(client);
        return client;
    }

    private ClientConfig config(long rpc, long total, long backoff) {
        return new ClientConfig(nodes.stream().map(Node::endpoint).toList(), rpc, total, backoff);
    }

    private Node node(String id) throws Exception {
        var node = new Node(id);
        nodes.add(node);
        return node;
    }

    private void elect(Node leader) {
        long term = nodes.stream().mapToLong(node -> node.state.snapshot().currentTerm()).max().orElseThrow() + 1;
        leader.state.observeTerm(term - 1);
        assertTrue(leader.state.becomeLeader(leader.state.becomeCandidate().orElseThrow()));
        for (var node : nodes) {
            if (node != leader) node.state.acceptLeader(term, leader.id);
        }
    }

    private SchedulerEndpoint failingEndpoint(String id, Status.Code code, boolean silent) throws Exception {
        var server = ServerBuilder.forPort(0).addService(new ClientSchedulerServiceGrpc.ClientSchedulerServiceImplBase() {
            @Override
            public void submitTask(SubmitTaskRequest request, StreamObserver<SubmitTaskResponse> observer) {
                if (!silent) observer.onError(Status.fromCode(code).withDescription("APPLICATION_ERROR").asRuntimeException());
            }
        }).build().start();
        servers.add(server);
        return new SchedulerEndpoint(id, "localhost", server.getPort());
    }

    private static SubmitTaskRequest request(String id) {
        return SubmitTaskRequest.newBuilder().setClientRequestId(id).setPayload("opaque payload").build();
    }

    private static GetTaskStatusRequest query(String id) {
        return GetTaskStatusRequest.newBuilder().setTaskId(id).build();
    }

    private final class Node {
        private final String id;
        private final CoordinationState state;
        private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
        private final List<SubmitTaskRequest> requests = new CopyOnWriteArrayList<>();
        private final AtomicInteger queries = new AtomicInteger();
        private final AtomicBoolean dropNextSubmission = new AtomicBoolean();
        private final Server server;

        private Node(String id) throws Exception {
            this.id = id;
            state = new CoordinationState(id);
            ServerInterceptor recorder = new ServerInterceptor() {
                @Override
                public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call,
                        Metadata headers, ServerCallHandler<Req, Resp> next) {
                    boolean submit = call.getMethodDescriptor().getBareMethodName().equals("SubmitTask");
                    boolean drop = submit && dropNextSubmission.compareAndSet(true, false);
                    var forwarded = new ForwardingServerCall.SimpleForwardingServerCall<Req, Resp>(call) {
                        @Override public void sendMessage(Resp message) { if (!drop) super.sendMessage(message); }
                        @Override public void close(Status status, Metadata trailers) {
                            super.close(drop && status.isOk() ? Status.UNAVAILABLE : status, trailers);
                        }
                    };
                    var listener = next.startCall(forwarded, headers);
                    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<Req>(listener) {
                        @Override public void onMessage(Req message) {
                            if (message instanceof SubmitTaskRequest request) {
                                submissions.add(id);
                                requests.add(request);
                            } else {
                                queries.incrementAndGet();
                            }
                            super.onMessage(message);
                        }
                    };
                }
            };
            server = ServerBuilder.forPort(0).addService(ServerInterceptors.intercept(
                    new ClientSchedulerServiceImpl(tasks, state), recorder)).build().start();
            servers.add(server);
        }

        private SchedulerEndpoint endpoint() {
            return new SchedulerEndpoint(id, "localhost", server.getPort());
        }
    }
}
