package vn.edu.hcmut.distsys.scheduler.coordination;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.SchedulerHeartbeatResponse;
import vn.edu.hcmut.distsys.proto.VoteRequest;
import vn.edu.hcmut.distsys.proto.VoteResponse;
import vn.edu.hcmut.distsys.scheduler.SchedulerCoordinationServiceImpl;
import vn.edu.hcmut.distsys.scheduler.config.PeerAddress;

import java.net.ServerSocket;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** RequestVote over a real gRPC server on a local port. */
class GrpcPeerClientTest {

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final CoordinationState voterState = new CoordinationState("node-2");
    private Server server;
    private GrpcPeerClient client;

    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.shutdownNow();
        }
        timer.shutdownNow();
    }

    @Test
    void requestVoteRoundTripsThroughGrpc() throws Exception {
        startVoterServer();

        VoteResponse response = client.requestVote(
                VoteRequest.newBuilder().setCandidateId("node-1").setTerm(3).build())
                .get(5, TimeUnit.SECONDS);

        assertTrue(response.getVoteGranted());
        assertEquals(3, response.getCurrentTerm());
        assertEquals("node-1", voterState.snapshot().votedFor());
    }

    @Test
    void heartbeatRoundTripsThroughGrpc() throws Exception {
        startVoterServer();

        SchedulerHeartbeatResponse response = client.sendHeartbeat(
                SchedulerHeartbeatRequest.newBuilder().setLeaderId("node-1").setTerm(2).build())
                .get(5, TimeUnit.SECONDS);

        assertTrue(response.getAccepted());
        assertEquals(2, response.getCurrentTerm());
        assertEquals("node-1", voterState.snapshot().leaderId());
    }

    private void startVoterServer() throws Exception {
        ElectionManager voter = new ElectionManager(voterState, List.of(), 3_600_000, 3_600_000, 3_600_000,
                new Random(1), timer, (nodeId, term) -> { });
        server = ServerBuilder.forPort(0)
                .addService(new SchedulerCoordinationServiceImpl(voter))
                .build()
                .start();
        client = new GrpcPeerClient(new PeerAddress("node-2", "localhost", server.getPort()), 2_000);
    }

    @Test
    void unreachablePeerFailsInsteadOfBlocking() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort(); // free port, nothing listens after close
        }
        client = new GrpcPeerClient(new PeerAddress("node-2", "localhost", closedPort), 300);

        ExecutionException failure = assertThrows(ExecutionException.class, () ->
                client.requestVote(VoteRequest.newBuilder().setCandidateId("node-1").setTerm(1).build())
                        .get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof io.grpc.StatusRuntimeException);
    }
}
