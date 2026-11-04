package vn.edu.hcmut.distsys.scheduler;

import io.grpc.*;
import org.junit.jupiter.api.*;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.ElectionManager;
import vn.edu.hcmut.distsys.scheduler.replication.ReplicatedTaskLog;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class SchedulerDiagnosticsTest {
    private final CoordinationState state = new CoordinationState("follower");
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final ReplicatedTaskLog log = new ReplicatedTaskLog(state, List.of(), tasks, timer, 1000);
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private Server server;
    private ManagedChannel channel;
    private SchedulerCoordinationServiceGrpc.SchedulerCoordinationServiceBlockingStub stub;
    @BeforeEach void start() throws Exception {
        var stream = new PrintStream(output) {
            @Override public void println(String line) {
                assertFalse(Thread.holdsLock(state), "Diagnostic output must remain outside coordination locks");
                super.println(line);
            }
        };
        var diagnostics = new SchedulerDiagnostics(state, log, tasks, stream);
        diagnostics.publish();
        var election = new ElectionManager(state, List.of(), log, 100, 200, 30, new Random(1), timer, (id, term) -> { });
        server = ServerBuilder.forPort(0).intercept(diagnostics)
                .addService(new SchedulerCoordinationServiceImpl(election)).build().start();
        channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        stub = SchedulerCoordinationServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS);
    }
    @AfterEach void stop() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        timer.shutdownNow();
    }
    private LogEntry entry() {
        return LogEntry.newBuilder().setIndex(1).setTerm(1).setEvent(TaskEvent.newBuilder().setSubmitted(
                TaskSubmittedEvent.newBuilder().setTaskId("task").setClientRequestId("request")
                        .setPayload("FIBONACCI 10").setAtMs(123))).build();
    }
    @Test void reportsLocalFollowerStateOnlyAfterCommitAndWithoutMutatingIt() throws Exception {
        var append = AppendEntriesRequest.newBuilder().setLeaderId("leader").setTerm(1).addEntries(entry()).build();
        assertTrue(stub.appendEntries(append).getAccepted());
        assertTrue(tasks.findByTaskId("task").isEmpty());
        assertFalse(output.toString(StandardCharsets.UTF_8).contains("COMMITTED_EVENT"));
        assertTrue(stub.appendEntries(append.toBuilder().clearEntries().setPrevLogIndex(1).setPrevLogTerm(1)
                .setLeaderCommit(1).build()).getAccepted());
        String text = output.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("role=FOLLOWER ready=false commitIndex=1"));
        String encoded = text.lines().filter(line -> line.startsWith("LOCAL_TASK ")).findFirst().orElseThrow()
                .split(" task=", 2)[1].split(" ")[0];
        assertEquals("task", Task.parseFrom(Base64.getUrlDecoder().decode(encoded)).getTaskId());
        assertEquals("FIBONACCI 10", tasks.findByTaskId("task").orElseThrow().payload());
        assertEquals(1, text.lines().filter(line -> line.startsWith("COMMITTED_EVENT ")).count());
        stub.appendEntries(append.toBuilder().setLeaderCommit(1).build());
        assertEquals(1, output.toString(StandardCharsets.UTF_8).lines().filter(line -> line.startsWith("COMMITTED_EVENT ")).count());
    }
    @Test void rejectedEntriesNeverBecomeDiagnosticCommitEvidence() {
        assertFalse(stub.appendEntries(AppendEntriesRequest.newBuilder().setLeaderId("leader").setTerm(1)
                .setPrevLogIndex(7).setPrevLogTerm(1).addEntries(entry()).setLeaderCommit(8).build()).getAccepted());
        assertEquals(0, log.commitIndex());
        assertTrue(tasks.findByTaskId("task").isEmpty());
        assertFalse(output.toString(StandardCharsets.UTF_8).contains("COMMITTED_EVENT"));
    }
}
