package vn.edu.hcmut.distsys.client;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import vn.edu.hcmut.distsys.proto.*;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class TaskClientTest {
    private final AtomicReference<SubmitTaskRequest> submitted = new AtomicReference<>();
    private final AtomicInteger queries = new AtomicInteger();
    private final AtomicInteger pending = new AtomicInteger();
    private TaskStatus terminal = TaskStatus.COMPLETED;
    private boolean silent;
    private Server server;
    private Map<String, String> environment;
    private final ByteArrayOutputStream output = new ByteArrayOutputStream(), errors = new ByteArrayOutputStream();
    private final AtomicLong ticks = new AtomicLong();

    @BeforeEach void start() throws Exception {
        server = ServerBuilder.forPort(0).addService(new ClientSchedulerServiceGrpc.ClientSchedulerServiceImplBase() {
            public void submitTask(SubmitTaskRequest request, StreamObserver<SubmitTaskResponse> observer) {
                submitted.set(request);
                observer.onNext(SubmitTaskResponse.newBuilder().setTaskId("task").setLeaderId("node")
                        .setStatus(TaskStatus.PENDING).build()); observer.onCompleted();
            }
            public void getTaskStatus(GetTaskStatusRequest request, StreamObserver<GetTaskStatusResponse> observer) {
                queries.incrementAndGet();
                if (silent) return;
                if (!request.getTaskId().equals("task")) { observer.onError(Status.NOT_FOUND.asRuntimeException()); return; }
                observer.onNext(GetTaskStatusResponse.newBuilder().setTask(Task.newBuilder().setTaskId("task")
                        .setStatus(pending.getAndDecrement() > 0 ? TaskStatus.RUNNING : terminal).setAttempt(1)
                        .setAssignedWorkerId("worker-2").setResult("55")).build()); observer.onCompleted();
            }
        }).build().start();
        environment = Map.of("SCHEDULER_ADDRESSES", "node@localhost:" + server.getPort());
    }
    @AfterEach void stop() throws Exception { server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS); }
    private int run(String... args) {
        return TaskClient.run(args, environment, new PrintStream(output), new PrintStream(errors), ticks::get,
                ms -> ticks.addAndGet(TimeUnit.MILLISECONDS.toNanos(ms)));
    }
    private String out() { return output.toString(StandardCharsets.UTF_8); }
    private String err() { return errors.toString(StandardCharsets.UTF_8); }

    @Test void submitPreservesTheProvidedKeyAndExecutablePayload() {
        assertEquals(0, run("submit", "request-1", "FIBONACCI", "10"));
        assertEquals("request-1", submitted.get().getClientRequestId());
        assertEquals("FIBONACCI 10", submitted.get().getPayload());
        assertEquals("task_id=task status=PENDING leader_id=node\n", out());
    }
    @Test void statusHasStableMachineReadableFields() {
        assertEquals(0, run("status", "task"));
        assertEquals("task_id=task status=COMPLETED attempt=1 worker=worker-2 result=55\n", out());
    }
    @Test void waitPollsUntilCompletionWithOneClientAndFiniteBackoff() {
        pending.set(2);
        assertEquals(0, run("wait", "task", "3"));
        assertEquals(3, queries.get());
        assertEquals(TimeUnit.MILLISECONDS.toNanos(400), ticks.get());
        assertTrue(out().contains("status=COMPLETED"));
    }
    @Test void waitReportsTerminalFailure() {
        terminal = TaskStatus.FAILED;
        assertEquals(1, run("wait", "task"));
        assertTrue(out().contains("status=FAILED"));
    }
    @Test void waitTimeoutRetainsLastObservedState() {
        pending.set(Integer.MAX_VALUE);
        assertEquals(3, run("wait", "task", "1"));
        assertEquals(5, queries.get());
        assertTrue(out().contains("status=RUNNING"));
        assertEquals("error=WAIT_TIMEOUT\n", err());
    }
    @Test void waitCapsRoutingByTheOverallDeadlineEvenWhenNoRpcResponds() {
        silent = true;
        long before = System.nanoTime();
        assertEquals(3, TaskClient.run(new String[]{"wait", "task", "1"}, environment,
                new PrintStream(output), new PrintStream(errors)));
        assertTrue(System.nanoTime() - before < TimeUnit.SECONDS.toNanos(3));
        assertTrue(err().contains("WAIT_TIMEOUT"));
    }
    @Test void applicationErrorsHaveAnExplicitExitStatus() {
        assertEquals(4, run("status", "missing"));
        assertTrue(err().contains("error=NOT_FOUND"));
        assertTrue(out().isEmpty());
    }
    @Test void interruptionIsPreserved() {
        pending.set(100);
        try {
            assertEquals(130, TaskClient.run(new String[]{"wait", "task"}, environment,
                    new PrintStream(output), new PrintStream(errors), ticks::get,
                    ms -> { throw new InterruptedException(); }));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally { Thread.interrupted(); }
    }
    @Test void resultWhitespaceAndControlCharactersRemainOneParseableLine() {
        String value = "line one\nline two=+%";
        String formatted = TaskClient.format(Task.newBuilder().setResult(value).build());
        assertFalse(formatted.contains("\n"));
        assertEquals(value, java.net.URLDecoder.decode(formatted.substring(formatted.indexOf("result=") + 7), StandardCharsets.UTF_8));
    }
    @ParameterizedTest
    @ValueSource(strings = {"", "submit|id", "status|task|extra", "wait|task|0", "wait|task|-1", "wait|task|x",
            "wait|task|86401", "wait|task|1|extra", "unknown|task", "submit| |FIBONACCI 10"})
    void rejectsInvalidCommandsBeforeContactingSchedulers(String command) {
        String[] args = command.isEmpty() ? new String[0] : command.split("\\|", -1);
        assertEquals(2, run(args));
        assertNull(submitted.get()); assertEquals(0, queries.get());
        assertTrue(err().contains("Usage:"));
    }
}
