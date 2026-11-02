package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.scheduler.*;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.task.*;
import vn.edu.hcmut.distsys.scheduler.worker.*;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

/** Real worker JVMs; fixed in-process leader isolates worker failure from leader failover. */
@Timeout(60)
class WorkerRecoveryProcessIT {
    @TempDir Path temporary;

    @Test void killedRunningTaskCompletesElsewhereAndRestartedWorkerExecutesAgain() throws Exception {
        var registry = new WorkerRegistry(new WorkerLivenessConfig(800, 1600, 50),
                Clock.systemUTC(), System::nanoTime);
        var tasks = new InMemoryTaskRepository();
        var state = new CoordinationState("recovery-leader");
        assertTrue(state.becomeLeader(state.becomeCandidate().orElseThrow()));
        var server = ServerBuilder.forPort(0).addService(new WorkerSchedulerServiceImpl(registry, tasks))
                .addService(new ClientSchedulerServiceImpl(tasks, state)).build().start();
        var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        var processes = new ArrayList<Process>();
        try (var dispatcher = new TaskDispatcher(tasks, registry, 25, 2000,
                new TaskRetryPolicy(3), LeaderAuthority.forNode(state))) {
            var client = ClientSchedulerServiceGrpc.newBlockingStub(channel);
            // Start only A so the first task cannot accidentally go to B.
            processes.add(start("worker-a", server.getPort()));
            await(() -> registry.listHealthyWorkers().size() == 1);
            dispatcher.start();
            String id = client.withDeadlineAfter(3, TimeUnit.SECONDS).submitTask(SubmitTaskRequest.newBuilder()
                    .setClientRequestId("crash-recovery").setPayload("SLEEP 4000").build()).getTaskId();
            await(() -> tasks.findByTaskId(id).orElseThrow().state() == TaskState.RUNNING);
            long killedAt = System.nanoTime();
            processes.getFirst().destroyForcibly();
            assertTrue(processes.getFirst().waitFor(5, TimeUnit.SECONDS));
            await(() -> registry.findById("worker-a").orElseThrow().status() == WorkerStatus.UNAVAILABLE);
            long detectedAt = System.nanoTime();
            await(() -> tasks.findByTaskId(id).orElseThrow().state() == TaskState.PENDING);
            long requeuedAt = System.nanoTime();
            assertEquals(1, tasks.findByTaskId(id).orElseThrow().attempt());
            processes.add(start("worker-b", server.getPort()));
            await(() -> tasks.findByTaskId(id).orElseThrow().state() == TaskState.RUNNING);
            long reassignedAt = System.nanoTime();
            var active = tasks.findByTaskId(id).orElseThrow();
            assertEquals("worker-b", active.assignedWorkerId());
            assertEquals(2, active.attempt());
            var workers = WorkerSchedulerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS);
            assertFalse(workers.reportTaskResult(TaskResultRequest.newBuilder().setTaskId(id)
                    .setWorkerId("worker-a").setAttempt(1).setSuccess(true).setResult("stale").build()).getAccepted());
            await(() -> tasks.findByTaskId(id).orElseThrow().state() == TaskState.COMPLETED);
            long completedAt = System.nanoTime();
            var result = client.withDeadlineAfter(3, TimeUnit.SECONDS).getTaskStatus(
                    GetTaskStatusRequest.newBuilder().setTaskId(id).build()).getTask();
            assertEquals(TaskStatus.COMPLETED, result.getStatus());
            assertEquals(2, result.getAttempt());
            assertEquals("worker-b", result.getAssignedWorkerId());

            // Restart the same ID; remove B only after the original task has finished.
            processes.add(start("worker-a", server.getPort()));
            await(() -> registry.listHealthyWorkers().size() == 2);
            assertEquals(2, registry.listWorkers().size());
            processes.get(1).destroyForcibly();
            assertTrue(processes.get(1).waitFor(5, TimeUnit.SECONDS));
            await(() -> registry.findById("worker-b").orElseThrow().status() == WorkerStatus.UNAVAILABLE);
            String restarted = client.withDeadlineAfter(3, TimeUnit.SECONDS).submitTask(SubmitTaskRequest.newBuilder()
                    .setClientRequestId("after-restart").setPayload("FIBONACCI 10").build()).getTaskId();
            await(() -> tasks.findByTaskId(restarted).orElseThrow().state() == TaskState.COMPLETED);
            assertEquals("worker-a", tasks.findByTaskId(restarted).orElseThrow().assignedWorkerId());
            assertEquals("55", tasks.findByTaskId(restarted).orElseThrow().result());
            String metrics = "kill_to_detection_ms,kill_to_requeue_ms,kill_to_running_attempt2_ms,kill_to_completion_ms\n"
                    + ms(detectedAt - killedAt) + "," + ms(requeuedAt - killedAt) + ","
                    + ms(reassignedAt - killedAt) + "," + ms(completedAt - killedAt) + "\n";
            Path report = Path.of("target", "worker-recovery-metrics.csv");
            Files.writeString(report, metrics);
            System.out.println("BIEU-05 metrics (poll-observed, includes replacement worker startup):\n" + metrics);
        } catch (Throwable error) {
            try (var files = Files.list(temporary)) {
                for (var file : files.toList()) System.err.println(Files.readString(file));
            }
            throw error;
        } finally {
            for (var process : processes) {
                process.destroy();
                if (!process.waitFor(3, TimeUnit.SECONDS)) process.destroyForcibly().waitFor(3, TimeUnit.SECONDS);
            }
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static long ms(long nanos) { return TimeUnit.NANOSECONDS.toMillis(nanos); }
    private Process start(String id, int schedulerPort) throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", Path.of("target", "worker-1.0-SNAPSHOT.jar").toAbsolutePath().toString())
                .redirectErrorStream(true).redirectOutput(temporary.resolve(id + "-" + port + ".log").toFile());
        builder.environment().putAll(Map.of("WORKER_ID", id, "WORKER_HOST", "localhost", "WORKER_PORT", Integer.toString(port),
                "SCHEDULER_HOST", "localhost", "SCHEDULER_PORT", Integer.toString(schedulerPort),
                "WORKER_HEARTBEAT_INTERVAL_MS", "100", "WORKER_HEARTBEAT_TIMEOUT_MS", "300"));
        return builder.start();
    }
    private void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for worker recovery");
            Thread.sleep(20);
        }
    }
}
