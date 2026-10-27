package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.scheduler.ClientSchedulerServiceImpl;
import vn.edu.hcmut.distsys.scheduler.TaskDispatcher;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.WorkerSchedulerServiceImpl;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.worker.*;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class WorkerLivenessProcessIT {
    @TempDir Path temporary;

    @Test
    void killedWorkerExpiresWhileOtherWorkerAndSchedulerRemainAvailable() throws Exception {
        var config = new WorkerLivenessConfig(1200, 2500, 50);
        var registry = new WorkerRegistry(config, Clock.systemUTC(), System::nanoTime);
        var tasks = new InMemoryTaskRepository();
        var coordination = new CoordinationState("test-node");
        assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
        var server = ServerBuilder.forPort(0).addService(new WorkerSchedulerServiceImpl(registry, tasks))
                .addService(new ClientSchedulerServiceImpl(tasks, coordination)).build().start();
        var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        var processes = new ArrayList<Process>();
        try (var monitor = new WorkerLivenessMonitor(registry, config);
             var dispatcher = new TaskDispatcher(tasks, registry, 25, 2000)) {
            dispatcher.start();
            processes.add(start("worker-a", server.getPort()));
            processes.add(start("worker-b", server.getPort()));
            await(() -> registry.listHealthyWorkers().size() == 2);
            Process stopped = processes.getFirst();
            stopped.destroyForcibly();
            assertTrue(stopped.waitFor(5, TimeUnit.SECONDS));
            await(() -> registry.findById("worker-a").orElseThrow().status() == WorkerStatus.UNAVAILABLE);
            assertEquals(List.of("worker-b"), registry.listHealthyWorkers().stream().map(WorkerRecord::workerId).toList());
            assertTrue(processes.get(1).isAlive());
            var response = ClientSchedulerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS)
                    .submitTask(SubmitTaskRequest.newBuilder().setClientRequestId("still-alive").setPayload("FIBONACCI 10").build());
            await(() -> tasks.findByTaskId(response.getTaskId()).orElseThrow().state() == TaskState.COMPLETED);
            var completed = tasks.findByTaskId(response.getTaskId()).orElseThrow();
            assertEquals("worker-b", completed.assignedWorkerId());
            assertEquals("55", completed.result());
            assertEquals(1, completed.attempt());
            processes.add(start("worker-a", server.getPort()));
            await(() -> registry.listHealthyWorkers().size() == 2);
            assertEquals(2, registry.listWorkers().size());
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
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for worker liveness state");
            Thread.sleep(20);
        }
    }
}
