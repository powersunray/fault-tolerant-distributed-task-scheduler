package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.scheduler.ClientSchedulerServiceImpl;
import vn.edu.hcmut.distsys.scheduler.TaskDispatcher;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.WorkerSchedulerServiceImpl;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessConfig;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerStatus;
import java.time.Clock;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class WorkerProcessIT {
    @TempDir Path temporary;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void packagedWorkerRegistersExecutesAndReportsQueryableResults(boolean automaticDispatch) throws Exception {
        var registry = new WorkerRegistry(new WorkerLivenessConfig(1500, 2500, 100), Clock.systemUTC(), System::nanoTime);
        var tasks = new InMemoryTaskRepository();
        var coordination = new CoordinationState("test-node");
        assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
        Server scheduler = ServerBuilder.forPort(0)
                .addService(new WorkerSchedulerServiceImpl(registry, tasks))
                .addService(new ClientSchedulerServiceImpl(tasks, coordination)).build().start();
        int workerPort;
        try (var socket = new ServerSocket(0)) { workerPort = socket.getLocalPort(); }
        Path log = temporary.resolve("worker.log");
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", Path.of("target", "worker-1.0-SNAPSHOT.jar").toAbsolutePath().toString())
                .redirectErrorStream(true).redirectOutput(log.toFile());
        builder.environment().putAll(java.util.Map.of("WORKER_ID", "process-worker", "WORKER_HOST", "localhost",
                "WORKER_PORT", Integer.toString(workerPort), "SCHEDULER_HOST", "localhost",
                "SCHEDULER_PORT", Integer.toString(scheduler.getPort()), "WORKER_REGISTRATION_RETRY_MS", "50"));
        builder.environment().put("WORKER_HEARTBEAT_INTERVAL_MS", "100");
        builder.environment().put("WORKER_HEARTBEAT_TIMEOUT_MS", "300");
        Process worker = builder.start();
        ManagedChannel workerChannel = ManagedChannelBuilder.forAddress("localhost", workerPort).usePlaintext().build();
        ManagedChannel schedulerChannel = ManagedChannelBuilder.forAddress("localhost", scheduler.getPort()).usePlaintext().build();
        try (var dispatcher = new TaskDispatcher(tasks, registry, 25, 2000)) {
            if (automaticDispatch) dispatcher.start();
            await(() -> registry.findById("process-worker").isPresent(), worker, log);
            var assignments = SchedulerWorkerServiceGrpc.newBlockingStub(workerChannel);
            var client = ClientSchedulerServiceGrpc.newBlockingStub(schedulerChannel);
            String[][] cases = {{"FIBONACCI 10", "55"}, {"PRIME_COUNT 1 100", "25"},
                    {"SLEEP 4000", "Slept 4000 ms"}, {"FIBONACCI 93", "Argument must be between 0 and 92"}};
            for (int index = 0; index < cases.length; index++) {
                String id;
                if (automaticDispatch) {
                    id = client.withDeadlineAfter(3, TimeUnit.SECONDS).submitTask(SubmitTaskRequest.newBuilder()
                            .setClientRequestId("request-" + index).setPayload(cases[index][0]).build()).getTaskId();
                } else {
                    id = "task-" + index;
                    tasks.create(id, "request-" + index, cases[index][0]);
                    tasks.assign(id, "process-worker", 1);
                    var task = Task.newBuilder().setTaskId(id).setPayload(cases[index][0]).setAttempt(1)
                            .setAssignedWorkerId("process-worker").setStatus(TaskStatus.ASSIGNED).build();
                    assertTrue(assignments.withDeadlineAfter(3, TimeUnit.SECONDS)
                            .assignTask(TaskAssignmentRequest.newBuilder().setTask(task).build()).getAccepted());
                }
                if (cases[index][0].startsWith("SLEEP")) {
                    await(() -> tasks.findByTaskId(id).orElseThrow().state() == TaskState.RUNNING, worker, log);
                    assertEquals(TaskStatus.RUNNING, client.getTaskStatus(GetTaskStatusRequest.newBuilder()
                            .setTaskId(id).build()).getTask().getStatus());
                    Thread.sleep(3000);
                    assertEquals(WorkerStatus.HEALTHY, registry.findById("process-worker").orElseThrow().status());
                }
                await(() -> {
                    var state = tasks.findByTaskId(id).orElseThrow().state();
                    return state == TaskState.COMPLETED || state == TaskState.FAILED;
                }, worker, log);
                var result = client.getTaskStatus(GetTaskStatusRequest.newBuilder().setTaskId(id).build()).getTask();
                assertEquals(index == 3 ? TaskStatus.FAILED : TaskStatus.COMPLETED, result.getStatus());
                assertEquals(cases[index][1], result.getResult());
            }
        } finally {
            worker.destroy();
            if (!worker.waitFor(5, TimeUnit.SECONDS)) worker.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            workerChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            schedulerChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            scheduler.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private void await(BooleanSupplier condition, Process worker, Path log) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            assertTrue(worker.isAlive(), () -> read(log));
            assertTrue(System.nanoTime() < deadline, () -> read(log));
            Thread.sleep(10);
        }
    }

    private String read(Path log) {
        try { return Files.readString(log); }
        catch (Exception exception) { return exception.toString(); }
    }
}
