package vn.edu.hcmut.distsys.worker;

import io.grpc.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.*;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** Packaged three-scheduler election/replication and one surviving real worker process. */
@Timeout(90)
class WorkerLeaderFailoverIT {
    @TempDir Path temporary;
    private final Map<String, Process> schedulers = new LinkedHashMap<>();
    private final Map<String, WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub> reports = new LinkedHashMap<>();
    private final Map<String, ClientSchedulerServiceGrpc.ClientSchedulerServiceBlockingStub> clients = new LinkedHashMap<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final List<Process> processes = new ArrayList<>();

    @Test void survivingWorkerReregistersAndCompletesAttemptOneOnTheReplacementLeader() throws Exception {
        try {
            var ports = new LinkedHashMap<String, Integer>();
            var reservations = new ArrayList<ServerSocket>();
            for (String id : List.of("node-1", "node-2", "node-3")) {
                var socket = new ServerSocket(0); reservations.add(socket); ports.put(id, socket.getLocalPort());
            }
            for (var socket : reservations) socket.close();
            for (var entry : ports.entrySet()) {
                String id = entry.getKey();
                String peers = String.join(",", ports.entrySet().stream().filter(e -> !e.getKey().equals(id))
                        .map(e -> e.getKey() + "@localhost:" + e.getValue()).toList());
                schedulers.put(id, start(id, Path.of("..", "scheduler-node", "target", "scheduler-node-1.0-SNAPSHOT.jar"),
                        Map.of("NODE_ID", id, "PORT", entry.getValue().toString(), "PEER_LIST", peers,
                                "HEARTBEAT_INTERVAL_MS", "100", "ELECTION_TIMEOUT_MIN_MS", "800",
                                "ELECTION_TIMEOUT_MAX_MS", "1400", "WORKER_FAILURE_TIMEOUT_MS", "5000",
                                "WORKER_SUSPECT_TIMEOUT_MS", "2000", "DISPATCH_INTERVAL_MS", "50")));
                var channel = ManagedChannelBuilder.forAddress("localhost", entry.getValue()).usePlaintext().build();
                channels.add(channel);
                clients.put(id, ClientSchedulerServiceGrpc.newBlockingStub(channel));
                reports.put(id, WorkerSchedulerServiceGrpc.newBlockingStub(channel));
            }
            await(() -> readyLeader() != null, "initial ready leader");
            String addresses = String.join(",", ports.entrySet().stream()
                    .map(e -> e.getKey() + "@localhost:" + e.getValue()).toList());
            int workerPort;
            try (var socket = new ServerSocket(0)) { workerPort = socket.getLocalPort(); }
            Process worker = start("worker", Path.of("target", "worker-1.0-SNAPSHOT.jar"), Map.of(
                    "WORKER_ID", "survivor", "WORKER_HOST", "localhost", "WORKER_PORT", Integer.toString(workerPort),
                    "SCHEDULER_ADDRESSES", addresses, "WORKER_HEARTBEAT_INTERVAL_MS", "100",
                    "WORKER_HEARTBEAT_TIMEOUT_MS", "250", "WORKER_REGISTRATION_TIMEOUT_MS", "500",
                    "WORKER_REGISTRATION_RETRY_MS", "100", "WORKER_REPORT_TIMEOUT_MS", "1000",
                    "WORKER_REPORT_RETRY_MS", "100"));
            Path workerLog = temporary.resolve("worker.log");
            await(() -> read(workerLog).contains("WORKER_REGISTERED"), "initial worker registration");
            String oldLeader = Objects.requireNonNull(readyLeader());
            var submitted = clients.get(oldLeader).withDeadlineAfter(5, TimeUnit.SECONDS).submitTask(
                    SubmitTaskRequest.newBuilder().setClientRequestId("surviving-worker-failover")
                            .setPayload("SLEEP 9000").build());
            assertEquals(oldLeader, submitted.getLeaderId());
            String id = submitted.getTaskId();
            await(() -> {
                Task task = query(id); return task != null && task.getStatus() == TaskStatus.RUNNING;
            }, "committed running attempt 1");
            assertEquals(1, query(id).getAttempt());
            long workerPid = worker.pid();
            schedulers.get(oldLeader).destroyForcibly();
            assertTrue(schedulers.get(oldLeader).waitFor(5, TimeUnit.SECONDS));
            await(() -> {
                String replacement = readyLeader(); return replacement != null && !replacement.equals(oldLeader);
            }, "replacement ready leader");
            String replacement = Objects.requireNonNull(readyLeader());
            await(() -> read(workerLog).contains("WORKER_REGISTERED leaderId=" + replacement),
                    "surviving worker reattachment during takeover grace");
            Task stillRunning = query(id);
            assertNotNull(stillRunning);
            assertEquals(1, stillRunning.getAttempt());
            assertEquals(TaskStatus.RUNNING, stillRunning.getStatus());
            await(() -> {
                Task task = query(id); return task != null && task.getStatus() == TaskStatus.COMPLETED;
            }, "attempt 1 completion after takeover grace");
            Task completed = query(id);
            assertEquals(1, completed.getAttempt());
            assertEquals("survivor", completed.getAssignedWorkerId());
            assertEquals("Slept 9000 ms", completed.getResult());
            assertTrue(worker.isAlive()); assertEquals(workerPid, worker.pid());
            assertEquals(1, read(workerLog).lines().filter(line -> line.contains("RUNNING taskId=" + id)).count());
            assertFalse(read(workerLog).contains("taskId=" + id + " attempt=2"));
            assertFalse(reports.get(replacement).withDeadlineAfter(5, TimeUnit.SECONDS).reportTaskResult(
                    TaskResultRequest.newBuilder().setTaskId(id).setWorkerId("survivor").setAttempt(1)
                            .setSuccess(true).setResult("duplicate").build()).getAccepted());
            assertEquals(completed, query(id));
            String next = clients.get(replacement).withDeadlineAfter(5, TimeUnit.SECONDS).submitTask(
                    SubmitTaskRequest.newBuilder().setClientRequestId("after-worker-reattachment")
                            .setPayload("FIBONACCI 10").build()).getTaskId();
            await(() -> { Task task = query(next); return task != null && task.getStatus() == TaskStatus.COMPLETED; },
                    "new work on the same surviving worker");
            assertEquals("55", query(next).getResult());
        } catch (Throwable error) {
            try (var logs = Files.list(temporary)) {
                for (var log : logs.toList()) System.err.println(log.getFileName() + "\n" + read(log));
            }
            throw error;
        } finally {
            for (var process : processes) {
                process.destroy();
                if (!process.waitFor(5, TimeUnit.SECONDS)) process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
            for (var channel : channels) assertTrue(channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private String readyLeader() {
        for (var entry : clients.entrySet()) {
            if (!schedulers.get(entry.getKey()).isAlive()) continue;
            try {
                entry.getValue().withDeadlineAfter(300, TimeUnit.MILLISECONDS).getTaskStatus(
                        GetTaskStatusRequest.newBuilder().setTaskId("nam06-readiness-probe").build());
            } catch (StatusRuntimeException error) {
                if (error.getStatus().getCode() == Status.Code.NOT_FOUND) return entry.getKey();
            }
        }
        return null;
    }
    private Task query(String id) {
        String leader = readyLeader();
        if (leader == null) return null;
        try { return clients.get(leader).withDeadlineAfter(1, TimeUnit.SECONDS)
                .getTaskStatus(GetTaskStatusRequest.newBuilder().setTaskId(id).build()).getTask(); }
        catch (StatusRuntimeException error) { return null; }
    }
    private Process start(String name, Path jar, Map<String, String> environment) throws Exception {
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:ActiveProcessorCount=2", "-jar", jar.toAbsolutePath().toString())
                .redirectErrorStream(true).redirectOutput(temporary.resolve(name + ".log").toFile());
        builder.environment().remove("SCHEDULER_HOST"); builder.environment().remove("SCHEDULER_PORT");
        builder.environment().putAll(environment);
        var process = builder.start(); processes.add(process); return process;
    }
    private void await(BooleanSupplier condition, String description) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for " + description);
            Thread.sleep(20);
        }
    }
    private String read(Path path) {
        try { return Files.readString(path); } catch (java.io.IOException error) { throw new java.io.UncheckedIOException(error); }
    }
}
