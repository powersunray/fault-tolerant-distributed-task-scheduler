package vn.edu.hcmut.distsys.worker;

import io.grpc.*;
import vn.edu.hcmut.distsys.client.ClientConfig;
import vn.edu.hcmut.distsys.client.LeaderAwareTaskClient;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.rpc.SchedulerEndpoint;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;

/** Small packaged-process fixture shared by Phase 1 failover and Phase 2 system scenarios. */
final class ProcessCluster implements AutoCloseable {
    record LocalTask(long commitIndex, Task task, String clientRequestId) { }
    private static final Path SCHEDULER_JAR = Path.of("..", "scheduler-node", "target", "scheduler-node-1.0-SNAPSHOT.jar");
    private static final Path WORKER_JAR = Path.of("target", "worker-1.0-SNAPSHOT.jar");
    private static final Path CLIENT_JAR = Path.of("..", "client", "target", "client-1.0-SNAPSHOT.jar");
    private final Path temporary;
    private final Map<String, Integer> ports = new LinkedHashMap<>();
    private final Map<String, Process> schedulers = new LinkedHashMap<>(), workers = new LinkedHashMap<>();
    private final Map<String, Path> logs = new HashMap<>();
    private final Map<String, Integer> generations = new HashMap<>();
    private final List<Path> allLogs = new ArrayList<>();
    private final List<Process> processes = new ArrayList<>();
    private final Map<String, ManagedChannel> channels = new LinkedHashMap<>();
    final LeaderAwareTaskClient client;
    final String addresses;
    private final int workerCount;

    ProcessCluster(Path temporary, int workerCount) throws IOException {
        this.temporary = temporary;
        this.workerCount = workerCount;
        var reserved = new ArrayList<ServerSocket>();
        try {
            for (String id : List.of("node-1", "node-2", "node-3")) {
                var socket = new ServerSocket(0); reserved.add(socket); ports.put(id, socket.getLocalPort());
            }
        } finally { for (var socket : reserved) socket.close(); }
        addresses = String.join(",", ports.entrySet().stream().map(e -> e.getKey() + "@localhost:" + e.getValue()).toList());
        for (var e : ports.entrySet()) channels.put(e.getKey(), ManagedChannelBuilder.forAddress("localhost", e.getValue()).usePlaintext().build());
        client = new LeaderAwareTaskClient(new ClientConfig(ports.entrySet().stream()
                .map(e -> new SchedulerEndpoint(e.getKey(), "localhost", e.getValue())).toList(), 700, 5000, 50));
    }

    void start(boolean workersFirst) throws Exception {
        if (workersFirst) {
            startWorkers();
            await(() -> workers.keySet().stream().allMatch(id -> read(logs.get(id)).contains("Registration retry:")),
                    "workers retrying before any scheduler starts");
        }
        for (String id : List.of("node-3", "node-1", "node-2")) startScheduler(id);
        awaitReadyLeader();
        if (!workersFirst) startWorkers();
        awaitWorkersRegistered(awaitReadyLeader());
    }

    private void startWorkers() throws Exception {
        for (int i = 1; i <= workerCount; i++) restartWorker("worker-" + i);
    }

    void startScheduler(String id) throws Exception {
        String peers = String.join(",", ports.entrySet().stream().filter(e -> !e.getKey().equals(id))
                .map(e -> e.getKey() + "@localhost:" + e.getValue()).toList());
        schedulers.put(id, startProcess(id, SCHEDULER_JAR, Map.of("NODE_ID", id, "PORT", ports.get(id).toString(),
                "PEER_LIST", peers, "HEARTBEAT_INTERVAL_MS", "100", "ELECTION_TIMEOUT_MIN_MS", "800",
                "ELECTION_TIMEOUT_MAX_MS", "1400", "WORKER_FAILURE_TIMEOUT_MS", "4000",
                "WORKER_SUSPECT_TIMEOUT_MS", "1000", "DISPATCH_INTERVAL_MS", "50", "SCHEDULER_DIAGNOSTICS", "true")));
    }

    void restartWorker(String id) throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        workers.put(id, startProcess(id, WORKER_JAR, Map.of("WORKER_ID", id, "WORKER_HOST", "localhost",
                "WORKER_PORT", Integer.toString(port), "SCHEDULER_ADDRESSES", addresses,
                "WORKER_HEARTBEAT_INTERVAL_MS", "100", "WORKER_HEARTBEAT_TIMEOUT_MS", "250",
                "WORKER_REGISTRATION_TIMEOUT_MS", "500", "WORKER_REGISTRATION_RETRY_MS", "100",
                "WORKER_REPORT_TIMEOUT_MS", "1000", "WORKER_REPORT_RETRY_MS", "100")));
    }

    Set<String> schedulerIds() { return Set.copyOf(ports.keySet()); }
    long workerPid(String id) { return workers.get(id).pid(); }
    boolean workerAlive(String id) { return workers.get(id).isAlive(); }
    String log(String id) { return read(logs.get(id)); }
    /** Every line logged by every scheduler process, including restarted generations. */
    List<String> schedulerLogLines() {
        return allLogs.stream().filter(path -> path.getFileName().toString().startsWith("node-"))
                .flatMap(path -> read(path).lines()).toList();
    }
    void stopWorker(String id) throws Exception { kill(workers.get(id)); }
    void stopScheduler(String id) throws Exception { kill(schedulers.get(id)); }

    /** Signal both failures before waiting for either exit; do not spend an election window waiting on the leader. */
    void stopLeaderAndWorker(String leader, String worker) throws Exception {
        var schedulerProcess = schedulers.get(leader);
        var workerProcess = workers.get(worker);
        schedulerProcess.destroyForcibly();
        workerProcess.destroyForcibly();
        assertTrue(schedulerProcess.waitFor(5, TimeUnit.SECONDS));
        assertTrue(workerProcess.waitFor(5, TimeUnit.SECONDS));
    }

    String readyLeader() {
        var ready = new ArrayList<String>();
        for (String id : ports.keySet()) {
            if (!schedulers.containsKey(id) || !schedulers.get(id).isAlive()) continue;
            try {
                ClientSchedulerServiceGrpc.newBlockingStub(channels.get(id)).withDeadlineAfter(250, TimeUnit.MILLISECONDS)
                        .getTaskStatus(GetTaskStatusRequest.newBuilder().setTaskId("nam06-readiness-probe").build());
            } catch (StatusRuntimeException error) {
                if (error.getStatus().getCode() == Status.Code.NOT_FOUND) ready.add(id);
            }
        }
        // Recheck a transition observed across sequential RPCs before reporting simultaneous readiness.
        if (ready.size() > 1) {
            ready.removeIf(id -> {
                try {
                    ClientSchedulerServiceGrpc.newBlockingStub(channels.get(id)).withDeadlineAfter(250, TimeUnit.MILLISECONDS)
                            .getTaskStatus(GetTaskStatusRequest.newBuilder().setTaskId("nam06-readiness-probe").build());
                    return true;
                } catch (StatusRuntimeException e) { return e.getStatus().getCode() != Status.Code.NOT_FOUND; }
            });
        }
        assertTrue(ready.size() <= 1, "More than one ready leader observed: " + ready);
        return ready.isEmpty() ? null : ready.getFirst();
    }

    String awaitReadyLeader() throws Exception {
        await(() -> readyLeader() != null, "exactly one ready leader");
        return Objects.requireNonNull(readyLeader());
    }
    String awaitReplacement(String old) throws Exception {
        await(() -> { String leader = readyLeader(); return leader != null && !leader.equals(old); }, "replacement ready leader");
        return Objects.requireNonNull(readyLeader());
    }
    void awaitWorkersRegistered(String leader) throws Exception {
        await(() -> workers.entrySet().stream().filter(e -> e.getValue().isAlive())
                .allMatch(e -> log(e.getKey()).contains("WORKER_REGISTERED leaderId=" + leader)),
                "all live workers registered with " + leader);
    }
    void awaitReregistration(String worker, String leader, int afterOffset) throws Exception {
        await(() -> log(worker).substring(Math.min(afterOffset, log(worker).length()))
                        .contains("WORKER_REGISTERED leaderId=" + leader), "worker " + worker + " reattachment to " + leader);
    }

    SubmitTaskResponse submit(String key, String payload) throws InterruptedException {
        return client.submitTask(SubmitTaskRequest.newBuilder().setClientRequestId(key).setPayload(payload).build());
    }
    Task query(String id) throws InterruptedException {
        return client.getTaskStatus(GetTaskStatusRequest.newBuilder().setTaskId(id).build(), 700).getTask();
    }
    Task awaitTask(String id, Predicate<Task> expected, String description) throws Exception {
        var result = new java.util.concurrent.atomic.AtomicReference<Task>();
        await(() -> {
            try { Task task = query(id); result.set(task); return expected.test(task); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new AssertionError(e); }
            catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.UNAVAILABLE || e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED) return false;
                throw e;
            }
        }, description + " task=" + id);
        return result.get();
    }
    Task awaitCompleted(String id, int attempt, String result) throws Exception {
        Task task = awaitTask(id, t -> t.getStatus() == TaskStatus.COMPLETED, "committed completion");
        assertEquals(attempt, task.getAttempt()); assertEquals(result, task.getResult());
        assertFalse(task.getAssignedWorkerId().isBlank()); return task;
    }
    boolean replay(Task task, String result) throws Exception {
        return WorkerSchedulerServiceGrpc.newBlockingStub(channels.get(awaitReadyLeader())).withDeadlineAfter(5, TimeUnit.SECONDS)
                .reportTaskResult(TaskResultRequest.newBuilder().setTaskId(task.getTaskId()).setWorkerId(task.getAssignedWorkerId())
                        .setAttempt(task.getAttempt()).setSuccess(true).setResult(result).build()).getAccepted();
    }

    Map<String, LocalTask> localTasks(String node) {
        var result = new HashMap<String, LocalTask>();
        for (String line : log(node).lines().toList()) {
            if (!line.startsWith("LOCAL_TASK ")) continue;
            var f = fields(line);
            if (!f.containsKey("task") || !f.containsKey("client_request")) continue;
            try {
                var task = Task.parseFrom(Base64.getUrlDecoder().decode(f.get("task")));
                var observation = new LocalTask(Long.parseLong(f.get("commitIndex")), task,
                        new String(Base64.getUrlDecoder().decode(f.get("client_request")), StandardCharsets.UTF_8));
                result.merge(task.getTaskId(), observation, (a, b) -> a.commitIndex() > b.commitIndex() ? a : b);
            } catch (IOException | IllegalArgumentException ignored) { /* a concurrently written partial line */ }
        }
        return result;
    }
    long commitIndex(String node) {
        return log(node).lines().filter(line -> line.startsWith("LOCAL_STATE ")).map(ProcessCluster::fields)
                .filter(f -> f.containsKey("commitIndex")).mapToLong(f -> Long.parseLong(f.get("commitIndex"))).max().orElse(0);
    }
    void awaitConverged(String node, Task expected, long barrier) throws Exception {
        await(() -> {
            var local = localTasks(node).get(expected.getTaskId());
            return local != null && local.commitIndex() >= barrier && local.task().equals(expected);
        }, "local catch-up on " + node + " through committed index " + barrier);
    }
    void awaitCommittedEvent(String taskId, TaskEvent.EventCase type, int attempt) throws Exception {
        await(() -> committedEvents().stream().anyMatch(entry -> {
            var event = entry.getEvent();
            if (event.getEventCase() != type) return false;
            return switch (type) {
                case ASSIGNED -> event.getAssigned().getTaskId().equals(taskId) && event.getAssigned().getAttempt() == attempt;
                case RUNNING -> event.getRunning().getTaskId().equals(taskId) && event.getRunning().getAttempt() == attempt;
                case FINISHED -> event.getFinished().getTaskId().equals(taskId) && event.getFinished().getAttempt() == attempt;
                case REQUEUED -> event.getRequeued().getTaskId().equals(taskId) && event.getRequeued().getAttempt() == attempt;
                default -> false;
            };
        }), "committed " + type + " for " + taskId + " attempt=" + attempt);
    }
    List<LogEntry> committedEvents() {
        var entries = new ArrayList<LogEntry>();
        for (Path path : allLogs) {
            for (String line : read(path).lines().toList()) {
                if (!line.startsWith("COMMITTED_EVENT ")) continue;
                String value = fields(line).get("entry");
                if (value == null) continue;
                try { entries.add(LogEntry.parseFrom(Base64.getUrlDecoder().decode(value))); }
                catch (IOException | IllegalArgumentException ignored) { }
            }
        }
        return entries;
    }

    record CliResult(int exit, String output) { }
    CliResult cli(String... args) throws Exception {
        var arguments = new ArrayList<>(List.of(java(), "-XX:ActiveProcessorCount=2", "-jar", CLIENT_JAR.toAbsolutePath().toString()));
        arguments.addAll(List.of(args));
        Path output = temporary.resolve("cli-" + UUID.randomUUID() + ".log");
        var builder = new ProcessBuilder(arguments).redirectErrorStream(true).redirectOutput(output.toFile());
        builder.environment().put("SCHEDULER_ADDRESSES", addresses);
        Process process = builder.start(); processes.add(process); allLogs.add(output);
        assertTrue(process.waitFor(15, TimeUnit.SECONDS), "CLI timed out: " + List.of(args));
        return new CliResult(process.exitValue(), read(output));
    }

    void await(BooleanSupplier condition, String description) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, () -> "Timed out: " + description + "\n" + stateSummary());
            Thread.sleep(25);
        }
    }
    String stateSummary() {
        var out = new StringBuilder();
        for (var e : logs.entrySet()) {
            out.append(e.getKey()).append("\n");
            read(e.getValue()).lines().skip(Math.max(0, read(e.getValue()).lines().count() - 15)).forEach(line -> out.append(line).append('\n'));
        }
        return out.toString();
    }
    void dumpLogs() { for (Path path : allLogs) System.err.println(path.getFileName() + "\n" + read(path)); }

    private Process startProcess(String name, Path jar, Map<String, String> environment) throws IOException {
        int generation = generations.merge(name, 1, Integer::sum);
        Path path = temporary.resolve(name + "-" + generation + ".log"); logs.put(name, path); allLogs.add(path);
        var builder = new ProcessBuilder(java(), "-XX:ActiveProcessorCount=2", "-jar", jar.toAbsolutePath().toString())
                .redirectErrorStream(true).redirectOutput(path.toFile());
        for (String key : List.of("SCHEDULER_HOST", "SCHEDULER_PORT", "SCHEDULER_ADDRESSES", "SCHEDULER_DIAGNOSTICS")) builder.environment().remove(key);
        builder.environment().putAll(environment);
        var process = builder.start(); processes.add(process); return process;
    }
    private static String java() { return Path.of(System.getProperty("java.home"), "bin", "java").toString(); }
    private static void kill(Process process) throws InterruptedException {
        process.destroyForcibly(); assertTrue(process.waitFor(5, TimeUnit.SECONDS), "Process did not stop");
    }
    private static String read(Path path) {
        try { return Files.exists(path) ? Files.readString(path) : ""; }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }
    static Map<String, String> fields(String line) {
        var result = new HashMap<String, String>();
        for (String token : line.split(" ")) {
            int separator = token.indexOf('=');
            if (separator > 0) result.put(token.substring(0, separator), token.substring(separator + 1));
        }
        return result;
    }
    @Override public void close() throws Exception {
        client.close();
        try {
            for (var process : processes) {
                process.destroy();
                if (!process.waitFor(5, TimeUnit.SECONDS)) process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        } finally {
            for (var channel : channels.values()) assertTrue(channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
