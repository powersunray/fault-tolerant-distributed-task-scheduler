package vn.edu.hcmut.distsys.scheduler.worker;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

public final class WorkerRegistry {
    private final Map<String, WorkerRecord> workers = new HashMap<>();
    private final Map<String, Long> lastSeenTicks = new HashMap<>();
    private final WorkerLivenessConfig config;
    private final Clock clock;
    private final LongSupplier ticker;

    public WorkerRegistry() {
        this(WorkerLivenessConfig.from(Map.of()), Clock.systemUTC(), System::nanoTime);
    }

    public WorkerRegistry(WorkerLivenessConfig config, Clock clock, LongSupplier ticker) {
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.ticker = Objects.requireNonNull(ticker, "ticker");
    }

    public synchronized WorkerRecord register(String workerId, String host, int port) {
        var worker = new WorkerRecord(workerId, host, port, WorkerStatus.HEALTHY, clock.instant());
        workers.put(workerId, worker);
        lastSeenTicks.put(workerId, ticker.getAsLong());
        return worker;
    }

    public synchronized boolean heartbeat(String workerId) {
        var worker = workers.get(workerId);
        if (worker == null) return false;
        workers.put(workerId, new WorkerRecord(workerId, worker.host(), worker.port(), WorkerStatus.HEALTHY, clock.instant()));
        lastSeenTicks.put(workerId, ticker.getAsLong());
        return true;
    }

    public synchronized void refreshLiveness() {
        long now = ticker.getAsLong();
        workers.replaceAll((id, worker) -> {
            long elapsed = now - lastSeenTicks.get(id);
            WorkerStatus status = elapsed >= TimeUnit.MILLISECONDS.toNanos(config.failureTimeoutMs())
                    ? WorkerStatus.UNAVAILABLE : elapsed >= TimeUnit.MILLISECONDS.toNanos(config.suspectTimeoutMs())
                    ? WorkerStatus.SUSPECTED : WorkerStatus.HEALTHY;
            if (status == worker.status()) return worker;
            System.out.println("[Scheduler] Worker liveness workerId=" + id + " status=" + status);
            return new WorkerRecord(id, worker.host(), worker.port(), status, worker.lastSeenAt());
        });
    }

    public synchronized Optional<WorkerRecord> findById(String workerId) {
        refreshLiveness();
        return Optional.ofNullable(workers.get(workerId));
    }

    public synchronized List<WorkerRecord> listWorkers() {
        refreshLiveness();
        return workers.values().stream().sorted(Comparator.comparing(WorkerRecord::workerId)).toList();
    }

    public synchronized List<WorkerRecord> listHealthyWorkers() {
        return listWorkers().stream().filter(worker -> worker.status() == WorkerStatus.HEALTHY).toList();
    }
}
