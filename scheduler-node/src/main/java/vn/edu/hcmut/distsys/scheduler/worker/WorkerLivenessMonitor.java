package vn.edu.hcmut.distsys.scheduler.worker;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class WorkerLivenessMonitor implements AutoCloseable {
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

    public WorkerLivenessMonitor(WorkerRegistry registry, WorkerLivenessConfig config) {
        executor.scheduleWithFixedDelay(registry::refreshLiveness, config.checkIntervalMs(),
                config.checkIntervalMs(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
