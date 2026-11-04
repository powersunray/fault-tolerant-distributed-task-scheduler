package vn.edu.hcmut.distsys.worker;

import io.grpc.Channel;

/** Initial registration lifecycle; routing and registration state belong to the shared client. */
public final class WorkerRegistrationClient {
    private final LeaderAwareWorkerSchedulerClient scheduler;

    public WorkerRegistrationClient(LeaderAwareWorkerSchedulerClient scheduler) {
        this.scheduler = scheduler;
    }

    /** Single-channel compatibility/test helper; production injects the shared scheduler client. */
    public WorkerRegistrationClient(Channel channel, WorkerConfig config) {
        this(LeaderAwareWorkerSchedulerClient.forChannel(channel, config,
                new HeartbeatConfig(500, 500), new ExecutionConfig(1, 16, 3000, 1000)));
    }

    public void register() throws InterruptedException {
        scheduler.registerWorker();
    }
}
