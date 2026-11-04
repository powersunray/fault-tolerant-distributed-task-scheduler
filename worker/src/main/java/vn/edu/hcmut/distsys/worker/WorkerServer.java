package vn.edu.hcmut.distsys.worker;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.TimeUnit;

public class WorkerServer {
    public static void main(String[] args) throws Exception {
        WorkerConfig config = WorkerConfig.from(args, System.getenv());
        ExecutionConfig executionConfig = ExecutionConfig.from(System.getenv());
        HeartbeatConfig heartbeatConfig = HeartbeatConfig.from(System.getenv());
        try (var scheduler = new LeaderAwareWorkerSchedulerClient(config, heartbeatConfig, executionConfig);
             var engine = new TaskExecutionEngine(config.workerId(),
                     new GrpcTaskReporter(scheduler, config.workerId()), executionConfig);
             var heartbeat = new WorkerHeartbeatClient(scheduler, config, heartbeatConfig)) {
            Server server = ServerBuilder.forPort(config.port())
                    .addService(new SchedulerWorkerServiceImpl(engine)).build().start();
            Thread mainThread = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                mainThread.interrupt();
                engine.close();
                heartbeat.close();
                scheduler.close();
                server.shutdownNow();
            }));
            try {
                System.out.println("[Worker " + config.workerId() + "] gRPC server started on port " + config.port());
                new WorkerRegistrationClient(scheduler).register();
                heartbeat.start();
                server.awaitTermination();
            } finally {
                server.shutdownNow();
                server.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }
}
