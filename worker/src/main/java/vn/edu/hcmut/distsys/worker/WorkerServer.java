package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.TimeUnit;

public class WorkerServer {
    public static void main(String[] args) throws Exception {
        WorkerConfig config = WorkerConfig.from(args, System.getenv());
        ExecutionConfig executionConfig = ExecutionConfig.from(System.getenv());
        HeartbeatConfig heartbeatConfig = HeartbeatConfig.from(System.getenv());
        var channel = ManagedChannelBuilder.forAddress(config.schedulerHost(), config.schedulerPort())
                .usePlaintext().build();
        try (var engine = new TaskExecutionEngine(config.workerId(),
                new GrpcTaskReporter(channel, config.workerId(), executionConfig), executionConfig);
             var heartbeat = new WorkerHeartbeatClient(channel, config, heartbeatConfig)) {
            Server server = ServerBuilder.forPort(config.port())
                    .addService(new SchedulerWorkerServiceImpl(engine)).build().start();
            Thread mainThread = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                mainThread.interrupt();
                engine.close();
                heartbeat.close();
                channel.shutdownNow();
                server.shutdownNow();
            }));
            try {
                System.out.println("[Worker " + config.workerId() + "] gRPC server started on port " + config.port());
                new WorkerRegistrationClient(channel, config).register();
                heartbeat.start();
                server.awaitTermination();
            } finally {
                server.shutdownNow();
                server.awaitTermination(5, TimeUnit.SECONDS);
            }
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
