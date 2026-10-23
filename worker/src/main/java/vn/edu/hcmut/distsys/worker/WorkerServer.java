package vn.edu.hcmut.distsys.worker;

import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.TimeUnit;

public class WorkerServer {
    public static void main(String[] args) throws Exception {
        WorkerConfig config = WorkerConfig.from(args, System.getenv());
        ExecutionConfig executionConfig = ExecutionConfig.from(System.getenv());
        var channel = ManagedChannelBuilder.forAddress(config.schedulerHost(), config.schedulerPort())
                .usePlaintext().build();
        try (var engine = new TaskExecutionEngine(config.workerId(),
                new GrpcTaskReporter(channel, config.workerId(), executionConfig), executionConfig)) {
            Server server = ServerBuilder.forPort(config.port())
                    .addService(new SchedulerWorkerServiceImpl(engine)).build().start();
            Thread mainThread = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                mainThread.interrupt();
                engine.close();
                channel.shutdownNow();
                server.shutdownNow();
            }));
            try {
                System.out.println("[Worker " + config.workerId() + "] gRPC server started on port " + config.port());
                new WorkerRegistrationClient(channel, config).register();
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
