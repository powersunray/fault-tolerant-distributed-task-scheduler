package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import vn.edu.hcmut.distsys.scheduler.config.ConfigException;
import vn.edu.hcmut.distsys.scheduler.config.SchedulerConfig;

public class SchedulerServer {

    public static void main(String[] args) throws Exception {

        SchedulerConfig config;
        try {
            config = SchedulerConfig.parse(System.getenv());
        } catch (ConfigException e) {
            // Invalid configuration is an operator error: report it plainly and exit,
            // without a stack trace. Any other exception is a bug and propagates.
            System.err.println("[Scheduler] Invalid configuration: " + e.getMessage());
            System.exit(1);
            return;
        }

        System.out.println("[Scheduler] Starting with " + config);

        Server server =
                ServerBuilder.forPort(config.port())
                        .addService(new ClientSchedulerServiceImpl(config.nodeId()))
                        .build()
                        .start();

        System.out.println(
                "[Scheduler] " + config.nodeId() + " gRPC server started on port " + config.port()
        );

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    System.out.println("[Scheduler] Shutting down");
                    server.shutdown();
                })
        );

        server.awaitTermination();
    }
}
