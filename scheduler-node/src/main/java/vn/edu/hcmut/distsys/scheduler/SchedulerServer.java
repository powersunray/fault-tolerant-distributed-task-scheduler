package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessConfig;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessMonitor;
import java.time.Clock;

import java.util.concurrent.TimeUnit;

public class SchedulerServer {

    private static final int PORT = 50051;

    public static void main(String[] args) throws Exception {
        InMemoryTaskRepository repository = new InMemoryTaskRepository();
        WorkerLivenessConfig livenessConfig = WorkerLivenessConfig.from(System.getenv());
        WorkerRegistry workerRegistry = new WorkerRegistry(livenessConfig, Clock.systemUTC(), System::nanoTime);
        TaskDispatcher dispatcher = new TaskDispatcher(repository, workerRegistry,
                Long.parseLong(System.getenv().getOrDefault("DISPATCH_INTERVAL_MS", "250")),
                Long.parseLong(System.getenv().getOrDefault("ASSIGNMENT_TIMEOUT_MS", "2000")));
        Server server =
                ServerBuilder.forPort(PORT)
                        .addService(new ClientSchedulerServiceImpl(repository))
                        .addService(new WorkerSchedulerServiceImpl(workerRegistry, repository))
                        .build()
                        .start();

        System.out.println(
                "[Scheduler] gRPC server started on port " + PORT
        );

        try (var monitor = new WorkerLivenessMonitor(workerRegistry, livenessConfig)) {
            Runtime.getRuntime().addShutdownHook(
                    new Thread(() -> {
                        System.out.println("[Scheduler] Shutting down");
                        try {
                            monitor.close();
                            dispatcher.close();
                        } finally {
                            server.shutdownNow();
                        }
                    })
            );

            try {
                dispatcher.start();
                server.awaitTermination();
            } finally {
                try {
                    dispatcher.close();
                } finally {
                    server.shutdownNow();
                    server.awaitTermination(5, TimeUnit.SECONDS);
                }
            }
        }
    }
}
