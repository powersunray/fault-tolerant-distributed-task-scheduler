package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessConfig;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessMonitor;
import java.time.Clock;

public class SchedulerServer {

    private static final int PORT = 50051;

    public static void main(String[] args) throws Exception {
        InMemoryTaskRepository repository = new InMemoryTaskRepository();
        WorkerLivenessConfig livenessConfig = WorkerLivenessConfig.from(System.getenv());
        WorkerRegistry workerRegistry = new WorkerRegistry(livenessConfig, Clock.systemUTC(), System::nanoTime);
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
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("[Scheduler] Shutting down");
                monitor.close();
                server.shutdown();
            }));
            server.awaitTermination();
        } finally {
            server.shutdownNow();
        }
    }
}
