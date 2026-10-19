package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.concurrent.TimeUnit;

public class SchedulerServer {

    private static final int PORT = 50051;

    public static void main(String[] args) throws Exception {
        InMemoryTaskRepository repository = new InMemoryTaskRepository();
        WorkerRegistry workerRegistry = new WorkerRegistry();
        TaskDispatcher dispatcher = new TaskDispatcher(repository, workerRegistry,
                Long.parseLong(System.getenv().getOrDefault("DISPATCH_INTERVAL_MS", "250")),
                Long.parseLong(System.getenv().getOrDefault("ASSIGNMENT_TIMEOUT_MS", "2000")));
        Server server =
                ServerBuilder.forPort(PORT)
                        .addService(new ClientSchedulerServiceImpl(repository))
                        .addService(new WorkerSchedulerServiceImpl(workerRegistry))
                        .build()
                        .start();

        System.out.println(
                "[Scheduler] gRPC server started on port " + PORT
        );

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    System.out.println("[Scheduler] Shutting down");
                    try {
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
