package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import vn.edu.hcmut.distsys.scheduler.config.ConfigException;
import vn.edu.hcmut.distsys.scheduler.config.SchedulerConfig;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.ElectionManager;
import vn.edu.hcmut.distsys.scheduler.coordination.GrpcPeerClient;
import vn.edu.hcmut.distsys.scheduler.coordination.PeerClient;
import vn.edu.hcmut.distsys.scheduler.replication.ReplicatedTaskLog;
import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessConfig;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessMonitor;
import java.time.Clock;

import java.util.List;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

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

        InMemoryTaskRepository repository = new InMemoryTaskRepository();
        WorkerLivenessConfig livenessConfig = WorkerLivenessConfig.from(System.getenv());
        WorkerRegistry workerRegistry = new WorkerRegistry(livenessConfig, Clock.systemUTC(), System::nanoTime);
        CoordinationState coordination = new CoordinationState(config.nodeId());
        // An RPC must give up before the next heartbeat round and well before the next
        // election round starts.
        long rpcTimeoutMs = Math.max(1,
                Math.min(config.heartbeatIntervalMs(), config.electionTimeoutMinMs() / 2));
        List<PeerClient> peers = config.peerList().stream()
                .<PeerClient>map(peer -> new GrpcPeerClient(peer, rpcTimeoutMs))
                .toList();

        ScheduledExecutorService electionTimer = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "coordination-timer");
            thread.setDaemon(true);
            return thread;
        });
        // Sending only enqueues on the gRPC channel, so it can share the coordination thread.
        ReplicatedTaskLog log = new ReplicatedTaskLog(coordination, peers, repository, electionTimer,
                config.commitTimeoutMs());
        TaskCommands commands = new TaskCommands(repository, log);
        LeaderAuthority authority = LeaderAuthority.forNode(coordination, log::isReady);
        TaskDispatcher dispatcher = new TaskDispatcher(repository, commands, workerRegistry,
                Long.parseLong(System.getenv().getOrDefault("DISPATCH_INTERVAL_MS", "250")),
                Long.parseLong(System.getenv().getOrDefault("ASSIGNMENT_TIMEOUT_MS", "2000")),
                TaskRetryPolicy.from(System.getenv()), authority,
                livenessConfig.failureTimeoutMs());
        ElectionManager election = new ElectionManager(
                coordination,
                peers,
                log,
                config.electionTimeoutMinMs(),
                config.electionTimeoutMaxMs(),
                config.heartbeatIntervalMs(),
                new Random(),
                electionTimer,
                (nodeId, term) -> { /* already logged by ElectionManager */ });

        var serverBuilder =
                ServerBuilder.forPort(config.port())
                        .addService(new ClientSchedulerServiceImpl(repository, coordination, commands))
                        .addService(new WorkerSchedulerServiceImpl(workerRegistry, commands, coordination, authority))
                        .addService(new SchedulerCoordinationServiceImpl(election));
        if (Boolean.parseBoolean(System.getenv().getOrDefault("SCHEDULER_DIAGNOSTICS", "false"))) {
            var diagnostics = new SchedulerDiagnostics(coordination, log, repository, System.out);
            diagnostics.publish();
            serverBuilder.intercept(diagnostics);
        }
        Server server = serverBuilder.build().start();

        System.out.println(
                "[Scheduler] " + config.nodeId() + " gRPC server started on port " + config.port()
        );

        try (var monitor = new WorkerLivenessMonitor(workerRegistry, livenessConfig)) {
            Runtime.getRuntime().addShutdownHook(
                    new Thread(() -> {
                        System.out.println("[Scheduler] Shutting down");
                        election.stop();
                        electionTimer.shutdownNow();
                        peers.forEach(PeerClient::close);
                        try {
                            monitor.close();
                            dispatcher.close();
                        } finally {
                            server.shutdownNow();
                        }
                    })
            );

            try {
                election.start();
                dispatcher.start();
                server.awaitTermination();
            } finally {
                election.stop();
                electionTimer.shutdownNow();
                peers.forEach(PeerClient::close);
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
