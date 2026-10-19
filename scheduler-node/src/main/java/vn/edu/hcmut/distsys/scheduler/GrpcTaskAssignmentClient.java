package vn.edu.hcmut.distsys.scheduler;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import vn.edu.hcmut.distsys.proto.SchedulerWorkerServiceGrpc;
import vn.edu.hcmut.distsys.proto.TaskAssignmentRequest;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRecord;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.logging.Level;
import java.util.logging.Logger;

/** One bounded RPC per channel; no endpoint cache can outlive worker address replacement. */
final class GrpcTaskAssignmentClient implements TaskDispatcher.AssignmentSender {
    private static final Logger LOGGER = Logger.getLogger(GrpcTaskAssignmentClient.class.getName());
    private final long timeoutMs;
    private final BiFunction<String, Integer, ManagedChannel> channels;

    GrpcTaskAssignmentClient(long timeoutMs) {
        this(timeoutMs, (host, port) -> ManagedChannelBuilder.forAddress(host, port).usePlaintext().build());
    }

    GrpcTaskAssignmentClient(long timeoutMs, BiFunction<String, Integer, ManagedChannel> channels) {
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("Assignment timeout must be positive");
        }
        this.timeoutMs = timeoutMs;
        this.channels = Objects.requireNonNull(channels, "channels");
    }

    @Override
    public boolean assign(WorkerRecord worker, TaskRecord task) {
        ManagedChannel channel = channels.apply(worker.host(), worker.port());
        try {
            return SchedulerWorkerServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .assignTask(TaskAssignmentRequest.newBuilder().setTask(TaskProtoMapper.toProto(task)).build())
                    .getAccepted();
        } finally {
            // Cleanup must neither invalidate an ACK nor replace the original RPC failure.
            try {
                channel.shutdownNow();
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    LOGGER.warning("Assignment channel termination could not be confirmed");
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException exception) {
                LOGGER.log(Level.WARNING, "Assignment channel cleanup failed", exception);
            }
        }
    }
}
