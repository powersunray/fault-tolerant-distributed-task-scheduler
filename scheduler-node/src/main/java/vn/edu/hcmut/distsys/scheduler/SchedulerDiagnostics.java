package vn.edu.hcmut.distsys.scheduler;

import io.grpc.*;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.replication.ReplicatedTaskLog;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;

import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Opt-in local observations for process integration tests. This interceptor never changes
 * scheduler state or sends an RPC. Received entries are reported only once locally committed;
 * snapshots describe this process, including followers, rather than a leader-routed read.
 */
final class SchedulerDiagnostics implements ServerInterceptor {
    private final CoordinationState coordination;
    private final ReplicatedTaskLog log;
    private final InMemoryTaskRepository tasks;
    private final PrintStream output;
    private final Set<String> observedTasks = new TreeSet<>();
    private final NavigableMap<Long, LogEntry> received = new TreeMap<>();
    private final Set<Long> emitted = new HashSet<>();
    private long observedTerm = -1;
    private String previous = "";

    SchedulerDiagnostics(CoordinationState coordination, ReplicatedTaskLog log,
                         InMemoryTaskRepository tasks, PrintStream output) {
        this.coordination = coordination;
        this.log = log;
        this.tasks = tasks;
        this.output = output;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call, Metadata headers,
                                                              ServerCallHandler<ReqT, RespT> next) {
        var request = new AtomicReference<Object>();
        var observing = new ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT>(call) {
            @Override public void sendMessage(RespT response) {
                publish(request.get(), response);
                super.sendMessage(response);
            }
            @Override public void close(Status status, Metadata trailers) {
                publish(request.get(), null);
                super.close(status, trailers);
            }
        };
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(next.startCall(observing, headers)) {
            @Override public void onMessage(ReqT message) {
                request.set(message);
                super.onMessage(message);
            }
        };
    }

    void publish() { publish(null, null); }

    private void publish(Object request, Object response) {
        List<String> lines;
        synchronized (this) {
            if (response instanceof SubmitTaskResponse submitted) observedTasks.add(submitted.getTaskId());
            if (request instanceof TaskStartedRequest started) observedTasks.add(started.getTaskId());
            if (request instanceof TaskResultRequest result) observedTasks.add(result.getTaskId());
            if (response instanceof GetTaskStatusResponse status) observedTasks.add(status.getTask().getTaskId());
            lines = new ArrayList<>();
            // Existing lock order. Only immutable values escape; output is outside both monitors.
            synchronized (coordination) {
                var state = coordination.snapshot();
                if (state.currentTerm() != observedTerm) {
                    received.clear(); // An older term's uncommitted suffix may have been replaced.
                    observedTerm = state.currentTerm();
                }
                if (request instanceof AppendEntriesRequest append && response instanceof AppendEntriesResponse ack
                        && ack.getAccepted() && append.getTerm() == state.currentTerm()) {
                    for (var entry : append.getEntriesList()) {
                        String taskId = taskId(entry.getEvent());
                        if (!taskId.isEmpty()) observedTasks.add(taskId);
                        if (!emitted.contains(entry.getIndex())) received.put(entry.getIndex(), entry);
                    }
                }
                long committed = log.commitIndex();
                for (var entry : received.headMap(committed, true).values()) {
                    lines.add("COMMITTED_EVENT nodeId=" + coordination.nodeId() + " index=" + entry.getIndex()
                            + " term=" + entry.getTerm() + " entry=" + encoded(entry.toByteArray()));
                    emitted.add(entry.getIndex());
                }
                received.headMap(committed, true).clear();
                var snapshots = new ArrayList<String>();
                for (String id : observedTasks) {
                    tasks.findByTaskId(id).ifPresent(task -> snapshots.add("LOCAL_TASK nodeId=" + coordination.nodeId()
                            + " commitIndex=" + committed + " task=" + encoded(TaskProtoMapper.toProto(task).toByteArray())
                            + " client_request=" + encoded(task.clientRequestId().getBytes(StandardCharsets.UTF_8))));
                }
                String summary = "LOCAL_STATE nodeId=" + coordination.nodeId() + " term=" + state.currentTerm()
                        + " role=" + state.role() + " ready=" + log.isReady() + " commitIndex=" + committed
                        + " lastLogIndex=" + log.lastLogIndex() + " task_count=" + snapshots.size();
                String signature = summary + snapshots;
                if (!signature.equals(previous)) {
                    lines.add(summary);
                    lines.addAll(snapshots);
                    previous = signature;
                }
            }
        }
        lines.forEach(output::println);
    }

    private static String taskId(TaskEvent event) {
        return switch (event.getEventCase()) {
            case SUBMITTED -> event.getSubmitted().getTaskId();
            case ASSIGNED -> event.getAssigned().getTaskId();
            case RUNNING -> event.getRunning().getTaskId();
            case FINISHED -> event.getFinished().getTaskId();
            case REQUEUED -> event.getRequeued().getTaskId();
            case ATTEMPTS_EXHAUSTED -> event.getAttemptsExhausted().getTaskId();
            default -> "";
        };
    }

    private static String encoded(byte[] bytes) { return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes); }
}
