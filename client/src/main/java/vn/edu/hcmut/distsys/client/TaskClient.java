package vn.edu.hcmut.distsys.client;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import vn.edu.hcmut.distsys.proto.GetTaskStatusRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskStatus;

import java.io.PrintStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Minimal leader-aware CLI. Output values use UTF-8 form encoding to remain one line. */
public final class TaskClient {
    private static final String USAGE = "Usage: submit <client_request_id> <payload...> | status <task_id> | wait <task_id> [timeout_seconds]";

    public static void main(String[] args) {
        System.exit(run(args, System.getenv(), System.out, System.err));
    }

    public static int run(String[] args, Map<String, String> environment, PrintStream out, PrintStream err) {
        return run(args, environment, out, err, System::nanoTime, Thread::sleep);
    }

    static int run(String[] args, Map<String, String> environment, PrintStream out, PrintStream err,
                   LongSupplier ticker, Sleeper sleeper) {
        try {
            long timeoutSeconds = validate(args);
            try (var client = new LeaderAwareTaskClient(ClientConfig.from(environment))) {
                if (args[0].equals("submit")) {
                    var response = client.submitTask(SubmitTaskRequest.newBuilder().setClientRequestId(args[1])
                            .setPayload(String.join(" ", Arrays.copyOfRange(args, 2, args.length))).build());
                    out.println("task_id=" + encoded(response.getTaskId()) + " status=" + response.getStatus()
                            + " leader_id=" + encoded(response.getLeaderId()));
                    return 0;
                }
                var request = GetTaskStatusRequest.newBuilder().setTaskId(args[1]).build();
                if (args[0].equals("status")) {
                    out.println(format(client.getTaskStatus(request).getTask()));
                    return 0;
                }
                long started = ticker.getAsLong();
                long budget = TimeUnit.SECONDS.toNanos(timeoutSeconds);
                Task last = null;
                while (true) {
                    long remaining = budget - (ticker.getAsLong() - started);
                    if (remaining <= 0) {
                        if (last != null) out.println(format(last));
                        err.println("error=WAIT_TIMEOUT");
                        return 3;
                    }
                    try {
                        last = client.getTaskStatus(request, Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining))).getTask();
                        if (last.getStatus() == TaskStatus.COMPLETED || last.getStatus() == TaskStatus.FAILED) {
                            out.println(format(last));
                            return last.getStatus() == TaskStatus.COMPLETED ? 0 : 1;
                        }
                    } catch (StatusRuntimeException error) {
                        if (error.getStatus().getCode() != Status.Code.UNAVAILABLE
                                && error.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED) throw error;
                    }
                    long pause = Math.min(TimeUnit.MILLISECONDS.toNanos(200), budget - (ticker.getAsLong() - started));
                    if (pause > 0) sleeper.sleep(Math.max(1, TimeUnit.NANOSECONDS.toMillis(pause)));
                }
            }
        } catch (IllegalArgumentException error) {
            err.println("error=INVALID_ARGUMENT detail=" + encoded(error.getMessage()));
            err.println(USAGE);
            return 2;
        } catch (StatusRuntimeException error) {
            err.println("error=" + error.getStatus().getCode() + " detail=" + encoded(error.getStatus().getDescription()));
            return 4;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            err.println("error=INTERRUPTED");
            return 130;
        }
    }

    private static long validate(String[] args) {
        if (args.length < 2 || args[1].isBlank()) throw new IllegalArgumentException(USAGE);
        return switch (args[0]) {
            case "submit" -> {
                if (args.length < 3) throw new IllegalArgumentException(USAGE);
                yield 0;
            }
            case "status" -> {
                if (args.length != 2) throw new IllegalArgumentException(USAGE);
                yield 0;
            }
            case "wait" -> {
                if (args.length > 3) throw new IllegalArgumentException(USAGE);
                long seconds = args.length == 3 ? Long.parseLong(args[2]) : 30;
                if (seconds < 1 || seconds > 86400) throw new IllegalArgumentException("Wait timeout must be 1..86400 seconds");
                yield seconds;
            }
            default -> throw new IllegalArgumentException(USAGE);
        };
    }

    static String format(Task task) {
        return "task_id=" + encoded(task.getTaskId()) + " status=" + task.getStatus() + " attempt=" + task.getAttempt()
                + " worker=" + encoded(task.getAssignedWorkerId()) + " result=" + encoded(task.getResult());
    }

    private static String encoded(String value) {
        return URLEncoder.encode(value == null ? "" : value, StandardCharsets.UTF_8);
    }

    @FunctionalInterface interface Sleeper { void sleep(long milliseconds) throws InterruptedException; }
}
