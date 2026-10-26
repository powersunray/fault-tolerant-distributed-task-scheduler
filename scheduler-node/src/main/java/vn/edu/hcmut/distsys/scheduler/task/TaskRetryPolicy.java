package vn.edu.hcmut.distsys.scheduler.task;

import java.util.Map;

/** Total assignment attempts, including the first delivery; requeue consumes no attempt. */
public record TaskRetryPolicy(int maxAttempts) {
    public static final int DEFAULT_MAX_ATTEMPTS = 3;

    public TaskRetryPolicy {
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("MAX_TASK_ATTEMPTS must be a positive integer");
        }
    }

    /** Missing configuration uses the default; an explicitly blank value is invalid. */
    public static TaskRetryPolicy from(Map<String, String> environment) {
        String value = environment.getOrDefault("MAX_TASK_ATTEMPTS", Integer.toString(DEFAULT_MAX_ATTEMPTS));
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("MAX_TASK_ATTEMPTS must be a positive integer");
        }
        try {
            return new TaskRetryPolicy(Integer.parseInt(value.strip()));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("MAX_TASK_ATTEMPTS must be a positive integer", exception);
        }
    }
}
