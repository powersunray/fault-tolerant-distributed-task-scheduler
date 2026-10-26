package vn.edu.hcmut.distsys.scheduler.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TaskRetryPolicyTest {
    @Test
    void defaultsToThreeTotalAttempts() {
        assertEquals(3, TaskRetryPolicy.from(Map.of()).maxAttempts());
    }

    @Test
    void acceptsConfiguredPositiveIntegerAndSurroundingWhitespace() {
        assertEquals(7, TaskRetryPolicy.from(Map.of("MAX_TASK_ATTEMPTS", " 7 ")).maxAttempts());
        assertEquals(Integer.MAX_VALUE,
                TaskRetryPolicy.from(Map.of("MAX_TASK_ATTEMPTS", "2147483647")).maxAttempts());
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "", " \t", "abc", "1.5", "2147483648"})
    void rejectsInvalidEnvironmentValues(String value) {
        var error = assertThrows(IllegalArgumentException.class,
                () -> TaskRetryPolicy.from(Map.of("MAX_TASK_ATTEMPTS", value)));
        assertTrue(error.getMessage().contains("MAX_TASK_ATTEMPTS"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
    void directConstructionCannotBypassValidation(int attempts) {
        assertThrows(IllegalArgumentException.class, () -> new TaskRetryPolicy(attempts));
    }
}
