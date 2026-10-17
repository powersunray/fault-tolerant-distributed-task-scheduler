package vn.edu.hcmut.distsys.worker;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DemoTaskExecutorTest {
    private final DemoTaskExecutor executor = new DemoTaskExecutor();

    @Test
    void computesDeterministicResultsAndBoundaries() throws Exception {
        assertEquals("0", executor.execute("FIBONACCI 0"));
        assertEquals("1", executor.execute("FIBONACCI 1"));
        assertEquals("55", executor.execute("FIBONACCI 10"));
        assertEquals("7540113804746346429", executor.execute("FIBONACCI 92"));
        assertEquals("4", executor.execute("PRIME_COUNT 1 10"));
        assertEquals("0", executor.execute("PRIME_COUNT 0 1"));
        assertEquals("1", executor.execute("PRIME_COUNT 2 2"));
        assertEquals("78498", executor.execute("PRIME_COUNT 0 1000000"));
        assertEquals("Slept 0 ms", executor.execute(" SLEEP 0 "));
    }

    @Test
    void rejectsMalformedAndExpensivePayloads() {
        for (String payload : new String[]{"", "UNKNOWN 1", "SLEEP -1", "SLEEP 60001", "FIBONACCI 93",
                "FIBONACCI x", "FIBONACCI 1 2", "PRIME_COUNT 10 1", "PRIME_COUNT 0 1000001"}) {
            assertThrows(IllegalArgumentException.class, () -> executor.execute(payload));
        }
    }
}
