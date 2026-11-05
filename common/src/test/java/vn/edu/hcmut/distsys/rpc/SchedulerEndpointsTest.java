package vn.edu.hcmut.distsys.rpc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class SchedulerEndpointsTest {
    @Test void retainsOrderAndReturnsImmutableAddresses() {
        var endpoints = SchedulerEndpoints.parse(" b @ host-b:50052 , a@127.0.0.1:50051 ");
        assertEquals(List.of(new SchedulerEndpoint("b", "host-b", 50052),
                new SchedulerEndpoint("a", "127.0.0.1", 50051)), endpoints);
        assertThrows(UnsupportedOperationException.class, () -> endpoints.clear());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "a@host", "@host:1", "a@:1", "a@host:0", "a@host:65536", "a@host:x",
            "a@host:1,", "a@host:1,,b@host:2", "a@host:1,a@other:2", "a@bad host:1", "a@@host:1"})
    void rejectsUnusableEntries(String raw) {
        assertThrows(IllegalArgumentException.class, () -> SchedulerEndpoints.parse(raw));
    }
}
