package vn.edu.hcmut.distsys.client;

import vn.edu.hcmut.distsys.rpc.SchedulerEndpoint;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ClientConfigTest {
    @Test
    void localDefaultContainsThreeOrderedSchedulersAndAnElectionSizedRetryWindow() {
        var config = ClientConfig.from(Map.of());
        assertEquals(List.of("node-1", "node-2", "node-3"), config.schedulers().stream().map(SchedulerEndpoint::id).toList());
        assertEquals(List.of(50051, 50052, 50053), config.schedulers().stream().map(SchedulerEndpoint::port).toList());
        assertEquals(1000, config.rpcTimeoutMs());
        assertEquals(10000, config.retryTimeoutMs());
        assertEquals(200, config.retryBackoffMs());
        assertThrows(UnsupportedOperationException.class, () -> config.schedulers().clear());
    }

    @Test
    void parsesConfiguredOrderAndTrimsEntriesWithoutUsingPeerList() {
        var config = ClientConfig.from(Map.of("SCHEDULER_ADDRESSES", " node-c @ 127.0.0.1:6003 , node-a@localhost:6001 ",
                "CLIENT_RPC_TIMEOUT_MS", " 400 ", "CLIENT_RETRY_TIMEOUT_MS", "8000", "CLIENT_RETRY_BACKOFF_MS", "50",
                "PEER_LIST", "not-client-reachable"));
        assertEquals(List.of(new SchedulerEndpoint("node-c", "127.0.0.1", 6003),
                new SchedulerEndpoint("node-a", "localhost", 6001)), config.schedulers());
        assertEquals(400, config.rpcTimeoutMs());
        assertEquals(8000, config.retryTimeoutMs());
        assertEquals(50, config.retryBackoffMs());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "node@host", "@host:50051", "node@:50051", "node@host:0", "node@host:-1",
            "node@host:65536", "node@host:abc", "node@host:2147483648", "node@host:50051,", ",node@host:50051",
            "node@http://host:50051", "node@bad host:50051", "bad id@host:50051", "node@@host:50051",
            "node@host:50051,node@other:50052", "node@host:50051,,other@host:50052"})
    void rejectsMalformedAndDuplicateEndpoints(String addresses) {
        var error = assertThrows(IllegalArgumentException.class,
                () -> ClientConfig.from(Map.of("SCHEDULER_ADDRESSES", addresses)));
        assertTrue(error.getMessage().contains("SCHEDULER_ADDRESSES"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "0", "-1", "abc", "1.5", "86400001", "9223372036854775808"})
    void rejectsInvalidTimingConfiguration(String value) {
        for (String name : List.of("CLIENT_RPC_TIMEOUT_MS", "CLIENT_RETRY_TIMEOUT_MS", "CLIENT_RETRY_BACKOFF_MS")) {
            var error = assertThrows(IllegalArgumentException.class, () -> ClientConfig.from(Map.of(name, value)));
            assertTrue(error.getMessage().contains(name));
        }
    }

    @Test
    void validatesDirectConstruction() {
        assertThrows(IllegalArgumentException.class, () -> new ClientConfig(List.of(), 1, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new ClientConfig(List.of(
                new SchedulerEndpoint("node", "host", 1), new SchedulerEndpoint("node", "other", 2)), 1, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new SchedulerEndpoint("node", "host", 65536));
    }
}
