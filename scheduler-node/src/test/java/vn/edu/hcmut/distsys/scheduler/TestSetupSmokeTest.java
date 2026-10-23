package vn.edu.hcmut.distsys.scheduler;

import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.proto.VoteRequest;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies the test setup: JUnit runs and generated protobuf classes from
 * {@code common} are on the test classpath. Safe to delete once real tests exist.
 */
class TestSetupSmokeTest {

    @Test
    void generatedProtoClassesAreUsableInTests() {
        VoteRequest request = VoteRequest.newBuilder()
                .setCandidateId("node-1")
                .setTerm(3)
                .build();

        assertEquals("node-1", request.getCandidateId());
        assertEquals(3, request.getTerm());
    }
}
