package vn.edu.hcmut.distsys.scheduler;

import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.Role;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Short local mutations can share the role lock; network delivery must remain outside it. */
@FunctionalInterface
public interface LeaderAuthority {
    boolean isLeader();

    /**
     * The default does not guarantee an atomic role check and mutation; it exists
     * only for deterministic lower-level/test seams. Production scheduler code
     * must use {@link #forNode(CoordinationState)} for that atomicity guarantee.
     */
    default <T> Optional<T> whileLeader(Supplier<T> localMutation) {
        return isLeader() ? Optional.of(localMutation.get()) : Optional.empty();
    }

    /** Serializes the role check and local mutation with role changes on the coordination monitor. */
    static LeaderAuthority forNode(CoordinationState coordination) {
        Objects.requireNonNull(coordination, "coordination");
        return new LeaderAuthority() {
            @Override
            public boolean isLeader() {
                return coordination.snapshot().role() == Role.LEADER;
            }

            @Override
            public <T> Optional<T> whileLeader(Supplier<T> localMutation) {
                synchronized (coordination) {
                    return LeaderAuthority.super.whileLeader(localMutation);
                }
            }
        };
    }
}
