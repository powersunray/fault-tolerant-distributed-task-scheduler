package vn.edu.hcmut.distsys.scheduler;

import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.coordination.Role;

import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Short local mutations can share the role lock; network delivery must remain outside it. */
@FunctionalInterface
public interface LeaderAuthority {
    boolean isLeader();

    /** Identifies a period of leadership: a changed value means this node led again after losing it. */
    default long term() {
        return 0;
    }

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
        return forNode(coordination, () -> true);
    }

    /** As above, and the node acts as leader only once {@code ready} (it holds all committed state). */
    static LeaderAuthority forNode(CoordinationState coordination, BooleanSupplier ready) {
        Objects.requireNonNull(coordination, "coordination");
        Objects.requireNonNull(ready, "ready");
        return new LeaderAuthority() {
            @Override
            public boolean isLeader() {
                return coordination.snapshot().role() == Role.LEADER && ready.getAsBoolean();
            }

            @Override
            public long term() {
                return coordination.snapshot().currentTerm();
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
