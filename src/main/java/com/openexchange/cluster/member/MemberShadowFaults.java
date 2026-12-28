// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

/**
 * Test seams of a member's shadow mode: each one switches exactly one rule off or injects one fault, so that a test can
 * show what the rule guards. Production uses {@link #NONE}, where every rule is on.
 */
public interface MemberShadowFaults {

    MemberShadowFaults NONE = new MemberShadowFaults() {
        @Override
        public String toString() {
            return "NONE";
        }
    };

    // ---- the restore

    /** Called on the service thread after every applied tail frame with the frame count. */
    default void onTailFrame(final long applied) {
    }

    /** The virtual genesis precondition answers "holds" even on a pruned log. */
    default boolean virtualGenesisPreconditionFaked() {
        return false;
    }

    /** Rule 3 stops at the first TAIL position it cannot use instead of going down. */
    default boolean tailIterationOff() {
        return false;
    }

    /** The engine refuses the image after its {@code restore} was entered. */
    default boolean failAfterRestore() {
        return false;
    }

    /** A failure after restore tries the restore again instead of halting. */
    default boolean secondAttemptAllowed() {
        return false;
    }

    /** Every SKIP candidate is treated as skip-safe. */
    default boolean skipSafeOff() {
        return false;
    }

    /** The tail does not update the service's term id on a term event. */
    default boolean tailTermUpdateOff() {
        return false;
    }

    // ---- the follower producer

    /** Every FOLLOWER produces. */
    default boolean designationOff() {
        return false;
    }

    /** The leader produces too. */
    default boolean producerOnLeader() {
        return false;
    }

    /** The skip-window leg off. */
    default boolean alignedGuardOff() {
        return false;
    }

    /** The readiness leg off. */
    default boolean readyGuardOff() {
        return false;
    }

    /** Entering the engine with an image takes this long, serving the client as a decode does. */
    default long restoreDelayMs() {
        return 0;
    }

    /** The window budget leg off. */
    default boolean windowGuardOff() {
        return false;
    }

    /** How full the log's volume is for the overdue image rule; a test's answer must not depend on its host's disk. */
    default int diskUsedPct(final int measured) {
        return measured;
    }

    /** The capacity catch removed: an oversize image fails the callback. */
    default boolean capacityGuardOff() {
        return false;
    }

    /** Designation reads the log's term event only (a mid-term restart never sees it). */
    default boolean leaderFromLogOnly() {
        return false;
    }

    /** No abort on becoming LEADER: an in-flight write finishes. */
    default boolean leaderFinishesWrite() {
        return false;
    }

    /** The readiness leg reads not-ready (a readiness withdrawal right before the action). */
    default boolean notReadyInjected() {
        return false;
    }

    /** Replaces the commit wire's leader id ({@code >= 0}); -1 leaves it. */
    default int wireLeaderOverride() {
        return -1;
    }

    /** Sleeps this long on the service thread after the producer's serialize. */
    default long producerSerializeDelayMs() {
        return 0;
    }
}
