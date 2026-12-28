// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;

/**
 * Whether the members besides this follower and the leader keep up with the log, asked at their archives. Only the
 * leader knows it from the consensus module, so a follower that is about to hold the log window asks for itself.
 * Asked on the housekeeping thread, answered to the service thread.
 */
final class OtherMembers {

    /** An answer older than this counts for nothing: a member may have died since. */
    static final long FRESH_NS = TimeUnit.SECONDS.toNanos(30);

    record View(long atNs, boolean up, String text) {
    }

    private static final View NOT_ASKED = new View(0, false, "the other members were not asked yet");
    private volatile View view = NOT_ASKED;

    /**
     * One look.
     *
     * @param archives  the archive endpoint of every member to ask, by member id
     * @param ownEnd    where this member's log ends, read before the others are
     * @param logEnd    where the log behind an archive endpoint ends; throws when it cannot be read
     * @param maxBehind bytes a member may lag before it counts as behind
     */
    void look(final Map<Integer, String> archives, final LongSupplier ownEnd, final ToLongFunction<String> logEnd,
              final long maxBehind, final LongSupplier clockNs) {
        final StringBuilder missing = new StringBuilder();
        for (final Map.Entry<Integer, String> m : new TreeMap<>(archives).entrySet()) {
            String problem = null;
            try {
                final long own = ownEnd.getAsLong();
                final long behind = own - logEnd.applyAsLong(m.getValue());
                problem = behind > maxBehind ? "is " + behind + " B behind" : null;
            } catch (final RuntimeException away) {
                OtherMembers.rethrowFatal(away);
                problem = "does not answer";
            }
            if (problem != null) {
                missing.append(missing.isEmpty() ? "" : ", ").append("member ").append(m.getKey()).append(' ')
                        .append(problem);
            }
        }
        view = new View(clockNs.getAsLong(), missing.isEmpty(),
                missing.isEmpty() ? "every other member keeps up" : missing.toString());
    }

    private static void rethrowFatal(final RuntimeException failed) {
        if (failed instanceof io.aeron.exceptions.DriverTimeoutException) {
            throw failed;
        }
    }

    void forget() {
        view = NOT_ASKED;
    }

    boolean up(final long nowNs) {
        final View v = view;
        return v.up() && nowNs - v.atNs() <= FRESH_NS;
    }

    String text(final long nowNs) {
        final View v = view;
        return v == NOT_ASKED || nowNs - v.atNs() <= FRESH_NS ? v.text() : "the last look at the other members is too old";
    }
}
