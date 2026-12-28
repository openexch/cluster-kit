// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.util.HashSet;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * The polls of one watchdog thread. A poll that throws, whatever it throws, is reported once for each kind of failure
 * and the next poll follows: a thread that ends here leaves a member that runs without its watchdog and does not say so.
 */
final class WatchdogPoll {

    private final String name;
    private final Consumer<String> log;
    private final Set<String> reported = new HashSet<>();

    WatchdogPoll(final String name, final Consumer<String> log) {
        this.name = name;
        this.log = log;
    }

    /** @return true when {@code poll} tripped */
    boolean trips(final BooleanSupplier poll) {
        try {
            return poll.getAsBoolean();
        } catch (final Throwable failed) {
            if (reported.add(failed.getClass().getName())) {
                try {
                    log.accept("CRITICAL: a poll of the " + name + " watchdog failed, it goes on: " + failed);
                } catch (final Throwable ignore) {
                    // the log failed as well; the watchdog still goes on
                }
            }
            return false;
        }
    }
}
