// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import io.aeron.AeronCounters;
import org.agrona.concurrent.status.CountersReader;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** The archive's answers to its local clients that nobody has read, by the driver's own position counters. */
final class UnreadSessions {

    private static final int RESPONSES = 20; // the control response stream

    private static final int SUBSCRIBER_POSITION = 4; // the driver's type id, not in AeronCounters

    private UnreadSessions() {
    }

    /** Aeron session id to the bytes between what the archive wrote and what the client has read. */
    static Map<Integer, Long> bytes(final CountersReader counters) {
        final Map<Integer, Long> written = new HashMap<>();
        final Map<Integer, Long> read = new HashMap<>();
        counters.forEach((counterId, typeId, key, label) -> {
            final boolean publisher = typeId == AeronCounters.DRIVER_PUBLISHER_POS_TYPE_ID;
            if ((publisher || typeId == SUBSCRIBER_POSITION) && key.getInt(12) == RESPONSES) {
                (publisher ? written : read).put(key.getInt(8), counters.getCounterValue(counterId));
            }
        });
        written.keySet().retainAll(read.keySet());
        written.replaceAll((session, position) -> position - read.get(session));
        return written;
    }

    /** The unread bytes of the sessions that are not in {@code before}, after {@code seconds} of the archive's pings. */
    static Map<Integer, Long> newAfter(final CountersReader counters, final Set<Integer> before, final int seconds)
            throws InterruptedException {
        Thread.sleep(seconds * 1_000L);
        final Map<Integer, Long> unread = bytes(counters);
        unread.keySet().removeAll(before);
        return unread;
    }
}
