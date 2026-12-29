// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.journal;

import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.NanoClock;

/**
 * Reads the end of this node's own engine journal: the largest journal seq its archive holds. A restore and the
 * housekeeping compare it with the journal seq a shadow names, so a member never skips over journal records it does not
 * have. The engine knows its stream and where the seq stands in a message; the kit knows what the answer decides.
 */
public interface JournalTail {

    /** What a read found. */
    sealed interface Result permits Known, NoJournal, Unknown {
    }

    /** The largest journal seq over {@code recordings} recordings ({@code active} of them still recording). */
    record Known(long seq, int recordings, int active) implements Result {
    }

    /**
     * No journal recording with any bytes.
     *
     * @param startsAt the number of the first record the newest recording was opened for; 0 without a recording, or
     *                 when the reader does not know
     */
    record NoJournal(int recordings, long startsAt) implements Result {
        public NoJournal(final int recordings) {
            this(recordings, 0);
        }
    }

    /**
     * Not readable now; the caller treats every skip as unsafe. {@code deadline}: the read ran out of time (its own
     * deadline, or waiting for the tail read budget), so a later read may get further.
     */
    record Unknown(String reason, boolean deadline) implements Result {
        public Unknown(final String reason) {
            this(reason, false);
        }
    }

    /** @param timeoutNs the whole read's time */
    Result read(long timeoutNs);

    /** The recordings the last {@link #read} got an answer for, whether it ended {@link Known} or not. */
    int answered();

    /**
     * One reader's memory over several reads: what earlier reads delivered by recording, so a later read replays only
     * what was recorded since and a read that ran out of time resumes. Owned by one thread.
     */
    interface Memory {

        /** A read over this memory; every replay waits for room in {@code budget}. */
        JournalTail reader(Aeron aeron, AeronArchive archive, NanoClock clock, TailReadBudget budget);

        /** The bytes all reads over this memory replayed. */
        long replayBytes();
    }
}
