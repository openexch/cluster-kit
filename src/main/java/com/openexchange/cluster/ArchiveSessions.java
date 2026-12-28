// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.exceptions.AeronException;

import java.util.concurrent.atomic.AtomicLong;

/**
 * For the owner of an archive client that lives longer than one task. The archive writes a line to every control
 * session once a second and ends a session whose client has half a term of the response channel unread; the client's
 * calls fail from then on. A call reads what waits, so only an owner that makes none for long is at risk: it calls
 * {@link #read} in its own loop, on the thread that uses the client, and opens a new client when that says so.
 */
public final class ArchiveSessions {

    /** Enough for the half of a 16 MiB term in one look, ten answers a poll. */
    private static final int POLLS = 20_000;
    private static final AtomicLong REOPENED = new AtomicLong();

    private ArchiveSessions() {
    }

    /**
     * Reads what waits on the session, without waiting for more. Recording signals reach the client's consumer.
     *
     * @return false when the session has ended: the client is of no more use, close it and open a new one
     */
    public static boolean read(final AeronArchive archive) {
        try {
            final Subscription answers = archive.controlResponsePoller().subscription();
            for (int i = 0; i < POLLS; i++) {
                final Image image = answers.imageCount() == 0 ? null : answers.imageAtIndex(0);
                final long from = image == null ? 0 : image.position();
                final String error = archive.pollForErrorResponse();
                if (archive.state() != AeronArchive.State.CONNECTED || image == null || image.isClosed()) {
                    return false;
                }
                if (error != null) {
                    System.err.println("[ARCHIVE] an error no request waits for: " + error);
                }
                if (image.position() == from) {
                    return !image.isEndOfStream(); // the archive closed its side, and all it wrote before is read
                }
            }
            return true; // more waits than one look reads: the next one goes on
        } catch (final AeronException ended) {
            return false;
        }
    }

    /** An owner is about to open a new client in the place of one whose session has ended. */
    public static void reopened() {
        REOPENED.incrementAndGet();
    }

    /** How many clients of this process were replaced because their session had ended. */
    public static long reopenedTotal() {
        return REOPENED.get();
    }
}
