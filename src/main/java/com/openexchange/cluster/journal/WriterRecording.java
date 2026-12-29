// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.journal;

/**
 * Whether the archive lists the recording this member's own journal writer writes now. Every recording names its first
 * number, and an older one counts only below the first number of a newer one. A member that lost the end of its log goes
 * on at lower numbers than its older recordings reach, so until the new recording is listed the journal's tail
 * ({@link JournalTail}) reads too high. The archive makes a recording when it sees the publication, not when the
 * publication is added.
 *
 * <p>The writer's thread calls {@link #listed} and {@link #lost}; any thread reads. A reader takes {@link #generation}
 * before it reads the tail and again when it uses the answer: a different number means the answer is of another
 * recording.</p>
 */
public final class WriterRecording {

    private volatile long generation;

    /** A member that writes no journal: there is no recording to wait for, and the tail holds as it is read. */
    public static WriterRecording withoutWriter() {
        final WriterRecording none = new WriterRecording();
        none.listed();
        return none;
    }

    /** The archive lists the recording in use, and it holds what the writer gave to the ones before it. */
    public void listed() {
        final long g = generation;
        if (g <= 0) {
            generation = 1 - g;
        }
    }

    /** The writer's recording is gone, or what it held is not known: nothing counts until the next {@link #listed}. */
    public void lost() {
        final long g = generation;
        if (g > 0) {
            generation = -g;
        }
    }

    /** Above 0 while the recording in use is listed, another number for each; 0 or below: none is. */
    public long generation() {
        return generation;
    }
}
