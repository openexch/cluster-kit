// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.journal;

import org.agrona.concurrent.SystemNanoClock;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The largest seq over every recording of one stream, on a real archive. */
public class RecordedJournalTailTest {

    private static final int SEQ_OFFSET = 8;
    private JournalRig rig;

    @Before
    public void setUp() {
        rig = new JournalRig();
    }

    @After
    public void tearDown() {
        rig.close();
    }

    private RecordedJournalTail tail(final RecordingTail<Long> memory) {
        return new RecordedJournalTail(rig.aeron, rig.archive, SystemNanoClock.INSTANCE,
            JournalRig.MONEY.channelFragment(), JournalRig.MONEY.streamId(), memory,
            TailReadBudget.unbounded());
    }

    @Test
    public void theLargestSeqWinsOverANewerShorterRecording() {
        final RecordingTail<Long> memory = RecordedJournalTail.newTail(SEQ_OFFSET);
        assertTrue(tail(memory).read(JournalRig.TIMEOUT_NS) instanceof JournalTail.NoJournal);
        rig.writer(JournalRig.MONEY).append(1, 900).stop(); // more than one 64 KiB term
        rig.writer(JournalRig.ORDER).append(1, 5_000).stop(); // another stream never counts
        rig.writer(JournalRig.MONEY).append(1, 9).stop();
        assertEquals(new JournalTail.Known(900, 2, 0), tail(memory).read(JournalRig.TIMEOUT_NS));
        final JournalRig.Writer active = rig.writer(JournalRig.MONEY).append(880, 950);
        assertEquals("a recording still written is read to its current end", new JournalTail.Known(950, 3, 1),
            tail(memory).read(JournalRig.TIMEOUT_NS));
        active.append(951, 960);
        assertEquals("the next read goes on from there", new JournalTail.Known(960, 3, 1),
            tail(memory).read(JournalRig.TIMEOUT_NS));
    }

    @Test
    public void aReadWithoutTimeIsUnknownAndNotAnEmptyJournal() {
        rig.writer(JournalRig.MONEY).append(1, 50).stop();
        assertTrue(tail(RecordedJournalTail.newTail(SEQ_OFFSET)).read(-1) instanceof JournalTail.Unknown);
    }
}
