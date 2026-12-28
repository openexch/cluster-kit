// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** When a member leaves stubs for full images, when it returns, and that it never writes a stub nothing restores. */
public class FullImageFallbackTest {

    /** A member that snapshots every 100 bytes of log; {@link #pair} says whether the last snapshot found its pair. */
    private static final class Member {
        long position;
        long witnessed = -1;
        boolean conflict;
        long nowMs = 1_800_000_000_000L; // 2027-01-15 08:00 UTC
        final FullImageFallback fallback = new FullImageFallback("Match", 1,
                () -> new FullImageFallback.Witnessed(witnessed, conflict, List.of(2)), () -> nowMs);

        Member() {
            this(FullImageFallback.Start.NOTHING);
        }

        Member(final FullImageFallback.Start start) {
            fallback.startedFrom(start);
        }

        boolean snapshot() {
            position += 100;
            nowMs += 60_000;
            return fallback.onSnapshot(position, false);
        }

        /** The pair of the last snapshot arrives, then the next snapshot is taken. */
        boolean snapshotAfterPair() {
            witnessed = position;
            return snapshot();
        }

        void toFull() {
            while (!snapshot()) {
                assertTrue("no full image after many snapshots without a pair", position < 100_000);
            }
        }

        /** Snapshots with a pair each until stubs return. */
        int pairsUntilStubs() {
            int n = 1;
            while (snapshotAfterPair()) {
                n++;
            }
            return n;
        }
    }

    @Test
    public void threeSnapshotsWithoutAPairThenFullImages() {
        final Member m = new Member();
        assertFalse(m.snapshot());
        assertFalse(m.snapshotAfterPair());
        assertFalse(m.snapshot());
        assertFalse(m.snapshot());
        assertTrue(m.snapshot()); // the three before this one have none
        assertTrue(m.snapshot());
        assertTrue(m.fallback.full());
    }

    /** An operator's two snapshots in a row on a healthy cluster: the pair of neither is known at the second. */
    @Test
    public void twoSnapshotsInARowStayStubs() {
        final Member m = new Member();
        assertFalse(m.snapshot());
        for (int i = 0; i < 20; i++) {
            assertFalse(m.snapshotAfterPair());
            assertFalse(m.snapshot());
        }
    }

    @Test
    public void aLatePairIsAPair() {
        final Member m = new Member();
        for (int i = 0; i < 50; i++) {
            m.witnessed = m.position - 200; // always two snapshots behind
            assertFalse(m.snapshot());
        }
    }

    /** The leader's view while a follower starts again: what it held is not stated until it has read its images. */
    @Test
    public void aPairOnceSeenIsNotForgottenWhileItsHolderRestarts() {
        final Member m = new Member();
        for (int i = 0; i < 5; i++) {
            assertFalse(m.snapshotAfterPair());
        }
        m.witnessed = m.position;
        assertFalse(m.snapshot()); // seen
        m.witnessed = -1;
        assertFalse(m.snapshot());
        assertFalse(m.snapshot());
        assertFalse("two without a pair", m.fallback.full());
        assertTrue("the third one", m.snapshot());
    }

    /**
     * The pair was seen and its holder never comes back: the full image comes right after the third snapshot without a
     * pair, whether the old pair is still stated or not, and however many pairs came before.
     */
    @Test
    public void aHolderThatStaysAwayDelaysTheFullImageByNothing() {
        for (final boolean stated : new boolean[] {true, false}) {
            for (int pairs = 1; pairs <= 5; pairs++) {
                final Member m = new Member();
                m.snapshot();
                for (int i = 1; i < pairs; i++) {
                    assertFalse(m.snapshotAfterPair());
                }
                m.witnessed = m.position; // the last pair, seen at the next snapshot
                for (int i = 1; i <= FullImageFallback.UNWITNESSED_LIMIT; i++) {
                    assertFalse("stub " + i + " after " + pairs + " pairs", m.snapshot());
                    if (!stated) {
                        m.witnessed = -1;
                    }
                }
                assertTrue("stated=" + stated + " pairs=" + pairs, m.snapshot());
                assertTrue("and it stays", m.snapshot());
            }
        }
    }

    @Test
    public void twoPairsInARowBringStubsBackAndOneMissingStartsOver() {
        final Member m = new Member();
        m.toFull();
        assertTrue(m.snapshotAfterPair());
        assertTrue("one pair, then none", m.snapshot());
        assertTrue(m.snapshotAfterPair());
        assertFalse(m.snapshotAfterPair());
    }

    @Test
    public void anOldPairDoesNotBringStubsBack() {
        final Member m = new Member();
        m.toFull();
        for (int i = 0; i < 20; i++) {
            m.witnessed = m.position - 100; // the full image after it may have freed the log it needs
            assertTrue(m.snapshot());
        }
    }

    @Test
    public void aRelapseDoublesThePairsUpToEightAndALongQuietTimeForgetsIt() {
        final Member m = new Member();
        for (final int expected : new int[] {2, 4, 8, 8}) {
            m.toFull();
            assertEquals(expected, m.fallback.pairsNeeded());
            assertEquals(expected, m.pairsUntilStubs());
        }
        for (int i = 0; i < FullImageFallback.RELAPSE_SNAPSHOTS; i++) {
            assertFalse(m.snapshotAfterPair());
        }
        m.toFull();
        assertEquals(2, m.pairsUntilStubs());
    }

    @Test
    public void aConflictNeverStartsFullImagesAndNeverEndsThem() {
        final Member m = new Member();
        m.conflict = true;
        for (int i = 0; i < 10; i++) {
            assertFalse(m.snapshot());
        }
        m.conflict = false;
        m.toFull();
        m.conflict = true;
        for (int i = 0; i < 10; i++) {
            assertTrue(m.snapshotAfterPair());
        }
    }

    @Test
    public void aSkipWindowAlwaysTakesAStub() {
        final Member m = new Member();
        m.toFull();
        m.position += 100;
        assertFalse(m.fallback.onSnapshot(m.position, true));
        assertTrue("and it does not end the fallback", m.fallback.full());
    }

    @Test
    public void theAlarmSaysWhatHappensSinceWhenAndWhereToLook() {
        final PrintStream err = System.err;
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        System.setErr(new PrintStream(out, true));
        try {
            final Member m = new Member();
            m.snapshot();
            m.snapshotAfterPair(); // seen at 08:01
            m.toFull();
        } finally {
            System.setErr(err);
        }
        assertEquals("[SNAPSHOT] CRITICAL: Match member 1 writes full snapshots, because no second verified image has"
                + " arrived since 2027-01-15 08:02 UTC. Orders wait at every snapshot until 2 snapshots in a row have"
                + " one (now 0). Check member 2.", out.toString().trim());
    }

    @Test
    public void afterAStartFromAFullSnapshotNoStubIsWrittenWithoutAPair() {
        final Member m = new Member(FullImageFallback.Start.FULL);
        assertTrue("before the first snapshot", m.fallback.full());
        for (int i = 0; i < 50; i++) {
            assertTrue("snapshot " + i, m.snapshot());
        }
    }

    @Test
    public void afterAStartFromAFullSnapshotTwoPairsBringStubsAndTheNextTimeIsTheFirst() {
        final Member m = new Member(FullImageFallback.Start.FULL);
        assertTrue(m.snapshot());
        assertEquals(FullImageFallback.FIRST_PAIRS, m.fallback.pairsNeeded());
        assertEquals(FullImageFallback.FIRST_PAIRS, m.pairsUntilStubs());
        for (final int expected : new int[] {2, 4}) {
            m.toFull();
            assertEquals(expected, m.fallback.pairsNeeded());
            assertEquals(expected, m.pairsUntilStubs());
        }
    }

    @Test
    public void afterAnyOtherStartTheFirstThreeAreStubs() {
        for (final FullImageFallback.Start start : List.of(FullImageFallback.Start.STUB,
                FullImageFallback.Start.NOTHING)) {
            final Member m = new Member(start);
            assertFalse(m.fallback.full());
            for (int i = 0; i < 3; i++) {
                assertFalse(m.snapshot());
            }
            assertTrue(m.snapshot());
        }
    }

    /** One notice at a normal start; an alarm once three snapshots had no pair, as after any other start. */
    @Test
    public void aStartFromAFullSnapshotIsNoAlarmUntilPairsAreMissing() {
        final PrintStream err = System.err;
        final PrintStream out = System.out;
        final ByteArrayOutputStream alarms = new ByteArrayOutputStream();
        final ByteArrayOutputStream notices = new ByteArrayOutputStream();
        System.setErr(new PrintStream(alarms, true));
        System.setOut(new PrintStream(notices, true));
        try {
            final Member m = new Member(FullImageFallback.Start.FULL);
            for (int i = 0; i < 3; i++) {
                assertTrue(m.snapshot());
            }
            assertEquals("", alarms.toString());
            assertTrue(m.snapshot());
        } finally {
            System.setErr(err);
            System.setOut(out);
        }
        assertEquals("[SNAPSHOT] Match member 1 started from a full snapshot and writes full ones until 2 snapshots in a"
                + " row have a verified pair of images. This is a normal start.", notices.toString().trim());
        assertTrue(alarms.toString(), alarms.toString().startsWith("[SNAPSHOT] CRITICAL: Match member 1 writes full"));
    }

    @Test
    public void theEngineMustSayOnceWhatTheMemberStartedFrom() {
        final FullImageFallback f = new FullImageFallback("Match", 1, () -> null, () -> 0L);
        assertThrows(IllegalStateException.class, () -> f.onSnapshot(100, false));
        f.startedFrom(FullImageFallback.Start.FULL);
        assertThrows(IllegalStateException.class, () -> f.startedFrom(FullImageFallback.Start.STUB));
        assertTrue(f.onSnapshot(100, false));
    }

    /**
     * Whatever pairs arrive: after every snapshot the member can start again, that is its newest snapshot is full, or
     * a witnessed image exists at or above the position its last full image freed the log to; and the log it holds is
     * bounded.
     */
    @Test
    public void everySnapshotCanBeRestoredWhateverPairsArrive() {
        final PrintStream err = System.err;
        final PrintStream out = System.out;
        System.setErr(new PrintStream(new ByteArrayOutputStream()));
        System.setOut(new PrintStream(new ByteArrayOutputStream()));
        try {
            for (int seed = 0; seed < 2_000; seed++) {
                final Random r = new Random(seed);
                // every second one starts from a full snapshot that freed its log
                final Member m = new Member(seed / 5 % 2 == 0 ? FullImageFallback.Start.NOTHING
                        : FullImageFallback.Start.FULL);
                m.position = seed / 5 % 2 == 0 ? 0 : 1_000;
                long logStart = m.position;
                int fullImages = 0;
                for (int i = 0; i < 200; i++) {
                    if (r.nextInt(4) < seed % 5) {
                        m.witnessed = Math.max(m.witnessed, m.position - 100L * r.nextInt(3));
                    }
                    if (m.snapshot()) {
                        logStart = m.position;
                        fullImages++;
                    } else if (logStart > 0 && m.witnessed < logStart) {
                        throw new AssertionError("seed " + seed + ": the stub at " + m.position + " has no image: newest"
                                + " pair " + m.witnessed + ", log from " + logStart);
                    }
                    assertTrue("seed " + seed + ": log from " + Math.max(logStart, m.witnessed) + " at " + m.position,
                            m.position - Math.max(logStart, m.witnessed) <= 400);
                }
                assertTrue(seed % 5 != 0 || fullImages > 0);
            }
        } finally {
            System.setErr(err);
            System.setOut(out);
        }
    }
}
