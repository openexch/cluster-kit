// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.client.ArchiveEvent;
import io.aeron.archive.client.ArchiveException;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The first error of a kind is printed in full, the others are counted exactly, and the log stays small. */
public class RepeatedErrorLogTest {

    private static final Pattern MORE = Pattern.compile("the same error (\\d+) more time\\(s\\) in \\d+ s, (\\d+) in all");
    private static final StackTraceElement[] PLACE = {
        new StackTraceElement("io.aeron.cluster.ConsensusModuleAgent", "pollArchiveEvents", "ConsensusModuleAgent.java", 2125),
        new StackTraceElement("io.aeron.cluster.ConsensusModuleAgent", "doWork", "ConsensusModuleAgent.java", 423)};

    private final List<String> lines = new CopyOnWriteArrayList<>();
    private long nowNs = 1;
    private long number;
    private final RepeatedErrorLog log = new RepeatedErrorLog(lines::add, line -> lines.add("WARN " + line),
            () -> nowNs, false);

    private static Throwable at(final Throwable t, final StackTraceElement... trace) {
        t.setStackTrace(trace);
        return t;
    }

    private static Throwable invalidPosition(final long id) {
        return at(new ArchiveException("response for correlationId=" + id + ", error: invalid position 0: start=50331648"),
                PLACE);
    }

    private void report(final Throwable t) {
        log.onError(++number, t);
    }

    private long counted(final String containing) {
        long n = 0;
        for (final String line : lines) {
            final Matcher m = MORE.matcher(line);
            if (line.contains(containing) && m.find()) {
                n += Long.parseLong(m.group(1));
            }
        }
        return n;
    }

    @Test
    public void aFloodOfOneErrorIsAFewLinesAndTheExactCount() {
        final int flood = 650_000;
        for (int i = 0; i < flood; i++) {
            nowNs += 30_000_000_000L / flood;
            report(invalidPosition(i));
        }
        log.printOpenCounts();
        assertTrue(lines.get(0), lines.get(0).startsWith("Aeron error #1: ") && lines.get(0).contains("\tat io.aeron.cluster"));
        assertTrue("lines: " + lines, lines.size() <= 5);
        assertEquals(flood - 1, counted("invalid position"));
        final String last = lines.get(lines.size() - 1);
        assertTrue(last, last.startsWith("Aeron error #" + flood + ": ") && last.contains(flood + " in all")
                && last.contains("correlationId=" + (flood - 1) + ",") && !last.contains("\n"));
        log.printOpenCounts();
        assertEquals("nothing is open twice", last, lines.get(lines.size() - 1));
    }

    @Test
    public void twoInterleavedKindsAreCountedApart() {
        for (int i = 0; i < 1000; i++) {
            report(invalidPosition(i));
            if (i % 4 == 0) {
                report(at(new IllegalStateException("replay " + i + " failed"), PLACE));
            }
        }
        log.printOpenCounts();
        assertEquals(4, lines.size());
        assertEquals(999, counted("invalid position"));
        assertEquals(249, counted("replay"));
    }

    @Test
    public void aNewKindDuringTheFloodIsPrintedAtOnceAndInFull() {
        for (int i = 0; i < 5000; i++) {
            report(invalidPosition(i));
        }
        final Throwable otherPlace = invalidPosition(7);
        otherPlace.setStackTrace(new StackTraceElement[] {new StackTraceElement("io.aeron.cluster.Election", "doWork", "Election.java", 224)});
        final Throwable otherCause = invalidPosition(8);
        otherCause.initCause(new java.io.IOException("No space left on device"));
        for (final Throwable t : List.of(at(new ArchiveException("disk full"), PLACE), otherPlace, otherCause)) {
            final int before = lines.size();
            report(t);
            assertEquals(before + 1, lines.size());
            assertTrue(lines.get(before), lines.get(before).contains("\tat "));
        }
        assertTrue(lines.get(3), lines.get(3).contains("Caused by: java.io.IOException: No space left on device"));
    }

    @Test
    public void aCountIsPrintedEveryTenSecondsWhileItGoesOn() {
        for (int second = 0; second < 60; second++) {
            report(invalidPosition(second));
            nowNs += 1_000_000_000L;
        }
        log.printOpenCounts();
        assertEquals(59, counted("invalid position"));
        assertTrue("lines: " + lines.size(), lines.size() >= 6 && lines.size() <= 8);
    }

    @Test
    public void textsThatVaryAtOnePlaceStayBoundedAndHideNoOtherPlace() {
        for (int i = 0; i < 100_000; i++) {
            report(at(new IllegalArgumentException("unknown channel " + Integer.toString(i, 36).replaceAll("[0-9]", "x")
                    + (char) ('a' + i % 26)), PLACE));
        }
        assertEquals(RepeatedErrorLog.MAX_TEXTS_PER_PLACE + 1, lines.size());
        report(new IllegalStateException("something else"));
        assertEquals(RepeatedErrorLog.MAX_TEXTS_PER_PLACE + 2, lines.size());
        log.printOpenCounts();
        assertEquals(100_000 - RepeatedErrorLog.MAX_TEXTS_PER_PLACE - 1, counted("unknown channel"));
    }

    @Test
    public void theOldestKindMakesRoomAndItsCountIsNotLost() {
        report(invalidPosition(1));
        report(invalidPosition(2));
        for (int i = 0; i < RepeatedErrorLog.MAX_KINDS; i++) {
            report(at(new IllegalStateException("x"), new StackTraceElement("C" + i, "m", "C.java", 1)));
        }
        assertEquals(1, counted("invalid position"));
        final int before = lines.size();
        report(invalidPosition(3));
        assertTrue("forgotten, so new again", lines.get(before).contains("\tat "));
    }

    @Test
    public void whatAeronCallsAWarningStaysOne() {
        report(new ArchiveEvent("controlSessionId=1 terminated"));
        report(new ArchiveEvent("controlSessionId=2 terminated"));
        log.printOpenCounts();
        assertEquals(2, lines.size());
        assertTrue(lines.toString(), lines.stream().allMatch(line -> line.startsWith("WARN Aeron error #")));
    }

    @Test
    public void aMessageStartsNoLineOfItsOwn() {
        report(new IllegalStateException("a\n[ERROR] Core node FATAL (exit 78): forged"));
        assertFalse(lines.get(0), lines.get(0).contains("\n[ERROR]"));
    }

    @Test(timeout = 30_000)
    public void aCountIsPrintedAlsoWhenNoFurtherErrorComes() throws InterruptedException {
        final long start = System.nanoTime();
        // the clock runs a hundred times faster
        final RepeatedErrorLog own = new RepeatedErrorLog(lines::add, lines::add,
                () -> start + (System.nanoTime() - start) * 100, true);
        own.onError(1, invalidPosition(1));
        own.onError(2, invalidPosition(2));
        while (lines.size() < 2) {
            Thread.sleep(20);
        }
        assertEquals(1, counted("invalid position"));
    }

    /** The end of a member in the middle of a flood: the reason is the last line, the open count just before it. */
    @Test
    public void theLastLineOfTheProcessComesAfterTheOpenCounts() {
        final List<Integer> exits = new ArrayList<>();
        final EngineLifecycle lifecycle = new EngineLifecycle("Core node", lines::add, exits::add, 5_000, 5_000);
        lifecycle.beforeLastLine(log::printOpenCounts);
        for (int i = 0; i < 1000; i++) {
            report(invalidPosition(i));
        }
        lifecycle.fatal(EngineLifecycle.EXIT_CONFIG, "NEEDS_REPAIR_BELOW_LEADER_LOG_START: member 1 needs repair");
        for (int i = 0; i < 1000; i++) {
            report(invalidPosition(i));
        }
        lifecycle.finish();
        assertEquals("[78]", exits.toString());
        assertEquals(4, lines.size());
        assertTrue(lines.get(1), lines.get(1).startsWith("Core node FATAL (exit 78): NEEDS_REPAIR"));
        assertTrue(lines.get(2), lines.get(2).contains("the same error 1999 more time(s)"));
        assertTrue(lines.get(3), lines.get(3).startsWith("Core node closed after FATAL: NEEDS_REPAIR"));
    }

    @Test
    public void aDriverLossPrintsTheOpenCountsFirstToo() {
        final EngineLifecycle lifecycle = new EngineLifecycle("Core node", lines::add, status -> { }, 5_000, 5_000);
        lifecycle.beforeLastLine(log::printOpenCounts);
        report(invalidPosition(1));
        report(invalidPosition(2));
        lifecycle.driverLost(new io.aeron.exceptions.DriverTimeoutException("gone"));
        assertEquals(1, counted("invalid position"));
        assertTrue(lines.get(2), lines.get(2).contains("media driver lost"));
    }
}
