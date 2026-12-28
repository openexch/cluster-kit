// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.OffBoxWatermark.Evaluation;
import com.openexchange.cluster.OffBoxWatermark.Gauge;
import com.openexchange.cluster.OffBoxWatermark.Mode;
import com.openexchange.cluster.OffBoxWatermark.State;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The limit of the off-box hold without an archive: the setting and its refusals, the floor in every state of the
 * file, the 25 % alarm, and the life of a gap record (open, grow, close, a new one, a restart, a damaged file, a
 * disk that refuses the write, a purge the archive refuses).
 */
public class OffBoxHoldLimitTest {

    private static final long GENESIS = 17;
    private static final long LIMIT = 1_000_000;
    private static final long HOUR = OffBoxWatermark.REPEAT_MS;

    private final List<String> out = new ArrayList<>();
    private final List<String> err = new ArrayList<>();
    private File clusterDir;
    private OffBoxWatermark w;
    private long genesis = GENESIS;
    /** Where the member's log starts, as the archive would say it. */
    private long logStart;

    @Before
    public void setUp() throws Exception {
        clusterDir = Files.createTempDirectory("offbox-limit-").toFile();
        w = member();
    }

    @After
    public void tearDown() {
        org.agrona.IoUtil.delete(clusterDir, true);
    }

    /** A process of the member: a second call is the restart. */
    private OffBoxWatermark member() {
        return new OffBoxWatermark(clusterDir, "core", 0, () -> genesis, Mode.REQUIRED, 1L << 40, 1L << 40, LIMIT);
    }

    private void set(final long position) throws Exception {
        OffBoxWatermark.write(clusterDir, new OffBoxWatermark.Record("core", 0, GENESIS, position, -1, "", 1, 1,
            "archiver"));
    }

    /** One wake with a purge from {@code start} to {@code newStart}, as the pruner runs it. */
    private void purge(final long commit, final long start, final long newStart, final long nowMs) {
        logStart = start;
        final Evaluation e = wake(commit, nowMs);
        assertTrue("the bound allows it", newStart <= e.appliedFloor());
        w.beforePurge(e, start, newStart, nowMs, err::add);
        logStart = newStart;
        w.purged(e, nowMs, err::add);
    }

    private Evaluation wake(final long commit, final long nowMs) {
        final Evaluation e = w.evaluate(commit, nowMs);
        w.watch(e, logStart, nowMs, out::add, err::add);
        return e;
    }

    private long said(final String text) {
        return err.stream().filter(l -> l.contains(text)).count();
    }

    private List<OffBoxGaps.Gap> onDisk() {
        final OffBoxGaps.Read read = OffBoxGaps.read(clusterDir);
        assertNull(read.invalid());
        return read.gaps();
    }

    // ------------------------------------------------------------------ the mode before

    private List<String> startedWith(final Mode mode) {
        final List<String> said = new ArrayList<>();
        new OffBoxWatermark(clusterDir, "core", 0, () -> genesis, mode, 1L << 40, 1L << 40, LIMIT)
            .noteMode(said::add);
        return said;
    }

    @Test
    public void aHoldThatWasSwitchedOffBeforeTheStoreWasReachedIsSaidOnce() {
        assertEquals(List.of(), startedWith(Mode.OFF));
        assertEquals(List.of(), startedWith(Mode.REQUIRED));
        assertEquals("the store never wrote", null, OffBoxWatermark.offWithFileRefusal(Mode.OFF, clusterDir));
        final List<String> said = startedWith(Mode.OFF);
        assertEquals(1, said.size());
        assertTrue(said.get(0), said.get(0).contains("was required when this member last ran and is off now"));
        assertEquals("the next start is as before", List.of(), startedWith(Mode.OFF));
        startedWith(Mode.REQUIRED);
        assertEquals("report still evaluates", List.of(), startedWith(Mode.REPORT));
    }

    // ------------------------------------------------------------------ the setting

    @Test
    public void theSettingIsRequiredAndRefused() {
        final String env = "RETENTION_OFFBOX_MAX_HOLD_BYTES";
        for (final String unset : new String[] {null, ""}) {
            assertEquals(env + " (or -Dretention.offbox.max.hold.bytes) is required: a number in 65536..1099511627776",
                assertThrows(IllegalArgumentException.class,
                    () -> OffBoxWatermark.maxHoldBytesSetting(Mode.REQUIRED, unset, unset)).getMessage());
            for (final Mode mode : new Mode[] {Mode.OFF, Mode.REPORT}) {
                assertEquals(OffBoxWatermark.NO_MAX_HOLD, OffBoxWatermark.maxHoldBytesSetting(mode, unset, unset));
            }
        }
        for (final Mode mode : Mode.values()) {
            for (final String bad : new String[] {"4g", "0", "-1", "65535", "1099511627777", "1.5"}) {
                assertTrue(assertThrows(mode + " " + bad, IllegalArgumentException.class,
                    () -> OffBoxWatermark.maxHoldBytesSetting(mode, bad, null)).getMessage().startsWith(env));
            }
            assertEquals(4L << 30, OffBoxWatermark.maxHoldBytesSetting(mode, "4294967296", "65536"));
        }
        // below one log segment: refused at boot, where the segment is known
        assertEquals(env + " 67108863 is below one log segment (67108864 bytes)",
            OffBoxWatermark.maxHoldRefusal(67_108_863, 64 << 20));
        assertNull(OffBoxWatermark.maxHoldRefusal(64 << 20, 64 << 20));
        assertNull(OffBoxWatermark.maxHoldRefusal(OffBoxWatermark.NO_MAX_HOLD, 64 << 20));
        assertTrue(OffBoxWatermark.maxHoldRefusal(1 << 20, 0).contains("segment length"));
        // no way around it in code: required has no "no limit"
        assertThrows(IllegalArgumentException.class, () -> new OffBoxWatermark(clusterDir, "core", 0, () -> GENESIS,
            Mode.REQUIRED, 1, 1, OffBoxWatermark.NO_MAX_HOLD));
        assertThrows(IllegalArgumentException.class, () -> OffBoxWatermark.evaluate(Mode.REQUIRED,
            OffBoxWatermark.read(clusterDir), "core", 0, GENESIS, 1, OffBoxWatermark.NO_MAX_HOLD));
    }

    @Test
    public void theBootCheckRefusesAMissingAndATooShortLimit() {
        if (System.getenv(OffBoxWatermark.MODE_ENV) != null) {
            return; // the environment wins over the property
        }
        final String mode = System.getProperty(OffBoxWatermark.MODE_PROP);
        System.setProperty(OffBoxWatermark.MODE_PROP, "required");
        try {
            assertTrue(assertThrows(IllegalArgumentException.class, SnapshotLogPruner::checkSettings).getMessage()
                .contains("RETENTION_OFFBOX_MAX_HOLD_BYTES"));
            System.setProperty(OffBoxWatermark.MAX_HOLD_BYTES_PROP, "1048576");
            SnapshotLogPruner.checkSettings();
            OffBoxWatermark.checkBoot(clusterDir, 1 << 20);
            assertTrue(assertThrows(IllegalArgumentException.class,
                () -> OffBoxWatermark.checkBoot(clusterDir, 64 << 20)).getMessage().contains("below one log segment"));
        } finally {
            System.clearProperty(OffBoxWatermark.MAX_HOLD_BYTES_PROP);
            if (mode == null) {
                System.clearProperty(OffBoxWatermark.MODE_PROP);
            } else {
                System.setProperty(OffBoxWatermark.MODE_PROP, mode);
            }
        }
    }

    // ------------------------------------------------------------------ the floor

    /** Whatever the file says, the hold ends LIMIT bytes behind the commit position, and not a byte earlier. */
    @Test
    public void theLimitBoundsEveryState() throws Exception {
        final long commit = 5_000_000;
        assertLimited(State.ABSENT, commit, GENESIS);
        Files.createDirectories(OffBoxWatermark.file(clusterDir).getParent());
        Files.writeString(OffBoxWatermark.file(clusterDir), "garbage");
        assertLimited(State.INVALID, commit, GENESIS);
        set(4096);
        assertLimited(State.UNBOUND, commit, 0);
        assertLimited(State.FOREIGN, commit, GENESIS + 1);
        assertLimited(State.VALID, commit, GENESIS);
        set(commit + 1);
        assertLimited(State.AHEAD, commit, GENESIS);

        // a watermark above the limit decides
        set(commit - LIMIT + 1);
        assertEquals(commit - LIMIT + 1, evaluate(Mode.REQUIRED, commit, GENESIS).appliedFloor());
        assertFalse(evaluate(Mode.REQUIRED, commit, GENESIS).limited());
        // an unreadable commit position is no reason to purge
        assertEquals(0, evaluate(Mode.REQUIRED, -1, GENESIS).appliedFloor());
        // report works it out and applies nothing
        set(4096);
        assertEquals(commit - LIMIT, evaluate(Mode.REPORT, commit, GENESIS).boundedFloor());
        assertEquals(OffBoxWatermark.NO_CONSTRAINT, evaluate(Mode.REPORT, commit, GENESIS).appliedFloor());
    }

    private Evaluation evaluate(final Mode mode, final long commit, final long genesis) {
        return OffBoxWatermark.evaluate(mode, OffBoxWatermark.read(clusterDir), "core", 0, genesis, commit, LIMIT);
    }

    private void assertLimited(final State state, final long commit, final long genesis) {
        final Evaluation e = evaluate(Mode.REQUIRED, commit, genesis);
        assertEquals(state, e.state);
        assertTrue(state + " " + e, e.limited());
        assertEquals(state.name(), commit - LIMIT, e.appliedFloor());
        final Evaluation below = evaluate(Mode.REQUIRED, state == State.AHEAD ? commit : LIMIT, genesis);
        if (state != State.AHEAD) {
            assertFalse(state + " " + below, below.limited());
            assertEquals(state == State.VALID ? 4096 : 0, below.appliedFloor());
        }
    }

    // ------------------------------------------------------------------ the alarm

    @Test
    public void aQuarterOfTheHoldIsSaidOnceAndThenHourly() throws Exception {
        set(2_000_000);
        wake(2_000_000 + LIMIT / 4 - 1, 0);
        assertEquals(0, said("WARNING"));
        for (int i = 0; i < 10; i++) {
            wake(2_000_000 + LIMIT / 4 + i, 5_000 * i);
        }
        assertEquals(err.toString(), 1, said("WARNING: the off-box copy is 250000 bytes behind"));
        wake(2_600_000, HOUR);
        assertEquals(2, said("WARNING"));
        set(2_600_000); // caught up, and behind again
        wake(2_600_001, HOUR + 1);
        wake(3_000_000, HOUR + 2);
        assertEquals("a second outage is said at once", 3, said("WARNING"));
        assertEquals(400_000, Gauge.BEHIND_BYTES.read(w));
        assertEquals(LIMIT, Gauge.MAX_HOLD_BYTES.read(w));
        // a member that catches up after a restart is not a copy that is behind; a file that is gone is said
        w = member();
        wake(2_500_000, HOUR + 3);
        assertEquals(State.AHEAD, w.state());
        assertEquals(3, said("WARNING"));
        assertEquals(-1, Gauge.BEHIND_BYTES.read(w));
        Files.delete(OffBoxWatermark.file(clusterDir));
        wake(3_000_000, HOUR + 4);
        assertEquals(1, said("WARNING: where the off-box copy ends is not known (watermark ABSENT)"));
        assertTrue("nothing was purged past the copy", onDisk().isEmpty());
        assertFalse(Files.exists(OffBoxGaps.file(clusterDir)));
    }

    /** The log on disk past the limit: from four segments on, once an hour, and at once when the cause changes. */
    @Test
    public void aLogPastTheLimitIsAnAlarm() throws Exception {
        set(2_000_000);
        final OffBoxWatermark.Held snapshot = new OffBoxWatermark.Held("snapshot", "the snapshot at 5");
        final OffBoxWatermark.Held replay = new OffBoxWatermark.Held("replay", "a replay sessionId=9");
        final Evaluation e = w.evaluate(2_000_000, 0);
        assertNull(w.logOnDisk(e, 999_600, 100, snapshot, 0, err::add));
        assertEquals(1_000_400, Gauge.LOG_BYTES.read(w));
        for (int i = 0; i < 5; i++) {
            assertTrue(w.logOnDisk(e, 999_599, 100, snapshot, i, err::add).contains("held by the snapshot at 5"));
        }
        assertEquals(err.toString(), 1, said("CRITICAL: the log on disk is past the limit"));
        assertTrue(w.logOnDisk(e, 999_599, 100, replay, 6, err::add).contains("sessionId=9"));
        assertEquals(2, said("CRITICAL: the log on disk is past the limit"));
        w.logOnDisk(e, 999_599, 100, replay, 6 + HOUR, err::add);
        assertEquals(3, said("CRITICAL: the log on disk is past the limit"));
        assertNull("not known", w.logOnDisk(e, -1, 100, replay, 7 + HOUR, err::add));
        assertEquals(-1, Gauge.LOG_BYTES.read(w));
        // the gauge is there in every mode, the alarm only where the limit is applied
        w = new OffBoxWatermark(clusterDir, "core", 0, () -> GENESIS, Mode.REPORT, 1L << 40, 1L << 40, LIMIT);
        assertNull(w.logOnDisk(w.evaluate(2_000_000, 0), 0, 100, snapshot, 0, err::add));
        assertEquals(2_000_000, Gauge.LOG_BYTES.read(w));
        assertEquals(3, said("CRITICAL: the log on disk is past the limit"));
    }

    // ------------------------------------------------------------------ the gaps

    @Test
    public void aGapOpensGrowsClosesAndTheNextOneIsNew() throws Exception {
        set(300_000);
        purge(1_200_000, 0, 262_144, 10); // below the off-box position: no gap
        assertTrue(w.gaps().isEmpty());
        assertNull(w.gapProblem());

        purge(1_400_000, 262_144, 393_216, 20);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 300_000, 393_216, 20, 20, -1)), onDisk());
        assertEquals(1, said("CRITICAL: GAP"));
        purge(1_500_000, 393_216, 458_752, 30);
        purge(1_600_000, 458_752, 524_288, 40);
        assertEquals("one gap that grows", List.of(new OffBoxGaps.Gap(GENESIS, 300_000, 524_288, 20, 40, -1)),
            onDisk());
        assertEquals("said once", 1, said("CRITICAL: GAP"));
        purge(1_700_000, 524_288, 655_360, 20 + HOUR);
        assertEquals("and again after an hour", 2, said("CRITICAL: GAP"));
        assertTrue(w.gapProblem(), w.gapProblem().contains("[300000, 655360)"));
        assertEquals(1, Gauge.GAPS.read(w));
        assertEquals(1, Gauge.GAP_OPEN.read(w));
        assertEquals(300_000, Gauge.GAP_FROM_BYTES.read(w));
        assertEquals(655_360, Gauge.GAP_TO_BYTES.read(w));

        // a restart: the same gap, still open, and it still grows
        w = member();
        assertEquals(1, Gauge.GAP_OPEN.read(w));
        purge(1_800_000, 655_360, 786_432, HOUR + 100);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 300_000, 786_432, 20, HOUR + 100, -1)), onDisk());

        // the copy moves but not past the gap: open; then past it: closed, and the hold is the watermark's again
        set(700_000);
        wake(1_800_000, HOUR + 200);
        assertEquals(1, Gauge.GAP_OPEN.read(w));
        set(1_700_000);
        assertEquals(1_700_000, wake(1_800_000, HOUR + 300).appliedFloor());
        final OffBoxGaps.Gap first = new OffBoxGaps.Gap(GENESIS, 300_000, 786_432, 20, HOUR + 100, HOUR + 300);
        assertEquals(List.of(first), onDisk());
        assertNull(w.gapProblem());
        purge(2_600_000, 786_432, 1_638_400, HOUR + 400);
        assertEquals("the store is back: no second gap", List.of(first), onDisk());

        // away again past the limit, after another restart, with the file lost: a new gap from the log's start
        w = member();
        Files.delete(OffBoxWatermark.file(clusterDir));
        err.clear();
        purge(3_000_000, 1_638_400, 1_966_080, HOUR + 500);
        assertEquals(List.of(first, new OffBoxGaps.Gap(GENESIS, 1_638_400, 1_966_080, HOUR + 500, HOUR + 500, -1)),
            onDisk());
        assertEquals("a new gap is said at once", 1, said("CRITICAL: GAP"));
        assertEquals(2, Gauge.GAPS.read(w));

        final ByteArrayOutputStream shown = new ByteArrayOutputStream();
        assertEquals(0, OffBoxWatermarkTool.run(new String[] {"gaps", "--cluster-dir", clusterDir.getPath()},
            new PrintStream(shown), new PrintStream(shown), () -> 1));
        assertEquals(Files.readString(OffBoxGaps.file(clusterDir)), shown.toString());
    }

    private void release(final long position) {
        PrunerSeams.tool("release", "--cluster-dir", clusterDir.getPath(), "--genesis-id", String.valueOf(genesis),
            "--up-to-log-position-bytes", String.valueOf(position), "--reason", "test");
    }

    /** A release raises the floor and copies nothing: what goes under it is a gap like any other. */
    @Test
    public void whatGoesUnderAReleaseIsAGap() throws Exception {
        set(300_000);
        release(900_000);
        purge(1_000_000, 0, 851_968, 10);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 300_000, 851_968, 10, 10, -1)), onDisk());
        assertEquals(err.toString(), 1, said("released by an operator up to 900000"));
        assertEquals("behind the copy, not behind the release", 700_000, Gauge.BEHIND_BYTES.read(w));
    }

    /** A purge under a release grows an open gap, and the copy has to pass all of it to close it. */
    @Test
    public void aGapThatGrewUnderAReleaseClosesOnlyWhenTheCopyIsPastAllOfIt() throws Exception {
        set(300_000);
        purge(1_400_000, 0, 393_216, 10);
        release(1_300_000);
        purge(1_400_000, 393_216, 1_245_184, 20);
        final OffBoxGaps.Gap all = new OffBoxGaps.Gap(GENESIS, 300_000, 1_245_184, 10, 20, -1);
        assertEquals(List.of(all), onDisk());
        for (final long copied : new long[] {500_000, 1_245_183}) {
            set(copied);
            wake(1_400_000, 30);
            assertEquals("copied to " + copied, List.of(all), onDisk());
        }
        set(1_245_184);
        wake(1_400_000, 40);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 300_000, 1_245_184, 10, 20, 40)), onDisk());
        assertNull(w.gapProblem());
    }

    /** The store lost data and the copied position goes down, below where the log starts: a gap, with no purge. */
    @Test
    public void aCopiedPositionLoweredBelowTheLogIsAGap() throws Exception {
        set(1_500_000);
        purge(1_600_000, 0, 1_441_792, 10);
        assertTrue(w.gaps().isEmpty());
        PrunerSeams.tool("set", "--cluster-dir", clusterDir.getPath(), "--engine", "core", "--cluster-id", "0",
            "--genesis-id", "17", "--log-position-bytes", "200000", "--source", "t", "--allow-lower");
        wake(1_600_000, 20);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 200_000, 1_441_792, 20, 20, -1)), onDisk());
        assertEquals(1, said("CRITICAL: GAP"));
        wake(1_600_000, 30);
        assertEquals("said once", 1, said("CRITICAL: GAP"));
        assertEquals("and not written again", 20, onDisk().get(0).extendedAtMs());
    }

    /** Under report the log is purged past the copy; the first wake under required finds what is missing. */
    @Test
    public void whatReportPurgedIsAGapOnceTheHoldIsRequired() throws Exception {
        set(300_000);
        w = new OffBoxWatermark(clusterDir, "core", 0, () -> GENESIS, Mode.REPORT, 1L << 40, 1L << 40, LIMIT);
        purge(1_000_000, 0, 917_504, 10);
        assertTrue(onDisk().isEmpty());
        w = member();
        logStart = -1; // the archive has not answered yet: nothing is judged
        wake(1_000_000, 20);
        assertTrue(onDisk().isEmpty());
        logStart = 917_504;
        wake(1_000_000, 30);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 300_000, 917_504, 30, 30, -1)), onDisk());
    }

    /** An open gap of another genesis, or of one that was not known, never takes in a new one. */
    @Test
    public void aGapOfAnotherOrNoGenesisNeverGrows() throws Exception {
        set(300_000);
        purge(1_400_000, 0, 393_216, 10);
        final OffBoxGaps.Gap own = onDisk().get(0);
        genesis = 0; // the member has not read its genesis yet
        w = member();
        purge(1_500_000, 393_216, 458_752, 20);
        final OffBoxGaps.Gap unknown = new OffBoxGaps.Gap(0, 393_216, 458_752, 20, 20, -1);
        assertEquals(List.of(own, unknown), onDisk());
        assertEquals(1, Gauge.GAP_OPEN.read(w));
        assertEquals("the purge is said", 2, said("CRITICAL: GAP"));
        genesis = 18; // another genesis altogether: neither gap is its own, open or not
        w = member();
        assertEquals(0, Gauge.GAP_OPEN.read(w));
        purge(1_600_000, 458_752, 524_288, 30);
        assertEquals(List.of(own, unknown, new OffBoxGaps.Gap(18, 458_752, 524_288, 30, 30, -1)), onDisk());
        genesis = GENESIS; // and the first one is still the one that grows and closes for its own
        w = member();
        wake(1_600_000, 40);
        assertEquals(new OffBoxGaps.Gap(GENESIS, 300_000, 524_288, 10, 40, -1), onDisk().get(0));
        assertEquals(3, onDisk().size());
    }

    @Test
    public void aRefusedPurgeLeavesNoGap() throws Exception {
        set(300_000);
        final Evaluation e = wake(1_500_000, 10);
        w.beforePurge(e, 262_144, 458_752, 10, err::add);
        assertEquals("written before the purge", 1, onDisk().size());
        w.purgeRefused(10, err::add);
        assertTrue(onDisk().isEmpty());
        assertEquals(0, Gauge.GAPS.read(w));
        assertEquals("nothing is said about a gap that is none", 0, said("GAP"));
        purge(1_500_000, 262_144, 458_752, 20);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 300_000, 458_752, 20, 20, -1)), onDisk());
        assertEquals(1, said("GAP"));
    }

    /** A disk that refuses the record does not stop the purge; the record is kept and written when it can be. */
    @Test
    public void aRecordThatCannotBeWrittenIsKeptAndWrittenLater() throws Exception {
        final Path blocker = OffBoxGaps.file(clusterDir).resolveSibling(OffBoxGaps.FILE_NAME + ".tmp");
        Files.createDirectories(blocker); // the temp file cannot be opened
        purge(1_500_000, 0, 458_752, 10);
        purge(1_600_000, 458_752, 524_288, 20);
        assertTrue(onDisk().isEmpty());
        assertEquals(err.toString(), 1, said("could not be written"));
        assertEquals(1, said("CRITICAL: GAP"));
        assertTrue(w.gapProblem(), w.gapProblem().contains("could not be written"));
        Files.delete(blocker);
        wake(1_600_000, 30);
        assertEquals(List.of(new OffBoxGaps.Gap(GENESIS, 0, 524_288, 10, 20, -1)), onDisk());
        assertFalse(w.gapProblem(), w.gapProblem().contains("could not be written"));
    }

    @Test
    public void aDamagedRecordIsSetAsideAndSaid() throws Exception {
        purge(1_500_000, 0, 458_752, 10);
        final Path file = OffBoxGaps.file(clusterDir);
        final String damaged = Files.readString(file).replace("to_bytes=458752", "to_bytes=458753");
        Files.writeString(file, damaged);
        w = member();
        wake(1_500_000, 20);
        assertEquals(err.toString(), 1, said("the off-box gap record was invalid (sha256 does not match"));
        assertEquals(damaged, Files.readString(file.resolveSibling(OffBoxGaps.FILE_NAME + ".invalid-20")));
        assertTrue(onDisk().isEmpty());
    }

    /** An operator who removes a damaged record before the member has set it aside does not stop the next records. */
    @Test
    public void aDamagedRecordRemovedByHandDoesNotBlockTheNextOne() throws Exception {
        Files.createDirectories(OffBoxGaps.file(clusterDir).getParent());
        Files.writeString(OffBoxGaps.file(clusterDir), "x");
        w = member();
        Files.delete(OffBoxGaps.file(clusterDir));
        purge(1_400_000, 0, 393_216, 10);
        final List<OffBoxGaps.Gap> gap = List.of(new OffBoxGaps.Gap(GENESIS, 0, 393_216, 10, 10, -1));
        assertEquals(gap, onDisk());
        assertEquals(err.toString(), 1, said("the file has been removed since"));
        assertEquals("known after a restart", gap, member().gaps());
    }

    /** A genesis id is any positive long: one of 19 digits is read back, one digit more is not a number here. */
    @Test
    public void aGenesisIdOfNineteenDigitsIsReadBack() throws Exception {
        for (final long id : new long[] {1_764_000_000_000_000_000L, Long.MAX_VALUE}) {
            final List<OffBoxGaps.Gap> gap = List.of(new OffBoxGaps.Gap(id, 300_000, 393_216, 1, 1, -1));
            OffBoxGaps.write(clusterDir, gap);
            assertEquals(gap, onDisk());
        }
        for (final String bad : new String[] {"9223372036854775808", "017", "+17", "-17", ""}) {
            Files.write(OffBoxGaps.file(clusterDir), ArchiveKvFile.seal(List.of("format=offbox-gaps/1",
                "gap=genesis_id=" + bad + " from_bytes=1 to_bytes=2 opened_at_epoch_ms=1 extended_at_epoch_ms=1"
                    + " closed_at_epoch_ms=-1")));
            assertTrue(bad, OffBoxGaps.read(clusterDir).invalid().contains("is not a gap"));
        }
    }
}
