// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.OffBoxGaps;
import com.openexchange.cluster.OffBoxWatermark;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import com.openexchange.cluster.TestSettings;
import com.openexchange.cluster.testkit.RecordedLogFixture;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static com.openexchange.cluster.shadow.ShadowRig.nc;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The limit of the off-box hold over a real archive: the real {@link SnapshotLogPruner} thread, a cluster log that is
 * recorded while it grows, a snapshot at every step, 64 KiB segments and a hold of four of them. The disk use is read
 * from the archive (the log's start) and never from the pruner.
 */
public class BoundedOffBoxHoldTest {

    private static final int SEGMENT = FloorRig.SEGMENT;
    private static final long LIMIT = 4L * SEGMENT;
    private static final long STEP = 100_000;
    /** The hold, the segment a purge cannot cut, and what one step adds before its pass. */
    private static final long DISK_BOUND = LIMIT + SEGMENT + STEP + 2_048;
    private static final long GENESIS = 17;
    private static final long POLL_MS = 50;
    private static final long RECHECK_MAX_MS = 200;

    @After
    public void tearDown() {
        PrunerSeams.holdLimitOff(false);
    }

    private static SnapshotLogPruner pruner(final RecordedLogFixture fixture, final File clusterDir,
                                            final AtomicBoolean requestPass) {
        return new SnapshotLogPruner(clusterDir, new AeronArchive.Context()
                .aeronDirectoryName(fixture.aeronDirectoryName())
                .controlRequestChannel("aeron:ipc")
                .controlResponseChannel("aeron:ipc"),
                0, () -> true).wake(() -> requestPass.getAndSet(false));
    }

    private static OffBoxWatermark watermark(final File clusterDir, final long limit) {
        return new OffBoxWatermark(clusterDir, "core", 0, () -> GENESIS, OffBoxWatermark.Mode.REQUIRED,
                TestSettings.RETENTION_OFFBOX_ALARM_BYTES, TestSettings.RETENTION_OFFBOX_STALE_MS, limit);
    }

    private static void await(final BooleanSupplier done, final String what) throws InterruptedException {
        final long deadline = System.nanoTime() + 20_000_000_000L;
        while (!done.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }

    /** A member whose log grows. */
    private static final class Member implements AutoCloseable {
        final ShadowRig rig;
        final File clusterDir;
        final RecordedLogFixture.RawRecording log;
        final long cmSnapshot;
        final long serviceSnapshot;
        final AtomicBoolean requestPass = new AtomicBoolean();
        private final UnsafeBuffer chunk = new UnsafeBuffer(new byte[992]);
        volatile long commit;
        SnapshotLogPruner pruner;

        Member() throws Exception {
            final String key = "aeron.archive.segment.file.length";
            final String before = System.getProperty(key);
            System.setProperty(key, String.valueOf(SEGMENT));
            try {
                rig = new ShadowRig();
            } finally {
                if (before == null) {
                    System.clearProperty(key);
                } else {
                    System.setProperty(key, before);
                }
            }
            clusterDir = Files.createTempDirectory("kit-bounded-hold-").toFile();
            log = rig.fixture.record("aeron:ipc?term-length=64k", 4242);
            cmSnapshot = small(4243);
            serviceSnapshot = small(4244);
            try (RecordingLog rl = new RecordingLog(clusterDir, true)) {
                rl.appendTerm(log.recordingId(), 0, 0, 0);
            }
            boot();
        }

        private long small(final int streamId) {
            final RecordedLogFixture.RawRecording r = rig.fixture.record("aeron:ipc?term-length=64k", streamId);
            r.offer(chunk, 0, 64);
            r.stopRecording();
            return r.recordingId();
        }

        /** Starts the member's pruner; again after {@link #stop} is a restart. */
        void boot() {
            pruner = PrunerSeams.offBox(pruner(rig.fixture, clusterDir, requestPass), watermark(clusterDir, LIMIT),
                    () -> commit, POLL_MS, RECHECK_MAX_MS, false);
            pruner.start();
        }

        void stop() {
            PrunerSeams.stopped(pruner);
        }

        /** The log grows by {@link #STEP}, a snapshot is taken at its end, a purge pass runs. */
        void grow() throws InterruptedException {
            final long target = log.publication().position() + STEP;
            while (log.publication().position() < target) {
                log.offer(chunk, 0, chunk.capacity());
            }
            final long position = log.publication().position();
            await(() -> rig.fixture.aeron().countersReader().getCounterValue(log.counterId()) >= position,
                    "the log to be recorded");
            try (RecordingLog rl = new RecordingLog(clusterDir, false)) {
                rl.appendSnapshot(cmSnapshot, 0, 0, position, 0, ConsensusModule.Configuration.SERVICE_ID);
                rl.appendSnapshot(serviceSnapshot, 0, 0, position, 0, 0);
            }
            commit = position;
            final long passes = pruner.prunesRun();
            requestPass.set(true);
            await(() -> !requestPass.get() && pruner.prunesRun() > passes, "a purge pass");
        }

        void grow(final int steps, final Consumer<Member> afterEach) throws InterruptedException {
            for (int i = 0; i < steps; i++) {
                grow();
                afterEach.accept(this);
            }
        }

        long logStart() {
            final long[] start = {-1};
            rig.archive().listRecording(log.recordingId(), (a, b, c, d, e, startPosition, g, h, i, j, k, l, m, n, o,
                    p) -> start[0] = startPosition);
            return start[0];
        }

        void assertDiskBounded() {
            final long held = commit - logStart();
            if (held > DISK_BOUND) {
                throw new AssertionError("the log grew without end: " + held + " bytes held at commit position "
                        + commit + ", the bound is " + DISK_BOUND);
            }
        }

        void copiedTo(final long position) {
            PrunerSeams.tool("set", "--cluster-dir", clusterDir.getAbsolutePath(), "--engine", "core", "--cluster-id",
                    "0", "--genesis-id", String.valueOf(GENESIS), "--log-position-bytes", String.valueOf(position),
                    "--source", "test");
        }

        List<OffBoxGaps.Gap> gaps() {
            final OffBoxGaps.Read read = OffBoxGaps.read(clusterDir);
            assertNull(read.invalid());
            return read.gaps();
        }

        @Override
        public void close() {
            PrunerSeams.stopped(pruner);
            rig.close();
            IoUtil.delete(clusterDir, true);
        }
    }

    @Test
    public void aStoreThatIsAwayCostsAGapAndNeverTheDisk() throws Exception {
        try (Member m = new Member()) {
            // the store is there: the log is held at the copy
            m.grow(2, x -> { });
            final long x1 = m.commit - 10_000;
            m.copiedTo(x1);
            m.grow();
            assertEquals(x1 - x1 % SEGMENT, m.logStart());

            // it goes away: held without a loss up to the limit
            while (m.commit + STEP + 2_048 - LIMIT < x1) {
                m.grow();
                assertTrue("held while the limit is not reached", m.logStart() <= x1);
                assertTrue(m.gaps().isEmpty());
            }
            // past the limit: the member keeps running, the disk stays bounded, one gap grows
            m.grow(12, Member::assertDiskBounded);
            assertEquals(1, m.gaps().size());
            OffBoxGaps.Gap gap = m.gaps().get(0);
            assertTrue(gap.open());
            assertEquals(x1, gap.fromBytes());
            assertEquals("the record is what is gone", m.logStart(), gap.toBytes());
            assertTrue(m.pruner.lastError(), m.pruner.lastError().contains("off-box gap [" + x1));

            // a restart in the middle: the same gap
            m.stop();
            m.boot();
            m.grow(5, Member::assertDiskBounded);
            assertEquals(1, m.gaps().size());
            assertEquals(gap.openedAtMs(), m.gaps().get(0).openedAtMs());
            assertEquals(m.logStart(), m.gaps().get(0).toBytes());

            // the store is back and past the gap: closed by itself, held at the copy again, no second gap
            m.copiedTo(m.commit);
            await(() -> !m.gaps().get(0).open(), "the gap to close");
            gap = m.gaps().get(0);
            await(() -> m.pruner.lastError() == null, "the error to clear");
            for (int i = 0; i < 6; i++) {
                final long copied = m.commit;
                m.grow();
                assertTrue("never past the copy", m.logStart() <= copied);
                m.copiedTo(m.commit);
            }
            assertEquals(List.of(gap), m.gaps());

            // away once more: the hold started again, and its end is a gap of its own
            final long x2 = m.commit;
            m.grow();
            assertTrue("held again", m.logStart() <= x2);
            assertEquals(1, m.gaps().size());
            m.grow(6, Member::assertDiskBounded);
            assertEquals(2, m.gaps().size());
            assertEquals(gap, m.gaps().get(0));
            assertEquals(x2, m.gaps().get(1).fromBytes());
        }
        ShadowRig.green("bounded hold: one gap per outage, disk bounded, over a restart");
    }

    /** No watermark file at all: bounded as well, and the limit follows the log between snapshots by the re-check. */
    @Test
    public void aMissingWatermarkIsBoundedToo() throws Exception {
        try (Member m = new Member()) {
            m.grow(12, Member::assertDiskBounded);
            assertEquals(1, m.gaps().size());
            assertEquals(0, m.gaps().get(0).fromBytes());
            final long start = m.logStart();
            final long passes = m.pruner.prunesRun();
            m.commit += SEGMENT / 4;
            Thread.sleep(4 * RECHECK_MAX_MS);
            assertEquals("less than a segment: no pass", passes, m.pruner.prunesRun());
            m.commit += SEGMENT;
            await(() -> m.logStart() > start, "the re-check to purge a segment without a snapshot");
        }
        nc("the hold has no limit", "the log grew without end", () -> {
            PrunerSeams.holdLimitOff(true);
            try (Member m = new Member()) {
                m.grow(12, Member::assertDiskBounded);
            } catch (final AssertionError red) {
                throw red;
            } catch (final Exception e) {
                throw new IllegalStateException(e);
            } finally {
                PrunerSeams.holdLimitOff(false);
            }
        });
    }

    // ------------------------------------------------------------------ the other floors, past the limit

    /**
     * One pass over {@link FloorRig}'s log with the limit far above everything; returns the log's start after it.
     * The log is then far past the limit, and the alarm has to name what holds it.
     */
    private static long startAfterAPass(final FloorRig rig, final String heldBy,
                                        final Consumer<SnapshotLogPruner> wire) throws Exception {
        final AtomicBoolean request = new AtomicBoolean();
        final SnapshotLogPruner p = pruner(rig.rig.fixture, rig.clusterDir, request);
        wire.accept(p);
        final OffBoxWatermark offBox = watermark(rig.clusterDir, SEGMENT);
        PrunerSeams.offBox(p, offBox, () -> FloorRig.LOG_BYTES, POLL_MS, RECHECK_MAX_MS, false);
        p.start();
        try {
            for (int i = 0; i < 3; i++) {
                final long before = p.prunesRun();
                request.set(true);
                await(() -> p.prunesRun() > before, "a purge pass");
            }
            await(() -> String.valueOf(p.lastError()).contains("past the limit of the hold")
                    && p.lastError().contains("held by " + heldBy), heldBy + " in the alarm: " + p.lastError());
        } finally {
            PrunerSeams.stopped(p);
        }
        final long start = rig.logStart();
        final List<OffBoxGaps.Gap> gaps = OffBoxGaps.read(rig.clusterDir).gaps();
        assertEquals("a gap is what was purged and nothing more", start == 0 ? List.of() : List.of(start),
                gaps.stream().map(OffBoxGaps.Gap::toBytes).toList());
        return start;
    }

    private static long base(final long position) {
        return position - position % SEGMENT;
    }

    @Test
    public void everyOtherFloorHoldsPastTheLimit() throws Exception {
        assertTrue(FloorRig.LOG_BYTES - SEGMENT > FloorRig.P_CM); // the limit alone would allow more than any of these
        try (FloorRig rig = new FloorRig()) {
            assertEquals("a stub with no shadow: the shadow floor holds everything", 0,
                    startAfterAPass(rig, "this member's own floor at 0",
                            p -> p.watermark(rig.floor())));
            assertEquals("a member that was never heard from: the retention floor holds everything", 0,
                    startAfterAPass(rig, "the retention floor at 0",
                            p -> PrunerSeams.leaderOfALaggingMember(p, FloorRig.LOG_BYTES, 200_000,
                            false)));
            assertEquals("a member that lags: the retention floor", base(200_000),
                    startAfterAPass(rig, "the retention floor at 200000",
                            p -> PrunerSeams.leaderOfALaggingMember(p, FloorRig.LOG_BYTES, 200_000,
                            true)));
            assertEquals("this node's own floor", base(400_000),
                    startAfterAPass(rig, "this member's own floor at 400000",
                            p -> p.watermark(() -> 400_000)));
            assertEquals("this node's newest snapshot", base(FloorRig.P_CM),
                    startAfterAPass(rig, "this member's newest snapshot at 800000", p -> { }));
        }
    }

    /**
     * A replay that stands behind an open gap: the log grows past the limit. The gauge says so from the real start of
     * the log, and the alarm names the replay, beside the gap and on every wake, until the replay is closed.
     */
    @Test
    public void aStandingReplayIsAnAlarmThatNamesIt() throws Exception {
        try (Member m = new Member()) {
            m.copiedTo(50_000);
            m.grow(8, Member::assertDiskBounded);
            m.stop();
            final OffBoxWatermark w = watermark(m.clusterDir, LIMIT);
            m.pruner = PrunerSeams.offBox(pruner(m.rig.fixture, m.clusterDir, m.requestPass), w, () -> m.commit,
                    POLL_MS, RECHECK_MAX_MS, false);
            m.pruner.start();
            final long start = m.logStart();
            final Subscription reader = m.rig.archive().replay(m.log.recordingId(), start, Long.MAX_VALUE,
                    "aeron:ipc", 7071);
            await(() -> reader.imageCount() == 1, "the replay to start");
            final String replay = "sessionId=" + reader.imageAtIndex(0).sessionId();
            m.grow(10, x -> { });
            // nobody reads the image: the replay fills its buffer, one term or two, and stands there
            assertTrue("the replay holds it", m.logStart() <= start + 2 * SEGMENT);
            await(() -> OffBoxWatermark.Gauge.LOG_BYTES.read(w) == m.commit - m.logStart(), "the gauge");
            await(() -> String.valueOf(m.pruner.lastError()).contains("past the limit of the hold"), "the alarm");
            for (int i = 0; i < 100; i++) {
                final String e = m.pruner.healthProblem();
                assertTrue(e, e.contains("off-box gap [50000, ") && e.contains("held by a standing replay")
                        && e.contains(replay));
                Thread.sleep(10);
            }
            reader.close();
            await(() -> m.commit - m.logStart() <= DISK_BOUND, "the purge once the replay is closed");
            await(() -> !m.pruner.lastError().contains("past the limit") && !m.pruner.lastError().contains("replay"),
                    "the alarm to clear");
            assertTrue(m.pruner.lastError(), m.pruner.lastError().contains("off-box gap [50000, "));
        }
    }

    /** Stopped while it writes the record of a gap: the purge the record is for is not asked for. */
    @Test
    public void aStopDuringTheRecordStopsThePurge() throws Exception {
        try (Member m = new Member()) {
            m.stop();
            final SnapshotLogPruner[] p = new SnapshotLogPruner[1];
            final AtomicBoolean armed = new AtomicBoolean();
            final OffBoxWatermark w = new OffBoxWatermark(m.clusterDir, "core", 0, () -> {
                if (armed.get() && StackWalker.getInstance().walk(f -> f.anyMatch(
                        x -> x.getMethodName().equals("beforePurge"))) && armed.compareAndSet(true, false)) {
                    PrunerSeams.stopped(p[0]);
                }
                return GENESIS;
            }, OffBoxWatermark.Mode.REQUIRED, 1L << 40, 1L << 40, LIMIT);
            m.pruner = PrunerSeams.offBox(pruner(m.rig.fixture, m.clusterDir, m.requestPass), w, () -> m.commit,
                    POLL_MS, RECHECK_MAX_MS, false);
            p[0] = m.pruner;
            m.pruner.start();
            m.grow(2, x -> { });
            assertEquals(0, m.logStart());
            armed.set(true);
            try {
                m.grow(8, x -> { });
                throw new IllegalStateException("the pruner was not stopped");
            } catch (final AssertionError stopped) {
                assertTrue(stopped.getMessage(), stopped.getMessage().contains("a purge pass"));
            }
            assertTrue("stopped inside the record", !armed.get());
            assertEquals("no purge", 0, m.logStart());
            assertTrue("and no gap", m.gaps().isEmpty());
        }
    }

    /** The copy catches up from the log the limit wants to purge: refused, no gap, the pruner lives, then it goes. */
    @Test
    public void aReplayOfThatLogDelaysThePurgeAndDoesNotEndThePruner() throws Exception {
        try (FloorRig rig = new FloorRig()) {
            final AtomicBoolean request = new AtomicBoolean();
            final SnapshotLogPruner p = pruner(rig.rig.fixture, rig.clusterDir, request);
            PrunerSeams.offBox(p, watermark(rig.clusterDir, SEGMENT), () -> FloorRig.LOG_BYTES, POLL_MS,
                    RECHECK_MAX_MS, false);
            final AeronArchive archive = rig.archive();
            // nobody reads the image: the replay stands in the first segment
            final Subscription reader = archive.replay(rig.logRecordingId, 0, FloorRig.LOG_BYTES, "aeron:ipc", 7070);
            try {
                await(() -> reader.imageCount() == 1, "the replay to start");
                p.start();
                final long before = p.prunesRun();
                request.set(true);
                await(() -> p.prunesRun() > before + 1, "a refused pass and its retry");
                assertEquals(0, rig.logStart());
                assertTrue(p.lastError(), p.lastError().contains("a replay still reads that log"));
                assertTrue(OffBoxGaps.read(rig.clusterDir).gaps().isEmpty());
                reader.close();
                await(() -> rig.logStart() == base(FloorRig.P_CM), "the purge once the replay is over");
                await(() -> OffBoxGaps.read(rig.clusterDir).gaps().size() == 1, "its gap");
            } finally {
                PrunerSeams.stopped(p);
                reader.close();
            }
        }
    }
}
