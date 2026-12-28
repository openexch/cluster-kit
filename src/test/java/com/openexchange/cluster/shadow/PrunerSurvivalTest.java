// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.OffBoxGaps;
import com.openexchange.cluster.OffBoxWatermark;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * What the {@link SnapshotLogPruner} thread outlives, over a real archive: every refusal of the archive and every
 * pass that fails. It ends only when nothing on it can work again, and then says so.
 */
public class PrunerSurvivalTest {

    private static final int SEGMENT = FloorRig.SEGMENT;
    private static final long POLL_MS = 20;

    private static void await(final BooleanSupplier done, final String what) throws InterruptedException {
        final long deadline = System.nanoTime() + 20_000_000_000L;
        while (!done.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(5);
        }
    }

    private static SnapshotLogPruner pruner(final FloorRig rig, final BooleanSupplier request) {
        return new SnapshotLogPruner(rig.clusterDir, new AeronArchive.Context()
                .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                .controlResponseChannel("aeron:ipc"), 0, () -> true)
                .wake(request);
    }

    private static OffBoxWatermark watermark(final FloorRig rig, final long limit) {
        return new OffBoxWatermark(rig.clusterDir, "core", 0, () -> 17, OffBoxWatermark.Mode.REQUIRED, 1L << 40,
                1L << 40, limit);
    }

    private static boolean says(final SnapshotLogPruner p, final String text) {
        return String.valueOf(p.lastError()).contains(text);
    }

    /** A purge while the archive still deletes the thousands of files of the last one is refused, and tried again. */
    @Test
    public void aDeleteInProgressIsTriedAgain() throws Exception {
        try (FloorRig rig = new FloorRig()) {
            final var log = rig.rig.fixture.record("aeron:ipc?term-length=64k", 4250);
            final UnsafeBuffer chunk = new UnsafeBuffer(new byte[992]);
            while (log.publication().position() < 4_000L * SEGMENT) {
                log.offer(chunk, 0, chunk.capacity());
            }
            final long end = log.publication().position();
            log.stopRecording();
            final long small = rig.rig.fixture.record("aeron:ipc?term-length=64k", 4251).recordingId();
            Files.delete(rig.clusterDir.toPath().resolve(RecordingLog.RECORDING_LOG_FILE_NAME));
            try (RecordingLog rl = new RecordingLog(rig.clusterDir, true)) { // this long log is the member's
                rl.appendTerm(log.recordingId(), 0, 0, 0);
                rl.appendSnapshot(small, 0, 0, end, 0, ConsensusModule.Configuration.SERVICE_ID);
                rl.appendSnapshot(small, 0, 0, end, 0, 0);
            }
            // each pass may purge one segment more than the last: the second meets the deletion of the first
            final AtomicLong commit = new AtomicLong(end - 200L * SEGMENT);
            final AtomicBoolean refusedOnce = new AtomicBoolean();
            final SnapshotLogPruner p = pruner(rig, () -> true);
            PrunerSeams.offBox(p, watermark(rig, 4L * SEGMENT), () -> {
                if (says(p, "it still deletes the files of an earlier purge")) {
                    refusedOnce.set(true);
                }
                return Math.min(end, commit.getAndAdd(SEGMENT));
            }, 1, 5, false);
            p.start();
            try {
                await(refusedOnce::get, "a refusal while the archive deletes: " + p.lastError());
                final long passes = p.prunesRun();
                await(() -> p.prunesRun() > passes + 3 && !says(p, "refused the purge"), "the passes after it");
                await(() -> rig.archive().getStartPosition(log.recordingId()) >= end - 6L * SEGMENT,
                        "the purge to reach the limit");
            } finally {
                PrunerSeams.stopped(p);
            }
            assertEquals("one gap, to where the log starts", rig.archive().getStartPosition(log.recordingId()),
                    OffBoxGaps.read(rig.clusterDir).gaps().get(0).toBytes());
        }
    }

    /** A refusal nobody expects (a snapshot recorded past the end of the log) is said and tried again. */
    @Test
    public void anyOtherRefusalIsTriedAgain() throws Exception {
        try (FloorRig rig = new FloorRig()) {
            final long small = rig.rig.fixture.record("aeron:ipc?term-length=64k", 4251).recordingId();
            try (RecordingLog rl = new RecordingLog(rig.clusterDir, false)) {
                rl.appendSnapshot(small, 0, 0, 4_000_000, 0, ConsensusModule.Configuration.SERVICE_ID);
                rl.appendSnapshot(small, 0, 0, 4_000_000, 0, 0);
            }
            final AtomicLong commit = new AtomicLong(3_000_000);
            final SnapshotLogPruner p = PrunerSeams.offBox(pruner(rig, () -> true), watermark(rig, SEGMENT),
                    commit::get, POLL_MS, 100, false);
            p.start();
            try {
                await(() -> p.prunesRun() > 3, "a pass after the refused ones: " + p.lastError());
                assertTrue(p.lastError(), says(p, "a reason that may not pass by itself") && says(p, "in use"));
                assertEquals(0, rig.logStart());
                assertTrue("nothing went, so there is no gap", OffBoxGaps.read(rig.clusterDir).gaps().isEmpty());
                commit.set(1_000_000);
                await(() -> rig.logStart() == (1_000_000 - SEGMENT) / SEGMENT * SEGMENT, "the purge");
                await(() -> !says(p, "refused the purge"), "the refusal to clear");
            } finally {
                PrunerSeams.stopped(p);
            }
        }
    }

    /** A pass that fails outside the archive (the recording log is not there) does not end the thread either. */
    @Test
    public void aPassThatFailsIsTriedAgain() throws Exception {
        try (FloorRig rig = new FloorRig()) {
            final Path log = rig.clusterDir.toPath().resolve(RecordingLog.RECORDING_LOG_FILE_NAME);
            final Path away = log.resolveSibling("away");
            Files.move(log, away);
            final SnapshotLogPruner p = pruner(rig, () -> true);
            PrunerSeams.offBox(p, watermark(rig, SEGMENT), () -> FloorRig.LOG_BYTES, POLL_MS, 100, false);
            p.start();
            try {
                await(() -> says(p, "the purge pass failed"), "a failed pass");
                Thread.sleep(300);
                assertEquals(0, p.prunesRun());
                Files.move(away, log);
                await(() -> rig.logStart() > 0, "the purge");
                await(() -> !says(p, "failed"), "the failure to clear");
            } finally {
                PrunerSeams.stopped(p);
            }
        }
    }

    /** A wake hook that fails is on /health while it does, and the member's own purge goes on. */
    @Test
    public void aFailedWakeHookIsOnHealthAndEndsNothing() throws Exception {
        try (FloorRig rig = new FloorRig()) {
            final AtomicBoolean fails = new AtomicBoolean(true);
            final SnapshotLogPruner p = PrunerSeams.offBox(pruner(rig, () -> true).onWake(() -> {
                if (fails.get()) {
                    throw new IllegalStateException("the scan broke");
                }
            }), watermark(rig, SEGMENT), () -> FloorRig.LOG_BYTES, POLL_MS, 100, false);
            p.start();
            try {
                await(() -> String.valueOf(p.healthProblem()).contains("wake hook"), "the failure on /health");
                assertTrue(p.healthProblem(), p.healthProblem().contains("the scan broke"));
                fails.set(false);
                await(() -> !String.valueOf(p.healthProblem()).contains("wake hook"), "it to clear");
                await(() -> rig.logStart() > 0, "the purge");
            } finally {
                PrunerSeams.stopped(p);
            }
        }
    }

    /** The engine's Aeron client is closed: nothing on the thread can work again, so it ends, and that is said. */
    @Test
    public void theCloseOfTheEnginesClientEndsIt() throws Exception {
        try (FloorRig rig = new FloorRig();
             Aeron engine = Aeron.connect(new Aeron.Context()
                     .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()))) {
            final SnapshotLogPruner p = new SnapshotLogPruner(rig.clusterDir, new AeronArchive.Context().aeron(engine)
                    .ownsAeronClient(false).controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"),
                    0, () -> true).wake(() -> true);
            final OffBoxWatermark w = watermark(rig, SEGMENT);
            assertEquals("the log pruner was not started", p.healthProblem());
            PrunerSeams.offBox(p, w, () -> FloorRig.LOG_BYTES, POLL_MS, 100, false);
            assertEquals(-1, OffBoxWatermark.Gauge.PRUNER_WAKE_AGE_MS.read(w));
            p.start();
            try {
                await(() -> p.prunesRun() > 0, "a pass");
                assertTrue(PrunerSeams.healthAt(p, 300_001), PrunerSeams.healthAt(p, 300_001)
                        .startsWith("the log pruner has not woken for 300001 ms"));
                engine.close();
                await(() -> says(p, "the log pruner stopped"), "the end of the thread");
                assertTrue(p.healthProblem(), p.healthProblem().contains("the log pruner stopped"));
                Thread.sleep(400);
                assertTrue("a dead thread cannot keep it fresh",
                        OffBoxWatermark.Gauge.PRUNER_WAKE_AGE_MS.read(w) >= 400);
            } finally {
                PrunerSeams.stopped(p);
            }
        }
    }
}
