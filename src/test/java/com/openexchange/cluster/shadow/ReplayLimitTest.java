// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.cluster.testkit.RecordedLogFixture;
import com.openexchange.cluster.member.MemberShadowFaults;
import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.member.ShadowRestore.Halt;
import com.openexchange.cluster.member.ShadowRestore.Path;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.shadow.RestoreAsksTheJournalsTest.Engine;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.openexchange.cluster.shadow.ShadowRig.ENGINE;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The limit of a replay counts the time in which nothing was applied, not how long the replay is. */
public class ReplayLimitTest {

    private static final int MESSAGES = 60;
    private static final long LIMIT_MS = 1_000;

    @Rule
    public final TemporaryFolder temp = new TemporaryFolder();

    private final Engine engine = new Engine();
    private final List<String> watchdog = new CopyOnWriteArrayList<>();
    private ShadowRig rig;
    private RecordedLogFixture.Recording log;
    private File clusterDir;

    @Before
    public void aLogOfOneTerm() throws IOException {
        rig = new ShadowRig();
        clusterDir = temp.newFolder();
        log = rig.fixture.record(64 * 1024, 1408, 0);
        log.writer().newLeadershipTerm(0, 1, 0, 0, 1, TimeUnit.MILLISECONDS, MemberCompat.of(1, 0).appVersion());
        for (int i = 0; i < MESSAGES; i++) {
            log.writer().message(1, 2 + i, new byte[32]);
        }
        try (RecordingLog entries = new RecordingLog(clusterDir, true)) {
            entries.appendTerm(log.recordingId(), 0, 0, 0);
        }
    }

    @After
    public void close() {
        rig.close();
    }

    private ShadowRestore.Outcome start(final long pCm) {
        return new ShadowRestore(new ShadowRestore.Inputs(clusterDir, new AeronArchive.Context()
                .aeronDirectoryName(rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                .controlResponseChannel("aeron:ipc"), 0, pCm), engine, engine,
                SnapshotModeSettings.with(Map.of(SnapshotModeSettings.Key.SNAPSHOT_MODE, "shadow",
                        SnapshotModeSettings.Key.SNAPSHOT_TAIL_REPLAY_TIMEOUT_MS, String.valueOf(LIMIT_MS))),
                new SnapshotModeCounters(), rig.counters, new ShadowVerdicts(), MemberShadowFaults.NONE, term -> { },
                watchdog::add, ShadowRestore.StartupPull.disabled())
                .clusterTimeUnit((unit, from) -> { })
                .run(new ShadowStub(ENGINE, 0, GENESIS, 0, pCm, -1, -1));
    }

    private static void sleep(final long ms) {
        try {
            Thread.sleep(ms);
        } catch (final InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    /** The entries take three times the limit and more, none of them a tenth of it. */
    private void slowly() {
        engine.onMessage = () -> sleep(60);
    }

    @Test(timeout = 60_000)
    public void aLongReplayThatGoesOnEndsWell() {
        slowly();
        final long end = log.stopRecording();
        final long began = System.nanoTime();
        assertEquals(Path.VIRTUAL_GENESIS, start(end).path());
        assertTrue(System.nanoTime() - began > TimeUnit.MILLISECONDS.toNanos(3 * LIMIT_MS));
        assertEquals(List.of(), watchdog);
    }

    /** An image from which the log is replayed: the same loop. */
    @Test(timeout = 60_000)
    public void aLongReplayBehindAnImageEndsWell() {
        slowly();
        final long base = 4 * 1024;
        final long[] at = {0};
        // the image stands at the end of an entry
        while (at[0] < base) {
            at[0] = log.writer().message(1, 100, new byte[32]);
        }
        final byte[] payload = FloorRig.payload(at[0]);
        rig.raw(ShadowRig.sealed(new ShadowHeader(ENGINE, 0, ShadowKind.ALIGNED.code(), ShadowRig.R3.kind().code(),
                ShadowRig.R3.producerId(), at[0], GENESIS, at[0], 0, 0, 1_000, 1, FloorRig.SAFE_SEQ, 0, 0,
                ShadowRig.CHUNK, 7), payload), payload, ShadowRig.Raw.COMPLETE);
        for (int i = 0; i < MESSAGES; i++) {
            log.writer().message(1, 200 + i, new byte[32]);
        }
        final long end = log.stopRecording();
        assertEquals(Path.TAIL, start(end).path());
        assertEquals(List.of(), watchdog);
    }

    /** The log stops coming: this recording is still open and holds less than the snapshot asks for. */
    @Test(timeout = 60_000)
    public void aReplayThatStandsStillEndsAtTheLimit() {
        slowly();
        final long last = log.publication().position();
        final long began = System.nanoTime();
        final Halt halt = assertThrows(Halt.class, () -> start(last + 4_096));
        final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
        assertTrue(halt.getMessage(), halt.getMessage().startsWith("FATAL shadow restore: tail replay timed out at " + last
                + " (journal ring full?) after 1000 ms without progress"));
        assertTrue("it went on for 3.6 s first: " + tookMs, tookMs > 3_600 + LIMIT_MS && tookMs < 15_000);
    }

    /** An entry that never returns from the applier: the loop cannot say it, the watchdog does. */
    @Test(timeout = 60_000)
    public void anEntryThatStandsStillIsStoppedByTheWatchdog() throws Exception {
        final long end = log.stopRecording();
        final int[] applied = {0};
        final CountDownLatch go = new CountDownLatch(1);
        engine.onMessage = () -> {
            if (++applied[0] < 40) {
                sleep(60);
            } else if (applied[0] == 40) {
                try {
                    go.await();
                } catch (final InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
        };
        final Thread member = new Thread(() -> start(end));
        final long began = System.nanoTime();
        member.start();
        while (watchdog.isEmpty()) {
            sleep(20);
        }
        final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
        go.countDown();
        member.join();
        assertTrue("39 entries of 60 ms, then the limit: " + tookMs, tookMs > 39 * 60 + LIMIT_MS);
        assertTrue(watchdog.get(0), watchdog.get(0).contains("tail replay timed out at "));
        assertEquals(1, watchdog.size());
    }
}
