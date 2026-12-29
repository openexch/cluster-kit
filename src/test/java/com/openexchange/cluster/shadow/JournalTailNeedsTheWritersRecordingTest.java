// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.journal.TailReadBudget;
import com.openexchange.cluster.journal.WriterRecording;
import com.openexchange.cluster.member.HeldLog;
import com.openexchange.cluster.member.MemberShadowEngine;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.NanoClock;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Map;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;

import static com.openexchange.cluster.shadow.FloorRig.P_1;
import static com.openexchange.cluster.shadow.FloorRig.P_B;
import static com.openexchange.cluster.shadow.FloorRig.P_CM;
import static com.openexchange.cluster.shadow.FloorRig.SEGMENT;
import static com.openexchange.cluster.shadow.ShadowRig.CHUNK;
import static com.openexchange.cluster.shadow.ShadowRig.ENGINE;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A member's older journal recording holds 1 to 50; the member lost the end of its log and goes on at 20. An image at
 * 30 is there, above its newest snapshot. It frees the log only when the journal holds up to 30, and until the
 * member's own writer has its new recording listed the archive still answers 50. The production housekeeping over a
 * real archive; the purge pass deletes segments.
 */
public class JournalTailNeedsTheWritersRecordingTest {

    private static final long OLD = 50;
    private static final long IMAGE = 30;
    private static final long RESTORED = 19;
    private static final ShadowProducer F0 = new ShadowProducer(0, ProducerKind.FOLLOWER, 0);
    private static final ShadowProducer F2 = new ShadowProducer(0, ProducerKind.FOLLOWER, 2);

    private static final class Member implements AutoCloseable {
        final FloorRig rig = new FloorRig(FloorRig.Service.STUB);
        /** What the archive answers for the journal's tail. */
        volatile LongSupplier tail = () -> OLD;
        int reads;
        final MemberShadowHousekeeping hk;

        Member(final WriterRecording writer) {
            hk = new MemberShadowHousekeeping(new Engine(this), rig.clusterDir, new AeronArchive.Context()
                    .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc"), 0, SnapshotModeSettings.with(Map.of(
                    SnapshotModeSettings.Key.SNAPSHOT_MODE, "shadow",
                    SnapshotModeSettings.Key.SHADOW_SCAN_PERIOD_MS, "100",
                    SnapshotModeSettings.Key.SHADOW_DEEP_READ_PACE_MS, "0")), new SnapshotModeCounters(),
                    rig.rig.counters, new ShadowVerdicts(), rig.hk, () -> GENESIS, Throwable::printStackTrace,
                    ShadowPullSettings.disabled(), "localhost",
                    com.openexchange.cluster.ArchiveCredentialsRig.PEER.archiveSupplier(), () -> false, "no-puller")
                    .members(1, Map.of("m0:1", 0, "m1:1", 1, "m2:1", 2))
                    .producer(new MemberShadowHousekeeping.ProducerWiring(1, 1, null, null, true, true)); // writes none
            if (writer != null) {
                hk.journalWriter(writer);
            }
            image(P_1, 5, F0); // what the log is kept from while the pair above the snapshot frees it
            image(P_B, IMAGE, F2, R3);
        }

        private void image(final long p, final long journalSeq, final ShadowProducer... by) {
            final byte[] payload = FloorRig.payload(p);
            for (final ShadowProducer producer : by) {
                final ShadowHeader h = ShadowRig.sealed(new ShadowHeader(ENGINE, 0, ShadowKind.ALIGNED.code(),
                        producer.kind().code(), producer.producerId(), 1, GENESIS, p, 3, 0, 1_000 + p, 1, journalSeq, 0, 0,
                        CHUNK, 7), payload);
                hk.origins().pulled(rig.rig.raw(h, payload, ShadowRig.Raw.COMPLETE).recordingId(), h.alias(),
                        producer == F0 ? "m0:1" : producer == F2 ? "m2:1" : "r3:1");
            }
        }

        Member looks(final int times) {
            for (int i = 0; i < times; i++) {
                hk.run();
                LockSupport.parkNanos(110_000_000);
            }
            assertTrue("the image is judged", hk.floor().scan() != null && hk.floor().scan().known()
                    && hk.floor().scan().verified().size() == 2);
            assertEquals(0L, (long)rig.hk.snapshot().get("shadow_housekeeping_failures_total"));
            return this;
        }

        void keeps(final String why) {
            rig.purge(hk.floor());
            assertEquals(why + ": the log stays", 0, rig.logStart());
        }

        void cuts(final String why) {
            rig.purge(hk.floor());
            assertTrue(why + ": the log is cut, it starts at " + rig.logStart(),
                    rig.logStart() <= P_1 && rig.logStart() > P_1 - SEGMENT);
        }

        @Override
        public void close() {
            hk.close();
            rig.close();
        }
    }

    private record Engine(Member m) implements MemberShadowEngine {
        @Override
        public int engineId() {
            return ENGINE;
        }

        @Override
        public String name() {
            return "test";
        }

        @Override
        public ShadowSelfCheck selfCheck(final String logPrefix) {
            return (payload, length) -> true;
        }

        @Override
        public JournalTail.Memory journalTail() {
            return new JournalTail.Memory() {
                @Override
                public JournalTail reader(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                                          final TailReadBudget budget) {
                    return new JournalTail() {
                        @Override
                        public Result read(final long timeoutNs) {
                            m.reads++;
                            return new Known(m.tail.getAsLong(), 1, 0);
                        }

                        @Override
                        public int answered() {
                            return 1;
                        }
                    };
                }

                @Override
                public long replayBytes() {
                    return 0;
                }
            };
        }
    }

    @Test(timeout = 60_000)
    public void beforeTheNewRecordingIsListedTheOldOneDoesNotCount() {
        final WriterRecording writer = new WriterRecording();
        try (Member m = new Member(writer)) {
            m.looks(8).keeps("the writer has not opened its recording");
            assertEquals("nothing is replayed for an answer that cannot count", 0, m.reads);
            m.tail = () -> RESTORED;
            writer.listed();
            m.looks(3).keeps("the new recording is listed and empty");
            m.tail = () -> IMAGE;
            m.looks(3).cuts("the journal holds what the image holds");
        }
    }

    @Test(timeout = 60_000)
    public void afterALossWhileRunningTheLastAnswerDoesNotCount() {
        final WriterRecording writer = new WriterRecording();
        writer.listed();
        try (Member m = new Member(writer)) {
            m.looks(8);
            assertTrue("the answer is there", m.hk.floor().getAsLong() > 0);
            writer.lost();
            m.keeps("lost, before the next look");
            m.looks(3).keeps("lost, after more looks");
            m.tail = () -> RESTORED;
            writer.listed();
            m.keeps("the next one is listed, before the next look");
            m.looks(3).keeps("the next one is listed and read");
            m.tail = () -> IMAGE;
            m.looks(3).cuts("the journal holds what the image holds");
        }
    }

    /** The recording is lost, or lost and replaced, while the tail is read. */
    @Test(timeout = 60_000)
    public void aReadThatBeganBeforeALossDoesNotCount() {
        for (final boolean replaced : new boolean[] {false, true}) {
            final WriterRecording writer = new WriterRecording();
            writer.listed();
            try (Member m = new Member(writer)) {
                m.tail = () -> RESTORED;
                m.looks(8); // both images are judged: an answer that counts would cut the log at once
                final int[] left = {1};
                m.tail = () -> {
                    if (left[0]-- > 0) {
                        writer.lost();
                        if (replaced) {
                            writer.listed();
                        }
                        m.tail = () -> RESTORED;
                        return OLD;
                    }
                    return RESTORED;
                };
                for (int i = 0; i < 8; i++) {
                    m.hk.run();
                    m.keeps("replaced " + replaced + ", look " + i);
                    LockSupport.parkNanos(110_000_000);
                }
                assertTrue("the recording changed during a read", left[0] < 1);
            }
        }
    }

    @Test(timeout = 60_000)
    public void onlyAMemberThatWritesNoJournalNeedsNoRecording() {
        try (Member m = new Member(null)) {
            m.looks(8).keeps("the engine never said");
        }
        try (Member m = new Member(WriterRecording.withoutWriter())) {
            m.looks(8).cuts("no writer");
        }
    }

    /** What the alert about a log that is not cut reads, and the member's own line with the cause. */
    @Test(timeout = 60_000)
    public void aLogHeldForItShowsInTheAlertsNumberWithTheCause() {
        final PrintStream err = System.err;
        final ByteArrayOutputStream said = new ByteArrayOutputStream();
        try (Member m = new Member(new WriterRecording())) {
            m.looks(8);
            assertEquals("the snapshot of the start", 1, HeldLog.snapshotsWithoutPair(m.hk));
            System.setErr(new PrintStream(said, true));
            for (int i = 1; i <= 5; i++) {
                try (RecordingLog log = new RecordingLog(m.rig.clusterDir, false)) {
                    final RecordingLog.Entry service = log.getLatestSnapshot(0);
                    final RecordingLog.Entry module = log.getLatestSnapshot(ConsensusModule.Configuration.SERVICE_ID);
                    log.appendSnapshot(module.recordingId, 0, 0, P_CM + i * 1_024L, 0, module.serviceId);
                    log.appendSnapshot(service.recordingId, 0, 0, P_CM + i * 1_024L, 0, 0);
                }
                m.looks(1);
                assertEquals(1 + i, HeldLog.snapshotsWithoutPair(m.hk));
            }
            m.keeps("held");
            System.setErr(err);
            assertTrue(said.toString(), said.toString().contains("CRITICAL: no verified pair of images for 6 snapshots")
                    && said.toString().contains("own journal writer has no recording in the archive's list"));
        } finally {
            System.setErr(err);
        }
    }
}
