// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.ConsensusReadiness.LeaderCheckpoint;
import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.member.ArmedWriter;
import com.openexchange.cluster.member.GaugeValues;
import com.openexchange.cluster.member.MemberShadowFaults;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.MemberShadowProducer;
import com.openexchange.cluster.member.SnapshotMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.codecs.CloseReason;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.junit.Test;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * An image is only taken when the encoding of it fits: what the last one took decides. Beside a full snapshot the image
 * is a copy of bytes that were encoded before, so the producer is told how long that took; the time of the copy would
 * let the next image of a stub stand still for far longer than the guard allows.
 */
public class ProducerLearnsTheEncodingTimeTest {

    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);

    private static final class Engine implements ShadowEngine {
        @Override
        public int engineId() {
            return ShadowRig.ENGINE;
        }

        @Override
        public void genesis() {
        }

        @Override
        public void restore(final DirectBuffer image, final int length) {
        }

        @Override
        public int serialize(final MutableDirectBuffer dst) {
            dst.setMemory(0, 1_000, (byte)7);
            return 1_000;
        }

        @Override
        public void onSessionOpen(final long id, final long position, final long time, final byte[] principal) {
        }

        @Override
        public void onSessionClose(final long id, final long position, final long time, final CloseReason reason) {
        }

        @Override
        public boolean onSessionMessage(final long id, final long position, final long time, final DirectBuffer buffer,
                                        final int offset, final int length) {
            return true;
        }

        @Override
        public int onTimerEvent(final long correlationId, final long position, final long time) {
            return 0;
        }

        @Override
        public void onNewLeadershipTermEvent(final long term, final long position, final long time, final TimeUnit unit,
                                             final int appVersion) {
        }
    }

    private static void await(final String what, final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + 30 * SECOND;
        while (!done.getAsBoolean()) {
            assertTrue("waited for " + what, System.nanoTime() < deadline);
            Thread.sleep(20);
        }
    }

    @Test(timeout = 120_000)
    public void theNextImageIsJudgedByAnEncodingNotByACopy() throws Exception {
        try (FloorRig rig = new FloorRig(true)) {
            final AeronArchive.Context archive = new AeronArchive.Context()
                    .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc");
            final MemberShadowHousekeeping hk = ShadowMemoryProcessTest.housekeeping(rig, "16", () -> ShadowRig.GENESIS,
                    archive.clone(), (request, result) -> { });
            final SnapshotLogPruner pruner = new SnapshotLogPruner(rig.clusterDir, archive,
                    0, () -> true).wake(() -> true).onWake(hk);
            PrunerSeams.retentionFloorGivenUp(pruner);
            PrunerSeams.paces(pruner, 50, 100).start();
            try {
                await("the writer", () -> ArmedWriter.isArmed(hk));
                final Engine engine = new Engine();
                final MemberShadowProducer p = new MemberShadowProducer(new MemberShadowProducer.Host(SnapshotMode.SHADOW,
                        ShadowProducerSettings.parse(Map.of("SHADOW_PRODUCER", "designated-follower")::get),
                        new NodeReadiness(), () -> true, () -> null, () -> new LeaderCheckpoint(5, 0, 1_000, 0, 0),
                        () -> false, () -> 5L, () -> 0L, () -> false, () -> hk, () -> MemberShadowFaults.NONE, 60_000));
                p.members("0,a:1,a:2,a:3,a:4,a:5|1,b:1,b:2,b:3,b:4,b:5|2,c:1,c:2,c:3,c:4,c:5|");
                p.receiverWindow(16 << 20);

                final long now = System.nanoTime();
                for (int i = 0; i <= 5; i++) { // 1 MB/s: 8 s of it fill the budget
                    p.onBackgroundWork(now - (5 - i) * SECOND, i * 1_000_000L, 1);
                }
                assertEquals("aligned", take(p, engine, 1_024, 9 * SECOND)); // a copy, encoded in 9 s
                assertEquals("the size of the image", 1_000,
                        GaugeValues.of(p).value("shadow_producer_serialize_bytes_last"));
                await("the write", () -> ArmedWriter.isIdle(hk));
                assertEquals("it learned 9 s, not the time of the copy", "skipped:window_budget",
                        take(p, engine, 2_048, 0));
                assertEquals("one slow image puts off one", "aligned", take(p, engine, 3_072, 0));
                await("the write", () -> ArmedWriter.isIdle(hk));
                assertEquals("aligned", take(p, engine, 4_096, 0));
            } finally {
                PrunerSeams.stopped(pruner);
                hk.close();
            }
        }
    }

    private static String take(final MemberShadowProducer p, final Engine engine, final long position,
                               final long encodedInNs) {
        return p.onClusterAction(position, true, false, 1, 1_000 + position, 1, encodedInNs, engine, ShadowRig.ID);
    }

    /** The housekeeping of a member that may write full images arms the rule of {@code ShadowFloor.holdOnConflict}. */
    @Test(timeout = 120_000)
    public void aMemberWithFullImagesKeepsItsLogWhileTwoImagesDisagree() {
        try (FloorRig rig = new FloorRig(true)) {
            rig.shadow(FloorRig.P_1, FloorRig.SAFE_SEQ);
            rig.conflictAt(FloorRig.P_1, FloorRig.SAFE_SEQ);
            final ShadowCatalog c = rig.rig.catalog();
            c.verifyAllComplete();
            final AeronArchive.Context archive = new AeronArchive.Context()
                    .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc");
            final MemberShadowHousekeeping hk = ShadowMemoryProcessTest.housekeeping(rig, "16", () -> ShadowRig.GENESIS,
                    archive, (request, result) -> { });
            assertEquals(FloorRig.P_CM, hk.floor().evaluate(FloorRig.P_CM, ShadowFloor.NewestImage.FULL, c.scan()).floor());
            hk.fullImageFallback();
            assertEquals(0, hk.floor().evaluate(FloorRig.P_CM, ShadowFloor.NewestImage.FULL, c.scan()).floor());
        }
    }
}
