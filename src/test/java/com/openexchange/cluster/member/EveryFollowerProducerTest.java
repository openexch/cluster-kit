// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.ConsensusReadiness.LeaderCheckpoint;
import com.openexchange.cluster.DroppedEntries;
import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.shadow.ShadowProducerSettings;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;

/**
 * Which member writes beside a snapshot at member 0's term. A member that passes every role leg stops at
 * {@code unarmed} here (no writer is built), so that is the answer of a member that would write.
 */
public class EveryFollowerProducerTest {

    private static String at(final String mode, final int self, final boolean imageBeside) {
        final MemberShadowProducer p = new MemberShadowProducer(new MemberShadowProducer.Host(SnapshotMode.SHADOW,
                ShadowProducerSettings.parse(Map.of("SHADOW_PRODUCER", mode)::get), new NodeReadiness(), () -> true,
                () -> null, () -> new LeaderCheckpoint(5, 0, 1_000, 0, 0), () -> self == 0, () -> 5L, () -> 0L,
                () -> false, () -> null, () -> MemberShadowFaults.NONE, 60_000));
        p.members("0,a:1,a:2,a:3,a:4,a:5|1,b:1,b:2,b:3,b:4,b:5|2,c:1,c:2,c:3,c:4,c:5|");
        return p.onClusterAction(1_000, imageBeside, false, self, 0, 1, 0, null, null);
    }

    @Test
    public void bothFollowersWriteAndTheLeaderDoesNot() {
        assertEquals("skipped:leader", at("every-follower", 0, true));
        assertEquals("skipped:unarmed", at("every-follower", 1, true));
        assertEquals("skipped:unarmed", at("every-follower", 2, true));
    }

    @Test
    public void aDesignatedFollowerIsStillOne() {
        assertEquals("skipped:unarmed", at("designated-follower", 1, true));
        assertEquals("skipped:not_designated", at("designated-follower", 2, true));
    }

    @Test
    public void aFullImageHasAShadowBesideItOnlyWhenTheFallbackAsksForIt() {
        assertEquals("skipped:full_image", at("every-follower", 1, false));
    }

    /** The member followed a leader whose entries were dropped: no image of that state, whatever its settings say. */
    @Test
    public void aMemberWithDroppedEntriesMakesNoImage() throws Exception {
        final java.io.File dir = java.nio.file.Files.createTempDirectory("kit-image-dropped-").toFile();
        try {
            final java.util.List<DroppedEntries.Finding> found = new java.util.ArrayList<>();
            final DroppedEntries guard = new DroppedEntries(dir, org.agrona.concurrent.SystemNanoClock.INSTANCE, found::add, line -> { });
            guard.startedAt(1, 5_000);
            final MemberShadowProducer producer = new MemberShadowProducer(new MemberShadowProducer.Host(
                    SnapshotMode.SHADOW, ShadowProducerSettings.parse(Map.<String, String>of()::get), new NodeReadiness(),
                    () -> true, () -> null, () -> null, () -> false, () -> 5L, () -> 0L, () -> false, () -> null,
                    () -> MemberShadowFaults.NONE, 60_000)).droppedEntries(guard);
            assertEquals("skipped:leader_unknown", producer.onClusterAction(5_000, true, false, 1, 0, 0, 0, null, null));
            try (io.aeron.cluster.RecordingLog log = new io.aeron.cluster.RecordingLog(dir, true)) {
                log.appendTerm(0, 1, 0, 1);
                log.appendTerm(0, 2, 4_000, 2);
            }
            assertEquals("skipped:dropped_entries",
                    producer.onClusterAction(5_000, true, false, 1, 0, 0, 0, null, null));
            assertEquals(1, found.size());
        } finally {
            org.agrona.IoUtil.delete(dir, true);
        }
    }

    /** What the page says before the first image, and the buffer as it was set. */
    @Test
    public void thePageShowsTheBufferAndNoImageYet() {
        final GaugeValues page = GaugeValues.of(new MemberShadowProducer(new MemberShadowProducer.Host(SnapshotMode.SHADOW,
                ShadowProducerSettings.parse(Map.of("SHADOW_PRODUCER_BUFFER_MB", "3")::get), new NodeReadiness(),
                () -> true, () -> null, () -> null, () -> false, () -> 5L, () -> 0L, () -> false, () -> null,
                () -> MemberShadowFaults.NONE, 60_000)));
        assertEquals(-1, page.value("shadow_producer_serialize_bytes_last"));
        assertEquals(3 << 20, page.value("shadow_producer_buffer_bytes"));
    }
}
