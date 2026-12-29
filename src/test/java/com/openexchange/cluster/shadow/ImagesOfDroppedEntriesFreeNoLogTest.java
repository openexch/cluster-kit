// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.shadow.RestoreAsksTheJournalsTest.Engine;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.LockSupport;

import static com.openexchange.cluster.shadow.FloorRig.P_1;
import static com.openexchange.cluster.shadow.FloorRig.P_2;
import static com.openexchange.cluster.shadow.FloorRig.P_A;
import static com.openexchange.cluster.shadow.FloorRig.P_B;
import static com.openexchange.cluster.shadow.FloorRig.P_CM;
import static com.openexchange.cluster.shadow.FloorRig.SAFE_SEQ;
import static com.openexchange.cluster.shadow.FloorRig.SEGMENT;
import static com.openexchange.cluster.shadow.ShadowRig.CHUNK;
import static com.openexchange.cluster.shadow.ShadowRig.ENGINE;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * No member cuts its log on the word of an image that holds entries the cluster dropped: term {@link #OLD} went on
 * above the base of term {@link #NEW} on one member, which computed images there. The member under test runs the
 * production housekeeping over a real archive, its purge pass really deletes segments, and each case has the same one
 * with good images, where the log is cut.
 */
public class ImagesOfDroppedEntriesFreeNoLogTest {

    private static final long OLD = 3;
    private static final long NEW = 9;
    private static final ShadowProducer F0 = new ShadowProducer(0, ProducerKind.FOLLOWER, 0);
    private static final ShadowProducer F2 = new ShadowProducer(0, ProducerKind.FOLLOWER, 2);

    /** One member with a log up to {@link FloorRig#LOG_BYTES} and a snapshot at {@code P_CM}. */
    private static final class Member implements AutoCloseable {
        final FloorRig rig;
        final int id;
        final Map<String, Integer> archives;
        final MemberShadowHousekeeping hk;

        Member(final int id, final FloorRig.Service snapshot) {
            this(id, new FloorRig(snapshot), Map.of("m0:1", 0, "m1:1", 1, "m2:1", 2), ShadowPullSettings.disabled());
        }

        Member(final int id, final FloorRig rig, final Map<String, Integer> archives, final ShadowPullSettings pull) {
            this.id = id;
            this.rig = rig;
            this.archives = archives;
            hk = new MemberShadowHousekeeping(new Engine(), rig.clusterDir, new AeronArchive.Context()
                    .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc"), 0, SnapshotModeSettings.with(Map.of(
                    SnapshotModeSettings.Key.SNAPSHOT_MODE, "shadow",
                    SnapshotModeSettings.Key.SHADOW_RETAIN_N, "1",
                    SnapshotModeSettings.Key.SHADOW_SCAN_PERIOD_MS, "100",
                    SnapshotModeSettings.Key.SHADOW_DEEP_READ_PACE_MS, "0")), new SnapshotModeCounters(),
                    rig.rig.counters, new ShadowVerdicts(), rig.hk, () -> GENESIS, Throwable::printStackTrace, pull,
                    "localhost", com.openexchange.cluster.ArchiveCredentialsRig.PEER.archiveSupplier(),
                    () -> pull.enabled(), "puller-" + id).members(id, archives).leaderRemoteFloor(id)
                    .journalWriter(com.openexchange.cluster.journal.WriterRecording.withoutWriter());
        }

        /** A healthy member: its log has {@link #NEW} from {@code base}, and so has its snapshot above that. */
        Member follows(final long base) {
            try (RecordingLog log = new RecordingLog(rig.clusterDir, false)) {
                log.appendTerm(rig.logRecordingId, NEW, base, 0);
                if (base < P_CM) {
                    final List<RecordingLog.Entry> old = log.entries().stream()
                            .filter(e -> e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT).toList();
                    assertTrue(log.invalidateLatestSnapshot());
                    old.forEach(e -> log.appendSnapshot(e.recordingId, NEW, base, P_CM, 0, e.serviceId));
                }
            }
            return this;
        }

        /** The wrong member after it learned it: {@link #NEW} begins at {@code base}. */
        Member knows(final long base) throws IOException {
            Files.writeString(rig.clusterDir.toPath().resolve("dropped-entries.mark"), "dropped/1 term=" + OLD
                    + " applied=" + FloorRig.LOG_BYTES + " later_term=" + NEW + " base=" + base + "\n");
            return this;
        }

        /** Copies of one image at {@code p}, each from its producer's own archive. */
        Member image(final long p, final long term, final ShadowProducer... by) {
            final byte[] payload = FloorRig.payload(p);
            for (final ShadowProducer producer : by) {
                final ShadowHeader h = ShadowRig.sealed(new ShadowHeader(ENGINE, 0, ShadowKind.ALIGNED.code(),
                        producer.kind().code(), producer.producerId(), p, GENESIS, p, term, 0, 1_000 + p, 1, SAFE_SEQ,
                        0, 0, CHUNK, 7), payload);
                final String source = producer == R3 ? "r3:1" : archives.entrySet().stream()
                        .filter(e -> e.getValue() == producer.producerId()).findFirst().orElseThrow().getKey();
                hk.origins().pulled(rig.rig.raw(h, payload, ShadowRig.Raw.COMPLETE).recordingId(), h.alias(), source);
            }
            return this;
        }

        /** Looks at the archive until every image was judged, with a purge pass after each look; the log's start. */
        long cuts() {
            for (int i = 0; i < 12; i++) {
                hk.run();
                rig.purge(hk.floor());
                LockSupport.parkNanos(110_000_000);
            }
            assertTrue("the images are judged", hk.floor().scan() != null && hk.floor().scan().known());
            assertEquals(0L, (long)rig.hk.snapshot().get("shadow_housekeeping_failures_total"));
            return rig.logStart();
        }

        List<Long> images() {
            final List<Long> out = new ArrayList<>();
            for (final ShadowEntry e : hk.floor().scan().all()) {
                if (e.header() != null && !out.contains(e.header().logPosition())) {
                    out.add(e.header().logPosition());
                }
            }
            out.sort(null);
            return out;
        }

        @Override
        public void close() {
            hk.close();
            rig.close();
        }
    }

    private static void cutTo(final long position, final long logStart) {
        assertTrue("the log starts at " + logStart + ", the segment of " + position + " is its first",
                logStart <= position && logStart > position - SEGMENT);
    }

    /** One image of the wrong member below a good pair: the log above the good image before it stays. */
    @Test(timeout = 120_000)
    public void aloneItIsNotTheImageBeforeTheAnchor() throws Exception {
        try (Member m = new Member(1, FloorRig.Service.STUB)) {
            m.image(P_1, OLD, F0).image(P_2, NEW, F2).image(P_CM, NEW, F0, R3).follows(P_1 + 1);
            cutTo(P_2, m.cuts());
        }
        try (Member m = new Member(1, FloorRig.Service.STUB)) {
            m.image(P_1, OLD, F0).image(P_2, OLD, F2).image(P_CM, NEW, F0, R3).follows(P_1 + 1);
            cutTo(P_1, m.cuts());
            assertTrue("the image the log is kept for stays: " + m.images(), m.images().contains(P_1));
        }
    }

    /** The wrong member's image and one of a replica that followed it, above the healthy member's snapshot. */
    @Test(timeout = 120_000)
    public void withASecondCopyItIsNoAnchor() throws Exception {
        try (Member m = new Member(1, FloorRig.Service.STUB)) {
            m.image(P_1, OLD, F0).image(P_CM, OLD, F2).image(P_B, NEW, F2, R3).follows(P_CM);
            cutTo(P_CM, m.cuts());
        }
        try (Member m = new Member(1, FloorRig.Service.STUB)) {
            m.image(P_1, OLD, F0).image(P_CM, OLD, F2).image(P_B, OLD, F2, R3).follows(P_CM);
            assertEquals("no good pair covers the snapshot", 0, m.cuts());
        }
    }

    /** The wrong member itself: its newest snapshot is not one it starts from again. */
    @Test(timeout = 120_000)
    public void theMemberWithTheDroppedEntriesCutsNothing() throws Exception {
        for (final FloorRig.Service snapshot : new FloorRig.Service[] {FloorRig.Service.STUB, FloorRig.Service.FULL}) {
            try (Member m = new Member(1, snapshot)) {
                assertTrue(m.image(P_1, OLD, F0).image(P_CM, OLD, F2, R3).cuts() > 0);
            }
            try (Member m = new Member(1, snapshot)) {
                // the snapshot of the rig is of term 0
                assertEquals(snapshot + "", 0, m.image(P_1, OLD, F0).image(P_CM, OLD, F2, R3).image(P_A, NEW, F0, R3)
                        .knows(P_2).cuts());
            }
        }
    }

    /**
     * A healthy leader holds no image and goes by what another member states about its archive. That member is the
     * wrong one and does not know of the later term yet.
     */
    @Test(timeout = 120_000)
    public void aLeaderDoesNotTakeTheWordOfTheWrongMember() throws Exception {
        for (final long[] c : new long[][] {{P_1, OLD, P_CM, NEW, P_1}, {P_1, OLD, P_CM, OLD, 0}, {P_2, OLD, P_CM, NEW, 0}}) {
            final int port = PullRig.freeUdpPort();
            final Map<String, Integer> archives = Map.of("localhost:1", 0, "localhost:" + port, 1, "localhost:2", 2);
            try (Member wrong = new Member(1, new FloorRig(FloorRig.Service.STUB, port), archives,
                    ShadowPullSettings.disabled())) {
                wrong.image(c[0], c[1], F2).image(c[2], c[3], F2, R3).cuts();
                assertEquals(P_CM, wrong.rig.hk.get(ShadowHousekeeping.Counter.ATTESTED_ANCHOR_POSITION));
                wrong.hk.close(); // the two archives of this process have one id; the statement stays in this one
                try (Member leader = new Member(0, new FloorRig(), archives, new ShadowPullSettings(
                        List.of(new ShadowPullSettings.Endpoint("localhost", port)), 500, 60_000, 120_000, 100, 1,
                        Set.of(ShadowKind.ALIGNED), null, null))) {
                    leader.follows(P_1 + 1);
                    final long start = leader.cuts();
                    assertTrue("the leader read the statement", leader.rig.hk.get(
                            ShadowHousekeeping.Counter.LEADER_REMOTE_LISTINGS_TOTAL) > 0);
                    if (c[4] == 0) {
                        assertEquals("image " + c[0] + " of term " + c[1] + ", pair " + c[2] + " of term " + c[3], 0, start);
                    } else {
                        cutTo(c[4], start);
                    }
                }
            }
        }
    }
}
