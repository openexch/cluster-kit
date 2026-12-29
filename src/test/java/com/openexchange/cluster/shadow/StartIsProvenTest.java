// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.ShadowRestore.Path;
import com.openexchange.cluster.member.SnapshotModeCounters.C;
import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.shadow.RestoreAsksTheJournalsTest.Rig;
import io.aeron.archive.client.AeronArchive;
import org.junit.Test;

import java.util.Map;

import static com.openexchange.cluster.shadow.FloorRig.P_A;
import static com.openexchange.cluster.shadow.FloorRig.P_CM;
import static com.openexchange.cluster.shadow.FloorRig.SAFE_SEQ;
import static com.openexchange.cluster.shadow.ShadowRig.F1;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** How long a member that started from an image of one producer says so. This member is member 1. */
public class StartIsProvenTest {

    private static final ShadowProducer F0 = new ShadowProducer(0, ProducerKind.FOLLOWER, 0);
    private static final ShadowProducer F2 = new ShadowProducer(0, ProducerKind.FOLLOWER, 2);

    private static final class Member implements AutoCloseable {
        final Rig r = new Rig();
        MemberShadowHousekeeping hk;

        Member image(final ShadowProducer by, final long p) {
            r.image(by, p, SAFE_SEQ, FloorRig.payload(p));
            return this;
        }

        Member other(final ShadowProducer by, final long p) {
            r.image(by, p, SAFE_SEQ, FloorRig.payload(p + 1));
            return this;
        }

        Member starts(final Path path, final int unproven) {
            assertEquals(path, r.restore().path());
            hk = new MemberShadowHousekeeping(r.engine, r.rig.clusterDir, new AeronArchive.Context()
                    .aeronDirectoryName(r.rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc"), 0, SnapshotModeSettings.with(Map.of(
                    SnapshotModeSettings.Key.SNAPSHOT_MODE, "shadow",
                    SnapshotModeSettings.Key.SHADOW_SCAN_PERIOD_MS, "100",
                    SnapshotModeSettings.Key.SHADOW_DEEP_READ_PACE_MS, "0")), r.counters, r.rig.rig.counters,
                    new ShadowVerdicts(), r.rig.hk, () -> GENESIS, Throwable::printStackTrace)
                    .members(1, Map.of("h0:1", 0, "h1:1", 1, "h2:1", 2))
                    .journalWriter(com.openexchange.cluster.journal.WriterRecording.withoutWriter());
            return is(unproven);
        }

        /** After ten looks at the archive: the first ones judge one image each and know nothing yet. */
        Member is(final int unproven) {
            for (int i = 0; i < 10; i++) {
                hk.run();
                java.util.concurrent.locks.LockSupport.parkNanos(110_000_000);
            }
            assertTrue("a look that knows everything", r.rig.hk.snapshot().get("shadow_housekeeping_polls_total") > 0);
            assertEquals(0L, (long)r.rig.hk.snapshot().get("shadow_housekeeping_failures_total"));
            assertEquals(unproven, r.counters.get(C.RESTORE_UNPROVEN));
            return this;
        }

        @Override
        public void close() {
            if (hk != null) {
                hk.close();
            }
            r.close();
        }
    }

    @Test(timeout = 120_000)
    public void aSecondCopyOfAnotherProducerProvesIt() {
        try (Member m = new Member().image(F2, P_CM).starts(Path.EQUAL, 1)) {
            m.image(F2, P_CM).is(1); // the same producer's image a second time
            m.image(R3, P_CM).is(0);
        }
    }

    @Test(timeout = 120_000)
    public void aStartFromAPairNeedsNoProof() {
        try (Member m = new Member().image(F2, P_CM).image(R3, P_CM)) {
            m.starts(Path.EQUAL, 0);
        }
    }

    /** Others may agree with each other about a state this member does not have. */
    @Test(timeout = 120_000)
    public void aLaterPairProvesItOnlyWithThisMembersOwnImage() {
        try (Member m = new Member().image(F2, P_CM).starts(Path.EQUAL, 1)) {
            m.image(F0, P_A).image(F2, P_A).is(1);
            m.image(F1, P_A + 1_000).is(1);
            m.image(F2, P_A + 1_000).is(0);
        }
    }

    /** An image this member computed before the start says nothing about the state it holds since. */
    @Test(timeout = 120_000)
    public void anImageFromBeforeTheStartIsNoProof() {
        try (Member m = new Member().image(F2, P_CM).image(F1, P_A).starts(Path.EQUAL, 1)) {
            m.image(F2, P_A).is(1);
            m.image(F1, P_A + 1_000).image(F0, P_A + 1_000).is(0);
        }
    }

    @Test(timeout = 120_000)
    public void aConflictAtTheStartIsNeverAProof() {
        try (Member m = new Member().image(F2, P_CM).starts(Path.EQUAL, 1)) {
            m.other(R3, P_CM).is(1);
            m.image(F1, P_A).image(F2, P_A).is(1);
        }
    }

    /** A later term begins below the image: two producers may still have computed it alike. */
    @Test(timeout = 120_000)
    public void anImageOfDroppedEntriesIsNoProof() throws Exception {
        final long later = P_CM + 50_000;
        try (Member m = new Member().image(F2, P_CM).starts(Path.EQUAL, 1)) {
            laterTermAt(P_CM - 1, m);
            m.image(R3, P_CM).is(1);
        }
        try (Member m = new Member().image(F2, P_CM).starts(Path.EQUAL, 1)) {
            laterTermAt(later, m);
            m.image(F1, P_A).image(F2, P_A).is(1);
            m.image(F1, later).image(F2, later).is(0);
        }
    }

    private static void laterTermAt(final long base, final Member m) throws java.io.IOException {
        java.nio.file.Files.writeString(m.r.rig.clusterDir.toPath().resolve("dropped-entries.mark"),
                "dropped/1 term=0 applied=" + FloorRig.LOG_BYTES + " later_term=99 base=" + base + "\n");
    }
}
