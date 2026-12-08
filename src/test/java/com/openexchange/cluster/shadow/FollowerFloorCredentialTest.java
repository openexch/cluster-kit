// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.ArchiveCredentialsRig;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import io.aeron.archive.client.AeronArchive;
import io.aeron.security.CredentialsSupplier;
import org.junit.Test;

import java.util.function.BooleanSupplier;

import static com.openexchange.cluster.shadow.FloorRig.SEGMENT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A follower reads its leader's log start from a PROTECTED leader archive with the peer credential its host gives the
 * pruner. The real {@link SnapshotLogPruner} thread of a follower (a log, a snapshot group at P_cm) next to a leader
 * archive that admits only the owner and REPLICA keys of {@link ArchiveCredentialsRig}, whose log starts at four
 * segments: with the REPLICA credential the follower's floor is the leader's log start and it purges to it. The
 * negative control presents the same key id with a wrong secret: the leader's archive refuses it, the floor is unknown
 * and the follower holds its whole log.
 */
public class FollowerFloorCredentialTest {

    private static final long POLL_MS = 100;
    private static final long RECHECK_MAX_MS = 400;
    private static final long LEADER_START = 4L * SEGMENT;

    /** The follower's log start after its pruner read the protected leader with {@code credentials}. */
    private static String run(final CredentialsSupplier credentials, final long[] followerStart) throws Exception {
        final int leaderPort = PullRig.freeUdpPort();
        try (FloorRig leader = new FloorRig(FloorRig.Service.STUB, leaderPort, true);
             FloorRig follower = new FloorRig()) {
            leader.archive().purgeSegments(leader.logRecordingId, LEADER_START);
            assertEquals(LEADER_START, leader.logStart());
            final java.util.concurrent.atomic.AtomicBoolean firstPass = new java.util.concurrent.atomic.AtomicBoolean(true);
            final SnapshotLogPruner pruner = PrunerSeams.follower(new SnapshotLogPruner(follower.clusterDir,
                    new AeronArchive.Context()
                            .aeronDirectoryName(follower.rig.fixture.aeronDirectoryName())
                            .controlRequestChannel("aeron:ipc")
                            .controlResponseChannel("aeron:ipc"),
                    follower.rig.fixture.aeron().countersReader(), 0, () -> true)
                    .wake(() -> firstPass.getAndSet(false)),
                    1, "localhost:1", 0, "localhost:" + leaderPort, credentials, POLL_MS, RECHECK_MAX_MS, false);
            pruner.start();
            try {
                await(() -> pruner.lastWatermarkReport() != null, "the first floor read");
                if (pruner.lastWatermarkReport().startsWith("follower floor=")) {
                    await(() -> follower.logStart() == LEADER_START, "the follower's purge to the leader's start");
                }
                followerStart[0] = follower.logStart();
                return pruner.lastWatermarkReport();
            } finally {
                pruner.stop();
            }
        }
    }

    private static void await(final BooleanSupplier done, final String what) throws InterruptedException {
        final long deadline = System.nanoTime() + 20_000_000_000L;
        while (!done.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) {
                throw new IllegalStateException("timed out: " + what);
            }
            Thread.sleep(20);
        }
    }

    @Test
    public void theFollowerReadsAProtectedLeaderWithItsPeerCredential() throws Exception {
        final long[] start = {-1};
        final String report = run(ArchiveCredentialsRig.PEER.supplier(), start);
        assertTrue(report, report.equals("follower floor=" + LEADER_START + " leader=0"));
        assertEquals("the follower purged to the leader's log start", LEADER_START, start[0]);

        final long[] held = {-1};
        final String refused = run(ArchiveCredentialsRig.WRONG_SECRET.supplier(), held);
        assertTrue(refused, refused.startsWith("floor unknown, holding:") && refused.contains("could not be read"));
        assertEquals("a refused read holds the follower's whole log", 0, held[0]);
        ShadowRig.green("follower floor: read the protected leader with the REPLICA credential, refused without it");
    }
}
