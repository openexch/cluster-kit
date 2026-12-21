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
    /** {@code [RETENTION] CRITICAL} refusal lines the pruner wrote in the current run. */
    private static final java.util.concurrent.atomic.AtomicInteger CRITICAL_REFUSALS =
            new java.util.concurrent.atomic.AtomicInteger();

    /**
     * One follower pruner next to a protected leader archive (or, {@code leaderUp=false}, a port nobody answers on).
     * {@code bounded}: the member wait is 1 ms and 1 byte, so an UNKNOWN floor gives up on its first pass.
     * Returns the pruner's report after the first floor read, or after two re-checks when {@code rechecks}.
     */
    private static String run(final CredentialsSupplier credentials, final boolean leaderUp, final boolean bounded,
                              final boolean rechecks, final long[] followerStart) throws Exception {
        final int leaderPort = PullRig.freeUdpPort();
        try (FloorRig leader = new FloorRig(FloorRig.Service.STUB, leaderUp ? leaderPort : 0, true);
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
            if (bounded) {
                pruner.retentionFloor(SnapshotLogPruner.FloorMode.APPLY, 1, 1);
            }
            final java.io.PrintStream err = System.err;
            CRITICAL_REFUSALS.set(0);
            System.setErr(new java.io.PrintStream(new java.io.OutputStream() {
                private final StringBuilder line = new StringBuilder();

                @Override
                public void write(final int b) {
                    err.write(b);
                    if (b == '\n') {
                        final String l = line.toString();
                        if (l.startsWith("[RETENTION] CRITICAL: holding the whole log")
                                && l.contains("authentication rejected")) {
                            CRITICAL_REFUSALS.incrementAndGet();
                        }
                        line.setLength(0);
                    } else {
                        line.append((char)b);
                    }
                }
            }, true));
            pruner.start();
            try {
                await(() -> pruner.lastWatermarkReport() != null, "the first floor read");
                if (pruner.lastWatermarkReport().startsWith("follower floor=")) {
                    await(() -> follower.logStart() == LEADER_START, "the follower's purge to the leader's start");
                } else if (pruner.lastWatermarkReport().startsWith("floor unknown, bound passed")) {
                    await(() -> follower.logStart() > 0, "the follower's purge to its own snapshot");
                }
                if (rechecks) {
                    // the re-check reads the floor again on its backoff: every read says CRITICAL again
                    await(() -> CRITICAL_REFUSALS.get() >= 3, "three CRITICAL refusal lines (re-checks)");
                }
                followerStart[0] = follower.logStart();
                return pruner.lastWatermarkReport() + " | lastError=" + pruner.lastError();
            } finally {
                pruner.stop();
                System.setErr(err);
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
        final String report = run(ArchiveCredentialsRig.PEER.archiveSupplier(), true, false, false, start);
        assertTrue(report, report.startsWith("follower floor=" + LEADER_START + " leader=0"));
        assertEquals("the follower purged to the leader's log start", LEADER_START, start[0]);
        ShadowRig.green("follower floor: read the protected leader with the REPLICA credential");
    }

    /**
     * A refused credential is a configuration error: the follower holds its whole log past the member wait, on every
     * pass, and names the rejection. The control: a leader that does not answer, under the same 1 ms / 1 byte member
     * wait, is given up on and the follower purges to its own snapshot (the bound the refusal must not take).
     */
    @Test
    public void aRefusedCredentialHoldsTheWholeLogWithNoBound() throws Exception {
        final long[] held = {-1};
        final String refused = run(ArchiveCredentialsRig.WRONG_SECRET.archiveSupplier(), true, true, true, held);
        assertTrue(refused, refused.startsWith("floor refused, holding:")
                && refused.contains("authentication rejected") && refused.contains("localhost:")
                && refused.contains("lastError=retention floor refused:"));
        assertEquals("a refused read holds the follower's whole log past the member wait", 0, held[0]);
        assertTrue("CRITICAL on every read: " + CRITICAL_REFUSALS.get(), CRITICAL_REFUSALS.get() >= 3);

        final long[] givenUp = {-1};
        final String down = run(ArchiveCredentialsRig.PEER.archiveSupplier(), false, true, false, givenUp);
        assertTrue(down, down.startsWith("floor unknown, bound passed:") && !down.contains("authentication"));
        assertTrue("control: an unknown floor past the same bound purges to the own snapshot", givenUp[0] > 0);
        ShadowRig.green("follower floor: a refused credential held the whole log past the member wait ("
                + "unknown floor control purged to " + givenUp[0] + ")");
    }

    /**
     * G1: the refusal is sticky. A refused read, then ONE pass with no leader (an election): the floor is unknown
     * and the log grew past the 1-byte member wait, yet the follower still holds its whole log and names the earlier
     * refusal. Then the credential is fixed: the next read succeeds and the follower purges to the leader's start.
     * The control forgets the refusal after its own pass: the leaderless pass gives up and purges to the own
     * snapshot.
     */
    private static long stickyRun(final boolean stickyOff, final String[] report) throws Exception {
        final int leaderPort = PullRig.freeUdpPort();
        try (FloorRig leader = new FloorRig(FloorRig.Service.STUB, leaderPort, true);
             FloorRig follower = new FloorRig()) {
            leader.archive().purgeSegments(leader.logRecordingId, LEADER_START);
            final String leaderEp = "localhost:" + leaderPort;
            final java.util.concurrent.atomic.AtomicReference<com.openexchange.cluster.ClusterMemberPositions.Snapshot>
                    answer = new java.util.concurrent.atomic.AtomicReference<>(
                    PrunerSeams.members(1, "localhost:1", 0, 0, leaderEp));
            final java.util.concurrent.atomic.AtomicReference<CredentialsSupplier> credential =
                    new java.util.concurrent.atomic.AtomicReference<>(ArchiveCredentialsRig.WRONG_SECRET.archiveSupplier());
            final CredentialsSupplier switching = new CredentialsSupplier() {
                @Override
                public byte[] encodedCredentials() {
                    return credential.get().encodedCredentials();
                }

                @Override
                public byte[] onChallenge(final byte[] encodedChallenge) {
                    return credential.get().onChallenge(encodedChallenge);
                }
            };
            final java.util.concurrent.atomic.AtomicBoolean firstPass = new java.util.concurrent.atomic.AtomicBoolean(true);
            final SnapshotLogPruner pruner = PrunerSeams.followerQuery(new SnapshotLogPruner(follower.clusterDir,
                    new AeronArchive.Context()
                            .aeronDirectoryName(follower.rig.fixture.aeronDirectoryName())
                            .controlRequestChannel("aeron:ipc")
                            .controlResponseChannel("aeron:ipc"),
                    follower.rig.fixture.aeron().countersReader(), 0, () -> true)
                    .wake(() -> firstPass.getAndSet(false)),
                    timeoutMs -> answer.get(), switching, POLL_MS, RECHECK_MAX_MS, stickyOff);
            pruner.start();
            try {
                await(() -> pruner.lastWatermarkReport() != null
                        && pruner.lastWatermarkReport().startsWith("floor refused"), "the refused read");
                assertEquals(0, follower.logStart());
                // one election: the members query names no leader
                answer.set(PrunerSeams.members(1, "localhost:1", -1, 0, leaderEp));
                await(() -> {
                    final String r = pruner.lastWatermarkReport();
                    return r != null && (r.contains("; now: ") || r.startsWith("floor unknown"));
                }, "a leaderless pass");
                report[0] = pruner.lastWatermarkReport();
                final long afterLeaderless = follower.logStart();
                if (afterLeaderless == 0) {
                    // the credential is fixed and the leader is back: the next read is the normal floor
                    credential.set(ArchiveCredentialsRig.PEER.archiveSupplier());
                    answer.set(PrunerSeams.members(1, "localhost:1", 0, 0, leaderEp));
                    await(() -> follower.logStart() == LEADER_START, "the purge to the leader's start");
                    assertTrue(pruner.lastWatermarkReport(),
                            pruner.lastWatermarkReport().startsWith("follower floor=" + LEADER_START));
                    assertTrue(String.valueOf(pruner.lastError()), pruner.lastError() == null
                            || !pruner.lastError().contains("refused"));
                } else {
                    await(() -> follower.logStart() > 0, "the control's purge");
                }
                return afterLeaderless;
            } finally {
                pruner.stop();
            }
        }
    }

    @Test
    public void aRefusalStaysStickyThroughALeaderlessPass() throws Exception {
        final String[] report = {null};
        final long held = stickyRun(false, report);
        assertEquals("a leaderless pass after a refusal purged: " + report[0], 0, held);
        assertTrue(report[0], report[0].startsWith("floor refused, holding:")
                && report[0].contains("authentication rejected") && report[0].contains("; now: "));

        final String[] control = {null};
        final long purged = stickyRun(true, control);
        assertTrue("control (refusal not sticky): the leaderless pass gave up and purged, report " + control[0],
                purged > 0 && control[0].startsWith("floor unknown, bound passed"));
        ShadowRig.green("follower floor: refusal sticky through a leaderless pass; control purged to " + purged);
    }
}
