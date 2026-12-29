// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.util.List;

/** The pruner's package-private seams for tests in other packages (no consensus module behind the pruner). */
public final class PrunerSeams {

    private PrunerSeams() {
    }

    /**
     * Makes {@code pruner} a FOLLOWER (member {@code selfId}) of a leader whose archive answers on
     * {@code leaderArchiveEndpoint}: the members query answers from memory, the retention floor is applied.
     *
     * @param leaderArchiveCredentials what the follower presents to the leader's archive
     * @param recheckOff               the negative control: a pass the retention floor limited leaves no re-check
     *                                 pending
     */
    public static SnapshotLogPruner follower(final SnapshotLogPruner pruner, final int selfId,
                                             final String selfArchiveEndpoint, final int leaderId,
                                             final String leaderArchiveEndpoint,
                                             final io.aeron.security.CredentialsSupplier leaderArchiveCredentials,
                                             final long pollIntervalMs, final long recheckMaxMs,
                                             final boolean recheckOff) {
        final ClusterMemberPositions.Snapshot answer = new ClusterMemberPositions.Snapshot(0, leaderId, selfId,
            List.of(new ClusterMemberPositions.Member(selfId, 0, 0, selfArchiveEndpoint),
                new ClusterMemberPositions.Member(leaderId, 0, 0, leaderArchiveEndpoint)));
        pruner.membersQuery(timeoutMs -> answer, () -> false, leaderArchiveCredentials)
            .retentionFloor(SnapshotLogPruner.FloorMode.APPLY, TestSettings.RETENTION_MEMBER_WAIT_MS,
                TestSettings.RETENTION_MEMBER_WAIT_BYTES)
            .probeTimeoutMs(TestSettings.RETENTION_PROBE_TIMEOUT_MS)
            .pollIntervalMs(pollIntervalMs)
            .recheckMaxMs(recheckMaxMs);
        pruner.recheckOff = recheckOff;
        return pruner;
    }

    /**
     * As {@link #follower}, with the members query given (it may name no leader) and the sticky refusal's negative
     * control: {@code refusalStickyOff} forgets a refused credential after its own pass.
     */
    public static SnapshotLogPruner followerQuery(final SnapshotLogPruner pruner,
                                                  final java.util.function.LongFunction<ClusterMemberPositions.Snapshot>
                                                      query,
                                                  final io.aeron.security.CredentialsSupplier leaderArchiveCredentials,
                                                  final long pollIntervalMs, final long recheckMaxMs,
                                                  final boolean refusalStickyOff) {
        pruner.membersQuery(query, () -> false, leaderArchiveCredentials)
            .retentionFloor(SnapshotLogPruner.FloorMode.APPLY, 1, 1)
            .probeTimeoutMs(TestSettings.RETENTION_PROBE_TIMEOUT_MS)
            .pollIntervalMs(pollIntervalMs)
            .recheckMaxMs(recheckMaxMs);
        pruner.refusalStickyOff = refusalStickyOff;
        return pruner;
    }

    /** A members answer: {@code selfId} at {@code selfEndpoint}, {@code leaderId} (-1: none) at its endpoint. */
    public static ClusterMemberPositions.Snapshot members(final int selfId, final String selfEndpoint,
                                                         final int leaderId, final int otherId,
                                                         final String otherEndpoint) {
        return new ClusterMemberPositions.Snapshot(0, leaderId, selfId,
            List.of(new ClusterMemberPositions.Member(selfId, 0, 0, selfEndpoint),
                new ClusterMemberPositions.Member(otherId, 0, 0, otherEndpoint)));
    }

    /**
     * Wires {@code watermark} into {@code pruner} with a commit position from memory (no consensus module here).
     *
     * @param offBoxOff the negative control: the pass takes the lowest of the other floors only
     */
    public static SnapshotLogPruner offBox(final SnapshotLogPruner pruner, final OffBoxWatermark watermark,
                                           final java.util.function.LongSupplier commitPosition,
                                           final long pollIntervalMs, final long recheckMaxMs,
                                           final boolean offBoxOff) {
        pruner.offBoxWatermark(watermark).commitPosition(commitPosition).pollIntervalMs(pollIntervalMs)
            .recheckMaxMs(recheckMaxMs);
        pruner.offBoxOff = offBoxOff;
        return pruner;
    }

    /** How often {@code pruner} wakes, and the bound of its re-check. */
    public static SnapshotLogPruner paces(final SnapshotLogPruner pruner, final long pollIntervalMs,
                                          final long recheckMaxMs) {
        return pruner.pollIntervalMs(pollIntervalMs).recheckMaxMs(recheckMaxMs);
    }

    /**
     * Gives {@code pruner} a retention floor that cannot be worked out and whose member wait has already passed:
     * the retention floor answers "no constraint" from the first pass on.
     */
    public static SnapshotLogPruner retentionFloorGivenUp(final SnapshotLogPruner pruner) {
        return pruner.membersQuery(timeoutMs -> null, () -> true, ArchiveCredentialsRig.PEER.archiveSupplier())
            .retentionFloor(SnapshotLogPruner.FloorMode.APPLY, 1, 1);
    }

    /**
     * Makes {@code pruner} the LEADER (member 0) of a cluster whose member 1 is alive at {@code laggingPosition}: the
     * retention floor holds the log for it, for the member wait of {@link TestSettings}.
     */
    public static SnapshotLogPruner leaderOfALaggingMember(final SnapshotLogPruner pruner, final long ownPosition,
                                                           final long laggingPosition, final boolean heard) {
        final long nowNs = 1_000_000_000L;
        final long appendedNs = heard ? nowNs : 0; // 0: this leader has not heard from it in this term
        return pruner.membersQuery(timeoutMs -> new ClusterMemberPositions.Snapshot(nowNs, 0, 0,
                List.of(new ClusterMemberPositions.Member(0, ownPosition, nowNs, null),
                    new ClusterMemberPositions.Member(1, laggingPosition, appendedNs, null))), () -> true,
                ArchiveCredentialsRig.PEER.archiveSupplier())
            .retentionFloor(SnapshotLogPruner.FloorMode.APPLY, TestSettings.RETENTION_MEMBER_WAIT_MS,
                TestSettings.RETENTION_MEMBER_WAIT_BYTES);
    }

    /** Makes {@code pruner} the LEADER of a member that has everything; it hears so while {@code answers}. */
    public static SnapshotLogPruner leaderThatHears(final SnapshotLogPruner pruner, final long position,
                                                    final java.util.function.BooleanSupplier answers) {
        final long nowNs = 1_000_000_000L;
        return pruner.membersQuery(timeoutMs -> !answers.getAsBoolean() ? null
                : new ClusterMemberPositions.Snapshot(nowNs, 0, 0,
                List.of(new ClusterMemberPositions.Member(0, position, nowNs, null),
                    new ClusterMemberPositions.Member(1, position, nowNs, null))), () -> true,
                ArchiveCredentialsRig.PEER.archiveSupplier())
            .retentionFloor(SnapshotLogPruner.FloorMode.APPLY, TestSettings.RETENTION_MEMBER_WAIT_MS,
                TestSettings.RETENTION_MEMBER_WAIT_BYTES)
            .pollIntervalMs(50).recheckMaxMs(200);
    }

    /** Stops {@code pruner} and waits for its thread, whose archive client must not outlive the test's media driver. */
    public static void stopped(final SnapshotLogPruner pruner) {
        final Thread thread = pruner.thread;
        pruner.stop();
        if (thread != null) {
            try {
                thread.join(20_000);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** The negative control of the hold's limit: the hold has no end while {@code off}. */
    public static void holdLimitOff(final boolean off) {
        OffBoxWatermark.limitOffForTest = off;
    }

    /** What {@code pruner} says about its health when its last wake is {@code ageMs} old. */
    public static String healthAt(final SnapshotLogPruner pruner, final long ageMs) {
        return pruner.healthProblem(ageMs);
    }

    /** Runs the watermark tool; fails the test on any exit but 0. */
    public static void tool(final String... args) {
        final java.io.ByteArrayOutputStream err = new java.io.ByteArrayOutputStream();
        final int exit = OffBoxWatermarkTool.run(args, new java.io.PrintStream(new java.io.ByteArrayOutputStream()),
            new java.io.PrintStream(err), System::currentTimeMillis);
        if (exit != 0) {
            throw new IllegalStateException("OffBoxWatermarkTool " + String.join(" ", args) + " exited " + exit
                + ": " + err);
        }
    }
}
