// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import io.aeron.archive.client.ArchiveException;
import io.aeron.cluster.client.ClusterException;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * The backup's failure kinds stay apart. Aeron 1.53.1 reports a supplier archive that
 * refuses or fails the bounded live-log replay as a {@code ClusterException("Live log replay failed ...")}
 * (CBA:869, CBA:909-913), not an {@code ArchiveException}; it is {@code backup_replay_failures_total}, a
 * re-bootstrap detector's input, never an "other" reset.
 */
public class BackupEventsTest {

    @Test
    public void aLiveLogReplayRefusalIsAReplayFailure() {
        final BackupEvents e = new BackupEvents(SystemNanoClock.INSTANCE);
        e.onPossibleFailure(new ClusterException("Live log replay failed (replaySessionId=-1): errorMessage=max"
                + " concurrent replays reached 10, errorCode=MAX_REPLAYS"));
        e.onPossibleFailure(new ClusterException("Live log replay failed: ERROR"));
        assertEquals("backup_replay_failures_total counts the supplier's replay refusals", 2, e.replayFailures());
        assertEquals(0, e.otherFailures());
        assertEquals(2, e.resets());
    }

    @Test
    public void theOtherKindsStayApart() {
        final BackupEvents e = new BackupEvents(SystemNanoClock.INSTANCE);
        e.onPossibleFailure(new ClusterException("AUTHENTICATION_REJECTED: Not authorised for BackupQuery"));
        e.onPossibleFailure(new ArchiveException("unknown recording", ArchiveException.UNKNOWN_RECORDING));
        e.onPossibleFailure(new ClusterException("log recording counter unexpectedly unavailable",
                io.aeron.exceptions.AeronException.Category.WARN));
        assertEquals(1, e.authRejected());
        assertEquals(1, e.replayFailures());
        assertEquals(1, e.otherFailures());
    }

    static final String BELOW_START = "Live log replay failed (replaySessionId=-1): errorMessage=requested replay start"
            + " position=1024 is less than recording start position=65536 for recording 0, errorCode=INVALID_POSITION";

    /**
     * A supplier that pruned below the requested position is its own class, counted in a row; a MAX_REPLAYS storm
     * never qualifies and resets the run, as does live log progress.
     */
    @Test
    public void aReplayBelowTheSuppliersStartIsCountedInARow() {
        final BackupEvents e = new BackupEvents(SystemNanoClock.INSTANCE);
        for (int i = 0; i < 3; i++) {
            e.onPossibleFailure(new ClusterException(BELOW_START));
        }
        assertEquals(3, e.replayBelowStart());
        assertEquals(3, e.replayBelowStartConsecutive());
        assertEquals(3, e.replayFailures());
        e.onPossibleFailure(new ClusterException("Live log replay failed (replaySessionId=-1): errorMessage=max"
                + " concurrent replays reached 10, errorCode=MAX_REPLAYS"));
        assertEquals("a MAX_REPLAYS refusal resets the run", 0, e.replayBelowStartConsecutive());
        assertEquals(3, e.replayBelowStart());
        e.onPossibleFailure(new ClusterException(BELOW_START));
        e.onLiveLogProgress(0, 1, 2048);
        assertEquals("live progress resets the run", 0, e.replayBelowStartConsecutive());
        assertEquals(4, e.replayBelowStart());
        assertEquals(false, BackupEvents.isReplayBelowStart("Live log replay failed: ERROR"));
    }

    private static ClusterException refused(final String why) {
        return new ClusterException("Live log replay failed (replaySessionId=-1): errorMessage=" + why
                + ", errorCode=INVALID_POSITION");
    }

    /** Only "no entry begins there" counts towards a new copy of the log; a shorter log of the supplier is shown. */
    @Test
    public void aReplicaAheadOfItsSupplierIsToldFromOneWithAnotherLog() {
        final BackupEvents e = new BackupEvents(SystemNanoClock.INSTANCE);
        final String ahead = "requested replay start position=1024 must be less than the limit position=";
        for (int i = 0; i < 10; i++) {
            e.onPossibleFailure(refused(ahead + "960 for recording 0"));
            e.onPossibleFailure(refused(ahead + "1024 for recording 0")); // level with a recording that was stopped
        }
        assertEquals(20, e.replayAboveLimitConsecutive());
        assertEquals(0, e.replayNoFrameConsecutive());
        e.onPossibleFailure(refused("replayPosition=1024 does not point to a valid frame"));
        e.onPossibleFailure(refused("replayPosition=1024 does not point to a valid frame"));
        assertEquals(2, e.replayNoFrameConsecutive());
        e.onPossibleFailure(refused(ahead + "960 for recording 0"));
        assertEquals("the supplier's log does not reach there after all", 0, e.replayNoFrameConsecutive());
        e.onLiveLogProgress(0, 1, 2048);
        assertEquals(0, e.replayAboveLimitConsecutive());
    }

    /** The feed hears a newly named member snapshot once, a retrieved set, and every reset. */
    @Test
    public void namedRetrievedAndResetsReachTheActivityFeed() {
        final java.util.List<String> lines = new java.util.ArrayList<>();
        final ReplicaActivity a = new ReplicaActivity(64, () -> 1L, lines::add);
        final BackupEvents e = new BackupEvents(SystemNanoClock.INSTANCE);
        e.activity(a);
        final java.util.List<io.aeron.cluster.RecordingLog.Snapshot> named = java.util.List.of(
                new io.aeron.cluster.RecordingLog.Snapshot(11, 2, 0, 65_536, 0, -1),
                new io.aeron.cluster.RecordingLog.Snapshot(12, 2, 0, 65_536, 0, ClusterIdentityCheck.SERVICE_ID));
        e.onBackupResponse(null, null, named);
        e.onBackupResponse(null, null, named); // the same snapshot again: no second event
        assertEquals(1, a.total(ReplicaActivity.Kind.MEMBER_SNAPSHOT_NAMED));
        assertEquals(65_536, a.page(0, 1).events().get(0).position());
        e.onUpdatedRecordingLog(null, java.util.List.of(
                new io.aeron.cluster.RecordingLog.Snapshot(21, 2, 0, 65_536, 0, ClusterIdentityCheck.SERVICE_ID)));
        e.onUpdatedRecordingLog(null, java.util.List.of()); // nothing retrieved: no event
        assertEquals(1, a.total(ReplicaActivity.Kind.MEMBER_SNAPSHOT_RETRIEVED));
        final ReplicaActivity.Event got = a.page(0, 1).events().get(0);
        assertEquals(65_536, got.position());
        org.junit.Assert.assertTrue(got.message(), got.message().contains("rec=21"));
        e.onPossibleFailure(new ClusterException(BELOW_START));
        assertEquals(1, a.total(ReplicaActivity.Kind.BACKUP_RESET));
        assertEquals(3, lines.size());
    }
}
