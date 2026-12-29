// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import io.aeron.archive.client.ArchiveException;
import io.aeron.cluster.ClusterBackupEventsListener;
import io.aeron.cluster.ClusterMember;
import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.NanoClock;

import java.util.List;
import java.util.Objects;

/**
 * {@link ClusterBackupEventsListener} into volatile fields and counters. Called on the backup agent's
 * thread; read by the follower, the readiness probe and {@code /metrics}. The failure kinds are kept apart: an
 * {@code AUTHENTICATION_REJECTED} is {@code backup_auth_rejected_total}, never "no supplier"; an archive error on the
 * supplier side (a refused or failed replay) is {@code backup_replay_failures_total}. An optional delegate (a test's
 * listener) is called after the fields are updated.
 */
public final class BackupEvents implements ClusterBackupEventsListener {

    /** The text CBA:869 and CBA:911 start a supplier replay refusal with (MAX_REPLAYS, a pruned position, ...). */
    static final String LIVE_LOG_REPLAY_FAILED = "Live log replay failed";
    /** The supplier archive's replay-before-start text (AC:2270-2275, ArchiveException:262-263). */
    static final String REPLAY_BEFORE_START = "is less than recording start position";

    /** The supplier archive's texts for a position above the leader's commit, and for one where no entry begins. */
    static final String REPLAY_ABOVE_LIMIT = "must be less than the limit position";
    static final String REPLAY_NO_FRAME = "does not point to a valid frame";

    private final NanoClock clock;
    private final ClusterBackupEventsListener delegate;

    private volatile long queries;
    private volatile long responses;
    private volatile long resets;
    private volatile long authRejected;
    private volatile long replayFailures;
    /** Replay refusals because the supplier pruned below the requested position: total and in a row. */
    private volatile long replayBelowStart;
    private volatile long replayBelowStartConsecutive;
    /** Refusals in a row because no entry of the supplier's log begins where this replica's log ends. */
    private volatile long replayNoFrameConsecutive;
    /** Refusals in a row because the supplier's log is shorter than this replica's. */
    private volatile long replayAboveLimitConsecutive;
    private volatile long otherFailures;
    private volatile boolean authRejectedSinceResponse;
    private volatile String lastFailure;
    private volatile long lastFailureNs = -1;
    private volatile int supplierMemberId = -1;
    private volatile boolean supplierIsLeader;
    private volatile boolean supplierWasLeaderEver;
    private volatile int leaderMemberId = -1;
    private volatile long lastResponseNs = -1;
    private volatile long snapshotsToRetrieve;
    /** The newest service-0 member snapshot position a response named, -1 before (retrieved or not). */
    private volatile long newestReportedServiceSnapshot = -1;
    /** The newest service-0 member snapshot a response named (kept when a later response names none). */
    private volatile GenesisGuard.Named newestNamed;
    /** The local recording id of each retrieved service-0 snapshot, keyed by its position and term. */
    private final java.util.concurrent.ConcurrentHashMap<String, Long> retrievedCopies =
            new java.util.concurrent.ConcurrentHashMap<>();
    private volatile long recordingLogUpdates;
    private volatile long snapshotsRetrieved;
    private volatile long liveRecordingId = -1;
    private volatile int liveCounterId = -1;
    private volatile long liveLogPosition = -1;
    private volatile long lastLiveProgressNs = -1;
    /** The activity feed, or null. */
    private volatile ReplicaActivity activity;

    public BackupEvents(final NanoClock clock) {
        this(clock, null);
    }

    public BackupEvents(final NanoClock clock, final ClusterBackupEventsListener delegate) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.delegate = delegate;
    }

    /** The replica's activity feed: resets, named and retrieved member snapshots. */
    public void activity(final ReplicaActivity activity) {
        this.activity = Objects.requireNonNull(activity, "activity");
    }

    private void report(final ReplicaActivity.Kind kind, final long position, final String message) {
        final ReplicaActivity a = activity;
        if (a != null) {
            a.emit(kind, position, message);
        }
    }

    @Override
    public void onBackupQuery() {
        queries++;
        if (delegate != null) {
            delegate.onBackupQuery();
        }
    }

    @Override
    public void onPossibleFailure(final Exception ex) {
        resets++;
        lastFailure = String.valueOf(ex);
        lastFailureNs = clock.nanoTime();
        final String text = String.valueOf(ex.getMessage());
        if (isReplayRefusal(text, REPLAY_NO_FRAME)) {
            replayNoFrameConsecutive++;
        } else if (isReplayRefusal(text, REPLAY_ABOVE_LIMIT)) {
            replayNoFrameConsecutive = 0;
            replayAboveLimitConsecutive++;
        }
        if (text.contains("AUTHENTICATION_REJECTED")) {
            replayBelowStartConsecutive = 0;
            authRejected++;
            authRejectedSinceResponse = true;
            System.err.println("[REPLICA-BACKUP] AUTHENTICATION_REJECTED by a member (#" + authRejected + "): " + text
                    + " (a REPLICA credential missing from the members' key table, or a wrong backup proof)");
        } else if (ex instanceof ArchiveException || text.contains(LIVE_LOG_REPLAY_FAILED)) {
            // the supplier's archive refused or failed the bounded replay: Aeron 1.53.1 and 1.54.3 wrap that refusal
            // in a ClusterException "Live log replay failed ..." (CBA:869, CBA:909-913), not an ArchiveException
            replayFailures++;
            if (isReplayBelowStart(text)) {
                replayBelowStart++;
                replayBelowStartConsecutive++;
                System.err.println("[REPLICA-BACKUP] supplier pruned below the requested replay position (#"
                        + replayBelowStart + ", " + replayBelowStartConsecutive + " in a row): " + ex);
            } else {
                replayBelowStartConsecutive = 0;
                System.err.println("[REPLICA-BACKUP] supplier archive failure (#" + replayFailures + "): " + ex);
            }
        } else {
            replayBelowStartConsecutive = 0;
            otherFailures++;
            System.err.println("[REPLICA-BACKUP] backup reset: " + ex);
        }
        report(ReplicaActivity.Kind.BACKUP_RESET, liveLogPosition, "backup cycle reset (#" + resets + "): " + ex);
        if (delegate != null) {
            delegate.onPossibleFailure(ex);
        }
    }

    @Override
    public void onBackupResponse(final ClusterMember[] clusterMembers, final ClusterMember logSourceMember,
                                 final List<RecordingLog.Snapshot> snapshotsToRetrieve) {
        responses++;
        lastResponseNs = clock.nanoTime();
        authRejectedSinceResponse = false;
        if (logSourceMember != null) {
            supplierMemberId = logSourceMember.id();
            supplierIsLeader = logSourceMember.isLeader();
            supplierWasLeaderEver |= supplierIsLeader;
        }
        if (clusterMembers != null) {
            for (final ClusterMember m : clusterMembers) {
                if (m.isLeader()) {
                    leaderMemberId = m.id();
                }
            }
        }
        this.snapshotsToRetrieve = snapshotsToRetrieve == null ? 0 : snapshotsToRetrieve.size();
        if (snapshotsToRetrieve != null) {
            RecordingLog.Snapshot newest = null;
            for (final RecordingLog.Snapshot s : snapshotsToRetrieve) {
                if (s.serviceId() == ClusterIdentityCheck.SERVICE_ID) {
                    if (s.logPosition() > newestReportedServiceSnapshot) {
                        newestReportedServiceSnapshot = s.logPosition();
                    }
                    if (newest == null || s.logPosition() > newest.logPosition()) {
                        newest = s;
                    }
                }
            }
            final GenesisGuard.Named was = newestNamed;
            if (newest != null && (was == null || was.position() != newest.logPosition()
                    || was.leadershipTermId() != newest.leadershipTermId())) {
                newestNamed = new GenesisGuard.Named(newest.logPosition(), newest.leadershipTermId(),
                        newest.termBaseLogPosition());
                report(ReplicaActivity.Kind.MEMBER_SNAPSHOT_NAMED, newest.logPosition(), "member "
                        + supplierMemberId + (supplierIsLeader ? " (leader)" : " (leader is member " + leaderMemberId
                        + ")") + " names its snapshot at " + newest.logPosition() + " in term "
                        + newest.leadershipTermId() + "; " + snapshotsToRetrieve.size() + " recordings to retrieve");
            }
        }
        if (delegate != null) {
            delegate.onBackupResponse(clusterMembers, logSourceMember, snapshotsToRetrieve);
        }
    }

    @Override
    public void onUpdatedRecordingLog(final RecordingLog recordingLog,
                                      final List<RecordingLog.Snapshot> snapshotsRetrieved) {
        recordingLogUpdates++;
        this.snapshotsRetrieved += snapshotsRetrieved == null ? 0 : snapshotsRetrieved.size();
        if (snapshotsRetrieved != null) {
            long position = -1;
            for (final RecordingLog.Snapshot s : snapshotsRetrieved) {
                position = Math.max(position, s.logPosition());
                if (s.serviceId() == ClusterIdentityCheck.SERVICE_ID) {
                    retrievedCopies.put(key(s.logPosition(), s.leadershipTermId()), s.recordingId());
                }
            }
            if (!snapshotsRetrieved.isEmpty()) {
                final StringBuilder recs = new StringBuilder();
                for (final RecordingLog.Snapshot s : snapshotsRetrieved) {
                    recs.append(recs.isEmpty() ? "" : ", ").append("service ").append(s.serviceId()).append(" rec=")
                            .append(s.recordingId());
                }
                report(ReplicaActivity.Kind.MEMBER_SNAPSHOT_RETRIEVED, position, "retrieved the member snapshot set"
                        + " at " + position + " into this archive (" + recs + ")");
            }
        }
        if (delegate != null) {
            delegate.onUpdatedRecordingLog(recordingLog, snapshotsRetrieved);
        }
    }

    @Override
    public void onLiveLogProgress(final long recordingId, final long recordingPosCounterId, final long logPosition) {
        replayBelowStartConsecutive = 0; // the supplier replays again
        replayNoFrameConsecutive = 0;
        replayAboveLimitConsecutive = 0;
        liveRecordingId = recordingId;
        liveCounterId = (int)recordingPosCounterId;
        liveLogPosition = logPosition;
        lastLiveProgressNs = clock.nanoTime();
        if (delegate != null) {
            delegate.onLiveLogProgress(recordingId, recordingPosCounterId, logPosition);
        }
    }

    /**
     * The newest member service snapshot position a BackupResponse named, -1 before. A failed backup
     * cycle never records it in the RecordingLog, so the alignment trust reads it here to start its verify wait.
     */
    public long newestReportedServiceSnapshot() {
        return newestReportedServiceSnapshot;
    }

    /** The newest service-0 member snapshot a backup response named, null before. */
    GenesisGuard.Named newestNamed() {
        return newestNamed;
    }

    /** The local recording id the backup recorded for the retrieved snapshot at {@code position} of a term, -1. */
    long retrievedCopy(final long position, final long leadershipTermId) {
        return retrievedCopies.getOrDefault(key(position, leadershipTermId), -1L);
    }

    private static String key(final long position, final long leadershipTermId) {
        return position + ":" + leadershipTermId;
    }

    public long queries() {
        return queries;
    }

    public long responses() {
        return responses;
    }

    /** {@code onPossibleFailure} calls: each is followed by a backup reset (CBA:303-312). */
    public long resets() {
        return resets;
    }

    public long authRejected() {
        return authRejected;
    }

    public long replayFailures() {
        return replayFailures;
    }

    /**
     * A supplier replay refusal because the supplier's log starts above the requested position: the wrapper text of
     * CBA:909-914 ({@code Live log replay failed ... errorCode=INVALID_POSITION}) around the archive's replay-before-start
     * message. A MAX_REPLAYS refusal or any other code never matches.
     */
    static boolean isReplayBelowStart(final String text) {
        return text != null && text.contains(LIVE_LOG_REPLAY_FAILED) && text.contains("errorCode=INVALID_POSITION")
                && text.contains(REPLAY_BEFORE_START);
    }

    private static boolean isReplayRefusal(final String text, final String why) {
        return text.contains(LIVE_LOG_REPLAY_FAILED) && text.contains("errorCode=INVALID_POSITION")
                && text.contains(why);
    }

    /**
     * Refusals in a row because no entry begins at the requested position. The archive looks at the entry only when its
     * log goes on past that position, and a member answers a backup only outside an election; a healthy replica ends
     * where an entry ends, and there the next one begins. A reset of another kind in between does not end the row.
     */
    public long replayNoFrameConsecutive() {
        return replayNoFrameConsecutive;
    }

    /**
     * Refusals in a row because the requested position is above the supplier's commit, or the supplier has just stopped
     * its recording there. That says nothing about the history: a healthy replica can be ahead of a new leader's
     * commit, or level with one that begins an election. It is shown and never acted on.
     */
    public long replayAboveLimitConsecutive() {
        return replayAboveLimitConsecutive;
    }

    /** {@code shadow_replica_backup_replay_below_start_total}. */
    public long replayBelowStart() {
        return replayBelowStart;
    }

    /** Replay-below-start refusals in a row (reset by any other failure and by live log progress). */
    public long replayBelowStartConsecutive() {
        return replayBelowStartConsecutive;
    }

    public long otherFailures() {
        return otherFailures;
    }

    public boolean authRejectedSinceResponse() {
        return authRejectedSinceResponse;
    }

    public String lastFailure() {
        return lastFailure;
    }

    public long lastFailureNs() {
        return lastFailureNs;
    }

    public int supplierMemberId() {
        return supplierMemberId;
    }

    public boolean supplierIsLeader() {
        return supplierIsLeader;
    }

    /** Whether any response in this process named the leader as the log supplier (the FOLLOWER supplier assertion). */
    public boolean supplierWasLeaderEver() {
        return supplierWasLeaderEver;
    }

    public int leaderMemberId() {
        return leaderMemberId;
    }

    public long lastResponseNs() {
        return lastResponseNs;
    }

    public long snapshotsToRetrieve() {
        return snapshotsToRetrieve;
    }

    public long recordingLogUpdates() {
        return recordingLogUpdates;
    }

    public long snapshotsRetrieved() {
        return snapshotsRetrieved;
    }

    /** L as the backup last reported it, -1 before the first {@code onLiveLogProgress}. */
    public long liveRecordingId() {
        return liveRecordingId;
    }

    public int liveCounterId() {
        return liveCounterId;
    }

    public long liveLogPosition() {
        return liveLogPosition;
    }

    public long lastLiveProgressNs() {
        return lastLiveProgressNs;
    }
}
