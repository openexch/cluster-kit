// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;

import java.io.File;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Reclaims the core engine's archive disk after cluster snapshots.
 *
 * Aeron snapshots do NOT truncate the cluster log — they only ADD recordings
 * (consensus module state + service state) plus a recording.log entry. Disk
 * reclamation is a separate, explicit archive operation, and until this class
 * existed the core had none: its log grew forever. On 2026-07-25 that filled
 * /dev/shm, the archive began failing writes with "No space left on device",
 * core nodes terminated, the settlement bridge could no longer map a journal
 * replay image, and the money path stopped for seventeen hours. A bigger box
 * only moves that day further out. This is what removes it.
 *
 * What it does: purge whole log segment files below the latest valid snapshot
 * position (recovery = latest snapshot + log replay from its position, so the
 * log below that point is never needed by this node again).
 *
 * Snapshot recordings themselves are deliberately NOT purged: Aeron recovery
 * selects the snapshot to replay by the recording.log {@code isValid} flag without
 * checking the archive, so purging a recording while its recording.log entry remains
 * valid breaks recover-from-snapshot ("unknown recording id"). Snapshot recordings are
 * tiny (serialized state); the reclaimable disk is the log segments. A post-run check
 * verifies every referenced snapshot recording still resolves in the archive.
 *
 * Runs only inside the engine, on the member's own archive client: the
 * {@link SnapshotLogPruner} calls {@link #purgeBelow} with the lowest of the
 * member's floors (retention floor, off-box watermark, shadow floor). There is
 * no command line entry point. A member archive admits a purge only from the
 * engine's own owner session, so a tool outside the engine could not purge it,
 * and it must not: a purge from outside bypasses every floor the pruner applies.
 * A member that was offline during the snapshot cannot log-catch-up across
 * purged segments and must be reseeded from a snapshot; the retention floor is
 * what keeps a live member from being stranded that way.
 *
 * Loud-limits principle: every action and every skipped action is reported.
 */
public final class ArchiveHousekeeping {

    /** Outcome of a housekeeping run, for reporting and assertions. */
    public static final class Result {
        public final long logRecordingId;
        public final long previousStartPosition;
        /** Where the log starts after the run: {@link #previousStartPosition} when nothing was purged. */
        public final long newStartPosition;
        public final long segmentsPurged;
        public final long logBytesReclaimed;
        public final int errors;
        /** The log recording's segment file length: the least a purge removes. */
        public final long segmentFileLength;

        Result(final long logRecordingId, final long previousStartPosition,
               final long newStartPosition, final long segmentsPurged, final int errors,
               final long segmentFileLength) {
            this.logRecordingId = logRecordingId;
            this.previousStartPosition = previousStartPosition;
            this.newStartPosition = newStartPosition;
            this.segmentsPurged = segmentsPurged;
            this.logBytesReclaimed = newStartPosition - previousStartPosition;
            this.errors = errors;
            this.segmentFileLength = segmentFileLength;
        }

        @Override
        public String toString() {
            return "Result{logRecordingId=" + logRecordingId
                    + ", previousStartPosition=" + previousStartPosition
                    + ", newStartPosition=" + newStartPosition
                    + ", segmentsPurged=" + segmentsPurged
                    + ", logBytesReclaimed=" + logBytesReclaimed
                    + ", errors=" + errors + "}";
        }
    }

    private ArchiveHousekeeping() {
    }

    /**
     * Purge whole log segments below {@code watermark}, never above the latest
     * valid snapshot.
     *
     * <p>The watermark is the caller's answer to "what has every consumer already
     * passed?" - the slowest live member, the backup, and the position durably
     * stored in S3. The snapshot bound stays because recovery on THIS node needs
     * everything above it; the watermark bounds it further for everyone else.
     *
     * <p>Passing {@link Long#MAX_VALUE} means "no external constraint": the
     * purge stops at the latest valid snapshot alone.
     *
     * @param watermark lowest position any consumer still needs
     */
    public static Result purgeBelow(final File clusterDir, final AeronArchive archive,
                                    final long watermark) {
        return purgeBelow(clusterDir, archive, watermark, (recordingId, previousStart, newStart) -> { });
    }

    /** Told that the log's start is about to move, before the archive is asked to purge. */
    interface BeforePurge {
        void moving(long logRecordingId, long previousStartPosition, long newStartPosition);
    }

    /** As above; {@code before} runs right before a purge that removes something. */
    static Result purgeBelow(final File clusterDir, final AeronArchive archive, final long watermark,
                             final BeforePurge before) {
        final List<RecordingLog.Entry> snapshotEntries = new ArrayList<>();
        final long logRecordingId;
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            for (final RecordingLog.Entry entry : recordingLog.entries()) {
                if (entry.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && entry.isValid) {
                    snapshotEntries.add(entry);
                }
            }
            logRecordingId = recordingLog.findLastTermRecordingId();
        }

        if (logRecordingId == -1) {
            throw new IllegalStateException(
                    "[HOUSEKEEPING] No cluster log recording found in " + clusterDir);
        }

        final long[] descriptor = new long[3]; // startPosition, segmentFileLength, termBufferLength
        final int found = archive.listRecording(logRecordingId,
                (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp,
                 startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                 mtuLength, sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) -> {
                    descriptor[0] = startPosition;
                    descriptor[1] = segmentFileLength;
                    descriptor[2] = termBufferLength;
                });
        if (found == 0) {
            throw new IllegalStateException(
                    "[HOUSEKEEPING] Log recording " + logRecordingId + " not found in archive");
        }
        final long startPosition = descriptor[0];

        if (snapshotEntries.isEmpty()) {
            System.out.println("[HOUSEKEEPING] No valid snapshot — nothing reclaimable. "
                    + "Take a snapshot first; the log below it can then be purged.");
            return new Result(logRecordingId, startPosition, startPosition, 0, 0, descriptor[1]);
        }

        // Snapshot groups: entries sharing a logPosition (consensus module + each service)
        final List<Long> groupPositions = snapshotEntries.stream()
                .map(e -> e.logPosition)
                .distinct()
                .sorted(Comparator.reverseOrder())
                .toList();
        final long latestSnapshotPosition = groupPositions.get(0);

        // The purge point is the LOWER of what this node needs (its newest
        // snapshot) and what every other consumer has already passed. Ignoring
        // the second is how housekeeping strands a member that was behind
        // (match#35) and how it can delete log that S3 has not stored yet.
        final long purgePosition = Math.min(latestSnapshotPosition, watermark);
        if (purgePosition < latestSnapshotPosition) {
            System.out.println("[HOUSEKEEPING] Watermark holds the purge at " + purgePosition
                    + " (snapshot is at " + latestSnapshotPosition + "): a consumer has not"
                    + " passed it yet. Reclaiming less on purpose.");
        }

        // Purge whole log segments below the purge position. The segment base of a purge position below the log's start
        // is below it too: nothing is purged then, and the log still starts where it did.
        final long purgeTo = AeronArchive.segmentFileBasePosition(
                startPosition, purgePosition, (int) descriptor[2], (int) descriptor[1]);

        long segmentsPurged = 0;
        long newStartPosition = startPosition;
        if (purgeTo > startPosition) {
            before.moving(logRecordingId, startPosition, purgeTo);
            segmentsPurged = archive.purgeSegments(logRecordingId, purgeTo);
            newStartPosition = purgeTo;
            System.out.println("[HOUSEKEEPING] Purged " + segmentsPurged + " log segment(s): "
                    + "recordingId=" + logRecordingId
                    + " startPosition " + startPosition + " -> " + purgeTo
                    + " (" + (purgeTo - startPosition) + " bytes reclaimed, "
                    + "purge point " + purgePosition
                    + ", snapshot at " + latestSnapshotPosition + ")");
        } else {
            System.out.println("[HOUSEKEEPING] No whole log segment below purge position "
                    + purgePosition + " (startPosition=" + startPosition
                    + ", segmentFileLength=" + descriptor[1] + ") — nothing purged. "
                    + "Smaller segmentFileLength reclaims sooner.");
        }

        // Safety net: every valid snapshot recording the recording.log still references MUST resolve
        // in the archive, or recover-from-snapshot will crash. Verify and report loudly — this is the
        // exact invariant whose violation == the recovery bug, and it catches an already-corrupted node.
        int errors = 0;
        for (final RecordingLog.Entry entry : snapshotEntries) {
            final int exists = archive.listRecording(entry.recordingId,
                    (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp,
                     startPos, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                     mtuLength, sessionId, streamId, strippedChannel, originalChannel,
                     sourceIdentity) -> {
                    });
            if (exists == 0) {
                errors++;
                System.err.println("[HOUSEKEEPING] CRITICAL: recording.log references snapshot "
                        + "recordingId " + entry.recordingId + " (serviceId=" + entry.serviceId
                        + ", logPosition=" + entry.logPosition + ") that is NOT in the archive — "
                        + "recover-from-snapshot will fail on this node; it must be reseeded, "
                        + EngineLifecycle.JOURNAL_ASIDE + ".");
            }
        }

        return new Result(logRecordingId, startPosition, newStartPosition, segmentsPurged, errors, descriptor[1]);
    }
}
