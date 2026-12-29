// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Before a member starts: a snapshot that holds dropped entries is not used. {@link KnownTerms} decides, for each
 * snapshot by its term and position. The archive boot calls this while it holds the archive's lock, so no other process
 * writes the recording log.
 *
 * <p>The newest good snapshot is looked for first. It counts only when every recording of it is in the archive and the
 * archive's log reaches from its position on; the start of the log counts when the log is there from 0. Then the
 * snapshots above it are marked invalid in the recording log, the way {@code ClusterTool invalidate-latest-snapshot}
 * does it. Nothing is deleted: the entries and their recordings stay for whoever looks into it, and the library starts
 * from the good one and applies the log after it.</p>
 *
 * <p>When there is no good one nothing is changed, and the member needs a repair. So it does when a process that started
 * from an older snapshot found the same again: its own log still has the entries.</p>
 */
final class DroppedEntriesStart {

    static final String NEEDS_REPAIR = "NEEDS_REPAIR_DROPPED_ENTRIES";
    /** The mark cannot be read, so nothing says which snapshots are good. */
    static final String MARK_UNREADABLE = "NEEDS_REPAIR_DROPPED_ENTRIES_MARK";
    static final String LOG = "[DROPPED-ENTRIES]";
    private static final int MODULE = ConsensusModule.Configuration.SERVICE_ID;

    private DroppedEntriesStart() {
    }

    /** @return null when the member can start, else what is wrong: it needs a repair */
    static String apply(final File clusterDir, final ArchiveCatalogFile.Catalog archive, final Consumer<String> log) {
        if (!new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            return null;
        }
        final DroppedEntriesMark.Line again = DroppedEntriesMark.foundAgain(clusterDir);
        if (again != null) {
            return "found_again=1 term=" + again.term() + " later_term=" + again.laterTerm() + " base=" + again.base();
        }
        final KnownTerms terms = KnownTerms.read(clusterDir);
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            final RecordingLog.Entry newest = recordingLog.getLatestSnapshot(MODULE);
            if (newest == null) {
                return null;
            }
            final KnownTerms.Bound bound = terms.passed(newest.leadershipTermId, newest.logPosition);
            if (bound == null) {
                return null;
            }
            final String why = "snapshot_position=" + newest.logPosition + " snapshot_term=" + newest.leadershipTermId
                    + " later_term=" + bound.laterTerm() + " base=" + bound.base();
            final DroppedEntriesMark.Line line = new DroppedEntriesMark.Line(newest.leadershipTermId, newest.logPosition,
                    bound.laterTerm(), bound.base());
            if (DroppedEntriesMark.uncut(clusterDir).isEmpty()) {
                try {
                    DroppedEntriesMark.append(clusterDir, line); // the member ended before it could write it
                } catch (final java.io.UncheckedIOException full) {
                    // the later term that refuses the snapshot is on the disk already, so the start decides without it
                    log.accept(LOG + " CRITICAL: the mark of the dropped entries could not be written: " + full);
                }
            }
            final RecordingLog.Entry good = newestGood(recordingLog, terms, archive);
            if (good == null && !logFrom(recordingLog, archive, 0)) {
                return why + " older_snapshot=none";
            }
            final long from = good == null ? 0 : good.logPosition;
            while (true) {
                final RecordingLog.Entry latest = recordingLog.getLatestSnapshot(MODULE);
                if (latest == null || latest.logPosition <= from) {
                    break;
                }
                final String recordings = recordings(recordingLog, latest);
                recordingLog.invalidateLatestSnapshot();
                final RecordingLog.Entry next = recordingLog.getLatestSnapshot(MODULE);
                if (next != null && next.logPosition >= latest.logPosition) {
                    return why + " could_not_set_aside=" + latest.logPosition;
                }
                log.accept(LOG + " CRITICAL: the snapshot at " + latest.logPosition + " of term "
                        + latest.leadershipTermId + " holds entries that are not in the cluster's log (" + why
                        + "). It is marked invalid and not deleted, recordings " + recordings);
            }
            recordingLog.force(2);
            log.accept(LOG + " this member starts from " + (good == null ? "the beginning of its log"
                    : "the snapshot at " + from + " of term " + good.leadershipTermId) + " and the log after it");
            return null;
        }
    }

    private static RecordingLog.Entry newestGood(final RecordingLog recordingLog, final KnownTerms terms,
                                                 final ArchiveCatalogFile.Catalog archive) {
        RecordingLog.Entry best = null;
        for (final RecordingLog.Entry e : recordingLog.entries()) {
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.serviceId == MODULE
                    && (best == null || e.logPosition > best.logPosition)
                    && terms.passed(e.leadershipTermId, e.logPosition) == null
                    && complete(recordingLog, e, archive) && logFrom(recordingLog, archive, e.logPosition)) {
                best = e;
            }
        }
        return best;
    }

    private static List<RecordingLog.Entry> set(final RecordingLog recordingLog, final RecordingLog.Entry module) {
        final List<RecordingLog.Entry> set = new ArrayList<>();
        for (final RecordingLog.Entry e : recordingLog.entries()) {
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.logPosition == module.logPosition
                    && e.leadershipTermId == module.leadershipTermId) {
                set.add(e);
            }
        }
        return set;
    }

    /** Every recording of the snapshot is in the archive, and a service's is among them. */
    private static boolean complete(final RecordingLog recordingLog, final RecordingLog.Entry module,
                                    final ArchiveCatalogFile.Catalog archive) {
        final List<RecordingLog.Entry> set = set(recordingLog, module);
        for (final RecordingLog.Entry e : set) {
            final ArchiveCatalogFile.Descriptor d = archive.byId(e.recordingId);
            if (d == null || !d.valid() || d.startPosition() != 0) {
                return false;
            }
        }
        return set.size() > 1;
    }

    /** The log recording begins at or below {@code position} and does not end before it. */
    private static boolean logFrom(final RecordingLog recordingLog, final ArchiveCatalogFile.Catalog archive,
                                   final long position) {
        final ArchiveCatalogFile.Descriptor d = archive.byId(recordingLog.findLastTermRecordingId());
        return d != null && d.valid() && d.startPosition() <= position
                && (d.stopPosition() == ArchiveCatalogFile.NULL_POSITION || d.stopPosition() >= position);
    }

    private static String recordings(final RecordingLog recordingLog, final RecordingLog.Entry module) {
        final StringBuilder out = new StringBuilder();
        for (final RecordingLog.Entry e : set(recordingLog, module)) {
            out.append(out.isEmpty() ? "" : ",").append(e.recordingId);
        }
        return out.toString();
    }
}
