// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.log.FrameKind;

import java.util.concurrent.atomic.AtomicLongArray;

/**
 * The member's {@code <engine>_*} counters, plain longs written on the service thread (and, for the
 * journal tail on the housekeeping thread) and read by the node endpoint's exporter. The {@code shadow_*} floor,
 * retention and housekeeping counters are the kit's ({@code ShadowHousekeeping.Counters}, {@code ShadowCounters});
 * the engine exports all of them on its {@code /metrics}. Counting only: nothing here decides anything.
 */
public final class SnapshotModeCounters {

    /** Unlabelled counters and gauges. */
    public enum C {
        SNAPSHOT_STUB_TOTAL("snapshot_stub_total"),
        SNAPSHOT_FULL_TOTAL("snapshot_full_total"),
        /** Shadow mode wrote a FULL image because the term id was unknown (-1). */
        SNAPSHOT_FULL_TERM_UNKNOWN_TOTAL("snapshot_full_term_unknown_total"),
        SNAPSHOT_IN_SKIP_WINDOW_TOTAL("snapshot_in_skip_window_total"),
        AWAIT_RECORDED_SKIPPED_TOTAL("await_recorded_skipped_total"),
        /** 0 none, 1 FULL, 2 EQUAL, 3 SKIP, 4 TAIL, 5 VIRTUAL_GENESIS; set after the post-restore checks passed. */
        RESTORE_PATH("restore_path"),
        RESTORE_CANDIDATES_SCANNED("restore_candidates_scanned"),
        /** 1 while nothing confirmed the image this member started from, which one producer computed ({@link UnprovenStart}). */
        RESTORE_UNPROVEN("restore_unproven"),
        SKIP_UNSAFE_TOTAL("skip_unsafe_total"),
        /** The skips of the counter above that {@link RestorableEngine#refusesState} refused. */
        SKIP_REFUSED_BY_JOURNALS_TOTAL("skip_refused_by_journals_total"),
        SKIP_WINDOW_CLOSED_TOTAL("skip_window_closed_total"),
        TAIL_FRAMES_TOTAL("tail_frames_total"),
        TAIL_EVENTS_DISCARDED_TOTAL("tail_events_discarded_total"),
        TAIL_MS("tail_ms"),
        VIRTUAL_GENESIS_TOTAL("virtual_genesis_total"),
        WITNESS_FAILED_TOTAL("witness_failed_total"),
        JOURNAL_TAIL_SEQ("journal_tail_seq"),
        JOURNAL_TAIL_ACTIVE_TOTAL("journal_tail_active_total"),
        /** Housekeeping journal-tail reads (only with a STUB newest group and a VERIFIED shadow above P_cm). */
        JOURNAL_TAIL_READS_TOTAL("journal_tail_reads_total"),
        /** Housekeeping wakes that did not read the journal tail because the floor would not consult it. */
        JOURNAL_TAIL_READS_SKIPPED_TOTAL("journal_tail_reads_skipped_total"),
        /** How long the last money journal tail read took (a restore's, over all its attempts, or the housekeeping's). */
        JOURNAL_TAIL_READ_MS("journal_tail_read_ms"),
        /** Money journal tail reads a restore ran again after one ran out of time, resuming where it stopped. */
        JOURNAL_TAIL_READ_RETRIES_TOTAL("journal_tail_read_retries_total");

        private final String metricName;

        C(final String metricName) {
            this.metricName = metricName;
        }

        /** @param engine the engine's name ({@link MemberShadowEngine#name()}) */
        public String metricName(final String engine) {
            return engine + "_" + metricName;
        }
    }

    /** {@code <engine>_restore_candidates_refused_total{reason}}. */
    public enum Refusal {
        GENESIS_MISMATCH, GENESIS_UNVERIFIED, HISTORY_MISMATCH, HISTORY_UNVERIFIED, ENGINE_MISMATCH, CLUSTER_MISMATCH,
        UNIDENTIFIED, CORRUPT,
        /** The image inside the digest is not the one the header names. */
        LABEL_MISMATCH,
        /** A shadow recording of another format version. */
        VERSION_UNSUPPORTED, SCAN_ERROR, REFUSED, TOO_LARGE, MULTI_RECORDING
    }

    /** {@code <engine>_restore_conflict_total{path}}. */
    public enum ConflictAt { EQUAL, SKIP, TAIL }

    /** {@code <engine>_restore_path} values. */
    public static final int PATH_NONE = 0;
    public static final int PATH_FULL = 1;
    public static final int PATH_EQUAL = 2;
    public static final int PATH_SKIP = 3;
    public static final int PATH_TAIL = 4;
    public static final int PATH_VIRTUAL_GENESIS = 5;

    /** The kinds a skip window drops ({@code <engine>_skip_dropped_total{kind}}). */
    public static final FrameKind[] DROPPABLE = {FrameKind.SESSION_MESSAGE, FrameKind.TIMER_EVENT, FrameKind.SESSION_OPEN,
            FrameKind.SESSION_CLOSE};

    private final AtomicLongArray values = new AtomicLongArray(C.values().length);
    private final AtomicLongArray refused = new AtomicLongArray(Refusal.values().length);
    private final AtomicLongArray conflicts = new AtomicLongArray(ConflictAt.values().length);
    private final AtomicLongArray dropped = new AtomicLongArray(FrameKind.values().length);

    private volatile UnprovenStart unprovenStart;

    public SnapshotModeCounters() {
        values.set(C.JOURNAL_TAIL_SEQ.ordinal(), -1);
    }

    /** The start of {@link C#RESTORE_UNPROVEN}; null: none, or it is proven. */
    UnprovenStart unprovenStart() {
        return unprovenStart;
    }

    void unprovenStart(final UnprovenStart start) {
        unprovenStart = start;
        set(C.RESTORE_UNPROVEN, start == null ? 0 : 1);
    }

    public long get(final C c) {
        return values.get(c.ordinal());
    }

    public void increment(final C c) {
        values.incrementAndGet(c.ordinal());
    }

    public void add(final C c, final long delta) {
        values.addAndGet(c.ordinal(), delta);
    }

    public void set(final C c, final long v) {
        values.set(c.ordinal(), v);
    }

    public long refused(final Refusal r) {
        return refused.get(r.ordinal());
    }

    public void refuse(final Refusal r) {
        refused.incrementAndGet(r.ordinal());
    }

    public long conflicts(final ConflictAt at) {
        return conflicts.get(at.ordinal());
    }

    public void conflict(final ConflictAt at) {
        conflicts.incrementAndGet(at.ordinal());
    }

    public long dropped(final FrameKind kind) {
        return dropped.get(kind.ordinal());
    }

    public void drop(final FrameKind kind) {
        dropped.incrementAndGet(kind.ordinal());
    }
}
