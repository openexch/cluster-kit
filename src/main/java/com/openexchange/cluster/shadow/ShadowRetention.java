// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.shadow.ShadowCatalog.PurgeResult;
import com.openexchange.cluster.shadow.ShadowCatalog.Scan;
import com.openexchange.cluster.shadow.ShadowEntry.State;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The ONE purge owner of the shadows in one archive. Runs on the
 * housekeeping thread only. It is the only production path that deletes a shadow recording; the call-site scans in
 * both trees hold that ({@code ShadowPurgeCallSiteTest}, {@code NoPurgeCallSiteInCoreTest}). An operator purge
 * reaches it through the node endpoint ({@link #purge}), never over the archive control channel.
 *
 * <ul>
 *   <li><b>Pinned</b> (never purged by retention; {@link #purge} refuses them with {@link #PURGE_CODE_PINNED} unless
 *       {@code force}): the floor's anchor and margin shadow (9.1), every restorable VERIFIED shadow between them,
 *       the newest VERIFIED shadow (the anchor rule, which {@link ShadowCatalog#purge} also enforces), and the restore
 *       base: the newest VERIFIED position at or below P_cm and the one below it, witnessed or not. The floor has no
 *       anchor while the witnesses are not counted (after a restart, with one producer); the base this node restores
 *       from does not depend on that. Also the newest VERIFIED position two producers computed alike, while the log
 *       is held down to it: a restore prefers it to a newer image of one producer. Without it at most three
 *       positions are pinned by these: an anchor above P_cm is the newest
 *       position, an anchor at P_cm is the base. Under the
 *       two-producer anchor rule the anchor is the witnessed position (every copy of it is kept), while a
 *       single-producer newest VERIFIED stays pinned as the newest.
 *       Pins are recomputed from each scan (C4).</li>
 *   <li><b>Pinned for a member that returns</b> ({@link #returningMember}): a leader holds no shadow and has purged its
 *       log behind the ones its peers hold, so an old leader that starts again needs one from a peer at or below its
 *       own newest snapshot, however many snapshots were taken meanwhile. The last snapshot it took as leader is at or
 *       below the base position of the term that replaced it, which every member has in its {@code RecordingLog}: for
 *       each term, the newest VERIFIED position at or below its base and the one before (the old leader may have
 *       stopped before it finished its last snapshot). An old leader that went on as a follower holds no image of its
 *       own before the first pair of that term is verified, and the log it needs then starts above the term's base. So
 *       a term's pin stays until the log is purged past the base of the next term, and that of the newest term always
 *       stays. Who led a term is not in the {@code RecordingLog}, so every term counts. With E elections and S
 *       verified positions in the held log these are at most min(2 (E + 1), S + 4) positions: two per term that
 *       still counts, and below the log's start two for the newest term that began there and two for the first one
 *       after it. Elections without a snapshot between them share their images. {@code shadow_returning_pins} counts those
 *       nothing else keeps; above {@link #RETURNING_PINS_EXPECTED} a CRITICAL line per change says so.</li>
 *   <li><b>Retention N</b>: keep the {@code SHADOW_RETAIN_N} newest usable POSITIONS plus the pins; purge the
 *       COMPLETE or VERIFIED copies of older positions.</li>
 *   <li><b>Never by retention</b>: CONFLICT (deleting one side picks a winner; CRITICAL while any exists), FOREIGN,
 *       CORRUPT, HEADER_INVALID, TRAILER_MISMATCH, TRAILER_VERSION_UNSUPPORTED, ALIAS_* (evidence), SCAN_ERROR
 *       (unknown), ACTIVE (being written), TOO_SHORT and NO_TRAILER (a crashed write the writer owns). They are
 *       counted {@code shadow_retention_skipped_non_usable{state}}; removing them is an operator action
 *       ({@code force} plus a reason).</li>
 *   <li>An image that holds entries the cluster dropped ({@link ShadowCatalog#good}) is no pin and takes the place of
 *       no other image; its copies go like any older one's.</li>
 *   <li>Nothing is purged while the scan cannot answer ({@code !scan.known()}).</li>
 * </ul>
 *
 * <p>One instance per archive per process (C9): a second construction over the same archive id is refused; the
 * clearing path is to stop the second owner ({@link #close} releases the archive).</p>
 */
public final class ShadowRetention implements AutoCloseable {

    /** {@code PURGE_REFUSED(PINNED)}: an anchor, margin or between-shadow of the floor, the restore
     * base, or the newest VERIFIED. */
    public static final int PURGE_CODE_PINNED = -1004;

    /** Two positions for the newest term and for each of two elections before it, one per other member that led. */
    public static final int RETURNING_PINS_EXPECTED = 6;

    private static final Set<Long> OWNED_ARCHIVES = ConcurrentHashMap.newKeySet();

    /** What one retention pass did. */
    public record Pass(boolean ran, Set<Long> pinnedPositions, List<PurgeResult> purged, List<PurgeResult> refused,
                       Map<State, Integer> skippedNonUsable, int conflicts) {
        public Pass {
            pinnedPositions = Set.copyOf(pinnedPositions);
            purged = List.copyOf(purged);
            refused = List.copyOf(refused);
            skippedNonUsable = Map.copyOf(skippedNonUsable);
        }

        static Pass notRun() {
            return new Pass(false, Set.of(), List.of(), List.of(), Map.of(), 0);
        }
    }

    private final ShadowCatalog catalog;
    private final ShadowFloor floor;
    private final int retainN;
    private final ShadowHousekeeping.Counters counters;
    private final Set<NegativeControl> off;
    private volatile boolean closed;
    private java.util.function.LongSupplier logStart;
    private java.util.function.Supplier<List<Long>> termBases;
    private int lastReturningPins;

    /**
     * @param retainN {@code SHADOW_RETAIN_N}, 1..1000
     * @throws IllegalStateException when another retention owns this archive in this process (C9)
     */
    public ShadowRetention(final ShadowCatalog catalog, final ShadowFloor floor, final int retainN,
                           final ShadowHousekeeping.Counters counters) {
        this(catalog, floor, retainN, counters, EnumSet.noneOf(NegativeControl.class));
    }

    ShadowRetention(final ShadowCatalog catalog, final ShadowFloor floor, final int retainN,
                    final ShadowHousekeeping.Counters counters, final Set<NegativeControl> off) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.floor = Objects.requireNonNull(floor, "floor");
        if (retainN < 1 || retainN > 1000) {
            throw new IllegalArgumentException("SHADOW_RETAIN_N=" + retainN + " out of range [1,1000]");
        }
        this.retainN = retainN;
        this.counters = Objects.requireNonNull(counters, "counters");
        this.off = off.isEmpty() ? EnumSet.noneOf(NegativeControl.class) : EnumSet.copyOf(off);
        if (!OWNED_ARCHIVES.add(catalog.archiveId())) {
            throw new IllegalStateException("ShadowRetention: archive " + catalog.archiveId()
                    + " already has a purge owner in this process (one per archive, C9): stop the second owner");
        }
    }

    /**
     * Wires the pin for a member that returns (class Javadoc), before the first pass. Without it (a replica, which
     * serves no member that lost its log) nothing is pinned for one.
     *
     * @param logStart  the local log recording's start position, read from the archive on each call
     * @param termBases the base log position of every leadership term in the local {@code RecordingLog}; either
     *                  supplier may throw: then this pass purges nothing
     */
    public ShadowRetention returningMember(final java.util.function.LongSupplier logStart,
                                           final java.util.function.Supplier<List<Long>> termBases) {
        this.logStart = Objects.requireNonNull(logStart, "logStart");
        this.termBases = Objects.requireNonNull(termBases, "termBases");
        return this;
    }

    public int retainN() {
        return retainN;
    }

    /** The retention pins over {@code scan} and the floor evaluation of the same scan. */
    public Set<Long> pins(final Scan scan, final ShadowFloor.Evaluation e) {
        final Set<Long> pins = ownPins(scan, e);
        pins.addAll(returningPins(scan));
        return pins;
    }

    /** What this node itself restores from and purges behind. */
    private Set<Long> ownPins(final Scan scan, final ShadowFloor.Evaluation e) {
        final Set<Long> pins = new TreeSet<>();
        if (!scan.verified().isEmpty()) {
            pins.add(scan.verified().get(0).logPosition());
        }
        if (e.anchor() != null && !off.contains(NegativeControl.RETENTION_ANCHOR_PIN_OFF)) {
            pins.add(e.anchor().logPosition());
        }
        if (e.margin() != null) {
            pins.add(e.margin().logPosition());
        }
        if (e.anchor() != null && e.margin() != null) {
            for (final LogicalShadow v : e.restorable()) {
                if (v.logPosition() > e.margin().logPosition() && v.logPosition() < e.anchor().logPosition()) {
                    pins.add(v.logPosition());
                }
            }
        }
        if (e.latestSnapshotPosition() >= 0 && !off.contains(NegativeControl.RETENTION_BASE_PIN_OFF)) {
            scan.verified().stream().mapToLong(LogicalShadow::logPosition)
                    .filter(p -> p <= e.latestSnapshotPosition())
                    .boxed().sorted(Comparator.reverseOrder()).limit(2).forEach(pins::add);
        }
        if (logStart != null && !off.contains(NegativeControl.RETENTION_PAIR_PIN_OFF)) {
            // while the log reaches it, a restore prefers it to any image of one producer
            final long from = logStart.getAsLong();
            scan.verified().stream().filter(LogicalShadow::pair).mapToLong(LogicalShadow::logPosition)
                    .filter(p -> p >= from).max().ifPresent(pins::add);
        }
        return pins;
    }

    /** The positions pinned for a former leader that returns (class Javadoc). */
    private Set<Long> returningPins(final Scan scan) {
        final Set<Long> pins = new TreeSet<>();
        if (termBases == null || off.contains(NegativeControl.RETENTION_RETURN_PIN_OFF)) {
            return pins;
        }
        final long from = logStart.getAsLong();
        final long[] bases = termBases.get().stream().mapToLong(Long::longValue).sorted().toArray();
        for (int i = 0; i < bases.length; i++) {
            final long base = bases[i];
            final long until = off.contains(NegativeControl.RETENTION_RETURN_PIN_OWN_BASE) ? base
                    : i + 1 < bases.length ? bases[i + 1] : Long.MAX_VALUE;
            if (until >= from) {
                scan.verified().stream().mapToLong(LogicalShadow::logPosition).filter(p -> p <= base)
                        .boxed().sorted(Comparator.reverseOrder()).limit(2).forEach(pins::add);
            }
        }
        return pins;
    }

    /** The {@code SHADOW_RETAIN_N} newest usable positions. */
    private Set<Long> newestUsable(final Scan scan) {
        final Set<Long> newest = new TreeSet<>();
        for (int i = 0; i < scan.usable().size() && i < retainN; i++) {
            newest.add(scan.usable().get(i).logPosition());
        }
        return newest;
    }

    /** Counts what only a returning leader's pin keeps, and says so when it is more than usual elections explain. */
    private void reportReturningPins(final Set<Long> returning, final Set<Long> own, final Set<Long> newest) {
        final Set<Long> only = new TreeSet<>(returning);
        only.removeAll(own);
        only.removeAll(newest);
        counters.set(ShadowHousekeeping.Counter.RETURNING_PINS, only.size());
        if (only.size() > RETURNING_PINS_EXPECTED && only.size() != lastReturningPins) {
            System.err.println("[SHADOW-RETENTION] CRITICAL: images of " + only.size() + " older positions are kept on"
                    + " disk for a former leader that may return " + only + ": there were many elections and the log"
                    + " is still kept from before them. All but the newest go when the log is purged; check what holds"
                    + " the log");
        }
        lastReturningPins = only.size();
    }

    /**
     * One retention pass over {@code scan} (the housekeeping hook's latest). Purges through
     * {@link ShadowCatalog#purge} (fresh scan, anchor rule, archive code kept).
     */
    public Pass apply(final Scan scan) {
        if (closed || scan == null || !scan.known()) {
            return Pass.notRun();
        }
        final Scan good = catalog.good(scan);
        final ShadowFloor.Evaluation e = floor.evaluate(good);
        Set<Long> own;
        Set<Long> returning;
        try {
            own = ownPins(good, e);
            returning = returningPins(good);
        } catch (final RuntimeException unreadable) {
            if (!off.contains(NegativeControl.RETENTION_UNREADABLE_TERMS_PURGE)) {
                System.err.println("[SHADOW-RETENTION] the log's start or its terms are unreadable, nothing is purged: "
                        + unreadable);
                return Pass.notRun();
            }
            own = Set.of();
            returning = Set.of();
        }
        final Set<Long> newest = newestUsable(good);
        newest.addAll(newestUsable(scan)); // an image of dropped entries takes no other's place and is not pulled again
        reportReturningPins(returning, own, newest);
        final Set<Long> pins = new TreeSet<>(own);
        pins.addAll(returning);
        counters.set(ShadowHousekeeping.Counter.PINNED_COUNT, pins.size());

        final Set<Long> keep = new TreeSet<>(pins);
        keep.addAll(newest);

        final List<PurgeResult> purged = new ArrayList<>();
        final List<PurgeResult> refused = new ArrayList<>();
        final Map<State, Integer> skipped = new java.util.EnumMap<>(State.class);
        for (final ShadowEntry entry : scan.all()) {
            final State s = entry.state();
            final boolean conflictPurge = s == State.CONFLICT && off.contains(NegativeControl.RETENTION_PURGES_CONFLICT);
            if (!s.usable() && !conflictPurge) {
                skipped.merge(s, 1, Integer::sum);
                continue;
            }
            final long p = entry.header().logPosition();
            if (keep.contains(p)) {
                continue;
            }
            final PurgeResult r = catalog.purge(entry.recordingId(), false);
            if (r.purged()) {
                purged.add(r);
                counters.increment(ShadowHousekeeping.Counter.RETENTION_PURGED_TOTAL);
                System.out.println("[SHADOW-RETENTION] purged rec=" + entry.recordingId() + " P=" + p
                        + " (beyond SHADOW_RETAIN_N=" + retainN + ", not pinned): " + r.detail());
            } else {
                refused.add(r);
                System.out.println("[SHADOW-RETENTION] purge of rec=" + entry.recordingId() + " P=" + p
                        + " refused code=" + r.code() + ": " + r.detail());
            }
        }
        skipped.forEach(counters::addSkippedNonUsable);
        if (!scan.conflicts().isEmpty()) {
            System.err.println("[SHADOW-RETENTION] CRITICAL: " + scan.conflicts().size()
                    + " shadow position(s) in CONFLICT " + scan.conflicts().stream().map(LogicalShadow::logPosition)
                    .toList() + ": retention never resolves a conflict; an operator purges one side with force and"
                    + " a reason");
        }
        return new Pass(true, pins, purged, refused, skipped, scan.conflicts().size());
    }

    /**
     * A history fence's suspect purge: every shadow of producer ({@code producerKind}, {@code producerId}) at a
     * position above {@code position} (the last EQUAL alignment), in any state, forced (the anchor rule would keep
     * the newest VERIFIED one, which is exactly a suspect: these shadows serialize a log the members never agreed).
     * A fresh scan; {@code suspects} receives how many were found before the first purge.
     */
    public List<PurgeResult> purgeAbove(final long position, final int producerKind, final int producerId,
                                        final String reason, final java.util.function.IntConsumer suspects) {
        final Scan s = catalog.scan();
        final List<ShadowEntry> found = new ArrayList<>();
        for (final ShadowEntry e : s.all()) {
            final ShadowHeader h = e.header();
            final ShadowAlias a = e.alias();
            final long p;
            if (h != null && h.producerKind() == producerKind && h.producerId() == producerId) {
                p = h.logPosition();
            } else if (h == null && a != null && a.producerKind() == producerKind && a.producerId() == producerId) {
                p = a.logPosition();
            } else {
                continue;
            }
            if (p > position) {
                found.add(e);
            }
        }
        suspects.accept(found.size());
        final List<PurgeResult> results = new ArrayList<>();
        for (final ShadowEntry e : found) {
            final PurgeResult r = catalog.purge(e.recordingId(), true);
            results.add(r);
            System.err.println("[SHADOW-RETENTION] suspect purge of rec=" + e.recordingId() + " ("
                    + (r.purged() ? "purged" : "refused code=" + r.code() + ": " + r.detail()) + "): " + reason);
        }
        return results;
    }

    /**
     * The operator's purge, routed here by the node endpoint (R07/R08). Refuses a pinned position with
     * {@link #PURGE_CODE_PINNED} unless {@code force}; otherwise {@link ShadowCatalog#purge} decides (anchor rule,
     * UNKNOWN, archive codes).
     */
    public PurgeResult purge(final long recordingId, final boolean force) {
        if (!force) {
            final Scan s = catalog.scan();
            final ShadowEntry target = s.entry(recordingId);
            if (target != null && target.header() != null && s.known()) {
                final Scan good = catalog.good(s);
                final ShadowFloor.Evaluation e = floor.evaluate(good);
                if (pins(good, e).contains(target.header().logPosition())) {
                    counters.increment(ShadowHousekeeping.Counter.PURGE_REFUSED_PINNED_TOTAL);
                    return new PurgeResult(PurgeResult.Kind.REFUSED, PURGE_CODE_PINNED,
                            "PURGE_REFUSED(PINNED): P=" + target.header().logPosition() + " is pinned by the floor "
                                    + e, target);
                }
            }
        }
        return catalog.purge(recordingId, force);
    }

    /** Releases the archive for another owner (C9 clearing path). */
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            OWNED_ARCHIVES.remove(catalog.archiveId());
        }
    }
}
