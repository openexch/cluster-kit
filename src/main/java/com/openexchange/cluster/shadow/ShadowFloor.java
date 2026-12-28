// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.shadow.ShadowCatalog.Scan;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The member's purge watermark: the literal floor (the newest restorable base) with a restorable margin. Plugged
 * into {@code SnapshotLogPruner.watermark} in BOTH {@code SNAPSHOT_MODE}s; {@code ArchiveHousekeeping}
 * purges to {@code min(latest snapshot, this)}.
 *
 * <p>Precondition (a fallback needs one): the table below applies only when the newest snapshot group at P_cm holds a
 * STUB service payload. When it holds a FULL service image the log below P_cm is not needed to restore, so the answer
 * is P_cm (today's pruning, unchanged). When the kind cannot be read the answer is 0 (purge nothing, fail closed).
 * An {@code off}-mode node still meets stubs: the skip-window snapshot and a mode switch from {@code shadow}.</p>
 *
 * <pre>
 * P_cm &lt; 0                      -> NO_SNAPSHOT, 0
 * newest group FULL             -> FULL_IMAGE, P_cm (today's pruning)
 * newest group kind unreadable  -> IMAGE_UNKNOWN, 0 (purge nothing)
 * newest group STUB, then:
 * !scan.known()                 -> UNKNOWN, 0 (purge nothing)
 * skip     = scan.newestAtOrAbove(P_cm + 1): the ONE shadow above P_cm a restore tries (SKIP)
 * R        = VERIFIED v with v.P_s <= P_cm, or v == skip (FOUND) and skipSafe(v)   (restorable by THIS node)
 * covering = { v in R : v.P_s >= P_cm }; empty -> 0 (no purge below P_cm without a covering local shadow)
 * anchor   = the OLDEST covering shadow
 * rule two-producers       -> covering restricted to ALIGNED groups whose VERIFIED copies come from two or more
 *                             distinct producers; covering but none witnessed -> NO_WITNESS, 0
 * margin none              -> P_cm
 * margin previous-verified -> prev = newest v in R below anchor; none -> 0; else min(P_cm, prev.P_s)
 * </pre>
 *
 * <p>The anchor rule ({@code SHADOW_ANCHOR_RULE}): below P_cm a member purges only behind an ALIGNED shadow whose
 * payload digest two distinct producers wrote (two copies of one producer are one witness; a STANDBY agreed by two is
 * no anchor). One producer's shadow still restores and still counts as the margin; it never anchors. A producer
 * ({@code R<slot>}, {@code F<memberId>}) counts only on a copy that came from its own archive, and one archive is one
 * witness whatever names it offers ({@link ShadowOrigins}, set with {@link #origins}; without it nothing counts).</p>
 *
 * <p>{@code restorable} mirrors the restore order exactly: SKIP tries only the newest usable position
 * above P_cm and abandons SKIP for the boot when it is CONFLICT, not skip-safe or refused, so an older VERIFIED shadow
 * above P_cm is never a restore path while a newer one exists, whatever its own journal seq. Skip-safety is per
 * candidate ({@code localDurableSeq >= candidate.journalSeq}), so an older shadow can be safe while the newest is not;
 * counting it would let {@code SHADOW_FLOOR_MARGIN=none} purge to P_cm with no way back.</p>
 *
 * <p>Only VERIFIED shadows this node can restore from feed it (hard rule 12.7); UNKNOWN means purge nothing. One
 * exception, for the CURRENT LEADER only ({@link #leaderRemote}): a leader never pulls and never produces, so it also
 * purges behind VERIFIED ALIGNED shadows the other members attest they hold ({@link RemoteFloor}, the same anchor
 * rule and margin); the purge pass applies {@code max(table above, remote floor)} while this node leads, the newest
 * group is a STUB and the local scan can answer. A leader that purged so and restarts comes back as a follower with
 * no local shadow: its restore pulls one first or halts, it never replays a purged log. It is
 * recomputed on every call; a lower answer than the log's current start (the last applied purge point, read from the
 * archive through {@code logStartPosition}, never from memory, C4) is counted {@code shadow_floor_regressed_total}
 * and changes nothing on disk, since nothing can un-purge.</p>
 *
 * <p>Threads: {@link #observe} (the housekeeping hook) and {@link #getAsLong} (the purge pass) both run on the pruner
 * thread; the fields are volatile so a host's exporter may read them from elsewhere.</p>
 */
public final class ShadowFloor implements LongSupplier {

    /** {@code SHADOW_FLOOR_MARGIN}. */
    public enum Margin {
        /** Keep the log from the newest restorable shadow below the anchor (default while one producer exists). */
        PREVIOUS_VERIFIED("previous-verified"),
        /** Prune to P_cm once a covering shadow exists (discovery anchors). */
        NONE("none");

        private final String text;

        Margin(final String text) {
            this.text = text;
        }

        public String text() {
            return text;
        }

        /** @throws IllegalArgumentException with the margin refusal text */
        public static Margin parse(final String value) {
            for (final Margin m : values()) {
                if (m.text.equals(value)) {
                    return m;
                }
            }
            throw new IllegalArgumentException("SHADOW_FLOOR_MARGIN '" + value
                    + "' (expected previous-verified|none)");
        }
    }

    /** {@code SHADOW_ANCHOR_RULE}. */
    public enum AnchorRule {
        /** Any covering restorable VERIFIED shadow anchors (one producer is enough; the replica's own floor). */
        ANY_VERIFIED("any-verified"),
        /** Only an ALIGNED shadow two distinct producers wrote with one digest anchors (the member default). */
        TWO_PRODUCERS("two-producers");

        private final String text;

        AnchorRule(final String text) {
            this.text = text;
        }

        public String text() {
            return text;
        }

        /** @throws IllegalArgumentException with the anchor rule refusal text */
        public static AnchorRule parse(final String value) {
            for (final AnchorRule r : values()) {
                if (r.text.equals(value)) {
                    return r;
                }
            }
            throw new IllegalArgumentException("SHADOW_ANCHOR_RULE '" + value
                    + "' (expected two-producers|any-verified)");
        }

        /** The CRITICAL boot line a member prints for this rule, or null. */
        public String criticalLine() {
            return this == ANY_VERIFIED ? "SHADOW_ANCHOR_RULE=any-verified: one producer's shadow anchors a log purge"
                    + " below P_cm (a poisoned shadow can then be the only way back)" : null;
        }
    }

    /** The newest snapshot group's service payload, as the host reads it ({@link StubPeek}). */
    public enum NewestImage {
        /** A full service image: the floor answers P_cm (today's pruning). */
        FULL,
        /** A stub: the 9.1 table applies. */
        STUB,
        /** The host could not read the payload kind: purge nothing. */
        UNKNOWN
    }

    /** One evaluation of the table above. Positions are -1 where absent. */
    public record Evaluation(Kind kind, long latestSnapshotPosition, long floor, LogicalShadow anchor,
                             LogicalShadow margin, List<LogicalShadow> restorable, int witnesses) {

        public enum Kind {
            /** The scan cannot answer: errors, or the startup pass is not done. Purge nothing. */
            UNKNOWN,
            /** No valid CM snapshot: purge nothing. */
            NO_SNAPSHOT,
            /** The newest group is a full service image: the floor is P_cm (today's pruning, the precondition). */
            FULL_IMAGE,
            /** The newest group is a full image, but two images of one position disagree and the log is the evidence. */
            CONFLICT_HOLD,
            /** The newest group's payload kind could not be read: purge nothing. */
            IMAGE_UNKNOWN,
            /** No restorable VERIFIED shadow at or above P_cm (R03 D2 literal): purge nothing. */
            NO_COVERING,
            /** A covering anchor but no restorable shadow below it while the margin is on: purge nothing. */
            NO_MARGIN,
            /**
             * Covering shadows exist but none is witnessed by two distinct producers under
             * {@link AnchorRule#TWO_PRODUCERS}: purge nothing.
             */
            NO_WITNESS,
            /** A floor above zero may apply. */
            FLOOR
        }

        public Evaluation {
            restorable = List.copyOf(restorable);
        }

        /** The shape without a witness count (-1: not evaluated). */
        public Evaluation(final Kind kind, final long latestSnapshotPosition, final long floor,
                          final LogicalShadow anchor, final LogicalShadow margin,
                          final List<LogicalShadow> restorable) {
            this(kind, latestSnapshotPosition, floor, anchor, margin, restorable, -1);
        }

        public long anchorPosition() {
            return anchor == null ? -1 : anchor.logPosition();
        }

        public long marginPosition() {
            return margin == null ? -1 : margin.logPosition();
        }

        @Override
        public String toString() {
            return "Floor{" + kind + " floor=" + floor + " P_cm=" + latestSnapshotPosition + " anchor="
                    + anchorPosition() + " margin=" + marginPosition() + " restorable="
                    + restorable.stream().map(LogicalShadow::logPosition).toList() + " witnesses=" + witnesses + "}";
        }
    }

    private final LongSupplier latestSnapshotPosition;
    private final Supplier<NewestImage> newestImage;
    private final Predicate<ShadowHeader> skipSafe;
    private final Margin margin;
    private final AnchorRule rule;
    private final LongSupplier logStartPosition;
    private final ShadowHousekeeping.Counters counters;
    private final Set<NegativeControl> off;

    private volatile Scan scan;
    private volatile Evaluation lastEvaluation;
    private volatile long lastApplied = -1;
    private volatile boolean purgeRequested;
    private volatile RemoteFloor remote;
    private volatile BooleanSupplier leaderNow = () -> false;
    private volatile String lastRemoteLine;
    private volatile ShadowOrigins origins;
    private volatile boolean holdOnConflict;

    /**
     * @param latestSnapshotPosition P_cm: this node's newest valid CM snapshot position, or -1 (the host reads its
     *                               {@code RecordingLog}; this package never opens one)
     * @param newestImage            the newest group's service payload kind (the precondition of the table)
     * @param skipSafe               the skip rule over this node's journal tail: may a shadow above P_cm be SKIP-restored here
     * @param margin                 {@code SHADOW_FLOOR_MARGIN}
     * @param rule                   {@code SHADOW_ANCHOR_RULE}
     * @param logStartPosition       the local log recording's start position, read from the archive on each call
     */
    public ShadowFloor(final LongSupplier latestSnapshotPosition, final Supplier<NewestImage> newestImage,
                       final Predicate<ShadowHeader> skipSafe, final Margin margin, final AnchorRule rule,
                       final LongSupplier logStartPosition, final ShadowHousekeeping.Counters counters) {
        this(latestSnapshotPosition, newestImage, skipSafe, margin, rule, logStartPosition, counters,
                EnumSet.noneOf(NegativeControl.class));
    }

    ShadowFloor(final LongSupplier latestSnapshotPosition, final Supplier<NewestImage> newestImage,
                final Predicate<ShadowHeader> skipSafe, final Margin margin, final LongSupplier logStartPosition,
                final ShadowHousekeeping.Counters counters, final Set<NegativeControl> off) {
        this(latestSnapshotPosition, newestImage, skipSafe, margin, AnchorRule.ANY_VERIFIED, logStartPosition,
                counters, off);
    }

    ShadowFloor(final LongSupplier latestSnapshotPosition, final Supplier<NewestImage> newestImage,
                final Predicate<ShadowHeader> skipSafe, final Margin margin, final AnchorRule rule,
                final LongSupplier logStartPosition, final ShadowHousekeeping.Counters counters,
                final Set<NegativeControl> off) {
        this.latestSnapshotPosition = Objects.requireNonNull(latestSnapshotPosition, "latestSnapshotPosition");
        this.newestImage = Objects.requireNonNull(newestImage, "newestImage");
        this.skipSafe = Objects.requireNonNull(skipSafe, "skipSafe");
        this.margin = Objects.requireNonNull(margin, "margin");
        this.rule = Objects.requireNonNull(rule, "rule");
        this.logStartPosition = Objects.requireNonNull(logStartPosition, "logStartPosition");
        this.counters = Objects.requireNonNull(counters, "counters");
        this.off = off.isEmpty() ? EnumSet.noneOf(NegativeControl.class) : EnumSet.copyOf(off);
        counters.set(ShadowHousekeeping.Counter.FLOOR_UNKNOWN, 1);
    }

    /** Where this member's copies came from: the witness rule counts no copy without it. */
    public ShadowFloor origins(final ShadowOrigins origins) {
        this.origins = Objects.requireNonNull(origins, "origins");
        return this;
    }

    public Margin margin() {
        return margin;
    }

    /**
     * For a member whose full images may stand beside shadows ({@code FullImageFallback}): while two images of one
     * position disagree, a full newest image does not free the log. Off (the default), a full newest image always
     * answers P_cm.
     */
    public ShadowFloor holdOnConflict() {
        this.holdOnConflict = true;
        return this;
    }

    /**
     * The newest position at or below {@code pCm} this member knows a witnessed image of: in its own archive, or while
     * it leads in as many other members' as the remote floor asks for. -1: none.
     */
    public long witnessedPosition(final Scan s, final long pCm) {
        final int needed = rule == AnchorRule.TWO_PRODUCERS ? 2 : 1;
        long newest = -1;
        for (final LogicalShadow v : s.verified()) {
            if (v.logPosition() <= pCm && v.logPosition() > newest && witnesses(v) >= needed) {
                newest = v.logPosition();
            }
        }
        final RemoteFloor r = remote;
        if (r != null && leads()) {
            final RemoteFloor.Result held = r.evaluate(pCm, Margin.NONE, rule);
            newest = held.floor() > 0 ? Math.max(newest, held.floor()) : newest;
        }
        return newest;
    }

    /**
     * Wires the leader's remote floor (class Javadoc). Without it, or while {@code leaderNow} reads false, this floor
     * is the local table alone, exactly as before.
     *
     * @param leaderNow the service's role: true while LEADER (a replica never wires this)
     * @param remote    the listing of the other members' attestations
     */
    public ShadowFloor leaderRemote(final BooleanSupplier leaderNow, final RemoteFloor remote) {
        this.leaderNow = Objects.requireNonNull(leaderNow, "leaderNow");
        this.remote = Objects.requireNonNull(remote, "remote");
        return this;
    }

    /** The housekeeping step of the remote floor: a listing when one is due and this node leads. Never throws. */
    public void pollRemote() {
        final RemoteFloor r = remote;
        if (r != null) {
            r.poll(leads());
        }
    }

    private boolean leads() {
        return off.contains(NegativeControl.REMOTE_FLOOR_ANY_ROLE) || leaderNow.getAsBoolean();
    }

    /**
     * The remote floor that may stand beside {@code local}, or null when it does not apply: not wired, this node does
     * not lead, or the local evaluation is not one of the STUB table's answers (no snapshot, a FULL newest group whose
     * floor is P_cm already, an unreadable kind, a scan that cannot answer: all of those keep their own answer).
     */
    public RemoteFloor.Result remoteResult(final Evaluation local) {
        final RemoteFloor r = remote;
        if (r == null || !leads()) {
            return null;
        }
        final boolean stubTable = switch (local.kind()) {
            case NO_COVERING, NO_MARGIN, NO_WITNESS, FLOOR -> true;
            default -> false;
        };
        if (!stubTable && !(off.contains(NegativeControl.REMOTE_FLOOR_PRECONDITION_OFF)
                && local.latestSnapshotPosition() >= 0)) {
            return null;
        }
        return r.evaluate(local.latestSnapshotPosition(), margin, rule);
    }

    /** The floor a purge pass applies for {@code local}: on a leader the higher of the local and the remote floor. */
    public long effectiveFloor(final Evaluation local) {
        final RemoteFloor.Result r = remoteResult(local);
        return r == null ? local.floor() : Math.max(local.floor(), r.floor());
    }

    public AnchorRule rule() {
        return rule;
    }

    /**
     * The witnesses of one position group: the distinct producers among its VERIFIED ALIGNED copies, each read from its
     * own archive (two copies of one producer are one witness).
     */
    int witnesses(final LogicalShadow v) {
        final Set<String> producers = new java.util.TreeSet<>();
        final int recordings = witnessCopies(v, off.contains(NegativeControl.ANCHOR_ANY_KIND), origins,
                off.contains(NegativeControl.WITNESS_ORIGIN_IGNORED), producers);
        return off.contains(NegativeControl.WITNESS_BY_RECORDING) ? recordings : producers.size();
    }

    /**
     * The witness rule: VERIFIED copies with a header, ALIGNED only unless {@code anyKind}, that came from their
     * producer's own archive ({@code origins}; null: none did); their producers ({@code R3}, {@code F1}) go into
     * {@code producers}, one per archive. Returns the number of such copies.
     *
     * @param byName the negative control: a name counts whatever archive its copy came from
     */
    static int witnessCopies(final LogicalShadow v, final boolean anyKind, final ShadowOrigins origins,
                             final boolean byName, final Set<String> producers) {
        int recordings = 0;
        final Set<String> archives = new java.util.HashSet<>();
        for (final ShadowEntry e : v.copies()) {
            if (e.state() != ShadowEntry.State.VERIFIED || e.header() == null) {
                continue;
            }
            if (e.header().kind() != ShadowKind.ALIGNED.code() && !anyKind) {
                continue;
            }
            if (!byName) {
                final String origin = origins == null ? null : origins.of(e);
                if (origin == null) {
                    continue;
                }
                if (!archives.add(origin)) {
                    recordings++;
                    continue; // one archive is one witness, whatever other name it offers
                }
            }
            producers.add(e.producer());
            recordings++;
        }
        return recordings;
    }

    /** The scan the next evaluation reads (the housekeeping hook's latest). */
    public void observe(final Scan latest) {
        this.scan = latest;
    }

    /** The scan the floor reads now, or null before the first {@link #observe}. */
    public Scan scan() {
        return scan;
    }

    /** Evaluates the current inputs without applying anything (housekeeping, retention pins, status). */
    public Evaluation evaluate() {
        return evaluate(scan);
    }

    /** Evaluates {@code s} against the current P_cm and newest group kind. */
    public Evaluation evaluate(final Scan s) {
        final long pCm = latestSnapshotPosition.getAsLong();
        if (pCm < 0) {
            return new Evaluation(Evaluation.Kind.NO_SNAPSHOT, pCm, 0, null, null, List.of());
        }
        NewestImage kind;
        try {
            kind = newestImage.get();
        } catch (final RuntimeException unreadable) {
            kind = NewestImage.UNKNOWN;
        }
        return evaluate(pCm, kind == null ? NewestImage.UNKNOWN : kind, s);
    }

    /** The whole table of the class Javadoc, precondition first. Pure. */
    public Evaluation evaluate(final long pCm, final NewestImage kind, final Scan s) {
        if (pCm < 0) {
            return new Evaluation(Evaluation.Kind.NO_SNAPSHOT, pCm, 0, null, null, List.of());
        }
        if (off.contains(NegativeControl.FLOOR_PRECONDITION_OFF)) {
            // the control: every newest group read as a full image, the pre-D2 off-mode pruning
            return new Evaluation(Evaluation.Kind.FULL_IMAGE, pCm, pCm, null, null, List.of());
        }
        switch (Objects.requireNonNull(kind, "kind")) {
            case FULL:
                if (holdOnConflict && !off.contains(NegativeControl.FLOOR_CONFLICT_HOLD_OFF)) {
                    if (s == null || !s.known()) {
                        return new Evaluation(Evaluation.Kind.UNKNOWN, pCm, 0, null, null, List.of());
                    }
                    if (!s.conflicts().isEmpty()) {
                        return new Evaluation(Evaluation.Kind.CONFLICT_HOLD, pCm, 0, null, null, List.of());
                    }
                }
                return new Evaluation(Evaluation.Kind.FULL_IMAGE, pCm, pCm, null, null, List.of());
            case UNKNOWN:
                return new Evaluation(Evaluation.Kind.IMAGE_UNKNOWN, pCm, 0, null, null, List.of());
            default:
                return evaluate(pCm, s);
        }
    }

    /** The 9.1 table for a STUB newest group (the precondition already held). Pure. */
    public Evaluation evaluate(final long pCm, final Scan s) {
        if (s == null || !s.known()) {
            return new Evaluation(Evaluation.Kind.UNKNOWN, pCm, 0, null, null, List.of());
        }
        final List<LogicalShadow> source = off.contains(NegativeControl.FLOOR_READS_USABLE) ? s.usable() : s.verified();
        final long skipTarget = skipTarget(pCm, s);
        final List<LogicalShadow> restorable = new ArrayList<>();
        for (final LogicalShadow v : source) {
            if (restorable(v, pCm, skipTarget)) {
                restorable.add(v);
            }
        }
        if (pCm < 0) {
            return new Evaluation(Evaluation.Kind.NO_SNAPSHOT, pCm, 0, null, null, restorable);
        }
        final boolean twoProducers = rule == AnchorRule.TWO_PRODUCERS
                && !off.contains(NegativeControl.ANCHOR_RULE_IGNORED);
        int witnesses = 0;
        boolean covering = false;
        LogicalShadow anchor = null;
        if (off.contains(NegativeControl.FLOOR_NEWEST_COVERING_ONLY)) {
            // the pre-B1 reading: verifiedAtOrAbove answers the NEWEST verified >= P_cm, restorable or not
            if (!source.isEmpty() && source.get(0).logPosition() >= pCm
                    && restorable(source.get(0), pCm, skipTarget)) {
                covering = true;
                witnesses = witnesses(source.get(0));
                if (!twoProducers || witnesses >= 2) {
                    anchor = source.get(0);
                }
            }
        } else {
            for (final LogicalShadow v : restorable) {
                if (v.logPosition() < pCm) {
                    continue;
                }
                covering = true;
                final int w = witnesses(v);
                witnesses = Math.max(witnesses, w);
                if ((!twoProducers || w >= 2) && (anchor == null || v.logPosition() < anchor.logPosition())) {
                    anchor = v;
                }
            }
        }
        if (!covering) {
            return new Evaluation(Evaluation.Kind.NO_COVERING, pCm, 0, null, null, restorable, witnesses);
        }
        if (anchor == null) {
            return new Evaluation(Evaluation.Kind.NO_WITNESS, pCm, 0, null, null, restorable, witnesses);
        }
        if (margin == Margin.NONE || off.contains(NegativeControl.FLOOR_MARGIN_IGNORED)) {
            return new Evaluation(Evaluation.Kind.FLOOR, pCm, pCm, anchor, null, restorable, witnesses);
        }
        final List<LogicalShadow> marginSource =
                off.contains(NegativeControl.FLOOR_MARGIN_OVER_ALL_VERIFIED) ? source : restorable;
        LogicalShadow prev = null;
        for (final LogicalShadow v : marginSource) {
            if (v.logPosition() < anchor.logPosition() && (prev == null || v.logPosition() > prev.logPosition())) {
                prev = v;
            }
        }
        if (prev == null) {
            return new Evaluation(Evaluation.Kind.NO_MARGIN, pCm, 0, anchor, null, restorable, witnesses);
        }
        return new Evaluation(Evaluation.Kind.FLOOR, pCm, Math.min(pCm, prev.logPosition()), anchor, prev,
                restorable, witnesses);
    }

    /**
     * The position SKIP would try ({@code newestAtOrAbove(P_cm + 1)} FOUND), or -1 when SKIP has no candidate (EMPTY,
     * or CONFLICT: SKIP is abandoned). Under {@link NegativeControl#FLOOR_SKIP_ANY_ABOVE} every position above P_cm
     * answers itself (the reading before SKIP was limited to the one shadow it tries).
     */
    private long skipTarget(final long pCm, final Scan s) {
        if (off.contains(NegativeControl.FLOOR_SKIP_ANY_ABOVE)) {
            return Long.MIN_VALUE;
        }
        final ShadowCatalog.Answer a = s.newestAtOrAbove(pCm + 1);
        return a.kind() == ShadowCatalog.Answer.Kind.FOUND ? a.shadow().logPosition() : -1;
    }

    /**
     * {@code restorable(v)} of the floor: an EQUAL or TAIL base at or below P_cm, or the ONE shadow SKIP tries when it is
     * skip-safe on this node.
     */
    private boolean restorable(final LogicalShadow v, final long pCm, final long skipTarget) {
        if (v.logPosition() <= pCm) {
            return true;
        }
        final boolean isSkipTarget = skipTarget == Long.MIN_VALUE || v.logPosition() == skipTarget;
        return isSkipTarget && skipSafe.test(v.representative().header());
    }

    /**
     * The purge pass: evaluates, records and returns the floor. Consumes {@link #purgeRequested}.
     */
    @Override
    public long getAsLong() {
        purgeRequested = false;
        final Evaluation e = evaluate();
        lastEvaluation = e;
        final RemoteFloor.Result r = remoteResult(e);
        final long floor = r == null ? e.floor() : Math.max(e.floor(), r.floor());
        lastApplied = floor;
        publish(e, r);
        if (r != null) {
            final String line = r.floor() > e.floor()
                    ? "purge floor " + floor + " behind shadows the other members hold (local floor " + e.floor()
                    + ", margin=" + margin.text() + ", anchorRule=" + rule.text() + "): " + r
                    : "no purge behind remote shadows (local floor " + e.floor() + "): " + r;
            if (!line.equals(lastRemoteLine)) {
                lastRemoteLine = line;
                System.out.println("[SHADOW-FLOOR] leader: " + line);
            }
            if (r.floor() > e.floor()) {
                counters.increment(ShadowHousekeeping.Counter.LEADER_REMOTE_FLOOR_APPLIED_TOTAL);
            }
        } else {
            lastRemoteLine = null;
        }
        if (e.kind() == Evaluation.Kind.NO_WITNESS && floor <= 0) {
            counters.increment(ShadowHousekeeping.Counter.FLOOR_NO_WITNESS_TOTAL);
        }
        long logStart;
        try {
            logStart = logStartPosition.getAsLong();
        } catch (final RuntimeException unreadable) {
            logStart = -1;
        }
        if (logStart > 0 && floor < logStart) {
            counters.increment(ShadowHousekeeping.Counter.FLOOR_REGRESSED_TOTAL);
            System.out.println("[SHADOW-FLOOR] floor " + floor + " is below the log start " + logStart
                    + " (already purged; nothing can un-purge): " + e);
        }
        return floor;
    }

    /** Housekeeping: a VERIFIED shadow appeared or the floor rose; the next pruner wake runs a purge pass. */
    public void requestPurge() {
        purgeRequested = true;
    }

    /** The pruner's wake predicate ({@code SnapshotLogPruner.wake(floor::purgeRequested)}). Not consuming. */
    public boolean purgeRequested() {
        return purgeRequested;
    }

    /** The floor the last purge pass returned, or -1 before the first. */
    public long lastApplied() {
        return lastApplied;
    }

    /** The evaluation the last purge pass used, or null. */
    public Evaluation lastEvaluation() {
        return lastEvaluation;
    }

    void publish(final Evaluation e) {
        publish(e, remoteResult(e));
    }

    /** {@code r}: the remote floor beside {@code e} on a leader, or null. */
    private void publish(final Evaluation e, final RemoteFloor.Result r) {
        final long floor = r == null ? e.floor() : Math.max(e.floor(), r.floor());
        counters.set(ShadowHousekeeping.Counter.LEADER_REMOTE_FLOOR_POSITION, r == null ? 0 : r.floor());
        counters.set(ShadowHousekeeping.Counter.LEADER_REMOTE_HOLDERS, r == null ? 0 : r.holders().size());
        counters.set(ShadowHousekeeping.Counter.FLOOR_UNKNOWN,
                e.kind() == Evaluation.Kind.UNKNOWN || e.kind() == Evaluation.Kind.IMAGE_UNKNOWN ? 1 : 0);
        counters.set(ShadowHousekeeping.Counter.FLOOR_POSITION, floor);
        counters.set(ShadowHousekeeping.Counter.FLOOR_LAG_BYTES,
                e.latestSnapshotPosition() < 0 ? 0 : Math.max(0, e.latestSnapshotPosition() - floor));
        counters.set(ShadowHousekeeping.Counter.ANCHOR_POSITION, e.anchorPosition());
        counters.set(ShadowHousekeeping.Counter.MARGIN_POSITION, e.marginPosition());
        counters.set(ShadowHousekeeping.Counter.ANCHOR_WITNESSES, Math.max(0, e.witnesses()));
    }
}
