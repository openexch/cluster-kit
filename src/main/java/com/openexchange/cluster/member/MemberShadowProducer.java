// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.ConsensusReadiness;
import com.openexchange.cluster.DroppedEntries;
import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.log.LogCursor;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.shadow.ProducerDesignation;
import com.openexchange.cluster.shadow.OverdueImageRule;
import com.openexchange.cluster.shadow.ProducerWindowGuard;
import com.openexchange.cluster.shadow.ShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowIdentitySource;
import com.openexchange.cluster.shadow.ShadowImageBuffer;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.shadow.ShadowProducerSettings;
import com.openexchange.cluster.shadow.ShadowWriter;
import com.openexchange.cluster.shadow.ShadowWriterThread;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The follower producer of a member: one designated cluster follower per term writes an ALIGNED shadow of its own
 * engine image at exactly P_cm, serialized inside its own {@code onTakeSnapshot} after the stub was offered, into its
 * own archive. Nothing is serialized anywhere else: the service duty cycle polls the log before its background work,
 * so only the callback sees the engine as it is when the ClusterAction frame is applied.
 *
 * <p>With {@code SHADOW_PRODUCER=every-follower} there is no designation: each follower writes, and the two followers of
 * a three-member cluster are each other's witness. The rest of this text holds for both.</p>
 *
 * <p>Designation: the member whose id follows the leader's in the static members table, wrapping
 * ({@link ProducerDesignation}). The leader id of the current term comes from the leader's own {@code CommitPosition}
 * message ({@link ConsensusReadiness#leader()}), cross-checked against the log's {@code NewLeadershipTermEvent} when
 * this process saw that frame. Designation decides only whether THIS node serializes a copy of its own image into its
 * own archive: no peer reads it and no replicated value depends on it (a copy may be missing on one node after any
 * skip, busy or abort). A node restarted mid-term never sees the term's frame again, so the wire is the primary
 * source: a restarted designated follower produces at the next P_cm without an election.</p>
 *
 * <p>The guard is a conjunction read at each ClusterAction on the service thread, first false leg names the skip, every
 * skip is counted and none touches readiness or the snapshot: shadow mode and a stub written, no skip window, readiness
 * ready (as the last readiness poll outside the consensus module's SNAPSHOT state found it: during the action itself
 * the module is in SNAPSHOT and readiness reads consensus-inactive on every node by construction), role FOLLOWER, leader
 * known for this term (from that same poll), wire and log agree, designated, writer armed, writer idle, the log window
 * budget, and the image fitting the buffer (an overflow inside the serialize is caught here: the callback returns
 * normally, the member never dies for a shadow).</p>
 *
 * <p>The service thread pays the serialize only; the self-check, the offer, the recording and the registration run on
 * the writer thread ({@code shadow-writer-F<memberId>}) with its own archive client. A write in flight when this node
 * becomes LEADER is aborted and the writer purges its partial recording.</p>
 */
public final class MemberShadowProducer {

    /** An encoding below this is never reported as slow. */
    private static final long SLOW_NS = TimeUnit.SECONDS.toNanos(1);

    /** Why an ALIGNED was not produced at a ClusterAction ({@code shadow_producer_skipped_total{reason}}). */
    public enum Skip {
        NOT_SHADOW_MODE("not_shadow_mode"),
        FULL_IMAGE("full_image"),
        PRODUCER_NONE("producer_none"),
        SKIP_WINDOW("skip_window"),
        NOT_READY("not_ready"),
        LEADER("leader"),
        LEADER_UNKNOWN("leader_unknown"),
        DROPPED_ENTRIES("dropped_entries"),
        LEADER_MISMATCH("leader_mismatch"),
        NOT_DESIGNATED("not_designated"),
        UNARMED("unarmed"),
        BUSY("busy"),
        WINDOW_BUDGET("window_budget"),
        CAPACITY("capacity");

        private final String label;

        Skip(final String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }

    /** What the housekeeping armed after the ADOPT: the writer, its thread and the image buffer. */
    record Armed(ShadowWriter writer, ShadowWriterThread thread, ShadowImageBuffer image) {
    }

    /** The service-side state the guard reads; every supplier runs on the service thread. */
    public record Host(SnapshotMode mode, ShadowProducerSettings settings, NodeReadiness readiness, BooleanSupplier ready,
                Supplier<ConsensusReadiness> consensus,
                Supplier<ConsensusReadiness.LeaderCheckpoint> leaderOutsideSnapshot, BooleanSupplier isLeader,
                LongSupplier leadershipTermId, LongSupplier termBaseLogPosition, BooleanSupplier skipWindowActive,
                Supplier<MemberShadowHousekeeping> housekeeping, Supplier<MemberShadowFaults> faults,
                long alarmWindowMs) {
    }

    private final Host host;
    private final AtomicLongArray skipped = new AtomicLongArray(Skip.values().length);
    private final AtomicLong written = new AtomicLong();
    private final AtomicLong serialized = new AtomicLong();
    private final AtomicLong serializeFailed = new AtomicLong();
    private final AtomicLong deferredWindow = new AtomicLong();
    private final AtomicLong takenFitting = new AtomicLong();
    private final AtomicLong takenOverdue = new AtomicLong();
    private final AtomicLong takenForDisk = new AtomicLong();
    /** Window skips since the last image this member wrote or the last term it was not the writer of. */
    private final java.util.concurrent.atomic.AtomicInteger windowSkips = new java.util.concurrent.atomic.AtomicInteger();
    private final AtomicLong abortedLeader = new AtomicLong();
    private final AtomicLong leaderMismatch = new AtomicLong();
    private final AtomicLong serializedOutsideCallback = new AtomicLong();
    private volatile long serializeMsLast = -1;
    private volatile long serializeBytesLast = -1;
    private volatile long lastPosition = -1;
    private volatile int designatedGauge;
    private volatile String lastSkip = "none";
    /** True from a role change to LEADER that asked the writer to abort until the writer's result arrives. */
    private volatile boolean abortRequestedForLeader;
    private volatile long abortRequestedNs = -1;
    private volatile long abortLatencyNsLast = -1;

    private ProducerDesignation designation;
    private String designationMembers;
    private ProducerWindowGuard guard;
    private long logTermLeaderTerm = -1;
    private int logTermLeaderId = -1;
    private long mismatchLineTerm = -1;
    private boolean capacityLinePrinted;
    private boolean fallbackLinePrinted;
    private final long startNs = System.nanoTime();
    private long lastDesignationNs;
    private boolean designationSampled;
    private long designatedSinceNs = -1;
    private volatile long lastWrittenNs = -1;
    private long lastQuietLineNs = -1;

    /** The state check on request; null: the engine wired none. */
    private StateCheck stateCheck;
    /** Null, or what says that this member's state has entries that are not in the cluster's log. */
    private DroppedEntries dropped;

    public MemberShadowProducer(final Host host) {
        this.host = Objects.requireNonNull(host, "host");
    }

    /** Answers {@link StateCheck} requests at this member's snapshots; call it before the first one. */
    public MemberShadowProducer stateCheck(final StateCheck check) {
        this.stateCheck = Objects.requireNonNull(check, "check");
        check.start();
        return this;
    }

    /** No image is encoded or handed to the writer once {@code guard} has a finding; call it before the first snapshot. */
    public MemberShadowProducer droppedEntries(final DroppedEntries guard) {
        this.dropped = Objects.requireNonNull(guard, "guard");
        return this;
    }

    private boolean holdsDropped() {
        if (dropped == null) {
            return false;
        }
        try {
            dropped.check();
            return false;
        } catch (final DroppedEntries.Stop found) {
            return true; // the member is ending; its snapshot callback asks the guard too
        }
    }

    // ------------------------------------------------------------------------------------------------ inputs

    /** The log frame's leader id for the term (the cross-check); seen live and during replay, in log order. */
    public void onNewLeadershipTermEvent(final long leadershipTermId, final int leaderMemberId) {
        logTermLeaderTerm = leadershipTermId;
        logTermLeaderId = leaderMemberId;
    }

    /** The log term leader as this process saw it: {@code {term, id}}, {@code {-1, -1}} until a frame was seen. */
    long[] logTermLeader() {
        return new long[] {logTermLeaderTerm, logTermLeaderId};
    }

    /** The members table (static, identical on every node), from the consensus context; null without one. */
    public void members(final String clusterMembers) {
        if (clusterMembers != null && !clusterMembers.equals(designationMembers)) {
            designation = ProducerDesignation.ofClusterMembers(clusterMembers);
            designationMembers = clusterMembers;
        }
    }

    /** The log channel's receiver window, the guard's {@code W}; built once. */
    public void receiverWindow(final long windowBytes) {
        final ShadowProducerSettings s = host.settings();
        guard = new ProducerWindowGuard(windowBytes, s.windowBudgetPct(), s.rateWindowMs(), s.serializeEstimateMs());
    }

    long receiverWindow() {
        return guard == null ? -1 : guard.windowBytes();
    }

    /**
     * The service's background work, once per duty cycle at depth 0: the rate sample (the guard keeps at most one a
     * second) and the designation gauge (at most every 10 ms), plus the producer-side diagnostic line.
     */
    public void onBackgroundWork(final long nowNs, final long logPosition, final int selfMemberId) {
        if (stateCheck != null) {
            final StateCheck.Ticket t = stateCheck.ticket();
            if (t != null) {
                tendStateCheck(t, selfMemberId);
            }
        }
        if (host.mode() != SnapshotMode.SHADOW || !host.settings().enabled()) {
            return;
        }
        if (guard != null) {
            guard.sample(nowNs, logPosition);
        }
        if (designationSampled && nowNs - lastDesignationNs < TimeUnit.MILLISECONDS.toNanos(10)) {
            return;
        }
        designationSampled = true;
        lastDesignationNs = nowNs;
        final int d = designationNow(selfMemberId);
        designatedGauge = d;
        if (d == 1 && designatedSinceNs < 0) {
            designatedSinceNs = nowNs;
        }
        final long windowNs = TimeUnit.MILLISECONDS.toNanos(host.alarmWindowMs());
        final long since = Math.max(designatedSinceNs, lastWrittenNs);
        if (designatedSinceNs >= 0 && nowNs - since >= windowNs
                && (lastQuietLineNs < 0 || nowNs - lastQuietLineNs >= windowNs)) {
            lastQuietLineNs = nowNs;
            System.err.println("[SHADOW-PRODUCER] CRITICAL: " + writerRole() + " wrote no ALIGNED for "
                    + TimeUnit.NANOSECONDS.toMinutes(nowNs - since) + " min: last skip " + lastSkip);
        }
        if (d != 1) {
            designatedSinceNs = -1;
        }
    }

    /** {@code shadow_producer_designated}: 1 designated and FOLLOWER, 0 not, -1 leader unknown. */
    private int designationNow(final int self) {
        if (host.isLeader().getAsBoolean()) {
            return 0;
        }
        final ConsensusReadiness cr = host.consensus().get();
        final int leader = leaderId(cr == null ? null : cr.leader());
        if (leader < 0) {
            return -1;
        }
        return everyFollower() || designation != null && designation.isDesignated(self, leader) ? 1 : 0;
    }

    /** {@code SHADOW_PRODUCER=every-follower}: no designation, each follower writes. */
    private boolean everyFollower() {
        return host.settings().mode() == ShadowProducerSettings.Mode.EVERY_FOLLOWER;
    }

    /** 1 when every follower writes and the engine wired no full images for the time without pairs; -1: not known yet. */
    private int fallbackMissing() {
        if (host.mode() != SnapshotMode.SHADOW || !everyFollower()) {
            return 0;
        }
        final MemberShadowHousekeeping hk = host.housekeeping().get();
        return hk == null ? -1 : hk.hasFullImageFallback() ? 0 : 1;
    }

    /**
     * The current term's leader id from the commit wire, or -1 when {@code cp} names none for the service's current term.
     * The negative-control seams: {@code leaderFromLogOnly} reads the log frame instead (the hole a mid-term restart
     * opens), {@code wireLeaderOverride} replaces the wire id (a mismatch).
     */
    private int leaderId(final ConsensusReadiness.LeaderCheckpoint cp) {
        final MemberShadowFaults f = host.faults().get();
        final long term = host.leadershipTermId().getAsLong();
        if (term < 0) {
            return -1;
        }
        if (f.leaderFromLogOnly()) {
            return logTermLeaderTerm == term ? logTermLeaderId : -1;
        }
        if (cp == null || cp.term() != term || cp.leaderMemberId() < 0) {
            return -1;
        }
        return f.wireLeaderOverride() >= 0 ? f.wireLeaderOverride() : cp.leaderMemberId();
    }

    /** The current leader's archive control endpoint from the commit wire (the puller's skip), or null. */
    public String leaderArchiveEndpoint() {
        final ConsensusReadiness cr = host.consensus().get();
        final ConsensusReadiness.LeaderCheckpoint cp = cr == null ? null : cr.leader();
        final ProducerDesignation d = designation;
        return cp == null || d == null || cp.leaderMemberId() < 0 ? null : d.archiveEndpoint(cp.leaderMemberId());
    }

    // ------------------------------------------------------------------------------------------------ the action

    /**
     * Inside {@code onTakeSnapshot}, after the stub was offered: the guard, then the serialize and the hand-off.
     * Never throws a {@code RuntimeException} (a producer failure is not a snapshot failure); an {@code Error}
     * propagates.
     *
     * @param imageBeside a shadow belongs beside this snapshot: it is a stub, or a full image {@link FullImageFallback}
     *                    asked for (without shadows beside its full images a member could never see a pair again)
     * @param encodedInNs how long the image took to encode when {@code applier.serialize} only copies one that is at
     *                    hand; 0 when it encodes. The guard of the next image asks for the time of an encoding.
     *                    A copy is always taken: the member stood still for the encoding already
     * @return {@code aligned} or {@code skipped:<reason>} for the snapshot line
     */
    public String onClusterAction(final long pCm, final boolean imageBeside, final boolean inWindow, final int selfMemberId,
                           final long clusterTime, final int depth,
                           final long encodedInNs, final ShadowEngine applier, final ShadowIdentitySource identity) {
        if (holdsDropped()) {
            return skip(Skip.DROPPED_ENTRIES, pCm, "");
        }
        StateCheck.Ticket check = stateCheck == null ? null : stateCheck.take();
        if (check != null) {
            final StateCheckAnswer.Reason refusal = refusal(check, imageBeside, inWindow, identity);
            if (refusal != null) {
                check.notKnown(refusal);
                check = null;
            }
        }
        final String result = produce(pCm, imageBeside, inWindow, selfMemberId, clusterTime, depth, encodedInNs, applier,
                identity, check);
        if (check != null && !check.used()) {
            // this member writes no image here: the one encoding of this snapshot is the check's
            measure(check, pCm, selfMemberId, clusterTime, encodedInNs, applier, identity);
        }
        return result;
    }

    private String produce(final long pCm, final boolean imageBeside, final boolean inWindow, final int selfMemberId,
                           final long clusterTime, final int depth, final long encodedInNs, final ShadowEngine applier,
                           final ShadowIdentitySource identity, final StateCheck.Ticket check) {
        final MemberShadowFaults f = host.faults().get();
        if (host.mode() != SnapshotMode.SHADOW) {
            skipped.incrementAndGet(Skip.NOT_SHADOW_MODE.ordinal());
            return "off";
        }
        if (fallbackMissing() == 1 && !fallbackLinePrinted) {
            fallbackLinePrinted = true;
            System.err.println("[SHADOW-PRODUCER] CRITICAL: SHADOW_PRODUCER=every-follower without FullImageFallback:"
                    + " while no pair of images arrives nothing cuts the log and the disk fills. The engine must call"
                    + " MemberShadowHousekeeping.fullImageFallback() and ask FullImageFallback at every snapshot");
        }
        if (!imageBeside) {
            return skip(Skip.FULL_IMAGE, pCm, "");
        }
        if (!host.settings().enabled()) {
            return skip(Skip.PRODUCER_NONE, pCm, "");
        }
        if ((inWindow || host.skipWindowActive().getAsBoolean()) && !f.alignedGuardOff()) {
            return skip(Skip.SKIP_WINDOW, pCm, "");
        }
        if ((!host.ready().getAsBoolean() || f.notReadyInjected()) && !f.readyGuardOff()) {
            return skip(Skip.NOT_READY, pCm, host.readiness().describe());
        }
        if (host.isLeader().getAsBoolean() && !f.producerOnLeader()) {
            windowSkips.set(0);
            return skip(Skip.LEADER, pCm, "");
        }
        final long term = host.leadershipTermId().getAsLong();
        // negative control only: the role leg off, the leader names itself and takes the designation
        final boolean leaderControl = f.producerOnLeader() && host.isLeader().getAsBoolean();
        final int leader = leaderControl ? selfMemberId : leaderId(host.leaderOutsideSnapshot().get());
        if (leader < 0) {
            return skip(Skip.LEADER_UNKNOWN, pCm, "term " + term);
        }
        if (!f.leaderFromLogOnly() && logTermLeaderTerm == term && logTermLeaderId >= 0 && logTermLeaderId != leader) {
            leaderMismatch.incrementAndGet();
            if (mismatchLineTerm != term) {
                mismatchLineTerm = term;
                System.err.println("[SHADOW-PRODUCER] CRITICAL: leader id disagrees: commit wire says " + leader
                        + ", term event says " + logTermLeaderId + " for term " + term + ": not producing");
            }
            return skip(Skip.LEADER_MISMATCH, pCm, "wire " + leader + " log " + logTermLeaderId);
        }
        if (!f.designationOff() && !leaderControl && !everyFollower()
                && (designation == null || !designation.isDesignated(selfMemberId, leader))) {
            windowSkips.set(0);
            return skip(Skip.NOT_DESIGNATED, pCm, "leader " + leader + " designated "
                    + (designation == null ? -1 : designation.designated(leader)));
        }
        final MemberShadowHousekeeping hk = host.housekeeping().get();
        final Armed armed = hk == null ? null : hk.armedProducer();
        if (armed == null || guard == null) {
            final boolean late = System.nanoTime() - startNs > TimeUnit.MILLISECONDS.toNanos(host.alarmWindowMs());
            if (late) {
                System.err.println("[SHADOW-PRODUCER] CRITICAL: the " + writerRole() + "'s writer is not armed at P_cm="
                        + pCm + " (no ADOPT seen, or the housekeeping is not running)");
            }
            return skip(Skip.UNARMED, pCm, guard == null ? "no receiver window" : "writer not armed");
        }
        if (!armed.thread().isIdle()) {
            return skip(Skip.BUSY, pCm, "");
        }
        final long nowNs = System.nanoTime();
        guard.stateBytes(hk.stateBytes());
        final long tLast = guard.serializeNs(armed.image().payloadCapacity());
        final boolean measureWindow = encodedInNs <= 0 && !f.windowGuardOff();
        if (measureWindow && everyFollower()) {
            // no budget: an image that fits makes nobody wait. The measured time stays: both followers would stand still
            // together at every other snapshot, and the copy beside a full snapshot measures again
            if (!guard.fits(nowNs, tLast)) {
                deferredWindow.incrementAndGet();
                return skip(Skip.WINDOW_BUDGET, pCm, guard.describe(nowNs, tLast, ProducerWindowGuard.FITS_PCT)
                        + "; every follower writes here and both would stand still: full snapshots take over after "
                        + FullImageFallback.UNWITNESSED_LIMIT + " without a pair");
            }
        } else if (measureWindow && ProducerWindowGuard.defer(guard.rateBytesPerSecond(nowNs), tLast,
                guard.windowBytes(), guard.budgetPct())) {
            final int diskUsedPct = f.diskUsedPct(hk.growth().usedPct());
            final OverdueImageRule.Verdict v = OverdueImageRule.decide(windowSkips.getAndIncrement(),
                    guard.fits(nowNs, tLast), hk.othersUp(nowNs), diskUsedPct);
            final String numbers = guard.describe(nowNs, tLast, guard.budgetPct());
            hk.lookAtOthers(guard.windowBytes());
            if (!v.takes()) {
                deferredWindow.incrementAndGet();
                guard.deferred();
                return skip(Skip.WINDOW_BUDGET, pCm, numbers + (v == OverdueImageRule.Verdict.WAIT ? "; overdue, but "
                        + hk.othersText(nowNs) + ": waits, taken in any case from " + OverdueImageRule.DISK_USED_PCT
                        + " % of the disk on (now " + diskUsedPct + ")" : ""));
            }
            if (v == OverdueImageRule.Verdict.TAKE_FITS) {
                takenFitting.incrementAndGet();
                System.out.println("[SHADOW-PRODUCER] taking the ALIGNED at P_cm=" + pCm + " above the budget ("
                        + numbers + "): " + OverdueImageRule.SKIPS + " or more snapshots in a row had none, and it still"
                        + " fits the log window");
            } else {
                (v == OverdueImageRule.Verdict.TAKE ? takenOverdue : takenForDisk).incrementAndGet();
                System.err.println("[SHADOW-PRODUCER] WARNING: taking the ALIGNED at P_cm=" + pCm + " although it"
                        + " outlasts the log window (" + numbers + "): " + OverdueImageRule.SKIPS + " or more snapshots in a"
                        + " row had none and the log is not cut without one"
                        + (v == OverdueImageRule.Verdict.TAKE_DISK ? "; " + hk.othersText(nowNs) + ", but "
                        + diskUsedPct + " % of the disk is used" : "") + ". Commits may wait for it");
            }
        }
        final long termBase = host.termBaseLogPosition().getAsLong();
        final ShadowImageBuffer image = armed.image();
        final long t0 = System.nanoTime();
        final int n;
        try {
            n = encode(applier, image, f);
        } catch (final IndexOutOfBoundsException overflow) {
            checkFailed(check, StateCheckAnswer.Reason.BUFFER_TOO_SMALL);
            if (f.capacityGuardOff()) {
                throw overflow; // negative control: the catch removed, the callback fails
            }
            return capacity(pCm, image, overflow);
        } catch (final RuntimeException failed) {
            checkFailed(check, overflowIn(failed) ? StateCheckAnswer.Reason.BUFFER_TOO_SMALL
                    : StateCheckAnswer.Reason.ENCODE_FAILED);
            if (overflowIn(failed)) {
                if (f.capacityGuardOff()) {
                    throw failed;
                }
                return capacity(pCm, image, failed);
            }
            serializeFailed.incrementAndGet();
            System.err.println("[SHADOW-PRODUCER] CRITICAL: the ALIGNED serialize at P_cm=" + pCm + " failed: "
                    + failed + " (the cluster snapshot is unaffected: the stub was offered before)");
            return "skipped:serialize_failed";
        }
        final long tNs = System.nanoTime() - t0;
        image.setPayloadLength(n);
        final long encodeNs = encodedInNs > 0 ? encodedInNs : tNs;
        encodingTook(selfMemberId, encodeNs, n);
        if (encodeNs > SLOW_NS && encodeNs > 2 * ProducerWindowGuard.assumedNs(n)) {
            System.err.println("[SHADOW-PRODUCER] WARNING: encoding the image at P_cm=" + pCm + " took "
                    + TimeUnit.NANOSECONDS.toMillis(encodeNs) + " ms for " + n + " B, more than twice the "
                    + TimeUnit.NANOSECONDS.toMillis(ProducerWindowGuard.assumedNs(n)) + " ms assumed for its size; the"
                    + " service thread stood still meanwhile");
        }
        serializeMsLast = TimeUnit.NANOSECONDS.toMillis(tNs);
        serializeBytesLast = n;
        serialized.incrementAndGet();
        if (depth == 0) {
            serializedOutsideCallback.incrementAndGet();
        }
        if (holdsDropped()) {
            checkFailed(check, StateCheckAnswer.Reason.DROPPED_ENTRIES);
            return skip(Skip.DROPPED_ENTRIES, pCm, "found while it was encoded");
        }
        final ShadowWriterThread.Request request = ShadowWriterThread.Request.of(image, applier.engineId(),
                ShadowKind.ALIGNED, new LogCursor(pCm, clusterTime, term, Math.max(-1L, termBase)), identity);
        if (check != null) {
            check.encoded(TimeUnit.NANOSECONDS.toMillis(encodeNs));
        }
        if (!(check == null ? armed.thread().offer(request) : armed.thread().offer(request, true, check))) {
            checkFailed(check, StateCheckAnswer.Reason.BUSY);
            return skip(Skip.BUSY, pCm, "the writer refused the hand-off");
        }
        if (check != null) {
            check.handedOver();
        }
        lastSkip = "none";
        return "aligned";
    }

    private static int encode(final ShadowEngine applier, final ShadowImageBuffer image, final MemberShadowFaults f) {
        final int n = applier.serialize(image.payloadView());
        if (n > image.payloadCapacity()) {
            throw new IndexOutOfBoundsException("image " + n + " B above the buffer " + image.payloadCapacity() + " B");
        }
        if (f.producerSerializeDelayMs() > 0) {
            slowly(f.producerSerializeDelayMs()); // test seam only: an engine that takes long and serves the client
        }
        return n;
    }

    // ------------------------------------------------------------------------------------------------ the state check

    private static void checkFailed(final StateCheck.Ticket check, final StateCheckAnswer.Reason reason) {
        if (check != null) {
            check.notKnown(reason);
        }
    }

    /** Between two log entries: arms a new request or refuses it, and ends an armed one when the leadership changed. */
    private void tendStateCheck(final StateCheck.Ticket t, final int selfMemberId) {
        if (t.taken()) {
            return;
        }
        final long term = host.leadershipTermId().getAsLong();
        final boolean leads = host.isLeader().getAsBoolean();
        if (t.armed()) {
            if (!t.sameLeadership(term, leads)) {
                t.notKnown(StateCheckAnswer.Reason.LEADER_CHANGED);
            }
            return;
        }
        final MemberShadowHousekeeping hk = host.housekeeping().get();
        final Armed armed = hk == null ? null : hk.armedProducer();
        final StateCheckAnswer.Reason refusal = host.mode() != SnapshotMode.SHADOW
                ? StateCheckAnswer.Reason.NOT_SHADOW_MODE
                : !host.ready().getAsBoolean() ? StateCheckAnswer.Reason.NOT_READY
                : term < 0 ? StateCheckAnswer.Reason.TERM_UNKNOWN
                : leads && t.request().write() ? StateCheckAnswer.Reason.WRITE_ON_LEADER
                : armed == null ? StateCheckAnswer.Reason.NO_WRITER
                : pauseRefusal(t, selfMemberId, hk, armed, !leads && (t.request().write() || designatedGauge != 0));
        if (refusal != null) {
            t.notKnown(refusal);
        } else {
            t.arm(term, leads);
        }
    }

    /** Why the state at this snapshot is no answer to {@code t}, or null. */
    private StateCheckAnswer.Reason refusal(final StateCheck.Ticket t, final boolean imageBeside, final boolean inWindow,
                                            final ShadowIdentitySource identity) {
        return t.late() ? StateCheckAnswer.Reason.EXPIRED
                : !t.sameLeadership(host.leadershipTermId().getAsLong(), host.isLeader().getAsBoolean())
                ? StateCheckAnswer.Reason.LEADER_CHANGED
                : !host.ready().getAsBoolean() ? StateCheckAnswer.Reason.NOT_READY
                : inWindow || host.skipWindowActive().getAsBoolean() ? StateCheckAnswer.Reason.SKIP_WINDOW
                : !imageBeside ? StateCheckAnswer.Reason.FULL_IMAGE
                : identity.genesisId() != t.request().genesis() ? StateCheckAnswer.Reason.OTHER_GENESIS
                : host.termBaseLogPosition().getAsLong() < 0 ? StateCheckAnswer.Reason.TERM_UNKNOWN : null;
    }

    /**
     * Whether the encoding would outlast the request's limit, by this member's own last one or else by a guess. Without a
     * measurement and without a size the guess is about the buffer, not the state: a member that writes no image here
     * ({@code writes} false) tries instead, because its encoding ends at the limit.
     */
    private StateCheckAnswer.Reason pauseRefusal(final StateCheck.Ticket t, final int selfMemberId,
                                                 final MemberShadowHousekeeping hk, final Armed armed,
                                                 final boolean writes) {
        final long limitNs = TimeUnit.MILLISECONDS.toNanos(t.request().maxPauseMs());
        final long bytes = hk.stateBytes();
        final long expectedNs = stateCheck.expectedNs(selfMemberId, bytes);
        if (expectedNs >= 0) {
            return expectedNs > limitNs ? StateCheckAnswer.Reason.PAUSE_TOO_LONG : null;
        }
        if (bytes < 0 && !writes) {
            return null;
        }
        final long largest = armed.image().payloadCapacity();
        final long guessNs;
        if (guard == null) {
            guessNs = ProducerWindowGuard.assumedNs(bytes < 0 ? largest : bytes);
        } else {
            guard.stateBytes(bytes);
            guessNs = guard.serializeNs(largest);
        }
        return guessNs > limitNs ? StateCheckAnswer.Reason.PAUSE_UNKNOWN : null;
    }

    /** An encoding of the whole state that was measured: for the next image, and for the next check. */
    private void encodingTook(final int selfMemberId, final long ns, final int bytes) {
        if (guard != null) {
            guard.serialized(ns, bytes);
        }
        if (stateCheck != null) {
            stateCheck.encoded(selfMemberId, ns, bytes);
        }
    }

    /**
     * The encoding of a member that writes no image at this snapshot: the leader, or a follower that is not designated
     * or was skipped. Into the writer's own buffer, which every member that can write one holds since its start; the
     * digest, and the image a follower was asked for, are the writer thread's work. Nothing is thrown: whatever goes
     * wrong is the answer, and the snapshot is complete already.
     */
    private void measure(final StateCheck.Ticket check, final long pCm, final int selfMemberId, final long clusterTime,
                         final long encodedInNs, final ShadowEngine applier, final ShadowIdentitySource identity) {
        try {
            final MemberShadowHousekeeping hk = host.housekeeping().get();
            final Armed armed = hk == null ? null : hk.armedProducer();
            if (armed == null) {
                check.notKnown(StateCheckAnswer.Reason.NO_WRITER);
                return;
            }
            if (!armed.thread().isIdle()) {
                check.notKnown(StateCheckAnswer.Reason.BUSY);
                return;
            }
            final boolean writes = check.request().write() && !host.isLeader().getAsBoolean();
            final StateCheckAnswer.Reason tooLong = encodedInNs > 0 ? null
                    : pauseRefusal(check, selfMemberId, hk, armed, writes);
            if (tooLong != null) {
                check.notKnown(tooLong);
                return;
            }
            final ShadowImageBuffer image = armed.image();
            final long t0 = System.nanoTime();
            final int n;
            if (encodedInNs > 0 || writes) {
                n = encode(applier, image, host.faults().get());
            } else {
                // for the digest alone: the member goes on when the time is up, whatever was expected
                final int[] length = new int[1];
                com.openexchange.cluster.LongWork.within(System::nanoTime,
                        TimeUnit.MILLISECONDS.toNanos(check.request().maxPauseMs()),
                        () -> length[0] = encode(applier, image, host.faults().get()));
                n = length[0];
            }
            final long encodeNs = encodedInNs > 0 ? encodedInNs : System.nanoTime() - t0;
            image.setPayloadLength(n);
            encodingTook(selfMemberId, encodeNs, n);
            serializeMsLast = TimeUnit.NANOSECONDS.toMillis(encodeNs);
            serializeBytesLast = n;
            check.encoded(TimeUnit.NANOSECONDS.toMillis(encodeNs));
            final ShadowWriterThread.Request request = ShadowWriterThread.Request.of(image, applier.engineId(),
                    ShadowKind.ALIGNED, new LogCursor(pCm, clusterTime, host.leadershipTermId().getAsLong(),
                    host.termBaseLogPosition().getAsLong()), identity);
            if (armed.thread().offer(request, writes, check)) {
                check.handedOver();
            } else {
                check.notKnown(StateCheckAnswer.Reason.BUSY);
            }
        } catch (final Throwable failed) {
            System.err.println("[STATE-CHECK] the state at P_cm=" + pCm + " could not be encoded: " + failed + " (the"
                    + " snapshot is unaffected)");
            check.notKnown(com.openexchange.cluster.LongWork.OutOfTime.in(failed)
                    ? StateCheckAnswer.Reason.PAUSE_TOO_LONG
                    : overflowIn(failed) ? StateCheckAnswer.Reason.BUFFER_TOO_SMALL
                    : StateCheckAnswer.Reason.ENCODE_FAILED);
        }
    }

    private String capacity(final long pCm, final ShadowImageBuffer image, final Throwable overflow) {
        if (!capacityLinePrinted) {
            capacityLinePrinted = true;
            System.err.println("[SHADOW-PRODUCER] CRITICAL: the engine image does not fit SHADOW_PRODUCER_BUFFER_MB ("
                    + image.payloadCapacity() + " B) at P_cm=" + pCm + ": " + overflow + " (raise the setting; the"
                    + " stub snapshot is intact)");
        }
        return skip(Skip.CAPACITY, pCm, "buffer " + image.payloadCapacity() + " B");
    }

    /** An {@code IndexOutOfBoundsException} anywhere in the cause chain (the codec has no size function). */
    static boolean overflowIn(final Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof IndexOutOfBoundsException) {
                return true;
            }
        }
        return false;
    }

    private String skip(final Skip reason, final long pCm, final String detail) {
        skipped.incrementAndGet(reason.ordinal());
        lastSkip = reason.label;
        System.out.println("[SHADOW-PRODUCER] skipped the ALIGNED at P_cm=" + pCm + ": " + reason.label
                + (detail.isEmpty() ? "" : " (" + detail + ")"));
        return "skipped:" + reason.label;
    }

    private String writerRole() {
        return everyFollower() ? "follower" : "designated follower";
    }

    static void slowly(final long ms) {
        try {
            for (long left = ms; left > 0; left -= 10) {
                Thread.sleep(Math.min(10, left));
                com.openexchange.cluster.LongWork.serve();
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------------------------------------ role, result

    /** On the transition to LEADER: abort a write in flight (its partial recording is purged by the writer). */
    public void onRoleChange(final boolean leader) {
        if (!leader || host.faults().get().leaderFinishesWrite()) {
            return;
        }
        final MemberShadowHousekeeping hk = host.housekeeping().get();
        final Armed armed = hk == null ? null : hk.armedProducer();
        if (armed != null && !armed.thread().isIdle()) {
            abortRequestedForLeader = true;
            abortRequestedNs = System.nanoTime();
            armed.thread().abort();
            System.out.println("[SHADOW-PRODUCER] this node became LEADER with an ALIGNED write in flight: abort"
                    + " requested (the partial recording is purged)");
        }
    }

    /** The writer thread's result listener. */
    public void onWriteResult(final ShadowWriterThread.Request request, final ShadowWriter.WriteResult result) {
        final boolean abortForLeader = abortRequestedForLeader;
        abortRequestedForLeader = false;
        if (result.ok()) {
            written.incrementAndGet();
            windowSkips.set(0);
            final MemberShadowHousekeeping hk = host.housekeeping().get();
            if (hk != null) {
                hk.lookAtOthers(0);
            }
            lastPosition = request.at().logPosition();
            lastWrittenNs = System.nanoTime();
            System.out.println("[SHADOW-PRODUCER] wrote the ALIGNED at P_cm=" + request.at().logPosition() + ": "
                    + result);
            return;
        }
        if (abortForLeader && result.reason() == ShadowWriter.Reason.ABORTED) {
            abortedLeader.incrementAndGet();
            abortLatencyNsLast = abortRequestedNs < 0 ? -1 : System.nanoTime() - abortRequestedNs;
            System.out.println("[SHADOW-PRODUCER] the ALIGNED at P_cm=" + request.at().logPosition() + " was aborted on"
                    + " becoming LEADER after " + TimeUnit.NANOSECONDS.toMillis(abortLatencyNsLast) + " ms: " + result);
            return;
        }
        if (result.reason() == ShadowWriter.Reason.NOT_MONOTONE) {
            System.out.println("[SHADOW-PRODUCER] the ALIGNED at P_cm=" + request.at().logPosition() + " was already"
                    + " written by this producer: " + result);
            return;
        }
        System.err.println("[SHADOW-PRODUCER] CRITICAL: the ALIGNED write at P_cm=" + request.at().logPosition()
                + " failed: " + result);
    }

    // ------------------------------------------------------------------------------------------------ metrics

    long skipped(final Skip reason) {
        return skipped.get(reason.ordinal());
    }

    long written() {
        return written.get();
    }

    long serialized() {
        return serialized.get();
    }

    long serializedOutsideCallback() {
        return serializedOutsideCallback.get();
    }

    long abortedLeader() {
        return abortedLeader.get();
    }

    long abortLatencyNsLast() {
        return abortLatencyNsLast;
    }

    long deferredWindow() {
        return deferredWindow.get();
    }

    int designated() {
        return designatedGauge;
    }

    private long growth(final java.util.function.ToLongFunction<LogGrowth> value) {
        final MemberShadowHousekeeping hk = host.housekeeping().get();
        return hk == null ? -1 : value.applyAsLong(hk.growth());
    }

    public void metrics(final MemberMetrics body) {
        body.gauge("shadow_producer_designated", "1 while this node is the follower that writes, 0 while not,"
                + " -1 while the current term's leader is unknown", () -> designatedGauge);
        body.gauge("shadow_producer_armed", "1 once this process can write an image. After a start it first reads back the"
                + " images it holds, and a snapshot before that gets none from it (-1: no housekeeping)",
                () -> {
                    final MemberShadowHousekeeping hk = host.housekeeping().get();
                    return hk == null ? -1 : hk.armedProducer() == null ? 0 : 1;
                });
        body.counter("archive_sessions_reopened_total", "Clients of this process replaced because the archive had ended"
                + " their session unread", com.openexchange.cluster.ArchiveSessions::reopenedTotal);
        body.gauge("shadow_producer_fallback_missing", "1 when every follower writes images but the engine wired no full"
                + " snapshots for the time without pairs: nothing bounds the log then (-1: no housekeeping)",
                this::fallbackMissing);
        body.counter("shadow_producer_written_total", "ALIGNED shadows this member wrote at P_cm", written::get);
        body.counter("shadow_producer_serialize_total", "ALIGNED serializes inside onTakeSnapshot", serialized::get);
        body.gauge("shadow_producer_serialize_ms_last", "The last ALIGNED serialize on the service thread, ms (-1:"
                + " none)", () -> serializeMsLast);
        body.gauge("shadow_producer_serialize_bytes_last", "The engine image size of the last ALIGNED serialize, bytes"
                + " (-1: none); an image above the buffer keeps the last value and counts a capacity skip",
                () -> serializeBytesLast);
        body.gauge("shadow_producer_buffer_bytes", "The room for the engine image, bytes (SHADOW_PRODUCER_BUFFER_MB)",
                () -> host.settings().bufferBytes());
        body.gauge("shadow_producer_last_position", "P_cm of the last ALIGNED this member wrote (-1: none)",
                () -> lastPosition);
        final Skip[] reasons = Skip.values();
        final String[] names = new String[reasons.length];
        final LongSupplier[] values = new LongSupplier[reasons.length];
        for (int i = 0; i < reasons.length; i++) {
            final Skip r = reasons[i];
            names[i] = r.label;
            values[i] = () -> skipped.get(r.ordinal());
        }
        body.labelledGauge("shadow_producer_skipped_total", "ClusterActions without an ALIGNED, by the first false"
                + " guard leg (cumulative)", "reason", names, values);
        body.counter("shadow_producer_deferred_window_total", "ALIGNED skipped by the log window budget",
                deferredWindow::get);
        body.counter("shadow_producer_overdue_fitting_taken_total", "ALIGNED taken above the window budget but inside the"
                + " log window, because the snapshots before had none (no commit waits for them)", takenFitting::get);
        body.counter("shadow_producer_overdue_taken_total", "ALIGNED taken although they outlast the log window, because"
                + " the snapshots before had none (commits may wait for each)", takenOverdue::get);
        body.counter("shadow_producer_overdue_taken_disk_total", "The same with another member away or behind, because the"
                + " disk fills", takenForDisk::get);
        body.gauge("shadow_snapshots_without_pair", "Snapshots after the newest one with a verified pair of images: the"
                + " log is not cut for them (-1: not known, or this member leads)",
                () -> growth(g -> g.snapshotsWithoutPair()));
        body.gauge("shadow_log_growth_bytes_per_second", "Growth of this member's cluster log over the last ten minutes",
                () -> growth(LogGrowth::bytesPerSecond));
        body.gauge("shadow_disk_free_bytes", "Free bytes of the volume of this member's cluster directory (-1: not known)",
                () -> growth(LogGrowth::freeBytes));
        body.gauge("shadow_disk_full_seconds", "Seconds until that volume is full if nothing cuts the log (-1: the log"
                + " does not grow)", () -> growth(LogGrowth::secondsUntilFull));
        body.counter("shadow_producer_aborted_leader_total", "ALIGNED writes aborted on becoming LEADER",
                abortedLeader::get);
        body.counter("shadow_producer_leader_mismatch_total", "ClusterActions where the commit wire and the term event"
                + " named different leaders", leaderMismatch::get);
        body.counter("shadow_producer_serialize_failed_total", "ALIGNED serializes that threw (not a snapshot failure)",
                serializeFailed::get);
        body.text(() -> {
            final MemberShadowHousekeeping hk = host.housekeeping().get();
            return hk == null ? "" : ShadowImageMetrics.render(hk.engineName(), hk.floor().scan(),
                    hk.counters().get(ShadowHousekeeping.Counter.ATTESTED_ANCHOR_POSITION), hk.origins());
        });
    }
}
