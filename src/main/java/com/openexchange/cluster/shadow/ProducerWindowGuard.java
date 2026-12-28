// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * The follower producer's two service-thread bounds, pure and single-threaded (the service thread samples and
 * decides).
 *
 * <p>Window: while a follower serializes, its log subscribers stop and the log image's window stops advancing. Up to
 * {@code R x T_ser = W} nothing is lost and no commit waits. Above it the follower drops log that nobody sends again,
 * and has to catch up from the leader's archive. The guard produces at once iff
 * {@code R_recent x T_last <= W x budgetPct / 100}, where
 * {@code R_recent} is the log growth over the last {@code rateWindowMs} from the samples the host takes about once a
 * second ({@link #sample}, a ring of {@value #RING}), {@code T_last} is this node's last serialize duration, scaled
 * to the state's size as the newest image this node holds tells it ({@link #stateBytes}), and {@code W} is the log channel's receiver window. A horizon with fewer than
 * two samples has no rate and produces (no estimate is not a stall). Between that budget and {@value #FITS_PCT} % of
 * {@code W} ({@link #fits}) an image still fits the window: the designated follower takes some of those
 * ({@link OverdueImageRule}); where every follower writes they are all taken, and the budget defers nothing.</p>
 *
 * <p>Before the first serialize of a process {@code T_last} is that size at {@value #ASSUMED_BYTES_PER_SECOND} B/s, a
 * low speed. No fixed time stands in for it: one of a second stops the images of a small exchange at a steady rate for
 * good, because nothing is ever measured then. A size nobody knows is the largest one the host can write.</p>
 *
 * <p>A measured time that defers an image of the designated follower is not kept for good: nothing would ever measure
 * again. {@link #deferred()} drops one that is above the assumed time of its size, so after one slow image the next but
 * one is judged by its size. Where every follower writes it is kept: dropping it would let both stand still again at
 * every other snapshot. There the copy beside a full snapshot measures again, and full snapshots come by themselves
 * after three without a pair ({@code FullImageFallback}).</p>
 *
 * <p>A wrong estimate never costs correctness: at worst the follower leaves the log and catches up from the leader's
 * archive, and commits wait when too few others are left. A deferred position is not retried at another position.</p>
 */
public final class ProducerWindowGuard {

    /** What a serialize is assumed to do per second until one was measured in this process. */
    public static final long ASSUMED_BYTES_PER_SECOND = 200_000_000L;
    /** Up to this much of the window an image counts as fitting it; the rest is for what the estimate does not see. */
    public static final int FITS_PCT = 90;
    /** The sample ring length. */
    public static final int RING = 64;
    /** Samples closer together than this are ignored (the host may call more often). */
    public static final long SAMPLE_SPACING_NS = TimeUnit.SECONDS.toNanos(1);

    /** What the guard answers for one ClusterAction. */
    public enum Decision {
        PRODUCE, WINDOW_BUDGET
    }

    private final long windowBytes;
    private final int budgetPct;
    private final long rateWindowNs;
    private final Set<NegativeControl> off;
    private final long[] sampleNs = new long[RING];
    private final long[] samplePosition = new long[RING];
    private int count;
    private int next;
    private long lastSerializeNs;
    private boolean measured;
    /** No {@code SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS}: the first estimate comes from the state's size. */
    private final boolean bySize;
    private long serializedBytes = -1;
    private long stateBytes = -1;

    /**
     * @param windowBytes         the log channel's receiver window ({@code rcv-wnd}), bytes, > 0
     * @param budgetPct           1..100
     * @param rateWindowMs        the {@code R_recent} horizon, {@value ShadowProducerSettings#MIN_RATE_WINDOW_MS}..
     *                            {@value ShadowProducerSettings#MAX_RATE_WINDOW_MS}
     * @param serializeEstimateMs {@code T_last} before the first measured serialize, up to
     *                            {@value ShadowProducerSettings#MAX_SERIALIZE_ESTIMATE_MS}; 0: from the state's size
     */
    public ProducerWindowGuard(final long windowBytes, final int budgetPct, final long rateWindowMs,
                               final long serializeEstimateMs) {
        this(windowBytes, budgetPct, rateWindowMs, serializeEstimateMs, EnumSet.noneOf(NegativeControl.class));
    }

    ProducerWindowGuard(final long windowBytes, final int budgetPct, final long rateWindowMs,
                        final long serializeEstimateMs, final Set<NegativeControl> off) {
        if (windowBytes <= 0) {
            throw new IllegalArgumentException("windowBytes must be > 0: " + windowBytes);
        }
        if (budgetPct < ShadowProducerSettings.MIN_WINDOW_BUDGET_PCT
                || budgetPct > ShadowProducerSettings.MAX_WINDOW_BUDGET_PCT) {
            throw new IllegalArgumentException(ShadowProducerSettings.WINDOW_BUDGET_PCT + " must be "
                    + ShadowProducerSettings.MIN_WINDOW_BUDGET_PCT + ".." + ShadowProducerSettings.MAX_WINDOW_BUDGET_PCT
                    + ": " + budgetPct);
        }
        if (rateWindowMs < ShadowProducerSettings.MIN_RATE_WINDOW_MS
                || rateWindowMs > ShadowProducerSettings.MAX_RATE_WINDOW_MS) {
            throw new IllegalArgumentException(ShadowProducerSettings.RATE_WINDOW_MS + " must be "
                    + ShadowProducerSettings.MIN_RATE_WINDOW_MS + ".." + ShadowProducerSettings.MAX_RATE_WINDOW_MS
                    + " ms: " + rateWindowMs);
        }
        if (serializeEstimateMs < ShadowProducerSettings.MIN_SERIALIZE_ESTIMATE_MS
                || serializeEstimateMs > ShadowProducerSettings.MAX_SERIALIZE_ESTIMATE_MS) {
            throw new IllegalArgumentException(ShadowProducerSettings.SERIALIZE_ESTIMATE_MS + " must be "
                    + ShadowProducerSettings.MIN_SERIALIZE_ESTIMATE_MS + ".."
                    + ShadowProducerSettings.MAX_SERIALIZE_ESTIMATE_MS + " ms: " + serializeEstimateMs);
        }
        this.windowBytes = windowBytes;
        this.budgetPct = budgetPct;
        this.rateWindowNs = TimeUnit.MILLISECONDS.toNanos(rateWindowMs);
        this.bySize = serializeEstimateMs == 0;
        this.lastSerializeNs = TimeUnit.MILLISECONDS.toNanos(serializeEstimateMs);
        this.off = off.isEmpty() ? EnumSet.noneOf(NegativeControl.class) : EnumSet.copyOf(off);
    }

    /** True when {@code R x T > W x pct / 100}: the serialize would outlast the budgeted window. */
    public static boolean defer(final double rateBytesPerSecond, final long serializeNs, final long windowBytes,
                                final int budgetPct) {
        final double bytesDuring = rateBytesPerSecond * (serializeNs / 1e9);
        return bytesDuring > windowBytes * (budgetPct / 100.0);
    }

    /** One {@code (now, log position)} sample; ignored when within {@link #SAMPLE_SPACING_NS} of the last. */
    public boolean sample(final long nowNs, final long logPosition) {
        if (count > 0) {
            final int last = (next - 1 + RING) % RING;
            if (nowNs - sampleNs[last] < SAMPLE_SPACING_NS) {
                return false;
            }
        }
        sampleNs[next] = nowNs;
        samplePosition[next] = logPosition;
        next = (next + 1) % RING;
        count = Math.min(RING, count + 1);
        return true;
    }

    /** {@code R_recent} in bytes per second over the horizon ending now; 0 with fewer than two samples in it. */
    public double rateBytesPerSecond(final long nowNs) {
        int oldest = -1;
        int newest = -1;
        for (int i = 0; i < count; i++) {
            final int at = (next - 1 - i + RING) % RING;
            if (nowNs - sampleNs[at] > rateWindowNs) {
                break;
            }
            if (newest < 0) {
                newest = at;
            }
            oldest = at;
        }
        if (newest < 0 || oldest == newest) {
            return 0;
        }
        final long dt = sampleNs[newest] - sampleNs[oldest];
        final long bytes = samplePosition[newest] - samplePosition[oldest];
        return dt <= 0 || bytes <= 0 ? 0 : bytes * 1e9 / dt;
    }

    /** A completed serialize of {@code bytes}: the next decision's {@code T_last}. */
    public void serialized(final long durationNs, final long bytes) {
        if (durationNs >= 0) {
            lastSerializeNs = durationNs;
            serializedBytes = bytes;
            stateBytes = bytes;
            measured = true;
        }
    }

    /** The state's size as the newest image this node holds tells it; below 0: unknown, the last known one stays. */
    public void stateBytes(final long bytes) {
        if (bytes >= 0) {
            stateBytes = bytes;
        }
    }

    /** {@code T_last} in ns for the state as it is now; {@code largestBytes} stands for a size nobody knows. */
    public long serializeNs(final long largestBytes) {
        if (measured) {
            return stateBytes <= serializedBytes || serializedBytes <= 0 ? lastSerializeNs
                    : (long)((double)lastSerializeNs * stateBytes / serializedBytes);
        }
        return bySize ? assumedNs(stateBytes < 0 ? largestBytes : stateBytes) : lastSerializeNs;
    }

    /** The time an image of {@code bytes} takes at the assumed speed. */
    public static long assumedNs(final long bytes) {
        return (long)(bytes * 1e9 / ASSUMED_BYTES_PER_SECOND);
    }

    /** An image was put off for its time: a measured one above the assumed time of its size no longer counts. */
    public void deferred() {
        if (measured) {
            lastSerializeNs = Math.min(lastSerializeNs, assumedNs(serializedBytes));
        }
    }

    /** True once a serialize was measured in this process. */
    public boolean measured() {
        return measured;
    }

    public long windowBytes() {
        return windowBytes;
    }

    public int budgetPct() {
        return budgetPct;
    }

    /** True when an image of {@code serializeNs} stays inside the window at the rate of now ({@link #FITS_PCT}). */
    public boolean fits(final long nowNs, final long serializeNs) {
        return !defer(rateBytesPerSecond(nowNs), serializeNs, windowBytes, FITS_PCT);
    }

    public Decision decide(final long nowNs, final long largestBytes) {
        return !off.contains(NegativeControl.WINDOW_GUARD_OFF) && defer(rateBytesPerSecond(nowNs),
                serializeNs(largestBytes), windowBytes, budgetPct) ? Decision.WINDOW_BUDGET : Decision.PRODUCE;
    }

    /** {@code R=<B/s> T=<ms> W=<B> limit=<pct>%}: what a skip line names. */
    public String describe(final long nowNs, final long serializeNs, final int limitPct) {
        return "R=" + Math.round(rateBytesPerSecond(nowNs)) + "B/s T=" + TimeUnit.NANOSECONDS.toMillis(serializeNs)
                + "ms W=" + windowBytes + "B limit=" + limitPct + "%";
    }
}
