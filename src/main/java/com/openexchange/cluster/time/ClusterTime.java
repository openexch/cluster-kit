// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * The unit of cluster time, as one value every comparison between a duration and a cluster timestamp goes through.
 *
 * <p>Cluster time is the timestamp the consensus module stamps on every log entry, in the unit of its
 * {@code ClusterClock}. A duration written in milliseconds (a constant named {@code *_MS}, a setting in ms) must be
 * converted into that unit before it is added to or compared with a cluster timestamp; dividing a timestamp by a raw
 * {@code 1_000} or {@code 60_000} is only right while the unit happens to be milliseconds. This class is the one place
 * that knows the factor.</p>
 *
 * <p>Only {@link TimeUnit#MILLISECONDS} and {@link TimeUnit#MICROSECONDS} are accepted: an epoch in nanoseconds does
 * not fit a JavaScript number exactly, and nothing else is a cluster clock unit. There is no default instance: the
 * engine binds the unit the log reports, tests name it.</p>
 *
 * <p>Conversions into cluster units saturate at {@link Long#MAX_VALUE} (and {@link Long#MIN_VALUE}), the existing
 * "too long means never" rule; conversions out of cluster units floor.</p>
 */
public final class ClusterTime {

    private static final ClusterTime MILLIS = new ClusterTime(TimeUnit.MILLISECONDS, 1L);
    private static final ClusterTime MICROS = new ClusterTime(TimeUnit.MICROSECONDS, 1_000L);

    private final TimeUnit unit;
    /** Cluster units per millisecond: 1 or 1000. */
    private final long perMilli;

    private ClusterTime(final TimeUnit unit, final long perMilli) {
        this.unit = unit;
        this.perMilli = perMilli;
    }

    /**
     * @throws IllegalArgumentException naming the unit, for anything but MILLISECONDS or MICROSECONDS
     */
    public static ClusterTime of(final TimeUnit unit) {
        Objects.requireNonNull(unit, "unit");
        // if, not an enum switch: a switch compiles to a synthetic ClusterTime$1 the replay scans would have to admit
        if (unit == TimeUnit.MILLISECONDS) {
            return MILLIS;
        }
        if (unit == TimeUnit.MICROSECONDS) {
            return MICROS;
        }
        throw new IllegalArgumentException("cluster time unit " + unit
                + " is not supported: only MILLISECONDS or MICROSECONDS");
    }

    public TimeUnit unit() {
        return unit;
    }

    /** A duration of {@code ms} milliseconds in cluster units, saturating. */
    public long millis(final long ms) {
        return scale(ms, perMilli);
    }

    /** A duration of {@code s} seconds in cluster units, saturating. */
    public long seconds(final long s) {
        return scale(scale(s, 1_000L), perMilli);
    }

    /** A duration of {@code m} minutes in cluster units, saturating. */
    public long minutes(final long m) {
        return scale(scale(m, 60_000L), perMilli);
    }

    /** {@code t + d}, saturating at {@link Long#MAX_VALUE} and {@link Long#MIN_VALUE}. */
    public long plus(final long t, final long d) {
        final long r = t + d;
        if (((t ^ r) & (d ^ r)) < 0) {
            return t < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
        return r;
    }

    /**
     * {@code floorDiv(t, period)}: the bucket a cluster timestamp falls in, for a period already in cluster units
     * ({@link #seconds(long)}, {@link #minutes(long)}).
     *
     * @throws IllegalArgumentException for a period of 0 or less
     */
    public long bucket(final long t, final long period) {
        if (period <= 0) {
            throw new IllegalArgumentException("bucket period must be > 0: " + period);
        }
        return Math.floorDiv(t, period);
    }

    /** A client's epoch-millisecond instant in cluster units, saturating. */
    public long fromEpochMillis(final long ms) {
        return scale(ms, perMilli);
    }

    /** A cluster timestamp or duration in milliseconds, floored: for ms outputs and wall-clock comparisons. */
    public long toMillis(final long t) {
        return Math.floorDiv(t, perMilli);
    }

    /** A cluster timestamp or duration in microseconds, saturating. */
    public long toMicros(final long t) {
        return scale(t, 1_000L / perMilli);
    }

    private static long scale(final long v, final long factor) {
        if (factor == 1L) {
            return v;
        }
        final long hi = Math.multiplyHigh(v, factor);
        final long lo = v * factor;
        if ((hi == 0 && lo >= 0) || (hi == -1 && lo < 0)) {
            return lo;
        }
        return v < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
    }

    @Override
    public String toString() {
        return "ClusterTime[" + unit + "]";
    }
}
