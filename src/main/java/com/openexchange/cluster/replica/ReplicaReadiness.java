// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.time.ClusterTime;
import org.agrona.concurrent.EpochClock;
import org.agrona.concurrent.NanoClock;

import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The replica's {@code /ready} and {@code /health}.
 *
 * <p>Ready iff all hold, first failing input named in the detail:</p>
 * <ol>
 *   <li>bootstrap done ({@code restore_path} LOCAL_SHADOW or GENESIS), not refused, not fenced;</li>
 *   <li>the follower ticked within {@code REPLICA_READY_STALE_MS};</li>
 *   <li>no disk-full shadow write outstanding;</li>
 *   <li>a live recording L exists and its {@code RecordingPos} counter is alive for L (the bounded replay on the
 *       supplier is alive); otherwise the follower's detail ({@code awaiting live recording}, or {@code auth rejected}
 *       after an AUTHENTICATION_REJECTED since the last response);</li>
 *   <li>{@code recorded - applied <= REPLICA_READY_MAX_LAG_BYTES};</li>
 *   <li>the newest shadow written within {@code REPLICA_READY_SHADOW_AGE_MS} (0 disables; counted from boot while
 *       none was written in this process, so the first window after boot is "not ready until the first shadow");</li>
 *   <li>{@code wallNow - toMillis(clusterTime(last applied frame)) <=
 *       REPLICA_READY_TIME_LAG_MS} (default 3 000, 0 disables), caught up or not. The core leader arms its leader
 *       liveness timer (500 ms) on leadership gain, so a healthy log ticks at least every 500 ms of cluster time; a
 *       still log is a frozen or partitioned supplier, which a quiet cluster can no longer be mistaken for. The former
 *       idle branch ({@code time-lag-idle}, ready) is gone; only the {@code TIME_LAG_IDLE_ALLOWED} control brings it
 *       back. Coupling: this input relies on the leader liveness timer keeping a tick of at most 1 s.</li>
 * </ol>
 *
 * <p>Never an input: the backup state (it leaves BACKING_UP at every query, CBA:1002-1007), wall-clock log progress.
 * {@code /health}: the follower and the housekeeping thread ticked within {@code REPLICA_LIVENESS_STALE_MS}. Node-local
 * health only: nothing here reaches the applier.</p>
 */
public final class ReplicaReadiness {

    /** {@code shadow_replica_restore_path}. */
    public enum RestorePath {
        NONE(0), LOCAL_SHADOW(1), GENESIS(2), PULLED_SHADOW(3), REFUSED(4);

        private final int code;

        RestorePath(final int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    /** {@code ClusterBackup.State.BACKING_UP}'s code. */
    static final long BACKING_UP = 5;

    private final long readyStaleNs;
    private final long livenessStaleNs;
    private final long maxLagBytes;
    private final long shadowAgeNs;
    private final long timeLagMs;
    private final NanoClock clock;
    private final EpochClock wall;
    private final ClusterTime time;
    private final LongSupplier backupState;
    private final LongSupplier lastShadowWrittenNs;
    private final Set<ReplicaNegativeControl> off;
    private final long bootNs;

    private volatile RestorePath restorePath = RestorePath.NONE;
    private volatile String bootstrapDetail = "bootstrap: starting";
    private volatile String refused;
    private volatile String fenced;
    /** What of a latched hold's record is not on disk yet, null when nothing. */
    private volatile String notOnRecord;
    /** The mismatch on record the replica is held on, null when none. */
    private volatile String heldOnRecord;
    private volatile boolean stopping;
    private volatile boolean rebootstrapping;
    /** Non-null while a re-bootstrap is needed but no shadow above L.stop exists (the follower sets and clears it). */
    private volatile String rebootstrapNotTaken;
    private volatile String logAhead;
    private volatile long followerTickNs;
    private volatile boolean followerTicked;
    private volatile long housekeepingTickNs;
    private volatile boolean housekeepingTicked;
    private volatile boolean liveAlive;
    private volatile String liveDetail = "awaiting live recording";
    private volatile boolean authRejected;
    private volatile long applied = -1;
    private volatile long recorded = -1;
    private volatile long appliedClusterTime = -1;
    private volatile String diskFull;
    private volatile boolean verified;
    private volatile String verifyDetail = "unverified continuation: not started";

    /**
     * @param lastShadowWrittenNs the writer's completion time of the newest OK write in this process, -1 for none
     * @param backupState         the backup state counter, read only by the READINESS_FROM_BACKUP_STATE control and
     *                            the detail
     */
    public ReplicaReadiness(final long readyStaleMs, final long livenessStaleMs, final long maxLagBytes,
                            final long shadowAgeMs, final long timeLagMs, final NanoClock clock, final EpochClock wall,
                            final ClusterTime time, final LongSupplier backupState,
                            final LongSupplier lastShadowWrittenNs,
                            final Set<ReplicaNegativeControl> off) {
        if (readyStaleMs <= 0 || livenessStaleMs < readyStaleMs || maxLagBytes <= 0 || shadowAgeMs < 0
                || timeLagMs < 0) {
            throw new IllegalArgumentException("invalid replica readiness bounds: readyStaleMs=" + readyStaleMs
                    + " livenessStaleMs=" + livenessStaleMs + " maxLagBytes=" + maxLagBytes + " shadowAgeMs="
                    + shadowAgeMs + " timeLagMs=" + timeLagMs);
        }
        this.readyStaleNs = TimeUnit.MILLISECONDS.toNanos(readyStaleMs);
        this.livenessStaleNs = TimeUnit.MILLISECONDS.toNanos(livenessStaleMs);
        this.maxLagBytes = maxLagBytes;
        this.shadowAgeNs = TimeUnit.MILLISECONDS.toNanos(shadowAgeMs);
        this.timeLagMs = timeLagMs;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.wall = Objects.requireNonNull(wall, "wall");
        this.time = Objects.requireNonNull(time, "time");
        this.backupState = Objects.requireNonNull(backupState, "backupState");
        this.lastShadowWrittenNs = Objects.requireNonNull(lastShadowWrittenNs, "lastShadowWrittenNs");
        this.off = off.isEmpty() ? EnumSet.noneOf(ReplicaNegativeControl.class) : EnumSet.copyOf(off);
        this.bootNs = clock.nanoTime();
    }

    // ------------------------------------------------------------------------------------------------ inputs

    public void bootstrapping(final String detail) {
        bootstrapDetail = Objects.requireNonNull(detail, "detail");
    }

    public void restored(final RestorePath path) {
        if (path != RestorePath.LOCAL_SHADOW && path != RestorePath.GENESIS && path != RestorePath.PULLED_SHADOW) {
            throw new IllegalArgumentException("restored with " + path);
        }
        restorePath = path;
    }

    /** A refused bootstrap: never ready again in this process. */
    public void refused(final String reason) {
        refused = reason == null ? "unspecified" : reason;
        restorePath = RestorePath.REFUSED;
    }

    /** Fenced: 503 {@code fenced:<reason>} until the process exits. */
    public void fenced(final String reason) {
        if (fenced == null) {
            fenced = reason == null ? "unspecified" : reason;
        }
    }

    /** Part of the fenced reading while the hold's record is not on disk; null clears it. */
    void notOnRecord(final String text) {
        notOnRecord = text;
    }

    /** {@link RecordedHolds#readyText}: 503 from the first probe on, bootstrap included; null clears it. */
    void heldOnRecord(final String text) {
        heldOnRecord = text;
    }

    public void stopping() {
        stopping = true;
    }

    /** A re-bootstrap was decided: 503 {@code rebootstrap: restarting} until the process exits 3. */
    public void rebootstrapping() {
        rebootstrapping = true;
    }

    /**
     * The members pruned past this replica and no shadow above L.stop exists yet: the plain reason reads before every
     * reading but the gate (the replica cannot be ready: its live recording is not alive). Null clears it.
     */
    public void rebootstrapNotTaken(final String detail) {
        rebootstrapNotTaken = detail;
    }

    /** This replica's log ends above what the supplier has; null: it does not, as far as is known. */
    void logAhead(final String detail) {
        logAhead = detail;
    }

    public void followerTick() {
        followerTickNs = clock.nanoTime();
        followerTicked = true;
    }

    public void housekeepingTick() {
        housekeepingTickNs = clock.nanoTime();
        housekeepingTicked = true;
    }

    /** The live recording's state as the follower read it (the counter rule), with its detail when not alive. */
    public void live(final boolean alive, final String detail) {
        liveAlive = alive;
        if (!alive) {
            liveDetail = detail == null ? "awaiting live recording" : detail;
        }
    }

    /** An AUTHENTICATION_REJECTED since the last backup response (the events listener sets and clears). */
    public void authRejected(final boolean rejected) {
        authRejected = rejected;
    }

    public void positions(final long applied, final long recorded) {
        this.applied = applied;
        this.recorded = recorded;
    }

    /** The cluster time of the last applied frame, in the log's unit. */
    public void appliedClusterTime(final long clusterTime) {
        appliedClusterTime = clusterTime;
    }

    /**
     * Whether the continuation is VERIFIED (a full replay from genesis, or a byte-equal ALIGNED
     * compare with a member snapshot passed). Fail closed: false until the follower says otherwise.
     */
    public void verified(final boolean verified, final String detail) {
        this.verifyDetail = verified ? null : (detail == null ? "unverified continuation" : detail);
        this.verified = verified;
    }

    /** Non-null while a shadow write was refused for disk space. */
    public void diskFull(final String detail) {
        diskFull = detail;
    }

    public RestorePath restorePath() {
        return restorePath;
    }

    public String fencedReason() {
        return fenced;
    }

    /**
     * The wall clock minus the cluster time of the last applied frame, in milliseconds; -1 before any frame. The
     * cluster time is converted out of the log's unit first: the bound and the metric are milliseconds.
     */
    public static long timeLagMs(final long wallMs, final long appliedClusterTime, final ClusterTime time) {
        return appliedClusterTime < 0 ? -1 : wallMs - time.toMillis(appliedClusterTime);
    }

    // ------------------------------------------------------------------------------------------------ probe

    public NodeReadiness.Probe probe() {
        // every writer's timestamp is captured BEFORE our clock read: a newer tick must never read as a negative age
        final boolean ft = followerTicked;
        final long ftNs = followerTickNs;
        final boolean ht = housekeepingTicked;
        final long htNs = housekeepingTickNs;
        final long a = applied;
        final long r = recorded;
        final long act = appliedClusterTime;
        final long written = lastShadowWrittenNs.getAsLong();
        final long nowNs = clock.nanoTime();
        final long timeLag = timeLagMs(wall.time(), act, time);
        final long shadowAge = age(nowNs, written < 0 ? bootNs : written);
        final boolean alive = liveAlive;
        final String reason = off.contains(ReplicaNegativeControl.READINESS_FROM_BACKUP_STATE)
                ? backupStateReason() : reason(nowNs, ft, ftNs, a, r, alive, timeLag, shadowAge);
        final boolean live = ft && age(nowNs, ftNs) < livenessStaleNs && ht && age(nowNs, htNs) < livenessStaleNs;
        final boolean ready = reason.equals("ready") || reason.equals("ready time-lag-idle");
        final String detail = "role=REPLICA recovery=" + reason
                + " restore=" + restorePath
                + " applied=" + a
                + " recorded=" + r
                + " lagBytes=" + (a < 0 || r < 0 ? -1 : r - a)
                + " timeLagMs=" + timeLag
                + " shadowAgeMs=" + TimeUnit.NANOSECONDS.toMillis(shadowAge)
                + " liveRecording=" + (alive ? "alive" : "none")
                + " backupState=" + backupState.getAsLong()
                + " followerTickAgeMs=" + (ft ? TimeUnit.NANOSECONDS.toMillis(age(nowNs, ftNs)) : -1)
                + " housekeepingTickAgeMs=" + (ht ? TimeUnit.NANOSECONDS.toMillis(age(nowNs, htNs)) : -1)
                + (verified ? " verify=VERIFIED" : " verify=" + verifyDetail);
        return new NodeReadiness.Probe(live, ready, detail);
    }

    private String reason(final long nowNs, final boolean ft, final long ftNs, final long a, final long r,
                          final boolean alive, final long timeLag, final long shadowAge) {
        final String early = gate();
        if (early != null) {
            return early;
        }
        final String notTaken = rebootstrapNotTaken;
        if (notTaken != null) {
            return notTaken;
        }
        final String ahead = logAhead;
        if (ahead != null && !alive) {
            return ahead;
        }
        if (!verified) {
            return "unverified continuation"; // the detail names what the trust waits for
        }
        if (!ft || age(nowNs, ftNs) >= readyStaleNs) {
            return "stale-follower";
        }
        final String disk = diskFull;
        if (disk != null) {
            return disk;
        }
        if (!alive) {
            return authRejected ? "auth rejected" : liveDetail;
        }
        if (a < 0 || r < 0) {
            return "unknown-position";
        }
        if (r - a > maxLagBytes) {
            return "apply-lag";
        }
        if (shadowAgeNs > 0 && shadowAge > shadowAgeNs) {
            return "shadow-age";
        }
        if (timeLagMs > 0 && timeLag > timeLagMs) {
            if (r == a && off.contains(ReplicaNegativeControl.TIME_LAG_IDLE_ALLOWED)) {
                return "ready time-lag-idle"; // NC only: the dropped idle reading
            }
            return "time-lag";
        }
        return "ready";
    }

    /** Stopping, fenced, refused, bootstrap not done: the inputs no other reading may override. */
    private String gate() {
        if (rebootstrapping) {
            return "rebootstrap: restarting";
        }
        if (stopping) {
            return "stopping";
        }
        final String f = fenced;
        if (f != null) {
            final String n = notOnRecord;
            return "fenced:" + f + (n == null ? "" : "; " + n);
        }
        final String rf = refused;
        if (rf != null) {
            return "refused:" + rf;
        }
        final String h = heldOnRecord;
        if (h != null) {
            return h;
        }
        final RestorePath p = restorePath;
        if (p != RestorePath.LOCAL_SHADOW && p != RestorePath.GENESIS && p != RestorePath.PULLED_SHADOW) {
            return bootstrapDetail;
        }
        return null;
    }

    /** NC READINESS_FROM_BACKUP_STATE: the backup-state rule, which flaps at every query. */
    private String backupStateReason() {
        final String early = gate();
        if (early != null) {
            return early;
        }
        return backupState.getAsLong() == BACKING_UP ? "ready" : "backup-state";
    }

    private static long age(final long now, final long then) {
        final long elapsed = now - then;
        return elapsed < 0 ? Long.MAX_VALUE : elapsed;
    }
}
