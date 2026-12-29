// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;

import java.io.File;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Turns a snapshot into reclaimed disk, on the node that took it.
 *
 * <p>An Aeron snapshot does not truncate anything - it only ADDS recordings.
 * The log below it stays on disk until something purges it, and until now that
 * something was the admin gateway shelling out {@link ArchiveHousekeeping} per
 * node. Take the gateway away and the engine snapshots forever into a disk that
 * never gets smaller, which is the same ending by a slower road: /dev/shm
 * fills, the archive fails writes with "No space left on device", nodes
 * terminate.</p>
 *
 * <h2>Why a thread and not the duty cycle</h2>
 *
 * <p>Purging is an archive control request and a directory of file deletions.
 * Neither belongs on the thread that matches orders. This runs on its own
 * daemon thread with its own archive client, wakes a few times a minute, and
 * does nothing at all unless the snapshot counter moved.</p>
 *
 * <h2>What it purges, and what that costs</h2>
 *
 * <p>Log segments below THIS node's newest snapshot, and never below the retention floor: the lowest position a
 * member of the cluster may still need from this node's log.</p>
 *
 * <h2>The retention floor</h2>
 *
 * <p>A member that is down while the others snapshot and purge comes back at its old position and asks the leader
 * for the log from there. If any member that may lead by then has purged past that position, the member can never
 * catch up. So no member purges past what a member still needs, and the rule is one every member can apply whoever
 * leads:</p>
 *
 * <ul>
 *   <li><b>The leader</b> holds its purge at the lowest position of any member ({@link RetentionWatermark}). It
 *       asks its own consensus module on every wake and remembers what it hears, so a member that goes silent is
 *       held at the position the leader last saw it at.</li>
 *   <li><b>A follower</b> never purges past the leader's log start position, which it reads from the leader's
 *       archive ({@link LogExtent}). That start position is durable state every member can read; it is not held in
 *       any one node's memory.</li>
 *   <li><b>A new leader</b> therefore starts with a log that reaches at least as far back as the old leader's did.
 *       It has not heard from a member that was down before it was elected, so it counts that member at its own log
 *       start: it purges nothing more until the member reports, or the bound below passes.</li>
 * </ul>
 *
 * <h2>The bound: a member that stays down for ever</h2>
 *
 * <p>The floor must not hold the log for ever, or one dead member fills every disk. A member that has held the
 * floor for {@link #MEMBER_WAIT_MS_ENV} (required, no default) since it last moved or was last heard from while
 * level with the leader, or that is {@link #MEMBER_WAIT_BYTES_ENV} (required, no default) behind the newest snapshot,
 * is written off: one STRANDED line on the leader, and the purge proceeds past it. If that member returns below the leader's log start it cannot catch up
 * from the log; its {@link CatchupWatchdog} ends it with a CRITICAL line naming both positions, and it has to be
 * reseeded. The same bound applies to a floor this node cannot work out (no answer from its consensus module, a
 * follower that cannot read the leader's archive): it holds its log for the wait, then says so and purges to its own
 * snapshot again; while the floor is unknown {@link #lastError()} says so. The time half runs on the local clock and restarts when leadership moves, which only makes it more
 * patient; the byte half does not depend on a clock.</p>
 *
 * <p>A purge pass runs after a snapshot. A pass the retention floor stopped (below this node's own floor and its
 * newest snapshot) is not the last word until the next snapshot: the floor is read again one poll interval later, then
 * on a doubling backoff up to {@link #RECHECK_MAX_MS_ENV} (required, no default), and a floor that rose starts a
 * purge pass at once. So a follower follows its leader's log start within that bound, not a snapshot interval later.</p>
 *
 * <p>{@link #FLOOR_MODE_ENV}{@code =report} computes and logs the floor without applying it (the purge then goes to
 * this node's own snapshot, as before the floor existed).</p>
 *
 * <h2>The off-box watermark</h2>
 *
 * <p>A deployment that keeps a copy of the log off the cluster's hosts sets {@code RETENTION_OFFBOX=required} and
 * tells each member, through a file on that member ({@link OffBoxWatermark}), how far the copy reaches. The purge
 * then goes to the lowest of this node's own floor, the retention floor and that position. A watermark that is lost,
 * unreadable, from another cluster or above this member's commit position holds the log from its start, and only a
 * correct watermark or an operator's explicit release moves it. This bound has no wait in time, but it has a limit in
 * bytes: at most {@code RETENTION_OFFBOX_MAX_HOLD_BYTES} behind the commit position are held for the copy, so a store
 * that is away never fills the disk. Past the limit the purge goes on under the other bounds, and the log it takes is
 * recorded as a gap before it is purged ({@link OffBoxGaps}). A pass this bound stopped is looked at again on the same
 * backoff as the retention floor; while only the limit moves, a new pass waits for a whole segment of log.
 * {@code RETENTION_OFFBOX} has no default; {@code off} changes nothing.</p>
 *
 * <p>Two guards, both cheap. A node purges nothing unless it reports itself
 * caught up ({@link NodeReadiness#ready()}) - a member still replaying has no
 * business deleting log. And a purge that finds a snapshot recording missing
 * from the archive says so as a CRITICAL, because that node's
 * recover-from-snapshot is already broken.</p>
 */
public final class SnapshotLogPruner {

    /** How often the snapshot counter is read, and the leader's member positions are noted. */
    private static final long POLL_INTERVAL_MS = 5_000;

    /** Required on a member. {@code apply}: the purge is bounded by the retention floor. {@code report}: it is only logged. */
    public static final String FLOOR_MODE_ENV = "RETENTION_FLOOR";
    public static final String FLOOR_MODE_PROP = "retention.floor";
    /**
     * How long the floor waits for a member that does not move, or for a floor that cannot be worked out, before
     * the purge proceeds without it (1000..604800000 ms, required on a member).
     */
    public static final String MEMBER_WAIT_MS_ENV = "RETENTION_MEMBER_WAIT_MS";
    public static final String MEMBER_WAIT_MS_PROP = "retention.member.wait.ms";
    public static final long MIN_MEMBER_WAIT_MS = 1_000;
    public static final long MAX_MEMBER_WAIT_MS = TimeUnit.DAYS.toMillis(7);
    /**
     * How far behind the newest snapshot a member may be before the floor stops waiting for it
     * (1048576..1099511627776 bytes, required on a member).
     */
    public static final String MEMBER_WAIT_BYTES_ENV = "RETENTION_MEMBER_WAIT_BYTES";
    public static final String MEMBER_WAIT_BYTES_PROP = "retention.member.wait.bytes";
    public static final long MIN_MEMBER_WAIT_BYTES = 1L << 20;
    public static final long MAX_MEMBER_WAIT_BYTES = 1L << 40;

    /**
     * The longest wait between two re-checks of a retention floor that limited the last purge pass (1000..3600000 ms,
     * required on a member). After such a pass the floor is read again without a new snapshot: first one poll interval
     * later, then doubling up to this bound, and a floor that rose starts a purge pass at once.
     */
    public static final String RECHECK_MAX_MS_ENV = "RETENTION_RECHECK_MAX_MS";
    public static final String RECHECK_MAX_MS_PROP = "retention.recheck.max.ms";
    public static final long MIN_RECHECK_MAX_MS = 1_000;
    public static final long MAX_RECHECK_MAX_MS = 3_600_000;

    /** What the pruner does with the retention floor. */
    public enum FloorMode { APPLY, REPORT }

    /**
     * A thread that has not woken for this long (or for ten poll intervals, if that is longer) is a problem for
     * {@link #healthProblem()}. One wake may take long: it holds the shadow housekeeping's deep reads and the
     * timeouts of two archives.
     */
    static final long STALE_WAKE_MS = 300_000;

    /** How long to wait for the consensus module to answer a members query. */
    private static final long QUERY_TIMEOUT_MS = 1_000;

    private static final OffBoxWatermark.Held NOT_CAUGHT_UP = new OffBoxWatermark.Held("not caught up",
        "this member, which is not caught up and purges nothing until it is");

    private final File clusterDir;
    private final AeronArchive.Context archiveContext;
    private final int clusterId;
    private final BooleanSupplier caughtUp;
    /**
     * Each pruner thread's own mapping of the driver's counters file, open while that thread runs: the engine's Aeron
     * client can close by itself, without a call of {@link #stop}, while the thread reads. By thread: {@link #stop}
     * does not wait, so an old thread may still end while a new one runs.
     */
    private final ThreadLocal<CountersFile> countersFile = new ThreadLocal<>();

    /**
     * The lowest position any consumer still needs. Long.MAX_VALUE means "no
     * external constraint", which is all a single member can know today - the
     * seam is here so the retention watermark can be plugged in without
     * reopening the purge path.
     */
    private volatile java.util.function.LongSupplier watermark = () -> Long.MAX_VALUE;

    // The retention floor. Null until reportWatermark() wires it.
    private java.util.function.LongFunction<ClusterMemberPositions.Snapshot> positions;
    /** Set by reportWatermark or recheckMaxMs(); no floor is applied before reportWatermark wires it. */
    private long recheckMaxMs;
    /** The last pass was limited by the retention floor: the floor is read again on a backoff (pruner thread). */
    private boolean recheckPending;
    private long recheckDelayMs;
    /** On the monotonic clock: a wall clock that steps back must not put a re-check off. */
    private long nextRecheckNs = System.nanoTime();
    private volatile long wakesByRecheck;
    /** Test seam (the re-check's negative control): a limited pass leaves nothing pending. */
    boolean recheckOff;
    private java.util.function.BooleanSupplier isLeader;
    /** What a follower presents to the leader's archive when it reads the leader's log start; set with the query. */
    private io.aeron.security.CredentialsSupplier peerArchiveCredentials;
    private RetentionWatermark retention;
    private volatile String lastWatermarkReport;
    private FloorMode floorMode = FloorMode.APPLY;
    private long memberWaitMs;
    private long memberWaitBytes;
    private long probeTimeoutMs;
    private long pollIntervalMs = POLL_INTERVAL_MS;
    /** False from the first members query of a leader without an answer to the next answer (pruner thread). */
    private boolean membersAnswered = true;
    private long membersUnknownSinceNs;
    /** Since when this node could not work out its floor, or -1. */
    private long floorUnknownSinceMs = -1;
    private boolean floorUnknownGivenUp;
    /** Why the floor is unknown right now, for {@link #lastError()}; null while it is known. */
    private String floorProblem;
    /** The leader archive's refusal of this member's credential, until a floor is known again (pruner thread). */
    private String refusedBy;
    /** Test seam (the sticky refusal's negative control): a refusal is not remembered past its own pass. */
    boolean refusalStickyOff;
    private volatile long lastAppliedFloor = Long.MAX_VALUE;

    // The off-box watermark. Null until offBoxWatermark() wires it; then read from its file on every wake.
    private volatile OffBoxWatermark offBox;
    /** Where this member's commit position comes from; the default reads the consensus module's counter. */
    private java.util.function.LongSupplier commitPosition = this::commitPositionCounter;
    /** The lowest of the retention floor and the off-box floor the last pass applied (pruner thread). */
    private long lastAppliedBound = Long.MAX_VALUE;
    private OffBoxWatermark.State lastOffBoxState;
    /** The log's segment length as the last pass read it: a bound that rose by less frees nothing (pruner thread). */
    private long logSegmentBytes;
    /** Test seam (the off-box bound's negative control): the pass takes the lowest of the other floors only. */
    boolean offBoxOff;

    // A purge pass may also be requested by the shadow housekeeping, which runs as a hook on
    // this thread before every decision. Without them the pruner behaves exactly as before.
    private volatile BooleanSupplier purgeRequested = () -> false;
    private volatile Runnable wakeHook = () -> { };
    private volatile long wakesByShadow;

    private volatile boolean running;
    volatile Thread thread;
    private volatile long prunesRun;
    private long bytesReclaimed;
    private volatile String lastError;
    /** Every open problem by the check that found it (pruner thread); {@link #lastError} is their text. */
    private final java.util.Map<String, String> problems = new java.util.LinkedHashMap<>();
    private long seenSnapshots;
    private AeronArchive session;
    /** The log recording and where it starts, as this wake read them from the archive; -1 when not known. */
    private long logRecordingId = -1;
    private long logStart = -1;
    /** Reads of the log's start that failed in a row, and until when the next one waits (pruner thread). */
    private int unreadStarts;
    /** What keeps the log as long as it is, from the last pass or from what kept it from running (pruner thread). */
    private OffBoxWatermark.Held held = new OffBoxWatermark.Held("no pass", "no purge pass has run since this process"
        + " started: a new snapshot starts one");
    private volatile long wokeNs;
    private volatile boolean started;
    private long unreadUntilNs;
    /** Passes that failed in a row, and until when the next one waits (pruner thread). */
    private int failures;
    private long failedUntilNs;
    /** The media driver's loss has been handed to the client's error handler (once per pruner). */
    private final java.util.concurrent.atomic.AtomicBoolean driverLossReported =
        new java.util.concurrent.atomic.AtomicBoolean();

    /**
     * @param clusterDir     the node's cluster directory, the one holding recording.log
     * @param archiveContext a context already cloned by the caller; this class connects
     *                       it on its own thread and owns the session
     * @param clusterId      which cluster's counters to read
     * @param caughtUp       whether this node is caught up; false means purge nothing
     */
    public SnapshotLogPruner(final File clusterDir, final AeronArchive.Context archiveContext,
                             final int clusterId, final BooleanSupplier caughtUp) {
        this.clusterDir = clusterDir;
        this.archiveContext = archiveContext;
        this.clusterId = clusterId;
        this.caughtUp = caughtUp;
    }

    /**
     * Bound the purge by what every consumer has already passed, instead of by
     * this node's snapshot alone. Nothing supplies one yet.
     */
    public SnapshotLogPruner watermark(final java.util.function.LongSupplier watermark) {
        this.watermark = watermark;
        return this;
    }

    /**
     * Whether the purge is bounded by exactly {@code supplier} (identity, not equality): the runtime net that
     * a member in shadow mode prunes behind its {@code ShadowFloor} and nothing else.
     */
    public boolean watermarkIs(final java.util.function.LongSupplier supplier) {
        return supplier != null && watermark == supplier;
    }

    /**
     * Bound the purge by the off-box watermark as well: the pass purges to the lowest of this node's own floor, the
     * retention floor and the off-box floor. It is a separate input, not the {@link #watermark} supplier, and the
     * member wait of the retention floor never applies to it: under {@code RETENTION_OFFBOX=required} a missing,
     * invalid, foreign or too-high watermark holds the log until a correct one is set, an operator releases it or the
     * hold reaches its limit in bytes. The file is read on every wake; nothing about it is remembered.
     */
    public SnapshotLogPruner offBoxWatermark(final OffBoxWatermark offBox) {
        this.offBox = java.util.Objects.requireNonNull(offBox, "offBox");
        offBox.pruner(this::wakeAgeMs);
        if (recheckMaxMs == 0) {
            // a pass the watermark limited is re-checked on the same backoff: its bound is required, never 0
            this.recheckMaxMs = EngineLifecycle.rangedSetting(RECHECK_MAX_MS_ENV, RECHECK_MAX_MS_PROP,
                MIN_RECHECK_MAX_MS, MAX_RECHECK_MAX_MS);
        }
        return this;
    }

    /** The wired off-box watermark, or null: its gauges, for the engine's metrics. */
    public OffBoxWatermark offBoxWatermark() {
        return offBox;
    }

    /** This member's commit position, set directly (tests: no consensus module behind the pruner). */
    SnapshotLogPruner commitPosition(final java.util.function.LongSupplier commitPosition) {
        this.commitPosition = java.util.Objects.requireNonNull(commitPosition, "commitPosition");
        return this;
    }

    /**
     * A purge pass also runs, without a new CM snapshot, when {@code purgeRequested} answers true
     * after the wake hook ran (the shadow housekeeping: a VERIFIED shadow appeared or the floor rose). Read once per
     * wake, never consumed here: the watermark supplier consumes it when the purge pass reads the floor. The
     * caught-up gate still applies. The poll interval is unchanged.
     */
    public SnapshotLogPruner wake(final BooleanSupplier purgeRequested) {
        this.purgeRequested = java.util.Objects.requireNonNull(purgeRequested, "purgeRequested");
        return this;
    }

    /**
     * {@code hook} runs on this thread after every sleep, before the purge decision (the shadow
     * housekeeping: catalog scan, paced deep reads, retention). A hook that throws is reported and that wake's
     * shadow request is ignored; the CM-snapshot path is not affected. A {@link WakeHook} is asked for its problem.
     */
    public SnapshotLogPruner onWake(final Runnable hook) {
        this.wakeHook = java.util.Objects.requireNonNull(hook, "hook");
        return this;
    }

    /**
     * Wire the retention floor (see the class comment): the leader bounds its purge by the lowest member position,
     * a follower by the leader's log start. Both engines call this on every member.
     *
     * <p>The settings are read here, once, and range checked: {@link #FLOOR_MODE_ENV},
     * {@link #MEMBER_WAIT_MS_ENV}, {@link #MEMBER_WAIT_BYTES_ENV} and {@link LogExtent#PROBE_TIMEOUT_ENV}
     * (environment first, then the system property; none has a default, an unset one throws). A malformed or
     * out-of-range value throws
     * {@link IllegalArgumentException}; {@link EngineLifecycle#installMember} has already checked the same settings at the
     * top of the bootstrap ({@link #checkSettings}), so a bad value refuses the boot before any thread starts.</p>
     *
     * <p>The name is historic: the floor used to be reported only. {@code RETENTION_FLOOR=report} keeps that.</p>
     *
     * @param positions              how to ask this node's consensus module for the members (who leads, each
     *                               member's position and archive endpoint)
     * @param isLeader               whether this node is the leader right now
     * @param peerArchiveCredentials what a follower presents to the leader's archive when it reads the leader's log
     *                               start (the member's peer credential); required: a member archive admits no
     *                               remote session without one
     * @throws NullPointerException when {@code peerArchiveCredentials} is null, before any setting is read
     */
    public SnapshotLogPruner reportWatermark(final ClusterMemberPositions positions,
                                             final java.util.function.BooleanSupplier isLeader,
                                             final io.aeron.security.CredentialsSupplier peerArchiveCredentials) {
        java.util.Objects.requireNonNull(peerArchiveCredentials,
            "peerArchiveCredentials: the leader's archive admits no session without one");
        final FloorMode mode = floorModeSetting();
        final long waitMs = EngineLifecycle.rangedSetting(MEMBER_WAIT_MS_ENV, MEMBER_WAIT_MS_PROP,
                MIN_MEMBER_WAIT_MS, MAX_MEMBER_WAIT_MS);
        final long waitBytes = EngineLifecycle.rangedSetting(MEMBER_WAIT_BYTES_ENV, MEMBER_WAIT_BYTES_PROP,
                MIN_MEMBER_WAIT_BYTES, MAX_MEMBER_WAIT_BYTES);
        this.probeTimeoutMs = LogExtent.probeTimeoutMs();
        this.recheckMaxMs = EngineLifecycle.rangedSetting(RECHECK_MAX_MS_ENV, RECHECK_MAX_MS_PROP,
                MIN_RECHECK_MAX_MS, MAX_RECHECK_MAX_MS);
        this.positions = positions::query;
        this.isLeader = isLeader;
        this.peerArchiveCredentials = peerArchiveCredentials;
        return retentionFloor(mode, waitMs, waitBytes);
    }

    /**
     * Parse and range check the retention floor's settings without wiring anything: {@link EngineLifecycle#installMember}
     * calls this first in the bootstrap, so a malformed value refuses the start.
     *
     * @throws IllegalArgumentException naming the setting and its range
     */
    public static void checkSettings() {
        floorModeSetting();
        EngineLifecycle.rangedSetting(MEMBER_WAIT_MS_ENV, MEMBER_WAIT_MS_PROP,
                MIN_MEMBER_WAIT_MS, MAX_MEMBER_WAIT_MS);
        EngineLifecycle.rangedSetting(MEMBER_WAIT_BYTES_ENV, MEMBER_WAIT_BYTES_PROP,
                MIN_MEMBER_WAIT_BYTES, MAX_MEMBER_WAIT_BYTES);
        LogExtent.probeTimeoutMs();
        EngineLifecycle.rangedSetting(RECHECK_MAX_MS_ENV, RECHECK_MAX_MS_PROP,
                MIN_RECHECK_MAX_MS, MAX_RECHECK_MAX_MS);
        OffBoxWatermark.checkSettings();
    }

    /** The floor's mode and bound, set directly (tests; a host that parses the settings itself). */
    public SnapshotLogPruner retentionFloor(final FloorMode mode, final long memberWaitMs,
                                            final long memberWaitBytes) {
        if (memberWaitMs <= 0 || memberWaitBytes <= 0) {
            throw new IllegalArgumentException("retention floor bounds must be positive");
        }
        this.floorMode = java.util.Objects.requireNonNull(mode, "mode");
        this.memberWaitMs = memberWaitMs;
        this.memberWaitBytes = memberWaitBytes;
        this.retention = new RetentionWatermark(memberWaitBytes, memberWaitMs,
            RetentionWatermark.DEFAULT_STALE_APPEND_MS);
        return this;
    }

    /** The members query, the role and the peer credential, set directly (tests: no consensus module behind it). */
    SnapshotLogPruner membersQuery(final java.util.function.LongFunction<ClusterMemberPositions.Snapshot> query,
                                   final java.util.function.BooleanSupplier isLeader,
                                   final io.aeron.security.CredentialsSupplier peerArchiveCredentials) {
        this.positions = java.util.Objects.requireNonNull(query, "query");
        this.isLeader = java.util.Objects.requireNonNull(isLeader, "isLeader");
        this.peerArchiveCredentials = java.util.Objects.requireNonNull(peerArchiveCredentials,
            "peerArchiveCredentials");
        return this;
    }

    /** The bound of one read of a peer archive's log start, set directly (tests that do not call reportWatermark). */
    SnapshotLogPruner probeTimeoutMs(final long probeTimeoutMs) {
        if (probeTimeoutMs <= 0) {
            throw new IllegalArgumentException("probe timeout must be positive");
        }
        this.probeTimeoutMs = probeTimeoutMs;
        return this;
    }

    /** The bound of the re-check backoff, set directly (tests). */
    SnapshotLogPruner recheckMaxMs(final long recheckMaxMs) {
        if (recheckMaxMs <= 0) {
            throw new IllegalArgumentException("recheck bound must be positive");
        }
        this.recheckMaxMs = recheckMaxMs;
        return this;
    }

    /** The bound of the re-check backoff (tests): 0 until a floor, the off-box watermark or a test sets it. */
    long recheckMaxMs() {
        return recheckMaxMs;
    }

    /** How often the pruner wakes (tests shorten it); the default is {@link #pollIntervalSeconds()}. */
    SnapshotLogPruner pollIntervalMs(final long pollIntervalMs) {
        if (pollIntervalMs <= 0) {
            throw new IllegalArgumentException("poll interval must be positive");
        }
        this.pollIntervalMs = pollIntervalMs;
        return this;
    }

    static FloorMode floorModeSetting() {
        return parseFloorMode(System.getenv(FLOOR_MODE_ENV), System.getProperty(FLOOR_MODE_PROP));
    }

    static FloorMode parseFloorMode(final String envValue, final String propValue) {
        final String raw = envValue != null && !envValue.isEmpty() ? envValue
            : propValue != null && !propValue.isEmpty() ? propValue : null;
        if (raw == null) {
            throw new IllegalArgumentException(FLOOR_MODE_ENV + " (or -D" + FLOOR_MODE_PROP + ") is required: apply"
                + " or report");
        }
        switch (raw.trim()) {
            case "apply":
                return FloorMode.APPLY;
            case "report":
                return FloorMode.REPORT;
            default:
                throw new IllegalArgumentException(FLOOR_MODE_ENV + " must be apply or report, got '" + raw + "'");
        }
    }

    /** A wake hook with a state of its own to show. */
    public interface WakeHook extends Runnable {
        /** A problem that stands although the last {@link #run} returned, for {@link #healthProblem()}; or null. */
        String problem();
    }

    /** Start watching. Idempotent. */
    public void start() {
        if (running) {
            return;
        }
        running = true;
        wokeNs = System.nanoTime();
        started = true;
        if (offBox != null) {
            offBox.noteMode(System.err::println);
        }
        thread = new Thread(this::run, "snapshot-log-pruner");
        thread.setDaemon(true);
        thread.start();
    }

    /** Stop watching and close the archive session. */
    public void stop() {
        running = false;
        final Thread t = thread;
        if (t != null) {
            t.interrupt();
        }
        thread = null;
    }

    /**
     * The thread. A pruner that ends lets the log grow without a bound, so only four things end it: {@link #stop};
     * the loss of the media driver; the close of the engine's Aeron client (nothing on this thread can work after
     * either, and the engine halts on both); and a Java {@link Error} outside the wake hook, after which nothing here
     * can be trusted: a purge may be recorded and not done. The member ends with the thread then ({@link #stopped}):
     * its restart works everything out again, and a member that runs on without it fills its disk. Every other failure, a refusal or a timeout of the archive among them, ends the pass only: each pass works out every
     * floor again from what is on disk, so trying again can purge nothing the failed pass was not allowed to.
     */
    private void run() {
        try {
            // Seed at the CURRENT count: only snapshots taken from here on trigger a
            // purge. Purging on the way up would run against a node that is still
            // recovering, which is the one moment it must not.
            seenSnapshots = snapshotCount();
            System.out.println("[PRUNE] watching for snapshots (count=" + seenSnapshots
                + ", clusterDir=" + clusterDir + ")");

            while (running) {
                Thread.sleep(pollIntervalMs);
                wokeNs = System.nanoTime();
                try {
                    wakeUp();
                } catch (final RuntimeException e) {
                    if (!running) {
                        return; // stop() interrupted an archive or consensus module call in flight: not a failure
                    }
                    reportDriverLoss(e);
                    if (driverLossReported.get() || engineClientClosed()) {
                        throw e;
                    }
                    passFailed(e);
                }
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            if (running) {
                stopped(e);
            }
        } catch (final Throwable e) {
            if (running) {
                stopped(e);
            }
        } finally {
            closeSession();
            CloseHelper.quietClose(countersFile.get());
            countersFile.remove();
        }
    }

    /** A pruner that dies must not do it silently: the log grows without a bound and all else still looks healthy. */
    private void stopped(final Throwable e) {
        problem("stopped", "the log pruner stopped: " + e);
        System.err.println("[PRUNE] CRITICAL: the log pruner stopped - this node will not "
            + "reclaim archive disk until it is restarted: " + e);
        e.printStackTrace();
        if (driverLossReported.get() || engineClientClosed()) {
            return; // the engine stops, or halts on that
        }
        final ErrorHandler handler = engineErrorHandler();
        if (handler == null) {
            return;
        }
        try {
            handler.onError(e instanceof Error ? e : new Error("the log pruner ended", e));
        } catch (final Throwable noHeap) {
            Runtime.getRuntime().halt(AgentExit.EXIT_ERROR); // it could not even be reported
        }
    }

    private boolean engineClientClosed() {
        final io.aeron.Aeron client = archiveContext.aeron();
        return client != null && client.isClosed();
    }

    /** A pass that failed: said, and tried again on a backoff with a new archive session. */
    private void passFailed(final RuntimeException e) {
        if (++failures == 1) {
            e.printStackTrace();
        }
        closeSession();
        recheckPending = !recheckOff;
        lastAppliedBound = Long.MIN_VALUE; // the same bound is worth another pass
        backOff();
        failedUntilNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(recheckDelayMs);
        problem("pass", "the purge pass failed: " + e);
        held = new OffBoxWatermark.Held("pass", "a purge pass that fails: " + e);
        System.err.println("[PRUNE] CRITICAL: the purge pass failed (" + failures + " in a row), nothing is purged"
            + " until one succeeds; it is tried again in " + recheckDelayMs + " ms: " + e);
    }

    /** The next try after a refusal or a failure: twice the last wait, up to the re-check's bound. */
    private void backOff() {
        recheckDelayMs = Math.max(pollIntervalMs, Math.min(recheckMaxMs, Math.max(pollIntervalMs, recheckDelayMs * 2)));
        nextRecheckNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(recheckDelayMs);
    }

    /** This thread's session on the member's own archive. The context is copied: one can be connected only once. */
    private AeronArchive session() {
        if (session == null) {
            session = AeronArchive.connect(archiveContext.clone());
        }
        return session;
    }

    private void closeSession() {
        CloseHelper.quietClose(session);
        session = null;
    }

    /**
     * Set or clear (null) one open problem. {@link #lastError()} is all of them, so that a new one never hides an
     * older one that is still there; each is cleared only by the check that found it.
     */
    private void problem(final String key, final String text) {
        if (text == null) {
            problems.remove(key);
        } else {
            problems.put(key, text);
        }
        lastError = problems.isEmpty() ? null : String.join("; ", problems.values());
    }

    /** One wake: the notes, then a purge pass when there is a reason for one. */
    private void wakeUp() {
        if (session != null && !ArchiveSessions.read(session)) {
            closeSession(); // a purge opens a new one
            ArchiveSessions.reopened();
        }
        noteMemberPositions();
        noteLogStart();
        noteOffBox();

        boolean shadowRequested;
        try {
            wakeHook.run();
            shadowRequested = purgeRequested.getAsBoolean();
            problem("hook", wakeHook instanceof WakeHook hook ? hook.problem() : null);
        } catch (final RuntimeException | Error hookFailed) {
            // an Error too: what the hook holds is read from the archive again at the next wake, and without this
            // thread the log grows until the disk is full
            reportDriverLoss(hookFailed);
            shadowRequested = false;
            problem("hook", "wake hook: " + hookFailed);
            System.err.println("[PRUNE] CRITICAL: the wake hook failed, no shadow-requested purge this "
                + "wake: " + hookFailed);
        }

        final long count = snapshotCount();
        final boolean newSnapshot = count > seenSnapshots;
        // a pass the retention floor limited is looked at again without a snapshot: the floor (the leader's
        // log start for a follower, the slowest member for a leader) moves on its own schedule
        final boolean recheck = !newSnapshot && !shadowRequested && recheckPending
            && System.nanoTime() - nextRecheckNs >= 0;
        if (!newSnapshot && !shadowRequested && !recheck) {
            return;
        }
        if (failures > 0 && System.nanoTime() - failedUntilNs < 0) {
            return; // the reason for the pass is still there when the wait is over: nothing consumed it
        }
        if (recheck && !caughtUp.getAsBoolean()) {
            nextRecheckNs = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(Math.max(pollIntervalMs, recheckDelayMs));
            held = NOT_CAUGHT_UP;
            return;
        }
        if (!caughtUp.getAsBoolean()) {
            // Not an error and not a skip to remember: the next snapshot
            // will bring us back here, and by then this node is either
            // caught up or genuinely broken and saying so on /ready.
            System.out.println("[PRUNE] " + (newSnapshot ? "snapshot " + count : "shadow purge request")
                + " seen but this node is not caught up - not purging");
            held = NOT_CAUGHT_UP;
            return;
        }

        final AeronArchive archive = session();

        // the off-box watermark is read from its file for this pass, and for a re-check before it
        final long passMs = System.currentTimeMillis();
        final OffBoxWatermark offBoxNow = offBox;
        final OffBoxWatermark.Evaluation offBoxEvaluation =
            offBoxNow == null ? null : offBoxNow.evaluate(commitPosition.getAsLong(), passMs);
        if (offBoxEvaluation != null) {
            // a gap the off-box position has passed is closed before this pass can add to it
            offBoxNow.watch(offBoxEvaluation, logStart, passMs, System.out::println, System.err::println);
        }
        final long offBoxFloor = offBoxEvaluation == null || offBoxOff
            ? Long.MAX_VALUE : offBoxEvaluation.appliedFloor();

        long recheckedFloor = Long.MIN_VALUE;
        if (recheck) {
            recheckedFloor = retentionFloor(archive);
            final long bound = Math.min(recheckedFloor, offBoxFloor);
            final boolean limitCrept = offBoxEvaluation != null && offBoxEvaluation.limited()
                && bound == offBoxFloor && bound - Math.max(0, lastAppliedBound) < logSegmentBytes;
            if (bound <= lastAppliedBound || limitCrept) {
                // still where the last pass left it, or the hold's limit moved with the log by less than a
                // segment: nothing to purge, look again later
                passWorked();
                backOff();
                return;
            }
            System.out.println(offBoxEvaluation == null
                ? "[RETENTION] the retention floor rose from " + describe(lastAppliedFloor) + " to "
                    + describe(recheckedFloor) + " since the last purge pass: purging again"
                : "[RETENTION] the purge bound rose from " + describe(lastAppliedBound) + " to "
                    + describe(bound) + " since the last purge pass (retention floor "
                    + describe(recheckedFloor) + ", off-box floor " + describe(offBoxFloor)
                    + "): purging again");
        }

        // the node's own floor is read exactly once per pass: the shadow floor consumes its request there
        final long ownFloor = watermark.getAsLong();
        final long retentionFloor = recheck ? recheckedFloor : retentionFloor(archive);
        lastAppliedFloor = retentionFloor;
        // the lowest of the three: the limit of the off-box hold raises the off-box floor alone, so past it
        // the retention floor, this node's own floor and its newest snapshot still bound the purge
        final long bound = Math.min(retentionFloor, offBoxFloor);
        lastAppliedBound = bound;

        ArchiveHousekeeping.Result result = null;
        String refused = null;
        final long[] asked = {-1, -1}; // the log recording and its start before the purge, once one is asked for
        try {
            result = ArchiveHousekeeping.purgeBelow(clusterDir, archive, Math.min(ownFloor, bound),
                (logRecordingId, previousStart, newStart) -> {
                    asked[0] = logRecordingId;
                    asked[1] = previousStart;
                    if (offBoxEvaluation != null) {
                        offBoxNow.beforePurge(offBoxEvaluation, previousStart, newStart, passMs,
                            System.err::println);
                    }
                    if (!running || Thread.currentThread().isInterrupted()) {
                        // an interrupt fails the write of the record: what is purged now nobody would have recorded.
                        // The purge is not asked for, so the record goes back, with the interrupt held off for it.
                        final boolean interrupted = Thread.interrupted();
                        if (offBoxEvaluation != null) {
                            offBoxNow.purgeRefused(passMs, System.err::println);
                        }
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        throw new IllegalStateException("the pruner is stopping: the purge is not asked for");
                    }
                });
        } catch (final RuntimeException e) {
            // whether the log moved is read from the archive, never guessed from the kind of failure
            final boolean unchanged = asked[1] >= 0 && startPosition(archive, asked[0]) == asked[1];
            if (offBoxEvaluation != null && unchanged) {
                offBoxNow.purgeRefused(passMs, System.err::println);
            }
            if (!unchanged || !(e instanceof io.aeron.archive.client.ArchiveException refusal)
                || refusal.correlationId() == io.aeron.Aeron.NULL_VALUE) {
                throw e; // not an answer of the archive to this purge
            }
            // Past the hold's limit the purge can meet a reader of that very log (the copy catching up), and any purge
            // can meet the archive still deleting the files of the last one. Both pass by themselves.
            final String said = String.valueOf(e.getMessage());
            final boolean replay = said.contains("replay in progress");
            final boolean delete = said.contains("another delete operation in progress");
            held = new OffBoxWatermark.Held(replay ? "replay" : delete ? "delete" : "refusal", (replay
                ? "a standing replay of it, which has to be closed: " : delete
                ? "the archive, which still deletes the files of an earlier purge: "
                : "the archive, which refuses the purge: ") + said);
            refused = "the archive refused the purge, " + (replay ? "a replay still reads that log"
                : delete ? "it still deletes the files of an earlier purge" : "for a reason that may not pass by itself")
                + ": " + said;
            System.err.println("[PRUNE] " + (replay || delete ? "WARNING: " : "CRITICAL: ") + refused
                + ". Nothing changed, it is tried again.");
        }
        if (offBoxEvaluation != null) {
            if (refused == null) {
                offBoxNow.purged(offBoxEvaluation, passMs, System.err::println);
            }
            if (refused == null) {
                held = lowestBound(ownFloor, retentionFloor, offBoxFloor);
            }
            offBoxNow.reportPass(offBoxEvaluation, otherFloor(ownFloor, retentionFloor), passMs,
                System.out::println, System.err::println);
        }
        seenSnapshots = Math.max(seenSnapshots, count);
        if (recheck) {
            wakesByRecheck++;
        } else if (!newSnapshot) {
            wakesByShadow++;
        }
        recheckPending = !recheckOff && (refused != null || limitedByRetention(bound, ownFloor));
        if (refused == null) {
            recheckDelayMs = pollIntervalMs;
            nextRecheckNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(recheckDelayMs);
        } else {
            backOff();
            lastAppliedBound = Long.MIN_VALUE; // the same bound is worth another pass
        }
        prunesRun++;
        if (result != null) {
            bytesReclaimed += Math.max(0, result.logBytesReclaimed);
            logRecordingId = result.logRecordingId;
            logStart = result.newStartPosition;
            logSegmentBytes = result.segmentFileLength;
            problem("snapshots", result.errors > 0
                ? result.errors + " snapshot recording(s) missing from the archive" : null);
        }
        passWorked();
        problem("purge", refused);
        problem("offbox", offBoxEvaluation == null ? null : offBoxProblem(offBoxNow, offBoxEvaluation));
        System.out.println("[PRUNE] after " + (newSnapshot ? "snapshot " + count
            : recheck ? "the retention floor rose" : "shadow wake")
            + ": " + (result == null ? "refused" : result));
    }

    /**
     * Where this member's log starts now, read from its archive on every wake: what is on disk decides, not what this
     * thread remembers to have purged. Not known (-1) for a member with no log yet and while the archive does not
     * answer; that is said and tried again on a backoff of its own.
     */
    private void noteLogStart() {
        if (offBox == null || (unreadStarts > 0 && System.nanoTime() - unreadUntilNs < 0)) {
            return;
        }
        logStart = -1;
        try {
            readLogStart();
            unreadStarts = 0;
            problem("archive", null);
        } catch (final RuntimeException e) {
            if (!running) {
                throw e;
            }
            reportDriverLoss(e);
            if (driverLossReported.get() || engineClientClosed()) {
                throw e;
            }
            closeSession();
            logRecordingId = -1;
            final long waitMs = Math.max(pollIntervalMs, Math.min(recheckMaxMs, pollIntervalMs << Math.min(20,
                unreadStarts++)));
            unreadUntilNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
            problem("archive", "where this member's log starts could not be read: " + e);
            System.err.println("[PRUNE] CRITICAL: where this member's log starts could not be read, it is tried again"
                + " in " + waitMs + " ms: " + e);
        }
    }

    private void readLogStart() {
        if (logRecordingId < 0) {
            if (!new File(clusterDir, io.aeron.cluster.RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
                return;
            }
            try (io.aeron.cluster.RecordingLog recordingLog =
                     new io.aeron.cluster.RecordingLog(clusterDir, false)) {
                logRecordingId = recordingLog.findLastTermRecordingId();
            }
            if (logRecordingId < 0) {
                return;
            }
        }
        final int found = session().listRecording(logRecordingId,
            (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp, startPosition, stopPosition,
             initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId, streamId, strippedChannel,
             originalChannel, sourceIdentity) -> {
                logStart = startPosition;
                logSegmentBytes = segmentFileLength;
            });
        if (found == 0) {
            logRecordingId = -1; // looked up again on the next wake
        }
    }

    /** The bound that ended the pass, by name: what keeps the log that is left. */
    private OffBoxWatermark.Held lowestBound(final long ownFloor, final long retentionFloor,
                                             final long offBoxFloor) {
        long snapshot;
        try {
            snapshot = latestSnapshotPosition();
        } catch (final RuntimeException unreadable) {
            snapshot = -1;
        }
        if (snapshot < 0) {
            return new OffBoxWatermark.Held("snapshot", "this member itself, which has no snapshot that can be read");
        }
        final long lowest = Math.min(Math.min(snapshot, ownFloor), Math.min(retentionFloor, offBoxFloor));
        if (lowest == retentionFloor) {
            return new OffBoxWatermark.Held("retention floor", "the retention floor at " + lowest + " ("
                + lastWatermarkReport + ")");
        }
        if (lowest == ownFloor) {
            return new OffBoxWatermark.Held("own floor", "this member's own floor at " + lowest
                + " (a snapshot it can restore from)");
        }
        return lowest == snapshot
            ? new OffBoxWatermark.Held("snapshot", "this member's newest snapshot at " + lowest
                + ": the log above it is needed until the next one")
            : new OffBoxWatermark.Held("off-box", "the off-box hold, which the last purge pass applied at " + lowest
                + ": the next pass purges further");
    }

    private void passWorked() {
        failures = 0;
        problem("pass", null);
    }

    /** Where {@code recordingId} starts now, or -1 when the archive does not say. */
    private static long startPosition(final AeronArchive archive, final long recordingId) {
        try {
            return archive.getStartPosition(recordingId);
        } catch (final RuntimeException unknown) {
            return -1;
        }
    }

    /**
     * Between purge passes: read the off-box watermark, so its gauges and {@link #lastError()} follow the file within
     * one poll interval and a change of state is logged when it happens, not at the next snapshot.
     */
    private void noteOffBox() {
        final OffBoxWatermark w = offBox;
        if (w == null) {
            return;
        }
        try {
            final long nowMs = System.currentTimeMillis();
            final OffBoxWatermark.Evaluation e = w.evaluate(commitPosition.getAsLong(), nowMs);
            w.watch(e, logStart, nowMs, System.out::println, System.err::println);
            if (e.state != lastOffBoxState) {
                final String line = "[RETENTION] off-box: state " + (lastOffBoxState == null ? "(start)"
                    : lastOffBoxState.name()) + " -> " + e.state + " (" + e + ")";
                if (e.state == OffBoxWatermark.State.VALID || e.state == OffBoxWatermark.State.OFF) {
                    System.out.println(line);
                } else {
                    System.err.println(line);
                }
                lastOffBoxState = e.state;
            }
            problem("offbox", offBoxProblem(w, e));
            problem("limit", w.logOnDisk(e, logStart, logSegmentBytes, held, nowMs, System.err::println));
        } catch (final RuntimeException e) {
            reportDriverLoss(e);
            // the purge pass evaluates again; a read that failed here decides nothing
            problem("offbox", "off-box watermark: " + e);
        }
    }

    /** A watermark that is not VALID under {@code required}, and a gap that is open; null when there is neither. */
    private static String offBoxProblem(final OffBoxWatermark w, final OffBoxWatermark.Evaluation e) {
        final String gap = w.gapProblem();
        if (!e.holdsAsError()) {
            return gap;
        }
        return "off-box watermark " + e.state + ": " + e.detail + " (" + OffBoxWatermark.MODE_ENV + "=required "
            + (e.limited() ? "held the log up to its limit" : "holds the log") + ")" + (gap == null ? "" : "; " + gap);
    }

    /** What the pass would purge to without the off-box floor, for the held-bytes gauge. */
    private long otherFloor(final long ownFloor, final long retentionFloor) {
        long other = Math.min(ownFloor, retentionFloor);
        try {
            final long snapshot = latestSnapshotPosition();
            other = snapshot < 0 ? Long.MAX_VALUE : Math.min(other, snapshot);
        } catch (final RuntimeException unreadable) {
            // keep the floors alone
        }
        return other;
    }

    private CountersFile counters() {
        CountersFile file = countersFile.get();
        if (file == null) {
            file = CountersFile.open(driverDirectoryName());
            countersFile.set(file);
        }
        return file;
    }

    /** The consensus module's commit position, or -1 when its counter is not published. */
    private long commitPositionCounter() {
        return counters().clusterCounter(io.aeron.AeronCounters.CLUSTER_COMMIT_POSITION_TYPE_ID, clusterId);
    }

    /**
     * Whether the pass that just ran stopped at the retention floor or the off-box floor: below this node's own floor
     * and below its newest snapshot, so more log goes as soon as that bound rises. A snapshot position that cannot
     * be read answers no.
     */
    private boolean limitedByRetention(final long retentionFloor, final long ownFloor) {
        if (retentionFloor == Long.MAX_VALUE || retentionFloor >= ownFloor) {
            return false;
        }
        try {
            return retentionFloor < latestSnapshotPosition();
        } catch (final RuntimeException unreadable) {
            return false;
        }
    }

    /**
     * Between purge passes, on the leader: note every member's position while it is still reporting, so a member
     * that dies is held at a position seen moments before, not at one from the last snapshot.
     */
    private void noteMemberPositions() {
        if (retention == null || positions == null) {
            return;
        }
        try {
            String unknown = null;
            if (isLeader.getAsBoolean()) {
                final ClusterMemberPositions.Snapshot answer = positions.apply(QUERY_TIMEOUT_MS);
                retention.observe(answer, leadershipTermId(), System.currentTimeMillis());
                if (answer == null) {
                    final long nowNs = System.nanoTime();
                    if (membersAnswered) {
                        membersAnswered = false;
                        membersUnknownSinceNs = nowNs;
                    }
                    unknown = "member positions unknown for " + TimeUnit.NANOSECONDS.toMillis(nowNs
                        - membersUnknownSinceNs) + " ms: this node's consensus module did not answer the members"
                        + " query";
                }
            }
            membersAnswered |= unknown == null;
            problem("members", unknown);
        } catch (final RuntimeException e) {
            reportDriverLoss(e);
            // noting is an optimisation: the purge pass asks again and holds when it gets no answer
            problem("members", "member positions: " + e);
        }
    }

    /**
     * The retention floor for this purge pass: the position this node must not purge past for the sake of another
     * member, or {@code Long.MAX_VALUE} for no constraint (not wired, report mode, or a floor given up on after the
     * bound). 0 holds the whole log.
     */
    private long retentionFloor(final AeronArchive archive) {
        if (retention == null || positions == null) {
            return Long.MAX_VALUE;
        }
        final long nowMs = System.currentTimeMillis();
        long snapshotPosition = -1;
        long ownStart = -1;
        long floor;
        try {
            snapshotPosition = latestSnapshotPosition();
            if (snapshotPosition < 0) {
                problem("floor", null);
                return Long.MAX_VALUE; // no snapshot: nothing is purged anyway
            }
            ownStart = LogExtent.local(archive, clusterDir).startPosition;
            final ClusterMemberPositions.Snapshot answer = positions.apply(QUERY_TIMEOUT_MS);
            if (answer == null) {
                floor = floorUnknown("this node's consensus module did not answer the members query",
                    snapshotPosition, ownStart, nowMs);
            } else if (isLeader.getAsBoolean()) {
                floor = leaderFloor(answer, snapshotPosition, ownStart, nowMs);
            } else {
                floor = followerFloor(archive, answer, snapshotPosition, ownStart, nowMs);
            }
        } catch (final Exception e) {
            if (!running) {
                throw e; // stop() interrupted a read in flight; run() treats it as the stop it is
            }
            reportDriverLoss(e);
            // An error is not permission to purge: hold, within the bound.
            floor = floorUnknown("the floor could not be computed: " + e, snapshotPosition, Math.max(0, ownStart),
                nowMs);
        }
        problem("floor", floorMode == FloorMode.APPLY ? floorProblem : null);
        if (floorMode == FloorMode.REPORT) {
            System.out.println("[RETENTION] " + FLOOR_MODE_ENV + "=report: the floor " + describe(floor)
                + " is not applied, purging to this node's own snapshot at " + snapshotPosition);
            return Long.MAX_VALUE;
        }
        return floor;
    }

    private static String describe(final long floor) {
        return floor == Long.MAX_VALUE ? "(none)" : String.valueOf(floor);
    }

    /** Leader: the lowest position of any member, each one subject to the bound. */
    private long leaderFloor(final ClusterMemberPositions.Snapshot answer, final long snapshotPosition,
                             final long ownStart, final long nowMs) {
        floorKnown();
        final RetentionWatermark.Result result = retention.compute(
            snapshotPosition, answer, -1, -1, nowMs, ownStart, leadershipTermId());

        lastWatermarkReport = result.toString();
        System.out.println("[RETENTION] leader: purge floor " + result.position
            + " (limiter=" + result.limiter + ", inputs=" + result.detail
            + ", members=" + answer.members.size() + " leader=" + answer.leaderMemberId
            + ", log start " + ownStart + ", snapshot at " + snapshotPosition + ")");

        for (final int member : result.stranded) {
            // Loud by design: this is a decision to stop waiting for a member,
            // and the only remedy is a reseed. An accidental disk-full is what
            // happens when nobody says this out loud.
            System.err.println("[RETENTION] CRITICAL: member " + member + " STRANDED: it has held the retention"
                + " floor past the bound (" + MEMBER_WAIT_MS_ENV + " " + memberWaitMs + " ms, "
                + MEMBER_WAIT_BYTES_ENV + " " + memberWaitBytes + " bytes) and been written off; the purge"
                + " proceeds without it. If it returns below this log's start it cannot catch up from the log and"
                + " must be reseeded, " + EngineLifecycle.JOURNAL_ASIDE + ".");
        }
        return result.position;
    }

    /** Follower: never past the leader's log start, read from the leader's archive. */
    private long followerFloor(final AeronArchive archive, final ClusterMemberPositions.Snapshot answer,
                               final long snapshotPosition, final long ownStart, final long nowMs) {
        final ClusterMemberPositions.Member leader = answer.member(answer.leaderMemberId);
        final ClusterMemberPositions.Member self = answer.member(answer.memberId);
        if (leader == null || self == null || leader == self
            || leader.archiveEndpoint == null || self.archiveEndpoint == null) {
            return floorUnknown("this follower's consensus module names no leader with an archive endpoint (leader="
                + answer.leaderMemberId + ")", snapshotPosition, ownStart, nowMs);
        }
        final LogExtent extent;
        try {
            final int logStreamId = LogExtent.local(archive, clusterDir).streamId;
            try (AeronArchive remote = AeronArchive.connect(LogExtent.remoteContext(null,
                driverDirectoryName(), leader.archiveEndpoint,
                LogExtent.hostOf(self.archiveEndpoint), probeTimeoutMs, peerArchiveCredentials,
                t -> System.err.println("[RETENTION] reading the leader's archive: " + t)))) {
                extent = LogExtent.byStream(remote, logStreamId);
            }
        } catch (final RuntimeException e) {
            if (!running) {
                throw e; // stop() interrupted the read: a stop, not an unknown floor
            }
            reportDriverLoss(e);
            if (LogExtent.isCredentialRefused(e)) {
                return floorRefused("the archive of the leader (member " + leader.memberId + ") at "
                    + leader.archiveEndpoint + " refused this member's read of its log start: "
                    + LogExtent.describeFailure(e), snapshotPosition, ownStart);
            }
            return floorUnknown("the log start of the leader (member " + leader.memberId + ") could not be read from"
                + " its archive at " + leader.archiveEndpoint + ": " + e, snapshotPosition, ownStart, nowMs);
        }
        if (extent == null) {
            return floorUnknown("the archive of the leader (member " + leader.memberId + ") at "
                + leader.archiveEndpoint + " holds no log recording", snapshotPosition, ownStart, nowMs);
        }
        floorKnown();
        lastWatermarkReport = "follower floor=" + extent.startPosition + " leader=" + leader.memberId;
        System.out.println("[RETENTION] follower: purge floor " + extent.startPosition + " (the log start of the"
            + " leader, member " + leader.memberId + "; own log start " + ownStart + ", snapshot at "
            + snapshotPosition + ")");
        return extent.startPosition;
    }

    /** Where Aeron reports the errors of the engine's client: the engine ends its process on an {@link Error}. */
    private ErrorHandler engineErrorHandler() {
        final io.aeron.Aeron client = archiveContext.aeron();
        return client != null ? client.context().errorHandler() : archiveContext.errorHandler();
    }

    /**
     * A client call on this thread can be the first to see the media driver gone. Aeron then throws the timeout to
     * the caller, not to the client's error handler, and marks the client terminating; that client's conductor never
     * reports the loss and later stops with an unexpected agent termination, which the engine treats as an ordinary
     * fatal fault and closes its components under a lost driver. The members query and the archive session run on
     * the service container's client, and this thread holds that client's lock for the whole wait of a call the
     * dead driver never answers, so it is regularly the first. Hand the loss to that client's error handler, where
     * Aeron would have reported it (the engine's {@link EngineLifecycle#onError} halts at once with an external
     * driver). A loss seen on one of this class's own clients is the same driver's: it is handed over too. Once.
     */
    private void reportDriverLoss(final Throwable failure) {
        Throwable loss = failure;
        for (int depth = 0; loss != null && depth < 8 && !EngineLifecycle.isDriverLoss(loss); depth++) {
            loss = loss.getCause();
        }
        if (loss == null || !EngineLifecycle.isDriverLoss(loss) || !driverLossReported.compareAndSet(false, true)) {
            return;
        }
        final ErrorHandler handler = engineErrorHandler();
        System.err.println("[PRUNE] CRITICAL: the media driver is gone (seen first by a pruner call), reporting it to"
            + " the client's error handler: " + loss);
        if (handler == null) {
            return;
        }
        try {
            handler.onError(loss);
        } catch (final RuntimeException handlerFailed) {
            System.err.println("[PRUNE] CRITICAL: the client's error handler failed on the driver loss: "
                + handlerFailed);
        }
    }

    /** The media driver's directory for a client or a mapping of this class's own. */
    private String driverDirectoryName() {
        return CountersFile.driverDirectoryName(archiveContext);
    }

    private void floorKnown() {
        floorUnknownSinceMs = -1;
        floorUnknownGivenUp = false;
        floorProblem = null;
        refusedBy = null;
    }

    /**
     * The leader's archive refused this member's credential: a configuration error, not a leader that is away.
     * Hold the whole log (0) with NO time or byte bound (the member wait is for a peer that may come back by itself;
     * a wrong credential never does), and say so on every pass. The refusal is STICKY: a later pass whose floor is
     * unknown (no leader during an election, a leader that does not answer) still holds and names it, because the log
     * grew during the hold and the byte half of the member wait would otherwise fire at once. Only a floor that is
     * known again ({@link #floorKnown}: a successful read of the leader's log start, or this node leading) clears
     * it.
     */
    private long floorRefused(final String why, final long snapshotPosition, final long ownStart) {
        if (!refusalStickyOff) {
            refusedBy = why; // sticky: only a floor that is known again (floorKnown) clears it
        }
        floorUnknownSinceMs = -1;
        floorUnknownGivenUp = false;
        floorProblem = "retention floor refused: " + why;
        lastWatermarkReport = "floor refused, holding: " + why;
        System.err.println("[RETENTION] CRITICAL: holding the whole log (start " + ownStart + ", "
            + (snapshotPosition - ownStart) + " bytes below the snapshot) with no bound until the credential is"
            + " fixed: " + why);
        return 0;
    }

    /**
     * The floor cannot be worked out. Hold the whole log (0), but not for ever: after the member wait, or once this
     * node holds the byte bound of log below its own snapshot, say so and purge to the snapshot again.
     */
    private long floorUnknown(final String why, final long snapshotPosition, final long ownStart, final long nowMs) {
        final String refused = refusedBy;
        if (refused != null) {
            floorProblem = "retention floor refused: " + refused + "; now: " + why;
            lastWatermarkReport = "floor refused, holding: " + refused + "; now: " + why;
            System.err.println("[RETENTION] CRITICAL: holding the whole log (start " + ownStart + ", "
                + (snapshotPosition - ownStart) + " bytes below the snapshot) with no bound: the leader's archive"
                + " refused this member's credential earlier (" + refused + ") and no read has succeeded since;"
                + " now: " + why);
            return 0;
        }
        if (floorUnknownSinceMs < 0) {
            floorUnknownSinceMs = nowMs;
        }
        final long unknownMs = nowMs - floorUnknownSinceMs;
        final long heldBytes = snapshotPosition - ownStart;
        // on health too: until the floor is known again this node either holds its whole log or purges unbounded
        floorProblem = "retention floor unknown for " + unknownMs + " ms: " + why;
        if (unknownMs >= memberWaitMs || heldBytes >= memberWaitBytes) {
            if (!floorUnknownGivenUp) {
                floorUnknownGivenUp = true;
                System.err.println("[RETENTION] CRITICAL: the retention floor has been unknown for " + unknownMs
                    + " ms with " + heldBytes + " bytes of log held below the snapshot (" + why + "); the bound ("
                    + MEMBER_WAIT_MS_ENV + " " + memberWaitMs + " ms, " + MEMBER_WAIT_BYTES_ENV + " "
                    + memberWaitBytes + " bytes) has passed and this node purges to its own snapshot again. A"
                    + " member below the new log start cannot catch up from this node.");
            }
            lastWatermarkReport = "floor unknown, bound passed: " + why;
            return Long.MAX_VALUE;
        }
        lastWatermarkReport = "floor unknown, holding: " + why;
        System.out.println("[RETENTION] holding the log at its start " + ownStart + ": " + why + " (unknown for "
            + unknownMs + " ms of " + memberWaitMs + " ms, " + heldBytes + " of " + memberWaitBytes + " bytes)");
        return 0;
    }

    /** The consensus module's leadership term id, or -1 when its counter is not published. */
    private long leadershipTermId() {
        return counters().clusterCounter(io.aeron.AeronCounters.CLUSTER_LEADERSHIP_TERM_ID_TYPE_ID, clusterId);
    }

    /** This node's newest valid snapshot position, or -1. */
    private long latestSnapshotPosition() {
        long latest = -1;
        try (io.aeron.cluster.RecordingLog recordingLog =
                 new io.aeron.cluster.RecordingLog(clusterDir, false)) {
            for (final io.aeron.cluster.RecordingLog.Entry entry : recordingLog.entries()) {
                if (entry.type == io.aeron.cluster.RecordingLog.ENTRY_TYPE_SNAPSHOT
                    && entry.isValid && entry.logPosition > latest) {
                    latest = entry.logPosition;
                }
            }
        }
        return latest;
    }

    /** The retention floor the last purge pass applied ({@code Long.MAX_VALUE}: none), for status and tests. */
    public long lastAppliedFloor() {
        return lastAppliedFloor;
    }

    /** The last retention report, for status and tests. */
    public String lastWatermarkReport() {
        return lastWatermarkReport;
    }

    /**
     * The consensus module's snapshot counter, or -1 when it is not published
     * (the module is not up yet). -1 never looks like progress.
     */
    private long snapshotCount() {
        return counters().clusterCounter(ConsensusModule.Configuration.SNAPSHOT_COUNTER_TYPE_ID, clusterId);
    }

    /** How many purges have run on this node. */
    public long prunesRun() {
        return prunesRun;
    }

    /** {@code pruner_wakes_by_shadow_total}: purge passes run because a shadow requested one, not a CM snapshot. */
    public long wakesByShadow() {
        return wakesByShadow;
    }

    /** Purge passes run because a retention floor that limited the last pass rose, not a snapshot or a shadow. */
    public long wakesByRecheck() {
        return wakesByRecheck;
    }

    /** Total log bytes reclaimed on this node since start. */
    public long bytesReclaimed() {
        return bytesReclaimed;
    }

    /** Every problem that is open now, the oldest first and separated by "; ", or null. */
    public String lastError() {
        return lastError;
    }

    /** Milliseconds since this thread last woke, worked out now: a dead or stuck thread cannot keep it low. -1: never. */
    public long wakeAgeMs() {
        return started ? TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - wokeNs) : -1;
    }

    /**
     * What an engine's {@code /health} says about this pruner, or null when all is well (also after {@link #stop}):
     * a thread that was never started, that ended or that no longer wakes, and every open problem of
     * {@link #lastError()}. It is not a reason to fail {@code /ready}: a member that keeps its log serves.
     */
    public String healthProblem() {
        return healthProblem(wakeAgeMs());
    }

    String healthProblem(final long ageMs) {
        if (!started) {
            return "the log pruner was not started";
        }
        if (!running) {
            return null;
        }
        final String error = lastError;
        return ageMs <= Math.max(STALE_WAKE_MS, 10 * pollIntervalMs) ? error
            : "the log pruner has not woken for " + ageMs + " ms" + (error == null ? "" : "; " + error);
    }

    /** What an engine's {@code /health} says on a member that runs no pruner because a setting switched it off. */
    public static final String DISABLED = "the log pruner is off (SNAPSHOT_PRUNE_ENABLED=false): this member's cluster"
        + " log grows without an end";

    /** Seconds between counter reads by default, for tests and documentation. */
    public static long pollIntervalSeconds() {
        return TimeUnit.MILLISECONDS.toSeconds(POLL_INTERVAL_MS);
    }
}
