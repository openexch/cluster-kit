// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.AgentExit;
import com.openexchange.cluster.ArchiveBoot;
import com.openexchange.cluster.ArchiveRole;
import com.openexchange.cluster.EngineLifecycle;
import com.openexchange.cluster.NodeEndpoint;
import com.openexchange.cluster.shadow.ShadowCounters;
import com.openexchange.cluster.shadow.ShadowVerdicts;
import io.aeron.Aeron;
import io.aeron.archive.Archive;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterBackup;
import io.aeron.cluster.ClusterBackupEventsListener;
import io.aeron.cluster.ClusterBackupMediaDriver;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.EpochClock;
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.SystemEpochClock;
import org.agrona.concurrent.SystemNanoClock;
import org.agrona.concurrent.status.CountersReader;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The replica process: launches the backup in embedded or external driver mode, then the
 * follower, the housekeeping thread and the node endpoint, and closes them in order. The one class of
 * {@code cluster.replica} that launches a driver, an archive or the backup (scanned).
 *
 * <pre>
 * embedded (dev, demo, tests)  ClusterBackupMediaDriver.launch(driver, archive, backup)   (CBMD:84-115)
 * external (production)        host.awaitExternalDriver, Archive.launch, ClusterBackup.launch (AC:157-188)
 * close order                  endpoint, follower (reader, then writer: an in-flight write aborts), housekeeping,
 *                              clients, backup, archive, driver, then (a decided re-bootstrap only) cluster/ moved
 *                              to cluster.rebootstrap-&lt;utc&gt;
 * </pre>
 *
 * <p>A re-bootstrap: the follower marks it and asks {@code host.restart(3, reason)}; this close moves
 * {@code BASE_DIR/cluster} aside after the backup and the archive closed (the backup's mark file and RecordingLog go
 * with it), keeps the newest {@code SHADOW_REBOOTSTRAP_KEEP} moved dirs, and the lifecycle exits 3. Nothing deletes
 * {@code cluster/} or edits the backup RecordingLog.</p>
 *
 * <p>Errors: the one AC:109-124 shape (count, log, {@code host.onError(t, external)}: driver loss halts at once with
 * exit 1). An {@code Error} in an agent (archive, media driver, backup) halts at once with exit 4 ({@link AgentExit}):
 * Aeron ends only that agent's thread. The backup's termination hook (an {@code AgentTerminationException} in the agent, e.g. STORAGE_SPACE,
 * CBA:1056-1064) is fatal unless the process is closing. A fenced follower and a refused bootstrap call
 * {@code host.fatal}. Exit codes are the lifecycle's: 1 fatal, 143 on a signal, never 0 on a fault.</p>
 *
 * <p>An oracle mismatch HOLDS instead ({@code host.hold}): the endpoint, the metrics, the housekeeping thread and the
 * Aeron error handler stay up (driver loss still halts at once), the process exits on the operator's stop (143), on
 * driver loss (1) or when {@code REPLICA_MISMATCH_HOLD_MS} elapses (1). The mismatch dump dir is created and checked
 * writable before anything is launched ({@code the mismatch directory is not writable: <path>}).</p>
 */
public final class ReplicaProcess implements AutoCloseable {

    /** What the process needs from its host; {@link #of(EngineLifecycle)} in production, a recorder in tests. */
    public interface Host {
        /** A fatal fault: exit 1 after the close (the lifecycle's backstop). */
        void fatal(String reason);

        /** An Aeron error the handler saw (AC:109-124); an {@code Error}, and driver loss in EXTERNAL mode, halt here. */
        void onError(Throwable t, boolean externalDriver);

        /** The threads of the archive, the embedded driver and the backup; null: Aeron's own, nobody watches their end. */
        default java.util.concurrent.ThreadFactory agentThreads() {
            return null;
        }

        /** External mode: wait for the aeronmd's {@code cnc.dat} or throw. */
        void awaitExternalDriver(String aeronDir, long timeoutMs);

        /**
         * The replica entered the oracle mismatch hold: keep running until stopped. The default only logs; the
         * lifecycle's stop and error paths are unchanged by a hold.
         */
        default void hold(final String reason) {
            System.err.println("[REPLICA] HOLD: " + reason + " (the process stays up until it is stopped)");
        }

        /**
         * A decided restart: stop the process, which exits {@code code} ({@link EngineLifecycle#EXIT_RESTART}) after
         * the close. A host without a restart path exits 1 with the reason.
         */
        default void restart(final int code, final String reason) {
            fatal(reason + " (this host has no restart path: exit 1)");
        }
    }

    public static Host of(final EngineLifecycle lifecycle) {
        Objects.requireNonNull(lifecycle, "lifecycle");
        final AgentExit agentExit = new AgentExit("Shadow replica", lifecycle);
        return new Host() {
            @Override
            public void fatal(final String reason) {
                lifecycle.fatal(EngineLifecycle.EXIT_FATAL, reason);
            }

            @Override
            public void onError(final Throwable t, final boolean externalDriver) {
                if (t instanceof Error error) {
                    agentExit.end(error);
                }
                lifecycle.onError(t, externalDriver);
            }

            @Override
            public java.util.concurrent.ThreadFactory agentThreads() {
                return agentExit;
            }

            @Override
            public void awaitExternalDriver(final String aeronDir, final long timeoutMs) {
                lifecycle.awaitExternalDriver(aeronDir, timeoutMs);
            }

            @Override
            public void restart(final int code, final String reason) {
                lifecycle.restart(code, reason);
            }
        };
    }

    private final ReplicaConfig cfg;
    private final Host host;
    private final AtomicLong aeronErrors = new AtomicLong();
    private final NanoClock clock = SystemNanoClock.INSTANCE;
    private final EpochClock wall = SystemEpochClock.INSTANCE;
    private volatile boolean closing;
    /** Where a re-bootstrap moved cluster/, null when it did not; and whether the backup was closed by then. */
    private volatile File movedClusterDir;
    private volatile boolean movedAfterBackupClosed;

    private ClusterBackupMediaDriver embedded;
    private Archive archiveProcess;
    private ArchiveBoot.TailReport archiveBoot;
    private ClusterBackup backup;
    private Aeron aeron;
    private AeronArchive followerArchive;
    private BackupEvents events;
    private ReplicaReadiness readiness;
    private ReplicaFollower follower;
    private ReplicaHousekeeping housekeeping;
    private ReplicaMetrics metrics;
    private NodeEndpoint endpoint;
    private ReplicaActivity activity;
    private int backupStateCounterId = CountersReader.NULL_COUNTER_ID;

    private ReplicaProcess(final ReplicaConfig cfg, final Host host) {
        this.cfg = cfg;
        this.host = host;
    }

    /**
     * Production entry: launch, wait for the lifecycle's stop, close. The caller installs the lifecycle and calls
     * {@code startupFailed} on a throw and {@code finish} after the return (the AC:58-67 discipline).
     */
    public static void run(final ReplicaConfig cfg, final ReplicaEngine engine, final EngineLifecycle lifecycle) {
        final ReplicaProcess p;
        try {
            p = launch(cfg, engine, of(lifecycle), null);
        } catch (final ArchiveBoot.Refused refused) {
            // a refused archive is a decision about the files, not a crash: exit 78, the unit does not restart
            lifecycle.fatal(EngineLifecycle.EXIT_CONFIG, refused.line());
            return;
        }
        try (ReplicaProcess ignored = p) {
            lifecycle.awaitStop();
        }
    }

    /**
     * Launch everything and return the running process (in-JVM tests use this directly).
     *
     * @param testListener an extra backup events listener (tests), or null
     */
    public static ReplicaProcess launch(final ReplicaConfig cfg, final ReplicaEngine engine, final Host host,
                                        final ClusterBackupEventsListener testListener) {
        Objects.requireNonNull(cfg, "cfg");
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(host, "host");
        final ReplicaProcess p = new ReplicaProcess(cfg, host);
        try {
            p.start(engine, testListener);
            return p;
        } catch (final RuntimeException | Error failed) {
            p.closing = true;
            p.close();
            throw failed;
        }
    }

    private void start(final ReplicaEngine engine, final ClusterBackupEventsListener testListener) {
        System.out.println("[REPLICA] starting " + cfg);
        // the wall clock for the event times only; the follower's closure never picks a clock of its own
        activity = new ReplicaActivity(cfg.activityCapacity(), org.agrona.concurrent.HighResolutionClock::epochMicros,
                System.out::println);
        MismatchDump.requireWritable(cfg.mismatchDir()); // before any Aeron component
        final boolean external = cfg.driverMode == ReplicaConfig.DriverMode.EXTERNAL;
        final ReplayImageWait.MapFailures replayMapFailures = new ReplayImageWait.MapFailures();
        final ErrorHandler errorHandler = t -> {
            if (t instanceof Error) {
                aeronErrors.incrementAndGet();
                host.onError(t, external); // first and alone: there may be no heap for a line or an event
                return;
            }
            replayMapFailures.onError(t); // the follower's pending replay ends at its mapping failure
            final long n = aeronErrors.incrementAndGet();
            System.err.println("[REPLICA] Aeron error #" + n + ": " + t);
            if (external && EngineLifecycle.isDriverLoss(t)) {
                activity.emit(ReplicaActivity.Kind.DRIVER_LOST, ReplicaActivity.NONE, "the external media driver at "
                        + cfg.aeronDir + " is lost (" + t + "); the process exits");
            } else if (!closing) {
                activity.emit(ReplicaActivity.Kind.AERON_ERROR, ReplicaActivity.NONE, "Aeron error #" + n + ": " + t);
            }
            host.onError(t, external);
        };
        events = new BackupEvents(clock, testListener);
        events.activity(activity);
        final ClusterBackup.Context backupCtx = ReplicaContexts.backup(cfg, events, errorHandler, () -> {
            if (!closing) {
                host.fatal("FATAL replica: the cluster backup agent terminated (" + events.lastFailure() + ")");
            }
        });
        final java.util.concurrent.ThreadFactory agentThreads = host.agentThreads();
        if (agentThreads != null) {
            backupCtx.threadFactory(agentThreads);
        }
        cfg.faults.backupContext(backupCtx); // a test seam (the named-copy rig); NONE in production
        final Archive.Context archiveCtx = ReplicaContexts.archive(cfg, errorHandler);
        if (agentThreads != null) {
            archiveCtx.threadFactory(agentThreads); // SHARED: the archive's one thread
        }
        // record checksums, the profile's sync level, the tail repair; held for the life of the process
        archiveBoot = ArchiveBoot.prepare(archiveCtx, ArchiveRole.REPLICA, cfg.archiveDurability, "replica",
                engine.build(), line -> System.out.println("[REPLICA] " + line));
        if (external) {
            System.out.println("[REPLICA] Driver mode EXTERNAL: connecting to media driver at " + cfg.aeronDir);
            host.awaitExternalDriver(cfg.aeronDir, cfg.externalDriverTimeoutMs);
            archiveProcess = Archive.launch(archiveCtx);
            backup = ClusterBackup.launch(backupCtx);
        } else {
            System.out.println("[REPLICA] Driver mode EMBEDDED: driver at " + cfg.aeronDir);
            final io.aeron.driver.MediaDriver.Context driverCtx = ReplicaContexts.driver(cfg).errorHandler(errorHandler);
            if (agentThreads != null) {
                driverCtx.sharedThreadFactory(agentThreads).nativeResourceAgentThreadFactory(agentThreads);
            }
            embedded = ClusterBackupMediaDriver.launch(driverCtx, archiveCtx, backupCtx);
        }
        archiveBoot.verifyAfterLaunch(archiveCtx, cfg.archiveDurability.archiveLevel(ArchiveRole.REPLICA));
        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(cfg.aeronDir).errorHandler(errorHandler));
        followerArchive = AeronArchive.connect(ReplicaContexts.localArchiveClient(cfg).aeron(aeron)
                .ownsAeronClient(false));

        final ShadowCounters shadowCounters = new ShadowCounters();
        final ShadowVerdicts verdicts = new ShadowVerdicts();
        final ReplicaFollower[] followerRef = new ReplicaFollower[1];
        readiness = new ReplicaReadiness(cfg.readyStaleMs, cfg.livenessStaleMs, cfg.readyMaxLagBytes,
                cfg.readyShadowAgeMs, cfg.readyTimeLagMs, clock, wall, cfg.clusterTime, this::backupState, () -> {
                    final ReplicaFollower f = followerRef[0];
                    final ShadowTriggerPolicy policy = f == null ? null : f.policy();
                    return policy == null ? -1 : policy.lastWriteCompletedNs();
                }, cfg.off);
        final ReplicaFollower.Halt halt = new ReplicaFollower.Halt() {
            @Override
            public void fatal(final String reason) {
                host.fatal(reason);
            }

            @Override
            public void hold(final String reason) {
                activity.emit(ReplicaActivity.Kind.HELD, ReplicaActivity.NONE, "oracle mismatch hold: nothing is"
                        + " applied or written; /ready reads fenced; the evidence stays served until the process is"
                        + " stopped (" + reason + ")");
                host.hold(reason);
            }

            @Override
            public void restart(final String reason) {
                host.restart(EngineLifecycle.EXIT_RESTART, reason);
            }
        };
        follower = new ReplicaFollower(cfg, engine, aeron, followerArchive, ReplicaContexts.localArchiveClient(cfg),
                events, readiness, shadowCounters, verdicts, clock, ReplicaContexts.idle(cfg), halt, replayMapFailures);
        followerRef[0] = follower;
        follower.activity(activity);
        housekeeping = new ReplicaHousekeeping(cfg, aeron, ReplicaContexts.localArchiveClient(cfg), follower,
                readiness, shadowCounters, verdicts, clock, host::fatal);
        housekeeping.activity(activity);
        follower.suspectPurge(housekeeping);
        housekeeping.backupState(this::backupState);
        metrics = new ReplicaMetrics(follower, events, readiness, shadowCounters, this::backupState, clock, wall,
                cfg.clusterTime);
        metrics.housekeeping(housekeeping);
        metrics.archive(archiveBoot);
        metrics.activity(activity);
        final ReplicaActivity feed = activity;
        final ReplicaMetrics state = metrics;
        final ReplicaEngineMetrics ofEngine = new ReplicaEngineMetrics(engine::metrics, clock);
        endpoint = new NodeEndpoint(readiness::probe, () -> state.body() + ofEngine.text()).withBuild(engine.build())
                .jsonRoute("/activity", query -> {
                    final ReplicaActivity.Reply r = feed.reply(query, state::state);
                    return new NodeEndpoint.JsonReply(r.status(), r.body());
                });
        try {
            endpoint.start(cfg.nodePort);
        } catch (final IOException e) {
            throw new UncheckedIOException("replica node endpoint on port " + cfg.nodePort, e);
        }
        follower.start();
        housekeeping.start();
        System.out.println("[REPLICA] running: producer R" + cfg.slot + ", /health /ready /metrics /activity on "
                + endpoint.port());
        final com.openexchange.cluster.BuildInfo build = engine.build() == null
                ? com.openexchange.cluster.BuildInfo.unknown() : engine.build();
        activity.emit(ReplicaActivity.Kind.PROCESS_STARTED, ReplicaActivity.NONE, "replica R" + cfg.slot
                + " started (" + build.tokens().trim() + ", driver " + cfg.driverMode + ", members "
                + cfg.memberHosts + ", endpoint :" + endpoint.port() + ")");
    }

    /** {@code shadow_replica_backup_state}: the backup's state counter (CB:82-92), -1 when not found. */
    long backupState() {
        final Aeron a = aeron;
        if (a == null || a.isClosed()) {
            return -1;
        }
        final CountersReader counters = a.countersReader();
        int id = backupStateCounterId;
        if (id == CountersReader.NULL_COUNTER_ID || counters.getCounterState(id) != CountersReader.RECORD_ALLOCATED
                || counters.getCounterTypeId(id) != ClusterBackup.BACKUP_STATE_TYPE_ID) {
            final int[] found = {CountersReader.NULL_COUNTER_ID};
            counters.forEach((counterId, typeId, keyBuffer, label) -> {
                if (typeId == ClusterBackup.BACKUP_STATE_TYPE_ID && found[0] == CountersReader.NULL_COUNTER_ID) {
                    found[0] = counterId;
                }
            });
            id = found[0];
            backupStateCounterId = id;
        }
        return id == CountersReader.NULL_COUNTER_ID ? -1 : counters.getCounterValue(id);
    }

    // ------------------------------------------------------------------------------------------------ queries

    public ReplicaConfig config() {
        return cfg;
    }

    public BackupEvents events() {
        return events;
    }

    public ReplicaReadiness readiness() {
        return readiness;
    }

    public ReplicaFollower follower() {
        return follower;
    }

    public ReplicaHousekeeping housekeeping() {
        return housekeeping;
    }

    public ReplicaMetrics metrics() {
        return metrics;
    }

    public NodeEndpoint endpoint() {
        return endpoint;
    }

    /** The activity feed ({@code GET /activity}), null before launch. */
    public ReplicaActivity activity() {
        return activity;
    }

    public Aeron aeron() {
        return aeron;
    }

    /** The embedded driver with the archive and the backup in it; null with an external driver. */
    ClusterBackupMediaDriver embedded() {
        return embedded;
    }

    public long aeronErrors() {
        return aeronErrors.get();
    }

    /** Endpoint, follower (reader then writer), housekeeping, clients, backup, archive, driver. */
    @Override
    public void close() {
        final boolean wasClosing = closing;
        closing = true;
        if (activity != null && !wasClosing) {
            activity.emit(ReplicaActivity.Kind.STOPPING, follower == null ? ReplicaActivity.NONE
                    : follower.appliedPosition(), "closing" + (follower != null && follower.rebootstrapDir() != null
                    ? " for the decided re-bootstrap (exit 3)" : ""));
        }
        if (readiness != null) {
            readiness.stopping();
        }
        if (endpoint != null) {
            endpoint.stop();
        }
        CloseHelper.quietClose(follower);
        CloseHelper.quietClose(housekeeping);
        CloseHelper.quietClose(followerArchive);
        CloseHelper.quietClose(aeron);
        final String rebootstrap = follower == null ? null : follower.rebootstrapDir();
        final boolean early = rebootstrap != null
                && cfg.off.contains(ReplicaNegativeControl.RENAME_BEFORE_BACKUP_CLOSE);
        if (early) {
            System.err.println("[REPLICA] NC RENAME_BEFORE_BACKUP_CLOSE: cluster/ moved before the backup closed");
            moveClusterAside(rebootstrap, false);
        }
        if (embedded != null) {
            CloseHelper.quietClose(embedded);
        } else {
            CloseHelper.quietClose(backup);
            CloseHelper.quietClose(archiveProcess);
        }
        CloseHelper.quietClose(archiveBoot);
        if (rebootstrap != null && !early) {
            moveClusterAside(rebootstrap, true);
        }
        System.out.println("[REPLICA] closed");
    }

    /** The re-bootstrap's move: {@code BASE_DIR/cluster} to {@code BASE_DIR/<dir>}, then the keep bound. */
    private void moveClusterAside(final String dir, final boolean backupClosed) {
        final File cluster = cfg.clusterDir();
        try {
            if (RebootstrapGuard.moveAside(cluster, dir)) {
                movedClusterDir = new File(cluster.getParentFile(), dir);
                movedAfterBackupClosed = backupClosed;
                System.err.println("[REPLICA] re-bootstrap: moved " + cluster + " to " + movedClusterDir
                        + (backupClosed ? " after the backup and the archive closed" : ""));
            } else {
                System.err.println("[REPLICA] re-bootstrap: no " + cluster + " to move");
            }
            final java.util.List<String> deleted = RebootstrapGuard.pruneMoved(cfg.baseDir, cfg.rebootstrapKeep);
            if (!deleted.isEmpty()) {
                System.out.println("[REPLICA] re-bootstrap: deleted the oldest moved dirs " + deleted
                        + " (SHADOW_REBOOTSTRAP_KEEP=" + cfg.rebootstrapKeep + ")");
            }
        } catch (final RuntimeException failed) {
            System.err.println("[REPLICA] CRITICAL: re-bootstrap move of " + cluster + " failed: " + failed
                    + "; the restart keeps the old backup state");
        }
    }

    /** Where a re-bootstrap moved {@code cluster/} in this close, null when none. */
    public File movedClusterDir() {
        return movedClusterDir;
    }

    /** Whether the re-bootstrap move ran after the backup and the archive were closed. */
    public boolean movedAfterBackupClosed() {
        return movedAfterBackupClosed;
    }
}
