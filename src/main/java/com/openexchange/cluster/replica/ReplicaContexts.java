// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.ClusterPorts;
import com.openexchange.cluster.auth.ArchiveAccess;
import com.openexchange.cluster.auth.ClusterSessionClass;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterBackup;
import io.aeron.cluster.ClusterBackupEventsListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.BusySpinIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingMillisIdleStrategy;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * The replica's Aeron contexts from a {@link ReplicaConfig}. Fixed slot ports, never {@code :0}
 * (network isolation needs them):
 *
 * <pre>
 * p1 ARCHIVE_CONTROL  the replica archive's control endpoint (the members' shadow pulls and listings): every remote
 *                     session proves a REPLICA key of {@code CORE_AUTH_KEYS} and may only list and replay (the
 *                     source side of a replication); see {@link #archive}
 * p3 MEMBER_FACING    the consensus response channel members answer a BackupQuery on
 * p4 LOG              the catch-up endpoint: the supplier's live-log replay AND member snapshot replication
 *                     (CBA:722-724), different sessions on one endpoint
 * p5 TRANSFER         the cluster-archive client's control response channel; the replica archive's own
 *                     replicationChannel and archiveClientContext sit on p5 too for replication into this archive
 *                     (different stream id), unused by the replica itself
 * p2 CLIENT_FACING    unused
 * </pre>
 *
 * <p>Builds contexts only; {@link ReplicaProcess} is the one class that launches a driver, an archive or the backup
 * (scanned).</p>
 */
public final class ReplicaContexts {

    /** The replica archive's own replication client: a stream id distinct from the cluster-archive client's (20). */
    public static final int ARCHIVE_CLIENT_RESPONSE_STREAM_ID = 21;
    /** The local control channel at the default {@code REPLICA_DRIVER_TERM_LENGTH}; see {@link #localControlChannel}. */
    public static final String LOCAL_CONTROL_CHANNEL = "aeron:ipc?term-length=" + ReplicaConfig.DEFAULT_DRIVER_TERM_LENGTH;

    private ReplicaContexts() {
    }

    static int port(final ReplicaConfig c, final int memberOrSlot, final int offset) {
        return ClusterPorts.port(memberOrSlot, c.portBase, offset, c.portStride);
    }

    public static String replicaEndpoint(final ReplicaConfig c, final int offset) {
        return c.replicaAddress + ":" + port(c, c.slot, offset);
    }

    /** Every member's {@code host:port(memberId, base, MEMBER_FACING)}, the string the members publish (CFG:342). */
    public static String consensusEndpoints(final ReplicaConfig c) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < c.memberHosts.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(c.memberHosts.get(i)).append(':').append(port(c, i, ClusterPorts.MEMBER_FACING_OFFSET));
        }
        return sb.toString();
    }

    /**
     * The replica's consensus channel, on the members' consensus term ({@code TRANSPORT_CONSENSUS_TERM_LENGTH}): each
     * member holds an image of the replica's consensus publication, so its term lands in every member's driver.
     */
    public static String consensusChannel(final ReplicaConfig c) {
        return "aeron:udp?endpoint=" + replicaEndpoint(c, ClusterPorts.MEMBER_FACING_OFFSET) + "|term-length="
                + c.consensusChannel.termLengthText();
    }

    public static String catchupEndpoint(final ReplicaConfig c) {
        return replicaEndpoint(c, ClusterPorts.LOG_OFFSET);
    }

    /**
     * Aeron's default ({@code CB:346-347}) with the send buffer (512k), receive buffer and window (4m, 4m) from
     * settings.
     */
    public static String catchupChannel(final ReplicaConfig c) {
        return "aeron:udp?alias=backup|cc=cubic|so-sndbuf=" + c.catchupSndbuf + "|so-rcvbuf=" + c.catchupRcvbuf
                + "|rcv-wnd=" + c.catchupRcvWnd;
    }

    public static String archiveControlChannel(final ReplicaConfig c) {
        return "aeron:udp?endpoint=" + replicaEndpoint(c, ClusterPorts.ARCHIVE_CONTROL_OFFSET);
    }

    public static String transferChannel(final ReplicaConfig c) {
        return "aeron:udp?endpoint=" + replicaEndpoint(c, ClusterPorts.TRANSFER_OFFSET);
    }

    public static IdleStrategy idle(final ReplicaConfig c) {
        switch (c.idleMode) {
            case BUSY_SPIN:
                return new BusySpinIdleStrategy();
            case SLEEP:
                return new SleepingMillisIdleStrategy(1);
            case BACKOFF:
                return new BackoffIdleStrategy(10, 20, 1_000, 1_000_000);
            default:
                throw new IllegalStateException("idle mode " + c.idleMode);
        }
    }

    /**
     * The shadow writer's waits inside a write: backoff in BACKOFF and BUSY_SPIN (as before the idle mode existed,
     * the writer never busy-spun), the 1 ms sleep in SLEEP.
     */
    static IdleStrategy writerIdle(final ReplicaConfig c) {
        return c.idleMode == ReplicaConfig.IdleMode.SLEEP
                ? idle(c) : new BackoffIdleStrategy(10, 20, 1_000, 1_000_000);
    }

    /**
     * Embedded mode only: the member driver tuning of AC:197-209 plus the image liveness. The directory is
     * checked before it is replaced ({@code dirDeleteOnStart(false)}, MD:479-510): a stale directory (no driver
     * heartbeat within {@code REPLICA_DRIVER_DIR_ACTIVE_MS}) is deleted and recreated, a live driver's directory is
     * refused with {@code ActiveDriverException}. {@code AERON_DIR} is honoured in embedded mode, so an operator's
     * {@code TRANSPORT_DRIVER_MODE=embedded} next to an aeronmd's {@code AERON_DIR} must never take over the shared
     * driver (the external-driver negative control).
     *
     * <p>A driver writes that heartbeat once per timer tick ({@code aeron.timer.interval}, 1 s by default, aeronmd
     * the same), so a live driver's heartbeat is up to about a second old; the bound must sit well above that, and
     * the default is Aeron's driver timeout (10 s). In the driver, {@code driverTimeoutMs} is read only by this
     * directory check (and its wait for a CnC file still being initialised); the clients' timeouts are their own.
     * The trade-off: the directory of a driver that crashed is treated as stale only after this long, so an embedded
     * replica restarted sooner than that after a kill refuses the directory and does not start until it is. The check
     * is the kit's {@link com.openexchange.cluster.EmbeddedDriverDir#guard}, shared with the member.</p>
     */
    public static MediaDriver.Context driver(final ReplicaConfig c) {
        final MediaDriver.Context driver = driverBase(c);
        if (c.idleMode == ReplicaConfig.IdleMode.SLEEP) {
            // SHARED reads only the shared strategy; the others are set so no default (backoff) is left behind
            driver.conductorIdleStrategy(idle(c)).senderIdleStrategy(idle(c)).receiverIdleStrategy(idle(c))
                    .sharedNetworkIdleStrategy(idle(c)).nativeResourceAgentIdleStrategy(idle(c));
        }
        return driver;
    }

    private static MediaDriver.Context driverBase(final ReplicaConfig c) {
        return com.openexchange.cluster.EmbeddedDriverDir.guard(new MediaDriver.Context(), c.driverDirActiveMs)
                .aeronDirectoryName(c.aeronDir)
                .threadingMode(ThreadingMode.SHARED)
                .sharedIdleStrategy(idle(c))
                .dirDeleteOnShutdown(true)
                .timerIntervalNs(TimeUnit.MICROSECONDS.toNanos(500))
                // settings: the liveness is also the longest whole-process pause the replica survives
                .clientLivenessTimeoutNs(TimeUnit.MILLISECONDS.toNanos(c.driverClientLivenessMs))
                .publicationUnblockTimeoutNs(TimeUnit.MILLISECONDS.toNanos(c.driverPublicationUnblockMs))
                .imageLivenessTimeoutNs(TimeUnit.MILLISECONDS.toNanos(c.imageLivenessMs))
                .socketSndbufLength(c.socketBufferLength)
                .socketRcvbufLength(c.socketBufferLength)
                .initialWindowLength(c.socketBufferLength)
                // settings with the member driver's values as defaults (16m terms, 8192 MTU)
                .ipcTermBufferLength(c.driverTermLength)
                .publicationTermBufferLength(c.driverTermLength)
                .mtuLength(c.driverMtu);
    }

    /**
     * {@code BASE_DIR/archive}: shadows, the live log L, the retrieved member sets. Never deleted on start.
     *
     * <p>Authenticated and authorised by a fresh {@link ArchiveAccess}: this process's own clients
     * ({@link #localArchiveClient}) present the config's owner credential and may send anything; a remote session
     * must answer the Archive challenge for a REPLICA key of {@code archiveKeys} and may only list and replay
     * ({@link ArchiveAccess#READ_ACTIONS}); every other session is rejected at connect and every other request of a
     * reader is refused ({@code UNAUTHORISED_ACTION}). There is no unauthenticated form.</p>
     */
    public static Archive.Context archive(final ReplicaConfig c, final ErrorHandler errorHandler) {
        final Archive.Context archive = archiveBase(c, errorHandler);
        if (c.idleMode == ReplicaConfig.IdleMode.SLEEP) {
            archive.recorderIdleStrategySupplier(() -> idle(c)).replayerIdleStrategySupplier(() -> idle(c));
        }
        return archive;
    }

    private static Archive.Context archiveBase(final ReplicaConfig c, final ErrorHandler errorHandler) {
        final ArchiveAccess access = ArchiveAccess.of(c.archiveKeys, ClusterSessionClass.REPLICA,
                c.archiveOwnerCredential);
        return new Archive.Context()
                .authenticatorSupplier(() -> access)
                .authorisationServiceSupplier(() -> access)
                .aeronDirectoryName(c.aeronDir)
                .archiveDir(c.archiveDir())
                .deleteArchiveOnStart(false)
                .controlChannel(archiveControlChannel(c))
                .localControlChannel(localControlChannel(c))
                // replication into this archive: fixed p5, never used by the replica itself
                .replicationChannel(transferChannel(c))
                // the client this archive opens to a member archive when it replicates (the backup's snapshot
                // retrieval falls back to it): a protected member archive admits it only with the REPLICA credential
                .archiveClientContext(new AeronArchive.Context()
                        .controlResponseChannel(transferChannel(c))
                        .controlResponseStreamId(ARCHIVE_CLIENT_RESPONSE_STREAM_ID)
                        .credentialsSupplier(c.archiveCredentials))
                .recordingEventsEnabled(false)
                .threadingMode(ArchiveThreadingMode.SHARED)
                .idleStrategySupplier(() -> idle(c))
                .segmentFileLength(c.archiveSegmentLength)
                .maxConcurrentRecordings(10)
                .maxConcurrentReplays(10)
                .errorHandler(Objects.requireNonNull(errorHandler, "errorHandler"));
    }

    /** The local control channel, its term length from {@code REPLICA_DRIVER_TERM_LENGTH}. */
    public static String localControlChannel(final ReplicaConfig c) {
        return "aeron:ipc?term-length=" + c.driverTermLength;
    }

    /**
     * A client of the replica's own archive over IPC (the follower, the writer, housekeeping, the backup each take a
     * clone): it presents the config's owner credential, so only a client built from the same config is the owner.
     */
    public static AeronArchive.Context localArchiveClient(final ReplicaConfig c) {
        return new AeronArchive.Context()
                .credentialsSupplier(ArchiveAccess.ownerSupplier(c.archiveOwnerCredential))
                .aeronDirectoryName(c.aeronDir)
                .controlRequestChannel(localControlChannel(c))
                .controlResponseChannel(localControlChannel(c));
    }

    /**
     * The supplier side: the agent fills the request endpoint from the BackupResponse (CBA:578-592). It presents the
     * REPLICA credential: the member archive it reaches (live log replay, snapshot retrieval) is protected.
     */
    public static AeronArchive.Context clusterArchiveClient(final ReplicaConfig c) {
        return new AeronArchive.Context()
                .aeronDirectoryName(c.aeronDir)
                .controlRequestChannel("aeron:udp?endpoint=0.0.0.0:0")
                .controlResponseChannel(transferChannel(c))
                .credentialsSupplier(c.archiveCredentials);
    }

    /**
     * {@code deleteDirOnStart(false)} (L is extended across restarts, CBA:1099-1105), {@code initialReplayStart}
     * BEGINNING, the tuned backup defaults from settings, the REPLICA credential, the events listener.
     */
    public static ClusterBackup.Context backup(final ReplicaConfig c, final ClusterBackupEventsListener events,
                                               final ErrorHandler errorHandler, final Runnable terminationHook) {
        final ClusterBackup.Context backup = backupBase(c, events, errorHandler, terminationHook);
        if (c.idleMode == ReplicaConfig.IdleMode.SLEEP) {
            backup.idleStrategySupplier(() -> idle(c)); // otherwise the agent's default backoff spins and yields
        }
        return backup;
    }

    private static ClusterBackup.Context backupBase(final ReplicaConfig c, final ClusterBackupEventsListener events,
                                                    final ErrorHandler errorHandler, final Runnable terminationHook) {
        return new ClusterBackup.Context()
                .aeronDirectoryName(c.aeronDir)
                .clusterDir(c.clusterDir())
                .deleteDirOnStart(false)
                .clusterId(c.clusterId)
                .logStreamId(c.logStreamId) // L's stream, also what orphan detection reads
                .archiveContext(localArchiveClient(c))
                .clusterArchiveContext(clusterArchiveClient(c))
                .clusterConsensusEndpoints(consensusEndpoints(c))
                .consensusChannel(consensusChannel(c))
                .catchupEndpoint(catchupEndpoint(c))
                .catchupChannel(catchupChannel(c))
                .sourceType(c.sourceType)
                .initialReplayStart(ClusterBackup.Configuration.ReplayStart.BEGINNING)
                .clusterBackupIntervalNs(TimeUnit.MILLISECONDS.toNanos(c.backupQueryIntervalMs))
                .clusterBackupResponseTimeoutNs(TimeUnit.MILLISECONDS.toNanos(c.backupResponseTimeoutMs))
                .clusterBackupCoolDownIntervalNs(TimeUnit.MILLISECONDS.toNanos(c.backupCooldownMs))
                .clusterBackupProgressTimeoutNs(TimeUnit.MILLISECONDS.toNanos(c.backupProgressTimeoutMs))
                .credentialsSupplier(c.credentials)
                .eventsListener(Objects.requireNonNull(events, "events"))
                .errorHandler(Objects.requireNonNull(errorHandler, "errorHandler"))
                .terminationHook(Objects.requireNonNull(terminationHook, "terminationHook"));
    }

    /**
     * A cool-down or query interval below the members' backup window locks a reset loop out
     * (one {@code -1} request per member per window, CA:46-47, CA:173-189). Settings, not limits: the hazard is
     * a CRITICAL line, never a refusal. Returns the lines (empty when none).
     */
    public static java.util.List<String> windowWarnings(final ReplicaConfig c) {
        final java.util.List<String> lines = new java.util.ArrayList<>();
        // the window plus one second, as the default cool-down: 12 000 with the 11 000 window
        final long minimum = c.memberBackupWindowMs + 1_000;
        if (c.backupCooldownMs < minimum) {
            lines.add("CRITICAL: REPLICA_BACKUP_COOLDOWN_MS=" + c.backupCooldownMs
                    + " below the members' backup window (REPLICA_MEMBER_BACKUP_WINDOW_MS=" + c.memberBackupWindowMs
                    + " + 1000): a backup reset loop re-queries a member inside its window and is AUTHENTICATION_REJECTED"
                    + " (locked out)");
        }
        if (c.backupQueryIntervalMs < minimum) {
            lines.add("CRITICAL: REPLICA_BACKUP_QUERY_INTERVAL_MS=" + c.backupQueryIntervalMs
                    + " below the members' backup window (REPLICA_MEMBER_BACKUP_WINDOW_MS=" + c.memberBackupWindowMs
                    + " + 1000): steady-state queries become ambiguous");
        }
        return lines;
    }
}
