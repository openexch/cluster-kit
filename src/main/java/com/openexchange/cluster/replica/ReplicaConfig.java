// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.shadow.ShadowFloor;
import com.openexchange.cluster.shadow.ShadowPullSettings;
import io.aeron.cluster.ClusterBackup;
import io.aeron.security.CredentialsSupplier;

import java.io.File;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Host-agnostic values of one replica process: addresses, slot, ports, dirs, timeouts, the source
 * type and the credentials. The host (core {@code ReplicaSettings}) parses its environment, applies the ranges and
 * refusal texts of its settings and builds this; the kit never reads an environment variable. {@link Builder#build}
 * re-checks only what would make the process structurally wrong (a missing value, a non-positive period, a
 * negative-control seam without its gate) and names the setting in the refusal.
 */
public final class ReplicaConfig {

    /** {@code TRANSPORT_DRIVER_MODE}: production is EXTERNAL. */
    public enum DriverMode { EMBEDDED, EXTERNAL }

    public static final long DEFAULT_MEMBER_BACKUP_WINDOW_MS = 11_000;
    public static final long DEFAULT_BACKUP_COOLDOWN_MS = DEFAULT_MEMBER_BACKUP_WINDOW_MS + 1_000;
    public static final long DEFAULT_BACKUP_RESPONSE_TIMEOUT_MS = 2_000;
    public static final long DEFAULT_BACKUP_QUERY_INTERVAL_MS = 60_000;
    public static final long DEFAULT_BACKUP_PROGRESS_TIMEOUT_MS = 10_000;
    public static final long DEFAULT_IMAGE_LIVENESS_MS = 3_000;
    public static final String DEFAULT_CATCHUP_RCVBUF = "4m";
    public static final String DEFAULT_CATCHUP_RCV_WND = "4m";
    /** Aeron's catch-up channel default ({@code CB:346-347}); a setting. */
    public static final String DEFAULT_CATCHUP_SNDBUF = "512k";
    /** The embedded driver's MTU (the member driver's, AC:197-209); a setting. */
    public static final int DEFAULT_DRIVER_MTU = 8192;
    /** The embedded driver's IPC and publication term buffer length; a setting. */
    public static final int DEFAULT_DRIVER_TERM_LENGTH = 16 * 1024 * 1024;
    /**
     * {@code REPLICA_DRIVER_DIR_ACTIVE_MS}: an existing driver directory whose driver heartbeat is at most this old is
     * a live driver's, and the embedded launch refuses it. Aeron's default driver timeout; a setting.
     */
    public static final long DEFAULT_DRIVER_DIR_ACTIVE_MS = com.openexchange.cluster.EmbeddedDriverDir.DEFAULT_ACTIVE_MS;
    /** A live driver heartbeats once per timer tick (Aeron's default 1 s); a shorter bound reads it as stale. */
    public static final long MIN_DRIVER_DIR_ACTIVE_MS = com.openexchange.cluster.EmbeddedDriverDir.MIN_ACTIVE_MS;
    public static final long MAX_DRIVER_DIR_ACTIVE_MS = com.openexchange.cluster.EmbeddedDriverDir.MAX_ACTIVE_MS;
    /**
     * {@code TRANSPORT_DRIVER_CLIENT_LIVENESS_MS}: the embedded driver's client liveness timeout, the same setting
     * name the members read. It is also the longest whole-process pause the replica survives: past it the replica's
     * own Aeron clients close themselves. The kit reads no environment here: the host passes the value through
     * {@link Builder#driverClientLivenessMs}. External mode takes {@code aeron.client.liveness.timeout} from the
     * aeronmd's properties instead.
     */
    public static final String DRIVER_CLIENT_LIVENESS_SETTING = "TRANSPORT_DRIVER_CLIENT_LIVENESS_MS";
    public static final long MIN_DRIVER_CLIENT_LIVENESS_MS = 1_000;
    public static final long MAX_DRIVER_CLIENT_LIVENESS_MS = 600_000;
    /**
     * {@code TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS}: the embedded driver's publication unblock timeout. Aeron
     * refuses a driver whose unblock timeout does not exceed the client liveness, so the two are checked together.
     */
    public static final String DRIVER_PUBLICATION_UNBLOCK_SETTING = "TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS";
    public static final long MIN_DRIVER_PUBLICATION_UNBLOCK_MS = 2_000;
    public static final long MAX_DRIVER_PUBLICATION_UNBLOCK_MS = 1_200_000;
    public static final int DEFAULT_SHADOW_BUFFER_MB = 512;
    /** H14: a shadow payload plus its header fits an int-sized buffer, so one image buffer holds at most this. */
    public static final int MAX_SHADOW_BUFFER_MB = 2047;
    public static final long DEFAULT_ALIGNED_WAIT_MS = 90_000;
    public static final long DEFAULT_STANDBY_FALLBACK_MS = 30L * 60_000;
    public static final int DEFAULT_RETRIEVED_SETS_KEEP = 2;
    public static final long DEFAULT_READY_MAX_LAG_BYTES = 64L * 1024 * 1024;
    public static final long DEFAULT_READY_SHADOW_AGE_MS = 30L * 60_000;
    public static final long DEFAULT_READY_STALE_MS = 5_000;
    public static final long DEFAULT_LIVENESS_STALE_MS = 30_000;
    /** The leader liveness timer (500 ms) ticks the log at least every 1 s, so 3 s of cluster time is stale. */
    public static final long DEFAULT_READY_TIME_LAG_MS = 3_000;
    public static final long DEFAULT_ATTACH_BACKOFF_MS = 250;
    public static final long MAX_ATTACH_BACKOFF_MS = 5_000;
    public static final long DEFAULT_BOOTSTRAP_WAIT_MS = 120_000;
    /**
     * The stall bound of an UNVERIFIED replica: never shorter than one backup cycle (2 x the query interval + the
     * cool-down); 180 000 passes with the defaults (2 x 60 000 + 12 000).
     */
    public static final long DEFAULT_VERIFY_WAIT_MS = 180_000;
    /** The cluster log stream the backup records L on (the members' CFG sets none: Aeron's). */
    public static final int DEFAULT_LOG_STREAM_ID = io.aeron.cluster.ConsensusModule.Configuration.LOG_STREAM_ID_DEFAULT;
    /** The members' snapshot streams (service 106, consensus module 107; Aeron's defaults). */
    public static final Set<Integer> DEFAULT_SNAPSHOT_STREAM_IDS = Set.of(
            io.aeron.cluster.service.ClusteredServiceContainer.Configuration.SNAPSHOT_STREAM_ID_DEFAULT,
            io.aeron.cluster.ConsensusModule.Configuration.SNAPSHOT_STREAM_ID_DEFAULT);
    /** {@code REPLICA_MISMATCH_HOLD_MS}: 0 holds an oracle mismatch until the operator stops the process. */
    public static final long DEFAULT_MISMATCH_HOLD_MS = 0;
    public static final long MAX_MISMATCH_HOLD_MS = 604_800_000L;
    /** {@code REPLICA_MISMATCH_DUMP_MAX_MB}: the cap per dumped image file; 0 writes the report only. */
    public static final int DEFAULT_MISMATCH_DUMP_MAX_MB = 2048;
    public static final int MAX_MISMATCH_DUMP_MAX_MB = 16_384;
    /** {@code REPLICA_FENCE_PURGE_WAIT_MS}: how long a history fence waits for the suspect shadow purge. */
    public static final long DEFAULT_FENCE_PURGE_WAIT_MS = 30_000;
    public static final long MIN_FENCE_PURGE_WAIT_MS = 1_000;
    public static final long MAX_FENCE_PURGE_WAIT_MS = 600_000;
    /** {@code REPLICA_MEMBER_CADENCE_MS}: the members' snapshot cadence for the readiness cross-check, 0 unchecked. */
    public static final long DEFAULT_MEMBER_CADENCE_MS = 0;
    public static final long MAX_MEMBER_CADENCE_MS = 86_400_000L;
    public static final int DEFAULT_REPLAY_STREAM_ID = 4303;
    public static final int DEFAULT_FRAGMENT_LIMIT = 64;
    public static final String DEFAULT_SHADOW_TERM_LENGTH = "4m";
    public static final long DEFAULT_WRITE_CONNECT_TIMEOUT_MS = 10_000;
    public static final long DEFAULT_WRITE_OFFER_TIMEOUT_MS = 30_000;
    public static final long DEFAULT_WRITE_RECORD_TIMEOUT_MS = 60_000;
    public static final int DEFAULT_RETAIN_N = 3;
    public static final long DEFAULT_DEEP_READ_PACE_MS = 2_000;
    public static final long DEFAULT_SCAN_PERIOD_MS = 5_000;
    public static final long DEFAULT_LOAD_TIMEOUT_MS = 60_000;
    public static final long DEFAULT_EXTERNAL_DRIVER_TIMEOUT_MS = 30_000;
    public static final int DEFAULT_SOCKET_BUFFER = 4 * 1024 * 1024;
    public static final int DEFAULT_ARCHIVE_SEGMENT_LENGTH = 64 * 1024 * 1024;
    /** {@code SHADOW_REBOOTSTRAP_REPLAY_FAILURES}: replay-below-start refusals in a row before a re-bootstrap. */
    public static final int DEFAULT_REBOOTSTRAP_REPLAY_FAILURES = 3;
    public static final int MAX_REBOOTSTRAP_REPLAY_FAILURES = 1_000;
    /** {@code SHADOW_REBOOTSTRAP_MAX_CONSECUTIVE}: re-bootstraps allowed inside the window. */
    public static final int DEFAULT_REBOOTSTRAP_MAX_CONSECUTIVE = 3;
    public static final int MAX_REBOOTSTRAP_MAX_CONSECUTIVE = 100;
    /** {@code SHADOW_REBOOTSTRAP_WINDOW_MS}: the loop guard's window. */
    public static final long DEFAULT_REBOOTSTRAP_WINDOW_MS = 3_600_000;
    public static final long MIN_REBOOTSTRAP_WINDOW_MS = 60_000;
    public static final long MAX_REBOOTSTRAP_WINDOW_MS = 604_800_000;
    /** {@code SHADOW_REBOOTSTRAP_KEEP}: moved-aside {@code cluster.rebootstrap-*} dirs kept. */
    public static final int DEFAULT_REBOOTSTRAP_KEEP = 2;
    public static final int MAX_REBOOTSTRAP_KEEP = 100;
    /**
     * {@code SHADOW_REBOOTSTRAP_NOT_TAKEN_LOG_MS}: at most one {@code re-bootstrap not taken} line per interval (the
     * detector keeps trying; the suppressed attempts are counted in the next line and in
     * {@code shadow_replica_rebootstrap_not_taken_total}).
     */
    public static final long DEFAULT_REBOOTSTRAP_NOT_TAKEN_LOG_MS = 60_000;
    public static final long MIN_REBOOTSTRAP_NOT_TAKEN_LOG_MS = 1_000;
    public static final long MAX_REBOOTSTRAP_NOT_TAKEN_LOG_MS = 86_400_000;
    /** {@code REPLICA_ACTIVITY_CAPACITY}: events the activity feed keeps in memory ({@link ReplicaActivity}). */
    public static final int DEFAULT_ACTIVITY_CAPACITY = 1_024;
    public static final int MIN_ACTIVITY_CAPACITY = 16;
    public static final int MAX_ACTIVITY_CAPACITY = 65_536;
    /** {@code REPLICA_ACTIVITY_APPLIED_SAMPLE_MS}: at most one "applied" event per this long while the log moves. */
    public static final long DEFAULT_ACTIVITY_APPLIED_SAMPLE_MS = 10_000;
    public static final long MIN_ACTIVITY_APPLIED_SAMPLE_MS = 1_000;
    public static final long MAX_ACTIVITY_APPLIED_SAMPLE_MS = 3_600_000;

    final List<String> memberHosts;
    final int portBase;
    final int portStride;
    final int slot;
    final String replicaAddress;
    final File baseDir;
    final int clusterId;
    final int engineId;
    final DriverMode driverMode;
    final String aeronDir;
    final long externalDriverTimeoutMs;
    final IdleMode idleMode;
    final ClusterBackup.SourceType sourceType;
    final CredentialsSupplier credentials;
    final CredentialsSupplier archiveCredentials;
    /**
     * The key table the replica archive judges a remote reader against ({@code CORE_AUTH_KEYS}, the members' table):
     * a member pulling a shadow or listing proves one of its REPLICA keys.
     */
    final com.openexchange.cluster.auth.AuthKeyTable archiveKeys;
    /** What this process's own clients of the replica archive present (drawn per config, configured nowhere). */
    final byte[] archiveOwnerCredential;
    final long memberBackupWindowMs;
    final long backupCooldownMs;
    final long backupResponseTimeoutMs;
    final long backupQueryIntervalMs;
    final long backupProgressTimeoutMs;
    final long imageLivenessMs;
    final String catchupRcvbuf;
    final String catchupRcvWnd;
    final String catchupSndbuf;
    final com.openexchange.cluster.ConsensusChannel consensusChannel;
    final int driverMtu;
    final int driverTermLength;
    final long driverDirActiveMs;
    final long driverClientLivenessMs;
    final long driverPublicationUnblockMs;
    final int socketBufferLength;
    final int archiveSegmentLength;
    final int shadowBufferMb;
    final long alignedWaitMs;
    final long standbyFallbackMs;
    final int retrievedSetsKeep;
    final long readyMaxLagBytes;
    final long readyShadowAgeMs;
    final long readyStaleMs;
    final long livenessStaleMs;
    final long readyTimeLagMs;
    final long attachBackoffMs;
    final long bootstrapWaitMs;
    final long verifyWaitMs;
    final long mismatchHoldMs;
    final File mismatchDir;
    final int mismatchDumpMaxMb;
    final long fencePurgeWaitMs;
    final long memberCadenceMs;
    final int logStreamId;
    final Set<Integer> snapshotStreamIds;
    final int replayStreamId;
    final int fragmentLimit;
    final String shadowTermLength;
    final long writeConnectTimeoutMs;
    final long writeOfferTimeoutMs;
    final long writeRecordTimeoutMs;
    final int retainN;
    final ShadowFloor.Margin floorMargin;
    final long deepReadPaceMs;
    final long scanPeriodMs;
    final long loadTimeoutMs;
    final int nodePort;
    final ShadowPullSettings pullSettings;
    final int rebootstrapReplayFailures;
    final int rebootstrapMaxConsecutive;
    final long rebootstrapWindowMs;
    final int rebootstrapKeep;
    final long rebootstrapNotTakenLogMs;
    final int activityCapacity;
    final long activityAppliedSampleMs;
    final ReplicaFaults faults;
    /** The profile's archive durability settings; the replica archive passes {@code ArchiveBoot.prepare}. */
    public final com.openexchange.cluster.ArchiveDurability archiveDurability;
    /** The cluster time unit of the followed log ({@code CLUSTER_TIME_UNIT}); a term event of another unit stops. */
    final com.openexchange.cluster.time.ClusterTime clusterTime;
    final Set<ReplicaNegativeControl> off;

    private ReplicaConfig(final Builder b) {
        this.memberHosts = List.copyOf(b.memberHosts);
        this.portBase = b.portBase;
        this.portStride = b.portStride;
        this.slot = b.slot;
        this.replicaAddress = b.replicaAddress;
        this.baseDir = b.baseDir;
        this.clusterId = b.clusterId;
        this.engineId = b.engineId;
        this.driverMode = b.driverMode;
        this.aeronDir = b.aeronDir;
        this.externalDriverTimeoutMs = b.externalDriverTimeoutMs;
        this.idleMode = b.idleMode;
        this.sourceType = b.sourceType;
        this.credentials = b.credentials;
        this.archiveCredentials = b.archiveCredentials;
        this.archiveKeys = b.archiveKeys;
        this.archiveOwnerCredential = com.openexchange.cluster.auth.ArchiveAccess.newOwnerCredential();
        this.memberBackupWindowMs = b.memberBackupWindowMs;
        this.backupCooldownMs = b.backupCooldownMs;
        this.backupResponseTimeoutMs = b.backupResponseTimeoutMs;
        this.backupQueryIntervalMs = b.backupQueryIntervalMs;
        this.backupProgressTimeoutMs = b.backupProgressTimeoutMs;
        this.imageLivenessMs = b.imageLivenessMs;
        this.catchupRcvbuf = b.catchupRcvbuf;
        this.catchupRcvWnd = b.catchupRcvWnd;
        this.catchupSndbuf = b.catchupSndbuf;
        this.consensusChannel = b.consensusChannel;
        this.driverMtu = b.driverMtu;
        this.driverTermLength = b.driverTermLength;
        this.driverDirActiveMs = b.driverDirActiveMs;
        this.driverClientLivenessMs = b.driverClientLivenessMs;
        this.driverPublicationUnblockMs = b.driverPublicationUnblockMs;
        this.socketBufferLength = b.socketBufferLength;
        this.archiveSegmentLength = b.archiveSegmentLength;
        this.shadowBufferMb = b.shadowBufferMb;
        this.alignedWaitMs = b.alignedWaitMs;
        this.standbyFallbackMs = b.standbyFallbackMs;
        this.retrievedSetsKeep = b.retrievedSetsKeep;
        this.readyMaxLagBytes = b.readyMaxLagBytes;
        this.readyShadowAgeMs = b.readyShadowAgeMs;
        this.readyStaleMs = b.readyStaleMs;
        this.livenessStaleMs = b.livenessStaleMs;
        this.readyTimeLagMs = b.readyTimeLagMs;
        this.attachBackoffMs = b.attachBackoffMs;
        this.bootstrapWaitMs = b.bootstrapWaitMs;
        this.verifyWaitMs = b.verifyWaitMs;
        this.mismatchHoldMs = b.mismatchHoldMs;
        this.mismatchDir = b.mismatchDir;
        this.mismatchDumpMaxMb = b.mismatchDumpMaxMb;
        this.fencePurgeWaitMs = b.fencePurgeWaitMs;
        this.memberCadenceMs = b.memberCadenceMs;
        this.logStreamId = b.logStreamId;
        this.snapshotStreamIds = Set.copyOf(b.snapshotStreamIds);
        this.replayStreamId = b.replayStreamId;
        this.fragmentLimit = b.fragmentLimit;
        this.shadowTermLength = b.shadowTermLength;
        this.writeConnectTimeoutMs = b.writeConnectTimeoutMs;
        this.writeOfferTimeoutMs = b.writeOfferTimeoutMs;
        this.writeRecordTimeoutMs = b.writeRecordTimeoutMs;
        this.retainN = b.retainN;
        this.floorMargin = b.floorMargin;
        this.deepReadPaceMs = b.deepReadPaceMs;
        this.scanPeriodMs = b.scanPeriodMs;
        this.loadTimeoutMs = b.loadTimeoutMs;
        this.nodePort = b.nodePort;
        this.pullSettings = b.pullSettings;
        this.rebootstrapReplayFailures = b.rebootstrapReplayFailures;
        this.rebootstrapMaxConsecutive = b.rebootstrapMaxConsecutive;
        this.rebootstrapWindowMs = b.rebootstrapWindowMs;
        this.rebootstrapKeep = b.rebootstrapKeep;
        this.rebootstrapNotTakenLogMs = b.rebootstrapNotTakenLogMs;
        this.activityCapacity = b.activityCapacity;
        this.activityAppliedSampleMs = b.activityAppliedSampleMs;
        this.faults = b.faults;
        this.archiveDurability = b.archiveDurability;
        this.clusterTime = b.clusterTime;
        this.off = b.off.isEmpty() ? EnumSet.noneOf(ReplicaNegativeControl.class) : EnumSet.copyOf(b.off);
    }

    /**
     * Null when {@code verifyWaitMs} covers one backup cycle, else the refusal text naming the three
     * values. The host's settings layer uses the same text (one rule, one wording).
     */
    public static String verifyWaitShorterThanOneBackupCycle(final long verifyWaitMs, final long queryIntervalMs,
                                                             final long cooldownMs) {
        final long cycle = 2 * queryIntervalMs + cooldownMs;
        if (verifyWaitMs >= cycle) {
            return null;
        }
        return "REPLICA_VERIFY_WAIT_MS=" + verifyWaitMs + " must be >= 2 x REPLICA_BACKUP_QUERY_INTERVAL_MS="
                + queryIntervalMs + " + REPLICA_BACKUP_COOLDOWN_MS=" + cooldownMs + " = " + cycle + " (the stall bound"
                + " cannot be shorter than one backup cycle)";
    }

    /**
     * Null when the readiness shadow age covers a dropped ALIGNED, else the refusal text: with STANDBY suspended
     * until the next EQUAL, the oldest shadow a VERIFIED replica can show is one member cadence plus the verify wait
     * behind. Unchecked when the member cadence is unknown (0) or the age input is off (0).
     */
    public static String readyShadowAgeBelowCadence(final long readyShadowAgeMs, final long memberCadenceMs,
                                                    final long verifyWaitMs) {
        if (memberCadenceMs <= 0 || readyShadowAgeMs <= 0 || readyShadowAgeMs >= memberCadenceMs + verifyWaitMs) {
            return null;
        }
        return "REPLICA_READY_SHADOW_AGE_MS " + readyShadowAgeMs + " is below the member cadence plus"
                + " REPLICA_VERIFY_WAIT_MS (" + (memberCadenceMs + verifyWaitMs) + "): a dropped ALIGNED would flap"
                + " readiness";
    }

    public static Builder builder() {
        return new Builder();
    }

    public List<String> memberHosts() {
        return memberHosts;
    }

    public int slot() {
        return slot;
    }

    public String replicaAddress() {
        return replicaAddress;
    }

    public File baseDir() {
        return baseDir;
    }

    public File archiveDir() {
        return new File(baseDir, "archive");
    }

    public File clusterDir() {
        return new File(baseDir, "cluster");
    }

    public int clusterId() {
        return clusterId;
    }

    public int engineId() {
        return engineId;
    }

    public DriverMode driverMode() {
        return driverMode;
    }

    public String aeronDir() {
        return aeronDir;
    }

    public ClusterBackup.SourceType sourceType() {
        return sourceType;
    }

    public int nodePort() {
        return nodePort;
    }

    public long backupCooldownMs() {
        return backupCooldownMs;
    }

    public long backupQueryIntervalMs() {
        return backupQueryIntervalMs;
    }

    public long memberBackupWindowMs() {
        return memberBackupWindowMs;
    }

    /** The cluster time unit of the followed log. */
    public com.openexchange.cluster.time.ClusterTime clusterTime() {
        return clusterTime;
    }

    public long readyTimeLagMs() {
        return readyTimeLagMs;
    }

    public String catchupSndbuf() {
        return catchupSndbuf;
    }

    /** {@code TRANSPORT_CONSENSUS_TERM_LENGTH}: the term of the replica's consensus publication, as the members'. */
    public com.openexchange.cluster.ConsensusChannel consensusChannel() {
        return consensusChannel;
    }

    public int driverMtu() {
        return driverMtu;
    }

    public int driverTermLength() {
        return driverTermLength;
    }

    /** {@code REPLICA_DRIVER_DIR_ACTIVE_MS} (embedded driver only). */
    public long driverDirActiveMs() {
        return driverDirActiveMs;
    }

    /** {@code TRANSPORT_DRIVER_CLIENT_LIVENESS_MS} (embedded driver only). */
    public long driverClientLivenessMs() {
        return driverClientLivenessMs;
    }

    /** {@code TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS} (embedded driver only). */
    public long driverPublicationUnblockMs() {
        return driverPublicationUnblockMs;
    }

    /** {@code REPLICA_VERIFY_WAIT_MS}. */
    public long verifyWaitMs() {
        return verifyWaitMs;
    }

    /** {@code REPLICA_MISMATCH_HOLD_MS}. */
    public long mismatchHoldMs() {
        return mismatchHoldMs;
    }

    /** {@code REPLICA_MISMATCH_DIR}: default {@code BASE_DIR/mismatch}. */
    public File mismatchDir() {
        return mismatchDir != null ? mismatchDir : new File(baseDir, "mismatch");
    }

    /** {@code REPLICA_MISMATCH_DUMP_MAX_MB}. */
    public int mismatchDumpMaxMb() {
        return mismatchDumpMaxMb;
    }

    /** {@code REPLICA_FENCE_PURGE_WAIT_MS}. */
    public long fencePurgeWaitMs() {
        return fencePurgeWaitMs;
    }

    /** {@code REPLICA_MEMBER_CADENCE_MS}. */
    public long memberCadenceMs() {
        return memberCadenceMs;
    }

    /** The shadow puller settings (the bootstrap pull, the re-bootstrap); disabled when no source is configured. */
    public ShadowPullSettings pullSettings() {
        return pullSettings;
    }

    /** {@code SHADOW_REBOOTSTRAP_REPLAY_FAILURES} (0: the detector counts and never acts). */
    public int rebootstrapReplayFailures() {
        return rebootstrapReplayFailures;
    }

    /** {@code SHADOW_REBOOTSTRAP_MAX_CONSECUTIVE}. */
    public int rebootstrapMaxConsecutive() {
        return rebootstrapMaxConsecutive;
    }

    /** {@code SHADOW_REBOOTSTRAP_WINDOW_MS}. */
    public long rebootstrapWindowMs() {
        return rebootstrapWindowMs;
    }

    /** {@code SHADOW_REBOOTSTRAP_KEEP}. */
    public int rebootstrapKeep() {
        return rebootstrapKeep;
    }

    /** {@code SHADOW_REBOOTSTRAP_NOT_TAKEN_LOG_MS}. */
    public long rebootstrapNotTakenLogMs() {
        return rebootstrapNotTakenLogMs;
    }

    /** {@code REPLICA_ACTIVITY_CAPACITY}. */
    public int activityCapacity() {
        return activityCapacity;
    }

    /** {@code REPLICA_ACTIVITY_APPLIED_SAMPLE_MS}. */
    public long activityAppliedSampleMs() {
        return activityAppliedSampleMs;
    }

    /** This replica's archive control endpoint {@code host:port} (p1), the one a pull source list must not name. */
    public String archiveControlEndpoint() {
        return ReplicaContexts.replicaEndpoint(this, com.openexchange.cluster.ClusterPorts.ARCHIVE_CONTROL_OFFSET);
    }

    /** {@code REPLICA_LOG_STREAM_ID}. */
    public int logStreamId() {
        return logStreamId;
    }

    /** {@code REPLICA_SNAPSHOT_STREAM_IDS}. */
    public Set<Integer> snapshotStreamIds() {
        return snapshotStreamIds;
    }

    /** The streams the backup records and replicates: the log stream plus the snapshot streams. */
    public Set<Integer> clusterStreams() {
        final java.util.HashSet<Integer> all = new java.util.HashSet<>(snapshotStreamIds);
        all.add(logStreamId);
        return Set.copyOf(all);
    }

    public Set<ReplicaNegativeControl> negativeControls() {
        return off;
    }

    /** The producer slot is also the port slot: {@code R<slot>}. */
    @Override
    public String toString() {
        return "ReplicaConfig{slot=" + slot + " members=" + memberHosts + " replicaAddress=" + replicaAddress
                + " portBase=" + portBase + " stride=" + portStride + " baseDir=" + baseDir + " driverMode="
                + driverMode + " aeronDir=" + aeronDir + " source=" + sourceType + " cooldownMs=" + backupCooldownMs
                + " queryIntervalMs=" + backupQueryIntervalMs + " responseTimeoutMs=" + backupResponseTimeoutMs
                + " progressTimeoutMs=" + backupProgressTimeoutMs + " bufferMb=" + shadowBufferMb
                + " pullSources=" + pullSettings.sources()
                + (off.isEmpty() ? "" : " NEGATIVE_CONTROLS=" + off) + "}";
    }

    /** Null when valid, else the refusal text (the host's settings layer uses the same text). */
    public static String mismatchHoldRefusal(final long v) {
        return v < 0 || v > MAX_MISMATCH_HOLD_MS ? "REPLICA_MISMATCH_HOLD_MS must be 0 (hold until stopped) or 1.."
                + MAX_MISMATCH_HOLD_MS + " ms: " + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String mismatchDumpMaxMbRefusal(final long v) {
        return v < 0 || v > MAX_MISMATCH_DUMP_MAX_MB ? "REPLICA_MISMATCH_DUMP_MAX_MB must be 0.."
                + MAX_MISMATCH_DUMP_MAX_MB + ": " + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String fencePurgeWaitRefusal(final long v) {
        return v < MIN_FENCE_PURGE_WAIT_MS || v > MAX_FENCE_PURGE_WAIT_MS ? "REPLICA_FENCE_PURGE_WAIT_MS must be "
                + MIN_FENCE_PURGE_WAIT_MS + ".." + MAX_FENCE_PURGE_WAIT_MS + " ms: " + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String rebootstrapReplayFailuresRefusal(final long v) {
        return v < 0 || v > MAX_REBOOTSTRAP_REPLAY_FAILURES ? "SHADOW_REBOOTSTRAP_REPLAY_FAILURES must be 0.."
                + MAX_REBOOTSTRAP_REPLAY_FAILURES + ": " + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String rebootstrapMaxConsecutiveRefusal(final long v) {
        return v < 1 || v > MAX_REBOOTSTRAP_MAX_CONSECUTIVE ? "SHADOW_REBOOTSTRAP_MAX_CONSECUTIVE must be 1.."
                + MAX_REBOOTSTRAP_MAX_CONSECUTIVE + ": " + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String rebootstrapWindowRefusal(final long v) {
        return v < MIN_REBOOTSTRAP_WINDOW_MS || v > MAX_REBOOTSTRAP_WINDOW_MS ? "SHADOW_REBOOTSTRAP_WINDOW_MS must be "
                + MIN_REBOOTSTRAP_WINDOW_MS + ".." + MAX_REBOOTSTRAP_WINDOW_MS + " ms: " + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String rebootstrapKeepRefusal(final long v) {
        return v < 1 || v > MAX_REBOOTSTRAP_KEEP ? "SHADOW_REBOOTSTRAP_KEEP must be 1.." + MAX_REBOOTSTRAP_KEEP + ": "
                + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String rebootstrapNotTakenLogRefusal(final long v) {
        return v < MIN_REBOOTSTRAP_NOT_TAKEN_LOG_MS || v > MAX_REBOOTSTRAP_NOT_TAKEN_LOG_MS
                ? "SHADOW_REBOOTSTRAP_NOT_TAKEN_LOG_MS must be " + MIN_REBOOTSTRAP_NOT_TAKEN_LOG_MS + ".."
                + MAX_REBOOTSTRAP_NOT_TAKEN_LOG_MS + " ms: " + v : null;
    }

    /** Null when valid, else the refusal text (the host's settings layer uses the same text). */
    public static String activityCapacityRefusal(final long v) {
        return v < MIN_ACTIVITY_CAPACITY || v > MAX_ACTIVITY_CAPACITY ? "REPLICA_ACTIVITY_CAPACITY must be "
                + MIN_ACTIVITY_CAPACITY + ".." + MAX_ACTIVITY_CAPACITY + " events: " + v : null;
    }

    /** Null when valid, else the refusal text (the host's settings layer uses the same text). */
    public static String activityAppliedSampleRefusal(final long v) {
        return v < MIN_ACTIVITY_APPLIED_SAMPLE_MS || v > MAX_ACTIVITY_APPLIED_SAMPLE_MS
                ? "REPLICA_ACTIVITY_APPLIED_SAMPLE_MS must be " + MIN_ACTIVITY_APPLIED_SAMPLE_MS + ".."
                + MAX_ACTIVITY_APPLIED_SAMPLE_MS + " ms: " + v : null;
    }

    /** Null when valid, else the refusal text. */
    public static String driverDirActiveRefusal(final long v) {
        return com.openexchange.cluster.EmbeddedDriverDir.rangeRefusal("REPLICA_DRIVER_DIR_ACTIVE_MS", v);
    }

    /**
     * Null when valid, else the refusal text: each value in its range, and the unblock timeout above the liveness
     * (Aeron refuses the driver otherwise).
     */
    public static String driverClientTimeoutsRefusal(final long livenessMs, final long unblockMs) {
        if (livenessMs < MIN_DRIVER_CLIENT_LIVENESS_MS || livenessMs > MAX_DRIVER_CLIENT_LIVENESS_MS) {
            return DRIVER_CLIENT_LIVENESS_SETTING + " must be " + MIN_DRIVER_CLIENT_LIVENESS_MS + ".."
                    + MAX_DRIVER_CLIENT_LIVENESS_MS + " ms: " + livenessMs;
        }
        if (unblockMs < MIN_DRIVER_PUBLICATION_UNBLOCK_MS || unblockMs > MAX_DRIVER_PUBLICATION_UNBLOCK_MS) {
            return DRIVER_PUBLICATION_UNBLOCK_SETTING + " must be " + MIN_DRIVER_PUBLICATION_UNBLOCK_MS + ".."
                    + MAX_DRIVER_PUBLICATION_UNBLOCK_MS + " ms: " + unblockMs;
        }
        if (unblockMs <= livenessMs) {
            return DRIVER_PUBLICATION_UNBLOCK_SETTING + " " + unblockMs + " must exceed "
                    + DRIVER_CLIENT_LIVENESS_SETTING + " " + livenessMs + " (Aeron refuses the driver otherwise)";
        }
        return null;
    }

    /**
     * Null when valid, else the refusal text, checking only what is set (0 is unset): each set value in its range,
     * and when both are set the unblock timeout above the liveness.
     */
    static String driverClientTimeoutsSetRefusal(final long livenessMs, final long unblockMs) {
        if (livenessMs != 0 && unblockMs != 0) {
            return driverClientTimeoutsRefusal(livenessMs, unblockMs);
        }
        if (livenessMs != 0 && (livenessMs < MIN_DRIVER_CLIENT_LIVENESS_MS
                || livenessMs > MAX_DRIVER_CLIENT_LIVENESS_MS)) {
            return DRIVER_CLIENT_LIVENESS_SETTING + " must be " + MIN_DRIVER_CLIENT_LIVENESS_MS + ".."
                    + MAX_DRIVER_CLIENT_LIVENESS_MS + " ms: " + livenessMs;
        }
        if (unblockMs != 0 && (unblockMs < MIN_DRIVER_PUBLICATION_UNBLOCK_MS
                || unblockMs > MAX_DRIVER_PUBLICATION_UNBLOCK_MS)) {
            return DRIVER_PUBLICATION_UNBLOCK_SETTING + " must be " + MIN_DRIVER_PUBLICATION_UNBLOCK_MS + ".."
                    + MAX_DRIVER_PUBLICATION_UNBLOCK_MS + " ms: " + unblockMs;
        }
        return null;
    }

    /** Null when valid, else the refusal text. */
    public static String memberCadenceRefusal(final long v) {
        return v < 0 || v > MAX_MEMBER_CADENCE_MS ? "REPLICA_MEMBER_CADENCE_MS must be 0 (not checked) or 1.."
                + MAX_MEMBER_CADENCE_MS + " ms: " + v : null;
    }

    /**
     * How every thread of the replica idles. {@code BACKOFF} is the default; {@code SLEEP} is for small hosts: every
     * agent sleeps 1 ms when idle, nothing spins or yields.
     */
    public enum IdleMode {
        BUSY_SPIN,
        BACKOFF,
        SLEEP
    }

    public static final class Builder {
        private List<String> memberHosts = List.of();
        private int portBase = 9300;
        /** {@code CLUSTER_PORT_STRIDE}, required: 0 is a valid stride, so null is unset. */
        private Integer portStride;
        private int slot = 3;
        private String replicaAddress;
        private File baseDir;
        private int clusterId;
        private int engineId = -1;
        /** {@code TRANSPORT_DRIVER_MODE}, required. */
        private DriverMode driverMode;
        private String aeronDir;
        private long externalDriverTimeoutMs = DEFAULT_EXTERNAL_DRIVER_TIMEOUT_MS;
        private IdleMode idleMode = IdleMode.BACKOFF;
        private ClusterBackup.SourceType sourceType = ClusterBackup.SourceType.FOLLOWER;
        private CredentialsSupplier credentials;
        private CredentialsSupplier archiveCredentials;

        private com.openexchange.cluster.auth.AuthKeyTable archiveKeys;

        public Builder archiveCredentials(final CredentialsSupplier v) {
            this.archiveCredentials = java.util.Objects.requireNonNull(v);
            return this;
        }

        /**
         * The key table of the replica archive's remote readers (the host's {@code CORE_AUTH_KEYS}): required, with
         * at least one REPLICA key. There is no unauthenticated replica archive.
         */
        public Builder archiveKeys(final com.openexchange.cluster.auth.AuthKeyTable v) {
            this.archiveKeys = v;
            return this;
        }
        private long memberBackupWindowMs = DEFAULT_MEMBER_BACKUP_WINDOW_MS;
        private long backupCooldownMs = DEFAULT_BACKUP_COOLDOWN_MS;
        private long backupResponseTimeoutMs = DEFAULT_BACKUP_RESPONSE_TIMEOUT_MS;
        private long backupQueryIntervalMs = DEFAULT_BACKUP_QUERY_INTERVAL_MS;
        private long backupProgressTimeoutMs = DEFAULT_BACKUP_PROGRESS_TIMEOUT_MS;
        private long imageLivenessMs = DEFAULT_IMAGE_LIVENESS_MS;
        private String catchupRcvbuf = DEFAULT_CATCHUP_RCVBUF;
        private String catchupRcvWnd = DEFAULT_CATCHUP_RCV_WND;
        private String catchupSndbuf = DEFAULT_CATCHUP_SNDBUF;
        private com.openexchange.cluster.ConsensusChannel consensusChannel =
                com.openexchange.cluster.ConsensusChannel.parse(name -> null);
        private int driverMtu = DEFAULT_DRIVER_MTU;
        private int driverTermLength = DEFAULT_DRIVER_TERM_LENGTH;
        private long driverDirActiveMs = DEFAULT_DRIVER_DIR_ACTIVE_MS;
        /** Required with the embedded driver, range-checked in any mode once set: 0 is unset. */
        private long driverClientLivenessMs;
        private long driverPublicationUnblockMs;
        private int socketBufferLength = DEFAULT_SOCKET_BUFFER;
        private int archiveSegmentLength = DEFAULT_ARCHIVE_SEGMENT_LENGTH;
        private int shadowBufferMb = DEFAULT_SHADOW_BUFFER_MB;
        private long alignedWaitMs = DEFAULT_ALIGNED_WAIT_MS;
        private long standbyFallbackMs = DEFAULT_STANDBY_FALLBACK_MS;
        private int retrievedSetsKeep = DEFAULT_RETRIEVED_SETS_KEEP;
        private long readyMaxLagBytes = DEFAULT_READY_MAX_LAG_BYTES;
        private long readyShadowAgeMs = DEFAULT_READY_SHADOW_AGE_MS;
        private long readyStaleMs = DEFAULT_READY_STALE_MS;
        private long livenessStaleMs = DEFAULT_LIVENESS_STALE_MS;
        private long readyTimeLagMs = DEFAULT_READY_TIME_LAG_MS;
        private long attachBackoffMs = DEFAULT_ATTACH_BACKOFF_MS;
        private long bootstrapWaitMs = DEFAULT_BOOTSTRAP_WAIT_MS;
        private long verifyWaitMs = DEFAULT_VERIFY_WAIT_MS;
        private long mismatchHoldMs = DEFAULT_MISMATCH_HOLD_MS;
        private File mismatchDir;
        private int mismatchDumpMaxMb = DEFAULT_MISMATCH_DUMP_MAX_MB;
        private long fencePurgeWaitMs = DEFAULT_FENCE_PURGE_WAIT_MS;
        private long memberCadenceMs = DEFAULT_MEMBER_CADENCE_MS;
        private int logStreamId = DEFAULT_LOG_STREAM_ID;
        private Set<Integer> snapshotStreamIds = DEFAULT_SNAPSHOT_STREAM_IDS;
        private int replayStreamId = DEFAULT_REPLAY_STREAM_ID;
        private int fragmentLimit = DEFAULT_FRAGMENT_LIMIT;
        private String shadowTermLength = DEFAULT_SHADOW_TERM_LENGTH;
        private long writeConnectTimeoutMs = DEFAULT_WRITE_CONNECT_TIMEOUT_MS;
        private long writeOfferTimeoutMs = DEFAULT_WRITE_OFFER_TIMEOUT_MS;
        private long writeRecordTimeoutMs = DEFAULT_WRITE_RECORD_TIMEOUT_MS;
        private int retainN = DEFAULT_RETAIN_N;
        private ShadowFloor.Margin floorMargin = ShadowFloor.Margin.PREVIOUS_VERIFIED;
        private long deepReadPaceMs = DEFAULT_DEEP_READ_PACE_MS;
        private long scanPeriodMs = DEFAULT_SCAN_PERIOD_MS;
        private long loadTimeoutMs = DEFAULT_LOAD_TIMEOUT_MS;
        private int nodePort = -1;
        private ShadowPullSettings pullSettings = ShadowPullSettings.disabled();
        private int rebootstrapReplayFailures = DEFAULT_REBOOTSTRAP_REPLAY_FAILURES;
        private int rebootstrapMaxConsecutive = DEFAULT_REBOOTSTRAP_MAX_CONSECUTIVE;
        private long rebootstrapWindowMs = DEFAULT_REBOOTSTRAP_WINDOW_MS;
        private int rebootstrapKeep = DEFAULT_REBOOTSTRAP_KEEP;
        private long rebootstrapNotTakenLogMs = DEFAULT_REBOOTSTRAP_NOT_TAKEN_LOG_MS;
        private int activityCapacity = DEFAULT_ACTIVITY_CAPACITY;
        private long activityAppliedSampleMs = DEFAULT_ACTIVITY_APPLIED_SAMPLE_MS;
        private ReplicaFaults faults = ReplicaFaults.NONE;
        private com.openexchange.cluster.ArchiveDurability archiveDurability;
        private com.openexchange.cluster.time.ClusterTime clusterTime;
        private Set<ReplicaNegativeControl> off = EnumSet.noneOf(ReplicaNegativeControl.class);

        private Builder() {
        }

        public Builder memberHosts(final List<String> v) {
            this.memberHosts = List.copyOf(v);
            return this;
        }

        public Builder portBase(final int v) {
            this.portBase = v;
            return this;
        }

        public Builder portStride(final int v) {
            this.portStride = v;
            return this;
        }

        public Builder slot(final int v) {
            this.slot = v;
            return this;
        }

        public Builder replicaAddress(final String v) {
            this.replicaAddress = v;
            return this;
        }

        public Builder baseDir(final File v) {
            this.baseDir = v;
            return this;
        }

        public Builder clusterId(final int v) {
            this.clusterId = v;
            return this;
        }

        public Builder engineId(final int v) {
            this.engineId = v;
            return this;
        }

        public Builder driverMode(final DriverMode v) {
            this.driverMode = v;
            return this;
        }

        public Builder aeronDir(final String v) {
            this.aeronDir = v;
            return this;
        }

        public Builder externalDriverTimeoutMs(final long v) {
            this.externalDriverTimeoutMs = v;
            return this;
        }

        /** Thin setter kept for existing callers: true is {@link IdleMode#BUSY_SPIN}, false is {@link IdleMode#BACKOFF}. */
        public Builder busySpin(final boolean v) {
            return idleMode(v ? IdleMode.BUSY_SPIN : IdleMode.BACKOFF);
        }

        public Builder idleMode(final IdleMode v) {
            this.idleMode = Objects.requireNonNull(v, "idleMode");
            return this;
        }

        public Builder sourceType(final ClusterBackup.SourceType v) {
            this.sourceType = v;
            return this;
        }

        /** What the backup presents in its queries: {@code ClusterCredentials.backupSupplier()} of the REPLICA key. */
        public Builder credentials(final CredentialsSupplier v) {
            this.credentials = v;
            return this;
        }

        public Builder memberBackupWindowMs(final long v) {
            this.memberBackupWindowMs = v;
            return this;
        }

        public Builder backupCooldownMs(final long v) {
            this.backupCooldownMs = v;
            return this;
        }

        public Builder backupResponseTimeoutMs(final long v) {
            this.backupResponseTimeoutMs = v;
            return this;
        }

        public Builder backupQueryIntervalMs(final long v) {
            this.backupQueryIntervalMs = v;
            return this;
        }

        public Builder backupProgressTimeoutMs(final long v) {
            this.backupProgressTimeoutMs = v;
            return this;
        }

        public Builder imageLivenessMs(final long v) {
            this.imageLivenessMs = v;
            return this;
        }

        public Builder catchupRcvbuf(final String v) {
            this.catchupRcvbuf = v;
            return this;
        }

        public Builder catchupRcvWnd(final String v) {
            this.catchupRcvWnd = v;
            return this;
        }

        /** {@code REPLICA_CATCHUP_SNDBUF}. */
        public Builder catchupSndbuf(final String v) {
            this.catchupSndbuf = v;
            return this;
        }

        /** {@code TRANSPORT_CONSENSUS_TERM_LENGTH}, parsed by the host with {@code ConsensusChannel.parse}. */
        public Builder consensusChannel(final com.openexchange.cluster.ConsensusChannel v) {
            this.consensusChannel = v;
            return this;
        }

        /** {@code REPLICA_DRIVER_MTU} (embedded driver only). */
        public Builder driverMtu(final int v) {
            this.driverMtu = v;
            return this;
        }

        /** {@code REPLICA_DRIVER_TERM_LENGTH} (embedded driver IPC and publication terms). */
        public Builder driverTermLength(final int v) {
            this.driverTermLength = v;
            return this;
        }

        /** {@code REPLICA_DRIVER_DIR_ACTIVE_MS} (embedded driver only). */
        public Builder driverDirActiveMs(final long v) {
            this.driverDirActiveMs = v;
            return this;
        }

        /** {@code TRANSPORT_DRIVER_CLIENT_LIVENESS_MS} (embedded driver only, required there; 1000..600000;
         * a set value is range-checked in any mode). */
        public Builder driverClientLivenessMs(final long v) {
            this.driverClientLivenessMs = v;
            return this;
        }

        /**
         * {@code TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS} (embedded driver only, required there; 2000..1200000,
         * above the client liveness; a set value is range-checked in any mode).
         */
        public Builder driverPublicationUnblockMs(final long v) {
            this.driverPublicationUnblockMs = v;
            return this;
        }

        public Builder socketBufferLength(final int v) {
            this.socketBufferLength = v;
            return this;
        }

        /** Required: the profile's archive durability settings ({@code ArchiveDurability.fromEnv()}). */
        public Builder archiveDurability(final com.openexchange.cluster.ArchiveDurability v) {
            this.archiveDurability = v;
            return this;
        }

        /**
         * Required: the cluster time unit of the followed log, from
         * {@code ClusterTimeUnitSetting.fromEnv().clusterTime()}; it has no default.
         */
        public Builder clusterTime(final com.openexchange.cluster.time.ClusterTime v) {
            this.clusterTime = v;
            return this;
        }

        public Builder archiveSegmentLength(final int v) {
            this.archiveSegmentLength = v;
            return this;
        }

        public Builder shadowBufferMb(final int v) {
            this.shadowBufferMb = v;
            return this;
        }

        public Builder alignedWaitMs(final long v) {
            this.alignedWaitMs = v;
            return this;
        }

        /** {@code SHADOW_STANDBY_FALLBACK_MINUTES} in ms of CLUSTER time; 0 disables LOCAL. */
        public Builder standbyFallbackMs(final long v) {
            this.standbyFallbackMs = v;
            return this;
        }

        public Builder retrievedSetsKeep(final int v) {
            this.retrievedSetsKeep = v;
            return this;
        }

        public Builder readyMaxLagBytes(final long v) {
            this.readyMaxLagBytes = v;
            return this;
        }

        /** 0 disables the shadow-age readiness input. */
        public Builder readyShadowAgeMs(final long v) {
            this.readyShadowAgeMs = v;
            return this;
        }

        public Builder readyStaleMs(final long v) {
            this.readyStaleMs = v;
            return this;
        }

        public Builder livenessStaleMs(final long v) {
            this.livenessStaleMs = v;
            return this;
        }

        /** The time-lag readiness input; 0 disables it. */
        public Builder readyTimeLagMs(final long v) {
            this.readyTimeLagMs = v;
            return this;
        }

        public Builder attachBackoffMs(final long v) {
            this.attachBackoffMs = v;
            return this;
        }

        public Builder bootstrapWaitMs(final long v) {
            this.bootstrapWaitMs = v;
            return this;
        }

        public Builder verifyWaitMs(final long v) {
            this.verifyWaitMs = v;
            return this;
        }

        public Builder mismatchHoldMs(final long v) {
            this.mismatchHoldMs = v;
            return this;
        }

        /** Null keeps the default {@code BASE_DIR/mismatch}. */
        public Builder mismatchDir(final File v) {
            this.mismatchDir = v;
            return this;
        }

        public Builder mismatchDumpMaxMb(final int v) {
            this.mismatchDumpMaxMb = v;
            return this;
        }

        public Builder fencePurgeWaitMs(final long v) {
            this.fencePurgeWaitMs = v;
            return this;
        }

        public Builder memberCadenceMs(final long v) {
            this.memberCadenceMs = v;
            return this;
        }

        public Builder logStreamId(final int v) {
            this.logStreamId = v;
            return this;
        }

        public Builder snapshotStreamIds(final Set<Integer> v) {
            this.snapshotStreamIds = Objects.requireNonNull(v, "REPLICA_SNAPSHOT_STREAM_IDS");
            return this;
        }

        public Builder replayStreamId(final int v) {
            this.replayStreamId = v;
            return this;
        }

        public Builder fragmentLimit(final int v) {
            this.fragmentLimit = v;
            return this;
        }

        public Builder shadowTermLength(final String v) {
            this.shadowTermLength = v;
            return this;
        }

        public Builder writeConnectTimeoutMs(final long v) {
            this.writeConnectTimeoutMs = v;
            return this;
        }

        public Builder writeOfferTimeoutMs(final long v) {
            this.writeOfferTimeoutMs = v;
            return this;
        }

        public Builder writeRecordTimeoutMs(final long v) {
            this.writeRecordTimeoutMs = v;
            return this;
        }

        public Builder retainN(final int v) {
            this.retainN = v;
            return this;
        }

        public Builder floorMargin(final ShadowFloor.Margin v) {
            this.floorMargin = v;
            return this;
        }

        public Builder deepReadPaceMs(final long v) {
            this.deepReadPaceMs = v;
            return this;
        }

        public Builder scanPeriodMs(final long v) {
            this.scanPeriodMs = v;
            return this;
        }

        public Builder loadTimeoutMs(final long v) {
            this.loadTimeoutMs = v;
            return this;
        }

        public Builder nodePort(final int v) {
            this.nodePort = v;
            return this;
        }

        /** The shadow puller settings ({@link ShadowPullSettings#parse}); default disabled. */
        public Builder pullSettings(final ShadowPullSettings v) {
            this.pullSettings = Objects.requireNonNull(v, "pullSettings");
            return this;
        }

        public Builder rebootstrapReplayFailures(final int v) {
            this.rebootstrapReplayFailures = v;
            return this;
        }

        public Builder rebootstrapMaxConsecutive(final int v) {
            this.rebootstrapMaxConsecutive = v;
            return this;
        }

        public Builder rebootstrapWindowMs(final long v) {
            this.rebootstrapWindowMs = v;
            return this;
        }

        public Builder rebootstrapKeep(final int v) {
            this.rebootstrapKeep = v;
            return this;
        }

        public Builder rebootstrapNotTakenLogMs(final long v) {
            this.rebootstrapNotTakenLogMs = v;
            return this;
        }

        public Builder activityCapacity(final int v) {
            this.activityCapacity = v;
            return this;
        }

        public Builder activityAppliedSampleMs(final long v) {
            this.activityAppliedSampleMs = v;
            return this;
        }

        /**
         * Test seams. Refused by {@link #build} unless {@value ReplicaFaults#PROPERTY} is
         * {@code true}: a production replica with a fault seam or a negative control is a configuration error.
         */
        public Builder testHooks(final ReplicaFaults faults, final Set<ReplicaNegativeControl> off) {
            this.faults = Objects.requireNonNull(faults, "faults");
            this.off = off.isEmpty() ? EnumSet.noneOf(ReplicaNegativeControl.class) : EnumSet.copyOf(off);
            return this;
        }

        public ReplicaConfig build() {
            if (memberHosts.isEmpty()) {
                throw refused("CLUSTER_ADDRESSES", "is required (one host per member)");
            }
            if (replicaAddress == null || replicaAddress.isBlank()) {
                throw refused("CLUSTER_REPLICA_ADDRESS", "is required");
            }
            Objects.requireNonNull(baseDir, "BASE_DIR");
            Objects.requireNonNull(aeronDir, "AERON_DIR");
            if (driverMode == null) {
                throw refused("TRANSPORT_DRIVER_MODE", "is required (EMBEDDED or EXTERNAL); it has no default");
            }
            Objects.requireNonNull(sourceType, "REPLICA_BACKUP_SOURCE");
            Objects.requireNonNull(floorMargin, "SHADOW_FLOOR_MARGIN");
            if (credentials == null) {
                throw refused("CORE_AUTH_CREDENTIAL", "is required (a REPLICA credential)");
            }
            if (archiveCredentials == null) {
                throw refused("archiveCredentials", "is required for archive authentication");
            }
            final String keysRefusal = archiveKeysRefusal(archiveKeys);
            if (keysRefusal != null) {
                throw new IllegalArgumentException(keysRefusal);
            }
            if (engineId <= 0) {
                throw refused("engineId", "must be > 0: " + engineId);
            }
            if (portStride == null) {
                throw refused("CLUSTER_PORT_STRIDE", "is required: 0 when each member has its own host, the"
                        + " co-located stride otherwise; it has no default");
            }
            if (slot < 0 || clusterId < 0 || portBase <= 0 || portStride < 0) {
                throw refused("CLUSTER_REPLICA_SLOT/CLUSTER_PORT_BASE/CLUSTER_PORT_STRIDE",
                        "out of range: slot=" + slot + " base=" + portBase + " stride=" + portStride);
            }
            if (sourceType == ClusterBackup.SourceType.FOLLOWER && memberHosts.size() < 2) {
                // LogSourceValidator(FOLLOWER) excludes the sole member and PublicationGroup spins
                throw refused("REPLICA_BACKUP_SOURCE", "=FOLLOWER needs >= 2 members; use ANY");
            }
            if (nodePort < 1 || nodePort > 65535) {
                throw refused("CORE_NODE_PORT", "out of range [1,65535]: " + nodePort);
            }
            if (shadowBufferMb < 16 || shadowBufferMb > MAX_SHADOW_BUFFER_MB) {
                throw refused("REPLICA_SHADOW_BUFFER_MB", "=" + shadowBufferMb + " out of range [16,"
                        + MAX_SHADOW_BUFFER_MB + "] (H14: one image buffer is int-sized)");
            }
            if (retrievedSetsKeep < 1) {
                throw refused("REPLICA_RETRIEVED_SETS_KEEP", "must be >= 1: " + retrievedSetsKeep);
            }
            if (attachBackoffMs < 1 || attachBackoffMs > MAX_ATTACH_BACKOFF_MS) {
                throw refused("REPLICA_ATTACH_BACKOFF_MS", "out of range [1," + MAX_ATTACH_BACKOFF_MS + "]: "
                        + attachBackoffMs);
            }
            if (livenessStaleMs < readyStaleMs) {
                throw refused("REPLICA_LIVENESS_STALE_MS", "must be >= REPLICA_READY_STALE_MS");
            }
            positive("TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS", externalDriverTimeoutMs);
            positive("REPLICA_MEMBER_BACKUP_WINDOW_MS", memberBackupWindowMs);
            positive("REPLICA_BACKUP_COOLDOWN_MS", backupCooldownMs);
            positive("REPLICA_BACKUP_RESPONSE_TIMEOUT_MS", backupResponseTimeoutMs);
            positive("REPLICA_BACKUP_QUERY_INTERVAL_MS", backupQueryIntervalMs);
            positive("REPLICA_BACKUP_PROGRESS_TIMEOUT_MS", backupProgressTimeoutMs);
            positive("REPLICA_IMAGE_LIVENESS_MS", imageLivenessMs);
            positive("REPLICA_ALIGNED_WAIT_MS", alignedWaitMs);
            positive("REPLICA_READY_MAX_LAG_BYTES", readyMaxLagBytes);
            positive("REPLICA_READY_STALE_MS", readyStaleMs);
            positive("REPLICA_BOOTSTRAP_WAIT_MS", bootstrapWaitMs);
            positive("REPLICA_VERIFY_WAIT_MS", verifyWaitMs);
            final String cycle = verifyWaitShorterThanOneBackupCycle(verifyWaitMs, backupQueryIntervalMs,
                    backupCooldownMs);
            if (cycle != null) {
                throw new IllegalArgumentException(cycle);
            }
            final String hold = mismatchHoldRefusal(mismatchHoldMs);
            if (hold != null) {
                throw new IllegalArgumentException(hold);
            }
            final String dump = mismatchDumpMaxMbRefusal(mismatchDumpMaxMb);
            if (dump != null) {
                throw new IllegalArgumentException(dump);
            }
            final String purgeWait = fencePurgeWaitRefusal(fencePurgeWaitMs);
            if (purgeWait != null) {
                throw new IllegalArgumentException(purgeWait);
            }
            final String cadence = memberCadenceRefusal(memberCadenceMs);
            if (cadence != null) {
                throw new IllegalArgumentException(cadence);
            }
            final String age = readyShadowAgeBelowCadence(readyShadowAgeMs, memberCadenceMs, verifyWaitMs);
            if (age != null) {
                throw new IllegalArgumentException(age);
            }
            for (final String r : new String[] {rebootstrapReplayFailuresRefusal(rebootstrapReplayFailures),
                rebootstrapMaxConsecutiveRefusal(rebootstrapMaxConsecutive), rebootstrapWindowRefusal(rebootstrapWindowMs),
                rebootstrapKeepRefusal(rebootstrapKeep), rebootstrapNotTakenLogRefusal(rebootstrapNotTakenLogMs),
                activityCapacityRefusal(activityCapacity), activityAppliedSampleRefusal(activityAppliedSampleMs)}) {
                if (r != null) {
                    throw new IllegalArgumentException(r);
                }
            }
            Objects.requireNonNull(pullSettings, "SHADOW_PULL_SOURCES");
            final String own = replicaAddress + ":" + com.openexchange.cluster.ClusterPorts.port(slot, portBase,
                    com.openexchange.cluster.ClusterPorts.ARCHIVE_CONTROL_OFFSET, portStride);
            for (final ShadowPullSettings.Endpoint e : pullSettings.sources()) {
                if (e.text().equals(own)) {
                    throw new IllegalArgumentException(ShadowPullSettings.SOURCES
                            + " lists this node's own archive endpoint " + own);
                }
            }
            positive("REPLICA_LOG_STREAM_ID", logStreamId);
            if (snapshotStreamIds.isEmpty()) {
                throw refused("REPLICA_SNAPSHOT_STREAM_IDS", "must name at least one stream");
            }
            for (final int id : snapshotStreamIds) {
                positive("REPLICA_SNAPSHOT_STREAM_IDS", id);
            }
            if (snapshotStreamIds.contains(logStreamId)) {
                throw refused("REPLICA_SNAPSHOT_STREAM_IDS", "names the log stream " + logStreamId);
            }
            // never one of the replica's own streams (orphan detection would purge from them)
            refuseOwnStream("REPLICA_LOG_STREAM_ID", logStreamId, replayStreamId);
            for (final int id : new java.util.TreeSet<>(snapshotStreamIds)) {
                refuseOwnStream("REPLICA_SNAPSHOT_STREAM_IDS", id, replayStreamId);
            }
            positive("SHADOW_WRITE_CONNECT_TIMEOUT_MS", writeConnectTimeoutMs);
            positive("SHADOW_WRITE_OFFER_TIMEOUT_MS", writeOfferTimeoutMs);
            positive("SHADOW_WRITE_RECORD_TIMEOUT_MS", writeRecordTimeoutMs);
            positive("SHADOW_SCAN_PERIOD_MS", scanPeriodMs);
            positive("SHADOW_LOAD_TIMEOUT_MS", loadTimeoutMs);
            positive("fragmentLimit", fragmentLimit);
            positive("socketBufferLength", socketBufferLength);
            positive("REPLICA_DRIVER_MTU", driverMtu);
            positive("REPLICA_DRIVER_TERM_LENGTH", driverTermLength);
            final String dirActive = driverDirActiveRefusal(driverDirActiveMs);
            if (dirActive != null) {
                throw new IllegalArgumentException(dirActive);
            }
            if (driverMode == DriverMode.EMBEDDED) {
                if (driverClientLivenessMs == 0) {
                    throw new IllegalArgumentException(DRIVER_CLIENT_LIVENESS_SETTING + " is required with the embedded"
                            + " driver (" + MIN_DRIVER_CLIENT_LIVENESS_MS + ".." + MAX_DRIVER_CLIENT_LIVENESS_MS
                            + " ms)");
                }
                if (driverPublicationUnblockMs == 0) {
                    throw new IllegalArgumentException(DRIVER_PUBLICATION_UNBLOCK_SETTING + " is required with the"
                            + " embedded driver (" + MIN_DRIVER_PUBLICATION_UNBLOCK_MS + ".."
                            + MAX_DRIVER_PUBLICATION_UNBLOCK_MS + " ms, above the client liveness)");
                }
            }
            // a set value is checked in any mode: a set-but-invalid timeout is refused even where it is not used
            final String clientTimeouts = driverClientTimeoutsSetRefusal(driverClientLivenessMs,
                    driverPublicationUnblockMs);
            if (clientTimeouts != null) {
                throw new IllegalArgumentException(clientTimeouts);
            }
            Objects.requireNonNull(catchupSndbuf, "REPLICA_CATCHUP_SNDBUF");
            Objects.requireNonNull(consensusChannel, com.openexchange.cluster.ConsensusChannel.SETTING);
            positive("archiveSegmentLength", archiveSegmentLength);
            if (archiveDurability == null) {
                throw refused(com.openexchange.cluster.ArchiveDurability.FILE_SYNC_LEVEL_ENV, "and the other archive"
                        + " durability settings are required (archiveDurability); they have no default");
            }
            if (clusterTime == null) {
                throw refused(com.openexchange.cluster.time.ClusterTimeUnitSetting.ENV, "is required (clusterTime);"
                        + " it has no default");
            }
            nonNegative("SHADOW_STANDBY_FALLBACK_MINUTES", standbyFallbackMs);
            nonNegative("REPLICA_READY_SHADOW_AGE_MS", readyShadowAgeMs);
            nonNegative("REPLICA_READY_TIME_LAG_MS", readyTimeLagMs);
            nonNegative("SHADOW_DEEP_READ_PACE_MS", deepReadPaceMs);
            if ((faults != ReplicaFaults.NONE || !off.isEmpty()) && !ReplicaFaults.allowed()) {
                throw new IllegalArgumentException("replica test hooks need -D" + ReplicaFaults.PROPERTY + "=true: a"
                        + " production replica with a fault seam or a negative control is a configuration error");
            }
            return new ReplicaConfig(this);
        }

        /**
         * Null when the replica archive can admit the members, else the refusal text naming the setting: the table is
         * required, and it must hold a REPLICA key (what a member presents when it pulls a shadow or lists).
         */
        static String archiveKeysRefusal(final com.openexchange.cluster.auth.AuthKeyTable keys) {
            if (keys == null) {
                return "CORE_AUTH_KEYS is required: the replica archive admits a remote session only with a proof of a"
                        + " REPLICA key of the table";
            }
            final String setting = keys.policy().keysEnv();
            if (keys.size() == 0) {
                return setting + " is required: it is empty, and the replica archive admits a remote session only with"
                        + " a proof of a REPLICA key of the table";
            }
            if (!keys.hasClass(com.openexchange.cluster.auth.ClusterSessionClass.REPLICA)) {
                return setting + " has no REPLICA key: the replica archive admits only REPLICA readers (the members"
                        + " pulling shadows)";
            }
            return null;
        }

        private static IllegalArgumentException refused(final String setting, final String why) {
            return new IllegalArgumentException(setting + (why.startsWith("=") ? "" : " ") + why);
        }

        /**
         * {@code id} names one of the replica's own streams: the shadow alias stream, the shadow replay stream or
         * the follower's replay stream (its setting's value).
         */
        private static void refuseOwnStream(final String setting, final int id, final int followerReplay) {
            final String own;
            if (id == com.openexchange.cluster.shadow.ShadowAlias.STREAM_ID) {
                own = "shadow alias";
            } else if (id == com.openexchange.cluster.shadow.ShadowAlias.REPLAY_STREAM_ID) {
                own = "shadow replay";
            } else if (id == followerReplay) {
                own = "follower replay";
            } else {
                return;
            }
            throw refused(setting, "names " + id + ", the replica's own " + own + " stream");
        }

        private static void positive(final String setting, final long v) {
            if (v <= 0) {
                throw refused(setting, "must be > 0: " + v);
            }
        }

        private static void nonNegative(final String setting, final long v) {
            if (v < 0) {
                throw refused(setting, "must be >= 0: " + v);
            }
        }
    }
}
