// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ShadowHeader;
import com.openexchange.cluster.shadow.ShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowIdentitySource;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.shadow.ShadowSelfCheck;
import com.openexchange.cluster.testkit.HashChainEngine;
import com.openexchange.cluster.testkit.ShadowRestoreRunner;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterBackup;
import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.VersionValidator;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import io.aeron.security.Authenticator;
import io.aeron.security.CredentialsSupplier;
import io.aeron.security.SessionProxy;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A kit-level smoke run of {@link ReplicaProcess} in EMBEDDED mode against a real one-member
 * cluster (UDP archive control, source ANY), with {@link HashChainEngine} as the engine. It drives the real
 * {@code ClusterBackup} recording, the follower's attach, the SNAPSHOT (flags 0) and STANDBY_SNAPSHOT (flags 1) toggles
 * into ALIGNED and STANDBY shadows, housekeeping's VERIFIED verdicts, and a restart that restores from the newest
 * local shadow. The engine-specific cases are the core tests'.
 */
public class ReplicaProcessSmokeTest {

    private File dir;
    private ClusteredMediaDriver memberDriver;
    private ClusteredServiceContainer memberContainer;
    private AeronCluster client;
    private ReplicaProcess replica;
    private final List<String> fatals = new CopyOnWriteArrayList<>();
    private final List<String> holds = new CopyOnWriteArrayList<>();
    /** The member writes snapshots whose bytes differ from its state (sealed again, the same genesis). */
    private static volatile boolean forgeSnapshots;
    /** The replica serializes images whose bytes differ from its state (sealed again). */
    private static volatile boolean forgeReplica;
    /** The replica applies no frame until this wall time (ms). */
    private volatile long holdApplyUntilMs;
    private int retrievedSetsKeep = 2;
    private int base;
    /**
     * The member archive admits only the credentials of {@code ArchiveCredentialsRig} (owner, REPLICA), and the
     * consensus module judges sessions with the kit authenticator over the same keys, REPLICA allowed BackupQuery only.
     */
    private boolean protectedMember;
    /** The protected member's consensus-module authenticator, once Aeron created it. */
    private volatile com.openexchange.cluster.auth.ClusterAuthenticator memberAuthenticator;
    /** What the replica presents in its backup queries to the consensus module (accepts all unless protected). */
    private CredentialsSupplier backupCredentials;
    /** What the replica presents to the member archive. */
    private CredentialsSupplier replicaCredentials = new CredentialsSupplier() {
        @Override
        public byte[] encodedCredentials() {
            return "replica".getBytes(StandardCharsets.US_ASCII);
        }

        @Override
        public byte[] onChallenge(final byte[] encodedChallenge) {
            return new byte[0];
        }
    };

    /** Runs once the replica follows, before its first image. */
    private Runnable followed = () -> { };

    @Before
    public void setUp() throws IOException {
        System.setProperty(ReplicaFaults.PROPERTY, "true");
        forgeSnapshots = false;
        forgeReplica = false;
        dir = Files.createTempDirectory("replica-smoke").toFile();
        base = freeBase();
    }

    @After
    public void tearDown() {
        System.clearProperty(ReplicaFaults.PROPERTY);
        holdApplyUntilMs = 0;
        CloseHelper.quietCloseAll(client, replica, memberContainer, memberDriver);
        IoUtil.delete(dir, true);
    }

    /** A port base whose member-0 and slot-3 ports (stride 100) are free right now. */
    static int freeBase() {
        for (int attempt = 0; attempt < 50; attempt++) {
            // below the ephemeral range, as com.openexchange.cluster.TestPorts explains
            final int top = com.openexchange.cluster.TestPorts.ephemeralLow() - 400;
            final int b = 20_000 + (int)(Math.random() * (top - 20_000)) / 10 * 10;
            if (udpFree(b + 1, 6) && udpFree(b + 301, 5)) {
                return b;
            }
        }
        throw new IllegalStateException("no free port base");
    }

    static boolean udpFree(final int from, final int n) {
        for (int p = from; p < from + n; p++) {
            try (DatagramSocket ignored = new DatagramSocket(p)) {
                // free
            } catch (final IOException taken) {
                return false;
            }
        }
        return true;
    }

    public static int freeTcp() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    // ------------------------------------------------------------------------------------------------ member

    /**
     * The member: the same {@link HashChainEngine} the replica applies, fed from the service callbacks with
     * {@code cluster.logPosition()} (the frame end), its image written in {@code onTakeSnapshot}, so the replica's
     * alignment compare sees the member snapshot it would see on a real engine.
     */
    public static final class MirrorService implements ClusteredService {
        public final HashChainEngine hash = new HashChainEngine();
        final EnvelopedEngine engine = new EnvelopedEngine(hash);
        private Cluster cluster;

        @Override
        public void onStart(final Cluster cluster, final Image snapshotImage) {
            this.cluster = cluster;
            if (snapshotImage != null) {
                throw new IllegalStateException("the smoke member never restarts from a snapshot");
            }
            engine.genesis();
        }

        @Override
        public void onSessionOpen(final ClientSession session, final long timestamp) {
            engine.onSessionOpen(session.id(), cluster.logPosition(), timestamp, session.encodedPrincipal());
        }

        @Override
        public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason closeReason) {
            engine.onSessionClose(session.id(), cluster.logPosition(), timestamp, closeReason);
        }

        @Override
        public void onSessionMessage(final ClientSession session, final long timestamp, final DirectBuffer buffer,
                                     final int offset, final int length, final Header header) {
            engine.onSessionMessage(session.id(), cluster.logPosition(), timestamp, buffer, offset, length);
        }

        @Override
        public void onTimerEvent(final long correlationId, final long timestamp) {
            engine.onTimerEvent(correlationId, cluster.logPosition(), timestamp);
        }

        @Override
        public void onTakeSnapshot(final ExclusivePublication snapshotPublication) {
            final UnsafeBuffer image = new UnsafeBuffer(new byte[ENVELOPED_IMAGE_LENGTH]);
            final int n = engine.serialize(image);
            if (forgeSnapshots) {
                forge(image, n);
            }
            while (snapshotPublication.offer(image, 0, n) < 0) {
                Thread.onSpinWait();
            }
        }

        @Override
        public void onRoleChange(final Cluster.Role newRole) {
        }

        @Override
        public void onTerminate(final Cluster cluster) {
        }
    }

    /** Flips the last payload byte of a sealed image and seals it again. */
    private static void forge(final org.agrona.MutableDirectBuffer image, final int length) {
        final int payload = length - com.openexchange.cluster.SnapshotEnvelope.envelopedLength(0);
        final int at = com.openexchange.cluster.SnapshotEnvelope.payloadOffset() + payload - 1;
        image.putByte(at, (byte)(image.getByte(at) ^ 1));
        new com.openexchange.cluster.SnapshotEnvelope().seal(image, payload);
    }

    static final class AcceptAll implements Authenticator {
        @Override
        public void onConnectRequest(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        }

        @Override
        public void onChallengeResponse(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        }

        @Override
        public void onConnectedSession(final SessionProxy sessionProxy, final long nowMs) {
            sessionProxy.authenticate(new byte[0]);
        }

        @Override
        public void onChallengedSession(final SessionProxy sessionProxy, final long nowMs) {
        }
    }

    private String ep(final int offset) {
        return "localhost:" + (base + offset);
    }

    private void startMember() {
        final String aeronDir = new File(dir, "member-driver").getAbsolutePath();
        final AeronArchive.Context archiveClient = new AeronArchive.Context()
                .controlRequestChannel("aeron:ipc")
                .controlResponseChannel("aeron:ipc")
                .aeronDirectoryName(aeronDir);
        if (protectedMember) {
            archiveClient.credentialsSupplier(com.openexchange.cluster.ArchiveCredentialsRig.OWNER.archiveSupplier());
        }
        memberDriver = ClusteredMediaDriver.launch(
                new MediaDriver.Context()
                        .aeronDirectoryName(aeronDir)
                        .threadingMode(ThreadingMode.SHARED)
                        .sharedIdleStrategy(new BackoffIdleStrategy())
                        .dirDeleteOnStart(true)
                        .dirDeleteOnShutdown(true),
                new Archive.Context()
                        .authenticatorSupplier(protectedMember
                                ? com.openexchange.cluster.ArchiveCredentialsRig.authenticator()
                                : Archive.Configuration.authenticatorSupplier())
                        .aeronDirectoryName(aeronDir)
                        .archiveDir(new File(dir, "member-archive"))
                        .controlChannel("aeron:udp?endpoint=" + ep(1))
                        .localControlChannel("aeron:ipc")
                        .archiveClientContext(new AeronArchive.Context().controlResponseChannel("aeron:ipc"))
                        .replicationChannel("aeron:udp?endpoint=localhost:0")
                        .recordingEventsEnabled(false)
                        .threadingMode(ArchiveThreadingMode.SHARED),
                new ConsensusModule.Context()
                        .aeronDirectoryName(aeronDir)
                        .clusterMemberId(0)
                        .clusterMembers("0," + ep(2) + "," + ep(3) + "," + ep(4) + "," + ep(5) + "," + ep(1))
                        .clusterDir(new File(dir, "member-cluster"))
                        .archiveContext(archiveClient.clone())
                        .logChannel("aeron:ipc?term-length=256k")
                        .ingressChannel("aeron:udp")
                        .replicationChannel("aeron:udp?endpoint=localhost:0")
                        .serviceCount(1)
                        .idleStrategySupplier(BackoffIdleStrategy::new)
                        .authenticatorSupplier(protectedMember ? () -> memberAuthenticator =
                                com.openexchange.cluster.auth.ClusterAuthenticator.forSessions(
                                        com.openexchange.cluster.ArchiveCredentialsRig.keys(),
                                        com.openexchange.cluster.auth.ClusterAuthenticator.DEFAULT_MAX_PENDING,
                                        () -> com.openexchange.cluster.auth.ClusterAuthenticator
                                                .DEFAULT_BACKUP_REQUEST_WINDOW_MS)
                                : AcceptAll::new)
                        .authorisationServiceSupplier(protectedMember
                                ? () -> com.openexchange.cluster.auth.ClassAuthorisationService.builder()
                                        .allow(com.openexchange.cluster.auth.ClusterSessionClass.REPLICA,
                                                com.openexchange.cluster.auth.ClassAuthorisationService
                                                        .CLUSTER_PROTOCOL_ID,
                                                com.openexchange.cluster.auth.ClassAuthorisationService.BACKUP_QUERY)
                                        .build()
                                : ConsensusModule.Configuration.authorisationServiceSupplier())
                        // An ALIGNED shadow now waits for the backup to retrieve the member snapshot
                        // (a query interval), longer than a 10 s session timeout of the unpolled test client
                        .sessionTimeoutNs(TimeUnit.SECONDS.toNanos(300))
                        .electionTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                        .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                        .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                        .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                        .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                        .errorHandler(Throwable::printStackTrace));
        memberContainer = ClusteredServiceContainer.launch(new ClusteredServiceContainer.Context()
                .aeronDirectoryName(aeronDir)
                .archiveContext(archiveClient.clone())
                .clusterDir(new File(dir, "member-cluster"))
                .clusteredService(new MirrorService())
                .serviceId(0)
                .idleStrategySupplier(BackoffIdleStrategy::new)
                .errorHandler(Throwable::printStackTrace));
        client = AeronCluster.connect(new AeronCluster.Context()
                .aeronDirectoryName(aeronDir)
                .ingressChannel("aeron:udp")
                .ingressEndpoints("0=" + ep(2))
                .egressChannel("aeron:udp?endpoint=localhost:0")
                .credentialsSupplier(protectedMember ? com.openexchange.cluster.auth.ClusterCredentials.fromSpec(
                        com.openexchange.cluster.ArchiveCredentialsRig.GATEWAY_SPEC).sessionSupplier()
                        : new io.aeron.security.NullCredentialsSupplier())
                .egressListener(new EgressListener() {
                    @Override
                    public void onMessage(final long clusterSessionId, final long timestamp,
                                          final DirectBuffer buffer, final int offset, final int length,
                                          final Header header) {
                    }
                })
                .messageTimeoutNs(TimeUnit.SECONDS.toNanos(10)));
    }

    private void send(final int n) {
        final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(64);
        for (int i = 0; i < n; i++) {
            final int length = buffer.putStringWithoutLengthAscii(0, "msg-" + i);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (client.offer(buffer, 0, length) < 0) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("ingress offer timed out");
                }
                client.pollEgress();
                Thread.yield();
            }
        }
    }

    private void toggle(final ClusterControl.ToggleState state) {
        final AtomicCounter t = ClusterControl.findControlToggle(client.context().aeron().countersReader(), 0);
        await("control toggle " + state, () -> state.toggle(t), 10_000);
    }

    // ------------------------------------------------------------------------------------------------ replica

    /** The hash-chain image inside the snapshot envelope (what the member writes and the replica serializes). */
    static final int ENVELOPED_IMAGE_LENGTH = com.openexchange.cluster.SnapshotEnvelope.envelopedLength(
            HashChainEngine.IMAGE_LENGTH);

    public static class Binding implements ReplicaEngine {
        public final HashChainEngine hash = new HashChainEngine();
        final EnvelopedEngine engine = new EnvelopedEngine(hash);

        @Override
        public int engineId() {
            return HashChainEngine.ENGINE_ID;
        }

        @Override
        public com.openexchange.cluster.BuildInfo build() {
            return new com.openexchange.cluster.BuildInfo("9.9.9-smoke", "abc1234");
        }

        @Override
        public ShadowEngine engine() {
            return (ShadowEngine)java.lang.reflect.Proxy.newProxyInstance(ShadowEngine.class.getClassLoader(),
                    new Class<?>[] {ShadowEngine.class}, (proxy, method, args) -> {
                        try {
                            final Object result = method.invoke(engine, args);
                            if (forgeReplica && method.getName().equals("serialize")) {
                                forge((org.agrona.MutableDirectBuffer)args[0], (Integer)result);
                            }
                            return result;
                        } catch (final java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        }

        @Override
        public ShadowIdentitySource identity() {
            return new ShadowIdentitySource() {
                @Override
                public long genesisId() {
                    return 0x5eedL;
                }

                @Override
                public boolean journalEnabled() {
                    return false;
                }

                @Override
                public long journalSeq() {
                    return 0;
                }

                @Override
                public int payloadLayoutHint() {
                    return 0;
                }
            };
        }

        @Override
        public ShadowSelfCheck selfCheck() {
            return (payload, length) -> {
                final EnvelopedEngine scratch = new EnvelopedEngine(new HashChainEngine());
                scratch.restore(payload, length);
                final UnsafeBuffer again = new UnsafeBuffer(new byte[ENVELOPED_IMAGE_LENGTH]);
                final int n = scratch.serialize(again);
                if (n != length) {
                    return false;
                }
                for (int i = 0; i < n; i++) {
                    if (again.getByte(i) != payload.getByte(i)) {
                        return false;
                    }
                }
                return true;
            };
        }

        @Override
        public int appVersion() {
            return ShadowRestoreRunner.DEFAULT_APP_VERSION;
        }

        @Override
        public VersionValidator validator() {
            return ShadowRestoreRunner.DEFAULT_VALIDATOR;
        }

        /** The hash-chain engine carries no genesis in its image: every image is of the one test genesis. */
        @Override
        public long imageGenesisId(final DirectBuffer image, final int length) {
            return 0x5eedL;
        }

        @Override
        public String postRestoreWitness(final ShadowHeader header) {
            return null;
        }
    }

    private ReplicaProcess startReplica(final Binding binding) throws IOException {
        final ReplicaConfig cfg = ReplicaConfig.builder()
                .archiveDurability(new com.openexchange.cluster.ArchiveDurability(0, com.openexchange.cluster.ArchiveDurability.Verify.RECENT, 2, 1L << 30))
                .clusterTime(com.openexchange.cluster.time.ClusterTime.of(java.util.concurrent.TimeUnit.MILLISECONDS))
                .driverClientLivenessMs(com.openexchange.cluster.TestSettings.DRIVER_CLIENT_LIVENESS_MS)
                .driverPublicationUnblockMs(com.openexchange.cluster.TestSettings.DRIVER_PUBLICATION_UNBLOCK_MS)
                .memberHosts(List.of("localhost"))
                .sourceType(ClusterBackup.SourceType.ANY)
                .replicaAddress("localhost")
                .portBase(base)
                .portStride(100)
                .driverMode(ReplicaConfig.DriverMode.EMBEDDED)
                .slot(3)
                .baseDir(new File(dir, "replica"))
                .aeronDir(new File(dir, "replica-driver").getAbsolutePath())
                .engineId(HashChainEngine.ENGINE_ID)
                .nodePort(freeTcp())
                .archiveCredentials(replicaCredentials)
                .archiveKeys(com.openexchange.cluster.ArchiveCredentialsRig.keys())
                .credentials(backupCredentials == null ? replicaCredentials : backupCredentials)
                .backupCooldownMs(2_000)
                .backupQueryIntervalMs(12_000)
                .shadowBufferMb(16)
                .shadowTermLength("64k")
                .scanPeriodMs(200)
                .deepReadPaceMs(0)
                .readyShadowAgeMs(0)
                .standbyFallbackMs(0)
                .archiveSegmentLength(1024 * 1024)
                .retrievedSetsKeep(retrievedSetsKeep)
                .testHooks(new ReplicaFaults() {
                    @Override
                    public void beforeFrame(final com.openexchange.cluster.log.FrameKind kind, final long position) {
                        while (System.currentTimeMillis() < holdApplyUntilMs) {
                            java.util.concurrent.locks.LockSupport.parkNanos(5_000_000L);
                        }
                    }
                }, java.util.EnumSet.noneOf(ReplicaNegativeControl.class))
                .build();
        return ReplicaProcess.launch(cfg, binding, new ReplicaProcess.Host() {
            @Override
            public void fatal(final String reason) {
                fatals.add(reason);
                System.err.println("SMOKE host.fatal: " + reason);
            }

            @Override
            public void hold(final String reason) {
                holds.add(reason);
            }

            @Override
            public void onError(final Throwable t, final boolean externalDriver) {
            }

            @Override
            public void awaitExternalDriver(final String aeronDir, final long timeoutMs) {
                throw new IllegalStateException("embedded test");
            }
        }, null);
    }

    static void await(final String what, final BooleanSupplier condition, final long timeoutMs) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out after " + timeoutMs + " ms waiting for " + what);
            }
            try {
                Thread.sleep(20);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    private static List<Long> verified(final ReplicaProcess r) {
        final ShadowHousekeeping hk = r.housekeeping().housekeeping();
        final List<Long> out = new ArrayList<>();
        if (hk != null && hk.scan() != null) {
            for (final LogicalShadow v : hk.scan().verified()) {
                out.add(v.logPosition());
            }
        }
        return out;
    }

    /**
     * {@code GET /activity} names every step of the run so far, newest first, with the state; {@code /metrics} counts
     * the events and quotes every label value.
     */
    static void assertActivity(final ReplicaProcess replica, final long aligned, final long standby) throws IOException {
        final com.openexchange.cluster.NodeEndpointProbeTest.Response r =
                com.openexchange.cluster.NodeEndpointProbeTest.get(replica.endpoint().port(), "/activity?limit=1024");
        assertEquals(r.body(), 200, r.status());
        final String b = r.body();
        for (final String kind : new String[] {"PROCESS_STARTED", "LOG_RECORDING_FOUND", "GENESIS_START",
            "FOLLOW_STARTED", "VERIFIED", "MEMBER_SNAPSHOT_NAMED", "MEMBER_SNAPSHOT_RETRIEVED", "SHADOW_TRIGGER",
            "SHADOW_SERIALIZED", "ORACLE_MATCH", "SHADOW_WRITE_STARTED", "SHADOW_WRITE_DONE"}) {
            assertTrue(kind + " missing: " + b, b.contains("\"kind\":\"" + kind + "\""));
        }
        final ReplicaActivity.Event done = replica.activity().page(0, 1_024).events().stream()
                .filter(e -> e.kind() == ReplicaActivity.Kind.SHADOW_WRITE_DONE && e.shadow() == ShadowKind.ALIGNED)
                .findFirst().orElseThrow();
        assertEquals(aligned, done.position());
        assertTrue("size and duration: " + done, done.bytes() > 0 && done.durationUs() >= 0);
        assertTrue(b, b.contains("\"oracle\":{\"state\":\"VERIFIED\""));
        assertTrue(b, b.contains("\"STANDBY\":{\"position\":" + standby + ","));
        assertTrue(b, b.contains("\"lastVerdict\":\"EQUAL\""));
        final String m = replica.metrics().body();
        assertTrue(m, m.contains("replica_activity_events_total{kind=\"SHADOW_WRITE_DONE\"} "));
        assertTrue(m, m.contains("shadow_replica_write_bytes_last{kind=\"ALIGNED\"} " + done.bytes() + "\n"));
        final java.util.regex.Matcher unquoted = java.util.regex.Pattern.compile("\\{[a-z_]+=[^\"]").matcher(m);
        assertTrue("an unquoted label value: " + (unquoted.find() ? m.substring(Math.max(0, unquoted.start() - 40),
                unquoted.end() + 20) : ""), !unquoted.reset().find());
        assertEquals(400, com.openexchange.cluster.NodeEndpointProbeTest.get(replica.endpoint().port(),
                "/activity?limit=0").status());
    }

    /**
     * A protected member (owner and REPLICA keys only, the kit authenticator on the consensus module): the replica's
     * backup query proves its REPLICA key through the backup challenge, and the backup replays the live log and
     * retrieves the member snapshot with the same key's archive proof (the live replay on the cluster archive client,
     * the snapshot replication on its own archive's client context).
     */
    @Test(timeout = 180_000)
    public void aProtectedMemberArchiveServesTheReplicaWithItsReplicaCredential() throws IOException {
        protectedMember = true;
        replicaCredentials = com.openexchange.cluster.ArchiveCredentialsRig.PEER.archiveSupplier();
        backupCredentials = com.openexchange.cluster.ArchiveCredentialsRig.PEER.backupSupplier();
        startMember();
        send(20);
        toggle(ClusterControl.ToggleState.SNAPSHOT);
        final Binding binding = new Binding();
        replica = startReplica(binding);
        // The replayed live log is proven by what the follower applied from the backup's recording of it, not by
        // BackupEvents.liveLogPosition(): ClusterBackupAgent seeds its live-log position counter with the recording
        // position it finds at discovery and calls onLiveLogProgress only when that position rises later. On this
        // idle member the replay can be fully recorded before discovery, and then no progress event ever arrives.
        await("the live log replayed and applied, and the member snapshot retrieved", () ->
                (replica.follower().appliedPosition() > 0 && binding.hash.count() >= 20
                        && replica.events().snapshotsRetrieved() >= 1) || !fatals.isEmpty(), 90_000);
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        assertTrue("the member authenticated a backup query: " + memberAuthenticator.acceptedCount(),
                memberAuthenticator.acceptedCount() - clientSessions() >= 1);
        assertEquals("no query was refused: " + replica.events().authRejected(), 0, replica.events().authRejected());
        System.out.println("GREEN replica: protected member archive, applied "
                + replica.follower().appliedPosition() + " (" + binding.hash.count() + " messages, live progress "
                + replica.events().liveLogPosition() + "), " + replica.events().snapshotsRetrieved()
                + " snapshot recording(s) retrieved with the REPLICA credential");
    }

    /**
     * Another process queries the same member every three seconds with the REPLICA key's hello, takes each challenge
     * and never answers; every second one also drops its response channel. The replica still gets its answer.
     */
    @Test(timeout = 180_000)
    public void otherBackupQueriesDoNotStopTheReplica() throws Exception {
        protectedMember = true;
        replicaCredentials = com.openexchange.cluster.ArchiveCredentialsRig.PEER.archiveSupplier();
        backupCredentials = com.openexchange.cluster.ArchiveCredentialsRig.PEER.backupSupplier();
        startMember();
        send(20);
        final io.aeron.Aeron aeron = client.context().aeron();
        final java.util.concurrent.atomic.AtomicInteger challenged = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean();
        final String responseChannel = "aeron:udp?endpoint=localhost:" + com.openexchange.cluster.TestPorts.freeUdpPort();
        final Thread other = new Thread(() -> {
            final UnsafeBuffer buffer = new UnsafeBuffer(new byte[512]);
            final byte[] hello = backupCredentials.encodedCredentials();
            final List<io.aeron.Subscription> open = new java.util.ArrayList<>();
            try (io.aeron.ExclusivePublication consensus = aeron.addExclusivePublication(
                    "aeron:udp?endpoint=" + ep(3), ConsensusModule.Configuration.consensusStreamId())) {
                for (int i = 0; !stop.get(); i++) {
                    final int stream = 7_000 + i;
                    final io.aeron.Subscription responses = aeron.addSubscription(responseChannel,
                            stream);
                    open.add(responses);
                    final io.aeron.cluster.codecs.BackupQueryEncoder q =
                            new io.aeron.cluster.codecs.BackupQueryEncoder();
                    q.wrapAndApplyHeader(buffer, 0, new io.aeron.cluster.codecs.MessageHeaderEncoder())
                            .correlationId(aeron.nextCorrelationId()).responseStreamId(stream)
                            .version(AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION)
                            .responseChannel(responseChannel)
                            .putEncodedCredentials(hello, 0, hello.length);
                    final int length = io.aeron.cluster.codecs.MessageHeaderEncoder.ENCODED_LENGTH
                            + q.encodedLength();
                    while (consensus.offer(buffer, 0, length) < 0 && !stop.get()) {
                        Thread.yield();
                    }
                    final long until = System.currentTimeMillis() + 3_000;
                    while (System.currentTimeMillis() < until && !stop.get()) {
                        if (responses.poll((b, o, l, h) -> challenged.incrementAndGet(), 1) > 0 && i % 2 == 1) {
                            responses.close();
                            break;
                        }
                        Thread.yield();
                    }
                    while (System.currentTimeMillis() < until && !stop.get()) {
                        Thread.yield();
                    }
                }
            } finally {
                CloseHelper.quietCloseAll(open);
            }
        }, "other-backup-queries");
        other.start();
        try {
            await("the other process is challenged", () -> challenged.get() >= 1, 30_000);
            replica = startReplica(new Binding());
            await("a backup response", () -> replica.events().responses() >= 1 || !fatals.isEmpty(), 30_000);
        } finally {
            stop.set(true);
            other.join(10_000);
        }
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        assertEquals("only the replica proved a key", 1, memberAuthenticator.acceptedCount() - clientSessions());
    }

    /** The same member archive with the REPLICA key id and a wrong secret: no replay, no snapshot, nothing applied. */
    @Test(timeout = 180_000)
    public void aProtectedMemberArchiveRefusesAWrongReplicaCredential() throws IOException {
        protectedMember = true;
        replicaCredentials = com.openexchange.cluster.ArchiveCredentialsRig.WRONG_SECRET.archiveSupplier();
        backupCredentials = com.openexchange.cluster.ArchiveCredentialsRig.WRONG_SECRET.backupSupplier();
        startMember();
        send(20);
        toggle(ClusterControl.ToggleState.SNAPSHOT);
        replica = startReplica(new Binding());
        await("a backup cycle that failed", () -> replica.events().resets() >= 1 || !fatals.isEmpty(), 90_000);
        assertEquals("no live log replayed", -1, replica.events().liveLogPosition());
        assertEquals("no snapshot retrieved", 0, replica.events().snapshotsRetrieved());
        assertTrue("nothing applied: " + replica.follower().appliedPosition(), replica.follower().appliedPosition() <= 0);
        System.out.println("GREEN replica: a wrong secret failed closed after " + replica.events().resets()
                + " backup reset(s), fatals " + fatals);
    }

    /**
     * The static credential (the REPLICA key id and secret in clear, 38 bytes) in the backup query: the member refuses
     * every query, the backup never learns where the log is, nothing is replayed or applied. The archive proof is
     * valid, so the refusal is the consensus module's.
     */
    @Test(timeout = 180_000)
    public void aProtectedMemberRefusesTheStaticBackupCredential() throws IOException {
        protectedMember = true;
        replicaCredentials = com.openexchange.cluster.ArchiveCredentialsRig.PEER.archiveSupplier();
        backupCredentials = com.openexchange.cluster.ArchiveCredentialsRig.staticFrame(
                com.openexchange.cluster.ArchiveCredentialsRig.PEER);
        startMember();
        send(20);
        toggle(ClusterControl.ToggleState.SNAPSHOT);
        replica = startReplica(new Binding());
        await("a refused backup query", () -> replica.events().authRejected() >= 1 || !fatals.isEmpty(), 90_000);
        assertEquals("no backup response", 0, replica.events().responses());
        assertEquals("no live log replayed", -1, replica.events().liveLogPosition());
        assertEquals("no snapshot retrieved", 0, replica.events().snapshotsRetrieved());
        assertTrue("nothing applied: " + replica.follower().appliedPosition(), replica.follower().appliedPosition() <= 0);
        assertEquals("the member authenticated nothing", 0, memberAuthenticator.acceptedCount() - clientSessions());
        System.out.println("GREEN replica: the static backup credential refused " + replica.events().authRejected()
                + " time(s), fatals " + fatals);
    }

    /** The ingress client's one authenticated session (the protected member's GATEWAY key). */
    private long clientSessions() {
        return client == null ? 0 : 1;
    }

    /** The engine's own series never answer: every other series is served, and the replica applies and writes. */
    @Test(timeout = 180_000)
    public void anEngineWhoseMetricsHangCostsTheReplicaNothingElse() throws IOException {
        startMember();
        send(20);
        final java.util.concurrent.CountDownLatch never = new java.util.concurrent.CountDownLatch(1);
        final java.util.concurrent.atomic.AtomicBoolean hang = new java.util.concurrent.atomic.AtomicBoolean();
        final Binding binding = new Binding() {
            @Override
            public String metrics() {
                try {
                    if (hang.get()) {
                        never.await();
                    }
                } catch (final InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                return "smoke_messages " + hash.count() + "\n";
            }
        };
        replica = startReplica(binding);
        await("the log applied", () -> binding.hash.count() >= 20 || !fatals.isEmpty(), 90_000);
        final int port = replica.endpoint().port();
        final String before = com.openexchange.cluster.NodeEndpointProbeTest.get(port, "/metrics").body();
        assertTrue(before, before.contains("\nsmoke_messages ") && before.contains("shadow_replica_fenced 0\n"));

        final long applied = binding.hash.count();
        hang.set(true);
        toggle(ClusterControl.ToggleState.SNAPSHOT);
        send(5);
        await("applied and written while the engine's metrics hang", () -> {
            try {
                final com.openexchange.cluster.NodeEndpointProbeTest.Response m =
                        com.openexchange.cluster.NodeEndpointProbeTest.get(port, "/metrics");
                assertEquals(200, m.status());
                assertTrue(m.body(), m.body().contains("shadow_replica_applied_position "));
                assertTrue(m.body(), !m.body().contains("smoke_messages"));
                assertTrue(m.body(), !m.body().contains(ReplicaEngineMetrics.MISSED + " 0\n"));
                assertEquals(200, com.openexchange.cluster.NodeEndpointProbeTest.get(port, "/health").status());
            } catch (final IOException e) {
                throw new AssertionError(e);
            }
            return binding.hash.count() >= applied + 5 && !verified(replica).isEmpty() || !fatals.isEmpty();
        }, 90_000);
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        assertTrue("held: " + holds, holds.isEmpty());
    }

    /** The archive ends the sessions of the reader and of the writer: the log is followed on, and images are written. */
    @Test(timeout = 180_000)
    public void theReplicaOutlivesTheSessionsWithItsArchive() throws IOException {
        followed = () -> {
            final long reopened = com.openexchange.cluster.ArchiveSessions.reopenedTotal();
            for (final io.aeron.archive.client.AeronArchive a : replica.follower().archiveClients()) {
                assertTrue(a.archiveProxy().closeSession(a.controlSessionId()));
            }
            await("two new sessions", () -> com.openexchange.cluster.ArchiveSessions.reopenedTotal() - reopened == 2,
                    30_000);
        };
        followsWritesAlignedAndStandbyAndRestartsFromTheNewestShadow();
    }

    @Test(timeout = 180_000)
    public void followsWritesAlignedAndStandbyAndRestartsFromTheNewestShadow() throws IOException {
        startMember();
        send(20);
        final Binding first = new Binding();
        replica = startReplica(first);
        await("bootstrap", () -> replica.follower().bootstrapDone() || !fatals.isEmpty(), 60_000);
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        assertEquals(ReplicaReadiness.RestorePath.GENESIS, replica.readiness().restorePath());
        await("applied past the first messages", () -> replica.follower().appliedPosition() > 0
                && first.hash.count() >= 20, 60_000);
        followed.run();

        toggle(ClusterControl.ToggleState.SNAPSHOT);
        await("ALIGNED shadow", () -> replica.follower().policy().writtenTotal(ShadowKind.ALIGNED) >= 1
                || !fatals.isEmpty(), 60_000);
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        final long aligned = replica.follower().policy().lastPosition(ShadowKind.ALIGNED);
        send(5);
        toggle(ClusterControl.ToggleState.STANDBY_SNAPSHOT);
        await("STANDBY shadow", () -> replica.follower().policy().writtenTotal(ShadowKind.STANDBY) >= 1
                || !fatals.isEmpty(), 60_000);
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        final long standby = replica.follower().policy().lastPosition(ShadowKind.STANDBY);
        assertTrue("STANDBY " + standby + " after ALIGNED " + aligned, standby > aligned);
        await("both shadows VERIFIED", () -> verified(replica).contains(aligned)
                && verified(replica).contains(standby), 60_000);
        await("ready", () -> replica.readiness().probe().ready(), 30_000);
        for (final String path : new String[] {"/health", "/ready"}) {
            final com.openexchange.cluster.NodeEndpointProbeTest.Response r =
                    com.openexchange.cluster.NodeEndpointProbeTest.get(replica.endpoint().port(), path);
            assertTrue(path + " " + r.body(), r.body().startsWith(replica.readiness().probe().detail()
                    .substring(0, replica.readiness().probe().detail().indexOf(' '))));
            assertTrue(path + " carries the engine's build identity: " + r.body(),
                    r.body().endsWith(" version=9.9.9-smoke build=abc1234\n"));
        }
        assertTrue(replica.metrics().body(), replica.metrics().body().contains("shadow_replica_live_recording_alive 1"));
        assertActivity(replica, aligned, standby);
        assertEquals("no attach storm: " + replica.follower().attachAttemptsTotal(), 1,
                replica.follower().attachAttemptsTotal());
        // A local tail after the newest shadow in EVERY run. send() goes through ingress and toggle()
        // through the out-of-band control counter, so under load the STANDBY toggle can be sequenced before the five
        // messages above (one observed run: STANDBY at 2368 = ALIGNED 2272 + 96, L stop 2848 = 2368 + 5 x 96);
        // only those runs had a tail to replay at the restart. The restart path now always replays a tail.
        final long countAtStandby = first.hash.count();
        send(4);
        await("the tail applied before the restart", () -> first.hash.count() >= countAtStandby + 4, 60_000);
        final long countBefore = first.hash.count();
        final long chainBefore = first.hash.chain();
        final long appliedBefore = replica.follower().appliedPosition();
        assertTrue("a tail after the newest shadow (applied " + appliedBefore + ", STANDBY " + standby + ")",
                appliedBefore > standby);
        replica.close();
        replica = null;

        // restart on the same dirs: restore from the newest local shadow, the tail replays, then live
        final Binding second = new Binding();
        replica = startReplica(second);
        await("bootstrap after restart", () -> replica.follower().bootstrapDone() || !fatals.isEmpty(), 60_000);
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        assertEquals(ReplicaReadiness.RestorePath.LOCAL_SHADOW, replica.readiness().restorePath());
        assertEquals("restored from the newest shadow", standby, replica.follower().restoredPosition());
        final ReplicaActivity.Event restored = replica.activity().page(0, 1_024).events().stream()
                .filter(e -> e.kind() == ReplicaActivity.Kind.RESTORED).findFirst().orElseThrow();
        assertEquals(standby, restored.position());
        assertEquals(ShadowKind.STANDBY, restored.shadow());
        assertTrue("restore duration and size: " + restored, restored.durationUs() >= 0 && restored.bytes() > 0);
        final long restartedAt = System.nanoTime();
        try {
            await("the tail replayed", () -> replica.follower().appliedPosition() >= appliedBefore, 60_000);
        } catch (final AssertionError timeout) {
            throw new AssertionError(timeout.getMessage() + " (applied " + replica.follower().appliedPosition()
                    + " < " + appliedBefore + "): " + replica.readiness().probe().detail() + " attachAttempts="
                    + replica.follower().attachAttemptsTotal() + " clusterChecked="
                    + replica.follower().clusterChecked() + " queries=" + replica.events().queries() + " responses="
                    + replica.events().responses() + " resets=" + replica.events().resets() + " liveRecording="
                    + replica.events().liveRecordingId() + " lastFailure=" + replica.events().lastFailure(), timeout);
        }
        System.out.println("[SMOKE] the local tail replayed " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime()
                - restartedAt) + " ms after the restart's bootstrap (backup responses so far "
                + replica.events().responses() + ", live progress " + replica.events().liveRecordingId()
                + ", clusterChecked " + replica.follower().clusterChecked() + ", tail " + (appliedBefore - standby)
                + " bytes)");
        assertEquals("the restored engine plus the tail equals the first run's engine", countBefore,
                second.hash.count());
        assertEquals(chainBefore, second.hash.chain());
        send(3);
        try {
            await("live after restart", () -> second.hash.count() >= countBefore + 3, 60_000);
        } catch (final AssertionError timeout) {
            throw new AssertionError(timeout.getMessage() + ": " + replica.readiness().probe().detail() + " queries="
                    + replica.events().queries() + " responses=" + replica.events().responses() + " resets="
                    + replica.events().resets() + " lastFailure=" + replica.events().lastFailure(), timeout);
        }
        assertTrue("fatal: " + fatals, fatals.isEmpty());
        System.out.println("GREEN replica smoke: ALIGNED at " + aligned + ", STANDBY at " + standby
                + ", restart LOCAL_SHADOW at " + replica.follower().restoredPosition() + ", count "
                + second.hash.count());
    }

    // ------------------------------------------------------------------------------------- the hold on record

    private long memberSnapshots() {
        final org.agrona.concurrent.status.CountersReader counters = client.context().aeron().countersReader();
        return counters.getCounterValue(io.aeron.cluster.service.ClusterCounters.find(counters,
                ConsensusModule.Configuration.SNAPSHOT_COUNTER_TYPE_ID, 0));
    }

    /** One member snapshot after some traffic; its log position. */
    private long memberSnapshot() {
        final long before = memberSnapshots();
        send(5);
        toggle(ClusterControl.ToggleState.SNAPSHOT);
        await("a member snapshot", () -> memberSnapshots() > before, 20_000);
        try (io.aeron.cluster.RecordingLog log = new io.aeron.cluster.RecordingLog(new File(dir, "member-cluster"),
                false)) {
            return log.getLatestSnapshot(0).logPosition;
        }
    }

    private List<Long> retrievedPositions() {
        return new ArrayList<>(RetrievedSetTrim.sets(new File(dir, "replica/cluster")).keySet());
    }

    private List<Long> shadowPositions() {
        final List<Long> out = new ArrayList<>(verified(replica));
        out.sort(null);
        return out;
    }

    private void awaitAligned(final long position) {
        await("ALIGNED VERIFIED at " + position, () -> verified(replica).contains(position) || !fatals.isEmpty()
                || !holds.isEmpty(), 60_000);
        assertEquals("fatals", List.of(), fatals);
        assertEquals("holds", List.of(), holds);
    }

    /**
     * A replica held on an oracle mismatch is still held after a restart, whichever runs first: here housekeeping
     * passes many times (one retrieved set kept, a newer one present) before the follower applies its first frame.
     */
    @Test(timeout = 240_000)
    public void aMismatchHoldSurvivesARestartThatHousekeepingWins() throws IOException {
        retrievedSetsKeep = 1;
        startMember();
        send(20);
        replica = startReplica(new Binding());
        awaitAligned(memberSnapshot());
        forgeSnapshots = true;
        final long p = memberSnapshot();
        await("the hold at " + p, () -> !holds.isEmpty() || !fatals.isEmpty(), 60_000);
        assertEquals("fatals", List.of(), fatals);
        final String text = holds.get(0);
        assertTrue(text, text.startsWith("oracle mismatch at " + p + ": first difference at byte "));
        forgeSnapshots = false;
        final long newer = memberSnapshot();
        await("the newer member snapshot at " + newer + " retrieved", () -> retrievedPositions().contains(newer),
                60_000);
        final List<Long> shadows = shadowPositions();
        replica.close();

        holds.clear();
        holdApplyUntilMs = System.currentTimeMillis() + 600_000;
        replica = startReplica(new Binding());
        await("bootstrap", () -> replica.follower().bootstrapDone() || !fatals.isEmpty(), 60_000);
        final long passes = System.currentTimeMillis() + 6_000;
        await("housekeeping passes before the first frame", () -> System.currentTimeMillis() > passes
                && replica.housekeeping().housekeeping() != null, 60_000);
        final String m = replica.metrics().body();
        assertTrue("held from the start: " + m, m.contains("shadow_oracle_mismatch_latched 1\n"));
        assertTrue(m, m.contains("shadow_oracle_mismatch_position " + p + "\n"));
        final String detail = replica.readiness().probe().detail();
        assertTrue(detail, !replica.readiness().probe().ready()
                && detail.contains("held: oracle mismatch at " + p + " on record in "));
        holdApplyUntilMs = 0;
        await("held again at " + p + " (" + replica.readiness().probe().detail() + ")", () -> !holds.isEmpty()
                || !fatals.isEmpty() || replica.follower().trust().trusted(), 60_000);
        assertEquals("the disputed copy was compared again, the same answer", List.of(text), holds);
        assertEquals("fatals", List.of(), fatals);
        assertEquals("nothing written", shadows, shadowPositions());
        assertEquals("never superseded", 0, replica.follower().trust().supersededTotal());
        final String report = Files.readString(new File(dir, "replica/mismatch/" + p + "/report.txt").toPath());
        assertTrue(report, report.contains("re-latched at "));
        System.out.println("GREEN the hold at " + p + " survived a restart that housekeeping won");
    }

    private long holdOnAForgedReplica() {
        forgeReplica = true;
        final long p = memberSnapshot();
        await("the hold at " + p, () -> !holds.isEmpty() || !fatals.isEmpty(), 60_000);
        assertEquals("fatals", List.of(), fatals);
        assertTrue(holds.toString(), holds.get(0).startsWith("oracle mismatch at " + p + ": "));
        forgeReplica = false;
        replica.close();
        holds.clear();
        return p;
    }

    /**
     * A mismatch on record is settled only by its own compare: the replica restores below it, compares there with the
     * disputed copy, matches, marks the record and is VERIFIED again; the next start is an ordinary one.
     */
    @Test(timeout = 240_000)
    public void aRecordedMismatchIsSettledByItsOwnCompare() throws IOException {
        startMember();
        send(20);
        replica = startReplica(new Binding());
        final long below = memberSnapshot();
        awaitAligned(below);
        final long p = holdOnAForgedReplica();
        final File record = new File(dir, "replica/mismatch/" + p);

        replica = startReplica(new Binding());
        await("VERIFIED again", () -> replica.follower().trust() != null && replica.follower().trust().trusted()
                || !holds.isEmpty() || !fatals.isEmpty(), 60_000);
        assertEquals("holds", List.of(), holds);
        assertEquals("fatals", List.of(), fatals);
        assertEquals("restored below the mismatch, not at it", below, replica.follower().restoredPosition());
        assertEquals(p, replica.follower().trust().verifiedAt());
        assertTrue("the record is marked", new File(record, RecordedHolds.RESOLVED).isFile());
        assertTrue(!replica.follower().holding());
        await("the hold gone from /ready", () -> !replica.readiness().probe().detail().contains("on record"), 10_000);
        awaitAligned(p);
        final long next = memberSnapshot(); // the genesis check of a restarted replica waits for a newly named one
        awaitAligned(next);
        send(1); // no timer ticks this member's log: an idle one reads time-lag
        await("ready", () -> replica.readiness().probe().ready(), 30_000);
        replica.close();

        replica = startReplica(new Binding());
        await("bootstrap", () -> replica.follower().bootstrapDone() || !fatals.isEmpty(), 60_000);
        assertEquals("a settled mismatch changes nothing", next, replica.follower().restoredPosition());
        assertTrue(!replica.follower().holding());
        replica.close();

        // a record that names no position: held, nothing applied, and the process serves its state
        assertTrue(new File(dir, "replica/mismatch/evidence").mkdirs());
        replica = startReplica(new Binding());
        await("held", () -> !holds.isEmpty() || !fatals.isEmpty(), 60_000);
        assertEquals("fatals", List.of(), fatals);
        assertTrue(holds.toString(), holds.get(0).contains("'evidence' in ") && holds.get(0).contains("names no"
                + " position"));
        assertEquals("nothing applied", -1, replica.follower().appliedPosition());
        assertTrue(replica.metrics().body().contains("shadow_oracle_mismatch_latched 1\n"));
    }

    /**
     * No local shadow below the mismatch: held for the operator, {@code /ready} names the position from the first probe
     * on, and the retrieved sets are still trimmed to K beside the pinned one. Then the archive is lost and the
     * record is not: nothing is settled by that.
     */
    @Test(timeout = 240_000)
    public void aHoldWithoutAShadowBelowItTrimsAndOutlivesTheArchive() throws IOException {
        retrievedSetsKeep = 1;
        startMember();
        send(20);
        replica = startReplica(new Binding());
        await("bootstrap", () -> replica.follower().bootstrapDone() || !fatals.isEmpty(), 60_000);
        final long p = holdOnAForgedReplica();
        final File record = new File(dir, "replica/mismatch/" + p);
        final File report = new File(record, "report.txt");
        assertTrue(report.renameTo(new File(record, "kept.txt"))); // the disputed copy is not known: no compare

        replica = startReplica(new Binding());
        final String first = replica.readiness().probe().detail();
        assertTrue(first, first.contains("oracle mismatch at " + p + " on record in "));
        await("held", () -> !holds.isEmpty() || !fatals.isEmpty(), 60_000);
        assertEquals("fatals", List.of(), fatals);
        assertTrue(holds.get(0), holds.get(0).contains("moves " + record.getAbsolutePath() + " out of "));
        long newest = -1;
        for (int i = 0; i < 3; i++) {
            final long q = memberSnapshot();
            await("the member snapshot at " + q + " retrieved", () -> retrievedPositions().contains(q), 60_000);
            newest = q;
        }
        final List<Long> kept = List.of(newest, p);
        await("trimmed to " + kept, () -> replica.housekeeping().retrievedSets() == 2, 30_000);
        replica.close();

        assertTrue(new File(record, "kept.txt").renameTo(report));
        assertTrue(new File(dir, "replica/archive").renameTo(new File(dir, "archive-not-mounted")));
        holds.clear();
        try {
            replica = startReplica(new Binding());
            final String detail = replica.readiness().probe().detail();
            assertTrue(detail, !replica.readiness().probe().ready() && detail.contains("oracle mismatch at " + p));
        } catch (final RuntimeException refused) {
            System.out.println("the start without the archive was refused: " + refused);
        }
        assertTrue("not settled by a missing archive", !new File(record, RecordedHolds.RESOLVED).exists());
        assertEquals(p, RecordedHolds.read(new File(dir, "replica/mismatch")).first());
    }
}
