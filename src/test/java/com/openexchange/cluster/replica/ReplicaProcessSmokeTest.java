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

    @Before
    public void setUp() throws IOException {
        dir = Files.createTempDirectory("replica-smoke").toFile();
        base = freeBase();
    }

    @After
    public void tearDown() {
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

    static int freeTcp() throws IOException {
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
    static final class MirrorService implements ClusteredService {
        final EnvelopedEngine engine = new EnvelopedEngine(new HashChainEngine());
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

    static final class Binding implements ReplicaEngine {
        final HashChainEngine hash = new HashChainEngine();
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
            return engine;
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
                .build();
        return ReplicaProcess.launch(cfg, binding, new ReplicaProcess.Host() {
            @Override
            public void fatal(final String reason) {
                fatals.add(reason);
                System.err.println("SMOKE host.fatal: " + reason);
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
}
