// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.replica.ReplicaConfig;
import com.openexchange.cluster.replica.ReplicaProcess;
import com.openexchange.cluster.replica.ReplicaProcessSmokeTest;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.testkit.HashChainEngine;
import io.aeron.cluster.ClusterBackup;
import io.aeron.cluster.ElectionState;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A replica that followed a leader whose entries were dropped, and wrote an image of them: it finds it, takes the image
 * out of use and starts again; and a replica over ordinary leader changes finds nothing.
 */
public class DroppedEntriesReplicaTest {
    private static final int SLOT = 3;
    private File dir;
    private ThreeMemberCluster cluster;
    private ReplicaProcess replica;
    private int base;
    private final List<String> fatals = new CopyOnWriteArrayList<>();
    private final List<String> restarts = new CopyOnWriteArrayList<>();

    @Before
    public void setUp() throws Exception {
        dir = Files.createTempDirectory("kit-dropped-replica-").toFile();
        base = 20_000 + (int) (Math.random() * 1_000) * 10;
        cluster = new ThreeMemberCluster(new File(dir, "members"), ThreeMemberCluster.enginePorts(base, 100));
        cluster.wireRetention = false;
        cluster.guardEntries = true;
        cluster.mirrors = ReplicaProcessSmokeTest.MirrorService::new;
    }

    @After
    public void tearDown() {
        org.agrona.CloseHelper.quietClose(replica);
        cluster.close();
        org.agrona.IoUtil.delete(dir, true);
    }

    private ReplicaProcess startReplica(final ReplicaProcessSmokeTest.Binding binding) throws IOException {
        final ReplicaConfig cfg = ReplicaConfig.builder()
                .archiveDurability(new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 1L << 30))
                .clusterTime(com.openexchange.cluster.time.ClusterTime.of(TimeUnit.MILLISECONDS))
                .driverClientLivenessMs(TestSettings.DRIVER_CLIENT_LIVENESS_MS)
                .driverPublicationUnblockMs(TestSettings.DRIVER_PUBLICATION_UNBLOCK_MS)
                .memberHosts(List.of("localhost", "localhost", "localhost"))
                .sourceType(ClusterBackup.SourceType.LEADER)
                .replicaAddress("localhost")
                .portBase(base)
                .portStride(100)
                .driverMode(ReplicaConfig.DriverMode.EMBEDDED)
                .slot(SLOT)
                .baseDir(new File(dir, "replica"))
                .aeronDir(new File(dir, "replica-driver").getAbsolutePath())
                .engineId(HashChainEngine.ENGINE_ID)
                .nodePort(ReplicaProcessSmokeTest.freeTcp())
                .archiveCredentials(ArchiveCredentialsRig.PEER.archiveSupplier())
                .archiveKeys(ArchiveCredentialsRig.keys())
                .credentials(new io.aeron.security.CredentialsSupplier() {
                    @Override
                    public byte[] encodedCredentials() {
                        return "replica".getBytes(StandardCharsets.US_ASCII);
                    }

                    @Override
                    public byte[] onChallenge(final byte[] encodedChallenge) {
                        return new byte[0];
                    }
                })
                .backupCooldownMs(500)
                .backupQueryIntervalMs(2_000)
                .shadowBufferMb(16)
                .shadowTermLength("64k")
                .scanPeriodMs(200)
                .deepReadPaceMs(0)
                .readyShadowAgeMs(0)
                .standbyFallbackMs(0)
                .archiveSegmentLength(1024 * 1024)
                .rebootstrapWindowMs(600_000)
                .build();
        System.setProperty("aeron.archive.id", "1003");
        try {
            return ReplicaProcess.launch(cfg, binding, new ReplicaProcess.Host() {
                @Override
                public void fatal(final String reason) {
                    fatals.add(reason);
                }

                @Override
                public void onError(final Throwable t, final boolean externalDriver) {
                }

                @Override
                public void awaitExternalDriver(final String aeronDir, final long timeoutMs) {
                    throw new IllegalStateException("embedded test");
                }

                @Override
                public void restart(final int code, final String reason) {
                    restarts.add(code + " " + reason);
                }
            }, null);
        } finally {
            System.clearProperty("aeron.archive.id");
        }
    }

    private boolean leads(final int id) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        return n.running() && n.isLeader() && n.electionState() == ElectionState.CLOSED.code();
    }

    private boolean inOneTerm() {
        for (int id = 0; id < 3; id++) {
            final ThreeMemberCluster.Node n = cluster.node(id);
            if (n.electionState() != ElectionState.CLOSED.code()
                    || n.leadershipTermId() != cluster.node(0).leadershipTermId()) {
                return false;
            }
        }
        return true;
    }

    private HashChainEngine member(final int id) {
        return ((ReplicaProcessSmokeTest.MirrorService) cluster.node(id).service.mirror).hash;
    }

    private void equal(final ReplicaProcessSmokeTest.Binding b, final int id) {
        ThreeMemberCluster.await("the replica to be equal to member " + id + ": " + cluster.describe() + " " + fatals,
                90_000, () -> b.hash.count() == member(id).count() && b.hash.chain() == member(id).chain());
    }

    private void send(final int count) {
        cluster.reconnectClient();
        cluster.send(count, 256);
    }

    /**
     * The leader's log is still below the replica's end: no replay runs, the later term is not filed. The replica says
     * so and waits; it starts again only once that log has passed its end.
     */
    @Test(timeout = 400_000)
    public void aReplicaAboveTheClustersLogStartsAgainWithoutItsImage() throws Exception {
        dropped(5, true, "this replica's log ends at ");
    }

    /** The leader's log has passed the replica's end when the replica asks again. */
    @Test(timeout = 400_000)
    public void aReplicaOfDroppedEntriesStartsAgainWithoutItsImage() throws Exception {
        dropped(400, false, "this replica");
    }

    private void dropped(final int after, final boolean behind, final String reason) throws Exception {
        cluster.startAll();
        final int first = cluster.awaitLeader(30_000).id;
        send(50);
        final ReplicaProcessSmokeTest.Binding b = new ReplicaProcessSmokeTest.Binding();
        replica = startReplica(b);
        equal(b, first);
        final int x = (first + 1) % 3;
        final int y = (first + 2) % 3;
        final int session = cluster.node(first).service.logSession;
        cluster.reconnectClient();
        cluster.client();
        cluster.node(x).muteLogSession = session;
        cluster.node(y).muteLogSession = session;
        cluster.send(200, 256);
        cluster.node(first).muteConsensus = true;
        ThreeMemberCluster.await("another leader: " + cluster.describe(), 40_000, () -> leads(x) || leads(y));
        final int wrong = leads(x) ? x : y;
        final int third = 3 - first - wrong;
        cluster.node(third).muteLog = true;
        send(20);
        cluster.snapshot(cluster.node(wrong), 20_000);
        equal(b, wrong);
        ThreeMemberCluster.await("the image of it", 60_000,
                () -> replica.follower().policy().writtenTotal(ShadowKind.ALIGNED) >= 1 || !fatals.isEmpty());
        final long bad = replica.follower().policy().lastPosition(ShadowKind.ALIGNED);
        cluster.node(wrong).cut = true;
        for (final int i : new int[] {first, third}) {
            cluster.node(i).muteConsensus = false;
            cluster.node(i).muteLog = false;
            cluster.node(i).muteLogSession = 0;
        }
        ThreeMemberCluster.await("a leader of the two others: " + cluster.describe(), 40_000,
                () -> leads(first) || leads(third));
        send(after);
        if (behind) {
            ThreeMemberCluster.await("six refusals", 60_000, () -> replica.events().replayAboveLimitConsecutive() >= 6);
            assertEquals("a shorter log is no reason", List.of(), restarts);
            assertTrue(replica.readiness().probe().detail(), replica.readiness().probe().detail()
                    .contains("recovery=log-ahead"));
            send(400);
        }
        ThreeMemberCluster.await("the replica to ask for its restart " + fatals, 90_000, () -> !restarts.isEmpty());
        System.out.println("REPLICA " + restarts + " " + fatals);
        assertEquals(List.of(), fatals);
        assertTrue(restarts.get(0), restarts.get(0).startsWith(EngineLifecycle.EXIT_RESTART + " replica re-bootstrap: "
                + reason));
        assertTrue(replica.readiness().probe().detail(), !replica.readiness().probe().ready());
        replica.close();
        final ReplicaProcessSmokeTest.Binding again = new ReplicaProcessSmokeTest.Binding();
        replica = startReplica(again);
        send(5);
        equal(again, first);
        assertEquals(1, restarts.size());
        assertTrue("not from the image at " + bad, replica.follower().restoredPosition() < bad);
    }

    @Test(timeout = 300_000)
    public void aReplicaOverOrdinaryLeaderChangesFindsNothing() throws Exception {
        cluster.startAll();
        cluster.awaitLeader(30_000);
        send(50);
        final ReplicaProcessSmokeTest.Binding b = new ReplicaProcessSmokeTest.Binding();
        replica = startReplica(b);
        equal(b, cluster.awaitLeader(5_000).id);
        // no member starts again from its log here: the mirror has no snapshot to start from, it replays from 0
        for (int round = 0; round < 3; round++) {
            final int l = cluster.awaitLeader(30_000).id;
            cluster.reconnectClient();
            cluster.client();
            cluster.node((l + 1) % 3).muteLog = true;
            cluster.node((l + 2) % 3).muteLog = true;
            cluster.send(10, 256); // they reach the leader's own log only
            java.util.concurrent.locks.LockSupport.parkNanos(200_000_000L);
            cluster.node(l).cut = true;
            cluster.node((l + 1) % 3).muteLog = false;
            cluster.node((l + 2) % 3).muteLog = false;
            ThreeMemberCluster.await("the next leader: " + cluster.describe(), 40_000,
                    () -> leads((l + 1) % 3) || leads((l + 2) % 3));
            cluster.node(l).cut = false;
            // until it is back in the term it can still ask for votes in a higher one: the leader and the client's
            // session would go in the middle of a send, and the next round waits for that send with two members muted
            ThreeMemberCluster.await("all members in one term: " + cluster.describe(), 40_000, this::inOneTerm);
            send(20);
            equal(b, cluster.awaitLeader(30_000).id);
            assertEquals("round " + round, List.of(), restarts);
            assertEquals("round " + round, List.of(), fatals);
        }
    }

    private boolean follows() {
        return replica.follower().bootstrapDone() && replica.readiness().probe().detail().contains("liveRecording=alive");
    }

    private void idle(final long ms, final String when) {
        java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(ms));
        assertEquals(when, List.of(), restarts);
        assertEquals(when, List.of(), fatals);
        assertEquals(when, 0, replica.events().replayNoFrameConsecutive());
        System.out.println("IDLE " + when + ": above-limit refusals in a row "
                + replica.events().replayAboveLimitConsecutive() + ", replay failures " + replica.events().replayFailures()
                + ", queries " + replica.events().queries() + ", " + replica.readiness().probe().detail());
    }

    /** Nothing is written to the log: the replica ends exactly at the leader's commit whenever it asks. */
    @Test(timeout = 400_000)
    public void aLevelReplicaOfAnIdleClusterIsLeftAlone() throws Exception {
        cluster.startAll();
        final int first = cluster.awaitLeader(30_000).id;
        send(50);
        ReplicaProcessSmokeTest.Binding b = new ReplicaProcessSmokeTest.Binding();
        replica = startReplica(b);
        equal(b, first);
        idle(8_000, "level"); // several queries on the way
        for (int i = 0; i < 3; i++) {
            replica.close();
            b = new ReplicaProcessSmokeTest.Binding();
            replica = startReplica(b);
            ThreeMemberCluster.await("the replica to follow again " + fatals, 60_000, this::follows);
            idle(5_000, "restart " + i);
            equal(b, first);
        }
        // the leader is gone while nothing is written, then the next one; its first entry is its term
        for (int i = 0; i < 2; i++) {
            final int l = cluster.awaitLeader(30_000).id;
            cluster.node(l).cut = true;
            ThreeMemberCluster.await("the next leader: " + cluster.describe(), 40_000,
                    () -> leads((l + 1) % 3) || leads((l + 2) % 3));
            cluster.node(l).cut = false;
            idle(10_000, "leader change " + i);
            ThreeMemberCluster.await("the replica to follow again " + fatals, 60_000, this::follows);
            equal(b, cluster.awaitLeader(30_000).id);
        }
        send(20);
        equal(b, cluster.awaitLeader(30_000).id);
        assertEquals(List.of(), restarts);
    }
}
