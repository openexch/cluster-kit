// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.AeronCounters;
import io.aeron.cluster.ElectionState;
import org.agrona.concurrent.status.CountersReader;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.TreeSet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A follower whose leader goes away while it joins the leader's log. Aeron 1.54.3 waits there without a limit: the
 * consensus module for the service ({@code ConsensusModuleAgent.awaitServicesReady}) and the service for the log image
 * of the leader that is gone ({@code ClusteredServiceAgent.awaitImage}). The member never votes again, so the rest of
 * a three-member cluster has no quorum although two members run.
 */
public class StuckJoinClusterTest {
    private static final long REJOIN_WAIT_MS = 8_000;
    private static final long PEER_WINDOW_MS = 6_000;

    private File baseDir;
    private ThreeMemberCluster cluster;

    @Before
    public void setUp() throws Exception {
        baseDir = Files.createTempDirectory("kit-stuck-join-").toFile();
        cluster = new ThreeMemberCluster(baseDir);
        cluster.wireRetention = false;
        // -Dkit.test.aeronmd=<binary>: every member next to an external C driver of its own
        cluster.externalDriver = System.getProperty("kit.test.aeronmd");
        cluster.standAloneDriver = cluster.externalDriver != null;
    }

    @After
    public void tearDown() {
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            cluster.node(i).holdJoin = false;
            cluster.node(i).cut = false;
        }
        cluster.close();
        org.agrona.IoUtil.delete(baseDir, true);
    }

    private void start(final int id) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        cluster.start(id, RejoinTestSetup.leaderElectLifecycle("member" + id, n, REJOIN_WAIT_MS, PEER_WINDOW_MS,
                TestSettings.LEADER_ELECT_WAIT_MS));
    }

    /** A running cluster in which one follower returns and waits in the join of the leader's log. */
    private ThreeMemberCluster.Node joiningFollower(final boolean behind) throws Exception {
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            start(i);
        }
        final ThreeMemberCluster.Node leader = cluster.awaitLeader(30_000);
        cluster.send(50, 256);
        final ThreeMemberCluster.Node follower = cluster.node((leader.id + 1) % ThreeMemberCluster.MEMBERS);
        cluster.stop(follower.id);
        if (behind) {
            cluster.send(200, 256);
        }
        // which of the two states it waits in depends on whether the leader has a byte more than it: a catch-up it has
        // not read keeps the image joinable (its own test below), so the other tests start again until it is the log
        for (int attempt = 0; attempt < 10; attempt++) {
            follower.holdJoin = true;
            start(follower.id);
            // Aeron leaves both states after the leader heartbeat timeout (1 s here) unless it waits for the service
            final long[] since = {0};
            ThreeMemberCluster.await("the follower to wait for its service", 30_000, () -> {
                if (!follower.joining()) {
                    since[0] = System.nanoTime();
                }
                return since[0] != 0 && System.nanoTime() - since[0] > 3_000_000_000L;
            });
            if (behind || follower.electionState() == ElectionState.FOLLOWER_LOG_AWAIT.code()) {
                break;
            }
            assertTrue("never in FOLLOWER_LOG_AWAIT", attempt < 9);
            follower.holdJoin = false;
            cluster.stop(follower.id);
        }
        assertEquals("the leader did not change", leader.id, cluster.awaitLeader(5_000).id);
        return follower;
    }

    /** The driver's receiver and subscriber positions of the log and replay streams, as an observer sees them. */
    private static String positions(final ThreeMemberCluster.Node n) {
        final CountersReader counters = n.consensus().aeron().countersReader();
        final TreeSet<String> out = new TreeSet<>();
        counters.forEach((id, typeId, key, label) -> {
            if ((typeId == AeronCounters.DRIVER_RECEIVER_POS_TYPE_ID || typeId == AeronCounters.DRIVER_RECEIVER_HWM_TYPE_ID
                    || typeId == AeronCounters.DRIVER_SUBSCRIBER_POSITION_TYPE_ID)
                    && (key.getInt(12) == n.consensus().logStreamId()
                    || key.getInt(12) == n.consensus().replayStreamId())) {
                out.add(label.replaceAll("aeron:.*", "") + "=" + counters.getCounterValue(id));
            }
        });
        return out.toString();
    }

    @Test(timeout = 240_000)
    public void theLeaderGoesWhileAFollowerJoinsTheLiveLog() throws Exception {
        final ThreeMemberCluster.Node follower = joiningFollower(false);
        final ThreeMemberCluster.Node leader = cluster.awaitLeader(5_000);
        System.out.println("JOINING " + positions(follower));
        final long t0 = System.nanoTime();
        cluster.stop(leader.id);
        String last = "";
        while (!last.endsWith("[]")) { // until the driver has dropped the image of the leader that is gone
            final String now = ElectionState.get(follower.consensus().electionStateCounter()) + " " + positions(follower);
            if (!now.equals(last)) {
                System.out.println("+" + (System.nanoTime() - t0) / 1_000_000 + " ms " + now);
                last = now;
            }
            Thread.sleep(20);
        }
        follower.holdJoin = false; // the service is ready to join now, and nothing is there to join
        System.out.println("service released: " + cluster.describe());
        try {
            ThreeMemberCluster.await("the stuck follower to end", 45_000, follower.lifecycle::stopRequested);
        } catch (final AssertionError e) {
            final StringBuilder stacks = new StringBuilder();
            Thread.getAllStackTraces().forEach((t, st) -> {
                for (final StackTraceElement f : st) {
                    if (f.getMethodName().equals("awaitImage") || f.getMethodName().equals("awaitServicesReady")) {
                        stacks.append(' ').append(t.getName()).append(" in ").append(f);
                    }
                }
            });
            final String stuck = cluster.describe();
            cluster.stop(follower.id);
            start(follower.id);
            final long restartNs = System.nanoTime();
            cluster.awaitLeader(30_000);
            System.out.println("a restart by hand cured it after " + (System.nanoTime() - restartNs) / 1_000_000 + " ms");
            throw new AssertionError(e.getMessage() + ": " + positions(follower) + stacks + "; " + stuck
                    + follower.log);
        }
        endedAsStuck(follower);
        System.out.println("+" + (System.nanoTime() - t0) / 1_000_000 + " ms the stuck member ended");
        cluster.stop(follower.id);
        start(follower.id);
        cluster.awaitLeader(30_000);
        System.out.println("TIME from the leader's stop to a new leader: " + (System.nanoTime() - t0) / 1_000_000
                + " ms, restart by the test at once; driver "
                + (cluster.externalDriver == null ? "embedded Java" : cluster.externalDriver));
    }

    /** It ended by the join rule, with one CRITICAL line. */
    private static void endedAsStuck(final ThreeMemberCluster.Node n) {
        assertEquals(EngineLifecycle.Cause.FATAL, n.lifecycle.cause());
        assertEquals(n.log.toString(), 1, n.log.stream().filter(l -> l.contains("CRITICAL")).count());
        assertTrue(n.log.toString(), n.logged("waits for the log image of session"));
    }

    private static void awaitImageGone(final ThreeMemberCluster.Node n) {
        ThreeMemberCluster.await("the driver to drop the log image", 60_000, () -> channels(n).equals("[]"));
    }

    /** Cut off from a leader that lives: the image goes all the same. The member ends once, starts again and joins. */
    @Test(timeout = 240_000)
    public void aMemberCutOffWhileItJoinsEndsOnceAndThenJoins() throws Exception {
        org.junit.Assume.assumeTrue("the cut is a seam of the Java driver", cluster.externalDriver == null);
        final ThreeMemberCluster.Node follower = joiningFollower(false);
        final int leader = cluster.awaitLeader(5_000).id;
        follower.cut = true;
        awaitImageGone(follower);
        follower.holdJoin = false;
        final long until = System.nanoTime() + 2 * PEER_WINDOW_MS * 1_000_000L;
        while (System.nanoTime() < until) {
            assertFalse("alone: " + follower.log, follower.lifecycle.stopRequested());
            Thread.sleep(100);
        }
        assertEquals("the leader lived on", leader, cluster.awaitLeader(5_000).id);
        follower.cut = false;
        ThreeMemberCluster.await("the stuck member to end", 45_000, follower.lifecycle::stopRequested);
        endedAsStuck(follower);
        cluster.stop(follower.id);
        start(follower.id);
        ThreeMemberCluster.await("the member to join", 30_000,
                () -> follower.electionState() == ElectionState.CLOSED.code() && follower.service.applied == 50);
        assertFalse(follower.log.toString(), follower.lifecycle.stopRequested());
    }

    /** Both others are gone: a restart would not help, the member stays. One comes back: it ends once, they elect. */
    @Test(timeout = 240_000)
    public void aStuckMemberThatIsAloneWaitsForAPeer() throws Exception {
        final ThreeMemberCluster.Node follower = joiningFollower(false);
        final int leader = cluster.awaitLeader(5_000).id;
        final int other = 3 - leader - follower.id;
        cluster.stop(other);
        cluster.stop(leader);
        awaitImageGone(follower);
        follower.holdJoin = false;
        final long until = System.nanoTime() + 3 * PEER_WINDOW_MS * 1_000_000L;
        while (System.nanoTime() < until) {
            assertFalse("alone: " + follower.log, follower.lifecycle.stopRequested());
            Thread.sleep(100);
        }
        start(other);
        ThreeMemberCluster.await("the stuck member to end", 45_000, follower.lifecycle::stopRequested);
        endedAsStuck(follower);
        cluster.stop(follower.id);
        start(follower.id);
        cluster.awaitLeader(30_000);
        assertFalse(follower.log.toString(), follower.lifecycle.stopRequested());
    }

    /**
     * The same with catch-up data the member has not read yet: the driver keeps such an image joinable, so the service
     * joins it, the module sees that the catch-up goes nowhere, and the two members elect without any help.
     */
    @Test(timeout = 180_000)
    public void theLeaderGoesWhileAFollowerJoinsTheCatchUpAndItRecovers() throws Exception {
        final ThreeMemberCluster.Node follower = joiningFollower(true);
        cluster.stop(cluster.awaitLeader(5_000).id);
        final long until = System.nanoTime() + 40_000_000_000L; // past the image liveness and linger timeouts
        while (System.nanoTime() < until) {
            assertFalse(follower.log.toString(), follower.lifecycle.stopRequested());
            Thread.sleep(100);
        }
        follower.holdJoin = false;
        cluster.awaitLeader(30_000);
        assertFalse(follower.log.toString(), follower.lifecycle.stopRequested());
    }

    /** The old leader returns while the follower is stuck, {@code goneMs} after it left; the two others elect. */
    private void theOldLeaderReturns(final long goneMs) throws Exception {
        final ThreeMemberCluster.Node follower = joiningFollower(false);
        final int old = cluster.awaitLeader(5_000).id;
        System.out.println("BEFORE " + ElectionState.get(follower.consensus().electionStateCounter()) + " " + channels(follower));
        final long t0 = System.nanoTime();
        cluster.stop(old);
        String last = "";
        boolean returned = false;
        long ledNs = 0;
        while ((ledNs == 0 || System.nanoTime() - ledNs < 45_000_000_000L) && !follower.lifecycle.stopRequested()) {
            final long ms = (System.nanoTime() - t0) / 1_000_000;
            if (!returned && ms >= goneMs) {
                start(old);
                returned = true;
                System.out.println("+" + (System.nanoTime() - t0) / 1_000_000 + " ms the old leader is back");
            }
            if (returned && ledNs == 0 && cluster.leader() != null) {
                ledNs = System.nanoTime();
                System.out.println("+" + (ledNs - t0) / 1_000_000 + " ms a new leader: " + cluster.leader().id);
            }
            if (ms > 25_000) {
                follower.holdJoin = false; // past the driver's drop of the old image
            }
            final String now = ElectionState.get(follower.consensus().electionStateCounter()) + " " + channels(follower);
            if (!now.equals(last)) {
                System.out.println("+" + ms + " ms " + now);
                last = now;
            }
            Thread.sleep(20);
        }
        System.out.println("END " + cluster.describe());
        assertTrue("the stuck follower ends although the others have a leader: " + last,
                follower.lifecycle.stopRequested());
        endedAsStuck(follower);
        follower.holdJoin = false; // the driver may drop the image, and the member end, before the release above
        cluster.stop(follower.id);
        start(follower.id);
        ThreeMemberCluster.await("the member to join", 30_000,
                () -> follower.electionState() == ElectionState.CLOSED.code() && follower.service.applied == 50);
    }

    /** Every counter of the driver that names the log stream, with its channel. */
    private static String channels(final ThreeMemberCluster.Node n) {
        final CountersReader counters = n.consensus().aeron().countersReader();
        final TreeSet<String> out = new TreeSet<>();
        counters.forEach((id, typeId, key, label) -> {
            if ((typeId == AeronCounters.DRIVER_RECEIVER_POS_TYPE_ID
                    || typeId == AeronCounters.DRIVER_SUBSCRIBER_POSITION_TYPE_ID)
                    && key.getInt(12) == n.consensus().logStreamId()) {
                out.add(label);
            }
        });
        return out.toString();
    }

    @Test(timeout = 180_000)
    public void theOldLeaderReturnsBeforeItsImageIsGone() throws Exception {
        theOldLeaderReturns(4_000);
    }

    @Test(timeout = 180_000)
    public void theOldLeaderReturnsWellAfterItsImageIsGone() throws Exception {
        theOldLeaderReturns(45_000);
    }

    /** The leader stays: a service that takes its time is waited for, however long, and the member joins. */
    @Test(timeout = 180_000)
    public void aSlowServiceBehindALivingLeaderIsNeverEnded() throws Exception {
        slowServiceIsWaitedFor(true, 250);
    }

    /** The same in FOLLOWER_LOG_AWAIT, the state in which the other tests end the member. */
    @Test(timeout = 180_000)
    public void aSlowServiceThatJoinsTheLiveLogIsNeverEnded() throws Exception {
        slowServiceIsWaitedFor(false, 50);
    }

    private void slowServiceIsWaitedFor(final boolean behind, final long messages) throws Exception {
        final ThreeMemberCluster.Node follower = joiningFollower(behind);
        final long until = System.nanoTime() + 3 * REJOIN_WAIT_MS * 1_000_000L;
        while (System.nanoTime() < until) {
            assertFalse(follower.log.toString(), follower.lifecycle.stopRequested());
            Thread.sleep(100);
        }
        System.out.println("SLOW " + ElectionState.get(follower.consensus().electionStateCounter()) + " "
                + positions(follower));
        follower.holdJoin = false;
        ThreeMemberCluster.await("the slow follower to join", 30_000,
                () -> follower.electionState() == ElectionState.CLOSED.code() && follower.service.applied == messages);
    }
}
