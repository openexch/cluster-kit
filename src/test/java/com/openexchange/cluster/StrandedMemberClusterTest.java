// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ElectionState;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A member that returns below the leader's log start ends by itself, however many leadership terms the log holds.
 * With one term Aeron sends the member to a catch-up that is refused; with several it sends it to replicate the
 * leader's log first, which starts at the cut, and the member then goes round between canvass and replication.
 */
public class StrandedMemberClusterTest {
    private File baseDir;
    private ThreeMemberCluster cluster;
    private long sent;

    @Before
    public void setUp() throws Exception {
        baseDir = Files.createTempDirectory("kit-stranded-").toFile();
        cluster = new ThreeMemberCluster(baseDir);
        cluster.prunerSetup = p -> {
            RetentionTestSetup.fastPoll(p);
            p.retentionFloor(SnapshotLogPruner.FloorMode.APPLY, 1, TestSettings.RETENTION_MEMBER_WAIT_BYTES);
        };
    }

    @After
    public void tearDown() {
        cluster.close();
        org.agrona.IoUtil.delete(baseDir, true);
    }

    private void send(final int count, final int size) {
        cluster.reconnectClient();
        cluster.send(count, size);
        sent += count;
        ThreeMemberCluster.await("every running member to apply " + sent, 40_000, () -> {
            for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
                if (cluster.node(i).running() && cluster.node(i).service.applied != sent) {
                    return false;
                }
            }
            return true;
        });
    }

    /** The leader stops and starts again: the log gets another leadership term. */
    private void election() {
        final ThreeMemberCluster.Node old = cluster.awaitLeader(30_000);
        final long term = old.leadershipTermId();
        cluster.stop(old.id);
        cluster.start(old.id);
        ThreeMemberCluster.await("a new term", 60_000, () -> {
            final ThreeMemberCluster.Node l = cluster.leader();
            return l != null && l.leadershipTermId() > term;
        });
        send(20, 256);
    }

    /** One member stops, the others go on, take a snapshot and cut their log above its end. */
    private int stopOneAndCut(final int electionsBefore, final int electionsAway, final long[] end) {
        cluster.startAll();
        cluster.awaitLeader(30_000);
        send(50, 256);
        for (int i = 0; i < electionsBefore; i++) {
            election();
        }
        final int down = (cluster.awaitLeader(30_000).id + 1) % 3;
        end[0] = cluster.logExtent(down)[1];
        cluster.stop(down);
        for (int i = 0; i < electionsAway; i++) {
            election();
        }
        send(400, 1024);
        cluster.snapshot(cluster.awaitLeader(30_000), 20_000);
        ThreeMemberCluster.await("both others to cut their log above " + end[0], 60_000, () ->
                cluster.logExtent((down + 1) % 3)[0] > end[0] && cluster.logExtent((down + 2) % 3)[0] > end[0]);
        return down;
    }

    /** Starts the member and waits for its own end, while the leader goes on taking messages. */
    private void endsByItself(final String name, final int down, final long end) {
        final ThreeMemberCluster.Node leader = cluster.awaitLeader(30_000);
        final long leaderStart = cluster.logExtent(leader.id)[0];
        final ThreeMemberCluster.Node returning = cluster.node(down);
        returning.errors.clear();
        final EngineLifecycle lifecycle = RejoinTestSetup.lifecycle("member" + down, returning, 60_000, 3, 5_000);
        final Map<String, Integer> states = new ConcurrentHashMap<>();
        final AtomicBoolean done = new AtomicBoolean();
        final long t0 = System.nanoTime();
        cluster.start(down, lifecycle);
        final Thread watch = new Thread(() -> {
            while (!done.get()) {
                try {
                    states.merge(ElectionState.get(returning.consensus().electionStateCounter()).name(), 1, Integer::sum);
                    Thread.sleep(1);
                } catch (final Exception e) {
                    return;
                }
            }
        });
        watch.start();
        try {
            ThreeMemberCluster.await("the stranded member to end", 45_000, lifecycle::stopRequested);
        } catch (final AssertionError e) {
            throw new AssertionError(name + ": " + e.getMessage() + "; its log began to end at " + end
                    + ", leader's log start " + leaderStart + ", states " + new TreeMap<>(states) + ", refusals "
                    + lifecycle.catchupWatchdog().refusals() + ", errors " + returning.errors.size() + ", first "
                    + returning.errors.stream().map(Throwable::getMessage).distinct().limit(4).toList() + ", log "
                    + returning.log);
        } finally {
            done.set(true);
        }
        final long ms = (System.nanoTime() - t0) / 1_000_000;
        assertEquals(EngineLifecycle.Cause.FATAL, lifecycle.cause());
        final String critical = returning.log.stream().filter(l -> l.contains("CRITICAL")).findFirst().orElse("none");
        assertTrue(critical, critical.contains("below the log start position " + leaderStart + " of the leader (member "
                + leader.id + ")") && critical.contains("member " + down + " needs repair")
                && critical.contains("reason=" + CatchupWatchdog.NEEDS_REPAIR));
        assertEquals("the leader did not change", leader.id, cluster.awaitLeader(5_000).id);
        cluster.stop(down);
        send(20, 256);
        System.out.println("GREEN " + name + " after " + ms + " ms, errors " + returning.errors.size() + ", states "
                + new TreeMap<>(states) + ": " + critical);
    }

    private void behind(final String name, final int before, final int away) {
        final long[] end = new long[1];
        endsByItself(name, stopOneAndCut(before, away, end), end[0]);
    }

    private void emptied(final String name, final int before, final int away) {
        final int down = stopOneAndCut(before, away, new long[1]);
        org.agrona.IoUtil.delete(cluster.memberDir(down), false);
        endsByItself(name, down, 0);
    }

    @Test(timeout = 240_000)
    public void behindInTheSameTerm() {
        behind("behind, one term", 0, 0);
    }

    @Test(timeout = 240_000)
    public void behindAfterAnElectionBeforeItStopped() {
        behind("behind, several terms, none while away", 2, 0);
    }

    @Test(timeout = 240_000)
    public void behindAfterAnElectionWhileItWasAway() {
        behind("behind, an election while away", 0, 1);
    }

    @Test(timeout = 240_000)
    public void emptiedInOneTerm() {
        emptied("emptied, one term", 0, 0);
    }

    @Test(timeout = 240_000)
    public void emptiedAfterElections() {
        emptied("emptied, several terms", 2, 0);
    }

    /** It ends again when a supervisor starts it again on what the first try left behind. */
    @Test(timeout = 240_000)
    public void emptiedAfterElectionsItEndsAgainAfterARestart() {
        final int down = stopOneAndCut(2, 0, new long[1]);
        org.agrona.IoUtil.delete(cluster.memberDir(down), false);
        endsByItself("emptied, first start", down, 0);
        endsByItself("emptied, second start", down, 0);
    }

    /** Several terms behind, but the leader still has the log: slow is not stranded. */
    @Test(timeout = 240_000)
    public void aMemberTheLeaderStillHasTheLogForIsNeverEnded() {
        cluster.prunerSetup = RetentionTestSetup::fastPoll;
        cluster.startAll();
        cluster.awaitLeader(30_000);
        send(50, 256);
        election();
        final int down = (cluster.awaitLeader(30_000).id + 1) % 3;
        cluster.stop(down);
        for (int i = 0; i < 3; i++) {
            election();
            send(300, 1024);
        }
        for (final boolean empty : new boolean[] {false, true}) {
            if (empty) {
                org.agrona.IoUtil.delete(cluster.memberDir(down), false);
            }
            final ThreeMemberCluster.Node n = cluster.node(down);
            // the tightest limits: one failure and the shortest wait already ask for the positions
            final EngineLifecycle lifecycle = RejoinTestSetup.lifecycle("member" + down, n, 60_000, 1, 1_000);
            cluster.start(down, lifecycle);
            ThreeMemberCluster.await("the slow member to apply " + sent + ": " + n.log, 60_000,
                    () -> n.service.applied == sent);
            send(50, 256);
            assertFalse(n.log.toString(), lifecycle.stopRequested());
            cluster.stop(down);
        }
    }
}
