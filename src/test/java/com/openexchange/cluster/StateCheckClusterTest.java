// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.member.StateCheckAnswer.Reason;
import com.openexchange.cluster.member.StateCheckAnswer.State;
import com.openexchange.cluster.member.StateCheckAnswer;
import com.openexchange.cluster.member.StateCheckRequest;
import io.aeron.cluster.ConsensusModule;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The state check over three real members: their request files, one cluster snapshot, their answers. */
public class StateCheckClusterTest extends ShadowMembers {

    private int ids;

    private String request(final Member m, final long aheadMs, final boolean write) throws IOException {
        final String id = "r-" + ++ids;
        final Path file = StateCheckRequest.file(m.clusterDir);
        Files.createDirectories(file.getParent());
        final Path next = file.resolveSibling(StateCheckRequest.TEMP_FILE_NAME);
        Files.write(next, new StateCheckRequest(id, GENESIS, System.currentTimeMillis() + aheadMs, 5_000, write)
                .encode());
        Files.move(next, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        return id;
    }

    /** The answer to {@code id} once it is {@code state}; any other final answer fails at once. */
    private static StateCheckAnswer answer(final Member m, final String id, final State state) {
        ThreeMemberCluster.await("member " + m.id + " to be " + state + " for " + id, 20_000, () -> {
            final StateCheckAnswer a = m.check.answer();
            return id.equals(a.id()) && (a.state() == state || a.state() != State.ARMED);
        });
        assertEquals("member " + m.id + " " + m.check.answer(), state, m.check.answer().state());
        return m.check.answer();
    }

    private String arm(final Member m, final boolean write) throws IOException {
        awaitWriter(m);
        final String id = request(m, 60_000, write);
        answer(m, id, State.ARMED);
        return id;
    }

    private String[] armAll() throws IOException {
        final String[] out = new String[members.length];
        for (final Member m : running()) {
            out[m.id] = arm(m, false);
        }
        return out;
    }

    private static void notKnown(final Reason reason, final Member m, final String id) {
        final StateCheckAnswer a = answer(m, id, State.NOT_KNOWN);
        assertEquals(reason, a.reason());
        assertNull(a.digest());
    }

    // ------------------------------------------------------------------------------------------------ the tests

    @Test(timeout = 240_000)
    public void equalMembersAgreeAndAChangedOneIsNamed() throws Exception {
        running().forEach(ShadowMembers::awaitWriter);
        snapshot();
        // the leader's snapshot is complete before a follower's service has ended its own
        ThreeMemberCluster.await("the designated member's image", 20_000, () -> members[designated()].encodings > 0);
        for (final Member m : running()) {
            assertEquals("unarmed, member " + m.id, m.id == designated() ? 1 : 0, m.encodings);
            assertEquals(State.IDLE, m.check.answer().state());
        }

        send(50);
        String[] id = armAll();
        snapshot();
        StateCheckAnswer first = null;
        for (final Member m : running()) {
            final StateCheckAnswer a = answer(m, id[m.id], State.MEASURED);
            first = first == null ? a : first;
            assertEquals(first.position(), a.position());
            assertEquals(first.term(), a.term());
            assertEquals("the same state", first.digest(), a.digest());
            assertEquals(m.id == leader(), a.leader());
            assertEquals(m.id == designated(), a.imageWritten());
            assertEquals("one encoding", m.id == designated() ? 2 : 1, m.encodings);
        }

        // neither the leader nor the designated one: no image of it would ever show this
        final int odd = 3 - leader() - designated();
        members[odd].wrong = 1;
        send(50);
        id = armAll();
        snapshot();
        final Object right = answer(members[leader()], id[leader()], State.MEASURED).digest();
        assertEquals(right, answer(members[designated()], id[designated()], State.MEASURED).digest());
        assertNotEquals(right, answer(members[odd], id[odd], State.MEASURED).digest());

        members[odd].skipWindow = true;
        send(50);
        id = armAll();
        snapshot();
        answer(members[leader()], id[leader()], State.MEASURED);
        answer(members[designated()], id[designated()], State.MEASURED);
        notKnown(Reason.SKIP_WINDOW, members[odd], id[odd]);
    }

    @Test(timeout = 240_000)
    public void aRequestEndsWithItsTimeItsProcessAndItsLeader() throws Exception {
        final int follower = designated();
        awaitWriter(members[follower]);
        final String late = request(members[follower], 1_500, false);
        answer(members[follower], late, State.ARMED);
        ThreeMemberCluster.await("its end", 10_000, () -> members[follower].check.answer().state() == State.NOT_KNOWN);
        notKnown(Reason.EXPIRED, members[follower], late);

        snapshot();
        final String restarted = arm(members[follower], false);
        stop(follower);
        start(follower);
        notKnown(Reason.OLDER_THAN_PROCESS, members[follower], restarted);
        send(20);

        final String[] id = armAll();
        stop(leader());
        cluster.reconnectClient();
        for (final Member m : running()) {
            notKnown(Reason.LEADER_CHANGED, m, id[m.id]);
        }
        send(20);
        final String[] again = armAll();
        snapshot();
        final List<Member> two = running();
        assertEquals(answer(two.get(0), again[two.get(0).id], State.MEASURED).digest(),
                answer(two.get(1), again[two.get(1).id], State.MEASURED).digest());
    }

    /**
     * Two members left, the designated one is down: the other writes when asked. Both stand still for five seconds,
     * five times the time after which a follower gives a silent leader up.
     */
    @Test(timeout = 240_000)
    public void twoMembersStandStillWithoutAnElectionAndTheOtherWrites() throws Exception {
        final int down = designated();
        final int leader = leader();
        final Member other = members[3 - leader - down];
        stop(down);
        send(20);
        final String leaders = arm(members[leader], false);
        final String others = arm(other, true);
        running().forEach(m -> m.encodeDelayMs = 4_500); // the leader encodes for the check alone: it would end at 5 s
        final Watched w = snapshotWatched(leader, other);
        final StateCheckAnswer a = answer(other, others, State.MEASURED);
        final StateCheckAnswer b = answer(members[leader], leaders, State.MEASURED);
        assertEquals(b.digest(), a.digest());
        assertEquals(true, a.imageWritten());
        assertEquals(false, b.imageWritten());
        assertTrue(a.encodeMs() >= 4_500 && b.encodeMs() >= 4_500);
        assertEquals("no session was closed: " + w, 0, w.closedSessions());
        send(100); // on the same session
        assertEquals("applied by both", other.applied, members[leader].applied);
    }

    /** Longer than the session timeout: no election either, and the clients keep their sessions. */
    @Test(timeout = 240_000)
    public void aPauseBeyondTheSessionTimeoutClosesNoSession() throws Exception {
        final int leader = leader();
        final int down = designated();
        final Member other = members[3 - leader - down];
        stop(down);
        send(20);
        running().forEach(m -> m.snapshotPauseMs = 11_000);
        final Watched w = snapshotWatched(leader, other);
        assertEquals("no session was closed: " + w, 0, w.closedSessions());
        running().forEach(m -> m.snapshotPauseMs = 0);
        send(20); // on the same session
    }

    /** What a snapshot with two standing members did to the cluster. */
    private record Watched(long longestSilenceMs, long heartbeats, long closedSessions) {
    }

    /**
     * Takes a snapshot and watches the leader's heartbeats on the follower from a thread that is not the service's.
     * Asserts that both stood still at the same time, and that no election started.
     */
    private Watched snapshotWatched(final int leader, final Member follower) throws Exception {
        final ConsensusModule.Context onLeader = cluster.node(leader).consensus();
        final ConsensusModule.Context onFollower = cluster.node(follower.id).consensus();
        final long elections = onLeader.electionCounter().get() + onFollower.electionCounter().get();
        final long term = onLeader.leadershipTermIdCounter().get();
        final long timedOut = onLeader.timedOutClientCounter().get();
        final long beganBefore = follower.snapshotBeganNs;
        final Member l = members[leader];
        final long[] seen = {0, 0, 0}; // last heartbeat, longest silence, heartbeats
        final Throwable[] failed = {null};
        final CountDownLatch watching = new CountDownLatch(1);
        final Thread watcher = new Thread(() -> {
            try (io.aeron.Aeron aeron = io.aeron.Aeron.connect(new io.aeron.Aeron.Context()
                    .aeronDirectoryName(cluster.aeronDir(follower.id)))) {
                final ConsensusCommitObserver heartbeats = new ConsensusCommitObserver(onFollower);
                heartbeats.start(aeron);
                while (!Thread.currentThread().isInterrupted()) {
                    final long now = System.nanoTime();
                    final ConsensusReadiness.LeaderCheckpoint cp = heartbeats.poll(now);
                    if (cp != null) {
                        watching.countDown();
                    }
                    final long began = follower.snapshotBeganNs;
                    if (began != beganBefore && follower.snapshotEndedNs < began) {
                        if (cp != null && cp.observedNs() != seen[0]) {
                            seen[0] = cp.observedNs();
                            seen[2]++;
                        }
                        seen[1] = Math.max(seen[1], now - Math.max(seen[0], began));
                    }
                    java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
                }
                heartbeats.close();
            } catch (final Throwable t) {
                failed[0] = t;
            }
        }, "heartbeat-watch");
        watcher.start();
        assertTrue("a heartbeat is seen: " + failed[0], watching.await(10, TimeUnit.SECONDS));
        snapshot();
        ThreeMemberCluster.await("both to end the snapshot", 60_000, () -> follower.snapshotBeganNs != beganBefore
                && follower.snapshotEndedNs > follower.snapshotBeganNs && l.snapshotEndedNs > l.snapshotBeganNs);
        Thread.sleep(2_000); // an election would begin within the heartbeat timeout
        watcher.interrupt();
        watcher.join(10_000);
        assertNull(failed[0]);
        final long togetherMs = TimeUnit.NANOSECONDS.toMillis(Math.min(l.snapshotEndedNs, follower.snapshotEndedNs)
                - Math.max(l.snapshotBeganNs, follower.snapshotBeganNs));
        final Watched w = new Watched(TimeUnit.NANOSECONDS.toMillis(seen[1]), seen[2],
                onLeader.timedOutClientCounter().get() - timedOut);
        System.out.println("[TEST] both stood still for " + togetherMs + " ms: " + w + " " + cluster.describe());
        assertTrue("both stand still at once: " + togetherMs, togetherMs >= 4_000);
        assertTrue("the leader goes on to send heartbeats: " + w, w.heartbeats() > 10 && w.longestSilenceMs() < 1_000);
        assertEquals("no election: " + cluster.describe(), elections,
                onLeader.electionCounter().get() + onFollower.electionCounter().get());
        assertEquals(term, onLeader.leadershipTermIdCounter().get());
        assertEquals(leader, leader());
        return w;
    }
}
