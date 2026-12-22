// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ClusterTool;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.cluster.codecs.TerminationAckEncoder;
import io.aeron.cluster.codecs.TerminationPositionEncoder;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.file.Files;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A cluster termination this process did not ask for ends a member with an exit the units restart: by a termination
 * position another member sends, and by {@code ClusterTool shutdown} and {@code abort}. The member returns on its own
 * files with nothing lost.
 */
public class ClusterTerminationClusterTest {
    private static final String LINE = "stopping (exit 1): the cluster terminated this node";

    private File baseDir;
    private ThreeMemberCluster cluster;
    private int leader;

    @Before
    public void setUp() throws Exception {
        baseDir = Files.createTempDirectory("kit-termination-").toFile();
        cluster = new ThreeMemberCluster(baseDir);
        cluster.wireRetention = false;
        startAll();
        leader = cluster.awaitLeader(30_000).id;
        cluster.send(20, 64);
        awaitApplied(20);
    }

    @After
    public void tearDown() {
        cluster.close();
        org.agrona.IoUtil.delete(baseDir, true);
    }

    private void start(final int id) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        n.compat = MemberCompat.of(1, 300);
        n.log.clear();
        n.halts.clear();
        n.errors.clear();
        cluster.start(id, RejoinTestSetup.lifecycle("member" + id, n, 60_000));
    }

    private void startAll() {
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            start(i);
        }
    }

    private void awaitApplied(final long count) {
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            final int id = i;
            ThreeMemberCluster.await("member " + id + " to apply " + count + ": " + cluster.describe(), 60_000,
                    () -> cluster.node(id).service.applied == count);
        }
    }

    /** Sends on and expects every member to apply it on top of {@code before}. */
    private void appliesOn(final long before) {
        cluster.awaitLeader(60_000);
        cluster.reconnectClient();
        cluster.send(10, 64);
        awaitApplied(before + 10);
    }

    /** Waits for the member's own stop, closes it as its main thread does, and returns the exit status. */
    private int awaitExit(final ThreeMemberCluster.Node n) {
        ThreeMemberCluster.await("member " + n.id + " to stop: " + n.log, 60_000, n.lifecycle::stopRequested);
        final EngineLifecycle lifecycle = n.lifecycle;
        cluster.stop(n.id);
        lifecycle.finish();
        return n.halts.get(0);
    }

    private static void assertOneLine(final ThreeMemberCluster.Node n) {
        assertEquals(n.log.toString(), 1, n.log.stream().filter(l -> l.contains(LINE)).count());
    }

    /** Aeron ignores a termination message of another term than the member's own. */
    private static DirectBuffer terminationPosition(final long leadershipTermId, final long position) {
        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[64]);
        final TerminationPositionEncoder message = new TerminationPositionEncoder()
                .wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        message.leadershipTermId(leadershipTermId).logPosition(position);
        return new UnsafeBuffer(buffer, 0, MessageHeaderEncoder.ENCODED_LENGTH + message.encodedLength());
    }

    private static DirectBuffer terminationAck(final long leadershipTermId, final long position, final int memberId) {
        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[64]);
        final TerminationAckEncoder message = new TerminationAckEncoder()
                .wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        message.leadershipTermId(leadershipTermId).logPosition(position).memberId(memberId);
        return new UnsafeBuffer(buffer, 0, MessageHeaderEncoder.ENCODED_LENGTH + message.encodedLength());
    }

    /** At the member's own position the termination is an orderly one, below it Aeron calls it unexpected. */
    @Test(timeout = 240_000)
    public void aTerminationPositionRestartsAFollower() {
        long applied = 20;
        for (final boolean atOwnPosition : new boolean[] {true, false}) {
            leader = cluster.awaitLeader(30_000).id;
            final ThreeMemberCluster.Node n = cluster.node((leader + 1) % 3);
            final long position = atOwnPosition ? n.consensus().commitPositionCounter().get() : 0;
            cluster.sendToConsensus(n.id, n.lifecycle::stopRequested,
                    terminationPosition(n.leadershipTermId(), position));
            assertEquals(n.log.toString(), EngineLifecycle.EXIT_FATAL, awaitExit(n));
            assertOneLine(n);
            start(n.id);
            appliesOn(applied);
            applied += 10;
            assertFalse(n.log.toString(), n.lifecycle.stopRequested());
        }
    }

    /**
     * A leader takes no termination position, and an acknowledgement it did not ask for does not stop it: in the term
     * the cluster formed in and in the next leader's.
     */
    @Test(timeout = 240_000)
    public void aTerminationMessageDoesNotStopTheLeader() {
        leaderIgnoresTerminationMessages(20);
        final long term = cluster.node(leader).leadershipTermId();
        final int previous = leader;
        cluster.stop(previous);
        leader = cluster.awaitLeader(60_000).id;
        start(previous);
        assertTrue("a later term", cluster.node(leader).leadershipTermId() > term);
        cluster.reconnectClient();
        awaitApplied(30);
        leaderIgnoresTerminationMessages(30);
    }

    private void leaderIgnoresTerminationMessages(final long applied) {
        final ThreeMemberCluster.Node n = cluster.node(leader);
        final long term = n.leadershipTermId();
        final long position = n.consensus().commitPositionCounter().get();
        // the acknowledgement's error shows that both messages arrived: one stream, in order
        cluster.sendToConsensus(leader, () -> n.errors.stream().anyMatch(NullPointerException.class::isInstance),
                terminationPosition(term, position), terminationAck(term, position, (leader + 1) % 3));
        cluster.send(10, 64);
        awaitApplied(applied + 10);
        assertTrue(n.isLeader());
        assertFalse(n.log.toString(), n.lifecycle.stopRequested());
    }

    @Test(timeout = 240_000)
    public void aClusterToolShutdownRestartsEveryMemberFromItsSnapshot() {
        terminateWithTheTool(true);
    }

    @Test(timeout = 240_000)
    public void aClusterToolAbortRestartsEveryMemberWithoutASnapshot() {
        terminateWithTheTool(false);
    }

    private void terminateWithTheTool(final boolean snapshot) {
        final long position = cluster.node(leader).consensus().commitPositionCounter().get();
        final ByteArrayOutputStream text = new ByteArrayOutputStream();
        final PrintStream out = new PrintStream(text);
        final File dir = cluster.clusterDir(leader);
        assertTrue(text.toString(), snapshot ? ClusterTool.shutdown(dir, out) : ClusterTool.abort(dir, out));
        final int[] exits = new int[ThreeMemberCluster.MEMBERS];
        for (int i = 0; i < exits.length; i++) {
            exits[i] = awaitExit(cluster.node(i));
        }
        for (int i = 0; i < exits.length; i++) {
            try (RecordingLog recordingLog = new RecordingLog(cluster.clusterDir(i), false)) {
                final RecordingLog.Entry newest = recordingLog.getLatestSnapshot(0);
                final long ended = recordingLog.findLastTerm().logPosition;
                System.out.println("DATA member " + i + " exit " + exits[i] + " log ended " + ended + " snapshot "
                        + (newest == null ? "none" : newest.logPosition) + " position before " + position);
                if (snapshot) {
                    assertNotNull("member " + i + " has the snapshot", newest);
                    assertEquals("the snapshot is the end of the log", ended, newest.logPosition);
                } else {
                    assertNull("no snapshot", newest);
                }
                assertTrue("the log ends at or after " + position + ": " + ended, ended >= position);
            }
        }
        for (int i = 0; i < exits.length; i++) {
            final ThreeMemberCluster.Node n = cluster.node(i);
            assertEquals(n.log.toString(), EngineLifecycle.EXIT_FATAL, exits[i]);
            assertOneLine(n);
        }
        startAll();
        cluster.awaitLeader(60_000);
        awaitApplied(20);
        appliesOn(20);
    }
}
