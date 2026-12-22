// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.cluster.codecs.NewLeadershipTermEncoder;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.ExpandableArrayBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The member version check in running members: a version another member sends stops the member with an exit the units
 * restart, a version its own log or snapshot holds stops it with 78, and members of two versions never run together.
 */
public class MemberCompatClusterTest {
    private static final MemberCompat OWN = MemberCompat.of(1, 300);
    private static final MemberCompat TWO_LEVELS_UP = MemberCompat.of(1, 302);
    private static final MemberCompat OTHER_GENERATION = MemberCompat.of(2, 300);

    private File baseDir;
    private ThreeMemberCluster cluster;

    @Before
    public void setUp() throws Exception {
        baseDir = Files.createTempDirectory("kit-member-compat-").toFile();
        cluster = new ThreeMemberCluster(baseDir);
        cluster.wireRetention = false;
    }

    @After
    public void tearDown() {
        cluster.close();
        org.agrona.IoUtil.delete(baseDir, true);
    }

    private ThreeMemberCluster.Node start(final int id, final MemberCompat compat) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        n.compat = compat;
        n.log.clear();
        n.halts.clear();
        n.errors.clear();
        return cluster.start(id, RejoinTestSetup.lifecycle("member" + id, n, 60_000));
    }

    private void startAll(final MemberCompat compat) {
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            start(i, compat);
        }
    }

    /** Waits for the member's own stop, closes it as its main thread does, and returns the exit status. */
    private int awaitExit(final ThreeMemberCluster.Node n) {
        ThreeMemberCluster.await("member " + n.id + " to stop: " + n.log, 60_000, n.lifecycle::stopRequested);
        final EngineLifecycle lifecycle = n.lifecycle;
        cluster.stop(n.id);
        lifecycle.finish();
        return n.halts.get(0);
    }

    private void awaitApplied(final long count, final int... ids) {
        for (final int id : ids) {
            ThreeMemberCluster.await("member " + id + " to apply " + count + ": " + cluster.describe(), 60_000,
                    () -> cluster.node(id).service.applied == count);
        }
    }

    /** One NewLeadershipTerm of {@code version} on the member's consensus endpoint. */
    private void sendLeadershipTerm(final int member, final MemberCompat version) {
        final String dir = new File(baseDir, "sender-driver").getAbsolutePath();
        try (MediaDriver driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(dir)
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
             Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));
             Publication out = aeron.addExclusivePublication("aeron:udp?term-length=64k|endpoint=localhost:"
                     + cluster.consensusPort(member), ConsensusModule.Configuration.consensusStreamId())) {
            final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer();
            final NewLeadershipTermEncoder term = new NewLeadershipTermEncoder()
                    .wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
            term.leadershipTermId(0).appVersion(version.appVersion());
            final int length = MessageHeaderEncoder.ENCODED_LENGTH + term.encodedLength();
            ThreeMemberCluster.await("the message to be sent", 20_000, () -> out.offer(buffer, 0, length) > 0);
            ThreeMemberCluster.await("the member to stop", 20_000, cluster.node(member).lifecycle::stopRequested);
        }
    }

    private static List<String> files(final File dir) throws Exception {
        try (Stream<Path> walk = Files.walk(dir.toPath())) {
            return walk.filter(Files::isRegularFile).map(p -> dir.toPath().relativize(p).toString())
                    .filter(p -> p.endsWith(".rec")).sorted().toList();
        }
    }

    private static String fatalLine(final ThreeMemberCluster.Node n) {
        return n.log.stream().filter(l -> l.contains("FATAL")).findFirst().orElse("no FATAL line: " + n.log);
    }

    /** A follower, then the leader: each stops for a restart, comes back on its own files and applies on. */
    @Test(timeout = 240_000)
    public void aMessageOfAnotherVersionStopsAMemberForARestartAndItRejoins() {
        startAll(OWN);
        final int leader = cluster.awaitLeader(30_000).id;
        cluster.send(20, 64);
        awaitApplied(20, 0, 1, 2);
        long applied = 20;
        for (final int target : new int[] {(leader + 1) % 3, leader}) {
            final ThreeMemberCluster.Node n = cluster.node(target);
            sendLeadershipTerm(target, OTHER_GENERATION);
            assertEquals(n.log.toString(), EngineLifecycle.EXIT_FATAL, awaitExit(n));
            final String line = fatalLine(n);
            assertTrue(line, line.contains("FATAL (exit 1): ") && line.contains(OWN.toString())
                    && line.contains(OTHER_GENERATION.toString()) && line.contains("restarts")
                    && !line.contains("a restart cannot fix this"));
            assertEquals("one line", 1, n.log.stream().filter(l -> l.contains("FATAL (exit")).count());
            start(target, OWN);
            cluster.awaitLeader(30_000);
            cluster.reconnectClient();
            cluster.send(20, 64);
            applied += 20;
            awaitApplied(applied, 0, 1, 2);
            assertFalse(n.lifecycle.stopRequested());
            System.out.println("GREEN restarted member " + target + ": " + line);
        }
    }

    /** All three members are stopped the same way and form the cluster again, with nothing lost. */
    @Test(timeout = 240_000)
    public void aClusterStoppedByThreeMessagesFormsAgain() {
        startAll(OWN);
        cluster.awaitLeader(30_000);
        cluster.send(20, 64);
        awaitApplied(20, 0, 1, 2);
        for (int i = 0; i < 3; i++) {
            sendLeadershipTerm(i, OTHER_GENERATION);
            assertEquals(EngineLifecycle.EXIT_FATAL, awaitExit(cluster.node(i)));
        }
        startAll(OWN);
        cluster.awaitLeader(60_000);
        cluster.reconnectClient();
        cluster.send(5, 64);
        awaitApplied(25, 0, 1, 2);
    }

    /** A member of another version refuses after every start, applies nothing and records nothing. */
    @Test(timeout = 240_000)
    public void aMemberOfAnotherVersionRefusesAfterEveryRestartAndAppliesNothing() throws Exception {
        start(0, OWN);
        start(1, OWN);
        cluster.awaitLeader(30_000);
        cluster.send(20, 64);
        awaitApplied(20, 0, 1);
        final ThreeMemberCluster.Node other = cluster.node(2);
        for (final MemberCompat version : new MemberCompat[] {TWO_LEVELS_UP, OTHER_GENERATION}) {
            org.agrona.IoUtil.delete(cluster.memberDir(2), true);
            for (int i = 0; i < 3; i++) {
                start(2, version);
                assertEquals(other.log.toString(), EngineLifecycle.EXIT_FATAL, awaitExit(other));
                assertTrue(fatalLine(other), fatalLine(other).contains(version.toString())
                        && fatalLine(other).contains(OWN.toString()));
                assertEquals("applied nothing", 0, other.service.applied);
                assertEquals("recorded nothing", List.of(), files(cluster.memberDir(2)));
            }
        }
        assertFalse(cluster.node(0).lifecycle.stopRequested());
        assertFalse(cluster.node(1).lifecycle.stopRequested());
        cluster.send(5, 64);
        awaitApplied(25, 0, 1);
    }

    /** The member's own log holds another version: 78. */
    @Test(timeout = 240_000)
    public void anOwnLogOfAnotherVersionKeepsExit78() {
        restartEveryMemberAndExpect78(false);
    }

    /** As {@link #anOwnLogOfAnotherVersionKeepsExit78}, with a snapshot in front of the log. */
    @Test(timeout = 240_000)
    public void anOwnSnapshotOfAnotherVersionKeepsExit78() {
        restartEveryMemberAndExpect78(true);
    }

    private void restartEveryMemberAndExpect78(final boolean snapshot) {
        startAll(OWN);
        final ThreeMemberCluster.Node leader = cluster.awaitLeader(30_000);
        cluster.send(20, 64);
        awaitApplied(20, 0, 1, 2);
        if (snapshot) {
            cluster.snapshot(leader, 30_000);
        }
        for (int i = 0; i < 3; i++) {
            cluster.stop(i);
        }
        startAll(OTHER_GENERATION);
        for (int i = 0; i < 3; i++) {
            final ThreeMemberCluster.Node n = cluster.node(i);
            assertEquals(n.log.toString(), EngineLifecycle.EXIT_CONFIG, awaitExit(n));
            assertTrue(fatalLine(n), fatalLine(n).contains("a restart cannot fix this"));
            assertEquals("applied nothing", 0, n.service.applied);
        }
    }

    /**
     * The leader's version is this member's, an older term of its log is not. Aeron copies that term into the new
     * member's own log and replays it from there: 78 after every start, nothing applied.
     */
    @Test(timeout = 240_000)
    public void anOlderTermOfAnotherVersionCopiedFromTheLeaderIsOwnState() {
        cluster.node(0).checkedBy = ThreeMemberCluster.CheckedBy.NONE;
        cluster.node(1).checkedBy = ThreeMemberCluster.CheckedBy.NONE;
        for (final MemberCompat version : new MemberCompat[] {OWN, OTHER_GENERATION}) {
            start(0, version);
            start(1, version);
            cluster.awaitLeader(60_000);
            if (version == OWN) {
                cluster.send(20, 64);
            }
            awaitApplied(20, 0, 1);
            if (version == OWN) {
                cluster.stop(0);
                cluster.stop(1);
            }
        }
        final ThreeMemberCluster.Node n = cluster.node(2);
        for (int i = 0; i < 3; i++) {
            start(2, OTHER_GENERATION);
            assertEquals(n.log.toString(), EngineLifecycle.EXIT_CONFIG, awaitExit(n));
            assertEquals("applied nothing", 0, n.service.applied);
        }
    }

    /** The live log carries another version and only the service checks it: a restart, nothing applied. */
    @Test(timeout = 240_000)
    public void aLiveLogOfAnotherVersionStopsTheServiceForARestart() {
        start(0, OWN);
        start(1, OWN);
        cluster.awaitLeader(30_000);
        cluster.send(20, 64);
        awaitApplied(20, 0, 1);
        final ThreeMemberCluster.Node n = cluster.node(2);
        n.checkedBy = ThreeMemberCluster.CheckedBy.SERVICE_ONLY;
        start(2, OTHER_GENERATION);
        assertEquals(n.log.toString(), EngineLifecycle.EXIT_FATAL, awaitExit(n));
        assertTrue(fatalLine(n), fatalLine(n).contains("another member sent " + OWN));
        assertEquals("applied nothing", 0, n.service.applied);
    }
}
