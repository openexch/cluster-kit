// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.agrona.IoUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Three members in one process with protected archives (the engines' credentials): a follower is wiped after the
 * leader snapshotted twice and purged its log past 0, then seeded from the leader's newest snapshot through the
 * command ({@code describe} on the leader's files, {@code write} on the follower's), and Aeron's startup replication
 * restores it. The refusals of the write against a live source, and the member's refusal to start when Aeron could
 * not replicate the seed, each with a recovery by a fresh seed.
 */
public class SeedFromPeerClusterTest {

    private static final int FIRST = 400;
    private static final int SECOND = 100;

    private File baseDir;
    private ThreeMemberCluster cluster;

    @Before
    public void setUp() throws Exception {
        baseDir = Files.createTempDirectory("kit-seed-").toFile();
        cluster = new ThreeMemberCluster(baseDir);
        cluster.prunerSetup = RetentionTestSetup::fastPoll;
        cluster.seedChecks = true;
    }

    @After
    public void tearDown() {
        cluster.close();
        IoUtil.delete(baseDir, true);
    }

    private void awaitApplied(final long count, final long timeoutMs, final int... ids) {
        ThreeMemberCluster.await("members " + java.util.Arrays.toString(ids) + " to apply " + count + " ("
                + cluster.describe() + ")", timeoutMs, () -> {
                    for (final int id : ids) {
                        final ThreeMemberCluster.Node n = cluster.node(id);
                        if (!n.running() || n.service.applied != count) {
                            return false;
                        }
                    }
                    return true;
                });
    }

    /** A fresh client session each time: an idle session times out across the waits between sends. */
    private void send(final int count, final int size) {
        cluster.reconnectClient();
        cluster.send(count, size);
    }

    private static int other(final int a, final int b) {
        return 3 - a - b;
    }

    private void snapshotAndAwaitPurgePasses(final ThreeMemberCluster.Node leader) {
        final long[] before = new long[3];
        for (int i = 0; i < 3; i++) {
            before[i] = cluster.node(i).running() ? cluster.node(i).pruner.prunesRun() : 0;
        }
        cluster.snapshot(leader, 20_000);
        ThreeMemberCluster.await("every running member's purge pass", 30_000, () -> {
            for (int i = 0; i < 3; i++) {
                if (cluster.node(i).running() && cluster.node(i).pruner.prunesRun() <= before[i]) {
                    return false;
                }
            }
            return true;
        });
    }

    /** Two snapshots, the log grown across segments between them: every log starts above 0. */
    private ThreeMemberCluster.Node purgedPastZero() {
        cluster.startAll();
        final ThreeMemberCluster.Node leader = cluster.awaitLeader(30_000);
        send(FIRST, 1024);
        awaitApplied(FIRST, 30_000, 0, 1, 2);
        snapshotAndAwaitPurgePasses(leader);
        send(SECOND, 1024);
        awaitApplied(FIRST + SECOND, 30_000, 0, 1, 2);
        snapshotAndAwaitPurgePasses(leader);
        ThreeMemberCluster.await("the leader's log to start above 0", 30_000,
                () -> cluster.logExtent(leader.id)[0] > 0);
        return leader;
    }

    private void wipe(final int id) {
        IoUtil.delete(cluster.memberDir(id), false);
        assertFalse(cluster.memberDir(id).exists());
    }

    /** The command in process; the credential comes from the environment lookup the tests pass. */
    private static final class Run {
        final int exit;
        final String out;
        final String err;

        Run(final int exit, final String out, final String err) {
            this.exit = exit;
            this.out = out;
            this.err = err;
        }

        @Override
        public String toString() {
            return "exit " + exit + " out " + out + " err " + err;
        }
    }

    private static Run tool(final List<String> args) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int exit = SeedFromPeerTool.run(args.toArray(new String[0]), ArchiveCredentialsRig.POLICY,
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8),
                SeedFromPeerToolTest.ENV);
        return new Run(exit, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private SeedRecord describe(final int source) {
        final Run r = tool(List.of("describe", "--cluster-dir", cluster.clusterDir(source).getPath(),
                "--archive-dir", cluster.archiveDir(source).getPath(), "--engine", "core", "--cluster-id", "0",
                "--member-id", Integer.toString(source)));
        assertEquals(r.toString(), 0, r.exit);
        return SeedRecord.parse(r.out, false);
    }

    private Run write(final SeedRecord r, final int target, final String endpoint) {
        final List<String> args = new ArrayList<>(SeedFromPeerToolTest.writeArgs(r, cluster.clusterDir(target),
                cluster.archiveDir(target), target, endpoint));
        final int t = args.indexOf("--timeout-ms");
        args.set(t + 1, "3000");
        return tool(args);
    }

    private void seed(final int source, final int target) {
        final Run w = write(describe(source), target, cluster.archiveEndpoint(source));
        assertEquals(w.toString(), 0, w.exit);
        assertTrue(w.out, w.out.startsWith("[SEED] written: member " + target));
    }

    private int snapshotEntries(final int id) {
        int n = 0;
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(id), false)) {
            for (final RecordingLog.Entry e : log.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid) {
                    n++;
                }
            }
        }
        return n;
    }

    private void purgeOnSource(final int source, final long recordingId) {
        try (AeronArchive a = AeronArchive.connect(cluster.localArchive(source))) {
            a.purgeRecording(recordingId);
        }
    }

    /** The member refused to start: the refusal text, no SNAPSHOT entry, nothing applied. */
    private void assertRefusedToStart(final int id) {
        ThreeMemberCluster.await("member " + id + " to refuse its start", 60_000,
                () -> cluster.node(id).service.seedRefusal != null);
        final String why = cluster.node(id).service.seedRefusal;
        assertTrue(why, why.contains("was not replicated") && why.contains("refuses to start"));
        assertEquals(0, cluster.node(id).service.applied);
        assertEquals("never half-seeded: no snapshot entry", 0, snapshotEntries(id));
        assertTrue(new File(cluster.clusterDir(id), SeedFromPeer.SEED_FILE).exists());
    }

    @Test(timeout = 360_000)
    public void aWipedFollowerSeededFromTheLeaderCatchesUpAndFollows() throws Exception {
        final ThreeMemberCluster.Node leader = purgedPastZero();
        final int f = (leader.id + 1) % 3;
        cluster.stop(f);
        send(50, 1024);
        final int total = FIRST + SECOND + 50;
        awaitApplied(total, 30_000, leader.id, other(leader.id, f));

        // the control: wiped and not seeded, the member never catches up (the leader's log starts above 0)
        wipe(f);
        cluster.start(f);
        assertEquals(SeedFromPeer.BootState.NONE, cluster.node(f).bootState);
        Thread.sleep(5_000);
        assertTrue("a wiped member without a seed caught up: the control is vacuous (" + cluster.describe() + ")",
                cluster.node(f).service.applied < total);
        cluster.stop(f);
        wipe(f);

        seed(leader.id, f);
        assertTrue(new File(cluster.clusterDir(f), SeedFromPeer.SEED_FILE).isFile());
        assertFalse(cluster.archiveDir(f).exists());
        final long t0 = System.nanoTime();
        cluster.start(f);
        assertEquals(SeedFromPeer.BootState.PENDING, cluster.node(f).bootState);
        awaitApplied(total, 60_000, f);
        System.out.println("[SEED-TEST] seeded and caught up in " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime()
                - t0) + " ms");
        assertTrue(cluster.node(f).service.seedApplied);
        assertNull(cluster.node(f).service.seedRefusal);
        assertTrue(new File(cluster.clusterDir(f), SeedFromPeer.APPLIED_FILE).isFile());
        assertFalse(new File(cluster.clusterDir(f), SeedFromPeer.SEED_FILE).exists());

        send(50, 1024);
        awaitApplied(total + 50, 30_000, 0, 1, 2);
        // the seeded member's log pruner survived the seed
        assertNull(cluster.node(f).pruner.lastError());

        // no election since the seed: Aeron has not named the seeded member's log recording in recording.log, so a
        // restart would forget what it acknowledged since the seed; the start is refused, the member is seeded again
        cluster.stop(f);
        final String why = org.junit.Assert.assertThrows(SeedFromPeer.Refused.class, () -> cluster.start(f))
                .getMessage();
        assertTrue(why, why.contains("has no TERM entry yet"));
        cluster.stop(f);
        wipe(f);
        final ThreeMemberCluster.Node now = cluster.awaitLeader(30_000);
        seed(now.id, f);
        cluster.start(f);
        awaitApplied(total + 50, 60_000, f);
        assertTrue(cluster.node(f).service.seedApplied);

        // an election with the seeded member up: Aeron appends its TERM entry
        final int oldLeader = cluster.awaitLeader(30_000).id;
        cluster.stop(oldLeader);
        final ThreeMemberCluster.Node elected = cluster.awaitLeader(30_000);
        assertTrue(elected.id != oldLeader);
        cluster.start(oldLeader);
        ThreeMemberCluster.await("a TERM entry on the seeded member", 30_000, () -> {
            try (RecordingLog log = new RecordingLog(cluster.clusterDir(f), false)) {
                return log.findLastTermRecordingId() != -1;
            }
        });
        send(50, 1024);
        awaitApplied(total + 100, 60_000, 0, 1, 2);
        // its pruner purges at the next snapshot like the others
        snapshotAndAwaitPurgePasses(cluster.awaitLeader(30_000));
        assertNull(cluster.node(f).pruner.lastError());

        // now a restart of the seeded member is APPLIED: its own snapshot and log, nothing replicated again
        cluster.stop(f);
        cluster.start(f);
        assertEquals(SeedFromPeer.BootState.APPLIED, cluster.node(f).bootState);
        awaitApplied(total + 100, 60_000, f);
        assertFalse(cluster.node(f).service.seedApplied);
    }

    @Test(timeout = 240_000)
    public void theWriteRefusesWhatTheSourceCannotServe() {
        final ThreeMemberCluster.Node leader = purgedPastZero();
        final int f = (leader.id + 1) % 3;
        final int g = other(leader.id, f);
        cluster.stop(f);
        wipe(f);
        final SeedRecord r = describe(leader.id);
        final String endpoint = cluster.archiveEndpoint(leader.id);

        // unknown: a recording id the source does not have (a coherent record, its own digest)
        final List<SeedRecord.Snapshot> unknown = new ArrayList<>(r.snapshots());
        final SeedRecord.Snapshot cm = unknown.get(0);
        unknown.set(0, new SeedRecord.Snapshot(-1, cm.recordingId() + 1000, cm.startPosition(), cm.stopPosition(),
                cm.initialTermId(), cm.sessionId(), cm.streamId(), cm.mtuLength(), cm.termBufferLength(),
                cm.segmentFileLength()));
        Run w = write(new SeedRecord("core", 0, r.sourceMemberId(), r.logPosition(), r.leadershipTermId(),
                r.termBaseLogPosition(), r.timestamp(), unknown), f, endpoint);
        assertEquals(w.toString(), SeedFromPeerTool.EXIT_REFUSED, w.exit);
        assertTrue(w.err, w.err.contains("is not on the source archive"));

        // wrong endpoint: the other follower's archive
        w = write(r, f, cluster.archiveEndpoint(g));
        assertEquals(w.toString(), SeedFromPeerTool.EXIT_REFUSED, w.exit);
        assertTrue(w.err, w.err.contains("is not on the source archive")
                || w.err.contains("a different recording (wrong endpoint"));

        // nothing listens there: a failure to read the source, not a refusal
        w = write(r, f, "localhost:" + ThreeMemberCluster.freePorts(1)[0]);
        assertEquals(w.toString(), SeedFromPeerTool.EXIT_IO, w.exit);
        assertTrue(w.err, w.err.contains("could not be read"));

        // external driver mode without a driver: a failure, not a refusal
        final List<String> ext = new ArrayList<>(SeedFromPeerToolTest.writeArgs(r, cluster.clusterDir(f),
                cluster.archiveDir(f), f, endpoint));
        ext.set(ext.indexOf("--driver") + 1, "external");
        ext.addAll(List.of("--aeron-dir", new File(baseDir, "no-driver").getPath()));
        ext.set(ext.indexOf("--timeout-ms") + 1, "1000");
        w = tool(ext);
        assertEquals(w.toString(), SeedFromPeerTool.EXIT_IO, w.exit);

        // stale: a snapshot taken after the describe
        cluster.snapshot(cluster.awaitLeader(30_000), 20_000);
        w = write(r, f, endpoint);
        assertEquals(w.toString(), SeedFromPeerTool.EXIT_REFUSED, w.exit);
        assertTrue(w.err, w.err.contains("stale: the source archive has recording"));

        // purged: the described service snapshot purged on the source
        final SeedRecord fresh = describe(leader.id);
        purgeOnSource(leader.id, fresh.snapshots().get(1).recordingId());
        w = write(fresh, f, endpoint);
        assertEquals(w.toString(), SeedFromPeerTool.EXIT_REFUSED, w.exit);
        assertTrue(w.err, w.err.contains("recording " + fresh.snapshots().get(1).recordingId()
                + " (service 0) is not on the source archive"));

        // nothing was written by any refused or failed write
        assertFalse(cluster.clusterDir(f).exists());
        assertFalse(SeedFromPeer.tempDir(cluster.clusterDir(f)).exists());
    }

    @Test(timeout = 240_000)
    public void aSeedWhoseSnapshotWasPurgedBeforeTheStartRefusesAndAFreshSeedRecovers() {
        final ThreeMemberCluster.Node leader = purgedPastZero();
        final int f = (leader.id + 1) % 3;
        cluster.stop(f);
        wipe(f);
        final SeedRecord r = describe(leader.id);
        assertEquals(0, write(r, f, cluster.archiveEndpoint(leader.id)).exit);
        // between the write and the start the source's snapshot goes (a purge, a damaged archive)
        purgeOnSource(leader.id, r.snapshots().get(1).recordingId());
        cluster.start(f);
        assertEquals(SeedFromPeer.BootState.PENDING, cluster.node(f).bootState);
        assertRefusedToStart(f);
        cluster.stop(f);

        // recovery: a new snapshot on the source, the member wiped and seeded again
        final ThreeMemberCluster.Node now = cluster.awaitLeader(30_000);
        send(10, 1024);
        final int total = FIRST + SECOND + 10;
        awaitApplied(total, 30_000, now.id, other(now.id, f));
        cluster.snapshot(now, 20_000);
        wipe(f);
        seed(now.id, f);
        cluster.start(f);
        awaitApplied(total, 60_000, f);
        assertTrue(cluster.node(f).service.seedApplied);
    }

    @Test(timeout = 240_000)
    public void aSourceDownAtTheStartRefusesUntilItIsBack() {
        final ThreeMemberCluster.Node leader = purgedPastZero();
        final int source = leader.id;
        final int f = (source + 1) % 3;
        final int g = other(source, f);
        cluster.stop(f);
        wipe(f);
        seed(source, f);
        cluster.stop(source);
        cluster.start(f);
        assertRefusedToStart(f);
        cluster.stop(f);

        // the source comes back (seconds later); the next start either copies the seed or refuses a half-way
        // directory, never runs without the snapshot
        cluster.start(source);
        final ThreeMemberCluster.Node now = cluster.awaitLeader(30_000);
        final int total = FIRST + SECOND;
        awaitApplied(total, 30_000, source, g);
        SeedFromPeer.BootState state = null;
        String refused = null;
        try {
            state = SeedFromPeer.checkBoot(cluster.clusterDir(f), f, 0);
        } catch (final SeedFromPeer.Refused r) {
            refused = r.getMessage();
        }
        if (state == SeedFromPeer.BootState.PENDING) {
            cluster.start(f);
            awaitApplied(total, 60_000, f);
            assertTrue(cluster.node(f).service.seedApplied);
            System.out.println("[SEED-TEST] retry copied the seed after the source came back");
        } else {
            assertNotNull(refused);
            assertTrue(refused, refused.contains("wipe the member and seed again"));
            wipe(f);
            seed(now.id, f);
            cluster.start(f);
            awaitApplied(total, 60_000, f);
            assertTrue(cluster.node(f).service.seedApplied);
            System.out.println("[SEED-TEST] half-way directory refused, a fresh seed recovered: " + refused);
        }
    }

    @Test(timeout = 240_000)
    public void theSourceLeaderStoppingDuringTheCopyNeverLeavesAHalfSeededMember() {
        final ThreeMemberCluster.Node leader = purgedPastZero();
        final int source = leader.id;
        final int f = (source + 1) % 3;
        final int g = other(source, f);
        cluster.stop(f);
        wipe(f);
        seed(source, f);
        cluster.start(f);
        cluster.stop(source);
        final int total = FIRST + SECOND;
        ThreeMemberCluster.await("member " + f + " to either seed and follow the new leader or refuse", 90_000,
                () -> cluster.node(f).service.seedRefusal != null || cluster.node(f).service.applied == total);
        if (cluster.node(f).service.seedRefusal != null) {
            assertEquals("never half-seeded: no snapshot entry", 0, snapshotEntries(f));
            assertEquals(0, cluster.node(f).service.applied);
            System.out.println("[SEED-TEST] the copy lost its source: refused");
        } else {
            assertTrue(cluster.node(f).service.seedApplied);
            final ThreeMemberCluster.Node now = cluster.awaitLeader(30_000);
            assertTrue(now.id == f || now.id == g);
            send(5, 256);
            awaitApplied(total + 5, 30_000, f, g);
            System.out.println("[SEED-TEST] the copy finished before the source stopped: following leader " + now.id);
        }
    }

    @Test(timeout = 120_000)
    public void aStubSnapshotIsNotSeedable() {
        cluster.stubSnapshots = true;
        cluster.startAll();
        final ThreeMemberCluster.Node leader = cluster.awaitLeader(30_000);
        send(20, 256);
        awaitApplied(20, 30_000, 0, 1, 2);
        cluster.snapshot(leader, 20_000);
        final Run r = tool(List.of("describe", "--cluster-dir", cluster.clusterDir(leader.id).getPath(),
                "--archive-dir", cluster.archiveDir(leader.id).getPath(), "--engine", "core", "--cluster-id", "0",
                "--member-id", Integer.toString(leader.id)));
        assertEquals(r.toString(), SeedFromPeerTool.EXIT_REFUSED, r.exit);
        assertTrue(r.err, r.err.contains("is a stub snapshot (shadow snapshot mode)"));

        // and the identity: the source's mark file names another member
        final Run wrong = tool(List.of("describe", "--cluster-dir", cluster.clusterDir(leader.id).getPath(),
                "--archive-dir", cluster.archiveDir(leader.id).getPath(), "--engine", "core", "--cluster-id", "0",
                "--member-id", Integer.toString((leader.id + 1) % 3)));
        assertEquals(wrong.toString(), SeedFromPeerTool.EXIT_REFUSED, wrong.exit);
        assertTrue(wrong.err, wrong.err.contains("mismatched cluster/member id"));
    }
}
