// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.ElectionState;
import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.status.AtomicCounter;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** {@link DroppedEntries} and {@link DroppedEntriesStart} on three real members with the library as it is. */
public class DroppedEntriesClusterTest {
    private File baseDir;
    private ThreeMemberCluster cluster;
    /** The leader before, the member with the dropped entries, the third. */
    private int first;
    private int wrong;
    private int third;

    @Before
    public void setUp() throws Exception {
        baseDir = Files.createTempDirectory("kit-dropped-").toFile();
        cluster = new ThreeMemberCluster(baseDir);
        cluster.wireRetention = false;
        cluster.prunerSetup = p -> { };
        cluster.guardEntries = true;
    }

    @After
    public void tearDown() {
        cluster.close();
        org.agrona.IoUtil.delete(baseDir, true);
    }

    private void startAll() {
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            start(i);
        }
        cluster.awaitLeader(30_000);
    }

    private ThreeMemberCluster.Node start(final int id) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        return cluster.start(id, RejoinTestSetup.lifecycle("member" + id, n, 60_000));
    }

    private void send(final int count) {
        for (int i = 0; ; i++) {
            cluster.awaitLeader(60_000);
            try {
                cluster.reconnectClient();
                cluster.send(count, 256);
                break;
            } catch (final RuntimeException anotherElection) {
                // the leader this client found is gone again; the members are compared with each other, not with a count
                if (i == 5) {
                    throw anotherElection;
                }
            }
        }
        level(null);
    }

    /** Every running member in {@code ids} (null: all) has applied the same entries. */
    private void level(final int[] ids) {
        final int[] of = ids == null ? new int[] {0, 1, 2} : ids;
        ThreeMemberCluster.await("one state on every member: " + cluster.describe(), 60_000, () -> same(of));
    }

    private boolean same(final int[] of) {
        ThreeMemberCluster.CountingService a = null;
        for (final int i : of) {
            if (!cluster.node(i).running()) {
                continue;
            }
            final ThreeMemberCluster.CountingService s = cluster.node(i).service;
            if (a == null) {
                a = s;
            } else if (s.applied != a.applied || s.digest != a.digest || s.lastPosition != a.lastPosition) {
                return false;
            }
        }
        return true;
    }

    /** Leaves {@link #wrong} with applied entries that the two others never had, cut off, and the others level. */
    private void dropEntries(final Runnable whileItLeads) {
        first = cluster.awaitLeader(30_000).id;
        final int a = (first + 1) % 3;
        final int b = (first + 2) % 3;
        final int session = logSession(first);
        cluster.reconnectClient();
        cluster.client();
        cluster.node(a).muteLogSession = session;
        cluster.node(b).muteLogSession = session;
        cluster.send(200, 256);
        cluster.node(first).muteConsensus = true;
        ThreeMemberCluster.await("another leader: " + cluster.describe(), 40_000, () -> leads(a) || leads(b));
        wrong = leads(a) ? a : b;
        third = 3 - first - wrong;
        cluster.node(third).muteLog = true;
        final long before = cluster.node(wrong).service.applied;
        cluster.reconnectClient();
        cluster.send(20, 256);
        ThreeMemberCluster.await("it applies them: " + cluster.describe(), 10_000,
                () -> cluster.node(wrong).service.applied >= before + 20);
        if (whileItLeads != null) {
            whileItLeads.run();
        }
        cluster.node(wrong).cut = true;
        for (final int i : new int[] {first, third}) {
            cluster.node(i).muteConsensus = false;
            cluster.node(i).muteLog = false;
            cluster.node(i).muteLogSession = 0;
        }
        ThreeMemberCluster.await("a leader of the two others: " + cluster.describe(), 40_000,
                () -> leads(first) || leads(third));
        cluster.reconnectClient();
        cluster.send(5, 256);
        level(new int[] {first, third});
        assertNotEquals("the entries are dropped", cluster.node(first).service.digest,
                cluster.node(wrong).service.digest);
    }

    private boolean leads(final int id) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        return n.running() && n.isLeader() && n.electionState() == ElectionState.CLOSED.code();
    }

    private int logSession(final int leader) {
        return cluster.node(leader).service.logSession;
    }

    private void endsByItself() {
        final ThreeMemberCluster.Node n = cluster.node(wrong);
        final EngineLifecycle lifecycle = n.lifecycle;
        ThreeMemberCluster.await("the member to end by itself: " + cluster.describe() + " " + n.errors, 60_000,
                lifecycle::stopRequested);
        assertEquals(EngineLifecycle.Cause.FATAL, lifecycle.cause());
        assertEquals("one finding: " + n.findings, 1, n.findings.size());
        final DroppedEntries.Finding f = n.findings.get(0);
        assertTrue(f.toString(), f.base() < f.applied());
        assertEquals(List.of(), cluster.node(first).findings);
        assertEquals(List.of(), cluster.node(third).findings);
        System.out.println("FOUND " + f + " | " + n.log.stream().filter(l -> l.contains("CRITICAL")).toList());
    }

    private void repairedByARestart() {
        cluster.stop(wrong);
        cluster.node(wrong).findings.clear();
        start(wrong);
        send(20);
        for (int i = 0; i < 3; i++) {
            assertNull("member " + i, cluster.node(i).dropped.finding());
        }
    }

    private long latestSnapshot(final int id) {
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(id), false)) {
            final RecordingLog.Entry e = log.getLatestSnapshot(-1);
            return e == null ? -1 : e.logPosition;
        }
    }

    private void snapshotAll() {
        snapshotAll("");
    }

    private void snapshotAll(final String when) {
        final String asked = cluster.describe();
        long at = -1;
        try {
            cluster.snapshot(cluster.awaitLeader(30_000), 20_000);
            at = latestSnapshot(cluster.awaitLeader(5_000).id);
            final long of = at;
            ThreeMemberCluster.await("the snapshot at " + of + " on every member", 20_000,
                    () -> latestSnapshot(0) == of && latestSnapshot(1) == of && latestSnapshot(2) == of);
        } catch (final AssertionError late) {
            throw new AssertionError(late.getMessage() + " " + when + "\nWHEN ASKED " + asked + state(at), late);
        }
    }

    /** All that tells a member that is slow from one that is stuck, ended or not in the cluster: twice, 3 s apart. */
    private String state(final long snapshot) {
        final StringBuilder sb = new StringBuilder();
        for (int look = 1; look <= 2; look++) {
            for (int i = 0; i < 3; i++) {
                sb.append("\nLOOK ").append(look).append(' ');
                try {
                    memberState(sb, i, snapshot);
                } catch (final Exception e) {
                    sb.append(" (cannot be read: ").append(e).append(')');
                }
            }
            java.util.concurrent.locks.LockSupport.parkNanos(look == 1 ? 3_000_000_000L : 0);
        }
        for (int i = 0; i < 3; i++) {
            final ThreeMemberCluster.Node n = cluster.node(i);
            sb.append("\nmember ").append(i).append(" errors ").append(n.errors.size()).append(", the last: ");
            n.errors.stream().skip(Math.max(0, n.errors.size() - 6)).forEach(e -> sb.append("\n    ").append(e));
            sb.append("\nmember ").append(i).append(" log, the end:");
            n.log.stream().skip(Math.max(0, n.log.size() - 12)).forEach(l -> sb.append("\n    ").append(l));
            try (RecordingLog log = new RecordingLog(cluster.clusterDir(i), false)) {
                sb.append("\nmember ").append(i).append(" recording log, the end:");
                log.entries().stream().skip(Math.max(0, log.entries().size() - 8))
                        .forEach(e -> sb.append("\n    ").append(e));
            } catch (final Exception e) {
                sb.append(" (cannot be read: ").append(e).append(')');
            }
            try {
                sb.append("\nmember ").append(i).append(" recorded log ")
                        .append(java.util.Arrays.toString(cluster.logExtent(i)));
            } catch (final Exception e) {
                sb.append("\nmember ").append(i).append(" recorded log cannot be read: ").append(e);
            }
        }
        Thread.getAllStackTraces().forEach((t, stack) -> {
            if (t.getName().contains("consensus") || t.getName().contains("clustered-service")) {
                sb.append("\nTHREAD ").append(t.getName()).append(' ').append(t.getState());
                java.util.Arrays.stream(stack).limit(14).forEach(f -> sb.append("\n    ").append(f));
            }
        });
        return sb.append('\n').toString();
    }

    private void memberState(final StringBuilder sb, final int id, final long snapshot) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        sb.append("member ").append(id);
        if (!n.running()) {
            sb.append(" stopped");
            return;
        }
        final io.aeron.cluster.ConsensusModule.Context c = n.consensus();
        sb.append(latestSnapshot(id) == snapshot ? " HAS" : " HAS NOT").append(" the snapshot, latest ")
                .append(latestSnapshot(id)).append("; role ").append(c.clusterNodeRoleCounter().get())
                .append(" module ").append(io.aeron.cluster.ConsensusModule.State.get(c.moduleStateCounter()))
                .append(" election ").append(ElectionState.get(c.electionStateCounter()))
                .append(" elections ").append(c.electionCounter().get()).append(" term ").append(n.leadershipTermId())
                .append(" commit ").append(c.commitPositionCounter().get()).append(" snapshots ")
                .append(c.snapshotCounter().get()).append("; service role ").append(n.service.role)
                .append(" applied ").append(n.service.applied).append(" up to ").append(n.service.lastPosition)
                .append(" digest ").append(n.service.digest).append("; cut ").append(n.cut).append(" muted ")
                .append(n.muteLog).append("; finding ").append(n.dropped.finding()).append(" all ").append(n.findings)
                .append(" ending ").append(n.lifecycle.stopRequested()).append(' ').append(n.lifecycle.cause());
    }

    private void endsAndIsRepaired() {
        startAll();
        send(30);
        snapshotAll();
        send(10);
        dropEntries(null);
        final long good = latestSnapshot(wrong);
        cluster.node(wrong).cut = false;
        endsByItself();
        assertEquals("no snapshot of the wrong state", good, latestSnapshot(wrong));
        repairedByARestart();
    }

    @Test(timeout = 240_000)
    public void aReturningMemberWithDroppedEntriesEndsAndARestartRepairsIt() {
        endsAndIsRepaired();
    }

    @Test(timeout = 240_000)
    public void theRecordingLogAloneIsEnough() {
        cluster.reportCuts = false;
        endsAndIsRepaired();
    }

    /** The cluster asks for a snapshot again and again while the member returns. */
    private void snapshotWaits() {
        startAll();
        send(30);
        snapshotAll();
        dropEntries(null);
        final long good = latestSnapshot(wrong);
        final AtomicCounter toggle = ClusterControl.findControlToggle(
                cluster.awaitLeader(5_000).consensus().aeron().countersReader(), 0);
        cluster.node(wrong).cut = false;
        final EngineLifecycle lifecycle = cluster.node(wrong).lifecycle;
        int asked = 0;
        final long until = System.nanoTime() + 40_000_000_000L;
        while (!lifecycle.stopRequested() && System.nanoTime() < until) {
            if (toggle != null && !toggle.isClosed() && ClusterControl.ToggleState.SNAPSHOT.toggle(toggle)) {
                asked++;
            }
            Thread.onSpinWait();
        }
        endsByItself();
        assertTrue("snapshots were asked for", asked > 1);
        assertEquals("no snapshot of the wrong state", good, latestSnapshot(wrong));
        repairedByARestart();
    }

    @Test(timeout = 240_000)
    public void aWaitingSnapshotIsNotTakenOfTheWrongState() {
        snapshotWaits();
    }

    @Test(timeout = 240_000)
    public void aWaitingSnapshotIsNotTakenOnTheRecordingLogAlone() {
        cluster.reportCuts = false;
        snapshotWaits();
    }

    @Test(timeout = 240_000)
    public void theSnapshotTakenWhileItLedAloneIsSetAsideAndTheOlderOneIsUsed() {
        startAll();
        send(30);
        snapshotAll();
        dropEntries(() -> cluster.snapshot(cluster.node(wrong), 20_000));
        final long bad = latestSnapshot(wrong);
        assertTrue(bad > latestSnapshot(first));
        cluster.node(wrong).cut = false;
        endsByItself();
        cluster.stop(wrong);
        cluster.node(wrong).findings.clear();
        start(wrong);
        assertTrue(cluster.node(wrong).log.toString(),
                cluster.node(wrong).logged("the snapshot at " + bad + " of term"));
        assertEquals("the older one", latestSnapshot(first), latestSnapshot(wrong));
        send(20);
        assertNull(cluster.node(wrong).dropped.finding());
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(wrong), false)) {
            assertTrue("the entry is kept", log.entries().stream().anyMatch(e -> !e.isValid && e.logPosition == bad));
        }
    }

    /** {@code -Dleader.changes=120} for a long run. */
    private static final int LEADER_CHANGES = Integer.getInteger("leader.changes", 6);
    private static final int SNAPSHOT_EVERY = Integer.getInteger("snapshot.every", 20);

    @Test
    public void ordinaryLeaderChangesHaveNoFinding() {
        // as the engines do: a snapshot taken while a member is behind must not take the log that it still needs
        cluster.wireRetention = true;
        startAll();
        long cuts = 0;
        for (int round = 0; round < LEADER_CHANGES; round++) {
            send(20);
            final int l = cluster.awaitLeader(30_000).id;
            final ThreeMemberCluster.Node n = cluster.node(l);
            cluster.reconnectClient();
            cluster.client();
            if (round % 3 == 0) {
                cluster.stop(l);
            } else {
                // its last entries reach nobody and are cut at its return: applied never passed them
                cluster.node((l + 1) % 3).muteLog = true;
                cluster.node((l + 2) % 3).muteLog = true;
                cluster.send(10, 256);
                java.util.concurrent.locks.LockSupport.parkNanos(200_000_000L); // the leader records them
                n.cut = true;
                cluster.node((l + 1) % 3).muteLog = false;
                cluster.node((l + 2) % 3).muteLog = false;
            }
            ThreeMemberCluster.await("the next leader: " + cluster.describe(), 40_000,
                    () -> leads((l + 1) % 3) || leads((l + 2) % 3));
            if (round % 3 == 0) {
                start(l);
            } else {
                n.cut = false;
            }
            send(20);
            if (round % SNAPSHOT_EVERY == 2) {
                snapshotAll("in round " + round + ", member " + l + " led before it; " + round
                        + " leader changes before it had no finding");
                System.out.println("NO FINDING so far, leader changes: " + round);
            }
            for (int i = 0; i < 3; i++) {
                assertEquals("round " + round + " member " + i, List.of(), cluster.node(i).findings);
                assertFalse(cluster.node(i).lifecycle.stopRequested());
            }
        }
        for (int i = 0; i < 3; i++) {
            cuts += cluster.node(i).errors.stream()
                    .filter(e -> String.valueOf(e.getMessage()).contains(DroppedEntries.LOG_CUT_REPORT)).count();
        }
        assertTrue("the library cut a log", cuts > 0);
        System.out.println("NO FINDING, leader changes: " + LEADER_CHANGES + ", logs cut: " + cuts);
    }

    /** It starts again with the wrong snapshot before anything tells it so; the later term is learned after the start. */
    @Test(timeout = 240_000)
    public void aMemberRestartedBeforeItReturnsEndsAndTheNextStartIsGood() {
        startAll();
        send(30);
        snapshotAll();
        dropEntries(() -> cluster.snapshot(cluster.node(wrong), 20_000));
        final long bad = latestSnapshot(wrong);
        cluster.stop(wrong);
        cluster.node(wrong).cut = false;
        start(wrong);
        assertFalse("nothing refuses the snapshot yet", cluster.node(wrong).logged("the snapshot at " + bad));
        endsByItself();
        assertEquals("no newer snapshot", bad, latestSnapshot(wrong));
        repairedByARestart();
        assertTrue(cluster.node(wrong).logged("the snapshot at " + bad + " of term"));
        assertTrue(latestSnapshot(wrong) < bad);
    }

    /** The process is gone before the finding is written down. */
    @Test(timeout = 240_000)
    public void withoutTheMarkTheRecordingLogRefusesTheSnapshot() throws Exception {
        startAll();
        send(30);
        snapshotAll();
        dropEntries(() -> cluster.snapshot(cluster.node(wrong), 20_000));
        final long bad = latestSnapshot(wrong);
        cluster.node(wrong).cut = false;
        endsByItself();
        cluster.stop(wrong);
        // the library files the later term when the member follows; it may have ended a moment before that
        final DroppedEntriesMark.Line found = DroppedEntriesMark.open(cluster.clusterDir(wrong));
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(wrong), false)) {
            if (log.isUnknown(found.laterTerm())) {
                log.appendTerm(log.findLastTermRecordingId(), found.laterTerm(), found.base(), 1);
                log.force(2);
            }
        }
        assertTrue(Files.deleteIfExists(DroppedEntriesMark.file(cluster.clusterDir(wrong))));
        cluster.node(wrong).findings.clear();
        start(wrong);
        assertTrue(cluster.node(wrong).logged("the snapshot at " + bad + " of term"));
        send(20);
        assertNull(cluster.node(wrong).dropped.finding());
    }

    // ------------------------------------------------------------------------------------------------- a full disk

    /**
     * The cluster directory of the wrong member is on a file system of its own that has no byte left when the member
     * returns. Needs {@code -Ddropped.small.dir}, with an empty, small file system at {@code 0}, {@code 1} and
     * {@code 2} in it; {@link DroppedEntriesTest} has the cases that need none.
     */
    @Test(timeout = 240_000)
    public void onAFullDiskTheMemberEndsAndNeverComesBackWithTheWrongSnapshot() throws Exception {
        final String small = System.getProperty("dropped.small.dir");
        org.junit.Assume.assumeNotNull(small);
        for (int i = 0; i < 3; i++) {
            final java.nio.file.Path real = Files.createDirectories(java.nio.file.Path.of(small, i + "/cluster"));
            Files.createDirectories(cluster.memberDir(i).toPath());
            Files.createSymbolicLink(cluster.clusterDir(i).toPath(), real);
        }
        startAll();
        send(30);
        snapshotAll();
        dropEntries(() -> cluster.snapshot(cluster.node(wrong), 20_000));
        final long bad = latestSnapshot(wrong);
        final File filler = new File(small, wrong + "/filler");
        fill(filler);
        cluster.node(wrong).cut = false;
        endsByItself();
        final ThreeMemberCluster.Node n = cluster.node(wrong);
        final List<DroppedEntriesMark.Line> lines = DroppedEntriesMark.read(cluster.clusterDir(wrong));
        System.out.println("FULL, the end: " + lines + ", errors " + n.log.stream().filter(l -> l.contains("mark")).toList());
        assertEquals("the mark is written into the room kept for it", 1, lines.size());
        cluster.stop(wrong);
        assertEquals("no newer snapshot", bad, latestSnapshot(wrong));
        n.findings.clear();
        n.log.clear();
        // the library maps its mark file and dies on a full disk (SIGBUS); what the engine does before it is run alone
        cluster.startRule(wrong);
        System.out.println("FULL, the next start: from " + latestSnapshot(wrong) + " instead of " + bad + ", " + n.log);
        assertTrue("the wrong snapshot is not used", latestSnapshot(wrong) < bad);
        assertEquals(List.of(), n.findings);
        assertTrue(filler.delete());
        start(wrong);
        send(20);
        assertNull(n.dropped.finding());
        assertTrue("the state it goes on from is the older one, and is level with the others", same(new int[] {0, 1, 2}));
        noFinding("after the disk had room again");
    }

    private static void fill(final File file) throws java.io.IOException {
        try (java.io.FileOutputStream out = new java.io.FileOutputStream(file)) {
            for (int size = 4096; ; ) {
                out.write(new byte[size]);
            }
        } catch (final java.io.IOException full) {
            assertTrue(full.toString(), full.getMessage().contains("No space left"));
        }
    }

    // --------------------------------------------------------------------------- healthy members, never a finding

    private void noFinding(final String when) {
        for (int i = 0; i < 3; i++) {
            final ThreeMemberCluster.Node n = cluster.node(i);
            assertEquals(when + ", member " + i, List.of(), n.findings);
            if (n.running()) {
                n.dropped.check();
                assertFalse(when + ", member " + i, n.lifecycle.stopRequested());
            }
        }
    }

    private void changeLeader() {
        final int l = cluster.awaitLeader(40_000).id;
        cluster.stop(l);
        ThreeMemberCluster.await("the next leader: " + cluster.describe(), 40_000,
                () -> leads((l + 1) % 3) || leads((l + 2) % 3));
        start(l);
        send(20);
    }

    /**
     * The leader sends its termination position once, and a member takes it only in the leader's term. One that is still
     * on its way back is in an older term: it would stay up, and wait for a leader alone.
     */
    private void awaitAllInTheLeadersTerm() {
        ThreeMemberCluster.await("every member in the leader's term: " + cluster.describe(), 60_000, () -> {
            final ThreeMemberCluster.Node leader = cluster.leader();
            for (int i = 0; leader != null && i < ThreeMemberCluster.MEMBERS; i++) {
                final ThreeMemberCluster.Node n = cluster.node(i);
                if (n.electionState() != ElectionState.CLOSED.code()
                        || n.leadershipTermId() != leader.leadershipTermId()) {
                    return false;
                }
            }
            return leader != null;
        });
    }

    private void shutdownWithTheTool() {
        awaitAllInTheLeadersTerm();
        final java.io.ByteArrayOutputStream text = new java.io.ByteArrayOutputStream();
        assertTrue(text.toString(), io.aeron.cluster.ClusterTool.shutdown(
                cluster.clusterDir(cluster.awaitLeader(30_000).id), new java.io.PrintStream(text)));
        for (int i = 0; i < 3; i++) {
            final int id = i;
            ThreeMemberCluster.await("member " + i + " to stop", 60_000, () -> cluster.node(id).lifecycle.stopRequested());
            cluster.stop(i);
        }
    }

    @Test(timeout = 300_000)
    public void aShutdownByTheToolAndLeaderChangesAfterIt() {
        startAll();
        send(30);
        changeLeader();
        shutdownWithTheTool();
        startAll();
        send(20);
        noFinding("after the shutdown");
        for (int i = 0; i < 3; i++) {
            changeLeader();
            noFinding("leader change " + i);
        }
        snapshotAll();
        shutdownWithTheTool();
        startAll();
        send(20);
        noFinding("after the second shutdown");
    }

    @Test(timeout = 300_000)
    public void aMemberThatIsBackEarlierThanTheOthersAfterAShutdown() {
        startAll();
        send(30);
        final int early = (cluster.awaitLeader(30_000).id + 1) % 3;
        shutdownWithTheTool();
        start(early);
        java.util.concurrent.locks.LockSupport.parkNanos(6_000_000_000L);
        final int second = (early + 1) % 3;
        start(second);
        ThreeMemberCluster.await("a leader of two: " + cluster.describe(), 60_000, () -> leads(early) || leads(second));
        send(20);
        start((early + 2) % 3);
        send(20);
        noFinding("all back");
        changeLeader();
        changeLeader();
        noFinding("two leader changes later");
    }

    /**
     * What the seeders of a member copy and of a restore write: a new recording log with the terms below the copy's end,
     * without their ends, and then the snapshot; the recordings are those of {@code source}, which has ended.
     */
    private void seed(final int source, final int target) throws Exception {
        final File from = cluster.memberDir(source);
        final File to = cluster.memberDir(target);
        final RecordingLog.Entry module;
        final List<RecordingLog.Entry> entries;
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(source), false)) {
            module = log.getLatestSnapshot(-1);
            entries = log.entries().stream().filter(e -> e.isValid).toList();
        }
        if (source != target) {
            org.agrona.IoUtil.delete(new File(to, "archive"), true);
            copy(new File(from, "archive"), new File(to, "archive"));
        }
        final File clusterDir = cluster.clusterDir(target);
        assertTrue(new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).delete());
        try (RecordingLog log = new RecordingLog(clusterDir, true)) {
            for (final RecordingLog.Entry e : entries) {
                if (e.type == RecordingLog.ENTRY_TYPE_TERM) {
                    log.appendTerm(e.recordingId, e.leadershipTermId, e.termBaseLogPosition, e.timestamp);
                }
            }
            for (final int service : new int[] {0, -1}) {
                final RecordingLog.Entry e = entries.stream().filter(x -> x.type == RecordingLog.ENTRY_TYPE_SNAPSHOT
                        && x.logPosition == module.logPosition && x.serviceId == service).findFirst().orElseThrow();
                log.appendSnapshot(e.recordingId, e.leadershipTermId, e.termBaseLogPosition, e.logPosition, e.timestamp,
                        service);
            }
            log.force(2);
        }
    }

    private static void copy(final File from, final File to) throws Exception {
        assertTrue(to.mkdirs());
        for (final File f : from.listFiles()) {
            if (f.isFile()) {
                Files.copy(f.toPath(), new File(to, f.getName()).toPath());
            }
        }
    }

    @Test(timeout = 300_000)
    public void aMemberMadeAgainFromAnotherOne() throws Exception {
        startAll();
        send(30);
        changeLeader();
        changeLeader();
        snapshotAll();
        send(20);
        changeLeader();
        final int leader = cluster.awaitLeader(30_000).id;
        final int source = (leader + 1) % 3;
        final int target = (leader + 2) % 3;
        cluster.stop(target);
        send(20);
        cluster.stop(source); // its archive at rest; the copy is made while the leader waits
        seed(source, target);
        start(source);
        start(target);
        send(20);
        noFinding("made again");
        changeLeader();
        changeLeader();
        snapshotAll();
        noFinding("two leader changes later");
    }

    @Test(timeout = 300_000)
    public void aWholeClusterMadeAgainByARestore() throws Exception {
        startAll();
        send(30);
        changeLeader();
        snapshotAll();
        send(20);
        changeLeader();
        for (int i = 0; i < 3; i++) {
            cluster.stop(i);
        }
        // one timeline for all three; member 0's log is as long as any, or the longer end is an uncommitted one
        seed(0, 1);
        seed(0, 2);
        seed(0, 0);
        startAll();
        send(20);
        noFinding("restored");
        changeLeader();
        changeLeader();
        noFinding("two leader changes later");
    }

    // ------------------------------------------------------------------------------------ the log is cut by then

    /** Where a frame is, and what it says of itself. */
    private record Frame(long position, int session, int template, long term) {
        static final int NO_ENTRY = -1;
    }

    /** The messages of the cluster's log; the term is the first field of each. */
    private static final java.util.Set<Integer> LOG_MESSAGES = java.util.Set.of(
            io.aeron.cluster.codecs.SessionMessageHeaderDecoder.TEMPLATE_ID,
            io.aeron.cluster.codecs.TimerEventDecoder.TEMPLATE_ID,
            io.aeron.cluster.codecs.SessionOpenEventDecoder.TEMPLATE_ID,
            io.aeron.cluster.codecs.SessionCloseEventDecoder.TEMPLATE_ID,
            io.aeron.cluster.codecs.ClusterActionRequestDecoder.TEMPLATE_ID,
            io.aeron.cluster.codecs.NewLeadershipTermEventDecoder.TEMPLATE_ID);

    /**
     * The frames of the wrong member's log recording from {@code base} on, as they are in its files now, padding left
     * out. An entry is known by the leadership term it carries: the session id of a recorded frame is its
     * checksum in an archive that records with one.
     */
    private java.util.List<Frame> framesFrom(final long base) {
        final long recordingId;
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(wrong), false)) {
            recordingId = log.findLastTermRecordingId();
        }
        final java.util.List<Frame> frames = new java.util.ArrayList<>();
        final File[] segments = new File(cluster.memberDir(wrong), "archive").listFiles((d, name) ->
                name.startsWith(recordingId + "-") && name.endsWith(".rec"));
        for (final File segment : segments) {
            final long start = Long.parseLong(segment.getName().substring(segment.getName().indexOf('-') + 1,
                    segment.getName().length() - 4));
            if (start + segment.length() <= base) {
                continue;
            }
            try (java.nio.channels.FileChannel c = java.nio.channels.FileChannel.open(segment.toPath())) {
                final java.nio.ByteBuffer head = java.nio.ByteBuffer.allocate(48).order(java.nio.ByteOrder.LITTLE_ENDIAN);
                // to the end of the file, not to the first gap: what was there before the cut must be nowhere
                for (long at = Math.max(0, base - start); at + 48 <= segment.length(); at += 32) {
                    head.clear();
                    if (c.read(head, at) < 48) {
                        break;
                    }
                    // a frame names its stream and its own place in the term, which a piece of a message does not
                    if (head.getInt(0) > 0 && head.getShort(6) == 1 && head.getInt(16) == io.aeron.cluster
                            .ConsensusModule.Configuration.LOG_STREAM_ID_DEFAULT
                            && ((head.getInt(8) ^ (start + at)) & 0xFFFF) == 0) {
                        final int template = Short.toUnsignedInt(head.getShort(34));
                        final boolean entry = (head.get(5) & 0x80) != 0 && head.getInt(0) >= 48
                                && head.getShort(36) == io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_ID
                                && LOG_MESSAGES.contains(template);
                        frames.add(new Frame(start + at, head.getInt(12), template,
                                entry ? head.getLong(40) : Frame.NO_ENTRY));
                    }
                }
            } catch (final java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
        return frames;
    }

    private static java.util.Map<Long, Integer> byTerm(final java.util.List<Frame> frames) {
        final java.util.Map<Long, Integer> terms = new java.util.TreeMap<>();
        frames.forEach(f -> terms.merge(f.term(), 1, Integer::sum));
        return terms;
    }

    /** The finding that the stopped member would make when it hears of the term that the two others began without it. */
    private DroppedEntries.Finding asFoundLater() {
        final long term;
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(wrong), false)) {
            term = log.findLastTerm().leadershipTermId;
        }
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(first), false)) {
            final RecordingLog.Entry later = log.entries().stream().filter(e -> e.type == RecordingLog.ENTRY_TYPE_TERM
                    && e.leadershipTermId > term).findFirst().orElseThrow();
            return new DroppedEntries.Finding(term, cluster.node(wrong).service.lastPosition, later.leadershipTermId,
                    later.termBaseLogPosition);
        }
    }

    /**
     * Found, started again, a snapshot while it follows, killed before anybody called it ready, started again. At the
     * moment the mark says that the log is cut, no entry of the term it led is left in its files above the base.
     *
     * <p>The process that finds the entries has cut the log by then. So that a cut by the process that writes the line is
     * seen too, the member can be stopped with the entries still in its files, and the finding written for it.</p>
     *
     * @param behind another leader came while the member was away, so it copies the later term from the leader's archive
     * @param whole  the member is stopped while it leads, before its log is cut
     */
    private void theLogIsCutWhenTheMarkSaysSo(final boolean behind, final boolean whole) {
        startAll();
        send(30);
        snapshotAll();
        final java.util.List<Frame> led = new java.util.ArrayList<>();
        dropEntries(() -> {
            led.addAll(framesFrom(0));
            if (whole) {
                cluster.stop(wrong);
            }
        });
        cluster.node(wrong).cut = false;
        final File dir = cluster.clusterDir(wrong);
        final DroppedEntries.Finding f;
        if (whole) {
            f = asFoundLater();
            DroppedEntriesMark.append(dir, new DroppedEntriesMark.Line(f.term(), f.applied(), f.laterTerm(), f.base()));
        } else {
            endsByItself();
            f = cluster.node(wrong).findings.get(0);
            cluster.stop(wrong);
            cluster.node(wrong).findings.clear();
        }
        assertEquals(1, DroppedEntriesMark.uncut(dir).size());
        assertEquals("the dropped entries, and nothing else, were above the base while it led",
                java.util.Set.of(f.term()), byTerm(led.stream().filter(e -> e.position() >= f.base()).toList()).keySet());
        final java.util.Map<Long, Integer> before = byTerm(framesFrom(f.base()));
        if (whole) {
            assertEquals("they are there before the start", java.util.Set.of(f.term()), before.keySet());
        } else {
            assertFalse("cut by the process that found them: " + before, before.containsKey(f.term()));
        }
        if (behind) {
            final int l = cluster.awaitLeader(40_000).id;
            cluster.stop(l);
            start(l);
            cluster.awaitLeader(60_000);
            cluster.reconnectClient();
            cluster.send(5, 256);
            level(new int[] {first, third});
        }
        final java.util.List<Frame> at = new java.util.concurrent.CopyOnWriteArrayList<>();
        final java.util.concurrent.atomic.AtomicLong cutAtTerm = new java.util.concurrent.atomic.AtomicLong(-1);
        cluster.node(wrong).afterTerm = term -> {
            if (cutAtTerm.get() < 0 && DroppedEntriesMark.uncut(dir).isEmpty()) {
                at.addAll(framesFrom(f.base()));
                cutAtTerm.set(term);
            }
        };
        start(wrong);
        boolean copied = false;
        for (final long until = System.nanoTime() + 60_000_000_000L; cutAtTerm.get() < 0; ) {
            assertTrue("no cut: " + cluster.describe(), System.nanoTime() < until);
            copied |= cluster.node(wrong).electionState() == ElectionState.FOLLOWER_LOG_REPLICATION.code();
            Thread.onSpinWait();
        }
        final java.util.Map<Long, Integer> now = byTerm(at);
        System.out.println("CUT at the event of term " + cutAtTerm + ", " + f + ", entries above the base by term "
                + before + " before the start, " + now + " at the cut, copied from the leader's archive: "
                + copied + ", cut by " + (whole ? "this process" : "the one that found them"));
        // a finding made on the report of the cut alone names the next term, before the later one is known
        assertTrue("at the event of the later term", cutAtTerm.get() >= f.laterTerm());
        assertFalse("an entry of the dropped ones is in the files: " + at, now.containsKey(f.term()));
        assertTrue("the later term is there, and every frame says its term: " + at,
                !now.isEmpty() && now.keySet().stream().allMatch(term -> term > f.term()));
        if (behind) {
            assertTrue("by replication", copied);
        }

        send(20);
        snapshotAll();
        final long later = latestSnapshot(wrong);
        assertTrue(later > f.base());
        cluster.stop(wrong);
        assertEquals("never ready", f.base(), DroppedEntriesMark.open(dir).base());
        cluster.node(wrong).afterTerm = term -> { };
        start(wrong);
        assertEquals("the snapshot of the later term is used", later, latestSnapshot(wrong));
        send(20);
        assertTrue("its log is the cluster's again", cluster.clusterEnd(wrong) >= later);
        noFinding("after the second start");
        // and as it was without the line
        DroppedEntriesMark.append(dir, new DroppedEntriesMark.Line(f.term(), f.applied(), f.laterTerm(), f.base()));
        assertEquals("a finding after the line counts again", f.base(), cluster.clusterEnd(wrong));
    }

    @Test(timeout = 300_000)
    public void theLogIsCutWhenTheMarkSaysSo() {
        theLogIsCutWhenTheMarkSaysSo(false, false);
    }

    @Test(timeout = 300_000)
    public void theLogIsCutWhenTheMarkSaysSoAndTheLaterTermIsCopied() {
        theLogIsCutWhenTheMarkSaysSo(true, false);
    }

    @Test(timeout = 300_000)
    public void theLogIsCutWhenTheMarkSaysSoByTheSameProcess() {
        theLogIsCutWhenTheMarkSaysSo(false, true);
    }

    @Test(timeout = 300_000)
    public void theLogIsCutWhenTheMarkSaysSoByTheSameProcessAndTheLaterTermIsCopied() {
        theLogIsCutWhenTheMarkSaysSo(true, true);
    }
}
