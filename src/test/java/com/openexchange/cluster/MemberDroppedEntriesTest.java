// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.RecordingLog;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** What a member shows of a finding, and when it says that no majority is left. */
public class MemberDroppedEntriesTest {
    private static final Map<Integer, URI> OTHERS = Map.of(1, URI.create("http://one/ready"),
            2, URI.create("http://two/ready"));
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();
    private final Map<URI, String> answers = new ConcurrentHashMap<>();
    private final List<String> log = new CopyOnWriteArrayList<>();
    private final List<String> ended = new CopyOnWriteArrayList<>();
    private final NodeReadiness readiness = new NodeReadiness();
    private File dir;
    private MemberDroppedEntries member;

    @Before
    public void setUp() throws Exception {
        dir = folder.newFolder("cluster");
        try (RecordingLog r = new RecordingLog(dir, true)) {
            r.appendTerm(7, 3, 0, 1);
        }
        OTHERS.values().forEach(u -> answers.put(u, "role=LEADER recovery=ready"));
        member = member();
    }

    @After
    public void tearDown() {
        member.close();
    }

    private MemberDroppedEntries member() {
        return new MemberDroppedEntries(dir, 0, ended::add, readiness, OTHERS, answers::get, log::add);
    }

    /** The last line that begins so. The member's own thread looks too and may be the one that writes it. */
    private String line(final String begin) {
        final long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() - until < 0) {
            for (int i = log.size() - 1; i >= 0; i--) {
                if (log.get(i).startsWith(begin)) {
                    return log.get(i);
                }
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("no line begins with '" + begin + "': " + log);
    }

    /** The member's own thread may be in a look that began before the answers changed, and end it after this one. */
    private void lookUntil(final String gauge) {
        final long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        do {
            member.look();
            if (member.metrics("x").contains(gauge)) {
                return;
            }
        } while (System.nanoTime() - until < 0);
        throw new AssertionError("never " + gauge + member.metrics("x"));
    }

    private void find() {
        member.guard().newTerm(3, 0, 96);
        member.guard().entry(1000);
        assertThrows(DroppedEntries.Stop.class, () -> member.guard().newTerm(4, 960, 1056));
    }

    @Test
    public void aFindingEndsTheMemberAndIsShown() {
        assertTrue(member.metrics("x").contains("x_dropped_entries_open 0\n"));
        assertFalse(readiness.describe().contains(MemberDroppedEntries.TOKEN));
        find();
        assertEquals(1, ended.size());
        assertTrue(ended.get(0), ended.get(0).contains("applied=1000 in term=3") && ended.get(0).contains("base=960"));
        final String text = readiness.describe();
        assertTrue(text, text.contains("recovery=needs-reseed:dropped-entries")
                && text.contains("dropped-entries=term:3,applied:1000,later-term:4,base:960"));
        assertTrue(member.metrics("x").contains("x_dropped_entries_open 1\n"));
        assertTrue(member.metrics("x").contains("x_dropped_entries_found 1\n"));
        member.look();
        assertTrue("the two others are a majority", member.metrics("x").contains("_no_majority 0\n"));
    }

    @Test
    public void aSecondMemberWithAFindingIsNamedWithBothPositions() {
        find();
        answers.put(OTHERS.get(2), "role=null recovery=starting dropped-entries=term:3,applied:900,later-term:4,base:800");
        lookUntil("_no_majority 1\n");
        final String line = line("CRITICAL: two members hold dropped entries, no majority");
        assertTrue(line, line.contains("applied:1000") && line.contains("applied:900") && !line.contains("member 1"));
        answers.put(OTHERS.get(2), "recovery=ready");
        lookUntil("_no_majority 0\n");
    }

    @Test
    public void aMemberThatDoesNotAnswerIsNotCalledWrong() {
        find();
        answers.remove(OTHERS.get(1));
        member.look();
        final String line = line("CRITICAL: no majority: member 0");
        assertTrue(line, line.contains("member 1 does not answer"));
    }

    @Test
    public void withoutAFindingNobodyIsAsked() throws Exception {
        answers.clear();
        Thread.sleep(50);
        assertEquals(List.of(), log);
        assertTrue(member.metrics("x").contains("_no_majority 0\n"));
    }

    @Test
    public void theNextStartShowsItUntilTheMemberIsReady() {
        find();
        member.close();
        assertEquals(960, DroppedEntriesMark.open(dir).base());
        final NodeReadiness next = new NodeReadiness();
        member = new MemberDroppedEntries(dir, 0, ended::add, next, OTHERS, answers::get, log::add);
        assertTrue(next.describe().contains("dropped-entries=term:3,applied:1000"));
        assertTrue(member.metrics("x").contains("x_dropped_entries_open 1\n"));
        assertTrue(DroppedEntriesMark.ready(dir, () -> false));
        assertNull(DroppedEntriesMark.open(dir));
        assertEquals("the mark still refuses its snapshots", 1, DroppedEntriesMark.read(dir).size());
        member.close();
        member = new MemberDroppedEntries(dir, 0, ended::add, new NodeReadiness(), OTHERS, answers::get, log::add);
        assertTrue(member.metrics("x").contains("x_dropped_entries_open 0\n"));
        assertTrue(member.metrics("x").contains("x_dropped_entries_found 1\n"));
    }

    /** A member becomes ready and finds dropped entries at the same moment, many times: the finding stays open. */
    @Test(timeout = 60_000)
    public void aFindingAtTheMomentTheMemberIsReadyStaysOpen() throws Exception {
        for (int i = 0; i < 300; i++) {
            final File d = folder.newFolder();
            final java.util.concurrent.atomic.AtomicBoolean finding = new java.util.concurrent.atomic.AtomicBoolean();
            DroppedEntriesMark.append(d, new DroppedEntriesMark.Line(1, 20, 2, 10));
            final java.util.concurrent.CyclicBarrier both = new java.util.concurrent.CyclicBarrier(2);
            final Thread ready = new Thread(() -> {
                await(both);
                DroppedEntriesMark.ready(d, finding::get);
            });
            ready.start();
            await(both);
            finding.set(true); // as the guard does, before its line
            DroppedEntriesMark.append(d, new DroppedEntriesMark.Line(3, 40, 4, 30));
            ready.join();
            assertEquals("round " + i, 2, DroppedEntriesMark.read(d).size());
            assertEquals("round " + i, 30, DroppedEntriesMark.open(d).base());
        }
    }

    private static void await(final java.util.concurrent.CyclicBarrier barrier) {
        try {
            barrier.await();
        } catch (final Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    public void readyWritesNothingOnceThereIsAFinding() {
        DroppedEntriesMark.append(dir, new DroppedEntriesMark.Line(1, 20, 2, 10));
        assertFalse(DroppedEntriesMark.ready(dir, () -> true));
        assertEquals(10, DroppedEntriesMark.open(dir).base());
    }

    @Test
    public void theOthersAreAskedAtTheirProbePorts() {
        assertEquals(Map.of(0, URI.create("http://10.0.0.1:9006/ready"), 2, URI.create("http://10.0.0.3:9206/ready")),
                MemberDroppedEntries.others(List.of("10.0.0.1", "10.0.0.2", "10.0.0.3"), 1, i -> 9_006 + 100 * i));
    }

    @Test
    public void theLineIsPrintedOnceAndEveryErrorGoesOn() {
        final List<Throwable> next = new CopyOnWriteArrayList<>();
        final org.agrona.ErrorHandler handler = member.errorHandler(next::add);
        final Throwable other = new IllegalStateException("another");
        handler.onError(other);
        assertEquals(List.of(other), next);
        find();
        assertEquals(1, log.stream().filter(l -> l.startsWith("CRITICAL: member 0 holds dropped entries: applied=1000"))
                .count());
    }

    /** Where the lines go can be on the same full disk. */
    @Test
    public void aLineThatCannotBeWrittenDoesNotKeepTheMemberUp() {
        member.close();
        member = new MemberDroppedEntries(dir, 0, ended::add, readiness, OTHERS, answers::get, line -> {
            throw new java.io.UncheckedIOException(new java.io.IOException("No space left on device"));
        });
        find();
        assertEquals(1, ended.size());
        assertTrue(readiness.describe().contains("recovery=needs-reseed:dropped-entries"));
        assertFalse(readiness.ready());
    }

    /** The start could not write the mark: the held member still shows that it has a finding. */
    @Test(timeout = 30_000)
    public void aHeldMemberWithoutAMarkShowsItsFinding() throws Exception {
        final EngineLifecycle lifecycle = RejoinTestSetup.lifecycle("held",
                new ThreeMemberCluster(folder.newFolder()).node(0), 60_000);
        final int port;
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            port = s.getLocalPort();
        }
        final Thread main = new Thread(() -> member.holdForRepair(new ArchiveBoot.Refused(
                DroppedEntriesStart.NEEDS_REPAIR, ArchiveRole.CORE, dir, "snapshot_position=1000 older_snapshot=none",
                null), lifecycle, new BuildInfo("9.9.9", "abc1234"), "core", port));
        main.start();
        final java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
        ThreeMemberCluster.await("the endpoint", 10_000, () -> status(http, port, "/health") == 200);
        final String text = http.send(java.net.http.HttpRequest.newBuilder(URI.create("http://localhost:" + port
                + "/ready")).build(), java.net.http.HttpResponse.BodyHandlers.ofString()).body();
        assertTrue(text, text.contains("dropped-entries=snapshot_position:1000"));
        assertTrue(member.metrics("core").contains("core_dropped_entries_open 1\n"));
        lifecycle.fatal(1, "the test ends it");
        main.join(10_000);
        assertFalse(main.isAlive());
    }

    /** Stays up without joining: alive, not ready, says why, until the process is told to stop. */
    @Test(timeout = 30_000)
    public void aMemberWithoutAGoodSnapshotIsHeldForItsRepair() throws Exception {
        find();
        member.close();
        member = member();
        final int port;
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            port = s.getLocalPort();
        }
        final ThreeMemberCluster.Node n = new ThreeMemberCluster(folder.newFolder()).node(0);
        final EngineLifecycle lifecycle = RejoinTestSetup.lifecycle("held", n, 60_000);
        final Thread main = new Thread(() -> {
            try {
                member.holdForRepair(new ArchiveBoot.Refused(DroppedEntriesStart.NEEDS_REPAIR, ArchiveRole.CORE, dir,
                        "older_snapshot=none", null), lifecycle, new BuildInfo("9.9.9", "abc1234"), "core", port);
            } catch (final Exception e) {
                ended.add(e.toString());
            }
        });
        ended.clear();
        main.start();
        final java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
        ThreeMemberCluster.await("the endpoint", 10_000, () -> status(http, port, "/health") == 200);
        assertEquals(503, status(http, port, "/ready"));
        final String text = http.send(java.net.http.HttpRequest.newBuilder(URI.create("http://localhost:" + port
                + "/ready")).build(), java.net.http.HttpResponse.BodyHandlers.ofString()).body();
        assertTrue(text, text.contains("needs-repair:dropped-entries") && text.contains("dropped-entries=term:3"));
        assertEquals(200, status(http, port, "/metrics"));
        assertTrue(main.isAlive());
        lifecycle.fatal(1, "the test ends it");
        main.join(10_000);
        assertFalse(main.isAlive());
        assertEquals(List.of(), ended);
    }

    private static int status(final java.net.http.HttpClient http, final int port, final String path) {
        try {
            return http.send(java.net.http.HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
                    java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (final Exception notYet) {
            return -1;
        }
    }

    private static void observeReady(final NodeReadiness r) {
        r.tick();
        r.observe(42, 7, 2, io.aeron.cluster.service.Cluster.Role.FOLLOWER, 100, 100, true, true, 0);
    }

    /** The member is ready, and the line that says so cannot be written: the finding is open until it is on the disk. */
    @Test(timeout = 30_000)
    public void theFindingStaysOpenUntilItsEndIsOnTheDisk() throws Exception {
        find();
        member.close();
        log.clear();
        final File file = DroppedEntriesMark.file(dir).toFile();
        assertTrue(file.setWritable(false));
        org.junit.Assume.assumeFalse("this user may write everywhere", java.nio.file.Files.isWritable(file.toPath()));
        final NodeReadiness next = new NodeReadiness();
        next.started();
        observeReady(next);
        assertTrue(next.ready());
        member = new MemberDroppedEntries(dir, 0, ended::add, next, OTHERS, answers::get, log::add);
        ThreeMemberCluster.await("it says so", 10_000, () -> log.stream().anyMatch(l -> l.contains("could not be written")));
        Thread.sleep(2 * MemberDroppedEntries.ASK_MS);
        observeReady(next);
        assertTrue(member.metrics("x").contains("x_dropped_entries_open 1\n"));
        assertTrue(next.describe().contains(MemberDroppedEntries.TOKEN));
        assertEquals("said once: " + log, 1, log.stream().filter(l -> l.contains("could not be written")).count());
        assertTrue(file.setWritable(true));
        ThreeMemberCluster.await("the line", 10_000, () -> {
            observeReady(next);
            return member.metrics("x").contains("x_dropped_entries_open 0\n");
        });
        assertNull(DroppedEntriesMark.open(dir));
        assertFalse(next.describe().contains(MemberDroppedEntries.TOKEN));
    }

    /** The mark cannot say that the log is cut: the member ends, and is not ready in the meantime. */
    @Test
    public void aMemberThatCannotSayThatItsLogIsCutEnds() {
        find();
        member.close();
        ended.clear();
        member = member();
        final File file = DroppedEntriesMark.file(dir).toFile();
        assertTrue(file.setWritable(false));
        org.junit.Assume.assumeFalse("this user may write everywhere", java.nio.file.Files.isWritable(file.toPath()));
        assertThrows(DroppedEntries.Stop.class, () -> member.guard().newTerm(4, 960, 1056));
        assertTrue(file.setWritable(true));
        assertEquals(ended.toString(), 1, ended.size());
        assertTrue(ended.get(0), ended.get(0).contains("cannot say that this member's log is cut"));
        assertTrue(log.toString(), log.stream().anyMatch(l -> l.startsWith("CRITICAL: member 0 ends")));
        assertThrows(DroppedEntries.Stop.class, () -> member.guard().entry(1100));
        assertTrue(member.metrics("x").contains("x_dropped_entries_open 1\n"));
    }

    /** One line that nobody can read: the member stays up, says so at its probe port, and does not join. */
    @Test(timeout = 30_000)
    public void aMarkThatCannotBeReadHoldsTheMember() throws Exception {
        find();
        member.close();
        java.nio.file.Files.writeString(DroppedEntriesMark.file(dir), "something else\n");
        member = member();
        final EngineLifecycle lifecycle = RejoinTestSetup.lifecycle("held",
                new ThreeMemberCluster(folder.newFolder()).node(0), 60_000);
        final int port;
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            port = s.getLocalPort();
        }
        final Thread main = new Thread(() -> member.holdForRepair(new ArchiveBoot.Refused(
                DroppedEntriesStart.MARK_UNREADABLE, ArchiveRole.CORE, dir, DroppedEntriesMark.unreadable(dir), null),
                lifecycle, new BuildInfo("9.9.9", "abc1234"), "core", port));
        main.start();
        final java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
        ThreeMemberCluster.await("the endpoint", 10_000, () -> status(http, port, "/health") == 200);
        assertEquals(503, status(http, port, "/ready"));
        final String text = http.send(java.net.http.HttpRequest.newBuilder(URI.create("http://localhost:" + port
                + "/ready")).build(), java.net.http.HttpResponse.BodyHandlers.ofString()).body();
        assertTrue(text, text.contains("needs-repair:dropped-entries dropped-entries=mark_unreadable:")
                && text.contains("something_else"));
        assertTrue(member.metrics("core").contains("core_dropped_entries_open 1\n"));
        lifecycle.fatal(1, "the test ends it");
        main.join(10_000);
        assertFalse(main.isAlive());
    }
}
