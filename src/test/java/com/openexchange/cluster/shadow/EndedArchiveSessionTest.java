// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.ArchiveSessions;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import com.openexchange.cluster.StagingArchive;
import com.openexchange.cluster.member.ArmedWriter;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.testkit.NeverSchedulesScan;
import io.aeron.archive.client.AeronArchive;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The archive ends a control session whose client left half a term of answers unread. Here it writes one every
 * millisecond, so that a session on a 64 KiB term ends within a second in which nobody reads it; on a member it takes
 * minutes to a day, by the term.
 */
public class EndedArchiveSessionTest {

    private static final Map<String, String> FAST = Map.of("aeron.archive.session.liveness.check.interval", "1ms",
            "aeron.archive.connect.timeout", "1s", "aeron.archive.max.concurrent.recordings", "10");
    private static final String SHORT = "aeron:ipc?term-length=64k";
    private final Map<String, String> before = new HashMap<>();

    @Before
    public void fast() {
        FAST.forEach((key, value) -> before.put(key, System.setProperty(key, value)));
    }

    @After
    public void restore() {
        before.forEach((key, value) -> {
            if (value == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, value);
            }
        });
    }

    private static AeronArchive.Context context(final FloorRig rig) {
        // on the engine's Aeron client, as a member's housekeeping gets it
        return new AeronArchive.Context().aeron(rig.rig.fixture.aeron()).ownsAeronClient(false)
                .controlRequestChannel(SHORT).controlResponseChannel(SHORT);
    }

    /** The premise: a client that never reads loses its session, and says so. */
    @Test(timeout = 60_000)
    public void anUnreadSessionEnds() throws Exception {
        try (FloorRig rig = new FloorRig(true); AeronArchive client = AeronArchive.connect(context(rig))) {
            assertTrue(ArchiveSessions.read(client));
            await(() -> !client.controlResponsePoller().subscription().isConnected());
            assertFalse(ArchiveSessions.read(client));
            assertFalse(ArchiveSessions.read(client)); // no exception on a closed client either
        }
    }

    /**
     * The member's wakes are four seconds apart: every session of its own has ended at every wake. That takes
     * half a term of lines and the connect timeout; with a line every 2 ms instead of every one, two seconds were too few.
     */
    @Test(timeout = 180_000)
    public void aMemberPurgesAndWritesImagesAllTheSame() throws Exception {
        final BlockingQueue<ShadowWriter.WriteResult> written = new ArrayBlockingQueue<>(10);
        final long reopened = ArchiveSessions.reopenedTotal();
        try (FloorRig rig = new FloorRig(true)) {
            final MemberShadowHousekeeping hk = ShadowMemoryProcessTest.housekeeping(rig, "16",
                    () -> ShadowRig.GENESIS, context(rig), (request, result) -> written.add(result));
            final SnapshotLogPruner p = new SnapshotLogPruner(rig.clusterDir, context(rig),
                    0, () -> true).wake(() -> true).onWake(hk);
            PrunerSeams.retentionFloorGivenUp(p);
            PrunerSeams.paces(p, 4_000, 4_000).start();
            try {
                await(() -> ArmedWriter.isArmed(hk) && polls(rig) >= 2);
                // a loaded host writes the lines more slowly, so go on until enough sessions have ended
                for (int i = 1; i <= 3 || i <= 30 && ArchiveSessions.reopenedTotal() - reopened < 6; i++) {
                    Thread.sleep(2_500);
                    assertTrue(ArmedWriter.offer(hk, ShadowWriterThread.Request.of(
                            ShadowRig.image(ShadowRig.CHUNK, i), ShadowRig.ENGINE, ShadowKind.ALIGNED,
                            ShadowRig.cursor(100_000L * i), ShadowRig.ID)));
                    final ShadowWriter.WriteResult result = written.poll(20, TimeUnit.SECONDS);
                    assertTrue(String.valueOf(result), result != null && result.ok());
                    // a pass that this host holds up for a second loses its session in the middle; the next one works
                    await(() -> {
                        final String problem = String.valueOf(p.healthProblem()); // the rig has no members to ask
                        return !problem.contains("images") && !problem.contains("wake hook")
                                && !problem.contains("purge pass");
                    });
                }
                try (AeronArchive client = AeronArchive.connect(context(rig))) { // the rig's own session has ended too
                    assertTrue("a purge", client.getStartPosition(rig.logRecordingId) > 0);
                }
                // half an image with a number this writer has used: the housekeeping removes it while the process runs
                try (AeronArchive client = AeronArchive.connect(context(rig))) {
                    final ShadowWriter.WriteResult half = rig.rig.writer(client, ShadowRig.F1,
                            new ShadowWriter.Faults() {
                                @Override
                                public long offer(final io.aeron.ExclusivePublication publication,
                                                  final org.agrona.DirectBuffer buffer, final int offset,
                                                  final int length, final int messageIndex) {
                                    if (messageIndex == 1) {
                                        throw new IllegalStateException("half an image");
                                    }
                                    return publication.offer(buffer, offset, length);
                                }

                                @Override
                                public void beforePurge(final long recordingId) {
                                    throw new IllegalStateException("not by the write itself");
                                }
                            }).write(ShadowRig.image(ShadowRig.CHUNK, 99), ShadowRig.ENGINE, ShadowKind.ALIGNED,
                            ShadowRig.cursor(50_000), ShadowRig.ID);
                    assertEquals(half.toString(), ShadowWriter.Purge.Kind.PURGE_REFUSED, half.purge().kind());
                    await(() -> {
                        ArchiveSessions.read(client);
                        return client.listRecording(half.recordingId(), (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o,
                                                                        q) -> { }) == 0;
                    });
                }
                assertEquals(0L, (long) rig.hk.snapshot().getOrDefault("shadow_housekeeping_failures_total", 0L));
                assertTrue("housekeeping, pruner and writer", ArchiveSessions.reopenedTotal() - reopened >= 6);
            } finally {
                PrunerSeams.stopped(p);
                hk.close();
            }
        }
    }

    /**
     * The session ends inside a write, before its trailer and after it, more often than the archive runs recordings at
     * once. Each time that write fails, half an image is never taken for a whole one and the next write works on a new
     * session. In the end no number was used twice, nothing is left of the halves, and another recording still starts.
     */
    @Test(timeout = 170_000)
    public void sessionsThatEndInsideAWriteLeaveNothingBehind() throws Exception {
        final java.util.List<AeronArchive> clients = new java.util.ArrayList<>();
        final AeronArchive[] reader = {null};
        final boolean[] ends = {false, false}; // before the trailer, after it
        try (FloorRig floorRig = new FloorRig(true)) {
            final ShadowRig rig = floorRig.rig;
            final java.util.function.Supplier<AeronArchive> connect = () -> {
                clients.add(AeronArchive.connect(context(floorRig).messageTimeoutNs(2_000_000_000L)));
                return clients.get(clients.size() - 1);
            };
            final ShadowProducer producer = new ShadowProducer(ShadowRig.R3.clusterId(), ProducerKind.FOLLOWER, 1);
            final ShadowWriter w = rig.writer(connect.get(), producer, new ShadowWriter.Faults() {
                @Override
                public long offer(final io.aeron.ExclusivePublication publication, final org.agrona.DirectBuffer buffer,
                                  final int offset, final int length, final int messageIndex) {
                    if (ends[0] && messageIndex == 2) {
                        end();
                        throw new io.aeron.exceptions.TimeoutException("the write notices it here");
                    }
                    return publication.offer(buffer, offset, length);
                }

                @Override
                public void beforeStopRecording() {
                    if (ends[1]) {
                        end();
                    }
                }

                private void end() {
                    final AeronArchive client = clients.get(clients.size() - 1);
                    client.archiveProxy().closeSession(client.controlSessionId());
                }
            });
            w.reconnect(connect);
            int n = 0;
            for (int i = 0; i < 24; i++) {
                w.tend();
                ends[i % 2] = true;
                final ShadowWriter.WriteResult failed = write(w, ++n);
                ends[i % 2] = false;
                assertFalse(failed.toString(), failed.ok());
                if (i % 2 == 0) {
                    final ShadowCatalog catalog = catalog(floorRig, reader);
                    final ShadowEntry half = catalog.scan().entry(failed.recordingId());
                    assertFalse("half an image: " + half, half.state().usable());
                    assertFalse(catalog.verifyDeep(half).kind() == ShadowCatalog.DeepResult.Kind.VERIFIED);
                }
                await(() -> { // as the writer's thread does, once a second
                    w.tend();
                    return ArchiveSessions.read(clients.get(clients.size() - 1));
                });
                if (i >= 20) {
                    final ShadowWriter.WriteResult next = write(w, ++n);
                    assertTrue(next.toString(), next.ok());
                    final ShadowCatalog catalog = catalog(floorRig, reader);
                    assertEquals(ShadowCatalog.DeepResult.Kind.VERIFIED,
                            catalog.verifyDeep(catalog.scan().entry(next.recordingId())).kind());
                }
            }
            w.tend();
            final ShadowCatalog catalog = catalog(floorRig, reader);
            assertEquals("open recordings", 0, rig.recordingSubscriptions(reader[0]));
            final java.util.Set<Long> numbers = new java.util.HashSet<>();
            for (final ShadowEntry e : catalog.scan().all()) {
                assertTrue("used twice: " + e, numbers.add(e.alias().producerSeq()));
            }
            assertEquals(28, numbers.size());
            assertEquals(29, w.nextProducerSeq());
            catalog.verifyAllComplete();
            try (ShadowRetention retention = new ShadowRetention(catalog, floorRig.floor(), 100, floorRig.hk)) {
                assertEquals(12, new CrashedWriteSweep(producer, "[TEST]", System.out::println, null).sweep(catalog.scan(),
                        w.nextProducerSeq(), retention));
            }
            catalog.scan().all().forEach(e -> assertTrue("a half is left: " + e, e.state().usable()));
            try (AeronArchive member = AeronArchive.connect(context(floorRig));
                 io.aeron.Publication snapshot = member.addRecordedPublication("aeron:ipc?term-length=64k", 107)) {
                await(() -> io.aeron.archive.status.RecordingPos.findCounterIdBySession(
                        rig.fixture.aeron().countersReader(), snapshot.sessionId(), member.archiveId()) >= 0);
            }
        } finally {
            clients.forEach(org.agrona.CloseHelper::quietClose);
            org.agrona.CloseHelper.quietClose(reader[0]);
        }
    }

    /** On a session of its own: the one before has ended here, unread for as long as a write takes to give up. */
    private static ShadowCatalog catalog(final FloorRig rig, final AeronArchive[] reader) {
        org.agrona.CloseHelper.quietClose(reader[0]);
        reader[0] = AeronArchive.connect(context(rig));
        return rig.rig.catalog(reader[0], 0, ShadowRig.GENESIS, ShadowCatalog.DEFAULT_LIST_BATCH, java.util.Set.of(),
                ShadowReplay.Observer.NONE);
    }

    private static ShadowWriter.WriteResult write(final ShadowWriter w, final int n) {
        return w.write(ShadowRig.image(ShadowRig.CHUNK * 3, n), ShadowRig.ENGINE, ShadowKind.ALIGNED,
                ShadowRig.cursor(100_000L * n), ShadowRig.ID);
    }

    private static long polls(final FloorRig rig) {
        return rig.hk.snapshot().get("shadow_housekeeping_polls_total");
    }

    private static void await(final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + 30_000_000_000L;
        while (!done.getAsBoolean()) {
            assertTrue("in time", System.nanoTime() < deadline);
            Thread.sleep(20);
        }
    }

    /** A capture that copies files for long asks its staging archive nothing meanwhile. */
    @Test(timeout = 60_000)
    public void aStagingArchiveIsAskedAgainAfterALongCopy() throws Exception {
        final java.io.File root = java.nio.file.Files.createTempDirectory("ended-staging-").toFile();
        final long reopened = ArchiveSessions.reopenedTotal();
        try (StagingArchive staging = StagingArchive.launch(root, new com.openexchange.cluster.ArchiveDurability(0,
                com.openexchange.cluster.ArchiveDurability.Verify.RECENT, 2, 1L << 30),
                com.openexchange.cluster.ArchiveCredentialsRig.PEER.archiveSupplier())) {
            assertEquals(List.of(), staging.purgeAllExcept(-1));
            staging.archive().archiveProxy().closeSession(staging.archive().controlSessionId());
            Thread.sleep(1_000);
            assertEquals(List.of(), staging.purgeAllExcept(-1));
            assertEquals(1, ArchiveSessions.reopenedTotal() - reopened);
        } finally {
            org.agrona.IoUtil.delete(root, true);
        }
    }

    // ------------------------------------------------------------------------------------------------ who reads

    private static final String PKG = "com/openexchange/cluster/";
    /** Every class that opens an archive client, and who reads the client's session. */
    private static final Map<String, String> READERS = Map.ofEntries(
            Map.entry("SnapshotLogPruner", "the pruner at every wake; the leader's archive: for one question"),
            Map.entry("StagingArchive", "its next use, which opens a new one when it ended"),
            Map.entry("CatchupWatchdog", "opened for one diagnosis and closed"),
            Map.entry("journal/JournalRetentionAgent", "every pass lists; a failed pass opens a new one"),
            Map.entry("member/MemberShadowHousekeeping", "every wake; the writer's: its thread, once a second"),
            Map.entry("member/ShadowRestore", "open for the restore only; the tail replay reads it once a second"),
            Map.entry("replica/ReplicaFollower", "the reader's: once a second; the writer's: its thread, the same"),
            Map.entry("replica/ReplicaHousekeeping", "every pass"),
            Map.entry("replica/ReplicaProcess", "handed to the follower, which reads it once a second"),
            Map.entry("shadow/RemoteFloor", "listed every period while this member leads, closed when it does not"),
            Map.entry("shadow/ShadowPuller", "every pass; the sources' are listed every period, closed on a leader"),
            Map.entry("testkit/RecordedLogFixture", "a test's"));

    @Test
    public void everyArchiveClientOfTheKitHasAReader() {
        final NeverSchedulesScan.Report report = NeverSchedulesScan.scanDirectory(
                ShadowPackageScanTest.classesOf(ShadowCatalog.class), n -> n.startsWith(PKG),
                new NeverSchedulesScan.Rules(Set.of(), List.of(), Set.of(),
                        Map.of("io/aeron/archive/client/AeronArchive", Set.of("connect", "asyncConnect")),
                        Map.of(), Map.of()));
        final Map<String, String> found = new TreeMap<>();
        for (final NeverSchedulesScan.Finding f : report.findings()) {
            final String name = f.className().substring(PKG.length()).replaceAll("\\$.*", "");
            found.put(name, READERS.getOrDefault(name, "NOBODY: name who reads it"));
        }
        assertEquals(new TreeMap<>(READERS), found);
    }
}
