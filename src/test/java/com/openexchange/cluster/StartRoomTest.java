// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** A start without the room it needs is refused before Aeron opens a file, with an exit the unit starts again. */
public class StartRoomTest {

    private static final long MIB = 1L << 20;
    private ArchiveTestSupport a;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        a.firstBoot();
    }

    @After
    public void tearDown() {
        a.close();
    }

    /** Only what a start writes: the archive's own threshold is a test of its own. */
    private StartRoom room() {
        return room(0);
    }

    private StartRoom room(final long threshold) {
        return new StartRoom().archive(a.archiveContext().lowStorageSpaceThreshold(threshold), a.dir, a.dir);
    }

    private static long need(final StartRoom room) throws Exception {
        return room.missing(dir -> 0).bytes();
    }

    @Test
    public void belowTheNeedNothingIsOpenedAndTheExitIsOneThatIsStartedAgain() throws Exception {
        final long need = need(room(a.archiveContext().lowStorageSpaceThreshold()));
        final TreeMap<String, String> before = a.digests();
        for (final long free : new long[] {0, 4_096, need - 1}) {
            a.seams.free = dir -> free;
            final ArchiveBoot.Refused r = a.refused();
            assertEquals(StartRoom.REASON, r.reason());
            assertEquals(1, r.exitCode());
            assertTrue(r.line(), r.line().contains(" dir=" + a.dir) && r.line().contains(" free=" + free + " ")
                    && r.line().contains(" needed=" + need + " ") && r.line().contains("make room on this file system"));
            assertEquals("no file is touched", before, a.digests());
        }
        a.seams.free = dir -> need;
        a.prepare();
    }

    /**
     * With its low storage threshold free, or less, an archive begins no recording, and a member that needs one ends at
     * every start: the check asks for room above it, by the setting the archive has.
     */
    @Test
    public void theArchivesOwnThresholdIsAskedForAndNamed() throws Exception {
        assertEquals("Aeron's default", 128 * MIB, a.archiveContext().lowStorageSpaceThreshold());
        final long written = need(room(0));
        for (final long threshold : new long[] {128 * MIB, 5 * MIB}) {
            assertEquals("the setting counts", written + threshold, need(room(threshold)));
        }
        a.seams.free = dir -> 128 * MIB;
        final ArchiveBoot.Refused r = a.refused();
        assertEquals(StartRoom.REASON, r.reason());
        assertTrue(r.line(), r.line().contains("low_storage_threshold_of_the_archive"));

        final File other = new File(a.root, "journal");
        final long both = need(room(0).archive(new Archive.Context().archiveDir(other).lowStorageSpaceThreshold(0),
                other, other));
        assertEquals("two archives on one file system share the higher one", both + 9 * MIB,
                need(room(5 * MIB).archive(new Archive.Context().archiveDir(other).lowStorageSpaceThreshold(9 * MIB),
                        other, other)));
    }

    /** Off the archive's file system the cluster directory needs only its own files. */
    @Test
    public void anotherFileSystemIsNotAskedForTheThreshold() throws Exception {
        final File shm = new File("/dev/shm");
        org.junit.Assume.assumeTrue(shm.isDirectory()
                && !Files.getFileStore(shm.toPath()).equals(Files.getFileStore(a.dir.toPath())));
        final StartRoom room = room(128 * MIB).cluster(new File(shm, "start-room-" + System.nanoTime()));
        final StartRoom.Need need = room.missing(dir -> dir.equals(shm) ? 0 : Long.MAX_VALUE);
        assertEquals(shm, need.dir());
        assertTrue(need.toString(), need.bytes() < 4 * MIB && !need.what().contains("threshold"));
    }

    /**
     * The first start leaves the error buffers of its mark files as holes and the next one fills them, with each file "in
     * activation": a file of full length is not one that has its blocks.
     */
    @Test
    public void aLaterStartNeedsTheMarkFilesAgainAndLittleElse() throws Exception {
        final File cluster = Files.createDirectories(new File(a.root, "cluster").toPath()).toFile();
        final long first = need(room().cluster(cluster));
        assertTrue("the files Aeron makes whole: " + first, first > 4 * MIB && first < 5 * MIB);
        final long page = 4_096;
        Files.write(new File(a.dir, "archive-mark.dat").toPath(), new byte[(int)(MIB + 2 * page)]);
        Files.write(new File(cluster, "cluster-mark.dat").toPath(),
                new byte[8_192 + ConsensusModule.Configuration.errorBufferLength()]);
        Files.write(new File(cluster, "cluster-mark-service-0.dat").toPath(),
                new byte[8_192 + ClusteredServiceContainer.Configuration.errorBufferLength()]);
        Files.write(new File(cluster, "node-state.dat").toPath(), new byte[(int)MIB]);
        final long again = need(room().cluster(cluster));
        final long marks = 3 * (MIB + 2 * page);
        assertTrue("a member that ran before: " + again, again >= marks && again <= marks + 128 * 1_024);
        final long alone = need(new StartRoom().cluster(cluster));
        assertTrue("the cluster directory alone: " + alone,
                alone >= marks / 3 * 2 && alone <= marks / 3 * 2 + 32 * 1_024);
        System.out.println("[room] first start " + first + ", later starts " + again + " bytes");
    }

    /** What Aeron copies out of a mark file at the next start is counted. */
    @Test
    public void theErrorsOfTheLastRunNeedRoom() throws Exception {
        final File mark = new File(a.dir, "archive-mark.dat");
        final byte[] bytes = new byte[(int)(MIB + 8_192)];
        final org.agrona.concurrent.UnsafeBuffer b = new org.agrona.concurrent.UnsafeBuffer(java.nio.ByteBuffer
                .allocateDirect((int)MIB));
        final var log = new org.agrona.concurrent.errors.DistinctErrorLog(b, () -> 1_000L);
        for (int i = 0; i < 40; i++) {
            log.record(new IllegalStateException("x".repeat(1_000) + i));
        }
        Files.write(mark.toPath(), bytes);
        final long without = need(room());
        b.getBytes(0, bytes, 8_192, (int)MIB);
        Files.write(mark.toPath(), bytes);
        final java.io.ByteArrayOutputStream saved = new java.io.ByteArrayOutputStream();
        io.aeron.CommonContext.printErrorLog(b, new java.io.PrintStream(saved));
        assertTrue("saved " + saved.size() + ", counted " + (need(room()) - without),
                need(room()) - without >= saved.size() && need(room()) - without < saved.size() + 16_384);
    }

    /** Two directories on one file system need the sum; the second archive and an embedded driver count too. */
    @Test
    public void whatSharesAFileSystemIsSummed() throws Exception {
        final long one = need(room());
        final File other = new File(a.root, "journal");
        final Archive.Context second = new Archive.Context().archiveDir(other);
        final long both = need(room().archive(second, other, other));
        assertTrue(both + " > " + one, both > one);
        a.seams.free = dir -> both - 1;
        a.prepare();
        final ArchiveBoot.Options options = a.options().withSecondArchive(second);
        final ArchiveBoot.Refused r = org.junit.Assert.assertThrows(ArchiveBoot.Refused.class, () -> ArchiveBoot.prepare(
                a.archiveContext(), a.role, a.durability, "test", BuildInfo.unknown(), line -> { }, options));
        assertEquals(StartRoom.REASON, r.reason());

        final File driverDir = new File(a.root, "driver");
        final MediaDriver.Context ctx = new MediaDriver.Context().aeronDirectoryName(driverDir.getPath())
                .dirDeleteOnShutdown(true);
        final List<StartRoom.Part> parts = new StartRoom().driver(ctx).parts();
        try (MediaDriver driver = MediaDriver.launch(ctx)) {
            assertNotNull(driver);
            for (final StartRoom.Part p : parts) {
                assertEquals(p.what(), new File(driverDir, p.what()).length(), p.bytes());
            }
        }
        assertNull(new StartRoom().driver(ctx).missing(dir -> Long.MAX_VALUE));
    }
}
