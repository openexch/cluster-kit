// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import org.agrona.IoUtil;
import org.junit.After;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class RecordingLogReaderTest {

    private final File dir = Files.createTempDirectory("recording-log-reader-").toFile();
    private final File file = new File(dir, RecordingLog.RECORDING_LOG_FILE_NAME);
    private long nowNs;
    private final RecordingLogReader reader = new RecordingLogReader(dir, () -> nowNs);

    public RecordingLogReaderTest() throws IOException {
        try (RecordingLog log = new RecordingLog(dir, true)) {
            log.appendTerm(7, 0, 0, 0);
            snapshot(log, 1_000);
            snapshot(log, 2_000);
        }
    }

    @After
    public void delete() {
        IoUtil.delete(dir, true);
    }

    private static void snapshot(final RecordingLog log, final long position) {
        log.appendSnapshot(8, 0, 0, position, 0, ConsensusModule.Configuration.SERVICE_ID);
        log.appendSnapshot(9, 0, 0, position, 0, 0);
    }

    /** The file has had the same time for so long that the time alone answers. */
    private void settle() {
        assertEquals(2_000, newest());
        nowNs += RecordingLogReader.SETTLED_NS + 1;
        assertEquals(2_000, newest());
    }

    private long newest() {
        return reader.read().getLatestSnapshot(0).logPosition;
    }

    /** What a replica does in an hour of looks: one parse, and no direct buffer for each look. */
    @Test
    public void thousandsOfLooksTakeOneParse() throws Exception {
        settle();
        final long before = directBuffers();
        for (int i = 0; i < 10_000; i++) {
            assertEquals(2_000, newest());
        }
        assertEquals(1, reader.parses());
        assertTrue("direct buffers taken: " + (directBuffers() - before), directBuffers() - before < 100);
    }

    /** Right after a change the time says nothing yet: the bytes are compared, and not parsed again. */
    @Test
    public void looksRightAfterAChangeTakeOneParse() {
        for (int i = 0; i < 100; i++) {
            assertEquals(2_000, newest());
        }
        assertEquals(1, reader.parses());
        try (RecordingLog log = new RecordingLog(dir, false)) {
            assertTrue(log.invalidateLatestSnapshot());
        }
        assertEquals(1_000, newest());
        assertEquals(2, reader.parses());
    }

    private static long directBuffers() {
        return ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
                .filter(p -> "direct".equals(p.getName())).findFirst().orElseThrow().getCount();
    }

    /** Aeron marks a snapshot invalid in its place: the size stays, and here the time of the change too. */
    @Test
    public void aChangeInTheGrainOfTheFilesTimeIsSeen() throws Exception {
        assertEquals(2_000, newest());
        final FileTime time = Files.getLastModifiedTime(file.toPath());
        final long size = file.length();
        try (RecordingLog log = new RecordingLog(dir, false)) {
            assertTrue(log.invalidateLatestSnapshot());
        }
        Files.setLastModifiedTime(file.toPath(), time);
        assertEquals(size, file.length());
        assertEquals(1_000, newest());
    }

    @Test
    public void aLaterChangeIsSeen() {
        settle();
        try (RecordingLog log = new RecordingLog(dir, false)) {
            assertTrue(log.invalidateLatestSnapshot());
        }
        assertEquals(1_000, newest());
        try (RecordingLog log = new RecordingLog(dir, false)) {
            snapshot(log, 3_000);
        }
        assertEquals(3_000, newest());
    }

    @Test
    public void aMissingFileIsNotTheOldAnswer() throws Exception {
        settle();
        Files.delete(file.toPath());
        assertFalse(reader.exists());
        assertThrows(RuntimeException.class, reader::read);
    }

    /** For somebody who asks at every look: the reader he keeps answers, and no direct buffer is taken. */
    @Test
    public void theTermsAreReadThroughTheReaderOfTheCaller() throws Exception {
        settle();
        final long before = directBuffers();
        for (int i = 0; i < 1_000; i++) {
            assertTrue(KnownTerms.read(dir, reader).any());
        }
        assertEquals(1, reader.parses());
        assertTrue("direct buffers taken: " + (directBuffers() - before), directBuffers() - before < 100);
    }
}
