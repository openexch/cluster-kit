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
    private final RecordingLogReader reader = new RecordingLogReader(dir);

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

    private void age(final long ms) throws IOException {
        Files.setLastModifiedTime(file.toPath(), FileTime.fromMillis(System.currentTimeMillis() - ms));
    }

    private long newest() {
        return reader.read().getLatestSnapshot(0).logPosition;
    }

    /** What a replica does in an hour of looks: one parse, and no direct buffer for each look. */
    @Test
    public void thousandsOfLooksTakeOneParse() throws Exception {
        age(60_000);
        assertEquals(2_000, newest());
        final long before = directBuffers();
        for (int i = 0; i < 10_000; i++) {
            assertEquals(2_000, newest());
        }
        assertEquals(1, reader.parses());
        assertTrue("direct buffers taken: " + (directBuffers() - before), directBuffers() - before < 100);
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
    public void aLaterChangeIsSeen() throws Exception {
        age(60_000);
        assertEquals(2_000, newest());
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
        age(60_000);
        assertEquals(2_000, newest());
        Files.delete(file.toPath());
        assertFalse(reader.exists());
        assertThrows(RuntimeException.class, reader::read);
    }
}
