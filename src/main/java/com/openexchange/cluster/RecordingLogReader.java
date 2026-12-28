// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.RecordingLog;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.concurrent.TimeUnit;

/**
 * Reads a cluster directory's {@code recording.log} for somebody who asks often, and parses it only when it changed.
 * Every {@link RecordingLog} takes a direct buffer that is given back at a garbage collection only, and a process that
 * makes little garbage collects hardly ever: a parse at every look grows it by megabytes a minute.
 *
 * <p>Aeron also changes entries in place (a snapshot that is invalidated), which leaves the size as it is, and the time
 * of a change has the grain of the file system. So a parse is kept only when the file had not changed for
 * {@link #SETTLED_NS} before it; until then every call parses again.</p>
 */
public final class RecordingLogReader {

    /** Far above the grain of a file's modification time. */
    static final long SETTLED_NS = TimeUnit.SECONDS.toNanos(2);

    private final File clusterDir;
    private final File file;
    private RecordingLog kept;
    private long keptSize;
    private long keptModifiedNs;
    private long parses;

    public RecordingLogReader(final File clusterDir) {
        this.clusterDir = clusterDir;
        this.file = new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME);
    }

    public boolean exists() {
        return file.exists();
    }

    /**
     * The log as it is now: closed, its entries in memory, to be read and not changed.
     *
     * @throws RuntimeException as the constructor of {@link RecordingLog}, for a missing file too
     */
    public synchronized RecordingLog read() {
        long size = -1;
        long modifiedNs = 0;
        final long nowNs = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis());
        try {
            final BasicFileAttributes now = Files.readAttributes(file.toPath(), BasicFileAttributes.class);
            size = now.size();
            modifiedNs = now.lastModifiedTime().to(TimeUnit.NANOSECONDS);
        } catch (final IOException unreadable) {
            kept = null; // the parse says what is wrong
        }
        if (kept != null && size == keptSize && modifiedNs == keptModifiedNs) {
            return kept;
        }
        kept = null;
        parses++;
        final RecordingLog fresh;
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            fresh = log;
        }
        if (size >= 0 && nowNs - modifiedNs > SETTLED_NS) {
            kept = fresh;
            keptSize = size;
            keptModifiedNs = modifiedNs;
        }
        return fresh;
    }

    /** How often the file was parsed. */
    synchronized long parses() {
        return parses;
    }
}
