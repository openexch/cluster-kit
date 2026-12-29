// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.NanoClock;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * Reads a cluster directory's {@code recording.log} for somebody who asks often, and parses it only when it changed.
 * Every {@link RecordingLog} takes a direct buffer that is given back at a garbage collection only, and a process that
 * makes little garbage collects hardly ever: a parse at every look grows it by megabytes a minute.
 *
 * <p>Aeron also changes entries in place (a snapshot that is invalidated), which leaves the size as it is, and the time
 * of a change has the grain of the file system. So size and time answer only when the bytes were compared
 * {@link #SETTLED_NS} after this time was first seen; until then every call reads the bytes and parses them again when
 * one is different.</p>
 */
public final class RecordingLogReader {

    /** Far above the grain of a file's modification time. */
    static final long SETTLED_NS = TimeUnit.SECONDS.toNanos(2);

    private final File clusterDir;
    private final File file;
    private final NanoClock clock;
    private RecordingLog kept;
    private long keptSize;
    private long keptModifiedNs;
    private long timeSeenNs;
    /** The time alone tells a change of the kept file: it was old when its bytes were compared. */
    private boolean keptSettled;
    /** The bytes read before the kept parse: what changed after them is seen at the next call. */
    private byte[] keptBytes = new byte[0];
    private byte[] nowBytes = new byte[0];
    private long parses;

    /** @param clock for how long the file's time has been the same; one that stands still reads the bytes every time */
    public RecordingLogReader(final File clusterDir, final NanoClock clock) {
        this.clusterDir = clusterDir;
        this.clock = clock;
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
        final long nowNs = clock.nanoTime();
        try {
            final BasicFileAttributes now = Files.readAttributes(file.toPath(), BasicFileAttributes.class);
            size = now.size();
            modifiedNs = now.lastModifiedTime().to(TimeUnit.NANOSECONDS);
        } catch (final IOException unreadable) {
            kept = null; // the parse says what is wrong
        }
        if (kept != null && keptSettled && size == keptSize && modifiedNs == keptModifiedNs) {
            return kept;
        }
        if (kept == null || modifiedNs != keptModifiedNs) {
            timeSeenNs = clock.nanoTime();
        }
        final boolean settled = nowNs - timeSeenNs > SETTLED_NS;
        final int length = size < 0 ? -1 : bytes();
        if (kept != null && length >= 0 && length == keptSize
                && Arrays.equals(nowBytes, 0, length, keptBytes, 0, length)) {
            keptSettled = settled;
            keptModifiedNs = modifiedNs;
            return kept;
        }
        kept = null;
        parses++;
        final RecordingLog fresh;
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            fresh = log;
        }
        if (length >= 0) {
            final byte[] spare = keptBytes;
            keptBytes = nowBytes;
            nowBytes = spare;
            kept = fresh;
            keptSize = length;
            keptModifiedNs = modifiedNs;
            keptSettled = false;
        }
        return fresh;
    }

    /** Reads the file into {@link #nowBytes}; its length, or -1 when it could not be read. */
    private int bytes() {
        try (FileInputStream in = new FileInputStream(file)) {
            int length = 0;
            while (true) {
                if (length == nowBytes.length) {
                    nowBytes = Arrays.copyOf(nowBytes, Math.max(8 * 1024, 2 * length));
                }
                final int n = in.read(nowBytes, length, nowBytes.length - length);
                if (n < 0) {
                    return length;
                }
                length += n;
            }
        } catch (final IOException unreadable) {
            return -1;
        }
    }

    /** How often the file was parsed. */
    synchronized long parses() {
        return parses;
    }
}
