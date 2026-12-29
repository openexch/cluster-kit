// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import org.agrona.BitUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.errors.ErrorLogReader;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.ToLongFunction;

/**
 * The room a start needs on the disk, looked at before Aeron opens a file. Aeron writes these files through a mapping, so
 * a full disk ends the process in the middle of a write. When that happens between the first write to a mark file and its
 * ready signal, the file says "in activation" for good and every later start is refused until an operator renames it.
 *
 * <p>What is counted is what Aeron 1.54.3 and this member write until the member is up, file by file, in blocks of the
 * file system, and summed for each file system the directories are on:</p>
 * <ul>
 *   <li>{@code archive-mark.dat}, {@code cluster-mark.dat} and {@code cluster-mark-service-0.dat} (8 KiB and the error
 *       buffer, 1 MiB by default), whether they are there or not: the first start leaves the error buffer a hole, and
 *       each later one writes it full of zeros while the file says "in activation". Java cannot ask how many blocks a
 *       file has, so a member whose files have them all is asked for up to 3 MiB more than it writes;</li>
 *   <li>{@code node-state.dat} (1 MiB), written whole when it is made, when it is not there yet or is shorter;</li>
 *   <li>the errors of the last run, which Aeron copies out of each mark file into a file of its own;</li>
 *   <li>{@code archive.catalog}, a sparse file: the entries of {@value #RECORDINGS} new recordings;</li>
 *   <li>the first block of each of these recordings: a segment file is sparse, its length is no room;</li>
 *   <li>{@code recording.log}: the entry of the new term;</li>
 *   <li>the member's own small files and the directories' new names;</li>
 *   <li>of an embedded media driver, whose directory is made again at each start: {@code cnc.dat} and the loss report,
 *       both written whole. Its log buffers are sparse, and the driver itself looks for their room.</li>
 * </ul>
 *
 * <p>On the file system of an archive the need lies above that archive's low storage threshold
 * ({@link Archive.Context#lowStorageSpaceThreshold}): with that much free or less Aeron begins no recording, so a member
 * would get as far as its log or its journals and end there, at every start. Archives that share a file system have the
 * highest of their thresholds in common.</p>
 *
 * <p>The log a member catches up with, the journals and the images are not counted: they are written through a channel,
 * whose failure ends the member after its mark files are ready, so that it starts again when there is room. A disk that
 * another program fills between this look and the ready signals is not covered. On a file system that copies on write a
 * file's own blocks do not hold its next write either.</p>
 */
final class StartRoom {

    static final String REASON = "NO_ROOM_TO_START";
    /** The log, two journals, two snapshots, an image, a marker and one more. */
    static final int RECORDINGS = 8;
    /** Aeron's own estimate of a catalog entry, {@code Catalog.DEFAULT_RECORD_LENGTH}. */
    private static final int CATALOG_ENTRY = 1_024;
    /** {@code ClusterMarkFile.HEADER_LENGTH} and {@code ArchiveMarkFile.HEADER_LENGTH}. */
    private static final int MARK_HEADER = 8 * 1_024;
    /** {@code NodeStateFile.MINIMUM_FILE_LENGTH}. */
    private static final int NODE_STATE = 1 << 20;
    /** The driver's default file page size, to which Aeron rounds a file's length. */
    private static final int PAGE = 4_096;
    /** Archive: format marker, host state and its new copy, boot record. Cluster: dropped entries, version, settings, off-box. */
    private static final int OWN_FILES = 4;
    private static final String CATALOG = "archive.catalog";
    static final String THRESHOLD = "low storage threshold of the archive ("
            + Archive.Configuration.LOW_STORAGE_SPACE_THRESHOLD_PROP_NAME + ")";

    /** One thing a start writes. */
    record Part(String what, File dir, long bytes) {
    }

    private final List<Part> parts = new ArrayList<>();
    /** For each archive its directory and its low storage threshold; not bytes that a start writes. */
    private final List<Part> thresholds = new ArrayList<>();

    /** What the start of this archive writes. */
    StartRoom archive(final Archive.Context ctx, final File archiveDir, final File markDir) {
        mark(new File(markDir, "archive-mark.dat"), ctx.errorBufferLength());
        thresholds.add(new Part(THRESHOLD, archiveDir, ctx.lowStorageSpaceThreshold()));
        final long entries = (long)RECORDINGS * CATALOG_ENTRY;
        add(CATALOG, archiveDir, entries + PAGE); // the entries can begin inside a block
        for (int i = 0; i < RECORDINGS; i++) {
            add("first block of a recording", archiveDir, 1);
        }
        own(archiveDir);
        return this;
    }

    /** What the start of the consensus module and its service writes. */
    StartRoom cluster(final File clusterDir) {
        mark(new File(clusterDir, "cluster-mark.dat"), ConsensusModule.Configuration.errorBufferLength());
        mark(new File(clusterDir, "cluster-mark-service-0.dat"), ClusteredServiceContainer.Configuration.errorBufferLength());
        whole(new File(clusterDir, "node-state.dat"), NODE_STATE);
        add("recording.log", clusterDir, 1);
        own(clusterDir);
        return this;
    }

    /** What an embedded driver writes when it starts; its directory's old files go first. */
    StartRoom driver(final MediaDriver.Context ctx) {
        final File dir = new File(ctx.aeronDirectoryName());
        final long values = ctx.counterValuesBufferLength();
        final long cnc = BitUtil.align((long)io.aeron.CncFileDescriptor.META_DATA_LENGTH + ctx.conductorBufferLength()
                + ctx.toClientsBufferLength() + io.aeron.driver.Configuration.countersMetadataBufferLength((int)values)
                + values + ctx.errorBufferLength(), PAGE);
        add("cnc.dat", dir, Math.max(0, cnc - new File(dir, "cnc.dat").length()));
        add("loss-report.dat", dir, Math.max(0, ctx.lossReportBufferLength() - new File(dir, "loss-report.dat").length()));
        return this;
    }

    private void own(final File dir) {
        for (int i = 0; i < OWN_FILES; i++) {
            add("own small file", dir, 1);
        }
        add("directory", dir, 1);
    }

    private void mark(final File file, final int errorBufferLength) {
        add(file.getName(), file.getParentFile(), BitUtil.align(MARK_HEADER + errorBufferLength, PAGE));
        final long errors = savedErrors(file);
        if (errors > 0) {
            add("errors of the last run in " + file.getName(), file.getParentFile(), errors);
        }
    }

    private void whole(final File file, final long length) {
        if (file.length() < length) {
            add(file.getName(), file.getParentFile(), length);
        }
    }

    private void add(final String what, final File dir, final long bytes) {
        parts.add(new Part(what, dir, bytes));
    }

    /** The length of the text {@code CommonContext.saveExistingErrors} writes for the errors in this mark file. */
    private static long savedErrors(final File mark) {
        if (mark.length() <= MARK_HEADER) {
            return 0;
        }
        // read and not mapped: on a full tmpfs even a look into a hole through a mapping ends in a fault
        try (RandomAccessFile file = new RandomAccessFile(mark, "r")) {
            final byte[] text = new byte[Math.toIntExact(file.length() - MARK_HEADER)];
            file.seek(MARK_HEADER);
            file.readFully(text);
            final UnsafeBuffer errors = new UnsafeBuffer(text);
            final long[] length = {0};
            if (ErrorLogReader.hasErrors(errors)) {
                length[0] = 64; // the closing line
                ErrorLogReader.read(errors, (count, first, last, error) -> length[0] += 128 + error.length());
            }
            return length[0];
        } catch (final IOException | RuntimeException unreadable) {
            return 0; // Aeron reads it again and says so
        }
    }

    List<Part> parts() {
        return List.copyOf(parts);
    }

    /** The need of one file system. */
    record Need(File dir, long bytes, long free, String what) {
    }

    /**
     * Why there is not enough room, or null.
     *
     * @param free the bytes this process may still write on the file system of a directory
     */
    Need missing(final ToLongFunction<File> free) throws IOException {
        final Map<FileStore, List<Part>> stores = new LinkedHashMap<>();
        for (final Part p : parts) {
            stores.computeIfAbsent(Files.getFileStore(existing(p.dir()).toPath()), k -> new ArrayList<>()).add(p);
        }
        for (final Map.Entry<FileStore, List<Part>> e : stores.entrySet()) {
            final long block = Math.max(PAGE, e.getKey().getBlockSize());
            final Map<String, Long> named = new LinkedHashMap<>();
            long need = 0;
            for (final Part t : thresholds) {
                if (Files.getFileStore(existing(t.dir()).toPath()).equals(e.getKey())) {
                    need = Math.max(need, (t.bytes() / block + 1) * block); // it refuses at the threshold too
                }
            }
            if (need > 0) {
                named.put(THRESHOLD, need);
            }
            for (final Part p : e.getValue()) {
                final long bytes = (p.bytes() + block - 1) / block * block;
                need += bytes;
                named.merge(p.what(), bytes, Long::sum);
            }
            final File dir = existing(e.getValue().get(0).dir());
            final long has = free.applyAsLong(dir);
            if (has < need) {
                return new Need(dir, need, has, named.toString());
            }
        }
        return null;
    }

    private static File existing(final File dir) {
        Path p = dir.getAbsoluteFile().toPath();
        while (!Files.exists(p) && p.getParent() != null) {
            p = p.getParent();
        }
        return p.toFile();
    }
}
