// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.CatalogFixture;
import io.aeron.archive.CatalogView;
import io.aeron.archive.checksum.Checksums;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.BitUtil;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Archives built by hand for the archive boot tests: Aeron's own catalog ({@link CatalogFixture}), segment files
 * with frames the way the recorder writes them (CRC-32C of {@code [frame+32, frame+aligned)} in the session id field,
 * padding frames header only), a boot id file the test controls, and an embedded archive to boot on the result.
 */
final class ArchiveTestSupport implements AutoCloseable {
    static final int TERM = 64 * 1024;
    static final int SEGMENT = 4 * TERM;
    static final int MTU = 1408;
    static final int INITIAL_TERM_ID = 5;
    static final int LOG_STREAM = 100;

    /** Term and segment length of the recordings this support builds (per test). */
    int term = TERM;
    int segment = SEGMENT;
    final File root;
    final File dir;
    final Path bootIdFile;
    final List<String> lines = new ArrayList<>();
    final ArchiveBoot.Seams seams = new ArchiveBoot.Seams();
    ArchiveDurability durability = durability(0);
    File clusterDir;
    ArchiveRole role = ArchiveRole.STAGING;
    ArchiveBoot.PeerLogStarts peers;
    java.util.Set<String> proven = java.util.Set.of();

    ArchiveTestSupport() throws IOException {
        root = Files.createTempDirectory("archive-boot-").toFile();
        dir = new File(root, "archive");
        bootIdFile = root.toPath().resolve("boot_id");
        setBootId(UUID.randomUUID().toString());
    }

    /** The four durability settings as system properties, the values every profile carries. */
    static void setDurabilityProperties() {
        System.setProperty(ArchiveDurability.FILE_SYNC_LEVEL_PROP, "0");
        System.setProperty(ArchiveDurability.HOST_RESTART_VERIFY_PROP, "recent");
        System.setProperty(ArchiveDurability.HOST_RESTART_MIN_SEGMENTS_PROP, "2");
        System.setProperty(ArchiveDurability.EVIDENCE_MAX_BYTES_PROP, "268435456");
    }

    static void clearDurabilityProperties() {
        System.clearProperty(ArchiveDurability.FILE_SYNC_LEVEL_PROP);
        System.clearProperty(ArchiveDurability.HOST_RESTART_VERIFY_PROP);
        System.clearProperty(ArchiveDurability.HOST_RESTART_MIN_SEGMENTS_PROP);
        System.clearProperty(ArchiveDurability.EVIDENCE_MAX_BYTES_PROP);
    }

    static ArchiveDurability durability(final int level) {
        return new ArchiveDurability(level, ArchiveDurability.Verify.RECENT, 2, 1L << 30);
    }

    void setBootId(final String id) throws IOException {
        Files.writeString(bootIdFile, id + "\n");
    }

    /** A host restart as the archive sees it: another kernel boot id. */
    void hostRestart() throws IOException {
        setBootId(UUID.randomUUID().toString());
    }

    ArchiveBoot.Options options() {
        ArchiveBoot.Options o = ArchiveBoot.Options.defaults().withBootIdFile(bootIdFile).withSeams(seams)
                .withContinuityProven(proven);
        if (clusterDir != null) {
            o = o.withClusterDir(clusterDir);
        }
        if (peers != null) {
            o = o.withPeerLogStarts(peers);
        }
        return o;
    }

    Archive.Context archiveContext() {
        return new Archive.Context().archiveDir(dir);
    }

    /** {@link ArchiveBoot#prepare} as an engine calls it; the lock is released before returning. */
    ArchiveBoot.TailReport prepare() {
        final Archive.Context ctx = archiveContext();
        try (ArchiveBoot.TailReport r = ArchiveBoot.prepare(ctx, role, durability, "test",
                new BuildInfo("1", "abcdef1"), lines::add, options())) {
            return r;
        } finally {
            prepared = ctx;
        }
    }

    /** The context the last {@link #prepare()} configured; {@link #bootAeron()} launches with its settings. */
    private Archive.Context prepared;

    /** {@link #prepare()}, expecting a refusal; returns it. */
    ArchiveBoot.Refused refused() {
        try {
            final ArchiveBoot.TailReport r = prepare();
            throw new AssertionError("expected a refusal, the boot passed: " + r.classes() + " lines " + lines);
        } catch (final ArchiveBoot.Refused e) {
            return e;
        }
    }

    /** The first boot of a fresh directory: format marker and host state are written. */
    void firstBoot() {
        prepare();
    }

    long addRecording(final long startPosition) {
        return addRecording(startPosition, LOG_STREAM);
    }

    long addRecording(final long startPosition, final int streamId) {
        return CatalogFixture.addRecording(dir, startPosition, INITIAL_TERM_ID, segment, term, MTU, streamId);
    }

    /** One segment file being built in memory. */
    final class Segment {
        final long recordingId;
        final long base;
        final int streamId;
        final UnsafeBuffer buffer;
        /** File offsets of the DATA frames written, in order. */
        final List<Integer> frames = new ArrayList<>();
        int cursor;

        Segment(final long recordingId, final long base, final int startOffset, final int streamId) {
            this.recordingId = recordingId;
            this.base = base;
            this.streamId = streamId;
            this.buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(segment));
            this.cursor = startOffset;
        }

        /** A DATA frame of {@code payload} bytes at the cursor; returns its file offset. */
        int data(final int payload) {
            return data(payload, Integer.MAX_VALUE);
        }

        /** As {@link #data(int)}, the payload bytes from file offset {@code zeroFrom} on are zero (CRC over them). */
        int data(final int payload, final int zeroFrom) {
            final int at = cursor;
            final int length = 32 + payload;
            final int aligned = BitUtil.align(length, 32);
            final long position = base + at;
            buffer.putInt(at + 4, 0);
            buffer.putByte(at + 5, (byte)0xC0);
            buffer.putShort(at + 6, ArchiveSegmentScan.TYPE_DATA, ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at + 8, (int)(position & (term - 1)), ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at + 16, streamId, ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at + 20, INITIAL_TERM_ID + (int)(position / term), ByteOrder.LITTLE_ENDIAN);
            buffer.putLong(at + 24, position, ByteOrder.LITTLE_ENDIAN);
            for (int i = 32; i < aligned; i++) {
                buffer.putByte(at + i, i < length && at + i < zeroFrom ? (byte)((position + i) * 31 + 7 | 1) : 0);
            }
            buffer.putInt(at, length, ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at + 12, Checksums.crc32c().compute(buffer.addressOffset(), at + 32, aligned - 32),
                    ByteOrder.LITTLE_ENDIAN);
            cursor = at + aligned;
            frames.add(at);
            return at;
        }

        /**
         * A lost page inside the DATA frame {@code index}: the first whole 4096-byte page after its header reads zero
         * (the frame needs a payload over 8 KiB); returns the frame's file offset.
         */
        int losePageInside(final int index) {
            final int at = frames.get(index);
            final int page = (at + 32 + 4095) / 4096 * 4096;
            if (page + 4096 > at + buffer.getInt(at, ByteOrder.LITTLE_ENDIAN)) {
                throw new IllegalArgumentException("frame " + index + " has no whole page after its header");
            }
            zero(page, page + 4096);
            return at;
        }

        /** Fill the rest of the segment with DATA frames of {@code payload} bytes, padding each term's end. */
        void fill(final int payload) {
            dataUntil(segment, payload);
        }

        /** DATA frames of {@code payload} bytes until {@code offset} is reached or passed by the next frame's start. */
        void dataUntil(final int offset, final int payload) {
            while (cursor < offset) {
                final int aligned = BitUtil.align(32 + payload, 32);
                final int termEnd = (cursor / term + 1) * term;
                if (cursor + aligned > termEnd) {
                    pad();
                } else {
                    data(payload);
                }
            }
        }

        /** A padding frame (header only, as the recorder writes it) to the end of the current term. */
        int pad() {
            final int at = cursor;
            final int termEnd = (at / term + 1) * term;
            final int length = termEnd - at;
            final long position = base + at;
            buffer.putShort(at + 6, ArchiveSegmentScan.TYPE_PAD, ByteOrder.LITTLE_ENDIAN);
            buffer.putByte(at + 5, (byte)0xC0);
            buffer.putInt(at + 8, (int)(position & (term - 1)), ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at + 12, 7, ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at + 16, streamId, ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at + 20, INITIAL_TERM_ID + (int)(position / term), ByteOrder.LITTLE_ENDIAN);
            buffer.putInt(at, length, ByteOrder.LITTLE_ENDIAN);
            cursor = termEnd;
            return at;
        }

        void zero(final int from, final int to) {
            buffer.setMemory(from, to - from, (byte)0);
        }

        void poke(final int offset, final byte value) {
            buffer.putByte(offset, value);
        }

        File file() {
            return new File(dir, ArchiveSegmentScan.name(recordingId, base));
        }

        File write() throws IOException {
            final File f = file();
            try (RandomAccessFile raf = new RandomAccessFile(f, "rw"); FileChannel ch = raf.getChannel()) {
                raf.setLength(segment);
                final ByteBuffer bb = buffer.byteBuffer().duplicate();
                bb.clear();
                ArchiveKvFile.writeFully(ch, bb, 0);
            }
            return f;
        }
    }

    Segment segment(final long recordingId, final long base, final int startOffset) {
        return new Segment(recordingId, base, startOffset, LOG_STREAM);
    }

    Segment segment(final long recordingId, final long base, final int startOffset, final int streamId) {
        return new Segment(recordingId, base, startOffset, streamId);
    }

    /** Launch an embedded archive on the directory and close it again; the exception it threw, or null. */
    Throwable bootAeron() {
        final File aeronDir = new File(root, "aeron-" + System.nanoTime());
        final MediaDriver.Context driver = new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.getAbsolutePath())
                .threadingMode(ThreadingMode.SHARED)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true);
        final Archive.Context archive = archiveContext()
                .aeronDirectoryName(aeronDir.getAbsolutePath())
                .controlChannel("aeron:udp?endpoint=localhost:0")
                .localControlChannel("aeron:ipc")
                .replicationChannel("aeron:udp?endpoint=localhost:0")
                .recordingEventsEnabled(false)
                .threadingMode(ArchiveThreadingMode.SHARED)
                .deleteArchiveOnStart(false);
        if (prepared != null) {
            archive.recordChecksum(prepared.recordChecksum()).replayChecksum(prepared.replayChecksum())
                    .fileSyncLevel(prepared.fileSyncLevel()).catalogFileSyncLevel(prepared.catalogFileSyncLevel());
        }
        try (ArchivingMediaDriver ignored = ArchivingMediaDriver.launch(driver, archive)) {
            return null;
        } catch (final Throwable t) {
            return t;
        } finally {
            IoUtil.delete(aeronDir, true);
        }
    }

    /**
     * Launch an archive and let it EXTEND the stopped recording {@code recordingId} from its stop {@code from} by
     * {@code bytes} of messages, the way a follower extends its cut log; returns the errors the archive reported
     * (a roll-over into a segment file that already exists is one).
     */
    List<String> extend(final long recordingId, final long from, final long bytes) throws Exception {
        final File aeronDir = new File(root, "aeron-ext-" + System.nanoTime());
        final List<String> errors = new java.util.concurrent.CopyOnWriteArrayList<>();
        final MediaDriver.Context driver = new MediaDriver.Context().aeronDirectoryName(aeronDir.getAbsolutePath())
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true);
        final Archive.Context archive = archiveContext().aeronDirectoryName(aeronDir.getAbsolutePath())
                .controlChannel("aeron:udp?endpoint=localhost:0").localControlChannel("aeron:ipc")
                .replicationChannel("aeron:udp?endpoint=localhost:0").recordingEventsEnabled(false)
                .threadingMode(ArchiveThreadingMode.SHARED).deleteArchiveOnStart(false)
                .recordChecksum(Checksums.crc32c()).errorHandler(t -> errors.add(String.valueOf(t)));
        try (ArchivingMediaDriver ignored = ArchivingMediaDriver.launch(driver, archive);
             io.aeron.Aeron aeron = io.aeron.Aeron.connect(new io.aeron.Aeron.Context()
                     .aeronDirectoryName(aeronDir.getAbsolutePath()));
             io.aeron.archive.client.AeronArchive client = io.aeron.archive.client.AeronArchive.connect(
                     new io.aeron.archive.client.AeronArchive.Context().aeron(aeron)
                             .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"))) {
            final String channel = "aeron:ipc?term-length=" + term + "|mtu=" + MTU + "|init-term-id="
                    + INITIAL_TERM_ID + "|term-id=" + (INITIAL_TERM_ID + (int)(from / term)) + "|term-offset="
                    + (int)(from % term);
            client.extendRecording(recordingId, channel, LOG_STREAM, io.aeron.archive.codecs.SourceLocation.LOCAL);
            try (io.aeron.ExclusivePublication pub = aeron.addExclusivePublication(channel, LOG_STREAM)) {
                final UnsafeBuffer msg = new UnsafeBuffer(new byte[1000]);
                msg.setMemory(0, 1000, (byte)7);
                long sent = 0;
                final long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(20);
                while (sent < bytes && System.nanoTime() < deadline && errors.isEmpty()) {
                    if (pub.offer(msg, 0, 1000) > 0) {
                        sent += 1032;
                    } else {
                        Thread.yield();
                    }
                }
                final long wait = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
                while (errors.isEmpty() && System.nanoTime() < wait) {
                    Thread.sleep(10);
                }
            }
        } finally {
            IoUtil.delete(aeronDir, true);
        }
        return errors;
    }

    /** The stop position Aeron's catalog view reports, or Long.MIN_VALUE when the recording is absent. */
    long stopOf(final long recordingId) {
        final long[] stop = {Long.MIN_VALUE};
        CatalogView.listRecording(dir, recordingId, (c, k, id, st, sp, start, stopPosition, it, sl, tl, mtu, s, str,
                a, b, src) -> stop[0] = stopPosition);
        return stop[0];
    }

    /** SHA-256 of every recording, catalog and state file (not the lock), by name: "files unchanged" is equality. */
    TreeMap<String, String> digests() throws Exception {
        final TreeMap<String, String> out = new TreeMap<>();
        final File[] files = dir.listFiles();
        if (files != null) {
            for (final File f : files) {
                if (f.isFile() && !f.getName().equals(ArchiveBoot.LOCK_FILE)) {
                    final MessageDigest md = MessageDigest.getInstance("SHA-256");
                    out.put(f.getName(), java.util.HexFormat.of().formatHex(md.digest(Files.readAllBytes(f.toPath()))));
                }
            }
        }
        return out;
    }

    String bootRecord() throws IOException {
        final Path p = dir.toPath().resolve(ArchiveBoot.BOOT_RECORD);
        return Files.exists(p) ? Files.readString(p, StandardCharsets.US_ASCII) : "";
    }

    byte[] read(final File f, final int from, final int to) throws IOException {
        final byte[] all = Files.readAllBytes(f.toPath());
        final byte[] out = new byte[to - from];
        System.arraycopy(all, from, out, 0, out.length);
        return out;
    }

    static boolean allZero(final byte[] bytes) {
        for (final byte b : bytes) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void close() {
        IoUtil.delete(root, true);
    }
}
