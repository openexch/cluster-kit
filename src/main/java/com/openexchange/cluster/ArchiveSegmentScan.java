// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.checksum.Checksum;
import io.aeron.archive.checksum.Checksums;
import org.agrona.BitUtil;
import org.agrona.BufferUtil;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.nio.ByteOrder;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.TreeMap;

/**
 * Frame walk over one segment file of a recording, by file offset, on a read-only mapping of the whole file (so no
 * frame is ever judged by where a read chunk ends). Every frame header is checked against its position and every DATA
 * frame's CRC-32C (in its session id field, written by the recorder) is recomputed.
 */
final class ArchiveSegmentScan {
    static final int PAGE = 4096;
    static final int HEADER_LENGTH = 32;
    static final int FRAME_ALIGNMENT = 32;
    static final short TYPE_PAD = 0;
    static final short TYPE_DATA = 1;
    static final String SUFFIX = ".rec";

    private static final int LENGTH_OFFSET = 0;
    private static final int TYPE_OFFSET = 6;
    private static final int TERM_OFFSET_OFFSET = 8;
    private static final int SESSION_ID_OFFSET = 12;
    private static final int STREAM_ID_OFFSET = 16;
    private static final int TERM_ID_OFFSET = 20;

    private ArchiveSegmentScan() {
    }

    /** A segment file name that does not parse, for a recording id that does. */
    static final class BadName extends Exception {
        final String name;

        BadName(final String name) {
            super(name);
            this.name = name;
        }
    }

    /** The segment files of {@code recordingId}, by base position. */
    static TreeMap<Long, File> segments(final File archiveDir, final long recordingId) throws BadName, IOException {
        final TreeMap<Long, File> out = new TreeMap<>();
        final String[] names = archiveDir.list();
        if (names == null) {
            throw new IOException("the archive directory " + archiveDir + " cannot be listed");
        }
        final String prefix = recordingId + "-";
        for (final String name : names) {
            if (!name.startsWith(prefix) || !name.endsWith(SUFFIX)) {
                continue;
            }
            final String base = name.substring(prefix.length(), name.length() - SUFFIX.length());
            final long position = ArchiveKvFile.parseNonNegative(base);
            if (position < 0) {
                throw new BadName(name);
            }
            out.put(position, new File(archiveDir, name));
        }
        return out;
    }

    static String name(final long recordingId, final long base) {
        return recordingId + "-" + base + SUFFIX;
    }

    /** The frame offset the recorder started this segment at: the start's term offset in the start term's segment. */
    static int startOffset(final ArchiveCatalogFile.Descriptor d, final long segmentBase) {
        final int termLength = d.termBufferLength();
        final int startTermOffset = (int)(d.startPosition() & (termLength - 1));
        final long startTermBase = d.startPosition() - startTermOffset;
        return segmentBase == startTermBase ? startTermOffset : 0;
    }

    static boolean straddles(final int offset, final int alignedLength) {
        return alignedLength > 0 && offset / PAGE != (offset + alignedLength - 1) / PAGE;
    }

    /**
     * A segment file read whole into memory with positional {@link FileChannel} reads (no mapping: an I/O error is
     * an {@link IOException} with its cause, never a SIGBUS); closing frees the buffer.
     */
    static final class Mapped implements AutoCloseable {
        final File file;
        final int length;
        final UnsafeBuffer buffer;
        private final ByteBuffer bytes;

        Mapped(final File file) throws IOException {
            this.file = file;
            try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ)) {
                final long size = channel.size();
                if (size > Integer.MAX_VALUE) {
                    throw new IOException(file + " is larger than 2 GiB");
                }
                length = (int)size;
                bytes = ByteBuffer.allocateDirect(Math.max(length, 1));
                bytes.limit(length);
                while (bytes.hasRemaining()) {
                    if (channel.read(bytes, bytes.position()) < 0) {
                        BufferUtil.free(bytes);
                        throw new IOException(file + " ended at " + bytes.position() + " of " + length + " bytes");
                    }
                }
            }
            buffer = new UnsafeBuffer(bytes, 0, Math.max(length, 1));
        }

        int frameLength(final int offset) {
            return buffer.getInt(offset + LENGTH_OFFSET, ByteOrder.LITTLE_ENDIAN);
        }

        short type(final int offset) {
            return buffer.getShort(offset + TYPE_OFFSET, ByteOrder.LITTLE_ENDIAN);
        }

        int recordedCrc(final int offset) {
            return buffer.getInt(offset + SESSION_ID_OFFSET, ByteOrder.LITTLE_ENDIAN);
        }

        int computedCrc(final int offset, final int alignedLength) {
            final Checksum crc = Checksums.crc32c();
            return crc.compute(buffer.addressOffset(), offset + HEADER_LENGTH, alignedLength - HEADER_LENGTH);
        }

        boolean zero(final int from, final int to) {
            int i = from;
            while (i < to && (i & 7) != 0) {
                if (buffer.getByte(i) != 0) {
                    return false;
                }
                i++;
            }
            for (; i + 8 <= to; i += 8) {
                if (buffer.getLong(i) != 0) {
                    return false;
                }
            }
            for (; i < to; i++) {
                if (buffer.getByte(i) != 0) {
                    return false;
                }
            }
            return true;
        }

        /** The first non-zero byte in {@code [from, to)}, or -1. */
        int firstNonZero(final int from, final int to) {
            int i = from;
            while (i < to && (i & 7) != 0) {
                if (buffer.getByte(i) != 0) {
                    return i;
                }
                i++;
            }
            for (; i + 8 <= to; i += 8) {
                if (buffer.getLong(i) != 0) {
                    for (int j = i; j < i + 8; j++) {
                        if (buffer.getByte(j) != 0) {
                            return j;
                        }
                    }
                }
            }
            for (; i < to; i++) {
                if (buffer.getByte(i) != 0) {
                    return i;
                }
            }
            return -1;
        }

        /** One past the last non-zero byte of the file, or 0. */
        int endOfData() {
            int i = length;
            while (i > 0 && (i & 7) != 0) {
                if (buffer.getByte(i - 1) != 0) {
                    return i;
                }
                i--;
            }
            for (; i >= 8; i -= 8) {
                if (buffer.getLong(i - 8) != 0) {
                    for (int j = i; j > i - 8; j--) {
                        if (buffer.getByte(j - 1) != 0) {
                            return j;
                        }
                    }
                }
            }
            for (; i > 0; i--) {
                if (buffer.getByte(i - 1) != 0) {
                    return i;
                }
            }
            return 0;
        }

        /** True when some 4096-aligned file page overlapping {@code [from, to)} reads zero within that range. */
        boolean hasZeroPage(final int from, final int to) {
            for (int page = from - (from % PAGE); page < to; page += PAGE) {
                final int a = Math.max(page, from);
                final int b = Math.min(page + PAGE, to);
                if (a < b && zero(a, b)) {
                    return true;
                }
            }
            return false;
        }

        /** True when there is a page boundary B with {@code from < B < to} such that {@code [B, to)} reads zero. */
        boolean hasTearSignature(final int from, final int to) {
            final int firstBoundary = (from / PAGE + 1) * PAGE;
            for (int b = firstBoundary; b < to; b += PAGE) {
                if (zero(b, to)) {
                    return true;
                }
            }
            return false;
        }

        /** The first page boundary inside {@code (from, to)} from which the range reads zero, or -1. */
        int firstZeroPage(final int from, final int to) {
            final int firstBoundary = (from / PAGE + 1) * PAGE;
            for (int b = firstBoundary; b < to; b += PAGE) {
                if (zero(b, to)) {
                    return b;
                }
            }
            return -1;
        }

        @Override
        public void close() {
            BufferUtil.free(bytes);
        }
    }

    /** What a walk over one segment found. Offsets are file offsets; -1 means none. */
    static final class Walk {
        int start;
        /** The walk end S: the offset of the first frame length {@code <= 0}, or the segment end. */
        int end;
        int last = -1;
        int lastLength;
        short lastType;
        boolean lastCrcOk;
        int lastCrcRecorded;
        int lastCrcComputed;
        int prev = -1;
        int prevLength;
        short prevType;
        boolean prevCrcOk;
        /** The first DATA frame whose CRC does not match. */
        int firstBadCrc = -1;
        int firstBadCrcLength;
        int frames;
        /** A frame header that is non-zero but wrong for its position. */
        int headerMismatch = -1;
        String headerDetail;
        /** The first non-zero byte at or after the walk end, or -1. */
        int nonZeroAfterEnd = -1;
        /** One past the last non-zero byte of the whole file. */
        int endOfData;
    }

    /**
     * Walk the frames of the segment at {@code segmentBase} from {@code startOffset} to the first frame length
     * {@code <= 0}, the first wrong header, or {@code limit} (the segment length, or the stop offset of a stopped
     * recording's last segment).
     */
    static Walk walk(final Mapped seg, final ArchiveCatalogFile.Descriptor d, final long segmentBase,
                     final int startOffset, final int limit) {
        final Walk w = new Walk();
        w.start = startOffset;
        final int termLength = d.termBufferLength();
        final int shift = Integer.numberOfTrailingZeros(termLength);
        int o = startOffset;
        while (o < limit) {
            if (o + HEADER_LENGTH > seg.length) {
                break;
            }
            final int length = seg.frameLength(o);
            if (length <= 0) {
                break;
            }
            final int aligned = BitUtil.align(length, FRAME_ALIGNMENT);
            final long position = segmentBase + o;
            final int expectedTermOffset = (int)(position & (termLength - 1));
            final int expectedTermId = d.initialTermId() + (int)(position >>> shift);
            final short type = seg.type(o);
            final int termOffset = seg.buffer.getInt(o + TERM_OFFSET_OFFSET, ByteOrder.LITTLE_ENDIAN);
            final int termId = seg.buffer.getInt(o + TERM_ID_OFFSET, ByteOrder.LITTLE_ENDIAN);
            final int streamId = seg.buffer.getInt(o + STREAM_ID_OFFSET, ByteOrder.LITTLE_ENDIAN);
            String mismatch = null;
            if (type != TYPE_DATA && type != TYPE_PAD) {
                mismatch = "type=" + type;
            } else if (termOffset != expectedTermOffset) {
                mismatch = "term_offset=" + termOffset + " expected=" + expectedTermOffset;
            } else if (termId != expectedTermId) {
                mismatch = "term_id=" + termId + " expected=" + expectedTermId;
            } else if (streamId != d.streamId()) {
                mismatch = "stream_id=" + streamId + " expected=" + d.streamId();
            } else if ((long)o + aligned > seg.length || (long)o + aligned > d.segmentFileLength()) {
                mismatch = "frame_end=" + ((long)o + aligned) + " past segment_end=" + seg.length;
            } else if ((long)expectedTermOffset + aligned > termLength) {
                mismatch = "frame_end_in_term=" + ((long)expectedTermOffset + aligned) + " past term_length="
                        + termLength;
            }
            if (mismatch != null) {
                w.headerMismatch = o;
                w.headerDetail = mismatch + " at_offset=" + o + " frame_length=" + length;
                break;
            }
            boolean crcOk = true;
            int recorded = 0;
            int computed = 0;
            if (type == TYPE_DATA) {
                recorded = seg.recordedCrc(o);
                computed = seg.computedCrc(o, aligned);
                crcOk = recorded == computed;
                if (!crcOk && w.firstBadCrc < 0) {
                    w.firstBadCrc = o;
                    w.firstBadCrcLength = aligned;
                }
            }
            w.prev = w.last;
            w.prevLength = w.lastLength;
            w.prevType = w.lastType;
            w.prevCrcOk = w.lastCrcOk;
            w.last = o;
            w.lastLength = aligned;
            w.lastType = type;
            w.lastCrcOk = crcOk;
            w.lastCrcRecorded = recorded;
            w.lastCrcComputed = computed;
            w.frames++;
            o += aligned;
        }
        w.end = Math.min(o, limit);
        w.nonZeroAfterEnd = w.headerMismatch >= 0 ? -1 : seg.firstNonZero(w.end, Math.min(limit, seg.length));
        w.endOfData = seg.endOfData();
        return w;
    }
}
