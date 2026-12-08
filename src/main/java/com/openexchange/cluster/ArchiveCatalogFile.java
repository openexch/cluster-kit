// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.ArchiveMarkFile;
import io.aeron.archive.checksum.Checksums;
import io.aeron.archive.codecs.CatalogHeaderDecoder;
import io.aeron.archive.codecs.RecordingDescriptorDecoder;
import io.aeron.archive.codecs.RecordingDescriptorHeaderDecoder;
import io.aeron.archive.codecs.RecordingState;
import org.agrona.BitUtil;
import org.agrona.SemanticVersion;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Aeron's {@code archive.catalog}, read and (for the stop position only) written with Aeron's public generated
 * codecs, because the catalog class is package-private and its public view does not expose a descriptor's state.
 *
 * <p>Layout (Aeron 1.54.3, catalog 3.x): the catalog header at 0; descriptors from the header's block length (or
 * from 1024 when the header's alignment is 0, an old layout), each {@code align(length + 32, alignment)} long: a
 * 32-byte descriptor header (length, state, checksum) and the descriptor body. The descriptor checksum, when the
 * catalog has one, is the record checksum over the body. A layout change in a later Aeron fails the major-version
 * guard here or the round-trip tests against Aeron's own catalog.</p>
 */
final class ArchiveCatalogFile {
    static final String NAME = "archive.catalog";
    static final int DEFAULT_ALIGNMENT = 1024;
    static final int DESCRIPTOR_HEADER_LENGTH = RecordingDescriptorHeaderDecoder.BLOCK_LENGTH;
    static final long NULL_POSITION = -1;

    /** One descriptor as it is on disk. {@code offset} is the file offset of its descriptor header. */
    record Descriptor(int offset, int length, int state, int checksum, long recordingId, long startPosition,
                      long stopPosition, int initialTermId, int segmentFileLength, int termBufferLength,
                      int mtuLength, int streamId, int sessionId) {
        boolean valid() {
            return state == RecordingState.VALID.value();
        }

        boolean active() {
            return valid() && stopPosition == NULL_POSITION;
        }
    }

    record Catalog(int version, List<Descriptor> descriptors) {
        Descriptor byId(final long recordingId) {
            for (final Descriptor d : descriptors) {
                if (d.recordingId() == recordingId) {
                    return d;
                }
            }
            return null;
        }

        int major() {
            return SemanticVersion.major(version);
        }

        boolean compatible() {
            return major() == ArchiveMarkFile.MAJOR_VERSION;
        }
    }

    private ArchiveCatalogFile() {
    }

    static File file(final File archiveDir) {
        return new File(archiveDir, NAME);
    }

    /** Every descriptor of the catalog; the caller checks {@link Catalog#compatible()} before trusting them. */
    static Catalog read(final File archiveDir) throws IOException {
        final File file = file(archiveDir);
        final ByteBuffer bytes;
        try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ)) {
            final long size = channel.size();
            if (size < CatalogHeaderDecoder.BLOCK_LENGTH || size > Integer.MAX_VALUE) {
                throw new IOException("catalog " + file + " has size " + size);
            }
            bytes = ByteBuffer.allocateDirect((int)size).order(ByteOrder.LITTLE_ENDIAN);
            while (bytes.hasRemaining()) {
                if (channel.read(bytes, bytes.position()) < 0) {
                    break;
                }
            }
        }
        final int size = bytes.position();
        final UnsafeBuffer buffer = new UnsafeBuffer(bytes, 0, size);
        final CatalogHeaderDecoder header = new CatalogHeaderDecoder()
                .wrap(buffer, 0, CatalogHeaderDecoder.BLOCK_LENGTH, CatalogHeaderDecoder.SCHEMA_VERSION);
        final int version = header.version();
        final List<Descriptor> out = new ArrayList<>();
        if (SemanticVersion.major(version) != ArchiveMarkFile.MAJOR_VERSION) {
            return new Catalog(version, out);
        }
        final int alignment = header.alignment() != 0 ? header.alignment() : DEFAULT_ALIGNMENT;
        int offset = header.alignment() != 0 ? CatalogHeaderDecoder.BLOCK_LENGTH : DEFAULT_ALIGNMENT;
        final RecordingDescriptorHeaderDecoder headerDecoder = new RecordingDescriptorHeaderDecoder();
        final RecordingDescriptorDecoder decoder = new RecordingDescriptorDecoder();
        while (offset + DESCRIPTOR_HEADER_LENGTH <= size) {
            headerDecoder.wrap(buffer, offset, RecordingDescriptorHeaderDecoder.BLOCK_LENGTH,
                    RecordingDescriptorHeaderDecoder.SCHEMA_VERSION);
            final int length = headerDecoder.length();
            if (length <= 0) {
                break;
            }
            final int frameLength = BitUtil.align(length + DESCRIPTOR_HEADER_LENGTH, alignment);
            if ((long)offset + DESCRIPTOR_HEADER_LENGTH + length > size) {
                throw new IOException("catalog " + file + ": descriptor at " + offset + " of length " + length
                        + " runs past the file end " + size);
            }
            decoder.wrap(buffer, offset + DESCRIPTOR_HEADER_LENGTH, RecordingDescriptorDecoder.BLOCK_LENGTH,
                    RecordingDescriptorDecoder.SCHEMA_VERSION);
            out.add(new Descriptor(offset, length, headerDecoder.stateRaw(), headerDecoder.checksum(),
                    decoder.recordingId(), decoder.startPosition(), decoder.stopPosition(), decoder.initialTermId(),
                    decoder.segmentFileLength(), decoder.termBufferLength(), decoder.mtuLength(),
                    decoder.streamId(), decoder.sessionId()));
            offset += frameLength;
        }
        return new Catalog(version, out);
    }

    /**
     * Write {@code stopPosition} and {@code stopTimestamp} into the descriptor, recompute its checksum as Aeron's
     * catalog does (the record checksum, CRC-32C, over the body) and force the file.
     */
    static void writeStop(final File archiveDir, final Descriptor d, final long stopPosition,
                          final long stopTimestamp) throws IOException {
        final int frame = DESCRIPTOR_HEADER_LENGTH + d.length();
        final ByteBuffer bytes = ByteBuffer.allocateDirect(frame).order(ByteOrder.LITTLE_ENDIAN);
        try (FileChannel channel = FileChannel.open(file(archiveDir).toPath(), StandardOpenOption.READ,
                StandardOpenOption.WRITE)) {
            while (bytes.hasRemaining()) {
                if (channel.read(bytes, d.offset() + bytes.position()) < 0) {
                    throw new IOException("catalog ended inside the descriptor of recording " + d.recordingId());
                }
            }
            final UnsafeBuffer buffer = new UnsafeBuffer(bytes, 0, frame);
            final int body = DESCRIPTOR_HEADER_LENGTH;
            if (buffer.getLong(body + RecordingDescriptorDecoder.recordingIdEncodingOffset(), ByteOrder.LITTLE_ENDIAN)
                    != d.recordingId()) {
                throw new IOException("catalog descriptor at " + d.offset() + " is no longer recording "
                        + d.recordingId());
            }
            buffer.putLong(body + RecordingDescriptorDecoder.stopPositionEncodingOffset(), stopPosition,
                    ByteOrder.LITTLE_ENDIAN);
            buffer.putLong(body + RecordingDescriptorDecoder.stopTimestampEncodingOffset(), stopTimestamp,
                    ByteOrder.LITTLE_ENDIAN);
            final int checksum = Checksums.crc32c().compute(buffer.addressOffset(), body, d.length());
            buffer.putInt(RecordingDescriptorHeaderDecoder.checksumEncodingOffset(), checksum,
                    ByteOrder.LITTLE_ENDIAN);
            bytes.clear();
            ArchiveKvFile.writeFully(channel, bytes, d.offset());
            channel.force(true);
        }
    }

    /** The checksum Aeron's catalog computes for the body of {@code d} as it is on disk now. */
    static int computeChecksum(final File archiveDir, final Descriptor d) throws IOException {
        final ByteBuffer bytes = ByteBuffer.allocateDirect(d.length()).order(ByteOrder.LITTLE_ENDIAN);
        try (FileChannel channel = FileChannel.open(file(archiveDir).toPath(), StandardOpenOption.READ)) {
            while (bytes.hasRemaining()) {
                if (channel.read(bytes, d.offset() + DESCRIPTOR_HEADER_LENGTH + bytes.position()) < 0) {
                    throw new IOException("catalog ended inside the descriptor of recording " + d.recordingId());
                }
            }
        }
        final UnsafeBuffer buffer = new UnsafeBuffer(bytes, 0, d.length());
        return Checksums.crc32c().compute(buffer.addressOffset(), 0, d.length());
    }
}
