// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.codecs.ClusterActionRequestDecoder;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.NewLeadershipTermEventDecoder;
import io.aeron.cluster.codecs.SessionCloseEventDecoder;
import io.aeron.cluster.codecs.SessionMessageHeaderDecoder;
import io.aeron.cluster.codecs.SessionOpenEventDecoder;
import io.aeron.cluster.codecs.TimerEventDecoder;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.Map;

/**
 * What this process saw being recorded into its member's own log, at a position where the recording log says that a term
 * begins.
 *
 * <p>Only what was recorded since the process started is told. What was in the log before can be left of entries that
 * are not in the cluster's log: in a directory made from a copy that nobody cuts, or after a loss of power, when a cut
 * did not reach the disk. In this process the archive cuts the log before the consensus module files the term that made
 * it cut, so an entry recorded at a position after the log ended there is one the cluster's log goes on with.</p>
 *
 * <p>The archive writes the new end of a recording before it erases what is behind it. When bytes stand at the end a
 * recording has at the start, a cut was not finished, and that end is taken as unknown.</p>
 *
 * <p>It deletes whole segments behind a cut later than it reports the cut, and does not let the recording go on before
 * that. So bytes at or above the end that the catalog has are left of what was cut, and nothing is told of them.</p>
 *
 * <p>No answer is given in doubt. The files are read without a channel, so an interrupt of the thread changes nothing.
 * Not thread safe.</p>
 */
final class OwnLog {
    /** Nothing can be told: not recorded since the start, not there, or it cannot be read. */
    static final long UNKNOWN = -1;
    /** The event of a term is there. */
    static final long EVENT = -2;
    private static final int HEADER = ArchiveSegmentScan.HEADER_LENGTH;
    private static final int BODY = HEADER + MessageHeaderDecoder.ENCODED_LENGTH;
    private static final int BEGIN = 0x80;

    private final File archiveDir;
    /** Where each recording ended when the process started; {@code Long.MAX_VALUE}: unknown. Null until it was read. */
    private Map<Long, Long> ends;

    OwnLog(final File archiveDir) {
        this.archiveDir = archiveDir;
    }

    /**
     * The service starts: the archive runs, and the consensus module waits for the service before its first election, so
     * nothing is recorded yet. Read later it would only tell less.
     */
    void started() {
        if (ends != null) {
            return;
        }
        try {
            final Map<Long, Long> now = new HashMap<>();
            for (final ArchiveCatalogFile.Descriptor d : ArchiveCatalogFile.read(archiveDir).descriptors()) {
                now.put(d.recordingId(), d.stopPosition() == AeronArchive.NULL_POSITION || !endsAt(d, d.stopPosition())
                        ? Long.MAX_VALUE : d.stopPosition());
            }
            ends = now;
        } catch (final IOException | RuntimeException unknown) {
            // nothing is told
        }
    }

    /**
     * The library reports, on the thread that asked for it, that the archive cut a log: until it goes on, the catalog
     * says where the log ends now, whatever term the cut was in. What is recorded behind that end is recorded since. An
     * end that was unknown stays so while something stands behind the new one.
     */
    void cut() {
        if (ends == null) {
            return;
        }
        try {
            for (final ArchiveCatalogFile.Descriptor d : ArchiveCatalogFile.read(archiveDir).descriptors()) {
                final Long end = ends.get(d.recordingId());
                if (end != null && d.valid() && d.stopPosition() != AeronArchive.NULL_POSITION && d.stopPosition() < end
                        && (end != Long.MAX_VALUE || endsAt(d, d.stopPosition()))) {
                    ends.put(d.recordingId(), d.stopPosition());
                }
            }
        } catch (final IOException | RuntimeException unknown) {
            // the ends stay as high as they were, and less is told
        }
    }

    /**
     * The term of the entry recorded at {@code position} since the process started, {@link #EVENT} or {@link #UNKNOWN}.
     * The rest of an entry that began before is passed over: the next one is of the same term or a later one.
     */
    long termAt(final long recordingId, final long position) {
        if (ends == null || position < ends.getOrDefault(recordingId, 0L)) {
            return UNKNOWN;
        }
        try {
            // before the entry is read: a recording that goes on has nothing left of a cut before
            final ArchiveCatalogFile.Descriptor d = ArchiveCatalogFile.read(archiveDir).byId(recordingId);
            return d == null || !d.valid() || d.stopPosition() != AeronArchive.NULL_POSITION && d.stopPosition() <= position
                    ? UNKNOWN : read(d, position);
        } catch (final IOException | RuntimeException unknown) {
            return UNKNOWN;
        }
    }

    /** Whether nothing stands at {@code position}: no file of that segment, or no length of a frame. */
    private boolean endsAt(final ArchiveCatalogFile.Descriptor d, final long position) throws IOException {
        final long segment = segment(d, position);
        final File file = new File(archiveDir, ArchiveSegmentScan.name(d.recordingId(), segment));
        if (!file.exists()) {
            return true;
        }
        try (RandomAccessFile in = new RandomAccessFile(file, "r")) {
            final long offset = position - segment;
            if (offset + Integer.BYTES > in.length()) {
                return true;
            }
            in.seek(offset);
            return in.readInt() == 0;
        }
    }

    private static long segment(final ArchiveCatalogFile.Descriptor d, final long position) {
        final long first = d.startPosition() - (d.startPosition() & (d.termBufferLength() - 1));
        return first + Math.floorDiv(position - first, (long) d.segmentFileLength()) * d.segmentFileLength();
    }

    private long read(final ArchiveCatalogFile.Descriptor d, final long position) throws IOException {
        final int termLength = d.termBufferLength();
        long at = position;
        while (true) {
            final long segment = segment(d, at);
            final byte[] bytes = new byte[BODY + Long.BYTES];
            try (RandomAccessFile file = new RandomAccessFile(new File(archiveDir,
                    ArchiveSegmentScan.name(d.recordingId(), segment)), "r")) {
                file.seek(at - segment);
                file.readFully(bytes, 0, HEADER);
                final ByteBuffer frame = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
                final int length = frame.getInt(0);
                if (length <= 0 || frame.getInt(8) != (int) (at & (termLength - 1))
                        || frame.getInt(20) != d.initialTermId() + (int) (at / termLength)) {
                    return UNKNOWN; // the log ends here, or this is no frame of it
                }
                if (frame.getShort(6) == ArchiveSegmentScan.TYPE_PAD || (frame.get(5) & BEGIN) == 0) {
                    at += (length + 31L) & ~31L;
                    continue;
                }
                if (length < bytes.length) {
                    return UNKNOWN;
                }
                file.readFully(bytes, HEADER, bytes.length - HEADER);
                return entry(frame);
            }
        }
    }

    private static long entry(final ByteBuffer frame) {
        if (frame.getShort(HEADER + 4) != MessageHeaderDecoder.SCHEMA_ID) {
            return UNKNOWN;
        }
        return switch (frame.getShort(HEADER + 2)) {
            case NewLeadershipTermEventDecoder.TEMPLATE_ID -> EVENT;
            // the term is the first field of each of these
            case SessionMessageHeaderDecoder.TEMPLATE_ID, TimerEventDecoder.TEMPLATE_ID, SessionOpenEventDecoder.TEMPLATE_ID,
                 SessionCloseEventDecoder.TEMPLATE_ID, ClusterActionRequestDecoder.TEMPLATE_ID ->
                    Math.max(UNKNOWN, frame.getLong(BODY));
            default -> UNKNOWN;
        };
    }
}
