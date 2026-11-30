// SPDX-License-Identifier: Apache-2.0
package io.aeron.archive;

import io.aeron.archive.checksum.Checksums;
import io.aeron.archive.codecs.RecordingDescriptorHeaderDecoder;
import org.agrona.concurrent.SystemEpochClock;

import java.io.File;

/**
 * Test-only access to Aeron's package-private {@link Catalog}, the way Aeron's own catalog tests build catalogs, so
 * the kit's tests read and write catalogs Aeron itself created. Production code never does this.
 */
public final class CatalogFixture {
    public static final String CHANNEL = "aeron:ipc";

    private CatalogFixture() {
    }

    private static Catalog open(final File archiveDir) {
        if (!new File(archiveDir, Archive.Configuration.CATALOG_FILE_NAME).exists()) {
            return new Catalog(archiveDir, null, 0, Catalog.DEFAULT_CAPACITY, SystemEpochClock.INSTANCE,
                    Checksums.crc32c(), null);
        }
        return new Catalog(archiveDir, SystemEpochClock.INSTANCE, Catalog.MIN_CAPACITY, true, Checksums.crc32c(),
                null);
    }

    /** A new active recording (no stop position), with the descriptor checksum a CRC-32C catalog writes. */
    public static long addRecording(final File archiveDir, final long startPosition, final int initialTermId,
                                    final int segmentFileLength, final int termBufferLength, final int mtuLength,
                                    final int streamId) {
        try (Catalog catalog = open(archiveDir)) {
            return catalog.addNewRecording(startPosition, System.currentTimeMillis(), initialTermId,
                    segmentFileLength, termBufferLength, mtuLength, 7, streamId, CHANNEL, CHANNEL, "fixture");
        }
    }

    /** As Aeron does when a recording stops: stop position, stop timestamp, descriptor checksum. */
    public static void stop(final File archiveDir, final long recordingId, final long stopPosition) {
        try (Catalog catalog = open(archiveDir)) {
            catalog.recordingStopped(recordingId, stopPosition, System.currentTimeMillis());
        }
    }

    /** A recording added by a catalog without a checksum (descriptor checksum 0), as a pre-checksum archive has. */
    public static long addRecordingWithoutChecksum(final File archiveDir, final long startPosition,
                                                   final int initialTermId, final int segmentFileLength,
                                                   final int termBufferLength, final int streamId) {
        final boolean exists = new File(archiveDir, Archive.Configuration.CATALOG_FILE_NAME).exists();
        try (Catalog catalog = exists
                ? new Catalog(archiveDir, SystemEpochClock.INSTANCE, Catalog.MIN_CAPACITY, true, null, null)
                : new Catalog(archiveDir, null, 0, Catalog.DEFAULT_CAPACITY, SystemEpochClock.INSTANCE, null, null)) {
            return catalog.addNewRecording(startPosition, System.currentTimeMillis(), initialTermId,
                    segmentFileLength, termBufferLength, 1408, 7, streamId, CHANNEL, CHANNEL, "fixture");
        }
    }

    /** The descriptor state ({@code RecordingState} value) Aeron's catalog reads, or -1 when absent. */
    public static int state(final File archiveDir, final long recordingId) {
        final int[] state = {-1};
        try (Catalog catalog = new Catalog(archiveDir, SystemEpochClock.INSTANCE)) {
            catalog.forEntry(recordingId, (offset, he, hd, e, d) -> state[0] = hd.stateRaw());
        }
        return state[0];
    }

    /**
     * {@code [checksum on disk, checksum Aeron's catalog computes for the body]} of the descriptor; the second is
     * what {@code Catalog.updateChecksum} would write.
     */
    public static int[] checksums(final File archiveDir, final long recordingId) {
        final int[] out = {0, 0};
        try (Catalog catalog = new Catalog(archiveDir, SystemEpochClock.INSTANCE, Catalog.MIN_CAPACITY, false,
                Checksums.crc32c(), null)) {
            catalog.forEntry(recordingId, (offset, he, hd, e, d) -> {
                out[0] = hd.checksum();
                out[1] = catalog.computeRecordingDescriptorChecksum(offset, hd.length());
            });
        }
        return out;
    }

    public static int descriptorHeaderLength() {
        return RecordingDescriptorHeaderDecoder.BLOCK_LENGTH;
    }
}
