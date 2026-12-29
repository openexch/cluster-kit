// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;

/**
 * How long this member's last encoding of its whole state took, for its next process:
 * {@code <cluster dir>/encode.time}. It names the member, so a directory copied from another one brings no measurement.
 * A file that is missing or cannot be read is none.
 *
 * @param memberId the member that encoded
 * @param ns       the time it took, above 0
 * @param bytes    the size of the image, above 0
 */
public record EncodeTime(int memberId, long ns, long bytes) {

    public static final String FILE_NAME = "encode.time";
    private static final String FORMAT = "encode-time/1";

    public EncodeTime {
        if (ns <= 0 || bytes <= 0) {
            throw new IllegalArgumentException("ns and bytes must be above 0: " + ns + ", " + bytes);
        }
    }

    /** What member {@code memberId} wrote here last, or null. */
    public static EncodeTime read(final File clusterDir, final int memberId) {
        final EncodeTime t = read(clusterDir);
        return t != null && t.memberId == memberId ? t : null;
    }

    /** What is here, whichever member wrote it, or null. */
    public static EncodeTime read(final File clusterDir) {
        final Path file = clusterDir.toPath().resolve(FILE_NAME);
        try {
            final String[] v = ArchiveKvFile.expect(ArchiveKvFile.read(Files.readAllBytes(file), null), "format",
                    "member", "ns", "bytes");
            if (!FORMAT.equals(v[0])) {
                throw new ArchiveKvFile.Invalid("format " + v[0]);
            }
            return new EncodeTime(Integer.parseInt(v[1]), Long.parseLong(v[2]), Long.parseLong(v[3]));
        } catch (final NoSuchFileException absent) {
            return null;
        } catch (final IOException | ArchiveKvFile.Invalid | RuntimeException unreadable) {
            System.err.println("[STATE-CHECK] " + file + " is not readable and is ignored: " + unreadable);
            return null;
        }
    }

    public void write(final File clusterDir) throws IOException {
        ArchiveKvFile.writeDurable(clusterDir.toPath().resolve(FILE_NAME), ArchiveKvFile.seal(List.of(
                "format=" + FORMAT, "member=" + memberId, "ns=" + ns, "bytes=" + bytes)));
    }

    /** The time for a state of {@code size} bytes at the same speed. */
    public long nsFor(final long size) {
        return (long)((double)ns * size / bytes);
    }
}
