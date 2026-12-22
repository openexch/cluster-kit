// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import org.agrona.DirectBuffer;
import org.agrona.concurrent.EpochClock;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The evidence of an oracle mismatch, kept as plain FILES under {@code BASE_DIR/mismatch/<P>/} (never archive
 * recordings: nothing a shadow catalog or a puller reads can mistake them for a shadow):
 *
 * <pre>
 * replica.image  the held image (envelope + payload), unless above REPLICA_MISMATCH_DUMP_MAX_MB (then truncated=true)
 * member.image   the retrieved member copy, same cap
 * report.txt     positions, term, both geneses, lengths, the first differing byte, both SHA-256 digests, the member
 *                copy's recording id, the newest member snapshot the backup named; ends with {@code end=report}
 * </pre>
 *
 * <p>The directory is the record a restart holds on and the report names the one copy whose compare can settle it
 * ({@link RecordedHolds}). The report is written aside, forced and renamed, so it is complete or absent. A dump that is
 * already whole for P (a restarted replica re-latching at the same position) is not rewritten: the report gains a
 * {@code re-latched at <wall time>} line. A report that is torn or says {@code incomplete=} is written again with its
 * images, and so is everything at a settled P: the old report goes first, which alone opens the record again.</p>
 *
 * <p>An I/O failure never throws and never changes the hold decision: the line {@code mismatch dump at <P> incomplete:
 * <io error>} is logged CRITICAL, whatever part of the report can be written is written, and {@link #incomplete} reads
 * true ({@code shadow_oracle_dump_incomplete}). While the report is not written, {@link #missing} says what is missing
 * and the housekeeping thread writes again ({@link ReplicaFence#tickHold}).</p>
 */
public final class MismatchDump {

    static final String REPORT = "report.txt";
    private static final String END = "end=report";

    /** The member copy a mismatch is about. */
    record Disputed(long leadershipTermId, long recordingId, String sha256) {
    }

    /** The file operations, a seam for the disk-full tests. */
    interface Io {
        void createDirectories(Path dir) throws IOException;

        boolean exists(Path file);

        void write(Path file, DirectBuffer buffer, int length) throws IOException;

        void writeText(Path file, String text, boolean append) throws IOException;

        default void delete(final Path file) throws IOException {
            Files.deleteIfExists(file);
        }

        default void rename(final Path from, final Path to) throws IOException {
            Files.move(from, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }

        /** The entries of {@code dir} (files created, renamed or deleted in it) survive a power loss. */
        default void forceDirectory(final Path dir) throws IOException {
            try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
                channel.force(true);
            }
        }
    }

    static final Io FILES = new Io() {
        @Override
        public void createDirectories(final Path dir) throws IOException {
            Files.createDirectories(dir);
            forceDirectory(dir.toAbsolutePath().getParent());
        }

        @Override
        public boolean exists(final Path file) {
            return Files.exists(file);
        }

        @Override
        public void write(final Path file, final DirectBuffer buffer, final int length) throws IOException {
            final byte[] chunk = new byte[64 * 1024];
            try (FileChannel out = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                for (int at = 0; at < length; at += chunk.length) {
                    final int n = Math.min(chunk.length, length - at);
                    buffer.getBytes(at, chunk, 0, n);
                    writeFully(out, ByteBuffer.wrap(chunk, 0, n));
                }
                out.force(true);
            }
        }

        @Override
        public void writeText(final Path file, final String text, final boolean append) throws IOException {
            try (FileChannel out = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    append ? StandardOpenOption.APPEND : StandardOpenOption.TRUNCATE_EXISTING)) {
                writeFully(out, ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)));
                out.force(true);
            }
        }

        private void writeFully(final FileChannel out, final ByteBuffer bytes) throws IOException {
            while (bytes.hasRemaining()) {
                out.write(bytes);
            }
        }
    };

    private final Path dir;
    private final int maxMb;
    private final long maxBytes;
    private final EpochClock wall;
    private final Io io;
    private volatile boolean incomplete;
    /** What the last write left out of the record (the directory or its report), null when both are on disk. */
    private volatile String missing;
    private String lastFailure;

    MismatchDump(final File dir, final int maxMb, final EpochClock wall, final Io io) {
        this.dir = Objects.requireNonNull(dir, "dir").toPath();
        if (maxMb < 0) {
            throw new IllegalArgumentException("REPLICA_MISMATCH_DUMP_MAX_MB must be >= 0: " + maxMb);
        }
        this.maxMb = maxMb;
        this.maxBytes = (long)maxMb * 1024 * 1024;
        this.wall = Objects.requireNonNull(wall, "wall");
        this.io = Objects.requireNonNull(io, "io");
    }

    /**
     * Boot check: the dump dir is created and a probe file written and removed, so a dump never finds a read-only
     * or missing dir at the worst moment.
     *
     * @throws IllegalArgumentException {@code the mismatch directory is not writable: <path>}
     */
    public static void requireWritable(final File dir) {
        try {
            Files.createDirectories(dir.toPath());
            FILES.forceDirectory(dir.getAbsoluteFile().getParentFile().toPath());
            final Path probe = Files.createTempFile(dir.toPath(), ".writable", ".probe");
            Files.delete(probe);
        } catch (final IOException | RuntimeException notWritable) {
            throw new IllegalArgumentException("the mismatch directory is not writable: " + dir.getAbsolutePath(),
                    notWritable);
        }
    }

    /**
     * The copy a report names, or null when the file is missing, unreadable, torn (no {@code end=report}), about
     * another position, or names no copy.
     */
    static Disputed disputed(final Path report, final long position) {
        final Map<String, String> fields = fields(report);
        if (fields == null || !Long.toString(position).equals(fields.get("position"))) {
            return null;
        }
        try {
            final long recordingId = Long.parseLong(fields.get("member_recording_id"));
            final String sha256 = fields.get("member_sha256");
            return recordingId < 0 || sha256 == null || !sha256.matches("[0-9a-f]{64}") ? null
                    : new Disputed(Long.parseLong(fields.get("leadership_term")), recordingId, sha256);
        } catch (final NumberFormatException noCopy) {
            return null;
        }
    }

    /** The fields of a report up to its end line; null when it has none, or names a field twice. */
    private static Map<String, String> fields(final Path report) {
        final String text;
        try {
            text = Files.readString(report, StandardCharsets.UTF_8);
        } catch (final IOException | RuntimeException unreadable) {
            return null;
        }
        final Map<String, String> fields = new HashMap<>();
        for (final String line : text.split("\n")) {
            if (line.equals(END)) {
                return fields;
            }
            final int eq = line.indexOf('=');
            if (eq < 0 || fields.put(line.substring(0, eq), line.substring(eq + 1)) != null) {
                return null;
            }
        }
        return null;
    }

    /** Whether the dump at P needs no second write: a complete report that names the copy, with its images. */
    private static boolean whole(final Path report, final long position) {
        return disputed(report, position) != null && !fields(report).containsKey("incomplete");
    }

    /** True when every file was written. Never throws. */
    synchronized boolean write(final AlignmentTrust.MismatchEvidence e) {
        final Path at = dir.resolve(Long.toString(e.position()));
        final Path report = at.resolve(REPORT);
        final Path resolved = at.resolve(RecordedHolds.RESOLVED);
        final String now = Instant.ofEpochMilli(wall.time()).toString();
        missing = "the hold is not on record";
        try {
            io.createDirectories(at);
            if (io.exists(resolved)) {
                // settled once, in dispute again: without its report the record is open, whatever happens next
                io.delete(report);
                io.forceDirectory(at);
                io.delete(resolved);
                io.forceDirectory(at);
            }
            missing = "the report of the hold is not written";
            if (io.exists(report) && whole(report, e.position())) {
                missing = null;
                incomplete = false;
                io.writeText(report, "re-latched at " + now + "\n", true);
                System.err.println("[REPLICA] CRITICAL: mismatch dump at " + e.position() + " already present ("
                        + report + "): re-latched, not rewritten");
                return true;
            }
        } catch (final IOException | RuntimeException failed) {
            return failed(e.position(), failed, null, null);
        }
        final StringBuilder text = new StringBuilder(1024);
        text.append("position=").append(e.position()).append('\n')
                .append("leadership_term=").append(e.leadershipTermId()).append('\n')
                .append("replica_genesis=").append(e.replicaGenesis()).append('\n')
                .append("member_genesis=").append(e.memberGenesis() == Long.MIN_VALUE ? "not decoded"
                        : Long.toString(e.memberGenesis())).append('\n')
                .append("replica_length=").append(e.replicaLength()).append('\n')
                .append("member_length=").append(e.memberLength()).append('\n')
                .append("first_difference=").append(e.firstDifference()).append('\n')
                .append("detail=").append(oneLine(e.detail())).append('\n')
                .append("replica_sha256=").append(sha256(e.replicaImage(), e.replicaLength())).append('\n')
                .append("member_sha256=").append(sha256(e.memberImage(), e.memberLength())).append('\n')
                .append("member_recording_id=").append(e.memberRecordingId()).append('\n')
                .append("newest_member_snapshot_named_by_backup=").append(e.newestNamed()).append('\n')
                .append("section_offsets=not exposed by the engine codec\n")
                .append("latched_at=").append(now).append('\n');
        final boolean imagesOff = maxMb == 0;
        final boolean truncated = !imagesOff && (e.replicaLength() > maxBytes || e.memberLength() > maxBytes);
        text.append("images=").append(imagesOff ? "off (REPLICA_MISMATCH_DUMP_MAX_MB=0)" : "on").append('\n')
                .append("truncated=").append(truncated).append('\n');
        try {
            if (!imagesOff && e.replicaLength() <= maxBytes) {
                io.write(at.resolve("replica.image"), e.replicaImage(), e.replicaLength());
            }
            if (!imagesOff && e.memberLength() <= maxBytes) {
                io.write(at.resolve("member.image"), e.memberImage(), e.memberLength());
            }
        } catch (final IOException | RuntimeException failed) {
            return failed(e.position(), failed, report, text);
        }
        try {
            writeReport(report, text);
        } catch (final IOException | RuntimeException failed) {
            return failed(e.position(), failed, null, null);
        }
        incomplete = false;
        System.err.println("[REPLICA] CRITICAL: mismatch dump written to " + at + " (replica "
                + e.replicaLength() + " B, member " + e.memberLength() + " B" + (truncated ? ", truncated" : "")
                + ")");
        return true;
    }

    /** Complete or absent: written aside, forced, renamed. */
    private void writeReport(final Path report, final StringBuilder text) throws IOException {
        final Path aside = report.resolveSibling(REPORT + ".tmp");
        io.writeText(aside, text + END + "\n", false);
        io.rename(aside, report);
        io.forceDirectory(report.getParent());
        missing = null;
    }

    private static String oneLine(final Object text) {
        return String.valueOf(text).replace('\n', ' ').replace('\r', ' ');
    }

    private boolean failed(final long position, final Exception cause, final Path report, final StringBuilder text) {
        incomplete = true;
        final boolean again = cause.toString().equals(lastFailure); // the write is tried on every housekeeping pass
        lastFailure = cause.toString();
        if (!again) {
            System.err.println("[REPLICA] CRITICAL: mismatch dump at " + position + " incomplete: " + cause);
        }
        if (report != null && text != null) {
            try {
                text.append("incomplete=").append(oneLine(cause)).append('\n');
                writeReport(report, text);
            } catch (final IOException | RuntimeException alsoFailed) {
                if (!again) {
                    System.err.println("[REPLICA] CRITICAL: mismatch report at " + position + " not written: "
                            + alsoFailed);
                }
            }
        }
        return false;
    }

    /** What is not on disk yet of the record a restart reads, null when the directory and its report are. */
    String missing() {
        return missing;
    }

    /** {@code shadow_oracle_dump_incomplete}. */
    boolean incomplete() {
        return incomplete;
    }

    static String sha256(final DirectBuffer buffer, final int length) {
        if (buffer == null) {
            return "none";
        }
        try {
            final MessageDigest md = MessageDigest.getInstance("SHA-256");
            final byte[] chunk = new byte[64 * 1024];
            for (int at = 0; at < length; at += chunk.length) {
                final int n = Math.min(chunk.length, length - at);
                buffer.getBytes(at, chunk, 0, n);
                md.update(chunk, 0, n);
            }
            final StringBuilder hex = new StringBuilder(64);
            for (final byte b : md.digest()) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (final NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
