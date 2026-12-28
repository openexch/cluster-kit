// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

/**
 * The log this member no longer has and that no off-box copy is known to have: purged because the hold for the copy
 * had reached {@code RETENTION_OFFBOX_MAX_HOLD_BYTES}, under an operator's release, or before the copied position was
 * lowered or the hold was switched on ({@link OffBoxWatermark}). One entry per gap, kept in
 * {@code <clusterDir>/retention/offbox-gaps} and never removed by the member:
 *
 * <pre>
 * format=offbox-gaps/1
 * gap=genesis_id=17 from_bytes=300000 to_bytes=458752 opened_at_epoch_ms=1 extended_at_epoch_ms=2 closed_at_epoch_ms=-1
 * sha256=...
 * </pre>
 *
 * <p>A gap is {@code [from, to)} in bytes of the cluster log. {@code from} is the off-box position when the file
 * was VALID, else the start of this member's log before the purge (where the copy ends is not known then). It is open
 * ({@code closed_at_epoch_ms=-1}) and grows until the copied position reaches {@code to}; what goes uncopied after
 * that is a new gap. The entry is written before the purge it describes, so a crash between the two leaves an entry
 * that is too long, never a gap nobody recorded. Only a gap of the member's own recorded genesis grows or closes: one
 * of another genesis, or of none ({@code genesis_id=0}), stays as it is.</p>
 *
 * <p>The record is about one member: another member may still hold the same log.</p>
 */
public final class OffBoxGaps {

    public static final String FILE_NAME = "offbox-gaps";
    public static final String FORMAT = "offbox-gaps/1";
    /** {@code closed_at_epoch_ms} of a gap the off-box position has not passed. */
    public static final long OPEN = -1;

    private static final String[] FIELDS = {
        "genesis_id", "from_bytes", "to_bytes", "opened_at_epoch_ms", "extended_at_epoch_ms", "closed_at_epoch_ms"
    };

    /** One gap: {@code [fromBytes, toBytes)} of the log of {@code genesisId} (0: the member had none recorded). */
    public record Gap(long genesisId, long fromBytes, long toBytes, long openedAtMs, long extendedAtMs,
                      long closedAtMs) {
        public boolean open() {
            return closedAtMs == OPEN;
        }

        @Override
        public String toString() {
            return "genesis_id=" + genesisId + " from_bytes=" + fromBytes + " to_bytes=" + toBytes
                + " opened_at_epoch_ms=" + openedAtMs + " extended_at_epoch_ms=" + extendedAtMs
                + " closed_at_epoch_ms=" + closedAtMs;
        }
    }

    /** One read of the file: the gaps in the order they opened (none for an absent file), or why it is invalid. */
    public record Read(List<Gap> gaps, String invalid) {
    }

    private OffBoxGaps() {
    }

    /** Where the file of a member lives. */
    public static Path file(final File clusterDir) {
        return clusterDir.toPath().resolve(OffBoxWatermark.DIRECTORY).resolve(FILE_NAME);
    }

    /** Read the member's file. Never throws for a file that is missing or malformed. */
    public static Read read(final File clusterDir) {
        try {
            return new Read(parse(Files.readAllBytes(file(clusterDir))), null);
        } catch (final NoSuchFileException absent) {
            return new Read(List.of(), null);
        } catch (final ArchiveKvFile.Invalid e) {
            return new Read(List.of(), e.getMessage());
        } catch (final IOException e) {
            return new Read(List.of(), "the file could not be read: " + e);
        }
    }

    private static List<Gap> parse(final byte[] bytes) throws ArchiveKvFile.Invalid {
        final List<String[]> pairs = ArchiveKvFile.read(bytes, null);
        if (pairs.isEmpty() || !pairs.get(0)[0].equals("format") || !pairs.get(0)[1].equals(FORMAT)) {
            throw new ArchiveKvFile.Invalid("line 1 must be format=" + FORMAT);
        }
        final List<Gap> gaps = new ArrayList<>();
        for (int i = 1; i < pairs.size(); i++) {
            if (!pairs.get(i)[0].equals("gap")) {
                throw new ArchiveKvFile.Invalid("line " + (i + 1) + " must be a gap");
            }
            gaps.add(gap(i + 1, pairs.get(i)[1]));
        }
        return gaps;
    }

    private static Gap gap(final int line, final String text) throws ArchiveKvFile.Invalid {
        final String[] parts = text.split(" ", -1);
        final long[] v = new long[FIELDS.length];
        boolean good = parts.length == FIELDS.length;
        for (int i = 0; good && i < FIELDS.length; i++) {
            final String prefix = FIELDS[i] + "=";
            final String raw = parts[i].startsWith(prefix) ? parts[i].substring(prefix.length()) : "";
            v[i] = number(raw);
            good = v[i] >= 0 || (i == FIELDS.length - 1 && raw.equals("-1"));
        }
        if (!good || v[1] >= v[2]) {
            throw new ArchiveKvFile.Invalid("line " + line + " is not a gap: '" + text + "'");
        }
        return new Gap(v[0], v[1], v[2], v[3], v[4], v[5]);
    }

    /** A number of 0 or above in its one canonical spelling, up to {@link Long#MAX_VALUE} (a genesis id is), or -1. */
    private static long number(final String raw) {
        try {
            final long value = Long.parseLong(raw);
            return value >= 0 && String.valueOf(value).equals(raw) ? value : -1;
        } catch (final NumberFormatException e) {
            return -1;
        }
    }

    /** Replace the member's file durably. */
    static void write(final File clusterDir, final List<Gap> gaps) throws IOException {
        ArchiveKvFile.writeDurable(file(clusterDir), encode(gaps));
    }

    static byte[] encode(final List<Gap> gaps) {
        final List<String> lines = new ArrayList<>();
        lines.add("format=" + FORMAT);
        for (final Gap g : gaps) {
            lines.add("gap=" + g);
        }
        return ArchiveKvFile.seal(lines);
    }

    /**
     * Move an invalid file out of the way, so that what it held can still be looked at; returns its new name, or null
     * when somebody has removed the file since it was read.
     */
    static Path setAside(final File clusterDir, final long nowMs) throws IOException {
        final Path file = file(clusterDir);
        final Path aside = file.resolveSibling(FILE_NAME + ".invalid-" + nowMs);
        try {
            Files.move(file, aside, StandardCopyOption.ATOMIC_MOVE);
        } catch (final NoSuchFileException removed) {
            return null;
        }
        return aside;
    }

    /** The file as text, for the tool. */
    static String text(final List<Gap> gaps) {
        return new String(encode(gaps), StandardCharsets.US_ASCII);
    }
}
