// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/**
 * The oracle mismatches on record in {@code BASE_DIR/mismatch}, read once when the replica starts: a hold survives the
 * process that latched it. Every directory {@code <P>/} is a hold at P until it holds both a complete
 * {@code report.txt} and {@value #RESOLVED}. A directory that cannot be listed, and a directory whose name is no
 * position ({@code lost+found} aside), hold the replica without a position.
 *
 * <p>Only one thing settles a mismatch: the image at P matched the disputed copy, the recording {@code report.txt}
 * names with the bytes it names ({@link MismatchDump.Disputed}). The replica then writes {@value #RESOLVED}. Nothing
 * is read from an absence: a missing archive, copy or report leaves the hold in place until an operator moves
 * {@code <P>/} out of the directory. A new mismatch at a settled P opens the record again ({@link MismatchDump}).</p>
 *
 * <p>Written by the follower thread, read by any thread.</p>
 */
final class RecordedHolds {

    static final String RESOLVED = "resolved.txt";
    static final String NO_COPY = "report.txt is missing, torn or unreadable, so the disputed copy is not known";

    private final Path dir;
    private final String unreadable;
    private final Map<Long, MismatchDump.Disputed> disputed;
    private volatile long[] positions;

    private RecordedHolds(final Path dir, final long[] positions, final Map<Long, MismatchDump.Disputed> disputed,
                          final String unreadable) {
        this.dir = dir;
        this.disputed = Map.copyOf(disputed);
        this.positions = positions;
        this.unreadable = unreadable;
    }

    /** Reads the directory; a missing one holds nothing. */
    static RecordedHolds read(final File mismatchDir) {
        final Path dir = Objects.requireNonNull(mismatchDir, "mismatchDir").toPath();
        if (Files.notExists(dir, LinkOption.NOFOLLOW_LINKS)) {
            return new RecordedHolds(dir, new long[0], Map.of(), null);
        }
        final TreeSet<Long> held = new TreeSet<>();
        final Map<Long, MismatchDump.Disputed> disputed = new HashMap<>();
        String unreadable = null;
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (final Path entry : entries) {
                if (Files.isRegularFile(entry)) {
                    continue; // an operator's note, never a record
                }
                final String name = entry.getFileName().toString();
                if (name.equals("lost+found")) {
                    continue; // the file system's own, at the top of a mount
                }
                final long position = position(name);
                if (position < 0) {
                    unreadable = "'" + name + "' in " + dir + " names no position";
                    continue;
                }
                final MismatchDump.Disputed copy = MismatchDump.disputed(entry.resolve(MismatchDump.REPORT), position);
                if (copy == null || !Files.exists(entry.resolve(RESOLVED))) {
                    held.add(position);
                    if (copy != null) {
                        disputed.put(position, copy);
                    }
                }
            }
        } catch (final IOException | RuntimeException failed) {
            unreadable = dir + " cannot be read: " + failed;
        }
        return new RecordedHolds(dir, held.stream().mapToLong(Long::longValue).toArray(), disputed, unreadable);
    }

    /** The position a record directory is named after, -1 when the name is not one. */
    private static long position(final String name) {
        try {
            final long p = Long.parseLong(name);
            return Long.toString(p).equals(name) ? p : -1;
        } catch (final NumberFormatException notAPosition) {
            return -1;
        }
    }

    /** Null, or why the record cannot be read: then the replica holds and no compare can release it. */
    String unreadable() {
        return unreadable;
    }

    boolean active() {
        return unreadable != null || positions.length > 0;
    }

    /** The lowest held position (the compare that has to run next), -1 when none. */
    long first() {
        final long[] p = positions;
        return p.length == 0 ? -1 : p[0];
    }

    /** The held positions, ascending. */
    long[] positions() {
        return positions.clone();
    }

    /** The copy the mismatch at {@code position} is about, null when its report is missing, torn or unreadable. */
    MismatchDump.Disputed disputed(final long position) {
        return disputed.get(position);
    }

    /** What an operator reads while the compare at {@code position} has not run again. */
    String text(final long position) {
        return "oracle mismatch at " + position + " on record in " + dir.resolve(Long.toString(position));
    }

    /** How a hold ends whose compare cannot run again. */
    String operatorStep(final long position) {
        return "held until an operator stops the replica and moves " + dir.resolve(Long.toString(position)) + " out of "
                + dir;
    }

    /** The {@code /ready} text while a mismatch is on record, null when none is. */
    String readyText() {
        if (unreadable != null) {
            return "held: oracle mismatch record: " + unreadable;
        }
        final long p = first();
        return p < 0 ? null : "held: " + text(p);
    }

    /**
     * Marks the mismatch at {@code position} settled on disk, then drops it.
     *
     * @throws IOException when the mark could not be written; the hold stays
     */
    void resolve(final long position, final String why) throws IOException {
        MismatchDump.FILES.writeText(dir.resolve(Long.toString(position)).resolve(RESOLVED), why + "\n", false);
        MismatchDump.FILES.forceDirectory(dir.resolve(Long.toString(position)));
        positions = Arrays.stream(positions).filter(p -> p != position).toArray();
    }
}
