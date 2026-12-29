// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * What a member writes down when it finds that it holds dropped entries, before anything else happens:
 * {@code <cluster dir>/dropped-entries.mark}, one line for each finding. The member may end before the later term is in
 * its recording log; the next start then reads here which snapshots and images it must not use.
 *
 * <p>A line stays true for the life of the directory: the log of these terms ends at this base. A repair, which makes
 * the directory again, takes the file away with it. Two more lines say how far the member is with the findings before
 * them: {@code cut/1}, the member's own log holds none of these entries any more, and {@code ready/1}, the member was
 * ready again. What is after the last line end says nothing: a line that a crash
 * cut, or the {@link #reserve reserve}. Any other line that cannot be read is refused.</p>
 *
 * <p>A line {@code not-begun/1} is no finding, and only the member's own look at its recording log reads it
 * ({@link NotBegun}). It is about the cluster's log, not about this directory, so it stays true in a directory that is
 * made again.</p>
 *
 * <p>The reserve is written while the member is healthy, so a line goes over bytes the file has already and needs no
 * room on the disk. A finding on a full disk may be in no other file: the recording log cannot take the later term
 * either.</p>
 *
 * <p>Every read and write of this process is under one lock: a finding and the end of an earlier one can come from two
 * threads at the same time.</p>
 */
final class DroppedEntriesMark {

    static final String FILE_NAME = "dropped-entries.mark";
    private static final String FORMAT = "dropped/1";
    /** Written once the member was ready again: the findings before it are over. They still refuse their snapshots. */
    private static final String READY = "ready/1";
    /**
     * Written when the member applies the event of the later term, or of one after it: the library has cut the log
     * recording back to the base by then ({@link DroppedEntries#newTerm} says why). The findings before it are still
     * open, but the end of the recording is the end of the cluster's log again.
     */
    private static final String CUT = "cut/1";
    /** Room for about thirty lines. */
    static final int RESERVE = 4096;

    /** Entries of the terms below {@code laterTerm} beyond {@code base} are not in the cluster's log. */
    record Line(long term, long applied, long laterTerm, long base) {
        String text() {
            return FORMAT + " term=" + term + " applied=" + applied + " later_term=" + laterTerm + " base=" + base;
        }
    }

    private static final String NOT_BEGUN = "not-begun/1";

    /**
     * The recording log has {@code laterTerm} at {@code base}, and this member saw its log go on there with an entry of
     * {@code entryTerm}: the later term did not begin there.
     */
    record NotBegun(long recordingId, long laterTerm, long base, long entryTerm) {
        String text() {
            return NOT_BEGUN + " recording=" + recordingId + " later_term=" + laterTerm + " base=" + base + " entry_term="
                    + entryTerm;
        }

        boolean is(final KnownTerms.Term t) {
            return recordingId == t.recordingId() && laterTerm == t.id() && base == t.base();
        }
    }

    private DroppedEntriesMark() {
    }

    static Path file(final File clusterDir) {
        return clusterDir.toPath().resolve(FILE_NAME);
    }

    private static synchronized String text(final File clusterDir) {
        final String text;
        try {
            text = Files.readString(file(clusterDir), StandardCharsets.US_ASCII);
        } catch (final NoSuchFileException none) {
            return "";
        } catch (final IOException e) {
            throw new UncheckedIOException(file(clusterDir) + " cannot be read", e);
        }
        return text;
    }

    /** Every finding of this directory. */
    static List<Line> read(final File clusterDir) {
        return since(clusterDir, false, false);
    }

    /** The findings after the last line that ends one; {@code ready} and {@code cut}: which lines do. */
    private static List<Line> since(final File clusterDir, final boolean ready, final boolean cut) {
        final String text = text(clusterDir);
        final List<Line> out = new ArrayList<>();
        for (int from = 0, end; (end = text.indexOf('\n', from)) >= 0; from = end + 1) {
            final String line = text.substring(from, end);
            if (READY.equals(line) || CUT.equals(line)) {
                if (READY.equals(line) ? ready : cut) {
                    out.clear();
                }
            } else if (line.startsWith(NOT_BEGUN)) {
                notBegun(clusterDir, line);
            } else {
                out.add(parse(clusterDir, line));
            }
        }
        return out;
    }

    /** The filed terms this member saw not begin at their base. */
    static List<NotBegun> notBegun(final File clusterDir) {
        final String text = text(clusterDir);
        return text.substring(0, text.lastIndexOf('\n') + 1).lines().filter(l -> l.startsWith(NOT_BEGUN))
                .map(l -> notBegun(clusterDir, l)).toList();
    }

    private static NotBegun notBegun(final File clusterDir, final String line) {
        final long[] v = values(clusterDir, line, NOT_BEGUN, "recording=", "later_term=", "base=", "entry_term=");
        return new NotBegun(v[0], v[1], v[2], v[3]);
    }

    /** The last finding while the member was not ready since, or null. */
    static Line open(final File clusterDir) {
        final List<Line> lines = since(clusterDir, true, false);
        return lines.isEmpty() ? null : lines.get(lines.size() - 1);
    }

    /** The findings whose entries this member's log recording may still hold, above the lowest of their bases. */
    static List<Line> uncut(final File clusterDir) {
        return since(clusterDir, true, true);
    }

    /**
     * A finding that a later process made again, or null. The log is still not cut, so a start from an older snapshot
     * applies the same entries once more: it does not lead out of the finding.
     */
    static Line foundAgain(final File clusterDir) {
        final List<Line> uncut = uncut(clusterDir);
        for (int i = 1; i < uncut.size(); i++) {
            final Line line = uncut.get(i);
            if (uncut.subList(0, i).stream().anyMatch(b -> b.term() == line.term() && b.laterTerm() == line.laterTerm()
                    && b.base() == line.base())) {
                return line;
            }
        }
        return null;
    }

    /** Why the mark cannot be read, as {@code key=value} without a blank, or null: it can, or there is none. */
    static String unreadable(final File clusterDir) {
        try {
            read(clusterDir);
            return null;
        } catch (final RuntimeException e) {
            final Throwable cause = e instanceof UncheckedIOException ? e.getCause() : null;
            return "mark_unreadable=" + (e.getMessage() + (cause == null ? "" : ": " + cause))
                    .replaceAll("[^A-Za-z0-9_.:/'-]+", "_");
        }
    }

    private static Line parse(final File clusterDir, final String line) {
        final long[] v = values(clusterDir, line, FORMAT, "term=", "applied=", "later_term=", "base=");
        return new Line(v[0], v[1], v[2], v[3]);
    }

    private static long[] values(final File clusterDir, final String line, final String format, final String... keys) {
        final String[] f = line.split(" ", -1);
        final long[] v = new long[keys.length];
        try {
            if (f.length != keys.length + 1 || !format.equals(f[0])) {
                throw new NumberFormatException("format");
            }
            for (int i = 0; i < keys.length; i++) {
                if (!f[i + 1].startsWith(keys[i])) {
                    throw new NumberFormatException(keys[i]);
                }
                v[i] = Long.parseLong(f[i + 1].substring(keys[i].length()));
            }
        } catch (final NumberFormatException e) {
            throw new IllegalStateException(file(clusterDir) + " holds a line that cannot be read: '" + line + "'", e);
        }
        return v;
    }

    /** Adds one line and returns when it is on the disk. */
    static synchronized void append(final File clusterDir, final Line line) {
        append(clusterDir, line.text());
    }

    /** As above. */
    static synchronized void append(final File clusterDir, final NotBegun line) {
        append(clusterDir, line.text());
    }

    /**
     * The member is ready again: the findings before are over, unless {@code finding} has a new one. A finding is there
     * to be read before its line is written, so whichever comes first, its line is never followed by this one.
     *
     * @return false when there is a finding, and nothing was written
     */
    static synchronized boolean ready(final File clusterDir, final java.util.function.BooleanSupplier finding) {
        if (finding.getAsBoolean()) {
            return false;
        }
        append(clusterDir, READY);
        return true;
    }

    /**
     * The member applies the event of {@code term}: when that is the later term of every finding it still had to cut its
     * log for, or one after it, the log is cut, and this says so. Nothing is written once there is a {@code finding} of
     * this process.
     *
     * @return whether no finding is left that waits for this
     */
    static synchronized boolean cut(final File clusterDir, final long term,
                                    final java.util.function.BooleanSupplier finding) {
        if (finding.getAsBoolean()) {
            return false;
        }
        final List<Line> uncut = uncut(clusterDir);
        for (final Line line : uncut) {
            if (term < line.laterTerm()) {
                return false;
            }
        }
        if (!uncut.isEmpty()) {
            append(clusterDir, CUT);
        }
        return true;
    }

    /** Fills the file up behind its last line, so that the next lines need no room on the disk. */
    static synchronized void reserve(final File clusterDir) {
        final Path file = file(clusterDir);
        try (FileChannel channel = open(file)) {
            final long end = lastLineEnd(channel);
            if (channel.size() - end >= RESERVE / 2) {
                return;
            }
            final byte[] blank = new byte[RESERVE];
            java.util.Arrays.fill(blank, (byte) ' ');
            write(channel, blank, end);
            force(clusterDir);
        } catch (final IOException e) {
            throw new UncheckedIOException(file + " cannot be written: " + e.getMessage(), e);
        }
    }

    private static FileChannel open(final Path file) throws IOException {
        return FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    private static long lastLineEnd(final FileChannel channel) throws IOException {
        final ByteBuffer all = ByteBuffer.allocate((int) channel.size());
        while (all.hasRemaining() && channel.read(all, all.position()) >= 0) {
            // to the end
        }
        int at = all.position();
        while (at > 0 && all.get(at - 1) != '\n') {
            at--;
        }
        return at;
    }

    private static void write(final FileChannel channel, final byte[] bytes, final long from) throws IOException {
        final ByteBuffer b = ByteBuffer.wrap(bytes);
        while (b.hasRemaining()) {
            channel.write(b, from + b.position());
        }
        channel.force(true);
    }

    /** An interrupt of the thread, which closes a channel, is kept for after the line. */
    private static void append(final File clusterDir, final String line) {
        final Path file = file(clusterDir);
        boolean interrupted = false;
        long at = -1;
        try {
            while (true) {
                interrupted |= Thread.interrupted();
                try (FileChannel channel = open(file)) {
                    at = at < 0 ? lastLineEnd(channel) : at;
                    write(channel, (line + '\n').getBytes(StandardCharsets.US_ASCII), at);
                    force(clusterDir);
                    return;
                } catch (final ClosedByInterruptException again) {
                    // at the same place: a line that is there twice would say that it was found twice
                } catch (final IOException e) {
                    throw new UncheckedIOException(file + " cannot be written: " + e.getMessage(), e);
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void force(final File clusterDir) throws ClosedByInterruptException {
        try (FileChannel dir = FileChannel.open(clusterDir.toPath(), StandardOpenOption.READ)) {
            dir.force(true); // the name of a new file
        } catch (final ClosedByInterruptException e) {
            throw e;
        } catch (final IOException e) {
            throw new UncheckedIOException(clusterDir + " cannot be forced", e);
        }
    }
}
