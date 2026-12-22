// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * One start for every line a process writes to its log, so a log viewer orders and filters the lines of every member
 * without knowing which component wrote them. {@link #install()} wraps {@code System.out} and {@code System.err}
 * once, at the start of a process, and decides for each of the two on its own what a line starts with:
 * <ul>
 *   <li>a stream that goes to the systemd journal: the priority, {@code <4>[CADENCE] ...}. The journal stores the
 *       time and the priority of a line as fields of their own, so neither is repeated in the text;</li>
 *   <li>any other stream (a terminal, a file, a container's log): the time, ISO-8601 in UTC with milliseconds,
 *       {@code 2026-11-27T11:44:31.654Z [CADENCE] WARNING: ...}.</li>
 * </ul>
 *
 * <h2>In the journal: the priority</h2>
 *
 * <p>A stream goes to the journal when {@code JOURNAL_STREAM} names the device and inode of the stream itself. The
 * variable alone says nothing: a child process inherits it, whatever its own streams are. A stream that cannot be
 * looked at is not the journal.</p>
 *
 * <p>systemd takes the {@code <p>} off the line and stores it. It comes from the level a line starts with, after the
 * line's own time and its {@code [TAG]}s if it has them:</p>
 * <ul>
 *   <li>{@code CRITICAL}, {@code FATAL}: 2. The word stays, it says more than the priority;</li>
 *   <li>{@code ERROR}: 3, {@code WARN} or {@code WARNING}: 4, {@code INFO}: 6, {@code DEBUG}: 7. The word goes, with
 *       its brackets or its colon: {@code [WARN ] Name - text} is {@code <4>Name - text}, and
 *       {@code [CADENCE] WARNING: text} is {@code <4>[CADENCE] text};</li>
 *   <li>no level: 6.</li>
 * </ul>
 * <p>The name of a component may stand before the level in two forms: one word in capitals before a level with a
 * colon ({@code SERVICE CRITICAL: text}), and the name of a process before {@code FATAL (exit n)}. A level word
 * anywhere else is text. A line's own time is taken off. A continuation line (below) gets the priority of the line
 * it belongs to, and an empty line stays empty.</p>
 *
 * <h2>Elsewhere: the time</h2>
 *
 * <p>Every line gets the time it was completed, whoever wrote it (the engine's {@code [TAG]} lines, a library, the
 * head line of a printed stack trace), with three exceptions that keep the line as it is:</p>
 * <ul>
 *   <li>a line that already starts with a time in this format (a logger that stamps its own lines with
 *       {@link #now()});</li>
 *   <li>a continuation line, which belongs to the line above it: it starts with a tab or a space (a stack frame,
 *       an indented block), with {@code Caused by: } or with {@code Suppressed: };</li>
 *   <li>an empty line.</li>
 * </ul>
 *
 * <p>The text after the time is not changed, so whatever looks for a tag or a phrase in a line still finds it.</p>
 *
 * <h2>How a line reaches the stream below</h2>
 *
 * <p>A line is collected in a buffer of {@value #LINE_BUFFER} bytes and handed to the stream below in one write
 * (its start, text and newline together) when its newline arrives, then that stream is flushed. Two threads, or the
 * out and the err wrapper over one file, therefore never interleave inside a line. What a line starts with is
 * decided then, from its first bytes, however many writes it arrived in. A line without a newline stays in the
 * buffer until its newline, or until {@code flush()} is called on the stream, which writes what there is. A line
 * longer than the buffer is written in pieces of the buffer's size as it fills: its start once, before the first
 * piece, and another thread's line may then fall between two pieces. Nothing is allocated per line.</p>
 */
public final class LogTimestamps {

    /** The length of a time: {@code 2026-11-27T11:44:31.654Z}. */
    public static final int LENGTH = 24;

    /** The bytes of one line that are collected before it is written; a longer line is written in pieces. */
    static final int LINE_BUFFER = 8192;

    private static final byte[] CAUSED_BY = "Caused by: ".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SUPPRESSED = "Suppressed: ".getBytes(StandardCharsets.US_ASCII);

    private static final byte[] CRITICAL = "CRITICAL".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] FATAL = "FATAL".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] FATAL_EXIT = "FATAL (exit ".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] ERROR = "ERROR".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] WARNING = "WARNING".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] WARN = "WARN".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] INFO = "INFO".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] DEBUG = "DEBUG".getBytes(StandardCharsets.US_ASCII);

    /** The variable systemd sets to {@code device:inode} of the journal's socket for the streams it connects to it. */
    private static final String JOURNAL_STREAM_ENV = "JOURNAL_STREAM";

    /** What a line starts with. */
    enum Mode {
        /** The time: every stream but the journal. */
        TIME,
        /** The priority, as {@code <p>}: the systemd journal. */
        PRIORITY
    }

    private LogTimestamps() {
    }

    /**
     * Wrap {@code System.out} and {@code System.err} so every line starts with its priority where the stream goes to
     * the systemd journal, and with its time elsewhere. Idempotent. Call first in a process's {@code main}, before
     * any thread writes.
     */
    public static synchronized void install() {
        if (!(System.out instanceof Stamped)) {
            System.setOut(starting(System.out, modeOf("/proc/self/fd/1")));
        }
        if (!(System.err instanceof Stamped)) {
            System.setErr(starting(System.err, errIsJournal() ? Mode.PRIORITY : Mode.TIME));
        }
    }

    /**
     * Whether this process's standard error goes to the systemd journal: for a line written to the descriptor itself,
     * past {@code System.err}, which has to start with its priority there and with its time elsewhere.
     */
    public static boolean errIsJournal() {
        return modeOf("/proc/self/fd/2") == Mode.PRIORITY;
    }

    /** A stream that writes to {@code target} with the time at the start of every line (see the class comment). */
    public static PrintStream stamping(final PrintStream target) {
        return starting(target, Mode.TIME);
    }

    /** A stream that writes to {@code target} with the start of {@code mode} on every line. */
    static PrintStream starting(final PrintStream target, final Mode mode) {
        return new Stamped(target, mode);
    }

    private static Mode modeOf(final String fd) {
        return isJournal(System.getenv(JOURNAL_STREAM_ENV), Path.of(fd)) ? Mode.PRIORITY : Mode.TIME;
    }

    /** Whether {@code journalStream} ({@code device:inode}, or null) names the file {@code stream} leads to. */
    static boolean isJournal(final String journalStream, final Path stream) {
        if (journalStream == null || journalStream.isEmpty()) {
            return false;
        }
        try {
            return journalStream.equals(Files.getAttribute(stream, "unix:dev") + ":"
                + Files.getAttribute(stream, "unix:ino"));
        } catch (final IOException | RuntimeException unreadable) {
            return false;
        }
    }

    /** The time now, in the format of the lines. */
    public static String now() {
        return format(System.currentTimeMillis());
    }

    /** {@code epochMs} in the format of the lines. */
    public static String format(final long epochMs) {
        final byte[] out = new byte[LENGTH];
        format(epochMs, out, 0);
        return new String(out, StandardCharsets.US_ASCII);
    }

    /** Writes the {@value #LENGTH} bytes of {@code epochMs} into {@code out} at {@code offset}; no allocation. */
    static void format(final long epochMs, final byte[] out, final int offset) {
        final long days = Math.floorDiv(epochMs, 86_400_000L);
        final int msOfDay = (int) Math.floorMod(epochMs, 86_400_000L);
        // days since 1970-01-01 to a civil date (the proleptic Gregorian calendar)
        final long z = days + 719_468;
        final long era = Math.floorDiv(z, 146_097);
        final int dayOfEra = (int) (z - era * 146_097);
        final int yearOfEra = (dayOfEra - dayOfEra / 1_460 + dayOfEra / 36_524 - dayOfEra / 146_096) / 365;
        final int dayOfYear = dayOfEra - (365 * yearOfEra + yearOfEra / 4 - yearOfEra / 100);
        final int mp = (5 * dayOfYear + 2) / 153;
        final int day = dayOfYear - (153 * mp + 2) / 5 + 1;
        final int month = mp < 10 ? mp + 3 : mp - 9;
        final int year = (int) (yearOfEra + era * 400) + (month <= 2 ? 1 : 0);
        digits(out, offset, year, 4);
        out[offset + 4] = '-';
        digits(out, offset + 5, month, 2);
        out[offset + 7] = '-';
        digits(out, offset + 8, day, 2);
        out[offset + 10] = 'T';
        digits(out, offset + 11, msOfDay / 3_600_000, 2);
        out[offset + 13] = ':';
        digits(out, offset + 14, msOfDay / 60_000 % 60, 2);
        out[offset + 16] = ':';
        digits(out, offset + 17, msOfDay / 1_000 % 60, 2);
        out[offset + 19] = '.';
        digits(out, offset + 20, msOfDay % 1_000, 3);
        out[offset + 23] = 'Z';
    }

    private static void digits(final byte[] out, final int offset, final int value, final int width) {
        int v = value;
        for (int i = width - 1; i >= 0; i--) {
            out[offset + i] = (byte) ('0' + v % 10);
            v /= 10;
        }
    }

    /** Whether {@code [from, to)} starts with a time in the format of the lines. */
    static boolean startsWithTime(final byte[] b, final int from, final int to) {
        if (to - from < LENGTH) {
            return false;
        }
        for (int i = 0; i < LENGTH; i++) {
            final byte c = b[from + i];
            final boolean ok = switch (i) {
                case 4, 7 -> c == '-';
                case 10 -> c == 'T';
                case 13, 16 -> c == ':';
                case 19 -> c == '.';
                case 23 -> c == 'Z';
                default -> c >= '0' && c <= '9';
            };
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    private static final class Stamped extends PrintStream {
        Stamped(final PrintStream target, final Mode mode) {
            // no auto flush here: the stamper flushes the stream below itself, once per complete line
            super(new Stamper(target, mode), false, target.charset());
        }
    }

    /**
     * Collects one line and writes it to the stream below in one write, with the start its mode gives it (see the
     * class comment).
     */
    private static final class Stamper extends OutputStream {
        private static final int STAMP = LENGTH + 1;

        private final OutputStream out;
        private final boolean journal;
        /** {@code [0, STAMP)} is kept for the start of the line; its bytes follow. */
        private final byte[] line = new byte[STAMP + LINE_BUFFER];
        private int length;
        /** A piece of the current line was already written (a flush, or a line longer than the buffer). */
        private boolean begun;
        /** The priority of the last line that was not a continuation. */
        private byte priority = '6';

        Stamper(final OutputStream out, final Mode mode) {
            this.out = out;
            this.journal = mode == Mode.PRIORITY;
            line[LENGTH] = ' ';
        }

        @Override
        public synchronized void write(final int b) throws IOException {
            add((byte) b);
        }

        @Override
        public synchronized void write(final byte[] b, final int off, final int len) throws IOException {
            for (int i = off, end = off + len; i < end; i++) {
                add(b[i]);
            }
        }

        private void add(final byte c) throws IOException {
            if (length == LINE_BUFFER) {
                emit(); // a line longer than the buffer: this piece now, the rest follows
            }
            line[STAMP + length++] = c;
            if (c == '\n') {
                emit();
                begun = false;
                out.flush();
            }
        }

        /** Writes what is collected in one write, with the line's start before it when this is where the line begins. */
        private void emit() throws IOException {
            if (length == 0) {
                return;
            }
            if (!begun && journal) {
                emitWithPriority();
            } else if (!begun && stamped()) {
                format(System.currentTimeMillis(), line, 0);
                out.write(line, 0, STAMP + length);
            } else {
                out.write(line, STAMP, length);
            }
            begun = true;
            length = 0;
        }

        /** Whether the collected start of a line gets a time. */
        private boolean stamped() {
            return !empty() && !continuation() && !startsWithTime(line, STAMP, STAMP + length);
        }

        private boolean empty() {
            return line[STAMP] == '\n' || line[STAMP] == '\r';
        }

        /** Whether the collected start of a line belongs to the line above it. */
        private boolean continuation() {
            final int end = STAMP + length;
            return line[STAMP] == '\t' || line[STAMP] == ' ' || startsWith(line, STAMP, end, CAUSED_BY)
                || startsWith(line, STAMP, end, SUPPRESSED);
        }

        /** The start of a line for the journal: its priority, without its own time and a level word that repeats it. */
        private void emitWithPriority() throws IOException {
            final int end = STAMP + length;
            int from = STAMP;
            if (empty()) {
                out.write(line, from, length);
                return;
            }
            if (!continuation()) {
                if (startsWithTime(line, from, end) && from + LENGTH < end && line[from + LENGTH] == ' ') {
                    from += LENGTH + 1;
                }
                from = level(from, end);
            }
            line[from - 3] = '<';
            line[from - 2] = priority;
            line[from - 1] = '>';
            out.write(line, from - 3, end - from + 3);
        }

        /**
         * Sets {@link #priority} from the level the head line in {@code [from, end)} starts with, and takes a level
         * word that only repeats it out of the line.
         *
         * @return where the line starts now: what stood before the word is moved up to what follows it
         */
        private int level(final int from, final int end) {
            priority = '6';
            int at = from;
            while (at < end && line[at] == '[') {
                final int close = indexOf((byte) ']', at, end);
                if (close < 0 || close + 1 >= end || line[close + 1] != ' ') {
                    return from; // not a tag
                }
                final int word = wordAt(at + 1, close);
                if (word > 0) {
                    if (blank(at + 1 + word, close)) {
                        return without(from, at, close + 2, end);
                    }
                    priority = '6'; // a tag that only begins with a level word
                }
                at = close + 2;
            }
            int word = wordAt(at, end);
            if (word == 0 && at == from) {
                at = afterName(from, end);
                word = at < 0 ? 0 : wordAt(at, end);
            }
            if (word == 0) {
                return from;
            }
            int next = at + word;
            if (next < end && line[next] == ':') {
                next++;
            }
            if (next < end && line[next] == ' ') {
                next++;
            }
            return without(from, at, next, end);
        }

        /** The line without {@code [word, next)}, unless its priority says less than the word or nothing follows. */
        private int without(final int from, final int word, final int next, final int end) {
            if (priority == '2' || next >= end || line[next] == '\n' || line[next] == '\r') {
                return from;
            }
            System.arraycopy(line, from, line, from + next - word, word - from);
            return from + next - word;
        }

        /**
         * The length of the level word at {@code at}, which sets {@link #priority}, or 0. The word ends at a colon, a
         * space or {@code end}.
         */
        private int wordAt(final int at, final int end) {
            final int length;
            final char p;
            if (isWord(CRITICAL, at, end)) {
                length = CRITICAL.length;
                p = '2';
            } else if (isWord(FATAL, at, end)) {
                length = FATAL.length;
                p = '2';
            } else if (isWord(ERROR, at, end)) {
                length = ERROR.length;
                p = '3';
            } else if (isWord(WARNING, at, end)) {
                length = WARNING.length;
                p = '4';
            } else if (isWord(WARN, at, end)) {
                length = WARN.length;
                p = '4';
            } else if (isWord(INFO, at, end)) {
                length = INFO.length;
                p = '6';
            } else if (isWord(DEBUG, at, end)) {
                length = DEBUG.length;
                p = '7';
            } else {
                return 0;
            }
            priority = (byte) p;
            return length;
        }

        private boolean isWord(final byte[] word, final int at, final int end) {
            final int next = at + word.length;
            return startsWith(line, at, end, word)
                && (next == end || line[next] == ':' || line[next] == ' ' || line[next] == '\n' || line[next] == '\r');
        }

        /** Where the level starts in a line whose component stands before it (see the class comment), or -1. */
        private int afterName(final int from, final int end) {
            boolean oneWordInCapitals = true;
            for (int i = from; i < end; i++) {
                final byte c = line[i];
                if (c == ' ') {
                    if (startsWith(line, i + 1, end, FATAL_EXIT)
                        || oneWordInCapitals && i > from && levelAndColon(i + 1, end)) {
                        return i + 1;
                    }
                    oneWordInCapitals = false;
                } else if (!(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-'
                    || c == '_' || c == '.')) {
                    return -1;
                } else if (c >= 'a' && c <= 'z') {
                    oneWordInCapitals = false;
                }
            }
            return -1;
        }

        private boolean levelAndColon(final int at, final int end) {
            final byte before = priority;
            final int word = wordAt(at, end);
            priority = before;
            return word > 0 && at + word < end && line[at + word] == ':';
        }

        private boolean blank(final int from, final int to) {
            for (int i = from; i < to; i++) {
                if (line[i] != ' ') {
                    return false;
                }
            }
            return true;
        }

        private int indexOf(final byte c, final int from, final int to) {
            for (int i = from; i < to; i++) {
                if (line[i] == c) {
                    return i;
                }
            }
            return -1;
        }

        private static boolean startsWith(final byte[] b, final int from, final int to, final byte[] prefix) {
            if (to - from < prefix.length) {
                return false;
            }
            for (int i = 0; i < prefix.length; i++) {
                if (b[from + i] != prefix[i]) {
                    return false;
                }
            }
            return true;
        }

        /** Writes a line that has no newline yet, as far as it is collected, and flushes the stream below. */
        @Override
        public synchronized void flush() throws IOException {
            emit();
            out.flush();
        }

        @Override
        public synchronized void close() throws IOException {
            emit();
            out.close();
        }
    }
}
