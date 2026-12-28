// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.exceptions.AeronException;
import org.agrona.concurrent.SystemNanoClock;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The log lines of the errors Aeron hands to a node's error handler. A broken member can report the same error more
 * than a thousand times a second, each with its stack trace: that fills the disk, and a journal that limits its input
 * drops the line that says why the member ended.
 *
 * <p>The first error of a kind is printed at once and in full. Another one of that kind is counted, and one line every
 * {@link #INTERVAL_NS} says how often it came and what the last one said. A kind is the type of the error and of its
 * cause, their messages without the numbers in them, and the place that raised it.</p>
 *
 * <p>At most {@link #MAX_KINDS} kinds are remembered; the one not seen for the longest time makes room. A place whose
 * message varies in more than its numbers (it can quote a client) gets {@link #MAX_TEXTS_PER_PLACE} kinds; its further
 * messages share one more. So the log stays bounded whatever the messages say.</p>
 *
 * <p>Only the lines are limited. The caller counts every error and acts on it, and what an {@link EngineLifecycle}
 * prints does not come through here. Give {@link #printOpenCounts} to {@link EngineLifecycle#beforeLastLine}, so that
 * the counts still open are in the log before the line that says why the process ended. No thread runs and nothing is
 * allocated while no error comes.</p>
 */
public final class RepeatedErrorLog {

    /** How often a kind that keeps coming gets a line. */
    public static final long INTERVAL_NS = TimeUnit.SECONDS.toNanos(10);
    static final int MAX_KINDS = 64;
    static final int MAX_TEXTS_PER_PLACE = 8;

    /** How long the end of the process waits for a thread that is printing. */
    private static final long END_WAIT_MS = 1_000;
    private static final int MAX_KEY_CHARS = 1_000;
    private static final int MAX_LINE_CHARS = 4_000;
    private static final int MAX_CAUSES = 8;

    private record Key(String place, String text) { }

    private static final class Kind {
        private long total = 1;
        private long open;
        private long countedFromNs;
        private long lastNumber;
        private Throwable last;
    }

    private final Consumer<String> error;
    private final Consumer<String> warn;
    private final LongSupplier nanoClock;
    private final boolean ownThread;
    private final ReentrantLock lock = new ReentrantLock();
    /** Least recently seen first; under the lock, as are the fields of its kinds and the two below. */
    private final Map<Key, Kind> kinds = new LinkedHashMap<>(16, 0.75f, true);
    private long nextDueNs;
    private boolean printing;

    /**
     * @param error where the line of an error goes
     * @param warn  where the line of an error goes that Aeron itself calls a warning
     */
    public RepeatedErrorLog(final Consumer<String> error, final Consumer<String> warn) {
        this(error, warn, SystemNanoClock.INSTANCE::nanoTime, true);
    }

    /** With the clock given, and without the thread that prints a count when no further error comes (tests). */
    RepeatedErrorLog(final Consumer<String> error, final Consumer<String> warn, final LongSupplier nanoClock,
                     final boolean ownThread) {
        this.error = error;
        this.warn = warn;
        this.nanoClock = nanoClock;
        this.ownThread = ownThread;
    }

    /** Print or count {@code t}, the node's {@code number}th Aeron error. Any thread may call it. */
    public void onError(final long number, final Throwable t) {
        lock.lock();
        try {
            final long nowNs = nanoClock.getAsLong();
            final Kind kind = seen(t);
            if (kind == null) {
                sink(t).accept("Aeron error #" + number + ": " + trace(t));
            } else {
                kind.total++;
                kind.lastNumber = number;
                kind.last = t;
                if (kind.open++ == 0) {
                    kind.countedFromNs = nowNs;
                    due(nowNs + INTERVAL_NS);
                }
            }
            printDue(nowNs);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Print the counts that are still open. For the end of the process: it waits a moment for a thread that is
     * printing, and gives up rather than hold the end.
     */
    public void printOpenCounts() {
        try {
            if (!lock.tryLock(END_WAIT_MS, TimeUnit.MILLISECONDS)) {
                return;
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        try {
            final long nowNs = nanoClock.getAsLong();
            for (final Kind kind : kinds.values()) {
                print(kind, nowNs);
            }
        } finally {
            lock.unlock();
        }
    }

    /** The remembered kind of {@code t}; null when it is a new one, which is remembered from now on. */
    private Kind seen(final Throwable t) {
        final StackTraceElement[] trace = t.getStackTrace();
        final String place = trace.length == 0 ? "" : trace[0].toString();
        Key key = new Key(place, text(t));
        Kind kind = kinds.get(key);
        if (kind != null) {
            return kind;
        }
        int texts = 0;
        for (final Key known : kinds.keySet()) {
            if (known.place.equals(place) && known.text != null) {
                texts++;
            }
        }
        if (texts >= MAX_TEXTS_PER_PLACE) {
            key = new Key(place, null);
            kind = kinds.get(key);
            if (kind != null) {
                return kind;
            }
        }
        if (kinds.size() >= MAX_KINDS) {
            final Iterator<Kind> oldest = kinds.values().iterator();
            print(oldest.next(), nanoClock.getAsLong());
            oldest.remove();
        }
        kinds.put(key, new Kind());
        return null;
    }

    /** Type and message of {@code t} and of its cause, without the digits: positions and ids differ every time. */
    private static String text(final Throwable t) {
        final StringBuilder out = new StringBuilder();
        appendText(out, t);
        if (t.getCause() != null) {
            appendText(out.append('\n'), t.getCause());
        }
        return out.toString();
    }

    private static void appendText(final StringBuilder out, final Throwable t) {
        final String s = String.valueOf(t);
        final int end = Math.min(s.length(), MAX_KEY_CHARS);
        boolean number = false;
        for (int i = 0; i < end; i++) {
            final char c = s.charAt(i);
            final boolean digit = c >= '0' && c <= '9';
            if (!digit) {
                out.append(c);
            } else if (!number) {
                out.append('#');
            }
            number = digit;
        }
    }

    private Consumer<String> sink(final Throwable t) {
        return t instanceof AeronException e && e.category() == AeronException.Category.WARN ? warn : error;
    }

    private void printDue(final long nowNs) {
        if (nextDueNs == 0 || nowNs - nextDueNs < 0) {
            return;
        }
        nextDueNs = 0;
        for (final Kind kind : kinds.values()) {
            if (kind.open > 0 && nowNs - kind.countedFromNs >= INTERVAL_NS) {
                print(kind, nowNs);
            } else if (kind.open > 0) {
                due(kind.countedFromNs + INTERVAL_NS);
            }
        }
    }

    private void print(final Kind kind, final long nowNs) {
        if (kind.open == 0) {
            return;
        }
        sink(kind.last).accept("Aeron error #" + kind.lastNumber + ": the same error " + kind.open + " more time(s) in "
                + TimeUnit.NANOSECONDS.toSeconds(nowNs - kind.countedFromNs) + " s, " + kind.total
                + " in all; the latest: " + line(kind.last));
        kind.open = 0;
        kind.last = null;
    }

    /** A count is to be printed at {@code atNs} at the latest: the thread that does it runs only while one is open. */
    private void due(final long atNs) {
        if (nextDueNs == 0 || atNs - nextDueNs < 0) {
            nextDueNs = atNs == 0 ? 1 : atNs;
        }
        if (ownThread && !printing) {
            final Thread t = new Thread(this::printWhileOpen, "repeated-error-log");
            t.setDaemon(true);
            try {
                t.start();
                printing = true;
            } catch (final OutOfMemoryError noThread) {
                // the next error, or the end of the process, prints the count
            }
        }
    }

    private void printWhileOpen() {
        while (true) {
            final long waitNs;
            lock.lock();
            try {
                final long nowNs = nanoClock.getAsLong();
                printDue(nowNs);
                if (nextDueNs == 0) {
                    printing = false;
                    return;
                }
                waitNs = nextDueNs - nowNs;
            } finally {
                lock.unlock();
            }
            try {
                TimeUnit.NANOSECONDS.sleep(Math.max(waitNs, 1_000_000));
            } catch (final InterruptedException e) {
                return;
            }
        }
    }

    /** What {@code t} says, on one line: a message can quote a client, and must not start a line of its own. */
    private static String line(final Throwable t) {
        final String s = String.valueOf(t);
        return s.substring(0, Math.min(s.length(), MAX_LINE_CHARS)).replaceAll("[^ -~]", "?");
    }

    private static String trace(final Throwable t) {
        final StringBuilder out = new StringBuilder();
        trace(out, "", t, 0);
        return out.toString();
    }

    private static void trace(final StringBuilder out, final String caption, final Throwable t, final int depth) {
        out.append(caption).append(line(t)).append('\n');
        if (depth == MAX_CAUSES) {
            return;
        }
        for (final StackTraceElement frame : t.getStackTrace()) {
            out.append("\tat ").append(frame).append('\n');
        }
        for (final Throwable suppressed : t.getSuppressed()) {
            trace(out, "Suppressed: ", suppressed, depth + 1);
        }
        if (t.getCause() != null) {
            trace(out, "Caused by: ", t.getCause(), depth + 1);
        }
    }
}
