// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.shadow.ShadowKind;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * What the replica did, newest last: a bounded in-memory ring of events ({@code REPLICA_ACTIVITY_CAPACITY}), served
 * newest first on {@code GET /activity}, one INFO log line per event and a count per kind in {@code /metrics}.
 *
 * <p>The replica is off the latency path: every thread of the process (the reader, the shadow writer, housekeeping,
 * the backup agent, the error handler) appends here. One short lock covers the append and the read; the log line is
 * printed outside it. Nothing here reaches a cluster member.</p>
 *
 * <p>Each event: a sequence number (1, 2, ... for the life of the process), the wall time in microseconds of the
 * epoch, the {@link Kind}, the shadow kind when it is about one shadow, the log position it is about (-1 when none),
 * a duration in microseconds and a size in bytes where they apply (-1 otherwise), and a short message.
 * {@link #instance} is the process's start time in microseconds: a reader that sees it change knows the sequence
 * restarted.</p>
 *
 * <p>The wall clock is injected ({@link ReplicaProcess} passes the epoch clock): the timestamps are for the reader,
 * never an input of a decision, and the follower's closure reads no clock of its own.</p>
 */
public final class ReplicaActivity {

    /** How a reader should colour an event. */
    public enum Severity {
        INFO,
        WARN,
        CRITICAL
    }

    /** Every step the replica reports. */
    public enum Kind {
        /** The process launched its archive, backup and endpoint. */
        PROCESS_STARTED(Severity.INFO),
        /** Bootstrap found the live log recording L. */
        LOG_RECORDING_FOUND(Severity.INFO),
        /** Bootstrap or re-bootstrap pulled a shadow from a source (or tried to). */
        SHADOW_PULLED(Severity.INFO),
        /** The engine was restored from a shadow. */
        RESTORED(Severity.INFO),
        /** The engine starts from genesis (the log starts at 0). */
        GENESIS_START(Severity.INFO),
        /** Bootstrap or re-bootstrap refused (the text says which); the process exits. */
        REFUSED(Severity.CRITICAL),
        /** The follower started applying L. */
        FOLLOW_STARTED(Severity.INFO),
        /** The applied position reached the recorded position. */
        CAUGHT_UP(Severity.INFO),
        /** Recorded minus applied passed {@code REPLICA_READY_MAX_LAG_BYTES}. */
        FELL_BEHIND(Severity.WARN),
        /** A sample of the applied position (at most one per {@code REPLICA_ACTIVITY_APPLIED_SAMPLE_MS}). */
        APPLIED(Severity.INFO),
        /** L's recording counter stopped being alive (the backup reset or the supplier went away). */
        LIVE_RECORDING_LOST(Severity.WARN),
        /** L's recording counter is alive again. */
        LIVE_RECORDING_ALIVE(Severity.INFO),
        /** The engine adopted its genesis (a genesis start): triggers now produce shadows. */
        GENESIS_ADOPTED(Severity.INFO),
        /** A backup response named a newer member snapshot. */
        MEMBER_SNAPSHOT_NAMED(Severity.INFO),
        /** The backup retrieved a member snapshot set into the replica's archive. */
        MEMBER_SNAPSHOT_RETRIEVED(Severity.INFO),
        /** The backup agent reset its cycle (a failure the supplier or the network reported). */
        BACKUP_RESET(Severity.WARN),
        /** A snapshot action or the LOCAL fallback asked for a shadow. */
        SHADOW_TRIGGER(Severity.INFO),
        /** An image was serialized (an ALIGNED one is then held for its member compare). */
        SHADOW_SERIALIZED(Severity.INFO),
        /** A trigger wrote nothing (writer busy, UNVERIFIED, stale, before the genesis). */
        SHADOW_SKIPPED(Severity.WARN),
        /** The writer thread took an image. */
        SHADOW_WRITE_STARTED(Severity.INFO),
        /** The image is recorded in the replica's archive. */
        SHADOW_WRITE_DONE(Severity.INFO),
        /** The writer refused or failed the image. */
        SHADOW_WRITE_FAILED(Severity.WARN),
        /** The held ALIGNED image equals the member snapshot at the same position. */
        ORACLE_MATCH(Severity.INFO),
        /** The held ALIGNED image differs from the member snapshot of the same genesis. */
        ORACLE_MISMATCH(Severity.CRITICAL),
        /** The member snapshot at that position belongs to another genesis. */
        ORACLE_OTHER_GENESIS(Severity.CRITICAL),
        /** No member snapshot can ever be compared with the held image; it is dropped. */
        ORACLE_UNVERIFIABLE(Severity.WARN),
        /** No member snapshot arrived within {@code REPLICA_VERIFY_WAIT_MS}; the held image is dropped. */
        ORACLE_TIMEOUT(Severity.WARN),
        /** A newer ALIGNED replaced the held image before its compare. */
        ORACLE_SUPERSEDED(Severity.INFO),
        /** The replica became VERIFIED: STANDBY and LOCAL shadows may be written. */
        VERIFIED(Severity.INFO),
        /** The replica is no longer VERIFIED. */
        VERIFICATION_LOST(Severity.WARN),
        /** Retention purged own shadows. */
        SHADOWS_PURGED(Severity.INFO),
        /** The shadow floor moved. */
        FLOOR_MOVED(Severity.INFO),
        /** Segments of L below the floor were purged. */
        LOG_PURGED(Severity.INFO),
        /** Retrieved member snapshot sets beyond the keep count were purged. */
        RETRIEVED_SETS_TRIMMED(Severity.INFO),
        /** Orphan recordings were purged. */
        ORPHANS_PURGED(Severity.INFO),
        /** Crashed writes of this producer from an earlier process were purged. */
        CRASHED_WRITES_PURGED(Severity.INFO),
        /** A re-bootstrap was decided: the process restarts (exit 3). */
        REBOOTSTRAP_DECIDED(Severity.CRITICAL),
        /** A re-bootstrap attempt found no shadow above L.stop. */
        REBOOTSTRAP_NOT_TAKEN(Severity.WARN),
        /** The fence latched: nothing is written from here on. */
        FENCED(Severity.CRITICAL),
        /** The oracle mismatch hold: the process stays up and serves its evidence until stopped. */
        HELD(Severity.CRITICAL),
        /** The external media driver is gone; the process exits. */
        DRIVER_LOST(Severity.CRITICAL),
        /** An Aeron error the process's error handler saw. */
        AERON_ERROR(Severity.WARN),
        /** The process is closing. */
        STOPPING(Severity.INFO);

        private final Severity severity;

        Kind(final Severity severity) {
            this.severity = severity;
        }

        public Severity severity() {
            return severity;
        }
    }

    /** One event; {@code shadow} is null, {@code position}, {@code durationUs} and {@code bytes} -1 when none. */
    public record Event(long seq, long timeUs, Kind kind, ShadowKind shadow, long position, long durationUs,
                        long bytes, String message) {
    }

    /** One read: the events (newest first) and where the ring stood. */
    public record Page(long instance, int capacity, long newestSeq, long oldestSeq, boolean truncated,
                       List<Event> events) {
    }

    /** No position, duration or size. */
    public static final long NONE = -1;
    /** The page size {@code GET /activity} answers without {@code limit}. */
    public static final int DEFAULT_LIMIT = 100;
    /** Longest message kept; a longer one is cut with an ellipsis (a fence reason can be long). */
    static final int MAX_MESSAGE = 2_000;

    private final Event[] ring;
    private final LongSupplier epochMicros;
    private final Consumer<String> log;
    private final long instance;
    private final AtomicLongArray byKind = new AtomicLongArray(Kind.values().length);
    private long newest;

    /**
     * @param capacity    {@code REPLICA_ACTIVITY_CAPACITY}
     * @param epochMicros the wall clock in microseconds of the epoch
     * @param log         where each event's INFO line goes ({@code System.out::println} in the process)
     */
    public ReplicaActivity(final int capacity, final LongSupplier epochMicros, final Consumer<String> log) {
        final String refused = ReplicaConfig.activityCapacityRefusal(capacity);
        if (refused != null) {
            throw new IllegalArgumentException(refused);
        }
        this.ring = new Event[capacity];
        this.epochMicros = Objects.requireNonNull(epochMicros, "epochMicros");
        this.log = Objects.requireNonNull(log, "log");
        this.instance = epochMicros.getAsLong();
    }

    /** An event about no shadow, with no duration or size. */
    public long emit(final Kind kind, final long position, final String message) {
        return emit(kind, null, position, NONE, NONE, message);
    }

    /**
     * Append one event and print its line. Safe from any thread.
     *
     * @return its sequence number
     */
    public long emit(final Kind kind, final ShadowKind shadow, final long position, final long durationUs,
                     final long bytes, final String message) {
        Objects.requireNonNull(kind, "kind");
        final String text = message == null ? "" : message.length() <= MAX_MESSAGE ? message
                : message.substring(0, MAX_MESSAGE - 3) + "...";
        final long now = epochMicros.getAsLong();
        final Event e;
        synchronized (this) {
            final long seq = ++newest;
            e = new Event(seq, now, kind, shadow, position, durationUs, bytes, text);
            ring[(int)((seq - 1) % ring.length)] = e;
        }
        byKind.incrementAndGet(kind.ordinal());
        log.accept(line(e));
        return e.seq();
    }

    /** The INFO line of {@code e}. */
    static String line(final Event e) {
        final StringBuilder sb = new StringBuilder(96 + e.message().length());
        sb.append("[REPLICA] activity #").append(e.seq()).append(' ').append(e.kind());
        if (e.shadow() != null) {
            sb.append(' ').append(e.shadow());
        }
        if (e.position() >= 0) {
            sb.append(" pos=").append(e.position());
        }
        if (e.bytes() >= 0) {
            sb.append(" bytes=").append(e.bytes());
        }
        if (e.durationUs() >= 0) {
            sb.append(" us=").append(e.durationUs());
        }
        return sb.append(": ").append(e.message()).toString();
    }

    /**
     * The events with a sequence number above {@code after}, newest first, at most {@code limit} of them.
     * {@code truncated} is true when events above {@code after} are no longer in the ring or did not fit the limit:
     * the reader missed some.
     */
    public Page page(final long after, final int limit) {
        if (after < 0) {
            throw new IllegalArgumentException("after must be >= 0: " + after);
        }
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1: " + limit);
        }
        final List<Event> out = new ArrayList<>(Math.min(limit, ring.length));
        final long newestSeq;
        final long oldestSeq;
        synchronized (this) {
            newestSeq = newest;
            oldestSeq = newestSeq == 0 ? 0 : Math.max(1, newestSeq - ring.length + 1);
            for (long seq = newestSeq; seq > after && seq >= oldestSeq && out.size() < limit; seq--) {
                out.add(ring[(int)((seq - 1) % ring.length)]);
            }
        }
        final long firstWanted = after + 1;
        final long lowestReturned = out.isEmpty() ? newestSeq + 1 : out.get(out.size() - 1).seq();
        final boolean truncated = newestSeq >= firstWanted && lowestReturned > firstWanted;
        return new Page(instance, ring.length, newestSeq, oldestSeq, truncated, List.copyOf(out));
    }

    /** The feed's wall clock, in microseconds of the epoch. */
    public long nowUs() {
        return epochMicros.getAsLong();
    }

    /** The process's start time in microseconds of the epoch; it changes with every process. */
    public long instance() {
        return instance;
    }

    public int capacity() {
        return ring.length;
    }

    /** The sequence number of the newest event, 0 before the first. */
    public synchronized long newestSeq() {
        return newest;
    }

    /** {@code replica_activity_events_total{kind}}. */
    public long total(final Kind kind) {
        return byKind.get(kind.ordinal());
    }

    // ------------------------------------------------------------------------------------------------ JSON

    /**
     * The answer of {@code GET /activity}: an HTTP status and a JSON body. Its own type, not the endpoint's: this class
     * is in the closure of the follower and the trigger policy, which must never reach the node endpoint (an HTTP
     * server, and the member readiness it can be built from); {@link ReplicaProcess} adapts it to the route.
     */
    public record Reply(int status, String body) {
    }

    /**
     * {@code GET /activity?after=<seq>&limit=<n>}: {@code after} 0 or more (default 0), {@code limit} 1 to the
     * capacity (default {@value #DEFAULT_LIMIT}). Any other parameter, a repeated one or a value that is not a plain
     * decimal number is refused with 400. {@code state} appends the replica's current state as the members of one
     * JSON object (no braces), or nothing.
     */
    public Reply reply(final String rawQuery, final Consumer<StringBuilder> state) {
        long after = 0;
        int limit = Math.min(DEFAULT_LIMIT, ring.length);
        boolean sawAfter = false;
        boolean sawLimit = false;
        if (rawQuery != null && !rawQuery.isEmpty()) {
            for (final String pair : rawQuery.split("&", -1)) {
                final int eq = pair.indexOf('=');
                final String name = eq < 0 ? pair : pair.substring(0, eq);
                final String value = eq < 0 ? null : pair.substring(eq + 1);
                switch (name) {
                    case "after" -> {
                        if (sawAfter) {
                            return refused("after is given twice");
                        }
                        sawAfter = true;
                        final long v = decimal(value);
                        if (v < 0) {
                            return refused("after must be a decimal number >= 0: " + value);
                        }
                        after = v;
                    }
                    case "limit" -> {
                        if (sawLimit) {
                            return refused("limit is given twice");
                        }
                        sawLimit = true;
                        final long v = decimal(value);
                        if (v < 1 || v > ring.length) {
                            return refused("limit must be a decimal number 1.." + ring.length + ": " + value);
                        }
                        limit = (int)v;
                    }
                    default -> {
                        return refused("unknown parameter " + name + " (after, limit)");
                    }
                }
            }
        }
        final Page page = page(after, limit);
        final StringBuilder sb = new StringBuilder(256 + page.events().size() * 160);
        sb.append("{\"schema\":1,\"instance\":").append(page.instance())
                .append(",\"capacity\":").append(page.capacity())
                .append(",\"newestSeq\":").append(page.newestSeq())
                .append(",\"oldestSeq\":").append(page.oldestSeq())
                .append(",\"after\":").append(after)
                .append(",\"truncated\":").append(page.truncated())
                .append(",\"nowUs\":").append(epochMicros.getAsLong());
        if (state != null) {
            final int mark = sb.length();
            sb.append(',');
            state.accept(sb);
            if (sb.length() == mark + 1) {
                sb.setLength(mark);
            }
        }
        sb.append(",\"events\":[");
        boolean first = true;
        for (final Event e : page.events()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            event(sb, e);
        }
        sb.append("]}");
        return new Reply(200, sb.toString());
    }

    private static Reply refused(final String why) {
        final StringBuilder sb = new StringBuilder("{\"error\":");
        string(sb, why);
        return new Reply(400, sb.append('}').toString());
    }

    /** A plain decimal number (digits only, at most 18), else -1. */
    static long decimal(final String v) {
        if (v == null || v.isEmpty() || v.length() > 18) {
            return -1;
        }
        long out = 0;
        for (int i = 0; i < v.length(); i++) {
            final char c = v.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
            out = out * 10 + (c - '0');
        }
        return out;
    }

    static void event(final StringBuilder sb, final Event e) {
        sb.append("{\"seq\":").append(e.seq())
                .append(",\"timeUs\":").append(e.timeUs())
                .append(",\"kind\":\"").append(e.kind()).append('"')
                .append(",\"severity\":\"").append(e.kind().severity()).append('"');
        if (e.shadow() != null) {
            sb.append(",\"shadowKind\":\"").append(e.shadow()).append('"');
        }
        if (e.position() >= 0) {
            sb.append(",\"position\":").append(e.position());
        }
        if (e.durationUs() >= 0) {
            sb.append(",\"durationUs\":").append(e.durationUs());
        }
        if (e.bytes() >= 0) {
            sb.append(",\"bytes\":").append(e.bytes());
        }
        sb.append(",\"message\":");
        string(sb, e.message());
        sb.append('}');
    }

    /** A JSON string literal of {@code s} (quotes, backslashes and control characters escaped). */
    public static void string(final StringBuilder sb, final String s) {
        if (s == null) {
            sb.append("null");
            return;
        }
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20 || c == 0x2028 || c == 0x2029) {
                        sb.append(String.format("\\u%04x", (int)c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }
}
