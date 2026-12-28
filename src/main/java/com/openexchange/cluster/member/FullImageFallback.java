// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * When a member in shadow mode writes a full image instead of a stub. A stub frees no log until two producers wrote
 * equal images; while one of them is down the log would grow with every snapshot. An engine that prefers a pause to a
 * growing disk asks this class at each snapshot, on the service thread, and wires
 * {@link MemberShadowHousekeeping#fullImageFallback()}.
 *
 * <ul>
 *   <li><b>To full images:</b> when none of this member's last {@link #UNWITNESSED_LIMIT} snapshots has a witnessed
 *       image. A full image frees the log up to its position. The followers keep writing their shadows beside it, or
 *       no pair could ever form again.</li>
 *   <li><b>Back to stubs:</b> when the snapshot before this one had a witnessed image {@link #FIRST_PAIRS} times in a
 *       row. It must be the snapshot before this one and not an older one: the full image there may have freed the log
 *       up to it, and a stub needs an image from which the log still leads on.</li>
 *   <li><b>After a start from a full snapshot:</b> full images from the first snapshot on, and back to stubs by the
 *       same rule. The log below that full snapshot may be gone; a stub that finds no image would leave the member
 *       with nothing to start from.</li>
 *   <li><b>No flapping:</b> a member that needs full images again within {@link #RELAPSE_SNAPSHOTS} snapshots of its
 *       return must see twice as many pairs before the next return, up to {@link #MAX_PAIRS}; one that stayed on
 *       stubs longer starts from {@link #FIRST_PAIRS} again.</li>
 *   <li><b>Two images disagree:</b> no change to full images, because a full image would free the log that shows which
 *       of the two is right. A member that already writes them goes on (its last stub may have no image left), and its
 *       log is held ({@code ShadowFloor.holdOnConflict}).</li>
 *   <li><b>Skip window:</b> always a stub; the engine is ahead of the snapshot position there.</li>
 * </ul>
 *
 * <p>Each member decides for itself: a snapshot's payload is not replicated, and either kind restores the same state.
 * Nothing is persisted: the engine says what the member started from ({@link #startedFrom}), and a member that did not
 * start from a full snapshot starts with stubs and needs {@link #UNWITNESSED_LIMIT} snapshots again.
 * {@link #startedFrom} and {@link #onSnapshot} run on the service thread only; the gauges are volatile for the exporter.</p>
 */
public final class FullImageFallback {

    public static final int UNWITNESSED_LIMIT = 3;
    public static final int FIRST_PAIRS = 2;
    public static final int MAX_PAIRS = 8;
    public static final int RELAPSE_SNAPSHOTS = 10;

    /** What this member's state came from when its process started. */
    public enum Start {
        /** A full snapshot: the log below it may be gone. */
        FULL,
        /** A stub: the state came from an image. */
        STUB,
        /** No snapshot: an empty start, or the whole log from position 0. */
        NOTHING
    }

    /**
     * What the housekeeping knows about pairs of images.
     *
     * @param position the newest position at or below this member's newest snapshot with a witnessed image, or -1
     * @param conflict two images of one position disagree
     * @param missing  the members (the leader left out) whose image of the newest snapshot has not arrived
     */
    public record Witnessed(long position, boolean conflict, List<Integer> missing) {
        public Witnessed {
            missing = List.copyOf(missing);
        }
    }

    private static final Witnessed NOTHING = new Witnessed(-1, false, List.of());
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'UTC'")
            .withZone(ZoneOffset.UTC);

    private final String who;
    private final Supplier<Witnessed> witnessed;
    private final LongSupplier wallClockMs;
    /** This member's newest snapshot positions, oldest first; at most {@link #UNWITNESSED_LIMIT}. */
    private final Deque<Long> snapshots = new ArrayDeque<>();
    private long lastWitnessed = -1;
    private long lastWitnessedMs;
    private int pairsInARow;
    /** Snapshots since the last return to stubs; -1 before the first one. */
    private int sinceReturn = -1;
    /** Null until the engine said it. */
    private Start start;
    /** Full only because the member started from a full snapshot; nothing is missing yet. */
    private boolean fromStart;
    private boolean startLinePrinted;
    private volatile boolean full;
    private volatile int pairsNeeded = FIRST_PAIRS;
    private volatile long entered;

    /**
     * @param engineName  the engine's name as an operator knows it, for the alarm
     * @param witnessed   {@code MemberShadowHousekeeping.witnessed()}; null while nothing is known yet
     * @param wallClockMs epoch milliseconds, for the alarm text only
     */
    public FullImageFallback(final String engineName, final int memberId, final Supplier<Witnessed> witnessed,
                             final LongSupplier wallClockMs) {
        this.who = Objects.requireNonNull(engineName, "engineName") + " member " + memberId;
        this.witnessed = Objects.requireNonNull(witnessed, "witnessed");
        this.wallClockMs = Objects.requireNonNull(wallClockMs, "wallClockMs");
        this.lastWitnessedMs = wallClockMs.getAsLong();
    }

    /** The view of a running housekeeping, whichever one the service holds at the time. */
    public static Supplier<Witnessed> of(final Supplier<MemberShadowHousekeeping> housekeeping) {
        return () -> {
            final MemberShadowHousekeeping hk = housekeeping.get();
            return hk == null ? null : hk.witnessed();
        };
    }

    /**
     * Called once, after the restore and before the first snapshot.
     *
     * @throws IllegalStateException when it was called before
     */
    public void startedFrom(final Start from) {
        Objects.requireNonNull(from, "from");
        if (start != null) {
            throw new IllegalStateException("startedFrom(" + from + "): already started from " + start);
        }
        start = from;
        fromStart = from == Start.FULL;
        full = fromStart;
    }

    /**
     * Called once per snapshot, before it is written.
     *
     * @param position     the snapshot's log position
     * @param inSkipWindow the engine was restored ahead of this position
     * @return true: write a full image (and let the producer write its shadow beside it)
     * @throws IllegalStateException without {@link #startedFrom}: a stub could leave the member with nothing to start from
     */
    public boolean onSnapshot(final long position, final boolean inSkipWindow) {
        if (start == null) {
            throw new IllegalStateException("FullImageFallback.startedFrom was not called: the engine must say what this"
                    + " member started from before its first snapshot");
        }
        final Witnessed known = witnessed.get();
        final Witnessed w = known == null ? NOTHING : known;
        if (w.position() > lastWitnessed) {
            lastWitnessed = w.position();
            lastWitnessedMs = wallClockMs.getAsLong();
        }
        // a pair seen once stays seen: a restarted holder withdraws its statement until it has read its images again
        final long unwitnessed = snapshots.stream().filter(p -> p > lastWitnessed).count();
        if (full) {
            // from here on a pair is missing, as it would be after a start with stubs
            fromStart &= unwitnessed < UNWITNESSED_LIMIT;
            pairsInARow = !snapshots.isEmpty() && w.position() == snapshots.peekLast() ? pairsInARow + 1 : 0;
            if (pairsInARow >= pairsNeeded && !w.conflict()) {
                full = false;
                sinceReturn = fromStart ? -1 : 0; // a start is no fault: what comes next is the first one
                fromStart = false;
                System.out.println("[SNAPSHOT] " + who + " writes small snapshots again: verified images arrived for "
                        + pairsInARow + " snapshots in a row. Orders no longer wait at a snapshot.");
            }
        } else {
            sinceReturn = sinceReturn < 0 ? -1 : sinceReturn + 1;
            if (unwitnessed >= UNWITNESSED_LIMIT && !w.conflict()) {
                full = true;
                entered++;
                pairsInARow = 0;
                pairsNeeded = sinceReturn >= 0 && sinceReturn <= RELAPSE_SNAPSHOTS
                        ? Math.min(MAX_PAIRS, pairsNeeded * 2) : FIRST_PAIRS;
            }
        }
        snapshots.addLast(position);
        if (snapshots.size() > UNWITNESSED_LIMIT) {
            snapshots.removeFirst();
        }
        if (full && !fromStart) {
            System.err.println("[SNAPSHOT] CRITICAL: " + alarm(w));
        } else if (full && !startLinePrinted) {
            startLinePrinted = true;
            System.out.println("[SNAPSHOT] " + who + " started from a full snapshot and writes full ones until "
                    + pairsNeeded + " snapshots in a row have a verified pair of images. This is a normal start.");
        }
        return full && !inSkipWindow;
    }

    private String alarm(final Witnessed w) {
        return who + " writes full snapshots, because no second verified image has arrived since "
                + TIME.format(Instant.ofEpochMilli(lastWitnessedMs)) + ". Orders wait at every snapshot until "
                + pairsNeeded + " snapshots in a row have one (now " + pairsInARow + ")."
                + (w.missing().isEmpty() ? "" : " Check member "
                + w.missing().stream().map(String::valueOf).collect(Collectors.joining(" and member ")) + ".")
                + (w.conflict() ? " Two images of one position disagree: the log is kept until an operator decides." : "");
    }

    /** True while this member writes full images. */
    public boolean full() {
        return full;
    }

    public int pairsNeeded() {
        return pairsNeeded;
    }

    public void metrics(final MemberMetrics body) {
        body.gauge("snapshot_full_fallback", "1 while this member writes full snapshots (orders wait at every"
                + " snapshot). No second verified image arrives: a follower is away or behind, or snapshots come faster"
                + " than a pair is verified. The first snapshots after a start from a full one count too", () -> full ? 1 : 0);
        body.counter("snapshot_full_fallback_total", "Times this member changed from stubs to full snapshots",
                () -> entered);
        body.gauge("snapshot_full_fallback_pairs_needed", "Snapshots in a row that must have a verified pair before stubs"
                + " return", () -> pairsNeeded);
    }
}
