// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.AgentTerminationException;
import org.agrona.concurrent.NanoClock;

import java.io.File;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/**
 * Ends a member whose state holds entries that are not in the cluster's log ({@link KnownTerms} has the rule). It asks
 * nobody: the terms in the member's own recording log and the positions its own service applied decide.
 *
 * <p>The service thread says what it applies ({@link #startedAt}, {@link #newTerm}, {@link #entry}) and asks
 * {@link #check} before it writes a snapshot or an image and again before it hands one over. The highest applied
 * position is kept for every term, because a later term's entry can be filed after the service has gone on.</p>
 *
 * <p>Two things lead to a look at the recording log. A thread of its own looks every {@value #LOOK_MS} ms, whether
 * entries come or not. And the library reports when it cuts the log ({@link #onError}): from then on the service thread
 * looks before its next entry. That report is only an early sign. When its text changes, the looks of this thread, at a
 * new term, at a change of role and at every snapshot still find the same.</p>
 *
 * <p>After such a report the end the recording log gives for the current term counts too, when it was written in this
 * process: the library writes it when it cuts, before the later term is filed. Without the report it does not count: an
 * end can also be left over from a shutdown.</p>
 *
 * <p>A filed term, or a reported end, does not count where a member saw its own log go on ({@link OwnLog}). For a filed
 * term that is written into the mark before it is used, because a restart applies the same entries again and cannot see
 * it any more. Every look searches the filed terms that have no
 * answer yet, so the line is there soon after the entry. A copy of
 * the log is not looked into: nobody cuts it.</p>
 *
 * <p>A finding is final. The service thread gets a {@link Stop} from every call, the {@link DroppedEntriesMark} is on
 * the disk before anybody is told, and then the reaction runs, once.</p>
 */
public final class DroppedEntries implements AutoCloseable {

    static final long LOOK_MS = 50;
    /** Terms kept for the comparison; a term this far back has long been compared with the ones after it. */
    static final int TERMS_KEPT = 256;
    /** The start of the library's message when it cuts a member's log. */
    static final String LOG_CUT_REPORT = "Truncating Cluster Log";
    /** Between two readings of a finding: a term entry that is being written may read as anything. */
    private static final long CONFIRM_NS = TimeUnit.MILLISECONDS.toNanos(2);

    /** The state holds entries of {@code term} up to {@code applied}; the cluster's log of it ends at {@code base}. */
    public record Finding(long term, long applied, long laterTerm, long base) {
        @Override
        public String toString() {
            return "applied=" + applied + " in term=" + term + ", term=" + laterTerm + " begins at base=" + base + ": "
                    + (applied - base) + " bytes of entries in this member's state are not in the cluster's log";
        }
    }

    /** Thrown on the service thread: nothing may be applied or written any more. */
    public static final class Stop extends AgentTerminationException {
        private static final long serialVersionUID = 1L;

        Stop(final Finding finding) {
            this("this member holds dropped entries: " + finding);
        }

        Stop(final String why) {
            super(why);
        }
    }

    private record Applied(long term, long position, long endAtFirst) {
    }

    private static final VarHandle POSITION;

    static {
        try {
            POSITION = MethodHandles.lookup().findVarHandle(DroppedEntries.class, "position", long.class);
        } catch (final ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final File clusterDir;
    private final RecordingLogReader recordingLog;
    /** Null for a copy of the log. */
    private final OwnLog ownLog;
    private final Consumer<Finding> reaction;
    /** Null: nobody asks this directory's mark how far its log is the cluster's. */
    private final Consumer<String> cutUnwritten;
    private final Consumer<String> log;
    /** Guarded by this: the terms before the current one. */
    private final List<Applied> earlier = new ArrayList<>();
    /** The current term and the end the recording log had for it when the service came to it; written under this. */
    private long term = -1;
    private long endAtFirst = -1;
    /** The highest position applied in the current term; written by the service thread. */
    private long position = -1;
    /** The library reported a cut; the service thread looks before its next entry. */
    private volatile boolean reported;
    /** Guarded by this: a cut was reported since the current term began. */
    private boolean cutInTerm;
    /** No entry beyond this position is applied; set together with {@link #cutInTerm}. */
    private volatile long bound = Long.MAX_VALUE;
    private volatile Finding finding;
    /** The mark could not take the line of the cut: why. As final as a finding. */
    private volatile String unwritten;
    /** Service thread: a finding of an earlier process may still wait for the cut of the log. */
    private boolean cutAwaited = true;
    private volatile boolean closed;
    private Thread looker;
    private String unreadable;
    /** Guarded by this: the last recording log read and its terms; the reader gives the same one until it changed. */
    private RecordingLog readLog;
    private KnownTerms readTerms;
    /** Guarded by this: the filed terms that did not begin at their base; null until the service starts. */
    private List<DroppedEntriesMark.NotBegun> notBegun;
    /** Guarded by this: the filed terms with the event of a term at their base, as {@link #key}. */
    private final Set<DroppedEntriesMark.NotBegun> begun = new HashSet<>();
    /** Guarded by this: the end the current term went on at, after a reported cut; -1: none. */
    private long wentOnAt = -1;
    /** Guarded by this: the terms every earlier position was compared with; their positions change no more. */
    private KnownTerms earlierCompared;

    /**
     * For a copy of the log, whose directory is given up at a finding.
     *
     * @param clock    for the look at the recording log's age
     * @param reaction runs once, on the thread that made the finding, after the mark is written; it must not wait for
     *                 the service thread
     */
    public DroppedEntries(final File clusterDir, final NanoClock clock, final Consumer<Finding> reaction,
                          final Consumer<String> log) {
        this(clusterDir, clock, reaction, null, log);
    }

    /**
     * For a member, which starts again in the same directory and has its archive in {@code archive} beside it.
     *
     * @param cutUnwritten ends the member, with the reason, when the mark cannot say that the log is cut; runs once, on
     *                     the service thread
     */
    public DroppedEntries(final File clusterDir, final NanoClock clock, final Consumer<Finding> reaction,
                          final Consumer<String> cutUnwritten, final Consumer<String> log) {
        this.clusterDir = Objects.requireNonNull(clusterDir, "clusterDir");
        this.recordingLog = new RecordingLogReader(clusterDir, clock);
        this.ownLog = cutUnwritten == null ? null
                : new OwnLog(new File(clusterDir.getAbsoluteFile().getParentFile(), "archive"));
        this.reaction = Objects.requireNonNull(reaction, "reaction");
        this.cutUnwritten = cutUnwritten;
        this.log = Objects.requireNonNull(log, "log");
    }

    // ------------------------------------------------------------------------------------------ the service thread

    /** The service starts from the snapshot at {@code position}, 0 without one; the recording log has its term. */
    public void startedAt(final long position) {
        final RecordingLog now = position > 0 && recordingLog.exists() ? recordingLog.read() : null;
        startedAt(now == null ? -1 : KnownTerms.termAt(now.entries(), position), position);
    }

    /** The service starts from an image of {@code term} at {@code position}. */
    public void startedAt(final long term, final long position) {
        synchronized (this) {
            if (ownLog != null) {
                ownLog.started();
                if (notBegun == null) {
                    notBegun = new ArrayList<>(DroppedEntriesMark.notBegun(clusterDir));
                }
            }
        }
        enter(term, position);
        check();
    }

    /**
     * A term event, before it is applied. {@code position} is the end of its entry.
     *
     * <p>For a finding of an earlier process this is where its entries are gone from the member's own log. The service
     * is given entries of that log only: a replay of its recording, or the leader's, which the archive records behind
     * what the recording has. A new leader's first answer names the base of the term after the member's last one; when
     * the recording reaches beyond it the consensus module has the archive cut it there, waits for that, and begins its
     * election again, before it copies, replays or joins anything. A recording has no gap and no second content for a
     * position, so one that has the event of the later term has nothing of the earlier ones above its base. A snapshot
     * or an image of the later term shows none of this: it can come from another member.</p>
     */
    public void newTerm(final long term, final long base, final long position) {
        final Finding before;
        final boolean older;
        synchronized (this) {
            older = term < this.term; // a start from an image passes entries older than its state
            before = this.term >= 0 && term > this.term && base < this.position
                    ? new Finding(this.term, this.position, term, base) : null;
        }
        if (before != null) {
            found(before);
        }
        if (!older) {
            check();
        }
        cut(term);
        if (!older) {
            enter(term, position);
        }
    }

    /** Before anything of the term is applied: nothing may be written above the base while the mark still bounds the log. */
    private void cut(final long term) {
        if (cutUnwritten == null || !cutAwaited) {
            return;
        }
        if (unwritten == null) {
            try {
                cutAwaited = !DroppedEntriesMark.cut(clusterDir, term, () -> finding != null);
                return;
            } catch (final RuntimeException e) {
                unwritten = "the mark of dropped entries cannot say that this member's log is cut: " + e;
                cutUnwritten.accept(unwritten);
            }
        }
        throw new Stop(unwritten);
    }

    private synchronized void enter(final long term, final long position) {
        if (term != this.term) {
            if (this.term >= 0) {
                if (earlier.size() == TERMS_KEPT) {
                    earlier.remove(0);
                }
                earlier.add(new Applied(this.term, this.position, endAtFirst));
                earlierCompared = null;
            }
            this.term = term;
            this.position = position;
            cutInTerm = false;
            bound = Long.MAX_VALUE;
            wentOnAt = -1;
            final KnownTerms now = read();
            endAtFirst = now == null ? -1 : now.endOf(term);
        } else {
            this.position = Math.max(position, this.position);
        }
    }

    /** Before an entry is applied; {@code position} is its end. No system call, no lock, unless a cut was reported. */
    public void entry(final long position) {
        if (reported || finding != null || unwritten != null || position > bound) {
            beforeEntry(position);
        }
        applied(position);
    }

    /** Entries up to {@code position} are applied; without a look. For a caller that applies many at once. */
    public void applied(final long position) {
        if (position > this.position) {
            POSITION.setOpaque(this, position);
        }
    }

    private void beforeEntry(final long next) {
        check();
        if (next > bound) {
            // the end of this term is known and the entry is beyond it
            final Finding beyond;
            synchronized (this) {
                beyond = new Finding(term, next, term + 1, bound);
            }
            found(beyond);
            throw new Stop(finding);
        }
    }

    /** Looks now. Before a snapshot or an image is written, and again before it is handed over; at a change of role. */
    public void check() {
        look();
        final Finding f = finding;
        if (f != null) {
            throw new Stop(f);
        }
        final String why = unwritten;
        if (why != null) {
            throw new Stop(why);
        }
    }

    // ------------------------------------------------------------------------------------------------- any thread

    /** What the consensus module's error handler was given; true when it is the report of a cut. */
    public boolean onError(final Throwable t) {
        final String message = t == null ? null : t.getMessage();
        if (message == null || !message.contains(LOG_CUT_REPORT)) {
            return false;
        }
        reported = true; // first: from here on nothing is applied without a look
        synchronized (this) {
            if (ownLog != null) {
                ownLog.cut(); // before anything is recorded again: the library waits for this call
            }
        }
        final Thread t0 = looker;
        if (t0 != null) {
            LockSupport.unpark(t0);
        }
        return true;
    }

    /** What was found, or null. */
    public Finding finding() {
        return finding;
    }

    /** Whether nothing may be applied any more, for a finding or for a mark that could not be written. */
    boolean stopped() {
        return finding != null || unwritten != null;
    }

    /** Writes {@code f} into the mark of {@code dir}, where a later start reads it ({@link KnownTerms#marked}). */
    public static void mark(final File dir, final Finding f) {
        DroppedEntriesMark.append(dir, new DroppedEntriesMark.Line(f.term(), f.applied(), f.laterTerm(), f.base()));
    }

    /** Begins to look on a thread of its own. */
    public synchronized DroppedEntries start() {
        if (looker == null && !closed) {
            looker = new Thread(this::run, "dropped-entries");
            looker.setDaemon(true);
            looker.start();
        }
        return this;
    }

    @Override
    public void close() {
        final Thread t;
        synchronized (this) {
            closed = true;
            t = looker;
        }
        if (t != null && t != Thread.currentThread()) {
            LockSupport.unpark(t);
        }
    }

    private void run() {
        boolean reserved = false;
        while (!closed && finding == null) {
            if (!reserved && recordingLog.exists()) {
                reserved = true;
                try {
                    DroppedEntriesMark.reserve(clusterDir);
                } catch (final RuntimeException e) {
                    say("CRITICAL: no room is kept for the mark of dropped entries: " + e);
                }
            }
            try {
                look();
            } catch (final RuntimeException | Error failed) {
                say("CRITICAL: looking for dropped entries failed, it is tried again: " + failed);
            }
            LockSupport.parkNanos(this, TimeUnit.MILLISECONDS.toNanos(LOOK_MS));
        }
    }

    private void look() {
        if (finding != null) {
            return;
        }
        final Finding first = compare();
        if (first == null) {
            return;
        }
        LockSupport.parkNanos(this, CONFIRM_NS);
        final Finding second = compare();
        if (second != null && second.base() == first.base() && second.laterTerm() == first.laterTerm()) {
            found(second);
        }
    }

    /** The recording log against every position kept. */
    private synchronized Finding compare() {
        final boolean cut = reported;
        final KnownTerms known = read();
        if (known == null) {
            return null; // tried again at the next look; the report of a cut stays
        }
        final long end = term < 0 ? -1 : known.endOf(term);
        final boolean ended = end >= 0 && end != endAtFirst; // written in this process
        if (ownLog != null && notBegun != null) {
            search(known);
        }
        if (known != earlierCompared) {
            for (final Applied a : earlier) {
                final KnownTerms.Bound b = passed(known, a.term(), a.position());
                if (b != null) {
                    return new Finding(a.term(), a.position(), b.laterTerm(), b.base());
                }
            }
            earlierCompared = known;
        }
        final long applied = (long) POSITION.getOpaque(this);
        final KnownTerms.Bound b = term < 0 ? null : passed(known, term, applied);
        if (b != null) {
            return new Finding(term, applied, b.laterTerm(), b.base());
        }
        if (cut) {
            cutInTerm = true;
            reported = false;
            wentOnAt = -1;
        }
        if (cutInTerm && ended && end != wentOnAt) {
            if (goesOn(known, end)) {
                wentOnAt = end;
                bound = Long.MAX_VALUE;
                return null;
            }
            bound = end;
            if (applied > end) {
                return new Finding(term, applied, term + 1, end);
            }
        }
        return null;
    }

    private KnownTerms.Bound passed(final KnownTerms known, final long term, final long position) {
        final KnownTerms.Bound filed = known.passed(term, position);
        if (filed == null || ownLog == null || notBegun == null) {
            return filed;
        }
        return known.passed(term, position, notBegun);
    }

    /** Whether the current term goes on where a reported cut ended it: who asked for the cut gave the election up. */
    private boolean goesOn(final KnownTerms known, final long end) {
        if (ownLog == null || notBegun == null) {
            return false;
        }
        for (final KnownTerms.Term t : known.filed()) {
            final long there = t.id() == term ? ownLog.termAt(t.recordingId(), end) : OwnLog.UNKNOWN;
            if (there >= 0 && there <= term) {
                return true;
            }
        }
        return false;
    }

    /** The filed term alone; its end can still be written. */
    private static DroppedEntriesMark.NotBegun key(final KnownTerms.Term t) {
        return new DroppedEntriesMark.NotBegun(t.recordingId(), t.id(), t.base(), -1);
    }

    /** Writes down each filed term that this process saw its log pass over. Without its line the term counts. */
    private void search(final KnownTerms known) {
        for (final KnownTerms.Term t : known.filed()) {
            if (begun.contains(key(t)) || notBegun.stream().anyMatch(n -> n.is(t))) {
                continue;
            }
            final long there = ownLog.termAt(t.recordingId(), t.base());
            if (there == OwnLog.EVENT) {
                begun.add(key(t));
            } else if (there >= 0 && there < t.id()) {
                final DroppedEntriesMark.NotBegun line = new DroppedEntriesMark.NotBegun(t.recordingId(), t.id(), t.base(),
                        there);
                try {
                    DroppedEntriesMark.append(clusterDir, line);
                    notBegun.add(line);
                } catch (final RuntimeException e) {
                    say("CRITICAL: it could not be written down that a filed term did not begin (" + line.text() + "): "
                            + e);
                }
            }
        }
    }

    private KnownTerms read() {
        try {
            if (!recordingLog.exists()) {
                return null;
            }
            final RecordingLog now = recordingLog.read();
            unreadable = null;
            if (now != readLog) {
                readTerms = KnownTerms.of(now.entries(), List.of());
                readLog = now;
            }
            return readTerms;
        } catch (final RuntimeException e) {
            final String text = e.toString();
            if (!text.equals(unreadable)) {
                unreadable = text;
                say("the recording log could not be read for the terms, it is read again: " + text);
            }
            return null;
        }
    }

    private void found(final Finding f) {
        synchronized (this) {
            if (finding != null) {
                return;
            }
            finding = f; // the service thread stops here, whatever happens to the mark
            try {
                mark(clusterDir, f);
            } catch (final RuntimeException e) {
                say("CRITICAL: the mark of the dropped entries could not be written: " + e);
            }
        }
        reaction.accept(f);
    }

    private void say(final String line) {
        try {
            log.accept(line);
        } catch (final RuntimeException ignore) {
            // the look goes on without its line
        }
    }
}
