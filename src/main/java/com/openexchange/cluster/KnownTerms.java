// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.RecordingLog;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

/**
 * The leadership terms a member knows, and the one question asked of them: is a position in the log of one term still
 * part of the cluster's log?
 *
 * <p>The rule: a later term begins where the terms before it end. State that was applied in a term beyond the base
 * position of a later term holds entries the cluster does not have. A position equal to the base is the ordinary end of
 * a term and no finding.</p>
 *
 * <p>A later term cannot begin above such state and hide it. A new leader takes no entry before a second member has the
 * new term in its own recording log, which that member writes before it reports that it is ready; so of the other members
 * only one that knows the term can win the next election, and that term begins at the end of the winner's log.</p>
 *
 * <p>The terms are the valid term entries of the {@link RecordingLog} and the lines of the {@link DroppedEntriesMark}.
 * An incomplete list can miss a finding.</p>
 *
 * <p>A filed term need not have begun at its base. A leader-elect files its term, and names its base to the others,
 * before it writes the term's event; when it gives the election up in between, the term before goes on there. The
 * recording log does not show it, so without more every filed term counts and in doubt the state is not good. A member
 * that saw its log go on there has it in its mark ({@link DroppedEntriesMark.NotBegun}) and passes such a term over
 * while it applies its log. A start from a snapshot or an image does not: it takes an older one then.</p>
 */
public final class KnownTerms {

    /** One term: its base and, when the recording log has it, its end ({@code -1}: open). */
    record Term(long id, long base, long end, long recordingId) {
    }

    /** Where the log of a term ends for the cluster: the lowest base of the later terms, and the term that has it. */
    public record Bound(long laterTerm, long base) {
    }

    private final List<Term> terms;

    private KnownTerms(final List<Term> terms) {
        this.terms = terms;
    }

    /** The terms in {@code clusterDir}: its recording log, when there is one, and its mark. */
    public static KnownTerms read(final File clusterDir) {
        return read(clusterDir, new RecordingLogReader(clusterDir, () -> 0)); // one look needs no clock
    }

    /** As above for somebody who asks often, with the {@code reader} of that directory he keeps. */
    public static KnownTerms read(final File clusterDir, final RecordingLogReader reader) {
        return of(reader.exists() ? reader.read().entries() : List.of(), DroppedEntriesMark.read(clusterDir));
    }

    /** The terms the mark in {@code dir} alone has. */
    public static KnownTerms marked(final File dir) {
        return of(List.of(), DroppedEntriesMark.read(dir));
    }

    static KnownTerms of(final List<RecordingLog.Entry> entries, final List<DroppedEntriesMark.Line> marks) {
        final List<Term> terms = new ArrayList<>();
        for (final RecordingLog.Entry e : entries) {
            if (e.type == RecordingLog.ENTRY_TYPE_TERM && e.isValid) {
                terms.add(new Term(e.leadershipTermId, e.termBaseLogPosition, e.logPosition, e.recordingId));
            }
        }
        for (final DroppedEntriesMark.Line m : marks) {
            terms.add(new Term(m.laterTerm(), m.base(), -1, -1));
        }
        return new KnownTerms(List.copyOf(terms));
    }

    /** Whether any term is known. */
    public boolean any() {
        return !terms.isEmpty();
    }

    /** The bound the later terms set for {@code term}, or null while none is known. */
    public Bound boundOf(final long term) {
        Bound lowest = null;
        for (final Term t : terms) {
            if (t.id() > term && (lowest == null || t.base() < lowest.base())) {
                lowest = new Bound(t.id(), t.base());
            }
        }
        return lowest;
    }

    /** The bound that state applied up to {@code position} in {@code term} is beyond, or null: the state is good. */
    public Bound passed(final long term, final long position) {
        final Bound bound = boundOf(term);
        return bound != null && bound.base() < position ? bound : null;
    }

    /** As above, but a term that did not begin at its base counts only for a state older than the entry seen there. */
    Bound passed(final long term, final long position, final List<DroppedEntriesMark.NotBegun> notBegun) {
        Bound lowest = null;
        for (final Term t : terms) {
            if (t.id() > term && t.base() < position && (lowest == null || t.base() < lowest.base())
                    && notBegun.stream().noneMatch(n -> n.is(t) && n.entryTerm() <= term)) {
                lowest = new Bound(t.id(), t.base());
            }
        }
        return lowest;
    }

    /** The terms the recording log has, with the recording each is in. */
    List<Term> filed() {
        return terms.stream().filter(t -> t.recordingId() >= 0).toList();
    }

    /**
     * The term of the state at {@code position}: of the newest snapshot there, else the term the log has there; -1 when
     * nothing says so. A position that ends one term and begins the next belongs to the one it ends.
     */
    static long termAt(final List<RecordingLog.Entry> entries, final long position) {
        long snapshot = -1;
        long term = -1;
        long base = -1;
        for (final RecordingLog.Entry e : entries) {
            if (!e.isValid) {
                continue;
            }
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.logPosition == position) {
                snapshot = Math.max(snapshot, e.leadershipTermId);
            } else if (e.type == RecordingLog.ENTRY_TYPE_TERM && e.termBaseLogPosition < position
                    && (e.termBaseLogPosition > base || e.termBaseLogPosition == base && e.leadershipTermId > term)) {
                term = e.leadershipTermId;
                base = e.termBaseLogPosition;
            }
        }
        return snapshot >= 0 ? snapshot : term;
    }

    /** The end the recording log has for {@code term}; -1 while the term is open or unknown. */
    long endOf(final long term) {
        for (final Term t : terms) {
            if (t.id() == term && t.end() >= 0) {
                return t.end();
            }
        }
        return -1;
    }
}
