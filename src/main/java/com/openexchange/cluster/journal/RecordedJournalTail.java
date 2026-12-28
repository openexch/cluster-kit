// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.journal;

import com.openexchange.cluster.shadow.ShadowReplay;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.NanoClock;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The largest journal seq the recordings of one journal stream hold, for a journal whose every message carries its seq
 * at one fixed offset. Bounded and read only: it lists every recording of the stream, reads the last message of each
 * with a positive length and answers the largest. The newest recording alone is not enough: a process that died during
 * its replay may have left it short of an older one. A recording that is still active is read to its current end.
 *
 * <p>The last message is read by {@link RecordingTail}: the replay starts at the start of the recording, at the base of
 * the term that holds its end, or just after the last message an earlier read of the same {@code RecordingTail}
 * delivered. A message too short for a seq does not count. A last term with no message is {@link Unknown}: no skip is
 * taken then, the safe direction.</p>
 *
 * <p>Each replay takes its bytes from the {@link TailReadBudget} first. A read whose deadline passes while it waits
 * answers {@link Unknown}; what it already read stays in the {@code RecordingTail} for the next one. One owner thread
 * for a shared {@code RecordingTail}; the replays are serial.</p>
 */
public final class RecordedJournalTail implements JournalTail {

    private record Rec(long id, long start, long stop, int termLength) {
    }

    private final Aeron aeron;
    private final AeronArchive archive;
    private final NanoClock clock;
    private final String channelFragment;
    private final int streamId;
    private final RecordingTail<Long> tail;
    private final TailReadBudget budget;
    private int answered;

    /**
     * @param archive         a client of the archive that records the journal, for the time of the reads
     * @param channelFragment what the recorded channel contains
     * @param tail            what earlier reads of these recordings delivered ({@link #newTail})
     */
    public RecordedJournalTail(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                               final String channelFragment, final int streamId, final RecordingTail<Long> tail,
                               final TailReadBudget budget) {
        this.aeron = Objects.requireNonNull(aeron, "aeron");
        this.archive = Objects.requireNonNull(archive, "archive");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.channelFragment = Objects.requireNonNull(channelFragment, "channelFragment");
        this.streamId = streamId;
        this.tail = Objects.requireNonNull(tail, "tail");
        this.budget = Objects.requireNonNull(budget, "budget");
    }

    /** @param seqOffset where every message carries its seq, a little-endian long */
    public static RecordingTail<Long> newTail(final int seqOffset) {
        return new RecordingTail<>((buffer, offset, length, header) ->
                length >= seqOffset + Long.BYTES
                        ? buffer.getLong(offset + seqOffset, java.nio.ByteOrder.LITTLE_ENDIAN) : null);
    }

    /** @param timeoutNs the whole read's budget ({@code SHADOW_LOAD_TIMEOUT_MS}) */
    @Override
    public Result read(final long timeoutNs) {
        final long deadlineNs = clock.nanoTime() + timeoutNs;
        answered = 0;
        final List<Rec> recs = new ArrayList<>();
        try {
            long from = 0;
            while (true) {
                final int before = recs.size();
                final int n = archive.listRecordingsForUri(from, 100, channelFragment, streamId,
                        (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp, startPosition,
                         stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId,
                         stream, strippedChannel, originalChannel, sourceIdentity) -> recs.add(
                                 new Rec(recordingId, startPosition, stopPosition, termBufferLength)));
                if (n == 0 || recs.size() == before) {
                    break;
                }
                from = recs.get(recs.size() - 1).id() + 1;
            }
        } catch (final RuntimeException listFailed) {
            return new Unknown("listing journal recordings failed: " + listFailed);
        }
        // recordings the archive no longer lists (purged whole) are forgotten; recording ids are never reused
        tail.retain(id -> {
            for (final Rec r : recs) {
                if (r.id() == id) {
                    return true;
                }
            }
            return false;
        });
        long max = -1;
        int read = 0;
        int active = 0;
        for (final Rec r : recs) {
            long stop = r.stop();
            if (stop == AeronArchive.NULL_POSITION) {
                try {
                    stop = archive.getRecordingPosition(r.id());
                } catch (final RuntimeException positionFailed) {
                    return new Unknown("recording position of active journal recording " + r.id() + ": "
                            + positionFailed);
                }
                if (stop == AeronArchive.NULL_POSITION) {
                    // stopped between the listing and now: read its descriptor stop position again
                    try {
                        stop = archive.getStopPosition(r.id());
                    } catch (final RuntimeException stopFailed) {
                        return new Unknown("stop position of journal recording " + r.id() + ": " + stopFailed);
                    }
                } else {
                    active++;
                }
            }
            if (stop <= r.start()) {
                continue;
            }
            final long seq;
            try {
                seq = lastSeq(r, stop, deadlineNs);
            } catch (final RuntimeException readFailed) {
                return new Unknown("last message of journal recording " + r.id() + " [" + r.start() + "," + stop
                        + "): " + readFailed, TailReadBudget.isDeadline(readFailed));
            }
            answered++;
            if (seq == Long.MIN_VALUE) {
                return new Unknown("no journal message in the last term of recording " + r.id() + " [" + r.start()
                        + "," + stop + ")");
            }
            read++;
            max = Math.max(max, seq);
        }
        if (read == 0) {
            return new NoJournal(recs.size());
        }
        return new Known(max, read, active);
    }

    /**
     * The journalSeq of the last message of {@code [max(r.start, base of the term holding stop - 1), stop)}, or
     * {@code Long.MIN_VALUE} when that range holds none.
     */
    private long lastSeq(final Rec r, final long stop, final long deadlineNs) {
        final long want = TailReadBudget.estimate(r.start(), stop, r.termLength(), tail.resumePosition(r.id()));
        budget.acquireOrThrow(want, deadlineNs);
        if (want > 0 && clock.nanoTime() - deadlineNs >= 0) {
            // the room came at the deadline: no replay is started past it (an end that did not move replays nothing)
            budget.settle(want, 0);
            throw new TailReadBudget.DeadlineException("deadline reached as the tail read budget made room ("
                    + budget + ")");
        }
        final long before = tail.replayBytes();
        try {
            final Long seq = tail.last(new ShadowReplay(aeron, archive, clock), r.id(), r.start(), stop,
                    r.termLength(), deadlineNs);
            return seq == null ? Long.MIN_VALUE : seq;
        } finally {
            budget.settle(want, tail.replayBytes() - before);
        }
    }

    /**
     * The recordings the last {@link #read} got an answer for before it ended: a read that ran out of time answered
     * the ones before the one it stopped in.
     */
    @Override
    public int answered() {
        return answered;
    }
}
