// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.BuildInfo;
import com.openexchange.cluster.DroppedEntries;
import com.openexchange.cluster.EncodeTime;
import com.openexchange.cluster.NodeEndpoint;

import com.openexchange.cluster.shadow.ShadowWriter;
import com.openexchange.cluster.shadow.ShadowWriterThread;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * The digest of this member's own state at its next snapshot, on request. Members that hold the same state answer the
 * same digest for the same position. The request is a file on the member's own disk ({@link StateCheckRequest}); it
 * never enters the log, a snapshot or another member, and is used up by the next snapshot.
 *
 * <p>An engine makes one before it starts its endpoint, and nothing else:</p>
 *
 * <pre>
 * final StateCheck check = new StateCheck(clusterDir, () -> publishedGenesisId, BuildInfo.of(Service.class));
 * producer.stateCheck(check);
 * endpoint.jsonRoute(StateCheck.ROUTE, check);
 * ...
 * check.close();
 * </pre>
 *
 * <p>Threads: one of its own reads the request file and ends a request whose time is over. The service thread arms and
 * takes it ({@link MemberShadowProducer}); without a request that is one volatile read. The digest is computed on the
 * image writer's thread. Nothing that goes wrong here reaches the engine: it is an answer without a digest.</p>
 */
public final class StateCheck implements Function<String, NodeEndpoint.JsonReply>, AutoCloseable {

    /** On the member's node endpoint; {@code GET}, no query. */
    public static final String ROUTE = "/state-check";

    static final long LOOK_MS = 200;

    /** The request in work, null for none, and the answer: replaced together, so neither thread ever mixes two. */
    private record Slot(Ticket ticket, StateCheckAnswer answer) {
    }

    private final Path file;
    private final LongSupplier genesisId;
    private final BuildInfo build;
    private final LongSupplier epochMs;
    private final AtomicReference<Slot> slot;
    private final Set<String> usedIds = new HashSet<>();
    /** What the file held at the last look; null: no file. */
    private byte[] seen;
    /** The file was there at the start but could not be read: what it holds is older than this process. */
    private boolean olderUnread;
    private String readFailure;
    /** Null, or the guard whose finding ends every answer. */
    private volatile DroppedEntries dropped;
    private volatile Thread thread;
    private volatile boolean closed;
    private final CountDownLatch end = new CountDownLatch(1);
    private final File clusterDir;
    /** The last encoding of an earlier process, whichever member's it was; or null. */
    private final EncodeTime earlier;
    /** The last encoding of this process, or null. */
    private volatile EncodeTime measured;
    /** The one on disk; the check's own thread only. */
    private EncodeTime stored;

    /**
     * @param genesisId the genesis this member runs, 0 or below while it knows none; read on a thread of its own
     * @param build     the engine's build
     */
    public StateCheck(final File clusterDir, final LongSupplier genesisId, final BuildInfo build) {
        this(clusterDir, genesisId, build, System::currentTimeMillis);
    }

    StateCheck(final File clusterDir, final LongSupplier genesisId, final BuildInfo build, final LongSupplier epochMs) {
        this.clusterDir = Objects.requireNonNull(clusterDir, "clusterDir");
        this.file = StateCheckRequest.file(clusterDir);
        this.earlier = EncodeTime.read(clusterDir);
        this.genesisId = Objects.requireNonNull(genesisId, "genesisId");
        this.build = Objects.requireNonNull(build, "build");
        this.epochMs = Objects.requireNonNull(epochMs, "epochMs");
        this.slot = new AtomicReference<>(new Slot(null, StateCheckAnswer.idle(build)));
        try {
            seen = read();
            if (seen != null) {
                older(seen);
            }
        } catch (final IOException unreadable) {
            olderUnread = true;
            replace(null, StateCheckAnswer.notKnown(null, build, StateCheckAnswer.Reason.OLDER_THAN_PROCESS));
        }
    }

    /** From a finding of {@code guard} on, every answer is "not known", a digest measured before it too. */
    public StateCheck droppedEntries(final DroppedEntries guard) {
        this.dropped = Objects.requireNonNull(guard, "guard");
        return this;
    }

    /** The last answer; it stays until the next request or the end of the process. */
    public StateCheckAnswer answer() {
        final StateCheckAnswer last = slot.get().answer();
        final DroppedEntries guard = dropped;
        return guard == null || guard.finding() == null ? last
                : StateCheckAnswer.notKnown(last.id(), build, StateCheckAnswer.Reason.DROPPED_ENTRIES);
    }

    /** The {@link #ROUTE}'s handler: always 200 with the answer; a query is refused. */
    @Override
    public NodeEndpoint.JsonReply apply(final String query) {
        return query != null ? new NodeEndpoint.JsonReply(400, "{\"error\":\"no query is taken\"}")
                : new NodeEndpoint.JsonReply(200, answer().toJson());
    }

    /** Begins to look for requests; {@link MemberShadowProducer#stateCheck} calls it. */
    synchronized void start() {
        if (thread != null || closed) {
            return;
        }
        final Thread t = new Thread(this::run, "state-check");
        t.setDaemon(true);
        thread = t;
        t.start();
    }

    @Override
    public synchronized void close() {
        closed = true;
        end.countDown(); // no interrupt: it would close the file the thread may be writing
    }

    private void run() {
        while (!closed) {
            try {
                look();
            } catch (final RuntimeException failed) {
                System.err.println("[STATE-CHECK] looking for a request failed, it is tried again: " + failed);
            }
            store();
            try {
                end.await(LOOK_MS, TimeUnit.MILLISECONDS);
            } catch (final InterruptedException stop) {
                return;
            }
        }
        store();
    }

    // ------------------------------------------------------------------------------------------------ the time it takes

    /** The service thread stood still for {@code ns} to encode this member's whole state, for a check or for an image. */
    void encoded(final int memberId, final long ns, final long bytes) {
        if (ns > 0 && bytes > 0) {
            measured = new EncodeTime(memberId, ns, bytes);
        }
    }

    /**
     * How long this member's encoding takes by the last one it made, or -1 when it made none.
     *
     * @param stateBytes the size of the state now as the newest image tells it; below 0: not known, the size it had then
     */
    long expectedNs(final int memberId, final long stateBytes) {
        final EncodeTime now = measured;
        if (now != null) {
            // the newest image this member looked at may be older than its last encoding: never below that one
            return Math.max(now.ns(), now.nsFor(stateBytes));
        }
        return earlier == null || earlier.memberId() != memberId ? -1
                : stateBytes < 0 ? earlier.ns() : earlier.nsFor(stateBytes);
    }

    /** Keeps the last encoding's time for the next process; not on the service thread. */
    private void store() {
        final EncodeTime now = measured;
        if (now == null || now.equals(stored)) {
            return;
        }
        stored = now; // a failure is said once; the next encoding is another try
        try {
            now.write(clusterDir);
        } catch (final IOException | RuntimeException kept) {
            System.err.println("[STATE-CHECK] " + EncodeTime.FILE_NAME + " cannot be written: " + kept);
        }
    }

    // ------------------------------------------------------------------------------------------------ the file

    /** One look at the file and at the time of the request in work. */
    void look() {
        final Ticket t = slot.get().ticket();
        if (t != null && t.over()) {
            t.notKnown(StateCheckAnswer.Reason.EXPIRED);
        }
        final byte[] now;
        try {
            now = read();
            readFailure = null;
        } catch (final IOException unreadable) {
            if (!unreadable.toString().equals(readFailure)) {
                readFailure = unreadable.toString();
                seen = null;
                replace(null, StateCheckAnswer.notKnown(null, build, olderUnread
                        ? StateCheckAnswer.Reason.OLDER_THAN_PROCESS : StateCheckAnswer.Reason.MALFORMED));
                System.err.println("[STATE-CHECK] the request cannot be read: " + unreadable);
            }
            return;
        }
        if (Arrays.equals(now, seen)) {
            return;
        }
        seen = now;
        if (now == null) {
            olderUnread = false;
            if (t != null) {
                t.withdraw();
            }
        } else if (olderUnread) {
            olderUnread = false;
            older(now);
        } else {
            request(now);
        }
    }

    private byte[] read() throws IOException {
        try (InputStream in = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            return in.readNBytes(StateCheckRequest.MAX_FILE_BYTES + 1);
        } catch (final NoSuchFileException | NotDirectoryException absent) {
            return null;
        }
    }

    private void older(final byte[] bytes) {
        String id = null;
        try {
            id = StateCheckRequest.parse(bytes).id();
            usedIds.add(id);
        } catch (final StateCheckRequest.Malformed unnamed) {
            // older either way
        }
        refuse(id, StateCheckAnswer.Reason.OLDER_THAN_PROCESS, "");
    }

    private void request(final byte[] bytes) {
        final StateCheckRequest r;
        try {
            r = StateCheckRequest.parse(bytes);
        } catch (final StateCheckRequest.Malformed malformed) {
            refuse(null, StateCheckAnswer.Reason.MALFORMED, malformed.getMessage());
            return;
        }
        final Slot current = slot.get();
        if (!usedIds.add(r.id())) {
            if (current.ticket() == null && r.id().equals(current.answer().id())) {
                System.err.println("[STATE-CHECK] id " + r.id() + " was used already: the new request is refused, its"
                        + " answer stays");
            } else {
                refuse(r.id(), StateCheckAnswer.Reason.ID_USED, "");
            }
            return;
        }
        final long now = epochMs.getAsLong();
        final long genesis = genesisId.getAsLong();
        final StateCheckAnswer.Reason refusal = r.notAfterMs() <= now ? StateCheckAnswer.Reason.EXPIRED
                : r.notAfterMs() - now > StateCheckRequest.MAX_AHEAD_MS ? StateCheckAnswer.Reason.TOO_FAR_AHEAD
                : genesis <= 0 ? StateCheckAnswer.Reason.NOT_READY
                : genesis != r.genesis() ? StateCheckAnswer.Reason.OTHER_GENESIS : null;
        if (refusal != null) {
            refuse(r.id(), refusal, "genesis " + genesis);
            return;
        }
        // the answer of the request before stays until the service thread has armed this one or refused it
        replace(new Ticket(r, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(r.notAfterMs() - now)),
                current.answer());
    }

    private void refuse(final String id, final StateCheckAnswer.Reason reason, final String detail) {
        replace(null, StateCheckAnswer.notKnown(id, build, reason));
        System.out.println("[STATE-CHECK] request " + id + " refused: " + reason.text()
                + (detail.isEmpty() ? "" : " (" + detail + ")"));
    }

    private void replace(final Ticket ticket, final StateCheckAnswer answer) {
        slot.set(new Slot(ticket, answer));
    }

    // ------------------------------------------------------------------------------------------------ the request

    /** The request in work, or null; service thread. */
    Ticket ticket() {
        return slot.get().ticket();
    }

    /** The armed request, used up by this call, or null; service thread, inside a snapshot. */
    Ticket take() {
        final Ticket t = slot.get().ticket();
        if (t == null || !t.armed || t.taken) {
            return null;
        }
        t.taken = true;
        return t;
    }

    /** One request from the file to its answer. A request that was replaced or ended meanwhile answers nothing. */
    final class Ticket implements ShadowWriterThread.DigestListener {
        private final StateCheckRequest request;
        private final long deadlineNs;
        private volatile boolean armed;
        private volatile boolean taken;
        private volatile long term = -1;
        private volatile boolean leader;
        /** The image is with the writer's thread, or the answer is given. */
        private volatile boolean used;
        private volatile long encodeMs = -1;

        private Ticket(final StateCheckRequest request, final long deadlineNs) {
            this.request = request;
            this.deadlineNs = deadlineNs;
        }

        StateCheckRequest request() {
            return request;
        }

        boolean armed() {
            return armed;
        }

        boolean taken() {
            return taken;
        }

        boolean used() {
            return used;
        }

        /** Its time is over before a snapshot used it. */
        boolean over() {
            return !taken && late();
        }

        /** Its time is over. */
        boolean late() {
            return System.nanoTime() - deadlineNs >= 0;
        }

        boolean sameLeadership(final long termNow, final boolean leaderNow) {
            return term == termNow && leader == leaderNow;
        }

        void arm(final long termNow, final boolean leaderNow) {
            term = termNow;
            leader = leaderNow;
            if (answer(StateCheckAnswer.armed(request.id(), build, termNow, leaderNow), this)) {
                armed = true;
            }
        }

        void withdraw() {
            if (!taken) {
                notKnown(StateCheckAnswer.Reason.WITHDRAWN);
            }
        }

        void notKnown(final StateCheckAnswer.Reason reason) {
            used = true;
            answer(StateCheckAnswer.notKnown(request.id(), build, reason), null);
        }

        /** The image was encoded and is on its way to {@link #onDigest}. */
        void encoded(final long ms) {
            encodeMs = ms;
        }

        void handedOver() {
            used = true;
        }

        @Override
        public void onDigest(final ShadowWriterThread.Request image, final Long digest, final String failure,
                             final ShadowWriter.WriteResult written) {
            if (digest == null) {
                System.err.println("[STATE-CHECK] request " + request.id() + ": no digest: " + failure);
                answer(StateCheckAnswer.notKnown(request.id(), build, StateCheckAnswer.Reason.DIGEST_FAILED), null);
                return;
            }
            final boolean ok = written != null && written.ok();
            answer(new StateCheckAnswer(request.id(), StateCheckAnswer.State.MEASURED, image.at().logPosition(),
                    image.at().leadershipTermId(), leader, digest, image.identity().payloadLayoutHint(),
                    StateCheckAnswer.text(build), (long)image.image().payloadLength(), encodeMs, ok,
                    written != null && !ok ? StateCheckAnswer.Reason.WRITE_FAILED : null), null);
        }

        /** @return false when this request is no longer the one in work: its answer is dropped */
        private boolean answer(final StateCheckAnswer answer, final Ticket next) {
            final Slot now = slot.get();
            if (now.ticket() != this || !slot.compareAndSet(now, new Slot(next, answer))) {
                return false;
            }
            System.out.println("[STATE-CHECK] " + answer.toJson());
            return true;
        }
    }
}
