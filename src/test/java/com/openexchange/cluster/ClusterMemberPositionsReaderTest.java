// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.cluster.codecs.ClusterMembersExtendedResponseEncoder;
import io.aeron.cluster.codecs.ClusterMembersQueryDecoder;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The members query's reader on the stream a consensus module controls its service on, over a real driver: a module
 * that answers, and writes numbered messages to its service, which reads every one of them.
 */
public class ClusterMemberPositionsReaderTest {

    private static final String CHANNEL = "aeron:ipc?term-length=128k";
    private static final int TO_SERVICE = 104;
    private static final int TO_MODULE = 105;
    private static final int NUMBERED = 0x7fff_0001;

    @Rule
    public final TemporaryFolder temp = new TemporaryFolder();

    private final AtomicLong nowNs = new AtomicLong(1);
    private MediaDriver driver;
    private Aeron aeron;
    private Module module;
    private ClusterMemberPositions positions;
    private long closedBefore;

    /** The module's and the service's side, one thread each. */
    private static final class Module implements AutoCloseable {
        private final Aeron aeron;
        private final Thread writer;
        private final Thread service;
        /** Questions that arrived, and the id of the last. */
        volatile long asked;
        volatile long lastId;
        /** Nothing is answered; the ids wait in {@link #unanswered} until {@link #late}. */
        volatile boolean mute;
        /** The answers that waited go out before the next one. */
        volatile boolean late;
        final Queue<Long> unanswered = new ConcurrentLinkedQueue<>();
        /** Numbered messages without a pause. */
        volatile boolean flood;
        volatile long written;
        volatile long read;
        volatile String wrong;
        /** Since when the writer cannot write; 0: it can. */
        volatile long blockedSinceNs;
        private volatile boolean running = true;

        Module(final String driverDirectory) {
            aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driverDirectory));
            writer = new Thread(this::write, "module");
            service = new Thread(this::serve, "service");
            service.start();
            writer.start();
        }

        private void write() {
            final MessageHeaderDecoder header = new MessageHeaderDecoder();
            final ClusterMembersQueryDecoder query = new ClusterMembersQueryDecoder();
            final Queue<Long> ids = new ArrayDeque<>();
            final UnsafeBuffer message = new UnsafeBuffer(new byte[1_024]);
            try (Subscription in = aeron.addSubscription(CHANNEL, TO_MODULE);
                 ExclusivePublication out = aeron.addExclusivePublication(CHANNEL, TO_SERVICE)) {
                while (running) {
                    in.poll((buffer, offset, length, h) -> {
                        query.wrapAndApplyHeader(buffer, offset, header);
                        ids.add(query.correlationId());
                    }, 10);
                    for (Long id = ids.poll(); id != null; id = ids.poll()) {
                        lastId = id;
                        if (mute) {
                            unanswered.add(id);
                        } else {
                            for (Long old = late ? unanswered.poll() : null; old != null; old = unanswered.poll()) {
                                answer(out, old);
                            }
                            answer(out, id);
                        }
                        number(out, message);
                        asked++;
                    }
                    if (flood) {
                        number(out, message);
                    }
                    Thread.onSpinWait();
                }
            }
        }

        private void number(final ExclusivePublication out, final UnsafeBuffer message) {
            message.putInt(0, 0);
            message.putInt(4, NUMBERED); // no schema of the cluster
            message.putLong(8, written);
            offer(out, message, 16 + (int)(written % 700));
            written++;
        }

        private void answer(final ExclusivePublication out, final long id) {
            final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer();
            final ClusterMembersExtendedResponseEncoder enc = new ClusterMembersExtendedResponseEncoder();
            enc.wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder())
                    .correlationId(id).currentTimeNs(id).leaderMemberId(0).memberId(0);
            final ClusterMembersExtendedResponseEncoder.ActiveMembersEncoder group = enc.activeMembersCount(3);
            for (int i = 0; i < 3; i++) {
                group.next().leadershipTermId(3).logPosition(id + i).timeOfLastAppendNs(id).memberId(i)
                        .ingressEndpoint("member" + i + ":20002").consensusEndpoint("member" + i + ":20003")
                        .logEndpoint("member" + i + ":20004").catchupEndpoint("member" + i + ":20005")
                        .archiveEndpoint("member" + i + ":20001");
            }
            enc.passiveMembersCount(0);
            offer(out, new UnsafeBuffer(buffer, 0, MessageHeaderEncoder.ENCODED_LENGTH + enc.encodedLength()),
                    MessageHeaderEncoder.ENCODED_LENGTH + enc.encodedLength());
        }

        private void offer(final ExclusivePublication out, final UnsafeBuffer message, final int length) {
            while (running && out.offer(message, 0, length) < 0) {
                if (blockedSinceNs == 0) {
                    blockedSinceNs = System.nanoTime();
                }
                Thread.onSpinWait();
            }
            blockedSinceNs = 0;
        }

        private void serve() {
            try (Subscription in = aeron.addSubscription(CHANNEL, TO_SERVICE)) {
                while (running) {
                    in.poll((buffer, offset, length, header) -> {
                        if (buffer.getInt(offset + 4) == NUMBERED) {
                            if (buffer.getLong(offset + 8) != read || length != 16 + read % 700) {
                                wrong = "message " + buffer.getLong(offset + 8) + " of " + length + " B after " + read;
                            }
                            read++;
                        }
                    }, 50);
                    Thread.onSpinWait();
                }
            }
        }

        boolean blocked() {
            final long since = blockedSinceNs;
            return since != 0 && System.nanoTime() - since > TimeUnit.MILLISECONDS.toNanos(500);
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            writer.join();
            service.join();
            aeron.close();
        }
    }

    @Before
    public void open() throws Exception {
        final String directory = new File(temp.newFolder(), "driver").getAbsolutePath();
        driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(directory)
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnShutdown(true));
        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(directory));
        module = new Module(directory);
        positions = new ClusterMemberPositions(aeron, CHANNEL, TO_SERVICE, TO_MODULE, nowNs::get);
        await("the module and its service to be connected", () -> {
            pass(ClusterMemberPositions.MAX_PAUSE_MS);
            try {
                return answered();
            } catch (final io.aeron.cluster.client.ClusterException notConnected) {
                return false;
            }
        });
        closedBefore = positions.readersClosed();
    }

    @After
    public void close() throws Exception {
        positions.close();
        module.close();
        aeron.close();
        driver.close();
    }

    private static void await(final String what, final BooleanSupplier done) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.getAsBoolean()) {
            assertTrue("timed out: " + what, System.nanoTime() - deadline < 0);
            Thread.yield();
        }
    }

    /** The answer to this question, whole, and to no other. */
    private boolean answered() {
        final ClusterMemberPositions.Snapshot s = positions.query(10_000);
        if (s == null) {
            return false;
        }
        assertEquals(3, s.members.size());
        for (int i = 0; i < 3; i++) {
            assertEquals("the answer to an earlier question", module.lastId + i, s.members.get(i).logPosition);
            assertEquals("member" + i + ":20001", s.members.get(i).archiveEndpoint);
        }
        return true;
    }

    /** A question that is asked and not answered in time; false: it was not asked. */
    private boolean askedInVain() {
        final long before = module.asked;
        final boolean open = positions.readerOpen();
        final long closed = positions.readersClosed();
        assertNull("unknown at once", positions.query(1));
        if (!open && !positions.readerOpen() && closed == positions.readersClosed()) {
            assertEquals(before, module.asked);
            return false;
        }
        await("the question", () -> module.asked > before || module.blocked());
        return true;
    }

    private void pass(final long ms) {
        nowNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(ms));
    }

    /** More questions than the window holds answers, none of them read. */
    @Test(timeout = 120_000)
    public void aReaderThatStandsStillHoldsTheWriterBackOnlyWhileItIsNotClosed() {
        positions.closeOff = true;
        positions.standsStill = true;
        int questions = 0;
        while (!module.blocked() && questions < 1_000) {
            askedInVain();
            questions++;
        }
        assertTrue("the control: the writer is held back", module.blocked());
        System.out.println("[TEST] the writer was held back after " + questions + " questions");

        positions.closeOff = false;
        for (int i = 0; i < ClusterMemberPositions.UNANSWERED_LIMIT; i++) {
            positions.query(1);
        }
        await("the writer to go on", () -> module.blockedSinceNs == 0);

        for (int i = 0; i < 3 * questions; i++) {
            pass(ClusterMemberPositions.MAX_PAUSE_MS);
            assertTrue(askedInVain());
            assertFalse("held back at question " + i, module.blocked());
        }
        await("the service to have read everything", () -> module.read == module.written);
        assertNull(module.wrong);
    }

    /** Each new reader joins between two messages of a writer that does not pause. */
    @Test(timeout = 240_000)
    public void everyReopenedReaderGetsAWholeAnswer() {
        module.flood = true;
        for (int round = 1; round <= 300; round++) {
            final long written = module.written;
            positions.standsStill = true;
            for (int i = 0; i < ClusterMemberPositions.UNANSWERED_LIMIT; i++) {
                assertTrue(positions.readerOpen());
                assertNull(positions.query(1));
            }
            assertFalse(positions.readerOpen());
            assertEquals(closedBefore + round, positions.readersClosed());
            await("the writer to go on", () -> module.written > written + 200);
            positions.standsStill = false;
            pass(ClusterMemberPositions.MAX_PAUSE_MS);
            assertTrue("round " + round, answered());
        }
        module.flood = false;
        await("the service to have read everything", () -> module.read == module.written);
        assertNull(module.wrong);
    }

    @Test(timeout = 120_000)
    public void theAnswerToAnEarlierQuestionIsNone() {
        module.mute = true;
        assertTrue(askedInVain());
        module.mute = false;
        module.late = true;
        assertTrue("on the same reader", answered());

        module.mute = true;
        for (int i = 0; i < ClusterMemberPositions.UNANSWERED_LIMIT; i++) {
            assertTrue(askedInVain());
        }
        assertFalse(positions.readerOpen());
        module.mute = false;
        pass(ClusterMemberPositions.MAX_PAUSE_MS);
        assertTrue("on the next reader", answered());
        assertTrue(module.unanswered.isEmpty());
    }

    @Test(timeout = 120_000)
    public void thePauseGrowsToItsBoundAndAnAnswerResetsIt() {
        module.mute = true;
        for (final long pause : new long[] {10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000}) {
            closesFor(pause);
        }
        module.mute = false;
        assertTrue(answered());
        module.mute = true;
        closesFor(ClusterMemberPositions.FIRST_PAUSE_MS);
        assertTrue("the first pause again", askedInVain());
    }

    private void closesFor(final long pauseMs) {
        for (int i = 0; i < ClusterMemberPositions.UNANSWERED_LIMIT; i++) {
            assertTrue(askedInVain());
        }
        assertFalse(positions.readerOpen());
        pass(pauseMs - 1);
        assertFalse("still in the pause of " + pauseMs + " ms", askedInVain());
        pass(1);
    }
}
