// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.ArchiveCredentialsRig;
import com.openexchange.cluster.TestPorts;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.archive.codecs.AuthConnectRequestDecoder;
import io.aeron.archive.codecs.ControlResponseCode;
import io.aeron.archive.codecs.ControlResponseEncoder;
import io.aeron.archive.codecs.ListRecordingsForUriRequestDecoder;
import io.aeron.archive.codecs.MessageHeaderDecoder;
import io.aeron.archive.codecs.MessageHeaderEncoder;
import io.aeron.archive.codecs.RecordingDescriptorEncoder;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.exceptions.TimeoutException;
import org.agrona.CloseHelper;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongUnaryOperator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The listing of another node's archive ends inside its bounds, whatever the archive answers. The archive here is a
 * scripted control endpoint on a real driver: it opens a session and answers a listing with as many descriptors as the
 * script says, at the script's pace.
 */
public class RemoteListingTest {

    private static final long PERIOD_MS = 1_000;

    private MediaDriver driver;
    private Aeron aeron;
    private ScriptedArchive archive;

    @Before
    public void setUp() {
        driver = MediaDriver.launchEmbedded(new MediaDriver.Context().threadingMode(ThreadingMode.SHARED)
                .sharedIdleStrategy(new BackoffIdleStrategy()).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));
    }

    @After
    public void tearDown() {
        CloseHelper.closeAll(archive, aeron, driver);
    }

    /** Answers every page in full and never says it is done. */
    static final class ScriptedArchive implements AutoCloseable, Runnable {
        final int port = TestPorts.freeUdpPort();
        final long gapMs;
        final LongUnaryOperator idOf;
        final String channel;
        final long total;
        private final Aeron aeron;
        private final Subscription requests;
        private final Thread thread = new Thread(this, "scripted-archive");
        private final ExpandableArrayBuffer out = new ExpandableArrayBuffer();
        private volatile boolean running = true;
        private ExclusivePublication responses;
        private long pageCorrelation = -1;
        private int pageLeft;
        private volatile long sent;
        private long nextMs;

        ScriptedArchive(final Aeron aeron, final long gapMs, final long total, final String channel,
                        final LongUnaryOperator idOf) {
            this.aeron = aeron;
            this.gapMs = gapMs;
            this.total = total;
            this.channel = channel;
            this.idOf = idOf;
            requests = aeron.addSubscription("aeron:udp?endpoint=localhost:" + port,
                    AeronArchive.Configuration.CONTROL_STREAM_ID_DEFAULT);
            thread.setDaemon(true);
            thread.start();
        }

        String endpoint() {
            return "localhost:" + port;
        }

        /** The descriptors sent so far. */
        long sent() {
            return sent;
        }

        @Override
        public void run() {
            final MessageHeaderDecoder header = new MessageHeaderDecoder();
            final FragmentAssembler handler = new FragmentAssembler((buffer, offset, length, h) -> {
                header.wrap(buffer, offset);
                final int body = offset + MessageHeaderDecoder.ENCODED_LENGTH;
                if (header.templateId() == AuthConnectRequestDecoder.TEMPLATE_ID) {
                    final AuthConnectRequestDecoder d = new AuthConnectRequestDecoder();
                    d.wrap(buffer, body, header.blockLength(), header.version());
                    final long correlationId = d.correlationId();
                    final int stream = d.responseStreamId();
                    CloseHelper.close(responses);
                    responses = aeron.addExclusivePublication(d.responseChannel(), stream);
                    respond(correlationId, ControlResponseCode.OK);
                } else if (header.templateId() == ListRecordingsForUriRequestDecoder.TEMPLATE_ID) {
                    final ListRecordingsForUriRequestDecoder d = new ListRecordingsForUriRequestDecoder();
                    d.wrap(buffer, body, header.blockLength(), header.version());
                    pageCorrelation = d.correlationId();
                    pageLeft = d.recordCount();
                }
            });
            while (running) {
                requests.poll(handler, 10);
                if (pageLeft > 0 && System.currentTimeMillis() >= nextMs) {
                    if (sent >= total) {
                        respond(pageCorrelation, ControlResponseCode.RECORDING_UNKNOWN);
                        pageLeft = 0;
                    } else {
                        descriptor(idOf.applyAsLong(sent));
                        sent++;
                        pageLeft--;
                        nextMs = System.currentTimeMillis() + gapMs;
                    }
                } else {
                    Thread.yield();
                }
            }
        }

        private void respond(final long correlationId, final ControlResponseCode code) {
            final ControlResponseEncoder e = new ControlResponseEncoder();
            e.wrapAndApplyHeader(out, 0, new MessageHeaderEncoder()).controlSessionId(1).correlationId(correlationId)
                    .relevantId(1).code(code).version(0).errorMessage("");
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        private void descriptor(final long id) {
            final RecordingDescriptorEncoder e = new RecordingDescriptorEncoder();
            e.wrapAndApplyHeader(out, 0, new MessageHeaderEncoder()).controlSessionId(1).correlationId(pageCorrelation)
                    .recordingId(id).startTimestamp(0).stopTimestamp(0).startPosition(0).stopPosition(0)
                    .initialTermId(0).segmentFileLength(65_536).termBufferLength(65_536).mtuLength(1408).sessionId(0)
                    .streamId(1).strippedChannel("").originalChannel(channel).sourceIdentity("");
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        private void offer(final int length) {
            while (running && responses.offer(out, 0, length) < 0) {
                Thread.yield();
            }
        }

        @Override
        public void close() {
            running = false;
            try {
                thread.join(5_000);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            CloseHelper.closeAll(responses, requests);
        }
    }

    private AeronArchive client() {
        return AeronArchive.connect(new AeronArchive.Context().aeron(aeron).ownsAeronClient(false)
                .controlRequestChannel("aeron:udp?endpoint=" + archive.endpoint())
                .controlResponseChannel("aeron:udp?endpoint=localhost:0")
                .messageTimeoutNs(TimeUnit.MILLISECONDS.toNanos(PERIOD_MS)));
    }

    /** Lists with {@code boundMs}; returns the descriptors passed on. */
    private int list(final long boundMs) {
        final int[] n = {0};
        try (AeronArchive c = client()) {
            RemoteListing.list(c, "x", 1, SystemNanoClock.INSTANCE, System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(boundMs), () -> true,
                    (a, b, id, d, e, f, g, h, i, j, k, l, m, o, p, q) -> n[0]++);
        }
        return n[0];
    }

    @Test(timeout = 60_000)
    public void aListingOfSeveralPagesIsComplete() {
        archive = new ScriptedArchive(aeron, 0, 250, "aeron:ipc?alias=x", i -> 3 * i);
        assertEquals(250, list(20_000));
    }

    @Test(timeout = 60_000)
    public void aListingThatNeverEndsStopsAtItsDeadline() {
        archive = new ScriptedArchive(aeron, 50, Long.MAX_VALUE, "aeron:ipc?alias=x", i -> i);
        final long from = System.nanoTime();
        final TimeoutException late = assertThrows(TimeoutException.class, () -> list(PERIOD_MS));
        assertTrue(late.getMessage(), late.getMessage().contains("not complete at its deadline"));
        final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - from);
        assertTrue("took " + ms + " ms", ms < 5 * PERIOD_MS);
    }

    @Test(timeout = 60_000)
    public void aListingPastItsMaximumIsRefused() {
        archive = new ScriptedArchive(aeron, 0, Long.MAX_VALUE, "aeron:ipc?alias=x", i -> i);
        final ArchiveException many = assertThrows(ArchiveException.class, () -> list(50_000));
        assertTrue(many.getMessage(), many.getMessage().contains("more than " + RemoteListing.MAX_DESCRIPTORS));
    }

    @Test(timeout = 60_000)
    public void repeatedIdsAndOversizedChannelsAreRefused() {
        archive = new ScriptedArchive(aeron, 0, Long.MAX_VALUE, "aeron:ipc?alias=x", i -> 7);
        final ArchiveException order = assertThrows(ArchiveException.class, () -> list(20_000));
        assertTrue(order.getMessage(), order.getMessage().contains("out of order"));
        archive.close();
        archive = new ScriptedArchive(aeron, 0, Long.MAX_VALUE,
                "aeron:ipc?alias=" + "x".repeat(RemoteListing.MAX_CHANNEL_LENGTH), i -> i);
        final ArchiveException size = assertThrows(ArchiveException.class, () -> list(20_000));
        assertTrue(size.getMessage(), size.getMessage().contains("characters"));
    }

    /** The leader's floor: the source counts as one that did not answer, and its view stays empty. */
    @Test(timeout = 60_000)
    public void theLeaderFloorGivesUpOnASourceThatListsWithoutEnd() throws Exception {
        archive = new ScriptedArchive(aeron, 50, Long.MAX_VALUE, "aeron:ipc?alias=x", i -> i);
        final ShadowHousekeeping.Counters counters = new ShadowHousekeeping.Counters();
        try (RemoteFloor floor = new RemoteFloor(aeron, 1, 0, () -> 1L, 0,
                List.of(ShadowPullSettings.Endpoint.tryParse(archive.endpoint())), Map.of(archive.endpoint(), 1),
                "aeron:udp?endpoint=localhost:0", ArchiveCredentialsRig.PEER.archiveSupplier(), PERIOD_MS, 10_000, 1,
                SystemNanoClock.INSTANCE, counters, EnumSet.noneOf(NegativeControl.class))) {
            floor.poll(true);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            while (counters.get(ShadowHousekeeping.Counter.LEADER_REMOTE_SOURCE_UNREACHABLE_TOTAL) == 0
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue("the listing went on past its period",
                    counters.get(ShadowHousekeeping.Counter.LEADER_REMOTE_SOURCE_UNREACHABLE_TOTAL) > 0);
            assertNull(floor.view());
        }
    }
}
