// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import io.aeron.ExclusivePublication;
import io.aeron.Publication;
import org.agrona.DirectBuffer;
import org.junit.Test;

import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.openexchange.cluster.shadow.ShadowRig.ENGINE;
import static com.openexchange.cluster.shadow.ShadowRig.ID;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static com.openexchange.cluster.shadow.ShadowRig.cursor;
import static com.openexchange.cluster.shadow.ShadowRig.image;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/** The one-slot writer thread, its busy flag (reset twice per run, C4) and its close-aborts rule. */
public class ShadowWriterThreadTest {

    final java.util.List<Throwable> errors = new java.util.concurrent.CopyOnWriteArrayList<>();

    /** A stand-in for an OutOfMemoryError inside a write. */
    static final class Fatal extends Error {
        Fatal() {
            super("injected Error inside write");
        }
    }

    static boolean await(final java.util.function.BooleanSupplier condition, final long timeoutMs)
            throws InterruptedException {
        final long until = System.nanoTime() + timeoutMs * 1_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > until) {
                return false;
            }
            Thread.sleep(5);
        }
        return true;
    }

    @Test
    public void aThrowingListenerNeverEndsTheThread() throws Exception {
        try (ShadowRig rig = new ShadowRig()) {
            final BlockingQueue<Done> done = new ArrayBlockingQueue<>(4);
            final int[] calls = {0};
            final ShadowWriterThread t = new ShadowWriterThread(rig.writer(R3), (req, res) -> {
                if (calls[0]++ == 0) {
                    throw new IllegalStateException("host listener bug");
                }
                done.add(new Done(req, res, Thread.currentThread()));
            }, errors::add, rig.counters);
            try {
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(ShadowRig.CHUNK, 1), ENGINE, ShadowKind.ALIGNED,
                        cursor(4096), ID)));
                assertTrue("isIdle after the throwing listener", await(t::isIdle, 10_000));
                assertTrue(await(() -> errors.size() == 1, 5_000));
                assertEquals("host listener bug", errors.get(0).getMessage());
                assertEquals(1, rig.counters.get(ShadowCounters.Counter.WRITER_THREAD_ERRORS_TOTAL));
                assertTrue("the thread lives on", t.isRunning());
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(ShadowRig.CHUNK, 2), ENGINE, ShadowKind.ALIGNED,
                        cursor(8192), ID)));
                final Done d = done.poll(20, TimeUnit.SECONDS);
                assertNotNull("the second offer is served", d);
                assertTrue(d.result().ok());
            } finally {
                assertTrue(t.close(5_000));
            }
        }
    }

    /** The error-guard rule: after an Error the thread refuses offers and is idle; it never accepts-and-loses. */
    static void assertNoDeadThreadAcceptingOffers(final ShadowWriterThread t) throws InterruptedException {
        if (!await(() -> !t.thread().isAlive(), 10_000)) {
            throw new AssertionError("the writer thread did not end on the Error");
        }
        if (!await(t::isIdle, 5_000)) {
            throw new AssertionError("isIdle never became true after the Error");
        }
        if (t.offer(ShadowWriterThread.Request.of(image(64, 9), ENGINE, ShadowKind.LOCAL, cursor(99_999), ID))) {
            throw new AssertionError("a dead writer thread accepted an offer");
        }
    }

    static ShadowWriter.Faults fatalAtFirstOffer() {
        return new ShadowWriter.Faults() {
            @Override
            public long offer(final ExclusivePublication p, final DirectBuffer b, final int o, final int l,
                              final int i) {
                throw new Fatal();
            }
        };
    }

    @Test
    public void anErrorInsideAWriteReachesTheHostAndStopsTheThread() throws Exception {
        try (ShadowRig rig = new ShadowRig()) {
            final BlockingQueue<Done> done = new ArrayBlockingQueue<>(4);
            final ShadowWriterThread t = new ShadowWriterThread(rig.writer(R3, 1, -1, fatalAtFirstOffer(), Set.of(),
                    ShadowRig.CLOCK), (req, res) -> done.add(new Done(req, res, Thread.currentThread())), errors::add,
                    rig.counters);
            assertTrue(t.offer(ShadowWriterThread.Request.of(image(ShadowRig.CHUNK, 1), ENGINE, ShadowKind.ALIGNED,
                    cursor(4096), ID)));
            assertNoDeadThreadAcceptingOffers(t);
            assertTrue("the host error handler saw the Error: " + errors, errors.stream().anyMatch(e -> e instanceof Fatal));
            assertEquals(1, rig.counters.get(ShadowCounters.Counter.WRITER_THREAD_ERRORS_TOTAL));
            final Done d = done.poll(5, TimeUnit.SECONDS);
            assertNotNull("the buffer came back", d);
            assertEquals(ShadowWriter.Reason.UNEXPECTED, d.result().reason());
            assertFalse(t.isRunning());
            assertTrue(t.close(1_000));
        }
        try (ShadowRig rig = new ShadowRig()) {
            ShadowRig.nc("writer thread without the error guard", "a dead writer thread accepted an offer", () -> {
                final ShadowWriterThread t = new ShadowWriterThread(rig.writer(R3, 1, -1, fatalAtFirstOffer(),
                        Set.of(), ShadowRig.CLOCK), (req, res) -> { }, errors::add, rig.counters, true);
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(ShadowRig.CHUNK, 1), ENGINE, ShadowKind.ALIGNED,
                        cursor(4096), ID)));
                try {
                    assertNoDeadThreadAcceptingOffers(t);
                } catch (final InterruptedException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    record Done(ShadowWriterThread.Request request, ShadowWriter.WriteResult result, Thread thread) {
    }

    @Test
    public void busySlotRefusesThenFreesAfterTheCallbackTwice() throws Exception {
        try (ShadowRig rig = new ShadowRig()) {
            final CountDownLatch release = new CountDownLatch(1);
            final int[] gate = {1}; // the first write pauses after chunk 1 until released
            final ShadowWriter w = rig.writer(R3, 1, -1, new ShadowWriter.Faults() {
                @Override
                public long offer(final ExclusivePublication p, final DirectBuffer b, final int o, final int l,
                                  final int i) {
                    if (gate[0] == 1 && i == 2) {
                        try {
                            release.await(10, TimeUnit.SECONDS);
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return p.offer(b, o, l);
                }
            }, Set.of(), ShadowRig.CLOCK);
            final BlockingQueue<Done> done = new ArrayBlockingQueue<>(8);
            final ShadowWriterThread t = new ShadowWriterThread(w,
                    (req, res) -> done.add(new Done(req, res, Thread.currentThread())), errors::add, rig.counters);
            final Random pace = new Random(0x5EED_7A1L);
            try {
                final ShadowImageBuffer first = image(ShadowRig.CHUNK * 3, 1);
                assertTrue(t.offer(ShadowWriterThread.Request.of(first, ENGINE, ShadowKind.ALIGNED, cursor(4096), ID)));
                Thread.sleep(1 + pace.nextInt(50));
                assertFalse("busy", t.offer(ShadowWriterThread.Request.of(image(64, 2), ENGINE, ShadowKind.STANDBY,
                        cursor(8192), ID)));
                assertFalse(t.isIdle());
                assertEquals(1, rig.counters.get(ShadowCounters.Counter.WRITE_SKIPPED_BUSY_TOTAL));
                release.countDown();
                final Done d1 = done.poll(20, TimeUnit.SECONDS);
                assertNotNull(d1);
                assertTrue(d1.result().toString(), d1.result().ok());
                assertSame("the host's buffer comes back", first, d1.request().image());
                assertSame("callback on the writer thread", t.thread(), d1.thread());
                gate[0] = 0;
                for (int round = 2; round <= 3; round++) {
                    while (!t.isIdle()) {
                        Thread.sleep(1);
                    }
                    Thread.sleep(1 + pace.nextInt(50));
                    final ShadowImageBuffer next = image(ShadowRig.CHUNK + round, round);
                    assertTrue("free again (reset " + round + ")", t.offer(ShadowWriterThread.Request.of(next, ENGINE,
                            ShadowKind.CADENCE, cursor(4096L * round * 2), ID)));
                    final Done d = done.poll(20, TimeUnit.SECONDS);
                    assertNotNull(d);
                    assertTrue(d.result().ok());
                    assertSame(next, d.request().image());
                }
            } finally {
                assertTrue(t.close(5_000));
            }
            assertEquals(3, rig.catalog().scan().distinctCount());
        }
    }

    /** A digest alone writes nothing; one that cannot be computed stops neither the thread nor a write. */
    @Test
    public void aDigestIsAnAnswerBesideTheWrites() throws Exception {
        try (ShadowRig rig = new ShadowRig()) {
            final BlockingQueue<Done> done = new ArrayBlockingQueue<>(4);
            final BlockingQueue<String> digests = new ArrayBlockingQueue<>(4);
            final ShadowWriterThread.DigestListener told = (r, digest, failure, written) ->
                    digests.add((digest != null) + " " + (failure != null) + " " + (written == null ? "none"
                            : written.reason()));
            final ShadowWriterThread t = new ShadowWriterThread(rig.writer(R3),
                    (req, res) -> done.add(new Done(req, res, Thread.currentThread())), errors::add, rig.counters);
            try {
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(100, 1), ENGINE, ShadowKind.ALIGNED,
                        cursor(4096), ID), false, told));
                assertEquals("true false none", digests.poll(10, TimeUnit.SECONDS));
                assertTrue(await(t::isIdle, 5_000));
                assertEquals("the write listener is not called", 0, done.size());
                final ShadowIdentitySource noGenesis = new ShadowRig.Id(0, true, 41, 7);
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(100, 1), ENGINE, ShadowKind.ALIGNED,
                        cursor(4096), noGenesis), false, told));
                assertEquals("false true none", digests.poll(10, TimeUnit.SECONDS));
                assertTrue(await(t::isIdle, 5_000));
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(100, 1), ENGINE, ShadowKind.ALIGNED,
                        cursor(4096), ID), true, (r, digest, failure, written) -> {
                            told.onDigest(r, digest, failure, written);
                            throw new IllegalStateException("listener bug");
                        }));
                assertEquals("true false " + ShadowWriter.Reason.OK, digests.poll(10, TimeUnit.SECONDS));
                assertTrue(done.poll(10, TimeUnit.SECONDS).result().ok());
                assertTrue(await(t::isIdle, 5_000));
                assertTrue("the thread lives on", t.isRunning());
                assertTrue(errors.isEmpty());
            } finally {
                assertTrue(t.close(5_000));
            }
        }
    }

    /** An abort while the digest is still computed holds for the write behind it, and for no later one. */
    @Test
    public void anAbortBeforeTheWriteStartedKeepsItUnwritten() throws Exception {
        try (ShadowRig rig = new ShadowRig()) {
            final BlockingQueue<Done> done = new ArrayBlockingQueue<>(4);
            final BlockingQueue<String> digests = new ArrayBlockingQueue<>(4);
            final ShadowWriterThread t = new ShadowWriterThread(rig.writer(R3),
                    (req, res) -> done.add(new Done(req, res, Thread.currentThread())), errors::add, rig.counters);
            try {
                t.abort(); // nothing is held: no effect on what comes
                // an image large enough that its digest is still being computed when the abort comes
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(64 << 20, 1), ENGINE, ShadowKind.ALIGNED,
                        cursor(4096), ID), true, (r, digest, failure, written) ->
                                digests.add((digest != null) + " " + written.reason())));
                t.abort();
                assertEquals("true " + ShadowWriter.Reason.ABORTED, digests.poll(30, TimeUnit.SECONDS));
                assertEquals(ShadowWriter.Reason.ABORTED, done.poll(10, TimeUnit.SECONDS).result().reason());
                assertTrue(await(t::isIdle, 5_000));
                assertEquals("no recording was begun", 0, rig.catalog().scan().all().size());
                assertTrue(t.offer(ShadowWriterThread.Request.of(image(100, 1), ENGINE, ShadowKind.ALIGNED, cursor(4096),
                        ID)));
                assertTrue(done.poll(10, TimeUnit.SECONDS).result().ok());
            } finally {
                assertTrue(t.close(5_000));
            }
        }
    }

    @Test
    public void requestsFreezeTheIdentityAtOfferTime() {
        final ShadowRig.Id live = new ShadowRig.Id(9, true, 3, 4);
        final ShadowWriterThread.Request r = ShadowWriterThread.Request.of(image(64, 1), ENGINE, ShadowKind.LOCAL,
                cursor(64), live);
        assertEquals(new ShadowWriterThread.Snapshot(9, true, 3, 4), r.identity());
    }

    @Test
    public void closeAbortsAStalledWriteAndLeavesNoPublication() throws Exception {
        try (ShadowRig rig = new ShadowRig()) {
            final int baselineLogs = rig.fixture.publicationLogFiles().size();
            final ShadowWriter w = rig.writer(R3, 1, -1, new ShadowWriter.Faults() {
                @Override
                public long offer(final ExclusivePublication p, final DirectBuffer b, final int o, final int l,
                                  final int i) {
                    return i >= 1 ? Publication.BACK_PRESSURED : p.offer(b, o, l);
                }
            }, Set.of(), ShadowRig.CLOCK);
            final BlockingQueue<Done> done = new ArrayBlockingQueue<>(2);
            final ShadowWriterThread t = new ShadowWriterThread(w,
                    (req, res) -> done.add(new Done(req, res, Thread.currentThread())), errors::add, rig.counters);
            assertTrue(t.offer(ShadowWriterThread.Request.of(image(ShadowRig.CHUNK * 2, 5), ENGINE, ShadowKind.ALIGNED,
                    cursor(4096), ID)));
            Thread.sleep(1 + new Random(3).nextInt(50));
            final long t0 = System.nanoTime();
            assertTrue("closed within the timeout", t.close(5_000));
            assertTrue(System.nanoTime() - t0 < 5_000_000_000L);
            final Done d = done.poll(1, TimeUnit.SECONDS);
            assertNotNull(d);
            assertEquals(ShadowWriter.Reason.ABORTED, d.result().reason());
            assertEquals(ShadowWriter.AbortCause.ABORT_REQUESTED, d.result().abortCause());
            assertFalse(t.offer(ShadowWriterThread.Request.of(image(64, 1), ENGINE, ShadowKind.LOCAL, cursor(9999), ID)));
            final List<ShadowEntry> left = rig.catalog().scan().all();
            assertTrue("excluded: " + left, left.stream().noneMatch(e -> e.state().usable()));
            assertEquals(0, rig.recordingSubscriptions());
            final long until = System.nanoTime() + 10_000_000_000L;
            while (rig.fixture.publicationLogFiles().size() > baselineLogs && System.nanoTime() < until) {
                Thread.sleep(10);
            }
            assertEquals("no publication left behind", baselineLogs, rig.fixture.publicationLogFiles().size());
        }
    }
    /**
     * A fence from another thread lands between the follower's fence check and the offer (the
     * seam: the writer port latches the fence right before it hands the request over). The writer thread reads the
     * latch before it starts the write, so nothing is written: the request comes back ABORTED and the archive holds no
     * shadow.
     */
    @Test
    public void aFenceBetweenTheFollowersCheckAndTheOfferStopsTheWrite() throws Exception {
        try (ShadowRig rig = new ShadowRig()) {
            final java.util.concurrent.atomic.AtomicBoolean fenced = new java.util.concurrent.atomic.AtomicBoolean();
            final BlockingQueue<Done> done = new ArrayBlockingQueue<>(4);
            final java.util.List<String> fences = new java.util.concurrent.CopyOnWriteArrayList<>();
            final ShadowWriterThread t = new ShadowWriterThread(rig.writer(R3),
                    (req, res) -> done.add(new Done(req, res, Thread.currentThread())), errors::add, rig.counters);
            t.fenceLatch(fenced::get); // the follower's wiring (fenced != null)
            final ShadowImageBuffer image = new ShadowImageBuffer(new org.agrona.concurrent.UnsafeBuffer(
                    java.nio.ByteBuffer.allocateDirect(ShadowImageBuffer.OVERHEAD + 2 * ShadowRig.CHUNK)));
            final ShadowImageBuffer source = image(ShadowRig.CHUNK, 1);
            final com.openexchange.cluster.log.LogCursor[] at = {cursor(4096)};
            final com.openexchange.cluster.replica.ShadowTriggerPolicy.WriterPort real =
                    com.openexchange.cluster.replica.ShadowTriggerPolicy.port(t);
            final com.openexchange.cluster.replica.ShadowTriggerPolicy policy =
                    new com.openexchange.cluster.replica.ShadowTriggerPolicy(image, ENGINE, () -> at[0], ID, dst -> {
                        dst.putBytes(0, source.payloadView(), 0, source.payloadLength());
                        return source.payloadLength();
                    }, CLOCK_FOR_POLICY, new org.agrona.concurrent.SleepingMillisIdleStrategy(1),
                            TimeUnit.SECONDS.toNanos(10),
                            com.openexchange.cluster.time.ClusterTime.of(java.util.concurrent.TimeUnit.MILLISECONDS),
                            0, 16, fences::add,
                            com.openexchange.cluster.replica.ReplicaFaults.NONE, Set.of());
            policy.fencedProbe(fenced::get);
            policy.attachWriter(new com.openexchange.cluster.replica.ShadowTriggerPolicy.WriterPort() {
                @Override
                public boolean isIdle() {
                    return real.isIdle();
                }

                @Override
                public boolean isRunning() {
                    return real.isRunning();
                }

                @Override
                public boolean offer(final ShadowWriterThread.Request request) {
                    fenced.set(true); // seam: the fence lands after the follower's check, before the hand-off
                    return real.offer(request);
                }
            });
            try {
                assertTrue(policy.onSnapshotAction(4096, 1, 1_000, 1));
                final ShadowKind handed = policy.producePending();
                final Done d = handed == null ? null : done.poll(20, TimeUnit.SECONDS);
                if (d != null && d.result().ok()) {
                    throw new AssertionError("the writer wrote after the fence latched between the follower's"
                            + " check and the offer: " + d.result());
                }
                if (d != null) {
                    assertEquals(ShadowWriter.Reason.ABORTED, d.result().reason());
                }
                assertTrue("the archive holds no shadow: " + rig.catalog().scan().all(),
                        rig.catalog().scan().all().isEmpty());
                System.out.println("GREEN fence before the write: handed=" + handed + " result="
                        + (d == null ? "none" : d.result()));
            } finally {
                assertTrue(t.close(5_000));
            }
        }
    }

    static final org.agrona.concurrent.NanoClock CLOCK_FOR_POLICY = org.agrona.concurrent.SystemNanoClock.INSTANCE;
}
