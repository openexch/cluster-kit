// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.junit.Test;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Work above the client's liveness timeout on the thread that has to serve the client. */
public class LongWorkTest {

    private static final long LIVENESS_MS = 1_000;

    @Test(timeout = 60_000)
    public void workAboveTheLivenessTimeoutKeepsTheClientOnlyIfItServesIt() throws Exception {
        final Path directory = java.nio.file.Files.createTempDirectory("long-work-");
        try (MediaDriver driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(directory + "/d")
                .threadingMode(ThreadingMode.SHARED).timerIntervalNs(TimeUnit.MILLISECONDS.toNanos(100)).dirDeleteOnStart(true).dirDeleteOnShutdown(true)
                .clientLivenessTimeoutNs(TimeUnit.MILLISECONDS.toNanos(LIVENESS_MS))
                .publicationUnblockTimeoutNs(TimeUnit.MILLISECONDS.toNanos(3 * LIVENESS_MS)))) {
            assertFalse("an image that takes 3 s", closedAfter(driver, client -> LongWork.serving(client,
                    LongWorkTest::threeSeconds)));
            assertTrue("the premise: the same without it", closedAfter(driver, client -> threeSeconds()));
        } finally {
            org.agrona.IoUtil.delete(directory.toFile(), true);
        }
    }

    private static boolean closedAfter(final MediaDriver driver, final Consumer<Aeron> work) {
        try (Aeron client = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName())
                .useConductorAgentInvoker(true).errorHandler(expected -> { }))) {
            final io.aeron.Publication log = client.addPublication("aeron:ipc?term-length=64k", 1);
            work.accept(client);
            client.conductorAgentInvoker().invoke();
            return log.isClosed(); // a client that is dropped loses everything it opened
        }
    }

    private static void threeSeconds() {
        for (int i = 0; i < 300; i++) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            LongWork.serve();
        }
    }

    /** Reading a snapshot whose fragments never run out: no poll comes back empty, so the idle strategy is no help. */
    @Test
    public void readingALongSnapshotServesTheClient() {
        final int[] calls = {0};
        final int[] left = {500};
        LongWork.serving(() -> calls[0]++, () -> SnapshotImageReader.readFully(new SnapshotImageReader.Source() {
            @Override
            public int poll(final io.aeron.logbuffer.FragmentHandler handler, final int fragmentLimit) {
                return left[0]-- > 0 ? 1 : 0;
            }

            @Override
            public boolean isEndOfStream() {
                return left[0] <= 0;
            }

            @Override
            public boolean isClosed() {
                return false;
            }

            @Override
            public long position() {
                return 0;
            }
        }, (buffer, offset, length, header) -> { }, new org.agrona.concurrent.NoOpIdleStrategy()));
        assertEquals(500, calls[0]);
    }

    /** Work with a limit ends at it, also when it stands inside work that has a client; the next work has none. */
    @Test
    public void workEndsAtItsLimit() {
        final int[] calls = {0};
        final Runnable endless = () -> {
            while (true) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                LongWork.serve();
            }
        };
        final long began = System.nanoTime();
        org.junit.Assert.assertThrows(LongWork.OutOfTime.class,
                () -> LongWork.within(System::nanoTime, TimeUnit.MILLISECONDS.toNanos(50), endless));
        assertTrue(System.nanoTime() - began >= TimeUnit.MILLISECONDS.toNanos(50));
        LongWork.serving(() -> calls[0]++, () -> {
            final RuntimeException wrapped = org.junit.Assert.assertThrows(IllegalStateException.class, () -> {
                try {
                    LongWork.within(System::nanoTime, TimeUnit.MILLISECONDS.toNanos(50), endless);
                } catch (final LongWork.OutOfTime e) {
                    throw new IllegalStateException(e);
                }
            });
            assertTrue(LongWork.OutOfTime.in(wrapped));
            assertFalse(LongWork.OutOfTime.in(new IllegalStateException()));
            assertTrue("the client was served", calls[0] > 0);
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            LongWork.serve();
        });
    }

    @Test
    public void theClientIsCalledOnceForEveryThousandRecordsAndNeverOutside() {
        final int[] calls = {0};
        final Runnable records = () -> {
            for (int i = 0; i < 10 * LongWork.EVERY; i++) {
                LongWork.step();
            }
        };
        LongWork.serving(() -> calls[0]++, records);
        assertEquals(10, calls[0]);
        LongWork.serving(() -> calls[0]++, () -> LongWork.serving(() -> {
            throw new AssertionError("the outer work's client is the one of this thread");
        }, records));
        assertEquals(20, calls[0]);
        final IllegalStateException refused = org.junit.Assert.assertThrows(IllegalStateException.class,
                () -> LongWork.serving(() -> calls[0]++, () -> {
                    throw new IllegalStateException("the image is refused");
                }));
        assertEquals("the image is refused", refused.getMessage());
        LongWork.within(System::nanoTime, TimeUnit.MINUTES.toNanos(1), records);
        records.run();
        LongWork.serve();
        assertEquals("not bound any more", 20, calls[0]);
    }
}
