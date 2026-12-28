// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The engine's text joins the body whole, or the scrape goes out without it. */
public class ReplicaEngineMetricsTest {

    private static final String MISSED = ReplicaEngineMetrics.MISSED + " ";

    private static ReplicaEngineMetrics of(final Supplier<String> engine) {
        return new ReplicaEngineMetrics(engine, 5_000, System::nanoTime);
    }

    @Test
    public void theTextIsAddedWithItsLastLineEnded() {
        assertEquals("# HELP x a thing\nx{a=\"1 }\"} 3\ny -1.5e3\n" + MISSED + "0\n",
                of(() -> "# HELP x a thing\nx{a=\"1 }\"} 3\ny -1.5e3").text());
        assertEquals("nothing by default", MISSED + "0\n", of(() -> "").text());
        assertEquals("null is nothing", MISSED + "0\n", of(() -> null).text());
    }

    @Test
    public void aFailureCostsOneScrape() {
        final AtomicInteger calls = new AtomicInteger();
        final ReplicaEngineMetrics m = of(() -> switch (calls.incrementAndGet()) {
            case 1 -> throw new IllegalStateException("engine");
            case 2 -> throw new StackOverflowError("engine");
            case 3 -> "x 1\nnot a series\n";
            case 4 -> "x\n";
            default -> "x 5\n";
        });
        for (int i = 1; i <= 4; i++) {
            assertEquals(MISSED + i + "\n", m.text());
        }
        assertEquals("x 5\n" + MISSED + "4\n", m.text());
    }

    @Test(timeout = 20_000)
    public void aSlowAnswerIsWaitedForOnceAndNeverCalledTwiceAtATime() throws Exception {
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger calls = new AtomicInteger();
        final ReplicaEngineMetrics m = new ReplicaEngineMetrics(() -> {
            if (calls.incrementAndGet() == 1) {
                try {
                    release.await();
                } catch (final InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                return "x 1\n";
            }
            return "x 2\n";
        }, 300, System::nanoTime);
        final long t0 = System.nanoTime();
        for (int i = 1; i <= 100; i++) {
            assertEquals(MISSED + i + "\n", m.text());
        }
        final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertTrue("one wait for a hundred scrapes, not " + ms + " ms", ms >= 300 && ms < 3_000);
        assertEquals(1, calls.get());
        release.countDown();
        String text;
        do {
            Thread.sleep(5);
            text = m.text();
        } while (calls.get() == 1);
        assertTrue("the late answer is dropped: " + text, text.startsWith("x 2\n"));
    }
}
