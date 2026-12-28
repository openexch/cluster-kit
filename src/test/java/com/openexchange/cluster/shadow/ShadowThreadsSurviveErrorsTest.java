// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.ArchiveCredentialsRig;
import org.junit.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import static org.junit.Assert.assertTrue;

/**
 * The two threads that fetch and list the other members' images are started once. An {@link Error} in a pass is
 * reported and the next pass runs: without them no pair of images is found and the log grows until the disk is full.
 */
public class ShadowThreadsSurviveErrorsTest {

    /** The genesis, but the first two reads fail as a full memory would make them. */
    private static LongSupplier failingTwice(final AtomicInteger reads) {
        return () -> {
            if (reads.incrementAndGet() <= 2) {
                throw new OutOfMemoryError("a test's");
            }
            return ShadowRig.GENESIS;
        };
    }

    private static void await(final String what, final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + 30_000_000_000L;
        while (!done.getAsBoolean()) {
            assertTrue("waited for " + what, System.nanoTime() < deadline);
            Thread.sleep(20);
        }
    }

    @Test(timeout = 90_000)
    public void thePullerGoesOnAndFetches() throws Exception {
        final AtomicInteger reads = new AtomicInteger();
        try (ShadowPullerTest.Pair p = new ShadowPullerTest.Pair(10)) {
            p.src.write(ShadowRig.R3, 1, ShadowKind.ALIGNED, 1_000, 4_000, 1, "64k");
            p.puller = new ShadowPuller(p.dst.aeron(), p.dst.localContext(), ShadowRig.ENGINE, 0, failingTwice(reads),
                    () -> false, "localhost", p.credentials, p.settings(20_000, 1, false), p.verdicts, p.counters,
                    ShadowRig.CLOCK, ShadowRig.TIMEOUT_NS, "shadow-puller-error-test",
                    EnumSet.noneOf(NegativeControl.class)).origins(p.origins());
            p.puller.start();
            await("a pull after two errors; reads " + reads,
                    () -> p.get(ShadowPuller.Counter.PULL_TOTAL) > 0);
            assertTrue(p.get(ShadowPuller.Counter.ERRORS_TOTAL) >= 2);
        }
    }

    @Test(timeout = 90_000)
    public void theLeadersListingGoesOnAndAnswers() throws Exception {
        final AtomicInteger reads = new AtomicInteger();
        final ShadowHousekeeping.Counters counters = new ShadowHousekeeping.Counters();
        try (PullRig.Node leader = new PullRig.Node("l", 10); PullRig.Node source = new PullRig.Node("s", 10);
             RemoteFloor floor = new RemoteFloor(leader.aeron(), ShadowRig.ENGINE, 0, failingTwice(reads), 0,
                     List.of(new ShadowPullSettings.Endpoint("localhost", source.controlPort)),
                     Map.of(source.endpoint(), 1), "aeron:udp?endpoint=localhost:0",
                     ArchiveCredentialsRig.PEER.archiveSupplier(), 200, 10_000, 1, ShadowRig.CLOCK, counters)) {
            floor.poll(true);
            await("a listing after two errors; reads " + reads,
                    () -> counters.get(ShadowHousekeeping.Counter.LEADER_REMOTE_LISTINGS_TOTAL) > 0);
            assertTrue(counters.get(ShadowHousekeeping.Counter.LEADER_REMOTE_SOURCE_UNREACHABLE_TOTAL) >= 2);
        }
    }
}
