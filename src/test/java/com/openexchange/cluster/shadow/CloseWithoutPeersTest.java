// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.ArchiveCredentialsRig;
import com.openexchange.cluster.shadow.RemoteListingTest.ScriptedArchive;
import com.openexchange.cluster.shadow.ShadowPullSettings.Endpoint;
import com.openexchange.cluster.shadow.ShadowPuller.Counter;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.openexchange.cluster.shadow.ShadowPullerTest.await;
import static com.openexchange.cluster.shadow.ShadowPullerTest.sleep;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A member that stops after its peers closes at once: neither the shadow puller nor the leader's remote floor waits
 * for the listing of an archive that is gone. The close still leaves no thread, no replication, no partial copy and no
 * active recording behind.
 */
public class CloseWithoutPeersTest {

    /** The bound of one connect and of one listing: what a close would wait for if it waited for a peer. */
    private static final long PERIOD_MS = 8_000;
    /** Far above a close that waits for nothing but local work, far below {@link #PERIOD_MS}. */
    private static final long CLOSE_MS = 3_000;

    private static ShadowPullSettings settings(final int inflight, final Endpoint... sources) {
        return new ShadowPullSettings(List.of(sources), PERIOD_MS, 60_000, 120_000, 100, inflight,
                Set.of(ShadowKind.ALIGNED), null, null);
    }

    private static Endpoint gone() {
        return new Endpoint("localhost", PullRig.freeUdpPort());
    }

    private static boolean alive(final String threadName) {
        return Thread.getAllStackTraces().keySet().stream().anyMatch(t -> t.getName().equals(threadName));
    }

    private static void closesAtOnce(final AutoCloseable c, final String threadName) throws Exception {
        assertTrue(threadName + " runs", alive(threadName));
        final long from = System.nanoTime();
        c.close();
        final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - from);
        ShadowRig.green("close of " + threadName + " without peers: " + ms + " ms");
        assertTrue("the close waited " + ms + " ms for a peer that is gone", ms < CLOSE_MS);
        assertFalse(threadName + " is still running after its close", alive(threadName));
    }

    private static int activeRecordings(final PullRig.Node n) {
        final int[] active = {0};
        n.archive().listRecordings(0, 1_000, (a, b, id, d, e, start, stop, h, i, j, k, l, m, sc, oc, p) -> {
            if (stop == AeronArchive.NULL_POSITION) {
                active[0]++;
            }
        });
        return active[0];
    }

    @Test(timeout = 60_000)
    public void thePullerDoesNotWaitForAConnect() throws Exception {
        try (ShadowPullerTest.Pair p = new ShadowPullerTest.Pair(10)) {
            p.start(settings(1, gone(), gone()), () -> false, Set.of());
            await("the first pass", () -> p.get(Counter.PASSES_TOTAL) >= 1, 10_000);
            sleep(500);
            closesAtOnce(p.puller, "shadow-puller-test");
            assertEquals("a stopped listing is not an unreachable source", 0,
                    p.get(Counter.SOURCE_UNREACHABLE_TOTAL));
        }
    }

    @Test(timeout = 60_000)
    public void thePullerDoesNotWaitForAnAnswer() throws Exception {
        try (ShadowPullerTest.Pair p = new ShadowPullerTest.Pair(10);
             ScriptedArchive silent = new ScriptedArchive(p.src.aeron(), 600_000, 2, "aeron:ipc?alias=x", i -> i)) {
            p.start(settings(1, Endpoint.tryParse(silent.endpoint())), () -> false, Set.of());
            await("a descriptor of a listing that goes no further", () -> silent.sent() == 1, 10_000);
            closesAtOnce(p.puller, "shadow-puller-test");
            assertEquals("a stopped listing is not an unreachable source", 0,
                    p.get(Counter.SOURCE_UNREACHABLE_TOTAL));
        }
    }

    /** The peer goes away during a pull, and the puller is waiting for another one that is gone too. */
    @Test(timeout = 90_000)
    public void aPullInFlightIsStoppedAndItsPartialCopyPurged() throws Exception {
        try (ShadowPullerTest.Pair p = new ShadowPullerTest.Pair(10)) {
            final ShadowAlias alias = ShadowPullerTest.aliasOf(p.src,
                    p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, ShadowPullerTest.BIG, 1, "4m"));
            p.start(settings(2, new Endpoint("localhost", p.src.controlPort), gone()), () -> false, Set.of());
            p.awaitDestinationProgress(1024 * 1024);
            p.dst.partition(true);
            sleep(500); // the copy stands still, and the next pass is at the sources
            assertEquals("the copy is still being recorded", 1, activeRecordings(p.dst));
            closesAtOnce(p.puller, "shadow-puller-test");
            assertEquals("no replication is left", 0, p.get(Counter.INFLIGHT));
            assertEquals("no purge is left", 0, p.get(Counter.PURGE_PENDING));
            assertEquals("no recording is left open", 0, activeRecordings(p.dst));
            assertTrue("the partial copy is purged: " + p.copies(alias), p.copies(alias).isEmpty());
        }
    }

    /** A host that stops during its startup pull waits for no peer either. */
    @Test(timeout = 60_000)
    public void aStartupPullDoesNotWaitForAPeer() throws Exception {
        try (ShadowPullerTest.Pair p = new ShadowPullerTest.Pair(10)) {
            p.puller = p.puller(settings(1, gone(), gone()), ShadowRig.GENESIS, () -> false, Set.of());
            final AtomicBoolean hostRunning = new AtomicBoolean(true);
            final AtomicReference<ShadowPuller.Report> report = new AtomicReference<>();
            final Thread host = new Thread(() -> report.set(p.puller.pullOnce(a -> 0,
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(30), () -> { }, hostRunning::get)), "startup-pull");
            host.start();
            await("the first pass", () -> p.get(Counter.PASSES_TOTAL) >= 1, 10_000);
            sleep(500);
            closesAtOnce(() -> {
                hostRunning.set(false);
                host.join();
            }, "startup-pull");
            assertEquals("STOPPED", report.get().last());
        }
    }

    @Test(timeout = 60_000)
    public void theRemoteFloorWaitsForNeitherAConnectNorAnAnswer() throws Exception {
        try (PullRig.Node n = new PullRig.Node("leader", 10);
             ScriptedArchive silent = new ScriptedArchive(n.aeron(), 600_000, 2, "aeron:ipc?alias=x", i -> i)) {
            final RemoteFloor connecting = floor(n, gone());
            connecting.poll(true);
            sleep(500);
            closesAtOnce(connecting, "shadow-remote-floor");

            final ShadowHousekeeping.Counters counters = new ShadowHousekeeping.Counters();
            final RemoteFloor listing = floor(n, Endpoint.tryParse(silent.endpoint()), counters);
            listing.poll(true);
            await("a descriptor of a listing that goes no further", () -> silent.sent() == 1, 10_000);
            closesAtOnce(listing, "shadow-remote-floor");
            assertEquals("a stopped listing is not an unreachable source", 0,
                    counters.get(ShadowHousekeeping.Counter.LEADER_REMOTE_SOURCE_UNREACHABLE_TOTAL));
        }
    }

    private static RemoteFloor floor(final PullRig.Node n, final Endpoint source) {
        return floor(n, source, new ShadowHousekeeping.Counters());
    }

    private static RemoteFloor floor(final PullRig.Node n, final Endpoint source,
                                     final ShadowHousekeeping.Counters counters) {
        return new RemoteFloor(n.aeron(), 1, 0, () -> 1L, 0, List.of(source), Map.of(source.text(), 1),
                "aeron:udp?endpoint=localhost:0", ArchiveCredentialsRig.PEER.archiveSupplier(), PERIOD_MS, 10_000, 1,
                SystemNanoClock.INSTANCE, counters);
    }
}
