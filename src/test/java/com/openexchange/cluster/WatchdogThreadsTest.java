// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ElectionState;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** A poll that throws ends no watchdog: the thread says it once for each kind of failure and goes on. */
public class WatchdogThreadsTest {

    private static final int FAILURES = 6;

    private final List<Integer> halts = new CopyOnWriteArrayList<>();
    private final List<String> logs = new CopyOnWriteArrayList<>();
    private final AtomicInteger polls = new AtomicInteger();

    private EngineLifecycle lifecycle() {
        return TestSettings.member("test-node", logs::add, halts::add, 1_000, 50);
    }

    /** Fails with an Error and an exception in turn; then a leader is known for {@code known} polls, then none. */
    private long state(final int known) {
        if (!Thread.currentThread().getName().endsWith("-watchdog")) {
            return ElectionState.CANVASS.code(); // the reading at the start
        }
        final int n = polls.incrementAndGet();
        if (n > FAILURES) {
            return (n <= FAILURES + known ? ElectionState.CLOSED : ElectionState.CANVASS).code();
        }
        if (n % 2 == 0) {
            throw new IllegalStateException("counter closed");
        }
        throw new NoClassDefFoundError("gone");
    }

    private void goesOn(final String name, final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + 30_000_000_000L;
        while (!done.getAsBoolean()) {
            assertTrue(name + " ended after " + polls.get() + " poll(s): " + logs, System.nanoTime() < deadline);
            Thread.sleep(10);
        }
        assertEquals(logs.toString(), 2, logs.stream().filter(l -> l.contains("a poll of the " + name
                + " watchdog failed, it goes on: ")).count());
    }

    @Test(timeout = 60_000)
    public void theQuorumWatchdogStillTrips() throws Exception {
        final QuorumWatchdog w = new QuorumWatchdog(lifecycle(), () -> state(0), () -> 1, 200).startDaemon("test");
        goesOn("quorum", w::tripped);
    }

    @Test(timeout = 60_000)
    public void theRejoinWatchdogStillTrips() throws Exception {
        final RejoinWatchdog w = new RejoinWatchdog(lifecycle(), () -> state(2), () -> 2, 200, 400, () -> true,
                TestSettings.REJOIN_PEER_WINDOW_MS, null).startDaemon("test");
        goesOn("rejoin", w::tripped);
    }

    @Test(timeout = 60_000)
    public void theCatchupWatchdogGoesOnPolling() throws Exception {
        final CatchupWatchdog w = new CatchupWatchdog(lifecycle(), 1, () -> state(0), () -> 1, 3, 10_000,
                new CatchupWatchdog.Probe() {
                    @Override
                    public void onRefusal() {
                    }

                    @Override
                    public void poll() {
                    }

                    @Override
                    public CatchupWatchdog.Diagnosis diagnose() {
                        return CatchupWatchdog.Diagnosis.unknown("");
                    }

                    @Override
                    public void onJoined() {
                    }

                    @Override
                    public void close() {
                    }
                }).startDaemon("test");
        goesOn("catch-up", () -> polls.get() > 3 * FAILURES);
        w.stop(1_000);
    }
}
