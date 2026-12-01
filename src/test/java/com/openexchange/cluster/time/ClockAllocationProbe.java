// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import io.aeron.cluster.service.ClusterClock;

import java.lang.management.ManagementFactory;
import java.util.concurrent.TimeUnit;

/**
 * The child JVM of {@link MicrosecondClusterClockAllocationTest}: started with the production member flags, it calls
 * {@link ClusterClock#time()} through the interface (as the consensus module does) and prints one line,
 * {@code ALLOC clock=<class> calls=<n> bytes=<b> steadyAfterRounds=<k>}, the bytes the calling thread allocated over
 * {@code n} calls after warm-up.
 *
 * <p>Warm-up: {@value #WARMUP_INVOCATIONS} invocations of {@value #WARMUP_CALLS} calls (10^6 calls, enough
 * invocations for the method itself to reach C2, not only an on-stack replacement), then rounds of 10^6 calls until
 * one allocates nothing or {@value #MAX_STEADY_ROUNDS} rounds have passed (the C2 compile runs in the background).
 * The measured run is {@value #MEASURED_INVOCATIONS} invocations of {@value #MEASURED_CALLS} calls (10^7).</p>
 */
public final class ClockAllocationProbe {

    static final int WARMUP_INVOCATIONS = 1_000;
    static final int WARMUP_CALLS = 1_000;
    static final int ROUND_CALLS = 1_000_000;
    static final int MAX_STEADY_ROUNDS = 30;
    static final int MEASURED_INVOCATIONS = 10;
    static final int MEASURED_CALLS = 1_000_000;

    /** Keeps the clock values live so the calls are not removed. */
    static volatile long sink;

    private ClockAllocationProbe() {
    }

    /** The control: one {@code long[1]} per call, published so escape analysis cannot remove it. */
    public static final class AllocatingClock implements ClusterClock {
        static volatile long[] last;

        @Override
        public TimeUnit timeUnit() {
            return TimeUnit.MICROSECONDS;
        }

        @Override
        public long time() {
            final long[] box = {org.agrona.concurrent.HighResolutionClock.epochMicros()};
            last = box;
            return box[0];
        }
    }

    static long run(final ClusterClock clock, final int calls) {
        long acc = 0;
        for (int i = 0; i < calls; i++) {
            acc += clock.time();
        }
        return acc;
    }

    public static void main(final String[] args) throws Exception {
        final ClusterClock clock = (ClusterClock) Class.forName(args[0]).getDeclaredConstructor().newInstance();
        final com.sun.management.ThreadMXBean threads =
                (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        if (!threads.isThreadAllocatedMemorySupported() || !threads.isThreadAllocatedMemoryEnabled()) {
            System.out.println("ALLOC-UNSUPPORTED thread allocated memory is not measurable in this JVM");
            System.exit(2);
        }
        System.out.println("JVM " + System.getProperty("java.vm.vendor") + " " + System.getProperty("java.vm.version")
                + " " + ManagementFactory.getRuntimeMXBean().getInputArguments());
        long acc = 0;
        for (int i = 0; i < WARMUP_INVOCATIONS; i++) {
            acc += run(clock, WARMUP_CALLS);
        }
        int rounds = 0;
        while (rounds < MAX_STEADY_ROUNDS) {
            rounds++;
            final long before = threads.getCurrentThreadAllocatedBytes();
            acc += run(clock, ROUND_CALLS);
            if (threads.getCurrentThreadAllocatedBytes() - before == 0) {
                break;
            }
        }
        final long before = threads.getCurrentThreadAllocatedBytes();
        for (int i = 0; i < MEASURED_INVOCATIONS; i++) {
            acc += run(clock, MEASURED_CALLS);
        }
        final long bytes = threads.getCurrentThreadAllocatedBytes() - before;
        sink = acc;
        System.out.println("ALLOC clock=" + clock.getClass().getName() + " calls="
                + (long) MEASURED_INVOCATIONS * MEASURED_CALLS + " bytes=" + bytes + " steadyAfterRounds=" + rounds);
    }
}
