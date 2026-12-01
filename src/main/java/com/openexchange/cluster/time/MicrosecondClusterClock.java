// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import io.aeron.cluster.service.ClusterClock;
import org.agrona.concurrent.HighResolutionClock;

import java.util.concurrent.TimeUnit;

/**
 * The consensus module's clock in microseconds of the epoch: the wall clock, read at microsecond resolution.
 *
 * <p>Aeron ships a millisecond and a nanosecond clock only. A nanosecond epoch (about 1.7e18) does not fit a
 * JavaScript number exactly; a microsecond epoch (about 1.7e15) does, until about the year 2255.</p>
 *
 * <ul>
 *   <li>{@link #time()} is {@link HighResolutionClock#epochMicros()}. It holds no state and does not clamp: a wall
 *       step reaches cluster time exactly as it does with Aeron's millisecond clock. Monotonic published time is the
 *       services' job (from the log), not the consensus module's: a clamp here would cover one member only, not a
 *       failover, and would stall the consensus timeouts derived from this clock during a backward step.</li>
 *   <li>{@link #timeMillis()} is {@link System#currentTimeMillis()}, safe from any thread.</li>
 *   <li>{@link #timeMicros()} is {@link #time()}; {@link #timeNanos()} and {@link #convertToNanos(long)} keep the
 *       interface defaults ({@code MICROSECONDS.toNanos}), so the consensus module's nanosecond deadlines and the
 *       timestamps it converts stay on one timescale.</li>
 * </ul>
 *
 * <p>{@link #time()} allocates nothing once compiled ({@code Instant.now()} is scalar-replaced);
 * {@code MicrosecondClusterClockAllocationTest} measures it under the production JVM flags.</p>
 */
public final class MicrosecondClusterClock implements ClusterClock {

    @Override
    public TimeUnit timeUnit() {
        return TimeUnit.MICROSECONDS;
    }

    @Override
    public long time() {
        return HighResolutionClock.epochMicros();
    }

    @Override
    public long timeMillis() {
        return System.currentTimeMillis();
    }

    @Override
    public long timeMicros() {
        return time();
    }
}
