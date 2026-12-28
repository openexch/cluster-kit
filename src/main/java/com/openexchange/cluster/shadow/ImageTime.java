// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import java.util.concurrent.TimeUnit;

/**
 * How long a step over a whole image may take: the configured time plus the time its bytes need at a speed that any
 * working disk or network exceeds. A limit that is a number of seconds alone refuses the image of a large exchange.
 */
public final class ImageTime {

    /** 16 MiB/s: 64 s for 1 GiB. */
    static final long SLOWEST_BYTES_PER_SECOND = 16L * 1024 * 1024;

    private ImageTime() {
    }

    /** @param bytes the image's size; below 0: unknown, the configured time alone */
    public static long allowedNs(final long configuredNs, final long bytes) {
        return bytes <= 0 ? configuredNs
                : configuredNs + (long)((double)bytes * TimeUnit.SECONDS.toNanos(1) / SLOWEST_BYTES_PER_SECOND);
    }

    public static long allowedMs(final long configuredMs, final long bytes) {
        return TimeUnit.NANOSECONDS.toMillis(allowedNs(TimeUnit.MILLISECONDS.toNanos(configuredMs), bytes));
    }
}
