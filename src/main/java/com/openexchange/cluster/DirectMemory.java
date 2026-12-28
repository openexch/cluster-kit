// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.sun.management.HotSpotDiagnosticMXBean;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;

/**
 * Whether a large off-heap buffer fits in what this JVM allows: {@code -XX:MaxDirectMemorySize}, or the heap's limit
 * when that is not set. Asking costs nothing; an allocation that finds no room runs a full garbage collection first.
 * That may find some: a buffer nobody uses any more counts as taken until the next collection.
 */
public final class DirectMemory {

    private static final long MB = 1024 * 1024;

    private DirectMemory() {
    }

    /**
     * @param setting the setting that sizes the buffer, with its value: {@code NAME=512}
     * @return why {@code bytes} do not fit now, naming both sizes and the setting; null when they do
     */
    public static String refusal(final String setting, final long bytes) {
        return refusal(setting, bytes, limit(), reserved());
    }

    static String refusal(final String setting, final long bytes, final long limit, final long reserved) {
        if (bytes <= limit - reserved) {
            return null;
        }
        return setting + " needs " + up(bytes) + " MB of direct memory, and this JVM allows " + limit / MB + " MB, of"
                + " which " + up(reserved) + " MB are taken: raise -XX:MaxDirectMemorySize (without it the limit is the"
                + " heap's) or lower the setting";
    }

    private static long up(final long bytes) {
        return (bytes + MB - 1) / MB;
    }

    /** The most direct memory this JVM allows, in bytes. */
    public static long limit() {
        final HotSpotDiagnosticMXBean vm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
        final long set = vm == null ? 0 : Long.parseLong(vm.getVMOption("MaxDirectMemorySize").getValue());
        return set > 0 ? set : Runtime.getRuntime().maxMemory();
    }

    private static long reserved() {
        for (final BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
            if ("direct".equals(pool.getName())) {
                return Math.max(0, pool.getMemoryUsed());
            }
        }
        return 0;
    }
}
