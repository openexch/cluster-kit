// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;

/**
 * How fast this member's log grows and how long the volume lasts if nothing cuts it, for the alarm about missing images.
 * Written by the housekeeping thread, read by the exporter.
 */
final class LogGrowth {

    static final long HORIZON_NS = TimeUnit.MINUTES.toNanos(10);
    /** Snapshots after the newest one with a verified pair, from which on the member says it. The rule takes the third. */
    static final int ALARM_SNAPSHOTS = 5;

    private record Sample(long atNs, long position) {
    }

    private final Deque<Sample> samples = new ArrayDeque<>();
    private volatile long bytesPerSecond;
    private volatile long freeBytes = -1;
    private volatile int usedPct = -1;
    private volatile int snapshotsWithoutPair = -1;
    private int lineAt;

    /** One wake: the log's end, and the volume it is on. */
    void sample(final long nowNs, final long logPosition, final long free, final long total) {
        if (!samples.isEmpty() && logPosition < samples.peekLast().position()) {
            samples.clear(); // another recording
        }
        samples.addLast(new Sample(nowNs, logPosition));
        while (nowNs - samples.peekFirst().atNs() > HORIZON_NS) {
            samples.removeFirst();
        }
        final Sample first = samples.peekFirst();
        final long dt = nowNs - first.atNs();
        bytesPerSecond = dt <= 0 ? 0 : Math.round((logPosition - first.position()) * 1e9 / dt);
        freeBytes = free;
        usedPct = total <= 0 ? -1 : (int)Math.min(100, 100 - free * 100 / total);
    }

    /**
     * @param snapshots how many there are after the newest one with a verified pair; -1: this member cannot tell
     * @param expected  those of them whose pair should be here by now
     * @param why       what keeps a newer image from counting, or null
     * @return the CRITICAL line, once per {@link #ALARM_SNAPSHOTS} more, or null
     */
    String withoutPair(final int snapshots, final int expected, final String why) {
        snapshotsWithoutPair = snapshots;
        if (expected < ALARM_SNAPSHOTS) {
            lineAt = 0;
            return null;
        }
        if (lineAt != 0 && expected < lineAt + ALARM_SNAPSHOTS) {
            return null;
        }
        lineAt = expected;
        final long s = secondsUntilFull();
        return "no verified pair of images for " + snapshots + " snapshots: the log is not cut and grows by "
                + bytesPerSecond / 1024 + " KiB/s; " + (s < 0 ? "" : "the disk is full in about "
                + (s >= 7_200 ? s / 3_600 + " hours" : s / 60 + " minutes") + ", ") + usedPct + " % is used now" + (why == null ? "" : "; " + why);
    }

    int snapshotsWithoutPair() {
        return snapshotsWithoutPair;
    }

    long bytesPerSecond() {
        return bytesPerSecond;
    }

    int usedPct() {
        return usedPct;
    }

    long freeBytes() {
        return freeBytes;
    }

    /** Free bytes over the growth of the last ten minutes, as if nothing were cut; -1 without growth. */
    long secondsUntilFull() {
        final long rate = bytesPerSecond;
        final long free = freeBytes;
        return rate <= 0 || free < 0 ? -1 : free / rate;
    }
}
