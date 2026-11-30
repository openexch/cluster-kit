// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * Measurement (not in CI: {@code -Dkit.test.archive.throughput=true}): how fast the boot walk verifies recorded
 * segments, CRC-32C of every DATA frame included, over 1 GiB of 64 MiB segments. The files were just written, so the
 * number is "warm only" (page cache); a cold number needs the page cache dropped (root) or a first run after a
 * reboot. The MiB/s goes into the operator text for the host-restart verification window.
 */
public class ArchiveVerifyThroughputTest {
    static final String PROP = "kit.test.archive.throughput";

    @Test
    public void walkAndCrcThroughput() throws Exception {
        Assume.assumeTrue("measurement: set -D" + PROP + "=true", Boolean.getBoolean(PROP));
        final int segments = 16;
        try (ArchiveTestSupport a = new ArchiveTestSupport()) {
            a.term = 16 * 1024 * 1024;
            a.segment = 64 * 1024 * 1024;
            a.firstBoot();
            final long id = a.addRecording(0);
            final List<File> files = new ArrayList<>();
            for (int k = 0; k < segments; k++) {
                final ArchiveTestSupport.Segment s = a.segment(id, (long)k * a.segment, 0);
                s.fill(1400);
                files.add(s.write());
            }
            final ArchiveCatalogFile.Descriptor d = ArchiveCatalogFile.read(a.dir).byId(id);
            final long t0 = System.nanoTime();
            long frames = 0;
            for (int k = 0; k < segments; k++) {
                try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(files.get(k))) {
                    final ArchiveSegmentScan.Walk w = ArchiveSegmentScan.walk(m, d, (long)k * a.segment, 0, m.length);
                    assertEquals(-1, w.firstBadCrc);
                    frames += w.frames;
                }
            }
            final double seconds = (System.nanoTime() - t0) / 1e9;
            final double mib = segments * 64.0;
            System.out.printf("[THROUGHPUT] warm only: %.0f MiB, %d frames, %.3f s, %.0f MiB/s (%s %s)%n", mib,
                    frames, seconds, mib / seconds, System.getProperty("os.arch"),
                    System.getProperty("java.vm.version"));
        }
    }
}
