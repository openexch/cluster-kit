// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The seed record's one parser: canonical round trip, the digest over every field, each malformed class refused. */
public class SeedRecordTest {

    static SeedRecord.Snapshot snap(final int serviceId, final long recordingId) {
        return new SeedRecord.Snapshot(serviceId, recordingId, 0, 4_096 + recordingId, 7, -12, 106 + serviceId + 1,
                1_408, 65_536, 131_072);
    }

    static SeedRecord sample() {
        return new SeedRecord("core", 0, 1, 1_048_576, 3, 524_288, 1_764_000_000_000L,
                List.of(snap(-1, 12), snap(0, 11)));
    }

    @Test
    public void bothFormsRoundTripExactly() {
        final SeedRecord r = sample();
        assertEquals(r, SeedRecord.parse(r.encode(), false));
        final SeedRecord f = r.forTarget(2, "10.0.0.5:9104");
        assertEquals(f, SeedRecord.parse(f.encode(), true));
        assertEquals(r.sha256(), f.describeForm().sha256());
        assertNotEquals(r.sha256(), f.sha256());
        assertTrue(f.encode().contains("target_member_id=2\nsource_archive_endpoint=10.0.0.5:9104\nsha256="));
    }

    @Test
    public void everyFieldIsUnderTheDigest() {
        final String text = sample().forTarget(2, "host-a:9104").encode();
        final String[] lines = text.split("\n");
        for (int i = 0; i < lines.length - 1; i++) {
            final int eq = lines[i].indexOf('=');
            final char last = lines[i].charAt(lines[i].length() - 1);
            final char other = last == '1' ? '2' : '1';
            final String changed = lines[i].substring(0, lines[i].length() - 1) + other;
            final String tampered = text.replace(lines[i] + "\n", changed + "\n");
            assertNotEquals(text, tampered);
            final IllegalArgumentException e = assertThrows("line " + lines[i], IllegalArgumentException.class,
                    () -> SeedRecord.parse(tampered, true));
            assertTrue(lines[i].substring(0, eq) + ": " + e.getMessage(), e.getMessage().contains("digest")
                    || e.getMessage().contains("must be") || e.getMessage().contains("engine")
                    || e.getMessage().contains("format") || e.getMessage().contains("snapshot")
                    || e.getMessage().contains("target member"));
        }
    }

    @Test
    public void malformedRecordsAreRefused() {
        final String good = sample().encode();
        // the form: target lines in the describe form, missing in the file form
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.parse(good, true));
        final String file = sample().forTarget(2, "h:1").encode();
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.parse(file, false));
        // no final line end, a CR, a trailing line, a non-ASCII byte
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.parse(good.substring(0, good.length() - 1),
                false));
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.parse(good.replace("\n", "\r\n"), false));
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.parse(good + "x=1\n", false));
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.parse(good.replace("core", "cöre"), false));
        // keys out of order
        final String swapped = good.replace("cluster_id=0\nsource_member_id=1\n", "source_member_id=1\ncluster_id=0\n");
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.parse(swapped, false));
        // non-canonical numbers, even with a matching digest (the canonical-form rule)
        for (final String bad : new String[] {"+1", "01", "-0", " 1", "1 ", "0x1", ""}) {
            final IllegalArgumentException e = assertThrows(bad, IllegalArgumentException.class,
                    () -> SeedRecord.nonNegativeLong(bad, "n"));
            assertTrue(e.getMessage(), e.getMessage().contains("n "));
        }
        assertThrows(IllegalArgumentException.class, () -> SeedRecord.nonNegativeLong("-1", "n"));
    }

    @Test
    public void theRecordRefusesAnIncoherentGroup() {
        // services out of order, a missing consensus module, a recording named twice, a running recording
        assertThrows(IllegalArgumentException.class, () -> new SeedRecord("core", 0, 1, 10, 0, 0, 0,
                List.of(snap(0, 1), snap(-1, 2))));
        assertThrows(IllegalArgumentException.class, () -> new SeedRecord("core", 0, 1, 10, 0, 0, 0,
                List.of(snap(0, 1))));
        assertThrows(IllegalArgumentException.class, () -> new SeedRecord("core", 0, 1, 10, 0, 0, 0,
                List.of(snap(-1, 1), snap(0, 1))));
        assertThrows(IllegalArgumentException.class, () -> new SeedRecord.Snapshot(0, 1, 10, 10, 0, 0, 0, 1, 1, 1));
        // term base above the position; an engine that is not core or match
        assertThrows(IllegalArgumentException.class, () -> new SeedRecord("core", 0, 1, 10, 0, 11, 0,
                List.of(snap(-1, 1), snap(0, 2))));
        assertThrows(IllegalArgumentException.class, () -> new SeedRecord("ledger", 0, 1, 10, 0, 0, 0,
                List.of(snap(-1, 1), snap(0, 2))));
        // the target is the source
        assertThrows(IllegalArgumentException.class, () -> sample().forTarget(1, "h:1"));
    }

    @Test
    public void endpointsAreHostAndPortOnly() {
        SeedRecord.checkEndpoint("localhost:9104");
        SeedRecord.checkEndpoint("10.1.2.3:1");
        for (final String bad : new String[] {"localhost", ":9104", "h:0", "h:65536", "h:9104:1", "[::1]:9104",
                "h;rm:1", "h 1:2", "aeron:udp?endpoint=h:1"}) {
            assertThrows(bad, IllegalArgumentException.class, () -> SeedRecord.checkEndpoint(bad));
        }
    }
}
