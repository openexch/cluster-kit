// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.NodeEndpoint;
import com.openexchange.cluster.shadow.ShadowKind;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** The activity ring: order, the cursor, overflow, the query refusals, the JSON body and the log line. */
public class ReplicaActivityTest {

    final AtomicLong now = new AtomicLong(1_700_000_000_000_000L);
    final List<String> lines = new ArrayList<>();

    ReplicaActivity feed(final int capacity) {
        return new ReplicaActivity(capacity, now::getAndIncrement, lines::add);
    }

    @Test
    public void eventsAreNumberedFromOneAndReadNewestFirst() {
        final ReplicaActivity a = feed(16);
        assertEquals(0, a.newestSeq());
        assertEquals(1, a.emit(ReplicaActivity.Kind.FOLLOW_STARTED, 4096, "following"));
        assertEquals(2, a.emit(ReplicaActivity.Kind.SHADOW_WRITE_DONE, ShadowKind.ALIGNED, 8192, 1_500, 70_000,
                "recorded"));
        final ReplicaActivity.Page p = a.page(0, 10);
        assertEquals(2, p.newestSeq());
        assertEquals(1, p.oldestSeq());
        assertFalse(p.truncated());
        assertEquals(List.of(2L, 1L), p.events().stream().map(ReplicaActivity.Event::seq).toList());
        final ReplicaActivity.Event done = p.events().get(0);
        assertEquals(ShadowKind.ALIGNED, done.shadow());
        assertEquals(8192, done.position());
        assertEquals(1_500, done.durationUs());
        assertEquals(70_000, done.bytes());
        assertEquals(1, a.total(ReplicaActivity.Kind.SHADOW_WRITE_DONE));
        assertEquals(0, a.total(ReplicaActivity.Kind.SHADOW_WRITE_FAILED));
    }

    @Test
    public void theCursorReturnsOnlyNewerEvents() {
        final ReplicaActivity a = feed(16);
        for (int i = 0; i < 5; i++) {
            a.emit(ReplicaActivity.Kind.APPLIED, i * 100L, "applied " + i);
        }
        assertEquals(List.of(5L, 4L), a.page(3, 10).events().stream().map(ReplicaActivity.Event::seq).toList());
        assertTrue(a.page(5, 10).events().isEmpty());
        assertFalse(a.page(5, 10).truncated());
        assertFalse(a.page(3, 10).truncated());
    }

    @Test
    public void aLimitBelowWhatIsNewIsTruncatedAndKeepsTheNewest() {
        final ReplicaActivity a = feed(16);
        for (int i = 0; i < 10; i++) {
            a.emit(ReplicaActivity.Kind.APPLIED, i, "applied");
        }
        final ReplicaActivity.Page p = a.page(2, 3);
        assertEquals(List.of(10L, 9L, 8L), p.events().stream().map(ReplicaActivity.Event::seq).toList());
        assertTrue("events 3..7 were not returned", p.truncated());
    }

    @Test
    public void theRingOverwritesTheOldestAndSaysSo() {
        final ReplicaActivity a = feed(16);
        for (int i = 0; i < 40; i++) {
            a.emit(ReplicaActivity.Kind.APPLIED, i, "applied");
        }
        final ReplicaActivity.Page p = a.page(10, 100);
        assertEquals(40, p.newestSeq());
        assertEquals(25, p.oldestSeq());
        assertEquals(16, p.events().size());
        assertEquals(25, p.events().get(15).seq());
        assertTrue("11..24 are gone", p.truncated());
        assertFalse(a.page(24, 100).truncated());
    }

    @Test
    public void concurrentEmittersGetDistinctContiguousNumbers() throws Exception {
        final ReplicaActivity a = new ReplicaActivity(4096, System::nanoTime, line -> { });
        final int threads = 4;
        final int each = 500;
        final CountDownLatch go = new CountDownLatch(1);
        final List<Thread> ts = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final Thread th = new Thread(() -> {
                try {
                    go.await();
                } catch (final InterruptedException e) {
                    return;
                }
                for (int i = 0; i < each; i++) {
                    a.emit(ReplicaActivity.Kind.SHADOW_TRIGGER, i, "t");
                }
            });
            th.start();
            ts.add(th);
        }
        go.countDown();
        for (final Thread th : ts) {
            th.join(10_000);
        }
        final ReplicaActivity.Page p = a.page(0, 4096);
        assertEquals(threads * each, p.newestSeq());
        final Set<Long> seen = new HashSet<>();
        for (final ReplicaActivity.Event e : p.events()) {
            seen.add(e.seq());
        }
        assertEquals(threads * each, seen.size());
        assertEquals(threads * each, a.total(ReplicaActivity.Kind.SHADOW_TRIGGER));
    }

    @Test
    public void eachEventPrintsOneLine() {
        final ReplicaActivity a = feed(16);
        a.emit(ReplicaActivity.Kind.SHADOW_WRITE_DONE, ShadowKind.STANDBY, 8192, 2_000, 512, "recorded rec=7");
        a.emit(ReplicaActivity.Kind.CAUGHT_UP, ReplicaActivity.NONE, "caught up");
        assertEquals(List.of("[REPLICA] activity #1 SHADOW_WRITE_DONE STANDBY pos=8192 bytes=512 us=2000: recorded rec=7",
                "[REPLICA] activity #2 CAUGHT_UP: caught up"), lines);
    }

    @Test
    public void aLongMessageIsCut() {
        final ReplicaActivity a = feed(16);
        a.emit(ReplicaActivity.Kind.FENCED, 1, "x".repeat(5_000));
        final String m = a.page(0, 1).events().get(0).message();
        assertEquals(ReplicaActivity.MAX_MESSAGE, m.length());
        assertTrue(m.endsWith("..."));
    }

    @Test
    public void theCapacityIsRangeChecked() {
        try {
            feed(15);
            fail("15 accepted");
        } catch (final IllegalArgumentException expected) {
            assertEquals("REPLICA_ACTIVITY_CAPACITY must be 16..65536 events: 15", expected.getMessage());
        }
        feed(65_536);
    }

    @Test
    public void theReplyIsJsonNewestFirstWithTheState() {
        final ReplicaActivity a = feed(16);
        a.emit(ReplicaActivity.Kind.FOLLOW_STARTED, 0, "following \"L\"\n");
        a.emit(ReplicaActivity.Kind.ORACLE_MATCH, ShadowKind.ALIGNED, 4096, ReplicaActivity.NONE,
                ReplicaActivity.NONE, "equal");
        final NodeEndpoint.JsonReply r = a.reply("after=0&limit=5", sb -> sb.append("\"appliedPosition\":4096"));
        assertEquals(200, r.status());
        final String b = r.body();
        assertTrue(b, b.startsWith("{\"schema\":1,\"instance\":1700000000000000,\"capacity\":16,\"newestSeq\":2,"
                + "\"oldestSeq\":1,\"after\":0,\"truncated\":false,\"nowUs\":"));
        assertTrue(b, b.contains(",\"appliedPosition\":4096,\"events\":[{\"seq\":2,"));
        assertTrue(b, b.contains("\"kind\":\"ORACLE_MATCH\",\"severity\":\"INFO\",\"shadowKind\":\"ALIGNED\","
                + "\"position\":4096,\"message\":\"equal\"}"));
        assertTrue(b, b.contains("\"position\":0,\"message\":\"following \\\"L\\\"\\n\"}]}"));
        assertTrue("no duration or bytes when none: " + b, !b.contains("durationUs") && !b.contains("bytes"));
    }

    @Test
    public void theReplyWithoutAQueryUsesTheDefaults() {
        final ReplicaActivity a = feed(16);
        a.emit(ReplicaActivity.Kind.CAUGHT_UP, 1, "c");
        final NodeEndpoint.JsonReply r = a.reply(null, null);
        assertEquals(200, r.status());
        assertTrue(r.body(), r.body().contains("\"after\":0,") && r.body().endsWith("\"message\":\"c\"}]}"));
        assertFalse(r.body(), r.body().contains(",,"));
    }

    @Test
    public void ambiguousQueriesAreRefused() {
        final ReplicaActivity a = feed(16);
        assertRefused(a, "after=-1", "after must be a decimal number >= 0: -1");
        assertRefused(a, "after=1e3", "after must be a decimal number >= 0: 1e3");
        assertRefused(a, "after=", "after must be a decimal number >= 0: ");
        assertRefused(a, "after=1&after=2", "after is given twice");
        assertRefused(a, "limit=0", "limit must be a decimal number 1..16: 0");
        assertRefused(a, "limit=17", "limit must be a decimal number 1..16: 17");
        assertRefused(a, "limit=5&limit=5", "limit is given twice");
        assertRefused(a, "before=3", "unknown parameter before (after, limit)");
        assertRefused(a, "after", "after must be a decimal number >= 0: null");
    }

    private static void assertRefused(final ReplicaActivity a, final String query, final String why) {
        final NodeEndpoint.JsonReply r = a.reply(query, null);
        assertEquals(query, 400, r.status());
        assertEquals("{\"error\":\"" + why + "\"}", r.body());
    }

    @Test
    public void theSettingsDefaultAndAreRangeChecked() {
        final ReplicaConfig c = ReplicaContextsTest.base().build();
        assertEquals(1_024, c.activityCapacity());
        assertEquals(10_000, c.activityAppliedSampleMs());
        ReplicaContextsTest.base().activityCapacity(16).activityAppliedSampleMs(1_000).build();
        ReplicaContextsTest.base().activityCapacity(65_536).activityAppliedSampleMs(3_600_000).build();
        ReplicaOracleSettingsTest.refused(ReplicaContextsTest.base().activityCapacity(65_537),
                "REPLICA_ACTIVITY_CAPACITY must be 16..65536 events: 65537");
        ReplicaOracleSettingsTest.refused(ReplicaContextsTest.base().activityAppliedSampleMs(999),
                "REPLICA_ACTIVITY_APPLIED_SAMPLE_MS must be 1000..3600000 ms: 999");
        ReplicaOracleSettingsTest.refused(ReplicaContextsTest.base().activityAppliedSampleMs(3_600_001),
                "REPLICA_ACTIVITY_APPLIED_SAMPLE_MS must be 1000..3600000 ms: 3600001");
    }

    @Test
    public void controlCharactersAreEscaped() {
        final StringBuilder sb = new StringBuilder();
        ReplicaActivity.string(sb, "a\\b\t\u0001\u2028");
        assertEquals("\"a\\\\b\\t\\u0001\\u2028\"", sb.toString());
    }
}
