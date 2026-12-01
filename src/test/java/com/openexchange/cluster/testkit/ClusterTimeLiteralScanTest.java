// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.testkit;

import com.openexchange.cluster.testkit.ClusterTimeLiteralScan.Finding;
import com.openexchange.cluster.testkit.ClusterTimeLiteralScan.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The kit's replicated code (the replica package and the reader registry) mixes no duration into cluster time
 * without {@code ClusterTime}; the fixture rows prove each rule reports, by path and line, and that switching a rule
 * off is what lets its fixture line through.
 */
public class ClusterTimeLiteralScanTest {

    private static final Path MAIN = Path.of("src/main/java");
    private static final List<String> KIT_REPLICATED = List.of(
            "com/openexchange/cluster/replica",
            "com/openexchange/cluster/ReaderRegistry.java");
    private static final Path ALLOWLIST = Path.of("src/test/resources/cluster-time-allowlist.txt");
    private static final Path FIXTURES = Path.of("src/test/resources/cluster-time-scan");
    private static final String FIXTURE = "fixture/LiteralFixture.java";

    @org.junit.Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void kitReplicatedCodeIsClean() {
        ClusterTimeLiteralScan.assertClean(MAIN, KIT_REPLICATED, ALLOWLIST);
    }

    @Test
    public void theAllowlistIsEmptyAtMerge() {
        assertEquals(0, ClusterTimeLiteralScan.readAllowlist(ALLOWLIST).size());
    }

    @Test
    public void fixtureRowsAreReportedByPathAndLine() {
        final List<String> found = ClusterTimeLiteralScan.scan(FIXTURES, List.of(FIXTURE)).stream()
                .map(f -> f.path() + ":" + f.line() + " " + f.rule() + " " + f.trigger())
                .collect(Collectors.toList());
        assertEquals(List.of(
                "fixture/LiteralFixture.java:4 LITERAL 60_000L",
                "fixture/LiteralFixture.java:10 TIME_UNIT TimeUnit.",
                "fixture/LiteralFixture.java:13 UNIT_CONSTANT REPLACE_DEADLINE_MS",
                "fixture/LiteralFixture.java:31 LITERAL 1_000L",
                "fixture/LiteralFixture.java:34 LITERAL 10_000L",
                "fixture/LiteralFixture.java:37 LITERAL 1_000L",
                "fixture/LiteralFixture.java:40 LITERAL 60_000_000L",
                "fixture/LiteralFixture.java:43 LITERAL 1_000_000L",
                "fixture/LiteralFixture.java:46 LITERAL 1_000L",
                "fixture/LiteralFixture.java:49 LITERAL 5_000L",
                "fixture/LiteralFixture.java:52 LITERAL 60_000L"), found);
    }

    /**
     * A cluster time held under a camelCase name with its unit ({@code deadlineMs}, {@code replaceDeadlineMs},
     * {@code createdAtUs}, {@code clusterTimeUs}, {@code meTimestampMs}) is a cluster-time name: core's replace re-arm
     * {@code o.replaceDeadlineMs = time().plus(deadlineMs, replaceWindow)} with a raw window is reported. Each name is
     * reported with a raw duration and passes through {@code ClusterTime}; its wall-clock twin in nanoseconds and a
     * duration name are not cluster-time names.
     */
    @Test
    public void eachUnitSuffixedClusterTimeNameIsReported() {
        final List<String> names = List.of(
                "deadlineMs", "deadlineUs", "replaceDeadline", "replaceDeadlineMs", "replaceDeadlineUs",
                "nowMs", "nowUs", "timestampMs", "timestampUs", "meTimestamp", "meTimestampMs", "meTimestampUs",
                "clusterTimestamp", "clusterTimeMs", "clusterTimeUs", "appliedClusterTime", "lastActionClusterTime",
                "logTimeMs", "logTimeUs", "lastLogTimeUs", "atUs", "createdAtMs", "createdAtUs", "updatedAtMs",
                "updatedAtUs", "acceptedAtUs", "rejectedAtUs", "executedAtUs", "expiresAtUs");
        for (final String name : names) {
            final List<Finding> raw = ClusterTimeLiteralScan.scanLines("F.java",
                    List.of("x = " + name + " + 10_000L;"), EnumSet.allOf(Rule.class));
            assertEquals(name + ": " + raw, 1, raw.size());
            assertEquals(name, "F.java:1 LITERAL '10_000L': x = " + name + " + 10_000L;", raw.get(0).toString());
            assertEquals(name, List.of(), ClusterTimeLiteralScan.scanLines("F.java",
                    List.of("x = time.plus(" + name + ", time.millis(10_000L));"), EnumSet.allOf(Rule.class)));
        }
        for (final String other : List.of("deadlineNs", "nowNs", "replaceDeadlineNs", "clusterTimeNs", "ttlMs",
                "requestTtlMs", "fallbackMs", "leaseMs", "timeLagMs", "createdAtNs", "deadlines", "nowhere",
                "timestamps")) {
            assertEquals(other, List.of(), ClusterTimeLiteralScan.scanLines("F.java",
                    List.of("x = " + other + " + 10_000L;"), EnumSet.allOf(Rule.class)));
        }
    }

    @Test
    public void literalRuleOffLetsTheLiteralFixturePass() {
        final List<Finding> on = ClusterTimeLiteralScan.scan(FIXTURES, List.of(FIXTURE), EnumSet.of(Rule.LITERAL));
        assertEquals(9, on.size());
        assertEquals(4, on.get(0).line());
        assertEquals("fixture/LiteralFixture.java:4 LITERAL '60_000L': return now + 60_000L;", on.get(0).toString());
        assertEquals(List.of(), ClusterTimeLiteralScan.scan(FIXTURES, List.of(FIXTURE), EnumSet.noneOf(Rule.class)));
        final List<Finding> off = ClusterTimeLiteralScan.scan(FIXTURES, List.of(FIXTURE),
                EnumSet.complementOf(EnumSet.of(Rule.LITERAL)));
        assertTrue(off.toString(), off.stream().noneMatch(f -> f.rule() == Rule.LITERAL));
        assertEquals(2, off.size());
    }

    @Test
    public void eachRuleOffDropsOnlyItsOwnRows() {
        for (final Rule r : Rule.values()) {
            final List<Finding> f = ClusterTimeLiteralScan.scan(FIXTURES, List.of(FIXTURE),
                    EnumSet.complementOf(EnumSet.of(r)));
            assertTrue(r + ": " + f, f.stream().noneMatch(x -> x.rule() == r));
            assertTrue(r + ": " + f, !f.isEmpty());
        }
    }

    @Test
    public void assertCleanNamesTheFixtureLine() {
        try {
            ClusterTimeLiteralScan.assertClean(FIXTURES, List.of(FIXTURE), ALLOWLIST);
            fail("the fixture passed");
        } catch (final AssertionError e) {
            assertTrue(e.getMessage(), e.getMessage().contains("fixture/LiteralFixture.java:4 LITERAL '60_000L'"));
            assertTrue(e.getMessage(), e.getMessage().startsWith("11 duration(s)"));
            assertTrue(e.getMessage(), e.getMessage().contains(
                    "fixture/LiteralFixture.java:34 LITERAL '10_000L': return o.replaceDeadlineMs = deadlineMs"));
        }
    }

    @Test
    public void allowlistAcceptsARowAndRefusesAStaleOne() throws IOException {
        final Path list = tmp.newFile("allow.txt").toPath();
        Files.writeString(list, "fixture/LiteralFixture.java:4 a reason\n"
                + "fixture/LiteralFixture.java:10 a reason\n"
                + "fixture/LiteralFixture.java:13 a reason\n"
                + "fixture/LiteralFixture.java:31 a reason\n"
                + "fixture/LiteralFixture.java:34 a reason\n"
                + "fixture/LiteralFixture.java:37 a reason\n"
                + "fixture/LiteralFixture.java:40 a reason\n"
                + "fixture/LiteralFixture.java:43 a reason\n"
                + "fixture/LiteralFixture.java:46 a reason\n"
                + "fixture/LiteralFixture.java:49 a reason\n"
                + "fixture/LiteralFixture.java:52 a reason\n");
        ClusterTimeLiteralScan.assertClean(FIXTURES, List.of(FIXTURE), list);
        Files.writeString(list, "fixture/LiteralFixture.java:4 a reason\n"
                + "fixture/LiteralFixture.java:10 a reason\n"
                + "fixture/LiteralFixture.java:13 a reason\n"
                + "fixture/LiteralFixture.java:31 a reason\n"
                + "fixture/LiteralFixture.java:34 a reason\n"
                + "fixture/LiteralFixture.java:37 a reason\n"
                + "fixture/LiteralFixture.java:40 a reason\n"
                + "fixture/LiteralFixture.java:43 a reason\n"
                + "fixture/LiteralFixture.java:46 a reason\n"
                + "fixture/LiteralFixture.java:49 a reason\n"
                + "fixture/LiteralFixture.java:52 a reason\n"
                + "fixture/LiteralFixture.java:7 stale\n");
        assertEquals(List.of("fixture/LiteralFixture.java:7 allowlist row matches no finding: remove it"),
                ClusterTimeLiteralScan.violations(FIXTURES, List.of(FIXTURE), list));
        Files.writeString(list, "fixture/LiteralFixture.java:4\n");
        try {
            ClusterTimeLiteralScan.violations(FIXTURES, List.of(FIXTURE), list);
            fail("a row without a reason was accepted");
        } catch (final IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("is not 'path:line reason'"));
        }
    }

    @Test
    public void anEmptyScopeIsRefused() {
        try {
            ClusterTimeLiteralScan.scan(MAIN, List.of("com/openexchange/cluster/no-such-package"));
            fail("a missing path was scanned");
        } catch (final IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("does not exist"));
        }
    }

    @Test
    public void throughClusterTimeOnlyForItsConversions() {
        assertTrue(ClusterTimeLiteralScan.throughClusterTime("now + time.millis(60_000L)", 21));
        assertTrue(ClusterTimeLiteralScan.throughClusterTime("now + ClusterTime.of(TimeUnit.SECONDS)", 21));
        assertTrue(!ClusterTimeLiteralScan.throughClusterTime("now + Math.max(60_000L, x)", 15));
        assertTrue(!ClusterTimeLiteralScan.throughClusterTime("now + Foo.of(TimeUnit.SECONDS)", 13));
        assertTrue(!ClusterTimeLiteralScan.throughClusterTime("now + millis(60_000L)", 13));
    }
}
