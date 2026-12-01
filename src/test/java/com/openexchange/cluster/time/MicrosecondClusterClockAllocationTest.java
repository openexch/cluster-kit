// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The consensus module calls {@code ClusterClock.time()} on every duty cycle, so the microsecond clock must allocate
 * nothing there. {@code HighResolutionClock.epochMicros()} builds an {@code Instant}; whether the JIT removes it is a
 * property of the JVM and its flags, so it is measured, not assumed.
 *
 * <p>Each row runs {@link ClockAllocationProbe} in a child JVM started with the flags the console renders for an
 * engine member (cloud-console {@code services/catalog.go}, {@code javaFlags}: generational ZGC, no guaranteed
 * safepoints, NUMA, tiered compilation to C2, the add-opens, -Xmx = -Xms at the smallest profile's core heap), never
 * with the surefire JVM's flags. After warm-up, 10^7 calls of {@code time()} through the {@code ClusterClock}
 * interface must add 0 bytes to the calling thread's allocated bytes. The control is a clock that allocates one
 * {@code long[1]} per call: the same probe reports its bytes.</p>
 *
 * <p>The loop proves {@code time()} compiles allocation-free on its own; the consensus row proves it stays so where
 * production calls it. Whether the {@code Instant} is removed depends on {@code Instant.now()} being inlined into
 * the caller that compiles it, and {@code ConsensusModuleAgent.doWork} is a large method. So
 * {@link ConsensusClockAllocationProbe} runs a one-member cluster on the clock, busy-spinning (millions of duty
 * cycles in the window), and reads the consensus module thread's allocated bytes over the window: 0 for this clock,
 * and the allocating control is reported there too.</p>
 */
public class MicrosecondClusterClockAllocationTest {

    /** The engine member JVM flags (cloud-console services/catalog.go javaFlags), heap at 512 MiB. */
    static final List<String> PRODUCTION_FLAGS = List.of(
            "-XX:+UseZGC", "-XX:+ZGenerational",
            "-XX:+UnlockDiagnosticVMOptions", "-XX:GuaranteedSafepointInterval=0",
            "-XX:+UseNUMA", "-XX:+PerfDisableSharedMem",
            "-XX:+TieredCompilation", "-XX:TieredStopAtLevel=4",
            "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
            "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
            "--add-opens", "java.base/java.util.zip=ALL-UNNAMED",
            "-Xmx512m", "-Xms512m");

    private static final Pattern RESULT = Pattern.compile(
            "^ALLOC clock=(\\S+) calls=(\\d+) bytes=(-?\\d+) steadyAfterRounds=(\\d+)$");

    private static final Pattern CONSENSUS = Pattern.compile(
            "^CONSENSUS clock=(\\S+) windowMs=(\\d+) bytes=(-?\\d+) threads=1$");

    record Result(String clock, long calls, long bytes, int rounds, List<String> output) {
    }

    static Result probe(final Class<?> clock) throws Exception {
        final List<String> out = child(ClockAllocationProbe.class, clock.getName());
        for (final String line : out) {
            final Matcher m = RESULT.matcher(line);
            if (m.matches()) {
                return new Result(m.group(1), Long.parseLong(m.group(2)), Long.parseLong(m.group(3)),
                        Integer.parseInt(m.group(4)), out);
            }
        }
        throw new AssertionError("no ALLOC line: " + out);
    }

    /** The consensus module thread's allocated bytes over a 2 s window, after 3 s of leading. */
    static long consensusBytes(final String clock, final String className) throws Exception {
        final List<String> out = child(ConsensusClockAllocationProbe.class, clock, "3000", "2000");
        System.out.println(out);
        for (final String line : out) {
            final Matcher m = CONSENSUS.matcher(line);
            if (m.matches()) {
                assertEquals(className, m.group(1));
                return Long.parseLong(m.group(3));
            }
        }
        throw new AssertionError("no CONSENSUS line: " + out);
    }

    private static List<String> child(final Class<?> main, final String... args) throws Exception {
        final List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        cmd.addAll(PRODUCTION_FLAGS);
        cmd.add("-cp");
        cmd.add(System.getProperty("java.class.path"));
        cmd.add(main.getName());
        cmd.addAll(List.of(args));
        final Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        final List<String> out = new ArrayList<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                out.add(line);
            }
        }
        if (!p.waitFor(120, TimeUnit.SECONDS)) {
            p.destroyForcibly();
            fail("probe did not exit within 120 s: " + out);
        }
        assertEquals("probe exit: " + out, 0, p.exitValue());
        return out;
    }

    @Test
    public void tenMillionCallsAfterWarmUpAllocateNothingUnderTheProductionFlags() throws Exception {
        final Result r = probe(MicrosecondClusterClock.class);
        System.out.println(r.output());
        assertEquals(MicrosecondClusterClock.class.getName(), r.clock());
        assertEquals(10_000_000L, r.calls());
        assertTrue("the child JVM ran with the production flags: " + r.output(),
                r.output().stream().anyMatch(l -> l.startsWith("JVM ") && l.contains("-XX:+ZGenerational")
                        && l.contains("-XX:GuaranteedSafepointInterval=0")));
        assertEquals("bytes allocated by " + r.calls() + " calls of MicrosecondClusterClock.time() after warm-up", 0L,
                r.bytes());
    }

    /** Control: the probe reports an allocating clock with its byte count, so a 0 above is a measurement. */
    @Test
    public void controlAClockAllocatingALongArrayPerCallIsReportedWithItsBytes() throws Exception {
        final Result r = probe(ClockAllocationProbe.AllocatingClock.class);
        System.out.println(r.output());
        assertEquals(10_000_000L, r.calls());
        assertEquals("never steady: every round allocates", ClockAllocationProbe.MAX_STEADY_ROUNDS, r.rounds());
        // a long[1] is at least 16 bytes of header and 8 of payload
        assertTrue("reported " + r.bytes() + " bytes for " + r.calls() + " allocating calls",
                r.bytes() >= 24L * r.calls());
    }

    @Test
    public void theConsensusModuleThreadAllocatesNothingOnTheMicrosecondClock() throws Exception {
        assertEquals("bytes allocated by the consensus module thread in 2 s of busy-spin duty cycles", 0L,
                consensusBytes("us", MicrosecondClusterClock.class.getName()));
    }

    /** Control: the same window reports a clock that allocates per call, so a 0 above is a measurement. */
    @Test
    public void controlTheConsensusRowReportsAnAllocatingClock() throws Exception {
        final long bytes = consensusBytes("allocating", ClockAllocationProbe.AllocatingClock.class.getName());
        // at least one long[1] per duty cycle, and a busy-spinning consensus module runs far more than 10^5 in 2 s
        assertTrue("reported " + bytes + " bytes", bytes >= 24L * 100_000);
    }
}
