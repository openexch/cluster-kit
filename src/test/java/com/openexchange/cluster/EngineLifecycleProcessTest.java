// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.exceptions.AeronException;
import io.aeron.exceptions.DriverTimeoutException;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The production {@link EngineLifecycle#install} path in a child JVM, so the exit status is the real one
 * (shutdown hook, {@link Runtime#halt}). Each mode is the shape of an engine main: a non-daemon application thread
 * stays alive (as the ME's publishers do), so nothing ends the JVM except the lifecycle.
 */
public class EngineLifecycleProcessTest {

    /** The settings installMember requires, at the test fixture's values. */
    private static final java.util.Map<String, String> MEMBER_SETTINGS = java.util.Map.ofEntries(
            java.util.Map.entry(EngineLifecycle.SHUTDOWN_TIMEOUT_ENV, String.valueOf(TestSettings.SHUTDOWN_TIMEOUT_MS)),
            java.util.Map.entry(EngineLifecycle.FATAL_EXIT_GRACE_ENV, String.valueOf(TestSettings.FATAL_EXIT_GRACE_MS)),
            java.util.Map.entry(EngineLifecycle.DRIVER_WAIT_ENV, String.valueOf(TestSettings.DRIVER_WAIT_MS)),
            java.util.Map.entry(EngineLifecycle.QUORUM_WAIT_ENV, String.valueOf(TestSettings.QUORUM_WAIT_MS)),
            java.util.Map.entry(EngineLifecycle.REJOIN_WAIT_ENV, String.valueOf(TestSettings.REJOIN_WAIT_MS)),
            java.util.Map.entry(EngineLifecycle.REJOIN_PEER_WINDOW_ENV,
                    String.valueOf(TestSettings.REJOIN_PEER_WINDOW_MS)),
            java.util.Map.entry(EngineLifecycle.LEADER_ELECT_WAIT_ENV, String.valueOf(TestSettings.LEADER_ELECT_WAIT_MS)),
            java.util.Map.entry(EngineLifecycle.CATCHUP_REFUSALS_ENV, String.valueOf(TestSettings.CATCHUP_REFUSALS)),
            java.util.Map.entry(EngineLifecycle.CATCHUP_REFUSAL_WAIT_ENV,
                    String.valueOf(TestSettings.CATCHUP_REFUSAL_WAIT_MS)),
            java.util.Map.entry(PeerReachability.PROBE_TERM_LENGTH_ENV, String.valueOf(TestSettings.PROBE_TERM_LENGTH)),
            java.util.Map.entry(PeerReachability.PROBE_STREAM_ID_ENV, String.valueOf(TestSettings.PROBE_STREAM_ID)),
            java.util.Map.entry("CLUSTER_PORT_STRIDE", String.valueOf(TestSettings.CLUSTER_PORT_STRIDE)),
            java.util.Map.entry(SnapshotLogPruner.FLOOR_MODE_ENV, "apply"),
            java.util.Map.entry(SnapshotLogPruner.MEMBER_WAIT_MS_ENV, String.valueOf(TestSettings.RETENTION_MEMBER_WAIT_MS)),
            java.util.Map.entry(SnapshotLogPruner.MEMBER_WAIT_BYTES_ENV,
                    String.valueOf(TestSettings.RETENTION_MEMBER_WAIT_BYTES)),
            java.util.Map.entry(SnapshotLogPruner.RECHECK_MAX_MS_ENV, String.valueOf(TestSettings.RETENTION_RECHECK_MAX_MS)),
            java.util.Map.entry(LogExtent.PROBE_TIMEOUT_ENV, String.valueOf(TestSettings.RETENTION_PROBE_TIMEOUT_MS)),
            java.util.Map.entry(OffBoxWatermark.MODE_ENV, "off"),
            java.util.Map.entry(OffBoxWatermark.ALARM_BYTES_ENV, String.valueOf(TestSettings.RETENTION_OFFBOX_ALARM_BYTES)),
            java.util.Map.entry(OffBoxWatermark.STALE_MS_ENV, String.valueOf(TestSettings.RETENTION_OFFBOX_STALE_MS)));

    /** The member-only settings: a process that is not a member (install) runs without any of them. */
    private static String[] withoutMemberOnlySettings(final String... extra) {
        final java.util.List<String> out = new java.util.ArrayList<>();
        for (final String key : MEMBER_SETTINGS.keySet()) {
            if (!key.equals(EngineLifecycle.SHUTDOWN_TIMEOUT_ENV) && !key.equals(EngineLifecycle.FATAL_EXIT_GRACE_ENV)
                    && !key.equals(EngineLifecycle.DRIVER_WAIT_ENV)) {
                out.add(key);
                out.add(null);
            }
        }
        out.addAll(java.util.Arrays.asList(extra));
        return out.toArray(new String[0]);
    }

    private static Process child(final Path log, final String mode, final String... env) throws Exception {
        final ProcessBuilder pb = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), EngineLifecycleProcessTest.class.getName(), mode);
        // every setting the member lifecycle requires, then the row's own (a null value unsets one)
        pb.environment().putAll(MEMBER_SETTINGS);
        for (int i = 0; i < env.length; i += 2) {
            if (env[i + 1] == null) {
                pb.environment().remove(env[i]);
            } else {
                pb.environment().put(env[i], env[i + 1]);
            }
        }
        return pb.redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    private static void awaitLine(final Path log, final String line, final long timeoutMs) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (Files.exists(log) && Files.readString(log).contains(line)) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("no '" + line + "' in " + Files.readString(log));
    }

    private static long[] exitAfter(final Process p, final long t0, final long boundMs) throws Exception {
        final boolean exited = p.waitFor(boundMs, TimeUnit.MILLISECONDS);
        final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        if (!exited) {
            p.destroyForcibly();
            p.waitFor(5, TimeUnit.SECONDS);
            return new long[] {-1, ms};
        }
        return new long[] {p.exitValue(), ms};
    }

    private String run(final String mode, final boolean sigterm, final long boundMs, final List<Integer> codes,
                       final String... env) throws Exception {
        final Path log = Files.createTempFile("lifecycle-" + mode + "-", ".log");
        final Process p = child(log, mode, env);
        try {
            awaitLine(log, "READY", 15_000);
            final long t0 = System.nanoTime();
            if (sigterm) {
                p.destroy(); // SIGTERM
            }
            final long[] r = exitAfter(p, t0, boundMs);
            final String out = Files.readString(log);
            assertTrue(mode + " must exit within " + boundMs + " ms (took " + r[1] + " ms): " + out, r[0] >= 0);
            assertTrue(mode + " exit " + r[0] + " not in " + codes + ": " + out, codes.contains((int) r[0]));
            return out;
        } finally {
            p.destroyForcibly();
            Files.deleteIfExists(log);
        }
    }

    @Test
    public void sigtermClosesCleanlyAndExits143() throws Exception {
        final String out = run("close-fast", true, 5_000, List.of(143));
        // logged before the hook is released, so it is never lost to the JVM exit
        assertTrue(out, out.contains("child stopped cleanly on JVM shutdown (SIGTERM)"));
    }

    @Test
    public void sigtermWithAHangingCloseStillExitsWithinTheShutdownTimeout() throws Exception {
        final String out = run("close-hangs", true, 4_000, List.of(143), EngineLifecycle.SHUTDOWN_TIMEOUT_ENV, "500");
        assertTrue(out, out.contains("clean close exceeded 500 ms"));
    }

    @Test
    public void fatalFaultExitsOneEvenWhenTheMainThreadReturnsNormally() throws Exception {
        final String out = run("fatal", false, 10_000, List.of(1));
        assertTrue(out, out.contains("child closed after FATAL"));
    }

    @Test
    public void driverDeathHaltsOneOnTheReportingThreadWithoutTheClose() throws Exception {
        final String out = run("driver-lost", false, 5_000, List.of(1));
        assertTrue(out, out.contains("halting now, no component close"));
        assertFalse("the reporting thread never got back to its Aeron client: " + out,
                out.contains("ERROR HANDLER RETURNED"));
        assertFalse("no component close after driver loss: " + out, out.contains("child closed after FATAL"));
    }

    @Test
    public void fatalFaultWithAHangingCloseExitsOneAfterTheGrace() throws Exception {
        run("fatal-close-hangs", false, 5_000, List.of(1), EngineLifecycle.FATAL_EXIT_GRACE_ENV, "300");
    }

    @Test
    public void absentDriverExitsOneWithinTheDriverWait() throws Exception {
        run("no-driver", false, 5_000, List.of(1), EngineLifecycle.DRIVER_WAIT_ENV, "500");
    }

    @Test
    public void clusterTerminationExitsZero() throws Exception {
        run("cluster-terminated", false, 10_000, List.of(0));
    }

    @Test
    public void malformedSettingExits78() throws Exception {
        final Path log = Files.createTempFile("lifecycle-badsetting-", ".log");
        final Process p = child(log, "close-fast", EngineLifecycle.SHUTDOWN_TIMEOUT_ENV, "soon");
        try {
            final long[] r = exitAfter(p, System.nanoTime(), 10_000);
            final String out = Files.readString(log);
            assertEquals(out, 78, r[0]);
            assertTrue(out, out.contains("[LIFECYCLE] REFUSED ENGINE_SHUTDOWN_TIMEOUT_MS must be a positive number"));
        } finally {
            p.destroyForcibly();
            Files.deleteIfExists(log);
        }
    }

    @Test
    public void malformedDriverWaitExits78InEveryDriverMode() throws Exception {
        // the child never waits for a driver (embedded shape): install() alone must refuse the value
        final Path log = Files.createTempFile("lifecycle-baddriverwait-", ".log");
        final Process p = child(log, "close-fast", EngineLifecycle.DRIVER_WAIT_ENV, "0");
        try {
            final long[] r = exitAfter(p, System.nanoTime(), 10_000);
            final String out = Files.readString(log);
            assertEquals(out, 78, r[0]);
            assertTrue(out, out.contains("[LIFECYCLE] REFUSED TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS must be a positive"
                    + " number"));
        } finally {
            p.destroyForcibly();
            Files.deleteIfExists(log);
        }
    }

    @Test
    public void noQuorumWithinTheWaitExitsOne() throws Exception {
        // The watchdog started after the consensus module launch, on an election that never
        // leaves CANVASS, exits 1 within the wait plus the fatal grace
        final String out = run("quorum-stuck", false, 1_000 + TestSettings.FATAL_EXIT_GRACE_MS + 2_000,
                List.of(1), EngineLifecycle.QUORUM_WAIT_ENV, "1000");
        assertTrue(out, out.contains("FATAL (exit 1): no cluster quorum observed within 1000 ms since the consensus "
                + "module launched (election state CANVASS, elections 0)"));
        assertTrue(out, out.contains("child closed after FATAL"));
    }

    @Test
    public void malformedQuorumWaitExits78() throws Exception {
        for (final String bad : List.of("0", "x")) {
            final Path log = Files.createTempFile("lifecycle-badquorum-", ".log");
            final Process p = child(log, "close-fast", EngineLifecycle.QUORUM_WAIT_ENV, bad);
            try {
                final long[] r = exitAfter(p, System.nanoTime(), 10_000);
                final String out = Files.readString(log);
                assertEquals(out, 78, r[0]);
                assertTrue(out, out.contains("[LIFECYCLE] REFUSED ENGINE_QUORUM_WAIT_MS must be a positive number of"
                        + " milliseconds, got '"
                        + bad + "'"));
            } finally {
                p.destroyForcibly();
                Files.deleteIfExists(log);
            }
        }
    }

    /** An unset setting refuses the start: what install reads, and what only installMember reads. */
    @Test
    public void anUnsetSettingExits78() throws Exception {
        final java.util.Map<String, String> rows = new java.util.LinkedHashMap<>();
        rows.put(EngineLifecycle.SHUTDOWN_TIMEOUT_ENV, "[LIFECYCLE] REFUSED ENGINE_SHUTDOWN_TIMEOUT_MS (or"
                + " -Dengine.shutdown.timeout.ms) is required: a positive number of milliseconds");
        rows.put(EngineLifecycle.QUORUM_WAIT_ENV, "[LIFECYCLE] REFUSED ENGINE_QUORUM_WAIT_MS (or"
                + " -Dengine.quorum.wait.ms) is required: a positive number of milliseconds");
        rows.put("CLUSTER_PORT_STRIDE", "[LIFECYCLE] REFUSED CLUSTER_PORT_STRIDE (or -Dcluster.port.stride) is"
                + " required");
        rows.put(SnapshotLogPruner.FLOOR_MODE_ENV, "[LIFECYCLE] REFUSED RETENTION_FLOOR (or -Dretention.floor) is"
                + " required: apply or report");
        rows.put(OffBoxWatermark.MODE_ENV, "[LIFECYCLE] REFUSED RETENTION_OFFBOX (or -Dretention.offbox) is required");
        rows.put(PeerReachability.PROBE_STREAM_ID_ENV, "[LIFECYCLE] REFUSED ENGINE_REJOIN_PROBE_STREAM_ID (or"
                + " -Dengine.rejoin.probe.stream.id) is required");
        for (final java.util.Map.Entry<String, String> row : rows.entrySet()) {
            final Path log = Files.createTempFile("lifecycle-unset-", ".log");
            final Process p = child(log, "close-fast", row.getKey(), null);
            try {
                final long[] r = exitAfter(p, System.nanoTime(), 10_000);
                final String out = Files.readString(log);
                assertEquals(row.getKey() + ": " + out, 78, r[0]);
                assertTrue(row.getKey() + ": " + out, out.contains(row.getValue()));
            } finally {
                p.destroyForcibly();
                Files.deleteIfExists(log);
            }
        }
    }

    /** install (a process that is not a member) reads only its three settings: the member's may be unset. */
    @Test
    public void installRunsWithoutTheMemberSettings() throws Exception {
        run("plain-cluster-terminated", false, 10_000, List.of(0), withoutMemberOnlySettings());
    }

    /** Child: the engine-main shape; a mode starting "plain-" installs a lifecycle that is not a member's. */
    public static void main(final String[] args) throws Exception {
        final boolean plain = args[0].startsWith("plain-");
        final String mode = plain ? args[0].substring("plain-".length()) : args[0];
        final EngineLifecycle lifecycle;
        try {
            lifecycle = plain ? EngineLifecycle.install("child", System.out::println)
                    : EngineLifecycle.installMember("child", System.out::println, System.out::println);
        } catch (final EngineLifecycle.Refused refused) {
            // The engines construct the lifecycle first; a refused setting is a refused start, exit 78.
            System.out.println(refused.getMessage());
            Runtime.getRuntime().halt(refused.exitCode());
            return;
        }
        final Thread app = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(1_000);
                } catch (final InterruptedException ignored) {
                    // a non-daemon application thread that ignores everything
                }
            }
        }, "non-daemon-app");
        app.start();
        try {
            if (mode.equals("no-driver")) {
                final Path dir = Files.createTempDirectory("lifecycle-nodriver-");
                System.out.println("READY");
                lifecycle.awaitExternalDriver(dir.toString(), EngineLifecycle.driverWaitMs());
            }
            System.out.println("READY");
            switch (mode) {
                case "fatal", "fatal-close-hangs" -> new Thread(() -> lifecycle.onError(
                        new AeronException("fatal", AeronException.Category.FATAL), true)).start();
                case "driver-lost" -> new Thread(() -> {
                    lifecycle.onError(
                            new DriverTimeoutException("MediaDriver keepalive: age=10090ms > timeout=10000ms"), true);
                    System.out.println("ERROR HANDLER RETURNED");
                }).start();
                case "cluster-terminated" -> new Thread(lifecycle::onClusterTermination).start();
                case "quorum-stuck" -> lifecycle.watchQuorum(
                        () -> io.aeron.cluster.ElectionState.CANVASS.code(), () -> 0L);
                default -> { }
            }
            lifecycle.awaitStop();
            if (mode.endsWith("close-hangs")) {
                Thread.sleep(60_000);
            }
            Thread.sleep(50); // the components' close
        } catch (final Throwable t) {
            lifecycle.startupFailed(t);
            return;
        }
        lifecycle.finish();
    }
}
