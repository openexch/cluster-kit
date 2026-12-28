// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.AgentExit;
import com.openexchange.cluster.ArchiveCredentialsRig;
import com.openexchange.cluster.ArchiveDurability;
import com.openexchange.cluster.EngineLifecycle;
import com.openexchange.cluster.TestSettings;
import com.openexchange.cluster.testkit.HashChainEngine;
import com.openexchange.cluster.time.ClusterTime;
import io.aeron.cluster.ClusterBackup;
import io.aeron.cluster.ClusterBackupMediaDriver;
import org.agrona.ErrorHandler;
import org.agrona.IoUtil;
import org.junit.Test;

import java.io.File;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A replica whose archive, media driver or backup agent runs out of memory ends, with exit 4, instead of staying up
 * without it: Aeron ends only that agent's thread. A real replica in a JVM of its own, without a cluster to read from.
 */
public class ReplicaMemoryErrorProcessTest {

    @Test(timeout = 120_000)
    public void anErrorInTheArchiveEndsTheProcess() throws Exception {
        endsWithExit4("archive");
    }

    @Test(timeout = 120_000)
    public void anErrorInTheMediaDriverEndsTheProcess() throws Exception {
        endsWithExit4("driver");
    }

    @Test(timeout = 120_000)
    public void anErrorInTheBackupEndsTheProcess() throws Exception {
        endsWithExit4("backup");
    }

    /** Nothing was reported: the agent's thread is simply gone. */
    @Test(timeout = 120_000)
    public void anArchiveThreadThatEndsByItselfEndsTheProcess() throws Exception {
        final String out = run("thread", EngineLifecycle.EXIT_FATAL);
        assertTrue(out, out.contains("ended while the process runs"));
    }

    /** This JVM allows as much direct memory as heap: 256 MB. */
    @Test(timeout = 120_000)
    public void anImageBufferAboveTheDirectMemoryIsRefused() throws Exception {
        final String out = run("buffer", EngineLifecycle.EXIT_CONFIG);
        assertTrue(out, out.contains("REPLICA_SHADOW_BUFFER_MB=512") && out.contains(" 256 MB"));
    }

    /** The agents' ends in an ordinary close are no fault. */
    @Test(timeout = 120_000)
    public void aCloseIsNoFault() throws Exception {
        final String out = run("close", 0);
        assertTrue(out, !out.contains("FATAL"));
    }

    private static void endsWithExit4(final String part) throws Exception {
        final String out = run(part, AgentExit.EXIT_ERROR);
        assertTrue(out, out.contains("Shadow replica FATAL (exit 4): agent " + part + "-thread ended by"
                + " java.lang.OutOfMemoryError: a test's"));
    }

    private static String run(final String part, final int exit) throws Exception {
        final Path dir = Files.createTempDirectory("replica-memory-");
        final Path log = dir.resolve("out.log");
        try {
            final List<String> jvm = java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments()
                    .stream().filter(a -> a.startsWith("--add-opens")).toList();
            final List<String> cmd = new java.util.ArrayList<>(List.of(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m"));
            cmd.addAll(jvm);
            cmd.addAll(List.of("-Dnode.http.cpu.set=0", "-Dengine.shutdown.timeout.ms=" + TestSettings.SHUTDOWN_TIMEOUT_MS,
                    "-Dengine.fatal.exit.grace.ms=" + TestSettings.FATAL_EXIT_GRACE_MS,
                    "-Dtransport.external.driver.timeout.ms=" + TestSettings.DRIVER_WAIT_MS,
                    "-cp", System.getProperty("java.class.path"),
                    ReplicaMemoryErrorProcessTest.class.getName(), part, dir.toString()));
            final Process p = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            final boolean ended = p.waitFor(60, TimeUnit.SECONDS);
            p.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            final String out = Files.readString(log);
            assertTrue("it did not end: " + out, ended);
            assertEquals(out, exit, p.exitValue());
            return out;
        } finally {
            IoUtil.delete(dir.toFile(), true);
        }
    }

    /** The child: {@code args[0]} is the part that fails, {@code args[1]} the folder. Exit 9: it stayed up. */
    public static void main(final String[] args) throws Exception {
        final EngineLifecycle lifecycle = EngineLifecycle.install("Shadow replica", System.out::println);
        final File dir = new File(args[1]);
        if ("buffer".equals(args[0])) {
            try {
                config(dir, ReplicaConfig.DEFAULT_SHADOW_BUFFER_MB);
            } catch (final IllegalArgumentException refused) {
                System.out.println(refused.getMessage());
                Runtime.getRuntime().halt(EngineLifecycle.EXIT_CONFIG);
            }
        }
        final ReplicaProcess replica = ReplicaProcess.launch(config(dir, 16), new ReplicaProcessSmokeTest.Binding(),
                ReplicaProcess.of(lifecycle), null);
        final ClusterBackupMediaDriver parts = replica.embedded();
        switch (args[0]) {
            case "archive" -> report(args[0], parts.archive().context().errorHandler());
            case "driver" -> report(args[0], parts.mediaDriver().context().errorHandler());
            case "backup" -> report(args[0], parts.clusterBackup().context().errorHandler());
            case "thread" -> {
                Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().contains("archive"))
                        .forEach(Thread::interrupt);
            }
            default -> {
                replica.close();
                Runtime.getRuntime().halt(0);
            }
        }
        // the parent's exit code comes from the lifecycle or the memory error, else this
        final long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < until && !lifecycle.stopRequested()) {
            Thread.sleep(50);
        }
        if (lifecycle.stopRequested()) {
            replica.close();
            lifecycle.finish();
        }
        Runtime.getRuntime().halt(9);
    }

    private static void report(final String part, final ErrorHandler handler) {
        new Thread(() -> handler.onError(new OutOfMemoryError("a test's")), part + "-thread").start();
    }

    private static ReplicaConfig config(final File dir, final int bufferMb) throws Exception {
        final int nodePort;
        try (ServerSocket s = new ServerSocket(0)) {
            nodePort = s.getLocalPort();
        }
        return ReplicaConfig.builder()
                .archiveDurability(new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 1L << 30))
                .clusterTime(ClusterTime.of(TimeUnit.MILLISECONDS))
                .driverClientLivenessMs(TestSettings.DRIVER_CLIENT_LIVENESS_MS)
                .driverPublicationUnblockMs(TestSettings.DRIVER_PUBLICATION_UNBLOCK_MS)
                .memberHosts(List.of("localhost"))
                .sourceType(ClusterBackup.SourceType.ANY)
                .replicaAddress("localhost")
                .portBase(27_900)
                .portStride(100)
                .driverMode(ReplicaConfig.DriverMode.EMBEDDED)
                .slot(3)
                .baseDir(new File(dir, "replica"))
                .aeronDir(new File(dir, "driver").getAbsolutePath())
                .engineId(HashChainEngine.ENGINE_ID)
                .nodePort(nodePort)
                .archiveCredentials(ArchiveCredentialsRig.PEER.archiveSupplier())
                .archiveKeys(ArchiveCredentialsRig.keys())
                .credentials(ArchiveCredentialsRig.PEER.backupSupplier())
                .shadowBufferMb(bufferMb)
                .shadowTermLength("64k")
                .archiveSegmentLength(1024 * 1024)
                .build();
    }
}
