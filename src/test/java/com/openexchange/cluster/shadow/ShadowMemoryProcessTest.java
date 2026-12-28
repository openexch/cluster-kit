// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.AgentExit;
import com.openexchange.cluster.EngineLifecycle;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import com.openexchange.cluster.TestSettings;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.member.MemberShadowBoot;
import com.openexchange.cluster.member.MemberShadowEngine;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A member with too little memory. The image buffer that cannot fit refuses the start. The thread that purges the log
 * and writes the images outlives an error in a step of the images; when it ends all the same, the member ends with it,
 * because a member without it fills its disk. Every case is a JVM of its own with a small memory.
 */
public class ShadowMemoryProcessTest {

    private static final int OK = 0;
    private static final String DIRECT_MB = "160";

    @Test(timeout = 120_000)
    public void aBufferAboveTheDirectMemoryRefusesTheStart() throws Exception {
        final String out = run("boot", OK);
        assertTrue(out, out.contains("SHADOW_PRODUCER_BUFFER_MB=512") && out.contains(" 160 MB"));
    }

    /** The memory went to something else after the start: no image is written, that is said, and the log is purged. */
    @Test(timeout = 120_000)
    public void aMemberWithoutTheBufferStillPurgesAndSaysSo() throws Exception {
        run("arm", OK);
    }

    @Test(timeout = 120_000)
    public void anOutOfMemoryErrorInAStepIsCountedAndTheNextOneRuns() throws Exception {
        final String out = run("step", OK);
        assertTrue(out, out.contains("[SHADOW-PRODUCER] writer armed"));
    }

    @Test(timeout = 120_000)
    public void aPrunerThatEndsEndsTheMember() throws Exception {
        final String out = run("purge", AgentExit.EXIT_ERROR);
        assertTrue(out, out.contains("FATAL (exit 4): agent snapshot-log-pruner ended by java.lang.OutOfMemoryError"));
    }

    private static String run(final String story, final int exit) throws Exception {
        final Path log = Files.createTempFile("shadow-memory-", ".log");
        try {
            final List<String> cmd = new java.util.ArrayList<>(List.of(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
                    "-XX:MaxDirectMemorySize=" + DIRECT_MB + "m"));
            cmd.addAll(java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                    .filter(a -> a.startsWith("--add-opens")).toList());
            cmd.addAll(List.of("-Dengine.shutdown.timeout.ms=" + TestSettings.SHUTDOWN_TIMEOUT_MS,
                    "-Dengine.fatal.exit.grace.ms=" + TestSettings.FATAL_EXIT_GRACE_MS,
                    "-Dtransport.external.driver.timeout.ms=" + TestSettings.DRIVER_WAIT_MS,
                    "-cp", System.getProperty("java.class.path"), ShadowMemoryProcessTest.class.getName(), story));
            final Process p = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            final boolean ended = p.waitFor(90, TimeUnit.SECONDS);
            p.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            final String out = Files.readString(log);
            assertTrue("it did not end: " + out, ended);
            assertEquals(out, exit, p.exitValue());
            return out;
        } finally {
            Files.delete(log);
        }
    }

    /** The child: {@code args[0]} is the story. */
    public static void main(final String[] args) {
        int exit = 9;
        try {
            switch (args[0]) {
                case "boot" -> boot();
                case "arm" -> arm();
                case "step" -> step();
                default -> purge();
            }
            exit = OK;
        } catch (final Throwable t) {
            t.printStackTrace();
        }
        Runtime.getRuntime().halt(exit);
    }

    private static SnapshotModeSettings.Source source(final Map<String, String> values) {
        return (env, property) -> values.get(env);
    }

    private static void boot() {
        MemberShadowBoot.settings(source(Map.of("SNAPSHOT_MODE", "shadow", "SHADOW_PRODUCER_BUFFER_MB", "64")), true);
        MemberShadowBoot.settings(source(Map.of("SNAPSHOT_MODE", "off")), true); // it takes no buffer
        MemberShadowBoot.settings(source(Map.of()), true);
        MemberShadowBoot.settings(source(Map.of("SNAPSHOT_MODE", "shadow", "SHADOW_PRODUCER", "none")), true);
        try {
            MemberShadowBoot.settings(source(Map.of("SNAPSHOT_MODE", "shadow")), true); // 512
        } catch (final IllegalArgumentException refused) {
            System.out.println(refused.getMessage());
            return;
        }
        throw new AssertionError("the start was not refused");
    }

    private static void arm() throws Exception {
        try (FloorRig rig = new FloorRig(true)) {
            final MemberShadowHousekeeping hk = housekeeping(rig, "512", () -> ShadowRig.GENESIS);
            final SnapshotLogPruner p = pruner(rig, hk);
            try {
                await(() -> polls(rig) > 3 && rig.logStart() > 0, () -> "wakes and a purge: " + p.lastError());
                await(() -> String.valueOf(p.healthProblem()).contains("SHADOW_PRODUCER_BUFFER_MB=512"),
                        () -> "the missing buffer on /health: " + p.healthProblem());
                final long from = polls(rig);
                await(() -> polls(rig) > from + 5, () -> "further wakes");
            } finally {
                PrunerSeams.stopped(p);
                hk.close();
            }
        }
    }

    private static void step() throws Exception {
        try (FloorRig rig = new FloorRig(true)) {
            final AtomicBoolean fails = new AtomicBoolean(true);
            final MemberShadowHousekeeping hk = housekeeping(rig, "16", () -> {
                if (fails.get()) {
                    throw new OutOfMemoryError("a test's");
                }
                return ShadowRig.GENESIS;
            });
            final SnapshotLogPruner p = pruner(rig, hk);
            try {
                await(() -> failures(rig) >= 3, () -> "three failed steps: " + p.lastError());
                assertTrue(p.healthProblem(), p.healthProblem().contains("OutOfMemoryError"));
                fails.set(false);
                await(() -> polls(rig) > 3 && !String.valueOf(p.healthProblem()).contains("wake hook"),
                        () -> "it to pass: " + p.healthProblem());
                assertTrue(p.healthProblem(), !String.valueOf(p.healthProblem()).contains("no images"));
            } finally {
                PrunerSeams.stopped(p);
                hk.close();
            }
        }
    }

    private static void purge() throws Exception {
        final EngineLifecycle lifecycle = EngineLifecycle.install("A member", System.out::println);
        final AgentExit exit = new AgentExit("A member", lifecycle);
        try (FloorRig rig = new FloorRig(true);
             Aeron engine = Aeron.connect(new Aeron.Context().aeronDirectoryName(rig.rig.fixture.aeronDirectoryName())
                     .errorHandler(t -> {
                         if (t instanceof Error e) {
                             exit.end(e);
                         }
                     }))) {
            final SnapshotLogPruner p = new SnapshotLogPruner(rig.clusterDir, new AeronArchive.Context().aeron(engine)
                    .ownsAeronClient(false).controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"),
                    0, () -> {
                        throw new OutOfMemoryError("a test's");
                    }).wake(() -> true);
            start(p);
            Thread.sleep(20_000);
        }
    }

    private static MemberShadowHousekeeping housekeeping(final FloorRig rig, final String bufferMb,
                                                         final LongSupplier genesis) {
        return housekeeping(rig, bufferMb, genesis, archive(rig), (request, result) -> { });
    }

    static MemberShadowHousekeeping housekeeping(final FloorRig rig, final String bufferMb, final LongSupplier genesis,
                                                 final AeronArchive.Context archive,
                                                 final ShadowWriterThread.ShadowWriteListener listener) {
        final MemberShadowEngine engine = new MemberShadowEngine() {
            @Override
            public int engineId() {
                return ShadowRig.ENGINE;
            }

            @Override
            public String name() {
                return "test";
            }

            @Override
            public ShadowSelfCheck selfCheck(final String logPrefix) {
                return (payload, length) -> true;
            }

            @Override
            public JournalTail.Memory journalTail() {
                return new JournalTail.Memory() {
                    @Override
                    public JournalTail reader(final Aeron aeron, final AeronArchive archive,
                                              final org.agrona.concurrent.NanoClock clock,
                                              final com.openexchange.cluster.journal.TailReadBudget budget) {
                        throw new IllegalStateException("no journal here");
                    }

                    @Override
                    public long replayBytes() {
                        return 0;
                    }
                };
            }
        };
        return new MemberShadowHousekeeping(engine, rig.clusterDir, archive, 0, SnapshotModeSettings.parse(source(
                Map.of("SNAPSHOT_MODE", "shadow", "SHADOW_PRODUCER_BUFFER_MB", bufferMb, "SHADOW_SCAN_PERIOD_MS", "100",
                        "SHADOW_LEADER_REMOTE_FLOOR", "false"))), new SnapshotModeCounters(), new ShadowCounters(),
                new ShadowVerdicts(), rig.hk, genesis, Throwable::printStackTrace)
                .members(1, Map.of("h0:1", 0, "h1:1", 1, "h2:1", 2)).producer(new MemberShadowHousekeeping.ProducerWiring(1, 3, listener, null, false,
                        true));
    }

    private static AeronArchive.Context archive(final FloorRig rig) {
        return new AeronArchive.Context().aeronDirectoryName(rig.rig.fixture.aeronDirectoryName())
                .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc");
    }

    private static SnapshotLogPruner pruner(final FloorRig rig, final MemberShadowHousekeeping hk) {
        return start(new SnapshotLogPruner(rig.clusterDir, archive(rig), 0,
                () -> true).wake(() -> true).onWake(hk));
    }

    private static SnapshotLogPruner start(final SnapshotLogPruner p) {
        PrunerSeams.retentionFloorGivenUp(p);
        PrunerSeams.paces(p, 50, 100).start();
        return p;
    }

    private static long polls(final FloorRig rig) {
        return rig.hk.snapshot().get("shadow_housekeeping_polls_total");
    }

    private static long failures(final FloorRig rig) {
        return rig.hk.snapshot().getOrDefault("shadow_housekeeping_failures_total", -1L);
    }

    private static void await(final BooleanSupplier done, final Supplier<String> what) throws InterruptedException {
        final long deadline = System.nanoTime() + 25_000_000_000L;
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("waited for " + what.get());
            }
            Thread.sleep(20);
        }
    }
}
