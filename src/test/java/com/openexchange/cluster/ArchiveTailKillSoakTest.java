// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Soak (not in CI: {@code -Dkit.test.archive.killsoak=<kills>}, the contract's run is 200): a child JVM records
 * messages of random sizes into an archive prepared by {@link ArchiveBoot}, is killed with SIGKILL at a random time,
 * and the archive is prepared and booted again. Every observed tail must fall into a class the repair accepts (a
 * refusal fails the soak), Aeron must boot, and the stop must not be below the last recorded position the child
 * reported. Measures the tear model (a killed write leaves a prefix ending at a page boundary).
 */
public class ArchiveTailKillSoakTest {
    static final String KILLS = "kit.test.archive.killsoak";
    private static final Set<String> ACCEPTED =
            Set.of("EMPTY", "CLEAN", "PADDING_STRADDLE", "VALID_STRADDLE", "TORN");

    @Test
    public void everyKillTailIsAcceptedAndAeronBoots() throws Exception {
        final int kills = Integer.getInteger(KILLS, 0);
        Assume.assumeTrue("soak: set -D" + KILLS + "=<kills>", kills > 0);
        final Map<String, Integer> seen = new TreeMap<>();
        // one fresh archive per kill, deleted after it: the child records at full speed, and one directory for
        // all kills fills the disk (the recorder then stops its recording on ENOSPC)
        for (int i = 0; i < kills; i++) {
            try (ArchiveTestSupport a = new ArchiveTestSupport()) {
                a.term = 16 * 1024 * 1024;
                a.segment = 64 * 1024 * 1024;
                a.firstBoot();
                final Path out = a.root.toPath().resolve("child-" + i + ".log");
                final Process p = new ProcessBuilder(childCommand(a)).redirectErrorStream(true)
                        .redirectOutput(out.toFile()).start();
                long lastPos = -1;
                long recording = -1;
                final long killAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                        300 + ThreadLocalRandom.current().nextInt(1500));
                while (System.nanoTime() < killAt && p.isAlive()) {
                    Thread.sleep(20);
                }
                p.destroyForcibly(); // SIGKILL
                p.waitFor(30, TimeUnit.SECONDS);
                for (final String line : Files.readAllLines(out)) {
                    if (line.startsWith("POS ")) {
                        final String[] f = line.split(" ");
                        recording = Long.parseLong(f[1]);
                        lastPos = Long.parseLong(f[2]);
                    }
                }
                assertTrue("child " + i + " recorded nothing: " + Files.readString(out), recording >= 0);
                a.lines.clear();
                final ArchiveBoot.TailReport r = a.prepare();
                final String cls = r.classes().get(recording);
                if (cls == null) {
                    final ArchiveCatalogFile.Descriptor d = ArchiveCatalogFile.read(a.dir).byId(recording);
                    final List<String> childLines = Files.readAllLines(out);
                    throw new AssertionError("kill " + i + ": recording " + recording + " not selected, descriptor "
                            + d + ", free bytes " + a.dir.getUsableSpace() + ", child log tail "
                            + childLines.subList(Math.max(0, childLines.size() - 15), childLines.size()));
                }
                assertTrue("kill " + i + " class " + cls + ": " + a.lines, ACCEPTED.contains(cls));
                seen.merge(cls, 1, Integer::sum);
                assertNull(a.bootAeron());
                final long stop = a.stopOf(recording);
                assertTrue("kill " + i + ": stop " + stop + " below the last reported position " + lastPos,
                        stop >= lastPos);
            }
        }
        System.out.println("[SOAK] " + kills + " kills, classes " + seen);
        assertTrue("the kills produced no torn tail, so the repair was never exercised: " + seen,
                seen.getOrDefault("TORN", 0) > 0);
    }

    private static List<String> childCommand(final ArchiveTestSupport a) {
        final List<String> cmd = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
                "--add-opens", "java.base/java.nio=ALL-UNNAMED",
                "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
                "--add-opens", "java.base/java.util.zip=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"),
                ArchiveTailKillSoakTest.class.getName(), a.dir.getAbsolutePath(), a.bootIdFile.toString(),
                new File(a.root, "aeron-child").getAbsolutePath()));
        return cmd;
    }

    /** The child: prepare, launch, record random-sized messages, print {@code POS <recording> <position>}. */
    public static void main(final String[] args) throws Exception {
        final File dir = new File(args[0]);
        final String aeronDir = args[2];
        final Archive.Context archiveCtx = new Archive.Context().archiveDir(dir).aeronDirectoryName(aeronDir)
                .controlChannel("aeron:udp?endpoint=localhost:0").localControlChannel("aeron:ipc")
                .replicationChannel("aeron:udp?endpoint=localhost:0").recordingEventsEnabled(false)
                .threadingMode(ArchiveThreadingMode.SHARED).deleteArchiveOnStart(false)
                .segmentFileLength(64 * 1024 * 1024);
        final ArchiveBoot.TailReport boot = ArchiveBoot.prepare(archiveCtx, ArchiveRole.STAGING,
                new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 1L << 30), "soak", BuildInfo.unknown(),
                l -> { }, ArchiveBoot.Options.defaults().withBootIdFile(Path.of(args[1])));
        final ArchivingMediaDriver driver = ArchivingMediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir).threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true), archiveCtx);
        final Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir));
        final AeronArchive archive = AeronArchive.connect(new AeronArchive.Context().aeron(aeron)
                .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"));
        final ExclusivePublication pub = archive.addRecordedExclusivePublication(
                "aeron:ipc?term-length=16m", 1001);
        final CountersReader counters = aeron.countersReader();
        int counterId;
        while ((counterId = RecordingPos.findCounterIdBySession(counters, pub.sessionId(), archive.archiveId()))
                == CountersReader.NULL_COUNTER_ID) {
            Thread.sleep(1);
        }
        final long recordingId = RecordingPos.getRecordingId(counters, counterId);
        final UnsafeBuffer msg = new UnsafeBuffer(ByteBuffer.allocateDirect(8192));
        final ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < msg.capacity(); i += 8) {
            msg.putLong(i, rnd.nextLong() | 0x0101010101010101L);
        }
        long lastPrint = 0;
        while (true) {
            final int len = 1 + rnd.nextInt(rnd.nextBoolean() ? 200 : 6000);
            pub.offer(msg, 0, len);
            final long now = System.nanoTime();
            if (now - lastPrint > 5_000_000) {
                System.out.println("POS " + recordingId + " " + counters.getCounterValue(counterId));
                lastPrint = now;
            }
        }
    }
}
