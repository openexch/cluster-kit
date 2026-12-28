// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.ConsensusReadiness.LeaderCheckpoint;
import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.member.ArmedWriter;
import com.openexchange.cluster.member.FullImageFallback;
import com.openexchange.cluster.member.GaugeValues;
import com.openexchange.cluster.member.MemberShadowFaults;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.MemberShadowProducer;
import com.openexchange.cluster.member.SnapshotMode;
import io.aeron.archive.Archive;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.codecs.CloseReason;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * What a follower does with its image while the log grows fast. The two other members of this rig never answer, so to
 * the producer a member is away all the time. Nothing is known about the size of the state before the first image: it
 * counts as the 16 MB buffer, 84 ms at the assumed speed.
 */
public class ImagesAtAHighRateTest {

    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final int IMAGE = 12_000_000; // 60 ms at the assumed speed
    private static final String SKIPPED = "skipped:window_budget";

    /** Encodes {@link #IMAGE} bytes in a little more than 55 ms, unless a test says otherwise. */
    private static final class Engine implements ShadowEngine {
        private int bytes = IMAGE;
        private long encodeMs = 55;

        private void encodes(final int size, final long ms) {
            bytes = size;
            encodeMs = ms;
        }

        @Override
        public int engineId() {
            return ShadowRig.ENGINE;
        }

        @Override
        public void genesis() {
        }

        @Override
        public void restore(final DirectBuffer image, final int length) {
        }

        @Override
        public int serialize(final MutableDirectBuffer dst) {
            final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(encodeMs);
            dst.setMemory(0, bytes, (byte)7);
            while (System.nanoTime() < end) {
                Thread.onSpinWait();
            }
            return bytes;
        }

        @Override
        public void onSessionOpen(final long id, final long position, final long time, final byte[] principal) {
        }

        @Override
        public void onSessionClose(final long id, final long position, final long time, final CloseReason reason) {
        }

        @Override
        public boolean onSessionMessage(final long id, final long position, final long time, final DirectBuffer buffer,
                                        final int offset, final int length) {
            return true;
        }

        @Override
        public int onTimerEvent(final long correlationId, final long position, final long time) {
            return 0;
        }

        @Override
        public void onNewLeadershipTermEvent(final long term, final long position, final long time, final TimeUnit unit,
                                             final int appVersion) {
        }
    }

    private interface Steps {
        void run(Follower follower) throws Exception;
    }

    /** A follower at member 0's term; member 1 is the one that is designated. */
    private record Follower(int id, MemberShadowProducer producer, MemberShadowHousekeeping hk, Engine engine) {

        String snapshot(final long position, final long encodedInNs) throws InterruptedException {
            final String answer = producer.onClusterAction(position, true, false, id, 1_000 + position, 1, encodedInNs,
                    engine, ShadowRig.ID);
            await("the write", () -> ArmedWriter.isIdle(hk));
            return answer;
        }

        long gauge(final String name) {
            return GaugeValues.of(producer).value(name);
        }
    }

    private static void await(final String what, final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + 30 * SECOND;
        while (!done.getAsBoolean()) {
            assertTrue("waited for " + what, System.nanoTime() < deadline);
            Thread.sleep(20);
        }
    }

    /** An archive id of its own for each follower: one process has one purge owner per id. */
    private static FloorRig rig(final int id) {
        final String before = System.getProperty(Archive.Configuration.ARCHIVE_ID_PROP_NAME);
        System.setProperty(Archive.Configuration.ARCHIVE_ID_PROP_NAME, String.valueOf(100 + id));
        try {
            return new FloorRig();
        } finally {
            if (before == null) {
                System.clearProperty(Archive.Configuration.ARCHIVE_ID_PROP_NAME);
            } else {
                System.setProperty(Archive.Configuration.ARCHIVE_ID_PROP_NAME, before);
            }
        }
    }

    private static void follower(final String mode, final long windowBytes, final Steps steps) throws Exception {
        follower(mode, windowBytes, 1, steps);
    }

    /** @param windowBytes the log window, at 10 MB of log per second */
    private static void follower(final String mode, final long windowBytes, final int id, final Steps steps)
            throws Exception {
        try (FloorRig rig = rig(id)) {
            final AeronArchive.Context archive = new AeronArchive.Context()
                    .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc");
            final AtomicReference<MemberShadowProducer> written = new AtomicReference<>();
            final MemberShadowHousekeeping hk = ShadowMemoryProcessTest.housekeeping(rig, "16", () -> ShadowRig.GENESIS,
                    archive.clone(), (request, result) -> written.get().onWriteResult(request, result));
            final SnapshotLogPruner pruner = new SnapshotLogPruner(rig.clusterDir, archive,
                    0, () -> true).wake(() -> true).onWake(hk);
            PrunerSeams.retentionFloorGivenUp(pruner);
            PrunerSeams.paces(pruner, 50, 100).start();
            try {
                await("the writer", () -> ArmedWriter.isArmed(hk));
                final MemberShadowFaults disk = new MemberShadowFaults() {
                    @Override
                    public int diskUsedPct(final int measured) {
                        return 10;
                    }
                };
                final MemberShadowProducer p = new MemberShadowProducer(new MemberShadowProducer.Host(
                        SnapshotMode.SHADOW,
                        ShadowProducerSettings.parse(Map.of("SHADOW_PRODUCER", mode, "SHADOW_PRODUCER_RATE_WINDOW_MS",
                                "120000")::get),
                        new NodeReadiness(), () -> true, () -> null, () -> new LeaderCheckpoint(5, 0, 1_000, 0, 0),
                        () -> false, () -> 5L, () -> 0L, () -> false, () -> hk, () -> disk, 60_000));
                written.set(p);
                p.members("0,a:1,a:2,a:3,a:4,a:5|1,b:1,b:2,b:3,b:4,b:5|2,c:1,c:2,c:3,c:4,c:5|");
                p.receiverWindow(windowBytes);
                final long now = System.nanoTime();
                for (int i = 0; i <= 5; i++) {
                    p.onBackgroundWork(now - (5 - i) * SECOND, i * 10_000_000L, id);
                }
                steps.run(new Follower(id, p, hk, new Engine()));
            } finally {
                PrunerSeams.stopped(pruner);
                hk.close();
            }
        }
    }

    /** 84 % of the window before the first image, then 55 to 60 %: every third one, although a member is away. */
    @Test(timeout = 120_000)
    public void belowTheWindowTheThirdIsTakenWhoeverIsAway() throws Exception {
        follower("designated-follower", 1_000_000, f -> {
            for (int round = 0; round < 3; round++) {
                final long at = 1_024 + round * 3_072L;
                assertEquals("round " + round, SKIPPED, f.snapshot(at, 0));
                assertEquals("round " + round, SKIPPED, f.snapshot(at + 1_024, 0));
                assertEquals("round " + round, "aligned", f.snapshot(at + 2_048, 0));
            }
        });
    }

    /** 150 % of the window: as long as a member is away none is taken before the disk fills. */
    @Test(timeout = 120_000)
    public void aboveTheWindowItWaitsForTheMemberThatIsAway() throws Exception {
        follower("designated-follower", 550_000, f -> {
            for (int i = 1; i <= 6; i++) {
                assertEquals(SKIPPED, f.snapshot(i * 1_024L, 0));
            }
        });
    }

    /** Beside a full snapshot the bytes are at hand and the follower stood still for them already. */
    @Test(timeout = 120_000)
    public void aCopyBesideAFullSnapshotIsAlwaysTakenAndTeachesTheEncodingTime() throws Exception {
        follower("every-follower", 100_000, f -> { // 840 % of the window
            assertEquals(SKIPPED, f.snapshot(1_024, 0));
            assertEquals("a copy", "aligned", f.snapshot(2_048, TimeUnit.MILLISECONDS.toNanos(4)));
            assertEquals("the size is known now", IMAGE, f.gauge("shadow_producer_serialize_bytes_last"));
            assertEquals("4 ms are 40 % of the window", "aligned", f.snapshot(3_072, 0));
        });
    }

    /** An encoding above the window: each copy is taken all the same, each image of a stub is not. */
    @Test(timeout = 120_000)
    public void aCopyOfASlowEncodingIsTakenEveryTime() throws Exception {
        follower("every-follower", 100_000, f -> {
            for (int i = 0; i < 3; i++) {
                assertEquals("copy " + i, "aligned", f.snapshot(1_024 + i * 1_024L, SECOND));
            }
            assertEquals(SKIPPED, f.snapshot(9_216, 0));
        });
    }

    // ------------------------------------------------------------------------------------------------ every follower

    /** Two followers with an archive each, at 5 MB of window: half a second of the log. */
    private interface TwoSteps {
        void run(Follower one, Follower two) throws Exception;
    }

    private static void twoFollowers(final TwoSteps steps) throws Exception {
        follower("every-follower", 5_000_000, 1, one -> follower("every-follower", 5_000_000, 2,
                two -> steps.run(one, two)));
    }

    /**
     * A member that asks the fallback before each snapshot, as an engine does. A pair counts as known at the next
     * snapshot when both followers took the same position; the pull and the read back are not part of this test.
     */
    private static final class Member {
        private final Follower follower;
        private final long encodedInNs;
        private long pair = -1;
        private final FullImageFallback fallback;

        private Member(final Follower follower, final long encodeMs) {
            this.follower = follower;
            this.encodedInNs = TimeUnit.MILLISECONDS.toNanos(encodeMs);
            this.fallback = new FullImageFallback("test", follower.id(),
                    () -> new FullImageFallback.Witnessed(pair, false, List.of()), System::currentTimeMillis);
            fallback.startedFrom(FullImageFallback.Start.NOTHING);
        }

        /** f: full with a copy, F: full without one, s: a stub with an image, -: a stub alone. */
        private char snapshot(final long position) throws Exception {
            final boolean full = fallback.onSnapshot(position, false);
            final boolean taken = "aligned".equals(follower.snapshot(position, full ? encodedInNs : 0));
            return full ? taken ? 'f' : 'F' : taken ? 's' : '-';
        }
    }

    /** What both wrote at each of {@code snapshots} snapshots, first {@code one}'s letters, then {@code two}'s. */
    private static List<String> together(final Member one, final Member two, final int snapshots) throws Exception {
        final StringBuilder a = new StringBuilder();
        final StringBuilder b = new StringBuilder();
        for (int i = 1; i <= snapshots; i++) {
            final char x = one.snapshot(i * 1_024L);
            final char y = two.snapshot(i * 1_024L);
            a.append(x);
            b.append(y);
            if ("sf".indexOf(x) >= 0 && "sf".indexOf(y) >= 0) {
                one.pair = i * 1_024L;
                two.pair = one.pair;
            }
        }
        return List.of(a.toString(), b.toString());
    }

    /** An image that fits makes nobody wait: there is nothing to put off. */
    @Test(timeout = 120_000)
    public void everyFollowerTakesEachImageThatFitsSoEachSnapshotHasAPair() throws Exception {
        twoFollowers((one, two) -> {
            one.engine().encodes(1_000, 300); // 60 %
            two.engine().encodes(1_000, 300);
            assertEquals(List.of("ssssss", "ssssss"), together(new Member(one, 300), new Member(two, 300), 6));
        });
    }

    /**
     * 95 %: once measured, no image of a stub is taken. After three without a pair come the full ones, and the way back
     * is the fallback's: two pairs, then four.
     */
    @Test(timeout = 120_000)
    public void everyFollowerAboveTheWindowLeavesItToTheFullSnapshots() throws Exception {
        twoFollowers((one, two) -> {
            one.engine().encodes(1_000, 475);
            two.engine().encodes(1_000, 475);
            final String expected = "s---ff---ffff---";
            assertEquals(List.of(expected, expected), together(new Member(one, 475), new Member(two, 475), 16));
        });
    }

    /** One slow encoding never ends the images: a full snapshot measures again. */
    @Test(timeout = 120_000)
    public void aSlowEncodingEndsWithTheNextFullSnapshot() throws Exception {
        follower("every-follower", 5_000_000, f -> {
            f.engine().encodes(1_000, 475);
            final Member alone = new Member(f, 100);
            final StringBuilder seen = new StringBuilder();
            for (int i = 1; i <= 9; i++) {
                final char c = alone.snapshot(i * 1_024L);
                seen.append(c);
                f.engine().encodes(1_000, 100);
                if (c != '-') {
                    alone.pair = i * 1_024L; // the other follower takes all of them
                }
            }
            assertEquals("s---ffsss", seen.toString());
        });
    }

    /** A follower that comes back knows neither size nor time; the other one has written since long before. */
    @Test(timeout = 120_000)
    public void aFollowerThatStartsLaterFormsAPairAtItsFirstSnapshot() throws Exception {
        twoFollowers((one, two) -> {
            one.engine().encodes(1_000, 300);
            two.engine().encodes(1_000, 300);
            for (int i = 1; i <= 3; i++) {
                assertEquals("alone " + i, "aligned", one.snapshot(i * 1_024L, 0));
            }
            for (int i = 4; i <= 7; i++) {
                assertEquals("ahead " + i, "aligned", one.snapshot(i * 1_024L, 0));
                assertEquals("started " + i, "aligned", two.snapshot(i * 1_024L, 0));
            }
        });
    }

    /** Without the full snapshots nothing bounds the log in this mode: it is said at the first snapshot, once. */
    @Test(timeout = 120_000)
    public void everyFollowerWithoutTheFallbackIsReported() throws Exception {
        follower("every-follower", 5_000_000, f -> {
            f.engine().encodes(1_000, 0);
            final PrintStream before = System.err;
            final ByteArrayOutputStream err = new ByteArrayOutputStream();
            System.setErr(new PrintStream(err, true));
            try {
                f.snapshot(1_024, 0);
                f.snapshot(2_048, 0);
            } finally {
                System.setErr(before);
            }
            assertEquals("said once: " + err, 2, err.toString().split("without FullImageFallback", -1).length);
            assertEquals(1, f.gauge("shadow_producer_fallback_missing"));
            f.hk().fullImageFallback();
            assertEquals(0, f.gauge("shadow_producer_fallback_missing"));
        });
        follower("designated-follower", 5_000_000,
                f -> assertEquals(0, f.gauge("shadow_producer_fallback_missing")));
    }
}
