// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.journal.TailReadBudget;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.member.MemberShadowEngine;
import com.openexchange.cluster.member.MemberShadowFaults;
import com.openexchange.cluster.member.RestorableEngine;
import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.member.ShadowRestore.Path;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.NanoClock;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static com.openexchange.cluster.shadow.FloorRig.DURABLE;
import static com.openexchange.cluster.shadow.FloorRig.P_1;
import static com.openexchange.cluster.shadow.FloorRig.P_2;
import static com.openexchange.cluster.shadow.FloorRig.P_A;
import static com.openexchange.cluster.shadow.FloorRig.P_CM;
import static com.openexchange.cluster.shadow.FloorRig.SAFE_SEQ;
import static com.openexchange.cluster.shadow.ShadowRig.ENGINE;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Every path of a restore shows the engine the state it loaded, once and before the log behind it is replayed, and what
 * the engine throws there leaves the restore as it is: a journal record the state counts and this member does not hold
 * must stop the member with the engine's own words and exit.
 */
public class RestoreAsksTheJournalsTest {

    /** The engine's own error, as a member that lacks journal records throws it. */
    private static final class RecordsMissing extends RuntimeException {
        private static final long serialVersionUID = 1L;

        RecordsMissing(final String message) {
            super(message);
        }
    }

    /** An engine that holds whatever image it was given, over a journal that ends at {@link FloorRig#DURABLE}. */
    static final class Engine implements RestorableEngine, ShadowEngine, MemberShadowEngine {
        final List<String> calls = new ArrayList<>();
        final List<LoadedState> loaded = new ArrayList<>();
        RuntimeException missing;
        Function<Candidate, RuntimeException> refuses = c -> null;
        /** Candidates above this position hold records the journals lack. */
        long journalsEndAt = Long.MAX_VALUE;
        Runnable onMessage = () -> { };
        boolean secondJournalBehind;
        long journalSeq;

        @Override
        public int engineId() {
            return ENGINE;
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
                public JournalTail reader(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                                          final TailReadBudget budget) {
                    return new JournalTail() {
                        @Override
                        public Result read(final long timeoutNs) {
                            return new Known(DURABLE, 1, 0);
                        }

                        @Override
                        public int answered() {
                            return 1;
                        }
                    };
                }

                @Override
                public long replayBytes() {
                    return 0;
                }
            };
        }

        @Override
        public ShadowEngine applier() {
            return this;
        }

        @Override
        public ShadowIdentitySource identity() {
            return new ShadowRig.Id(GENESIS, true, journalSeq, 7);
        }

        @Override
        public MemberCompat compat() {
            return MemberCompat.of(1, 0);
        }

        @Override
        public void stampLogPosition(final long logPosition) {
            calls.add("at " + logPosition);
        }

        @Override
        public boolean failed() {
            return false;
        }

        @Override
        public String postRestoreWitness(final ShadowHeader header) {
            return null;
        }

        @Override
        public String describeState() {
            return "";
        }

        @Override
        public boolean namesItsOwnHalt(final RuntimeException failure) {
            return false;
        }

        @Override
        public DroppedEvents dropEvents() {
            calls.add("tail");
            return new DroppedEvents() {
                @Override
                public long events() {
                    return 0;
                }

                @Override
                public long bytes() {
                    return 0;
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public boolean skipSafe(final Aeron aeron, final AeronArchive archive, final long genesisId,
                                final DirectBuffer image, final int length, final long shadowPosition) {
            return !secondJournalBehind;
        }

        @Override
        public RuntimeException refusesState(final Candidate state) {
            calls.add("candidate " + state.path() + (state.loaded() ? "" : " by its header"));
            return refuses.apply(state);
        }

        @Override
        public boolean journalsEndBelow(final Candidate state,
                                        final java.util.function.Supplier<JournalTail.Result> journalTail) {
            assertTrue(state.loaded());
            assertEquals(new JournalTail.Known(DURABLE, 1, 0), journalTail.get());
            return state.header().logPosition() > journalsEndAt;
        }

        @Override
        public void stateLoaded(final LoadedState state) {
            calls.add("loaded " + state.path());
            loaded.add(state);
            assertEquals(GENESIS, state.genesisId());
            assertNotNull(state.archive());
            assertEquals("the restore's own read of the journal", new JournalTail.Known(DURABLE, 1, 0),
                    state.journalTail().get());
            if (missing != null) {
                throw missing;
            }
        }

        @Override
        public void genesis() {
            calls.add("genesis");
        }

        @Override
        public void restore(final DirectBuffer image, final int length) {
            journalSeq = SAFE_SEQ;
            calls.add("restore");
        }

        @Override
        public int serialize(final MutableDirectBuffer dst) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void onSessionOpen(final long clusterSessionId, final long logPosition, final long timestamp,
                                  final byte[] encodedPrincipal) {
        }

        @Override
        public void onSessionClose(final long clusterSessionId, final long logPosition, final long timestamp,
                                   final io.aeron.cluster.codecs.CloseReason closeReason) {
        }

        @Override
        public boolean onSessionMessage(final long clusterSessionId, final long logPosition, final long timestamp,
                                        final DirectBuffer buffer, final int offset, final int length) {
            onMessage.run();
            return true;
        }

        @Override
        public int onTimerEvent(final long correlationId, final long logPosition, final long timestamp) {
            return 0;
        }

        @Override
        public void onNewLeadershipTermEvent(final long leadershipTermId, final long logPosition, final long timestamp,
                                             final java.util.concurrent.TimeUnit timeUnit, final int appVersion) {
        }
    }

    static final class Rig implements AutoCloseable {
        final FloorRig rig = new FloorRig();
        final Engine engine = new Engine();
        final SnapshotModeCounters counters = new SnapshotModeCounters();

        /** An image of the log's one term at each position. */
        Rig images(final long... positions) {
            for (final long p : positions) {
                imageOf(p, SAFE_SEQ);
            }
            return this;
        }

        void imageOf(final long p, final long journalSeq) {
            image(ShadowRig.R3, p, journalSeq, FloorRig.payload(p));
        }

        void image(final ShadowProducer by, final long p, final long journalSeq, final byte[] payload) {
            rig.rig.raw(ShadowRig.sealed(new ShadowHeader(ENGINE, 0, ShadowKind.ALIGNED.code(), by.kind().code(),
                    by.producerId(), p, GENESIS, p, 0, 0, 1_000 + p, 1, journalSeq, 0, 0, ShadowRig.CHUNK, 7),
                    payload), payload, ShadowRig.Raw.COMPLETE);
        }

        /** Without the start of the log a restore needs an image. */
        Rig cutLog() {
            rig.purgeBelow(P_2);
            assertTrue("log start " + rig.logStart(), rig.logStart() > P_1);
            return this;
        }

        ShadowRestore.Outcome restore() {
            return new ShadowRestore(new ShadowRestore.Inputs(rig.clusterDir, new AeronArchive.Context()
                    .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc"), 0, P_CM), engine, engine,
                    SnapshotModeSettings.with(java.util.Map.of(SnapshotModeSettings.Key.SNAPSHOT_MODE, "shadow")), counters,
                    rig.rig.counters, new ShadowVerdicts(), MemberShadowFaults.NONE, term -> { },
                    text -> { }, ShadowRestore.StartupPull.disabled())
                    .run(new ShadowStub(ENGINE, 0, GENESIS, 0, P_CM, -1, -1));
        }

        /** The restore stops at the engine's error, which nothing wraps. */
        void stops() {
            engine.missing = new RecordsMissing("101 to 150");
            assertSame(engine.missing, assertThrows(RuntimeException.class, this::restore));
        }

        @Override
        public void close() {
            rig.close();
        }
    }

    @Test(timeout = 120_000)
    public void anImageAtTheSnapshot() {
        try (Rig r = new Rig().images(P_CM)) {
            r.stops();
            assertEquals(List.of("candidate EQUAL", "restore", "at " + P_CM, "loaded EQUAL"), r.engine.calls);
        }
        try (Rig r = new Rig().images(P_CM)) {
            assertEquals(Path.EQUAL, r.restore().path());
            assertEquals(1, r.engine.loaded.size());
        }
    }

    @Test(timeout = 120_000)
    public void anOrdinarySkip() {
        try (Rig r = new Rig().images(P_A)) {
            r.stops();
            assertEquals(List.of("candidate SKIP", "restore", "at " + P_A, "loaded SKIP"), r.engine.calls);
        }
        try (Rig r = new Rig().images(P_A)) {
            assertEquals(Path.SKIP, r.restore().path());
            assertEquals(1, r.engine.loaded.size());
            assertEquals(false, r.engine.loaded.get(0).overSecondJournal());
        }
    }

    @Test(timeout = 120_000)
    public void aSkipOverTheSecondJournal() {
        try (Rig r = new Rig().images(P_A).cutLog()) {
            r.engine.secondJournalBehind = true;
            assertEquals(Path.SKIP, r.restore().path());
            assertEquals(1, r.engine.loaded.size());
            assertEquals(true, r.engine.loaded.get(0).overSecondJournal());
        }
    }

    @Test(timeout = 120_000)
    public void anOlderImageBeforeTheLogBehindIt() {
        try (Rig r = new Rig().images(P_1)) {
            r.stops();
            assertEquals(List.of("restore", "at " + P_1, "loaded TAIL"), r.engine.calls);
        }
    }

    @Test(timeout = 120_000)
    public void theWholeLog() {
        try (Rig r = new Rig()) {
            r.stops();
            assertEquals(List.of("genesis", "at 0", "loaded VIRTUAL_GENESIS"), r.engine.calls);
        }
    }

    /** The journals do not go with a newer image: an older one and the log are taken, and only without them it stops. */
    @Test(timeout = 120_000)
    public void aRefusedSkipGivesWayToAnOlderImage() {
        final RuntimeException refusal = new RecordsMissing("records of another history");
        try (Rig r = new Rig().images(P_1, P_A)) {
            r.engine.refuses = c -> refusal;
            r.stops();
            assertEquals(List.of("candidate SKIP", "restore", "at " + P_1, "loaded TAIL"), r.engine.calls);
            assertEquals(1, r.counters.get(SnapshotModeCounters.C.SKIP_REFUSED_BY_JOURNALS_TOTAL));
        }
        try (Rig r = new Rig().images(P_A).cutLog()) {
            r.engine.refuses = c -> refusal;
            assertSame(refusal, assertThrows(RuntimeException.class, r::restore));
            assertEquals("the engine is untouched", List.of("candidate SKIP"), r.engine.calls);
        }
        try (Rig r = new Rig().cutLog()) {
            r.imageOf(P_A, FloorRig.UNSAFE_SEQ); // the first journal is behind: judged by its header alone
            r.engine.refuses = c -> refusal;
            assertSame(refusal, assertThrows(RuntimeException.class, r::restore));
            assertEquals(List.of("candidate SKIP by its header"), r.engine.calls);
        }
    }

    /** What the restore put into the engine first; the rig's log has no cluster entries, so every replay of it fails. */
    private static String startsFrom(final Rig r) {
        try {
            r.restore();
        } catch (final ShadowRestore.Halt replayFails) {
            assertTrue(replayFails.getMessage(), replayFails.getMessage().contains("tail"));
        }
        return r.engine.loaded.get(0).path() + r.engine.calls.stream().filter(c -> c.startsWith("at ")).findFirst()
                .orElseThrow().substring(2);
    }

    /** A replay that was cut off left journals that end below the image: it is taken again, from as far back as needed. */
    @Test(timeout = 120_000)
    public void anImageTheJournalsEndBelowIsLeftForAReplay() {
        try (Rig r = new Rig().images(P_1, P_2, P_CM, P_A)) {
            r.engine.journalsEndAt = P_1;
            assertEquals("TAIL " + P_1, startsFrom(r));
        }
        try (Rig r = new Rig().images(P_1, P_CM)) {
            r.engine.journalsEndAt = P_1 - 1;
            assertEquals("VIRTUAL_GENESIS 0", startsFrom(r));
        }
        try (Rig r = new Rig().images(P_CM)) {
            r.engine.journalsEndAt = P_CM;
            assertEquals("EQUAL " + P_CM, startsFrom(r));
        }
    }

    /** Without such a replay the newest image is taken as ever, and the engine has the word. */
    @Test(timeout = 120_000)
    public void withoutAReplayTheEngineDecidesAboutTheImage() {
        try (Rig r = new Rig().images(P_CM).cutLog()) {
            r.engine.journalsEndAt = 0;
            r.stops();
            assertEquals(List.of("candidate EQUAL", "restore", "at " + P_CM, "loaded EQUAL"), r.engine.calls);
        }
        try (Rig r = new Rig().images(600_000, 700_000).cutLog()) {
            r.engine.journalsEndAt = 0;
            r.stops();
            assertEquals(List.of("restore", "at 700000", "loaded TAIL"), r.engine.calls);
        }
    }

    @Test(timeout = 120_000)
    public void aRefusedImageAtTheSnapshotStopsBeforeTheEngine() {
        final RuntimeException refusal = new RecordsMissing("records of another history");
        try (Rig r = new Rig().images(P_1, P_CM)) {
            r.engine.refuses = c -> refusal;
            assertSame(refusal, assertThrows(RuntimeException.class, r::restore));
            assertEquals(List.of("candidate EQUAL"), r.engine.calls);
        }
    }

    private static Rig laterTermAt(final long base, final Rig r) {
        try {
            java.nio.file.Files.writeString(r.rig.clusterDir.toPath().resolve("dropped-entries.mark"),
                    "dropped/1 term=0 applied=" + FloorRig.LOG_BYTES + " later_term=99 base=" + base + "\n");
        } catch (final java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return r;
    }

    /** A later term that begins below an image refuses it, whoever computed it; one that begins at its end does not. */
    @Test(timeout = 120_000)
    public void anImageOfDroppedEntriesIsNeitherEqualNorSkipNorTail() {
        try (Rig r = new Rig().images(FloorRig.P_B, P_A).cutLog()) {
            assertEquals("SKIP " + P_A, startsFrom(r));
        }
        try (Rig r = laterTermAt(FloorRig.P_B, new Rig().images(FloorRig.P_B, P_A).cutLog())) {
            assertEquals("SKIP " + FloorRig.P_B, startsFrom(r));
        }
        try (Rig r = laterTermAt(P_2, new Rig().images(P_2, P_CM, P_A))) {
            assertEquals("TAIL " + P_2, startsFrom(r));
        }
        try (Rig r = laterTermAt(P_1, new Rig().images(P_1, P_2))) {
            assertEquals("TAIL " + P_1, startsFrom(r));
        }
    }

    /** What is left for a replay is taken in the end when there is none: never an image of dropped entries. */
    @Test(timeout = 120_000)
    public void anImageOfDroppedEntriesIsNotLeftForAReplay() {
        try (Rig r = laterTermAt(P_CM - 1, new Rig().images(P_CM).cutLog())) {
            r.engine.journalsEndAt = 0;
            final ShadowRestore.Halt halt = assertThrows(ShadowRestore.Halt.class, r::restore);
            assertTrue(halt.getMessage(), halt.getMessage().contains("no restore path"));
            assertEquals("the engine is untouched", List.of(), r.engine.calls);
        }
        try (Rig r = laterTermAt(600_000, new Rig().images(600_000, 700_000).cutLog())) {
            r.engine.journalsEndAt = 0;
            r.stops();
            assertEquals(List.of("restore", "at 600000", "loaded TAIL"), r.engine.calls);
        }
    }
}
