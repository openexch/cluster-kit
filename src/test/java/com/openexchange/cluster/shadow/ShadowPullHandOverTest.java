// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.shadow.ShadowCatalog.DeepResult;
import com.openexchange.cluster.shadow.ShadowEntry.State;
import com.openexchange.cluster.shadow.ShadowPuller.Counter;
import com.openexchange.cluster.shadow.ShadowPullerTest.Pair;
import io.aeron.archive.client.AeronArchive;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.openexchange.cluster.shadow.ShadowPullerTest.SMALL;
import static com.openexchange.cluster.shadow.ShadowPullerTest.await;
import static com.openexchange.cluster.shadow.ShadowRig.ENGINE;
import static com.openexchange.cluster.shadow.ShadowRig.F1;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The hand-over of a pulled copy between the puller and the housekeeping scan, which verify it on two threads: a copy
 * the scan counted is never purged as an unfinished pull, and a copy that may still be given up is no witness. The
 * puller runs pass by pass on the test's thread, so every abort happens at the stated point.
 */
public class ShadowPullHandOverTest {

    static final long BASE = 1_000;
    static final long P = 2_000;

    enum Abort { LEADER, TIMEOUT, CLOSE }

    /** A puller whose replications completed locally and which has not judged one of them yet. */
    static final class Story implements AutoCloseable {
        final Pair p = new Pair(10).members();
        final AtomicBoolean leader = new AtomicBoolean();
        final int inflight;

        /** {@code inflight} pulls: R3 and F1 at P, then R3 at a newer position. */
        Story(final int inflight) {
            this.inflight = inflight;
            p.src.write(R3, 2, ShadowKind.ALIGNED, P, SMALL, 2, "64k");
            p.m1.write(F1, 2, ShadowKind.ALIGNED, P, SMALL, 2, "64k");
            if (inflight > 2) {
                p.src.write(R3, 3, ShadowKind.ALIGNED, P + 1_000, SMALL, 3, "64k");
            }
            p.puller = p.puller(p.settings(120_000, inflight, false), GENESIS, leader::get, Set.of());
        }

        /** Every pull started, its copy stopped locally, its signals read, none judged. */
        Story copied() {
            p.puller.pass(null);
            assertEquals("pulls in flight", inflight, p.puller.inflightDestinations().size());
            await("the copies are stopped", () -> {
                call(p.puller, "pollSignals", new Class<?>[0]);
                final ShadowCatalog.Scan s = catalog().scan();
                return p.puller.inflightDestinations().values().stream().allMatch(dst -> dst >= 0
                        && s.entry(dst) != null && s.entry(dst).state().usable());
            }, 20_000);
            return this;
        }

        /** The housekeeping's own catalog: it shares the verdicts with the puller. */
        ShadowCatalog catalog() {
            return new ShadowCatalog(p.dst.aeron(), p.dst.archive(), ENGINE, 0, GENESIS, p.verdicts, 100,
                    ShadowRig.CLOCK, ShadowRig.TIMEOUT_NS, new ShadowCounters());
        }

        ShadowFloor.Evaluation floor(final ShadowFloor.Margin margin) {
            return new ShadowFloor(() -> P, () -> ShadowFloor.NewestImage.STUB, h -> true, margin,
                    ShadowFloor.AnchorRule.TWO_PRODUCERS, () -> 0L, new ShadowHousekeeping.Counters(),
                    java.util.EnumSet.noneOf(NegativeControl.class)).origins(p.puller.origins())
                    .evaluate(catalog().scan());
        }

        List<Long> destinations() {
            return new ArrayList<>(p.puller.inflightDestinations().values());
        }

        void abort(final Abort how) {
            switch (how) {
                case LEADER -> {
                    leader.set(true);
                    p.puller.pass(null);
                    assertEquals(inflight, p.get(Counter.ABORTED_LEADER_TOTAL));
                }
                case TIMEOUT -> {
                    for (final Object f : new ArrayList<>(inflightOf(p.puller).values())) {
                        call(p.puller, "timeout", new Class<?>[] {f.getClass(), String.class}, f, "test");
                    }
                }
                case CLOSE -> p.puller.close();
            }
            assertTrue(p.puller.inflightDestinations().isEmpty());
        }

        @Override
        public void close() {
            p.close();
        }
    }

    @SuppressWarnings("unchecked")
    static Map<Long, Object> inflightOf(final ShadowPuller puller) {
        try {
            final Field f = ShadowPuller.class.getDeclaredField("inflight");
            f.setAccessible(true);
            return (Map<Long, Object>)f.get(puller);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    static void call(final ShadowPuller puller, final String name, final Class<?>[] types, final Object... args) {
        try {
            final Method m = ShadowPuller.class.getDeclaredMethod(name, types);
            m.setAccessible(true);
            m.invoke(puller, args);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * The housekeeping scan verified every copy in flight; then the puller gives them all up. Whatever the floor
     * counted before is still there afterwards.
     */
    static void verifiedThenAborted(final int inflight, final ShadowFloor.Margin margin, final Abort how) {
        final String row = "inflight " + inflight + ", margin " + margin.text() + ", " + how;
        try (Story s = new Story(inflight).copied()) {
            // the older base this node holds already, for the margin
            s.p.dst.write(R3, 1, ShadowKind.ALIGNED, BASE, SMALL, 1, "64k");
            s.catalog().verifyAllComplete();
            final List<Long> copies = s.destinations();
            final ShadowFloor.Evaluation before = s.floor(margin);
            s.abort(how);
            final ShadowCatalog.Scan after = s.catalog().scan();
            final long left = copies.stream().filter(dst -> after.entry(dst) != null
                    && after.entry(dst).state() == State.VERIFIED).count();
            assertEquals(row + ": VERIFIED copies left; the floor before was " + before, inflight, left);
            assertEquals(row + ": a copy in flight witnessed", ShadowFloor.Evaluation.Kind.NO_WITNESS, before.kind());
            final ShadowFloor.Evaluation now = s.floor(margin);
            assertEquals(row + ": the kept copies count", ShadowFloor.Evaluation.Kind.FLOOR, now.kind());
            assertEquals(row, P, now.anchor().logPosition());
            assertEquals(row, margin == ShadowFloor.Margin.NONE ? P : BASE, now.floor());
            // and no later pass takes them away
            if (how != Abort.CLOSE) {
                s.leader.set(true);
                s.p.puller.pass(null);
                s.p.puller.close();
            }
            assertEquals(row, ShadowFloor.Evaluation.Kind.FLOOR, s.floor(margin).kind());
            ShadowRig.green("puller hand-over: " + row + ": " + left + " kept");
        }
    }

    @Test(timeout = 240_000)
    public void aVerifiedCopyIsKeptWhenItsPullIsGivenUpWithTwoInFlight() {
        for (final Abort how : Abort.values()) {
            for (final ShadowFloor.Margin m : ShadowFloor.Margin.values()) {
                verifiedThenAborted(2, m, how);
            }
        }
    }

    @Test(timeout = 240_000)
    public void aVerifiedCopyIsKeptWhenItsPullIsGivenUpWithThreeInFlight() {
        for (final Abort how : Abort.values()) {
            for (final ShadowFloor.Margin m : ShadowFloor.Margin.values()) {
                verifiedThenAborted(3, m, how);
            }
        }
    }

    /** Nobody verified the copies: they are purged, and were never counted. */
    @Test(timeout = 240_000)
    public void anUnverifiedCopyIsPurgedWhenItsPullIsGivenUp() {
        for (final Abort how : Abort.values()) {
            try (Story s = new Story(2).copied()) {
                final List<Long> copies = s.destinations();
                s.abort(how);
                final ShadowCatalog.Scan after = s.catalog().scan();
                copies.forEach(dst -> assertNull(how + ": rec=" + dst + " left", after.entry(dst)));
            }
        }
    }

    /** The normal end: the puller accepts both copies, and only then they count. */
    @Test(timeout = 120_000)
    public void acceptedCopiesWitnessAndOutliveALaterAbort() {
        try (Story s = new Story(2).copied()) {
            s.catalog().verifyAllComplete();
            assertEquals(ShadowFloor.Evaluation.Kind.NO_WITNESS, s.floor(ShadowFloor.Margin.NONE).kind());
            await("both accepted", () -> {
                s.p.puller.pass(null);
                return s.p.get(Counter.PULL_TOTAL) == 2;
            }, 20_000);
            assertEquals(ShadowFloor.Evaluation.Kind.FLOOR, s.floor(ShadowFloor.Margin.NONE).kind());
            s.leader.set(true);
            s.p.puller.pass(null);
            s.p.puller.close();
            assertEquals(ShadowFloor.Evaluation.Kind.FLOOR, s.floor(ShadowFloor.Margin.NONE).kind());
        }
    }

    /**
     * A replay holds a copy, so its purge is refused: until the retry succeeds no scan can verify it. A new recording
     * under the same id is not purged by that retry, and a puller that closes lets go of the copy it leaves.
     */
    @Test(timeout = 240_000)
    public void aCopyWhosePurgeIsRefusedIsNeverVerifiedBeforeItsRetry() {
        for (final String end : List.of("retry", "reused id", "close")) {
            try (Story s = new Story(2).copied()) {
                final long held = s.destinations().get(0);
                final AeronArchive archive = s.p.dst.archive();
                // nobody subscribes: the replay waits for its connection and holds the recording
                final long session = archive.startReplay(held, 0, AeronArchive.NULL_LENGTH, "aeron:ipc", 4_402);
                s.abort(Abort.LEADER);
                assertEquals("the held copy's purge is refused", 1, s.p.get(Counter.PURGE_PENDING));
                final ShadowEntry e = s.catalog().scan().entry(held);
                assertNotNull(e);
                final DeepResult r = s.catalog().verifyDeep(e);
                assertEquals(r.toString(), DeepResult.Kind.NOT_VERIFIABLE, r.kind());
                assertNull(s.p.verdicts.get(e.key()));
                switch (end) {
                    case "retry" -> {
                        stop(archive, session);
                        await("purged by the retry", () -> {
                            s.p.puller.pass(null);
                            return s.p.get(Counter.PURGE_PENDING) == 0;
                        }, 20_000);
                        assertNull(s.catalog().scan().entry(held));
                    }
                    case "reused id" -> {
                        call(s.p.puller, "newRecording", new Class<?>[] {long.class}, held);
                        stop(archive, session);
                        s.p.puller.pass(null);
                        assertEquals(0, s.p.get(Counter.PURGE_PENDING));
                        assertNotNull("the new recording was purged", s.catalog().scan().entry(held));
                        assertEquals(DeepResult.Kind.VERIFIED, s.catalog().verifyDeep(e).kind());
                    }
                    default -> {
                        s.p.puller.close();
                        stop(archive, session);
                        assertEquals(DeepResult.Kind.VERIFIED, s.catalog().verifyDeep(e).kind());
                    }
                }
            }
        }
    }

    private static void stop(final AeronArchive archive, final long session) {
        try {
            archive.stopReplay(session);
        } catch (final io.aeron.archive.client.ArchiveException ended) {
            // the replay ended on its own
        }
    }

    /** A copy that disagrees with a local one is kept and witnesses nothing, given up or judged. */
    @Test(timeout = 120_000)
    public void aConflictingCopyIsKeptAndIsNoWitness() {
        for (final boolean aborted : new boolean[] {true, false}) {
            try (Story s = new Story(2).copied()) {
                s.p.dst.write(ShadowPullerTest.F2, 1, ShadowKind.ALIGNED, P, SMALL, 77, "64k");
                final List<Long> copies = s.destinations();
                s.catalog().verifyAllComplete();
                if (aborted) {
                    // the scan's own deep read of a conflicting copy, then the abort
                    final ShadowCatalog.Scan scan = s.catalog().scan();
                    copies.forEach(dst -> s.catalog().verifyDeep(scan.entry(dst)));
                    s.abort(Abort.LEADER);
                } else {
                    await("both judged", () -> {
                        s.p.puller.pass(null);
                        return s.p.puller.conflictKept().size() == 2;
                    }, 20_000);
                    s.p.puller.close();
                }
                final ShadowCatalog.Scan after = s.catalog().scan();
                for (final long dst : copies) {
                    assertEquals(State.CONFLICT, after.entry(dst).state());
                    assertNull("a CONFLICT has an origin", s.p.puller.origins().of(after.entry(dst)));
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------------ the claim

    /** The abort during the scan's deep read: the read finishes well and stores nothing. */
    @Test
    public void aCopyGivenUpWhileItIsReadIsNotVerified() {
        final ShadowVerdicts v = new ShadowVerdicts();
        final ShadowVerdicts.Key key = new ShadowVerdicts.Key(9, 5, 0, 100, 1);
        assertTrue(v.abandon(9, 5));
        assertNull(v.put(key, ShadowVerdicts.Verdict.VERIFIED));
        assertNull(v.get(key));
        assertFalse("another archive's recording 5", v.abandoned(8, 5));
        assertEquals(ShadowVerdicts.Kind.CORRUPT, v.put(key, ShadowVerdicts.Verdict.corrupt("x")).kind());
        v.release(9, 5);
        final ShadowVerdicts.Key other = new ShadowVerdicts.Key(9, 5, 0, 200, 2);
        assertEquals(ShadowVerdicts.Verdict.VERIFIED, v.put(other, ShadowVerdicts.Verdict.VERIFIED));
        assertFalse("VERIFIED first: not given up", v.abandon(9, 5));
    }

    /** Verdict and abort at the same moment, many times: exactly one of them wins. */
    @Test(timeout = 60_000)
    public void aVerdictAndAnAbortNeverBothSucceed() throws Exception {
        final int rounds = 20_000;
        final ShadowVerdicts v = new ShadowVerdicts();
        final boolean[] verified = new boolean[rounds];
        final CyclicBarrier round = new CyclicBarrier(2);
        final Thread scan = new Thread(() -> {
            for (int i = 0; i < rounds; i++) {
                meet(round);
                verified[i] = v.put(new ShadowVerdicts.Key(1, i, 0, 10, 1), ShadowVerdicts.Verdict.VERIFIED) != null;
            }
        });
        scan.start();
        final boolean[] abandoned = new boolean[rounds];
        for (int i = 0; i < rounds; i++) {
            meet(round);
            abandoned[i] = v.abandon(1, i);
        }
        scan.join();
        for (int i = 0; i < rounds; i++) {
            assertTrue("round " + i, verified[i] ^ abandoned[i]);
        }
    }

    private static void meet(final CyclicBarrier b) {
        try {
            b.await();
        } catch (final Exception e) {
            throw new AssertionError(e);
        }
    }
}
