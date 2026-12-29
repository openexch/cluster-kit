// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ElectionState;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A member whose catch-up attempts keep failing, or that does not join the leader's log, reads both positions; below
 * the leader's log start it exits 78 with one CRITICAL line naming them and the repair, otherwise it says what it
 * found and keeps trying. Driven by a fake election-state supplier, a fake probe and an explicit clock.
 */
public class CatchupWatchdogTest {

    private static final long LIMIT = 3;
    private static final long WAIT_MS = 10_000;
    private static final long WAIT_NS = TimeUnit.MILLISECONDS.toNanos(WAIT_MS);

    private final List<Integer> halts = new CopyOnWriteArrayList<>();
    private final List<String> logs = new CopyOnWriteArrayList<>();
    private final AtomicLong state = new AtomicLong(ElectionState.CANVASS.code());
    private final AtomicLong elections = new AtomicLong(1);
    private final AtomicInteger diagnoses = new AtomicInteger();
    private final AtomicInteger refusalsSeen = new AtomicInteger();
    private final AtomicInteger closes = new AtomicInteger();
    private final AtomicInteger joins = new AtomicInteger();
    private volatile CatchupWatchdog.Diagnosis answer = new CatchupWatchdog.Diagnosis(3_105_056, 2, TERM, 3_145_728, null);
    private long now;
    private static final long TERM = 4;

    private final CatchupWatchdog.Probe probe = new CatchupWatchdog.Probe() {
        @Override
        public void onRefusal() {
            refusalsSeen.incrementAndGet();
        }

        @Override
        public void poll() {
        }

        @Override
        public CatchupWatchdog.Diagnosis diagnose() {
            diagnoses.incrementAndGet();
            return answer;
        }

        @Override
        public void onJoined() {
            joins.incrementAndGet();
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    };

    private EngineLifecycle lifecycle() {
        return TestSettings.member("test-node", logs::add, halts::add, 1_000, 50);
    }

    private CatchupWatchdog watchdog(final EngineLifecycle lf) {
        return new CatchupWatchdog(lf, 1, state::get, elections::get, LIMIT, WAIT_MS, probe);
    }

    /** A failed attempt that is a sign, and the readings that follow it. */
    private boolean confirmed(final CatchupWatchdog w) {
        boolean tripped = failedAttempt(w);
        for (int i = 1; i < LIMIT; i++) {
            assertFalse("fewer readings than the limit end nothing", tripped);
            now += TimeUnit.MILLISECONDS.toNanos(CatchupWatchdog.CONFIRM_INTERVAL_MS);
            tripped = w.poll(now);
        }
        return tripped;
    }

    /** One failed attempt as Aeron runs it: catch-up init, await, then a new election back in canvass. */
    private boolean failedAttempt(final CatchupWatchdog w) {
        state.set(ElectionState.FOLLOWER_REPLAY.code());
        boolean tripped = w.poll(now += 1_000_000);
        state.set(ElectionState.FOLLOWER_CATCHUP_INIT.code());
        tripped |= w.poll(now += 1_000_000);
        state.set(ElectionState.FOLLOWER_CATCHUP_AWAIT.code());
        tripped |= w.poll(now += 1_000_000);
        elections.incrementAndGet();
        state.set(ElectionState.CANVASS.code());
        tripped |= w.poll(now += 1_000_000);
        return tripped;
    }

    @Test
    public void belowTheLeadersLogStartItExitsNamingBothPositions() {
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        assertFalse(failedAttempt(w));
        assertFalse(failedAttempt(w));
        assertEquals(2, w.refusals());
        assertEquals("no read before the limit", 0, diagnoses.get());
        assertFalse(lf.stopRequested());
        assertTrue(confirmed(w));
        assertTrue(w.tripped());
        assertEquals(3, diagnoses.get());
        assertEquals(3, refusalsSeen.get());
        assertEquals(EngineLifecycle.Cause.FATAL, lf.cause());
        final List<String> critical = logs.stream().filter(l -> l.contains("CRITICAL")).toList();
        assertEquals(logs.toString(), 1, critical.size());
        assertTrue(critical.get(0), critical.get(0).contains("3 catch-up attempt(s) in a row failed")
                && critical.get(0).contains("this member's log position 3105056 is below the log start position"
                + " 3145728 of the leader (member 2)")
                && critical.get(0).contains("ENGINE_CATCHUP_REFUSALS 3")
                && critical.get(0).contains("ENGINE_CATCHUP_REFUSAL_WAIT_MS 10000 ms")
                && critical.get(0).contains("member 1 needs repair")
                && critical.get(0).contains("reason=NEEDS_REPAIR_BELOW_LEADER_LOG_START step=reseed this member")
                && critical.get(0).contains("exiting 78"));
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("test-node FATAL (exit 78):"
                + " NEEDS_REPAIR_BELOW_LEADER_LOG_START: member 1 needs repair, it cannot catch up: its"
                + " log position 3105056 is below the leader's log start position 3145728 (leader member 2)")));
        assertFalse("trips once", failedAttempt(w));
        lf.awaitStop();
        lf.finish();
        assertEquals(List.of(78), halts);
    }

    @Test
    public void theProbeIsToldOnlyThatTheMemberJoined() {
        final CatchupWatchdog w = watchdog(lifecycle());
        assertFalse(failedAttempt(w));
        assertEquals("not while it fails", 0, joins.get());
        state.set(ElectionState.CLOSED.code());
        assertFalse(w.poll(now += 1_000_000));
        assertEquals(1, joins.get());
        assertFalse(failedAttempt(w));
        assertEquals("the next failure starts it again", 2, refusalsSeen.get());
        assertEquals(1, joins.get());
    }

    /**
     * The member cut its own log after a host restart (the loss flag is pending): the cut range is what it misses,
     * a restart cannot bring it back, so the exit is 78 with the named reason and the cut in the line.
     */
    @Test
    public void belowTheLeadersLogStartAfterAHostRestartCutItExits78NamingTheCut() throws Exception {
        final java.io.File dir = java.nio.file.Files.createTempDirectory("catchup-loss-").toFile();
        try {
            ArchiveLossAck.raise(dir, "recording=0 kind=log cut_position=3105056 previous_end=3200000"
                    + " bytes_removed=94944");
            final EngineLifecycle lf = lifecycle();
            final CatchupWatchdog w = new CatchupWatchdog(lf, 1, state::get, elections::get, LIMIT, WAIT_MS, probe,
                    () -> ArchiveLossAck.status(dir));
            assertFalse(failedAttempt(w));
            assertFalse(failedAttempt(w));
            assertTrue(confirmed(w));
            final List<String> critical = logs.stream().filter(l -> l.contains("CRITICAL")).toList();
            assertEquals(logs.toString(), 1, critical.size());
            assertTrue(critical.get(0), critical.get(0).contains("member 1 needs repair: ")
                    && critical.get(0).contains("this member's log position 3105056 is below the"
                    + " log start position 3145728 of the leader (member 2) after this member cut its log at a host"
                    + " restart")
                    && critical.get(0).contains("cut at 3105056")
                    && critical.get(0).contains("reason=HOST_RESTART_CUT_BELOW_LEADER_LOG_START")
                    && critical.get(0).contains("step=reseed this member")
                    && critical.get(0).contains("exiting 78"));
            lf.awaitStop();
            lf.finish();
            assertEquals(List.of(78), halts);
        } finally {
            org.agrona.IoUtil.delete(dir, true);
        }
    }

    /** A flag that names no cut of the log: exit 78 as well, without the claim that the member cut its log. */
    @Test
    public void belowTheLeadersLogStartWithAnotherFlaggedLossNamesThatLoss() throws Exception {
        for (final String loss : List.of("recording=0 kind=log end_position=0 no_segment_file=1 recorded_position=512",
                "recording=3 kind=money_journal cut_position=64 previous_end=96 bytes_removed=32")) {
            final java.io.File dir = java.nio.file.Files.createTempDirectory("catchup-other-loss-").toFile();
            logs.clear();
            halts.clear();
            try {
                ArchiveLossAck.raise(dir, loss);
                final EngineLifecycle lf = lifecycle();
                final CatchupWatchdog w = new CatchupWatchdog(lf, 1, state::get, elections::get, LIMIT, WAIT_MS, probe,
                        () -> ArchiveLossAck.status(dir));
                failedAttempt(w);
                failedAttempt(w);
                assertTrue(confirmed(w));
                final List<String> critical = logs.stream().filter(l -> l.contains("CRITICAL")).toList();
                assertEquals(logs.toString(), 1, critical.size());
                assertTrue(critical.get(0), critical.get(0).contains("with a possible loss flagged on this member (")
                        && critical.get(0).contains("reason=FLAGGED_LOSS_BELOW_LEADER_LOG_START")
                        && !critical.get(0).contains("cut its log"));
                lf.awaitStop();
                lf.finish();
                assertEquals(List.of(78), halts);
            } finally {
                org.agrona.IoUtil.delete(dir, true);
            }
        }
    }

    /** Without a pending flag (acknowledged, or never raised) the line names no loss. */
    @Test
    public void anAcknowledgedFlagNamesNoLoss() throws Exception {
        final java.io.File dir = java.nio.file.Files.createTempDirectory("catchup-acked-").toFile();
        try {
            ArchiveLossAck.raise(dir, "recording=0 kind=log cut_position=3105056");
            ArchiveLossAck.ack(dir, "op", "reviewed", 1L);
            final EngineLifecycle lf = lifecycle();
            final CatchupWatchdog w = new CatchupWatchdog(lf, 1, state::get, elections::get, LIMIT, WAIT_MS, probe,
                    () -> ArchiveLossAck.status(dir));
            failedAttempt(w);
            failedAttempt(w);
            assertTrue(confirmed(w));
            final String critical = logs.stream().filter(l -> l.contains("CRITICAL")).findFirst().orElseThrow();
            assertTrue(critical, critical.contains("reason=" + CatchupWatchdog.NEEDS_REPAIR));
            lf.awaitStop();
            lf.finish();
            assertEquals(List.of(78), halts);
        } finally {
            org.agrona.IoUtil.delete(dir, true);
        }
    }

    /** The log is there: the failures have another cause, so the member says so and keeps trying. */
    @Test
    public void notBelowTheLogStartItSaysSoAndKeepsTrying() {
        answer = new CatchupWatchdog.Diagnosis(3_200_000, 2, TERM, 3_145_728, null);
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        for (int i = 0; i < 3; i++) {
            assertFalse(failedAttempt(w));
        }
        assertEquals(1, diagnoses.get());
        assertFalse(lf.stopRequested());
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("this member's log position 3200000 is"
                + " not below the log start position 3145728 of the leader (member 2)")
                && l.contains("not exiting")));
        // checked again after the same number of further failures, and then it is below
        assertFalse(failedAttempt(w));
        assertFalse(failedAttempt(w));
        assertEquals(1, diagnoses.get());
        answer = new CatchupWatchdog.Diagnosis(3_200_000, 1, TERM, 3_276_800, null);
        assertTrue(confirmed(w));
        assertEquals(4, diagnoses.get());
    }

    /** The leader's archive did not answer: never silent, never an exit on a guess. */
    @Test
    public void anUnreadableLogStartIsReportedAndNeverTrips() {
        answer = CatchupWatchdog.Diagnosis.unknown("the archive of the leader (member 2) did not answer");
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        for (int i = 0; i < 9; i++) {
            assertFalse(failedAttempt(w));
        }
        assertEquals(3, diagnoses.get());
        assertFalse(lf.stopRequested());
        assertEquals(3, logs.stream().filter(l -> l.contains("the leader's log start position could not be read"
                + " (the archive of the leader (member 2) did not answer)")).count());
    }

    /** A catch-up that is joined clears the count: three failures spread over joined catch-ups never trip. */
    @Test
    public void aJoinedCatchupClearsTheCount() {
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        for (int i = 0; i < 5; i++) {
            assertFalse(failedAttempt(w));
            assertFalse(failedAttempt(w));
            state.set(ElectionState.FOLLOWER_CATCHUP_AWAIT.code());
            assertFalse(w.poll(now += 1_000_000));
            state.set(ElectionState.FOLLOWER_CATCHUP.code());
            assertFalse(w.poll(now += 1_000_000));
            assertEquals(0, w.refusals());
            state.set(ElectionState.CLOSED.code());
            assertFalse(w.poll(now += 1_000_000));
        }
        assertEquals(0, diagnoses.get());
        assertFalse(lf.stopRequested());
    }

    /** The time bound: fewer failures than the limit, but failing for the whole wait. */
    @Test
    public void theWaitBoundsTheCount() {
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        assertFalse(failedAttempt(w));
        final long first = now;
        assertFalse(w.poll(first + WAIT_NS - 1));
        assertEquals(0, diagnoses.get());
        for (long s = 0; s < LIMIT; s++) {
            assertFalse(w.poll(first + WAIT_NS + TimeUnit.SECONDS.toNanos(s)));
        }
        assertTrue(w.poll(first + WAIT_NS + TimeUnit.SECONDS.toNanos(LIMIT)));
        final String critical = logs.stream().filter(l -> l.contains("CRITICAL")).findFirst().orElseThrow();
        assertTrue(critical, critical.contains("1 catch-up attempt(s) in a row failed over 13000 ms"));
    }

    /** Polls every 50 ms for {@code ms} in the states the member loops in; true when it tripped. */
    private boolean loops(final CatchupWatchdog w, final long ms) {
        boolean tripped = false;
        for (long t = 0; t < ms; t += CatchupWatchdog.POLL_INTERVAL_MS) {
            state.set((t / 1_000 % 3 == 2 ? ElectionState.INIT : ElectionState.CANVASS).code());
            tripped |= w.poll(now += TimeUnit.MILLISECONDS.toNanos(CatchupWatchdog.POLL_INTERVAL_MS));
        }
        return tripped;
    }

    /** With several terms in the leader's log the member never enters a catch-up state: the positions decide. */
    @Test
    public void withoutAnyAttemptTheSameReadingSeveralTimesEndsIt() {
        answer = new CatchupWatchdog.Diagnosis(0, 2, TERM, 458_752, null);
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        assertFalse(loops(w, WAIT_MS));
        assertEquals("no read within the wait", 0, diagnoses.get());
        assertFalse(loops(w, 2_900));
        assertEquals("fewer readings than the limit end nothing", 2, diagnoses.get());
        assertFalse(lf.stopRequested());
        assertTrue(loops(w, 300));
        assertEquals(3, diagnoses.get());
        assertEquals(0, w.refusals());
        final String critical = logs.stream().filter(l -> l.contains("CRITICAL")).findFirst().orElseThrow();
        assertTrue(critical, critical.contains("member 1 needs repair: the leader's log was not joined for 13")
                && critical.contains("this member's log position 0 is below the log start position 458752 of the leader"
                + " (member 2)")
                && critical.contains("reason=" + CatchupWatchdog.NEEDS_REPAIR));
        lf.awaitStop();
        lf.finish();
        assertEquals(List.of(78), halts);
    }

    /** A member that is only slow is never ended, however long it takes, and says so once. */
    @Test
    public void aSlowMemberIsNeverEnded() {
        answer = new CatchupWatchdog.Diagnosis(458_752, 2, TERM, 458_752, null);
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        for (int i = 0; i < 24 * 60; i++) {
            state.set(ElectionState.FOLLOWER_LOG_REPLICATION.code());
            assertFalse(w.poll(now += TimeUnit.SECONDS.toNanos(60)));
        }
        assertTrue(diagnoses.get() > 100);
        assertFalse(lf.stopRequested());
        assertEquals(logs.toString(), 1, logs.stream().filter(l -> l.contains("not exiting")).count());
    }

    /** A leader nobody can read, for hours: no verdict. */
    @Test
    public void withoutAnyAttemptAnUnreadableLeaderEndsNothing() {
        answer = CatchupWatchdog.Diagnosis.unknown("no NewLeadershipTerm of a leader was heard");
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        assertFalse(loops(w, 60 * 60_000));
        assertTrue(diagnoses.get() > 100);
        assertFalse(lf.stopRequested());
    }

    /** The readings have to agree: a reach that moves, another leader or another term starts the count again. */
    @Test
    public void readingsThatDisagreeStartTheCountAgain() {
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        assertFalse(loops(w, WAIT_MS));
        for (int i = 0; i < 50; i++) {
            answer = new CatchupWatchdog.Diagnosis(1_000L + i, 2, TERM, 458_752, null);
            assertFalse(loops(w, 1_000));
        }
        for (int i = 0; i < 50; i++) {
            answer = new CatchupWatchdog.Diagnosis(1_000, i % 2, TERM, 458_752, null);
            assertFalse(loops(w, 1_000));
        }
        for (int i = 0; i < 50; i++) {
            answer = new CatchupWatchdog.Diagnosis(1_000, 2, TERM + i, 458_752, null);
            assertFalse(loops(w, 1_000));
        }
        assertTrue(diagnoses.get() > 140);
        assertFalse(lf.stopRequested());
    }

    /** Joining the leader's log ends the wait; the next election starts its own. */
    @Test
    public void joiningClearsTheWait() {
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        assertFalse(loops(w, WAIT_MS + 2_500));
        assertEquals(2, diagnoses.get());
        state.set(ElectionState.FOLLOWER_CATCHUP.code());
        assertFalse(w.poll(now += 1_000_000));
        assertFalse(loops(w, WAIT_MS));
        assertEquals(2, diagnoses.get());
        assertFalse(lf.stopRequested());
    }

    /** Before the first election the service loads its snapshot: that may take minutes and starts no wait. */
    @Test
    public void loadingTheSnapshotStartsNoWait() {
        state.set(ElectionState.INIT.code());
        final CatchupWatchdog w = watchdog(lifecycle());
        for (int i = 0; i < 60; i++) {
            assertFalse(w.poll(now += TimeUnit.SECONDS.toNanos(60)));
        }
        assertEquals(0, refusalsSeen.get());
        assertEquals(0, diagnoses.get());
    }

    /** An attempt whose end was not observed in canvass still counts: the election counter moved. */
    @Test
    public void aMissedCanvassIsCountedByTheElectionCounter() {
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        for (int i = 0; i < 3; i++) {
            state.set(ElectionState.FOLLOWER_CATCHUP_AWAIT.code());
            w.poll(now += 1_000_000);
            elections.incrementAndGet(); // the next poll already sees the next attempt
        }
        assertEquals(2, w.refusals());
        state.set(ElectionState.FOLLOWER_CATCHUP_AWAIT.code());
        w.poll(now += 1_000_000);
        assertEquals(3, w.refusals());
        assertEquals(1, diagnoses.get());
    }

    @Test
    public void theStatesArePinnedAgainstTheAeronElectionStates() {
        for (final ElectionState s : ElectionState.values()) {
            final boolean attempt = s == ElectionState.FOLLOWER_CATCHUP_INIT || s == ElectionState.FOLLOWER_CATCHUP_AWAIT;
            final boolean failedExit = s == ElectionState.INIT || QuorumWatchdog.NO_LEADER_STATES.contains(s);
            final boolean before = s == ElectionState.FOLLOWER_LOG_REPLICATION || s == ElectionState.FOLLOWER_REPLAY;
            assertEquals(s.name(), attempt, CatchupWatchdog.isAttempt(s.code()));
            assertEquals(s.name(), failedExit, CatchupWatchdog.isFailedAttemptExit(s.code()));
            assertEquals(s.name(), !attempt && !failedExit && !before, CatchupWatchdog.isJoined(s.code()));
        }
        assertFalse(CatchupWatchdog.isJoined(-1));
        assertFalse(CatchupWatchdog.isFailedAttemptExit(-1));
    }

    @Test
    public void stopClosesTheProbeAndEndsThePolling() {
        final EngineLifecycle lf = lifecycle();
        final CatchupWatchdog w = watchdog(lf);
        assertFalse(failedAttempt(w));
        w.stop(10);
        assertTrue(w.stopped());
        assertEquals(1, closes.get());
        assertFalse(failedAttempt(w));
        assertFalse(failedAttempt(w));
        assertFalse(failedAttempt(w));
        assertEquals(0, diagnoses.get());
    }

    @Test
    public void theBoundsAreRangedSettings() {
        assertEquals("ENGINE_CATCHUP_REFUSALS", EngineLifecycle.CATCHUP_REFUSALS_ENV);
        assertEquals(1L, EngineLifecycle.MIN_CATCHUP_REFUSALS);
        assertEquals(1_000L, EngineLifecycle.MAX_CATCHUP_REFUSALS);
        assertEquals("ENGINE_CATCHUP_REFUSAL_WAIT_MS", EngineLifecycle.CATCHUP_REFUSAL_WAIT_ENV);
        assertEquals(1_000L, EngineLifecycle.MIN_CATCHUP_REFUSAL_WAIT_MS);
        assertEquals(3_600_000L, EngineLifecycle.MAX_CATCHUP_REFUSAL_WAIT_MS);
        assertEquals("RETENTION_PROBE_TIMEOUT_MS", LogExtent.PROBE_TIMEOUT_ENV);
        assertEquals("10.0.0.7", LogExtent.hostOf("10.0.0.7:9005"));
        assertEquals("node-a", LogExtent.hostOf("node-a"));
    }
}
