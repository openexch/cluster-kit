// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.shadow.ShadowPuller.Counter;
import io.aeron.ChannelUri;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.codecs.RecordingSignal;
import io.aeron.archive.status.RecordingPos;
import org.agrona.CloseHelper;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static com.openexchange.cluster.shadow.ShadowRig.ENGINE;
import static com.openexchange.cluster.shadow.ShadowRig.F1;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static com.openexchange.cluster.shadow.ShadowRig.nc;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * The shadow puller over two real archives (embedded drivers, UDP archive control on localhost): discovery filters,
 * the completion rule (SYNC or equal lengths), every refusal class with its retry or its process-lifetime refusal,
 * the leader gate with the abort of an in-flight pull, the dedupe by full alias against usable copies only, and the
 * one-shot startup pull with its report. Each negative control switches one rule off and the row's own assertion
 * fails with the named text.
 */
public class ShadowPullerTest {

    static final long PERIOD_MS = 500;
    static final int SMALL = 4_000;
    static final int BIG = 200_000_000;
    /**
     * The slack a startup pull may take past its deadline: the pass in progress finishes its current step (a local
     * catalog listing, a stop and purge). A test setting ({@code -Dkit.test.pull.deadline.slack.ms}).
     */
    static final long DEADLINE_SLACK_MS = Long.getLong("kit.test.pull.deadline.slack.ms", 1_500);

    /** Two nodes and a puller on the destination. */
    static final class Pair implements AutoCloseable {
        final PullRig.Node src;
        final PullRig.Node dst;
        final ShadowVerdicts verdicts = new ShadowVerdicts();
        final ShadowCounters counters = new ShadowCounters();
        ShadowPuller puller;
        /** What the puller presents to the source archive. */
        io.aeron.security.CredentialsSupplier credentials =
                com.openexchange.cluster.ArchiveCredentialsRig.PEER.archiveSupplier();

        Pair(final int srcMaxReplays) {
            this(srcMaxReplays, false);
        }

        /** @param srcProtected the source archive admits only the credentials of {@code ArchiveCredentialsRig} */
        Pair(final int srcMaxReplays, final boolean srcProtected) {
            src = new PullRig.Node("src", srcMaxReplays, PullRig.ARCHIVE_THREADING, srcProtected);
            dst = new PullRig.Node("dst", 10);
        }

        /** Members 1 and 2, sources beside {@code src} (a replica's archive) once {@link #members} ran. */
        PullRig.Node m1;
        PullRig.Node m2;

        Pair members() {
            m1 = new PullRig.Node("m1", 10);
            m2 = new PullRig.Node("m2", 10);
            return this;
        }

        /** Member 0 is this node; {@code src} is no member. */
        ShadowOrigins origins() {
            final Map<String, Integer> memberOf = new java.util.HashMap<>(Map.of(dst.endpoint(), 0));
            if (m1 != null) {
                memberOf.put(m1.endpoint(), 1);
                memberOf.put(m2.endpoint(), 2);
            }
            return new ShadowOrigins(0, memberOf);
        }

        ShadowPullSettings settings(final long timeoutMs, final int inflight, final boolean fixedEndpoints) {
            final List<ShadowPullSettings.Endpoint> sources = new ArrayList<>();
            sources.add(new ShadowPullSettings.Endpoint("localhost", src.controlPort));
            if (m1 != null) {
                sources.add(new ShadowPullSettings.Endpoint("localhost", m1.controlPort));
                sources.add(new ShadowPullSettings.Endpoint("localhost", m2.controlPort));
            }
            return new ShadowPullSettings(sources,
                    PERIOD_MS, 60_000, timeoutMs, 100, inflight, Set.of(ShadowKind.ALIGNED),
                    fixedEndpoints ? new ShadowPullSettings.Endpoint("localhost", PullRig.freeUdpPort()) : null,
                    fixedEndpoints ? new ShadowPullSettings.Endpoint("localhost", PullRig.freeUdpPort()) : null);
        }

        ShadowPuller puller(final ShadowPullSettings s, final long genesis, final BooleanSupplier leader,
                            final Set<NegativeControl> off) {
            return new ShadowPuller(dst.aeron(), dst.localContext(), ENGINE, 0, () -> genesis, leader, "localhost",
                    credentials, s,
                    verdicts, counters, ShadowRig.CLOCK, ShadowRig.TIMEOUT_NS, "shadow-puller-test",
                    off.isEmpty() ? EnumSet.noneOf(NegativeControl.class) : EnumSet.copyOf(off)).origins(origins());
        }

        ShadowPuller start(final ShadowPullSettings s, final BooleanSupplier leader, final Set<NegativeControl> off) {
            puller = puller(s, GENESIS, leader, off);
            puller.start();
            return puller;
        }

        long get(final Counter c) {
            return puller.counters().get(c);
        }

        long refused(final String reason) {
            return puller.counters().refused(reason);
        }

        /** Every destination copy of {@code alias} (any state), from a fresh catalog scan. */
        List<ShadowEntry> copies(final ShadowAlias alias) {
            final ShadowCatalog c = new ShadowCatalog(dst.aeron(), dst.archive(), ENGINE, 0, GENESIS, verdicts, 100,
                    ShadowRig.CLOCK, ShadowRig.TIMEOUT_NS, new ShadowCounters());
            final List<ShadowEntry> out = new ArrayList<>();
            for (final ShadowEntry e : c.scan().all()) {
                if (alias.equals(e.alias())) {
                    out.add(e);
                }
            }
            return out;
        }

        /** Waits until a destination recording passed {@code bytes} (a replication is under way). */
        void awaitDestinationProgress(final long bytes) {
            final CountersReader r = dst.aeron().countersReader();
            await("a destination recording past " + bytes + " bytes", () -> {
                final boolean[] found = {false};
                r.forEach((counterId, typeId, keyBuffer, label) -> {
                    if (typeId == RecordingPos.RECORDING_POSITION_TYPE_ID && r.getCounterValue(counterId) > bytes) {
                        found[0] = true;
                    }
                });
                return found[0];
            }, 30_000);
        }

        @Override
        public void close() {
            CloseHelper.quietCloseAll(puller, dst, src, m1, m2);
        }
    }

    /** The archive ended both sessions of a leader while its thread stood still: it pulls once it no longer leads. */
    @Test(timeout = 60_000)
    public void aPullerWhoseSessionsEndedPullsAfterSteppingDown() {
        final Map<String, String> fast = Map.of("aeron.archive.session.liveness.check.interval", "1ms",
                "aeron.archive.connect.timeout", "200ms");
        fast.forEach(System::setProperty);
        try (Pair p = new Pair(10)) {
            p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.dst.localControl = "aeron:ipc?term-length=64k";
            final AtomicBoolean leader = new AtomicBoolean(true);
            final AtomicBoolean stalled = new AtomicBoolean();
            final long reopened = com.openexchange.cluster.ArchiveSessions.reopenedTotal();
            p.start(p.settings(20_000, 1, false), () -> {
                if (p.get(Counter.SKIPPED_LEADER_TOTAL) == 3 && !stalled.getAndSet(true)) {
                    sleep(2_000);
                }
                return leader.get();
            }, Set.of());
            await("passes after the stall", () -> p.get(Counter.SKIPPED_LEADER_TOTAL) > 6, 20_000);
            assertEquals(1, com.openexchange.cluster.ArchiveSessions.reopenedTotal() - reopened);
            leader.set(false);
            await("pulled after stepping down", () -> p.get(Counter.PULL_TOTAL) == 1, 20_000);
            assertTrue("errors " + p.get(Counter.ERRORS_TOTAL), p.get(Counter.ERRORS_TOTAL) <= 1);
        } finally {
            fast.keySet().forEach(System::clearProperty);
        }
    }

    /** A leader discovers nothing, for as long as it leads: its sessions with its own archive are read all the same. */
    @Test(timeout = 60_000)
    public void aLeaderReadsBothOfItsSessions() throws Exception {
        try (Pair p = new Pair(10)) {
            final CountersReader counters = p.dst.aeron().countersReader();
            final Set<Integer> before = Set.copyOf(UnreadSessions.bytes(counters).keySet());
            p.start(p.settings(5_000, 1, false), () -> true, Set.of());
            await("passes", () -> p.get(Counter.SKIPPED_LEADER_TOTAL) > 2, 10_000);
            final Map<Integer, Long> unread = UnreadSessions.newAfter(counters, before, 6);
            assertEquals("control and catalog: " + unread, 2, unread.size());
            assertTrue("unread bytes: " + unread, unread.values().stream().allMatch(b -> b <= 128));
        }
    }

    static ShadowAlias aliasOf(final PullRig.Node n, final long recordingId) {
        final String[] ch = {null};
        n.archive().listRecording(recordingId, (a, b, c, d, e, f, g, h, i, j, k, l, m, nn, oc, p) -> ch[0] = oc);
        return ShadowAlias.parse(ShadowAlias.aliasOfChannel(ch[0]));
    }

    static void await(final String what, final BooleanSupplier c, final long ms) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
        while (!c.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(what + " (not within " + ms + " ms)");
            }
            sleep(10);
        }
    }

    static void sleep(final long ms) {
        try {
            Thread.sleep(ms);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    static ShadowHeader header(final ShadowProducer p, final long seq, final ShadowKind kind, final long position,
                               final long genesis, final byte[] payload) {
        return ShadowRig.header(p, seq, kind, position, genesis, 0, payload);
    }

    static byte[] payload(final long seed) {
        return ShadowRig.payload(ShadowRig.image(SMALL, seed));
    }

    // ------------------------------------------------------------------------------------------------ discovery

    /**
     * An ALIGNED is pulled over both fixed endpoints, alias preserved, VERIFIED locally; a STANDBY, an ACTIVE
     * recording and another genesis are never candidates.
     */
    static void discovery(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final long aligned = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.src.write(R3, 2, ShadowKind.STANDBY, 2_000, SMALL, 2, "64k");
            final byte[] active = payload(3);
            p.src.raw(header(R3, 3, ShadowKind.ALIGNED, 3_000, GENESIS, active), active, false, -1, false);
            final byte[] foreign = payload(4);
            p.src.raw(header(R3, 4, ShadowKind.ALIGNED, 4_000, 777, foreign), foreign, true, -1, true);
            final ShadowAlias alias = aliasOf(p.src, aligned);
            p.start(p.settings(120_000, 3, true), () -> false, off);
            await("pull_total == 1", () -> p.get(Counter.PULL_TOTAL) >= 1, 20_000);
            sleep(3 * PERIOD_MS);
            final ShadowAlias standby = new ShadowAlias(ENGINE, 0, GENESIS, 2_000, 3, R3.kind().code(), 3, 2,
                    ShadowKind.STANDBY.code());
            if (!p.copies(standby).isEmpty()) {
                throw new AssertionError("a STANDBY shadow was pulled under the default kinds");
            }
            if (p.get(Counter.STARTED_TOTAL) != 1) {
                throw new AssertionError("an ACTIVE source was pulled and never completed: started "
                        + p.get(Counter.STARTED_TOTAL));
            }
            final List<ShadowEntry> local = p.copies(alias);
            assertEquals(local.toString(), 1, local.size());
            assertEquals("alias preserved", alias, local.get(0).alias());
            assertEquals(ShadowEntry.State.VERIFIED, local.get(0).state());
            assertEquals(1, p.get(Counter.PULL_TOTAL));
            assertTrue(p.get(Counter.PULL_BYTES_TOTAL) > SMALL);
            ShadowRig.green("puller discovery: pulled " + local.get(0) + " over fixed endpoints "
                    + p.puller.settings().replicationEndpoint() + " / " + p.puller.settings().responseEndpoint()
                    + "; STANDBY, ACTIVE and genesis 777 never candidates");
        }
    }

    @Test(timeout = 120_000)
    public void pullsAnAlignedAndNothingElse() {
        discovery(Set.of());
        nc("PULL_KINDS_ANY", "a STANDBY shadow was pulled under the default kinds",
                () -> discovery(Set.of(NegativeControl.PULL_KINDS_ANY)));
        nc("PULL_ACTIVE_ALLOWED", "an ACTIVE source was pulled and never completed",
                () -> discovery(Set.of(NegativeControl.PULL_ACTIVE_ALLOWED)));
    }

    // ------------------------------------------------------------------------------------------------ credentials

    /**
     * A PROTECTED source archive: the puller lists it and replicates from it with the peer credential it was given;
     * with the same key id and a wrong secret the listing is refused at connect, the source counts as unreachable and
     * nothing is pulled. Both the listing and the destination archive must answer the challenge.
     */
    @Test(timeout = 120_000)
    public void aProtectedSourceIsPulledWithThePeerCredentialOnly() {
        try (Pair p = new Pair(10, true)) {
            final long aligned = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            final ShadowAlias alias = aliasOf(p.src, aligned);
            p.start(p.settings(120_000, 1, false), () -> false, Set.of());
            await("pulled from the protected source", () -> p.get(Counter.PULL_TOTAL) >= 1, 20_000);
            final List<ShadowEntry> local = p.copies(alias);
            assertEquals(local.toString(), 1, local.size());
            assertEquals(ShadowEntry.State.VERIFIED, local.get(0).state());
        }
        try (Pair p = new Pair(10, true)) {
            final long aligned = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.credentials = com.openexchange.cluster.ArchiveCredentialsRig.WRONG_SECRET.archiveSupplier();
            p.start(p.settings(120_000, 1, false), () -> false, Set.of());
            await("the refused listing is counted", () -> p.get(Counter.SOURCE_UNREACHABLE_TOTAL) >= 1, 20_000);
            assertEquals(0, p.get(Counter.STARTED_TOTAL));
            assertEquals(0, p.get(Counter.PULL_TOTAL));
            assertTrue(p.copies(aliasOf(p.src, aligned)).isEmpty());
        }
        ShadowRig.green("puller: a protected source pulled with the REPLICA credential only");
    }

    @Test
    public void thePullerHasNoUncredentialedForm() {
        try (Pair p = new Pair(10)) {
            p.credentials = null;
            final NullPointerException e = org.junit.Assert.assertThrows(NullPointerException.class,
                    () -> p.puller(p.settings(120_000, 1, false), GENESIS, () -> false, Set.of()));
            assertTrue(e.getMessage(), e.getMessage().startsWith("sourceCredentials"));
        }
    }

    // ------------------------------------------------------------------------------------------------ MAX_REPLAYS

    static void maxReplays(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final long aligned = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            // ten live-following replays of an ACTIVE recording hold every replay slot of the source
            final ExclusivePublication live = p.src.archive().addRecordedExclusivePublication("aeron:ipc", 4400);
            p.src.keep(live);
            await("live recording", live::isConnected, 10_000);
            while (live.offer(new UnsafeBuffer(new byte[64]), 0, 64) < 0) {
                Thread.onSpinWait();
            }
            final long[] liveRec = {-1};
            await("the live recording is listed", () -> {
                p.src.archive().listRecordingsForUri(0, 10, "aeron:ipc", 4400,
                        (a, b, id, d, e, f, g, h, i, j, k, l, m, n, o, pp) -> liveRec[0] = id);
                return liveRec[0] >= 0;
            }, 10_000);
            final List<Long> sessions = new ArrayList<>();
            final List<Subscription> held = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                final long s = p.src.archive().startReplay(liveRec[0], 0, AeronArchive.NULL_LENGTH,
                        "aeron:ipc", 4401);
                sessions.add(s);
                held.add(p.src.aeron().addSubscription(ChannelUri.addSessionId("aeron:ipc", (int)s), 4401));
            }
            p.start(p.settings(120_000, 1, false), () -> false, off);
            await("a GENERIC refusal with the source's text", () -> p.refused("GENERIC") >= 1
                    || p.refused("CORRUPT") >= 1, 20_000);
            if (p.refused("CORRUPT") != 0 || !p.puller.contentRefused().isEmpty()) {
                throw new AssertionError("an archive refusal was counted as a corrupt copy: " + p.puller.lastRefusal());
            }
            assertTrue(p.puller.lastRefusal(), p.puller.lastRefusal().contains("max concurrent replays reached"));
            for (final long s : sessions) {
                p.src.archive().stopReplay(s);
            }
            held.forEach(Subscription::close);
            await("pulled after the replays were released", () -> p.get(Counter.PULL_TOTAL) == 1, 20_000);
            assertTrue("retried: " + p.get(Counter.RETRIES_TOTAL), p.get(Counter.RETRIES_TOTAL) >= 1);
            assertEquals(ShadowEntry.State.VERIFIED, p.copies(aliasOf(p.src, aligned)).get(0).state());
            ShadowRig.green("puller MAX_REPLAYS: GENERIC '" + p.puller.lastRefusal() + "', retried "
                    + p.get(Counter.RETRIES_TOTAL) + "x, pulled after the release");
        }
    }

    @Test(timeout = 120_000)
    public void aSourceRefusalIsRetriedNeverContent() {
        maxReplays(Set.of());
        nc("PULL_RETRY_AS_CONTENT", "an archive refusal was counted as a corrupt copy",
                () -> maxReplays(Set.of(NegativeControl.PULL_RETRY_AS_CONTENT)));
    }

    // ------------------------------------------------------------------------------------------------ INCOMPLETE

    /**
     * The source lost mid-copy, in two shapes. (1) The source stops: Aeron ends such a replication one of several ways,
     * by scheduling alone (which of the stopping source's last frames get out): the replay image ends and the session
     * ends with no error and no SYNC (INCOMPLETE), the destination's control session to the source reports
     * {@code not connected} (GENERIC); when nothing gets out, one of the two after the image liveness timeout (10 s).
     * Every one is retried, none is content, and which one comes is not asserted. (2) The source's replay stops
     * mid-copy while the source stays up (an operator's stopAllReplays, a segment read error): the replay image ends
     * with no error and no SYNC, the INCOMPLETE shape every time, so the control below always meets the rule it
     * switches off.
     */
    static void killMidCopy(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final long big = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, BIG, 1, "4m");
            final ShadowAlias alias = aliasOf(p.src, big);
            p.start(p.settings(120_000, 1, false), () -> false, off);
            p.awaitDestinationProgress(16L * 1024 * 1024);
            p.src.stop();
            await("the copy ended short of the source", () -> p.refused("INCOMPLETE") >= 1
                    || p.refused("GENERIC") >= 1 || p.refused("TIMEOUT") >= 1
                    || !p.puller.contentRefused().isEmpty() || p.refused("CORRUPT") != 0, 60_000);
            if (!p.puller.contentRefused().isEmpty() || p.refused("CORRUPT") != 0) {
                throw new AssertionError("a crashed source copy was refused for content: " + p.puller.lastRefusal());
            }
            final String shape = "INCOMPLETE " + p.refused("INCOMPLETE") + ", GENERIC " + p.refused("GENERIC")
                    + ", TIMEOUT " + p.refused("TIMEOUT");
            await("the partial copy purged", () -> p.copies(alias).isEmpty(), 20_000);
            p.src.start(false);
            await("the same source re-pulled after it returned", () -> p.get(Counter.PULL_TOTAL) == 1, 60_000);
            assertEquals(ShadowEntry.State.VERIFIED, p.copies(alias).get(0).state());
            assertEquals(0, p.refused("CORRUPT"));
            System.out.println("[puller test] source stopped mid-copy: answered as " + shape + ", re-pulled");
        }
        try (Pair p = new Pair(10)) {
            final long big = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, BIG, 1, "4m");
            final ShadowAlias alias = aliasOf(p.src, big);
            p.start(p.settings(120_000, 1, false), () -> false, off);
            p.awaitDestinationProgress(16L * 1024 * 1024);
            p.src.archive().stopAllReplays(big);
            await("the copy ended short of the source", () -> p.refused("INCOMPLETE") >= 1
                    || p.refused("GENERIC") >= 1 || p.refused("TIMEOUT") >= 1
                    || !p.puller.contentRefused().isEmpty() || p.refused("CORRUPT") != 0, 60_000);
            if (!p.puller.contentRefused().isEmpty() || p.refused("CORRUPT") != 0) {
                throw new AssertionError("a crashed source copy was refused for content (its replay stopped"
                        + " mid-copy): " + p.puller.lastRefusal());
            }
            assertEquals("a replay stopped at the source ends the copy without an error: " + p.puller.lastRefusal(),
                    1, p.refused("INCOMPLETE"));
            final String incomplete = p.puller.lastRefusal();
            await("re-pulled from the source", () -> p.get(Counter.PULL_TOTAL) == 1, 60_000);
            final List<ShadowEntry> local = p.copies(alias);
            assertEquals("the partial copy purged: " + local, 1, local.size());
            assertEquals(ShadowEntry.State.VERIFIED, local.get(0).state());
            assertEquals(0, p.refused("CORRUPT"));
            ShadowRig.green("puller kill mid-copy: INCOMPLETE '" + incomplete + "', partial purged, re-pulled");
        }
    }

    @Test(timeout = 240_000)
    public void aCrashedSourceIsIncompleteAndRetried() {
        killMidCopy(Set.of());
        nc("INCOMPLETE_AS_CONTENT", "a crashed source copy was refused for content",
                () -> killMidCopy(Set.of(NegativeControl.INCOMPLETE_AS_CONTENT)));
    }

    // ------------------------------------------------------------------------------------------------ CONTENT

    static void corruptSource(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final byte[] body = payload(5);
            final long rec = p.src.raw(header(R3, 1, ShadowKind.ALIGNED, 1_000, GENESIS, body), body, true,
                    100, true);
            final ShadowAlias alias = aliasOf(p.src, rec);
            p.start(p.settings(120_000, 1, false), () -> false, off);
            await("refused for content", () -> p.refused("CORRUPT") >= 1, 20_000);
            await("the local copy purged", () -> p.copies(alias).isEmpty(), 20_000);
            sleep(3 * PERIOD_MS + 500);
            if (p.get(Counter.STARTED_TOTAL) != 1) {
                throw new AssertionError("a corrupt source copy was pulled again: started "
                        + p.get(Counter.STARTED_TOTAL));
            }
            assertEquals(Set.of("localhost:" + p.src.controlPort + "#" + rec), p.puller.contentRefused());
            assertEquals(0, p.get(Counter.PULL_TOTAL));
            ShadowRig.green("puller content: '" + p.puller.lastRefusal() + "', purged, never pulled again");
        }
    }

    @Test(timeout = 120_000)
    public void aCorruptSourceIsRefusedForTheProcess() {
        corruptSource(Set.of());
        nc("PULL_CONTENT_AS_RETRY", "a corrupt source copy was pulled again",
                () -> corruptSource(Set.of(NegativeControl.PULL_CONTENT_AS_RETRY)));
    }

    // ------------------------------------------------------------------------------------------------ TIMEOUT

    @Test(timeout = 180_000)
    public void aReplicationThatOutlivesItsBoundIsStoppedPurgedAndRetried() {
        try (Pair p = new Pair(10)) {
            // the bound must fire during the silent loss (before the destination's 10 s image liveness, or its 5 s
            // publication connection timeout, could end the copy) AND admit the whole copy on the retry: 4 s for 60 MB
            // (15 MB/s). The old 1 s for 100 MB needed 100 MB/s on the retry, which a loaded 4-core runner misses on
            // every attempt; 60 MB is still in flight at the 16 MB the partition waits for
            final long big = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, 60_000_000, 1, "4m");
            final ShadowAlias alias = aliasOf(p.src, big);
            p.start(p.settings(4_000, 1, false), () -> false, Set.of());
            p.awaitDestinationProgress(16L * 1024 * 1024);
            // the source dies silently (partitioned first, so no last frame of its stop reaches the destination): the
            // destination's images stay alive for their liveness timeout (10 s), the 4 s bound fires first. A bare
            // stop is a graceful close whose end of stream reaches the destination or not by scheduling
            p.dst.partition(true);
            p.src.stop();
            await("REFUSED(TIMEOUT)", () -> p.refused("TIMEOUT") >= 1 || p.refused("INCOMPLETE") >= 1
                    || p.refused("GENERIC") >= 1, 20_000);
            assertEquals("the bound fired first: " + p.puller.lastRefusal(), 1, p.refused("TIMEOUT"));
            assertEquals("no INCOMPLETE: the bound fired first", 0, p.refused("INCOMPLETE"));
            await("the partial copy purged", () -> p.copies(alias).isEmpty(), 30_000);
            p.dst.partition(false);
            p.src.start(false);
            await("retried and pulled", () -> p.get(Counter.PULL_TOTAL) == 1, 60_000);
            assertTrue(p.puller.contentRefused().isEmpty());
            ShadowRig.green("puller timeout: '" + p.puller.lastRefusal() + "', purged, pulled on a retry");
        }
    }

    // ------------------------------------------------------------------------------------------------ leader gate

    static void leaderNeverPulls(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            final AtomicBoolean leader = new AtomicBoolean(true);
            p.start(p.settings(120_000, 1, false), leader::get, off);
            sleep(4 * PERIOD_MS);
            if (p.get(Counter.PULL_TOTAL) != 0 || p.get(Counter.STARTED_TOTAL) != 0) {
                throw new AssertionError("the leader pulled: shadow_pull_total=" + p.get(Counter.PULL_TOTAL)
                        + " while LEADER");
            }
            assertTrue("skipped passes", p.get(Counter.SKIPPED_LEADER_TOTAL) > 0);
            leader.set(false);
            await("pulled after stepping down", () -> p.get(Counter.PULL_TOTAL) == 1, 20_000);
            ShadowRig.green("puller leader gate: 0 pulls while LEADER (" + p.get(Counter.SKIPPED_LEADER_TOTAL)
                    + " skipped passes), pulled after the role change");
        }
    }

    @Test(timeout = 120_000)
    public void theLeaderNeverPulls() {
        leaderNeverPulls(Set.of());
        nc("LEADER_GATE_OFF", "the leader pulled", () -> leaderNeverPulls(Set.of(NegativeControl.LEADER_GATE_OFF)));
    }

    static void leaderAbortsInflight(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final long big = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, BIG, 1, "4m");
            final ShadowAlias alias = aliasOf(p.src, big);
            final AtomicBoolean leader = new AtomicBoolean(false);
            p.start(p.settings(120_000, 1, false), leader::get, off);
            await("a pull in flight", () -> p.get(Counter.INFLIGHT) == 1, 20_000);
            leader.set(true);
            sleep(3_000);
            if (p.get(Counter.PULL_TOTAL) != 0) {
                throw new AssertionError("pull_total moved while LEADER: " + p.get(Counter.PULL_TOTAL));
            }
            assertEquals(1, p.get(Counter.ABORTED_LEADER_TOTAL));
            await("the aborted partial purged", () -> p.copies(alias).isEmpty(), 20_000);
            leader.set(false);
            await("pulled after stepping down", () -> p.get(Counter.PULL_TOTAL) == 1, 60_000);
            ShadowRig.green("puller abort on leadership: aborted 1, purged, pulled after the role change");
        }
    }

    @Test(timeout = 240_000)
    public void anInflightPullIsAbortedWhenTheNodeBecomesLeader() {
        leaderAbortsInflight(Set.of());
        nc("LEADER_FINISHES_INFLIGHT", "pull_total moved while LEADER",
                () -> leaderAbortsInflight(Set.of(NegativeControl.LEADER_FINISHES_INFLIGHT)));
    }

    // ------------------------------------------------------------------------------------------------ dedupe

    static void seqReuse(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            p.dst.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k"); // the wiped producer's old (R3, s1)
            final long reused = p.src.write(R3, 1, ShadowKind.ALIGNED, 2_000, SMALL, 2, "64k");
            p.start(p.settings(120_000, 1, false), () -> false, off);
            try {
                await("pulled", () -> p.get(Counter.PULL_TOTAL) == 1, 6_000);
            } catch (final AssertionError notPulled) {
                throw new AssertionError("a reused seq hid a new shadow: " + notPulled.getMessage());
            }
            assertEquals(ShadowEntry.State.VERIFIED, p.copies(aliasOf(p.src, reused)).get(0).state());
            ShadowRig.green("puller dedupe: (R3, s1) reused at a higher position was pulled");
        }
    }

    @Test(timeout = 120_000)
    public void aReusedSeqAtANewPositionIsPulled() {
        seqReuse(Set.of());
        nc("DEDUPE_BY_SEQ", "a reused seq hid a new shadow", () -> seqReuse(Set.of(NegativeControl.DEDUPE_BY_SEQ)));
    }

    static void partialHidesNothing(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final byte[] body = payload(6);
            final ShadowHeader h = header(R3, 1, ShadowKind.ALIGNED, 1_000, GENESIS, body);
            p.dst.raw(h, body, false, -1, true); // a crashed copy with the same alias (evidence, NO_TRAILER)
            p.src.raw(h, body, true, -1, true);
            assertEquals(ShadowEntry.State.NO_TRAILER, p.copies(h.alias()).get(0).state());
            p.start(p.settings(120_000, 1, false), () -> false, off);
            try {
                await("pulled", () -> p.get(Counter.PULL_TOTAL) == 1, 6_000);
            } catch (final AssertionError notPulled) {
                throw new AssertionError("a partial copy hid its source: " + notPulled.getMessage());
            }
            ShadowRig.green("puller dedupe: a NO_TRAILER local copy with the same alias did not hide the source");
        }
    }

    @Test(timeout = 120_000)
    public void aPartialLocalCopyNeverHidesItsSource() {
        partialHidesNothing(Set.of());
        nc("DEDUPE_AGAINST_EVIDENCE", "a partial copy hid its source",
                () -> partialHidesNothing(Set.of(NegativeControl.DEDUPE_AGAINST_EVIDENCE)));
    }

    // ------------------------------------------------------------------------------------------------ witnesses

    static final ShadowProducer F2 = new ShadowProducer(0, ProducerKind.FOLLOWER, 2);

    /**
     * A second producer's ALIGNED at a position this node already holds VERIFIED (one producer there) is pulled: the
     * second witness of the two-producer anchor. A third producer at that position and an older position never held
     * are not candidates.
     */
    static void secondWitness(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10).members()) {
            final long first = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.start(p.settings(120_000, 1, false), () -> false, off);
            await("the first producer's copy pulled", () -> p.get(Counter.PULL_TOTAL) == 1, 20_000);
            assertEquals(ShadowEntry.State.VERIFIED, p.copies(aliasOf(p.src, first)).get(0).state());
            final long second = p.m1.write(F1, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            try {
                await("the second producer's copy pulled", () -> p.get(Counter.PULL_TOTAL) == 2, 6_000);
            } catch (final AssertionError notPulled) {
                throw new AssertionError("a second producer's copy at a held position was never pulled: "
                        + notPulled.getMessage());
            }
            assertEquals(ShadowEntry.State.VERIFIED, p.copies(aliasOf(p.m1, second)).get(0).state());
            final long third = p.m2.write(F2, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.m1.write(F1, 2, ShadowKind.ALIGNED, 500, SMALL, 5, "64k");
            sleep(3 * PERIOD_MS + 500);
            assertEquals("nothing more at a witnessed position, nothing below it", 2,
                    p.get(Counter.STARTED_TOTAL));
            assertTrue("a third producer was pulled", p.copies(aliasOf(p.m2, third)).isEmpty());
            ShadowRig.green("puller second witness: F1 pulled at the held R3 position 1000; F2 there and an older"
                    + " position not candidates");
        }
    }

    @Test(timeout = 120_000)
    public void aSecondProducerAtAHeldPositionIsPulledOnce() {
        secondWitness(Set.of());
        nc("WITNESS_PULL_OFF", "a second producer's copy at a held position was never pulled",
                () -> secondWitness(Set.of(NegativeControl.WITNESS_PULL_OFF)));
    }

    /**
     * The first source (a replica's archive) also lists member 1's copy, member 1 lists its own: the copy is fetched
     * from member 1, so the position has two witnesses. Member 2's copy exists only relayed: never fetched.
     */
    static void relayed(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10).members()) {
            p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            final long f1 = p.src.write(F1, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            final long f2 = p.src.write(F2, 1, ShadowKind.ALIGNED, 2_000, SMALL, 2, "64k");
            p.m1.write(F1, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.start(p.settings(120_000, 1, false), () -> false, off);
            await("a copy pulled", () -> p.get(Counter.PULL_TOTAL) >= 1, 20_000);
            sleep(3 * PERIOD_MS);
            if (!p.copies(aliasOf(p.src, f2)).isEmpty()) {
                throw new AssertionError("a relayed copy was pulled: started " + p.get(Counter.STARTED_TOTAL));
            }
            await("two copies pulled", () -> p.get(Counter.PULL_TOTAL) >= 2, 20_000);
            assertEquals("nothing else started", 2, p.get(Counter.STARTED_TOTAL));
            assertEquals("member 1's copy, from member 1", p.m1.endpoint(),
                    p.puller.origins().of(p.copies(aliasOf(p.src, f1)).get(0)));
            assertTrue(p.get(Counter.RELAYED_SKIPPED_TOTAL) >= 2);
            ShadowRig.green("puller origins: F1 fetched from member 1 though the first source lists it too");
        }
    }

    @Test(timeout = 120_000)
    public void aRelayedCopyIsNoCandidateInSteadyState() {
        relayed(Set.of());
        nc("WITNESS_ORIGIN_IGNORED", "a relayed copy was pulled",
                () -> relayed(Set.of(NegativeControl.WITNESS_ORIGIN_IGNORED)));
    }

    /** A startup pull takes a relayed copy (a restore source) and it carries no origin. */
    @Test(timeout = 120_000)
    public void aStartupPullTakesARelayedCopyThatWitnessesNothing() {
        try (Pair p = new Pair(10).members()) {
            final long f1 = p.src.write(F1, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.puller = p.puller(p.settings(120_000, 1, false), GENESIS, () -> false, Set.of());
            final ShadowPuller.Report r = p.puller.pullOnce(alias -> 0,
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(20));
            assertEquals(r.toString(), ShadowPuller.Report.Kind.VERIFIED, r.kind());
            assertEquals(null, p.puller.origins().of(p.copies(aliasOf(p.src, f1)).get(0)));
        }
    }

    /** The completion rule alone: SYNC, or a stopped local copy of the source's length; nothing else. */
    @Test
    public void aCopyIsCompleteOnSyncOrEqualLengthsOnly() {
        assertTrue("SYNC", ShadowPuller.completeCopy(true, -1, 4_096));
        assertTrue("equal lengths without SYNC", ShadowPuller.completeCopy(false, 4_096, 4_096));
        assertFalse("short without SYNC", ShadowPuller.completeCopy(false, 4_095, 4_096));
        assertFalse("longer without SYNC", ShadowPuller.completeCopy(false, 4_097, 4_096));
        assertFalse("not stopped yet", ShadowPuller.completeCopy(false, -1, 4_096));
        assertFalse("source length unknown", ShadowPuller.completeCopy(false, 4_096, -1));
        ShadowRig.green("puller completion rule: SYNC or equal lengths only");
    }

    // ------------------------------------------------------------------------------------------------ CONFLICT

    @Test(timeout = 120_000)
    public void twoProducersDisagreeingIsAConflictThatIsKept() {
        try (Pair p = new Pair(10)) {
            final byte[] mine = payload(7);
            final byte[] theirs = payload(8);
            p.dst.raw(header(F1, 1, ShadowKind.ALIGNED, 1_000, GENESIS, mine), mine, true, -1, true);
            final ShadowHeader h = header(R3, 1, ShadowKind.ALIGNED, 1_000, GENESIS, theirs);
            p.src.raw(h, theirs, true, -1, true);
            p.start(p.settings(120_000, 1, false), () -> false, Set.of());
            await("the CONFLICT kept", () -> !p.puller.conflictKept().isEmpty(), 20_000);
            sleep(3 * PERIOD_MS + 500);
            assertEquals("never pulled again", 1, p.get(Counter.STARTED_TOTAL));
            final List<ShadowEntry> copies = p.copies(h.alias());
            assertEquals(copies.toString(), 1, copies.size());
            assertEquals(ShadowEntry.State.CONFLICT, copies.get(0).state());
            assertEquals(0, p.get(Counter.PULL_TOTAL));
            assertTrue(p.puller.contentRefused().isEmpty());
            ShadowRig.green("puller conflict: kept " + copies.get(0));
        }
    }

    // ------------------------------------------------------------------------------------------------ pullOnce

    @Test(timeout = 180_000)
    public void theStartupPullReportsWhatItTried() throws Exception {
        try (Pair p = new Pair(10)) {
            final ShadowPuller disabled = p.puller(ShadowPullSettings.disabled(), GENESIS, () -> false, Set.of());
            assertEquals("disabled", disabled.pullOnce(a -> 0, System.nanoTime()).text());
            disabled.close();

            // a target: the newest ALIGNED at or above 1500 (genesis unknown, a bootstrap)
            p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.src.write(R3, 2, ShadowKind.ALIGNED, 2_000, SMALL, 2, "64k");
            try (ShadowPuller once = p.puller(p.settings(120_000, 1, false), 0, () -> false, Set.of())) {
                final ShadowPuller.Report r = once.pullOnce(a -> a.logPosition() >= 1_500 ? 0 : -1,
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
                assertEquals(r.text(), ShadowPuller.Report.Kind.VERIFIED, r.kind());
                assertEquals(2_000, r.pulled().header().logPosition());
                assertEquals("tried 1 sources, 1 candidates, refused 0, last: VERIFIED", r.text());
            }

            // two geneses across the candidates: nothing pulled
            final byte[] other = payload(9);
            p.src.raw(header(R3, 3, ShadowKind.ALIGNED, 3_000, 777, other), other, true, -1, true);
            try (ShadowPuller once = p.puller(p.settings(120_000, 1, false), 0, () -> false, Set.of())) {
                final ShadowPuller.Report r = once.pullOnce(a -> 0, System.nanoTime()
                        + TimeUnit.SECONDS.toNanos(10));
                assertEquals(r.toString(), ShadowPuller.Report.Kind.GENESES, r.kind());
                assertEquals(Set.of(GENESIS, 777L), r.geneses());
            }

            // a copy on its way gets the time its size needs, 8 s here, past the 4 s of the call: then it is stopped
            final long big = p.src.write(R3, 4, ShadowKind.ALIGNED, 4_000, 128 << 20, 3, "4m");
            final ShadowAlias bigAlias = aliasOf(p.src, big);
            final AtomicReference<ShadowPuller.Report> result = new AtomicReference<>();
            final ShadowPuller once = p.puller(p.settings(120_000, 1, false), GENESIS, () -> false, Set.of());
            final Thread t = new Thread(() -> result.set(once.pullOnce(a -> a.logPosition() == 4_000 ? 0 : -1,
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(4))));
            final long startedNs = System.nanoTime();
            t.start();
            p.awaitDestinationProgress(16L * 1024 * 1024);
            // a silent loss (see aReplicationThatOutlivesItsBoundIsStoppedPurgedAndRetried): nothing of the source's
            // stop reaches the destination before its liveness timeout (10 s), so its own 8 s are what ends it
            p.dst.partition(true);
            p.src.stop();
            t.join(30_000);
            final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNs);
            assertTrue("the copy's size gives it 8 s: " + tookMs + " ms", tookMs >= 7_500);
            once.close();
            p.dst.partition(false);
            assertNotNull(result.get());
            assertEquals("tried 1 sources, 1 candidates, refused 0, last: TIMEOUT", result.get().text());
            await("the stopped copy purged", () -> p.copies(bigAlias).isEmpty(), 20_000);
            ShadowRig.green("puller startup pull: VERIFIED by target, GENESES refused, deadline TIMEOUT '"
                    + result.get().text() + "'");
        }
    }

    // ------------------------------------------------------------------------------------------- leader source

    /** The source is the current leader's archive: not listed, counted; listed and pulled once the leader changed. */
    static void leaderSourceSkipped(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            final AtomicReference<String> leaderArchive = new AtomicReference<>("localhost:" + p.src.controlPort);
            p.puller = p.puller(p.settings(120_000, 1, false), GENESIS, () -> false, off);
            p.puller.deferredSource(leaderArchive::get);
            p.puller.start();
            await("discovery passes with the leader source deferred",
                    () -> p.get(Counter.SOURCE_SKIPPED_LEADER_TOTAL) >= 2 || p.get(Counter.STARTED_TOTAL) > 0, 20_000);
            sleep(2 * PERIOD_MS);
            if (p.get(Counter.STARTED_TOTAL) != 0 || p.get(Counter.PULL_TOTAL) != 0) {
                throw new AssertionError("a pull was started from the leader's archive: started="
                        + p.get(Counter.STARTED_TOTAL) + " pulled=" + p.get(Counter.PULL_TOTAL));
            }
            assertTrue("skips counted", p.get(Counter.SOURCE_SKIPPED_LEADER_TOTAL) >= 2);
            assertEquals("the leader gate is a different rule", 0, p.get(Counter.SKIPPED_LEADER_TOTAL));
            leaderArchive.set(null);
            await("pulled once the source is no longer the leader's", () -> p.get(Counter.PULL_TOTAL) == 1, 20_000);
            final long skipped = p.get(Counter.SOURCE_SKIPPED_LEADER_TOTAL);
            leaderArchive.set("localhost:1"); // another member leads: the source is listed
            sleep(3 * PERIOD_MS);
            assertEquals("a different leader endpoint skips nothing", skipped,
                    p.get(Counter.SOURCE_SKIPPED_LEADER_TOTAL));
            ShadowRig.green("puller leader source: skipped " + skipped + " passes while the source was the leader's"
                    + " archive, 0 pulls, pulled after the leader changed");
        }
    }

    @Test(timeout = 120_000)
    public void theLeadersArchiveIsNeverASource() {
        leaderSourceSkipped(Set.of());
        nc("LEADER_SOURCE_SKIP_OFF", "a pull was started from the leader's archive",
                () -> leaderSourceSkipped(Set.of(NegativeControl.LEADER_SOURCE_SKIP_OFF)));
    }
    // ------------------------------------------------------------------------------------------- judged once stopped

    /** True while the destination recording {@code dst} has no stop position recorded in its catalog. */
    static boolean destinationActive(final PullRig.Node n, final long dst) {
        final long[] stop = {0};
        n.archive().listRecording(dst, (a, b, c, d, e, f, g, h, i, j, k, l, m, nn, oc, pp) -> stop[0] = g);
        return stop[0] == AeronArchive.NULL_POSITION;
    }

    /**
     * SYNC and REPLICATE_END reach the puller before the destination recording's stop position is in its catalog
     * (the archive signals the end of a replication before the recording session closes). The copy is not judged
     * then: no content refusal, the pull stays in flight and is VERIFIED once the stop is recorded. Deterministic: the
     * test owns the passes, the destination is genuinely ACTIVE mid-copy, the two signals are injected for the
     * in-flight replication.
     */
    @Test(timeout = 240_000)
    public void aCopyIsJudgedOnlyOnceItsLocalStopIsRecorded() {
        try (Pair p = new Pair(10)) {
            final long big = p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, BIG, 1, "4m");
            final ShadowAlias alias = aliasOf(p.src, big);
            p.puller = p.puller(p.settings(120_000, 1, false), GENESIS, () -> false, Set.of());
            final long[] ids = {-1, -1};
            await("a pull in flight with its destination recording", () -> {
                p.puller.pass(null);
                final Map<Long, Long> in = p.puller.inflightDestinations();
                if (in.size() == 1) {
                    final Map.Entry<Long, Long> e = in.entrySet().iterator().next();
                    ids[0] = e.getKey();
                    ids[1] = e.getValue();
                }
                return ids[1] >= 0;
            }, 30_000);
            p.awaitDestinationProgress(16L * 1024 * 1024);
            assertTrue("the destination is still recording", destinationActive(p.dst, ids[1]));
            assertEquals("a copy that may still be given up has no origin", null,
                    p.puller.origins().of(p.copies(alias).get(0)));
            p.puller.onSignal(ids[0], ids[1], 16L * 1024 * 1024, RecordingSignal.SYNC);
            p.puller.onSignal(ids[0], ids[1], AeronArchive.NULL_POSITION, RecordingSignal.REPLICATE_END);
            p.puller.pass(null);
            assertEquals("a copy without a recorded stop was judged for content: " + p.puller.lastRefusal(), 0,
                    p.refused("ACTIVE"));
            assertTrue("refused: " + p.puller.contentRefused(), p.puller.contentRefused().isEmpty());
            assertEquals("still in flight", Set.of(ids[0]), p.puller.inflightDestinations().keySet());
            await("VERIFIED once the copy completed", () -> {
                p.puller.pass(null);
                return p.get(Counter.PULL_TOTAL) == 1 || !p.puller.contentRefused().isEmpty();
            }, 120_000);
            assertTrue("refused: " + p.puller.lastRefusal(), p.puller.contentRefused().isEmpty());
            assertEquals(1, p.get(Counter.STARTED_TOTAL));
            final List<ShadowEntry> local = p.copies(alias);
            assertEquals(local.toString(), 1, local.size());
            assertEquals(ShadowEntry.State.VERIFIED, local.get(0).state());
            assertEquals("the accepted copy", p.src.endpoint(), p.puller.origins().of(local.get(0)));
            ShadowRig.green("puller judged once stopped: SYNC + REPLICATE_END before the destination's stop, 0"
                    + " content refusals, VERIFIED " + local.get(0));
        }
    }

    /**
     * The window above, without seams: two DEDICATED archives, 640 KB shadows, 80 startup pulls; none may be refused
     * for content. Statistical (about one pull in ten met the window before the fix), so it is a control run on
     * demand ({@code -Dkit.test.pull.statistical=true}), not a CI row.
     */
    @Test(timeout = 900_000)
    public void startupPullsNeverRefuseACopyForItsActiveState() {
        Assume.assumeTrue("statistical control: -Dkit.test.pull.statistical=true",
                Boolean.getBoolean("kit.test.pull.statistical"));
        final int pulls = Integer.getInteger("kit.test.pull.statistical.pulls", 80);
        final int length = 640 * 1024;
        int verified = 0;
        long active = 0;
        try (Pair p = new Pair(10)) {
            for (int i = 1; i <= pulls; i++) {
                final long pos = 1_000L * i;
                p.src.write(R3, i, ShadowKind.ALIGNED, pos, length, i, "64k");
                try (ShadowPuller once = p.puller(p.settings(120_000, 1, false), GENESIS, () -> false, Set.of())) {
                    final ShadowPuller.Report r = once.pullOnce(a -> a.logPosition() == pos ? 0 : -1,
                            System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
                    active += once.counters().refused("ACTIVE");
                    verified += r.kind() == ShadowPuller.Report.Kind.VERIFIED ? 1 : 0;
                }
            }
        }
        assertEquals("content refusals of an ACTIVE copy", 0, active);
        assertEquals("VERIFIED pulls", pulls, verified);
        ShadowRig.green("puller statistical control (" + PullRig.ARCHIVE_THREADING + "): " + verified + "/" + pulls
                + " VERIFIED, 0 ACTIVE refusals");
    }

    // ------------------------------------------------------------------------------------------- deadline per pass

    /** Deletes every segment file of {@code n}'s archive while it is stopped: the catalog keeps the descriptors. */
    static int wipeSegments(final PullRig.Node n) {
        n.stop();
        int deleted = 0;
        final File[] files = new File(n.dir, "archive").listFiles();
        for (final File f : files == null ? new File[0] : files) {
            if (f.getName().endsWith(".rec") && f.delete()) {
                deleted++;
            }
        }
        n.start(false);
        return deleted;
    }

    static ShadowPullSettings deadlineSettings(final Pair p, final int closedPort) {
        final List<ShadowPullSettings.Endpoint> sources = new ArrayList<>();
        if (closedPort > 0) {
            sources.add(new ShadowPullSettings.Endpoint("localhost", closedPort));
        }
        sources.add(new ShadowPullSettings.Endpoint("localhost", p.src.controlPort));
        return new ShadowPullSettings(sources, 5_000, 60_000, 120_000, 100, 1, Set.of(ShadowKind.ALIGNED), null,
                null);
    }

    static long timedPull(final ShadowPuller once, final long deadlineMs, final ShadowPuller.Report[] out) {
        final long t0 = System.nanoTime();
        out[0] = once.pullOnce(a -> 0, t0 + TimeUnit.MILLISECONDS.toNanos(deadlineMs));
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
    }

    /** A source that never answers (a closed port, listed first, period 5 s) fits inside a 3 s startup deadline. */
    @Test(timeout = 120_000)
    public void aSilentSourceFitsInsideTheStartupDeadline() {
        try (Pair p = new Pair(10)) {
            p.src.write(R3, 2, ShadowKind.ALIGNED, 2_000, SMALL, 2, "64k");
            final ShadowPuller.Report[] r = {null};
            try (ShadowPuller once = p.puller(deadlineSettings(p, PullRig.freeUdpPort()), GENESIS, () -> false,
                    Set.of())) {
                final long ms = timedPull(once, 3_000, r);
                assertTrue("a silent source held the startup pull " + ms + " ms against a 3000 ms deadline ("
                        + r[0].text() + ")", ms <= 3_000 + DEADLINE_SLACK_MS);
                ShadowRig.green("puller startup deadline: a silent source, " + ms + " ms against 3000 + "
                        + DEADLINE_SLACK_MS + " ms (" + r[0].text() + ")");
            }
        }
    }

    /** A source whose listing never ends (a recording every 200 ms, listed first) fits inside it as well. */
    @Test(timeout = 120_000)
    public void anEndlessListingFitsInsideTheStartupDeadline() {
        try (Pair p = new Pair(10);
             RemoteListingTest.ScriptedArchive endless = new RemoteListingTest.ScriptedArchive(p.dst.aeron(), 200,
                     Long.MAX_VALUE, "aeron:ipc?alias=x", i -> i)) {
            final ShadowPuller.Report[] r = {null};
            try (ShadowPuller once = p.puller(deadlineSettings(p, endless.port), GENESIS, () -> false, Set.of())) {
                final long ms = timedPull(once, 3_000, r);
                assertTrue("an endless listing held the startup pull " + ms + " ms against a 3000 ms deadline ("
                        + r[0].text() + ")", ms <= 3_000 + DEADLINE_SLACK_MS);
                assertEquals(1, once.counters().get(Counter.SOURCE_UNREACHABLE_TOTAL));
            }
        }
    }

    /** One structural scan of {@code n}'s catalog with a fresh instance, in ms. */
    static long oneScanMs(final PullRig.Node n, final int expectedErrors) {
        final ShadowCatalog fresh = new ShadowCatalog(n.aeron(), n.archive(), ENGINE, 0, GENESIS, new ShadowVerdicts(),
                100, ShadowRig.CLOCK, ShadowRig.TIMEOUT_NS, new ShadowCounters());
        final long s0 = System.nanoTime();
        assertEquals(expectedErrors, fresh.scan().errors());
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - s0);
    }

    /**
     * A local shadow whose segment file is gone and a silent source: the startup pull ends at its deadline, or once
     * the one structural read in progress at the deadline returned (the archive answers a replay of a missing segment
     * file only after its replay connect timeout, 5 s by default; a read in progress is not interrupted). Nothing
     * else runs past the deadline: no listing, no second read.
     */
    @Test(timeout = 120_000)
    public void aDeadLocalShadowFitsInsideTheStartupDeadline() {
        try (Pair p = new Pair(10)) {
            p.src.write(R3, 2, ShadowKind.ALIGNED, 2_000, SMALL, 2, "64k");
            p.dst.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            assertEquals(1, wipeSegments(p.dst));
            final long readMs = oneScanMs(p.dst, 1);
            final ShadowPuller.Report[] r = {null};
            try (ShadowPuller once = p.puller(deadlineSettings(p, PullRig.freeUdpPort()), GENESIS, () -> false,
                    Set.of())) {
                final long ms = timedPull(once, 3_000, r);
                final long bound = Math.max(3_000, readMs) + DEADLINE_SLACK_MS;
                assertTrue("a dead local shadow and a silent source held the startup pull " + ms + " ms against a"
                        + " 3000 ms deadline, one dead read " + readMs + " ms (" + r[0].text() + ")", ms <= bound);
                ShadowRig.green("puller startup deadline: a dead local shadow and a silent source, " + ms
                        + " ms against max(3000, one read " + readMs + ") + " + DEADLINE_SLACK_MS + " ms ("
                        + r[0].text() + ")");
            }
        }
    }

    /**
     * A source whose catalog keeps two descriptors whose segment files are gone (two producers' shadows at one
     * position), listed before a good copy of one of them (a member that lost its shadows and pulled one back holds
     * all three). The archive refuses a replication of a dead descriptor only after its replay connect timeout, and a
     * pass that starts on that refusal finds the refused descriptor still in its backoff and the other one out of it:
     * a retry that goes before the copy never tried at the same position alternates the two dead ones and starves the
     * startup pull. A candidate not yet tried goes first: the good copy is VERIFIED on the third start.
     */
    static void untriedFirst(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final byte[] a = payload(2);
            final byte[] b = payload(3);
            final ShadowHeader ha = header(R3, 2, ShadowKind.ALIGNED, 2_000, GENESIS, a);
            final ShadowHeader hb = header(F1, 2, ShadowKind.ALIGNED, 2_000, GENESIS, b);
            final long deadA = p.src.raw(ha, a, true, -1, true);
            final long deadB = p.src.raw(hb, b, true, -1, true);
            assertEquals(2, wipeSegments(p.src));
            final long good = p.src.raw(ha, a, true, -1, true);
            assertTrue("the dead descriptors are listed first", deadA < deadB && deadB < good);
            final ShadowPuller.Report[] r = {null};
            try (ShadowPuller once = p.puller(deadlineSettings(p, -1), GENESIS, () -> false, off)) {
                final long ms = timedPull(once, 30_000, r);
                if (r[0].kind() != ShadowPuller.Report.Kind.VERIFIED) {
                    throw new AssertionError("the good copy was never tried: " + r[0].text() + " in " + ms
                            + " ms, started " + once.counters().get(Counter.STARTED_TOTAL));
                }
                assertEquals("replications started: the two dead ones once each, then the good one", 3,
                        once.counters().get(Counter.STARTED_TOTAL));
                ShadowRig.green("puller untried first: two dead descriptors refused once each, the good copy VERIFIED"
                        + " in " + ms + " ms (" + r[0].text() + ")");
            }
        }
    }

    /**
     * The same two dead descriptors at a position the startup pull's target ranks first, and a good copy at an older
     * position it ranks second: a candidate being retried waits for every accepted one not yet tried, whatever its
     * rank, so the good copy is VERIFIED on the third start.
     */
    static void untriedFirstAcrossRanks(final Set<NegativeControl> off) {
        try (Pair p = new Pair(10)) {
            final byte[] a = payload(4);
            final byte[] b = payload(5);
            final byte[] g = payload(6);
            final long deadA = p.src.raw(header(R3, 2, ShadowKind.ALIGNED, 3_000, GENESIS, a), a, true, -1, true);
            final long deadB = p.src.raw(header(F1, 2, ShadowKind.ALIGNED, 3_000, GENESIS, b), b, true, -1, true);
            assertEquals(2, wipeSegments(p.src));
            final long good = p.src.raw(header(R3, 1, ShadowKind.ALIGNED, 2_000, GENESIS, g), g, true, -1, true);
            assertTrue("the dead descriptors are listed first", deadA < deadB && deadB < good);
            try (ShadowPuller once = p.puller(deadlineSettings(p, -1), GENESIS, () -> false, off)) {
                final long t0 = System.nanoTime();
                final ShadowPuller.Report r = once.pullOnce(x -> x.logPosition() == 3_000 ? 0 : 1,
                        t0 + TimeUnit.SECONDS.toNanos(30));
                final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                if (r.kind() != ShadowPuller.Report.Kind.VERIFIED) {
                    throw new AssertionError("the good copy was never tried: " + r.text() + " in " + ms
                            + " ms, started " + once.counters().get(Counter.STARTED_TOTAL));
                }
                assertEquals(2_000, r.pulled().header().logPosition());
                assertEquals("replications started: the two dead ones once each, then the good one", 3,
                        once.counters().get(Counter.STARTED_TOTAL));
                ShadowRig.green("puller untried first across ranks: two dead descriptors at the first rank refused once"
                        + " each, the good copy at the second rank VERIFIED in " + ms + " ms (" + r.text() + ")");
            }
        }
    }

    @Test(timeout = 240_000)
    public void aCandidateNotYetTriedGoesBeforeARetry() {
        untriedFirst(Set.of());
        untriedFirstAcrossRanks(Set.of());
        nc("UNTRIED_FIRST_OFF", "the good copy was never tried",
                () -> untriedFirstAcrossRanks(Set.of(NegativeControl.UNTRIED_FIRST_OFF)));
        nc("UNTRIED_FIRST_OFF", "the good copy was never tried",
                () -> untriedFirst(Set.of(NegativeControl.UNTRIED_FIRST_OFF)));
    }

    /** A dead descriptor found by the first scan of a startup pull is not read again by its later scans. */
    @Test(timeout = 120_000)
    public void aStartupPullReadsADeadShadowOnce() {
        try (Pair p = new Pair(10)) {
            p.src.write(R3, 2, ShadowKind.ALIGNED, 2_000, SMALL, 2, "64k");
            p.dst.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            assertEquals(1, wipeSegments(p.dst));
            final long scanMs = oneScanMs(p.dst, 1);
            final ShadowPuller.Report[] r = {null};
            try (ShadowPuller once = p.puller(deadlineSettings(p, -1), GENESIS, () -> false, Set.of())) {
                final long ms = timedPull(once, 60_000, r);
                assertEquals(r[0].text(), ShadowPuller.Report.Kind.VERIFIED, r[0].kind());
                assertTrue("the dead shadow was read again by the same startup pull: " + ms + " ms, one read "
                        + scanMs + " ms", ms < scanMs * 3 / 2 + DEADLINE_SLACK_MS);
                ShadowRig.green("puller startup deadline: VERIFIED in " + ms + " ms with one dead read of " + scanMs
                        + " ms");
            }
        }
    }

    /**
     * A startup pull returns on its first VERIFIED copy without another discovery: no second listing of the sources
     * and no replication started for the return to abandon. Deterministic: each pass is followed by a wait past the
     * period, so a discovery is due in the pass that VERIFIES, and the source holds a second candidate to start.
     */
    @Test(timeout = 120_000)
    public void aStartupPullDiscoversNoMoreAfterItsVerifiedCopy() {
        try (Pair p = new Pair(10)) {
            p.src.write(R3, 1, ShadowKind.ALIGNED, 1_000, SMALL, 1, "64k");
            p.src.write(R3, 2, ShadowKind.ALIGNED, 2_000, SMALL, 2, "64k");
            try (ShadowPuller once = p.puller(p.settings(120_000, 1, false), GENESIS, () -> false, Set.of())) {
                final ShadowPuller.Report r = once.pullOnce(a -> 0,
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(60), () -> sleepMs(PERIOD_MS + 100));
                assertEquals(r.text(), ShadowPuller.Report.Kind.VERIFIED, r.kind());
                assertEquals("discoveries in the startup pull", 1, once.discoveries());
                assertEquals("replications started by the startup pull", 1, once.counters().get(Counter.STARTED_TOTAL));
                assertTrue("in flight after the return: " + once.inflightDestinations(),
                        once.inflightDestinations().isEmpty());
                ShadowRig.green("puller startup: VERIFIED after 1 discovery and 1 started replication ("
                        + r.text() + ")");
            }
        }
    }

    static void sleepMs(final long ms) {
        try {
            Thread.sleep(ms);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
