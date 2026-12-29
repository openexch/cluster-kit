// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.member.ArmedWriter;
import com.openexchange.cluster.member.MemberShadowEngine;
import com.openexchange.cluster.member.MemberShadowFaults;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.MemberShadowProducer;
import com.openexchange.cluster.member.RestorableEngine;
import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.member.SnapshotMode;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.member.StateCheck;
import com.openexchange.cluster.member.StateCheckAnswer.State;
import com.openexchange.cluster.shadow.ProducerDesignation;
import com.openexchange.cluster.shadow.ShadowCounters;
import com.openexchange.cluster.shadow.ShadowHeader;
import com.openexchange.cluster.shadow.ShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowIdentitySource;
import com.openexchange.cluster.shadow.ShadowSelfCheck;
import com.openexchange.cluster.shadow.ShadowStub;
import com.openexchange.cluster.shadow.ShadowVerdicts;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.Cluster;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;

/**
 * Three real members in shadow mode, each a counting service wired as an engine does it. Their cluster snapshot is the
 * whole state, or with {@link #stubs} a stub, and then a member starts through {@link ShadowRestore}.
 */
abstract class ShadowMembers {

    static final long GENESIS = 77;
    static final int STATE_BYTES = 4_096;
    static final BuildInfo BUILD = new BuildInfo("1.2.3", "abc1234");

    @Rule
    public final TemporaryFolder temp = new TemporaryFolder();

    ThreeMemberCluster cluster;
    final Member[] members = new Member[ThreeMemberCluster.MEMBERS];

    /** A counting service in shadow mode, wired as an engine does it; its cluster snapshot is a full image as well. */
    final class Member extends ThreeMemberCluster.CountingService {
        final int id;
        final File clusterDir;
        final StateCheck check;
        final SnapshotModeSettings settings;
        final SnapshotModeCounters counters = new SnapshotModeCounters();
        final MemberShadowProducer producer;
        final MemberShadowHousekeeping hk;
        private final NodeReadiness readiness = new NodeReadiness();
        private volatile ConsensusReadiness consensus;
        private ConsensusReadiness.LeaderCheckpoint leaderOutside;
        private volatile boolean readyOutside;
        private long term = -1;
        private long termBase = -1;
        /** Added to this member's state: what a wrong apply would leave behind. */
        volatile long wrong;
        volatile boolean skipWindow;
        volatile int encodings;
        /** The position of the last image this member wrote. */
        volatile long imageAt = -1;
        volatile long encodeDelayMs;
        /** The service stands still this long in a snapshot, serving its client, as a long encoding does. */
        volatile long snapshotPauseMs;
        volatile long snapshotBeganNs;
        volatile long snapshotEndedNs;

        Member(final int id, final CountDownLatch gate, final BooleanSupplier holdJoin) {
            super(gate, holdJoin);
            this.id = id;
            clusterDir = ShadowMembers.this.cluster.clusterDir(id);
            settings = SnapshotModeSettings.parse(source("SNAPSHOT_MODE", "shadow",
                    "SHADOW_PRODUCER", "designated-follower", "SHADOW_PRODUCER_BUFFER_MB", "16",
                    "SHADOW_SCAN_PERIOD_MS", "100", "SHADOW_LEADER_REMOTE_FLOOR", "false"));
            producer = new MemberShadowProducer(new MemberShadowProducer.Host(SnapshotMode.SHADOW,
                    settings.producerSettings(), readiness, () -> readyOutside, () -> consensus, () -> leaderOutside,
                    () -> role == Cluster.Role.LEADER, () -> term, () -> termBase, () -> skipWindow, this::housekeeping,
                    () -> new MemberShadowFaults() {
                        @Override
                        public long producerSerializeDelayMs() {
                            return encodeDelayMs;
                        }
                    }, 60_000));
            producer.members(ShadowMembers.this.cluster.members());
            producer.receiverWindow(64 * 1024);
            final Map<String, Integer> archives = new TreeMap<>();
            for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
                archives.put("localhost:" + ShadowMembers.this.cluster.port(i, 4), i);
            }
            hk = new MemberShadowHousekeeping(new Engine(), clusterDir,
                    ShadowMembers.this.cluster.localArchive(id), 0, settings,
                    counters, new ShadowCounters(), new ShadowVerdicts(),
                    new ShadowHousekeeping.Counters(), () -> GENESIS, Throwable::printStackTrace)
                    .members(id, archives)
                    .journalWriter(com.openexchange.cluster.journal.WriterRecording.withoutWriter())
                    .producer(new MemberShadowHousekeeping.ProducerWiring(id, ThreeMemberCluster.MEMBERS,
                            (request, result) -> {
                                producer.onWriteResult(request, result);
                                if (result.ok()) {
                                    imageAt = request.at().logPosition();
                                }
                            }, null, false, true));
            check = new StateCheck(clusterDir, () -> GENESIS, BUILD);
            producer.stateCheck(check);
        }

        private MemberShadowHousekeeping housekeeping() {
            return hk;
        }

        private ConsensusModule.Context module() {
            return ShadowMembers.this.cluster.node(id).consensus();
        }

        @Override
        public void onStart(final Cluster c, final Image snapshot) {
            super.onStart(c, null);
            if (snapshot != null) {
                final boolean[] loaded = {false};
                final long[] stubAt = {-1};
                while (!loaded[0]) {
                    snapshot.poll((buffer, offset, length, header) -> {
                        applied = buffer.getLong(offset);
                        term = buffer.getLong(offset + 8);
                        termBase = buffer.getLong(offset + 16);
                        stubAt[0] = buffer.getLong(offset + 24);
                        loaded[0] = true;
                    }, 1);
                    c.idleStrategy().idle();
                }
                if (stubAt[0] >= 0) {
                    restore(new ShadowStub(ShadowHeader.ENGINE_MATCH, 0, GENESIS, term, stubAt[0], -1, -1));
                }
            }
            consensus = new ConsensusReadiness(module(), readiness);
            consensus.start(c.aeron());
            readiness.started();
        }

        private void restore(final ShadowStub stub) {
            restored[id] = null;
            applied = 0;
            restored[id] = new ShadowRestore(new ShadowRestore.Inputs(clusterDir,
                    ShadowMembers.this.cluster.localArchive(id), 0, stub.logPosition()), new Engine(), new Restorable(this),
                    settings, counters, new ShadowCounters(), new ShadowVerdicts(), MemberShadowFaults.NONE,
                    t -> term = t, text -> { }, ShadowRestore.StartupPull.disabled())
                    .clusterTimeUnit((unit, from) -> { })
                    .run(stub);
            termBase = ShadowRestore.termBase(clusterDir, term);
        }

        @Override
        public int doBackgroundWork(final long nowNs) {
            consensus.poll(cluster, nowNs);
            if (module().moduleStateCounter().get() != ConsensusModule.State.SNAPSHOT.code()) {
                readyOutside = readiness.ready();
                leaderOutside = consensus.leader();
            }
            producer.onBackgroundWork(nowNs, cluster.logPosition(), id);
            return super.doBackgroundWork(nowNs);
        }

        @Override
        public void onNewLeadershipTermEvent(final long leadershipTermId, final long logPosition, final long timestamp,
                                             final long termBaseLogPosition, final int leaderMemberId,
                                             final int logSessionId, final TimeUnit timeUnit, final int appVersion) {
            term = leadershipTermId;
            termBase = termBaseLogPosition;
            producer.onNewLeadershipTermEvent(leadershipTermId, leaderMemberId);
        }

        @Override
        public void onRoleChange(final Cluster.Role newRole) {
            super.onRoleChange(newRole);
            producer.onRoleChange(newRole == Cluster.Role.LEADER);
        }

        @Override
        public void onTakeSnapshot(final ExclusivePublication publication) {
            snapshotBeganNs = System.nanoTime();
            snapshotOf[id] = cluster.logPosition();
            LongWork.serving(cluster.aeron(), () -> {
                final UnsafeBuffer buffer = new UnsafeBuffer(new byte[32]);
                buffer.putLong(0, applied);
                buffer.putLong(8, term);
                buffer.putLong(16, termBase);
                buffer.putLong(24, stubs ? cluster.logPosition() : -1);
                if (stubs) {
                    buffer.putLong(0, -1);
                }
                while (publication.offer(buffer, 0, 32) < 0) {
                    cluster.idleStrategy().idle();
                }
                final long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(snapshotPauseMs);
                while (System.nanoTime() < until) {
                    java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                    LongWork.serve();
                }
                producer.onClusterAction(cluster.logPosition(), true, skipWindow, id, cluster.time(), 1, 0, applier,
                        identity);
            });
            snapshotEndedNs = System.nanoTime();
        }

        final ShadowEngine applier = new Applier(this);

        private final ShadowIdentitySource identity = (ShadowIdentitySource)Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {ShadowIdentitySource.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "genesisId" -> GENESIS;
                    case "journalEnabled" -> false;
                    case "journalSeq" -> 0L;
                    case "payloadLayoutHint" -> 3;
                    default -> throw new AssertionError(method);
                });
    }

    static SnapshotModeSettings.Source source(final String... keysAndValues) {
        final Map<String, String> values = new TreeMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            values.put(keysAndValues[i], keysAndValues[i + 1]);
        }
        return (env, property) -> values.get(env);
    }

    /** The state is the count; every session message counts one. */
    final class Applier implements ShadowEngine {
        private final Member m;

        Applier(final Member m) {
            this.m = m;
        }

        @Override
        public int engineId() {
            return ShadowHeader.ENGINE_MATCH;
        }

        @Override
        public void genesis() {
            m.applied = 0;
        }

        @Override
        public void restore(final DirectBuffer image, final int length) {
            if (undecodable[m.id] > 0) {
                undecodable[m.id]--;
                throw new IllegalStateException("injected: undecodable");
            }
            assertEquals(STATE_BYTES, length);
            m.applied = image.getLong(0);
        }

        @Override
        public int serialize(final MutableDirectBuffer to) {
            m.encodings++;
            to.setMemory(0, STATE_BYTES, (byte)0);
            to.putLong(0, m.applied + m.wrong);
            return STATE_BYTES;
        }

        @Override
        public void onSessionOpen(final long session, final long logPosition, final long timestamp,
                                  final byte[] principal) {
        }

        @Override
        public void onSessionClose(final long session, final long logPosition, final long timestamp,
                                   final CloseReason reason) {
        }

        @Override
        public boolean onSessionMessage(final long session, final long logPosition, final long timestamp,
                                        final DirectBuffer buffer, final int offset, final int length) {
            m.applied++;
            return true;
        }

        @Override
        public int onTimerEvent(final long correlationId, final long logPosition, final long timestamp) {
            return 0;
        }

        @Override
        public void onNewLeadershipTermEvent(final long term, final long logPosition, final long timestamp,
                                             final TimeUnit timeUnit, final int appVersion) {
        }
    }

    /** What a restore needs around the applier; this service has no journal and no events. */
    private static final class Restorable implements RestorableEngine {
        private final Member m;

        Restorable(final Member m) {
            this.m = m;
        }

        @Override
        public ShadowEngine applier() {
            return m.applier;
        }

        @Override
        public ShadowIdentitySource identity() {
            return m.identity;
        }

        @Override
        public MemberCompat compat() {
            return MemberCompat.fromAppVersion(m.module().appVersion());
        }

        @Override
        public void stampLogPosition(final long logPosition) {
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
            return "applied=" + m.applied;
        }

        @Override
        public boolean namesItsOwnHalt(final RuntimeException failure) {
            return false;
        }

        @Override
        public DroppedEvents dropEvents() {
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
        public RuntimeException refusesState(final Candidate state) {
            return null;
        }

        @Override
        public void stateLoaded(final LoadedState state) {
        }
    }

    static final class Engine implements MemberShadowEngine {
        @Override
        public int engineId() {
            return ShadowHeader.ENGINE_MATCH;
        }

        @Override
        public String name() {
            return "test";
        }

        @Override
        public ShadowSelfCheck selfCheck(final String logPrefix) {
            return (payload, length) -> length == STATE_BYTES;
        }

        @Override
        public JournalTail.Memory journalTail() {
            return (JournalTail.Memory)Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] {JournalTail.Memory.class}, (proxy, method, args) -> {
                        if (method.getName().equals("replayBytes")) {
                            return 0L;
                        }
                        throw new IllegalStateException("no journal here");
                    });
        }
    }

    // ------------------------------------------------------------------------------------------------ the cluster

    /** The members of the next start write stubs and restore from their images and their log. */
    boolean stubs;
    /** What each member's last restore did; null: it did not end, or there was none. */
    final ShadowRestore.Outcome[] restored = new ShadowRestore.Outcome[ThreeMemberCluster.MEMBERS];
    /** Each member's last snapshot position. */
    final long[] snapshotOf = new long[ThreeMemberCluster.MEMBERS];
    /** So many images each member cannot decode, over all its starts. */
    final int[] undecodable = new int[ThreeMemberCluster.MEMBERS];

    @Before
    public void threeMembers() throws Exception {
        cluster = new ThreeMemberCluster(temp.newFolder());
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            start(i);
        }
        cluster.awaitLeader(30_000);
        send(100);
    }

    @After
    public void close() {
        for (final Member m : running()) {
            letGo(m);
        }
        cluster.close();
    }

    void start(final int id) {
        restored[id] = null;
        cluster.newService = (gate, hold) -> members[id] = new Member(id, gate, hold);
        cluster.prunerSetup = p -> p.wake(() -> true).onWake(members[id].hk);
        cluster.start(id);
    }

    /** Ends what holds a client on the member's driver while that driver still runs: a client that loses it ends the JVM. */
    private void letGo(final Member m) {
        final SnapshotLogPruner pruner = cluster.node(m.id).pruner;
        if (pruner != null) {
            PrunerSeams.stopped(pruner);
        }
        m.hk.close();
        m.check.close();
    }

    void stop(final int id) {
        letGo(members[id]);
        cluster.stop(id);
        members[id] = null;
    }

    List<Member> running() {
        return java.util.Arrays.stream(members).filter(java.util.Objects::nonNull).toList();
    }

    void send(final int count) {
        final long expected = running().stream().mapToLong(m -> m.applied).max().orElse(0) + count;
        cluster.send(count, 32);
        ThreeMemberCluster.await("every running member to apply " + expected + ": " + cluster.describe(), 30_000,
                () -> running().stream().allMatch(m -> m.applied >= expected));
    }

    int leader() {
        return cluster.awaitLeader(30_000).id;
    }

    /** A new client session: the old one may have timed out, and one that connects during an election can hang. */
    void reconnect() {
        leader();
        cluster.reconnectClient();
    }

    int designated() {
        return ProducerDesignation.ofClusterMembers(cluster.members()).designated(leader());
    }

    void snapshot() {
        cluster.snapshot(cluster.awaitLeader(30_000), 60_000);
    }

    static void awaitWriter(final Member m) {
        ThreeMemberCluster.await("member " + m.id + " to be ready with a writer", 20_000, () -> m.readyOutside
                && ArmedWriter.isArmed(m.hk) && ArmedWriter.isIdle(m.hk));
    }
}
