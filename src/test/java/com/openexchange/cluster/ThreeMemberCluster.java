// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.ElectionState;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.driver.ext.DebugReceiveChannelEndpoint;
import io.aeron.driver.ext.DebugSendChannelEndpoint;
import io.aeron.logbuffer.Header;
import io.aeron.protocol.DataHeaderFlyweight;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;

import java.io.File;
import java.nio.ByteOrder;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * Test harness: three cluster members in one process, each with its own embedded driver, archive, consensus module
 * and one counting service, on free localhost ports under {@code baseDir}. The log runs over UDP with 64 KiB terms
 * and 64 KiB archive segments, so a few hundred small messages cross several segment boundaries and a purge really
 * removes files. Each member wires the kit's {@link SnapshotLogPruner} the way the engines do. A member can be
 * stopped and started again on its own directories.
 */
final class ThreeMemberCluster implements AutoCloseable {

    static final int MEMBERS = 3;
    static final int SEGMENT = 64 * 1024;
    private static final int PORTS_PER_MEMBER = 5;

    private final File baseDir;
    private final String members;
    private final int[] ports;
    private final Node[] nodes = new Node[MEMBERS];
    private MediaDriver clientDriver;
    private AeronCluster client;
    /** Applied to every pruner at start (the tests shorten the poll and set the bound). */
    java.util.function.Consumer<SnapshotLogPruner> prunerSetup = p -> { };
    /** Makes the service of the next member started. */
    java.util.function.BiFunction<java.util.concurrent.CountDownLatch, BooleanSupplier, CountingService> newService =
            CountingService::new;
    /**
     * False (default): each member runs Aeron's clustered media driver, the embedded driver mode. True: the media
     * driver is launched on its own and the archive and the consensus module connect to its directory as clients,
     * the way a member runs next to an external aeronmd.
     */
    boolean standAloneDriver;
    /**
     * Null (default), or the aeronmd binary each member's driver runs as, a process of its own next to the member
     * (with {@link #standAloneDriver}). {@link Node#cut} has no effect on it.
     */
    String externalDriver;
    /** True: each started member has a {@link DroppedEntries}; its finding is the fatal end of its lifecycle, if any. */
    boolean guardEntries;
    /** Null, or a new service for {@link CountingService#mirror} at each start. */
    java.util.function.Supplier<ClusteredService> mirrors;
    /** False: a member starts without the start rule of the archive boot. */
    boolean startRule = true;
    /** False: the guard is not told of the library's report that it cut the log. */
    boolean reportCuts = true;
    /** Whether a started member wires the retention floor ({@code reportWatermark}), as both engines do. */
    boolean wireRetention = true;
    /**
     * True: the archive context handed to the pruner names a driver directory that does not exist. The engines hand
     * the pruner a clone of the container's archive context, whose directory name is whatever it was when the
     * context was built; next to an external driver that is not always the driver's directory. The context's Aeron
     * client is the live one either way.
     */
    boolean staleArchiveDirectoryName;

    /** One member's components and what its service has applied. */
    static final class Node {
        final int id;
        /** Embedded mode: driver, archive and consensus module in one; null in the stand-alone driver mode. */
        ClusteredMediaDriver driver;
        /** Stand-alone driver mode: the three launched one by one, the way a member runs next to an aeronmd. */
        MediaDriver mediaDriver;
        /** With {@link ThreeMemberCluster#externalDriver}: the driver's process. */
        Process driverProcess;
        Archive archive;
        ConsensusModule module;
        ClusteredServiceContainer container;
        CountingService service;
        SnapshotLogPruner pruner;
        EngineLifecycle lifecycle;
        final List<String> log = new CopyOnWriteArrayList<>();
        final List<Integer> halts = new CopyOnWriteArrayList<>();
        final List<Throwable> errors = new CopyOnWriteArrayList<>();
        /**
         * True: the consensus agent stops at the end of the duty cycle in which it voted (Aeron places the vote and
         * enters FOLLOWER_BALLOT in one call) and stays there: its driver keeps answering, its consensus module never
         * acts again. A candidate it voted for becomes leader elect and never hears from it.
         */
        volatile boolean holdAfterVote;
        /** Set once the consensus agent is held. */
        volatile boolean held;
        volatile boolean releaseForClose;
        /**
         * Null (default): the service starts at once. Otherwise the next start's service {@code onStart} idles until
         * this latch opens, the way a long snapshot restore does: the consensus module stays in startup recovery
         * (module state INIT) until the service acknowledges its start.
         */
        volatile java.util.concurrent.CountDownLatch startGate;
        /**
         * While set, the service idles in its background work once the module is in FOLLOWER_LOG_AWAIT or
         * FOLLOWER_CATCHUP_AWAIT and does not take its "join this log", the way a service that is still applying
         * earlier log does. The module waits for it there, without a limit.
         */
        volatile boolean holdJoin;
        /** While set, this member's driver drops every UDP frame in both directions: the member is cut off. */
        volatile boolean cut;
        /** While set, this member receives nothing of the log, whoever sends it. */
        volatile boolean muteLog;
        /** The session of a log this member receives nothing of; 0: none. */
        volatile int muteLogSession;
        /** While set, this member receives no consensus message. */
        volatile boolean muteConsensus;
        /** Set by {@link ThreeMemberCluster#guardEntries} at the start; its finding ends the member. */
        DroppedEntries dropped;
        /** Called on the service thread of the next start once the guard took a term event, with the term. */
        volatile java.util.function.LongConsumer afterTerm = term -> { };
        /** Called on the consensus module's thread with each of its errors, before the guard is told. */
        volatile java.util.function.Consumer<Throwable> onModuleError = t -> { };
        /** Of the next start: the only member this one leaves the leadership to, or -1: it stands for election too. */
        int appointedLeader = -1;
        /** What the guard told its reaction. */
        final List<DroppedEntries.Finding> findings = new CopyOnWriteArrayList<>();
        /** The member version of the next start, wired as the engines do; null: Aeron's defaults, no refusal. */
        MemberCompat compat;
        /** Whose version check the next start takes from the kit; the other side accepts every version. */
        CheckedBy checkedBy = CheckedBy.BOTH;

        Node(final int id) {
            this.id = id;
        }

        boolean running() {
            return module != null;
        }

        /** The data and setup frames {@link #muteLog}, {@link #muteLogSession} and {@link #muteConsensus} name. */
        private boolean muted(final UnsafeBuffer frame, final int length) {
            if (cut) {
                return true;
            }
            if (!muteLog && muteLogSession == 0 && !muteConsensus || length < DataHeaderFlyweight.HEADER_LENGTH) {
                return false;
            }
            final int stream = frame.getInt(DataHeaderFlyweight.STREAM_ID_FIELD_OFFSET, ByteOrder.LITTLE_ENDIAN);
            return stream == ConsensusModule.Configuration.LOG_STREAM_ID_DEFAULT
                    ? muteLog || muteLogSession != 0 && muteLogSession
                            == frame.getInt(DataHeaderFlyweight.SESSION_ID_FIELD_OFFSET, ByteOrder.LITTLE_ENDIAN)
                    : muteConsensus && stream == ConsensusModule.Configuration.CONSENSUS_STREAM_ID_DEFAULT;
        }

        ConsensusModule.Context consensus() {
            return module.context();
        }

        /** In one of the two states in which a follower joins its leader's log. */
        boolean joining() {
            final long state = electionState();
            return state == ElectionState.FOLLOWER_LOG_AWAIT.code()
                    || state == ElectionState.FOLLOWER_CATCHUP_AWAIT.code();
        }

        boolean isLeader() {
            return running() && consensus().clusterNodeRoleCounter().get() == Cluster.Role.LEADER.code();
        }

        long electionState() {
            return consensus().electionStateCounter().get();
        }

        /** The term this member is in: 0 only when the first ballot of a new cluster found a leader. */
        long leadershipTermId() {
            return consensus().leadershipTermIdCounter().get();
        }

        boolean logged(final String text) {
            return log.stream().anyMatch(l -> l.contains(text));
        }
    }

    /** Which component of a member asks the kit's validator ({@link Node#checkedBy}). */
    enum CheckedBy { BOTH, SERVICE_ONLY, NONE }

    /** The consensus module's idle strategy, with the {@link Node#holdAfterVote} hold. */
    static final class HoldingIdleStrategy implements IdleStrategy {
        private final Node node;
        private final BackoffIdleStrategy delegate = new BackoffIdleStrategy();

        HoldingIdleStrategy(final Node node) {
            this.node = node;
        }

        @Override
        public void idle(final int workCount) {
            delegate.idle(workCount);
            hold();
        }

        @Override
        public void idle() {
            delegate.idle();
            hold();
        }

        @Override
        public void reset() {
            delegate.reset();
        }

        private void hold() {
            while (node.holdAfterVote && node.module != null
                    && node.electionState() == ElectionState.FOLLOWER_BALLOT.code()) {
                node.held = true;
                if (node.releaseForClose) {
                    // the close has already told the agent runner to stop: give it time to, so no duty cycle runs
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
                    return;
                }
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
        }
    }

    /** Counts session messages; the snapshot is the count. */
    static class CountingService implements ClusteredService {
        volatile long applied;
        volatile long lastPosition;
        /** Of every message applied since genesis, by its position and time: two members with one log have one value. */
        volatile long digest;
        /** Null, or what each entry and each snapshot asks first, as the engines wire it. */
        DroppedEntries dropped;
        java.util.function.LongConsumer afterTerm = term -> { };
        /** Null, or a service that gets every callback after this one and writes the snapshots instead of it. */
        ClusteredService mirror;
        /** Called inside the next snapshot, after the state is written. */
        volatile Runnable inSnapshot;
        volatile Cluster.Role role = Cluster.Role.FOLLOWER;
        volatile Cluster cluster;
        /** The session of the current leader's log. */
        volatile int logSession;
        private final java.util.concurrent.CountDownLatch startGate;

        private final BooleanSupplier holdJoin;
        private boolean holding;

        CountingService(final java.util.concurrent.CountDownLatch startGate, final BooleanSupplier holdJoin) {
            this.startGate = startGate;
            this.holdJoin = holdJoin;
        }

        @Override
        public int doBackgroundWork(final long nowNs) {
            if (holding) {
                return 0; // called again from the idle below
            }
            holding = true;
            try {
                while (holdJoin.getAsBoolean()) {
                    cluster.idleStrategy().idle(); // keeps the service's client alive
                }
            } finally {
                holding = false;
            }
            return 0;
        }

        @Override
        public void onStart(final Cluster cluster, final Image snapshotImage) {
            this.cluster = cluster;
            if (startGate != null) {
                // idle through the cluster's idle strategy, as a restore does: it keeps the service's client alive
                while (startGate.getCount() > 0) {
                    cluster.idleStrategy().idle();
                }
            }
            if (mirror != null) {
                mirror.onStart(cluster, snapshotImage);
            } else if (snapshotImage != null) {
                final long[] loaded = {-1};
                while (loaded[0] < 0 && !snapshotImage.isEndOfStream()) {
                    snapshotImage.poll((buffer, offset, length, header) -> {
                        loaded[0] = buffer.getLong(offset);
                        digest = buffer.getLong(offset + Long.BYTES);
                    }, 1);
                    cluster.idleStrategy().idle();
                }
                applied = Math.max(0, loaded[0]);
            }
            if (dropped != null) {
                dropped.startedAt(cluster.logPosition());
            }
        }

        private void entry() {
            if (dropped != null) {
                dropped.entry(cluster.logPosition());
            }
        }

        @Override
        public void onNewLeadershipTermEvent(final long leadershipTermId, final long logPosition, final long timestamp,
                                             final long termBaseLogPosition, final int leaderMemberId,
                                             final int logSessionId, final TimeUnit timeUnit, final int appVersion) {
            logSession = logSessionId;
            if (dropped != null) {
                dropped.newTerm(leadershipTermId, termBaseLogPosition, logPosition);
                afterTerm.accept(leadershipTermId);
            }
        }

        @Override
        public void onSessionOpen(final ClientSession session, final long timestamp) {
            entry();
            if (mirror != null) {
                mirror.onSessionOpen(session, timestamp);
            }
        }

        @Override
        public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason closeReason) {
            entry();
            if (mirror != null) {
                mirror.onSessionClose(session, timestamp, closeReason);
            }
        }

        @Override
        public void onSessionMessage(final ClientSession session, final long timestamp, final DirectBuffer buffer,
                                     final int offset, final int length, final Header header) {
            entry();
            if (mirror != null) {
                mirror.onSessionMessage(session, timestamp, buffer, offset, length, header);
            }
            digest = digest * 31 + (timestamp ^ header.position());
            applied++;
            lastPosition = header.position();
        }

        @Override
        public void onTimerEvent(final long correlationId, final long timestamp) {
            entry();
        }

        @Override
        public void onTakeSnapshot(final ExclusivePublication snapshotPublication) {
            if (dropped != null) {
                dropped.check();
            }
            if (mirror != null) {
                mirror.onTakeSnapshot(snapshotPublication);
            } else {
                final UnsafeBuffer buffer = new UnsafeBuffer(new byte[2 * Long.BYTES]);
                buffer.putLong(0, applied);
                buffer.putLong(Long.BYTES, digest);
                while (snapshotPublication.offer(buffer, 0, 2 * Long.BYTES) < 0) {
                    cluster.idleStrategy().idle();
                }
            }
            final Runnable hook = inSnapshot;
            if (hook != null) {
                inSnapshot = null;
                hook.run();
            }
            if (dropped != null) {
                dropped.check();
            }
        }

        @Override
        public void onRoleChange(final Cluster.Role newRole) {
            role = newRole;
            if (dropped != null) {
                dropped.check();
            }
        }

        @Override
        public void onTerminate(final Cluster cluster) {
        }
    }

    ThreeMemberCluster(final File baseDir) {
        this(baseDir, freePorts(MEMBERS * PORTS_PER_MEMBER));
    }

    /** The engines' layout, which a replica expects: member {@code i} at {@code portBase + i * stride}. */
    static int[] enginePorts(final int portBase, final int stride) {
        final int[] offsets = {2, 3, 4, 5, 1}; // ingress, consensus, log, catch-up, archive
        final int[] out = new int[MEMBERS * PORTS_PER_MEMBER];
        for (int i = 0; i < out.length; i++) {
            out[i] = portBase + i / PORTS_PER_MEMBER * stride + offsets[i % PORTS_PER_MEMBER];
        }
        return out;
    }

    ThreeMemberCluster(final File baseDir, final int[] ports) {
        this.baseDir = baseDir;
        this.ports = ports;
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < MEMBERS; i++) {
            sb.append(i);
            for (int p = 0; p < PORTS_PER_MEMBER; p++) {
                sb.append(",localhost:").append(port(i, p));
            }
            sb.append('|');
        }
        members = sb.substring(0, sb.length() - 1);
        for (int i = 0; i < MEMBERS; i++) {
            nodes[i] = new Node(i);
        }
    }

    int port(final int member, final int slot) {
        return ports[member * PORTS_PER_MEMBER + slot];
    }

    /** The consensus endpoint port of {@code member} (slot 1 of the member string). */
    int consensusPort(final int member) {
        return port(member, 1);
    }

    String members() {
        return members;
    }

    Node node(final int id) {
        return nodes[id];
    }

    File memberDir(final int id) {
        return new File(baseDir, "member" + id);
    }

    String aeronDir(final int id) {
        return new File(memberDir(id), "driver").getAbsolutePath();
    }

    File clusterDir(final int id) {
        return new File(memberDir(id), "cluster");
    }

    /** The member's own clients of its archive: the owner credential, as the engines' own clients present it. */
    AeronArchive.Context localArchive(final int id) {
        return new AeronArchive.Context()
                .controlRequestChannel("aeron:ipc")
                .controlResponseChannel("aeron:ipc")
                .credentialsSupplier(ArchiveCredentialsRig.OWNER.archiveSupplier())
                .aeronDirectoryName(aeronDir(id));
    }

    void startAll() {
        for (int i = 0; i < MEMBERS; i++) {
            start(i);
        }
    }

    /** Start (or start again, on the same directories) one member; {@code lifecycle} may be null. */
    Node start(final int id) {
        return start(id, null);
    }

    Node start(final int id, final EngineLifecycle lifecycle) {
        final Node n = nodes[id];
        n.lifecycle = lifecycle;
        n.holdAfterVote = false;
        n.held = false;
        n.releaseForClose = false;
        n.service = newService.apply(n.startGate, () -> n.holdJoin && n.joining());
        if (mirrors != null) {
            n.service.mirror = mirrors.get();
        }
        final File clusterDir = clusterDir(id);
        if (guardEntries) {
            if (startRule) {
                startRule(n, clusterDir);
            }
            n.dropped = new DroppedEntries(clusterDir, org.agrona.concurrent.SystemNanoClock.INSTANCE, f -> {
                n.findings.add(f);
                if (lifecycle != null) {
                    lifecycle.fatal(EngineLifecycle.EXIT_FATAL, "CRITICAL: this member holds dropped entries: " + f);
                }
            }, why -> {
                n.log.add("CRITICAL: " + why);
                if (lifecycle != null) {
                    lifecycle.fatal(EngineLifecycle.EXIT_FATAL, why);
                }
            }, n.log::add).start();
            n.service.dropped = n.dropped;
            n.service.afterTerm = n.afterTerm;
        }
        final MediaDriver.Context driverContext = new MediaDriver.Context()
                .aeronDirectoryName(aeronDir(id))
                .threadingMode(ThreadingMode.SHARED)
                .sharedIdleStrategy(new BackoffIdleStrategy())
                .receiveChannelEndpointSupplier((udpChannel, dispatcher, statusIndicator, context) ->
                        new DebugReceiveChannelEndpoint(udpChannel, dispatcher, statusIndicator, context,
                                (address, buffer, length) -> n.muted(buffer, length), (address, buffer, length) -> n.cut))
                .sendChannelEndpointSupplier((udpChannel, statusIndicator, context) ->
                        new DebugSendChannelEndpoint(udpChannel, statusIndicator, context,
                                (address, buffer, length) -> n.cut, (address, buffer, length) -> n.cut))
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true);
        final Archive.Context archiveContext = new Archive.Context()
                .aeronDirectoryName(aeronDir(id))
                .archiveDir(new File(memberDir(id), "archive"))
                .archiveId(1_000 + id) // by itself the first id of each driver, the same for all: the kit goes by it
                .controlChannel("aeron:udp?endpoint=localhost:" + port(id, 4))
                .localControlChannel("aeron:ipc")
                // a protected member archive, as the engines run it: the owner key for the member's own clients,
                // the REPLICA key for a peer (replication from it, the catch-up watchdog's and the follower floor's
                // read of its log start); anything else is rejected at connect
                .authenticatorSupplier(ArchiveCredentialsRig.authenticator())
                .archiveClientContext(new AeronArchive.Context()
                        .controlResponseChannel("aeron:udp?endpoint=localhost:0")
                        .credentialsSupplier(ArchiveCredentialsRig.PEER.archiveSupplier()))
                .replicationChannel("aeron:udp?endpoint=localhost:0")
                .recordingEventsEnabled(false)
                .segmentFileLength(SEGMENT)
                .errorHandler(n.errors::add)
                .threadingMode(ArchiveThreadingMode.SHARED);
        final ConsensusModule.Context consensusContext = new ConsensusModule.Context()
                .maxConcurrentSessions(1_000) // a client whose leader is gone leaves its session until it times out
                .aeronDirectoryName(aeronDir(id))
                .clusterMemberId(id)
                .clusterMembers(members)
                .clusterDir(clusterDir)
                .archiveContext(localArchive(id))
                .logChannel("aeron:udp?term-length=64k")
                .ingressChannel("aeron:udp")
                .replicationChannel("aeron:udp?endpoint=localhost:0")
                .serviceCount(1)
                .idleStrategySupplier(() -> new HoldingIdleStrategy(n))
                .electionTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                .appointedLeaderId(n.appointedLeader)
                .errorHandler(n.errors::add);
        final ClusteredServiceContainer.Context serviceContext = new ClusteredServiceContainer.Context()
                .aeronDirectoryName(aeronDir(id))
                .archiveContext(localArchive(id))
                .clusterDir(clusterDir)
                .clusteredService(n.service)
                .serviceId(0)
                .idleStrategySupplier(BackoffIdleStrategy::new)
                .errorHandler(n.errors::add);
        if (n.dropped != null && reportCuts) {
            final DroppedEntries dropped = n.dropped;
            consensusContext.errorHandler(t -> {
                n.errors.add(t);
                n.onModuleError.accept(t);
                dropped.onError(t);
            });
        }
        if (n.compat != null) {
            final org.agrona.ErrorHandler toLifecycle = t -> {
                n.errors.add(t);
                lifecycle.onError(t, false);
            };
            consensusContext.errorHandler(toLifecycle);
            serviceContext.errorHandler(toLifecycle);
            MemberCompat.install(consensusContext, List.of(serviceContext), n.compat,
                    MemberCompat.fatalOnRefusal(lifecycle, new BuildInfo("1.0", "abc1234")));
            if (n.checkedBy != CheckedBy.BOTH) {
                consensusContext.appVersionValidator((own, other) -> true);
            }
            if (n.checkedBy == CheckedBy.NONE) {
                serviceContext.appVersionValidator((own, other) -> true);
            }
        }
        if (lifecycle != null) {
            // as the engines wire it
            consensusContext.terminationHook(lifecycle::onClusterTermination);
            serviceContext.terminationHook(lifecycle::onClusterTermination);
        }
        if (standAloneDriver) {
            if (externalDriver != null) {
                n.driverProcess = launchDriver(id);
            } else {
                n.mediaDriver = MediaDriver.launch(driverContext);
            }
            n.archive = Archive.launch(archiveContext);
            n.module = ConsensusModule.launch(consensusContext);
        } else {
            n.driver = ClusteredMediaDriver.launch(driverContext, archiveContext, consensusContext);
            n.module = n.driver.consensusModule();
        }
        if (lifecycle != null) {
            lifecycle.watchQuorum(n.consensus(), ArchiveCredentialsRig.PEER.archiveSupplier());
        }
        n.container = ClusteredServiceContainer.launch(serviceContext);
        // the engines' wiring: one pruner per member, caught-up gate, the retention report on the leader
        final ClusteredServiceContainer.Context cc = n.container.context();
        final CountingService service = n.service;
        final AeronArchive.Context prunerArchive = cc.archiveContext().clone();
        if (staleArchiveDirectoryName) {
            prunerArchive.aeronDirectoryName(new File(baseDir, "no-such-driver-" + id).getAbsolutePath());
        }
        n.pruner = new SnapshotLogPruner(clusterDir, prunerArchive, cc.clusterId(),
                () -> true);
        if (wireRetention) {
            n.pruner.reportWatermark(ClusterMemberPositions.from(cc.aeron(), cc),
                    () -> service.role == Cluster.Role.LEADER, ArchiveCredentialsRig.PEER.archiveSupplier());
        }
        prunerSetup.accept(n.pruner);
        n.pruner.start();
        return n;
    }

    /** An aeronmd on the member's driver directory; returns once it has written its counters file. */
    /** Only what comes before the library in a start of {@code id}. */
    void startRule(final int id) {
        startRule(nodes[id], clusterDir(id));
    }

    /** What the archive boot of an engine does before a start. */
    private void startRule(final Node n, final File clusterDir) {
        final File archiveDir = new File(memberDir(n.id), "archive");
        if (!ArchiveCatalogFile.file(archiveDir).exists()) {
            return;
        }
        final String needsRepair;
        try {
            needsRepair = DroppedEntriesStart.apply(clusterDir, ArchiveCatalogFile.read(archiveDir), n.log::add);
        } catch (final java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        if (needsRepair != null) {
            throw new IllegalStateException(DroppedEntriesStart.NEEDS_REPAIR + " " + needsRepair);
        }
    }

    private Process launchDriver(final int id) {
        final ProcessBuilder b = new ProcessBuilder(externalDriver).redirectErrorStream(true)
                .redirectOutput(new File(baseDir, "aeronmd-" + id + ".log"));
        b.environment().putAll(java.util.Map.of("AERON_DIR", aeronDir(id), "AERON_THREADING_MODE", "SHARED",
                "AERON_SHARED_IDLE_STRATEGY", "backoff", "AERON_DIR_DELETE_ON_START", "true",
                "AERON_DIR_DELETE_ON_SHUTDOWN", "true"));
        try {
            org.agrona.IoUtil.delete(new File(aeronDir(id)), true);
            final Process p = b.start();
            await("the external driver of member " + id, 20_000, () -> {
                if (!p.isAlive()) {
                    throw new AssertionError("aeronmd ended with " + p.exitValue());
                }
                try (CountersFile file = CountersFile.open(aeronDir(id))) {
                    return file.driverAlive(System.currentTimeMillis(), 5_000);
                } catch (final RuntimeException notYet) {
                    return false;
                }
            });
            return p;
        } catch (final java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** Stop one member: its position on disk is what a killed member restarts from. */
    void stop(final int id) {
        final Node n = nodes[id];
        if (n.dropped != null) {
            n.dropped.close();
            n.dropped = null;
        }
        if (n.pruner != null) {
            n.pruner.stop();
        }
        if (n.lifecycle != null) {
            n.lifecycle.onClusterTermination();
            n.lifecycle.awaitStop();
        }
        if (n.held && n.module != null) {
            // a held consensus agent is released only once its runner was told to stop (see HoldingIdleStrategy)
            final ConsensusModule module = n.module;
            final Thread release = new Thread(() -> {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
                n.releaseForClose = true;
            }, "release-member" + id);
            release.start();
            CloseHelper.close(module);
        }
        CloseHelper.closeAll(n.container, n.module, n.archive, n.mediaDriver, n.driver);
        if (n.driverProcess != null) {
            n.driverProcess.destroy();
            try {
                if (!n.driverProcess.waitFor(10, TimeUnit.SECONDS)) {
                    n.driverProcess.destroyForcibly().waitFor();
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            n.driverProcess = null;
        }
        n.container = null;
        n.module = null;
        n.archive = null;
        n.mediaDriver = null;
        n.driver = null;
        n.pruner = null;
    }

    Node leader() {
        for (final Node n : nodes) {
            if (n.isLeader() && n.electionState() == ElectionState.CLOSED.code()) {
                return n;
            }
        }
        return null;
    }

    Node awaitLeader(final long timeoutMs) {
        final Node[] found = new Node[1];
        await("a leader", timeoutMs, () -> (found[0] = leader()) != null);
        return found[0];
    }

    /** The client runs on its own driver so no member's stop takes it down. */
    AeronCluster client() {
        final String dir = new File(baseDir, "client-driver").getAbsolutePath();
        if (clientDriver == null) {
            clientDriver = MediaDriver.launch(new MediaDriver.Context()
                    .aeronDirectoryName(dir)
                    .threadingMode(ThreadingMode.SHARED)
                    .sharedIdleStrategy(new BackoffIdleStrategy())
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true));
        }
        if (client == null) {
            final StringBuilder ingress = new StringBuilder();
            for (int i = 0; i < MEMBERS; i++) {
                ingress.append(i).append("=localhost:").append(port(i, 0)).append(i < MEMBERS - 1 ? "," : "");
            }
            client = AeronCluster.connect(new AeronCluster.Context()
                    .aeronDirectoryName(dir)
                    .ingressChannel("aeron:udp")
                    .ingressEndpoints(ingress.toString())
                    .egressChannel("aeron:udp?endpoint=localhost:0")
                    .egressListener((clusterSessionId, timestamp, buffer, offset, length, header) -> { })
                    .messageTimeoutNs(TimeUnit.SECONDS.toNanos(20)));
        }
        return client;
    }

    /**
     * Send the messages, in this order on one stream, to the member's consensus endpoint, then keep the sender open
     * until {@code done}.
     */
    void sendToConsensus(final int member, final BooleanSupplier done, final DirectBuffer... messages) {
        final String dir = new File(baseDir, "sender-driver").getAbsolutePath();
        try (MediaDriver driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(dir)
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
             Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));
             Publication out = aeron.addExclusivePublication("aeron:udp?term-length=64k|endpoint=localhost:"
                     + consensusPort(member), ConsensusModule.Configuration.consensusStreamId())) {
            for (final DirectBuffer message : messages) {
                await("the message to be sent", 20_000, () -> out.offer(message, 0, message.capacity()) > 0);
            }
            try {
                await("member " + member + " to act on the message", 20_000, done);
            } catch (final AssertionError e) {
                throw new AssertionError(e.getMessage() + ": " + describe(), e);
            }
        }
    }

    /** Drop the client session; the next {@link #send} connects again and finds the current leader. */
    void reconnectClient() {
        CloseHelper.quietClose(client);
        client = null;
    }

    /** Send {@code count} messages of {@code size} bytes through the cluster client. */
    void send(final int count, final int size) {
        final AeronCluster c = client();
        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[size]);
        for (int i = 0; i < count; i++) {
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            long result;
            while ((result = c.offer(buffer, 0, size)) < 0) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("ingress offer timed out at message " + i + " (offer result "
                            + result + "): " + describe());
                }
                c.pollEgress();
                Thread.yield();
            }
            if ((i & 15) == 0) {
                c.pollEgress();
                c.sendKeepAlive();
            }
        }
    }

    /** Every member's role, election state and errors, for a failure message. */
    String describe() {
        final StringBuilder sb = new StringBuilder();
        for (final Node n : nodes) {
            sb.append("member ").append(n.id);
            if (n.running()) {
                sb.append(n.isLeader() ? " leader" : " follower").append(" election state ")
                        .append(n.electionState()).append(" term ").append(n.leadershipTermId()).append(" elections ").append(n.consensus().electionCounter().get())
                        .append(" applied ").append(n.service.applied);
            } else {
                sb.append(" stopped");
            }
            sb.append(" errors ").append(n.errors).append("; ");
        }
        return sb.toString();
    }

    /** Ask the leader's consensus module for a snapshot and wait for its snapshot counter to move. */
    void snapshot(final Node leader, final long timeoutMs) {
        final ConsensusModule.Context ctx = leader.consensus();
        final long before = ctx.snapshotCounter().get();
        final AtomicCounter toggle = ClusterControl.findControlToggle(ctx.aeron().countersReader(), ctx.clusterId());
        await("the control toggle to be neutral", timeoutMs,
                () -> ClusterControl.ToggleState.get(toggle) == ClusterControl.ToggleState.NEUTRAL);
        if (!ClusterControl.ToggleState.SNAPSHOT.toggle(toggle)) {
            throw new IllegalStateException("the snapshot toggle was refused");
        }
        await("the snapshot", timeoutMs, () -> ctx.snapshotCounter().get() > before);
    }

    /** Start and stop position of {@code id}'s log recording, read from its own archive. */
    long[] logExtent(final int id) {
        final long recordingId;
        try (RecordingLog recordingLog = new RecordingLog(clusterDir(id), false)) {
            recordingId = recordingLog.findLastTermRecordingId();
        }
        final long[] extent = {-1, -1};
        try (AeronArchive archive = AeronArchive.connect(localArchive(id))) {
            archive.listRecording(recordingId, (controlSessionId, correlationId, id1, startTimestamp, stopTimestamp,
                    startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength,
                    sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) -> {
                extent[0] = startPosition;
                extent[1] = stopPosition;
            });
            if (extent[1] == AeronArchive.NULL_POSITION) {
                extent[1] = archive.getRecordingPosition(recordingId);
            }
        }
        return extent;
    }

    /** {@link LogExtent#clusterEnd} of a running member, through its own archive. */
    long clusterEnd(final int id) {
        try (AeronArchive archive = AeronArchive.connect(localArchive(id))) {
            return LogExtent.clusterEnd(archive, clusterDir(id));
        }
    }

    static void await(final String what, final long timeoutMs, final BooleanSupplier condition) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out after " + timeoutMs + " ms waiting for " + what);
            }
            try {
                Thread.sleep(20);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted waiting for " + what);
            }
        }
    }

    @Override
    public void close() {
        CloseHelper.quietClose(client);
        client = null;
        for (int i = 0; i < MEMBERS; i++) {
            if (nodes[i].running()) {
                try {
                    stop(i);
                } catch (final RuntimeException e) {
                    e.printStackTrace();
                }
            }
        }
        CloseHelper.quietClose(clientDriver);
        clientDriver = null;
    }

    /** Below the ephemeral range: a released {@code bind(0)} port can go to a member started first ({@link TestPorts}). */
    static int[] freePorts(final int n) {
        return TestPorts.freeUdpPorts(n);
    }
}
