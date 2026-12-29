// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowCounters;
import com.openexchange.cluster.shadow.ShadowFloor;
import com.openexchange.cluster.shadow.ShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowPullSettings;
import com.openexchange.cluster.shadow.ShadowPuller;
import com.openexchange.cluster.shadow.ShadowRetention;
import com.openexchange.cluster.shadow.ShadowVerdicts;
import com.openexchange.cluster.shadow.StubPeek;
import io.aeron.Aeron;
import io.aeron.cluster.ConsensusModule;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.agrona.CloseHelper;
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.SystemNanoClock;

import java.io.File;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * The member side of the floor, wired in BOTH {@code SNAPSHOT_MODE}s: the {@link ShadowFloor} the
 * pruner purges behind, its precondition (the newest group's service payload kind, read here with {@link StubPeek}:
 * a FULL image answers P_cm, today's pruning; a stub answers the floor's own table; unreadable answers 0), and the wake hook
 * ({@code SnapshotLogPruner.onWake}) that runs the kit's {@link ShadowHousekeeping} (catalog scan, paced deep reads,
 * {@link ShadowRetention}, the journal tail behind {@code skipSafe}, read only when the floor will ask for it) on the
 * PRUNER thread. Everything archive-facing is
 * built lazily on that thread, with its own archive client, so nothing here touches the service thread.
 *
 * <p>Fail closed: until the catalog exists (no ADOPT yet: a catalog with {@code genesisId 0} would not mark another
 * genesis FOREIGN, so it must not feed a floor; or the one-purge-owner rule refused) the floor has no scan and
 * answers UNKNOWN, which purges nothing. A hook failure is reported by the pruner as CRITICAL and retried next wake.
 * The floor's suppliers read P_cm from {@code RecordingLog} (read side) and the log start from the archive on every
 * call, never from memory; the payload kind is cached by recording id (a stopped recording's bytes never
 * change).</p>
 *
 * <p>Ownership: {@link #close} (from {@code onTerminate}) releases the archive's one purge owner. The pruner
 * thread may be inside {@link #run} at that moment ({@code SnapshotLogPruner.stop} does not join), so both take one
 * lock: a close that finds the hook running marks it closed and the hook releases on its way out; a closed
 * housekeeping never builds again. A same-JVM restart of the member therefore re-registers.</p>
 *
 * <p>The puller (with {@code SHADOW_PULL_SOURCES} set): one {@link ShadowPuller} thread
 * ({@code shadow-puller-core-<memberId>}) started by the first wake after the ADOPT (the genesis it filters on is
 * the recorded one) and closed with the housekeeping (from {@code onTerminate}). It reads the service's role through
 * {@code leaderNow} only: while this node leads, it lists and pulls nothing and aborts what is in flight. A pulled
 * copy reaches the floor and retention only after its local deep read (the next catalog scan sees it). A member
 * passes the puller the current leader's archive endpoint ({@link #leaderArchiveEndpoint}): a discovery pass skips it,
 * so nobody replicates from the leader's archive while it leads.</p>
 *
 * <p>The follower producer's writer ({@link #producer}, shadow mode only): armed once by the first wake after the ADOPT
 * that has a catalog scan, with this producer's identity {@code F<memberId>} and the replica's seeding rule (the seq
 * over header-bearing copies and header-less TOO_SHORT aliases of this producer, the position over its usable copies
 * only), its own archive client and one image buffer; published through a volatile the service reads in its guard. After
 * every scan the kit's {@link CrashedWriteSweep} purges this producer's crashed writes
 * (through retention), and under {@code two-producers} the floor-side {@link WitnessAlarm} raises its CRITICAL line on
 * every member when the newest ALIGNED position has had fewer than two producers for longer than its window.
 * {@link #close} closes the writer thread (aborting a write in flight) before the archive clients.</p>
 *
 * <p>The leader's remote floor ({@link #leaderRemoteFloor}, shadow mode with {@code SHADOW_PULL_SOURCES} and
 * {@code SHADOW_LEADER_REMOTE_FLOOR}): every member's kit {@code FloorAttestor} publishes, after each scan, what its
 * archive holds VERIFIED (one marker recording, its alias the content); while this node LEADS the kit's
 * {@code RemoteFloor} lists the other members' markers over their archive control channels (no pull, no replay, nothing
 * recorded here) and the floor purges behind {@code max(local floor, remote floor)}. A leader that purged
 * so and restarts has a stub, a log that starts above 0 and no shadow: {@link ShadowRestore} rule 3b pulls one before
 * anything is restored, and halts and says why when no source answers (virtual genesis is refused on a log that
 * does not start at 0).</p>
 */
public final class MemberShadowHousekeeping implements com.openexchange.cluster.SnapshotLogPruner.WakeHook, AutoCloseable {

    private final MemberShadowEngine engine;
    private final File clusterDir;
    private final com.openexchange.cluster.RecordingLogReader recordingLog;
    private final AeronArchive.Context archiveContext;
    private final int clusterId;
    private final SnapshotModeSettings settings;
    private final SnapshotModeCounters snapshotModeCounters;
    private final ShadowCounters shadowCounters;
    private final ShadowVerdicts verdicts;
    private final ShadowHousekeeping.Counters counters;
    private final LongSupplier genesisId;
    private final org.agrona.ErrorHandler fatalErrors;
    private final NanoClock clock = SystemNanoClock.INSTANCE;
    private final ShadowFloor floor;
    private final ShadowPullSettings pullSettings;
    private final String responseHost;
    /** What the puller and the remote floor present to a source archive; null only while the pull is disabled. */
    private final io.aeron.security.CredentialsSupplier peerCredentials;
    private final java.util.function.BooleanSupplier leaderNow;
    private final String pullerThreadName;
    private volatile ShadowPuller puller;

    private static final long NEVER = Long.MIN_VALUE;
    private static final long LOOK_TIMEOUT_MS = 2_000;

    /** A read of the journal's tail and the writer's recording ({@link WriterRecording#generation}) it was made under. */
    private record ReadTail(JournalTail.Result result, long generation) {
    }

    private static final JournalTail.Result NOT_LISTED = new JournalTail.Unknown("this member's own journal writer has no"
            + " recording in the archive's list, so an older recording can reach numbers this member has not written");

    private volatile ReadTail journal = new ReadTail(new JournalTail.Unknown("not read yet"), 0);
    /** Null until the engine says which ({@link #journalWriter}): the tail is then not known. */
    private volatile com.openexchange.cluster.journal.WriterRecording writerRecording;
    /** The floor asks for the tail and {@link #NOT_LISTED} is the answer. */
    private volatile boolean tailNotListed;
    private long lastJournalReadNs = NEVER;
    /**
     * What the periodic journal tail reads delivered so far, by recording: a later read replays only what was recorded
     * since. Touched only inside {@link #run} (the pruner thread, under {@link #lock}).
     */
    private final JournalTail.Memory journalTail;
    /** The member's one tail read budget ({@link #tailReadBudget(TailReadBudget)}); its own from the settings if unset. */
    private volatile com.openexchange.cluster.journal.TailReadBudget tailReadBudget;
    private AeronArchive archive;
    private ShadowRetention retention;
    private ShadowHousekeeping housekeeping;
    private String lastRefusal;
    private final ReentrantLock lock = new ReentrantLock();
    private volatile boolean closed;
    private long peekedRecordingId = Long.MIN_VALUE;
    /** The length of that recording. */
    private long peekedBytes;

    /** Builds the member's writer (production: the kit's public constructor; a test seam swaps a faulty one in). */
    @FunctionalInterface
    public interface WriterFactory {
        com.openexchange.cluster.shadow.ShadowWriter create(Aeron aeron, AeronArchive archive,
                                                            com.openexchange.cluster.shadow.ShadowProducer producer,
                                                            com.openexchange.cluster.shadow.ShadowSelfCheck selfCheck,
                                                            String ipcTermLength, NanoClock clock, long connectTimeoutNs,
                                                            long offerTimeoutNs, long recordTimeoutNs,
                                                            long initialProducerSeq, long initialLastWrittenPosition,
                                                            ShadowCounters counters);

        WriterFactory PRODUCTION = com.openexchange.cluster.shadow.ShadowWriter::new;
    }

    /** The producer wiring; null: this member arms no writer (off mode, {@code SHADOW_PRODUCER=none}, unit tests). */
    public record ProducerWiring(int memberId, int members,
                          com.openexchange.cluster.shadow.ShadowWriterThread.ShadowWriteListener listener,
                          WriterFactory writerFactory, boolean sweepOff, boolean witnessAlarmOff) {
    }

    private volatile ProducerWiring producerWiring;
    private volatile java.util.function.Supplier<String> leaderArchiveEndpoint = () -> null;
    private volatile MemberShadowProducer.Armed armed;
    private AeronArchive writerArchive;
    private volatile String armFailure;
    /** How long a member whose direct memory looks short waits before it tries to take the image buffer again. */
    static final long SHORT_MEMORY_RETRY_NS = TimeUnit.MINUTES.toNanos(10);
    private long lastShortTryNs = NEVER;
    private org.agrona.concurrent.UnsafeBuffer imageMemory;
    private com.openexchange.cluster.shadow.CrashedWriteSweep sweep;
    private volatile com.openexchange.cluster.shadow.WitnessAlarm witnessAlarm;
    private ShadowFloor.NewestImage peekedKind = ShadowFloor.NewestImage.UNKNOWN;
    /** From the members table; -1: none. */
    private volatile int memberId = -1;
    /** This member's id for the attestation and the remote floor; -1: neither is wired. */
    private volatile int remoteFloorMemberId = -1;
    /** {@code host:port} of each member's archive endpoint to its member id (a marker is bound to its source). */
    private volatile java.util.Map<String, Integer> memberOfArchive = java.util.Map.of();
    private com.openexchange.cluster.shadow.RemoteFloor remoteFloor;
    private volatile FullImageFallback.Witnessed witnessed;
    private final LogGrowth growth = new LogGrowth();
    private final OtherMembers others = new OtherMembers();
    private volatile long stateBytes = -1;
    /** Above 0: the producer skipped an image for the log window and wants to know whether the others keep up. */
    private volatile long lookWithin;
    private long lastLookNs = NEVER;
    /** The newest snapshot when this member last led or started: nobody expects its pairs here at once. */
    private long pairsExpectedAbove = NEVER;
    /** {@link #fullImageFallback()}: nobody else asks for {@link #witnessed}. */
    private volatile boolean observesWitnessed;
    private String witnessedFailure;
    private String logFailure;
    /** Which copies came from their producer's own archive (the witness rule); null: no members table, none did. */
    private volatile com.openexchange.cluster.shadow.ShadowOrigins origins;

    /**
     * @param engine    the engine's id, name, self-check and journal
     * @param genesisId the engine's recorded genesis nonce as the service last published it (0 before ADOPT)
     */
    public MemberShadowHousekeeping(final MemberShadowEngine engine, final File clusterDir, final AeronArchive.Context archiveContext, final int clusterId,
                             final SnapshotModeSettings settings, final SnapshotModeCounters snapshotModeCounters,
                             final ShadowCounters shadowCounters, final ShadowVerdicts verdicts,
                             final ShadowHousekeeping.Counters counters, final LongSupplier genesisId,
                             final org.agrona.ErrorHandler fatalErrors) {
        this(engine, clusterDir, archiveContext, clusterId, settings, snapshotModeCounters, shadowCounters, verdicts, counters,
                genesisId, fatalErrors, ShadowPullSettings.disabled(), "localhost", null, () -> false,
                "shadow-puller-" + engine.name());
    }

    /**
     * @param pullSettings     the {@code SHADOW_PULL_*} rows checked against this node's own archive endpoint
     * @param responseHost     this node's host (the listing clients' response channel when no endpoint is set)
     * @param peerCredentials  what the puller and the leader's remote floor present to a source archive (this
     *                         member's REPLICA credential); required when {@code pullSettings} is enabled, unused (may
     *                         be null) otherwise: nothing here opens a session to another archive without the pull
     * @param leaderNow        the service's role: true while LEADER
     * @param pullerThreadName the puller thread's name
     */
    public MemberShadowHousekeeping(final MemberShadowEngine engine, final File clusterDir, final AeronArchive.Context archiveContext, final int clusterId,
                             final SnapshotModeSettings settings, final SnapshotModeCounters snapshotModeCounters,
                             final ShadowCounters shadowCounters, final ShadowVerdicts verdicts,
                             final ShadowHousekeeping.Counters counters, final LongSupplier genesisId,
                             final org.agrona.ErrorHandler fatalErrors, final ShadowPullSettings pullSettings,
                             final String responseHost, final io.aeron.security.CredentialsSupplier peerCredentials,
                             final java.util.function.BooleanSupplier leaderNow, final String pullerThreadName) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.journalTail = Objects.requireNonNull(engine.journalTail(), "journalTail");
        this.pullSettings = Objects.requireNonNull(pullSettings, "pullSettings");
        if (pullSettings.enabled()) {
            Objects.requireNonNull(peerCredentials,
                    "peerCredentials: a source archive admits no listing or replication session without one");
        }
        this.peerCredentials = peerCredentials;
        this.responseHost = Objects.requireNonNull(responseHost, "responseHost");
        this.leaderNow = Objects.requireNonNull(leaderNow, "leaderNow");
        this.pullerThreadName = Objects.requireNonNull(pullerThreadName, "pullerThreadName");
        this.clusterDir = Objects.requireNonNull(clusterDir, "clusterDir");
        this.recordingLog = new com.openexchange.cluster.RecordingLogReader(clusterDir, clock);
        this.archiveContext = Objects.requireNonNull(archiveContext, "archiveContext");
        this.clusterId = clusterId;
        this.settings = Objects.requireNonNull(settings, "settings");
        this.snapshotModeCounters = Objects.requireNonNull(snapshotModeCounters, "snapshotModeCounters");
        this.shadowCounters = Objects.requireNonNull(shadowCounters, "shadowCounters");
        this.verdicts = Objects.requireNonNull(verdicts, "verdicts");
        this.counters = Objects.requireNonNull(counters, "counters");
        this.genesisId = Objects.requireNonNull(genesisId, "genesisId");
        this.fatalErrors = Objects.requireNonNull(fatalErrors, "fatalErrors");
        this.floor = new ShadowFloor(this::latestSnapshotPosition, this::newestImage,
                h -> ShadowRestore.skipSafe(h, journalNow()), settings.floorMargin(), settings.anchorRule(),
                this::logStartPosition, counters);
    }

    /**
     * The members table: whose archive each source is (before {@link #producer} and before the pruner starts).
     *
     * @param memberOfArchive each member's archive endpoint ({@code host:port}, as the members table spells it) to its
     *                        member id
     */
    public MemberShadowHousekeeping members(final int memberId, final java.util.Map<String, Integer> memberOfArchive) {
        this.memberId = memberId;
        this.memberOfArchive = java.util.Map.copyOf(memberOfArchive);
        this.origins = new com.openexchange.cluster.shadow.ShadowOrigins(memberId, memberOfArchive);
        floor.origins(origins);
        return this;
    }

    /** The engine's name, the prefix of its series. */
    String engineName() {
        return engine.name();
    }

    /** The witness rule's record; null before {@link #members}. */
    public com.openexchange.cluster.shadow.ShadowOrigins origins() {
        return origins;
    }

    /** Wires the follower producer (before the pruner starts); shadow mode with {@code SHADOW_PRODUCER} enabled only. */
    public MemberShadowHousekeeping producer(final ProducerWiring wiring) {
        this.producerWiring = wiring;
        if (wiring != null && settings.mode() == SnapshotMode.SHADOW
                && settings.anchorRule() == ShadowFloor.AnchorRule.TWO_PRODUCERS && !wiring.witnessAlarmOff()) {
            witnessAlarm = newWitnessAlarm();
        }
        return this;
    }

    private com.openexchange.cluster.shadow.WitnessAlarm newWitnessAlarm() {
        final com.openexchange.cluster.shadow.WitnessAlarm a = new com.openexchange.cluster.shadow.WitnessAlarm(
                TimeUnit.MILLISECONDS.toNanos(settings.witnessAlarmMs()), origins);
        return settings.producerSettings().mode()
                == com.openexchange.cluster.shadow.ShadowProducerSettings.Mode.EVERY_FOLLOWER ? a.everyFollower() : a;
    }

    /**
     * Before the pruner starts, on a member that may write full images beside its shadows ({@link FullImageFallback}):
     * a full image frees no log while two images disagree.
     */
    public MemberShadowHousekeeping fullImageFallback() {
        floor.holdOnConflict();
        observesWitnessed = true;
        return this;
    }

    /** Whether the engine called {@link #fullImageFallback()}. */
    boolean hasFullImageFallback() {
        return observesWitnessed;
    }

    /** What the last scan that could answer says about pairs of images; null before the first one. */
    FullImageFallback.Witnessed witnessed() {
        return witnessed;
    }

    /**
     * One observation of a wake ({@link #observeWitnessed}, {@link #observeLog}). A failure keeps the last answer and
     * stops nothing else of this wake: the arming, the sweep and the alarm still run.
     *
     * @return the failure's text, or null; the same failure again is not said again
     */
    static String guarded(final String what, final String meanwhile, final Runnable observe, final String lastFailure) {
        try {
            observe.run();
            return null;
        } catch (final RuntimeException failed) {
            if (!failed.toString().equals(lastFailure)) {
                System.err.println("[SNAPSHOT] CRITICAL: " + what + " cannot be told: " + failed + "; " + meanwhile
                        + " until it can");
            }
            return failed.toString();
        }
    }

    /**
     * The size of the engine's state as the newest image in this member's archive tells it, or the newest full snapshot
     * when that is newer; -1 when there is neither.
     */
    long stateBytes() {
        return stateBytes;
    }

    LogGrowth growth() {
        return growth;
    }

    /** The producer's question, asked at the next wakes; {@code maxBehind} 0 ends it. */
    void lookAtOthers(final long maxBehind) {
        lookWithin = maxBehind;
    }

    boolean othersUp(final long nowNs) {
        return others.up(nowNs);
    }

    String othersText(final long nowNs) {
        return others.text(nowNs);
    }

    /** What the producer and the missing image alarm need to know, once per wake. */
    private void observeLog(final ShadowCatalog.Scan scan) {
        final long nowNs = clock.nanoTime();
        final long end = ownLogEnd();
        if (end >= 0) {
            growth.sample(nowNs, end, clusterDir.getUsableSpace(), clusterDir.getTotalSpace());
        }
        long newest = -1;
        for (final com.openexchange.cluster.shadow.ShadowEntry e : scan.all()) {
            final com.openexchange.cluster.shadow.ShadowHeader h = e.header();
            if (h != null && e.state().usable() && h.logPosition() > newest) {
                newest = h.logPosition();
                stateBytes = h.payloadLength();
            }
        }
        if (settings.mode() == SnapshotMode.SHADOW) {
            final java.util.TreeSet<Long> snapshots = snapshotPositions();
            final long pCm = snapshots.isEmpty() ? -1 : snapshots.last();
            final boolean leads = leaderNow.getAsBoolean();
            final boolean full = pCm >= 0 && newestImage() == ShadowFloor.NewestImage.FULL;
            if (full && pCm > newest && peekedBytes > 0) {
                // no image was written yet, or none for a while: without this size none would be
                stateBytes = peekedBytes;
            }
            if (leads || pairsExpectedAbove == NEVER) {
                pairsExpectedAbove = pCm;
            }
            final int without = leads ? -1 : pCm < 0 || full ? 0
                    : snapshots.tailSet(floor.witnessedPosition(scan, pCm), false).size();
            final String line = growth.withoutPair(without,
                    Math.min(without, snapshots.tailSet(pairsExpectedAbove, false).size()), tailNotListed
                            ? "a newer image is there and does not count: " + ((JournalTail.Unknown)NOT_LISTED).reason() : null);
            if (line != null) {
                System.err.println("[SHADOW-FLOOR] CRITICAL: " + line);
            }
        }
        final long within = lookWithin;
        if (within <= 0) {
            others.forget();
            lastLookNs = NEVER;
        } else if (lastLookNs == NEVER || nowNs - lastLookNs >= OtherMembers.FRESH_NS / 3) {
            others.look(otherArchives(), this::ownLogEnd, this::logEndAt, within, clock::nanoTime);
            lastLookNs = clock.nanoTime();
        }
    }

    /** The archives of the members that are neither this one nor the leader. */
    private java.util.Map<Integer, String> otherArchives() {
        final String leader = leaderArchiveEndpoint.get();
        final java.util.Map<Integer, String> out = new java.util.TreeMap<>();
        final ProducerWiring w = producerWiring;
        memberOfArchive.forEach((endpoint, id) -> {
            if (!endpoint.equals(leader) && (w == null || id != w.memberId())) {
                out.put(id, endpoint);
            }
        });
        return out;
    }

    /** Where this member's log ends; -1 before it has one. */
    private long ownLogEnd() {
        final RecordingLog log = recordingLog.read();
        final long id = log.findLastTermRecordingId();
        return id < 0 ? -1 : archive.getRecordingPosition(id);
    }

    /** Where the log ends in the archive of another member. */
    private long logEndAt(final String archiveEndpoint) {
        if (peerCredentials == null) {
            throw new IllegalStateException("no credential for another member's archive");
        }
        final long ownId = recordingLog.read().findLastTermRecordingId();
        final com.openexchange.cluster.LogExtent own = com.openexchange.cluster.LogExtent.byId(archive, ownId);
        if (own == null) {
            throw new IllegalStateException("this member has no log recording");
        }
        try (AeronArchive remote = AeronArchive.connect(com.openexchange.cluster.LogExtent.remoteContext(
                archive.context().aeron(), null, archiveEndpoint, responseHost, LOOK_TIMEOUT_MS, peerCredentials,
                t -> System.err.println("[SHADOW-PRODUCER] reading the log of " + archiveEndpoint + ": " + t)))) {
            final com.openexchange.cluster.LogExtent log = com.openexchange.cluster.LogExtent.byStream(remote,
                    own.streamId);
            final long end = log == null ? -1 : remote.getRecordingPosition(log.recordingId);
            if (end < 0) {
                throw new IllegalStateException("the log is not recorded there now");
            }
            return end;
        }
    }

    private java.util.TreeSet<Long> snapshotPositions() {
        final java.util.TreeSet<Long> out = new java.util.TreeSet<>();
        final RecordingLog log = recordingLog.read();
        for (final RecordingLog.Entry e : log.entries()) {
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid) {
                out.add(e.logPosition);
            }
        }
        return out;
    }

    /** Publishes {@link #witnessed} from {@code scan}, on the pruner thread. */
    private void observeWitnessed(final ShadowCatalog.Scan scan) {
        final long pCm = latestSnapshotPosition();
        if (pCm < 0) {
            return;
        }
        final java.util.Set<Integer> missing = new java.util.TreeSet<>(memberOfArchive.values());
        if (leaderNow.getAsBoolean()) {
            missing.remove(remoteFloorMemberId);
        } else {
            final String leader = leaderArchiveEndpoint.get();
            final Integer leaderId = leader == null ? null : memberOfArchive.get(leader);
            if (leaderId != null) {
                missing.remove(leaderId);
            }
            for (final com.openexchange.cluster.shadow.LogicalShadow v : scan.verified()) {
                if (v.logPosition() == pCm) {
                    v.producers().keySet().forEach(p -> missing.removeIf(m -> p.equals("F" + m)));
                }
            }
        }
        witnessed = new FullImageFallback.Witnessed(floor.witnessedPosition(scan, pCm), !scan.conflicts().isEmpty(),
                java.util.List.copyOf(missing));
    }

    /**
     * Wires the attestation and the leader's remote floor for cluster member {@code memberId} (before the pruner
     * starts). Effective in shadow mode with {@code SHADOW_LEADER_REMOTE_FLOOR=true}; the listing also needs
     * {@code SHADOW_PULL_SOURCES} (without sources a leader keeps its local floor, as before). After {@link #members}:
     * a listed marker counts only when it names the member whose archive it is in.
     */
    public MemberShadowHousekeeping leaderRemoteFloor(final int memberId) {
        this.remoteFloorMemberId = memberId;
        return this;
    }

    /** The current leader's archive endpoint for the puller's skip (null: none known). */
    public MemberShadowHousekeeping leaderArchiveEndpoint(final java.util.function.Supplier<String> endpoint) {
        this.leaderArchiveEndpoint = Objects.requireNonNull(endpoint, "endpoint");
        return this;
    }

    /** The member's one tail read budget, shared with the restore's reads (the service wires it). */
    public MemberShadowHousekeeping tailReadBudget(final com.openexchange.cluster.journal.TailReadBudget budget) {
        this.tailReadBudget = Objects.requireNonNull(budget, "budget");
        return this;
    }

    /**
     * What this member's own journal writer says of its recording, before the pruner starts; a member that writes no
     * journal gives {@link com.openexchange.cluster.journal.WriterRecording#withoutWriter}. Without it the journal's tail
     * is never known, and an image above the newest snapshot frees no log.
     */
    public MemberShadowHousekeeping journalWriter(final com.openexchange.cluster.journal.WriterRecording recording) {
        this.writerRecording = Objects.requireNonNull(recording, "recording");
        return this;
    }

    private long writerGeneration() {
        final com.openexchange.cluster.journal.WriterRecording w = writerRecording;
        return w == null ? 0 : w.generation();
    }

    /** The last read of the tail while it still counts: the writer's recording is listed and the one it was made under. */
    private JournalTail.Result journalNow() {
        final ReadTail read = journal;
        final long now = writerGeneration();
        return now > 0 && now == read.generation() ? read.result() : NOT_LISTED;
    }

    private com.openexchange.cluster.journal.TailReadBudget tailReadBudget() {
        com.openexchange.cluster.journal.TailReadBudget b = tailReadBudget;
        if (b == null) {
            b = settings.newTailReadBudget();
            tailReadBudget = b;
        }
        return b;
    }

    /** The armed writer, its thread and image buffer; null until armed. Read by the service thread. */
    MemberShadowProducer.Armed armedProducer() {
        return armed;
    }

    /** {@code shadow_floor_witness_missing{kind}}: 1 while the alarm holds and the kind is missing. */
    public int witnessMissing(final com.openexchange.cluster.shadow.ProducerKind kind) {
        final com.openexchange.cluster.shadow.WitnessAlarm a = witnessAlarm;
        return a == null ? 0 : a.missing(kind);
    }

    /** The watermark supplier the pruner must hold (checked at run time: {@code watermarkIs(floor())}). */
    public ShadowFloor floor() {
        return floor;
    }

    public ShadowHousekeeping.Counters counters() {
        return counters;
    }

    /** The pruner's wake hook. */
    @Override
    public void run() {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            runLocked();
        } finally {
            if (closed) {
                release();
            }
            lock.unlock();
        }
    }

    private void runLocked() {
        try {
            if (archive != null && !com.openexchange.cluster.ArchiveSessions.read(archive)) {
                dropSession();
                com.openexchange.cluster.ArchiveSessions.reopened();
            }
            if (archive == null) {
                archive = AeronArchive.connect(archiveContext.clone());
            }
            startPullerOnce();
            if (housekeeping == null && !build()) {
                return;
            }
            housekeeping.poll();
            afterScan(housekeeping.scan());
        } catch (final RuntimeException | Error failed) {
            counters.failed();
            if (failed instanceof RuntimeException e) {
                forwardFatal(e);
            }
            // a lost archive client is reconnected next wake; the floor keeps its last scan (or none: UNKNOWN)
            dropSession();
            throw failed;
        }
    }

    /** What was built on the archive client goes with it; the next step builds it again. */
    private void dropSession() {
        CloseHelper.quietClose(archive);
        archive = null;
        CloseHelper.quietClose(retention); // releases the purge owner even when build() failed half way
        retention = null;
        housekeeping = null;
    }

    /** The puller starts once, after the ADOPT (it filters candidates on the recorded genesis). */
    private void startPullerOnce() {
        if (puller != null || !pullSettings.enabled() || genesisId.getAsLong() <= 0) {
            return;
        }
        final ShadowPuller p = new ShadowPuller(archive.context().aeron(), archiveContext, engine.engineId(),
                clusterId, genesisId, leaderNow, responseHost, peerCredentials, pullSettings, verdicts, shadowCounters,
                clock,
                TimeUnit.MILLISECONDS.toNanos(settings.loadTimeoutMs()), pullerThreadName);
        p.deferredSource(() -> leaderArchiveEndpoint.get());
        p.origins(origins);
        puller = p;
        p.start();
        System.out.println("[SHADOW-PULL] puller started: sources=" + pullSettings.sources() + " periodMs="
                + pullSettings.periodMs() + " kinds=" + pullSettings.kinds() + " genesisId=" + genesisId.getAsLong());
    }

    /** What this member's recording log and mark say about dropped entries, read again for each scan. */
    private com.openexchange.cluster.shadow.DroppedState droppedEntries() {
        final com.openexchange.cluster.KnownTerms terms = com.openexchange.cluster.KnownTerms.read(clusterDir,
                recordingLog);
        return (term, position) -> terms.passed(term, position) != null;
    }

    /**
     * The start from an image of one producer ends being unproven with what this member's archive holds now. An image
     * with entries that are not in the cluster's log is not in {@code scan} and proves nothing.
     */
    private void proveStart(final ShadowCatalog.Scan scan) {
        final UnprovenStart start = snapshotModeCounters.unprovenStart();
        if (start == null || scan == null || !scan.known()) {
            return;
        }
        final String proof = start.proof(scan, memberId);
        if (proof != null) {
            snapshotModeCounters.unprovenStart(null);
            System.out.println("[shadow restore] the start from the image at P_s=" + start.position() + " is proven: "
                    + proof);
        }
    }

    /** After every catalog poll: arm the writer once, sweep this producer's crashed writes, the witness alarm. */
    private void afterScan(final ShadowCatalog.Scan scan) {
        proveStart(scan);
        final ProducerWiring w = producerWiring;
        if (w == null || scan == null || !scan.known()) {
            return;
        }
        if (observesWitnessed) {
            witnessedFailure = guarded("whether a pair of images is verified", "snapshots count as without one",
                    () -> observeWitnessed(scan), witnessedFailure);
        }
        logFailure = guarded("how fast the log grows and whether the other members keep up", "no overdue image is taken"
                + " before the disk fills", () -> observeLog(scan), logFailure);
        // a one-member cluster designates nobody: no writer, no image buffer
        if (armed == null && w.members() >= 2 && settings.mode() == SnapshotMode.SHADOW
                && settings.producerSettings().enabled()) {
            armFailure = armGuarded(w, scan);
        }
        final MemberShadowProducer.Armed a = armed;
        if (a != null && sweep != null && !w.sweepOff()) {
            sweep.sweep(scan, a.writer().nextProducerSeq(), retention);
        }
        final com.openexchange.cluster.shadow.WitnessAlarm alarm = witnessAlarm;
        if (alarm != null && leaderNow.getAsBoolean()) {
            // a leader neither pulls nor produces, so its own archive never holds a fresh two-producer anchor (and it
            // never purges below P_cm on one): the followers' floors carry the alarm; leading starts a fresh window
            if (alarm.holding()) {
                witnessAlarm = newWitnessAlarm();
            }
        } else if (alarm != null) {
            final com.openexchange.cluster.shadow.WitnessAlarm.Result r = alarm.observe(clock.nanoTime(), scan);
            if (r.criticalLine() != null) {
                System.err.println("[SHADOW-FLOOR] CRITICAL: " + r.criticalLine());
            }
        }
    }

    /**
     * A member that cannot arm its writer still reads its images back and purges: only its own images are missing. When
     * the memory looks short, it is taken all the same (part of it may be garbage), but only every
     * {@link #SHORT_MEMORY_RETRY_NS}: that allocation stops the whole process for a full garbage collection.
     *
     * @return why the writer is not armed, or null
     */
    private String armGuarded(final ProducerWiring w, final ShadowCatalog.Scan scan) {
        final com.openexchange.cluster.shadow.ShadowProducerSettings ps = settings.producerSettings();
        String failure = imageMemory == null ? ps.bufferRefusal() : null;
        final long nowNs = clock.nanoTime();
        final boolean wait = failure != null && (ps.bufferBytes() > com.openexchange.cluster.DirectMemory.limit()
                || lastShortTryNs != NEVER && nowNs - lastShortTryNs < SHORT_MEMORY_RETRY_NS);
        if (wait && armFailure != null) {
            counters.failed();
            return armFailure;
        }
        if (!wait) {
            lastShortTryNs = failure == null ? lastShortTryNs : nowNs;
            try {
                arm(w, scan);
                return null;
            } catch (final RuntimeException | Error failed) {
                CloseHelper.quietClose(writerArchive);
                writerArchive = null;
                if (failed instanceof RuntimeException e) {
                    forwardFatal(e);
                }
                failure = failed.toString();
            }
        }
        counters.failed();
        if (!failure.equals(armFailure)) {
            System.err.println("[SHADOW-PRODUCER] CRITICAL: this member writes no images: " + failure
                    + ". It is tried again");
        }
        return failure;
    }

    /** What the log pruner puts on {@code /health} while its wakes work: null, or why this member writes no images. */
    @Override
    public String problem() {
        final String failure = armFailure;
        return failure == null ? null : "this member writes no images: " + failure;
    }

    /**
     * Arms the writer with this producer's seq and position from the local catalog (the replica's rule): the seq over
     * header-bearing copies AND header-less TOO_SHORT aliases (else a restarted writer reuses a crashed seq), the
     * position over usable copies only (a CORRUPT or CONFLICT copy at P must not block a re-write at P).
     */
    private void arm(final ProducerWiring w, final ShadowCatalog.Scan scan) {
        final com.openexchange.cluster.shadow.ShadowProducer producer = new com.openexchange.cluster.shadow.ShadowProducer(
                clusterId, com.openexchange.cluster.shadow.ProducerKind.FOLLOWER, w.memberId());
        long maxSeq = 0;
        long maxPos = -1;
        for (final com.openexchange.cluster.shadow.ShadowEntry e : scan.all()) {
            final com.openexchange.cluster.shadow.ShadowHeader h = e.header();
            if (h != null && h.producerKind() == producer.kind().code() && h.producerId() == producer.producerId()) {
                maxSeq = Math.max(maxSeq, h.producerSeq());
                if (e.state().usable()) {
                    maxPos = Math.max(maxPos, h.logPosition());
                }
            } else if (h == null && e.alias() != null && e.alias().producerKind() == producer.kind().code()
                    && e.alias().producerId() == producer.producerId()) {
                maxSeq = Math.max(maxSeq, e.alias().producerSeq());
            }
        }
        final com.openexchange.cluster.shadow.ShadowProducerSettings ps = settings.producerSettings();
        if (imageMemory == null) { // kept when a later step of this fails: the next try needs it again
            imageMemory = new org.agrona.concurrent.UnsafeBuffer(java.nio.ByteBuffer.allocateDirect(
                    ps.bufferBytes() + com.openexchange.cluster.shadow.ShadowImageBuffer.OVERHEAD));
        }
        final com.openexchange.cluster.shadow.ShadowImageBuffer image = new com.openexchange.cluster.shadow.ShadowImageBuffer(
                imageMemory);
        writerArchive = AeronArchive.connect(archiveContext.clone());
        final com.openexchange.cluster.shadow.ShadowWriter writer = (w.writerFactory() == null
                ? WriterFactory.PRODUCTION : w.writerFactory()).create(archive.context().aeron(), writerArchive, producer,
                engine.selfCheck("[SHADOW-PRODUCER]"), ps.termLength(), clock,
                TimeUnit.MILLISECONDS.toNanos(ps.connectTimeoutMs()), TimeUnit.MILLISECONDS.toNanos(ps.offerTimeoutMs()),
                TimeUnit.MILLISECONDS.toNanos(ps.recordTimeoutMs()), maxSeq + 1, maxPos, shadowCounters);
        writer.origins(origins);
        writer.reconnect(() -> AeronArchive.connect(archiveContext.clone()));
        final com.openexchange.cluster.shadow.ShadowWriterThread thread =
                new com.openexchange.cluster.shadow.ShadowWriterThread(writer, w.listener(), this::onWriterError,
                        shadowCounters);
        sweep = new com.openexchange.cluster.shadow.CrashedWriteSweep(producer, "[SHADOW-HK]", System.out::println,
                shadowCounters);
        armed = new MemberShadowProducer.Armed(writer, thread, image);
        System.out.println("[SHADOW-PRODUCER] writer armed: producer=F" + w.memberId() + " nextSeq=" + (maxSeq + 1)
                + " lastWritten=" + maxPos + " bufferMb=" + ps.bufferMb() + " termLength=" + ps.termLength());
    }

    /** The writer thread's errors: an {@code Error} reaches the member's halt path, anything else is one line. */
    private void onWriterError(final Throwable t) {
        System.err.println("[SHADOW-PRODUCER] CRITICAL: shadow writer thread error: " + t);
        if (t instanceof Error) {
            fatalErrors.onError(t);
        }
    }

    /** The running puller, null before the ADOPT or without sources. */
    public ShadowPuller puller() {
        return puller;
    }

    private boolean build() {
        final long genesis = genesisId.getAsLong();
        if (genesis <= 0) {
            refusedOnce("[SHADOW-HK] no recorded genesis yet (before ADOPT): the floor stays UNKNOWN, nothing is"
                    + " purged below a stub");
            return false;
        }
        final long timeoutNs = TimeUnit.MILLISECONDS.toNanos(settings.loadTimeoutMs());
        final ShadowCatalog catalog = new ShadowCatalog(archive.context().aeron(), archive,
                engine.engineId(), clusterId, genesis, verdicts, ShadowCatalog.DEFAULT_LIST_BATCH,
                clock, timeoutNs, shadowCounters).dropped(this::droppedEntries);
        try {
            retention = new ShadowRetention(catalog, floor, settings.retainN(), counters)
                    .returningMember(this::logStartPosition, this::termBases);
        } catch (final IllegalStateException secondOwner) {
            refusedOnce("[SHADOW-HK] CRITICAL: " + secondOwner.getMessage() + "; the floor stays UNKNOWN on this node");
            return false;
        }
        housekeeping = new ShadowHousekeeping(catalog, retention, floor, clock, settings.scanPeriodMs(),
                settings.deepReadPaceMs(), this::refreshJournal, counters);
        final int memberId = remoteFloorMemberId;
        final boolean attests = memberId >= 0 && settings.mode() == SnapshotMode.SHADOW
                && settings.leaderRemoteFloor();
        if (!attests) {
            // no attestor in this process (the remote floor off, or a mode without shadows): a marker an earlier
            // process left must not stand as this one's statement; an archive refusal fails the wake and is retried
            final int stale = com.openexchange.cluster.shadow.FloorAttestor.retractAll(archive,
                    engine.engineId());
            if (stale > 0) {
                System.out.println("[SHADOW-ATTEST] retracted " + stale + " marker(s) of an earlier process: this"
                        + " process attests nothing (SNAPSHOT_MODE=" + settings.mode().text()
                        + ", SHADOW_LEADER_REMOTE_FLOOR=" + settings.leaderRemoteFloor() + ")");
            }
        }
        if (attests) {
            housekeeping.attestor(new com.openexchange.cluster.shadow.FloorAttestor(archive,
                    engine.engineId(), clusterId, genesis, memberId,
                    settings.anchorRule() == ShadowFloor.AnchorRule.TWO_PRODUCERS ? 2 : 1, clock, timeoutNs, counters,
                    origins));
            if (pullSettings.enabled() && remoteFloor == null) {
                remoteFloor = new com.openexchange.cluster.shadow.RemoteFloor(archive.context().aeron(),
                        engine.engineId(), clusterId, genesisId, memberId, pullSettings.sources(),
                        memberOfArchive, pullSettings.responseEndpoint() != null ? pullSettings.responseEndpoint().udpChannel()
                                : "aeron:udp?endpoint=" + responseHost + ":0",
                        peerCredentials, pullSettings.periodMs(), settings.leaderRemoteMaxAgeMs(), settings.leaderRemoteHolders(),
                        clock, counters).dropped(this::droppedEntries);
                floor.leaderRemote(leaderNow, remoteFloor);
                System.out.println("[SHADOW-FLOOR] leader remote floor armed: member=" + memberId + " sources="
                        + pullSettings.sources() + " members=" + new java.util.TreeMap<>(memberOfArchive)
                        + " holders=" + settings.leaderRemoteHolders() + " maxAgeMs="
                        + settings.leaderRemoteMaxAgeMs() + " (while this node leads it purges behind VERIFIED"
                        + " ALIGNED shadows the other members attest; it never pulls)");
            }
        }
        System.out.println("[SHADOW-HK] housekeeping armed: archive=" + catalog.archiveId() + " genesisId=" + genesis
                + " retainN=" + settings.retainN() + " margin=" + settings.floorMargin().text() + " anchorRule="
                + settings.anchorRule().text() + " scanPeriodMs="
                + settings.scanPeriodMs() + " deepReadPaceMs=" + settings.deepReadPaceMs());
        return true;
    }

    private void refusedOnce(final String line) {
        if (!line.equals(lastRefusal)) {
            lastRefusal = line;
            System.out.println(line);
        }
    }

    /**
     * The housekeeping's refresh step: the journal tail is read only when the floor will consult
     * {@code skipSafe}, that is the newest group is a STUB and a VERIFIED journal-enabled shadow sits above P_cm, and
     * then at most once per {@code SHADOW_SCAN_PERIOD_MS} (one replay session per journal recording whose end moved
     * since the last read, of the bytes recorded since; the first read of a recording replays up to one term).
     * Otherwise the floor answers before any {@code skipSafe} (FULL
     * -> P_cm, no shadow above P_cm -> the table never asks), and nothing is replayed.
     *
     * <p>A stale tail is a lower bound of the durable seq only under one recording of this member's writer: there the
     * number only grows. A member that lost the end of its log goes on at a lower number, and until its new recording is
     * listed the old one's number counts, which is too high. So the tail is not known while the writer's recording is not
     * listed, and an answer counts only for the recording it was read under ({@link #journalNow}).</p>
     */
    private void refreshJournal() {
        final ShadowCatalog.Scan scan = housekeeping == null ? null : housekeeping.scan();
        final long pCm = latestSnapshotPosition();
        ShadowFloor.NewestImage kind;
        try {
            kind = scan == null || pCm < 0 ? ShadowFloor.NewestImage.UNKNOWN : newestImage();
        } catch (final RuntimeException unreadable) {
            kind = ShadowFloor.NewestImage.UNKNOWN; // the floor answers 0 on its own read; nothing to refresh for
        }
        if (scan == null || !needsJournalTail(kind, pCm, scan.verified())) {
            snapshotModeCounters.increment(SnapshotModeCounters.C.JOURNAL_TAIL_READS_SKIPPED_TOTAL);
            tailNotListed = false;
            return;
        }
        final long generation = writerGeneration();
        if (generation <= 0) {
            if (!tailNotListed) {
                tailNotListed = true;
                ShadowRestore.publishJournalTail(NOT_LISTED, snapshotModeCounters);
            }
            return;
        }
        tailNotListed = false;
        final long nowNs = clock.nanoTime();
        if (lastJournalReadNs != NEVER && journal.generation() == generation
                && nowNs - lastJournalReadNs < TimeUnit.MILLISECONDS.toNanos(settings.scanPeriodMs())) {
            return;
        }
        lastJournalReadNs = nowNs;
        snapshotModeCounters.increment(SnapshotModeCounters.C.JOURNAL_TAIL_READS_TOTAL);
        final long t0 = clock.nanoTime();
        final JournalTail.Result r = journalTail.reader(archive.context().aeron(), archive, clock,
                tailReadBudget()).read(TimeUnit.MILLISECONDS.toNanos(settings.loadTimeoutMs()));
        snapshotModeCounters.set(SnapshotModeCounters.C.JOURNAL_TAIL_READ_MS,
                TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - t0));
        journal = new ReadTail(r, generation); // the one before the read: a change since then makes it count for nothing
        ShadowRestore.publishJournalTail(r, snapshotModeCounters);
    }

    /**
     * Whether the floor's table will ask {@code skipSafe} with the journal tail: the newest group is a STUB and some
     * VERIFIED shadow above P_cm has journaling on (a journal-off shadow is skip-safe without the tail).
     */
    static boolean needsJournalTail(final ShadowFloor.NewestImage kind, final long pCm,
                                    final java.util.List<com.openexchange.cluster.shadow.LogicalShadow> verified) {
        if (kind != ShadowFloor.NewestImage.STUB || pCm < 0) {
            return false;
        }
        for (final com.openexchange.cluster.shadow.LogicalShadow v : verified) {
            if (v.logPosition() > pCm && v.representative().header().journalEnabledFlag()) {
                return true;
            }
        }
        return false;
    }

    /** P_cm: the newest valid snapshot position in {@code RecordingLog} (read side), or -1. */
    private long latestSnapshotPosition() {
        long latest = -1;
        final RecordingLog log = recordingLog.read();
        for (final RecordingLog.Entry e : log.entries()) {
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid) {
                latest = Math.max(latest, e.logPosition);
            }
        }
        return latest;
    }

    /** The base position of every valid term in this member's {@code RecordingLog}. */
    private java.util.List<Long> termBases() {
        final java.util.List<Long> bases = new java.util.ArrayList<>();
        final RecordingLog log = recordingLog.read();
        for (final RecordingLog.Entry e : log.entries()) {
            if (e.type == RecordingLog.ENTRY_TYPE_TERM && e.isValid) {
                bases.add(e.termBaseLogPosition);
            }
        }
        return bases;
    }

    /** The local log recording's start position from the archive; throws when it cannot be read (floor: -1). */
    private long logStartPosition() {
        try {
            return readLogStartPosition();
        } catch (final RuntimeException failed) {
            forwardFatal(failed);
            throw failed;
        }
    }

    private long readLogStartPosition() {
        final AeronArchive a = archive;
        if (a == null) {
            throw new IllegalStateException("no archive client yet");
        }
        final long logRecordingId = recordingLog.read().findLastTermRecordingId();
        if (logRecordingId < 0) {
            throw new IllegalStateException("no log recording in " + clusterDir);
        }
        return a.getStartPosition(logRecordingId);
    }

    /**
     * This thread shares the container's Aeron client, so it may be the first to see the driver die. A FATAL Aeron
     * error (driver timeout or loss) goes to the container's error handler, which is the engine lifecycle's: it must
     * halt the node exactly as when the service thread sees it first, never be swallowed as a failed wake.
     */
    private void forwardFatal(final RuntimeException failed) {
        if (failed instanceof io.aeron.exceptions.DriverTimeoutException
                || failed instanceof io.aeron.exceptions.AeronException ae
                && ae.category() == io.aeron.exceptions.AeronException.Category.FATAL) {
            fatalErrors.onError(failed);
        }
    }

    /** Whether this node currently holds its archive's purge owner. */
    boolean ownsRetention() {
        return retention != null;
    }

    /**
     * The newest snapshot group's service payload kind, the floor's precondition. Runs on the pruner thread
     * inside the purge pass, after this hook connected the archive client.
     */
    private ShadowFloor.NewestImage newestImage() {
        try {
            return readNewestImage();
        } catch (final RuntimeException failed) {
            forwardFatal(failed);
            throw failed;
        }
    }

    private ShadowFloor.NewestImage readNewestImage() {
        long newest = -1;
        long term = -1;
        long serviceRecordingId = -1;
        final RecordingLog log = recordingLog.read();
        for (final RecordingLog.Entry e : log.entries()) {
            if (e.type != RecordingLog.ENTRY_TYPE_SNAPSHOT || !e.isValid) {
                continue;
            }
            if (e.logPosition > newest) {
                newest = e.logPosition;
                term = e.leadershipTermId;
                serviceRecordingId = -1;
            }
            if (e.logPosition == newest && e.serviceId != ConsensusModule.Configuration.SERVICE_ID) {
                serviceRecordingId = e.recordingId;
            }
        }
        if (serviceRecordingId < 0) {
            return unreadable("no service snapshot entry at P_cm=" + newest);
        }
        if (droppedEntries().dropped(term, newest)) {
            refusedOnce("[SHADOW-FLOOR] CRITICAL: the snapshot at P_cm=" + newest + " holds entries the cluster"
                    + " dropped, the next start needs an older one and the log above it: purge nothing");
            return ShadowFloor.NewestImage.UNKNOWN;
        }
        if (serviceRecordingId == peekedRecordingId) {
            return peekedKind;
        }
        final AeronArchive a = archive;
        if (a == null) {
            return unreadable("no archive client yet");
        }
        final long[] range = {-1, -1};
        final int found = a.listRecording(serviceRecordingId,
                (c, s, r, st, sp, startPosition, stopPosition, i, t, se, m, sid, str, ch, sc, src) -> {
                    range[0] = startPosition;
                    range[1] = stopPosition;
                });
        if (found != 1 || range[1] == AeronArchive.NULL_POSITION) {
            return unreadable("service snapshot recording " + serviceRecordingId + " is "
                    + (found != 1 ? "missing" : "not stopped"));
        }
        final Aeron aeron = a.context().aeron();
        final StubPeek.Kind kind;
        try {
            kind = StubPeek.peek(aeron, a, clock, serviceRecordingId, range[0], range[1],
                    clock.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.loadTimeoutMs()));
        } catch (final RuntimeException failed) {
            forwardFatal(failed);
            return unreadable("peek of service snapshot recording " + serviceRecordingId + " failed: " + failed);
        }
        peekedRecordingId = serviceRecordingId;
        peekedBytes = range[1] - range[0];
        if (kind == StubPeek.Kind.UNKNOWN) {
            // a stopped recording never changes: cache UNKNOWN too, so the floor keeps purging nothing without a
            // replay per wake
            peekedKind = ShadowFloor.NewestImage.UNKNOWN;
            return unreadable("service snapshot recording " + serviceRecordingId + " holds no service message");
        }
        peekedKind = kind == StubPeek.Kind.STUB ? ShadowFloor.NewestImage.STUB : ShadowFloor.NewestImage.FULL;
        System.out.println("[shadow restore] floor precondition: newest group at P_cm=" + newest + " (service rec="
                + serviceRecordingId + ") is " + peekedKind + (peekedKind == ShadowFloor.NewestImage.FULL
                ? ": the floor is P_cm (today's pruning)" : ": the 9.1 table applies"));
        return peekedKind;
    }

    private ShadowFloor.NewestImage unreadable(final String why) {
        refusedOnce("[SHADOW-FLOOR] CRITICAL: the newest group's payload kind is unreadable (" + why
                + "): purge nothing");
        return ShadowFloor.NewestImage.UNKNOWN;
    }

    @Override
    public void close() {
        closed = true;
        if (lock.tryLock()) {
            try {
                release();
            } finally {
                lock.unlock();
            }
        }
        // else the pruner thread is inside run(): it releases on its way out (closed is set)
    }

    private void release() {
        final ShadowPuller p = puller;
        if (p != null) {
            CloseHelper.quietClose(p); // stops its thread, aborts and purges what is in flight
        }
        final MemberShadowProducer.Armed a = armed;
        if (a != null) {
            CloseHelper.quietClose(a.thread()); // aborts a write in flight (its cleanup purges), joins
            CloseHelper.quietClose(a.writer().archive());
        }
        CloseHelper.quietClose(writerArchive);
        writerArchive = null;
        CloseHelper.quietClose(retention);
        retention = null;
        housekeeping = null;
        CloseHelper.quietClose(remoteFloor); // the listing clients; the floor then reads no view (NO_VIEW: local only)
        CloseHelper.quietClose(archive);
        archive = null;
    }
}
