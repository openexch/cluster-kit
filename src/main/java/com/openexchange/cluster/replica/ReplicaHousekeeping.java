// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.shadow.CrashedWriteSweep;
import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ProducerKind;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowCounters;
import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.cluster.shadow.ShadowFloor;
import com.openexchange.cluster.shadow.ShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowProducer;
import com.openexchange.cluster.shadow.ShadowRetention;
import com.openexchange.cluster.shadow.ShadowVerdicts;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.agrona.CloseHelper;
import org.agrona.concurrent.NanoClock;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The replica's one housekeeping thread {@code shadow-housekeeping-R<slot>}: shadow retention
 * (the archive's only shadow purger), the log purge of L below the floor, and the retrieved member set trim. It never
 * touches the engine and owns its own archive client.
 *
 * <ul>
 *   <li>{@link ShadowCatalog} with the genesis known after bootstrap (waits for it: a genesis start knows it only
 *       after the ADOPT frame), {@link ShadowRetention} as the purge owner, {@link ShadowHousekeeping} with a no-op refresh.</li>
 *   <li>{@link ShadowFloor} with P_cm := the newest VERIFIED own shadow, a STUB newest image and no
 *       skip-safe candidate, so with {@code previous-verified} the floor is the previous verified shadow's P_s.
 *       Guards: L known, a term entry in the backup RecordingLog, {@code scan.known()}, bootstrap done
 *       and not fenced. The purge point is {@code min(floor, newest retrieved member set)}, segment aligned; with no
 *       retrieved set nothing is purged (as {@code ArchiveHousekeeping.purgeBelow} with no valid snapshot). Only the KEPT sets'
 *       recordings are checked to resolve (the trimmed older sets are gone by design), so the replica does not
 *       call {@code ArchiveHousekeeping.purgeBelow}, whose safety net would report every trimmed set as CRITICAL.</li>
 *   <li>{@link RetrievedSetTrim}, and the orphan purge through it.</li>
 * </ul>
 *
 * <p>Fences. While the replica HOLDS an oracle mismatch this thread keeps running: the log purge of L stays frozen
 * (the fence gate, so an offline replay from the previous VERIFIED shadow to the mismatch position stays possible),
 * the retrieved set at the mismatch position is pinned (never trimmed, not counted toward K), retention, the trim of
 * other sets and the orphan purge continue, and each pass ticks the hold's own bound. A history fence hands this
 * thread a one-slot suspect purge ({@link #request}): own shadows above the last EQUAL position (or the restore point,
 * whichever is higher; the ones at or below it are kept) are purged through
 * {@link ShadowRetention#purgeAbove} (counted {@code shadow_poisoned_purged_total}) while the fencing thread waits.</p>
 */
public final class ReplicaHousekeeping implements Runnable, AutoCloseable, ReplicaFence.SuspectPurge {

    private static final long PACE_MS = 200;

    private final ReplicaConfig cfg;
    private final Aeron aeron;
    private final AeronArchive.Context archiveContext;
    private final ReplicaFollower follower;
    private final ReplicaReadiness readiness;
    private final ShadowCounters shadowCounters;
    private final ShadowVerdicts verdicts;
    private final ShadowHousekeeping.Counters counters = new ShadowHousekeeping.Counters();
    private final NanoClock clock;
    private final ReplicaFollower.Halt halt;
    private final RetrievedSetTrim trim;
    /** Read at every pass, five times a second. */
    private final com.openexchange.cluster.RecordingLogReader recordingLog;

    private volatile boolean running = true;
    private AeronArchive archive;
    private ShadowCatalog catalog;
    private ShadowFloor floor;
    private ShadowRetention retention;
    private ShadowHousekeeping housekeeping;
    private Thread thread;
    private String lastRefusal;

    private volatile int retrievedSets;
    private volatile long retrievedBytes;
    private volatile long logPurgePosition = -1;
    private volatile long logPurgesTotal;
    private volatile long errorsTotal;
    private volatile long newestVerifiedPosition = -1;
    private long lastPurgeSet = -1;
    private final CrashedWriteSweep crashedWrites;
    private final java.util.Set<Long> aboveLSeen = new java.util.HashSet<>();
    private volatile LongSupplier backupState = () -> -1;
    private final AtomicReference<SuspectRequest> suspectRequest = new AtomicReference<>();
    private volatile long poisonedPurgedTotal;
    private long pinnedLogged = -1;
    /** The activity feed, or null; and the counters last reported (this thread only). */
    private volatile ReplicaActivity activity;
    private long reportedRetentionPurged;
    private long reportedFloor = -1;
    private long reportedCrashedPurged;

    public ReplicaHousekeeping(final ReplicaConfig cfg, final Aeron aeron, final AeronArchive.Context archiveContext,
                               final ReplicaFollower follower, final ReplicaReadiness readiness,
                               final ShadowCounters shadowCounters, final ShadowVerdicts verdicts,
                               final NanoClock clock, final ReplicaFollower.Halt halt) {
        this.cfg = Objects.requireNonNull(cfg, "cfg");
        this.aeron = Objects.requireNonNull(aeron, "aeron");
        this.archiveContext = Objects.requireNonNull(archiveContext, "archiveContext");
        this.follower = Objects.requireNonNull(follower, "follower");
        this.readiness = Objects.requireNonNull(readiness, "readiness");
        this.shadowCounters = Objects.requireNonNull(shadowCounters, "shadowCounters");
        this.verdicts = Objects.requireNonNull(verdicts, "verdicts");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.halt = Objects.requireNonNull(halt, "halt");
        this.trim = new RetrievedSetTrim(cfg.retrievedSetsKeep);
        this.recordingLog = new com.openexchange.cluster.RecordingLogReader(cfg.clusterDir(), clock);
        this.crashedWrites = new CrashedWriteSweep(new ShadowProducer(cfg.clusterId, ProducerKind.REPLICA, cfg.slot),
                "[REPLICA-HK]", System.out::println, shadowCounters);
    }

    /** The replica's activity feed: every purge this thread makes and every move of the shadow floor. */
    public void activity(final ReplicaActivity activity) {
        this.activity = Objects.requireNonNull(activity, "activity");
    }

    private void report(final ReplicaActivity.Kind kind, final long position, final long bytes,
                        final String message) {
        final ReplicaActivity a = activity;
        if (a != null) {
            a.emit(kind, null, position, ReplicaActivity.NONE, bytes, message);
        }
    }

    /** Retention purges, floor moves and crashed-write purges, from the counters' movement since the last pass. */
    private void reportCounters() {
        final long purged = counters.get(ShadowHousekeeping.Counter.RETENTION_PURGED_TOTAL);
        final long floorNow = counters.get(ShadowHousekeeping.Counter.FLOOR_POSITION);
        if (purged > reportedRetentionPurged) {
            report(ReplicaActivity.Kind.SHADOWS_PURGED, floorNow, ReplicaActivity.NONE, "retention purged "
                    + (purged - reportedRetentionPurged) + " own shadow(s) (SHADOW_RETAIN_N=" + cfg.retainN
                    + ", floor " + floorNow + ")");
        }
        reportedRetentionPurged = purged;
        if (floorNow > 0 && floorNow != reportedFloor) {
            report(ReplicaActivity.Kind.FLOOR_MOVED, floorNow, ReplicaActivity.NONE, "shadow floor at " + floorNow
                    + (reportedFloor > 0 ? " (was " + reportedFloor + ")" : "") + ": the log below it may be purged");
            reportedFloor = floorNow;
        }
        final long crashed = crashedWrites.purgedTotal();
        if (crashed > reportedCrashedPurged) {
            report(ReplicaActivity.Kind.CRASHED_WRITES_PURGED, ReplicaActivity.NONE, ReplicaActivity.NONE,
                    "purged " + (crashed - reportedCrashedPurged) + " crashed write(s) of producer R" + cfg.slot
                            + " left by an earlier process");
        }
        reportedCrashedPurged = crashed;
    }

    public void start() {
        if (thread != null) {
            throw new IllegalStateException("housekeeping already started");
        }
        thread = new Thread(this, "shadow-housekeeping-R" + cfg.slot);
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public void run() {
        while (running) {
            readiness.housekeepingTick();
            follower.holdTick();
            try {
                if (archive != null && !com.openexchange.cluster.ArchiveSessions.read(archive)) {
                    dropSession();
                    com.openexchange.cluster.ArchiveSessions.reopened();
                }
                serveSuspectPurge();
                pass();
            } catch (final RuntimeException failed) {
                errorsTotal++;
                System.err.println("[REPLICA-HK] housekeeping pass failed (archive client reconnected next pass): "
                        + failed);
                dropSession();
            } catch (final Error fatal) {
                halt.fatal("FATAL replica: housekeeping thread failed: " + fatal);
                return;
            }
            sleep(PACE_MS);
        }
    }

    /** One pass; package-visible for tests that drive it without the thread. */
    void pass() {
        if (archive == null) {
            archive = AeronArchive.connect(archiveContext.clone().aeron(aeron).ownsAeronClient(false));
        }
        if (housekeeping == null && !build()) {
            if (follower.heldOnRecord()) {
                trimRetrievedSets(); // may never know a genesis; the pins alone decide what stays
            }
            return;
        }
        housekeeping.poll();
        final ShadowCatalog.Scan scan = housekeeping.scan();
        sweepCrashedWrites(scan);
        newestVerifiedPosition = newestVerified(scan);
        final String waits = purgeGate(follower.bootstrapDone(), follower.clusterChecked(), follower.fenced());
        final String gate = waits == null && follower.holding() ? "held on an oracle mismatch on record" : waits;
        if (gate != null) {
            refusedOnce("[REPLICA-HK] the log purge and the orphan purge wait: " + gate);
            if (follower.holding() && !follower.heldOnRecord()) {
                // the hold freezes the log purge only: orphans are not an input of the disagreement
                findOrphansAboveL();
                purgeOrphans();
            }
        } else {
            purgeLog(scan);
            findOrphansAboveL();
            purgeOrphans();
        }
        trimRetrievedSets();
        reportCounters();
    }

    private void trimRetrievedSets() {
        final Set<Long> pinned = pinned();
        final RetrievedSetTrim.Pass t = trim.apply(recordingLog, archive,
                pinned != null && !cfg.off.contains(ReplicaNegativeControl.SET_TRIM_OFF),
                pinned == null ? Set.of() : pinned);
        retrievedSets = t.setsPresent();
        retrievedBytes = t.bytesPresent();
        if (t.setsPurged() > 0) {
            report(ReplicaActivity.Kind.RETRIEVED_SETS_TRIMMED, ReplicaActivity.NONE, ReplicaActivity.NONE,
                    "purged " + t.setsPurged() + " retrieved member snapshot set(s) (recordings "
                            + t.purgedRecordings() + "); kept " + t.setsPresent() + " at " + t.keptPositions()
                            + " (REPLICA_RETRIEVED_SETS_KEEP=" + cfg.retrievedSetsKeep + ")");
        }
    }

    /** What the backup's recording log and the mark in {@code BASE_DIR} say about dropped entries. */
    private com.openexchange.cluster.shadow.DroppedState droppedEntries() {
        final com.openexchange.cluster.KnownTerms now = com.openexchange.cluster.KnownTerms.read(cfg.clusterDir(),
                recordingLog);
        final com.openexchange.cluster.KnownTerms before = com.openexchange.cluster.KnownTerms.marked(cfg.baseDir);
        return (term, position) -> now.passed(term, position) != null || before.passed(term, position) != null;
    }

    private boolean build() {
        final long genesis = follower.knownGenesis();
        if (genesis <= 0) {
            refusedOnce("[REPLICA-HK] no genesis known yet (bootstrap, or a genesis start before the ADOPT frame): retention and"
                    + " the log purge wait");
            return false;
        }
        final long timeoutNs = TimeUnit.MILLISECONDS.toNanos(cfg.loadTimeoutMs);
        catalog = new ShadowCatalog(aeron, archive, cfg.engineId, cfg.clusterId, genesis, verdicts,
                ShadowCatalog.DEFAULT_LIST_BATCH, clock, timeoutNs, shadowCounters).dropped(this::droppedEntries);
        final ShadowFloor[] holder = new ShadowFloor[1];
        final LongSupplier newestVerified = () -> newestVerified(holder[0] == null ? null : holder[0].scan());
        // the replica's own floor: one producer by construction, so any VERIFIED shadow anchors here
        floor = new ShadowFloor(newestVerified, () -> ShadowFloor.NewestImage.STUB, header -> false,
                cfg.floorMargin, ShadowFloor.AnchorRule.ANY_VERIFIED, this::logStart, counters);
        holder[0] = floor;
        try {
            retention = new ShadowRetention(catalog, floor, cfg.retainN, counters);
        } catch (final IllegalStateException secondOwner) {
            halt.fatal("FATAL replica: " + secondOwner.getMessage());
            running = false;
            return false;
        }
        housekeeping = new ShadowHousekeeping(catalog, retention, floor, clock, cfg.scanPeriodMs, cfg.deepReadPaceMs,
                () -> { }, counters);
        System.out.println("[REPLICA-HK] armed: archive=" + catalog.archiveId() + " genesisId=" + genesis
                + " retainN=" + cfg.retainN + " margin=" + cfg.floorMargin.text() + " retrievedSetsKeep="
                + cfg.retrievedSetsKeep + " scanPeriodMs=" + cfg.scanPeriodMs);
        return true;
    }

    /**
     * A {@code kill -9} in the middle of a write leaves a TOO_SHORT or NO_TRAILER recording of this replica's producer
     * that no writer will clean up: the kit's {@link CrashedWriteSweep} (shared with the member producer) purges this
     * producer's copies whose seq is below the one its writer uses next, through retention.
     */
    private void sweepCrashedWrites(final ShadowCatalog.Scan scan) {
        crashedWrites.sweep(scan, follower.nextProducerSeq(), retention);
    }

    /**
     * The retrieved sets an oracle mismatch disagreed with, latched now or on record: never trimmed while the replica
     * holds them. Null when the record names no position: then nothing is trimmed.
     */
    private Set<Long> pinned() {
        if (cfg.off.contains(ReplicaNegativeControl.MISMATCH_PIN_OFF)) {
            return Set.of();
        }
        final Set<Long> pinned = follower.pinnedPositions();
        final long p = follower.mismatchPosition();
        if (pinned == null || p < 0) {
            return pinned;
        }
        if (pinnedLogged != p) {
            pinnedLogged = p;
            System.err.println("[REPLICA-HK] CRITICAL: the retrieved member set at " + p + " is pinned (the oracle"
                    + " disagreed with it); the log purge is frozen at " + logPurgePosition);
        }
        return pinned;
    }

    /** The bootstrap's orphans, once bootstrap is done and the follower is not fenced (or holds a mismatch). */
    private void purgeOrphans() {
        final java.util.Collection<Long> candidates = follower.orphanRecordings();
        if (candidates.isEmpty() || follower.heldOnRecord()
                || !follower.holding() && purgeGate(follower.bootstrapDone(),
                follower.clusterChecked(), follower.fenced()) != null) {
            return;
        }
        final List<Long> gone = trim.purgeOrphans(cfg.clusterDir(), archive, follower.logRecordingId(), candidates,
                cfg.clusterStreams());
        for (final long id : gone) {
            follower.orphanGone(id);
        }
        if (!gone.isEmpty()) {
            report(ReplicaActivity.Kind.ORPHANS_PURGED, ReplicaActivity.NONE, ReplicaActivity.NONE, "purged "
                    + gone.size() + " orphan recording(s) " + gone);
        }
    }

    /**
     * Null when the log purge and the orphan purge may run, else why not: bootstrap done, the cluster check passed,
     * not fenced.
     */
    static String purgeGate(final boolean bootstrapDone, final boolean clusterChecked, final String fenced) {
        if (!bootstrapDone) {
            return "bootstrap not done";
        }
        if (fenced != null) {
            return "fenced";
        }
        if (!clusterChecked) {
            return "the cluster check has not passed";
        }
        return null;
    }

    /**
     * Recordings above L on the cluster streams that the RecordingLog does not reference and that
     * are stopped (sets a failed backup cycle retrieved and never recorded) become orphans after two consecutive
     * passes that both saw them with the backup BACKING_UP: an in-flight retrieval is either still recording or
     * referenced once its cycle reaches BACKING_UP. The purge re-checks each id first.
     */
    private void findOrphansAboveL() {
        final long l = follower.logRecordingId();
        if (l < 0) {
            return;
        }
        if (backupState.getAsLong() != ReplicaReadiness.BACKING_UP) {
            aboveLSeen.clear();
            return;
        }
        final java.util.List<Long> now = ClusterIdentityCheck.orphans(archive, cfg.clusterDir(), l,
                cfg.clusterStreams(), true);
        for (final long id : now) {
            if (aboveLSeen.contains(id) && follower.addOrphan(id)) {
                System.err.println("[REPLICA-HK] CRITICAL: orphan recording rec=" + id + " above L=" + l + " on a"
                        + " cluster stream, stopped and not referenced by the backup RecordingLog in two passes with the"
                        + " backup BACKING_UP (a failed backup cycle left it); purged");
            }
        }
        aboveLSeen.clear();
        aboveLSeen.addAll(now);
    }

    // ------------------------------------------------------------------------------------------------ suspect purge

    /** One history fence's request; completed by this thread. */
    private static final class SuspectRequest implements ReplicaFence.Pending {
        final long above;
        final String reason;
        final CountDownLatch done = new CountDownLatch(1);
        volatile int suspects = -1;
        volatile int purged = -1;

        SuspectRequest(final long above, final String reason) {
            this.above = above;
            this.reason = reason;
        }

        @Override
        public int await(final long timeoutMs) throws InterruptedException {
            return done.await(timeoutMs, TimeUnit.MILLISECONDS) ? purged : -1;
        }

        @Override
        public int suspects() {
            return suspects;
        }

        void complete(final int n) {
            purged = n;
            done.countDown();
        }
    }

    private void dropSession() {
        CloseHelper.quietClose(retention);
        retention = null;
        housekeeping = null;
        CloseHelper.quietClose(archive);
        archive = null;
    }

    /** A history fence asks for the suspect purge; served at the start of this thread's next pass. */
    @Override
    public ReplicaFence.Pending request(final long above, final String reason) {
        final SuspectRequest r = new SuspectRequest(above, reason);
        suspectRequest.set(r);
        return r;
    }

    private void serveSuspectPurge() {
        final SuspectRequest r = suspectRequest.getAndSet(null);
        if (r == null) {
            return;
        }
        try {
            if (archive == null) {
                archive = AeronArchive.connect(archiveContext.clone().aeron(aeron).ownsAeronClient(false));
            }
            if (retention == null && !build()) {
                System.err.println("[REPLICA-HK] history fence: no genesis known, no shadow can exist: nothing to"
                        + " purge above " + r.above);
                r.suspects = 0;
                r.complete(0);
                return;
            }
            final List<com.openexchange.cluster.shadow.ShadowCatalog.PurgeResult> results = retention.purgeAbove(
                    r.above, ProducerKind.REPLICA.code(), cfg.slot, r.reason, n -> r.suspects = n);
            final StringBuilder line = new StringBuilder();
            int purged = 0;
            for (final com.openexchange.cluster.shadow.ShadowCatalog.PurgeResult result : results) {
                if (result.purged()) {
                    purged++;
                    poisonedPurgedTotal++;
                    final ShadowEntry e = result.target();
                    final com.openexchange.cluster.shadow.ShadowHeader h = e == null ? null : e.header();
                    line.append(line.length() == 0 ? "" : " ")
                            .append(h != null ? h.logPosition() : e == null || e.alias() == null ? -1
                                    : e.alias().logPosition())
                            .append(':').append(h != null ? h.kindEnum() : "UNREADABLE_HEADER");
                }
            }
            System.err.println("[REPLICA-HK] CRITICAL: poisoned shadows purged: [" + line + "] (above " + r.above
                    + ", the last EQUAL position or the restore point; kept at or below " + r.above + "; "
                    + (results.size() - purged) + " refused)");
            report(ReplicaActivity.Kind.SHADOWS_PURGED, r.above, ReplicaActivity.NONE, "history fence: purged "
                    + purged + " suspect shadow(s) above " + r.above + " [" + line + "]; "
                    + (results.size() - purged) + " refused");
            r.complete(purged);
        } catch (final RuntimeException failed) {
            System.err.println("[REPLICA-HK] CRITICAL: history fence: the suspect purge failed: " + failed);
            throw failed; // never completed: the fencing thread times out with the wipe line
        }
    }

    /** {@code shadow_poisoned_purged_total}: shadows the history fence's suspect purge removed. */
    public long poisonedPurgedTotal() {
        return poisonedPurgedTotal;
    }

    /** The backup state counter ({@code ClusterBackup.State} code), read by the above-L orphan rule. */
    public void backupState(final LongSupplier state) {
        this.backupState = Objects.requireNonNull(state, "state");
    }

    private static long newestVerified(final ShadowCatalog.Scan scan) {
        long newest = -1;
        if (scan != null) {
            for (final LogicalShadow v : scan.verified()) {
                newest = Math.max(newest, v.logPosition());
            }
        }
        return newest;
    }

    private long logStart() {
        final long l = follower.logRecordingId();
        if (l < 0 || archive == null) {
            return -1;
        }
        final long[] d = {-1};
        archive.listRecording(l, (controlSessionId, correlationId, id, startTimestamp, stopTimestamp, startPosition,
                stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId, streamId,
                strippedChannel, originalChannel, sourceIdentity) -> d[0] = startPosition);
        return d[0];
    }

    /** The log purge, guarded; never above the floor. */
    private void purgeLog(final ShadowCatalog.Scan scan) {
        // the floor requests a pass when a VERIFIED shadow appears; the purge point is also bounded by the newest
        // retrieved member set, which the backup fetches at its NEXT query, so a pass also runs when a newer set
        // arrives (otherwise L would reach the floor one member snapshot late)
        final TreeMap<Long, List<RecordingLog.Entry>> setsNow = RetrievedSetTrim.sets(recordingLog);
        final long newestSetNow = setsNow.isEmpty() ? -1 : setsNow.firstKey();
        if (!floor.purgeRequested() && newestSetNow == lastPurgeSet) {
            return;
        }
        final long l = follower.logRecordingId();
        if (l < 0 || scan == null || !scan.known() || purgeGate(follower.bootstrapDone(), follower.clusterChecked(),
                follower.fenced()) != null) {
            return;
        }
        if (!hasTermEntry(l)) {
            refusedOnce("[REPLICA-HK] the backup RecordingLog has no term entry for L=" + l + " yet: no log purge");
            return;
        }
        long target = floor.getAsLong(); // consumes the request
        lastPurgeSet = newestSetNow;
        if (cfg.off.contains(ReplicaNegativeControl.FLOOR_MARGIN_IGNORED)) {
            target = newestVerifiedPosition;
            System.err.println("[REPLICA-HK] NC FLOOR_MARGIN_IGNORED: purging to the newest verified shadow " + target);
        }
        if (target <= 0) {
            return;
        }
        final TreeMap<Long, List<RecordingLog.Entry>> sets = setsNow;
        if (sets.isEmpty()) {
            refusedOnce("[REPLICA-HK] no retrieved member snapshot set yet: the log of L is not purged (as ArchiveHousekeeping.purgeBelow with no valid snapshot)");
            return;
        }
        final long newestSet = sets.firstKey();
        for (final RecordingLog.Entry e : sets.firstEntry().getValue()) {
            if (archive.listRecording(e.recordingId, (a, b, c, x, f, g, h, i, j, k, m, n, o, p, q, r) -> { }) == 0) {
                System.err.println("[REPLICA-HK] CRITICAL: the newest retrieved member set at " + newestSet
                        + " references recording " + e.recordingId + " (serviceId=" + e.serviceId
                        + ") that is NOT in the archive: the oracle input is incomplete");
            }
        }
        final long purgePoint = Math.min(target, newestSet);
        final long[] d = new long[3];
        if (archive.listRecording(l, (controlSessionId, correlationId, id, startTimestamp, stopTimestamp,
                startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength,
                sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) -> {
            d[0] = startPosition;
            d[1] = segmentFileLength;
            d[2] = termBufferLength;
        }) == 0) {
            refusedOnce("[REPLICA-HK] L=" + l + " is not in the archive: no log purge");
            return;
        }
        final long start = d[0];
        final long newStart = AeronArchive.segmentFileBasePosition(start, purgePoint, (int)d[2], (int)d[1]);
        if (newStart > start) {
            archive.purgeSegments(l, newStart);
            logPurgesTotal++;
            System.out.println("[REPLICA-HK] purged L=" + l + " segments " + start + " -> " + newStart + " (floor "
                    + target + ", newest retrieved set " + newestSet + ")");
            report(ReplicaActivity.Kind.LOG_PURGED, newStart, newStart - start, "purged the segments of L=" + l
                    + " below " + newStart + " (was from " + start + "; floor " + target + ", newest retrieved set "
                    + newestSet + ")");
        }
        logPurgePosition = Math.max(start, newStart);
    }

    private boolean hasTermEntry(final long recordingId) {
        return recordingLog.exists() && recordingLog.read().findLastTermRecordingId() == recordingId;
    }

    private void refusedOnce(final String line) {
        if (!line.equals(lastRefusal)) {
            lastRefusal = line;
            System.out.println(line);
        }
    }

    private static void sleep(final long ms) {
        try {
            Thread.sleep(ms);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        running = false;
        final Thread t = thread;
        if (t != null && t != Thread.currentThread()) {
            try {
                t.join(10_000);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        CloseHelper.quietClose(retention);
        CloseHelper.quietClose(archive);
    }

    // ------------------------------------------------------------------------------------------------ queries

    public ShadowHousekeeping.Counters counters() {
        return counters;
    }

    /** Null before the genesis is known. */
    public ShadowHousekeeping housekeeping() {
        return housekeeping;
    }

    public int retrievedSets() {
        return retrievedSets;
    }

    public long retrievedBytes() {
        return retrievedBytes;
    }

    public long retrievedSetsPurgedTotal() {
        return trim.setsPurgedTotal();
    }

    /** {@code shadow_log_purge_position}: L's start after the last purge pass, -1 before. */
    public long logPurgePosition() {
        return logPurgePosition;
    }

    public long logPurgesTotal() {
        return logPurgesTotal;
    }

    /** {@code shadow_replica_crashed_writes_purged_total}. */
    public long crashedWritesPurgedTotal() {
        return crashedWrites.purgedTotal();
    }

    public long errorsTotal() {
        return errorsTotal;
    }

    public Thread thread() {
        return thread;
    }
}
