// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.log.ClusterLogListener;
import com.openexchange.cluster.log.ClusterLogReader;
import com.openexchange.cluster.log.ClusterLogReaderStoppedException;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.log.SkipWindow;
import com.openexchange.cluster.KnownTerms;
import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ShadowAlias;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowCounters;
import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.cluster.shadow.ShadowHeader;
import com.openexchange.cluster.shadow.ShadowIdentity;
import com.openexchange.cluster.shadow.ShadowImageLoader;
import com.openexchange.cluster.shadow.ShadowPullSettings;
import com.openexchange.cluster.shadow.ShadowPuller;
import com.openexchange.cluster.shadow.ShadowStub;
import com.openexchange.cluster.shadow.ShadowVerdicts;
import io.aeron.Aeron;
import io.aeron.ChannelUri;
import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.codecs.ClusterAction;
import io.aeron.cluster.codecs.CloseReason;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.SystemNanoClock;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/**
 * The member's restore from a {@link ShadowStub} inside {@code onStart}. Selection over ONE scan of
 * the local catalog, in the order below, the first candidate that passes EVERY pre-engine check is the one restored, and
 * there is never a second {@code restore} in this process (the engine is final, option (a)):
 *
 * <ol>
 *   <li><b>EQUAL</b> {@code equalAt(P_cm)}: CONFLICT is CRITICAL and means "no candidate"; a loader or identity
 *       refusal is counted and falls through.</li>
 *   <li><b>SKIP</b> {@code newestAtOrAbove(P_cm + 1)}: CONFLICT, not skip-safe, or a refusal abandons SKIP for
 *       this boot.</li>
 *   <li><b>TAIL</b> downwards from P_cm over {@code newestBelow(pos, logStart)}: CONFLICT and
 *       refusals continue below; the single-recording precondition is a pre-engine check.</li>
 *   <li><b>PULL</b> (only with {@code SHADOW_PULL_SOURCES} set): one startup pull from the sources' archives,
 *       bounded by {@code SHADOW_PULL_STARTUP_WAIT_MS}; after a VERIFIED pull one re-scan and one repeat of rules
 *       1-3, no loop.</li>
 *   <li><b>Virtual genesis</b> when its precondition holds, loud.</li>
 *   <li>An image left by {@link RestorableEngine#journalsEndBelow}: rules 1 and 3 pass over one whose records this
 *       member's journals lack, because a replay from further back writes them again. Without such a replay it is
 *       restored after all, and the engine decides.</li>
 *   <li>Otherwise {@link Halt} with the reasons.</li>
 * </ol>
 *
 * <p>Pre-engine checks of a candidate: {@link ShadowImageLoader#load} into a buffer of {@code header.payloadLength}
 * bytes (header, trailer, digest), {@link ShadowIdentity#check} under STRICT, skip-safe for SKIP, one recording for
 * TAIL. Then {@code applier.restore}, {@code restored.stampLogPosition(P_s)}, the post-restore cross-check
 * ({@link ShadowIdentity#matches}) and the witness {@code lastLogTime <= header.clusterTime} (one-directional,
 * see there). A failure after {@code restore} halts.</p>
 *
 * <p>The TAIL replay runs here, inside {@code onStart} before the service acks: a
 * session-scoped replay of {@code (P_s, P_cm]} from the local log recording, read by {@link ClusterLogReader} into an
 * adapter that calls the SAME applier entries as the live wrappers with the reader's frame-end positions,
 * updates the service's term id on every term event, and discards the events the applier emits through a
 * counting sink ({@link RestorableEngine#dropEvents}: nothing is published from {@code onStart}). Every wait has a deadline
 * from a setting; a watchdog covers an apply that blocks inside the money-journal ring.</p>
 *
 * <p>Never writes {@code RecordingLog}, never schedules, never publishes, never purges (the startup puller purges
 * only the partial or refused copies it created itself).</p>
 */
public final class ShadowRestore {

    /** A halt of the restore protocol: the service prints it, fences and runs {@code failFast}. */
    public static final class Halt extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public Halt(final String message) {
            super(message);
        }

        public Halt(final String message, final Throwable cause) {
            super(message, cause);
        }
    }

    /** The restore paths. */
    public enum Path { EQUAL, SKIP, TAIL, VIRTUAL_GENESIS }

    /**
     * What the restore did. {@code window} is non-null for SKIP only; {@code leadershipTermId} is the service's term id
     * after the restore (the stub's on every path, checked against the tail on TAIL and virtual genesis).
     */
    public record Outcome(Path path, long imagePosition, long logPosition, long leadershipTermId, SkipWindow window,
                   ShadowHeader header, long recordingId) {
    }

    /** What the restore needs from the cluster, all read at {@code onStart} (log-derived or node-local I/O). */
    public record Inputs(File clusterDir, AeronArchive.Context archiveContext, int clusterId, long recoveryPosition) {
    }

    /**
     * What the startup pull (3b) needs: the {@code SHADOW_PULL_*} rows (disabled: 3b is skipped), this node's host
     * for the listing clients' response channel, what the puller presents to a source archive (this member's REPLICA
     * credential; required when the pull is enabled, null when it is disabled), the service's role, a readiness
     * detail sink and a hook that sees the puller (the host exports its counters).
     *
     * <p>An opaque handle: it has no accessor, so the service that receives it from ClusterConfig's readers cannot
     * reach the credential; only this class reads its fields.</p>
     */
    public static final class StartupPull {
        private final ShadowPullSettings settings;
        private final String responseHost;
        private final io.aeron.security.CredentialsSupplier credentials;
        private final java.util.function.BooleanSupplier leaderNow;
        private final Consumer<String> status;
        private final Consumer<ShadowPuller> created;

        public StartupPull(final ShadowPullSettings settings, final String responseHost,
                    final io.aeron.security.CredentialsSupplier credentials,
                    final java.util.function.BooleanSupplier leaderNow, final Consumer<String> status,
                    final Consumer<ShadowPuller> created) {
            this.settings = Objects.requireNonNull(settings, "settings");
            this.responseHost = Objects.requireNonNull(responseHost, "responseHost");
            if (settings.enabled()) {
                Objects.requireNonNull(credentials,
                        "credentials: a source archive admits no listing or replication session without one");
            }
            this.credentials = credentials;
            this.leaderNow = Objects.requireNonNull(leaderNow, "leaderNow");
            this.status = Objects.requireNonNull(status, "status");
            this.created = Objects.requireNonNull(created, "created");
        }

        public static StartupPull disabled() {
            return new StartupPull(ShadowPullSettings.disabled(), "localhost", null, () -> false, t -> { }, p -> { });
        }
    }

    /** A loaded candidate that passed every pre-engine check. */
    private record Loaded(LogicalShadow shadow, ShadowEntry entry, ShadowImageLoader.LoadedShadow image) {
    }

    /** A valid term entry: its term, base, recording, and the next term's base (or MAX for the last). */
    record Term(long termId, long base, long recordingId, long nextBase) {
    }

    /** The terms of this member: the bases of its valid term entries, and the bound the later ones set for each. */
    private record TermLookup(Map<Long, Long> bases, KnownTerms known) implements ShadowIdentity.TermBaseLookup {
        @Override
        public long termBaseOf(final long leadershipTermId) {
            return bases.getOrDefault(leadershipTermId, -1L);
        }

        @Override
        public long endOf(final long leadershipTermId) {
            final KnownTerms.Bound bound = known.boundOf(leadershipTermId);
            return bound == null ? Long.MAX_VALUE : bound.base();
        }
    }

    static final int TAIL_FRAGMENT_LIMIT = 64;
    private static final long WATCHDOG_GRACE_NS = TimeUnit.SECONDS.toNanos(1);

    private final Inputs in;
    private final MemberShadowEngine engine;
    private final RestorableEngine restored;
    private final ShadowEngine applier;
    private final SnapshotModeSettings settings;
    private final SnapshotModeCounters counters;
    private final ShadowCounters shadowCounters;
    private final ShadowVerdicts verdicts;
    private final MemberShadowFaults faults;
    private final LongConsumer termSink;
    private final Consumer<String> watchdogHalt;
    private final StartupPull pull;
    private final NanoClock clock = SystemNanoClock.INSTANCE;

    /**
     * The cross-check of a tail term event's cluster time unit against the configured and the bound unit, before the
     * event reaches the applier: the service's own bind, which halts the member by name ({@code cluster-time-unit}).
     */
    @FunctionalInterface
    public interface TermUnitCheck {
        void check(TimeUnit reported, String source);
    }

    /** Set by the service; a tail that meets a term event without one halts (it would bind an unchecked unit). */
    private TermUnitCheck termUnitCheck;

    /** Wire the service's cluster time unit check for the term events of a tail. */
    public ShadowRestore clusterTimeUnit(final TermUnitCheck check) {
        this.termUnitCheck = Objects.requireNonNull(check, "check");
        return this;
    }

    /** The member's one tail read budget; its own from the settings when the service did not wire one. */
    private com.openexchange.cluster.journal.TailReadBudget tailReadBudget;

    /** Wire the member's one tail read budget (shared with the housekeeping and the engine's other journal reads). */
    public ShadowRestore tailReadBudget(final com.openexchange.cluster.journal.TailReadBudget budget) {
        this.tailReadBudget = Objects.requireNonNull(budget, "budget");
        return this;
    }

    private com.openexchange.cluster.journal.TailReadBudget tailReadBudget() {
        if (tailReadBudget == null) {
            tailReadBudget = settings.newTailReadBudget();
        }
        return tailReadBudget;
    }

    /**
     * What this restore's money journal tail reads delivered so far, by recording: one per boot, so a read that ran
     * out of time is resumed by the next one (in this call, or at the second read after a pull) instead of starting
     * over, and a restore reaches what the housekeeping's periodic reads reach over several periods.
     */
    private final JournalTail.Memory journalTail;
    /** The end of {@code JOURNAL_TAIL_RESTORE_BUDGET_MS}, set at this restore's first money journal tail read. */
    private long journalTailBudgetEndNs;
    private boolean journalTailBudgetStarted;

    private boolean restoreAttempted;
    /** True while the SKIP the order journal refused is taken because no other path replays the log. */
    private boolean skipOverOrderJournal;
    /** Why this member's journals do not go with the skip candidate; null: they do, or there was none. */
    private RuntimeException skipRefusal;
    /** How far the replay is: the last entry applied, and the last read of the log. */
    private volatile long tailAt = -1;
    private volatile long tailReadAt = -1;
    /** The positions of the images refused for dropped entries: each is counted and logged once. */
    private final java.util.Set<Long> droppedImages = new java.util.HashSet<>();
    /** The newest position this member's archive held an image of, in the last scan. */
    private long newestHeld = -1;

    /**
     * @param engine       the engine's id, name, self-check and journal
     * @param restored     the live engine this restore fills
     * @param termSink     sets the SERVICE's leadership term id (the applier knows nothing of terms)
     * @param watchdogHalt logs and stops the node from the watchdog thread when an apply blocks past the tail deadline
     */
    public ShadowRestore(final Inputs in, final MemberShadowEngine engine, final RestorableEngine restored,
                  final SnapshotModeSettings settings,
                  final SnapshotModeCounters counters, final ShadowCounters shadowCounters, final ShadowVerdicts verdicts,
                  final MemberShadowFaults faults, final LongConsumer termSink,
                  final Consumer<String> watchdogHalt, final StartupPull pull) {
        this.in = Objects.requireNonNull(in, "in");
        this.pull = Objects.requireNonNull(pull, "pull");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.restored = Objects.requireNonNull(restored, "restored");
        this.applier = Objects.requireNonNull(restored.applier(), "applier");
        this.journalTail = Objects.requireNonNull(engine.journalTail(), "journalTail");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.counters = Objects.requireNonNull(counters, "counters");
        this.shadowCounters = Objects.requireNonNull(shadowCounters, "shadowCounters");
        this.verdicts = Objects.requireNonNull(verdicts, "verdicts");
        this.faults = Objects.requireNonNull(faults, "faults");
        this.termSink = Objects.requireNonNull(termSink, "termSink");
        this.watchdogHalt = Objects.requireNonNull(watchdogHalt, "watchdogHalt");
    }

    // ------------------------------------------------------------------------------------------- stub

    /** The kit envelope the stub is sealed in; a fresh instance per call, no shared state between threads. */
    public static com.openexchange.cluster.SnapshotEnvelope envelope() {
        return new com.openexchange.cluster.SnapshotEnvelope();
    }

    /** What the opened envelope holds: a stub, or the payload whose layout tag the codec reads. */
    public record Peek(int payloadOffset, int payloadLength, boolean stub, long tag) {
        /** Anything that is neither a stub nor one of {@code layouts} is refused with the codec's wording. */
        public void requireFullImage(final com.openexchange.cluster.SnapshotLayouts<?> layouts) {
            try {
                layouts.readerFor(tag);
            } catch (final IllegalStateException refused) {
                throw new IllegalStateException(refused.getMessage() + " (a shadow stub carries tag " + ShadowStub.STUB_TAG
                        + ")", refused);
            }
        }
    }

    /** The envelope first (magic, version, length, CRC32C), then the first payload long. */
    public static Peek peek(final DirectBuffer image, final int length) {
        final int payloadLength = envelope().open(image, length);
        final int offset = com.openexchange.cluster.SnapshotEnvelope.payloadOffset();
        final long tag = payloadLength >= Long.BYTES ? image.getLong(offset) : Long.MIN_VALUE;
        return new Peek(offset, payloadLength, ShadowStub.isStubPayload(image, offset, payloadLength), tag);
    }

    /** The stub inside an opened envelope, with its consistency checks; every refusal is a {@link Halt}. */
    public static ShadowStub decodeStub(final DirectBuffer image, final int payloadOffset, final int payloadLength,
                                 final int engineId, final int clusterId, final long recoveryPosition) {
        final ShadowStub.Decoded d = ShadowStub.decode(image, payloadOffset, payloadLength, engineId, clusterId);
        if (!d.ok()) {
            throw new Halt("FATAL shadow restore: stub refused: " + d.refusal());
        }
        final ShadowStub stub = d.stub();
        if (stub.logPosition() != recoveryPosition) {
            throw new Halt("FATAL shadow restore: stub P_cm " + stub.logPosition() + " != recovery position " + recoveryPosition);
        }
        return stub;
    }

    // ------------------------------------------------------------------------------------------- the protocol

    public Outcome run(final ShadowStub stub) {
        final long pCm = stub.logPosition();
        final long startNs = clock.nanoTime();
        final List<Term> terms = readTerms(in.clusterDir());
        if (terms.isEmpty()) {
            throw new Halt("FATAL shadow restore: stub at P_cm=" + pCm + " but " + in.clusterDir()
                    + " holds no valid term entry: no local log to restore from");
        }
        final Term lastTerm = terms.get(terms.size() - 1);
        final long logRecordingId = lastTerm.recordingId();
        final Map<Long, Long> termBases = new HashMap<>();
        for (final Term t : terms) {
            termBases.put(t.termId(), t.base());
        }
        final ShadowIdentity.LocalIdentity local = new ShadowIdentity.LocalIdentity(engine.engineId(),
                in.clusterId(), stub.genesisId(), new TermLookup(termBases, KnownTerms.read(in.clusterDir())));

        AeronArchive archive = null;
        try {
            archive = AeronArchive.connect(in.archiveContext().clone());
            final Aeron aeron = archive.context().aeron();
            final long logStart = archive.getStartPosition(logRecordingId);
            final long loadTimeoutNs = TimeUnit.MILLISECONDS.toNanos(settings.loadTimeoutMs());
            final ShadowCatalog catalog = new ShadowCatalog(aeron, archive, engine.engineId(),
                    in.clusterId(), stub.genesisId(), verdicts, ShadowCatalog.DEFAULT_LIST_BATCH, clock, loadTimeoutNs,
                    shadowCounters);
            final ShadowImageLoader loader = new ShadowImageLoader(aeron, archive, verdicts, clock, loadTimeoutNs,
                    shadowCounters);
            // a descriptor this restore's first scan cannot read (a segment file gone: the archive answers only after
            // its replay connect timeout) stays SCAN_ERROR for the rest of the restore instead of being read again
            catalog.holdUnknown(true);
            final long scan0 = clock.nanoTime();
            final ShadowCatalog.Scan scan = catalog.scan();
            counters.set(SnapshotModeCounters.C.RESTORE_CANDIDATES_SCANNED, scan.all().size());
            System.out.println("[shadow restore] restore from stub P_cm=" + pCm + " term=" + stub.leadershipTermId()
                    + " genesisId=" + stub.genesisId() + ": " + scan.all().size() + " shadow recording(s), usable="
                    + scan.usable().size() + " conflicts=" + scan.conflicts().size() + " errors=" + scan.errors()
                    + " logRecording=" + logRecordingId + " logStart=" + logStart + " scan_ms="
                    + TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - scan0));

            int otherVersion = 0;
            for (final ShadowEntry e : scan.all()) {
                if (e.versionUnsupported()) {
                    otherVersion++;
                    counters.refuse(SnapshotModeCounters.Refusal.VERSION_UNSUPPORTED);
                    System.out.println("[shadow restore] rec=" + e.recordingId() + " refused: " + e.reason()
                            + " (this build reads shadow version " + ShadowHeader.VERSION + ")");
                }
            }

            Selection sel = select(scan, pCm, logStart, terms, local, loader, aeron, archive, stub.genesisId());

            // 3b. PULL (only with sources configured): one bounded startup pull, then one repeat of rules 1-3. Not for an
            // image that was left for a replay: another copy of it changes nothing
            String pulled = "disabled: " + ShadowPullSettings.SOURCES + " empty";
            Loaded journalBehindSkip = sel.journalBehindSkip();
            if (sel.chosen() == null && sel.left() == null && pull.settings.enabled()) {
                final ShadowPuller.Report report = pull(aeron, pCm, logStart, stub.genesisId());
                pulled = report.text();
                if (report.kind() == ShadowPuller.Report.Kind.VERIFIED) {
                    final long scan1 = clock.nanoTime();
                    final ShadowCatalog.Scan again = catalog.scan();
                    counters.set(SnapshotModeCounters.C.RESTORE_CANDIDATES_SCANNED, again.all().size());
                    System.out.println("[shadow restore] after the pull: " + again.all().size()
                            + " shadow recording(s), usable=" + again.usable().size() + " errors=" + again.errors()
                            + " scan_ms=" + TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - scan1)
                            + "; rules 1-3 once more");
                    sel = select(again, pCm, logStart, terms, local, loader, aeron, archive, stub.genesisId());
                    if (sel.journalBehindSkip() != null) {
                        journalBehindSkip = sel.journalBehindSkip();
                    }
                }
            }

            if (sel.chosen() != null) {
                // the tail replays the ONE recording the precondition named, not merely the newest term's
                final long tailRecording = sel.path() == Path.TAIL
                        ? rangeRecording(terms, sel.chosen().shadow().logPosition(), pCm) : logRecordingId;
                return restoreFrom(sel.chosen(), sel.path(), stub, tailRecording, aeron, archive, startNs);
            }

            // 4. virtual genesis, else 5. halt
            final String precondition = faults.virtualGenesisPreconditionFaked() ? null
                    : virtualGenesisPrecondition(terms, logStart, pCm);
            if (precondition == null) {
                return virtualGenesis(stub, rangeRecording(terms, 0, pCm), aeron, archive, startNs);
            }
            if (sel.left() != null) {
                System.out.println("[shadow restore] " + sel.leftPath() + " P_s=" + sel.left().shadow().logPosition()
                        + " taken although the journals end below it: nothing replays the log from further back (TAIL "
                        + (sel.tailNotes().isEmpty() ? "none" : String.join(" ", sel.tailNotes()))
                        + ", virtual genesis refused: " + precondition + ")");
                return restoreFrom(sel.left(), sel.leftPath(), stub, sel.leftPath() == Path.TAIL
                        ? rangeRecording(terms, sel.left().shadow().logPosition(), pCm) : logRecordingId, aeron, archive,
                        startNs);
            }
            if (skipRefusal != null) {
                throw skipRefusal; // the only state left does not go with this member's journals
            }
            // 4b. the order journal was the only reason the SKIP was abandoned and nothing replays the log: the money
            // state of the SKIP is correct, so take it and declare the hole (the member is not fenced for its journal)
            if (journalBehindSkip != null && !faults.skipSafeOff()) {
                System.out.println("[shadow restore] SKIP P_s=" + journalBehindSkip.shadow().logPosition()
                        + " taken over an order journal behind it: no path replays the log (TAIL " + (sel.tailNotes()
                        .isEmpty() ? "none" : String.join(" ", sel.tailNotes())) + ", virtual genesis refused: "
                        + precondition + ", pull: " + pulled + ")");
                skipOverOrderJournal = true;
                try {
                    return restoreFrom(journalBehindSkip, Path.SKIP, stub, logRecordingId, aeron, archive, startNs);
                } finally {
                    skipOverOrderJournal = false;
                }
            }
            throw new Halt("FATAL shadow restore: stub at P_cm=" + pCm + " and no restore path: shadows usable="
                    + scan.usable().size() + ", refused for another format version=" + otherVersion + " (EQUAL "
                    + sel.equal() + ", SKIP " + sel.skip() + ", TAIL "
                    + (sel.tailNotes().isEmpty() ? "none" : String.join(" ", sel.tailNotes())) + " above log start "
                    + logStart + "), log starts at " + logStart + (logStart > 0 ? " > 0" : "")
                    + " (virtual genesis refused: " + precondition + "). Runbook: (1) ClusterTool"
                    + " invalidate-latest-snapshot until the newest valid group is a full image whose log is retained,"
                    + " then boot; (2) or restore this node's cluster dir from a peer; (3) pull: " + pulled
                    + " (a shadow with P_s >= " + logStart + " from " + ShadowPullSettings.SOURCES + ").");
        } finally {
            CloseHelper.quietClose(archive);
        }
    }

    /**
     * What rules 1-3 chose over one scan, and why each said no.
     *
     * @param left the first image left for a replay that writes this member's journals again; null: none
     */
    private record Selection(Loaded chosen, Path path, String equal, String skip, List<String> tailNotes,
                             Loaded journalBehindSkip, Loaded left, Path leftPath) {
    }

    /** Whether {@code l} is left for a replay from further back ({@link RestorableEngine#journalsEndBelow}). */
    private boolean leftForAReplay(final Loaded l, final Path path, final Aeron aeron, final AeronArchive archive,
                                   final long genesisId) {
        if (!restored.journalsEndBelow(new RestorableEngine.Candidate(aeron, archive, genesisId, path,
                l.image().header(), l.image().payload(), l.image().length()), () -> readJournalTail(aeron, archive))) {
            return false;
        }
        System.err.println("[shadow restore] WARNING: " + path + " candidate P_s=" + l.shadow().logPosition()
                + ": this member's journals end below it, a replay of the log from further back is looked for first");
        return true;
    }

    /**
     * An image with entries that a later term dropped is not there for any of the rules, nor to be left for a replay: an
     * older one may still be good.
     */
    private boolean dropped(final LogicalShadow s, final ShadowIdentity.LocalIdentity local) {
        final ShadowHeader h = s.representative().header();
        final long end = local.terms().endOf(h.leadershipTermId());
        if (end >= h.logPosition()) {
            return false;
        }
        if (droppedImages.add(s.logPosition())) {
            counters.refuse(SnapshotModeCounters.Refusal.HISTORY_MISMATCH);
            System.out.println("[shadow restore] candidate P_s=" + s.logPosition() + " refused: a term after its term "
                    + h.leadershipTermId() + " begins at " + end);
        }
        return true;
    }

    /** Rules 1-3 (EQUAL, SKIP, TAIL downwards) over one scan; the first candidate that passes every check. */
    private Selection select(final ShadowCatalog.Scan scanned, final long pCm, final long logStart, final List<Term> terms,
                             final ShadowIdentity.LocalIdentity local, final ShadowImageLoader loader,
                             final Aeron aeron, final AeronArchive archive, final long genesisId) {
        final ShadowCatalog.Scan scan = scanned.without(s -> dropped(s, local));
        // 1. EQUAL
        String equal = "none";
        Loaded left = null;
        Path leftPath = null;
        newestHeld = scan.all().stream().filter(e -> e.header() != null).mapToLong(e -> e.header().logPosition())
                .max().orElse(-1);
        final ShadowCatalog.Answer eq = scan.equalAt(pCm);
        Loaded chosen = null;
        Path path = null;
        if (eq.kind() == ShadowCatalog.Answer.Kind.CONFLICT) {
            conflict(SnapshotModeCounters.ConflictAt.EQUAL, eq.shadow());
            equal = "conflict";
        } else if (eq.kind() == ShadowCatalog.Answer.Kind.FOUND) {
            chosen = check(loader, eq.shadow(), local, "EQUAL");
            equal = chosen == null ? "refused" : "found";
            path = chosen == null ? null : Path.EQUAL;
            if (chosen != null && leftForAReplay(chosen, Path.EQUAL, aeron, archive, genesisId)) {
                left = chosen;
                leftPath = Path.EQUAL;
                equal = "journals-end-below";
                chosen = null;
                path = null;
            }
        }

        // 2. SKIP
        String skip = "none";
        skipRefusal = null;
        Loaded journalBehindSkip = null;
        if (chosen == null && left == null) {
            final ShadowCatalog.Answer sk = scan.newestAtOrAbove(pCm + 1);
            if (sk.kind() == ShadowCatalog.Answer.Kind.CONFLICT) {
                conflict(SnapshotModeCounters.ConflictAt.SKIP, sk.shadow());
                skip = "conflict";
            } else if (sk.kind() == ShadowCatalog.Answer.Kind.FOUND) {
                final ShadowHeader h = sk.shadow().representative().header();
                final JournalTail.Result tail = h.journalEnabledFlag()
                        ? readJournalTail(aeron, archive) : null;
                if (!faults.skipSafeOff() && !skipSafe(h, tail)) {
                    counters.increment(SnapshotModeCounters.C.SKIP_UNSAFE_TOTAL);
                    System.out.println("[shadow restore] SKIP candidate P_s=" + sk.shadow().logPosition()
                            + " is not skip-safe on this node (journalSeq=" + h.journalSeq() + ", local journal "
                            + tail + "): SKIP abandoned for this boot");
                    skip = "unsafe";
                    skipRefusal = restored.refusesState(new RestorableEngine.Candidate(aeron, archive, genesisId,
                            Path.SKIP, h, null, 0));
                } else {
                    chosen = check(loader, sk.shadow(), local, "SKIP");
                    skip = chosen == null ? "refused" : "found";
                    skipRefusal = chosen == null ? null : refusal(chosen, Path.SKIP, aeron, archive, genesisId);
                    if (skipRefusal != null) {
                        counters.increment(SnapshotModeCounters.C.SKIP_UNSAFE_TOTAL);
                        counters.increment(SnapshotModeCounters.C.SKIP_REFUSED_BY_JOURNALS_TOTAL);
                        System.out.println("[shadow restore] SKIP candidate P_s=" + sk.shadow().logPosition()
                                + " abandoned, an older image and this member's log are taken if there are any: "
                                + skipRefusal.getMessage());
                        skip = "refused-by-journals";
                        chosen = null;
                    }
                    path = chosen == null ? null : Path.SKIP;
                    // the engine's second journal needs a value of the image, so it is asked after the load (the header
                    // does not carry it); an abandoned SKIP falls to the paths that replay the log
                    if (chosen != null && !faults.skipSafeOff() && !restored.skipSafe(aeron, archive, genesisId,
                            chosen.image().payload(), chosen.image().length(), sk.shadow().logPosition())) {
                        counters.increment(SnapshotModeCounters.C.SKIP_UNSAFE_TOTAL);
                        journalBehindSkip = chosen; // taken only when no path that replays the log exists
                        chosen = null;
                        path = null;
                        skip = "order-journal-behind";
                    }
                }
            }
        }

        // 3. TAIL, iterating downwards
        final List<String> tailNotes = new ArrayList<>();
        if (chosen == null) {
            long pos = pCm;
            while (true) {
                final ShadowCatalog.Answer t = scan.newestBelow(pos, logStart);
                if (t.kind() == ShadowCatalog.Answer.Kind.EMPTY) {
                    break;
                }
                final long ps = t.shadow().logPosition();
                if (t.kind() == ShadowCatalog.Answer.Kind.CONFLICT) {
                    conflict(SnapshotModeCounters.ConflictAt.TAIL, t.shadow());
                    tailNotes.add("conflict@" + ps);
                    if (faults.tailIterationOff()) {
                        break;
                    }
                    pos = ps;
                    continue;
                }
                final String multi = singleRecording(terms, ps, pCm);
                if (multi != null) {
                    counters.refuse(SnapshotModeCounters.Refusal.MULTI_RECORDING);
                    System.out.println("[shadow restore] TAIL candidate P_s=" + ps + " refused: " + multi);
                    tailNotes.add("multi-recording@" + ps);
                    if (faults.tailIterationOff()) {
                        break;
                    }
                    pos = ps;
                    continue;
                }
                final Loaded l = check(loader, t.shadow(), local, "TAIL");
                if (l == null) {
                    tailNotes.add("refused@" + ps);
                    if (faults.tailIterationOff()) {
                        break;
                    }
                    pos = ps;
                    continue;
                }
                if (leftForAReplay(l, Path.TAIL, aeron, archive, genesisId)) {
                    if (left == null) {
                        left = l;
                        leftPath = Path.TAIL;
                    }
                    tailNotes.add("journals-end-below@" + ps);
                    pos = ps;
                    continue;
                }
                chosen = l;
                path = Path.TAIL;
                break;
            }
        }
        return new Selection(chosen, path, equal, skip, tailNotes, chosen == null ? journalBehindSkip : null,
                chosen == null ? left : null, chosen == null ? leftPath : null);
    }

    /**
     * 3b: one startup pull on a recovery worker. onStart waits for client cleanup before rescanning. The target ranks an
     * ALIGNED at exactly P_cm first (EQUAL), then the newest with {@code logStart <= P_s < P_cm} (a TAIL base), then
     * the newest above P_cm (a SKIP base, judged by rule 2 after). {@code SHADOW_PULL_STARTUP_WAIT_MS} from now is the
     * one bound: a replication still in flight at the deadline is stopped and purged.
     */
    private ShadowPuller.Report pull(final Aeron aeron, final long pCm, final long logStart, final long genesisId) {
        final ShadowPullSettings ps = pull.settings;
        final long t0 = clock.nanoTime();
        final long deadlineNs = t0 + TimeUnit.MILLISECONDS.toNanos(ps.startupWaitMs());
        final String detail = "restore: pulling a shadow for P_cm=" + pCm + " from " + ps.sources();
        pull.status.accept(detail);
        System.out.println("[shadow restore] 3b " + detail + " (deadline " + ps.startupWaitMs() + " ms, log start "
                + logStart + ")");
        final ShadowPuller.Target target = alias -> alias.logPosition() == pCm ? 0
                : alias.logPosition() >= logStart && alias.logPosition() < pCm ? 1
                : alias.logPosition() > pCm ? 2 : -1;
        final io.aeron.archive.client.AeronArchive.Context ctx = in.archiveContext().clone();
        final org.agrona.concurrent.AgentInvoker invoker = aeron.conductorAgentInvoker();
        final ShadowPuller.Report[] pulled = {null};
        RecoveryWorker.run(engine.name() + "-shadow-recovery", active -> {
            com.openexchange.cluster.LongWork.serving(aeron, () -> pulled[0] = pull(aeron, ctx, genesisId, target, deadlineNs,
                    invoker, active));
            return null;
        });
        final ShadowPuller.Report report = pulled[0];
        final long ms = TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - t0);
        if (report.kind() == ShadowPuller.Report.Kind.VERIFIED) {
            pull.status.accept("restore: pulled shadow " + report.pulled().alias().format() + " from "
                    + report.pulledFrom());
            System.out.println("[shadow restore] 3b pulled shadow " + report.pulled().alias().format() + " from "
                    + report.pulledFrom() + " in " + ms + " ms (" + report.text() + ")"
                    + (ms > settings.readyBudgetMs() ? "; above SNAPSHOT_RESTORE_READY_BUDGET_MS="
                    + settings.readyBudgetMs() + " (a measurement, not a limit)" : ""));
        } else {
            System.out.println("[shadow restore] 3b nothing pulled in " + ms + " ms: " + report.text());
        }
        return report;
    }

    private ShadowPuller.Report pull(final Aeron aeron, final io.aeron.archive.client.AeronArchive.Context ctx,
                                     final long genesisId, final ShadowPuller.Target target, final long deadlineNs,
                                     final org.agrona.concurrent.AgentInvoker invoker,
                                     final java.util.function.BooleanSupplier active) {
        final ShadowPuller puller = new ShadowPuller(aeron, ctx, engine.engineId(), in.clusterId(),
                () -> genesisId, pull.leaderNow, pull.responseHost, pull.credentials, pull.settings, verdicts,
                shadowCounters, clock, TimeUnit.MILLISECONDS.toNanos(settings.loadTimeoutMs()),
                Thread.currentThread().getName());
        try (puller) {
            pull.created.accept(puller);
            // Archive itself can invoke the conductor while waiting. Give this worker
            // exclusive use of the invoker until the service resumes.
            return puller.pullOnce(target, deadlineNs, () -> {
                if (invoker != null) {
                    invoker.invoke();
                }
            }, active);
        }
    }

    // ------------------------------------------------------------------------------------------- candidates

    private void conflict(final SnapshotModeCounters.ConflictAt at, final LogicalShadow s) {
        counters.conflict(at);
        System.err.println("[shadow restore] CRITICAL: shadow CONFLICT at P=" + s.logPosition() + " (" + at + "): " + s
                + "; a conflict never resolves by picking, the position has no candidate");
    }

    /** The pre-engine checks of one candidate: loader, then STRICT identity. Null when refused (counted). */
    private Loaded check(final ShadowImageLoader loader, final LogicalShadow s, final ShadowIdentity.LocalIdentity local,
                         final String rule) {
        final ShadowEntry entry = s.representative();
        final ShadowHeader h = entry.header();
        final UnsafeBuffer into;
        try {
            if (h.payloadLength() > Integer.MAX_VALUE - 8) {
                // a Java array cannot hold it: the counted TOO_LARGE skip, not a NegativeArraySizeException
                throw new OutOfMemoryError("payloadLength " + h.payloadLength() + " exceeds the largest array");
            }
            into = new UnsafeBuffer(new byte[(int)Math.max(1, h.payloadLength())]);
        } catch (final OutOfMemoryError tooLarge) {
            counters.refuse(SnapshotModeCounters.Refusal.TOO_LARGE);
            System.out.println("[shadow restore] " + rule + " candidate P_s=" + s.logPosition() + " refused TOO_LARGE: header"
                    + " payloadLength=" + h.payloadLength() + " cannot be allocated");
            return null;
        }
        final ShadowImageLoader.LoadResult r = loader.load(entry, into);
        if (!r.ok()) {
            counters.refuse(switch (r.kind()) {
                case CORRUPT -> SnapshotModeCounters.Refusal.CORRUPT;
                case LABEL_MISMATCH -> SnapshotModeCounters.Refusal.LABEL_MISMATCH;
                case SCAN_ERROR -> SnapshotModeCounters.Refusal.SCAN_ERROR;
                case REFUSED_TOO_LARGE -> SnapshotModeCounters.Refusal.TOO_LARGE;
                default -> SnapshotModeCounters.Refusal.REFUSED;
            });
            System.out.println("[shadow restore] " + rule + " candidate P_s=" + s.logPosition() + " rec=" + entry.recordingId()
                    + " refused by the loader: " + r.kind() + " " + r.reason());
            return null;
        }
        final ShadowIdentity.Outcome identity = ShadowIdentity.check(r.loaded().header(), local);
        if (!ShadowIdentity.accepted(identity, ShadowIdentity.Policy.STRICT)) {
            counters.refuse(SnapshotModeCounters.Refusal.valueOf(identity.name()));
            System.out.println("[shadow restore] " + rule + " candidate P_s=" + s.logPosition() + " rec=" + entry.recordingId()
                    + " refused by STRICT identity: " + identity);
            return null;
        }
        return new Loaded(s, entry, r.loaded());
    }

    /** Skip-safe: {@code !S.journalEnabled || localJournalDurableSeq >= S.journalSeq}; an unreadable journal is not safe. */
    public static boolean skipSafe(final ShadowHeader h, final JournalTail.Result localJournal) {
        if (!h.journalEnabledFlag()) {
            return true;
        }
        return localJournal instanceof JournalTail.Known k && k.seq() >= h.journalSeq();
    }

    /**
     * The local money journal's tail, through this restore's one {@link #journalTail}. Each attempt is bounded by
     * {@code SHADOW_LOAD_TIMEOUT_MS} and its replays by the member's tail read budget. An attempt that ran out of time
     * after it answered more recordings than the one before is run again, resuming where it stopped, while
     * {@code JOURNAL_TAIL_RESTORE_BUDGET_MS} (counted from this restore's first read) lasts; the first attempt of every
     * call always gets the whole {@code SHADOW_LOAD_TIMEOUT_MS}. The duration goes to {@code <engine>_journal_tail_read_ms}
     * and to the line printed here.
     */
    JournalTail.Result readJournalTail(final Aeron aeron, final AeronArchive archive) {
        if (!journalTailBudgetStarted) {
            journalTailBudgetStarted = true;
            journalTailBudgetEndNs = clock.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(settings.journalTailRestoreBudgetMs());
        }
        return readJournalTail(aeron, archive, clock, settings, counters, journalTail, tailReadBudget(),
                journalTailBudgetEndNs);
    }

    /**
     * As above with the memory and the end of the budget given: a service that restored its own full image, which this
     * class never sees, compares its journal through the same read.
     */
    public static JournalTail.Result readJournalTail(
            final Aeron aeron, final AeronArchive archive, final NanoClock clock, final SnapshotModeSettings settings,
            final SnapshotModeCounters counters, final JournalTail.Memory memory,
            final com.openexchange.cluster.journal.TailReadBudget budget, final long budgetEndNs) {
        final long t0 = clock.nanoTime();
        final long attemptNs = TimeUnit.MILLISECONDS.toNanos(settings.loadTimeoutMs());
        final long bytes0 = memory.replayBytes();
        int attempts = 0;
        int answeredBefore = -1;
        JournalTail.Result r;
        while (true) {
            final long left = budgetEndNs - clock.nanoTime();
            final JournalTail reader = memory.reader(aeron, archive, clock, budget);
            r = reader.read(attempts == 0 ? attemptNs : Math.min(attemptNs, left));
            attempts++;
            final boolean progressed = reader.answered() > answeredBefore;
            answeredBefore = reader.answered();
            if (!(r instanceof JournalTail.Unknown u) || !u.deadline() || !progressed
                    || budgetEndNs - clock.nanoTime() <= 0) {
                break;
            }
            counters.increment(SnapshotModeCounters.C.JOURNAL_TAIL_READ_RETRIES_TOTAL);
            System.out.println("[restore] money journal tail read " + attempts + " ran out of time after "
                    + reader.answered() + " recording(s): reading again, resuming where it stopped ("
                    + SnapshotModeSettings.Key.JOURNAL_TAIL_RESTORE_BUDGET_MS + " left "
                    + TimeUnit.NANOSECONDS.toMillis(Math.max(0, budgetEndNs - clock.nanoTime())) + " ms)");
        }
        final long ms = TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - t0);
        counters.set(SnapshotModeCounters.C.JOURNAL_TAIL_READ_MS, ms);
        System.out.println("[restore] money journal tail " + r + " read_ms=" + ms + " attempts=" + attempts
                + " replayed_bytes=" + (memory.replayBytes() - bytes0));
        publishJournalTail(r, counters);
        return r;
    }

    static void publishJournalTail(final JournalTail.Result r, final SnapshotModeCounters counters) {
        if (r instanceof JournalTail.Known k) {
            counters.set(SnapshotModeCounters.C.JOURNAL_TAIL_SEQ, k.seq());
            if (k.active() > 0) {
                counters.add(SnapshotModeCounters.C.JOURNAL_TAIL_ACTIVE_TOTAL, k.active());
            }
        } else if (r instanceof JournalTail.Unknown u) {
            System.out.println("[restore] money journal tail unknown: " + u.reason());
        }
    }

    // ------------------------------------------------------------------------------------------- restore

    private RuntimeException refusal(final Loaded l, final Path path, final Aeron aeron, final AeronArchive archive,
                                     final long genesisId) {
        return restored.refusesState(new RestorableEngine.Candidate(aeron, archive, genesisId, path,
                l.image().header(), l.image().payload(), l.image().length()));
    }

    /** Nothing here is caught: the engine's error names the member's end and its exit. */
    private void stateLoaded(final Path path, final long genesisId, final Aeron aeron, final AeronArchive archive) {
        restored.stateLoaded(new RestorableEngine.LoadedState(aeron, archive, genesisId, path, skipOverOrderJournal,
                () -> readJournalTail(aeron, archive)));
    }

    private Outcome restoreFrom(final Loaded l, final Path path, final ShadowStub stub, final long logRecordingId,
                                final Aeron aeron, final AeronArchive archive, final long startNs) {
        final ShadowHeader h = l.image().header();
        final long ps = h.logPosition();
        if (path == Path.EQUAL) {
            // an older image does not help: it needs the log up to this very position
            final RuntimeException refused = refusal(l, path, aeron, archive, stub.genesisId());
            if (refused != null) {
                throw refused;
            }
        }
        oneAttempt();
        try {
            if (faults.restoreDelayMs() > 0) {
                MemberShadowProducer.slowly(faults.restoreDelayMs()); // test seam only
            }
            applier.restore(l.image().payload(), l.image().length());
            if (faults.failAfterRestore()) {
                throw new IllegalStateException("test fault: the engine refused the image after restore was entered");
            }
        } catch (final com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
            throw principalLess;
        } catch (final RuntimeException refused) {
            if (restored.namesItsOwnHalt(refused)) {
                throw refused; // a shadow of another cluster time unit, for one: refused before any state
            }
            if (faults.secondAttemptAllowed() && !(refused instanceof Halt)) {
                return restoreFrom(l, path, stub, logRecordingId, aeron, archive, startNs);
            }
            throw new Halt("FATAL shadow restore: " + path + " restore of shadow P_s=" + ps + " rec=" + l.entry().recordingId()
                    + " failed after the engine was touched (digest-valid but undecodable: a producer bug; no second"
                    + " attempt): " + refused.getMessage(), refused);
        }
        restored.stampLogPosition(ps);
        final String mismatch = ShadowIdentity.mismatch(h, restored.identity());
        if (mismatch != null) {
            shadowCounters.increment(ShadowCounters.Counter.IDENTITY_CROSSCHECK_FAILURES_TOTAL);
            throw new Halt("FATAL shadow restore: IDENTITY_CROSS_CHECK_FAILED after restoring shadow P_s=" + ps + ": " + mismatch);
        }
        final String witness = restored.postRestoreWitness(h);
        if (witness != null) {
            counters.increment(SnapshotModeCounters.C.WITNESS_FAILED_TOTAL);
            throw new Halt("FATAL shadow restore: " + witness);
        }
        final long pCm = stub.logPosition();
        stateLoaded(path, stub.genesisId(), aeron, archive);
        SkipWindow window = null;
        long term = stub.leadershipTermId();
        switch (path) {
            case EQUAL -> termSink.accept(term);
            case SKIP -> {
                termSink.accept(term);
                window = new SkipWindow(ps);
            }
            case TAIL -> term = tail(ps, pCm, logRecordingId, h.leadershipTermId(), stub, aeron, archive);
            default -> throw new IllegalStateException(path.toString());
        }
        final long ms = TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - startNs);
        counters.set(SnapshotModeCounters.C.RESTORE_PATH, switch (path) {
            case EQUAL -> SnapshotModeCounters.PATH_EQUAL;
            case SKIP -> SnapshotModeCounters.PATH_SKIP;
            default -> SnapshotModeCounters.PATH_TAIL;
        });
        System.out.println("[SNAPSHOT] restored path=" + path + " P_s=" + ps + " P_cm=" + pCm + " rec="
                + l.entry().recordingId() + " producer=" + l.entry().producer() + " term=" + term + " "
                + restored.describeState() + " journalSeq=" + restored.identity().journalSeq() + " ms=" + ms);
        if (!l.shadow().pair()) {
            counters.unprovenStart(new UnprovenStart(ps, l.entry().producer(), h.payloadDigest(),
                    Math.max(Math.max(ps, pCm), newestHeld)));
            System.err.println("[shadow restore] CRITICAL: this member started from an image that only "
                    + l.entry().producer() + " computed (P_s=" + ps + "): a wrong state in it would not show. "
                    + SnapshotModeCounters.C.RESTORE_UNPROVEN.metricName(engine.name()) + " is 1 until this member holds"
                    + " an equal image of another producer, or its own next image has an equal one");
        }
        return new Outcome(path, ps, pCm, term, window, h, l.entry().recordingId());
    }

    private Outcome virtualGenesis(final ShadowStub stub, final long logRecordingId, final Aeron aeron,
                                   final AeronArchive archive, final long startNs) {
        final long pCm = stub.logPosition();
        oneAttempt();
        System.err.println("shadow restore VIRTUAL GENESIS: no shadow for stub at P_cm=" + pCm + ", replaying the complete local log"
                + " from 0 (" + pCm + " bytes); /ready will be late");
        counters.increment(SnapshotModeCounters.C.VIRTUAL_GENESIS_TOTAL);
        applier.genesis();
        restored.stampLogPosition(0);
        stateLoaded(Path.VIRTUAL_GENESIS, stub.genesisId(), aeron, archive);
        final long term = tail(0, pCm, logRecordingId, -1L, stub, aeron, archive);
        counters.set(SnapshotModeCounters.C.RESTORE_PATH, SnapshotModeCounters.PATH_VIRTUAL_GENESIS);
        System.out.println("[SNAPSHOT] restored path=" + Path.VIRTUAL_GENESIS + " P_s=0 P_cm=" + pCm + " term=" + term
                + " " + restored.describeState() + " ms=" + TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - startNs));
        return new Outcome(Path.VIRTUAL_GENESIS, 0, pCm, term, null, null, -1);
    }

    private void oneAttempt() {
        if (restoreAttempted) {
            throw new Halt("FATAL shadow restore: two restore attempts in one process");
        }
        restoreAttempted = true;
    }

    // ------------------------------------------------------------------------------------------- tail

    /**
     * Replays {@code (from, to]} of {@code recordingId} through the applier; returns the service term id afterwards,
     * which must equal the stub's.
     */
    private long tail(final long from, final long to, final long recordingId, final long termAtStart,
                      final ShadowStub stub, final Aeron aeron, final AeronArchive archive) {
        final long[] term = {termAtStart};
        termSink.accept(termAtStart);
        final long[] frames = {0};
        final ClusterLogListener adapter = tailListener(term, frames);
        final RestorableEngine.DroppedEvents dropped = restored.dropEvents();
        final long startNs = clock.nanoTime();
        long progressNs = startNs;
        tailAt = from;
        tailReadAt = from;
        final Thread watchdog = startWatchdog();
        final long replaySessionId;
        try {
            replaySessionId = archive.startReplay(recordingId, from, to - from, ShadowAlias.REPLAY_CHANNEL,
                    ShadowAlias.REPLAY_STREAM_ID);
        } catch (final RuntimeException refused) {
            watchdog.interrupt();
            dropped.close();
            throw new Halt("FATAL shadow restore: tail replay of recording " + recordingId + " [" + from + "," + to
                    + "] refused by the archive: " + refused, refused);
        }
        Subscription subscription = null;
        try {
            final int sessionId = (int)replaySessionId;
            subscription = aeron.addSubscription(ChannelUri.addSessionId(ShadowAlias.REPLAY_CHANNEL, sessionId),
                    ShadowAlias.REPLAY_STREAM_ID);
            final IdleStrategy idle = new BackoffIdleStrategy(10, 20, 1_000, 1_000_000);
            Image image;
            while ((image = subscription.imageBySessionId(sessionId)) == null) {
                stoodStill(progressNs);
                idle.idle();
            }
            if (image.joinPosition() != from) {
                throw new Halt("FATAL shadow restore: tail replay of recording " + recordingId + " joined at "
                        + image.joinPosition() + ", expected " + from);
            }
            final ClusterLogReader reader = new ClusterLogReader(adapter, TAIL_FRAGMENT_LIMIT, from);
            idle.reset();
            long readNs = clock.nanoTime();
            while (reader.position() < to) {
                if (clock.nanoTime() - readNs >= TimeUnit.SECONDS.toNanos(1)) {
                    com.openexchange.cluster.ArchiveSessions.read(archive); // the restore uses it again after the tail
                    readNs = clock.nanoTime();
                }
                com.openexchange.cluster.LongWork.serve();
                final int n;
                try {
                    n = reader.poll(image, to);
                } catch (final ClusterLogReaderStoppedException stopped) {
                    throw tailStopped(stopped);
                }
                if (n == 0) {
                    if (reader.position() < to && (image.isEndOfStream() || image.isClosed())) {
                        throw new Halt("FATAL shadow restore: tail replay ended at " + reader.position() + " before P_cm=" + to
                                + " (recording " + recordingId + ")");
                    }
                    stoodStill(progressNs);
                } else {
                    tailReadAt = image.position();
                    progressNs = clock.nanoTime();
                }
                idle.idle(n);
            }
            if (reader.position() != to || reader.midMessage()) {
                throw new Halt("FATAL shadow restore: tail ended at " + reader.position() + (reader.midMessage() ? " mid-message"
                        : "") + ", expected P_cm=" + to);
            }
        } finally {
            watchdog.interrupt();
            try {
                archive.stopReplay(replaySessionId);
            } catch (final RuntimeException ignore) {
                // the replay already ended (an unknown session is OK to the archive)
            }
            CloseHelper.quietClose(subscription);
            dropped.close();
            counters.add(SnapshotModeCounters.C.TAIL_FRAMES_TOTAL, frames[0]);
            counters.add(SnapshotModeCounters.C.TAIL_EVENTS_DISCARDED_TOTAL, dropped.events());
            counters.set(SnapshotModeCounters.C.TAIL_MS, TimeUnit.NANOSECONDS.toMillis(clock.nanoTime() - startNs));
        }
        System.out.println("[shadow restore] tail (" + from + "," + to + "] of recording " + recordingId + ": " + frames[0]
                + " frame(s), " + dropped.events() + " event(s) discarded (" + dropped.bytes() + " B), term " + termAtStart
                + " -> " + term[0]);
        if (term[0] != stub.leadershipTermId()) {
            throw new Halt("FATAL shadow restore: tail ended at term " + term[0] + ", stub says " + stub.leadershipTermId());
        }
        return term[0];
    }

    /** The direct archive reader bypasses Aeron's service-container validator, including at virtual genesis. */
    static void checkTailVersion(final com.openexchange.cluster.MemberCompat own, final int appVersion) {
        final var recorded = com.openexchange.cluster.MemberCompat.fromAppVersion(appVersion);
        if (!own.compatibleWith(recorded)) {
            throw new Halt("FATAL shadow restore: log term " + recorded + " incompatible with " + own);
        }
    }

    /** The listener a tail replays through: every entry to the applier, every term event checked first. */
    ClusterLogListener tailListener(final long[] term, final long[] frames) {
        return new ClusterLogListener() {
            @Override
            public void onSessionMessage(final long logPosition, final long clusterSessionId, final long timestamp,
                                         final DirectBuffer buffer, final int offset, final int length) {
                applier.onSessionMessage(clusterSessionId, logPosition, timestamp, buffer, offset, length);
                afterEntry(logPosition);
            }

            @Override
            public void onTimerEvent(final long logPosition, final long correlationId, final long timestamp) {
                applier.onTimerEvent(correlationId, logPosition, timestamp);
                afterEntry(logPosition);
            }

            @Override
            public void onSessionOpen(final long leadershipTermId, final long logPosition, final long clusterSessionId,
                                      final long timestamp, final int responseStreamId, final String responseChannel,
                                      final byte[] encodedPrincipal) {
                applier.onSessionOpen(clusterSessionId, logPosition, timestamp, encodedPrincipal);
                afterEntry(logPosition);
            }

            @Override
            public void onSessionClose(final long leadershipTermId, final long logPosition, final long clusterSessionId,
                                       final long timestamp, final CloseReason closeReason) {
                applier.onSessionClose(clusterSessionId, logPosition, timestamp, closeReason);
                afterEntry(logPosition);
            }

            @Override
            public boolean onClusterAction(final long leadershipTermId, final long logPosition, final long timestamp,
                                           final ClusterAction action, final int flags) {
                tailAt = logPosition; // a member never snapshots from inside onStart; the action reaches no engine
                return false;
            }

            @Override
            public void onNewLeadershipTermEvent(final long leadershipTermId, final long logPosition,
                                                 final long timestamp, final long termBaseLogPosition,
                                                 final int leaderMemberId, final int logSessionId,
                                                 final TimeUnit timeUnit, final int appVersion) {
                checkTailVersion(restored.compat(), appVersion);
                // the live service sets its term id from every term event (ACS onNewLeadershipTermEvent)
                if (!faults.tailTermUpdateOff()) {
                    term[0] = leadershipTermId;
                    termSink.accept(leadershipTermId);
                }
                if (termUnitCheck == null) {
                    throw new Halt("FATAL shadow restore: a tail term event (term " + leadershipTermId + ") with no"
                            + " cluster time unit check wired");
                }
                // the configured and the bound unit first: another unit halts the member by name (cluster-time-unit),
                // never as a failed apply of the tail
                termUnitCheck.check(timeUnit, "shadow tail term " + leadershipTermId + " event");
                if (!restored.failed()) {
                    applier.onNewLeadershipTermEvent(leadershipTermId, logPosition, timestamp, timeUnit, appVersion);
                }
                tailAt = logPosition;
            }

            private void afterEntry(final long logPosition) {
                // the live wrappers' post-entry step is drainEgress(); here the sink already dropped the events
                tailAt = logPosition;
                frames[0]++;
                faults.onTailFrame(frames[0]);
            }
        };
    }

    /**
     * What a stopped tail reader throws: a principal-less session and a {@code [CLUSTER-TIME]} halt as they are (each
     * already named its own halt), anything else as a restore {@link Halt}.
     */
    RuntimeException tailStopped(final ClusterLogReaderStoppedException stopped) {
        final Throwable cause = stopped.stop().cause();
        if (cause instanceof com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
            return principalLess;
        }
        if (cause instanceof RuntimeException named && restored.namesItsOwnHalt(named)) {
            return named;
        }
        return new Halt("FATAL shadow restore: tail reader stopped: " + stopped.stop(), stopped);
    }

    private void stoodStill(final long sinceNs) {
        if (clock.nanoTime() - sinceNs > TimeUnit.MILLISECONDS.toNanos(settings.tailReplayTimeoutMs())) {
            throw new Halt(timeoutText());
        }
    }

    private String timeoutText() {
        return "FATAL shadow restore: tail replay timed out at " + tailAt + " (journal ring full?) after "
                + settings.tailReplayTimeoutMs() + " ms without progress (SNAPSHOT_TAIL_REPLAY_TIMEOUT_MS)";
    }

    /**
     * Rule 12.14: an apply that blocks inside the money-journal ring never returns to the loop's deadline check, so a
     * daemon thread stops the node at the same limit. A replay that goes on has no limit.
     */
    private Thread startWatchdog() {
        // a grace second after the loop's own limit, so a loop that is not blocked always reports first
        final long limitNs = TimeUnit.MILLISECONDS.toNanos(settings.tailReplayTimeoutMs()) + WATCHDOG_GRACE_NS;
        final Thread t = new Thread(() -> {
            try {
                long applied = tailAt;
                long read = tailReadAt;
                long sinceNs = clock.nanoTime();
                while (clock.nanoTime() - sinceNs <= limitNs) {
                    TimeUnit.MILLISECONDS.sleep(200);
                    if (applied != tailAt || read != tailReadAt) {
                        applied = tailAt;
                        read = tailReadAt;
                        sinceNs = clock.nanoTime();
                    }
                }
                watchdogHalt.accept(timeoutText());
            } catch (final InterruptedException done) {
                Thread.currentThread().interrupt();
            }
        }, "rcs-tail-watchdog");
        t.setDaemon(true);
        t.start();
        return t;
    }

    // ------------------------------------------------------------------------------------------- RecordingLog (read)

    /** Valid term entries by term id (entry order is never relied on), each with the next term's base. */
    static List<Term> readTerms(final File clusterDir) {
        final List<RecordingLog.Entry> entries = new ArrayList<>();
        if (new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            try (RecordingLog log = new RecordingLog(clusterDir, false)) {
                for (final RecordingLog.Entry e : log.entries()) {
                    if (e.type == RecordingLog.ENTRY_TYPE_TERM && e.isValid) {
                        entries.add(e);
                    }
                }
            }
        }
        entries.sort(Comparator.comparingLong(e -> e.leadershipTermId));
        final List<Term> out = new ArrayList<>(entries.size());
        for (int i = 0; i < entries.size(); i++) {
            final RecordingLog.Entry e = entries.get(i);
            final long next = i + 1 < entries.size() ? entries.get(i + 1).termBaseLogPosition : Long.MAX_VALUE;
            out.add(new Term(e.leadershipTermId, e.termBaseLogPosition, e.recordingId, next));
        }
        return out;
    }

    /**
     * Every term whose frames can end in {@code (lo, hi]} (base {@code < hi} and next base {@code > lo})
     * names ONE recording. Null when it holds; else the refusal text.
     */
    static String singleRecording(final List<Term> terms, final long lo, final long hi) {
        final Set<Long> ids = new LinkedHashSet<>();
        for (final Term t : terms) {
            if (t.base() < hi && t.nextBase() > lo) {
                ids.add(t.recordingId());
            }
        }
        if (ids.size() == 1) {
            return null;
        }
        if (ids.isEmpty()) {
            return "tail range (" + lo + "," + hi + "] has no term entry: unsupported";
        }
        final StringBuilder sb = new StringBuilder();
        for (final long id : ids) {
            sb.append(sb.length() == 0 ? "" : ",").append(id);
        }
        return "tail range (" + lo + "," + hi + "] spans recordings " + sb + ": unsupported";
    }

    /** The one recording of {@code (lo, hi]} when {@link #singleRecording} holds, else -1. */
    static long rangeRecording(final List<Term> terms, final long lo, final long hi) {
        long id = -1;
        for (final Term t : terms) {
            if (t.base() < hi && t.nextBase() > lo) {
                if (id != -1 && id != t.recordingId()) {
                    return -1;
                }
                id = t.recordingId();
            }
        }
        return id;
    }

    /** Null when virtual genesis may run; else why not. */
    static String virtualGenesisPrecondition(final List<Term> terms, final long logStart, final long pCm) {
        if (logStart != 0) {
            return "log recording starts at " + logStart;
        }
        if (terms.isEmpty() || terms.get(0).base() != 0) {
            return "oldest term entry starts at " + (terms.isEmpty() ? "none" : Long.toString(terms.get(0).base()));
        }
        return singleRecording(terms, 0, pCm);
    }

    /**
     * The base log position of {@code term} from this node's RecordingLog (the term entry Aeron itself appends); -1
     * when there is none. A shadow restore replays from the restore position, so the term's own frame is never
     * delivered to this service: the producer's cursor takes the term base from here.
     */
    public static long termBase(final File clusterDir, final long term) {
        if (term < 0) {
            return -1L;
        }
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            for (final RecordingLog.Entry e : log.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_TERM && e.leadershipTermId == term) {
                    return e.termBaseLogPosition;
                }
            }
        } catch (final RuntimeException unreadable) {
            System.err.println("[SHADOW-PRODUCER] the term base of term " + term + " is unreadable: " + unreadable);
        }
        return -1L;
    }
}
