// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveVersion;
import io.aeron.archive.CatalogView;
import io.aeron.archive.checksum.Checksums;
import io.aeron.archive.codecs.MessageHeaderDecoder;
import io.aeron.archive.codecs.mark.MarkFileHeaderDecoder;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import io.aeron.driver.MediaDriver;
import org.agrona.IoUtil;
import org.agrona.MarkFile;
import org.agrona.concurrent.SystemEpochClock;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

/**
 * The one entry point every archive we launch passes through, before {@code Archive.launch},
 * {@code ArchivingMediaDriver.launch} or {@code ClusteredMediaDriver.launch}. After a hard stop the archive then
 * boots with a log that is exactly what it durably holds, or the start is refused with a named reason. Nothing is
 * guessed, no corrupt or zero frame is served or replayed, and no byte any member acknowledged while its host stayed
 * up is removed.
 *
 * <h2>What {@link #prepare} does, in order</h2>
 * <ol>
 *   <li>Computes one CRC-32C, which needs {@code --add-opens java.base/java.util.zip=ALL-UNNAMED} on JDK 21; without
 *       it the start is refused ({@code CRC32C_UNAVAILABLE}) before anything is written.</li>
 *   <li>Sets the record checksum (CRC-32C, always), no replay checksum, and the file and catalog sync level of the
 *       profile ({@link ArchiveDurability}) on the context.</li>
 *   <li>Takes an exclusive OS lock on {@value #LOCK_FILE}, held for the life of the process, and refuses when
 *       Aeron's mark file shows a live archive (its activity timestamp still moves).</li>
 *   <li>Refuses when a file system has less room than this start needs ({@link StartRoom}, {@code NO_ROOM_TO_START}):
 *       before Aeron opens a file, and with exit 1, so the member comes back by itself once there is room.</li>
 *   <li>The format marker ({@value #MARKER_FILE}): written once into a fresh directory; a directory with data and no
 *       valid marker, or a catalog descriptor without a checksum, is refused. Together they make "every data frame
 *       here carries a CRC" true, so a CRC mismatch can be trusted.</li>
 *   <li>The host identity ({@value #HOST_FILE}): the kernel boot id the last run saw. The same boot id means the
 *       page cache survived (only a process died); another one means the host restarted.</li>
 *   <li>Every active recording (VALID, no stop position, the set Aeron recovers at launch) is walked frame by frame
 *       over its whole last segment, every DATA frame's CRC checked, and its tail classified: EMPTY, CLEAN,
 *       PADDING_STRADDLE and VALID_STRADDLE (complete tails Aeron 1.54.3 may refuse: the stop position is written so
 *       Aeron does not scan them), TORN (the last frame of a killed write: removed, its bytes kept as evidence), or a
 *       named refusal for anything else. After a host restart at an effective sync level 0 the newest segments (or
 *       all) are verified and the log is cut at the first lost write, the cut counted, logged, recorded and flagged
 *       until an operator acknowledges it ({@link ArchiveLossAck}).</li>
 *   <li>Writes the host state file with this boot id and returns the {@link TailReport}.</li>
 * </ol>
 *
 * <p>After a host restart at an effective level 0 the loss flag is raised for every active recording, also when
 * nothing was found to cut (a lost suffix reads as a clean end), and the end position is checked like a cut. A stopped
 * recording whose catalog stop is older than the data on disk is refused ({@code HOST_RESTART_CATALOG_STALE}).</p>
 *
 * <p>An active recording without any segment file is flagged on every path, a process restart and levels 1 and 2
 * included, and the archive still starts: it either never recorded a frame or lost its files. Two cases are no loss
 * and are only logged: this boot's own cut that deleted the files and was interrupted (it is finished), and a
 * snapshot recording that no recording log entry names (an unfinished snapshot is no acknowledged data).</p>
 *
 * <p>A proven loss of a member's log is refused on every path ({@code LOG_DATA_MISSING}): the data on disk ends below
 * the last term base or the newest snapshot the recording log holds, or below the stop position of a cleanly stopped
 * log. Aeron writes a term base or a snapshot entry only for a position it read back from the log at or below the
 * archive's recorded position, and the archive publishes that position after the write (after the force above sync
 * level 0), so a member that only stopped, at any point, never looks like this.</p>
 *
 * <p><b>Never run {@code ArchiveTool verify} on a member's archive.</b> After a cut at a segment base the segment at
 * the stop is deleted (as Aeron's own truncate does); verify calls that stop an invariant violation and marks the
 * recording INVALID, although Aeron launches it. Its "y" answer also removes a complete last frame that may be
 * committed. Every refusal here names its own manual step instead.</p>
 *
 * <p>Every refusal is an {@link Refused} (exit {@link EngineLifecycle#EXIT_CONFIG}, but for too little room) with one
 * {@code [ARCHIVE-TAIL] REFUSED} line naming the reason, the values and the manual step; files are unchanged by a
 * refusal (every decision is taken before the first write). An I/O error keeps its meaning (exit 1).</p>
 */
public final class ArchiveBoot {

    public static final String MARKER_FILE = "oe-archive-format";
    public static final String HOST_FILE = "oe-archive-host";
    public static final String LOCK_FILE = "oe-archive.lock";
    public static final String BOOT_RECORD = "oe-tail-repairs.log";
    public static final String EVIDENCE_DIR = "oe-tail-evidence";
    public static final String MARKER_FORMAT = "oe-archive-format/1";
    public static final String HOST_FORMAT = "oe-archive-host/1";
    public static final String ADD_OPENS_FLAG = "--add-opens java.base/java.util.zip=ALL-UNNAMED";

    /** Aeron's {@code Archive.Configuration.LIVENESS_TIMEOUT_MS} (package-private there; a test compares). */
    public static final long MARK_FILE_LIVENESS_TIMEOUT_MS = 10_000;

    public static final Path DEFAULT_BOOT_ID = Path.of("/proc/sys/kernel/random/boot_id");

    static final String LOG = "[ARCHIVE-TAIL]";
    static final String HOST_LOG = "[ARCHIVE-HOST-RESTART]";

    /** The kinds a cut after a host restart needs proven journal continuity for (the engine passes the proven ones). */
    public static final Set<String> CONTINUITY_KINDS =
            Set.of("money_journal", "order_journal", "settlement_journal", "shadow", "floor_marker");

    private static final Set<String> SNAPSHOT_KINDS = Set.of("cm_snapshot", "service_snapshot");

    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    private static final Map<Path, TailReport> HELD = new ConcurrentHashMap<>();

    // ------------------------------------------------------------------ refusal

    /** A refused start: exit 78 with one boot-output line. */
    public static final class Refused extends RuntimeException {
        private final String reason;
        private final String values;
        private final String step;
        private final transient ArchiveRole role;
        private final File dir;

        Refused(final String reason, final ArchiveRole role, final File dir, final String values, final String step) {
            super(reason + " " + values);
            this.reason = reason;
            this.role = role;
            this.dir = dir;
            this.values = values;
            this.step = step != null ? step : stepFor(reason);
        }

        public String reason() {
            return reason;
        }

        public String values() {
            return values;
        }

        public String step() {
            return step;
        }

        /** 78, which no unit starts again; 1 for {@link StartRoom#REASON}: the member comes back once there is room. */
        public int exitCode() {
            return reason.equals(StartRoom.REASON) ? EngineLifecycle.EXIT_FATAL : EngineLifecycle.EXIT_CONFIG;
        }

        /** The boot-output line. */
        public String line() {
            return LOG + " REFUSED reason=" + reason + (role == null ? "" : " archive=" + role.text())
                    + (dir == null ? "" : " dir=" + dir) + (values.isEmpty() ? "" : " " + values) + " step=" + step;
        }

        @Override
        public String getMessage() {
            return line();
        }
    }

    static String stepFor(final String reason) {
        return switch (reason) {
            case "ARCHIVE_LOCKED", "ARCHIVE_ACTIVE" -> "another process holds this archive: stop it; never run two";
            case "ARCHIVE_NO_CHECKSUM_MARKER", "ARCHIVE_MARKER_INVALID", "ARCHIVE_CATALOG_MISSING",
                 "ARCHIVE_MARKER_CONTRADICTED" -> "this directory was not created with record checksums by this"
                    + " archive boot: copy it aside, restore this member (empty member directory, then rejoin from a"
                    + " healthy quorum or restore from shadow or bundle per the member-restore runbook) " + EngineLifecycle.JOURNAL_ASIDE;
            case "CRC32C_UNAVAILABLE" -> "start the JVM with " + ADD_OPENS_FLAG
                    + " (the launcher is wrong; nothing on disk is touched)";
            case "HOST_BOOT_ID_UNAVAILABLE", "ARCHIVE_HOST_STATE_MISSING", "ARCHIVE_HOST_STATE_INVALID" ->
                    "no guess about the host's history: fix the host's boot id source, or restore this member "
                    + EngineLifecycle.JOURNAL_ASIDE;
            case "HOST_RESTART_UNEXPLAINED_DAMAGE" -> "not a lost write: copy the evidence aside, reseed this"
                    + " member " + EngineLifecycle.JOURNAL_ASIDE;
            case "HOST_RESTART_DAMAGE_BELOW_TAIL" -> "a forced write was lost: copy the evidence aside, reseed this"
                    + " member " + EngineLifecycle.JOURNAL_ASIDE + "; check the disk and the recorded sync level";
            case "HOST_RESTART_SNAPSHOT_DAMAGED", "HOST_RESTART_CUT_BELOW_SNAPSHOT", "HOST_RESTART_CUT_BELOW_TERM_BASE",
                 "HOST_RESTART_CUT_BELOW_PEER_LOG_START", "HOST_RESTART_CUT_UNSUPPORTED_KIND",
                 "HOST_RESTART_JOURNAL_GAP", "HOST_RESTART_CUT_BELOW_LEADER_LOG_START", "HOST_RESTART_CATALOG_STALE",
                 "FLAGGED_LOSS_BELOW_LEADER_LOG_START" ->
                    "reseed this member " + EngineLifecycle.JOURNAL_ASIDE;
            case "LOG_DATA_MISSING" -> "acknowledged log is missing on disk: copy the directory aside as evidence,"
                    + " check the disk, reseed this member " + EngineLifecycle.JOURNAL_ASIDE;
            case DroppedEntriesStart.NEEDS_REPAIR -> "no start from here leads past the entries the cluster dropped: make this"
                    + " member again from another one (repair), " + EngineLifecycle.JOURNAL_ASIDE;
            case DroppedEntriesStart.MARK_UNREADABLE -> "the file that names the entries the cluster dropped cannot be"
                    + " read, so no snapshot here can be trusted: check the disk, then make this member again from"
                    + " another one (repair), " + EngineLifecycle.JOURNAL_ASIDE;
            case StartRoom.REASON -> "make room on this file system; nothing was opened, and the member starts by itself"
                    + " once there is enough";
            case "ARCHIVE_CHECKSUM_CONFIG" -> "remove the Aeron replay checksum property; replay checksums stay off";
            default -> "not a process-kill tail: copy the directory aside as evidence, restore this member (empty"
                    + " member directory, then rejoin or restore per the member-restore runbook) "
                    + EngineLifecycle.JOURNAL_ASIDE + "; if a majority"
                    + " refuses, stop and escalate, do not edit files";
        };
    }

    // ------------------------------------------------------------------ options

    /** The archive positions of every peer's log start, or null when not every peer answered (no refusal then). */
    @FunctionalInterface
    public interface PeerLogStarts {
        long[] read();
    }

    /** What an engine adds to the defaults. Immutable; every {@code with*} returns a copy. */
    public static final class Options {
        final File clusterDir;
        final PeerLogStarts peerLogStarts;
        final Set<String> continuityProven;
        final Map<Integer, String> streamKinds;
        final Path bootIdFile;
        final LongSupplier clock;
        final Seams seams;
        /** What else starts with this archive, for the room of the start; each may be null. */
        private Archive.Context secondArchive;
        private MediaDriver.Context embeddedDriver;

        private Options(final File clusterDir, final PeerLogStarts peerLogStarts, final Set<String> continuityProven,
                        final Map<Integer, String> streamKinds, final Path bootIdFile, final LongSupplier clock,
                        final Seams seams) {
            this.clusterDir = clusterDir;
            this.peerLogStarts = peerLogStarts;
            this.continuityProven = continuityProven;
            this.streamKinds = streamKinds;
            this.bootIdFile = bootIdFile;
            this.clock = clock;
            this.seams = seams;
        }

        public static Options defaults() {
            return new Options(null, null, Set.of(), defaultKinds(), DEFAULT_BOOT_ID, System::currentTimeMillis,
                    new Seams());
        }

        /** A member's cluster directory: its recording log names the log recording and the snapshot set. */
        public Options withClusterDir(final File dir) {
            return with(new Options(dir, peerLogStarts, continuityProven, streamKinds, bootIdFile, clock, seams));
        }

        public Options withPeerLogStarts(final PeerLogStarts peers) {
            return with(new Options(clusterDir, peers, continuityProven, streamKinds, bootIdFile, clock, seams));
        }

        /** The journal kinds whose continuity after a cut the engine has shown; a cut on any other one refuses. */
        public Options withContinuityProven(final Set<String> kinds) {
            return with(new Options(clusterDir, peerLogStarts, Set.copyOf(kinds), streamKinds, bootIdFile, clock, seams));
        }

        /** Name a stream id the engine configured away from the default. */
        public Options withStreamKind(final int streamId, final String kind) {
            final Map<Integer, String> kinds = new HashMap<>(streamKinds);
            kinds.put(streamId, kind);
            return with(new Options(clusterDir, peerLogStarts, continuityProven, Map.copyOf(kinds), bootIdFile, clock,
                    seams));
        }

        /** A second archive this process launches, prepared before this one: its files need room too. */
        public Options withSecondArchive(final Archive.Context ctx) {
            final Options o = with(new Options(clusterDir, peerLogStarts, continuityProven, streamKinds, bootIdFile, clock,
                    seams));
            o.secondArchive = ctx;
            return o;
        }

        /** The media driver this process launches itself; its directory needs room too. */
        public Options withEmbeddedDriver(final MediaDriver.Context ctx) {
            final Options o = with(new Options(clusterDir, peerLogStarts, continuityProven, streamKinds, bootIdFile, clock,
                    seams));
            o.embeddedDriver = ctx;
            return o;
        }

        private Options with(final Options o) {
            o.secondArchive = secondArchive;
            o.embeddedDriver = embeddedDriver;
            return o;
        }

        Options withBootIdFile(final Path file) {
            return with(new Options(clusterDir, peerLogStarts, continuityProven, streamKinds, file, clock, seams));
        }

        Options withSeams(final Seams s) {
            return with(new Options(clusterDir, peerLogStarts, continuityProven, streamKinds, bootIdFile, clock, s));
        }
    }

    static Map<Integer, String> defaultKinds() {
        final Map<Integer, String> k = new HashMap<>();
        k.put(100, "log");
        k.put(107, "cm_snapshot");
        k.put(106, "service_snapshot");
        k.put(4101, "money_journal");
        k.put(4102, "order_journal");
        k.put(4001, "settlement_journal");
        k.put(4301, "shadow");
        k.put(4305, "floor_marker");
        return Map.copyOf(k);
    }

    /** Test controls: each switches one rule off, so a test can show the rule is what makes the difference. */
    static final class Seams {
        boolean repairOff;
        boolean tearCheckOff;
        boolean stopWriteOff;
        boolean zeroTailCheckOff;
        boolean selectStopped;
        boolean markerGuardOff;
        /** Throw after step 1, 2 or 3 of a repair (intent and evidence, erase, later segments deleted). */
        int crashAfterStep;
        /** Throw in the middle of the erase (M1), after half of the range was zeroed. */
        boolean crashInsideErase;
        boolean bootIdIgnored;
        boolean cutWithoutLostPage;
        boolean keepLaterSegments;
        boolean stopBeforeErase;
        boolean flagOff;
        boolean windowStopsAtM;
        boolean inflightOff;
        /** The free bytes of a directory's file system. */
        java.util.function.ToLongFunction<File> free = File::getUsableSpace;
    }

    /** Thrown by the crash seam. */
    static final class SimulatedCrash extends RuntimeException {
        SimulatedCrash(final int step) {
            super("simulated crash after step " + step);
        }
    }

    // ------------------------------------------------------------------ report

    /** What this boot did; holds the archive lock until closed (production: the life of the process). */
    public static final class TailReport implements AutoCloseable {
        final ArchiveRole role;
        final File archiveDir;
        String bootId;
        boolean hostRestart;
        int effectiveLevel = -1;
        final List<String> lines = new ArrayList<>();
        final Map<String, Long> repairs = new TreeMap<>();
        final Map<String, Long> stopSets = new TreeMap<>();
        final Map<String, Long> cuts = new TreeMap<>();
        final Map<String, Long> cutBytes = new TreeMap<>();
        final Map<String, Long> verifications = new TreeMap<>();
        final Map<Long, Long> cutPositions = new TreeMap<>();
        final Map<Long, Long> expectedStops = new TreeMap<>();
        final Map<Long, String> classes = new TreeMap<>();
        private FileChannel lockChannel;
        private FileLock lock;
        private Path lockKey;

        TailReport(final ArchiveRole role, final File archiveDir) {
            this.role = role;
            this.archiveDir = archiveDir;
        }

        /** The kernel boot id this boot ran under. */
        public String bootId() {
            return bootId;
        }

        public ArchiveRole role() {
            return role;
        }

        public File archiveDir() {
            return archiveDir;
        }

        /** True when this boot took the host-restart path (another boot id than the last run's). */
        public boolean hostRestart() {
            return hostRestart;
        }

        /** The class each selected recording was given, by recording id. */
        public Map<Long, String> classes() {
            return Collections.unmodifiableMap(classes);
        }

        /** The stop position each acted-on recording must have once Aeron launched, by recording id. */
        public Map<Long, Long> expectedStops() {
            return Collections.unmodifiableMap(expectedStops);
        }

        public long tailRepairs() {
            return sum(repairs);
        }

        public long stopSets() {
            return sum(stopSets);
        }

        public long hostRestartCuts() {
            return sum(cuts);
        }

        public long hostRestartCutBytes() {
            return sum(cutBytes);
        }

        public long hostRestartVerifications() {
            return sum(verifications);
        }

        public Map<Long, Long> cutPositions() {
            return Collections.unmodifiableMap(cutPositions);
        }

        public List<String> lines() {
            return Collections.unmodifiableList(lines);
        }

        private static long sum(final Map<String, Long> m) {
            long s = 0;
            for (final long v : m.values()) {
                s += v;
            }
            return s;
        }

        /**
         * This boot's counters in the Prometheus text format, {@code <prefix>_archive_...{archive,kind}}: tail repairs
         * (TORN and in-flight block removals), stop positions written, host-restart cuts, cut bytes, the cut position
         * per recording and verifications. Each starts at this boot's count; the history is the boot record.
         */
        public String metrics(final String prefix) {
            final StringBuilder sb = new StringBuilder();
            counter(sb, prefix + "_archive_tail_repairs_total", repairs);
            counter(sb, prefix + "_archive_tail_stop_set_total", stopSets);
            counter(sb, prefix + "_archive_host_restart_cuts_total", cuts);
            counter(sb, prefix + "_archive_host_restart_cut_bytes_total", cutBytes);
            counter(sb, prefix + "_archive_host_restart_verifications_total", verifications);
            for (final Map.Entry<Long, Long> e : cutPositions.entrySet()) {
                sb.append(prefix).append("_archive_host_restart_cut_position{archive=\"").append(role.text())
                        .append("\",recording=\"").append(e.getKey()).append("\"} ").append(e.getValue()).append('\n');
            }
            return sb.toString();
        }

        private void counter(final StringBuilder sb, final String name, final Map<String, Long> byKind) {
            if (byKind.isEmpty()) {
                sb.append(name).append("{archive=\"").append(role.text()).append("\"} 0\n");
            }
            for (final Map.Entry<String, Long> e : byKind.entrySet()) {
                sb.append(name).append("{archive=\"").append(role.text()).append("\",kind=\"").append(e.getKey())
                        .append("\"} ").append(e.getValue()).append('\n');
            }
        }

        /**
         * After {@code Archive.launch} (or the driver launch that contains it): the context still has the record
         * checksum and no replay checksum, its levels are the profile's, and every recording this boot acted on has
         * the stop position this report says. A mismatch is an engine fault (exit 1), not a refusal.
         *
         * @throws IllegalStateException on any mismatch
         */
        public void verifyAfterLaunch(final Archive.Context ctx, final int expectedLevel) {
            if (ctx.recordChecksum() != Checksums.crc32c() || ctx.replayChecksum() != null) {
                throw new IllegalStateException(LOG + " the launched archive's checksums changed after prepare:"
                        + " record=" + ctx.recordChecksum() + " replay=" + ctx.replayChecksum());
            }
            if (ctx.fileSyncLevel() != expectedLevel || ctx.catalogFileSyncLevel() != expectedLevel) {
                throw new IllegalStateException(LOG + " the launched archive's sync levels are file="
                        + ctx.fileSyncLevel() + " catalog=" + ctx.catalogFileSyncLevel() + ", expected "
                        + expectedLevel);
            }
            checkStops();
        }

        /** Every acted-on recording's stop, read through Aeron's own catalog view, equals the report's. */
        public void checkStops() {
            for (final Map.Entry<Long, Long> e : expectedStops.entrySet()) {
                final long[] stop = {Long.MIN_VALUE};
                CatalogView.listRecording(archiveDir, e.getKey(), (controlSessionId, correlationId, recordingId,
                        startTimestamp, stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength,
                        termBufferLength, mtuLength, sessionId, streamId, strippedChannel, originalChannel,
                        sourceIdentity) -> stop[0] = stopPosition);
                if (stop[0] == ArchiveCatalogFile.NULL_POSITION) {
                    // the consensus module or the backup already extended the recording from the repaired stop: an
                    // extension is accepted by Aeron only when it joins exactly at the stop, so the stop held
                    continue;
                }
                if (stop[0] != e.getValue()) {
                    throw new IllegalStateException(LOG + " FATAL recording " + e.getKey() + " has stop " + stop[0]
                            + " after launch, the repair computed " + e.getValue());
                }
            }
        }

        /** Release the archive lock (tests, or a tool that is done with the archive). */
        @Override
        public synchronized void close() {
            if (lockKey != null) {
                HELD.remove(lockKey, this);
                lockKey = null;
            }
            try {
                if (lock != null) {
                    lock.release();
                }
            } catch (final IOException ignore) {
                // closing the channel releases it too
            } finally {
                lock = null;
                if (lockChannel != null) {
                    try {
                        lockChannel.close();
                    } catch (final IOException ignore) {
                        // nothing left to release
                    }
                    lockChannel = null;
                }
            }
        }
    }

    // ------------------------------------------------------------------ entry point

    /** As {@link #prepare(Archive.Context, ArchiveRole, ArchiveDurability, String, BuildInfo, Consumer, Options)}. */
    public static TailReport prepare(final Archive.Context ctx, final ArchiveRole role,
                                     final ArchiveDurability durability, final String metricPrefix,
                                     final BuildInfo build, final Consumer<String> log) {
        return prepare(ctx, role, durability, metricPrefix, build, log, Options.defaults());
    }

    /**
     * Prepare the archive of {@code ctx} for launch (see the class comment). Call it before any launch of that
     * context, and keep the returned report for the life of the process (it holds the archive lock).
     *
     * @throws Refused             a named refusal (exit 78; 1 for too little room); nothing on disk was changed
     * @throws UncheckedIOException an I/O error (exit 1)
     */
    public static TailReport prepare(final Archive.Context ctx, final ArchiveRole role,
                                     final ArchiveDurability durability, final String metricPrefix,
                                     final BuildInfo build, final Consumer<String> log, final Options options) {
        Objects.requireNonNull(ctx, "ctx");
        Objects.requireNonNull(role, "role");
        Objects.requireNonNull(durability, "durability");
        Objects.requireNonNull(log, "log");
        Objects.requireNonNull(options, "options");
        final File dir = (ctx.archiveDir() != null ? ctx.archiveDir() : new File(ctx.archiveDirectoryName()))
                .getAbsoluteFile();
        try {
            crc32cProbe(role, dir);
            final String replay = System.getProperty(Archive.Configuration.REPLAY_CHECKSUM_PROP_NAME);
            if (replay != null && !replay.isEmpty()) {
                throw new Refused("ARCHIVE_CHECKSUM_CONFIG", role, dir, "property="
                        + Archive.Configuration.REPLAY_CHECKSUM_PROP_NAME + " value=" + replay, null);
            }
            if (role.member() && options.clusterDir == null) {
                throw new IllegalArgumentException("a member archive needs its cluster directory (Options"
                        + ".withClusterDir)");
            }
            final int level = durability.archiveLevel(role);
            ctx.recordChecksum(Checksums.crc32c()).replayChecksum(null).fileSyncLevel(level)
                    .catalogFileSyncLevel(level);
            if (ctx.recordChecksum() != Checksums.crc32c() || ctx.replayChecksum() != null
                    || ctx.fileSyncLevel() != level || ctx.catalogFileSyncLevel() != level) {
                throw new Refused("ARCHIVE_CHECKSUM_CONFIG", role, dir, "the context did not keep the record"
                        + " checksum or the level", null);
            }
            Files.createDirectories(dir.toPath());
            final TailReport report = new TailReport(role, dir);
            lock(report, role, dir);
            try {
                final File markDir = markDir(ctx, dir);
                room(ctx, role, options, dir, markDir);
                probeMarkFile(role, dir, new File(markDir, "archive-mark.dat"), options.clock);
                final ArchiveBoot boot = new ArchiveBoot(ctx, role, durability, level, metricPrefix,
                        build == null ? BuildInfo.unknown() : build, log, options, dir);
                return boot.run(report);
            } catch (final RuntimeException | IOException | Error e) {
                report.close();
                throw e;
            }
        } catch (final Refused r) {
            log.accept(r.line());
            throw r;
        } catch (final IOException e) {
            throw new UncheckedIOException(LOG + " archive=" + role.text() + " dir=" + dir + ": " + e, e);
        }
    }

    private static File markDir(final Archive.Context ctx, final File dir) {
        return ctx.markFileDir() != null ? ctx.markFileDir() : markFileDirDefault(dir);
    }

    /** Whether the disks have what this start writes ({@link StartRoom}), before Aeron opens any file. */
    private static void room(final Archive.Context ctx, final ArchiveRole role, final Options options, final File dir,
                             final File markDir) throws IOException {
        final StartRoom room = new StartRoom().archive(ctx, dir, markDir);
        if (options.clusterDir != null) {
            room.cluster(options.clusterDir.getAbsoluteFile());
        }
        final Archive.Context second = options.secondArchive;
        if (second != null) {
            final File secondDir = (second.archiveDir() != null ? second.archiveDir()
                    : new File(second.archiveDirectoryName())).getAbsoluteFile();
            room.archive(second, secondDir, markDir(second, secondDir));
        }
        if (options.embeddedDriver != null) {
            room.driver(options.embeddedDriver);
        }
        final StartRoom.Need need = room.missing(options.seams.free);
        if (need != null) {
            throw new Refused(StartRoom.REASON, role, need.dir(), "free=" + need.free() + " needed=" + need.bytes()
                    + " for=" + need.what().replace(' ', '_'), null);
        }
    }

    private static File markFileDirDefault(final File archiveDir) {
        final String configured = Archive.Configuration.markFileDir();
        return configured != null && !configured.isEmpty() ? new File(configured) : archiveDir;
    }

    /** One CRC through Aeron's CRC-32C; the JDK refuses it without the {@code java.util.zip} opens. */
    static void crc32cProbe(final ArchiveRole role, final File dir) {
        try {
            final ByteBuffer b = ByteBuffer.allocateDirect(64);
            final UnsafeBuffer u = new UnsafeBuffer(b);
            Checksums.crc32c().compute(u.addressOffset(), 0, 64);
        } catch (final VirtualMachineError e) {
            throw e;
        } catch (final Error | RuntimeException e) {
            throw new Refused("CRC32C_UNAVAILABLE", role, dir, "cause=" + e.getClass().getName()
                    + " flag='" + ADD_OPENS_FLAG + "'", null);
        }
    }

    private static void lock(final TailReport report, final ArchiveRole role, final File dir) throws IOException {
        final Path file = dir.toPath().resolve(LOCK_FILE);
        final FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock lock = null;
        try {
            lock = channel.tryLock();
        } catch (final OverlappingFileLockException e) {
            lock = null;
        }
        if (lock == null) {
            channel.close();
            throw new Refused("ARCHIVE_LOCKED", role, dir, "lock=" + file, null);
        }
        report.lockChannel = channel;
        report.lock = lock;
        report.lockKey = file.toAbsolutePath();
        HELD.put(report.lockKey, report);
    }

    /**
     * Refuses when Aeron's mark file shows a live archive. A killed archive leaves a recent timestamp that no longer
     * moves; a live one moves it every second. So a timestamp younger than the liveness timeout is watched until it
     * either moves (live: refused) or ages past the timeout (dead: passes), so a kill followed by an immediate restart
     * is never turned into a refusal.
     */
    static void probeMarkFile(final ArchiveRole role, final File dir, final File markFile, final LongSupplier clock)
            throws IOException {
        if (!markFile.isFile() || markFile.length() < MessageHeaderDecoder.ENCODED_LENGTH
                + MarkFileHeaderDecoder.BLOCK_LENGTH) {
            return;
        }
        final MappedByteBuffer mapped = IoUtil.mapExistingFile(markFile, FileChannel.MapMode.READ_ONLY,
                "archive-mark");
        try {
            final UnsafeBuffer buffer = new UnsafeBuffer(mapped);
            final MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
            if (header.schemaId() != MarkFileHeaderDecoder.SCHEMA_ID
                    || header.templateId() != MarkFileHeaderDecoder.TEMPLATE_ID) {
                return; // a layout without the message header is not probed; the OS lock decides
            }
            final int versionOffset = MessageHeaderDecoder.ENCODED_LENGTH
                    + MarkFileHeaderDecoder.versionEncodingOffset();
            final int timestampOffset = MessageHeaderDecoder.ENCODED_LENGTH
                    + MarkFileHeaderDecoder.activityTimestampEncodingOffset();
            final long first = buffer.getLongVolatile(timestampOffset);
            final long deadline = clock.getAsLong() + MARK_FILE_LIVENESS_TIMEOUT_MS + 1_000;
            while (true) {
                final boolean active;
                try {
                    active = MarkFile.isActive(mapped, SystemEpochClock.INSTANCE, MARK_FILE_LIVENESS_TIMEOUT_MS,
                            versionOffset, timestampOffset, v -> { }, null);
                } catch (final IllegalStateException e) {
                    throw new Refused("ARCHIVE_ACTIVE", role, dir, "mark_file=" + markFile + " state='"
                            + e.getMessage().replace(' ', '_') + "'", null);
                }
                if (!active) {
                    return;
                }
                if (buffer.getLongVolatile(timestampOffset) != first) {
                    throw new Refused("ARCHIVE_ACTIVE", role, dir, "mark_file=" + markFile
                            + " activity_timestamp_moving=1", null);
                }
                if (clock.getAsLong() > deadline) {
                    return;
                }
                try {
                    Thread.sleep(100);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new Refused("ARCHIVE_ACTIVE", role, dir, "mark_file=" + markFile + " interrupted=1", null);
                }
            }
        } finally {
            IoUtil.unmap(mapped);
        }
    }

    // ------------------------------------------------------------------ one run

    private final Archive.Context ctx;
    private final ArchiveRole role;
    private final ArchiveDurability durability;
    private final int level;
    private final BuildInfo build;
    private final Consumer<String> log;
    private final Options options;
    private final Seams seams;
    private final File dir;
    private final String aeron = ArchiveVersion.VERSION;
    private String bootId;
    private TailReport report;
    private ArchiveCatalogFile.Catalog catalog;
    private final Map<Long, List<String>> pendingIntents = new HashMap<>();
    private final Map<Long, OpenCut> openCuts = new HashMap<>();

    private ArchiveBoot(final Archive.Context ctx, final ArchiveRole role, final ArchiveDurability durability,
                        final int level, final String metricPrefix, final BuildInfo build, final Consumer<String> log,
                        final Options options, final File dir) {
        this.ctx = ctx;
        this.role = role;
        this.durability = durability;
        this.level = level;
        this.build = build;
        this.log = log;
        this.options = options;
        this.seams = options.seams;
        this.dir = dir;
    }

    private Refused refuse(final String reason, final String values) {
        return new Refused(reason, role, dir, values, null);
    }

    private TailReport run(final TailReport r) throws IOException {
        final File catalogFile = ArchiveCatalogFile.file(dir);
        final boolean catalogExists = catalogFile.exists();
        final boolean recs = hasSegmentFiles();
        final boolean data = catalogExists || recs;
        final Path marker = dir.toPath().resolve(MARKER_FILE);

        // the format marker
        boolean writeMarker = false;
        if (!Files.exists(marker)) {
            if (data && !seams.markerGuardOff) {
                throw refuse("ARCHIVE_NO_CHECKSUM_MARKER", "catalog=" + (catalogExists ? 1 : 0) + " segment_files="
                        + (recs ? 1 : 0));
            }
            writeMarker = !data;
        } else {
            final String invalid = markerInvalid(marker);
            if (invalid != null) {
                throw refuse("ARCHIVE_MARKER_INVALID", "file=" + marker + " rule='" + invalid.replace(' ', '_')
                        + "'");
            }
            if (!catalogExists && recs) {
                throw refuse("ARCHIVE_CATALOG_MISSING", "segment_files=1 catalog=0");
            }
        }
        if (catalogExists) {
            catalog = ArchiveCatalogFile.read(dir);
            if (!catalog.compatible()) {
                throw refuse("CATALOG_VERSION", "catalog_major=" + catalog.major() + " expected="
                        + io.aeron.archive.ArchiveMarkFile.MAJOR_VERSION);
            }
            if (!seams.markerGuardOff) {
                for (final ArchiveCatalogFile.Descriptor d : catalog.descriptors()) {
                    if (d.valid() && d.checksum() == 0) {
                        throw refuse("ARCHIVE_MARKER_CONTRADICTED", "recording=" + d.recordingId()
                                + " descriptor_checksum=0");
                    }
                }
            }
        }

        // the host identity
        bootId = readBootId();
        final Path hostFile = dir.toPath().resolve(HOST_FILE);
        HostState previous = null;
        if (Files.exists(hostFile)) {
            try {
                previous = HostState.parse(Files.readAllBytes(hostFile));
            } catch (final ArchiveKvFile.Invalid e) {
                throw refuse("ARCHIVE_HOST_STATE_INVALID", "file=" + hostFile + " rule='"
                        + e.getMessage().replace(' ', '_') + "'");
            }
        } else if (data) {
            throw refuse("ARCHIVE_HOST_STATE_MISSING", "file=" + hostFile);
        }
        final boolean hostRestart = previous != null && !previous.bootId.equals(bootId) && !seams.bootIdIgnored;
        r.bootId = bootId;
        report = r;
        r.hostRestart = hostRestart;
        final int effective = hostRestart ? previous.minLevel : level;
        r.effectiveLevel = effective;
        final int ioMax = previous != null ? previous.fileIoMaxLength : ctx.fileIoMaxLength();
        if (role.member() && options.clusterDir != null) {
            final String unreadable = DroppedEntriesMark.unreadable(options.clusterDir);
            if (unreadable != null) {
                throw refuse(DroppedEntriesStart.MARK_UNREADABLE, unreadable);
            }
        }
        if (role.member() && options.clusterDir != null && catalog != null) {
            // before anything reads the newest snapshot
            final String needsRepair = DroppedEntriesStart.apply(options.clusterDir, catalog, log);
            if (needsRepair != null) {
                throw refuse(DroppedEntriesStart.NEEDS_REPAIR, needsRepair);
            }
        }

        {
            if (writeMarker) {
                writeMarker(marker);
            }
            if (catalog != null) {
                readPendingIntents();
                final List<Plan> plans = new ArrayList<>();
                if (hostRestart) {
                    log.accept(HOST_LOG + " archive=" + role.text() + " dir=" + dir + " boot_id_before="
                            + previous.bootId + " boot_id_now=" + bootId + " effective_sync_level=" + effective
                            + " verify=" + durability.hostRestartVerify().text() + " min_segments="
                            + durability.hostRestartMinSegments());
                    checkSnapshotSet();
                    checkCatalogFresh();
                }
                for (final ArchiveCatalogFile.Descriptor d : catalog.descriptors()) {
                    if (!(d.active() || (seams.selectStopped && d.valid()))) {
                        continue;
                    }
                    final Plan p = hostRestart
                            ? (effective == 0 ? hostPlanLevel0(d, previous) : hostPlanForced(d, ioMax))
                            : tailPlan(d);
                    if (p.cut) {
                        checkCutAllowed(p);
                    } else if (p.hostLevel0) {
                        checkPositionAllowed(p, p.endPosition, "end_position");
                    } else {
                        checkLogOnDisk(d, p.kind, p.endPosition, -1);
                    }
                    finishOpenCut(p);
                    plans.add(p);
                }
                checkStoppedLog();
                for (final Plan p : plans) {
                    execute(p, previous);
                }
                completeStoppedCuts();
            }
            final int min = previous == null || hostRestart ? level : Math.min(previous.minLevel, level);
            writeHostState(hostFile, min);
        }
        log.accept(LOG + " archive=" + role.text() + " dir=" + dir + " prepared host_restart=" + (hostRestart ? 1 : 0)
                + " effective_sync_level=" + effective + " " + durability.tokens() + " repairs=" + r.tailRepairs()
                + " stop_set=" + r.stopSets() + " cuts=" + r.hostRestartCuts());
        return r;
    }

    private boolean hasSegmentFiles() throws IOException {
        final String[] names = dir.list();
        if (names == null) {
            throw new IOException("the archive directory " + dir + " cannot be listed");
        }
        {
            for (final String n : names) {
                if (n.endsWith(ArchiveSegmentScan.SUFFIX)) {
                    return true;
                }
            }
        }
        return false;
    }

    // ------------------------------------------------------------------ marker and host state

    static String markerInvalid(final Path marker) throws IOException {
        try {
            final String[] v = ArchiveKvFile.expect(ArchiveKvFile.read(Files.readAllBytes(marker), null),
                    "format", "record_checksum", "created_by", "aeron", "created_at_epoch_ms");
            if (!MARKER_FORMAT.equals(v[0])) {
                return "format is " + v[0];
            }
            if (!"crc32c".equals(v[1])) {
                return "record_checksum is " + v[1];
            }
            final int slash = v[2].indexOf('/');
            if (slash < 0 || ArchiveRole.ofText(v[2].substring(0, slash)) == null
                    || !buildToken(v[2].substring(slash + 1))) {
                return "created_by is " + v[2];
            }
            if (v[3].isEmpty() || !BuildInfo.sanitize(v[3]).equals(v[3])) {
                return "aeron is " + v[3];
            }
            if (ArchiveKvFile.parseNonNegative(v[4]) < 0) {
                return "created_at_epoch_ms is " + v[4];
            }
            return null;
        } catch (final ArchiveKvFile.Invalid e) {
            return e.getMessage();
        }
    }

    /** A build sha of 7..40 lowercase hex, or {@code unknown} for a build without the release stamp. */
    private static boolean buildToken(final String s) {
        return BuildInfo.UNKNOWN.equals(s) || ArchiveKvFile.isHex(s, 7, 40);
    }

    private String buildText() {
        final String b = build.build().toLowerCase();
        return ArchiveKvFile.isHex(b, 7, 40) ? b : BuildInfo.UNKNOWN;
    }

    private void writeMarker(final Path marker) throws IOException {
        ArchiveKvFile.writeDurable(marker, ArchiveKvFile.seal(List.of(
                "format=" + MARKER_FORMAT,
                "record_checksum=crc32c",
                "created_by=" + role.text() + "/" + buildText(),
                "aeron=" + BuildInfo.sanitize(aeron),
                "created_at_epoch_ms=" + options.clock.getAsLong())));
        log.accept(LOG + " archive=" + role.text() + " dir=" + dir + " format marker written (" + MARKER_FORMAT
                + ", record checksum crc32c)");
    }

    record HostState(String bootId, int minLevel, int fileIoMaxLength, long pid, String build, long writtenAt) {
        static HostState parse(final byte[] bytes) throws ArchiveKvFile.Invalid {
            final String[] v = ArchiveKvFile.expect(ArchiveKvFile.read(bytes, null), "format", "boot_id",
                    "min_sync_level_since_boot", "file_io_max_length", "pid", "build", "written_at_epoch_ms");
            if (!HOST_FORMAT.equals(v[0])) {
                throw new ArchiveKvFile.Invalid("format is " + v[0]);
            }
            if (!UUID.matcher(v[1]).matches()) {
                throw new ArchiveKvFile.Invalid("boot_id is not a lowercase UUID");
            }
            if (!v[2].equals("0") && !v[2].equals("1") && !v[2].equals("2")) {
                throw new ArchiveKvFile.Invalid("min_sync_level_since_boot is " + v[2]);
            }
            final long io = ArchiveKvFile.parseNonNegative(v[3]);
            if (io <= 0 || io > Integer.MAX_VALUE) {
                throw new ArchiveKvFile.Invalid("file_io_max_length is " + v[3]);
            }
            final long pid = ArchiveKvFile.parseNonNegative(v[4]);
            if (pid < 0) {
                throw new ArchiveKvFile.Invalid("pid is " + v[4]);
            }
            if (!buildToken(v[5])) {
                throw new ArchiveKvFile.Invalid("build is " + v[5]);
            }
            final long at = ArchiveKvFile.parseNonNegative(v[6]);
            if (at < 0) {
                throw new ArchiveKvFile.Invalid("written_at_epoch_ms is " + v[6]);
            }
            return new HostState(v[1], v[2].charAt(0) - '0', (int)io, pid, v[5], at);
        }
    }

    static byte[] encodeHostState(final String bootId, final int minLevel, final int fileIoMaxLength, final long pid,
                                  final String build, final long writtenAt) {
        return ArchiveKvFile.seal(List.of(
                "format=" + HOST_FORMAT,
                "boot_id=" + bootId,
                "min_sync_level_since_boot=" + minLevel,
                "file_io_max_length=" + fileIoMaxLength,
                "pid=" + pid,
                "build=" + build,
                "written_at_epoch_ms=" + writtenAt));
    }

    private void writeHostState(final Path file, final int minLevel) throws IOException {
        ArchiveKvFile.writeDurable(file, encodeHostState(bootId, minLevel, ctx.fileIoMaxLength(),
                ProcessHandle.current().pid(), buildText(), options.clock.getAsLong()));
    }

    private String readBootId() {
        final Path source = options.bootIdFile;
        final String text;
        try {
            text = Files.readString(source, StandardCharsets.US_ASCII).trim();
        } catch (final IOException | RuntimeException e) {
            throw refuse("HOST_BOOT_ID_UNAVAILABLE", "source=" + source + " cause='" + String.valueOf(e)
                    .replace(' ', '_') + "'");
        }
        if (!UUID.matcher(text).matches()) {
            throw refuse("HOST_BOOT_ID_UNAVAILABLE", "source=" + source + " value_is_not_a_uuid=1");
        }
        return text;
    }

    // ------------------------------------------------------------------ plans

    /** A byte range of one segment file removed by a repair. */
    record Range(File file, int from, int to) {
    }

    /** Everything one recording's repair will do, decided before the first write. */
    static final class Plan {
        ArchiveCatalogFile.Descriptor d;
        String kind;
        String cls;
        File segment;
        long segmentBase;
        int lastOffset = -1;
        int lastLength;
        /** Erase {@code segment} from this offset (M1), or -1. */
        int eraseFrom = -1;
        /** M1 for a cut at a segment base (or at the recording start): delete this segment file, or null. */
        File deleteSegment;
        /** M3: the segment files above the cut segment, highest first. */
        final List<File> deleteAbove = new ArrayList<>();
        /** Write this stop position (M2), or -1. */
        long stop = -1;
        long expectedStop = -1;
        final List<Range> evidence = new ArrayList<>();
        boolean tailRepair;
        boolean cut;
        boolean flag;
        long cutPosition = -1;
        long previousEnd;
        long bytesRemoved;
        String extra = "";
        boolean verified;
        /** An active recording without any segment file (process restart, or host restart at level 1 or 2). */
        boolean noSegments;
        /** The files already show an interrupted cut of this boot code at its position: only the rest of it runs. */
        OpenCut finishesCut;
        /** Judged after a host restart at effective level 0: the loss flag is raised whatever the outcome. */
        boolean hostLevel0;
        /** Where the log of this recording ends after this boot (the cut, or the end of the walk). */
        long endPosition = -1;
        int verifiedSegments;
        long verifiedBytes;
        long verifyMs;

        boolean acts() {
            return eraseFrom >= 0 || deleteSegment != null || !deleteAbove.isEmpty() || stop >= 0;
        }
    }

    private String kindOf(final ArchiveCatalogFile.Descriptor d) {
        final String k = options.streamKinds.get(d.streamId());
        return k != null ? k : "other";
    }

    private NavigableMap<Long, File> segmentsOf(final ArchiveCatalogFile.Descriptor d) throws IOException {
        try {
            return ArchiveSegmentScan.segments(dir, d.recordingId());
        } catch (final ArchiveSegmentScan.BadName e) {
            throw refuse("SEGMENT_NAME", "recording=" + d.recordingId() + " file=" + e.name);
        }
    }

    private Plan newPlan(final ArchiveCatalogFile.Descriptor d) {
        final Plan p = new Plan();
        p.d = d;
        p.kind = kindOf(d);
        return p;
    }

    /** The rules of a process restart on a living host: the whole last segment walked, its tail classified. */
    private Plan tailPlan(final ArchiveCatalogFile.Descriptor d) throws IOException {
        final Plan p = newPlan(d);
        final NavigableMap<Long, File> segs = segmentsOf(d);
        p.endPosition = d.startPosition();
        if (segs.isEmpty()) {
            p.cls = "EMPTY";
            p.noSegments = true;
            return p;
        }
        final long base = segs.lastKey();
        final File file = segs.lastEntry().getValue();
        p.segment = file;
        p.segmentBase = base;
        final long size = file.length();
        if (size == 0) {
            p.cls = "EMPTY";
            p.endPosition = Math.max(base, d.startPosition());
            return p;
        }
        if (size != d.segmentFileLength()) {
            throw refuse("SEGMENT_SIZE", "recording=" + d.recordingId() + " file=" + file.getName() + " size=" + size
                    + " expected=" + d.segmentFileLength());
        }
        try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(file)) {
            final int start = ArchiveSegmentScan.startOffset(d, base);
            final ArchiveSegmentScan.Walk w = ArchiveSegmentScan.walk(m, d, base, start, m.length);
            classifyTail(p, m, w);
        }
        return p;
    }

    private void classifyTail(final Plan p, final ArchiveSegmentScan.Mapped m, final ArchiveSegmentScan.Walk w) {
        final ArchiveCatalogFile.Descriptor d = p.d;
        final long base = p.segmentBase;
        final String at = "recording=" + d.recordingId() + " kind=" + p.kind + " segment=" + p.segment.getName();
        if (w.headerMismatch >= 0) {
            throw refuse("HEADER_MISMATCH", at + " " + w.headerDetail);
        }
        if (w.nonZeroAfterEnd >= 0 && !seams.zeroTailCheckOff) {
            throw refuse("DATA_AFTER_TAIL", at + " walk_end=" + w.end + " first_non_zero=" + w.nonZeroAfterEnd);
        }
        p.endPosition = base + w.end;
        if (w.frames == 0) {
            p.cls = "EMPTY";
            return;
        }
        final int last = w.last;
        final int end = last + w.lastLength;
        p.lastOffset = last;
        p.lastLength = w.lastLength;
        final boolean straddles = ArchiveSegmentScan.straddles(last, w.lastLength);
        final boolean lastTorn = w.lastType == ArchiveSegmentScan.TYPE_DATA && !w.lastCrcOk && straddles
                && (seams.tearCheckOff || m.hasTearSignature(last, end));
        if (w.firstBadCrc >= 0 && w.firstBadCrc != last) {
            final boolean prevTorn = w.firstBadCrc == w.prev && lastTorn
                    && ArchiveSegmentScan.straddles(w.prev, w.prevLength) && m.hasTearSignature(w.prev, last);
            throw refuse(prevTorn ? "MULTIPLE_TORN" : "INTERIOR_CRC_MISMATCH", at + " frame_offset=" + w.firstBadCrc
                    + " frame_length=" + w.firstBadCrcLength + " last_offset=" + last);
        }
        if (w.lastType == ArchiveSegmentScan.TYPE_PAD || w.lastCrcOk) {
            if (straddles) {
                p.cls = w.lastType == ArchiveSegmentScan.TYPE_PAD ? "PADDING_STRADDLE" : "VALID_STRADDLE";
                p.stop = base + end;
                p.expectedStop = base + end;
            } else {
                p.cls = "CLEAN";
            }
            return;
        }
        if (!lastTorn) {
            throw refuse("CRC_MISMATCH_NO_TEAR", at + " last_offset=" + last + " last_length=" + w.lastLength
                    + " straddles=" + (straddles ? 1 : 0) + " crc_recorded=" + hex(w.lastCrcRecorded)
                    + " crc_computed=" + hex(w.lastCrcComputed));
        }
        p.cls = "TORN";
        p.endPosition = base + last;
        p.eraseFrom = last;
        p.tailRepair = true;
        p.evidence.add(new Range(p.segment, last, end));
        p.expectedStop = base + last;
        final int firstZero = m.firstZeroPage(last, end);
        p.extra = " log_range=[" + (base + last) + "," + (base + end) + ") crc_recorded=" + hex(w.lastCrcRecorded)
                + " crc_computed=" + hex(w.lastCrcComputed) + " first_zero_page=" + firstZero;
        if (w.prev >= 0 && ArchiveSegmentScan.straddles(w.prev, w.prevLength)) {
            // the new last frame is complete (a torn one before it was refused above): Aeron may still refuse it
            p.stop = base + last;
            p.extra += " new_last=" + (w.prevType == ArchiveSegmentScan.TYPE_PAD ? "PADDING_STRADDLE"
                    : "VALID_STRADDLE");
        }
    }

    /** First lost-write damage in a walked segment (offset), -1 for none; refuses a shape that is not a lost write. */
    private int firstDamage(final Plan p, final ArchiveSegmentScan.Mapped m, final ArchiveSegmentScan.Walk w,
                            final long base, final boolean highest, final int limit) {
        final String at = "recording=" + p.d.recordingId() + " kind=" + p.kind + " segment=" + m.file.getName();
        if (w.headerMismatch >= 0 && (w.firstBadCrc < 0 || w.headerMismatch < w.firstBadCrc)) {
            throw refuse("HOST_RESTART_UNEXPLAINED_DAMAGE", at + " wrong_header " + w.headerDetail);
        }
        if (w.firstBadCrc >= 0) {
            if (seams.cutWithoutLostPage || m.hasZeroPage(w.firstBadCrc, w.firstBadCrc + w.firstBadCrcLength)) {
                return w.firstBadCrc;
            }
            throw refuse("HOST_RESTART_UNEXPLAINED_DAMAGE", at + " crc_mismatch_without_zero_page frame_offset="
                    + w.firstBadCrc + " frame_length=" + w.firstBadCrcLength + " log_position="
                    + (base + w.firstBadCrc));
        }
        if (w.end < limit) {
            if (m.frameLength(w.end) != 0) {
                throw refuse("HOST_RESTART_UNEXPLAINED_DAMAGE", at + " frame_length=" + m.frameLength(w.end)
                        + " at_offset=" + w.end);
            }
            if (!highest || w.nonZeroAfterEnd >= 0) {
                return w.end;
            }
        }
        return -1;
    }

    /** After a host restart at effective level 0: verify the window, cut at the first lost write. */
    private Plan hostPlanLevel0(final ArchiveCatalogFile.Descriptor d, final HostState previous) throws IOException {
        final Plan p = newPlan(d);
        p.hostLevel0 = true;
        final NavigableMap<Long, File> segs = segmentsOf(d);
        if (segs.isEmpty()) {
            p.cls = "EMPTY";
            p.endPosition = d.startPosition();
            return p;
        }
        final long segLen = d.segmentFileLength();
        long damage = Long.MAX_VALUE;
        Long prevBase = null;
        for (final long b : segs.keySet()) {
            if (prevBase != null && b != prevBase + segLen) {
                damage = Math.min(damage, prevBase + segLen);
            }
            prevBase = b;
        }
        final long t0 = System.nanoTime();
        int verified = 0;
        long bytes = 0;
        final boolean all = durability.hostRestartVerify() == ArchiveDurability.Verify.ALL;
        final int minSegments = durability.hostRestartMinSegments();
        for (final Map.Entry<Long, File> e : segs.descendingMap().entrySet()) {
            final long base = e.getKey();
            final File file = e.getValue();
            final boolean highest = base == segs.lastKey();
            final long size = file.length();
            boolean damaged = false;
            if (size == 0) {
                if (!highest) {
                    damage = Math.min(damage, base);
                    damaged = true;
                }
            } else if (size != segLen) {
                throw refuse("SEGMENT_SIZE", "recording=" + d.recordingId() + " file=" + file.getName() + " size="
                        + size + " expected=" + segLen);
            } else {
                try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(file)) {
                    final int start = ArchiveSegmentScan.startOffset(d, base);
                    final ArchiveSegmentScan.Walk w = ArchiveSegmentScan.walk(m, d, base, start, m.length);
                    final int at = firstDamage(p, m, w, base, highest, m.length);
                    if (at >= 0) {
                        damage = Math.min(damage, base + at);
                        damaged = true;
                    }
                }
            }
            verified++;
            bytes += size;
            if (!all && verified >= minSegments && (!damaged || seams.windowStopsAtM)) {
                break;
            }
        }
        final long ms = (System.nanoTime() - t0) / 1_000_000;
        if (damage == Long.MAX_VALUE) {
            final Plan tail = tailPlan(d);
            tail.hostLevel0 = true;
            tail.verified = true;
            tail.verifiedSegments = verified;
            tail.verifiedBytes = bytes;
            tail.verifyMs = ms;
            return tail;
        }
        p.verifiedSegments = verified;
        p.verifiedBytes = bytes;
        p.verifyMs = ms;
        planCut(p, segs, damage, true, "HOST_RESTART_CUT");
        p.extra += " boot_id_before=" + previous.bootId + " boot_id_now=" + bootId;
        return p;
    }

    /** After a host restart at effective level 1 or 2: only the one unforced block may be cut. */
    private Plan hostPlanForced(final ArchiveCatalogFile.Descriptor d, final int ioMax) throws IOException {
        final Plan p = newPlan(d);
        final NavigableMap<Long, File> segs = segmentsOf(d);
        if (segs.isEmpty()) {
            p.cls = "EMPTY";
            p.endPosition = d.startPosition();
            p.noSegments = true;
            return p;
        }
        final long segLen = d.segmentFileLength();
        Long prevBase = null;
        for (final long b : segs.keySet()) {
            if (prevBase != null && b != prevBase + segLen) {
                throw refuse("HOST_RESTART_DAMAGE_BELOW_TAIL", "recording=" + d.recordingId() + " kind=" + p.kind
                        + " missing_segment_base=" + (prevBase + segLen));
            }
            prevBase = b;
        }
        final long base = segs.lastKey();
        final File file = segs.lastEntry().getValue();
        p.segment = file;
        p.segmentBase = base;
        final long size = file.length();
        if (size == 0) {
            p.cls = "EMPTY";
            p.endPosition = Math.max(base, d.startPosition());
            return p;
        }
        if (size != segLen) {
            throw refuse("SEGMENT_SIZE", "recording=" + d.recordingId() + " file=" + file.getName() + " size=" + size
                    + " expected=" + segLen);
        }
        final long damageAt;
        try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(file)) {
            final int start = ArchiveSegmentScan.startOffset(d, base);
            final ArchiveSegmentScan.Walk w = ArchiveSegmentScan.walk(m, d, base, start, m.length);
            if (seams.inflightOff) {
                classifyTail(p, m, w);
                return p;
            }
            final int damage = firstDamage(p, m, w, base, true, m.length);
            if (damage < 0) {
                classifyTail(p, m, w);
                return p;
            }
            damageAt = base + damage;
            final int z = w.endOfData;
            final int termLength = d.termBufferLength();
            final long dPos = base + damage;
            final long zPos = base + z - 1;
            final boolean sameTerm = (dPos / termLength) == (zPos / termLength);
            final int block = Math.min(termLength, ioMax);
            if (!sameTerm || z - damage > block) {
                throw refuse("HOST_RESTART_DAMAGE_BELOW_TAIL", "recording=" + d.recordingId() + " kind=" + p.kind
                        + " damage_position=" + dPos + " end_of_data=" + (base + z) + " largest_unforced_block="
                        + block + " effective_sync_level=" + report.effectiveLevel);
            }
        }
        planCut(p, segs, damageAt, false, "INFLIGHT_BLOCK");
        p.tailRepair = true;
        return p;
    }

    /** The file operations of a cut at log position {@code c}: erase, later segment files, stop. */
    private void planCut(final Plan p, final NavigableMap<Long, File> segs, final long c, final boolean flag,
                         final String cls) throws IOException {
        final ArchiveCatalogFile.Descriptor d = p.d;
        final long segLen = d.segmentFileLength();
        final Map.Entry<Long, File> k = segs.floorEntry(c);
        p.cls = cls;
        p.cut = true;
        p.flag = flag;
        p.cutPosition = c;
        p.endPosition = c;
        p.stop = c;
        p.expectedStop = c;
        long previousEnd = c;
        long removed = 0;
        if (k == null) {
            throw new IllegalStateException("cut position " + c + " below the first segment of recording "
                    + d.recordingId());
        }
        final long kBase = k.getKey();
        final File kFile = k.getValue();
        p.segment = kFile;
        p.segmentBase = kBase;
        final long dOff = c - kBase;
        try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(kFile)) {
            final int eod = m.endOfData();
            previousEnd = Math.max(previousEnd, kBase + eod);
            if (dOff < segLen && eod > dOff) {
                p.evidence.add(new Range(kFile, (int)dOff, eod));
                removed += eod - dOff;
            }
        }
        if (c == d.startPosition() || dOff == 0) {
            p.deleteSegment = kFile;
        } else if (dOff < segLen) {
            p.eraseFrom = (int)dOff;
        }
        final List<File> above = new ArrayList<>(segs.tailMap(kBase, false).descendingMap().values());
        for (final Map.Entry<Long, File> e : segs.tailMap(kBase, false).entrySet()) {
            try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(e.getValue())) {
                final int eod = m.endOfData();
                previousEnd = Math.max(previousEnd, e.getKey() + eod);
                if (eod > 0) {
                    p.evidence.add(new Range(e.getValue(), 0, eod));
                    removed += eod;
                }
            }
        }
        if (!seams.keepLaterSegments) {
            p.deleteAbove.addAll(above);
        }
        p.previousEnd = previousEnd;
        p.bytesRemoved = removed;
    }

    /** The checks that keep a member out instead of cutting (all read from local files before launch). */
    private void checkCutAllowed(final Plan p) {
        final String at = "recording=" + p.d.recordingId() + " kind=" + p.kind + " cut_position=" + p.cutPosition;
        if (CONTINUITY_KINDS.contains(p.kind) && !options.continuityProven.contains(p.kind)) {
            throw refuse("HOST_RESTART_CUT_UNSUPPORTED_KIND", at);
        }
        checkPositionAllowed(p, p.cutPosition, "cut_position");
    }

    /**
     * For the member's log recording: where its log ends after this boot (a cut, or the end found after a host
     * restart at level 0, which may already miss a lost suffix) must not be below the newest snapshot, the last term
     * base or every peer's log start.
     */
    private void checkPositionAllowed(final Plan p, final long position, final String name) {
        final String at = "recording=" + p.d.recordingId() + " kind=" + p.kind + " " + name + "=" + position;
        if (!role.member() || options.clusterDir == null || !logRecording(p.d)) {
            return;
        }
        try (RecordingLog recordingLog = new RecordingLog(options.clusterDir, false)) {
            final RecordingLog.Entry snapshot = recordingLog.getLatestSnapshot(ConsensusModule.Configuration.SERVICE_ID);
            if (snapshot != null && position < snapshot.logPosition) {
                throw refuse("HOST_RESTART_CUT_BELOW_SNAPSHOT", at + " snapshot_log_position=" + snapshot.logPosition);
            }
            final RecordingLog.Entry term = recordingLog.findLastTerm();
            if (term != null && position < term.termBaseLogPosition) {
                throw refuse("HOST_RESTART_CUT_BELOW_TERM_BASE", at + " term_base_log_position="
                        + term.termBaseLogPosition + " leadership_term_id=" + term.leadershipTermId);
            }
        }
        if (options.peerLogStarts != null) {
            final long[] starts = options.peerLogStarts.read();
            if (starts != null && starts.length > 0) {
                boolean allAbove = true;
                final StringBuilder list = new StringBuilder();
                for (final long s : starts) {
                    allAbove &= s > position;
                    list.append(list.length() == 0 ? "" : ",").append(s);
                }
                if (allAbove) {
                    throw refuse("HOST_RESTART_CUT_BELOW_PEER_LOG_START", at + " peer_log_starts=" + list);
                }
            }
        }
    }

    /**
     * The member's log recording must reach what its recording log proves was recorded: the last term base and the
     * newest snapshot; a cleanly stopped one also its own {@code stop} (-1: none).
     */
    private void checkLogOnDisk(final ArchiveCatalogFile.Descriptor d, final String kind, final long end,
                                final long stop) {
        if (d.recordingId() != lastTermRecordingId()) {
            return;
        }
        final long recorded = recordedLogPosition(d);
        if (end < Math.max(recorded, stop)) {
            throw refuse("LOG_DATA_MISSING", "recording=" + d.recordingId() + " kind=" + kind + " end_position=" + end
                    + " recorded_position=" + recorded + (stop >= 0 ? " stop_position=" + stop : "")
                    + " host_restart=" + (report.hostRestart ? 1 : 0));
        }
    }

    /** The recording the member's recording log names as its log, or -1 (no term yet, or no member). */
    private long lastTermRecordingId() {
        if (!role.member() || options.clusterDir == null
                || !new File(options.clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            return -1;
        }
        try (RecordingLog recordingLog = new RecordingLog(options.clusterDir, false)) {
            return recordingLog.findLastTermRecordingId();
        }
    }

    /**
     * A cleanly stopped log recording is not repaired, but its data must still be there, after a host restart at
     * level 0 too: the consensus module extends the log at its stop position, above whatever is missing.
     */
    private void checkStoppedLog() throws IOException {
        final long id = lastTermRecordingId();
        final ArchiveCatalogFile.Descriptor d = id < 0 ? null : catalog.byId(id);
        if (d == null || !d.valid() || d.active()) {
            return;
        }
        final NavigableMap<Long, File> segs = segmentsOf(d);
        long end = d.startPosition();
        if (!segs.isEmpty()) {
            final long base = segs.lastKey();
            final File file = segs.lastEntry().getValue();
            end = Math.max(end, base);
            if (file.length() == d.segmentFileLength()) {
                try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(file)) {
                    end = Math.max(end, base + ArchiveSegmentScan.walk(m, d, base,
                            ArchiveSegmentScan.startOffset(d, base), m.length).end);
                }
            }
        }
        checkLogOnDisk(d, kindOf(d), Math.min(end, d.stopPosition()), d.stopPosition());
    }

    /**
     * An interrupted cut whose files already end at its position: nothing is missing beyond what that cut took (and
     * flagged), so the plan only writes its stop position and its completion.
     */
    private void finishOpenCut(final Plan p) {
        final OpenCut cut = openCuts.get(p.d.recordingId());
        if (cut == null || p.cut || p.eraseFrom >= 0 || p.endPosition != cut.position()) {
            return;
        }
        p.finishesCut = cut;
        p.noSegments = false;
        p.stop = cut.position();
        p.expectedStop = cut.position();
    }

    /** A cut that was interrupted after its stop position was written: only its completion is missing. */
    private void completeStoppedCuts() throws IOException {
        for (final Map.Entry<Long, OpenCut> e : openCuts.entrySet()) {
            final ArchiveCatalogFile.Descriptor d = catalog.byId(e.getKey());
            if (d != null && d.valid() && !d.active() && d.stopPosition() == e.getValue().position()) {
                final Plan p = newPlan(d);
                p.cls = "STOPPED";
                completePendingIntents(p, "file_state");
            }
        }
    }

    /** A cut whose intent is on record without its completion. */
    private record OpenCut(long position, boolean flag) {
    }

    /**
     * A snapshot recording without a frame that no recording log entry names: the snapshot was never finished, so
     * nothing in it was acknowledged. A replica's retrieved copies never are.
     */
    private boolean unfinishedSnapshot(final Plan p) {
        if (!SNAPSHOT_KINDS.contains(p.kind) || !"EMPTY".equals(p.cls) || p.endPosition != p.d.startPosition()) {
            return false;
        }
        if (!role.member()) {
            return true;
        }
        if (options.clusterDir == null
                || !new File(options.clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            return false; // nothing to ask
        }
        try (RecordingLog recordingLog = new RecordingLog(options.clusterDir, false)) {
            for (final RecordingLog.Entry e : recordingLog.entries()) {
                if (e.type != RecordingLog.ENTRY_TYPE_TERM && e.recordingId == p.d.recordingId()) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean logRecording(final ArchiveCatalogFile.Descriptor d) {
        if (!new File(options.clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            return "log".equals(kindOf(d));
        }
        try (RecordingLog recordingLog = new RecordingLog(options.clusterDir, false)) {
            final long id = recordingLog.findLastTermRecordingId();
            return id >= 0 ? id == d.recordingId() : "log".equals(kindOf(d));
        }
    }

    /**
     * After a host restart: the catalog itself may have lost writes (it is forced only above level 0). A stopped
     * recording whose stop is older than its data on disk (non-zero bytes at or after the stop, or a segment file
     * above the stop's segment) would boot with a stop that hides recorded log: refused, read only.
     */
    private void checkCatalogFresh() throws IOException {
        for (final ArchiveCatalogFile.Descriptor d : catalog.descriptors()) {
            if (!d.valid() || d.stopPosition() == ArchiveCatalogFile.NULL_POSITION) {
                continue;
            }
            final NavigableMap<Long, File> segs = segmentsOf(d);
            if (segs.isEmpty()) {
                continue;
            }
            final long segLen = d.segmentFileLength();
            final long startTermBase = d.startPosition() - (d.startPosition() & (d.termBufferLength() - 1));
            final long stopBase = startTermBase + ((d.stopPosition() - startTermBase) / segLen) * segLen;
            final String at = "recording=" + d.recordingId() + " kind=" + kindOf(d) + " stop=" + d.stopPosition();
            if (segs.lastKey() > stopBase) {
                throw refuse("HOST_RESTART_CATALOG_STALE", at + " segment_file_above_stop="
                        + segs.lastEntry().getValue().getName());
            }
            final File file = segs.get(stopBase);
            if (file == null || file.length() == 0) {
                continue;
            }
            try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(file)) {
                final int from = (int)(d.stopPosition() - stopBase);
                final int nonZero = from < m.length ? m.firstNonZero(from, m.length) : -1;
                if (nonZero >= 0) {
                    throw refuse("HOST_RESTART_CATALOG_STALE", at + " segment=" + file.getName()
                            + " data_after_stop_at=" + (stopBase + nonZero));
                }
            }
        }
    }

    /** After a host restart (member roles): the snapshot set the recovery plan loads, read only, must be whole. */
    private void checkSnapshotSet() throws IOException {
        if (!role.member() || options.clusterDir == null
                || !new File(options.clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            return;
        }
        final List<RecordingLog.Entry> set = new ArrayList<>();
        try (RecordingLog recordingLog = new RecordingLog(options.clusterDir, false)) {
            final RecordingLog.Entry latest = recordingLog.getLatestSnapshot(ConsensusModule.Configuration.SERVICE_ID);
            if (latest == null) {
                return;
            }
            for (final RecordingLog.Entry e : recordingLog.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.logPosition == latest.logPosition
                        && e.leadershipTermId == latest.leadershipTermId) {
                    set.add(e);
                }
            }
        }
        for (final RecordingLog.Entry e : set) {
            final String at = "snapshot_recording=" + e.recordingId + " service=" + e.serviceId + " log_position="
                    + e.logPosition;
            final ArchiveCatalogFile.Descriptor d = catalog.byId(e.recordingId);
            if (d == null || !d.valid()) {
                throw refuse("HOST_RESTART_SNAPSHOT_DAMAGED", at + " not_in_catalog=1");
            }
            final long stop = d.stopPosition() == ArchiveCatalogFile.NULL_POSITION ? Long.MAX_VALUE : d.stopPosition();
            final NavigableMap<Long, File> segs = segmentsOf(d);
            final long segLen = d.segmentFileLength();
            final int termLength = d.termBufferLength();
            long base = d.startPosition() - (d.startPosition() & (termLength - 1));
            for (; base < stop && (stop != Long.MAX_VALUE || segs.containsKey(base)); base += segLen) {
                final File file = segs.get(base);
                if (file == null || file.length() != segLen) {
                    throw refuse("HOST_RESTART_SNAPSHOT_DAMAGED", at + " segment_base=" + base + " missing_or_size="
                            + (file == null ? -1 : file.length()));
                }
                try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(file)) {
                    final int limit = (int)Math.min(segLen, stop - base);
                    final ArchiveSegmentScan.Walk w = ArchiveSegmentScan.walk(m, d, base,
                            ArchiveSegmentScan.startOffset(d, base), limit);
                    if (w.headerMismatch >= 0 || w.firstBadCrc >= 0 || (stop != Long.MAX_VALUE && w.end < limit)) {
                        throw refuse("HOST_RESTART_SNAPSHOT_DAMAGED", at + " segment=" + file.getName()
                                + " walk_end=" + w.end + " limit=" + limit + " first_bad_crc=" + w.firstBadCrc
                                + (w.headerDetail == null ? "" : " " + w.headerDetail));
                    }
                }
            }
        }
    }

    // ------------------------------------------------------------------ execution

    private void execute(final Plan p, final HostState previous) throws IOException {
        final ArchiveCatalogFile.Descriptor d = p.d;
        report.classes.put(d.recordingId(), p.cls);
        final boolean unfinishedSnapshot = unfinishedSnapshot(p);
        if (unfinishedSnapshot && (p.hostLevel0 || p.noSegments)) {
            log.accept(LOG + " archive=" + role.text() + " recording=" + d.recordingId() + " kind=" + p.kind
                    + " holds no frame and no recording log entry names it: an unfinished snapshot, no acknowledged"
                    + " data, not flagged");
        }
        if (p.hostLevel0 && !p.cut && !unfinishedSnapshot && (p.finishesCut == null || !p.finishesCut.flag())
                && !seams.flagOff) {
            // nothing was found to cut, but a lost suffix reads as a clean end: the loss stays possible, so loud
            ArchiveLossAck.raise(dir, "recording=" + d.recordingId() + " kind=" + p.kind + " end_position="
                    + p.endPosition + " boot_id_before=" + previous.bootId + " boot_id_now=" + bootId
                    + " at_epoch_ms=" + options.clock.getAsLong());
            log.accept(HOST_LOG + " FLAGGED archive=" + role.text() + " recording=" + d.recordingId() + " kind="
                    + p.kind + " end_position=" + p.endPosition + ": rejoining after a host restart at sync level 0;"
                    + " a lost suffix of acknowledged log cannot be seen");
        }
        if (p.noSegments && !unfinishedSnapshot && !seams.flagOff) {
            flagNoSegments(p);
        }
        if (p.verified) {
            report.verifications.merge(p.kind, 1L, Long::sum);
            log.accept(HOST_LOG + " VERIFIED archive=" + role.text() + " recording=" + d.recordingId() + " kind="
                    + p.kind + " segments=" + p.verifiedSegments + " bytes=" + p.verifiedBytes + " ms=" + p.verifyMs);
        }
        if (seams.repairOff || !p.acts()) {
            if (p.expectedStop >= 0 && !seams.repairOff) {
                report.expectedStops.put(d.recordingId(), p.expectedStop);
            }
            log.accept(line(p, "none"));
            completePendingIntents(p, "file_state");
            return;
        }
        final String event = bootId + "-" + options.clock.getAsLong() + "-" + d.recordingId();
        // (1) intent and evidence, both durable before the first byte is touched
        final String evidence = writeEvidence(p);
        appendRecord(p, "intent", event, evidence);
        if (p.cut && p.flag && !seams.flagOff) {
            // raised before the first destructive step: a crash from here on cannot lose it
            ArchiveLossAck.raise(dir, cutLine(p.d.recordingId(), p.kind, p.cutPosition, p.previousEnd,
                    p.bytesRemoved, previous.bootId));
        }
        crash(1);
        if (seams.stopBeforeErase && p.stop >= 0) {
            writeStop(p);
        }
        // (2) erase (M1)
        if (p.eraseFrom >= 0) {
            erase(p.segment, p.eraseFrom, d.segmentFileLength(), seams.crashInsideErase
                    ? () -> {
                        throw new SimulatedCrash(2);
                    }
                    : null);
        }
        if (p.deleteSegment != null) {
            Files.deleteIfExists(p.deleteSegment.toPath());
            ArchiveKvFile.syncDirectory(dir.toPath());
        }
        crash(2);
        // (3) later segment files (M3), highest first, then the directory
        if (!p.deleteAbove.isEmpty()) {
            for (final File f : p.deleteAbove) {
                Files.deleteIfExists(f.toPath());
            }
            ArchiveKvFile.syncDirectory(dir.toPath());
        }
        crash(3);
        // (4) the stop position (M2)
        if (p.stop >= 0 && !seams.stopWriteOff && !seams.stopBeforeErase) {
            writeStop(p);
        }
        // (5) read-back
        readBack(p);
        // (6) completion, counters, the loss flag
        appendRecord(p, "done", event, evidence);
        if (p.expectedStop >= 0) {
            report.expectedStops.put(d.recordingId(), p.expectedStop);
        }
        if (p.tailRepair) {
            report.repairs.merge(p.kind, 1L, Long::sum);
        }
        if (p.stop >= 0 && !seams.stopWriteOff) {
            report.stopSets.merge(p.kind, 1L, Long::sum);
        }
        if (p.cut && p.flag) {
            report.cuts.merge(p.kind, 1L, Long::sum);
            report.cutBytes.merge(p.kind, p.bytesRemoved, Long::sum);
            report.cutPositions.put(d.recordingId(), p.cutPosition);
            log.accept(HOST_LOG + " CUT archive=" + role.text() + " recording=" + d.recordingId() + " kind=" + p.kind
                    + " cut_position=" + p.cutPosition + " previous_end=" + p.previousEnd + " bytes_removed="
                    + p.bytesRemoved + " segments_deleted=" + deleted(p).size() + " effective_sync_level=0"
                    + p.extra + " " + evidence);
        }
        final String action = p.cut ? "cut " + p.cutPosition
                : p.eraseFrom >= 0 ? "zeroed " + (p.segmentBase + p.eraseFrom) + "-" + (p.segmentBase + p.eraseFrom
                + p.lastLength) + (p.stop >= 0 ? " stop-set " + p.stop : "")
                : "stop-set " + p.stop;
        log.accept(line(p, action) + (p.tailRepair || p.cut ? p.extra + " " + evidence : ""));
        completePendingIntents(p, "rerun");
    }

    /**
     * An active recording without any segment file. Aeron creates the first segment file before the first frame, so
     * the recording was either stopped in the moment between its catalog entry and that file, or it lost its files:
     * the archive cannot tell which, and the loss stays possible. For a member's log the recording log may still hold
     * a position above the start (the last term base, the newest snapshot), which shows that data is missing.
     */
    private void flagNoSegments(final Plan p) throws IOException {
        final long recorded = recordedLogPosition(p.d);
        final String evidence = recorded > p.endPosition ? " recorded_position=" + recorded : "";
        ArchiveLossAck.raise(dir, "recording=" + p.d.recordingId() + " kind=" + p.kind + " end_position="
                + p.endPosition + " no_segment_file=1" + evidence + " host_restart=" + (report.hostRestart ? 1 : 0)
                + " boot_id_now=" + bootId + " at_epoch_ms=" + options.clock.getAsLong());
        log.accept(LOG + " FLAGGED archive=" + role.text() + " recording=" + p.d.recordingId() + " kind=" + p.kind
                + " end_position=" + p.endPosition + " no_segment_file=1" + evidence + ": "
                + (evidence.isEmpty() ? "it never recorded a frame, or its segment files are lost"
                        : "the recording log holds a higher position, its segment files are lost"));
    }

    /** The highest log position the recording log holds for the member's log recording, or -1. */
    private long recordedLogPosition(final ArchiveCatalogFile.Descriptor d) {
        if (!role.member() || options.clusterDir == null
                || !new File(options.clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists() || !logRecording(d)) {
            return -1;
        }
        try (RecordingLog recordingLog = new RecordingLog(options.clusterDir, false)) {
            final RecordingLog.Entry snapshot = recordingLog.getLatestSnapshot(ConsensusModule.Configuration.SERVICE_ID);
            final RecordingLog.Entry term = recordingLog.findLastTerm();
            return Math.max(snapshot == null ? -1 : snapshot.logPosition, term == null ? -1 : term.termBaseLogPosition);
        }
    }

    private String cutLine(final long recordingId, final String kind, final long cut, final long previousEnd,
                           final long removed, final String bootIdBefore) {
        return "recording=" + recordingId + " kind=" + kind + " cut_position=" + cut + " previous_end=" + previousEnd
                + " bytes_removed=" + removed + " boot_id_before=" + bootIdBefore + " boot_id_now=" + bootId
                + " at_epoch_ms=" + options.clock.getAsLong();
    }

    private void crash(final int step) {
        if (seams.crashAfterStep == step) {
            throw new SimulatedCrash(step);
        }
    }

    private String line(final Plan p, final String action) {
        return LOG + " archive=" + role.text() + " dir=" + dir + " recording=" + p.d.recordingId() + " kind="
                + p.kind + " stream=" + p.d.streamId() + " segment=" + (p.segment == null ? "-" : p.segment.getName())
                + " class=" + p.cls + " last_offset=" + p.lastOffset + " last_length=" + p.lastLength + " stop="
                + (p.expectedStop >= 0 ? p.expectedStop : -1) + " action=" + action;
    }

    /**
     * M1: zero {@code [from, segmentLength)} in place, then force. The bytes read the same as after Aeron's own erase
     * (truncate, then one byte at the end), but the file never changes size, so a crash in the middle leaves a file
     * of full length that the next boot erases again.
     */
    static void erase(final File segment, final int from, final int segmentLength, final Runnable midway)
            throws IOException {
        final ByteBuffer zeros = ByteBuffer.allocateDirect(1 << 20);
        try (FileChannel channel = FileChannel.open(segment.toPath(), StandardOpenOption.READ,
                StandardOpenOption.WRITE)) {
            final long half = from + (segmentLength - (long)from) / 2;
            zeroRange(channel, zeros, from, half);
            if (midway != null) {
                channel.force(true);
                midway.run();
            }
            zeroRange(channel, zeros, half, segmentLength);
            channel.force(true);
        } finally {
            org.agrona.BufferUtil.free(zeros);
        }
    }

    private static void zeroRange(final FileChannel channel, final ByteBuffer zeros, final long from, final long to)
            throws IOException {
        for (long at = from; at < to; ) {
            zeros.clear().limit((int)Math.min(zeros.capacity(), to - at));
            while (zeros.hasRemaining()) {
                at += channel.write(zeros, at);
            }
        }
    }

    private void writeStop(final Plan p) throws IOException {
        ArchiveCatalogFile.writeStop(dir, p.d, p.stop, options.clock.getAsLong());
    }

    private void readBack(final Plan p) throws IOException {
        final String at = "recording=" + p.d.recordingId() + " kind=" + p.kind;
        if (p.stop >= 0 && !seams.stopWriteOff) {
            final ArchiveCatalogFile.Descriptor now = ArchiveCatalogFile.read(dir).byId(p.d.recordingId());
            if (now == null || now.stopPosition() != p.stop) {
                throw refuse("REPAIR_READBACK", at + " stop_written=" + p.stop + " stop_read="
                        + (now == null ? "absent" : now.stopPosition()));
            }
            if (now.checksum() != ArchiveCatalogFile.computeChecksum(dir, now)) {
                throw refuse("REPAIR_READBACK", at + " descriptor_checksum_mismatch=1");
            }
        }
        if (p.eraseFrom >= 0) {
            try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(p.segment)) {
                if (m.length != p.d.segmentFileLength() || !m.zero(p.eraseFrom, m.length)) {
                    throw refuse("REPAIR_READBACK", at + " segment=" + p.segment.getName() + " erased_from="
                            + p.eraseFrom + " length=" + m.length + " first_non_zero="
                            + m.firstNonZero(p.eraseFrom, m.length));
                }
            }
        }
        for (final File f : deleted(p)) {
            if (f.exists()) {
                throw refuse("REPAIR_READBACK", at + " still_present=" + f.getName());
            }
        }
    }

    // ------------------------------------------------------------------ boot record and evidence

    private void appendRecord(final Plan p, final String phase, final String event, final String evidence)
            throws IOException {
        final StringBuilder sb = new StringBuilder();
        sb.append("ts_ms=").append(options.clock.getAsLong())
                .append(" boot_id=").append(bootId)
                .append(" build=").append(buildText())
                .append(" aeron=").append(BuildInfo.sanitize(aeron))
                .append(" role=").append(role.text())
                .append(" recording=").append(p.d.recordingId())
                .append(" kind=").append(p.kind)
                .append(" segment=").append(p.segment == null ? "-" : p.segment.getName())
                .append(" class=").append(p.cls)
                .append(" phase=").append(phase)
                .append(" event=").append(event);
        if (p.tailRepair || p.cut) {
            sb.append(p.extra.replace('\n', ' '));
        }
        if (p.cut) {
            sb.append(" flag=").append(p.flag && !seams.flagOff ? 1 : 0)
                    .append(" previous_end=").append(p.previousEnd)
                    .append(" host_restart=").append(report.hostRestart ? 1 : 0)
                    .append(" effective_sync_level=").append(report.effectiveLevel)
                    .append(" cut_position=").append(p.cutPosition)
                    .append(" bytes_removed=").append(p.bytesRemoved)
                    .append(" segments_deleted=").append(names(deleted(p)));
        }
        if (p.stop >= 0) {
            sb.append(" stop=").append(p.stop);
        }
        sb.append(' ').append(evidence).append('\n');
        ArchiveKvFile.appendDurable(dir.toPath().resolve(BOOT_RECORD), sb.toString());
    }

    private static List<File> deleted(final Plan p) {
        final List<File> all = new ArrayList<>(p.deleteAbove);
        if (p.deleteSegment != null) {
            all.add(p.deleteSegment);
        }
        return all;
    }

    private static String names(final List<File> files) {
        if (files.isEmpty()) {
            return "-";
        }
        final StringBuilder sb = new StringBuilder();
        for (final File f : files) {
            sb.append(sb.length() == 0 ? "" : ",").append(f.getName());
        }
        return sb.toString();
    }

    private void readPendingIntents() throws IOException {
        final Path file = dir.toPath().resolve(BOOT_RECORD);
        if (!Files.exists(file)) {
            return;
        }
        final Map<String, String> open = new LinkedHashMap<>();
        for (final String line : Files.readAllLines(file, StandardCharsets.US_ASCII)) {
            final String event = token(line, "event");
            final String phase = token(line, "phase");
            final String recording = token(line, "recording");
            if (event == null || phase == null || recording == null) {
                continue;
            }
            if (phase.equals("intent")) {
                open.put(event, line);
            } else if (phase.equals("done")) {
                open.remove(event);
            }
        }
        for (final Map.Entry<String, String> e : open.entrySet()) {
            final String line = e.getValue();
            final long recording = Long.parseLong(token(line, "recording"));
            pendingIntents.computeIfAbsent(recording, k -> new ArrayList<>()).add(e.getKey());
            // a host-restart cut that crashed before its completion: whatever the files show now, the loss stays
            // flagged at the position the cut chose (raise ignores a cut it already holds)
            final String cut = token(line, "cut_position");
            if (cut != null) {
                openCuts.put(recording, new OpenCut(Long.parseLong(cut), "1".equals(token(line, "flag"))));
            }
            if ("1".equals(token(line, "flag")) && cut != null) {
                if (!seams.flagOff) {
                    ArchiveLossAck.raise(dir, "recording=" + recording + " kind=" + token(line, "kind")
                            + " cut_position=" + cut + " previous_end=" + token(line, "previous_end")
                            + " bytes_removed=" + token(line, "bytes_removed") + " boot_id_now=" + token(line, "boot_id")
                            + " completed_by=file_state at_epoch_ms=" + options.clock.getAsLong());
                }
                report.cutPositions.put(recording, Long.parseLong(cut));
            }
        }
    }

    private void completePendingIntents(final Plan p, final String how) throws IOException {
        final List<String> events = pendingIntents.remove(p.d.recordingId());
        if (events == null) {
            return;
        }
        for (final String event : events) {
            log.accept(LOG + " archive=" + role.text() + " recording=" + p.d.recordingId() + " intent " + event
                    + " without completion: completed by file state (" + how + ")");
            ArchiveKvFile.appendDurable(dir.toPath().resolve(BOOT_RECORD), "ts_ms=" + options.clock.getAsLong()
                    + " boot_id=" + bootId + " role=" + role.text() + " recording=" + p.d.recordingId()
                    + " class=" + p.cls + " phase=done event=" + event + " completed_by=" + how + "\n");
        }
    }

    static String token(final String line, final String key) {
        final String k = key + "=";
        for (final String t : line.split(" ")) {
            if (t.startsWith(k)) {
                return t.substring(k.length());
            }
        }
        return null;
    }

    /**
     * Keep the removed bytes under {@value #EVIDENCE_DIR}, bounded by the profile's evidence bound (the size of the
     * directory). The SHA-256 of ALL removed bytes is always recorded; at the bound the evidence is cut short or
     * omitted, the repair still runs, and nothing is ever deleted.
     */
    private String writeEvidence(final Plan p) throws IOException {
        if (p.evidence.isEmpty()) {
            return "evidence=none";
        }
        final Path evidenceDir = dir.toPath().resolve(EVIDENCE_DIR);
        Files.createDirectories(evidenceDir);
        long used = 0;
        try (var files = Files.list(evidenceDir)) {
            for (final Path f : (Iterable<Path>)files::iterator) {
                used += Files.size(f);
            }
        }
        final long room = Math.max(0, durability.evidenceMaxBytes() - used);
        final Range first = p.evidence.get(0);
        String name = p.d.recordingId() + "-" + p.segmentBase + "-" + first.from() + ".bin";
        for (int n = 1; Files.exists(evidenceDir.resolve(name)); n++) {
            name = p.d.recordingId() + "-" + p.segmentBase + "-" + first.from() + "-r" + n + ".bin";
        }
        final MessageDigest sha;
        try {
            sha = MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        long total = 0;
        long kept = 0;
        final Path out = evidenceDir.resolve(name);
        FileChannel channel = null;
        try {
            if (room > 0) {
                channel = FileChannel.open(out, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            }
            for (final Range r : p.evidence) {
                try (ArchiveSegmentScan.Mapped m = new ArchiveSegmentScan.Mapped(r.file())) {
                    final byte[] chunk = new byte[64 * 1024];
                    for (int at = r.from(); at < r.to(); at += chunk.length) {
                        final int n = Math.min(chunk.length, r.to() - at);
                        m.buffer.getBytes(at, chunk, 0, n);
                        sha.update(chunk, 0, n);
                        total += n;
                        if (channel != null && kept < room) {
                            final int keep = (int)Math.min(n, room - kept);
                            ArchiveKvFile.writeFully(channel, ByteBuffer.wrap(chunk, 0, keep), kept);
                            kept += keep;
                        }
                    }
                }
            }
            if (channel != null) {
                channel.force(true);
            }
        } finally {
            if (channel != null) {
                channel.close();
            }
        }
        ArchiveKvFile.syncDirectory(evidenceDir);
        final StringBuilder ranges = new StringBuilder();
        for (final Range r : p.evidence) {
            ranges.append(ranges.length() == 0 ? "" : ",").append(r.file().getName()).append(':').append(r.from())
                    .append('-').append(r.to());
        }
        final String digest = hexOf(sha.digest());
        final String state = kept == total ? "evidence=" + out.getFileName()
                : kept == 0 ? "evidence=omitted evidence_bound=" + durability.evidenceMaxBytes()
                : "evidence=truncated kept=" + kept + " of=" + total
                + " evidence_file=" + out.getFileName();
        return state + " evidence_sha256=" + digest + " removed_bytes=" + total + " removed_ranges=" + ranges;
    }

    private static String hexOf(final byte[] bytes) {
        final StringBuilder hex = new StringBuilder(bytes.length * 2);
        for (final byte b : bytes) {
            hex.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
        }
        return hex.toString();
    }

    private static String hex(final int v) {
        return String.format("%08x", v);
    }
}
