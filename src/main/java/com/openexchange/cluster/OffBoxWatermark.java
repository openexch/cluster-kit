// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The off-box watermark: "this cluster's log is durably stored off every host of the cluster below position X".
 *
 * <p>The fact is about storage outside the cluster and it bounds a node-local delete, so it is not carried in the
 * replicated log. It lives in one small file per member, {@code <clusterDir>/retention/offbox-watermark}, written by
 * a command run on the member's host ({@link OffBoxWatermarkTool}). The log pruner reads the file on every pass and
 * does not purge past it when {@link #MODE_ENV} is {@code required}, up to the limit below.</p>
 *
 * <p>A purge cannot be undone, so every doubtful input holds the log: a lost file, an unreadable file, a file of
 * another cluster, a position above this member's commit position. Nothing is remembered between two evaluations;
 * the answer is always worked out from the file and the commit position as they are now.</p>
 *
 * <h2>The limit of the hold</h2>
 *
 * <p>A copy that is away must cost history off the hosts, never a disk or an engine. So the hold keeps at most
 * {@link #MAX_HOLD_BYTES_ENV} bytes of log behind this member's commit position, whatever the state of the file:
 * the bound the purge takes is the greater of the floor below and {@code commit position - limit}
 * ({@link Evaluation#appliedFloor()}). The limit only ends <em>this</em> hold. The purge still takes the lowest of all
 * its bounds, so this node's own snapshot, the shadow floor and the retention floor hold beyond it, and so do a
 * journal's readers. Log purged past the floor is a gap in the off-box copy: it is recorded before it is purged
 * ({@link OffBoxGaps}), counted, and said. The hold is whole again as soon as the off-box position is past the gap.</p>
 *
 * <p>The limit is counted from the commit position. While that cannot be read there is no limit: the consensus module
 * is not up then, and the log does not grow.</p>
 *
 * <h2>The evaluation</h2>
 *
 * <table>
 *   <caption>State and floor by mode and file</caption>
 *   <tr><th>Mode</th><th>File and identity</th><th>State</th><th>Floor</th></tr>
 *   <tr><td>off</td><td>absent</td><td>OFF</td><td>no constraint</td></tr>
 *   <tr><td>off</td><td>present (it appeared after the start)</td><td>IGNORED</td><td>no constraint</td></tr>
 *   <tr><td>required, report</td><td>absent</td><td>ABSENT</td><td>0: hold everything</td></tr>
 *   <tr><td>required, report</td><td>invalid</td><td>INVALID</td><td>0</td></tr>
 *   <tr><td>required, report</td><td>this member has no recorded genesis id yet</td><td>UNBOUND</td><td>0</td></tr>
 *   <tr><td>required, report</td><td>engine, cluster id or genesis id differs</td><td>FOREIGN</td><td>0</td></tr>
 *   <tr><td>required, report</td><td>position above this member's commit position, or that position cannot be
 *       read</td><td>AHEAD</td><td>0</td></tr>
 *   <tr><td>required, report</td><td>valid</td><td>VALID</td><td>the greater of the durable position and the
 *       operator's release</td></tr>
 * </table>
 *
 * <p>{@code report} works out the same floor and does not apply it. Under {@code off}, a file that is present when
 * the member starts refuses the start ({@link #checkBoot}): an explicit absence is the only way to "no constraint".</p>
 *
 * <h2>The file</h2>
 *
 * <p>Text, one {@code key=value} per line, LF line ends, the keys in this order:</p>
 * <pre>
 * format=offbox-watermark/1
 * engine=core
 * cluster_id=0
 * genesis_id=17
 * log_position_bytes=1048576
 * released_up_to_bytes=-1
 * release_reason=
 * seq=3
 * written_at_epoch_ms=1764000000000
 * source=archiver
 * sha256=...
 * </pre>
 *
 * <p>{@code log_position_bytes} is in bytes of the cluster log, the unit of the snapshot positions in
 * {@code recording.log}. {@code sha256} covers every byte above its own line. An unknown key, a missing key, a key
 * out of order, a number out of range, a CR, or a digest that does not match makes the file invalid.</p>
 */
public final class OffBoxWatermark {

    /** {@code off}, {@code report} or {@code required}: required on a member. */
    public static final String MODE_ENV = "RETENTION_OFFBOX";
    public static final String MODE_PROP = "retention.offbox";
    /** Held bytes above which a CRITICAL line is printed on every pass. An alarm threshold, not a limit. */
    public static final String ALARM_BYTES_ENV = "RETENTION_OFFBOX_ALARM_BYTES";
    public static final String ALARM_BYTES_PROP = "retention.offbox.alarm.bytes";
    public static final long MIN_ALARM_BYTES = 1L << 20;
    public static final long MAX_ALARM_BYTES = 1L << 40;
    /** File age above which a CRITICAL line is printed on every pass. It does not change the floor. */
    public static final String STALE_MS_ENV = "RETENTION_OFFBOX_STALE_MS";
    public static final String STALE_MS_PROP = "retention.offbox.stale.ms";
    public static final long MIN_STALE_MS = 1_000;
    public static final long MAX_STALE_MS = 604_800_000;

    /**
     * The most log, in bytes behind the commit position, that is held for the off-box copy. Required under
     * {@code required}; under {@code off} and {@code report} it may be left out, and is checked when it is given.
     */
    public static final String MAX_HOLD_BYTES_ENV = "RETENTION_OFFBOX_MAX_HOLD_BYTES";
    public static final String MAX_HOLD_BYTES_PROP = "retention.offbox.max.hold.bytes";
    /** The shortest segment an archive can have; {@link #checkBoot} refuses a limit below the member's own segment. */
    public static final long MIN_MAX_HOLD_BYTES = 1L << 16;
    public static final long MAX_MAX_HOLD_BYTES = 1L << 40;
    /** No limit was given ({@code off} and {@code report} only). */
    public static final long NO_MAX_HOLD = -1;
    /**
     * How far past the limit the log may reach before it is an alarm, in segments: the one a purge cannot cut, and what
     * is recorded between two passes.
     */
    static final int OVER_LIMIT_SEGMENTS = 4;
    /** A line about a gap that stays open, or about a hold that stays long, is repeated this often. */
    static final long REPEAT_MS = 3_600_000;

    public static final String DIRECTORY = "retention";
    /** Beside it: the mode this member last ran with. */
    static final String MODE_FILE_NAME = "offbox-last-mode";
    public static final String FILE_NAME = "offbox-watermark";
    public static final String FORMAT = "offbox-watermark/1";
    public static final String ENGINE_CORE = "core";
    public static final String ENGINE_MATCH = "match";
    /** The floor that bounds nothing. */
    public static final long NO_CONSTRAINT = Long.MAX_VALUE;
    /** {@code released_up_to_bytes} when no release is in force. */
    public static final long NO_RELEASE = -1;
    static final int MAX_SOURCE_LENGTH = 64;
    static final int MAX_REASON_LENGTH = 200;
    /** A valid file is a few hundred bytes; anything much larger is not this file. */
    private static final int MAX_FILE_BYTES = 4096;

    private static final String[] KEYS = {
        "format", "engine", "cluster_id", "genesis_id", "log_position_bytes", "released_up_to_bytes",
        "release_reason", "seq", "written_at_epoch_ms", "source", "sha256"
    };

    /** What the pruner does with the watermark. The code is the value of the mode gauge. */
    public enum Mode {
        OFF(0, "off"), REPORT(1, "report"), REQUIRED(2, "required");

        private final int code;
        private final String text;

        Mode(final int code, final String text) {
            this.code = code;
            this.text = text;
        }

        public int code() {
            return code;
        }

        public String text() {
            return text;
        }
    }

    /** What one evaluation found. The code is the value of the state gauge. */
    public enum State {
        VALID(0), ABSENT(1), INVALID(2), UNBOUND(3), FOREIGN(4), AHEAD(5), IGNORED(6), OFF(7);

        private final int code;

        State(final int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    /** The content of a valid file. */
    public static final class Record {
        public final String engine;
        public final int clusterId;
        public final long genesisId;
        public final long logPositionBytes;
        public final long releasedUpToBytes;
        public final String releaseReason;
        public final long seq;
        public final long writtenAtEpochMs;
        public final String source;

        public Record(final String engine, final int clusterId, final long genesisId, final long logPositionBytes,
                      final long releasedUpToBytes, final String releaseReason, final long seq,
                      final long writtenAtEpochMs, final String source) {
            this.engine = engine;
            this.clusterId = clusterId;
            this.genesisId = genesisId;
            this.logPositionBytes = logPositionBytes;
            this.releasedUpToBytes = releasedUpToBytes;
            this.releaseReason = releaseReason;
            this.seq = seq;
            this.writtenAtEpochMs = writtenAtEpochMs;
            this.source = source;
        }

        /** The position this member may purge up to: the durable position, or the operator's release above it. */
        public long floor() {
            return Math.max(logPositionBytes, releasedUpToBytes);
        }

        /** Why this content cannot be written, or null. The same rules a reader applies. */
        public String refusal() {
            if (!ENGINE_CORE.equals(engine) && !ENGINE_MATCH.equals(engine)) {
                return "engine must be core or match, got '" + engine + "'";
            }
            if (clusterId < 0) {
                return "cluster_id must be 0 or above, got " + clusterId;
            }
            if (genesisId <= 0) {
                return "genesis_id must be above 0, got " + genesisId;
            }
            if (logPositionBytes < 0) {
                return "log_position_bytes must be 0 or above, got " + logPositionBytes;
            }
            if (releasedUpToBytes < NO_RELEASE) {
                return "released_up_to_bytes must be -1 or a position, got " + releasedUpToBytes;
            }
            if (releaseReason == null || releaseReason.length() > MAX_REASON_LENGTH
                || !printable(releaseReason, true)) {
                return "release_reason must be at most " + MAX_REASON_LENGTH + " printable ASCII characters";
            }
            if ((releasedUpToBytes == NO_RELEASE) != releaseReason.isEmpty()) {
                return "release_reason must be given with a release and only with one";
            }
            if (seq < 1) {
                return "seq must be 1 or above, got " + seq;
            }
            if (writtenAtEpochMs < 0) {
                return "written_at_epoch_ms must be 0 or above, got " + writtenAtEpochMs;
            }
            if (source == null || source.isEmpty() || source.length() > MAX_SOURCE_LENGTH
                || !printable(source, false)) {
                return "source must be 1.." + MAX_SOURCE_LENGTH + " printable ASCII characters without a space";
            }
            return null;
        }

        /** The file's bytes, digest line included. */
        public byte[] encode() {
            final String body = "format=" + FORMAT + "\n"
                + "engine=" + engine + "\n"
                + "cluster_id=" + clusterId + "\n"
                + "genesis_id=" + genesisId + "\n"
                + "log_position_bytes=" + logPositionBytes + "\n"
                + "released_up_to_bytes=" + releasedUpToBytes + "\n"
                + "release_reason=" + releaseReason + "\n"
                + "seq=" + seq + "\n"
                + "written_at_epoch_ms=" + writtenAtEpochMs + "\n"
                + "source=" + source + "\n";
            final byte[] covered = body.getBytes(StandardCharsets.US_ASCII);
            return (body + "sha256=" + sha256Hex(covered, covered.length) + "\n").getBytes(StandardCharsets.US_ASCII);
        }

        @Override
        public String toString() {
            return "engine=" + engine + " cluster_id=" + clusterId + " genesis_id=" + genesisId
                + " log_position_bytes=" + logPositionBytes + " released_up_to_bytes=" + releasedUpToBytes
                + " seq=" + seq + " written_at_epoch_ms=" + writtenAtEpochMs + " source=" + source;
        }
    }

    /** One read of the file: absent, invalid (with the reason), or a record. */
    public static final class Read {
        public final Record record;
        public final String invalid;

        private Read(final Record record, final String invalid) {
            this.record = record;
            this.invalid = invalid;
        }

        public boolean absent() {
            return record == null && invalid == null;
        }

        public boolean valid() {
            return record != null;
        }
    }

    /** The answer of one evaluation. */
    public static final class Evaluation {
        public final Mode mode;
        public final State state;
        /** The floor of the table: 0 holds everything, {@link #NO_CONSTRAINT} under {@code off}. */
        public final long floor;
        /** The record read, when the file parsed (also for FOREIGN and AHEAD); else null. */
        public final Record record;
        /** Why the state is not VALID, in words; null when it is VALID or OFF. */
        public final String detail;
        /** The hold ends here whatever the file says: the commit position less the limit; 0 while it is not reached. */
        public final long limitFloor;
        /** This member's commit position, below 0 when it could not be read. */
        public final long commitPosition;

        Evaluation(final Mode mode, final State state, final long floor, final Record record, final String detail,
                   final long limitFloor, final long commitPosition) {
            this.mode = mode;
            this.state = state;
            this.floor = floor;
            this.record = record;
            this.detail = detail;
            this.limitFloor = limitFloor;
            this.commitPosition = commitPosition;
        }

        /** Where the hold ends: the floor of the table, or the limit of the hold when that is higher. */
        public long boundedFloor() {
            return Math.max(floor, limitFloor);
        }

        /**
         * The bound the purge takes: {@link #boundedFloor()} under {@code required}, nothing under {@code off} and
         * {@code report}.
         */
        public long appliedFloor() {
            return mode == Mode.REQUIRED ? boundedFloor() : NO_CONSTRAINT;
        }

        /** Whether the hold has reached its limit: log above the floor of the table is no longer held for the copy. */
        public boolean limited() {
            return mode == Mode.REQUIRED && limitFloor > floor;
        }

        /** Under {@code required} every state but VALID is a hold the operator must see. */
        public boolean holdsAsError() {
            return mode == Mode.REQUIRED && state != State.VALID;
        }

        @Override
        public String toString() {
            return "mode=" + mode.text() + " state=" + state + " floor=" + describe(floor)
                + (limited() ? " limit=" + limitFloor : "")
                + (detail == null ? "" : " (" + detail + ")");
        }
    }

    // Test seams, the negative controls of the three rules that keep a doubtful file from releasing log.
    static volatile boolean skipDigestForTest;
    static volatile boolean absentIsNoConstraintForTest;
    static volatile boolean aheadCheckOffForTest;
    /** The limit's negative control: the hold has no end. */
    static volatile boolean limitOffForTest;

    private final File clusterDir;
    private final String engine;
    private final int clusterId;
    private final LongSupplier genesisId;
    private final Mode mode;
    private final long alarmBytes;
    private final long staleMs;
    private final long maxHoldBytes;

    private volatile State lastState;
    private volatile long lastPositionBytes = -1;
    private volatile long lastReleasedBytes = NO_RELEASE;
    private volatile long lastAgeMs = -1;
    private volatile long lastHeldBytes;
    private volatile long lastBehindBytes = -1;
    private volatile long lastLogBytes = -1;
    /** The age of the pruner's last wake, asked when the gauge is read; set by the pruner this is wired into. */
    private volatile LongSupplier wakeAgeMs = () -> -1;
    private long overLimitSaidMs = NEVER;
    private String overLimitSaid;

    // The gaps. Written by the pruner thread only; the list is replaced, never changed.
    private volatile List<OffBoxGaps.Gap> gaps;
    private List<OffBoxGaps.Gap> gapsBeforePurge;
    private String gapsInvalid;
    private volatile boolean gapsUnsaved;
    private long gapsUnsavedSaidMs = NEVER;
    private long gapSaidMs = NEVER;
    private long behindSaidMs = NEVER;
    private static final long NEVER = Long.MIN_VALUE;

    /**
     * The watermark of this member, with the mode and the alarm thresholds read from the settings (environment
     * first, then the system property, then the default).
     *
     * @param clusterDir the member's cluster directory, the one holding {@code recording.log}
     * @param engine     {@link #ENGINE_CORE} or {@link #ENGINE_MATCH}
     * @param clusterId  this member's cluster id
     * @param genesisId  the genesis id this member has recorded, 0 while it has none
     * @throws IllegalArgumentException naming a malformed or out-of-range setting
     */
    public OffBoxWatermark(final File clusterDir, final String engine, final int clusterId,
                           final LongSupplier genesisId) {
        this(clusterDir, engine, clusterId, genesisId, modeSetting(), alarmBytesSetting(), staleMsSetting(),
            maxHoldBytesSetting(modeSetting()));
    }

    /**
     * As above with the settings given (tests; a host that parses the settings itself).
     *
     * @param maxHoldBytes the limit of the hold; {@link #NO_MAX_HOLD} only under {@code off} and {@code report}
     */
    public OffBoxWatermark(final File clusterDir, final String engine, final int clusterId,
                           final LongSupplier genesisId, final Mode mode, final long alarmBytes,
                           final long staleMs, final long maxHoldBytes) {
        if (!ENGINE_CORE.equals(engine) && !ENGINE_MATCH.equals(engine)) {
            throw new IllegalArgumentException("engine must be core or match, got '" + engine + "'");
        }
        this.clusterDir = java.util.Objects.requireNonNull(clusterDir, "clusterDir");
        this.engine = engine;
        this.clusterId = clusterId;
        this.genesisId = java.util.Objects.requireNonNull(genesisId, "genesisId");
        this.mode = java.util.Objects.requireNonNull(mode, "mode");
        this.alarmBytes = alarmBytes;
        this.staleMs = staleMs;
        this.maxHoldBytes = requireMaxHold(mode, maxHoldBytes);
        this.lastState = mode == Mode.OFF ? State.OFF : State.ABSENT;
        final OffBoxGaps.Read recorded = OffBoxGaps.read(clusterDir);
        this.gaps = List.copyOf(recorded.gaps());
        this.gapsInvalid = recorded.invalid();
        this.gapsUnsaved = gapsInvalid != null; // said, set aside and started again on the first wake
    }

    /** {@code maxHoldBytes}, refused when {@code required} has none: a hold without an end is not a mode. */
    public static long requireMaxHold(final Mode mode, final long maxHoldBytes) {
        if (maxHoldBytes < MIN_MAX_HOLD_BYTES && (mode == Mode.REQUIRED || maxHoldBytes != NO_MAX_HOLD)) {
            throw new IllegalArgumentException("the limit of the off-box hold must be at least " + MIN_MAX_HOLD_BYTES
                + " bytes, got " + maxHoldBytes);
        }
        return maxHoldBytes;
    }

    // ------------------------------------------------------------------ settings

    /**
     * Parse and range check the four settings without wiring anything, so a bad value refuses the start.
     *
     * @throws IllegalArgumentException naming the setting and its values or range
     */
    public static void checkSettings() {
        final Mode mode = modeSetting();
        alarmBytesSetting();
        staleMsSetting();
        maxHoldBytesSetting(mode);
    }

    /**
     * The boot check that needs the cluster directory and the archive's settings: {@code off} with a watermark file
     * present refuses the start, and so does a limit of the hold below one log segment. An explicit absence is the only
     * way to "no constraint"; a setting that was lost must not become one.
     *
     * @param logSegmentBytes the segment file length of the archive that records the cluster log
     * @throws IllegalArgumentException with the refusal line
     */
    public static void checkBoot(final File clusterDir, final long logSegmentBytes) {
        checkSettings();
        final Mode mode = modeSetting();
        final String refusal = offWithFileRefusal(mode, clusterDir);
        if (refusal != null) {
            throw new IllegalArgumentException(refusal);
        }
        final String tooShort = maxHoldRefusal(maxHoldBytesSetting(mode), logSegmentBytes);
        if (tooShort != null) {
            throw new IllegalArgumentException(tooShort);
        }
    }

    /** The refusal line for a limit below one log segment, the least a purge removes; or null. */
    static String maxHoldRefusal(final long maxHoldBytes, final long logSegmentBytes) {
        if (logSegmentBytes <= 0) {
            return "the log's segment length must be above 0, got " + logSegmentBytes;
        }
        return maxHoldBytes == NO_MAX_HOLD || maxHoldBytes >= logSegmentBytes ? null
            : MAX_HOLD_BYTES_ENV + " " + maxHoldBytes + " is below one log segment (" + logSegmentBytes + " bytes)";
    }

    /** The refusal line for {@code off} with a file present, or null. */
    static String offWithFileRefusal(final Mode mode, final File clusterDir) {
        final Path file = file(clusterDir);
        if (mode == Mode.OFF && Files.exists(file)) {
            return MODE_ENV + "=off but " + file + " exists: set " + MODE_ENV + "=required, or remove the file with"
                + " OffBoxWatermarkTool clear";
        }
        return null;
    }

    public static Mode modeSetting() {
        return parseMode(System.getenv(MODE_ENV), System.getProperty(MODE_PROP));
    }

    static Mode parseMode(final String envValue, final String propValue) {
        final String raw = envValue != null && !envValue.isEmpty() ? envValue
            : propValue != null && !propValue.isEmpty() ? propValue : null;
        if (raw == null) {
            throw new IllegalArgumentException(MODE_ENV + " (or -D" + MODE_PROP + ") is required: off, report or"
                    + " required");
        }
        for (final Mode m : Mode.values()) {
            if (m.text.equals(raw.trim())) {
                return m;
            }
        }
        throw new IllegalArgumentException(MODE_ENV + " must be off, report or required, got '" + raw + "'");
    }

    static long alarmBytesSetting() {
        return EngineLifecycle.rangedSetting(ALARM_BYTES_ENV, ALARM_BYTES_PROP,
            MIN_ALARM_BYTES, MAX_ALARM_BYTES);
    }

    static long staleMsSetting() {
        return EngineLifecycle.rangedSetting(STALE_MS_ENV, STALE_MS_PROP, MIN_STALE_MS,
            MAX_STALE_MS);
    }

    /**
     * The limit of the hold: required under {@code required}, else {@link #NO_MAX_HOLD} when it is not set. One that
     * is set is range checked in every mode.
     */
    public static long maxHoldBytesSetting(final Mode mode) {
        return maxHoldBytesSetting(mode, System.getenv(MAX_HOLD_BYTES_ENV), System.getProperty(MAX_HOLD_BYTES_PROP));
    }

    static long maxHoldBytesSetting(final Mode mode, final String envValue, final String propValue) {
        final boolean unset = (envValue == null || envValue.isEmpty()) && (propValue == null || propValue.isEmpty());
        return unset && mode != Mode.REQUIRED ? NO_MAX_HOLD
            : EngineLifecycle.parseRanged(MAX_HOLD_BYTES_ENV, envValue, MAX_HOLD_BYTES_PROP, propValue,
                MIN_MAX_HOLD_BYTES, MAX_MAX_HOLD_BYTES);
    }

    // ------------------------------------------------------------------ the file

    /** Where the file of a member lives. */
    public static Path file(final File clusterDir) {
        return clusterDir.toPath().resolve(DIRECTORY).resolve(FILE_NAME);
    }

    /** Read the member's file. Never throws for a file that is missing or malformed: both are answers. */
    public static Read read(final File clusterDir) {
        final Path file = file(clusterDir);
        final byte[] bytes;
        try {
            if (Files.size(file) > MAX_FILE_BYTES) {
                return new Read(null, "the file is larger than " + MAX_FILE_BYTES + " bytes");
            }
            bytes = Files.readAllBytes(file);
        } catch (final NoSuchFileException absent) {
            return new Read(null, null);
        } catch (final IOException e) {
            // a file that exists and cannot be read is not an absent file
            return new Read(null, "the file could not be read: " + e);
        }
        return parse(bytes);
    }

    /** Parse the bytes of a file. */
    static Read parse(final byte[] bytes) {
        for (final byte b : bytes) {
            if (b == '\r') {
                return new Read(null, "CR in the file: line ends must be LF");
            }
            if (b != '\n' && (b < 0x20 || b > 0x7e)) {
                return new Read(null, "a byte outside printable ASCII");
            }
        }
        if (bytes.length == 0 || bytes[bytes.length - 1] != '\n') {
            return new Read(null, "the file does not end with a line end");
        }
        final String text = new String(bytes, StandardCharsets.US_ASCII);
        final String[] lines = text.substring(0, text.length() - 1).split("\n", -1);
        if (lines.length != KEYS.length) {
            return new Read(null, "expected " + KEYS.length + " lines, found " + lines.length
                + " (a key is missing or unknown)");
        }
        final String[] values = new String[KEYS.length];
        for (int i = 0; i < KEYS.length; i++) {
            final String prefix = KEYS[i] + "=";
            if (!lines[i].startsWith(prefix)) {
                return new Read(null, "line " + (i + 1) + " must be the key " + KEYS[i]
                    + " (unknown key, missing key or wrong order)");
            }
            values[i] = lines[i].substring(prefix.length());
        }
        if (!FORMAT.equals(values[0])) {
            return new Read(null, "format must be " + FORMAT + ", got '" + values[0] + "'");
        }
        final int coveredLength = text.lastIndexOf("sha256=");
        final String expected = sha256Hex(bytes, coveredLength);
        if (!skipDigestForTest && !expected.equals(values[10])) {
            return new Read(null, "sha256 does not match the content");
        }
        final Record record;
        try {
            record = new Record(values[1], Math.toIntExact(number("cluster_id", values[2])),
                number("genesis_id", values[3]), number("log_position_bytes", values[4]),
                number("released_up_to_bytes", values[5]), values[6], number("seq", values[7]),
                number("written_at_epoch_ms", values[8]), values[9]);
        } catch (final ArithmeticException | IllegalArgumentException e) {
            return new Read(null, e.getMessage());
        }
        final String refusal = record.refusal();
        return refusal != null ? new Read(null, refusal) : new Read(record, null);
    }

    /** A number in its one canonical spelling: no sign but a leading minus, no leading zeros, no spaces. */
    private static long number(final String key, final String raw) {
        final long value;
        try {
            value = Long.parseLong(raw);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(key + " is not a number: '" + raw + "'");
        }
        if (!String.valueOf(value).equals(raw)) {
            throw new IllegalArgumentException(key + " is not written canonically: '" + raw + "'");
        }
        return value;
    }

    private static boolean printable(final String s, final boolean spaceAllowed) {
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            if (c > 0x7e || c < 0x20 || (c == ' ' && !spaceAllowed)) {
                return false;
            }
        }
        return true;
    }

    static String sha256Hex(final byte[] bytes, final int length) {
        try {
            final MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(bytes, 0, length);
            final StringBuilder hex = new StringBuilder(64);
            for (final byte b : digest.digest()) {
                hex.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
            }
            return hex.toString();
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Replace the member's file: temp file, fsync, atomic rename, fsync of the directory. A failure before the
     * rename leaves the previous file as it was.
     *
     * @throws IllegalArgumentException when the record breaks a rule of the format
     */
    public static void write(final File clusterDir, final Record record) throws IOException {
        write(clusterDir, record, () -> { });
    }

    /** As above; {@code beforeRename} runs between the fsync of the temp file and the rename (tests: a crash). */
    static void write(final File clusterDir, final Record record, final Runnable beforeRename) throws IOException {
        final String refusal = record.refusal();
        if (refusal != null) {
            throw new IllegalArgumentException(refusal);
        }
        final Path file = file(clusterDir);
        final Path dir = file.getParent();
        Files.createDirectories(dir);
        final Path temp = dir.resolve(FILE_NAME + ".tmp");
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING)) {
            final ByteBuffer bytes = ByteBuffer.wrap(record.encode());
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
        beforeRename.run();
        Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDirectory(dir);
    }

    /** Remove the member's file and make the removal durable. */
    static void delete(final File clusterDir) throws IOException {
        final Path file = file(clusterDir);
        Files.deleteIfExists(file);
        syncDirectory(file.getParent());
    }

    private static void syncDirectory(final Path dir) throws IOException {
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    // ------------------------------------------------------------------ the mode of the run before

    /**
     * Once per process, before the first purge: a member that ran with {@code required} and starts with {@code off}
     * says so. With a watermark file the start is refused ({@link #checkBoot}); a store that was never reached left no
     * file, and the hold would end without a word.
     */
    void noteMode(final Consumer<String> err) {
        final Path file = clusterDir.toPath().resolve(DIRECTORY).resolve(MODE_FILE_NAME);
        try {
            final String before = Files.exists(file) ? Files.readString(file).trim() : null;
            if (mode == Mode.OFF && Mode.REQUIRED.text.equals(before)) {
                err.accept("[OFFBOX] CRITICAL: " + MODE_ENV + " was required when this member last ran and is off now."
                    + " There is no watermark file: the off-box store was never reached, or the file was cleared. The"
                    + " cluster log is purged from now on without a copy outside the cluster");
            }
            if (!mode.text.equals(before)) {
                Files.createDirectories(file.getParent());
                Files.writeString(file, mode.text + "\n");
                syncDirectory(file.getParent());
            }
        } catch (final IOException unreadable) {
            err.accept("[OFFBOX] CRITICAL: the off-box mode of the run before is unknown (" + file + "): " + unreadable);
        }
    }

    // ------------------------------------------------------------------ evaluation

    /**
     * The state and the floor for one read of the file, by the table of the class comment. A pure function: the
     * same inputs give the same answer, and nothing from an earlier call is used.
     *
     * @param mode           this member's mode
     * @param file           what {@link #read} returned
     * @param engine         this member's engine name
     * @param clusterId      this member's cluster id
     * @param genesisId      the genesis id this member has recorded, 0 or below while it has none
     * @param commitPosition this member's commit position, below 0 when it could not be read
     * @param maxHoldBytes   the limit of the hold, {@link #NO_MAX_HOLD} for none ({@code off} and {@code report})
     */
    public static Evaluation evaluate(final Mode mode, final Read file, final String engine, final int clusterId,
                                      final long genesisId, final long commitPosition, final long maxHoldBytes) {
        requireMaxHold(mode, maxHoldBytes);
        final long limitFloor = mode == Mode.OFF || maxHoldBytes == NO_MAX_HOLD || commitPosition < 0
            || limitOffForTest ? 0 : Math.max(0, commitPosition - maxHoldBytes);
        if (mode == Mode.OFF) {
            return file.absent()
                ? new Evaluation(mode, State.OFF, NO_CONSTRAINT, null, null, limitFloor, commitPosition)
                : new Evaluation(mode, State.IGNORED, NO_CONSTRAINT, file.record,
                    "a watermark file exists and " + MODE_ENV + "=off ignores it", limitFloor, commitPosition);
        }
        if (file.absent()) {
            return new Evaluation(mode, State.ABSENT, absentIsNoConstraintForTest ? NO_CONSTRAINT : 0, null,
                "no watermark file: nothing is known to be off-box", limitFloor, commitPosition);
        }
        if (!file.valid()) {
            return new Evaluation(mode, State.INVALID, 0, null, file.invalid, limitFloor, commitPosition);
        }
        final Record r = file.record;
        if (genesisId <= 0) {
            return new Evaluation(mode, State.UNBOUND, 0, r, "this member has no recorded genesis id yet",
                limitFloor, commitPosition);
        }
        if (!r.engine.equals(engine) || r.clusterId != clusterId || r.genesisId != genesisId) {
            return new Evaluation(mode, State.FOREIGN, 0, r, "the file is for engine=" + r.engine + " cluster_id="
                + r.clusterId + " genesis_id=" + r.genesisId + ", this member is engine=" + engine + " cluster_id="
                + clusterId + " genesis_id=" + genesisId, limitFloor, commitPosition);
        }
        if (!aheadCheckOffForTest) {
            if (commitPosition < 0) {
                return new Evaluation(mode, State.AHEAD, 0, r,
                    "this member's commit position could not be read, so the watermark cannot be checked against it",
                    limitFloor, commitPosition);
            }
            if (r.logPositionBytes > commitPosition) {
                return new Evaluation(mode, State.AHEAD, 0, r, "log_position_bytes " + r.logPositionBytes
                    + " is above this member's commit position " + commitPosition, limitFloor, commitPosition);
            }
        }
        return new Evaluation(mode, State.VALID, r.floor(), r, null, limitFloor, commitPosition);
    }

    /** Read the file now and evaluate it for this member. Updates the gauges. */
    public Evaluation evaluate(final long commitPosition, final long nowMs) {
        final Evaluation e = evaluate(mode, read(clusterDir), engine, clusterId, genesisId.getAsLong(),
            commitPosition, maxHoldBytes);
        lastState = e.state;
        lastBehindBytes = e.state == State.VALID ? Math.max(0, commitPosition - e.record.logPositionBytes)
            : -1;
        lastPositionBytes = e.state == State.VALID ? e.record.logPositionBytes : -1;
        lastReleasedBytes = e.state == State.VALID ? e.record.releasedUpToBytes : NO_RELEASE;
        lastAgeMs = e.record == null ? -1 : Math.max(0, nowMs - e.record.writtenAtEpochMs);
        return e;
    }

    /**
     * The lines of one purge pass, and the held-bytes gauge.
     *
     * @param e         the evaluation the pass used
     * @param otherFloor the lowest of the pass's other bounds (own floor, retention floor, newest snapshot)
     * @param nowMs     the wall clock
     * @param out       where an informational line goes
     * @param err       where a CRITICAL line goes
     */
    public void reportPass(final Evaluation e, final long otherFloor, final long nowMs, final Consumer<String> out,
                           final Consumer<String> err) {
        if (e.state == State.OFF) {
            lastHeldBytes = 0;
            return; // no off-box consumer: nothing to say, as before the watermark existed
        }
        final Record r = e.record;
        final long ageMs = r == null ? -1 : Math.max(0, nowMs - r.writtenAtEpochMs);
        final long held = e.floor == NO_CONSTRAINT || otherFloor == NO_CONSTRAINT ? 0
            : Math.max(0, otherFloor - e.boundedFloor());
        lastHeldBytes = held;
        out.accept("[RETENTION] off-box: floor " + describe(e.floor) + " state " + e.state + " position "
            + (r == null ? -1 : r.logPositionBytes) + " seq " + (r == null ? -1 : r.seq) + " age " + ageMs
            + " source " + (r == null ? "-" : r.source)
            + (e.limited() ? " limited to " + e.limitFloor : ""));
        if (e.state == State.IGNORED) {
            err.accept("[RETENTION] CRITICAL: " + file(clusterDir) + " exists and " + MODE_ENV + "=off ignores it:"
                + " this member purges without an off-box bound. Set " + MODE_ENV + "=required and restart, or"
                + " remove the file with OffBoxWatermarkTool clear.");
            return;
        }
        if (e.state != State.VALID) {
            err.accept("[RETENTION] CRITICAL: off-box watermark " + e.state + ": " + e.detail + ". "
                + (mode == Mode.REQUIRED ? (e.limited() ? "The hold has reached its limit of " + maxHoldBytes
                    + " bytes and this member purges without an off-box copy" : "This member purges nothing")
                    + " until a correct watermark is set (OffBoxWatermarkTool set)."
                    : "Under " + MODE_ENV + "=required this member would purge nothing."));
        } else if (r.releasedUpToBytes > r.logPositionBytes) {
            err.accept("[RETENTION] CRITICAL: off-box hold released by operator up to " + r.releasedUpToBytes
                + " (durable " + r.logPositionBytes + "): log in [" + r.logPositionBytes + ", "
                + r.releasedUpToBytes + ") may be purged without an off-box copy; reason: " + r.releaseReason);
        }
        if (mode == Mode.REPORT) {
            out.accept("[RETENTION] " + MODE_ENV + "=report: the off-box floor " + describe(e.floor) + " ("
                + e.state + ") is not applied");
        }
        if (held > alarmBytes) {
            err.accept("[RETENTION] CRITICAL: " + held + " bytes of log are held for the off-box copy (above "
                + ALARM_BYTES_ENV + " " + alarmBytes + "): the off-box position is " + describe(e.floor)
                + " and this member could otherwise purge to " + otherFloor + ". The disk use grows until the"
                + " archiver catches up, an operator releases the hold (OffBoxWatermarkTool release)"
                + (maxHoldBytes == NO_MAX_HOLD ? "." : " or the hold reaches its limit of " + maxHoldBytes
                    + " bytes behind the commit position."));
        }
        if (ageMs > staleMs) {
            err.accept("[RETENTION] CRITICAL: the off-box watermark was written " + ageMs + " ms ago (above "
                + STALE_MS_ENV + " " + staleMs + "), by " + r.source + " with seq " + r.seq
                + ": the archiver is not refreshing it.");
        }
    }

    // ------------------------------------------------------------------ the gaps

    /**
     * On every wake of the pruner and before every purge: hold the gaps against the log as it is, write a record that
     * could not be written before, and say when the hold is a quarter used.
     *
     * <p>A gap is log this member no longer has and the copy does not have either. So it is judged against the
     * position that was really copied, never against the floor (an operator's release raises that one and copies
     * nothing), and against the real start of the log, however the log came to start there: a purge at the limit or
     * under a release, a copied position that was lowered, or a purge before {@code required} was set. A gap closes
     * only when the copied position is at its end or past it.</p>
     *
     * @param logStart where this member's log starts now, below 0 when that is not known
     */
    void watch(final Evaluation e, final long logStart, final long nowMs, final Consumer<String> out,
               final Consumer<String> err) {
        if (mode != Mode.REQUIRED) {
            return;
        }
        if (e.state == State.VALID && logStart >= 0) {
            final long copied = e.record.logPositionBytes;
            final int open = openGap();
            if (copied < logStart) {
                recordGap(copied, logStart, nowMs);
            } else if (open >= 0 && copied >= gaps.get(open).toBytes()) {
                final OffBoxGaps.Gap g = gaps.get(open);
                replaceGap(open, new OffBoxGaps.Gap(g.genesisId(), g.fromBytes(), g.toBytes(), g.openedAtMs(),
                    g.extendedAtMs(), nowMs));
                gapSaidMs = NEVER;
                out.accept("[RETENTION] off-box: the gap [" + g.fromBytes() + ", " + g.toBytes() + ") is closed: the"
                    + " off-box position " + copied + " is past it, the log is held for the copy again");
            }
        }
        saveGaps(nowMs, err);
        sayGap(openGap(), e, nowMs, err);
        if (e.commitPosition < 0 || e.state == State.AHEAD) {
            return; // a member that is catching up reads a good watermark as AHEAD: nothing is known to be behind
        }
        final long behind = Math.max(0, e.commitPosition - (e.state == State.VALID ? e.record.logPositionBytes : 0));
        if (behind >= maxHoldBytes / 4) {
            if (due(behindSaidMs, nowMs)) {
                behindSaidMs = nowMs;
                err.accept("[RETENTION] WARNING: " + (e.state == State.VALID ? "the off-box copy is " + behind
                    + " bytes behind the commit position " + e.commitPosition + ", a quarter or more of"
                    : "where the off-box copy ends is not known (watermark " + e.state + ") at commit position "
                    + e.commitPosition + ", past a quarter of") + " the hold's limit " + MAX_HOLD_BYTES_ENV + " "
                    + maxHoldBytes + ". Past the limit the log is purged without a copy.");
            }
        } else if (behind < maxHoldBytes / 8) {
            behindSaidMs = NEVER; // well below again: the next time is a new one
        }
    }

    /** Why the log is as long as it is: a short name of the cause, and the words for it. */
    record Held(String cause, String text) {
    }

    void pruner(final LongSupplier wakeAgeMs) {
        this.wakeAgeMs = java.util.Objects.requireNonNull(wakeAgeMs, "wakeAgeMs");
    }

    /**
     * On every wake, in every mode: how much log is on this member's disk, by where it really starts. Under
     * {@code required}, log that reaches more than {@link #OVER_LIMIT_SEGMENTS} segments past the limit is an alarm:
     * once, then hourly, and at once when another cause holds it.
     *
     * @param logStart     where this member's log starts now, below 0 when that is not known
     * @param segmentBytes the log's segment length
     * @param held         what keeps it, from the last purge pass
     * @return the problem while there is one, else null
     */
    String logOnDisk(final Evaluation e, final long logStart, final long segmentBytes, final Held held,
                     final long nowMs, final Consumer<String> err) {
        final long bytes = e.commitPosition < 0 || logStart < 0 ? -1 : Math.max(0, e.commitPosition - logStart);
        lastLogBytes = bytes;
        if (mode != Mode.REQUIRED || bytes <= maxHoldBytes + OVER_LIMIT_SEGMENTS * segmentBytes) {
            overLimitSaidMs = NEVER;
            return null;
        }
        final String problem = "the log on disk is past the limit of the hold: " + bytes + " bytes from its start "
            + logStart + " to the commit position " + e.commitPosition + ", " + MAX_HOLD_BYTES_ENV + " is "
            + maxHoldBytes + "; held by " + held.text();
        if (due(overLimitSaidMs, nowMs) || !held.cause().equals(overLimitSaid)) {
            overLimitSaidMs = nowMs;
            overLimitSaid = held.cause();
            err.accept("[RETENTION] CRITICAL: " + problem + ". The disk use grows until that ends.");
        }
        return problem;
    }

    /**
     * Before log segments are purged: when the purge goes past what is known to be copied, record the gap durably. A
     * record that cannot be written does not stop the purge (a full disk is what the limit is there to prevent): it is
     * kept in memory, said, and written on a later wake.
     *
     * @param previousStart the log's start before the purge
     * @param newStart      the log's start after it
     */
    void beforePurge(final Evaluation e, final long previousStart, final long newStart, final long nowMs,
                     final Consumer<String> err) {
        gapsBeforePurge = null;
        // where the copy ends is not known without a VALID file: then all of what goes counts as not copied
        final long copied = e.state == State.VALID ? e.record.logPositionBytes : previousStart;
        if (mode != Mode.REQUIRED || newStart <= copied) {
            return;
        }
        gapsBeforePurge = gaps;
        recordGap(copied, newStart, nowMs);
        saveGaps(nowMs, err);
    }

    /** The purge {@link #beforePurge} announced went through: say the gap, once when it opens and then hourly. */
    void purged(final Evaluation e, final long nowMs, final Consumer<String> err) {
        if (gapsBeforePurge == null) {
            return;
        }
        gapsBeforePurge = null;
        saveGaps(nowMs, err); // the purge may have made the room the record needed
        sayGap(shownGap(), e, nowMs, err);
    }

    /** The purge {@link #beforePurge} announced changed nothing: the record goes back. */
    void purgeRefused(final long nowMs, final Consumer<String> err) {
        if (gapsBeforePurge != null) {
            if (!gaps.equals(gapsBeforePurge)) {
                gaps = gapsBeforePurge;
                gapsUnsaved = true;
            }
            gapsBeforePurge = null;
            saveGaps(nowMs, err);
        }
    }

    /** {@code [from, to)} is gone without a copy: the open gap grows to hold it, or a new one opens. */
    private void recordGap(final long from, final long to, final long nowMs) {
        final int open = openGap();
        if (open < 0) {
            final List<OffBoxGaps.Gap> more = new ArrayList<>(gaps);
            more.add(new OffBoxGaps.Gap(Math.max(0, genesisId.getAsLong()), from, to, nowMs, nowMs, OffBoxGaps.OPEN));
            gaps = List.copyOf(more);
            gapsUnsaved = true;
            gapSaidMs = NEVER;
            return;
        }
        final OffBoxGaps.Gap g = gaps.get(open);
        if (from < g.fromBytes() || to > g.toBytes()) {
            replaceGap(open, new OffBoxGaps.Gap(g.genesisId(), Math.min(g.fromBytes(), from),
                Math.max(g.toBytes(), to), g.openedAtMs(), nowMs, OffBoxGaps.OPEN));
        }
    }

    private void sayGap(final int open, final Evaluation e, final long nowMs, final Consumer<String> err) {
        if (open < 0 || !due(gapSaidMs, nowMs)) {
            return;
        }
        gapSaidMs = nowMs;
        final OffBoxGaps.Gap gap = gaps.get(open);
        final boolean released = e.state == State.VALID && e.floor > e.record.logPositionBytes;
        err.accept("[RETENTION] CRITICAL: GAP in the off-box copy: this member's log in [" + gap.fromBytes() + ", "
            + gap.toBytes() + ") is gone and no off-box copy of it is known (watermark " + e.state + ", copied to "
            + (e.state == State.VALID ? e.record.logPositionBytes : "an unknown position") + ", commit position "
            + e.commitPosition + (e.limited() ? ", the hold is at " + MAX_HOLD_BYTES_ENV + " " + maxHoldBytes : "")
            + (released ? ", released by an operator up to " + e.floor : "") + "). No moment inside the gap can be"
            + " restored from the copy, and no journal record in it can be rebuilt from it. It closes when the copied"
            + " position is past it. Recorded in " + OffBoxGaps.file(clusterDir));
    }

    /** What {@code /health} says about the gaps, or null: a gap that is open, or a record that is not on disk. */
    String gapProblem() {
        final int open = mode == Mode.REQUIRED ? shownGap() : -1;
        final String gap = open < 0 ? null : "off-box gap [" + gaps.get(open).fromBytes() + ", "
            + gaps.get(open).toBytes() + "): gone from this member's log without an off-box copy";
        return !gapsUnsaved ? gap : (gap == null ? "" : gap + "; ") + "the off-box gap record could not be written";
    }

    /**
     * The index of the gap that is open, or -1. Only a gap of this member's own recorded genesis counts: positions of
     * another log, or of one nobody knows, say nothing about this one, so such a gap is kept as it is and never grows.
     */
    private int openGap() {
        final long genesis = genesisId.getAsLong();
        final List<OffBoxGaps.Gap> all = gaps;
        for (int i = all.size() - 1; genesis > 0 && i >= 0; i--) {
            if (all.get(i).open() && all.get(i).genesisId() == genesis) {
                return i;
            }
        }
        return -1;
    }

    /** The gap to show as open: {@link #openGap()}, or the last one while this member has no genesis id to go by. */
    private int shownGap() {
        final int open = openGap();
        final int last = gaps.size() - 1;
        return open < 0 && last >= 0 && genesisId.getAsLong() <= 0 && gaps.get(last).open()
            && gaps.get(last).genesisId() == 0 ? last : open;
    }

    private void replaceGap(final int index, final OffBoxGaps.Gap gap) {
        final List<OffBoxGaps.Gap> all = new ArrayList<>(gaps);
        all.set(index, gap);
        gaps = List.copyOf(all);
        gapsUnsaved = true;
    }

    private void saveGaps(final long nowMs, final Consumer<String> err) {
        if (!gapsUnsaved) {
            return;
        }
        try {
            if (gapsInvalid != null) {
                final Path aside = OffBoxGaps.setAside(clusterDir, nowMs);
                err.accept("[RETENTION] CRITICAL: the off-box gap record was invalid (" + gapsInvalid + "): earlier"
                    + " gaps are not known, " + (aside == null ? "the file has been removed since"
                    : "the file is kept as " + aside) + " and a new record starts");
                gapsInvalid = null;
            }
            OffBoxGaps.write(clusterDir, gaps);
            gapsUnsaved = false;
            gapsUnsavedSaidMs = NEVER;
        } catch (final IOException e) {
            if (due(gapsUnsavedSaidMs, nowMs)) {
                gapsUnsavedSaidMs = nowMs;
                err.accept("[RETENTION] CRITICAL: the off-box gap record " + OffBoxGaps.file(clusterDir) + " could not"
                    + " be written, it is tried again on every wake: " + e + ". The gaps: " + gaps);
            }
        }
    }

    private static boolean due(final long saidMs, final long nowMs) {
        return saidMs == NEVER || nowMs - saidMs >= REPEAT_MS || nowMs < saidMs;
    }

    static String describe(final long floor) {
        return floor == NO_CONSTRAINT ? "(none)" : String.valueOf(floor);
    }

    // ------------------------------------------------------------------ gauges

    public Mode mode() {
        return mode;
    }

    /** The state of the last evaluation. */
    public State state() {
        return lastState;
    }

    /** {@code log_position_bytes} of the last evaluation, -1 when it was not VALID. */
    public long positionBytes() {
        return lastPositionBytes;
    }

    /** The log the last purge pass kept only for the off-box copy, in bytes. */
    public long heldBytes() {
        return lastHeldBytes;
    }

    /** The age of the file at the last evaluation in ms, -1 when no record was read. */
    public long ageMs() {
        return lastAgeMs;
    }

    /** {@code released_up_to_bytes} of the last evaluation, -1 when no release is in force. */
    public long releasedBytes() {
        return lastReleasedBytes;
    }

    /** The limit of the hold in bytes, {@link #NO_MAX_HOLD} when none was given. */
    public long maxHoldBytes() {
        return maxHoldBytes;
    }

    /** Every gap this member has recorded, in the order they opened. */
    public List<OffBoxGaps.Gap> gaps() {
        return gaps;
    }

    private long lastGap(final java.util.function.ToLongFunction<OffBoxGaps.Gap> value) {
        final List<OffBoxGaps.Gap> all = gaps;
        return all.isEmpty() ? -1 : value.applyAsLong(all.get(all.size() - 1));
    }

    /** The gauges every engine exports, with the name each one takes after the engine's prefix. */
    public enum Gauge {
        MODE("retention_offbox_mode", "Off-box retention mode (0 off, 1 report, 2 required)"),
        STATE("retention_offbox_state", "Off-box watermark state (0 VALID, 1 ABSENT, 2 INVALID, 3 UNBOUND,"
            + " 4 FOREIGN, 5 AHEAD, 6 IGNORED, 7 OFF)"),
        POSITION_BYTES("retention_offbox_position_bytes", "Log position durably off-box (-1 when not VALID)"),
        HELD_BYTES("retention_offbox_held_bytes", "Log bytes the last purge pass kept only for the off-box copy"),
        AGE_MS("retention_offbox_age_ms", "Age of the off-box watermark file (-1 when none was read)"),
        RELEASED_BYTES("retention_offbox_released_bytes", "Position an operator released the hold up to (-1: none)"),
        MAX_HOLD_BYTES("retention_offbox_max_hold_bytes", "Limit of the off-box hold behind the commit position (-1:"
            + " none)"),
        BEHIND_BYTES("retention_offbox_behind_bytes", "Log bytes between the copied position and the commit position (-1"
            + " when not VALID)"),
        GAPS("retention_offbox_gaps", "Gaps in the off-box copy this member recorded: log it no longer has and that"
            + " was not copied (kept over restarts)"),
        GAP_OPEN("retention_offbox_gap_open", "1 while the off-box position has not passed the last gap"),
        GAP_FROM_BYTES("retention_offbox_gap_from_bytes", "Log position the last gap starts at (-1: none)"),
        GAP_TO_BYTES("retention_offbox_gap_to_bytes", "Log position the last gap ends at (-1: none)"),
        LOG_BYTES("retention_log_bytes", "Log bytes on this member's disk: the commit position less where the archive"
            + " says the log starts, read on every wake of the pruner, in every mode (-1: not known)"),
        PRUNER_WAKE_AGE_MS("retention_pruner_wake_age_ms", "Time since the log pruner last woke, worked out when it"
            + " is read: it grows without end once the thread is dead or stuck (-1: never started)");

        private final String metricName;
        private final String help;

        Gauge(final String metricName, final String help) {
            this.metricName = metricName;
            this.help = help;
        }

        public String metricName() {
            return metricName;
        }

        public String help() {
            return help;
        }

        /** The value for {@code watermark}; a member whose pruner is not wired reports OFF and no position. */
        public long read(final OffBoxWatermark watermark) {
            if (watermark == null) {
                return switch (this) {
                    case MODE -> Mode.OFF.code();
                    case STATE -> State.OFF.code();
                    case HELD_BYTES, GAPS, GAP_OPEN -> 0;
                    default -> -1;
                };
            }
            return switch (this) {
                case MODE -> watermark.mode.code();
                case STATE -> watermark.lastState.code();
                case POSITION_BYTES -> watermark.lastPositionBytes;
                case HELD_BYTES -> watermark.lastHeldBytes;
                case AGE_MS -> watermark.lastAgeMs;
                case RELEASED_BYTES -> watermark.lastReleasedBytes;
                case MAX_HOLD_BYTES -> watermark.maxHoldBytes;
                case BEHIND_BYTES -> watermark.lastBehindBytes;
                case GAPS -> watermark.gaps.size();
                case GAP_OPEN -> watermark.shownGap() >= 0 ? 1 : 0;
                case GAP_FROM_BYTES -> watermark.lastGap(OffBoxGaps.Gap::fromBytes);
                case GAP_TO_BYTES -> watermark.lastGap(OffBoxGaps.Gap::toBytes);
                case LOG_BYTES -> watermark.lastLogBytes;
                case PRUNER_WAKE_AGE_MS -> watermark.wakeAgeMs.getAsLong();
            };
        }
    }
}
