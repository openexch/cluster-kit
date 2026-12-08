// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/**
 * The identity of one peer snapshot group that a wiped member is seeded from ({@link SeedFromPeer}): the source's
 * cluster and member, the group's position, term, term base and cluster timestamp from the source's
 * {@code recording.log}, and the archive catalog descriptor of every recording in the group (the consensus module's
 * first, then one per service in service id order).
 *
 * <p>Text, one {@code key=value} per line, LF line ends, the keys in a fixed order, numbers in canonical decimal,
 * printable ASCII, at most {@link #MAX_BYTES} bytes, and a last line {@code sha256=} over every byte above it. The same
 * rules for every form and every reader: the {@code describe} output and the {@code write} flags (the
 * <em>describe form</em>), and the seed and applied files in the member's cluster directory (the <em>file form</em>,
 * which adds {@code target_member_id} and {@code source_archive_endpoint} before the digest). Anything else is refused
 * with {@link IllegalArgumentException}.</p>
 *
 * <pre>
 * format=seed-from-peer/1
 * engine=core
 * cluster_id=0
 * source_member_id=1
 * log_position=5248
 * leadership_term_id=0
 * term_base_log_position=0
 * timestamp=1764000000000
 * service_count=1
 * snapshot.-1=recordingId:start:stop:initialTermId:sessionId:streamId:mtu:termLength:segmentLength
 * snapshot.0=...
 * [target_member_id=2]
 * [source_archive_endpoint=10.0.0.5:9104]
 * sha256=...
 * </pre>
 */
public final class SeedRecord {

    public static final String FORMAT = "seed-from-peer/1";
    /** A valid record is well under a kilobyte; anything this large is not this record. */
    public static final int MAX_BYTES = 4096;
    /** The service id Aeron gives the consensus module's snapshot. */
    public static final int CONSENSUS_MODULE = -1;
    /** At most this many services (Aeron's own bound is lower; the record refuses anything larger). */
    public static final int MAX_SERVICES = 127;

    /** One recording of the group, as the source archive's catalog describes it. */
    public record Snapshot(int serviceId, long recordingId, long startPosition, long stopPosition, int initialTermId,
                           int sessionId, int streamId, int mtuLength, int termBufferLength, int segmentFileLength) {

        public Snapshot {
            if (serviceId < CONSENSUS_MODULE || serviceId >= MAX_SERVICES) {
                throw new IllegalArgumentException("snapshot service id " + serviceId + " is out of range");
            }
            if (recordingId < 0 || startPosition < 0 || stopPosition <= startPosition) {
                throw new IllegalArgumentException("snapshot of service " + serviceId + ": recording " + recordingId
                        + " [" + startPosition + ", " + stopPosition + ") is not a stopped recording");
            }
            if (mtuLength <= 0 || termBufferLength <= 0 || segmentFileLength <= 0) {
                throw new IllegalArgumentException("snapshot of service " + serviceId
                        + ": mtu, term and segment lengths must be positive");
            }
        }

        /** The descriptor text: the nine fields after the service id, colon separated. */
        public String descriptor() {
            return recordingId + ":" + startPosition + ":" + stopPosition + ":" + initialTermId + ":" + sessionId
                    + ":" + streamId + ":" + mtuLength + ":" + termBufferLength + ":" + segmentFileLength;
        }

        /** The descriptor text of {@link #descriptor()} for {@code serviceId}, strictly. */
        public static Snapshot parse(final int serviceId, final String descriptor) {
            final String[] f = descriptor.split(":", -1);
            if (f.length != 9) {
                throw new IllegalArgumentException("snapshot descriptor of service " + serviceId + " has " + f.length
                        + " field(s); expected recordingId:start:stop:initialTermId:sessionId:streamId:mtu:"
                        + "termLength:segmentLength");
            }
            return new Snapshot(serviceId, nonNegativeLong(f[0], "recordingId"), nonNegativeLong(f[1], "start"),
                    nonNegativeLong(f[2], "stop"), anyInt(f[3], "initialTermId"), anyInt(f[4], "sessionId"),
                    anyInt(f[5], "streamId"), positiveInt(f[6], "mtu"), positiveInt(f[7], "termLength"),
                    positiveInt(f[8], "segmentLength"));
        }
    }

    private final String engine;
    private final int clusterId;
    private final int sourceMemberId;
    private final long logPosition;
    private final long leadershipTermId;
    private final long termBaseLogPosition;
    private final long timestamp;
    private final List<Snapshot> snapshots;
    /** -1 in the describe form. */
    private final int targetMemberId;
    /** null in the describe form. */
    private final String sourceArchiveEndpoint;

    /**
     * The describe form.
     *
     * @param snapshots the consensus module's recording first, then services 0..n-1 in order
     * @throws IllegalArgumentException on any field the record refuses
     */
    public SeedRecord(final String engine, final int clusterId, final int sourceMemberId, final long logPosition,
                      final long leadershipTermId, final long termBaseLogPosition, final long timestamp,
                      final List<Snapshot> snapshots) {
        this(engine, clusterId, sourceMemberId, logPosition, leadershipTermId, termBaseLogPosition, timestamp,
                snapshots, -1, null);
    }

    private SeedRecord(final String engine, final int clusterId, final int sourceMemberId, final long logPosition,
                       final long leadershipTermId, final long termBaseLogPosition, final long timestamp,
                       final List<Snapshot> snapshots, final int targetMemberId, final String sourceArchiveEndpoint) {
        if (!"core".equals(engine) && !"match".equals(engine)) {
            throw new IllegalArgumentException("engine must be core or match, got '" + printable(engine) + "'");
        }
        if (clusterId < 0 || sourceMemberId < 0) {
            throw new IllegalArgumentException("cluster id and source member id must be >= 0");
        }
        if (logPosition < 0 || leadershipTermId < 0 || termBaseLogPosition < 0 || timestamp < 0) {
            throw new IllegalArgumentException("log position, leadership term id, term base and timestamp must be >= 0");
        }
        if (termBaseLogPosition > logPosition) {
            throw new IllegalArgumentException("term base " + termBaseLogPosition + " is above the log position "
                    + logPosition);
        }
        Objects.requireNonNull(snapshots, "snapshots");
        if (snapshots.size() < 2 || snapshots.size() > MAX_SERVICES + 1) {
            throw new IllegalArgumentException("a snapshot group is the consensus module plus 1.." + MAX_SERVICES
                    + " services, got " + snapshots.size() + " recording(s)");
        }
        for (int i = 0; i < snapshots.size(); i++) {
            final int expected = i - 1;
            if (snapshots.get(i).serviceId() != expected) {
                throw new IllegalArgumentException("snapshot " + i + " is for service " + snapshots.get(i).serviceId()
                        + "; expected service " + expected + " (the consensus module first, then 0..n-1)");
            }
            for (int j = 0; j < i; j++) {
                if (snapshots.get(j).recordingId() == snapshots.get(i).recordingId()) {
                    throw new IllegalArgumentException("recording " + snapshots.get(i).recordingId()
                            + " is named twice");
                }
            }
        }
        if (sourceArchiveEndpoint != null) {
            checkEndpoint(sourceArchiveEndpoint);
            if (targetMemberId < 0) {
                throw new IllegalArgumentException("target member id must be >= 0");
            }
            if (targetMemberId == sourceMemberId) {
                throw new IllegalArgumentException("the target member " + targetMemberId
                        + " is the source member: a member is never seeded from itself");
            }
        }
        this.engine = engine;
        this.clusterId = clusterId;
        this.sourceMemberId = sourceMemberId;
        this.logPosition = logPosition;
        this.leadershipTermId = leadershipTermId;
        this.termBaseLogPosition = termBaseLogPosition;
        this.timestamp = timestamp;
        this.snapshots = List.copyOf(snapshots);
        this.targetMemberId = targetMemberId;
        this.sourceArchiveEndpoint = sourceArchiveEndpoint;
    }

    /** The file form for {@code targetMemberId}, seeded from the archive at {@code sourceArchiveEndpoint}. */
    public SeedRecord forTarget(final int targetMemberId, final String sourceArchiveEndpoint) {
        Objects.requireNonNull(sourceArchiveEndpoint, "sourceArchiveEndpoint");
        return new SeedRecord(engine, clusterId, sourceMemberId, logPosition, leadershipTermId, termBaseLogPosition,
                timestamp, snapshots, targetMemberId, sourceArchiveEndpoint);
    }

    /** The describe form of this record (the target lines dropped). */
    public SeedRecord describeForm() {
        return new SeedRecord(engine, clusterId, sourceMemberId, logPosition, leadershipTermId, termBaseLogPosition,
                timestamp, snapshots);
    }

    public boolean isFileForm() {
        return sourceArchiveEndpoint != null;
    }

    public String engine() {
        return engine;
    }

    public int clusterId() {
        return clusterId;
    }

    public int sourceMemberId() {
        return sourceMemberId;
    }

    public long logPosition() {
        return logPosition;
    }

    public long leadershipTermId() {
        return leadershipTermId;
    }

    public long termBaseLogPosition() {
        return termBaseLogPosition;
    }

    public long timestamp() {
        return timestamp;
    }

    /** The consensus module's recording first, then services 0..n-1. */
    public List<Snapshot> snapshots() {
        return snapshots;
    }

    /** The number of clustered services (the group minus the consensus module). */
    public int serviceCount() {
        return snapshots.size() - 1;
    }

    /** -1 in the describe form. */
    public int targetMemberId() {
        return targetMemberId;
    }

    /** null in the describe form. */
    public String sourceArchiveEndpoint() {
        return sourceArchiveEndpoint;
    }

    /** The lines above the digest. */
    private String body() {
        final StringBuilder sb = new StringBuilder(512);
        sb.append("format=").append(FORMAT).append('\n');
        sb.append("engine=").append(engine).append('\n');
        sb.append("cluster_id=").append(clusterId).append('\n');
        sb.append("source_member_id=").append(sourceMemberId).append('\n');
        sb.append("log_position=").append(logPosition).append('\n');
        sb.append("leadership_term_id=").append(leadershipTermId).append('\n');
        sb.append("term_base_log_position=").append(termBaseLogPosition).append('\n');
        sb.append("timestamp=").append(timestamp).append('\n');
        sb.append("service_count=").append(serviceCount()).append('\n');
        for (final Snapshot s : snapshots) {
            sb.append("snapshot.").append(s.serviceId()).append('=').append(s.descriptor()).append('\n');
        }
        if (sourceArchiveEndpoint != null) {
            sb.append("target_member_id=").append(targetMemberId).append('\n');
            sb.append("source_archive_endpoint=").append(sourceArchiveEndpoint).append('\n');
        }
        return sb.toString();
    }

    /** SHA-256 over the lines above the digest line, lowercase hex. */
    public String sha256() {
        return sha256Hex(body());
    }

    /** The canonical text, digest line included. */
    public String encode() {
        final String body = body();
        return body + "sha256=" + sha256Hex(body) + '\n';
    }

    /**
     * The canonical text of either form, strictly: the exact bytes {@link #encode()} produces for the record it
     * describes, and nothing else.
     *
     * @param fileForm true for the seed and applied files (target lines required), false for the describe form
     *                 (target lines refused)
     * @throws IllegalArgumentException naming the first rule the text breaks
     */
    public static SeedRecord parse(final String text, final boolean fileForm) {
        Objects.requireNonNull(text, "text");
        if (text.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
            throw new IllegalArgumentException("seed record is larger than " + MAX_BYTES + " bytes");
        }
        for (int i = 0; i < text.length(); i++) {
            final char c = text.charAt(i);
            if (c != '\n' && (c < 0x20 || c > 0x7e)) {
                throw new IllegalArgumentException("seed record has a byte outside printable ASCII and LF at "
                        + i);
            }
        }
        if (!text.endsWith("\n")) {
            throw new IllegalArgumentException("seed record does not end with a line end");
        }
        final String[] lines = text.substring(0, text.length() - 1).split("\n", -1);
        final Cursor in = new Cursor(lines);
        in.expect("format", FORMAT);
        final String engine = in.value("engine");
        final int clusterId = nonNegativeInt(in.value("cluster_id"), "cluster_id");
        final int sourceMemberId = nonNegativeInt(in.value("source_member_id"), "source_member_id");
        final long logPosition = nonNegativeLong(in.value("log_position"), "log_position");
        final long leadershipTermId = nonNegativeLong(in.value("leadership_term_id"), "leadership_term_id");
        final long termBase = nonNegativeLong(in.value("term_base_log_position"), "term_base_log_position");
        final long timestamp = nonNegativeLong(in.value("timestamp"), "timestamp");
        final int serviceCount = positiveInt(in.value("service_count"), "service_count");
        if (serviceCount > MAX_SERVICES) {
            throw new IllegalArgumentException("service_count " + serviceCount + " is above " + MAX_SERVICES);
        }
        final List<Snapshot> snapshots = new ArrayList<>(serviceCount + 1);
        for (int s = CONSENSUS_MODULE; s < serviceCount; s++) {
            snapshots.add(Snapshot.parse(s, in.value("snapshot." + s)));
        }
        int target = -1;
        String endpoint = null;
        if (fileForm) {
            target = nonNegativeInt(in.value("target_member_id"), "target_member_id");
            endpoint = in.value("source_archive_endpoint");
        }
        final String digest = in.value("sha256");
        if (!in.done()) {
            throw new IllegalArgumentException("seed record has a line after sha256 (or a target line in the"
                    + " describe form)");
        }
        final SeedRecord record = new SeedRecord(engine, clusterId, sourceMemberId, logPosition, leadershipTermId,
                termBase, timestamp, snapshots, target, endpoint);
        if (!record.sha256().equals(digest)) {
            throw new IllegalArgumentException("seed record digest does not match its content");
        }
        if (!record.encode().equals(text)) {
            throw new IllegalArgumentException("seed record is not in canonical form");
        }
        return record;
    }

    /** {@code host:port}: a host name or IPv4 address (letters, digits, dots, hyphens), a port 1..65535. */
    public static void checkEndpoint(final String endpoint) {
        final int colon = endpoint.lastIndexOf(':');
        if (colon <= 0 || colon != endpoint.indexOf(':')) {
            throw new IllegalArgumentException("archive endpoint '" + printable(endpoint) + "' is not host:port");
        }
        final String host = endpoint.substring(0, colon);
        for (int i = 0; i < host.length(); i++) {
            final char c = host.charAt(i);
            if (!(Character.isLetterOrDigit(c) && c < 0x80) && c != '.' && c != '-') {
                throw new IllegalArgumentException("archive endpoint host '" + printable(host)
                        + "' has a character other than a letter, digit, dot or hyphen");
            }
        }
        final int port = positiveInt(endpoint.substring(colon + 1), "archive endpoint port");
        if (port > 65535) {
            throw new IllegalArgumentException("archive endpoint port " + port + " is above 65535");
        }
    }

    @Override
    public boolean equals(final Object o) {
        return o instanceof SeedRecord r && r.encode().equals(encode());
    }

    @Override
    public int hashCode() {
        return encode().hashCode();
    }

    @Override
    public String toString() {
        return "SeedRecord{" + engine + " cluster " + clusterId + " member " + sourceMemberId + " -> "
                + (targetMemberId < 0 ? "?" : Integer.toString(targetMemberId)) + " at " + logPosition + " term "
                + leadershipTermId + " " + snapshots.size() + " recording(s)"
                + (sourceArchiveEndpoint == null ? "" : " from " + sourceArchiveEndpoint) + "}";
    }

    // ---- strict numbers

    static long nonNegativeLong(final String text, final String name) {
        final long v = canonicalLong(text, name);
        if (v < 0) {
            throw new IllegalArgumentException(name + " must be >= 0");
        }
        return v;
    }

    static int nonNegativeInt(final String text, final String name) {
        final long v = nonNegativeLong(text, name);
        if (v > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " is above " + Integer.MAX_VALUE);
        }
        return (int)v;
    }

    static int positiveInt(final String text, final String name) {
        final int v = nonNegativeInt(text, name);
        if (v == 0) {
            throw new IllegalArgumentException(name + " must be > 0");
        }
        return v;
    }

    static int anyInt(final String text, final String name) {
        final long v = canonicalLong(text, name);
        if (v < Integer.MIN_VALUE || v > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " is not an int32");
        }
        return (int)v;
    }

    private static long canonicalLong(final String text, final String name) {
        final long v;
        try {
            v = Long.parseLong(text);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(name + " is not a decimal number");
        }
        if (!Long.toString(v).equals(text)) {
            throw new IllegalArgumentException(name + " is not in canonical decimal (no sign, no leading zero)");
        }
        return v;
    }

    private static String sha256Hex(final String body) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(body.getBytes(StandardCharsets.US_ASCII)));
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    /** A value for a message: printable ASCII only, at most 64 characters. */
    static String printable(final String s) {
        if (s == null) {
            return "null";
        }
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < s.length() && sb.length() < 64; i++) {
            final char c = s.charAt(i);
            sb.append(c >= 0x20 && c < 0x7f ? c : '?');
        }
        return sb.toString();
    }

    /** The lines in order: each key exactly once, where the format puts it. */
    private static final class Cursor {
        private final String[] lines;
        private int next;

        Cursor(final String[] lines) {
            this.lines = lines;
        }

        String value(final String key) {
            if (next >= lines.length) {
                throw new IllegalArgumentException("seed record ends before " + key);
            }
            final String line = lines[next];
            final int eq = line.indexOf('=');
            if (eq < 0 || !line.substring(0, eq).equals(key)) {
                throw new IllegalArgumentException("seed record line " + (next + 1) + " is not " + key
                        + " (keys are in a fixed order)");
            }
            next++;
            return line.substring(eq + 1);
        }

        void expect(final String key, final String value) {
            final String v = value(key);
            if (!v.equals(value)) {
                throw new IllegalArgumentException(key + " is '" + printable(v) + "', expected " + value);
            }
        }

        boolean done() {
            return next == lines.length;
        }
    }
}
