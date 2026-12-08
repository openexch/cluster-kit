// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.shadow.ShadowStub;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.SnapshotMark;
import io.aeron.cluster.codecs.SnapshotMarkerDecoder;
import io.aeron.cluster.service.ClusterMarkFile;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.protocol.DataHeaderFlyweight;
import io.aeron.security.CredentialsSupplier;
import org.agrona.BitUtil;
import org.agrona.CloseHelper;
import org.agrona.IoUtil;
import org.agrona.concurrent.SystemEpochClock;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Seeds a wiped cluster member from a healthy peer's newest snapshot, the Aeron-native way: the member's
 * {@code recording.log} gets one STANDBY_SNAPSHOT entry per recording of the peer's snapshot group (the consensus
 * module's and one per service) naming the peer's archive endpoint, and Aeron's consensus module replicates them at
 * start ({@code replicateStandbySnapshotsForStartup}), appends them as ordinary snapshots and recovers from them. The
 * member then catches up the log above the snapshot from the leader. Only the snapshot crosses the wire.
 *
 * <p>Aeron alone never refuses: on any replication failure it logs and boots with no snapshot. This class adds the
 * refusals around it, in three places:</p>
 * <ol>
 *   <li>{@link #describe}: on the SOURCE host, read only, from files: the newest valid snapshot group of its
 *   {@code recording.log}, checked against its archive catalog and the recordings' first frames on disk (the
 *   snapshot marker, and no stub image), and its identity from its cluster mark file. The output is a
 *   {@link SeedRecord}.</li>
 *   <li>{@link #checkTarget}, {@link #checkSource} and {@link #write}: on the TARGET host with the member stopped: an
 *   empty state directory, the record's recordings present at the given endpoint with identical descriptors and no
 *   newer snapshot there; then {@code recording.log} and the seed file are written together, by one rename.</li>
 *   <li>{@link #checkBoot} before the member launches anything, and {@link #afterReplication} first thing in the
 *   service's {@code onStart}: a seed Aeron did not replicate refuses the start instead of booting empty.</li>
 * </ol>
 *
 * <p>Stub (shadow) snapshots are refused by {@link #describe}: a seed needs a full image.</p>
 */
public final class SeedFromPeer {

    /** The pending seed in the member's cluster directory (file form of {@link SeedRecord}). */
    public static final String SEED_FILE = "seed-from-peer.txt";
    /** The seed once Aeron replicated it and the service saw the snapshot: same content, renamed. */
    public static final String APPLIED_FILE = "seed-from-peer.applied";
    /** The directory a write builds before renaming it onto the cluster directory (beside it). */
    static final String TEMP_SUFFIX = ".seed-tmp";
    /** How much of a snapshot recording's first segment {@link #describe} reads to find the marker and the stub. */
    static final int PEEK_BYTES = 1024 * 1024;
    /** The listing page of the source archive's catalog. */
    private static final int LIST_PAGE = 128;

    /** A rule broke: nothing was written (or, at boot, the member must not start). */
    public static final class Refused extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public Refused(final String message) {
            super(message);
        }

        Refused(final String message, final Throwable cause) {
            super(message, cause);
        }
    }

    /** What the member's boot finds in its cluster directory. */
    public enum BootState {
        /** No seed and no STANDBY_SNAPSHOT entry: boot as usual. */
        NONE,
        /** A seed written for this member; Aeron replicates it at start and {@link #afterReplication} confirms it. */
        PENDING,
        /** A seed already applied; its STANDBY_SNAPSHOT entries are covered by local snapshots and inert. */
        APPLIED
    }

    private SeedFromPeer() {
    }

    // ------------------------------------------------------------------------------------------------- describe

    /**
     * The newest valid snapshot group of the member whose files these are, as a describe-form {@link SeedRecord}.
     * Reads files only; never writes, never opens an Aeron client.
     *
     * @throws Refused when the group, its recordings or the member's identity break a rule
     */
    public static SeedRecord describe(final File clusterDir, final File archiveDir, final String engine,
                                      final int clusterId, final int memberId) throws IOException {
        if (!new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).isFile()) {
            throw new Refused("no recording.log in " + clusterDir + ": nothing to seed from");
        }
        final List<RecordingLog.Entry> group = newestSnapshotGroup(clusterDir);
        checkIdentity(clusterDir, clusterId, memberId);

        final ArchiveCatalogFile.Catalog catalog = ArchiveCatalogFile.read(archiveDir);
        if (!catalog.compatible()) {
            throw new Refused("the archive catalog in " + archiveDir + " has version " + catalog.version()
                    + ", which this build does not read");
        }
        final RecordingLog.Entry first = group.get(0);
        final List<SeedRecord.Snapshot> snapshots = new ArrayList<>();
        for (final RecordingLog.Entry e : group) {
            final String at = "snapshot recording " + e.recordingId + " (service " + e.serviceId + ") at "
                    + e.logPosition;
            final ArchiveCatalogFile.Descriptor d = catalog.byId(e.recordingId);
            if (d == null || !d.valid()) {
                throw new Refused(at + " is not in the archive catalog: purged or unknown");
            }
            if (d.stopPosition() == ArchiveCatalogFile.NULL_POSITION || d.startPosition() != 0
                    || d.stopPosition() <= d.startPosition()) {
                throw new Refused(at + " is not a complete recording from 0 (start " + d.startPosition()
                        + ", stop " + d.stopPosition() + ")");
            }
            final Peek peek = peek(archiveDir, d);
            final long typeId = e.serviceId == ConsensusModule.Configuration.SERVICE_ID
                    ? ConsensusModule.Configuration.SNAPSHOT_TYPE_ID
                    : ClusteredServiceContainer.Configuration.SNAPSHOT_TYPE_ID;
            if (peek.typeId != typeId || peek.logPosition != e.logPosition
                    || peek.leadershipTermId != e.leadershipTermId) {
                throw new Refused(at + ": its snapshot marker says type " + peek.typeId + " position "
                        + peek.logPosition + " term " + peek.leadershipTermId + ", recording.log says type " + typeId
                        + " position " + e.logPosition + " term " + e.leadershipTermId
                        + ": not the snapshot recording.log names");
            }
            if (e.serviceId != ConsensusModule.Configuration.SERVICE_ID) {
                if (peek.kind == PayloadKind.STUB) {
                    throw new Refused(at + " is a stub snapshot (shadow snapshot mode): a seed needs a full image;"
                            + " stub-mode members are not seedable from a peer");
                }
                if (peek.kind == PayloadKind.UNKNOWN) {
                    throw new Refused(at + ": no service message found after the snapshot marker END in the first "
                            + PEEK_BYTES + " bytes; cannot prove a full image (fail closed)");
                }
            }
            snapshots.add(new SeedRecord.Snapshot(e.serviceId, d.recordingId(), d.startPosition(),
                    d.stopPosition(), d.initialTermId(), d.sessionId(), d.streamId(), d.mtuLength(),
                    d.termBufferLength(), d.segmentFileLength()));
        }
        snapshots.sort((a, b) -> Integer.compare(a.serviceId(), b.serviceId()));
        try {
            return new SeedRecord(engine, clusterId, memberId, first.logPosition, first.leadershipTermId,
                    first.termBaseLogPosition, first.timestamp, snapshots);
        } catch (final IllegalArgumentException bad) {
            throw new Refused("the snapshot group cannot be described: " + bad.getMessage(), bad);
        }
    }

    /**
     * Every valid SNAPSHOT entry at the newest snapshot position: the consensus module's and one per service
     * 0..n-1, all with one term, term base and timestamp; else refused.
     */
    static List<RecordingLog.Entry> newestSnapshotGroup(final File clusterDir) {
        final List<RecordingLog.Entry> valid = new ArrayList<>();
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            for (final RecordingLog.Entry e : log.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid) {
                    valid.add(e);
                }
            }
        }
        if (valid.isEmpty()) {
            throw new Refused("no valid snapshot in " + clusterDir + "/recording.log: nothing to seed from");
        }
        long newest = -1;
        for (final RecordingLog.Entry e : valid) {
            newest = Math.max(newest, e.logPosition);
        }
        final List<RecordingLog.Entry> group = new ArrayList<>();
        final Set<Integer> services = new HashSet<>();
        int maxService = -1;
        for (final RecordingLog.Entry e : valid) {
            if (e.logPosition != newest) {
                continue;
            }
            if (!services.add(e.serviceId)) {
                throw new Refused("the snapshot group at " + newest + " names service " + e.serviceId + " twice");
            }
            maxService = Math.max(maxService, e.serviceId);
            group.add(e);
        }
        if (!services.contains(ConsensusModule.Configuration.SERVICE_ID) || maxService < 0
                || services.size() != maxService + 2) {
            throw new Refused("the snapshot group at " + newest + " has services " + services
                    + "; expected the consensus module (-1) and services 0..n-1");
        }
        final RecordingLog.Entry first = group.get(0);
        for (final RecordingLog.Entry e : group) {
            if (e.leadershipTermId != first.leadershipTermId || e.termBaseLogPosition != first.termBaseLogPosition
                    || e.timestamp != first.timestamp) {
                throw new Refused("the snapshot group at " + newest + " disagrees on term, term base or timestamp");
            }
        }
        return group;
    }

    private static void checkIdentity(final File clusterDir, final int clusterId, final int memberId) {
        final int markMember;
        final int markCluster;
        if (!new File(clusterDir, ClusterMarkFile.FILENAME).isFile()) {
            throw new Refused("no " + ClusterMarkFile.FILENAME + " in " + clusterDir
                    + ": cannot prove the source's identity");
        }
        try (ClusterMarkFile mark = new ClusterMarkFile(clusterDir, ClusterMarkFile.FILENAME,
                SystemEpochClock.INSTANCE, 1_000, s -> { })) {
            markMember = mark.memberId();
            markCluster = mark.clusterId();
        } catch (final RuntimeException unreadable) {
            throw new Refused("cannot read " + ClusterMarkFile.FILENAME + " in " + clusterDir
                    + ": cannot prove the source's identity (" + unreadable.getMessage() + ")", unreadable);
        }
        if (markMember != memberId || markCluster != clusterId) {
            throw new Refused("mismatched cluster/member id: the cluster mark file says cluster " + markCluster
                    + " member " + markMember + ", the command says cluster " + clusterId + " member " + memberId);
        }
    }

    /** What the first service message of a service snapshot is. */
    enum PayloadKind { FULL, STUB, UNKNOWN }

    /** The snapshot marker BEGIN of a recording and, for a service, what its first service message is. */
    record Peek(long typeId, long logPosition, long leadershipTermId, PayloadKind kind) {
    }

    /**
     * Reads the first {@link #PEEK_BYTES} of the recording's first segment file and walks its frames: the first data
     * frame must be Aeron's snapshot marker BEGIN; after the marker END, the first service message is a stub when it
     * is enveloped and carries {@link ShadowStub#STUB_TAG} (the {@code StubPeek} rule), else a full image.
     */
    static Peek peek(final File archiveDir, final ArchiveCatalogFile.Descriptor d) throws IOException {
        final TreeMap<Long, File> segments;
        try {
            segments = ArchiveSegmentScan.segments(archiveDir, d.recordingId());
        } catch (final ArchiveSegmentScan.BadName bad) {
            throw new Refused("recording " + d.recordingId() + " has a segment file name that does not parse: "
                    + bad.name);
        }
        final File first = segments.get(0L);
        if (first == null) {
            throw new Refused("recording " + d.recordingId() + " has no segment file at position 0: purged");
        }
        final int limit = (int)Math.min(Math.min(first.length(), PEEK_BYTES), d.stopPosition());
        final ByteBuffer bytes = ByteBuffer.allocate(Math.max(limit, 1)).order(ByteOrder.LITTLE_ENDIAN);
        try (FileChannel ch = FileChannel.open(first.toPath(), StandardOpenOption.READ)) {
            while (bytes.position() < limit) {
                if (ch.read(bytes, bytes.position()) < 0) {
                    break;
                }
            }
        }
        final UnsafeBuffer buffer = new UnsafeBuffer(bytes.array(), 0, bytes.position());
        final int end = bytes.position();
        final MessageHeaderDecoder header = new MessageHeaderDecoder();
        final SnapshotMarkerDecoder marker = new SnapshotMarkerDecoder();
        long typeId = -1;
        long logPosition = -1;
        long term = -1;
        boolean begun = false;
        boolean ended = false;
        int offset = 0;
        while (offset + DataHeaderFlyweight.HEADER_LENGTH <= end) {
            final int frameLength = buffer.getInt(offset, ByteOrder.LITTLE_ENDIAN);
            if (frameLength <= 0) {
                break;
            }
            final int aligned = BitUtil.align(frameLength, 32);
            if (offset + frameLength > end) {
                break;
            }
            final int type = buffer.getShort(offset + DataHeaderFlyweight.TYPE_FIELD_OFFSET, ByteOrder.LITTLE_ENDIAN)
                    & 0xFFFF;
            final int flags = buffer.getByte(offset + DataHeaderFlyweight.FLAGS_FIELD_OFFSET) & 0xFF;
            final int payload = offset + DataHeaderFlyweight.HEADER_LENGTH;
            final int payloadLength = frameLength - DataHeaderFlyweight.HEADER_LENGTH;
            if (type == DataHeaderFlyweight.HDR_TYPE_DATA && (flags & DataHeaderFlyweight.BEGIN_FLAG) != 0) {
                final boolean whole = (flags & DataHeaderFlyweight.END_FLAG) != 0;
                final boolean isMarker = whole && payloadLength >= MessageHeaderDecoder.ENCODED_LENGTH
                        && headerIs(buffer, payload, header, SnapshotMarkerDecoder.TEMPLATE_ID);
                if (!begun) {
                    if (!isMarker) {
                        throw new Refused("recording " + d.recordingId()
                                + " does not start with a snapshot marker: not a snapshot recording");
                    }
                    marker.wrap(buffer, payload + MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(),
                            header.version());
                    if (marker.mark() != SnapshotMark.BEGIN) {
                        throw new Refused("recording " + d.recordingId() + " starts with snapshot marker "
                                + marker.mark() + ", not BEGIN");
                    }
                    typeId = marker.typeId();
                    logPosition = marker.logPosition();
                    term = marker.leadershipTermId();
                    begun = true;
                    if (typeId == ConsensusModule.Configuration.SNAPSHOT_TYPE_ID) {
                        return new Peek(typeId, logPosition, term, PayloadKind.FULL);
                    }
                } else if (!ended) {
                    if (isMarker) {
                        marker.wrap(buffer, payload + MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(),
                                header.version());
                        ended = marker.mark() == SnapshotMark.END;
                    }
                } else {
                    final boolean stub = payloadLength >= SnapshotEnvelope.payloadOffset() + Long.BYTES
                            && SnapshotEnvelope.isEnveloped(new UnsafeBuffer(buffer, payload, payloadLength),
                            payloadLength)
                            && ShadowStub.peekTag(new UnsafeBuffer(buffer, payload, payloadLength),
                            SnapshotEnvelope.payloadOffset()) == ShadowStub.STUB_TAG;
                    return new Peek(typeId, logPosition, term, stub ? PayloadKind.STUB : PayloadKind.FULL);
                }
            }
            offset += aligned;
        }
        if (!begun) {
            throw new Refused("recording " + d.recordingId() + " has no readable first frame: not a snapshot recording");
        }
        return new Peek(typeId, logPosition, term, PayloadKind.UNKNOWN);
    }

    private static boolean headerIs(final UnsafeBuffer buffer, final int offset, final MessageHeaderDecoder header,
                                    final int templateId) {
        header.wrap(buffer, offset);
        return header.schemaId() == MessageHeaderDecoder.SCHEMA_ID && header.templateId() == templateId;
    }

    // ------------------------------------------------------------------------------------------------- write

    /** A recording as the source archive's catalog describes it, plus its channel (for the stale rule). */
    public record SourceRecording(long recordingId, long startPosition, long stopPosition, int initialTermId,
                                  int sessionId, int streamId, int mtuLength, int termBufferLength,
                                  int segmentFileLength, String strippedChannel) {

        boolean sameAs(final SeedRecord.Snapshot s) {
            return recordingId == s.recordingId() && startPosition == s.startPosition()
                    && stopPosition == s.stopPosition() && initialTermId == s.initialTermId()
                    && sessionId == s.sessionId() && streamId == s.streamId() && mtuLength == s.mtuLength()
                    && termBufferLength == s.termBufferLength() && segmentFileLength == s.segmentFileLength();
        }

        String descriptor() {
            return recordingId + ":" + startPosition + ":" + stopPosition + ":" + initialTermId + ":" + sessionId
                    + ":" + streamId + ":" + mtuLength + ":" + termBufferLength + ":" + segmentFileLength;
        }
    }

    /** The source archive, as {@link #checkSource} reads it. */
    public interface Source extends AutoCloseable {
        /** The VALID recording {@code recordingId}, or null when the archive has none. */
        SourceRecording recording(long recordingId);

        /** Every VALID recording with an id above {@code recordingId}. */
        List<SourceRecording> recordingsAbove(long recordingId);

        @Override
        void close();
    }

    /**
     * The target's state before anything is written or opened: the cluster and archive directories absent or empty,
     * and the target is not the source.
     */
    public static void checkTarget(final File clusterDir, final File archiveDir, final int targetMemberId,
                                   final SeedRecord record) {
        if (targetMemberId == record.sourceMemberId()) {
            throw new Refused("the target member " + targetMemberId + " is the source member: a member is never"
                    + " seeded from itself");
        }
        for (final File dir : new File[] {clusterDir, archiveDir}) {
            if (dir.exists()) {
                final String[] names = dir.list();
                if (names == null || names.length != 0) {
                    throw new Refused("a non-empty state dir: " + dir + (names == null ? " is not a directory"
                            : " holds " + names.length + " entr" + (names.length == 1 ? "y" : "ies"))
                            + "; a seed never merges into existing state (wipe the member first)");
                }
            }
        }
        final File temp = tempDir(clusterDir);
        if (temp.exists()) {
            throw new Refused("a previous write left " + temp + " behind; delete it and write again");
        }
    }

    /**
     * The record's recordings at the source: each present with the record's descriptor, and no newer recording on
     * the stream and channel of a named one (a newer snapshot, or one being taken).
     */
    public static void checkSource(final SeedRecord record, final Source source) {
        final Map<Long, SourceRecording> named = new HashMap<>();
        long lowest = Long.MAX_VALUE;
        for (final SeedRecord.Snapshot s : record.snapshots()) {
            final SourceRecording r = source.recording(s.recordingId());
            if (r == null) {
                throw new Refused("recording " + s.recordingId() + " (service " + s.serviceId()
                        + ") is not on the source archive: purged, unknown, or the endpoint is another archive");
            }
            if (!r.sameAs(s)) {
                throw new Refused("recording " + s.recordingId() + " (service " + s.serviceId()
                        + ") at the source is " + r.descriptor() + ", the record says " + s.descriptor()
                        + ": a different recording (wrong endpoint, or not the described snapshot)");
            }
            named.put(s.recordingId(), r);
            lowest = Math.min(lowest, s.recordingId());
        }
        for (final SourceRecording r : source.recordingsAbove(lowest)) {
            if (named.containsKey(r.recordingId())) {
                continue;
            }
            for (final SourceRecording n : named.values()) {
                if (r.recordingId() > n.recordingId() && r.streamId() == n.streamId()
                        && Objects.equals(channelKey(r.strippedChannel()), channelKey(n.strippedChannel()))) {
                    throw new Refused("stale: the source archive has recording " + r.recordingId() + " on the stream"
                            + " of snapshot recording " + n.recordingId() + " (" + n.strippedChannel() + " stream "
                            + n.streamId() + "), newer than the described snapshot at " + record.logPosition()
                            + ": a newer snapshot exists or one is being taken; describe again");
                }
            }
        }
    }

    /**
     * A recording's channel without its {@code session-id}: every snapshot is recorded under its own session id, so
     * two snapshots of one stream differ only there.
     */
    static String channelKey(final String strippedChannel) {
        try {
            final io.aeron.ChannelUri uri = io.aeron.ChannelUri.parse(strippedChannel);
            uri.remove(io.aeron.CommonContext.SESSION_ID_PARAM_NAME);
            return uri.toString();
        } catch (final RuntimeException unparsable) {
            return strippedChannel;
        }
    }

    /**
     * Writes {@code recording.log} (one STANDBY_SNAPSHOT entry per recording, services first and the consensus
     * module last, as Aeron writes a group) and the seed file into a fresh directory beside {@code clusterDir}, forces
     * both, and renames it onto {@code clusterDir}. Call {@link #checkTarget} and {@link #checkSource} first.
     *
     * @param fileRecord the file form ({@link SeedRecord#forTarget})
     * @return the seed file
     */
    public static File write(final File clusterDir, final SeedRecord fileRecord) throws IOException {
        if (!fileRecord.isFileForm()) {
            throw new IllegalArgumentException("write needs the file form of the record (forTarget)");
        }
        final File parent = clusterDir.getAbsoluteFile().getParentFile();
        Files.createDirectories(parent.toPath());
        final File temp = tempDir(clusterDir);
        Files.createDirectory(temp.toPath());
        try (RecordingLog log = new RecordingLog(temp, true)) {
            final List<SeedRecord.Snapshot> order = new ArrayList<>(fileRecord.snapshots().subList(1,
                    fileRecord.snapshots().size()));
            order.add(fileRecord.snapshots().get(0));
            for (final SeedRecord.Snapshot s : order) {
                log.appendStandbySnapshot(s.recordingId(), fileRecord.leadershipTermId(),
                        fileRecord.termBaseLogPosition(), fileRecord.logPosition(), fileRecord.timestamp(),
                        s.serviceId(), fileRecord.sourceArchiveEndpoint());
            }
            log.force(2);
        }
        writeForced(new File(temp, SEED_FILE).toPath(), fileRecord.encode());
        forceDirectory(temp.toPath());
        if (clusterDir.exists()) {
            Files.delete(clusterDir.toPath()); // checked empty by checkTarget
        }
        Files.move(temp.toPath(), clusterDir.toPath(), StandardCopyOption.ATOMIC_MOVE);
        forceDirectory(parent.toPath());
        return new File(clusterDir, SEED_FILE);
    }

    static File tempDir(final File clusterDir) {
        final File abs = clusterDir.getAbsoluteFile();
        return new File(abs.getParentFile(), abs.getName() + TEMP_SUFFIX);
    }

    // ------------------------------------------------------------------------------------------------- the member

    /**
     * Before the member launches any Aeron component: what its cluster directory holds.
     *
     * @throws Refused when it holds standby state that is not exactly this member's seed
     */
    public static BootState checkBoot(final File clusterDir, final int memberId, final int clusterId) {
        final File seedFile = new File(clusterDir, SEED_FILE);
        final File appliedFile = new File(clusterDir, APPLIED_FILE);
        final List<RecordingLog.Entry> standby = new ArrayList<>();
        final List<RecordingLog.Entry> others = new ArrayList<>();
        if (new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            try (RecordingLog log = new RecordingLog(clusterDir, false)) {
                for (final RecordingLog.Entry e : log.entries()) {
                    (e.type == RecordingLog.ENTRY_TYPE_STANDBY_SNAPSHOT ? standby : others).add(e);
                }
            } catch (final RuntimeException unreadable) {
                throw new Refused("cannot read " + clusterDir + "/recording.log: " + unreadable, unreadable);
            }
        }
        final boolean seed = seedFile.exists();
        final boolean applied = appliedFile.exists();
        if (seed && applied) {
            throw new Refused("both " + SEED_FILE + " and " + APPLIED_FILE + " in " + clusterDir
                    + ": wipe the member and seed again");
        }
        if (!seed && !applied) {
            if (!standby.isEmpty()) {
                throw new Refused(standby.size() + " STANDBY_SNAPSHOT recording-log entr"
                        + (standby.size() == 1 ? "y" : "ies") + " in " + clusterDir + " without a seed file: "
                        + describe(standby));
            }
            return BootState.NONE;
        }
        final File file = seed ? seedFile : appliedFile;
        final SeedRecord record = readFileRecord(file);
        if (record.targetMemberId() != memberId || record.clusterId() != clusterId) {
            throw new Refused(file.getName() + " is for cluster " + record.clusterId() + " member "
                    + record.targetMemberId() + "; this is cluster " + clusterId + " member " + memberId);
        }
        final String mismatch = standbyMismatch(record, standby);
        if (mismatch != null) {
            throw new Refused("recording.log's STANDBY_SNAPSHOT entries differ from " + file.getName() + ": "
                    + mismatch);
        }
        if (seed) {
            if (!others.isEmpty()) {
                throw new Refused("a pending seed with other recording.log entries (" + describe(others)
                        + "): a failed seed attempt left state behind; wipe the member and seed again");
            }
            return BootState.PENDING;
        }
        for (final SeedRecord.Snapshot s : record.snapshots()) {
            boolean covered = false;
            for (final RecordingLog.Entry e : others) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.serviceId == s.serviceId()
                        && e.logPosition >= record.logPosition()) {
                    covered = true;
                    break;
                }
            }
            if (!covered) {
                throw new Refused(APPLIED_FILE + " at " + record.logPosition() + ": no valid local snapshot of service "
                        + s.serviceId() + " at or above it; Aeron would replicate the seed again: wipe the member"
                        + " and seed again");
            }
        }
        boolean term = false;
        for (final RecordingLog.Entry e : others) {
            term |= e.type == RecordingLog.ENTRY_TYPE_TERM && e.isValid;
        }
        if (!term) {
            // Aeron appends a seeded member's first TERM entry only at the next election: until then recording.log
            // names none of the log this member recorded and acknowledged since the seed, and a restart would
            // recover from its snapshot alone, forgetting acknowledged entries (the cluster could lose a committed
            // entry if the leader failed next). A seeded member that stopped before any election is wiped and seeded
            // again.
            throw new Refused(APPLIED_FILE + ": recording.log has no TERM entry yet (no election since the seed), so"
                    + " the log this member acknowledged since the seed is not recoverable: wipe the member and seed"
                    + " again");
        }
        return BootState.APPLIED;
    }

    /**
     * First thing in the service's {@code onStart}, before the image is loaded: a pending seed must have been
     * replicated (its snapshot entries in {@code recording.log} and an image handed to the service). Then the seed
     * file is renamed to {@link #APPLIED_FILE}.
     *
     * @param snapshotLoaded whether the container handed the service a snapshot image
     * @return true when this call applied a pending seed, false when there was none
     * @throws Refused when a pending seed was not replicated: the member must not start
     */
    public static boolean afterReplication(final File clusterDir, final int memberId, final boolean snapshotLoaded)
            throws IOException {
        final File seedFile = new File(clusterDir, SEED_FILE);
        if (!seedFile.exists()) {
            return false;
        }
        final SeedRecord record = readFileRecord(seedFile);
        if (record.targetMemberId() != memberId) {
            throw new Refused(SEED_FILE + " is for member " + record.targetMemberId() + "; this is member " + memberId);
        }
        final List<String> missing = new ArrayList<>();
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            for (final SeedRecord.Snapshot s : record.snapshots()) {
                boolean found = false;
                for (final RecordingLog.Entry e : log.entries()) {
                    if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.serviceId == s.serviceId()
                            && e.logPosition == record.logPosition()
                            && e.leadershipTermId == record.leadershipTermId()) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    missing.add(Integer.toString(s.serviceId()));
                }
            }
        }
        if (!missing.isEmpty() || !snapshotLoaded) {
            throw new Refused("the seed's snapshot at " + record.logPosition() + " from "
                    + record.sourceArchiveEndpoint() + " was not replicated ("
                    + (missing.isEmpty() ? "no snapshot image was handed to the service"
                    : "no local snapshot of service(s) " + missing)
                    + "): the member refuses to start without it; the next start retries the copy, or wipe the member"
                    + " and seed again");
        }
        Files.move(seedFile.toPath(), new File(clusterDir, APPLIED_FILE).toPath(), StandardCopyOption.ATOMIC_MOVE);
        forceDirectory(clusterDir.toPath());
        System.out.println("[SEED] applied: member " + memberId + " restored the snapshot at " + record.logPosition()
                + " term " + record.leadershipTermId() + " of member " + record.sourceMemberId() + " ("
                + record.sourceArchiveEndpoint() + ")");
        return true;
    }

    static SeedRecord readFileRecord(final File file) {
        final String text;
        try {
            if (Files.size(file.toPath()) > SeedRecord.MAX_BYTES) {
                throw new Refused(file + " is larger than " + SeedRecord.MAX_BYTES + " bytes");
            }
            text = Files.readString(file.toPath(), StandardCharsets.US_ASCII);
        } catch (final IOException e) {
            throw new Refused("cannot read " + file + ": " + e, e);
        }
        try {
            return SeedRecord.parse(text, true);
        } catch (final IllegalArgumentException bad) {
            throw new Refused(file + " is not a valid seed record: " + bad.getMessage(), bad);
        }
    }

    /** Null when {@code standby} is exactly the record's entries (valid, every field equal), else the difference. */
    private static String standbyMismatch(final SeedRecord record, final List<RecordingLog.Entry> standby) {
        if (standby.size() != record.snapshots().size()) {
            return standby.size() + " entries, the seed names " + record.snapshots().size();
        }
        final Map<Integer, RecordingLog.Entry> byService = new HashMap<>();
        for (final RecordingLog.Entry e : standby) {
            if (byService.put(e.serviceId, e) != null) {
                return "service " + e.serviceId + " twice";
            }
        }
        for (final SeedRecord.Snapshot s : record.snapshots()) {
            final RecordingLog.Entry e = byService.get(s.serviceId());
            if (e == null) {
                return "no entry for service " + s.serviceId();
            }
            if (!e.isValid || e.recordingId != s.recordingId() || e.leadershipTermId != record.leadershipTermId()
                    || e.termBaseLogPosition != record.termBaseLogPosition() || e.logPosition != record.logPosition()
                    || e.timestamp != record.timestamp()
                    || !Objects.equals(e.archiveEndpoint, record.sourceArchiveEndpoint())) {
                return "service " + s.serviceId() + ": " + e;
            }
        }
        return null;
    }

    private static String describe(final List<RecordingLog.Entry> entries) {
        final StringBuilder sb = new StringBuilder();
        for (final RecordingLog.Entry e : entries) {
            sb.append(sb.length() == 0 ? "" : ", ").append("{index=").append(e.entryIndex).append(" type=")
                    .append(e.type).append(" recordingId=").append(e.recordingId).append(" leadershipTermId=")
                    .append(e.leadershipTermId).append(" logPosition=").append(e.logPosition).append(" serviceId=")
                    .append(e.serviceId).append(e.archiveEndpoint == null ? "" : " archiveEndpoint=" + e.archiveEndpoint)
                    .append(" isValid=").append(e.isValid).append('}');
        }
        return sb.toString();
    }

    private static void writeForced(final Path file, final String text) throws IOException {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            final ByteBuffer b = ByteBuffer.wrap(text.getBytes(StandardCharsets.US_ASCII));
            while (b.hasRemaining()) {
                ch.write(b);
            }
            ch.force(true);
        }
    }

    private static void forceDirectory(final Path dir) throws IOException {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        }
    }

    // ------------------------------------------------------------------------------------------------- the source

    /** The writer's Aeron client: a private embedded driver (dev, demo) or the host's external one (C13). */
    public record Driver(boolean embedded, String aeronDir) {
        public static Driver embeddedDriver() {
            return new Driver(true, null);
        }

        public static Driver external(final String aeronDir) {
            return new Driver(false, Objects.requireNonNull(aeronDir, "aeronDir"));
        }
    }

    /**
     * The source archive over its UDP control channel: a control session only (catalog listings), the response
     * channel on {@code localHost}, presenting {@code credentials}.
     */
    public static final class ArchiveSource implements Source {
        private final MediaDriver driver;
        private final File driverDir;
        private final Aeron aeron;
        private final AeronArchive archive;

        private ArchiveSource(final MediaDriver driver, final File driverDir, final Aeron aeron,
                              final AeronArchive archive) {
            this.driver = driver;
            this.driverDir = driverDir;
            this.aeron = aeron;
            this.archive = archive;
        }

        /**
         * @throws RuntimeException (an Aeron or archive exception) when the driver, the archive or the credential
         *                          fails within {@code timeoutMs}
         */
        public static ArchiveSource connect(final String endpoint, final String localHost, final Driver mode,
                                            final CredentialsSupplier credentials, final long timeoutMs)
                throws IOException {
            SeedRecord.checkEndpoint(endpoint);
            Objects.requireNonNull(credentials, "credentials");
            MediaDriver driver = null;
            File driverDir = null;
            Aeron aeron = null;
            AeronArchive archive = null;
            try {
                final String aeronDir;
                if (mode.embedded()) {
                    driverDir = Files.createTempDirectory("seed-from-peer-driver-").toFile();
                    aeronDir = new File(driverDir, "aeron").getAbsolutePath();
                    driver = MediaDriver.launch(new MediaDriver.Context()
                            .aeronDirectoryName(aeronDir)
                            .threadingMode(ThreadingMode.SHARED)
                            .dirDeleteOnStart(true)
                            .dirDeleteOnShutdown(true));
                } else {
                    aeronDir = mode.aeronDir();
                }
                aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir).driverTimeoutMs(timeoutMs));
                archive = AeronArchive.connect(new AeronArchive.Context()
                        .aeron(aeron)
                        .ownsAeronClient(false)
                        .controlRequestChannel("aeron:udp?endpoint=" + endpoint)
                        .controlResponseChannel("aeron:udp?endpoint=" + localHost + ":0")
                        .credentialsSupplier(credentials)
                        .messageTimeoutNs(TimeUnit.MILLISECONDS.toNanos(timeoutMs)));
                return new ArchiveSource(driver, driverDir, aeron, archive);
            } catch (final RuntimeException e) {
                CloseHelper.quietCloseAll(archive, aeron, driver);
                if (driverDir != null) {
                    IoUtil.delete(driverDir, true);
                }
                throw e;
            }
        }

        @Override
        public SourceRecording recording(final long recordingId) {
            final SourceRecording[] found = {null};
            final int n = archive.listRecording(recordingId, (controlSessionId, correlationId, id, startTimestamp,
                    stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                    mtuLength, sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) ->
                    found[0] = new SourceRecording(id, startPosition, stopPosition, initialTermId, sessionId,
                            streamId, mtuLength, termBufferLength, segmentFileLength, strippedChannel));
            return n == 0 ? null : found[0];
        }

        @Override
        public List<SourceRecording> recordingsAbove(final long recordingId) {
            final List<SourceRecording> out = new ArrayList<>();
            long from = recordingId + 1;
            while (true) {
                final List<SourceRecording> page = new ArrayList<>();
                archive.listRecordings(from, LIST_PAGE, (controlSessionId, correlationId, id, startTimestamp,
                        stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength,
                        termBufferLength, mtuLength, sessionId, streamId, strippedChannel, originalChannel,
                        sourceIdentity) ->
                        page.add(new SourceRecording(id, startPosition, stopPosition, initialTermId, sessionId,
                                streamId, mtuLength, termBufferLength, segmentFileLength, strippedChannel)));
                out.addAll(page);
                if (page.size() < LIST_PAGE) {
                    return out;
                }
                from = page.get(page.size() - 1).recordingId() + 1;
            }
        }

        @Override
        public void close() {
            CloseHelper.quietCloseAll(archive, aeron, driver);
            if (driverDir != null) {
                IoUtil.delete(driverDir, true);
            }
        }
    }
}
