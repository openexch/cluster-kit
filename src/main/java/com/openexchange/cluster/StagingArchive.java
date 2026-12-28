// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.codecs.RecordingSignal;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.security.CredentialsSupplier;
import org.agrona.CloseHelper;
import org.agrona.concurrent.YieldingIdleStrategy;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * A quiescent copy of a live node's archive, on real disk, built by Aeron
 * replication rather than by copying files.
 *
 * <p>Why replication and not {@code cp}: an Aeron snapshot is a set of recordings
 * inside a LIVE archive, and the cluster log is a segment file still being
 * appended. Reading those files out from under a running archive is a race
 * against the recorder. Replication asks the source archive to replay a bounded
 * range into this one, so what lands here is a consistent copy the source agreed
 * to hand over.
 *
 * <p><b>The staging archive is deliberately persistent.</b> Aeron's
 * {@link io.aeron.archive.client.ReplicationParams} has a stop position but no
 * START position: a replication begins either at the source recording's start or
 * at the destination recording's stop position. Chaining bundles (each covering
 * {@code previousPosition..snapshotPosition}) therefore requires a destination
 * recording that persists between runs and gets extended. A fresh staging
 * archive each time could only ever re-copy the whole log.
 *
 * <p>That makes staging retention a real obligation rather than an afterthought,
 * and it has two halves. Once a range is durable in S3 the log segments below it
 * are reclaimable with the same {@code purgeSegments} call the live archives use
 * ({@link #purgeBelow}). Separately, every capture replicates a fresh copy of the
 * snapshot recordings, which are pure scratch and must be deleted outright
 * ({@link #purgeRecording}) - purging segments below a position cannot remove a
 * catalog entry, so left to the first mechanism alone they accumulate one set per
 * capture for the life of the cluster. Without both halves this directory grows
 * for as long as the cluster runs.
 *
 * <p>It lives on disk on purpose. The whole point of the exercise is to stop the
 * ledger's durability from depending on tmpfs, so staging it back into tmpfs
 * would reproduce the failure it exists to prevent.
 */
public final class StagingArchive implements AutoCloseable {

    /** Segment size matches the live core archive, so purge arithmetic agrees. */
    private static final int SEGMENT_FILE_LENGTH = 64 * 1024 * 1024;

    /**
     * The term of an archive's local control channel. A client's session takes two logs of three terms each in the
     * driver's directory, which is memory, so the term is short: an eighth of it holds the longest message with room.
     * It also says how long a client may leave the archive's line a second unread ({@link ArchiveSessions}): half the
     * term, about 34 minutes.
     */
    public static final int LOCAL_CONTROL_TERM_LENGTH = 256 * 1024;
    public static final String LOCAL_CONTROL_CHANNEL = "aeron:ipc?term-length=" + LOCAL_CONTROL_TERM_LENGTH;

    private static final long REPLICATION_TIMEOUT_NS = TimeUnit.MINUTES.toNanos(10);

    /** Recordings fetched per listRecordings call while sweeping. */
    private static final int LIST_BATCH = 100;

    private final ArchivingMediaDriver mediaDriver;
    private final AeronArchive.Context client;
    private AeronArchive archive;
    private final File archiveDir;
    /** Holds the archive lock for as long as this staging archive is open. */
    private final ArchiveBoot.TailReport boot;

    /**
     * The replication currently being awaited.
     *
     * <p>Signals are routed here through the archive Context rather than a
     * standalone adapter for a load-bearing reason: EVERY archive call that waits
     * for a response drains the same control subscription, so a {@code
     * listRecording} issued mid-replication would silently consume the terminal
     * signal an adapter was waiting for. The context consumer is the only place
     * that sees all of them.
     */
    private final ReplicationOutcome outcome;

    private StagingArchive(final ArchivingMediaDriver mediaDriver, final AeronArchive.Context client,
                           final AeronArchive archive, final File archiveDir, final ReplicationOutcome outcome,
                           final ArchiveBoot.TailReport boot) {
        this.mediaDriver = mediaDriver;
        this.client = client;
        this.archive = archive;
        this.archiveDir = archiveDir;
        this.outcome = outcome;
        this.boot = boot;
    }

    /**
     * Launch an isolated archive under {@code stagingRoot}, with its own embedded
     * media driver and Aeron directory.
     *
     * <p>Isolation is the point: this process must never attach to a live node's
     * media driver. A capture run that wedged a node's driver would take down the
     * very ledger it is protecting, so it gets its own everything, and SHARED
     * threading because throughput here is irrelevant next to not competing for
     * the cores the engines busy-spin on.
     *
     * <p>The archive passes {@link ArchiveBoot#prepare} first, like every archive the engines launch: record
     * checksums, the profile's sync level, the tail repair after a hard stop of a capture run.</p>
     *
     * <p>The source is a member archive, which admits a remote session only with a credential its authenticator
     * accepts. Replication is a session the STAGING archive opens to the source, through its
     * {@code archiveClientContext}, so that context presents {@code sourceCredentials}; there is no uncredentialed
     * staging archive.</p>
     *
     * @param stagingRoot       directory holding {@code aeron/} and {@code archive/}
     * @param sourceCredentials what the staging archive presents to the source archive when it replicates from it
     *                          (a credential of a class the member archive admits as a reader); required
     * @throws ArchiveBoot.Refused  when the durability settings ({@link ArchiveDurability#fromEnv()}) are missing or
     *                              the staging archive cannot be prepared (exit 78)
     * @throws NullPointerException when {@code sourceCredentials} is null, before anything is launched
     */
    public static StagingArchive launch(final File stagingRoot, final CredentialsSupplier sourceCredentials) {
        return launch(stagingRoot, ArchiveDurability.fromEnv(), sourceCredentials);
    }

    /**
     * As {@link #launch(File, CredentialsSupplier)} with explicit durability settings (a tool that read its profile
     * itself).
     */
    public static StagingArchive launch(final File stagingRoot, final ArchiveDurability durability,
                                        final CredentialsSupplier sourceCredentials) {
        java.util.Objects.requireNonNull(sourceCredentials,
                "sourceCredentials: a member archive admits no replication session without one");
        final File aeronDir = new File(stagingRoot, "aeron");
        final File archiveDir = new File(stagingRoot, "archive");
        //noinspection ResultOfMethodCallIgnored
        archiveDir.mkdirs();

        // EPHEMERAL port. Nothing dials this archive: the client attaches over
        // the IPC local channel below, and replication is initiated BY us TO the
        // source. A fixed port would only create a collision to reason about
        // between two clusters' captures, and "they never run at the same time"
        // is an assumption that ages badly.
        final String control = "aeron:udp?endpoint=localhost:0";

        final MediaDriver.Context driverContext = new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.getAbsolutePath())
                .threadingMode(ThreadingMode.SHARED)
                .sharedIdleStrategy(new YieldingIdleStrategy())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .spiesSimulateConnection(true);

        final Archive.Context archiveContext = new Archive.Context()
                .aeronDirectoryName(aeronDir.getAbsolutePath())
                .archiveDir(archiveDir)
                .controlChannel(control)
                .localControlChannel(LOCAL_CONTROL_CHANNEL)
                // Where the SOURCE archive sends the replayed data. Ephemeral
                // port: nothing dials us, we dial out and tell them where to reply.
                .replicationChannel("aeron:udp?endpoint=localhost:0")
                // The client this archive opens to the SOURCE archive for every replication: it presents the
                // caller's credential (Aeron clones this context per replication session).
                .archiveClientContext(new AeronArchive.Context().credentialsSupplier(sourceCredentials))
                .recordingEventsEnabled(false)
                .threadingMode(ArchiveThreadingMode.SHARED)
                .segmentFileLength(SEGMENT_FILE_LENGTH)
                .deleteArchiveOnStart(false);

        final ReplicationOutcome outcome = new ReplicationOutcome();

        final ArchiveBoot.TailReport boot = ArchiveBoot.prepare(archiveContext, ArchiveRole.STAGING, durability,
                "staging", BuildInfo.of(StagingArchive.class), System.out::println);
        ArchivingMediaDriver mediaDriver = null;
        AeronArchive archive = null;
        try {
            mediaDriver = ArchivingMediaDriver.launch(driverContext, archiveContext);
            boot.verifyAfterLaunch(archiveContext, durability.archiveLevel(ArchiveRole.STAGING));
            final AeronArchive.Context client = new AeronArchive.Context()
                    .controlRequestChannel(archiveContext.localControlChannel())
                    .controlResponseChannel(archiveContext.localControlChannel())
                    .aeronDirectoryName(aeronDir.getAbsolutePath())
                    // Registered before connect so no signal can be dispatched
                    // before there is somebody to receive it.
                    .recordingSignalConsumer((controlSessionId, correlationId, recordingId,
                                              subscriptionId, position, signal) ->
                            outcome.onSignal(correlationId, recordingId, position, signal));
            archive = AeronArchive.connect(client.clone());
            return new StagingArchive(mediaDriver, client, archive, archiveDir, outcome, boot);
        } catch (final RuntimeException e) {
            CloseHelper.quietClose(archive);
            CloseHelper.quietClose(mediaDriver);
            boot.close();
            throw e;
        }
    }

    /** The client of this archive; a new one when its session ended while a long copy of files asked it nothing. */
    public AeronArchive archive() {
        if (!ArchiveSessions.read(archive)) {
            CloseHelper.quietClose(archive);
            archive = AeronArchive.connect(client.clone());
            ArchiveSessions.reopened();
        }
        return archive;
    }

    public File archiveDir() {
        return archiveDir;
    }

    /**
     * Pull a range of a source recording into this archive and block until the
     * source says it is done.
     *
     * @param srcControlChannel the live archive's UDP control channel
     * @param srcRecordingId    recording to copy
     * @param dstRecordingId    existing local recording to EXTEND, or
     *                          {@link io.aeron.Aeron#NULL_VALUE} to create one.
     *                          Extending is how bundles chain: the copy resumes
     *                          exactly where the previous bundle ended.
     * @param stopPosition      position to stop at, or
     *                          {@link AeronArchive#NULL_POSITION} for the whole
     *                          recording (correct for a completed snapshot, wrong
     *                          for a live log, which would never finish)
     * @return the local recording id holding the copy
     */
    public long replicate(final String srcControlChannel, final long srcRecordingId,
                          final long dstRecordingId, final long stopPosition) {
        final io.aeron.archive.client.ReplicationParams params =
                new io.aeron.archive.client.ReplicationParams()
                        .dstRecordingId(dstRecordingId)
                        .stopPosition(stopPosition);

        // The archive stamps every replication signal with the replication id it
        // returns here, so this is the only reliable way to tell THIS replication's
        // completion from the previous one's. Matching on the destination recording
        // id instead would conflate two copies into the same archive.
        final long replicationId = archive().replicate(srcRecordingId,
                AeronArchive.Configuration.CONTROL_STREAM_ID_DEFAULT, srcControlChannel, params);
        outcome.await(replicationId, dstRecordingId);

        final long deadline = System.nanoTime() + REPLICATION_TIMEOUT_NS;
        final YieldingIdleStrategy idle = new YieldingIdleStrategy();
        while (!outcome.isComplete()) {
            if (archive.pollForRecordingSignals() == 0) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("[BUNDLE] replication of recording "
                            + srcRecordingId + " did not finish within "
                            + TimeUnit.NANOSECONDS.toMinutes(REPLICATION_TIMEOUT_NS) + " minutes"
                            + " (last position " + outcome.position() + ")");
                }
                idle.idle();
            } else {
                idle.reset();
            }
        }

        return outcome.recordingId();
    }

    /**
     * Reclaim staging segments below {@code position}. Call this only for ranges
     * already durable and checksummed in S3 — this is the staging mirror of the
     * live archive's housekeeping, and without it the staging directory grows for
     * the life of the cluster.
     *
     * @return count of segment files purged
     */
    public long purgeBelow(final long recordingId, final long position) {
        final long[] descriptor = new long[3]; // startPosition, segmentFileLength, termBufferLength
        final int found = archive().listRecording(recordingId,
                (controlSessionId, correlationId, id, startTimestamp, stopTimestamp,
                 startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                 mtuLength, sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) -> {
                    descriptor[0] = startPosition;
                    descriptor[1] = segmentFileLength;
                    descriptor[2] = termBufferLength;
                });
        if (found == 0) {
            return 0;
        }

        final long newStart = AeronArchive.segmentFileBasePosition(
                descriptor[0], position, (int) descriptor[2], (int) descriptor[1]);
        if (newStart <= descriptor[0]) {
            return 0;
        }
        return archive().purgeSegments(recordingId, newStart);
    }

    /**
     * Delete a staged recording outright, segments and catalog entry.
     *
     * <p>For the snapshot recordings, not the log. A snapshot replicates whole
     * into staging only so its files can be copied into the bundle; once that
     * copy is made nothing reads the staged original again. The log is the
     * opposite: it is the chain anchor, it gets EXTENDED by the next capture, and
     * deleting it would restart the chain from the source's own start. So this
     * takes a recording id rather than deriving one, and the caller is expected
     * to pass a snapshot's.
     *
     * <p>Distinct from {@link #purgeBelow}, which reclaims a prefix of a
     * recording that stays. Purging segments below a position can never remove
     * the catalog entry, so a per-capture snapshot copy left to that method would
     * accumulate one entry per capture forever.
     *
     * @return count of segment files deleted
     */
    public long purgeRecording(final long recordingId) {
        return archive().purgeRecording(recordingId);
    }

    /**
     * Delete every staged recording except the one to keep, and report which.
     *
     * <p>A sweep rather than a list of what this run created, because the two are
     * not the same set and the difference is exactly the interesting case. A
     * capture that dies between replicating a snapshot and copying it out - a
     * crash, a kill, a timeout - leaves recordings nobody holds a reference to
     * any more. Deleting only what the current run made would leave those
     * orphans, and they are indistinguishable from a leak because that is what
     * they are.
     *
     * <p>Safe because of what a staging archive contains: one log recording,
     * which is the chain anchor and is passed in as {@code keepRecordingId}, plus
     * snapshot copies that exist only to be copied into a bundle and are never
     * read again. There is no third kind. A chain that has to start over - a
     * re-formed or reseeded source - is refused by {@code BundleCapture} rather
     * than continued, so a second live chain never shares this directory.
     *
     * @param keepRecordingId the log chain anchor; pass {@link Aeron#NULL_VALUE}
     *                        only when there is no chain yet
     * @return ids actually deleted, for the caller to report
     */
    public List<Long> purgeAllExcept(final long keepRecordingId) {
        final List<Long> found = new ArrayList<>();
        long from = 0;
        while (true) {
            final int before = found.size();
            final long start = from;
            final int count = archive().listRecordings(start, LIST_BATCH,
                    (controlSessionId, correlationId, id, startTimestamp, stopTimestamp,
                     startPosition, stopPosition, initialTermId, segmentFileLength,
                     termBufferLength, mtuLength, sessionId, streamId, strippedChannel,
                     originalChannel, sourceIdentity) -> found.add(id));
            if (count == 0 || found.size() == before) {
                break;
            }
            from = found.get(found.size() - 1) + 1;
        }

        final List<Long> deleted = new ArrayList<>();
        for (final long id : found) {
            if (id == keepRecordingId) {
                continue;
            }
            archive().purgeRecording(id);
            deleted.add(id);
        }
        return deleted;
    }

    /**
     * The fields of a recording descriptor that describe the DATA, as opposed to the session that
     * happened to record it. This is what a bundle has to carry: segment files state none of it, and
     * the catalog entry that does is deleted by {@link #purgeAllExcept} moments after the files are
     * copied out. Timestamps, control session and correlation ids are deliberately absent — they
     * describe this capture's own recording session and mean nothing on the other side.
     */
    public record Descriptor(long recordingId, long startPosition, long stopPosition,
                             int initialTermId, int segmentFileLength, int termBufferLength,
                             int mtuLength, int sessionId, int streamId,
                             String strippedChannel, String originalChannel, String sourceIdentity) {
    }

    /** Descriptor of a local recording, or null if the catalog has no valid entry for it. */
    public Descriptor describe(final long recordingId) {
        final Descriptor[] found = {null};
        archive().listRecording(recordingId,
                (controlSessionId, correlationId, id, startTimestamp, stopTimestamp,
                 startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                 mtuLength, sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) ->
                        found[0] = new Descriptor(id, startPosition, stopPosition, initialTermId,
                                segmentFileLength, termBufferLength, mtuLength, sessionId, streamId,
                                strippedChannel, originalChannel, sourceIdentity));
        return found[0];
    }

    /** Stop position of a local recording, or -1 if it does not exist. */
    public long stopPosition(final long recordingId) {
        final long[] stop = {-1};
        archive().listRecording(recordingId,
                (controlSessionId, correlationId, id, startTimestamp, stopTimestamp,
                 startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                 mtuLength, sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) ->
                        stop[0] = stopPosition);
        return stop[0];
    }

    @Override
    public void close() {
        CloseHelper.quietClose(archive);
        CloseHelper.quietClose(mediaDriver);
        boot.close();
    }

    /**
     * Tracks one replication to completion.
     *
     * <p>Completion is a SIGNAL, not a position comparison. A replication that is
     * merged, stopped or deleted has finished in ways a position check would miss,
     * and treating "position reached" as done would let a bundle be written from a
     * copy the source had abandoned.
     */
    private static final class ReplicationOutcome {
        private long replicationId = io.aeron.Aeron.NULL_VALUE;
        private long recordingId = io.aeron.Aeron.NULL_VALUE;
        private long position = -1;
        private boolean complete;

        /** Arm for one replication; every earlier one's signals become noise. */
        void await(final long replicationId, final long dstRecordingId) {
            this.replicationId = replicationId;
            this.recordingId = dstRecordingId;
            this.position = -1;
            this.complete = false;
        }

        void onSignal(final long signalCorrelationId, final long signalRecordingId,
                      final long signalPosition, final RecordingSignal signal) {
            if (signalCorrelationId != replicationId) {
                return; // a different replication's signal
            }
            if (signalRecordingId != io.aeron.Aeron.NULL_VALUE) {
                recordingId = signalRecordingId;
            }
            // REPLICATE_END carries NULL_POSITION, so the last real position must
            // survive it - it is what the caller checks the copy reached.
            if (signalPosition >= 0) {
                position = signalPosition;
            }
            if (signal == RecordingSignal.DELETE) {
                throw new IllegalStateException(
                        "[BUNDLE] source deleted recording " + signalRecordingId
                                + " during replication");
            }
            // REPLICATE_END is the terminal signal, emitted when the session closes.
            // STOP and SYNC are milestones a bounded copy passes through on the way,
            // and treating either as completion would return a partial recording.
            if (signal == RecordingSignal.REPLICATE_END) {
                complete = true;
            }
        }

        boolean isComplete() {
            return complete;
        }

        long recordingId() {
            return recordingId;
        }

        long position() {
            return position;
        }
    }
}
