// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.testkit;

import io.aeron.CommonContext;
import io.aeron.ExclusivePublication;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import io.aeron.cluster.RecordingLog;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;

import java.io.File;
import java.util.concurrent.TimeUnit;

/** A member's two directories: {@code archive} with a real recording of a log, and {@code cluster} beside it. */
public final class MemberLogFixture implements AutoCloseable {
    public static final int SEGMENT = 128 * 1024;
    private static final int STREAM = 100;
    private static final String CHANNEL = "aeron:ipc?term-length=64k";
    public final File archiveDir;
    public final File clusterDir;
    private final ArchivingMediaDriver driver;
    private final AeronArchive archive;
    private ExclusivePublication pub;
    private ClusterLogWriter log;
    private long recording = -1;

    /** The archive runs and has no recording, as before the first election of a new member. */
    public MemberLogFixture(final File base) {
        archiveDir = new File(base, "archive");
        clusterDir = new File(base, "cluster");
        if (!clusterDir.mkdirs()) {
            throw new IllegalStateException(clusterDir + " cannot be made");
        }
        final String aeron = CommonContext.generateRandomDirName();
        final String control = "aeron:ipc?term-length=64k";
        driver = ArchivingMediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(aeron)
                        .threadingMode(ThreadingMode.SHARED).dirDeleteOnShutdown(true),
                new Archive.Context().aeronDirectoryName(aeron).archiveDir(archiveDir).localControlChannel(control)
                        .controlChannelEnabled(false).recordingEventsEnabled(false)
                        .archiveClientContext(new AeronArchive.Context().controlResponseChannel(control))
                        .replicationChannel("aeron:udp?endpoint=localhost:0").segmentFileLength(SEGMENT)
                        .threadingMode(ArchiveThreadingMode.SHARED));
        archive = AeronArchive.connect(new AeronArchive.Context().aeronDirectoryName(aeron)
                .controlRequestChannel(control).controlResponseChannel(control));
    }

    /** The log of term 1 begins at 0. */
    public void open() {
        pub = archive.addRecordedExclusivePublication(CHANNEL, STREAM);
        log = new ClusterLogWriter(pub).leadershipTermId(1);
        event(1, 0);
        recorded();
        recording = RecordingPos.getRecordingId(archive.context().aeron().countersReader(), counter());
        try (RecordingLog r = new RecordingLog(clusterDir, true)) {
            r.appendTerm(recording, 1, 0, 1);
        }
    }

    public long recording() {
        return recording;
    }

    private int counter() {
        return RecordingPos.findCounterIdBySession(archive.context().aeron().countersReader(), pub.sessionId(),
                archive.archiveId());
    }

    private void recorded() {
        final long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        int id;
        while ((id = counter()) < 0 || archive.context().aeron().countersReader().getCounterValue(id) < log.position()) {
            if (System.nanoTime() - until > 0) {
                throw new IllegalStateException("the log is not recorded");
            }
            Thread.onSpinWait();
        }
    }

    /** {@code count} entries of the current term; the end of the last one. */
    public long entries(final int count) {
        for (int i = 0; i < count; i++) {
            log.message(1, i, new byte[100]);
        }
        recorded();
        return log.position();
    }

    private void event(final long term, final long base) {
        log.newLeadershipTerm(term, 0, base, 0, 7, TimeUnit.MILLISECONDS, 1);
        log.leadershipTermId(term);
    }

    /** The event of {@code term} at the end of the log; its end. */
    public long begin(final long term) {
        event(term, log.position());
        recorded();
        return log.position();
    }

    /** Entries until the event of the next term does not fit before the end of the term buffer. */
    public long entriesUntilPadding() {
        while (log.termRemaining() > 160) {
            log.message(1, 0, new byte[0]);
        }
        while (log.termRemaining() > 64) {
            log.message(1, 0, new byte[0]);
        }
        recorded();
        return log.position();
    }

    /** As {@link #begin}, when the event is written behind padding. */
    public long beginBehindPadding(final long term) {
        try {
            event(term, log.position());
        } catch (final IllegalStateException rotated) {
            log.leadershipTermId(term); // written in the next term buffer; only the writer's own check fails
        }
        recorded();
        return log.position();
    }

    /** The consensus module's part of a cut: the archive cuts the log and the end of {@code term} is written. */
    public void cut(final long term, final long position) {
        stop();
        archive.truncateRecording(recording, position);
        end(term, position);
    }

    /** Where the log ends. */
    public long end() {
        return pub.isClosed() ? archive.getStopPosition(recording) : log.position();
    }

    /** The recording ends, as at every election and at the end of the process. */
    public void stop() {
        pub.close();
        while (archive.getStopPosition(recording) == AeronArchive.NULL_POSITION) {
            Thread.onSpinWait();
        }
    }

    /** The log goes on where it was cut or stopped, with entries of {@code term}. */
    public void goOn(final long term, final long position) {
        final String at = new io.aeron.ChannelUriStringBuilder(CHANNEL)
                .initialPosition(position, initialTermId(), 64 * 1024).build();
        pub = archive.context().aeron().addExclusivePublication(at, STREAM);
        archive.extendRecording(recording, io.aeron.ChannelUri.addSessionId(CHANNEL, pub.sessionId()), STREAM,
                io.aeron.archive.codecs.SourceLocation.LOCAL);
        log = new ClusterLogWriter(pub).leadershipTermId(term);
        while (!pub.isConnected()) {
            Thread.onSpinWait();
        }
    }

    private int initialTermId() {
        final int[] id = new int[1];
        archive.listRecording(recording, (a, b, c, d, e, f, g, initialTermId, i, j, k, l, m, n, o, p) ->
                id[0] = initialTermId);
        return id[0];
    }

    /** Every whole segment below {@code position} is purged. */
    public void purge(final long position) {
        archive.purgeSegments(recording, position / SEGMENT * SEGMENT);
    }

    public void file(final long term, final long base) {
        try (RecordingLog r = new RecordingLog(clusterDir, false)) {
            r.appendTerm(recording, term, base, 1);
        }
    }

    public void end(final long term, final long position) {
        try (RecordingLog r = new RecordingLog(clusterDir, false)) {
            r.commitLogPosition(term, position);
        }
    }

    public void snapshot(final long term, final long position) {
        try (RecordingLog r = new RecordingLog(clusterDir, false)) {
            r.appendSnapshot(recording, term, 0, position, 1, 0);
            r.appendSnapshot(recording, term, 0, position, 1, -1);
        }
    }

    @Override
    public void close() {
        archive.close();
        driver.close();
    }
}
