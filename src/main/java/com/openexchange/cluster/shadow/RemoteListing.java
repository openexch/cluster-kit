// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.archive.client.RecordingDescriptorConsumer;
import io.aeron.archive.client.RecordingDescriptorPoller;
import io.aeron.exceptions.TimeoutException;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NanoClock;

import java.util.function.BooleanSupplier;

/**
 * Lists the recordings of ANOTHER node's archive within fixed bounds. {@link AeronArchive#listRecordingsForUri} is not
 * bounded as a whole: its timeout starts again with every descriptor and is not looked at while frames keep coming. Here
 * one deadline covers every page, and the whole listing holds at most {@link #MAX_DESCRIPTORS} descriptors with
 * channels of at most {@link #MAX_CHANNEL_LENGTH} characters, in ascending recording ids. A listing outside a bound
 * throws: the caller drops what it collected and closes the client. It is never cut short and used.
 */
final class RemoteListing {

    /** Far above what one archive holds: retention keeps at most 1 000 shadows, an archive one attestation marker. */
    static final int MAX_DESCRIPTORS = 10_000;
    /** Far above a shadow or marker channel. */
    static final int MAX_CHANNEL_LENGTH = 4_096;

    private RemoteListing() {
    }

    /**
     * @param client     a client only the calling thread uses; close it when this throws
     * @param deadlineNs on {@code clock}
     * @param running    read between polls: once false the listing ends, so a close waits for no archive that is gone
     * @throws TimeoutException when the listing is not complete by {@code deadlineNs}
     * @throws ArchiveException when the archive's answer is outside a bound, it went away, or the caller stops
     */
    static void list(final AeronArchive client, final String channelFragment, final int streamId,
                     final NanoClock clock, final long deadlineNs, final BooleanSupplier running,
                     final RecordingDescriptorConsumer consumer) {
        final RecordingDescriptorPoller poller = client.recordingDescriptorPoller();
        final IdleStrategy idle = client.context().idleStrategy();
        final Bounds bounds = new Bounds(consumer);
        while (true) {
            final int before = bounds.count;
            final long correlationId = client.context().aeron().nextCorrelationId();
            if (!client.archiveProxy().listRecordingsForUri(bounds.nextId, ShadowCatalog.DEFAULT_LIST_BATCH,
                    channelFragment, streamId, correlationId, client.controlSessionId())) {
                throw new ArchiveException("failed to send the listing request");
            }
            poller.reset(correlationId, ShadowCatalog.DEFAULT_LIST_BATCH, bounds);
            idle.reset();
            do {
                final int fragments = poller.poll();
                if (bounds.broken != null) {
                    throw new ArchiveException("listing refused: " + bounds.broken);
                }
                if (poller.isDispatchComplete()) {
                    break;
                }
                if (!running.getAsBoolean()) {
                    throw new ArchiveException("stopped while listing");
                }
                if (clock.nanoTime() - deadlineNs >= 0) {
                    throw new TimeoutException("the listing was not complete at its deadline (" + bounds.count
                            + " descriptors so far)");
                }
                if (Thread.currentThread().isInterrupted()) {
                    throw new ArchiveException("interrupted while listing");
                }
                if (fragments == 0) {
                    if (!poller.subscription().isConnected()) {
                        throw new ArchiveException("the archive went away while listing");
                    }
                    idle.idle();
                }
            } while (true);
            if (bounds.count - before < ShadowCatalog.DEFAULT_LIST_BATCH) {
                return;
            }
        }
    }

    /** Passes descriptors on while they are inside the bounds. A poller's callback cannot throw to its caller. */
    private static final class Bounds implements RecordingDescriptorConsumer {
        private final RecordingDescriptorConsumer consumer;
        long nextId;
        int count;
        String broken;

        Bounds(final RecordingDescriptorConsumer consumer) {
            this.consumer = consumer;
        }

        @Override
        public void onRecordingDescriptor(final long controlSessionId, final long correlationId,
                                          final long recordingId, final long startTimestamp, final long stopTimestamp,
                                          final long startPosition, final long stopPosition, final int initialTermId,
                                          final int segmentFileLength, final int termBufferLength, final int mtuLength,
                                          final int sessionId, final int streamId, final String strippedChannel,
                                          final String originalChannel, final String sourceIdentity) {
            if (broken != null) {
                return;
            }
            if (count >= MAX_DESCRIPTORS) {
                broken = "more than " + MAX_DESCRIPTORS + " recordings";
            } else if (recordingId < nextId || recordingId == Long.MAX_VALUE) {
                broken = "recording id " + recordingId + " is out of order";
            } else if (originalChannel.length() > MAX_CHANNEL_LENGTH) {
                broken = "recording " + recordingId + " has a channel of " + originalChannel.length() + " characters";
            } else {
                count++;
                nextId = recordingId + 1;
                consumer.onRecordingDescriptor(controlSessionId, correlationId, recordingId, startTimestamp,
                        stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                        mtuLength, sessionId, streamId, strippedChannel, originalChannel, sourceIdentity);
            }
        }
    }
}
