// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.AeronCounters;
import io.aeron.cluster.ConsensusModule;
import io.aeron.driver.status.StreamCounter;
import org.agrona.concurrent.status.CountersReader;

import java.util.function.BooleanSupplier;

/**
 * Tells the {@link RejoinWatchdog} whether a member that joins its leader's log waits for an image that is gone.
 *
 * <p>In FOLLOWER_LOG_AWAIT and FOLLOWER_CATCHUP_AWAIT the consensus module subscribes to the log of one session, the
 * leader's, and then waits for its service, and the service waits for that session's image. Neither wait has a limit
 * (Aeron 1.54.3, {@code ConsensusModuleAgent.awaitServicesReady}, {@code ClusteredServiceAgent.awaitImage}). When the
 * leader went away and the driver has dropped the image, no other one can take its place: the subscription admits that
 * session alone.</p>
 *
 * <p>Read from the driver's counters. The module's own subscription (its Aeron client owns the counter, alias
 * {@value #LOG_ALIAS} in the label) has a subscriber position for the image it admitted: the newest one while the
 * member joins names the subscription and the awaited session. The image is gone when neither that position nor a
 * receiver position of the session is there any more, the subscription's receive channel still is, and no subscriber
 * position of the session or on the replay stream has moved since the last look: a service that still reads an earlier
 * part of the log is working. Without the receive channel the module gave the subscription up and tries again by
 * itself; that attempt is forgotten.</p>
 *
 * <p>What cannot be read is not gone: a driver without a sign of life, counters that throw, a session never seen.</p>
 *
 * <p>Confined to the watchdog's poll lock.</p>
 */
final class LogImageWatch implements RejoinWatchdog.LogImage {
    static final String LOG_ALIAS = "alias=log-cm";

    private final CountersReader counters;
    private final BooleanSupplier driverAlive;
    private final long moduleClientId;
    private final int logStreamId;
    private final int replayStreamId;
    private final CountersFile file;

    private boolean seen;
    private int session;
    private long subscriptionId;
    private boolean looked;
    private long lastPositions;

    LogImageWatch(final CountersReader counters, final BooleanSupplier driverAlive, final long moduleClientId,
                  final int logStreamId, final int replayStreamId, final CountersFile file) {
        this.counters = counters;
        this.driverAlive = driverAlive;
        this.moduleClientId = moduleClientId;
        this.logStreamId = logStreamId;
        this.replayStreamId = replayStreamId;
        this.file = file;
    }

    /** The watch of the member {@code context} configures, on a mapping of its own of its live client's driver. */
    static LogImageWatch of(final ConsensusModule.Context context) {
        final long moduleClientId = context.aeron().clientId();
        final long timeoutMs = context.aeron().context().driverTimeoutMs();
        final CountersFile file = CountersFile.open(context.aeron().context().aeronDirectoryName());
        return new LogImageWatch(file.counters(), () -> file.driverAlive(System.currentTimeMillis(), timeoutMs),
                moduleClientId, context.logStreamId(), context.replayStreamId(), file);
    }

    @Override
    public boolean gone() {
        if (!driverAlive.getAsBoolean()) {
            looked = false;
            return false;
        }
        final int last = counters.maxCounterId();
        for (int id = 0; id <= last && counters.getCounterState(id) != CountersReader.RECORD_UNUSED; id++) {
            if (isModulePosition(id) && (!seen || counters.getCounterRegistrationId(id) > subscriptionId)) {
                seen = true;
                subscriptionId = counters.getCounterRegistrationId(id);
                session = keyInt(id, StreamCounter.SESSION_ID_OFFSET);
            }
        }
        if (!seen) {
            return false;
        }
        boolean image = false;
        boolean subscribed = false;
        long positions = 1;
        for (int id = 0; id <= last && counters.getCounterState(id) != CountersReader.RECORD_UNUSED; id++) {
            if (counters.getCounterState(id) == CountersReader.RECORD_ALLOCATED) {
                final int type = counters.getCounterTypeId(id);
                if (type == AeronCounters.DRIVER_RECEIVE_CHANNEL_STATUS_TYPE_ID) {
                    subscribed |= counters.getCounterRegistrationId(id) == subscriptionId;
                } else if (type == AeronCounters.DRIVER_RECEIVER_POS_TYPE_ID) {
                    image |= ofAwaitedSession(id);
                } else if (type == AeronCounters.DRIVER_SUBSCRIBER_POSITION_TYPE_ID) {
                    final boolean awaited = ofAwaitedSession(id);
                    image |= awaited && counters.getCounterRegistrationId(id) == subscriptionId;
                    if (awaited || keyInt(id, StreamCounter.STREAM_ID_OFFSET) == replayStreamId) {
                        positions = (positions * 31 + counters.getCounterRegistrationId(id)) * 31
                                + counters.getCounterValue(id);
                    }
                }
            }
        }
        final boolean moved = !looked || positions != lastPositions;
        looked = true;
        lastPositions = positions;
        if (!image && !subscribed) {
            reset(); // given up by the module, which tries again
            return false;
        }
        return !image && !moved;
    }

    /** A subscriber position of the consensus module's own subscription to the log it joins. */
    private boolean isModulePosition(final int id) {
        return counters.getCounterState(id) == CountersReader.RECORD_ALLOCATED
                && counters.getCounterTypeId(id) == AeronCounters.DRIVER_SUBSCRIBER_POSITION_TYPE_ID
                && counters.getCounterOwnerId(id) == moduleClientId
                && keyInt(id, StreamCounter.STREAM_ID_OFFSET) == logStreamId
                && counters.getCounterLabel(id).contains(LOG_ALIAS);
    }

    private boolean ofAwaitedSession(final int id) {
        return keyInt(id, StreamCounter.STREAM_ID_OFFSET) == logStreamId
                && keyInt(id, StreamCounter.SESSION_ID_OFFSET) == session;
    }

    private int keyInt(final int id, final int offset) {
        return counters.metaDataBuffer().getInt(CountersReader.metaDataOffset(id) + CountersReader.KEY_OFFSET + offset);
    }

    @Override
    public void reset() {
        seen = false;
        session = Aeron.NULL_VALUE;
        subscriptionId = Aeron.NULL_VALUE;
        looked = false;
    }

    @Override
    public int session() {
        return session;
    }

    @Override
    public void close() {
        if (file != null) {
            file.close();
        }
    }
}
