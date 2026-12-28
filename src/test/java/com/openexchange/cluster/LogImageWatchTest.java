// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.AeronCounters;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.driver.status.StreamCounter;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersManager;
import org.agrona.concurrent.status.CountersReader;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Whether the image a joining member waits for is gone, on counters laid out as the media driver lays them out. */
public class LogImageWatchTest {
    private static final long MODULE = 41;
    private static final int LOG = 100;
    private static final int REPLAY = 103;
    private static final int RECEIVER = AeronCounters.DRIVER_RECEIVER_POS_TYPE_ID;
    private static final int SUBSCRIBER = AeronCounters.DRIVER_SUBSCRIBER_POSITION_TYPE_ID;
    private static final String LOG_CHANNEL = "aeron:udp?alias=log-cm|session-id=7|endpoint=localhost:9";

    private final CountersManager counters = new CountersManager(
            new UnsafeBuffer(new byte[64 * CountersReader.METADATA_LENGTH]),
            new UnsafeBuffer(new byte[64 * CountersReader.COUNTER_LENGTH]), StandardCharsets.US_ASCII);
    private boolean driverAlive = true;
    private long registration;
    private final LogImageWatch watch = new LogImageWatch(counters, () -> driverAlive, MODULE, LOG, REPLAY, null);

    private int counter(final int type, final long owner, final long registrationId, final int session,
                        final int stream, final String channel) {
        final UnsafeBuffer key = new UnsafeBuffer(new byte[64]);
        key.putLong(StreamCounter.REGISTRATION_ID_OFFSET, registrationId);
        key.putInt(StreamCounter.SESSION_ID_OFFSET, session);
        key.putInt(StreamCounter.STREAM_ID_OFFSET, stream);
        final UnsafeBuffer label = new UnsafeBuffer(("pos: " + channel).getBytes(StandardCharsets.US_ASCII));
        final int id = counters.allocate(type, key, 0, 32, label, 0, label.capacity());
        counters.setCounterRegistrationId(id, registrationId);
        counters.setCounterOwnerId(id, owner);
        return id;
    }

    /** One join: the subscription of a client, its channel and the image it admitted. */
    private final class Join {
        final int channel;
        final int receiver;
        final int subscriber;

        Join(final long owner, final int session) {
            final long subscription = ++registration;
            channel = counter(AeronCounters.DRIVER_RECEIVE_CHANNEL_STATUS_TYPE_ID, -1, subscription, 0, 0, LOG_CHANNEL);
            receiver = counter(RECEIVER, -1, ++registration, session, LOG, LOG_CHANNEL);
            subscriber = counter(SUBSCRIBER, owner, subscription, session, LOG, LOG_CHANNEL);
        }

        /** The driver drops the image; the subscription stays. */
        void dropImage() {
            counters.free(receiver);
            counters.free(subscriber);
        }
    }

    @Test
    public void goneOnceItsImageHasNoPositionAnyMore() {
        final Join join = new Join(MODULE, 7);
        assertFalse(watch.gone());
        assertFalse(watch.gone());
        counters.free(join.receiver);
        assertFalse("the module still has it", watch.gone());
        counters.free(join.subscriber);
        assertFalse("a position that ended has moved", watch.gone());
        assertTrue(watch.gone());
        assertEquals(7, watch.session());
        assertTrue(watch.gone());
    }

    @Test
    public void aSessionThatWasNeverSeenIsNotGone() {
        for (int i = 0; i < 5; i++) {
            assertFalse(watch.gone());
        }
        counter(SUBSCRIBER, MODULE, ++registration, 7, LOG + 1, LOG_CHANNEL); // another stream
        counter(SUBSCRIBER, MODULE, ++registration, 8, LOG, "aeron:udp?endpoint=localhost:9"); // not the joined log
        assertFalse(watch.gone());
        assertFalse(watch.gone());
    }

    /** Another cluster's member on the same driver: neither its image nor its reading says anything about this one. */
    @Test
    public void anotherClientsJoinOnTheSameDriverIsNotThisMembers() {
        final Join mine = new Join(MODULE, 7);
        final Join other = new Join(MODULE + 1, 9);
        assertFalse(watch.gone());
        other.dropImage();
        for (int i = 0; i < 5; i++) {
            assertFalse("this member's image is there", watch.gone());
        }
        final Join third = new Join(MODULE + 1, 11);
        mine.dropImage();
        assertFalse(watch.gone());
        for (long p = 1; p < 5; p++) {
            counters.setCounterValue(third.subscriber, p);
            assertTrue(watch.gone());
        }
        assertEquals(7, watch.session());
    }

    /** The module gave the join up by itself and tries again without an image: every attempt starts afresh. */
    @Test
    public void aJoinTheModuleGaveUpIsForgotten() {
        final Join join = new Join(MODULE, 7);
        assertFalse(watch.gone());
        join.dropImage();
        assertFalse(watch.gone());
        assertTrue(watch.gone());
        counters.free(join.channel);
        counter(AeronCounters.DRIVER_RECEIVE_CHANNEL_STATUS_TYPE_ID, -1, ++registration, 0, 0, LOG_CHANNEL);
        for (int i = 0; i < 5; i++) {
            assertFalse("the next attempt has no image yet", watch.gone());
        }
    }

    @Test
    public void aNewerImageBecomesTheAwaitedOne() {
        final Join first = new Join(MODULE, 7);
        assertFalse(watch.gone());
        first.dropImage();
        final Join second = new Join(MODULE, 9);
        assertFalse(watch.gone());
        assertFalse(watch.gone());
        second.dropImage();
        assertFalse(watch.gone());
        assertTrue(watch.gone());
        assertEquals(9, watch.session());
    }

    /** A service that still reads earlier log is working, whatever became of the leader. */
    @Test
    public void aServiceThatReadsIsNotStuck() {
        final Join join = new Join(MODULE, 7);
        final int reading = counter(SUBSCRIBER, 5, ++registration, 3, REPLAY, "aeron:ipc");
        assertFalse(watch.gone());
        join.dropImage();
        for (long p = 1; p < 100; p++) {
            counters.setCounterValue(reading, p);
            assertFalse(watch.gone());
        }
        assertTrue("it stands still", watch.gone());
        counters.free(reading);
        assertFalse("a position that ended has moved too", watch.gone());
        assertTrue(watch.gone());
    }

    @Test
    public void aDriverWithoutASignOfLifeSaysNothing() {
        final Join join = new Join(MODULE, 7);
        assertFalse(watch.gone());
        join.dropImage();
        assertFalse(watch.gone());
        assertTrue(watch.gone());
        driverAlive = false;
        assertFalse(watch.gone());
        driverAlive = true;
        assertFalse("the first look after it has nothing to compare with", watch.gone());
        assertTrue(watch.gone());
    }

    @Test
    public void aResetForgetsTheSession() {
        final Join join = new Join(MODULE, 7);
        assertFalse(watch.gone());
        join.dropImage();
        assertFalse(watch.gone());
        assertTrue(watch.gone());
        watch.reset();
        assertFalse(watch.gone());
        assertFalse(watch.gone());
    }

    /** The real file: read while the driver lives, readable and told apart when it is gone, refused when not there. */
    @Test
    public void theCountersFileTellsALivingDriverFromOneThatIsGone() throws Exception {
        final File dir = java.nio.file.Files.createTempDirectory("kit-counters-file-").toFile();
        final MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(new File(dir, "driver").getAbsolutePath())
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true));
        try (CountersFile file = CountersFile.open(driver.aeronDirectoryName())) {
            assertTrue(file.driverAlive(System.currentTimeMillis(), 10_000));
            assertTrue(file.counters().maxCounterId() > 0);
            assertEquals("no consensus module on this driver", -1,
                    file.clusterCounter(AeronCounters.CLUSTER_COMMIT_POSITION_TYPE_ID, 0));
            driver.close();
            assertFalse(file.driverAlive(System.currentTimeMillis() + 10_001, 10_000));
            assertEquals("still mapped", -1, file.clusterCounter(AeronCounters.CLUSTER_COMMIT_POSITION_TYPE_ID, 0));
        } finally {
            driver.close();
            org.agrona.IoUtil.delete(dir, true);
        }
        assertThrows(RuntimeException.class, () -> CountersFile.open(new File(dir, "none").getAbsolutePath()));
    }
}
