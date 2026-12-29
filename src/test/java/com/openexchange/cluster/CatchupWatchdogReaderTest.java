// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.ElectionState;
import io.aeron.cluster.codecs.CommitPositionEncoder;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Files;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The catch-up watchdog's reader of the consensus stream, on a real driver that lets an untethered reader go after 5 s. */
public class CatchupWatchdogReaderTest {

    private static final int STREAM = 19;
    private final AtomicLong state = new AtomicLong(ElectionState.CANVASS.code());
    private final AtomicLong elections = new AtomicLong(1);
    private MediaDriver driver;
    private Aeron aeron;
    private Subscription consensus;
    private Publication leader;
    private CatchupWatchdog watchdog;

    @Before
    public void aMember() throws Exception {
        final String endpoint = "127.0.0.1:" + TestPorts.freeUdpPort();
        final String directory = Files.createTempDirectory("catchup-reader-").toString();
        driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(directory)
                .untetheredWindowLimitTimeoutNs(TimeUnit.SECONDS.toNanos(5))
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(directory));
        consensus = aeron.addSubscription("aeron:udp?endpoint=" + endpoint, STREAM);
        leader = aeron.addPublication("aeron:udp?term-length=64k|endpoint=" + endpoint, STREAM);
        final EngineLifecycle lifecycle = TestSettings.member("test-node", l -> { }, h -> { }, 1_000, 50);
        watchdog = new CatchupWatchdog(lifecycle, 1, state::get, elections::get, 3, 10_000,
                new CatchupWatchdog.ArchiveProbe(new ConsensusModule.Context().aeronDirectoryName(directory)
                        .clusterMemberId(1).consensusStreamId(STREAM).clusterMembers(
                                "0,localhost:1,localhost:2,localhost:3,localhost:4,localhost:5|"
                                + "1,localhost:1," + endpoint + ",localhost:3,localhost:4,localhost:5"),
                        l -> { }, 1_000, new io.aeron.security.NullCredentialsSupplier()));
    }

    @After
    public void close() {
        watchdog.stop(1_000);
        aeron.close();
        driver.close();
    }

    private int readers() {
        final int[] n = {0};
        aeron.countersReader().forEach((id, type, key, label) -> n[0] += label.contains("tether=false") ? 1 : 0);
        return n[0];
    }

    private void awaitReaders(final int expected) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (readers() != expected && System.nanoTime() < deadline) {
            send(1, 1_000);
            Thread.sleep(10);
        }
        assertEquals("open readers", expected, readers());
    }

    private void aFailedAttempt() {
        state.set(ElectionState.FOLLOWER_CATCHUP_INIT.code());
        watchdog.poll(System.nanoTime());
        elections.incrementAndGet();
        state.set(ElectionState.CANVASS.code());
        watchdog.poll(System.nanoTime());
    }

    private void joined() {
        state.set(ElectionState.CLOSED.code());
        watchdog.poll(System.nanoTime());
    }

    /** Sends {@code messages}, the watchdog polled as its thread does; fails when none is taken for {@code patienceMs}. */
    private void send(final int messages, final long patienceMs) {
        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[64]);
        final CommitPositionEncoder encoder = new CommitPositionEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        long moved = System.nanoTime();
        long polled = moved;
        for (int sent = 0; sent < messages; ) {
            consensus.poll((b, o, l, h) -> { }, 1_000);
            final long now = System.nanoTime();
            encoder.leadershipTermId(7).leaderMemberId(0).logPosition(sent);
            if (leader.offer(buffer, 0, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength()) > 0) {
                sent++;
                moved = now;
            }
            if (now - polled > TimeUnit.MILLISECONDS.toNanos(CatchupWatchdog.POLL_INTERVAL_MS)) {
                polled = now;
                watchdog.poll(now);
            }
            assertTrue("the leader's messages have stood still for " + patienceMs + " ms after " + sent,
                    now - moved < TimeUnit.MILLISECONDS.toNanos(patienceMs));
        }
    }

    @Test(timeout = 60_000)
    public void aMemberThatJoinedHasNoReaderAndTheNextFailureOpensOne() throws Exception {
        awaitReaders(0);
        aFailedAttempt();
        awaitReaders(1);
        joined();
        awaitReaders(0);
        aFailedAttempt();
        awaitReaders(1);
    }

    @Test(timeout = 60_000)
    public void aMemberThatJoinedDoesNotHoldTheLeaderBack() throws Exception {
        aFailedAttempt();
        awaitReaders(1);
        joined();
        send(20_000, 1_000);
    }
}
