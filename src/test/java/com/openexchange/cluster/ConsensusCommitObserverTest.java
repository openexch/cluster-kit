// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.codecs.CommitPositionEncoder;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;
import java.nio.file.Files;
import static org.junit.Assert.*;

public class ConsensusCommitObserverTest {
    @Test public void passiveWireObserverFencesTermsLeadersAndBufferedBacklog() throws Exception {
        final int port = TestPorts.freeUdpPort();
        final var directory = Files.createTempDirectory("consensus-observer-");
        final String channel = "aeron:udp?endpoint=127.0.0.1:" + port;
        try (var driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(directory.toString())
                    .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
             var aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));
             var consensus = aeron.addSubscription(channel, 19);
             var publication = aeron.addPublication(channel, 19);
             var observer = new ConsensusCommitObserver(new ConsensusModule.Context().clusterMemberId(1)
                    .consensusStreamId(19).clusterMembers(
                        "0,localhost:1,localhost:2,localhost:3,localhost:4,localhost:5|"
                        + "1,localhost:1,127.0.0.1:" + port + ",localhost:3,localhost:4,localhost:5|"
                        + "2,localhost:1,localhost:6,localhost:3,localhost:4,localhost:5"))) {
            observer.start(aeron);
            send(publication, consensus, 7, 0, 100);
            var proof = await(observer, consensus, 7, 100);
            assertEquals("the leader id the commit message names", 0, proof.leaderMemberId());
            assertTrue(proof.source() >= 0);
            assertTrue(proof.observedNs() > 0);
            // Same-term older commit cannot replace the established bound.
            send(publication, consensus, 7, 0, 99);
            send(publication, consensus, 6, 0, 1000);
            send(publication, consensus, 7, 0, 101);
            await(observer, consensus, 7, 101);
            // A different claimed leader in one term withdraws authority.
            send(publication, consensus, 7, 2, 102);
            long deadline = System.nanoTime() + 100_000_000;
            while (System.nanoTime() < deadline) { consensus.poll((b,o,l,h) -> {}, 100); observer.poll(System.nanoTime()); }
            assertNull(observer.poll(System.nanoTime()));
            send(publication, consensus, 8, 2, 200);
            assertEquals("a new term's leader", 2, await(observer, consensus, 8, 200).leaderMemberId());
            for (int i = 0; i < 40; i++) { send(publication, consensus, 8, 2, 201 + i); }
            // Wait for receipt on the normal subscriber, leaving the observer unread.
            deadline = System.nanoTime() + 100_000_000;
            while (System.nanoTime() < deadline) { consensus.poll((b,o,l,h) -> {}, 100); }
            final var drained = observer.poll(System.nanoTime());
            assertNotNull("one sample reads to the end of what has arrived", drained);
            assertEquals(240, drained.position());
        } finally {
            if (Files.exists(directory)) {
                try (var paths = Files.walk(directory)) {
                    for (var path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) { Files.delete(path); }
                }
            }
        }
    }

    /**
     * Ten messages a millisecond and a sample every 10 ms: the observer keeps up, so it never holds the sender back. One
     * that takes a fixed number of messages a sample is a window behind soon, and the sender waits until the driver lets
     * the observer go (5 s here, Aeron's default).
     */
    @Test public void theObserverNeverHoldsTheMembersMessagesBack() throws Exception {
        final int port = TestPorts.freeUdpPort();
        final var directory = Files.createTempDirectory("consensus-observer-");
        final String channel = "aeron:udp?endpoint=127.0.0.1:" + port + "|term-length=64k";
        final var buffer = new UnsafeBuffer(new byte[64]);
        final var encoder = new CommitPositionEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        final int length = MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength();
        try (var driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(directory.toString())
                    .untetheredWindowLimitTimeoutNs(5_000_000_000L)
                    .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
             var aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));
             var consensus = aeron.addSubscription(channel, 19);
             var publication = aeron.addPublication(channel, 19);
             var observer = new ConsensusCommitObserver(new ConsensusModule.Context().clusterMemberId(1)
                    .consensusStreamId(19).clusterMembers(
                        "0,localhost:1,localhost:2,localhost:3,localhost:4,localhost:5|"
                        + "1,localhost:1,127.0.0.1:" + port + ",localhost:3,localhost:4,localhost:5"))) {
            observer.start(aeron);
            send(publication, consensus, 7, 0, 1);
            await(observer, consensus, 7, 1);
            final long start = System.nanoTime();
            long sent = 0, moved = start, sampled = start, proofs = 0;
            while (sent < 20_000) {
                final long now = System.nanoTime();
                consensus.poll((b, o, l, h) -> { }, 1_000);
                if (sent < (now - start) / 100_000) {
                    encoder.leadershipTermId(7).leaderMemberId(0).logPosition(2 + sent);
                    if (publication.offer(buffer, 0, length) > 0) {
                        sent++;
                        moved = now;
                    }
                }
                if (now - sampled >= ConsensusReadiness.SAMPLE_INTERVAL_NS) {
                    sampled = now;
                    proofs += observer.poll(now) == null ? 0 : 1;
                }
                assertTrue("the sender has stood still for 1 s after " + sent + " messages", now - moved < 1_000_000_000L);
            }
            assertTrue("proofs in 2 s: " + proofs, proofs > 100);
        } finally {
            if (Files.exists(directory)) {
                try (var paths = Files.walk(directory)) {
                    for (var path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) { Files.delete(path); }
                }
            }
        }
    }

    private static void send(Publication publication, Subscription consensus, long term, int member, long position) {
        var buffer = new UnsafeBuffer(new byte[64]);
        var encoder = new CommitPositionEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        encoder.leadershipTermId(term).leaderMemberId(member).logPosition(position);
        long deadline = System.nanoTime() + 3_000_000_000L;
        while (publication.offer(buffer, 0, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength()) < 0) {
            if (System.nanoTime() >= deadline) { fail("test consensus publication did not connect"); }
            consensus.poll((b,o,l,h) -> {}, 100); Thread.yield();
        }
        consensus.poll((b,o,l,h) -> {}, 100);
    }

    private static ConsensusReadiness.LeaderCheckpoint await(ConsensusCommitObserver observer,
            Subscription consensus, long term, long position) {
        long deadline = System.nanoTime() + 3_000_000_000L;
        while (System.nanoTime() < deadline) {
            consensus.poll((b,o,l,h) -> {}, 100);
            var proof = observer.poll(System.nanoTime());
            if (proof != null && proof.term() == term && proof.position() == position) { return proof; }
            Thread.yield();
        }
        throw new AssertionError("current leader commit did not reach passive observer");
    }
}
