// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.MillisecondClusterClock;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusterClock;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.BusySpinIdleStrategy;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;

/**
 * The child JVM of {@link MicrosecondClusterClockAllocationTest}'s consensus row: a one-member cluster whose consensus
 * module runs the given clock on a busy-spin idle strategy (millions of duty cycles, each calling {@code time()} from
 * {@code ConsensusModuleAgent.doWork}, so the clock is inlined, or not, where it runs in production). Once the member
 * leads it waits {@code warmMs}, then prints
 * {@code CONSENSUS clock=<class> windowMs=<w> bytes=<b> threads=<n>}: the bytes the consensus module's thread
 * allocated over the window.
 */
public final class ConsensusClockAllocationProbe {

    private ConsensusClockAllocationProbe() {
    }

    /** Does nothing: the probe measures the consensus module, not a service. */
    static final class IdleService implements ClusteredService {
        volatile Cluster.Role role = Cluster.Role.FOLLOWER;

        @Override
        public void onStart(final Cluster cluster, final Image snapshotImage) {
        }

        @Override
        public void onSessionOpen(final ClientSession session, final long timestamp) {
        }

        @Override
        public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason closeReason) {
        }

        @Override
        public void onSessionMessage(final ClientSession session, final long timestamp, final DirectBuffer buffer,
                                     final int offset, final int length, final Header header) {
        }

        @Override
        public void onTimerEvent(final long correlationId, final long timestamp) {
        }

        @Override
        public void onTakeSnapshot(final ExclusivePublication snapshotPublication) {
        }

        @Override
        public void onRoleChange(final Cluster.Role newRole) {
            role = newRole;
        }

        @Override
        public void onTerminate(final Cluster cluster) {
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    public static void main(final String[] args) throws Exception {
        final ClusterClock clock = switch (args[0]) {
            case "ms" -> new MillisecondClusterClock();
            case "us" -> new MicrosecondClusterClock();
            case "allocating" -> new ClockAllocationProbe.AllocatingClock();
            default -> throw new IllegalArgumentException("clock: ms, us or allocating, not " + args[0]);
        };
        final long warmMs = Long.parseLong(args[1]);
        final long windowMs = Long.parseLong(args[2]);
        final File dir = Files.createTempDirectory("oe-clock-probe").toFile();
        final String aeronDir = new File(dir, "driver").getAbsolutePath();
        final String member = "0,localhost:" + freePort() + ",localhost:" + freePort() + ",localhost:" + freePort()
                + ",localhost:" + freePort() + ",localhost:" + freePort();
        final IdleService service = new IdleService();
        ClusteredMediaDriver driver = null;
        ClusteredServiceContainer container = null;
        try {
            driver = ClusteredMediaDriver.launch(
                    new MediaDriver.Context().aeronDirectoryName(aeronDir).threadingMode(ThreadingMode.SHARED)
                            .sharedIdleStrategy(new BackoffIdleStrategy()).dirDeleteOnStart(true)
                            .dirDeleteOnShutdown(true),
                    new Archive.Context().aeronDirectoryName(aeronDir).archiveDir(new File(dir, "archive"))
                            .controlChannel("aeron:udp?endpoint=" + member.split(",")[5])
                            .localControlChannel("aeron:ipc").replicationChannel("aeron:udp?endpoint=localhost:0")
                            .recordingEventsEnabled(false).threadingMode(ArchiveThreadingMode.SHARED),
                    new ConsensusModule.Context().aeronDirectoryName(aeronDir).clusterMemberId(0)
                            .clusterMembers(member).clusterDir(new File(dir, "cluster"))
                            .archiveContext(new AeronArchive.Context().controlRequestChannel("aeron:ipc")
                                    .controlResponseChannel("aeron:ipc").aeronDirectoryName(aeronDir))
                            .logChannel("aeron:ipc").ingressChannel("aeron:udp")
                            .replicationChannel("aeron:udp?endpoint=localhost:0")
                            .idleStrategySupplier(BusySpinIdleStrategy::new)
                            .clusterClock(clock));
            container = ClusteredServiceContainer.launch(new ClusteredServiceContainer.Context()
                    .aeronDirectoryName(aeronDir)
                    .archiveContext(new AeronArchive.Context().controlRequestChannel("aeron:ipc")
                            .controlResponseChannel("aeron:ipc").aeronDirectoryName(aeronDir))
                    .clusterDir(new File(dir, "cluster")).clusteredService(service));
            final long leadBy = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (service.role != Cluster.Role.LEADER) {
                if (System.nanoTime() > leadBy) {
                    System.out.println("CONSENSUS-FAILED no leader within 30 s");
                    System.exit(3);
                }
                Thread.sleep(10);
            }
            Thread.sleep(warmMs);
            final com.sun.management.ThreadMXBean threads =
                    (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
            final long[] ids = Thread.getAllStackTraces().keySet().stream()
                    .filter(t -> t.getName().startsWith("consensus-module")).mapToLong(Thread::threadId).toArray();
            if (ids.length != 1) {
                System.out.println("CONSENSUS-FAILED consensus module threads: " + ids.length + " "
                        + Thread.getAllStackTraces().keySet().stream().map(Thread::getName).toList());
                System.exit(4);
            }
            final long before = threads.getThreadAllocatedBytes(ids[0]);
            Thread.sleep(windowMs);
            final long bytes = threads.getThreadAllocatedBytes(ids[0]) - before;
            System.out.println("CONSENSUS clock=" + clock.getClass().getName() + " windowMs=" + windowMs + " bytes="
                    + bytes + " threads=" + ids.length);
        } finally {
            CloseHelper.closeAll(container, driver);
            IoUtil.delete(dir, true);
        }
        System.exit(0);
    }
}
