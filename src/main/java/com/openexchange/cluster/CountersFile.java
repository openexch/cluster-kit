// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.CncFileDescriptor;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.service.ClusterCounters;
import org.agrona.DirectBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.status.CountersReader;

import java.io.File;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;

/**
 * A media driver's counters, read through a read-only mapping of its counters file that this object owns. It depends
 * on no Aeron client of the process: a client that closes unmaps its own view of the file, and a thread that reads
 * counters through that client at the same moment can take the process down. An Aeron client also closes by itself
 * (its driver timed out, its conductor failed), so a thread that is not stopped before every such close reads here.
 *
 * <p>The mapping stays readable when the driver is gone, and then shows the counters as the driver left them:
 * {@link #driverAlive} tells the two apart.</p>
 *
 * <p>{@link #close} unmaps: only the thread that reads may call it, or another one after that thread has ended.</p>
 */
public final class CountersFile implements AutoCloseable {

    private final MappedByteBuffer mapping;
    private final CountersReader counters;
    private final ManyToOneRingBuffer toDriver;

    private CountersFile(final MappedByteBuffer mapping) {
        final DirectBuffer meta = CncFileDescriptor.createMetaDataBuffer(mapping);
        CncFileDescriptor.checkVersion(meta.getInt(CncFileDescriptor.cncVersionOffset(0)));
        this.mapping = mapping;
        this.counters = new CountersReader(CncFileDescriptor.createCountersMetaDataBuffer(mapping, meta),
            CncFileDescriptor.createCountersValuesBuffer(mapping, meta), StandardCharsets.US_ASCII);
        this.toDriver = new ManyToOneRingBuffer(CncFileDescriptor.createToDriverBuffer(mapping, meta));
    }

    /**
     * @param aeronDirectoryName the directory of the media driver, embedded or external
     * @throws RuntimeException the counters file is not there, or is of another layout version
     */
    public static CountersFile open(final String aeronDirectoryName) {
        final MappedByteBuffer mapping = IoUtil.mapExistingFile(
            new File(aeronDirectoryName, CncFileDescriptor.CNC_FILE), FileChannel.MapMode.READ_ONLY,
            "the media driver's counters file");
        try {
            return new CountersFile(mapping);
        } catch (final RuntimeException e) {
            IoUtil.unmap(mapping);
            throw e;
        }
    }

    /**
     * The media driver's directory behind an archive context. The contexts the engines hand over are clones of the
     * service container's: they carry the container's live Aeron client, and a directory name that is whatever it was
     * when the context was built, which next to an external driver need not be the driver's. The live client's
     * directory is the truth; the name is the fallback for a context without a client.
     */
    public static String driverDirectoryName(final AeronArchive.Context context) {
        final io.aeron.Aeron client = context.aeron();
        return client != null ? client.context().aeronDirectoryName() : context.aeronDirectoryName();
    }

    public CountersReader counters() {
        return counters;
    }

    /** The value of a consensus module counter of cluster {@code clusterId}, or -1 when it is not published. */
    public long clusterCounter(final int typeId, final int clusterId) {
        final int id = ClusterCounters.find(counters, typeId, clusterId);
        return id == CountersReader.NULL_COUNTER_ID ? -1 : counters.getCounterValue(id);
    }

    /** Whether the driver's conductor gave a sign of life in the {@code timeoutMs} before {@code nowMs}. */
    public boolean driverAlive(final long nowMs, final long timeoutMs) {
        return nowMs - toDriver.consumerHeartbeatTime() <= timeoutMs;
    }

    @Override
    public void close() {
        IoUtil.unmap(mapping);
    }
}
