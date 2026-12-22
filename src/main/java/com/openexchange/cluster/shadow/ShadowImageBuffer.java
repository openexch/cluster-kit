// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.Objects;

/**
 * One host-owned buffer (off-heap, reused, sized by the host: the largest engine image plus {@link #OVERHEAD}) with
 * the header slot and the {@link ShadowImageBlock} slot in front, both filled by the writer: the host calls
 * {@code container.serialize(image.payloadView())}, so the engine image lands behind the slots with no copy, then
 * {@link #setPayloadLength}. Ownership: the writer's from {@code write} entry until the result
 * (or the thread wrapper's listener callback).
 */
public final class ShadowImageBuffer {

    /** The bytes in front of the engine image: the header slot and the block slot. */
    public static final int OVERHEAD = ShadowHeader.LENGTH + ShadowImageBlock.LENGTH;

    private final MutableDirectBuffer buffer;
    private final UnsafeBuffer payload;
    private int payloadLength;

    public ShadowImageBuffer(final MutableDirectBuffer buffer) {
        this.buffer = Objects.requireNonNull(buffer, "buffer");
        if (buffer.capacity() <= OVERHEAD) {
            throw new IllegalArgumentException("buffer capacity " + buffer.capacity() + " leaves no payload room");
        }
        this.payload = new UnsafeBuffer(buffer, OVERHEAD, buffer.capacity() - OVERHEAD);
    }

    /** The whole buffer: header slot at 0, block at {@value ShadowHeader#LENGTH}, engine image at
     * {@link #OVERHEAD}. */
    public MutableDirectBuffer buffer() {
        return buffer;
    }

    /** The engine image, {@code [OVERHEAD, capacity)}: hand this to {@code serialize}. */
    public UnsafeBuffer payloadView() {
        return payload;
    }

    public int payloadCapacity() {
        return payload.capacity();
    }

    public void setPayloadLength(final int length) {
        if (length < 0 || length > payload.capacity()) {
            throw new IllegalArgumentException("payload length " + length + " outside [0, " + payload.capacity() + "]");
        }
        this.payloadLength = length;
    }

    public int payloadLength() {
        return payloadLength;
    }
}
