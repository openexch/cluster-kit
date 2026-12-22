// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

import java.nio.ByteOrder;

/**
 * The fixed {@value #LENGTH}-byte block in front of the engine image, inside the digested payload: what the image is
 * an image OF. The writer fills it from the header it is about to encode, and every full read compares it with the
 * header field by field ({@link #mismatch}), so an image never verifies under a position, term or identity other than
 * the one it was digested with.
 *
 * <p>It holds exactly what two producers of one position agree on (the position group's key and the fields
 * {@link ShadowCatalog} compares between copies). The producer, its seq and the copy's kind are attributes of one copy:
 * in the digested bytes they would make two honest copies of one position disagree.</p>
 *
 * <pre>
 *   0 magic "OXSB"  4 version 1  8 engineId  12 clusterId  16 genesisId  24 logPosition  32 leadershipTermId
 *  40 termBaseLogPosition  48 clusterTime  56 journalEnabled  60 reserved (0)  64 journalSeq  72 imageLength
 * </pre>
 *
 * <p>The digest is unkeyed: the block binds the label to the image, it does not authenticate the producer. The writer
 * fills block and header from one cursor, so a producer that pairs an image with a wrong cursor writes two labels that
 * agree; only another producer's digest of that position shows it (CONFLICT).</p>
 */
public final class ShadowImageBlock {

    public static final int MAGIC = 0x4F585342;
    public static final int VERSION = 1;
    public static final int LENGTH = 80;
    /** The refusal's name, the first word of every {@link #mismatch}. */
    public static final String REFUSAL = "IMAGE_LABEL_MISMATCH";

    static final int O_MAGIC = 0;
    static final int O_VERSION = 4;
    static final int O_ENGINE = 8;
    static final int O_CLUSTER = 12;
    static final int O_GENESIS = 16;
    static final int O_LOG_POSITION = 24;
    static final int O_TERM_ID = 32;
    static final int O_TERM_BASE = 40;
    static final int O_CLUSTER_TIME = 48;
    static final int O_JOURNAL_ENABLED = 56;
    static final int O_RESERVED = 60;
    static final int O_JOURNAL_SEQ = 64;
    static final int O_IMAGE_LENGTH = 72;

    private static final ByteOrder LE = ByteOrder.LITTLE_ENDIAN;

    private ShadowImageBlock() {
    }

    /** Writes the block {@code header} implies; the header's {@code payloadLength} counts the block. */
    static void encode(final ShadowHeader header, final MutableDirectBuffer buffer, final int offset) {
        buffer.putInt(offset + O_MAGIC, MAGIC, LE);
        buffer.putInt(offset + O_VERSION, VERSION, LE);
        buffer.putInt(offset + O_ENGINE, header.engineId(), LE);
        buffer.putInt(offset + O_CLUSTER, header.clusterId(), LE);
        buffer.putLong(offset + O_GENESIS, header.genesisId(), LE);
        buffer.putLong(offset + O_LOG_POSITION, header.logPosition(), LE);
        buffer.putLong(offset + O_TERM_ID, header.leadershipTermId(), LE);
        buffer.putLong(offset + O_TERM_BASE, header.termBaseLogPosition(), LE);
        buffer.putLong(offset + O_CLUSTER_TIME, header.clusterTime(), LE);
        buffer.putInt(offset + O_JOURNAL_ENABLED, header.journalEnabled(), LE);
        buffer.putInt(offset + O_RESERVED, 0, LE);
        buffer.putLong(offset + O_JOURNAL_SEQ, header.journalSeq(), LE);
        buffer.putLong(offset + O_IMAGE_LENGTH, header.payloadLength() - LENGTH, LE);
    }

    /**
     * Null when the block at {@code offset} says what {@code header} says, else the refusal: {@link #REFUSAL}, the
     * first field that differs and both values.
     */
    static String mismatch(final ShadowHeader header, final DirectBuffer buffer, final int offset) {
        String m = differs("magic", MAGIC, buffer.getInt(offset + O_MAGIC, LE));
        m = m != null ? m : differs("version", VERSION, buffer.getInt(offset + O_VERSION, LE));
        m = m != null ? m : differs("engineId", header.engineId(), buffer.getInt(offset + O_ENGINE, LE));
        m = m != null ? m : differs("clusterId", header.clusterId(), buffer.getInt(offset + O_CLUSTER, LE));
        m = m != null ? m : differs("genesisId", header.genesisId(), buffer.getLong(offset + O_GENESIS, LE));
        m = m != null ? m : differs("logPosition", header.logPosition(), buffer.getLong(offset + O_LOG_POSITION, LE));
        m = m != null ? m : differs("leadershipTermId", header.leadershipTermId(),
                buffer.getLong(offset + O_TERM_ID, LE));
        m = m != null ? m : differs("termBaseLogPosition", header.termBaseLogPosition(),
                buffer.getLong(offset + O_TERM_BASE, LE));
        m = m != null ? m : differs("clusterTime", header.clusterTime(), buffer.getLong(offset + O_CLUSTER_TIME, LE));
        m = m != null ? m : differs("journalEnabled", header.journalEnabled(),
                buffer.getInt(offset + O_JOURNAL_ENABLED, LE));
        m = m != null ? m : differs("reserved", 0, buffer.getInt(offset + O_RESERVED, LE));
        m = m != null ? m : differs("journalSeq", header.journalSeq(), buffer.getLong(offset + O_JOURNAL_SEQ, LE));
        return m != null ? m : differs("imageLength", header.payloadLength() - LENGTH,
                buffer.getLong(offset + O_IMAGE_LENGTH, LE));
    }

    /** True when {@code reason} is a {@link #mismatch}. */
    static boolean isMismatch(final String reason) {
        return reason != null && reason.startsWith(REFUSAL);
    }

    private static String differs(final String field, final long header, final long image) {
        return header == image ? null : REFUSAL + "(" + field + "): header " + header + ", image " + image;
    }
}
