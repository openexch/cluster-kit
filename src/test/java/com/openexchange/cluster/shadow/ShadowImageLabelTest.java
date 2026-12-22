// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.shadow.ShadowEntry.State;
import com.openexchange.cluster.shadow.ShadowImageLoader.LoadResult;
import com.openexchange.cluster.shadow.ShadowRig.Raw;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import static com.openexchange.cluster.shadow.ShadowRig.CHUNK;
import static com.openexchange.cluster.shadow.ShadowRig.GENESIS;
import static com.openexchange.cluster.shadow.ShadowRig.R3;
import static com.openexchange.cluster.shadow.ShadowRig.nc;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * An image verifies only under the header it was digested with: the block in front of the engine image is compared
 * field by field, a difference is refused by name and counted, and the next older copy is still offered. A copy of
 * another format version is refused by name and counted.
 */
public class ShadowImageLabelTest {

    private static final int LEN = 3 * CHUNK / 2;

    private static ShadowHeader at(final long position, final long seq, final byte[] image) {
        return ShadowRig.header(R3, seq, ShadowKind.ALIGNED, position, GENESIS, 0, image);
    }

    private static byte[] image(final long seed) {
        return ShadowRig.payload(ShadowRig.image(LEN, seed));
    }

    private static UnsafeBuffer into() {
        return new UnsafeBuffer(new byte[LEN + ShadowImageBlock.LENGTH]);
    }

    /** The image of 1000 recorded under 2000's header, length and digest as the bytes are. */
    static void olderImageUnderALaterPosition(final Set<NegativeControl> off) {
        try (ShadowRig rig = new ShadowRig()) {
            final byte[] older = image(1);
            final ShadowHeader own = at(1_000, 1, older);
            rig.raw(own, older, Raw.COMPLETE);
            final byte[] body = ShadowRig.body(own, older);
            final ShadowHeader later = ShadowRig.lengthAndDigest(at(2_000, 2, older), body.length,
                    ShadowRig.digest(body));
            final long mixed = rig.rawBody(later, older, body, Raw.COMPLETE).recordingId();
            final ShadowCatalog c = rig.catalog(ShadowCatalog.DEFAULT_LIST_BATCH, off);
            final ShadowCatalog.Scan s = c.verifyAllComplete();
            if (s.entry(mixed).state() == State.VERIFIED) {
                throw new AssertionError("an older image verified under a later position");
            }
            assertEquals(State.CORRUPT, s.entry(mixed).state());
            assertEquals("IMAGE_LABEL_MISMATCH(logPosition): header 2000, image 1000", s.entry(mixed).reason());
            assertEquals(1, rig.counters.get(ShadowCounters.Counter.IMAGE_LABEL_MISMATCH_TOTAL));
            assertEquals("the next older copy is still offered", 1_000, s.verified().get(0).logPosition());
            assertEquals(1, s.verified().size());
            final LoadResult r = rig.loader().load(s.entry(mixed).with(State.COMPLETE, null), into());
            assertEquals(LoadResult.Kind.LABEL_MISMATCH, r.kind());
            assertNull(r.loaded());
        }
    }

    @Test
    public void anOlderImageUnderALaterPositionIsRefused() {
        olderImageUnderALaterPosition(Set.of());
        nc("IMAGE_LABEL_UNCHECKED", "an older image verified under a later position",
                () -> olderImageUnderALaterPosition(Set.of(NegativeControl.IMAGE_LABEL_UNCHECKED)));
    }

    /** The loader refuses on its own read, without a catalog verdict before it. */
    @Test
    public void theLoaderRefusesOnItsOwnRead() {
        try (ShadowRig rig = new ShadowRig()) {
            final byte[] older = image(1);
            final byte[] body = ShadowRig.body(at(1_000, 1, older), older);
            final long mixed = rig.rawBody(ShadowRig.lengthAndDigest(at(2_000, 2, older), body.length,
                    ShadowRig.digest(body)), older, body, Raw.COMPLETE).recordingId();
            final LoadResult r = rig.loader().load(rig.catalog().scan().entry(mixed), into());
            assertEquals(LoadResult.Kind.LABEL_MISMATCH, r.kind());
            assertEquals(State.CORRUPT, rig.catalog().scan().entry(mixed).state());
        }
    }

    @Test
    public void everyFieldIsCompared() {
        final byte[] image = image(1);
        final ShadowHeader h = at(1_000, 1, image);
        final byte[] body = ShadowRig.body(h, image);
        assertNull(ShadowImageBlock.mismatch(h, new UnsafeBuffer(body), 0));
        final Map<String, Integer> fields = new LinkedHashMap<>();
        fields.put("magic", ShadowImageBlock.O_MAGIC);
        fields.put("version", ShadowImageBlock.O_VERSION);
        fields.put("engineId", ShadowImageBlock.O_ENGINE);
        fields.put("clusterId", ShadowImageBlock.O_CLUSTER);
        fields.put("genesisId", ShadowImageBlock.O_GENESIS);
        fields.put("logPosition", ShadowImageBlock.O_LOG_POSITION);
        fields.put("leadershipTermId", ShadowImageBlock.O_TERM_ID);
        fields.put("termBaseLogPosition", ShadowImageBlock.O_TERM_BASE);
        fields.put("clusterTime", ShadowImageBlock.O_CLUSTER_TIME);
        fields.put("journalEnabled", ShadowImageBlock.O_JOURNAL_ENABLED);
        fields.put("reserved", ShadowImageBlock.O_RESERVED);
        fields.put("journalSeq", ShadowImageBlock.O_JOURNAL_SEQ);
        fields.put("imageLength", ShadowImageBlock.O_IMAGE_LENGTH);
        for (int i = 0; i < ShadowImageBlock.LENGTH; i++) {
            final byte[] changed = body.clone();
            changed[i] ^= 1;
            final int at = i;
            final String field = fields.entrySet().stream().filter(f -> f.getValue() <= at)
                    .reduce((first, last) -> last).orElseThrow().getKey();
            final String m = ShadowImageBlock.mismatch(h, new UnsafeBuffer(changed), 0);
            assertTrue("byte " + i + " of " + field + ": " + m, m != null
                    && m.startsWith("IMAGE_LABEL_MISMATCH(" + field + ")"));
        }
        assertFalse(ShadowImageBlock.isMismatch(null));
    }

    /** What the real writer records loads back as the engine image alone, under the header's cursor. */
    @Test
    public void theWriterFillsTheBlockAndTheLoaderReturnsTheEngineImage() {
        try (ShadowRig rig = new ShadowRig()) {
            final ShadowImageBuffer image = ShadowRig.image(LEN, 7);
            final byte[] expected = ShadowRig.payload(image);
            final long rec = ShadowRig.writeOk(rig.writer(R3), image, ShadowKind.ALIGNED, ShadowRig.cursor(4_096))
                    .recordingId();
            final ShadowEntry e = rig.catalog().scan().entry(rec);
            assertEquals(ShadowImageBlock.LENGTH + LEN, e.header().payloadLength());
            final LoadResult r = rig.loader().load(e, into());
            assertTrue(r.toString(), r.ok());
            assertEquals(LEN, r.loaded().length());
            final byte[] got = new byte[LEN];
            r.loaded().payload().getBytes(0, got);
            assertArrayEquals(expected, got);
            assertEquals(4_096, r.loaded().cursor().logPosition());
        }
    }

    /** Two images swapped under each other's header, and an image cut short: refused, the older copy is offered. */
    @Test
    public void swappedAndTruncatedImagesAreRefused() {
        try (ShadowRig rig = new ShadowRig()) {
            final byte[] a = image(1);
            final byte[] b = image(2);
            final byte[] good = image(3);
            rig.raw(at(500, 1, good), good, Raw.COMPLETE);
            final ShadowHeader ha = at(1_000, 2, a);
            final ShadowHeader hb = at(2_000, 3, b);
            final long swappedA = rig.rawBody(ha, b, ShadowRig.body(hb, b), Raw.COMPLETE).recordingId();
            final byte[] bodyA = ShadowRig.body(ha, a);
            final long swappedB = rig.rawBody(ShadowRig.lengthAndDigest(hb, bodyA.length, ShadowRig.digest(bodyA)), a,
                    bodyA, Raw.COMPLETE).recordingId();
            final ShadowHeader hc = at(3_000, 4, a);
            final long cut = rig.rawBody(hc, a, Arrays.copyOf(ShadowRig.body(hc, a), LEN - 100), Raw.COMPLETE)
                    .recordingId();
            final ShadowCatalog.Scan s = rig.catalog().verifyAllComplete();
            assertTrue(s.entry(swappedA).reason(), s.entry(swappedA).reason().startsWith("payload digest"));
            assertTrue(s.entry(swappedB).reason(), s.entry(swappedB).reason().startsWith("IMAGE_LABEL_MISMATCH("));
            assertEquals(State.CORRUPT, s.entry(cut).state());
            assertEquals(1, s.verified().size());
            assertEquals(500, s.verified().get(0).logPosition());
        }
    }

    /** A copy of format version 1 is listed, refused by name, counted, and never offered. */
    @Test
    public void anotherFormatVersionIsRefusedByNameAndCounted() {
        try (ShadowRig rig = new ShadowRig()) {
            final byte[] good = image(3);
            rig.raw(at(500, 1, good), good, Raw.COMPLETE);
            final byte[] old = image(1);
            final ShadowHeader h = ShadowRig.lengthAndDigest(at(1_000, 2, old), old.length, ShadowRig.digest(old));
            final UnsafeBuffer header = new UnsafeBuffer(new byte[ShadowHeader.LENGTH]);
            h.encode(header, 0);
            header.putInt(ShadowHeader.O_VERSION, 1, ByteOrder.LITTLE_ENDIAN);
            final int crc = ShadowHeader.sealCrc(header, 0);
            final UnsafeBuffer trailer = new UnsafeBuffer(new byte[ShadowTrailer.LENGTH]);
            ShadowTrailer.of(h, crc).encode(trailer, 0);
            final long rec = rig.rawMessages(h.alias().format(), header.byteArray(), Arrays.copyOf(old, CHUNK),
                    Arrays.copyOfRange(old, CHUNK, old.length), trailer.byteArray());
            final ShadowCatalog.Scan s = rig.catalog().verifyAllComplete();
            assertEquals(State.HEADER_INVALID, s.entry(rec).state());
            assertEquals("HEADER_VERSION_UNSUPPORTED", s.entry(rec).reason());
            assertTrue(s.entry(rec).versionUnsupported());
            assertEquals(1, rig.counters.get(ShadowCounters.Counter.CATALOG_VERSION_UNSUPPORTED));
            assertEquals(LoadResult.Kind.REFUSED, rig.loader().load(s.entry(rec), into()).kind());
            assertEquals(500, s.verified().get(0).logPosition());
        }
    }

    /**
     * The known limit, accepted: the digest carries no key, so a host that records a whole consistent copy, block and
     * header alike, is believed. The label rule catches mixed-up copies, not a host that writes its own.
     */
    @Test
    public void knownLimitABlockAndHeaderChangedTogetherVerify() {
        try (ShadowRig rig = new ShadowRig()) {
            final byte[] older = image(1);
            final long rec = rig.raw(at(2_000, 2, older), older, Raw.COMPLETE).recordingId();
            assertEquals(State.VERIFIED, rig.catalog().verifyAllComplete().entry(rec).state());
            assertEquals(0, rig.counters.get(ShadowCounters.Counter.IMAGE_LABEL_MISMATCH_TOTAL));
        }
    }
}
