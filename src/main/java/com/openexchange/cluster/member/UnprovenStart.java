// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowEntry;

/**
 * A member started from an image that one producer computed: a wrong state in that image would not show. What its archive
 * holds later can prove the start; an image pair that this member had no part in cannot.
 *
 * @param position the image's position
 * @param producer who computed it ({@code F1}, {@code R3})
 * @param digest   the digest of its state
 * @param above    the newest position of anything this member held or restored at the start: an image of its own above
 *                 it was computed from the state it started with
 */
record UnprovenStart(long position, String producer, long digest, long above) {

    /**
     * Why the start is proven, or null: another producer computed the same image, or this member's own image of a later
     * position is one of a pair. While a copy at the start's position differs, nothing proves it.
     */
    String proof(final ShadowCatalog.Scan scan, final int memberId) {
        for (final LogicalShadow s : scan.conflicts()) {
            if (s.logPosition() == position) {
                return null;
            }
        }
        String proof = null;
        for (final LogicalShadow s : scan.usable()) {
            if (s.logPosition() == position) {
                for (final ShadowEntry e : s.copies()) {
                    if (e.header().payloadDigest() != digest) {
                        return null;
                    }
                    if (!e.producer().equals(producer)) {
                        proof = e.producer() + " computed the same image";
                    }
                }
            } else if (proof == null && s.logPosition() > above && s.pair()
                    && s.producers().containsKey("F" + memberId)) {
                proof = "this member's own image at " + s.logPosition() + " is one of the equal ones of "
                        + s.producers().keySet();
            }
        }
        return proof;
    }
}
