// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.BuildInfo;

/**
 * What {@code GET /state-check} says ({@link StateCheck}). Every key is always there; a value that is not known is
 * {@code null}:
 *
 * <pre>
 * {"id":"repair-42","state":"measured","position":193216736,"term":7,"role":"follower",
 *  "digest":"1234567890123456789","layout":7,"build":"1.2.3/1a2b3c4","bytes":1048576,"encodeMs":12,
 *  "imageWritten":true,"reason":null}
 * </pre>
 *
 * <p>{@code digest} is there only in the state {@code measured}. It is the payload digest the member's image of
 * {@code position} carries, as an unsigned decimal: compare the text. Equal digests at one position are equal state;
 * members of different {@code build} or {@code layout} may not be compared.</p>
 *
 * @param id           the request's id; null when idle or when the file could not be read as a request
 * @param position     the snapshot's log position
 * @param term         the leadership term: of the arming, then of the snapshot
 * @param leader       the member's role then, {@code "role":"leader"|"follower"}
 * @param digest       only meaningful with {@code MEASURED}
 * @param layout       the engine's payload layout number
 * @param build        {@code <version>/<build>}; {@code unknown} parts say nothing about equality
 * @param bytes        the engine image's size
 * @param encodeMs     how long the service thread stood still for the encoding
 * @param imageWritten this member's image of {@code position} is in its archive
 * @param reason       why the digest is not known, or, with a digest, why the image asked for was not written
 */
public record StateCheckAnswer(String id, State state, Long position, Long term, Boolean leader, Long digest,
                               Integer layout, String build, Long bytes, Long encodeMs, Boolean imageWritten,
                               Reason reason) {

    public enum State {
        /** No request since the process started. */
        IDLE,
        /** The next snapshot is measured; also while the digest is computed and the image is written. */
        ARMED,
        MEASURED,
        NOT_KNOWN;

        public String text() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    /** The {@code reason} is the name in lower case. New ones may be added: treat an unknown one as not known. */
    public enum Reason {
        // the request
        /** Not a request, or a value out of range. */
        MALFORMED,
        /** The file was there when this process started. */
        OLDER_THAN_PROCESS,
        /** Another content under an id this process has seen. */
        ID_USED,
        OTHER_GENESIS,
        EXPIRED,
        TOO_FAR_AHEAD,
        /** The file was removed before the snapshot. */
        WITHDRAWN,
        // the member
        NOT_SHADOW_MODE,
        NOT_READY,
        TERM_UNKNOWN,
        /** {@code write=true} on the leader. */
        WRITE_ON_LEADER,
        /** The leader or the term changed between the arming and the snapshot. */
        LEADER_CHANGED,
        /** This member's state has entries that are not in the cluster's log; the member is ending. */
        DROPPED_ENTRIES,
        /** This member holds no image buffer (it has just started, writes no images, or is short of memory). */
        NO_WRITER,
        // the snapshot
        /** The engine was ahead of the snapshot's position. */
        SKIP_WINDOW,
        /** The snapshot itself was a full image. */
        FULL_IMAGE,
        /** An earlier image is still being written. */
        BUSY,
        /**
         * The pause is above {@code max_pause_ms} by this member's own last encoding, scaled to its state now; or an
         * encoding for the check alone reached the limit and was stopped there.
         */
        PAUSE_TOO_LONG,
        /** As {@link #PAUSE_TOO_LONG}, by a guess: this member has no encoding of its own to go by. */
        PAUSE_UNKNOWN,
        BUFFER_TOO_SMALL,
        ENCODE_FAILED,
        DIGEST_FAILED,
        // beside a digest
        /** The digest is good, the image was not written. */
        WRITE_FAILED;

        public String text() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    static StateCheckAnswer idle(final BuildInfo build) {
        return new StateCheckAnswer(null, State.IDLE, null, null, null, null, null, text(build), null, null, null, null);
    }

    static StateCheckAnswer notKnown(final String id, final BuildInfo build, final Reason reason) {
        return new StateCheckAnswer(id, State.NOT_KNOWN, null, null, null, null, null, text(build), null, null, null,
                reason);
    }

    static StateCheckAnswer armed(final String id, final BuildInfo build, final long term, final boolean leader) {
        return new StateCheckAnswer(id, State.ARMED, null, term, leader, null, null, text(build), null, null, null, null);
    }

    static String text(final BuildInfo build) {
        return build.version() + "/" + build.build();
    }

    public String toJson() {
        return "{\"id\":" + quoted(id) + ",\"state\":" + quoted(state.text()) + ",\"position\":" + position
                + ",\"term\":" + term + ",\"role\":" + (leader == null ? "null" : leader ? "\"leader\"" : "\"follower\"")
                + ",\"digest\":" + (digest == null ? "null" : quoted(Long.toUnsignedString(digest)))
                + ",\"layout\":" + layout + ",\"build\":" + quoted(build) + ",\"bytes\":" + bytes
                + ",\"encodeMs\":" + encodeMs + ",\"imageWritten\":" + imageWritten + ",\"reason\":"
                + (reason == null ? "null" : quoted(reason.text())) + "}";
    }

    /** Ids and build tokens are checked character sets without a quote or a backslash. */
    private static String quoted(final String s) {
        return s == null ? "null" : "\"" + s + "\"";
    }
}
