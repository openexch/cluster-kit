// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Which local shadow copies came straight from their own producer's archive, for the witness rule: a producer's name
 * counts only from its own archive. {@code F<id>} is member id's, read from the archive the members table names for
 * it; {@code R<slot>} is a replica's, read from a source that is no member's archive. A copy another archive relayed is
 * good to restore from and no witness.
 *
 * <p>An archive does not say where a replicated recording came from (its descriptor is the source's), so the puller
 * records it here when it accepted a copy (VERIFIED, and never purged by the puller afterwards) and the writer when it
 * finished one: a copy that may still be given up is no witness. Not persisted, like {@link ShadowVerdicts}:
 * a copy without a record (one an earlier process fetched) is no witness, so after a restart a member counts witnesses
 * again from the next snapshot on. Thread-safe; values immutable.</p>
 */
public final class ShadowOrigins {

    private record Copy(long recordingId, ShadowAlias alias) {
    }

    private final int memberId;
    private final Map<String, Integer> memberOfArchive;
    private final Map<Copy, String> origins = new ConcurrentHashMap<>();

    /**
     * @param memberId        this member's cluster member id
     * @param memberOfArchive each member's archive endpoint ({@code host:port}, as the members table and
     *                        {@code SHADOW_PULL_SOURCES} spell it) to its member id
     */
    public ShadowOrigins(final int memberId, final Map<String, Integer> memberOfArchive) {
        this.memberId = memberId;
        this.memberOfArchive = Map.copyOf(memberOfArchive);
        if (memberId < 0 || !this.memberOfArchive.containsValue(memberId)) {
            throw new IllegalArgumentException("member " + memberId + " is not in the members table "
                    + this.memberOfArchive);
        }
    }

    /** True when {@code source} ({@code host:port}) is the archive of the producer {@code alias} names. */
    boolean direct(final ShadowAlias alias, final String source) {
        final Integer member = memberOfArchive.get(source);
        return alias.producerKind() == ProducerKind.FOLLOWER.code()
                ? member != null && member == alias.producerId()
                : alias.producerKind() == ProducerKind.REPLICA.code() && member == null;
    }

    /** An accepted copy read from {@code source}: from this call on it can witness. */
    void pulled(final long recordingId, final ShadowAlias alias, final String source) {
        if (direct(alias, source)) {
            origins.put(new Copy(recordingId, alias), source);
        }
    }

    /** A new recording has this id: an origin recorded under the same id before is not its own. */
    void forget(final long recordingId) {
        origins.keySet().removeIf(copy -> copy.recordingId() == recordingId);
    }

    /** A copy this member's own writer recorded. */
    void written(final long recordingId, final ShadowAlias alias) {
        if (alias.producerKind() == ProducerKind.FOLLOWER.code() && alias.producerId() == memberId) {
            origins.put(new Copy(recordingId, alias), "member " + memberId);
        }
    }

    /** The archive {@code e} came from when that is its producer's own, else null. */
    String of(final ShadowEntry e) {
        Objects.requireNonNull(e, "e");
        return e.alias() == null ? null : origins.get(new Copy(e.recordingId(), e.alias()));
    }
}
