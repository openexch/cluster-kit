// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

/**
 * Whether state applied up to a position in a term holds entries that are not in the cluster's log. The host says it
 * from the terms it knows ({@code KnownTerms}); this package opens no {@code RecordingLog}.
 */
@FunctionalInterface
public interface DroppedState {
    /** No term is known that says so. */
    DroppedState NONE = (term, position) -> false;

    boolean dropped(long leadershipTermId, long logPosition);

    /** The copies of a usable image have one term. */
    default boolean dropped(final LogicalShadow image) {
        return dropped(image.representative().header().leadershipTermId(), image.logPosition());
    }
}
