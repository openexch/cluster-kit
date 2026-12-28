// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

/**
 * When the designated follower takes an image although serializing it fills more of the log window than the budget allows
 * ({@link ProducerWindowGuard}). Without an image the log is never cut and the disk fills, which stops the exchange for
 * good. An image that still fits the window makes nobody wait. One that does not costs the follower its place in the
 * log until it has caught up, and commits wait when too few others are left. So:
 *
 * <ul>
 *   <li>after {@value #SKIPS} snapshots in a row skipped for the window, the third is taken;</li>
 *   <li>one that fits the window is taken then whoever is away;</li>
 *   <li>one that does not, not while another member is away or behind: the majority then hangs on the follower that stands still. The
 *       image waits until the others are back, or until {@value #DISK_USED_PCT} % of the member's volume is used.
 *       From there on every third is taken whoever is away.</li>
 * </ul>
 *
 * <p>Where every follower writes there is no such rule: an image that fits is taken at every snapshot, and one that does
 * not is never taken, because both followers would stand still at once. {@code FullImageFallback} bounds the log there.</p>
 *
 * <p>Pure. How long an image takes is no bound of its own: the work serves the Aeron client on the way
 * ({@code LongWork}).</p>
 */
public final class OverdueImageRule {

    public static final int SKIPS = 2;
    /** Below the usual alarm for a full volume, so the log is cut before an operator is called for it. */
    public static final int DISK_USED_PCT = 70;

    /** What to do with an image above the budget. */
    public enum Verdict {
        /** Not overdue yet. */
        SKIP,
        /** Overdue and it does not fit the window; waits for the member that is away or behind. */
        WAIT,
        /** Overdue, and it fits the window: nobody waits for it. */
        TAKE_FITS,
        /** Overdue, it does not fit, and every other member is up to date. */
        TAKE,
        /** Overdue, it does not fit, a member is away or behind, and the volume fills. */
        TAKE_DISK;

        public boolean takes() {
            return this == TAKE_FITS || this == TAKE || this == TAKE_DISK;
        }
    }

    private OverdueImageRule() {
    }

    /**
     * @param skippedInARow window skips in a row before this snapshot
     * @param fitsWindow    {@link ProducerWindowGuard#fits}
     * @param othersUp      every other member's log reached this one's a moment ago; false when it is not known
     * @param diskUsedPct   of the volume the member's log is on; -1 unknown
     */
    public static Verdict decide(final int skippedInARow, final boolean fitsWindow, final boolean othersUp,
                                 final int diskUsedPct) {
        if (skippedInARow < SKIPS) {
            return Verdict.SKIP;
        }
        if (fitsWindow) {
            return Verdict.TAKE_FITS;
        }
        if (othersUp) {
            return Verdict.TAKE;
        }
        return diskUsedPct >= DISK_USED_PCT ? Verdict.TAKE_DISK : Verdict.WAIT;
    }
}
