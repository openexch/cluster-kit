// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

/** The number the alert about a log that is not cut goes by, {@code <engine>_shadow_snapshots_without_pair}. */
public final class HeldLog {

    private HeldLog() {
    }

    public static int snapshotsWithoutPair(final MemberShadowHousekeeping hk) {
        return hk.growth().snapshotsWithoutPair();
    }
}
