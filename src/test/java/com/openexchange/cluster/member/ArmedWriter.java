// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.shadow.ShadowWriterThread;

/** The writer a housekeeping armed, for tests outside this package. */
public final class ArmedWriter {

    private ArmedWriter() {
    }

    public static boolean isArmed(final MemberShadowHousekeeping hk) {
        return hk.armedProducer() != null;
    }

    public static boolean isIdle(final MemberShadowHousekeeping hk) {
        return hk.armedProducer().thread().isIdle();
    }

    public static boolean offer(final MemberShadowHousekeeping hk, final ShadowWriterThread.Request request) {
        return hk.armedProducer().thread().offer(request);
    }
}
