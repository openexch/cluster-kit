// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** Settings of shadow mode on a host that names no mode. */
public class ShadowModeUnsetTest {

    private static SnapshotModeSettings boot(final Map<String, String> env) {
        return MemberShadowBoot.settings((name, property) -> env.get(name), true);
    }

    @Test
    public void theModeIsNamedOrNoShadowSettingIs() {
        assertEquals("SNAPSHOT_MODE is not set, but SHADOW_PULL_SOURCES=b:1,c:1 SHADOW_PRODUCER=every-follower are: set"
                + " SNAPSHOT_MODE=shadow to use them or SNAPSHOT_MODE=off to run without", assertThrows(
                IllegalArgumentException.class, () -> boot(Map.of("SHADOW_PRODUCER", "every-follower",
                        "SHADOW_PULL_SOURCES", "b:1,c:1"))).getMessage());
        assertEquals("SNAPSHOT_MODE is not set, but SHADOW_RETAIN_N=3 is: set SNAPSHOT_MODE=shadow to use them or"
                + " SNAPSHOT_MODE=off to run without", assertThrows(IllegalArgumentException.class,
                () -> boot(Map.of("SHADOW_RETAIN_N", "3"))).getMessage());
        assertEquals(SnapshotMode.OFF, boot(Map.of("SNAPSHOT_MODE", "off", "SHADOW_RETAIN_N", "3")).mode());
        assertEquals("a row that is not shadow mode's", SnapshotMode.OFF,
                boot(Map.of("CONSENSUS_SNAPSHOT_MAX_BYTES", "8192")).mode());
    }
}
