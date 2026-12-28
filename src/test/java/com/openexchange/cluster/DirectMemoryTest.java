// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public class DirectMemoryTest {

    private static final long MB = 1024 * 1024;

    @Test
    public void whatFitsBesideTheTakenMemoryIsNotRefused() {
        assertNull(DirectMemory.refusal("X=64", 64 * MB, 384 * MB, 320 * MB));
        assertNotNull(DirectMemory.refusal("X=64", 64 * MB + 1, 384 * MB, 320 * MB));
        assertNull(DirectMemory.refusal("X=1", 1)); // this JVM's own numbers
        assertNotNull(DirectMemory.refusal("X=huge", Long.MAX_VALUE));
    }

    @Test
    public void theRefusalNamesTheSettingAndBothSizes() {
        assertEquals("X=512 needs 512 MB of direct memory, and this JVM allows 384 MB, of which 12 MB are taken: raise"
                + " -XX:MaxDirectMemorySize (without it the limit is the heap's) or lower the setting",
                DirectMemory.refusal("X=512", 512 * MB, 384 * MB, 12 * MB - 5));
    }
}
