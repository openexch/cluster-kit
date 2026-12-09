// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** A name under a process's own prefixes that it does not read refuses the boot; names elsewhere are not judged. */
public class UnknownSettingsTest {

    private static final List<String> ENV = List.of("CORE_");
    private static final List<String> PROPS = List.of("core.");
    private static final Set<String> READ = Set.of("CORE_ROLE", "CORE_NODE_PORT", "core.role", "core.node.port");

    @Test
    public void everyNameReadIsAccepted() {
        assertNull(UnknownSettings.refusal("core-cluster.jar", ENV, PROPS, READ,
                List.of("CORE_ROLE", "CORE_NODE_PORT", "PATH", "HOME", "AERON_DIR"),
                List.of("core.role", "java.version", "aeron.dir")));
    }

    @Test
    public void namesOutsideThePrefixesAreNotJudged() {
        assertNull(UnknownSettings.refusal("core-cluster.jar", ENV, PROPS, READ,
                List.of("XCORE_X", "core_lower", "MATCH_ENGINE_IMPL"), List.of("corex.y", "CORE.X")));
    }

    @Test
    public void aMisspeltEnvironmentVariableIsRefusedByName() {
        final String line = UnknownSettings.refusal("core-cluster.jar", ENV, PROPS, READ,
                List.of("CORE_ROLE", "CORE_NODE_PROT"), List.of());
        assertTrue(line, line.startsWith("FATAL: core-cluster.jar refused to start: the environment variable "
                + "CORE_NODE_PROT is not a setting of this process"));
        assertTrue("names what it reads: " + line, line.contains("CORE_NODE_PORT CORE_ROLE core.node.port core.role"));
    }

    @Test
    public void anUnknownPropertyIsRefusedAndEveryUnknownNameIsListed() {
        final String line = UnknownSettings.refusal("match-cluster.jar", List.of("MATCH_", "ME_"), List.of("match."),
                Set.of("ME_AUTH_KEYS"), List.of("ME_AUTH_KEYS", "ME_AUTH_KEYS_FILE", "MATCH_STATE_DIR"),
                List.of("match.x", "user.dir"));
        assertTrue(line, line.contains("the environment variables MATCH_STATE_DIR, ME_AUTH_KEYS_FILE and the system "
                + "property match.x are not a setting of this process"));
    }

    @Test
    public void anEmptyNameUnderThePrefixIsStillSetAndTheLineNeverCarriesAValue() {
        // The prefix itself (CORE_=...) is a name under the prefix and not read.
        final String line = UnknownSettings.refusal("p", ENV, PROPS, READ, List.of("CORE_"), List.of());
        assertTrue(line, line.contains("the environment variable CORE_ is not"));
        assertFalse(line.contains("="));
    }

    @Test
    public void anEmptyPrefixIsRefused() {
        assertThrows(IllegalArgumentException.class,
                () -> UnknownSettings.refusal("p", List.of(""), PROPS, READ, List.of(), List.of()));
        assertThrows(IllegalArgumentException.class,
                () -> UnknownSettings.refusal("p", ENV, List.of(""), READ, List.of(), List.of()));
    }

    @Test
    public void noPropertyPrefixJudgesNoProperty() {
        assertNull(UnknownSettings.refusal("p", ENV, List.of(), READ, List.of("CORE_ROLE"), List.of("core.anything")));
        assertEquals(null, UnknownSettings.refusal("p", ENV, List.of(), READ, null, null));
    }
}
