// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import org.junit.After;
import org.junit.Test;

import java.util.Arrays;
import java.util.HexFormat;

import static com.openexchange.cluster.auth.AuthTestPolicies.ME;
import static com.openexchange.cluster.auth.AuthTestPolicies.NONE;
import static com.openexchange.cluster.auth.AuthTestPolicies.SA;
import static com.openexchange.cluster.auth.AuthTestPolicies.SB;
import static com.openexchange.cluster.auth.AuthTestPolicies.meRequired;
import static com.openexchange.cluster.auth.AuthTestPolicies.only;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The 38-byte v1 credential, one kit copy (the original bytes). */
public class ClusterCredentialsTest {

    private static final byte[] SECRET = HexFormat.of().parseHex(SA);

    @After
    public void clear() {
        System.clearProperty(ME.credentialProperty());
    }

    @Test
    public void roundTripsAndParsesByNameRootAndCode() {
        final ClusterCredentials c = new ClusterCredentials(ClusterSessionClass.BRIDGE, 3, SECRET);
        assertEquals(ClusterCredentials.ENCODED_LENGTH, c.encode().length);
        final ClusterCredentials d = ClusterCredentials.decode(c.encode());
        assertEquals(ClusterSessionClass.BRIDGE, d.sessionClass());
        assertEquals(3, d.classCode());
        assertEquals(3, d.keyId());
        assertArrayEquals(SECRET, d.secret());
        assertArrayEquals(c.encode(), ClusterCredentials.fromSpec("3:BRIDGE:" + SA).encode());
        assertArrayEquals(c.encode(), ClusterCredentials.fromSpec("3:bridge:" + SA).encode());
        assertArrayEquals(c.encode(), ClusterCredentials.fromSpec(" 3 : 3 : " + SA).encode());
        for (final io.aeron.security.CredentialsSupplier s : new io.aeron.security.CredentialsSupplier[] {
            c.sessionSupplier(), c.archiveSupplier(), c.backupSupplier()}) {
            assertEquals("a six-byte hello, never the secret", 6, s.encodedCredentials().length);
            assertEquals(0, s.onChallenge(new byte[4]).length);
        }
        assertFalse("never prints the secret", c.toString().contains(SA));
    }

    @Test
    public void goldenBytes() {
        // [u8 1][u8 class][i32 keyId LE][32 B]: the C++ goldens and credentials.py produce the same bytes.
        assertEquals("010206000000" + SA, HexFormat.of().formatHex(ClusterCredentials.fromSpec("6:FORWARDER:" + SA).encode()));
        assertEquals("0104feffffff" + SA, HexFormat.of().formatHex(ClusterCredentials.fromSpec("-2:ADMIN:" + SA).encode()));
        assertEquals("0107ffffff7f" + SA, HexFormat.of().formatHex(ClusterCredentials.fromSpec("2147483647:REPLICA:" + SA).encode()));
    }

    @Test
    public void rootUppercasingSurvivesATurkishDefaultLocale() {
        final java.util.Locale prior = java.util.Locale.getDefault();
        java.util.Locale.setDefault(java.util.Locale.forLanguageTag("tr-TR"));
        try {
            assertEquals(ClusterSessionClass.ADMIN, ClusterCredentials.fromSpec("4:admin:" + SA).sessionClass());
            assertEquals(ClusterSessionClass.REPLICA, ClusterCredentials.fromSpec("7:replica:" + SA).sessionClass());
            assertEquals(ClusterSessionClass.BRIDGE, ClusterCredentials.fromSpec("3:bridge:" + SA).sessionClass());
        } finally {
            java.util.Locale.setDefault(prior);
        }
    }

    @Test
    public void foreignBytesAndBadSpecsAreRefused() {
        assertNull(ClusterCredentials.decode(null));
        assertNull(ClusterCredentials.decode(new byte[0]));
        assertNull(ClusterCredentials.decode(new byte[ClusterCredentials.ENCODED_LENGTH - 1]));
        assertNull(ClusterCredentials.decode(new byte[ClusterCredentials.ENCODED_LENGTH + 1]));
        final byte[] good = new ClusterCredentials(ClusterSessionClass.TOOL, 1, SECRET).encode();
        final byte[] badVersion = good.clone();
        badVersion[0] = 2;
        assertNull(ClusterCredentials.decode(badVersion));
        for (int code : new int[] {0, 10, 255}) {
            final byte[] badClass = good.clone();
            badClass[1] = (byte) code;
            assertNull("class " + code, ClusterCredentials.decode(badClass));
        }
        assertThrows(IllegalArgumentException.class, () -> new ClusterCredentials(ClusterSessionClass.UNSET, 1, SECRET));
        assertThrows(IllegalArgumentException.class,
                () -> new ClusterCredentials(ClusterSessionClass.TOOL, 1, Arrays.copyOf(SECRET, 16)));
        for (String bad : new String[] {"1:TOOL", "1:NOBODY:" + SA, "1:10:" + SA, "1:0:" + SA, "1:UNSET:" + SA,
                "1:ADMIN:abcd", "x:ADMIN:" + SA, "1:ADMIN:" + SA + ":9"}) {
            assertThrows(bad, IllegalArgumentException.class, () -> ClusterCredentials.fromSpec(bad));
        }
    }

    @Test
    public void theCredentialIsReadFromTheEnvironment() {
        assertNull(ClusterCredentials.fromEnvironment(ME, NONE, NONE));
        assertNull("blank is unset", ClusterCredentials.fromEnvironment(ME, only("ME_AUTH_CREDENTIAL", " "), NONE));
        final IllegalStateException unset = assertThrows(IllegalStateException.class,
                () -> meRequired(null, ClusterSessionClass.REPLICA));
        assertEquals("ME_AUTH_CREDENTIAL is not set; this client cannot authenticate to the match cluster",
                unset.getMessage());
        assertEquals(ClusterSessionClass.FORWARDER,
                ClusterCredentials.fromEnvironment(ME, only("ME_AUTH_CREDENTIAL", "7:FORWARDER:" + SA), NONE)
                        .sessionClass());
        final IllegalStateException wrong = assertThrows(IllegalStateException.class,
                () -> meRequired("7:FORWARDER:" + SA, ClusterSessionClass.REPLICA));
        assertEquals("ME_AUTH_CREDENTIAL claims class FORWARDER (keyId 7); this client must present [REPLICA]",
                wrong.getMessage());
        final ClusterCredentials c = meRequired("7:REPLICA:" + SA, ClusterSessionClass.REPLICA);
        assertEquals(7, c.keyId());
        assertArrayEquals(SECRET, c.secret());
        final IllegalStateException malformed = assertThrows(IllegalStateException.class,
                () -> meRequired("7:REPLICA:zz"));
        assertTrue(malformed.getMessage(), malformed.getMessage().startsWith("ME_AUTH_CREDENTIAL is malformed: "));
        assertFalse(malformed.getMessage(), malformed.getMessage().contains("-D"));
    }

    /** A system property puts the secret in the process arguments: set at all, it is refused, never read. */
    @Test
    public void aCredentialPropertyIsRefusedWithoutItsValue() {
        final String refusal = "-Dmatch.auth.credential is set; the client credential is read only from the"
                + " environment variable ME_AUTH_CREDENTIAL (a system property shows the secret in the process list):"
                + " remove the property";
        for (final String value : new String[] {"7:REPLICA:" + SA, "7:REPLICA:" + SB, "", " ", "x"}) {
            // the property alone: refused, not read
            IllegalStateException e = assertThrows(IllegalStateException.class,
                    () -> ClusterCredentials.requireFrom(NONE, only("match.auth.credential", value),
                            "match.auth.credential", "ME_AUTH_CREDENTIAL", "match", ClusterSessionClass.REPLICA));
            assertEquals(refusal, e.getMessage());
            assertNull("no cause to print", e.getCause());
            // beside a valid environment variable: still refused
            e = assertThrows(IllegalStateException.class,
                    () -> ClusterCredentials.requireFrom(only("ME_AUTH_CREDENTIAL", "7:REPLICA:" + SA),
                            only("match.auth.credential", value), "match.auth.credential", "ME_AUTH_CREDENTIAL",
                            "match", ClusterSessionClass.REPLICA));
            assertEquals(refusal, e.getMessage());
            final IllegalArgumentException viaEnv = assertThrows(IllegalArgumentException.class,
                    () -> ClusterCredentials.fromEnvironment(ME, NONE, only("match.auth.credential", value)));
            assertEquals(refusal, viaEnv.getMessage());
        }
    }

    /** The production entry points consult the real system properties: a set property refuses there too. */
    @Test
    public void theProductionReadRefusesASetProperty() {
        System.setProperty(ME.credentialProperty(), "7:REPLICA:" + SA);
        final IllegalStateException required = assertThrows(IllegalStateException.class,
                () -> ClusterCredentials.requireFromEnvironment(ME, ClusterSessionClass.REPLICA));
        assertTrue(required.getMessage(), required.getMessage().startsWith("-Dmatch.auth.credential is set"));
        assertFalse(required.getMessage(), required.getMessage().contains(SA));
        final IllegalStateException standalone = assertThrows(IllegalStateException.class,
                () -> ClusterCredentials.requireFromEnvironment("match.auth.credential", "ME_AUTH_CREDENTIAL",
                        "match"));
        assertEquals(required.getMessage(), standalone.getMessage());
        // the public environment seam cannot switch the property check off: it reads the real system properties
        final IllegalStateException seam = assertThrows(IllegalStateException.class,
                () -> ClusterCredentials.requireFrom(only("ME_AUTH_CREDENTIAL", "7:REPLICA:" + SA),
                        "match.auth.credential", "ME_AUTH_CREDENTIAL", "match", ClusterSessionClass.REPLICA));
        assertEquals(required.getMessage(), seam.getMessage());
        assertThrows(IllegalArgumentException.class, () -> ClusterCredentials.fromEnvironment(ME));
    }
}
