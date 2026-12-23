// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import org.junit.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;

import static com.openexchange.cluster.auth.AuthTestPolicies.CORE;
import static com.openexchange.cluster.auth.AuthTestPolicies.ME;
import static com.openexchange.cluster.auth.AuthTestPolicies.SA;
import static com.openexchange.cluster.auth.AuthTestPolicies.SB;
import static com.openexchange.cluster.auth.AuthTestPolicies.NONE;
import static com.openexchange.cluster.auth.AuthTestPolicies.meRequired;
import static com.openexchange.cluster.auth.AuthTestPolicies.only;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * A refusal of a key table entry or a credential never carries the input: not in its message, its toString, a
 * cause's message or a printed stack trace. Fields in the wrong order put the secret where another field is
 * expected, and the engines print the refusal at boot. Every error path is driven with the two secrets, SA
 * (first character a digit) and SB (first character a letter), placed in every field.
 */
public class AuthParseNoEchoTest {

    /** 40 decimal digits of pi, then 24 hex digits: an all-digit stretch a broken separator can cut a keyId from. */
    static final String SC = "3141592653589793238462643383279502884197" + "abcdef0123456789abcdef01";

    private static final String[] SECRETS = {SA, SB, SC};

    /**
     * Message, toString and stack trace of the whole chain hold neither the secret nor any 16 chars of it, nor
     * any 6-character all-digit window of it (a keyId cut out of a digit stretch is up to 10 digits).
     */
    static void assertNoEcho(final Throwable thrown, final String secret) {
        assertNotNull(thrown);
        assertNull("no cause is chained: " + thrown.getCause(), thrown.getCause());
        final StringBuilder all = new StringBuilder();
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            all.append(t.getMessage()).append('\n').append(t).append('\n');
        }
        final StringWriter trace = new StringWriter();
        thrown.printStackTrace(new PrintWriter(trace));
        all.append(trace);
        final String text = all.toString().toLowerCase(Locale.ROOT);
        for (int i = 0; i + 16 <= secret.length(); i++) {
            final String part = secret.substring(i, i + 16).toLowerCase(Locale.ROOT);
            if (text.contains(part)) {
                fail("refusal echoes the secret (" + i + ".." + (i + 16) + "): " + thrown);
            }
        }
        for (int i = 0; i + 6 <= secret.length(); i++) {
            final String window = secret.substring(i, i + 6);
            if (window.chars().allMatch(Character::isDigit) && text.contains(window)) {
                fail("refusal echoes a digit stretch of the secret (" + i + ".." + (i + 6) + "): " + thrown);
            }
        }
    }

    private static IllegalArgumentException tableRefusal(final String spec, final AuthPolicy policy,
                                                         final String secret, final String expected) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> AuthKeyTable.fromSpec(spec, policy));
        assertNoEcho(e, secret);
        assertTrue(e.getMessage(), e.getMessage().contains(expected));
        if (!spec.contains(";")) {
            final String[] p = spec.trim().split(":");
            if (p.length < 3 || !ClusterCredentials.isSecretHex(p[2])) {
                assertFalse("a keyId only beside a 64-hex secret field: " + e.getMessage(),
                        e.getMessage().contains("(keyId "));
            }
        }
        return e;
    }

    /** A separator broken inside the secret's digit stretch: the keyId field is 8 digits of the secret. */
    @Test
    public void aKeyIdCutFromTheSecretIsNeverNamed() {
        final String keyId = SC.substring(0, 8);
        final String rest = SC.substring(8);
        final IllegalArgumentException table = tableRefusal(keyId + ":" + rest + ":0:ADMIN", CORE, SC,
                "CORE_AUTH_KEYS entry 1: field 2 (session class) is not a known class");
        assertFalse(table.getMessage(), table.getMessage().contains(keyId));
        tableRefusal(keyId + ":ADMIN:" + rest + "::users=*", CORE, SC, "CORE_AUTH_KEYS entry 1: field 3 (secret)");
        tableRefusal(SC.substring(0, 9) + ":ADMIN:" + SC.substring(9) + "00000000000:7:users=*", CORE, SC,
                "CORE_AUTH_KEYS entry 1: field 3 (secret)");
        final IllegalArgumentException cred = credRefusal(keyId + ":" + rest + ":ADMIN", SC,
                "credential is malformed: field 2 (session class) is not a known class");
        assertFalse(cred.getMessage(), cred.getMessage().contains(keyId));
        credRefusal(keyId + ":ADMIN:" + rest, SC, "credential is malformed: field 3 (secret)");
        final IllegalStateException required = assertThrows(IllegalStateException.class,
                () -> meRequired(keyId + ":" + rest + ":ADMIN", ClusterSessionClass.REPLICA));
        assertNoEcho(required, SC);
        assertEquals("ME_AUTH_CREDENTIAL is malformed: field 2 (session class) is not a"
                + " known class; expected a name or code of one of " + ClusterSessionClass.KNOWN,
                required.getMessage());
        // beside a 64-hex secret field the keyId cannot be a piece of it, and is named
        tableRefusal("31415926:NOBODY:" + SA + "::users=*", CORE, SA,
                "CORE_AUTH_KEYS entry 1 (keyId 31415926): field 2");
    }

    @Test
    public void knownListsEveryClassButUnsetInDeclarationOrder() {
        final StringBuilder b = new StringBuilder("[");
        for (ClusterSessionClass c : ClusterSessionClass.values()) {
            if (c != ClusterSessionClass.UNSET) {
                b.append(b.length() == 1 ? "" : ", ").append(c).append('(').append(c.code()).append(')');
                assertEquals(c, ClusterSessionClass.parse(c.name()));
                assertEquals(c, ClusterSessionClass.parse(Integer.toString(c.code())));
            }
        }
        assertEquals(b.append(']').toString(), ClusterSessionClass.KNOWN);
        assertEquals("[GATEWAY(1), FORWARDER(2), BRIDGE(3), ADMIN(4), TOOL(5), TREASURY(6), REPLICA(7), PRICE(8),"
                        + " PROJECTOR(9)]",
                ClusterSessionClass.KNOWN);
    }

    @Test
    public void keyTableFieldsPermutedNeverEchoTheSecret() {
        for (String s : SECRETS) {
            // a field count that is not 3..5
            tableRefusal(s, CORE, s, "CORE_AUTH_KEYS entry 1: malformed entry with 1 part(s)");
            tableRefusal(s + ":ADMIN", CORE, s, "CORE_AUTH_KEYS entry 1: malformed entry with 2 part(s)");
            tableRefusal("1:ADMIN:" + s + "::users=*:" + s, CORE, s, "malformed entry with 6 part(s)");
            // field 1 (keyId)
            final List<Function<String, String>> keyIdFirst = new ArrayList<>();
            keyIdFirst.add(x -> x + ":ADMIN:1::users=*");
            keyIdFirst.add(x -> x + ":1:ADMIN::users=*");
            keyIdFirst.add(x -> "ADMIN:" + x + ":1::users=*");
            keyIdFirst.add(x -> "ADMIN:1:" + x + "::users=*");
            keyIdFirst.add(x -> x + ":ADMIN:1");
            keyIdFirst.add(x -> "users=*:1:ADMIN:" + x);
            for (Function<String, String> f : keyIdFirst) {
                final IllegalArgumentException e = tableRefusal(f.apply(s), CORE, s,
                        "CORE_AUTH_KEYS entry 1: field 1 (keyId) is not an int32; expected a decimal int");
                assertFalse("no keyId before it parsed: " + e.getMessage(), e.getMessage().contains("(keyId "));
            }
            // field 2 (session class): a leading digit takes the code path, a letter the name path
            tableRefusal("1:" + s + ":ADMIN::users=*", CORE, s,
                    "CORE_AUTH_KEYS entry 1: field 2 (session class) is not a known class; expected a name"
                            + " or code of one of [GATEWAY(1), FORWARDER(2), BRIDGE(3), ADMIN(4), TOOL(5),"
                            + " TREASURY(6), REPLICA(7), PRICE(8), PROJECTOR(9)]");
            tableRefusal("1:" + s + ":" + s + "::users=*", CORE, s, "field 2 (session class) is not a known class");
            tableRefusal("1:" + s + "::users=*", CORE, s, "field 2 (session class) is not a known class");
            tableRefusal("1:" + s.toUpperCase(Locale.ROOT) + ":ADMIN::users=*", CORE, s, "field 2 (session class)");
            tableRefusal("1:9" + s + ":ADMIN::users=*", CORE, s, "field 2 (session class)");
            // a class outside the policy, the secret in place
            tableRefusal("4:BRIDGE:" + s + "::users=*", ME, s,
                    "ME_AUTH_KEYS entry 1 (keyId 4): field 2 (session class) BRIDGE is not allowed by the match"
                            + " policy");
            // field 3 (secret)
            tableRefusal("1:ADMIN:users=*::" + s, CORE, s,
                    "CORE_AUTH_KEYS entry 1: field 3 (secret) is not hex; expected 64 hex digits");
            tableRefusal("1:ADMIN:zz" + s + "::users=*", CORE, s, "field 3 (secret) is not hex");
            tableRefusal("1:ADMIN:" + s + "g::users=*", CORE, s, "field 3 (secret) is not hex");
            tableRefusal("1:ADMIN:" + s + "0::users=*", CORE, s, "field 3 (secret) is not hex");
            tableRefusal("1:ADMIN:" + s + "00::users=*", CORE, s,
                    "field 3 (secret) is 33 bytes; expected 32 bytes (64 hex digits)");
            tableRefusal("1:ADMIN:" + s.substring(2) + "::users=*", CORE, s, "field 3 (secret) is 31 bytes");
            // field 4 (identity)
            tableRefusal("1:ADMIN:" + s + ":" + s + ":users=*", CORE, s,
                    "CORE_AUTH_KEYS entry 1 (keyId 1): field 4 (identity) is not an int32");
            tableRefusal("1:ADMIN:" + s + ":users=*:" + s, CORE, s, "field 4 (identity) is not an int32");
            // field 5 (users)
            tableRefusal("1:ADMIN:" + s + "::" + s, CORE, s, "field 5 (users) does not start with users=");
            tableRefusal("1:ADMIN:" + s + ":7:" + s, CORE, s, "field 5 (users) does not start with users=");
            tableRefusal("1:ADMIN:" + s + "::users=" + s, CORE, s,
                    "field 5 (users) id at position 1 is not an int64");
            tableRefusal("1:ADMIN:" + s + "::users=7|" + s, CORE, s, "field 5 (users) id at position 2");
            tableRefusal("1:ADMIN:" + s + "::users=*|" + s, CORE, s, "field 5 (users) mixes * with ids");
            tableRefusal("1:ADMIN:" + s + "::users=" + s + "|*", CORE, s, "field 5 (users) id at position 1");
            tableRefusal("1:ADMIN:" + s + "::users=7|*", CORE, s, "field 5 (users) mixes * with ids");
            tableRefusal("1:ADMIN:" + s + "::users=7||9", CORE, s, "field 5 (users) has a blank id at position 2");
            tableRefusal("1:ADMIN:" + s + "::users=7|7", CORE, s, "field 5 (users) lists an id twice");
            tableRefusal("1:ADMIN:" + s + "::users=", CORE, s, "field 5 (users) is an empty users=");
            tableRefusal("1:ADMIN:" + s, CORE, s, "field 5 (users) is missing");
            tableRefusal("1:ADMIN:" + s + ":", CORE, s, "field 5 (users) is missing");
            tableRefusal("2:FORWARDER:" + s + "::users=7", ME, s,
                    "field 5 (users): the match policy has no user scope");
            // a duplicate keyId, and a later entry's refusal does not carry an earlier entry
            tableRefusal("1:ADMIN:" + s + "::users=*;1:TOOL:" + s + "::users=*", CORE, s,
                    "CORE_AUTH_KEYS entry 2 (keyId 1): field 1 (keyId) repeats an earlier entry's keyId");
            tableRefusal("1:ADMIN:" + s + "::users=*;;" + s + ":TOOL:2::users=*", CORE, s,
                    "CORE_AUTH_KEYS entry 3: field 1 (keyId) is not an int32");
        }
    }

    @Test
    public void tooManyUsersNeverEchoes() {
        final StringBuilder ids = new StringBuilder();
        for (int i = 1; i <= 511; i++) {
            ids.append(i == 1 ? "" : "|").append(i);
        }
        for (String s : SECRETS) {
            tableRefusal("6:TREASURY:" + s + "::users=" + ids, CORE, s, "field 5 (users) lists 511 ids; at most 510");
        }
    }

    private static IllegalArgumentException credRefusal(final String spec, final String secret,
                                                        final String expected) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> ClusterCredentials.fromSpec(spec));
        assertNoEcho(e, secret);
        assertTrue(e.getMessage(), e.getMessage().contains(expected));
        return e;
    }

    private static final String[][] CRED_PERMUTED = {
            // {spec with S for the secret, the expected message}
            {"S", "credential is malformed: 1 part(s); expected keyId:CLASS:secretHex"},
            {"S:ADMIN", "credential is malformed: 2 part(s)"},
            {"1:ADMIN:S:9", "credential is malformed: 4 part(s)"},
            {"S:ADMIN:1", "credential is malformed: field 1 (keyId) is not an int32; expected keyId:CLASS:secretHex"},
            {"S:1:ADMIN", "field 1 (keyId) is not an int32"},
            {"ADMIN:S:1", "field 1 (keyId) is not an int32"},
            {"ADMIN:1:S", "field 1 (keyId) is not an int32"},
            {"1:S:ADMIN", "credential is malformed: field 2 (session class) is not a known class; expected a"
                    + " name or code of one of [GATEWAY(1), FORWARDER(2), BRIDGE(3), ADMIN(4), TOOL(5), TREASURY(6),"
                    + " REPLICA(7), PRICE(8), PROJECTOR(9)]"},
            {"1:S:S", "credential (keyId 1) is malformed: field 2 (session class) is not a known class"},
            {"1:9S:ADMIN", "field 2 (session class) is not a known class"},
            {"1:ADMIN:zzS", "credential is malformed: field 3 (secret) is not hex; expected 64 hex digits"},
            {"1:ADMIN:Sg", "field 3 (secret) is not hex"},
            {"1:ADMIN:S0", "field 3 (secret) is not hex"},
            {"1:ADMIN:S00", "credential is malformed: field 3 (secret) is 33 bytes; expected 32 bytes"},
    };

    @Test
    public void credentialFieldsPermutedNeverEchoTheSecret() {
        for (String s : SECRETS) {
            for (String[] row : CRED_PERMUTED) {
                final String spec = row[0].replace("S", s);
                final IllegalArgumentException e = credRefusal(spec, s, row[1]);
                final String[] p = spec.split(":");
                assertEquals("a keyId only once parsed and beside a 64-hex secret field: " + e.getMessage(),
                        p.length == 3 && p[0].matches("-?\\d+") && ClusterCredentials.isSecretHex(p[2]),
                        e.getMessage().contains("(keyId "));
            }
        }
    }

    @Test
    public void credentialFromTheEnvironmentNamesTheSettingNeverTheValue() {
        for (String s : SECRETS) {
            for (String[] row : CRED_PERMUTED) {
                final String spec = row[0].replace("S", s);
                final String expected = row[1].replace("credential", "ME_AUTH_CREDENTIAL");
                final IllegalArgumentException viaEnv = assertThrows(IllegalArgumentException.class,
                        () -> ClusterCredentials.fromEnvironment(ME, only("ME_AUTH_CREDENTIAL", spec), NONE));
                assertNoEcho(viaEnv, s);
                assertTrue(viaEnv.getMessage(), viaEnv.getMessage().contains(expected));
                assertFalse("names the variable only: " + viaEnv.getMessage(), viaEnv.getMessage().contains("-D"));
                final IllegalStateException required = assertThrows(IllegalStateException.class,
                        () -> meRequired(spec, ClusterSessionClass.REPLICA));
                assertNoEcho(required, s);
                assertTrue(required.getMessage(), required.getMessage().contains(expected));
                assertFalse("names the variable only: " + required.getMessage(), required.getMessage().contains("-D"));
                // the same value as a system property is refused for being a property, before it is parsed
                final IllegalStateException asProperty = assertThrows(IllegalStateException.class,
                        () -> ClusterCredentials.requireFrom(NONE, only("match.auth.credential", spec),
                                "match.auth.credential", "ME_AUTH_CREDENTIAL", "match"));
                assertNoEcho(asProperty, s);
                assertTrue(asProperty.getMessage(), asProperty.getMessage().startsWith("-Dmatch.auth.credential is set"));
            }
            // a host that reads the value from its own settings names it the same way
            final IllegalArgumentException named = assertThrows(IllegalArgumentException.class,
                    () -> ClusterCredentials.fromSpec("1:" + s + ":ADMIN", "CORE_AUTH_CREDENTIAL"));
            assertNoEcho(named, s);
            assertTrue(named.getMessage(), named.getMessage().startsWith("CORE_AUTH_CREDENTIAL"
                    + " is malformed: field 2 (session class) is not a known class"));
            // a well-formed credential of the wrong class: the refusal names the class and keyId, never the secret
            final IllegalStateException wrong = assertThrows(IllegalStateException.class,
                    () -> meRequired("7:FORWARDER:" + s, ClusterSessionClass.REPLICA));
            assertNoEcho(wrong, s);
            assertEquals("ME_AUTH_CREDENTIAL claims class FORWARDER (keyId 7); this client must present [REPLICA]",
                    wrong.getMessage());
        }
    }

    @Test
    public void sessionClassParseNeverEchoes() {
        for (String s : SECRETS) {
            for (String text : new String[] {s, " " + s + " ", s.toUpperCase(Locale.ROOT), "9" + s, "a" + s, "0",
                    "10", "UNSET", "99999999999"}) {
                final IllegalArgumentException e = assertThrows(text, IllegalArgumentException.class,
                        () -> ClusterSessionClass.parse(text));
                assertFalse("not the raw NumberFormatException", e instanceof NumberFormatException);
                assertNoEcho(e, s);
                assertEquals("not a known session class; expected a name or code of one of "
                        + ClusterSessionClass.KNOWN, e.getMessage());
            }
        }
    }

    @Test
    public void wellFormedEntriesAndCredentialsStillParse() {
        for (String s : SECRETS) {
            final AuthKeyTable t = AuthKeyTable.fromSpec("1:ADMIN:" + s + "::users=*; 2 : treasury : " + s
                    + " : 77 : users=9|8 ;3:7:" + s.toUpperCase(Locale.ROOT) + "::users=*", CORE);
            assertEquals(3, t.size());
            assertNotNull(t.authenticate(ClusterCredentials.fromSpec("1:ADMIN:" + s)));
            assertEquals(77, t.authenticate(ClusterCredentials.fromSpec(" 2 : 6 : " + s)).identity());
            assertEquals(ClusterSessionClass.REPLICA,
                    t.authenticate(ClusterCredentials.fromSpec("3:replica:" + s)).sessionClass());
            assertEquals(HexFormat.of().formatHex(ClusterCredentials.fromSpec("-2:ADMIN:" + s).secret()), s);
            assertEquals(7, meRequired("7:REPLICA:" + s, ClusterSessionClass.REPLICA).keyId());
            final AuthKeyTable.Key key = new AuthKeyTable.Key(1, ClusterSessionClass.ADMIN,
                    HexFormat.of().parseHex(s), ClusterPrincipal.anyUser(ClusterSessionClass.ADMIN, 1));
            assertFalse(key.toString(), key.toString().contains(s));
            assertFalse(key.toString(), key.toString().contains("[B@"));
        }
    }
}
