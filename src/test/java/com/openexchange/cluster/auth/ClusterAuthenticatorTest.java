// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.security.SessionProxy;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import static com.openexchange.cluster.auth.AuthTestPolicies.CORE;
import static com.openexchange.cluster.auth.AuthTestPolicies.ME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The kit authenticator's client sessions, driven the way SessionManager drives it (connect, challenge, answer). */
public class ClusterAuthenticatorTest {

    private static final String SECRET = "ab".repeat(32);

    /** A session as SessionManager hands it over: records the challenge it was sent, the principal, a rejection. */
    static final class Proxy implements SessionProxy {
        final long id;
        byte[] challenge;
        byte[] principal;
        boolean rejected;
        boolean refuseAuthenticateOnce;

        Proxy(final long id) {
            this.id = id;
        }

        public long sessionId() { return id; }

        public boolean challenge(final byte[] c) {
            challenge = c;
            return true;
        }

        public boolean authenticate(final byte[] encodedPrincipal) {
            if (refuseAuthenticateOnce) {
                refuseAuthenticateOnce = false;
                return false;
            }
            principal = encodedPrincipal;
            return true;
        }

        public void reject() { rejected = true; }
    }

    private static ClusterAuthenticator authenticator(final int maxPending) {
        return ClusterAuthenticator.forSessions(AuthKeyTable.fromSpec("1:ADMIN:" + SECRET + "::users=*;2:TREASURY:"
                + SECRET + ":9:users=7", CORE), maxPending, () -> ClusterAuthenticator.DEFAULT_BACKUP_REQUEST_WINDOW_MS);
    }

    private static ClusterAuthenticator authenticator() {
        return authenticator(ClusterAuthenticator.DEFAULT_MAX_PENDING);
    }

    /** One client session through the whole round: hello, challenge, the client's answer, the challenged cycle. */
    static Proxy connect(final ClusterAuthenticator a, final long id, final String spec, final long now) {
        final io.aeron.security.CredentialsSupplier client = ClusterCredentials.fromSpec(spec).sessionSupplier();
        final Proxy p = new Proxy(id);
        a.onConnectRequest(id, client.encodedCredentials(), now);
        a.onConnectedSession(p, now);
        if (p.challenge != null) {
            a.onChallengeResponse(id, client.onChallenge(p.challenge), now);
            a.onChallengedSession(p, now);
        }
        return p;
    }

    @Test
    public void aKnownKeyMintsItsPrincipalIntoTheSession() {
        final ClusterAuthenticator a = authenticator();
        final Proxy p = connect(a, 11, "2:TREASURY:" + SECRET, 1_000);
        assertFalse(p.rejected);
        final ClusterPrincipal minted = ClusterPrincipal.decode(p.principal);
        assertEquals(ClusterSessionClass.TREASURY, minted.sessionClass());
        assertEquals(9, minted.identity());
        assertTrue(minted.allowsUser(7));
        assertFalse(minted.allowsUser(8));
        assertEquals(1, a.acceptedCount());
    }

    @Test
    public void unknownKeyWrongSecretMissingCredentialsAndTheStaticFrameAreRejected() {
        final ClusterAuthenticator a = authenticator();
        final Proxy unknown = connect(a, 1, "5:ADMIN:" + SECRET, 0);
        assertTrue(unknown.rejected);
        assertNull("an unknown key is never challenged", unknown.challenge);
        final Proxy wrong = connect(a, 2, "1:ADMIN:" + "cd".repeat(32), 0);
        assertNotNull("a known key id is challenged", wrong.challenge);
        assertTrue("the wrong secret's proof fails", wrong.rejected);
        final Proxy none = new Proxy(3);
        a.onConnectRequest(3, new byte[0], 0); // Aeron's NullCredentialsSupplier
        a.onConnectedSession(none, 0);
        assertTrue(none.rejected);
        final Proxy mismatch = connect(a, 5, "1:TOOL:" + SECRET, 0);
        assertTrue(mismatch.rejected);
        final Proxy frame = new Proxy(6);
        a.onConnectRequest(6, ClusterCredentials.fromSpec("1:ADMIN:" + SECRET).encode(), 0);
        a.onConnectedSession(frame, 0);
        assertTrue("the 38-byte static frame is no hello", frame.rejected);
        assertNull(frame.challenge);
        assertEquals(0, a.acceptedCount());
        assertNull(unknown.principal);
        assertNull(wrong.principal);
    }

    @Test
    public void anAuthenticateThatIsNotYetPossibleIsRetriedOnTheNextCycle() {
        final ClusterAuthenticator a = authenticator();
        final io.aeron.security.CredentialsSupplier client =
                ClusterCredentials.fromSpec("1:ADMIN:" + SECRET).sessionSupplier();
        final Proxy p = new Proxy(5);
        p.refuseAuthenticateOnce = true;
        a.onConnectRequest(5, client.encodedCredentials(), 0);
        a.onConnectedSession(p, 0);
        a.onChallengeResponse(5, client.onChallenge(p.challenge), 1);
        a.onChallengedSession(p, 1);
        assertNull("not yet", p.principal);
        assertFalse(p.rejected);
        a.onChallengedSession(p, 2);
        assertEquals(ClusterSessionClass.ADMIN, ClusterPrincipal.decode(p.principal).sessionClass());
        assertEquals(1, a.acceptedCount());
    }

    @Test
    public void anEmptyTableRejectsEveryoneAndSaysWhereTheTableIsRead() {
        final PrintStream prior = System.err;
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
        try {
            final ClusterAuthenticator a = ClusterAuthenticator.forSessions(AuthKeyTable.empty(ME),
                    ClusterAuthenticator.DEFAULT_MAX_PENDING, () -> 11_000L);
            for (int i = 0; i < 3; i++) {
                assertTrue(connect(a, 6 + i, "1:ADMIN:" + SECRET, 0).rejected);
            }
        } finally {
            System.setErr(prior);
        }
        final String log = err.toString(StandardCharsets.UTF_8);
        assertTrue(log, log.contains("ME_AUTH_KEYS"));
        assertEquals("logged once", log.indexOf("EMPTY"), log.lastIndexOf("EMPTY"));
    }

    @Test
    public void aRepeatedRequestReplacesThePendingChallenge() {
        final ClusterAuthenticator a = authenticator();
        final io.aeron.security.CredentialsSupplier admin =
                ClusterCredentials.fromSpec("1:ADMIN:" + SECRET).sessionSupplier();
        a.onConnectRequest(7, admin.encodedCredentials(), 0);
        a.onConnectRequest(7, new byte[0], 1); // the same session id now presents nothing
        final Proxy p = new Proxy(7);
        a.onConnectedSession(p, 2);
        assertTrue("the later, failing request decides", p.rejected);
        assertEquals(0, a.pendingCount());
    }

    @Test
    public void thePendingMapIsCappedOldestDropped() {
        final ClusterAuthenticator a = authenticator(3);
        final io.aeron.security.CredentialsSupplier admin =
                ClusterCredentials.fromSpec("1:ADMIN:" + SECRET).sessionSupplier();
        for (long id = 1; id <= 5; id++) {
            a.onConnectRequest(id, admin.encodedCredentials(), 0); // never reach onConnectedSession
        }
        assertEquals(3, a.pendingCount());
        assertEquals(2, a.pendingDroppedCount());
        final Proxy oldest = new Proxy(1);
        a.onConnectedSession(oldest, 0);
        assertTrue("a dropped entry is rejected, never challenged", oldest.rejected);
        assertNull(oldest.challenge);
        final Proxy newest = new Proxy(5);
        a.onConnectedSession(newest, 0);
        a.onChallengeResponse(5, admin.onChallenge(newest.challenge), 0);
        a.onChallengedSession(newest, 0);
        assertFalse(newest.rejected);
        assertEquals(1, a.acceptedCount());
    }
}
