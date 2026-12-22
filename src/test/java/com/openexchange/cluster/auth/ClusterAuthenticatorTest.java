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

    private static TimedAuthenticator authenticator(final int maxPending) {
        return TimedAuthenticator.forSessions(AuthKeyTable.fromSpec("1:ADMIN:" + SECRET + "::users=*;2:TREASURY:"
                + SECRET + ":9:users=7", CORE), maxPending, () -> ClusterAuthenticator.DEFAULT_BACKUP_REQUEST_WINDOW_MS);
    }

    private static TimedAuthenticator authenticator() {
        return authenticator(ClusterAuthenticator.DEFAULT_MAX_PENDING);
    }

    /** One client session through the whole round: hello, challenge, the client's answer, the challenged cycle. */
    static Proxy connect(final io.aeron.security.Authenticator a, final long id, final String spec, final long now) {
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
        final TimedAuthenticator a = authenticator();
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
        final TimedAuthenticator a = authenticator();
        final Proxy unknown = connect(a, 1, "5:ADMIN:" + SECRET, 0);
        assertTrue(unknown.rejected);
        assertNull("an unknown key is never challenged", unknown.challenge);
        final Proxy wrong = connect(a, 2, "1:ADMIN:" + "cd".repeat(32), 0);
        assertNotNull("a known key id is challenged", wrong.challenge);
        assertNull(wrong.principal);
        assertFalse(wrong.rejected);
        a.onChallengedSession(wrong, ClusterAuthenticator.WRONG_PROOF_GRACE_MS);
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
        final TimedAuthenticator a = authenticator();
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
            final TimedAuthenticator a = TimedAuthenticator.forSessions(AuthKeyTable.empty(ME),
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

    /** A login of key 1 that was challenged at 0. */
    private static Proxy challenged(final TimedAuthenticator a, final long id) {
        final Proxy p = new Proxy(id);
        a.onConnectRequest(id, ADMIN.encodedCredentials(), 0);
        a.onConnectedSession(p, 0);
        return p;
    }

    private static final io.aeron.security.CredentialsSupplier ADMIN =
            ClusterCredentials.fromSpec("1:ADMIN:" + SECRET).sessionSupplier();

    @Test
    public void wrongProofsAreCountedAndDoNotEndTheLogin() {
        final TimedAuthenticator a = authenticator();
        final Proxy p = challenged(a, 5);
        for (int i = 0; i < 1_000; i++) {
            a.onChallengeResponse(5, i % 2 == 0 ? new byte[32] : new byte[0], 1);
            a.onChallengedSession(p, 1);
        }
        assertFalse(p.rejected);
        a.onChallengeResponse(5, ADMIN.onChallenge(p.challenge), 2);
        a.onChallengeResponse(5, new byte[32], 2); // after the right one: no effect
        a.onChallengedSession(p, 3);
        assertFalse(p.rejected);
        assertEquals(ClusterSessionClass.ADMIN, ClusterPrincipal.decode(p.principal).sessionClass());
        assertEquals(500, a.wrongProofCount());
        assertEquals(500, a.emptyAnswerCount());
        assertEquals(0, a.pendingCount());
    }

    @Test
    public void aLoginWithOnlyWrongProofsEndsAFixedTimeAfterTheFirst() {
        final TimedAuthenticator a = authenticator();
        final Proxy p = challenged(a, 5);
        long now = 100;
        for (; !p.rejected && now < 60_000; now += 10) {
            a.onChallengeResponse(5, new byte[32], now); // further ones neither shorten nor extend it
            a.onChallengedSession(p, now);
        }
        assertEquals(100 + ClusterAuthenticator.WRONG_PROOF_GRACE_MS + 10, now);
        assertEquals(0, a.pendingCount());
        // a wrong proof late in the window does not carry the login past it
        final Proxy late = challenged(a, 6);
        a.onChallengeResponse(6, new byte[32], 10_900);
        a.onChallengedSession(late, 11_000);
        assertFalse(late.rejected);
        a.onChallengeResponse(6, ADMIN.onChallenge(late.challenge), 11_001);
        a.onChallengedSession(late, 11_001);
        assertTrue(late.rejected);
        assertNull(late.principal);
    }

    /** Aeron passes the wall clock, which can be set back while a login is pending. */
    @Test
    public void aClockThatStepsBackDoesNotRejectALogin() {
        final ClusterAuthenticator a = ClusterAuthenticator.forSessions(AuthKeyTable.fromSpec("1:ADMIN:" + SECRET
                + "::users=*", CORE), 8, () -> ClusterAuthenticator.DEFAULT_BACKUP_REQUEST_WINDOW_MS);
        final ClusterAuthenticator archive = ClusterAuthenticator.forArchive(AuthKeyTable.fromSpec("1:ADMIN:" + SECRET
                + "::users=*", CORE));
        for (final ClusterAuthenticator each : new ClusterAuthenticator[] {a, archive}) {
            final io.aeron.security.CredentialsSupplier client = each == a ? ADMIN
                    : ClusterCredentials.fromSpec("1:ADMIN:" + SECRET).archiveSupplier();
            final Proxy p = new Proxy(5);
            each.onConnectRequest(5, client.encodedCredentials(), 10_000);
            each.onConnectedSession(p, 9_995);
            assertFalse("rejected after a step of 5 ms", p.rejected);
            each.onChallengeResponse(5, new byte[32], 9_990);
            each.onChallengedSession(p, 9_000);
            each.onChallengedSession(p, 100_000_000); // nor does a step forward
            assertFalse(p.rejected);
            each.onChallengeResponse(5, client.onChallenge(p.challenge), 8_000);
            each.onChallengedSession(p, 7_000);
            assertNotNull(p.principal);
        }
    }

    @Test
    public void aClockThatKeepsSteppingBackDoesNotKeepALoginOpen() {
        final TimedAuthenticator a = authenticator();
        a.wallStepMs = -50;
        final Proxy silent = challenged(a, 5);
        final Proxy wrong = challenged(a, 6);
        a.onChallengeResponse(6, new byte[32], 100);
        for (long now = 100; now <= 11_010; now += 10) {
            if (!wrong.rejected) {
                a.onChallengedSession(wrong, now);
            }
            if (!silent.rejected) {
                a.onChallengedSession(silent, now);
            }
            assertEquals("at " + now, now >= 100 + ClusterAuthenticator.WRONG_PROOF_GRACE_MS, wrong.rejected);
            assertEquals("at " + now, now > ClusterAuthenticator.DEFAULT_BACKUP_REQUEST_WINDOW_MS, silent.rejected);
        }
    }

    @Test
    public void aLoginWhoseWindowPassedGivesUpItsPlaceBeforeAnotherOneDoes() {
        final TimedAuthenticator a = authenticator(2);
        challenged(a, 1); // never answers and is never cycled again
        a.onConnectRequest(2, ADMIN.encodedCredentials(), 11_001);
        a.onConnectRequest(3, ADMIN.encodedCredentials(), 11_001);
        assertEquals(2, a.pendingCount());
        assertEquals(0, a.pendingDroppedCount());
    }

    @Test
    public void aRepeatedRequestReplacesThePendingChallenge() {
        final TimedAuthenticator a = authenticator();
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
        final TimedAuthenticator a = authenticator(3);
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
