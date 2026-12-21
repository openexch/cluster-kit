// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.Aeron;
import io.aeron.security.CredentialsSupplier;
import org.junit.Test;

import static com.openexchange.cluster.auth.AuthTestPolicies.ME;
import static com.openexchange.cluster.auth.AuthTestPolicies.SA;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Backup-style requests on the consensus module. Aeron 1.54.3 gives EVERY backup-style request (BackupQuery,
 * HeartbeatRequest, StandbySnapshot) the same session id: {@code SessionManager.onBackupAction} builds
 * {@code new ClusterSession(memberId, NULL_VALUE, ...)} and calls {@code authenticator.onConnectRequest(session.id(), ...)};
 * {@code processPendingSessions} calls {@code onConnectedSession} for whichever pending backup session's response
 * publication connects first, and {@code onChallengeResponseForSession} hands a ChallengeResponse to the authenticator
 * with that same id. Each request takes the {@code OE-BKUP2} challenge, and a -1 session is challenged and
 * authenticated only while its request is the one and only -1 request inside the window.
 */
public class ClusterAuthenticatorBackupSessionIdTest {

    private static final long BACKUP_SESSION_ID = Aeron.NULL_VALUE; // what SessionManager.onBackupAction uses

    private static final long WINDOW_MS = 11_000;

    private static final ClusterCredentials REPLICA = ClusterCredentials.fromSpec("7:REPLICA:" + SA);

    private static ClusterAuthenticator authenticator() {
        return ClusterAuthenticator.forSessions(AuthKeyTable.fromSpec("7:REPLICA:" + SA + "::users=*", ME),
                ClusterAuthenticator.DEFAULT_MAX_PENDING, () -> WINDOW_MS);
    }

    private static ClusterAuthenticatorTest.Proxy backupSession() {
        return new ClusterAuthenticatorTest.Proxy(BACKUP_SESSION_ID);
    }

    private static CredentialsSupplier replica() {
        return REPLICA.backupSupplier();
    }

    /** The whole round of one backup query at {@code now}: query, challenge, the requester's answer, the next cycle. */
    private static ClusterAuthenticatorTest.Proxy round(final ClusterAuthenticator a, final CredentialsSupplier s,
                                                        final long now) {
        a.onConnectRequest(BACKUP_SESSION_ID, s.encodedCredentials(), now);
        final ClusterAuthenticatorTest.Proxy p = backupSession();
        a.onConnectedSession(p, now);
        if (p.challenge != null) {
            a.onChallengeResponse(BACKUP_SESSION_ID, s.onChallenge(p.challenge), now);
            a.onChallengedSession(p, now);
        }
        return p;
    }

    // ------------------------------------------------------------------------------------------- the proof itself

    @Test
    public void aValidProofIsAcceptedOnce() {
        final ClusterAuthenticator a = authenticator();
        final ClusterAuthenticatorTest.Proxy backup = round(a, replica(), 1_000);
        assertFalse(backup.rejected);
        assertEquals(7, ClusterPrincipal.classCodeOf(backup.principal));
        assertEquals("OE-BKUP2", new String(backup.challenge, 0, 8, java.nio.charset.StandardCharsets.US_ASCII));
        // the same session cycling again, or another one in the window, receives nothing more
        final ClusterAuthenticatorTest.Proxy again = backupSession();
        a.onChallengedSession(again, 1_001);
        assertTrue(again.rejected);
        assertNull(again.principal);
        assertEquals(1, a.acceptedCount());
    }

    @Test
    public void theStaticV1CredentialIsRefusedAndNeverChallenged() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, REPLICA.encode(), 1_000); // key id and secret in clear, 38 bytes
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_001);
        assertTrue(backup.rejected);
        assertNull("no challenge for a frame that is not a hello", backup.challenge);
        assertNull(backup.principal);
        a.onChallengeResponse(BACKUP_SESSION_ID, REPLICA.encode(), 1_002);
        a.onChallengedSession(backup, 1_003);
        assertNull(backup.principal);
        assertEquals(0, a.acceptedCount());
    }

    @Test
    public void theSameProofBytesSentAgainAreRefused() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy first = backupSession();
        a.onConnectedSession(first, 1_000);
        final byte[] proof = replica().onChallenge(first.challenge);
        a.onChallengeResponse(BACKUP_SESSION_ID, proof, 1_001);
        a.onChallengedSession(first, 1_001);
        assertEquals(7, ClusterPrincipal.classCodeOf(first.principal));
        // an observer replays the hello and, once challenged, the recorded proof: a fresh challenge, so it fails
        final long later = 1_000 + WINDOW_MS + 1;
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), later);
        final ClusterAuthenticatorTest.Proxy replay = backupSession();
        a.onConnectedSession(replay, later);
        assertNotNull(replay.challenge);
        assertFalse("every challenge is fresh", java.util.Arrays.equals(first.challenge, replay.challenge));
        a.onChallengeResponse(BACKUP_SESSION_ID, proof, later + 1);
        a.onChallengedSession(replay, later + 1);
        assertTrue(replay.rejected);
        assertNull(replay.principal);
        // the recorded proof injected again inside the first window, after the first session was served: refused too
        final ClusterAuthenticator b = authenticator();
        final ClusterAuthenticatorTest.Proxy served = round(b, replica(), 5_000);
        assertNotNull(served.principal);
        b.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(served.challenge), 5_001);
        final ClusterAuthenticatorTest.Proxy injected = backupSession();
        b.onChallengedSession(injected, 5_002);
        assertTrue(injected.rejected);
        assertNull(injected.principal);
        assertEquals(1, b.acceptedCount());
    }

    @Test
    public void aWrongAnswerIsRefusedAndALaterRightOneDoesNotRescueIt() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        final byte[] right = replica().onChallenge(backup.challenge);
        final byte[] wrong = right.clone();
        wrong[0] ^= 1;
        a.onChallengeResponse(BACKUP_SESSION_ID, wrong, 1_001);
        a.onChallengeResponse(BACKUP_SESSION_ID, right, 1_002); // one answer per challenge: never compared
        a.onChallengedSession(backup, 1_003);
        assertTrue(backup.rejected);
        assertNull(backup.principal);
        // a proof of the same key under the wrong secret, and empty bytes, are refused the same way
        for (final CredentialsSupplier s : new CredentialsSupplier[] {
            ClusterCredentials.fromSpec("7:REPLICA:" + "ee".repeat(32)).backupSupplier(),
            new io.aeron.security.NullCredentialsSupplier()}) {
            final ClusterAuthenticator fresh = authenticator();
            final ClusterAuthenticatorTest.Proxy p = backupSession();
            fresh.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
            fresh.onConnectedSession(p, 1_000);
            fresh.onChallengeResponse(BACKUP_SESSION_ID, s.onChallenge(p.challenge), 1_001);
            fresh.onChallengedSession(p, 1_001);
            assertTrue(p.rejected);
            assertNull(p.principal);
        }
    }

    @Test
    public void aProofOlderThanTheWindowIsRefused() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        final byte[] proof = replica().onChallenge(backup.challenge);
        a.onChallengeResponse(BACKUP_SESSION_ID, proof, 1_000 + WINDOW_MS + 1);
        a.onChallengedSession(backup, 1_000 + WINDOW_MS + 1);
        assertTrue(backup.rejected);
        assertNull(backup.principal);
        // answered in time, but the session cycles only after the window: refused as well
        final ClusterAuthenticator b = authenticator();
        b.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy late = backupSession();
        b.onConnectedSession(late, 1_000);
        b.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(late.challenge), 1_001);
        b.onChallengedSession(late, 1_000 + WINDOW_MS + 1);
        assertTrue(late.rejected);
        assertNull(late.principal);
    }

    @Test
    public void proofsOfOtherDomainsNeverAnswerABackupChallengeAndBackToFront() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        assertEquals(0, REPLICA.sessionSupplier().onChallenge(backup.challenge).length);
        assertEquals(0, REPLICA.archiveSupplier().onChallenge(backup.challenge).length);
        // a client session's OE-AUTH2 challenge is never signed by the backup supplier
        final ClusterAuthenticatorTest.Proxy client = new ClusterAuthenticatorTest.Proxy(5);
        a.onConnectRequest(5, REPLICA.sessionSupplier().encodedCredentials(), 1_000);
        a.onConnectedSession(client, 1_000);
        assertNotNull(client.challenge);
        assertEquals(0, replica().onChallenge(client.challenge).length);
    }

    @Test
    public void whileTheAnswerIsOnItsWayTheSessionWaits() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        a.onChallengedSession(backup, 1_001); // SessionManager cycles a CHALLENGED session before the answer arrives
        assertFalse(backup.rejected);
        assertNull(backup.principal);
        a.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(backup.challenge), 1_002);
        a.onChallengedSession(backup, 1_003);
        assertEquals(7, ClusterPrincipal.classCodeOf(backup.principal));
    }

    // --------------------------------------------------------------------------------- the shared -1 session id

    @Test
    public void aCredentialLessBackupRequestNeverReceivesTheReplicaPrincipal() {
        final ClusterAuthenticator a = authenticator();
        // 1. an unauthenticated peer sends BackupQuery; its response channel is not connected yet
        a.onConnectRequest(BACKUP_SESSION_ID, null, 1_000);
        // 2. the real backup sends BackupQuery with the REPLICA hello
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_001);
        // 3. the peer's response channel connects first: SessionManager hands its session to the authenticator
        final ClusterAuthenticatorTest.Proxy peer = backupSession();
        a.onConnectedSession(peer, 1_002);
        assertNull("the credential-less peer is not even challenged", peer.challenge);
        assertTrue("the credential-less peer must be rejected", peer.rejected);
        assertNull(peer.principal);
    }

    @Test
    public void theRealBackupConnectingFirstIsAlsoRejectedWhileAnotherRequestIsPending() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, null, 1_000);
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_001);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_002);
        assertTrue("ambiguous: rejected, the backup retries", backup.rejected);
        assertNull(backup.challenge);
        final ClusterAuthenticatorTest.Proxy peer = backupSession();
        a.onConnectedSession(peer, 1_003);
        assertTrue(peer.rejected);
        assertEquals(2, a.backupAmbiguousCount());
    }

    @Test
    public void aSecondRequestAfterTheChallengeMakesTheAnswerUseless() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_001); // another -1 request arrives
        a.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(backup.challenge), 1_002);
        a.onChallengedSession(backup, 1_003);
        assertTrue(backup.rejected);
        assertNull(backup.principal);
    }

    @Test
    public void afterTheWindowALoneRequestIsAcceptedAgain() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, null, 1_000); // a peer whose response channel never connects
        final ClusterAuthenticatorTest.Proxy inside = round(a, replica(), 2_000);
        assertTrue("inside the window: ambiguous", inside.rejected);
        final ClusterAuthenticatorTest.Proxy after = round(a, replica(), 2_000 + WINDOW_MS + 1);
        assertEquals(1, a.backupRequestCount());
        assertFalse(after.rejected);
        assertEquals(7, ClusterPrincipal.classCodeOf(after.principal));
    }

    @Test
    public void anAuthenticateNotYetPossibleIsRetriedUnderTheSameRule() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        backup.refuseAuthenticateOnce = true;
        a.onConnectedSession(backup, 1_001);
        a.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(backup.challenge), 1_001);
        a.onChallengedSession(backup, 1_001);
        assertNull(backup.principal);
        assertFalse(backup.rejected);
        a.onChallengedSession(backup, 1_002);
        assertEquals(7, ClusterPrincipal.classCodeOf(backup.principal));
    }

    @Test
    public void clientSessionsAreUnaffectedByBackupRequests() {
        final ClusterAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, null, 1_000);
        a.onConnectRequest(BACKUP_SESSION_ID, null, 1_001);
        final ClusterAuthenticatorTest.Proxy client = new ClusterAuthenticatorTest.Proxy(5);
        final CredentialsSupplier s = REPLICA.sessionSupplier();
        a.onConnectRequest(5, s.encodedCredentials(), 1_002);
        a.onConnectedSession(client, 1_003);
        a.onChallengeResponse(5, s.onChallenge(client.challenge), 1_003);
        a.onChallengedSession(client, 1_003);
        assertEquals(7, ClusterPrincipal.classCodeOf(client.principal));
    }

    /**
     * Concurrency: interleaved valid (REPLICA) and invalid (no credential, the static frame, a wrong secret, a wrong
     * class) -1 requests, each session answering its challenge with its own requester's supplier, connecting in random
     * order and repeatedly. Invariants: no session of an invalid request ever holds a principal; when a session
     * receives one, no other -1 request whose session could still be pending (Aeron's lifetime, here window - 1 s)
     * existed at that moment; a lone valid request is authenticated.
     */
    @Test
    public void interleavedValidAndInvalidRequestsNeverLeakAPrincipal() {
        final java.util.SplittableRandom r = new java.util.SplittableRandom(0xD1FEC71L);
        final CredentialsSupplier[] invalid = {
            new io.aeron.security.NullCredentialsSupplier(),
            frame(REPLICA),
            ClusterCredentials.fromSpec("7:REPLICA:" + "ee".repeat(32)).backupSupplier(),
            ClusterCredentials.fromSpec("7:ADMIN:" + SA).backupSupplier()};
        int alonesAccepted = 0;
        int leaksChecked = 0;
        for (int round = 0; round < 2_000; round++) {
            final ClusterAuthenticator a = authenticator();
            long now = 10_000;
            final java.util.List<Object[]> live = new java.util.ArrayList<>(); // {proxy, valid, requestedAt, supplier}
            final java.util.Map<Object[], long[]> grants = new java.util.HashMap<>(); // {time, requests so far}
            final int requests = 1 + r.nextInt(4);
            for (int i = 0; i < requests; i++) {
                now += r.nextInt(r.nextBoolean() ? 50 : (int) WINDOW_MS + 500);
                final boolean valid = r.nextBoolean();
                final CredentialsSupplier s = valid ? replica() : invalid[r.nextInt(invalid.length)];
                a.onConnectRequest(BACKUP_SESSION_ID, s.encodedCredentials(), now);
                live.add(new Object[] {backupSession(), valid, now, s});
                for (int k = 0; k < r.nextInt(3); k++) {
                    step(a, live.get(r.nextInt(live.size())), now, grants, live.size());
                }
            }
            for (Object[] s : live) {
                step(a, s, now, grants, live.size());
                step(a, s, now, grants, live.size());
            }
            for (Object[] s : live) {
                final ClusterAuthenticatorTest.Proxy p = (ClusterAuthenticatorTest.Proxy) s[0];
                if (!(boolean) s[1]) {
                    assertNull("round " + round + ": an invalid request's session holds a principal", p.principal);
                    leaksChecked++;
                }
            }
            for (java.util.Map.Entry<Object[], long[]> g : grants.entrySet()) {
                final long at0 = g.getValue()[0];
                for (int i = 0; i < g.getValue()[1]; i++) { // the requests that existed when it was granted
                    final Object[] o = live.get(i);
                    if (o != g.getKey()) {
                        assertFalse("round " + round + ": a principal was handed out while another request's"
                                + " session could still be pending", (long) o[2] + WINDOW_MS - 1_000 >= at0);
                    }
                }
            }
            if (requests == 1 && (boolean) live.get(0)[1]) {
                assertEquals("a lone valid request is authenticated", 7,
                        ClusterPrincipal.classCodeOf(((ClusterAuthenticatorTest.Proxy) live.get(0)[0]).principal));
                alonesAccepted++;
            }
        }
        assertTrue("the corpus reaches lone valid requests: " + alonesAccepted, alonesAccepted > 100);
        assertTrue(leaksChecked > 1_000);
    }

    /** One SessionManager cycle of a live session: connect (challenge), or answer and cycle the challenged session. */
    private static void step(final ClusterAuthenticator a, final Object[] s, final long now,
                             final java.util.Map<Object[], long[]> grants, final int requestsSoFar) {
        final ClusterAuthenticatorTest.Proxy p = (ClusterAuthenticatorTest.Proxy) s[0];
        if (p.principal != null || p.rejected || (long) s[2] + WINDOW_MS - 1_000 < now) {
            return; // done, or timed out by Aeron
        }
        if (p.challenge == null) {
            a.onConnectedSession(p, now);
            return;
        }
        a.onChallengeResponse(BACKUP_SESSION_ID, ((CredentialsSupplier) s[3]).onChallenge(p.challenge), now);
        a.onChallengedSession(p, now);
        if (p.principal != null) {
            grants.put(s, new long[] {now, requestsSoFar});
        }
    }

    /** The 38-byte static frame of {@code c}, presented as a backup credential, answering no challenge. */
    static CredentialsSupplier frame(final ClusterCredentials c) {
        return new CredentialsSupplier() {
            public byte[] encodedCredentials() {
                return c.encode();
            }

            public byte[] onChallenge(final byte[] challenge) {
                return new byte[0];
            }
        };
    }
}
