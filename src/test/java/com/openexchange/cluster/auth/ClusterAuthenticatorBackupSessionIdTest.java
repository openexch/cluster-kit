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
 * with that same id. Each request takes the {@code OE-BKUP2} challenge; one session at a time is challenged, told apart
 * by the session object behind its proxy (here: the proxy itself), and the others wait their turn.
 */
public class ClusterAuthenticatorBackupSessionIdTest {

    private static final long BACKUP_SESSION_ID = Aeron.NULL_VALUE; // what SessionManager.onBackupAction uses

    private static final long WINDOW_MS = 11_000;

    private static final ClusterCredentials REPLICA = ClusterCredentials.fromSpec("7:REPLICA:" + SA);

    private static TimedAuthenticator authenticator() {
        return TimedAuthenticator.forSessions(AuthKeyTable.fromSpec("7:REPLICA:" + SA + "::users=*", ME),
                ClusterAuthenticator.DEFAULT_MAX_PENDING, () -> WINDOW_MS);
    }

    private static ClusterAuthenticatorTest.Proxy backupSession() {
        return new ClusterAuthenticatorTest.Proxy(BACKUP_SESSION_ID);
    }

    private static CredentialsSupplier replica() {
        return REPLICA.backupSupplier();
    }

    /** The whole round of one backup query at {@code now}: query, challenge, the requester's answer, the next cycle. */
    private static ClusterAuthenticatorTest.Proxy round(final io.aeron.security.Authenticator a, final CredentialsSupplier s,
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
        final TimedAuthenticator a = authenticator();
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
        final TimedAuthenticator a = authenticator();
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
        final TimedAuthenticator a = authenticator();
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
        assertNull(replay.principal);
        a.onChallengedSession(replay, later + 1 + ClusterAuthenticator.BACKUP_WRONG_PROOF_GRACE_MS);
        assertTrue(replay.rejected);
        assertNull(replay.principal);
        // the recorded proof injected again inside the first window, after the first session was served: refused too
        final TimedAuthenticator b = authenticator();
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
    public void aWrongAnswerIsCountedAndTheRightOneStillWins() {
        final TimedAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        final byte[] right = replica().onChallenge(backup.challenge);
        final byte[] wrong = right.clone();
        wrong[0] ^= 1;
        for (int i = 0; i < 100; i++) {
            a.onChallengeResponse(BACKUP_SESSION_ID, wrong, 1_001 + i);
            a.onChallengedSession(backup, 1_001 + i);
        }
        assertFalse("wrong answers do not end the turn", backup.rejected);
        a.onChallengeResponse(BACKUP_SESSION_ID, right, 1_102);
        a.onChallengeResponse(BACKUP_SESSION_ID, wrong, 1_103); // nothing after the right one changes it
        a.onChallengedSession(backup, 1_104);
        assertFalse(backup.rejected);
        assertEquals(7, ClusterPrincipal.classCodeOf(backup.principal));
        assertEquals(100, a.wrongProofCount());
    }

    @Test
    public void onlyWrongAnswersEndInARejectionBeforeTheQueryTimesOut() {
        for (final CredentialsSupplier s : new CredentialsSupplier[] {
            ClusterCredentials.fromSpec("7:REPLICA:" + "ee".repeat(32)).backupSupplier(),
            new io.aeron.security.NullCredentialsSupplier()}) {
            final TimedAuthenticator fresh = authenticator();
            final ClusterAuthenticatorTest.Proxy p = backupSession();
            fresh.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
            fresh.onConnectedSession(p, 1_000);
            for (long now = 1_000; !p.rejected; now += 10) {
                assertTrue("rejected inside the replica's response timeout, at " + now,
                        now < 1_000 + com.openexchange.cluster.replica.ReplicaConfig.DEFAULT_BACKUP_RESPONSE_TIMEOUT_MS);
                fresh.onChallengeResponse(BACKUP_SESSION_ID, s.onChallenge(p.challenge), now); // more do not extend it
                fresh.onChallengedSession(p, now);
            }
            assertNull(p.principal);
            assertEquals(1, fresh.rejectedCount());
        }
    }

    @Test
    public void aProofOlderThanTheWindowIsRefused() {
        final TimedAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        final byte[] proof = replica().onChallenge(backup.challenge);
        a.onChallengeResponse(BACKUP_SESSION_ID, proof, 1_000 + WINDOW_MS + 1);
        a.onChallengedSession(backup, 1_000 + WINDOW_MS + 1);
        assertTrue(backup.rejected);
        assertNull(backup.principal);
        // answered in time, but the session cycles only after the window: refused as well
        final TimedAuthenticator b = authenticator();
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
        final TimedAuthenticator a = authenticator();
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
        final TimedAuthenticator a = authenticator();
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
        final TimedAuthenticator a = authenticator();
        // 1. an unauthenticated peer sends BackupQuery; its response channel is not connected yet
        a.onConnectRequest(BACKUP_SESSION_ID, null, 1_000);
        // 2. the real backup sends BackupQuery with the REPLICA hello
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_001);
        // 3. the peer's response channel connects first: it has the turn, and the backup waits
        final ClusterAuthenticatorTest.Proxy peer = backupSession();
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(peer, 1_002);
        a.onConnectedSession(backup, 1_002);
        assertNull("one challenge at a time", backup.challenge);
        assertFalse(backup.rejected);
        // 4. the peer never answers: the backup takes the turn and proves its key; the peer's session gets nothing
        final long next = 1_002 + ClusterAuthenticator.BACKUP_ANSWER_MS;
        a.onConnectedSession(backup, next);
        a.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(backup.challenge), next + 1);
        a.onChallengedSession(peer, next + 2); // the peer cycles first after the right proof arrived
        assertNull(peer.principal);
        assertTrue(peer.rejected);
        a.onChallengedSession(backup, next + 2);
        assertEquals(7, ClusterPrincipal.classCodeOf(backup.principal));
        assertEquals(1, a.backupTurnsLostCount());
    }

    @Test
    public void anotherRequestDuringTheRoundDoesNotStopTheBackup() {
        for (final byte[] other : new byte[][] {null, new byte[0], REPLICA.encode(), replica().encodedCredentials()}) {
            final TimedAuthenticator a = authenticator();
            a.onConnectRequest(BACKUP_SESSION_ID, other, 1_000); // its response channel never connects
            a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_001);
            final ClusterAuthenticatorTest.Proxy backup = backupSession();
            a.onConnectedSession(backup, 1_002);
            a.onConnectRequest(BACKUP_SESSION_ID, other, 1_003);
            a.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(backup.challenge), 1_004);
            a.onChallengedSession(backup, 1_005);
            assertFalse(backup.rejected);
            assertEquals(7, ClusterPrincipal.classCodeOf(backup.principal));
        }
    }

    @Test
    public void oneOtherRequestPerWindowNeverStopsTheBackup() {
        final TimedAuthenticator a = authenticator();
        for (int window = 0; window < 20; window++) {
            final long now = 1_000 + window * WINDOW_MS;
            a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), now);
            // the other one takes the challenge and its response channel goes away: it is never cycled again
            a.onConnectedSession(backupSession(), now);
            a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), now + 100);
            final ClusterAuthenticatorTest.Proxy backup = backupSession();
            long t = now + 100;
            for (; backup.principal == null && t < now + 2_100; t += 10) {
                if (backup.challenge == null) {
                    a.onConnectedSession(backup, t);
                } else {
                    a.onChallengeResponse(BACKUP_SESSION_ID, replica().onChallenge(backup.challenge), t);
                    a.onChallengedSession(backup, t);
                }
            }
            assertNotNull("window " + window + ": the backup got no answer", backup.principal);
        }
        assertEquals(20, a.acceptedCount());
    }

    @Test
    public void aSessionAloneKeepsItsTurnUntilTheWindow() {
        final TimedAuthenticator a = authenticator();
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        final ClusterAuthenticatorTest.Proxy backup = backupSession();
        a.onConnectedSession(backup, 1_000);
        for (long now = 1_000; now <= 1_000 + WINDOW_MS; now += 10) {
            a.onChallengedSession(backup, now);
            assertFalse("rejected at " + now, backup.rejected);
        }
        a.onChallengedSession(backup, 1_001 + WINDOW_MS);
        assertTrue(backup.rejected);
    }

    @Test
    public void everyKeyNamedInTheWindowIsAskedForReplicaKeysFirst() {
        final String other = "cd".repeat(32);
        final TimedAuthenticator a = TimedAuthenticator.forSessions(AuthKeyTable.fromSpec("1:ADMIN:" + other
                + "::users=*;7:REPLICA:" + SA + "::users=*;8:REPLICA:" + other + "::users=*", ME),
                ClusterAuthenticator.DEFAULT_MAX_PENDING, () -> WINDOW_MS);
        final CredentialsSupplier second = ClusterCredentials.fromSpec("8:REPLICA:" + other).backupSupplier();
        a.onConnectRequest(BACKUP_SESSION_ID, ClusterCredentials.fromSpec("1:ADMIN:" + other).backupSupplier()
                .encodedCredentials(), 1_000);
        a.onConnectRequest(BACKUP_SESSION_ID, replica().encodedCredentials(), 1_000);
        for (int i = 0; i < 5_000; i++) {
            a.onConnectRequest(BACKUP_SESSION_ID, second.encodedCredentials(), 1_000);
        }
        assertEquals("one entry per configured key", 3, a.backupHelloCount());
        final ClusterAuthenticatorTest.Proxy p = backupSession();
        a.onConnectedSession(p, 1_000);
        assertEquals("the first REPLICA key is asked for first", 32, replica().onChallenge(p.challenge).length);
        a.onChallengeResponse(BACKUP_SESSION_ID, second.onChallenge(p.challenge), 1_001); // not its key: empty
        a.onChallengedSession(p, 1_002); // the answer is what the next key waits for
        a.onChallengeResponse(BACKUP_SESSION_ID, second.onChallenge(p.challenge), 1_003);
        a.onChallengedSession(p, 1_004);
        assertEquals(1, a.emptyAnswerCount());
        assertEquals(0, a.wrongProofCount());
        assertEquals(8, ClusterPrincipal.decode(p.principal).identity());
    }

    @Test
    public void aProxyThatIsNotAeronsIsRejected() {
        final ClusterAuthenticator a = ClusterAuthenticator.forSessions(AuthKeyTable.fromSpec("7:REPLICA:" + SA
                + "::users=*", ME), ClusterAuthenticator.DEFAULT_MAX_PENDING, () -> WINDOW_MS);
        final ClusterAuthenticatorTest.Proxy p = round(a, replica(), 1_000);
        assertTrue(p.rejected);
        assertNull(p.challenge);
    }

    @Test
    public void anAuthenticateNotYetPossibleIsRetriedUnderTheSameRule() {
        final TimedAuthenticator a = authenticator();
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
        final TimedAuthenticator a = authenticator();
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

    /** A pending backup session as SessionManager keeps it. */
    private static final class Live {
        final ClusterAuthenticatorTest.Proxy proxy = backupSession();
        final CredentialsSupplier supplier;
        final boolean valid;
        final long connectsAt;
        boolean connected;
        byte[] answered;

        Live(final CredentialsSupplier supplier, final boolean valid, final long connectsAt) {
            this.supplier = supplier;
            this.valid = valid;
            this.connectsAt = connectsAt;
        }
    }

    /**
     * Interleaved requests over a model of SessionManager's cycle (every 10 ms, newest session first, a session cycled
     * only while its response channel is connected): one valid query among up to three others that are invalid, silent,
     * send wrong answers or lose their channel. No other session ever holds a principal, and the valid one is always
     * authenticated within the replica's response timeout.
     */
    @Test
    public void interleavedRequestsNeverLeakAPrincipalAndNeverStopTheValidOne() {
        final java.util.SplittableRandom r = new java.util.SplittableRandom(0xD1FEC71L);
        final CredentialsSupplier[] invalid = {
            new io.aeron.security.NullCredentialsSupplier(),
            frame(REPLICA),
            ClusterCredentials.fromSpec("7:REPLICA:" + "ee".repeat(32)).backupSupplier(),
            ClusterCredentials.fromSpec("7:ADMIN:" + SA).backupSupplier()};
        for (int round = 0; round < 2_000; round++) {
            final TimedAuthenticator a = authenticator();
            final int others = r.nextInt(4);
            final int validAt = r.nextInt(others + 1);
            final java.util.List<Live> live = new java.util.ArrayList<>();
            for (int i = 0; i <= others; i++) {
                final boolean valid = i == validAt;
                final Live l = new Live(valid ? replica() : invalid[r.nextInt(invalid.length)], valid,
                        10_000 + r.nextInt(100));
                a.onConnectRequest(BACKUP_SESSION_ID, l.supplier.encodedCredentials(), 10_000);
                live.add(l);
            }
            final Live backup = live.get(validAt);
            for (long now = 10_000; now < 12_000; now += 10) {
                for (int i = live.size() - 1; i >= 0; i--) {
                    final Live l = live.get(i);
                    if (l.proxy.rejected || l.proxy.principal != null) {
                        continue;
                    }
                    l.connected = now >= l.connectsAt && (l.valid || r.nextInt(4) != 0);
                    if (l.connected && l.proxy.challenge == null) {
                        a.onConnectedSession(l.proxy, now);
                    }
                    if (l.connected && l.proxy.challenge != null) {
                        a.onChallengedSession(l.proxy, now);
                    }
                }
                for (final Live l : live) {
                    if (l.proxy.challenge != null && l.proxy.challenge != l.answered) {
                        l.answered = l.proxy.challenge;
                        a.onChallengeResponse(BACKUP_SESSION_ID, l.supplier.onChallenge(l.proxy.challenge), now);
                    }
                }
                if (r.nextInt(3) == 0) {
                    a.onChallengeResponse(BACKUP_SESSION_ID, new byte[32], now);
                }
            }
            for (final Live l : live) {
                assertEquals("round " + round + " of " + live.size(), l.valid, l.proxy.principal != null);
            }
            assertFalse(backup.proxy.rejected);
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
