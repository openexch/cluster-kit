// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import com.openexchange.cluster.replica.ReplicaConfig;
import io.aeron.Aeron;
import io.aeron.security.CredentialsSupplier;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;

import static com.openexchange.cluster.auth.AuthTestPolicies.ME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Backup queries over a slow network, against a model of both sides of Aeron 1.54.3. The member (SessionManager) cycles
 * its sessions every 10 ms, newest first, hands an answer to the first challenged session and responds under the
 * correlation id of that session's last answer. A replica (ClusterBackupAgent) answers every challenge under a new
 * correlation id and ignores a response with any other than its last.
 */
public class ClusterAuthenticatorBackupTimingTest {

    private static final long ID = Aeron.NULL_VALUE;
    private static final long WINDOW_MS = 11_000;
    private static final long TIMEOUT_MS = ReplicaConfig.DEFAULT_BACKUP_RESPONSE_TIMEOUT_MS;
    private static final String[] SECRETS = {"a1".repeat(32), "b2".repeat(32), "c3".repeat(32)};

    private static TimedAuthenticator authenticator() {
        final StringBuilder keys = new StringBuilder();
        for (int i = 0; i < SECRETS.length; i++) {
            keys.append(i == 0 ? "" : ";").append(i + 1).append(":REPLICA:").append(SECRETS[i]).append("::users=*");
        }
        return TimedAuthenticator.forSessions(AuthKeyTable.fromSpec(keys.toString(), ME), 8, () -> WINDOW_MS);
    }

    private static CredentialsSupplier key(final int i) {
        return ClusterCredentials.fromSpec((i + 1) + ":REPLICA:" + SECRETS[i]).backupSupplier();
    }

    private static ClusterAuthenticatorTest.Proxy session() {
        return new ClusterAuthenticatorTest.Proxy(ID);
    }

    private record Event(long atMs, long order, Runnable run) {
    }

    /** One member and the replicas that query it, every message taking {@code oneWayMs}. */
    private static final class Net {
        final TimedAuthenticator member = authenticator();
        final long oneWayMs;
        final PriorityQueue<Event> events = new PriorityQueue<>(java.util.Comparator.comparingLong(Event::atMs)
                .thenComparingLong(Event::order));
        final List<Replica> sessions = new ArrayList<>();
        long now;
        long order;

        Net(final long oneWayMs) {
            this.oneWayMs = oneWayMs;
        }

        void in(final long ms, final Runnable run) {
            events.add(new Event(now + ms, order++, run));
        }

        Replica query(final long atMs, final int key) {
            final Replica r = new Replica(key(key), atMs);
            in(atMs + oneWayMs, () -> {
                member.onConnectRequest(ID, r.supplier.encodedCredentials(), now);
                sessions.add(r);
            });
            in(atMs + 3 * oneWayMs, () -> r.connected = true); // the response stream's setup and first status message
            return r;
        }

        void run(final long untilMs) {
            for (; now <= untilMs; now++) {
                while (!events.isEmpty() && events.peek().atMs <= now) {
                    events.poll().run.run();
                }
                if (now % 10 == 0) {
                    for (int i = sessions.size() - 1; i >= 0; i--) {
                        cycle(sessions.get(i));
                    }
                }
            }
        }

        private void cycle(final Replica r) {
            if (!r.connected || r.proxy.rejected || r.proxy.principal != null) {
                return;
            }
            if (r.proxy.challenge == null) {
                member.onConnectedSession(r.proxy, now);
            } else {
                member.onChallengedSession(r.proxy, now);
            }
            if (r.proxy.challenge != r.seen) {
                r.seen = r.proxy.challenge;
                final byte[] challenge = r.seen;
                in(oneWayMs, () -> {
                    final long correlationId = ++r.lastCorrelationId;
                    in(oneWayMs, () -> answer(correlationId, r.supplier.onChallenge(challenge)));
                });
            }
            if (r.proxy.principal != null) {
                final long correlationId = r.sessionCorrelationId;
                in(oneWayMs, () -> r.respondedMs = correlationId == r.lastCorrelationId ? now - r.startedMs : -2);
            }
        }

        private void answer(final long correlationId, final byte[] bytes) {
            for (int i = sessions.size() - 1; i >= 0; i--) {
                final Replica r = sessions.get(i);
                if (r.proxy.challenge != null && !r.proxy.rejected && r.proxy.principal == null) {
                    r.sessionCorrelationId = correlationId;
                    member.onChallengeResponse(ID, bytes, now);
                    return;
                }
            }
        }
    }

    private static final class Replica {
        final ClusterAuthenticatorTest.Proxy proxy = session();
        final CredentialsSupplier supplier;
        final long startedMs;
        boolean connected;
        byte[] seen;
        long lastCorrelationId;
        long sessionCorrelationId;
        /** After how long the response was accepted; -1 none came, -2 it came under another correlation id. */
        long respondedMs = -1;

        Replica(final CredentialsSupplier supplier, final long startedMs) {
            this.supplier = supplier;
            this.startedMs = startedMs;
        }
    }

    @Test
    public void twoReplicasWithDifferentKeysAreBothAnsweredOverASlowNetwork() {
        for (final long roundTripMs : new long[] {0, 2, 20, 100, 200, 260, 300, 340}) {
            for (int first = 0; first < 2; first++) {
                final Net net = new Net(roundTripMs / 2);
                final Replica a = net.query(0, first);
                final Replica b = net.query(0, 1 - first);
                net.run(TIMEOUT_MS);
                System.out.println("two replicas, round trip " + roundTripMs + " ms: answered after " + a.respondedMs
                        + " and " + b.respondedMs + " ms");
                assertInTime("round trip " + roundTripMs, a);
                assertInTime("round trip " + roundTripMs, b);
            }
        }
    }

    /** Another replica's hello stays remembered: every query of this one is asked for the other key as well. */
    @Test
    public void aReplicaIsAnsweredWhileAnotherKeyIsRemembered() {
        for (long roundTripMs = 0; roundTripMs <= 460; roundTripMs += 20) {
            for (int late = 0; late < 2; late++) {
                final Net net = new Net(roundTripMs / 2);
                net.member.onConnectRequest(ID, key(0).encodedCredentials(), 0);
                net.member.onConnectRequest(ID, key(1).encodedCredentials(), 0);
                final Replica r = net.query(0, late);
                net.run(TIMEOUT_MS);
                assertInTime("key " + late + ", round trip " + roundTripMs, r);
            }
        }
    }

    /** The next key was asked for without an answer: the right proof under way still counts. */
    @Test
    public void aProofSlowerThanTheAnswerTimeStillWins() {
        final Net net = new Net(280);
        net.member.onConnectRequest(ID, key(0).encodedCredentials(), 0);
        net.member.onConnectRequest(ID, key(1).encodedCredentials(), 0);
        final Replica r = net.query(0, 0);
        net.run(3_000);
        assertEquals("both keys were asked for", 2, r.lastCorrelationId);
        assertTrue("the response was not for the replica's last answer: " + r.respondedMs, r.respondedMs > 0);
    }

    private static void assertInTime(final String what, final Replica r) {
        assertTrue(what + ": " + (r.respondedMs == -1 ? "no response" : r.respondedMs == -2
                ? "a response under an old correlation id" : r.respondedMs + " ms"),
                r.respondedMs >= 0 && r.respondedMs < TIMEOUT_MS);
    }

    @Test
    public void theNextKeyIsAskedForWhenAnAnswerArrivesOrAfterTheAnswerTime() {
        final TimedAuthenticator a = authenticator();
        a.onConnectRequest(ID, key(0).encodedCredentials(), 0);
        a.onConnectRequest(ID, key(1).encodedCredentials(), 0);
        final ClusterAuthenticatorTest.Proxy p = session();
        a.onConnectedSession(p, 0);
        final byte[] first = p.challenge;
        for (long now = 10; now < ClusterAuthenticator.BACKUP_ANSWER_MS; now += 10) {
            a.onChallengedSession(p, now);
            assertTrue("asked for another key at " + now, first == p.challenge);
        }
        a.onChallengedSession(p, ClusterAuthenticator.BACKUP_ANSWER_MS);
        assertFalse(first == p.challenge);
        // the first proof arrives, and the answer to the second challenge never does
        a.onChallengeResponse(ID, key(0).onChallenge(first), 600);
        a.onChallengedSession(p, 600);
        assertNull(p.principal);
        a.onChallengedSession(p, 600 + ClusterAuthenticator.BACKUP_LAST_ANSWER_MS);
        assertEquals(1, ClusterPrincipal.decode(p.principal).identity());
    }

    @Test
    public void aSilentSessionKeepsOthersWaitingForOneAnswerTimeWhateverTheNumberOfKeys() {
        final TimedAuthenticator a = authenticator();
        for (int i = 0; i < SECRETS.length; i++) {
            a.onConnectRequest(ID, key(i).encodedCredentials(), 0);
        }
        final ClusterAuthenticatorTest.Proxy silent = session();
        final ClusterAuthenticatorTest.Proxy waiting = session();
        a.onConnectedSession(silent, 0);
        for (long now = 10; now < ClusterAuthenticator.BACKUP_ANSWER_MS; now += 10) {
            a.onChallengedSession(silent, now);
            a.onConnectedSession(waiting, now);
            assertNull("at " + now, waiting.challenge);
        }
        a.onChallengedSession(silent, ClusterAuthenticator.BACKUP_ANSWER_MS); // asked for the next key by time
        a.onConnectedSession(waiting, ClusterAuthenticator.BACKUP_ANSWER_MS);
        assertNotNull(waiting.challenge);
    }

    @Test
    public void aProvenSessionWhoseChannelIsGoneKeepsOthersWaitingOnlyBriefly() {
        final TimedAuthenticator a = authenticator();
        a.onConnectRequest(ID, key(0).encodedCredentials(), 0);
        final ClusterAuthenticatorTest.Proxy gone = session();
        a.onConnectedSession(gone, 0);
        a.onChallengeResponse(ID, key(0).onChallenge(gone.challenge), 100); // and Aeron never cycles it again
        final ClusterAuthenticatorTest.Proxy waiting = session();
        a.onConnectedSession(waiting, 100 + ClusterAuthenticator.BACKUP_ANSWER_MS - 1);
        assertNull(waiting.challenge);
        final long now = 100 + ClusterAuthenticator.BACKUP_ANSWER_MS;
        a.onConnectedSession(waiting, now);
        assertNotNull("the turn did not pass", waiting.challenge);
        a.onChallengeResponse(ID, key(0).onChallenge(waiting.challenge), now + 1);
        a.onChallengedSession(gone, now + 2); // back after all: it has lost its turn
        a.onChallengedSession(waiting, now + 2);
        assertTrue(gone.rejected);
        assertNull(gone.principal);
        assertEquals(1, ClusterPrincipal.decode(waiting.principal).identity());
    }

    @Test
    public void aProvenSessionThatIsStillConnectedKeepsItsTurn() {
        final TimedAuthenticator a = authenticator();
        a.onConnectRequest(ID, key(0).encodedCredentials(), 0);
        a.onConnectRequest(ID, key(1).encodedCredentials(), 0);
        final ClusterAuthenticatorTest.Proxy p = session();
        a.onConnectedSession(p, 0);
        final byte[] first = p.challenge;
        a.onChallengedSession(p, 500);
        a.onChallengeResponse(ID, key(0).onChallenge(first), 510); // one answer still to come
        final ClusterAuthenticatorTest.Proxy waiting = session();
        for (long now = 520; p.principal == null && now < 3_000; now += 10) {
            a.onConnectedSession(waiting, now);
            assertNull(waiting.challenge);
            a.onChallengedSession(p, now);
        }
        assertNotNull(p.principal);
    }

    @Test
    public void aClockThatStepsBackDoesNotStopABackup() {
        final TimedAuthenticator a = authenticator();
        a.wallStepMs = -20;
        a.onConnectRequest(ID, key(0).encodedCredentials(), 0);
        final ClusterAuthenticatorTest.Proxy p = session();
        a.onConnectedSession(p, 1);
        assertNotNull("the hello was dropped", p.challenge);
        a.onChallengedSession(p, 2);
        a.onChallengeResponse(ID, key(0).onChallenge(p.challenge), 3);
        a.onChallengedSession(p, 4);
        assertNotNull(p.principal);
        // and a silent session does not hold its turn for ever while the clock keeps stepping
        a.onConnectRequest(ID, key(0).encodedCredentials(), 10);
        final ClusterAuthenticatorTest.Proxy silent = session();
        a.onConnectedSession(silent, 10);
        for (long now = 20; now <= 10 + WINDOW_MS; now += 10) {
            a.onChallengedSession(silent, now);
            assertFalse(silent.rejected);
        }
        a.onChallengedSession(silent, 11 + WINDOW_MS);
        assertTrue(silent.rejected);
    }

    @Test
    public void waitingForAnAnswerAllocatesNothing() {
        final TimedAuthenticator a = authenticator();
        a.onConnectRequest(ID, key(0).encodedCredentials(), 0);
        final ClusterAuthenticatorTest.Proxy p = session();
        a.onConnectedSession(p, 0);
        final com.sun.management.ThreadMXBean threads =
                (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
        a.onChallengedSession(p, 1_000); // every key was asked for
        threads.getCurrentThreadAllocatedBytes();
        final long before = threads.getCurrentThreadAllocatedBytes();
        for (int i = 0; i < 10_000; i++) {
            a.onChallengedSession(p, 1_001 + i / 10);
        }
        final long bytes = threads.getCurrentThreadAllocatedBytes() - before;
        assertTrue(bytes + " bytes over 10 000 cycles", bytes < 10_000);
        // a key named later is still asked for
        final byte[] first = p.challenge;
        a.onConnectRequest(ID, key(1).encodedCredentials(), 3_000);
        a.onChallengedSession(p, 3_001);
        assertFalse(first == p.challenge);
    }
}
