// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.security.SessionProxy;
import java.util.HexFormat;
import org.junit.Test;
import static org.junit.Assert.*;

public class SessionChallengeTest {
    private static final String SPEC = "1:ADMIN:" + "ab".repeat(32);
    private final ClusterCredentials credentials = ClusterCredentials.fromSpec(SPEC);
    private final ClusterAuthenticator auth = ClusterAuthenticator.forSessions(
            AuthKeyTable.fromSpec(SPEC + "::users=*", AuthTestPolicies.CORE), 2, () -> 100L);

    private static class Proxy implements SessionProxy {
        byte[] challenge;
        byte[] principal;
        boolean rejected;
        public long sessionId() { return 11; }
        public boolean challenge(byte[] bytes) { challenge = bytes; return true; }
        public boolean authenticate(byte[] bytes) { principal = bytes; return true; }
        public void reject() { rejected = true; }
    }

    private Proxy connect() {
        Proxy p = new Proxy();
        auth.onConnectRequest(11, credentials.sessionSupplier().encodedCredentials(), 0);
        auth.onConnectedSession(p, 1);
        auth.onChallengedSession(p, 2);
        assertFalse(p.rejected);
        assertNull(p.principal);
        assertNotNull(p.challenge);
        return p;
    }

    @Test public void sessionProofAndPrincipal() {
        Proxy p = connect();
        byte[] proof = credentials.sessionSupplier().onChallenge(p.challenge);
        auth.onChallengeResponse(11, proof, 3);
        auth.onChallengedSession(p, 4);
        assertEquals(ClusterSessionClass.ADMIN, ClusterPrincipal.decode(p.principal).sessionClass());
        assertEquals(0, auth.pendingCount());
        Proxy next = connect();
        assertFalse(java.util.Arrays.equals(p.challenge, next.challenge));
        auth.onChallengeResponse(11, proof, 5);
        auth.onChallengedSession(next, 6);
        assertNull(next.principal);
        auth.onChallengedSession(next, 101);
        assertTrue(next.rejected);
    }

    @Test public void rejectExpiredAndLegacySessions() {
        Proxy p = connect();
        auth.onChallengeResponse(11, credentials.sessionSupplier().onChallenge(p.challenge), 101);
        auth.onChallengedSession(p, 102);
        assertTrue(p.rejected);
        Proxy old = new Proxy();
        auth.onConnectRequest(11, credentials.encode(), 1);
        auth.onConnectedSession(old, 2);
        assertTrue(old.rejected);
    }

    @Test public void sharedVector() {
        var hex = HexFormat.of();
        var client = credentials.sessionSupplier();
        assertEquals("020401000000", hex.formatHex(client.encodedCredentials()));
        byte[] challenge = hex.parseHex("4f452d4155544832020401000000" + "00".repeat(40));
        assertEquals("c0b03fb148ab086b9158126c6dd060f207ca8decf3056d00bc31222e82e0fb1e",
                hex.formatHex(client.onChallenge(challenge)));
        challenge[8] = 0;
        assertEquals(0, client.onChallenge(challenge).length);
    }

    @Test public void archiveProofUsesSeparateDomainAndNeverAcceptsBackupCredentials() {
        var archive = ClusterAuthenticator.forArchive(AuthKeyTable.fromSpec(SPEC + "::users=*", AuthTestPolicies.CORE));
        var client = credentials.archiveSupplier();
        Proxy p = new Proxy();
        archive.onConnectRequest(11, client.encodedCredentials(), 0);
        archive.onConnectedSession(p, 1);
        assertEquals(6, client.encodedCredentials().length);
        assertEquals(0, credentials.sessionSupplier().onChallenge(p.challenge).length);
        assertEquals(0, client.onChallenge(connect().challenge).length);
        byte[] proof = client.onChallenge(p.challenge);
        archive.onChallengeResponse(11, proof, 2);
        archive.onChallengedSession(p, 3);
        assertNotNull(p.principal);
        Proxy next = new Proxy();
        archive.onConnectRequest(11, client.encodedCredentials(), 4);
        archive.onConnectedSession(next, 5);
        archive.onChallengeResponse(11, proof, 6);
        archive.onChallengedSession(next, 7);
        assertNull(next.principal);
        archive.onChallengedSession(next, 6 + ClusterAuthenticator.WRONG_PROOF_GRACE_MS);
        assertTrue(next.rejected);
        Proxy backup = new Proxy() { public long sessionId() { return -1; } };
        archive.onConnectRequest(-1, credentials.encode(), 8);
        archive.onConnectedSession(backup, 9);
        assertTrue(backup.rejected);
    }

    @Test public void archiveOnlyKeyIsAbsentFromIngress() {
        var table = AuthKeyTable.fromSpec(SPEC + "::users=*", AuthTestPolicies.CORE);
        var ingress = table.withoutKey(credentials.keyId());
        assertNull(ingress.authenticate(credentials));
        assertNotNull(table.authenticate(credentials));
        assertNull(ingress.sessionKey(credentials.keyId(), credentials.classCode()));
    }
}
