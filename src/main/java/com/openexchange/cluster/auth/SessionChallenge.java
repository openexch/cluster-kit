// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.security.CredentialsSupplier;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The HMAC challenge of every session kind: normal cluster sessions, archive control sessions and backup-style
 * requests. Each kind has its own eight-byte domain at the start of the challenge, so a proof for one never answers
 * another.
 */
final class SessionChallenge {
    private static final byte VERSION = 2;
    private static final int HELLO = 6;
    private static final int DOMAIN_LENGTH = 8;
    private static final int LENGTH = DOMAIN_LENGTH + HELLO + Long.BYTES + 32;

    /** The proof domains; each is the first eight bytes of its challenge. */
    enum Domain {
        /** Normal cluster sessions. */
        SESSION("OE-AUTH2"),
        /** Archive control sessions. */
        ARCHIVE("OE-ARCH2"),
        /** Backup-style requests to the consensus module (BackupQuery, HeartbeatRequest, StandbySnapshot). */
        BACKUP("OE-BKUP2");

        final byte[] bytes;

        Domain(final String ascii) {
            this.bytes = ascii.getBytes(StandardCharsets.US_ASCII);
            if (bytes.length != DOMAIN_LENGTH) {
                throw new IllegalStateException("a domain is " + DOMAIN_LENGTH + " bytes: " + ascii);
            }
        }
    }

    private SessionChallenge() {}

    static CredentialsSupplier supplier(ClusterCredentials c, Domain domain) {
        final byte[] hello = ByteBuffer.allocate(HELLO).order(ByteOrder.LITTLE_ENDIAN)
                .put(VERSION).put((byte) c.classCode()).putInt(c.keyId()).array();
        return new CredentialsSupplier() {
            public byte[] encodedCredentials() {
                return hello.clone();
            }

            public byte[] onChallenge(byte[] challenge) {
                if (challenge == null || challenge.length != LENGTH ||
                        !Arrays.equals(challenge, 0, DOMAIN_LENGTH, domain.bytes, 0, DOMAIN_LENGTH) ||
                        !Arrays.equals(challenge, DOMAIN_LENGTH, DOMAIN_LENGTH + HELLO, hello, 0, HELLO)) {
                    return new byte[0];
                }
                return sign(c.secret(), challenge);
            }
        };
    }

    static final class Pending {
        final byte[] principal;
        final byte[] challenge;
        final long started;
        private byte[] expected;
        boolean sent;
        boolean verified;

        Pending(AuthKeyTable.Key key, byte[] challenge, long now) {
            this.principal = key.principal().encode();
            this.challenge = challenge;
            this.started = now;
            this.expected = sign(key.secret(), challenge);
        }

        /** One answer per challenge: the first one decides, a later one is never compared. */
        void answer(byte[] proof) {
            verified = sent && expected != null && proof != null && proof.length == 32 &&
                    MessageDigest.isEqual(expected, proof);
            expected = null;
        }

        boolean answered() {
            return expected == null;
        }
    }

    static Pending begin(AuthKeyTable keys, long session, byte[] hello, long now, SecureRandom random, Domain domain) {
        if (hello == null || hello.length != HELLO || hello[0] != VERSION) {
            return null;
        }
        final int id = ByteBuffer.wrap(hello).order(ByteOrder.LITTLE_ENDIAN).getInt(2);
        final AuthKeyTable.Key key = keys.sessionKey(id, hello[1]);
        if (key == null) {
            return null;
        }
        final byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        final byte[] challenge = ByteBuffer.allocate(LENGTH).order(ByteOrder.LITTLE_ENDIAN)
                .put(domain.bytes).put(hello).putLong(session).put(nonce).array();
        return new Pending(key, challenge, now);
    }

    private static byte[] sign(byte[] secret, byte[] challenge) {
        try {
            final Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return mac.doFinal(challenge);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }
}
