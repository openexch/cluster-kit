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
        private final byte[] expected;
        boolean sent;
        boolean verified;
        private boolean wrongSeen;
        private long firstWrongMs;

        Pending(AuthKeyTable.Key key, byte[] challenge, long now) {
            this.principal = key.principal().encode();
            this.challenge = challenge;
            this.started = now;
            this.expected = sign(key.secret(), challenge);
        }

        /**
         * Compares one answer. The right proof decides and nothing after it changes that; a wrong one leaves the
         * challenge open for the right one and is only noted. Constant work: the expected proof was computed once.
         *
         * @return true when the challenge has its right proof
         */
        boolean answer(byte[] proof, long now) {
            if (!verified) {
                verified = sent && proof != null && proof.length == expected.length &&
                        MessageDigest.isEqual(expected, proof);
                if (!verified && !wrongSeen) {
                    wrongSeen = true;
                    firstWrongMs = now;
                }
            }
            return verified;
        }

        /** A wrong proof came {@code graceMs} or longer ago and the right one has not followed. */
        boolean wrongFor(long graceMs, long now) {
            return !verified && wrongSeen && now - firstWrongMs >= graceMs;
        }
    }

    /** The key a hello names, or null when it is not a hello or names no key of the table. */
    static AuthKeyTable.Key keyOf(AuthKeyTable keys, byte[] hello) {
        if (hello == null || hello.length != HELLO || hello[0] != VERSION) {
            return null;
        }
        return keys.sessionKey(ByteBuffer.wrap(hello).order(ByteOrder.LITTLE_ENDIAN).getInt(2), hello[1]);
    }

    static Pending begin(AuthKeyTable keys, long session, byte[] hello, long now, SecureRandom random, Domain domain) {
        final AuthKeyTable.Key key = keyOf(keys, hello);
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
