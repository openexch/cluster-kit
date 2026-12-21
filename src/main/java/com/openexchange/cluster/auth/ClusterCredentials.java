// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.security.CredentialsSupplier;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HexFormat;
import java.util.function.Function;

/**
 * A client's key: class, key id and 32-byte secret. The secret never travels: every session proves the key through an
 * HMAC challenge in its own domain ({@link #sessionSupplier()} for cluster sessions, {@link #archiveSupplier()} for
 * archive control sessions, {@link #backupSupplier()} for backup queries). The class is the client's ASSERTION; the
 * key table decides what the key is allowed to be, and the authenticator rejects a mismatch.
 *
 * <p>{@link #encode()} is the 38-byte local frame {@code [u8 version=1][u8 class][i32 keyId LE][32 bytes secret]},
 * byte-equal to the C++ client and the fixture's {@code credentials.py}; it carries a key between local processes and
 * no authenticator accepts it.</p>
 *
 * <p>Text form {@code keyId:CLASS:secretHex}, CLASS by name (uppercased with {@code Locale.ROOT}) or decimal
 * code, secret 64 hex digits. A refusal names the setting, the keyId (only when the secret field is exactly 64
 * hex digits), the field's position and name and the expected form, never any text of the value (fields in the wrong order put the secret where another field is expected), and
 * chains no cause (a printed stack trace shows the cause's message).</p>
 */
public final class ClusterCredentials {

    public static final int VERSION = 1;
    public static final int SECRET_LENGTH = 32;
    public static final int ENCODED_LENGTH = 1 + 1 + 4 + SECRET_LENGTH;

    private final ClusterSessionClass sessionClass;
    private final int keyId;
    private final byte[] secret;

    public ClusterCredentials(final ClusterSessionClass sessionClass, final int keyId, final byte[] secret) {
        if (sessionClass == null || sessionClass == ClusterSessionClass.UNSET) {
            throw new IllegalArgumentException("credentials need a real session class, got " + sessionClass);
        }
        if (secret == null || secret.length != SECRET_LENGTH) {
            throw new IllegalArgumentException("secret must be exactly " + SECRET_LENGTH + " bytes");
        }
        this.sessionClass = sessionClass;
        this.keyId = keyId;
        this.secret = secret.clone();
    }

    /** Parse {@code keyId:CLASS:secretHex} (exactly three {@code :}-separated parts, each trimmed). */
    public static ClusterCredentials fromSpec(final String spec) {
        return fromSpec(spec, "credential");
    }

    private static final String FORM = "keyId:CLASS:secretHex";

    /**
     * True when {@code field} is exactly the 64 hex digits of a secret. A refusal names the keyId only then:
     * with a separator broken inside an all-digit stretch of the secret, the keyId field is a piece of it.
     */
    static boolean isSecretHex(final String field) {
        final String t = field.trim();
        if (t.length() != 2 * SECRET_LENGTH) {
            return false;
        }
        for (int i = 0; i < t.length(); i++) {
            if (Character.digit(t.charAt(i), 16) < 0) {
                return false;
            }
        }
        return true;
    }

    private static IllegalArgumentException refuse(final String setting, final Integer keyId, final String why) {
        return new IllegalArgumentException(setting + (keyId == null ? "" : " (keyId " + keyId + ")")
                + " is malformed: " + why);
    }

    /**
     * {@link #fromSpec(String)} with {@code setting} naming the value in a refusal (for example
     * {@code "CORE_AUTH_CREDENTIAL"}):
     * {@code <setting> [(keyId K)] is malformed: field N (name) ...; expected ...}. The message is complete as it
     * stands; a caller rethrows it without adding the value or chaining this exception.
     */
    public static ClusterCredentials fromSpec(final String spec, final String setting) {
        final String[] parts = spec.trim().split(":");
        if (parts.length != 3) {
            throw refuse(setting, null, parts.length + " part(s); expected " + FORM);
        }
        final int keyId;
        final boolean secretOk = isSecretHex(parts[2]);
        try {
            keyId = Integer.parseInt(parts[0].trim());
        } catch (final NumberFormatException e) {
            // no cause: the NumberFormatException message quotes the field
            throw refuse(setting, null, "field 1 (keyId) is not an int32; expected " + FORM);
        }
        final ClusterSessionClass sessionClass;
        try {
            sessionClass = ClusterSessionClass.parse(parts[1]);
        } catch (final IllegalArgumentException e) {
            // no cause and not its message: either could carry the field
            throw refuse(setting, secretOk ? keyId : null, "field 2 (session class) is not a known class; expected a name or code"
                    + " of one of " + ClusterSessionClass.KNOWN);
        }
        final byte[] secret;
        try {
            secret = HexFormat.of().parseHex(parts[2].trim());
        } catch (final IllegalArgumentException e) {
            // no cause: HexFormat's message quotes the offending character
            throw refuse(setting, null, "field 3 (secret) is not hex; expected " + 2 * SECRET_LENGTH + " hex digits");
        }
        if (secret.length != SECRET_LENGTH) {
            throw refuse(setting, null, "field 3 (secret) is " + secret.length + " bytes; expected " + SECRET_LENGTH
                    + " bytes (" + 2 * SECRET_LENGTH + " hex digits)");
        }
        return new ClusterCredentials(sessionClass, keyId, secret);
    }

    /**
     * From the policy's credential environment variable; null when it is unset or blank.
     *
     * @throws IllegalArgumentException when the policy's credential system property is set at all (a property puts
     *                                  the secret in the process arguments), or when the variable is malformed;
     *                                  the message names the setting, never its value
     */
    public static ClusterCredentials fromEnvironment(final AuthPolicy policy) {
        return fromEnvironment(policy, System::getenv, System::getProperty);
    }

    /** As {@link #fromEnvironment(AuthPolicy)} on explicit lookups (this package's tests). */
    static ClusterCredentials fromEnvironment(final AuthPolicy policy, final Function<String, String> env,
                                                     final Function<String, String> props) {
        return read(policy.credentialProperty(), policy.credentialEnv(), env, props);
    }

    /**
     * A client's start-up rule: the credential must be set in the policy's environment variable and must claim one
     * of {@code expected}. Throws {@link IllegalStateException} otherwise, naming the variable, never the secret;
     * a set credential system property is refused the same way.
     */
    public static ClusterCredentials requireFromEnvironment(final AuthPolicy policy,
                                                            final ClusterSessionClass... expected) {
        return requireFromEnvironment(policy.credentialProperty(), policy.credentialEnv(), policy.engine(), expected);
    }

    /**
     * The same start-up rule for a client process that does not carry the engine's {@link AuthPolicy} (a
     * standalone gateway or tool): the credential is read from the environment variable {@code env} only;
     * {@code property} names the system property that must not be set.
     */
    public static ClusterCredentials requireFromEnvironment(final String property, final String env,
                                                            final String engine,
                                                            final ClusterSessionClass... expected) {
        return requireFrom(System::getenv, property, env, engine, expected);
    }

    /**
     * As {@link #requireFromEnvironment(String, String, String, ClusterSessionClass...)} with the environment from
     * {@code envLookup} (a test seam: a JVM cannot set its own environment). The property check is not injectable:
     * it always reads {@link System#getProperty}, so no caller can switch the refusal of a set property off.
     */
    public static ClusterCredentials requireFrom(final Function<String, String> envLookup, final String property,
                                                 final String env, final String engine,
                                                 final ClusterSessionClass... expected) {
        return requireFrom(java.util.Objects.requireNonNull(envLookup, "envLookup"), System::getProperty, property,
                env, engine, expected);
    }

    /** As {@link #requireFrom(Function, String, String, String, ClusterSessionClass...)} on both lookups (this package's tests). */
    static ClusterCredentials requireFrom(final Function<String, String> envLookup,
                                                 final Function<String, String> propLookup,
                                                 final String property, final String env, final String engine,
                                                 final ClusterSessionClass... expected) {
        final ClusterCredentials c;
        try {
            c = read(property, env, envLookup, propLookup);
        } catch (final IllegalArgumentException e) {
            // no cause; the message is this class's own fixed text, which never carries the value
            throw new IllegalStateException(e.getMessage());
        }
        if (c == null) {
            throw new IllegalStateException(env + " is not set; this client cannot authenticate to the " + engine
                    + " cluster");
        }
        if (expected.length > 0) {
            for (final ClusterSessionClass e : expected) {
                if (e == c.sessionClass) {
                    return c;
                }
            }
            // the keyId is safe to name here: fromSpec accepted the secret field as exactly 64 hex digits
            throw new IllegalStateException(env + " claims class " + c.sessionClass
                    + " (keyId " + c.keyId + "); this client must present " + java.util.Arrays.toString(expected));
        }
        return c;
    }

    /**
     * The credential from {@code env} only. A set {@code property} (any value, blank included) is refused: a
     * system property puts the secret in the process arguments, visible to every local user. Null when the
     * variable is unset or blank.
     */
    private static ClusterCredentials read(final String property, final String env,
                                           final Function<String, String> envLookup,
                                           final Function<String, String> propLookup) {
        if (propLookup.apply(property) != null) {
            throw new IllegalArgumentException("-D" + property + " is set; the client credential is read only from"
                    + " the environment variable " + env + " (a system property shows the secret in the process"
                    + " list): remove the property");
        }
        final String spec = envLookup.apply(env);
        return spec == null || spec.isBlank() ? null : fromSpec(spec, env);
    }

    public byte[] encode() {
        final ByteBuffer b = ByteBuffer.allocate(ENCODED_LENGTH).order(ByteOrder.LITTLE_ENDIAN);
        b.put((byte) VERSION).put((byte) sessionClass.code()).putInt(keyId).put(secret);
        return b.array();
    }

    /** Null when the bytes are not a 38-byte local frame (length, version, class 1..7). */
    public static ClusterCredentials decode(final byte[] bytes) {
        if (bytes == null || bytes.length != ENCODED_LENGTH) {
            return null;
        }
        final ByteBuffer b = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        if ((b.get() & 0xFF) != VERSION) {
            return null;
        }
        final ClusterSessionClass c = ClusterSessionClass.of(b.get() & 0xFF);
        if (c == ClusterSessionClass.UNSET) {
            return null;
        }
        final int keyId = b.getInt();
        final byte[] secret = new byte[SECRET_LENGTH];
        b.get(secret);
        return new ClusterCredentials(c, keyId, secret);
    }

    /** Challenge-only supplier for normal AeronCluster sessions. Never sends the secret. */
    public CredentialsSupplier sessionSupplier() {
        return SessionChallenge.supplier(this, SessionChallenge.Domain.SESSION);
    }

    /** Archive control sessions use a separate proof domain from cluster ingress. Never sends the secret. */
    public CredentialsSupplier archiveSupplier() {
        return SessionChallenge.supplier(this, SessionChallenge.Domain.ARCHIVE);
    }

    /**
     * Backup queries ({@code ClusterBackup.Context.credentialsSupplier}) use their own proof domain: the query carries
     * the six-byte hello, the member challenges it and this supplier answers. Never sends the secret.
     */
    public CredentialsSupplier backupSupplier() {
        return SessionChallenge.supplier(this, SessionChallenge.Domain.BACKUP);
    }

    public ClusterSessionClass sessionClass() {
        return sessionClass;
    }

    public int classCode() {
        return sessionClass.code();
    }

    public int keyId() {
        return keyId;
    }

    /** Copy. */
    public byte[] secret() {
        return secret.clone();
    }

    @Override
    public String toString() {
        return "ClusterCredentials{" + sessionClass + " keyId=" + keyId + "}"; // never the secret
    }
}
