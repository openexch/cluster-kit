// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

/**
 * Node-local key table of the K6 v1 authenticator: {@code keyId -> (class, secret, principal)}. Node-local
 * configuration is legitimate here because the table is not replicated state: only the principal it mints
 * enters the log (the SessionOpen event). Every member must carry the same table; a mismatch shows as a
 * reconnect rejection after a leader change, never as divergence.
 *
 * <p>Spec: entries separated by {@code ;} (blank entries skipped, each trimmed), each
 * {@code keyId:CLASS:secretHex:identity:users=...} split on {@code :} with Java semantics (trailing empty parts
 * dropped), 3 to 5 parts, each trimmed. identity is the 4th part, or keyId when that part is missing or blank.
 * The users field is mandatory (decision A16, strict mode): {@code users=*} is the only any-user form,
 * {@code users=a|b|...} lists 1..510 unique decimal ids. A missing users field, an empty {@code users=}, a
 * blank id, {@code *} mixed with ids, a non-numeric id, a class outside the policy, an id list under a policy
 * without user scope, a duplicate keyId, a secret that is not 32 bytes or a malformed entry fails the whole
 * load. The refusal names the setting, the entry position, the keyId (only once it parsed as an int and the
 * secret field is exactly 64 hex digits), the field's position and name and the expected form; it never contains
 * any text of the entry, because fields in the wrong order put the secret where another field is expected, and no
 * cause is chained (a printed stack trace shows the cause's message). The minimal entry is {@code keyId:CLASS:secretHex::users=*}.</p>
 *
 * <p>An absent or empty table authenticates nobody.</p>
 */
public final class AuthKeyTable {

    /** One row: the class the key may claim, its secret and the principal it mints. */
    public record Key(int keyId, ClusterSessionClass sessionClass, byte[] secret, ClusterPrincipal principal) {
        @Override
        public String toString() {
            return "Key{keyId=" + keyId + " " + sessionClass + " " + principal + "}"; // never the secret
        }
    }

    private final AuthPolicy policy;
    private final Map<Integer, Key> keys = new TreeMap<>();

    private AuthKeyTable(final AuthPolicy policy) {
        this.policy = policy;
    }

    /** A separate view for ingress when a provisioned key is reserved for Archive reads. */
    public AuthKeyTable withoutKey(final int keyId) {
        final AuthKeyTable result = new AuthKeyTable(policy);
        result.keys.putAll(keys);
        result.keys.remove(keyId);
        return result;
    }

    public static AuthKeyTable empty(final AuthPolicy policy) {
        return new AuthKeyTable(policy);
    }

    /**
     * From the policy's environment variable only; empty when it is unset or blank. A set key-table system property
     * (any value, blank included) is refused with {@link IllegalStateException}, the same refusal as a set client
     * credential property: a system property puts every secret of the table in the process arguments, visible to
     * every local user. The message names the property and the variable, never a value.
     */
    public static AuthKeyTable fromEnvironment(final AuthPolicy policy) {
        return fromEnvironment(policy, System::getenv);
    }

    /**
     * As {@link #fromEnvironment(AuthPolicy)} with the environment from {@code envLookup} (a test seam: a JVM cannot
     * set its own environment). The property check is not injectable: it always reads {@link System#getProperty}, so
     * no caller can switch the refusal of a set property off.
     */
    public static AuthKeyTable fromEnvironment(final AuthPolicy policy,
                                               final java.util.function.Function<String, String> envLookup) {
        java.util.Objects.requireNonNull(envLookup, "envLookup");
        if (System.getProperty(policy.keysProperty()) != null) {
            throw new IllegalStateException("-D" + policy.keysProperty() + " is set; the " + policy.engine()
                    + " key table is read only from the environment variable " + policy.keysEnv()
                    + " (a system property shows the secrets in the process list): remove the property");
        }
        return fromSpec(envLookup.apply(policy.keysEnv()), policy);
    }

    public static AuthKeyTable fromSpec(final String spec, final AuthPolicy policy) {
        final AuthKeyTable t = new AuthKeyTable(policy);
        if (spec == null || spec.isBlank()) {
            return t;
        }
        final String[] entries = spec.split(";");
        for (int e = 0; e < entries.length; e++) {
            final String entry = entries[e].trim();
            if (entry.isEmpty()) {
                continue;
            }
            t.parseEntry(entry, e + 1);
        }
        return t;
    }

    private IllegalArgumentException refuse(final int position, final Integer keyId, final String why) {
        return new IllegalArgumentException(policy.keysEnv() + " entry " + position
                + (keyId == null ? "" : " (keyId " + keyId + ")") + ": " + why);
    }

    private void parseEntry(final String entry, final int position) {
        final String[] p = entry.split(":");
        if (p.length < 3 || p.length > 5) {
            throw refuse(position, null, "malformed entry with " + p.length
                    + " part(s); expected keyId:CLASS:secretHex:identity:users=* (identity may be blank)");
        }
        final int keyId;
        try {
            keyId = Integer.parseInt(p[0].trim());
        } catch (final NumberFormatException e) {
            // no cause: the NumberFormatException message quotes the field
            throw refuse(position, null, "field 1 (keyId) is not an int32; expected a decimal int");
        }
        // The keyId is named only when field 3 is exactly 64 hex digits: otherwise a separator broken inside an
        // all-digit stretch of the secret makes the keyId field a piece of it.
        final Integer shown = ClusterCredentials.isSecretHex(p[2]) ? keyId : null;
        final ClusterSessionClass cls;
        try {
            cls = ClusterSessionClass.parse(p[1]);
        } catch (final IllegalArgumentException e) {
            // no cause and not its message: either could carry the field
            throw refuse(position, shown, "field 2 (session class) is not a known class; expected a name or code of"
                    + " one of " + ClusterSessionClass.KNOWN);
        }
        if (!policy.allows(cls)) {
            throw refuse(position, shown, "field 2 (session class) " + cls + " is not allowed by the " + policy.engine()
                    + " policy (allowed " + policy.allowedClasses() + ")");
        }
        final byte[] secret;
        try {
            secret = HexFormat.of().parseHex(p[2].trim());
        } catch (final IllegalArgumentException e) {
            // no cause: HexFormat's message quotes the offending character
            throw refuse(position, shown, "field 3 (secret) is not hex; expected "
                    + 2 * ClusterCredentials.SECRET_LENGTH + " hex digits");
        }
        if (secret.length != ClusterCredentials.SECRET_LENGTH) {
            throw refuse(position, shown, "field 3 (secret) is " + secret.length + " bytes; expected "
                    + ClusterCredentials.SECRET_LENGTH + " bytes (" + 2 * ClusterCredentials.SECRET_LENGTH
                    + " hex digits)");
        }
        final int identity;
        if (p.length >= 4 && !p[3].isBlank()) {
            try {
                identity = Integer.parseInt(p[3].trim());
            } catch (final NumberFormatException e) {
                // no cause: the NumberFormatException message quotes the field
                throw refuse(position, shown, "field 4 (identity) is not an int32; expected a decimal int or blank");
            }
        } else {
            identity = keyId;
        }
        if (p.length < 5) {
            throw refuse(position, shown, "field 5 (users) is missing; any-user scope needs an explicit users=*");
        }
        final String u = p[4].trim();
        if (!u.startsWith("users=")) {
            throw refuse(position, shown,
                    "field 5 (users) does not start with users=; expected users=* or users=a|b|c");
        }
        final String list = u.substring("users=".length()).trim();
        if (list.isEmpty()) {
            throw refuse(position, shown,
                    "field 5 (users) is an empty users=; any-user scope needs an explicit users=*");
        }
        final ClusterPrincipal principal;
        if (list.equals("*")) {
            principal = ClusterPrincipal.anyUser(cls, identity);
        } else {
            final String[] ids = list.split("\\|", -1);
            if (ids.length > ClusterPrincipal.MAX_USERS) {
                throw refuse(position, shown, "field 5 (users) lists " + ids.length + " ids; at most "
                        + ClusterPrincipal.MAX_USERS);
            }
            final long[] users = new long[ids.length];
            for (int i = 0; i < ids.length; i++) {
                final String id = ids[i].trim();
                if (id.isEmpty()) {
                    throw refuse(position, shown, "field 5 (users) has a blank id at position " + (i + 1));
                }
                if (id.equals("*")) {
                    throw refuse(position, shown, "field 5 (users) mixes * with ids; expected users=* or users=a|b|c");
                }
                try {
                    users[i] = Long.parseLong(id);
                } catch (final NumberFormatException e) {
                    // no cause: the NumberFormatException message quotes the id
                    throw refuse(position, shown, "field 5 (users) id at position " + (i + 1)
                            + " is not an int64; expected a decimal long");
                }
            }
            if (!policy.userScopeAllowed()) {
                throw refuse(position, shown, "field 5 (users): the " + policy.engine()
                        + " policy has no user scope; use users=* (an id list is refused)");
            }
            try {
                principal = ClusterPrincipal.forUsers(cls, identity, users);
            } catch (final IllegalArgumentException e) {
                // no cause and not its message: it names the duplicate id
                throw refuse(position, shown, "field 5 (users) lists an id twice; expected unique ids");
            }
        }
        if (keys.containsKey(keyId)) {
            throw refuse(position, shown, "field 1 (keyId) repeats an earlier entry's keyId; expected unique keyIds");
        }
        keys.put(keyId, new Key(keyId, cls, secret, principal));
    }

    public AuthPolicy policy() {
        return policy;
    }

    public int size() {
        return keys.size();
    }

    /** Does the table hold at least one key of {@code c}? */
    public boolean hasClass(final ClusterSessionClass c) {
        for (final Key k : keys.values()) {
            if (k.sessionClass() == c) {
                return true;
            }
        }
        return false;
    }

    Key sessionKey(int keyId, int role) {
        final Key key = keys.get(keyId);
        return key != null && key.sessionClass().code() == role ? key : null;
    }

    /** The minted principal of a key, or null; for tests and diagnostics. */
    public ClusterPrincipal principalOf(final int keyId) {
        final Key k = keys.get(keyId);
        return k == null ? null : k.principal;
    }

    /**
     * Does this table hold {@code presented}: known key, the same class, the secret equal in constant time. Returns the
     * key's principal, or null. A local check of a process's own configured key against its own table (a boot
     * self-check); no session authenticator calls it, every session proves its key through a challenge.
     */
    public ClusterPrincipal authenticate(final ClusterCredentials presented) {
        if (presented == null) {
            return null;
        }
        final Key key = keys.get(presented.keyId());
        if (key == null) {
            return null;
        }
        if (key.sessionClass != presented.sessionClass()) {
            return null;
        }
        if (!MessageDigest.isEqual(key.secret, presented.secret())) {
            return null;
        }
        return key.principal;
    }
}
