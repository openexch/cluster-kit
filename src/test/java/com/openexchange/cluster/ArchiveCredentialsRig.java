// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.AuthPolicy;
import com.openexchange.cluster.auth.ClusterAuthenticator;
import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.cluster.testkit.RecordedLogFixture;
import io.aeron.security.AuthenticatorSupplier;

/**
 * A protected archive for the tests of the kit's archive clients: its control sessions are judged by the kit
 * {@link ClusterAuthenticator} over a key table with an owner key (the fixture's own client) and a REPLICA key (the
 * peer credential a remote client must present). A session with no credential, or with the REPLICA key id and a
 * wrong secret, is rejected at connect.
 */
public final class ArchiveCredentialsRig {

    /** A test engine policy; its credential setting is what {@code BundleCapture.run} reads (from the environment only). */
    public static final AuthPolicy POLICY = AuthPolicy.of("kittest", "kittest.auth.keys", "KITTEST_AUTH_KEYS",
            "kittest.auth.credential", "KITTEST_AUTH_CREDENTIAL", false,
            ClusterSessionClass.ADMIN, ClusterSessionClass.GATEWAY, ClusterSessionClass.REPLICA);

    public static final String OWNER_SPEC = "1:ADMIN:" + "11".repeat(32);
    public static final String PEER_SPEC = "7:REPLICA:" + "22".repeat(32);
    public static final String WRONG_SECRET_SPEC = "7:REPLICA:" + "ee".repeat(32);
    public static final String GATEWAY_SPEC = "3:GATEWAY:" + "33".repeat(32);

    public static final ClusterCredentials OWNER = ClusterCredentials.fromSpec(OWNER_SPEC);
    public static final ClusterCredentials PEER = ClusterCredentials.fromSpec(PEER_SPEC);
    public static final ClusterCredentials WRONG_SECRET = ClusterCredentials.fromSpec(WRONG_SECRET_SPEC);

    private static final String KEYS = OWNER_SPEC + "::users=*;" + PEER_SPEC + "::users=*;" + GATEWAY_SPEC
            + "::users=*";

    /** The rig's key table (owner ADMIN key 1, REPLICA key 7, GATEWAY key 3): a replica archive's reader keys. */
    public static AuthKeyTable keys() {
        return AuthKeyTable.fromSpec(KEYS, POLICY);
    }

    public static AuthenticatorSupplier challenge() {
        return () -> ClusterAuthenticator.forArchive(AuthKeyTable.fromSpec(KEYS, POLICY));
    }

    private ArchiveCredentialsRig() {
    }

    /** A fresh authenticator per archive (Aeron calls the supplier once per archive conductor). */
    public static AuthenticatorSupplier authenticator() {
        return challenge();
    }

    /** A protected archive answering control requests on {@code localhost:<controlPort>}; its own client is owner. */
    public static RecordedLogFixture protectedArchive(final int controlPort) {
        return new RecordedLogFixture(null, controlPort, authenticator(), OWNER.archiveSupplier());
    }

    /**
     * A client presenting the 38-byte local frame of {@code c} (key id and secret in clear) and answering no challenge:
     * the static credential no authenticator accepts; for refusal tests only.
     */
    public static io.aeron.security.CredentialsSupplier staticFrame(final ClusterCredentials c) {
        final byte[] frame = c.encode();
        return new io.aeron.security.CredentialsSupplier() {
            @Override
            public byte[] encodedCredentials() {
                return frame.clone();
            }

            @Override
            public byte[] onChallenge(final byte[] encodedChallenge) {
                return new byte[0];
            }
        };
    }
}
