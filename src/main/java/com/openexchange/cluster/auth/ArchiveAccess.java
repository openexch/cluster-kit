// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.archive.codecs.ArchiveIdRequestDecoder;
import io.aeron.archive.codecs.BoundedReplayRequestDecoder;
import io.aeron.archive.codecs.KeepAliveRequestDecoder;
import io.aeron.archive.codecs.ListRecordingRequestDecoder;
import io.aeron.archive.codecs.ListRecordingsForUriRequestDecoder;
import io.aeron.archive.codecs.ListRecordingsRequestDecoder;
import io.aeron.archive.codecs.MessageHeaderDecoder;
import io.aeron.archive.codecs.RecordingPositionRequestDecoder;
import io.aeron.archive.codecs.ReplayRequestDecoder;
import io.aeron.security.AuthorisationService;
import io.aeron.security.Authenticator;
import io.aeron.security.CredentialsSupplier;
import io.aeron.security.SessionProxy;

import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Objects;

/**
 * Who may do what on one Aeron Archive: the authenticator and the authorisation service of the archive, one instance
 * per archive context. Aeron's archive default accepts every control session and allows every request; an archive
 * built with this instead admits two kinds of session and refuses everything else at connect:
 *
 * <ul>
 *   <li><b>Owner</b>: the process's own clients. They present an owner credential ({@link #newOwnerCredential}: a
 *       fixed tag and 32 random bytes drawn in the process, configured nowhere) and may send any request. The
 *       credential travels in each owner connect request on the media driver's control stream, so a process that
 *       shares the media driver can read it there: the driver directory is the boundary.</li>
 *   <li><b>Readers</b>: a remote process proving possession of a key of the reader class in the key table, through
 *       the kit's Archive challenge ({@link ClusterAuthenticator#forArchive}: a six-byte hello, then the HMAC of a
 *       fresh challenge in the {@code OE-ARCH2} domain; the secret never travels). A hello of another class, an
 *       unknown key, a v1 credential or a wrong proof is rejected. Readers may send only {@link #READ_ACTIONS};
 *       every other request (start, stop or extend a recording, truncate, purge, delete, detach, attach or migrate
 *       segments, replicate into the archive, stop a replay or every replay, ask for a replay token) is refused with
 *       Aeron's {@code UNAUTHORISED_ACTION}.</li>
 * </ul>
 *
 * <p>Runs on the archive conductor thread.</p>
 */
public final class ArchiveAccess implements Authenticator, AuthorisationService {

    /** The archive control protocol's schema id: what the archive passes as {@code protocolId}. */
    public static final int ARCHIVE_PROTOCOL_ID = MessageHeaderDecoder.SCHEMA_ID;

    /**
     * What a reader may send: the session's own housekeeping (the archive id every connect asks for, keep-alive),
     * the catalog listings a shadow pull and a remote floor read, and what a replication asks of its source archive
     * (the source recording's descriptor and position, the replay). No {@code StopReplay}: it names any replay
     * session id, so a reader could stop the owner's replays; Aeron's replication sends it fire-and-forget on close
     * and its refusal changes nothing (the replay ends when its image goes away). No replay token: the kit never
     * replicates over a response channel.
     */
    public static final int[] READ_ACTIONS = {
        ArchiveIdRequestDecoder.TEMPLATE_ID,
        KeepAliveRequestDecoder.TEMPLATE_ID,
        ListRecordingsRequestDecoder.TEMPLATE_ID,
        ListRecordingsForUriRequestDecoder.TEMPLATE_ID,
        ListRecordingRequestDecoder.TEMPLATE_ID,
        RecordingPositionRequestDecoder.TEMPLATE_ID,
        ReplayRequestDecoder.TEMPLATE_ID,
        BoundedReplayRequestDecoder.TEMPLATE_ID,
    };

    /** Owner sessions between connect and authentication kept at most (oldest dropped: rejected when it connects). */
    static final int MAX_PENDING_OWNERS = ClusterAuthenticator.DEFAULT_MAX_PENDING;

    // Not a ClusterPrincipal frame (version byte 0, not 1): no key of the table can mint it.
    private static final byte[] OWNER_PRINCIPAL = {0, 'o', 'w', 'n', 'e', 'r'};
    private static final byte[] OWNER_TAG = "oe-archive-owner1".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    private static final int OWNER_SECRET_LENGTH = 32;
    private static final int HELLO_LENGTH = 6;
    private static final int HELLO_VERSION = 2;

    private final byte[] ownerCredential;
    private final ClusterSessionClass readerClass;
    private final ClusterAuthenticator readers;
    private final ClassAuthorisationService readRows;
    private final LinkedHashSet<Long> pendingOwners = new LinkedHashSet<>();

    private ArchiveAccess(final AuthKeyTable keys, final ClusterSessionClass readerClass,
                          final byte[] ownerCredential) {
        Objects.requireNonNull(keys, "keys");
        if (readerClass == null || readerClass == ClusterSessionClass.UNSET) {
            throw new IllegalArgumentException("a reader class is required, got " + readerClass);
        }
        if (ownerCredential == null || ownerCredential.length != OWNER_TAG.length + OWNER_SECRET_LENGTH
                || !Arrays.equals(ownerCredential, 0, OWNER_TAG.length, OWNER_TAG, 0, OWNER_TAG.length)) {
            throw new IllegalArgumentException("not an owner credential from ArchiveAccess.newOwnerCredential");
        }
        this.ownerCredential = ownerCredential.clone();
        this.readerClass = readerClass;
        this.readers = ClusterAuthenticator.forArchive(keys);
        final ClassAuthorisationService.Builder b = ClassAuthorisationService.builder();
        for (final int action : READ_ACTIONS) {
            b.allow(readerClass, ARCHIVE_PROTOCOL_ID, action);
        }
        this.readRows = b.build();
    }

    /**
     * An archive whose owner presents {@code ownerCredential} and whose remote readers prove a {@code readerClass}
     * key of {@code keys}. A fresh instance per archive context (it holds the archive's pending sessions).
     */
    public static ArchiveAccess of(final AuthKeyTable keys, final ClusterSessionClass readerClass,
                                   final byte[] ownerCredential) {
        return new ArchiveAccess(keys, readerClass, ownerCredential);
    }

    /** A new owner credential: the tag and 32 random bytes. Share it only with the archive's own clients. */
    public static byte[] newOwnerCredential() {
        final byte[] c = Arrays.copyOf(OWNER_TAG, OWNER_TAG.length + OWNER_SECRET_LENGTH);
        final byte[] secret = new byte[OWNER_SECRET_LENGTH];
        new SecureRandom().nextBytes(secret);
        System.arraycopy(secret, 0, c, OWNER_TAG.length, OWNER_SECRET_LENGTH);
        return c;
    }

    /** What the archive's own clients present: the owner credential; a challenge is answered with nothing. */
    public static CredentialsSupplier ownerSupplier(final byte[] ownerCredential) {
        final byte[] c = Objects.requireNonNull(ownerCredential, "ownerCredential").clone();
        return new CredentialsSupplier() {
            @Override
            public byte[] encodedCredentials() {
                return c.clone();
            }

            @Override
            public byte[] onChallenge(final byte[] encodedChallenge) {
                return new byte[0];
            }
        };
    }

    public ClusterSessionClass readerClass() {
        return readerClass;
    }

    @Override
    public void onConnectRequest(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        pendingOwners.remove(sessionId);
        if (encodedCredentials != null && MessageDigest.isEqual(ownerCredential, encodedCredentials)) {
            readers.onConnectRequest(sessionId, null, nowMs); // drops any challenge pending under this id
            if (pendingOwners.size() >= MAX_PENDING_OWNERS) {
                pendingOwners.removeFirst();
            }
            pendingOwners.add(sessionId);
            return;
        }
        final boolean readerHello = encodedCredentials != null && encodedCredentials.length == HELLO_LENGTH
                && encodedCredentials[0] == HELLO_VERSION && encodedCredentials[1] == readerClass.code();
        // anything but a reader-class hello begins no challenge: the session is rejected when it connects
        readers.onConnectRequest(sessionId, readerHello ? encodedCredentials : null, nowMs);
    }

    @Override
    public void onChallengeResponse(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        pendingOwners.remove(sessionId);
        readers.onChallengeResponse(sessionId, encodedCredentials, nowMs);
    }

    @Override
    public void onConnectedSession(final SessionProxy sessionProxy, final long nowMs) {
        if (pendingOwners.contains(sessionProxy.sessionId())) {
            if (sessionProxy.authenticate(OWNER_PRINCIPAL)) {
                pendingOwners.remove(sessionProxy.sessionId());
            } // not yet: retried next cycle
            return;
        }
        readers.onConnectedSession(sessionProxy, nowMs);
    }

    @Override
    public void onChallengedSession(final SessionProxy sessionProxy, final long nowMs) {
        readers.onChallengedSession(sessionProxy, nowMs);
    }

    @Override
    public boolean isAuthorised(final int protocolId, final int actionId, final Object type,
                                final byte[] encodedPrincipal) {
        if (protocolId != ARCHIVE_PROTOCOL_ID) {
            return false;
        }
        return Arrays.equals(OWNER_PRINCIPAL, encodedPrincipal)
                || readRows.isAuthorised(protocolId, actionId, type, encodedPrincipal);
    }

    /** Reader sessions accepted (owners not counted). */
    public long readersAccepted() {
        return readers.acceptedCount();
    }

    /** Reader-path sessions rejected at connect. */
    public long readersRejected() {
        return readers.rejectedCount();
    }

    /** Reader requests refused by the authorisation rows. */
    public long readerActionsDenied() {
        return readRows.deniedCount();
    }
}
