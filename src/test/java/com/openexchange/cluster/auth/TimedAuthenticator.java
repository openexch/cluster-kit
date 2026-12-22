// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.security.Authenticator;
import io.aeron.security.SessionProxy;

import java.util.function.LongSupplier;

/**
 * A {@link ClusterAuthenticator} whose monotonic clock is the time each call names, so a test writes its time line in
 * the calls. The wall clock it passes in Aeron's place is stepped by {@link #wallStepMs} on every call. Backup sessions
 * are told apart by their proxy.
 */
final class TimedAuthenticator implements Authenticator {
    final ClusterAuthenticator real;
    long wallStepMs;
    private long wallOffsetMs;
    private long clockMs;

    private TimedAuthenticator(final AuthKeyTable keys, final int maxPending, final LongSupplier windowMs) {
        real = windowMs == null ? ClusterAuthenticator.forArchive(keys, () -> clockMs)
                : ClusterAuthenticator.forSessions(keys, maxPending, windowMs, proxy -> proxy, () -> clockMs);
    }

    static TimedAuthenticator forSessions(final AuthKeyTable keys, final int maxPending, final LongSupplier windowMs) {
        return new TimedAuthenticator(keys, maxPending, windowMs);
    }

    static TimedAuthenticator forArchive(final AuthKeyTable keys) {
        return new TimedAuthenticator(keys, 0, null);
    }

    private long at(final long nowMs) {
        clockMs = nowMs;
        wallOffsetMs += wallStepMs;
        return nowMs + wallOffsetMs;
    }

    @Override
    public void onConnectRequest(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        real.onConnectRequest(sessionId, encodedCredentials, at(nowMs));
    }

    @Override
    public void onChallengeResponse(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        real.onChallengeResponse(sessionId, encodedCredentials, at(nowMs));
    }

    @Override
    public void onConnectedSession(final SessionProxy sessionProxy, final long nowMs) {
        real.onConnectedSession(sessionProxy, at(nowMs));
    }

    @Override
    public void onChallengedSession(final SessionProxy sessionProxy, final long nowMs) {
        real.onChallengedSession(sessionProxy, at(nowMs));
    }

    long acceptedCount() {
        return real.acceptedCount();
    }

    long rejectedCount() {
        return real.rejectedCount();
    }

    long pendingDroppedCount() {
        return real.pendingDroppedCount();
    }

    long wrongProofCount() {
        return real.wrongProofCount();
    }

    long emptyAnswerCount() {
        return real.emptyAnswerCount();
    }

    long backupTurnsLostCount() {
        return real.backupTurnsLostCount();
    }

    int pendingCount() {
        return real.pendingCount();
    }

    int backupHelloCount() {
        return real.backupHelloCount();
    }
}
