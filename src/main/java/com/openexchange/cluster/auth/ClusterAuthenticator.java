// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.Aeron;
import io.aeron.security.Authenticator;
import io.aeron.security.SessionProxy;

import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * The consensus module's and the archive's authenticator, one copy for both engines. Every session proves a key of
 * the node-local {@link AuthKeyTable} through an HMAC challenge ({@link SessionChallenge}) and receives that key's
 * {@link ClusterPrincipal}, which Aeron appends to the SessionOpen log event so every member derives the same session
 * authority. Node-local input, replicated output. Use {@link #forSessions} on the consensus module and
 * {@link #forArchive} on an archive. No credential is ever accepted without a challenge round. An empty key table
 * rejects everyone, loudly, instead of degrading to an unauthenticated mode.
 *
 * <p>Client sessions have unique ids. A repeated connect request for the same id replaces its pending challenge,
 * and the pending map is capped (oldest dropped, so that session is rejected when it connects): a session that
 * never reaches {@link #onConnectedSession} cannot leak an entry.</p>
 *
 * <p><b>Backup-style requests.</b> Aeron 1.54 builds every BackupQuery, HeartbeatRequest and StandbySnapshot session
 * with the same id, {@link Aeron#NULL_VALUE}, and hands this authenticator only that id
 * ({@code SessionManager.onBackupAction}, {@code processPendingSessions}, {@code onChallengeResponseForSession}); the
 * {@link SessionProxy} carries no credential, so a decision cannot be bound to its request through Aeron's API. On the
 * consensus module these requests therefore take the {@code OE-BKUP2} challenge under a FAIL CLOSED rule: every -1
 * request is remembered, accepted or not, for a window that outlives Aeron's own lifetime of the pending session (the
 * consensus module's session timeout plus a margin), and consumption does not shorten it. A -1 session is challenged,
 * and later authenticated, only while exactly one -1 request is inside the window, that request presented a hello of
 * a known key, its challenge was answered once with the right proof and its principal was not handed out yet. Any
 * other state (two or more requests, an unknown key, a wrong or second answer, an already used request, an expired
 * one, an overflowed record list) rejects the session; the backup retries on its next query. A forger can delay the
 * backup by at most one window; it can never receive a principal minted for another request.</p>
 *
 * <p>Runs on the consensus module or archive agent thread; the counters may be read from any thread.</p>
 */
public final class ClusterAuthenticator implements Authenticator {

    /** Pending (challenged, not yet authenticated) client sessions kept at most. */
    public static final int DEFAULT_MAX_PENDING = 1024;
    /** Backup-style (-1) requests remembered at most; past it every -1 session is rejected until the window clears. */
    public static final int MAX_BACKUP_REQUESTS = 1024;
    /** Aeron's default consensus-module session timeout (10 s) plus a 1 s margin. */
    public static final long DEFAULT_BACKUP_REQUEST_WINDOW_MS = 11_000;
    /** The id Aeron gives every backup-style session. */
    public static final long BACKUP_SESSION_ID = Aeron.NULL_VALUE;

    /** One backup-style request: when it arrived, its challenge (null: no known key), whether it was used. */
    private static final class BackupRequest {
        final long atMs;
        final SessionChallenge.Pending challenge;
        boolean used;

        BackupRequest(final long atMs, final SessionChallenge.Pending challenge) {
            this.atMs = atMs;
            this.challenge = challenge;
        }
    }

    private final SecureRandom random;
    private final boolean archive;
    private final LinkedHashMap<Long, SessionChallenge.Pending> challenges = new LinkedHashMap<>();
    private final AuthKeyTable keys;
    private final int maxPending;
    private final LongSupplier backupWindowMs;
    private final ArrayDeque<BackupRequest> backupRequests = new ArrayDeque<>();
    private long backupOverflowUntilMs = Long.MIN_VALUE;
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong pendingDropped = new AtomicLong();
    private final AtomicLong backupAmbiguous = new AtomicLong();
    private boolean warnedEmptyTable;

    /**
     * The consensus module's authenticator: client sessions take the {@code OE-AUTH2} challenge, backup-style
     * requests the {@code OE-BKUP2} challenge.
     *
     * @param backupWindowMs how long a backup-style request is remembered, and how long a challenge may stay
     *                       unanswered; must be at least the consensus module's session timeout (a supplier, so it
     *                       can read the context once it is concluded; see {@link #backupWindowMsFor})
     */
    public static ClusterAuthenticator forSessions(final AuthKeyTable keys, final int maxPending,
                                                   final LongSupplier backupWindowMs) {
        return new ClusterAuthenticator(keys, maxPending, backupWindowMs, false);
    }

    /** An archive's authenticator: every session takes the {@code OE-ARCH2} challenge; -1 has no special meaning. */
    public static ClusterAuthenticator forArchive(final AuthKeyTable keys) {
        return new ClusterAuthenticator(keys, DEFAULT_MAX_PENDING, () -> DEFAULT_BACKUP_REQUEST_WINDOW_MS, true);
    }

    private ClusterAuthenticator(final AuthKeyTable keys, final int maxPending, final LongSupplier backupWindowMs,
                                 final boolean archive) {
        if (keys == null) {
            throw new IllegalArgumentException("a key table is required (an empty one rejects everyone)");
        }
        if (maxPending < 1) {
            throw new IllegalArgumentException("maxPending must be positive, got " + maxPending);
        }
        if (backupWindowMs == null) {
            throw new IllegalArgumentException("a backup request window is required");
        }
        this.archive = archive;
        this.random = new SecureRandom();
        this.keys = keys;
        this.maxPending = maxPending;
        this.backupWindowMs = backupWindowMs;
    }

    /** The window for a consensus module whose session timeout is {@code sessionTimeoutNs}: timeout + 1 s. */
    public static long backupWindowMsFor(final long sessionTimeoutNs) {
        return java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(sessionTimeoutNs) + 1_000;
    }

    private boolean isBackup(final long sessionId) {
        return !archive && sessionId == BACKUP_SESSION_ID;
    }

    @Override
    public void onConnectRequest(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        if (isBackup(sessionId)) {
            final SessionChallenge.Pending entry = SessionChallenge.begin(keys, sessionId, encodedCredentials, nowMs,
                    random, SessionChallenge.Domain.BACKUP);
            if (entry == null) {
                warnIfEmpty();
            }
            expireBackupRequests(nowMs);
            if (backupRequests.size() >= MAX_BACKUP_REQUESTS) {
                backupOverflowUntilMs = nowMs + backupWindowMs.getAsLong();
            } else {
                backupRequests.addLast(new BackupRequest(nowMs, entry));
            }
            return;
        }
        challenges.remove(sessionId);
        final SessionChallenge.Pending entry = SessionChallenge.begin(keys, sessionId, encodedCredentials, nowMs,
                random, archive ? SessionChallenge.Domain.ARCHIVE : SessionChallenge.Domain.SESSION);
        if (entry != null) {
            if (challenges.size() >= maxPending) {
                challenges.pollFirstEntry();
                pendingDropped.incrementAndGet();
            }
            challenges.put(sessionId, entry);
        } else {
            warnIfEmpty();
        }
    }

    private void warnIfEmpty() {
        if (keys.size() == 0 && !warnedEmptyTable) {
            warnedEmptyTable = true;
            final AuthPolicy p = keys.policy();
            System.err.println("AUTH: the " + p.engine() + " key table is EMPTY (" + p.keysEnv()
                    + " not set); every session is rejected until it is configured");
        }
    }

    private void expireBackupRequests(final long nowMs) {
        final long window = backupWindowMs.getAsLong();
        while (!backupRequests.isEmpty() && nowMs - backupRequests.peekFirst().atMs > window) {
            backupRequests.pollFirst();
        }
    }

    /** The one backup request inside the window, or null when there is none, more than one, or an overflow. */
    private BackupRequest soleBackupRequest(final long nowMs) {
        expireBackupRequests(nowMs);
        return backupRequests.size() == 1 && nowMs > backupOverflowUntilMs ? backupRequests.peekFirst() : null;
    }

    @Override
    public void onChallengeResponse(final long sessionId, final byte[] encodedCredentials, final long nowMs) {
        if (isBackup(sessionId)) {
            final BackupRequest only = soleBackupRequest(nowMs);
            if (only != null && only.challenge != null && only.challenge.sent && !only.challenge.answered()) {
                only.challenge.answer(encodedCredentials);
            }
            return;
        }
        final SessionChallenge.Pending entry = challenges.get(sessionId);
        if (entry != null) {
            entry.answer(encodedCredentials);
            if (!entry.verified) {
                challenges.remove(sessionId);
            }
        }
    }

    @Override
    public void onConnectedSession(final SessionProxy sessionProxy, final long nowMs) {
        if (isBackup(sessionProxy.sessionId())) {
            final BackupRequest only = soleBackupRequest(nowMs);
            if (only != null && only.challenge != null && !only.challenge.sent && !only.used) {
                only.challenge.sent = sessionProxy.challenge(only.challenge.challenge);
                return; // not sent: retried next cycle with the same rule
            }
            rejectBackup(sessionProxy, nowMs);
            return;
        }
        advance(sessionProxy, nowMs, false);
    }

    @Override
    public void onChallengedSession(final SessionProxy sessionProxy, final long nowMs) {
        if (isBackup(sessionProxy.sessionId())) {
            onChallengedBackupSession(sessionProxy, nowMs);
            return;
        }
        advance(sessionProxy, nowMs, true);
    }

    /** Authenticate a -1 session only for the sole request in the window, answered once with the right proof. */
    private void onChallengedBackupSession(final SessionProxy sessionProxy, final long nowMs) {
        final BackupRequest only = soleBackupRequest(nowMs);
        if (only != null && only.challenge != null && only.challenge.sent && !only.used) {
            if (only.challenge.verified) {
                if (sessionProxy.authenticate(only.challenge.principal)) {
                    only.used = true; // stays in the window: a later -1 session in it is ambiguous
                    accepted.incrementAndGet();
                }
                return; // not yet: retried next cycle with the same rule
            }
            if (!only.challenge.answered()) {
                return; // the answer is not here yet; Aeron times the session out if it never comes
            }
        }
        rejectBackup(sessionProxy, nowMs);
    }

    private void rejectBackup(final SessionProxy sessionProxy, final long nowMs) {
        if (backupRequests.size() > 1 || nowMs <= backupOverflowUntilMs) {
            backupAmbiguous.incrementAndGet();
        }
        rejected.incrementAndGet();
        sessionProxy.reject();
    }

    private void advance(SessionProxy proxy, long nowMs, boolean challenged) {
        final long id = proxy.sessionId();
        final SessionChallenge.Pending entry = challenges.get(id);
        if (entry == null || nowMs - entry.started > backupWindowMs.getAsLong() ||
                nowMs < entry.started || entry.sent != challenged) {
            challenges.remove(id);
            rejected.incrementAndGet();
            proxy.reject();
        } else if (!entry.sent) {
            entry.sent = proxy.challenge(entry.challenge);
        } else if (entry.verified && proxy.authenticate(entry.principal)) {
            challenges.remove(id);
            accepted.incrementAndGet();
        }
    }

    public AuthKeyTable keys() {
        return keys;
    }

    public long acceptedCount() {
        return accepted.get();
    }

    public long rejectedCount() {
        return rejected.get();
    }

    /** Pending entries dropped by the cap (each such session is rejected when it connects). */
    public long pendingDroppedCount() {
        return pendingDropped.get();
    }

    /** Backup-style sessions rejected because their request could not be told apart from another one. */
    public long backupAmbiguousCount() {
        return backupAmbiguous.get();
    }

    /** Current pending client-session challenges; for tests. */
    public int pendingCount() {
        return challenges.size();
    }

    /** Backup-style requests inside the window; for tests. */
    public int backupRequestCount() {
        return backupRequests.size();
    }
}
