// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import io.aeron.Aeron;
import io.aeron.security.Authenticator;
import io.aeron.security.SessionProxy;

import java.lang.reflect.Field;
import java.security.SecureRandom;
import java.util.LinkedHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * The consensus module's and the archive's authenticator, one copy for both engines. Every session proves a key of
 * the node-local {@link AuthKeyTable} through an HMAC challenge ({@link SessionChallenge}) and receives that key's
 * {@link ClusterPrincipal}, which Aeron appends to the SessionOpen log event so every member derives the same session
 * authority. Node-local input, replicated output. Use {@link #forSessions} on the consensus module and
 * {@link #forArchive} on an archive. No credential is ever accepted without a challenge round. An empty key table
 * rejects everyone, loudly, instead of degrading to an unauthenticated mode.
 *
 * <p><b>Client and archive sessions</b> have unique ids, one pending challenge each. A pending login ends in one of
 * these ways and no other: the right proof (authenticated); {@link #WRONG_PROOF_GRACE_MS} after its first wrong proof
 * without the right one (rejected, so a client with a wrong secret is told so before its own connect timeout); the
 * window since its connect request (rejected, whatever arrived meanwhile); or the cap below. A session id is no
 * secret, so a wrong proof may come from another process: it is counted, never ends the login by itself, and more of
 * them neither shorten nor extend it. An empty answer is what a client sends to a challenge that is not its own; it is
 * treated the same and counted apart. A repeated connect request for an id replaces its challenge. The pending map
 * holds {@code maxPending} logins; past that the oldest is dropped (counted) and its session rejected. An entry whose
 * window passed is removed first.</p>
 *
 * <p><b>Backup-style requests.</b> Aeron 1.54 gives every BackupQuery, HeartbeatRequest and StandbySnapshot session
 * the id {@link Aeron#NULL_VALUE}, and hands a ChallengeResponse to the first challenged one of them. They take the
 * {@code OE-BKUP2} challenge one at a time:</p>
 * <ul>
 *   <li>one session at a time has the turn: only it is challenged, and only it can be authenticated. The session is
 *       told apart by Aeron's own session object behind the {@link SessionProxy}, not by its id, so a principal always
 *       goes to the session that was sent the proven challenge;</li>
 *   <li>any other session waits, unanswered; Aeron ends it at its session timeout. Nothing is stored for it;</li>
 *   <li>a turn ends when its session proves its key (authenticated), {@link #BACKUP_WRONG_PROOF_GRACE_MS} after a
 *       wrong proof without the right one, or at the window (both rejected). When another session waits it also ends
 *       once {@link #BACKUP_ANSWER_MS} passed without an answer to its first challenge or to one sent after an answer,
 *       or, with the key proven, without Aeron cycling the session, whose response channel is then gone (counted; the
 *       session is rejected if it is seen again);</li>
 *   <li>a request does not say which session it became, so the turn's session is asked for each key named by a request
 *       inside the window, REPLICA keys first. A client answers every challenge, with an empty answer when the key is
 *       not its own, so the next key is asked for when an answer arrives, or after {@link #BACKUP_ANSWER_MS} without
 *       one. At most one hello per configured key is remembered. With none, the session is rejected;</li>
 *   <li>Aeron sends its response under the id of the session's last answer, and a client accepts only the response to
 *       its own last answer. After the right proof the session is therefore authenticated once its answers to the
 *       challenges sent later arrived, or {@link #BACKUP_LAST_ANSWER_MS} after the proof.</li>
 * </ul>
 *
 * <p>All times are measured on the process's monotonic clock. Aeron passes the wall clock, which an operator or NTP may
 * set back or forward while a login is pending; it is not read.</p>
 *
 * <p>Runs on the consensus module or archive agent thread; the counters may be read from any thread.</p>
 */
public final class ClusterAuthenticator implements Authenticator {

    /** Pending (challenged, not yet authenticated) client sessions kept at most. */
    public static final int DEFAULT_MAX_PENDING = 1024;
    /**
     * How long a session or archive login stays open after its first wrong proof. Shorter than the 5 s connect timeout
     * of Aeron's clients, so a client with a wrong secret still receives the rejection.
     */
    public static final long WRONG_PROOF_GRACE_MS = 3_000;
    /** The same for a backup-style request; shorter than the replica's 2 s response timeout. */
    public static final long BACKUP_WRONG_PROOF_GRACE_MS = 1_000;
    /**
     * How long an answer of a backup-style session may take before it is asked for the next key without one, or loses
     * its turn to a waiting session. Above a slow round trip or a pause of the member; three silent sessions in a row
     * fit the replica's 2 s response timeout.
     */
    public static final long BACKUP_ANSWER_MS = 500;
    /**
     * How long a proven backup-style session waits for its answers to the challenges sent after the proven one. Longer
     * than {@link #BACKUP_ANSWER_MS}, the distance of two challenges sent without an answer between them.
     */
    public static final long BACKUP_LAST_ANSWER_MS = 750;
    /** Aeron's default consensus-module session timeout (10 s) plus a 1 s margin. */
    public static final long DEFAULT_BACKUP_REQUEST_WINDOW_MS = 11_000;
    /** The id Aeron gives every backup-style session. */
    public static final long BACKUP_SESSION_ID = Aeron.NULL_VALUE;

    /** A hello of a configured key, presented by a backup-style request. */
    private static final class BackupHello {
        final byte[] hello;
        final AuthKeyTable.Key key;
        long seenMs;

        BackupHello(final byte[] hello, final AuthKeyTable.Key key) {
            this.hello = hello.clone();
            this.key = key;
        }
    }

    /** The one backup-style session being asked. */
    private static final class BackupTurn {
        final Object session;
        final long startedMs;
        /** Challenge per key asked for, in the order sent; the last one may still be unsent. */
        final LinkedHashMap<AuthKeyTable.Key, SessionChallenge.Pending> asked = new LinkedHashMap<>();
        SessionChallenge.Pending last;
        long lastSentMs;
        /** An answer arrived since the last challenge was sent. */
        boolean answered;
        /** Every remembered hello was asked for; cleared when a new one is remembered. */
        boolean askedAll;
        /** Since when the session owes an answer. A challenge sent without an answer before it does not renew this. */
        long owesSinceMs;
        SessionChallenge.Pending proven;
        long provenMs;
        /** Answers still to come to challenges sent after the proven one. */
        int answersBehind;
        /** When Aeron last handed the session over; it does so every cycle while the response channel is connected. */
        long seenMs;
        boolean wrongSeen;
        long firstWrongMs;

        BackupTurn(final Object session, final long startedMs) {
            this.session = session;
            this.startedMs = startedMs;
            this.owesSinceMs = startedMs;
            this.seenMs = startedMs;
        }
    }

    private final SecureRandom random;
    private final boolean archive;
    private final LinkedHashMap<Long, SessionChallenge.Pending> challenges = new LinkedHashMap<>();
    private final AuthKeyTable keys;
    private final int maxPending;
    private final LongSupplier backupWindowMs;
    private final Function<SessionProxy, Object> sessionOf;
    /** Monotonic milliseconds; only differences mean something. */
    private final LongSupplier clockMs;
    /** One entry per configured key at most. */
    private final LinkedHashMap<AuthKeyTable.Key, BackupHello> backupHellos = new LinkedHashMap<>();
    private BackupTurn turn;
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong pendingDropped = new AtomicLong();
    private final AtomicLong wrongProofs = new AtomicLong();
    private final AtomicLong emptyAnswers = new AtomicLong();
    private final AtomicLong backupTurnsLost = new AtomicLong();
    private boolean warnedEmptyTable;

    /**
     * The consensus module's authenticator: client sessions take the {@code OE-AUTH2} challenge, backup-style
     * requests the {@code OE-BKUP2} challenge.
     *
     * @param backupWindowMs how long a login may stay pending, and how long a backup-style request's hello is
     *                       remembered; must be at least the consensus module's session timeout (a supplier, so it
     *                       can read the context once it is concluded; see {@link #backupWindowMsFor})
     * @throws IllegalStateException when the Aeron on the classpath does not have the session proxy this class reads
     */
    public static ClusterAuthenticator forSessions(final AuthKeyTable keys, final int maxPending,
                                                   final LongSupplier backupWindowMs) {
        return forSessions(keys, maxPending, backupWindowMs, aeronSessionOf(), ClusterAuthenticator::monotonicMs);
    }

    /**
     * As above with the session behind a proxy told by {@code sessionOf} (null rejects a backup session) and time by
     * {@code clockMs}; for tests.
     */
    static ClusterAuthenticator forSessions(final AuthKeyTable keys, final int maxPending,
                                            final LongSupplier backupWindowMs,
                                            final Function<SessionProxy, Object> sessionOf,
                                            final LongSupplier clockMs) {
        return new ClusterAuthenticator(keys, maxPending, backupWindowMs, false, sessionOf, clockMs);
    }

    /** An archive's authenticator: every session takes the {@code OE-ARCH2} challenge; -1 has no special meaning. */
    public static ClusterAuthenticator forArchive(final AuthKeyTable keys) {
        return forArchive(keys, ClusterAuthenticator::monotonicMs);
    }

    /** As above with time told by {@code clockMs}; for tests. */
    static ClusterAuthenticator forArchive(final AuthKeyTable keys, final LongSupplier clockMs) {
        return new ClusterAuthenticator(keys, DEFAULT_MAX_PENDING, () -> DEFAULT_BACKUP_REQUEST_WINDOW_MS, true,
                proxy -> null, clockMs);
    }

    private static long monotonicMs() {
        return System.nanoTime() / 1_000_000;
    }

    private ClusterAuthenticator(final AuthKeyTable keys, final int maxPending, final LongSupplier backupWindowMs,
                                 final boolean archive, final Function<SessionProxy, Object> sessionOf,
                                 final LongSupplier clockMs) {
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
        this.sessionOf = sessionOf;
        this.clockMs = clockMs;
    }

    /**
     * Reads the session a consensus-module {@link SessionProxy} stands for. Aeron reuses one proxy for every session
     * and gives all backup-style sessions one id, so its private field is the only thing that tells them apart. A
     * different Aeron class shape fails here, at boot; a proxy of another class yields null (rejected).
     */
    static Function<SessionProxy, Object> aeronSessionOf() {
        final Class<?> type;
        final Field field;
        try {
            type = Class.forName("io.aeron.cluster.ClusterSessionProxy");
            field = type.getDeclaredField("clusterSession");
            field.setAccessible(true);
        } catch (final ReflectiveOperationException | RuntimeException changed) {
            throw new IllegalStateException("this Aeron version's consensus module session proxy is not the one"
                    + " cluster-kit was built for; backup queries cannot be authenticated", changed);
        }
        return proxy -> {
            if (!type.isInstance(proxy)) {
                return null;
            }
            try {
                return field.get(proxy);
            } catch (final IllegalAccessException e) {
                throw new IllegalStateException(e);
            }
        };
    }

    /** The window for a consensus module whose session timeout is {@code sessionTimeoutNs}: timeout + 1 s. */
    public static long backupWindowMsFor(final long sessionTimeoutNs) {
        return java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(sessionTimeoutNs) + 1_000;
    }

    private boolean isBackup(final long sessionId) {
        return !archive && sessionId == BACKUP_SESSION_ID;
    }

    @Override
    public void onConnectRequest(final long sessionId, final byte[] encodedCredentials, final long wallClockMs) {
        final long nowMs = clockMs.getAsLong();
        if (isBackup(sessionId)) {
            onBackupHello(encodedCredentials, nowMs);
            return;
        }
        challenges.remove(sessionId);
        final SessionChallenge.Pending entry = SessionChallenge.begin(keys, sessionId, encodedCredentials, nowMs,
                random, archive ? SessionChallenge.Domain.ARCHIVE : SessionChallenge.Domain.SESSION);
        if (entry != null) {
            while (!challenges.isEmpty() && expired(challenges.firstEntry().getValue().started, nowMs)) {
                challenges.pollFirstEntry(); // it can only be rejected any more, with or without its entry
            }
            if (challenges.size() >= maxPending) {
                challenges.pollFirstEntry();
                pendingDropped.incrementAndGet();
            }
            challenges.put(sessionId, entry);
        } else {
            warnIfEmpty();
        }
    }

    private void onBackupHello(final byte[] hello, final long nowMs) {
        final AuthKeyTable.Key key = SessionChallenge.keyOf(keys, hello);
        if (key == null) {
            warnIfEmpty();
            return;
        }
        BackupHello known = backupHellos.get(key);
        if (known == null) {
            known = new BackupHello(hello, key);
            backupHellos.put(key, known);
            if (turn != null) {
                turn.askedAll = false;
            }
        }
        known.seenMs = nowMs;
    }

    private void warnIfEmpty() {
        if (keys.size() == 0 && !warnedEmptyTable) {
            warnedEmptyTable = true;
            final AuthPolicy p = keys.policy();
            System.err.println("AUTH: the " + p.engine() + " key table is EMPTY (" + p.keysEnv()
                    + " not set); every session is rejected until it is configured");
        }
    }

    @Override
    public void onChallengeResponse(final long sessionId, final byte[] encodedCredentials, final long wallClockMs) {
        final long nowMs = clockMs.getAsLong();
        if (isBackup(sessionId)) {
            onBackupAnswer(encodedCredentials, nowMs);
            return;
        }
        final SessionChallenge.Pending entry = challenges.get(sessionId);
        if (entry != null && !entry.verified && !entry.answer(encodedCredentials, nowMs)) {
            countUnproven(encodedCredentials);
        }
    }

    private void countUnproven(final byte[] answer) {
        (answer == null || answer.length == 0 ? emptyAnswers : wrongProofs).incrementAndGet();
    }

    /** An answer names no session; the challenge it proves does. */
    private void onBackupAnswer(final byte[] answer, final long nowMs) {
        if (turn != null) {
            if (turn.proven != null) {
                turn.answersBehind--;
                return;
            }
            for (final SessionChallenge.Pending asked : turn.asked.values()) {
                if (turn.proven != null) {
                    turn.answersBehind += asked.sent ? 1 : 0;
                } else if (asked.answer(answer, nowMs)) {
                    turn.proven = asked;
                    turn.provenMs = nowMs;
                }
            }
            if (turn.proven != null) {
                return;
            }
            turn.answered = true;
            if (!turn.wrongSeen) {
                turn.wrongSeen = true;
                turn.firstWrongMs = nowMs;
            }
        }
        countUnproven(answer);
    }

    @Override
    public void onConnectedSession(final SessionProxy sessionProxy, final long wallClockMs) {
        if (isBackup(sessionProxy.sessionId())) {
            onConnectedBackupSession(sessionProxy, clockMs.getAsLong());
            return;
        }
        advance(sessionProxy, clockMs.getAsLong(), false);
    }

    @Override
    public void onChallengedSession(final SessionProxy sessionProxy, final long wallClockMs) {
        if (isBackup(sessionProxy.sessionId())) {
            onChallengedBackupSession(sessionProxy, clockMs.getAsLong());
            return;
        }
        advance(sessionProxy, clockMs.getAsLong(), true);
    }

    private void onConnectedBackupSession(final SessionProxy sessionProxy, final long nowMs) {
        final Object session = sessionOf.apply(sessionProxy);
        if (session == null) {
            reject(sessionProxy);
            return;
        }
        if (turn != null && turn.session != session) {
            if (!turnMayPass(nowMs)) {
                return; // waits: called again every cycle until Aeron times the session out
            }
            backupTurnsLost.incrementAndGet();
            turn = null;
        }
        if (turn == null) {
            turn = new BackupTurn(session, nowMs);
        }
        turn.seenMs = nowMs;
        if (!ask(sessionProxy, nowMs)) {
            endTurn(sessionProxy);
        }
    }

    private void onChallengedBackupSession(final SessionProxy sessionProxy, final long nowMs) {
        final Object session = sessionOf.apply(sessionProxy);
        if (session == null || turn == null || turn.session != session) {
            reject(sessionProxy); // it lost its turn
            return;
        }
        turn.seenMs = nowMs;
        if (expired(turn.startedMs, nowMs)) {
            endTurn(sessionProxy);
        } else if (turn.proven != null) {
            if ((turn.answersBehind <= 0 || nowMs - turn.provenMs >= BACKUP_LAST_ANSWER_MS)
                    && sessionProxy.authenticate(turn.proven.principal)) {
                turn = null;
                accepted.incrementAndGet();
            } // not yet: retried next cycle
        } else if ((!turn.last.sent || turn.answered || nowMs - turn.lastSentMs >= BACKUP_ANSWER_MS)
                && !ask(sessionProxy, nowMs) && turn.wrongSeen
                && nowMs - Math.max(turn.firstWrongMs, turn.lastSentMs) >= BACKUP_WRONG_PROOF_GRACE_MS) {
            endTurn(sessionProxy);
        }
    }

    /** Whether a waiting session may take the turn from the one that has it. */
    private boolean turnMayPass(final long nowMs) {
        return expired(turn.startedMs, nowMs) || nowMs - (turn.proven == null ? turn.owesSinceMs
                : Math.max(turn.provenMs, turn.seenMs)) >= BACKUP_ANSWER_MS;
    }

    /** Sends the turn's session the challenge of the next key, or false when there is none left to ask for. */
    private boolean ask(final SessionProxy sessionProxy, final long nowMs) {
        if (turn.last == null || turn.last.sent) {
            final BackupHello next = turn.askedAll ? null : nextHello(nowMs);
            if (next == null) {
                turn.askedAll = true;
                return false;
            }
            turn.last = SessionChallenge.begin(keys, BACKUP_SESSION_ID, next.hello, nowMs, random,
                    SessionChallenge.Domain.BACKUP);
            turn.asked.put(next.key, turn.last);
        }
        turn.last.sent = sessionProxy.challenge(turn.last.challenge); // not sent: the same one next cycle
        if (turn.last.sent) {
            turn.lastSentMs = nowMs;
            if (turn.answered || turn.asked.size() == 1) {
                turn.owesSinceMs = nowMs;
            }
            turn.answered = false;
        }
        return true;
    }

    /** The next key the turn's session was not asked for: REPLICA keys first, then in order of arrival. */
    private BackupHello nextHello(final long nowMs) {
        backupHellos.values().removeIf(h -> expired(h.seenMs, nowMs));
        BackupHello next = null;
        for (final BackupHello h : backupHellos.values()) {
            if (!turn.asked.containsKey(h.key)) {
                if (h.key.principal().sessionClass() == ClusterSessionClass.REPLICA) {
                    return h;
                }
                next = next == null ? h : next;
            }
        }
        return next;
    }

    private void endTurn(final SessionProxy sessionProxy) {
        turn = null;
        reject(sessionProxy);
    }

    private void reject(final SessionProxy sessionProxy) {
        rejected.incrementAndGet();
        sessionProxy.reject();
    }

    /** The window since {@code sinceMs} has passed. */
    private boolean expired(final long sinceMs, final long nowMs) {
        return nowMs - sinceMs > backupWindowMs.getAsLong();
    }

    private void advance(SessionProxy proxy, long nowMs, boolean challenged) {
        final long id = proxy.sessionId();
        final SessionChallenge.Pending entry = challenges.get(id);
        if (entry == null || expired(entry.started, nowMs) || entry.sent != challenged ||
                entry.wrongFor(WRONG_PROOF_GRACE_MS, nowMs)) {
            challenges.remove(id);
            reject(proxy);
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

    /**
     * Answers with a proof that is not the right one: a client with a wrong secret, an answer that came after its
     * challenge was over, or another process. Empty answers are not in it ({@link #emptyAnswerCount}).
     */
    public long wrongProofCount() {
        return wrongProofs.get();
    }

    /**
     * Answers without a proof. A replica sends one for each key it is asked for that is not its own, so some are normal
     * where replicas with different keys query the same member.
     */
    public long emptyAnswerCount() {
        return emptyAnswers.get();
    }

    /** Backup-style sessions that lost their turn to a waiting one before they proved a key. */
    public long backupTurnsLostCount() {
        return backupTurnsLost.get();
    }

    /** Current pending client-session challenges; for tests. */
    public int pendingCount() {
        return challenges.size();
    }

    /** Keys named by backup-style requests that are remembered; for tests. */
    int backupHelloCount() {
        return backupHellos.size();
    }
}
