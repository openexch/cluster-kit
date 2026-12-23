// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Deep verdicts for the life of the process: {@code VERIFIED} or {@code CORRUPT(reason)} for one
 * immutable recording. Never persisted (a verdict file beside the archive would be a second registry). The only
 * object the shadow package shares between threads: thread-safe, values immutable.
 *
 * <p>Key: the contract's {@code (recordingId, startPosition, stopPosition)} plus the archive id and the header CRC.
 * The archive id keeps a remote catalog's recording 5 (discovery) from answering for the local recording 5 when one
 * process shares this cache; the header CRC makes a recording id reused after an archive wipe a different key. A
 * stopped recording cannot change, so the key changes only when the recording does (C4).</p>
 *
 * <p>Two threads verify the copies of a puller: the puller and the housekeeping scan. The puller gives a copy up only
 * through {@link #abandon}, which is atomic with {@link #put}: a copy VERIFIED first is not given up any more, a copy
 * given up first is never VERIFIED afterwards. So whatever a scan showed VERIFIED (a witness, a margin, a pinned
 * restore base) is not purged as an unfinished pull.</p>
 */
public final class ShadowVerdicts {

    public record Key(long archiveId, long recordingId, long startPosition, long stopPosition, int headerCrc32c) {
    }

    public enum Kind { VERIFIED, CORRUPT }

    public record Verdict(Kind kind, String reason) {
        public static final Verdict VERIFIED = new Verdict(Kind.VERIFIED, null);

        public static Verdict corrupt(final String reason) {
            return new Verdict(Kind.CORRUPT, reason);
        }
    }

    private record Recording(long archiveId, long recordingId) {
    }

    private final Map<Key, Verdict> verdicts = new ConcurrentHashMap<>();
    /** Copies their puller gave up; written under this object's monitor. */
    private final Set<Recording> abandoned = ConcurrentHashMap.newKeySet();
    private final Set<Long> startupPassDone = ConcurrentHashMap.newKeySet();

    public Verdict get(final Key key) {
        return verdicts.get(key);
    }

    /**
     * Stores a verdict. CORRUPT is final for its key: a later VERIFIED for the same key (a re-read that happened to
     * pass) never replaces it. VERIFIED is not stored for a copy its puller gave up ({@link #abandon}).
     *
     * @return the verdict stored afterwards; null when there is none (an abandoned copy)
     */
    public synchronized Verdict put(final Key key, final Verdict verdict) {
        if (verdict.kind() == Kind.VERIFIED && abandoned(key.archiveId(), key.recordingId())) {
            return verdicts.get(key);
        }
        return verdicts.merge(key, verdict, (old, fresh) -> old.kind() == Kind.CORRUPT ? old : fresh);
    }

    /**
     * The puller gives a copy up, before it purges it.
     *
     * @return false when the copy is VERIFIED already: a scan may count on it, so it has to stay
     */
    synchronized boolean abandon(final long archiveId, final long recordingId) {
        for (final Map.Entry<Key, Verdict> e : verdicts.entrySet()) {
            if (e.getValue().kind() == Kind.VERIFIED && e.getKey().archiveId() == archiveId
                    && e.getKey().recordingId() == recordingId) {
                return false;
            }
        }
        abandoned.add(new Recording(archiveId, recordingId));
        return true;
    }

    boolean abandoned(final long archiveId, final long recordingId) {
        return abandoned.contains(new Recording(archiveId, recordingId));
    }

    /** Nobody purges this copy any more (its puller closed), or a new recording has its id: it can be verified. */
    synchronized void release(final long archiveId, final long recordingId) {
        abandoned.remove(new Recording(archiveId, recordingId));
    }

    /** Whether {@code verifyAllComplete} finished without a SCAN_ERROR for this archive in this process. */
    public boolean startupPassDone(final long archiveId) {
        return startupPassDone.contains(archiveId);
    }

    void markStartupPassDone(final long archiveId) {
        startupPassDone.add(archiveId);
    }

    public int size() {
        return verdicts.size();
    }
}
