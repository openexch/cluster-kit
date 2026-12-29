// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import io.aeron.ChannelUri;
import io.aeron.CommonContext;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterMember;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.ElectionState;
import io.aeron.cluster.codecs.CommitPositionDecoder;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.NewLeadershipTermDecoder;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.Header;
import io.aeron.security.CredentialsSupplier;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;

import java.io.File;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * A bounded, loud exit for a member that can never catch up: its log ends below the leader's log start.
 *
 * <p>Why: a member that was down while the others purged their logs past its position restarts, finds the leader,
 * and asks for a catch-up replay from its own position. The leader's archive refuses every such replay (the
 * requested start is below the recording's start position), the member times out waiting to join the catch-up log,
 * starts a new election and asks again, for ever. It is in a leader-known state most of the time, so neither the
 * {@link QuorumWatchdog} nor the {@link RejoinWatchdog} ever trips: the member sits not ready and says nothing but a
 * timeout warning. Only a reseed helps it, and nobody is told.</p>
 *
 * <p>That is the path with one leadership term in the log. With several, Aeron 1.54.3 first lets the member replicate
 * the leader's log up to the next term's start ({@code Election.onNewLeadershipTerm}). The replica starts where the
 * leader's log starts; it does not reach back to this member's state, and from then on every message of the leader
 * makes the member truncate it to 0, which its archive refuses. The member stays in CANVASS, writes an error for
 * every such message and never enters a catch-up state.</p>
 *
 * <p>Two signs ask for the positions. (1) A catch-up attempt is the election entering FOLLOWER_CATCHUP_INIT or
 * FOLLOWER_CATCHUP_AWAIT. An attempt that ends in a new election or in a no-leader state, without ever reaching
 * FOLLOWER_CATCHUP, failed; {@link EngineLifecycle#CATCHUP_REFUSALS_ENV} failed attempts in a row, or attempts that
 * have been failing for {@link EngineLifecycle#CATCHUP_REFUSAL_WAIT_ENV}, are the first sign. (2) The second is an
 * election that has not been joined for that same wait, whatever states it went through. Neither ends a member.</p>
 *
 * <p>The verdict is the positions' alone: the leader's log start is above what this member can continue from
 * ({@link LogExtent#reach}) in {@link EngineLifecycle#CATCHUP_REFUSALS_ENV} readings in a row (never fewer than
 * {@value #MIN_READINGS}), {@value #CONFIRM_INTERVAL_MS} ms apart, all with the same reach and from the same leader in
 * the same leadership term. Another leader starts the count again: its log may begin earlier.</p>
 *
 * <p>The positions: this member's reach from its own archive and recording log, and the leader's log start position
 * from the leader's archive, presenting the member's peer credential the host passed to
 * {@link EngineLifecycle#watchQuorum} (the leader and its log recording are named by the leader's own
 * NewLeadershipTerm message on the consensus stream). When the reach is below the leader's log start the watchdog logs
 * one {@code CRITICAL} line that names the member and both positions and says that it needs repair, and records
 * {@link EngineLifecycle#fatal} with {@link EngineLifecycle#EXIT_CONFIG}: a restart would end the same way, so no
 * supervisor repeats it, and what it reads as the member's last error is this line.</p>
 *
 * <p>When the positions say otherwise, or the leader's log start cannot be read, the watchdog does not exit: it
 * logs what it found and checks again after the same number of further failures (or the same wait). A catch-up that is
 * joined (FOLLOWER_CATCHUP and later, or CLOSED) clears the count and the wait. INIT before the first election (the
 * service still loads its snapshot) starts no wait.</p>
 *
 * <p>When the archive's loss flag ({@link ArchiveLossAck}) is pending, log is missing on this member and a restart
 * cannot help, only a reseed does: the line carries the flag's text and the exit is
 * {@link EngineLifecycle#EXIT_CONFIG}, with reason {@code HOST_RESTART_CUT_BELOW_LEADER_LOG_START} when the flag names
 * a cut of the log after a host restart, else {@code FLAGGED_LOSS_BELOW_LEADER_LOG_START}.</p>
 *
 * <p>The poller reads the election counters under the poll lock and stops before the components close
 * ({@link EngineLifecycle#awaitStop}). The position check runs outside the lock, on archive clients of its own that
 * share one Aeron client on the consensus module's driver directory (embedded or external driver alike); it is
 * opened at the first failed attempt or the end of the first wait, so a member that joins in time opens nothing, and it
 * is closed when the member has joined: nobody polls its reader of the consensus stream after that, and an unread one
 * holds back what the other members send.</p>
 */
public final class CatchupWatchdog {
    static final long POLL_INTERVAL_MS = 50;
    /** Between two readings, and between opening the probe for the wait and the first of them. */
    static final long CONFIRM_INTERVAL_MS = 1_000;
    private static final long CONFIRM_INTERVAL_NS = TimeUnit.MILLISECONDS.toNanos(CONFIRM_INTERVAL_MS);
    static final long MIN_READINGS = 2;
    /** The reason in the CRITICAL line and the exit when no loss is flagged. */
    public static final String NEEDS_REPAIR = "NEEDS_REPAIR_BELOW_LEADER_LOG_START";

    /** What the position check found; {@code unknown} names the reason when a position could not be read. */
    record Diagnosis(long ownPosition, int leaderMemberId, long leadershipTermId, long leaderLogStart, String unknown) {
        static Diagnosis unknown(final String why) {
            return new Diagnosis(-1, -1, -1, -1, why);
        }

        /** The same finding: this member did not move, and the same leader in the same term says it. */
        boolean repeats(final Diagnosis earlier) {
            return earlier != null && earlier.ownPosition == ownPosition && earlier.leaderMemberId == leaderMemberId
                    && earlier.leadershipTermId == leadershipTermId;
        }

        boolean belowLeaderLogStart() {
            return unknown == null && ownPosition >= 0 && leaderLogStart > ownPosition;
        }
    }

    /** The reads behind the watchdog; the production one is {@link ArchiveProbe}. */
    interface Probe extends AutoCloseable {
        /** An attempt failed, or the wait passed: start whatever {@link #diagnose} needs; again, it does nothing. */
        void onRefusal();

        /** Called on every poll once started. */
        void poll();

        Diagnosis diagnose();

        /** The member has joined, on every poll while that is so: end what {@link #onRefusal} started; it may start again. */
        void onJoined();

        @Override
        void close();
    }

    private final EngineLifecycle lifecycle;
    private final int memberId;
    private final LongSupplier electionState;
    private final LongSupplier elections;
    private final long refusalLimit;
    private final long waitMs;
    private final long waitNs;
    private final Probe probe;
    /** The archive's loss flag after a host-restart cut, or null (no archive directory given). */
    private final Supplier<ArchiveLossAck.Status> lossFlag;
    private volatile boolean tripped;
    private volatile boolean stopped;
    private volatile Thread poller;
    private volatile long refusals;
    /** The last observation found the member joined. The polling thread only. */
    private boolean joined;
    private boolean inAttempt;
    private long attemptElection;
    private long firstRefusalNs;
    private long nextCheckAtRefusals;
    private long nextCheckAtNs;
    /** The second sign: the election is open since this time without having been joined. */
    private boolean unjoined;
    private long unjoinedNs;
    private long nextWaitNs;
    /** A sign was seen: the positions are read until they agree or say otherwise. */
    private boolean reading;
    private long nextReadNs;
    private Diagnosis below;
    private int belowReads;
    private String lastFinding;

    CatchupWatchdog(final EngineLifecycle lifecycle, final int memberId, final LongSupplier electionState,
                    final LongSupplier elections, final long refusalLimit, final long waitMs, final Probe probe) {
        this(lifecycle, memberId, electionState, elections, refusalLimit, waitMs, probe, null);
    }

    CatchupWatchdog(final EngineLifecycle lifecycle, final int memberId, final LongSupplier electionState,
                    final LongSupplier elections, final long refusalLimit, final long waitMs, final Probe probe,
                    final Supplier<ArchiveLossAck.Status> lossFlag) {
        if (refusalLimit <= 0 || waitMs <= 0) {
            throw new IllegalArgumentException("catch-up refusal bounds must be positive");
        }
        this.lifecycle = lifecycle;
        this.memberId = memberId;
        this.electionState = electionState;
        this.elections = elections;
        this.refusalLimit = refusalLimit;
        this.waitMs = waitMs;
        this.waitNs = TimeUnit.MILLISECONDS.toNanos(waitMs);
        this.probe = probe;
        this.lossFlag = lossFlag;
    }

    static CatchupWatchdog of(final EngineLifecycle lifecycle, final ConsensusModule.Context context,
                              final long refusalLimit, final long waitMs, final File archiveDir,
                              final CredentialsSupplier peerArchiveCredentials) {
        return new CatchupWatchdog(lifecycle, context.clusterMemberId(),
                QuorumWatchdog.counterValue(context.electionStateCounter(), ElectionState.CLOSED.code()),
                QuorumWatchdog.counterValue(context.electionCounter(), QuorumWatchdog.STATE_UNAVAILABLE),
                refusalLimit, waitMs,
                new ArchiveProbe(context, lifecycle::log, LogExtent.probeTimeoutMs(), peerArchiveCredentials),
                archiveDir == null ? null : () -> ArchiveLossAck.status(archiveDir));
    }

    static boolean isAttempt(final long code) {
        return code == ElectionState.FOLLOWER_CATCHUP_INIT.code() || code == ElectionState.FOLLOWER_CATCHUP_AWAIT.code();
    }

    /** The states that end an attempt without the catch-up log: a new election's opening, or no leader. */
    static boolean isFailedAttemptExit(final long code) {
        return code == ElectionState.INIT.code() || QuorumWatchdog.isNoLeader(code);
    }

    /** The states in which the member follows or leads: the catch-up was joined, or was never needed. */
    static boolean isJoined(final long code) {
        return QuorumWatchdog.isLeaderKnown(code) && !isAttempt(code)
                && code != ElectionState.FOLLOWER_LOG_REPLICATION.code()
                && code != ElectionState.FOLLOWER_REPLAY.code();
    }

    public boolean tripped() {
        return tripped;
    }

    public boolean stopped() {
        return stopped;
    }

    /** Failed catch-up attempts in a row, as counted so far. */
    public long refusals() {
        return refusals;
    }

    boolean pollerAlive() {
        final Thread t = poller;
        return t != null && t.isAlive();
    }

    /** Stop polling for good, under the poll lock, join the poller for at most {@code joinMs}, close the probe. */
    public void stop(final long joinMs) {
        synchronized (this) {
            stopped = true;
        }
        final Thread t = poller;
        if (t != null && t != Thread.currentThread()) {
            t.interrupt();
            try {
                t.join(joinMs);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        probe.close();
    }

    /** One observation; true when this call tripped the watchdog (the lifecycle's fatal fault is recorded). */
    public boolean poll(final long nowNs) {
        joined = false;
        if (!observe(nowNs)) {
            if (joined) {
                probe.onJoined(); // on the thread that also reads, and outside the lock: stop() does not wait for it
            }
            return false;
        }
        final Diagnosis diagnosis;
        try {
            diagnosis = probe.diagnose();
        } catch (final RuntimeException e) {
            return conclude(Diagnosis.unknown(String.valueOf(e)), nowNs);
        }
        return conclude(diagnosis, nowNs);
    }

    /** Count under the lock; true when the positions are due to be read. */
    private synchronized boolean observe(final long nowNs) {
        if (tripped || stopped) {
            return false;
        }
        final long code = electionState.getAsLong();
        final long election = elections.getAsLong();
        final boolean attempt = isAttempt(code);
        if (inAttempt && (election != attemptElection || isFailedAttemptExit(code))) {
            // the attempt ended without the catch-up log: Aeron timed out joining it and opened a new election
            if (refusals == 0) {
                firstRefusalNs = nowNs;
                nextCheckAtRefusals = refusalLimit;
                nextCheckAtNs = nowNs + waitNs;
            }
            refusals++;
            inAttempt = false;
            probe.onRefusal();
        }
        if (isJoined(code)) {
            refusals = 0;
            inAttempt = false;
            joined = true;
            clearWait();
            return false;
        }
        if (attempt && !inAttempt) {
            inAttempt = true;
            attemptElection = election;
        }
        if (!unjoined && (QuorumWatchdog.isNoLeader(code) || QuorumWatchdog.isLeaderKnown(code))) {
            unjoined = true;
            unjoinedNs = nowNs;
            nextWaitNs = nowNs + waitNs;
        }
        if (!reading) {
            if (refusals > 0 && (refusals >= nextCheckAtRefusals || nowNs - nextCheckAtNs >= 0)) {
                reading = true;
                nextReadNs = nowNs;
            } else if (unjoined && nowNs - nextWaitNs >= 0) {
                // the probe has to hear the leader name itself before the first reading
                reading = true;
                nextReadNs = nowNs + CONFIRM_INTERVAL_NS;
                probe.onRefusal();
            }
        }
        if (refusals > 0 || reading) {
            probe.poll();
        }
        return reading && nowNs - nextReadNs >= 0;
    }

    private void clearWait() {
        unjoined = false;
        reading = false;
        below = null;
        belowReads = 0;
        lastFinding = null;
    }

    private synchronized boolean conclude(final Diagnosis d, final long nowNs) {
        if (tripped || stopped) {
            return false;
        }
        final String counted = refusals > 0
                ? refusals + " catch-up attempt(s) in a row failed over "
                        + TimeUnit.NANOSECONDS.toMillis(nowNs - firstRefusalNs) + " ms"
                : "the leader's log was not joined for " + TimeUnit.NANOSECONDS.toMillis(nowNs - unjoinedNs) + " ms";
        if (!d.belowLeaderLogStart()) {
            reading = false;
            below = null;
            belowReads = 0;
            nextWaitNs = nowNs + waitNs;
            nextCheckAtRefusals = refusals + refusalLimit;
            nextCheckAtNs = nowNs + waitNs;
            final String finding = d.unknown() != null ? d.unknown() : "not below " + d.leaderMemberId();
            if (refusals == 0 && finding.equals(lastFinding)) {
                return false; // a slow member says it once, not once a wait
            }
            lastFinding = finding;
            lifecycle.log("catch-up watchdog: " + counted + "; " + (d.unknown() != null
                    ? "the leader's log start position could not be read (" + d.unknown() + ")"
                    : "this member's log position " + d.ownPosition() + " is not below the log start position "
                            + d.leaderLogStart() + " of the leader (member " + d.leaderMemberId() + ")")
                    + "; not exiting, still trying to catch up");
            return false;
        }
        belowReads = d.repeats(below) ? belowReads + 1 : 1;
        below = d;
        if (belowReads < Math.max(MIN_READINGS, refusalLimit)) {
            nextReadNs = nowNs + CONFIRM_INTERVAL_NS;
            return false;
        }
        tripped = true;
        final ArchiveLossAck.Status loss = lossFlag == null ? null : lossFlag.get();
        if (loss != null && loss.pending()) {
            // log is missing on this member (cut after a host restart, or lost another way): a restart cannot bring
            // it back
            final boolean cut = ArchiveLossAck.logCut(loss);
            final String reason = cut ? "HOST_RESTART_CUT_BELOW_LEADER_LOG_START"
                    : "FLAGGED_LOSS_BELOW_LEADER_LOG_START";
            lifecycle.log("CRITICAL catch-up watchdog: member " + memberId + " needs repair: " + counted
                    + ": this member's log position " + d.ownPosition() + " is below the log start position "
                    + d.leaderLogStart() + " of the leader"
                    + " (member " + d.leaderMemberId() + ") " + (cut ? "after this member cut its log at a host restart"
                    : "with a possible loss flagged on this member") + " ("
                    + loss.healthText() + "); reason=" + reason + " step=reseed this member "
                    + EngineLifecycle.JOURNAL_ASIDE + "; exiting "
                    + EngineLifecycle.EXIT_CONFIG);
            lifecycle.fatal(EngineLifecycle.EXIT_CONFIG, reason + ": member " + memberId + " needs repair: log position "
                    + d.ownPosition()
                    + (cut ? " (cut after a host restart)" : " (with a possible loss flagged)")
                    + " is below the leader's log start position " + d.leaderLogStart()
                    + " (leader member " + d.leaderMemberId() + "); reseed this member " + EngineLifecycle.JOURNAL_ASIDE);
            return true;
        }
        lifecycle.log("CRITICAL catch-up watchdog: member " + memberId + " needs repair: " + counted
                + ": this member's log position " + d.ownPosition() + " is below the log start position "
                + d.leaderLogStart() + " of the leader (member "
                + d.leaderMemberId() + "). The leader no longer holds the log this member needs, so it can never"
                + " catch up from the log, a restart does not help and it has to be reseeded, "
                + EngineLifecycle.JOURNAL_ASIDE + " (" + EngineLifecycle.CATCHUP_REFUSALS_ENV + " "
                + refusalLimit + ", " + EngineLifecycle.CATCHUP_REFUSAL_WAIT_ENV + " " + waitMs + " ms); reason="
                + NEEDS_REPAIR + " step=reseed this member; exiting " + EngineLifecycle.EXIT_CONFIG);
        lifecycle.fatal(EngineLifecycle.EXIT_CONFIG, NEEDS_REPAIR + ": member " + memberId
                + " needs repair, it cannot catch up: its log position " + d.ownPosition()
                + " is below the leader's log start position " + d.leaderLogStart() + " (leader member " + d.leaderMemberId() + "); reseed this member " + EngineLifecycle.JOURNAL_ASIDE);
        return true;
    }

    /** Poll every 50 ms on a daemon thread until tripped or stopping: an attempt lasts one election timeout. */
    CatchupWatchdog startDaemon(final String name) {
        final WatchdogPoll polls = new WatchdogPoll("catch-up", lifecycle::log);
        final Thread t = new Thread(() -> {
            while (!tripped && !stopped && !lifecycle.stopRequested()) {
                if (polls.trips(() -> poll(System.nanoTime()))) {
                    return;
                }
                try {
                    Thread.sleep(POLL_INTERVAL_MS);
                } catch (final InterruptedException e) {
                    return;
                }
            }
        }, name + "-catchup-watchdog");
        t.setDaemon(true);
        poller = t;
        t.start();
        return this;
    }

    /**
     * The production reads. The leader is whoever names itself in a NewLeadershipTerm or CommitPosition message on
     * this member's consensus endpoint (a passive, untethered subscription next to the consensus module's own); its
     * archive endpoint comes from the cluster member string.
     */
    static final class ArchiveProbe implements Probe {
        private final ConsensusModule.Context context;
        private final Consumer<String> log;
        private final long timeoutMs;
        /** What this member presents to the leader's archive (the host's peer credential). */
        private final CredentialsSupplier peerArchiveCredentials;
        private final ClusterMember[] members;
        private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
        private final NewLeadershipTermDecoder termDecoder = new NewLeadershipTermDecoder();
        private final CommitPositionDecoder commitDecoder = new CommitPositionDecoder();
        private final FragmentHandler handler = this::onFragment;
        private Aeron aeron;
        private Subscription subscription;
        private String failure;
        private boolean closed;
        private int leaderMemberId = -1;
        private long leadershipTermId = -1;
        private long leaderRecordingId = -1;

        ArchiveProbe(final ConsensusModule.Context context, final Consumer<String> log, final long timeoutMs,
                     final CredentialsSupplier peerArchiveCredentials) {
            this.context = context;
            this.log = log;
            this.timeoutMs = timeoutMs;
            this.peerArchiveCredentials = java.util.Objects.requireNonNull(peerArchiveCredentials,
                    "peerArchiveCredentials");
            this.members = ClusterMember.parse(context.clusterMembers());
        }

        @Override
        public synchronized void onRefusal() {
            if (aeron != null || failure != null || closed) {
                return;
            }
            try {
                aeron = Aeron.connect(new Aeron.Context()
                        .aeronDirectoryName(context.aeronDirectoryName())
                        .clientName("catchup-watchdog")
                        // never Aeron's default handler: it exits the JVM on a driver timeout
                        .errorHandler(this::onError));
                final ClusterMember local = ClusterMember.findMember(members, context.clusterMemberId());
                final ChannelUri channel = ChannelUri.parse(context.consensusChannel());
                if (!channel.containsKey(CommonContext.ENDPOINT_PARAM_NAME)) {
                    channel.put(CommonContext.ENDPOINT_PARAM_NAME, local.consensusEndpoint());
                }
                channel.put("tether", "false");
                channel.put("rejoin", "true");
                subscription = aeron.addSubscription(channel.toString(), context.consensusStreamId());
            } catch (final RuntimeException e) {
                fail("could not open the catch-up watchdog's client: " + e);
            }
        }

        private void onError(final Throwable t) {
            synchronized (this) {
                fail("the catch-up watchdog's client failed: " + t);
            }
        }

        private void fail(final String why) {
            if (failure == null) {
                failure = why;
                log.accept("catch-up watchdog: " + why);
            }
            final Aeron client = aeron;
            aeron = null;
            subscription = null;
            CloseHelper.quietClose(client);
        }

        @Override
        public synchronized void poll() {
            if (subscription != null && !subscription.isClosed()) {
                UntetheredReader.readToEnd(subscription, handler);
            }
        }

        private void onFragment(final DirectBuffer buffer, final int offset, final int length, final Header header) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            headerDecoder.wrap(buffer, offset);
            if (headerDecoder.schemaId() != NewLeadershipTermDecoder.SCHEMA_ID
                    || headerDecoder.blockLength() > length - MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            final int templateId = headerDecoder.templateId();
            if (templateId == NewLeadershipTermDecoder.TEMPLATE_ID
                    && headerDecoder.blockLength() >= NewLeadershipTermDecoder.BLOCK_LENGTH) {
                termDecoder.wrapAndApplyHeader(buffer, offset, headerDecoder);
                accept(termDecoder.leaderMemberId(), termDecoder.leadershipTermId(), termDecoder.leaderRecordingId());
            } else if (templateId == CommitPositionDecoder.TEMPLATE_ID
                    && headerDecoder.blockLength() >= CommitPositionDecoder.BLOCK_LENGTH) {
                commitDecoder.wrapAndApplyHeader(buffer, offset, headerDecoder);
                accept(commitDecoder.leaderMemberId(), commitDecoder.leadershipTermId(), -1);
            }
        }

        private void accept(final int memberId, final long termId, final long recordingId) {
            if (memberId == context.clusterMemberId() || ClusterMember.findMember(members, memberId) == null
                    || termId < leadershipTermId) {
                return; // the last one: a leader that was replaced and does not know it yet
            }
            leadershipTermId = termId;
            if (memberId != leaderMemberId) {
                leaderMemberId = memberId;
                leaderRecordingId = recordingId;
            } else if (recordingId >= 0) {
                leaderRecordingId = recordingId;
            }
        }

        @Override
        public Diagnosis diagnose() {
            final Aeron client;
            final int leaderId;
            final long termId;
            final long recordingId;
            synchronized (this) {
                if (closed) {
                    return Diagnosis.unknown("the watchdog is stopping");
                }
                if (aeron == null) {
                    return Diagnosis.unknown(failure == null ? "the watchdog's client is not open" : failure);
                }
                if (subscription != null && !subscription.isClosed()) {
                    UntetheredReader.readToEnd(subscription, handler);
                }
                client = aeron;
                leaderId = leaderMemberId;
                termId = leadershipTermId;
                recordingId = leaderRecordingId;
            }
            if (leaderId < 0) {
                return Diagnosis.unknown("no leader has named itself on the consensus stream yet");
            }
            final ClusterMember leader = ClusterMember.findMember(members, leaderId);
            final ClusterMember local = ClusterMember.findMember(members, context.clusterMemberId());
            final long own;
            final AeronArchive.Context cm = context.archiveContext();
            try (AeronArchive archive = AeronArchive.connect(new AeronArchive.Context()
                    .controlRequestChannel(cm.controlRequestChannel())
                    .controlRequestStreamId(cm.controlRequestStreamId())
                    .controlResponseChannel(cm.controlResponseChannel())
                    .controlResponseStreamId(cm.controlResponseStreamId())
                    .credentialsSupplier(cm.credentialsSupplier())
                    .messageTimeoutNs(TimeUnit.MILLISECONDS.toNanos(timeoutMs))
                    .aeron(client)
                    .ownsAeronClient(false))) {
                own = LogExtent.reach(archive, context.clusterDir());
            } catch (final RuntimeException e) {
                return Diagnosis.unknown("this member's own log position could not be read: " + e);
            }
            try (AeronArchive archive = AeronArchive.connect(LogExtent.remoteContext(client, null,
                    leader.archiveEndpoint(), LogExtent.hostOf(local.archiveEndpoint()), timeoutMs,
                    peerArchiveCredentials,
                    t -> log.accept("catch-up watchdog: reading the leader's archive: " + t)))) {
                LogExtent extent = recordingId >= 0 ? LogExtent.byId(archive, recordingId) : null;
                if (extent == null) {
                    extent = LogExtent.byStream(archive, context.logStreamId());
                }
                if (extent == null) {
                    return Diagnosis.unknown("the archive of the leader (member " + leaderId + ") at "
                            + leader.archiveEndpoint() + " holds no log recording");
                }
                return new Diagnosis(own, leaderId, termId, extent.startPosition, null);
            } catch (final RuntimeException e) {
                if (LogExtent.isCredentialRefused(e)) {
                    // named as the configuration error it is (the watchdog's line carries it), never as a timeout
                    return Diagnosis.unknown("CRITICAL: the archive of the leader (member " + leaderId + ") at "
                            + leader.archiveEndpoint() + " refused this member's read of its log start: "
                            + LogExtent.describeFailure(e));
                }
                return Diagnosis.unknown("the archive of the leader (member " + leaderId + ") at "
                        + leader.archiveEndpoint() + " did not answer: " + e);
            }
        }

        @Override
        public void onJoined() {
            CloseHelper.quietClose(detach(false));
        }

        @Override
        public void close() {
            CloseHelper.quietClose(detach(true));
        }

        /** The client, to be closed outside the lock: its own thread may wait for the lock in {@link #onError}. */
        private synchronized Aeron detach(final boolean forGood) {
            closed |= forGood;
            final Aeron client = aeron;
            aeron = null;
            subscription = null;
            leaderMemberId = -1;
            leadershipTermId = -1;
            leaderRecordingId = -1;
            return client;
        }
    }
}
