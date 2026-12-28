// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.shadow.ShadowFloor;
import com.openexchange.cluster.shadow.ShadowPullSettings;

import java.util.Objects;

/**
 * Every setting with its default, its range and its refusal text, in ONE table. Parsed at boot
 * in EVERY mode (a typo in a setting the current mode does not use is still a typo) and refused before any Aeron
 * component (the engine's boot guard). The ranges catch typos and unit mistakes (seconds for milliseconds),
 * not operational choices. Nothing here is a hard limit.
 *
 * <p>Each setting is read as environment variable first, then system property (the transport settings' helper), else
 * its default.</p>
 */
public final class SnapshotModeSettings {

    /** A setting: env name, property name, default text. */
    public enum Key {
        SNAPSHOT_MODE("snapshot.mode", "off"),
        SHADOW_RETAIN_N("shadow.retain.n", "3"),
        SHADOW_FLOOR_MARGIN("shadow.floor.margin", "previous-verified"),
        SHADOW_DEEP_READ_PACE_MS("shadow.deep.read.pace.ms", "2000"),
        SHADOW_SCAN_PERIOD_MS("shadow.scan.period.ms", "5000"),
        SNAPSHOT_TAIL_REPLAY_TIMEOUT_MS("snapshot.tail.replay.timeout.ms", "60000"),
        SNAPSHOT_RESTORE_READY_BUDGET_MS("snapshot.restore.ready.budget.ms", "30000"),
        CONSENSUS_SNAPSHOT_MAX_BYTES("consensus.snapshot.max.bytes", "1048576"),
        SHADOW_LOAD_TIMEOUT_MS("shadow.load.timeout.ms", "60000"),
        SHADOW_FLOOR_ENABLED("shadow.floor.enabled", "true"),
        SHADOW_ANCHOR_RULE("shadow.anchor.rule", "two-producers"),
        SHADOW_PULL_SOURCES("shadow.pull.sources", ""),
        SHADOW_PULL_PERIOD_MS("shadow.pull.period.ms", "5000"),
        SHADOW_PULL_STARTUP_WAIT_MS("shadow.pull.startup.wait.ms", "60000"),
        SHADOW_PULL_TIMEOUT_MS("shadow.pull.timeout.ms", "120000"),
        SHADOW_PULL_RETRY_BACKOFF_MS("shadow.pull.retry.backoff.ms", "5000"),
        SHADOW_PULL_MAX_INFLIGHT("shadow.pull.max.inflight", "1"),
        SHADOW_PULL_KINDS("shadow.pull.kinds", "ALIGNED"),
        SHADOW_PULL_REPLICATION_ENDPOINT("shadow.pull.replication.endpoint", ""),
        SHADOW_PULL_RESPONSE_ENDPOINT("shadow.pull.response.endpoint", ""),
        SHADOW_PRODUCER("shadow.producer", "designated-follower"),
        SHADOW_TERM_LENGTH("shadow.term.length", "4m"),
        SHADOW_PRODUCER_BUFFER_MB("shadow.producer.buffer.mb", "512"),
        SHADOW_WRITE_CONNECT_TIMEOUT_MS("shadow.write.connect.timeout.ms", "10000"),
        SHADOW_WRITE_OFFER_TIMEOUT_MS("shadow.write.offer.timeout.ms", "30000"),
        SHADOW_WRITE_RECORD_TIMEOUT_MS("shadow.write.record.timeout.ms", "60000"),
        SHADOW_PRODUCER_WINDOW_BUDGET_PCT("shadow.producer.window.budget.pct", "50"),
        SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS("shadow.producer.serialize.estimate.ms", "0"),
        SHADOW_PRODUCER_RATE_WINDOW_MS("shadow.producer.rate.window.ms", "10000"),
        SHADOW_WITNESS_ALARM_MS("shadow.witness.alarm.ms", "7200000"),
        SHADOW_LEADER_REMOTE_FLOOR("shadow.leader.remote.floor", "true"),
        SHADOW_LEADER_REMOTE_HOLDERS("shadow.leader.remote.holders", "1"),
        SHADOW_LEADER_REMOTE_MAX_AGE_MS("shadow.leader.remote.max.age.ms", "30000"),
        /**
         * The bytes the journal tail readers of this member may ask its archive to replay per
         * {@link #JOURNAL_TAIL_READ_WINDOW_MS} window (the restore's reads and the housekeeping's, shared): 8 journal
         * terms of the default 4m, 32 MiB. See {@link com.openexchange.cluster.journal.TailReadBudget}.
         */
        JOURNAL_TAIL_READ_BUDGET_BYTES("journal.tail.read.budget.bytes", "33554432"),
        /** The window of {@link #JOURNAL_TAIL_READ_BUDGET_BYTES}; keep it above the media driver's publication linger. */
        JOURNAL_TAIL_READ_WINDOW_MS("journal.tail.read.window.ms", "10000"),
        /**
         * The time one restore may spend reading the money journal's tail over every attempt: a read that reaches
         * {@link #SHADOW_LOAD_TIMEOUT_MS} with progress is read again, resuming where it stopped, while this lasts.
         */
        JOURNAL_TAIL_RESTORE_BUDGET_MS("journal.tail.restore.budget.ms", "300000");

        private final String property;
        private final String defaultText;

        Key(final String property, final String defaultText) {
            this.property = property;
            this.defaultText = defaultText;
        }

        public String property() {
            return property;
        }

        public String defaultText() {
            return defaultText;
        }
    }

    /** Reads a raw value: (env name, property name) to the raw text or null when unset. */
    @FunctionalInterface
    public interface Source {
        String get(String envName, String propertyName);

        /** Env (non-empty), then system property. */
        Source ENVIRONMENT = (env, prop) -> {
            final String fromEnv = System.getenv(env);
            final String v = fromEnv != null && !fromEnv.isEmpty() ? fromEnv : System.getProperty(prop);
            return v == null || v.isEmpty() ? null : v;
        };
    }

    private final SnapshotMode mode;
    private final int retainN;
    private final ShadowFloor.Margin floorMargin;
    private final long deepReadPaceMs;
    private final long scanPeriodMs;
    private final long tailReplayTimeoutMs;
    private final long readyBudgetMs;
    private final long consensusSnapshotMaxBytes;
    private final long loadTimeoutMs;
    private final boolean floorEnabled;
    private final ShadowFloor.AnchorRule anchorRule;
    private final java.util.function.Function<String, String> pullEnv;
    private final ShadowPullSettings pullSettings;
    private final com.openexchange.cluster.shadow.ShadowProducerSettings producerSettings;
    /** True when {@code SHADOW_PRODUCER} was set (the off-mode CRITICAL line names an explicit value only). */
    private final boolean producerExplicit;
    private final long witnessAlarmMs;
    private final boolean leaderRemoteFloor;
    private final int leaderRemoteHolders;
    private final long leaderRemoteMaxAgeMs;
    private final long journalTailReadBudgetBytes;
    private final long journalTailReadWindowMs;
    private final long journalTailRestoreBudgetMs;

    private SnapshotModeSettings(final Source source) {
        this.mode = SnapshotMode.parse(raw(source, Key.SNAPSHOT_MODE));
        this.retainN = (int)range(source, Key.SHADOW_RETAIN_N, 1, 1000);
        this.floorMargin = ShadowFloor.Margin.parse(raw(source, Key.SHADOW_FLOOR_MARGIN));
        this.deepReadPaceMs = range(source, Key.SHADOW_DEEP_READ_PACE_MS, 0, 3_600_000L);
        this.scanPeriodMs = range(source, Key.SHADOW_SCAN_PERIOD_MS, 100, 3_600_000L);
        this.tailReplayTimeoutMs = range(source, Key.SNAPSHOT_TAIL_REPLAY_TIMEOUT_MS, 1000, 86_400_000L);
        this.readyBudgetMs = range(source, Key.SNAPSHOT_RESTORE_READY_BUDGET_MS, 1000, 86_400_000L);
        this.consensusSnapshotMaxBytes = range(source, Key.CONSENSUS_SNAPSHOT_MAX_BYTES, 4096, 1_073_741_824L);
        this.loadTimeoutMs = range(source, Key.SHADOW_LOAD_TIMEOUT_MS, 1000, 86_400_000L);
        this.floorEnabled = bool(source, Key.SHADOW_FLOOR_ENABLED);
        this.anchorRule = ShadowFloor.AnchorRule.parse(raw(source, Key.SHADOW_ANCHOR_RULE));
        // the puller rows: the kit's one parser (its ranges and refusal texts), read through this table's source
        this.pullEnv = name -> raw(source, Key.valueOf(name));
        this.pullSettings = ShadowPullSettings.parse(pullEnv, null);
        // the follower producer rows: the kit's one parser (also the replica's names and texts)
        this.producerSettings = com.openexchange.cluster.shadow.ShadowProducerSettings.parse(pullEnv);
        this.producerExplicit = source.get(Key.SHADOW_PRODUCER.name(), Key.SHADOW_PRODUCER.property()) != null;
        this.witnessAlarmMs = range(source, Key.SHADOW_WITNESS_ALARM_MS, 1000, 604_800_000L);
        this.leaderRemoteFloor = bool(source, Key.SHADOW_LEADER_REMOTE_FLOOR);
        this.leaderRemoteHolders = (int)range(source, Key.SHADOW_LEADER_REMOTE_HOLDERS, 1, 64);
        this.leaderRemoteMaxAgeMs = range(source, Key.SHADOW_LEADER_REMOTE_MAX_AGE_MS, 1000, 3_600_000L);
        this.journalTailReadBudgetBytes = range(source, Key.JOURNAL_TAIL_READ_BUDGET_BYTES, 65_536L, 1L << 40);
        this.journalTailReadWindowMs = range(source, Key.JOURNAL_TAIL_READ_WINDOW_MS, 100, 3_600_000L);
        this.journalTailRestoreBudgetMs = range(source, Key.JOURNAL_TAIL_RESTORE_BUDGET_MS, 1000, 86_400_000L);
    }

    /** The settings of this process. @throws IllegalArgumentException with the refusal text of the first bad setting */
    public static SnapshotModeSettings fromEnv() {
        return parse(Source.ENVIRONMENT);
    }

    /** @throws IllegalArgumentException with the refusal text of the first bad setting (table order) */
    public static SnapshotModeSettings parse(final Source source) {
        return new SnapshotModeSettings(Objects.requireNonNull(source, "source"));
    }

    /** Defaults only (in-process unit tests that construct the service without an environment). */
    public static SnapshotModeSettings defaults() {
        return parse((env, prop) -> null);
    }

    /** Defaults with the given overrides ({@code Key.name() -> text}); test convenience. */
    public static SnapshotModeSettings with(final java.util.Map<Key, String> values) {
        final java.util.Map<Key, String> copy = java.util.Map.copyOf(values);
        return parse((env, prop) -> copy.get(Key.valueOf(env)));
    }

    private static String raw(final Source source, final Key key) {
        final String v = source.get(key.name(), key.property());
        return v == null ? key.defaultText() : v.trim();
    }

    private static long range(final Source source, final Key key, final long min, final long max) {
        final String v = raw(source, key);
        final long value;
        try {
            value = Long.parseLong(v);
        } catch (final NumberFormatException notANumber) {
            throw new IllegalArgumentException(key.name() + "='" + v + "' is not an integer");
        }
        if (value < min || value > max) {
            throw new IllegalArgumentException(key.name() + "=" + value + " out of range [" + min + "," + max + "]");
        }
        return value;
    }

    private static boolean bool(final Source source, final Key key) {
        final String v = raw(source, key);
        if ("true".equals(v)) {
            return true;
        }
        if ("false".equals(v)) {
            return false;
        }
        throw new IllegalArgumentException(key.name() + " '" + v + "' (expected true|false)");
    }

    public SnapshotMode mode() {
        return mode;
    }

    public int retainN() {
        return retainN;
    }

    public ShadowFloor.Margin floorMargin() {
        return floorMargin;
    }

    public long deepReadPaceMs() {
        return deepReadPaceMs;
    }

    public long scanPeriodMs() {
        return scanPeriodMs;
    }

    public long tailReplayTimeoutMs() {
        return tailReplayTimeoutMs;
    }

    public long readyBudgetMs() {
        return readyBudgetMs;
    }

    public long consensusSnapshotMaxBytes() {
        return consensusSnapshotMaxBytes;
    }

    public long loadTimeoutMs() {
        return loadTimeoutMs;
    }

    /** {@code SHADOW_FLOOR_ENABLED}: a test-only override; false is refused by the boot guard in shadow mode. */
    public boolean floorEnabled() {
        return floorEnabled;
    }

    /** {@code SHADOW_ANCHOR_RULE}: what may anchor a purge below P_cm on a member (default two-producers). */
    public ShadowFloor.AnchorRule anchorRule() {
        return anchorRule;
    }

    /** The {@code SHADOW_PULL_*} rows (disabled when {@code SHADOW_PULL_SOURCES} is empty). */
    public ShadowPullSettings pullSettings() {
        return pullSettings;
    }

    /**
     * The pull rows checked against this node's own archive control endpoint ({@code host:port}): a source list that
     * names it is refused with the kit's text.
     *
     * @throws IllegalArgumentException {@code SHADOW_PULL_SOURCES lists this node's own archive endpoint <v>}
     */
    public ShadowPullSettings pullSettingsFor(final String ownArchiveEndpoint) {
        return ShadowPullSettings.parse(pullEnv, ownArchiveEndpoint);
    }

    /** The {@code SHADOW_PRODUCER*} and {@code SHADOW_WRITE_*} rows (the kit's parser). */
    public com.openexchange.cluster.shadow.ShadowProducerSettings producerSettings() {
        return producerSettings;
    }

    /**
     * {@code SHADOW_WITNESS_ALARM_MS} (default 7200000, 1000..604800000): how long the newest ALIGNED position may have
     * fewer than two producers before the floor-side CRITICAL line, and how long a designated follower may write no
     * ALIGNED before its own diagnostic line.
     */
    public long witnessAlarmMs() {
        return witnessAlarmMs;
    }

    /**
     * {@code SHADOW_LEADER_REMOTE_FLOOR} (default true): while this member LEADS in shadow mode it purges its log
     * behind VERIFIED ALIGNED shadows the other members attest they hold (it never pulls and never produces, so it
     * holds none of its own), under {@code SHADOW_ANCHOR_RULE} and {@code SHADOW_FLOOR_MARGIN}; every member publishes
     * its attestation. {@code false}: a leader purges behind its own shadows only (its log grows while it leads) and
     * no attestation is written. Needs {@code SHADOW_PULL_SOURCES}: the sources are the archives listed, and what a
     * restarted old leader pulls its shadow from.
     */
    public boolean leaderRemoteFloor() {
        return leaderRemoteFloor;
    }

    /**
     * {@code SHADOW_LEADER_REMOTE_HOLDERS} (default 1, 1..64): how many other members must attest a floor before the
     * leader purges behind it.
     */
    public int leaderRemoteHolders() {
        return leaderRemoteHolders;
    }

    /**
     * {@code SHADOW_LEADER_REMOTE_MAX_AGE_MS} (default 30000, 1000..3600000): a listing of the other members'
     * attestations older than this feeds nothing (the sources stopped answering).
     */
    public long leaderRemoteMaxAgeMs() {
        return leaderRemoteMaxAgeMs;
    }

    /**
     * {@code JOURNAL_TAIL_READ_BUDGET_BYTES} (default 33554432, 65536..2^40): the replay bytes the journal tail readers
     * of this member may use per window. With the default 4m journal terms and a window above the driver's linger,
     * the tail reads hold at most {@code 2 * max(budget, term)} = 64 MiB of the driver directory at once.
     */
    public long journalTailReadBudgetBytes() {
        return journalTailReadBudgetBytes;
    }

    /** {@code JOURNAL_TAIL_READ_WINDOW_MS} (default 10000, 100..3600000): the window of the budget above. */
    public long journalTailReadWindowMs() {
        return journalTailReadWindowMs;
    }

    /**
     * {@code JOURNAL_TAIL_RESTORE_BUDGET_MS} (default 300000, 1000..86400000): the time one restore may spend
     * reading the money journal's tail over every attempt, each bounded by {@code SHADOW_LOAD_TIMEOUT_MS}.
     */
    public long journalTailRestoreBudgetMs() {
        return journalTailRestoreBudgetMs;
    }

    /** The process's one tail read budget, from the two settings above. */
    public com.openexchange.cluster.journal.TailReadBudget newTailReadBudget() {
        return new com.openexchange.cluster.journal.TailReadBudget(journalTailReadBudgetBytes,
                journalTailReadWindowMs, org.agrona.concurrent.SystemNanoClock.INSTANCE);
    }

    /**
     * The CRITICAL lines a member prints at boot: the anchor rule's opt-out, the disabled puller in shadow mode, a
     * kinds widening, {@code SHADOW_PRODUCER=none} in shadow mode, an explicit
     * {@code SHADOW_PRODUCER=designated-follower} in off mode.
     *
     * <p>An empty {@code SHADOW_PULL_SOURCES} is CRITICAL in shadow mode: the member's snapshots are stubs, and the
     * copies it restores from and purges its log behind (the replica's, another member's) reach its archive only
     * through the puller. In off mode the empty list is the default and the line is a warning
     * ({@link #warningLines}): an off-mode member takes full snapshots, but its newest snapshot can still be a stub
     * (taken before a switch from shadow mode, or a snapshot taken in a skip window), and such a stub restores only
     * from a shadow; without sources a restore that finds none in the member's own archive halts. The boot guard
     * runs before the archive is open, so it cannot rule that out and warns every time.</p>
     */
    public java.util.List<String> criticalLines() {
        final java.util.List<String> out = new java.util.ArrayList<>();
        if (anchorRule.criticalLine() != null) {
            out.add(anchorRule.criticalLine());
        }
        for (final String line : pullSettings.criticalLines()) {
            if (!pullerOffByDesign() || !ShadowPullSettings.DISABLED_LINE.equals(line)) {
                out.add(line);
            }
        }
        if (mode == SnapshotMode.SHADOW) {
            out.addAll(producerSettings.criticalLines());
        } else if (producerExplicit && producerSettings.enabled()) {
            out.add(PRODUCER_IGNORED_LINE);
        }
        return out;
    }

    /**
     * The WARNING lines a member prints at boot: the disabled puller of a member in off mode
     * ({@link #OFF_MODE_PULLER_DISABLED_LINE}).
     */
    public java.util.List<String> warningLines() {
        return pullerOffByDesign() ? java.util.List.of(OFF_MODE_PULLER_DISABLED_LINE) : java.util.List.of();
    }

    /** The off-mode line of an empty {@code SHADOW_PULL_SOURCES}. */
    public static final String OFF_MODE_PULLER_DISABLED_LINE = ShadowPullSettings.DISABLED_LINE
            + " (SNAPSHOT_MODE=off: full snapshots restore without a shadow, but a newest snapshot that is a stub, taken"
            + " before a switch from shadow mode or in a skip window, restores only from a shadow, and with no shadow in"
            + " this member's own archive that restore halts: there is no source to pull one from)";

    /** Off mode without pull sources: the default; the line is a warning, not CRITICAL. */
    private boolean pullerOffByDesign() {
        return mode == SnapshotMode.OFF && !pullSettings.enabled();
    }

    /** The off-mode line of an explicit {@code SHADOW_PRODUCER=designated-follower}. */
    public static final String PRODUCER_IGNORED_LINE = "SHADOW_PRODUCER=designated-follower ignored: SNAPSHOT_MODE=off";

    @Override
    public String toString() {
        return "snapshotMode=" + mode.text() + " retainN=" + retainN + " floorMargin=" + floorMargin.text()
                + " deepReadPaceMs=" + deepReadPaceMs + " scanPeriodMs=" + scanPeriodMs + " tailReplayTimeoutMs="
                + tailReplayTimeoutMs + " readyBudgetMs=" + readyBudgetMs + " consensusSnapshotMaxBytes="
                + consensusSnapshotMaxBytes + " loadTimeoutMs=" + loadTimeoutMs + " floorEnabled=" + floorEnabled
                + " producer=" + producerSettings.mode().text() + " producerBufferMb=" + producerSettings.bufferMb()
                + " windowBudgetPct=" + producerSettings.windowBudgetPct() + " serializeEstimateMs="
                + producerSettings.serializeEstimateMs() + " witnessAlarmMs=" + witnessAlarmMs
                + " leaderRemoteFloor=" + leaderRemoteFloor + " leaderRemoteHolders=" + leaderRemoteHolders
                + " leaderRemoteMaxAgeMs=" + leaderRemoteMaxAgeMs + " journalTailReadBudgetBytes="
                + journalTailReadBudgetBytes + " journalTailReadWindowMs=" + journalTailReadWindowMs
                + " journalTailRestoreBudgetMs=" + journalTailRestoreBudgetMs;
    }
}
