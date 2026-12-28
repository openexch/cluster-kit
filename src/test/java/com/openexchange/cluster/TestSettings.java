package com.openexchange.cluster;

/**
 * The values the kit's tests use for settings that have no default in production: each test that builds a lifecycle,
 * a watchdog, a pruner or a journal retention passes these explicitly. They are the values the deploy files set, kept
 * in one place so a test does not invent its own.
 */
public final class TestSettings {
    public static final long SHUTDOWN_TIMEOUT_MS = 4_000;
    public static final long FATAL_EXIT_GRACE_MS = 5_000;
    public static final long DRIVER_WAIT_MS = 30_000;
    public static final long QUORUM_WAIT_MS = 120_000;
    public static final long REJOIN_WAIT_MS = 60_000;
    public static final long REJOIN_PEER_WINDOW_MS = 10_000;
    public static final long LEADER_ELECT_WAIT_MS = 300_000;
    public static final long CATCHUP_REFUSALS = 3;
    public static final long CATCHUP_REFUSAL_WAIT_MS = 30_000;

    public static final int PROBE_TERM_LENGTH = 64 * 1024;
    public static final int PROBE_STREAM_ID = 4306;

    public static final long RETENTION_PROBE_TIMEOUT_MS = 5_000;
    public static final long RETENTION_MEMBER_WAIT_MS = 30 * 60_000;
    public static final long RETENTION_MEMBER_WAIT_BYTES = 2L << 30;
    public static final long RETENTION_RECHECK_MAX_MS = 60_000;
    public static final long RETENTION_OFFBOX_ALARM_BYTES = 2L << 30;
    public static final long RETENTION_OFFBOX_STALE_MS = 3_600_000;
    public static final long RETENTION_OFFBOX_MAX_HOLD_BYTES = 4L << 30;

    public static final long JOURNAL_RETENTION_POLL_MS = 60_000;
    public static final long JOURNAL_RETENTION_PASS_TIMEOUT_MS = 10_000;
    public static final long JOURNAL_RETENTION_ALARM_BYTES = 2L << 30;
    public static final long JOURNAL_RETENTION_STALE_MS = 3_600_000;

    public static final int CLUSTER_PORT_STRIDE = 0;

    public static final long DRIVER_CLIENT_LIVENESS_MS = 5_000;
    public static final long DRIVER_PUBLICATION_UNBLOCK_MS = 10_000;

    /** A member's lifecycle with the bounds given and the rest from this fixture. */
    public static EngineLifecycle member(final String name, final java.util.function.Consumer<String> log,
                                         final java.util.function.IntConsumer halter, final long shutdownTimeoutMs,
                                         final long fatalExitGraceMs) {
        return member(name, log, halter, shutdownTimeoutMs, fatalExitGraceMs, QUORUM_WAIT_MS);
    }

    public static EngineLifecycle member(final String name, final java.util.function.Consumer<String> log,
                                         final java.util.function.IntConsumer halter, final long shutdownTimeoutMs,
                                         final long fatalExitGraceMs, final long quorumWaitMs) {
        return member(name, log, halter, shutdownTimeoutMs, fatalExitGraceMs, quorumWaitMs, REJOIN_WAIT_MS);
    }

    public static EngineLifecycle member(final String name, final java.util.function.Consumer<String> log,
                                         final java.util.function.IntConsumer halter, final long shutdownTimeoutMs,
                                         final long fatalExitGraceMs, final long quorumWaitMs,
                                         final long rejoinWaitMs) {
        return member(name, log, halter, shutdownTimeoutMs, fatalExitGraceMs, quorumWaitMs, rejoinWaitMs,
                REJOIN_PEER_WINDOW_MS, CATCHUP_REFUSALS, CATCHUP_REFUSAL_WAIT_MS);
    }

    public static EngineLifecycle member(final String name, final java.util.function.Consumer<String> log,
                                         final java.util.function.IntConsumer halter, final long shutdownTimeoutMs,
                                         final long fatalExitGraceMs, final long quorumWaitMs,
                                         final long rejoinWaitMs, final long rejoinPeerWindowMs,
                                         final long catchupRefusals, final long catchupRefusalWaitMs) {
        return new EngineLifecycle(name, log, halter, shutdownTimeoutMs, fatalExitGraceMs, quorumWaitMs,
                rejoinWaitMs, rejoinPeerWindowMs, LEADER_ELECT_WAIT_MS, catchupRefusals, catchupRefusalWaitMs);
    }

    /**
     * {@link EngineLifecycle#installMember} in this JVM with the lifecycle settings a test did not set itself put at
     * this fixture's values as properties for the call (restored after): the in-JVM refusal rows set the one bad
     * value and expect the refusal. The member's other settings come from the test launcher (surefire).
     */
    public static EngineLifecycle installMember(final String name) {
        return withLifecycleSettings(() -> EngineLifecycle.installMember(name, line -> { }, line -> { }));
    }

    /** Runs {@code call} with the lifecycle settings a test did not set itself put at this fixture's values. */
    public static <T> T withLifecycleSettings(final java.util.function.Supplier<T> call) {
        final java.util.Map<String, Long> lifecycle = new java.util.LinkedHashMap<>();
        lifecycle.put(EngineLifecycle.SHUTDOWN_TIMEOUT_PROP, SHUTDOWN_TIMEOUT_MS);
        lifecycle.put(EngineLifecycle.FATAL_EXIT_GRACE_PROP, FATAL_EXIT_GRACE_MS);
        lifecycle.put(EngineLifecycle.DRIVER_WAIT_PROP, DRIVER_WAIT_MS);
        lifecycle.put(EngineLifecycle.QUORUM_WAIT_PROP, QUORUM_WAIT_MS);
        lifecycle.put(EngineLifecycle.REJOIN_WAIT_PROP, REJOIN_WAIT_MS);
        lifecycle.put(EngineLifecycle.REJOIN_PEER_WINDOW_PROP, REJOIN_PEER_WINDOW_MS);
        lifecycle.put(EngineLifecycle.LEADER_ELECT_WAIT_PROP, LEADER_ELECT_WAIT_MS);
        lifecycle.put(EngineLifecycle.CATCHUP_REFUSALS_PROP, CATCHUP_REFUSALS);
        lifecycle.put(EngineLifecycle.CATCHUP_REFUSAL_WAIT_PROP, CATCHUP_REFUSAL_WAIT_MS);
        final java.util.List<String> set = new java.util.ArrayList<>();
        for (final java.util.Map.Entry<String, Long> e : lifecycle.entrySet()) {
            if (System.getProperty(e.getKey()) == null) {
                System.setProperty(e.getKey(), String.valueOf(e.getValue()));
                set.add(e.getKey());
            }
        }
        try {
            return call.get();
        } finally {
            set.forEach(System::clearProperty);
        }
    }

    private TestSettings() {
    }
}
