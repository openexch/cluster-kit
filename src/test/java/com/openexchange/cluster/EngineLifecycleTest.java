// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.exceptions.AeronException;
import io.aeron.exceptions.ClientTimeoutException;
import io.aeron.exceptions.ConductorServiceTimeoutException;
import io.aeron.exceptions.DriverTimeoutException;
import org.agrona.concurrent.AgentTerminationException;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The exit decision of {@link EngineLifecycle}, in-JVM with a recording halter. */
public class EngineLifecycleTest {

    private final List<Integer> halts = new CopyOnWriteArrayList<>();
    private final List<String> logs = new CopyOnWriteArrayList<>();

    private EngineLifecycle lifecycle(final long shutdownMs, final long graceMs) {
        return new EngineLifecycle("test-node", logs::add, halts::add, shutdownMs, graceMs);
    }

    @Test
    public void driverDeathWithAnExternalDriverHaltsOneOnTheReportingThreadBeforeAnyClose() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertTrue(lf.onError(new DriverTimeoutException("MediaDriver keepalive: age=10090ms > timeout=10000ms"), true));
        // W9b: the halt happens inside onError, i.e. inside the Aeron error handler, before that client unmaps the CnC
        assertEquals("halted on the reporting thread, before the main thread closes anything", List.of(1), halts);
        assertEquals(EngineLifecycle.Cause.FATAL, lf.cause());
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("halting now, no component close")));
        lf.awaitStop();
        lf.finish();
        assertEquals("one halt per process", List.of(1), halts);
    }

    @Test
    public void everyClientSelfCloseTimeoutIsDriverLoss() {
        assertTrue(EngineLifecycle.isDriverLoss(new DriverTimeoutException("x")));
        assertTrue(EngineLifecycle.isDriverLoss(new ClientTimeoutException("x")));
        assertTrue(EngineLifecycle.isDriverLoss(new ConductorServiceTimeoutException("x")));
        assertFalse(EngineLifecycle.isDriverLoss(new AeronException("other", AeronException.Category.FATAL)));
        assertFalse(EngineLifecycle.isDriverLoss(new AgentTerminationException("unexpected Aeron close")));
    }

    @Test
    public void otherFatalAeronErrorWithAnExternalDriverClosesFirstThenHaltsOne() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertTrue(lf.onError(new AeronException("fatal", AeronException.Category.FATAL), true));
        assertTrue("the fault wakes the main thread", lf.stopRequested());
        assertTrue("no halt before the close", halts.isEmpty());
        lf.awaitStop();
        lf.finish();
        assertEquals(List.of(1), halts);
    }

    @Test
    public void driverLossKeepsAnEarlierFaultStatus() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertTrue(lf.fatal(2, "hot loop"));
        assertFalse(lf.onError(new DriverTimeoutException("x"), true));
        assertEquals(List.of(2), halts);
    }

    @Test
    public void driverLossBehindTheTerminationHookHaltsOne() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        lf.onClusterTermination();
        assertTrue(lf.onError(new DriverTimeoutException("x"), true));
        assertEquals(List.of(1), halts);
    }

    @Test
    public void driverLossDuringASignalStopHaltsWithTheSignalStatus() throws Exception {
        final EngineLifecycle lf = lifecycle(5_000, 60_000);
        final Thread hook = new Thread(lf::onJvmShutdown);
        hook.start();
        lf.awaitStop();
        assertFalse("not recorded: the signal stop keeps its cause", lf.onError(new DriverTimeoutException("x"), true));
        assertEquals(List.of(EngineLifecycle.EXIT_SIGNAL), halts);
        assertEquals(EngineLifecycle.Cause.SIGNAL, lf.cause());
        lf.finish();
        hook.join(2_000);
        assertFalse(hook.isAlive());
    }

    @Test
    public void fatalAeronErrorWithAnEmbeddedDriverIsNotAFault() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertFalse(lf.onError(new DriverTimeoutException("x"), false));
        assertFalse(lf.onError(new AeronException("warn", AeronException.Category.WARN), true));
        assertFalse(lf.stopRequested());
        assertTrue(halts.isEmpty());
    }

    @Test
    public void unexpectedAgentTerminationIsAFaultExpectedIsNot() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertFalse(lf.onError(new AgentTerminationException("cluster shutdown", true), false));
        assertFalse(lf.stopRequested());
        assertTrue(lf.onError(new AgentTerminationException("unexpected Aeron close"), false));
        lf.finish();
        assertEquals(List.of(1), halts);
    }

    /** A bare AgentTerminationException thrown from ClientConductor.doWork: what aeron 1.53 throws after terminateConductor. */
    private static AgentTerminationException clientConductorTermination() {
        final AgentTerminationException e = new AgentTerminationException();
        e.setStackTrace(new StackTraceElement[] {
                new StackTraceElement("io.aeron.ClientConductor", "doWork", "ClientConductor.java", 233),
                new StackTraceElement("org.agrona.concurrent.AgentRunner", "doWork", "AgentRunner.java", 304)});
        return e;
    }

    @Test
    public void onlyAClientConductorsBareTerminationIsAClientTimeoutTermination() {
        assertTrue(EngineLifecycle.isClientTimeoutTermination(clientConductorTermination()));
        assertFalse("a test thread's own throw", EngineLifecycle.isClientTimeoutTermination(new AgentTerminationException()));
        final AgentTerminationException withMessage = new AgentTerminationException("unexpected Aeron close");
        withMessage.setStackTrace(clientConductorTermination().getStackTrace());
        assertFalse("a cluster agent's unexpected close names itself", EngineLifecycle.isClientTimeoutTermination(withMessage));
        final AgentTerminationException expected = new AgentTerminationException((String) null, true);
        expected.setStackTrace(clientConductorTermination().getStackTrace());
        assertFalse(EngineLifecycle.isClientTimeoutTermination(expected));
        assertFalse(EngineLifecycle.isClientTimeoutTermination(new DriverTimeoutException("x")));
    }

    /**
     * A client call on another thread saw the driver timeout first, so the client's conductor stops with a bare
     * AgentTerminationException before the timeout itself is reported: with an external driver that is already the
     * driver loss, halted at once with no component close (closing would race the client's unmap of the CnC).
     */
    @Test
    public void aClientConductorsTerminationReportedBeforeTheTimeoutHaltsAsADriverLoss() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertTrue(lf.onError(clientConductorTermination(), true));
        assertEquals("halted at once, before any close", List.of(1), halts);
        assertFalse(logs.toString(), logs.stream().anyMatch(l -> l.contains("agent terminated unexpectedly")));
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("media driver lost in EXTERNAL driver mode")));
    }

    @Test
    public void withAnEmbeddedDriverAClientConductorsTerminationStaysAFault() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertTrue(lf.onError(clientConductorTermination(), false));
        assertTrue("no halt before the close", halts.isEmpty());
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("agent terminated unexpectedly")));
        lf.finish();
        assertEquals(List.of(1), halts);
    }

    @Test
    public void clusterTerminationExitsOneWithOneLine() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        lf.onClusterTermination(); // the service container
        lf.onClusterTermination(); // the consensus module
        lf.awaitStop();
        assertEquals(EngineLifecycle.Cause.CLUSTER_TERMINATED, lf.cause());
        assertTrue("no halt before the close", halts.isEmpty());
        lf.finish();
        assertEquals(List.of(1), halts);
        assertEquals(logs.toString(), 1, logs.stream().filter(l -> l.contains("the cluster terminated this node")).count());
    }

    @Test
    public void clusterTerminationDuringASignalStopChangesNothing() throws Exception {
        final EngineLifecycle lf = lifecycle(5_000, 60_000);
        final Thread hook = new Thread(lf::onJvmShutdown);
        hook.start();
        lf.awaitStop();
        lf.onClusterTermination();
        lf.finish();
        hook.join(2_000);
        assertFalse(hook.isAlive());
        assertEquals(EngineLifecycle.Cause.SIGNAL, lf.cause());
        assertTrue("the signal's status, no halt", halts.isEmpty());
        assertFalse(logs.toString(), logs.stream().anyMatch(l -> l.contains("the cluster terminated this node")));
    }

    @Test
    public void unexpectedTerminationBehindTheTerminationHookUpgradesToOne() {
        // Aeron runs the termination hook first and reports the unexpected AgentTerminationException after it.
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        lf.onClusterTermination();
        assertTrue(lf.onError(new AgentTerminationException("unexpected Aeron close"), true));
        lf.finish();
        assertEquals(List.of(1), halts);
    }

    @Test
    public void signalStopIsNeverUpgradedAndFinishDoesNotHalt() throws Exception {
        final EngineLifecycle lf = lifecycle(5_000, 60_000);
        final Thread hook = new Thread(lf::onJvmShutdown);
        hook.start();
        lf.awaitStop();
        assertFalse("a fault during the signal close is logged, not recorded",
                lf.onError(new AgentTerminationException("unexpected Aeron close"), true));
        lf.finish();
        hook.join(2_000);
        assertFalse("the hook returns once the close is done", hook.isAlive());
        assertTrue("SIGTERM exits with the signal status, no halt", halts.isEmpty());
        assertEquals(EngineLifecycle.Cause.SIGNAL, lf.cause());
    }

    @Test
    public void shutdownHookIsBoundedWhenTheCloseHangs() throws Exception {
        final EngineLifecycle lf = lifecycle(300, 60_000);
        final long t0 = System.nanoTime();
        final Thread hook = new Thread(lf::onJvmShutdown);
        hook.start();
        hook.join(5_000);
        final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertFalse(hook.isAlive());
        assertTrue("bounded by the shutdown timeout: " + ms, ms >= 290 && ms < 3_000);
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("clean close exceeded 300 ms")));
    }

    @Test
    public void backstopHaltsWithTheFaultStatusWhenTheCloseHangs() throws Exception {
        final EngineLifecycle lf = lifecycle(1_000, 200);
        assertTrue(lf.fatal(2, "hot loop"));
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (halts.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(List.of(2), halts);
        assertFalse("first cause wins", lf.fatal(1, "later"));
    }

    @Test
    public void startupFailureHaltsOneAndLogsTheCause() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        lf.startupFailed(new IllegalStateException("No external media driver found at /x after 2000ms"));
        assertEquals(List.of(1), halts);
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("No external media driver found")));
    }

    @Test
    public void startupFailureDuringASignalStopDoesNotHalt() {
        final EngineLifecycle lf = lifecycle(100, 60_000);
        new Thread(lf::onJvmShutdown).start();
        lf.awaitStop();
        lf.startupFailed(new IllegalStateException("stop requested while waiting"));
        assertTrue(halts.isEmpty());
    }

    @Test
    public void finishWithoutAStopCauseIsNotClean() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        lf.finish();
        assertEquals(List.of(1), halts);
    }

    @Test
    public void aFatalFaultNeverHasStatusZero() {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        assertThrows(IllegalArgumentException.class, () -> lf.fatal(0, "x"));
    }

    @Test
    public void driverWaitTimesOutWithinTheBoundAndReturnsOnceCncExists() throws Exception {
        final Path dir = Files.createTempDirectory("lifecycle-cnc-");
        try {
            final EngineLifecycle lf = lifecycle(1_000, 60_000);
            final long t0 = System.nanoTime();
            final IllegalStateException e = assertThrows(IllegalStateException.class,
                    () -> lf.awaitExternalDriver(dir.toString(), 300));
            final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            assertTrue(e.getMessage(), e.getMessage().contains("after 300ms (TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS)"));
            assertTrue("bounded: " + ms, ms >= 290 && ms < 3_000);
            Files.createFile(dir.resolve("cnc.dat"));
            lf.awaitExternalDriver(dir.toString(), 300);
        } finally {
            Files.deleteIfExists(dir.resolve("cnc.dat"));
            Files.deleteIfExists(dir);
        }
    }

    @Test
    public void driverWaitAbortsOnAStop() throws Exception {
        final Path dir = Files.createTempDirectory("lifecycle-cnc-");
        try {
            final EngineLifecycle lf = lifecycle(1_000, 60_000);
            new Thread(lf::onJvmShutdown).start();
            final long t0 = System.nanoTime();
            final IllegalStateException e = assertThrows(IllegalStateException.class,
                    () -> lf.awaitExternalDriver(dir.toString(), 60_000));
            assertTrue(e.getMessage(), e.getMessage().contains("stop requested"));
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) < 3_000);
            lf.finish();
        } finally {
            Files.deleteIfExists(dir);
        }
    }

    @Test
    public void settingsAreEnvThenPropertyAndRefuseUnsetOrNonPositive() {
        assertEquals(7, EngineLifecycle.parsePositive("E", "", "p", "7"));
        assertEquals(5, EngineLifecycle.parsePositive("E", " 5 ", "p", "7"));
        for (final String unset : new String[] {null, ""}) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> EngineLifecycle.parsePositive("ENGINE_SHUTDOWN_TIMEOUT_MS", unset, "engine.shutdown.timeout.ms",
                            unset));
            assertEquals("ENGINE_SHUTDOWN_TIMEOUT_MS (or -Dengine.shutdown.timeout.ms) is required: a positive number"
                    + " of milliseconds", e.getMessage());
        }
        for (final String bad : new String[] {"0", "-1", "abc", "1.5"}) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> EngineLifecycle.parsePositive("ENGINE_SHUTDOWN_TIMEOUT_MS", bad, "p", null));
            assertTrue(e.getMessage(), e.getMessage().startsWith("ENGINE_SHUTDOWN_TIMEOUT_MS must be a positive"));
        }
        final IllegalArgumentException ranged = assertThrows(IllegalArgumentException.class,
                () -> EngineLifecycle.parseRanged("ENGINE_REJOIN_PEER_WINDOW_MS", null, "p", null, 1, 9));
        assertEquals("ENGINE_REJOIN_PEER_WINDOW_MS (or -Dp) is required: a number in 1..9", ranged.getMessage());
    }

    /** The watchdogs need a member's bounds: a lifecycle built by install (not a member) refuses to arm them. */
    @Test
    public void watchQuorumOnALifecycleThatIsNotAMemberRefuses() {
        final EngineLifecycle notMember = lifecycle(1_000, 50);
        final IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> notMember.watchQuorum(() -> 0, () -> 0));
        assertTrue(e.getMessage(), e.getMessage().contains("a member calls installMember"));
        assertTrue("nothing armed", notMember.rejoinWatchdog() == null);
        final io.aeron.cluster.ConsensusModule.Context context = new io.aeron.cluster.ConsensusModule.Context();
        for (final org.junit.function.ThrowingRunnable call : new org.junit.function.ThrowingRunnable[] {
            () -> notMember.watchQuorum(context, ArchiveCredentialsRig.PEER.archiveSupplier()),
            () -> notMember.watchQuorum(context, null, ArchiveCredentialsRig.PEER.archiveSupplier())}) {
            final IllegalStateException c = assertThrows(IllegalStateException.class, call);
            assertTrue(c.getMessage(), c.getMessage().contains("a member calls installMember"));
        }
        assertEquals("nothing armed", null, notMember.rejoinWatchdog());
        assertEquals("nothing armed", null, notMember.catchupWatchdog());
    }

    /**
     * A refused setting registers nothing: no shutdown hook reaches the registry and no thread starts. The control
     * passes a lifecycle through the same registration and sees its one hook.
     */
    @Test
    public void aRefusalRegistersNothing() {
        if (System.getenv(PeerReachability.PROBE_STREAM_ID_ENV) != null) {
            return; // the environment wins over the property
        }
        final List<Thread> hooks = new CopyOnWriteArrayList<>();
        final java.util.Set<Thread> before = Thread.getAllStackTraces().keySet();
        final String probe = System.getProperty(PeerReachability.PROBE_STREAM_ID_PROP);
        System.setProperty(PeerReachability.PROBE_STREAM_ID_PROP, "0");
        try {
            final EngineLifecycle.Refused e = assertThrows(EngineLifecycle.Refused.class,
                    () -> TestSettings.withLifecycleSettings(() -> EngineLifecycle.register("refused-node", line -> { },
                            () -> EngineLifecycle.memberFromSettings("refused-node", line -> { }), hooks::add)));
            assertEquals(EngineLifecycle.EXIT_CONFIG, e.exitCode());
            assertTrue(e.getMessage(), e.getMessage().startsWith(
                    "[LIFECYCLE] REFUSED " + PeerReachability.PROBE_STREAM_ID_PROP + " must"));
        } finally {
            if (probe == null) {
                System.clearProperty(PeerReachability.PROBE_STREAM_ID_PROP);
            } else {
                System.setProperty(PeerReachability.PROBE_STREAM_ID_PROP, probe);
            }
        }
        assertTrue("no hook registered: " + hooks, hooks.isEmpty());
        final List<String> started = Thread.getAllStackTraces().keySet().stream().filter(t -> !before.contains(t))
                .map(Thread::getName).filter(n -> n.startsWith("refused-node")).toList();
        assertTrue("no thread started: " + started, started.isEmpty());
        final EngineLifecycle control = EngineLifecycle.register("control-node", line -> { },
                () -> TestSettings.member("control-node", logs::add, halts::add, 1_000, 50), hooks::add);
        assertEquals("the control registers its hook", 1, hooks.size());
        assertEquals("control-node-shutdown", hooks.get(0).getName());
        assertFalse("a hook is registered, never started", hooks.get(0).isAlive());
        assertTrue(control != null);
    }

    /** A rejoin wait no longer than the peer window would restart the survivor of a quorum loss once. */
    @Test
    public void theRejoinWaitMustExceedThePeerWindow() {
        assertEquals(null, EngineLifecycle.rejoinSettingsRefusal(TestSettings.REJOIN_WAIT_MS,
                TestSettings.REJOIN_PEER_WINDOW_MS));
        assertEquals(null, EngineLifecycle.rejoinSettingsRefusal(10_001, 10_000));
        for (final long wait : new long[] {1, 5_000, 10_000}) {
            final String refusal = EngineLifecycle.rejoinSettingsRefusal(wait, 10_000);
            assertTrue(String.valueOf(refusal), refusal != null
                    && refusal.startsWith("ENGINE_REJOIN_WAIT_MS (" + wait + " ms) must exceed"
                    + " ENGINE_REJOIN_PEER_WINDOW_MS (10000 ms)"));
        }
        final String wait = System.getProperty(EngineLifecycle.REJOIN_WAIT_PROP);
        System.setProperty(EngineLifecycle.REJOIN_WAIT_PROP, "5000");
        try {
            if (System.getenv(EngineLifecycle.REJOIN_WAIT_ENV) == null
                    && System.getenv(EngineLifecycle.REJOIN_PEER_WINDOW_ENV) == null
                    && System.getProperty(EngineLifecycle.REJOIN_PEER_WINDOW_PROP) == null) {
                final EngineLifecycle.Refused e = assertThrows(EngineLifecycle.Refused.class,
                        () -> TestSettings.installMember("test-node"));
                assertEquals(EngineLifecycle.EXIT_CONFIG, e.exitCode());
                assertTrue(e.getMessage(), e.getMessage().startsWith(
                        "[LIFECYCLE] REFUSED ENGINE_REJOIN_WAIT_MS (5000 ms) must exceed"));
            }
        } finally {
            if (wait == null) {
                System.clearProperty(EngineLifecycle.REJOIN_WAIT_PROP);
            } else {
                System.setProperty(EngineLifecycle.REJOIN_WAIT_PROP, wait);
            }
        }
    }

    /** The probe's participation stream is parsed at install, like its term length: a bad value refuses the boot. */
    @Test
    public void aBadProbeStreamIdRefusesTheBoot() {
        if (System.getenv(PeerReachability.PROBE_STREAM_ID_ENV) != null) {
            return; // the environment wins over the property
        }
        final String before = System.getProperty(PeerReachability.PROBE_STREAM_ID_PROP);
        try {
            for (final String bad : new String[] {"0", "-5", "abc", "2147483648"}) {
                System.setProperty(PeerReachability.PROBE_STREAM_ID_PROP, bad);
                final EngineLifecycle.Refused e = assertThrows(bad, EngineLifecycle.Refused.class,
                        () -> TestSettings.installMember("test-node"));
                assertEquals(EngineLifecycle.EXIT_CONFIG, e.exitCode());
                assertTrue(e.getMessage(), e.getMessage().startsWith(
                        "[LIFECYCLE] REFUSED " + PeerReachability.PROBE_STREAM_ID_PROP + " must"));
            }
        } finally {
            if (before == null) {
                System.clearProperty(PeerReachability.PROBE_STREAM_ID_PROP);
            } else {
                System.setProperty(PeerReachability.PROBE_STREAM_ID_PROP, before);
            }
        }
    }

    /**
     * That a watchdog was armed is information: with a second sink it goes there and the node's log (which an
     * engine writes at its error level) stays empty on a healthy start. Without one it goes to the node's log, as
     * before. A fault still goes to the node's log.
     */
    @Test
    public void armingAWatchdogIsInformationAndAFaultIsNot() {
        final List<String> info = new CopyOnWriteArrayList<>();
        final EngineLifecycle lf = TestSettings.member("test-node", logs::add, halts::add, 1_000, 60_000)
                .infoLog(info::add);
        final QuorumWatchdog quorum = lf.watchQuorum(() -> 0, () -> 0);
        try {
            assertEquals(info.toString(), 1, info.size());
            assertTrue(info.get(0), info.get(0).startsWith("test-node rejoin watchdog armed: exit 1 if"));
            assertTrue("nothing in the node's log: " + logs, logs.isEmpty());
            lf.fatal(1, "a fault");
            assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("FATAL (exit 1): a fault")));
            assertEquals("the fault is not in the information sink", 1, info.size());
        } finally {
            quorum.stop(0);
            lf.rejoinWatchdog().stop(0);
        }
        final List<String> single = new CopyOnWriteArrayList<>();
        final EngineLifecycle one = TestSettings.member("test-node", single::add, status -> { }, 1_000, 60_000);
        final QuorumWatchdog q = one.watchQuorum(() -> 0, () -> 0);
        try {
            assertTrue(single.toString(), single.stream().anyMatch(l -> l.contains("rejoin watchdog armed")));
        } finally {
            q.stop(0);
            one.rejoinWatchdog().stop(0);
        }
    }

    /** The catch-up watchdog reads the leader's protected archive: no peer credential, nothing is armed. */
    @Test
    public void watchQuorumWithoutAPeerCredentialRefusesToArm() {
        final List<String> lines = new CopyOnWriteArrayList<>();
        final EngineLifecycle lf = TestSettings.member("test-node", lines::add, status -> { }, 1_000, 50);
        final io.aeron.cluster.ConsensusModule.Context context = new io.aeron.cluster.ConsensusModule.Context();
        for (final org.junit.function.ThrowingRunnable call : new org.junit.function.ThrowingRunnable[] {
            () -> lf.watchQuorum(context, null), () -> lf.watchQuorum(context, new java.io.File("x"), null)}) {
            final NullPointerException e = assertThrows(NullPointerException.class, call);
            assertTrue(e.getMessage(), e.getMessage().startsWith("peerArchiveCredentials"));
        }
        assertEquals("nothing armed", null, lf.rejoinWatchdog());
        assertEquals("nothing armed", null, lf.catchupWatchdog());
        assertTrue(lines.toString(), lines.isEmpty());
    }

    /** On the consensus stream the probe would read a restoring peer reachable: refused before anything is armed. */
    @Test
    public void aProbeStreamEqualToTheConsensusStreamRefusesToArm() {
        final List<String> lines = new CopyOnWriteArrayList<>();
        final EngineLifecycle lf = TestSettings.member("test-node", lines::add, status -> { }, 1_000, 50);
        final io.aeron.cluster.ConsensusModule.Context context = new io.aeron.cluster.ConsensusModule.Context()
                .consensusStreamId(PeerReachability.probeStreamId());
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> lf.watchQuorum(context, ArchiveCredentialsRig.PEER.archiveSupplier()));
        final String consensusSetting = io.aeron.cluster.ConsensusModule.Configuration.CONSENSUS_STREAM_ID_PROP_NAME;
        assertTrue(e.getMessage(), e.getMessage().contains(PeerReachability.PROBE_STREAM_ID_ENV)
                && e.getMessage().contains(consensusSetting));
        assertEquals("nothing armed", null, lf.rejoinWatchdog());
        assertEquals("nothing armed", null, lf.catchupWatchdog());
        assertTrue(lines.toString(), lines.isEmpty());
    }

    @Test
    public void mainThreadInterruptIsAFaultNotASignalStop() throws Exception {
        final EngineLifecycle lf = lifecycle(1_000, 60_000);
        final Thread main = new Thread(() -> {
            lf.awaitStop();
            lf.finish();
        });
        main.start();
        Thread.sleep(100);
        main.interrupt();
        main.join(5_000);
        assertEquals(EngineLifecycle.Cause.FATAL, lf.cause());
        assertEquals(List.of(1), halts);
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("main thread interrupted")));
    }

    @Test
    public void sigtermAfterAFaultWithAHangingCloseHaltsWithTheFaultStatus() throws Exception {
        // the shutdown bound (300 ms) ends before the fatal grace (60 s): the hook must not let the JVM exit 143
        final EngineLifecycle lf = lifecycle(300, 60_000);
        assertTrue(lf.fatal(1, "driver died"));
        final Thread hook = new Thread(lf::onJvmShutdown);
        hook.start();
        hook.join(5_000);
        assertFalse(hook.isAlive());
        assertEquals(List.of(1), halts);
        assertEquals(EngineLifecycle.Cause.FATAL, lf.cause());
    }

    /** A clean stop is information; a stop whose close failed goes to the node's log. */
    @Test
    public void aCleanStopIsInformationAndAFailedCloseIsNot() throws Exception {
        final List<String> info = new CopyOnWriteArrayList<>();
        final EngineLifecycle clean = lifecycle(5_000, 60_000).infoLog(info::add);
        final Thread hook = new Thread(clean::onJvmShutdown);
        hook.start();
        clean.awaitStop();
        clean.finish();
        hook.join(2_000);
        assertEquals(List.of("test-node stopped cleanly on JVM shutdown (SIGTERM)"), info);
        assertTrue("nothing in the node's log: " + logs, logs.isEmpty());

        final EngineLifecycle failed = lifecycle(5_000, 60_000).infoLog(info::add);
        final Thread failedHook = new Thread(failed::onJvmShutdown);
        failedHook.start();
        failed.awaitStop();
        failed.startupFailed(new IllegalStateException("archive close failed"));
        failedHook.join(2_000);
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("stopped on SIGTERM, close failed")));
        assertEquals("the failed close is not in the information sink", 1, info.size());
    }

    @Test
    public void closeFailureDuringASignalStopIsNotReportedClean() throws Exception {
        final EngineLifecycle lf = lifecycle(5_000, 60_000);
        final Thread hook = new Thread(lf::onJvmShutdown);
        hook.start();
        lf.awaitStop();
        lf.startupFailed(new IllegalStateException("archive close failed"));
        hook.join(2_000);
        assertTrue(halts.isEmpty());
        assertTrue(logs.toString(), logs.stream().anyMatch(
                l -> l.contains("stopped on SIGTERM, close failed: java.lang.IllegalStateException: archive close failed")));
        assertFalse(logs.toString(), logs.stream().anyMatch(l -> l.contains("stopped cleanly")));
    }

    @Test
    public void theLoserOfTheHaltDoesNotReturnBeforeTheWinnerHalts() throws Exception {
        // core PR #131 on CI: on a startup failure the backstop won the halt, the main thread's halt returned at
        // once, main() returned and the JVM exited 0 before the backstop reached Runtime.halt.
        final CountDownLatch backstopInHalter = new CountDownLatch(1);
        final CountDownLatch releaseHalter = new CountDownLatch(1);
        final CountDownLatch mainPastTheLog = new CountDownLatch(1);
        final CountDownLatch mainReturned = new CountDownLatch(1);
        final IntConsumer halter = status -> {
            halts.add(status);
            backstopInHalter.countDown();
            try {
                // the winner is "still halting" until the test releases it
                assertTrue("halter never released", releaseHalter.await(10, TimeUnit.SECONDS));
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        final Consumer<String> log = line -> {
            logs.add(line);
            if (line.contains("closed after FATAL")) {
                // hold main before finish() releases closedLatch: the backstop's tiny grace runs out and it wins
                try {
                    assertTrue("backstop never entered the halter", backstopInHalter.await(10, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                mainPastTheLog.countDown();
            }
        };
        final EngineLifecycle lf = new EngineLifecycle("test-node", log, halter, 1_000, 1);
        final Thread main = new Thread(() -> {
            lf.startupFailed(new IllegalStateException("No external media driver found at /x after 2000ms"));
            mainReturned.countDown();
        }, "test-main");
        main.start();
        assertTrue("backstop never entered the halter", backstopInHalter.await(10, TimeUnit.SECONDS));
        // past the log line, the only place main can park is its losing halt
        assertTrue("main never got past the FATAL log", mainPastTheLog.await(10, TimeUnit.SECONDS));
        // main either returns (the bug) or parks in its losing halt (the fix): wait for one of the two, no sleep
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (main.getState() != Thread.State.WAITING && main.getState() != Thread.State.TERMINATED
                && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        try {
            assertEquals("main returned while the winner had not halted yet", 1, mainReturned.getCount());
            assertEquals("main parks in its losing halt", Thread.State.WAITING, main.getState());
            assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("fatal close exceeded 1 ms")));
        } finally {
            releaseHalter.countDown();
        }
        assertTrue("main returns once the winner's halter returns", mainReturned.await(10, TimeUnit.SECONDS));
        main.join(5_000);
        assertEquals("one halt per process, the backstop's", List.of(1), halts);
    }

    /** A decided restart exits 3 after the close, and a fault recorded first keeps its own status. */
    @Test
    public void aRestartExitsThreeAfterTheClose() {
        final EngineLifecycle lf = lifecycle(1_000, 5_000);
        assertTrue(lf.restart(EngineLifecycle.EXIT_RESTART, "replica re-bootstrap: test"));
        assertTrue(lf.stopRequested());
        assertEquals(EngineLifecycle.Cause.RESTART, lf.cause());
        assertFalse("one stop cause", lf.fatal(EngineLifecycle.EXIT_FATAL, "later"));
        lf.finish();
        assertEquals(List.of(3), halts);
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("closed for a restart")));
        try {
            lifecycle(1_000, 5_000).restart(1, "a fault is not a restart");
            throw new AssertionError("restart(1) accepted");
        } catch (final IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("never 0, 1 or 143"));
        }
    }

    /**
     * After a driver loss another client of the same driver stops its conductor with an unexpected agent termination
     * and then closes itself (unmapping the CnC). Its error handler must not return while the halt is under way: the
     * thread joins the halt instead.
     */
    @Test
    public void unexpectedAgentTerminationAfterADriverLossJoinsTheHaltInsteadOfReturning() throws Exception {
        final CountDownLatch inHalter = new CountDownLatch(1);
        final CountDownLatch releaseHalter = new CountDownLatch(1);
        final EngineLifecycle lf = new EngineLifecycle("test-node", logs::add, status -> {
            halts.add(status);
            inHalter.countDown();
            try {
                releaseHalter.await(10, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, 1_000, 60_000);
        final Thread reporter = new Thread(() -> lf.onError(
                new DriverTimeoutException("MediaDriver keepalive: age=10090ms > timeout=10000ms"), true));
        reporter.start();
        assertTrue("the driver loss reached the halter", inHalter.await(5, TimeUnit.SECONDS));

        final CountDownLatch conductorReturned = new CountDownLatch(1);
        final Thread conductor = new Thread(() -> {
            lf.onError(new AgentTerminationException(), true);
            conductorReturned.countDown();
        });
        conductor.start();
        assertFalse("the terminating client's thread stays in the halt, it never gets to close its client",
                conductorReturned.await(500, TimeUnit.MILLISECONDS));

        releaseHalter.countDown();
        assertTrue(conductorReturned.await(5, TimeUnit.SECONDS));
        reporter.join(5_000);
        assertEquals("one halt per process", List.of(1), halts);
        assertFalse(logs.toString(), logs.stream().anyMatch(l -> l.contains("agent terminated unexpectedly")));
        assertTrue(logs.toString(), logs.stream().anyMatch(l -> l.contains("media driver lost in EXTERNAL driver mode")));
    }

    /**
     * The reporting thread has recorded the driver loss but still waits to print its line (the log stream is busy)
     * when the terminating client's thread arrives and wins the halt: that thread names the driver loss itself.
     */
    @Test(timeout = 20_000)
    public void aThreadThatWinsTheHaltAfterADriverLossNamesTheLoss() throws Exception {
        final CountDownLatch reporterLogging = new CountDownLatch(1);
        final CountDownLatch releaseReporterLog = new CountDownLatch(1);
        final List<String> lines = new java.util.concurrent.CopyOnWriteArrayList<>();
        final List<Integer> halted = new java.util.concurrent.CopyOnWriteArrayList<>();
        final EngineLifecycle lf = new EngineLifecycle("test-node", line -> {
            if (Thread.currentThread().getName().equals("reporter")) {
                reporterLogging.countDown();
                try {
                    releaseReporterLog.await(10, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            lines.add(line);
        }, halted::add, 1_000, 60_000);
        final Thread reporter = new Thread(() -> lf.onError(
                new DriverTimeoutException("MediaDriver keepalive: age=10090ms > timeout=10000ms"), true), "reporter");
        reporter.start();
        assertTrue("the reporter reached its log line", reporterLogging.await(5, TimeUnit.SECONDS));

        final Thread conductor = new Thread(() -> lf.onError(new AgentTerminationException(), true), "conductor");
        conductor.start();
        conductor.join(5_000);
        assertEquals("the conductor won the halt", List.of(1), halted);
        assertTrue("the winner named the driver loss before halting: " + lines, lines.stream().anyMatch(l ->
                l.contains("media driver lost in EXTERNAL driver mode") && l.contains("halting now, no component close")));

        releaseReporterLog.countDown();
        reporter.join(5_000);
    }
}
