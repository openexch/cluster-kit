// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.journal.JournalRetention;
import com.openexchange.cluster.shadow.ShadowProducerSettings;
import com.openexchange.cluster.shadow.ShadowPullSettings;
import com.openexchange.cluster.testkit.NeverSchedulesScan;
import com.openexchange.cluster.time.ClusterTimeUnitSetting;
import org.junit.After;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The kit's list of the environment variables it accepts is the list its readers read: no class but {@link KitEnv}
 * touches the environment, every reader reads exactly the names it declares (a name it does not declare throws), and
 * every declared list is in {@link KitSettings#accepted}.
 */
public class KitSettingsTest {

    private static final String KIT_ENV = "com/openexchange/cluster/KitEnv";
    private static final String[] JOURNALS = {"orders", "money"};

    /** A valid value for every name the kit accepts, so each reader reads all of its names and succeeds. */
    private static final Map<String, String> VALUES = values();

    private final Set<String> read = new LinkedHashSet<>();
    private final Function<String, String> recording = name -> {
        read.add(name);
        return VALUES.get(name);
    };

    @After
    public void restore() {
        KitEnv.replace(null);
    }

    @Test
    public void noClassButKitEnvReadsTheEnvironment() {
        final NeverSchedulesScan.Rules getenv = new NeverSchedulesScan.Rules(Set.of(), List.of(), Set.of(),
                Map.of("java/lang/System", Set.of("getenv")), Map.of(), Map.of());
        final NeverSchedulesScan.Report others = NeverSchedulesScan.scanDirectory(main(),
                n -> !is(n, KIT_ENV), getenv);
        assertTrue("scanned " + others.classesScanned(), others.classesScanned() > 100);
        assertTrue("System.getenv outside KitEnv: " + others.findings(), others.clean());
        // positive control: the scan sees KitEnv's own read, the method reference included
        final NeverSchedulesScan.Report own = NeverSchedulesScan.scanDirectory(main(), n -> is(n, KIT_ENV), getenv);
        assertFalse("the scan must see KitEnv's System.getenv", own.clean());
    }

    @Test
    public void everyClassThatReadsThroughKitEnvIsADeclaredReader() {
        final NeverSchedulesScan.Rules usesKitEnv = new NeverSchedulesScan.Rules(Set.of(KIT_ENV), List.of(), Set.of(),
                Map.of(), Map.of(), Map.of());
        final Set<String> users = new TreeSet<>();
        for (final NeverSchedulesScan.Finding f : NeverSchedulesScan.scanDirectory(main(),
                n -> !is(n, KIT_ENV), usesKitEnv).findings()) {
            users.add(topLevel(f.className()));
        }
        final Set<String> allowed = new TreeSet<>();
        for (final Class<?> reader : KitSettings.readers().keySet()) {
            allowed.add(topLevel(internal(reader)));
        }
        // named by the engine's AuthPolicy (AuthPolicy.envNames), not the kit's own list
        allowed.add(internal(AuthKeyTable.class));
        allowed.add(internal(ClusterCredentials.class));
        allowed.add(internal(BundleCapture.class));
        // the names set in the environment, for the refusal of unknown ones; reads no value
        allowed.add(internal(UnknownSettings.class));
        final Set<String> undeclared = new TreeSet<>(users);
        undeclared.removeAll(allowed);
        assertTrue("classes read the environment through KitEnv without a list in KitSettings.readers: " + undeclared,
                undeclared.isEmpty());
        assertTrue("the scan must see the readers: " + users, users.size() >= 15);
    }

    @Test
    public void everyDeclaredListIsAReaderOfKitSettings() throws Exception {
        final Map<Class<?>, List<String>> readers = KitSettings.readers();
        final List<String> missing = new ArrayList<>();
        int declared = 0;
        try (Stream<Path> files = Files.walk(main())) {
            for (final Path file : (Iterable<Path>) files.filter(f -> f.toString().endsWith(".class"))::iterator) {
                final String name = main().relativize(file).toString().replace('\\', '/').replace('/', '.')
                        .replaceAll("\\.class$", "");
                final Class<?> type = Class.forName(name, false, KitSettingsTest.class.getClassLoader());
                final Field field;
                try {
                    field = type.getDeclaredField("ACCEPTED_ENV");
                } catch (final NoSuchFieldException e) {
                    continue;
                }
                declared++;
                assertTrue(name + ".ACCEPTED_ENV is public static final", Modifier.isPublic(field.getModifiers())
                        && Modifier.isStatic(field.getModifiers()) && Modifier.isFinal(field.getModifiers()));
                if (!field.get(null).equals(readers.get(type))) {
                    missing.add(name);
                }
            }
        }
        assertTrue("an ACCEPTED_ENV that is not in KitSettings.readers: " + missing, missing.isEmpty());
        // every reader but JournalRetention.Settings (its names follow the journals: acceptedEnv(journals))
        assertEquals(readers.size() - 1, declared);
    }

    @Test
    public void everyReaderReadsExactlyTheNamesItDeclares() {
        KitEnv.replace(recording);
        final Map<Class<?>, Runnable> drives = new LinkedHashMap<>();
        drives.put(ArchiveDurability.class, ArchiveDurability::fromEnv);
        drives.put(ClusterPorts.class, ClusterPorts::readStride);
        drives.put(ClusterTimeUnitSetting.class, ClusterTimeUnitSetting::fromEnv);
        drives.put(ConsensusChannel.class, () -> {
            ConsensusChannel.fromEnvironment();
            ConsensusChannel.parse(recording);
        });
        drives.put(EngineLifecycle.class, () -> {
            EngineLifecycle.shutdownTimeoutMs();
            EngineLifecycle.fatalExitGraceMs();
            EngineLifecycle.driverWaitMs();
            EngineLifecycle.quorumWaitMs();
            EngineLifecycle.rejoinWaitMs();
            EngineLifecycle.rejoinPeerWindowMs();
            EngineLifecycle.leaderElectWaitMs();
            EngineLifecycle.catchupRefusals();
            EngineLifecycle.catchupRefusalWaitMs();
        });
        drives.put(JournalRetention.Settings.class, () -> {
            JournalRetention.Settings.fromEnv(JOURNALS);
            JournalRetention.Settings.parse((env, prop) -> recording.apply(env), JOURNALS);
        });
        drives.put(LogExtent.class, LogExtent::probeTimeoutMs);
        drives.put(NodeEndpoint.class, NodeEndpoint::httpCpuSet);
        drives.put(OffBoxWatermark.class, () -> {
            OffBoxWatermark.modeSetting();
            OffBoxWatermark.alarmBytesSetting();
            OffBoxWatermark.staleMsSetting();
        });
        drives.put(PeerReachability.class, () -> {
            PeerReachability.probeTermLength();
            PeerReachability.probeStreamId();
        });
        drives.put(ShadowProducerSettings.class, () -> ShadowProducerSettings.parse(recording));
        drives.put(ShadowPullSettings.class, () -> ShadowPullSettings.parse(recording, null));
        drives.put(SnapshotCadence.class, () -> {
            SnapshotCadence.fromEnv();
            SnapshotCadence.booleanFromEnv(SnapshotCadence.PRUNE_ENABLED_ENV, SnapshotCadence.PRUNE_ENABLED_PROP,
                    true);
        });
        drives.put(SnapshotLogPruner.class, () -> {
            SnapshotLogPruner.floorModeSetting();
            SnapshotLogPruner.checkSettings();
        });

        final Map<Class<?>, List<String>> readers = KitSettings.readers(JOURNALS);
        assertEquals("a drive for every reader of KitSettings", readers.keySet(), drives.keySet());
        for (final Map.Entry<Class<?>, Runnable> drive : drives.entrySet()) {
            read.clear();
            drive.getValue().run();
            final Set<String> expected = new TreeSet<>(readers.get(drive.getKey()));
            if (drive.getKey() == SnapshotLogPruner.class) {
                // checkSettings also checks the probe timeout and the off-box settings, read by their own readers
                expected.addAll(LogExtent.ACCEPTED_ENV);
                expected.addAll(OffBoxWatermark.ACCEPTED_ENV);
            }
            assertEquals(drive.getKey().getName() + " reads exactly its ACCEPTED_ENV", expected,
                    new TreeSet<>(read));
        }
    }

    @Test
    public void aReadOfAnUndeclaredNameIsRefused() {
        KitEnv.replace(recording);
        try {
            KitEnv.get(List.of("CLUSTER_PORT_STRIDE"), "CLUSTER_PORT_STRIDES");
            fail("an undeclared name was read");
        } catch (final IllegalStateException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("CLUSTER_PORT_STRIDES is read but its reader does not"
                    + " declare it"));
        }
        try {
            KitEnv.guard(List.of("A_B"), name -> "x").apply("A_C");
            fail("an undeclared name was read through a host lookup");
        } catch (final IllegalStateException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("A_C"));
        }
        try {
            SnapshotCadence.booleanFromEnv("SNAPSHOT_PRUNE", "snapshot.prune", true);
            fail("SnapshotCadence read a name it does not declare");
        } catch (final IllegalStateException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("SNAPSHOT_PRUNE "));
        }
        assertTrue("nothing undeclared reached the environment: " + read, read.isEmpty());
    }

    @Test
    public void acceptedIsTheSortedUnionOfTheReaders() {
        final Set<String> accepted = KitSettings.accepted(JOURNALS);
        assertEquals(VALUES.keySet(), accepted);
        assertEquals(new ArrayList<>(new TreeSet<>(accepted)), new ArrayList<>(accepted));
        assertTrue(accepted.contains("JOURNAL_RETENTION_REQUIRED_READERS_MONEY"));
        assertFalse(KitSettings.accepted().contains("JOURNAL_RETENTION_ORDERS"));
        assertTrue(KitSettings.accepted().contains(JournalRetention.Settings.POLL_MS_ENV));
        // the engine's own names stay the engine's
        assertFalse(accepted.contains("CORE_AUTH_CREDENTIAL"));
        try {
            accepted.add("X_Y");
            fail("accepted() must be unmodifiable");
        } catch (final UnsupportedOperationException expected) {
            // the list is the readers', not a caller's
        }
        System.out.println("GREEN kit settings: " + KitSettings.accepted().size() + " names without journals, "
                + accepted.size() + " with " + String.join(",", JOURNALS) + ": " + accepted);
    }

    private static Map<String, String> values() {
        final Map<String, String> v = new HashMap<>();
        v.put(ArchiveDurability.FILE_SYNC_LEVEL_ENV, "0");
        v.put(ArchiveDurability.HOST_RESTART_VERIFY_ENV, "all");
        v.put(ArchiveDurability.HOST_RESTART_MIN_SEGMENTS_ENV, "1");
        v.put(ArchiveDurability.EVIDENCE_MAX_BYTES_ENV, "0");
        v.put(ClusterPorts.STRIDE_ENV, "0");
        v.put(ClusterTimeUnitSetting.ENV, "us");
        v.put(ConsensusChannel.SETTING, "1m");
        v.put(EngineLifecycle.SHUTDOWN_TIMEOUT_ENV, "4000");
        v.put(EngineLifecycle.FATAL_EXIT_GRACE_ENV, "5000");
        v.put(EngineLifecycle.DRIVER_WAIT_ENV, "30000");
        v.put(EngineLifecycle.QUORUM_WAIT_ENV, "120000");
        v.put(EngineLifecycle.REJOIN_WAIT_ENV, "60000");
        v.put(EngineLifecycle.REJOIN_PEER_WINDOW_ENV, "10000");
        v.put(EngineLifecycle.LEADER_ELECT_WAIT_ENV, "300000");
        v.put(EngineLifecycle.CATCHUP_REFUSALS_ENV, "3");
        v.put(EngineLifecycle.CATCHUP_REFUSAL_WAIT_ENV, "30000");
        for (final String journal : JOURNALS) {
            final String upper = journal.toUpperCase(java.util.Locale.ROOT);
            v.put(JournalRetention.Settings.MODE_ENV_PREFIX + upper, "report");
            v.put(JournalRetention.Settings.REQUIRED_ENV_PREFIX + upper, JournalRetention.Settings.NO_READERS);
        }
        v.put(JournalRetention.Settings.POLL_MS_ENV, "60000");
        v.put(JournalRetention.Settings.PASS_TIMEOUT_MS_ENV, "10000");
        v.put(JournalRetention.Settings.ALARM_BYTES_ENV, "2147483648");
        v.put(JournalRetention.Settings.STALE_MS_ENV, "3600000");
        v.put(LogExtent.PROBE_TIMEOUT_ENV, "5000");
        v.put(NodeEndpoint.HTTP_CPU_SET_ENV, "0");
        v.put(OffBoxWatermark.MODE_ENV, "off");
        v.put(OffBoxWatermark.ALARM_BYTES_ENV, "2147483648");
        v.put(OffBoxWatermark.STALE_MS_ENV, "3600000");
        v.put(PeerReachability.PROBE_TERM_LENGTH_ENV, "65536");
        v.put(PeerReachability.PROBE_STREAM_ID_ENV, "4306");
        v.put(ShadowProducerSettings.PRODUCER, "designated-follower");
        v.put(ShadowProducerSettings.TERM_LENGTH, "4m");
        v.put(ShadowProducerSettings.BUFFER_MB, "512");
        v.put(ShadowProducerSettings.CONNECT_TIMEOUT_MS, "10000");
        v.put(ShadowProducerSettings.OFFER_TIMEOUT_MS, "30000");
        v.put(ShadowProducerSettings.RECORD_TIMEOUT_MS, "60000");
        v.put(ShadowProducerSettings.WINDOW_BUDGET_PCT, "50");
        v.put(ShadowProducerSettings.SERIALIZE_ESTIMATE_MS, "1000");
        v.put(ShadowProducerSettings.RATE_WINDOW_MS, "10000");
        v.put(ShadowPullSettings.SOURCES, "10.0.0.7:9302");
        v.put(ShadowPullSettings.PERIOD_MS, "5000");
        v.put(ShadowPullSettings.STARTUP_WAIT_MS, "60000");
        v.put(ShadowPullSettings.TIMEOUT_MS, "120000");
        v.put(ShadowPullSettings.RETRY_BACKOFF_MS, "5000");
        v.put(ShadowPullSettings.MAX_INFLIGHT, "1");
        v.put(ShadowPullSettings.KINDS, "ALIGNED");
        v.put(ShadowPullSettings.REPLICATION_ENDPOINT, "10.0.0.8:9310");
        v.put(ShadowPullSettings.RESPONSE_ENDPOINT, "10.0.0.8:9311");
        v.put(SnapshotCadence.LOG_BYTES_ENV, "1073741824");
        v.put(SnapshotCadence.INTERVAL_MINUTES_ENV, "5");
        v.put(SnapshotCadence.STANDBY_INTERVAL_MINUTES_ENV, "15");
        v.put(SnapshotCadence.PRUNE_ENABLED_ENV, "true");
        v.put(SnapshotLogPruner.FLOOR_MODE_ENV, "apply");
        v.put(SnapshotLogPruner.MEMBER_WAIT_MS_ENV, "1800000");
        v.put(SnapshotLogPruner.MEMBER_WAIT_BYTES_ENV, "2147483648");
        v.put(SnapshotLogPruner.RECHECK_MAX_MS_ENV, "60000");
        return Map.copyOf(v);
    }

    private static Path main() {
        try {
            return Path.of(KitEnv.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        } catch (final URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String internal(final Class<?> type) {
        return type.getName().replace('.', '/');
    }

    private static String topLevel(final String internalName) {
        final int dollar = internalName.indexOf('$');
        return dollar < 0 ? internalName : internalName.substring(0, dollar);
    }

    private static boolean is(final String name, final String cls) {
        return name.equals(cls) || name.startsWith(cls + "$");
    }
}
