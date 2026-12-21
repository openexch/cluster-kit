// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.journal.JournalRetention;
import com.openexchange.cluster.shadow.ShadowProducerSettings;
import com.openexchange.cluster.shadow.ShadowPullSettings;
import com.openexchange.cluster.time.ClusterTimeUnitSetting;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * Every environment variable the kit reads in an engine process, from the readers' own lists: each reader declares
 * the names it accepts ({@code ACCEPTED_ENV}) and reads only through them ({@link KitEnv}), so this union is exactly
 * what the kit's readers read. A process unions it with its own names for its package manifest and its
 * {@link UnknownSettings} prefixes.
 *
 * <p>Not here: the key table and credential variables, which the engine names in its
 * {@link com.openexchange.cluster.auth.AuthPolicy} ({@code AuthPolicy.envNames()}), and the replica settings, which
 * the host parses itself ({@code ReplicaConfig}).</p>
 */
public final class KitSettings {

    private KitSettings() {
    }

    /**
     * Each reader's list, by reader.
     *
     * @param journals the journals whose retention settings the process reads ({@link JournalRetention.Settings})
     */
    public static Map<Class<?>, List<String>> readers(final String... journals) {
        final Map<Class<?>, List<String>> out = new LinkedHashMap<>();
        out.put(ArchiveDurability.class, ArchiveDurability.ACCEPTED_ENV);
        out.put(ClusterPorts.class, ClusterPorts.ACCEPTED_ENV);
        out.put(ClusterTimeUnitSetting.class, ClusterTimeUnitSetting.ACCEPTED_ENV);
        out.put(ConsensusChannel.class, ConsensusChannel.ACCEPTED_ENV);
        out.put(EngineLifecycle.class, EngineLifecycle.ACCEPTED_ENV);
        out.put(JournalRetention.Settings.class, JournalRetention.Settings.acceptedEnv(journals));
        out.put(LogExtent.class, LogExtent.ACCEPTED_ENV);
        out.put(NodeEndpoint.class, NodeEndpoint.ACCEPTED_ENV);
        out.put(OffBoxWatermark.class, OffBoxWatermark.ACCEPTED_ENV);
        out.put(PeerReachability.class, PeerReachability.ACCEPTED_ENV);
        out.put(ShadowProducerSettings.class, ShadowProducerSettings.ACCEPTED_ENV);
        out.put(ShadowPullSettings.class, ShadowPullSettings.ACCEPTED_ENV);
        out.put(SnapshotCadence.class, SnapshotCadence.ACCEPTED_ENV);
        out.put(SnapshotLogPruner.class, SnapshotLogPruner.ACCEPTED_ENV);
        return Collections.unmodifiableMap(out);
    }

    /**
     * The union of {@link #readers}: every environment variable the kit reads in a process that reads the retention
     * settings of {@code journals} (none: the node-wide journal retention settings only). Sorted, unique.
     */
    public static SortedSet<String> accepted(final String... journals) {
        final TreeSet<String> names = new TreeSet<>();
        for (final List<String> list : readers(journals).values()) {
            names.addAll(list);
        }
        return Collections.unmodifiableSortedSet(names);
    }
}
