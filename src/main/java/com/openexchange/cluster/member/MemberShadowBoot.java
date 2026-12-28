// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.shadow.ShadowPullSettings;
import io.aeron.cluster.ClusterMember;

import java.util.Map;
import java.util.TreeMap;

/**
 * The boot checks of the snapshot mode, before any Aeron component launches: settings only, no archive is open yet.
 * A refusal is an {@link IllegalArgumentException} with the text; the engine's boot guard names itself and ends the
 * process with the exit code of a refused setting.
 *
 * <ul>
 *   <li>{@link #settings}: every setting of {@link SnapshotModeSettings} is in its range, and shadow mode with a pruner
 *       has the floor, unless {@value #UNCHECKED_PROPERTY} is true (a test-only override). A member that writes images
 *       has the direct memory for {@code SHADOW_PRODUCER_BUFFER_MB}.</li>
 *   <li>{@link #pullSources}: {@code SHADOW_PULL_SOURCES} does not name this node's own archive and spells every
 *       member as the members table does; a source that does not resolve is one CRITICAL line and is kept.</li>
 * </ul>
 */
public final class MemberShadowBoot {

    /** Lets {@code SHADOW_FLOOR_ENABLED=false} through in shadow mode; hosts never set it. */
    public static final String UNCHECKED_PROPERTY = "oxs.shadow.floor.unchecked";

    private MemberShadowBoot() {
    }

    /**
     * Parses the settings, checks them against the pruner and prints the boot lines.
     *
     * @throws IllegalArgumentException the boot is refused, with the text
     */
    public static SnapshotModeSettings settings(final SnapshotModeSettings.Source source, final boolean pruneEnabled) {
        final SnapshotModeSettings settings = SnapshotModeSettings.parse(source);
        refuseShadowSettingsWithoutAMode(source);
        if (settings.mode() == SnapshotMode.SHADOW && pruneEnabled && !settings.floorEnabled()) {
            if (!Boolean.getBoolean(UNCHECKED_PROPERTY)) {
                throw new IllegalArgumentException("SNAPSHOT_MODE=shadow needs ShadowFloor on the pruner or"
                        + " SNAPSHOT_PRUNE_ENABLED=false");
            }
            System.err.println("[BOOT-GUARD] CRITICAL: SNAPSHOT_MODE=shadow with SHADOW_FLOOR_ENABLED=false let through by "
                    + UNCHECKED_PROPERTY + "=true (test only): this node may purge log below a stub it cannot restore");
        }
        if (settings.mode() == SnapshotMode.SHADOW && settings.producerSettings().enabled()) {
            final String tooLarge = settings.producerSettings().bufferRefusal();
            if (tooLarge != null) {
                throw new IllegalArgumentException(tooLarge);
            }
        }
        for (final String line : settings.criticalLines()) {
            System.err.println("[BOOT-GUARD] CRITICAL: " + line);
        }
        for (final String line : settings.warningLines()) {
            System.out.println("[BOOT-GUARD] WARNING: " + line);
        }
        System.out.println("[BOOT-GUARD] snapshotMode=" + settings.mode().text() + " prune=" + pruneEnabled
                + " floor=" + (settings.mode() == SnapshotMode.SHADOW && pruneEnabled
                ? (settings.floorEnabled() ? "wired" : "UNCHECKED-OFF") : "not-needed") + " " + settings);
        return settings;
    }

    /**
     * A host that sets shadow mode's rows and forgot the mode would run without it and say so in one line of its log. An
     * explicit {@code off} is a decision: a member that is switched back keeps its other rows.
     */
    private static void refuseShadowSettingsWithoutAMode(final SnapshotModeSettings.Source source) {
        final SnapshotModeSettings.Key mode = SnapshotModeSettings.Key.SNAPSHOT_MODE;
        if (source.get(mode.name(), mode.property()) != null) {
            return;
        }
        final StringBuilder set = new StringBuilder();
        for (final SnapshotModeSettings.Key key : SnapshotModeSettings.Key.values()) {
            final String value = key.name().startsWith("SHADOW_") ? source.get(key.name(), key.property()) : null;
            if (value != null) {
                set.append(set.isEmpty() ? "" : " ").append(key.name()).append('=').append(value);
            }
        }
        if (!set.isEmpty()) {
            throw new IllegalArgumentException(mode.name() + " is not set, but " + set + (set.indexOf(" ") < 0 ? " is"
                    : " are") + ": set " + mode.name() + "=" + SnapshotMode.SHADOW.text() + " to use them or "
                    + mode.name() + "=" + SnapshotMode.OFF.text() + " to run without");
        }
    }

    /**
     * The own endpoint, then the spelling of every source against the members table.
     *
     * @param ownArchiveEndpoint     {@code host:port} of this node's archive control channel
     * @param memberArchiveEndpoints member id to archive control endpoint as the members table spells it; null skips
     *                               the spelling check
     * @throws IllegalArgumentException the boot is refused, with the text
     */
    public static void pullSources(final SnapshotModeSettings settings, final String ownArchiveEndpoint,
                                   final Map<Integer, String> memberArchiveEndpoints) {
        final ShadowPullSettings ps = settings.pullSettingsFor(ownArchiveEndpoint);
        if (memberArchiveEndpoints != null && ps.enabled()) {
            final ShadowPullSettings.SpellingCheck check = ps.checkSpelling(memberArchiveEndpoints);
            for (final String line : check.criticalLines()) {
                System.err.println("[BOOT-GUARD] CRITICAL: " + line);
            }
            System.out.println("[BOOT-GUARD] " + check.bootLine());
        }
    }

    /** The members table of a {@code clusterMembers} string: member id to its archive control endpoint. */
    public static Map<Integer, String> memberArchiveEndpoints(final String clusterMembers) {
        final Map<Integer, String> out = new TreeMap<>();
        if (clusterMembers == null || clusterMembers.isBlank()) {
            return out;
        }
        for (final ClusterMember m : ClusterMember.parse(clusterMembers)) {
            out.put(m.id(), m.archiveEndpoint());
        }
        return out;
    }

    /** {@code host:port} of an {@code aeron:udp?endpoint=host:port} channel, or null. */
    public static String endpointOf(final String channel) {
        if (channel == null) {
            return null;
        }
        final String key = "endpoint=";
        final int at = channel.indexOf(key);
        if (at < 0) {
            return null;
        }
        final int end = channel.indexOf('|', at);
        return channel.substring(at + key.length(), end < 0 ? channel.length() : end);
    }
}
