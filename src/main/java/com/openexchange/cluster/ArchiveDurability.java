// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.cluster.ConsensusModule;

import java.util.function.Function;

/**
 * The four archive durability settings every profile must carry. None has a default: a missing, empty or malformed
 * value refuses the start, naming the key and the value (exit 78).
 *
 * <ul>
 *   <li>{@value #FILE_SYNC_LEVEL_ENV} ({@value #FILE_SYNC_LEVEL_PROP}): {@code 0}, {@code 1} or {@code 2}, applied to
 *       the archive's file and catalog sync level and to the consensus module's file sync level. The settlement
 *       journal archive runs at {@code max(level, 1)}.</li>
 *   <li>{@value #HOST_RESTART_VERIFY_ENV}: {@code recent} (the newest segments, see the next key) or {@code all} (every
 *       segment of every active recording) is checked after a host restart.</li>
 *   <li>{@value #HOST_RESTART_MIN_SEGMENTS_ENV}: {@code 1..1024}, the number of newest segments {@code recent}
 *       checks at least.</li>
 *   <li>{@value #EVIDENCE_MAX_BYTES_ENV}: {@code 0..2^40}, the bound on the bytes kept as evidence of removed tails.</li>
 * </ul>
 *
 * <p>The environment variable wins over the system property when it is set at all (an empty variable refuses).
 * Aeron's own sync properties may be left unset; when one is set it must equal the level, else the start is refused
 * as inconsistent.</p>
 */
public record ArchiveDurability(int fileSyncLevel, Verify hostRestartVerify, int hostRestartMinSegments,
                                long evidenceMaxBytes) {

    public static final String FILE_SYNC_LEVEL_ENV = "ARCHIVE_FILE_SYNC_LEVEL";
    public static final String FILE_SYNC_LEVEL_PROP = "archive.file.sync.level";
    public static final String HOST_RESTART_VERIFY_ENV = "ARCHIVE_HOST_RESTART_VERIFY";
    public static final String HOST_RESTART_VERIFY_PROP = "archive.host.restart.verify";
    public static final String HOST_RESTART_MIN_SEGMENTS_ENV = "ARCHIVE_HOST_RESTART_MIN_SEGMENTS";
    public static final String HOST_RESTART_MIN_SEGMENTS_PROP = "archive.host.restart.min.segments";
    public static final String EVIDENCE_MAX_BYTES_ENV = "ARCHIVE_EVIDENCE_MAX_BYTES";
    public static final String EVIDENCE_MAX_BYTES_PROP = "archive.evidence.max.bytes";
    /** The environment variables this reader accepts, the names it reads ({@link KitEnv}). */
    public static final java.util.List<String> ACCEPTED_ENV = java.util.List.of(FILE_SYNC_LEVEL_ENV,
            HOST_RESTART_VERIFY_ENV, HOST_RESTART_MIN_SEGMENTS_ENV, EVIDENCE_MAX_BYTES_ENV);

    public static final int MAX_MIN_SEGMENTS = 1024;
    public static final long MAX_EVIDENCE_BYTES = 1L << 40;

    /** Aeron's own properties for the same three levels. */
    static final String[] AERON_SYNC_PROPS = {
        Archive.Configuration.FILE_SYNC_LEVEL_PROP_NAME,
        Archive.Configuration.CATALOG_FILE_SYNC_LEVEL_PROP_NAME,
        ConsensusModule.Configuration.FILE_SYNC_LEVEL_PROP_NAME,
    };

    public enum Verify {
        RECENT("recent"),
        ALL("all");

        private final String text;

        Verify(final String text) {
            this.text = text;
        }

        public String text() {
            return text;
        }
    }

    public ArchiveDurability {
        if (fileSyncLevel < 0 || fileSyncLevel > 2) {
            throw new IllegalArgumentException("file sync level " + fileSyncLevel + " is not 0, 1 or 2");
        }
        if (hostRestartVerify == null) {
            throw new IllegalArgumentException("host restart verify mode is null");
        }
        if (hostRestartMinSegments < 1 || hostRestartMinSegments > MAX_MIN_SEGMENTS) {
            throw new IllegalArgumentException("host restart min segments " + hostRestartMinSegments
                    + " is outside 1.." + MAX_MIN_SEGMENTS);
        }
        if (evidenceMaxBytes < 0 || evidenceMaxBytes > MAX_EVIDENCE_BYTES) {
            throw new IllegalArgumentException("evidence bound " + evidenceMaxBytes + " is outside 0.."
                    + MAX_EVIDENCE_BYTES);
        }
    }

    /** The four settings from the environment and system properties; refuses on any missing or malformed value. */
    public static ArchiveDurability fromEnv() {
        return from(KitEnv.reader(ACCEPTED_ENV), System::getProperty);
    }

    /** As {@link #fromEnv()} on explicit lookups (tests); {@code env} is read only under {@link #ACCEPTED_ENV}. */
    static ArchiveDurability from(final Function<String, String> hostEnv, final Function<String, String> props) {
        final Function<String, String> env = KitEnv.guard(ACCEPTED_ENV, hostEnv);
        final String level = value(env, props, FILE_SYNC_LEVEL_ENV, FILE_SYNC_LEVEL_PROP);
        if (!level.equals("0") && !level.equals("1") && !level.equals("2")) {
            throw invalid(FILE_SYNC_LEVEL_ENV, level, "0, 1 or 2");
        }
        final String verify = value(env, props, HOST_RESTART_VERIFY_ENV, HOST_RESTART_VERIFY_PROP);
        final Verify mode;
        if (verify.equals("recent")) {
            mode = Verify.RECENT;
        } else if (verify.equals("all")) {
            mode = Verify.ALL;
        } else {
            throw invalid(HOST_RESTART_VERIFY_ENV, verify, "recent or all");
        }
        final String segments = value(env, props, HOST_RESTART_MIN_SEGMENTS_ENV, HOST_RESTART_MIN_SEGMENTS_PROP);
        final long m = ArchiveKvFile.parseNonNegative(segments);
        if (m < 1 || m > MAX_MIN_SEGMENTS) {
            throw invalid(HOST_RESTART_MIN_SEGMENTS_ENV, segments, "an integer 1.." + MAX_MIN_SEGMENTS);
        }
        final String evidence = value(env, props, EVIDENCE_MAX_BYTES_ENV, EVIDENCE_MAX_BYTES_PROP);
        final long e = ArchiveKvFile.parseNonNegative(evidence);
        if (e < 0 || e > MAX_EVIDENCE_BYTES) {
            throw invalid(EVIDENCE_MAX_BYTES_ENV, evidence, "an integer 0.." + MAX_EVIDENCE_BYTES);
        }
        final ArchiveDurability d = new ArchiveDurability(level.charAt(0) - '0', mode, (int)m, e);
        for (final String prop : AERON_SYNC_PROPS) {
            final String set = props.apply(prop);
            if (set != null && !set.equals(level)) {
                throw new ArchiveBoot.Refused("ARCHIVE_SETTING_CONFLICT", null, null,
                        "key=" + FILE_SYNC_LEVEL_ENV + " value=" + level + " conflicting_property=" + prop
                                + " property_value=" + set,
                        "remove -D" + prop + " or set it to " + level + "; the profile key decides the level");
            }
        }
        return d;
    }

    private static String value(final Function<String, String> env, final Function<String, String> props,
                                final String envName, final String propName) {
        final String fromEnv = env.apply(envName);
        final String raw = fromEnv != null ? fromEnv : props.apply(propName);
        if (raw == null) {
            throw new ArchiveBoot.Refused("ARCHIVE_SETTING_MISSING", null, null, "key=" + envName
                    + " property=" + propName, "set " + envName + " from the profile; it has no default");
        }
        return raw;
    }

    private static ArchiveBoot.Refused invalid(final String key, final String value, final String expected) {
        return new ArchiveBoot.Refused("ARCHIVE_SETTING_INVALID", null, null,
                "key=" + key + " value='" + value + "' expected=" + expected.replace(' ', '_'),
                "set " + key + " in the profile to " + expected);
    }

    /** The level an archive of {@code role} runs at: the settlement journal never below 1. */
    public int archiveLevel(final ArchiveRole role) {
        return role == ArchiveRole.MATCH_JOURNAL ? Math.max(fileSyncLevel, 1) : fileSyncLevel;
    }

    /** Set the consensus module's file sync level; its default reads the ARCHIVE property, so it is set here. */
    public ConsensusModule.Context apply(final ConsensusModule.Context context) {
        return context.fileSyncLevel(fileSyncLevel);
    }

    /** After the consensus module concluded: its level is this one, else a refusal. */
    public void checkApplied(final ConsensusModule.Context context) {
        if (context.fileSyncLevel() != fileSyncLevel) {
            throw new ArchiveBoot.Refused("ARCHIVE_SETTING_CONFLICT", null, null, "consensus_module_level="
                    + context.fileSyncLevel() + " expected=" + fileSyncLevel, "the consensus module context was"
                    + " changed after the profile level was applied; fix the engine");
        }
    }

    /** The four key=value tokens, for a boot line. */
    public String tokens() {
        return "file_sync_level=" + fileSyncLevel + " host_restart_verify=" + hostRestartVerify.text()
                + " host_restart_min_segments=" + hostRestartMinSegments + " evidence_max_bytes=" + evidenceMaxBytes;
    }
}
