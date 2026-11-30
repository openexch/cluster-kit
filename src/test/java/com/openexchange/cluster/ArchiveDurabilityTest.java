// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.cluster.ConsensusModule;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The four durability settings are required and strict: every missing or malformed value refuses the start with exit
 * 78 naming the key; a contradicting Aeron property refuses as inconsistent; the level reaches the archive, the
 * catalog and the consensus module, and the settlement journal never runs below 1.
 */
public class ArchiveDurabilityTest {

    private static Map<String, String> good() {
        final Map<String, String> env = new HashMap<>();
        env.put(ArchiveDurability.FILE_SYNC_LEVEL_ENV, "0");
        env.put(ArchiveDurability.HOST_RESTART_VERIFY_ENV, "recent");
        env.put(ArchiveDurability.HOST_RESTART_MIN_SEGMENTS_ENV, "2");
        env.put(ArchiveDurability.EVIDENCE_MAX_BYTES_ENV, "268435456");
        return env;
    }

    private static ArchiveDurability parse(final Map<String, String> env, final Map<String, String> props) {
        return ArchiveDurability.from(env::get, props::get);
    }

    private static void assertRefused(final String key, final String value, final String reason) {
        final Map<String, String> env = good();
        if (value == null) {
            env.remove(key);
        } else {
            env.put(key, value);
        }
        try {
            parse(env, Map.of());
            fail(key + "='" + value + "' must refuse");
        } catch (final ArchiveBoot.Refused r) {
            assertEquals(r.line(), reason, r.reason());
            assertEquals(78, r.exitCode());
            assertTrue(r.line(), r.line().contains("key=" + key));
        }
    }

    @Test
    public void everyMissingOrMalformedValueRefusesNamingTheKey() {
        for (final String v : new String[] {"", "3", "-1", "01", " 1", "1 ", "+1", "x"}) {
            assertRefused(ArchiveDurability.FILE_SYNC_LEVEL_ENV, v, "ARCHIVE_SETTING_INVALID");
        }
        assertRefused(ArchiveDurability.FILE_SYNC_LEVEL_ENV, null, "ARCHIVE_SETTING_MISSING");
        for (final String v : new String[] {"", "Recent", "al", "recent "}) {
            assertRefused(ArchiveDurability.HOST_RESTART_VERIFY_ENV, v, "ARCHIVE_SETTING_INVALID");
        }
        assertRefused(ArchiveDurability.HOST_RESTART_VERIFY_ENV, null, "ARCHIVE_SETTING_MISSING");
        for (final String v : new String[] {"", "0", "1025", "02", "-2"}) {
            assertRefused(ArchiveDurability.HOST_RESTART_MIN_SEGMENTS_ENV, v, "ARCHIVE_SETTING_INVALID");
        }
        assertRefused(ArchiveDurability.HOST_RESTART_MIN_SEGMENTS_ENV, null, "ARCHIVE_SETTING_MISSING");
        for (final String v : new String[] {"", "-1", String.valueOf((1L << 40) + 1), "1e6"}) {
            assertRefused(ArchiveDurability.EVIDENCE_MAX_BYTES_ENV, v, "ARCHIVE_SETTING_INVALID");
        }
        assertRefused(ArchiveDurability.EVIDENCE_MAX_BYTES_ENV, null, "ARCHIVE_SETTING_MISSING");
    }

    @Test
    public void goodValuesFromTheEnvironmentOrTheProperties() {
        final Map<String, String> env = good();
        env.put(ArchiveDurability.FILE_SYNC_LEVEL_ENV, "1");
        env.put(ArchiveDurability.HOST_RESTART_VERIFY_ENV, "all");
        env.put(ArchiveDurability.EVIDENCE_MAX_BYTES_ENV, String.valueOf(1L << 40));
        assertEquals(new ArchiveDurability(1, ArchiveDurability.Verify.ALL, 2, 1L << 40), parse(env, Map.of()));

        final Map<String, String> props = new HashMap<>();
        props.put(ArchiveDurability.FILE_SYNC_LEVEL_PROP, "2");
        props.put(ArchiveDurability.HOST_RESTART_VERIFY_PROP, "recent");
        props.put(ArchiveDurability.HOST_RESTART_MIN_SEGMENTS_PROP, "1024");
        props.put(ArchiveDurability.EVIDENCE_MAX_BYTES_PROP, "0");
        assertEquals(new ArchiveDurability(2, ArchiveDurability.Verify.RECENT, 1024, 0), parse(Map.of(), props));

        // an empty environment variable refuses even when the property is set
        final Map<String, String> emptyEnv = new HashMap<>();
        emptyEnv.put(ArchiveDurability.FILE_SYNC_LEVEL_ENV, "");
        try {
            parse(emptyEnv, props);
            fail("an empty variable must refuse");
        } catch (final ArchiveBoot.Refused r) {
            assertEquals("ARCHIVE_SETTING_INVALID", r.reason());
        }
    }

    @Test
    public void aContradictingAeronPropertyRefuses() {
        for (final String prop : ArchiveDurability.AERON_SYNC_PROPS) {
            try {
                parse(good(), Map.of(prop, "1"));
                fail(prop + "=1 against level 0 must refuse");
            } catch (final ArchiveBoot.Refused r) {
                assertEquals("ARCHIVE_SETTING_CONFLICT", r.reason());
                assertTrue(r.line(), r.line().contains("conflicting_property=" + prop));
            }
            assertEquals("an equal value is consistent", 0, parse(good(), Map.of(prop, "0")).fileSyncLevel());
        }
    }

    @Test
    public void theLevelReachesArchiveCatalogAndConsensusModule() throws Exception {
        final ArchiveDurability one = new ArchiveDurability(1, ArchiveDurability.Verify.RECENT, 2, 0);
        final ConsensusModule.Context cm = one.apply(new ConsensusModule.Context());
        assertEquals(1, cm.fileSyncLevel());
        one.checkApplied(cm);
        cm.fileSyncLevel(0);
        try {
            one.checkApplied(cm);
            fail("a changed consensus module level must refuse");
        } catch (final ArchiveBoot.Refused r) {
            assertEquals("ARCHIVE_SETTING_CONFLICT", r.reason());
        }

        try (ArchiveTestSupport a = new ArchiveTestSupport()) {
            a.durability = one;
            final Archive.Context ctx = a.archiveContext();
            ArchiveBoot.prepare(ctx, ArchiveRole.STAGING, one, "t", BuildInfo.unknown(), l -> { },
                    a.options()).close();
            assertEquals(1, ctx.fileSyncLevel());
            assertEquals(1, ctx.catalogFileSyncLevel());
        }

        final ArchiveDurability zero = new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 0);
        assertEquals("the settlement journal never below 1", 1, zero.archiveLevel(ArchiveRole.MATCH_JOURNAL));
        assertEquals(0, zero.archiveLevel(ArchiveRole.MATCH));
        assertEquals(2, new ArchiveDurability(2, ArchiveDurability.Verify.RECENT, 2, 0)
                .archiveLevel(ArchiveRole.MATCH_JOURNAL));
    }
}
