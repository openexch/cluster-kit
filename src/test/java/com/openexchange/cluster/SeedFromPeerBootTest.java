// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.RecordingLog;
import org.agrona.IoUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The member side of a seed with real {@code recording.log} files: the boot states one by one, the write's
 * two files and its rename, and {@link SeedFromPeer#afterReplication} renaming only once Aeron's snapshot entries
 * exist.
 */
public class SeedFromPeerBootTest {

    private File root;
    private File clusterDir;

    @Before
    public void setUp() throws IOException {
        root = Files.createTempDirectory("kit-seed-boot-").toFile();
        clusterDir = new File(new File(root, "member2"), "cluster");
    }

    @After
    public void tearDown() {
        IoUtil.delete(root, true);
    }

    private static SeedRecord seed() {
        return SeedRecordTest.sample().forTarget(2, "localhost:9104");
    }

    private void writeSeed() throws IOException {
        SeedFromPeer.checkTarget(clusterDir, new File(clusterDir.getParentFile(), "archive"), 2, seed());
        SeedFromPeer.write(clusterDir, seed());
    }

    /** What Aeron appends after replicating the group (services first, the consensus module last). */
    private void appendReplicated(final SeedRecord r) {
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            for (int i = r.snapshots().size() - 1; i >= 0; i--) {
                final SeedRecord.Snapshot s = r.snapshots().get(i);
                log.appendSnapshot(100 + i, r.leadershipTermId(), r.termBaseLogPosition(), r.logPosition(),
                        r.timestamp(), s.serviceId());
            }
        }
    }

    /** What Aeron appends at the seeded member's first election: the term naming its own log recording. */
    private void appendTerm() {
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            log.appendTerm(7, 4, 2_000_000, 1_764_000_100_000L);
        }
    }

    private String refusal(final int member, final int cluster) {
        return assertThrows(SeedFromPeer.Refused.class, () -> SeedFromPeer.checkBoot(clusterDir, member, cluster))
                .getMessage();
    }

    @Test
    public void anEmptyOrOrdinaryDirectoryIsNone() {
        assertEquals(SeedFromPeer.BootState.NONE, SeedFromPeer.checkBoot(clusterDir, 2, 0));
        assertTrue(clusterDir.mkdirs());
        try (RecordingLog log = new RecordingLog(clusterDir, true)) {
            log.appendTerm(0, 0, 0, 0);
        }
        assertEquals(SeedFromPeer.BootState.NONE, SeedFromPeer.checkBoot(clusterDir, 2, 0));
    }

    @Test
    public void aWrittenSeedIsPendingForItsMemberOnly() throws IOException {
        writeSeed();
        assertTrue(new File(clusterDir, SeedFromPeer.SEED_FILE).isFile());
        assertEquals(seed(), SeedRecord.parse(Files.readString(new File(clusterDir, SeedFromPeer.SEED_FILE).toPath(),
                StandardCharsets.US_ASCII), true));
        assertFalse(SeedFromPeer.tempDir(clusterDir).exists());
        final List<RecordingLog.Entry> entries = new ArrayList<>();
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            entries.addAll(log.entries());
        }
        assertEquals(2, entries.size());
        assertEquals("services first, the consensus module last", 0, entries.get(0).serviceId);
        assertEquals(-1, entries.get(1).serviceId);
        for (final RecordingLog.Entry e : entries) {
            assertEquals(RecordingLog.ENTRY_TYPE_STANDBY_SNAPSHOT, e.type);
            assertEquals("localhost:9104", e.archiveEndpoint);
            assertEquals(1_048_576, e.logPosition);
            assertEquals(1_764_000_000_000L, e.timestamp);
        }

        assertEquals(SeedFromPeer.BootState.PENDING, SeedFromPeer.checkBoot(clusterDir, 2, 0));
        assertTrue(refusal(1, 0), refusal(1, 0).contains("is for cluster 0 member 2; this is cluster 0 member 1"));
        assertTrue(refusal(2, 5), refusal(2, 5).contains("this is cluster 5 member 2"));
    }

    @Test
    public void standbyEntriesWithoutASeedFileAreRefused() throws IOException {
        writeSeed();
        Files.delete(new File(clusterDir, SeedFromPeer.SEED_FILE).toPath());
        final String why = refusal(2, 0);
        assertTrue(why, why.contains("2 STANDBY_SNAPSHOT recording-log entries") && why.contains("without a seed file"));
    }

    @Test
    public void aSeedThatDisagreesWithRecordingLogIsRefused() throws IOException {
        writeSeed();
        // another endpoint in recording.log than in the seed file (tampered, or another write's)
        IoUtil.delete(new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME), false);
        try (RecordingLog log = new RecordingLog(clusterDir, true)) {
            for (final SeedRecord.Snapshot s : seed().snapshots()) {
                log.appendStandbySnapshot(s.recordingId(), 3, 524_288, 1_048_576, 1_764_000_000_000L, s.serviceId(),
                        "localhost:9105");
            }
        }
        final String why = refusal(2, 0);
        assertTrue(why, why.contains("differ from " + SeedFromPeer.SEED_FILE));
    }

    @Test
    public void aPendingSeedWithOtherEntriesIsRefused() throws IOException {
        writeSeed();
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            log.appendTerm(7, 4, 0, 0);
        }
        final String why = refusal(2, 0);
        assertTrue(why, why.contains("a failed seed attempt left state behind; wipe the member and seed again"));
    }

    @Test
    public void anInvalidOrDoubledSeedFileIsRefused() throws IOException {
        writeSeed();
        final File f = new File(clusterDir, SeedFromPeer.SEED_FILE);
        final String text = Files.readString(f.toPath(), StandardCharsets.US_ASCII);
        Files.writeString(f.toPath(), text.replace("log_position=1048576", "log_position=1048577"),
                StandardCharsets.US_ASCII);
        assertTrue(refusal(2, 0), refusal(2, 0).contains("is not a valid seed record"));
        Files.writeString(f.toPath(), text, StandardCharsets.US_ASCII);
        Files.writeString(new File(clusterDir, SeedFromPeer.APPLIED_FILE).toPath(), text, StandardCharsets.US_ASCII);
        assertTrue(refusal(2, 0), refusal(2, 0).contains("both"));
    }

    @Test
    public void afterReplicationRenamesOnlyOnceTheSnapshotIsLocal() throws IOException {
        writeSeed();
        // Aeron failed to replicate: no SNAPSHOT entry, no image
        final String why = assertThrows(SeedFromPeer.Refused.class,
                () -> SeedFromPeer.afterReplication(clusterDir, 2, false)).getMessage();
        assertTrue(why, why.contains("was not replicated (no local snapshot of service(s) [-1, 0])"));
        assertTrue(new File(clusterDir, SeedFromPeer.SEED_FILE).exists());
        assertFalse(new File(clusterDir, SeedFromPeer.APPLIED_FILE).exists());

        appendReplicated(seed());
        // entries but no image handed to the service: still refused
        assertTrue(assertThrows(SeedFromPeer.Refused.class,
                () -> SeedFromPeer.afterReplication(clusterDir, 2, false)).getMessage()
                .contains("no snapshot image was handed to the service"));
        // a member that is not the seed's target
        assertThrows(SeedFromPeer.Refused.class, () -> SeedFromPeer.afterReplication(clusterDir, 1, true));

        // a pending seed with snapshot entries is not bootable a second time as pending (it is half-way)
        assertTrue(refusal(2, 0).contains("wipe the member and seed again"));

        assertTrue(SeedFromPeer.afterReplication(clusterDir, 2, true));
        assertFalse(new File(clusterDir, SeedFromPeer.SEED_FILE).exists());
        assertTrue(new File(clusterDir, SeedFromPeer.APPLIED_FILE).exists());
        // applied, but no election since: recording.log names none of the log recorded since the seed
        assertTrue(refusal(2, 0), refusal(2, 0).contains("has no TERM entry yet"));
        appendTerm();
        assertEquals(SeedFromPeer.BootState.APPLIED, SeedFromPeer.checkBoot(clusterDir, 2, 0));
        // applied once: the next start does nothing
        assertFalse(SeedFromPeer.afterReplication(clusterDir, 2, true));
    }

    @Test
    public void anAppliedSeedWithoutACoveringSnapshotIsRefused() throws IOException {
        writeSeed();
        appendReplicated(seed());
        assertTrue(SeedFromPeer.afterReplication(clusterDir, 2, true));
        // the local snapshots below the seed's position (a hand edit, or a recording.log from elsewhere)
        IoUtil.delete(new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME), false);
        final SeedRecord r = seed();
        try (RecordingLog log = new RecordingLog(clusterDir, true)) {
            for (int i = r.snapshots().size() - 1; i >= 0; i--) {
                final SeedRecord.Snapshot s = r.snapshots().get(i);
                log.appendStandbySnapshot(s.recordingId(), r.leadershipTermId(), r.termBaseLogPosition(),
                        r.logPosition(), r.timestamp(), s.serviceId(), r.sourceArchiveEndpoint());
            }
            for (int i = r.snapshots().size() - 1; i >= 0; i--) {
                log.appendSnapshot(200 + i, r.leadershipTermId(), r.termBaseLogPosition(), r.logPosition() - 64,
                        r.timestamp(), r.snapshots().get(i).serviceId());
            }
        }
        appendTerm();
        final String why = refusal(2, 0);
        assertTrue(why, why.contains("no valid local snapshot of service"));
    }

    @Test
    public void theWriteRefusesANonEmptyStateDir() throws IOException {
        final File archiveDir = new File(clusterDir.getParentFile(), "archive");
        assertTrue(archiveDir.mkdirs());
        Files.writeString(new File(archiveDir, "archive.catalog").toPath(), "x");
        String why = assertThrows(SeedFromPeer.Refused.class,
                () -> SeedFromPeer.checkTarget(clusterDir, archiveDir, 2, seed())).getMessage();
        assertTrue(why, why.contains("a non-empty state dir: " + archiveDir));
        IoUtil.delete(archiveDir, false);
        assertTrue(clusterDir.mkdirs());
        Files.writeString(new File(clusterDir, "recording.log").toPath(), "");
        why = assertThrows(SeedFromPeer.Refused.class,
                () -> SeedFromPeer.checkTarget(clusterDir, archiveDir, 2, seed())).getMessage();
        assertTrue(why, why.contains("a non-empty state dir: " + clusterDir));
        // the target is the source
        IoUtil.delete(clusterDir, false);
        why = assertThrows(SeedFromPeer.Refused.class,
                () -> SeedFromPeer.checkTarget(clusterDir, archiveDir, 1, seed())).getMessage();
        assertTrue(why, why.contains("is the source member"));
        // a leftover temp dir from an interrupted write
        assertTrue(SeedFromPeer.tempDir(clusterDir).mkdirs());
        why = assertThrows(SeedFromPeer.Refused.class,
                () -> SeedFromPeer.checkTarget(clusterDir, archiveDir, 2, seed())).getMessage();
        assertTrue(why, why.contains("a previous write left"));
        // an empty cluster dir is replaced by the write
        IoUtil.delete(SeedFromPeer.tempDir(clusterDir), false);
        assertTrue(clusterDir.mkdirs());
        SeedFromPeer.checkTarget(clusterDir, archiveDir, 2, seed());
        SeedFromPeer.write(clusterDir, seed());
        assertEquals(SeedFromPeer.BootState.PENDING, SeedFromPeer.checkBoot(clusterDir, 2, 0));
    }
}
