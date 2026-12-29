// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.client.ClusterEvent;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The rule, its live guard, its mark and its start, on recording logs written with the library. */
public class DroppedEntriesTest {
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();
    private File dir;
    private final List<DroppedEntries.Finding> found = new ArrayList<>();
    private final List<String> log = new ArrayList<>();
    private final List<String> unwritten = new ArrayList<>();
    private DroppedEntries guard;

    @Before
    public void setUp() throws Exception {
        dir = folder.newFolder("cluster");
        try (RecordingLog r = new RecordingLog(dir, true)) {
            r.appendTerm(7, 3, 0, 1);
        }
        guard = nextProcess();
    }

    /** A member's guard on the same directory, as a start makes one. */
    private DroppedEntries nextProcess() {
        return new DroppedEntries(dir, SystemNanoClock.INSTANCE, found::add, unwritten::add, log::add);
    }

    private void term(final long id, final long base) {
        try (RecordingLog r = new RecordingLog(dir, false)) {
            r.appendTerm(7, id, base, 1);
        }
    }

    private void end(final long id, final long position) {
        try (RecordingLog r = new RecordingLog(dir, false)) {
            r.commitLogPosition(id, position);
        }
    }

    private void snapshot(final long term, final long position, final long recording) {
        try (RecordingLog r = new RecordingLog(dir, false)) {
            r.appendSnapshot(recording, term, 0, position, 1, 0);
            r.appendSnapshot(recording + 1, term, 0, position, 1, -1);
        }
    }

    private static ClusterEvent cutReport() {
        return new ClusterEvent("Truncating Cluster Log - memberId=0 state=CANVASS newPosition=1");
    }

    private void lead(final long applied) {
        guard.newTerm(3, 0, 96);
        guard.entry(applied);
    }

    // ------------------------------------------------------------------------------------------------ the rule

    @Test
    public void theBaseOfALaterTermIsTheBound() {
        lead(1000);
        term(4, 1000);
        guard.check();
        assertNull("equal is the ordinary end", guard.finding());
        term(5, 992);
        assertThrows(DroppedEntries.Stop.class, guard::check);
        assertEquals(new DroppedEntries.Finding(3, 1000, 5, 992), guard.finding());
        assertEquals(1, found.size());
    }

    @Test
    public void anEarlierTermIsStillComparedAfterTheServiceWentOn() {
        lead(1000);
        guard.newTerm(6, 1000, 1096);
        guard.entry(5000);
        guard.check();
        term(4, 960);
        assertThrows(DroppedEntries.Stop.class, guard::check);
        assertEquals(new DroppedEntries.Finding(3, 1000, 4, 960), guard.finding());
    }

    @Test
    public void aTermEventBelowTheAppliedPositionNeedsNoFile() {
        lead(1000);
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(4, 960, 1056));
        assertEquals(new DroppedEntries.Finding(3, 1000, 4, 960), guard.finding());
    }

    @Test
    public void nothingIsAppliedOrTakenAfterAFinding() {
        lead(1000);
        term(4, 960);
        assertThrows(DroppedEntries.Stop.class, guard::check);
        assertThrows(DroppedEntries.Stop.class, () -> guard.entry(1100));
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(5, 2000, 2096));
        assertThrows(DroppedEntries.Stop.class, guard::check);
        assertEquals("the reaction runs once", 1, found.size());
    }

    // ------------------------------------------------------------------------------------ the report of a cut

    @Test
    public void aReportedCutBelowAppliedIsFoundBeforeTheLaterTermIsFiled() {
        lead(1000);
        end(3, 960);
        guard.check();
        assertNull("without the report an end says nothing", guard.finding());
        assertTrue(guard.onError(cutReport()));
        assertThrows(DroppedEntries.Stop.class, () -> guard.entry(1100));
        assertEquals(960, guard.finding().base());
    }

    @Test
    public void aReportedCutAtAppliedIsOrdinary() {
        lead(1000);
        end(3, 1000);
        guard.onError(cutReport());
        guard.check();
        guard.newTerm(4, 1000, 1096);
        guard.entry(1200);
        assertNull(guard.finding());
    }

    @Test
    public void anEntryBeyondAReportedCutIsNotApplied() {
        lead(900);
        end(3, 960);
        guard.onError(cutReport());
        guard.entry(960);
        assertThrows(DroppedEntries.Stop.class, () -> guard.entry(1000));
        assertEquals(new DroppedEntries.Finding(3, 1000, 4, 960), guard.finding());
    }

    @Test
    public void anEndLeftFromAShutdownIsNoEvidenceEvenAfterAReport() {
        end(3, 500);
        guard.startedAt(480);
        guard.newTerm(3, 0, 480);
        guard.entry(1000);
        guard.onError(cutReport());
        guard.entry(1100);
        assertNull(guard.finding());
    }

    @Test
    public void anotherTextIsNotTheReport() {
        assertFalse(guard.onError(new ClusterEvent("leader heartbeat timeout")));
        assertFalse(guard.onError(null));
        assertFalse(guard.onError(new RuntimeException()));
    }

    // ------------------------------------------------------------------------------------------------ the start

    @Test
    public void aStartTakesTheTermFromTheSnapshot() {
        end(3, 960);
        snapshot(3, 960, 11);
        guard.startedAt(960);
        term(4, 960);
        guard.check();
        assertNull(guard.finding());
        term(5, 900);
        assertThrows(DroppedEntries.Stop.class, guard::check);
        assertEquals(3, guard.finding().term());
    }

    @Test
    public void aStartFromAnImagePassesOlderTerms() {
        term(4, 1000);
        guard.startedAt(4, 5000);
        guard.newTerm(3, 0, 96);
        guard.entry(200);
        guard.newTerm(4, 1000, 1096);
        guard.entry(5100);
        guard.check();
        term(5, 5100);
        guard.newTerm(5, 5100, 5196);
        assertNull(guard.finding());
    }

    @Test
    public void theThreadFindsItWithoutAnEntry() throws Exception {
        lead(1000);
        guard.start();
        term(4, 960);
        for (int i = 0; i < 200 && guard.finding() == null; i++) {
            Thread.sleep(10);
        }
        guard.close();
        assertNotNull(guard.finding());
    }

    // ------------------------------------------------------------------------------------------------- the mark

    @Test
    public void theMarkIsOnDiskBeforeTheReaction() {
        final List<List<DroppedEntriesMark.Line>> seen = new ArrayList<>();
        guard = new DroppedEntries(dir, SystemNanoClock.INSTANCE, f -> seen.add(DroppedEntriesMark.read(dir)), log::add);
        lead(1000);
        end(3, 960);
        guard.onError(cutReport());
        assertThrows(DroppedEntries.Stop.class, guard::check);
        assertEquals(List.of(List.of(new DroppedEntriesMark.Line(3, 1000, 4, 960))), seen);
        assertNotNull("the start reads it", KnownTerms.read(dir).passed(3, 1000));
        assertNull(KnownTerms.read(dir).passed(3, 960));
        assertNull("a later state is not touched", KnownTerms.read(dir).passed(4, 5000));
    }

    @Test
    public void aCutLineSaysNothingAndIsWrittenOver() throws Exception {
        final DroppedEntriesMark.Line a = new DroppedEntriesMark.Line(1, 2, 3, 1);
        final DroppedEntriesMark.Line b = new DroppedEntriesMark.Line(4, 9, 5, 8);
        DroppedEntriesMark.append(dir, a);
        Files.writeString(DroppedEntriesMark.file(dir), "dropped/1 term=3 app", StandardOpenOption.APPEND);
        assertEquals(List.of(a), DroppedEntriesMark.read(dir));
        DroppedEntriesMark.append(dir, b);
        assertEquals(List.of(a, b), DroppedEntriesMark.read(dir));
        Files.writeString(DroppedEntriesMark.file(dir), "something else\n", StandardOpenOption.APPEND);
        assertThrows(IllegalStateException.class, () -> DroppedEntriesMark.read(dir));
    }

    // ------------------------------------------------------------------------------------------- the start rule

    private static ArchiveCatalogFile.Descriptor recording(final long id, final long start, final long stop) {
        return new ArchiveCatalogFile.Descriptor(0, 0, io.aeron.archive.codecs.RecordingState.VALID.value(), 1, id,
                start, stop, 0, 65536, 65536, 1408, 100);
    }

    private static ArchiveCatalogFile.Catalog archive(final long logStart, final long... snapshots) {
        final List<ArchiveCatalogFile.Descriptor> d = new ArrayList<>();
        d.add(recording(7, logStart, -1));
        for (final long s : snapshots) {
            d.add(recording(s, 0, 128));
        }
        return new ArchiveCatalogFile.Catalog(0, d);
    }

    private long latest() {
        try (RecordingLog r = new RecordingLog(dir, false)) {
            final RecordingLog.Entry e = r.getLatestSnapshot(-1);
            return e == null ? -1 : e.logPosition;
        }
    }

    @Test
    public void aGoodSnapshotIsLeftAlone() {
        snapshot(3, 900, 11);
        term(4, 900);
        assertNull(DroppedEntriesStart.apply(dir, archive(0, 11, 12), log::add));
        assertEquals(900, latest());
        assertEquals(List.of(), log);
    }

    @Test
    public void theNewestGoodSnapshotIsUsedAndNothingIsDeleted() {
        snapshot(3, 500, 11);
        snapshot(3, 950, 21);
        snapshot(3, 1000, 31);
        term(4, 900);
        assertNull(DroppedEntriesStart.apply(dir, archive(300, 11, 12, 21, 22, 31, 32), log::add));
        assertEquals(500, latest());
        try (RecordingLog r = new RecordingLog(dir, false)) {
            assertEquals(8, r.entries().size());
        }
        assertTrue(log.toString(), log.get(0).contains("1000") && log.get(1).contains("950"));
    }

    @Test
    public void withoutAGoodSnapshotTheWholeLogOrARepair() {
        snapshot(3, 1000, 31);
        term(4, 900);
        assertTrue(DroppedEntriesStart.apply(dir, archive(64, 31, 32), log::add).contains("older_snapshot=none"));
        assertEquals("nothing is changed", 1000, latest());
        assertNull(DroppedEntriesStart.apply(dir, archive(0, 31, 32), log::add));
        assertEquals(-1, latest());
    }

    @Test
    public void anOlderSnapshotWithoutItsRecordingOrItsLogDoesNotCount() {
        snapshot(3, 500, 11);
        snapshot(3, 1000, 31);
        term(4, 900);
        assertNotNull("no recording", DroppedEntriesStart.apply(dir, archive(300, 11, 31, 32), log::add));
        assertNotNull("no log", DroppedEntriesStart.apply(dir, archive(600, 11, 12, 31, 32), log::add));
        assertEquals(1000, latest());
    }

    @Test
    public void theMarkAloneRefusesASnapshot() {
        snapshot(3, 500, 11);
        snapshot(3, 1000, 31);
        DroppedEntriesMark.append(dir, new DroppedEntriesMark.Line(3, 1000, 4, 960));
        assertNull(DroppedEntriesStart.apply(dir, archive(0, 11, 12, 31, 32), log::add));
        assertEquals(500, latest());
    }

    // ---------------------------------------------------------------------------------- the mark cannot be written

    /** As on a full disk: files that are there can be written, a new one cannot. */
    private void noNewFile(final Runnable while_) {
        assertTrue(dir.setWritable(false));
        try {
            org.junit.Assume.assumeFalse("this user may write everywhere", Files.isWritable(dir.toPath()));
            while_.run();
        } finally {
            assertTrue(dir.setWritable(true));
        }
    }

    @Test
    public void withoutItsMarkTheMemberStillEnds() {
        lead(1000);
        term(4, 960);
        noNewFile(() -> assertThrows(DroppedEntries.Stop.class, guard::check));
        assertEquals(List.of(new DroppedEntries.Finding(3, 1000, 4, 960)), found);
        assertThrows(DroppedEntries.Stop.class, () -> guard.entry(1100));
        assertThrows("no snapshot", DroppedEntries.Stop.class, guard::check);
        assertTrue(log.toString(), log.get(0).startsWith("CRITICAL: the mark of the dropped entries could not be written"));
        assertEquals(List.of(), DroppedEntriesMark.read(dir));
    }

    @Test
    public void aStartThatCannotWriteTheMarkStillUsesTheOlderSnapshot() {
        snapshot(3, 500, 11);
        snapshot(3, 1000, 31);
        term(4, 960);
        noNewFile(() -> assertNull(DroppedEntriesStart.apply(dir, archive(0, 11, 12, 31, 32), log::add)));
        assertEquals(500, latest());
        assertTrue(log.toString(), log.get(0).contains("CRITICAL: the mark of the dropped entries could not be written"));
    }

    @Test
    public void aStartThatCannotWriteTheMarkStillAsksForTheRepair() {
        snapshot(3, 1000, 31);
        term(4, 960);
        noNewFile(() -> assertTrue(DroppedEntriesStart.apply(dir, archive(64, 31, 32), log::add)
                .contains("older_snapshot=none")));
        assertEquals("nothing is changed", 1000, latest());
    }

    /** A full disk can leave the new file without a byte of its line. */
    @Test
    public void anEmptyMarkSaysNothingAndIsWrittenLater() throws Exception {
        Files.createFile(DroppedEntriesMark.file(dir));
        assertEquals(List.of(), DroppedEntriesMark.read(dir));
        assertNull(DroppedEntriesMark.open(dir));
        final DroppedEntriesMark.Line a = new DroppedEntriesMark.Line(3, 1000, 4, 960);
        DroppedEntriesMark.append(dir, a);
        assertEquals(a, DroppedEntriesMark.open(dir));
    }

    @Test
    public void theLinesGoIntoTheRoomThatWasKept() throws Exception {
        final java.nio.file.Path file = DroppedEntriesMark.file(dir);
        DroppedEntriesMark.reserve(dir);
        assertEquals(List.of(), DroppedEntriesMark.read(dir));
        assertNull(DroppedEntriesMark.open(dir));
        final DroppedEntriesMark.Line a = new DroppedEntriesMark.Line(3, 1000, 4, 960);
        final DroppedEntriesMark.Line b = new DroppedEntriesMark.Line(5, 3000, 6, 2960);
        DroppedEntriesMark.append(dir, a);
        assertEquals(a, DroppedEntriesMark.open(dir));
        assertTrue(DroppedEntriesMark.ready(dir, () -> false));
        assertNull(DroppedEntriesMark.open(dir));
        DroppedEntriesMark.reserve(dir);
        DroppedEntriesMark.append(dir, b);
        assertEquals(b, DroppedEntriesMark.open(dir));
        assertEquals(List.of(a, b), DroppedEntriesMark.read(dir));
        assertEquals("no byte more", DroppedEntriesMark.RESERVE, Files.size(file));
        for (int i = 0; i < 60; i++) {
            DroppedEntriesMark.append(dir, a);
            DroppedEntriesMark.reserve(dir);
        }
        assertEquals(62, DroppedEntriesMark.read(dir).size());
        assertTrue(Files.size(file) < 4 * DroppedEntriesMark.RESERVE);
    }

    @Test(timeout = 20_000)
    public void theRoomIsKeptWhileTheMemberIsHealthy() throws Exception {
        guard.start();
        final java.nio.file.Path file = DroppedEntriesMark.file(dir);
        ThreeMemberCluster.await("the room", 10_000, () -> file.toFile().length() == DroppedEntriesMark.RESERVE);
        guard.close();
        assertEquals(List.of(), log);
        assertEquals(List.of(), found);
    }

    // ------------------------------------------------------------------------------------------ the log is cut

    private static final DroppedEntriesMark.Line A = new DroppedEntriesMark.Line(3, 1000, 4, 960);

    /** The process that finds {@link #A} and ends. */
    private void findA() {
        lead(1000);
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(4, 960, 1056));
        assertEquals(List.of(A), DroppedEntriesMark.uncut(dir));
        found.clear();
    }

    @Test
    public void theProcessOfTheFindingNeverSaysThatTheLogIsCut() {
        findA();
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(4, 960, 1056));
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(5, 2000, 2096));
        guard.newTerm(2, 0, 96);
        assertEquals(List.of(A), DroppedEntriesMark.uncut(dir));
    }

    /** Killed right before the line and right after it, and never ready. */
    @Test
    public void theNextProcessSaysItAtTheEventOfTheLaterTerm() {
        findA();
        for (int start = 0; start < 2; start++) {
            guard = nextProcess();
            guard.startedAt(480);
            guard.newTerm(3, 0, 480);
            guard.entry(960);
            assertEquals("start " + start + ", before the event", List.of(A), DroppedEntriesMark.uncut(dir));
        }
        guard.newTerm(4, 960, 1056);
        assertEquals("the event is about to be applied", List.of(), DroppedEntriesMark.uncut(dir));
        assertEquals("the finding stays open until the member is ready", A, DroppedEntriesMark.open(dir));
        assertNotNull("and refuses its snapshots for good", KnownTerms.read(dir).passed(3, 1000));
        guard.entry(5000);

        guard = nextProcess();
        guard.startedAt(4, 4000);
        guard.newTerm(4, 960, 1056);
        guard.newTerm(5, 5000, 5096);
        assertEquals(List.of(), DroppedEntriesMark.uncut(dir));
        assertEquals(A, DroppedEntriesMark.open(dir));
        assertEquals(List.of(), found);
        assertEquals(List.of(), unwritten);
    }

    @Test
    public void aTermAfterTheLaterOneSaysItTooAndOneBeforeItDoesNot() {
        DroppedEntriesMark.append(dir, new DroppedEntriesMark.Line(3, 1000, 6, 960));
        guard.newTerm(3, 0, 96);
        guard.newTerm(5, 900, 996);
        assertEquals(1, DroppedEntriesMark.uncut(dir).size());
        guard.newTerm(7, 1200, 1296);
        assertEquals(List.of(), DroppedEntriesMark.uncut(dir));
    }

    /** It can be another member's; the event in the log below it tells. */
    @Test
    public void aStartFromAStateOfALaterTermIsNoSign() {
        findA();
        guard = nextProcess();
        guard.startedAt(6, 9000);
        guard.newTerm(3, 0, 96);
        guard.entry(9100);
        assertEquals(List.of(A), DroppedEntriesMark.uncut(dir));
        guard.newTerm(4, 960, 1056);
        assertEquals(List.of(), DroppedEntriesMark.uncut(dir));
    }

    @Test
    public void aNewFindingAfterTheCutCountsAgain() {
        findA();
        guard = nextProcess();
        guard.newTerm(4, 960, 1056);
        guard.entry(3000);
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(5, 2900, 2996));
        final DroppedEntriesMark.Line b = new DroppedEntriesMark.Line(4, 3000, 5, 2900);
        assertEquals(List.of(b), DroppedEntriesMark.uncut(dir));
        assertEquals(b, DroppedEntriesMark.open(dir));
        assertEquals(List.of(A, b), DroppedEntriesMark.read(dir));

        guard = nextProcess();
        guard.newTerm(4, 960, 1056);
        assertEquals("the term of the finding is not its later term", List.of(b), DroppedEntriesMark.uncut(dir));
        guard.newTerm(5, 2900, 2996);
        assertEquals(List.of(), DroppedEntriesMark.uncut(dir));
    }

    /** The process of a finding after the cut ended before it could write it: the start writes it. */
    @Test
    public void theStartWritesAFindingAfterTheCut() {
        DroppedEntriesMark.append(dir, A);
        assertTrue(DroppedEntriesMark.cut(dir, 4, () -> false));
        term(4, 960);
        snapshot(4, 2000, 11);
        snapshot(4, 3000, 31);
        term(5, 2900);
        assertNull(DroppedEntriesStart.apply(dir, archive(0, 11, 12, 31, 32), log::add));
        assertEquals(List.of(new DroppedEntriesMark.Line(4, 3000, 5, 2900)), DroppedEntriesMark.uncut(dir));
        assertEquals(2000, latest());
    }

    @Test
    public void aMarkThatCannotTakeTheLineEndsTheMember() {
        findA();
        guard = nextProcess();
        guard.newTerm(3, 0, 480);
        final File file = DroppedEntriesMark.file(dir).toFile();
        assertTrue(file.setWritable(false));
        org.junit.Assume.assumeFalse("this user may write everywhere", Files.isWritable(file.toPath()));
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(4, 960, 1056));
        assertEquals(unwritten.toString(), 1, unwritten.size());
        assertTrue(file.setWritable(true));
        assertThrows("no entry", DroppedEntries.Stop.class, () -> guard.entry(1100));
        assertThrows("no snapshot", DroppedEntries.Stop.class, guard::check);
        assertThrows("no term", DroppedEntries.Stop.class, () -> guard.newTerm(5, 2000, 2096));
        assertThrows("nor an older one", DroppedEntries.Stop.class, () -> guard.newTerm(2, 0, 96));
        assertTrue(guard.stopped());
        assertEquals("said once", 1, unwritten.size());
        assertEquals("the end of the log stays where it was", List.of(A), DroppedEntriesMark.uncut(dir));
        assertEquals("no finding of its own", List.of(), found);

        guard = nextProcess();
        guard.newTerm(4, 960, 1056);
        assertEquals(List.of(), DroppedEntriesMark.uncut(dir));
    }

    // ------------------------------------------------------------------------------------- a mark nobody can read

    @Test
    public void aMarkThatCannotBeReadIsNamedInOneWord() throws Exception {
        assertNull(DroppedEntriesMark.unreadable(dir));
        DroppedEntriesMark.append(dir, A);
        assertNull(DroppedEntriesMark.unreadable(dir));
        Files.writeString(DroppedEntriesMark.file(dir), "something = else\n", StandardOpenOption.APPEND);
        final String why = DroppedEntriesMark.unreadable(dir);
        assertTrue(why, why.matches("mark_unreadable=[^ =]*dropped-entries\\.mark[^ =]*'something_else'"));
        Files.write(DroppedEntriesMark.file(dir), new byte[] {(byte) 0xff, '\n'});
        assertNotNull("no text at all", DroppedEntriesMark.unreadable(dir));
    }

    @Test
    public void theArchiveBootRefusesAMarkThatCannotBeRead() throws Exception {
        try (ArchiveTestSupport a = new ArchiveTestSupport()) {
            a.role = ArchiveRole.CORE;
            a.clusterDir = dir;
            a.firstBoot();
            Files.writeString(DroppedEntriesMark.file(dir), "something else\n");
            final ArchiveBoot.Refused refused = a.refused();
            assertEquals(DroppedEntriesStart.MARK_UNREADABLE, refused.reason());
            assertTrue(refused.line(), refused.line().contains("something_else"));
            assertTrue("the member is held", MemberDroppedEntries.needsRepair(refused));
        }
    }
}
