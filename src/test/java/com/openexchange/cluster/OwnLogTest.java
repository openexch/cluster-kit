// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.testkit.MemberLogFixture;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.client.ClusterEvent;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Which filed terms count against a member's state, with a real recording of its log beside the recording log. */
public class OwnLogTest {
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();
    private final List<DroppedEntries.Finding> found = new ArrayList<>();
    private MemberLogFixture m;
    private DroppedEntries guard;

    @Before
    public void setUp() {
        m = new MemberLogFixture(folder.getRoot());
        guard = process();
        guard.startedAt(0);
        m.open();
        guard.newTerm(1, 0, 96);
    }

    @After
    public void tearDown() {
        Thread.interrupted();
        m.close();
    }

    private DroppedEntries process() {
        return new DroppedEntries(m.clusterDir, SystemNanoClock.INSTANCE, found::add, why -> { }, line -> { });
    }

    /** The process ends and the next one starts from the state of term 1 at {@code position}. */
    private void restart(final long position) {
        m.stop();
        guard = process();
        guard.startedAt(1, position);
    }

    private static ClusterEvent cutReport() {
        return new ClusterEvent("Truncating Cluster Log - memberId=0 state=CANVASS newPosition=1");
    }

    private void isFound(final long laterTerm, final long base) {
        assertThrows(DroppedEntries.Stop.class, guard::check);
        assertEquals(laterTerm, guard.finding().laterTerm());
        assertEquals(base, guard.finding().base());
    }

    private void isGood() {
        guard.check();
        assertNull(guard.finding());
        assertEquals(List.of(), found);
    }

    private String start() throws Exception {
        return DroppedEntriesStart.apply(m.clusterDir, ArchiveCatalogFile.read(m.archiveDir), line -> { });
    }

    private long latest() {
        try (RecordingLog r = new RecordingLog(m.clusterDir, false)) {
            final RecordingLog.Entry e = r.getLatestSnapshot(-1);
            return e == null ? -1 : e.logPosition;
        }
    }

    // ---------------------------------------------------------------------------- a filed term that never began

    /** Term 2 is filed at the end of the log and the election is given up; the member copies more of term 1. */
    private long termOneGoesOn() {
        final long filed = m.entries(20);
        guard.entry(filed);
        m.end(1, filed);
        m.file(2, filed);
        guard.entry(m.entries(20));
        return filed;
    }

    /** Term 3 begins at the end of the log. */
    private long termThree() {
        final long base = m.entries(1);
        guard.entry(base);
        m.file(3, base);
        guard.newTerm(3, base, m.begin(3));
        return base;
    }

    @Test
    public void aTermThatNeverBeganIsNoFinding() {
        final long filed = termOneGoesOn();
        guard.check();
        termThree();
        guard.entry(m.entries(5));
        isGood();
        assertEquals(List.of(new DroppedEntriesMark.NotBegun(m.recording(), 2, filed, 1)),
                DroppedEntriesMark.notBegun(m.clusterDir));
        assertEquals("no finding is in the mark", List.of(), DroppedEntriesMark.read(m.clusterDir));
        assertEquals(List.of(), DroppedEntriesMark.uncut(m.clusterDir));
    }

    @Test
    public void theRealTermBehindItCounts() {
        termOneGoesOn();
        guard.check();
        final long base = m.entries(1);
        guard.entry(m.entries(3));
        m.cut(1, base);
        m.file(3, base);
        isFound(3, base);
    }

    @Test
    public void itIsWrittenDownBeforeTheStateIsBeyondTheBase() {
        final long filed = m.entries(20);
        guard.entry(filed);
        m.file(2, filed);
        guard.check();
        final long end = m.entries(20);
        m.end(2, end); // the end of the copied part
        guard.check();
        assertEquals(1, DroppedEntriesMark.notBegun(m.clusterDir).size());
    }

    @Test
    public void theNextProcessAppliesTheSameEntriesAgain() {
        final long filed = termOneGoesOn();
        guard.check();
        final long base = termThree();
        restart(filed - 160);
        guard.entry(base);
        guard.newTerm(3, base, base + 96);
        isGood();
    }

    @Test
    public void withoutItsLineTheNextProcessCannotTell() throws Exception {
        final long filed = termOneGoesOn();
        guard.check();
        final long base = termThree();
        Files.delete(DroppedEntriesMark.file(m.clusterDir));
        restart(filed - 160);
        guard.entry(base);
        isFound(2, filed);
    }

    /** The log goes on after the term was filed and the recording log does not change any more. */
    @Test
    public void everyLookSearchesUntilTheEntryIsThere() {
        final long filed = m.entries(20);
        m.file(2, filed);
        guard.check();
        assertEquals(List.of(), DroppedEntriesMark.notBegun(m.clusterDir));
        m.entries(1);
        guard.check();
        assertEquals(1, DroppedEntriesMark.notBegun(m.clusterDir).size());
    }

    /** The process ends in the copy, before any look: nobody can tell any more, and the second finding is the last. */
    @Test
    public void aProcessThatEndsInTheCopyLeavesAMemberForRepair() throws Exception {
        final long good = m.entries(10);
        m.snapshot(1, good);
        final long filed = m.entries(20);
        guard.entry(filed);
        m.file(2, filed);
        guard.check();
        final long end = m.entries(20);
        m.stop();
        for (int i = 0; i < 2; i++) {
            assertNull("start " + i, start());
            guard = process();
            guard.startedAt(good);
            guard.applied(end);
            isFound(2, filed);
        }
        final String why = start();
        assertTrue(why, why.startsWith("found_again=1 term=1 later_term=2 base=" + filed));
        assertEquals("nothing is changed", good, latest());
    }

    /** After a real drop the log is cut, so the next process has nothing to find again, however often it starts. */
    @Test
    public void aRealDropIsNotFoundAgain() throws Exception {
        final long good = m.entries(10);
        m.snapshot(1, good);
        final long base = m.entries(20);
        guard.entry(m.entries(5));
        m.cut(1, base);
        m.file(2, base);
        isFound(2, base);
        for (int i = 0; i < 3; i++) {
            assertNull(start());
            guard = process();
            guard.startedAt(good);
            guard.entry(base);
            guard.check();
        }
        guard.newTerm(2, base, base + 96);
        assertEquals(List.of(), DroppedEntriesMark.uncut(m.clusterDir));
        assertNull(start());
    }

    /** The archive ended between the new stop position and the erasing: the old bytes are still behind it. */
    @Test
    public void bytesAtTheEndOfTheLogMakeItUnknown() throws Exception {
        final long base = m.entries(20);
        final long end = m.entries(20);
        m.stop();
        ArchiveCatalogFile.writeStop(m.archiveDir, ArchiveCatalogFile.read(m.archiveDir).byId(m.recording()), base, 1);
        m.file(2, base);
        guard = process();
        guard.startedAt(1, base - 160);
        guard.applied(end);
        isFound(2, base);
        assertEquals(List.of(), DroppedEntriesMark.notBegun(m.clusterDir));
    }

    /** The start takes the older snapshot; the member gets past the entries and the next term event ends the finding. */
    @Test
    public void aStartFromTheStretchBehindTheBaseTakesAnOlderSnapshot() throws Exception {
        final long good = m.entries(5);
        m.snapshot(1, good);
        final long filed = termOneGoesOn();
        guard.check();
        m.snapshot(1, m.entries(1));
        final long base = termThree();
        m.stop();
        assertNull(start());
        assertEquals(good, latest());
        assertEquals(1, DroppedEntriesMark.uncut(m.clusterDir).size());
        guard = process();
        guard.startedAt(good);
        guard.entry(base);
        guard.newTerm(3, base, base + 96);
        isGood();
        assertEquals("the log counts as the cluster's again", List.of(), DroppedEntriesMark.uncut(m.clusterDir));
        m.goOn(3, m.end());
        m.snapshot(3, m.entries(2));
        assertNull(start());
        assertTrue("the next start uses the new snapshot", latest() > base);
        assertTrue(filed < base);
    }

    @Test
    public void itStaysAfterThePurge() {
        termOneGoesOn();
        guard.check();
        termThree();
        final long applied = m.entries(2000);
        guard.entry(applied);
        m.purge(applied);
        m.snapshot(3, applied); // the recording log changed, so the earlier terms are compared again
        isGood();
    }

    /** Files nobody can change: a line is needed before the state may pass the base. */
    @Test
    public void aLineThatCannotBeWrittenLeavesTheFinding() throws Exception {
        final File mark = DroppedEntriesMark.file(m.clusterDir).toFile();
        assertTrue(mark.mkdir());
        final long filed = termOneGoesOn();
        isFound(2, filed);
    }

    @Test
    public void anInterruptChangesNothing() {
        final long filed = m.entries(20);
        m.file(2, filed);
        guard.check(); // the recording log is read, and nothing is at the base yet
        guard.applied(m.entries(20));
        Thread.currentThread().interrupt();
        guard.check();
        assertTrue("the interrupt is kept", Thread.interrupted());
        isGood();
        assertEquals(filed, DroppedEntriesMark.notBegun(m.clusterDir).get(0).base());
    }

    @Test
    public void theLineIsForThatTermAndThatBaseOnly() {
        final long filed = termOneGoesOn();
        guard.check();
        final KnownTerms.Term seen = new KnownTerms.Term(2, filed, -1, m.recording());
        final DroppedEntriesMark.NotBegun line = DroppedEntriesMark.notBegun(m.clusterDir).get(0);
        assertTrue(line.is(seen));
        assertEquals(false, line.is(new KnownTerms.Term(3, filed, -1, m.recording())));
        assertEquals(false, line.is(new KnownTerms.Term(2, filed + 160, -1, m.recording())));
        assertEquals(false, line.is(new KnownTerms.Term(2, filed, -1, m.recording() + 1)));
        m.stop();
        m.file(3, filed); // another term at that base, whose log the member does not have
        restartWithLine(filed);
        isFound(3, filed);
    }

    private void restartWithLine(final long filed) {
        guard = process();
        guard.startedAt(1, filed - 160);
        guard.applied(filed + 160);
    }

    /** An entry of a term above the state's own says that the state's term had ended there. */
    @Test
    public void anEntryOfATermAboveTheStatesIsNoEvidenceForIt() {
        final long base = m.entries(20);
        guard.entry(m.entries(5));
        m.cut(1, base);
        m.goOn(2, base);
        m.entries(3);
        m.file(3, base);
        isFound(3, base);
        assertEquals("but it is for a state of term 2", 2, DroppedEntriesMark.notBegun(m.clusterDir).get(0).entryTerm());
    }

    // ------------------------------------------------------------------------------------------ a reported cut

    @Test
    public void theTermGoesOnAfterAReportedCut() {
        guard.entry(m.entries(20));
        final long cut = m.entries(5);
        m.entries(5);
        m.cut(1, cut);
        guard.onError(cutReport());
        guard.entry(cut);
        m.goOn(1, cut);
        guard.entry(m.entries(1)); // the leader-elect that asked for the cut gave up
        guard.entry(m.entries(10));
        isGood();
    }

    /** As above, and the next term is filed at the end that the cut wrote, below the position it began at. */
    private long[] filedTooLow() {
        final long applied = m.entries(20);
        final long cut = m.entries(5);
        m.entries(5);
        restart(applied); // the log is longer than the cut when the process starts
        m.cut(1, cut);
        guard.onError(cutReport());
        guard.entry(cut);
        m.goOn(1, cut);
        final long base = m.entries(10);
        guard.entry(base);
        m.file(2, cut);
        return new long[] {cut, base};
    }

    @Test
    public void aTermFiledTooLowIsNoFindingForTheRightState() {
        final long[] at = filedTooLow();
        guard.newTerm(2, at[1], m.begin(2));
        guard.entry(m.entries(3));
        isGood();
    }

    @Test
    public void aTermFiledTooLowStillRefusesWhatIsBeyondItsRealBase() throws Exception {
        final long[] at = filedTooLow();
        guard.check();
        assertEquals("an image is asked for the filed base", at[0], KnownTerms.read(m.clusterDir).boundOf(1).base());
        m.snapshot(1, at[1] + 320);
        assertNull(start());
        assertEquals("the snapshot is not used", -1, latest());
        guard.entry(at[1] + 320);
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(2, at[1], at[1] + 96));
    }

    @Test
    public void aReportedCutBelowTheStateIsFoundBeforeTheTermIsFiled() {
        final long cut = m.entries(20);
        guard.entry(m.entries(5));
        m.cut(1, cut);
        guard.onError(cutReport());
        isFound(2, cut);
    }

    @Test
    public void nothingBeyondAReportedCutIsApplied() {
        guard.entry(m.entries(20));
        final long cut = m.entries(5);
        m.entries(5);
        m.cut(1, cut);
        guard.onError(cutReport());
        guard.entry(cut);
        assertThrows(DroppedEntries.Stop.class, () -> guard.entry(cut + 160));
    }

    /** The log is longer than the cut when the process starts, and the cut is in term 2 while the service is in term 1. */
    private long cutInALaterTerm() {
        final long applied = m.entries(20);
        m.file(2, applied);
        final long begun = m.begin(2);
        final long cut = m.entries(5);
        m.entries(40);
        restart(applied);
        m.cut(2, cut);
        guard.onError(cutReport());
        guard.check();
        m.goOn(2, cut);
        final long filed = m.entries(5);
        guard.newTerm(2, applied, begun);
        guard.entry(filed);
        return filed;
    }

    @Test
    public void aTermThatNeverBeganBehindACutInALaterTermIsNoFinding() {
        final long filed = cutInALaterTerm();
        m.end(2, filed);
        m.file(3, filed);
        guard.check();
        guard.entry(m.entries(5));
        isGood();
        assertEquals(List.of(new DroppedEntriesMark.NotBegun(m.recording(), 3, filed, 2)),
                DroppedEntriesMark.notBegun(m.clusterDir));
    }

    @Test
    public void aRealDropBehindACutInALaterTermIsFound() {
        final long filed = cutInALaterTerm();
        guard.entry(m.entries(5));
        m.cut(2, filed);
        guard.onError(cutReport());
        m.file(3, filed);
        isFound(3, filed);
    }

    /** The recording log's end for the term is below the cut: what is between was there before the start. */
    @Test
    public void anEndBelowTheCutSaysNothingOfTheEntriesBetween() {
        final long applied = m.entries(20);
        final long base = m.entries(5);
        final long cut = m.entries(5);
        m.entries(5);
        restart(applied);
        m.cut(1, cut);
        guard.onError(cutReport());
        m.end(1, base);
        m.file(2, base);
        guard.applied(cut);
        isFound(2, base);
        assertEquals(List.of(), DroppedEntriesMark.notBegun(m.clusterDir));
    }

    @Test
    public void aSecondCutBelowTheFirstCountsToo() {
        final long applied = m.entries(20);
        final long low = m.entries(5);
        final long high = m.entries(5);
        m.entries(40);
        restart(applied);
        m.cut(1, high);
        guard.onError(cutReport());
        m.goOn(1, high);
        m.entries(1);
        m.cut(1, low);
        guard.onError(cutReport());
        guard.check();
        m.goOn(1, low);
        m.file(2, low);
        guard.entry(m.entries(5));
        isGood();
        assertEquals(low, DroppedEntriesMark.notBegun(m.clusterDir).get(0).base());
    }

    /** The mark is being forced to the disk, say: the report does not wait for that. */
    @Test
    public void aReportStopsTheServiceBeforeTheEndIsRead() throws Exception {
        final long applied = m.entries(20);
        guard.entry(applied);
        final long cut = m.entries(5);
        m.entries(5);
        m.cut(1, cut);
        final Thread library = new Thread(() -> guard.onError(cutReport()));
        synchronized (guard) {
            library.start();
            while (library.getState() != Thread.State.BLOCKED && library.isAlive()) {
                Thread.onSpinWait();
            }
            assertThrows(DroppedEntries.Stop.class, () -> guard.entry(cut + 160));
        }
        library.join();
    }

    /** A cut at the begin of a segment; the archive deletes its file later than it reports the cut. */
    private File cutAtASegment() throws Exception {
        final File file = new File(m.archiveDir, ArchiveSegmentScan.name(m.recording(), MemberLogFixture.SEGMENT));
        final File kept = new File(folder.getRoot(), "kept");
        Files.copy(file.toPath(), kept.toPath());
        m.cut(1, MemberLogFixture.SEGMENT);
        while (file.exists()) {
            Thread.onSpinWait();
        }
        Files.copy(kept.toPath(), file.toPath());
        return file;
    }

    @Test
    public void aSegmentThatIsNotDeletedYetSaysNothing() throws Exception {
        final long applied = m.entries(5);
        guard.entry(applied);
        final long end = m.entries(1000);
        assertTrue(end > MemberLogFixture.SEGMENT);
        cutAtASegment();
        m.file(2, MemberLogFixture.SEGMENT);
        guard.onError(cutReport());
        guard.applied(end);
        isFound(2, MemberLogFixture.SEGMENT);
        assertEquals(List.of(), DroppedEntriesMark.notBegun(m.clusterDir));
    }

    @Test
    public void theLogGoesOnBehindASegmentThatWasDeletedLate() throws Exception {
        final long applied = m.entries(5);
        m.entries(1000);
        restart(applied);
        final File file = cutAtASegment();
        guard.onError(cutReport());
        guard.check();
        assertTrue(file.delete());
        m.goOn(1, MemberLogFixture.SEGMENT);
        final long filed = m.entries(5);
        guard.entry(filed);
        m.end(1, filed);
        m.file(2, filed);
        guard.entry(m.entries(5));
        isGood();
    }

    /** The catalog has the new end, and the old bytes are still behind it. */
    @Test
    public void aReportedCutThatIsNotFinishedSaysNothing() throws Exception {
        final long applied = m.entries(20);
        final long cut = m.entries(5);
        final long end = m.entries(5);
        restart(applied);
        ArchiveCatalogFile.writeStop(m.archiveDir, ArchiveCatalogFile.read(m.archiveDir).byId(m.recording()), cut, 1);
        guard.onError(cutReport());
        m.file(2, cut);
        guard.applied(end);
        isFound(2, cut);
        assertEquals(List.of(), DroppedEntriesMark.notBegun(m.clusterDir));
    }

    // -------------------------------------------------------------------------------------- a real drop is found

    @Test
    public void aCutLogAndTheFiledTerm() {
        final long base = m.entries(20);
        guard.entry(m.entries(5));
        m.cut(1, base);
        m.file(2, base);
        isFound(2, base);
    }

    @Test
    public void theEventOfTheTermIsAtItsBase() {
        final long base = m.entries(20);
        guard.entry(base + 160);
        m.file(2, base);
        m.begin(2);
        m.entries(5);
        isFound(2, base);
    }

    @Test
    public void termsWithoutAnEventShareTheBaseOfTheNextOne() {
        final long base = m.entries(20);
        guard.entry(base + 160);
        m.file(2, base);
        m.file(3, base);
        m.file(4, base);
        m.begin(4);
        isFound(2, base);
    }

    @Test
    public void theEventIsBehindPadding() {
        final long base = m.entriesUntilPadding();
        guard.entry(base + 160);
        m.file(2, base);
        final long end = m.beginBehindPadding(2);
        assertTrue("no padding: " + (end - base), end - base > 96);
        isFound(2, base);
    }

    @Test
    public void theEventItselfNeedsNoLog() {
        final long base = m.entries(20);
        guard.entry(m.entries(5));
        assertThrows(DroppedEntries.Stop.class, () -> guard.newTerm(2, base, base + 96));
    }

    /**
     * A directory made from a copy of the log that nobody cut, or a cut that a loss of power undid: the old entries are
     * at the base of a term that began, and they were there before this process.
     */
    @Test
    public void whatWasInTheLogBeforeTheProcessIsNoEvidence() {
        final long base = m.entries(20);
        final long end = m.entries(20);
        m.file(2, base);
        restart(base - 160);
        guard.entry(end);
        isFound(2, base);
        assertEquals(List.of(), DroppedEntriesMark.notBegun(m.clusterDir));
    }

    @Test
    public void aLogWhoseEndIsNotKnownAtTheStartIsNoEvidence() {
        final long base = m.entries(20);
        guard = process();
        guard.startedAt(1, base - 160); // the recording is still active
        m.file(2, base);
        guard.entry(m.entries(20));
        isFound(2, base);
    }

    @Test
    public void aCopyOfTheLogIsNotLookedInto() {
        final long base = m.entries(20);
        m.stop();
        final DroppedEntries copy = new DroppedEntries(m.clusterDir, SystemNanoClock.INSTANCE, found::add, line -> { });
        copy.startedAt(1, base);
        m.goOn(1, base);
        m.file(2, base);
        copy.applied(m.entries(5));
        assertThrows(DroppedEntries.Stop.class, copy::check);
        assertEquals(base, copy.finding().base());
    }

    // --------------------------------------------------------------------------------------- the log cannot tell

    @Test
    public void withoutTheArchiveEveryFiledTermCounts() throws Exception {
        final File other = new File(folder.newFolder(), "cluster");
        Files.createDirectory(other.toPath());
        final DroppedEntries alone = new DroppedEntries(other, SystemNanoClock.INSTANCE, found::add, why -> { },
                line -> { });
        alone.startedAt(0);
        final long filed = termOneGoesOn();
        Files.copy(new File(m.clusterDir, "recording.log").toPath(), new File(other, "recording.log").toPath());
        alone.newTerm(1, 0, 96);
        alone.applied(filed + 160);
        assertThrows(DroppedEntries.Stop.class, alone::check);
    }

    @Test
    public void aLogThatCannotBeReadIsNoEvidence() {
        final long filed = termOneGoesOn();
        assertTrue(new File(m.archiveDir, ArchiveSegmentScan.name(m.recording(), 0))
                .renameTo(new File(m.archiveDir, "aside")));
        isFound(2, filed);
    }

    @Test
    public void aLineThatCannotBeReadIsRefusedLikeAnyOther() throws Exception {
        Files.writeString(DroppedEntriesMark.file(m.clusterDir), "not-begun/1 recording=0 later_term=2 base=x entry_term=1\n");
        assertTrue(DroppedEntriesMark.unreadable(m.clusterDir).startsWith("mark_unreadable="));
    }
}
