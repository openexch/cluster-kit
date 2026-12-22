// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.log.LogCursor;
import org.agrona.DirectBuffer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The oracle mismatches on record at the start: what counts as one, what settles it, and that the policy writes,
 * supersedes and trusts nothing until the compare at the recorded position ran again and matched.
 */
public class RecordedHoldsTest {

    private static final long P = OracleVerdictTest.P;
    private static final Set<ReplicaNegativeControl> NONE = EnumSet.noneOf(ReplicaNegativeControl.class);

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private final OracleVerdictTest o = new OracleVerdictTest();
    private AlignmentTrust trust;
    private ShadowTriggerPolicy policy;
    private RecordedHolds holds;

    /** A mismatch on record at {@code position} whose report names recording {@code 1000 + position} and its bytes. */
    private File record(final long position, final DirectBuffer copy) {
        assertTrue(new MismatchDump(tmp.getRoot(), 1, () -> 1_000L, MismatchDump.FILES).write(
                new AlignmentTrust.MismatchEvidence(position, 1, OracleVerdictTest.GENESIS, OracleVerdictTest.GENESIS,
                        1_000 + position, -1, copy, copy.capacity(), copy, copy.capacity(), 0, "differs")));
        return new File(tmp.getRoot(), Long.toString(position));
    }

    private File record(final long position) {
        return record(position, o.copy(false, OracleVerdictTest.GENESIS));
    }

    private void wire(final boolean fullReplay) {
        holds = RecordedHolds.read(tmp.getRoot());
        trust = o.trust(fullReplay, 0, NONE);
        policy = o.policy(trust, NONE);
        policy.recordedHolds(holds);
    }

    private void action(final long position, final int flags) {
        o.t.cursor = new LogCursor(position, position, 1, 0);
        if (policy.onSnapshotAction(position, 1, position, flags)) {
            policy.producePending();
        }
        policy.pollHeld(position);
    }

    private void assertHeld(final String why) {
        assertTrue("no mark", !new File(tmp.getRoot(), P + "/" + RecordedHolds.RESOLVED).exists());
        assertEquals(o.t.fences.toString(), List.of(FenceFamily.MISMATCH), o.t.families);
        assertTrue(o.t.fences.toString(), o.t.fences.get(0).contains("moves ") || trust.mismatchAt() == P);
        assertTrue(o.t.fences.get(0), o.t.fences.get(0).contains("oracle mismatch at " + P)
                && o.t.fences.get(0).contains(why));
        assertTrue("nothing written", o.t.writer.offered.isEmpty());
        assertEquals("still on record", P, holds.first());
    }

    // ------------------------------------------------------------------------------------------------ the record

    @Test
    public void nothingOnRecordHoldsNothing() throws IOException {
        assertTrue(!RecordedHolds.read(new File(tmp.getRoot(), "absent")).active());
        Files.writeString(new File(tmp.getRoot(), "note.txt").toPath(), "an operator's note");
        assertTrue(!RecordedHolds.read(tmp.getRoot()).active());
    }

    @Test
    public void everyDirectoryHoldsUntilItIsMarkedNextToAWholeReport() throws IOException {
        record(9_216);
        assertTrue(new File(tmp.getRoot(), "4096").mkdir()); // no report at all
        final File settled = record(2_048);
        Files.writeString(new File(settled, RecordedHolds.RESOLVED).toPath(), "matched");
        final File markOnly = new File(tmp.getRoot(), "1024");
        assertTrue(markOnly.mkdir());
        Files.writeString(new File(markOnly, RecordedHolds.RESOLVED).toPath(), "matched");
        final RecordedHolds h = RecordedHolds.read(tmp.getRoot());
        assertArrayEquals(new long[] {1_024, 4_096, 9_216}, h.positions());
        assertNull(h.disputed(4_096));
        assertEquals(10_216, h.disputed(9_216).recordingId());
        assertNull(h.unreadable());
    }

    @Test
    public void aRecordThatCannotBeReadHoldsWithoutAPosition() throws IOException {
        assertTrue(new File(tmp.getRoot(), "0123").mkdir());
        final RecordedHolds noPosition = RecordedHolds.read(tmp.getRoot());
        assertTrue(noPosition.active());
        assertNotNull(noPosition.unreadable());
        assertTrue(noPosition.readyText(), noPosition.readyText().contains("'0123' in "));
        final File file = tmp.newFile("not-a-directory");
        assertTrue(RecordedHolds.read(file).active()); // the listing fails
    }

    @Test
    public void lostAndFoundIsNoRecord() throws IOException {
        assertTrue(new File(tmp.getRoot(), "lost+found").mkdir());
        assertTrue(!RecordedHolds.read(tmp.getRoot()).active());
        assertTrue(new File(tmp.getRoot(), "lost").mkdir());
        assertTrue("any other name still holds", RecordedHolds.read(tmp.getRoot()).active());
    }

    // ------------------------------------------------------------------------------------------------ the policy

    @Test
    public void nothingIsWrittenOrTrustedBeforeTheRecordedPosition() throws IOException {
        record(P);
        wire(true); // a replay from genesis is trusted at once, except with a mismatch on record
        assertTrue(!trust.ready());
        assertTrue(trust.detail(), trust.detail().contains("oracle mismatch at " + P + " on record in "));
        o.retrieved.put(P - 1_024, o.copy(false, OracleVerdictTest.GENESIS));
        action(P - 1_024, 0);
        action(P - 512, 1);
        o.advanceMs(10 * OracleVerdictTest.WAIT_MS);
        policy.pollHeld(P - 512);
        assertEquals("no compare elsewhere counts", 0, trust.comparesTotal());
        assertTrue(!trust.trusted());
        assertTrue(o.t.writer.offered.isEmpty());
        assertTrue("held, not fenced by the verify wait: " + o.t.fences, o.t.fences.isEmpty());
    }

    @Test
    public void aMatchAtTheRecordedPositionSettlesIt() throws IOException {
        final File at = record(P);
        wire(false);
        o.retrieved.put(P, o.copy(false, OracleVerdictTest.GENESIS));
        action(P, 0);
        assertTrue(o.t.fences.toString(), o.t.fences.isEmpty());
        assertTrue(trust.ready());
        assertTrue(!holds.active());
        assertTrue(new File(at, RecordedHolds.RESOLVED).isFile());
        assertEquals("written after the match", 1, o.t.writer.offered.size());
    }

    @Test
    public void aSecondRecordedMismatchStillHoldsAfterTheFirstMatched() throws IOException {
        record(P);
        record(P + 4_096);
        wire(false);
        o.retrieved.put(P, o.copy(false, OracleVerdictTest.GENESIS));
        action(P, 0);
        assertEquals(P + 4_096, holds.first());
        assertTrue(!trust.trusted());
        assertTrue(o.t.writer.offered.isEmpty());
        assertTrue(trust.detail(), trust.detail().contains("mismatch at " + (P + 4_096)));
    }

    @Test
    public void aMatchThatCannotBeMarkedStaysHeld() throws IOException {
        final File at = record(P);
        wire(false);
        org.agrona.IoUtil.delete(at, false); // the mark has nowhere to go
        o.retrieved.put(P, o.copy(false, OracleVerdictTest.GENESIS));
        action(P, 0);
        assertHeld("could not be written");
        assertTrue(!trust.trusted());
        assertEquals("a match that is not on disk counts for nothing", 0, trust.equalTotal());
        assertEquals(-1, trust.verifiedAt());
    }

    @Test
    public void theSameDifferenceLatchesAgain() throws IOException {
        record(P, o.copy(true, OracleVerdictTest.GENESIS));
        wire(false);
        o.retrieved.put(P, o.copy(true, OracleVerdictTest.GENESIS));
        action(P, 0);
        assertHeld("first difference at byte ");
        assertEquals(P, trust.mismatchAt());
    }

    @Test
    public void aDisputedCopyThatIsGoneStaysHeldAndIsNeverSuperseded() throws IOException {
        record(P);
        wire(false);
        o.retrieved.put(P + 4_096, o.copy(false, OracleVerdictTest.GENESIS)); // a newer, good one
        action(P, 0);
        assertHeld("the disputed copy (rec " + (1_000 + P) + ") did not read");
        action(P + 4_096, 0);
        assertEquals(0, trust.supersededTotal());
        assertTrue(!trust.trusted());
    }

    @Test
    public void aTornDisputedCopyStaysHeld() throws IOException {
        record(P);
        wire(false);
        o.retrieved.put(P, o.torn());
        action(P, 0);
        assertHeld("does not hold the bytes of the disputed copy");
    }

    @Test
    public void aCopyOfAnotherGenesisStaysHeld() throws IOException {
        record(P, o.copy(true, 99));
        wire(false);
        o.retrieved.put(P, o.copy(true, 99));
        action(P, 0);
        assertHeld("OTHER_GENESIS");
    }

    @Test
    public void aLogWithoutASnapshotActionAtTheRecordedPositionStaysHeld() throws IOException {
        record(P);
        wire(false);
        policy.observeFrames(new LogCursor(P + 64, P, 1, 0));
        assertHeld("the log has no snapshot action at that position");
    }

    /**
     * The RecordingLog names another copy at P (retrieved later, from another member) that equals the replica: the
     * disputed one still differs, so nothing is settled.
     */
    @Test
    public void aSecondEqualCopyAtTheRecordedPositionSettlesNothing() {
        final DirectBuffer disputed = o.copy(true, OracleVerdictTest.GENESIS);
        record(P, disputed);
        wire(false);
        o.retrieved.put(P, o.copy(false, OracleVerdictTest.GENESIS));
        o.copies.put(1_000 + P, disputed);
        action(P, 0);
        assertHeld("first difference at byte ");
        assertEquals("the evidence is about the disputed copy", 1_000 + P, trust.mismatchEvidence().memberRecordingId());
    }

    @Test
    public void aSecondEqualCopySettlesNothingWhenTheDisputedOneIsGone() {
        record(P, o.copy(true, OracleVerdictTest.GENESIS));
        wire(false);
        o.retrieved.put(P, o.copy(false, OracleVerdictTest.GENESIS)); // the same recording id, other bytes
        action(P, 0);
        assertHeld("does not hold the bytes of the disputed copy");
    }

    @Test
    public void aSnapshotActionOfAnotherTermSettlesNothing() {
        record(P);
        wire(false);
        o.retrieved.put(P, o.copy(false, OracleVerdictTest.GENESIS));
        o.t.cursor = new LogCursor(P, P, 2, 0);
        policy.onSnapshotAction(P, 2, P, 0);
        policy.producePending();
        assertHeld("the snapshot action is of term 2");
    }

    @Test
    public void withoutAWholeReportAnEqualCopySettlesNothing() throws IOException {
        final File report = new File(record(P), "report.txt");
        final String whole = Files.readString(report.toPath());
        for (final String broken : new String[] {null, "", whole.substring(0, whole.length() - 8),
                whole.replace("position=" + P, "position=1"), whole.replace("member_recording_id=", "member_rec="),
                whole.replace("member_sha256=", "member_sha256=x"), whole.replaceFirst("detail=", "position=1\ndetail=")}) {
            if (broken == null) {
                assertTrue(report.delete());
            } else {
                Files.writeString(report.toPath(), broken);
            }
            final RecordedHoldsTest row = new RecordedHoldsTest();
            row.holds = RecordedHolds.read(tmp.getRoot());
            row.trust = row.o.trust(false, 0, NONE);
            row.policy = row.o.policy(row.trust, NONE);
            row.policy.recordedHolds(row.holds);
            row.o.retrieved.put(P, row.o.copy(false, OracleVerdictTest.GENESIS));
            row.action(P, 0);
            assertEquals(broken, List.of(FenceFamily.MISMATCH), row.o.t.families);
            assertTrue(row.o.t.fences.get(0), row.o.t.fences.get(0).contains("report.txt is missing, torn or"));
            assertEquals(P, row.holds.first());
            assertTrue(!row.trust.trusted() && row.o.t.writer.offered.isEmpty());
        }
    }
}
