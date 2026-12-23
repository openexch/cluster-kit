// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.journal;

import com.openexchange.cluster.journal.JournalRetention.Mode;
import com.openexchange.cluster.journal.JournalRetention.State;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * How a missing reader file is said: once when it begins, once an hour while it lasts, once when it ends; CRITICAL
 * only when a file that was there is gone and the mode purges. One pass a minute on a clock the test moves; the hold
 * itself is asserted on every pass.
 */
public class JournalRetentionMissingReaderTest {

    private static final long GENESIS = JournalRig.GENESIS;
    private static final long MINUTE_NS = 60_000_000_000L;
    private static final String READER = "the required reader bridge of the order journal ";

    private File clusterDir;
    private FakeJournalArchive archive;
    private JournalRetention retention;
    private long nowNs = 5_000_000_000L;
    private final List<String> out = new ArrayList<>();
    private final List<String> err = new ArrayList<>();

    @Before
    public void setUp() throws Exception {
        clusterDir = Files.createTempDirectory("journal-missing-reader-").toFile();
        archive = new FakeJournalArchive().add(1, true, GENESIS, 1, 160);
    }

    @After
    public void tearDown() {
        org.agrona.IoUtil.delete(clusterDir, true);
    }

    private void member(final Mode mode, final String... required) {
        retention = new JournalRetention(JournalRig.ORDER, clusterDir, "core", 0, mode, Set.of(required), Set.of(),
            1L << 30, 3_600_000, 60_000, () -> nowNs, line -> {
                if (!line.contains("order: mode=")) { // the status line of every pass
                    out.add(line);
                }
            }, err::add);
    }

    /** {@code count} passes, one a minute. */
    private void passes(final int count, final State expected) {
        for (int i = 0; i < count; i++) {
            final JournalRetention.Report r = retention.pass(archive, GENESIS, JournalRetention.OffBox.NONE,
                1_764_000_000_000L, nowNs + 10_000_000_000L);
            assertEquals(expected, r.evaluation.state);
            assertTrue("nothing is purged while a reader is missing", expected == State.VALID
                || archive.purges.isEmpty());
            nowNs += MINUTE_NS;
        }
    }

    private void register(final String reader, final long applied) throws Exception {
        JournalReaders.write(clusterDir, new JournalReaders.Record("core", 0, GENESIS, "order", reader, applied, -1, "",
            1, 1_764_000_000_000L, "test"));
    }

    /** The lines since the last call, which have to be {@code count}, all on {@code to}. */
    private List<String> said(final List<String> to, final int count) {
        assertEquals("out " + out + " err " + err, count, to.size());
        assertEquals("out " + out + " err " + err, count, out.size() + err.size());
        final List<String> lines = List.copyOf(to);
        out.clear();
        err.clear();
        return lines;
    }

    private static void starts(final String line, final String start) {
        assertTrue(line, line.startsWith("[JOURNAL-RETENTION] " + start));
    }

    @Test
    public void aReaderThatNeverRegisteredIsAWarningOnceAnHourAndSaidWhenItIsThere() throws Exception {
        member(Mode.READERS, "bridge");
        passes(60, State.NO_READERS);
        final String first = said(err, 1).get(0);
        starts(first, "WARNING: " + READER + "has no file: it has not registered since this member started. Every"
            + " record is held: this member purges nothing of the journal and its disk use grows.");
        assertTrue(first, first.endsWith("Start the reader and deliver its position (JournalReaderTool set)."));
        passes(1, State.NO_READERS); // one hour after the first
        starts(said(err, 1).get(0), "WARNING: " + READER + "has no file: it has not registered since this member"
            + " started (60 min).");
        passes(59, State.NO_READERS);
        said(err, 0);

        register("bridge", 5);
        passes(3, State.VALID);
        starts(said(out, 1).get(0), READER + "has a file now (applied journalSeq 5), after 120 min without one");
    }

    @Test
    public void aFileThatWasThereAndIsGoneIsCriticalWhenTheModePurges() throws Exception {
        member(Mode.READERS, "bridge");
        register("bridge", 0);
        passes(2, State.VALID);
        said(err, 0);
        JournalReaders.delete(clusterDir, "order", "bridge");
        passes(61, State.NO_READERS);
        final List<String> lines = said(err, 2);
        starts(lines.get(0), "CRITICAL: " + READER + "has no file: it was there and is gone.");
        assertTrue(lines.get(0), lines.get(0).endsWith(
            "Register it again now, at the journalSeq it has applied (JournalReaderTool set)."));
        starts(lines.get(1), "CRITICAL: " + READER + "has no file: it was there and is gone (60 min).");
    }

    @Test
    public void reportHoldsNothingBackSoItIsNeverCritical() throws Exception {
        member(Mode.REPORT, "bridge");
        passes(61, State.NO_READERS);
        final String line = said(out, 2).get(0);
        starts(line, READER + "has no file: it has not registered since this member started. Nothing is held back by"
            + " it: JOURNAL_RETENTION_ORDER=report purges nothing");
        register("bridge", 0);
        passes(1, State.VALID);
        said(out, 1);
        JournalReaders.delete(clusterDir, "order", "bridge");
        passes(1, State.NO_READERS);
        starts(said(err, 1).get(0), "WARNING: " + READER + "has no file: it was there and is gone.");
    }

    @Test
    public void eachReaderIsSaidOnItsOwn() throws Exception {
        member(Mode.READERS, "bridge", "market");
        passes(2, State.NO_READERS);
        final List<String> both = said(err, 2);
        assertTrue(both.toString(), both.get(0).contains("reader bridge ") && both.get(1).contains("reader market "));
        // one of the two arrives: the other is not said anew, the hold stays
        register("market", 0);
        passes(2, State.MISSING);
        starts(said(out, 1).get(0), "the required reader market of the order journal has a file now");
        // a pass that cannot look at the readers ends nothing
        final FakeJournalArchive with = archive;
        archive = new FakeJournalArchive();
        passes(1, State.NO_JOURNAL);
        archive = with;
        passes(1, State.MISSING);
        said(out, 0);
    }

    @Test
    public void noReaderAtAllIsSaidTheSameWay() throws Exception {
        member(Mode.READERS);
        passes(61, State.NO_READERS);
        starts(said(err, 2).get(0), "WARNING: no reader is registered for the order journal: it has not registered");
        register("any", 0);
        passes(1, State.VALID);
        starts(said(out, 1).get(0), "a reader is registered for the order journal now, after 61 min without one");
    }
}
