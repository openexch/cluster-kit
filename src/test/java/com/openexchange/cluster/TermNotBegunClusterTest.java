// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.cluster.ElectionState;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.NewLeadershipTermEventDecoder;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@link DroppedEntries} on three real members, for a term that a leader-elect filed and gave up, in a part of its log
 * that the library cut and wrote again after the member's start.
 *
 * <p>Nothing here waits for a lucky moment. Member 0 leaves the leadership to the others, so it is known who wins each
 * election, and it receives no log while the leader-elect waits for it. The leader-elect has filed its term then and
 * stays there until it hears of a later leader.</p>
 */
public class TermNotBegunClusterTest {
    /** Never leads while the terms below are made. */
    private static final int VOTER = 0;
    /** Brings the log near the end of its first segment, so the tail goes over it and its cut deletes a segment. */
    private static final int FIRST = 150;
    /** As much as the leader's log takes while nobody receives it: half a term. */
    private static final int TAIL = 90;
    private static final int UNHEARD = 60;
    private static final int SIZE = 256;
    private static final Pattern REPORT = Pattern
            .compile("this\\.logLeadershipTermId=(\\d+) .*newPosition=(\\d+)");

    /** A cut the library reported, and the term the member's service was in at that moment. */
    private record Cut(long position, long inTerm, long serviceTerm) {
    }

    private File baseDir;
    private ThreeMemberCluster cluster;
    /** The member with the long log that is cut. */
    private int member;
    /** The other one that leads. */
    private int leader;
    private final List<Cut> cuts = new CopyOnWriteArrayList<>();
    /** Where the long log ended when the member started again. */
    private long tailEnd;
    /** The end of the log of {@link #member} and {@link #VOTER}; the leader's goes on in {@link #oldTerm}. */
    private long base;
    private long oldTerm;

    @Before
    public void setUp() throws Exception {
        baseDir = Files.createTempDirectory("kit-not-begun-").toFile();
        cluster = new ThreeMemberCluster(baseDir);
        cluster.wireRetention = false;
        cluster.prunerSetup = p -> { };
        cluster.guardEntries = true;
        cluster.node(VOTER).appointedLeader = 1;
    }

    @After
    public void tearDown() {
        cluster.close();
        org.agrona.IoUtil.delete(baseDir, true);
    }

    private void start(final int id) {
        cluster.start(id, RejoinTestSetup.lifecycle("member" + id, cluster.node(id), 60_000));
    }

    private void await(final String what, final java.util.function.BooleanSupplier condition) {
        try {
            ThreeMemberCluster.await(what, 40_000, condition);
        } catch (final AssertionError e) {
            throw new AssertionError(e.getMessage() + ": " + cluster.describe(), e);
        }
    }

    private boolean leads(final int id) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        return n.running() && n.isLeader() && n.electionState() == ElectionState.CLOSED.code();
    }

    private void sendAndLevel(final int count, final int... ids) {
        cluster.reconnectClient();
        final long before = cluster.node(ids[0]).service.applied;
        cluster.send(count, SIZE);
        await("one state", () -> cluster.node(ids[0]).service.applied >= before + count && level(ids));
    }

    /** The members have applied the same entries; none may have a finding while this is waited for. */
    private boolean level(final int... ids) {
        final ThreeMemberCluster.CountingService a = cluster.node(ids[0]).service;
        boolean same = true;
        for (final int id : ids) {
            noFinding(id);
            final ThreeMemberCluster.CountingService s = cluster.node(id).service;
            same &= s.applied == a.applied && s.digest == a.digest && s.lastPosition == a.lastPosition;
        }
        return same;
    }

    private void noFinding(final int id) {
        final ThreeMemberCluster.Node n = cluster.node(id);
        assertEquals("member " + id + ", mark " + DroppedEntriesMark.read(cluster.clusterDir(id)), List.of(),
                n.findings);
        assertTrue("member " + id + " ends: " + n.log, !n.lifecycle.stopRequested());
    }

    private long recorded(final int id) {
        return cluster.logExtent(id)[1];
    }

    private RecordingLog.Entry term(final int id, final long term) {
        try (RecordingLog log = new RecordingLog(cluster.clusterDir(id), false)) {
            return log.entries().stream().filter(e -> e.isValid && e.type == RecordingLog.ENTRY_TYPE_TERM
                    && e.leadershipTermId == term).findFirst().orElse(null);
        }
    }

    /** Template and term of the entry that begins at {@code position}, or behind padding there, from the files. */
    private long[] entryAt(final int id, final long recordingId, final long position) {
        for (long at = position; ; ) {
            final long segment = at - at % ThreeMemberCluster.SEGMENT;
            final byte[] bytes = new byte[48];
            try (RandomAccessFile file = new RandomAccessFile(new File(cluster.memberDir(id),
                    "archive/" + recordingId + "-" + segment + ".rec"), "r")) {
                file.seek(at - segment);
                file.readFully(bytes);
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
            final ByteBuffer frame = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
            assertTrue("a frame at " + at, frame.getInt(0) > 0);
            if (frame.getShort(6) == 0) { // padding
                at += (frame.getInt(0) + 31L) & ~31L;
                continue;
            }
            assertEquals(MessageHeaderDecoder.SCHEMA_ID, frame.getShort(36));
            // the term is the first field, in the event of a term too
            return new long[] {frame.getShort(34), frame.getLong(40)};
        }
    }

    /**
     * {@link #member} led alone, was killed and started again with its long log, and the library cut it. Then the
     * leader's log goes on where neither of the others hears it.
     */
    private void aCutLogAndALeaderNobodyHears() {
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            start(i);
        }
        leader = cluster.awaitLeader(30_000).id;
        assertNotEquals(VOTER, leader);
        member = 3 - leader;
        sendAndLevel(FIRST, 0, 1, 2);
        cluster.snapshot(cluster.node(leader), 20_000);
        final long[] snapshotTerm = {-1};
        await("the member's snapshot", () -> {
            try (RecordingLog log = new RecordingLog(cluster.clusterDir(member), false)) {
                final RecordingLog.Entry e = log.getLatestSnapshot(-1);
                snapshotTerm[0] = e == null ? -1 : e.leadershipTermId;
                return e != null;
            }
        });
        cluster.stop(leader);
        await("the member to lead", () -> leads(member));
        start(leader);
        sendAndLevel(5, 0, 1, 2);

        // it leads alone
        final long ledTerm = cluster.node(member).leadershipTermId();
        final int session = cluster.node(member).service.logSession;
        final long heard = recorded(member);
        cluster.node(VOTER).muteLogSession = session;
        cluster.node(leader).muteLogSession = session;
        cluster.send(TAIL, SIZE);
        await("the long tail", () -> recorded(member) >= heard + TAIL * SIZE);
        tailEnd = recorded(member);
        assertTrue("over the end of a segment: " + heard + " " + tailEnd,
                heard < ThreeMemberCluster.SEGMENT && ThreeMemberCluster.SEGMENT < tailEnd);
        cluster.stop(member);
        cluster.node(VOTER).muteLogSession = 0;
        cluster.node(leader).muteLogSession = 0;
        await("the next leader", () -> leads(leader));
        sendAndLevel(5, VOTER, leader);

        // it starts again, and its log is cut
        final AtomicLong serviceTerm = new AtomicLong(snapshotTerm[0]);
        cluster.node(member).afterTerm = serviceTerm::set;
        cluster.node(member).onModuleError = t -> {
            final String text = String.valueOf(t.getMessage());
            final Matcher cut = REPORT.matcher(text);
            if (text.contains(DroppedEntries.LOG_CUT_REPORT) && cut.find()) {
                cuts.add(new Cut(Long.parseLong(cut.group(2)), Long.parseLong(cut.group(1)),
                        serviceTerm.get()));
            }
        };
        start(member);
        await("the member to follow", () -> cluster.node(member).electionState() == ElectionState.CLOSED.code());
        sendAndLevel(5, 0, 1, 2);
        assertEquals("one cut after the start: " + cluster.node(member).errors, 1, cuts.size());
        final Cut cut = cuts.get(0);
        assertEquals("in the term it led alone", ledTerm, cut.inTerm());
        assertTrue("cut in a term later than the service's: " + cut, cut.inTerm() > cut.serviceTerm());
        assertEquals("where the later term begins", term(member, cluster.node(leader).leadershipTermId())
                .termBaseLogPosition, cut.position());

        // both others end at one position, and know that all of it is committed
        oldTerm = cluster.node(leader).leadershipTermId();
        final int leaderSession = cluster.node(leader).service.logSession;
        for (int attempt = 1; ; attempt++) {
            cluster.node(VOTER).muteLogSession = leaderSession;
            cluster.node(member).muteLogSession = leaderSession;
            if (atOneEnd()) {
                break;
            }
            // the leader wrote an entry of its own in between, for a client that is gone
            System.out.println("NOT AT ONE END, attempt " + attempt);
            assertTrue("the logs end apart: " + cluster.describe(), attempt < 5);
            cluster.node(VOTER).muteLogSession = 0;
            cluster.node(member).muteLogSession = 0;
            await("the logs to be one again", this::atOneEnd);
        }
        cluster.send(UNHEARD, SIZE);
        await("the leader's entries", () -> recorded(leader) >= base + UNHEARD * SIZE);
        assertEquals(base, recorded(member));
        assertEquals(base, recorded(VOTER));
        assertTrue("above the cut and below the end before the start: " + cut + ", base " + base + ", " + tailEnd,
                cut.position() < base && base < tailEnd);
    }

    private boolean atOneEnd() {
        for (int i = 0; i < 100; i++) {
            base = recorded(member);
            if (base == recorded(VOTER) && base == cluster.node(member).consensus().commitPositionCounter().get()
                    && base == cluster.node(VOTER).consensus().commitPositionCounter().get()) {
                return true;
            }
            java.util.concurrent.locks.LockSupport.parkNanos(20_000_000L);
        }
        return false;
    }

    @Test(timeout = 240_000)
    public void aFiledTermThatWasGivenUpBehindACutIsNoFinding() {
        aCutLogAndALeaderNobodyHears();

        // leader-elect with the voter's vote; the voter hears no log, so the term is filed and its event is not written
        cluster.node(VOTER).muteLog = true;
        cluster.node(leader).cut = true;
        await("the member to be leader-elect with its term filed",
                () -> cluster.node(member).electionState() == ElectionState.LEADER_READY.code());
        cluster.node(member).cut = true;
        final long givenUp = cluster.node(member).leadershipTermId();
        final RecordingLog.Entry filed = term(member, givenUp);
        assertTrue("a later term", givenUp > oldTerm);
        assertEquals("filed at the end of its log", base, filed.termBaseLogPosition);
        assertEquals("without its event", base, recorded(member));

        // the leader before is heard again and wins with its longer log
        cluster.node(VOTER).muteLog = false;
        cluster.node(VOTER).muteLogSession = 0;
        cluster.node(leader).cut = false;
        await("the leader before to lead again", () -> leads(leader));
        assertEquals("still leader-elect", ElectionState.LEADER_READY.code(), cluster.node(member).electionState());
        assertEquals("without its event", base, recorded(member));
        final long won = cluster.node(leader).leadershipTermId();
        assertTrue(won > givenUp);
        cluster.node(member).muteLogSession = 0;
        cluster.node(member).cut = false;
        await("the member to have the state of the others", () -> cluster.node(member).service.lastPosition > base
                && level(0, 1, 2));

        final long[] there = entryAt(member, filed.recordingId, base);
        assertNotEquals("no event at the base", NewLeadershipTermEventDecoder.TEMPLATE_ID, there[0]);
        assertEquals("an entry of the term before stands there", oldTerm, there[1]);
        assertEquals("filed still", base, term(member, givenUp).termBaseLogPosition);
        // the leader never had that term; its library files one it skipped as empty, where the next one begins
        final RecordingLog.Entry skipped = term(leader, givenUp);
        assertTrue("not at that base: " + skipped, skipped == null
                || skipped.termBaseLogPosition == term(leader, won).termBaseLogPosition);
        assertTrue("the entries above the base are the old term's", term(leader, won).termBaseLogPosition
                >= base + UNHEARD * SIZE);
        assertEquals("no other cut: " + cuts, 1, cuts.size());
        sendAndLevel(5, 0, 1, 2);
        oneLine(filed);
        System.out.println("NO FINDING: " + cuts.get(0) + ", log before the start up to " + tailEnd + ", term "
                + givenUp + " filed at " + base + " and given up, an entry of term " + there[1] + " there, term " + won
                + " at " + term(leader, won).termBaseLogPosition + ", "
                + DroppedEntriesMark.notBegun(cluster.clusterDir(member)));

        // a start applies the same entries again and has only the line to go by
        cluster.stop(member);
        start(member);
        await("the member to follow", () -> cluster.node(member).electionState() == ElectionState.CLOSED.code());
        sendAndLevel(5, 0, 1, 2);
        oneLine(filed);
    }

    private void oneLine(final RecordingLog.Entry filed) {
        assertEquals(List.of(new DroppedEntriesMark.NotBegun(filed.recordingId, filed.leadershipTermId, base, oldTerm)),
                DroppedEntriesMark.notBegun(cluster.clusterDir(member)));
        for (int i = 0; i < ThreeMemberCluster.MEMBERS; i++) {
            cluster.node(i).dropped.check();
            noFinding(i);
            assertEquals(List.of(), DroppedEntriesMark.read(cluster.clusterDir(i)));
        }
    }

    /** The same up to the election; then the term begins, and the member applies entries that the cluster drops. */
    @Test(timeout = 240_000)
    public void entriesThatAreDroppedBehindACutEndTheMember() {
        aCutLogAndALeaderNobodyHears();

        // the leader before hears nobody, as in DroppedEntriesClusterTest
        cluster.node(leader).muteConsensus = true;
        await("the member to lead", () -> leads(member));
        final long ledTerm = cluster.node(member).leadershipTermId();
        await("the voter to have the term", () -> cluster.node(VOTER).electionState() == ElectionState.CLOSED.code()
                && cluster.node(VOTER).leadershipTermId() == ledTerm && recorded(VOTER) == recorded(member));
        assertEquals("the event of its term", ledTerm, entryAt(member, term(member, ledTerm).recordingId, base)[1]);
        cluster.reconnectClient();
        cluster.client();
        cluster.node(VOTER).muteLog = true;
        final long kept = recorded(VOTER);
        final long before = cluster.node(member).service.applied;
        cluster.send(20, SIZE);
        await("the member to apply them", () -> cluster.node(member).service.applied >= before + 20);
        final long applied = cluster.node(member).service.lastPosition;
        noFinding(member);
        cluster.node(member).cut = true;

        // the two others go on without them; the voter has the later term and has to stand for election now
        cluster.stop(VOTER);
        cluster.node(VOTER).appointedLeader = -1;
        cluster.node(VOTER).muteLog = false;
        cluster.node(VOTER).muteLogSession = 0;
        cluster.node(leader).muteConsensus = false;
        start(VOTER);
        await("the voter to lead", () -> leads(VOTER));
        sendAndLevel(5, VOTER, leader);
        final long later = cluster.node(VOTER).leadershipTermId();
        final long laterBase = term(VOTER, later).termBaseLogPosition;
        assertTrue("dropped: " + laterBase + " " + applied, kept <= laterBase && laterBase < applied);
        assertTrue("behind the cut, below the end before the start", cuts.get(0).position() < laterBase
                && laterBase < tailEnd);

        cluster.node(member).muteLogSession = 0;
        cluster.node(member).cut = false;
        final ThreeMemberCluster.Node n = cluster.node(member);
        await("the member to end by itself", n.lifecycle::stopRequested);
        assertEquals(EngineLifecycle.Cause.FATAL, n.lifecycle.cause());
        assertEquals("one finding: " + n.findings, 1, n.findings.size());
        final DroppedEntries.Finding f = n.findings.get(0);
        assertEquals(ledTerm, f.term());
        assertEquals(laterBase, f.base());
        assertEquals(applied, f.applied());
        assertEquals("no line that a term did not begin", List.of(),
                DroppedEntriesMark.notBegun(cluster.clusterDir(member)));
        noFinding(VOTER);
        noFinding(leader);
        System.out.println("FOUND " + f);
    }
}
