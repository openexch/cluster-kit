// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.BuildInfo;
import com.openexchange.cluster.EncodeTime;
import com.openexchange.cluster.ConsensusReadiness.LeaderCheckpoint;
import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.member.ArmedWriter;
import com.openexchange.cluster.member.MemberShadowFaults;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.MemberShadowProducer;
import com.openexchange.cluster.member.SnapshotMode;
import com.openexchange.cluster.member.StateCheck;
import com.openexchange.cluster.member.StateCheckAnswer;
import com.openexchange.cluster.member.StateCheckAnswer.Reason;
import com.openexchange.cluster.member.StateCheckAnswer.State;
import com.openexchange.cluster.member.StateCheckRequest;
import io.aeron.archive.client.AeronArchive;
import org.agrona.MutableDirectBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The state check from the request file to the answer, on one member with a real writer and archive. */
public class StateCheckTest {

    private static final BuildInfo BUILD = new BuildInfo("1.2.3", "abc1234");
    private static final int LEADER = 0;
    private static final int DESIGNATED = 1;
    private static final int OTHER = 2;

    private FloorRig rig;
    private MemberShadowHousekeeping hk;
    private SnapshotLogPruner pruner;
    private MemberShadowProducer producer;
    private StateCheck check;
    private int self;
    private long term = 5;
    private boolean ready = true;
    private boolean skipWindow;
    private byte state = 7;
    private int encodings;
    private RuntimeException encodeFails;
    private Runnable whileEncoding = () -> { };
    private Map<String, String> settings = Map.of("SHADOW_PRODUCER", "designated-follower");
    private int ids;
    private long position = 1 << 20;

    private final ShadowEngine engine = (ShadowEngine)Proxy.newProxyInstance(getClass().getClassLoader(),
            new Class<?>[] {ShadowEngine.class}, (proxy, method, args) -> switch (method.getName()) {
                case "engineId" -> ShadowRig.ENGINE;
                case "serialize" -> {
                    encodings++;
                    whileEncoding.run();
                    if (encodeFails != null) {
                        throw encodeFails;
                    }
                    ((MutableDirectBuffer)args[0]).setMemory(0, 1_000, state);
                    yield 1_000;
                }
                default -> throw new AssertionError(method);
            });

    @Before
    public void aMemberWithAnArmedWriter() throws Exception {
        member(new FloorRig(true));
    }

    private void member(final FloorRig on) throws Exception {
        rig = on;
        final AeronArchive.Context archive = new AeronArchive.Context()
                .aeronDirectoryName(rig.rig.fixture.aeronDirectoryName()).controlRequestChannel("aeron:ipc")
                .controlResponseChannel("aeron:ipc");
        hk = ShadowMemoryProcessTest.housekeeping(rig, "16", () -> ShadowRig.GENESIS, archive.clone(),
                (request, result) -> { });
        pruner = new SnapshotLogPruner(rig.clusterDir, archive, 0, () -> true).wake(() -> true).onWake(hk);
        PrunerSeams.retentionFloorGivenUp(pruner);
        PrunerSeams.paces(pruner, 50, 100).start();
        await("the writer", () -> ArmedWriter.isArmed(hk));
    }

    @After
    public void stop() throws Exception {
        if (check != null) {
            check.close();
        }
        PrunerSeams.stopped(pruner);
        hk.close();
        rig.close();
    }

    private static void await(final String what, final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + 30_000_000_000L;
        while (!done.getAsBoolean()) {
            assertTrue("waited for " + what, System.nanoTime() < deadline);
            Thread.sleep(10);
        }
    }

    /** A process of member {@code id}: its producer and its check, as an engine wires them. */
    private void process(final int id, final boolean armedWriter) {
        if (check != null) {
            check.close();
        }
        self = id;
        producer = new MemberShadowProducer(new MemberShadowProducer.Host(SnapshotMode.SHADOW,
                ShadowProducerSettings.parse(settings::get),
                new NodeReadiness(), () -> ready, () -> null, () -> new LeaderCheckpoint(term, 0, 1_000, 0, 0),
                () -> self == LEADER, () -> term, () -> 0L, () -> skipWindow, () -> armedWriter ? hk : null,
                () -> MemberShadowFaults.NONE, 60_000));
        producer.members("0,a:1,a:2,a:3,a:4,a:5|1,b:1,b:2,b:3,b:4,b:5|2,c:1,c:2,c:3,c:4,c:5|");
        producer.receiverWindow(16 << 20);
        check = new StateCheck(rig.clusterDir, () -> ShadowRig.GENESIS, BUILD);
        producer.stateCheck(check);
    }

    private void process(final int id) {
        process(id, true);
    }

    private void background() {
        producer.onBackgroundWork(System.nanoTime(), position, self);
    }

    private String write(final long genesis, final long aheadMs, final int maxPauseMs, final boolean write)
            throws IOException {
        final String id = "r-" + ++ids;
        put(new StateCheckRequest(id, genesis, System.currentTimeMillis() + aheadMs, maxPauseMs, write).encode());
        return id;
    }

    private void put(final byte[] bytes) throws IOException {
        final Path file = StateCheckRequest.file(rig.clusterDir);
        Files.createDirectories(file.getParent());
        final Path temp = file.resolveSibling(StateCheckRequest.TEMP_FILE_NAME);
        Files.write(temp, bytes);
        Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private StateCheckAnswer answerOf(final String id, final State until) throws InterruptedException {
        await(until + " of " + id + ", now " + check.answer(), () -> {
            background();
            final StateCheckAnswer a = check.answer();
            return a.state() == until && java.util.Objects.equals(id, a.id());
        });
        return check.answer();
    }

    private void refused(final Reason reason, final String id) throws InterruptedException {
        assertEquals(reason, answerOf(id, State.NOT_KNOWN).reason());
        assertNull(check.answer().digest());
    }

    private String arm(final boolean write) throws Exception {
        final String id = write(ShadowRig.GENESIS, 60_000, 3_000, write);
        answerOf(id, State.ARMED);
        return id;
    }

    private String snapshot(final boolean imageBeside) {
        position += 4_096;
        return at(position, imageBeside);
    }

    private String at(final long p, final boolean imageBeside) {
        return producer.onClusterAction(p, imageBeside, false, self, 1_000 + p, 1, 0, engine, ShadowRig.ID);
    }

    private Long imageDigest(final long p) {
        final ShadowCatalog c = rig.rig.catalog();
        c.verifyAllComplete();
        return c.scan().verified().stream().filter(v -> v.logPosition() == p).map(v -> v.copies().get(0).header().payloadDigest())
                .findFirst().orElse(null);
    }

    @Test(timeout = 120_000)
    public void everyRoleGivesTheDigestTheImageHas() throws Exception {
        process(DESIGNATED);
        String id = arm(false);
        assertEquals("aligned", snapshot(true));
        final StateCheckAnswer written = answerOf(id, State.MEASURED);
        assertEquals("one encoding for the image and the check", 1, encodings);
        assertEquals(imageDigest(position), written.digest());
        assertEquals(new StateCheckAnswer(id, State.MEASURED, position, 5L, false, written.digest(), 7, "1.2.3/abc1234",
                1_000L, written.encodeMs(), true, null), written);

        process(LEADER);
        id = arm(false);
        assertEquals("skipped:leader", at(position, true));
        final StateCheckAnswer leader = answerOf(id, State.MEASURED);
        assertEquals(2, encodings);
        assertEquals(written.digest(), leader.digest());
        assertEquals(true, leader.leader());
        assertEquals("nothing is written", false, leader.imageWritten());
        assertNull("nor tried", leader.reason());

        process(OTHER);
        state = 8;
        id = arm(false);
        assertEquals("skipped:not_designated", at(position, true));
        final StateCheckAnswer changed = answerOf(id, State.MEASURED);
        assertNotEquals("another state", written.digest(), changed.digest());
        assertEquals(false, changed.imageWritten());
        assertNull(changed.reason());
    }

    @Test(timeout = 120_000)
    public void oneRequestIsOneSnapshotAndNoRequestIsNone() throws Exception {
        process(LEADER);
        snapshot(true);
        assertEquals("unarmed: nothing is encoded", 0, encodings);
        assertEquals(State.IDLE, check.answer().state());
        final String id = arm(false);
        snapshot(true);
        final StateCheckAnswer first = answerOf(id, State.MEASURED);
        snapshot(true);
        put(new StateCheckRequest(id, ShadowRig.GENESIS, System.currentTimeMillis() + 30_000, 3_000, false).encode());
        Thread.sleep(600);
        background();
        snapshot(true);
        assertEquals(1, encodings);
        assertEquals("the answer stays", first, check.answer());
    }

    @Test(timeout = 120_000)
    public void aFollowerThatIsNotDesignatedWritesWhenAsked() throws Exception {
        process(OTHER);
        final String id = arm(true);
        assertEquals("skipped:not_designated", snapshot(true));
        final StateCheckAnswer a = answerOf(id, State.MEASURED);
        assertEquals(true, a.imageWritten());
        assertNull(a.reason());
        assertEquals(1, encodings);
        assertEquals(imageDigest(position), a.digest());
        // the writer takes no position twice: the digest stands, the write is said to have failed
        final String again = arm(true);
        at(position, true);
        final StateCheckAnswer b = answerOf(again, State.MEASURED);
        assertEquals(a.digest(), b.digest());
        assertEquals(false, b.imageWritten());
        assertEquals(Reason.WRITE_FAILED, b.reason());
    }

    @Test(timeout = 120_000)
    public void theRequestsThatAreNotTaken() throws Exception {
        process(LEADER);
        refused(Reason.OTHER_GENESIS, write(ShadowRig.GENESIS + 1, 60_000, 3_000, false));
        refused(Reason.EXPIRED, write(ShadowRig.GENESIS, -1, 3_000, false));
        refused(Reason.TOO_FAR_AHEAD, write(ShadowRig.GENESIS, 16 * 60_000, 3_000, false));
        refused(Reason.WRITE_ON_LEADER, write(ShadowRig.GENESIS, 60_000, 3_000, true));
        put("format=state-check/1\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        refused(Reason.MALFORMED, null);
        ready = false;
        refused(Reason.NOT_READY, write(ShadowRig.GENESIS, 60_000, 3_000, false));
        ready = true;
        put(new StateCheckRequest("r-1", ShadowRig.GENESIS, System.currentTimeMillis() + 60_000, 9, false).encode());
        refused(Reason.ID_USED, "r-1");
        process(LEADER, false);
        refused(Reason.NO_WRITER, write(ShadowRig.GENESIS, 60_000, 3_000, false));
        snapshot(true);
        assertEquals(0, encodings);
    }

    @Test(timeout = 120_000)
    public void aRestartForgetsTheRequest() throws Exception {
        process(LEADER);
        final String id = arm(false);
        process(LEADER);
        refused(Reason.OLDER_THAN_PROCESS, id);
        snapshot(true);
        assertEquals(0, encodings);
    }

    /** What ends an armed request: each step is done after arming, then a snapshot is taken. */
    private void ended(final Reason reason, final boolean imageBeside, final Function<String, Void> step)
            throws Exception {
        process(LEADER);
        final String id = arm(false);
        step.apply(id);
        snapshot(imageBeside);
        assertEquals(reason, check.answer().reason());
        assertEquals(State.NOT_KNOWN, check.answer().state());
        assertEquals(id, check.answer().id());
        assertEquals("nothing is encoded", 0, encodings);
        term = 5;
        ready = true;
        skipWindow = false;
    }

    @Test(timeout = 120_000)
    public void whatEndsAnArmedRequest() throws Exception {
        ended(Reason.LEADER_CHANGED, true, id -> {
            term = 6;
            return null;
        });
        ended(Reason.LEADER_CHANGED, true, id -> {
            term = 6;
            background();
            term = 5; // seen between two log entries: it does not come back
            background();
            return null;
        });
        ended(Reason.LEADER_CHANGED, true, id -> {
            self = OTHER;
            return null;
        });
        ended(Reason.NOT_READY, true, id -> {
            ready = false;
            return null;
        });
        ended(Reason.SKIP_WINDOW, true, id -> {
            skipWindow = true;
            return null;
        });
        ended(Reason.FULL_IMAGE, false, id -> null);
        ended(Reason.WITHDRAWN, true, id -> {
            try {
                Files.delete(StateCheckRequest.file(rig.clusterDir));
                await("withdrawn", () -> check.answer().state() == State.NOT_KNOWN);
            } catch (final Exception e) {
                throw new AssertionError(e);
            }
            return null;
        });
    }

    @Test(timeout = 120_000)
    public void itsTimeEnds() throws Exception {
        process(LEADER);
        final String id = write(ShadowRig.GENESIS, 1_500, 3_000, false);
        answerOf(id, State.ARMED);
        refused(Reason.EXPIRED, id);
        snapshot(true);
        assertEquals(0, encodings);
    }

    /** The snapshot has taken it: neither its file nor its time ends it any more. */
    @Test(timeout = 120_000)
    public void aRequestInWorkIsFinished() throws Exception {
        process(LEADER);
        final String id = write(ShadowRig.GENESIS, 1_000, 3_000, false);
        answerOf(id, State.ARMED);
        whileEncoding = () -> {
            try {
                Files.delete(StateCheckRequest.file(rig.clusterDir));
                Thread.sleep(1_500);
            } catch (final Exception e) {
                throw new AssertionError(e);
            }
        };
        snapshot(true);
        final StateCheckAnswer a = answerOf(id, State.MEASURED);
        assertEquals(position, (long)a.position());
        assertTrue("the pause is told: " + a.encodeMs(), a.encodeMs() >= 1_500);
    }

    @Test(timeout = 120_000)
    public void anEncodingThatFailsIsAnAnswerAndTheSnapshotGoesOn() throws Exception {
        process(LEADER);
        String id = arm(false);
        encodeFails = new IllegalStateException("injected");
        assertEquals("skipped:leader", snapshot(true));
        refused(Reason.ENCODE_FAILED, id);
        id = arm(false);
        encodeFails = new IndexOutOfBoundsException("injected");
        assertEquals("skipped:leader", snapshot(true));
        refused(Reason.BUFFER_TOO_SMALL, id);
        process(DESIGNATED);
        id = arm(false);
        encodings = 0;
        snapshot(true);
        refused(Reason.BUFFER_TOO_SMALL, id);
        assertEquals("not tried a second time", 1, encodings);
    }

    /** What the last encoding took decides whether the next one is asked of the member. */
    @Test(timeout = 120_000)
    public void aPauseAboveTheLimitIsRefusedBeforeEncoding() throws Exception {
        process(DESIGNATED);
        position += 4_096;
        producer.onClusterAction(position, true, false, self, 1_000 + position, 1, 4_000_000_000L, engine, ShadowRig.ID);
        await("the write", () -> ArmedWriter.isIdle(hk));
        encodings = 0;
        refused(Reason.PAUSE_TOO_LONG, write(ShadowRig.GENESIS, 60_000, 3_000, false));
        snapshot(false);
        assertEquals(0, encodings);
        answerOf(write(ShadowRig.GENESIS, 60_000, 5_000, false), State.ARMED);
    }

    /** The last encoding took no time, this one never ends: the member goes on at the limit. Never with an image due. */
    @Test(timeout = 120_000)
    public void anEncodingForTheCheckAloneEndsAtTheLimit() throws Exception {
        whileEncoding = () -> {
            final long until = System.nanoTime() + 2_000_000_000L;
            while (System.nanoTime() < until) {
                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
                com.openexchange.cluster.LongWork.serve();
            }
        };
        process(LEADER);
        String id = write(ShadowRig.GENESIS, 60_000, 500, false);
        answerOf(id, State.ARMED);
        final long began = System.nanoTime();
        assertEquals("skipped:leader", snapshot(true));
        final long tookMs = (System.nanoTime() - began) / 1_000_000;
        assertTrue("took " + tookMs, tookMs >= 500 && tookMs < 1_900);
        refused(Reason.PAUSE_TOO_LONG, id);

        process(OTHER);
        id = write(ShadowRig.GENESIS, 60_000, 500, true);
        answerOf(id, State.ARMED);
        snapshot(true);
        answerOf(id, State.MEASURED);
        await("the image", () -> imageDigest(position) != null);
    }

    /**
     * No image, a stub snapshot, no measurement: the buffer (16 MB) says 84 ms. A leader writes nothing, so it tries, and
     * an encoding that takes longer ends at the limit. A follower that is to write keeps the guess.
     */
    @Test(timeout = 120_000)
    public void aLeaderThatKnowsNoSizeTriesUpToTheLimit() throws Exception {
        stop();
        member(new FloorRig());
        process(OTHER);
        refused(Reason.PAUSE_UNKNOWN, write(ShadowRig.GENESIS, 60_000, 50, true));

        process(LEADER);
        String id = write(ShadowRig.GENESIS, 60_000, 50, false);
        answerOf(id, State.ARMED);
        encodings = 0;
        whileEncoding = () -> {
            final long until = System.nanoTime() + 2_000_000_000L;
            while (System.nanoTime() < until) {
                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
                com.openexchange.cluster.LongWork.serve();
            }
        };
        final long began = System.nanoTime();
        assertEquals("skipped:leader", snapshot(true));
        final long tookMs = (System.nanoTime() - began) / 1_000_000;
        assertTrue("took " + tookMs, tookMs >= 50 && tookMs < 1_000);
        refused(Reason.PAUSE_TOO_LONG, id);
        assertEquals(1, encodings);

        whileEncoding = () -> { };
        id = write(ShadowRig.GENESIS, 60_000, 50, false);
        answerOf(id, State.ARMED);
        snapshot(true);
        assertEquals(1_000L, (long)answerOf(id, State.MEASURED).bytes());
    }

    private void encodedIn(final long ns) throws Exception {
        position += 4_096;
        producer.onClusterAction(position, true, false, self, 1_000 + position, 1, ns, engine, ShadowRig.ID);
        await("the write", () -> ArmedWriter.isIdle(hk));
        await("the time on disk", () -> EncodeTime.read(rig.clusterDir, self) != null
                && EncodeTime.read(rig.clusterDir, self).ns() == ns);
    }

    /** A new process goes by what this member's last encoding took, also when that is longer than the assumption. */
    @Test(timeout = 120_000)
    public void theLastEncodingOfAnEarlierProcessCounts() throws Exception {
        process(DESIGNATED);
        encodedIn(4_000_000_000L);
        process(DESIGNATED);
        encodings = 0;
        refused(Reason.PAUSE_TOO_LONG, write(ShadowRig.GENESIS, 60_000, 3_000, false));
        assertEquals(0, encodings);
        answerOf(write(ShadowRig.GENESIS, 60_000, 5_000, false), State.ARMED);
    }

    /** Without a measurement the refusal says that it rests on a guess; with one of an earlier process it is none. */
    @Test(timeout = 120_000)
    public void aGuessIsNamedAndAMeasurementReplacesIt() throws Exception {
        settings = Map.of("SHADOW_PRODUCER", "designated-follower",
                ShadowProducerSettings.SERIALIZE_ESTIMATE_MS, "4000");
        process(DESIGNATED);
        refused(Reason.PAUSE_UNKNOWN, write(ShadowRig.GENESIS, 60_000, 3_000, false));
        encodedIn(1_000_000_000L);
        process(DESIGNATED);
        answerOf(write(ShadowRig.GENESIS, 60_000, 3_000, false), State.ARMED);
    }

    /** The directory of another member, copied here with its file. */
    @Test(timeout = 120_000)
    public void theTimeOfAnotherMemberIsNoMeasurement() throws Exception {
        process(DESIGNATED);
        encodedIn(4_000_000_000L);
        process(OTHER);
        answerOf(write(ShadowRig.GENESIS, 60_000, 3_000, false), State.ARMED);
    }

    /** A leader writes no image: the check's own encoding is the only one it has. */
    @Test(timeout = 120_000)
    public void theEncodingOfACheckCountsForTheNextProcess() throws Exception {
        process(LEADER);
        final String id = arm(false);
        whileEncoding = () -> {
            try {
                Thread.sleep(1_200);
            } catch (final InterruptedException e) {
                throw new AssertionError(e);
            }
        };
        snapshot(true);
        answerOf(id, State.MEASURED);
        await("the time on disk", () -> EncodeTime.read(rig.clusterDir, LEADER) != null);
        // the snapshot this member goes by for its size is smaller than what it just encoded
        refused(Reason.PAUSE_TOO_LONG, write(ShadowRig.GENESIS, 60_000, 1_190, false));
        process(LEADER);
        refused(Reason.PAUSE_TOO_LONG, write(ShadowRig.GENESIS, 60_000, 300, false)); // the full snapshot here is smaller than 1 kB
    }

    /** The last encoding before a clean stop: close() may come before the next look, or in the middle of the write. */
    @Test(timeout = 120_000)
    public void aStopKeepsTheLastTime() throws Exception {
        for (int i = 1; i <= 24; i++) {
            process(DESIGNATED);
            Thread.sleep(i % 4);
            position += 4_096;
            assertEquals("aligned", producer.onClusterAction(position, true, false, self, 1_000 + position, 1, i, engine,
                    ShadowRig.ID));
            Thread.sleep(i % 7);
            check.close();
            final long expected = i;
            await("the time of encoding " + i, () -> EncodeTime.read(rig.clusterDir, DESIGNATED) != null
                    && EncodeTime.read(rig.clusterDir, DESIGNATED).ns() == expected);
            await("the write", () -> ArmedWriter.isIdle(hk));
        }
    }
}
