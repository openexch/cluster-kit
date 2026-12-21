// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.ArchiveCredentialsRig;
import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.ClusterCredentials;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.archive.codecs.SourceLocation;
import io.aeron.security.CredentialsSupplier;
import io.aeron.security.NullCredentialsSupplier;
import org.agrona.CloseHelper;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The replica archive as {@link ReplicaContexts#archive} builds it, launched on a real driver: a remote session must
 * prove a REPLICA key of the table through the Archive challenge, and may then only list and replay; this process's
 * own clients ({@link ReplicaContexts#localArchiveClient}) may do anything; a config without the key table is refused
 * at build.
 */
public class ReplicaArchiveAccessTest {

    private static final String RECORDED = "aeron:ipc?term-length=64k";
    private static final int RECORDED_STREAM = 4_301;
    private static final int MESSAGES = 20;

    private File dir;
    private ArchivingMediaDriver driver;
    private ReplicaConfig cfg;
    private final List<Throwable> errors = new CopyOnWriteArrayList<>();

    @Before
    public void setUp() throws IOException {
        dir = Files.createTempDirectory("replica-archive-access").toFile();
        cfg = ReplicaContextsTest.base()
                .replicaAddress("localhost")
                .portBase(ReplicaPullSmokeTest.freeBase())
                .slot(3)
                .baseDir(new File(dir, "replica3"))
                .aeronDir(new File(dir, "replica3-driver").getAbsolutePath())
                .archiveSegmentLength(1024 * 1024)
                .build();
        driver = ArchivingMediaDriver.launch(ReplicaContexts.driver(cfg).errorHandler(errors::add),
                ReplicaContexts.archive(cfg, errors::add));
    }

    @After
    public void tearDown() {
        CloseHelper.quietClose(driver);
        IoUtil.delete(dir, true);
    }

    /** A client of the replica archive's UDP control endpoint, as a member's puller builds one. */
    private AeronArchive remote(final CredentialsSupplier credentials) {
        return AeronArchive.connect(new AeronArchive.Context()
                .aeronDirectoryName(cfg.aeronDir)
                .controlRequestChannel(ReplicaContexts.archiveControlChannel(cfg))
                .controlResponseChannel("aeron:udp?endpoint=localhost:0")
                .credentialsSupplier(credentials)
                .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5)));
    }

    private AeronArchive owner() {
        return AeronArchive.connect(ReplicaContexts.localArchiveClient(cfg)
                .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5)));
    }

    /** The owner records {@link #MESSAGES} messages of 64 bytes; returns the recording id. */
    private static long record(final AeronArchive owner) {
        final long subscriptionId = owner.startRecording(RECORDED, RECORDED_STREAM, SourceLocation.LOCAL);
        final long recordingId;
        try (ExclusivePublication pub = owner.context().aeron().addExclusivePublication(RECORDED, RECORDED_STREAM)) {
            final UnsafeBuffer msg = new UnsafeBuffer(new byte[64]);
            long position = 0;
            for (int i = 0; i < MESSAGES; i++) {
                msg.putInt(0, i);
                long r;
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while ((r = pub.offer(msg)) < 0) {
                    if (System.nanoTime() > deadline) {
                        fail("offer stuck: " + r);
                    }
                    Thread.onSpinWait();
                }
                position = r;
            }
            long id;
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while ((id = owner.findLastMatchingRecording(0, RECORDED, RECORDED_STREAM, pub.sessionId())) < 0
                    || owner.getRecordingPosition(id) < position) {
                if (System.nanoTime() > deadline) {
                    fail("the recording never reached " + position);
                }
                Thread.onSpinWait();
            }
            recordingId = id;
        }
        owner.stopRecording(subscriptionId);
        return recordingId;
    }

    private static void assertUnauthorised(final String what, final Runnable request) {
        final ArchiveException e = assertThrows(what + " must be refused", ArchiveException.class, request::run);
        assertEquals(what + ": " + e.getMessage(), ArchiveException.UNAUTHORISED_ACTION, e.errorCode());
    }

    private static void assertRejectedAtConnect(final String what, final Runnable connect) {
        final RuntimeException e = assertThrows(what + " must be rejected at connect", RuntimeException.class,
                connect::run);
        System.out.println("[REPLICA-ARCHIVE] " + what + " rejected: " + e);
    }

    /**
     * A remote session without a valid proof is rejected at connect: no credential, the v1 static credential of the
     * REPLICA key, the REPLICA key id with a wrong secret, and a valid proof of a GATEWAY key (not the reader class).
     * A client on the local control channel without the owner credential is rejected the same way.
     */
    @Test(timeout = 60_000)
    public void aRemoteSessionWithoutAValidReplicaProofIsRejected() {
        assertRejectedAtConnect("no credential", () -> remote(new NullCredentialsSupplier()).close());
        assertRejectedAtConnect("the v1 static credential",
                () -> remote(ArchiveCredentialsRig.staticFrame(ArchiveCredentialsRig.PEER)).close());
        assertRejectedAtConnect("a wrong secret",
                () -> remote(ArchiveCredentialsRig.WRONG_SECRET.archiveSupplier()).close());
        assertRejectedAtConnect("a GATEWAY key",
                () -> remote(ClusterCredentials.fromSpec(ArchiveCredentialsRig.GATEWAY_SPEC).archiveSupplier())
                        .close());
        assertRejectedAtConnect("a local client without the owner credential",
                () -> AeronArchive.connect(ReplicaContexts.localArchiveClient(cfg)
                        .credentialsSupplier(new NullCredentialsSupplier())
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5))).close());
        assertNoFaults();
    }

    /** Archive warnings ({@code ArchiveEvent}: a rejected or unauthorised request) are expected; nothing else is. */
    private void assertNoFaults() {
        for (final Throwable t : errors) {
            assertTrue("archive fault: " + t, t instanceof io.aeron.archive.client.ArchiveEvent);
        }
    }

    /**
     * A member-class reader lists and replays a recording the owner made, and is refused every writing request:
     * purge, start recording, replicate into this archive, truncate, stop a replay. The owner then purges the same
     * recording: the owner's authority is unchanged.
     */
    @Test(timeout = 60_000)
    public void aReplicaReaderListsAndReplaysAndIsRefusedEveryWrite() {
        try (AeronArchive owner = owner()) {
            final long recordingId = record(owner);
            try (AeronArchive reader = remote(ArchiveCredentialsRig.PEER.archiveSupplier())) {
                final long[] listed = {-1};
                final int n = reader.listRecordingsForUri(0, 10, "ipc", RECORDED_STREAM,
                        (cs, c, id, st, sp, start, stop, it, sfl, tbl, mtu, sid, str, sc, oc, si) -> listed[0] = id);
                assertEquals(1, n);
                assertEquals(recordingId, listed[0]);
                assertEquals(1, reader.listRecording(recordingId,
                        (cs, c, id, st, sp, start, stop, it, sfl, tbl, mtu, sid, str, sc, oc, si) -> { }));

                final int[] seen = {0};
                try (Subscription replay = reader.replay(recordingId, 0, AeronArchive.NULL_LENGTH,
                        "aeron:ipc", 4_302)) {
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (seen[0] < MESSAGES) {
                        if (System.nanoTime() > deadline) {
                            fail("replayed " + seen[0] + " of " + MESSAGES);
                        }
                        if (replay.poll((buffer, offset, length, header) -> {
                            assertEquals(seen[0], buffer.getInt(offset));
                            seen[0]++;
                        }, 10) == 0) {
                            Thread.onSpinWait();
                        }
                    }
                }

                assertUnauthorised("purge", () -> reader.purgeRecording(recordingId));
                assertUnauthorised("start recording",
                        () -> reader.startRecording("aeron:ipc?term-length=64k", 4_303, SourceLocation.LOCAL));
                assertUnauthorised("replicate into this archive", () -> reader.replicate(recordingId,
                        io.aeron.Aeron.NULL_VALUE, AeronArchive.Configuration.CONTROL_STREAM_ID_DEFAULT,
                        ReplicaContexts.archiveControlChannel(cfg), null));
                assertUnauthorised("truncate", () -> reader.truncateRecording(recordingId, 0));
                assertUnauthorised("stop a replay", () -> reader.stopReplay(0));
                assertUnauthorised("stop all replays", () -> reader.stopAllReplays(recordingId));
            }
            final long[] stop = {-1};
            assertEquals(1, owner.listRecording(recordingId,
                    (cs, c, id, st, sp, start, s, it, sfl, tbl, mtu, sid, str, sc, oc, si) -> stop[0] = s));
            assertTrue("the refused requests left the recording whole", stop[0] > 0);
            owner.purgeRecording(recordingId);
            assertEquals(0, owner.listRecording(recordingId,
                    (cs, c, id, st, sp, start, s, it, sfl, tbl, mtu, sid, str, sc, oc, si) -> { }));
        }
        assertNoFaults();
        assertEquals("one unauthorised warning per refused request: " + errors, 6, errors.stream()
                .filter(t -> String.valueOf(t.getMessage()).contains("unauthorised archive action")).count());
    }

    /** The replica does not start without the key table, with an empty one, or with one holding no REPLICA key. */
    @Test
    public void aReplicaWithoutReaderKeysIsRefusedAtBuild() {
        assertEquals("CORE_AUTH_KEYS is required: the replica archive admits a remote session only with a proof of"
                        + " a REPLICA key of the table",
                assertThrows(IllegalArgumentException.class,
                        () -> ReplicaContextsTest.base().archiveKeys(null).build()).getMessage());
        assertEquals("KITTEST_AUTH_KEYS is required: it is empty, and the replica archive admits a remote session"
                        + " only with a proof of a REPLICA key of the table",
                assertThrows(IllegalArgumentException.class, () -> ReplicaContextsTest.base()
                        .archiveKeys(AuthKeyTable.empty(ArchiveCredentialsRig.POLICY)).build()).getMessage());
        assertEquals("KITTEST_AUTH_KEYS has no REPLICA key: the replica archive admits only REPLICA readers (the"
                        + " members pulling shadows)",
                assertThrows(IllegalArgumentException.class, () -> ReplicaContextsTest.base()
                        .archiveKeys(AuthKeyTable.fromSpec(ArchiveCredentialsRig.GATEWAY_SPEC + "::users=*",
                                ArchiveCredentialsRig.POLICY)).build()).getMessage());
        assertNull(ReplicaConfig.Builder.archiveKeysRefusal(ArchiveCredentialsRig.keys()));
    }
}
