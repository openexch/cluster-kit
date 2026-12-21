// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.auth.AuthPolicy;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.cluster.testkit.RecordedLogFixture;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.security.NullCredentialsSupplier;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The kit's clients of a member archive present the credential their host gives them, and there is no form of them
 * without one. A real protected archive (its control sessions judged by the kit {@code ClusterAuthenticator}) with a
 * UDP control channel: the peer read ({@link LogExtent#remoteContext}, behind the catch-up watchdog and the follower
 * retention floor) and the staging archive's replication ({@link StagingArchive}, behind {@link BundleCapture}) each
 * reach it with the REPLICA credential, and each is refused with the same key id and a wrong secret (the negative
 * control: the credential is what is checked, not just a session). The external purge tool is gone.
 */
public class ArchiveClientCredentialsTest {

    private static final int LOG_STREAM_ID = 5001;
    private static final long TIMEOUT_MS = 5_000;
    private static final ArchiveDurability DURABILITY =
            new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 1L << 30);

    /** A protected source archive holding one stopped log recording. */
    private static final class Source implements AutoCloseable {
        final int port = TestPorts.freeUdpPort();
        final RecordedLogFixture fixture = ArchiveCredentialsRig.protectedArchive(port);
        final long recordingId;
        final long stop;

        Source() {
            final RecordedLogFixture.RawRecording log = fixture.record("aeron:ipc?term-length=64k", LOG_STREAM_ID);
            final UnsafeBuffer chunk = new UnsafeBuffer(new byte[992]);
            for (int i = 0; i < 40; i++) {
                chunk.putInt(0, i);
                log.offer(chunk, 0, chunk.capacity());
            }
            stop = log.stopRecording();
            recordingId = log.recordingId();
        }

        String endpoint() {
            return "localhost:" + port;
        }

        @Override
        public void close() {
            fixture.close();
        }
    }

    private static AeronArchive.Context peerContext(final Source src, final io.aeron.security.CredentialsSupplier c,
                                                    final List<Throwable> errors) {
        return LogExtent.remoteContext(src.fixture.aeron(), null, src.endpoint(), "localhost", TIMEOUT_MS, c,
                errors::add);
    }

    @Test
    public void thePeerReadPresentsTheHostsCredential() {
        final List<Throwable> errors = new CopyOnWriteArrayList<>();
        try (Source src = new Source()) {
            try (AeronArchive peer = AeronArchive.connect(peerContext(src, ArchiveCredentialsRig.PEER.archiveSupplier(),
                    errors))) {
                final LogExtent extent = LogExtent.byStream(peer, LOG_STREAM_ID);
                assertNotNull("the protected archive answered the REPLICA reader", extent);
                assertEquals(src.recordingId, extent.recordingId);
                assertEquals(src.stop, extent.position);
            }
            // negative controls: the REPLICA key id with a wrong secret, and no credential at all
            final RuntimeException refused = assertThrows("a wrong secret was admitted", RuntimeException.class,
                    () -> AeronArchive.connect(peerContext(src, ArchiveCredentialsRig.WRONG_SECRET.archiveSupplier(),
                            errors)).close());
            // what the follower floor and the catch-up watchdog log for it: a rejection, never a timeout
            assertTrue(String.valueOf(refused), LogExtent.isAuthenticationRejected(refused));
            assertTrue(LogExtent.describeFailure(refused).startsWith("authentication rejected"));
            final RuntimeException timeout = new io.aeron.exceptions.TimeoutException("connect timed out");
            assertFalse(LogExtent.isAuthenticationRejected(timeout));
            assertFalse(LogExtent.isCredentialRefused(timeout));
            assertTrue(LogExtent.isCredentialRefused(refused));
            // an admitted session whose class may not send the request: the same configuration error
            final io.aeron.archive.client.ArchiveException unauthorised = new io.aeron.archive.client.ArchiveException(
                    "ERROR - unauthorised action", io.aeron.archive.client.ArchiveException.UNAUTHORISED_ACTION, 7);
            assertTrue(LogExtent.isCredentialRefused(new IllegalStateException("wrapped", unauthorised)));
            assertTrue(LogExtent.describeFailure(unauthorised).startsWith("unauthorised action"));
            assertEquals(String.valueOf(timeout), LogExtent.describeFailure(timeout));
            assertThrows("a session without a credential was admitted", RuntimeException.class,
                    () -> AeronArchive.connect(peerContext(src, new NullCredentialsSupplier(), errors)).close());
        }
    }

    @Test
    public void thePeerReadHasNoUncredentialedForm() {
        final NullPointerException e = assertThrows(NullPointerException.class, () -> LogExtent.remoteContext(null,
                "/nowhere", "localhost:1", "localhost", TIMEOUT_MS, null, t -> { }));
        assertTrue(e.getMessage(), e.getMessage().startsWith("credentials"));
    }

    @Test
    public void theStagingArchiveReplicatesWithTheCallersCredential() throws Exception {
        try (Source src = new Source()) {
            final File root = Files.createTempDirectory("kit-staging-creds-").toFile();
            try (StagingArchive staging = StagingArchive.launch(root, DURABILITY,
                    ArchiveCredentialsRig.PEER.archiveSupplier())) {
                final long staged = staging.replicate(src.fixture.controlChannel(), src.recordingId,
                        Aeron.NULL_VALUE, AeronArchive.NULL_POSITION);
                assertEquals("the whole recording replicated", src.stop, staging.stopPosition(staged));
            } finally {
                IoUtil.delete(root, true);
            }

            // negative control: the same replication with the wrong secret is refused by the source
            final File wrongRoot = Files.createTempDirectory("kit-staging-creds-").toFile();
            try (StagingArchive staging = StagingArchive.launch(wrongRoot, DURABILITY,
                    ArchiveCredentialsRig.WRONG_SECRET.archiveSupplier())) {
                final RuntimeException refused = assertThrows(RuntimeException.class, () -> staging.replicate(
                        src.fixture.controlChannel(), src.recordingId, Aeron.NULL_VALUE, AeronArchive.NULL_POSITION));
                assertFalse("nothing staged", staging.archive().listRecordings(0, 10,
                        (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p) -> { }) > 0);
                assertNotNull(refused.getMessage());
            } finally {
                IoUtil.delete(wrongRoot, true);
            }
        }
    }

    @Test
    public void theStagingArchiveHasNoUncredentialedForm() throws Exception {
        final File root = Files.createTempDirectory("kit-staging-creds-").toFile();
        try {
            assertThrows(NullPointerException.class, () -> StagingArchive.launch(root, DURABILITY, null));
            assertFalse("nothing launched", new File(root, "archive").exists());
        } finally {
            IoUtil.delete(root, true);
        }
    }

    @Test
    public void bundleCaptureRequiresAReplicaCredentialInTheEnvironment() {
        final AuthPolicy policy = ArchiveCredentialsRig.POLICY;
        final String env = policy.credentialEnv();
        System.clearProperty(policy.credentialProperty());
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> BundleCapture.sourceCredentials(policy, name -> null));
        assertEquals(env + " is not set; this client cannot authenticate to the kittest cluster", e.getMessage());

        e = assertThrows(IllegalStateException.class, () -> BundleCapture.sourceCredentials(policy,
                name -> name.equals(env) ? ArchiveCredentialsRig.GATEWAY_SPEC : null));
        assertTrue(e.getMessage(), e.getMessage().startsWith(env + " claims class GATEWAY")
                && !e.getMessage().contains("3333"));

        final java.util.function.Function<String, String> peer =
                name -> name.equals(env) ? ArchiveCredentialsRig.PEER_SPEC : null;
        assertEquals(ClusterSessionClass.REPLICA, BundleCapture.sourceCredentials(policy, peer).sessionClass());
        assertEquals(7, BundleCapture.sourceCredentials(policy, peer).keyId());
    }

    /**
     * The production entry point ({@code BundleCapture.run} calls the one-argument form) checks the real system
     * properties: a set credential property is refused even beside a valid environment variable, without its value.
     */
    @Test
    public void bundleCaptureRefusesASetCredentialProperty() {
        final AuthPolicy policy = ArchiveCredentialsRig.POLICY;
        final String env = policy.credentialEnv();
        try {
            System.setProperty(policy.credentialProperty(), ArchiveCredentialsRig.PEER_SPEC);
            IllegalStateException e = assertThrows(IllegalStateException.class,
                    () -> BundleCapture.sourceCredentials(policy));
            assertTrue(e.getMessage(), e.getMessage().startsWith("-D" + policy.credentialProperty() + " is set")
                    && e.getMessage().contains(env) && !e.getMessage().contains("2222"));
            e = assertThrows(IllegalStateException.class, () -> BundleCapture.sourceCredentials(policy,
                    name -> name.equals(env) ? ArchiveCredentialsRig.PEER_SPEC : null));
            assertTrue(e.getMessage(), e.getMessage().startsWith("-D" + policy.credentialProperty() + " is set")
                    && !e.getMessage().contains("2222"));
        } finally {
            System.clearProperty(policy.credentialProperty());
        }
    }

    @Test
    public void bundleCaptureHasNoUncredentialedForm() throws Exception {
        final File work = Files.createTempDirectory("kit-bundle-creds-").toFile();
        try {
            assertThrows(NullPointerException.class, () -> BundleCapture.capture(work, "aeron:udp?endpoint=localhost:1",
                    new File(work, "staging"), new File(work, "bundles"), "test", 0,
                    new BundleCapture.EngineSchema(901, 5), -1, null));
            assertFalse("nothing staged", new File(work, "staging").exists());
        } finally {
            IoUtil.delete(work, true);
        }
    }

    /** A member archive admits a purge only from the engine's own session: the command line purge is deleted. */
    @Test
    public void thereIsNoExternalPurgeTool() {
        assertThrows(NoSuchMethodException.class, () -> ArchiveHousekeeping.class.getMethod("main", String[].class));
        for (final java.lang.reflect.Method m : ArchiveHousekeeping.class.getDeclaredMethods()) {
            if (java.lang.reflect.Modifier.isPublic(m.getModifiers())) {
                assertEquals("the one entry point is the engine pruner's purge", "purgeBelow", m.getName());
            }
        }
    }
}
