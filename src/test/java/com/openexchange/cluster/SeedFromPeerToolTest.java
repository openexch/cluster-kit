// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.agrona.IoUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The command without a cluster: usage errors (64) per class, the write's local refusals before any source is opened,
 * the credential setting (78), and {@link SeedFromPeer#checkSource} against a fake source per rule.
 */
public class SeedFromPeerToolTest {

    private File root;
    private File clusterDir;
    private File archiveDir;
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();
    private int opened;

    static final Function<String, String> ENV = name -> name.equals(ArchiveCredentialsRig.POLICY.credentialEnv())
            ? ArchiveCredentialsRig.PEER_SPEC : null;

    @Before
    public void setUp() throws IOException {
        root = Files.createTempDirectory("kit-seed-tool-").toFile();
        clusterDir = new File(root, "cluster");
        archiveDir = new File(root, "archive");
    }

    @After
    public void tearDown() {
        IoUtil.delete(root, true);
    }

    /** The write flags for {@code r} seeding member {@code target}. */
    static List<String> writeArgs(final SeedRecord r, final File clusterDir, final File archiveDir, final int target,
                                  final String endpoint) {
        final List<String> a = new ArrayList<>(Arrays.asList("write",
                "--cluster-dir", clusterDir.getPath(), "--archive-dir", archiveDir.getPath(),
                "--engine", r.engine(), "--cluster-id", Integer.toString(r.clusterId()),
                "--member-id", Integer.toString(target),
                "--source-member-id", Integer.toString(r.sourceMemberId()),
                "--source-archive-endpoint", endpoint, "--local-host", "localhost",
                "--driver", "embedded", "--timeout-ms", "5000",
                "--log-position", Long.toString(r.logPosition()),
                "--leadership-term-id", Long.toString(r.leadershipTermId()),
                "--term-base-log-position", Long.toString(r.termBaseLogPosition()),
                "--timestamp", Long.toString(r.timestamp()),
                "--consensus-snapshot", r.snapshots().get(0).descriptor()));
        final StringBuilder services = new StringBuilder();
        for (int i = 1; i < r.snapshots().size(); i++) {
            services.append(i == 1 ? "" : ",").append(r.snapshots().get(i).descriptor());
        }
        a.addAll(Arrays.asList("--service-snapshots", services.toString(), "--seed-sha256", r.sha256()));
        return a;
    }

    private List<String> writeArgs() {
        return writeArgs(SeedRecordTest.sample(), clusterDir, archiveDir, 2, "localhost:9104");
    }

    private int run(final List<String> args, final SeedFromPeerTool.SourceFactory sources) {
        return SeedFromPeerTool.run(args.toArray(new String[0]), ArchiveCredentialsRig.POLICY,
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8),
                ENV, sources);
    }

    private int runWithEnv(final List<String> args, final Function<String, String> env) {
        return SeedFromPeerTool.run(args.toArray(new String[0]), ArchiveCredentialsRig.POLICY,
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8),
                env, neverOpened());
    }

    private SeedFromPeerTool.SourceFactory neverOpened() {
        return (endpoint, localHost, driver, credentials, timeoutMs) -> {
            opened++;
            throw new AssertionError("the source must not be opened");
        };
    }

    private String err() {
        return err.toString(StandardCharsets.UTF_8);
    }

    private static List<String> with(final List<String> args, final String flag, final String value) {
        final List<String> a = new ArrayList<>(args);
        final int i = a.indexOf(flag);
        if (value == null) {
            a.remove(i + 1);
            a.remove(i);
        } else if (i < 0) {
            a.add(flag);
            a.add(value);
        } else {
            a.set(i + 1, value);
        }
        return a;
    }

    @Test
    public void usageErrorsAreExit64() {
        final List<List<String>> bad = List.of(
                List.of(),
                List.of("seed"),
                List.of("describe", "--cluster-dir"),
                List.of("describe", "positional"),
                List.of("describe", "--cluster-dir", "a", "--cluster-dir", "b"),
                List.of("describe", "--cluster-dir", "a", "--archive-dir", "b", "--engine", "core", "--cluster-id",
                        "0", "--member-id", "1", "--bogus", "x"),
                List.of("describe", "--cluster-dir", "a", "--archive-dir", "b", "--engine", "core", "--cluster-id",
                        "0"),
                List.of("describe", "--cluster-dir", "a", "--archive-dir", "b", "--engine", "ledger",
                        "--cluster-id", "0", "--member-id", "1"),
                List.of("describe", "--cluster-dir", "a", "--archive-dir", "b", "--engine", "core",
                        "--cluster-id", "+0", "--member-id", "1"),
                with(writeArgs(), "--timeout-ms", "0"),
                with(writeArgs(), "--driver", "both"),
                with(writeArgs(), "--aeron-dir", "/dev/shm/aeron"),
                with(writeArgs(), "--driver", "external"),
                with(writeArgs(), "--source-archive-endpoint", "aeron:udp?endpoint=h:1"),
                with(writeArgs(), "--local-host", "h:1"),
                with(writeArgs(), "--seed-sha256", null));
        for (final List<String> args : bad) {
            err.reset();
            assertEquals(args + ": " + err(), SeedFromPeerTool.EXIT_USAGE, run(args, neverOpened()));
            assertTrue(err(), err().contains("[SEED] usage: "));
        }
        assertEquals(0, opened);
    }

    @Test
    public void localRefusalsComeBeforeAnyNetwork() throws IOException {
        // a digest that does not match the flags (one field transcribed wrong)
        assertEquals(SeedFromPeerTool.EXIT_REFUSED, run(with(writeArgs(), "--timestamp", "1764000000001"),
                neverOpened()));
        assertTrue(err(), err().contains("--seed-sha256 does not match"));
        // a malformed descriptor
        err.reset();
        assertEquals(SeedFromPeerTool.EXIT_REFUSED, run(with(writeArgs(), "--consensus-snapshot", "1:2:3"),
                neverOpened()));
        assertTrue(err(), err().contains("has 3 field(s)"));
        // the target is the source
        err.reset();
        assertEquals(SeedFromPeerTool.EXIT_REFUSED, run(with(writeArgs(), "--member-id", "1"), neverOpened()));
        assertTrue(err(), err().contains("is the source member"));
        // a non-empty state dir
        assertTrue(archiveDir.mkdirs());
        Files.writeString(new File(archiveDir, "1-0.rec").toPath(), "x");
        err.reset();
        assertEquals(SeedFromPeerTool.EXIT_REFUSED, run(writeArgs(), neverOpened()));
        assertTrue(err(), err().contains("a non-empty state dir"));
        assertEquals(0, opened);
        assertFalse(clusterDir.exists());
    }

    @Test
    public void theCredentialSettingIsExit78() {
        assertEquals(SeedFromPeerTool.EXIT_CONFIG, runWithEnv(writeArgs(), name -> null));
        assertTrue(err(), err().contains("KITTEST_AUTH_CREDENTIAL is not set"));
        err.reset();
        assertEquals(SeedFromPeerTool.EXIT_CONFIG, runWithEnv(writeArgs(),
                name -> ArchiveCredentialsRig.GATEWAY_SPEC));
        assertTrue(err(), err().contains("claims class GATEWAY"));
        assertFalse(err(), err().contains("33".repeat(32)));
        assertFalse(clusterDir.exists());
    }

    /** A fake source archive: the given recordings, nothing else. */
    static SeedFromPeer.Source fake(final List<SeedFromPeer.SourceRecording> recordings) {
        return new SeedFromPeer.Source() {
            @Override
            public SeedFromPeer.SourceRecording recording(final long recordingId) {
                return recordings.stream().filter(r -> r.recordingId() == recordingId).findFirst().orElse(null);
            }

            @Override
            public List<SeedFromPeer.SourceRecording> recordingsAbove(final long recordingId) {
                return recordings.stream().filter(r -> r.recordingId() > recordingId).toList();
            }

            @Override
            public void close() {
            }
        };
    }

    static SeedFromPeer.SourceRecording as(final SeedRecord.Snapshot s, final String channel) {
        return new SeedFromPeer.SourceRecording(s.recordingId(), s.startPosition(), s.stopPosition(),
                s.initialTermId(), s.sessionId(), s.streamId(), s.mtuLength(), s.termBufferLength(),
                s.segmentFileLength(), channel);
    }

    @Test
    public void theSourceRulesOneByOne() {
        final SeedRecord r = SeedRecordTest.sample();
        final SeedRecord.Snapshot cm = r.snapshots().get(0);
        final SeedRecord.Snapshot svc = r.snapshots().get(1);
        final List<SeedFromPeer.SourceRecording> good = new ArrayList<>(List.of(as(cm, "aeron:ipc?session-id=-12"),
                as(svc, "aeron:ipc?session-id=-12"),
                // the log and a journal on other streams, newer: not snapshots of the named streams
                new SeedFromPeer.SourceRecording(40, 0, -1, 0, 1, 100, 1408, 65536, 131072, "aeron:udp"),
                new SeedFromPeer.SourceRecording(41, 0, -1, 0, 1, cm.streamId(), 1408, 65536, 131072,
                        "aeron:ipc?alias=journal")));
        SeedFromPeer.checkSource(r, fake(good));

        // purged or unknown
        String why = assertThrows(SeedFromPeer.Refused.class, () -> SeedFromPeer.checkSource(r,
                fake(List.of(as(cm, "aeron:ipc?session-id=-12"))))).getMessage();
        assertTrue(why, why.contains("recording 11 (service 0) is not on the source archive"));
        // another archive: the same id, another recording
        final SeedFromPeer.SourceRecording other = new SeedFromPeer.SourceRecording(svc.recordingId(), 0,
                svc.stopPosition(), svc.initialTermId(), svc.sessionId() + 1, svc.streamId(), svc.mtuLength(),
                svc.termBufferLength(), svc.segmentFileLength(), "aeron:ipc");
        why = assertThrows(SeedFromPeer.Refused.class, () -> SeedFromPeer.checkSource(r,
                fake(List.of(as(cm, "aeron:ipc"), other)))).getMessage();
        assertTrue(why, why.contains("a different recording (wrong endpoint, or not the described snapshot)"));
        // stale: a newer recording on the service snapshot stream and channel (stopped or still being taken)
        for (final long stop : new long[] {9_000, -1}) {
            final List<SeedFromPeer.SourceRecording> stale = new ArrayList<>(good);
            // each snapshot is recorded under its own session id
            stale.add(new SeedFromPeer.SourceRecording(50, 0, stop, 0, 9, svc.streamId(), 1408, 65536, 131072,
                    "aeron:ipc?session-id=9"));
            why = assertThrows(SeedFromPeer.Refused.class, () -> SeedFromPeer.checkSource(r, fake(stale)))
                    .getMessage();
            assertTrue(why, why.startsWith("stale: the source archive has recording 50"));
        }
    }
}
