// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.testkit.NeverSchedulesScan;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertTrue;

/**
 * Bytecode scan of the member's shadow mode: nothing the restore or the housekeeping reaches in this package schedules,
 * publishes, writes {@code RecordingLog} or purges. The purge goes through the kit's retention and the crashed-write
 * sweep only. The engine's half (behind the ports) is scanned by the engine.
 */
public class MemberClosureNeverSchedulesTest {

    private static final String PKG = "com/openexchange/cluster/member/";

    static NeverSchedulesScan.Rules restoreRules() {
        return new NeverSchedulesScan.Rules(
                Set.of("io/aeron/cluster/service/Cluster",
                        "io/aeron/cluster/service/ClientSession",
                        "com/openexchange/cluster/TimerPort",
                        "io/aeron/cluster/client/AeronCluster",
                        "io/aeron/Publication",
                        "io/aeron/ExclusivePublication",
                        "io/aeron/ConcurrentPublication"),
                List.of(),
                Set.of("scheduleTimer", "cancelTimer", "purgeRecording", "purgeSegments", "detachSegments",
                        "deleteDetachedSegments", "truncateRecording", "addPublication", "addExclusivePublication"),
                Map.of("io/aeron/cluster/RecordingLog", Set.of("appendTerm", "appendSnapshot",
                                "appendStandbySnapshot", "invalidateEntry", "invalidateLatestSnapshot",
                                "commitLogPosition", "removeEntry", "force"),
                        "com/openexchange/cluster/shadow/ShadowCatalog", Set.of("purge"),
                        "com/openexchange/cluster/shadow/ShadowRetention", Set.of("purge")),
                Map.of(),
                Map.of());
    }

    static String nc(final String id, final String named, final Runnable body) {
        try {
            body.run();
        } catch (final AssertionError e) {
            final String msg = String.valueOf(e.getMessage());
            if (!msg.contains(named)) {
                throw new AssertionError("negative control " + id + " failed for the wrong reason: <" + msg
                        + ">, expected <" + named + ">", e);
            }
            System.out.println("NC " + id + " -> " + msg);
            return msg;
        }
        throw new AssertionError("negative control " + id + " did not fail: the assertion cannot see its rule");
    }

    private static Path root() {
        try {
            return Path.of(ShadowRestore.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        } catch (final URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    private static NeverSchedulesScan.Report closure(final String name) {
        return NeverSchedulesScan.scanClosure(root(), PKG + name, PKG, restoreRules());
    }

    private static void assertClean(final String name, final NeverSchedulesScan.Report r) {
        if (!r.clean()) {
            throw new AssertionError("closure from " + name + " schedules, publishes, writes RecordingLog or purges: "
                    + r.findings());
        }
    }

    @Test
    public void theRestoreClosureIsClean() {
        final NeverSchedulesScan.Report r = closure("ShadowRestore");
        assertClean("ShadowRestore", r);
        assertTrue("the closure reaches the worker: " + r.classes(), r.classes().contains(PKG + "RecoveryWorker"));
    }

    @Test
    public void theHousekeepingClosureIsClean() {
        final NeverSchedulesScan.Report r = closure("MemberShadowHousekeeping");
        assertClean("MemberShadowHousekeeping", r);
        assertTrue("the closure reaches the restore (skipSafe)", r.classes().contains(PKG + "ShadowRestore"));
    }

    /** What only the kit's retention and the journal's may call: the rules an engine scans its own classes by. */
    static NeverSchedulesScan.Rules purgeRules() {
        return new NeverSchedulesScan.Rules(Set.of(), List.of(), Set.of(),
                Map.of("io/aeron/archive/client/AeronArchive", Set.of("purgeRecording", "purgeSegments",
                                "truncateRecording", "detachSegments", "deleteDetachedSegments"),
                        "com/openexchange/cluster/shadow/ShadowCatalog", Set.of("purge")),
                Map.of(), Map.of());
    }

    /** Every class of the package, also one no closure above reaches. */
    @Test
    public void noClassOfThePackagePurges() {
        final NeverSchedulesScan.Report r = NeverSchedulesScan.scanDirectory(root(), n -> n.startsWith(PKG),
                purgeRules());
        assertTrue("the whole package: " + r.classes(), r.classes().containsAll(List.of(PKG + "MemberShadowProducer",
                PKG + "MemberShadowHousekeeping", PKG + "FullImageFallback", PKG + "ShadowRestore")));
        assertClean("the package", r);
    }

    static final class FiveCallsProbe {
        void all(final io.aeron.archive.client.AeronArchive archive) {
            archive.purgeRecording(1);
            archive.purgeSegments(1, 2);
            archive.truncateRecording(1, 2);
            archive.detachSegments(1, 2);
            archive.deleteDetachedSegments(1);
        }
    }

    @Test
    public void controlEachOfTheFiveCallsIsFlagged() throws IOException {
        final byte[] code;
        try (InputStream in = getClass().getResourceAsStream("MemberClosureNeverSchedulesTest$FiveCallsProbe.class")) {
            code = in.readAllBytes();
        }
        final String found = NeverSchedulesScan.scanClass(PKG + "FiveCallsProbe", code, purgeRules()).toString();
        for (final String call : List.of("purgeRecording", "purgeSegments", "truncateRecording", "detachSegments",
                "deleteDetachedSegments")) {
            assertTrue(call + " in " + found, found.contains(call));
        }
    }

    /** A class of this package that calls what the rules forbid. */
    static final class ForbiddenProbe {
        void purge(final io.aeron.archive.client.AeronArchive archive) {
            archive.purgeRecording(1);
        }
    }

    @Test
    public void controlAPurgeProbeIsFlagged() throws IOException {
        final String probe = PKG + "MemberClosureNeverSchedulesTest$ForbiddenProbe";
        final byte[] code;
        try (InputStream in = getClass().getResourceAsStream("MemberClosureNeverSchedulesTest$ForbiddenProbe.class")) {
            code = in.readAllBytes();
        }
        final NeverSchedulesScan.Report r = new NeverSchedulesScan.Report(1, List.of(probe),
                NeverSchedulesScan.scanClass(probe, code, restoreRules()));
        nc("the rules see purgeRecording", "purgeRecording", () -> assertClean(probe, r));
    }
}
