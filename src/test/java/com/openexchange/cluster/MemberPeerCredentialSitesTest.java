// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;

/**
 * Every session the member's shadow mode opens to a peer's archive presents the credential the engine gave it: a source
 * scan of {@code com.openexchange.cluster.member}, one row per call. The engine's own scan covers what it hands in.
 */
public class MemberPeerCredentialSitesTest {

    private record Site(String file, String call, int argument, String expected) { }

    private static final List<Site> SITES = List.of(
            new Site("MemberShadowHousekeeping.java", "remoteContext", 5, "peerCredentials"),
            new Site("MemberShadowHousekeeping.java", "ShadowPuller", 7, "peerCredentials"),
            new Site("MemberShadowHousekeeping.java", "RemoteFloor", 8, "peerCredentials"),
            new Site("ShadowRestore.java", "ShadowPuller", 7, "pull.credentials"));

    /** Every kit API that takes a peer archive credential, constructors and static calls. */
    private static final Pattern ANY = Pattern.compile("(?:\\bnew\\s+(?:[\\w.]+\\.)?(ShadowPuller|RemoteFloor)|"
            + "\\b(watchQuorum|remoteContext|reportWatermark|StagingArchive\\.launch|BundleCapture\\.(?:run|capture)))"
            + "\\(");

    /** {@code file call(credential argument)} of every credential-taking call; an unknown call shows without one. */
    static List<String> calls(final String file, final String source) {
        final String code = source.replaceAll("(?s)/\\*.*?\\*/|//[^\n]*", " ");
        final List<String> found = new ArrayList<>();
        final Matcher m = ANY.matcher(code);
        while (m.find()) {
            final String call = m.group(1) != null ? m.group(1) : m.group(2);
            final List<String> args = ArchiveLaunchSitesTest.arguments(code, m.end() - 1);
            final int argument = SITES.stream().filter(s -> s.file().equals(file) && s.call().equals(call))
                    .mapToInt(Site::argument).findFirst().orElse(-1);
            found.add(call + "(" + (argument >= 0 && argument < args.size() ? args.get(argument) : "not in the table")
                    + ")");
        }
        return found;
    }

    @Test
    public void everyPeerArchiveCallPassesTheEnginesCredential() throws IOException {
        final Map<String, List<String>> expected = new TreeMap<>();
        for (final Site s : SITES) {
            expected.computeIfAbsent(s.file(), f -> new ArrayList<>()).add(s.call() + "(" + s.expected() + ")");
        }
        final Map<String, List<String>> found = new TreeMap<>();
        try (var files = Files.walk(Path.of("src/main/java/com/openexchange/cluster/member"))) {
            for (final Path f : files.filter(p -> p.toString().endsWith(".java")).toList()) {
                final List<String> calls = calls(f.getFileName().toString(), Files.readString(f));
                if (!calls.isEmpty()) {
                    found.put(f.getFileName().toString(), calls);
                }
            }
        }
        assertEquals(expected, found);
    }

    @Test
    public void theScanSeesAWrongCredentialAndACallOutsideTheTable() {
        assertEquals(List.of("ShadowPuller(null)", "watchQuorum(not in the table)"), calls("ShadowRestore.java",
                "p = new com.openexchange.cluster.shadow.ShadowPuller(a, b, c, d, e, f, g, null, h); // new RemoteFloor(\n"
                        + "lifecycle.watchQuorum(a, b);"));
    }
}
