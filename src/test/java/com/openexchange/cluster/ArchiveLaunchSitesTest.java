// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.Assert.assertTrue;

/**
 * Source scan: every archive the kit launches in {@code src/main} passes {@link ArchiveBoot#prepare} on the same
 * context first. A launch call is {@code Archive.launch}, {@code ArchivingMediaDriver.launch},
 * {@code ClusteredMediaDriver.launch} or {@code ClusterBackupMediaDriver.launch}; its archive context argument must
 * be a variable that an earlier {@code ArchiveBoot.prepare(<variable>, ...)} in the same file received.
 */
public class ArchiveLaunchSitesTest {
    static final Path MAIN = Path.of("src/main/java");

    /** Named exclusions, each with its reason; the test fails when an excluded file no longer exists. */
    static final Map<String, String> EXCLUDED = Map.of(
            "com/openexchange/cluster/testkit/RecordedLogFixture.java",
            "a test fixture shipped for the engines' tests: a throwaway archive deleted on every start, never data");

    private static final Pattern LAUNCH = Pattern.compile(
            "\\b(Archive|ArchivingMediaDriver|ClusteredMediaDriver|ClusterBackupMediaDriver)\\.launch\\(");

    static String stripComments(final String src) {
        return src.replaceAll("(?s)/\\*.*?\\*/", " ").replaceAll("//[^\n]*", " ");
    }

    /** The top-level arguments of the call whose opening parenthesis is at {@code open}. */
    static List<String> arguments(final String src, final int open) {
        final List<String> args = new ArrayList<>();
        int depth = 0;
        int start = open + 1;
        for (int i = open; i < src.length(); i++) {
            final char c = src.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0) {
                    args.add(src.substring(start, i).trim());
                    return args;
                }
            } else if (c == ',' && depth == 1) {
                args.add(src.substring(start, i).trim());
                start = i + 1;
            }
        }
        throw new IllegalStateException("unbalanced call at " + open);
    }

    /** Every launch site without a prepare on the same context, as "file: call". */
    static List<String> unprepared(final Path root, final Map<String, String> excluded) throws IOException {
        final List<String> out = new ArrayList<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (final Path f : (Iterable<Path>)files.filter(p -> p.toString().endsWith(".java"))::iterator) {
                final String rel = root.relativize(f).toString().replace('\\', '/');
                if (excluded.containsKey(rel)) {
                    continue;
                }
                final String src = stripComments(Files.readString(f));
                final Matcher m = LAUNCH.matcher(src);
                while (m.find()) {
                    final List<String> args = arguments(src, m.end() - 1);
                    final String ctx = m.group(1).equals("Archive") ? args.get(0) : args.size() > 1 ? args.get(1) : "";
                    final boolean prepared = ctx.matches("[A-Za-z_][A-Za-z0-9_]*")
                            && src.substring(0, m.start()).matches("(?s).*ArchiveBoot\\.prepare\\(\\s*"
                            + Pattern.quote(ctx) + "\\s*,.*");
                    if (!prepared) {
                        out.add(rel + ": " + m.group() + ctx + ", ...)");
                    }
                }
            }
        }
        return out;
    }

    @Test
    public void everyArchiveLaunchIsPrepared() throws IOException {
        final List<String> unprepared = unprepared(MAIN, EXCLUDED);
        assertTrue("archive launches without ArchiveBoot.prepare on the same context: " + unprepared,
                unprepared.isEmpty());
    }

    @Test
    public void everyExclusionStillExists() {
        for (final String file : EXCLUDED.keySet()) {
            assertTrue("the exclusion names a file that no longer exists, remove it: " + file,
                    Files.exists(MAIN.resolve(file)));
        }
    }

    /** The scan itself: a launch without prepare is found, one with prepare on another context too. */
    @Test
    public void theScanFindsAnUnpreparedLaunch() throws IOException {
        final Path root = Files.createTempDirectory("launch-scan-");
        try {
            Files.writeString(root.resolve("A.java"), "class A { void a() { Archive.launch(ctx); } }");
            Files.writeString(root.resolve("B.java"), "class B { void b() { ArchiveBoot.prepare(other, r);"
                    + " ArchivingMediaDriver.launch(d, ctx); } }");
            Files.writeString(root.resolve("C.java"), "class C { void c() { ArchiveBoot.prepare(ctx, r);"
                    + " ClusteredMediaDriver.launch(d, ctx, c); /* Archive.launch(x) */ } }");
            final String found = unprepared(root, Map.of()).toString();
            assertTrue(found, found.contains("A.java: Archive.launch(ctx")
                    && found.contains("B.java: ArchivingMediaDriver.launch(ctx") && !found.contains("C.java"));
        } finally {
            org.agrona.IoUtil.delete(root.toFile(), true);
        }
    }
}
