// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The release guard of the member-compat test seam: {@link MemberCompat.TestSeam} raises the member version, skips the
 * pre-election check or installs Aeron's validator. Only the process tests may set it. No main source outside
 * {@code MemberCompat} itself (which reads it) may name it, so a release build never reaches it.
 */
public class TestSeamReachTest {

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private static final Pattern SEAM = Pattern.compile("\\bTestSeam\\b");

    static List<String> references(final Path root, final String exempt) throws IOException {
        final List<String> found = new ArrayList<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (final Path f : (Iterable<Path>)files.filter(p -> p.toString().endsWith(".java"))::iterator) {
                if (f.getFileName().toString().equals(exempt)) {
                    continue;
                }
                final List<String> lines = Files.readAllLines(f);
                for (int i = 0; i < lines.size(); i++) {
                    if (SEAM.matcher(lines.get(i)).find()) {
                        found.add(root.relativize(f) + ":" + (i + 1) + " " + lines.get(i).strip());
                    }
                }
            }
        }
        return found;
    }

    @Test
    public void noMainSourceButMemberCompatNamesTheSeam() throws IOException {
        assertEquals(List.of(), references(Path.of("src", "main", "java"), "MemberCompat.java"));
    }

    /** Control: the scan finds a planted reference by file and line, and skips the exempt file. */
    @Test
    public void theScanFindsAPlantedReference() throws IOException {
        final Path root = tmp.getRoot().toPath();
        Files.writeString(root.resolve("Boot.java"), "class Boot {\n  void x() { MemberCompat.TestSeam.set(null, true, false); }\n}\n");
        Files.writeString(root.resolve("MemberCompat.java"), "class MemberCompat { static class TestSeam { } }\n");
        final List<String> found = references(root, "MemberCompat.java");
        assertEquals(1, found.size());
        assertTrue(found.get(0), found.get(0).startsWith("Boot.java:2 "));
    }
}
