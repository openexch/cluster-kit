// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/** The time of the last encoding a member keeps for its next process. */
public class EncodeTimeTest {

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void itIsScaledToTheSizeOfNow() {
        final EncodeTime t = new EncodeTime(1, 3_200_000_000L, 972_000_000L);
        assertEquals(3_200_000_000L, t.nsFor(972_000_000L));
        assertEquals(1_600_000_000L, t.nsFor(486_000_000L));
        assertEquals(6_400_000_000L, t.nsFor(1_944_000_000L));
    }

    @Test
    public void onlyTheMemberThatWroteItReadsIt() throws Exception {
        final File dir = folder.getRoot();
        assertNull("no file", EncodeTime.read(dir, 1));
        final EncodeTime t = new EncodeTime(1, 5, 7);
        t.write(dir);
        assertEquals(t, EncodeTime.read(dir, 1));
        assertNull("another member's", EncodeTime.read(dir, 2));
        new EncodeTime(1, 6, 8).write(dir);
        assertEquals("the last one", new EncodeTime(1, 6, 8), EncodeTime.read(dir, 1));
    }

    @Test
    public void whatCannotBeReadIsNone() throws Exception {
        final File dir = folder.getRoot();
        final Path file = dir.toPath().resolve(EncodeTime.FILE_NAME);
        new EncodeTime(1, 5, 7).write(dir);
        final byte[] whole = Files.readAllBytes(file);
        for (int n = 0; n < whole.length; n++) {
            Files.write(file, java.util.Arrays.copyOf(whole, n));
            assertNull("cut at " + n, EncodeTime.read(dir, 1));
        }
        for (final String[] v : new String[][] {{"0", "7"}, {"5", "0"}, {"-5", "7"}, {"x", "7"}}) {
            Files.write(file, ArchiveKvFile.seal(java.util.List.of("format=encode-time/1", "member=1", "ns=" + v[0],
                    "bytes=" + v[1])));
            assertNull(v[0] + "/" + v[1], EncodeTime.read(dir, 1));
        }
    }
}
