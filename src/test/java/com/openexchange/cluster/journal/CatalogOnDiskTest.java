// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.journal;

import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** Bytes that another mapping of the catalog wrote are on the disk after {@link CatalogOnDisk#force}. */
public class CatalogOnDiskTest {

    /** cachestat(2): the pages of a file that are dirty or on their way to the disk. */
    private static final String PAGES = """
            import ctypes, os, sys
            libc = ctypes.CDLL(None, use_errno=True)
            fd = os.open(sys.argv[1], os.O_RDONLY)
            span = (ctypes.c_uint64 * 2)(0, 0)
            stat = (ctypes.c_uint64 * 5)()
            if libc.syscall(ctypes.c_long(451), fd, ctypes.byref(span), ctypes.byref(stat), 0) != 0:
                print("none"); sys.exit(0)
            print(stat[1] + stat[2])
            """;

    private static String notOnDisk(final Path file) throws Exception {
        final Process python;
        try {
            python = new ProcessBuilder(List.of("python3", "-I", "-c", PAGES, file.toString())).redirectErrorStream(true)
                    .start();
        } catch (final IOException none) {
            return "none";
        }
        final String said = new String(python.getInputStream().readAllBytes()).trim();
        python.waitFor();
        return said;
    }

    /** Under the build directory: a file system in memory has no disk behind it. */
    private static Path directory() throws IOException {
        return Files.createTempDirectory(Files.createDirectories(Path.of("target").toAbsolutePath()), "catalog-on-disk");
    }

    @Test
    public void whatTheArchivesMappingWroteReachesTheDisk() throws Exception {
        final Path dir = directory();
        final Path catalog = dir.resolve("archive.catalog");
        final int page = 4096;
        try (FileChannel channel = FileChannel.open(catalog, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE, StandardOpenOption.SPARSE)) {
            final MappedByteBuffer archives = channel.map(FileChannel.MapMode.READ_WRITE, 0, 64 * page);
            archives.putInt(0, 1);
            archives.putInt(40 * page, 2);
            final String before = notOnDisk(catalog);
            Assume.assumeTrue("this machine does not say which pages are on the disk: " + before,
                    before.matches("[1-9][0-9]*"));
            CatalogOnDisk.force(dir.toFile());
            assertEquals("pages that are not on the disk (before: " + before + ")", "0", notOnDisk(catalog));
            System.out.println("[catalog] pages not on the disk: " + before + " before, 0 after");
        } finally {
            Files.deleteIfExists(catalog);
            Files.delete(dir);
        }
    }

    @Test
    public void aCatalogThatIsNotThereIsAnErrorAndIsNotMade() throws Exception {
        final Path dir = directory();
        try {
            assertThrows(NoSuchFileException.class, () -> CatalogOnDisk.force(dir.toFile()));
            assertEquals(0, new File(dir.toString()).list().length);
        } finally {
            Files.delete(dir);
        }
    }
}
