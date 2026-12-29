// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.journal;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Brings the catalog of a running archive to the disk.
 *
 * <p>With {@code aeron.archive.file.sync.level=0} the archive leaves that to the operating system: an entry it has
 * written is in the page cache, a kill keeps it and a power loss may take it. The archive writes the catalog through a
 * mapping of the file ({@code Catalog}, {@code MappedByteBuffer}). The pages of that mapping are the page cache of the
 * file itself, so a force through any other channel on the same file writes them, whoever made them dirty. What is
 * covered is every byte of {@code archive.catalog} written before the call: the header with the next recording id, and
 * every entry a client of the archive has seen. The directory is forced too, for the name of the file: on a first start
 * the archive has just made it.</p>
 *
 * <p>Not covered: the recordings' segment files. An entry whose recording has nothing on the disk reads as an empty
 * recording, which ends where it starts.</p>
 */
public final class CatalogOnDisk {

    /** Aeron's name of the file, which is not public there. */
    private static final String CATALOG = "archive.catalog";

    private CatalogOnDisk() {
    }

    /** Returns when the catalog in {@code archiveDir}, as it is now, is on the disk. It can take as long as the disk. */
    public static void force(final File archiveDir) throws IOException {
        final Path catalog = archiveDir.toPath().resolve(CATALOG);
        // WRITE without CREATE: a catalog that is not there is an error, not a new empty file
        try (FileChannel file = FileChannel.open(catalog, StandardOpenOption.WRITE)) {
            file.force(true);
        }
        try (FileChannel directory = FileChannel.open(archiveDir.toPath(), StandardOpenOption.READ)) {
            directory.force(true);
        }
    }
}
