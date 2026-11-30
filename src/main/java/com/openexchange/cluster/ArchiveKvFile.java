// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * The text format shared by the archive's own state files (format marker, host state, loss flag): one
 * {@code key=value} per line, LF only, ASCII, a last line {@code sha256=<64 hex>} over every byte above it. Written
 * by temp file, fsync, rename and fsync of the directory, so a reader sees the old file or the new one.
 */
final class ArchiveKvFile {

    /** A file that exists but breaks the format; the text names the rule. */
    static final class Invalid extends Exception {
        Invalid(final String message) {
            super(message);
        }
    }

    private ArchiveKvFile() {
    }

    /** The lines (each {@code key=value}) and their digest line. */
    static byte[] seal(final List<String> lines) {
        final StringBuilder body = new StringBuilder();
        for (final String line : lines) {
            body.append(line).append('\n');
        }
        final byte[] covered = body.toString().getBytes(StandardCharsets.US_ASCII);
        return (body + "sha256=" + OffBoxWatermark.sha256Hex(covered, covered.length) + "\n")
                .getBytes(StandardCharsets.US_ASCII);
    }

    /**
     * The {@code key=value} pairs above the digest line, in file order, after the digest is checked. Lines below the
     * digest line are returned through {@code trailer} when it is not null (the acknowledgement lines of an acked
     * loss flag), else they make the file invalid.
     */
    static List<String[]> read(final byte[] bytes, final List<String[]> trailer) throws Invalid {
        final String text = new String(bytes, StandardCharsets.US_ASCII);
        for (int i = 0; i < bytes.length; i++) {
            final int b = bytes[i] & 0xff;
            if (b == '\r' || b > 0x7e || (b < 0x20 && b != '\n')) {
                throw new Invalid("byte " + b + " at offset " + i + " is not printable ASCII or LF");
            }
        }
        final int digestAt = text.startsWith("sha256=") ? 0 : text.indexOf("\nsha256=") + 1;
        if (digestAt <= 0) {
            throw new Invalid("no sha256 line");
        }
        final int digestEnd = text.indexOf('\n', digestAt);
        if (digestEnd < 0) {
            throw new Invalid("the sha256 line has no LF");
        }
        final byte[] covered = text.substring(0, digestAt).getBytes(StandardCharsets.US_ASCII);
        final String recorded = text.substring(digestAt + "sha256=".length(), digestEnd);
        if (!OffBoxWatermark.sha256Hex(covered, covered.length).equals(recorded)) {
            throw new Invalid("sha256 does not match the content");
        }
        final List<String[]> pairs = lines(text.substring(0, digestAt));
        final String rest = text.substring(digestEnd + 1);
        if (!rest.isEmpty()) {
            if (trailer == null) {
                throw new Invalid("content after the sha256 line");
            }
            trailer.addAll(lines(rest));
        }
        return pairs;
    }

    private static List<String[]> lines(final String text) throws Invalid {
        final List<String[]> out = new ArrayList<>();
        if (text.isEmpty()) {
            return out;
        }
        if (!text.endsWith("\n")) {
            throw new Invalid("the last line has no LF");
        }
        for (final String line : text.substring(0, text.length() - 1).split("\n", -1)) {
            final int eq = line.indexOf('=');
            if (eq <= 0) {
                throw new Invalid("line '" + line + "' is not key=value");
            }
            out.add(new String[] {line.substring(0, eq), line.substring(eq + 1)});
        }
        return out;
    }

    /** Exactly {@code keys}, in that order; returns the values. */
    static String[] expect(final List<String[]> pairs, final String... keys) throws Invalid {
        if (pairs.size() != keys.length) {
            throw new Invalid("expected " + keys.length + " keys, found " + pairs.size());
        }
        final String[] values = new String[keys.length];
        for (int i = 0; i < keys.length; i++) {
            if (!pairs.get(i)[0].equals(keys[i])) {
                throw new Invalid("line " + (i + 1) + " is '" + pairs.get(i)[0] + "', expected '" + keys[i] + "'");
            }
            values[i] = pairs.get(i)[1];
        }
        return values;
    }

    /** Replace {@code file} durably: temp file, fsync, atomic rename, fsync of the directory. */
    static void writeDurable(final Path file, final byte[] content) throws IOException {
        final Path dir = file.toAbsolutePath().getParent();
        Files.createDirectories(dir);
        final Path temp = dir.resolve(file.getFileName() + ".tmp");
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            writeFully(channel, ByteBuffer.wrap(content), 0);
            channel.force(true);
        }
        Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDirectory(dir);
    }

    static void writeFully(final FileChannel channel, final ByteBuffer bytes, final long position)
            throws IOException {
        long at = position;
        while (bytes.hasRemaining()) {
            at += channel.write(bytes, at);
        }
    }

    static void syncDirectory(final Path dir) throws IOException {
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    /** Append {@code text} to {@code file} (created when absent) and fsync it. */
    static void appendDurable(final Path file, final String text) throws IOException {
        final boolean existed = Files.exists(file);
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            final ByteBuffer bytes = ByteBuffer.wrap(text.getBytes(StandardCharsets.US_ASCII));
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
        if (!existed) {
            syncDirectory(file.toAbsolutePath().getParent());
        }
    }

    static boolean isHex(final String s, final int minLength, final int maxLength) {
        if (s.length() < minLength || s.length() > maxLength) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    /** A non-negative decimal without sign or leading zero, or -1. */
    static long parseNonNegative(final String s) {
        if (s.isEmpty() || s.length() > 18 || (s.length() > 1 && s.charAt(0) == '0')) {
            return -1;
        }
        long v = 0;
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
            v = v * 10 + (c - '0');
        }
        return v;
    }
}
