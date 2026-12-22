// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

/**
 * The loss flag a cut after a host restart raises, and the operator's acknowledgement of it.
 *
 * <p>A member that cut its log at an effective sync level 0 after a host restart may have lost log it had
 * acknowledged. It rejoins (it is ready once caught up), but stays loud until an operator has reviewed the cut: the
 * file {@value #PENDING} in the archive directory, one {@code cut=} line per cut and a digest line. While it exists
 * the engine's {@code /metrics} carries {@code <prefix>_archive_host_restart_loss_unacked{archive} 1} and its health
 * body the text of {@link Status#healthText()}. The engine checks the file on every scrape (one {@code stat}), so an
 * acknowledgement clears the gauge without a restart.</p>
 *
 * <p>Acknowledge: {@code java -cp <kit> com.openexchange.cluster.ArchiveLossAck <archiveDir> --operator <name>
 * --note <text>} checks the digest, appends {@code acked_by}, {@code acked_at_epoch_ms} and {@code note}, renames the
 * file to {@code oe-host-restart-loss.acked-<epoch ms>} and fsyncs the directory. Nothing is deleted. A malformed
 * pending file is reported as {@code loss_unacked 1} with {@code flag_invalid="1"} and is never cleared by this tool.</p>
 */
public final class ArchiveLossAck {
    public static final String PENDING = "oe-host-restart-loss.pending";
    public static final String ACKED_PREFIX = "oe-host-restart-loss.acked-";
    public static final String INVALID_PREFIX = "oe-host-restart-loss.invalid-";
    public static final String FORMAT = "oe-host-restart-loss/1";

    private ArchiveLossAck() {
    }

    /** What the flag says now. */
    public record Status(boolean pending, boolean invalid, List<String> cuts, String detail) {
        /** The health body text, or null when nothing is pending. */
        public String healthText() {
            if (!pending) {
                return null;
            }
            if (invalid) {
                return "rejoined after host restart with possible loss of acknowledged data; the loss flag file is"
                        + " malformed (" + detail + ")";
            }
            final StringBuilder at = new StringBuilder();
            final StringBuilder ends = new StringBuilder();
            final StringBuilder missing = new StringBuilder();
            for (final String cut : cuts) {
                if ("1".equals(ArchiveBoot.token(cut, "no_segment_file"))) {
                    missing.append(missing.length() == 0 ? "" : "; ").append("recording ")
                            .append(ArchiveBoot.token(cut, "recording")).append(" has no segment file");
                    final String recorded = ArchiveBoot.token(cut, "recorded_position");
                    if (recorded != null) {
                        missing.append(" (the recording log holds position ").append(recorded).append(')');
                    }
                    continue;
                }
                final String c = ArchiveBoot.token(cut, "cut_position");
                if (c != null) {
                    at.append(at.length() == 0 ? "" : ", ").append(c);
                } else {
                    ends.append(ends.length() == 0 ? "" : ", ").append(ArchiveBoot.token(cut, "end_position"));
                }
            }
            if (at.length() == 0 && ends.length() == 0) {
                return "started with possible loss of acknowledged data; " + missing;
            }
            return "rejoined after host restart with possible loss of acknowledged data;"
                    + (at.length() > 0 ? " cut at " + at : "")
                    + (at.length() > 0 && ends.length() > 0 ? ";" : "")
                    + (ends.length() > 0 ? " log ends at " + ends + " (a lost suffix cannot be seen)" : "")
                    + (missing.length() > 0 ? "; " + missing : "");
        }
    }

    /** Whether the flag names a cut of the member's log after a host restart (and not another possible loss). */
    static boolean logCut(final Status status) {
        return status.cuts().stream().anyMatch(cut -> ArchiveBoot.token(cut, "cut_position") != null
                && "log".equals(ArchiveBoot.token(cut, "kind")));
    }

    public static Path pendingFile(final File archiveDir) {
        return archiveDir.toPath().resolve(PENDING);
    }

    /** Read the flag; one {@code stat} when it is absent. */
    public static Status status(final File archiveDir) {
        final Path file = pendingFile(archiveDir);
        final byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (final NoSuchFileException e) {
            return new Status(false, false, List.of(), null);
        } catch (final IOException e) {
            return new Status(true, true, List.of(), "unreadable: " + e);
        }
        try {
            return new Status(true, false, cuts(bytes), null);
        } catch (final ArchiveKvFile.Invalid e) {
            return new Status(true, true, List.of(), e.getMessage());
        }
    }

    private static List<String> cuts(final byte[] bytes) throws ArchiveKvFile.Invalid {
        final List<String[]> pairs = ArchiveKvFile.read(bytes, null);
        if (pairs.isEmpty() || !pairs.get(0)[0].equals("format") || !FORMAT.equals(pairs.get(0)[1])) {
            throw new ArchiveKvFile.Invalid("the first line is not format=" + FORMAT);
        }
        if (pairs.size() < 2) {
            throw new ArchiveKvFile.Invalid("no cut line");
        }
        final List<String> out = new ArrayList<>();
        for (int i = 1; i < pairs.size(); i++) {
            if (!pairs.get(i)[0].equals("cut")) {
                throw new ArchiveKvFile.Invalid("unknown key " + pairs.get(i)[0]);
            }
            out.add(pairs.get(i)[1]);
        }
        return out;
    }

    /** The gauge, in the Prometheus text format. */
    public static String metricsLines(final File archiveDir, final String prefix, final ArchiveRole role) {
        final Status s = status(archiveDir);
        return prefix + "_archive_host_restart_loss_unacked{archive=\"" + role.text() + "\""
                + (s.invalid() ? ",flag_invalid=\"1\"" : "") + "} " + (s.pending() ? 1 : 0) + "\n";
    }

    /**
     * Add a cut to the flag, durably. A valid pending flag keeps its earlier cuts; a malformed one is renamed aside
     * (never deleted) and a new flag is written.
     */
    static void raise(final File archiveDir, final String cut) throws IOException {
        final Path file = pendingFile(archiveDir);
        final List<String> lines = new ArrayList<>();
        lines.add("format=" + FORMAT);
        if (Files.exists(file)) {
            try {
                for (final String c : cuts(Files.readAllBytes(file))) {
                    lines.add("cut=" + c);
                }
            } catch (final ArchiveKvFile.Invalid e) {
                Files.move(file, archiveDir.toPath().resolve(INVALID_PREFIX + System.currentTimeMillis()),
                        StandardCopyOption.ATOMIC_MOVE);
                ArchiveKvFile.syncDirectory(archiveDir.toPath());
            }
        }
        final String key = identity(cut);
        for (int i = 1; i < lines.size(); i++) {
            if (identity(lines.get(i).substring("cut=".length())).equals(key)) {
                return; // already flagged (a rerun after a crash raises the same cut again)
            }
        }
        lines.add("cut=" + cut.replace('\n', ' '));
        ArchiveKvFile.writeDurable(file, ArchiveKvFile.seal(lines));
    }

    /** One loss per recording and position: {@code recording} with its {@code cut_position} or {@code end_position}. */
    private static String identity(final String cut) {
        final String c = ArchiveBoot.token(cut, "cut_position");
        return ArchiveBoot.token(cut, "recording") + (c != null ? " cut " + c
                : " end " + ArchiveBoot.token(cut, "end_position"));
    }

    /** A refused acknowledgement: nothing was changed. */
    static final class Refusal extends Exception {
        Refusal(final String message) {
            super(message);
        }
    }

    /** Acknowledge the pending flag; returns the acked file. */
    static Path ack(final File archiveDir, final String operator, final String note, final long nowMs)
            throws IOException, Refusal {
        if (operator == null || operator.isBlank() || note == null || note.isBlank()) {
            throw new Refusal("--operator and --note are both required and non-empty");
        }
        final Path file = pendingFile(archiveDir);
        if (!Files.exists(file)) {
            throw new Refusal("no pending loss flag in " + archiveDir);
        }
        try {
            cuts(Files.readAllBytes(file));
        } catch (final ArchiveKvFile.Invalid e) {
            throw new Refusal("the pending loss flag " + file + " is malformed (" + e.getMessage() + "); it is not"
                    + " acknowledged by this tool: copy it aside and review it by hand");
        }
        // the acked copy is written whole (temp, fsync, rename) and only then the pending file is moved aside, so a
        // crash leaves the pending flag as it was (still raised, acknowledgeable again), never a half-edited one
        final byte[] original = Files.readAllBytes(file);
        final byte[] ack = ("acked_by=" + clean(operator) + "\nacked_at_epoch_ms=" + nowMs + "\nnote=" + clean(note)
                + "\n").getBytes(StandardCharsets.US_ASCII);
        final byte[] content = new byte[original.length + ack.length];
        System.arraycopy(original, 0, content, 0, original.length);
        System.arraycopy(ack, 0, content, original.length, ack.length);
        final Path acked = archiveDir.toPath().resolve(ACKED_PREFIX + nowMs);
        ArchiveKvFile.writeDurable(acked, content);
        Files.move(file, archiveDir.toPath().resolve(ACKED_PREFIX + nowMs + ".pending"),
                StandardCopyOption.ATOMIC_MOVE);
        ArchiveKvFile.syncDirectory(archiveDir.toPath());
        return acked;
    }

    private static String clean(final String s) {
        final StringBuilder out = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            out.append(c >= 0x20 && c <= 0x7e ? c : ' ');
        }
        return out.toString().trim();
    }

    public static void main(final String[] args) {
        String dir = null;
        String operator = null;
        String note = null;
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--operator") && i + 1 < args.length) {
                operator = args[++i];
            } else if (args[i].equals("--note") && i + 1 < args.length) {
                note = args[++i];
            } else if (dir == null && !args[i].startsWith("--")) {
                dir = args[i];
            } else {
                System.err.println("usage: ArchiveLossAck <archiveDir> --operator <name> --note <text>");
                System.exit(2);
            }
        }
        if (dir == null) {
            System.err.println("usage: ArchiveLossAck <archiveDir> --operator <name> --note <text>");
            System.exit(2);
        }
        try {
            final Path acked = ack(new File(dir), operator, note, System.currentTimeMillis());
            System.out.println("acknowledged: " + acked + " ("
                    + new String(Files.readAllBytes(acked), StandardCharsets.US_ASCII).lines().count() + " lines)");
        } catch (final Refusal e) {
            System.err.println("refused: " + e.getMessage());
            System.exit(EngineLifecycle.EXIT_CONFIG);
        } catch (final IOException e) {
            System.err.println("failed: " + e);
            System.exit(1);
        }
    }
}
