// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/**
 * One request for the digest of this member's state at its next snapshot ({@link StateCheck}): the file
 * {@code <cluster dir>/state-check/request}, written on the member's own host. Exactly these lines, in this order, each
 * {@code key=value} and ended by one LF, printable ASCII, nothing else:
 *
 * <pre>
 * format=state-check/1
 * id=repair-42
 * genesis=1234567890
 * not_after_epoch_ms=1798467300000
 * max_pause_ms=3000
 * write=false
 * </pre>
 *
 * <p>Write it as {@value #TEMP_FILE_NAME} beside it and rename it. A missing, unknown, repeated or misplaced key, or a
 * value outside its range, refuses the whole request.</p>
 *
 * @param id         names the request in the answer; 1..{@value #MAX_ID_LENGTH} of {@code [A-Za-z0-9-]}; used once per
 *                   process
 * @param genesis    the cluster history it is for, above 0
 * @param notAfterMs epoch ms; at most {@value #MAX_AHEAD_MS} ms ahead when it is read
 * @param maxPauseMs the longest the service may stand still for the encoding, 1..{@value #MAX_MAX_PAUSE_MS}
 * @param write      a follower also writes its image at that position, designated or not
 */
public record StateCheckRequest(String id, long genesis, long notAfterMs, long maxPauseMs, boolean write) {

    /** Under the member's cluster directory. */
    public static final String DIRECTORY = "state-check";
    public static final String FILE_NAME = "request";
    public static final String TEMP_FILE_NAME = "request.tmp";
    public static final String FORMAT = "state-check/1";
    public static final int MAX_ID_LENGTH = 64;
    public static final long MAX_AHEAD_MS = 900_000;
    public static final long MAX_MAX_PAUSE_MS = 5_000;
    static final int MAX_FILE_BYTES = 1024;

    private static final String[] KEYS = {"format", "id", "genesis", "not_after_epoch_ms", "max_pause_ms", "write"};

    /** Why a file is no request; the message names the rule. */
    public static final class Malformed extends Exception {
        private static final long serialVersionUID = 1L;

        Malformed(final String message) {
            super(message);
        }
    }

    public StateCheckRequest {
        String refusal = id == null || !validId(id) ? "id must be 1.." + MAX_ID_LENGTH + " of [A-Za-z0-9-]" : null;
        refusal = refusal != null ? refusal : genesis <= 0 ? "genesis must be above 0" : null;
        refusal = refusal != null ? refusal : notAfterMs <= 0 ? "not_after_epoch_ms must be above 0" : null;
        refusal = refusal != null ? refusal : maxPauseMs < 1 || maxPauseMs > MAX_MAX_PAUSE_MS
                ? "max_pause_ms must be 1.." + MAX_MAX_PAUSE_MS : null;
        if (refusal != null) {
            throw new IllegalArgumentException(refusal);
        }
    }

    public static Path file(final File clusterDir) {
        return clusterDir.toPath().resolve(DIRECTORY).resolve(FILE_NAME);
    }

    /** The bytes of the file. */
    public byte[] encode() {
        return ("format=" + FORMAT + "\nid=" + id + "\ngenesis=" + genesis + "\nnot_after_epoch_ms=" + notAfterMs
                + "\nmax_pause_ms=" + maxPauseMs + "\nwrite=" + write + "\n").getBytes(StandardCharsets.US_ASCII);
    }

    public static StateCheckRequest parse(final byte[] bytes) throws Malformed {
        if (bytes.length > MAX_FILE_BYTES) {
            throw new Malformed("larger than " + MAX_FILE_BYTES + " bytes");
        }
        for (final byte b : bytes) {
            if (b != '\n' && (b < 0x20 || b > 0x7e)) {
                throw new Malformed("a byte outside printable ASCII and LF");
            }
        }
        if (bytes.length == 0 || bytes[bytes.length - 1] != '\n') {
            throw new Malformed("the last line has no LF");
        }
        final String[] lines = new String(bytes, 0, bytes.length - 1, StandardCharsets.US_ASCII).split("\n", -1);
        if (lines.length != KEYS.length) {
            throw new Malformed("expected " + KEYS.length + " lines, found " + lines.length);
        }
        final String[] values = new String[KEYS.length];
        for (int i = 0; i < KEYS.length; i++) {
            if (!lines[i].startsWith(KEYS[i] + "=")) {
                throw new Malformed("line " + (i + 1) + " must be the key " + KEYS[i]);
            }
            values[i] = lines[i].substring(KEYS[i].length() + 1);
        }
        if (!FORMAT.equals(values[0])) {
            throw new Malformed("format must be " + FORMAT);
        }
        if (!"true".equals(values[5]) && !"false".equals(values[5])) {
            throw new Malformed("write must be true or false");
        }
        try {
            return new StateCheckRequest(values[1], number(KEYS[2], values[2]), number(KEYS[3], values[3]),
                    number(KEYS[4], values[4]), "true".equals(values[5]));
        } catch (final IllegalArgumentException outOfRange) {
            throw new Malformed(outOfRange.getMessage());
        }
    }

    /** Decimal digits only: no sign, no leading zero. */
    private static long number(final String key, final String text) throws Malformed {
        if (!text.matches("[1-9][0-9]{0,18}")) {
            throw new Malformed(key + " is not a positive decimal number");
        }
        try {
            return Long.parseLong(text);
        } catch (final NumberFormatException tooLarge) {
            throw new Malformed(key + " is too large");
        }
    }

    private static boolean validId(final String id) {
        return id.matches("[A-Za-z0-9-]{1," + MAX_ID_LENGTH + "}");
    }
}
