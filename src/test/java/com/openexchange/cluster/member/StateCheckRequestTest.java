// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.BuildInfo;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** The request file is taken exactly as documented or not at all, and the answer's JSON is what readers build on. */
public class StateCheckRequestTest {

    private static final String GOOD = "format=state-check/1\nid=repair-42\ngenesis=77\nnot_after_epoch_ms=1798467300000\n"
            + "max_pause_ms=3000\nwrite=false\n";

    private static StateCheckRequest parse(final String text) throws StateCheckRequest.Malformed {
        return StateCheckRequest.parse(text.getBytes(StandardCharsets.ISO_8859_1));
    }

    private static void refused(final String rule, final String text) {
        final String said = assertThrows(text, StateCheckRequest.Malformed.class, () -> parse(text)).getMessage();
        assertEquals(text, rule, said);
    }

    @Test
    public void theDocumentedFile() throws Exception {
        final StateCheckRequest r = parse(GOOD);
        assertEquals(new StateCheckRequest("repair-42", 77, 1798467300000L, 3000, false), r);
        assertEquals(GOOD, new String(r.encode(), StandardCharsets.US_ASCII));
        assertEquals(true, parse(GOOD.replace("write=false", "write=true")).write());
        assertEquals(new File("/c/state-check/request").toPath(), StateCheckRequest.file(new File("/c")));
    }

    @Test
    public void anythingElseIsRefused() {
        refused("the last line has no LF", "");
        refused("the last line has no LF", GOOD.substring(0, GOOD.length() - 1));
        refused("expected 6 lines, found 7", GOOD + "extra=1\n");
        refused("expected 6 lines, found 7", GOOD + "\n");
        refused("expected 6 lines, found 5", GOOD.replace("genesis=77\n", ""));
        refused("line 2 must be the key id", GOOD.replace("id=repair-42\ngenesis=77", "genesis=77\nid=repair-42"));
        refused("line 3 must be the key genesis", GOOD.replace("genesis=77", "id=x"));
        refused("format must be state-check/1", GOOD.replace("check/1", "check/2"));
        refused("id must be 1..64 of [A-Za-z0-9-]", GOOD.replace("repair-42", ""));
        refused("id must be 1..64 of [A-Za-z0-9-]", GOOD.replace("repair-42", "a\"b"));
        refused("id must be 1..64 of [A-Za-z0-9-]", GOOD.replace("repair-42", "a".repeat(65)));
        refused("genesis is not a positive decimal number", GOOD.replace("genesis=77", "genesis=0"));
        refused("genesis is not a positive decimal number", GOOD.replace("genesis=77", "genesis=-7"));
        refused("genesis is not a positive decimal number", GOOD.replace("genesis=77", "genesis= 77"));
        refused("genesis is too large", GOOD.replace("genesis=77", "genesis=9999999999999999999"));
        refused("max_pause_ms must be 1..5000", GOOD.replace("=3000", "=5001"));
        refused("write must be true or false", GOOD.replace("write=false", "write=no"));
        refused("write must be true or false", GOOD.replace("write=false", "write="));
        refused("a byte outside printable ASCII and LF", GOOD.replace("\n", "\r\n"));
        refused("a byte outside printable ASCII and LF", GOOD.replace("repair", "r\u00e9pair"));
        refused("larger than 1024 bytes", GOOD + "x".repeat(1024));
    }

    @Test
    public void theAnswersText() {
        final BuildInfo build = new BuildInfo("0.1.79", "1a2b3c4");
        assertEquals("{\"id\":null,\"state\":\"idle\",\"position\":null,\"term\":null,\"role\":null,\"digest\":null,"
                + "\"layout\":null,\"build\":\"0.1.79/1a2b3c4\",\"bytes\":null,\"encodeMs\":null,\"imageWritten\":null,"
                + "\"reason\":null}", StateCheckAnswer.idle(build).toJson());
        assertEquals("the digest is unsigned", "{\"id\":\"a\",\"state\":\"measured\",\"position\":4096,\"term\":7,"
                + "\"role\":\"follower\",\"digest\":\"18446744073709551615\",\"layout\":3,\"build\":\"0.1.79/1a2b3c4\","
                + "\"bytes\":10,\"encodeMs\":2,\"imageWritten\":false,\"reason\":\"write_failed\"}",
                new StateCheckAnswer("a", StateCheckAnswer.State.MEASURED, 4096L, 7L, false, -1L, 3, "0.1.79/1a2b3c4",
                        10L, 2L, false, StateCheckAnswer.Reason.WRITE_FAILED).toJson());
        assertEquals("not_known", StateCheckAnswer.State.NOT_KNOWN.text());
        final StateCheck check = new StateCheck(new File("/nowhere"), () -> 77, build);
        assertEquals(200, check.apply(null).status());
        assertEquals(400, check.apply("id=a").status());
    }
}
