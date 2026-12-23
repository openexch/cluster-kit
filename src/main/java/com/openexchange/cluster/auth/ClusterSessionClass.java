// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.auth;

import java.util.Locale;

/**
 * The session classes of the K6 v1 authority, one registry for both clusters. The codes are the wire values
 * of the money-schema {@code SessionClass} enum (1 GATEWAY .. 9 PROJECTOR), so one credential format serves
 * Java, C++ and the fixture. The kit never imports an engine enum; an engine maps a code to its own type in
 * one helper guarded by a parity test. {@link #UNSET} (code 0) carries no authority; any code above 9 is
 * UNSET until a later kit release defines it.
 */
public enum ClusterSessionClass {
    UNSET(0),
    GATEWAY(1),
    FORWARDER(2),
    BRIDGE(3),
    ADMIN(4),
    TOOL(5),
    TREASURY(6),
    REPLICA(7),
    /** A receiver of outside prices: it sends prices to the core and nothing else. */
    PRICE(8),
    /** The money projector: it tells the core how far its database is and nothing else. */
    PROJECTOR(9);

    /** Highest code this kit defines. */
    public static final int MAX_CODE = 9;

    private static final ClusterSessionClass[] BY_CODE = {UNSET, GATEWAY, FORWARDER, BRIDGE, ADMIN, TOOL, TREASURY, REPLICA,
            PRICE, PROJECTOR};

    private final int code;

    ClusterSessionClass(final int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    /** Wire code to class; any code outside 1..9 is {@link #UNSET}. Allocation-free. */
    public static ClusterSessionClass of(final int code) {
        return code >= 1 && code <= MAX_CODE ? BY_CODE[code] : UNSET;
    }

    /**
     * The classes {@link #parse} accepts, name and code in declaration order, for refusal messages:
     * {@code [GATEWAY(1), FORWARDER(2), ...]}. Built from the enum, so it follows a class added later.
     */
    public static final String KNOWN = known();

    private static String known() {
        final StringBuilder b = new StringBuilder("[");
        for (final ClusterSessionClass c : values()) {
            if (c != UNSET) {
                b.append(b.length() == 1 ? "" : ", ").append(c.name()).append('(').append(c.code).append(')');
            }
        }
        return b.append(']').toString();
    }

    /**
     * Parse a class from its text form: a decimal code (first character a digit) or a name, uppercased with
     * {@link Locale#ROOT}. The v1 rules: an unknown code or name, a malformed number, and UNSET, are refused
     * with an {@link IllegalArgumentException}. The message never contains the text: a credential with its
     * fields in the wrong order puts the secret here, and the message is printed at boot.
     */
    public static ClusterSessionClass parse(final String text) {
        final String t = text.trim();
        final ClusterSessionClass c;
        if (!t.isEmpty() && Character.isDigit(t.charAt(0))) {
            int code;
            try {
                code = Integer.parseInt(t);
            } catch (final NumberFormatException e) {
                code = 0; // no cause chained below: the NumberFormatException message quotes the text
            }
            c = of(code);
        } else {
            ClusterSessionClass named;
            try {
                named = valueOf(t.toUpperCase(Locale.ROOT));
            } catch (final IllegalArgumentException e) {
                named = UNSET; // no cause chained below: valueOf's message quotes the text
            }
            c = named;
        }
        if (c == UNSET) {
            throw new IllegalArgumentException("not a known session class; expected a name or code of one of " + KNOWN);
        }
        return c;
    }
}
