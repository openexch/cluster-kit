// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Where a member's shadow series go: the engine's own {@code /metrics} body. Every supplier is read per scrape. */
public interface MemberMetrics {

    MemberMetrics counter(String name, String help, LongSupplier value);

    MemberMetrics gauge(String name, String help, LongSupplier value);

    /** One gauge per value of {@code label}; {@code values} and {@code suppliers} have the same length. */
    MemberMetrics labelledGauge(String name, String help, String label, String[] values, LongSupplier[] suppliers);

    /** Whole exposition lines. */
    MemberMetrics text(Supplier<String> rendered);
}
