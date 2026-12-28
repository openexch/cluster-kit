// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** The series a producer registers, read by name. */
public final class GaugeValues implements MemberMetrics {

    private final Map<String, LongSupplier> values = new HashMap<>();

    public static GaugeValues of(final MemberShadowProducer producer) {
        final GaugeValues g = new GaugeValues();
        producer.metrics(g);
        return g;
    }

    public long value(final String name) {
        return values.get(name).getAsLong();
    }

    @Override
    public MemberMetrics counter(final String name, final String help, final LongSupplier value) {
        values.put(name, value);
        return this;
    }

    @Override
    public MemberMetrics gauge(final String name, final String help, final LongSupplier value) {
        values.put(name, value);
        return this;
    }

    @Override
    public MemberMetrics labelledGauge(final String name, final String help, final String label, final String[] labels,
                                       final LongSupplier[] suppliers) {
        return this;
    }

    @Override
    public MemberMetrics text(final Supplier<String> rendered) {
        return this;
    }
}
