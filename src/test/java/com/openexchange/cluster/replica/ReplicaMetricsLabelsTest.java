// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * The replica's exposition quotes every label value: the shared counter maps name their series {@code name{l=v}},
 * which a scraper following the exposition format refuses.
 */
public class ReplicaMetricsLabelsTest {

    @Test
    public void unquotedLabelValuesAreQuoted() {
        assertEquals("shadow_write_total{kind=\"ALIGNED\"}", ReplicaMetrics.quoteLabels("shadow_write_total{kind=ALIGNED}"));
        assertEquals("shadow_purge_refused_total{code=\"-2\"}",
                ReplicaMetrics.quoteLabels("shadow_purge_refused_total{code=-2}"));
        assertEquals("x{a=\"1\",b=\"two\"}", ReplicaMetrics.quoteLabels("x{a=1,b=two}"));
    }

    @Test
    public void quotedValuesAndPlainNamesAreUnchanged() {
        assertEquals("shadow_trigger_total{kind=\"LOCAL\"}",
                ReplicaMetrics.quoteLabels("shadow_trigger_total{kind=\"LOCAL\"}"));
        assertEquals("shadow_floor_position", ReplicaMetrics.quoteLabels("shadow_floor_position"));
        assertEquals("odd{}", ReplicaMetrics.quoteLabels("odd{}"));
        assertEquals("odd{novalue}", ReplicaMetrics.quoteLabels("odd{novalue}"));
    }

    @Test
    public void quotesAndBackslashesInAValueAreEscaped() {
        assertEquals("x{r=\"a\\\"b\\\\c\"}", ReplicaMetrics.quoteLabels("x{r=a\"b\\c}"));
    }

    @Test
    public void theOracleStateNamesTheHoldBeforeTheFence() {
        assertEquals("MISMATCH", ReplicaMetrics.oracleState(null, true, "fenced"));
        assertEquals("FENCED", ReplicaMetrics.oracleState(null, false, "fenced"));
        assertEquals("BOOTSTRAPPING", ReplicaMetrics.oracleState(null, false, null));
    }
}
