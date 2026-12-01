// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import com.openexchange.cluster.EngineLifecycle;
import io.aeron.cluster.service.ClusterClock;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ClusterTimeUnitSettingTest {

    private static ClusterTimeUnitSetting parse(final Map<String, String> env, final Map<String, String> props) {
        return ClusterTimeUnitSetting.from(env::get, props::get);
    }

    private static Map<String, String> env(final String value) {
        final Map<String, String> m = new HashMap<>();
        m.put(ClusterTimeUnitSetting.ENV, value);
        return m;
    }

    private static String refused(final Map<String, String> env, final Map<String, String> props) {
        try {
            fail("accepted " + parse(env, props));
            return null;
        } catch (final ClusterTimeUnitSetting.Refused r) {
            assertEquals(EngineLifecycle.EXIT_CONFIG, r.exitCode());
            assertEquals(78, r.exitCode());
            return r.getMessage();
        }
    }

    @Test
    public void microsecondsParsesAndBuildsTheMicrosecondClock() {
        final ClusterTimeUnitSetting s = parse(env("us"), Map.of());
        assertSame(TimeUnit.MICROSECONDS, s.unit());
        assertEquals("us", s.text());
        assertSame(ClusterTime.of(TimeUnit.MICROSECONDS), s.clusterTime());
        final ClusterClock clock = s.newClock();
        assertTrue(clock.getClass().getName(), clock instanceof MicrosecondClusterClock);
        assertSame(TimeUnit.MICROSECONDS, clock.timeUnit());
        assertNotSame("a new clock per call", clock, s.newClock());
    }

    @Test
    public void thePropertyIsReadWhenTheVariableIsAbsent() {
        final ClusterTimeUnitSetting s = parse(Map.of(), Map.of(ClusterTimeUnitSetting.PROP, "us"));
        assertSame(TimeUnit.MICROSECONDS, s.unit());
    }

    @Test
    public void theVariableWinsOverTheProperty() {
        final String text = refused(env("micros"), Map.of(ClusterTimeUnitSetting.PROP, "us"));
        assertTrue(text, text.contains("CLUSTER_TIME_UNIT='micros'"));
    }

    @Test
    public void absentRefusesNamingTheVariable() {
        final String text = refused(Map.of(), Map.of());
        assertEquals("[CLUSTER-TIME] REFUSED CLUSTER_TIME_UNIT is not set (nor -Dcluster.time.unit): set it to us; it"
                + " has no default", text);
    }

    @Test
    public void everyOtherSpellingRefusesNamingTheValue() {
        for (final String bad : new String[] {"", "MS", " ms", "ms ", "Ms", "micros", "ns", "1000", "milliseconds",
                "US", " us"}) {
            final String text = refused(env(bad), Map.of());
            assertTrue(bad + ": " + text, text.contains("CLUSTER_TIME_UNIT='" + bad + "'"));
            assertTrue(bad + ": " + text,
                    text.endsWith("is not a cluster time unit: expected exactly us (lowercase, no whitespace)"));
        }
        final String prop = refused(Map.of(), Map.of(ClusterTimeUnitSetting.PROP, "MS"));
        assertTrue(prop, prop.contains("cluster.time.unit='MS'"));
    }

    @Test
    public void millisecondsParsesThenRefusesInThisBuild() {
        final String text = refused(env("ms"), Map.of());
        assertEquals("[CLUSTER-TIME] REFUSED CLUSTER_TIME_UNIT=ms is not supported by this build: cluster time is"
                + " microseconds; set CLUSTER_TIME_UNIT=us", text);
        final String viaProp = refused(Map.of(), Map.of(ClusterTimeUnitSetting.PROP, "ms"));
        assertEquals(text, viaProp);
    }

    @Test
    public void aeronClockPropertyRefusesEvenWhenItAgrees() {
        for (final String clock : new String[] {"io.aeron.cluster.MillisecondClusterClock",
                "io.aeron.cluster.NanosecondClusterClock", MicrosecondClusterClock.class.getName(), ""}) {
            final String text = refused(env("us"), Map.of(ClusterTimeUnitSetting.AERON_CLOCK_PROP, clock));
            assertTrue(text, text.contains("-Daeron.cluster.clock='" + clock + "' is set"));
        }
        assertEquals("aeron.cluster.clock", ClusterTimeUnitSetting.AERON_CLOCK_PROP);
    }

    @Test
    public void mismatchNamesBothUnits() {
        final ClusterTimeUnitSetting s = parse(env("us"), Map.of());
        assertNull(s.mismatch(TimeUnit.MICROSECONDS));
        assertEquals("[CLUSTER-TIME] log unit MILLISECONDS != configured MICROSECONDS (CLUSTER_TIME_UNIT=us)",
                s.mismatch(TimeUnit.MILLISECONDS));
        assertTrue(s.mismatch(TimeUnit.NANOSECONDS).startsWith("[CLUSTER-TIME] log unit NANOSECONDS"));
    }

    @Test
    public void fromEnvReadsTheProcess() {
        // the surefire JVM sets neither the variable nor the properties: the production lookup refuses
        if (System.getenv(ClusterTimeUnitSetting.ENV) == null && System.getProperty(ClusterTimeUnitSetting.PROP) == null
                && System.getProperty(ClusterTimeUnitSetting.AERON_CLOCK_PROP) == null) {
            try {
                ClusterTimeUnitSetting.fromEnv();
                fail("fromEnv accepted an unset process");
            } catch (final ClusterTimeUnitSetting.Refused expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("is not set"));
            }
        }
    }
}
