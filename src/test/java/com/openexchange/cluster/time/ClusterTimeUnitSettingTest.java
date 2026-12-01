// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import com.openexchange.cluster.EngineLifecycle;
import io.aeron.cluster.MillisecondClusterClock;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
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
    public void millisecondsParsesAndBuildsTheMillisecondClock() {
        final ClusterTimeUnitSetting s = parse(env("ms"), Map.of());
        assertSame(TimeUnit.MILLISECONDS, s.unit());
        assertEquals("ms", s.text());
        assertSame(ClusterTime.of(TimeUnit.MILLISECONDS), s.clusterTime());
        assertTrue(s.newClock() instanceof MillisecondClusterClock);
        assertSame(TimeUnit.MILLISECONDS, s.newClock().timeUnit());
    }

    @Test
    public void thePropertyIsReadWhenTheVariableIsAbsent() {
        final ClusterTimeUnitSetting s = parse(Map.of(), Map.of(ClusterTimeUnitSetting.PROP, "ms"));
        assertSame(TimeUnit.MILLISECONDS, s.unit());
    }

    @Test
    public void theVariableWinsOverTheProperty() {
        final String text = refused(env("micros"), Map.of(ClusterTimeUnitSetting.PROP, "ms"));
        assertTrue(text, text.contains("CLUSTER_TIME_UNIT='micros'"));
    }

    @Test
    public void absentRefusesNamingTheVariable() {
        final String text = refused(Map.of(), Map.of());
        assertTrue(text, text.contains("CLUSTER_TIME_UNIT is not set"));
        assertTrue(text, text.contains("no default"));
    }

    @Test
    public void everyOtherSpellingRefusesNamingTheValue() {
        for (final String bad : new String[] {"", "MS", " ms", "ms ", "Ms", "micros", "ns", "1000", "milliseconds",
                "US", " us"}) {
            final String text = refused(env(bad), Map.of());
            assertTrue(bad + ": " + text, text.contains("CLUSTER_TIME_UNIT='" + bad + "'"));
            assertTrue(bad + ": " + text, text.contains("expected exactly ms or us"));
        }
        final String prop = refused(Map.of(), Map.of(ClusterTimeUnitSetting.PROP, "MS"));
        assertTrue(prop, prop.contains("cluster.time.unit='MS'"));
    }

    @Test
    public void microsecondsParsesThenRefusesInThisBuild() {
        final String text = refused(env("us"), Map.of());
        assertTrue(text, text.contains("CLUSTER_TIME_UNIT=us is not supported by this build"));
        final String viaProp = refused(Map.of(), Map.of(ClusterTimeUnitSetting.PROP, "us"));
        assertTrue(viaProp, viaProp.contains("CLUSTER_TIME_UNIT=us is not supported by this build"));
    }

    @Test
    public void aeronClockPropertyRefusesEvenWhenItAgrees() {
        for (final String clock : new String[] {"io.aeron.cluster.MillisecondClusterClock",
                "io.aeron.cluster.NanosecondClusterClock", ""}) {
            final String text = refused(env("ms"), Map.of(ClusterTimeUnitSetting.AERON_CLOCK_PROP, clock));
            assertTrue(text, text.contains("-Daeron.cluster.clock='" + clock + "' is set"));
        }
        assertEquals("aeron.cluster.clock", ClusterTimeUnitSetting.AERON_CLOCK_PROP);
    }

    @Test
    public void mismatchNamesBothUnits() {
        final ClusterTimeUnitSetting s = parse(env("ms"), Map.of());
        assertNull(s.mismatch(TimeUnit.MILLISECONDS));
        assertEquals("[CLUSTER-TIME] log unit MICROSECONDS != configured MILLISECONDS (CLUSTER_TIME_UNIT=ms)",
                s.mismatch(TimeUnit.MICROSECONDS));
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
