// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import com.openexchange.cluster.EngineLifecycle;
import com.openexchange.cluster.KitEnv;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.service.ClusterClock;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * The cluster time unit a member, a replica or a log reader is configured with: the one source of the consensus
 * module's clock.
 *
 * <p>{@value #ENV} (system property {@value #PROP}; the variable wins when it is set at all) accepts exactly
 * {@code us}, lowercase, without whitespace: cluster time is microseconds of the epoch
 * ({@link MicrosecondClusterClock}). It has no default: an absent, empty or differently spelled value ({@code US},
 * {@code " us"}, {@code micros}, {@code ns}, {@code 1000}) refuses the start with exit
 * {@value EngineLifecycle#EXIT_CONFIG}, naming the variable and the value.</p>
 *
 * <p>{@code ms} is refused by name with the same exit: this build has one cluster time unit, and a member that
 * would stamp milliseconds next to members stamping microseconds cannot join their log. The variable stays required
 * so a profile states the unit its consumers decode, and the engines cross-check it against the log.</p>
 *
 * <p>Aeron's own {@value #AERON_CLOCK_PROP} property is refused when set at all: this setting is the one source of the
 * clock, and a property that silently picks another one would make the configured unit a lie.</p>
 *
 * <p>The setting only selects the consensus module's clock and is cross-checked against the unit the log reports.
 * Replicated state binds its {@link ClusterTime} from the log ({@code cluster.timeUnit()} or the term event), never
 * from this value.</p>
 */
public final class ClusterTimeUnitSetting {

    public static final String ENV = "CLUSTER_TIME_UNIT";
    public static final String PROP = "cluster.time.unit";
    public static final String AERON_CLOCK_PROP = ConsensusModule.Configuration.CLUSTER_CLOCK_PROP_NAME;
    /** The environment variables this reader accepts, the names it reads ({@link KitEnv}). */
    public static final java.util.List<String> ACCEPTED_ENV = java.util.List.of(ENV);

    private final TimeUnit unit;
    private final String text;

    private ClusterTimeUnitSetting(final TimeUnit unit, final String text) {
        this.unit = unit;
        this.text = text;
    }

    /** The setting from the environment and the system properties; throws {@link Refused} on any bad input. */
    public static ClusterTimeUnitSetting fromEnv() {
        return from(KitEnv.reader(ACCEPTED_ENV), System::getProperty);
    }

    /** As {@link #fromEnv()} on explicit lookups. */
    public static ClusterTimeUnitSetting from(final Function<String, String> env,
                                              final Function<String, String> props) {
        Objects.requireNonNull(env, "env");
        Objects.requireNonNull(props, "props");
        final String clock = props.apply(AERON_CLOCK_PROP);
        if (clock != null) {
            throw new Refused("-D" + AERON_CLOCK_PROP + "='" + clock + "' is set: remove it; " + ENV
                    + " is the one source of the cluster clock");
        }
        final String fromEnv = KitEnv.guard(ACCEPTED_ENV, env).apply(ENV);
        final String raw = fromEnv != null ? fromEnv : props.apply(PROP);
        final String source = fromEnv != null ? ENV : PROP;
        if (raw == null) {
            throw new Refused(ENV + " is not set (nor -D" + PROP + "): set it to us; it has no default");
        }
        if ("ms".equals(raw)) {
            throw new Refused(ENV + "=ms is not supported by this build: cluster time is microseconds; set " + ENV
                    + "=us");
        }
        if (!"us".equals(raw)) {
            throw new Refused(source + "='" + raw + "' is not a cluster time unit: expected exactly us (lowercase, no"
                    + " whitespace)");
        }
        return new ClusterTimeUnitSetting(TimeUnit.MICROSECONDS, raw);
    }

    /** {@link TimeUnit#MICROSECONDS}. */
    public TimeUnit unit() {
        return unit;
    }

    /** The configured spelling, {@code us}. */
    public String text() {
        return text;
    }

    /** The {@link ClusterTime} of the configured unit; replicated state binds the log's unit instead. */
    public ClusterTime clusterTime() {
        return ClusterTime.of(unit);
    }

    /** A new consensus module clock of the configured unit, for {@code ConsensusModule.Context.clusterClock}. */
    public ClusterClock newClock() {
        return new MicrosecondClusterClock();
    }

    /**
     * Null when the unit a log or snapshot reports equals the configured one, else the fatal text
     * {@code [CLUSTER-TIME] log unit X != configured Y}.
     */
    public String mismatch(final TimeUnit reported) {
        if (reported == unit) {
            return null;
        }
        return "[CLUSTER-TIME] log unit " + reported + " != configured " + unit + " (" + ENV + "=" + text + ")";
    }

    @Override
    public String toString() {
        return ENV + "=" + text;
    }

    /** A configuration refusal: exit {@value EngineLifecycle#EXIT_CONFIG}, the text names the variable and value. */
    public static final class Refused extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Refused(final String text) {
            super("[CLUSTER-TIME] REFUSED " + text);
        }

        public int exitCode() {
            return EngineLifecycle.EXIT_CONFIG;
        }
    }
}
