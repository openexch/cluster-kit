// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.util.Collection;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * Refuses a setting a process does not read under the prefixes it owns. A process names its prefixes (for example
 * the environment prefix {@code CORE_} and the system property prefix {@code core.}) and the exact names it reads
 * under them; any other environment variable or system property under those prefixes refuses the boot with exit 78
 * ({@link EngineLifecycle#EXIT_CONFIG}) and one line naming every such name. A misspelt setting
 * ({@code CORE_NODE_PROT}) otherwise leaves the real one at its default without a word, and a setting meant for
 * another process passes unseen.
 *
 * <p>Names only: a value is never printed (a setting may hold a credential). A variable set to the empty string is
 * set. Names outside the prefixes are not this process's to judge (the shell's, the JVM's, Aeron's own). Call it
 * first in {@code main}, before any setting is read and after the retired-name refusal, so a retired name keeps its own
 * line.</p>
 */
public final class UnknownSettings {

    private UnknownSettings() {
    }

    /**
     * The refusal line, or {@code null} when every name under the prefixes is accepted.
     *
     * @param process          the jar or tool named in the line, for example {@code core-cluster.jar}
     * @param envPrefixes      the environment prefixes this process owns, for example {@code CORE_}
     * @param propertyPrefixes the system property prefixes this process owns, for example {@code core.}
     * @param accepted         every environment variable and system property name this process reads under them
     * @param envNames         the names in the environment ({@code System.getenv().keySet()} in production)
     * @param propertyNames    the system property names ({@code System.getProperties().stringPropertyNames()})
     */
    public static String refusal(final String process, final Collection<String> envPrefixes,
                                 final Collection<String> propertyPrefixes, final Set<String> accepted,
                                 final Collection<String> envNames, final Collection<String> propertyNames) {
        Objects.requireNonNull(process, "process");
        requirePrefixes(envPrefixes, "envPrefixes");
        requirePrefixes(propertyPrefixes, "propertyPrefixes");
        Objects.requireNonNull(accepted, "accepted");
        final TreeSet<String> unknownEnv = unknown(envNames, envPrefixes, accepted);
        final TreeSet<String> unknownProps = unknown(propertyNames, propertyPrefixes, accepted);
        if (unknownEnv.isEmpty() && unknownProps.isEmpty()) {
            return null;
        }
        final StringBuilder sb = new StringBuilder("FATAL: ").append(process).append(" refused to start: ");
        if (!unknownEnv.isEmpty()) {
            sb.append(unknownEnv.size() == 1 ? "the environment variable " : "the environment variables ")
                    .append(String.join(", ", unknownEnv));
        }
        if (!unknownProps.isEmpty()) {
            sb.append(unknownEnv.isEmpty() ? "" : " and ")
                    .append(unknownProps.size() == 1 ? "the system property " : "the system properties ")
                    .append(String.join(", ", unknownProps));
        }
        final TreeSet<String> read = new TreeSet<>();
        for (final String name : accepted) {
            if (under(name, envPrefixes) || under(name, propertyPrefixes)) {
                read.add(name);
            }
        }
        sb.append(unknownEnv.size() + unknownProps.size() == 1 ? " is" : " are")
                .append(" not a setting of this process (it reads under ")
                .append(String.join(", ", new TreeSet<>(envPrefixes)));
        if (!propertyPrefixes.isEmpty()) {
            sb.append(", ").append(String.join(", ", new TreeSet<>(propertyPrefixes)));
        }
        sb.append(": ").append(read.isEmpty() ? "nothing" : String.join(" ", read))
                .append("); remove it or correct the name");
        return sb.toString();
    }

    /**
     * The entry-point guard over this process's environment and system properties: prints the refusal on stderr and
     * exits 78 when a name under the prefixes is not accepted.
     */
    public static void refuseUnknown(final String process, final Collection<String> envPrefixes,
                                     final Collection<String> propertyPrefixes, final Set<String> accepted) {
        final String refusal = refusal(process, envPrefixes, propertyPrefixes, accepted, System.getenv().keySet(),
                System.getProperties().stringPropertyNames());
        if (refusal != null) {
            System.err.println(refusal);
            System.err.flush();
            // a refused setting: exit 78 (EX_CONFIG), which the units never restart
            System.exit(EngineLifecycle.EXIT_CONFIG);
        }
    }

    /** The names an {@code env} map or property set holds under {@code prefixes} that {@code accepted} lacks. */
    private static TreeSet<String> unknown(final Collection<String> names, final Collection<String> prefixes,
                                           final Set<String> accepted) {
        final TreeSet<String> out = new TreeSet<>();
        if (names == null) {
            return out;
        }
        for (final String name : names) {
            if (name != null && under(name, prefixes) && !accepted.contains(name)) {
                out.add(name);
            }
        }
        return out;
    }

    private static boolean under(final String name, final Collection<String> prefixes) {
        for (final String p : prefixes) {
            if (name.startsWith(p)) {
                return true;
            }
        }
        return false;
    }

    private static void requirePrefixes(final Collection<String> prefixes, final String what) {
        Objects.requireNonNull(prefixes, what);
        for (final String p : prefixes) {
            if (p == null || p.isEmpty()) {
                throw new IllegalArgumentException(what + " holds an empty prefix: it would claim every name");
            }
        }
    }
}
