// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.util.Collection;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * The kit's one access to the environment. Every environment variable the kit reads is read here, against the list
 * of the reader that reads it (its {@code ACCEPTED_ENV}; {@link KitSettings#accepted} is the union of those lists): a
 * name the list does not carry throws {@link IllegalStateException} before anything is read. A reader therefore
 * cannot read a name its list lacks, and the list a process declares is the list its readers read.
 *
 * <p>A lookup a host passes in (a reader that takes {@code Function<String, String> env}) goes through
 * {@link #guard} with the same rule. No other class of the kit calls {@code System.getenv}; {@code KitSettingsTest}
 * fails the build on one.</p>
 */
public final class KitEnv {

    /** The process environment; a test of this package replaces it ({@link #replace}). */
    private static volatile Function<String, String> environment = System::getenv;

    private KitEnv() {
    }

    /**
     * The value of the environment variable {@code name}, null when unset.
     *
     * @param declared the reader's list of the names it accepts
     * @throws IllegalStateException {@code name} is not in {@code declared}
     */
    public static String get(final Collection<String> declared, final String name) {
        requireDeclared(declared, name);
        return environment.apply(name);
    }

    /** The environment as a lookup that reads only the names in {@code declared} ({@link #get}). */
    public static Function<String, String> reader(final Collection<String> declared) {
        Objects.requireNonNull(declared, "declared");
        return name -> get(declared, name);
    }

    /** {@code lookup} (a host's environment) as a lookup that reads only the names in {@code declared}. */
    public static Function<String, String> guard(final Collection<String> declared,
                                                 final Function<String, String> lookup) {
        Objects.requireNonNull(declared, "declared");
        Objects.requireNonNull(lookup, "lookup");
        return name -> {
            requireDeclared(declared, name);
            return lookup.apply(name);
        };
    }

    /**
     * Refuses a read of a name the reader did not declare.
     *
     * @throws IllegalStateException naming the setting and the list it is missing from
     */
    public static void requireDeclared(final Collection<String> declared, final String name) {
        Objects.requireNonNull(declared, "declared");
        Objects.requireNonNull(name, "name");
        if (!declared.contains(name)) {
            throw new IllegalStateException("the environment variable " + name + " is read but its reader does not"
                    + " declare it (declared: " + String.join(" ", declared) + "): add it to the reader's"
                    + " ACCEPTED_ENV");
        }
    }

    /** Every name set in the process environment ({@link UnknownSettings}). */
    static Set<String> names() {
        return System.getenv().keySet();
    }

    /** Test seam: the environment the kit reads; null restores the process environment. */
    static void replace(final Function<String, String> replacement) {
        environment = replacement == null ? System::getenv : replacement;
    }
}
