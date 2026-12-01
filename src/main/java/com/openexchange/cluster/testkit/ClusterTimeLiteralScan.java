// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.testkit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * A source scan that fails the build when a duration is mixed into cluster time without going through
 * {@code com.openexchange.cluster.time.ClusterTime}.
 *
 * <p>A line is reported when, after comments and string literals are removed, it holds all of:</p>
 * <ul>
 *   <li>a trigger: a decimal literal that is a multiple of 1000 and at least 1000 ({@code 1_000L}, {@code 60_000},
 *       {@code 86_400_000}; {@link Rule#LITERAL}), a {@code TimeUnit.} conversion ({@link Rule#TIME_UNIT}), or an
 *       identifier matching {@code [A-Z0-9_]*_(MS|SEC|SECONDS|MIN|MINUTES)} ({@link Rule#UNIT_CONSTANT});</li>
 *   <li>a cluster-time name (whole identifiers): {@code now}, {@code logTime}, {@code lastLogTime},
 *       {@code timestamp}, {@code deadline}, {@code clusterTime}, {@code bucket}, {@code expiresAt*}; the same with a
 *       unit suffix {@code Ms} or {@code Us} ({@code nowUs}, {@code deadlineMs}, {@code clusterTimeUs}, {@code atMs},
 *       {@code atUs}); and a camelCase name ending in {@code Deadline}, {@code Timestamp}, {@code LogTime},
 *       {@code ClusterTime} or {@code At}, with or without that suffix ({@code replaceDeadlineMs},
 *       {@code meTimestampUs}, {@code appliedClusterTime}, {@code createdAtUs});</li>
 *   <li>an arithmetic or comparison operator;</li>
 * </ul>
 * <p>and the trigger is not an argument of a {@code ClusterTime} conversion ({@code x.millis(..)},
 * {@code x.seconds(..)},
 * {@code x.minutes(..)}, {@code x.fromEpochMillis(..)}, {@code ClusterTime.of(..)}).</p>
 *
 * <p>It is a regex scan, not a parser: it over-reports rather than under-reports, and a wall-clock variable that
 * shares a cluster-time name is renamed with its nanosecond unit ({@code nowNs}, {@code deadlineNs}) rather than
 * allowed. A duration name ({@code requestTtlMs}, {@code fallbackMs}) is not a cluster-time name: it is caught where
 * it meets one. The scaling-invariance tests are the semantic backstop.</p>
 *
 * <p>An allowlist file holds one {@code path:line reason} row per accepted finding ({@code #} starts a comment); the
 * path is relative to the scanned root. A row that matches no finding is itself reported, so the list cannot go
 * stale.</p>
 */
public final class ClusterTimeLiteralScan {

    /** The three triggers; each can be switched off for a negative control. */
    public enum Rule { LITERAL, TIME_UNIT, UNIT_CONSTANT }

    /** One reported line. {@code path} is relative to the scanned root, with {@code /} separators. */
    public record Finding(String path, int line, Rule rule, String trigger, String text) {
        @Override
        public String toString() {
            return path + ":" + line + " " + rule + " '" + trigger + "': " + text.strip();
        }
    }

    private static final Pattern CLUSTER_TIME_NAME = Pattern.compile("(?<![\\w$])(?:"
            + "now|logTime|lastLogTime|timestamp|deadline|clusterTime|bucket|expiresAt[\\w$]*"
            + "|(?:now|deadline|timestamp|logTime|clusterTime|at)(?:Ms|Us)"
            + "|[a-z][A-Za-z0-9]*(?:Deadline|Timestamp|LogTime|ClusterTime|At)(?:Ms|Us)?"
            + ")(?![\\w$])");
    private static final Pattern OPERATOR = Pattern.compile("==|!=|<=|>=|[-+*/%<>]");
    private static final Pattern LITERAL = Pattern.compile("(?<![\\w$.])(\\d[\\d_]*)[lL]?(?![\\w$.])");
    private static final Pattern TIME_UNIT = Pattern.compile("(?<![\\w$.])TimeUnit\\s*\\.");
    private static final Pattern UNIT_CONSTANT = Pattern.compile(
            "(?<![\\w$])[A-Z0-9_]*_(?:MS|SEC|SECONDS|MIN|MINUTES)(?![\\w$])");
    private static final Set<String> CONVERSIONS = Set.of("millis", "seconds", "minutes", "fromEpochMillis");
    private static final BigInteger THOUSAND = BigInteger.valueOf(1_000);

    private ClusterTimeLiteralScan() {
    }

    /**
     * Scans every {@code .java} file under each of {@code paths} (a directory or a single file, relative to
     * {@code root}) with the given rules switched on.
     */
    public static List<Finding> scan(final Path root, final List<String> paths, final Set<Rule> rules) {
        Objects.requireNonNull(root, "root");
        if (paths.isEmpty()) {
            throw new IllegalArgumentException("vacuous: no path to scan under " + root);
        }
        final TreeMap<String, Path> files = new TreeMap<>();
        for (final String p : paths) {
            final Path start = root.resolve(p);
            if (!Files.exists(start)) {
                throw new IllegalArgumentException("scan path does not exist: " + start);
            }
            try (Stream<Path> walk = Files.walk(start)) {
                walk.filter(f -> Files.isRegularFile(f) && f.toString().endsWith(".java"))
                        .forEach(f -> files.put(root.relativize(f).toString().replace('\\', '/'), f));
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        if (files.isEmpty()) {
            throw new IllegalArgumentException("vacuous: no .java file under " + paths + " in " + root);
        }
        final List<Finding> out = new ArrayList<>();
        for (final Map.Entry<String, Path> e : files.entrySet()) {
            final List<String> lines;
            try {
                lines = Files.readAllLines(e.getValue(), StandardCharsets.UTF_8);
            } catch (final IOException ex) {
                throw new UncheckedIOException(ex);
            }
            out.addAll(scanLines(e.getKey(), lines, rules));
        }
        return out;
    }

    /** As {@link #scan} with every rule on. */
    public static List<Finding> scan(final Path root, final List<String> paths) {
        return scan(root, paths, EnumSet.allOf(Rule.class));
    }

    /** The findings of one source text (lines numbered from 1). */
    public static List<Finding> scanLines(final String path, final List<String> lines, final Set<Rule> rules) {
        final List<Finding> out = new ArrayList<>();
        final boolean[] inBlockComment = {false};
        for (int i = 0; i < lines.size(); i++) {
            final String code = stripCommentsAndStrings(lines.get(i), inBlockComment);
            if (!CLUSTER_TIME_NAME.matcher(code).find() || !OPERATOR.matcher(code.replace("->", "  ")).find()) {
                continue;
            }
            final Finding f = firstTrigger(path, i + 1, lines.get(i), code, rules);
            if (f != null) {
                out.add(f);
            }
        }
        return out;
    }

    /**
     * The scan with the allowlist applied: the findings no row accepts, plus one finding per row that matched nothing
     * (rule null, trigger {@code allowlist}).
     */
    public static List<String> violations(final Path root, final List<String> paths, final Path allowlist) {
        final Map<String, String> allowed = readAllowlist(allowlist);
        final Map<String, Boolean> used = new LinkedHashMap<>();
        allowed.keySet().forEach(k -> used.put(k, false));
        final List<String> out = new ArrayList<>();
        for (final Finding f : scan(root, paths)) {
            final String key = f.path() + ":" + f.line();
            if (allowed.containsKey(key)) {
                used.put(key, true);
            } else {
                out.add(f.toString());
            }
        }
        used.forEach((k, hit) -> {
            if (!hit) {
                out.add(k + " allowlist row matches no finding: remove it");
            }
        });
        return out;
    }

    /**
     * Fails with every violation listed by path and line, or passes. The build-failing entry point for the engines'
     * own scan tests.
     */
    public static void assertClean(final Path root, final List<String> paths, final Path allowlist) {
        final List<String> v = violations(root, paths, allowlist);
        if (!v.isEmpty()) {
            throw new AssertionError(v.size() + " duration(s) mixed into cluster time without ClusterTime (convert"
                    + " through com.openexchange.cluster.time.ClusterTime, or rename a wall-clock variable with its"
                    + " unit):\n  " + String.join("\n  ", v));
        }
    }

    static Map<String, String> readAllowlist(final Path allowlist) {
        final Map<String, String> rows = new LinkedHashMap<>();
        final List<String> lines;
        try {
            lines = Files.readAllLines(allowlist, StandardCharsets.UTF_8);
        } catch (final IOException e) {
            throw new UncheckedIOException("allowlist " + allowlist + " is required (it may be empty)", e);
        }
        for (int i = 0; i < lines.size(); i++) {
            final String row = lines.get(i).strip();
            if (row.isEmpty() || row.startsWith("#")) {
                continue;
            }
            final int space = row.indexOf(' ');
            final String key = space < 0 ? row : row.substring(0, space);
            final String reason = space < 0 ? "" : row.substring(space + 1).strip();
            if (!key.matches("[^:\\s]+:\\d+") || reason.isEmpty()) {
                throw new IllegalArgumentException(allowlist + ":" + (i + 1) + " is not 'path:line reason': " + row);
            }
            rows.put(key, reason);
        }
        return rows;
    }

    private static Finding firstTrigger(final String path, final int line, final String text, final String code,
                                        final Set<Rule> rules) {
        if (rules.contains(Rule.LITERAL)) {
            final Matcher m = LITERAL.matcher(code);
            while (m.find()) {
                final String digits = m.group(1).replace("_", "");
                if (digits.length() > 1 && digits.startsWith("0")) {
                    continue; // octal
                }
                final BigInteger v = new BigInteger(digits);
                if (v.compareTo(THOUSAND) >= 0 && v.mod(THOUSAND).signum() == 0 && !throughClusterTime(code,
                        m.start())) {
                    return new Finding(path, line, Rule.LITERAL, m.group(), text);
                }
            }
        }
        if (rules.contains(Rule.TIME_UNIT)) {
            final Matcher m = TIME_UNIT.matcher(code);
            while (m.find()) {
                if (!throughClusterTime(code, m.start())) {
                    return new Finding(path, line, Rule.TIME_UNIT, "TimeUnit.", text);
                }
            }
        }
        if (rules.contains(Rule.UNIT_CONSTANT)) {
            final Matcher m = UNIT_CONSTANT.matcher(code);
            while (m.find()) {
                if (!throughClusterTime(code, m.start())) {
                    return new Finding(path, line, Rule.UNIT_CONSTANT, m.group(), text);
                }
            }
        }
        return null;
    }

    /** Whether the token at {@code at} is inside the argument list of a ClusterTime conversion call. */
    static boolean throughClusterTime(final String code, final int at) {
        int depth = 0;
        for (int i = at - 1; i >= 0; i--) {
            final char c = code.charAt(i);
            if (c == ')') {
                depth++;
            } else if (c == '(') {
                if (depth > 0) {
                    depth--;
                    continue;
                }
                int end = i;
                while (end > 0 && Character.isWhitespace(code.charAt(end - 1))) {
                    end--;
                }
                int start = end;
                while (start > 0 && Character.isJavaIdentifierPart(code.charAt(start - 1))) {
                    start--;
                }
                final String name = code.substring(start, end);
                int dot = start;
                while (dot > 0 && Character.isWhitespace(code.charAt(dot - 1))) {
                    dot--;
                }
                final boolean member = dot > 0 && code.charAt(dot - 1) == '.';
                if (member && CONVERSIONS.contains(name)) {
                    return true;
                }
                if (member && name.equals("of")) {
                    final String before = code.substring(0, dot - 1).stripTrailing();
                    if (before.endsWith("ClusterTime") && (before.length() == "ClusterTime".length()
                            || !Character.isJavaIdentifierPart(before.charAt(before.length() - 12)))) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /** The line with comments and string/char literals blanked; {@code inBlock} carries a block comment over lines. */
    static String stripCommentsAndStrings(final String line, final boolean[] inBlock) {
        final StringBuilder sb = new StringBuilder(line.length());
        int i = 0;
        while (i < line.length()) {
            if (inBlock[0]) {
                final int close = line.indexOf("*/", i);
                if (close < 0) {
                    return sb.toString();
                }
                i = close + 2;
                inBlock[0] = false;
                sb.append(' ');
                continue;
            }
            final char c = line.charAt(i);
            if (c == '/' && i + 1 < line.length() && line.charAt(i + 1) == '/') {
                break;
            }
            if (c == '/' && i + 1 < line.length() && line.charAt(i + 1) == '*') {
                inBlock[0] = true;
                i += 2;
                continue;
            }
            if (c == '"' || c == '\'') {
                int j = i + 1;
                while (j < line.length() && line.charAt(j) != c) {
                    j += line.charAt(j) == '\\' ? 2 : 1;
                }
                sb.append(c).append(c);
                i = j + 1;
                continue;
            }
            sb.append(c);
            i++;
        }
        return sb.toString();
    }
}
