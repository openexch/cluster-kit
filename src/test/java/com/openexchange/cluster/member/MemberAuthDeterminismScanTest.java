// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;

/**
 * What a member replays must not depend on a key table, a credential, the authenticator or an auth setting. The classes
 * of this package run inside a member's service, so each reference is refused here, comments aside. The two that pull
 * an image hand the member's supplier to a peer's archive; the image is verified by its content.
 */
public class MemberAuthDeterminismScanTest {

    enum AuthRule {
        KEY_TABLE("\\bAuthKeyTable\\b"),
        CREDENTIAL("\\b(ClusterCredentials|encodedCredentials)\\b"),
        CREDENTIALS_SUPPLIER("\\bCredentialsSupplier\\b"),
        AUTHENTICATOR("\\b(ClusterAuthenticator|Authenticator|AuthenticatorSupplier|authenticatorSupplier)\\b"),
        AUTH_POLICY("\\bAuthPolicy\\b"),
        AUTH_SETTING_NAME(null),
        AUTH_SETTING_READ("\\b(getenv|getProperty)\\s*\\(.*(?i:auth|secret|credential)");

        final Pattern pattern;

        AuthRule(final String regex) {
            this.pattern = regex == null ? null : Pattern.compile(regex);
        }
    }

    /** An identifier such as CORE_AUTH_KEYS outside a string, or a string literal that is exactly a setting name. */
    private static final Pattern SETTING_IDENTIFIER = Pattern.compile("\\b[A-Z0-9_]*_AUTH_(KEYS|CREDENTIAL)\\b");
    private static final Pattern SETTING_LITERAL = Pattern.compile(
            "\"([A-Z0-9_]*_AUTH_(KEYS|CREDENTIAL)|[a-z0-9_.]*auth\\.(keys|credential))\"");
    private static final Pattern STRING_LITERAL = Pattern.compile("\"(?:[^\"\\\\]|\\\\.)*\"");

    record Finding(String path, int line, AuthRule rule, String text) {
        @Override
        public String toString() {
            return path + ":" + line + " " + rule + " " + text.strip();
        }
    }

    private static final Map<String, AuthRule> ALLOWED = Map.of(
            "MemberShadowHousekeeping.java", AuthRule.CREDENTIALS_SUPPLIER,
            "ShadowRestore.java", AuthRule.CREDENTIALS_SUPPLIER);

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void thePackageKeepsAuthOutOfWhatAMemberReplays() {
        final Path root = Path.of("src", "main", "java", "com", "openexchange", "cluster", "member");
        final List<Finding> found = scan(root);
        assertEquals(List.of(), found.stream().filter(f -> ALLOWED.get(f.path()) != f.rule()).toList());
        assertEquals("an entry that matches nothing is removed", new TreeSet<>(ALLOWED.keySet()),
                new TreeSet<>(found.stream().map(Finding::path).toList()));
    }

    /** Control: each rule fires on a planted reference; comments and help texts do not count. */
    @Test
    public void controlPlantedReferencesAreReportedByPathAndLine() throws IOException {
        Files.writeString(tmp.getRoot().toPath().resolve("Planted.java"), String.join("\n",
                "// AuthKeyTable CORE_AUTH_KEYS in a comment is fine",
                "/* ClusterCredentials in a block comment is fine */",
                "  Object t = AuthKeyTable.fromEnvironment(null);",
                "  String s = System.getenv(\"CORE_AUTH_CREDENTIAL\");",
                "  io.aeron.security.CredentialsSupplier c;",
                "  String help = \"authenticated against CORE_AUTH_KEYS\";",
                "  Object p = AuthPolicy.of(ClusterCredentials.of(new ClusterAuthenticator()));"),
                StandardCharsets.UTF_8);
        assertEquals(List.of("3 KEY_TABLE", "4 AUTH_SETTING_NAME", "4 AUTH_SETTING_READ", "5 CREDENTIALS_SUPPLIER",
                "7 CREDENTIAL", "7 AUTHENTICATOR", "7 AUTH_POLICY"), scan(tmp.getRoot().toPath()).stream()
                .map(f -> f.line() + " " + f.rule()).toList());
    }

    static List<Finding> scan(final Path root) {
        final List<Finding> out = new ArrayList<>();
        try (Stream<Path> files = Files.walk(root)) {
            files.filter(p -> p.toString().endsWith(".java")).sorted().forEach(p -> {
                final String rel = root.relativize(p).toString().replace('\\', '/');
                final List<String> lines = stripComments(read(p));
                for (int i = 0; i < lines.size(); i++) {
                    final String code = lines.get(i);
                    final String noStrings = STRING_LITERAL.matcher(code).replaceAll("\"\"");
                    for (final AuthRule rule : AuthRule.values()) {
                        final boolean hit = rule == AuthRule.AUTH_SETTING_NAME
                                ? SETTING_IDENTIFIER.matcher(noStrings).find() || SETTING_LITERAL.matcher(code).find()
                                : rule.pattern.matcher(rule == AuthRule.AUTH_SETTING_READ ? code : noStrings).find();
                        if (hit) {
                            out.add(new Finding(rel, i + 1, rule, code));
                        }
                    }
                }
            });
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
        return out;
    }

    private static String read(final Path p) {
        try {
            return Files.readString(p, StandardCharsets.UTF_8);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Lines with comments blanked; string and char literals kept; line numbers preserved. */
    static List<String> stripComments(final String src) {
        final StringBuilder b = new StringBuilder(src.length());
        int i = 0;
        final int n = src.length();
        while (i < n) {
            final char c = src.charAt(i);
            if (c == '/' && i + 1 < n && src.charAt(i + 1) == '/') {
                while (i < n && src.charAt(i) != '\n') {
                    i++;
                }
            } else if (c == '/' && i + 1 < n && src.charAt(i + 1) == '*') {
                i += 2;
                while (i < n && !(src.charAt(i) == '*' && i + 1 < n && src.charAt(i + 1) == '/')) {
                    if (src.charAt(i) == '\n') {
                        b.append('\n');
                    }
                    i++;
                }
                i += 2;
            } else if (c == '"' || c == '\'') {
                final boolean textBlock = c == '"' && src.startsWith("\"\"\"", i);
                if (textBlock) {
                    final int end = src.indexOf("\"\"\"", i + 3);
                    final int stop = end < 0 ? n : end + 3;
                    b.append(src, i, stop);
                    i = stop;
                    continue;
                }
                b.append(c);
                i++;
                while (i < n && src.charAt(i) != c && src.charAt(i) != '\n') {
                    if (src.charAt(i) == '\\' && i + 1 < n) {
                        b.append(src.charAt(i));
                        i++;
                    }
                    b.append(src.charAt(i));
                    i++;
                }
                if (i < n && src.charAt(i) == c) {
                    b.append(c);
                    i++;
                }
            } else {
                b.append(c);
                i++;
            }
        }
        return List.of(b.toString().split("\n", -1));
    }
}
