// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.auth.AuthPolicy;
import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;

import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * The command around {@link SeedFromPeer}. Each engine keeps a thin main that passes its {@link AuthPolicy} (the
 * credential's environment variable) and calls {@link #run}.
 *
 * <pre>
 * describe --cluster-dir DIR --archive-dir DIR --engine core|match --cluster-id N --member-id N
 * write    --cluster-dir DIR --archive-dir DIR --engine core|match --cluster-id N --member-id N
 *          --source-member-id N --source-archive-endpoint HOST:PORT --local-host HOST
 *          --driver embedded|external [--aeron-dir DIR] --timeout-ms MS
 *          --log-position P --leadership-term-id T --term-base-log-position B --timestamp TS
 *          --consensus-snapshot DESCRIPTOR --service-snapshots DESCRIPTOR[,DESCRIPTOR...] --seed-sha256 HEX
 * </pre>
 *
 * <p>{@code describe} runs on the source member's host and prints the record (read only, no Aeron client).
 * {@code write} runs on the target member's host with the member stopped; its record flags are the describe output's
 * values, and {@code --seed-sha256} is the describe output's {@code sha256}. Every value is a named flag; a positional
 * argument, an unknown, missing or repeated flag is a usage error. Exit codes: 0 done, 64 usage, 65 refused, 78 the
 * credential setting, 1 an I/O, driver or source archive failure.</p>
 */
public final class SeedFromPeerTool {

    public static final int EXIT_OK = 0;
    public static final int EXIT_IO = 1;
    public static final int EXIT_USAGE = 64;
    public static final int EXIT_REFUSED = 65;
    public static final int EXIT_CONFIG = EngineLifecycle.EXIT_CONFIG;

    static final String USAGE = String.join("\n",
            "Usage: SeedFromPeer <command> <flags>",
            "  describe --cluster-dir <dir> --archive-dir <dir> --engine core|match --cluster-id <n> --member-id <n>",
            "  write    --cluster-dir <dir> --archive-dir <dir> --engine core|match --cluster-id <n> --member-id <n>",
            "           --source-member-id <n> --source-archive-endpoint <host:port> --local-host <host>",
            "           --driver embedded|external [--aeron-dir <dir>] --timeout-ms <ms>",
            "           --log-position <p> --leadership-term-id <t> --term-base-log-position <b> --timestamp <ts>",
            "           --consensus-snapshot <descriptor> --service-snapshots <descriptor>[,<descriptor>...]",
            "           --seed-sha256 <hex>",
            "  descriptor = recordingId:start:stop:initialTermId:sessionId:streamId:mtu:termLength:segmentLength",
            "Exit codes: 0 done, 64 usage, 65 refused, 78 credential setting, 1 I/O, driver or source failure.");

    private static final String CLUSTER_DIR = "--cluster-dir";
    private static final String ARCHIVE_DIR = "--archive-dir";
    private static final String ENGINE = "--engine";
    private static final String CLUSTER_ID = "--cluster-id";
    private static final String MEMBER_ID = "--member-id";
    private static final String SOURCE_MEMBER_ID = "--source-member-id";
    private static final String ENDPOINT = "--source-archive-endpoint";
    private static final String LOCAL_HOST = "--local-host";
    private static final String DRIVER = "--driver";
    private static final String AERON_DIR = "--aeron-dir";
    private static final String TIMEOUT_MS = "--timeout-ms";
    private static final String LOG_POSITION = "--log-position";
    private static final String TERM_ID = "--leadership-term-id";
    private static final String TERM_BASE = "--term-base-log-position";
    private static final String TIMESTAMP = "--timestamp";
    private static final String CONSENSUS_SNAPSHOT = "--consensus-snapshot";
    private static final String SERVICE_SNAPSHOTS = "--service-snapshots";
    private static final String SEED_SHA256 = "--seed-sha256";

    private static final Set<String> DESCRIBE_FLAGS = Set.of(CLUSTER_DIR, ARCHIVE_DIR, ENGINE, CLUSTER_ID, MEMBER_ID);
    private static final Set<String> WRITE_FLAGS = Set.of(CLUSTER_DIR, ARCHIVE_DIR, ENGINE, CLUSTER_ID, MEMBER_ID,
            SOURCE_MEMBER_ID, ENDPOINT, LOCAL_HOST, DRIVER, TIMEOUT_MS, LOG_POSITION, TERM_ID, TERM_BASE, TIMESTAMP,
            CONSENSUS_SNAPSHOT, SERVICE_SNAPSHOTS, SEED_SHA256);

    /** A usage error (64) or a refused input (65). */
    private static final class Stop extends RuntimeException {
        private static final long serialVersionUID = 1L;
        final int exit;

        Stop(final int exit, final String message) {
            super(message);
            this.exit = exit;
        }
    }

    /** Test seam: what the write's source archive is ({@link SeedFromPeer.ArchiveSource} in production). */
    interface SourceFactory {
        SeedFromPeer.Source open(String endpoint, String localHost, SeedFromPeer.Driver driver,
                                 ClusterCredentials credentials, long timeoutMs) throws IOException;
    }

    static final SourceFactory ARCHIVE = (endpoint, localHost, driver, credentials, timeoutMs) ->
            SeedFromPeer.ArchiveSource.connect(endpoint, localHost, driver, credentials.supplier(), timeoutMs);

    private SeedFromPeerTool() {
    }

    /**
     * The command without the exit.
     *
     * @param env the environment (the credential's only source): {@code System::getenv} in production
     */
    public static int run(final String[] args, final AuthPolicy policy, final PrintStream out, final PrintStream err,
                          final Function<String, String> env) {
        return run(args, policy, out, err, env, ARCHIVE);
    }

    static int run(final String[] args, final AuthPolicy policy, final PrintStream out, final PrintStream err,
                   final Function<String, String> env, final SourceFactory sources) {
        try {
            if (args.length == 0) {
                throw new Stop(EXIT_USAGE, "no command");
            }
            switch (args[0]) {
                case "describe":
                    return describe(flags(args, DESCRIBE_FLAGS, Set.of()), out);
                case "write":
                    return write(flags(args, WRITE_FLAGS, Set.of(AERON_DIR)), policy, out, err, env, sources);
                default:
                    throw new Stop(EXIT_USAGE, "unknown command '" + SeedRecord.printable(args[0]) + "'");
            }
        } catch (final Stop stop) {
            err.println("[SEED] " + (stop.exit == EXIT_USAGE ? "usage: " : "REFUSED: ") + stop.getMessage());
            if (stop.exit == EXIT_USAGE) {
                err.println(USAGE);
            }
            return stop.exit;
        } catch (final SeedFromPeer.Refused refused) {
            err.println("[SEED] REFUSED: " + refused.getMessage());
            return EXIT_REFUSED;
        } catch (final IOException | java.io.UncheckedIOException e) {
            err.println("[SEED] FAILED (I/O): " + e);
            return EXIT_IO;
        }
    }

    private static int describe(final Map<String, String> f, final PrintStream out) throws IOException {
        final String engine = engine(f);
        final SeedRecord record = SeedFromPeer.describe(new File(f.get(CLUSTER_DIR)), new File(f.get(ARCHIVE_DIR)),
                engine, intFlag(f, CLUSTER_ID), intFlag(f, MEMBER_ID));
        out.print(record.encode());
        return EXIT_OK;
    }

    private static int write(final Map<String, String> f, final AuthPolicy policy, final PrintStream out,
                             final PrintStream err, final Function<String, String> env, final SourceFactory sources)
            throws IOException {
        final String engine = engine(f);
        final File clusterDir = new File(f.get(CLUSTER_DIR));
        final File archiveDir = new File(f.get(ARCHIVE_DIR));
        final int clusterId = intFlag(f, CLUSTER_ID);
        final int memberId = intFlag(f, MEMBER_ID);
        final String endpoint = f.get(ENDPOINT);
        final String localHost = f.get(LOCAL_HOST);
        final long timeoutMs = longFlag(f, TIMEOUT_MS);
        if (timeoutMs < 1 || timeoutMs > 600_000) {
            throw new Stop(EXIT_USAGE, TIMEOUT_MS + " must be 1..600000");
        }
        final SeedFromPeer.Driver driver;
        switch (f.get(DRIVER)) {
            case "embedded" -> {
                if (f.containsKey(AERON_DIR)) {
                    throw new Stop(EXIT_USAGE, AERON_DIR + " is only for --driver external");
                }
                driver = SeedFromPeer.Driver.embeddedDriver();
            }
            case "external" -> {
                if (!f.containsKey(AERON_DIR)) {
                    throw new Stop(EXIT_USAGE, "--driver external needs " + AERON_DIR);
                }
                driver = SeedFromPeer.Driver.external(f.get(AERON_DIR));
            }
            default -> throw new Stop(EXIT_USAGE, DRIVER + " must be embedded or external");
        }
        try {
            SeedRecord.checkEndpoint(endpoint);
            SeedRecord.checkEndpoint(localHost + ":1");
        } catch (final IllegalArgumentException bad) {
            throw new Stop(EXIT_USAGE, bad.getMessage());
        }

        final SeedRecord described;
        final SeedRecord fileRecord;
        try {
            final List<SeedRecord.Snapshot> snapshots = new ArrayList<>();
            snapshots.add(SeedRecord.Snapshot.parse(SeedRecord.CONSENSUS_MODULE, f.get(CONSENSUS_SNAPSHOT)));
            final String[] services = f.get(SERVICE_SNAPSHOTS).split(",", -1);
            for (int i = 0; i < services.length; i++) {
                snapshots.add(SeedRecord.Snapshot.parse(i, services[i]));
            }
            described = new SeedRecord(engine, clusterId, intFlag(f, SOURCE_MEMBER_ID), longFlag(f, LOG_POSITION),
                    longFlag(f, TERM_ID), longFlag(f, TERM_BASE), longFlag(f, TIMESTAMP), snapshots);
            fileRecord = described.forTarget(memberId, endpoint);
        } catch (final IllegalArgumentException bad) {
            throw new Stop(EXIT_REFUSED, bad.getMessage());
        }
        if (!described.sha256().equals(f.get(SEED_SHA256))) {
            throw new Stop(EXIT_REFUSED, SEED_SHA256 + " does not match the record the flags describe (a"
                    + " transcription error, or flags from another describe)");
        }
        SeedFromPeer.checkTarget(clusterDir, archiveDir, memberId, described);

        final ClusterCredentials credentials;
        try {
            credentials = ClusterCredentials.requireFrom(env, policy.credentialProperty(), policy.credentialEnv(),
                    policy.engine(), ClusterSessionClass.REPLICA);
        } catch (final IllegalStateException refused) {
            err.println("[SEED] REFUSED " + refused.getMessage());
            return EXIT_CONFIG;
        }

        try (SeedFromPeer.Source source = sources.open(endpoint, localHost, driver, credentials, timeoutMs)) {
            SeedFromPeer.checkSource(described, source);
        } catch (final SeedFromPeer.Refused refused) {
            throw refused;
        } catch (final RuntimeException unreachable) {
            err.println("[SEED] FAILED: the source archive at " + endpoint + " could not be read (driver, network,"
                    + " credential or timeout): " + unreachable);
            return EXIT_IO;
        }
        final File seed = SeedFromPeer.write(clusterDir, fileRecord);
        out.println("[SEED] written: member " + memberId + " will restore the snapshot at "
                + fileRecord.logPosition() + " term " + fileRecord.leadershipTermId() + " of member "
                + fileRecord.sourceMemberId() + " from " + endpoint + " (" + seed + ", "
                + new File(clusterDir, io.aeron.cluster.RecordingLog.RECORDING_LOG_FILE_NAME) + ")");
        return EXIT_OK;
    }

    private static String engine(final Map<String, String> f) {
        final String engine = f.get(ENGINE);
        if (!"core".equals(engine) && !"match".equals(engine)) {
            throw new Stop(EXIT_USAGE, ENGINE + " must be core or match");
        }
        return engine;
    }

    private static int intFlag(final Map<String, String> f, final String flag) {
        try {
            return SeedRecord.nonNegativeInt(f.get(flag), flag);
        } catch (final IllegalArgumentException bad) {
            throw new Stop(EXIT_USAGE, bad.getMessage());
        }
    }

    private static long longFlag(final Map<String, String> f, final String flag) {
        try {
            return SeedRecord.nonNegativeLong(f.get(flag), flag);
        } catch (final IllegalArgumentException bad) {
            throw new Stop(EXIT_USAGE, bad.getMessage());
        }
    }

    /** The flags after the command: {@code required} all present, {@code optional} at most once, nothing else. */
    private static Map<String, String> flags(final String[] args, final Set<String> required,
                                             final Set<String> optional) {
        final Map<String, String> found = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i++) {
            final String flag = args[i];
            if (!flag.startsWith("--")) {
                throw new Stop(EXIT_USAGE, "positional argument '" + SeedRecord.printable(flag)
                        + "': every value is a named flag");
            }
            if (!required.contains(flag) && !optional.contains(flag)) {
                throw new Stop(EXIT_USAGE, "unknown flag " + SeedRecord.printable(flag));
            }
            if (found.containsKey(flag)) {
                throw new Stop(EXIT_USAGE, "flag " + flag + " given twice");
            }
            if (i + 1 >= args.length) {
                throw new Stop(EXIT_USAGE, "flag " + flag + " has no value");
            }
            found.put(flag, args[++i]);
        }
        for (final String flag : required) {
            if (!found.containsKey(flag)) {
                throw new Stop(EXIT_USAGE, "missing flag " + flag);
            }
        }
        return found;
    }
}
