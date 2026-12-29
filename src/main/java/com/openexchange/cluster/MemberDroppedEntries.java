// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.agrona.ErrorHandler;
import org.agrona.concurrent.SystemNanoClock;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;

/**
 * {@link DroppedEntries} as a member runs it: what happens at a finding, what the other members and an operator see of
 * it, and the hold of a member that needs a repair.
 *
 * <p>At a finding {@code /ready} is 503 at once and the member ends with {@link EngineLifecycle#EXIT_FATAL}, without
 * asking anybody. The next start uses a snapshot that is good ({@link DroppedEntriesStart}). The finding is open until
 * the member is ready again; so long its {@code /ready} text carries {@code dropped-entries=...}.</p>
 *
 * <p>While a finding is open the member reads the {@code /ready} of the others, only to say it loudly when too few are
 * left: a member that does not answer, or has an open finding too, cannot be part of a majority. That is one CRITICAL
 * line with the positions and a gauge. It changes nothing about what the member does.</p>
 */
public final class MemberDroppedEntries implements AutoCloseable {

    static final String TOKEN = "dropped-entries=";
    static final long ASK_MS = 1_000;

    private final File clusterDir;
    private final int memberId;
    private final NodeReadiness readiness;
    private final Map<Integer, URI> others;
    private final Function<URI, String> ask;
    private final Consumer<String> log;
    private final DroppedEntries guard;
    private volatile boolean closed;
    private volatile String open;
    private volatile boolean noMajority;
    private volatile long found;
    private String lastAlarm = "";
    private String overUnwritten;
    private Thread watcher;

    /**
     * @param readiness the member's own; it shows the open finding
     * @param others    the {@code /ready} address of every other member, by member id
     */
    public MemberDroppedEntries(final File clusterDir, final int memberId, final EngineLifecycle lifecycle,
                                final NodeReadiness readiness, final Map<Integer, URI> others,
                                final Consumer<String> log) {
        this(clusterDir, memberId, reason -> lifecycle.fatal(EngineLifecycle.EXIT_FATAL, reason), readiness, others,
                log);
    }

    /** @param end ends the member, with the reason; must not wait for the service thread */
    public MemberDroppedEntries(final File clusterDir, final int memberId, final Consumer<String> end,
                                final NodeReadiness readiness, final Map<Integer, URI> others,
                                final Consumer<String> log) {
        this(clusterDir, memberId, end, readiness, others, MemberDroppedEntries::get, log);
    }

    MemberDroppedEntries(final File clusterDir, final int memberId, final Consumer<String> end,
                         final NodeReadiness readiness, final Map<Integer, URI> others,
                         final Function<URI, String> ask, final Consumer<String> log) {
        this.clusterDir = Objects.requireNonNull(clusterDir, "clusterDir");
        this.memberId = memberId;
        this.readiness = Objects.requireNonNull(readiness, "readiness");
        this.others = new TreeMap<>(others);
        this.ask = Objects.requireNonNull(ask, "ask");
        this.log = Objects.requireNonNull(log, "log");
        this.guard = new DroppedEntries(clusterDir, SystemNanoClock.INSTANCE, f -> {
            open(text(f.term(), f.applied(), f.laterTerm(), f.base()));
            readiness.needsReseed("dropped-entries");
            found++;
            // said here: the service thread, which stops at the finding, may have ended the process a moment before
            try {
                log.accept("CRITICAL: member " + memberId + " holds dropped entries: " + f
                        + ". It ends and starts again from an earlier snapshot");
            } catch (final RuntimeException ignore) {
                // the member ends without its line
            }
            end.accept("this member holds dropped entries: " + f);
        }, why -> {
            try {
                log.accept("CRITICAL: member " + memberId + " ends, it may not write above the end of its log: " + why);
            } catch (final RuntimeException ignore) {
                // the member ends without its line
            }
            end.accept(why);
        }, log);
        // a mark that cannot be read is refused by the archive boot, and the member is held for its repair
        final List<DroppedEntriesMark.Line> before = clusterDir.isDirectory()
                && DroppedEntriesMark.unreadable(clusterDir) == null ? DroppedEntriesMark.read(clusterDir) : List.of();
        found = before.size();
        final DroppedEntriesMark.Line last = before.isEmpty() ? null : DroppedEntriesMark.open(clusterDir);
        if (last != null) {
            open(text(last.term(), last.applied(), last.laterTerm(), last.base()));
        }
    }

    private static String text(final long term, final long applied, final long laterTerm, final long base) {
        return "term:" + term + ",applied:" + applied + ",later-term:" + laterTerm + ",base:" + base;
    }

    private synchronized void open(final String text) {
        open = text;
        readiness.droppedEntries(TOKEN + text);
        watch();
    }

    /** The {@code /ready} of every other member; {@code port} gives a member's probe port. */
    public static Map<Integer, URI> others(final List<String> hosts, final int memberId, final IntUnaryOperator port) {
        final Map<Integer, URI> out = new TreeMap<>();
        for (int i = 0; i < hosts.size(); i++) {
            if (i != memberId) {
                out.put(i, URI.create("http://" + hosts.get(i) + ":" + port.applyAsInt(i) + "/ready"));
            }
        }
        return out;
    }

    /** {@code next}, and before it the look at whether the library reports that it cut the log. */
    public ErrorHandler errorHandler(final ErrorHandler next) {
        return t -> {
            guard.onError(t);
            next.onError(t);
        };
    }

    /** What the service thread, the image producer and the state check ask. */
    public DroppedEntries guard() {
        return guard;
    }

    /** Begins to look; before the consensus module is launched. */
    public MemberDroppedEntries start() {
        guard.start();
        return this;
    }

    @Override
    public void close() {
        guard.close();
        closed = true;
        final Thread t;
        synchronized (this) {
            t = watcher;
        }
        if (t != null) {
            LockSupport.unpark(t);
        }
    }

    // ----------------------------------------------------------------------------------------- the other members

    private synchronized void watch() {
        if (watcher == null && !closed) {
            watcher = new Thread(this::run, "dropped-entries-others");
            watcher.setDaemon(true);
            watcher.start();
        }
    }

    private void run() {
        while (!closed) {
            if (!guard.stopped() && readiness.ready() && over()) {
                return;
            }
            look();
            LockSupport.parkNanos(this, TimeUnit.MILLISECONDS.toNanos(ASK_MS));
        }
    }

    /**
     * The member is ready again. A finding of this moment either is seen here or opens again after it. Until the line is
     * on the disk the finding stays open here too, as the next start would show it, and this is tried again.
     */
    private synchronized boolean over() {
        try {
            if (!DroppedEntriesMark.ready(clusterDir, guard::stopped)) {
                return false;
            }
        } catch (final RuntimeException e) {
            final String text = e.toString();
            if (!text.equals(overUnwritten)) {
                overUnwritten = text;
                log.accept("the end of the finding could not be written, it stays open and this is tried again: " + text);
            }
            return false;
        }
        overUnwritten = null;
        readiness.droppedEntries(null);
        open = null;
        noMajority = false;
        watcher = null; // a later finding starts another one
        return true;
    }

    void look() {
        final StringBuilder missing = new StringBuilder();
        int good = 0;
        boolean another = false;
        for (final Map.Entry<Integer, URI> other : others.entrySet()) {
            final String answer = ask.apply(other.getValue());
            final int at = answer == null ? -1 : answer.indexOf(TOKEN);
            if (answer != null && at < 0) {
                good++;
                continue;
            }
            another |= answer != null;
            missing.append("; member ").append(other.getKey()).append(answer == null ? " does not answer"
                    : " holds dropped entries: " + token(answer, at + TOKEN.length()));
        }
        final String own = open;
        final boolean alarm = own != null && good < (others.size() + 1) / 2 + 1;
        final String line = !alarm ? "" : (another
                ? "two members hold dropped entries, no majority" : "no majority")
                + ": member " + memberId + " holds dropped entries: " + own + missing;
        noMajority = alarm;
        if (!line.equals(lastAlarm)) {
            lastAlarm = line;
            log.accept(alarm ? "CRITICAL: " + line : "a majority without this member's finding answers again");
        }
    }

    private static String token(final String answer, final int from) {
        int to = from;
        while (to < answer.length() && answer.charAt(to) > ' ' && answer.charAt(to) != '"' && to - from < 200) {
            to++;
        }
        return answer.substring(from, to);
    }

    /** The body of a {@code /ready}, whatever its status; null: no answer. */
    private static String get(final URI uri) {
        HttpURLConnection c = null;
        try {
            c = (HttpURLConnection) uri.toURL().openConnection();
            c.setConnectTimeout((int) ASK_MS);
            c.setReadTimeout((int) ASK_MS);
            try (java.io.InputStream in = c.getResponseCode() < 400 ? c.getInputStream() : c.getErrorStream()) {
                return in == null ? "" : new String(in.readNBytes(16 * 1024), StandardCharsets.UTF_8);
            }
        } catch (final IOException noAnswer) {
            return null;
        } finally {
            if (c != null) {
                c.disconnect();
            }
        }
    }

    // ------------------------------------------------------------------------------------------------ the gauges

    /** The gauges, {@code <prefix>_dropped_entries_*}. */
    public String metrics(final String prefix) {
        final String name = prefix + "_dropped_entries_";
        return gauge(name + "open", open == null ? 0 : 1, "1 from a finding until this member is ready again")
                + gauge(name + "found", found, "findings since this member's directory was made")
                + gauge(name + "no_majority", noMajority ? 1 : 0,
                        "1 while a finding is open here and too few other members are left for a majority");
    }

    private static String gauge(final String name, final long value, final String help) {
        return "# HELP " + name + ' ' + help + "\n# TYPE " + name + " gauge\n" + name + ' ' + value + '\n';
    }

    // ------------------------------------------------------------------------------------------------- the repair

    /** Whether the archive boot refused because no good snapshot is left or known: the member calls {@link #holdForRepair}. */
    public static boolean needsRepair(final ArchiveBoot.Refused refused) {
        return DroppedEntriesStart.NEEDS_REPAIR.equals(refused.reason())
                || DroppedEntriesStart.MARK_UNREADABLE.equals(refused.reason());
    }

    /**
     * Stays up without joining, until the process is told to stop: {@code /health} 200, {@code /ready} 503 "needs
     * repair". Only a repair ends this state: it makes the member's directory again. Nothing of Aeron runs.
     */
    public void holdForRepair(final ArchiveBoot.Refused refused, final EngineLifecycle lifecycle,
                              final BuildInfo build, final String metricPrefix, final int port) {
        if (open == null) {
            open(refused.values().replace('=', ':').replace(' ', ',')); // the start could not write the mark
        }
        final String detail = "recovery=needs-repair:dropped-entries " + TOKEN + open + " " + refused.values();
        log.accept("CRITICAL: member " + memberId + " needs repair: " + refused.line() + ". It stays up and does not join");
        final NodeEndpoint endpoint = new NodeEndpoint(() -> new NodeReadiness.Probe(true, false, detail),
                () -> metrics(metricPrefix)).withBuild(build);
        try {
            endpoint.start(port);
        } catch (final IOException e) {
            throw new java.io.UncheckedIOException("the probe endpoint of a member that needs a repair", e);
        }
        try {
            lifecycle.awaitStop();
        } finally {
            endpoint.stop();
        }
    }
}
