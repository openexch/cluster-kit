// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Linux CPU placement for the JDK HTTP server, confined to endpoint startup. */
final class NodeHttpAffinity {
    private static final Path SELF = Path.of("/proc/thread-self");
    private static final Pattern RANGE = Pattern.compile("([0-9]{1,5})(?:-([0-9]{1,5}))?");

    private NodeHttpAffinity() {
    }

    @FunctionalInterface
    interface Start {
        void run() throws IOException;
    }

    /** Only the temporary starter changes its own affinity. The dispatcher, timers and workers inherit it. */
    static void start(final String cpus, final Start action) throws IOException {
        final BitSet requested = parse(cpus);
        final FutureTask<Void> startup = new FutureTask<>(() -> {
            pin(cpus, requested);
            action.run();
            return null;
        });
        Thread.ofPlatform().name("node-http-start").inheritInheritableThreadLocals(false).start(startup);
        // Finish the handoff even if interrupted. An abandoned startup could leave a live listener behind.
        boolean interrupted = false;
        try {
            for (;;) {
                try {
                    startup.get();
                    return;
                } catch (final InterruptedException e) {
                    interrupted = true;
                } catch (final ExecutionException e) {
                    if (e.getCause() instanceof IOException io) {
                        throw io;
                    }
                    if (e.getCause() instanceof RuntimeException runtime) {
                        throw runtime;
                    }
                    if (e.getCause() instanceof Error error) {
                        throw error;
                    }
                    throw new IOException("node HTTP startup failed", e.getCause());
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void pin(final String cpus, final BitSet requested) throws IOException, InterruptedException {
        // The starter inherited the calling thread's mask. Also protect the launcher's JVM mask.
        final BitSet engine = allowed(SELF);
        engine.or(allowed(Path.of("/proc/self")));
        for (int cpu = requested.nextSetBit(0); cpu >= 0; cpu = requested.nextSetBit(cpu + 1)) {
            final Path topology = Path.of("/sys/devices/system/cpu/cpu" + cpu + "/topology/thread_siblings_list");
            final BitSet siblings = parse(Files.readString(topology).trim());
            if (!siblings.get(cpu) || siblings.intersects(engine)) {
                throw new IOException("NODE_HTTP_CPU_SET must use separate physical cores from the engine, CPU " + cpu);
            }
        }

        // Use only this live Linux TID. No process-wide taskset, no shell, no engine thread changes.
        final Path task = Files.readSymbolicLink(SELF);
        final String tid = task.getFileName().toString();
        if (!task.startsWith(ProcessHandle.current().pid() + "/task") || !tid.matches("[1-9][0-9]*")) {
            throw new IOException("cannot identify the node HTTP starter in /proc");
        }
        final ProcessBuilder command = new ProcessBuilder("/usr/bin/taskset", "-pc", cpus, tid)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD);
        command.environment().clear();
        final Process process = command.start();
        try {
            if (!process.waitFor(2, TimeUnit.SECONDS) || process.exitValue() != 0
                    || !requested.equals(allowed(SELF))) {
                throw new IOException("cannot apply the full NODE_HTTP_CPU_SET, check taskset and the cgroup CPU list");
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    static BitSet allowed(final Path task) throws IOException {
        for (final String line : Files.readAllLines(task.resolve("status"))) {
            if (line.startsWith("Cpus_allowed_list:")) {
                return parse(line.substring("Cpus_allowed_list:".length()).trim());
            }
        }
        throw new IOException("missing Cpus_allowed_list for " + task);
    }

    static BitSet parse(final String list) throws IOException {
        final BitSet cpus = new BitSet();
        for (final String part : list.split(",", -1)) {
            final var range = RANGE.matcher(part);
            if (!range.matches()) {
                throw new IOException("expected CPU numbers or ranges in NODE_HTTP_CPU_SET");
            }
            final int first = Integer.parseInt(range.group(1));
            final int last = range.group(2) == null ? first : Integer.parseInt(range.group(2));
            if (last < first) {
                throw new IOException("reversed CPU range in NODE_HTTP_CPU_SET");
            }
            cpus.set(first, last + 1);
        }
        return cpus;
    }
}
