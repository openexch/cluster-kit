// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class NodeHttpAffinityTest {
    private static final Path SELF = Path.of("/proc/thread-self");

    @Test
    public void cpuListsAllowOnlyNumbersAndOrderedRanges() throws Exception {
        assertEquals(NodeHttpAffinity.parse("0,2,3,4,6"), NodeHttpAffinity.parse("0,2-4,6"));
        for (final String bad : new String[]{"", " ", "-1", "2-", "0,,1", "3-2", "1,", "0-999999999", "all"}) {
            assertThrows(bad, IOException.class, () -> NodeHttpAffinity.parse(bad));
        }
    }

    @Test
    public void dispatcherAndWorkersStayOffTheEngineCore() throws Exception {
        final int engine = NodeHttpAffinity.allowed(SELF).nextSetBit(0);
        final Path siblings = Path.of("/sys/devices/system/cpu/cpu" + engine + "/topology/thread_siblings_list");
        final String http = System.getenv("NODE_HTTP_CPU_SET");
        assertNotNull("test JVM needs an isolated HTTP CPU set", http);
        final ProcessBuilder child = new ProcessBuilder("/usr/bin/taskset", "-c", Integer.toString(engine),
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), NodeHttpAffinityTest.class.getName(),
                Integer.toString(engine), http, siblings.toString());
        child.environment().put("TRANSPORT_IDLE_MODE", "busy_spin");
        child.environment().put("CPU_SET", Integer.toString(engine));
        child.environment().remove("NODE_HTTP_CPU_SET");
        final Process process = child.redirectErrorStream(true).start();
        try {
            assertTrue("child timed out", process.waitFor(20, TimeUnit.SECONDS));
            final String output = new String(process.getInputStream().readAllBytes(),
                    java.nio.charset.StandardCharsets.UTF_8);
            assertEquals(output, 0, process.exitValue());
            System.out.print(output);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    /** Run in an isolated JVM. Only the child is launched with a restricted engine mask. */
    public static void main(final String[] args) throws Exception {
        final BitSet engine = NodeHttpAffinity.parse(args[0]);
        final BitSet http = NodeHttpAffinity.parse(args[1]);
        assertEquals(engine, NodeHttpAffinity.allowed(SELF));
        final AtomicReference<Thread> handler = new AtomicReference<>();
        final NodeEndpoint endpoint = new NodeEndpoint(() -> {
            handler.set(Thread.currentThread());
            return new NodeReadiness.Probe(true, true, "live");
        }, null);
        System.clearProperty("node.http.cpu.set");
        assertThrows(IOException.class, () -> endpoint.start(0));
        assertEquals(-1, endpoint.port());
        final BitSet siblings = NodeHttpAffinity.parse(Files.readString(Path.of(args[2])).trim());
        for (int i = siblings.nextSetBit(0); i >= 0; i = siblings.nextSetBit(i + 1)) {
            System.setProperty("node.http.cpu.set", Integer.toString(i));
            assertThrows("overlapping CPU " + i, IOException.class, () -> endpoint.start(0));
            assertEquals(-1, endpoint.port());
        }
        System.setProperty("node.http.cpu.set", args[1]);
        final Thread spin = Thread.ofPlatform().name("engine-spin").start(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                Thread.onSpinWait();
            }
        });
        try {
            endpoint.start(0);
            assertEquals(200, NodeEndpointProbeTest.get(endpoint.port(), "/health").status());
            assertTrue(handler.get().getName().startsWith("node-endpoint-http-"));
            assertTrue(handler.get().isDaemon());
            assertEquals(engine, NodeHttpAffinity.allowed(SELF));
            assertEquals(engine, NodeHttpAffinity.allowed(Path.of("/proc/self")));
            assertThreads("engine-spin", 1, engine);
            assertThreads("HTTP-Dispatcher", 1, http);
            assertThreads("node-endpoint-h", 4, http); // Linux comm is truncated to 15 bytes.
            System.out.println("engine " + engine + ", HTTP dispatcher and four workers " + http);
        } finally {
            spin.interrupt();
            spin.join();
            endpoint.stop();
        }
        assertEquals(engine, NodeHttpAffinity.allowed(SELF));
    }

    private static void assertThreads(final String name, final int count, final BitSet expected) throws IOException {
        int seen = 0;
        try (var tasks = Files.list(Path.of("/proc/self/task"))) {
            for (final Path task : tasks.toList()) {
                try {
                    if (Files.readString(task.resolve("comm")).trim().equals(name)) {
                        assertEquals(name, expected, NodeHttpAffinity.allowed(task));
                        seen++;
                    }
                } catch (final NoSuchFileException ignored) {
                    // An unrelated JVM thread can exit between listing and reading.
                }
            }
        }
        assertEquals(name, count, seen);
    }
}
