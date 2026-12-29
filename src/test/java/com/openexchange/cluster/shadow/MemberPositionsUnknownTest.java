// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.PrunerSeams;
import com.openexchange.cluster.SnapshotLogPruner;
import io.aeron.archive.client.AeronArchive;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** A leader whose consensus module does not answer: said at once, and nothing is purged on it. */
public class MemberPositionsUnknownTest {

    @Test(timeout = 120_000)
    public void aQuestionWithoutAnAnswerIsNamedAndPurgesNothing() throws Exception {
        try (FloorRig rig = new FloorRig()) {
            final AtomicBoolean answers = new AtomicBoolean(true);
            final AtomicBoolean pass = new AtomicBoolean();
            final SnapshotLogPruner p = PrunerSeams.leaderThatHears(new SnapshotLogPruner(rig.clusterDir,
                    new AeronArchive.Context().aeronDirectoryName(rig.rig.fixture.aeronDirectoryName())
                            .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"), 0, () -> true)
                    .wake(() -> pass.getAndSet(false)), FloorRig.LOG_BYTES, answers::get);
            p.start();
            try {
                Thread.sleep(500);
                assertNull(p.lastError());
                answers.set(false);
                await("the problem", () -> p.lastError() != null);
                assertTrue(p.lastError(), p.lastError().matches("member positions unknown for \\d{1,3} ms: .*"));
                await("the time to run on", () -> p.lastError().matches("member positions unknown for \\d{4} ms: .*"));
                pass.set(true);
                await("a pass", () -> p.prunesRun() == 1);
                assertEquals("every position it heard before would allow a purge", 0, rig.logStart());
                assertEquals(0, p.lastAppliedFloor());
                answers.set(true);
                await("the log to be purged", () -> rig.logStart() > 0);
                await("no problem", () -> p.lastError() == null);
            } finally {
                PrunerSeams.stopped(p);
            }
        }
    }

    private static void await(final String what, final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + 20_000_000_000L;
        while (!done.getAsBoolean()) {
            assertTrue("timed out: " + what, System.nanoTime() - deadline < 0);
            Thread.sleep(10);
        }
    }
}
