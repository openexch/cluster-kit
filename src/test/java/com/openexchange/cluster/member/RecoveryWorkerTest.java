// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.Test;

import static org.junit.Assert.*;

public class RecoveryWorkerTest {
    @Test(timeout = 5000)
    public void joinsSeparateOwnerBeforeReturning() {
        final Thread caller = Thread.currentThread();
        final Thread owner = RecoveryWorker.run("recovery", active -> Thread.currentThread());
        assertNotSame(caller, owner);
        assertFalse(owner.isAlive());
    }

    @Test(timeout = 5000)
    public void preservesFailure() {
        final IllegalStateException failure = new IllegalStateException("pull failed");
        assertSame(failure, assertThrows(IllegalStateException.class,
                () -> RecoveryWorker.run("recovery", active -> { throw failure; })));
    }

    @Test(timeout = 5000)
    public void interruptionWaitsForCleanupAndPreservesInterrupt() {
        final AtomicBoolean closed = new AtomicBoolean();
        try {
            final Thread caller = Thread.currentThread();
            assertThrows(IllegalStateException.class, () -> RecoveryWorker.run("recovery", active -> {
                caller.interrupt();
                while (active.getAsBoolean()) {
                    Thread.yield();
                }
                closed.set(true);
                return null;
            }));
            assertTrue(closed.get());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }
}
