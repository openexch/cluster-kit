// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/** One owner for startup pull clients. The service waits until cleanup completes. */
final class RecoveryWorker {
    private RecoveryWorker() { }

    static <T> T run(final String threadName, final Function<BooleanSupplier, T> pull) {
        final AtomicBoolean active = new AtomicBoolean(true);
        final FutureTask<T> task = new FutureTask<>(() -> pull.apply(active::get));
        final Thread worker = new Thread(task, threadName);
        worker.setDaemon(true);
        worker.start();
        boolean interrupted = false;
        try {
            worker.join();
            return task.get();
        } catch (final InterruptedException stop) {
            interrupted = true;
            throw new IllegalStateException("Startup shadow pull interrupted", stop);
        } catch (final ExecutionException failed) {
            final Throwable cause = failed.getCause();
            if (cause instanceof Error error) {
                throw error;
            }
            if (cause instanceof RuntimeException failure) {
                throw failure;
            }
            throw new IllegalStateException("Startup shadow pull failed", cause);
        } finally {
            // Never close a client's resources from the waiting thread or race a later restore.
            active.set(false);
            while (worker.isAlive()) {
                try {
                    worker.join();
                } catch (final InterruptedException stop) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
