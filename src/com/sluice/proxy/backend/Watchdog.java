package com.sluice.proxy.backend;

import java.io.IOException;
import java.net.Socket;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Closes a socket when a time limit passes. Socket writes have no timeout of their own, so a write to a peer
 * that never reads is guarded: the socket is closed, which fails the blocked write.
 */
public final class Watchdog implements AutoCloseable {

    /** Cancels a guard once the guarded operation has finished. */
    public interface Guard {
        void cancel();
    }

    private final ScheduledThreadPoolExecutor executor;

    public Watchdog() {
        executor = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "sluice-watchdog");
            t.setDaemon(true);
            return t;
        });
        executor.setRemoveOnCancelPolicy(true);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    public Guard guard(Socket socket, long timeoutMs) throws IOException {
        try {
            ScheduledFuture<?> f = executor.schedule(() -> closeQuietly(socket), timeoutMs, TimeUnit.MILLISECONDS);
            return () -> f.cancel(false);
        } catch (RejectedExecutionException e) {
            throw new IOException("shutting down", e);
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
        try {
            executor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // already closed
        }
    }
}
