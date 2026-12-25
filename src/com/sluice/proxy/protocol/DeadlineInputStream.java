package com.sluice.proxy.protocol;

import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.TimeUnit;

/**
 * Socket input that ends a message read at an absolute deadline. Before each read the socket timeout is
 * set to the time left, capped at {@code maxReadTimeoutMs}. A read that runs past the deadline, or past the
 * per-read cap, throws {@link HttpProtocolException} with status 408.
 */
public final class DeadlineInputStream extends InputStream {

    private final Socket socket;
    private final long deadlineNanos;
    private final int maxReadTimeoutMs;

    public DeadlineInputStream(Socket socket, long deadlineNanos, int maxReadTimeoutMs) {
        if (maxReadTimeoutMs <= 0) {
            throw new IllegalArgumentException("maxReadTimeoutMs must be positive");
        }
        this.socket = socket;
        this.deadlineNanos = deadlineNanos;
        this.maxReadTimeoutMs = maxReadTimeoutMs;
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n == -1 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        long left = deadlineNanos - System.nanoTime();
        if (left <= 0) {
            throw new HttpProtocolException(408, "request deadline passed");
        }
        long leftMs = TimeUnit.NANOSECONDS.toMillis(left) + 1;
        socket.setSoTimeout((int) Math.max(1, Math.min(maxReadTimeoutMs, leftMs)));
        try {
            return socket.getInputStream().read(b, off, len);
        } catch (SocketTimeoutException e) {
            throw new HttpProtocolException(408, "read timed out");
        }
    }
}
