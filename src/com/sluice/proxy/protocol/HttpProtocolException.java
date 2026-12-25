package com.sluice.proxy.protocol;

import java.io.IOException;

/**
 * A message that breaks HTTP/1.1 rules, or a request that ran out of time. {@link #status()} is the
 * response status the peer should receive.
 */
public final class HttpProtocolException extends IOException {

    private static final long serialVersionUID = 1L;

    private final int status;

    public HttpProtocolException(int status, String message) {
        super(message);
        this.status = status;
    }

    public int status() {
        return status;
    }
}
