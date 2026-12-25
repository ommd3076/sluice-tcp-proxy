package com.sluice.proxy.protocol;

/**
 * Size limits for one HTTP message. {@code maxBody} applies to the decoded body.
 */
public record HttpLimits(int maxStartLine, int maxHeaderBytes, int maxHeaders, long maxBody) {

    public static final HttpLimits DEFAULT = new HttpLimits(8 * 1024, 32 * 1024, 100, 8L * 1024 * 1024);

    public HttpLimits {
        if (maxStartLine <= 0 || maxHeaderBytes <= 0 || maxHeaders <= 0 || maxBody < 0) {
            throw new IllegalArgumentException("limits must be positive");
        }
    }
}
