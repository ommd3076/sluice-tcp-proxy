package com.sluice.proxy.config;

/** The expected version is no longer the current one. Nothing was changed. */
public final class VersionConflictException extends Exception {

    private static final long serialVersionUID = 1L;

    private final long expected;
    private final long actual;

    VersionConflictException(long expected, long actual) {
        super("expected version " + expected + " but the current version is " + actual);
        this.expected = expected;
        this.actual = actual;
    }

    public long expectedVersion() {
        return expected;
    }

    public long actualVersion() {
        return actual;
    }
}
