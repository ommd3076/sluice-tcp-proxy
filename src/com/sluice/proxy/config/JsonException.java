package com.sluice.proxy.config;

/** Thrown by {@link Json#parse} for any text that is not strict JSON. */
public final class JsonException extends Exception {

    private static final long serialVersionUID = 1L;

    public JsonException(String message) {
        super(message);
    }
}
