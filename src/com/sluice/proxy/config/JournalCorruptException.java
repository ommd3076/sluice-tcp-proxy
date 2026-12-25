package com.sluice.proxy.config;

import java.io.IOException;

/** The journal is damaged in a way that a torn write cannot explain. Startup is refused. */
public final class JournalCorruptException extends IOException {

    private static final long serialVersionUID = 1L;

    public JournalCorruptException(String message) {
        super(message);
    }
}
