package com.sluice.proxy.config;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * The current runtime config. An update is validated, appended and forced to the journal, then swapped in,
 * then acknowledged, all under one lock. Readers take one volatile read and never block.
 */
public final class ConfigStore implements AutoCloseable {

    private final Object monitor = new Object();
    private final ConfigJournal journal;
    private final CopyOnWriteArrayList<Consumer<ConfigSnapshot>> listeners = new CopyOnWriteArrayList<>();
    private volatile ConfigSnapshot current;
    private boolean closed;

    private ConfigStore(ConfigJournal journal, ConfigSnapshot current) {
        this.journal = journal;
        this.current = current;
    }

    public static ConfigStore inMemory(ConfigSnapshot initial) {
        return new ConfigStore(null, Objects.requireNonNull(initial, "initial"));
    }

    /** Opens the journal at {@code file}, replays it and starts with {@code initialIfEmpty} when it has no records. */
    public static ConfigStore open(Path file, ConfigSnapshot initialIfEmpty) throws IOException {
        return openWith(file, initialIfEmpty, ConfigJournal.DEFAULT_COMPACT_AFTER, JournalFileOps.system());
    }

    static ConfigStore openWith(Path file, ConfigSnapshot initialIfEmpty, long compactAfterBytes,
            JournalFileOps ops) throws IOException {
        Objects.requireNonNull(file, "file");
        Objects.requireNonNull(initialIfEmpty, "initialIfEmpty");
        ConfigJournal journal = ConfigJournal.open(file, initialIfEmpty, compactAfterBytes, ops);
        return new ConfigStore(journal, journal.latest());
    }

    public ConfigSnapshot current() {
        return current;
    }

    /**
     * Applies {@code json} as version {@code expectedVersion + 1}. Throws {@link VersionConflictException} when the
     * current version is not {@code expectedVersion}, {@link ConfigException} when the document is invalid, and
     * {@link IOException} when the journal cannot be written; in every case nothing changes.
     */
    public ConfigSnapshot update(long expectedVersion, String json)
            throws ConfigException, VersionConflictException, IOException {
        synchronized (monitor) {
            if (closed) {
                throw new IllegalStateException("config store is closed");
            }
            ConfigSnapshot before = current;
            if (before.version() != expectedVersion) {
                throw new VersionConflictException(expectedVersion, before.version());
            }
            ConfigSnapshot next = ConfigSnapshot.fromJson(expectedVersion + 1, json);
            if (journal != null) {
                journal.append(next);
            }
            current = next;
            if (journal != null) {
                journal.compactIfLarger(next);
            }
            for (Consumer<ConfigSnapshot> listener : listeners) {
                try {
                    listener.accept(next);
                } catch (RuntimeException e) {
                    System.err.println("config listener failed: " + e);
                }
            }
            return next;
        }
    }

    /** Called in version order after each swap, while the update lock is held: a listener must not update. */
    public void onChange(Consumer<ConfigSnapshot> listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
    }

    @Override
    public void close() throws IOException {
        synchronized (monitor) {
            if (closed) {
                return;
            }
            closed = true;
            if (journal != null) {
                journal.close();
            }
        }
    }
}
