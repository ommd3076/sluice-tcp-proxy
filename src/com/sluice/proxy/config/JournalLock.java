package com.sluice.proxy.config;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * An exclusive lock on a separate .lock file beside the journal. The journal itself is never locked,
 * so compaction can replace it on Windows.
 */
final class JournalLock implements AutoCloseable {

    private final Path path;
    private final FileChannel channel;
    private final FileLock lock;

    private JournalLock(Path path, FileChannel channel, FileLock lock) {
        this.path = path;
        this.channel = channel;
        this.lock = lock;
    }

    static JournalLock acquire(Path lockFile) throws IOException {
        FileChannel ch = FileChannel.open(lockFile, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        boolean acquired = false;
        try {
            FileLock l;
            try {
                l = ch.tryLock();
            } catch (OverlappingFileLockException e) {
                throw new IOException("config journal " + lockFile + " is already open in this JVM", e);
            }
            if (l == null) {
                throw new IOException("config journal " + lockFile + " is held by another process; "
                        + "stop that proxy or use another journal file");
            }
            acquired = true;
            return new JournalLock(lockFile, ch, l);
        } finally {
            if (!acquired) {
                ch.close();
            }
        }
    }

    @Override
    public void close() throws IOException {
        try {
            lock.release();
        } finally {
            channel.close();
        }
    }

    @Override
    public String toString() {
        return "JournalLock[" + path + "]";
    }
}
