package com.sluice.proxy.config;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** The file operations the journal relies on. Tests replace them to inject failures and record their order. */
interface JournalFileOps {

    void write(FileChannel channel, ByteBuffer data, long position) throws IOException;

    void force(FileChannel channel) throws IOException;

    void truncate(FileChannel channel, long size) throws IOException;

    void replace(Path from, Path to) throws IOException;

    static JournalFileOps system() {
        return new JournalFileOps() {
            @Override
            public void write(FileChannel channel, ByteBuffer data, long position) throws IOException {
                long p = position;
                while (data.hasRemaining()) {
                    p += channel.write(data, p);
                }
            }

            @Override
            public void force(FileChannel channel) throws IOException {
                channel.force(true);
            }

            @Override
            public void truncate(FileChannel channel, long size) throws IOException {
                channel.truncate(size);
            }

            @Override
            public void replace(Path from, Path to) throws IOException {
                Files.move(from, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
        };
    }
}
