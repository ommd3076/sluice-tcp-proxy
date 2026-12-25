package com.sluice.proxy.config;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32C;

/**
 * The append-only file behind {@link ConfigStore}. Layout: 8-byte magic, 4-byte format version, then records of
 * 4-byte length, 4-byte CRC32C (over the length and the payload) and a UTF-8 JSON payload
 * {@code {"version":N,"config":{...}}}. Versions run by exactly 1 after the first record.
 */
final class ConfigJournal implements AutoCloseable {

    static final byte[] MAGIC = "SLUICFG1".getBytes(StandardCharsets.US_ASCII);
    static final int FORMAT_VERSION = 1;
    static final int HEADER_LENGTH = MAGIC.length + 4;
    static final int RECORD_HEADER = 8;
    static final int MAX_PAYLOAD = 1 << 20;
    static final long DEFAULT_COMPACT_AFTER = 1L << 20;

    record Entry(long version, ConfigSnapshot config) {
    }

    /** The result of reading a journal without changing it. goodLength is where a torn tail starts. */
    record Scan(List<Entry> entries, long goodLength, boolean tornTail) {
    }

    private record Decoded(Entry entry, int end) {
    }

    private final Path path;
    private final JournalFileOps ops;
    private final long compactAfter;
    private final JournalLock lock;
    private FileChannel channel;
    private long length;
    private boolean broken;
    private ConfigSnapshot latest;

    private ConfigJournal(Path path, JournalFileOps ops, long compactAfter, JournalLock lock) {
        this.path = path;
        this.ops = ops;
        this.compactAfter = compactAfter;
        this.lock = lock;
    }

    /** Locks the journal, replays it, cuts a torn tail and writes the initial record into an empty journal. */
    static ConfigJournal open(Path file, ConfigSnapshot initial, long compactAfter, JournalFileOps ops)
            throws IOException {
        Path path = file.toAbsolutePath();
        JournalLock lock = JournalLock.acquire(path.resolveSibling(path.getFileName() + ".lock"));
        ConfigJournal j = new ConfigJournal(path, ops, compactAfter, lock);
        try {
            Files.deleteIfExists(tempPath(path));
            Scan scan = scan(path);
            if (scan.goodLength() == 0) {
                j.create(initial);
            } else {
                j.channel = openChannel(path);
                if (scan.tornTail()) {
                    ops.truncate(j.channel, scan.goodLength());
                    ops.force(j.channel);
                }
                j.length = scan.goodLength();
                j.latest = scan.entries().get(scan.entries().size() - 1).config();
            }
            return j;
        } catch (IOException | RuntimeException e) {
            try {
                j.close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    /**
     * Creates the journal through a forced temp file and an atomic move. A crash therefore never leaves a journal
     * whose first record is incomplete, and a bad first record always means damage.
     */
    private void create(ConfigSnapshot initial) throws IOException {
        byte[] bytes = concat(header(), record(initial));
        writeTemp(bytes);
        ops.replace(tempPath(path), path);
        forceDirectory(path.getParent());
        channel = openChannel(path);
        length = bytes.length;
        latest = initial;
    }

    private void writeTemp(byte[] bytes) throws IOException {
        try (FileChannel t = FileChannel.open(tempPath(path), StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ops.write(t, ByteBuffer.wrap(bytes), 0);
            ops.force(t);
        }
    }

    private static FileChannel openChannel(Path path) throws IOException {
        return FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    ConfigSnapshot latest() {
        return latest;
    }

    void append(ConfigSnapshot next) throws IOException {
        commit(record(next), length);
        latest = next;
    }

    /** After an update is durable: rewrites the file as its single latest record once it is past the limit. */
    void compactIfLarger(ConfigSnapshot current) {
        if (broken || length <= compactAfter) {
            return;
        }
        byte[] bytes = concat(header(), record(current));
        Path tmp = tempPath(path);
        try {
            writeTemp(bytes);
        } catch (IOException e) {
            warn("compaction skipped, the journal keeps its records", e);
            deleteQuietly(tmp);
            return;
        }
        try {
            // Windows cannot replace a file that this process has open, so the channel is closed for the move.
            channel.close();
        } catch (IOException e) {
            broken = true;
            warn("compaction failed and the journal is closed for updates", e);
            return;
        }
        boolean replaced = false;
        try {
            ops.replace(tmp, path);
            replaced = true;
        } catch (IOException e) {
            warn("compaction skipped, the journal keeps its records", e);
            deleteQuietly(tmp);
        }
        try {
            channel = openChannel(path);
        } catch (IOException e) {
            broken = true;
            warn("the journal could not be reopened after compaction", e);
            return;
        }
        if (replaced) {
            length = bytes.length;
            try {
                forceDirectory(path.getParent());
            } catch (IOException e) {
                warn("the directory entry of the compacted journal was not forced", e);
            }
        }
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        try {
            if (channel != null) {
                channel.close();
            }
        } catch (IOException e) {
            first = e;
        }
        try {
            lock.close();
        } catch (IOException e) {
            if (first == null) {
                first = e;
            } else {
                first.addSuppressed(e);
            }
        }
        if (first != null) {
            throw first;
        }
    }

    /** Writes, then forces. On failure the file is cut back to {@code at}; if that fails too, the journal is broken. */
    private void commit(byte[] bytes, long at) throws IOException {
        if (broken) {
            throw new IOException("config journal is unusable after a failed write; restart the proxy to recover");
        }
        try {
            ops.write(channel, ByteBuffer.wrap(bytes), at);
            ops.force(channel);
        } catch (IOException e) {
            try {
                ops.truncate(channel, at);
                ops.force(channel);
            } catch (IOException rollback) {
                broken = true;
                e.addSuppressed(rollback);
            }
            throw e;
        }
        length = at + bytes.length;
    }

    static Scan scan(Path path) throws IOException {
        if (!Files.exists(path)) {
            return new Scan(List.of(), 0, false);
        }
        byte[] b = Files.readAllBytes(path);
        if (b.length == 0) {
            return new Scan(List.of(), 0, false);
        }
        if (b.length < HEADER_LENGTH) {
            throw new JournalCorruptException("config journal " + path + " has a cut-short header ("
                    + b.length + " bytes); refusing to start");
        }
        for (int i = 0; i < MAGIC.length; i++) {
            if (b[i] != MAGIC[i]) {
                throw new JournalCorruptException("config journal " + path + " has a wrong magic; refusing to start");
            }
        }
        int format = ByteBuffer.wrap(b, MAGIC.length, 4).getInt();
        if (format != FORMAT_VERSION) {
            throw new JournalCorruptException("config journal " + path + " has format " + format
                    + ", this proxy reads format " + FORMAT_VERSION);
        }
        List<Entry> entries = new ArrayList<>();
        int pos = HEADER_LENGTH;
        boolean torn = false;
        while (pos < b.length) {
            Decoded d = decodeAt(b, pos);
            if (d == null) {
                if (validRecordAfter(b, pos + 1)) {
                    throw new JournalCorruptException("config journal " + path + " has a damaged record at offset "
                            + pos + " followed by valid records; refusing to start");
                }
                torn = true;
                break;
            }
            entries.add(d.entry());
            pos = d.end();
        }
        if (entries.isEmpty()) {
            throw new JournalCorruptException("config journal " + path
                    + " has no readable first record; refusing to start");
        }
        for (int i = 1; i < entries.size(); i++) {
            long before = entries.get(i - 1).version();
            long now = entries.get(i).version();
            if (now != before + 1) {
                throw new JournalCorruptException("config journal " + path + " has version " + now
                        + " after version " + before + "; expected " + (before + 1) + ". Refusing to start");
            }
        }
        return new Scan(entries, pos, torn);
    }

    private static boolean validRecordAfter(byte[] b, int from) {
        for (int q = from; q + RECORD_HEADER <= b.length; q++) {
            if (decodeAt(b, q) != null) {
                return true;
            }
        }
        return false;
    }

    private static Decoded decodeAt(byte[] b, int pos) {
        if (pos < 0 || pos + RECORD_HEADER > b.length) {
            return null;
        }
        ByteBuffer bb = ByteBuffer.wrap(b);
        long len = Integer.toUnsignedLong(bb.getInt(pos));
        if (len == 0 || len > MAX_PAYLOAD || pos + RECORD_HEADER + len > b.length) {
            return null;
        }
        int n = (int) len;
        long stored = Integer.toUnsignedLong(bb.getInt(pos + 4));
        CRC32C crc = new CRC32C();
        crc.update(b, pos, 4);
        crc.update(b, pos + RECORD_HEADER, n);
        if (crc.getValue() != stored) {
            return null;
        }
        Entry e = decodePayload(b, pos + RECORD_HEADER, n);
        return e == null ? null : new Decoded(e, pos + RECORD_HEADER + n);
    }

    private static Entry decodePayload(byte[] b, int off, int n) {
        try {
            String text = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(b, off, n)).toString();
            if (!(Json.parse(text) instanceof Map<?, ?> m) || m.size() != 2) {
                return null;
            }
            if (!(m.get("version") instanceof Long version) || version < 0) {
                return null;
            }
            if (!(m.get("config") instanceof Map<?, ?> config)) {
                return null;
            }
            return new Entry(version, ConfigSnapshot.fromMap(version, config));
        } catch (CharacterCodingException | JsonException | ConfigException e) {
            return null;
        }
    }

    static byte[] record(ConfigSnapshot s) {
        byte[] payload = ("{\"version\":" + s.version() + ",\"config\":" + s.toJson() + "}")
                .getBytes(StandardCharsets.UTF_8);
        if (payload.length > MAX_PAYLOAD) {
            throw new IllegalStateException("config record is larger than " + MAX_PAYLOAD + " bytes");
        }
        byte[] out = new byte[RECORD_HEADER + payload.length];
        ByteBuffer.wrap(out).putInt(0, payload.length);
        System.arraycopy(payload, 0, out, RECORD_HEADER, payload.length);
        CRC32C crc = new CRC32C();
        crc.update(out, 0, 4);
        crc.update(out, RECORD_HEADER, payload.length);
        ByteBuffer.wrap(out).putInt(4, (int) crc.getValue());
        return out;
    }

    private static byte[] header() {
        ByteBuffer b = ByteBuffer.allocate(HEADER_LENGTH);
        b.put(MAGIC).putInt(FORMAT_VERSION);
        return b.array();
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] out = new byte[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    static Path tempPath(Path journal) {
        return journal.resolveSibling(journal.getFileName() + ".compact");
    }

    /** Makes a new or replaced file durable. Windows cannot open a directory as a channel, so it is skipped there. */
    static void forceDirectory(Path dir) throws IOException {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (AccessDeniedException e) {
            // Windows refuses to open a directory, so the directory entry is left to the file system there.
        }
    }

    private void deleteQuietly(Path p) {
        try {
            Files.deleteIfExists(p);
        } catch (IOException e) {
            warn("could not delete " + p, e);
        }
    }

    private static void warn(String what, Exception e) {
        System.err.println("config journal: " + what + ": " + e);
    }
}
