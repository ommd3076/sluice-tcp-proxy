package com.sluice.proxy.config;

import com.sluice.proxy.testing.T;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.sluice.proxy.config.ConfigTests.configFor;
import static com.sluice.proxy.config.ConfigTests.deleteTree;

public final class JournalTests {

    private JournalTests() {
    }

    /** Real file operations with one-shot or counted injected failures, and a log of the calls in order. */
    static final class FaultyOps implements JournalFileOps {
        private final JournalFileOps real = JournalFileOps.system();
        final List<String> events = new ArrayList<>();
        int failWrites;
        int failWritesAfterWriting;
        int failForces;
        int failTruncates;
        int failReplaces;

        @Override
        public void write(FileChannel channel, ByteBuffer data, long position) throws IOException {
            events.add("write");
            if (failWrites > 0) {
                failWrites--;
                throw new IOException("injected write failure");
            }
            real.write(channel, data, position);
            if (failWritesAfterWriting > 0) {
                failWritesAfterWriting--;
                throw new IOException("injected failure after write");
            }
        }

        @Override
        public void force(FileChannel channel) throws IOException {
            events.add("force");
            if (failForces > 0) {
                failForces--;
                throw new IOException("injected force failure");
            }
            real.force(channel);
        }

        @Override
        public void truncate(FileChannel channel, long size) throws IOException {
            events.add("truncate");
            if (failTruncates > 0) {
                failTruncates--;
                throw new IOException("injected truncate failure");
            }
            real.truncate(channel, size);
        }

        @Override
        public void replace(Path from, Path to) throws IOException {
            events.add("replace");
            if (failReplaces > 0) {
                failReplaces--;
                throw new IOException("injected replace failure");
            }
            real.replace(from, to);
        }
    }

    /** Runs {@code body} with a fresh temporary directory that is removed afterwards. */
    interface InDir {
        void run(Path dir) throws Exception;
    }

    static void withDir(InDir body) throws Exception {
        Path dir = Files.createTempDirectory("sluice-journal-");
        try {
            body.run(dir);
        } finally {
            deleteTree(dir);
        }
    }

    public static void register() {
        T.test("journal: a new journal starts with magic, format and the initial record",
                () -> withDir(JournalTests::newJournalLayout));
        T.test("journal: reopening replays every update", () -> withDir(JournalTests::replay));
        T.test("journal: cut at every byte offset recovers the longest full prefix, and a cut first record refuses to start", 300_000,
                () -> withDir(JournalTests::truncationAtEveryOffset));
        T.test("journal: a flipped bit in a middle record refuses to start, at every byte", 300_000,
                () -> withDir(JournalTests::bitFlipInMiddleRecord));
        T.test("journal: a flipped bit in the last record is cut off as a torn tail", 300_000,
                () -> withDir(JournalTests::bitFlipInLastRecord));
        T.test("journal: a compacted journal with a damaged record refuses to start instead of using defaults", 300_000,
                () -> withDir(JournalTests::damagedOnlyRecord));
        T.test("journal: wrong magic or format version refuses to start", () -> withDir(JournalTests::badHeader));
        T.test("journal: versions must run by exactly one", () -> withDir(JournalTests::versionGap));
        T.test("journal: injected append failure keeps the old config and the file unchanged",
                () -> withDir(JournalTests::appendFailure));
        T.test("journal: each update is written and forced, in that order, before it returns",
                () -> withDir(JournalTests::forceBeforeAck));
        T.test("journal: injected force failure is rolled back by truncate and force",
                () -> withDir(JournalTests::forceFailure));
        T.test("journal: failed write and failed truncate refuse updates until restart",
                () -> withDir(JournalTests::truncateFailure));
        T.test("journal: failed force and failed rollback force refuse updates until restart",
                () -> withDir(JournalTests::forceRollbackFailure));
        T.test("journal: compaction keeps only the latest record", () -> withDir(JournalTests::compactionKeepsLatest));
        T.test("journal: a failed replace during compaction keeps every record and updates still work",
                () -> withDir(JournalTests::compactionReplaceFailure));
        T.test("journal: a compaction temp file left by a crash is removed at open",
                () -> withDir(JournalTests::staleTempFile));
        T.test("journal: past 1 MB the default limit compacts and reopening gives the latest version", 300_000,
                () -> withDir(JournalTests::defaultOneMegabyteCompaction));
        T.test("lock: a second open of the same journal in one JVM is refused with a clear message",
                () -> withDir(JournalTests::sameJvmLock));
    }

    static byte[] read(Path p) throws IOException {
        return Files.readAllBytes(p);
    }

    /** End offset of every record, read from the length fields of a well-formed journal. */
    static List<Long> recordEnds(byte[] b) {
        List<Long> ends = new ArrayList<>();
        int pos = ConfigJournal.HEADER_LENGTH;
        while (pos < b.length) {
            long len = Integer.toUnsignedLong(ByteBuffer.wrap(b).getInt(pos));
            pos += ConfigJournal.RECORD_HEADER + (int) len;
            ends.add((long) pos);
        }
        return ends;
    }

    /** A journal with five records: the initial one (version 0) and updates 1 to 4. */
    static Path fiveRecordJournal(Path dir) throws Exception {
        Path f = dir.resolve("five.journal");
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            for (long v = 1; v <= 4; v++) {
                s.update(v - 1, configFor(v).toJson());
            }
        }
        return f;
    }

    private static void newJournalLayout(Path dir) throws Exception {
        Path f = dir.resolve("layout.journal");
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            T.eq(configFor(0), s.current(), "initial config");
        }
        byte[] b = read(f);
        T.check(Arrays.equals(Arrays.copyOf(b, 8), ConfigJournal.MAGIC), "magic");
        T.eq(1, ByteBuffer.wrap(b, 8, 4).getInt(), "format version");
        T.eq(1, recordEnds(b).size(), "one record");
        T.eq(0L, ConfigJournal.scan(f).entries().get(0).version(), "record version");
    }

    private static void replay(Path dir) throws Exception {
        Path f = fiveRecordJournal(dir);
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            T.eq(configFor(4), s.current(), "replayed current");
        }
        List<ConfigJournal.Entry> entries = ConfigJournal.scan(f).entries();
        T.eq(5, entries.size(), "record count");
        for (int i = 0; i < 5; i++) {
            T.eq(configFor(i), entries.get(i).config(), "record " + i);
        }
    }

    private static void truncationAtEveryOffset(Path dir) throws Exception {
        Path src = fiveRecordJournal(dir);
        byte[] full = read(src);
        List<Long> ends = recordEnds(full);
        T.eq(5, ends.size(), "five records");
        Path work = dir.resolve("cut.journal");
        for (int t = 0; t <= full.length; t++) {
            Files.write(work, Arrays.copyOf(full, t));
            if (t > 0 && t < ends.get(0)) {
                byte[] before = read(work);
                JournalCorruptException e = T.throwsA(JournalCorruptException.class,
                        () -> ConfigStore.open(work, configFor(0)).close());
                T.check(e.getMessage().contains(t < ConfigJournal.HEADER_LENGTH ? "header" : "first record"), "offset " + t + ": " + e.getMessage());
                T.eq(before, read(work), "offset " + t + ": refused file is not modified");
                continue;
            }
            final int cut = t;
            long whole = ends.stream().filter(e -> e <= cut).count();
            long expectedVersion = Math.max(whole - 1, 0);
            long expectedLength = whole >= 1 ? ends.get((int) whole - 1) : ends.get(0);
            try (ConfigStore s = ConfigStore.open(work, configFor(0))) {
                T.eq(expectedVersion, s.current().version(), "offset " + t + ": version");
                T.eq(configFor(expectedVersion), s.current(), "offset " + t + ": content");
                s.update(expectedVersion, configFor(expectedVersion + 1).toJson());
            }
            T.check(read(work).length > expectedLength, "offset " + t + ": the update after recovery was written");
            Files.write(work, Arrays.copyOf(read(work), (int) expectedLength));
            try (ConfigStore s = ConfigStore.open(work, configFor(0))) {
                T.eq(expectedVersion, s.current().version(), "offset " + t + ": reopen after cut");
            }
            T.eq(expectedLength, (long) read(work).length, "offset " + t + ": length after recovery");
        }
    }

    private static void bitFlipInMiddleRecord(Path dir) throws Exception {
        Path src = fiveRecordJournal(dir);
        byte[] full = read(src);
        List<Long> ends = recordEnds(full);
        int start = (int) (long) ends.get(1);
        int stop = (int) (long) ends.get(2);
        Path work = dir.resolve("flip.journal");
        for (int i = start; i < stop; i++) {
            byte[] copy = full.clone();
            copy[i] ^= (byte) (1 << (i % 8));
            Files.write(work, copy);
            byte[] before = read(work);
            T.throwsA(JournalCorruptException.class, () -> ConfigStore.open(work, configFor(0)).close());
            T.eq(before, read(work), "byte " + i + ": refused file is not modified");
        }
    }

    private static void bitFlipInLastRecord(Path dir) throws Exception {
        Path src = fiveRecordJournal(dir);
        byte[] full = read(src);
        List<Long> ends = recordEnds(full);
        int start = (int) (long) ends.get(3);
        int stop = (int) (long) ends.get(4);
        Path work = dir.resolve("tail.journal");
        for (int i = start; i < stop; i++) {
            byte[] copy = full.clone();
            copy[i] ^= (byte) (1 << (i % 8));
            Files.write(work, copy);
            try (ConfigStore s = ConfigStore.open(work, configFor(0))) {
                T.eq(3L, s.current().version(), "byte " + i + ": last record dropped");
            }
            T.eq(ends.get(3), (long) read(work).length, "byte " + i + ": tail cut");
        }
    }

    private static void damagedOnlyRecord(Path dir) throws Exception {
        Path work = dir.resolve("only.journal");
        try (ConfigStore s = ConfigStore.openWith(work, configFor(0), 300, JournalFileOps.system())) {
            s.update(0, configFor(1).toJson());
        }
        byte[] full = read(work);
        T.eq(1, recordEnds(full).size(), "compacted to one record");
        for (int i = ConfigJournal.HEADER_LENGTH; i < full.length; i++) {
            byte[] copy = full.clone();
            copy[i] ^= (byte) (1 << (i % 8));
            Files.write(work, copy);
            T.throwsA(JournalCorruptException.class, () -> ConfigStore.open(work, configFor(0)).close());
            T.eq(copy, read(work), "byte " + i + ": refused file is not modified");
        }
    }

    private static void badHeader(Path dir) throws Exception {
        Path src = fiveRecordJournal(dir);
        byte[] full = read(src);
        Path work = dir.resolve("header.journal");
        byte[] wrongMagic = full.clone();
        wrongMagic[0] ^= 1;
        Files.write(work, wrongMagic);
        T.throwsA(JournalCorruptException.class, () -> ConfigStore.open(work, configFor(0)).close());
        byte[] wrongFormat = full.clone();
        wrongFormat[11] = 2;
        Files.write(work, wrongFormat);
        JournalCorruptException e = T.throwsA(JournalCorruptException.class,
                () -> ConfigStore.open(work, configFor(0)).close());
        T.check(e.getMessage().contains("format"), e.getMessage());
    }

    private static void versionGap(Path dir) throws Exception {
        Path work = dir.resolve("gap.journal");
        byte[] header = new byte[ConfigJournal.HEADER_LENGTH];
        System.arraycopy(ConfigJournal.MAGIC, 0, header, 0, ConfigJournal.MAGIC.length);
        ByteBuffer.wrap(header).putInt(ConfigJournal.MAGIC.length, ConfigJournal.FORMAT_VERSION);
        byte[] r0 = ConfigJournal.record(configFor(0));
        byte[] r2 = ConfigJournal.record(configFor(2));
        byte[] file = new byte[header.length + r0.length + r2.length];
        System.arraycopy(header, 0, file, 0, header.length);
        System.arraycopy(r0, 0, file, header.length, r0.length);
        System.arraycopy(r2, 0, file, header.length + r0.length, r2.length);
        Files.write(work, file);
        JournalCorruptException e = T.throwsA(JournalCorruptException.class,
                () -> ConfigStore.open(work, configFor(0)).close());
        T.check(e.getMessage().contains("expected 1"), e.getMessage());
    }

    private static void appendFailure(Path dir) throws Exception {
        Path f = dir.resolve("append.journal");
        FaultyOps ops = new FaultyOps();
        try (ConfigStore s = ConfigStore.openWith(f, configFor(0), ConfigJournal.DEFAULT_COMPACT_AFTER, ops)) {
            s.update(0, configFor(1).toJson());
            byte[] before = read(f);
            ops.failWrites = 1;
            T.throwsA(IOException.class, () -> s.update(1, configFor(2).toJson()));
            T.eq(1L, s.current().version(), "old config still active");
            T.eq(before, read(f), "file unchanged");
            s.update(1, configFor(2).toJson());
            T.eq(2L, s.current().version(), "next update works");
        }
    }

    private static void forceBeforeAck(Path dir) throws Exception {
        Path f = dir.resolve("order.journal");
        FaultyOps ops = new FaultyOps();
        try (ConfigStore s = ConfigStore.openWith(f, configFor(0), ConfigJournal.DEFAULT_COMPACT_AFTER, ops)) {
            for (long v = 1; v <= 3; v++) {
                ops.events.clear();
                s.update(v - 1, configFor(v).toJson());
                T.eq(List.of("write", "force"), ops.events, "calls before the acknowledgement of " + v);
            }
        }
    }

    private static void forceFailure(Path dir) throws Exception {
        Path f = dir.resolve("force.journal");
        FaultyOps ops = new FaultyOps();
        try (ConfigStore s = ConfigStore.openWith(f, configFor(0), ConfigJournal.DEFAULT_COMPACT_AFTER, ops)) {
            byte[] before = read(f);
            ops.failForces = 1;
            ops.events.clear();
            T.throwsA(IOException.class, () -> s.update(0, configFor(1).toJson()));
            T.eq(List.of("write", "force", "truncate", "force"), ops.events, "rollback order");
            T.eq(before, read(f), "record written before the failed force is removed");
            T.eq(0L, s.current().version(), "not acknowledged");
            s.update(0, configFor(1).toJson());
            T.eq(1L, s.current().version(), "next update works");
        }
    }

    private static void truncateFailure(Path dir) throws Exception {
        Path f = dir.resolve("truncate.journal");
        FaultyOps ops = new FaultyOps();
        try (ConfigStore s = ConfigStore.openWith(f, configFor(0), ConfigJournal.DEFAULT_COMPACT_AFTER, ops)) {
            s.update(0, configFor(1).toJson());
            byte[] before = read(f);
            ops.failWritesAfterWriting = 1;
            ops.failTruncates = 1;
            T.throwsA(IOException.class, () -> s.update(1, configFor(2).toJson()));
            T.check(read(f).length > before.length, "the failed record is still in the file");
            IOException refused = T.throwsA(IOException.class, () -> s.update(1, configFor(2).toJson()));
            T.check(refused.getMessage().contains("restart"), refused.getMessage());
            T.eq(1L, s.current().version(), "current stays at the last acknowledged version");
        }
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            // The failed record was complete on disk, so it may survive as one unacknowledged version.
            long v = s.current().version();
            T.check(v == 1 || v == 2, "restart version " + v + " is the acknowledged one or the one after it");
            T.eq(configFor(v), s.current(), "restart content");
        }
    }

    private static void forceRollbackFailure(Path dir) throws Exception {
        Path f = dir.resolve("double.journal");
        FaultyOps ops = new FaultyOps();
        try (ConfigStore s = ConfigStore.openWith(f, configFor(0), ConfigJournal.DEFAULT_COMPACT_AFTER, ops)) {
            ops.failForces = 2;
            T.throwsA(IOException.class, () -> s.update(0, configFor(1).toJson()));
            IOException refused = T.throwsA(IOException.class, () -> s.update(0, configFor(1).toJson()));
            T.check(refused.getMessage().contains("restart"), refused.getMessage());
            T.eq(0L, s.current().version(), "not acknowledged");
        }
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            T.eq(0L, s.current().version(), "restart keeps the old version");
        }
    }

    private static void compactionKeepsLatest(Path dir) throws Exception {
        Path f = dir.resolve("compact.journal");
        FaultyOps ops = new FaultyOps();
        try (ConfigStore s = ConfigStore.openWith(f, configFor(0), 300, ops)) {
            for (long v = 1; v <= 5; v++) {
                s.update(v - 1, configFor(v).toJson());
                List<ConfigJournal.Entry> entries = ConfigJournal.scan(f).entries();
                T.eq(1, entries.size(), "one record after update " + v);
                T.eq(v, entries.get(0).version(), "latest record after update " + v);
            }
            T.check(ops.events.contains("replace"), "compaction used an atomic replace");
        }
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            T.eq(configFor(5), s.current(), "reopen after compaction");
        }
    }

    private static void compactionReplaceFailure(Path dir) throws Exception {
        Path f = dir.resolve("compact-fail.journal");
        FaultyOps ops = new FaultyOps();
        try (ConfigStore s = ConfigStore.openWith(f, configFor(0), 300, ops)) {
            ops.failReplaces = 1;
            s.update(0, configFor(1).toJson());
            T.eq(2, ConfigJournal.scan(f).entries().size(), "both records kept");
            T.eq(1L, s.current().version(), "update acknowledged");
            s.update(1, configFor(2).toJson());
            T.eq(1, ConfigJournal.scan(f).entries().size(), "compaction succeeds on the next update");
        }
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            T.eq(configFor(2), s.current(), "reopen");
        }
    }

    private static void staleTempFile(Path dir) throws Exception {
        Path f = fiveRecordJournal(dir);
        Path tmp = ConfigJournal.tempPath(f);
        Files.write(tmp, read(f));
        try (ConfigStore s = ConfigStore.open(f, configFor(0))) {
            T.eq(4L, s.current().version(), "journal intact");
        }
        T.check(!Files.exists(tmp), "stale temp file removed");

        // A crash while the journal was being created leaves only a partial temp file.
        Path fresh = dir.resolve("fresh.journal");
        Files.write(ConfigJournal.tempPath(fresh), Arrays.copyOf(read(f), 20));
        try (ConfigStore s = ConfigStore.open(fresh, configFor(7))) {
            T.eq(configFor(7), s.current(), "created after an interrupted creation");
        }
    }

    private static void defaultOneMegabyteCompaction(Path dir) throws Exception {
        Path f = dir.resolve("big.journal");
        long limit = 1L << 20;
        long previous = 0;
        long version = 0;
        boolean compacted = false;
        try (ConfigStore s = ConfigStore.open(f, big(0))) {
            previous = Files.size(f);
            for (version = 1; version <= 5000 && !compacted; version++) {
                s.update(version - 1, big(version).toJson());
                long now = Files.size(f);
                if (now < previous) {
                    compacted = true;
                    T.check(previous + ConfigJournal.record(big(version)).length > limit,
                            "compaction ran only after the journal passed 1 MB");
                    T.eq(1, ConfigJournal.scan(f).entries().size(), "one record after compaction");
                    T.check(now < limit, "smaller after compaction");
                }
                previous = now;
            }
        }
        T.check(compacted, "no compaction observed");
        long last = version - 1;
        try (ConfigStore s = ConfigStore.open(f, big(0))) {
            T.eq(last, s.current().version(), "reopen version");
            T.eq(big(last), s.current(), "reopen content");
        }
    }

    /** A config with 64 backends, so that a journal grows past 1 MB after a few hundred updates. */
    static ConfigSnapshot big(long v) {
        ConfigSnapshot c = configFor(v);
        List<String> backends = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            backends.add("10.1." + (i / 250) + "." + (i % 250 + 1) + ":" + (10000 + i));
        }
        return new ConfigSnapshot(v, c.bucketCapacity(), c.bucketRefillPerSec(), c.maxClients(),
                c.leakIntervalMs(), c.weightHigh(), c.weightNormal(), c.weightLow(), c.queueCapacity(),
                c.cacheTtlMs(), c.cacheMaxEntries(), c.cacheMaxBytes(), c.cacheMaxEntryBytes(),
                c.connectTimeoutMs(), c.readTimeoutMs(), c.requestTimeoutMs(), c.clientHeadTimeoutMs(),
                c.healthIntervalMs(), c.healthFailures(), c.healthSuccesses(), c.healthPath(),
                c.trustClientIdHeader(), backends);
    }

    private static void sameJvmLock(Path dir) throws Exception {
        Path f = dir.resolve("locked.journal");
        try (ConfigStore first = ConfigStore.open(f, configFor(0))) {
            IOException e = T.throwsA(IOException.class, () -> ConfigStore.open(f, configFor(0)).close());
            T.check(e.getMessage().contains("already open in this JVM"), e.getMessage());
            T.eq(configFor(0), first.current(), "first store unaffected");
        }
        try (ConfigStore again = ConfigStore.open(f, configFor(0))) {
            T.eq(configFor(0), again.current(), "reopen after close");
        }
    }
}
