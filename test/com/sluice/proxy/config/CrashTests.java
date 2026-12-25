package com.sluice.proxy.config;

import com.sluice.proxy.testing.T;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static com.sluice.proxy.config.ConfigTests.configFor;
import static com.sluice.proxy.config.JournalTests.withDir;

/** Kills a child JVM that applies updates, then reopens the journal as a restart would. */
public final class CrashTests {

    private static final String END = "<end of child output>";
    private static final long COMPACT_AFTER = 8192;

    private CrashTests() {
    }

    /** The child process: applies updates in a loop and prints each acknowledged version with a content hash. */
    public static final class Child {
        private Child() {
        }

        public static void main(String[] args) throws Exception {
            Path journal = Path.of(args[0]);
            long compactAfter = Long.parseLong(args[1]);
            if ("hold".equals(args[2])) {
                try (ConfigStore held = ConfigStore.open(journal, configFor(0))) {
                    say("ready " + held.current().version());
                    System.in.readAllBytes();
                }
                return;
            }
            try (ConfigStore store = ConfigStore.openWith(journal, configFor(0), compactAfter, new Tracing())) {
                say("ready");
                long expected = store.current().version();
                while (true) {
                    ConfigSnapshot next = store.update(expected, configFor(expected + 1).toJson());
                    expected = next.version();
                    say("ack " + expected + " " + sha256(next.toJson()));
                }
            }
        }

        static void say(String line) {
            System.out.println(line);
            System.out.flush();
        }
    }

    /** Prints each file operation before running it, so the parent can choose a moment to kill at. */
    static final class Tracing implements JournalFileOps {
        private final JournalFileOps real = JournalFileOps.system();

        @Override
        public void write(java.nio.channels.FileChannel channel, java.nio.ByteBuffer data, long position)
                throws IOException {
            Child.say("op write");
            real.write(channel, data, position);
        }

        @Override
        public void force(java.nio.channels.FileChannel channel) throws IOException {
            Child.say("op force");
            real.force(channel);
        }

        @Override
        public void truncate(java.nio.channels.FileChannel channel, long size) throws IOException {
            Child.say("op truncate");
            real.truncate(channel, size);
        }

        @Override
        public void replace(Path from, Path to) throws IOException {
            Child.say("op replace");
            real.replace(from, to);
        }
    }

    /** Reads the child's output on a thread; lines are also queued so the parent can wait for a moment. */
    static final class Output {
        final Process process;
        final List<String> all = Collections.synchronizedList(new ArrayList<>());
        final LinkedBlockingQueue<String> queue = new LinkedBlockingQueue<>();
        final Thread reader;

        Output(Process process) {
            this.process = process;
            this.reader = new Thread(() -> {
                try (BufferedReader r = new BufferedReader(
                        new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = r.readLine()) != null) {
                        all.add(line);
                        queue.add(line);
                    }
                } catch (IOException e) {
                    all.add("<read failed: " + e + ">");
                } finally {
                    queue.add(END);
                }
            }, "crash-test-reader");
            reader.start();
        }

        /** The next line, or null when nothing arrives within the timeout. Fails when the child has exited. */
        String next(long timeoutMs) throws InterruptedException {
            String line = queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (END.equals(line)) {
                throw new AssertionError("child exited before its moment; output:\n" + String.join("\n", all));
            }
            return line;
        }

        /** Kills the child and waits until its output is fully read. */
        void kill() throws Exception {
            process.destroyForcibly();
            process.waitFor(30, TimeUnit.SECONDS);
            reader.join(30_000);
            T.check(!reader.isAlive(), "output reader finished");
        }
    }

    public static void register() {
        T.test("crash: killed after 3 acknowledged updates", 120_000, () -> crashAt(0));
        T.test("crash: killed after 40 acknowledged updates", 120_000, () -> crashAt(1));
        T.test("crash: killed inside a force after 10 acknowledged updates", 120_000, () -> crashAt(2));
        T.test("crash: killed during the first compaction", 120_000, () -> crashAt(3));
        T.test("crash: killed during the third compaction", 120_000, () -> crashAt(4));
        T.test("crash: a live proxy holds the journal lock against another process", 60_000,
                CrashTests::otherProcessHoldsLock);
    }

    private static void crashAt(int scenario) throws Exception {
        withDir(dir -> {
            Path journal = dir.resolve("crash.journal");
            Output out = new Output(launch("run", journal, COMPACT_AFTER));
            try {
                awaitMoment(scenario, out);
            } finally {
                out.kill();
            }
            verifyAfterCrash(scenario, journal, out.all);
        });
    }

    private static void awaitMoment(int scenario, Output out) throws Exception {
        long deadline = System.nanoTime() + 60_000_000_000L;
        long acks = 0;
        int replaces = 0;
        while (System.nanoTime() < deadline) {
            String line = out.next(1000);
            if (line == null) {
                continue;
            }
            if (line.startsWith("ack ")) {
                acks++;
            } else if (line.equals("op replace")) {
                replaces++;
            }
            boolean fire = switch (scenario) {
                case 0 -> acks >= 3;
                case 1 -> acks >= 40;
                case 2 -> acks >= 10 && line.equals("op force");
                // The first replace creates the journal, so compactions start with the second.
                case 3 -> line.equals("op replace") && replaces >= 2;
                case 4 -> line.equals("op replace") && replaces >= 4;
                default -> throw new IllegalArgumentException("scenario " + scenario);
            };
            if (fire) {
                return;
            }
        }
        throw new AssertionError("scenario " + scenario + " did not reach its moment; output:\n"
                + String.join("\n", out.all));
    }

    private static void verifyAfterCrash(int scenario, Path journal, List<String> lines) throws Exception {
        TreeMap<Long, String> acks = new TreeMap<>();
        for (String line : lines) {
            if (line.startsWith("ack ")) {
                String[] parts = line.split(" ");
                acks.put(Long.parseLong(parts[1]), parts[2]);
            }
        }
        T.check(!acks.isEmpty(), "scenario " + scenario + ": the child acknowledged updates before the kill");
        long lastAck = acks.lastKey();
        long recovered;
        try (ConfigStore store = ConfigStore.open(journal, configFor(0))) {
            recovered = store.current().version();
            T.check(recovered >= lastAck, "scenario " + scenario + ": acknowledged version " + lastAck
                    + " was lost; the journal holds " + recovered);
            T.check(recovered <= lastAck + 1, "scenario " + scenario + ": more than one unacknowledged version ("
                    + recovered + " after acknowledged " + lastAck + ")");
            T.eq(configFor(recovered), store.current(), "scenario " + scenario + ": recovered content");

            List<ConfigJournal.Entry> entries = ConfigJournal.scan(journal).entries();
            long first = entries.get(0).version();
            for (ConfigJournal.Entry e : entries) {
                T.eq(configFor(e.version()), e.config(), "scenario " + scenario + ": record " + e.version());
            }
            for (var ack : acks.entrySet()) {
                long v = ack.getKey();
                T.eq(sha256(configFor(v).toJson()), ack.getValue(), "scenario " + scenario + ": hash of " + v);
                if (v >= first) {
                    T.check(entries.stream().anyMatch(e -> e.version() == v),
                            "scenario " + scenario + ": acknowledged version " + v + " is missing");
                }
            }
            store.update(recovered, configFor(recovered + 1).toJson());
        }
    }

    private static void otherProcessHoldsLock() throws Exception {
        withDir(dir -> {
            Path journal = dir.resolve("held.journal");
            Output out = new Output(launch("hold", journal, COMPACT_AFTER));
            try {
                for (String line = out.next(30_000); line == null || !line.startsWith("ready"); line = out.next(30_000)) {
                    T.check(line != null, "child reached ready");
                }
                IOException refused = T.throwsA(IOException.class,
                        () -> ConfigStore.open(journal, configFor(0)).close());
                T.check(refused.getMessage().contains("another process"), refused.getMessage());
            } finally {
                out.process.getOutputStream().close();
                out.process.waitFor(30, TimeUnit.SECONDS);
                out.kill();
            }
            try (ConfigStore store = ConfigStore.open(journal, configFor(0))) {
                T.eq(configFor(0), store.current(), "lock released when the holder exits");
            }
        });
    }

    private static Process launch(String mode, Path journal, long compactAfter) throws IOException {
        String exe = System.getProperty("os.name").toLowerCase().startsWith("windows") ? "java.exe" : "java";
        Path java = Path.of(System.getProperty("java.home"), "bin", exe);
        ProcessBuilder pb = new ProcessBuilder(java.toString(), "-cp", System.getProperty("java.class.path"),
                Child.class.getName(), journal.toString(), Long.toString(compactAfter), mode);
        pb.redirectErrorStream(true);
        return pb.start();
    }

    static String sha256(String text) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
