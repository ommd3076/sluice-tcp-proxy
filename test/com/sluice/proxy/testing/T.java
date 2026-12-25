package com.sluice.proxy.testing;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tiny test runner: registration, assertions, per-test timeout and leaked-thread detection.
 */
public final class T {

    public interface Body {
        void run() throws Exception;
    }

    /** Thrown by assertions; reported as a failed test. */
    static final class Failure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Failure(String message) {
            super(message);
        }
    }

    private static final long DEFAULT_TIMEOUT_MS = 20_000L;
    private static final long LEAK_GRACE_MS = 2_000L;

    private record Case(String name, long timeoutMs, Body body) {
    }

    private static final List<Case> CASES = new ArrayList<>();

    private T() {
    }

    public static void test(String name, Body body) {
        test(name, DEFAULT_TIMEOUT_MS, body);
    }

    public static void test(String name, long timeoutMs, Body body) {
        CASES.add(new Case(name, timeoutMs, body));
    }

    public static void check(boolean ok, String message) {
        if (!ok) {
            throw new Failure(message);
        }
    }

    public static void eq(Object expected, Object actual, String message) {
        boolean same = (expected instanceof byte[] e && actual instanceof byte[] a)
                ? Arrays.equals(e, a)
                : Objects.equals(expected, actual);
        if (!same) {
            throw new Failure(message + ": expected " + describe(expected) + " but was " + describe(actual));
        }
    }

    public static <X extends Throwable> X throwsA(Class<X> type, Body body) {
        try {
            body.run();
        } catch (Throwable t) {
            if (type.isInstance(t)) {
                return type.cast(t);
            }
            throw new Failure("expected " + type.getName() + " but got " + t);
        }
        throw new Failure("expected " + type.getName() + " but nothing was thrown");
    }

    public static void eventually(long timeoutMs, Callable<Boolean> cond, String message) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (true) {
            try {
                if (Boolean.TRUE.equals(cond.call())) {
                    return;
                }
            } catch (Exception e) {
                throw new Failure(message + ": condition threw " + e);
            }
            if (System.nanoTime() >= deadline) {
                throw new Failure(message + ": not true within " + timeoutMs + " ms");
            }
            Thread.onSpinWait();
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new Failure(message + ": interrupted");
            }
        }
    }

    public static int runAll() {
        return runAll(null);
    }

    /** Number of tests the last runAll call ran. */
    public static int lastRunCount() {
        return lastRun;
    }

    private static int lastRun;

    /** Runs registered tests whose name contains {@code filter} (all tests when null or empty). */
    public static int runAll(String filter) {
        int ran = 0;
        int failures = 0;
        for (Case c : CASES) {
            if (filter != null && !filter.isEmpty() && !c.name().contains(filter)) {
                continue;
            }
            ran++;
            String error = runOne(c);
            if (error == null) {
                System.out.println("PASS  " + c.name());
            } else {
                failures++;
                System.out.println("FAIL  " + c.name() + " : " + error);
            }
        }
        System.out.println("Summary: " + (ran - failures) + " passed, " + failures + " failed, " + ran + " run");
        lastRun = ran;
        return failures;
    }

    private static String runOne(Case c) {
        Set<Thread> before = liveThreads();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                c.body().run();
            } catch (Throwable t) {
                thrown.set(t);
            }
        }, "test-" + c.name());
        worker.setDaemon(true);
        worker.start();
        try {
            worker.join(c.timeoutMs());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "runner interrupted";
        }
        if (worker.isAlive()) {
            return "timed out after " + c.timeoutMs() + " ms";
        }
        if (thrown.get() != null) {
            return describeThrowable(thrown.get());
        }
        return leakedThreadsError(before, worker);
    }

    private static String leakedThreadsError(Set<Thread> before, Thread worker) {
        long deadline = System.nanoTime() + LEAK_GRACE_MS * 1_000_000L;
        List<Thread> leaked = new ArrayList<>();
        for (Thread t : liveThreads()) {
            if (!before.contains(t) && t != worker && !t.isDaemon()) {
                leaked.add(t);
            }
        }
        for (Thread t : leaked) {
            long left = (deadline - System.nanoTime()) / 1_000_000L;
            if (left > 0) {
                try {
                    t.join(left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        List<String> names = new ArrayList<>();
        for (Thread t : leaked) {
            if (t.isAlive()) {
                names.add(t.getName());
            }
        }
        return names.isEmpty() ? null : "leaked non-daemon threads " + names;
    }

    private static Set<Thread> liveThreads() {
        return new HashSet<>(Thread.getAllStackTraces().keySet());
    }

    private static String describeThrowable(Throwable t) {
        if (t instanceof Failure) {
            return t.getMessage();
        }
        StackTraceElement[] st = t.getStackTrace();
        String where = st.length > 0 ? " at " + st[0] : "";
        return t + where;
    }

    private static String describe(Object o) {
        if (o instanceof byte[] b) {
            return "byte[" + b.length + "]";
        }
        if (o instanceof Map<?, ?> m) {
            return m.toString();
        }
        return String.valueOf(o);
    }
}
