package com.sluice.proxy;

import com.sluice.proxy.testing.T;

import java.lang.reflect.Method;

/**
 * Entry point for every suite. Usage: AllTests [name-filter]. Exits 1 on any failure or when no test ran.
 */
public final class AllTests {

    private static final String[] SUITES = {
            "com.sluice.proxy.protocol.ParserTests",
            "com.sluice.proxy.config.JsonTests",
            "com.sluice.proxy.config.ConfigTests",
            "com.sluice.proxy.config.JournalTests",
            "com.sluice.proxy.config.CrashTests",
            "com.sluice.proxy.qos.TokenBucketTests",
            "com.sluice.proxy.qos.PacerTests",
            "com.sluice.proxy.scheduling.WfqTests",
            "com.sluice.proxy.cache.CacheTests",
            "com.sluice.proxy.backend.PoolTests",
            "com.sluice.proxy.core.ServerTests",
            "com.sluice.proxy.core.AdminTests",
            "com.sluice.proxy.core.AcidTests",
    };

    private AllTests() {
    }

    public static void main(String[] args) throws Exception {
        String filter = args.length > 0 ? args[0] : null;
        for (String name : SUITES) {
            loadSuite(name);
        }
        int failures = T.runAll(filter);
        if (T.lastRunCount() == 0) {
            System.out.println("No test matched" + (filter == null ? "" : " filter '" + filter + "'"));
            failures++;
        }
        System.exit(failures == 0 ? 0 : 1);
    }

    private static void loadSuite(String className) {
        try {
            Class<?> suite = Class.forName(className);
            Method register = suite.getMethod("register");
            register.invoke(null);
        } catch (ClassNotFoundException e) {
            T.test("suite missing: " + className, () -> {
                throw new AssertionError("suite class not found: " + className);
            });
        } catch (ReflectiveOperationException e) {
            T.test("suite broken: " + className, () -> {
                throw new AssertionError("cannot register " + className + ": " + e);
            });
        }
    }
}
