// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import org.h2.tools.Server;
import org.junit.jupiter.api.Test;

/**
 * The pool factory: nothing connects when a pool is built, on any thread (it starts on its first borrow, so a service
 * boots with its database down), the settings' bounds as Hikari keeps them, the {@code hikaricp.*} meters on the
 * caller's registry, and {@link JdbcPools#apply} on a pool another builder sized.
 */
class JdbcPoolsTest {

    private static final String URL = "jdbc:h2:mem:jdbcpools;DB_CLOSE_DELAY=-1";

    static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @Test
    void thePoolHasTheSettingsBoundsAndTheHikariMetricsOnTheRegistry() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PoolSettings settings = new PoolSettings(3, Duration.ofSeconds(7), Duration.ofMinutes(20));
        try (HikariDataSource pool = JdbcPools.hikari("t-pool", URL, "sa", "", settings, registry)) {
            assertEquals(3, pool.getMaximumPoolSize());
            assertEquals(7_000, pool.getConnectionTimeout());
            assertEquals(Duration.ofMinutes(20).toMillis(), pool.getMaxLifetime());
            assertEquals("t-pool", pool.getPoolName());
            try (Connection c = pool.getConnection()) {
                assertTrue(c.isValid(2));
            }
            assertNotNull(registry.find("hikaricp.connections").tag("pool", "t-pool").gauge(),
                    "hikaricp.* metrics are on the caller's registry");
            assertNotNull(registry.find("hikaricp.connections.acquire").tag("pool", "t-pool").timer());
        }
    }

    @Test
    void theFiveArgumentFormBuildsAWorkingPool() throws Exception {
        try (HikariDataSource pool = JdbcPools.hikari(URL, "sa", "", PoolSettings.DEFAULTS, new SimpleMeterRegistry());
             Connection c = pool.getConnection()) {
            assertEquals(PoolSettings.DEFAULTS.maxConnections(), pool.getMaximumPoolSize());
            assertTrue(c.isValid(2));
        }
    }

    /** How long a built pool must stay quiet: a warm-up the build starts in the background connects well within it. */
    private static final Duration QUIET = Duration.ofSeconds(2);

    /**
     * A JDBC driver for {@code jdbc:counting:<url>}: it hands every connect to the driver of {@code jdbc:<url>} and
     * counts it, whichever thread connects. A check on the caller's thread right after the build cannot see a warm-up
     * the build started in the background (2026-11-11: one on a virtual thread passed every test here); this can.
     */
    static class CountingDriver implements Driver {

        private static final String PREFIX = "jdbc:counting:";

        private final Semaphore connects = new Semaphore(0);

        static CountingDriver registered() throws SQLException {
            CountingDriver driver = new CountingDriver();
            DriverManager.registerDriver(driver);
            return driver;
        }

        String url(String jdbcUrl) {
            return PREFIX + jdbcUrl.substring("jdbc:".length());
        }

        /** Whether anything connected within {@code window}: true as soon as something does. */
        boolean connectedWithin(Duration window) throws InterruptedException {
            return connects.tryAcquire(window.toMillis(), TimeUnit.MILLISECONDS);
        }

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            if (!acceptsURL(url)) {
                return null;
            }
            connects.release();
            return DriverManager.getConnection("jdbc:" + url.substring(PREFIX.length()), info);
        }

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith(PREFIX);
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            throw new SQLFeatureNotSupportedException("no java.util.logging here");
        }
    }

    @Test
    void buildingAPoolConnectsNothingOnAnyThreadItStartsOnItsFirstBorrow() throws Exception {
        CountingDriver counting = CountingDriver.registered();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (HikariDataSource pool = JdbcPools.hikari("t-lazy", counting.url(URL), "sa", "", PoolSettings.DEFAULTS,
                registry)) {
            assertFalse(counting.connectedWithin(QUIET),
                    "built: nothing connected within " + QUIET + ", on the caller's thread or any other");
            assertNull(pool.getHikariPoolMXBean(), "built, not started");
            assertNull(registry.find("hikaricp.connections").tag("pool", "t-lazy").gauge(), "no meter before the start");
            try (Connection c = pool.getConnection()) {
                assertTrue(c.isValid(2));
            }
            assertTrue(counting.connectedWithin(Duration.ZERO), "the first borrow connected, through the driver");
            assertNotNull(pool.getHikariPoolMXBean(), "the first borrow started it");
        } finally {
            DriverManager.deregisterDriver(counting);
        }
    }

    @Test
    void aDatabaseThatIsDownFailsTheBorrowNotTheBuildAndTheNextBorrowTriesAgain() throws Exception {
        int port = freePort();
        String url = "jdbc:h2:tcp://127.0.0.1:" + port + "/mem:down;DB_CLOSE_DELAY=-1";
        PoolSettings settings = new PoolSettings(1, Duration.ofSeconds(5), Duration.ofMinutes(1));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (HikariDataSource pool = JdbcPools.hikari("t-down", url, "sa", "", settings, registry)) {
            assertNull(pool.getHikariPoolMXBean(), "the build connects nothing, so a database that is down cannot fail it");
            long start = System.nanoTime();
            assertThrows(SQLException.class, pool::getConnection, "nothing listens: the borrow fails");
            Duration took = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(took.compareTo(settings.connectionTimeout()) < 0, "within the connection timeout: " + took);
            assertNull(pool.getHikariPoolMXBean(), "the pool did not start, so the next borrow tries again");
            assertNull(registry.find("hikaricp.connections").gauge(), "a failed start leaves no meter behind");
            Server database = Server.createTcpServer("-tcpPort", String.valueOf(port), "-ifNotExists").start();
            try (Connection c = pool.getConnection()) {
                assertTrue(c.isValid(2), "the database is up: the next borrow connects");
                assertEquals(1.0, registry.get("hikaricp.connections.active").tag("pool", "t-down").gauge().value(),
                        "the meters follow the pool that started");
            } finally {
                database.stop();
            }
        }
    }

    @Test
    void hikariKeepsTheSettingsEdgesItWouldOtherwiseReplace() throws Exception {
        for (PoolSettings edge : List.of(
                new PoolSettings(1, PoolSettings.MIN_CONNECTION_TIMEOUT, PoolSettings.MIN_LIFETIME),
                new PoolSettings(1, PoolSettings.MIN_CONNECTION_TIMEOUT, PoolSettings.MAX_LIFETIME_CEILING))) {
            try (HikariDataSource pool = JdbcPools.hikari(URL, "sa", "", edge, new SimpleMeterRegistry());
                 Connection c = pool.getConnection()) {
                assertTrue(c.isValid(2));
                assertEquals(edge.connectionTimeout().toMillis(), pool.getConnectionTimeout(), "started: " + edge);
                assertEquals(edge.maxLifetime().toMillis(), pool.getMaxLifetime(), "started: " + edge);
            }
        }
    }

    @Test
    void applyPutsTheLifetimeAndTheTrackerOnAPoolAnotherBuilderSizedAndLeavesItsSizeAndTimeout() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        HikariDataSource built = new HikariDataSource();     // as another builder makes one: lazily, sized by it
        built.setJdbcUrl(URL);
        built.setUsername("sa");
        built.setPoolName("t-apply");
        built.setMaximumPoolSize(1);
        built.setConnectionTimeout(3_000);
        try (HikariDataSource pool = JdbcPools.apply(built,
                new PoolSettings(4, Duration.ofSeconds(10), Duration.ofMinutes(10)), JdbcPools.metrics(registry))) {
            assertSame(built, pool);
            assertEquals(Duration.ofMinutes(10).toMillis(), pool.getMaxLifetime(), "the settings' lifetime");
            assertEquals(1, pool.getMaximumPoolSize(), "the builder's size stays: a verifier pool of ONE stays one");
            assertEquals(3_000, pool.getConnectionTimeout(), "the builder's borrow timeout stays");
            try (Connection c = pool.getConnection()) {
                assertTrue(c.isValid(2));
            }
            assertNotNull(registry.find("hikaricp.connections").tag("pool", "t-apply").gauge(),
                    "the tracker: hikaricp.* on the caller's registry");
        }
    }

    /** A server that accepts and then says nothing, for each of the two drivers this library limits. */
    @Test
    void aServerThatAcceptsAndStaysSilentDoesNotHoldTheFirstBorrow() throws Exception {
        List<Socket> accepted = new CopyOnWriteArrayList<>();
        try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> {
                try {
                    while (true) {
                        accepted.add(silent.accept());
                    }
                } catch (IOException closed) {
                    // the test is over
                }
            });
            PoolSettings settings = new PoolSettings(1, Duration.ofMillis(250), Duration.ofMinutes(1));
            for (String url : List.of("jdbc:postgresql://127.0.0.1:%d/x?sslmode=disable",
                    "jdbc:postgresql://127.0.0.1:%d/x?sslmode=verify-full", "jdbc:mysql://127.0.0.1:%d/x")) {
                try (HikariDataSource pool = JdbcPools.hikari(url.formatted(silent.getLocalPort()), "u", "p", settings,
                        new SimpleMeterRegistry())) {
                    CompletableFuture<Throwable> failed = new CompletableFuture<>();
                    Thread.ofPlatform().daemon(true).start(() -> {
                        try {
                            pool.getConnection().close();
                            failed.completeExceptionally(new AssertionError("a silent server lent a connection"));
                        } catch (SQLException | RuntimeException e) {
                            failed.complete(e);
                        }
                    });
                    assertInstanceOf(SQLException.class, failed.get(6, TimeUnit.SECONDS), url);
                }
            }
        } finally {
            for (Socket socket : accepted) {
                socket.close();
            }
        }
    }

    @Test
    void theDriversOwnConnectLimitIsTheConnectionTimeoutUnlessTheUrlSetsOne() {
        PoolSettings settings = new PoolSettings(1, Duration.ofMillis(1_250), Duration.ofMinutes(1));
        Map<String, Properties> expected = new LinkedHashMap<>();
        expected.put("jdbc:postgresql://db/x?sslmode=verify-full", properties("loginTimeout", "1.250"));
        expected.put("jdbc:postgresql://db/x?loginTimeout=3", new Properties());
        expected.put("jdbc:postgresql://db/x?ssl=true&loginTimeout=3", new Properties());
        expected.put("jdbc:postgresql://db/loginTimeout", properties("loginTimeout", "1.250"));
        expected.put("jdbc:mysql://db/x?sslMode=VERIFY_IDENTITY", properties("connectTimeout", "1250"));
        expected.put("jdbc:mysql://db/x?CONNECTTIMEOUT=3000", new Properties());
        expected.put("jdbc:mysql://(host=db,connectTimeout=3000)/x", new Properties());
        expected.put("jdbc:mysql:loadbalance://a,b/x", properties("connectTimeout", "1250"));
        expected.put(URL, new Properties());
        expected.forEach((url, properties) -> {
            try (HikariDataSource pool = JdbcPools.hikari(url, "u", "p", settings, new SimpleMeterRegistry())) {
                assertEquals(properties, pool.getDataSourceProperties(), url);
            }
        });
    }

    private static Properties properties(String name, String value) {
        Properties properties = new Properties();
        properties.setProperty(name, value);
        return properties;
    }

    /** HikariCP looks at a connection that was idle before it lends it, and waits up to its validationTimeout: 5 s by itself. */
    @Test
    void anIdleConnectionThatWentSilentHoldsTheBorrowNoLongerThanTheConnectionTimeout() throws Exception {
        SilentDriver driver = new SilentDriver();
        DriverManager.registerDriver(driver);
        try (HikariDataSource pool = JdbcPools.hikari("jdbc:silent:db", "u", "p",
                new PoolSettings(1, Duration.ofSeconds(1), Duration.ofMinutes(1)), new SimpleMeterRegistry())) {
            pool.getConnection().close();
            driver.silent = true;
            Thread.sleep(700);   // HikariCP asks a connection that was idle for over 500 ms
            long start = System.nanoTime();
            assertThrows(SQLException.class, pool::getConnection);
            Duration took = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(took.compareTo(Duration.ofSeconds(3)) < 0, "the look at the idle connection took " + took);
            assertEquals(1_000, pool.getValidationTimeout());
        } finally {
            DriverManager.deregisterDriver(driver);
        }
        try (HikariDataSource pool = JdbcPools.hikari(URL, "sa", "", PoolSettings.DEFAULTS, new SimpleMeterRegistry())) {
            assertEquals(5_000, pool.getValidationTimeout(), "a longer connection timeout leaves HikariCP's own");
        }
    }

    /** {@code jdbc:silent:}: connections that stop answering once {@link #silent} is set, as behind a host that vanished. */
    private static final class SilentDriver extends CountingDriver {

        private volatile boolean silent;

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith("jdbc:silent:");
        }

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            if (!acceptsURL(url)) {
                return null;
            }
            if (silent) {
                throw new SQLException("the host does not answer");
            }
            AtomicInteger networkTimeout = new AtomicInteger();
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setNetworkTimeout" -> {
                            networkTimeout.set((Integer) args[1]);
                            yield null;
                        }
                        case "getNetworkTimeout" -> networkTimeout.get();
                        case "isValid" -> {
                            if (silent) {
                                Thread.sleep(networkTimeout.get());
                            }
                            yield !silent;
                        }
                        case "getAutoCommit" -> true;
                        case "isReadOnly", "isClosed" -> false;
                        case "getTransactionIsolation" -> Connection.TRANSACTION_READ_COMMITTED;
                        case "toString" -> "silent connection";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> null;
                    });
        }
    }

    @Test
    void aUrlWithALoginIsRefusedWithoutBeingQuoted() {
        for (String url : List.of("jdbc:nodriver://root:S3CRET@h/db", "jdbc:mysql://root:S3CRET@h:3306/db",
                "jdbc:postgresql://root:S3CRET@h/db", "jdbc:mysql://h1,root:S3CRET@h2/db", "jdbc:mysql://S3CRET@h/db",
                "jdbc:mysql://root:S3/CRET@h/db", "jdbc:mysql://root:S3?CRET@h/db", "jdbc:mysql://root:12S3CRET/x@h/db",
                "jdbc:oracle:thin:scott/S3CRET@h:1521/db", "jdbc:h2:mem:x;PASSWORD=S3CRET", "jdbc:h2:mem:x;password=S3CRET",
                "jdbc:postgresql://h/db?password=S3CRET", "jdbc:postgresql://h/db?ssl=true&password=S3CRET",
                "jdbc:mysql://h/db?Password = S3CRET", "jdbc:mysql://(host=h,password=S3CRET)/db",
                "jdbc:mysql://address=(host=h)(password=S3CRET)/db")) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> JdbcPools.hikari(url, "u", "p",
                    PoolSettings.DEFAULTS, new SimpleMeterRegistry()), url);
            assertFalse(e.getMessage().contains("S3") || e.getMessage().contains("CRET"), e.getMessage());
            assertTrue(e.getMessage().contains("user and password arguments"), e.getMessage());
            assertNull(e.getCause());
        }
        for (String url : List.of(URL, "jdbc:postgresql://db:5432/x?options=a@b", "jdbc:mysql://a:1,b:2/x?y=a@b",
                "jdbc:oracle:thin:@//h:1521/db", "jdbc:oracle:thin:@h:1521:db", "jdbc:h2:tcp://localhost:9092/~/a@b",
                "jdbc:h2:file:/data/a@b", "jdbc:postgresql://[::1]:5432/x?options=a@b",
                "jdbc:mysql://h/db?passwordCharacterEncoding=UTF-8")) {
            JdbcPools.hikari(url, "u", "p", PoolSettings.DEFAULTS, new SimpleMeterRegistry()).close();
        }
    }

    @Test
    void aMissingUrlSettingsOrRegistryIsRefusedBeforeAnythingIsBuilt() {
        assertThrows(NullPointerException.class,
                () -> JdbcPools.hikari(null, "sa", "", PoolSettings.DEFAULTS, new SimpleMeterRegistry()));
        assertThrows(NullPointerException.class, () -> JdbcPools.hikari(URL, "sa", "", null, new SimpleMeterRegistry()));
        assertThrows(NullPointerException.class, () -> JdbcPools.hikari(URL, "sa", "", PoolSettings.DEFAULTS, null));
    }
}
