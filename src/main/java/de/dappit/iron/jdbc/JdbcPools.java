// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.metrics.MetricsTrackerFactory;
import com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * HikariCP pools for the reactive stack's blocking JDBC: bounds from {@link PoolSettings}, the {@code hikaricp.*}
 * Micrometer metrics on the caller's registry. {@link #hikari} builds a pool; {@link #apply} puts the lifetime and the
 * metrics on a pool another builder made (e.g. one that resolves the url and the login from a secret store). Every call on
 * a pool's connection blocks: it runs on a {@link JdbcScheduler}.
 *
 * <p>Hikari's own log lines are not redacted here: a pool reports a driver's message (which can quote a login name or
 * a bound value) and its stack. A caller whose log must hold neither filters or switches off the {@code com.zaxxer.hikari}
 * loggers before its first borrow.
 */
public final class JdbcPools {

    /** {@code //login@host}, also when the password holds a {@code /} or a {@code ?}, and Oracle's {@code thin:login/password@}. */
    private static final Pattern LOGIN_BEFORE_THE_HOST = Pattern.compile(
            "^jdbc:[^/?;]*//([^/?;@]+@|[^/?;@:\\[(]+:(?!\\d+([,/?;]|$)).*@)|^jdbc:oracle:\\w+:[^@]+@", Pattern.DOTALL);
    private static final Pattern PASSWORD_PARAMETER = Pattern.compile("[?&;,(]\\s*password[123]?\\s*=",
            Pattern.CASE_INSENSITIVE);

    private JdbcPools() {
    }

    /**
     * A pool on {@code url}, its metrics on {@code registry}, built LAZILY (Hikari's no-argument constructor): nothing connects
     * here, so a service boots with its database down.
     * The pool starts on its first {@code getConnection()}, on the borrowing (JDBC) thread; while the database is down
     * that borrow fails with the driver's {@code SQLException} after one attempt (Hikari's fail-fast check: one connect,
     * then a one-second pause), the pool stays unstarted, and the next borrow tries again. This class never logs the
     * password or puts it in an error (see the class comment for Hikari's own log lines).
     *
     * <p><b>The login belongs in the arguments.</b> A url that holds one ({@code //user:password@host},
     * {@code ?password=}, {@code ;PASSWORD=}) is refused with an {@link IllegalArgumentException} that does not quote it: the
     * drivers, {@code DriverManager} and HikariCP put the url in exceptions and log lines. Other secrets a driver takes in
     * its url, such as a key store's password, are not looked for.
     *
     * <p><b>A server that accepts and stays silent.</b> HikariCP does not interrupt a driver that connects, so the driver
     * needs a limit of its own. Where the url sets none, this sets it to {@code settings.connectionTimeout()}:
     * <ul>
     * <li>PostgreSQL: {@code loginTimeout}, which covers the connect and the login. The driver then gives the borrow up, but
     *     its own background thread keeps the connection until the server answers or closes it, or until the url's
     *     {@code socketTimeout} is over.</li>
     * <li>MySQL Connector/J: {@code connectTimeout}, which covers the TCP connect only. The login is covered by the login
     *     timeout HikariCP sets on {@code DriverManager}: whole seconds, at least one, and ONE value for the whole JVM, that of
     *     the pool that started last.</li>
     * <li>Any other driver: nothing is set, and the program sets that driver's own timeouts.</li>
     * </ul>
     * The pause of a failed first borrow comes on top. How long a STATEMENT may run stays the program's: no
     * {@code socketTimeout} is set here.
     */
    public static HikariDataSource hikari(String url, String user, String password, PoolSettings settings,
                                          MeterRegistry registry) {
        return hikari(null, url, user, password, settings, registry);
    }

    /** As the five-argument form, the pool named {@code poolName} (null: Hikari's own name). */
    public static HikariDataSource hikari(String poolName, String url, String user, String password,
                                          PoolSettings settings, MeterRegistry registry) {
        Objects.requireNonNull(url, "url");
        Objects.requireNonNull(settings, "settings");
        refuseALogin(url);
        MetricsTrackerFactory tracker = metrics(registry);
        HikariDataSource pool = new HikariDataSource();
        if (poolName != null) {
            pool.setPoolName(poolName);
        }
        pool.setJdbcUrl(url);
        pool.setUsername(user);
        pool.setPassword(password);
        pool.setMaximumPoolSize(settings.maxConnections());
        long connectionTimeout = settings.connectionTimeout().toMillis();
        pool.setConnectionTimeout(connectionTimeout);
        // how long HikariCP looks at an idle connection before it lends it: by itself 5 s, however short the borrow may wait
        pool.setValidationTimeout(Math.min(pool.getValidationTimeout(), connectionTimeout));
        if (url.startsWith("jdbc:postgresql:")) {
            limitTheConnect(pool, "loginTimeout", BigDecimal.valueOf(connectionTimeout, 3).toPlainString());   // in seconds
        } else if (url.startsWith("jdbc:mysql:")) {
            limitTheConnect(pool, "connectTimeout", String.valueOf(connectionTimeout));
        }
        return apply(pool, settings, tracker);
    }

    private static void limitTheConnect(HikariDataSource pool, String parameter, String value) {
        if (!Pattern.compile("[?&,(]\\s*" + parameter + "\\s*=", Pattern.CASE_INSENSITIVE).matcher(pool.getJdbcUrl()).find()) {
            pool.addDataSourceProperty(parameter, value);
        }
    }

    private static void refuseALogin(String url) {
        if (LOGIN_BEFORE_THE_HOST.matcher(url).find() || PASSWORD_PARAMETER.matcher(url).find()) {
            throw new IllegalArgumentException("the JDBC url holds a login or a password, which an error or a log line would show "
                    + "(the url is not quoted here for that reason): give them in the user and password arguments");
        }
    }

    /** The Micrometer tracker, for pools a service builds some other way (e.g. a datasource whose login comes from a secret store). */
    public static MetricsTrackerFactory metrics(MeterRegistry registry) {
        return new MicrometerMetricsTrackerFactory(Objects.requireNonNull(registry, "registry"));
    }

    /**
     * {@code settings.maxLifetime()} and {@code tracker} on a pool another builder made, before its first borrow;
     * returns it. ONLY those two: the pool's size and borrow timeout stay the builder's ({@code settings}'
     * {@code maxConnections} and {@code connectionTimeout} are not applied), since one service sizes its pools apart —
     * a verifier's pool holds ONE connection whatever the statement pools hold. So do the limits {@link #hikari} puts on a
     * connect and its look at the url: they are the builder's to make.
     */
    public static HikariDataSource apply(HikariDataSource pool, PoolSettings settings, MetricsTrackerFactory tracker) {
        pool.setMaxLifetime(settings.maxLifetime().toMillis());
        pool.setMetricsTrackerFactory(tracker);
        return pool;
    }
}
