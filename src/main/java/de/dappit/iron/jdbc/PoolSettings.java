// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import java.time.Duration;
import java.util.Objects;

/**
 * How a JDBC pool is sized and bounded, judged on what HikariCP does with each value (it receives whole milliseconds):
 * at least one connection; a borrow waits at most {@code connectionTimeout}, never under
 * {@link #MIN_CONNECTION_TIMEOUT} (Hikari refuses a shorter one, and reads 0 ms, which a sub-millisecond duration
 * truncates to, as WAIT FOREVER) and never over {@link #MAX_CONNECTION_TIMEOUT} (whoever asked has given up long
 * before); an idle connection is retired once it is {@code maxLifetime} old, and a borrowed one only when it is returned,
 * however old it is by then. {@code maxLifetime} goes from {@link #MIN_LIFETIME} (Hikari silently swaps a shorter one for
 * 30 min, and reads 0 ms as NEVER RETIRE) up to {@link #MAX_LIFETIME_CEILING}, well under 24 h (a login check may keep its
 * one-time values no longer than that, and a database or proxy drops an idle day-old connection anyway). The bounds are compared as durations: each is a whole number of milliseconds, so that is exactly
 * the check on the truncated milliseconds Hikari receives, and no duration can overflow it.
 */
public record PoolSettings(int maxConnections, Duration connectionTimeout, Duration maxLifetime) {

    /** HikariCP's floor for a borrow's wait (its {@code com.zaxxer.hikari.timeoutMs.floor} default). */
    public static final Duration MIN_CONNECTION_TIMEOUT = Duration.ofMillis(250);

    /** The longest a borrow may wait: whoever asked has given up long before, and a longer value is refused. */
    public static final Duration MAX_CONNECTION_TIMEOUT = Duration.ofMinutes(10);

    /** HikariCP's floor for a connection's lifetime: below it Hikari replaces the value with its 30 min default. */
    public static final Duration MIN_LIFETIME = Duration.ofSeconds(30);

    public static final Duration MAX_LIFETIME_CEILING = Duration.ofHours(23);

    public static final PoolSettings DEFAULTS = new PoolSettings(4, Duration.ofSeconds(10), Duration.ofMinutes(30));

    public PoolSettings {
        Objects.requireNonNull(connectionTimeout, "connectionTimeout");
        Objects.requireNonNull(maxLifetime, "maxLifetime");
        if (maxConnections < 1) {
            throw new IllegalArgumentException("maxConnections " + maxConnections + " is not at least 1");
        }
        if (connectionTimeout.compareTo(MIN_CONNECTION_TIMEOUT) < 0) {
            throw new IllegalArgumentException("connectionTimeout " + connectionTimeout + " is under "
                    + MIN_CONNECTION_TIMEOUT + ": HikariCP refuses a shorter wait and reads 0 ms as wait forever");
        }
        if (connectionTimeout.compareTo(MAX_CONNECTION_TIMEOUT) > 0) {
            throw new IllegalArgumentException("connectionTimeout " + connectionTimeout + " is over "
                    + MAX_CONNECTION_TIMEOUT + ": nobody waits that long for a connection");
        }
        if (maxLifetime.compareTo(MIN_LIFETIME) < 0 || maxLifetime.compareTo(MAX_LIFETIME_CEILING) > 0) {
            throw new IllegalArgumentException("maxLifetime " + maxLifetime + " is outside " + MIN_LIFETIME + " .. "
                    + MAX_LIFETIME_CEILING + ": HikariCP swaps a shorter one for 30 min (0 ms: never retire), and a"
                    + " connection retires well under a day");
        }
    }
}
