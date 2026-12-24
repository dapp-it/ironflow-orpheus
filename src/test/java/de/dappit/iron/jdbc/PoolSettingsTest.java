// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The pool bounds, judged on the whole milliseconds HikariCP receives: a borrow timeout under its 250 ms floor is
 * refused by Hikari, and 0 ms (also a sub-millisecond one, truncated) means wait forever; a lifetime under 30 s is
 * silently replaced with 30 min, and 0 ms means never retire. Each edge is its own case.
 */
class PoolSettingsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Duration LIFETIME = Duration.ofMinutes(30);

    static Stream<Arguments> refused() {
        return Stream.of(
                Arguments.of("no connection", 0, TIMEOUT, LIFETIME),
                Arguments.of("a negative pool", -1, TIMEOUT, LIFETIME),
                Arguments.of("a negative timeout", 1, Duration.ofSeconds(-1), LIFETIME),
                Arguments.of("a zero timeout (Hikari: wait forever)", 1, Duration.ZERO, LIFETIME),
                Arguments.of("a 0.5 ms timeout (Hikari receives 0: wait forever)", 1, Duration.ofNanos(500_000), LIFETIME),
                Arguments.of("a 100 ms timeout (Hikari refuses it)", 1, Duration.ofMillis(100), LIFETIME),
                Arguments.of("a timeout just under 250 ms (Hikari receives 249)", 1, Duration.ofNanos(249_999_999),
                        LIFETIME),
                Arguments.of("a timeout just over ten minutes", 1, Duration.ofMinutes(10).plusNanos(1), LIFETIME),
                Arguments.of("a timeout of a hundred years", 1, Duration.ofDays(36_500), LIFETIME),
                Arguments.of("the longest duration there is (more than a long of milliseconds)", 1,
                        Duration.ofSeconds(Long.MAX_VALUE, 999_999_999), LIFETIME),
                Arguments.of("a negative lifetime", 1, TIMEOUT, Duration.ofMinutes(-1)),
                Arguments.of("a zero lifetime (Hikari: never retire)", 1, TIMEOUT, Duration.ZERO),
                Arguments.of("a 10 s lifetime (Hikari swaps in 30 min)", 1, TIMEOUT, Duration.ofSeconds(10)),
                Arguments.of("a lifetime just under 30 s (Hikari receives 29 999)", 1, TIMEOUT, Duration.ofMillis(29_999)),
                Arguments.of("a lifetime just over the ceiling", 1, TIMEOUT, Duration.ofHours(23).plusMillis(1)),
                Arguments.of("a day-long lifetime", 1, TIMEOUT, Duration.ofHours(24)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("refused")
    void anEdgeHikariWouldRefuseReplaceOrReadAsUnboundedIsRefused(String edge, int connections, Duration timeout,
                                                                  Duration lifetime) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new PoolSettings(connections, timeout, lifetime), edge);
        assertTrue(e.getMessage().startsWith(connections < 1 ? "maxConnections"
                : timeout.equals(TIMEOUT) ? "maxLifetime" : "connectionTimeout"), "the message names the field: "
                + e.getMessage());
    }

    static Stream<Arguments> accepted() {
        return Stream.of(
                Arguments.of("one connection", 1, TIMEOUT, LIFETIME),
                Arguments.of("Hikari's 250 ms floor", 1, Duration.ofMillis(250), LIFETIME),
                Arguments.of("250.5 ms (Hikari receives 250)", 1, Duration.ofNanos(250_500_000), LIFETIME),
                Arguments.of("the ten-minute ceiling of a timeout", 1, Duration.ofMinutes(10), LIFETIME),
                Arguments.of("Hikari's 30 s lifetime floor", 1, TIMEOUT, Duration.ofSeconds(30)),
                Arguments.of("the 23 h ceiling", 1, TIMEOUT, Duration.ofHours(23)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("accepted")
    void theEdgesHikariKeepsAreAccepted(String edge, int connections, Duration timeout, Duration lifetime) {
        PoolSettings settings = new PoolSettings(connections, timeout, lifetime);
        assertEquals(timeout, settings.connectionTimeout(), edge);
        assertEquals(lifetime, settings.maxLifetime(), edge);
    }

    @Test
    void theNamedBoundsAreHikarisAndTheDefaultsFitThem() {
        assertEquals(Duration.ofMillis(250), PoolSettings.MIN_CONNECTION_TIMEOUT);
        assertEquals(Duration.ofMinutes(10), PoolSettings.MAX_CONNECTION_TIMEOUT);
        assertEquals(Duration.ofSeconds(30), PoolSettings.MIN_LIFETIME);
        assertEquals(Duration.ofHours(23), PoolSettings.MAX_LIFETIME_CEILING);
        assertEquals(new PoolSettings(4, Duration.ofSeconds(10), Duration.ofMinutes(30)), PoolSettings.DEFAULTS);
    }

    @Test
    void aMissingTimeoutOrLifetimeIsRefusedByName() {
        NullPointerException timeout = assertThrows(NullPointerException.class,
                () -> new PoolSettings(1, null, LIFETIME));
        assertEquals("connectionTimeout", timeout.getMessage());
        NullPointerException lifetime = assertThrows(NullPointerException.class,
                () -> new PoolSettings(1, TIMEOUT, null));
        assertEquals("maxLifetime", lifetime.getMessage());
    }
}
