// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import reactor.core.publisher.Mono;

/** The example of the library's README runs as it stands there. */
class ReadmeExampleTest {

    private static final String README = "iron.library.readme";

    @Test
    void theExampleOfTheReadmeRuns() throws Exception {
        String url = "jdbc:h2:mem:readme;DB_CLOSE_DELAY=-1", user = "sa", password = "";
        MeterRegistry meters = new SimpleMeterRegistry();
        try (Connection c = DriverManager.getConnection(url, user, password); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE orders (id INT)");
            s.execute("INSERT INTO orders VALUES (1), (2), (3)");
        }

        // the README's example
        JdbcScheduler jdbc = new JdbcScheduler("orders-jdbc-", 4, 100, "orders.jdbc.max-waiting");
        HikariDataSource pool = JdbcPools.hikari(url, user, password, PoolSettings.DEFAULTS, meters);

        Mono<Integer> orders = jdbc.call(() -> {
            try (Connection c = pool.getConnection();
                 ResultSet row = c.createStatement().executeQuery("SELECT COUNT(*) FROM orders")) {
                row.next();
                return row.getInt(1);
            }
        });
        // the README's example
        try (jdbc; pool) {
            assertThat(pool.isRunning()).as("nothing connects before somebody subscribes").isFalse();
            assertThat(orders.block()).isEqualTo(3);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = README, matches = ".+", disabledReason = "only the library's own repository has this README, and its pom names it")
    void theReadmeShowsTheLinesBetweenTheTwoMarksWordForWord() throws IOException {
        String source = Files.readString(Path.of("src/test/java/de/dappit/iron/jdbc/ReadmeExampleTest.java"));
        String example = source.split("// the README's example\n")[1].stripIndent().stripTrailing();
        Path readme = Path.of(System.getProperty(README));
        assertThat(Files.readString(readme)).contains("```java\n" + example + "\n```\n");
    }
}
