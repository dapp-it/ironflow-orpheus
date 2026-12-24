// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;

/** The Connector/J settings StarRocks's FE needs: server prepares on, the client-side fallback off, nothing else. */
class ConnectorJTest {

    @Test
    void theUrlParametersComeInTheOrderAUrlSpellsThem() {
        Map<String, String> parameters = ConnectorJ.starRocksUrlParameters();
        assertEquals(List.of("useServerPrepStmts", "emulateUnsupportedPstmts"), List.copyOf(parameters.keySet()),
                "a pool url appends them in this order");
        assertEquals(List.of("true", "false"), List.copyOf(parameters.values()));
    }

    @Test
    void thePropertiesAreTheParametersAndNoSqlModeFlag() {
        Properties p = ConnectorJ.starRocksProperties();
        assertEquals("true", p.getProperty("useServerPrepStmts"));
        assertEquals("false", p.getProperty("emulateUnsupportedPstmts"));
        assertEquals(2, p.size(), "no sql_mode flag: the FE ignores them");
    }

    @Test
    void everyCallHandsOutAFreshCopy() {
        ConnectorJ.starRocksUrlParameters().put("useServerPrepStmts", "false");
        ConnectorJ.starRocksProperties().setProperty("emulateUnsupportedPstmts", "true");
        assertEquals("true", ConnectorJ.starRocksUrlParameters().get("useServerPrepStmts"));
        assertEquals("false", ConnectorJ.starRocksProperties().getProperty("emulateUnsupportedPstmts"));
    }
}
