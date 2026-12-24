// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * MySQL Connector/J as StarRocks's FE needs it (measured): the FE server-prepares SELECT
 * only (DML and DDL answer {@code 1295}), and with the driver's default fallback a refused prepare silently became a
 * client-side statement that ran a second statement. So prepares are server-side and the fallback is OFF. No
 * {@code sql_mode} flag belongs here: the FE accepts {@code ANSI_QUOTES} / {@code NO_BACKSLASH_ESCAPES} and ignores
 * both, and with the latter Connector/J's hex binds were stored as {@code [B@...}.
 */
public final class ConnectorJ {

    private ConnectorJ() {
    }

    /** The StarRocks properties in the order a url spells them (a fresh, mutable map on every call). */
    public static Map<String, String> starRocksUrlParameters() {
        Map<String, String> m = new LinkedHashMap<>();
        m.put("useServerPrepStmts", "true");
        m.put("emulateUnsupportedPstmts", "false");
        return m;
    }

    /** The driver properties a StarRocks connection is opened with (a fresh, mutable copy on every call). */
    public static Properties starRocksProperties() {
        Properties p = new Properties();
        p.putAll(starRocksUrlParameters());
        return p;
    }
}
