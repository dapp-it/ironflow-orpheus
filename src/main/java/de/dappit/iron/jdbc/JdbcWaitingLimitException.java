// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

/**
 * A call was refused because as much work waits for a JDBC thread as the scheduler's builder allowed. The refused work did
 * not run and never will; asking again later is safe. The message names the limit and the setting that holds it, for the
 * operator's log: a program says it to a person in its own words.
 */
public final class JdbcWaitingLimitException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final int limit;
    private final String setting;

    JdbcWaitingLimitException(int limit, String setting) {
        super("too much work waits for a JDBC thread: the limit is " + limit + " (" + setting
                + "), so this call was refused and will not run");
        this.limit = limit;
        this.setting = setting;
    }

    /** How many calls may wait. */
    public int limit() {
        return limit;
    }

    /** The name of the setting that holds the limit, as the scheduler's builder gave it. */
    public String setting() {
        return setting;
    }
}
