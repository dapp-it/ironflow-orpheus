# Changelog

What each version brings, newest first. A version is released when its signed tag `v<version>` is in this repository.

## 2.1.0

The first release, `de.dappit:iron-common-jdbc-reactive`:

- the JDBC scheduler: every blocking call runs on a fixed number of threads of its own, never on an event loop. The
  program names how many calls may wait for a thread, and a call beyond that is refused at once and never runs. Closing it
  fails the calls that still wait;
- the HikariCP pool factory, with its metrics and with bounds checked the way HikariCP reads them. It limits how long the
  PostgreSQL driver and MySQL Connector/J may take to connect, and it refuses a url that holds a login;
- the Connector/J properties StarRocks needs.

It ships no database driver. Nothing in it is certified.
