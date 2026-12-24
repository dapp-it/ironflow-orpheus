# ironflow-orpheus

[![tests](https://github.com/dapp-it/ironflow-orpheus/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dapp-it/ironflow-orpheus/actions/workflows/ci.yml)
[![scans](https://github.com/dapp-it/ironflow-orpheus/actions/workflows/scans.yml/badge.svg?branch=main)](https://github.com/dapp-it/ironflow-orpheus/actions/workflows/scans.yml)
<!-- With codeql.yml in the repository, once code scanning is available to it:
[![codeql](https://github.com/dapp-it/ironflow-orpheus/actions/workflows/codeql.yml/badge.svg?branch=main)](https://github.com/dapp-it/ironflow-orpheus/actions/workflows/codeql.yml)
-->

Blocking JDBC for Iron-Flow's reactive programs, without blocking them. JDBC blocks, so every call runs on threads made
for it, never on an event loop, and the reactive path only hands it work. The number of those threads is fixed, and so is
the number of calls that may wait for one: your program names both, and a call beyond them is refused at once instead of
piling up behind a database that hangs. The library builds the HikariCP pools those calls borrow from, with their
Micrometer metrics, and it checks a pool's bounds the way HikariCP reads them, so a borrow waits at most ten minutes for
a connection and an idle connection is retired after at most 23 hours. And it holds the Connector/J properties StarRocks needs. Plain Java, no Spring.

**Who it is for:** Java developers whose reactive program, on Reactor or Spring WebFlux, has to reach a database through
JDBC.

## An example

Count the rows of a table without blocking the thread that asks. The classes of this library are in `de.dappit.iron.jdbc`:

```java
JdbcScheduler jdbc = new JdbcScheduler("orders-jdbc-", 4, 100, "orders.jdbc.max-waiting");
HikariDataSource pool = JdbcPools.hikari(url, user, password, PoolSettings.DEFAULTS, meters);

Mono<Integer> orders = jdbc.call(() -> {
    try (Connection c = pool.getConnection();
         ResultSet row = c.createStatement().executeQuery("SELECT COUNT(*) FROM orders")) {
        row.next();
        return row.getInt(1);
    }
});
```

Four threads run the calls, and up to 100 more calls may wait for one of them; `orders.jdbc.max-waiting` is the name of
your own setting for that number. `url`, `user` and `password` are your database's, and `meters` is your Micrometer
`MeterRegistry`. Nothing connects until
somebody subscribes to `orders`; the query then runs on one of the four threads named `orders-jdbc`. Close the pool and the
scheduler when your program ends.

The work closes what it opens, as the `try` does here, and never returns it. So not `jdbc.call(pool::getConnection)`: when
the subscriber has gone by then, nobody holds the connection that comes back.

## How to add it

**Your own program must run on Java 25** or later. The library's classes are built for it, and an older Java refuses to load them.

```xml
<dependency>
    <groupId>de.dappit</groupId>
    <artifactId>iron-common-jdbc-reactive</artifactId>
    <version>2.1.0</version>
</dependency>
```

No registry holds it. You build it from its signed tag, `v<version>`, and install it into your local Maven repository. As long
as the tag is not here, that version is not released. Clone [ironflow-omphalos](https://github.com/dapp-it/ironflow-omphalos)
beside this repository, at its signed tag for the version that `<parent>` names in [pom.xml](pom.xml).
Then, in the folder of this repository, with JDK 25 and Maven 3.10.0 or later:

```bash
(cd ../ironflow-omphalos && mvn -B -ntp install)
mvn -B -ntp install
```

Your program also needs the JDBC driver of your database.

**Say in the url that the connection must be encrypted and the server verified.** Neither driver does it by itself: where the
server offers no TLS, both fall back to plain text.

- MySQL Connector/J: `sslMode=VERIFY_IDENTITY`. Its default is `PREFERRED`.
- PostgreSQL: `sslmode=verify-full`. Its default is `prefer`.

## What it is

- **The JDBC scheduler**, `de.dappit.iron.jdbc.JdbcScheduler`: a fixed pool of named daemon platform threads.
  - `call(work)` returns a `Mono` that runs the work on one of them when it is subscribed.
  - **A limit on what waits.** While every thread is busy, as many calls wait as the program allowed when it built the
    scheduler; there is no default. The next call fails at once with a `JdbcWaitingLimitException`, which names the limit
    and the program's setting for it, and its work never runs. A call that is cancelled while it waits never runs either
    and gives its place back. `waiting()` says how many calls wait.
  - **A thread is busy until the subscriber's code has returned** from the result the thread delivers. So a call that is
    subscribed there, as in `call(a).flatMap(x -> call(b))`, has to wait for a thread too: with a limit of 0 it is refused
    unless another thread is free.
  - An `AutoCloseable` that the work returns and nobody takes, because the call was cancelled, is closed on a JDBC thread. So
    the work does not return one that others share, such as the pool. Do not rely on it: a subscriber that cancels while
    the result is on its way may drop it, and the library does not see that.
  - An error that Reactor throws instead of passing it on, such as a `NoClassDefFoundError`, arrives as the cause of a
    `RuntimeException`.
  - `close()` interrupts the calls that run. Those that still wait never run and fail with a `RejectedExecutionException`.
  - `callAside(work)` is never refused and waits behind none of them: it runs on threads of its own, at most as many as
    the pool has, which end when they have nothing to do. It is for work the program bounds itself and that must get
    through while everything else hangs, such as the cancel of a running statement. It is not counted.
  - What a program puts on `scheduler()` itself is never refused, but a thread it runs on is busy for the limit.
  - `requireBlockingThread()` refuses a JDBC call on a non-blocking thread, such as a reactor-netty event loop or
    Reactor's parallel scheduler, before it can block that thread. It knows only the threads Reactor marks as
    non-blocking: the event loop of another library passes.
- **The pool factory**, `JdbcPools`:
  - `hikari(...)` builds a HikariCP pool lazily, so a program boots with its database down. The pool starts on its first
    borrow; while the database is down that borrow fails with the driver's error, and the next one tries again.
  - **A server that accepts the connection and then stays silent.** HikariCP does not interrupt a driver that connects, so
    the driver needs a limit of its own. Where the url sets none, `hikari(...)` sets it to the pool's `connectionTimeout`. The
    first borrow of a pool can take a second longer, which HikariCP pauses after a failed connect.
    - PostgreSQL: `loginTimeout`, for the connect and the login. The borrow then fails, but the driver's own background
      thread keeps that connection until the server answers or closes it. A `socketTimeout` in the url ends it too; it
      also limits how long a statement may be silent, so only your program can choose it.
    - MySQL Connector/J: `connectTimeout`, for the TCP connect. The login is limited by the login timeout HikariCP sets
      on Java's `DriverManager`: whole seconds, at least one, and one value for the whole JVM, that of the pool that
      started last.
    - **Any other driver: nothing is set. Set that driver's own timeouts yourself**, or a silent server holds a JDBC thread
      for as long as it likes.
  - How long a statement may run is your program's to say: the library sets no `socketTimeout` and no query timeout.
  - Before HikariCP lends a connection that was idle, it asks the server whether it is still there, for at most the
    `connectionTimeout` and never over 5 seconds.
  - **The login belongs in the arguments, not in the url.** A url with a user or password before the host, or with a `password`
    parameter, is refused, and the refusal does not quote it: drivers and pools put the url in errors and log lines.
    Other secrets a driver takes in its url, such as the password of a key store, are not looked for.
  - The pool's `hikaricp.*` metrics go to the caller's Micrometer registry.
  - `apply(...)` puts the lifetime and the metrics on a pool another builder made, and nothing else: that pool's url and its
    driver's timeouts are its builder's.
  - It never logs the password or puts it in an error. HikariCP's own log lines are not redacted here: a pool can report
    a driver's message, which can quote a login name or a bound value.
- **The pool's bounds**, `PoolSettings`: at least one connection, a borrow that waits from 250 ms up to 10 minutes, and
  a `maxLifetime` from 30 seconds up to 23 hours. HikariCP retires an idle connection at that age, and a borrowed one only
  once it is returned. A value outside is refused, and the refusal names it. The bounds are checked on the whole
  milliseconds HikariCP receives, because HikariCP reads 0 ms as "wait forever" or "never retire", and silently replaces a lifetime under
  30 seconds with 30 minutes.
- **The Connector/J properties StarRocks needs**, `ConnectorJ`: statements are prepared on the server, and the driver's
  fallback to a client-side statement is off, because with it a refused prepare quietly ran a second statement.
- **Its tests**, under `src/test/java`, against an in-memory H2 database, and against a
  server that accepts a connection and stays silent, with the PostgreSQL and MySQL drivers. With them run the guards of
  [ironflow-omphalos](https://github.com/dapp-it/ironflow-omphalos): one licence, open poms, the file registry, and
  human dignity first.

The artifact is `de.dappit:iron-common-jdbc-reactive`. The Java package is `de.dappit.iron.jdbc`.

## What it is not

- Not a reactive database driver: it does not replace R2DBC, and every JDBC call still blocks, on its own threads.
- Not a connection pool of its own: it builds on HikariCP, Reactor, Micrometer and the JDBC driver the program brings.
- No driver is shipped: the program brings its own, such as MySQL Connector/J for StarRocks.
- Not a credential store: the url, the login and the password come from the program.
- Not a copy of Iron-Flow's history: this repository starts from one snapshot of its files.
- No secret, key or credential is kept here, and no workflow publishes to a public transparency log.
- Nothing in this repository is called secure, certified or compliant.

## Build and test

You need JDK 25 (the workflows use Eclipse Temurin) and Maven 3.10.0 or later, which the open parent requires.

```bash
(cd ../ironflow-omphalos && mvn -B -ntp install)
mvn -B -ntp verify
```

The library builds on the open parent `de.dappit:iron-open-parent` 2.1.1 of ironflow-omphalos. Its pom names no
registry for the parent, so Maven reads it from your local repository: the first command installs it there, from a
clone of ironflow-omphalos beside this one.

On GitHub, the `tests` workflow runs the same through the reusable workflow of ironflow-omphalos, named by one commit of
it, which first builds the open parent and the guards from that same commit, so no registry is asked for them. A run
that executed fewer tests than the floor in `.github/workflows/ci.yml` is red, even when Maven
reports success. Human dignity's scan runs in the same workflow, from omphalos too. Every action a workflow uses is
pinned to one commit, and the workflow token can only read. CodeQL comes in when code scanning is available to this
repository.

No workflow publishes the library yet: the pom names no `distributionManagement` until a release job exists.

Releases follow semantic versioning. A version is released when its signed tag `v<version>` is in this repository.
[CHANGELOG.md](CHANGELOG.md) says what each one brings.

## Licence

Apache License 2.0. The full text is in [LICENSE](LICENSE) and the notices are in [NOTICE](NOTICE).

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately through GitHub's private vulnerability
reporting, as [SECURITY.md](SECURITY.md) describes.

## Contributing

Changes reach the default branch only through a pull request with an approving review and green required checks (a code
owner's review once the maintainers' team is named); nobody force-pushes it or deletes it. Release tags are signed.
