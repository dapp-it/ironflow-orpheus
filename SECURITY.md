# Security policy

## Reporting a vulnerability

Please do not report a security problem in a public issue, discussion or pull request: those are visible to everyone
before a fix exists.

Report it through GitHub's private vulnerability reporting instead: on this repository's page, open the
**Security and quality** tab (on some pages it is called **Security**) and choose **Report a vulnerability**. Only you
and the maintainers of this repository see the report. When a fix ships, the report can become a published security
advisory. GitHub describes the steps in
[Privately reporting a security vulnerability](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability).

## What helps us

- what an attacker gains, and under which conditions;
- the smallest steps that show it;
- the commit or release you tested;
- whether the problem is already known anywhere in public.

## Scope

This repository: a blocking JDBC call the library lets run on an event loop or on a thread it did not make for JDBC;
more calls waiting for a thread than the program allowed, or a refused or cancelled waiting call that runs all the same;
a call that gets no signal when the scheduler is closed; a pool it builds for PostgreSQL or MySQL Connector/J that a silent
server holds longer than [README.md](README.md) says; an idle connection that is kept past its `maxLifetime`; a
Connector/J property it sets that makes the driver run a statement it was not asked to run; a password or another
credential this library puts in a log line or an error, or a url with a login before the host or a `password` parameter that
the pool factory accepts; and a workflow, scanner or hook of this repository that runs
more, or with more rights, than it says. A problem in
another Iron-Flow repository is reported in that repository. A problem in a third-party library goes to that
library's maintainers; tell us as well if an Iron-Flow repository is affected.

## What your program has to set

- **The timeouts of any other driver.** The pool factory limits the connect of the PostgreSQL driver and of MySQL Connector/J
  only. With another driver, a server that accepts a connection and stays silent holds a thread until that driver's own
  timeout.
- **How long a statement may run.** The library sets no limit for it.
- **TLS, in the url**: `sslMode=VERIFY_IDENTITY` for MySQL Connector/J, `sslmode=verify-full` for PostgreSQL. By default both
  fall back to plain text.
- **The lifetime of a borrowed connection.** HikariCP retires a connection that is past its `maxLifetime` only once it is
  returned.

## Supported versions

Only the latest release receives security fixes. A version is released when its signed tag `v<version>` is in this
repository.
