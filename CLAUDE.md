# testcontainers-clickhouse-cluster

A Java test dependency that starts a real sharded, replicated ClickHouse cluster (N servers + 1
Keeper) on Testcontainers from two numbers, and lets a test break it on purpose. If it ever becomes
docker-compose in Java, it has failed: `start()` returns only when the cluster is usable, and
`pause()` reproduces half-applied DDL and read-only replicas.

`README.md` and the Javadoc in `src/main/java` are the contract. If real behaviour contradicts them,
show the evidence and propose a change. Don't quietly change either side.

## Commands

```bash
mvn test                                 # unit tests, no Docker
mvn verify                               # unit tests, then *IT classes and README examples on clusters
mvn verify -DskipITs                     # everything except the clusters
mvn verify -Dit.test=SomeIT              # one integration test class
mvn verify -Dclickhouse.version=26.3     # the *IT classes on another version (default: 26.8)
mvn verify -DforkCount=3                 # three test classes at a time
python3 scripts/verify_readme.py .       # README Java blocks match the compiled examples
```

Every Java block in the README is a `// region` of a file in `src/test/java/example`. Change both
together. CI (`.github/workflows/build.yml`) runs that check and the whole build for each ClickHouse
version.

## Decisions

- Java 17 bytecode, Maven, Testcontainers 2.0.5, JUnit 5 for tests.
- `io.github.itsakashp:testcontainers-clickhouse-cluster`, `0.1.0-SNAPSHOT`, Apache-2.0.
- The only runtime dependency is `org.testcontainers:testcontainers`. JUnit,
  `testcontainers-junit-jupiter` and Spring never become runtime dependencies.
- `spring-boot-test` and `spring-test` are only there to compile the README's Spring example,
  `example/ReportsIT`. It has no application behind it, so Failsafe skips it.
- Queries use the JDK's `HttpClient`. No ClickHouse driver.
- Implementation classes are package-private.
- Tested against ClickHouse 26.3 and 26.8 (LTS) and 26.12 (latest stable in December 2026).

## Rules

- Use only this folder, public docs and public source code. Don't read or copy from any other repo
  or config on the machine.
- Don't push, publish, create a GitHub repo or add a remote.
- Don't weaken, skip or delete a failing test to get to green. Say what failed.
- Only say something works if you ran it. Paste the command and the result.
- Stay in v0.1. The README roadmap (network partitions, 3-node Keeper, `restart()`, container
  reuse, `@ServiceConnection`) is out of scope.
- Ask before adding a dependency or changing a public signature.
- Never use a fixed sleep as synchronisation, in the library or its tests. Poll with a deadline.
- Tests that pause something unpause it in `finally`.
- Failures must be readable: which server, which table, what differs.

## ClickHouse facts to design for

### Networking and users

- Keeper listens only on loopback unless its config sets `listen_host`. Its config path in the image
  is `/etc/clickhouse-keeper/keeper_config.xml`.
- The 26.3 and 26.8 server images listen on all interfaces. The 26.12 image listens only on loopback
  unless a password is set through its env vars, `CLICKHOUSE_SKIP_USER_SETUP=1` is set, or config
  sets `listen_host`. We set both and own the users config.
- The image ships a `remote_servers` entry named `default`. Replace the whole section so that only
  our cluster exists.
- The image has its own `config.d` file, and files merge in name order. Generated config must sort
  after the image's, and user-supplied files after ours, in the order they were added.
- Passwords can contain any character. Escape them or store a SHA-256 hash.
- The image's `default` user has no password. We limit it to loopback instead of removing it, because
  dictionaries with a local source log in as `default`.
- The 26.12 server image has no shell, so nothing may depend on running commands in a container.
- Each server needs the same container hostname, network alias, `interserver_http_host` and
  `{replica}` macro.
- Servers start in parallel, so some can't resolve their peers at first. If readiness is slow or DDL
  tasks don't find their host, suspect the DNS cache.

### Startup

- Keeper has to serve requests before a server starts. A server that can't reach it on the first try
  waits 5 s before it looks at the `ON CLUSTER` queue again.
- A lone Keeper waits for its election timeout before it serves: 1 to 2 s by default, 200 to 400 ms
  in our config.
- A server uses 200 to 300 MiB right after starting. With a 256 MiB limit, 26.3 and 26.12 never
  become ready. 512 MiB works, so that's the builder's minimum.

### Timeouts

- Keeper raises a client's session timeout to its own `min_session_timeout_ms` (10000 by default)
  and caps it at `session_timeout_ms` (100000). `keeperSessionTimeout(3s)` therefore needs Keeper's
  `coordination_settings` changed as well as the servers' config.
- `session_timeout_ms` in `system.zookeeper_connection` is what the server asked for. What Keeper
  granted is `to=` in the answer to its `cons` command.
- The 26.3 client only checks the session timeout after `operation_timeout_ms` (10000 by default), so
  we lower that too. Otherwise a 3 s session takes 10 s to time out there.
- With Keeper paused, an INSERT with default settings never gets to `TABLE_IS_READ_ONLY` (242). It
  retries past our query timeout and fails after 120 s with code 159. With
  `insert_keeper_max_retries=0` it gets 999 if it was waiting when the session timed out, and 242
  after that.
- A call that timed out isn't undone. A paused server runs the statement once it's unpaused, and a
  retrying INSERT goes through once Keeper is back.
- Without Keeper, reading `system.distributed_ddl_queue` or `system.zookeeper` hangs for a minute.
- ClickHouse reports an unfinished `ON CLUSTER` task up to a second after
  `distributed_ddl_task_timeout`. `build()` therefore wants 2 s more for the query timeout.
- A server that lost its Keeper session takes `ON CLUSTER` tasks again about 1 s after it's unpaused.
  Paused once more within that second, it needs 5 s. Tests with a short session must not pause the
  same server twice in a row.
- `SYSTEM SYNC REPLICA` takes its timeout from the `receive_timeout` setting. Pass the time left
  with each call.
- A paused container still accepts TCP connections and then never answers. Every query needs a
  timeout that also covers reading the body. Force HTTP/1.1.

### HTTP errors

- `ON CLUSTER` streams a row per host, so a 200 can be sent before the timeout error happens. Send
  `http_wait_end_of_query=1` so that the status and `X-ClickHouse-Exception-Code` are right. Without
  it, a timed-out `ON CLUSTER` really does arrive as a 200, with the error in the body.
  `wait_end_of_query` is the deprecated name.
- An unfinished `ON CLUSTER` task gives code 159 (`TIMEOUT_EXCEEDED`).

### Logs

- Servers and Keeper log to files unless `<logger><console>1</console></logger>` is set. Without it,
  `logs()` and startup failure messages are nearly empty.
- The trace, metric, text and processors profile system logs waste CI resources. Turn them off, but
  keep `query_log`.

### Schema comparison

- Materialized views without a `TO` table have inner tables named by UUID. Created separately on
  each server, they look like drift. Compare them by view, not by raw name.

## Behaviour to keep right

- **Readiness:** from every server, `clusterAllReplicas` with `skip_unavailable_shards=0` returns
  `shards * replicas` rows and a `system.zookeeper` read works. HTTP answering isn't enough. On
  timeout, name the servers that weren't ready and include their logs.
- **`stop()`** works when servers or Keeper are paused, and when `start()` failed halfway.
- **`awaitReplication()`** syncs every replicated table on every server within one deadline.
- **`awaitDdlQueue()`** uses `system.distributed_ddl_queue`. A server that hasn't finished a task has
  the status `Inactive` or `Active`, not NULL. A task that finished with an error is finished, or one
  deliberately failing DDL would break every later call on a shared cluster.
- **`schemaReport()`** queries each server directly, so an unreachable server is an error and never
  looks like a missing table.
