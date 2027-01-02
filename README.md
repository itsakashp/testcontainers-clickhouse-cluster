# testcontainers-clickhouse-cluster

A real sharded, replicated ClickHouse cluster for your Java tests, from two numbers.

```java
@Container
static final ClickHouseTestCluster cluster =
        ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                .shards(2)
                .replicas(2)
                .build(); // 4 servers + 1 Keeper, ready for ON CLUSTER DDL
```

> **Status:** 0.1.0 is tested on ClickHouse 26.3, 26.8 and 26.12. The API may change before 1.0.

## Why

Anything that depends on cluster behaviour needs more than one server to test: `ON CLUSTER` DDL, `Distributed` tables, `ReplicatedMergeTree`, `EXCHANGE TABLES ... ON CLUSTER`. The official Testcontainers ClickHouse module starts one server. So teams copy a docker-compose folder, hand-write `remote_servers`, macros and Keeper config, add `Thread.sleep` until replication catches up, and never test what happens when a server is down.

This library builds the whole cluster from two numbers, waits until it's actually usable, and lets you break it on purpose.

## Features

- **Any topology.** `shards(2).replicas(2)` gives you 4 servers and a Keeper on a private Docker network. `remote_servers`, the `{cluster}`, `{shard}` and `{replica}` macros, an inter-server secret and a test user are generated for you.
- **Ready means ready.** `start()` returns once every server answers, holds a Keeper session and can reach every other server.
- **Failure injection.** Pause any server, or Keeper, to reproduce half-applied `ON CLUSTER` DDL and read-only replicas.
- **Waits, not sleeps.** `awaitReplication()` and `awaitDdlQueue()`.
- **Schema drift checks.** `assertSchemaConsistent()` compares the table definitions on every server, down to TTLs, indexes and view queries, and fails with a readable diff.
- **No driver lock-in.** The library talks to ClickHouse over HTTP. Use JDBC, the ClickHouse Java client or anything else in your own code.
- **Fast-fail defaults.** A 5 s `ON CLUSTER` timeout, 10 s Keeper sessions and a 1 GiB memory limit per server.

## Requirements

- Java 17+
- Docker, or another container runtime that Testcontainers supports
- Testcontainers 2.x
- ClickHouse: the LTS releases ClickHouse currently supports (26.3 and 26.8 at the time of writing)

## Install

Maven:

```xml
<dependency>
    <groupId>io.github.itsakashp</groupId>
    <artifactId>testcontainers-clickhouse-cluster</artifactId>
    <version>0.1.0</version>
    <scope>test</scope>
</dependency>
<!-- for @Testcontainers and @Container; any 2.x version -->
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>testcontainers-junit-jupiter</artifactId>
    <version>2.0.5</version>
    <scope>test</scope>
</dependency>
```

Gradle:

```kotlin
testImplementation("io.github.itsakashp:testcontainers-clickhouse-cluster:0.1.0")
testImplementation("org.testcontainers:testcontainers-junit-jupiter:2.0.5")
```

## Quick start

```java
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.itsakashp.clickhouse.testcluster.ClickHouseTestCluster;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class OrdersClusterTest {

    @Container
    static final ClickHouseTestCluster cluster =
            ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                    .shards(2)
                    .replicas(2)
                    .build(); // 4 servers + 1 Keeper, ready for ON CLUSTER DDL

    @Test
    void distributedInsertLandsOnBothShards() {
        cluster.execute("""
                CREATE TABLE default.orders_local ON CLUSTER '{cluster}' (
                    id     UInt64,
                    amount Decimal(18, 2)
                )
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """);
        cluster.execute("""
                CREATE TABLE default.orders ON CLUSTER '{cluster}' AS default.orders_local
                ENGINE = Distributed('{cluster}', default, orders_local, cityHash64(id))
                """);

        cluster.execute("INSERT INTO default.orders SELECT number, number FROM numbers(1000)");
        cluster.execute("SYSTEM FLUSH DISTRIBUTED default.orders");
        cluster.awaitReplication();

        assertEquals("1000", cluster.query("SELECT count() FROM default.orders"));
        assertEquals("2", cluster.query("SELECT uniqExact(_shard_num) FROM default.orders"));
        cluster.assertSchemaConsistent();
    }
}
```

Write `ON CLUSTER '{cluster}'` and use the `{shard}` and `{replica}` macros exactly as you would in production. They're defined on every server.

## Break it on purpose

Add this to the class above. It creates its own table, so it also runs on its own (extra imports: `ClusterNode`, `ClusterQueryException`, `assertThrows`):

```java
@Test
void onClusterDdlCatchesUpWhenAReplicaComesBack() {
    cluster.execute("""
            CREATE TABLE default.events_local ON CLUSTER '{cluster}' (id UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
            ORDER BY id
            """);

    ClusterNode replica = cluster.node(2, 2);
    replica.pause();

    // Reaches 3 of the 4 servers, then times out waiting for the paused one
    ClusterQueryException e = assertThrows(ClusterQueryException.class, () -> cluster.execute(
            "ALTER TABLE default.events_local ON CLUSTER '{cluster}' ADD COLUMN note String"));
    assertEquals(ClusterQueryException.TIMEOUT_EXCEEDED, e.errorCode());

    replica.unpause();
    cluster.awaitDdlQueue();    // the paused server picks the task up from Keeper...
    cluster.awaitReplication(); // ...and catches up on the metadata change
    cluster.assertSchemaConsistent();
}
```

Pause `cluster.keeper()` instead to see how your code behaves when replicated tables lose Keeper. They turn read-only once the Keeper session times out, after 10 s by default. `SELECT` still works, but `INSERT` keeps retrying, by default for longer than the library's query timeout. With `SETTINGS insert_keeper_max_retries = 0` it fails with `ClusterQueryException.TABLE_IS_READ_ONLY`, or with `KEEPER_EXCEPTION` if you sent it before the session timed out.

A call that timed out isn't undone. A paused server runs the statement once it's unpaused, and a retrying `INSERT` goes through once Keeper is back.

## Check for schema drift

`assertSchemaConsistent()` fails when the servers don't all have the same tables, for example because someone forgot `ON CLUSTER`. It says which server, which table and what differs:

```text
Schema drift in cluster test_cluster: 2 differences
  TTL_MISMATCH    default.orders on ch-s2-r1, ch-s2-r2: TTL is none, not day + toIntervalDay(90)
  INDEX_MISMATCH  default.orders on ch-s2-r1, ch-s2-r2: index by_day is missing
```

It compares:

- which tables exist, with their engines and comments. For a `Distributed` table, also its cluster, target table and sharding key
- sorting, partition, primary and sampling keys, TTLs and settings
- columns, with their order, types, defaults, codecs and comments
- data-skipping indexes, projections and constraints
- the queries of views and materialized views

Anything else isn't compared, such as the arguments of other engines, TTLs of single columns and the `TO` table of a materialized view. Version 0.1.0 compares less: which tables exist, engines, keys, and the order, types and defaults of columns.

ClickHouse doesn't replicate an `ALTER` that only changes settings or comments. Without `ON CLUSTER`, it stays on the server it ran on, even for a replicated table.

`schemaReport()` returns the same differences as a list. Each one has a kind, such as `COMMENT_MISMATCH`, so a test can leave out what it doesn't care about.

## API at a glance

```java
var cluster = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
        .shards(2).replicas(2)          // 4 servers + 1 Keeper
        .build();

cluster.start();                        // or let @Container do it
cluster.jdbcUrl();                      // entry server: shard 1, replica 1
cluster.execute(sql);                   // run a statement on the entry server
cluster.query(sql);                     // run a query, get TabSeparated text back
cluster.node(2, 1).query(sql);          // any server, by shard and replica (1-based)
cluster.nodes();                        // every server: s1-r1, s1-r2, s2-r1, ...
cluster.node(2, 2).pause();             // freeze a server; unpause() resumes it
cluster.keeper().pause();               // freeze Keeper
cluster.awaitReplication();             // wait until every replica has caught up
cluster.awaitDdlQueue();                // wait until every ON CLUSTER task has finished
cluster.assertSchemaConsistent();       // same table definitions on every server
cluster.network();                      // attach your own containers
cluster.stop();
```

## Spring Boot

```java
@SpringBootTest
@Testcontainers
class ReportsIT {

    @Container
    static final ClickHouseTestCluster cluster =
            ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                    .shards(2)
                    .replicas(2)
                    .build();

    @DynamicPropertySource
    static void clickhouse(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", cluster::jdbcUrl);
        registry.add("spring.datasource.username", cluster::username);
        registry.add("spring.datasource.password", cluster::password);
    }
}
```

## One cluster for the whole suite

A cluster takes seconds to start, not milliseconds. Start it once per JVM and give each test class its own database (`CREATE DATABASE orders_it ON CLUSTER '{cluster}'`) instead of its own cluster:

```java
public abstract class ClusterTestBase {

    protected static final ClickHouseTestCluster CLUSTER =
            ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                    .shards(2)
                    .replicas(2)
                    .build();

    static {
        CLUSTER.start(); // once per JVM; Testcontainers removes the containers when the JVM exits
    }
}
```

## Topology

| What | Value |
|---|---|
| Servers | `ch-s{shard}-r{replica}`, e.g. `ch-s2-r1` |
| Keeper | `keeper:9181` |
| Macros | `{cluster}` is the cluster name, `{shard}` the shard number, `{replica}` the server's hostname |
| `internal_replication` | `true`: a `Distributed` insert writes to one replica per shard and replication does the rest |
| Distributed DDL | Enabled, with tasks under `/clickhouse/task_queue/ddl` |
| User | `test` / `test` |

These hostnames resolve only inside the cluster's Docker network. From your test, use `node.jdbcUrl()`, `node.httpUrl()`, or `node.host()` with the mapped ports.

## Configuration

| Builder method | Default | What it does |
|---|---|---|
| `shards(n)` | `1` | Number of shards |
| `replicas(n)` | `2` | Replicas per shard |
| `clusterName(name)` | `test_cluster` | Name in `remote_servers` and the `{cluster}` macro |
| `credentials(user, password)` | `test` / `test` | User created on every server |
| `keeperImage(image)` | `clickhouse/clickhouse-keeper` with the server's tag | Keeper image |
| `ddlTaskTimeout(duration)` | 5 s | How long `ON CLUSTER` waits for every server (ClickHouse's default is 180 s) |
| `keeperSessionTimeout(duration)` | 10 s | How quickly servers notice that Keeper is gone |
| `serverMemoryLimitMb(mb)` | `1024` | `max_server_memory_usage` on each server, at least 512 |
| `queryTimeout(duration)` | 30 s | Timeout for each query the library sends, at least 2 s longer than `ddlTaskTimeout` |
| `startupTimeout(duration)` | 2 min | How long `start()` waits for the cluster |
| `serverConfig(xml)` | none | Extra `config.d` file for every server, applied last |
| `usersConfig(xml)` | none | Extra `users.d` file for every server, applied last |

## How it works

1. Creates a private Docker network and starts one `clickhouse/clickhouse-keeper` container.
2. Starts every server in parallel with generated `config.d` and `users.d` files: `remote_servers` with an inter-server secret, macros, the Keeper connection, distributed DDL, the memory limit and the test user.
3. `start()` returns once every server answers over HTTP, holds a Keeper session and sees every other server through `clusterAllReplicas`.
4. `pause()` uses Docker's pause, which freezes the container's processes without losing state. `unpause()` resumes them.
5. The library's own queries go over HTTP with a timeout, so a paused server fails a call instead of hanging your test.

## Roadmap

- **v0.2:** check `Distributed` tables against their local tables, compare each replica's Keeper metadata with its local schema, add `node.restart()`, and add network partitions (cut a server off from Keeper or from its peers).
- **Later:** a 3-node Keeper for Keeper failover tests, an embedded-Keeper mode with fewer containers, container reuse between runs, and Spring Boot `@ServiceConnection` support.

## Non-goals

- Running ClickHouse in production. Use a Kubernetes operator for that.
- Benchmarks and load tests.
- ClickHouse Cloud, which manages sharding and replication for you.

## Contributing

Issues and pull requests are welcome. For anything bigger than a bug fix, please open an issue first so we can agree on the API.

## License

Apache License 2.0.

ClickHouse® is a registered trademark of ClickHouse, Inc. This project isn't affiliated with or endorsed by ClickHouse, Inc. or the Testcontainers project.
