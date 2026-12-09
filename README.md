# postgres-charglt
PostgreSQL implementation of [Charglt](https://github.com/srmadscience/voltdb-charglt)

It has the same basic functionality as charglt, adapted for PostgreSQL — see TODO for known gaps.

Far more documentation about the benchmark itself is available at the link above.

## See Also:

* [aerospike-charglt](https://github.com/srmadscience/aerospike-charglt)
* [lakebase-charglt](https://github.com/srmadscience/lakebase-charglt)
* [mariadb-charglt](https://github.com/srmadscience/mariadb-charglt)
* [mongodb-charglt](https://github.com/srmadscience/mongodb-charglt)
* [mysql-charglt](https://github.com/srmadscience/mysql-charglt)
* [oracle-charglt](https://github.com/srmadscience/oracle-charglt)
* [redis-charglt](https://github.com/srmadscience/redis-charglt)
* [s2-charglt](https://github.com/srmadscience/s2-charglt)
* [voltdb-charglt](https://github.com/srmadscience/voltdb-charglt)

## Prerequisites

* PostgreSQL 12 or later (generated column support required)
* Java 21
* Maven

## Installation

1. Create the database:
```sql
CREATE DATABASE charglt;
```

2. Connect to the `charglt` database and run the schema DDL:
```
psql -d charglt -f ddl/create_db.sql
```

3. Run the stored functions DDL:
```
psql -d charglt -f ddl/create_procs.sql
```

4. Optionally enable Kafka event streaming (uses `pg_notify` by default):
```
psql -d charglt -f ddl/send_to_kafka.sql
```

## Configuration

Connection details are set via environment variables:

| Variable | Default (fallback) | Description |
|---|---|---|
| `PG_HOST` | first CLI argument | PostgreSQL host (single host or comma-separated list for failover) |
| `PG_USER` | CLI argument | Database user |
| `PG_PASSWORD` | CLI argument | Database password |
| `PG_PORT` | `5432` | Port |
| `PG_DATABASE` | `charglt` | Database name |
| `PG_SSLMODE` | driver default | JDBC `sslmode`, e.g. `require` |

## Databricks Lakebase

The benchmark runs unchanged on a Databricks Lakebase Autoscaling project. `lakebase-env.sh` looks up the endpoint's
host, generates a one-hour OAuth token to use as the password, and exports the `PG_*` variables (and `PGHOST` etc.
for `psql`):

```
. ./lakebase-env.sh path/to/databricks.properties   # needs databricks.host and databricks.token
psql -d databricks_postgres -c 'CREATE DATABASE charglt'
psql -d charglt -f ddl/create_db.sql
psql -d charglt -f ddl/create_procs.sql
```

`LAKEBASE_PROJECT` (default `charglt`), `LAKEBASE_BRANCH` (default `production`) and `LAKEBASE_ENDPOINT`
(default `primary`) select the endpoint. The hostname, username and password CLI arguments are then ignored.
Re-source the script before each run: new logins need an unexpired token.

Every call is a network round trip, so when running far from the endpoint use plenty of loader threads and
benchmark workers.

### Example results

> **Disclaimer:** these numbers come from a smoke test, run only to show that the benchmark works on Lakebase.
> They are not a performance benchmark, and should not be quoted or used to compare Lakebase with other databases.

These runs used a Free Edition workspace (Postgres 17, 1 CU, AWS us-east-2), with the client on a Mac about
130 ms away (round-trip time). They show the benchmark working, not what Lakebase can do: throughput is limited by
round trips, and grows almost in step with the number of workers.

Loading 10,000 users (`CreateChargingDemoData`):

| Threads | Users per second |
|---|---|
| 1 | ~4 |
| 16 | 58 |

`ChargingDemoTransactions` with 10,000 users, 60 seconds, and 2 tpms requested (so it reports
`UNABLE_TO_MEET_REQUESTED_TPS`):

| Workers | Transactions | TPS | ReportQuotaUsage median / p99 (ms) | AddCredit median / p99 (ms) |
|---|---|---|---|---|
| 16 | 6,018 | 99 | 588 / 1,703 | 571 / 1,691 |
| 100 | 34,698 | 569 | 428 / 1,683 | 417 / 1,658 |
| 150 | 50,998 | 836 | 421 / 1,634 | 404 / 1,614 |
| 200 | 71,544 | 1,173 | 445 / 1,616 | 443 / 1,674 |

Latencies are measured at the client and include time waiting in the client's queue (a median of 443 ms with
16 workers and 279 ms with 100).

Throughput stays at about 5.7 TPS per worker from 100 to 200 workers, and median latency does not rise, so the
1 CU endpoint is not saturated: the round trip is the limit. The endpoint allows 225 connections (7 reserved for
superusers), so about 200 workers is as far as this client can go. Finding the endpoint's real limit would need a
client in the same region.

`ChargingDemoTransactions` with 200 workers for 30 minutes:

| Workers | Duration | Transactions | TPS | ReportQuotaUsage median / p99 (ms) | AddCredit median / p99 (ms) |
|---|---|---|---|---|---|
| 200 | 30 min | 2,063,974 | 1,146 | 422 / 1,574 | 420 / 1,574 |

Averaged over 30 minutes, throughput and latency are close to the 60-second run with 200 workers.

### For comparison: a local PostgreSQL server

> **Disclaimer:** also a smoke test, not a benchmark. The gap below is almost all network distance (1.6 ms
> versus 130 ms round trip), not a measure of Lakebase against PostgreSQL.

The same runs against PostgreSQL 18.6 on an untuned Ubuntu server on the client's LAN (about 1.6 ms round
trip, default `shared_buffers` of 128 MB, `max_connections` of 100):

| Threads | Users per second (10,000 users) |
|---|---|
| 1 | 1,604 |
| 16 | 11,210 |

| Workers | Transactions | TPS | ReportQuotaUsage median / p99 (ms) | AddCredit median / p99 (ms) |
|---|---|---|---|---|
| 16 | 106,095 | 1,768 | 29 / 94 | 30 / 94 |
| 64 | 238,744 | 3,979 | 8 / 56 | 8 / 60 |

100 workers is not possible there: with 3 of the 100 connections reserved for superusers, the run cannot open
enough connections.

## Running the benchmark

### Load data — CreateChargingDemoData

```
hostname usercount tpms maxinitialcredit username password [threadcount]
```

Example — load 100,000 users at up to 10 transactions per millisecond, each starting with up to 1,000 units of credit:
```
10.13.1.101 100000 10 1000 postgres mypassword
```

`threadcount` (default 1) splits the load across that many threads, each with its own connection.

If a user's row is locked by another session, the thread rolls back, redoes the upserts (up to 100) it hadn't
committed, and gives up with an error after 10 retries.

### Transaction benchmark — ChargingDemoTransactions

```
hostname usercount tpms durationseconds queryseconds username password workercount
```

Example — run against 100,000 users at 10 tpms for 120 seconds, printing global stats every 30 seconds, using a single thread:
```
10.13.1.101 100000 10 120 30 postgres mypassword 0
```

The reported TPS counts only calls sent to the database. By default a user's calls always go to the same worker,
and a user who already has a call in flight is skipped (and counted as skipped), so two calls for one user never
overlap. Set `CHARGLT_SAME_USER_CONCURRENCY=true` to send each call to any worker without skipping, so calls for
the same user run at the same time and compete for its row lock.

A call that finds its user's row locked fails at once with SQLSTATE `55P03`. The client retries it up to 10 times,
with the same transaction ID, after a random delay of up to 5 ms, doubling to a limit of 50 ms; the reported latency
includes the retries. If the row is still locked the call is abandoned: it changed nothing, and the next
`ReportQuotaUsage` for that user reports the usage instead. Abandoned calls don't count towards TPS. Each run prints
the number of attempts that found the row locked and the number of calls abandoned (counters `ROW_LOCKED` and
`ROW_LOCKED_GAVE_UP`). Any other error is logged, counted as a failed call, and the worker carries on.

The example results above were measured when TPS also counted skipped calls, and before `NOWAIT`. For measurements
of the lock's cost at 10,000 down to 10 users, see
[lakebase-charglt](https://github.com/srmadscience/lakebase-charglt#many-calls-for-the-same-user-at-once).

### Key-Value store benchmark — ChargingDemoKVStore

```
hostname usercount tpms durationseconds queryseconds jsonsize deltaproportion username password workercount
```

Example — 100 users, 1 tpms, 60 seconds, stats every 15 seconds, 100-byte JSON payloads, 50% delta updates:
```
10.13.1.101 100 1 60 15 100 50 postgres mypassword 0
```

### Delete data — DeleteChargingDemoData

```
hostname usercount tpms username password
```

## Tests

`DDLTest` calls each function and checks its status codes and the rows it changes. `mvn test` (and so
`mvn package`) runs it, so it needs a `charglt` database with both DDL files loaded, on port 5432. Set
`PG_HOST`, `PG_USER` and `PG_PASSWORD` to point at it:

```
PG_HOST=127.0.0.1 PG_USER=root PG_PASSWORD=... mvn test
```

To build without a database, use `mvn package -DskipTests`.

**`DDLTest` deletes every row in `user_table`, `user_usage_table` and `user_recent_transactions`**, so
reload users with `CreateChargingDemoData` after running it.

## Schema notes

* `user_table.user_json_object` is stored as `JSONB`.
* `user_json_cardid` is a generated column (`BIGINT`) computed from `user_json_object->>'loyaltySchemeNumber'`, automatically indexed.
* All stored procedures are implemented as PL/pgSQL **functions** and are called with `SELECT * FROM FunctionName(...)`.
* `ReportQuotaUsage`, `AddCredit` and `UpsertUser` lock the user's row with `SELECT ... FOR UPDATE NOWAIT` before reading anything, so calls for one user never overlap. Without the lock, each statement takes its own Read Committed snapshot with nothing held, and concurrent calls for one user can over-allocate credit or fail the duplicate-transaction check. If another transaction has the row, the call fails at once with SQLSTATE `55P03` (`lock_not_available`), having changed nothing, and can be retried with the same transaction ID. Outside autocommit, the caller's transaction has to be rolled back first. Each failure is also an `ERROR` in the server log.
* The key-value functions (`GetAndLockUser`, `UpdateLockedUser`) and `DelUser` don't use `FOR UPDATE`, so they still wait for a locked row.
* Kafka integration is stubbed using `pg_notify` on the `charglt` channel. Use `LISTEN charglt` in a client to receive events, or replace `send_to_kafka.sql` with a real Kafka FDW integration.

## Removing the schema

```
psql -d charglt -f ddl/remove_db.sql
```

## TODO

* Implement `ShowCurrentAllocations` (running totals), present in the VoltDB original.
* Scaled multi-worker tests have not yet been validated end-to-end.
