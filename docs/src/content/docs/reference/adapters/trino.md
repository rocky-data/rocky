---
title: Trino adapter
description: Connect Rocky to Trino (Beta) — fields, authentication, which strategies run, what fails, and how a full refresh replaces a table
sidebar:
  order: 12
---

The Trino adapter is **Beta**. It sends SQL to the coordinator's `/v1/statement` HTTP API. Trino is a warehouse (data) adapter only. It does not discover sources.

Several strategies do not work on Trino. Read [Strategies](#strategies) before you choose one. Most of these fail at `rocky run`, not at `rocky compile`.

## Fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `host` | string | Yes | Coordinator URL with its scheme, for example `https://trino.example.com:8443`. |
| `token` | string | See below | JWT, sent as `Authorization: Bearer <token>`. |
| `username` | string | Yes | The Trino user, sent as `X-Trino-User`. |
| `password` | string | See below | Password for Basic authentication. |
| `database` | string | No | The session's default catalog (`X-Trino-Catalog`). |
| `timeout_secs` | integer | No | Per-statement timeout. Default `300`. See [Timeouts and retries](#timeouts-and-retries). |

```toml
[adapter.trino]
type = "trino"
host = "${TRINO_HOST}"              # https://coordinator:8443
username = "${TRINO_USER}"
password = "${TRINO_PASSWORD}"
database = "lake"
```

The Trino adapter reads no `[adapter.NAME.extra]` keys. It has no setting for a default schema, so write the schema in each table name in your model SQL.

`rocky validate` does not check the Trino fields. A missing `host` or credential fails when a command builds the adapter.

`rocky init --template trino <dir>` writes a starter transformation project. The template uses a password. For a JWT, uncomment its `token` line.

## Authentication

Set one of these:

- **JWT:** `token` and `username`.
- **Basic:** `username` and `password`.

If you set both `token` and `password`, Rocky uses the token. Set `username` with a token too. Without it, the first query fails. OAuth 2.0 and Kerberos are not supported.

:::caution[Use HTTPS]
Rocky does not require HTTPS. With an `http://` host, Rocky sends the credential in clear text. By default, a Trino coordinator refuses a password over plain HTTP.
:::

A local `trinodb/trino` container with its default configuration has no authentication. To connect to it over `http://`, set `username` and any non-empty `token`.

Rocky follows the coordinator's `nextUri` only when its scheme, host and port match `host`. Check this if a proxy sits in front of the coordinator.

## Names, catalogs and schemas

Rocky writes each table as `"catalog"."schema"."table"`. A name may hold only letters, digits and `_`.

| Setting | On Trino |
|---------|----------|
| `auto_create_schemas = true` | Rocky runs `CREATE SCHEMA IF NOT EXISTS "catalog"."schema"`. |
| `auto_create_catalogs = true` | Rocky runs no `CREATE CATALOG`. Configure catalogs on the Trino server. |

Each session uses the UTC time zone.

## Strategies

The Trino connector behind a catalog decides part of this. For example, the `memory` connector cannot delete rows.

The results below come from the Rocky code and one manual run, not from a maintained test. That run used Trino 484, the `memory` connector and an Iceberg catalog with a test-only file metastore.

| Strategy | On Trino |
|----------|----------|
| `full_refresh` | A staged swap. Not atomic, see below. |
| `view` | `CREATE OR REPLACE VIEW`. The connector must support views. |
| `incremental` (append) | `INSERT INTO … SELECT` with the watermark filter. |
| `delete_insert` | A `DELETE` of the incoming keys, then an `INSERT`. Not atomic. The connector must support `DELETE`. |
| `merge`, `incremental` with `unique_key` | **Not supported.** The run fails with `MERGE not supported by the Trino adapter v0`. |
| `time_interval`, `microbatch` | Works. The partition overwrite is not atomic. See [Time intervals](#time-interval-overwrites-are-not-atomic). |
| Snapshot models | Works on a connector that supports `MERGE` and `UPDATE`, such as Iceberg. On the `memory` connector the first run works, and the second run fails with `This connector does not support modifying table rows`. |
| `materialized_view` | **Not supported.** The run fails. |
| `dynamic_table` | **Not supported.** It is a Snowflake strategy. The run fails. |
| `content_addressed` | Not tested on Trino. Rocky does not refuse it. It writes files to object storage itself. |
| User-defined functions | Refused. `rocky compile` reports `E051` on a model that calls one. |

`rocky compile` does not report the `merge` or `materialized_view` failures. `rocky emit-sql` does: it lists those models as not emitted.

A snapshot pipeline (`[pipeline.NAME] type = "snapshot"`) is a different path from a snapshot model. The [Snapshot reference](/reference/model-format/#snapshot) compares the two. The pipeline also uses `MERGE` and `UPDATE`, so the connector must support both. Both `rocky snapshot` and `rocky run` on a snapshot pipeline were run on Trino 484 with Iceberg: a new key, a changed row, a deleted key (`invalidate_hard_deletes = true`) and a repeat run that changes nothing.

### How a full refresh replaces a table

Trino has no atomic table replace that works on every connector. So Rocky builds a new table and renames it into place:

```
1. CREATE TABLE t__rocky_stage AS <select>       fails: t is untouched
2. ALTER TABLE IF EXISTS t RENAME TO t__rocky_old
                                                 fails: t is untouched
3. ALTER TABLE t__rocky_stage RENAME TO t        fails: Rocky renames old back
4. DROP TABLE IF EXISTS t__rocky_old             fails: warning only
```

**Between step 2 and step 3, no table has the name `t`.** A query in that window fails.

If a run stops in that window, the old data stays in `t__rocky_old`. The next run renames it back first. If the rename in step 3 and the restore both fail, Rocky cannot tell which rename the warehouse applied: an answer can be lost after the rename ran. The error says what each mix of `t` and `t__rocky_old` means, and prints the `ALTER TABLE` statement that restores the table. Rocky does not run that table again in the same run.

A later run of an incremental table checks for this state too. If `t__rocky_old` sits beside `t` and `t` holds rows newer than the stored watermark, most likely the final rename was applied but its watermark was not recorded. `t__rocky_old` can also be older: a swap could not drop it, then a copy failed part way. Rocky refuses that table rather than append rows `t` already holds. The two fixes below assume `t__rocky_old` is the table the rebuild moved aside. If it is older, check both tables before you drop either one. Otherwise, drop `t`, not `t__rocky_old`: the next run restores `t__rocky_old` and rebuilds it. Or keep the rebuilt table. First check that `t` holds every source row up to its maximum: rows missing below it, for example after a copy that wrote only some rows, are never copied again. Then run `rocky state reconcile-watermark --pipeline <name> --table <catalog.schema.table>`, which stores the maximum of `t` as the watermark, and drop `t__rocky_old`. If `t` holds no row newer than the watermark, the copy goes on with a warning. That is most likely the leftover of a failed step 4, but check that `t` holds the rows you need before you drop `t__rocky_old`. If `t` has no timestamp value at all (it is empty, or the column is all NULL), `t__rocky_old` may hold the only copy of the older rows: check both tables before you drop either.

An incremental or microbatch table rebuilt by a schema drift holds rows past its stored watermark until the run ends. So, once the new table is in and before step 4, Rocky marks the watermark `append_unconfirmed`. The end of the run writes the new watermark and clears the mark. If the process is killed first, the next run refuses the table. Check `t`, then run `rocky state reconcile-watermark --pipeline <name> --table <catalog.schema.table>` or copy it once with `full_refresh`. A `full_refresh` copy can store the run time as the watermark instead of the newest timestamp in `t`. After the last one, run `rocky state reconcile-watermark --pipeline <name> --table <catalog.schema.table>` before the next incremental run. If the run time stays stored, that run can skip a late source row with an older timestamp. With a remote `[state]` backend, a killed run does not upload the mark. The run uploads its append plan before the first copy instead, and the next run refuses a table with rows past the stored watermark. See [Recovering an interrupted replication](/concepts/incremental/#recovering-an-interrupted-replication).

Rocky never drops a working table that the current run did not create. A leftover `t__rocky_stage`, or a `t__rocky_old` beside a live `t`, stops the next rebuild of `t`. Check the table, then drop it. Before you drop `t__rocky_old`, check that `t` holds the rows you need: if `t` is empty or incomplete, `t__rocky_old` may hold the only copy of the older rows.

- The first run has nothing to swap. It runs one `CREATE TABLE … AS`.
- Later runs need a connector that can rename tables.
- A target name must not end in `__rocky_stage` or `__rocky_old`.
- The new table comes from `CREATE TABLE … AS`. Rocky does not copy grants or table properties from the old table.

### `delete_insert` is not atomic

Rocky sends the `DELETE` and the `INSERT` as two separate statements. If the `INSERT` fails, the deleted rows stay deleted. Fix the cause and run the model again.

### Time-interval overwrites are not atomic

Rocky writes each window bound as a typed `TIMESTAMP` literal:

```sql
DELETE FROM "lake"."marts"."daily"
WHERE order_ts >= TIMESTAMP '2026-01-01 00:00:00' AND order_ts < TIMESTAMP '2026-01-02 00:00:00'
```

`@start_date` and `@end_date` in your model SQL get the same literal. It compares with a `DATE`, `TIMESTAMP` or `TIMESTAMP WITH TIME ZONE` column. The session time zone is UTC, so the window is in UTC. `microbatch` is the same strategy under another name.

Rocky runs the `DELETE`, then the `INSERT`, as two statements. If the `INSERT` fails, the partition stays empty. Rocky marks every partition of the failed batch as failed, so `rocky run --missing` runs them again. The target connector must support `DELETE` (Iceberg does; `memory` does not).

## Timeouts and retries

When `timeout_secs` passes, Rocky asks Trino to cancel the query (`DELETE /v1/query/{id}`). Rocky does not retry it. Each HTTP request also has a 120-second limit. If the coordinator does not answer the submit, Rocky has no query id to cancel, so the query may still run.

A forced exit of `rocky run` also asks Trino to cancel the queries in progress.

[`[adapter.NAME.retry]`](/reference/configuration/#adapternameretry) has no effect on Trino. Two other mechanisms apply:

- The adapter reads a result page again after a connection error, a timeout, or a `502`, `503` or `504`. It reads the same page at most 3 more times in a row, then asks Trino to cancel. It reads again after a `429` until the timeout. The adapter never submits the query again.
- [`[resilience]`](/reference/configuration/#resilience) can run a whole model again after a transient error.

## Other limits

| Feature | On Trino |
|---------|----------|
| Source discovery | None. A replication pipeline needs a separate discovery adapter. |
| Governance (grants, tags) | **Silently ignored.** Rocky runs no statement and reports no error. |
| `rocky load` | Not supported. |
| Checksum-bisection diff (`rocky preview diff --algorithm bisection`) | Not supported. |

For which column type changes Rocky applies in place, see [Schema drift](/concepts/schema-drift/).

## Testing

The live tests are narrow. They cover a `SELECT`, a create, insert, read and drop cycle, a failed staged replace, string literals, the UTC session, one Iceberg type widening, the snapshot surrogate key and a snapshot pipeline's SQL on Iceberg. They do not run the strategies above through `rocky run`. CI does not run them.

```bash
cargo test -p rocky-trino --features trino-conformance -- --ignored
```

The header of `engine/crates/rocky-trino/tests/conformance.rs` describes the server they need.

## See also

- [`[adapter.NAME]`](/reference/configuration/#adaptername) — fields shared by every adapter type
- [Compiler diagnostics](/concepts/compiler/) — `E051`
