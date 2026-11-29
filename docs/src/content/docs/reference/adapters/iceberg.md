---
title: Iceberg discovery adapter
description: List the namespaces and tables of an Apache Iceberg REST catalog as Rocky sources. Discovery only
sidebar:
  order: 13
---

The `iceberg` adapter lists namespaces and tables from an Apache Iceberg REST catalog. It is a **discovery** adapter: it reads metadata and moves no data. The pipeline's source adapter reads the rows.

## What this adapter is not

Rocky uses the word "Iceberg" in several places. This page covers only `type = "iceberg"` in an `[adapter.NAME]` block.

| You want to | Use |
|-------------|-----|
| Write Iceberg tables from DuckDB | [`[[adapter.NAME.attach]]` with `type = "iceberg"`](/reference/adapters/duckdb/#iceberg-catalogs) |
| Create Iceberg tables with Spark | [`table_format = "iceberg"`](/reference/adapters/spark/#names-and-table-format) |
| Publish Iceberg metadata from Delta (UniForm) | [Content-addressed materialization](/concepts/content-addressed/) |

## Fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `kind` | string | Yes | Must be `"discovery"`. |
| `host` | string | Yes | REST catalog base URL. Rocky appends `/v1/…` to it. |
| `token` | string | No | A fixed token, sent as `Authorization: Bearer <token>`. |

`rocky validate` refuses a block without `kind = "discovery"` (`V032`). It does not check `host`. A missing `host` fails when a command builds the adapter.

```toml
[adapter.catalog]
type = "iceberg"
kind = "discovery"
host = "${ICEBERG_REST_URL}"
token = "${ICEBERG_TOKEN}"
```

A pipeline names this adapter in `source.discovery`:

```toml
[pipeline.bronze.source]
adapter = "prod"            # the warehouse that reads the tables

[pipeline.bronze.source.discovery]
adapter = "catalog"
```

## How discovery maps the catalog

Run `rocky discover` to see the result. Rocky sends two kinds of request:

| Request | Used for |
|---------|----------|
| `GET {host}/v1/namespaces` | List the namespaces. |
| `GET {host}/v1/namespaces/{namespace}/tables` | List the tables of each matching namespace. |

1. Rocky joins the levels of a namespace with `.`. The namespace `["sales", "eu"]` becomes `sales.eu`.
2. Rocky keeps the namespaces whose joined name starts with the pipeline's `schema_pattern` prefix. The match is case-sensitive.
3. Each namespace becomes one source, with `source_type` `iceberg`. The namespace name is the source schema.
4. Each table in the namespace becomes a table of that source.

`rocky doctor --check auth` checks the connection by listing the namespaces.

## When a request fails

If the namespace list fails, the command fails.

If the table list of one namespace fails, Rocky reports that namespace under `failed_sources` with an `error_class`. It still returns the other namespaces.

Each request has a 10-second connect timeout and a 120-second total timeout. Rocky retries a connection error, a timeout, a `429` and a `5xx`. These keys of [`[adapter.NAME.retry]`](/reference/configuration/#adapternameretry) control it:

| Key | Default |
|-----|---------|
| `max_retries` | `3` |
| `initial_backoff_ms` | `1000` |
| `max_backoff_ms` | `30000` |
| `backoff_multiplier` | `2.0` |

The other retry keys have no effect on this adapter.

## Limits

- **No pagination.** Rocky ignores `next-page-token`. If the catalog returns the list in pages, Rocky sees only the first page, with no warning.
- **No catalog prefix.** Rocky does not call `/v1/config`, and does not add the `{prefix}` segment that some catalogs require.
- **No nested listing.** Rocky does not send `parent=`. It sees only the namespaces that the first request returns.
- **No OAuth 2.0.** Rocky does not fetch or refresh a token.
- **Dotted names.** A multi-level namespace has a `.` in its joined name. A dot is not allowed in a schema name that Rocky generates. For example, `schema_template = "staging__{source}"` fails when `{source}` holds a dot. A single level that contains a dot is also read back as two levels.
- **No sync state.** `last_sync_at` is always empty. `rocky validate` refuses `[pipeline.NAME.source.discovery.sync]` with `wait = true` for this adapter (`V046`), so `trigger = true` is not available either.

## See also

- [`[adapter.NAME]`](/reference/configuration/#adaptername) — fields shared by every adapter type
- [Fivetran](/reference/adapters/fivetran/) and [Airbyte](/reference/adapters/airbyte/) — the other API discovery adapters
