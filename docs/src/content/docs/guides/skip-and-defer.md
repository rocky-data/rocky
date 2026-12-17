---
title: Skip Unchanged Models and Defer to Prod
description: When to use --skip-unchanged, when to use --defer, and when to use a full refresh. The safety contract and the limits come first.
sidebar:
  order: 13
---

`rocky run` has two opt-in flags that change *which* models build. Both are **off by default**: a plain `rocky run` is byte-identical to one without them.

- **`--skip-unchanged`** skips re-materializing a model when its logic and upstream data look unchanged. It saves cost in scheduled and CI runs.
- **`--defer`** builds only the models you selected and reads every unbuilt upstream from production. It serves the local development loop.

:::caution[Skipping is a best-effort optimization, not a correctness guarantee]
`--skip-unchanged` decides *not to rebuild* from heuristics: a logic hash plus an upstream-freshness signal. A wrong skip is silent production staleness. A missing, unreadable or ambiguous input forces a **rebuild**. But a freshness signal can hold while the data changes, and `COUNT(*)` is the weakest one. Read the [safety contract](#the-skip-unchanged-safety-contract) and its [limits](#what-the-signals-miss) before you turn it on.
:::

## `--skip-unchanged`: skip models whose inputs are unchanged

With the gate on, Rocky skips a transformation model only when **both** of these hold since its last *successful* build, and its target table still exists:

1. **Logic unchanged (B2).** The model's cosmetic-invariant logic key (a hash of the normalised SQL plus its typed structural facts) matches the recorded one. Reformatting or re-commenting does not count as a change. Altering what the SQL computes does.
2. **Upstream data unchanged (B3).** Every upstream looks stable. An upstream model must be *skipped* this run, and its latest build must have started before this model's last build started. A raw source's signature must match the recorded one. Only an `incremental` model with a timestamp column has a `MAX(<timestamp>)` to probe. A model of any other strategy (`full_refresh` included) with a raw source can skip only when `skip_rowcount_fallback` is on, which compares `COUNT(*)`.

An `incremental` model that reads a raw source follows one of two rules:

| Model | When it can skip |
|---|---|
| `lookback` above `0` | `MAX(<timestamp>)` is within `lag_tolerance_seconds` and `COUNT(*)` is unchanged, so it needs `skip_rowcount_fallback`. Its build re-reads rows below the watermark. On a warehouse with a change marker (Databricks, Snowflake, BigQuery, DuckDB), a moved marker rebuilds first, so the tolerance has no effect there. |
| No `lookback` (or `0`) | Never. It always builds, whatever its SQL, and `skip_rowcount_fallback` cannot make it skip. |

A model without a `lookback` reads only the rows above its target's own `MAX(<timestamp>)`. That value can sit below the source's, for example when the SQL filters or joins rows away, or when a `unique_key` upsert keeps the older of two rows for one key. A late row in that gap changes the output while the source `MAX(<timestamp>)` stays the same. Rocky does not try to prove from the SQL that a model copies every row.

So with `skip_rowcount_fallback` off, a model that reads a raw table does not skip. A model that reads only project models still follows their verdicts. A read counts as a project model only when it resolves to one of the model's dependencies. A `schema.table` read of a model's target is such a dependency. Any other read counts as a raw table, including a read of a table with the model's own name.

If either is in doubt, the model builds.

### Turn it on

```bash
rocky run --skip-unchanged
```

Or as a project default (the flag turns it on for one run regardless):

```toml
[run]
skip_unchanged = true
```

`--force-rebuild` guarantees a rebuild even when the gate would skip. It is the escape hatch for a change the logic hash cannot see, such as a UDF redefinition or a session-setting change:

```bash
rocky run --skip-unchanged --force-rebuild
```

### The skip-unchanged safety contract

The gate yields a skip down **exactly one** path. Every other outcome rebuilds.

```
  gate on (flag or [run] skip_unchanged; not --force-rebuild; not a shadow run)
   ─▶ model skip-eligible (static check below)
   ─▶ a prior SUCCESSFUL build with a usable logic key
   ─▶ B2: current logic key equals the recorded one
   ─▶ B3: every upstream unchanged, none built since this model
   ─▶ the target table exists
   ─▶ SKIP        (a "no" at any step ─▶ BUILD)
```

A `full_refresh` model **is** eligible. A deterministic full-refresh whose logic and inputs are unchanged produces the same table, so skipping it is safe.

### What the signals miss

- `COUNT(*)` (`skip_rowcount_fallback`) misses any change that keeps the row count: a same-count `UPDATE`, a `DELETE` plus an `INSERT`, a truncate and reload, a view redefinition or a column type change.
- On Databricks, Snowflake, BigQuery and DuckDB the gate also reads a change marker for each raw source. A same-count write moves the marker, so it now forces a rebuild. The marker can only force a build: it never lets a model skip. Which source names it is read for depends on the warehouse. BigQuery reads it for `project.dataset.table`, with any of the path in backticks, such as `` `my-project.raw.orders` `` or `` `my-project`.raw.orders ``. A hyphenated project must be in backticks. Snowflake reads it for `database.schema.table` and `schema.table`, quoted or not. DuckDB reads it for a bare `table`, `schema.table` and `catalog.schema.table`, with or without double quotes on each part. A name with a space, a dot or a doubled quote inside a part gets none. Databricks reads it only for an unquoted `catalog.schema.table`: a catalog in backticks, such as `` `prod-analytics` ``, gets no marker. A name with any character other than a letter, digit or `_` (or the hyphen in a BigQuery project) gets none. A model whose last build recorded no marker rebuilds once, on its first run with one. If Rocky cannot read the marker on every run (for example, a missing privilege), the gap stays for that source, and each run logs a warning.
  - **Databricks:** from `DESCRIBE DETAIL`. A Delta table's marker moves on every commit. A view has no marker. Maintenance commits, such as `OPTIMIZE` or predictive optimization, also move the marker, so they rebuild the models that read that table. A write that adds no rows can also record a commit, for example an incremental load that found nothing new. If your replication writes into a source table on every run, the models that read it can rebuild on every run; `prune_unchanged` skips the copy of an unchanged table.
  - **Snowflake:** `LAST_ALTERED`, `ROW_COUNT` and `BYTES` from `INFORMATION_SCHEMA.TABLES`. An unquoted name is matched in upper case, as Snowflake reads it. A quoted name is matched as written. A `schema.table` name is looked up in the connection's database. With the account setting `QUOTED_IDENTIFIERS_IGNORE_CASE` on, a quoted lower-case name finds no marker. Only a base table has a marker. Snowflake moves `LAST_ALTERED` on every DML statement, even one that changes no rows. If a loader runs a `MERGE` or `INSERT` into a source table on every sync, the models that read it rebuild on every run, even when nothing changed. There is no setting to turn this off: `prune_unchanged` never prunes on Snowflake. Background work such as reclustering also moves `LAST_ALTERED`, which causes a rebuild.
  - **BigQuery:** `last_modified_time`, `row_count` and `size_bytes` from the dataset's `__TABLES__`. Only a table has a marker, not a view or an external table. Rows still in the streaming buffer may not move the marker yet; until they do, the gap stays for them.
  - **DuckDB:** the row count and a sum of one hash per row. DuckDB keeps no per-table change time, so Rocky reads every row of each raw source, once for each model that reads it and can skip, on each run with the gate on. A model that can never skip reads nothing: one with `[skip] eligible = false`, an incremental model with no `lookback`, an incremental model with a `lookback` and no `skip_rowcount_fallback`, or a model with no timestamp column and no `skip_rowcount_fallback`. On a large source this read can cost about as much as a scan in the build. A write that leaves the same rows, such as a reload of the same data, does not move the marker. A view's marker runs the view. An upgrade of Rocky that changes DuckDB's hash rebuilds each model once.
  - **Other warehouses:** no marker, so the gap stays.
- The marker is checked before `lag_tolerance_seconds`. A forward move of `MAX(ts)` needs a write, and a write moves the marker. So on a warehouse with a marker, for a source named as `catalog.schema.table`, `lag_tolerance_seconds` has no effect: any write rebuilds.
- The upstream build check compares build start times in the state store. Runs from hosts whose clocks disagree can defeat it. So can two runs at once, if the upstream build starts first and finishes after the model reads it.
- The target check asks only whether the table exists. It does not detect rows changed in the target by hand.

Use `--force-rebuild` when any of these may have happened.

### Models that are never skipped (always rebuild)

A model is **not** skip-eligible when any of these is true:

- **Non-deterministic SQL.** It calls a volatile builtin: `CURRENT_TIMESTAMP`, `NOW`, `GETDATE`, `CURRENT_DATE`, `RANDOM`, `UUID` / `GEN_RANDOM_UUID`, `CURRENT_USER`, `CURRENT_CATALOG`, and similar. Any function not on Rocky's pure-function allowlist counts as non-deterministic.
- **Order- or tie-break-unstable aggregates.** `ANY_VALUE`, `ARRAY_AGG`, `COLLECT_LIST`, `COLLECT_SET` and `MODE` are off the allowlist: without `WITHIN GROUP (ORDER BY …)`, their ordering (or `MODE`'s tie-break) is engine-defined.
- **An unordered row limit.** A `LIMIT`, `TOP` or `FETCH` with no total `ORDER BY`.
- **Lineage not provably complete.** B3 trusts the `FROM`/`JOIN` walk only for a single plain `SELECT` over bare tables, with no CTEs and no sub-queries. A CTE, a sub-query in `FROM`, a `PIVOT` / `UNNEST` / nested-join table factor, an `IN (SELECT …)` / `EXISTS` / scalar sub-select, or a set operation (`UNION` / `INTERSECT` / `EXCEPT`) could read an upstream the walk never examined.
- **Content-addressed or time-interval strategies.** They use the per-partition and content-addressed paths, not the skip gate.

### Per-model overrides

A `[skip]` block in the model's `.toml` sidecar overrides the automatic decision:

```toml
[skip]
eligible = false       # always builds, even when everything looks unchanged
deterministic = true   # owner asserts the SQL is pure: re-eligible despite the static scan
```

- `eligible = false` forces a build. Use it for a known-volatile model the scan might miss. `eligible = true` opts in, subject to the other gate clauses.
- `deterministic = true` is the only way a model flagged by the non-determinism scan becomes skip-eligible. `deterministic = false` forces the non-deterministic treatment.

See [Model Format](/reference/model-format/#skip) for the full `[skip]` reference.

### Tuning the freshness comparison

Two `[run]` knobs adjust B3. Both default to the strict choice:

```toml
[run]
skip_unchanged = true
skip_rowcount_fallback = false   # default: a non-watermarkable upstream is NOT skip-eligible
lag_tolerance_seconds = 0        # default: any MAX(ts) movement forces a rebuild
```

- `skip_rowcount_fallback` allows a `COUNT(*)` stability signal: the only signal when an upstream has no timestamp to probe, and a second required one for an `incremental` model with a `lookback`. It does not let an `incremental` model without a `lookback` that reads a raw source skip. Rowcount equality is weaker than a watermark: it can miss a same-size in-place `UPDATE`, or a matched insert plus delete.
- `lag_tolerance_seconds` (default `0`) is the largest forward move of a raw source's `MAX(ts)`, against the prior build, that still counts as unchanged. Only an `incremental` model with a `lookback` reads it, with `skip_rowcount_fallback` on, and its `COUNT(*)` must also be unchanged. At `300`, a move from `10:00:00` to `10:03:00` can skip; a move to `10:06:00` rebuilds. On Databricks, Snowflake, BigQuery and DuckDB, a source with a change marker has it checked first. Any write moves it, so the tolerance has no effect there. A `MAX(ts)` that went backwards forces a rebuild whatever the value. It is not a wait-before-rebuild window like the `lag_tolerance` setting in other tools: Rocky never delays a build.

The full `[run]` reference is in the [configuration reference](/reference/configuration/#run).

## `--defer`: develop against production upstreams

`--defer` builds only your changed models locally and resolves their unbuilt upstream models against an existing production schema instead of failing on a missing local table. It takes effect only **with `--model`** (a full run has no unbuilt upstreams) and applies to transformation models. It is mutually exclusive with `--dag`.

```bash
rocky run --model stg_orders --defer                              # each upstream resolves to its own configured target schema
rocky run --model stg_orders --defer --defer-to analytics_prod    # every deferred reference goes to one schema; catalog and table name are preserved
```

### Defer to a saved production state

Your development config often names different schemas than production. Then neither form above knows where production wrote. A production state store does. Each successful production run records the table each model wrote. `--defer-to-state` reads those records.

```bash
# Fetch or copy production's state store, then build one model against it
rocky run --model report --defer --defer-to-state ./prod-state.redb

# Read only one production run
rocky run --model report --defer --defer-to-state ./prod-state.redb --defer-run-id run-20261009-011435-427
```

```text
prod-state.redb ──read-only──▶ newest successful production run that built "orders"
report: FROM orders  ──rewrite──▶ FROM prod.orders
```

- Each unbuilt upstream resolves to the catalog, schema and table the newest successful production run recorded for it. Shadow and branch runs never count.
- If the newest production run did not build an upstream, Rocky uses an older run that did and warns that the table may be stale. `--defer-run-id <RUN_ID>` pins one production run.
- Rocky opens the store read-only and never changes it.
- The run refuses before any write when the store is missing, its state schema version is unreadable, or it has no recorded table for an upstream a selected model reads. The error names the store, the run and the model. A store written by an older Rocky has no recorded tables: run production once with the new version, or use `--defer-to <schema>`.
- `--defer-to-state` and `--defer-to` cannot be combined.


:::caution[Defer rewrites SQL with the Databricks dialect]
To qualify deferred upstream references, `--defer` parses each selected model's SQL. The parser uses Rocky's Databricks dialect. A few constructs it does not yet support therefore **cannot be rewritten**, and fail with a clear error: trailing-comma select lists and `STRUCT(...)` literals. Star `EXCEPT`, `EXCLUDE` and `REPLACE` parse, so `--defer` rewrites a model that uses them. The error names the model and tells you to build it **without `--defer`**, or to adjust its SQL. Default-off means a plain run is unaffected.
:::

## Full refresh: rebuild from scratch

A `full_refresh` model rebuilds its whole table every run with `CREATE OR REPLACE TABLE … AS SELECT …`: the default for small tables, schema changes and initial loads. `--skip-unchanged` can skip a deterministic one when nothing changed. See [Incremental Processing](/concepts/incremental/).

## Choosing between them

| You want to… | Use | Default? |
|---|---|---|
| Avoid recomputing models whose inputs are unchanged, in a scheduled/CI run | `--skip-unchanged` | off |
| Iterate on a few models locally without rebuilding the whole DAG | `--model <name> --defer` | off |
| Guarantee a model rebuilds (overriding the skip gate) | `--force-rebuild` | n/a |
| Rebuild a table from scratch every run | `full_refresh` strategy | — |

The flags are independent: enabling one never changes the other's default.

## Related

- [Incremental Processing](/concepts/incremental/) — materialization strategies and the skip gate's place among them.
- [Model Format](/reference/model-format/#skip) — the per-model `[skip]` block reference.
- [Configuration](/reference/configuration/#run) — the `[run]` block (`skip_unchanged`, `skip_rowcount_fallback`, `lag_tolerance_seconds`).
- [Verify a Run](/guides/verify-a-run/) — auditing what a run actually did.
