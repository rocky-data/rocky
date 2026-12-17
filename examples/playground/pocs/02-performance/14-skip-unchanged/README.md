# 14-skip-unchanged — skip a model when its logic and upstream data are unchanged

> **Category:** 02-performance
> **Credentials:** none (DuckDB)
> **Runtime:** < 10s
> **Rocky features:** `rocky run --skip-unchanged`, `[run] skip_unchanged`, `[run] skip_rowcount_fallback`

## What it shows

The opt-in model-skip gate, `rocky run --skip-unchanged`, over a transformation pipeline:

1. **Clean state** → BUILD and record the baseline.
2. **Byte-identical upstream** → SKIP (`tables_skipped: 1`, nothing materialized).
3. **One row updated upstream, same row count** → BUILD. The DuckDB change marker, a hash of every row, moves.
4. **20 rows appended upstream** → BUILD.

## The honest contract

`--skip-unchanged` is a **best-effort optimization, NOT a result-equivalence guarantee.** It is **default-off**.

A model is skipped only when **both** hold:

- **B2, logic unchanged:** a cosmetic-invariant hash of the compiled logic matches the last successful build.
- **B3, upstream data unchanged:** every upstream is provably stable: `COUNT(*)` equality when `skip_rowcount_fallback = true`. An `incremental` model with a `lookback` also needs `MAX(ts)` within `lag_tolerance_seconds`; one without a `lookback` that reads a raw table always builds. A built (not skipped) upstream model counts as changed.

On any doubt the gate **builds**. A model is **never** skip-eligible when its SQL uses a CTE, a subquery, `PIVOT`/`UNNEST`, a set operation, or any non-deterministic construct (`CURRENT_TIMESTAMP`, `NOW()`, `RANDOM()`, `UUID`, `CURRENT_USER`, `ANY_VALUE`/`ARRAY_AGG`, an unordered `LIMIT`, …). `--force-rebuild` bypasses the gate; per-model `[skip]` sidecar blocks (`eligible` / `deterministic`) override the static scan.

This model is a full_refresh over a raw source with no tracked timestamp column, so it opts into `skip_rowcount_fallback`. Rowcount alone misses a same-size in-place `UPDATE`. On DuckDB the gate also reads a change marker for the source: the row count and a sum of one hash per row. A same-count `UPDATE` moves it, so the model builds. This reads every row of the source on each run.

The four runs share one pinned `--state-path`, so each later run reads the baseline that the last build recorded. Both `--skip-unchanged` and `[run] skip_unchanged = true` (no flag) skip on the full-DAG path.

## Run

```bash
./run.sh
```

The script uses `engine/target/release/rocky` if it exists, else `rocky` on PATH. Override with `ROCKY_BIN=/path/to/rocky ./run.sh`.

## Expected output

```text
=== run #1 (clean state) — expect BUILD, records baseline ===
    tables_skipped=0  materializations=1

=== run #2 (identical data, --skip-unchanged) — expect SKIP ===
    tables_skipped=1  materializations=0

=== run #3 (same count, data changed, --skip-unchanged) — expect BUILD ===
    tables_skipped=0  materializations=1

=== run #4 (data changed, --skip-unchanged) — expect BUILD ===
    tables_skipped=0  materializations=1

POC complete: unchanged ⇒ skipped (#2), same-count update and data changed ⇒ rebuilt (#3, #4).
```

Source: `engine/crates/rocky-cli/src/commands/skip_gate.rs`.
