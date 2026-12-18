//! Docker-backed conformance harness for the Trino adapter.
//!
//! Gated behind the `trino-conformance` Cargo feature so the default
//! `cargo test -p rocky-trino` run stays credential- and network-free.
//! When the feature is enabled this file expects a Trino coordinator
//! reachable at `http://${TRINO_HOST:-localhost}:${TRINO_PORT:-8080}`.
//! The upstream `trinodb/trino:latest` image works as-is, no auth
//! configuration required: the harness uses the JWT-bearer path with
//! a dummy token because Trino refuses non-empty Basic-auth passwords
//! over plain HTTP, and the default config doesn't validate JWT
//! bearers against a JWKS.
//!
//! Run with:
//!
//! ```bash
//! docker run -d --rm -p 8080:8080 --name rocky-trino-conformance \
//!     trinodb/trino:latest
//! # wait until /v1/info reports {"starting":false}
//! cargo test -p rocky-trino --features trino-conformance -- --ignored
//! ```
//!
//! What it covers:
//!
//! - `TrinoDialect::format_table_ref` round-trips against the live
//!   coordinator (the dialect's identifier-quoting contract has to
//!   match what Trino's parser actually accepts).
//! - The full `WarehouseAdapter` round-trip via the writable `memory`
//!   connector: `CREATE TABLE` (CTAS), `INSERT INTO`, `SELECT *`,
//!   `DROP TABLE`. Every statement flows through the same
//!   `/v1/statement` polling state machine the unit tests exercise via
//!   `wiremock`, but here it lands on a real Trino coordinator.
//!
//! The test uses a unique table name per run so re-running the suite
//! against the same long-lived container doesn't trip on leftover
//! state from a prior run.

#![cfg(feature = "trino-conformance")]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rocky_core::traits::WarehouseAdapter;
use rocky_trino::{TrinoAdapter, TrinoAuth, TrinoClientConfig};

/// Coordinator URL assembled from `TRINO_HOST` (default `localhost`) +
/// `TRINO_PORT` (default `8080`). Matches the conventions in
/// `examples/playground/pocs/07-adapters/07-trino-docker/`.
fn coordinator_url() -> String {
    let host = std::env::var("TRINO_HOST").unwrap_or_else(|_| "localhost".into());
    let port = std::env::var("TRINO_PORT").unwrap_or_else(|_| "8080".into());
    format!("http://{host}:{port}")
}

/// Per-run table name in `memory.default` so concurrent / repeat runs
/// don't collide. Trino's `memory` connector keeps tables for the
/// container's lifetime, so re-running against the same container
/// without cleanup would otherwise fail at CTAS.
fn unique_table_name() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("rocky_conformance_{nanos}")
}

fn build_adapter() -> TrinoAdapter {
    // The stock `trinodb/trino` image runs without any
    // `password-authenticator.properties`, which means Trino refuses
    // a non-empty Basic-auth password over plain HTTP ("Password not
    // allowed for insecure authentication"). The JWT-bearer path is
    // not validated against a JWKS in the default config either, so
    // a dummy bearer token threads cleanly through the wire-protocol
    // state machine without needing TLS or a real authenticator.
    // The `X-Trino-User` header still has to be set explicitly because
    // JWT auth doesn't infer one — we route the value via
    // `TrinoClientConfig::with_user`, mirroring the production
    // recommendation in the README.
    let auth =
        TrinoAuth::jwt("rocky-conformance-dummy-token").expect("jwt auth fixture should construct");
    let cfg = TrinoClientConfig::new(coordinator_url())
        .with_user("rocky")
        .with_timeout(Duration::from_secs(30));
    TrinoAdapter::new(cfg, auth)
}

#[test]
fn dialect_format_table_ref_matches_trino_quoting() {
    let adapter = build_adapter();
    let formatted = adapter
        .dialect()
        .format_table_ref("memory", "default", "rocky_test")
        .expect("identifiers are valid");
    // Trino's standard identifier quoting is double-quotes; the dialect
    // must emit a three-part `"catalog"."schema"."table"` reference.
    assert_eq!(formatted, "\"memory\".\"default\".\"rocky_test\"");
}

#[tokio::test]
#[ignore = "requires a live Trino coordinator at TRINO_HOST:TRINO_PORT (default localhost:8080); run with `--ignored`"]
async fn round_trip_select_one() {
    // The simplest possible query — exercises POST /v1/statement +
    // nextUri polling without touching any catalog.
    let adapter = build_adapter();
    let result = adapter
        .execute_query("SELECT 1 AS n")
        .await
        .expect("SELECT 1 should succeed against a live coordinator");
    assert_eq!(result.columns, vec!["n".to_string()]);
    assert_eq!(result.rows.len(), 1);
    let n = result.rows[0]
        .first()
        .expect("row has one column")
        .as_i64()
        .expect("column is an integer");
    assert_eq!(n, 1);
}

#[tokio::test]
#[ignore = "requires a live Trino coordinator at TRINO_HOST:TRINO_PORT (default localhost:8080); run with `--ignored`. Apache Arrow IPC is not yet supported by shipping Trino (current: 481, May 2026) — see upstream trinodb/trino#26365. Until that lands the test asserts the version-gated `ArrowEncodingUnavailable` error rather than a successful round-trip."]
async fn fetch_arrow_batch_against_live_trino_surfaces_version_gate() {
    // Live conformance receipt for `WarehouseAdapter::fetch_arrow_batch`.
    //
    // Until Apache Arrow IPC ships as a spooled-protocol encoding the
    // upstream coordinator falls back to inline-JSON `data` whenever
    // the client requests `arrow` / `arrow+zstd`. The adapter MUST
    // surface that gracefully — `ArrowEncodingUnavailable`, wrapped in
    // `AdapterError` — rather than panic or quietly degrade. When
    // Arrow encoding eventually lands upstream this test flips: drop
    // the assertion and read the `RecordBatch` rows back.
    let adapter = build_adapter();
    let result = adapter.fetch_arrow_batch("SELECT 1 AS n").await;
    match result {
        Ok(batch) => {
            // Forward-compat: when upstream Trino enables Arrow this
            // branch becomes the receipt. Until then it shouldn't fire.
            assert_eq!(
                batch.num_rows(),
                1,
                "Trino coordinator unexpectedly accepted Arrow encoding — \
                 update this assertion to verify the actual decoded row."
            );
        }
        Err(err) => {
            let msg = err.to_string();
            assert!(
                msg.contains("Arrow"),
                "expected ArrowEncodingUnavailable-style error against \
                 a pre-Arrow Trino, got: {msg}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires a live Trino coordinator at TRINO_HOST:TRINO_PORT (default localhost:8080); run with `--ignored`"]
async fn round_trip_create_insert_select_drop() {
    // Exercises the full `WarehouseAdapter` surface against the writable
    // `memory.default` schema:
    //   1. CREATE TABLE AS (a single-row VALUES seed)
    //   2. INSERT INTO (append two more rows)
    //   3. SELECT (read the three rows back)
    //   4. DROP TABLE IF EXISTS (cleanup)
    let adapter = build_adapter();
    let dialect = adapter.dialect();
    let table = unique_table_name();
    let table_ref = dialect
        .format_table_ref("memory", "default", &table)
        .expect("identifiers are valid");

    // Belt-and-braces: drop first in case a previous run leaked state.
    adapter
        .execute_statement(&dialect.drop_table_sql(&table_ref))
        .await
        .expect("pre-test DROP should succeed");

    // 1) CREATE TABLE AS — VALUES list seeds one row.
    let ctas = dialect.create_table_as(&table_ref, "SELECT 1 AS id, 'alice' AS name");
    adapter
        .execute_statement(&ctas)
        .await
        .expect("CTAS should succeed against memory.default");

    // 2) INSERT INTO — append two rows.
    let insert = dialect.insert_into(
        &table_ref,
        "SELECT * FROM (VALUES (2, 'bob'), (3, 'carol')) AS t(id, name)",
    );
    adapter
        .execute_statement(&insert)
        .await
        .expect("INSERT should succeed");

    // 3) SELECT — read all three rows back, ordered for stable assertion.
    let select_sql = format!("SELECT id, name FROM {table_ref} ORDER BY id");
    let result = adapter
        .execute_query(&select_sql)
        .await
        .expect("SELECT should succeed");
    assert_eq!(result.columns, vec!["id".to_string(), "name".to_string()]);
    assert_eq!(result.rows.len(), 3, "expected 3 rows after CTAS + INSERT");
    let ids: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("id is an integer"))
        .collect();
    assert_eq!(ids, vec![1, 2, 3]);
    let names: Vec<&str> = result
        .rows
        .iter()
        .map(|r| r[1].as_str().expect("name is a string"))
        .collect();
    assert_eq!(names, vec!["alice", "bob", "carol"]);

    // 4) DROP — cleanup so the container stays usable for re-runs.
    adapter
        .execute_statement(&dialect.drop_table_sql(&table_ref))
        .await
        .expect("DROP should succeed");
}

/// RD-009 against a live coordinator (ADR-REPLACE): a full refresh whose
/// `SELECT` fails at run time leaves the old rows, and a successful one
/// replaces them with nothing left behind. `memory` refuses `CREATE OR
/// REPLACE` and multi-statement transactions, so it is the connector the
/// staged swap exists for.
#[tokio::test]
#[ignore = "requires a live Trino coordinator at TRINO_HOST:TRINO_PORT (default localhost:8080); run with `--ignored`"]
async fn staged_replace_keeps_the_old_table_when_the_select_fails() {
    use rocky_core::replace::{ReplaceError, StagedSwap, SwapNames, recover_interrupted_swap};
    use rocky_ir::TableRef;

    let adapter = build_adapter();
    let dialect = adapter.dialect();
    let table = unique_table_name();
    let target = TableRef {
        catalog: "memory".into(),
        schema: "default".into(),
        table: table.clone(),
    };
    let target_sql = dialect
        .format_table_ref("memory", "default", &table)
        .expect("identifiers are valid");
    adapter
        .execute_statement(&dialect.create_table_as_new(&target_sql, "SELECT 1 AS id"))
        .await
        .expect("seed the old table");

    let swap_for = |select: &str| {
        let names = SwapNames::for_target(&target).unwrap();
        let stage = dialect
            .format_table_ref("memory", "default", &names.stage.table)
            .unwrap();
        let build = dialect.create_table_as_new(&stage, select);
        let create = dialect.create_table_as_new(&target_sql, select);
        StagedSwap::new(dialect, names, build, create).unwrap()
    };
    let read = |sql: String| {
        let adapter = &adapter;
        async move { adapter.execute_query(&sql).await }
    };

    // 1) The SELECT fails inside Trino: the old row survives, no stage stays.
    let failing = swap_for("SELECT CAST(fail('rocky conformance: boom') AS integer) AS id");
    let err = failing.execute(&adapter).await.unwrap_err();
    assert!(matches!(err, ReplaceError::Build { .. }), "{err}");
    let rows = read(format!("SELECT id FROM {target_sql}"))
        .await
        .expect("old table is live");
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.rows[0][0].as_i64(), Some(1));

    // 2) A good SELECT replaces it; neither working table is left.
    let good = swap_for("SELECT 2 AS id");
    good.execute(&adapter).await.expect("swap succeeds");
    let rows = read(format!("SELECT id FROM {target_sql}")).await.unwrap();
    assert_eq!(rows.rows[0][0].as_i64(), Some(2));
    let leftovers = read(format!(
        "SELECT table_name FROM memory.information_schema.tables \
         WHERE table_schema = 'default' AND table_name LIKE '{table}\\_\\_rocky\\_%' ESCAPE '\\'"
    ))
    .await
    .unwrap();
    assert!(leftovers.rows.is_empty(), "{:?}", leftovers.rows);

    // 3) A run that died between the two renames: the target is gone and its
    //    data sits at the backup name. Recovery restores it.
    let backup_sql = dialect
        .format_table_ref("memory", "default", &format!("{table}__rocky_old"))
        .unwrap();
    adapter
        .execute_statement(
            &dialect
                .rename_table_sql(&target_sql, &backup_sql, false)
                .unwrap(),
        )
        .await
        .unwrap();
    let restored = recover_interrupted_swap(&adapter, &target).await.unwrap();
    assert!(restored.is_some());
    let rows = read(format!("SELECT id FROM {target_sql}")).await.unwrap();
    assert_eq!(rows.rows[0][0].as_i64(), Some(2));

    adapter
        .execute_statement(&dialect.drop_table_sql(&target_sql))
        .await
        .expect("cleanup");
}

/// Live Iceberg type-widening receipt (#1157): the SQL Rocky emits for a scoped
/// safe widening — `detect_drift` → `generate_alter_column_sql` →
/// `ALTER … SET DATA TYPE` — is accepted by Trino's Iceberg connector and
/// preserves the seeded row.
///
/// Requires the writable-Iceberg stack in `tests/iceberg/`:
///   docker compose -f engine/crates/rocky-trino/tests/iceberg/docker-compose.yml up -d
/// Skips gracefully against a coordinator without an `iceberg` catalog (e.g.
/// the stock memory-only image).
#[tokio::test]
#[ignore = "requires the Trino+Iceberg conformance stack (tests/iceberg/docker-compose.yml); run with --ignored"]
async fn drift_widening_alters_iceberg_in_place() {
    use rocky_core::drift::{detect_drift, generate_alter_column_sql};
    use rocky_ir::{ColumnInfo, DriftAction, TableRef};

    let adapter = build_adapter();

    // Skip (don't fail) if this coordinator has no `iceberg` catalog.
    let has_iceberg = adapter
        .execute_query("SHOW CATALOGS")
        .await
        .map(|r| {
            r.rows
                .iter()
                .any(|row| row.first().and_then(|v| v.as_str()) == Some("iceberg"))
        })
        .unwrap_or(false);
    if !has_iceberg {
        eprintln!("SKIP drift_widening_alters_iceberg_in_place: no `iceberg` catalog");
        return;
    }

    let dialect = adapter.dialect();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let schema = format!("rocky_widen_{nanos}");
    let table = "widen_target";

    let _ = adapter
        .execute_statement(&format!("DROP SCHEMA IF EXISTS iceberg.{schema}"))
        .await;
    adapter
        .execute_statement(&format!("CREATE SCHEMA IF NOT EXISTS iceberg.{schema}"))
        .await
        .expect("create iceberg schema");
    let table_ref = dialect
        .format_table_ref("iceberg", &schema, table)
        .expect("format table ref");
    adapter
        .execute_statement(&format!(
            "CREATE TABLE {table_ref} (id INTEGER, amt REAL, price DECIMAL(10,2))"
        ))
        .await
        .expect("create iceberg table");
    adapter
        .execute_statement(&format!(
            "INSERT INTO {table_ref} VALUES (2147483647, REAL '2.5', DECIMAL '999.99')"
        ))
        .await
        .expect("seed row");

    let tref = TableRef {
        catalog: "iceberg".into(),
        schema: schema.clone(),
        table: table.into(),
    };
    let current = adapter
        .describe_table(&tref)
        .await
        .expect("describe current");
    // Desired (new) types — each an Iceberg promotion.
    let desired = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "BIGINT".into(),
            nullable: true,
        },
        ColumnInfo {
            name: "amt".into(),
            data_type: "DOUBLE".into(),
            nullable: true,
        },
        ColumnInfo {
            name: "price".into(),
            data_type: "DECIMAL(20,2)".into(),
            nullable: true,
        },
    ];

    let drift = detect_drift(&tref, &desired, &current, dialect);
    let stmts =
        generate_alter_column_sql(&tref, &drift.drifted_columns, dialect).expect("emit alters");
    let mut exec_err = None;
    for s in &stmts {
        if let Err(e) = adapter.execute_statement(s).await {
            exec_err = Some(format!("{s}: {e:?}"));
            break;
        }
    }

    let after = adapter.describe_table(&tref).await.expect("describe after");
    let rows = adapter
        .execute_query(&format!("SELECT id, amt, price FROM {table_ref}"))
        .await
        .ok();

    let _ = adapter
        .execute_statement(&format!("DROP TABLE IF EXISTS {table_ref}"))
        .await;
    let _ = adapter
        .execute_statement(&format!("DROP SCHEMA IF EXISTS iceberg.{schema}"))
        .await;

    println!("detect_drift action = {:?}", drift.action);
    println!("emitted: {stmts:?}");
    println!("after: {after:?}");
    println!("rows: {rows:?}");

    assert_eq!(
        drift.action,
        DriftAction::AlterColumnTypes,
        "Iceberg promotions must evolve in place"
    );
    assert!(
        stmts.iter().all(|s| s.contains("SET DATA TYPE")),
        "Trino must use the SET DATA TYPE form"
    );
    if let Some(e) = exec_err {
        panic!("emitted widening rejected by Trino Iceberg: {e}");
    }
    let ty = |n: &str| {
        after
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(n))
            .map(|c| c.data_type.to_lowercase())
            .unwrap_or_default()
    };
    assert_eq!(ty("id"), "bigint");
    assert_eq!(ty("amt"), "double");
    assert_eq!(ty("price"), "decimal(20,2)");
    assert_eq!(
        rows.expect("rows queryable").rows.len(),
        1,
        "the seeded row survives the widening"
    );

    // Negative: numeric -> VARCHAR is not an Iceberg promotion → full refresh.
    let neg = detect_drift(
        &tref,
        &[ColumnInfo {
            name: "id".into(),
            data_type: "VARCHAR".into(),
            nullable: true,
        }],
        &[ColumnInfo {
            name: "id".into(),
            data_type: "integer".into(),
            nullable: true,
        }],
        dialect,
    );
    assert_eq!(neg.action, DriftAction::DropAndRecreate);

    println!("VERDICT: Iceberg SET DATA TYPE widening accepted; rows preserved.");
}

/// Executed proof that `TrinoDialect::literal_escape` states the truth.
///
/// Trino's `'…'` has no backslash escape, so the `Standard` rule must
/// round-trip a quote, a backslash and the `\'` pair byte-identical. Runs
/// `SELECT <literal>` per value against the live coordinator — no catalog
/// needed.
#[tokio::test]
#[ignore = "requires a live Trino coordinator at TRINO_HOST:TRINO_PORT (default localhost:8080); run with `--ignored`"]
async fn literal_escape_round_trips_live() {
    use rocky_core::sql_gen::string_literal;
    use rocky_core::traits::LiteralEscape;

    let adapter = build_adapter();
    let dialect = adapter.dialect();
    assert_eq!(
        dialect.literal_escape(),
        LiteralEscape::Standard,
        "this probe pins the Standard rule; update it deliberately"
    );

    for value in [
        "it's",
        r"C:\tmp",
        r"a\'b",
        r"trailing\",
        "",
        "line1\nline2",
        "crlf\r\nvalue",
        r"'; DROP TABLE t; --",
        r"\'; DROP TABLE t; --",
        "plain",
    ] {
        let literal = string_literal(dialect, value);
        let sql = format!("SELECT {literal} AS v");
        let result = adapter
            .execute_query(&sql)
            .await
            .unwrap_or_else(|e| panic!("Trino rejected `{sql}`: {e}"));
        assert_eq!(result.rows.len(), 1, "expected one row from `{sql}`");
        let read_back = result.rows[0]
            .first()
            .expect("row has one column")
            .as_str()
            .expect("column is a string");
        assert_eq!(
            read_back, value,
            "value {value:?} did not survive Trino as {literal}"
        );
    }

    println!("VERDICT: Trino LiteralEscape::Standard round-trips byte-identical.");
}

#[tokio::test]
#[ignore = "requires a live Trino coordinator at TRINO_HOST:TRINO_PORT (default localhost:8080); run with `--ignored`"]
async fn session_time_zone_is_utc_live() {
    // The bare watermark literal is read in the session zone on a
    // `timestamp with time zone` column, so the client pins UTC (#2395).
    let adapter = build_adapter();
    let result = adapter
        .execute_query("SELECT current_timezone()")
        .await
        .expect("current_timezone");
    assert_eq!(result.rows[0][0].as_str(), Some("UTC"));
}

/// Live receipt for #2928: a `time_interval` / `microbatch` partition
/// overwrite runs on Trino. The window bounds are the dialect's
/// `timestamp_literal`, used both in the `DELETE` filter Rocky writes and
/// in the model's `@start_date` / `@end_date`. Trino refuses a timestamp or
/// date compared with a bare string, so the old `'…'` literal failed here.
///
/// Covers a `TIMESTAMP`, a `DATE` and a `TIMESTAMP WITH TIME ZONE` time
/// column. Each is overwritten twice for the same window: the second run
/// must replace the window's rows, not add to them.
///
/// Requires the writable-Iceberg stack in `tests/iceberg/` (the `memory`
/// connector has no `DELETE`). Skips without an `iceberg` catalog.
#[tokio::test]
#[ignore = "requires the Trino+Iceberg conformance stack (tests/iceberg/docker-compose.yml); run with --ignored"]
async fn time_interval_partition_overwrite_runs_on_iceberg() {
    use chrono::TimeZone;
    use rocky_core::sql_gen::time_interval_partition_filter;
    use rocky_ir::ir::PartitionWindow;

    let adapter = build_adapter();
    let has_iceberg = adapter
        .execute_query("SHOW CATALOGS")
        .await
        .map(|r| {
            r.rows
                .iter()
                .any(|row| row.first().and_then(|v| v.as_str()) == Some("iceberg"))
        })
        .unwrap_or(false);
    if !has_iceberg {
        eprintln!("SKIP time_interval_partition_overwrite_runs_on_iceberg: no `iceberg` catalog");
        return;
    }

    let dialect = adapter.dialect();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let schema = format!("rocky_ti_{nanos}");
    adapter
        .execute_statement(&format!("CREATE SCHEMA IF NOT EXISTS iceberg.{schema}"))
        .await
        .expect("create iceberg schema");

    let window = PartitionWindow {
        key: "2026-04-07".to_string(),
        start: chrono::Utc.with_ymd_and_hms(2026, 4, 7, 0, 0, 0).unwrap(),
        end: chrono::Utc.with_ymd_and_hms(2026, 4, 8, 0, 0, 0).unwrap(),
    };
    let start = dialect.timestamp_literal(&window.start);
    let end = dialect.timestamp_literal(&window.end);

    // (column type, values: one row before, two inside, one after the window)
    let cases = [
        (
            "TIMESTAMP(6)",
            [
                "TIMESTAMP '2026-04-06 23:59:59'",
                "TIMESTAMP '2026-04-07 00:00:00'",
                "TIMESTAMP '2026-04-07 23:59:59'",
                "TIMESTAMP '2026-04-08 00:00:00'",
            ],
        ),
        (
            "DATE",
            [
                "DATE '2026-04-06'",
                "DATE '2026-04-07'",
                "DATE '2026-04-07'",
                "DATE '2026-04-08'",
            ],
        ),
        (
            "TIMESTAMP(6) WITH TIME ZONE",
            [
                "TIMESTAMP '2026-04-06 23:59:59 UTC'",
                "TIMESTAMP '2026-04-07 00:00:00 UTC'",
                "TIMESTAMP '2026-04-07 23:59:59 UTC'",
                "TIMESTAMP '2026-04-08 00:00:00 UTC'",
            ],
        ),
    ];

    let mut failures = Vec::new();
    for (i, (ty, values)) in cases.iter().enumerate() {
        let src = dialect
            .format_table_ref("iceberg", &schema, &format!("src_{i}"))
            .expect("src ref");
        let target = dialect
            .format_table_ref("iceberg", &schema, &format!("target_{i}"))
            .expect("target ref");
        let rows = values
            .iter()
            .enumerate()
            .map(|(id, v)| format!("({id}, {v})"))
            .collect::<Vec<_>>()
            .join(", ");
        for stmt in [
            format!("CREATE TABLE {src} (id INTEGER, ts {ty})"),
            format!("INSERT INTO {src} VALUES {rows}"),
            format!("CREATE TABLE {target} (id INTEGER, ts {ty})"),
        ] {
            adapter.execute_statement(&stmt).await.expect(&stmt);
        }

        // The model body as rendered for this window.
        let body = format!("SELECT id, ts FROM {src} WHERE ts >= {start} AND ts < {end}");
        let filter = time_interval_partition_filter("ts", &window, dialect).expect("filter");
        let stmts = dialect
            .insert_overwrite_partition(&target, &filter, &body)
            .expect("overwrite statements");

        let mut err = None;
        'runs: for _ in 0..2 {
            for s in &stmts {
                if let Err(e) = adapter.execute_statement(s).await {
                    err = Some(format!("{ty}: {s}: {e:?}"));
                    break 'runs;
                }
            }
        }
        let ids = adapter
            .execute_query(&format!("SELECT id FROM {target} ORDER BY id"))
            .await
            .map(|r| {
                r.rows
                    .iter()
                    .map(|row| row[0].to_string())
                    .collect::<Vec<_>>()
            });

        for t in [&src, &target] {
            let _ = adapter
                .execute_statement(&format!("DROP TABLE IF EXISTS {t}"))
                .await;
        }

        match (err, ids) {
            (Some(e), _) => failures.push(e),
            (None, Err(e)) => failures.push(format!("{ty}: read back: {e:?}")),
            (None, Ok(ids)) if ids != ["1", "2"] => {
                failures.push(format!("{ty}: expected ids [1, 2] once each, got {ids:?}"));
            }
            (None, Ok(_)) => {}
        }
    }
    let _ = adapter
        .execute_statement(&format!("DROP SCHEMA IF EXISTS iceberg.{schema}"))
        .await;

    assert!(failures.is_empty(), "time_interval on Trino: {failures:#?}");
}

/// The snapshot surrogate key (`scd_id`) runs on Trino and gives the same
/// lower-case hex as `md5` on the other warehouses (#2929): Trino's `md5`
/// takes `varbinary`, so the default `md5(<varchar>)` is refused.
#[tokio::test]
#[ignore = "requires a live Trino coordinator at TRINO_HOST:TRINO_PORT (default localhost:8080); run with `--ignored`"]
async fn surrogate_key_matches_md5_hex_live() {
    let adapter = build_adapter();
    let key = adapter
        .dialect()
        .surrogate_key_expr(&["'a'", "'b'", "NULL"]);
    let result = adapter
        .execute_query(&format!("SELECT {key}"))
        .await
        .unwrap_or_else(|e| panic!("Trino rejected `{key}`: {e}"));
    // MD5 of `a-b-_dbt_utils_surrogate_key_null_`.
    assert_eq!(
        result.rows[0][0].as_str(),
        Some("f48d5a037862ebdbefea3982529aa45c")
    );
}

/// `rocky snapshot` (the `rocky_core::snapshots` SCD2 statements) bootstraps,
/// closes a changed row, opens its new version, adds a new key, closes a
/// deleted key, and changes nothing on a repeat run, on Trino + Iceberg
/// (#2929). The `memory` connector cannot run it: it refuses `MERGE` and
/// `UPDATE` ("This connector does not support modifying table rows").
#[tokio::test]
#[ignore = "requires the Trino+Iceberg conformance stack (tests/iceberg/docker-compose.yml); run with --ignored"]
async fn snapshot_scd2_runs_on_iceberg() {
    use rocky_core::snapshots::{
        SnapshotConfig, SnapshotStrategy, generate_initial_load_sql, generate_snapshot_sql,
    };
    use rocky_ir::{SourceRef, TargetRef};

    let adapter = build_adapter();
    let has_iceberg = adapter
        .execute_query("SHOW CATALOGS")
        .await
        .map(|r| {
            r.rows
                .iter()
                .any(|row| row.first().and_then(|v| v.as_str()) == Some("iceberg"))
        })
        .unwrap_or(false);
    if !has_iceberg {
        eprintln!("SKIP snapshot_scd2_runs_on_iceberg: no `iceberg` catalog");
        return;
    }
    let dialect = adapter.dialect();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let schema = format!("rocky_snap_{nanos}");
    adapter
        .execute_statement(&format!("CREATE SCHEMA IF NOT EXISTS iceberg.{schema}"))
        .await
        .expect("create iceberg schema");
    let src = dialect.format_table_ref("iceberg", &schema, "src").unwrap();
    let hist = dialect
        .format_table_ref("iceberg", &schema, "hist")
        .unwrap();
    adapter
        .execute_statement(&format!(
            "CREATE TABLE {src} (id INTEGER, name VARCHAR, updated_at TIMESTAMP(6))"
        ))
        .await
        .expect("create source");
    adapter
        .execute_statement(&format!(
            "INSERT INTO {src} VALUES (1, 'a', TIMESTAMP '2024-01-01 00:00:00'), \
             (2, 'b', TIMESTAMP '2024-01-01 00:00:00')"
        ))
        .await
        .expect("seed source");

    let cfg = SnapshotConfig {
        source: SourceRef {
            catalog: "iceberg".into(),
            schema: schema.clone(),
            table: "src".into(),
        },
        target: TargetRef {
            catalog: "iceberg".into(),
            schema: schema.clone(),
            table: "hist".into(),
        },
        unique_key: vec!["id".into()],
        strategy: SnapshotStrategy::Timestamp {
            updated_at: "updated_at".into(),
        },
        invalidate_hard_deletes: true,
    };
    let cols: Vec<String> = ["id", "name", "updated_at"].map(String::from).to_vec();
    let run = || async {
        adapter
            .execute_statement(&generate_initial_load_sql(&cfg, dialect).unwrap())
            .await
            .expect("initial load");
        for stmt in generate_snapshot_sql(&cfg, dialect, &cols).unwrap() {
            adapter
                .execute_statement(&stmt)
                .await
                .unwrap_or_else(|e| panic!("Trino rejected `{stmt}`: {e}"));
        }
    };
    let history = || async {
        let r = adapter
            .execute_query(&format!(
                "SELECT CAST(id AS VARCHAR) || ':' || name || ':' || CAST(is_current AS VARCHAR) \
                 FROM {hist} ORDER BY id, valid_from"
            ))
            .await
            .expect("read history");
        r.rows
            .iter()
            .map(|row| row[0].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };

    run().await;
    assert_eq!(history().await, ["1:a:true", "2:b:true"]);

    for stmt in [
        format!(
            "UPDATE {src} SET name = 'a2', updated_at = TIMESTAMP '2024-02-01 00:00:00' WHERE id = 1"
        ),
        format!("DELETE FROM {src} WHERE id = 2"),
        format!("INSERT INTO {src} VALUES (3, 'c', TIMESTAMP '2024-02-01 00:00:00')"),
    ] {
        adapter
            .execute_statement(&stmt)
            .await
            .expect("change source");
    }
    run().await;
    let expected = ["1:a:false", "1:a2:true", "2:b:false", "3:c:true"];
    assert_eq!(history().await, expected);
    run().await;
    assert_eq!(history().await, expected, "a repeat run changes nothing");

    let _ = adapter
        .execute_statement(&format!("DROP TABLE IF EXISTS {hist}"))
        .await;
    let _ = adapter
        .execute_statement(&format!("DROP TABLE IF EXISTS {src}"))
        .await;
    let _ = adapter
        .execute_statement(&format!("DROP SCHEMA IF EXISTS iceberg.{schema}"))
        .await;
}
