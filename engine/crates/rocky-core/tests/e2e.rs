//! End-to-end tests for Rocky core pipeline using DuckDB.
//!
//! These tests verify the full pipeline flow (SQL generation -> execution -> state)
//! using an in-memory DuckDB database. No warehouse credentials required.

use rocky_core::state::StateStore;
use rocky_core::traits::{AdapterError, AdapterResult, SqlDialect};
use rocky_core::{drift, sql_gen};
use rocky_ir::{
    ColumnInfo, ColumnSelection, DriftAction, GovernanceConfig, MaterializationStrategy,
    MetadataColumn, ModelIr, SourceRef, TableRef, TargetRef, WatermarkState,
};
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Test dialect (mirrors Databricks behavior for integration tests)
// ---------------------------------------------------------------------------

/// A test SQL dialect that produces Databricks-style SQL without requiring
/// the rocky-databricks crate. Used to verify SQL generation end-to-end.
struct TestDialect;

impl SqlDialect for TestDialect {
    fn watermark_hold_back(
        &self,
        _timestamp_col: &str,
        _held_max: &chrono::DateTime<chrono::Utc>,
        _nulls: rocky_core::traits::NullTimestamps,
    ) -> AdapterResult<String> {
        unimplemented!("not used by this test dialect")
    }

    fn literal_escape(&self) -> rocky_core::traits::LiteralEscape {
        rocky_core::traits::LiteralEscape::Standard
    }

    fn format_table_ref(&self, catalog: &str, schema: &str, table: &str) -> AdapterResult<String> {
        rocky_sql::validation::format_table_ref(catalog, schema, table).map_err(AdapterError::new)
    }

    fn create_table_as(&self, target: &str, select_sql: &str) -> String {
        format!("CREATE OR REPLACE TABLE {target} AS\n{select_sql}")
    }

    fn insert_into(&self, target: &str, select_sql: &str) -> String {
        format!("INSERT INTO {target}\n{select_sql}")
    }

    fn merge_into(
        &self,
        target: &str,
        source_sql: &str,
        keys: &[std::sync::Arc<str>],
        update_cols: &ColumnSelection,
    ) -> AdapterResult<String> {
        if keys.is_empty() {
            return Err(AdapterError::msg(
                "merge strategy requires at least one unique_key column",
            ));
        }
        for key in keys {
            rocky_sql::validation::validate_identifier(key).map_err(AdapterError::new)?;
        }
        let on_clause = keys
            .iter()
            .map(|k| format!("t.{k} = s.{k}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let update_clause = match update_cols {
            ColumnSelection::All => "UPDATE SET *".to_string(),
            ColumnSelection::Explicit(cols) => {
                let sets = cols
                    .iter()
                    .map(|c| {
                        rocky_sql::validation::validate_identifier(c).map_err(AdapterError::new)?;
                        Ok(format!("t.{c} = s.{c}"))
                    })
                    .collect::<AdapterResult<Vec<_>>>()?;
                format!("UPDATE SET {}", sets.join(", "))
            }
        };
        Ok(format!(
            "MERGE INTO {target} AS t\n\
             USING (\n{source_sql}\n) AS s\n\
             ON {on_clause}\n\
             WHEN MATCHED THEN {update_clause}\n\
             WHEN NOT MATCHED THEN INSERT *"
        ))
    }

    fn select_clause(
        &self,
        columns: &ColumnSelection,
        metadata: &[MetadataColumn],
    ) -> AdapterResult<String> {
        let mut sql = String::from("SELECT ");
        match columns {
            ColumnSelection::All => sql.push('*'),
            ColumnSelection::Explicit(cols) => {
                for (i, col) in cols.iter().enumerate() {
                    rocky_sql::validation::validate_identifier(col).map_err(AdapterError::new)?;
                    if i > 0 {
                        sql.push_str(", ");
                    }
                    sql.push_str(col);
                }
            }
        }
        for mc in metadata {
            rocky_sql::validation::validate_identifier(mc.name()).map_err(AdapterError::new)?;
            use std::fmt::Write;
            write!(
                sql,
                ", CAST({} AS {}) AS {}",
                mc.value(),
                mc.data_type(),
                mc.name()
            )
            .unwrap();
        }
        Ok(sql)
    }

    fn watermark_where(
        &self,
        timestamp_col: &str,
        last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
    ) -> AdapterResult<String> {
        rocky_sql::validation::validate_identifier(timestamp_col).map_err(AdapterError::new)?;
        let literal = last_watermark
            .map(|t| t.format("%Y-%m-%d %H:%M:%S%.f").to_string())
            .unwrap_or_else(|| "1970-01-01 00:00:00".to_string());
        Ok(format!("WHERE {timestamp_col} > TIMESTAMP '{literal}'"))
    }

    fn describe_table_sql(&self, table_ref: &str) -> String {
        format!("DESCRIBE TABLE {table_ref}")
    }

    fn drop_table_sql(&self, table_ref: &str) -> String {
        format!("DROP TABLE IF EXISTS {table_ref}")
    }

    fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>> {
        Some(
            rocky_sql::validation::validate_identifier(name)
                .map(|_| format!("CREATE CATALOG IF NOT EXISTS {name}"))
                .map_err(AdapterError::new),
        )
    }

    fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
        let result = (|| {
            rocky_sql::validation::validate_identifier(catalog).map_err(AdapterError::new)?;
            rocky_sql::validation::validate_identifier(schema).map_err(AdapterError::new)?;
            Ok(format!("CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}"))
        })();
        Some(result)
    }

    fn tablesample_clause(&self, percent: u32) -> Option<String> {
        Some(format!("TABLESAMPLE ({percent} PERCENT)"))
    }

    fn insert_overwrite_partition(
        &self,
        target: &str,
        partition_filter: &str,
        select_sql: &str,
    ) -> AdapterResult<Vec<String>> {
        Ok(vec![format!(
            "INSERT INTO {target} REPLACE WHERE {partition_filter}\n{select_sql}"
        )])
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Creates a temporary state store backed by redb.
fn temp_state() -> (StateStore, TempDir) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test-state.redb");
    let store = StateStore::open(&path).unwrap();
    (store, dir)
}

/// Returns a standard replication [`ModelIr`] for testing.
fn sample_replication_ir(strategy: MaterializationStrategy) -> ModelIr {
    ModelIr::replication(
        TargetRef {
            catalog: "acme_warehouse".into(),
            schema: "staging__us_west__shopify".into(),
            table: "orders".into(),
        },
        strategy,
        SourceRef {
            catalog: "source_catalog".into(),
            schema: "src__acme__us_west__shopify".into(),
            table: "orders".into(),
        },
        ColumnSelection::All,
        vec![MetadataColumn::new("_loaded_by", "STRING", "NULL").unwrap()],
        GovernanceConfig {
            permissions_file: None,
            auto_create_catalogs: false,
            auto_create_schemas: false,
        },
    )
}

// ===========================================================================
// Test 1: Full refresh SQL generation + state tracking
// ===========================================================================

#[test]
fn test_full_refresh_pipeline() {
    let (store, _dir) = temp_state();
    let dialect = TestDialect;

    let plan = sample_replication_ir(MaterializationStrategy::FullRefresh);

    // Generate CREATE TABLE AS SELECT SQL (full refresh)
    let sql = sql_gen::generate_create_table_as_sql(&plan, &dialect).unwrap();

    // Verify SQL structure
    assert!(
        sql.contains("CREATE OR REPLACE TABLE"),
        "expected CTAS, got: {sql}"
    );
    assert!(
        sql.contains("acme_warehouse.staging__us_west__shopify.orders"),
        "expected target table ref in SQL"
    );
    assert!(
        sql.contains("source_catalog.src__acme__us_west__shopify.orders"),
        "expected source table ref in SQL"
    );
    assert!(
        sql.contains("CAST(NULL AS STRING) AS _loaded_by"),
        "expected metadata column"
    );
    // Full refresh should NOT have a WHERE clause
    assert!(!sql.contains("WHERE"), "full refresh should not have WHERE");

    // Verify no watermark exists yet (fresh state store)
    let wm = store
        .get_watermark("acme_warehouse.staging__us_west__shopify.orders")
        .unwrap();
    assert!(wm.is_none(), "no watermark should exist before first run");
}

// ===========================================================================
// Test 2: Incremental SQL generation with watermark
// ===========================================================================

#[test]
fn test_incremental_pipeline_with_watermark() {
    let (store, _dir) = temp_state();
    let dialect = TestDialect;

    let table_key = "acme_warehouse.staging__us_west__shopify.orders";

    // Set a prior watermark (simulating a previous successful run that
    // recorded `MAX(_fivetran_synced)` over the target).
    let prior_watermark = chrono::Utc::now();
    store
        .set_watermark(
            table_key,
            &WatermarkState {
                last_value: prior_watermark,
                updated_at: prior_watermark,
                append_unconfirmed: false,
            },
        )
        .unwrap();

    // The runner reads the watermark from the state store before SQL gen
    // and threads it in. The dialect then substitutes a literal — no
    // correlated subquery against target.
    let stored = store.get_watermark(table_key).unwrap().unwrap();
    let plan = sample_replication_ir(MaterializationStrategy::Incremental {
        timestamp_column: "_fivetran_synced".into(),
        unique_key: Vec::new(),
        lookback: None,
        filter_column: None,
    });
    let sql =
        sql_gen::generate_insert_sql(&plan, &dialect, Some(&stored.last_value), None).unwrap();

    // Verify incremental SQL structure.
    assert!(
        sql.contains("INSERT INTO"),
        "expected INSERT INTO, got: {sql}"
    );
    assert!(
        sql.contains("FROM source_catalog.src__acme__us_west__shopify.orders"),
        "expected source ref in FROM"
    );
    assert!(
        sql.contains("INTO acme_warehouse.staging__us_west__shopify.orders"),
        "expected target ref in INTO"
    );
    assert!(
        sql.contains("WHERE _fivetran_synced > TIMESTAMP '"),
        "expected literal source-side watermark WHERE clause: {sql}"
    );
    // No correlated subquery against target.
    assert!(
        !sql.contains("SELECT COALESCE(MAX"),
        "source-side watermark must not emit a correlated MAX subquery: {sql}"
    );

    // State store keeps the prior watermark; the runner re-records it at
    // end-of-run from a fresh `SELECT MAX(ts) FROM target` query.
    let stored_wm = store.get_watermark(table_key).unwrap().unwrap();
    assert_eq!(stored_wm.last_value, prior_watermark);
}

// ===========================================================================
// Test 3: Schema drift detection
// ===========================================================================

#[test]
fn test_drift_detection_type_mismatch() {
    let dialect = TestDialect;

    let table = TableRef {
        catalog: "acme_warehouse".into(),
        schema: "staging".into(),
        table: "orders".into(),
    };

    // Source has incompatible types (narrowing / incompatible changes)
    let source_cols = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "INT".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "amount".into(),
            data_type: "ARRAY<STRING>".into(),
            nullable: true,
        },
    ];
    let target_cols = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "STRING".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "amount".into(),
            data_type: "DOUBLE".into(),
            nullable: true,
        },
    ];

    let result = drift::detect_drift(&table, &source_cols, &target_cols, &TestDialect);

    // Incompatible type changes trigger DropAndRecreate
    assert_eq!(
        result.action,
        DriftAction::DropAndRecreate,
        "incompatible type changes should trigger DropAndRecreate"
    );
    assert_eq!(
        result.drifted_columns.len(),
        2,
        "expected 2 drifted columns"
    );
    assert_eq!(result.drifted_columns[0].name, "id");
    assert_eq!(result.drifted_columns[0].source_type, "INT");
    assert_eq!(result.drifted_columns[0].target_type, "STRING");
    assert_eq!(result.drifted_columns[1].name, "amount");
    assert_eq!(result.drifted_columns[1].source_type, "ARRAY<STRING>");
    assert_eq!(result.drifted_columns[1].target_type, "DOUBLE");

    // Generate DROP TABLE SQL (what happens after drift detection)
    let drop_sql = drift::generate_drop_table_sql(&table, &dialect).unwrap();
    assert!(
        drop_sql.contains("DROP TABLE IF EXISTS"),
        "expected DROP TABLE: {drop_sql}"
    );
    assert!(
        drop_sql.contains("acme_warehouse.staging.orders"),
        "expected table ref in DROP"
    );

    // Generate DESCRIBE TABLE SQL (how drift was detected)
    let describe_sql = drift::generate_describe_table_sql(&table, &dialect).unwrap();
    assert!(
        describe_sql.contains("DESCRIBE TABLE acme_warehouse.staging.orders"),
        "expected DESCRIBE TABLE"
    );
}

#[test]
fn test_drift_detection_no_drift() {
    let table = TableRef {
        catalog: "acme_warehouse".into(),
        schema: "staging".into(),
        table: "orders".into(),
    };

    let cols = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "INT".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "name".into(),
            data_type: "STRING".into(),
            nullable: true,
        },
    ];

    let result = drift::detect_drift(&table, &cols, &cols, &TestDialect);
    assert_eq!(result.action, DriftAction::Ignore);
    assert!(result.drifted_columns.is_empty());
}

#[test]
fn test_drift_new_column_not_drift() {
    let table = TableRef {
        catalog: "acme_warehouse".into(),
        schema: "staging".into(),
        table: "orders".into(),
    };

    let source_cols = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "INT".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "new_col".into(),
            data_type: "STRING".into(),
            nullable: true,
        },
    ];
    let target_cols = vec![ColumnInfo {
        name: "id".into(),
        data_type: "INT".into(),
        nullable: false,
    }];

    // New columns in source are NOT drift (SELECT * picks them up)
    let result = drift::detect_drift(&table, &source_cols, &target_cols, &TestDialect);
    assert_eq!(result.action, DriftAction::Ignore);
    assert!(result.drifted_columns.is_empty());
}

// ===========================================================================
// Test 4: Run history state tracking
// ===========================================================================

#[test]
fn test_run_history_flow() {
    use rocky_core::state::{ModelExecution, RunRecord, RunStatus, RunTrigger, SessionSource};

    let (store, _dir) = temp_state();

    // Record a run with multiple model executions
    let now = chrono::Utc::now();
    let run = RunRecord {
        actor: None,
        model_decisions: Vec::new(),
        run_id: "run-001".to_string(),
        started_at: now,
        finished_at: now,
        status: RunStatus::Success,
        models_executed: vec![
            ModelExecution {
                failure: None,
                reused_from_run_id: None,
                row_count: None,
                model_name: "orders".to_string(),
                started_at: now,
                finished_at: now,
                duration_ms: 500,
                rows_affected: Some(1000),
                status: "success".to_string(),
                sql_hash: "hash1".to_string(),
                skip_hash: None,
                upstream_freshness: None,
                bytes_scanned: None,
                bytes_written: None,
                egress_bytes: None,
                tenant: None,
                recipe_hash: None,
                input_hash: None,
                input_proof_class: None,
                env_hash: None,
                hash_scheme: None,
                output_column_hashes: None,
                attempts: Vec::new(),
                output_version: None,
                stored_bytes: None,
                upstream_reads: None,
                output_target: None,
                due_at: None,
                wait_for_upstream_ms: None,
            },
            ModelExecution {
                failure: None,
                reused_from_run_id: None,
                row_count: None,
                model_name: "customers".to_string(),
                started_at: now,
                finished_at: now,
                duration_ms: 300,
                rows_affected: Some(500),
                status: "success".to_string(),
                sql_hash: "hash2".to_string(),
                skip_hash: None,
                upstream_freshness: None,
                bytes_scanned: None,
                bytes_written: None,
                egress_bytes: None,
                tenant: None,
                recipe_hash: None,
                input_hash: None,
                input_proof_class: None,
                env_hash: None,
                hash_scheme: None,
                output_column_hashes: None,
                attempts: Vec::new(),
                output_version: None,
                stored_bytes: None,
                upstream_reads: None,
                output_target: None,
                due_at: None,
                wait_for_upstream_ms: None,
            },
        ],
        trigger: RunTrigger::Manual,
        config_hash: "config-abc".to_string(),
        triggering_identity: None,
        session_source: SessionSource::Cli,
        git_commit: None,
        git_branch: None,
        idempotency_key: None,
        target_catalog: None,
        hostname: "e2e-test-host".to_string(),
        rocky_version: "0.0.0-e2e".to_string(),
        check_outcomes: Vec::new(),
        pipeline: None,
        submission_id: None,
        check_gate_failed: false,
        verify_after_failed: false,
        rocky_branch: None,
        retry_of: None,
        test_results: Vec::new(),
        run_scope: Some(rocky_core::state::RunScope::Production),
        queued_ms: None,
        source_volumes: Vec::new(),
        output_volumes: Vec::new(),
        hold: None,
    };

    store.record_run(&run).unwrap();

    // Retrieve and verify
    let retrieved = store.get_run("run-001").unwrap().unwrap();
    assert_eq!(retrieved.run_id, "run-001");
    assert_eq!(retrieved.models_executed.len(), 2);
    assert_eq!(retrieved.models_executed[0].model_name, "orders");
    assert_eq!(retrieved.models_executed[0].duration_ms, 500);
    assert_eq!(retrieved.models_executed[0].rows_affected, Some(1000));
    assert_eq!(retrieved.models_executed[1].model_name, "customers");

    // Verify model history lookup
    let history = store.get_model_history("orders", 10).unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].duration_ms, 500);

    // Verify average duration
    let avg = store.get_average_duration("orders", 10).unwrap().unwrap();
    assert!((avg - 500.0).abs() < 0.01);

    // Nonexistent run
    assert!(store.get_run("nonexistent").unwrap().is_none());
}

// ===========================================================================
// Test 5: Transformation SQL generation
// ===========================================================================

#[test]
fn test_transformation_full_refresh() {
    let dialect = TestDialect;

    let plan = ModelIr::transformation(
        TargetRef {
            catalog: "analytics".into(),
            schema: "marts".into(),
            table: "order_summary".into(),
        },
        MaterializationStrategy::FullRefresh,
        vec![SourceRef {
            catalog: "source".into(),
            schema: "raw".into(),
            table: "orders".into(),
        }],
        "SELECT customer_id, COUNT(*) as order_count FROM source.raw.orders GROUP BY customer_id"
            .into(),
        GovernanceConfig {
            permissions_file: None,
            auto_create_catalogs: false,
            auto_create_schemas: false,
        },
        None,
        None,
    );

    let stmts = sql_gen::generate_transformation_sql(&plan, &dialect).unwrap();
    assert_eq!(stmts.len(), 1);
    let sql = &stmts[0];

    assert!(
        sql.contains("CREATE OR REPLACE TABLE"),
        "expected CTAS for full refresh: {sql}"
    );
    assert!(
        sql.contains("analytics.marts.order_summary"),
        "expected target ref"
    );
    assert!(sql.contains("COUNT(*)"), "expected aggregation");
    assert!(
        sql.contains("GROUP BY customer_id"),
        "expected GROUP BY clause"
    );
}

#[test]
fn test_transformation_incremental() {
    let dialect = TestDialect;

    let plan = ModelIr::transformation(
        TargetRef {
            catalog: "cat".into(),
            schema: "silver".into(),
            table: "fct_events".into(),
        },
        MaterializationStrategy::Incremental {
            // No watermark declared.
            timestamp_column: String::new(),
            unique_key: Vec::new(),
            lookback: None,
            filter_column: None,
        },
        vec![SourceRef {
            catalog: "cat".into(),
            schema: "raw".into(),
            table: "events".into(),
        }],
        "SELECT * FROM cat.raw.events WHERE updated_at > '2026-01-01'".into(),
        GovernanceConfig {
            permissions_file: None,
            auto_create_catalogs: false,
            auto_create_schemas: false,
        },
        None,
        None,
    );

    // #1990: refused without a watermark: the only possible SQL is an
    // unfiltered INSERT that duplicates every run.
    let err = sql_gen::generate_transformation_sql(&plan, &dialect)
        .expect_err("an incremental transformation model must not produce SQL");
    assert!(err.to_string().contains("E037"), "{err}");

    // With a watermark, the incremental-run INSERT is filtered on the
    // target's own MAX.
    let mut with_watermark = plan.clone();
    with_watermark.materialization = MaterializationStrategy::Incremental {
        timestamp_column: "updated_at".into(),
        unique_key: Vec::new(),
        lookback: None,
        filter_column: None,
    };
    let sql = sql_gen::generate_transformation_sql(&with_watermark, &dialect).unwrap();
    assert_eq!(sql.len(), 1);
    assert!(
        sql[0].starts_with("INSERT INTO cat.silver.fct_events"),
        "{}",
        sql[0]
    );
    assert!(
        sql[0].contains("(SELECT MAX(\"updated_at\") FROM cat.silver.fct_events)"),
        "{}",
        sql[0]
    );
}

#[test]
fn test_transformation_merge() {
    let dialect = TestDialect;

    let plan = ModelIr::transformation(
        TargetRef {
            catalog: "cat".into(),
            schema: "silver".into(),
            table: "dim_users".into(),
        },
        MaterializationStrategy::Merge {
            unique_key: vec!["user_id".into()],
            update_columns: ColumnSelection::All,
        },
        vec![SourceRef {
            catalog: "cat".into(),
            schema: "raw".into(),
            table: "users".into(),
        }],
        "SELECT user_id, name, email FROM cat.raw.users".into(),
        GovernanceConfig {
            permissions_file: None,
            auto_create_catalogs: false,
            auto_create_schemas: false,
        },
        None,
        None,
    );

    let stmts = sql_gen::generate_transformation_sql(&plan, &dialect).unwrap();
    assert_eq!(stmts.len(), 1);
    let sql = &stmts[0];
    assert!(
        sql.contains("MERGE INTO cat.silver.dim_users AS t"),
        "expected MERGE INTO: {sql}"
    );
    assert!(
        sql.contains("ON t.user_id = s.user_id"),
        "expected ON clause"
    );
}

// ===========================================================================
// Test 6: Merge SQL generation (replication)
// ===========================================================================

#[test]
fn test_merge_sql_generation() {
    let dialect = TestDialect;

    let plan = ModelIr::replication(
        TargetRef {
            catalog: "acme_warehouse".into(),
            schema: "staging__us_west__shopify".into(),
            table: "customers".into(),
        },
        MaterializationStrategy::Merge {
            unique_key: vec!["customer_id".into()],
            update_columns: ColumnSelection::All,
        },
        SourceRef {
            catalog: "source_catalog".into(),
            schema: "src__acme__us_west__shopify".into(),
            table: "customers".into(),
        },
        ColumnSelection::All,
        vec![],
        GovernanceConfig {
            permissions_file: None,
            auto_create_catalogs: false,
            auto_create_schemas: false,
        },
    );

    let sql = sql_gen::generate_merge_sql(&plan, &dialect).unwrap();

    assert!(sql.contains("MERGE INTO"), "expected MERGE INTO: {sql}");
    assert!(
        sql.contains("ON t.customer_id = s.customer_id"),
        "expected ON clause"
    );
    assert!(
        sql.contains("WHEN MATCHED THEN UPDATE SET *"),
        "expected UPDATE SET *"
    );
    assert!(
        sql.contains("WHEN NOT MATCHED THEN INSERT *"),
        "expected INSERT *"
    );
}

#[test]
fn test_merge_composite_key() {
    let dialect = TestDialect;

    let plan = ModelIr::replication(
        TargetRef {
            catalog: "acme_warehouse".into(),
            schema: "staging__us_west__shopify".into(),
            table: "order_items".into(),
        },
        MaterializationStrategy::Merge {
            unique_key: vec!["order_id".into(), "line_id".into()],
            update_columns: ColumnSelection::Explicit(vec!["status".into(), "amount".into()]),
        },
        SourceRef {
            catalog: "source_catalog".into(),
            schema: "src__acme__us_west__shopify".into(),
            table: "order_items".into(),
        },
        ColumnSelection::All,
        vec![],
        GovernanceConfig {
            permissions_file: None,
            auto_create_catalogs: false,
            auto_create_schemas: false,
        },
    );

    let sql = sql_gen::generate_merge_sql(&plan, &dialect).unwrap();
    assert!(
        sql.contains("ON t.order_id = s.order_id AND t.line_id = s.line_id"),
        "expected composite ON clause: {sql}"
    );
    assert!(
        sql.contains("UPDATE SET t.status = s.status, t.amount = s.amount"),
        "expected explicit update columns: {sql}"
    );
}

// ===========================================================================
// Test 7: Watermark lifecycle (set, get, update, delete)
// ===========================================================================

#[test]
fn test_watermark_lifecycle() {
    let (store, _dir) = temp_state();
    let table_key = "acme_warehouse.staging.orders";

    // Initially no watermark
    assert!(store.get_watermark(table_key).unwrap().is_none());

    // Set initial watermark
    let t1 = chrono::Utc::now();
    store
        .set_watermark(
            table_key,
            &WatermarkState {
                last_value: t1,
                updated_at: t1,
                append_unconfirmed: false,
            },
        )
        .unwrap();
    assert_eq!(
        store.get_watermark(table_key).unwrap().unwrap().last_value,
        t1
    );

    // Update watermark (simulating a second successful run)
    let t2 = chrono::Utc::now();
    store
        .set_watermark(
            table_key,
            &WatermarkState {
                last_value: t2,
                updated_at: t2,
                append_unconfirmed: false,
            },
        )
        .unwrap();
    assert_eq!(
        store.get_watermark(table_key).unwrap().unwrap().last_value,
        t2
    );

    // Delete watermark (simulating a forced full refresh)
    let removed = store.delete_watermark(table_key).unwrap();
    assert!(removed);
    assert!(store.get_watermark(table_key).unwrap().is_none());

    // Delete nonexistent returns false
    assert!(!store.delete_watermark(table_key).unwrap());
}

// ===========================================================================
// Test 8: Multiple watermarks across tables
// ===========================================================================

#[test]
fn test_multiple_watermarks_isolation() {
    let (store, _dir) = temp_state();
    let now = chrono::Utc::now();

    let tables = vec![
        "acme_warehouse.staging__us_west__shopify.orders",
        "acme_warehouse.staging__us_west__shopify.customers",
        "acme_warehouse.staging__eu_west__stripe.payments",
    ];

    // Set watermarks for all tables
    for table_key in &tables {
        store
            .set_watermark(
                table_key,
                &WatermarkState {
                    last_value: now,
                    updated_at: now,
                    append_unconfirmed: false,
                },
            )
            .unwrap();
    }

    // Verify all watermarks are stored
    let all = store.list_watermarks().unwrap();
    assert_eq!(all.len(), 3);

    // Delete one watermark and verify others are untouched
    store.delete_watermark(tables[1]).unwrap();
    let remaining = store.list_watermarks().unwrap();
    assert_eq!(remaining.len(), 2);
    let keys: Vec<&str> = remaining.iter().map(|(k, _)| k.as_str()).collect();
    assert!(keys.contains(&tables[0]));
    assert!(!keys.contains(&tables[1]));
    assert!(keys.contains(&tables[2]));
}

// ===========================================================================
// Test 9: SQL injection prevention
// ===========================================================================

#[test]
fn test_sql_injection_prevention() {
    let dialect = TestDialect;

    // Unsafe catalog name
    let mut bad_plan = sample_replication_ir(MaterializationStrategy::FullRefresh);
    bad_plan.source = Some(SourceRef {
        catalog: "catalog; DROP TABLE users--".into(),
        schema: "schema".into(),
        table: "table".into(),
    });
    assert!(
        sql_gen::generate_select_sql(&bad_plan, &dialect, None).is_err(),
        "should reject SQL injection in catalog name"
    );

    // Unsafe schema name
    let mut bad_plan = sample_replication_ir(MaterializationStrategy::FullRefresh);
    bad_plan.source = Some(SourceRef {
        catalog: "cat".into(),
        schema: "sch' OR '1'='1".into(),
        table: "tbl".into(),
    });
    assert!(
        sql_gen::generate_select_sql(&bad_plan, &dialect, None).is_err(),
        "should reject SQL injection in schema name"
    );

    // Unsafe metadata column name
    let mut bad_plan = sample_replication_ir(MaterializationStrategy::FullRefresh);
    bad_plan.metadata_columns = vec![MetadataColumn::new_unchecked(
        "col; DROP TABLE",
        "STRING",
        "NULL",
    )];
    assert!(
        sql_gen::generate_select_sql(&bad_plan, &dialect, None).is_err(),
        "should reject SQL injection in metadata column name"
    );

    // Unsafe table reference in drift detection
    let bad_table = TableRef {
        catalog: "bad; DROP".into(),
        schema: "schema".into(),
        table: "table".into(),
    };
    assert!(
        drift::generate_describe_table_sql(&bad_table, &dialect).is_err(),
        "should reject bad identifier in DESCRIBE TABLE"
    );
    assert!(
        drift::generate_drop_table_sql(&bad_table, &dialect).is_err(),
        "should reject bad identifier in DROP TABLE"
    );
}

// ===========================================================================
// Test 10: Full pipeline flow (generate -> verify -> state update)
// ===========================================================================

#[test]
fn test_full_pipeline_flow_incremental_to_full_refresh() {
    let (store, _dir) = temp_state();
    let dialect = TestDialect;
    let table_key = "acme_warehouse.staging__us_west__shopify.orders";

    // --- Phase 1: First run (no watermark -> full refresh) ---
    let wm = store.get_watermark(table_key).unwrap();
    assert!(wm.is_none(), "no watermark on first run");

    let plan = sample_replication_ir(MaterializationStrategy::FullRefresh);
    let sql = sql_gen::generate_create_table_as_sql(&plan, &dialect).unwrap();
    assert!(sql.contains("CREATE OR REPLACE TABLE"));
    assert!(!sql.contains("WHERE"));

    // Simulate successful run: set watermark
    let t1 = chrono::Utc::now();
    store
        .set_watermark(
            table_key,
            &WatermarkState {
                last_value: t1,
                updated_at: t1,
                append_unconfirmed: false,
            },
        )
        .unwrap();

    // --- Phase 2: Second run (watermark exists -> incremental) ---
    let wm = store.get_watermark(table_key).unwrap();
    assert!(wm.is_some(), "watermark should exist after first run");

    // The runner reads the prior watermark from the state store and
    // threads it into SQL generation. The dialect substitutes a literal
    // in the WHERE clause (source-side semantics).
    let prior_wm = wm.unwrap();
    let plan = sample_replication_ir(MaterializationStrategy::Incremental {
        timestamp_column: "_fivetran_synced".into(),
        unique_key: Vec::new(),
        lookback: None,
        filter_column: None,
    });
    let sql =
        sql_gen::generate_insert_sql(&plan, &dialect, Some(&prior_wm.last_value), None).unwrap();
    assert!(sql.contains("INSERT INTO"));
    assert!(sql.contains("WHERE _fivetran_synced > TIMESTAMP '"));

    // Simulate successful run: update watermark
    let t2 = chrono::Utc::now();
    store
        .set_watermark(
            table_key,
            &WatermarkState {
                last_value: t2,
                updated_at: t2,
                append_unconfirmed: false,
            },
        )
        .unwrap();

    // --- Phase 3: Drift detected -> delete watermark -> full refresh ---
    let source_cols = vec![ColumnInfo {
        name: "amount".into(),
        data_type: "DOUBLE".into(),
        nullable: true,
    }];
    let target_cols = vec![ColumnInfo {
        name: "amount".into(),
        data_type: "INT".into(),
        nullable: true,
    }];
    let table = TableRef {
        catalog: "acme_warehouse".into(),
        schema: "staging__us_west__shopify".into(),
        table: "orders".into(),
    };
    let drift_result = drift::detect_drift(&table, &source_cols, &target_cols, &TestDialect);
    assert_eq!(drift_result.action, DriftAction::DropAndRecreate);

    // On drift: delete watermark to force full refresh
    store.delete_watermark(table_key).unwrap();
    assert!(store.get_watermark(table_key).unwrap().is_none());

    // Generate drop + full refresh SQL
    let drop_sql = drift::generate_drop_table_sql(&table, &dialect).unwrap();
    assert!(drop_sql.contains("DROP TABLE IF EXISTS"));

    let plan = sample_replication_ir(MaterializationStrategy::FullRefresh);
    let ctas_sql = sql_gen::generate_create_table_as_sql(&plan, &dialect).unwrap();
    assert!(ctas_sql.contains("CREATE OR REPLACE TABLE"));
}

// ===========================================================================
// Test 11: Row count anomaly detection with state store
// ===========================================================================

#[test]
fn test_anomaly_detection_with_state() {
    let (store, _dir) = temp_state();
    let table_key = "acme_warehouse.staging.orders";

    // Build up a baseline (5 runs with ~1000 rows)
    for count in [980, 1010, 995, 1020, 1005] {
        store.record_row_count(table_key, count, 10).unwrap();
    }

    let history = store.get_check_history(table_key).unwrap();
    assert_eq!(history.len(), 5);

    // Normal count: should not be anomaly
    let normal = rocky_core::state::detect_anomaly(table_key, 1015, &history, 50.0);
    assert!(!normal.is_anomaly, "1015 should be within normal range");

    // Spike: 5000 rows (way above baseline ~1002)
    let spike = rocky_core::state::detect_anomaly(table_key, 5000, &history, 50.0);
    assert!(spike.is_anomaly, "5000 should be detected as spike");
    assert!(spike.reason.contains("spiked"));

    // Drop: 0 rows
    let drop_result = rocky_core::state::detect_anomaly(table_key, 0, &history, 50.0);
    assert!(drop_result.is_anomaly, "0 should be detected as drop");
    assert!(drop_result.reason.contains("dropped"));
}

// ===========================================================================
// Test 12: Exact SQL output matches expected patterns
// ===========================================================================

#[test]
fn test_exact_incremental_sql_output_first_run() {
    let dialect = TestDialect;

    let plan = sample_replication_ir(MaterializationStrategy::Incremental {
        timestamp_column: "_fivetran_synced".into(),
        unique_key: Vec::new(),
        lookback: None,
        filter_column: None,
    });

    // First run: no prior watermark in state, dialect emits the
    // 1970-01-01 sentinel literal.
    let sql = sql_gen::generate_select_sql(&plan, &dialect, None).unwrap();

    let expected = "\
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders
WHERE _fivetran_synced > TIMESTAMP '1970-01-01 00:00:00'";

    assert_eq!(sql, expected, "incremental SELECT SQL must match exactly");
}

#[test]
fn test_exact_incremental_sql_output_with_prior_watermark() {
    use chrono::TimeZone;
    let dialect = TestDialect;

    let plan = sample_replication_ir(MaterializationStrategy::Incremental {
        timestamp_column: "_fivetran_synced".into(),
        unique_key: Vec::new(),
        lookback: None,
        filter_column: None,
    });

    // Second run: state has the previous run's `MAX(ts)` over the target.
    let prior = chrono::Utc.with_ymd_and_hms(2026, 4, 17, 9, 30, 0).unwrap();
    let sql = sql_gen::generate_select_sql(&plan, &dialect, Some(&prior)).unwrap();

    let expected = "\
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders
WHERE _fivetran_synced > TIMESTAMP '2026-04-17 09:30:00'";

    assert_eq!(sql, expected, "incremental SELECT SQL must match exactly");
}

#[test]
fn test_exact_full_refresh_sql_output() {
    let dialect = TestDialect;

    let plan = sample_replication_ir(MaterializationStrategy::FullRefresh);
    let sql = sql_gen::generate_select_sql(&plan, &dialect, None).unwrap();

    let expected = "\
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders";

    assert_eq!(sql, expected, "full refresh SELECT SQL must match exactly");
}

#[test]
fn test_exact_ctas_sql_output() {
    let dialect = TestDialect;

    let plan = sample_replication_ir(MaterializationStrategy::FullRefresh);
    let sql = sql_gen::generate_create_table_as_sql(&plan, &dialect).unwrap();

    let expected = "\
CREATE OR REPLACE TABLE acme_warehouse.staging__us_west__shopify.orders AS
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders";

    assert_eq!(sql, expected, "CTAS SQL must match exactly");
}

#[test]
fn test_exact_insert_sql_output_first_run() {
    let dialect = TestDialect;

    let plan = sample_replication_ir(MaterializationStrategy::Incremental {
        timestamp_column: "_fivetran_synced".into(),
        unique_key: Vec::new(),
        lookback: None,
        filter_column: None,
    });
    let sql = sql_gen::generate_insert_sql(&plan, &dialect, None, None).unwrap();

    let expected = "\
INSERT INTO acme_warehouse.staging__us_west__shopify.orders
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders
WHERE _fivetran_synced > TIMESTAMP '1970-01-01 00:00:00'";

    assert_eq!(sql, expected, "INSERT SQL must match exactly");
}

// ===========================================================================
// Test 9: time_interval end-to-end against in-process DuckDB (Phase 4)
// ===========================================================================
//
// These tests exercise the FULL time_interval execution path against a real
// in-process DuckDB, using the actual rocky-duckdb dialect (not the in-file
// TestDialect — that one emits Databricks-style REPLACE WHERE which DuckDB
// doesn't support).
//
// Pattern per test:
// 1. Open an in-memory DuckDB via DuckDbWarehouseAdapter::in_memory()
// 2. Create a source table and insert seed rows spanning multiple days.
// 3. Pre-create the target table with the right schema (the time_interval
//    DELETE+INSERT path requires the table to exist; the runtime would
//    handle the bootstrap separately, but here we just CREATE first).
// 4. Build a TransformationPlan with MaterializationStrategy::TimeInterval
//    and an explicit PartitionWindow for the partition under test.
// 5. Call sql_gen::generate_transformation_sql() with the rocky-duckdb dialect.
// 6. Execute each statement in order.
// 7. Query the target and assert.

mod time_interval_e2e {
    use rocky_core::incremental::{PartitionRecord, PartitionStatus, partition_key_to_window};
    use rocky_core::sql_gen;
    use rocky_core::state::StateStore;
    use rocky_core::traits::{SqlDialect, WarehouseAdapter};
    use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
    use rocky_ir::TimeGrain;
    use rocky_ir::{GovernanceConfig, MaterializationStrategy, ModelIr, SourceRef, TargetRef};
    use tempfile::TempDir;

    /// SQL to seed a stg_orders table with rows across 5 partitions
    /// (2026-04-04 through 2026-04-08), 2 customers, varying revenue.
    const SEED_INSERT_SQL: &str = "INSERT INTO main.stg_orders VALUES \
        ('2026-04-04 09:00:00'::TIMESTAMP, 1, 100.0), \
        ('2026-04-04 14:00:00'::TIMESTAMP, 2, 50.0),  \
        ('2026-04-05 10:00:00'::TIMESTAMP, 1, 200.0), \
        ('2026-04-06 11:00:00'::TIMESTAMP, 2, 75.0),  \
        ('2026-04-06 16:00:00'::TIMESTAMP, 2, 25.0),  \
        ('2026-04-07 08:00:00'::TIMESTAMP, 1, 300.0), \
        ('2026-04-07 13:00:00'::TIMESTAMP, 1, 150.0), \
        ('2026-04-07 18:00:00'::TIMESTAMP, 2, 80.0),  \
        ('2026-04-08 12:00:00'::TIMESTAMP, 1, 500.0)";

    /// Create a stg_orders table + insert seed data. Returns the adapter.
    async fn setup_with_seeds() -> DuckDbWarehouseAdapter {
        let adapter = DuckDbWarehouseAdapter::in_memory().expect("open in-memory duckdb");
        adapter
            .execute_statement(
                "CREATE TABLE main.stg_orders (\
                    order_at TIMESTAMP NOT NULL, \
                    customer_id INTEGER NOT NULL, \
                    amount DOUBLE NOT NULL\
                )",
            )
            .await
            .expect("create stg_orders");
        adapter
            .execute_statement(SEED_INSERT_SQL)
            .await
            .expect("insert seeds");
        // Pre-create the empty target table with the right schema. The
        // time_interval DELETE+INSERT cycle requires the table to exist;
        // the runtime would create it on first run, but here we just
        // bootstrap directly so each test starts from a clean slate.
        adapter
            .execute_statement(
                "CREATE TABLE main.fct_daily_orders AS \
                 SELECT \
                    CAST(order_at AS DATE) AS order_date, \
                    customer_id, \
                    COUNT(*) AS order_count, \
                    SUM(amount) AS revenue \
                 FROM main.stg_orders \
                 WHERE FALSE \
                 GROUP BY 1, 2",
            )
            .await
            .expect("create empty target");
        adapter
    }

    /// Build the [`ModelIr`] for the fct_daily_orders model with the
    /// given partition window populated.
    fn time_interval_ir(window_key: &str) -> ModelIr {
        let window = partition_key_to_window(TimeGrain::Day, window_key).expect("valid daily key");
        ModelIr::transformation(
            TargetRef {
                catalog: String::new(),
                schema: "main".into(),
                table: "fct_daily_orders".into(),
            },
            MaterializationStrategy::TimeInterval {
                time_column: "order_date".into(),
                granularity: TimeGrain::Day,
                window: Some(window),
            },
            vec![SourceRef {
                catalog: String::new(),
                schema: "main".into(),
                table: "stg_orders".into(),
            }],
            // The model SQL: aggregate by date + customer, with the
            // @start_date / @end_date placeholders gating the upstream scan.
            "SELECT \
                CAST(order_at AS DATE) AS order_date, \
                customer_id, \
                COUNT(*) AS order_count, \
                SUM(amount) AS revenue \
              FROM main.stg_orders \
              WHERE order_at >= @start_date AND order_at < @end_date \
              GROUP BY 1, 2"
                .into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        )
    }

    /// Extract a JSON value as u64. Used to parse COUNT(*) results, which
    /// duckdb returns as a JSON number.
    fn as_u64(v: &serde_json::Value) -> u64 {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            .unwrap_or_else(|| panic!("expected u64, got {v:?}"))
    }

    /// Extract a JSON value as f64. Used to parse SUM(amount) results.
    fn as_f64(v: &serde_json::Value) -> f64 {
        v.as_f64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
            .unwrap_or_else(|| panic!("expected f64, got {v:?}"))
    }

    /// Extract a JSON value as i64. For customer_id columns.
    fn as_i64(v: &serde_json::Value) -> i64 {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
            .unwrap_or_else(|| panic!("expected i64, got {v:?}"))
    }

    /// Execute the Vec<String> from generate_transformation_sql against the
    /// adapter, in order. Returns the number of rows in the target afterward.
    async fn execute_partition(adapter: &DuckDbWarehouseAdapter, plan: &ModelIr) -> u64 {
        let dialect: &dyn SqlDialect = adapter.dialect();
        let stmts = sql_gen::generate_transformation_sql(plan, dialect)
            .expect("generate time_interval SQL");
        // Sanity: the duckdb dialect emits 4 statements
        // (BEGIN/DELETE/INSERT/COMMIT) per Phase 2C.
        assert_eq!(stmts.len(), 4, "duckdb dialect should emit 4 statements");
        for stmt in &stmts {
            adapter
                .execute_statement(stmt)
                .await
                .expect("execute partition statement");
        }
        let result = adapter
            .execute_query("SELECT COUNT(*) FROM main.fct_daily_orders")
            .await
            .expect("count rows");
        as_u64(&result.rows[0][0])
    }

    #[tokio::test]
    async fn test_time_interval_single_partition_writes_only_window() {
        let adapter = setup_with_seeds().await;
        let plan = time_interval_ir("2026-04-07");
        let total_rows = execute_partition(&adapter, &plan).await;

        // 04-07 has 3 raw rows: customer 1 at 08:00 + 13:00 → 1 group,
        // customer 2 at 18:00 → 1 group. So 2 output rows.
        assert_eq!(
            total_rows, 2,
            "only 04-07 partition should be present after first run"
        );

        // Verify the actual content matches.
        let revenue = adapter
            .execute_query(
                "SELECT customer_id, order_count, revenue \
                 FROM main.fct_daily_orders \
                 WHERE order_date = '2026-04-07' \
                 ORDER BY customer_id",
            )
            .await
            .expect("query");
        assert_eq!(revenue.rows.len(), 2);
        // customer 1: 2 orders, $300 + $150 = $450
        assert_eq!(as_i64(&revenue.rows[0][0]), 1);
        assert_eq!(as_i64(&revenue.rows[0][1]), 2);
        assert_eq!(as_f64(&revenue.rows[0][2]), 450.0);
        // customer 2: 1 order, $80
        assert_eq!(as_i64(&revenue.rows[1][0]), 2);
        assert_eq!(as_i64(&revenue.rows[1][1]), 1);
        assert_eq!(as_f64(&revenue.rows[1][2]), 80.0);
    }

    #[tokio::test]
    async fn test_time_interval_idempotent_rerun() {
        let adapter = setup_with_seeds().await;
        let plan = time_interval_ir("2026-04-07");

        // Run partition 04-07 twice. Idempotency: row count must NOT
        // double on the second run.
        let first_count = execute_partition(&adapter, &plan).await;
        let second_count = execute_partition(&adapter, &plan).await;
        assert_eq!(
            first_count, second_count,
            "rerun must be idempotent — got {first_count} then {second_count}"
        );
        assert_eq!(first_count, 2);
    }

    #[tokio::test]
    async fn test_time_interval_multiple_partitions_accumulate() {
        let adapter = setup_with_seeds().await;

        // Run 04-04, 04-05, 04-06, 04-07 in sequence — each adds its own
        // partition's rows without disturbing the others.
        let mut total = 0u64;
        for key in ["2026-04-04", "2026-04-05", "2026-04-06", "2026-04-07"] {
            let plan = time_interval_ir(key);
            total = execute_partition(&adapter, &plan).await;
        }

        // Expected output rows per partition:
        //   04-04 → 2 (customer 1 + customer 2)
        //   04-05 → 1 (customer 1 only)
        //   04-06 → 1 (customer 2 has 2 orders → 1 group)
        //   04-07 → 2 (customer 1 + customer 2)
        // Total = 6
        assert_eq!(total, 6, "all 4 partitions should be present");

        // Verify each partition's data is independent.
        let result = adapter
            .execute_query(
                "SELECT order_date, COUNT(*) \
                 FROM main.fct_daily_orders \
                 GROUP BY order_date \
                 ORDER BY order_date",
            )
            .await
            .expect("group by date");
        assert_eq!(result.rows.len(), 4);
    }

    #[tokio::test]
    async fn test_time_interval_rerun_with_new_upstream_data_picks_up_changes() {
        let adapter = setup_with_seeds().await;
        let plan = time_interval_ir("2026-04-07");

        // First run with the original seed → 2 output rows.
        let count_before = execute_partition(&adapter, &plan).await;
        assert_eq!(count_before, 2);

        // Late-arriving data: a new order shows up for 04-07 after the
        // partition was already computed. This is the scenario watermark-
        // incremental fails on but time_interval handles via re-run.
        adapter
            .execute_statement(
                "INSERT INTO main.stg_orders VALUES \
                 ('2026-04-07 22:00:00'::TIMESTAMP, 3, 999.0)",
            )
            .await
            .expect("insert late row");

        // Re-run the same partition. The DELETE+INSERT cycle wipes the
        // partition and recomputes it from the now-larger upstream.
        let count_after = execute_partition(&adapter, &plan).await;
        assert_eq!(
            count_after, 3,
            "re-run after late arrival should add the new customer's group"
        );

        // Verify the late row is present.
        let result = adapter
            .execute_query(
                "SELECT customer_id, revenue \
                 FROM main.fct_daily_orders \
                 WHERE order_date = '2026-04-07' AND customer_id = 3",
            )
            .await
            .expect("query late row");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(as_f64(&result.rows[0][1]), 999.0);
    }

    #[tokio::test]
    async fn test_time_interval_state_store_records_lifecycle() {
        // This test does NOT execute SQL — it just verifies the state-store
        // record_partition / get_partition / list_partitions API works the
        // way the runtime executor uses it. SQL execution is covered by the
        // tests above.
        let dir = TempDir::new().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();

        // Mark a partition InProgress (start of a run).
        let mut record = PartitionRecord {
            model_name: "fct_daily_orders".into(),
            partition_key: "2026-04-07".into(),
            status: PartitionStatus::InProgress,
            computed_at: chrono::Utc::now(),
            row_count: 0,
            duration_ms: 0,
            run_id: "test-run".into(),
            checksum: None,
        };
        store.record_partition(&record).unwrap();

        // Verify InProgress visible.
        let fetched = store
            .get_partition("fct_daily_orders", "2026-04-07")
            .unwrap()
            .unwrap();
        assert_eq!(fetched.status, PartitionStatus::InProgress);

        // Mark Computed (end of a successful run).
        record.status = PartitionStatus::Computed;
        record.row_count = 42;
        record.duration_ms = 123;
        store.record_partition(&record).unwrap();

        let fetched = store
            .get_partition("fct_daily_orders", "2026-04-07")
            .unwrap()
            .unwrap();
        assert_eq!(fetched.status, PartitionStatus::Computed);
        assert_eq!(fetched.row_count, 42);

        // list_partitions returns the single partition.
        let listed = store.list_partitions("fct_daily_orders").unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].partition_key, "2026-04-07");
    }

    #[tokio::test]
    async fn test_time_interval_partition_window_substitutes_into_sql() {
        // Verify that the @start_date / @end_date placeholder substitution
        // produced by sql_gen actually filters the upstream correctly. This
        // is the SQL-level proof that the placeholder substitution from
        // Phase 2D works against a real warehouse.
        let adapter = setup_with_seeds().await;
        let plan = time_interval_ir("2026-04-05"); // expect 1 customer, 1 order

        let dialect: &dyn SqlDialect = adapter.dialect();
        let stmts = sql_gen::generate_transformation_sql(&plan, dialect).unwrap();

        // The INSERT statement (index 2 in the BEGIN/DELETE/INSERT/COMMIT vec)
        // should contain the substituted timestamp literals, not the
        // @start_date / @end_date tokens.
        let insert_stmt = &stmts[2];
        assert!(
            insert_stmt.contains("'2026-04-05 00:00:00'"),
            "@start_date should be substituted: {insert_stmt}"
        );
        assert!(
            insert_stmt.contains("'2026-04-06 00:00:00'"),
            "@end_date should be substituted: {insert_stmt}"
        );
        assert!(
            !insert_stmt.contains("@start_date"),
            "raw placeholder should be gone: {insert_stmt}"
        );
        assert!(
            !insert_stmt.contains("@end_date"),
            "raw placeholder should be gone: {insert_stmt}"
        );

        // Execute and verify the filter actually scoped the upstream.
        execute_partition(&adapter, &plan).await;
        let result = adapter
            .execute_query("SELECT COUNT(*) FROM main.fct_daily_orders")
            .await
            .unwrap();
        assert_eq!(
            as_u64(&result.rows[0][0]),
            1,
            "04-05 partition should produce exactly 1 row (1 customer that day)"
        );
    }

    #[tokio::test]
    async fn test_time_interval_bootstrap_creates_empty_target_then_partitions_work() {
        // Phase 7A bootstrap proof: starting from a database where the
        // target table does NOT exist, render and execute the bootstrap
        // SQL via sql_gen::generate_time_interval_bootstrap_sql, then
        // verify the table now exists with the right schema and zero
        // rows, and that a subsequent partition run populates it
        // correctly.
        let adapter = DuckDbWarehouseAdapter::in_memory().expect("open duckdb");

        // Set up the source. CRITICALLY: we do NOT pre-create the target.
        adapter
            .execute_statement(
                "CREATE TABLE main.stg_orders (\
                    order_at TIMESTAMP NOT NULL, \
                    customer_id INTEGER NOT NULL, \
                    amount DOUBLE NOT NULL\
                )",
            )
            .await
            .expect("create source");
        adapter
            .execute_statement(SEED_INSERT_SQL)
            .await
            .expect("insert seeds");

        // Step 1: render the bootstrap SQL and execute it.
        let plan = time_interval_ir("2026-04-07");
        let dialect: &dyn SqlDialect = adapter.dialect();
        let bootstrap_sql = sql_gen::generate_time_interval_bootstrap_sql(&plan, dialect)
            .expect("bootstrap render");
        adapter
            .execute_statement(&bootstrap_sql)
            .await
            .expect("execute bootstrap");

        // Step 2: target table now exists with the right schema but zero rows.
        let post_bootstrap = adapter
            .execute_query("SELECT COUNT(*) FROM main.fct_daily_orders")
            .await
            .expect("count after bootstrap");
        assert_eq!(
            as_u64(&post_bootstrap.rows[0][0]),
            0,
            "bootstrap must produce a zero-row table"
        );

        // Verify the column shape via DuckDB's information_schema (proves
        // the bootstrap CREATE TABLE captured the model's output schema).
        let cols = adapter
            .execute_query(
                "SELECT column_name FROM information_schema.columns \
                 WHERE table_schema = 'main' AND table_name = 'fct_daily_orders' \
                 ORDER BY ordinal_position",
            )
            .await
            .expect("describe columns");
        let col_names: Vec<String> = cols
            .rows
            .iter()
            .map(|r| r[0].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            col_names,
            vec!["order_date", "customer_id", "order_count", "revenue"],
            "bootstrap should capture all 4 model output columns"
        );

        // Step 3: run a partition normally — this should work end-to-end
        // because the table now exists.
        let total_rows = execute_partition(&adapter, &plan).await;
        assert_eq!(
            total_rows, 2,
            "after bootstrap + partition, should have 2 rows (the 04-07 partition)"
        );
    }

    /// #2233: a body whose placeholders sit only in a comment filters
    /// nothing, so the sentinel window cannot empty it. The bootstrap must
    /// still create a zero-row table and not copy the source rows.
    #[tokio::test]
    async fn test_time_interval_bootstrap_is_empty_when_placeholders_filter_nothing() {
        let adapter = DuckDbWarehouseAdapter::in_memory().expect("open duckdb");
        adapter
            .execute_statement(
                "CREATE TABLE main.events (id INTEGER NOT NULL, event_at TIMESTAMP NOT NULL)",
            )
            .await
            .expect("create source");
        // One row far outside any partition the test would run.
        adapter
            .execute_statement(
                "INSERT INTO main.events VALUES (1, TIMESTAMP '2020-01-01 00:00:00')",
            )
            .await
            .expect("insert out-of-partition row");

        let mut plan = time_interval_ir("2026-04-07");
        plan.target.table = "fct_events".into();
        plan.sql = "SELECT id, event_at FROM main.events -- @start_date @end_date".into();
        let dialect: &dyn SqlDialect = adapter.dialect();
        let bootstrap_sql = sql_gen::generate_time_interval_bootstrap_sql(&plan, dialect)
            .expect("bootstrap render");
        adapter
            .execute_statement(&bootstrap_sql)
            .await
            .expect("execute bootstrap");

        let count = adapter
            .execute_query("SELECT COUNT(*) FROM main.fct_events")
            .await
            .expect("count after bootstrap");
        assert_eq!(
            as_u64(&count.rows[0][0]),
            0,
            "bootstrap must not copy source rows: {bootstrap_sql}"
        );
        let cols = adapter
            .execute_query(
                "SELECT column_name FROM information_schema.columns \
                 WHERE table_schema = 'main' AND table_name = 'fct_events' \
                 ORDER BY ordinal_position",
            )
            .await
            .expect("describe columns");
        let col_names: Vec<&str> = cols.rows.iter().filter_map(|r| r[0].as_str()).collect();
        assert_eq!(col_names, vec!["id", "event_at"]);
    }

    #[tokio::test]
    async fn test_time_interval_window_metadata_is_inclusive_start_exclusive_end() {
        // Edge case: a row at exactly the start boundary should be included,
        // a row at exactly the end boundary should be excluded. This is the
        // half-open [start, end) contract from D2 of the plan.
        let adapter = setup_with_seeds().await;

        // Insert two rows at the exact boundaries of 04-07.
        adapter
            .execute_statement(
                "INSERT INTO main.stg_orders VALUES \
                 ('2026-04-07 00:00:00'::TIMESTAMP, 99, 1.0), \
                 ('2026-04-08 00:00:00'::TIMESTAMP, 99, 2.0)",
            )
            .await
            .unwrap();

        let plan = time_interval_ir("2026-04-07");
        execute_partition(&adapter, &plan).await;

        // The 04-07 00:00:00 row is INSIDE the window. The 04-08 00:00:00
        // row is OUTSIDE (exclusive end). Customer 99 should appear with
        // exactly 1 order, revenue = 1.0.
        let result = adapter
            .execute_query(
                "SELECT order_count, revenue \
                 FROM main.fct_daily_orders \
                 WHERE order_date = '2026-04-07' AND customer_id = 99",
            )
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            as_u64(&result.rows[0][0]),
            1,
            "boundary start should be included"
        );
        assert_eq!(
            as_f64(&result.rows[0][1]),
            1.0,
            "boundary end should be EXCLUDED"
        );
    }
}

// ===========================================================================
// Test 21: Grace-period column drop lifecycle with state store
// ===========================================================================

#[test]
fn test_grace_period_column_drop_lifecycle() {
    use chrono::{Duration, Utc};
    use rocky_core::drift::{detect_column_drops, generate_drop_column_sql};

    let (store, _dir) = temp_state();
    let table_key = "acme_warehouse.staging.orders";
    let table = TableRef {
        catalog: "acme_warehouse".into(),
        schema: "staging".into(),
        table: "orders".into(),
    };

    let source = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "INT".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "amount".into(),
            data_type: "DOUBLE".into(),
            nullable: true,
        },
    ];
    let target = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "INT".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "amount".into(),
            data_type: "DOUBLE".into(),
            nullable: true,
        },
        ColumnInfo {
            name: "old_status".into(),
            data_type: "STRING".into(),
            nullable: true,
        },
    ];

    let now = Utc::now();

    // --- Phase 1: First detection — column enters grace period ---
    let existing = store.list_grace_periods(table_key).unwrap();
    assert!(existing.is_empty());

    let result = detect_column_drops(&source, &target, 7, &existing, now);

    assert_eq!(result.new_records.len(), 1);
    assert_eq!(result.new_records[0].column_name, "old_status");
    assert_eq!(result.in_grace_period.len(), 1);
    assert!(result.expired.is_empty());

    // Persist the new record.
    let mut record = result.new_records[0].clone();
    record.table_key = table_key.to_string();
    store.set_grace_period(&record).unwrap();

    // Verify it persisted.
    let stored = store
        .get_grace_period(table_key, "old_status")
        .unwrap()
        .unwrap();
    assert_eq!(stored.column_name, "old_status");

    // --- Phase 2: Mid-grace-period run — column is still in grace period ---
    let mid_run = now + Duration::days(3);
    let existing = store.list_grace_periods(table_key).unwrap();
    let result = detect_column_drops(&source, &target, 7, &existing, mid_run);

    assert!(result.new_records.is_empty());
    assert_eq!(result.in_grace_period.len(), 1);
    assert_eq!(result.in_grace_period[0].days_remaining, 4);
    assert!(result.expired.is_empty());

    // --- Phase 3: Past grace period — column should be dropped ---
    let past_grace = now + Duration::days(8);
    let existing = store.list_grace_periods(table_key).unwrap();
    let result = detect_column_drops(&source, &target, 7, &existing, past_grace);

    assert!(result.new_records.is_empty());
    assert!(result.in_grace_period.is_empty());
    assert_eq!(result.expired.len(), 1);
    assert_eq!(result.expired[0], "old_status");

    // Generate DROP COLUMN SQL.
    let dialect = TestDialect;
    let drop_stmts = generate_drop_column_sql(&table, &result.expired, &dialect).unwrap();
    assert_eq!(drop_stmts.len(), 1);
    assert!(drop_stmts[0].contains("DROP COLUMN \"old_status\""));

    // Clean up state.
    let removed = store.delete_grace_period(table_key, "old_status").unwrap();
    assert!(removed);
    assert!(store.list_grace_periods(table_key).unwrap().is_empty());
}

// ===========================================================================
// Test 22: Grace-period column reappears in source
// ===========================================================================

#[test]
fn test_grace_period_column_reappears() {
    use chrono::Utc;
    use rocky_core::drift::detect_column_drops;
    use rocky_core::state::GracePeriodRecord;

    let (store, _dir) = temp_state();
    let table_key = "acme_warehouse.staging.orders";

    let now = Utc::now();

    // Column was detected as dropped 2 days ago.
    let record = GracePeriodRecord {
        table_key: table_key.to_string(),
        column_name: "status".into(),
        data_type: "STRING".into(),
        first_seen_at: now - chrono::Duration::days(2),
        expires_at: now + chrono::Duration::days(5),
    };
    store.set_grace_period(&record).unwrap();

    // Now the source has the column again.
    let source = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "INT".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "status".into(),
            data_type: "STRING".into(),
            nullable: true,
        },
    ];
    let target = vec![
        ColumnInfo {
            name: "id".into(),
            data_type: "INT".into(),
            nullable: false,
        },
        ColumnInfo {
            name: "status".into(),
            data_type: "STRING".into(),
            nullable: true,
        },
    ];

    let existing = store.list_grace_periods(table_key).unwrap();
    let result = detect_column_drops(&source, &target, 7, &existing, now);

    // Column reappeared — record should be cleaned up.
    assert!(result.new_records.is_empty());
    assert!(result.in_grace_period.is_empty());
    assert!(result.expired.is_empty());
    assert_eq!(result.reappeared.len(), 1);
    assert_eq!(result.reappeared[0], "status");

    // Clean up state.
    store.delete_grace_period(table_key, "status").unwrap();
    assert!(store.list_grace_periods(table_key).unwrap().is_empty());
}

// ===========================================================================
// Test 12: Merge strategy end-to-end against in-process DuckDB
// ===========================================================================
//
// Pins idempotency: re-emitting the same source delta across repeated
// `rocky run` invocations must converge to a stable target — the row count
// must not grow, and matched rows must reflect the latest source values.
//
// Uses the real `rocky-duckdb` dialect via `DuckDbConnector::in_memory()` so
// the test exercises the same SQL Rocky would emit at runtime, including
// DuckDB's unqualified-LHS quirk in `UPDATE SET`.
mod merge_strategy_e2e {
    use rocky_core::sql_gen;
    use rocky_core::traits::SqlDialect;
    use rocky_duckdb::DuckDbConnector;
    use rocky_duckdb::dialect::DuckDbSqlDialect;
    use rocky_ir::{
        ColumnSelection, GovernanceConfig, MaterializationStrategy, ModelIr, SourceRef, TargetRef,
    };

    /// Build a replication ModelIr that merges from `main.src_customers` into
    /// `main.dim_customers` on `id`, updating `ts` and `val`.
    fn merge_ir() -> ModelIr {
        ModelIr::replication(
            TargetRef {
                catalog: String::new(),
                schema: "main".into(),
                table: "dim_customers".into(),
            },
            MaterializationStrategy::Merge {
                unique_key: vec!["id".into()],
                update_columns: ColumnSelection::Explicit(vec!["ts".into(), "val".into()]),
            },
            SourceRef {
                catalog: String::new(),
                schema: "main".into(),
                table: "src_customers".into(),
            },
            ColumnSelection::Explicit(vec!["id".into(), "ts".into(), "val".into()]),
            vec![],
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
        )
    }

    /// Refresh `main.src_customers` with the given two rows. Mirrors what a
    /// Fivetran-style replication run would do upstream of MERGE.
    fn refresh_source(conn: &DuckDbConnector, ts: &str, val_a: &str, val_b: &str) {
        conn.execute_sql("DROP TABLE IF EXISTS main.src_customers")
            .expect("drop src");
        conn.execute_sql("CREATE TABLE main.src_customers (id INTEGER, ts TIMESTAMP, val VARCHAR)")
            .expect("create src");
        conn.execute_sql(&format!(
            "INSERT INTO main.src_customers VALUES \
             (1, TIMESTAMP '{ts}', '{val_a}'), \
             (2, TIMESTAMP '{ts}', '{val_b}')",
        ))
        .expect("seed src");
    }

    #[test]
    fn test_duckdb_merge_idempotent_under_whole_table_resync() {
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        let dialect = DuckDbSqlDialect::plain();

        // Bootstrap an empty target table with the merge column schema.
        conn.execute_sql("CREATE TABLE main.dim_customers (id INTEGER, ts TIMESTAMP, val VARCHAR)")
            .expect("create target");

        let ir = merge_ir();
        let merge_sql = sql_gen::generate_merge_sql(&ir, &dialect as &dyn SqlDialect)
            .expect("generate MERGE SQL");

        // --- Run 1: empty target → 2 inserts ---
        refresh_source(&conn, "2026-01-01 00:00:00", "a", "b");
        conn.execute_sql(&merge_sql).expect("merge run 1");

        let after_1 = conn
            .execute_sql("SELECT id, val, ts FROM main.dim_customers ORDER BY id")
            .expect("query post-run-1");
        assert_eq!(after_1.rows.len(), 2, "first merge should insert 2 rows");
        assert_eq!(after_1.rows[0][1].as_str(), Some("a"));
        assert_eq!(after_1.rows[1][1].as_str(), Some("b"));
        let ts_after_1 = after_1.rows[0][2].clone();

        // --- Run 2: same keys, refreshed ts, id=2 value changed → no row growth ---
        refresh_source(&conn, "2026-02-01 00:00:00", "a", "b_updated");
        conn.execute_sql(&merge_sql).expect("merge run 2");

        let after_2 = conn
            .execute_sql("SELECT id, val, ts FROM main.dim_customers ORDER BY id")
            .expect("query post-run-2");
        assert_eq!(
            after_2.rows.len(),
            2,
            "merge must not duplicate rows on resync"
        );
        assert_eq!(after_2.rows[0][1].as_str(), Some("a"), "id=1 val unchanged");
        assert_eq!(
            after_2.rows[1][1].as_str(),
            Some("b_updated"),
            "id=2 val updated from source"
        );
        // Both rows now carry the refreshed timestamp.
        assert_ne!(
            after_2.rows[0][2], ts_after_1,
            "timestamp on id=1 must be refreshed by MERGE UPDATE"
        );
        assert_eq!(
            after_2.rows[0][2], after_2.rows[1][2],
            "both rows should share the refreshed timestamp"
        );

        // --- Run 3: same source again → still 2 rows, still latest values ---
        conn.execute_sql(&merge_sql).expect("merge run 3");

        let after_3 = conn
            .execute_sql("SELECT id, val FROM main.dim_customers ORDER BY id")
            .expect("query post-run-3");
        assert_eq!(after_3.rows.len(), 2, "third merge must still be 2 rows");
        assert_eq!(after_3.rows[0][1].as_str(), Some("a"));
        assert_eq!(after_3.rows[1][1].as_str(), Some("b_updated"));
    }

    /// Sanity: DuckDB MERGE with `update_columns = All` must still fail-fast.
    /// Mirrors `test_merge_rejects_update_set_star` in `rocky-duckdb` so a
    /// regression that silently emits `UPDATE SET *` from the sql_gen path
    /// is caught here too.
    #[test]
    fn test_duckdb_merge_rejects_update_set_star_via_sql_gen() {
        let dialect = DuckDbSqlDialect::plain();
        let ir = ModelIr::replication(
            TargetRef {
                catalog: String::new(),
                schema: "main".into(),
                table: "dim_customers".into(),
            },
            MaterializationStrategy::Merge {
                unique_key: vec!["id".into()],
                update_columns: ColumnSelection::All,
            },
            SourceRef {
                catalog: String::new(),
                schema: "main".into(),
                table: "src_customers".into(),
            },
            ColumnSelection::All,
            vec![],
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
        );

        let result = sql_gen::generate_merge_sql(&ir, &dialect as &dyn SqlDialect);
        assert!(
            result.is_err(),
            "DuckDB MERGE with update_columns = All must error in sql_gen"
        );
    }
}

// ===========================================================================
// Delivery timing: due time and lateness recorded per run
// ===========================================================================
//
// A real DuckDB build of a product's output model, timed by an injected
// clock. Each run is stamped by `stamp_delivery_timing` (the function the CLI
// calls before it writes a run record), written to the state store, and read
// back. The first delivery lands before its 06:00 deadline. The second starts
// after the next day's deadline and must still serve it, so it records late.

mod delivery_timing_e2e {
    use chrono::{DateTime, TimeZone, Utc};
    use rocky_core::delivery::{ProductDeadline, stamp_delivery_timing};
    use rocky_core::product::spec::DeliverBy;
    use rocky_core::state::{
        ModelExecution, RecordedTarget, RunRecord, RunScope, RunStatus, RunTrigger, SessionSource,
        StateStore,
    };
    use rocky_core::traits::WarehouseAdapter;
    use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
    use tempfile::TempDir;

    /// The injected clock: every instant the test uses comes from here.
    fn at(day: u32, hour: u32, minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 5, day, hour, minute, 0).unwrap()
    }

    fn deadline() -> ProductDeadline {
        ProductDeadline {
            product: "revenue_daily".to_string(),
            output_model: "revenue_daily".to_string(),
            deliver_by: DeliverBy {
                cron: "0 6 * * *".to_string(),
                tz: chrono_tz::Tz::UTC,
            },
        }
    }

    /// Build the model in DuckDB and return the rows it wrote.
    async fn build(adapter: &DuckDbWarehouseAdapter) -> u64 {
        adapter
            .execute_statement(
                "CREATE OR REPLACE TABLE main.revenue_daily AS \
                 SELECT client_id, SUM(amount) AS revenue \
                 FROM main.charges GROUP BY client_id",
            )
            .await
            .expect("build revenue_daily");
        let result = adapter
            .execute_query("SELECT COUNT(*) AS n FROM main.revenue_daily")
            .await
            .expect("count rows");
        let cell = &result.rows[0][0];
        cell.as_u64()
            .or_else(|| cell.as_str().and_then(|s| s.parse().ok()))
            .expect("a row count")
    }

    fn run_record(
        run_id: &str,
        started: DateTime<Utc>,
        model_started: DateTime<Utc>,
        model_finished: DateTime<Utc>,
        rows: u64,
        scope: RunScope,
    ) -> RunRecord {
        RunRecord {
            actor: None,
            model_decisions: Vec::new(),
            run_id: run_id.to_string(),
            started_at: started,
            finished_at: model_finished,
            status: RunStatus::Success,
            models_executed: vec![ModelExecution {
                failure: None,
                reused_from_run_id: None,
                row_count: None,
                model_name: "revenue_daily".to_string(),
                started_at: model_started,
                finished_at: model_finished,
                duration_ms: u64::try_from((model_finished - model_started).num_milliseconds())
                    .unwrap(),
                rows_affected: Some(rows),
                status: "success".to_string(),
                sql_hash: "h".to_string(),
                skip_hash: None,
                upstream_freshness: None,
                bytes_scanned: None,
                bytes_written: None,
                egress_bytes: None,
                tenant: None,
                recipe_hash: None,
                input_hash: None,
                input_proof_class: None,
                env_hash: None,
                hash_scheme: None,
                output_column_hashes: None,
                attempts: Vec::new(),
                output_version: None,
                stored_bytes: None,
                upstream_reads: None,
                output_target: Some(RecordedTarget {
                    model: "revenue_daily".to_string(),
                    catalog: String::new(),
                    schema: "main".to_string(),
                    table: "revenue_daily".to_string(),
                }),
                due_at: None,
                wait_for_upstream_ms: None,
            }],
            trigger: RunTrigger::Schedule,
            config_hash: "cfg".to_string(),
            triggering_identity: None,
            session_source: SessionSource::Cli,
            git_commit: None,
            git_branch: None,
            idempotency_key: None,
            target_catalog: None,
            hostname: "e2e".to_string(),
            rocky_version: "0.0.0-e2e".to_string(),
            check_outcomes: Vec::new(),
            pipeline: Some("revenue".to_string()),
            submission_id: None,
            check_gate_failed: false,
            verify_after_failed: false,
            rocky_branch: None,
            retry_of: None,
            test_results: Vec::new(),
            run_scope: Some(scope),
            queued_ms: None,
            source_volumes: Vec::new(),
            output_volumes: Vec::new(),
            hold: None,
        }
    }

    #[tokio::test]
    async fn records_lateness_for_an_on_time_run_and_a_late_run() {
        let adapter = DuckDbWarehouseAdapter::in_memory().expect("open in-memory duckdb");
        adapter
            .execute_statement(
                "CREATE TABLE main.charges AS SELECT * FROM (VALUES \
                 (1, 100.0), (1, 50.0), (2, 75.0)) AS t(client_id, amount)",
            )
            .await
            .expect("seed charges");
        let dir = TempDir::new().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let deadlines = [deadline()];

        // Day 1: the run starts 05:30, the model starts 05:32, lands 05:40.
        let rows = build(&adapter).await;
        assert_eq!(rows, 2, "the build really ran");
        let mut on_time = run_record(
            "run-day1",
            at(1, 5, 30),
            at(1, 5, 32),
            at(1, 5, 40),
            rows,
            RunScope::Production,
        );
        stamp_delivery_timing(&mut on_time, &store, &deadlines).unwrap();
        store.record_run(&on_time).unwrap();

        // Day 2: the run starts 07:00, after the day-2 deadline; lands 07:30.
        let rows = build(&adapter).await;
        let mut late = run_record(
            "run-day2",
            at(2, 7, 0),
            at(2, 7, 5),
            at(2, 7, 30),
            rows,
            RunScope::Production,
        );
        stamp_delivery_timing(&mut late, &store, &deadlines).unwrap();
        store.record_run(&late).unwrap();

        let day1 = store.get_run("run-day1").unwrap().expect("day 1 recorded");
        let exec = &day1.models_executed[0];
        assert_eq!(exec.due_at, Some(at(1, 6, 0)));
        assert_eq!(exec.late_by_seconds(), Some(-20 * 60), "20 minutes early");
        assert_eq!(exec.wait_for_upstream_ms, Some(2 * 60 * 1000));

        let day2 = store.get_run("run-day2").unwrap().expect("day 2 recorded");
        let exec = &day2.models_executed[0];
        assert_eq!(
            exec.due_at,
            Some(at(2, 6, 0)),
            "a run that starts after the deadline still serves it"
        );
        assert_eq!(exec.late_by_seconds(), Some(90 * 60), "90 minutes late");
        assert_eq!(exec.wait_for_upstream_ms, Some(5 * 60 * 1000));

        // Day 3: late again. The late day-2 delivery covered day 2 only, so
        // this one serves day 3 06:00, not day 4.
        let rows = build(&adapter).await;
        let mut late_again = run_record(
            "run-day3",
            at(3, 7, 0),
            at(3, 7, 0),
            at(3, 7, 15),
            rows,
            RunScope::Production,
        );
        stamp_delivery_timing(&mut late_again, &store, &deadlines).unwrap();
        store.record_run(&late_again).unwrap();
        let day3 = store.get_run("run-day3").unwrap().expect("day 3 recorded");
        assert_eq!(day3.models_executed[0].due_at, Some(at(3, 6, 0)));
        assert_eq!(day3.models_executed[0].late_by_seconds(), Some(75 * 60));
    }

    #[tokio::test]
    async fn a_shadow_run_records_no_deadline() {
        let dir = TempDir::new().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let mut shadow = run_record(
            "run-shadow",
            at(1, 5, 30),
            at(1, 5, 30),
            at(1, 7, 0),
            1,
            RunScope::Shadow { schema: None },
        );
        stamp_delivery_timing(&mut shadow, &store, &[deadline()]).unwrap();
        assert_eq!(shadow.models_executed[0].due_at, None);
        assert_eq!(shadow.models_executed[0].wait_for_upstream_ms, Some(0));
    }
}
