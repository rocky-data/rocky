mod adapter;
mod ai;
mod ai_contract;
pub mod apply;
pub(crate) mod approval_scope;
mod archive;
pub(crate) mod audit;
mod backfill;
#[cfg(feature = "duckdb")]
pub mod bench;
mod branch;
mod brief;
mod catalog;
#[cfg(feature = "duckdb")]
mod ci;
pub(crate) mod ci_diff;
mod column_skip;
mod compact;
mod compare;
mod compile;
mod completions;
mod compliance;
pub(crate) mod connector_init;
mod connector_load;
mod connector_test;
mod containment;
pub(crate) mod cost;
mod dag;
mod declarative_test;
pub mod defer_state;
mod discover;
mod docs;
mod docs_parquet;
mod doctor;
mod drift_governance;
mod emit_sql;
mod estimate;
mod export_openapi;
mod export_schemas;
mod fmt;
mod freeze_fence;
pub mod freshness;
pub mod fulfill_api;
mod functions_ddl;
mod gc;
pub mod groups;
mod history;
mod hooks;
mod import_dbt;
mod imports_check;
mod imports_update;
mod init;
mod init_adapter;
mod intent_check;
mod lineage;
mod lineage_diff;
mod lint;
mod list;
mod load;
mod lsp;
mod metrics;
mod optimize;
pub mod package;
#[cfg(test)]
mod pipes_guard_tests;
pub mod plan;
pub mod plan_cost;
mod playground;
mod policy;
mod preview;
mod preview_rows;
pub mod product;
mod profile;
mod profile_storage;
mod publish_ir;
mod replay;
pub(crate) mod resilience;
mod restore;
mod retention_status;
mod reuse_decision;
pub(crate) mod review;
mod run;
mod run_audit;
mod run_cancel;
mod run_content_addressed;
mod run_dag_exec;
mod run_incremental;
mod run_local;
pub(crate) mod run_output_version;
mod run_policy_gate;
mod run_retry;
mod run_source_sync;
pub(crate) mod run_source_volume;
pub(crate) mod run_stored_bytes;
pub(crate) mod run_tests;
pub(crate) mod run_upstream_reads;
pub(crate) mod run_volume;
mod run_watch;
pub mod schedule_spool;
pub mod schedule_status;
pub mod scheduler;
mod seed;
pub(crate) mod serve;
pub(crate) mod shadow_lifecycle;
#[cfg(test)]
pub(crate) mod shadowed_table_fixture;
mod shell;
mod skip_gate;
mod snapshot;
mod state;
#[cfg(feature = "duckdb")]
mod test;
mod test_adapter;
mod tick;
mod token;
mod trace;
mod validate;
mod validate_migration;
mod warehouse_read;
#[cfg(test)]
pub(crate) mod warehouse_reading_fixture;
mod watch;

pub use adapter::{
    discover_adapters_on_path, resolve_adapter_command, run_adapter_info, run_adapter_list,
};
pub use ai::{
    SchemaBuckets, build_schema_context, run_ai, run_ai_explain, run_ai_sync, run_ai_test,
};
pub use ai_contract::{
    CellValues, LiveLeafSchemas, contract_notes, describe_leaf_sources, leaf_source_reads,
    live_describe_scope, no_table_reason, overlay_live_schemas, profile_column,
    profile_data_regions, run_ai_contract,
};
pub use apply::{
    EmptyTouched, PolicyGate, evaluate_apply_policy, evaluate_apply_policy_durable,
    evaluate_apply_policy_with_extra_classifications, evaluate_apply_policy_with_policy,
    marker_freezes_before_gate, run_apply, run_apply_inline_for_run,
};
pub use archive::{run_archive, run_archive_apply, run_archive_catalog};
pub use audit::{
    AuditQuery, compute_audit, compute_audit_for, compute_audit_scorecard, resolve_product_scope,
    run_audit, run_audit_for, run_audit_scorecard,
};
pub use backfill::run_backfill;
#[cfg(feature = "duckdb")]
pub use bench::run_bench;
pub use branch::{
    APPROVAL_SKIP_ENV, compute_branch_list, compute_branch_show, resolve_branch_shadow_config,
    run_branch_approve, run_branch_compare, run_branch_create, run_branch_delete, run_branch_list,
    run_branch_promote, run_branch_promote_from_plan, run_branch_show, validate_branch_name,
};
pub use brief::{BriefSince, compute_brief, run_brief};
pub use catalog::{
    CatalogFormat, compute_catalog_output, default_out_dir as catalog_default_out_dir, run_catalog,
};
pub(crate) use catalog::{catalog_output_from_compiled, read_run_facts_request_scoped};
#[cfg(feature = "duckdb")]
pub use ci::run_ci;
pub use ci_diff::{
    CiDiffMode, SeedRead, ci_diff_mode, extract_base_compile, project_ir_from_compile, run_ci_diff,
    seed_read,
};
pub(crate) use ci_diff::{GIT_OPTIONAL_LOCKS_ENV, GIT_OPTIONAL_LOCKS_VALUE};
pub use compact::{run_compact, run_compact_apply, run_compact_catalog, run_measure_dedup};
pub use compare::compare;
pub(crate) use compile::checked_target_dialects_at;
pub use compile::{
    ModelScope, apply_model_target_gates, compile_output, compile_output_scoped, run_compile,
    run_compile_dbt_attach, run_compile_with_options,
};
pub use completions::run_completions;
pub use compliance::{
    ComplianceRouteError, compute_compliance, compute_compliance_credential_tolerant,
    run_compliance,
};
pub use connector_init::{
    ConnectorLang, HELPER_FILE_NAME, HELPER_PY, run_connector_init, scaffold_connector,
};
pub use connector_load::{
    ConnectorLoadOutcome, ConnectorLoadParams, claim_key, claim_ttl_hours, execute_connector_load,
    run_connector_load,
};
pub use connector_test::{
    ConnectorTestRun, ConnectorTestSpec, TEST_SPEC_FILE_NAME, execute_connector_test,
    run_connector_test,
};
pub use cost::{CostGroupBy, compute_cost, compute_month_cost, run_cost};
pub use dag::{dag_output, run_dag};
pub use discover::discover;
pub use docs::{DocsFormat, run_docs};
pub use doctor::{DoctorCheckSet, doctor};
pub(crate) use doctor::{DoctorOutput, doctor_output};
#[cfg(test)]
pub(crate) use doctor::{HealthCheck, HealthStatus};
pub use emit_sql::{run_emit_sql, run_emit_sql_with_selection};
pub(crate) use estimate::compute_estimate_as;
pub use estimate::{EstimateReport, compute_estimate, run_estimate};
pub use export_openapi::export_openapi;
pub use export_schemas::{export_schemas, schemas_hash};
pub use fmt::run_fmt;
#[cfg(test)]
pub(crate) use freshness::freshness_output;
pub(crate) use freshness::freshness_read;
pub use freshness::run_freshness;
pub use freshness::{FreshnessCheckResult, FreshnessOutput, FreshnessSummary};
pub use fulfill_api::propose_governed_run_plan;
#[cfg(test)]
pub(crate) use gc::gather_report as gather_gc_report;
#[cfg(test)]
pub(crate) use gc::tests::seed_one_derivable as seed_one_derivable_for_route_test;
pub(crate) use gc::{
    AdapterCost, adapter_cost_from_config, gc_report_from_facts, read_gc_facts_request_scoped,
};
pub use gc::{run_gc_derivable, run_gc_plan};
#[cfg(test)]
pub(crate) use history::{StoreBudget, open_probe};
pub use history::{
    history_run_output, history_runs_output, history_runs_output_filtered, model_history_output,
    recipe_history_output, recipe_history_output_request_scoped, run_history,
};
pub(crate) use history::{parse_since, with_request_scoped_store};
pub(crate) use hooks::hooks_list_output_program_only;
pub use hooks::{run_hooks_list, run_hooks_test};
pub use import_dbt::run_import_dbt;
pub use imports_update::run_imports_update;
pub use init::init;
pub use init_adapter::run_init_adapter;
pub use lineage::{column_lineage_output, lineage_output, run_lineage};
pub use lineage_diff::run_lineage_diff;
pub use lint::run_lint;
pub(crate) use lint::{LintConfigError, lint_report, served_model_roots};
pub use list::{
    list_adapters, list_adapters_output, list_consumers, list_deps, list_models,
    list_models_output, list_models_selected, list_pipelines, list_pipelines_output, list_sources,
    list_sources_output,
};
pub use load::run_load;
pub use lsp::run_lsp;
pub use metrics::{metrics_output, run_metrics};
pub use optimize::{optimize_output, run_optimize};
pub use package::{
    PackageBuildOptions, run_package_add, run_package_list, run_package_remove, run_package_update,
};
pub use plan::{
    ModelNotFound, PlanRunOptions, compute_embedded_capabilities, plan, plan_preview_output,
    plan_promote, populate_governance_actions,
};
pub use playground::{PLAYGROUND_TEMPLATES, run_playground, run_playground_with_template};
pub use policy::{
    PolicyShowLedger, PolicyShowMarkers, assemble_policy_show, compute_policy_check,
    compute_policy_show, compute_policy_test, load_policy_show_markers, policy_show_config,
    policy_show_remote_backend, policy_show_unconsulted_ledger, read_policy_show_ledger,
    run_policy_check, run_policy_freeze, run_policy_show, run_policy_test,
};
pub use preview::{
    PreviewDiffAlgorithmSelector, run_preview_cost, run_preview_create, run_preview_diff,
};
#[cfg(test)]
pub(crate) use preview_rows::{PREPARE_HOLD_FOR_TEST, QUERY_HOLD_FOR_TEST};
pub use preview_rows::{PreviewFailure, compute_preview_rows, run_preview_rows};
pub use product::{
    run_product_approve, run_product_clear_breach, run_product_compile, run_product_journal,
    run_product_list, run_product_status, run_product_verify,
};
pub use profile::run_profile;
pub use profile_storage::run_profile_storage;
pub use publish_ir::run_publish_ir;
pub use replay::{
    ReplayFacts, ReplayLookupError, classify_replay_facts, compute_replay_check,
    read_replay_facts_request_scoped, run_replay, run_replay_check, run_replay_execute,
    run_replay_execute_warehouse,
};
pub use restore::run_restore_plan;
pub use retention_status::run_retention_status;
pub(crate) use retention_status::{
    retention_declared_output, retention_drift_read, retention_probe_targets,
};
pub use review::{
    ApprovalContext, compute_review, compute_review_queue, compute_review_status,
    compute_review_status_with_approver, compute_review_with_disclosure,
    compute_review_with_state_path, plan_is_reviewable, run_review, run_review_queue,
    run_review_status,
};
pub use schedule_spool::{ScheduleSpoolError, compute_schedule_spool, state_schedule_spool};
pub use schedule_status::{ScheduleStatusError, schedule_status_output};
#[cfg(test)]
pub(crate) use warehouse_read::{READ_HOLD_FOR_TEST, hold_read_for_test};
pub(crate) use warehouse_read::{ReadRouteError, WarehouseAccess};
// Re-exported so the `rocky` bin can build a clap ValueEnum for
// `--target-dialect` without taking a direct dep on rocky-sql.
pub use declarative_test::TestBatching;
pub use defer_state::{DeferStateError, DeferStateSource};
pub use plan_cost::CostEstimateMode;
pub use rocky_sql::transpile::Dialect;
pub use run::{
    CheckGateFailure, DeferOptions, Interrupted, PartialFailure, PartitionRunOptions, RunContracts,
    ShadowComparisonFailure, SkipRunOptions, refuse_configured_side_effects,
    require_shadow_support_for_config, resolve_run_selection, run,
};
pub use run_dag_exec::{run_with_dag, run_with_dag_and_contracts};
pub use run_policy_gate::DirectRunGate;
pub use run_retry::{RetrySelection, resolve_retry_failed};
pub use run_watch::run_watch as run_with_watch;
pub use seed::run_seed;
pub use serve::{resolve_serve_config_path, run_serve};
pub use shell::run_shell;
pub use snapshot::run_snapshot;
pub use state::{
    state_clear_schema_cache, state_reconcile_watermark, state_retention_sweep,
    state_schedule_hold, state_show,
};
#[cfg(feature = "duckdb")]
pub use test::declarative_test_output;
#[cfg(feature = "duckdb")]
pub use test::run_declarative_tests;
#[cfg(feature = "duckdb")]
pub use test::{dialect_warning, run_test, run_test_with_selection, test_output};
pub use test_adapter::{run_test_adapter, run_test_adapter_builtin};
pub use tick::run_tick;
pub use token::{NewToken, run_token_new};
pub use trace::{compute_trace, run_trace};
pub use validate::validate;
pub use validate_migration::run_validate_migration;
pub use watch::run_watch;

use anyhow::Result;
use indexmap::IndexMap;

// --- helpers ---

/// Parses a filter string like "client=acme" into (key, value).
pub(crate) fn parse_filter(filter: &str) -> Result<(String, String)> {
    let parts: Vec<&str> = filter.splitn(2, '=').collect();
    if parts.len() != 2 {
        anyhow::bail!("invalid filter '{filter}': expected key=value (e.g., client=acme)");
    }
    Ok((parts[0].to_string(), parts[1].to_string()))
}

/// Checks if a connector matches a filter.
///
/// Reserved keys:
/// - `id` matches against `DiscoveredConnector.id`.
/// - `table` is also reserved (used for per-table filtering); the
///   connector-level filter never accepts it as a schema-component
///   axis. Callers that need to filter by table name must apply the
///   `table=` filter on the discovered table list separately. See
///   [`filter_table_matches`].
///
/// All other keys match against parsed schema components.
pub(crate) fn matches_filter(
    conn: &rocky_core::source::DiscoveredConnector,
    parsed: &rocky_core::schema::ParsedSchema,
    filter_key: &str,
    filter_value: &str,
) -> bool {
    if filter_key == "id" {
        return conn.id == filter_value;
    }
    if filter_key == "table" {
        // `table=` is consumed at the table level — every connector
        // passes the connector-level filter; the table loop filters
        // the discovered tables individually via
        // `filter_table_matches`.
        return true;
    }
    match parsed.get(filter_key) {
        Some(val) => val == filter_value,
        None => {
            // Check multi-valued components (e.g., regions contains value)
            parsed
                .get_multiple(filter_key)
                .is_some_and(|vals| vals.iter().any(|v| v == filter_value))
        }
    }
}

/// Returns true when a `--filter table=<literal>` filter (or no
/// table filter at all) matches the given table name.
///
/// CLI `--filter table=` accepts literals only — no globs. Globs live
/// in the TOML `[[table_overrides]]` `match.table` grammar instead, to
/// avoid CLI shell-quoting footguns (`--filter table=*_temp` would be
/// shell-globbed before reaching Rocky on most shells).
///
/// When `filter` is `None` or the key isn't `"table"`, every table
/// matches (the connector-level filter has already decided whether
/// this connector is in scope).
pub(crate) fn filter_table_matches(filter: Option<&(String, String)>, table_name: &str) -> bool {
    let Some((key, value)) = filter else {
        return true;
    };
    if key != "table" {
        return true;
    }
    table_name == value
}

/// How many discovered `(connector, table)` pairs each `[[table_overrides]]`
/// rule matches, indexed like `rules`.
///
/// The ONE count `rocky plan` and `rocky run` both report. It applies only
/// the skips the two share before any warehouse query: a connector schema
/// the pattern does not parse, the connector-level `--filter`, and the
/// table-level `--filter table=`. It counts BEFORE `run` excludes tables
/// missing from the source (`plan` never asks the warehouse), and it
/// counts disabled tables too (`enabled = false` is itself a match).
pub(crate) fn count_override_rule_matches(
    rules: &[rocky_core::config::TableOverride],
    connectors: &[rocky_core::source::DiscoveredConnector],
    pattern: &rocky_core::schema::SchemaPattern,
    parsed_filter: Option<&(String, String)>,
) -> Vec<usize> {
    let mut counts = vec![0usize; rules.len()];
    if rules.is_empty() {
        return counts;
    }
    for conn in connectors {
        let Ok(parsed) = pattern.parse(&conn.schema) else {
            continue;
        };
        if let Some((key, value)) = parsed_filter
            && !matches_filter(conn, &parsed, key, value)
        {
            continue;
        }
        for table in &conn.tables {
            if !filter_table_matches(parsed_filter, &table.name) {
                continue;
            }
            for (count, rule) in counts.iter_mut().zip(rules) {
                if rule.match_.matches(&conn.id, &conn.schema, &table.name) {
                    *count += 1;
                }
            }
        }
    }
    counts
}

/// The `--filter` keys a transformation pipeline's model enumeration accepts.
pub(crate) const TRANSFORMATION_FILTER_KEYS: &[&str] = &["table", "model", "catalog", "schema"];

/// Every production target a transformation pipeline's models resolve to,
/// after `--filter`, with the model name that owns each.
///
/// Shared deliberately. `branch promote` derives branch sources from these and
/// `compare` derives shadow targets, and both must agree about which models a
/// `--filter` selects and which the `models` glob reaches. Two enumerations
/// walking the same tree separately is how they stop agreeing — silently, and
/// only for the projects where it matters.
///
/// `compare` excludes ephemeral models because they have no physical target.
/// Promote includes them so its strategy gate can refuse them explicitly.
///
/// `verb` names the caller in the two error messages, so a user sees the
/// command they ran rather than this helper.
pub(crate) fn transformation_prod_targets(
    pipeline: &rocky_core::config::TransformationPipelineConfig,
    config_path: &std::path::Path,
    filter: Option<&str>,
    verb: &str,
    include_ephemeral: bool,
) -> Result<
    Vec<(
        String,
        rocky_ir::TargetRef,
        rocky_core::models::StrategyConfig,
    )>,
> {
    let models_dir = match crate::models_loader::locate_models_dir(&pipeline.models, config_path)? {
        crate::models_loader::ModelsDir::Present(dir) => dir,
        crate::models_loader::ModelsDir::Absent(dir) => anyhow::bail!(
            "models directory '{}' does not exist — transformation-pipeline `{verb}` \
             requires the project's `models` glob to resolve to an on-disk directory",
            dir.display()
        ),
    };

    // Loaded the same way `rocky list models` does — the shared recursive walk
    // (#1328), so a model at any depth under the glob's base is reached — and
    // so this enumeration matches the rest of the transformation surface
    // (run, plan, list).
    let models_glob = crate::models_loader::resolved_models_glob(&pipeline.models, config_path);
    // No project `[freshness]`: this helper resolves target coordinates only,
    // and it holds the pipeline config rather than the whole `RockyConfig`.
    let all_models =
        crate::models_loader::load_project_models_matching(&models_dir, &models_glob, None)?;

    transformation_prod_targets_from_models(&all_models, filter, verb, include_ephemeral)
}

/// Select targets from the same loaded model snapshot that promotion compiles.
pub(crate) fn transformation_prod_targets_from_models(
    all_models: &[rocky_core::models::Model],
    filter: Option<&str>,
    verb: &str,
    include_ephemeral: bool,
) -> Result<
    Vec<(
        String,
        rocky_ir::TargetRef,
        rocky_core::models::StrategyConfig,
    )>,
> {
    let parsed_filter = filter.map(parse_filter).transpose()?;
    if let Some((key, _)) = &parsed_filter
        && !TRANSFORMATION_FILTER_KEYS.contains(&key.as_str())
    {
        anyhow::bail!(
            "transformation-pipeline `{verb}` does not support `--filter {key}=...`. \
             Supported keys: {}.",
            TRANSFORMATION_FILTER_KEYS.join(", ")
        );
    }

    let mut targets = Vec::new();
    for model in all_models {
        if !include_ephemeral
            && matches!(
                model.config.strategy,
                rocky_core::models::StrategyConfig::Ephemeral
            )
        {
            continue;
        }
        if let Some((key, value)) = &parsed_filter {
            let keep = match key.as_str() {
                "table" => model.config.target.table == *value,
                "model" => model.config.name == *value,
                "catalog" => model.config.target.catalog == *value,
                "schema" => model.config.target.schema == *value,
                _ => unreachable!("known-key guard above"),
            };
            if !keep {
                continue;
            }
        }
        targets.push((
            model.config.name.clone(),
            rocky_ir::TargetRef {
                catalog: model.config.target.catalog.clone(),
                schema: model.config.target.schema.clone(),
                table: model.config.target.table.clone(),
            },
            model.config.strategy.clone(),
        ));
    }
    Ok(targets)
}

/// Converts a ParsedSchema into a JSON-compatible components map.
/// Preserves the insertion order from the schema pattern definition.
pub(crate) fn parsed_to_json_map(
    parsed: &rocky_core::schema::ParsedSchema,
) -> IndexMap<String, serde_json::Value> {
    parsed
        .values
        .iter()
        .map(|(k, v)| {
            let json_val = match v {
                rocky_core::schema::SchemaValue::Single(s) => serde_json::Value::String(s.clone()),
                rocky_core::schema::SchemaValue::Multiple(arr) => serde_json::Value::Array(
                    arr.iter()
                        .map(|s| serde_json::Value::String(s.clone()))
                        .collect(),
                ),
            };
            (k.clone(), json_val)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::schema::{ParsedSchema, SchemaValue};
    use rocky_core::source::DiscoveredConnector;

    #[test]
    fn test_parse_filter_valid() {
        let (key, value) = parse_filter("client=acme").unwrap();
        assert_eq!(key, "client");
        assert_eq!(value, "acme");
    }

    #[test]
    fn test_parse_filter_value_with_equals() {
        let (key, value) = parse_filter("key=val=ue").unwrap();
        assert_eq!(key, "key");
        assert_eq!(value, "val=ue");
    }

    #[test]
    fn test_parse_filter_invalid() {
        assert!(parse_filter("noequalssign").is_err());
    }

    #[test]
    fn test_matches_filter_by_id() {
        let conn = DiscoveredConnector {
            id: "conn_123".into(),
            schema: "src__acme__us_west__shopify".into(),
            source_type: "fivetran".into(),
            last_sync_at: None,
            tables: vec![],
            metadata: Default::default(),
            external_object_ids: Vec::new(),
        };
        let parsed = ParsedSchema {
            values: IndexMap::from([("client".into(), SchemaValue::Single("acme".into()))]),
        };
        assert!(matches_filter(&conn, &parsed, "id", "conn_123"));
        assert!(!matches_filter(&conn, &parsed, "id", "other_id"));
    }

    #[test]
    fn test_matches_filter_by_component() {
        let conn = DiscoveredConnector {
            id: "conn_123".into(),
            schema: "src__acme__us_west__shopify".into(),
            source_type: "fivetran".into(),
            last_sync_at: None,
            tables: vec![],
            metadata: Default::default(),
            external_object_ids: Vec::new(),
        };
        let parsed = ParsedSchema {
            values: IndexMap::from([
                ("client".into(), SchemaValue::Single("acme".into())),
                ("source".into(), SchemaValue::Single("shopify".into())),
            ]),
        };
        assert!(matches_filter(&conn, &parsed, "client", "acme"));
        assert!(!matches_filter(&conn, &parsed, "client", "globex"));
        assert!(matches_filter(&conn, &parsed, "source", "shopify"));
    }

    #[test]
    fn test_matches_filter_multi_valued() {
        let conn = DiscoveredConnector {
            id: "conn_123".into(),
            schema: "test".into(),
            source_type: "fivetran".into(),
            last_sync_at: None,
            tables: vec![],
            metadata: Default::default(),
            external_object_ids: Vec::new(),
        };
        let parsed = ParsedSchema {
            values: IndexMap::from([(
                "regions".into(),
                SchemaValue::Multiple(vec!["us_west".into(), "eu_central".into()]),
            )]),
        };
        assert!(matches_filter(&conn, &parsed, "regions", "us_west"));
        assert!(matches_filter(&conn, &parsed, "regions", "eu_central"));
        assert!(!matches_filter(&conn, &parsed, "regions", "ap_south"));
    }

    #[test]
    fn test_matches_filter_missing_key() {
        let conn = DiscoveredConnector {
            id: "conn_123".into(),
            schema: "test".into(),
            source_type: "fivetran".into(),
            last_sync_at: None,
            tables: vec![],
            metadata: Default::default(),
            external_object_ids: Vec::new(),
        };
        let parsed = ParsedSchema {
            values: IndexMap::from([("client".into(), SchemaValue::Single("acme".into()))]),
        };
        assert!(!matches_filter(&conn, &parsed, "nonexistent", "value"));
    }

    #[test]
    fn test_matches_filter_table_passes_at_connector_level() {
        // `table=` is the new reserved key — at the connector level,
        // every connector passes, and the table-level filter
        // (`filter_table_matches`) handles the actual subsetting.
        let conn = DiscoveredConnector {
            id: "conn_123".into(),
            schema: "test".into(),
            source_type: "fivetran".into(),
            last_sync_at: None,
            tables: vec![],
            metadata: Default::default(),
            external_object_ids: Vec::new(),
        };
        let parsed = ParsedSchema {
            values: IndexMap::from([("client".into(), SchemaValue::Single("acme".into()))]),
        };
        assert!(matches_filter(&conn, &parsed, "table", "anything"));
    }

    #[test]
    fn test_filter_table_matches_no_filter_matches_all() {
        assert!(filter_table_matches(None, "users"));
        assert!(filter_table_matches(None, "_diagnostics_x"));
    }

    #[test]
    fn test_filter_table_matches_non_table_key_passes() {
        // Connector-level filters don't subset at the table level.
        let f = ("client".to_string(), "acme".to_string());
        assert!(filter_table_matches(Some(&f), "users"));
    }

    #[test]
    fn test_filter_table_matches_table_literal_subsets() {
        let f = ("table".to_string(), "pii_users".to_string());
        assert!(filter_table_matches(Some(&f), "pii_users"));
        assert!(!filter_table_matches(Some(&f), "orders"));
    }

    #[test]
    fn test_filter_table_matches_no_glob_in_cli() {
        // CLI accepts literals only — globs live in TOML
        // [[table_overrides]]. A `*` in the filter value is treated
        // literally (won't match anything in practice).
        let f = ("table".to_string(), "_diagnostics_*".to_string());
        assert!(filter_table_matches(Some(&f), "_diagnostics_*"));
        assert!(!filter_table_matches(Some(&f), "_diagnostics_x"));
    }

    #[test]
    fn test_parsed_to_json_map_single() {
        let parsed = ParsedSchema {
            values: IndexMap::from([
                ("client".into(), SchemaValue::Single("acme".into())),
                ("source".into(), SchemaValue::Single("shopify".into())),
            ]),
        };
        let map = parsed_to_json_map(&parsed);
        assert_eq!(map["client"], serde_json::Value::String("acme".into()));
        assert_eq!(map["source"], serde_json::Value::String("shopify".into()));
    }

    #[test]
    fn test_parsed_to_json_map_multi() {
        let parsed = ParsedSchema {
            values: IndexMap::from([(
                "regions".into(),
                SchemaValue::Multiple(vec!["us_west".into(), "eu".into()]),
            )]),
        };
        let map = parsed_to_json_map(&parsed);
        let regions = map["regions"].as_array().unwrap();
        assert_eq!(regions.len(), 2);
        assert_eq!(regions[0], "us_west");
        assert_eq!(regions[1], "eu");
    }

    /// End-to-end key agreement for the `rocky cost --by tenant` plumbing:
    /// parse a real `src__{tenant}__{regions...}__{source}` schema with the
    /// canonical pattern, run it through `parsed_to_json_map`, and apply the
    /// *exact* extraction `run.rs` uses to populate `TableTask::tenant`.
    /// This pins the contract that the run-side component map keys the tenant
    /// under the literal `"tenant"` as a `Value::String` — if the schema
    /// parser ever renamed that component, this fails instead of the feature
    /// silently producing an all-`<unattributed>` cost rollup.
    #[test]
    fn parsed_to_json_map_keys_tenant_as_string_for_cost_attribution() {
        use rocky_core::schema::SchemaPattern;

        let pattern = SchemaPattern {
            prefix: "src__".to_string(),
            separator: "__".to_string(),
            components: SchemaPattern::parse_components(&[
                "tenant".to_string(),
                "regions...".to_string(),
                "source".to_string(),
            ])
            .unwrap(),
        };
        let parsed = pattern.parse("src__acme__us_west__shopify").unwrap();
        let components = parsed_to_json_map(&parsed);

        // The exact expression in run.rs's TableTask builder.
        let tenant = components
            .get("tenant")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        assert_eq!(tenant.as_deref(), Some("acme"));

        // A pattern without a `{tenant}` component yields no tenant — the
        // extraction returns None and the cost rollup buckets the model as
        // unattributed.
        let no_tenant_pattern = SchemaPattern {
            prefix: "src__".to_string(),
            separator: "__".to_string(),
            components: SchemaPattern::parse_components(&["source".to_string()]).unwrap(),
        };
        let parsed_no_tenant = no_tenant_pattern.parse("src__shopify").unwrap();
        let components_no_tenant = parsed_to_json_map(&parsed_no_tenant);
        assert!(
            components_no_tenant
                .get("tenant")
                .and_then(|v| v.as_str())
                .is_none()
        );
    }
}
