//! `rocky compact` — generate OPTIMIZE/VACUUM SQL for storage compaction.
//!
//! Also hosts `rocky compact --measure-dedup` — the Layer 0 cross-table
//! dedup-measurement experiment (`run_measure_dedup`). Its decision gate
//! is [`verdict_for_semantic`].
//!
//! ## Plan persistence (`compact apply`)
//!
//! After generating a compaction plan the default path writes it to
//! `.rocky/plans/<plan_id>.json`. `run_compact_apply` reads that file and
//! executes the SQL statements via the warehouse adapter, reporting per-
//! statement results in `CompactApplyOutput`.

use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};

use rocky_core::dedup_analysis::{DedupStats, compute_dedup_stats};
use rocky_core::incremental::{PartitionChecksum, generate_whole_table_checksum_sql};
use rocky_core::traits::{QueryResult, WarehouseAdapter};
use rocky_ir::{CompactPlanIr, TableRef};
use rocky_sql::validation::validate_identifier;

use crate::output::{
    ByteCalibration, CompactApplyOutput, CompactDedupOutput, CompactOutput, CompactTableEntry,
    CompactTotals, DedupPair, DedupSummary, NamedStatement, StatementResult,
    TableDedupContribution, print_json,
};
use crate::plan_store::{PlanKind, read_plan, write_plan_v2};
use crate::registry::{AdapterRegistry, resolve_pipeline};
use crate::scope::{
    managed_catalog_set, resolve_managed_tables, resolve_managed_tables_in_catalog,
};

/// Persist a compact plan as the typed-IR v2 envelope. After C-7 this
/// is the only loadable shape for `Compact` plans — `rocky apply`
/// regenerates SQL at execution time via `sql_gen::compact_from_ir`.
///
/// `ir_payloads` carries one `CompactPlanIr` per logical table in the
/// plan (single-model invocations have len 1; catalog-scope
/// invocations have len == scope.tables.len()). Wrapped in a stable
/// envelope shape so the apply-side reader doesn't have to switch on
/// scope.
fn persist_compact_plan(
    root: &Path,
    output: &CompactOutput,
    ir_payloads: &[CompactPlanIr],
) -> Result<String> {
    let v2_payload = serde_json::json!({
        "model": output.model,
        "catalog": output.catalog,
        "scope": output.scope,
        "dry_run": output.dry_run,
        "target_size_mb": output.target_size_mb,
        "plans": ir_payloads,
    });
    write_plan_v2(root, PlanKind::Compact, &v2_payload)
}

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Execute `rocky compact`.
///
/// After generating the plan, persists it to `.rocky/plans/<plan_id>.json`
/// (relative to the current working directory) so it can be applied later
/// via `rocky compact apply <plan_id>`. The persisted shape is the
/// typed-IR v2 envelope (`CompactPlanIr`); the stdout JSON shape always
/// carries SQL for human + CI consumers.
pub fn run_compact(
    config_path: &Path,
    model: &str,
    target_size: Option<&str>,
    dry_run: bool,
    output_json: bool,
) -> Result<()> {
    let target_mb = target_size
        .map(|s| {
            s.trim_end_matches("MB")
                .trim_end_matches("mb")
                .parse::<u64>()
        })
        .transpose()
        .map_err(|e| anyhow::anyhow!("invalid --target-size: {e}"))?
        .unwrap_or(256);

    // The plan must name a TABLE, fully qualified (#1829). This argument is
    // documented `catalog.schema.table`, but a bare name used to be recorded
    // verbatim, and the apply gate's resolver reads a bare name that matches a
    // model as THAT MODEL — so policy was evaluated for a logical model while
    // the regenerated `OPTIMIZE`/`VACUUM` ran against a physical table of the
    // same name. Two readings of one string, on a destructive operation.
    //
    // Refused rather than guessed. Resolving a bare name to a same-named
    // model's target would be the opposite guess and just as wrong: an
    // operator who meant the physical table would silently compact something
    // else. The message names the model's target when one matches, so the
    // operator can say which they meant.
    require_fully_qualified_compact_target(config_path, model)?;

    // Resolve the configured target dialect (config-only, no credentials) and
    // generate through the gated `compact_from_ir`, so `rocky compact` fails
    // fast off Databricks at plan time instead of printing OPTIMIZE/VACUUM SQL
    // the warehouse rejects at apply time.
    let dialect = crate::commands::plan::resolve_configured_dialect(config_path)?;
    let statements = generate_compact_sql(model, target_mb, dialect.as_ref())?;
    let typed_statements: Vec<NamedStatement> = statements
        .iter()
        .map(|(purpose, sql)| NamedStatement {
            purpose: purpose.clone(),
            sql: Some(sql.clone()),
        })
        .collect();

    // Build output without plan_id first, then hash it.
    let mut output = CompactOutput {
        version: VERSION.to_string(),
        command: "compact".to_string(),
        model: Some(model.to_string()),
        catalog: None,
        scope: None,
        dry_run,
        target_size_mb: target_mb,
        statements: typed_statements,
        tables: None,
        totals: None,
        plan_id: None,
    };

    // Persist the plan (plan_id field is None, so the hash is stable).
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    let ir_payloads = vec![CompactPlanIr::for_table(model, target_mb)];
    match persist_compact_plan(&cwd, &output, &ir_payloads) {
        Ok(id) => {
            tracing::info!(plan_id = %id, "compact plan persisted");
            output.plan_id = Some(id);
        }
        Err(e) => {
            // Plan persistence is best-effort. Log a warning rather than
            // aborting the command — users can still copy-paste the SQL.
            tracing::warn!(error = %e, "failed to persist compact plan; 'apply' will not be available for this run");
        }
    }

    if output_json {
        print_json(&output)?;
    } else {
        println!(
            "Compaction plan for: {model} (target file size: {target_mb}MB){}",
            if dry_run { " [DRY RUN]" } else { "" }
        );
        if let Some(ref id) = output.plan_id {
            println!("Plan ID: {id}");
            println!("Apply with: rocky compact apply {id}");
        }
        println!();

        for (purpose, sql) in &statements {
            println!("-- {purpose}");
            println!("{sql};");
            println!();
        }

        if dry_run {
            println!("(dry run: no statements executed)");
        }
    }

    Ok(())
}

/// Execute `rocky compact --catalog <name>` — generate compaction SQL
/// for every Rocky-managed table in the catalog.
///
/// Resolves the managed-table set via [`resolve_managed_tables_in_catalog`]
/// (config-only — no warehouse round trip), then templates `OPTIMIZE` /
/// `VACUUM` per table via [`generate_compact_sql`], aggregating into a
/// single envelope. Per-table failures aren't a concern here: the SQL
/// generator is pure, so the only failure paths are pre-loop (config
/// load, pipeline resolution, empty catalog) and surface as a hard
/// error rather than a partial run.
///
/// The flat `statements` list and the per-table `tables` map carry the
/// same information in two shapes — consumers that just iterate SQL
/// keep working; consumers that want per-table attribution read `tables`.
pub async fn run_compact_catalog(
    config_path: &Path,
    catalog: &str,
    target_size: Option<&str>,
    dry_run: bool,
    output_json: bool,
) -> Result<()> {
    let target_mb = target_size
        .map(|s| {
            s.trim_end_matches("MB")
                .trim_end_matches("mb")
                .parse::<u64>()
        })
        .transpose()
        .map_err(|e| anyhow!("invalid --target-size: {e}"))?
        .unwrap_or(256);

    let scope = resolve_managed_tables_in_catalog(config_path, catalog).await?;

    // Resolve the configured target dialect once for the whole catalog so the
    // gated generator fails fast off Databricks before templating any SQL.
    let dialect = crate::commands::plan::resolve_configured_dialect(config_path)?;

    let mut flat_statements: Vec<NamedStatement> = Vec::new();
    let mut per_table: std::collections::BTreeMap<String, CompactTableEntry> =
        std::collections::BTreeMap::new();
    let mut ir_payloads: Vec<CompactPlanIr> = Vec::with_capacity(scope.tables.len());

    for fqn in &scope.tables {
        let stmts = generate_compact_sql(fqn, target_mb, dialect.as_ref())?;
        let typed: Vec<NamedStatement> = stmts
            .into_iter()
            .map(|(purpose, sql)| NamedStatement {
                purpose,
                sql: Some(sql),
            })
            .collect();
        flat_statements.extend(typed.iter().cloned());
        per_table.insert(fqn.clone(), CompactTableEntry { statements: typed });
        ir_payloads.push(CompactPlanIr::for_table(fqn, target_mb));
    }

    let totals = CompactTotals {
        table_count: scope.tables.len(),
        statement_count: flat_statements.len(),
    };

    let mut output = CompactOutput {
        version: VERSION.to_string(),
        command: "compact".to_string(),
        model: None,
        catalog: Some(scope.catalog.clone()),
        scope: Some("catalog".to_string()),
        dry_run,
        target_size_mb: target_mb,
        statements: flat_statements,
        tables: Some(per_table),
        totals: Some(totals),
        plan_id: None,
    };

    // Persist the plan (plan_id is None so the hash is stable).
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    match persist_compact_plan(&cwd, &output, &ir_payloads) {
        Ok(id) => {
            tracing::info!(
                plan_id = %id,
                catalog = %scope.catalog,
                "compact catalog plan persisted"
            );
            output.plan_id = Some(id);
        }
        Err(e) => {
            tracing::warn!(error = %e, "failed to persist compact catalog plan");
        }
    }

    if output_json {
        print_json(&output)?;
    } else {
        println!(
            "Compaction plan for catalog '{}' ({} tables, target {}MB){}",
            scope.catalog,
            scope.tables.len(),
            target_mb,
            if dry_run { " [DRY RUN]" } else { "" }
        );
        if let Some(ref id) = output.plan_id {
            println!("Plan ID: {id}");
            println!("Apply with: rocky compact apply {id}");
        }
        println!();

        // Re-borrow tables for display; the output moved into `output`.
        if let Some(ref per_table) = output.tables {
            for (fqn, entry) in per_table {
                println!("-- {fqn}");
                for s in &entry.statements {
                    println!("-- {}", s.purpose);
                    if let Some(ref sql) = s.sql {
                        println!("{sql};");
                    }
                }
                println!();
            }
        }

        if dry_run {
            println!("(dry run: no statements executed)");
        }
    }

    Ok(())
}

/// Default columns excluded from the "semantic" dedup hash.
///
/// These are the per-row columns Rocky's replication pipeline stamps
/// onto target rows, plus the Fivetran-sourced columns commonly present
/// in Rocky-managed tables. Users can override via `--exclude-columns`.
///
/// **Note:** This list is Fivetran-biased by default because Fivetran is
/// the most common source adapter in practice, but the set is likely to
/// be revisited as other adapters (Airbyte, Meltano, custom) become
/// first-class. Centralizing the defaults here means any future sweep
/// touches exactly one constant.
fn default_metadata_columns() -> Vec<String> {
    let mut cols: Vec<String> = rocky_core::config::WATERMARK_COLUMNS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    cols.insert(0, "_loaded_by".into());
    cols
}

/// Execute `rocky compact --measure-dedup` — the Layer 0 cross-table
/// dedup-measurement experiment.
///
/// Hashes every user table in the warehouse twice (raw = `HASH(*)`,
/// semantic = `HASH(...non-metadata columns...)`) and reports a
/// partition-level **lower bound** on cross-table byte dedup, plus a
/// decision-gate verdict from [`verdict_for_semantic`].
///
/// ## Scope (Layer 0 Step 4)
///
/// Deliberate simplifications, to keep this shippable as an experiment:
///
/// - **First pipeline only.** Multi-pipeline projects haven't existed in
///   practice yet; `resolve_pipeline(..., None)` errors cleanly if
///   multiple are defined and prompts the user to narrow. (Decision
///   4(c) from the plan review.)
/// - **`--calibrate-bytes` is row-level.** When passed, samples up to
///   3 tables from the top dedup pairs, pulls their first 10k rows via
///   `SELECT *`, hashes each row with blake3, and cross-compares to
///   produce a byte-level dedup percentage alongside the partition-level
///   one. Not a random sample — uses the warehouse's natural row order.
/// - **No UNION ALL batching.** Each table gets two unbatched queries
///   (raw + semantic). Fine for projects under ~100 tables; batching
///   via the `rocky-databricks::batch` UNION ALL pattern is a follow-up
///   if larger projects need it.
/// - **Whole-table partition key only.** Time-interval partitioning
///   per model sidecar is a Step 4.1 improvement; the plan's L0-D7
///   fallback (`__whole_table__`) handles all tables uniformly for v1.
///
/// ## Alignment with improvement plans
///
/// This handler is trait-object-only — it talks to the warehouse through
/// `WarehouseAdapter` (from `rocky-core::traits`), never through
/// warehouse-specific crates. That's the contract Plan 01 wants `run.rs`
/// to reach and Plan 08 will enforce with a CI lint. Adding this module
/// shouldn't generate any new debt for either plan.
pub async fn run_measure_dedup(
    config_path: &Path,
    exclude_columns: Option<Vec<String>>,
    calibrate_bytes: bool,
    all_tables: bool,
    output_json: bool,
) -> Result<()> {
    let output =
        compute_measure_dedup(config_path, exclude_columns, calibrate_bytes, all_tables).await?;
    if output_json {
        print_json(&output)?;
    } else {
        render_measure_dedup_human(&output);
    }
    Ok(())
}

/// Build the [`CompactDedupOutput`] for `rocky compact --measure-dedup`
/// without rendering it.
///
/// Extracted from [`run_measure_dedup`] so the integration tests can
/// assert on the structured result directly instead of capturing stdout.
/// Visibility is `pub(crate)` because the test in this module's
/// `tests` submodule is the only intended caller — the binary always
/// goes through `run_measure_dedup`.
pub(crate) async fn compute_measure_dedup(
    config_path: &Path,
    exclude_columns: Option<Vec<String>>,
    calibrate_bytes: bool,
    all_tables: bool,
) -> Result<CompactDedupOutput> {
    let started_at = Utc::now();
    let start = Instant::now();

    // 1. Load config and build the adapter registry.
    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).context(format!(
        "failed to load config from {}",
        config_path.display()
    ))?;
    let registry = AdapterRegistry::from_config(&rocky_cfg)?;

    // 2. Resolve the pipeline (single or first).
    let (pipeline_name, pipeline) = resolve_pipeline(&rocky_cfg, None)
        .context("failed to resolve pipeline for dedup measurement")?;
    let project = pipeline_name.to_string();

    // 3. Get the warehouse adapter — trait object, no warehouse-specific import.
    let adapter_name = pipeline.target_adapter();
    let adapter = registry.warehouse_adapter(adapter_name)?;

    // 4. Engine identifier — carries into the output so published
    //    results document which warehouse produced them.
    let engine = registry
        .adapter_config(adapter_name)
        .map(|c| c.adapter_type.clone())
        .unwrap_or_else(|| "unknown".to_string());

    let excluded_columns: Vec<String> = exclude_columns.unwrap_or_else(default_metadata_columns);

    tracing::info!(
        pipeline = %project,
        engine = %engine,
        excluded_columns = ?excluded_columns,
        "rocky compact --measure-dedup: starting Layer 0 dedup measurement"
    );

    // 5. Enumerate tables to measure, scoping to managed tables unless
    //    --all-tables was passed.
    //
    //    Order matters: resolve managed tables *first* so we can scope
    //    the `information_schema.tables` query to the specific catalogs
    //    Rocky manages. On Unity Catalog there is no workspace-wide
    //    `information_schema` — every `FROM information_schema.tables`
    //    needs a catalog prefix (`<cat>.information_schema.tables`).
    //    Fanning out per catalog is the only form that works across
    //    Databricks, Snowflake, and DuckDB.
    let managed = if all_tables {
        None
    } else {
        match resolve_managed_tables(&rocky_cfg, pipeline_name, pipeline, &registry, config_path)
            .await
        {
            Ok(Some(managed_set)) => Some(managed_set),
            Ok(None) => {
                tracing::warn!(
                    "could not resolve managed tables for this pipeline type; \
                     falling back to all warehouse tables"
                );
                None
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "failed to resolve managed tables; falling back to all warehouse tables"
                );
                None
            }
        }
    };

    let catalog_scope = managed.as_ref().map(managed_catalog_set);
    let all_warehouse_tables = enumerate_tables(adapter.as_ref(), catalog_scope.as_deref()).await?;

    let (tables, scope) = match managed.as_ref() {
        Some(managed_set) => {
            let filtered: Vec<TableRef> = all_warehouse_tables
                .iter()
                .filter(|t| {
                    t.validated_full_name()
                        .map(|name| managed_set.contains(&name.to_lowercase()))
                        .unwrap_or(false)
                })
                .cloned()
                .collect();
            tracing::info!(
                managed_tables = managed_set.len(),
                warehouse_tables = all_warehouse_tables.len(),
                matched = filtered.len(),
                "scoped to Rocky-managed tables"
            );
            if filtered.is_empty() && !managed_set.is_empty() && !all_warehouse_tables.is_empty() {
                let managed_sample: Vec<&String> = managed_set.iter().take(5).collect();
                let warehouse_sample: Vec<String> = all_warehouse_tables
                    .iter()
                    .take(5)
                    .filter_map(|t| t.validated_full_name().ok().map(|s| s.to_lowercase()))
                    .collect();
                tracing::warn!(
                    ?managed_sample,
                    ?warehouse_sample,
                    "managed ∩ warehouse is empty — naming mismatch between \
                     pipeline-resolved target names and warehouse table names"
                );
            }
            (filtered, "managed".to_string())
        }
        None => (all_warehouse_tables, "all".to_string()),
    };

    let tables_scanned = tables.len();

    if tables_scanned == 0 {
        bail!(
            "no user tables found in the warehouse — the dedup measurement \
             needs at least one table. Materialize the pipeline first \
             (`rocky run`) and retry."
        );
    }

    tracing::info!(tables = tables_scanned, "hashing raw + semantic partitions");

    // 6. Hash each table twice (raw = HASH(*), semantic = HASH(filtered)).
    let mut raw_per_table: Vec<(String, Vec<PartitionChecksum>)> =
        Vec::with_capacity(tables_scanned);
    let mut semantic_per_table: Vec<(String, Vec<PartitionChecksum>)> =
        Vec::with_capacity(tables_scanned);

    // Counters for the graceful-degradation summary emitted after the
    // sweep. `describe_table` and `hash_table` failures on individual
    // tables are treated as skippable — a measurement sweep over
    // thousands of warehouse tables must not abort on one bad row.
    let mut describe_failures: usize = 0;
    let mut hash_failures: usize = 0;

    for table in &tables {
        let table_ref_str = table
            .validated_full_name()
            .map_err(|e| {
                anyhow!(
                    "rocky compact --measure-dedup could not validate table reference {table} \
                     before hashing; verify the warehouse returned catalog, schema, and table names \
                     that are valid SQL identifiers: {e}"
                )
            })?;

        // One describe_table call per table, reused for both hash
        // passes. This also sidesteps `HASH(*)` — which isn't portable
        // (DuckDB's `hash()` is variadic but the `*` doesn't expand
        // inside function arguments) — by always passing explicit
        // column lists.
        let column_info = match adapter.describe_table(table).await {
            Ok(info) => info,
            Err(e) => {
                tracing::warn!(
                    table = %table_ref_str,
                    error = %e,
                    "describe_table failed — skipping"
                );
                describe_failures += 1;
                continue;
            }
        };

        let all_columns: Vec<String> = column_info.iter().map(|c| c.name.clone()).collect();
        let semantic_columns: Vec<String> = column_info
            .iter()
            .filter(|c| {
                !excluded_columns
                    .iter()
                    .any(|ex| ex.eq_ignore_ascii_case(&c.name))
            })
            .map(|c| c.name.clone())
            .collect();

        // Raw hash over every column (including metadata).
        let raw = if all_columns.is_empty() {
            tracing::warn!(
                table = %table_ref_str,
                "describe_table returned no columns; skipping raw hash for this table"
            );
            Vec::new()
        } else {
            match hash_table(adapter.as_ref(), table, &all_columns).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(
                        table = %table_ref_str,
                        error = %e,
                        "raw hash failed — skipping table"
                    );
                    hash_failures += 1;
                    continue;
                }
            }
        };
        raw_per_table.push((table_ref_str.clone(), raw));

        // Semantic hash over columns minus the metadata filter.
        let semantic = if semantic_columns.is_empty() {
            tracing::warn!(
                table = %table_ref_str,
                "all columns excluded by semantic filter; skipping semantic hash for this table"
            );
            Vec::new()
        } else {
            match hash_table(adapter.as_ref(), table, &semantic_columns).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(
                        table = %table_ref_str,
                        error = %e,
                        "semantic hash failed — skipping table"
                    );
                    hash_failures += 1;
                    // Roll back the raw push we just made so the two
                    // per_table vecs stay aligned for downstream stats.
                    raw_per_table.pop();
                    continue;
                }
            }
        };
        semantic_per_table.push((table_ref_str, semantic));
    }

    if describe_failures > 0 || hash_failures > 0 {
        tracing::warn!(
            describe_failures,
            hash_failures,
            total_matched = tables.len(),
            hashed = semantic_per_table.len(),
            "some tables were skipped during hashing; dedup numbers reflect only the hashed set"
        );
    }

    // 7. Compute cross-table dedup stats for both passes.
    let raw_stats = compute_dedup_stats(&raw_per_table);
    let semantic_stats = compute_dedup_stats(&semantic_per_table);
    let partitions_scanned = raw_stats.total_partitions;

    // 8. Byte-level calibration via blake3 row hashing (when requested).
    let calibration = if calibrate_bytes {
        Some(calibrate_byte_dedup(adapter.as_ref(), &semantic_stats, &semantic_per_table).await?)
    } else {
        None
    };

    // 9. Convert to the CLI output type.
    let output = build_compact_dedup_output(
        engine,
        project,
        scope,
        tables_scanned,
        partitions_scanned,
        &raw_stats,
        &semantic_stats,
        excluded_columns,
        calibration,
        started_at,
        start.elapsed().as_millis() as u64,
    );

    Ok(output)
}

/// Enumerate non-system tables visible to the warehouse adapter via
/// `information_schema.tables`.
///
/// When `catalogs` is `Some(list)`, issues one catalog-prefixed query
/// per catalog (`FROM <cat>.information_schema.tables`) and merges the
/// results. This is required on Unity Catalog (Databricks) which has
/// no workspace-wide `information_schema`, and also on Snowflake
/// where the session's current database bounds the unqualified form.
///
/// When `catalogs` is `None`, issues a single unqualified query. This
/// works on DuckDB (single-DB scope) and is the fall-through used when
/// no managed-table resolution is available (e.g. `--all-tables`).
///
/// System schemas (`information_schema`, `pg_catalog`, `system`) are
/// filtered so the measurement doesn't include the warehouse's own
/// metadata tables.
async fn enumerate_tables(
    adapter: &dyn WarehouseAdapter,
    catalogs: Option<&[String]>,
) -> Result<Vec<TableRef>> {
    const SYSTEM_SCHEMAS: &[&str] = &["information_schema", "pg_catalog", "system"];

    let mut tables: Vec<TableRef> = Vec::new();
    match catalogs {
        Some(catalog_list) => {
            let mut skipped: Vec<(String, String)> = Vec::new();
            for catalog in catalog_list {
                rocky_sql::validation::validate_identifier(catalog).map_err(|e| {
                    anyhow!(
                        "rocky compact --measure-dedup could not enumerate managed catalog \
                         {catalog:?} because it is not a valid SQL identifier; verify the Rocky \
                         target catalog template resolves to a plain catalog name: {e}"
                    )
                })?;
                let sql = format!(
                    "SELECT table_catalog, table_schema, table_name \
                     FROM {catalog}.information_schema.tables \
                     WHERE table_type NOT IN ('VIEW', 'MATERIALIZED_VIEW', 'MATERIALIZED VIEW')"
                );
                match adapter.execute_query(&sql).await {
                    Ok(result) => {
                        collect_table_rows(&result.rows, SYSTEM_SCHEMAS, &mut tables)?;
                    }
                    Err(e) => {
                        // Catalog may not exist yet (auto-created on first
                        // write) or the session may lack USE CATALOG. A
                        // measurement tool should degrade gracefully and
                        // surface the skipped catalogs in a single summary
                        // rather than aborting.
                        tracing::warn!(
                            catalog = %catalog,
                            error = %e,
                            "skipping catalog — enumeration failed (catalog missing or not accessible)"
                        );
                        skipped.push((catalog.clone(), e.to_string()));
                    }
                }
            }
            if !skipped.is_empty() {
                tracing::warn!(
                    skipped_catalogs = skipped.len(),
                    total_catalogs = catalog_list.len(),
                    "some catalogs were skipped during enumeration; dedup numbers \
                     below reflect only the catalogs that were readable"
                );
            }
        }
        None => {
            let sql = "SELECT table_catalog, table_schema, table_name \
                       FROM information_schema.tables \
                       WHERE table_type NOT IN ('VIEW', 'MATERIALIZED_VIEW', 'MATERIALIZED VIEW')";
            let result = adapter
                .execute_query(sql)
                .await
                .map_err(|e| {
                    anyhow!(
                        "rocky compact --measure-dedup failed while enumerating user tables from \
                         information_schema; verify the warehouse exposes information_schema.tables \
                         and the configured credential can list tables in the active catalog/schema: {e}"
                    )
                })?;
            collect_table_rows(&result.rows, SYSTEM_SCHEMAS, &mut tables)?;
        }
    }
    Ok(tables)
}

/// Parse `SELECT table_catalog, table_schema, table_name` rows into
/// [`TableRef`]s, dropping any that fall inside a system schema.
fn collect_table_rows(
    rows: &[Vec<serde_json::Value>],
    system_schemas: &[&str],
    tables: &mut Vec<TableRef>,
) -> Result<()> {
    for row in rows {
        let catalog = row
            .first()
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let schema = row
            .get(1)
            .and_then(|v| v.as_str())
            .context("enumerate_tables: row missing table_schema column")?
            .to_string();
        if system_schemas
            .iter()
            .any(|s| schema.eq_ignore_ascii_case(s))
        {
            continue;
        }
        let name = row
            .get(2)
            .and_then(|v| v.as_str())
            .context("enumerate_tables: row missing table_name column")?
            .to_string();
        tables.push(TableRef {
            catalog,
            schema,
            table: name,
        });
    }
    Ok(())
}

/// Execute one whole-table checksum SQL against the warehouse and parse
/// the result into a [`PartitionChecksum`] list.
///
/// Empty `value_columns` → `HASH(*)`.
async fn hash_table(
    adapter: &dyn WarehouseAdapter,
    table: &TableRef,
    value_columns: &[String],
) -> Result<Vec<PartitionChecksum>> {
    // Dialect-formatted, not `validated_full_name()` — this string is
    // interpolated into the checksum query below, and that helper emits bare
    // identifiers regardless of dialect (#1396), so on Snowflake a lower or
    // mixed-case table was checksummed under the upper-cased name. The
    // dialect's own `format_table_ref` validates each component too, so the
    // identifier check this error message describes is preserved.
    let table_ref_str = adapter
        .dialect()
        .format_table_ref(&table.catalog, &table.schema, &table.table)
        .map_err(|e| {
            anyhow!(
                "rocky compact --measure-dedup could not validate table reference {table} before \
                 building the checksum query; verify the warehouse returned catalog, schema, and \
                 table names that are valid SQL identifiers: {e}"
            )
        })?;
    // These are the names as the warehouse stores them, so quote them exactly.
    let value_columns: Vec<String> = value_columns
        .iter()
        .map(|name| {
            if rocky_sql::validation::validate_identifier(name).is_ok() {
                adapter.dialect().quote_identifier(name)
            } else {
                name.clone()
            }
        })
        .collect();
    let sql = generate_whole_table_checksum_sql(&table_ref_str, &value_columns);
    let result = adapter.execute_query(&sql).await.map_err(|e| {
        anyhow!(
            "rocky compact --measure-dedup failed while running the checksum query for \
                 {table_ref_str}; verify the table exists, the credential has SELECT access, and \
                 the selected columns can be hashed by this warehouse adapter: {e}"
        )
    })?;
    parse_checksum_rows(&result)
        .with_context(|| format!("parsing checksum rows for {table_ref_str}"))
}

/// Parse a `QueryResult` from the whole-table checksum SQL into a
/// `Vec<PartitionChecksum>`.
///
/// The query shape is `(partition_key, checksum, row_count)`. `checksum`
/// may arrive as a signed BIGINT (Databricks), unsigned UBIGINT
/// (DuckDB), or a string-encoded number (some REST drivers serialize
/// BIGINT as string to preserve precision) — all three paths land in
/// the `u64` field via wrapping conversion.
fn parse_checksum_rows(result: &QueryResult) -> Result<Vec<PartitionChecksum>> {
    let now = Utc::now();
    let mut checksums = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let partition_key = row
            .first()
            .and_then(|v| v.as_str())
            .unwrap_or("__whole_table__")
            .to_string();
        // Empty tables: the HASH aggregate returns NULL (Databricks) or
        // the query returns zero rows (DuckDB). Either way there's no
        // content to dedupe — skip silently instead of failing the sweep.
        let checksum_cell = row.get(1);
        if checksum_cell
            .map(serde_json::Value::is_null)
            .unwrap_or(true)
        {
            continue;
        }
        let checksum = json_number_to_u64(checksum_cell)
            .context("checksum column is missing or not a number")?;
        let row_count = json_number_to_u64(row.get(2))
            .context("row_count column is missing or not a number")?;
        checksums.push(PartitionChecksum {
            partition_key,
            checksum,
            row_count,
            computed_at: now,
        });
    }
    Ok(checksums)
}

/// Accept signed-integer, unsigned-integer, and string-encoded integer
/// JSON values, truncating wider-than-u64 values to their low 64 bits.
///
/// - Databricks `SUM(HASH(...))` returns `BIGINT` (signed 64-bit) —
///   arrives as `serde_json::Number` i64, `as i64 as u64` handles it.
/// - DuckDB `SUM(hash(...))` returns `INT128` because `hash()` is
///   `UBIGINT` and `SUM` widens — the duckdb driver serializes this as
///   a decimal string (e.g. `"41828572338317399049"`). Parsing it as
///   `i128` and truncating to `u64` gives us a consistent low-64-bit
///   fingerprint. Consistent truncation means two tables with
///   identical content still dedup-match.
/// - Some warehouse REST drivers serialize BIGINT as string to
///   preserve precision — same string path handles them.
fn json_number_to_u64(v: Option<&serde_json::Value>) -> Option<u64> {
    match v? {
        serde_json::Value::Number(n) => n.as_u64().or_else(|| n.as_i64().map(|x| x as u64)),
        serde_json::Value::String(s) => {
            if let Ok(i) = s.parse::<i128>() {
                Some(i as u64)
            } else if let Ok(u) = s.parse::<u128>() {
                Some(u as u64)
            } else {
                None
            }
        }
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_compact_dedup_output(
    engine: String,
    project: String,
    scope: String,
    tables_scanned: usize,
    partitions_scanned: usize,
    raw_stats: &DedupStats,
    semantic_stats: &DedupStats,
    excluded_columns: Vec<String>,
    calibration: Option<ByteCalibration>,
    measured_at: DateTime<Utc>,
    duration_ms: u64,
) -> CompactDedupOutput {
    // The CLI-facing "top pairs" and "per table" views are built from
    // the *semantic* stats — that's the pitch number. Raw stats flow
    // into the summary block only.
    let top_dedup_pairs = semantic_stats
        .top_dedup_pairs
        .iter()
        .map(|p| DedupPair {
            table_a: p.table_a.clone(),
            table_b: p.table_b.clone(),
            shared_partitions: p.shared_partitions,
            shared_rows: p.shared_rows,
        })
        .collect();

    let per_table = semantic_stats
        .per_table
        .iter()
        .map(|t| TableDedupContribution {
            table: t.table.clone(),
            partitions: t.partitions,
            partitions_shared_with_others: t.partitions_shared_with_others,
            contribution_pct: t.contribution_pct,
        })
        .collect();

    CompactDedupOutput {
        version: VERSION.to_string(),
        command: "compact_dedup".to_string(),
        engine,
        project,
        scope,
        tables_scanned,
        partitions_scanned,
        raw: stats_to_summary(raw_stats),
        semantic: stats_to_summary(semantic_stats),
        excluded_columns,
        top_dedup_pairs,
        per_table,
        calibration,
        measured_at,
        duration_ms,
    }
}

fn stats_to_summary(stats: &DedupStats) -> DedupSummary {
    DedupSummary {
        total_rows: stats.total_rows,
        unique_partitions: stats.unique_partitions,
        duplicate_partitions: stats.duplicate_partitions,
        dedup_ratio: stats.dedup_ratio,
        estimated_savings_pct: stats.estimated_savings_pct,
    }
}

fn render_measure_dedup_human(output: &CompactDedupOutput) {
    println!(
        "Scanning Rocky project '{}' (engine: {}, scope: {})... {} tables, {} partitions",
        output.project,
        output.engine,
        output.scope,
        output.tables_scanned,
        output.partitions_scanned
    );
    println!();
    println!(
        "Cross-table dedup analysis (engine-scoped: {}, scope: {}, granularity: partition)",
        output.engine, output.scope
    );
    println!();
    println!("  Raw dedup (all columns):");
    print_summary(&output.raw, "    ");
    println!();
    println!(
        "  Semantic dedup (excluding {}):",
        if output.excluded_columns.is_empty() {
            "<none>".to_string()
        } else {
            output.excluded_columns.join(", ")
        }
    );
    print_summary(&output.semantic, "    ");
    println!();

    if !output.top_dedup_pairs.is_empty() {
        println!("Top dedup opportunities (semantic):");
        for pair in &output.top_dedup_pairs {
            println!(
                "  {} ↔ {}  {} partitions shared, {} rows",
                pair.table_a, pair.table_b, pair.shared_partitions, pair.shared_rows
            );
        }
        println!();
    }

    if let Some(cal) = &output.calibration {
        println!(
            "Byte-level calibration (blake3, {} tables sampled):",
            cal.tables_sampled.len()
        );
        for t in &cal.tables_sampled {
            println!("  - {t}");
        }
        println!(
            "  Partition dedup (sample): {:>6.1}%",
            cal.partition_dedup_pct
        );
        println!("  Byte dedup (blake3):      {:>6.1}%", cal.byte_dedup_pct);
        println!(
            "  Lower-bound multiplier:   {:>6.2}x",
            cal.lower_bound_multiplier
        );
        println!();
    } else {
        println!("Interpretation: Partition-level measurement is a LOWER bound on byte-level");
        println!("dedup. Two partitions that share 99% of their row groups but differ on one");
        println!("row will appear fully distinct here. To get a byte-level calibration on a");
        println!("sample, re-run with --calibrate-bytes.");
        println!();
    }

    let (verdict, message) = verdict_for_semantic(output.semantic.dedup_ratio);
    println!("Decision gate:");
    println!(
        "  Semantic partition dedup {:.1}% → {}",
        output.semantic.dedup_ratio * 100.0,
        verdict
    );
    println!("  {message}");
    println!();
    println!("No data was modified.");
}

fn print_summary(summary: &DedupSummary, indent: &str) {
    println!("{indent}Total rows:           {:>10}", summary.total_rows);
    println!(
        "{indent}Unique partitions:    {:>10}",
        summary.unique_partitions
    );
    println!(
        "{indent}Duplicate partitions: {:>10}",
        summary.duplicate_partitions
    );
    println!(
        "{indent}Dedup ratio:          {:>9.1}%",
        summary.dedup_ratio * 100.0
    );
    println!(
        "{indent}Est. savings (rows):  {:>9.1}%",
        summary.estimated_savings_pct
    );
}

/// Decision-gate thresholds: above 30% semantic partition dedup is GREEN,
/// 10% to 30% is YELLOW, below 10% is INCONCLUSIVE.
///
/// The partition-level number is a **lower bound** on byte-level dedup,
/// so a low result isn't a kill shot on its own — it triggers the
/// calibration recommendation rather than a RED verdict.
fn verdict_for_semantic(semantic_ratio: f64) -> (&'static str, &'static str) {
    let pct = semantic_ratio * 100.0;
    if pct > 30.0 {
        (
            "GREEN",
            "Vision is real (lower bound above threshold); proceed to Layer 1.",
        )
    } else if pct >= 10.0 {
        (
            "YELLOW",
            "Genuinely uncertain. Write Layer 1 but reframe pitch around \
             branch-as-pointer; do not lead with cross-table dedup.",
        )
    } else {
        (
            "INCONCLUSIVE",
            "Low partition-level result; re-run with --calibrate-bytes for a \
             byte-level sample before killing the vision.",
        )
    }
}

/// Default number of rows sampled per table during `--calibrate-bytes`.
///
/// 10 000 rows is enough to give a statistically meaningful signal
/// without pulling excessive data over the wire. The warehouse's natural
/// row ordering is used (no `ORDER BY`), which is fine for same-engine
/// calibration: if the first N rows of two identical tables don't match,
/// the tables aren't duplicates at the row level either.
const CALIBRATE_SAMPLE_ROWS: usize = 10_000;

/// Maximum number of tables to sample during `--calibrate-bytes`.
///
/// Preferentially picks tables that appear in the top dedup pairs (the
/// ones with the highest partition-level sharing signal) so the
/// calibration measures where the action is.
const CALIBRATE_MAX_TABLES: usize = 3;

/// Produce a blake3 hash for a single row (a slice of JSON cells).
///
/// Deterministic within the same engine: cells are serialized by
/// `serde_json::to_string`, which is stable for the value types
/// warehouses return (numbers, strings, nulls, booleans). Cross-engine
/// comparisons are not meaningful because different drivers may
/// serialize the same SQL value differently — but that's already true
/// for the partition-level `HASH()`, and the `engine` field in the
/// output scopes every result.
fn hash_row_blake3(row: &[serde_json::Value]) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new();
    for (i, cell) in row.iter().enumerate() {
        if i > 0 {
            // Field separator so adjacent null + string can't collide
            // with a single string that happens to contain "null".
            hasher.update(b"\x1f");
        }
        // Compact JSON serialization — deterministic for the primitive
        // types warehouses return.
        let bytes = serde_json::to_string(cell).unwrap_or_default();
        hasher.update(bytes.as_bytes());
    }
    hasher.finalize()
}

/// Run byte-level blake3 calibration on a sampled subset of tables.
///
/// Picks up to [`CALIBRATE_MAX_TABLES`] tables from the top dedup pairs
/// (highest sharing signal), pulls their first [`CALIBRATE_SAMPLE_ROWS`]
/// rows via `SELECT *`, hashes each row with blake3, and cross-compares
/// hashes to compute byte-level dedup on the sample.
///
/// Returns a [`ByteCalibration`] comparing the byte-level result against
/// the partition-level result on the same subset, producing a
/// `lower_bound_multiplier` that tells the user how tight the cheap
/// partition-level measurement really is.
async fn calibrate_byte_dedup(
    adapter: &dyn WarehouseAdapter,
    semantic_stats: &DedupStats,
    semantic_per_table: &[(String, Vec<PartitionChecksum>)],
) -> Result<ByteCalibration> {
    // 1. Pick sample tables — prefer those in the top dedup pairs.
    let sample_tables = pick_sample_tables(semantic_stats, CALIBRATE_MAX_TABLES);

    if sample_tables.len() < 2 {
        // With fewer than 2 tables we can't do cross-table comparison.
        // Return a degenerate calibration block.
        tracing::warn!(
            "fewer than 2 tables eligible for byte-level calibration; \
             returning zero-dedup calibration"
        );
        return Ok(ByteCalibration {
            tables_sampled: sample_tables,
            partition_dedup_pct: 0.0,
            byte_dedup_pct: 0.0,
            lower_bound_multiplier: 1.0,
        });
    }

    // Validate sample-table FQNs before interpolating into SELECT.
    // The names trace back to rocky.toml pipeline config — untrusted
    // from the engine's perspective. See `engine/CLAUDE.md`.
    for table_name in &sample_tables {
        for part in table_name.split('.') {
            validate_identifier(part).with_context(|| {
                format!("calibrate-bytes: invalid table identifier '{table_name}'")
            })?;
        }
    }

    tracing::info!(
        tables = ?sample_tables,
        sample_rows = CALIBRATE_SAMPLE_ROWS,
        "calibrate-bytes: pulling rows and hashing with blake3"
    );

    // 2. Pull rows and hash each with blake3.
    //    Key: blake3 hash -> list of table names that contain that row.
    let mut hash_index: HashMap<blake3::Hash, Vec<String>> = HashMap::new();
    let mut total_rows: u64 = 0;

    for table_name in &sample_tables {
        let sql = format!("SELECT * FROM {table_name} LIMIT {CALIBRATE_SAMPLE_ROWS}");
        let result = adapter.execute_query(&sql).await.map_err(|e| {
            anyhow!(
                "rocky compact --measure-dedup --calibrate-bytes failed while sampling rows \
                     from {table_name}; verify the table exists, the credential has SELECT access, \
                     and the adapter can read rows from that table: {e}"
            )
        })?;

        for row in &result.rows {
            total_rows += 1;
            let hash = hash_row_blake3(row);
            hash_index.entry(hash).or_default().push(table_name.clone());
        }
    }

    // 3. Count byte-level duplicates: rows whose hash appears in 2+
    //    distinct tables.
    let mut duplicate_rows: u64 = 0;
    for holders in hash_index.values() {
        if holders.len() > 1 {
            // Deduplicate to distinct tables — the same row might
            // appear multiple times within one table.
            let mut distinct_tables: Vec<&str> = holders.iter().map(String::as_str).collect();
            distinct_tables.sort_unstable();
            distinct_tables.dedup();
            if distinct_tables.len() > 1 {
                // All copies beyond the canonical one are duplicates.
                let extra = holders.len() as u64 - 1;
                duplicate_rows += extra;
            }
        }
    }

    let byte_dedup_pct = if total_rows == 0 {
        0.0
    } else {
        (duplicate_rows as f64 / total_rows as f64) * 100.0
    };

    // 4. Recompute partition-level dedup on just the sampled tables so
    //    the two percentages are directly comparable.
    let sampled_subset: Vec<(String, Vec<PartitionChecksum>)> = semantic_per_table
        .iter()
        .filter(|(name, _)| sample_tables.contains(name))
        .cloned()
        .collect();
    let subset_stats = compute_dedup_stats(&sampled_subset);
    let partition_dedup_pct = subset_stats.dedup_ratio * 100.0;

    // 5. Multiplier: how much the byte-level measurement amplifies over
    //    the partition-level one. Guard against division by zero.
    let lower_bound_multiplier = if partition_dedup_pct > 0.0 {
        byte_dedup_pct / partition_dedup_pct
    } else {
        1.0
    };

    Ok(ByteCalibration {
        tables_sampled: sample_tables,
        partition_dedup_pct,
        byte_dedup_pct,
        lower_bound_multiplier,
    })
}

/// Pick up to `max` tables for byte-level calibration, preferring
/// tables that appear in the top dedup pairs (they have the highest
/// signal for cross-table duplication).
fn pick_sample_tables(stats: &DedupStats, max: usize) -> Vec<String> {
    let mut tables = Vec::with_capacity(max);
    // First pass: collect from top dedup pairs.
    for pair in &stats.top_dedup_pairs {
        if tables.len() >= max {
            break;
        }
        if !tables.contains(&pair.table_a) {
            tables.push(pair.table_a.clone());
        }
        if tables.len() < max && !tables.contains(&pair.table_b) {
            tables.push(pair.table_b.clone());
        }
    }
    // Second pass: fill from per_table (already sorted by contribution).
    if tables.len() < max {
        for t in &stats.per_table {
            if tables.len() >= max {
                break;
            }
            if !tables.contains(&t.table) {
                tables.push(t.table.clone());
            }
        }
    }
    tables.sort();
    tables
}

/// Generates OPTIMIZE and VACUUM SQL for a given model via the gated
/// `sql_gen::compact_from_ir` chokepoint.
///
/// For Delta Lake (Databricks):
/// - `OPTIMIZE` compacts small files into larger ones
/// - `VACUUM` removes old data files no longer referenced
///
/// `dialect` is the configured target dialect: `compact_from_ir` refuses
/// to emit `OPTIMIZE`/`VACUUM` for any dialect that doesn't advertise
/// `supports_delta_maintenance()`, so this returns a clear
/// known-limitation error off Databricks instead of templating Delta-only
/// SQL the warehouse rejects.
///
/// Every dot-separated segment of `model` is validated as a SQL
/// identifier (inside `compact_from_ir`) — the model name reaches us from
/// CLI args and config files (via `--catalog` scope resolution), both of
/// which are untrusted from the engine's perspective. See the validation
/// rules in `engine/CLAUDE.md`.
/// Refuse a compact target that is not a three-part `catalog.schema.table`.
///
/// See the call site for why this is a refusal and not a resolution. The model
/// lookup exists ONLY to make the message actionable — it never rewrites the
/// target — and a project whose models cannot be loaded still gets the plain
/// refusal rather than an error about model loading.
fn require_fully_qualified_compact_target(config_path: &Path, target: &str) -> Result<()> {
    if crate::commands::apply::is_three_part_fqn(target) {
        return Ok(());
    }
    let hint = rocky_core::config::load_rocky_config(config_path)
        .ok()
        .and_then(|cfg| crate::commands::apply::model_target_fqns(&cfg, config_path).ok())
        .and_then(|by_name| by_name.get(target).cloned());
    let Some(fqn) = hint else {
        anyhow::bail!(
            "refusing to plan a compaction of '{target}': `rocky compact` takes a fully \
             qualified table (catalog.schema.table). A bare name cannot say whether it means \
             a physical table or a model, and this plan regenerates OPTIMIZE/VACUUM against \
             whatever it names"
        );
    };
    anyhow::bail!(
        "refusing to plan a compaction of '{target}': `rocky compact` takes a fully qualified \
         table (catalog.schema.table), and '{target}' is also the name of a model. If you mean \
         that model's table, run `rocky compact {fqn}`; if you mean a physical table called \
         '{target}', name it in full"
    )
}

fn generate_compact_sql(
    model: &str,
    target_size_mb: u64,
    dialect: &dyn rocky_core::traits::SqlDialect,
) -> Result<Vec<(String, String)>> {
    let ir = CompactPlanIr::for_table(model, target_size_mb);
    rocky_core::sql_gen::compact_from_ir(&ir, dialect)
        .with_context(|| format!("failed to generate compaction SQL for '{model}'"))
}

/// Regenerate `Vec<NamedStatement>` from a v2 (typed-IR) persisted compact
/// plan payload.
///
/// The v2 envelope shape is `{ model?, catalog?, scope?, dry_run,
/// target_size_mb, plans: [CompactPlanIr, ...] }`. For each entry in
/// `plans` we call `sql_gen::compact_from_ir` to materialize the same
/// `(purpose, sql)` pairs that the v1 writer persisted directly; the
/// flat concatenation matches the v1 `statements` field shape
/// byte-for-byte for the today's-emission inputs covered by the C-2
/// equivalence tests.
///
/// `dialect` is the configured target dialect (resolved from the
/// `rocky.toml` at apply time). `compact_from_ir` refuses to regenerate
/// OPTIMIZE/VACUUM SQL for any dialect that doesn't advertise
/// `supports_delta_maintenance()`, so applying a compact plan against a
/// non-Databricks adapter fails fast with a clear known-limitation error.
#[cfg(test)]
fn regenerate_v2_compact_statements(
    plan_id: &str,
    payload: &serde_json::Value,
    dialect: &dyn rocky_core::traits::SqlDialect,
) -> Result<Vec<NamedStatement>> {
    let ir_plans = extract_compact_ir_plans(plan_id, payload)?;
    compact_statements_from_ir(plan_id, &ir_plans, dialect)
}

/// Deserialize the per-table `CompactPlanIr` list from a v2 compact plan
/// payload's `plans` field. Split out from [`regenerate_v2_compact_statements`]
/// so the policy gate can build its touched-target set from the SAME typed IR
/// that regenerates the SQL, deserialized once.
fn extract_compact_ir_plans(
    plan_id: &str,
    payload: &serde_json::Value,
) -> Result<Vec<CompactPlanIr>> {
    let plans_value = payload.get("plans").ok_or_else(|| {
        anyhow::anyhow!(
            "compact plan '{}' (v2) is missing the `plans` field; expected an envelope of \
             {{ model?, catalog?, scope?, dry_run, target_size_mb, plans: [CompactPlanIr, ...] }}",
            plan_id,
        )
    })?;
    serde_json::from_value(plans_value.clone()).with_context(|| {
        format!("compact plan '{plan_id}' (v2) `plans` field failed to deserialize as Vec<CompactPlanIr>")
    })
}

/// Regenerate the flat `(purpose, sql)` statement list from an already-parsed
/// `CompactPlanIr` list. `compact_from_ir` refuses any dialect that doesn't
/// advertise Delta maintenance, so a non-Databricks target fails fast here.
fn compact_statements_from_ir(
    plan_id: &str,
    ir_plans: &[CompactPlanIr],
    dialect: &dyn rocky_core::traits::SqlDialect,
) -> Result<Vec<NamedStatement>> {
    let mut statements = Vec::new();
    for ir in ir_plans {
        let pairs = rocky_core::sql_gen::compact_from_ir(ir, dialect).with_context(|| {
            format!(
                "compact plan '{plan_id}' (v2): failed to regenerate SQL for target \
                     '{target}'",
                target = ir.target_table,
            )
        })?;
        for (purpose, sql) in pairs {
            statements.push(NamedStatement {
                purpose,
                sql: Some(sql),
            });
        }
    }
    Ok(statements)
}

/// Execute `rocky compact apply <plan_id>`.
///
/// Reads the persisted plan from `.rocky/plans/<plan_id>.json`, validates
/// that it is a compact plan, then executes each statement via the warehouse
/// adapter. Per-statement results are collected in `CompactApplyOutput`.
///
/// On the first statement failure execution continues to collect results for
/// remaining statements, but they are marked `success: false` with
/// `duration_ms: 0` and a note that they were skipped. This mirrors the
/// behaviour of `branch promote` and keeps the output useful for debugging.
///
/// DuckDB does not support `OPTIMIZE` or `VACUUM` — it will return a parse
/// error from the adapter. That error surfaces cleanly through
/// `StatementResult.error` and `success: false`; no special-casing is needed.
pub async fn run_compact_apply(
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<()> {
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    run_compact_apply_alias_in(
        &cwd,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
        output_json,
    )
    .await
}

/// The alias route's raw-payload product gate — one function shared by the
/// production entrypoint and the injectable test sink, so the shipped path
/// and the tested path cannot drift.
fn refuse_product_bound_compact_alias(root: &Path, plan_id: &str) -> Result<()> {
    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read compact plan '{plan_id}'"))?;
    crate::commands::apply::refuse_product_bound_alias_apply(&plan, plan_id, "rocky compact apply")
}

/// The `rocky compact apply` ALIAS route with an explicit `root`.
///
/// Unlike the generic `rocky apply <plan-id>` dispatch (which crosses the
/// product-identity seam in `run_apply_in` before delegating to
/// [`run_compact_apply_in`]), this route enters the compact path directly —
/// so it first reads the RAW persisted payload and refuses any plan carrying
/// `product_id` / `spec_digest`, in any shape, before the typed
/// `CompactPlanIr` deserialize and before any gate or warehouse work.
/// Product-bound plans go through canonical `rocky apply`.
pub(crate) async fn run_compact_apply_alias_in(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<()> {
    refuse_product_bound_compact_alias(root, plan_id)?;
    run_compact_apply_in(
        root,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
        output_json,
    )
    .await
}

/// Read + validate the compact plan, gate it under the agent-policy plane, and
/// regenerate the OPTIMIZE/VACUUM statements — everything up to (but not
/// including) warehouse execution.
///
/// A single fingerprinted `rocky.toml` snapshot (#1120) backs the policy gate,
/// the dialect resolution, and the returned `RockyConfig` the caller builds its
/// adapter from — so a config swap timed between the gate and execution cannot
/// redirect what runs. The gate refuses (Deny / unreviewed RequireReview)
/// BEFORE any statement is generated or any adapter is constructed.
async fn prepare_compact_apply(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
) -> Result<(rocky_core::config::RockyConfig, Vec<NamedStatement>)> {
    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read compact plan '{plan_id}'"))?;

    if plan.kind != PlanKind::Compact {
        bail!(
            "plan '{}' is a {} plan, not a compact plan. \
             Use `rocky {} apply {}` instead.",
            plan_id,
            plan.kind,
            plan.kind,
            plan_id
        );
    }

    // Phase C — "SQL as `.o` files" — v2 plans carry a `CompactPlanIr`
    // envelope. The v1 inline-SQL envelope was retired in C-7; a v1-shaped
    // payload cannot be applied, so reject it before the gate rather than
    // deserializing a shape that no longer exists.
    match plan.format_version {
        1 => bail!(
            "compact plan '{}' is in format v1, which is no longer supported \
             (this plan was written by Rocky < engine-v1.35.0). \
             Re-run `rocky compact` to write a fresh v2 plan. \
             See https://rocky-data.dev/advanced/upgrade-notes/#plan-store-v1-to-v2-engine-v1370 \
             for the migration guide.",
            plan_id,
        ),
        2 => {}
        other => bail!(
            "compact plan '{}' has unknown format_version {}. \
             This binary supports v2 (typed CompactPlanIr) persisted plans; \
             the file is from a newer engine — upgrade and re-apply.",
            plan_id,
            other
        ),
    }

    // THE single fingerprinted config snapshot for this apply (#1120): the
    // policy gate, the touched-target resolution, the dialect, and the adapter
    // the caller builds all read THIS instance.
    let loaded =
        rocky_core::config::load_rocky_config_fingerprinted(config_path).with_context(|| {
            format!(
                "refusing to apply compact plan '{plan_id}': failed to load config from {}",
                config_path.display()
            )
        })?;

    // Deserialize the typed IR once — it drives BOTH the policy touched set and
    // the SQL regeneration below.
    let ir_plans = extract_compact_ir_plans(plan_id, &plan.payload)?;

    // Gate under `PolicyCapability::Apply`, keyed on the touched targets
    // (physical FQN → logical model name best-effort). Refuses before any SQL
    // is generated or any warehouse statement runs.
    let touched = crate::commands::apply::resolve_touched_apply_targets(
        &loaded.config,
        config_path,
        ir_plans.iter().map(|ir| ir.target_table.clone()),
    )?;
    crate::commands::apply::gate_maintenance_apply(
        root,
        &plan,
        plan_id,
        &loaded.config,
        config_path,
        state_path,
        runtime_principal,
        actor,
        &touched,
    )
    .await?;

    // Resolve the dialect from the SAME snapshot (no reload) so SQL
    // regeneration is gated on the real warehouse: a non-Databricks adapter
    // fails fast with the known-limitation error.
    let dialect = crate::commands::plan::resolve_dialect_from_config(&loaded.config)?;
    let statements = compact_statements_from_ir(plan_id, &ir_plans, dialect.as_ref())?;

    Ok((loaded.config, statements))
}

/// Inner implementation of `rocky compact apply` that takes an explicit `root`
/// for the plans directory. Extracted so tests can pass a temp dir without
/// touching the process-global current working directory.
pub(crate) async fn run_compact_apply_in(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<()> {
    let (rocky_cfg, statements) = prepare_compact_apply(
        root,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
    )
    .await?;

    // Build the warehouse adapter from the SAME snapshot the gate cleared, then
    // execute. Only reached once the policy gate has passed.
    let registry = AdapterRegistry::from_config(&rocky_cfg)?;
    let (_pipeline_name, pipeline) = crate::registry::resolve_pipeline(&rocky_cfg, None)
        .context("failed to resolve pipeline for compact apply")?;
    let adapter = registry.warehouse_adapter(pipeline.target_adapter())?;

    execute_compact_apply(adapter.as_ref(), plan_id, &statements, output_json).await
}

/// Execute the regenerated compact statements against `adapter` and emit the
/// `CompactApplyOutput` envelope. Separated from the gate + adapter
/// construction so tests can drive the executed-statement path with an
/// injected recording adapter (see [`run_compact_apply_in_with`]).
async fn execute_compact_apply(
    adapter: &dyn WarehouseAdapter,
    plan_id: &str,
    statements: &[NamedStatement],
    output_json: bool,
) -> Result<()> {
    let executed_at = Utc::now();
    let mut results: Vec<StatementResult> = Vec::with_capacity(statements.len());
    let mut overall_success = true;

    for stmt in statements {
        // After the v2 dispatch above, `sql` is always populated:
        // `compact_from_ir` returns `Some(sql)` for every statement.
        // A `None` here means a malformed plan file — surface a clear
        // error rather than executing an empty statement.
        let sql = match stmt.sql.as_deref() {
            Some(sql) => sql,
            None => bail!(
                "compact plan '{}' carries a statement without inline SQL \
                 (purpose: '{}'). This is a malformed plan file — re-run \
                 `rocky compact` to write a fresh plan.",
                plan_id,
                stmt.purpose,
            ),
        };

        if !overall_success {
            // Skip remaining statements after the first failure — record
            // them as skipped so the output is complete.
            results.push(StatementResult {
                purpose: stmt.purpose.clone(),
                sql: sql.to_string(),
                success: false,
                duration_ms: 0,
                error: Some("skipped: a prior statement failed".to_string()),
            });
            continue;
        }

        let start = Instant::now();
        let outcome = adapter.execute_statement(sql).await;
        let duration_ms = start.elapsed().as_millis() as u64;

        match outcome {
            Ok(()) => {
                tracing::info!(purpose = %stmt.purpose, duration_ms, "compact apply: statement succeeded");
                results.push(StatementResult {
                    purpose: stmt.purpose.clone(),
                    sql: sql.to_string(),
                    success: true,
                    duration_ms,
                    error: None,
                });
            }
            Err(e) => {
                tracing::warn!(
                    purpose = %stmt.purpose,
                    duration_ms,
                    error = %e,
                    "compact apply: statement failed"
                );
                results.push(StatementResult {
                    purpose: stmt.purpose.clone(),
                    sql: sql.to_string(),
                    success: false,
                    duration_ms,
                    error: Some(format!("{e}")),
                });
                overall_success = false;
            }
        }
    }

    let output = CompactApplyOutput {
        version: VERSION.to_string(),
        command: "compact apply".to_string(),
        plan_id: plan_id.to_string(),
        executed_at,
        statements: results,
        success: overall_success,
    };

    if output_json {
        print_json(&output)?;
    } else {
        println!("Compact apply — plan: {plan_id}");
        println!("Executed at: {executed_at}");
        println!();
        for r in &output.statements {
            let status = if r.success { "OK" } else { "FAIL" };
            print!("[{status}] {} ({}ms)", r.purpose, r.duration_ms);
            if let Some(ref err) = r.error {
                print!(" — {err}");
            }
            println!();
        }
        println!();
        if overall_success {
            println!("All statements succeeded.");
        } else {
            println!("One or more statements failed.");
        }
    }

    Ok(())
}

/// [`run_compact_apply_in`] with an injected warehouse adapter — runs the SAME
/// policy gate + SQL regeneration, then executes against `adapter` instead of
/// building the real one. Tests use this to prove a policy DENY refuses BEFORE
/// any `execute_statement` reaches the adapter (zero recorded statements),
/// while an allowed apply reaches it.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_compact_apply_in_with(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
    adapter: &dyn WarehouseAdapter,
) -> Result<()> {
    let (_rocky_cfg, statements) = prepare_compact_apply(
        root,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
    )
    .await?;
    execute_compact_apply(adapter, plan_id, &statements, output_json).await
}

/// [`run_compact_apply_alias_in`] with an injected warehouse adapter — the
/// SAME alias-route product-binding refusal (the shared
/// [`refuse_product_bound_compact_alias`]), then the injectable sink. Tests
/// use this to prove a product-bound payload refuses on the alias route
/// BEFORE any `execute_statement` reaches the adapter (zero recorded
/// statements).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_compact_apply_alias_in_with(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
    adapter: &dyn WarehouseAdapter,
) -> Result<()> {
    refuse_product_bound_compact_alias(root, plan_id)?;
    run_compact_apply_in_with(
        root,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
        output_json,
        adapter,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Policy-gate parity coverage for `compact apply` (PR-1). Proves the sink
    /// gates under `PolicyCapability::Apply` on BOTH routes — the injectable
    /// `run_compact_apply_in_with` sink (with a counting adapter, so a DENY is
    /// observably zero-execution) and the generic `apply <compact-plan>` route
    /// through `run_apply_in` (the documented-bug regression at apply.rs).
    mod policy_gate {
        use super::*;
        use crate::plan_store::write_plan_v2;
        use rocky_core::config::PolicyPrincipal;
        use rocky_core::traits::{AdapterResult, QueryResult, SqlDialect, WarehouseAdapter};
        use std::sync::Mutex;

        /// A warehouse adapter that records every statement it is asked to
        /// execute (and always succeeds). `dialect` / `execute_query` are never
        /// reached on the compact-apply path, so they panic if called.
        struct CountingAdapter {
            executed: Mutex<Vec<String>>,
        }
        impl CountingAdapter {
            fn new() -> Self {
                Self {
                    executed: Mutex::new(Vec::new()),
                }
            }
            fn count(&self) -> usize {
                self.executed.lock().unwrap().len()
            }
        }
        #[async_trait::async_trait]
        impl WarehouseAdapter for CountingAdapter {
            fn dialect(&self) -> &dyn SqlDialect {
                unimplemented!("compact apply execute path never calls dialect()")
            }
            async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
                self.executed.lock().unwrap().push(sql.to_string());
                Ok(())
            }
            async fn execute_query(&self, _sql: &str) -> AdapterResult<QueryResult> {
                unimplemented!("compact apply execute path never calls execute_query()")
            }
            async fn describe_table(
                &self,
                _table: &rocky_ir::TableRef,
            ) -> AdapterResult<Vec<rocky_ir::ColumnInfo>> {
                unimplemented!("compact apply execute path never calls describe_table()")
            }
        }

        /// A Databricks-typed config (so the Delta-maintenance SQL regenerates)
        /// with the given `[policy]` rules spliced in. No credentials are used:
        /// the injectable sink never builds the real adapter, and the gate/
        /// dialect only read the parsed config.
        /// A project with one model whose NAME and whose TARGET TABLE differ,
        /// which is the fixture #1829 asks for: it is the only shape where
        /// reading a bare string as a model and reading it as a table give
        /// different answers.
        fn write_project_with_a_differently_targeted_model(dir: &Path) -> std::path::PathBuf {
            let models = dir.join("models");
            std::fs::create_dir_all(&models).unwrap();
            std::fs::write(models.join("orders.sql"), "SELECT 1 AS id\n").unwrap();
            std::fs::write(
                models.join("orders.toml"),
                "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"wh\"\nschema = \"marts\"\ntable = \"orders_v2\"\n",
            )
            .unwrap();
            write_config(dir, "")
        }

        /// #1829(1). `rocky compact orders` used to record `target_table =
        /// "orders"` verbatim. Apply then regenerated `OPTIMIZE orders` — a
        /// PHYSICAL table — while `resolve_touched_apply_targets` read the
        /// same bare string as the LOGICAL model `orders` and keyed policy on
        /// its attributes. Two readings of one string, on a destructive
        /// operation.
        ///
        /// Refused, not resolved. Rewriting `orders` to the model's
        /// `wh.marts.orders_v2` would be the opposite guess and just as wrong
        /// for an operator who meant a physical table called `orders`. The
        /// message names the model's table so they can say which they meant.
        #[test]
        fn compact_refuses_a_bare_target_and_names_the_models_own_table() {
            let dir = tempfile::tempdir().unwrap();
            let config = write_project_with_a_differently_targeted_model(dir.path());

            let err = super::require_fully_qualified_compact_target(&config, "orders")
                .expect_err("a bare target that is also a model name must refuse");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("wh.marts.orders_v2"),
                "the refusal must name the model's actual table: {msg}"
            );
            assert!(
                msg.contains("also the name of a model"),
                "and say why it cannot choose: {msg}"
            );
        }

        /// The same refusal with no model in sight: still refused, because a
        /// bare name cannot say what it means whether or not a model happens
        /// to share it. Without this, "refuse only on collision" would look
        /// like a fix while leaving `OPTIMIZE orders` resolving through the
        /// warehouse's search path.
        #[test]
        fn compact_refuses_a_bare_target_with_no_model_of_that_name() {
            let dir = tempfile::tempdir().unwrap();
            let config = write_project_with_a_differently_targeted_model(dir.path());

            let err = super::require_fully_qualified_compact_target(&config, "events")
                .expect_err("a bare target must refuse even with no same-named model");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("fully") && msg.contains("catalog.schema.table"),
                "the refusal says what to pass instead: {msg}"
            );
            assert!(
                !msg.contains("also the name of a model"),
                "and does not claim a collision that is not there: {msg}"
            );
        }

        /// The control. A fully qualified target is what this command is
        /// documented to take, and it must still pass — including one whose
        /// leaf is a model name, which is the case a name-based refusal would
        /// have broken.
        #[test]
        fn compact_accepts_a_fully_qualified_target() {
            let dir = tempfile::tempdir().unwrap();
            let config = write_project_with_a_differently_targeted_model(dir.path());

            super::require_fully_qualified_compact_target(&config, "wh.marts.orders_v2")
                .expect("the model's own table, named in full");
            super::require_fully_qualified_compact_target(&config, "wh.raw.orders")
                .expect("a physical table whose leaf matches a model name");
        }

        fn write_config(dir: &Path, policy_rules: &str) -> std::path::PathBuf {
            let toml = format!(
                r#"
[adapter]
type = "databricks"
host = "https://example.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc"
token = "pat-xxx"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target.governance]
auto_create_schemas = true

[policy]
version = 1
default_agent_effect = "require_review"
{policy_rules}
"#
            );
            let path = dir.join("rocky.toml");
            std::fs::write(&path, toml).unwrap();
            path
        }

        const DENY_AGENT_APPLY: &str = r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#;

        /// Write a v2 compact plan for a single concrete target, returning its
        /// plan id. `write_plan_v2` stamps the kind default (`human`) — the
        /// benign stored stamp the enforcement path deliberately ignores.
        fn write_compact_plan(root: &Path, target: &str) -> String {
            let payload = serde_json::json!({
                "model": target,
                "catalog": null,
                "scope": null,
                "dry_run": false,
                "target_size_mb": 256,
                "plans": [CompactPlanIr::for_table(target, 256)],
            });
            write_plan_v2(root, PlanKind::Compact, &payload).unwrap()
        }

        /// Freshly create (and drop) the state store so the gate's ledger
        /// snapshot is readable-and-empty, matching the gc gate-test setup.
        fn fresh_state(dir: &Path) -> std::path::PathBuf {
            let state_path = dir.join("state.redb");
            drop(rocky_core::state::StateStore::open(&state_path).unwrap());
            state_path
        }

        /// Direct-alias sink route: an agent applying a compact plan under
        /// `deny agent apply` is REFUSED, and ZERO statements reach the adapter.
        #[tokio::test]
        async fn compact_apply_sink_denies_agent_and_executes_nothing() {
            let dir = tempfile::tempdir().unwrap();
            let config = write_config(dir.path(), DENY_AGENT_APPLY);
            let state = fresh_state(dir.path());
            let plan_id = write_compact_plan(dir.path(), "orders");
            let adapter = CountingAdapter::new();

            let err = run_compact_apply_in_with(
                dir.path(),
                &config,
                &plan_id,
                &state,
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter,
            )
            .await
            .expect_err("agent apply must be denied by policy");
            assert!(
                err.to_string().contains("policy DENIES"),
                "expected a policy-deny error, got: {err}"
            );
            assert_eq!(
                adapter.count(),
                0,
                "a denied compact apply must not reach execute_statement"
            );
        }

        /// A human applying the SAME plan under the SAME policy is allowed
        /// (humans are ungated), and the statements DO reach the adapter.
        #[tokio::test]
        async fn compact_apply_sink_allows_human_and_executes() {
            let dir = tempfile::tempdir().unwrap();
            let config = write_config(dir.path(), DENY_AGENT_APPLY);
            let state = fresh_state(dir.path());
            let plan_id = write_compact_plan(dir.path(), "orders");
            let adapter = CountingAdapter::new();

            run_compact_apply_in_with(
                dir.path(),
                &config,
                &plan_id,
                &state,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter,
            )
            .await
            .expect("a human compact apply must be allowed");
            assert!(
                adapter.count() > 0,
                "an allowed compact apply must execute its statements"
            );
        }

        /// FF-WP1 fix round (finding 1) — the ALIAS route refuses a correctly
        /// rehashed compact plan whose raw payload carries the product pair,
        /// BEFORE the typed deserialize, the policy gate, or any warehouse
        /// statement (zero recorded statements), directing the caller to
        /// canonical `rocky apply`. The control half runs the IDENTICAL
        /// payload minus the product keys through the same sink and proves it
        /// executes — so the refusal is the product gate, nothing else.
        #[tokio::test]
        async fn compact_alias_refuses_product_bound_plan_before_any_execution() {
            let dir = tempfile::tempdir().unwrap();
            // Permissive posture: a human apply under this config EXECUTES,
            // so a zero-statement refusal cannot be a policy artifact.
            let config = write_config(dir.path(), "");
            let state = fresh_state(dir.path());

            // Hand-authored-but-rehashed payload: a valid v2 compact envelope
            // PLUS the product pair (a shape the fulfillment chain never
            // writes for compact plans). `write_plan_v2` hashes this exact
            // payload, so integrity passes and any refusal is the gate's.
            let bound_payload = serde_json::json!({
                "model": "orders",
                "catalog": null,
                "scope": null,
                "dry_run": false,
                "target_size_mb": 256,
                "plans": [CompactPlanIr::for_table("orders", 256)],
                "product_id": "product:revenue_daily",
                "spec_digest": "sha256:abc",
            });
            let bound_id = write_plan_v2(dir.path(), PlanKind::Compact, &bound_payload).unwrap();

            let adapter = CountingAdapter::new();
            let err = run_compact_apply_alias_in_with(
                dir.path(),
                &config,
                &bound_id,
                &state,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter,
            )
            .await
            .expect_err("a product-bound plan must refuse on the alias route");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("product-identity")
                    && msg.contains("rocky compact apply")
                    && msg.contains("rocky apply")
                    && msg.contains("--expect-spec-digest"),
                "the refusal names the alias and directs to canonical apply: {msg}"
            );
            assert_eq!(
                adapter.count(),
                0,
                "a refused product-bound compact apply must not reach execute_statement"
            );

            // A LONE product key (a malformed half-binding) refuses on the
            // alias route too — presence, not well-formedness, is the trigger.
            let half_payload = serde_json::json!({
                "model": "orders",
                "catalog": null,
                "scope": null,
                "dry_run": false,
                "target_size_mb": 256,
                "plans": [CompactPlanIr::for_table("orders", 256)],
                "spec_digest": "sha256:abc",
            });
            let half_id = write_plan_v2(dir.path(), PlanKind::Compact, &half_payload).unwrap();
            let err = run_compact_apply_alias_in_with(
                dir.path(),
                &config,
                &half_id,
                &state,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter,
            )
            .await
            .expect_err("a half-bound plan must refuse on the alias route");
            assert!(
                format!("{err:#}").contains("product-identity"),
                "got: {err:#}"
            );
            assert_eq!(adapter.count(), 0);

            // Control: the identical payload WITHOUT product keys executes
            // through the same sink — the refusal above is the product gate.
            let clean_id = write_compact_plan(dir.path(), "orders");
            run_compact_apply_alias_in_with(
                dir.path(),
                &config,
                &clean_id,
                &state,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter,
            )
            .await
            .expect("an unbound compact plan still applies through the alias");
            assert!(
                adapter.count() > 0,
                "the control apply must actually execute statements"
            );
        }

        /// Enforcement uses the runtime principal + plan kind, never the stored
        /// stamp: a plan stamped `human` (a downgrade) is STILL denied when an
        /// agent applies it.
        #[tokio::test]
        async fn compact_apply_ignores_downgraded_stored_stamp() {
            let dir = tempfile::tempdir().unwrap();
            let config = write_config(dir.path(), DENY_AGENT_APPLY);
            let state = fresh_state(dir.path());
            // Stored stamp says human — but the agent runtime is what's enforced.
            let plan_id = write_compact_plan(dir.path(), "orders");
            let adapter = CountingAdapter::new();

            let err = run_compact_apply_in_with(
                dir.path(),
                &config,
                &plan_id,
                &state,
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter,
            )
            .await
            .expect_err("a human-stamped plan applied by an agent must still be denied");
            assert!(err.to_string().contains("policy DENIES"), "got: {err}");
            assert_eq!(adapter.count(), 0);
        }

        /// Generic route (`rocky apply <compact-plan>` → `run_apply_in`): the
        /// documented-bug regression. The gate refuses BEFORE the real adapter
        /// is built, so no credentials are needed to observe the deny.
        #[tokio::test]
        async fn compact_apply_generic_route_denies_agent() {
            let dir = tempfile::tempdir().unwrap();
            let config = write_config(dir.path(), DENY_AGENT_APPLY);
            let state = fresh_state(dir.path());
            let plan_id = write_compact_plan(dir.path(), "orders");

            let err = crate::commands::apply::run_apply_in(
                dir.path(),
                &config,
                &plan_id,
                &state,
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                None,
                true,
            )
            .await
            .expect_err("agent apply via the generic route must be denied");
            assert!(err.to_string().contains("policy DENIES"), "got: {err}");
        }

        /// End-to-end: a `require_review` verdict on a compact apply is REFUSED
        /// without a marker and PROCEEDS once the real `rocky review --approve`
        /// path (`compute_review`) has written the sign-off — proving the verdict
        /// is actually clearable. Regression for the review-allowlist omission
        /// that stranded compact plans in RequireReview forever. Drives the
        /// actual review-compute function, not a hand-written marker file.
        #[tokio::test]
        async fn compact_apply_require_review_cleared_by_real_review_approve() {
            let dir = tempfile::tempdir().unwrap();
            // `default_agent_effect = require_review`, no explicit rule → an
            // agent apply resolves to RequireReview (a human stays Allow).
            let config = write_config(dir.path(), "");
            let state = fresh_state(dir.path());
            let plan_id = write_compact_plan(dir.path(), "orders");

            // Without the marker: refused, nothing executed.
            let adapter = CountingAdapter::new();
            let err = run_compact_apply_in_with(
                dir.path(),
                &config,
                &plan_id,
                &state,
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter,
            )
            .await
            .expect_err("agent apply must require review without a marker");
            assert!(
                err.to_string().contains("requires human review"),
                "got: {err}"
            );
            assert_eq!(adapter.count(), 0);

            // Drive the REAL `rocky review --approve` path (fails on a head that
            // omits Compact from the reviewable allowlist).
            crate::commands::review::compute_review_with_state_path(
                dir.path(),
                &config,
                Some(&state),
                &plan_id,
                "HEAD",
                crate::commands::review::test_approval(),
            )
            .await
            .expect("`rocky review --approve` must accept a compact plan");

            // With the marker the apply proceeds and executes its statements.
            let adapter2 = CountingAdapter::new();
            run_compact_apply_in_with(
                dir.path(),
                &config,
                &plan_id,
                &state,
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                &adapter2,
            )
            .await
            .expect("agent apply must proceed once the review marker is written");
            assert!(
                adapter2.count() > 0,
                "a reviewed compact apply must execute its statements"
            );
        }
    }

    #[test]
    fn test_generate_compact_sql() {
        let d = rocky_databricks::dialect::DatabricksSqlDialect;
        let stmts = generate_compact_sql("catalog.schema.orders", 256, &d).unwrap();
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].1.contains("OPTIMIZE"));
        assert!(stmts[0].1.contains("catalog.schema.orders"));
        assert!(stmts[1].1.contains("VACUUM"));
        assert!(stmts[1].1.contains("168 HOURS"));
    }

    #[test]
    fn test_generate_compact_sql_custom_size() {
        let d = rocky_databricks::dialect::DatabricksSqlDialect;
        let stmts = generate_compact_sql("my_table", 512, &d).unwrap();
        assert!(stmts[0].1.contains("512MB"));
    }

    #[test]
    fn test_generate_compact_sql_rejects_injection() {
        let d = &rocky_databricks::dialect::DatabricksSqlDialect;
        assert!(generate_compact_sql("orders; DROP TABLE admin; --", 256, d).is_err());
        assert!(generate_compact_sql("catalog.schema; DROP TABLE x", 256, d).is_err());
        assert!(generate_compact_sql("'; DROP TABLE users; --", 256, d).is_err());
        assert!(generate_compact_sql("", 256, d).is_err());
        assert!(generate_compact_sql("catalog..table", 256, d).is_err());
    }

    /// Cluster 3 C — C-2 equivalence proof.
    ///
    /// The CLI's inline `generate_compact_sql` and the typed-IR-driven
    /// `rocky_core::sql_gen::compact_from_ir` must emit byte-identical
    /// `(purpose, sql)` pairs for every input the current emission path
    /// uses today (single-model and per-table-in-catalog). If this test
    /// fails, the v2 persisted plan format would silently regenerate
    /// different SQL at apply time — see the audit memo for Phase C.
    ///
    /// `dialect` is plumbed through `compact_from_ir` for forward
    /// compatibility but is unused by today's emission path (which
    /// matches the inline CLI behavior). The Databricks dialect is used
    /// here because it is the dialect compact targets (Delta Lake
    /// `OPTIMIZE` / `VACUUM`).
    mod compact_from_ir_equivalence {
        use super::*;
        use rocky_core::sql_gen::compact_from_ir;
        use rocky_databricks::dialect::DatabricksSqlDialect;
        use rocky_ir::CompactPlanIr;

        fn assert_equivalent(model: &str, target_mb: u64) {
            let dialect = DatabricksSqlDialect;
            let inline = generate_compact_sql(model, target_mb, &dialect)
                .expect("inline generation must succeed for a valid identifier");
            let ir_pairs = compact_from_ir(&CompactPlanIr::for_table(model, target_mb), &dialect)
                .expect("ir generation must succeed for a valid identifier");
            assert_eq!(
                inline, ir_pairs,
                "compact_from_ir must produce byte-identical SQL to the inline path \
                 for model={model} target_mb={target_mb}",
            );
        }

        /// `generate_compact_sql` routes through the gated `compact_from_ir`,
        /// so a non-Databricks dialect must yield the known-limitation error
        /// rather than templating `OPTIMIZE`/`VACUUM`.
        #[test]
        fn non_databricks_dialect_is_refused() {
            let dialect = rocky_snowflake::dialect::SnowflakeSqlDialect;
            let err = generate_compact_sql("catalog.schema.orders", 256, &dialect)
                .expect_err("Snowflake must be refused for compaction");
            // The limitation lives in the error chain (the helper adds a
            // context frame), so assert on the full alternate-formatted chain.
            let msg = format!("{err:#}");
            assert!(
                msg.contains("OPTIMIZE") && msg.contains("snowflake"),
                "expected an OPTIMIZE/snowflake limitation message, got: {msg}"
            );
        }

        #[test]
        fn matches_single_model_default_size() {
            assert_equivalent("catalog.schema.orders", 256);
        }

        #[test]
        fn matches_single_model_custom_size() {
            assert_equivalent("catalog.schema.orders", 512);
        }

        #[test]
        fn matches_two_part_table_ref() {
            // Catalog-scope CLI invocations resolve managed tables to
            // fully-qualified `catalog.schema.table` strings. Two-part
            // and single-segment forms also need to round-trip.
            assert_equivalent("schema.orders", 256);
            assert_equivalent("orders", 256);
        }

        #[test]
        fn matches_catalog_scope_per_table() {
            // Simulate the `--catalog` path: every table in the scope
            // goes through the same single-model emission. Each pair
            // must match individually so the flat `statements` list
            // (the catalog-envelope concatenation) is byte-stable.
            let tables = [
                "warehouse.staging.orders",
                "warehouse.staging.customers",
                "warehouse.staging.line_items",
            ];
            for fqn in tables {
                assert_equivalent(fqn, 256);
            }
        }
    }

    /// The checksum query quotes the column names, so a reserved word and a
    /// mixed-case name both hash.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn hash_table_reads_a_column_named_with_a_reserved_word() {
        let adapter = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement("CREATE TABLE main.t AS SELECT 1 AS \"order\", 2 AS \"Name\"")
            .await
            .unwrap();
        let table = TableRef {
            catalog: String::new(),
            schema: "main".into(),
            table: "t".into(),
        };
        let columns = ["order".to_string(), "Name".to_string()];
        let checksums = hash_table(&adapter, &table, &columns).await.unwrap();
        assert_eq!(checksums.len(), 1);
        assert_eq!(checksums[0].row_count, 1);
    }

    /// E2E test for `compute_measure_dedup` against an ephemeral DuckDB.
    ///
    /// Sets up a temp database with three tables — two identical
    /// (`bronze.orders` and `silver.orders`) and one distinct
    /// (`bronze.distinct`) — writes a minimal `rocky.toml`, and asserts
    /// that the returned `CompactDedupOutput` shows the right dedup
    /// ratio, the right top pair, and the right per-table contribution.
    ///
    /// Layer 0 Step 5: validates the entire handler stack —
    /// config loading, adapter registry, warehouse SQL execution,
    /// describe-then-hash flow, dedup analysis, output build — against
    /// real warehouse-side row-hashing and the rocky-duckdb adapter's
    /// `HUGEINT` serialization path that the Step-4 sibling commit
    /// fixed.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn compute_measure_dedup_detects_duplicate_tables_against_real_duckdb() -> Result<()> {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("test.duckdb");

        // Seed the database in a nested scope so the connection is
        // released before compute_measure_dedup opens its own through
        // the AdapterRegistry. DuckDB allows a single writer per file.
        {
            let adapter = DuckDbWarehouseAdapter::open(&db_path)
                .map_err(|e| anyhow!("setup: open DuckDB: {e}"))?;
            for sql in &[
                "CREATE SCHEMA bronze",
                "CREATE SCHEMA silver",
                "CREATE TABLE bronze.orders AS \
                 SELECT i AS id, ('row_' || i) AS name \
                 FROM generate_series(1, 100) t(i)",
                "CREATE TABLE silver.orders AS \
                 SELECT i AS id, ('row_' || i) AS name \
                 FROM generate_series(1, 100) t(i)",
                "CREATE TABLE bronze.distinct AS \
                 SELECT i AS id FROM generate_series(1, 50) t(i)",
            ] {
                adapter
                    .execute_statement(sql)
                    .await
                    .map_err(|e| anyhow!("setup: {sql}: {e}"))?;
            }
        }

        // Minimal rocky.toml pointing at the seeded DuckDB. Schema
        // pattern values are placeholders — the dedup-measurement
        // handler doesn't read them; it enumerates everything via
        // information_schema.
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "{}"

[pipeline.test]
strategy = "full_refresh"

[pipeline.test.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.test.target]
catalog_template = "test"
schema_template = "staging__{{source}}"
"#,
                db_path.display()
            ),
        )?;

        // Exercise the pure-compute path with all_tables=true because
        // the seeded tables (bronze.*, silver.*) don't match the config's
        // target templates.
        let output = compute_measure_dedup(&config_path, None, false, true).await?;

        // Top-level shape.
        assert_eq!(output.engine, "duckdb");
        assert_eq!(output.project, "test");
        assert_eq!(output.scope, "all");
        assert_eq!(output.tables_scanned, 3);
        assert_eq!(output.partitions_scanned, 3);

        // Two identical tables collapse to one bucket; one distinct
        // table is its own bucket → 2 unique, 1 duplicate, 1/3 ratio.
        assert_eq!(output.semantic.unique_partitions, 2);
        assert_eq!(output.semantic.duplicate_partitions, 1);
        assert!(
            (output.semantic.dedup_ratio - (1.0 / 3.0)).abs() < 1e-9,
            "expected dedup_ratio ≈ 0.333, got {}",
            output.semantic.dedup_ratio
        );
        // 100 of 250 total rows are collapsible (silver.orders is the
        // duplicate copy of bronze.orders).
        assert_eq!(output.semantic.total_rows, 250);
        assert!(
            (output.semantic.estimated_savings_pct - 40.0).abs() < 1e-9,
            "expected estimated_savings_pct ≈ 40.0, got {}",
            output.semantic.estimated_savings_pct
        );

        // Raw and semantic agree because none of the columns we
        // created match the default metadata exclusion list.
        assert_eq!(
            output.raw.dedup_ratio, output.semantic.dedup_ratio,
            "raw and semantic should match when no metadata columns exist"
        );

        // Exactly one pair of duplicate tables surfaces, alphabetically
        // ordered (bronze < silver).
        assert_eq!(output.top_dedup_pairs.len(), 1);
        let pair = &output.top_dedup_pairs[0];
        assert!(
            pair.table_a.ends_with("bronze.orders"),
            "table_a was {}",
            pair.table_a
        );
        assert!(
            pair.table_b.ends_with("silver.orders"),
            "table_b was {}",
            pair.table_b
        );
        assert_eq!(pair.shared_partitions, 1);
        assert_eq!(pair.shared_rows, 100);

        // Per-table contribution: the two duplicate tables both show
        // 100% sharing; the distinct table shows 0%.
        let by_table: std::collections::HashMap<&str, &TableDedupContribution> = output
            .per_table
            .iter()
            .map(|t| (t.table.as_str(), t))
            .collect();
        let bronze_orders = by_table
            .iter()
            .find(|(k, _)| k.ends_with("bronze.orders"))
            .map(|(_, v)| *v)
            .expect("bronze.orders missing from per_table");
        let silver_orders = by_table
            .iter()
            .find(|(k, _)| k.ends_with("silver.orders"))
            .map(|(_, v)| *v)
            .expect("silver.orders missing from per_table");
        let bronze_distinct = by_table
            .iter()
            .find(|(k, _)| k.ends_with("bronze.distinct"))
            .map(|(_, v)| *v)
            .expect("bronze.distinct missing from per_table");

        assert_eq!(bronze_orders.partitions_shared_with_others, 1);
        assert_eq!(bronze_orders.contribution_pct, 100.0);
        assert_eq!(silver_orders.partitions_shared_with_others, 1);
        assert_eq!(silver_orders.contribution_pct, 100.0);
        assert_eq!(bronze_distinct.partitions_shared_with_others, 0);
        assert_eq!(bronze_distinct.contribution_pct, 0.0);

        // Calibration is None because we passed `false`.
        assert!(output.calibration.is_none());

        Ok(())
    }

    /// E2E test for managed-table scoping against an ephemeral DuckDB.
    ///
    /// Sets up a database with four tables across two schemas:
    /// - `staging__shopify.orders` and `staging__shopify.events` (match
    ///   the target templates from the config)
    /// - `bronze.unmanaged` and `silver.noise` (don't match)
    ///
    /// With `all_tables = false` (default), only the two managed tables
    /// should be scanned. With `all_tables = true`, all four appear.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn managed_scope_filters_to_pipeline_targets() -> Result<()> {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("test_scope.duckdb");

        {
            let adapter = DuckDbWarehouseAdapter::open(&db_path)
                .map_err(|e| anyhow!("setup: open DuckDB: {e}"))?;
            for sql in &[
                "CREATE SCHEMA \"staging__shopify\"",
                "CREATE TABLE \"staging__shopify\".orders AS \
                 SELECT i AS id, ('row_' || i) AS name \
                 FROM generate_series(1, 50) t(i)",
                "CREATE TABLE \"staging__shopify\".events AS \
                 SELECT i AS id FROM generate_series(1, 30) t(i)",
                "CREATE SCHEMA bronze",
                "CREATE TABLE bronze.unmanaged AS \
                 SELECT i AS id FROM generate_series(1, 20) t(i)",
                "CREATE SCHEMA silver",
                "CREATE TABLE silver.noise AS \
                 SELECT i AS id FROM generate_series(1, 10) t(i)",
            ] {
                adapter
                    .execute_statement(sql)
                    .await
                    .map_err(|e| anyhow!("setup: {sql}: {e}"))?;
            }
        }

        // The config's target templates resolve to
        // `test.staging__<source>.<table>`. We set up a DuckDB with
        // tables at `test.staging__shopify.orders` and
        // `test.staging__shopify.events` that match.
        //
        // DuckDB only has one catalog (`test_scope` = the file name).
        // The actual catalog name from `information_schema.tables` will
        // be the db name, so we match on `staging__shopify` schema only.
        //
        // For replication pipeline, managed-table resolution requires
        // discovery. Use a second `[adapter.stub]` so the auto-wire
        // post-load pass leaves `source.discovery` unset (it only fires
        // when exactly one adapter is defined) — the resolver then
        // returns `Ok(None)` and scope falls back to "all", which is
        // what this test pins.
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter.warehouse]
type = "duckdb"
path = "{}"

[adapter.stub]
type = "duckdb"
path = ":memory:"

[pipeline.test]
strategy = "full_refresh"

[pipeline.test.source]
adapter = "warehouse"

[pipeline.test.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.test.target]
adapter = "warehouse"
catalog_template = "test"
schema_template = "staging__{{source}}"
"#,
                db_path.display()
            ),
        )?;

        // With all_tables = false but no discovery adapter, should fall
        // back to all tables and scope = "all".
        let output_default = compute_measure_dedup(&config_path, None, false, false).await?;
        assert_eq!(
            output_default.scope, "all",
            "without discovery adapter, scope should fall back to 'all'"
        );
        assert_eq!(output_default.tables_scanned, 4);

        // With all_tables = true, should scan everything.
        let output_all = compute_measure_dedup(&config_path, None, false, true).await?;
        assert_eq!(output_all.scope, "all");
        assert_eq!(output_all.tables_scanned, 4);

        Ok(())
    }

    #[test]
    fn hash_row_blake3_deterministic() {
        let row = vec![
            serde_json::json!(1),
            serde_json::json!("hello"),
            serde_json::json!(null),
        ];
        let h1 = hash_row_blake3(&row);
        let h2 = hash_row_blake3(&row);
        assert_eq!(h1, h2, "same content should produce same hash");
    }

    #[test]
    fn hash_row_blake3_distinguishes_different_content() {
        let row_a = vec![serde_json::json!(1), serde_json::json!("hello")];
        let row_b = vec![serde_json::json!(2), serde_json::json!("hello")];
        let row_c = vec![serde_json::json!(1), serde_json::json!("world")];
        assert_ne!(hash_row_blake3(&row_a), hash_row_blake3(&row_b));
        assert_ne!(hash_row_blake3(&row_a), hash_row_blake3(&row_c));
    }

    #[test]
    fn hash_row_blake3_field_separator_prevents_collisions() {
        // Without a field separator, ["null", "x"] and [null, "x"] could
        // collide because serde_json serializes null as "null". The \x1f
        // separator prevents this.
        let row_a = vec![serde_json::json!(null), serde_json::json!("x")];
        let row_b = vec![serde_json::json!("null"), serde_json::json!("x")];
        assert_ne!(
            hash_row_blake3(&row_a),
            hash_row_blake3(&row_b),
            "null literal and \"null\" string should hash differently"
        );
    }

    #[test]
    fn pick_sample_tables_prefers_top_pairs() {
        use rocky_core::dedup_analysis::{DedupPairStat, DedupStats, TableDedupStat};

        let stats = DedupStats {
            total_partitions: 10,
            unique_partitions: 7,
            duplicate_partitions: 3,
            total_rows: 1000,
            dedup_ratio: 0.3,
            estimated_savings_pct: 30.0,
            top_dedup_pairs: vec![
                DedupPairStat {
                    table_a: "db.bronze.orders".into(),
                    table_b: "db.silver.orders".into(),
                    shared_partitions: 3,
                    shared_rows: 300,
                },
                DedupPairStat {
                    table_a: "db.bronze.events".into(),
                    table_b: "db.silver.events".into(),
                    shared_partitions: 1,
                    shared_rows: 100,
                },
            ],
            per_table: vec![
                TableDedupStat {
                    table: "db.bronze.orders".into(),
                    partitions: 3,
                    partitions_shared_with_others: 3,
                    contribution_pct: 100.0,
                },
                TableDedupStat {
                    table: "db.silver.orders".into(),
                    partitions: 3,
                    partitions_shared_with_others: 3,
                    contribution_pct: 100.0,
                },
                TableDedupStat {
                    table: "db.bronze.events".into(),
                    partitions: 2,
                    partitions_shared_with_others: 1,
                    contribution_pct: 50.0,
                },
                TableDedupStat {
                    table: "db.silver.events".into(),
                    partitions: 2,
                    partitions_shared_with_others: 1,
                    contribution_pct: 50.0,
                },
            ],
        };

        let sample = pick_sample_tables(&stats, 3);
        assert_eq!(sample.len(), 3);
        // Should include both tables from the top pair plus one from the
        // second pair. The result is sorted alphabetically.
        assert!(sample.contains(&"db.bronze.orders".to_string()));
        assert!(sample.contains(&"db.silver.orders".to_string()));
        // Third slot goes to table_a of the second pair.
        assert!(sample.contains(&"db.bronze.events".to_string()));
    }

    #[test]
    fn pick_sample_tables_caps_at_max() {
        use rocky_core::dedup_analysis::{DedupPairStat, DedupStats, TableDedupStat};

        let stats = DedupStats {
            total_partitions: 6,
            unique_partitions: 4,
            duplicate_partitions: 2,
            total_rows: 600,
            dedup_ratio: 0.33,
            estimated_savings_pct: 33.0,
            top_dedup_pairs: vec![DedupPairStat {
                table_a: "a".into(),
                table_b: "b".into(),
                shared_partitions: 2,
                shared_rows: 200,
            }],
            per_table: vec![
                TableDedupStat {
                    table: "a".into(),
                    partitions: 3,
                    partitions_shared_with_others: 2,
                    contribution_pct: 66.7,
                },
                TableDedupStat {
                    table: "b".into(),
                    partitions: 3,
                    partitions_shared_with_others: 2,
                    contribution_pct: 66.7,
                },
            ],
        };

        // Ask for max 2 — should not exceed it.
        let sample = pick_sample_tables(&stats, 2);
        assert_eq!(sample.len(), 2);
    }

    /// E2E test for `compute_measure_dedup` with `--calibrate-bytes`
    /// enabled against an ephemeral DuckDB.
    ///
    /// Uses the same three-table setup as the partition-level test:
    /// - bronze.orders and silver.orders are identical (100 rows each)
    /// - bronze.distinct has different content (50 rows)
    ///
    /// With calibration enabled, the byte-level blake3 dedup should
    /// detect that bronze.orders and silver.orders share the same rows.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn calibrate_bytes_detects_row_level_dedup_against_real_duckdb() -> Result<()> {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("test_cal.duckdb");

        {
            let adapter = DuckDbWarehouseAdapter::open(&db_path)
                .map_err(|e| anyhow!("setup: open DuckDB: {e}"))?;
            for sql in &[
                "CREATE SCHEMA bronze",
                "CREATE SCHEMA silver",
                "CREATE TABLE bronze.orders AS \
                 SELECT i AS id, ('row_' || i) AS name \
                 FROM generate_series(1, 100) t(i)",
                "CREATE TABLE silver.orders AS \
                 SELECT i AS id, ('row_' || i) AS name \
                 FROM generate_series(1, 100) t(i)",
                "CREATE TABLE bronze.distinct AS \
                 SELECT i AS id FROM generate_series(1, 50) t(i)",
            ] {
                adapter
                    .execute_statement(sql)
                    .await
                    .map_err(|e| anyhow!("setup: {sql}: {e}"))?;
            }
        }

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "{}"

[pipeline.test]
strategy = "full_refresh"

[pipeline.test.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.test.target]
catalog_template = "test"
schema_template = "staging__{{source}}"
"#,
                db_path.display()
            ),
        )?;

        let output = compute_measure_dedup(&config_path, None, true, true).await?;

        // Calibration should now be present.
        let cal = output
            .calibration
            .as_ref()
            .expect("calibration should be Some when --calibrate-bytes is passed");

        // At least 2 tables should have been sampled (bronze.orders +
        // silver.orders are the top dedup pair).
        assert!(
            cal.tables_sampled.len() >= 2,
            "expected at least 2 sampled tables, got {}",
            cal.tables_sampled.len()
        );

        // Both duplicate tables should be in the sample.
        let has_bronze = cal
            .tables_sampled
            .iter()
            .any(|t| t.ends_with("bronze.orders"));
        let has_silver = cal
            .tables_sampled
            .iter()
            .any(|t| t.ends_with("silver.orders"));
        assert!(
            has_bronze && has_silver,
            "sample should include both bronze.orders and silver.orders, got {:?}",
            cal.tables_sampled
        );

        // Byte-level dedup should be > 0 because bronze.orders and
        // silver.orders have identical rows.
        assert!(
            cal.byte_dedup_pct > 0.0,
            "byte_dedup_pct should be > 0 for identical tables, got {}",
            cal.byte_dedup_pct
        );

        // Partition-level dedup on the sample should also be > 0.
        assert!(
            cal.partition_dedup_pct > 0.0,
            "partition_dedup_pct should be > 0, got {}",
            cal.partition_dedup_pct
        );

        // The multiplier should be >= 1.0 (byte-level should find at
        // least as much dedup as partition-level, often more).
        assert!(
            cal.lower_bound_multiplier >= 1.0,
            "lower_bound_multiplier should be >= 1.0, got {}",
            cal.lower_bound_multiplier
        );

        Ok(())
    }

    /// Integration test for `rocky compact apply` against a real DuckDB.
    ///
    /// DuckDB does not support the `OPTIMIZE` / `VACUUM ... RETAIN HOURS`
    /// C-7 — `compact apply` rejects v1-shaped compact plans on disk
    /// with a clear migration error pointing at the recipe. Before C-7
    /// this test exercised the round-trip apply path against a real
    /// DuckDB; after C-7 the v1 inline-SQL envelope is no longer a
    /// loadable shape for compact plans, so the apply path errors out
    /// before reaching the adapter. The DuckDB feature gate stays
    /// because we still spin up a minimal database for the rocky.toml
    /// adapter to point at — `run_compact_apply_in` loads the config
    /// before dispatching on `format_version`, so the adapter wiring
    /// has to be resolvable.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn compact_apply_rejects_v1_plan_with_migration_error() -> anyhow::Result<()> {
        use crate::plan_store::write_plan;
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("test_v1_reject.duckdb");

        // Create a minimal DuckDB database so config loads cleanly.
        {
            let adapter = DuckDbWarehouseAdapter::open(&db_path)
                .map_err(|e| anyhow!("setup: open DuckDB: {e}"))?;
            adapter
                .execute_statement("CREATE TABLE orders (id INTEGER)")
                .await
                .map_err(|e| anyhow!("setup: {e}"))?;
        }

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "{}"

[pipeline.test]
strategy = "full_refresh"

[pipeline.test.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.test.target]
catalog_template = "test"
schema_template = "staging__{{source}}"
"#,
                db_path.display()
            ),
        )?;

        // Fabricate a v1-shaped compact plan on disk (`write_plan` tags
        // `format_version = 1` with a `CompactOutput` payload — the
        // legacy inline-SQL envelope written by Rocky < engine-v1.35.0).
        let plan_id = write_plan(
            dir.path(),
            PlanKind::Compact,
            &CompactOutput {
                version: "test".to_string(),
                command: "compact".to_string(),
                model: Some("orders".to_string()),
                catalog: None,
                scope: None,
                dry_run: false,
                target_size_mb: 256,
                statements: vec![NamedStatement {
                    purpose: "compact small files".to_string(),
                    sql: Some("OPTIMIZE orders WHERE true".to_string()),
                }],
                tables: None,
                totals: None,
                plan_id: None,
            },
        )?;

        // Sanity check: the file is on disk and parses as v1.
        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, PlanKind::Compact);
        assert_eq!(plan.format_version, 1);

        // Apply must reject with the migration error.
        let err = run_compact_apply_in(
            dir.path(),
            &config_path,
            &plan_id,
            &dir.path().join("state.redb"),
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect_err("v1 compact plan must be rejected by apply");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("format v1") || msg.contains("v1 plan"),
            "error should call out v1 format, got: {msg}"
        );
        assert!(
            msg.contains("plan-store-v1-to-v2"),
            "error should point at the migration guide, got: {msg}"
        );
        Ok(())
    }

    /// `compact apply` with a wrong kind returns a clear error.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn compact_apply_rejects_archive_plan() -> anyhow::Result<()> {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("test_wrong_kind.duckdb");
        {
            let adapter = DuckDbWarehouseAdapter::open(&db_path)
                .map_err(|e| anyhow!("setup: open DuckDB: {e}"))?;
            adapter
                .execute_statement("CREATE TABLE x (id INTEGER)")
                .await
                .map_err(|e| anyhow!("setup: {e}"))?;
        }
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "{}"

[pipeline.test]
strategy = "full_refresh"

[pipeline.test.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.test.target]
catalog_template = "test"
schema_template = "staging__{{source}}"
"#,
                db_path.display()
            ),
        )?;

        // Write an archive plan (wrong kind for compact apply).
        let plan_id = crate::plan_store::write_plan(
            dir.path(),
            PlanKind::Archive,
            &serde_json::json!({"dummy": true}),
        )?;

        let err = run_compact_apply_in(
            dir.path(),
            &config_path,
            &plan_id,
            &dir.path().join("state.redb"),
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("archive plan, not a compact plan"),
            "error should mention kind mismatch, got: {msg}"
        );
        Ok(())
    }

    /// `compact apply` with a missing plan_id returns a clear error.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn compact_apply_missing_plan_returns_clear_error() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("noop.duckdb");
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
        {
            let adapter =
                DuckDbWarehouseAdapter::open(&db_path).map_err(|e| anyhow!("setup: {e}"))?;
            adapter
                .execute_statement("CREATE TABLE noop (id INTEGER)")
                .await
                .map_err(|e| anyhow!("setup: {e}"))?;
        }
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "{}"

[pipeline.test]
strategy = "full_refresh"

[pipeline.test.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.test.target]
catalog_template = "test"
schema_template = "staging__{{source}}"
"#,
                db_path.display()
            ),
        )?;

        // No plan file exists for this id in dir.path().
        let fake_id = "a".repeat(64);
        let err = run_compact_apply_in(
            dir.path(),
            &config_path,
            &fake_id,
            &dir.path().join("state.redb"),
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .unwrap_err();
        // The error chain includes both the wrapper and the plan_store error.
        let full_err = format!("{err:#}");
        assert!(
            full_err.contains("not found"),
            "error chain should mention 'not found', got: {full_err}"
        );
        Ok(())
    }

    /// Cluster 3 C — C-5 v2-payload regeneration tests.
    ///
    /// `regenerate_v2_compact_statements` is the apply-side entry point
    /// that turns a `format_version = 2` persisted plan back into the
    /// same `(purpose, sql)` pairs the v1 writer would have persisted
    /// directly. These tests pin that helper against the inline baseline
    /// and the envelope-shape contract.
    mod v2_regeneration {
        use super::*;
        use rocky_databricks::dialect::DatabricksSqlDialect;

        fn build_v2_payload(model: &str, target_mb: u64) -> serde_json::Value {
            serde_json::json!({
                "model": model,
                "dry_run": false,
                "target_size_mb": target_mb,
                "plans": [CompactPlanIr::for_table(model, target_mb)],
            })
        }

        #[test]
        fn v2_regenerates_single_model_compact_statements() {
            let payload = build_v2_payload("catalog.schema.orders", 256);
            let d = DatabricksSqlDialect;
            let stmts = regenerate_v2_compact_statements("test-plan", &payload, &d).unwrap();
            let baseline = generate_compact_sql("catalog.schema.orders", 256, &d).unwrap();
            assert_eq!(stmts.len(), baseline.len());
            for (s, (purpose, sql)) in stmts.iter().zip(baseline.iter()) {
                assert_eq!(s.purpose, *purpose);
                assert_eq!(s.sql.as_deref(), Some(sql.as_str()));
            }
        }

        #[test]
        fn v2_regenerates_catalog_scope_compact_statements_in_order() {
            let tables = [
                "warehouse.staging.orders",
                "warehouse.staging.customers",
                "warehouse.staging.line_items",
            ];
            let irs: Vec<_> = tables
                .iter()
                .map(|t| CompactPlanIr::for_table(*t, 256))
                .collect();
            let payload = serde_json::json!({
                "catalog": "warehouse",
                "scope": "catalog",
                "dry_run": false,
                "target_size_mb": 256,
                "plans": irs,
            });
            let d = DatabricksSqlDialect;
            let stmts = regenerate_v2_compact_statements("test-plan", &payload, &d).unwrap();
            let mut expected: Vec<(String, String)> = Vec::new();
            for t in tables {
                expected.extend(generate_compact_sql(t, 256, &d).unwrap());
            }
            assert_eq!(stmts.len(), expected.len());
            for (s, (purpose, sql)) in stmts.iter().zip(expected.iter()) {
                assert_eq!(s.purpose, *purpose);
                assert_eq!(s.sql.as_deref(), Some(sql.as_str()));
            }
        }

        #[test]
        fn v2_missing_plans_field_returns_clear_error() {
            let payload = serde_json::json!({
                "model": "x",
                "dry_run": false,
                "target_size_mb": 256,
                // no `plans` field
            });
            let d = DatabricksSqlDialect;
            let err = regenerate_v2_compact_statements("test-plan", &payload, &d).unwrap_err();
            let msg = format!("{err:#}");
            assert!(
                msg.contains("plans") && msg.contains("v2"),
                "error should mention the missing `plans` field, got: {msg}"
            );
        }
    }
}
