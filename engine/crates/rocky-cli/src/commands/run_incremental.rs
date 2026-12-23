//! Runtime side of a transformation `incremental` model (`rocky run`).
//!
//! SQL generation ([`rocky_core::sql_gen::generate_incremental_transformation_sql`])
//! already filters the model to rows past the target's `MAX(<watermark>)`.
//! What it cannot know offline is whether the target's columns still match
//! the model's output. This module checks that before an incremental run,
//! applies the model's `on_schema_change` policy, and reads the watermark
//! before and after so the run output can report it.
//!
//! ```text
//!   target absent ──────────────► bootstrap CTAS (filter = TRUE)   [run.rs]
//!   --full-refresh ─────────────► CREATE OR REPLACE (filter = TRUE) [run.rs]
//!   target present ─► compare columns ─► fail | ALTER ADD ─► INSERT/MERGE
//!                     read MAX(wm) before ─────────────────► read MAX(wm) after
//! ```

use anyhow::{Context, Result};
use rocky_compiler::project::Project;
use rocky_compiler::semantic::SemanticGraph;
use rocky_compiler::typecheck::lists_every_output_column;
use rocky_core::models::StrategyConfig;
use rocky_core::snapshot_model::refuse_unsupported_dialect;
use rocky_core::traits::{SqlDialect, WarehouseAdapter};
use rocky_ir::{
    ColumnInfo, ColumnSelection, MaterializationStrategy, ModelIr, OnSchemaChange, TableRef,
};

/// What [`prepare`] decided for one incremental run against an existing target.
#[derive(Debug)]
pub(super) struct IncrementalRun {
    /// The statements to execute in place of the generic incremental SQL.
    pub exec_stmts: Vec<String>,
    /// The target's `MAX(<watermark>)` before this run, rendered as text.
    /// `None` when the target is empty.
    pub prior_watermark: Option<String>,
    /// Operator-visible actions taken (columns added).
    pub notes: Vec<String>,
}

/// Whether `--full-refresh` rebuilds a model of this strategy: `incremental`
/// only. Its SQL marks the filter with `@incremental_filter`, so resolving
/// that to `TRUE` is the full result. A `merge` or `delete_insert` model's SQL
/// often selects only recent rows on purpose, and rebuilding the table from
/// it would replace the history with that window.
pub(super) fn rebuilds_on_full_refresh(strategy: &MaterializationStrategy) -> bool {
    match strategy {
        MaterializationStrategy::Incremental { .. } => true,
        MaterializationStrategy::Merge { .. }
        | MaterializationStrategy::DeleteInsert { .. }
        | MaterializationStrategy::FullRefresh
        | MaterializationStrategy::View
        | MaterializationStrategy::MaterializedView
        | MaterializationStrategy::DynamicTable { .. }
        | MaterializationStrategy::TimeInterval { .. }
        | MaterializationStrategy::Ephemeral
        | MaterializationStrategy::Microbatch { .. }
        | MaterializationStrategy::ContentAddressed { .. } => false,
        // A snapshot's table is its history; rebuilding it from the current
        // SELECT would erase every closed version (dbt also ignores
        // `--full-refresh` for snapshots).
        MaterializationStrategy::Snapshot(_) => false,
    }
}

/// The IR a `--full-refresh` run executes: the same model rebuilt with
/// `CREATE OR REPLACE TABLE ... AS`, every `@incremental_filter` resolved to
/// the dialect's always-true predicate (`TRUE`; `(1 = 1)` on SQL Server).
pub(super) fn full_refresh_ir(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> ModelIr {
    let mut rebuilt = model_ir.clone();
    rebuilt.sql = rocky_core::incremental_filter::unfiltered_sql_for(&model_ir.sql, dialect);
    rebuilt.materialization = MaterializationStrategy::FullRefresh;
    rebuilt
}

/// Plan an incremental run against an existing target.
///
/// Returns `Ok(None)` when the target cannot be described: the caller's
/// existence probe then decides between bootstrap and failure, exactly as for
/// any other table-backed strategy.
///
/// # Errors
///
/// A column mismatch the model's `on_schema_change` does not allow, a failed
/// probe of the model's output columns, or a failed `ALTER TABLE`.
pub(super) async fn prepare(
    model: &rocky_core::models::Model,
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
) -> Result<Option<IncrementalRun>> {
    let model_name = model.config.name.as_str();
    let MaterializationStrategy::Incremental {
        timestamp_column,
        unique_key,
        ..
    } = &model_ir.materialization
    else {
        return Ok(None);
    };
    let on_schema_change = match &model.config.strategy {
        StrategyConfig::Incremental {
            on_schema_change, ..
        } => *on_schema_change,
        _ => OnSchemaChange::default(),
    };
    let table = TableRef {
        catalog: model_ir.target.catalog.clone(),
        schema: model_ir.target.schema.clone(),
        table: model_ir.target.table.clone(),
    };
    let target_columns = match warehouse.describe_table(&table).await {
        Ok(columns) => columns,
        // Transient: existence unknown, so fail closed like the caller's
        // own existence probe does.
        Err(e) if warehouse.classify_failure(&e).is_retryable() => {
            return Err(anyhow::Error::from(e).context(format!(
                "model '{model_name}': describing the target failed with a retryable error"
            )));
        }
        Err(_) => return Ok(None),
    };
    let target_ref = dialect
        .format_table_ref(&table.catalog, &table.schema, &table.table)
        .map_err(anyhow::Error::from)?;

    let model_columns = probe_output_columns(model_ir, warehouse, dialect, &target_ref).await?;
    let mut notes = Vec::new();
    let mut insert_columns = None;
    if !model_columns.is_empty() {
        let diff = ColumnDiff::new(&model_columns, &target_columns);
        if !diff.removed.is_empty() {
            anyhow::bail!(
                "model '{model_name}': the target {target_ref} has column(s) {} that the model \
                 no longer outputs; on_schema_change = \"{}\" does not drop columns. Run \
                 `rocky run --full-refresh` to rebuild the table",
                diff.removed.join(", "),
                on_schema_change.as_str()
            );
        }
        if !diff.added.is_empty() {
            match on_schema_change {
                OnSchemaChange::Fail => anyhow::bail!(
                    "model '{model_name}': the model outputs new column(s) {} that the target \
                     {target_ref} lacks (on_schema_change = \"fail\"). Set \
                     `on_schema_change = \"append_new_columns\"` in [strategy] to add them, or \
                     run `rocky run --full-refresh` to rebuild the table",
                    diff.added.join(", ")
                ),
                OnSchemaChange::AppendNewColumns => {
                    let added =
                        typed_added_columns(model_ir, warehouse, dialect, &table, &diff.added)
                            .await?;
                    let alters =
                        rocky_core::drift::generate_add_column_sql(&table, &added, dialect)
                            .map_err(anyhow::Error::from)?;
                    for alter in &alters {
                        warehouse
                            .execute_statement(alter)
                            .await
                            .map_err(anyhow::Error::from)
                            .with_context(|| {
                                format!("model '{model_name}': adding a new column failed")
                            })?;
                    }
                    notes.push(format!(
                        "Added column(s) {} to {target_ref} for model '{model_name}' \
                         (on_schema_change = \"append_new_columns\"); existing rows hold NULL",
                        diff.added.join(", ")
                    ));
                }
            }
        }
        // After any ALTER the target's order is its old columns plus the
        // added ones at the end. A positional INSERT is only safe when that
        // matches the model's order exactly.
        let target_order: Vec<String> = target_columns
            .iter()
            .map(|c| c.name.to_ascii_lowercase())
            .chain(diff.added.iter().map(|c| c.to_ascii_lowercase()))
            .collect();
        let model_order: Vec<String> = model_columns
            .iter()
            .map(|c| c.to_ascii_lowercase())
            .collect();
        if unique_key.is_empty() && target_order != model_order {
            insert_columns = Some(model_columns.clone());
        }
    }

    let exec_stmts = rocky_core::sql_gen::generate_incremental_transformation_sql(
        model_ir,
        dialect,
        insert_columns.as_deref(),
    )?;
    let prior_watermark = query_max(warehouse, &target_ref, timestamp_column).await?;
    Ok(Some(IncrementalRun {
        exec_stmts,
        prior_watermark,
        notes,
    }))
}

/// What [`merge_columns_ir`] read for a MERGE that updates every column.
pub(super) struct MergeColumns {
    /// The IR to generate SQL from.
    pub ir: ModelIr,
    /// An output column that is not a plain identifier, which left the list
    /// empty. A dialect without `UPDATE SET *` then refuses, and the run names
    /// this column.
    pub unlisted: Option<String>,
    /// The MERGE renders `UPDATE SET *`, which can skip a model column the target
    /// lacks. [`refuse_unstored_merge_columns`] then checks for one.
    pub update_star: bool,
}

/// The `unique_key` of a model whose MERGE updates every column: a `merge`
/// with no `update_columns`, or a keyed `incremental`.
fn merge_all_unique_key(model_ir: &ModelIr) -> Option<&[std::sync::Arc<str>]> {
    match &model_ir.materialization {
        MaterializationStrategy::Merge {
            unique_key,
            update_columns: ColumnSelection::All,
        } => Some(unique_key),
        MaterializationStrategy::Incremental { unique_key, .. } if !unique_key.is_empty() => {
            Some(unique_key)
        }
        _ => None,
    }
}

/// Whether the dialect renders `UPDATE SET *`. Rendering a MERGE is how a
/// dialect says so.
fn renders_update_star(dialect: &dyn SqlDialect, unique_key: &[std::sync::Arc<str>]) -> bool {
    dialect
        .merge_into("t", "SELECT 1", unique_key, &ColumnSelection::All)
        .is_ok()
}

/// Whether the MERGE for `model_ir` updates every column and has to name each
/// one, because the dialect has no `UPDATE SET *`.
pub(super) fn merge_lists_columns(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> bool {
    merge_all_unique_key(model_ir).is_some_and(|key| !renders_update_star(dialect, key))
}

/// The MERGE [`merge_lists_columns`] is about, over placeholder names, so the
/// shape of the statement can be read before any column is known.
pub(super) fn listed_merge_probe(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> Option<String> {
    let key = merge_all_unique_key(model_ir).filter(|key| !renders_update_star(dialect, key))?;
    let probe = ColumnSelection::Explicit(vec![std::sync::Arc::from("c")]);
    dialect.merge_into("t", "SELECT 1", key, &probe).ok()
}

/// A copy of `model_ir` for SQL generation only, with `names` as its columns.
fn with_column_names(model_ir: &ModelIr, names: Vec<String>) -> ModelIr {
    let mut ir = model_ir.clone();
    ir.typed_columns = names
        .into_iter()
        .map(|name| rocky_ir::TypedColumn {
            name,
            data_type: rocky_ir::RockyType::Unknown,
            nullable: true,
        })
        .collect();
    ir
}

/// Whether the offline SQL for `model_ir` is a MERGE with `UPDATE SET *`,
/// which `rocky run` renders only after a check the printed statement lacks.
pub(super) fn offline_update_star(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> bool {
    merge_all_unique_key(model_ir).is_some_and(|key| renders_update_star(dialect, key))
}

/// Every output column of the model, or `None` when the compiler cannot prove
/// it knows them all. The semantic schema, not `typed_columns`: it also
/// carries the `[[surrogate_key]]` columns the run adds.
fn known_output_columns(
    project: &Project,
    graph: &SemanticGraph,
    model_name: &str,
) -> Option<Vec<String>> {
    let schema = graph.model_schema(model_name)?;
    let sql = &project.model(model_name)?.sql;
    let listed = schema.schema_is_complete()
        && !schema.columns.is_empty()
        && lists_every_output_column(
            sql,
            schema.star_columns_complete,
            project.target_dialects.parse_dialect(model_name),
        );
    listed.then(|| schema.columns.iter().map(|c| c.name.clone()).collect())
}

/// The IR that `rocky emit-sql` and the `rocky plan` preview generate SQL
/// from, or the reason the model cannot be rendered offline.
///
/// The offline half of [`merge_columns_ir`] (#3192). A MERGE that updates
/// every column, and a snapshot, list columns that `rocky run` reads from the
/// warehouse. Offline there is no warehouse, so:
///
/// - a MERGE on a dialect with `UPDATE SET *` renders that, as `rocky run`
///   does;
/// - otherwise the columns are listed only when the compiler knows every one,
///   so a partial list is never printed.
///
/// Every other model is returned unchanged.
///
/// # Errors
///
/// The reason to report for a model that is skipped.
pub(super) fn offline_column_ir<'a>(
    model_ir: &'a ModelIr,
    project: &Project,
    graph: &SemanticGraph,
    model_name: &str,
    dialect: &dyn SqlDialect,
) -> std::result::Result<std::borrow::Cow<'a, ModelIr>, String> {
    use std::borrow::Cow;

    // A dialect that cannot render the statement even with a column list keeps
    // its own error, so each arm checks that first.
    let (what, remedy) = if let Some(unique_key) = merge_all_unique_key(model_ir) {
        if renders_update_star(dialect, unique_key) {
            return Ok(Cow::Owned(with_column_names(model_ir, Vec::new())));
        }
        let probe = ColumnSelection::Explicit(vec![std::sync::Arc::from("c")]);
        if dialect
            .merge_into("t", "SELECT 1", unique_key, &probe)
            .is_err()
        {
            return Ok(Cow::Borrowed(model_ir));
        }
        match model_ir.materialization {
            MaterializationStrategy::Merge { .. } => (
                "the MERGE cannot list the columns to update",
                "set `update_columns` in the model's strategy, or name every output column in \
                 the model's SELECT",
            ),
            _ => (
                "the MERGE cannot list the columns to update",
                "name every output column in the model's SELECT",
            ),
        }
    } else if matches!(
        model_ir.materialization,
        MaterializationStrategy::Snapshot(_)
    ) {
        if refuse_unsupported_dialect(dialect).is_err() {
            return Ok(Cow::Borrowed(model_ir));
        }
        (
            "the snapshot statements cannot list the columns to insert",
            "name every output column in the model's SELECT",
        )
    } else {
        return Ok(Cow::Borrowed(model_ir));
    };

    match known_output_columns(project, graph, model_name) {
        Some(names) => Ok(Cow::Owned(with_column_names(model_ir, names))),
        None => Err(format!(
            "not every output column is known offline, so {what}; {remedy}"
        )),
    }
}

/// The IR to generate SQL from when a MERGE updates every column, or `None`
/// for every other model.
///
/// A `merge` model with no `update_columns`, and an `incremental` model with a
/// `unique_key`, list the columns to update. The compiler's `typed_columns`
/// can be incomplete (a star over a source it has not described), and a column
/// missing from the list is never updated (#3191). So the list is read from
/// the warehouse with a zero-row query of the model.
///
/// A dialect that renders `UPDATE SET *` (Databricks, Spark) keeps it and is
/// not queried. The returned IR then has no `typed_columns`, so a partial list
/// cannot replace the `*`. `*` can also skip a source column that the target
/// lacks, where an explicit list makes the warehouse reject the MERGE. For a
/// column the compiler typed, [`refuse_unstored_merge_columns`] keeps that
/// failure.
///
/// Otherwise the returned IR carries those names in `typed_columns`. It is for
/// SQL generation only: the recipe identity keeps the compiler's IR. When the
/// adapter reports no names, or one that is not a plain identifier, the list
/// is left empty and the MERGE updates `*`, which a dialect without
/// `UPDATE SET *` refuses.
///
/// # Errors
///
/// The zero-row query of the model failed.
pub(super) async fn merge_columns_ir(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    target_ref: &str,
) -> Result<Option<MergeColumns>> {
    let Some(unique_key) = merge_all_unique_key(model_ir) else {
        return Ok(None);
    };
    let update_star = renders_update_star(dialect, unique_key);
    let mut names = if update_star {
        Vec::new()
    } else {
        probe_output_columns(model_ir, warehouse, dialect, target_ref).await?
    };
    let unlisted = names
        .iter()
        .find(|name| rocky_sql::validation::validate_identifier(name).is_err())
        .cloned();
    if unlisted.is_some() {
        names.clear();
    }
    Ok(Some(MergeColumns {
        ir: with_column_names(model_ir, names),
        unlisted,
        update_star,
    }))
}

/// Whether the model's run renders a MERGE that needs the target's stored
/// column spellings ([`SqlDialect::stored_column_spelling`]).
pub(super) fn needs_stored_spelling(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> bool {
    dialect.needs_stored_column_spelling()
        && match &model_ir.materialization {
            MaterializationStrategy::Merge { .. } => true,
            MaterializationStrategy::Incremental { unique_key, .. } => !unique_key.is_empty(),
            MaterializationStrategy::FullRefresh
            | MaterializationStrategy::View
            | MaterializationStrategy::MaterializedView
            | MaterializationStrategy::DynamicTable { .. }
            | MaterializationStrategy::TimeInterval { .. }
            | MaterializationStrategy::Ephemeral
            | MaterializationStrategy::DeleteInsert { .. }
            | MaterializationStrategy::Microbatch { .. }
            | MaterializationStrategy::ContentAddressed { .. }
            | MaterializationStrategy::Snapshot(..) => false,
        }
}

/// [`with_stored_spelling`] against the model's target.
///
/// A target that does not exist yet has no columns. The run creates it from
/// the model's SELECT and then merges into it, so the model's output columns,
/// read with a zero-row query, are the spellings it will store.
///
/// # Errors
///
/// A retryable describe failure, or a failed zero-row query of the model.
pub(super) async fn spell_for_target(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    target_ref: &str,
) -> Result<ModelIr> {
    let table = TableRef {
        catalog: model_ir.target.catalog.clone(),
        schema: model_ir.target.schema.clone(),
        table: model_ir.target.table.clone(),
    };
    let mut stored: Vec<String> = match warehouse.describe_table(&table).await {
        Ok(columns) => columns.into_iter().map(|c| c.name).collect(),
        Err(e) if warehouse.classify_failure(&e).is_retryable() => {
            return Err(anyhow::Error::from(e)
                .context("describing the target failed with a retryable error"));
        }
        Err(_) => Vec::new(),
    };
    if stored.is_empty() {
        stored = probe_output_columns(model_ir, warehouse, dialect, target_ref).await?;
    }
    Ok(with_stored_spelling(model_ir, &stored, dialect))
}

/// `model_ir` with each MERGE column name (keys, `update_columns`, and the
/// typed columns `UPDATE SET` lists come from) in the spelling `dialect` needs
/// to reach the column among `stored`, the target's column names.
///
/// For SQL generation only: the recipe identity keeps the compiler's IR.
pub(super) fn with_stored_spelling(
    model_ir: &ModelIr,
    stored: &[String],
    dialect: &dyn SqlDialect,
) -> ModelIr {
    let stored: Vec<&str> = stored.iter().map(String::as_str).collect();
    let spell = |name: &mut std::sync::Arc<str>| {
        if let Some(spelling) = dialect.stored_column_spelling(name, &stored) {
            *name = spelling.into();
        }
    };
    let mut spelled = model_ir.clone();
    match &mut spelled.materialization {
        MaterializationStrategy::Merge {
            unique_key,
            update_columns,
        } => {
            unique_key.iter_mut().for_each(spell);
            if let ColumnSelection::Explicit(columns) = update_columns {
                columns.iter_mut().for_each(spell);
            }
        }
        MaterializationStrategy::Incremental { unique_key, .. } => {
            unique_key.iter_mut().for_each(spell);
        }
        MaterializationStrategy::FullRefresh
        | MaterializationStrategy::View
        | MaterializationStrategy::MaterializedView
        | MaterializationStrategy::DynamicTable { .. }
        | MaterializationStrategy::TimeInterval { .. }
        | MaterializationStrategy::Ephemeral
        | MaterializationStrategy::DeleteInsert { .. }
        | MaterializationStrategy::Microbatch { .. }
        | MaterializationStrategy::ContentAddressed { .. }
        | MaterializationStrategy::Snapshot(..) => return spelled,
    }
    for column in &mut spelled.typed_columns {
        if let Some(spelling) = dialect.stored_column_spelling(&column.name, &stored) {
            column.name = spelling;
        }
    }
    spelled
}

/// Refuses a `merge` that renders `UPDATE SET *` when the existing target
/// lacks a column the compiler typed for the model.
///
/// `UPDATE SET *` with `INSERT *` can skip such a column: the MERGE succeeds
/// and the column is never stored (per the Databricks docs; not run live). An
/// explicit column list makes the warehouse reject the MERGE instead, so this
/// check keeps that failure.
///
/// `target_columns` is the existence probe's describe of the target, so a
/// target that holds every typed column costs no query. The compiler can name
/// an unaliased expression differently from the warehouse, so a zero-row query
/// of the model confirms a missing column before the run is refused. A column
/// the compiler did not type (a star over a source it has not described) is
/// not checked.
///
/// # Errors
///
/// The target lacks a typed column that the model outputs, or the zero-row
/// query failed.
pub(super) async fn refuse_unstored_merge_columns(
    model_ir: &ModelIr,
    target_columns: &[ColumnInfo],
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    target_ref: &str,
) -> Result<()> {
    let typed: Vec<String> = model_ir
        .typed_columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let mut missing = ColumnDiff::new(&typed, target_columns).added;
    if missing.is_empty() {
        return Ok(());
    }
    let model_columns = probe_output_columns(model_ir, warehouse, dialect, target_ref).await?;
    // No reported names confirm nothing: keep the compiler's answer.
    if !model_columns.is_empty() {
        missing.retain(|name| model_columns.iter().any(|m| m.eq_ignore_ascii_case(name)));
    }
    if missing.is_empty() {
        return Ok(());
    }
    anyhow::bail!(
        "model '{}': the model outputs column(s) {} that the target {target_ref} lacks. The \
         MERGE can skip them, so their values are not stored. Add them to the table in the \
         warehouse (ALTER TABLE ... ADD COLUMN); `--full-refresh` does not rebuild a merge model",
        model_ir.name,
        missing.join(", ")
    )
}

/// A warning for a `merge` model whose existing target still has columns the
/// model no longer outputs (#2707), or `None`.
///
/// A MERGE does not drop columns, so a column the SQL stopped selecting stays
/// in the table. On DuckDB new rows hold NULL there; other warehouses are not
/// verified, and Databricks (`INSERT *`) or BigQuery (`INSERT ROW`) may
/// refuse the MERGE. This check does not
/// refuse: `--full-refresh` does not rebuild a `merge` model
/// ([`rebuilds_on_full_refresh`]), so a refusal would have no remedy.
///
/// `target_columns` is the existence probe's describe of the target, so the
/// usual cost is no extra query. The compiler's `typed_columns` only pick the
/// candidates: a zero-row probe of the model confirms them before the
/// warning names any column, because the typed list can be incomplete (an
/// unknown star, a surrogate key). Any probe failure gives no warning; this
/// check never fails the run.
pub(super) async fn merge_stale_columns_note(
    model_ir: &ModelIr,
    target_columns: &[ColumnInfo],
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    target_ref: &str,
) -> Option<String> {
    let typed: Vec<String> = model_ir
        .typed_columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    if ColumnDiff::new(&typed, target_columns).removed.is_empty() {
        return None;
    }
    let model_columns = match probe_output_columns(model_ir, warehouse, dialect, target_ref).await {
        Ok(columns) => columns,
        Err(e) => {
            tracing::debug!(
                model = &*model_ir.name,
                error = %format!("{e:#}"),
                "stale-column check for a merge model skipped"
            );
            return None;
        }
    };
    if model_columns.is_empty() {
        return None;
    }
    let stale = ColumnDiff::new(&model_columns, target_columns).removed;
    if stale.is_empty() {
        return None;
    }
    Some(merge_stale_columns_message(
        &model_ir.name,
        target_ref,
        &stale,
    ))
}

fn merge_stale_columns_message(model_name: &str, target_ref: &str, stale: &[String]) -> String {
    format!(
        "model '{model_name}': the target {target_ref} still has column(s) {} that the model \
         no longer outputs. A merge does not drop columns, so the column stays in the table, \
         and `--full-refresh` does not rebuild a merge model. To keep the column, select it again; \
         to remove it, drop it from the table in the warehouse (ALTER TABLE ... DROP COLUMN)",
        stale.join(", ")
    )
}

/// The target's `MAX(<watermark>)` as text, `None` for an empty target.
pub(super) async fn query_max(
    warehouse: &dyn WarehouseAdapter,
    target_ref: &str,
    column: &str,
) -> Result<Option<String>> {
    rocky_sql::validation::validate_identifier(column)
        .with_context(|| format!("invalid watermark column '{column}'"))?;
    let result = warehouse
        .execute_query(&format!(
            "SELECT {} FROM {target_ref}",
            warehouse.dialect().max_aggregate(column)
        ))
        .await
        .map_err(anyhow::Error::from)
        .with_context(|| format!("reading MAX({column}) from {target_ref} failed"))?;
    Ok(result
        .rows
        .first()
        .and_then(|row| row.first())
        .and_then(|value| match value {
            serde_json::Value::Null => None,
            serde_json::Value::String(s) => Some(s.clone()),
            other => Some(other.to_string()),
        }))
}

/// The model's output column names, in order, from a zero-row query.
///
/// Empty when the adapter reports no columns for an empty result; the caller
/// then skips the comparison rather than guessing.
async fn probe_output_columns(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    target_ref: &str,
) -> Result<Vec<String>> {
    let body = rocky_core::incremental_filter::unfiltered_sql_for(&model_ir.sql, dialect);
    let result = warehouse
        .execute_query(&dialect.wrap_select_limited(&format!("\n{body}\n"), "_rocky_probe", "*", 0))
        .await
        .map_err(anyhow::Error::from)
        .with_context(|| {
            format!(
                "model '{}': reading its output columns for {target_ref} failed",
                model_ir.name
            )
        })?;
    Ok(result.columns)
}

/// Warehouse types for the model's new columns, read from a zero-row probe
/// table created next to the target and dropped right after.
async fn typed_added_columns(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    table: &TableRef,
    added: &[String],
) -> Result<Vec<ColumnInfo>> {
    // Unique per call, so it never names a user's table or a concurrent
    // run's probe.
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let probe = TableRef {
        catalog: table.catalog.clone(),
        schema: table.schema.clone(),
        table: format!(
            "{}__rocky_probe_{}_{nonce}",
            table.table,
            std::process::id()
        ),
    };
    let probe_ref = dialect
        .format_table_ref(&probe.catalog, &probe.schema, &probe.table)
        .map_err(anyhow::Error::from)?;
    let body = rocky_core::incremental_filter::unfiltered_sql_for(&model_ir.sql, dialect);
    let drop_sql = dialect.drop_table_sql(&probe_ref);
    warehouse
        .execute_statement(&dialect.create_table_as_new(
            &probe_ref,
            &dialect.wrap_select_limited(&format!("\n{body}\n"), "_rocky_probe", "*", 0),
        ))
        .await
        .map_err(anyhow::Error::from)
        .with_context(|| format!("creating the schema probe {probe_ref} failed"))?;
    let described = warehouse.describe_table(&probe).await;
    let dropped = warehouse.execute_statement(&drop_sql).await;
    let described = described
        .map_err(anyhow::Error::from)
        .with_context(|| format!("describing the schema probe {probe_ref} failed"))?;
    dropped
        .map_err(anyhow::Error::from)
        .with_context(|| format!("dropping the schema probe {probe_ref} failed"))?;
    added
        .iter()
        .map(|name| {
            described
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
                .cloned()
                .ok_or_else(|| {
                    anyhow::anyhow!("the schema probe {probe_ref} has no column '{name}'")
                })
        })
        .collect()
}

/// Case-insensitive difference between model output and target columns.
struct ColumnDiff {
    /// In the model, not in the target. Model order.
    added: Vec<String>,
    /// In the target, not in the model. Target order.
    removed: Vec<String>,
}

impl ColumnDiff {
    fn new(model: &[String], target: &[ColumnInfo]) -> Self {
        let added = model
            .iter()
            .filter(|m| !target.iter().any(|t| t.name.eq_ignore_ascii_case(m)))
            .cloned()
            .collect();
        let removed = target
            .iter()
            .filter(|t| !model.iter().any(|m| m.eq_ignore_ascii_case(&t.name)))
            .map(|t| t.name.clone())
            .collect();
        Self { added, removed }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type: "INTEGER".into(),
            nullable: true,
        }
    }

    /// The first run merges into the table it creates from the model, so the
    /// model's output columns are the stored spellings (#3201). DuckDB stands
    /// in for the warehouse; the SQL is PostgreSQL's.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_missing_target_takes_the_spelling_of_the_model_output() {
        use rocky_ir::{GovernanceConfig, TargetRef};

        let warehouse = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().unwrap();
        let dialect = rocky_postgres::dialect::PostgresDialect::new();
        let ir = ModelIr::transformation(
            TargetRef {
                catalog: String::new(),
                schema: "out".into(),
                table: "m".into(),
            },
            MaterializationStrategy::Merge {
                unique_key: vec!["id".into()],
                update_columns: ColumnSelection::Explicit(vec!["name".into(), "ts".into()]),
            },
            vec![],
            "SELECT 1 AS \"Id\", 'a' AS \"Name\", 2 AS ts".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        let spelled = spell_for_target(&ir, &warehouse, &dialect, "out.m")
            .await
            .unwrap();
        let MaterializationStrategy::Merge {
            unique_key,
            update_columns: ColumnSelection::Explicit(columns),
        } = &spelled.materialization
        else {
            panic!("still an explicit merge");
        };
        assert_eq!(unique_key, &[std::sync::Arc::<str>::from("\"Id\"")]);
        assert_eq!(
            columns.iter().map(AsRef::as_ref).collect::<Vec<&str>>(),
            ["\"Name\"", "ts"]
        );
    }

    /// Databricks and Spark keep `UPDATE SET *` and are not queried: the
    /// compiler's partial list must not replace the `*`. The adapter here
    /// would fail any query of the model, whose source does not exist.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_dialect_with_update_star_keeps_it_without_a_query() {
        use rocky_ir::{GovernanceConfig, TargetRef};

        let warehouse = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().unwrap();
        let databricks = rocky_databricks::dialect::DatabricksSqlDialect;
        let spark = rocky_spark::dialect::SparkDialect::default();
        let dialects: [&dyn SqlDialect; 2] = [&databricks, &spark];
        let strategies = [
            MaterializationStrategy::Merge {
                unique_key: vec!["id".into()],
                update_columns: ColumnSelection::All,
            },
            MaterializationStrategy::Incremental {
                timestamp_column: "updated_at".into(),
                unique_key: vec!["id".into()],
                lookback: None,
                filter_column: None,
            },
        ];
        for dialect in dialects {
            for strategy in &strategies {
                let mut ir = ModelIr::transformation(
                    TargetRef {
                        catalog: "cat".into(),
                        schema: "silver".into(),
                        table: "fct".into(),
                    },
                    strategy.clone(),
                    vec![],
                    "SELECT *, 1 AS flag FROM cat.raw.missing WHERE @incremental_filter".into(),
                    GovernanceConfig {
                        permissions_file: None,
                        auto_create_catalogs: false,
                        auto_create_schemas: false,
                    },
                    None,
                    None,
                );
                ir.typed_columns = vec![rocky_ir::TypedColumn {
                    name: "flag".into(),
                    data_type: rocky_ir::RockyType::Unknown,
                    nullable: true,
                }];
                let columns = merge_columns_ir(&ir, &warehouse, dialect, "cat.silver.fct")
                    .await
                    .unwrap()
                    .unwrap();
                let sql = match strategy {
                    MaterializationStrategy::Incremental { .. } => {
                        rocky_core::sql_gen::generate_incremental_transformation_sql(
                            &columns.ir,
                            dialect,
                            None,
                        )
                    }
                    _ => rocky_core::sql_gen::generate_transformation_sql(&columns.ir, dialect),
                }
                .unwrap()
                .join("\n");
                assert!(sql.contains("UPDATE SET *"), "{}: {sql}", dialect.name());
            }
        }
    }

    #[test]
    fn column_diff_is_case_insensitive_and_ordered() {
        let model = vec!["ID".to_string(), "amount".to_string(), "note".to_string()];
        let target = vec![col("id"), col("amount"), col("legacy")];
        let diff = ColumnDiff::new(&model, &target);
        assert_eq!(diff.added, vec!["note".to_string()]);
        assert_eq!(diff.removed, vec!["legacy".to_string()]);
    }

    /// The incremental-run SQL per warehouse: each dialect's MERGE wraps the
    /// same watermark-filtered body, and `lookback` uses that dialect's
    /// interval literal.
    #[test]
    fn incremental_sql_per_dialect() {
        use rocky_ir::{GovernanceConfig, IncrementalLookback, LookbackUnit, TargetRef};

        let mut ir = ModelIr::transformation(
            TargetRef {
                // BigQuery project ids need 6+ characters.
                catalog: "project123".into(),
                schema: "silver".into(),
                table: "fct".into(),
            },
            MaterializationStrategy::Incremental {
                timestamp_column: "updated_at".into(),
                unique_key: vec!["id".into()],
                lookback: Some(IncrementalLookback {
                    amount: 3,
                    unit: LookbackUnit::Day,
                }),
                filter_column: None,
            },
            vec![],
            "SELECT id, v, updated_at FROM cat.raw.t WHERE @incremental_filter".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        ir.typed_columns = ["id", "v", "updated_at"]
            .into_iter()
            .map(|name| rocky_ir::TypedColumn {
                name: name.into(),
                data_type: rocky_ir::RockyType::Unknown,
                nullable: true,
            })
            .collect();

        let cases: Vec<(Box<dyn SqlDialect>, &str)> = vec![
            (
                Box::new(rocky_databricks::dialect::DatabricksSqlDialect),
                "INTERVAL '3' DAY",
            ),
            (
                Box::new(rocky_snowflake::dialect::SnowflakeSqlDialect),
                "INTERVAL '3 DAY'",
            ),
            (
                Box::new(rocky_bigquery::dialect::BigQueryDialect),
                "INTERVAL 3 DAY",
            ),
        ];
        for (dialect, interval) in cases {
            let name = dialect.name();
            let target = dialect
                .format_table_ref("project123", "silver", "fct")
                .unwrap();
            let stmts = rocky_core::sql_gen::generate_transformation_sql(&ir, dialect.as_ref())
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(stmts.len(), 1, "{name}");
            let sql = &stmts[0];
            assert!(
                sql.starts_with(&format!("MERGE INTO {target}")),
                "{name}: {sql}"
            );
            assert!(
                sql.contains(&format!(
                    "(updated_at > (SELECT MAX(updated_at) - {interval} FROM {target}) \
                     OR NOT EXISTS (SELECT 1 FROM {target}))"
                )),
                "{name}: {sql}"
            );
            assert!(!sql.contains("@incremental_filter"), "{name}: {sql}");
        }
    }

    /// `--full-refresh` turns the skip gate off, so an unchanged model is
    /// rebuilt rather than reported as skipped.
    #[test]
    fn full_refresh_disables_the_skip_gate() {
        let mut gate = super::super::run::SkipGateConfig::off();
        gate.feature_enabled = true;
        assert!(gate.is_active());
        gate.full_refresh = true;
        assert!(!gate.is_active());
    }

    #[test]
    fn full_refresh_covers_only_incremental() {
        assert!(rebuilds_on_full_refresh(
            &MaterializationStrategy::Incremental {
                timestamp_column: "ts".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            }
        ));
        // merge/delete_insert SQL may select only recent rows.
        assert!(!rebuilds_on_full_refresh(
            &MaterializationStrategy::DeleteInsert {
                partition_by: vec!["d".into()],
            }
        ));
        assert!(!rebuilds_on_full_refresh(&MaterializationStrategy::Merge {
            unique_key: vec!["id".into()],
            update_columns: rocky_ir::ColumnSelection::All,
        }));
        assert!(!rebuilds_on_full_refresh(&MaterializationStrategy::View));
        assert!(!rebuilds_on_full_refresh(
            &MaterializationStrategy::FullRefresh
        ));
    }
}
