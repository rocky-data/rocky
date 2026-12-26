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
use rocky_core::incremental_filter::WatermarkSpelling;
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
    /// The watermark names the statements were written with.
    pub watermark: WatermarkSpelling,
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
    let mut added_columns = Vec::new();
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
        let target_order: Vec<&str> = target_columns
            .iter()
            .map(|c| c.name.as_str())
            .chain(diff.added.iter().map(String::as_str))
            .collect();
        if unique_key.is_empty() && !same_column_order(&target_order, &model_columns) {
            insert_columns = Some(model_columns.clone());
        }
        added_columns = diff.added;
    }

    let stored: Vec<String> = target_columns
        .into_iter()
        .map(|c| c.name)
        .chain(added_columns)
        .collect();
    // The keyed MERGE was spelled against the columns the target had before
    // the ALTER, so a new column has to be spelled again (#3276).
    let spelled;
    let model_ir = if needs_stored_spelling(model_ir, dialect) {
        spelled = with_stored_spelling(model_ir, &stored, dialect);
        &spelled
    } else {
        model_ir
    };
    let watermark =
        watermark_spelling(model_ir, warehouse, dialect, &stored, &model_columns).await?;
    let exec_stmts = rocky_core::sql_gen::generate_incremental_transformation_sql_spelled(
        model_ir,
        dialect,
        insert_columns.as_deref(),
        &watermark,
    )?;
    let max_column = watermark.max.as_deref().unwrap_or(timestamp_column);
    let prior_watermark = query_max(warehouse, &target_ref, timestamp_column, max_column).await?;
    Ok(Some(IncrementalRun {
        exec_stmts,
        prior_watermark,
        watermark,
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
}

/// Whether `dialect` has `UPDATE SET *` (Databricks, Spark). Rendering a MERGE
/// is how a dialect says so. Such a dialect also writes new rows with
/// `INSERT *`, also when `update_columns` is explicit.
pub(super) fn renders_update_star(
    dialect: &dyn SqlDialect,
    unique_key: &[std::sync::Arc<str>],
) -> bool {
    dialect
        .merge_into("t", "SELECT 1", unique_key, &ColumnSelection::All)
        .is_ok()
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

/// Whether the offline SQL for `model_ir` is a MERGE with `INSERT *`, which
/// `rocky run` renders only after a check the printed statement lacks. That is
/// every `merge` model, and a keyed `incremental`, on a dialect with
/// `UPDATE SET *`.
pub(super) fn offline_update_star(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> bool {
    let unique_key = match &model_ir.materialization {
        MaterializationStrategy::Merge { unique_key, .. } => Some(unique_key.as_ref()),
        _ => merge_all_unique_key(model_ir),
    };
    unique_key.is_some_and(|key| renders_update_star(dialect, key))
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
/// lacks, where an explicit list makes the warehouse reject the MERGE.
/// [`refuse_unstored_merge_columns`] keeps that failure.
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
/// With explicit `update_columns` the model's output columns are not known here.
/// They are read only when a configured name is not a stored column's exact
/// spelling: an exact name reads the output column of that same name, or the
/// server refuses the MERGE.
///
/// # Errors
///
/// A retryable describe failure, a failed zero-row query of the model, or two
/// output columns that reach one target column ([`refuse_shared_column`]).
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
    let named = merge_names(model_ir);
    let outputs = if merge_all_unique_key(model_ir).is_some() {
        model_ir
            .typed_columns
            .iter()
            .map(|c| c.name.clone())
            .collect()
    } else if named
        .iter()
        .any(|name| merge_name(name, &stored, dialect) != quoted(name))
    {
        probe_output_columns(model_ir, warehouse, dialect, target_ref).await?
    } else {
        Vec::new()
    };
    refuse_shared_column(model_ir, &outputs, &stored, dialect, target_ref)?;
    Ok(with_stored_spelling(model_ir, &stored, dialect))
}

/// [`with_stored_spelling`] for a read-only caller (`rocky estimate`), which
/// runs no model SQL: it describes the target and nothing else.
///
/// A target that cannot be described keeps the IR's own names. The `EXPLAIN`
/// that follows reports why, so the describe error is not returned. A run that
/// would refuse two columns reaching one ([`refuse_shared_column`]) is not
/// refused here.
pub(super) async fn spell_for_existing_target(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
) -> ModelIr {
    let table = TableRef {
        catalog: model_ir.target.catalog.clone(),
        schema: model_ir.target.schema.clone(),
        table: model_ir.target.table.clone(),
    };
    let stored: Vec<String> = match warehouse.describe_table(&table).await {
        Ok(columns) => columns.into_iter().map(|c| c.name).collect(),
        Err(error) => {
            tracing::debug!("describing the target failed: {error}");
            Vec::new()
        }
    };
    with_stored_spelling(model_ir, &stored, dialect)
}

/// The column names a MERGE for `model_ir` takes from its configuration: the
/// keys, and `update_columns` when it is explicit.
fn merge_names(model_ir: &ModelIr) -> Vec<&str> {
    let (keys, columns): (&[std::sync::Arc<str>], &[std::sync::Arc<str>]) =
        match &model_ir.materialization {
            MaterializationStrategy::Merge {
                unique_key,
                update_columns: ColumnSelection::Explicit(columns),
            } => (unique_key, columns),
            MaterializationStrategy::Merge {
                unique_key,
                update_columns: ColumnSelection::All,
            }
            | MaterializationStrategy::Incremental { unique_key, .. } => (unique_key, &[]),
            MaterializationStrategy::FullRefresh
            | MaterializationStrategy::View
            | MaterializationStrategy::MaterializedView
            | MaterializationStrategy::DynamicTable { .. }
            | MaterializationStrategy::TimeInterval { .. }
            | MaterializationStrategy::Ephemeral
            | MaterializationStrategy::DeleteInsert { .. }
            | MaterializationStrategy::Microbatch { .. }
            | MaterializationStrategy::ContentAddressed { .. }
            | MaterializationStrategy::Snapshot(..) => (&[], &[]),
        };
    keys.iter().chain(columns).map(AsRef::as_ref).collect()
}

/// `name` in double quotes, unless it already is.
fn quoted(name: &str) -> String {
    if name.len() > 1 && name.starts_with('"') && name.ends_with('"') {
        name.to_string()
    } else {
        format!("\"{name}\"")
    }
}

/// The quoted column that `name` becomes in the MERGE, for a dialect with
/// [`SqlDialect::needs_stored_column_spelling`]: the stored spelling, or the
/// lower-cased name.
fn merge_name(name: &str, stored: &[String], dialect: &dyn SqlDialect) -> String {
    let stored: Vec<&str> = stored.iter().map(String::as_str).collect();
    match dialect.stored_column_spelling(name, &stored) {
        Some(spelling) => quoted(&spelling),
        None if quoted(name) == name => name.to_string(),
        None => quoted(&name.to_ascii_lowercase()),
    }
}

/// The columns in `outputs` that a configured `name` can mean: the one spelled
/// exactly so, else the lower-cased one, else every one that differs in case.
fn outputs_meant_by<'a>(name: &str, outputs: &'a [String]) -> Vec<&'a str> {
    let exact = quoted(name);
    let folded = name.to_ascii_lowercase();
    if let Some(hit) = outputs
        .iter()
        .find(|o| quoted(o) == exact)
        .or_else(|| outputs.iter().find(|o| **o == folded))
    {
        return vec![hit];
    }
    outputs
        .iter()
        .filter(|o| o.eq_ignore_ascii_case(name))
        .map(String::as_str)
        .collect()
}

/// Refuses a MERGE that would write two of the source's columns to one target
/// column (#3201).
///
/// The target can hold `"Name"` and lack `"NAME"`. Both names then reach
/// `"Name"`, the MERGE lists it once, and the other column is never stored
/// while the run succeeds. `outputs` is the source's column names; empty when
/// they are not known. With explicit `update_columns`, only the columns the
/// configuration names count: leaving one out is the user's choice.
///
/// # Errors
///
/// Two of `outputs` reach one target column, and the MERGE uses the one that
/// is not stored under its own name.
fn refuse_shared_column(
    model_ir: &ModelIr,
    outputs: &[String],
    stored: &[String],
    dialect: &dyn SqlDialect,
    target_ref: &str,
) -> Result<()> {
    let used: Vec<&str> = if merge_all_unique_key(model_ir).is_some() {
        outputs.iter().map(String::as_str).collect()
    } else {
        merge_names(model_ir)
            .into_iter()
            .flat_map(|name| outputs_meant_by(name, outputs))
            .collect()
    };
    for lost in used {
        let reached = merge_name(lost, stored, dialect);
        if reached == quoted(lost) {
            continue;
        }
        if let Some(other) = outputs
            .iter()
            .find(|o| *o != lost && merge_name(o, stored, dialect) == reached)
        {
            anyhow::bail!(
                "columns \"{other}\" and \"{lost}\" would both be written to column {reached} of \
                 {target_ref}, so one of them would be lost. The target has no column stored as \
                 \"{lost}\". Add it to the table in the warehouse (ALTER TABLE {target_ref} ADD \
                 COLUMN \"{lost}\" <type>), or output only one of the two"
            );
        }
    }
    Ok(())
}

/// [`with_stored_spelling`] for a replication `merge`, whose explicit
/// `update_columns` are every column the copy selects.
///
/// # Errors
///
/// Two of those columns reach one target column ([`refuse_shared_column`]).
pub(super) fn spell_replication_merge(
    model_ir: &ModelIr,
    stored: &[String],
    dialect: &dyn SqlDialect,
    target_ref: &str,
) -> Result<ModelIr> {
    let outputs: Vec<String> = if let MaterializationStrategy::Merge {
        update_columns: ColumnSelection::Explicit(columns),
        ..
    } = &model_ir.materialization
    {
        columns.iter().map(ToString::to_string).collect()
    } else {
        // The source could not be described: PostgreSQL and Redshift refuse a
        // MERGE with no column list.
        Vec::new()
    };
    refuse_shared_column(model_ir, &outputs, stored, dialect, target_ref)?;
    Ok(with_stored_spelling(model_ir, stored, dialect))
}

/// `model_ir` with each MERGE column name (keys, `update_columns`, and the
/// typed columns `UPDATE SET` lists come from) in the spelling `dialect` needs
/// to reach the column among `stored`, the target's column names.
///
/// For SQL generation only: the recipe identity keeps the compiler's IR.
fn with_stored_spelling(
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

/// Refuses a `merge` that renders `INSERT *` when the existing target lacks a
/// column the model outputs, with or without `update_columns` (#3191, #3203).
///
/// `UPDATE SET *` and `INSERT *` can skip such a column: the MERGE succeeds and
/// the column is never stored (per the Databricks docs; not run live). An
/// explicit column list makes the warehouse reject the MERGE instead, so this
/// check keeps that failure.
///
/// `model_columns` is the zero-row query of the model, and `target_columns` the
/// existence probe's describe of the target. The compiler's typed list is not
/// enough: it can miss a column under a star, and can name an unaliased
/// expression differently from the warehouse. It is used only when the query
/// reports no column names, and then a passing check returns a warning.
///
/// Nested fields of a struct column are not compared.
///
/// # Errors
///
/// The target lacks a column the model outputs.
pub(super) fn refuse_unstored_merge_columns(
    model_ir: &ModelIr,
    model_columns: &[String],
    target_columns: &[ColumnInfo],
    target_ref: &str,
) -> Result<Option<String>> {
    let typed: Vec<String>;
    let outputs = if model_columns.is_empty() {
        typed = model_ir
            .typed_columns
            .iter()
            .map(|c| c.name.clone())
            .collect();
        &typed
    } else {
        model_columns
    };
    let missing = ColumnDiff::new(outputs, target_columns).added;
    if !missing.is_empty() {
        anyhow::bail!(
            "model '{}': the model outputs column(s) {} that the target {target_ref} lacks. \
             The MERGE can skip them, so their values are not stored. Add them to the table in \
             the warehouse (ALTER TABLE ... ADD COLUMN), also when automatic schema evolution \
             is on; `--full-refresh` does not rebuild a merge model",
            model_ir.name,
            missing.join(", ")
        )
    }
    Ok(model_columns.is_empty().then(|| {
        format!(
            "model '{}': the warehouse reported no column names for the model, so Rocky could \
             not check that the target {target_ref} holds every column. A MERGE can skip a \
             column the target lacks",
            model_ir.name
        )
    }))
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
/// check never fails the run. `probed` is the answer of that query when the
/// caller already ran it.
pub(super) async fn merge_stale_columns_note(
    model_ir: &ModelIr,
    target_columns: &[ColumnInfo],
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    target_ref: &str,
    probed: Option<Vec<String>>,
) -> Option<String> {
    let typed: Vec<String> = model_ir
        .typed_columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    if ColumnDiff::new(&typed, target_columns).removed.is_empty() {
        return None;
    }
    let answer = match probed {
        Some(columns) => Ok(columns),
        None => probe_output_columns(model_ir, warehouse, dialect, target_ref).await,
    };
    let model_columns = match answer {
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

/// `name` as `dialect` reaches the column among `stored`: the quoted stored
/// spelling when a bare name would miss it, else `name` as it is (#3276).
fn reaching(name: &str, stored: &[String], dialect: &dyn SqlDialect) -> Option<String> {
    let stored: Vec<&str> = stored.iter().map(String::as_str).collect();
    dialect.stored_column_spelling(name, &stored)
}

/// [`reaching`] for a watermark, which was written bare before #3276. A target
/// that holds the folded name keeps it bare, so a target with `ts`, or with
/// both `ts` and `"Ts"`, reads the column it read before.
fn watermark_reaching(name: &str, stored: &[String], dialect: &dyn SqlDialect) -> Option<String> {
    if stored.contains(&name.to_ascii_lowercase()) {
        return None;
    }
    reaching(name, stored, dialect)
}

/// The column `query_max` reads for the watermark `column` of `table`. A
/// target that cannot be described keeps the configured name, and the query
/// that follows reports why.
pub(super) async fn watermark_identifier(
    warehouse: &dyn WarehouseAdapter,
    table: &TableRef,
    column: &str,
) -> String {
    let dialect = warehouse.dialect();
    if !dialect.needs_stored_column_spelling() {
        return column.to_string();
    }
    let stored: Vec<String> = match warehouse.describe_table(table).await {
        Ok(columns) => columns.into_iter().map(|c| c.name).collect(),
        Err(error) => {
            tracing::debug!("describing the target failed: {error}");
            Vec::new()
        }
    };
    watermark_reaching(column, &stored, dialect).unwrap_or_else(|| column.to_string())
}

/// The statements `rocky estimate` explains for `model_ir`, with the watermark
/// of an `incremental` model spelled as the target stores it (#3276).
///
/// # Errors
///
/// The refusals of the SQL generation.
pub(super) async fn estimate_sql(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
) -> std::result::Result<Vec<String>, rocky_core::sql_gen::SqlGenError> {
    match watermark_spelling_for_estimate(model_ir, warehouse, dialect).await {
        Some(watermark) => rocky_core::sql_gen::generate_incremental_transformation_sql_spelled(
            model_ir, dialect, None, &watermark,
        ),
        None => rocky_core::sql_gen::generate_transformation_sql(model_ir, dialect),
    }
}

/// The watermark names for `rocky estimate`, which runs no model SQL: it
/// describes the target and nothing else. `None` when the model or dialect
/// needs none.
///
/// The model's output and input columns are not known here, so both sides take
/// the target's spelling. An `@incremental_filter` column the target does not
/// hold stays bare, and the `EXPLAIN` that follows reports a wrong name.
async fn watermark_spelling_for_estimate(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
) -> Option<WatermarkSpelling> {
    let MaterializationStrategy::Incremental {
        timestamp_column,
        filter_column,
        ..
    } = &model_ir.materialization
    else {
        return None;
    };
    if !dialect.needs_stored_column_spelling() {
        return None;
    }
    let table = TableRef {
        catalog: model_ir.target.catalog.clone(),
        schema: model_ir.target.schema.clone(),
        table: model_ir.target.table.clone(),
    };
    let stored: Vec<String> = match warehouse.describe_table(&table).await {
        Ok(columns) => columns.into_iter().map(|c| c.name).collect(),
        Err(error) => {
            tracing::debug!("describing the target failed: {error}");
            Vec::new()
        }
    };
    let max = watermark_reaching(timestamp_column, &stored, dialect);
    let compared = if !rocky_core::incremental_filter::has_placeholder(&model_ir.sql) {
        max.clone()
    } else if max.is_some() {
        // A bare `MAX(...)` means a bare filter too, as before.
        let filter = filter_column.as_deref().unwrap_or(timestamp_column);
        rocky_core::incremental_filter::validate_filter_column(filter)
            .ok()
            .and_then(|()| {
                let (qualifier, column) = split_qualifier(filter);
                reaching(column, &stored, dialect).map(|name| format!("{qualifier}{name}"))
            })
    } else {
        None
    };
    Some(WatermarkSpelling { max, compared })
}

/// `e.ts` as `("e.", "ts")`, `ts` as `("", "ts")`.
fn split_qualifier(filter: &str) -> (&str, &str) {
    let start = filter.rfind('.').map_or(0, |dot| dot + 1);
    filter.split_at(start)
}

/// The watermark names an incremental run has to write (#3276). Only
/// PostgreSQL and Redshift need any: they fold a bare name to lower case.
///
/// `MAX(...)` reads the target, so it takes the target's spelling. Without a
/// placeholder the comparison reads the model's output, so it takes the
/// output's spelling.
///
/// A name stays bare wherever the bare SQL worked before
/// ([`watermark_reaching`]).
///
/// An `@incremental_filter` column is an input column, whose spelling is not
/// known here. While `MAX(...)` stays bare, the filter stays bare too if the
/// server resolves it in the model's SQL. Otherwise the stored spelling, or a
/// `filter_column` with upper case as written, is used if the server resolves
/// that; else the name stays bare.
///
/// # Errors
///
/// A failure of a zero-row query that tries a spelling, unless the server says
/// the column does not exist.
async fn watermark_spelling(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    stored: &[String],
    model_columns: &[String],
) -> Result<WatermarkSpelling> {
    let MaterializationStrategy::Incremental {
        timestamp_column,
        filter_column,
        ..
    } = &model_ir.materialization
    else {
        return Ok(WatermarkSpelling::default());
    };
    if !dialect.needs_stored_column_spelling() {
        return Ok(WatermarkSpelling::default());
    }
    let max = watermark_reaching(timestamp_column, stored, dialect);
    if !rocky_core::incremental_filter::has_placeholder(&model_ir.sql) {
        let compared = watermark_reaching(timestamp_column, model_columns, dialect);
        return Ok(WatermarkSpelling { max, compared });
    }
    let filter = filter_column.as_deref().unwrap_or(timestamp_column);
    if rocky_core::incremental_filter::validate_filter_column(filter).is_err() {
        // SQL generation refuses it.
        return Ok(WatermarkSpelling {
            max,
            compared: None,
        });
    }
    let (qualifier, column) = split_qualifier(filter);
    // The target's spelling of the same name, else the configured spelling
    // when it has upper case: a `filter_column = "Ts"` names an input column
    // the target may not hold.
    let candidate = reaching(column, stored, dialect).or_else(|| {
        (column != column.to_ascii_lowercase()).then(|| dialect.quote_identifier(column))
    });
    let Some(candidate) = candidate else {
        return Ok(WatermarkSpelling {
            max,
            compared: None,
        });
    };
    // With a bare `MAX(...)` the old SQL ran wherever the input holds the
    // folded name. Keep that column, even next to a `"Ts"`.
    if max.is_none() && filter_resolves(model_ir, warehouse, dialect, filter).await? {
        return Ok(WatermarkSpelling {
            max,
            compared: None,
        });
    }
    let candidate = format!("{qualifier}{candidate}");
    let compared = filter_resolves(model_ir, warehouse, dialect, &candidate)
        .await?
        .then_some(candidate);
    Ok(WatermarkSpelling { max, compared })
}

/// Whether the server resolves `column` as the `@incremental_filter` column in
/// the model's SQL, tried with a zero-row query. The query writes the name as
/// the load does, so a reserved word is tested in quotes.
///
/// # Errors
///
/// Any failure other than an undefined column. A timeout or a lock says nothing
/// about the name. Reading it as "no" would move the filter to another column
/// than `MAX(...)` reads, and skip rows or load them twice.
async fn filter_resolves(
    model_ir: &ModelIr,
    warehouse: &dyn WarehouseAdapter,
    dialect: &dyn SqlDialect,
    column: &str,
) -> Result<bool> {
    let written = rocky_core::incremental_filter::quote_column_part(column, dialect);
    let body = rocky_core::incremental_filter::replace_placeholders(
        &model_ir.sql,
        &format!("({written} IS NOT NULL)"),
    );
    let probe = dialect.wrap_select_limited(&format!("\n{body}\n"), "_rocky_probe", "*", 0);
    match warehouse.execute_query(&probe).await {
        Ok(_) => Ok(true),
        Err(e) if warehouse.is_missing_column_error(&e) => Ok(false),
        Err(e) => Err(anyhow::Error::from(e).context(format!(
            "model '{}': testing whether its input has the filter column {written} failed",
            model_ir.name
        ))),
    }
}

/// The target's `MAX(<watermark>)` as text, `None` for an empty target.
/// `column` is the configured name; `identifier` is how the query writes it.
pub(super) async fn query_max(
    warehouse: &dyn WarehouseAdapter,
    target_ref: &str,
    column: &str,
    identifier: &str,
) -> Result<Option<String>> {
    rocky_sql::validation::validate_identifier(column)
        .with_context(|| format!("invalid watermark column '{column}'"))?;
    let result = warehouse
        .execute_query(&format!(
            "SELECT {} FROM {target_ref}",
            warehouse.dialect().max_aggregate(identifier)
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
/// Empty when the adapter reports no columns for an empty result. A caller must
/// not read that as a model with no columns.
pub(super) async fn probe_output_columns(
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
            // The one spelled the same first: ClickHouse can hold `id` and
            // `ID` side by side.
            described
                .iter()
                .find(|c| c.name == *name)
                .or_else(|| described.iter().find(|c| c.name.eq_ignore_ascii_case(name)))
                .cloned()
                .ok_or_else(|| {
                    anyhow::anyhow!("the schema probe {probe_ref} has no column '{name}'")
                })
        })
        .collect()
}

/// The difference between model output and target columns, by name.
struct ColumnDiff {
    /// In the model, not in the target. Model order.
    added: Vec<String>,
    /// In the target, not in the model. Target order.
    removed: Vec<String>,
}

impl ColumnDiff {
    /// Each target column pairs with one model column: first the one spelled
    /// the same, then one that differs only by ASCII case. So ClickHouse's
    /// `id` and `ID` count as two columns (#3264).
    fn new(model: &[String], target: &[ColumnInfo]) -> Self {
        let mut model_paired = vec![false; model.len()];
        let mut target_paired = vec![false; target.len()];
        for same in [str::eq as fn(&str, &str) -> bool, str::eq_ignore_ascii_case] {
            for (t, column) in target.iter().enumerate() {
                if target_paired[t] {
                    continue;
                }
                if let Some(m) =
                    (0..model.len()).find(|&m| !model_paired[m] && same(&model[m], &column.name))
                {
                    model_paired[m] = true;
                    target_paired[t] = true;
                }
            }
        }
        Self {
            added: model
                .iter()
                .enumerate()
                // A name the model repeats is one column to add, at most.
                .filter(|&(m, name)| !model_paired[m] && !model[..m].contains(name))
                .map(|(_, name)| name.clone())
                .collect(),
            removed: target
                .iter()
                .zip(target_paired)
                .filter(|(_, paired)| !paired)
                .map(|(t, _)| t.name.clone())
                .collect(),
        }
    }
}

/// Whether a positional `INSERT` writes each model column into the target
/// column of its name. Names compare ignoring ASCII case, but as spelled when
/// two model columns differ only by case: swapping those would swap their data.
fn same_column_order(target: &[&str], model: &[String]) -> bool {
    let has_case_twins = model.iter().enumerate().any(|(i, a)| {
        model[..i]
            .iter()
            .any(|b| a != b && a.eq_ignore_ascii_case(b))
    });
    target.len() == model.len()
        && target.iter().zip(model).all(|(t, m)| {
            if has_case_twins {
                t == m
            } else {
                t.eq_ignore_ascii_case(m)
            }
        })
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

    /// ClickHouse keeps `id` and `ID` apart (#3264).
    #[test]
    fn columns_that_differ_only_by_case_are_two_columns() {
        let model =
            |names: &[&str]| -> Vec<String> { names.iter().map(ToString::to_string).collect() };
        let diff = ColumnDiff::new(&model(&["id", "ID"]), &[col("id")]);
        assert_eq!((diff.added, diff.removed), (model(&["ID"]), model(&[])));
        let diff = ColumnDiff::new(&model(&["ID"]), &[col("id"), col("ID")]);
        assert_eq!((diff.added, diff.removed), (model(&[]), model(&["id"])));
        let diff = ColumnDiff::new(&model(&["id", "id"]), &[col("id")]);
        assert_eq!((diff.added, diff.removed), (model(&[]), model(&[])));
        // A warehouse that folds the case of what it describes.
        let diff = ColumnDiff::new(&model(&["Id"]), &[col("ID")]);
        assert_eq!((diff.added, diff.removed), (model(&[]), model(&[])));

        assert!(same_column_order(&["id", "ID"], &model(&["id", "ID"])));
        assert!(!same_column_order(&["id", "ID"], &model(&["ID", "id"])));
        assert!(same_column_order(&["ID", "SK"], &model(&["id", "sk"])));
        assert!(!same_column_order(&["id"], &model(&["id", "ID"])));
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

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(ToString::to_string).collect()
    }

    /// The key, `update_columns`, model outputs and stored columns of a merge.
    type MergeCase<'a> = (&'a str, &'a [&'a str], &'a [&'a str], &'a [&'a str]);

    /// [`refuse_shared_column`] for a `merge` on `key`; empty `update` means no
    /// `update_columns`.
    fn shared(key: &str, update: &[&str], outputs: &[&str], stored: &[&str]) -> Option<String> {
        use rocky_ir::{GovernanceConfig, TargetRef};

        let update_columns = if update.is_empty() {
            ColumnSelection::All
        } else {
            ColumnSelection::Explicit(update.iter().map(|c| (*c).into()).collect())
        };
        let ir = ModelIr::transformation(
            TargetRef {
                catalog: String::new(),
                schema: "out".into(),
                table: "m".into(),
            },
            MaterializationStrategy::Merge {
                unique_key: vec![key.into()],
                update_columns,
            },
            vec![],
            "SELECT 1".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        let dialect = rocky_postgres::dialect::PostgresDialect::new();
        refuse_shared_column(&ir, &names(outputs), &names(stored), &dialect, "out.m")
            .err()
            .map(|e| e.to_string())
    }

    /// Two output columns that reach one stored column are refused, and both
    /// are named (#3201).
    #[test]
    fn two_columns_that_reach_one_stored_column_are_refused() {
        let cases: &[MergeCase] = &[
            // The target stores one of the two, mixed case or lower case.
            ("id", &[], &["id", "Name", "NAME"], &["id", "Name"]),
            ("id", &[], &["id", "Name", "NAME"], &["id", "NAME"]),
            ("id", &[], &["id", "name", "Name"], &["id", "name"]),
            // The same with both, or only the lost one, in `update_columns`.
            (
                "id",
                &["Name", "NAME"],
                &["id", "Name", "NAME"],
                &["id", "Name"],
            ),
            ("id", &["NAME"], &["id", "Name", "NAME"], &["id", "Name"]),
            // A name that no output has exactly, and that could be either.
            ("id", &["nAME"], &["id", "Name", "NAME"], &["id", "Name"]),
            // The key names the lost column.
            ("ID", &["v"], &["id", "ID", "v"], &["id", "v"]),
        ];
        for (key, update, outputs, stored) in cases {
            let error = shared(key, update, outputs, stored)
                .unwrap_or_else(|| panic!("accepted {key} {update:?} {outputs:?} {stored:?}"));
            let twins = outputs
                .iter()
                .filter(|o| outputs.iter().any(|p| p != *o && p.eq_ignore_ascii_case(o)));
            for twin in twins {
                assert!(error.contains(&format!("\"{twin}\"")), "{twin}: {error}");
            }
        }
    }

    /// What must keep working: only a lost column is refused.
    #[test]
    fn columns_that_reach_their_own_stored_column_are_accepted() {
        let cases: &[MergeCase] = &[
            // Both are stored.
            ("id", &[], &["id", "Name", "NAME"], &["id", "Name", "NAME"]),
            // A key or column typed in another case than the only output.
            ("ID", &[], &["id", "name"], &["id", "name"]),
            ("ID", &["name", "NAME"], &["id", "name"], &["id", "name"]),
            ("id", &["name"], &["Id", "Name"], &["Id", "Name"]),
            // The unstored column is not in `update_columns`.
            ("id", &["Name"], &["id", "Name", "NAME"], &["id", "Name"]),
            // A bare name means the lower-cased output, as in SQL.
            ("id", &["NAME"], &["id", "name", "Name"], &["id", "name"]),
            // A name in quotes means exactly that column.
            ("\"Id\"", &["\"Name\""], &["Id", "Name"], &["Id", "Name"]),
        ];
        for (key, update, outputs, stored) in cases {
            assert_eq!(
                shared(key, update, outputs, stored),
                None,
                "{key} {update:?} {outputs:?} {stored:?}"
            );
        }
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

    /// A ClickHouse target that holds `id` and `updated_at`, for a model that
    /// outputs `id`, `ID` and `updated_at`.
    #[derive(Default)]
    struct CaseTwinWarehouse {
        dialect: rocky_clickhouse::dialect::ClickHouseDialect,
        statements: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl WarehouseAdapter for CaseTwinWarehouse {
        fn dialect(&self) -> &dyn SqlDialect {
            &self.dialect
        }

        async fn execute_statement(&self, sql: &str) -> rocky_core::traits::AdapterResult<()> {
            self.statements.lock().unwrap().push(sql.to_string());
            Ok(())
        }

        async fn execute_query(
            &self,
            _sql: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            Ok(rocky_core::traits::QueryResult {
                columns: ["id", "ID", "updated_at"].map(String::from).to_vec(),
                rows: Vec::new(),
            })
        }

        async fn describe_table(
            &self,
            table: &TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<ColumnInfo>> {
            let text = |name: &str| ColumnInfo {
                data_type: "String".into(),
                ..col(name)
            };
            Ok(if table.table.contains("__rocky_probe_") {
                vec![col("id"), text("ID"), col("updated_at")]
            } else {
                vec![col("id"), col("updated_at")]
            })
        }
    }

    /// `append_new_columns` adds the new twin, not the column the target
    /// already holds (#3264).
    #[tokio::test]
    async fn append_new_columns_adds_the_new_case_twin() {
        use rocky_ir::{GovernanceConfig, TargetRef};

        let strategy = MaterializationStrategy::Incremental {
            timestamp_column: "updated_at".into(),
            unique_key: vec![],
            lookback: None,
            filter_column: None,
        };
        let sql = "SELECT id, sk AS ID, updated_at FROM m.src WHERE @incremental_filter";
        let model = rocky_core::models::Model {
            config: toml::from_str(
                "name = \"fct\"\n\
                 [target]\ncatalog = \"c\"\nschema = \"m\"\ntable = \"fct\"\n\
                 [strategy]\ntype = \"incremental\"\ntimestamp_column = \"updated_at\"\n\
                 on_schema_change = \"append_new_columns\"\n",
            )
            .unwrap(),
            drop_existing_kind: None,
            sql: sql.into(),
            file_path: "fct.sql".into(),
            contract_path: None,
        };
        let ir = ModelIr::transformation(
            TargetRef {
                catalog: String::new(),
                schema: "m".into(),
                table: "fct".into(),
            },
            strategy,
            vec![],
            sql.into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        let warehouse = CaseTwinWarehouse::default();
        prepare(&model, &ir, &warehouse, &warehouse.dialect)
            .await
            .unwrap()
            .unwrap();

        let statements = warehouse.statements.lock().unwrap();
        let alters: Vec<&String> = statements
            .iter()
            .filter(|s| s.starts_with("ALTER TABLE"))
            .collect();
        assert_eq!(alters.len(), 1, "{statements:?}");
        assert!(alters[0].contains("ID"), "{alters:?}");
        assert!(alters[0].contains("String"), "{alters:?}");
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

        let cases: Vec<(Box<dyn SqlDialect>, &str, &str)> = vec![
            (
                Box::new(rocky_databricks::dialect::DatabricksSqlDialect),
                "INTERVAL '3' DAY",
                "`updated_at`",
            ),
            (
                Box::new(rocky_snowflake::dialect::SnowflakeSqlDialect),
                "INTERVAL '3 DAY'",
                "\"UPDATED_AT\"",
            ),
            (
                Box::new(rocky_bigquery::dialect::BigQueryDialect),
                "INTERVAL 3 DAY",
                "`updated_at`",
            ),
        ];
        for (dialect, interval, column) in cases {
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
                    "({column} > (SELECT MAX({column}) - {interval} FROM {target}) \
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

    use rocky_postgres::connector::PgError;

    /// A PostgreSQL-like warehouse for one `incremental` model. The model
    /// outputs `outputs`, the target holds `stored`. A query that names
    /// `missing` fails with `sqlstate`, by default an unknown column.
    #[derive(Default)]
    struct StoredCaseWarehouse {
        dialect: rocky_postgres::dialect::PostgresDialect,
        outputs: &'static [&'static str],
        stored: &'static [&'static str],
        missing: Option<&'static str>,
        sqlstate: Option<&'static str>,
        queries: std::sync::Mutex<Vec<String>>,
        statements: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl WarehouseAdapter for StoredCaseWarehouse {
        fn dialect(&self) -> &dyn SqlDialect {
            &self.dialect
        }

        fn is_missing_column_error(&self, error: &rocky_core::traits::AdapterError) -> bool {
            error
                .inner()
                .downcast_ref::<PgError>()
                .is_some_and(PgError::is_missing_column)
        }

        async fn execute_statement(&self, sql: &str) -> rocky_core::traits::AdapterResult<()> {
            self.statements.lock().unwrap().push(sql.to_string());
            Ok(())
        }

        async fn execute_query(
            &self,
            sql: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            self.queries.lock().unwrap().push(sql.to_string());
            if let Some(missing) = self.missing
                && sql.contains(missing)
            {
                return Err(rocky_core::traits::AdapterError::new(PgError::Query {
                    sqlstate: self.sqlstate.unwrap_or("42703").to_string(),
                    message: "refused".to_string(),
                    detail: None,
                    hint: None,
                }));
            }
            Ok(rocky_core::traits::QueryResult {
                columns: self.outputs.iter().map(ToString::to_string).collect(),
                rows: Vec::new(),
            })
        }

        async fn describe_table(
            &self,
            table: &TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<ColumnInfo>> {
            // The schema probe of the new columns holds the model's columns.
            let names = if table.table.contains("__rocky_probe") {
                self.outputs
            } else {
                self.stored
            };
            Ok(names
                .iter()
                .map(|name| ColumnInfo {
                    name: (*name).to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                })
                .collect())
        }
    }

    async fn prepare_on(warehouse: &StoredCaseWarehouse, strategy: &str, sql: &str) -> Vec<String> {
        try_prepare_on(warehouse, strategy, sql)
            .await
            .unwrap()
            .exec_stmts
    }

    async fn try_prepare_on(
        warehouse: &StoredCaseWarehouse,
        strategy: &str,
        sql: &str,
    ) -> Result<IncrementalRun> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("inc.toml"),
            format!(
                "name = \"inc\"\n\n[strategy]\ntype = \"incremental\"\n{strategy}\n\n\
                 [target]\ncatalog = \"\"\nschema = \"m\"\ntable = \"inc\"\n"
            ),
        )
        .unwrap();
        std::fs::write(dir.path().join("inc.sql"), sql).unwrap();
        let model = rocky_core::models::load_model_pair(
            &dir.path().join("inc.sql"),
            &dir.path().join("inc.toml"),
            None,
        )
        .unwrap();
        let mut model_ir = model.to_model_ir();
        model_ir.typed_columns = warehouse
            .outputs
            .iter()
            .map(|name| rocky_ir::TypedColumn {
                name: (*name).to_string(),
                data_type: rocky_ir::RockyType::Unknown,
                nullable: true,
            })
            .collect();
        prepare(&model, &model_ir, warehouse, &warehouse.dialect)
            .await
            .map(|run| run.expect("the target exists"))
    }

    /// #3276: `MAX(...)` and the comparison name the stored column.
    #[tokio::test]
    async fn a_mixed_case_watermark_is_written_as_stored() {
        for (strategy, sql, compared) in [
            (
                "timestamp_column = \"Ts\"",
                "SELECT * FROM src.e",
                "_rocky_incremental.\"Ts\" >",
            ),
            (
                "timestamp_column = \"Ts\"",
                "SELECT * FROM src.e WHERE @incremental_filter",
                "(\"Ts\" >",
            ),
            (
                "timestamp_column = \"Ts\"\nfilter_column = \"e.Ts\"",
                "SELECT * FROM src.e AS e WHERE @incremental_filter",
                "(e.\"Ts\" >",
            ),
        ] {
            let warehouse = StoredCaseWarehouse {
                outputs: &["id", "Ts"],
                stored: &["id", "Ts"],
                ..Default::default()
            };
            let statements = prepare_on(&warehouse, strategy, sql).await;
            assert!(statements[0].contains(compared), "{statements:?}");
            assert!(statements[0].contains("MAX(\"Ts\")"), "{statements:?}");
            let queries = warehouse.queries.lock().unwrap();
            assert!(
                queries.iter().any(|q| q.contains("MAX(\"Ts\")")),
                "{queries:?}"
            );
        }
    }

    /// #3276: the input column of `@incremental_filter` keeps its bare name
    /// when the server does not resolve the stored spelling there.
    #[tokio::test]
    async fn a_filter_column_the_input_lacks_stays_bare() {
        let warehouse = StoredCaseWarehouse {
            outputs: &["id", "Ts"],
            stored: &["id", "Ts"],
            missing: Some("\"Ts\" IS NOT NULL"),
            ..Default::default()
        };
        let statements = prepare_on(
            &warehouse,
            "timestamp_column = \"Ts\"",
            "SELECT id, ts AS \"Ts\" FROM src.e WHERE @incremental_filter",
        )
        .await;
        assert!(
            statements[0].contains("(\"ts\" > (SELECT MAX(\"Ts\")"),
            "{statements:?}"
        );
    }

    /// #3276: a name stays bare wherever the bare SQL worked before, and is
    /// quoted only where it did not.
    #[tokio::test]
    async fn a_watermark_that_resolved_bare_stays_bare() {
        // (target, input lacks, filter_column, MAX, filter)
        type Row = (
            &'static [&'static str],
            Option<&'static str>,
            &'static str,
            &'static str,
            &'static str,
        );
        let rows: [Row; 6] = [
            // The input holds `ts` and `"Ts"`.
            (&["id", "ts"], None, "", "MAX(\"ts\")", "(\"ts\" >"),
            // The target holds both; the input holds `ts` only.
            (
                &["id", "ts", "Ts"],
                Some("(\"Ts\" IS NOT NULL)"),
                "",
                "MAX(\"ts\")",
                "(\"ts\" >",
            ),
            // The mixed-case column of #3276.
            (&["id", "Ts"], None, "", "MAX(\"Ts\")", "(\"Ts\" >"),
            // A renamed input column.
            (
                &["id", "Ts"],
                Some("(\"Ts\" IS NOT NULL)"),
                "",
                "MAX(\"Ts\")",
                "(\"ts\" >",
            ),
            // `filter_column` names an input column the target lacks.
            (
                &["id", "ts"],
                Some("(\"ts\" IS NOT NULL)"),
                "Ts",
                "MAX(\"ts\")",
                "(\"Ts\" >",
            ),
            // The same, with a `ts` in the input too.
            (&["id", "ts"], None, "Ts", "MAX(\"ts\")", "(\"ts\" >"),
        ];
        for (stored, missing, filter_column, max, compared) in rows {
            let warehouse = StoredCaseWarehouse {
                // The model outputs what the target holds, so nothing drifts.
                outputs: stored,
                stored,
                missing,
                ..Default::default()
            };
            let mut strategy = "timestamp_column = \"Ts\"".to_string();
            if !filter_column.is_empty() {
                strategy.push_str(&format!("\nfilter_column = \"{filter_column}\""));
            }
            let statements = prepare_on(
                &warehouse,
                &strategy,
                "SELECT * FROM src.e WHERE @incremental_filter",
            )
            .await;
            assert!(
                statements[0].contains(compared),
                "{stored:?} {missing:?}: {statements:?}"
            );
            assert!(
                statements[0].contains(&format!("SELECT {max}")),
                "{stored:?} {missing:?}: {statements:?}"
            );
        }
    }

    /// #3276: only an undefined column moves the filter to another name. After
    /// any other failure of the zero-row query, the input may still hold it, so
    /// the run fails and tries no second name.
    #[tokio::test]
    async fn a_filter_test_that_fails_otherwise_stops_the_run() {
        for (stored, tested) in [
            (&["id", "ts"][..], "(\"ts\" IS NOT NULL)"),
            (&["id", "Ts"], "(\"Ts\" IS NOT NULL)"),
        ] {
            // Lock timeout, statement timeout, permission, ambiguous column,
            // syntax error, serialization failure.
            for sqlstate in ["55P03", "57014", "42501", "42702", "42601", "40001"] {
                let warehouse = StoredCaseWarehouse {
                    outputs: stored,
                    stored,
                    missing: Some(tested),
                    sqlstate: Some(sqlstate),
                    ..Default::default()
                };
                let error = try_prepare_on(
                    &warehouse,
                    "timestamp_column = \"Ts\"",
                    "SELECT * FROM src.e WHERE @incremental_filter",
                )
                .await
                .unwrap_err();
                assert!(
                    format!("{error:#}").contains("has the filter column"),
                    "{sqlstate}: {error:#}"
                );
                let queries = warehouse.queries.lock().unwrap();
                let tests = queries.iter().filter(|q| q.contains("IS NOT NULL"));
                assert_eq!(tests.count(), 1, "{sqlstate}: {queries:?}");
            }
        }
    }

    /// #3276: the zero-row query writes the name as the load does. Written
    /// without quotes, a reserved word is a syntax error there.
    #[tokio::test]
    async fn a_reserved_word_is_tested_as_the_load_writes_it() {
        for (strategy, tested) in [
            ("timestamp_column = \"Order\"", "(\"order\" IS NOT NULL)"),
            (
                "timestamp_column = \"Order\"\nfilter_column = \"e.Order\"",
                "(e.\"order\" IS NOT NULL)",
            ),
        ] {
            let warehouse = StoredCaseWarehouse {
                outputs: &["id", "order"],
                stored: &["id", "order"],
                missing: Some("Order IS NOT NULL"),
                sqlstate: Some("42601"),
                ..Default::default()
            };
            let statements = prepare_on(
                &warehouse,
                strategy,
                "SELECT * FROM src.e AS e WHERE @incremental_filter",
            )
            .await;
            assert!(
                statements[0].contains("\"order\" > (SELECT MAX(\"order\")"),
                "{statements:?}"
            );
            let queries = warehouse.queries.lock().unwrap();
            assert!(queries.iter().any(|q| q.contains(tested)), "{queries:?}");
        }
    }

    /// #3276: without a placeholder the comparison reads the output column,
    /// which stays bare when the output holds the folded name.
    #[tokio::test]
    async fn a_wrapped_watermark_that_resolved_bare_stays_bare() {
        let warehouse = StoredCaseWarehouse {
            outputs: &["id", "ts", "Ts"],
            stored: &["id", "ts", "Ts"],
            ..Default::default()
        };
        let statements = prepare_on(
            &warehouse,
            "timestamp_column = \"Ts\"",
            "SELECT * FROM src.e",
        )
        .await;
        assert!(
            statements[0].contains("_rocky_incremental.\"ts\" >"),
            "{statements:?}"
        );
        assert!(
            statements[0].contains("SELECT MAX(\"ts\")"),
            "{statements:?}"
        );
    }

    /// #3276: `rocky estimate` spells the watermark from the target alone.
    #[tokio::test]
    async fn an_estimate_spells_the_watermark_from_the_target() {
        for (stored, filter_column, compared) in [
            (&["id", "Ts"][..], None, "(\"Ts\" > (SELECT MAX(\"Ts\")"),
            (
                &["id", "Ts"],
                Some("e.Ts"),
                "(e.\"Ts\" > (SELECT MAX(\"Ts\")",
            ),
            (&["id", "ts", "Ts"], None, "(\"ts\" > (SELECT MAX(\"ts\")"),
        ] {
            let warehouse = StoredCaseWarehouse {
                stored,
                ..Default::default()
            };
            let ir = ModelIr::transformation(
                rocky_ir::TargetRef {
                    catalog: String::new(),
                    schema: "m".into(),
                    table: "inc".into(),
                },
                MaterializationStrategy::Incremental {
                    timestamp_column: "Ts".into(),
                    unique_key: Vec::new(),
                    lookback: None,
                    filter_column: filter_column.map(Into::into),
                },
                Vec::new(),
                "SELECT * FROM src.e AS e WHERE @incremental_filter".into(),
                rocky_ir::GovernanceConfig {
                    permissions_file: None,
                    auto_create_catalogs: false,
                    auto_create_schemas: false,
                },
                None,
                None,
            );
            let statements = estimate_sql(&ir, &warehouse, &warehouse.dialect)
                .await
                .unwrap();
            assert!(
                statements[0].contains(compared),
                "{stored:?}: {statements:?}"
            );
            assert!(warehouse.queries.lock().unwrap().is_empty());
        }
    }

    /// #3276: a new column is added as spelled, and the MERGE names it so.
    #[tokio::test]
    async fn a_new_mixed_case_column_is_added_and_merged_as_spelled() {
        let warehouse = StoredCaseWarehouse {
            outputs: &["id", "ts", "NewCol"],
            stored: &["id", "ts"],
            ..Default::default()
        };
        let statements = prepare_on(
            &warehouse,
            "timestamp_column = \"ts\"\nunique_key = [\"id\"]\n\
             on_schema_change = \"append_new_columns\"",
            "SELECT * FROM src.e WHERE @incremental_filter",
        )
        .await;
        let ran = warehouse.statements.lock().unwrap();
        assert!(
            ran.iter().any(|s| s.contains("ADD COLUMN \"NewCol\" text")),
            "{ran:?}"
        );
        assert!(
            statements[0].contains("\"NewCol\" = s.\"NewCol\""),
            "{statements:?}"
        );
    }

    /// #3276: an append that names its columns quotes the stored spelling.
    #[tokio::test]
    async fn a_named_append_writes_the_stored_spelling() {
        let warehouse = StoredCaseWarehouse {
            outputs: &["Name", "id", "ts"],
            stored: &["id", "ts", "Name"],
            ..Default::default()
        };
        let statements = prepare_on(
            &warehouse,
            "timestamp_column = \"ts\"",
            "SELECT * FROM src.e WHERE @incremental_filter",
        )
        .await;
        assert!(
            statements[0].contains("(\"Name\", \"id\", \"ts\")"),
            "{statements:?}"
        );
    }
}
