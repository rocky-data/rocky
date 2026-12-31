use rocky_sql::validation;
use thiserror::Error;

use crate::incremental_filter;
use crate::lakehouse::{self, LakehouseError};
use crate::traits::{AdapterError, CatalogKind, SqlDialect, TableReplace};
use rocky_ir::{
    ArchivePlanIr, ColumnSelection, CompactPlanIr, MaterializationStrategy, ModelIr,
    ModelIrVariant, PartitionWindow,
};

/// Build the canonical `expected X ModelIr for \`name\`, found <actual>` error
/// returned by every `generate_*` entry point when its variant guard rejects
/// the input. Centralising the template keeps the three regression tests in
/// this file's test module asserting one canonical string shape.
fn variant_mismatch(model_ir: &ModelIr, expected: &'static str) -> SqlGenError {
    SqlGenError::InvalidRequest(format!(
        "expected {expected} ModelIr for `{}`, found {}",
        model_ir.name,
        model_ir.variant()
    ))
}

/// Errors from SQL generation, including identifier validation and unsafe fragment detection.
#[derive(Error)]
pub enum SqlGenError {
    #[error("validation error: {0}")]
    Validation(#[from] validation::ValidationError),

    #[error("unsafe SQL fragment '{value}': {reason}")]
    UnsafeFragment { value: String, reason: String },

    #[error("merge strategy requires at least one unique_key column")]
    MergeNoKey,

    #[error(
        "time_interval plan is missing its PartitionWindow — the runtime must populate `window` per partition before calling generate_transformation_sql"
    )]
    MissingPartitionWindow,

    #[error("lakehouse DDL error: {0}")]
    Lakehouse(#[from] LakehouseError),

    /// An adapter-level error surfaced while composing SQL (e.g. identifier
    /// rejection from `SqlDialect::format_table_ref`). Keeping the source
    /// error in the chain preserves the offending identifier rather than
    /// stringifying it into an empty-`value` `UnsafeFragment`.
    #[error("dialect error: {0}")]
    Dialect(#[from] AdapterError),

    /// SQL generation was invoked with an incompatible plan or arguments —
    /// e.g. `MaterializationStrategy::DynamicTable` without a warehouse, or
    /// a `check`-strategy snapshot without any `check_column`s. Distinct
    /// from `UnsafeFragment`, which reports bad SQL content.
    #[error("invalid SQL generation request: {0}")]
    InvalidRequest(String),

    /// The staged replace of a full refresh could not be rendered
    /// (ADR-REPLACE).
    #[error(transparent)]
    Replace(Box<crate::replace::ReplaceError>),

    /// A Delta-Lake maintenance operation (`OPTIMIZE` / `VACUUM`) was
    /// requested against a dialect that doesn't render it. Raised by
    /// `compact_from_ir` / `archive_from_ir` so `rocky compact` /
    /// `rocky archive` fail fast with a clear known-limitation message
    /// rather than emitting Databricks-only SQL the warehouse rejects.
    #[error("maintenance operation '{operation}' is not supported for dialect '{dialect}'")]
    UnsupportedMaintenance {
        operation: &'static str,
        dialect: String,
    },
}

impl From<crate::replace::ReplaceError> for SqlGenError {
    fn from(e: crate::replace::ReplaceError) -> Self {
        Self::Replace(Box::new(e))
    }
}

/// `Debug` prints the rendered `Display` text. A derived `Debug` would print
/// the plaintext of every field and wrapped error (#1919).
impl std::fmt::Debug for SqlGenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::secret_registry::fmt_rendered_debug(f, "SqlGenError", self)
    }
}

/// Generates the SELECT SQL for a replication model using the given dialect.
///
/// `last_watermark` is the previous run's max source timestamp, read from
/// the embedded state store by the runner before SQL generation. The
/// dialect substitutes it as a warehouse-native timestamp literal inside the
/// WHERE clause. `None` is used on first runs or after
/// [`crate::state::StateStore::delete_watermark`]; the dialect falls back
/// to a `1970-01-01` sentinel so the full source is scanned.
///
/// The argument only applies to [`MaterializationStrategy::Incremental`];
/// other variants ignore it.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a replication-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_select_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Replication {
        return Err(variant_mismatch(model_ir, "Replication"));
    }
    let columns = model_ir
        .columns
        .as_ref()
        .expect("Replication variant guarantees `columns` is Some");
    let source = model_ir
        .source
        .as_ref()
        .expect("Replication variant guarantees `source` is Some");

    let select = dialect.select_clause(columns, &model_ir.metadata_columns)?;
    let source_ref = dialect.format_table_ref(&source.catalog, &source.schema, &source.table)?;

    let mut sql = format!("{select}\nFROM {source_ref}");

    if let MaterializationStrategy::Incremental {
        timestamp_column, ..
    } = &model_ir.materialization
    {
        let where_clause = dialect.watermark_where(timestamp_column, last_watermark)?;
        let _ = write!(sql, "\n{where_clause}");
    }

    Ok(sql)
}

/// Generates `INSERT INTO <target> SELECT ...` using the given dialect.
///
/// `last_watermark` is forwarded to [`generate_select_sql`] for the
/// incremental WHERE filter. See that function's docs for semantics.
///
/// `insert_columns` names the target columns, in SELECT order, when the
/// target's own order differs (#2468). Most dialects insert by position, and
/// schema drift appends a new source column after the metadata columns. With
/// `None` the INSERT stays positional.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a replication-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]),
/// and a validation error for an insert column that is not a plain
/// identifier.
pub fn generate_insert_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
    insert_columns: Option<&[String]>,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Replication {
        return Err(variant_mismatch(model_ir, "Replication"));
    }
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;
    let select = generate_select_sql(model_ir, dialect, last_watermark)?;
    replication_insert(model_ir, dialect, &target, &select, insert_columns)
}

/// `INSERT INTO <target> SELECT ...`, positional or with a named column list.
///
/// A metadata column in the list is spelled as the dialect's SELECT names it
/// ([`SqlDialect::metadata_column_ref`]). Every other column must be a plain
/// identifier, spelled as the source reports it
/// ([`SqlDialect::stored_column_identifier`]).
fn replication_insert(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    target: &str,
    select: &str,
    insert_columns: Option<&[String]>,
) -> Result<String, SqlGenError> {
    let Some(columns) = insert_columns else {
        return Ok(dialect.insert_into(target, select));
    };
    let mut rendered = Vec::with_capacity(columns.len());
    for column in columns {
        let metadata = model_ir
            .metadata_columns
            .iter()
            .find(|m| m.name() == column.as_str());
        match metadata {
            Some(m) => rendered.push(dialect.metadata_column_ref(m.name())),
            None => {
                validation::validate_identifier(column)?;
                rendered.push(dialect.stored_column_identifier(column));
            }
        }
    }
    Ok(dialect.insert_into_columns(target, &rendered, select))
}

/// Generates CREATE TABLE AS SELECT using the given dialect (full refresh).
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a replication-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_create_table_as_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    generate_replication_create_table_as_sql(model_ir, dialect, true)
}

/// Generates non-replacing CREATE TABLE AS SELECT for first-run bootstrap.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a replication-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_bootstrap_create_table_as_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    generate_replication_create_table_as_sql(model_ir, dialect, false)
}

fn generate_replication_create_table_as_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    replace: bool,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Replication {
        return Err(variant_mismatch(model_ir, "Replication"));
    }
    let columns = model_ir
        .columns
        .as_ref()
        .expect("Replication variant guarantees `columns` is Some");
    let source = model_ir
        .source
        .as_ref()
        .expect("Replication variant guarantees `source` is Some");

    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    let select_clause = dialect.select_clause(columns, &model_ir.metadata_columns)?;
    let source_ref = dialect.format_table_ref(&source.catalog, &source.schema, &source.table)?;
    let select = format!("{select_clause}\nFROM {source_ref}");

    Ok(if replace {
        dialect.create_table_as(&target, &select)
    } else {
        dialect.create_table_as_new(&target, &select)
    })
}

/// The pieces every held-back replication statement shares (#2376): the
/// SELECT list, the formatted source and target, and the timestamp column.
struct HeldBackParts<'a> {
    select_clause: String,
    source_ref: String,
    target_ref: String,
    timestamp_column: &'a str,
}

fn held_back_parts<'a>(
    model_ir: &'a ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<HeldBackParts<'a>, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Replication {
        return Err(variant_mismatch(model_ir, "Replication"));
    }
    let MaterializationStrategy::Incremental {
        timestamp_column, ..
    } = &model_ir.materialization
    else {
        return Err(SqlGenError::InvalidRequest(format!(
            "the newest-timestamp hold-back applies only to incremental replication; \
             `{}` is {:?}",
            model_ir.name, model_ir.materialization
        )));
    };
    let columns = model_ir
        .columns
        .as_ref()
        .expect("Replication variant guarantees `columns` is Some");
    let source = model_ir
        .source
        .as_ref()
        .expect("Replication variant guarantees `source` is Some");
    Ok(HeldBackParts {
        select_clause: dialect.select_clause(columns, &model_ir.metadata_columns)?,
        source_ref: dialect.format_table_ref(&source.catalog, &source.schema, &source.table)?,
        target_ref: dialect.format_table_ref(
            &model_ir.target.catalog,
            &model_ir.target.schema,
            &model_ir.target.table,
        )?,
        timestamp_column,
    })
}

/// The incremental replication INSERT with the newest source timestamp held
/// back (#2376): `INSERT INTO <target> SELECT ... FROM <source> WHERE ts >
/// <watermark> AND ts < <held_max>`.
///
/// `held_max` is `MAX(ts)` over the source, read once by the runner before
/// the copy. The rows AT that maximum wait for the next run, so a row that
/// lands later with the same timestamp is still copied: the next watermark
/// sits below it. [`generate_insert_sql`] stays the unbounded form that
/// `rocky plan` previews and that an empty or all-NULL source still runs.
///
/// `insert_columns` has the same meaning as in [`generate_insert_sql`].
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] unless `model_ir` is a
/// replication [`ModelIr`] with the `Incremental` strategy, and a
/// validation error for an insert column that is not a plain identifier.
pub fn generate_held_back_insert_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
    held_max: &chrono::DateTime<chrono::Utc>,
    insert_columns: Option<&[String]>,
) -> Result<String, SqlGenError> {
    let parts = held_back_parts(model_ir, dialect)?;
    let where_clause = dialect.watermark_where(parts.timestamp_column, last_watermark)?;
    let bound = dialect.watermark_hold_back(
        parts.timestamp_column,
        held_max,
        crate::traits::NullTimestamps::Exclude,
    )?;
    let select = format!(
        "{}\nFROM {}\n{where_clause} AND {bound}",
        parts.select_clause, parts.source_ref
    );
    replication_insert(
        model_ir,
        dialect,
        &parts.target_ref,
        &select,
        insert_columns,
    )
}

/// The replacing full copy of an incremental replication table with the
/// newest source timestamp held back (#2376): `CREATE OR REPLACE TABLE ...
/// WHERE (ts < <held_max> OR ts IS NULL)`.
///
/// For a target that exists but must be rebuilt: a drift drop-and-recreate,
/// or a missing watermark. The bound is required here too. Without it the
/// rebuild copies the newest batch, the next watermark equals its timestamp,
/// and a late row tied with it is skipped one run earlier. NULL-timestamp
/// rows are kept, as the unbounded copy keeps them.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] unless `model_ir` is a
/// replication [`ModelIr`] with the `Incremental` strategy.
pub fn generate_held_back_create_table_as_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    held_max: &chrono::DateTime<chrono::Utc>,
) -> Result<String, SqlGenError> {
    held_back_create_table_as(model_ir, dialect, held_max, true)
}

/// The non-replacing first-run copy of an incremental replication table
/// with the newest source timestamp held back (#2376). Same bound as
/// [`generate_held_back_create_table_as_sql`]; the first run holds back the
/// newest batch too.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] unless `model_ir` is a
/// replication [`ModelIr`] with the `Incremental` strategy.
pub fn generate_held_back_bootstrap_create_table_as_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    held_max: &chrono::DateTime<chrono::Utc>,
) -> Result<String, SqlGenError> {
    held_back_create_table_as(model_ir, dialect, held_max, false)
}

fn held_back_create_table_as(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    held_max: &chrono::DateTime<chrono::Utc>,
    replace: bool,
) -> Result<String, SqlGenError> {
    let parts = held_back_parts(model_ir, dialect)?;
    let bound = dialect.watermark_hold_back(
        parts.timestamp_column,
        held_max,
        crate::traits::NullTimestamps::Keep,
    )?;
    let select = format!(
        "{}\nFROM {}\nWHERE {bound}",
        parts.select_clause, parts.source_ref
    );
    Ok(if replace {
        dialect.create_table_as(&parts.target_ref, &select)
    } else {
        dialect.create_table_as_new(&parts.target_ref, &select)
    })
}

/// `SELECT COUNT(*) FROM <source> WHERE NOT (ts < <held_max>)`: the source
/// rows a held-back copy left for a later run (#2376). NULL-timestamp rows
/// are not counted; the held-back copy does not hold them back.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] unless `model_ir` is a
/// replication [`ModelIr`] with the `Incremental` strategy.
pub fn generate_held_back_count_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    held_max: &chrono::DateTime<chrono::Utc>,
) -> Result<String, SqlGenError> {
    let parts = held_back_parts(model_ir, dialect)?;
    let bound = dialect.watermark_hold_back(
        parts.timestamp_column,
        held_max,
        crate::traits::NullTimestamps::Exclude,
    )?;
    Ok(format!(
        "SELECT COUNT(*) FROM {} WHERE NOT ({bound})",
        parts.source_ref
    ))
}

/// `SELECT COUNT(*) FROM <source> WHERE (ts < <held_max> OR ts IS NULL)`:
/// the source side of the `row_count` check for a table copied with the
/// newest timestamp held back (#2376). It counts exactly the rows a
/// held-back copy lands, so the check stays strict.
///
/// # Errors
///
/// Returns [`SqlGenError::Dialect`] when the dialect rejects the table
/// reference or the column.
pub fn generate_held_back_source_row_count_sql(
    dialect: &dyn SqlDialect,
    source: &rocky_ir::TableRef,
    timestamp_column: &str,
    held_max: &chrono::DateTime<chrono::Utc>,
) -> Result<String, SqlGenError> {
    let source_ref = dialect.format_table_ref(&source.catalog, &source.schema, &source.table)?;
    let bound = dialect.watermark_hold_back(
        timestamp_column,
        held_max,
        crate::traits::NullTimestamps::Keep,
    )?;
    Ok(format!("SELECT COUNT(*) FROM {source_ref} WHERE {bound}"))
}

/// Generates a MERGE INTO statement using the given dialect.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a replication-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
/// Expand an implicit `ColumnSelection::All` for a `merge` to an explicit list
/// built from the model's typed output columns. Returns the selection unchanged
/// when it is already explicit or when `typed_columns` is empty (a partial
/// typecheck), so the dialect's own behavior — including Snowflake/DuckDB's and
/// BigQuery's clear "UPDATE SET * unsupported" error — still stands in that case.
fn resolve_merge_columns(
    update_columns: &ColumnSelection,
    typed_columns: &[rocky_ir::types::TypedColumn],
) -> ColumnSelection {
    match update_columns {
        ColumnSelection::All if !typed_columns.is_empty() => ColumnSelection::Explicit(
            typed_columns
                .iter()
                .map(|c| std::sync::Arc::from(c.name.as_str()))
                .collect(),
        ),
        _ => update_columns.clone(),
    }
}

pub fn generate_merge_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Replication {
        return Err(variant_mismatch(model_ir, "Replication"));
    }

    let (unique_key, update_columns) = match &model_ir.materialization {
        MaterializationStrategy::Merge {
            unique_key,
            update_columns,
        } => (unique_key, update_columns),
        _ => {
            return generate_create_table_as_sql(model_ir, dialect);
        }
    };

    let columns = model_ir
        .columns
        .as_ref()
        .expect("Replication variant guarantees `columns` is Some");
    let source = model_ir
        .source
        .as_ref()
        .expect("Replication variant guarantees `source` is Some");

    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    let select_clause = dialect.select_clause(columns, &model_ir.metadata_columns)?;
    let source_ref = dialect.format_table_ref(&source.catalog, &source.schema, &source.table)?;
    let select = format!("{select_clause}\nFROM {source_ref}");

    Ok(dialect.merge_into(&target, &select, unique_key, update_columns)?)
}

/// Generates transformation SQL using the given dialect.
///
/// Returns `Vec<String>` rather than `String` because some materialization
/// strategies (notably `time_interval`) decompose into multiple statements
/// that the runtime must execute in order. For single-statement strategies
/// (`FullRefresh`, `Incremental`, `Merge`, `View`, `MaterializedView`) the
/// vec contains exactly one entry; callers that need a single string can
/// pattern-match `&[only]` or call `.join("\n")` if cosmetic concatenation
/// is fine.
///
/// `DynamicTable` requires the warehouse name; this entry returns an
/// `InvalidRequest` for that strategy and points callers at
/// [`generate_transformation_sql_with_warehouse`] (or the direct
/// [`generate_dynamic_table_sql`]) for the wired-up path.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a transformation-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_transformation_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<Vec<String>, SqlGenError> {
    generate_transformation_sql_with_warehouse(model_ir, dialect, None)
}

/// Generates transformation SQL using the given dialect, with an optional
/// compute-warehouse name for Snowflake `DynamicTable` strategies.
///
/// Same as [`generate_transformation_sql`] for every other strategy.
/// `warehouse` is read from the adapter via
/// [`crate::traits::WarehouseAdapter::warehouse_name`] at the runner
/// dispatch site and passed through; non-Snowflake adapters return `None`
/// and `DynamicTable` falls through to the dialect's unsupported error.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a transformation-variant [`ModelIr`], or when `DynamicTable` is the
/// strategy but `warehouse` is `None`.
pub fn generate_transformation_sql_with_warehouse(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    warehouse: Option<&str>,
) -> Result<Vec<String>, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Transformation {
        return Err(variant_mismatch(model_ir, "Transformation"));
    }
    refuse_on_catalog_kind(model_ir, dialect)?;
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    // An attached Iceberg catalog (ADR-ICEBERG-DUCKDB D3): a full refresh is
    // one transaction that `WarehouseAdapter::overwrite_in_place` runs. The
    // plan shows its fixed statements; the column reconcile between `BEGIN`
    // and `DELETE` is decided at run time from the live table.
    if dialect.table_replace(&model_ir.target.catalog) == TableReplace::InPlaceOverwrite
        && matches!(
            model_ir.materialization,
            MaterializationStrategy::FullRefresh
        )
    {
        return Ok(in_place_overwrite_statements(
            dialect,
            &target,
            &model_ir.sql,
        ));
    }

    // Validate all source references
    for source in &model_ir.sources {
        dialect.format_table_ref(&source.catalog, &source.schema, &source.table)?;
    }

    // `[redshift]` table attributes shape a table's first CREATE. A view, a
    // materialized view or a dynamic table has no such CREATE here, and the
    // lakehouse DDL has its own grammar — refuse rather than drop them.
    // `[clickhouse]` likewise.
    if has_table_options(model_ir)
        && (model_ir.format.is_some()
            || matches!(
                model_ir.materialization,
                MaterializationStrategy::View
                    | MaterializationStrategy::MaterializedView
                    | MaterializationStrategy::DynamicTable { .. }
            ))
    {
        return Err(table_options_refused(model_ir));
    }

    // `FullRefresh` rebuilds the whole table every run, so it always emits a
    // format-aware CTAS here when a lakehouse `format` is set. The other
    // strategies that create a table on first run (Merge and DeleteInsert)
    // instead create it through
    // `generate_transformation_initial_ddl`: the runtime probes target
    // existence via `describe_table` and calls that helper when the target is
    // missing, so the declared `format` + `format_options` are honored from
    // the very first create (see `execute_one_plain_model` in
    // `rocky-cli/src/commands/run.rs`). `time_interval` first-run creates go
    // through `generate_time_interval_bootstrap_sql`, which is likewise
    // format-aware. This branch only handles FullRefresh's always-CTAS path.
    if let Some(ref format) = model_ir.format
        && matches!(
            model_ir.materialization,
            MaterializationStrategy::FullRefresh
        )
    {
        let opts = model_ir
            .format_options
            .as_ref()
            .cloned()
            .unwrap_or_default();
        return Ok(lakehouse::generate_lakehouse_ddl(
            format,
            &target,
            &model_ir.sql,
            &opts,
            dialect,
        )?);
    }

    match &model_ir.materialization {
        MaterializationStrategy::FullRefresh => {
            // A dialect with no atomic replace (Trino) gets the staged swap's
            // statements (ADR-REPLACE): build a stage, rename the old table
            // aside, rename the stage in, drop the old table. `rocky run`
            // executes the same swap through `StagedSwap::execute`, which adds
            // the probes and the rollback; each element here is one
            // statement, because Trino's REST API runs one per request.
            match full_refresh_swap(model_ir, dialect)? {
                Some(swap) => Ok(swap.statements()),
                None => Ok(vec![match ctas_with_table_options(
                    model_ir,
                    dialect,
                    &target,
                    &model_ir.sql,
                    true,
                )? {
                    Some(stmt) => stmt,
                    None => dialect.create_table_as(&target, &model_ir.sql),
                }]),
            }
        }
        MaterializationStrategy::Incremental { .. } => {
            // The incremental-run SQL: the model filtered to rows past the
            // target's own `MAX(<watermark>)`, appended or merged. With no
            // watermark this refuses (E037, #1990) instead of emitting the
            // unfiltered INSERT that would append every row again. The first
            // run goes through `generate_transformation_initial_ddl`.
            // Replication `incremental` goes through `generate_insert_sql`.
            generate_incremental_transformation_sql(model_ir, dialect, None)
        }
        MaterializationStrategy::Merge {
            unique_key,
            update_columns,
        } => {
            // Resolve an implicit `ColumnSelection::All` against the model's
            // typed output columns so every dialect receives an explicit column
            // list. BigQuery has no `UPDATE SET *` form and Snowflake/DuckDB
            // reject it; the replication path resolves `All` against the
            // discovered source schema, the transformation path against
            // `typed_columns`. Without this a transformation `merge` with no
            // explicit `update_columns` is broken on every adapter but Databricks.
            let resolved = resolve_merge_columns(update_columns, &model_ir.typed_columns);
            let stmt = dialect.merge_into(&target, &model_ir.sql, unique_key, &resolved)?;
            Ok(vec![stmt])
        }
        MaterializationStrategy::View => Ok(vec![generate_view_sql(model_ir, dialect)?]),
        MaterializationStrategy::MaterializedView => {
            Ok(vec![generate_materialized_view_sql(model_ir, dialect)?])
        }
        MaterializationStrategy::DynamicTable { target_lag } => match warehouse {
            Some(wh) => Ok(vec![generate_dynamic_table_sql(
                model_ir, target_lag, wh, dialect,
            )?]),
            None => Err(SqlGenError::InvalidRequest(
                "DynamicTable strategy requires a Snowflake compute warehouse — \
                 call generate_transformation_sql_with_warehouse(... , Some(<wh>)) \
                 or generate_dynamic_table_sql directly"
                    .to_string(),
            )),
        },
        MaterializationStrategy::TimeInterval {
            time_column,
            window,
            ..
        } => {
            // The runtime is responsible for populating `window` before calling
            // us; static planning leaves it None.
            let window = window.as_ref().ok_or(SqlGenError::MissingPartitionWindow)?;
            let filter = time_interval_partition_filter(time_column, window, dialect)?;

            let substituted = substitute_partition_placeholders_for(&model_ir.sql, window, &|ts| {
                dialect.timestamp_literal(ts)
            });

            Ok(dialect.insert_overwrite_partition(&target, &filter, &substituted)?)
        }
        MaterializationStrategy::Ephemeral => Err(ephemeral_refused(model_ir)),
        MaterializationStrategy::DeleteInsert { partition_by } => {
            // Validate partition columns
            for col in partition_by {
                validation::validate_identifier(col)?;
            }

            Ok(dialect.delete_insert_sql(&target, partition_by, &model_ir.sql))
        }
        MaterializationStrategy::Microbatch { .. } => {
            Err(microbatch_transformation_refused(model_ir))
        }
        MaterializationStrategy::ContentAddressed { .. } => {
            // Content-addressed materializations go through the
            // `rocky-iceberg::uniform_writer` library, not SQL generation.
            // The runtime detects this strategy in `rocky run` and routes
            // execution accordingly; sql_gen should never be reached.
            Err(SqlGenError::InvalidRequest(
                "ContentAddressed strategy is handled by the runtime via \
                 rocky-iceberg::uniform_writer; sql_gen does not emit SQL for it"
                    .to_string(),
            ))
        }
        MaterializationStrategy::Snapshot(spec) => {
            // Steady-state statements against an existing target. The runner
            // (`execute_snapshot_model` in rocky-cli) reads the column list
            // from the target itself; this preview path (`rocky plan`,
            // `emit-sql`) uses the compiler's typed output columns.
            // The compiler adds the metadata columns to a snapshot's typed
            // output; only the SELECT's own columns are source columns.
            let metadata = spec.meta_columns.written(spec.hard_deletes);
            let columns: Vec<String> = model_ir
                .typed_columns
                .iter()
                .map(|c| c.name.clone())
                .filter(|name| !metadata.iter().any(|m| m.eq_ignore_ascii_case(name)))
                .collect();
            crate::snapshot_model::preview_snapshot_model_sql(
                spec,
                &target,
                &model_ir.sql,
                dialect,
                &columns,
                chrono::Utc::now(),
            )
        }
    }
}

/// Generate a one-time bootstrap statement to create an empty target table
/// for a `time_interval` model.
///
/// The runtime calls this exactly once per model the first time the target
/// table doesn't exist (detected via `WarehouseAdapter::describe_table`).
/// We render the model SQL with `@start_date` and `@end_date` substituted
/// to the **same** sentinel timestamp (`'1900-01-01 00:00:00'`), which
/// makes the half-open `[start, end)` window empty — so the model's WHERE
/// clause filters out every upstream row, and we end up with a zero-row
/// table whose **schema** matches what the model would produce on a real
/// run. The rendered body is also wrapped in
/// `SELECT * FROM (<body>) AS __rocky_bootstrap WHERE 1 = 0`, so the table
/// is empty even when the placeholders filter nothing (#2233).
///
/// Wrapping the rendered body in `dialect.create_table_as_new` deliberately
/// uses non-replacing CREATE TABLE AS syntax. If the existence probe failed
/// for a reason other than a missing target, CREATE fails without erasing the
/// live table.
///
/// Once the table exists, subsequent partition runs use the regular
/// `insert_overwrite_partition` DELETE+INSERT cycle.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a transformation-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_time_interval_bootstrap_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Transformation {
        return Err(variant_mismatch(model_ir, "Transformation"));
    }
    // An `incremental` body has no `@start_date`/`@end_date` for the sentinel
    // window to empty; its first run goes through
    // `generate_transformation_initial_ddl` instead.
    if matches!(
        model_ir.materialization,
        MaterializationStrategy::Incremental { .. }
    ) {
        return Err(SqlGenError::InvalidRequest(format!(
            "model '{}': an `incremental` model has no time_interval bootstrap; its first \
             run is generate_transformation_initial_ddl",
            model_ir.name
        )));
    }
    // An `ephemeral` model must never get a table (#1996). Refused here too,
    // so a caller that skips the compile gate cannot create one.
    if matches!(model_ir.materialization, MaterializationStrategy::Ephemeral) {
        return Err(ephemeral_refused(model_ir));
    }
    if matches!(
        model_ir.materialization,
        MaterializationStrategy::Microbatch { .. }
    ) {
        return Err(microbatch_transformation_refused(model_ir));
    }
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    // Sentinel window: start == end → half-open [start, end) is empty.
    // The chosen timestamp is well before any real partition boundary so
    // the bootstrap can never accidentally include real data even if the
    // model's WHERE clause is malformed.
    let sentinel = chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(
        chrono::NaiveDateTime::parse_from_str("1900-01-01 00:00:00", "%Y-%m-%d %H:%M:%S")
            .expect("hardcoded sentinel parses"),
        chrono::Utc,
    );
    let bootstrap_window = PartitionWindow {
        key: "bootstrap".to_string(),
        start: sentinel,
        end: sentinel,
    };

    // The empty window empties the body only when the placeholders filter
    // its rows. Compile checks that (E024), but a caller can skip the
    // compile gate, so the bootstrap also wraps the body in `WHERE 1 = 0`:
    // it is empty by its shape, not only by its window (#2233). The newline
    // before `)` closes a trailing `--` comment in the body.
    let rendered = substitute_partition_placeholders_for(&model_ir.sql, &bootstrap_window, &|ts| {
        dialect.timestamp_literal(ts)
    });
    let rendered = rendered.trim().trim_end_matches(';');
    let body = format!("SELECT * FROM (\n{rendered}\n) AS __rocky_bootstrap WHERE 1 = 0");
    if has_table_options(model_ir) && model_ir.format.is_some() {
        return Err(table_options_refused(model_ir));
    }

    // When a lakehouse format is specified, the bootstrap table must be
    // created using format-specific DDL (e.g., USING DELTA / USING ICEBERG)
    // so the partitioning, clustering, and table properties are applied from
    // the very first creation.
    if let Some(ref format) = model_ir.format {
        let opts = model_ir
            .format_options
            .as_ref()
            .cloned()
            .unwrap_or_default();
        let stmts =
            lakehouse::generate_lakehouse_initial_ddl(format, &target, &body, &opts, dialect)?;
        // The lakehouse generator returns Vec<String>; join into a single
        // statement since the bootstrap function returns String.
        return Ok(stmts.join(";\n"));
    }

    if let Some(stmt) = ctas_with_table_options(model_ir, dialect, &target, &body, false)? {
        return Ok(stmt);
    }
    Ok(dialect.create_table_as_new(&target, &body))
}

/// Generates the initial DDL to create a target table with lakehouse format
/// for non-FullRefresh strategies.
///
/// Strategies like Incremental, Merge, DeleteInsert, and Microbatch need
/// the target table to exist before their first INSERT/MERGE run. When
/// `plan.format` is set, the runtime should call this function to create
/// the table using format-specific DDL (e.g., `CREATE TABLE ... USING DELTA`).
///
/// When `plan.format` is `None`, falls back to a plain
/// `dialect.create_table_as_new`. The body SQL is the plan's `sql` field, so
/// the table schema matches what the model would produce.
///
/// This is complementary to `generate_transformation_sql` — the runtime
/// calls this once on first run, then switches to the regular strategy
/// for subsequent runs.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a transformation-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_transformation_initial_ddl(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<Vec<String>, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Transformation {
        return Err(variant_mismatch(model_ir, "Transformation"));
    }
    // The bootstrap CTAS is the first load of an `incremental` model: every
    // `@incremental_filter` resolves to `TRUE`. With no watermark it is
    // refused (E037, #1990), so a caller that skips the compile gate cannot
    // create and load a table whose later runs would append everything again.
    let incremental_body;
    let body: &str = if matches!(
        model_ir.materialization,
        MaterializationStrategy::Incremental { .. }
    ) {
        incremental_body = incremental_filter::incremental_select(
            model_ir,
            dialect,
            incremental_filter::FilterMode::Unfiltered,
        )?;
        &incremental_body
    } else {
        &model_ir.sql
    };
    // Same for `ephemeral` (#1996): this DDL would give a model that must
    // never be materialized a physical table.
    if matches!(model_ir.materialization, MaterializationStrategy::Ephemeral) {
        return Err(ephemeral_refused(model_ir));
    }
    if matches!(
        model_ir.materialization,
        MaterializationStrategy::Microbatch { .. }
    ) {
        return Err(microbatch_transformation_refused(model_ir));
    }
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    // A snapshot's first load is every row as its first current version:
    // the model SELECT plus the SCD2 metadata columns.
    let body = match &model_ir.materialization {
        MaterializationStrategy::Snapshot(spec) => {
            crate::snapshot_model::generate_snapshot_bootstrap_select(
                spec,
                &model_ir.sql,
                dialect,
                chrono::Utc::now(),
            )?
        }
        // Exhaustive (no `_ =>`): a new strategy must decide its bootstrap body.
        MaterializationStrategy::FullRefresh
        | MaterializationStrategy::Incremental { .. }
        | MaterializationStrategy::Merge { .. }
        | MaterializationStrategy::View
        | MaterializationStrategy::MaterializedView
        | MaterializationStrategy::DynamicTable { .. }
        | MaterializationStrategy::TimeInterval { .. }
        | MaterializationStrategy::Ephemeral
        | MaterializationStrategy::DeleteInsert { .. }
        | MaterializationStrategy::Microbatch { .. }
        // Every other strategy keeps the body chosen above (for `incremental`,
        // the unfiltered first load with `@incremental_filter` as `TRUE`).
        | MaterializationStrategy::ContentAddressed { .. } => body.to_string(),
    };

    if has_table_options(model_ir) && model_ir.format.is_some() {
        return Err(table_options_refused(model_ir));
    }
    if let Some(ref format) = model_ir.format {
        let opts = model_ir
            .format_options
            .as_ref()
            .cloned()
            .unwrap_or_default();
        return Ok(lakehouse::generate_lakehouse_initial_ddl(
            format, &target, &body, &opts, dialect,
        )?);
    }

    if let Some(stmt) = ctas_with_table_options(model_ir, dialect, &target, &body, false)? {
        return Ok(vec![stmt]);
    }
    Ok(vec![dialect.create_table_as_new(&target, &body)])
}

/// The model's `[redshift]` table attributes, when it declares any.
fn redshift_table_options(model_ir: &ModelIr) -> Option<&rocky_ir::RedshiftTableOptions> {
    model_ir
        .format_options
        .as_ref()
        .and_then(|o| o.redshift.as_ref())
}

/// The model's `[clickhouse]` table attributes, when it declares any.
fn clickhouse_table_options(model_ir: &ModelIr) -> Option<&rocky_ir::ClickHouseTableOptions> {
    model_ir
        .format_options
        .as_ref()
        .and_then(|o| o.clickhouse.as_ref())
}

/// Whether the model declares warehouse table attributes (`[redshift]` or
/// `[clickhouse]`) that shape its table's `CREATE TABLE … AS`.
fn has_table_options(model_ir: &ModelIr) -> bool {
    redshift_table_options(model_ir).is_some() || clickhouse_table_options(model_ir).is_some()
}

/// The temporary table an in-place overwrite holds the model's rows in,
/// so a model that reads its own target sees the old rows.
pub const IN_PLACE_OVERWRITE_STAGE: &str = "temp.main.__rocky_overwrite";

/// The statements `rocky plan` shows for an in-place overwrite of `target`
/// (ADR-ICEBERG-DUCKDB D3), the same ones `rocky run` executes. `rocky run`
/// adds the column reconcile, decided from the live table, before the
/// `DELETE`. On a first build it runs `CREATE TABLE … AS` instead.
#[must_use]
pub fn in_place_overwrite_statements(
    dialect: &dyn SqlDialect,
    target: &str,
    select_sql: &str,
) -> Vec<String> {
    vec![
        "BEGIN TRANSACTION".to_string(),
        format!("CREATE OR REPLACE TEMP TABLE {IN_PLACE_OVERWRITE_STAGE} AS\n{select_sql}\n"),
        format!("DELETE FROM {target}"),
        dialect.insert_into(target, &format!("SELECT * FROM {IN_PLACE_OVERWRITE_STAGE}")),
        "COMMIT".to_string(),
    ]
}

/// Refuse, before any SQL runs, a model whose strategy Rocky does not write
/// to its target's kind of catalog ([`SqlDialect::catalog_kind`]). The error
/// names the strategy and the catalog.
///
/// - An attached Iceberg catalog takes `full_refresh` and an append
///   `incremental` only (ADR-ICEBERG-DUCKDB D4).
/// - An attached DuckLake catalog takes every table strategy except
///   `microbatch`, `snapshot` and `content_addressed`; it refuses views,
///   materialized views, dynamic tables and a lakehouse `format`
///   (ADR-DUCKLAKE D3).
///
/// A target catalog named like DuckLake's hidden metadata catalog
/// (`__ducklake_metadata_<alias>`) is refused on every dialect: writing
/// there would edit a lake's catalog tables.
///
/// # Errors
///
/// [`SqlGenError::InvalidRequest`] naming what is not supported.
pub fn refuse_on_catalog_kind(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<(), SqlGenError> {
    let catalog = &model_ir.target.catalog;
    let kind = dialect.catalog_kind(catalog);
    let (refused, supported): (Option<&str>, &str) = match kind {
        CatalogKind::Native => return Ok(()),
        CatalogKind::DuckLakeMetadata => {
            return Err(SqlGenError::InvalidRequest(format!(
                "model '{}': catalog '{catalog}' is {}",
                model_ir.name,
                kind.describe()
            )));
        }
        CatalogKind::IcebergRest => (
            iceberg_refusal(&model_ir.materialization),
            "full_refresh and append incremental only (ADR-ICEBERG-DUCKDB)",
        ),
        CatalogKind::DuckLake => (
            ducklake_refusal(&model_ir.materialization),
            "full_refresh, ephemeral, incremental, merge, delete_insert and time_interval \
             only (ADR-DUCKLAKE)",
        ),
    };
    let refused = refused.or_else(|| model_ir.format.is_some().then_some("a lakehouse `format`"));
    match refused {
        None => Ok(()),
        Some(what) => Err(SqlGenError::InvalidRequest(format!(
            "model '{}': {what} is not supported on catalog '{catalog}', {}; Rocky writes it \
             with {supported}",
            model_ir.name,
            kind.describe(),
        ))),
    }
}

/// What an attached Iceberg catalog does not take, or `None`.
fn iceberg_refusal(materialization: &MaterializationStrategy) -> Option<&'static str> {
    match materialization {
        MaterializationStrategy::FullRefresh | MaterializationStrategy::Ephemeral => None,
        MaterializationStrategy::Incremental {
            unique_key,
            lookback,
            ..
        } => {
            if !unique_key.is_empty() {
                Some("incremental with a unique_key (a merge)")
            } else if lookback.is_some() {
                Some("incremental with a lookback")
            } else {
                None
            }
        }
        MaterializationStrategy::Merge { .. } => Some("merge"),
        MaterializationStrategy::View => Some("view"),
        MaterializationStrategy::MaterializedView => Some("materialized_view"),
        MaterializationStrategy::DynamicTable { .. } => Some("dynamic_table"),
        MaterializationStrategy::TimeInterval { .. } => Some("time_interval"),
        MaterializationStrategy::DeleteInsert { .. } => Some("delete_insert"),
        MaterializationStrategy::Microbatch { .. } => Some("microbatch"),
        MaterializationStrategy::ContentAddressed { .. } => Some("content_addressed"),
        MaterializationStrategy::Snapshot(_) => Some("snapshot"),
    }
}

/// What an attached DuckLake catalog does not take, or `None`.
fn ducklake_refusal(materialization: &MaterializationStrategy) -> Option<&'static str> {
    match materialization {
        MaterializationStrategy::FullRefresh
        | MaterializationStrategy::Ephemeral
        | MaterializationStrategy::Incremental { .. }
        | MaterializationStrategy::Merge { .. }
        | MaterializationStrategy::DeleteInsert { .. }
        | MaterializationStrategy::TimeInterval { .. } => None,
        // A view stored in DuckLake binds its two-part names against the
        // lake, not the main database, so it can read another table than the
        // same SQL as a table model would (measured, ADR-DUCKLAKE D3).
        MaterializationStrategy::View => Some("view"),
        MaterializationStrategy::MaterializedView => Some("materialized_view"),
        MaterializationStrategy::DynamicTable { .. } => Some("dynamic_table"),
        MaterializationStrategy::Microbatch { .. } => Some("microbatch"),
        MaterializationStrategy::ContentAddressed { .. } => Some("content_addressed"),
        MaterializationStrategy::Snapshot(_) => Some("snapshot"),
    }
}

/// The staged swap a `FullRefresh` model's run takes on a dialect with no
/// atomic replace, or `None` when [`SqlDialect::table_replace`] is
/// [`TableReplace::Atomic`] for the target's catalog (ADR-REPLACE).
///
/// The stage is built with the model's table attributes and the
/// non-replacing CTAS form, so a leftover stage fails the build instead of
/// being overwritten.
///
/// # Errors
///
/// The target's name ends in a reserved suffix, or the dialect cannot
/// render the CTAS or a rename.
pub fn full_refresh_swap(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<Option<crate::replace::StagedSwap>, SqlGenError> {
    match dialect.table_replace(&model_ir.target.catalog) {
        // An in-place overwrite is not a swap: the runner hands the model's
        // query to `WarehouseAdapter::overwrite_in_place` instead.
        TableReplace::Atomic | TableReplace::InPlaceOverwrite => return Ok(None),
        TableReplace::StagedSwap => {}
    }
    let target = rocky_ir::TableRef {
        catalog: model_ir.target.catalog.clone(),
        schema: model_ir.target.schema.clone(),
        table: model_ir.target.table.clone(),
    };
    // The swap builds a plain CTAS, so a lakehouse `format` would be lost.
    // No staged-swap dialect renders lakehouse DDL today; refuse rather than
    // drop the declared format if one ever does.
    if model_ir.format.is_some() {
        return Err(SqlGenError::InvalidRequest(format!(
            "model '{}': a lakehouse `format` cannot be replaced by a staged swap on {}",
            model_ir.name,
            dialect.name()
        )));
    }
    let names = crate::replace::SwapNames::for_target(&target)?;
    let ctas = |table: &rocky_ir::TableRef| -> Result<String, SqlGenError> {
        let name = dialect.format_table_ref(&table.catalog, &table.schema, &table.table)?;
        Ok(
            match ctas_with_table_options(model_ir, dialect, &name, &model_ir.sql, false)? {
                Some(stmt) => stmt,
                None => dialect.create_table_as_new(&name, &model_ir.sql),
            },
        )
    };
    let build = ctas(&names.stage)?;
    let create = ctas(&names.target)?;
    Ok(Some(crate::replace::StagedSwap::new(
        dialect, names, build, create,
    )?))
}

/// The `CREATE TABLE … AS` carrying the model's warehouse table attributes,
/// through the dialect hook for each, or `None` when it declares neither.
/// A dialect without the hook refuses rather than dropping the attributes;
/// a model declaring both kinds is refused, since no warehouse takes both.
fn ctas_with_table_options(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    target: &str,
    body: &str,
    replace: bool,
) -> Result<Option<String>, SqlGenError> {
    match (
        redshift_table_options(model_ir),
        clickhouse_table_options(model_ir),
    ) {
        (Some(_), Some(_)) => Err(SqlGenError::InvalidRequest(format!(
            "model '{}': sets both `[redshift]` and `[clickhouse]` table options; a model \
             targets one warehouse, so keep only its block",
            model_ir.name
        ))),
        (Some(opts), None) => Ok(Some(
            dialect.create_table_as_with_redshift_options(target, body, opts, replace)?,
        )),
        (None, Some(opts)) => Ok(Some(
            dialect.create_table_as_with_clickhouse_options(target, body, opts, replace)?,
        )),
        (None, None) => Ok(None),
    }
}

/// The refusal for warehouse table attributes on a model with no plain
/// table CREATE to carry them.
fn table_options_refused(model_ir: &ModelIr) -> SqlGenError {
    if clickhouse_table_options(model_ir).is_some() {
        SqlGenError::InvalidRequest(format!(
            "model '{}': `[clickhouse]` table options (engine / order_by / partition_by) apply \
             only to a table created with CREATE TABLE AS — not to a view, materialized view, \
             dynamic table or a lakehouse `format` (E053)",
            model_ir.name
        ))
    } else {
        redshift_options_refused(model_ir)
    }
}

/// `[redshift]` table attributes on a model with no plain table CREATE to
/// carry them (a view / materialized view / dynamic table, or a lakehouse
/// `format`). `rocky compile` reports the same thing as E052.
fn redshift_options_refused(model_ir: &ModelIr) -> SqlGenError {
    SqlGenError::InvalidRequest(format!(
        "model '{}': `[redshift]` table options (dist_key / sort_key) apply only to a table \
         created with CREATE TABLE AS — not to a view, materialized view, dynamic table or a \
         lakehouse `format` (E052)",
        model_ir.name
    ))
}

/// The incremental-run statement of a transformation `incremental` model.
///
/// The body is the model filtered to rows past the target's
/// `MAX(<watermark>)` (see [`incremental_filter`]). With no `unique_key` it is
/// appended (`INSERT INTO`); with one it is upserted through the dialect's
/// `MERGE`, updating every typed output column.
///
/// `insert_columns` names the target columns of an append explicitly —
/// `INSERT INTO t (a, b) SELECT a, b FROM (<body>)` — which the runtime passes
/// when the model's column order no longer matches the target's, so a
/// positional insert cannot shift values into the wrong column. `None` keeps
/// the positional form.
///
/// # Errors
///
/// [`SqlGenError::InvalidRequest`] for a non-transformation IR, a
/// non-`Incremental` strategy, or a missing watermark (E037);
/// [`SqlGenError::UnsafeFragment`] / validation errors for a watermark,
/// key or column that is not a plain identifier.
pub fn generate_incremental_transformation_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    insert_columns: Option<&[String]>,
) -> Result<Vec<String>, SqlGenError> {
    generate_incremental_transformation_sql_spelled(
        model_ir,
        dialect,
        insert_columns,
        &incremental_filter::WatermarkSpelling::default(),
    )
}

/// [`generate_incremental_transformation_sql`] with the watermark names as the
/// warehouse stores them.
///
/// # Errors
///
/// The same refusals as [`generate_incremental_transformation_sql`].
pub fn generate_incremental_transformation_sql_spelled(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    insert_columns: Option<&[String]>,
    watermark: &incremental_filter::WatermarkSpelling,
) -> Result<Vec<String>, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Transformation {
        return Err(variant_mismatch(model_ir, "Transformation"));
    }
    let MaterializationStrategy::Incremental { unique_key, .. } = &model_ir.materialization else {
        return Err(SqlGenError::InvalidRequest(format!(
            "model '{}': generate_incremental_transformation_sql needs the incremental strategy",
            model_ir.name
        )));
    };
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;
    let body = incremental_filter::incremental_select_spelled(
        model_ir,
        dialect,
        incremental_filter::FilterMode::SinceTarget { target: &target },
        watermark,
    )?;
    if !unique_key.is_empty() {
        let resolved = resolve_merge_columns(&ColumnSelection::All, &model_ir.typed_columns);
        return Ok(vec![
            dialect.merge_into(&target, &body, unique_key, &resolved)?,
        ]);
    }
    match insert_columns {
        None => Ok(vec![dialect.insert_into(&target, &body)]),
        Some(columns) => {
            let mut rendered = Vec::with_capacity(columns.len());
            for column in columns {
                validation::validate_identifier(column)?;
                rendered.push(dialect.stored_column_identifier(column));
            }
            Ok(vec![dialect.insert_into_columns(&target, &rendered, &body)])
        }
    }
}

/// Loaded transformation microbatch models become time_interval before IR
/// construction. Refuse a hand-built legacy IR before it can append data.
fn microbatch_transformation_refused(model_ir: &ModelIr) -> SqlGenError {
    SqlGenError::InvalidRequest(format!(
        "model '{}': transformation `microbatch` must use the `time_interval` partition path \
         with `@start_date` and `@end_date` (E024)",
        model_ir.name
    ))
}

/// The refusal every transformation generator returns for `ephemeral`.
///
/// An ephemeral model has no statement of its own: `rocky compile` inlines
/// its SQL as a CTE into each model that reads it (`rocky-compiler`'s
/// `ephemeral.rs`), and `rocky run` skips the node. Reaching a generator with
/// one is a caller bug — the old behavior, an empty statement list, left a
/// consumer reading whatever physical table carried the name (#1996). So it
/// stays an error, and the message says where the model's SQL went.
fn ephemeral_refused(model_ir: &ModelIr) -> SqlGenError {
    SqlGenError::InvalidRequest(format!(
        "model '{}': `type = \"ephemeral\"` renders no statement of its own — it is inlined as \
         a CTE into each model that reads it, so there is nothing to build (E038 when selected \
         directly)",
        model_ir.name
    ))
}

/// The predicate that selects one `time_interval` partition's rows:
/// `<time_column> >= <start> AND <time_column> < <end>`.
///
/// The partition overwrite deletes (or replaces) exactly these rows, and
/// `rocky run`'s volume check counts the written partitions with the same
/// predicate, so the two can never disagree about a partition's rows.
///
/// # Errors
///
/// [`SqlGenError::UnsafeFragment`] when `time_column` is not a plain SQL
/// identifier.
pub fn time_interval_partition_filter(
    time_column: &str,
    window: &PartitionWindow,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    // SECURITY: time_column comes from user TOML — validate as a SQL
    // identifier before interpolating into the WHERE clause. The compiler
    // also runs this check at validate_time_interval_models time (E023), but
    // defense in depth: re-validate at the planning boundary so a buggy or
    // skipped compile pass can't get past us. Per repo CLAUDE.md: never use
    // format!() with untrusted input.
    validation::validate_identifier(time_column).map_err(|e| SqlGenError::UnsafeFragment {
        value: time_column.to_string(),
        reason: e.to_string(),
    })?;
    // Timestamps are formatted by chrono from a fixed format string — never
    // user input — into the dialect's literal (`'YYYY-MM-DD HH:MM:SS'` unless
    // overridden).
    Ok(format!(
        "{tc} >= {start} AND {tc} < {end}",
        tc = dialect.bare_column_identifier(time_column),
        start = dialect.timestamp_literal(&window.start),
        end = dialect.timestamp_literal(&window.end),
    ))
}

/// Substitute `@start_date` / `@end_date` placeholders in the model SQL with
/// quoted timestamp literals from the partition window.
///
/// The documented form is bare, but tolerate an already single-quoted
/// placeholder without adding a second pair of quotes.
fn substitute_partition_placeholders(sql: &str, window: &PartitionWindow) -> String {
    substitute_partition_placeholders_for(sql, window, &|ts| {
        format!("'{}'", ts.format("%Y-%m-%d %H:%M:%S"))
    })
}

/// [`substitute_partition_placeholders`] with each bound rendered by
/// `literal` (a dialect's [`SqlDialect::timestamp_literal`]).
fn substitute_partition_placeholders_for(
    sql: &str,
    window: &PartitionWindow,
    literal: &dyn Fn(&chrono::DateTime<chrono::Utc>) -> String,
) -> String {
    let start = literal(&window.start);
    let end = literal(&window.end);

    sql.replace("'@start_date'", &start)
        .replace("@start_date", &start)
        .replace("'@end_date'", &end)
        .replace("@end_date", &end)
}

/// The SQL `rocky test` runs for a model on the local engine (#2020).
///
/// A `time_interval` model's body carries `@start_date` / `@end_date`, which
/// only `rocky run` used to substitute. Local tests substitute the widest
/// window the local engine can hold, `0001-01-01 00:00:00` to
/// `9999-12-31 23:59:59`, so no fixture row is dropped by the window. An
/// `incremental` model runs as its first load: every `@incremental_filter`
/// becomes `TRUE`. Every other strategy runs its compiled SQL unchanged.
pub fn local_test_sql(model: &crate::models::Model) -> std::borrow::Cow<'_, str> {
    if incremental_filter::has_placeholder(&model.sql) {
        return std::borrow::Cow::Owned(incremental_filter::unfiltered_sql(&model.sql));
    }
    if !matches!(
        model.config.strategy,
        crate::models::StrategyConfig::TimeInterval { .. }
    ) {
        return std::borrow::Cow::Borrowed(&model.sql);
    }
    let bound = |s: &str| {
        chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(
            chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
                .expect("hardcoded local test bound parses"),
            chrono::Utc,
        )
    };
    let window = PartitionWindow {
        key: "local_test".to_string(),
        start: bound("0001-01-01 00:00:00"),
        end: bound("9999-12-31 23:59:59"),
    };
    std::borrow::Cow::Owned(substitute_partition_placeholders(&model.sql, &window))
}

/// Generates CREATE OR REPLACE VIEW SQL for a transformation model.
///
/// Delegates to the dialect's [`SqlDialect::view_ddl`] so per-warehouse
/// quirks can be expressed there; the default trait impl emits the
/// ANSI-portable form, which every Rocky-targeted warehouse accepts.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a transformation-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_view_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Transformation {
        return Err(variant_mismatch(model_ir, "Transformation"));
    }
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    Ok(dialect.view_ddl(&target, &model_ir.sql)?)
}

/// Generates CREATE MATERIALIZED VIEW SQL for a transformation model.
///
/// Delegates to the dialect's [`SqlDialect::materialized_view_ddl`] so
/// per-warehouse quirks (refresh-policy DDL, MV vs. streaming-table)
/// stay in the dialect. The default trait impl returns an unsupported
/// error — warehouses without an MV concept (DuckDB, Trino) surface that
/// at SQL-gen time rather than silently emitting wrong SQL.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a transformation-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_materialized_view_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Transformation {
        return Err(variant_mismatch(model_ir, "Transformation"));
    }
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    Ok(dialect.materialized_view_ddl(&target, &model_ir.sql)?)
}

/// Generates CREATE DYNAMIC TABLE SQL for a transformation model (Snowflake).
///
/// Delegates to the dialect's [`SqlDialect::dynamic_table_ddl`]. The
/// Snowflake adapter is the only one that overrides; others return a
/// clear unsupported error so misconfigured projects fail loud.
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a transformation-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
pub fn generate_dynamic_table_sql(
    model_ir: &ModelIr,
    target_lag: &str,
    warehouse: &str,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Transformation {
        return Err(variant_mismatch(model_ir, "Transformation"));
    }
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    Ok(dialect.dynamic_table_ddl(&target, &model_ir.sql, target_lag, warehouse)?)
}

/// Regenerate `(purpose, sql)` pairs for a `rocky compact` plan from its
/// typed IR.
///
/// This is the Phase C ("SQL as `.o` files") regeneration entry point for
/// the OPTIMIZE/VACUUM statement bundle. Today the CLI builds the SQL
/// inline at plan time; once the v2 persisted plan format lands (Cluster 3
/// C — C-5), the same SQL will be regenerated at apply time from the
/// persisted [`CompactPlanIr`].
///
/// The `dialect` gates emission: the OPTIMIZE/VACUUM grammar Rocky emits
/// today is Delta-Lake-on-Databricks-flavoured, so dialects that don't
/// advertise `supports_delta_maintenance()` are refused with
/// [`SqlGenError::UnsupportedMaintenance`] rather than receiving SQL their
/// warehouse rejects. When future dialect-specific variants land
/// (Snowflake / BigQuery / Iceberg have different OPTIMIZE / VACUUM
/// equivalents) the generator branches here on the dialect.
///
/// Returns the same `(purpose, sql)` shape the CLI's inline path uses, so
/// the equivalence test can assert byte-for-byte parity.
///
/// # Errors
///
/// Returns [`SqlGenError::UnsupportedMaintenance`] when the dialect can't
/// render `OPTIMIZE` / `VACUUM`, or [`SqlGenError::Validation`] when
/// `ir.target_table` contains a dot-separated segment that fails
/// SQL-identifier validation.
pub fn compact_from_ir(
    ir: &CompactPlanIr,
    dialect: &dyn SqlDialect,
) -> Result<Vec<(String, String)>, SqlGenError> {
    // OPTIMIZE / VACUUM are Delta-Lake-on-Databricks grammar. On any other
    // dialect they're rejected at parse time (Snowflake: `unexpected
    // 'OPTIMIZE'`; BigQuery has no equivalent), so refuse up front with a
    // clear known-limitation error instead of emitting SQL that fails at
    // the warehouse.
    if !dialect.supports_delta_maintenance() {
        return Err(SqlGenError::UnsupportedMaintenance {
            operation: "OPTIMIZE",
            dialect: dialect.name().to_string(),
        });
    }

    for part in ir.target_table.split('.') {
        validation::validate_identifier(part)?;
    }

    let target_size_mb = ir.target_size_mb.unwrap_or(256);
    let mut statements = Vec::with_capacity(2);

    // OPTIMIZE step. Z-ORDER columns are emitted only when populated to
    // preserve byte-identity with today's emission path (which never
    // populates them).
    let mut optimize_sql = format!(
        "OPTIMIZE {table} WHERE true\n  -- target file size: {target_size_mb}MB",
        table = ir.target_table,
    );
    if !ir.zorder_columns.is_empty() {
        for col in &ir.zorder_columns {
            validation::validate_identifier(col)?;
        }
        optimize_sql.push_str("\n  ZORDER BY (");
        let quoted: Vec<String> = ir
            .zorder_columns
            .iter()
            .map(|c| dialect.bare_column_identifier(c))
            .collect();
        optimize_sql.push_str(&quoted.join(", "));
        optimize_sql.push(')');
    }
    statements.push(("compact small files".to_string(), optimize_sql));

    // VACUUM step. Omitted entirely when `vacuum_retention_hours` is
    // `None`; today's CLI always populates `Some(168)`.
    if let Some(hours) = ir.vacuum_retention_hours {
        statements.push((
            "remove stale data files".to_string(),
            format!(
                "VACUUM {table} RETAIN {hours} HOURS",
                table = ir.target_table
            ),
        ));
    }

    Ok(statements)
}

/// Regenerate `(purpose, sql)` pairs for a `rocky archive` plan from
/// its typed IR.
///
/// This is the Phase C ("SQL as `.o` files") regeneration entry point
/// for the DELETE/VACUUM statement bundle. Today the CLI builds the
/// SQL inline at plan time; once the v2 persisted plan format lands
/// (Cluster 3 C — C-5), the same SQL will be regenerated at apply
/// time from the persisted [`ArchivePlanIr`].
///
/// The `dialect` gates emission: the DELETE/VACUUM grammar Rocky emits
/// today is Delta-Lake-on-Databricks-flavoured (`DATEADD` +
/// `RETAIN N HOURS`), so dialects that don't advertise
/// `supports_delta_maintenance()` are refused with
/// [`SqlGenError::UnsupportedMaintenance`] rather than receiving a
/// partially-executable bundle (the trailing VACUUM is Databricks-only
/// everywhere, and `DATEADD` is not a BigQuery function). Future
/// dialect-specific variants branch here on the dialect.
///
/// Returns the same `(purpose, sql)` shape the CLI's inline path
/// uses, so the equivalence test can assert byte-for-byte parity.
///
/// # Cutoff handling
///
/// Per the C-3 decision (option `a`), the emitted DELETE filter is
/// `<col> < DATEADD(DAY, -N, CURRENT_TIMESTAMP())` — *runtime* date
/// math, matching today's emission exactly. Plan-time cutoff
/// resolution (literal-timestamp emission keyed off
/// `cutoff_resolved_at`) is C-5 territory; introducing it here would
/// break byte-equivalence and force a fuzzy shape-only test.
///
/// # Errors
///
/// Returns [`SqlGenError::UnsupportedMaintenance`] when the dialect can't
/// render the archive (`DELETE`/`VACUUM`) bundle, or
/// [`SqlGenError::Validation`] when `ir.target_table` (when present)
/// contains a dot-separated segment that fails SQL-identifier validation,
/// or when `ir.partition_column` fails SQL-identifier validation.
pub fn archive_from_ir(
    ir: &ArchivePlanIr,
    dialect: &dyn SqlDialect,
) -> Result<Vec<(String, String)>, SqlGenError> {
    // The archive bundle is Delta-Lake-on-Databricks grammar: the trailing
    // VACUUM is Databricks-only on every dialect, and the DELETE filter's
    // `DATEADD(...)` is not a BigQuery function. Even where one half runs
    // (Snowflake executes the native `DATEADD` DELETE), the bundle can't
    // complete, so refuse up front with a clear known-limitation error
    // rather than emitting a partially-executable bundle. `VACUUM` is the
    // operation that's universally unsupported off Databricks, so it names
    // the limitation.
    if !dialect.supports_delta_maintenance() {
        return Err(SqlGenError::UnsupportedMaintenance {
            operation: "VACUUM",
            dialect: dialect.name().to_string(),
        });
    }

    // Resolve the SQL target. `None` reproduces today's degenerate
    // `*` wildcard emission — the inline CLI path emits the same
    // string when neither `--model` nor `--catalog` is supplied.
    let target = match &ir.target_table {
        Some(table) => {
            for part in table.split('.') {
                validation::validate_identifier(part)?;
            }
            table.clone()
        }
        None => "*".to_string(),
    };

    validation::validate_identifier(&ir.partition_column)?;

    let days = ir.older_than_days;
    let partition_column = &ir.partition_column;
    let mut statements = Vec::with_capacity(2);

    statements.push((
        format!("delete rows older than {days} days"),
        format!(
            "DELETE FROM {target}\n\
             WHERE {partition_column} < DATEADD(DAY, -{days}, CURRENT_TIMESTAMP())"
        ),
    ));

    // VACUUM step. Omitted entirely when `vacuum_retention_hours` is
    // `None`; today's CLI always populates `Some(0)`.
    if let Some(hours) = ir.vacuum_retention_hours {
        statements.push((
            "reclaim storage after deletion".to_string(),
            format!("VACUUM {target} RETAIN {hours} HOURS"),
        ));
    }

    Ok(statements)
}

/// Encodes `value` as a complete single-quoted string literal for `dialect`.
///
/// A convenience over [`rocky_sql::literal::encode_string_literal`] that asks
/// the dialect for its own lexer rule, so a caller that already holds a
/// `&dyn SqlDialect` never picks a rule by hand. The return value includes
/// the surrounding quotes.
///
/// This is a free function on purpose: a provided trait method could be
/// overridden into a third encoding, which is the failure this lane removes.
///
/// # Examples
///
/// ```
/// use rocky_core::sql_gen::string_literal;
/// use rocky_duckdb::dialect::DuckDbSqlDialect;
///
/// // DuckDB's lexer reads no backslash escapes, so a quote is doubled and a
/// // backslash stands for itself.
/// assert_eq!(string_literal(&DuckDbSqlDialect::plain(), "it's"), "'it''s'");
/// assert_eq!(string_literal(&DuckDbSqlDialect::plain(), r"C:\tmp"), r"'C:\tmp'");
/// ```
#[must_use]
pub fn string_literal(dialect: &dyn SqlDialect, value: &str) -> String {
    rocky_sql::literal::encode_string_literal(dialect.literal_escape(), value)
}

/// Validates a SQL type string for safety (no injection).
///
/// The rule itself lives in [`rocky_sql::validation::validate_sql_type`] so
/// that `rocky-ir`, which cannot depend on `rocky-core`, runs exactly the same
/// allowlist at the [`rocky_ir::MetadataColumn`] boundary. This wrapper only
/// re-wraps the error as a [`SqlGenError`] for the callers that already
/// propagate one; keep the body a single delegation so the two crates cannot
/// drift apart.
pub fn validate_sql_type(data_type: &str) -> Result<(), SqlGenError> {
    rocky_sql::validation::validate_sql_type(data_type).map_err(|e| SqlGenError::UnsafeFragment {
        value: data_type.to_string(),
        reason: e.to_string(),
    })
}

/// Validates a SQL literal value for safety (no injection).
pub fn validate_literal_value(value: &str) -> Result<(), SqlGenError> {
    if value == "NULL" {
        return Ok(());
    }
    if value.parse::<f64>().is_ok() {
        return Ok(());
    }
    // Simple quoted strings (no embedded quotes, no injection)
    if value.starts_with('\'')
        && value.ends_with('\'')
        && value.len() >= 2
        && !value[1..value.len() - 1].contains('\'')
        && !value.contains("--")
        && !value.contains(';')
    {
        return Ok(());
    }
    Err(SqlGenError::UnsafeFragment {
        value: value.to_string(),
        reason: "value must be NULL, a number, or a simple single-quoted string".to_string(),
    })
}

use std::fmt::Write;

/// Generates SCD Type 2 snapshot SQL using MERGE.
///
/// The generated SQL:
/// 1. Closes changed rows (sets `valid_to = CURRENT_TIMESTAMP`) for rows where
///    the `updated_at` column has changed.
/// 2. Inserts new versions with `valid_from = CURRENT_TIMESTAMP, valid_to = NULL`.
/// 3. Optionally invalidates hard-deleted rows (source rows that no longer exist).
///
/// # Errors
///
/// Returns [`SqlGenError::InvalidRequest`] when `model_ir` was not
/// a snapshot-variant [`ModelIr`] (see [`rocky_ir::ModelIrVariant`]).
/// `source_columns` is the projected source column list in warehouse spelling.
pub fn generate_snapshot_sql(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
    source_columns: &[String],
) -> Result<Vec<String>, SqlGenError> {
    if model_ir.variant() != ModelIrVariant::Snapshot {
        return Err(variant_mismatch(model_ir, "Snapshot"));
    }
    if let Some(reason) = dialect.snapshot_unsupported_reason() {
        return Err(SqlGenError::InvalidRequest(format!(
            "snapshot '{}' cannot run on {}: {reason}",
            model_ir.name,
            dialect.name()
        )));
    }
    let source_ref = model_ir
        .source
        .as_ref()
        .expect("Snapshot variant guarantees `source` is Some");
    let updated_at = model_ir
        .updated_at
        .as_ref()
        .expect("Snapshot variant guarantees `updated_at` is Some");

    let source =
        dialect.format_table_ref(&source_ref.catalog, &source_ref.schema, &source_ref.table)?;
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;

    if model_ir.unique_key.is_empty() {
        return Err(SqlGenError::MergeNoKey);
    }

    let keys = model_ir
        .unique_key
        .iter()
        .map(|key| dialect.snapshot_source_reference(key, source_columns))
        .collect::<Result<Vec<_>, _>>()?;
    let updated_at = dialect.snapshot_source_reference(updated_at, source_columns)?;

    let join_cond = keys
        .iter()
        .map(|k| format!("target.{k} = source.{k}"))
        .collect::<Vec<_>>()
        .join(" AND ");

    let mut stmts = Vec::new();

    // Statement 1: Create target table if it doesn't exist (bootstrap)
    // This adds the SCD2 columns (valid_from, valid_to) to the source schema.
    let bootstrap = format!(
        "CREATE TABLE IF NOT EXISTS {target} AS \
         SELECT *, CURRENT_TIMESTAMP AS valid_from, \
         CAST(NULL AS TIMESTAMP) AS valid_to \
         FROM {source} WHERE 1=0"
    );
    stmts.push(bootstrap);

    // Statement 2: Close changed rows (set valid_to) and insert new versions.
    // Change detection uses the dialect's NULL-safe inequality so rows
    // transitioning NULL ↔ value on the watermark column are still
    // captured — bare SQL `!=` returns NULL on either side being NULL,
    // which evaluates as false and silently drops the row.
    let change_predicate = dialect.null_safe_neq(
        &format!("source.{updated_at}"),
        &format!("target.{updated_at}"),
    );
    let insert_clause = dialect.snapshot_merge_insert(
        source_columns,
        &[
            ("valid_from", "CURRENT_TIMESTAMP"),
            ("valid_to", "CAST(NULL AS TIMESTAMP)"),
        ],
    )?;
    let (insert_names, insert_values) = dialect.snapshot_insert_columns(
        source_columns,
        &[
            ("valid_from", "CURRENT_TIMESTAMP"),
            ("valid_to", "CAST(NULL AS TIMESTAMP)"),
        ],
    )?;
    let merge = format!(
        "MERGE INTO {target} AS target \
         USING {source} AS source \
         ON {join_cond} AND target.valid_to IS NULL \
         WHEN MATCHED AND {change_predicate} THEN \
           UPDATE SET valid_to = CURRENT_TIMESTAMP \
         WHEN NOT MATCHED THEN \
           {insert_clause}",
    );
    stmts.push(merge);

    // Statement 3: Insert new versions for rows that were updated
    // (the MERGE above closed them, now insert the fresh version)
    let insert_new = format!(
        "INSERT INTO {target} ({columns}) \
         SELECT {values} \
         FROM {source} AS source \
         INNER JOIN {target} AS target \
         ON {join_cond} \
         WHERE target.valid_to = (\
           SELECT MAX(t2.valid_to) FROM {target} t2 \
           WHERE {self_join_cond}\
         ) \
         AND NOT EXISTS (\
           SELECT 1 FROM {target} AS existing \
           WHERE {existing_join_cond} AND existing.valid_to IS NULL\
         )",
        columns = insert_names.join(", "),
        values = insert_values.join(", "),
        self_join_cond = keys
            .iter()
            .map(|k| format!("t2.{k} = source.{k}"))
            .collect::<Vec<_>>()
            .join(" AND "),
        existing_join_cond = keys
            .iter()
            .map(|k| format!("existing.{k} = source.{k}"))
            .collect::<Vec<_>>()
            .join(" AND "),
    );
    stmts.push(insert_new);

    // Statement 4 (optional): Invalidate hard-deleted rows
    if model_ir.invalidate_hard_deletes {
        let (update_target, update_qualifier) = dialect.snapshot_update_target(&target);
        let update_join_cond = keys
            .iter()
            .map(|key| format!("{update_qualifier}.{key} = source.{key}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let set = "valid_to = CURRENT_TIMESTAMP";
        let invalidate = dialect
            .snapshot_close_absent_sql(
                &target,
                &source,
                &keys,
                set,
                &format!("{update_qualifier}.valid_to IS NULL"),
            )
            .unwrap_or_else(|| {
                format!(
                    "UPDATE {update_target} SET {set} \
                     WHERE valid_to IS NULL \
                     AND NOT EXISTS (\
                       SELECT 1 FROM {source} AS source \
                       WHERE {update_join_cond}\
                     )",
                )
            });
        stmts.push(invalidate);
    }

    Ok(stmts)
}

/// Generate transformation SQL for multiple plans in parallel using rayon.
///
/// Each model's SQL generation is independent, making this embarrassingly
/// parallel. At 50k models, this reduces SQL gen time from ~1.2s to <200ms.
pub fn generate_transformations_parallel(
    model_irs: &[ModelIr],
    dialect: &(dyn SqlDialect + Sync),
) -> Vec<Result<Vec<String>, SqlGenError>> {
    use rayon::prelude::*;
    model_irs
        .par_iter()
        .map(|model_ir| generate_transformation_sql(model_ir, dialect))
        .collect()
}

#[cfg(test)]
mod tests {

    /// The `Debug` output prints a resolved `${VAR}` value as `${NAME}` (#1919).
    #[test]
    fn sql_gen_error_debug_prints_a_resolved_value_as_its_name() {
        const SECRET: &str = "sqlgen-frag-1919-a7b8";
        crate::secret_registry::register_substitution("RV_SQLGEN_DBG", SECRET);
        let err = SqlGenError::UnsafeFragment {
            value: format!("{SECRET}; drop"),
            reason: "terminator".into(),
        };
        let debug = format!("{err:?}");
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_SQLGEN_DBG}"), "{debug}");
    }
    use crate::traits::{AdapterError, AdapterResult, SqlDialect};
    use rocky_ir::*;

    use super::*;

    /// Test dialect that mirrors Databricks behavior for rocky-core tests.
    /// This avoids a circular dependency on rocky-databricks.
    struct TestDialect;

    impl SqlDialect for TestDialect {
        fn watermark_hold_back(
            &self,
            timestamp_col: &str,
            held_max: &chrono::DateTime<chrono::Utc>,
            nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            rocky_sql::validation::validate_identifier(timestamp_col).map_err(AdapterError::new)?;
            let literal = format!("TIMESTAMP '{}'", held_max.format("%Y-%m-%d %H:%M:%S%.f"));
            Ok(crate::traits::hold_back_predicate(
                timestamp_col,
                &literal,
                nulls,
            ))
        }

        fn literal_escape(&self) -> crate::traits::LiteralEscape {
            crate::traits::LiteralEscape::Standard
        }

        fn name(&self) -> &'static str {
            "test"
        }

        // The lakehouse integration tests below exercise the
        // Databricks-flavoured `USING <format>` path, so this stand-in
        // advertises support for it.
        fn supports_lakehouse_format_ddl(&self) -> bool {
            true
        }

        fn format_table_ref(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
        ) -> AdapterResult<String> {
            rocky_sql::validation::format_table_ref(catalog, schema, table)
                .map_err(AdapterError::new)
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
                            rocky_sql::validation::validate_identifier(c)
                                .map_err(AdapterError::new)?;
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
                        rocky_sql::validation::validate_identifier(col)
                            .map_err(AdapterError::new)?;
                        if i > 0 {
                            sql.push_str(", ");
                        }
                        sql.push_str(col);
                    }
                }
            }
            for mc in metadata {
                rocky_sql::validation::validate_identifier(mc.name()).map_err(AdapterError::new)?;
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
            // Test dialect mirrors Databricks: single REPLACE WHERE statement.
            Ok(vec![format!(
                "INSERT INTO {target} REPLACE WHERE {partition_filter}\n{select_sql}"
            )])
        }

        fn materialized_view_ddl(&self, target: &str, select_sql: &str) -> AdapterResult<String> {
            // Mirror Databricks/Snowflake/BigQuery emitted form so the
            // in-crate sql_gen tests can byte-pin without depending on
            // the per-warehouse dialect crates.
            Ok(format!(
                "CREATE OR REPLACE MATERIALIZED VIEW {target} AS\n{select_sql}"
            ))
        }

        fn dynamic_table_ddl(
            &self,
            target: &str,
            select_sql: &str,
            target_lag: &str,
            warehouse: &str,
        ) -> AdapterResult<String> {
            // Same shape the Snowflake dialect emits — TestDialect
            // mirrors the cross-warehouse "happy path" for the sql_gen
            // dispatch tests. Validate target_lag with the same alphanumeric
            // + space allowlist the Snowflake dialect uses so injection
            // tests covering `generate_dynamic_table_sql` still trip.
            if target_lag.is_empty()
                || !target_lag
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == ' ')
            {
                return Err(AdapterError::msg(format!(
                    "invalid target_lag: {target_lag:?}"
                )));
            }
            rocky_sql::validation::validate_identifier(warehouse).map_err(AdapterError::new)?;
            Ok(format!(
                "CREATE OR REPLACE DYNAMIC TABLE {target}\n  \
                 TARGET_LAG = '{target_lag}'\n  \
                 WAREHOUSE = {warehouse}\nAS\n{select_sql}"
            ))
        }
    }

    fn dialect() -> TestDialect {
        TestDialect
    }

    fn sample_incremental_ir() -> ModelIr {
        ModelIr::replication(
            TargetRef {
                catalog: "acme_warehouse".into(),
                schema: "staging__us_west__shopify".into(),
                table: "orders".into(),
            },
            MaterializationStrategy::Incremental {
                timestamp_column: "_fivetran_synced".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            },
            SourceRef {
                catalog: "source_catalog".into(),
                schema: "src__acme__us_west__shopify".into(),
                table: "orders".into(),
            },
            ColumnSelection::All,
            vec![MetadataColumn::new("_loaded_by", "STRING", "NULL").unwrap()],
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: true,
                auto_create_schemas: true,
            },
        )
    }

    fn sample_full_refresh_ir() -> ModelIr {
        let mut ir = sample_incremental_ir();
        ir.materialization = MaterializationStrategy::FullRefresh;
        ir
    }

    #[test]
    fn test_incremental_select_no_prior_watermark_uses_sentinel() {
        // First run / post-`delete_watermark`: state has no entry, the
        // WHERE clause falls back to the 1970-01-01 sentinel so the
        // whole source is scanned.
        let sql = generate_select_sql(&sample_incremental_ir(), &dialect(), None).unwrap();

        assert!(sql.starts_with("SELECT *, CAST(NULL AS STRING) AS _loaded_by"));
        assert!(sql.contains("FROM source_catalog.src__acme__us_west__shopify.orders"));
        assert!(sql.contains("WHERE _fivetran_synced > TIMESTAMP '1970-01-01 00:00:00'"));
        // The target table reference must not appear in the WHERE clause
        // any more — source-side watermarks substitute a literal instead.
        assert!(
            !sql.contains("acme_warehouse.staging__us_west__shopify.orders"),
            "target table reference must not appear in source-side WHERE: {sql}"
        );
    }

    #[test]
    fn test_incremental_select_with_prior_watermark_substitutes_literal() {
        // Second run: the runner reads the previous run's max source
        // watermark from state and threads it in. The WHERE clause is a
        // single literal — no correlated subquery against target.
        use chrono::TimeZone;
        let prior = chrono::Utc.with_ymd_and_hms(2026, 4, 17, 9, 30, 0).unwrap();
        let sql = generate_select_sql(&sample_incremental_ir(), &dialect(), Some(&prior)).unwrap();

        assert!(sql.contains("WHERE _fivetran_synced > TIMESTAMP '2026-04-17 09:30:00'"));
        assert!(
            !sql.contains("SELECT COALESCE(MAX"),
            "source-side WHERE must not emit a correlated MAX subquery: {sql}"
        );
        assert!(
            !sql.contains("acme_warehouse.staging__us_west__shopify.orders"),
            "target table reference must not appear in source-side WHERE: {sql}"
        );
    }

    #[test]
    fn test_full_refresh_select() {
        let sql = generate_select_sql(&sample_full_refresh_ir(), &dialect(), None).unwrap();

        assert!(sql.starts_with("SELECT *, CAST(NULL AS STRING) AS _loaded_by"));
        assert!(sql.contains("FROM source_catalog"));
        assert!(!sql.contains("WHERE"));
    }

    #[test]
    fn test_insert_into_sql() {
        let sql = generate_insert_sql(&sample_incremental_ir(), &dialect(), None, None).unwrap();

        assert!(sql.starts_with("INSERT INTO acme_warehouse.staging__us_west__shopify.orders"));
        assert!(sql.contains("SELECT *, CAST(NULL AS STRING) AS _loaded_by"));
        // First run: no prior watermark → 1970-01-01 sentinel literal.
        assert!(sql.contains("WHERE _fivetran_synced > TIMESTAMP '1970-01-01 00:00:00'"));
    }

    /// #2468: with a column list, both inserts name the target columns in
    /// SELECT order instead of relying on position.
    #[test]
    fn test_insert_with_columns_names_target_columns() {
        let columns = vec![
            "id".to_string(),
            "region".to_string(),
            "_loaded_by".to_string(),
        ];
        let expected_head = "INSERT INTO acme_warehouse.staging__us_west__shopify.orders \
                             (\"id\", \"region\", \"_loaded_by\")\nSELECT \"id\", \"region\", \"_loaded_by\" FROM (\n\
                             SELECT *, CAST(NULL AS STRING) AS _loaded_by";
        let plain = generate_insert_sql(&sample_incremental_ir(), &dialect(), None, Some(&columns))
            .unwrap();
        assert!(plain.starts_with(expected_head), "{plain}");
        assert!(plain.ends_with(") AS _rocky_incoming"), "{plain}");
        let held = generate_held_back_insert_sql(
            &sample_incremental_ir(),
            &dialect(),
            None,
            &held_max(),
            Some(&columns),
        )
        .unwrap();
        assert!(held.starts_with(expected_head), "{held}");
        assert!(held.contains("AND _fivetran_synced < TIMESTAMP '2026-04-17 10:00:00'"));
        assert!(held.ends_with(") AS _rocky_incoming"), "{held}");
    }

    #[test]
    fn test_insert_with_columns_rejects_bad_identifier() {
        let columns = vec!["id; DROP TABLE x".to_string()];
        assert!(
            generate_insert_sql(&sample_incremental_ir(), &dialect(), None, Some(&columns))
                .is_err()
        );
    }

    #[test]
    fn test_create_table_as_sql() {
        let sql = generate_create_table_as_sql(&sample_incremental_ir(), &dialect()).unwrap();

        // CTAS always does full refresh (no WHERE clause)
        assert!(sql.starts_with(
            "CREATE OR REPLACE TABLE acme_warehouse.staging__us_west__shopify.orders AS"
        ));
        assert!(sql.contains("SELECT *, CAST(NULL AS STRING) AS _loaded_by"));
        assert!(!sql.contains("WHERE"));
    }

    fn held_max() -> chrono::DateTime<chrono::Utc> {
        use chrono::TimeZone;
        chrono::Utc.with_ymd_and_hms(2026, 4, 17, 10, 0, 0).unwrap()
    }

    /// #2376: the incremental INSERT copies `ts > watermark AND ts < held_max`.
    #[test]
    fn test_held_back_insert_bounds_both_sides() {
        use chrono::TimeZone;
        let prior = chrono::Utc.with_ymd_and_hms(2026, 4, 17, 9, 30, 0).unwrap();
        let sql = generate_held_back_insert_sql(
            &sample_incremental_ir(),
            &dialect(),
            Some(&prior),
            &held_max(),
            None,
        )
        .unwrap();
        assert!(sql.starts_with("INSERT INTO acme_warehouse.staging__us_west__shopify.orders"));
        assert!(
            sql.ends_with(
                "FROM source_catalog.src__acme__us_west__shopify.orders\n\
                 WHERE _fivetran_synced > TIMESTAMP '2026-04-17 09:30:00' \
                 AND _fivetran_synced < TIMESTAMP '2026-04-17 10:00:00'"
            ),
            "{sql}"
        );
    }

    /// #2376: the first-run and rebuild copies hold back the newest batch too,
    /// and keep NULL-timestamp rows as the unbounded copy does.
    #[test]
    fn test_held_back_create_table_as_bounds_the_copy_and_keeps_nulls() {
        let bounded_tail = "FROM source_catalog.src__acme__us_west__shopify.orders\n\
                            WHERE (_fivetran_synced < TIMESTAMP '2026-04-17 10:00:00' \
                            OR _fivetran_synced IS NULL)";
        let replacing = generate_held_back_create_table_as_sql(
            &sample_incremental_ir(),
            &dialect(),
            &held_max(),
        )
        .unwrap();
        let unbounded = generate_create_table_as_sql(&sample_incremental_ir(), &dialect()).unwrap();
        assert!(replacing.ends_with(bounded_tail), "{replacing}");
        assert!(replacing.starts_with(unbounded.as_str()), "{replacing}");

        let bootstrap = generate_held_back_bootstrap_create_table_as_sql(
            &sample_incremental_ir(),
            &dialect(),
            &held_max(),
        )
        .unwrap();
        let unbounded =
            generate_bootstrap_create_table_as_sql(&sample_incremental_ir(), &dialect()).unwrap();
        assert!(bootstrap.ends_with(bounded_tail), "{bootstrap}");
        assert!(bootstrap.starts_with(unbounded.as_str()), "{bootstrap}");
    }

    /// #2376: the held-back count negates only the hold-back predicate, and
    /// the row-count source side counts exactly what a held-back copy lands.
    #[test]
    fn test_held_back_count_and_source_row_count_sql() {
        assert_eq!(
            generate_held_back_count_sql(&sample_incremental_ir(), &dialect(), &held_max())
                .unwrap(),
            "SELECT COUNT(*) FROM source_catalog.src__acme__us_west__shopify.orders \
             WHERE NOT (_fivetran_synced < TIMESTAMP '2026-04-17 10:00:00')"
        );
        let source = rocky_ir::TableRef {
            catalog: "source_catalog".into(),
            schema: "src__acme__us_west__shopify".into(),
            table: "orders".into(),
        };
        assert_eq!(
            generate_held_back_source_row_count_sql(
                &dialect(),
                &source,
                "_fivetran_synced",
                &held_max()
            )
            .unwrap(),
            "SELECT COUNT(*) FROM source_catalog.src__acme__us_west__shopify.orders \
             WHERE (_fivetran_synced < TIMESTAMP '2026-04-17 10:00:00' \
             OR _fivetran_synced IS NULL)"
        );
    }

    /// #2376: the hold-back is for incremental replication only.
    #[test]
    fn test_held_back_sql_refuses_other_strategies() {
        let err = generate_held_back_insert_sql(
            &sample_full_refresh_ir(),
            &dialect(),
            None,
            &held_max(),
            None,
        )
        .unwrap_err();
        assert!(matches!(err, SqlGenError::InvalidRequest(_)), "{err}");
        assert!(
            generate_held_back_create_table_as_sql(
                &sample_full_refresh_ir(),
                &dialect(),
                &held_max()
            )
            .is_err()
        );
    }

    #[test]
    fn test_bootstrap_create_table_as_sql_never_replaces() {
        let sql =
            generate_bootstrap_create_table_as_sql(&sample_incremental_ir(), &dialect()).unwrap();

        assert!(sql.starts_with("CREATE TABLE acme_warehouse.staging__us_west__shopify.orders AS"));
        assert!(!sql.contains("OR REPLACE"));
        assert!(sql.contains("SELECT *, CAST(NULL AS STRING) AS _loaded_by"));
        assert!(!sql.contains("WHERE"));
    }

    #[test]
    fn test_explicit_columns() {
        let mut ir = sample_full_refresh_ir();
        ir.columns = Some(ColumnSelection::Explicit(vec![
            "id".into(),
            "name".into(),
            "status".into(),
        ]));
        ir.metadata_columns = vec![];
        let sql = generate_select_sql(&ir, &dialect(), None).unwrap();

        assert!(sql.starts_with("SELECT id, name, status"));
        assert!(!sql.contains("*"));
    }

    #[test]
    fn test_no_metadata_columns() {
        let mut ir = sample_full_refresh_ir();
        ir.metadata_columns = vec![];
        let sql = generate_select_sql(&ir, &dialect(), None).unwrap();

        assert_eq!(sql.lines().next().unwrap().trim(), "SELECT *");
        assert!(!sql.contains("CAST"));
    }

    #[test]
    fn test_multiple_metadata_columns() {
        let mut ir = sample_full_refresh_ir();
        ir.metadata_columns = vec![
            MetadataColumn::new("_loaded_by", "STRING", "NULL").unwrap(),
            MetadataColumn::new("load_id", "INT", "42").unwrap(),
        ];
        let sql = generate_select_sql(&ir, &dialect(), None).unwrap();

        assert!(sql.contains("CAST(NULL AS STRING) AS _loaded_by"));
        assert!(sql.contains("CAST(42 AS INT) AS load_id"));
    }

    #[test]
    fn test_rejects_unsafe_identifier_in_source() {
        let mut ir = sample_full_refresh_ir();
        ir.source = Some(SourceRef {
            catalog: "catalog; DROP TABLE".into(),
            schema: "schema".into(),
            table: "table".into(),
        });
        assert!(generate_select_sql(&ir, &dialect(), None).is_err());
    }

    #[test]
    fn test_rejects_unsafe_metadata_name() {
        let mut ir = sample_full_refresh_ir();
        ir.metadata_columns = vec![MetadataColumn::new_unchecked(
            "col; DROP TABLE",
            "STRING",
            "NULL",
        )];
        assert!(generate_select_sql(&ir, &dialect(), None).is_err());
    }

    #[test]
    fn test_rejects_unsafe_metadata_value() {
        let mut ir = sample_full_refresh_ir();
        ir.metadata_columns = vec![MetadataColumn::new_unchecked(
            "col",
            "STRING",
            "1; DROP TABLE users",
        )];
        // Metadata-value validation is NOT sql_gen's job. It happens at the
        // boundary (`rocky_ir::MetadataColumn::new`, which `new_unchecked`
        // deliberately bypasses here) and again in every shipping dialect's
        // `select_clause`. The stub dialect below validates nothing, so this
        // only pins that sql_gen itself stays a pass-through — the refusal
        // tests live in `rocky-ir` and in each adapter crate.
        let _ = generate_select_sql(&ir, &dialect(), None);
    }

    #[test]
    fn test_rejects_unsafe_data_type() {
        let mut ir = sample_full_refresh_ir();
        ir.metadata_columns = vec![MetadataColumn::new_unchecked(
            "col",
            "STRING); DROP TABLE users--",
            "NULL",
        )];
        // Same as above: data type validation is delegated to the dialect.
        let _ = generate_select_sql(&ir, &dialect(), None);
    }

    #[test]
    fn test_merge_select_is_full_scan() {
        let mut ir = sample_full_refresh_ir();
        ir.materialization = MaterializationStrategy::Merge {
            unique_key: vec!["id".into()],
            update_columns: ColumnSelection::All,
        };
        let sql = generate_select_sql(&ir, &dialect(), None).unwrap();
        assert!(!sql.contains("WHERE")); // merge SELECT is a full scan
    }

    #[test]
    fn resolve_merge_columns_expands_all_from_typed_columns() {
        use rocky_ir::types::{RockyType, TypedColumn};
        let typed = vec![
            TypedColumn {
                name: "id".into(),
                data_type: RockyType::Int64,
                nullable: false,
            },
            TypedColumn {
                name: "amount".into(),
                data_type: RockyType::Int64,
                nullable: true,
            },
        ];
        match resolve_merge_columns(&ColumnSelection::All, &typed) {
            ColumnSelection::Explicit(cols) => {
                assert_eq!(cols.len(), 2);
                assert_eq!(&*cols[0], "id");
                assert_eq!(&*cols[1], "amount");
            }
            ColumnSelection::All => panic!("All should have resolved to Explicit"),
        }
    }

    #[test]
    fn resolve_merge_columns_keeps_all_when_typed_empty() {
        // A partial typecheck (no columns) leaves `All`, so the dialect's own
        // clear error (Snowflake/DuckDB/BigQuery) still fires rather than a
        // silently-wrong empty column list.
        assert!(matches!(
            resolve_merge_columns(&ColumnSelection::All, &[]),
            ColumnSelection::All
        ));
    }

    #[test]
    fn resolve_merge_columns_leaves_explicit_untouched() {
        use rocky_ir::types::{RockyType, TypedColumn};
        let typed = vec![TypedColumn {
            name: "id".into(),
            data_type: RockyType::Int64,
            nullable: false,
        }];
        match resolve_merge_columns(&ColumnSelection::Explicit(vec!["x".into()]), &typed) {
            ColumnSelection::Explicit(cols) => assert_eq!(cols.len(), 1),
            ColumnSelection::All => panic!("Explicit must stay Explicit"),
        }
    }

    #[test]
    fn test_merge_sql() {
        let mut ir = sample_full_refresh_ir();
        ir.materialization = MaterializationStrategy::Merge {
            unique_key: vec!["id".into()],
            update_columns: ColumnSelection::All,
        };
        let sql = generate_merge_sql(&ir, &dialect()).unwrap();
        assert!(sql.contains("MERGE INTO"));
        assert!(sql.contains("ON t.id = s.id"));
        assert!(sql.contains("WHEN MATCHED THEN UPDATE SET *"));
        assert!(sql.contains("WHEN NOT MATCHED THEN INSERT *"));
    }

    #[test]
    fn test_merge_composite_key() {
        let mut ir = sample_full_refresh_ir();
        ir.materialization = MaterializationStrategy::Merge {
            unique_key: vec!["id".into(), "date".into()],
            update_columns: ColumnSelection::Explicit(vec!["status".into(), "amount".into()]),
        };
        let sql = generate_merge_sql(&ir, &dialect()).unwrap();
        assert!(sql.contains("ON t.id = s.id AND t.date = s.date"));
        assert!(sql.contains("UPDATE SET t.status = s.status, t.amount = s.amount"));
    }

    #[test]
    fn test_merge_no_key_fails() {
        let mut ir = sample_full_refresh_ir();
        ir.materialization = MaterializationStrategy::Merge {
            unique_key: vec![],
            update_columns: ColumnSelection::All,
        };
        // The dialect returns an error for empty keys, which sql_gen maps to UnsafeFragment
        assert!(generate_merge_sql(&ir, &dialect()).is_err());
    }

    #[test]
    fn test_transformation_full_refresh() {
        let ir = ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "dim_accounts".into(),
            },
            MaterializationStrategy::FullRefresh,
            vec![SourceRef {
                catalog: "cat".into(),
                schema: "sch".into(),
                table: "src".into(),
            }],
            "SELECT id, name, email FROM cat.sch.src WHERE active = true".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        let stmts = generate_transformation_sql(&ir, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(sql.starts_with("CREATE OR REPLACE TABLE cat.silver.dim_accounts AS"));
        assert!(sql.contains("WHERE active = true"));
    }

    /// #1996: an ephemeral model is not materialized and nothing inlines it
    /// into a consumer, so the generator refuses it rather than returning an
    /// empty statement list. Callers that skip the compile gate (`rocky
    /// plan`, `rocky estimate`) then report the refusal instead of silently
    /// leaving the model out of the preview.
    #[test]
    fn test_ephemeral_is_refused() {
        let ir = ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "stg_orders".into(),
            },
            MaterializationStrategy::Ephemeral,
            vec![],
            "SELECT * FROM cat.sch.raw_orders".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        // Every public transformation entry refuses it, not just the
        // dispatcher: a caller that skips the compile gate must not be able
        // to create the table either.
        let errors: Vec<SqlGenError> = vec![
            generate_transformation_sql(&ir, &dialect())
                .expect_err("an ephemeral model must not produce SQL"),
            generate_transformation_initial_ddl(&ir, &dialect())
                .expect_err("an ephemeral model must not get initial DDL"),
            generate_time_interval_bootstrap_sql(&ir, &dialect())
                .expect_err("an ephemeral model must not bootstrap a table"),
        ];
        for err in errors {
            let msg = err.to_string();
            assert!(matches!(err, SqlGenError::InvalidRequest(_)), "{msg}");
            assert!(msg.contains("stg_orders"), "the model is named: {msg}");
            assert!(msg.contains("E038") && msg.contains("inlined"), "{msg}");
        }
    }

    /// #1990: a transformation `incremental` model has no watermark to apply,
    /// so the only SQL it could produce is an unfiltered INSERT that appends
    /// the whole result on every run. Without a watermark the generator
    /// refuses it (E037), so callers
    /// that skip the compile gate (`rocky plan`, `rocky estimate`) cannot
    /// print or run that statement either.
    #[test]
    fn test_transformation_incremental_is_refused() {
        let ir = ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "fct_orders".into(),
            },
            MaterializationStrategy::Incremental {
                // No watermark declared.
                timestamp_column: String::new(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            },
            vec![],
            "SELECT * FROM cat.sch.raw_orders WHERE updated_at > '2026-01-01'".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        let err = generate_transformation_sql(&ir, &dialect())
            .expect_err("an incremental transformation model must not produce SQL");
        let msg = err.to_string();
        assert!(matches!(err, SqlGenError::InvalidRequest(_)), "{msg}");
        assert!(
            msg.contains("E037"),
            "the error names the compile diagnostic: {msg}"
        );

        // The bootstrap CTAS is the first load, so it is refused too.
        let err = generate_transformation_initial_ddl(&ir, &dialect())
            .expect_err("an incremental transformation model must not bootstrap either");
        assert!(err.to_string().contains("E037"), "{err}");

        // Nor through the time-interval bootstrap: with no placeholders for its
        // sentinel window to empty, that CTAS would load the whole result.
        let err = generate_time_interval_bootstrap_sql(&ir, &dialect())
            .expect_err("the time-interval bootstrap must refuse it too");
        assert!(matches!(err, SqlGenError::InvalidRequest(_)), "{err}");
    }

    fn incremental_ir(sql: &str, unique_key: &[&str]) -> ModelIr {
        let mut ir = ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "fct_orders".into(),
            },
            MaterializationStrategy::Incremental {
                timestamp_column: "updated_at".into(),
                unique_key: unique_key
                    .iter()
                    .map(|k| std::sync::Arc::from(*k))
                    .collect(),
                lookback: None,
                filter_column: None,
            },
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
        ir.typed_columns = ["order_id", "amount", "updated_at"]
            .into_iter()
            .map(|name| rocky_ir::TypedColumn {
                name: name.into(),
                data_type: rocky_ir::RockyType::Unknown,
                nullable: true,
            })
            .collect();
        ir
    }

    const WATERMARK_PREDICATE: &str = "(\"updated_at\" > (SELECT MAX(\"updated_at\") FROM \
        cat.silver.fct_orders) OR NOT EXISTS (SELECT 1 FROM cat.silver.fct_orders))";

    /// WP6: with a watermark, an incremental run appends only rows past the
    /// target's `MAX(updated_at)`; the first run loads them all.
    #[test]
    fn test_transformation_incremental_appends_past_the_target_watermark() {
        let ir = incremental_ir(
            "SELECT order_id, amount, updated_at FROM cat.raw.orders WHERE @incremental_filter",
            &[],
        );
        let stmts = generate_transformation_sql(&ir, &dialect()).unwrap();
        assert_eq!(
            stmts,
            vec![format!(
                "INSERT INTO cat.silver.fct_orders\nSELECT order_id, amount, updated_at FROM \
                 cat.raw.orders WHERE {WATERMARK_PREDICATE}"
            )]
        );

        let first = generate_transformation_initial_ddl(&ir, &dialect()).unwrap();
        assert_eq!(first.len(), 1);
        assert!(
            first[0].ends_with("FROM cat.raw.orders WHERE TRUE"),
            "the first run loads every row: {}",
            first[0]
        );

        // Columns named explicitly when the runtime asks for them.
        let named = generate_incremental_transformation_sql(
            &ir,
            &dialect(),
            Some(&["amount".to_string(), "order_id".to_string()]),
        )
        .unwrap();
        assert!(
            named[0].starts_with(
                "INSERT INTO cat.silver.fct_orders (\"amount\", \"order_id\")\nSELECT \"amount\", \"order_id\" FROM ("
            ),
            "{}",
            named[0]
        );
        let bad = generate_incremental_transformation_sql(
            &ir,
            &dialect(),
            Some(&["amount; DROP TABLE x".to_string()]),
        );
        assert!(bad.is_err(), "column names are validated");
    }

    /// With a `unique_key`, the filtered body is upserted through MERGE.
    #[test]
    fn test_transformation_incremental_with_unique_key_merges() {
        let ir = incremental_ir(
            "SELECT order_id, amount, updated_at FROM cat.raw.orders WHERE @incremental_filter",
            &["order_id"],
        );
        let stmts = generate_transformation_sql(&ir, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let merge = &stmts[0];
        assert!(
            merge.starts_with("MERGE INTO cat.silver.fct_orders AS t"),
            "{merge}"
        );
        assert!(merge.contains(WATERMARK_PREDICATE), "{merge}");
        assert!(merge.contains("ON t.order_id = s.order_id"), "{merge}");
        assert!(
            merge.contains("UPDATE SET t.order_id = s.order_id, t.amount = s.amount, t.updated_at = s.updated_at"),
            "every typed column is updated: {merge}"
        );
    }

    #[test]
    fn test_transformation_merge() {
        let ir = ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "dim_users".into(),
            },
            MaterializationStrategy::Merge {
                unique_key: vec!["user_id".into()],
                update_columns: ColumnSelection::All,
            },
            vec![],
            "SELECT user_id, name, email FROM cat.sch.raw_users".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        let stmts = generate_transformation_sql(&ir, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(sql.contains("MERGE INTO cat.silver.dim_users AS t"));
        assert!(sql.contains("ON t.user_id = s.user_id"));
    }

    #[test]
    fn test_validate_literal_values() {
        assert!(validate_literal_value("NULL").is_ok());
        assert!(validate_literal_value("42").is_ok());
        assert!(validate_literal_value("3.14").is_ok());
        assert!(validate_literal_value("'hello'").is_ok());
        assert!(validate_literal_value("'hello world'").is_ok());

        assert!(validate_literal_value("DROP TABLE").is_err());
        assert!(validate_literal_value("1; DROP TABLE").is_err());
        assert!(validate_literal_value("'it''s bad'").is_err());
        assert!(validate_literal_value("").is_err());
    }

    #[test]
    fn test_validate_sql_types() {
        assert!(validate_sql_type("STRING").is_ok());
        assert!(validate_sql_type("INT").is_ok());
        assert!(validate_sql_type("DECIMAL(10,2)").is_ok());
        assert!(validate_sql_type("DOUBLE PRECISION").is_ok());

        assert!(validate_sql_type("").is_err());
        assert!(validate_sql_type("STRING;--").is_err());
    }

    #[test]
    fn test_sample_incremental_sql_matches_expected() {
        // Source-side semantics: with no prior watermark in state, the
        // dialect substitutes the 1970-01-01 sentinel literal — the target
        // table reference no longer appears in the WHERE clause.
        let sql = generate_select_sql(&sample_incremental_ir(), &dialect(), None).unwrap();

        let expected = "\
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders
WHERE _fivetran_synced > TIMESTAMP '1970-01-01 00:00:00'";

        assert_eq!(sql, expected);
    }

    #[test]
    fn test_sample_incremental_sql_with_prior_watermark_matches_expected() {
        // Second-run shape: state carries the previous run's
        // `MAX(_fivetran_synced)` over the target, threaded in as a literal.
        use chrono::TimeZone;
        let prior = chrono::Utc.with_ymd_and_hms(2026, 4, 17, 9, 30, 0).unwrap();
        let sql = generate_select_sql(&sample_incremental_ir(), &dialect(), Some(&prior)).unwrap();

        let expected = "\
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders
WHERE _fivetran_synced > TIMESTAMP '2026-04-17 09:30:00'";

        assert_eq!(sql, expected);
    }

    #[test]
    fn test_sample_full_refresh_sql_matches_expected() {
        let sql = generate_select_sql(&sample_full_refresh_ir(), &dialect(), None).unwrap();

        let expected = "\
SELECT *, CAST(NULL AS STRING) AS _loaded_by
FROM source_catalog.src__acme__us_west__shopify.orders";

        assert_eq!(sql, expected);
    }

    fn sample_transformation_ir() -> ModelIr {
        ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "dim_accounts".into(),
            },
            MaterializationStrategy::FullRefresh,
            vec![SourceRef {
                catalog: "cat".into(),
                schema: "sch".into(),
                table: "src".into(),
            }],
            "SELECT id, name, email FROM cat.sch.src WHERE active = true".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        )
    }

    fn with_redshift_options(mut ir: ModelIr) -> ModelIr {
        ir.format_options = Some(rocky_ir::LakehouseOptions {
            redshift: Some(rocky_ir::RedshiftTableOptions {
                dist_key: Some("id".into()),
                ..Default::default()
            }),
            ..rocky_ir::LakehouseOptions::default()
        });
        ir
    }

    /// `[redshift]` reaches the dialect hook on every table-creating path,
    /// and a dialect without the hook refuses rather than dropping it.
    #[test]
    fn redshift_options_route_to_the_dialect_hook_or_refuse() {
        let full = with_redshift_options(sample_transformation_ir());
        let err = generate_transformation_sql(&full, &dialect()).unwrap_err();
        assert!(err.to_string().contains("only the"), "{err}");

        let mut merge = with_redshift_options(sample_transformation_ir());
        merge.materialization = MaterializationStrategy::Merge {
            unique_key: vec!["id".into()],
            update_columns: rocky_ir::ColumnSelection::Explicit(vec!["name".into()]),
        };
        let err = generate_transformation_initial_ddl(&merge, &dialect()).unwrap_err();
        assert!(err.to_string().contains("only the"), "{err}");

        // Without options the same paths are unchanged.
        assert!(generate_transformation_sql(&sample_transformation_ir(), &dialect()).is_ok());
    }

    fn with_clickhouse_options(mut ir: ModelIr) -> ModelIr {
        let mut opts = ir.format_options.take().unwrap_or_default();
        opts.clickhouse = Some(rocky_ir::ClickHouseTableOptions {
            order_by: vec!["id".into()],
            ..Default::default()
        });
        ir.format_options = Some(opts);
        ir
    }

    /// `[clickhouse]` reaches the dialect hook on the table-creating paths;
    /// a dialect without the hook refuses, a view refuses with E053, and a
    /// model carrying both warehouse blocks is refused.
    #[test]
    fn clickhouse_options_route_to_the_dialect_hook_or_refuse() {
        let full = with_clickhouse_options(sample_transformation_ir());
        let err = generate_transformation_sql(&full, &dialect()).unwrap_err();
        assert!(err.to_string().contains("only the clickhouse"), "{err}");
        let err = generate_transformation_initial_ddl(&full, &dialect()).unwrap_err();
        assert!(err.to_string().contains("only the clickhouse"), "{err}");

        let mut view = with_clickhouse_options(sample_transformation_ir());
        view.materialization = MaterializationStrategy::View;
        let err = generate_transformation_sql(&view, &dialect()).unwrap_err();
        assert!(err.to_string().contains("E053"), "{err}");

        let both = with_clickhouse_options(with_redshift_options(sample_transformation_ir()));
        let err = generate_transformation_sql(&both, &dialect()).unwrap_err();
        assert!(err.to_string().contains("both"), "{err}");
    }

    #[test]
    fn redshift_options_on_a_view_or_with_a_format_are_refused() {
        let mut view = with_redshift_options(sample_transformation_ir());
        view.materialization = MaterializationStrategy::View;
        let err = generate_transformation_sql(&view, &dialect()).unwrap_err();
        assert!(err.to_string().contains("E052"), "{err}");

        let mut fmt = with_redshift_options(sample_transformation_ir());
        fmt.format = Some(rocky_ir::LakehouseFormat::DeltaTable);
        let err = generate_transformation_sql(&fmt, &dialect()).unwrap_err();
        assert!(err.to_string().contains("E052"), "{err}");
    }

    #[test]
    fn test_generate_materialized_view_sql() {
        let mut ir = sample_transformation_ir();
        ir.materialization = MaterializationStrategy::MaterializedView;
        let sql = generate_materialized_view_sql(&ir, &dialect()).unwrap();

        let expected = "\
CREATE OR REPLACE MATERIALIZED VIEW cat.silver.dim_accounts AS
SELECT id, name, email FROM cat.sch.src WHERE active = true";

        assert_eq!(sql, expected);
    }

    #[test]
    fn test_generate_materialized_view_via_transformation() {
        let mut ir = sample_transformation_ir();
        ir.materialization = MaterializationStrategy::MaterializedView;
        let stmts = generate_transformation_sql(&ir, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        assert!(
            stmts[0].starts_with("CREATE OR REPLACE MATERIALIZED VIEW cat.silver.dim_accounts AS")
        );
    }

    #[test]
    fn test_generate_dynamic_table_sql() {
        let mut ir = sample_transformation_ir();
        ir.materialization = MaterializationStrategy::DynamicTable {
            target_lag: "1 hour".into(),
        };
        let sql = generate_dynamic_table_sql(&ir, "1 hour", "COMPUTE_WH", &dialect()).unwrap();

        let expected = "\
CREATE OR REPLACE DYNAMIC TABLE cat.silver.dim_accounts
  TARGET_LAG = '1 hour'
  WAREHOUSE = COMPUTE_WH
AS
SELECT id, name, email FROM cat.sch.src WHERE active = true";

        assert_eq!(sql, expected);
    }

    #[test]
    fn test_dynamic_table_rejects_bad_warehouse() {
        let mut ir = sample_transformation_ir();
        ir.materialization = MaterializationStrategy::DynamicTable {
            target_lag: "1 hour".into(),
        };
        let result = generate_dynamic_table_sql(&ir, "1 hour", "WH; DROP TABLE", &dialect());
        assert!(result.is_err());
    }

    #[test]
    fn test_dynamic_table_rejects_bad_target_lag() {
        let mut ir = sample_transformation_ir();
        ir.materialization = MaterializationStrategy::DynamicTable {
            target_lag: "1 hour".into(),
        };
        let result = generate_dynamic_table_sql(&ir, "1'; DROP TABLE --", "COMPUTE_WH", &dialect());
        assert!(result.is_err());
    }

    // ----- time_interval generation tests (Phase 2D) -----

    use chrono::TimeZone;
    use rocky_ir::PartitionWindow;
    use rocky_ir::TimeGrain;

    fn time_interval_ir(time_column: &str, sql: &str, window: Option<PartitionWindow>) -> ModelIr {
        ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "marts".into(),
                table: "fct_daily_orders".into(),
            },
            MaterializationStrategy::TimeInterval {
                time_column: time_column.into(),
                granularity: TimeGrain::Day,
                window,
            },
            vec![SourceRef {
                catalog: "cat".into(),
                schema: "raw".into(),
                table: "stg_orders".into(),
            }],
            sql.into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        )
    }

    fn april_7_window() -> PartitionWindow {
        PartitionWindow {
            key: "2026-04-07".into(),
            start: chrono::Utc.with_ymd_and_hms(2026, 4, 7, 0, 0, 0).unwrap(),
            end: chrono::Utc.with_ymd_and_hms(2026, 4, 8, 0, 0, 0).unwrap(),
        }
    }

    #[test]
    fn test_time_interval_missing_window_errors() {
        // Static planning leaves window=None; calling generate_transformation_sql
        // without populating it must fail loudly so the runtime executor isn't
        // confused into emitting an unbounded statement.
        let plan = time_interval_ir(
            "order_date",
            "SELECT order_date FROM cat.raw.stg_orders WHERE order_date >= @start_date AND order_date < @end_date",
            None,
        );
        let result = generate_transformation_sql(&plan, &dialect());
        assert!(matches!(result, Err(SqlGenError::MissingPartitionWindow)));
    }

    #[test]
    fn test_time_interval_substitutes_placeholders() {
        let plan = time_interval_ir(
            "order_date",
            "SELECT order_date FROM cat.raw.stg_orders WHERE order_date >= @start_date AND order_date < @end_date",
            Some(april_7_window()),
        );
        let stmts = generate_transformation_sql(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1, "test dialect emits a single REPLACE WHERE");
        let sql = &stmts[0];
        // Both placeholders substituted with quoted timestamp literals.
        assert!(
            sql.contains("'2026-04-07 00:00:00'"),
            "expected start placeholder substituted: {sql}"
        );
        assert!(
            sql.contains("'2026-04-08 00:00:00'"),
            "expected end placeholder substituted: {sql}"
        );
        // Filter clause built by sql_gen, not from user SQL.
        assert!(
            sql.contains(
                "order_date >= '2026-04-07 00:00:00' AND order_date < '2026-04-08 00:00:00'"
            ),
            "expected filter built from time_column + window: {sql}"
        );
        // The original `@start_date` / `@end_date` tokens must be gone.
        assert!(!sql.contains("@start_date"));
        assert!(!sql.contains("@end_date"));
    }

    #[test]
    fn test_time_interval_invalid_time_column_rejected() {
        // SECURITY: even though the compiler validates time_column at
        // typecheck time (E023), sql_gen re-validates at the planning
        // boundary so a bad column name can never reach format!().
        let plan = time_interval_ir(
            "order date", // contains a space → invalid identifier
            "SELECT 1 FROM cat.raw.stg_orders WHERE 1=1 AND @start_date < @end_date",
            Some(april_7_window()),
        );
        let result = generate_transformation_sql(&plan, &dialect());
        assert!(matches!(result, Err(SqlGenError::UnsafeFragment { .. })));
    }

    #[test]
    fn test_substitute_partition_placeholders_unit() {
        // Direct unit test for the placeholder substitution helper.
        let win = april_7_window();
        let sql = "SELECT * FROM t WHERE ts >= @start_date AND ts < @end_date";
        let out = substitute_partition_placeholders(sql, &win);
        assert_eq!(
            out,
            "SELECT * FROM t WHERE ts >= '2026-04-07 00:00:00' AND ts < '2026-04-08 00:00:00'"
        );
    }

    #[test]
    fn test_substitute_partition_placeholders_does_not_double_quote() {
        let win = april_7_window();
        let sql = "SELECT * FROM t WHERE ts >= '@start_date' AND ts < '@end_date'";
        let out = substitute_partition_placeholders(sql, &win);
        assert_eq!(
            out,
            "SELECT * FROM t WHERE ts >= '2026-04-07 00:00:00' AND ts < '2026-04-08 00:00:00'"
        );
    }

    #[test]
    fn test_time_interval_bootstrap_sql_renders_create_table_as() {
        // generate_time_interval_bootstrap_sql should produce a CREATE TABLE
        // AS statement with both placeholders substituted to the same
        // sentinel timestamp ('1900-01-01 00:00:00'), making the half-open
        // [start, end) window empty so the model SELECT returns zero rows.
        let plan = time_interval_ir(
            "order_date",
            "SELECT order_date FROM cat.raw.stg_orders \
             WHERE order_at >= @start_date AND order_at < @end_date",
            None,
        );
        let sql = generate_time_interval_bootstrap_sql(&plan, &dialect()).unwrap();

        // Bootstrap uses non-replacing CREATE TABLE AS.
        assert!(
            sql.starts_with("CREATE TABLE cat.marts.fct_daily_orders AS"),
            "expected CREATE TABLE AS, got: {sql}"
        );
        assert!(!sql.contains("OR REPLACE"));
        // Both placeholders substituted to the sentinel.
        assert!(
            sql.contains("'1900-01-01 00:00:00'"),
            "expected sentinel timestamp, got: {sql}"
        );
        // Sentinel appears at least twice (once for @start_date, once for @end_date).
        assert_eq!(
            sql.matches("'1900-01-01 00:00:00'").count(),
            2,
            "sentinel must appear twice (once per placeholder), got: {sql}"
        );
        // Bare placeholder tokens should be gone.
        assert!(!sql.contains("@start_date"));
        assert!(!sql.contains("@end_date"));
        // #2233: empty by shape, not only by the window.
        assert!(
            sql.ends_with(") AS __rocky_bootstrap WHERE 1 = 0"),
            "bootstrap must wrap the body in WHERE 1 = 0, got: {sql}"
        );
    }

    #[test]
    fn test_time_interval_bootstrap_does_not_require_window() {
        // The bootstrap helper does NOT need PartitionWindow to be populated
        // on the plan — it ignores plan.strategy entirely and just uses the
        // model SQL + target. Verify that a plan with window=None still works.
        let plan = time_interval_ir(
            "order_date",
            "SELECT order_date FROM cat.raw.x WHERE x.t >= @start_date AND x.t < @end_date",
            None, // window = None
        );
        let result = generate_time_interval_bootstrap_sql(&plan, &dialect());
        assert!(
            result.is_ok(),
            "bootstrap should not error on missing window: {result:?}"
        );
    }

    // ----- lakehouse format integration tests -----

    use crate::lakehouse::{LakehouseFormat, LakehouseOptions};

    fn lakehouse_ir(
        format: LakehouseFormat,
        options: LakehouseOptions,
        strategy: MaterializationStrategy,
    ) -> ModelIr {
        ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "fct_orders".into(),
            },
            strategy,
            vec![SourceRef {
                catalog: "cat".into(),
                schema: "raw".into(),
                table: "stg_orders".into(),
            }],
            "SELECT id, amount, region FROM cat.raw.stg_orders".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            Some(format),
            Some(options),
        )
    }

    #[test]
    fn test_lakehouse_full_refresh_delta() {
        let plan = lakehouse_ir(
            LakehouseFormat::DeltaTable,
            LakehouseOptions {
                partition_by: vec!["region".into()],
                cluster_by: vec!["id".into()],
                table_properties: vec![("delta.enableChangeDataFeed".into(), "true".into())],
                comment: Some("Orders fact table".into()),
                redshift: None,
                clickhouse: None,
            },
            MaterializationStrategy::FullRefresh,
        );
        let stmts = generate_transformation_sql(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(sql.contains("USING DELTA"), "expected USING DELTA: {sql}");
        assert!(
            sql.contains("PARTITIONED BY (\"region\")"),
            "expected partition clause: {sql}"
        );
        assert!(
            sql.contains("CLUSTER BY (\"id\")"),
            "expected cluster clause: {sql}"
        );
        assert!(
            sql.contains("COMMENT 'Orders fact table'"),
            "expected comment: {sql}"
        );
        assert!(
            sql.contains("TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"),
            "expected tblproperties: {sql}"
        );
        assert!(
            sql.contains("SELECT id, amount, region FROM cat.raw.stg_orders"),
            "expected body SQL: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_full_refresh_iceberg() {
        let plan = lakehouse_ir(
            LakehouseFormat::IcebergTable,
            LakehouseOptions {
                partition_by: vec!["region".into()],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::FullRefresh,
        );
        let stmts = generate_transformation_sql(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("USING ICEBERG"),
            "expected USING ICEBERG: {sql}"
        );
        assert!(
            sql.contains("PARTITIONED BY (\"region\")"),
            "expected partition clause: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_full_refresh_streaming_table() {
        let plan = lakehouse_ir(
            LakehouseFormat::StreamingTable,
            LakehouseOptions::default(),
            MaterializationStrategy::FullRefresh,
        );
        let stmts = generate_transformation_sql(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        assert!(
            stmts[0].contains("CREATE OR REPLACE STREAMING TABLE"),
            "expected STREAMING TABLE: {}",
            stmts[0]
        );
    }

    #[test]
    fn test_lakehouse_full_refresh_view() {
        let plan = lakehouse_ir(
            LakehouseFormat::View,
            LakehouseOptions::default(),
            MaterializationStrategy::FullRefresh,
        );
        let stmts = generate_transformation_sql(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        assert!(
            stmts[0].contains("CREATE OR REPLACE VIEW"),
            "expected VIEW: {}",
            stmts[0]
        );
    }

    #[test]
    fn test_lakehouse_full_refresh_materialized_view() {
        let plan = lakehouse_ir(
            LakehouseFormat::MaterializedView,
            LakehouseOptions {
                comment: Some("MV test".into()),
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::FullRefresh,
        );
        let stmts = generate_transformation_sql(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("CREATE OR REPLACE MATERIALIZED VIEW"),
            "expected MATERIALIZED VIEW: {sql}"
        );
        assert!(sql.contains("COMMENT 'MV test'"), "expected comment: {sql}");
    }

    #[test]
    fn test_lakehouse_full_refresh_plain_table() {
        // LakehouseFormat::Table with options should still apply partitioning
        // and properties even though it's a "plain" table.
        let plan = lakehouse_ir(
            LakehouseFormat::Table,
            LakehouseOptions {
                cluster_by: vec!["id".into()],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::FullRefresh,
        );
        let stmts = generate_transformation_sql(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("CREATE OR REPLACE TABLE"),
            "expected CTAS: {sql}"
        );
        assert!(
            sql.contains("CLUSTER BY (\"id\")"),
            "expected cluster clause: {sql}"
        );
        // Plain table should NOT have USING DELTA/ICEBERG.
        assert!(
            !sql.contains("USING"),
            "plain table should not have USING: {sql}"
        );
    }

    #[test]
    fn test_raw_microbatch_transformation_ir_is_refused() {
        let plan = lakehouse_ir(
            LakehouseFormat::DeltaTable,
            LakehouseOptions::default(),
            MaterializationStrategy::Microbatch {
                timestamp_column: "updated_at".into(),
                granularity: rocky_ir::TimeGrain::Hour,
            },
        );
        let err = generate_transformation_sql(&plan, &dialect()).unwrap_err();
        assert!(
            err.to_string().contains("time_interval"),
            "raw microbatch IR must never emit an unfiltered INSERT: {err}"
        );
        let err = generate_transformation_initial_ddl(&plan, &dialect()).unwrap_err();
        assert!(err.to_string().contains("time_interval"));
        let err = generate_time_interval_bootstrap_sql(&plan, &dialect()).unwrap_err();
        assert!(err.to_string().contains("time_interval"));
    }

    #[test]
    fn test_lakehouse_initial_ddl_delta() {
        let plan = lakehouse_ir(
            LakehouseFormat::DeltaTable,
            LakehouseOptions {
                partition_by: vec!["region".into()],
                table_properties: vec![("delta.enableChangeDataFeed".into(), "true".into())],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::DeleteInsert {
                partition_by: vec!["region".into()],
            },
        );
        let stmts = generate_transformation_initial_ddl(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("USING DELTA"),
            "initial DDL should use DELTA: {sql}"
        );
        assert!(!sql.contains("OR REPLACE"));
        assert!(
            sql.contains("PARTITIONED BY (\"region\")"),
            "initial DDL should include partitioning: {sql}"
        );
        assert!(
            sql.contains("TBLPROPERTIES"),
            "initial DDL should include tblproperties: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_initial_ddl_iceberg() {
        let plan = lakehouse_ir(
            LakehouseFormat::IcebergTable,
            LakehouseOptions {
                cluster_by: vec!["user_id".into()],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::Merge {
                unique_key: vec!["id".into()],
                update_columns: ColumnSelection::All,
            },
        );
        let stmts = generate_transformation_initial_ddl(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("USING ICEBERG"),
            "initial DDL should use ICEBERG: {sql}"
        );
        assert!(
            sql.contains("CLUSTER BY (\"user_id\")"),
            "initial DDL should include clustering: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_initial_ddl_fallback_no_format() {
        // When format is None, generate_transformation_initial_ddl should
        // fall back to non-replacing plain CTAS.
        let mut plan = lakehouse_ir(
            LakehouseFormat::DeltaTable,
            LakehouseOptions::default(),
            MaterializationStrategy::FullRefresh,
        );
        plan.format = None;
        plan.format_options = None;
        let stmts = generate_transformation_initial_ddl(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        assert!(
            stmts[0].starts_with("CREATE TABLE"),
            "should fall back to plain CTAS: {}",
            stmts[0]
        );
        assert!(!stmts[0].contains("OR REPLACE"));
        assert!(
            !stmts[0].contains("USING"),
            "plain fallback should not contain USING: {}",
            stmts[0]
        );
    }

    #[test]
    fn test_lakehouse_time_interval_bootstrap_with_delta_format() {
        // Time-interval bootstrap should use lakehouse DDL when format is set.
        let mut plan = time_interval_ir(
            "order_date",
            "SELECT order_date, amount FROM cat.raw.stg_orders \
             WHERE order_date >= @start_date AND order_date < @end_date",
            None,
        );
        plan.format = Some(LakehouseFormat::DeltaTable);
        plan.format_options = Some(LakehouseOptions {
            partition_by: vec!["order_date".into()],
            table_properties: vec![("delta.autoOptimize.optimizeWrite".into(), "true".into())],
            ..LakehouseOptions::default()
        });

        let sql = generate_time_interval_bootstrap_sql(&plan, &dialect()).unwrap();
        assert!(
            sql.contains("USING DELTA"),
            "bootstrap should use DELTA: {sql}"
        );
        assert!(!sql.contains("OR REPLACE"));
        assert!(
            sql.contains("PARTITIONED BY (\"order_date\")"),
            "bootstrap should include partitioning: {sql}"
        );
        assert!(
            sql.contains("TBLPROPERTIES"),
            "bootstrap should include tblproperties: {sql}"
        );
        // Sentinel timestamps should be substituted.
        assert!(
            sql.contains("'1900-01-01 00:00:00'"),
            "bootstrap should have sentinel timestamps: {sql}"
        );
        // Bare placeholders should be gone.
        assert!(
            !sql.contains("@start_date"),
            "placeholder not substituted: {sql}"
        );
        assert!(
            !sql.contains("@end_date"),
            "placeholder not substituted: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_time_interval_bootstrap_without_format() {
        // Without format, bootstrap should use plain CTAS as before.
        let plan = time_interval_ir(
            "order_date",
            "SELECT order_date FROM cat.raw.stg_orders \
             WHERE order_date >= @start_date AND order_date < @end_date",
            None,
        );
        let sql = generate_time_interval_bootstrap_sql(&plan, &dialect()).unwrap();
        assert!(
            sql.starts_with("CREATE TABLE"),
            "should use plain CTAS: {sql}"
        );
        assert!(!sql.contains("OR REPLACE"));
        assert!(
            !sql.contains("USING"),
            "plain bootstrap should not contain USING: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_initial_ddl_with_delete_insert_strategy() {
        // DeleteInsert strategy should also get lakehouse DDL on initial creation.
        let plan = lakehouse_ir(
            LakehouseFormat::DeltaTable,
            LakehouseOptions {
                partition_by: vec!["date_key".into()],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::DeleteInsert {
                partition_by: vec!["date_key".into()],
            },
        );
        let stmts = generate_transformation_initial_ddl(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("USING DELTA"),
            "initial DDL should use DELTA: {sql}"
        );
        assert!(
            sql.contains("PARTITIONED BY (\"date_key\")"),
            "should include partitioning: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_initial_ddl_with_merge_strategy() {
        // Merge gets format-aware DDL on initial creation.
        let plan = lakehouse_ir(
            LakehouseFormat::IcebergTable,
            LakehouseOptions {
                partition_by: vec!["event_date".into()],
                // Benign (non-`write.format.*`) property — managed Iceberg
                // rejects engine-managed `write.format.*` keys (FR-044).
                table_properties: vec![("team".into(), "growth".into())],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::Merge {
                unique_key: vec!["event_ts".into()],
                update_columns: rocky_ir::ColumnSelection::All,
            },
        );
        let stmts = generate_transformation_initial_ddl(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("USING ICEBERG"),
            "initial DDL should use ICEBERG: {sql}"
        );
        assert!(
            sql.contains("PARTITIONED BY (\"event_date\")"),
            "should include partitioning: {sql}"
        );
        assert!(
            sql.contains("TBLPROPERTIES"),
            "should include tblproperties: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_initial_ddl_incremental_iceberg_with_format_options() {
        // Core guarantee: an Incremental model declaring iceberg_table
        // format yields USING ICEBERG plus its format_options on first-run
        // initial DDL — the same code path the runtime invokes when the
        // target is missing. Managed Iceberg forbids PARTITIONED BY +
        // CLUSTER BY together and engine-managed `write.format.*` properties
        // (FR-044), so this fixture uses partitioning + a benign property.
        let plan = lakehouse_ir(
            LakehouseFormat::IcebergTable,
            LakehouseOptions {
                partition_by: vec!["region".into()],
                table_properties: vec![("team".into(), "growth".into())],
                comment: Some("Incremental orders mart".into()),
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::DeleteInsert {
                partition_by: vec!["region".into()],
            },
        );
        let stmts = generate_transformation_initial_ddl(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("USING ICEBERG"),
            "initial DDL should use ICEBERG: {sql}"
        );
        assert!(
            sql.contains("PARTITIONED BY (\"region\")"),
            "should include partitioning: {sql}"
        );
        assert!(
            sql.contains("COMMENT 'Incremental orders mart'"),
            "should include comment: {sql}"
        );
        assert!(
            sql.contains("TBLPROPERTIES"),
            "should include format_options table properties: {sql}"
        );
    }

    #[test]
    fn test_full_refresh_initial_ddl_format_unchanged() {
        // Regression guard: FullRefresh initial DDL must keep emitting a
        // single format-aware CTAS — the incremental-strategy wiring only adds
        // the append/upsert bootstrap and must not alter FullRefresh.
        let plan = lakehouse_ir(
            LakehouseFormat::IcebergTable,
            LakehouseOptions {
                partition_by: vec!["region".into()],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::FullRefresh,
        );
        let stmts = generate_transformation_initial_ddl(&plan, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1);
        let sql = &stmts[0];
        assert!(
            sql.contains("USING ICEBERG"),
            "FullRefresh initial DDL should use ICEBERG: {sql}"
        );
        assert!(
            sql.contains("PARTITIONED BY (\"region\")"),
            "FullRefresh initial DDL should include partitioning: {sql}"
        );
    }

    #[test]
    fn test_lakehouse_initial_ddl_invalid_option_rejected() {
        // Ensure invalid lakehouse options propagate as LakehouseError.
        let plan = lakehouse_ir(
            LakehouseFormat::DeltaTable,
            LakehouseOptions {
                partition_by: vec!["DROP TABLE --".into()],
                ..LakehouseOptions::default()
            },
            MaterializationStrategy::FullRefresh,
        );
        let result = generate_transformation_initial_ddl(&plan, &dialect());
        assert!(result.is_err(), "should reject invalid partition column");
    }

    /// Mismatched-variant errors must include the actually-inferred variant
    /// so callers can see *why* the IR didn't match. Regression guard for
    /// the `variant_name()` wiring in `*_from_ir` — exercises the
    /// `expected Replication, found transformation` template.
    #[test]
    fn variant_mismatch_error_names_the_actual_variant() {
        let ir = sample_transformation_ir();
        let err =
            generate_select_sql(&ir, &dialect(), None).expect_err("expected variant mismatch");
        let msg = err.to_string();
        assert!(
            msg.contains("expected Replication ModelIr"),
            "error should name the expected variant, got: {msg}"
        );
        assert!(
            msg.contains("found transformation"),
            "error should name the actual variant via `variant()`, got: {msg}"
        );
    }

    /// Symmetric coverage: replication IR passed to a transformation-only
    /// generator. Exercises the `expected Transformation, found replication`
    /// template.
    #[test]
    fn variant_mismatch_transformation_helper_names_replication_input() {
        let ir = sample_incremental_ir();
        let err =
            generate_transformation_sql(&ir, &dialect()).expect_err("expected variant mismatch");
        let msg = err.to_string();
        assert!(
            msg.contains("expected Transformation ModelIr"),
            "error should name the expected variant, got: {msg}"
        );
        assert!(
            msg.contains("found replication"),
            "error should name the actual variant via `variant()`, got: {msg}"
        );
    }

    /// Symmetric coverage: transformation IR passed to a snapshot-only
    /// generator. Exercises the `expected Snapshot, found transformation`
    /// template — the third and final error-message shape.
    #[test]
    fn variant_mismatch_snapshot_helper_names_transformation_input() {
        let ir = sample_transformation_ir();
        let err = generate_snapshot_sql(&ir, &dialect(), &["user_id".into(), "updated_at".into()])
            .expect_err("expected variant mismatch");
        let msg = err.to_string();
        assert!(
            msg.contains("expected Snapshot ModelIr"),
            "error should name the expected variant, got: {msg}"
        );
        assert!(
            msg.contains("found transformation"),
            "error should name the actual variant via `variant()`, got: {msg}"
        );
    }

    /// Build a snapshot-variant ModelIr. Inline (rather than reusing
    /// rocky-ir's test-only `sample_snapshot_model`) because the fixture
    /// lives behind `#[cfg(test)]` in another crate.
    fn sample_snapshot_ir() -> ModelIr {
        use std::sync::Arc;
        ModelIr {
            skip_sql: None,
            name: Arc::from("dim_users_history"),
            sql: String::new(),
            typed_columns: vec![],
            lineage_edges: vec![],
            materialization: MaterializationStrategy::FullRefresh,
            governance: GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            target: TargetRef {
                catalog: "cat".into(),
                schema: "snapshots".into(),
                table: "dim_users_history".into(),
            },
            column_masks: vec![],
            source: Some(SourceRef {
                catalog: "cat".into(),
                schema: "marts".into(),
                table: "dim_users".into(),
            }),
            sources: vec![],
            columns: None,
            metadata_columns: vec![],
            unique_key: vec![Arc::from("user_id")],
            updated_at: Some("updated_at".into()),
            invalidate_hard_deletes: false,
            format: None,
            format_options: None,
            cost_ceiling: None,
        }
    }

    /// SCD2 MERGE must use the dialect's NULL-safe inequality on the
    /// `updated_at` column, not bare SQL `!=`. Bare `!=` returns NULL
    /// when either side is NULL, evaluates as false, and silently drops
    /// rows that transition NULL ↔ value on the watermark column.
    #[test]
    fn snapshot_merge_uses_null_safe_neq_on_updated_at() {
        let ir = sample_snapshot_ir();
        let stmts =
            generate_snapshot_sql(&ir, &dialect(), &["user_id".into(), "updated_at".into()])
                .expect("snapshot SQL gen");

        // The MERGE is the second statement (after the bootstrap CREATE).
        let merge = &stmts[1];
        assert!(
            merge.contains("source.\"updated_at\" IS DISTINCT FROM target.\"updated_at\""),
            "MERGE must use IS DISTINCT FROM for NULL-safe change detection, got: {merge}"
        );
        assert!(
            !merge.contains("source.updated_at != target.updated_at"),
            "bare SQL `!=` is NULL-unsafe and must not appear in MERGE, got: {merge}"
        );
        assert!(merge.contains("INSERT (\"user_id\", \"updated_at\", \"valid_from\", \"valid_to\") VALUES (source.\"user_id\", source.\"updated_at\", CURRENT_TIMESTAMP, CAST(NULL AS TIMESTAMP))"), "snapshot MERGE must enumerate its insert columns: {merge}");
    }

    // -----------------------------------------------------------------------
    // Maintenance (compact / archive) dialect gating (D3)
    // -----------------------------------------------------------------------

    /// A dialect that advertises Delta-Lake maintenance support (stands in
    /// for Databricks; `TestDialect` defaults to `false`).
    struct MaintenanceDialect(TestDialect);

    impl SqlDialect for MaintenanceDialect {
        fn watermark_hold_back(
            &self,
            ts: &str,
            held_max: &chrono::DateTime<chrono::Utc>,
            nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            self.0.watermark_hold_back(ts, held_max, nulls)
        }

        fn literal_escape(&self) -> crate::traits::LiteralEscape {
            crate::traits::LiteralEscape::Standard
        }

        fn name(&self) -> &'static str {
            "maintenance"
        }
        fn supports_delta_maintenance(&self) -> bool {
            true
        }
        fn format_table_ref(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
        ) -> AdapterResult<String> {
            self.0.format_table_ref(catalog, schema, table)
        }
        fn create_table_as(&self, target: &str, select_sql: &str) -> String {
            self.0.create_table_as(target, select_sql)
        }
        fn insert_into(&self, target: &str, select_sql: &str) -> String {
            self.0.insert_into(target, select_sql)
        }
        fn merge_into(
            &self,
            target: &str,
            source_sql: &str,
            keys: &[std::sync::Arc<str>],
            update_cols: &rocky_ir::ColumnSelection,
        ) -> AdapterResult<String> {
            self.0.merge_into(target, source_sql, keys, update_cols)
        }
        fn select_clause(
            &self,
            columns: &rocky_ir::ColumnSelection,
            metadata: &[rocky_ir::MetadataColumn],
        ) -> AdapterResult<String> {
            self.0.select_clause(columns, metadata)
        }
        fn watermark_where(
            &self,
            ts: &str,
            wm: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> AdapterResult<String> {
            self.0.watermark_where(ts, wm)
        }
        fn describe_table_sql(&self, table_ref: &str) -> String {
            self.0.describe_table_sql(table_ref)
        }
        fn drop_table_sql(&self, table_ref: &str) -> String {
            self.0.drop_table_sql(table_ref)
        }
        fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>> {
            self.0.create_catalog_sql(name)
        }
        fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
            self.0.create_schema_sql(catalog, schema)
        }
        fn tablesample_clause(&self, percent: u32) -> Option<String> {
            self.0.tablesample_clause(percent)
        }
        fn insert_overwrite_partition(
            &self,
            target: &str,
            partition_filter: &str,
            select_sql: &str,
        ) -> AdapterResult<Vec<String>> {
            self.0
                .insert_overwrite_partition(target, partition_filter, select_sql)
        }
    }

    #[test]
    fn compact_from_ir_refused_without_delta_maintenance() {
        let ir = CompactPlanIr::for_table("cat.sch.orders", 256);
        let err = compact_from_ir(&ir, &dialect())
            .expect_err("a non-maintenance dialect must refuse compaction");
        match err {
            SqlGenError::UnsupportedMaintenance { operation, dialect } => {
                assert_eq!(operation, "OPTIMIZE");
                assert_eq!(dialect, "test");
            }
            other => panic!("expected UnsupportedMaintenance, got {other:?}"),
        }
    }

    #[test]
    fn archive_from_ir_refused_without_delta_maintenance() {
        let ir = ArchivePlanIr::for_table("cat.sch.orders", 90);
        let err = archive_from_ir(&ir, &dialect())
            .expect_err("a non-maintenance dialect must refuse archive");
        match err {
            SqlGenError::UnsupportedMaintenance { operation, dialect } => {
                assert_eq!(operation, "VACUUM");
                assert_eq!(dialect, "test");
            }
            other => panic!("expected UnsupportedMaintenance, got {other:?}"),
        }
    }

    #[test]
    fn compact_and_archive_emit_on_maintenance_dialect() {
        let d = MaintenanceDialect(TestDialect);
        let compact = compact_from_ir(&CompactPlanIr::for_table("cat.sch.orders", 256), &d)
            .expect("maintenance dialect emits compaction SQL");
        assert!(compact[0].1.contains("OPTIMIZE"));
        assert!(compact[1].1.contains("VACUUM"));

        let archive = archive_from_ir(&ArchivePlanIr::for_table("cat.sch.orders", 90), &d)
            .expect("maintenance dialect emits archive SQL");
        assert!(archive[0].1.contains("DELETE FROM"));
        assert!(archive[1].1.contains("VACUUM"));
    }

    // -----------------------------------------------------------------------
    // In-place overwrite (ADR-ICEBERG-DUCKDB — Iceberg attached to DuckDB)
    // -----------------------------------------------------------------------

    /// Catalog `lk` overwrites in place; every other catalog is atomic.
    struct InPlaceDialect(TestDialect);

    impl SqlDialect for InPlaceDialect {
        fn watermark_hold_back(
            &self,
            ts: &str,
            held_max: &chrono::DateTime<chrono::Utc>,
            nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            self.0.watermark_hold_back(ts, held_max, nulls)
        }
        fn literal_escape(&self) -> crate::traits::LiteralEscape {
            crate::traits::LiteralEscape::Standard
        }
        fn name(&self) -> &'static str {
            "inplace"
        }
        fn table_replace(&self, catalog: &str) -> TableReplace {
            if catalog == "lk" {
                TableReplace::InPlaceOverwrite
            } else {
                TableReplace::Atomic
            }
        }
        fn catalog_kind(&self, catalog: &str) -> CatalogKind {
            match catalog {
                "lk" => CatalogKind::IcebergRest,
                "dl" => CatalogKind::DuckLake,
                _ => CatalogKind::reserved(catalog).unwrap_or(CatalogKind::Native),
            }
        }
        fn format_table_ref(&self, c: &str, s: &str, t: &str) -> AdapterResult<String> {
            self.0.format_table_ref(c, s, t)
        }
        fn create_table_as(&self, target: &str, select_sql: &str) -> String {
            self.0.create_table_as(target, select_sql)
        }
        fn insert_into(&self, target: &str, select_sql: &str) -> String {
            self.0.insert_into(target, select_sql)
        }
        fn merge_into(
            &self,
            target: &str,
            source_sql: &str,
            keys: &[std::sync::Arc<str>],
            update_cols: &rocky_ir::ColumnSelection,
        ) -> AdapterResult<String> {
            self.0.merge_into(target, source_sql, keys, update_cols)
        }
        fn select_clause(
            &self,
            columns: &rocky_ir::ColumnSelection,
            metadata: &[rocky_ir::MetadataColumn],
        ) -> AdapterResult<String> {
            self.0.select_clause(columns, metadata)
        }
        fn watermark_where(
            &self,
            ts: &str,
            wm: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> AdapterResult<String> {
            self.0.watermark_where(ts, wm)
        }
        fn describe_table_sql(&self, table_ref: &str) -> String {
            self.0.describe_table_sql(table_ref)
        }
        fn drop_table_sql(&self, table_ref: &str) -> String {
            self.0.drop_table_sql(table_ref)
        }
        fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>> {
            self.0.create_catalog_sql(name)
        }
        fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
            self.0.create_schema_sql(catalog, schema)
        }
        fn tablesample_clause(&self, percent: u32) -> Option<String> {
            self.0.tablesample_clause(percent)
        }
        fn insert_overwrite_partition(
            &self,
            target: &str,
            partition_filter: &str,
            select_sql: &str,
        ) -> AdapterResult<Vec<String>> {
            self.0
                .insert_overwrite_partition(target, partition_filter, select_sql)
        }
    }

    fn lake_ir(materialization: MaterializationStrategy) -> ModelIr {
        let mut ir = sample_transformation_ir();
        ir.target.catalog = "lk".into();
        ir.materialization = materialization;
        ir
    }

    #[test]
    fn full_refresh_on_an_in_place_catalog_renders_the_transaction() {
        let d = InPlaceDialect(TestDialect);
        let stmts = generate_transformation_sql(&lake_ir(MaterializationStrategy::FullRefresh), &d)
            .unwrap();
        assert_eq!(stmts.len(), 5);
        assert_eq!(stmts[0], "BEGIN TRANSACTION");
        assert!(stmts[1].contains("SELECT id, name, email"));
        assert!(stmts[2].starts_with("DELETE FROM lk.silver.dim_accounts"));
        assert!(stmts[3].contains(IN_PLACE_OVERWRITE_STAGE));
        assert_eq!(stmts[4], "COMMIT");
        // No swap: the runner hands the query to `overwrite_in_place`.
        assert!(
            full_refresh_swap(&lake_ir(MaterializationStrategy::FullRefresh), &d)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn an_atomic_catalog_of_the_same_dialect_is_unchanged() {
        let d = InPlaceDialect(TestDialect);
        let stmts = generate_transformation_sql(&sample_transformation_ir(), &d).unwrap();
        assert_eq!(stmts.len(), 1);
        assert!(refuse_on_catalog_kind(&sample_transformation_ir(), &d).is_ok());
    }

    #[test]
    fn unsupported_strategies_are_refused_naming_strategy_and_catalog() {
        let d = InPlaceDialect(TestDialect);
        let cases = [
            (MaterializationStrategy::View, "view"),
            (
                MaterializationStrategy::Merge {
                    unique_key: vec!["id".into()],
                    update_columns: rocky_ir::ColumnSelection::All,
                },
                "merge",
            ),
            (
                MaterializationStrategy::DeleteInsert {
                    partition_by: vec!["id".into()],
                },
                "delete_insert",
            ),
            (
                MaterializationStrategy::Incremental {
                    timestamp_column: "ts".into(),
                    unique_key: vec!["id".into()],
                    lookback: None,
                    filter_column: None,
                },
                "unique_key",
            ),
        ];
        for (strategy, word) in cases {
            let ir = lake_ir(strategy);
            let err = generate_transformation_sql(&ir, &d)
                .unwrap_err()
                .to_string();
            assert!(err.contains(word), "{err}");
            assert!(err.contains("catalog 'lk'"), "{err}");
        }
    }

    #[test]
    fn append_incremental_is_allowed_on_an_in_place_catalog() {
        let d = InPlaceDialect(TestDialect);
        let ir = lake_ir(MaterializationStrategy::Incremental {
            timestamp_column: "ts".into(),
            unique_key: vec![],
            lookback: None,
            filter_column: None,
        });
        assert!(refuse_on_catalog_kind(&ir, &d).is_ok());
    }

    fn ducklake_ir(strategy: MaterializationStrategy) -> ModelIr {
        let mut ir = lake_ir(strategy);
        ir.target.catalog = "dl".into();
        ir
    }

    #[test]
    fn a_ducklake_catalog_takes_every_table_strategy() {
        let d = InPlaceDialect(TestDialect);
        let supported = [
            MaterializationStrategy::FullRefresh,
            MaterializationStrategy::Ephemeral,
            MaterializationStrategy::Merge {
                unique_key: vec!["id".into()],
                update_columns: rocky_ir::ColumnSelection::All,
            },
            MaterializationStrategy::DeleteInsert {
                partition_by: vec!["id".into()],
            },
            MaterializationStrategy::Incremental {
                timestamp_column: "ts".into(),
                unique_key: vec!["id".into()],
                lookback: None,
                filter_column: None,
            },
        ];
        for strategy in supported {
            let ir = ducklake_ir(strategy);
            assert!(refuse_on_catalog_kind(&ir, &d).is_ok(), "{ir:?}");
        }
        // A DuckLake full refresh is an atomic CREATE OR REPLACE, not the
        // Iceberg transaction.
        let stmts =
            generate_transformation_sql(&ducklake_ir(MaterializationStrategy::FullRefresh), &d)
                .unwrap();
        assert_eq!(stmts.len(), 1, "{stmts:?}");
        assert!(stmts[0].contains("dl.silver.dim_accounts"), "{stmts:?}");
    }

    #[test]
    fn a_ducklake_catalog_refuses_what_it_cannot_hold() {
        let d = InPlaceDialect(TestDialect);
        let cases = [
            (MaterializationStrategy::View, "view"),
            (
                MaterializationStrategy::MaterializedView,
                "materialized_view",
            ),
            (
                MaterializationStrategy::DynamicTable {
                    target_lag: "1 hour".into(),
                },
                "dynamic_table",
            ),
            (
                MaterializationStrategy::Microbatch {
                    timestamp_column: "ts".into(),
                    granularity: rocky_ir::TimeGrain::Hour,
                },
                "microbatch",
            ),
            (
                MaterializationStrategy::ContentAddressed {
                    storage_prefix: "s3://b/t".into(),
                    partition_columns: vec![],
                },
                "content_addressed",
            ),
            (
                MaterializationStrategy::Snapshot(Box::new(rocky_ir::snapshot::SnapshotSpec {
                    unique_key: vec!["id".into()],
                    change: rocky_ir::snapshot::SnapshotChangeStrategy::Check {
                        check_cols: rocky_ir::snapshot::SnapshotCheckColumns::All,
                        updated_at: None,
                    },
                    hard_deletes: rocky_ir::snapshot::SnapshotHardDeletes::NewRecord,
                    meta_columns: rocky_ir::snapshot::SnapshotMetaColumns::default(),
                    valid_to_current: None,
                })),
                "snapshot",
            ),
        ];
        for (strategy, word) in cases {
            let err = refuse_on_catalog_kind(&ducklake_ir(strategy), &d)
                .unwrap_err()
                .to_string();
            assert!(err.contains(word), "{err}");
            assert!(err.contains("catalog 'dl'"), "{err}");
            assert!(err.contains("DuckLake"), "{err}");
        }
        let mut ir = ducklake_ir(MaterializationStrategy::FullRefresh);
        ir.format = Some(rocky_ir::LakehouseFormat::IcebergTable);
        let err = refuse_on_catalog_kind(&ir, &d).unwrap_err().to_string();
        assert!(err.contains("lakehouse `format`"), "{err}");
    }

    /// The hidden metadata catalog is refused as a target even on a native
    /// catalog of a dialect that knows nothing of DuckLake.
    #[test]
    fn a_ducklake_metadata_catalog_is_never_a_target() {
        let mut ir = sample_transformation_ir();
        ir.target.catalog = "__DuckLake_Metadata_dl".into();
        let err = refuse_on_catalog_kind(&ir, &TestDialect)
            .unwrap_err()
            .to_string();
        assert!(err.contains("DuckLake metadata catalog"), "{err}");
        assert_eq!(
            TestDialect.catalog_kind("__ducklake_metadata_x"),
            CatalogKind::DuckLakeMetadata
        );
    }

    // -----------------------------------------------------------------------
    // Staged replace (ADR-REPLACE — Trino)
    // -----------------------------------------------------------------------

    /// A dialect with no atomic replace (stands in for Trino, whose portable
    /// CTAS isn't `CREATE OR REPLACE`).
    struct PredropDialect(TestDialect);

    impl SqlDialect for PredropDialect {
        fn watermark_hold_back(
            &self,
            ts: &str,
            held_max: &chrono::DateTime<chrono::Utc>,
            nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            self.0.watermark_hold_back(ts, held_max, nulls)
        }

        fn literal_escape(&self) -> crate::traits::LiteralEscape {
            crate::traits::LiteralEscape::Standard
        }

        fn name(&self) -> &'static str {
            "predrop"
        }
        fn table_replace(&self, _catalog: &str) -> TableReplace {
            TableReplace::StagedSwap
        }
        fn rename_table_sql(&self, from: &str, to: &str, if_exists: bool) -> AdapterResult<String> {
            let if_exists = if if_exists { "IF EXISTS " } else { "" };
            Ok(format!("ALTER TABLE {if_exists}{from} RENAME TO {to}"))
        }
        fn format_table_ref(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
        ) -> AdapterResult<String> {
            self.0.format_table_ref(catalog, schema, table)
        }
        fn create_table_as(&self, target: &str, select_sql: &str) -> String {
            // Mirror Trino's plain (non-OR-REPLACE) CTAS.
            format!("CREATE TABLE {target} AS\n{select_sql}")
        }
        fn insert_into(&self, target: &str, select_sql: &str) -> String {
            self.0.insert_into(target, select_sql)
        }
        fn merge_into(
            &self,
            target: &str,
            source_sql: &str,
            keys: &[std::sync::Arc<str>],
            update_cols: &rocky_ir::ColumnSelection,
        ) -> AdapterResult<String> {
            self.0.merge_into(target, source_sql, keys, update_cols)
        }
        fn select_clause(
            &self,
            columns: &rocky_ir::ColumnSelection,
            metadata: &[rocky_ir::MetadataColumn],
        ) -> AdapterResult<String> {
            self.0.select_clause(columns, metadata)
        }
        fn watermark_where(
            &self,
            ts: &str,
            wm: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> AdapterResult<String> {
            self.0.watermark_where(ts, wm)
        }
        fn describe_table_sql(&self, table_ref: &str) -> String {
            self.0.describe_table_sql(table_ref)
        }
        fn drop_table_sql(&self, table_ref: &str) -> String {
            self.0.drop_table_sql(table_ref)
        }
        fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>> {
            self.0.create_catalog_sql(name)
        }
        fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
            self.0.create_schema_sql(catalog, schema)
        }
        fn tablesample_clause(&self, percent: u32) -> Option<String> {
            self.0.tablesample_clause(percent)
        }
        fn insert_overwrite_partition(
            &self,
            target: &str,
            partition_filter: &str,
            select_sql: &str,
        ) -> AdapterResult<Vec<String>> {
            self.0
                .insert_overwrite_partition(target, partition_filter, select_sql)
        }
    }

    fn full_refresh_transformation_ir() -> ModelIr {
        ModelIr::transformation(
            TargetRef {
                catalog: "cat".into(),
                schema: "silver".into(),
                table: "dim_accounts".into(),
            },
            MaterializationStrategy::FullRefresh,
            vec![SourceRef {
                catalog: "cat".into(),
                schema: "sch".into(),
                table: "src".into(),
            }],
            "SELECT id FROM cat.sch.src".into(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        )
    }

    #[test]
    fn full_refresh_on_a_swap_dialect_builds_a_stage_and_never_drops_the_target_first() {
        let ir = full_refresh_transformation_ir();
        let stmts = generate_transformation_sql(&ir, &PredropDialect(TestDialect)).unwrap();
        assert_eq!(
            stmts,
            [
                "CREATE TABLE cat.silver.dim_accounts__rocky_stage AS\nSELECT id FROM cat.sch.src",
                "ALTER TABLE IF EXISTS cat.silver.dim_accounts RENAME TO \
                 cat.silver.dim_accounts__rocky_old",
                "ALTER TABLE cat.silver.dim_accounts__rocky_stage RENAME TO cat.silver.dim_accounts",
                "DROP TABLE IF EXISTS cat.silver.dim_accounts__rocky_old",
            ]
        );
        // RD-009: no statement drops the target itself.
        assert!(
            !stmts.iter().any(
                |s| s.starts_with("DROP TABLE IF EXISTS cat.silver.dim_accounts\n")
                    || s == "DROP TABLE IF EXISTS cat.silver.dim_accounts"
            ),
            "{stmts:?}"
        );
    }

    #[test]
    fn full_refresh_swap_refuses_a_reserved_target_name() {
        let mut ir = full_refresh_transformation_ir();
        ir.target.table = "dim__rocky_old".into();
        let err = generate_transformation_sql(&ir, &PredropDialect(TestDialect)).unwrap_err();
        assert!(matches!(
            err,
            SqlGenError::Replace(e) if matches!(*e, crate::replace::ReplaceError::ReservedName { .. })
        ));
    }

    #[test]
    fn full_refresh_skips_drop_for_atomic_dialect() {
        // The default dialect's CTAS is `CREATE OR REPLACE`, so no pre-drop.
        let ir = full_refresh_transformation_ir();
        let stmts = generate_transformation_sql(&ir, &dialect()).unwrap();
        assert_eq!(stmts.len(), 1, "atomic dialect emits CTAS only");
        assert!(stmts[0].starts_with("CREATE OR REPLACE TABLE"));
    }
}
