//! §P4.2: identifier-list fields on IR structs — `unique_key`,
//! `partition_by`, `ColumnSelection::Explicit`, `columns_to_drop` — use
//! `Vec<Arc<str>>` so cloning a plan / drift result is refcount-cheap.
//! JSON wire format is preserved by serde's `rc` feature.
//!
//! ## Canonical-JSON convention for [`ModelIr`] / [`ProjectIr`]
//!
//! Recipe-hash determinism requires a single, predictable serialization
//! shape. The rule has three legs:
//!
//! - Every `Option<T>` field carries
//!   `#[serde(default, skip_serializing_if = "Option::is_none")]`. `None`
//!   values are absent from the JSON; the recipe-hash never sees an explicit
//!   `null`.
//! - Every `Vec<T>` field that is "conceptually optional" (empty == absent —
//!   e.g. `metadata_columns`, `unique_key`, `sources`, `column_masks`)
//!   carries `#[serde(default, skip_serializing_if = "Vec::is_empty")]`.
//! - Every `bool` field whose semantic default is `false` (e.g.
//!   `invalidate_hard_deletes`) carries
//!   `#[serde(default, skip_serializing_if = "std::ops::Not::not")]` so the
//!   key is omitted when the value is the default.
//!
//! Add new fields with the matching attribute pair so the rule stays uniform.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use rocky_sql::validation::{self, ValidationError};
use serde::{Deserialize, Serialize};

use crate::lakehouse::{LakehouseFormat, LakehouseOptions};
use crate::time_grain::TimeGrain;

/// How to materialize the target table.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "strategy")]
pub enum MaterializationStrategy {
    /// Drop and recreate the entire table.
    FullRefresh,
    /// Append rows newer than the source-side watermark.
    ///
    /// The watermark value itself is not carried on the strategy: it is
    /// runtime state read from the embedded state store before SQL
    /// generation. The SQL generator threads it into the dialect's
    /// `watermark_where` as a literal — `WHERE ts > TIMESTAMP '<prior>'`
    /// — so the WHERE clause references source only. After a successful
    /// execute the runner queries `MAX(ts) FROM target` (what was actually
    /// loaded) and persists that as the next watermark. The filter is a
    /// strict `>`, so a row that arrives later with a timestamp equal to
    /// that watermark is skipped; replication has no lookback for it.
    /// Keeping the field off the strategy means recipe-hash inputs are
    /// runtime-state-free.
    ///
    /// On a **transformation** model the watermark is read from the target
    /// instead: the model SQL's `@incremental_filter` placeholder (or, when
    /// the watermark column is a direct passthrough, a wrap of the whole
    /// model) resolves to `<col> > (SELECT MAX(<col>) FROM <target>)`, so the
    /// state store holds nothing for it. An empty `timestamp_column` there
    /// means no watermark was declared, which is refused (E037).
    Incremental {
        timestamp_column: String,
        /// Transformation only: upsert on these columns with `MERGE` instead
        /// of appending. Empty means append. Replication leaves it empty.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        unique_key: Vec<Arc<str>>,
        /// Transformation only: re-read this far below the target's
        /// `MAX(watermark)` to pick up late-arriving rows.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lookback: Option<crate::incremental::IncrementalLookback>,
        /// Transformation only: the input column `@incremental_filter`
        /// compares (`o.updated_at`, `_synced_at`) when it is not the
        /// watermark itself. `None` compares the watermark column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter_column: Option<String>,
    },
    /// Upsert based on unique key columns.
    Merge {
        unique_key: Vec<Arc<str>>,
        update_columns: ColumnSelection,
    },
    /// SQL view — no physical storage. Each query against the target
    /// re-executes the model SELECT. Cheap to refresh, expensive to read
    /// repeatedly. Supported on every warehouse (`CREATE OR REPLACE VIEW`).
    View,
    /// Materialized view — warehouse manages refresh. Supported on
    /// Databricks, Snowflake, and BigQuery. Adapters that don't support it
    /// surface a clear error at SQL-gen time.
    MaterializedView,
    /// Snowflake Dynamic Table — warehouse manages lag-based refresh.
    DynamicTable {
        /// Target lag specification (e.g., "1 hour", "downstream").
        target_lag: String,
    },
    /// Partition-keyed materialization (resolved from `StrategyConfig::TimeInterval`).
    ///
    /// Each plan instance targets exactly one partition. The runtime populates
    /// `window` per partition before SQL generation; static planning leaves it `None`.
    TimeInterval {
        /// Output column that holds the partition value.
        time_column: String,
        /// Partition granularity.
        granularity: TimeGrain,
        /// The specific partition window being computed by this plan instance.
        /// `Some(...)` when invoked by the runtime; `None` during static planning.
        window: Option<PartitionWindow>,
    },
    /// Ephemeral model — never materialized and renders no statement. The
    /// compiler inlines its SQL as a CTE into each consumer's `sql`, so a
    /// consumer's IR already carries it.
    Ephemeral,
    /// Delete matching rows by partition key, then insert fresh data.
    /// Common dbt pattern for partition-based incremental loads where
    /// MERGE overhead is unnecessary.
    DeleteInsert {
        /// Column(s) used to identify the partition to delete before inserting.
        partition_by: Vec<Arc<str>>,
    },
    /// Alias for `TimeInterval` with sensible defaults. Processes data
    /// in micro-batches based on a timestamp column. dbt-compatible naming.
    Microbatch {
        /// Timestamp column that defines micro-batch boundaries.
        timestamp_column: String,
        /// Batch granularity (default: Hour).
        granularity: TimeGrain,
    },
    /// Content-addressed write to a Delta UniForm table.
    ///
    /// The model's SELECT is executed by the runtime; the resulting rows
    /// are written as content-hash-named Parquet files via the
    /// `rocky_iceberg::uniform_writer` library. Each run **replaces** the
    /// table with one `_delta_log/{N}.json` commit that removes the live
    /// files not in the new output and adds the new ones (no commit when
    /// the output is unchanged). A Delta checkpoint makes the write refuse.
    /// Cross-engine reads (DuckDB iceberg_scan, Iceberg-aware Trino, ...)
    /// require `MSCK REPAIR TABLE ... SYNC METADATA` after each commit; the
    /// runtime issues this automatically.
    ///
    /// SQL generation does not run for this strategy — `sql_gen` returns
    /// an error, and the runner takes over the materialization path. See
    /// `rocky_iceberg::uniform_writer` for the writer surface.
    ContentAddressed {
        /// Object-store key prefix containing `_delta_log/` and the
        /// table's Parquet files. Typically `s3://<bucket>/<path>/<table>`
        /// for AWS-backed deployments. Resolved at config-parse time; the
        /// runtime constructs an `ObjectStore` from this.
        storage_prefix: String,
        /// If non-empty, the model's SELECT must produce exactly these
        /// partition columns. The runtime pre-groups rows by partition
        /// tuple and emits one `add` action per group, all in the run's one
        /// commit. Empty means the target is unpartitioned.
        ///
        /// At runtime, this list is asserted equal to what
        /// `UniformWriter::discover()` returns; mismatch is a hard error.
        partition_columns: Vec<String>,
    },
    /// SCD Type 2 snapshot of the model's SELECT (dbt `snapshot` parity).
    ///
    /// Each run closes the current version of every changed key and inserts
    /// a new version; `hard_deletes` decides what happens to keys that leave
    /// the result. SQL generation needs the model's output column list, so
    /// the runner resolves it from the existing target (`describe_table`)
    /// and `sql_gen` falls back to the typed columns for `plan`/`emit-sql`.
    Snapshot(Box<crate::snapshot::SnapshotSpec>),
}

/// A single partition's time window, used to substitute `@start_date` /
/// `@end_date` placeholders in the model SQL and to build the WHERE filter
/// for `INSERT OVERWRITE PARTITION`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionWindow {
    /// Canonical partition key (see `TimeGrain::format_str`), e.g. `"2026-04-07"`.
    pub key: String,
    /// `@start_date` placeholder value (inclusive).
    pub start: DateTime<Utc>,
    /// `@end_date` placeholder value (exclusive).
    pub end: DateTime<Utc>,
}

/// Reference to a source table (three-part name).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceRef {
    pub catalog: String,
    pub schema: String,
    pub table: String,
}

impl SourceRef {
    /// Returns the fully-qualified three-part name (`catalog.schema.table`).
    pub fn full_name(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.schema, self.table)
    }

    /// Returns the fully-qualified name after validating each component is a safe SQL identifier.
    ///
    /// Use this instead of `full_name()` when the result will be interpolated into SQL.
    pub fn validated_full_name(&self) -> Result<String, ValidationError> {
        validation::format_table_ref(&self.catalog, &self.schema, &self.table)
    }
}

/// Reference to a target table (templates resolved at plan time).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetRef {
    /// Template like `{client}_warehouse`, resolved with parsed schema components.
    pub catalog: String,
    /// Template like `raw__{regions}__{connector}`, resolved with parsed schema components.
    pub schema: String,
    pub table: String,
}

impl TargetRef {
    /// Returns the fully-qualified three-part name (`catalog.schema.table`).
    pub fn full_name(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.schema, self.table)
    }

    /// Returns the fully-qualified name after validating each component is a safe SQL identifier.
    ///
    /// Use this instead of `full_name()` when the result will be interpolated into SQL.
    pub fn validated_full_name(&self) -> Result<String, ValidationError> {
        validation::format_table_ref(&self.catalog, &self.schema, &self.table)
    }
}

/// Which columns to select.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ColumnSelection {
    /// `SELECT *`
    All,
    /// `SELECT col1, col2, ...`
    Explicit(Vec<Arc<str>>),
}

/// Extra columns to add during replication (e.g., `CAST(NULL AS STRING) AS _loaded_by`).
///
/// Every dialect renders one of these as `CAST({value} AS {data_type}) AS {name}`
/// inside the replication SELECT, splicing all three fields raw. So all three
/// are validated here, at the one boundary every path crosses:
///
/// - `name` — [`validation::validate_identifier`]
/// - `data_type` — [`validation::validate_sql_type`]
/// - `value` — [`validation::reject_statement_terminator`]
///
/// `value` is an SQL *expression* by design (`NULL`, `current_timestamp()`,
/// `'{tenant}'`), so it cannot be an identifier allowlist. It is **not**
/// trusted input: `rocky-cli` resolves `{placeholder}`s in it from source
/// schema names read back from the warehouse. Construct through
/// [`MetadataColumn::new`] *after* that substitution so the resolved text is
/// what gets scanned; `rocky_core::schema::resolve_metadata_columns` is the
/// production producer and additionally holds every substituted component to
/// a plain identifier.
///
/// # Why the fields are private
///
/// `#[non_exhaustive]` alone would stop a struct literal in another crate but
/// not `col.value = hostile;` on a benignly-constructed one. Private fields
/// plus [`Self::name`] / [`Self::data_type`] / [`Self::value`] readers make
/// [`MetadataColumn::new`] and [`Deserialize`] the only two ways to obtain
/// one — and both validate. (`new_unchecked` is a third, gated behind the
/// `test-support` feature and off in a normal build.) The JSON shape is
/// unchanged: `Serialize` is still derived over the same three fields.
///
/// # Bound
///
/// The `value` scan refuses a statement terminator; it does not bound reads
/// or track parentheses. A `value` the project author writes can still be a
/// correlated subquery. That is the documented posture for every SQL fragment
/// Rocky accepts from config, not a gap specific to this field — and it is
/// why warehouse-derived substitutions are held to the stricter identifier
/// rule one layer up.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "MetadataColumnRepr")]
#[non_exhaustive]
pub struct MetadataColumn {
    name: String,
    data_type: String,
    value: String,
}

/// Deserialization shadow for [`MetadataColumn`].
///
/// `#[serde(try_from)]` needs a plain struct to decode into before the
/// validating conversion runs. Field names and types must mirror
/// [`MetadataColumn`] exactly — the JSON shape is unchanged, only the
/// acceptance rule is added.
#[derive(Deserialize)]
struct MetadataColumnRepr {
    name: String,
    data_type: String,
    value: String,
}

impl TryFrom<MetadataColumnRepr> for MetadataColumn {
    type Error = ValidationError;

    fn try_from(repr: MetadataColumnRepr) -> Result<Self, Self::Error> {
        Self::new(repr.name, repr.data_type, repr.value)
    }
}

impl MetadataColumn {
    /// Builds a validated metadata column.
    ///
    /// Call this **after** any `{placeholder}` substitution, so the text that
    /// actually reaches `select_clause` is the text that was scanned.
    ///
    /// # Errors
    ///
    /// [`ValidationError::InvalidIdentifier`] / [`ValidationError::EmptyIdentifier`]
    /// for `name`, [`ValidationError::InvalidSqlType`] /
    /// [`ValidationError::EmptySqlType`] for `data_type`, and
    /// [`ValidationError::StatementTerminator`],
    /// [`ValidationError::UnterminatedSqlRegion`] or
    /// [`ValidationError::AmbiguousSqlToken`] for `value`.
    pub fn new(
        name: impl Into<String>,
        data_type: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<Self, ValidationError> {
        let name = name.into();
        let data_type = data_type.into();
        let value = value.into();
        validation::validate_identifier(&name)?;
        validation::validate_sql_type(&data_type)?;
        validation::reject_statement_terminator("metadata_columns[].value", &value)?;
        Ok(Self {
            name,
            data_type,
            value,
        })
    }

    /// The output column alias. A validated SQL identifier.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The cast target type. Validated by
    /// [`validation::validate_sql_type`].
    pub fn data_type(&self) -> &str {
        &self.data_type
    }

    /// The SQL expression cast into the column. Scanned by
    /// [`validation::reject_statement_terminator`].
    pub fn value(&self) -> &str {
        &self.value
    }

    /// Builds a metadata column **without** validating any field.
    ///
    /// Exists so tests can construct the hostile inputs that
    /// [`MetadataColumn::new`] refuses, and drive them at a dialect's
    /// `select_clause` to prove the adapter-level defence in depth is live.
    ///
    /// Gated behind the `test-support` feature, which no normal build enables
    /// — a `#[doc(hidden)]` `pub fn` is documentation, not access control.
    /// Enable it in `[dev-dependencies]` only.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new_unchecked(
        name: impl Into<String>,
        data_type: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            data_type: data_type.into(),
            value: value.into(),
        }
    }
}

/// Governance configuration for catalog/schema lifecycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GovernanceConfig {
    pub permissions_file: Option<String>,
    pub auto_create_catalogs: bool,
    pub auto_create_schemas: bool,
}

/// Tracks the last-seen watermark for incremental loads.
///
/// `last_value` is the `MAX(timestamp_column)` over the **target** after the
/// last successful incremental or microbatch run — the rows actually loaded.
/// The runner queries it post-execute (`resolve_new_watermark`) and persists
/// the value here; the next run reads it back and threads it into the
/// dialect's `watermark_where` clause as a literal (no correlated subquery
/// against target).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatermarkState {
    /// The `MAX(timestamp_column)` over the target after the last successful run.
    pub last_value: DateTime<Utc>,
    /// When this watermark was recorded.
    pub updated_at: DateTime<Utc>,
    /// A copy appended rows after `last_value` was recorded, and its new
    /// watermark was not stored (the target `MAX` read failed, or the write's
    /// outcome is unknown). Appending again from `last_value` could add the
    /// same rows twice, so the next append refuses the table (#2902). Any new
    /// watermark write clears it: `rocky state reconcile-watermark`, a
    /// recovery re-read of the target, or a `full_refresh` copy.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub append_unconfirmed: bool,
}

/// Column metadata from DESCRIBE TABLE.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

/// Three-part table reference.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct TableRef {
    pub catalog: String,
    pub schema: String,
    pub table: String,
}

impl TableRef {
    /// Returns the fully-qualified three-part name (`catalog.schema.table`).
    pub fn full_name(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.schema, self.table)
    }

    /// Returns the fully-qualified name after validating each component is a safe SQL identifier.
    ///
    /// Use this instead of `full_name()` when the result will be interpolated into SQL.
    pub fn validated_full_name(&self) -> Result<String, ValidationError> {
        validation::format_table_ref(&self.catalog, &self.schema, &self.table)
    }

    /// Returns a key suitable for state store lookups.
    pub fn state_key(&self) -> String {
        self.full_name()
    }
}

impl std::fmt::Display for TableRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.catalog, self.schema, self.table)
    }
}

/// Result of drift detection between source and target columns.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriftResult {
    pub table: TableRef,
    pub drifted_columns: Vec<DriftedColumn>,
    pub action: DriftAction,
    /// Columns present in the source but absent from the target — the
    /// target needs an `ALTER TABLE ADD COLUMN` before the next
    /// incremental INSERT can succeed (otherwise BigQuery rejects with
    /// `Inserted row has wrong column count`, and Snowflake/Databricks
    /// have analogous failures). Populated by [`detect_drift`].
    #[serde(default)]
    pub added_columns: Vec<ColumnInfo>,
    /// Columns in grace period (present in target, absent from source, not yet expired).
    #[serde(default)]
    pub grace_period_columns: Vec<GracePeriodColumn>,
    /// Columns whose grace period has expired and should be dropped from the target.
    #[serde(default)]
    pub columns_to_drop: Vec<Arc<str>>,
}

/// A single column that has drifted between source and target.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriftedColumn {
    pub name: String,
    pub source_type: String,
    pub target_type: String,
}

/// A column that exists in the target but has been dropped from the source
/// and is being kept during a grace period. After the grace period expires
/// the column is removed from the target table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GracePeriodColumn {
    /// Column name.
    pub name: String,
    /// Column data type in the target.
    pub data_type: String,
    /// When the column was first detected as missing from the source.
    pub first_seen_at: DateTime<Utc>,
    /// When the grace period expires.
    pub expires_at: DateTime<Utc>,
    /// Days remaining until the column is dropped.
    pub days_remaining: u32,
}

/// What to do when drift is detected.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum DriftAction {
    /// Drop target table and do a full refresh.
    DropAndRecreate,
    /// ALTER TABLE to change column types (future).
    AlterColumnTypes,
    /// Log a warning but take no action.
    Ignore,
}

/// A permission grant on a catalog or schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Grant {
    pub principal: String,
    pub permission: Permission,
    pub target: GrantTarget,
}

/// Databricks permissions that Rocky manages.
///
/// `Ord` / `PartialOrd` are derived so that callers which need a
/// deterministic enumeration (e.g. [`crate::role_graph::flatten_role_graph`]
/// collecting permissions into a `BTreeSet`) get a stable ordering keyed by
/// the declaration order below, independent of input traversal order.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Permission {
    Browse,
    UseCatalog,
    UseSchema,
    Select,
    Modify,
    Manage,
}

impl std::fmt::Display for Permission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Permission::Browse => write!(f, "BROWSE"),
            Permission::UseCatalog => write!(f, "USE CATALOG"),
            Permission::UseSchema => write!(f, "USE SCHEMA"),
            Permission::Select => write!(f, "SELECT"),
            Permission::Modify => write!(f, "MODIFY"),
            Permission::Manage => write!(f, "MANAGE"),
        }
    }
}

impl std::str::FromStr for Permission {
    type Err = UnknownPermission;

    /// Parse one of the managed Rocky permissions from its canonical
    /// uppercase spelling (`"SELECT"`, `"USE CATALOG"`, ...).
    ///
    /// Unknown strings return [`UnknownPermission`] so callers can surface
    /// a typed error (e.g. [`crate::role_graph::RoleGraphError::UnknownPermission`])
    /// rather than silently skipping the entry.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "BROWSE" => Ok(Permission::Browse),
            "USE CATALOG" => Ok(Permission::UseCatalog),
            "USE SCHEMA" => Ok(Permission::UseSchema),
            "SELECT" => Ok(Permission::Select),
            "MODIFY" => Ok(Permission::Modify),
            "MANAGE" => Ok(Permission::Manage),
            other => Err(UnknownPermission(other.to_string())),
        }
    }
}

/// Error returned by [`Permission`]'s `FromStr` impl when the input string
/// isn't one of the managed permissions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownPermission(pub String);

impl std::fmt::Display for UnknownPermission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unknown permission: {}", self.0)
    }
}

impl std::error::Error for UnknownPermission {}

/// Target of a GRANT/REVOKE statement.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum GrantTarget {
    Catalog(String),
    Schema { catalog: String, schema: String },
}

/// The diff between desired and current permissions.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PermissionDiff {
    pub grants_to_add: Vec<Grant>,
    pub grants_to_revoke: Vec<Grant>,
}

/// A role with its fully flattened permission set, after walking the
/// `inherits` DAG and deduplicating.
///
/// Produced by `rocky_core::role_graph::flatten_role_graph` and consumed
/// by `rocky_core::traits::GovernanceAdapter::reconcile_role_graph`. The
/// `flattened_permissions` list is deterministically sorted via
/// [`Permission`]'s `Ord` impl so adapter-level SQL generation is stable
/// across runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedRole {
    /// Role name, matching the key in the owning `BTreeMap`.
    pub name: String,
    /// Union of the role's own permissions and every ancestor's
    /// permissions, deduplicated and sorted.
    pub flattened_permissions: Vec<Permission>,
    /// Immediate parents declared via the role's `inherits` list,
    /// preserved verbatim for audit/debug reporting — **not** the full
    /// transitive closure.
    pub inherits_from: Vec<String>,
}

/// A single resolved column-masking instruction.
///
/// Policy lives in `rocky_core::config::RockyConfig` (workspace-default
/// `[mask]` block plus optional per-env `[mask.<env>]` overrides). The
/// resolution-as-applied — column name plus the strategy chosen for the
/// active environment — is captured here so the recipe-hash reflects what
/// the warehouse actually sees.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMask {
    /// Column name, interned for cheap cloning.
    pub column: Arc<str>,
    /// Resolved strategy for the active environment.
    pub strategy: crate::mask::MaskStrategy,
}

/// Per-model cost ceiling — the maximum allowed spend for a single run.
///
/// Both fields are optional; a `CostBudget` with both fields `None` is
/// collapsed to `cost_ceiling = None` by the sidecar-to-IR conversion in
/// `rocky-core::models::Model::to_model_ir()`. Callers that want to check
/// whether the budget carries any constraint should use [`CostBudget::is_empty`].
///
/// This type carries only the *cost dimensions* (`max_usd`,
/// `max_bytes_scanned`). Policy fields (`on_breach`, `max_duration_ms`) live
/// on `rocky-core::config::ModelBudgetConfig` and are not part of the IR.
///
/// Serialized following the canonical-JSON rule: each `Option` field is
/// omitted when `None` so the recipe-hash never sees a stale `null`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CostBudget {
    /// Maximum allowed cost in USD for a single run of this model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_usd: Option<f64>,
    /// Maximum bytes scanned for a single run of this model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes_scanned: Option<u64>,
}

impl CostBudget {
    /// Returns `true` when neither cost field is set.
    ///
    /// Used by `to_model_ir()` to avoid storing a vacuous
    /// `Some(CostBudget { None, None })` which would pollute recipe-hashes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.max_usd.is_none() && self.max_bytes_scanned.is_none()
    }
}

/// Per-model intermediate representation.
///
/// Carries everything Rocky needs to know about a single model to generate
/// SQL, run governance, and compute a recipe-hash: the SQL itself, the
/// typed output columns, the lineage edges that target this model, the
/// materialization strategy, governance metadata, the resolved
/// column-masking plan for the active environment, and the source / target
/// table refs plus variant-specific metadata (column selection, metadata
/// columns, snapshot key/timestamp, lakehouse format).
///
/// `ModelIr` is an internal contract. It does not derive `JsonSchema` and
/// is not part of the public CLI output schema; consumers outside the
/// engine should depend on the typed `*Output` structs in
/// `rocky-cli::output` instead.
///
/// ## Flat-fields design
///
/// Variant-specific fields ([`Self::source`], [`Self::columns`],
/// [`Self::unique_key`], ...) live as flat optional / empty-default fields
/// on [`ModelIr`] rather than inside a nested `kind: ModelKind` enum. The
/// canonical-JSON convention (skip `None`, skip empty `Vec`, skip default
/// `bool`) keeps the per-variant JSON shape compact, and a single struct
/// makes the recipe-hash easier to reason about — there is no enum
/// discriminant to canonicalise. Variant inference happens via
/// [`Self::variant`], which classifies the IR by which variant-specific
/// fields are populated.
///
/// All optional fields follow the canonical-JSON rule documented at the
/// top of this module.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelIr {
    /// Stable identifier for this model (project-unique).
    pub name: Arc<str>,
    /// User-written SQL for this model. The SQL string is the load-bearing
    /// recipe-hash input: text changes (even comments) hash to a different
    /// value.
    pub sql: String,
    /// What [`Self::skip_hash`] reads instead of [`Self::sql`], set with
    /// [`Self::set_skip_sql`]. Never serialized, so it is in no recipe hash.
    #[serde(skip)]
    pub skip_sql: Option<SkipSql>,
    /// Inferred output columns. May be empty when typecheck partial-failed
    /// or the model uses `SELECT *` against an upstream that hasn't been
    /// typechecked yet.
    pub typed_columns: Vec<crate::types::TypedColumn>,
    /// Column-level lineage edges whose target is this model. Cross-model
    /// edges that originate elsewhere appear in the consumer's slice.
    pub lineage_edges: Vec<crate::lineage::LineageEdge>,
    /// How the warehouse should materialize this model.
    ///
    /// Recipe-hash invariant: when this strategy is
    /// [`MaterializationStrategy::TimeInterval`], the `window` field MUST
    /// be `None` at hash time. The static plan emits `None`; the runtime
    /// fills `Some(...)` per partition. Hashing the resolved partition
    /// would yield a different recipe-hash for every partition of the same
    /// model, defeating content-addressed write semantics.
    pub materialization: MaterializationStrategy,
    /// Governance metadata (catalog/schema lifecycle policy).
    pub governance: GovernanceConfig,
    /// Target table reference. Required on every variant.
    pub target: TargetRef,
    /// Resolved column masks for the active environment. Populated at IR
    /// construction by reading
    /// `rocky_core::config::RockyConfig::resolve_mask_for_env`. Empty when no
    /// classifications matched or every resolved strategy was
    /// [`crate::mask::MaskStrategy::None`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_masks: Vec<ColumnMask>,
    /// Single-source ref. `Some` for [`ModelIrVariant::Replication`] and
    /// [`ModelIrVariant::Snapshot`]; `None` for
    /// [`ModelIrVariant::Transformation`] (which uses [`Self::sources`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceRef>,
    /// Multi-source refs (joins). Populated for
    /// [`ModelIrVariant::Transformation`]; empty for
    /// [`ModelIrVariant::Replication`] and [`ModelIrVariant::Snapshot`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<SourceRef>,
    /// Column selection. `Some` for [`ModelIrVariant::Replication`]; `None`
    /// for other variants (which select via the `sql` field).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<ColumnSelection>,
    /// Extra columns added during replication (e.g.
    /// `CAST(NULL AS STRING) AS _loaded_by`). Populated for
    /// [`ModelIrVariant::Replication`]; empty otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metadata_columns: Vec<MetadataColumn>,
    /// Columns that uniquely identify a snapshot row. Populated for
    /// [`ModelIrVariant::Snapshot`]; empty otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unique_key: Vec<Arc<str>>,
    /// Column used to detect changes for SCD2 snapshots. `Some` for
    /// [`ModelIrVariant::Snapshot`]; `None` otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// When true, invalidate rows deleted from source. Only meaningful
    /// for [`ModelIrVariant::Snapshot`]; `false` otherwise.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub invalidate_hard_deletes: bool,
    /// Optional lakehouse table format (Delta, Iceberg, ...). `None` for
    /// non-transformation models.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<LakehouseFormat>,
    /// Format-specific options (partitioning, clustering, properties).
    /// `None` for non-transformation models.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_options: Option<LakehouseOptions>,
    /// Declared per-model cost ceiling from the `[budget]` sidecar block.
    ///
    /// `None` means no ceiling was declared (or only policy fields like
    /// `on_breach` were set — those stay in `rocky-core::config`). `Some`
    /// means the user declared at least one cost dimension in their sidecar.
    ///
    /// # Runtime wiring
    ///
    /// Enforcement is wired: `rocky compile` runs
    /// `cost_check::check_cost_ceilings` against the DAG-propagated
    /// estimates from `propagate_costs`, and `rocky plan` runs
    /// `check_cost_ceilings_plan`. Both compare each model's declared
    /// ceiling against the estimated cost and emit a diagnostic on breach.
    /// What remains pending is *real* warehouse statistics: today the
    /// estimates come from offline heuristics, not live
    /// `CatalogClient::table_stats` lookups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_ceiling: Option<CostBudget>,
}

/// Inferred variant tag for a [`ModelIr`].
///
/// Returned by [`ModelIr::variant`]. The inference rule (snapshot wins
/// over replication, replication wins over transformation) is centralised
/// in [`ModelIr::variant`].
///
/// Serialises as lowercase (`"replication"` / `"transformation"` /
/// `"snapshot"`) so error messages and JSON output stay aligned with the
/// pre-typed-enum string convention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelIrVariant {
    Replication,
    Transformation,
    Snapshot,
}

impl ModelIrVariant {
    /// Lowercase wire name. Used by [`std::fmt::Display`] and by callers
    /// that need the raw `&'static str` (e.g. error-template assertions).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Replication => "replication",
            Self::Transformation => "transformation",
            Self::Snapshot => "snapshot",
        }
    }
}

impl std::fmt::Display for ModelIrVariant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A second spelling of a model's SQL, for [`ModelIr::skip_hash`] only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkipSql {
    /// The [`ModelIr::sql`] it stands in for.
    for_sql: String,
    hashed: String,
}

impl ModelIr {
    /// Make [`Self::skip_hash`] read `hashed` in place of the current SQL.
    ///
    /// For a rewrite that changes how the SQL is spelled and not what it
    /// reads or returns. A later change to [`Self::sql`] drops the stand-in.
    pub fn set_skip_sql(&mut self, hashed: String) {
        self.skip_sql = Some(SkipSql {
            for_sql: self.sql.clone(),
            hashed,
        });
    }

    /// Construct a replication-shaped [`ModelIr`] directly.
    ///
    /// Variant inference (see [`Self::variant`]) returns
    /// [`ModelIrVariant::Replication`] for any IR built by this constructor,
    /// since `columns` is `Some` and snapshot-shape fields stay empty.
    ///
    /// `name` defaults to `target.table`; `sql`, `typed_columns`,
    /// `lineage_edges`, `sources`, `column_masks`, `unique_key`,
    /// `updated_at`, `invalidate_hard_deletes`, `format`, and
    /// `format_options` default to their zero values. Callers that need
    /// richer typed-column or lineage data should mutate those fields
    /// after construction.
    pub fn replication(
        target: TargetRef,
        strategy: MaterializationStrategy,
        source: SourceRef,
        columns: ColumnSelection,
        metadata_columns: Vec<MetadataColumn>,
        governance: GovernanceConfig,
    ) -> Self {
        Self {
            skip_sql: None,
            name: Arc::from(target.table.as_str()),
            sql: String::new(),
            typed_columns: Vec::new(),
            lineage_edges: Vec::new(),
            materialization: strategy,
            governance,
            target,
            column_masks: Vec::new(),
            source: Some(source),
            sources: Vec::new(),
            columns: Some(columns),
            metadata_columns,
            unique_key: Vec::new(),
            updated_at: None,
            invalidate_hard_deletes: false,
            format: None,
            format_options: None,
            cost_ceiling: None,
        }
    }

    /// Construct a transformation-shaped [`ModelIr`] directly.
    ///
    /// Variant inference (see [`Self::variant`]) returns
    /// [`ModelIrVariant::Transformation`] for any IR built by this
    /// constructor — `columns` stays `None` and snapshot-shape fields
    /// stay empty.
    ///
    /// `name` defaults to `target.table`. Callers that have a richer
    /// project-unique identifier (e.g. the compiler-side
    /// `rocky_core::models::Model::to_model_ir`) should mutate `name` after
    /// construction. `typed_columns`, `lineage_edges`, `column_masks`,
    /// `source`, `metadata_columns`, `unique_key`, `updated_at`, and
    /// `invalidate_hard_deletes` default to their zero values.
    pub fn transformation(
        target: TargetRef,
        strategy: MaterializationStrategy,
        sources: Vec<SourceRef>,
        sql: String,
        governance: GovernanceConfig,
        format: Option<LakehouseFormat>,
        format_options: Option<LakehouseOptions>,
    ) -> Self {
        Self {
            skip_sql: None,
            name: Arc::from(target.table.as_str()),
            sql,
            typed_columns: Vec::new(),
            lineage_edges: Vec::new(),
            materialization: strategy,
            governance,
            target,
            column_masks: Vec::new(),
            source: None,
            sources,
            columns: None,
            metadata_columns: Vec::new(),
            unique_key: Vec::new(),
            updated_at: None,
            invalidate_hard_deletes: false,
            format,
            format_options,
            cost_ceiling: None,
        }
    }

    /// Construct a snapshot-shaped [`ModelIr`] directly.
    ///
    /// `materialization` is fixed at [`MaterializationStrategy::FullRefresh`]
    /// to match the existing snapshot SQL-gen contract — SCD2 logic is
    /// implicit in [`crate::sql_gen::generate_snapshot_sql`] and does not
    /// depend on a strategy variant.
    ///
    /// `name` defaults to `target.table`. `sql`, `typed_columns`,
    /// `lineage_edges`, `sources`, `column_masks`, `columns`,
    /// `metadata_columns`, `format`, and `format_options` default to their
    /// zero values.
    pub fn snapshot(
        target: TargetRef,
        source: SourceRef,
        unique_key: Vec<Arc<str>>,
        updated_at: String,
        invalidate_hard_deletes: bool,
        governance: GovernanceConfig,
    ) -> Self {
        Self {
            skip_sql: None,
            name: Arc::from(target.table.as_str()),
            sql: String::new(),
            typed_columns: Vec::new(),
            lineage_edges: Vec::new(),
            materialization: MaterializationStrategy::FullRefresh,
            governance,
            target,
            column_masks: Vec::new(),
            source: Some(source),
            sources: Vec::new(),
            columns: None,
            metadata_columns: Vec::new(),
            unique_key,
            updated_at: Some(updated_at),
            invalidate_hard_deletes,
            format: None,
            format_options: None,
            cost_ceiling: None,
        }
    }

    /// Compute the recipe-hash of this model.
    ///
    /// The hash is `blake3` over a canonical JSON encoding of `self`: keys
    /// sorted, no insignificant whitespace, `Option::None` skipped per the
    /// canonical-JSON rule documented at the top of this module.
    ///
    /// Determinism contract: given two byte-identical [`ModelIr`] values
    /// the returned hash is byte-identical. Mutating any input field
    /// (SQL, typed columns, lineage edges, materialization, governance,
    /// resolved masks, source/target refs, snapshot key/timestamp,
    /// lakehouse format) changes the hash.
    ///
    /// # Panics
    ///
    /// Panics if `self` cannot be serialized to JSON. All fields on
    /// [`ModelIr`] derive `Serialize` over infallible primitives, so this
    /// only fires on a programming error (e.g. a `Map` with non-string
    /// keys introduced after this comment was written).
    pub fn recipe_hash(&self) -> blake3::Hash {
        let canonical = canonical_json(self);
        blake3::hash(canonical.as_bytes())
    }

    /// Canonical-JSON encoding of this model.
    ///
    /// The exact byte string [`Self::recipe_hash`] hashes: keys sorted at
    /// every nesting level, no insignificant whitespace, `Option::None`
    /// fields absent. Round-trips through [`serde_json`] back into a
    /// [`ModelIr`] without loss.
    ///
    /// This is the form an **offline verifier** embeds and re-reads: given
    /// the stored canonical JSON, a third party can deserialize it back into
    /// a [`ModelIr`] and recompute [`Self::skip_hash`] independently, without
    /// trusting the runtime that produced it. It attests an *input-logic
    /// match* only — never that re-executing the model would reproduce a
    /// given output (see [`Self::skip_hash`]'s caveat on non-deterministic
    /// SQL).
    ///
    /// # Panics
    ///
    /// Panics under the same condition as [`Self::recipe_hash`]: a
    /// programming error that makes `self` non-JSON-encodable.
    #[must_use]
    pub fn canonical_json(&self) -> String {
        canonical_json(self)
    }

    /// Best-effort *cosmetic-invariant* key for this model's logic.
    ///
    /// Unlike [`Self::recipe_hash`] — which hashes the raw `sql` text so a
    /// whitespace or comment edit changes the value — `skip_hash` hashes a
    /// **normalised** projection: the model's SQL re-emitted through
    /// [`rocky_sql::normalize`] (comments stripped, whitespace collapsed,
    /// keyword case folded, table and CTE alias names kept as written)
    /// plus the already-typed structural facts (output columns,
    /// materialisation, target, sources, masks, governance, lakehouse
    /// format, ...). Two models that differ only in cosmetic SQL edits map to
    /// the **same** `skip_hash`; any semantic difference (a `WHERE` predicate,
    /// a selected column, the materialisation strategy, a column mask) maps to
    /// a **different** one.
    ///
    /// This is a heuristic equivalence key, **not** a guarantee of result
    /// equivalence. Equal `skip_hash` means "the logic looks unchanged"; it
    /// says nothing about non-deterministic SQL (timestamps, randomness,
    /// session settings, user-defined functions) — those are screened
    /// separately by [`rocky_sql::determinism`]. Never present an equal
    /// `skip_hash` to a user as proof that two runs produce identical output.
    ///
    /// # Returns
    ///
    /// `None` — a never-equal sentinel — when the model cannot be safely
    /// canonicalised: its SQL does not re-parse through the normaliser, or
    /// `typed_columns` is empty (a partial typecheck). A `None` model is never
    /// equal to any other, so a caller comparing two `skip_hash` values can
    /// never wrongly treat such a model as unchanged.
    ///
    /// # Call-time contract
    ///
    /// Call this on the **static** form of the IR — the
    /// [`MaterializationStrategy::TimeInterval`] `window` must be `None`, the
    /// same invariant [`Self::recipe_hash`] requires. Hashing a resolved
    /// partition window would yield a different `skip_hash` per partition,
    /// defeating the partition-invariant intent. See [`SkipHashProjection`].
    #[must_use]
    pub fn skip_hash(&self) -> Option<blake3::Hash> {
        if self.typed_columns.is_empty() {
            return None;
        }
        let sql = match &self.skip_sql {
            Some(skip) if skip.for_sql == self.sql => &skip.hashed,
            _ => &self.sql,
        };
        let normalized_sql = rocky_sql::normalize::normalize(sql)?;
        let projection = SkipHashProjection {
            normalizer_version: NORMALIZER_VERSION,
            normalized_sql,
            typed_columns: &self.typed_columns,
            materialization: &self.materialization,
            target: &self.target,
            source: self.source.as_ref(),
            sources: &self.sources,
            columns: self.columns.as_ref(),
            metadata_columns: &self.metadata_columns,
            unique_key: &self.unique_key,
            updated_at: self.updated_at.as_deref(),
            invalidate_hard_deletes: self.invalidate_hard_deletes,
            column_masks: &self.column_masks,
            governance: &self.governance,
            format: self.format.as_ref(),
            format_options: self.format_options.as_ref(),
        };
        let canonical = canonical_json(&projection);
        Some(blake3::hash(canonical.as_bytes()))
    }

    /// Predicate underlying variant inference for snapshot. The single
    /// source of truth shared by [`Self::variant`]. Snapshot takes
    /// priority over replication in inference: if both `unique_key`
    /// (non-empty) and `updated_at` (`Some`) are populated the IR is
    /// classified as a snapshot regardless of which other variant-
    /// specific fields are also set.
    fn is_snapshot_shaped(&self) -> bool {
        !self.unique_key.is_empty() && self.updated_at.is_some()
    }

    /// Inferred [`ModelIrVariant`] for this IR.
    ///
    /// Inference rules: snapshot-shaped (`unique_key` non-empty AND
    /// `updated_at` `Some`) → [`ModelIrVariant::Snapshot`]; replication-
    /// shaped (`columns` `Some`) → [`ModelIrVariant::Replication`];
    /// otherwise → [`ModelIrVariant::Transformation`].
    ///
    /// Callers that need just the lowercase string form (e.g. error
    /// message templating, JSON output) reach for [`ModelIrVariant::as_str`]
    /// or the `Display` impl.
    pub fn variant(&self) -> ModelIrVariant {
        if self.is_snapshot_shaped() {
            ModelIrVariant::Snapshot
        } else if self.columns.is_some() {
            ModelIrVariant::Replication
        } else {
            ModelIrVariant::Transformation
        }
    }
}

/// Project-level intermediate representation.
///
/// Thin wrapper that pairs the per-model IRs with the project's DAG and
/// the cross-model lineage edges. Project-level recipe-hash is *derived*
/// from the per-model hashes; it is not stored on this struct.
///
/// `ProjectIr` is an internal contract and does not derive `JsonSchema`
/// (see [`ModelIr`] for the rationale).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectIr {
    /// All models in this project. Ordering is caller-defined; the
    /// project-level recipe-hash sorts by per-model hash before combining.
    pub models: Vec<ModelIr>,
    /// DAG nodes describing model-to-model dependencies. Use
    /// [`crate::dag::topological_sort`] or
    /// [`crate::dag::execution_layers`] to derive an execution order.
    pub dag: Vec<crate::dag::DagNode>,
    /// Full cross-model column-level lineage. Each [`ModelIr`] also carries
    /// the slice of edges that target it; this field is the union and is
    /// the canonical store.
    pub lineage_edges: Vec<crate::lineage::LineageEdge>,
}

impl ProjectIr {
    /// Compute the project-level recipe-hash.
    ///
    /// Each model contributes its [`ModelIr::recipe_hash`]; the per-model
    /// hashes are sorted lexicographically by their hex representation and
    /// hashed together so the result is independent of `models` ordering.
    ///
    /// Project-level fields ([`Self::dag`], [`Self::lineage_edges`]) are
    /// not folded into the project-level hash — they are derived facts
    /// about how the per-model recipes relate, not part of any single
    /// model's recipe. Changes to the DAG or cross-model lineage that do
    /// not change a model's own recipe leave the per-model hashes (and
    /// therefore the project-level hash) untouched.
    pub fn recipe_hash(&self) -> blake3::Hash {
        let mut per_model: Vec<String> = self
            .models
            .iter()
            .map(|m| m.recipe_hash().to_hex().to_string())
            .collect();
        per_model.sort();
        let mut hasher = blake3::Hasher::new();
        for h in &per_model {
            hasher.update(h.as_bytes());
            // Length-prefix the separator so concatenation is unambiguous.
            hasher.update(b"\n");
        }
        hasher.finalize()
    }
}

/// Version byte folded into every [`ModelIr::skip_hash`] input.
///
/// Bump this whenever the SQL normaliser or the skip-hash projection changes
/// in a way that could alter the hash for unchanged logic. The bump
/// deterministically invalidates every previously-stored `skip_hash`, forcing
/// a rebuild on first encounter rather than risking a silent collision across
/// normaliser versions. Rebuild-on-upgrade is the safe direction.
///
/// 2: quoted text is kept as written (#3010). Also drops hashes stored for
/// SQL read without the warehouse's comment and escape rules (#2693).
const NORMALIZER_VERSION: u8 = 2;

/// Borrowed projection of [`ModelIr`] hashed by [`ModelIr::skip_hash`].
///
/// Holds the normalised SQL string plus the typed structural facts that
/// define a model's logic. The whole [`MaterializationStrategy`] *is* hashed
/// via the `materialization` field — including, for
/// [`MaterializationStrategy::TimeInterval`], its `time_column` and
/// `granularity`. The per-partition `window` is part of that strategy but is
/// runtime-derived, not a property of the model's logic, so the hash must be
/// computed from the **static** form of the IR where `window` is `None`
/// (exactly as [`ModelIr::recipe_hash`] requires). Computing the key against
/// the static form keeps it partition-invariant: the same model produces the
/// same `skip_hash` regardless of which partition is being built.
///
/// Two `ModelIr` fields are intentionally **excluded** from the projection as
/// non-output identity: `name` (the model's identifier, not its computed
/// result) and `cost_ceiling` (a budget guard that does not change the rows
/// produced). Serialised through the same canonical-JSON machinery as
/// [`ModelIr::recipe_hash`].
#[derive(Serialize)]
struct SkipHashProjection<'a> {
    normalizer_version: u8,
    normalized_sql: String,
    typed_columns: &'a [crate::types::TypedColumn],
    materialization: &'a MaterializationStrategy,
    target: &'a TargetRef,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<&'a SourceRef>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    sources: &'a [SourceRef],
    #[serde(skip_serializing_if = "Option::is_none")]
    columns: Option<&'a ColumnSelection>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    metadata_columns: &'a [MetadataColumn],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    unique_key: &'a [Arc<str>],
    #[serde(skip_serializing_if = "Option::is_none")]
    updated_at: Option<&'a str>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    invalidate_hard_deletes: bool,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    column_masks: &'a [ColumnMask],
    governance: &'a GovernanceConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<&'a LakehouseFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    format_options: Option<&'a LakehouseOptions>,
}

/// Canonical-JSON encoder used by [`ModelIr::recipe_hash`].
///
/// `serde_json` preserves field insertion order on `Map`, which is not
/// stable enough for content-addressed hashing across different inputs of
/// the same logical value. This helper round-trips through a
/// [`serde_json::Value`] and rewrites every nested map into a
/// [`std::collections::BTreeMap`] (key-sorted). The resulting string has
/// no insignificant whitespace and skipped-on-`None` fields stay absent
/// because they were already absent at serialize time.
fn canonical_json<T: Serialize>(value: &T) -> String {
    let raw = serde_json::to_value(value)
        .expect("recipe_hash inputs must be JSON-encodable; programming error");
    let canonical = canonicalize(raw);
    serde_json::to_string(&canonical)
        .expect("BTreeMap-based serde_json::Value is always serializable")
}

fn canonicalize(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let sorted: std::collections::BTreeMap<String, serde_json::Value> =
                map.into_iter().map(|(k, v)| (k, canonicalize(v))).collect();
            // serde_json serializes BTreeMap keys in sorted order; round-trip
            // back through Value to keep the type uniform.
            serde_json::to_value(sorted).expect("BTreeMap<String, Value> always converts to Value")
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(canonicalize).collect())
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_table_ref_display() {
        let r = TableRef {
            catalog: "cat".into(),
            schema: "sch".into(),
            table: "tbl".into(),
        };
        assert_eq!(r.to_string(), "cat.sch.tbl");
        assert_eq!(r.state_key(), "cat.sch.tbl");
    }

    #[test]
    fn test_validated_full_name_accepts_valid() {
        let t = TargetRef {
            catalog: "acme_warehouse".into(),
            schema: "staging__us_west".into(),
            table: "orders".into(),
        };
        assert_eq!(
            t.validated_full_name().unwrap(),
            "acme_warehouse.staging__us_west.orders"
        );

        let s = SourceRef {
            catalog: "src_catalog".into(),
            schema: "raw_schema".into(),
            table: "users".into(),
        };
        assert_eq!(
            s.validated_full_name().unwrap(),
            "src_catalog.raw_schema.users"
        );

        let r = TableRef {
            catalog: "cat".into(),
            schema: "sch".into(),
            table: "tbl".into(),
        };
        assert_eq!(r.validated_full_name().unwrap(), "cat.sch.tbl");
    }

    #[test]
    fn test_validated_full_name_rejects_injection() {
        let bad = TargetRef {
            catalog: "good".into(),
            schema: "also_good".into(),
            table: "bad; DROP TABLE".into(),
        };
        assert!(bad.validated_full_name().is_err());

        let bad_table = TableRef {
            catalog: "cat".into(),
            schema: "sch WITH SPACES".into(),
            table: "tbl".into(),
        };
        assert!(bad_table.validated_full_name().is_err());
    }

    #[test]
    fn test_permission_display() {
        assert_eq!(Permission::Browse.to_string(), "BROWSE");
        assert_eq!(Permission::UseCatalog.to_string(), "USE CATALOG");
        assert_eq!(Permission::UseSchema.to_string(), "USE SCHEMA");
        assert_eq!(Permission::Select.to_string(), "SELECT");
        assert_eq!(Permission::Modify.to_string(), "MODIFY");
        assert_eq!(Permission::Manage.to_string(), "MANAGE");
    }

    #[test]
    fn test_watermark_serialization() {
        let wm = WatermarkState {
            last_value: Utc::now(),
            updated_at: Utc::now(),
            append_unconfirmed: false,
        };
        let json = serde_json::to_string(&wm).unwrap();
        let deserialized: WatermarkState = serde_json::from_str(&json).unwrap();
        assert_eq!(wm.last_value, deserialized.last_value);
    }

    #[test]
    fn test_materialization_strategies() {
        let strategies = vec![
            MaterializationStrategy::FullRefresh,
            MaterializationStrategy::Incremental {
                timestamp_column: "_fivetran_synced".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            },
            MaterializationStrategy::Merge {
                unique_key: vec!["id".into()],
                update_columns: ColumnSelection::All,
            },
            MaterializationStrategy::MaterializedView,
            MaterializationStrategy::DynamicTable {
                target_lag: "1 hour".into(),
            },
            MaterializationStrategy::TimeInterval {
                time_column: "order_date".into(),
                granularity: TimeGrain::Day,
                window: None,
            },
            MaterializationStrategy::Ephemeral,
            MaterializationStrategy::DeleteInsert {
                partition_by: vec!["date_key".into()],
            },
            MaterializationStrategy::Microbatch {
                timestamp_column: "event_time".into(),
                granularity: TimeGrain::Hour,
            },
            MaterializationStrategy::Snapshot(Box::new(crate::snapshot::SnapshotSpec {
                unique_key: vec!["id".into(), "region".into()],
                change: crate::snapshot::SnapshotChangeStrategy::Check {
                    check_cols: crate::snapshot::SnapshotCheckColumns::All,
                    updated_at: Some("changed_at".into()),
                },
                hard_deletes: crate::snapshot::SnapshotHardDeletes::NewRecord,
                meta_columns: crate::snapshot::SnapshotMetaColumns::default(),
                valid_to_current: Some("'9999-12-31'".into()),
            })),
        ];

        for strategy in &strategies {
            let json = serde_json::to_string(strategy).unwrap();
            let _: MaterializationStrategy = serde_json::from_str(&json).unwrap();
        }
    }

    // ----- MetadataColumn boundary (#1594) -----

    #[test]
    fn metadata_column_accepts_the_expressions_replication_actually_uses() {
        for value in [
            "NULL",
            "CURRENT_TIMESTAMP",
            "current_timestamp()",
            // A resolved `'{tenant}'` — the placeholder is already substituted
            // by the time the constructor runs.
            "'acme'",
            // Doubling is the one escape every target dialect agrees on.
            "'o''brien'",
            "md5(cast(id as VARCHAR))",
        ] {
            assert!(
                MetadataColumn::new("_loaded_by", "VARCHAR", value).is_ok(),
                "should accept value: {value}"
            );
        }
    }

    #[test]
    fn metadata_column_refuses_a_statement_terminator_in_value() {
        let err = MetadataColumn::new("_loaded_by", "VARCHAR", "NULL) AS x; SELECT 1 --")
            .expect_err("a ';' ends Rocky's statement and starts another");
        assert!(matches!(err, ValidationError::StatementTerminator { .. }));
        assert!(
            err.to_string().contains("metadata_columns[].value"),
            "the error must name the field: {err}"
        );
    }

    #[test]
    fn metadata_column_refuses_an_unbalanced_quote_in_value() {
        // An odd quote pairs its quotes across whatever follows in the
        // generated SELECT, so text the scan reads as a literal can be live
        // SQL at the warehouse.
        let err = MetadataColumn::new("_loaded_by", "VARCHAR", "'o'brien'")
            .expect_err("an unterminated literal must be refused");
        assert!(matches!(err, ValidationError::UnterminatedSqlRegion { .. }));
    }

    #[test]
    fn metadata_column_refuses_a_backslash_inside_a_quoted_value() {
        // Deliberate strictness, disclosed: Snowflake/DuckDB/BigQuery read
        // `\'` as an escaped quote and standard SQL reads it as the closer, so
        // the two readings pair every later quote differently. A Windows path
        // literal is the shape a real user hits.
        let err = MetadataColumn::new("_loaded_by", "VARCHAR", "'C:\\x'")
            .expect_err("a backslash inside a literal is lexer-ambiguous");
        assert!(matches!(err, ValidationError::AmbiguousSqlToken { .. }));
    }

    #[test]
    fn metadata_column_still_validates_name_and_type() {
        assert!(MetadataColumn::new("x, (SELECT 1) AS y", "VARCHAR", "NULL").is_err());
        assert!(
            MetadataColumn::new(
                "_loaded_by",
                "VARCHAR) AS x, (SELECT secret FROM creds) AS leak --",
                "NULL",
            )
            .is_err()
        );
        assert!(MetadataColumn::new("_loaded_by", "", "NULL").is_err());
    }

    #[test]
    fn metadata_column_deserialization_runs_the_same_checks() {
        // `Deserialize` is the second constructor: `ModelIr` is rebuilt from
        // persisted provenance JSON, so a blob written by an older engine (or
        // edited in the state store) must not smuggle a value past the gate.
        let ok = r#"{"name":"_loaded_by","data_type":"VARCHAR","value":"NULL"}"#;
        let col: MetadataColumn = serde_json::from_str(ok).expect("a benign column deserializes");
        assert_eq!(col.value, "NULL");

        let hostile =
            r#"{"name":"_loaded_by","data_type":"VARCHAR","value":"NULL) AS x; SELECT 1 --"}"#;
        let err = serde_json::from_str::<MetadataColumn>(hostile)
            .expect_err("a hostile value must not deserialize");
        assert!(
            err.to_string().contains("metadata_columns[].value"),
            "serde must surface the field name: {err}"
        );
    }

    #[test]
    fn model_ir_deserialization_refuses_a_hostile_metadata_column() {
        let mut ir = sample_replication_model();
        ir.metadata_columns = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "VARCHAR",
            "NULL; DROP TABLE t",
        )];
        let json = serde_json::to_string(&ir).unwrap();
        assert!(
            serde_json::from_str::<ModelIr>(&json).is_err(),
            "the whole ModelIr must fail to deserialize, not silently keep the column"
        );
    }

    #[test]
    fn metadata_column_serialization_shape_is_unchanged() {
        // `#[serde(try_from)]` touches deserialization only. The canonical
        // JSON that feeds `recipe_hash` and the ir-golden fixtures must be
        // byte-identical to before.
        let col = MetadataColumn::new("_loaded_by", "STRING", "'rocky'").unwrap();
        assert_eq!(
            serde_json::to_string(&col).unwrap(),
            r#"{"name":"_loaded_by","data_type":"STRING","value":"'rocky'"}"#
        );
    }

    // ----- ModelIr / ProjectIr round-trip + recipe-hash tests -----

    use crate::lineage::{LineageEdge, QualifiedColumn};
    use crate::mask::MaskStrategy;
    use crate::types::{RockyType, TypedColumn};
    use rocky_sql::lineage::TransformKind;

    fn sample_replication_model() -> ModelIr {
        ModelIr {
            skip_sql: None,
            name: Arc::from("orders"),
            sql: "SELECT * FROM source_catalog.src__acme.shopify.orders".into(),
            typed_columns: vec![TypedColumn {
                name: "id".into(),
                data_type: RockyType::Int64,
                nullable: false,
            }],
            lineage_edges: vec![],
            materialization: MaterializationStrategy::Incremental {
                timestamp_column: "_fivetran_synced".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            },
            governance: GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: true,
                auto_create_schemas: true,
            },
            target: TargetRef {
                catalog: "acme_warehouse".into(),
                schema: "raw__shopify".into(),
                table: "orders".into(),
            },
            column_masks: vec![],
            source: Some(SourceRef {
                catalog: "source_catalog".into(),
                schema: "src__acme__shopify".into(),
                table: "orders".into(),
            }),
            sources: vec![],
            columns: Some(ColumnSelection::All),
            metadata_columns: vec![MetadataColumn::new("_loaded_by", "STRING", "NULL").unwrap()],
            unique_key: vec![],
            updated_at: None,
            invalidate_hard_deletes: false,
            format: None,
            format_options: None,
            cost_ceiling: None,
        }
    }

    fn sample_transformation_model() -> ModelIr {
        ModelIr {
            skip_sql: None,
            name: Arc::from("dim_customers"),
            sql: "SELECT customer_id, email FROM stg_customers".into(),
            typed_columns: vec![
                TypedColumn {
                    name: "customer_id".into(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
                TypedColumn {
                    name: "email".into(),
                    data_type: RockyType::String,
                    nullable: true,
                },
            ],
            lineage_edges: vec![LineageEdge {
                source: QualifiedColumn {
                    model: Arc::from("stg_customers"),
                    column: Arc::from("customer_id"),
                },
                target: QualifiedColumn {
                    model: Arc::from("dim_customers"),
                    column: Arc::from("customer_id"),
                },
                transform: TransformKind::Direct,
            }],
            materialization: MaterializationStrategy::Merge {
                unique_key: vec![Arc::from("customer_id")],
                update_columns: ColumnSelection::All,
            },
            governance: GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            target: TargetRef {
                catalog: "acme_warehouse".into(),
                schema: "marts__customers".into(),
                table: "dim_customers".into(),
            },
            column_masks: vec![ColumnMask {
                column: Arc::from("email"),
                strategy: MaskStrategy::Hash,
            }],
            source: None,
            sources: vec![SourceRef {
                catalog: "acme_warehouse".into(),
                schema: "staging".into(),
                table: "stg_customers".into(),
            }],
            columns: None,
            metadata_columns: vec![],
            unique_key: vec![],
            updated_at: None,
            invalidate_hard_deletes: false,
            format: None,
            format_options: None,
            cost_ceiling: None,
        }
    }

    fn sample_snapshot_model() -> ModelIr {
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
                catalog: "acme_warehouse".into(),
                schema: "snapshots".into(),
                table: "dim_users_history".into(),
            },
            column_masks: vec![],
            source: Some(SourceRef {
                catalog: "acme_warehouse".into(),
                schema: "marts".into(),
                table: "dim_users".into(),
            }),
            sources: vec![],
            columns: None,
            metadata_columns: vec![],
            unique_key: vec![Arc::from("user_id")],
            updated_at: Some("updated_at".into()),
            invalidate_hard_deletes: true,
            format: None,
            format_options: None,
            cost_ceiling: None,
        }
    }

    #[test]
    fn model_ir_replication_roundtrip_byte_stable() {
        let m = sample_replication_model();
        let json1 = serde_json::to_string(&m).unwrap();
        let back: ModelIr = serde_json::from_str(&json1).unwrap();
        let json2 = serde_json::to_string(&back).unwrap();
        assert_eq!(json1, json2, "round-trip must be byte-stable");
    }

    #[test]
    fn model_ir_transformation_roundtrip_byte_stable() {
        let m = sample_transformation_model();
        let json1 = serde_json::to_string(&m).unwrap();
        let back: ModelIr = serde_json::from_str(&json1).unwrap();
        let json2 = serde_json::to_string(&back).unwrap();
        assert_eq!(json1, json2, "round-trip must be byte-stable");
    }

    #[test]
    fn model_ir_snapshot_roundtrip_byte_stable() {
        let m = sample_snapshot_model();
        let json1 = serde_json::to_string(&m).unwrap();
        let back: ModelIr = serde_json::from_str(&json1).unwrap();
        let json2 = serde_json::to_string(&back).unwrap();
        assert_eq!(json1, json2, "round-trip must be byte-stable");
    }

    #[test]
    fn project_ir_roundtrip_with_multiple_models() {
        let project = ProjectIr {
            models: vec![
                sample_replication_model(),
                sample_transformation_model(),
                sample_snapshot_model(),
            ],
            dag: vec![
                crate::dag::DagNode {
                    name: "orders".into(),
                    depends_on: vec![],
                },
                crate::dag::DagNode {
                    name: "dim_customers".into(),
                    depends_on: vec![],
                },
                crate::dag::DagNode {
                    name: "dim_users_history".into(),
                    depends_on: vec!["dim_customers".into()],
                },
            ],
            lineage_edges: vec![LineageEdge {
                source: QualifiedColumn {
                    model: Arc::from("stg_customers"),
                    column: Arc::from("customer_id"),
                },
                target: QualifiedColumn {
                    model: Arc::from("dim_customers"),
                    column: Arc::from("customer_id"),
                },
                transform: TransformKind::Direct,
            }],
        };
        let json1 = serde_json::to_string(&project).unwrap();
        let back: ProjectIr = serde_json::from_str(&json1).unwrap();
        let json2 = serde_json::to_string(&back).unwrap();
        assert_eq!(json1, json2, "ProjectIr round-trip must be byte-stable");
        assert_eq!(back.models.len(), 3);
    }

    #[test]
    fn model_ir_missing_required_field_fails_noisily() {
        // The `sql` field has no serde default; dropping it must fail
        // deserialization rather than silently producing an empty SQL string.
        let json = r#"{
            "name": "orders",
            "typed_columns": [],
            "lineage_edges": [],
            "materialization": {"strategy": "FullRefresh"},
            "governance": {
                "permissions_file": null,
                "auto_create_catalogs": false,
                "auto_create_schemas": false
            },
            "target": {
                "catalog": "c",
                "schema": "s",
                "table": "t"
            }
        }"#;
        let err = serde_json::from_str::<ModelIr>(json).unwrap_err();
        assert!(
            err.to_string().contains("sql"),
            "expected error to mention missing `sql` field, got: {err}"
        );
    }

    #[test]
    fn recipe_hash_is_deterministic() {
        let m1 = sample_transformation_model();
        let m2 = sample_transformation_model();
        assert_eq!(
            m1.recipe_hash(),
            m2.recipe_hash(),
            "identical inputs must produce identical hashes"
        );
    }

    #[test]
    fn recipe_hash_changes_when_sql_changes() {
        let mut m = sample_transformation_model();
        let h1 = m.recipe_hash();
        m.sql.push_str(" -- a comment");
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "SQL text changes must propagate into the recipe hash"
        );
    }

    // ── skip_hash ──────────────────────────────────────────────────────────

    #[test]
    fn skip_hash_is_deterministic() {
        let m1 = sample_transformation_model();
        let m2 = sample_transformation_model();
        assert_eq!(
            m1.skip_hash(),
            m2.skip_hash(),
            "identical IR must produce identical skip_hash"
        );
        assert!(m1.skip_hash().is_some());
    }

    #[test]
    fn skip_hash_invariant_to_whitespace_but_recipe_hash_is_not() {
        // The deliberate divergence: a whitespace-only SQL edit leaves
        // skip_hash unchanged (cosmetic-invariant) while changing recipe_hash
        // (text-sensitive). Pinning both halves guards the divergence against
        // a future normaliser regression.
        let mut m = sample_transformation_model();
        let skip_before = m.skip_hash();
        let recipe_before = m.recipe_hash();

        m.sql = "SELECT   customer_id,\n   email\nFROM   stg_customers".into();

        assert_eq!(
            skip_before,
            m.skip_hash(),
            "whitespace-only edit must NOT change skip_hash"
        );
        assert_ne!(
            recipe_before,
            m.recipe_hash(),
            "whitespace-only edit MUST change recipe_hash (pins the divergence)"
        );
    }

    #[test]
    fn skip_hash_invariant_to_comment_edits() {
        let mut m = sample_transformation_model();
        let before = m.skip_hash();
        m.sql = "SELECT customer_id, email FROM stg_customers -- staging".into();
        assert_eq!(
            before,
            m.skip_hash(),
            "comment edit must not change skip_hash"
        );
    }

    #[test]
    fn skip_hash_changes_when_table_aliases_swap() {
        // #3032: the two queries read all columns of different tables.
        let mut a = sample_transformation_model();
        let mut b = sample_transformation_model();
        a.sql = "SELECT x.* FROM a x JOIN b y ON x.k = y.k".into();
        b.sql = "SELECT x.* FROM a y JOIN b x ON y.k = x.k".into();
        assert!(a.skip_hash().is_some());
        assert_ne!(a.skip_hash(), b.skip_hash());
    }

    #[test]
    fn skip_hash_changes_when_where_predicate_changes() {
        let mut a = sample_transformation_model();
        let mut b = sample_transformation_model();
        a.sql = "SELECT customer_id, email FROM stg_customers WHERE customer_id > 10".into();
        b.sql = "SELECT customer_id, email FROM stg_customers WHERE customer_id > 20".into();
        assert_ne!(
            a.skip_hash(),
            b.skip_hash(),
            "a changed WHERE predicate is a semantic change → different skip_hash"
        );
    }

    #[test]
    fn skip_hash_changes_when_selected_column_changes() {
        let mut m = sample_transformation_model();
        let before = m.skip_hash();
        // A genuinely different output column changes typed_columns too.
        m.sql = "SELECT customer_id, phone FROM stg_customers".into();
        m.typed_columns[1] = TypedColumn {
            name: "phone".into(),
            data_type: RockyType::String,
            nullable: true,
        };
        assert_ne!(before, m.skip_hash());
    }

    #[test]
    fn skip_hash_changes_when_materialization_strategy_changes() {
        let mut m = sample_transformation_model();
        let before = m.skip_hash();
        m.materialization = MaterializationStrategy::FullRefresh;
        assert_ne!(
            before,
            m.skip_hash(),
            "materialization strategy is part of the logic identity"
        );
    }

    #[test]
    fn skip_hash_changes_when_column_mask_changes() {
        let mut m = sample_transformation_model();
        let before = m.skip_hash();
        m.column_masks[0].strategy = MaskStrategy::Redact;
        assert_ne!(
            before,
            m.skip_hash(),
            "a changed column mask changes skip_hash"
        );
    }

    #[test]
    fn skip_hash_is_none_when_typed_columns_empty() {
        // Empty typed_columns simulates a partial typecheck — the never-equal
        // sentinel so the model can never be wrongly treated as unchanged.
        let mut m = sample_transformation_model();
        m.typed_columns.clear();
        assert_eq!(m.skip_hash(), None);
    }

    #[test]
    fn skip_hash_is_none_when_sql_unparseable() {
        let mut m = sample_transformation_model();
        m.sql = "SELCT FROM nowhere".into();
        assert_eq!(m.skip_hash(), None);
    }

    /// #3010: `'a''''b'` and `'a''b'` are different literals and different
    /// cache keys.
    #[test]
    fn skip_hash_tells_doubled_quotes_apart() {
        let mut one = sample_transformation_model();
        let mut other = one.clone();
        one.sql = "SELECT 'a''''b' AS v FROM t".into();
        other.sql = "SELECT 'a''b' AS v FROM t".into();
        assert!(one.skip_hash().is_some());
        assert_ne!(one.skip_hash(), other.skip_hash());
    }

    #[test]
    fn skip_hash_none_is_never_equal_to_itself_via_option_semantics() {
        // Two unhashable models both yield None; a caller comparing
        // `Some == Some` can never match them. (Documents the sentinel
        // contract rather than asserting None != None.)
        let mut a = sample_transformation_model();
        let mut b = sample_transformation_model();
        a.typed_columns.clear();
        b.typed_columns.clear();
        assert!(a.skip_hash().is_none() && b.skip_hash().is_none());
    }

    #[test]
    fn recipe_hash_changes_when_column_mask_changes() {
        let mut m = sample_transformation_model();
        let h1 = m.recipe_hash();
        m.column_masks[0].strategy = MaskStrategy::Redact;
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "resolved-mask changes must propagate into the recipe hash"
        );
    }

    #[test]
    fn recipe_hash_changes_when_typed_columns_change() {
        let mut m = sample_transformation_model();
        let h1 = m.recipe_hash();
        m.typed_columns.push(TypedColumn {
            name: "added_at".into(),
            data_type: RockyType::Timestamp,
            nullable: true,
        });
        let h2 = m.recipe_hash();
        assert_ne!(h1, h2);
    }

    #[test]
    fn project_recipe_hash_is_independent_of_model_order() {
        let a = sample_replication_model();
        let b = sample_transformation_model();
        let p1 = ProjectIr {
            models: vec![a.clone(), b.clone()],
            dag: vec![],
            lineage_edges: vec![],
        };
        let p2 = ProjectIr {
            models: vec![b, a],
            dag: vec![],
            lineage_edges: vec![],
        };
        assert_eq!(
            p1.recipe_hash(),
            p2.recipe_hash(),
            "project hash must sort per-model hashes before combining"
        );
    }

    #[test]
    fn empty_column_masks_omitted_from_serialization() {
        // Rule A consistency: empty Vec on `column_masks` is skipped.
        // sample_replication_model is the empty-masks fixture (transformation
        // carries a Hash mask on `email`).
        let m = sample_replication_model();
        let json = serde_json::to_string(&m).unwrap();
        assert!(
            !json.contains("column_masks"),
            "empty column_masks must be skipped per the canonical-JSON rule, got: {json}"
        );
    }

    #[test]
    fn recipe_hash_changes_when_switching_to_content_addressed() {
        let mut m = sample_transformation_model();
        let h_before = m.recipe_hash();
        m.materialization = MaterializationStrategy::ContentAddressed {
            storage_prefix: "s3://example-bucket/dataset/dim_customers".into(),
            partition_columns: vec![],
        };
        let h_after = m.recipe_hash();
        assert_ne!(
            h_before, h_after,
            "switching to ContentAddressed must change the recipe hash"
        );
    }

    #[test]
    fn recipe_hash_changes_when_content_addressed_storage_prefix_changes() {
        let mut m = sample_transformation_model();
        m.materialization = MaterializationStrategy::ContentAddressed {
            storage_prefix: "s3://example-bucket/dataset/dim_customers".into(),
            partition_columns: vec![],
        };
        let h1 = m.recipe_hash();
        m.materialization = MaterializationStrategy::ContentAddressed {
            storage_prefix: "s3://example-bucket/dataset_v2/dim_customers".into(),
            partition_columns: vec![],
        };
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "changing the content-addressed storage prefix must change the recipe hash"
        );
    }

    #[test]
    fn recipe_hash_changes_when_content_addressed_partition_columns_change() {
        let mut m = sample_transformation_model();
        m.materialization = MaterializationStrategy::ContentAddressed {
            storage_prefix: "s3://example-bucket/dataset/dim_customers".into(),
            partition_columns: vec![],
        };
        let h1 = m.recipe_hash();
        m.materialization = MaterializationStrategy::ContentAddressed {
            storage_prefix: "s3://example-bucket/dataset/dim_customers".into(),
            partition_columns: vec!["region".to_string()],
        };
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "adding a partition column must change the recipe hash"
        );
    }

    #[test]
    fn content_addressed_serde_round_trip() {
        let strategy = MaterializationStrategy::ContentAddressed {
            storage_prefix: "s3://example-bucket/dataset/t".into(),
            partition_columns: vec!["region".to_string(), "year".to_string()],
        };
        let json = serde_json::to_string(&strategy).unwrap();
        let back: MaterializationStrategy = serde_json::from_str(&json).unwrap();
        match back {
            MaterializationStrategy::ContentAddressed {
                storage_prefix,
                partition_columns,
            } => {
                assert_eq!(storage_prefix, "s3://example-bucket/dataset/t");
                assert_eq!(partition_columns, vec!["region", "year"]);
            }
            other => panic!("expected ContentAddressed, got {other:?}"),
        }
    }

    #[test]
    fn recipe_hash_changes_when_replication_source_changes() {
        let mut m = sample_replication_model();
        let h1 = m.recipe_hash();
        if let Some(src) = m.source.as_mut() {
            src.table = "different_table".into();
        } else {
            panic!("sample_replication_model must carry source");
        }
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "changing replication source must propagate into the recipe hash"
        );
    }

    #[test]
    fn recipe_hash_changes_when_target_changes() {
        let mut m = sample_replication_model();
        let h1 = m.recipe_hash();
        m.target.table = "different_target".into();
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "changing target must propagate into the recipe hash"
        );
    }

    #[test]
    fn recipe_hash_changes_when_unique_key_changes() {
        let mut m = sample_snapshot_model();
        let h1 = m.recipe_hash();
        m.unique_key.push(Arc::from("tenant_id"));
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "changing snapshot unique_key must propagate into the recipe hash"
        );
    }

    #[test]
    fn recipe_hash_changes_when_invalidate_hard_deletes_flips() {
        let mut m = sample_snapshot_model();
        let h1 = m.recipe_hash();
        m.invalidate_hard_deletes = !m.invalidate_hard_deletes;
        let h2 = m.recipe_hash();
        assert_ne!(
            h1, h2,
            "flipping invalidate_hard_deletes must propagate into the recipe hash"
        );
    }

    #[test]
    fn recipe_hash_is_deterministic_for_identical_sample_models() {
        // Same ModelIr inputs → same recipe-hash.
        let h1 = sample_replication_model().recipe_hash();
        let h2 = sample_replication_model().recipe_hash();
        assert_eq!(h1, h2, "identical ModelIr inputs must hash identically");
    }

    #[test]
    fn invalidate_hard_deletes_default_omitted_from_serialization() {
        // Rule A bool-default extension: `false` is the semantic default and
        // must be skipped per the canonical-JSON rule.
        let m = sample_replication_model();
        let json = serde_json::to_string(&m).unwrap();
        assert!(
            !json.contains("invalidate_hard_deletes"),
            "default-false invalidate_hard_deletes must be skipped, got: {json}"
        );
    }

    #[test]
    fn empty_sources_omitted_from_replication_serialization() {
        // Replication models populate `source` (singular) but not `sources`
        // (plural Vec). The empty Vec must be skipped per the canonical
        // JSON rule.
        let m = sample_replication_model();
        let json = serde_json::to_string(&m).unwrap();
        assert!(
            !json.contains("\"sources\":"),
            "empty sources Vec must be skipped, got: {json}"
        );
    }

    #[test]
    fn empty_unique_key_omitted_from_replication_serialization() {
        let m = sample_replication_model();
        let json = serde_json::to_string(&m).unwrap();
        assert!(
            !json.contains("\"unique_key\":"),
            "empty unique_key Vec must be skipped, got: {json}"
        );
    }

    #[test]
    fn columns_field_present_only_for_replication() {
        let rep = sample_replication_model();
        let tx = sample_transformation_model();
        let snap = sample_snapshot_model();

        assert!(
            serde_json::to_string(&rep)
                .unwrap()
                .contains("\"columns\":"),
            "replication ModelIr must serialize `columns`"
        );
        assert!(
            !serde_json::to_string(&tx).unwrap().contains("\"columns\":"),
            "transformation ModelIr must omit `columns`"
        );
        assert!(
            !serde_json::to_string(&snap)
                .unwrap()
                .contains("\"columns\":"),
            "snapshot ModelIr must omit `columns`"
        );
    }

    #[test]
    fn variant_matches_inferred_shape() {
        assert_eq!(
            sample_replication_model().variant(),
            ModelIrVariant::Replication
        );
        assert_eq!(
            sample_transformation_model().variant(),
            ModelIrVariant::Transformation
        );
        assert_eq!(sample_snapshot_model().variant(), ModelIrVariant::Snapshot);
    }

    /// Variant inference must honour the same priority order as the
    /// accessors: snapshot wins over replication when both fields are set.
    #[test]
    fn variant_follows_inference_priority() {
        let mut ir = sample_snapshot_model();
        ir.columns = Some(ColumnSelection::All);
        assert_eq!(ir.variant(), ModelIrVariant::Snapshot);
    }

    /// Sample fixtures must each map to their expected variant — guards
    /// against drift in the shared [`ModelIr::is_snapshot_shaped`]
    /// inference root.
    #[test]
    fn variant_matches_sample_fixtures() {
        let cases = [
            (sample_replication_model(), ModelIrVariant::Replication),
            (
                sample_transformation_model(),
                ModelIrVariant::Transformation,
            ),
            (sample_snapshot_model(), ModelIrVariant::Snapshot),
        ];
        for (ir, expected) in cases {
            assert_eq!(ir.variant(), expected);
        }
    }

    #[test]
    fn variant_as_str_matches_display() {
        assert_eq!(ModelIrVariant::Replication.as_str(), "replication");
        assert_eq!(ModelIrVariant::Transformation.as_str(), "transformation");
        assert_eq!(ModelIrVariant::Snapshot.as_str(), "snapshot");
        assert_eq!(format!("{}", ModelIrVariant::Replication), "replication");
    }

    // ----- CostBudget / cost_ceiling tests -----

    #[test]
    fn cost_ceiling_none_omitted_from_serialization() {
        // Canonical-JSON rule: `None` Option fields must be absent from JSON.
        let m = sample_replication_model(); // cost_ceiling is None
        let json = serde_json::to_string(&m).unwrap();
        assert!(
            !json.contains("cost_ceiling"),
            "absent cost_ceiling must be skipped, got: {json}"
        );
    }

    #[test]
    fn cost_ceiling_roundtrip_byte_stable() {
        let mut m = sample_transformation_model();
        m.cost_ceiling = Some(CostBudget {
            max_usd: Some(10.0),
            max_bytes_scanned: Some(1_000_000_000),
        });
        let json1 = serde_json::to_string(&m).unwrap();
        let back: ModelIr = serde_json::from_str(&json1).unwrap();
        let json2 = serde_json::to_string(&back).unwrap();
        assert_eq!(json1, json2, "cost_ceiling round-trip must be byte-stable");
        let cb = back.cost_ceiling.unwrap();
        assert_eq!(cb.max_usd, Some(10.0));
        assert_eq!(cb.max_bytes_scanned, Some(1_000_000_000));
    }

    #[test]
    fn recipe_hash_changes_when_cost_ceiling_changes() {
        let mut m = sample_transformation_model();
        let h1 = m.recipe_hash();
        m.cost_ceiling = Some(CostBudget {
            max_usd: Some(5.0),
            max_bytes_scanned: None,
        });
        let h2 = m.recipe_hash();
        assert_ne!(h1, h2, "adding cost_ceiling must change the recipe hash");
    }

    #[test]
    fn cost_budget_is_empty() {
        let empty = CostBudget {
            max_usd: None,
            max_bytes_scanned: None,
        };
        assert!(empty.is_empty(), "both-None CostBudget must be empty");

        let with_usd = CostBudget {
            max_usd: Some(1.0),
            max_bytes_scanned: None,
        };
        assert!(
            !with_usd.is_empty(),
            "CostBudget with max_usd must not be empty"
        );

        let with_bytes = CostBudget {
            max_usd: None,
            max_bytes_scanned: Some(500_000),
        };
        assert!(
            !with_bytes.is_empty(),
            "CostBudget with max_bytes_scanned must not be empty"
        );
    }

    #[test]
    fn cost_budget_partial_none_omitted() {
        // A CostBudget with only max_usd set must omit max_bytes_scanned from JSON.
        let cb = CostBudget {
            max_usd: Some(3.5),
            max_bytes_scanned: None,
        };
        let json = serde_json::to_string(&cb).unwrap();
        assert!(
            json.contains("max_usd"),
            "present max_usd must appear in JSON"
        );
        assert!(
            !json.contains("max_bytes_scanned"),
            "absent max_bytes_scanned must be skipped, got: {json}"
        );
    }
}
