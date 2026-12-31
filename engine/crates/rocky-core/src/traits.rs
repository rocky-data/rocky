//! Adapter traits for Rocky's pluggable architecture.
//!
//! Rocky separates concerns through adapter traits:
//! - [`DiscoveryAdapter`] — finds what schemas/tables are available (metadata only; may start a vendor sync when both opt-ins are set)
//! - [`WarehouseAdapter`] — executes SQL against a warehouse
//! - [`SqlDialect`] — generates warehouse-specific SQL syntax
//! - [`GovernanceAdapter`] — manages catalog/schema lifecycle, tags, permissions, isolation
//! - [`BatchCheckAdapter`] — executes batched data quality checks
//!
//! rocky-core defines the traits; adapter crates (rocky-databricks, rocky-fivetran, etc.)
//! provide implementations.

use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::retention::RetentionPolicy;
use crate::source::{DiscoveredConnector, DiscoveryResult};
use rocky_ir::{
    ColumnInfo, ColumnSelection, Grant, GrantTarget, MaskStrategy, MetadataColumn, TableRef,
};

/// Re-exported so a `SqlDialect` impl needs one import, not two.
///
/// The encoding itself lives in [`rocky_sql::literal::encode_string_literal`];
/// a dialect only states which rule its lexer follows.
pub use rocky_sql::literal::LiteralEscape;

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

/// Adapter methods return this to avoid rocky-core depending on adapter error types.
pub type AdapterResult<T> = Result<T, AdapterError>;

/// Boxed error from an adapter operation.
pub struct AdapterError {
    inner: Box<dyn std::error::Error + Send + Sync>,
}

/// `Debug` prints the rendered `Display` text. A derived `Debug` would print
/// the plaintext of every field and wrapped error (#1919).
impl std::fmt::Debug for AdapterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::secret_registry::fmt_rendered_debug(f, "AdapterError", self)
    }
}

impl AdapterError {
    pub fn new(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self {
            inner: Box::new(err),
        }
    }

    pub fn msg(msg: impl Into<String>) -> Self {
        Self {
            inner: msg.into().into(),
        }
    }

    /// The boxed underlying error.
    ///
    /// Exposed so callers can `downcast_ref` to a concrete adapter error
    /// type (e.g. a warehouse `ConnectorError`) to recover typed details
    /// such as an HTTP status. `source()` is insufficient here: it returns
    /// `inner.source()`, which skips `inner` itself, so a leaf error
    /// variant with no nested source (like `ApiError { status, body }`)
    /// would be unreachable.
    pub fn inner(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self.inner.as_ref()
    }
}

impl std::fmt::Display for AdapterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

impl std::error::Error for AdapterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.inner.source()
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for AdapterError {
    fn from(err: Box<dyn std::error::Error + Send + Sync>) -> Self {
        Self { inner: err }
    }
}

// ---------------------------------------------------------------------------
// Query result
// ---------------------------------------------------------------------------

/// Row-based query result from a warehouse.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
}

/// Result of an EXPLAIN or dry-run cost estimate for a SQL statement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExplainResult {
    /// Estimated bytes that would be scanned.
    pub estimated_bytes_scanned: Option<u64>,
    /// Estimated number of rows processed.
    pub estimated_rows: Option<u64>,
    /// Estimated compute cost in the warehouse's native unit (e.g., DBU-seconds).
    pub estimated_compute_units: Option<f64>,
    /// Raw EXPLAIN output from the warehouse (for human inspection).
    pub raw_explain: String,
}

/// Statistics the warehouse reported for a single executed statement.
///
/// Returned by [`WarehouseAdapter::execute_statement_with_stats`]. Every
/// field is `Option<u64>` because not every adapter reports every number:
/// DuckDB returns `None` everywhere, BigQuery populates `bytes_scanned`
/// from `statistics.query.totalBytesBilled`, Databricks / Snowflake
/// currently return `None` but may populate these in a future wave.
///
/// Threaded up into [`crate::state::ModelExecution`] and
/// `MaterializationOutput.bytes_scanned` / `.bytes_written` so
/// `rocky cost` can compute real dollar figures without re-querying the
/// warehouse.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExecutionStats {
    /// Adapter-reported bytes figure used for cost accounting. This is
    /// the *billing-relevant* number per adapter, not literal scan
    /// volume — so anyone comparing this to a warehouse console should
    /// know which column lines up.
    ///
    /// - **BigQuery:** `totalBytesBilled` (with the 10 MB per-query
    ///   minimum floor already applied) — matches the BigQuery
    ///   console's "Bytes billed" field, **not** "Bytes processed".
    ///   Stored in this field because
    ///   [`crate::cost::compute_observed_cost_usd`] multiplies it by
    ///   the per-TB rate to compute the billed cost.
    /// - **Databricks:** when populated, the byte count from the
    ///   statement-execution manifest (`total_byte_count`); `None`
    ///   today until the manifest plumbing lands.
    /// - **Snowflake:** `None` — deferred by design
    ///   (QUERY_HISTORY round-trip cost; Snowflake cost is
    ///   duration × DBU, not bytes-driven).
    /// - **DuckDB:** `None` — no billed-bytes concept.
    pub bytes_scanned: Option<u64>,
    /// Adapter-reported bytes-written figure. Only populated by
    /// adapters that report it natively:
    ///
    /// - **BigQuery:** `None` — query jobs don't surface a
    ///   bytes-written figure.
    /// - **Databricks / Snowflake:** `None` today; statement results
    ///   expose a bytes-written figure but it's not wired yet.
    /// - **DuckDB:** `None`.
    ///
    /// Reserved so a future wave can populate it without a schema
    /// break.
    pub bytes_written: Option<u64>,
    /// Bytes the statement moved out of the warehouse's region (cross-region
    /// transfer). No adapter reports it yet: every adapter returns `None`.
    /// `bytes_scanned` and `bytes_written` are not egress. Threaded into
    /// [`crate::state::ModelExecution::egress_bytes`], where the monthly
    /// cost report prices it with `[cost] cross_region_transfer_cost_per_gb`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_bytes: Option<u64>,
    /// Rows affected by the statement (inserts + updates + deletes).
    /// Not populated yet — reserved so a follow-up wave can thread
    /// per-adapter row counts through without another trait-method
    /// addition.
    pub rows_affected: Option<u64>,
    /// Warehouse-specific job identifier for this statement, when one
    /// exists. Threaded into `MaterializationOutput.job_ids` so callers
    /// can cross-check warehouse-side statistics against rocky's
    /// reported figures (e.g., comparing `bytes_scanned` to
    /// `bq show -j <id>`'s `totalBytesBilled`).
    ///
    /// - **BigQuery:** `jobReference.jobId` from the `jobs.query`
    ///   response.
    /// - **Databricks / Snowflake:** `None` today — both surface a
    ///   statement identifier in their REST responses; wiring is a
    ///   follow-up wave.
    /// - **DuckDB:** `None` — no job concept.
    pub job_id: Option<String>,
}

// ---------------------------------------------------------------------------
// Discovery
// ---------------------------------------------------------------------------

/// Discovers what schemas and tables are available from a source system.
///
/// This is a metadata-only operation — it identifies what exists,
/// it does not extract or move data.
#[async_trait]
pub trait DiscoveryAdapter: Send + Sync {
    /// Discover connectors/schemas matching the given prefix.
    ///
    /// Returns a [`DiscoveryResult`] with both successfully fetched
    /// `connectors` and any `failed` sources (transient API errors,
    /// rate-limit budget exhausted, auth blip). Adapters MUST NOT silently
    /// drop a source on transient per-source failure — the distinction
    /// between "removed upstream" and "tried and failed" is the contract
    /// downstream consumers depend on to avoid mistaking a fetch failure
    /// for a deletion (FR-014).
    async fn discover(&self, schema_prefix: &str) -> AdapterResult<DiscoveryResult>;

    /// Enrich already-discovered connectors with the stable external object
    /// id(s) each one replicates (e.g. the ad-account ids a Fivetran connector
    /// syncs), populating [`DiscoveredConnector::external_object_ids`] in place.
    ///
    /// Default: **no-op** — adapters that can't determine object identity leave
    /// the set empty, and cross-source collision detection is simply skipped
    /// for their sources (a *missed* detection, never a false one).
    ///
    /// This is a SEPARATE pass from [`Self::discover`] because recovering the
    /// id(s) can cost one extra API call per connector (e.g. Fivetran's
    /// per-connector detail endpoint), which is only worth paying when the
    /// caller has opted into collision detection. Implementations MUST be
    /// best-effort: a per-connector failure leaves that connector's ids empty
    /// and is logged, never aborting the whole pass.
    async fn enrich_external_object_ids(
        &self,
        _connectors: &mut [DiscoveredConnector],
    ) -> AdapterResult<()> {
        Ok(())
    }

    /// Current sync state of every connector whose schema starts with the
    /// prefix and that `include` accepts: one status read, no side effect on
    /// the source.
    ///
    /// `include` is the pipeline's filter. It reads only `id`, `schema` and
    /// `source_type`, so an adapter can apply it before any per-connector
    /// read and skip the cost (and the failure risk) of connectors the run
    /// will not read. Ignoring it is allowed: the shared wait applies it
    /// again to the answer.
    ///
    /// Default: `Ok(None)`, meaning this adapter does not report sync state.
    /// `rocky run` uses it for `[...discovery.sync] wait = true`. It warns and
    /// runs without a wait when the adapter returns `None`, and `rocky
    /// validate` refuses the key for a known adapter type that cannot report.
    async fn source_sync_states(
        &self,
        _schema_prefix: &str,
        _include: &(dyn for<'s> Fn(&'s crate::source_sync::SourceSyncState) -> bool + Sync),
    ) -> AdapterResult<Option<Vec<crate::source_sync::SourceSyncState>>> {
        Ok(None)
    }

    /// Ask the source to start one sync on one connector: a single request,
    /// never forced, never a resync, unpause or cancel.
    ///
    /// Default: [`SourceSyncTriggerError::Unsupported`]. An adapter that
    /// implements it must also refuse unless its owner opted in (the Fivetran
    /// and Airbyte adapters check `allow_sync_trigger`), because `rocky validate` is only
    /// one funnel into this call. `rocky run` calls it for
    /// `[...discovery.sync] trigger = true`.
    ///
    /// `Ok` carries the source server's clock from the answer (the HTTP `Date`
    /// header) when it sent one. The sync cannot have started before that
    /// time, so it is the lower bound for the sync's end.
    async fn trigger_source_sync(
        &self,
        _connector_id: &str,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, crate::source_sync::SourceSyncTriggerError>
    {
        Err(crate::source_sync::SourceSyncTriggerError::Unsupported)
    }

    /// Cheap connectivity check for the discovery API.
    ///
    /// Used by `rocky doctor --check auth`. Default: calls `discover("")`
    /// (empty prefix) and discards the result. Override with a cheaper
    /// API call if available (e.g., Fivetran `GET /v1/users/me`).
    async fn ping(&self) -> AdapterResult<()> {
        self.discover("").await.map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// Bisection diff
// ---------------------------------------------------------------------------

/// One contiguous range of primary-key values, identifying a chunk in a
/// checksum-bisection diff (see [`WarehouseAdapter::checksum_chunks`]).
///
/// Variants correspond one-to-one with [`SplitStrategy`]:
/// - `IntRange` for declared integer / numeric primary keys.
/// - `Composite` for multi-column primary keys; lo/hi are tuple boundaries.
///   Caller pre-computes boundaries (typically via a per-recursion-level
///   `NTILE` query on one side) so chunk identity stays stable across both
///   sides of the diff.
/// - `HashBucket` for opaque-string / UUID primary keys; chunk identity is
///   `hash(pk) % modulus == residue`. Single-level by construction —
///   recursion under hash bucketing isn't cost-bounded on unclustered
///   tables (every level requires a full re-scan to recompute the hash).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PkRange {
    /// `[lo, hi)` over a single integer/numeric primary-key column.
    IntRange { lo: i128, hi: i128 },
    /// `[lo, hi)` over a composite primary-key tuple. Boundaries are
    /// caller-provided as pre-computed `serde_json::Value` arrays so the
    /// adapter doesn't re-quantile per call.
    Composite {
        lo: Vec<serde_json::Value>,
        hi: Vec<serde_json::Value>,
    },
    /// `hash(pk) % modulus == residue` — single-level, no further recursion.
    HashBucket { modulus: u32, residue: u32 },
}

/// One chunk's checksum result returned from
/// [`WarehouseAdapter::checksum_chunks`].
///
/// Empty chunks (zero rows on this side) MAY be omitted by the
/// implementation; callers MUST index the result by `chunk_id`, not by
/// vector position. A `chunk_id` absent from the returned vector is
/// equivalent to `ChunkChecksum { chunk_id, row_count: 0, checksum: 0 }`.
///
/// This contract exists because `GROUP BY chunk_id` on every target
/// warehouse drops empty groups, and back-filling per-adapter is
/// error-prone. The trait places the alignment burden on the caller, which
/// already knows the full set of chunks it asked for.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkChecksum {
    /// Index into the `pk_ranges` slice the caller passed to
    /// [`WarehouseAdapter::checksum_chunks`].
    pub chunk_id: u32,
    /// Number of non-null primary-key rows that fell into this chunk.
    pub row_count: u64,
    /// XOR-aggregated row hashes over the primary key and the value
    /// columns, widened to `u128` so the largest native
    /// adapter hash output (Snowflake `NUMBER(38,0)`) fits without
    /// truncation. Adapters with smaller native widths (xxhash64,
    /// FARM_FINGERPRINT) zero-extend.
    pub checksum: u128,
}

/// How the bisection runner split the primary-key space into chunks.
///
/// Surfaced on the diff result (the `BisectionStats` in
/// `rocky_core::compare::bisection`) so downstream consumers know whether
/// chunk identity is a numeric range, a tuple boundary, a hash bucket, or
/// a non-unique-ordering fallback.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SplitStrategy {
    /// Declared integer / numeric primary key; arithmetic split.
    IntRange,
    /// Composite primary key; per-level NTILE boundaries on the base side.
    Composite,
    /// UUID / opaque string primary key; single-level hash bucketing.
    HashBucket,
    /// No declared primary key; fallback ordering by the first column.
    /// Bisection on this strategy is **not exhaustive** — multiple rows
    /// can share the same chunk identity and tie-breaks are warehouse-
    /// defined. Callers should treat the diff as best-effort and surface
    /// a coverage warning.
    FirstColumn,
}

// ---------------------------------------------------------------------------
// Warehouse
// ---------------------------------------------------------------------------

/// Whether the case of a **quoted** identifier is part of object identity.
///
/// ‼️ Read the scope narrowly; it is one of two axes, not the whole answer.
/// This describes identifiers as Rocky renders its own targets — quoted. It
/// says nothing about *unquoted* references, which several warehouses fold
/// independently of this setting: Snowflake upper-cases them whatever
/// `QUOTED_IDENTIFIERS_IGNORE_CASE` says, so under `Significant` the quoted
/// `"orders"` and `"Orders"` are two objects while the unquoted `orders` and
/// `ORDERS` remain one. A consumer deciding whether an arbitrary SQL reference
/// names a routed target needs BOTH axes; the second is #1282. Treating this
/// value alone as "does case separate these two names" is the exact mistake an
/// earlier revision of #1281 made, and it produced a silent isolation break.
///
/// Deliberately two states and no `Unknown`. "Could not determine" is carried
/// by the `Err` arm of [`WarehouseAdapter::identifier_case_significance`], so
/// a caller cannot pattern-match a third variant and let it fall through a
/// gate — the failure mode #1240 records, where an `Unknown` type satisfied a
/// compatibility check unconditionally and the gate read as fail-open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaseSignificance {
    /// Two QUOTED spellings differing only by case name TWO objects.
    Significant,
    /// Two QUOTED spellings differing only by case name ONE object.
    Insignificant,
}

/// What a [`SqlDialect::watermark_hold_back`] predicate does with a row whose
/// timestamp column is NULL (#2376).
///
/// A NULL timestamp is neither below nor at the held-back maximum, so the
/// predicate has to say which side it lands on. Each call site picks the
/// variant that keeps its own NULL behaviour unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullTimestamps {
    /// Leave NULL-timestamp rows out: `ts < held_max`. The incremental
    /// INSERT already drops them with `ts > watermark`.
    Exclude,
    /// Keep NULL-timestamp rows: `(ts < held_max OR ts IS NULL)`. A full
    /// copy has no watermark filter and copies them today.
    Keep,
}

/// Render the [`SqlDialect::watermark_hold_back`] predicate from a column
/// reference and a timestamp literal the dialect has already rendered.
///
/// Shared so every dialect builds the same shape around its own quoting and
/// literal form.
pub fn hold_back_predicate(column: &str, literal: &str, nulls: NullTimestamps) -> String {
    match nulls {
        NullTimestamps::Exclude => format!("{column} < {literal}"),
        NullTimestamps::Keep => format!("({column} < {literal} OR {column} IS NULL)"),
    }
}

/// The warehouse-visible kind of an object already occupying a target, as
/// reported by [`WarehouseAdapter::object_kind`] (#2037).
///
/// Backs the strategy/target reconciliation check in `rocky-cli`:
/// `CREATE OR REPLACE <kind>` only ever replaces an object of that same
/// kind, so switching a model between `view` and a table-shaped strategy
/// (or back) hits the warehouse's own "Existing object X is of type Y,
/// trying to replace with type Z" error with no explanation. That check
/// compares this value against what the strategy implies and, on a real
/// mismatch, either refuses with a Rocky diagnostic or applies the model's
/// exact-kind drop permission before the replacement statement.
///
/// Unlike [`CaseSignificance`], this deliberately has a third state.
/// `CaseSignificance` has no `Unknown` because no state there would
/// truthfully mean "could not determine" (#1240 — a stray `Unknown`
/// satisfied a compatibility gate unconditionally). Here "could not
/// determine" IS a real, common outcome — the target may not exist yet, or
/// the adapter may not implement the probe at all (the default below
/// returns it) — and the caller's only correct response is to skip the
/// reconciliation check, not to treat it as a match or a mismatch. Match
/// this enum exhaustively (no `_ =>`) wherever it's compared, so a future
/// object kind fails to compile instead of silently falling into either
/// bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectKind {
    /// A base table — what `CREATE OR REPLACE TABLE` targets.
    Table,
    /// A view — what `CREATE OR REPLACE VIEW` targets.
    View,
    /// Could not be determined: the adapter doesn't implement the probe, or
    /// the query found no matching object. Callers must treat this as
    /// "skip the check", never as an implicit match or mismatch.
    Unknown,
}

/// Executes SQL against a warehouse and provides dialect information.
#[async_trait]
pub trait WarehouseAdapter: Send + Sync {
    /// Returns the SQL dialect for this warehouse.
    fn dialect(&self) -> &dyn SqlDialect;

    /// Whether a failed table description proves that its object is absent.
    /// Unknown and transport errors must return false. Permission errors must
    /// return false unless the warehouse combines denial with missing-object
    /// in one error code, as Snowflake does for 002003.
    fn is_missing_object_error(&self, _error: &AdapterError) -> bool {
        false
    }

    /// Whether a failed query proves that a column it names does not exist.
    /// Every other failure (a timeout, a lock, a syntax or permission error)
    /// must return false: it says nothing about the column.
    fn is_missing_column_error(&self, _error: &AdapterError) -> bool {
        false
    }

    /// Does the warehouse treat a QUOTED identifier's case as part of object
    /// identity, as observed right now?
    ///
    /// Not a dialect question. Snowflake's `QUOTED_IDENTIFIERS_IGNORE_CASE` is
    /// account/session state, and a BigQuery dataset carries its own
    /// `is_case_insensitive` — so two connections to the same dialect can
    /// legitimately disagree, and the answer has to be asked for rather than
    /// looked up (#1281).
    ///
    /// **The answer describes the probe's own request, and does not extend to
    /// a later one.** It is not durable connection state a caller may cache:
    /// Snowflake's SQL API opens an independent session per POST, so a
    /// subsequent statement can execute under a different value, and the
    /// account-level setting can change between the two regardless. A consumer
    /// that relaxes a safety decision on this answer must pin the setting for
    /// the statement it is deciding about, or accept that it is deciding on
    /// state that may no longer hold. This is not hypothetical caution — it is
    /// why #1281 ships the probe without a consumer: the routing relaxation it
    /// was written for could not honour it.
    ///
    /// **Nothing in the engine calls this yet.** #1281 lands the capability and
    /// its Snowflake grounding; #1282 is the intended consumer, because routing
    /// a reference correctly also needs the *unquoted*-uppercasing axis this
    /// answer does not carry. Shipping the probe unwired is deliberate: it is
    /// the half that is safe in every state, and it was live-verifiable while
    /// the Snowflake trial still answered metadata queries.
    ///
    /// **The default is `Err`, and that is load-bearing** for whoever wires it.
    /// An adapter that has not been grounded must not be read as reporting a
    /// definite answer, so a new adapter inherits today's refusals rather than
    /// silently acquiring a relaxation nobody verified. Adapters whose answer is
    /// a dialect constant (DuckDB, Databricks, Trino) override with that
    /// constant and issue no round trip.
    ///
    /// Callers MUST NOT relax a safety decision on `Err`. In particular a
    /// transport failure, a permissions error, and "this adapter does not
    /// implement the probe" are indistinguishable here **on purpose** — all
    /// three mean the same thing to a gate.
    async fn identifier_case_significance(&self) -> AdapterResult<CaseSignificance> {
        Err(AdapterError::msg(
            "this adapter does not report whether identifier case is part of object identity",
        ))
    }

    /// The catalog this connection resolves a catalogless target in, when the
    /// adapter can name it without a round trip.
    ///
    /// A model whose `[target]` sets no `catalog` renders as `schema.table`,
    /// which the warehouse resolves against the connection's current catalog.
    /// Rocky needs that name to decide whether a `catalog.schema.table` read
    /// in another model is that model's table or another catalog's table of
    /// the same `schema.table` (#1629) — a guess across catalogs can order a
    /// real dependency backwards.
    ///
    /// **`None` means "not established", never "no catalog".** The default is
    /// `None`, and that is load-bearing: a consumer treats it as unknown and
    /// derives nothing from it. Only an adapter that can state the answer
    /// exactly, without connecting, overrides it. DuckDB does: the catalog is
    /// the database file's name, which its own configuration determines.
    fn default_catalog(&self) -> Option<String> {
        None
    }

    /// Execute a SQL statement (DDL/DML) without returning rows.
    async fn execute_statement(&self, sql: &str) -> AdapterResult<()>;

    /// The statements this adapter waits on now, from every connector it
    /// owns. See [`crate::statement_cancel`].
    ///
    /// Default: none. An adapter that overrides
    /// [`Self::cancel_statement`] must also list its statements here, or
    /// nothing ever asks it to cancel one.
    fn in_flight_statements(&self) -> Vec<crate::statement_cancel::StatementHandle> {
        Vec::new()
    }

    /// Ask the warehouse to cancel one statement that
    /// [`Self::in_flight_statements`] listed.
    ///
    /// `rocky run` calls this on the paths that stop waiting on statements
    /// that still run: a forced exit and a fan-out abort. The caller bounds
    /// the call with its own timeout.
    ///
    /// Default: [`CancelOutcome::Unsupported`](crate::statement_cancel::CancelOutcome::Unsupported),
    /// with nothing sent. Every adapter in this workspace overrides it, so
    /// each one states its support where it is implemented.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError` when the cancel request fails: transport,
    /// auth, or a non-success response.
    async fn cancel_statement(
        &self,
        _handle: &crate::statement_cancel::StatementHandle,
    ) -> AdapterResult<crate::statement_cancel::CancelOutcome> {
        Ok(crate::statement_cancel::CancelOutcome::Unsupported)
    }

    /// Execute a SQL statement and return the warehouse-reported
    /// [`ExecutionStats`] (bytes scanned, bytes written, rows affected).
    ///
    /// Default: delegates to [`Self::execute_statement`] and returns
    /// [`ExecutionStats::default`] (all `None`). Adapters that have
    /// access to statement-level stats (BigQuery's
    /// `statistics.query.totalBytesBilled`, Databricks's
    /// `result.manifest.total_byte_count`, Snowflake's
    /// `statistics.queryLoad`) should override to populate the fields.
    ///
    /// Used by the materialize path in `rocky-cli` to populate
    /// `MaterializationOutput.bytes_scanned` / `.bytes_written` so
    /// `rocky cost` can derive a real dollar figure for bytes-priced
    /// warehouses (BigQuery on-demand).
    async fn execute_statement_with_stats(&self, sql: &str) -> AdapterResult<ExecutionStats> {
        self.execute_statement(sql)
            .await
            .map(|()| ExecutionStats::default())
    }

    /// Whether [`Self::execute_statement_with_upstream_reads`] can measure.
    /// The runner asks before it routes a model's statements through it, so
    /// an adapter that cannot measure keeps its ordinary statement path.
    /// Default: `false`. DuckDB: `true`.
    fn measures_upstream_reads(&self) -> bool {
        false
    }

    /// Run one statement like [`Self::execute_statement_with_stats`] and also
    /// report what the statement read from each table.
    ///
    /// The second value is `None` when the adapter cannot say, or when its
    /// measurement failed. It is never an empty-looking guess: `None` means
    /// not measured. A failed measurement never fails the statement; only a
    /// failed statement is an `Err`.
    ///
    /// - **DuckDB:** profiles the statement and reads its table scans.
    /// - **Every other adapter:** the default, which measures nothing.
    async fn execute_statement_with_upstream_reads(
        &self,
        sql: &str,
    ) -> AdapterResult<(ExecutionStats, Option<crate::state::UpstreamReads>)> {
        self.execute_statement_with_stats(sql)
            .await
            .map(|stats| (stats, None))
    }

    /// Execute the statements from [`SqlDialect::delete_insert_sql`], reporting
    /// each in order. The default preserves the dialect's statement boundaries.
    /// Adapters can override this to group the writes in one transaction.
    async fn execute_delete_insert(
        &self,
        statements: &[String],
        measure_reads: bool,
    ) -> AdapterResult<Vec<(ExecutionStats, Option<crate::state::UpstreamReads>)>> {
        let mut reports = Vec::with_capacity(statements.len());
        for sql in statements {
            let report = if measure_reads {
                self.execute_statement_with_upstream_reads(sql).await?
            } else {
                (self.execute_statement_with_stats(sql).await?, None)
            };
            reports.push(report);
        }
        Ok(reports)
    }

    /// Execute a kind switch in one transaction when supported. `None` means
    /// unsupported; the caller must not drop the old object. If CREATE fails,
    /// the adapter rolls back the DROP before returning an error. A failed
    /// COMMIT can leave target state uncertain and must say so in its error.
    async fn atomic_drop_and_create(
        &self,
        _drop_sql: &str,
        _create_sql: &str,
    ) -> AdapterResult<Option<ExecutionStats>> {
        Ok(None)
    }

    /// Replace every row of the existing table `target` (a formatted table
    /// ref) with the rows of `select_sql`, in one transaction that also
    /// reconciles the table's columns with the query's
    /// ([`TableReplace::InPlaceOverwrite`], ADR-ICEBERG-DUCKDB D3).
    ///
    /// Any failure rolls the transaction back and leaves the old table and
    /// rows in place. `Ok(None)` means the adapter cannot do this; the
    /// caller must then refuse, never fall back to a drop.
    async fn overwrite_in_place(
        &self,
        _target: &str,
        _select_sql: &str,
    ) -> AdapterResult<Option<ExecutionStats>> {
        Ok(None)
    }

    /// Whether `object_kind` can distinguish table from view on this adapter.
    fn supports_object_kind_probe(&self) -> bool {
        false
    }

    /// Classify an error this adapter returned into a run-loop
    /// [`FailureClass`](crate::failure_class::FailureClass).
    ///
    /// The run loop calls this to decide whether a failed model is worth
    /// re-running: only [`FailureClass::Transient`] is retried;
    /// [`FailureClass::Permanent`] and [`FailureClass::Unknown`] fail closed.
    ///
    /// The default is [`FailureClass::Unknown`] — an adapter that has not
    /// opted in never has its failures retried. Adapters override this to map
    /// their own error taxonomy (the same retryable set their connector-level
    /// retry loop already uses) onto the shared vocabulary.
    ///
    /// [`FailureClass::Transient`]: crate::failure_class::FailureClass::Transient
    /// [`FailureClass::Permanent`]: crate::failure_class::FailureClass::Permanent
    /// [`FailureClass::Unknown`]: crate::failure_class::FailureClass::Unknown
    fn classify_failure(&self, _err: &AdapterError) -> crate::failure_class::FailureClass {
        crate::failure_class::FailureClass::Unknown
    }

    /// Execute a SQL query and return rows.
    async fn execute_query(&self, sql: &str) -> AdapterResult<QueryResult>;

    /// Execute a SQL query and return the result as a single Apache Arrow
    /// [`RecordBatch`](arrow::record_batch::RecordBatch).
    ///
    /// **Proof-of-concept method.** Only `rocky-duckdb` implements this today.
    /// The default impl returns an `AdapterError`, so existing adapters keep
    /// working unchanged. The goal is to establish Arrow as the canonical
    /// inter-adapter wire format ahead of a per-adapter rollout (Databricks,
    /// Snowflake, BigQuery, Trino, Iceberg, Airbyte, Fivetran).
    ///
    /// Implementations that produce multiple batches MUST concatenate them
    /// into a single `RecordBatch` so callers can treat the result as one
    /// contiguous columnar slice. Streaming variants will land as a separate
    /// trait method in a follow-up PR.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError` if the adapter does not implement this method
    /// or if the underlying warehouse query fails.
    async fn fetch_arrow_batch(
        &self,
        _sql: &str,
    ) -> AdapterResult<arrow::record_batch::RecordBatch> {
        Err(AdapterError::msg(
            "fetch_arrow_batch not supported by this adapter",
        ))
    }

    /// Describe a table's columns (name, type, nullable).
    async fn describe_table(&self, table: &TableRef) -> AdapterResult<Vec<ColumnInfo>>;

    /// Describe the columns a query returns (name, type, order), without
    /// running the query or creating an object.
    ///
    /// `sql` is one `SELECT` with no trailing `;`. A repeated column name
    /// comes back as the warehouse would name it in a table built from the
    /// query.
    ///
    /// An implementation must return an error, and run nothing, when `sql` is
    /// not one complete query by the warehouse's own parser. A caller may
    /// then embed `sql` as a subquery. This does not prove that `sql` only
    /// reads: a view or a macro can call `nextval()`. A caller that runs
    /// `sql` must stop that itself, for example with a read-only transaction.
    ///
    /// The default returns an error. Only `rocky-duckdb` implements this.
    async fn describe_query(&self, _sql: &str) -> AdapterResult<Vec<ColumnInfo>> {
        Err(AdapterError::msg(
            "describe_query not supported by this adapter",
        ))
    }

    /// The existing target's warehouse-visible kind (table vs view) — see
    /// [`ObjectKind`] (#2037).
    ///
    /// Default: `Ok(ObjectKind::Unknown)`. Every adapter but `rocky-duckdb`
    /// reports this today, which makes the reconciliation check this backs
    /// a no-op for them: their `CREATE OR REPLACE <kind>` runs exactly as
    /// it always has. A failed probe is also Unknown and never authorizes a
    /// drop; with explicit permission the run reports why it was unused.
    /// Extending this to
    /// another adapter is a follow-up, not a prerequisite.
    ///
    /// # Errors
    ///
    /// Return `AdapterError` only for a transport/permission failure asking
    /// the warehouse. This probe is advisory, never safety-critical: the
    /// caller treats any `Err` the same as `Ok(ObjectKind::Unknown)` — a
    /// failure to determine the kind never blocks a run that would
    /// otherwise proceed.
    async fn object_kind(&self, _table: &TableRef) -> AdapterResult<ObjectKind> {
        Ok(ObjectKind::Unknown)
    }

    /// Preflight a promotion destination. Return `None` only when its namespace
    /// exists and the object is absent. Unknown kinds and unsupported probes
    /// must fail; promotion uses this before its first write.
    async fn promotion_destination_kind(
        &self,
        _table: &TableRef,
    ) -> AdapterResult<Option<ObjectKind>> {
        Err(AdapterError::msg(
            "this adapter cannot preflight promotion destinations",
        ))
    }

    /// A cheap, opaque change-marker for a source table, used by the
    /// replication runner's skip-unchanged pruning (`prune_unchanged`) to
    /// decide whether a source has been written since the last successful
    /// copy.
    ///
    /// The value is treated as opaque and compared only for equality — its
    /// internal shape is not interpreted. Adapters that have no cheap change
    /// signal return `Ok(None)`, in which case the runner always copies and
    /// never prunes. The marker MUST advance on every source data write and
    /// stay stable when the source is untouched; a marker that misses a write
    /// would let the runner skip a changed table, so adapters must err toward
    /// a marker that changes too often rather than too rarely. A marker that
    /// is good enough only to force a build belongs in
    /// [`Self::skip_gate_change_marker`] instead.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError` if the metadata query fails. The runner treats a
    /// hard error the same as `None` (copy, don't prune) so a transient
    /// metadata failure never causes a false skip.
    async fn source_change_marker(&self, _table: &TableRef) -> AdapterResult<Option<String>> {
        Ok(None)
    }

    /// A change marker for a source table that the `--skip-unchanged` gate
    /// reads (#2895). The gate uses it only to force a build: a marker that
    /// moved, or one present on only one side, rebuilds the model. An equal
    /// marker never lets a model skip by itself.
    ///
    /// Because the gate never skips on it, this marker may be weaker than
    /// [`Self::source_change_marker`]. It may miss some writes; it must
    /// never claim a change for a table that the caller did not name. The
    /// default returns [`Self::source_change_marker`].
    ///
    /// - **Databricks:** the default (`DESCRIBE DETAIL`).
    /// - **Snowflake:** `LAST_ALTERED`, `ROW_COUNT` and `BYTES` from
    ///   `INFORMATION_SCHEMA.TABLES`, for a base table only.
    /// - **BigQuery:** `last_modified_time`, `row_count` and `size_bytes`
    ///   from the dataset's `__TABLES__`, for a table only.
    /// - **DuckDB:** the row count and a sum of row hashes, read over the
    ///   whole table (#2962). DuckDB has no per-table change signal.
    /// - **The rest:** `Ok(None)`, so the gate decides on `MAX(ts)` and
    ///   `COUNT(*)` alone.
    ///
    /// On Snowflake the gate passes stored names: a quoted part as written
    /// and an unquoted part in upper case. `catalog` is empty for a two-part
    /// read, which resolves in the session's database.
    ///
    /// Never implement [`Self::source_change_marker`] with a marker that is
    /// only good enough here: replication `prune_unchanged` skips a copy on
    /// an equal `source_change_marker`.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError` if the metadata query fails. The gate treats
    /// an error the same as `None`.
    async fn skip_gate_change_marker(&self, table: &TableRef) -> AdapterResult<Option<String>> {
        self.source_change_marker(table).await
    }

    /// The current version number of a table, read after Rocky wrote it.
    ///
    /// The runner records the answer as
    /// [`crate::state::OutputVersion::DeltaObserved`]. It is an observation,
    /// not a proof: another writer can commit between Rocky's write and this
    /// read, so the version can be later than Rocky's commit, never earlier.
    ///
    /// - **Databricks:** the `version` column of `DESCRIBE HISTORY <table>
    ///   LIMIT 1` (Delta tables).
    /// - **Every other adapter:** `Ok(None)`, the default. The runner records
    ///   `Unversioned { reason: adapter_has_no_version }`.
    ///
    /// The read is optional, so an implementation must make **one attempt**:
    /// no retries, no draw from a shared run-level retry budget, no circuit
    /// breaker accounting, and a short timeout. It must never cost the run's
    /// real writes anything.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError` if the query fails or its answer has no usable
    /// version. The runner records `Unversioned { reason: observe_failed }`
    /// and logs a warning. A failed read never fails the run.
    async fn observed_table_version(&self, _table: &TableRef) -> AdapterResult<Option<u64>> {
        Ok(None)
    }

    /// The bytes each of these tables stores, read once after every model
    /// of the run has finished.
    ///
    /// The answer has one entry per input table, in the same order. The
    /// runner records each as [`crate::state::ModelExecution::stored_bytes`]
    /// and `rocky cost` shows it. An answer must be a measurement, never a
    /// guess: an entry the adapter cannot measure is `None`, which reads as
    /// unknown.
    ///
    /// - **DuckDB:** one plain `CHECKPOINT` per distinct file database in the
    ///   batch (never `FORCE CHECKPOINT`), then, per table, the distinct
    ///   storage blocks its column segments occupy, times the block size
    ///   ([`crate::state::StoredBytesBasis::AllocatedBlocks`], an estimate).
    ///   `None` for an in-memory database, and for every table of a database
    ///   whose checkpoint fails.
    /// - **Every other adapter:** all `None`, the default.
    ///
    /// The runner calls this at most once per model execution phase, after
    /// the last model, so no model's write is in flight. The content-addressed
    /// path does not call it: it records the exact size of the Parquet files
    /// it wrote.
    ///
    /// Like [`Self::observed_table_version`], the read is optional: make
    /// **one attempt**, with no retries and no draw from the run's retry
    /// budget. An implementation may flush data the warehouse would flush
    /// anyway (DuckDB writes its WAL into the database file), but must not
    /// change table contents.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError` only if the whole measurement fails. The runner
    /// then records every table as `None` and logs. A failed read never fails
    /// the run.
    async fn stored_tables_bytes(
        &self,
        tables: &[TableRef],
    ) -> AdapterResult<Vec<Option<crate::state::StoredBytes>>> {
        Ok(vec![None; tables.len()])
    }

    /// Refuse a watermark filter the session would read in a zone other than
    /// UTC (#2395).
    ///
    /// [`SqlDialect::watermark_where`] renders the stored UTC watermark as a
    /// bare `TIMESTAMP '…'` literal. On a time-zone timestamp column the
    /// warehouse reads it in the session zone, so a zone west of UTC skips
    /// rows. The runner calls this before it builds a watermark filter.
    ///
    /// Default: nothing to check. An adapter either pins its session to UTC
    /// (Postgres, Trino, Spark) or renders a zone-explicit literal (DuckDB).
    /// An adapter that can do neither checks the zone here and errors when it
    /// is not UTC.
    async fn check_watermark_time_zone(&self) -> AdapterResult<()> {
        Ok(())
    }

    /// Cheap connectivity check. Exercises the auth path and verifies
    /// the warehouse is reachable without doing real work.
    ///
    /// Used by `rocky doctor --check auth`. Default: `SELECT 1`.
    /// Adapters with cheaper ping paths can override.
    async fn ping(&self) -> AdapterResult<()> {
        self.execute_statement("SELECT 1").await
    }

    /// Run EXPLAIN or a dry-run cost estimate for a SQL statement.
    ///
    /// Returns cost metadata (bytes scanned, rows, compute units) and
    /// the raw EXPLAIN output. Not all warehouses support this — the
    /// default returns an error.
    ///
    /// Per-warehouse expectations:
    /// - **Databricks:** `EXPLAIN FORMATTED` or `EXPLAIN COST`.
    /// - **Snowflake:** `EXPLAIN USING JSON`.
    /// - **BigQuery:** `jobs.query(dryRun=true)`.
    /// - **DuckDB:** `EXPLAIN ANALYZE`.
    async fn explain(&self, _sql: &str) -> AdapterResult<ExplainResult> {
        Err(AdapterError::msg("explain not supported by this adapter"))
    }

    /// Whether this adapter is experimental.
    ///
    /// Experimental adapters may have incomplete feature coverage or
    /// behavioral differences compared to production-ready adapters
    /// (Databricks, Snowflake). The runtime logs a warning at startup
    /// when an experimental adapter is selected.
    fn is_experimental(&self) -> bool {
        false
    }

    /// Compute warehouse name, if this adapter has one.
    ///
    /// Used by SQL generators that emit `WAREHOUSE = …` clauses (currently
    /// only Snowflake's `CREATE DYNAMIC TABLE`). Returns `None` for
    /// adapters without a compute-warehouse concept (Databricks routes
    /// to a configured SQL endpoint instead, BigQuery is serverless,
    /// DuckDB is in-process).
    fn warehouse_name(&self) -> Option<&str> {
        None
    }

    /// Whether this adapter can safely execute statements concurrently.
    ///
    /// Remote warehouses (Databricks, Snowflake, BigQuery, Trino) open a
    /// fresh REST/connection per statement and can run many in parallel, so
    /// they return `true` (the default). DuckDB shares a single in-process
    /// connection behind one mutex — concurrent calls just serialize through
    /// it — so it returns `false`.
    ///
    /// The transformation runner consults this to cap intra-layer model
    /// concurrency and the `--skip-unchanged` gate probes: adapters returning
    /// `false` always run serially regardless of the `--parallel` flag.
    fn supports_concurrent_execution(&self) -> bool {
        true
    }

    /// List table names in a given catalog + schema.
    ///
    /// Used by `rocky discover` to verify which tables actually exist
    /// in the source warehouse (table-existence filtering). Table names
    /// are returned lowercase for case-insensitive matching.
    ///
    /// Default: returns an error indicating the adapter doesn't support
    /// listing. Callers handle this gracefully (include all discovered
    /// tables without filtering and log a warning).
    async fn list_tables(&self, _catalog: &str, _schema: &str) -> AdapterResult<Vec<String>> {
        Err(AdapterError::msg(
            "list_tables not supported by this adapter",
        ))
    }

    /// Materialize `source` into `branch_schema` under the same table name.
    ///
    /// Used by `rocky preview create` to populate the per-PR branch schema
    /// for every model not in the prune set, so the branch run only needs
    /// to re-execute the changed-and-downstream slice. The default impl
    /// is a portable `CREATE OR REPLACE TABLE "{branch}"."{table}" AS
    /// SELECT * FROM "{src_schema}"."{table}"` that works on DuckDB and
    /// any warehouse whose CTAS accepts the two-part `schema.table` form
    /// without a catalog prefix. Adapters with native zero-copy primitives
    /// (Databricks `SHALLOW CLONE`, Snowflake `CLONE`, BigQuery
    /// `CREATE TABLE ... COPY`) override to swap CTAS for the cheaper
    /// metadata-only operation.
    ///
    /// Lives on the in-tree `rocky-core` trait only — the SDK
    /// `WarehouseAdapter` does not yet expose a clone primitive, and
    /// `preview create` is already coupled to in-tree adapters via the
    /// registry.
    ///
    /// `branch_schema` and `source.{schema,table}` are validated as SQL
    /// identifiers before being interpolated into DDL; `source.catalog`
    /// is ignored by the default impl so it stays portable to DuckDB
    /// (which doesn't take a catalog prefix on CTAS in this shape).
    /// Adapters that override are responsible for their own validation
    /// and quoting.
    ///
    /// # Errors
    ///
    /// Surfaces any [`AdapterError`] from the underlying `execute_statement`
    /// — most commonly "source table does not exist in base schema",
    /// which `preview create` records as `copy_strategy = "failed"` so the
    /// rest of the copy set still runs.
    async fn clone_table_for_branch(
        &self,
        source: &TableRef,
        branch_schema: &str,
    ) -> AdapterResult<()> {
        rocky_sql::validation::validate_identifier(branch_schema).map_err(AdapterError::new)?;
        rocky_sql::validation::validate_identifier(&source.schema).map_err(AdapterError::new)?;
        rocky_sql::validation::validate_identifier(&source.table).map_err(AdapterError::new)?;
        let table = &source.table;
        let src_schema = &source.schema;
        let sql = format!(
            "CREATE OR REPLACE TABLE \"{branch_schema}\".\"{table}\" AS \
             SELECT * FROM \"{src_schema}\".\"{table}\""
        );
        self.execute_statement(&sql).await
    }

    /// Compute checksums for a batch of chunks defined by primary-key
    /// ranges. The bisection runner in
    /// [`crate::compare::bisection`] calls this once per recursion level
    /// per side; one call returns up to `K` chunks.
    ///
    /// **Returns one entry per non-empty chunk.** Chunks with zero rows on
    /// this side MAY be omitted by the implementation; callers MUST index
    /// the result by [`ChunkChecksum::chunk_id`], not by vector position.
    /// A `chunk_id` absent from the returned vector is equivalent to
    /// `ChunkChecksum { chunk_id, row_count: 0, checksum: 0 }`. This
    /// alignment burden lives on the caller because `GROUP BY chunk_id`
    /// drops empty groups on every target warehouse and back-filling
    /// per-adapter is error-prone.
    ///
    /// `value_columns` are the non-key columns the caller cares about.
    /// The row hash covers `pk_column` **and** `value_columns` (see
    /// [`crate::compare::bisection::checksum_hash_columns`]); a
    /// value-only hash misses values that swap between keys.
    /// `pk_column` also identifies the bucketing column. The default impl
    /// supports a single integer/numeric column (`PkRange::IntRange`);
    /// composite and hash-bucket strategies require an adapter override
    /// that knows how to emit the corresponding bucketing SQL.
    ///
    /// **Integer-PK value range.** The default impl interpolates `lo`
    /// and `hi` as decimal literals into SQL, and the chunk-id
    /// arithmetic uses 64-bit floating-point. Tables whose PK exceeds
    /// the i64 range require an adapter override that handles wider
    /// integers natively.
    ///
    /// The default implementation uses [`SqlDialect::row_hash_expr`] +
    /// `BIT_XOR` to produce a portable query. Adapters with native
    /// hash + bucketing primitives (DuckDB `hash()` + `width_bucket`,
    /// BigQuery `FARM_FINGERPRINT`, Snowflake `HASH` + `BITXOR_AGG`,
    /// Databricks `xxhash64`) override for performance.
    async fn checksum_chunks(
        &self,
        table: &TableRef,
        pk_column: &str,
        value_columns: &[String],
        pk_ranges: &[PkRange],
    ) -> AdapterResult<Vec<ChunkChecksum>> {
        default_checksum_chunks(self, table, pk_column, value_columns, pk_ranges).await
    }

    /// Adapter-tuned override for the bisection leaf-row threshold (the
    /// `MIN_CHUNK_ROWS` knob). Below this row count, the bisection runner
    /// stops splitting and materializes the chunk for row-by-row diff.
    ///
    /// Defaults to `1000`, which lands break-even on DuckDB and similar
    /// in-process engines. Adapters with high per-query setup cost
    /// (Databricks, Snowflake, BigQuery) override to a higher value to
    /// avoid spending fixed roundtrip cost on small chunks.
    fn recommended_leaf_size(&self) -> u64 {
        1000
    }

    /// Adapter-tuned override for the row-count threshold above which
    /// UUID / hash-bucket-PK tables auto-fall-back from bisection to
    /// sampled (with a coverage warning).
    ///
    /// Defaults to `10_000_000` — chosen so the auto-fallback fires before
    /// a single mismatched bucket on `K=32` materializes more than ~300k
    /// rows per side. Adapters with cheap large-table scans (or with
    /// native hash-clustering guarantees) can lower this; the default is
    /// conservative.
    fn recommended_uuid_threshold(&self) -> u64 {
        10_000_000
    }
}

/// Default `checksum_chunks` implementation, factored out so it lives
/// outside the trait body and can call helpers without recursion-into-self
/// concerns. Adapter overrides bypass this entirely.
async fn default_checksum_chunks(
    adapter: &(impl WarehouseAdapter + ?Sized),
    table: &TableRef,
    pk_column: &str,
    value_columns: &[String],
    pk_ranges: &[PkRange],
) -> AdapterResult<Vec<ChunkChecksum>> {
    if pk_ranges.is_empty() {
        return Ok(Vec::new());
    }

    // Sub-step 1 supports IntRange only; composite + hash-bucket land in
    // follow-up phases. The error here is what the bisection runner
    // surfaces to the user when they request `--algorithm=bisection` on a
    // table whose PK isn't a single integer column on an adapter without
    // a native override.
    let (lo_min, hi_max, k) = uniform_int_range_window(pk_ranges)?;
    let step = (hi_max - lo_min) / (k as i128);
    if step <= 0 {
        return Err(AdapterError::msg(
            "default checksum_chunks requires a positive integer step \
             across the chunk window (lo == hi or hi < lo)",
        ));
    }

    rocky_sql::validation::validate_identifier(pk_column).map_err(AdapterError::new)?;
    for col in value_columns {
        rocky_sql::validation::validate_identifier(col).map_err(AdapterError::new)?;
    }

    let dialect = adapter.dialect();
    let table_ref = dialect.format_table_ref(&table.catalog, &table.schema, &table.table)?;
    // Hash the key together with the values. With a value-only hash,
    // rows that swap values between keys hash the same, and two rows
    // that change to one shared value tuple cancel under `BIT_XOR`
    // (`h ^ h = 0`). With the key in the hash, rows at different keys
    // never share a hash input. Rows that repeat the same key AND
    // values still cancel in pairs; the bisection scope assumes a
    // unique key.
    let row_hash = dialect.row_hash_expr(&crate::compare::bisection::checksum_hash_columns(
        pk_column,
        value_columns,
    ))?;

    // FLOOR((pk - lo) / step) is the most-portable chunk-id construction —
    // works on Snowflake, Databricks Spark, BigQuery, and DuckDB without
    // dialect dispatch. The outer LEAST clamp handles the integer-step
    // truncation case: when `step * k < hi - lo`, the last chunk absorbs
    // the remainder (per `split_int_range`'s contract), so the SQL
    // bucketing must clamp the highest pk values back into chunk K-1
    // instead of overflowing to K. The outer SELECT pins ORDER BY for
    // stable serialization.
    let last_id = k - 1;
    let pk_quoted = dialect.quote_identifier(pk_column);
    let sql = format!(
        "SELECT chunk_id, COUNT(*) AS row_count, BIT_XOR({row_hash}) AS chk \
         FROM ( \
             SELECT *, \
                    LEAST( \
                        CAST(FLOOR((CAST({pk_quoted} AS DOUBLE) - {lo}) / {step}) AS BIGINT), \
                        {last_id} \
                    ) AS chunk_id \
             FROM {table_ref} \
             WHERE {pk_quoted} IS NOT NULL \
               AND {pk_quoted} >= {lo} \
               AND {pk_quoted} < {hi} \
         ) AS chunked \
         GROUP BY chunk_id \
         ORDER BY chunk_id",
        lo = lo_min,
        hi = hi_max,
    );

    let result = adapter.execute_query(&sql).await?;
    parse_chunk_checksums(&result, k)
}

/// Verifies the caller passed `K` contiguous, equal-width `IntRange`
/// chunks and returns `(lo_min, hi_max, K)` so the default impl can
/// derive the SQL `FLOOR((pk - lo) / step)` predicate.
fn uniform_int_range_window(pk_ranges: &[PkRange]) -> AdapterResult<(i128, i128, u32)> {
    let mut lo_min: Option<i128> = None;
    let mut hi_max: Option<i128> = None;
    for range in pk_ranges {
        match range {
            PkRange::IntRange { lo, hi } => {
                lo_min = Some(lo_min.map_or(*lo, |x| x.min(*lo)));
                hi_max = Some(hi_max.map_or(*hi, |x| x.max(*hi)));
            }
            PkRange::Composite { .. } | PkRange::HashBucket { .. } => {
                return Err(AdapterError::msg(
                    "default checksum_chunks supports IntRange only; \
                     composite and hash-bucket strategies require an \
                     adapter override",
                ));
            }
        }
    }
    let lo = lo_min.expect("non-empty pk_ranges checked above");
    let hi = hi_max.expect("non-empty pk_ranges checked above");
    let k = u32::try_from(pk_ranges.len())
        .map_err(|_| AdapterError::msg("checksum_chunks accepts up to u32::MAX chunks per call"))?;
    Ok((lo, hi, k))
}

/// Parse a `chunk_id, row_count, chk` result set into [`ChunkChecksum`]
/// rows. Empty chunks are absent from the input by SQL contract — the
/// caller back-fills via `chunk_id`.
fn parse_chunk_checksums(result: &QueryResult, k: u32) -> AdapterResult<Vec<ChunkChecksum>> {
    let mut out = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        if row.len() < 3 {
            return Err(AdapterError::msg(
                "checksum_chunks query returned a row with fewer than 3 \
                 columns; expected (chunk_id, row_count, chk)",
            ));
        }
        let chunk_id: u32 = parse_chunk_id(&row[0], k)?;
        let row_count: u64 = parse_u64(&row[1])?;
        let checksum: u128 = parse_checksum(&row[2])?;
        out.push(ChunkChecksum {
            chunk_id,
            row_count,
            checksum,
        });
    }
    Ok(out)
}

fn parse_chunk_id(v: &serde_json::Value, k: u32) -> AdapterResult<u32> {
    let raw = parse_i128(v)?;
    if raw < 0 || raw >= i128::from(k) {
        return Err(AdapterError::msg(format!(
            "checksum_chunks returned chunk_id={raw}, outside [0, {k})"
        )));
    }
    Ok(raw as u32)
}

fn parse_u64(v: &serde_json::Value) -> AdapterResult<u64> {
    let raw = parse_i128(v)?;
    u64::try_from(raw).map_err(|_| {
        AdapterError::msg(format!(
            "checksum_chunks returned row_count={raw}, expected non-negative u64"
        ))
    })
}

fn parse_checksum(v: &serde_json::Value) -> AdapterResult<u128> {
    let raw = parse_i128(v)?;
    Ok(raw as u128)
}

fn parse_i128(v: &serde_json::Value) -> AdapterResult<i128> {
    if let Some(s) = v.as_str() {
        return s.parse::<i128>().map_err(|e| {
            AdapterError::msg(format!(
                "failed to parse {s:?} as i128 from checksum_chunks result: {e}"
            ))
        });
    }
    if let Some(n) = v.as_i64() {
        return Ok(n.into());
    }
    if let Some(n) = v.as_u64() {
        return Ok(n.into());
    }
    Err(AdapterError::msg(format!(
        "checksum_chunks result column had unexpected JSON shape: {v:?}"
    )))
}

// ---------------------------------------------------------------------------
// SQL Dialect
// ---------------------------------------------------------------------------

/// How a dialect replaces an existing table on a full refresh. See
/// [`SqlDialect::table_replace`] and ADR-REPLACE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableReplace {
    /// [`SqlDialect::create_table_as`] replaces the table in one atomic call.
    Atomic,
    /// No atomic replace: build a stage, then swap it in by rename
    /// ([`crate::replace::StagedSwap`]).
    StagedSwap,
    /// No atomic replace and no rename in a write transaction (an Iceberg
    /// catalog attached to DuckDB): reconcile the columns, delete every row
    /// and insert the new ones, all in one transaction, through
    /// [`WarehouseAdapter::overwrite_in_place`]. See ADR-ICEBERG-DUCKDB D3.
    InPlaceOverwrite,
}

/// What kind of catalog a name refers to, as the dialect knows it from its
/// configuration (never by probing the database). It decides which
/// strategies Rocky writes there ([`crate::sql_gen::refuse_on_catalog_kind`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogKind {
    /// The warehouse's own catalog: every strategy the dialect supports.
    Native,
    /// An Iceberg REST catalog attached to DuckDB (ADR-ICEBERG-DUCKDB).
    IcebergRest,
    /// A DuckLake catalog attached to DuckDB (ADR-DUCKLAKE).
    DuckLake,
    /// A name with DuckLake's hidden metadata-catalog prefix
    /// (`__ducklake_metadata_<alias>`). Rocky never writes there, on any
    /// dialect: it would edit a lake's own catalog tables.
    DuckLakeMetadata,
}

impl CatalogKind {
    /// How the kind is named in an error message.
    #[must_use]
    pub const fn describe(self) -> &'static str {
        match self {
            Self::Native => "a native catalog",
            Self::IcebergRest => "an attached Iceberg catalog",
            Self::DuckLake => "an attached DuckLake catalog",
            Self::DuckLakeMetadata => "a DuckLake metadata catalog, which Rocky never writes",
        }
    }

    /// [`CatalogKind::DuckLakeMetadata`] when `catalog` has DuckLake's
    /// metadata-catalog prefix (case-insensitive), else `None`. Every
    /// [`SqlDialect::catalog_kind`] checks it first.
    #[must_use]
    pub fn reserved(catalog: &str) -> Option<Self> {
        catalog
            .to_ascii_lowercase()
            .starts_with(crate::config::DUCKLAKE_METADATA_CATALOG_PREFIX)
            .then_some(Self::DuckLakeMetadata)
    }
}

/// [`SqlDialect::bare_column_identifier`] for a name that is a plain
/// identifier; any other text is returned as written.
///
/// For names that no earlier step validated (CSV headers, fixture keys):
/// quoting arbitrary text could let it break out of the quotes.
#[must_use]
pub fn quote_if_plain(dialect: &dyn SqlDialect, name: &str) -> String {
    if rocky_sql::validation::validate_identifier(name).is_ok() {
        dialect.bare_column_identifier(name)
    } else {
        name.to_string()
    }
}

/// Generates warehouse-specific SQL syntax.
///
/// Each warehouse adapter provides a dialect implementation. rocky-core's
/// SQL generation functions use this trait instead of hardcoding SQL patterns.
pub trait SqlDialect: Send + Sync {
    /// Human-readable dialect name, used in diagnostics and
    /// known-limitation errors (e.g. `"snowflake"`, `"bigquery"`,
    /// `"trino"`, `"databricks"`).
    ///
    /// The default is intentionally generic so the trait stays
    /// object-safe and existing test dialects keep compiling; every
    /// shipping adapter overrides it.
    fn name(&self) -> &'static str {
        "unknown"
    }

    /// Format a fully qualified table reference.
    /// Databricks: `catalog.schema.table` (three-part)
    /// DuckDB/Postgres: `schema.table` (two-part)
    fn format_table_ref(&self, catalog: &str, schema: &str, table: &str) -> AdapterResult<String>;

    /// Whether this dialect can render lakehouse-native `format = X` DDL
    /// (the Spark/Databricks `CREATE OR REPLACE TABLE … USING DELTA |
    /// ICEBERG … TBLPROPERTIES(…)` shape, plus `STREAMING TABLE` and the
    /// MV variant).
    ///
    /// Only the Databricks dialect emits this grammar today, so the
    /// default is `false`. `generate_lakehouse_ddl` consults this and
    /// fails fast with a clear known-limitation error rather than
    /// emitting Spark-only SQL that the target warehouse rejects.
    ///
    /// This is a capability flag, not a vendor flag: a future Trino
    /// (Iceberg-native) lakehouse path would override it to `true` once
    /// the generator learns Trino's `WITH (format = 'ICEBERG')` shape.
    fn supports_lakehouse_format_ddl(&self) -> bool {
        false
    }

    /// Whether this dialect can render Delta-Lake maintenance operations
    /// (`OPTIMIZE` / `VACUUM` / `ZORDER`). Only the Databricks dialect
    /// today; the default is `false`.
    ///
    /// `compact` / `archive` consult this and fail fast with a clear
    /// known-limitation error rather than emitting `OPTIMIZE` / `VACUUM`
    /// (and the Databricks-only `DATEADD` form) that the target
    /// warehouse rejects at parse time.
    fn supports_delta_maintenance(&self) -> bool {
        false
    }

    /// How a full refresh replaces an existing table in `catalog`
    /// (ADR-REPLACE). A full refresh must never leave the target missing.
    ///
    /// The default, [`TableReplace::Atomic`], says
    /// [`SqlDialect::create_table_as`] already replaces in one call:
    /// `CREATE OR REPLACE TABLE … AS` (Databricks, Snowflake, BigQuery,
    /// DuckDB, ClickHouse, Spark), or a script the warehouse runs as one
    /// transaction (PostgreSQL, Redshift, SQL Server).
    ///
    /// A dialect with no atomic replace (Trino: no `CREATE OR REPLACE` on
    /// every connector, no multi-statement transactions) returns
    /// [`TableReplace::StagedSwap`]. Rocky then builds the new table under a
    /// stage name and swaps it in by rename ([`crate::replace::StagedSwap`]),
    /// so a failed build leaves the old table untouched.
    ///
    /// Keyed on the catalog because one dialect can serve catalogs with
    /// different capabilities.
    fn table_replace(&self, catalog: &str) -> TableReplace {
        let _ = catalog;
        TableReplace::Atomic
    }

    /// What kind of catalog `catalog` is. Every catalog of a warehouse is
    /// [`CatalogKind::Native`] unless the dialect was configured with
    /// attachments (the DuckDB `[[adapter.<name>.attach]]` list).
    fn catalog_kind(&self, catalog: &str) -> CatalogKind {
        CatalogKind::reserved(catalog).unwrap_or(CatalogKind::Native)
    }

    /// `ALTER TABLE <from> RENAME TO <to>`, both formatted table refs in the
    /// same catalog and schema. `if_exists` renders the form that is a no-op
    /// when `from` is missing.
    ///
    /// Required by every dialect that returns [`TableReplace::StagedSwap`].
    /// The default refuses, so a dialect that forgets it fails at SQL
    /// generation, before any statement runs.
    fn rename_table_sql(&self, from: &str, to: &str, if_exists: bool) -> AdapterResult<String> {
        let _ = (from, to, if_exists);
        Err(AdapterError::msg(format!(
            "the {} dialect cannot rename a table",
            self.name()
        )))
    }

    /// CREATE TABLE AS SELECT (full refresh).
    /// Databricks: `CREATE OR REPLACE TABLE {target} AS {select}`
    fn create_table_as(&self, target: &str, select_sql: &str) -> String;

    /// CREATE TABLE AS SELECT for a target that is expected not to exist.
    ///
    /// Unlike [`SqlDialect::create_table_as`], this deliberately does not
    /// replace an existing target. That makes bootstrap creation fail closed
    /// if an existence probe was stale or failed for another reason.
    fn create_table_as_new(&self, target: &str, select_sql: &str) -> String {
        format!("CREATE TABLE {target} AS\n{select_sql}")
    }

    /// `CREATE TABLE … AS` carrying a model's `[redshift]` table attributes
    /// (`DISTSTYLE` / `DISTKEY` / `SORTKEY`).
    ///
    /// `replace` selects the full-refresh form (replace an existing table,
    /// like [`SqlDialect::create_table_as`]) or the first-run form (fail if
    /// the table exists, like [`SqlDialect::create_table_as_new`]).
    ///
    /// The default refuses: only the Redshift dialect has these attributes,
    /// and silently dropping them would build a table with the wrong
    /// distribution. A model that sets `[redshift]` and targets another
    /// warehouse fails at SQL generation with this message.
    fn create_table_as_with_redshift_options(
        &self,
        _target: &str,
        _select_sql: &str,
        _options: &rocky_ir::RedshiftTableOptions,
        _replace: bool,
    ) -> AdapterResult<String> {
        Err(AdapterError::msg(format!(
            "the model sets `[redshift]` table options (dist_key / sort_key), which only the \
             redshift adapter applies; this model targets {}",
            self.name()
        )))
    }

    /// `CREATE TABLE … AS` carrying a model's `[clickhouse]` table attributes
    /// (`ENGINE` / `PARTITION BY` / `ORDER BY`).
    ///
    /// `replace` has the same meaning as on
    /// [`SqlDialect::create_table_as_with_redshift_options`].
    ///
    /// The default refuses: only the ClickHouse dialect has these
    /// attributes, and silently dropping them would build a table with the
    /// wrong sorting key. A model that sets `[clickhouse]` and targets
    /// another warehouse fails at SQL generation with this message.
    fn create_table_as_with_clickhouse_options(
        &self,
        _target: &str,
        _select_sql: &str,
        _options: &rocky_ir::ClickHouseTableOptions,
        _replace: bool,
    ) -> AdapterResult<String> {
        Err(AdapterError::msg(format!(
            "the model sets `[clickhouse]` table options (engine / order_by / partition_by), \
             which only the clickhouse adapter applies; this model targets {}",
            self.name()
        )))
    }

    /// INSERT INTO ... SELECT (incremental append).
    fn insert_into(&self, target: &str, select_sql: &str) -> String;

    /// UPDATE target and qualifier for a snapshot hard-delete correlation.
    /// Databricks accepts the alias live. BigQuery and Snowflake document
    /// UPDATE aliases, but this statement has not been run live on either.
    fn snapshot_update_target(&self, target: &str) -> (String, String) {
        (format!("{target} AS target"), "target".to_string())
    }

    /// A single statement that closes the current snapshot versions whose key
    /// is absent from `source` (the hard-delete step), for a warehouse that
    /// refuses the generic `UPDATE … WHERE NOT EXISTS (subquery)`.
    ///
    /// `target` is the formatted target table, `source` a table reference or
    /// parenthesised query, `keys` the key columns as quoted references
    /// (usable as `target.<key>` and `source.<key>`), `set` the `SET`
    /// assignments with unqualified column names, and `condition` a predicate
    /// over the current version, written with the qualifier
    /// [`SqlDialect::snapshot_update_target`] returns (`target` by default).
    ///
    /// The default is `None`: the generic `UPDATE` is used.
    fn snapshot_close_absent_sql(
        &self,
        _target: &str,
        _source: &str,
        _keys: &[String],
        _set: &str,
        _condition: &str,
    ) -> Option<String> {
        None
    }

    /// Quote a column returned by snapshot source schema discovery exactly.
    fn snapshot_column_identifier(&self, name: &str) -> String {
        match self.name() {
            "databricks" => format!("`{}`", name.replace('`', "``")),
            "bigquery" => format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`")),
            _ => format!("\"{}\"", name.replace('"', "\"\"")),
        }
    }

    /// Rocky's unquoted bootstrap metadata folds to upper case on Snowflake.
    fn snapshot_metadata_identifier(&self, name: &str) -> String {
        self.snapshot_column_identifier(name)
    }

    /// Resolve a configured key or change column to the discovered spelling.
    fn snapshot_source_reference(
        &self,
        configured: &str,
        source_columns: &[String],
    ) -> AdapterResult<String> {
        let exact = source_columns
            .iter()
            .find(|name| name.as_str() == configured);
        let column = if let Some(name) = exact {
            name
        } else {
            let mut matches = source_columns
                .iter()
                .filter(|name| name.eq_ignore_ascii_case(configured));
            let first = matches.next().ok_or_else(|| {
                AdapterError::msg(format!("snapshot source column '{configured}' not found"))
            })?;
            if matches.next().is_some() {
                return Err(AdapterError::msg(format!(
                    "snapshot source column '{configured}' is ambiguous"
                )));
            }
            first
        };
        Ok(self.snapshot_column_identifier(column))
    }

    /// The `WHEN NOT MATCHED` insert for a snapshot MERGE.
    ///
    /// Vendor forms: Databricks `INSERT (columns) VALUES (expressions)`
    /// https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into;
    /// Snowflake https://docs.snowflake.com/en/sql-reference/sql/merge;
    /// BigQuery https://cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax;
    /// Trino https://trino.io/docs/current/sql/merge.html;
    /// DuckDB https://duckdb.org/docs/stable/sql/statements/merge_into.html.
    fn snapshot_merge_insert(
        &self,
        source_columns: &[String],
        metadata: &[(&str, &str)],
    ) -> AdapterResult<String> {
        let (names, values) = self.snapshot_insert_columns(source_columns, metadata)?;
        Ok(format!(
            "INSERT ({}) VALUES ({})",
            names.join(", "),
            values.join(", ")
        ))
    }

    /// Column and expression lists shared by the MERGE and changed-version insert.
    fn snapshot_insert_columns(
        &self,
        source_columns: &[String],
        metadata: &[(&str, &str)],
    ) -> AdapterResult<(Vec<String>, Vec<String>)> {
        if source_columns.is_empty() {
            return Err(AdapterError::msg("snapshot source has no columns"));
        }
        let mut names = Vec::new();
        let mut values = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for name in source_columns {
            if name.is_empty() || name.chars().any(char::is_control) {
                return Err(AdapterError::msg(
                    "snapshot source contains an invalid column name",
                ));
            }
            let identity = if self.name() == "snowflake" {
                name.clone()
            } else {
                name.to_ascii_lowercase()
            };
            if !seen.insert(identity) {
                return Err(AdapterError::msg(format!(
                    "snapshot source contains duplicate column '{name}'"
                )));
            }
            if metadata
                .iter()
                .any(|(reserved, _)| name.eq_ignore_ascii_case(reserved))
            {
                return Err(AdapterError::msg(format!(
                    "snapshot source column '{name}' conflicts with a snapshot metadata column"
                )));
            }
            let quoted = self.snapshot_column_identifier(name);
            names.push(quoted.clone());
            values.push(format!("source.{quoted}"));
        }
        for (name, value) in metadata {
            names.push(self.snapshot_metadata_identifier(name));
            values.push((*value).to_owned());
        }
        Ok((names, values))
    }

    /// MERGE INTO (upsert by key).
    ///
    /// Keys are `&[Arc<str>]` so the ir-level `Vec<Arc<str>>` on
    /// `MaterializationStrategy::Merge::unique_key` threads through without
    /// per-call allocation (§P4.2). Dialect implementations dereference
    /// (`&**key`) to get a `&str` for validation / formatting.
    fn merge_into(
        &self,
        target: &str,
        source_sql: &str,
        keys: &[std::sync::Arc<str>],
        update_cols: &ColumnSelection,
    ) -> AdapterResult<String>;

    /// The spelling to give [`SqlDialect::merge_into`] for a column that the
    /// existing target stores in another case than `merge_into` would reach.
    ///
    /// `stored` is the target's column names as the warehouse reports them.
    /// `None` keeps `name` as it is; a dialect that overrides this then writes
    /// it in lower case. The returned string, the stored name in double quotes,
    /// is only meaningful to this dialect's `merge_into`. Two names can reach
    /// one column, so the caller checks for that. Default `None`: the warehouse
    /// matches the column names of a MERGE without regard to case, or the
    /// dialect writes them as given.
    fn stored_column_spelling(&self, _name: &str, _stored: &[&str]) -> Option<String> {
        None
    }

    /// Whether [`SqlDialect::stored_column_spelling`] can return a name, so the
    /// runner describes the target before it renders a MERGE.
    fn needs_stored_column_spelling(&self) -> bool {
        false
    }

    /// SELECT clause with optional metadata columns appended.
    /// Returns the SELECT portion only (no FROM/WHERE).
    fn select_clause(
        &self,
        columns: &ColumnSelection,
        metadata: &[MetadataColumn],
    ) -> AdapterResult<String>;

    /// WHERE clause for incremental watermark filtering.
    /// Returns the full WHERE clause including the keyword.
    ///
    /// The watermark value is supplied as a literal `DateTime<Utc>` read from
    /// the embedded state store at run time — the previous run's max source
    /// timestamp. The dialect formats it as a warehouse-native timestamp
    /// literal (`TIMESTAMP '...'` on most dialects, `'...'::TIMESTAMP_NTZ`
    /// on Snowflake). When `None` (first run or after `delete_watermark`),
    /// the WHERE clause uses the sentinel `1970-01-01` so the whole source
    /// is scanned.
    ///
    /// The predicate references source only (no correlated subquery against
    /// target). For `Incremental` and `Microbatch`, after a successful write
    /// the runner computes `SELECT MAX({ts}) FROM target` — the rows actually
    /// loaded — and persists that value; other strategies record the run time
    /// (`run.rs::resolve_new_watermark`). The next run reads it back and
    /// passes it here. Reading target rather than source means a row appended
    /// to source mid-run is never skipped; on the replication path the ts
    /// column passes through unchanged, so target MAX is in source's value
    /// space.
    fn watermark_where(
        &self,
        timestamp_col: &str,
        last_watermark: Option<&DateTime<Utc>>,
    ) -> AdapterResult<String>;

    /// Predicate that holds back the newest source timestamp (#2376).
    ///
    /// Incremental replication copies `ts > watermark`, and the next
    /// watermark is `MAX(ts)` over the target. A row that lands in the source
    /// later with a timestamp EQUAL to that maximum would fail the strict `>`
    /// forever. So the runner reads `MAX(ts)` over the source once, before the
    /// copy, and copies only the rows strictly below it. The newest batch
    /// waits one run, until a newer timestamp arrives.
    ///
    /// Returns the bare predicate with no `WHERE` keyword: `ts < <held_max>`
    /// for [`NullTimestamps::Exclude`], `(ts < <held_max> OR ts IS NULL)`
    /// for [`NullTimestamps::Keep`]. Callers combine it with
    /// [`Self::watermark_where`] (`AND`) or negate it (`NOT (...)`).
    ///
    /// The column reference and the literal must use the same quoting and
    /// cast as [`Self::watermark_where`], so the two bounds compare the same
    /// way. A dialect whose literal is coarser than the column must round the
    /// literal DOWN here: a literal above the true maximum would let the
    /// newest row through the `<`.
    fn watermark_hold_back(
        &self,
        timestamp_col: &str,
        held_max: &DateTime<Utc>,
        nulls: NullTimestamps,
    ) -> AdapterResult<String>;

    /// SQL to describe a table's schema (column names and types).
    fn describe_table_sql(&self, table_ref: &str) -> String;

    /// DROP TABLE IF EXISTS.
    fn drop_table_sql(&self, table_ref: &str) -> String;

    /// `CREATE OR REPLACE VIEW <target> AS <select>`.
    ///
    /// SQL views are supported on every Rocky-targeted warehouse — the
    /// default impl emits the ANSI-portable form. Override only if the
    /// warehouse uses different syntax (e.g. Trino's connector-gated
    /// `CREATE OR REPLACE VIEW` semantics).
    fn view_ddl(&self, target: &str, select_sql: &str) -> AdapterResult<String> {
        Ok(format!("CREATE OR REPLACE VIEW {target} AS\n{select_sql}"))
    }

    /// The query that lists the governance attached to an existing view:
    /// its table tags, column tags, row filters and column masks (#2234).
    ///
    /// Rocky runs this query before every `CREATE OR REPLACE VIEW` over a
    /// view that may exist, and refuses the replace when the view carries
    /// governance that Rocky does not declare. See
    /// [`crate::view_governance::check_view_replace`] for the row shape the
    /// query must return.
    ///
    /// Default: `None`. The warehouse does not drop governance on a view
    /// replace, or Rocky does not check it there yet. Only Databricks
    /// overrides this today: on Unity Catalog, `CREATE OR REPLACE VIEW`
    /// drops the view's governed tags and the policies attached to it.
    fn view_governance_probe_sql(&self, _view: &TableRef) -> Option<AdapterResult<String>> {
        None
    }

    /// `CREATE OR REPLACE MATERIALIZED VIEW <target> AS <select>`.
    ///
    /// Materialized views are warehouse-managed: the warehouse decides
    /// when to refresh based on its own scheduler. Default returns an
    /// error — DuckDB and Trino have no MV equivalent today. Databricks,
    /// Snowflake, and BigQuery override to emit the warehouse-native form.
    fn materialized_view_ddl(&self, _target: &str, _select_sql: &str) -> AdapterResult<String> {
        Err(AdapterError::msg(
            "MATERIALIZED VIEW strategy is not supported by this warehouse",
        ))
    }

    /// `CREATE OR REPLACE DYNAMIC TABLE <target> TARGET_LAG = '<lag>' WAREHOUSE = <wh> AS <select>`.
    ///
    /// Dynamic tables are a Snowflake-specific construct: the warehouse
    /// refreshes the target on a declared lag against its upstream. Default
    /// returns an error; only the Snowflake adapter overrides.
    ///
    /// `target_lag` is a Snowflake lag specifier (e.g. `"1 minute"`,
    /// `"1 hour"`, `"downstream"`); `warehouse` is the compute warehouse
    /// that owns refresh execution. Both are validated by the implementation.
    fn dynamic_table_ddl(
        &self,
        _target: &str,
        _select_sql: &str,
        _target_lag: &str,
        _warehouse: &str,
    ) -> AdapterResult<String> {
        Err(AdapterError::msg(
            "DYNAMIC TABLE strategy is not supported by this warehouse \
             (Snowflake-only)",
        ))
    }

    /// CREATE CATALOG IF NOT EXISTS. Returns None if the warehouse
    /// doesn't support catalogs (e.g., DuckDB, Postgres).
    fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>>;

    /// CREATE SCHEMA IF NOT EXISTS.
    fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>>;

    /// TABLESAMPLE clause for null rate checks.
    /// Returns None if the warehouse doesn't support sampling.
    /// Databricks: `TABLESAMPLE (10 PERCENT)`
    /// DuckDB: `USING SAMPLE 10 PERCENT (bernoulli)`
    fn tablesample_clause(&self, percent: u32) -> Option<String>;

    /// Generate one or more SQL statements that atomically replace the rows
    /// in `target` matching `partition_filter` with the result of `select_sql`.
    ///
    /// Used by the `time_interval` materialization strategy. The returned
    /// statements are executed in order by the runtime; the implementation is
    /// responsible for atomicity (e.g., wrapping DELETE + INSERT in a
    /// transaction). Returns `Vec<String>` rather than `String` because some
    /// warehouse REST APIs (notably Snowflake) execute one statement per
    /// call — keeping the decomposition explicit lets the runtime handle
    /// each statement and roll back on partial failure.
    ///
    /// Per-warehouse expectations:
    /// - **Databricks (Delta):** single `INSERT INTO ... REPLACE WHERE ...`.
    /// - **Snowflake:** four-statement `BEGIN; DELETE; INSERT; COMMIT;`.
    /// - **DuckDB:** same shape as Snowflake.
    ///
    /// `partition_filter` is built by Rocky from a validated `time_column`
    /// and quoted timestamp literals — never user-supplied free text. Even so,
    /// implementations should not concatenate `partition_filter` with any
    /// other untrusted strings.
    fn insert_overwrite_partition(
        &self,
        target: &str,
        partition_filter: &str,
        select_sql: &str,
    ) -> AdapterResult<Vec<String>>;

    /// The statements a `delete_insert` model executes, from its DELETE and
    /// INSERT.
    ///
    /// Default: the two as separate statements, run in order. The adapter
    /// can group them via [`WarehouseAdapter::execute_delete_insert`].
    /// A dialect whose connector runs
    /// a `;`-joined string as one transaction (PostgreSQL / Redshift) joins
    /// them, so a failed INSERT leaves the deleted rows in place.
    fn delete_insert_statements(&self, delete_sql: String, insert_sql: String) -> Vec<String> {
        vec![delete_sql, insert_sql]
    }

    /// Render a complete replacement for a `delete_insert` model.
    /// The caller has validated the partition column identifiers.
    fn delete_insert_sql(
        &self,
        target: &str,
        partition_cols: &[std::sync::Arc<str>],
        source_sql: &str,
    ) -> Vec<String> {
        self.delete_insert_statements(
            self.delete_partitions_sql(target, partition_cols, source_sql),
            self.insert_into(target, source_sql),
        )
    }

    /// `Some(reason)` when this dialect cannot run the generic SCD2 snapshot
    /// SQL (`CREATE TABLE IF NOT EXISTS … AS`, `MERGE INTO … AS target`
    /// with a conditional `WHEN MATCHED AND …`). Snapshot generation refuses
    /// with the reason instead of emitting SQL the warehouse rejects.
    /// Default `None`: every dialect that predates the hook runs it.
    fn snapshot_unsupported_reason(&self) -> Option<&'static str> {
        None
    }

    /// `Some(reason)` when this dialect has no upsert to render
    /// [`SqlDialect::merge_into`] with: a `merge` model, and an `incremental`
    /// model with a `unique_key`, cannot run on it. `rocky compile` reports
    /// the reason (E053) when every configured warehouse refuses, and
    /// `merge_into` refuses with it at SQL generation. Default `None`: every
    /// dialect that predates the hook renders a MERGE.
    fn merge_unsupported_reason(&self) -> Option<&'static str> {
        None
    }

    /// DELETE FROM ... WHERE ... for delete+insert strategy.
    /// Default implementation uses ANSI SQL.
    fn delete_where(&self, target: &str, where_clause: &str) -> String {
        format!("DELETE FROM {target} WHERE {where_clause}")
    }

    /// The `DELETE` a `delete_insert` model runs before its INSERT: remove
    /// every target row whose `partition_cols` values appear in `source_sql`.
    ///
    /// Default: `DELETE FROM t WHERE (a, b) IN (SELECT DISTINCT a, b FROM
    /// (<source>) AS _rocky_incoming)`. SQL Server overrides — T-SQL has no
    /// row-value `IN` and no CTE inside a derived table — with a correlated
    /// `EXISTS`, which matches the same rows (a NULL partition value matches
    /// nothing under either form).
    ///
    /// `partition_cols` are validated identifiers.
    fn delete_partitions_sql(
        &self,
        target: &str,
        partition_cols: &[std::sync::Arc<str>],
        source_sql: &str,
    ) -> String {
        let cols = partition_cols
            .iter()
            .map(|c| self.bare_column_identifier(c))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "DELETE FROM {target} WHERE ({cols}) IN (\
             SELECT DISTINCT {cols} FROM ({source_sql}) AS _rocky_incoming\
             )"
        )
    }

    /// `INSERT INTO target (columns) SELECT columns FROM (<select>) AS …` —
    /// an append that names its columns, for an incremental model whose
    /// output column order differs from the target's.
    ///
    /// `columns` arrive already rendered: quoted with
    /// [`Self::bare_column_identifier`], or metadata columns rendered by
    /// [`Self::metadata_column_ref`]. SQL Server overrides to lift the
    /// model's CTEs out of the derived table.
    fn insert_into_columns(&self, target: &str, columns: &[String], select_sql: &str) -> String {
        let list = columns.join(", ");
        format!(
            "INSERT INTO {target} ({list})\nSELECT {list} FROM (\n{select_sql}\n) AS _rocky_incoming"
        )
    }

    /// A column name exactly as a catalog or a result set reported it, ready
    /// for a statement that must reach (or create) that very column:
    /// `ADD COLUMN`, and the column list of a named INSERT. `name` is a
    /// validated identifier.
    ///
    /// Default: [`Self::bare_column_identifier`], which keeps a name on a
    /// warehouse that matches columns without regard to case. PostgreSQL and
    /// Redshift override: they fold a bare name to lower case, so they quote
    /// it as written (#3276).
    fn stored_column_identifier(&self, name: &str) -> String {
        self.bare_column_identifier(name)
    }

    /// How a metadata column is named: [`Self::select_clause`] writes this as
    /// its alias, and a reference spells it the same way. A replication INSERT that
    /// names its columns (#2468) must reach the column the copy created.
    ///
    /// Default: [`Self::bare_column_identifier`]. Snowflake overrides: it
    /// keeps the alias as written, so the column stays lower case.
    fn metadata_column_ref(&self, name: &str) -> String {
        self.bare_column_identifier(name)
    }

    /// `ALTER TABLE … ADD COLUMN <column> <type>` for schema drift and an
    /// incremental model's new columns.
    ///
    /// Default: the ANSI `ADD COLUMN` form. SQL Server overrides — T-SQL
    /// spells it `ALTER TABLE t ADD <column> <type>` and refuses the
    /// `COLUMN` keyword. Callers validate `column` and `data_type` first.
    fn add_column_sql(&self, table_ref: &str, column: &str, data_type: &str) -> String {
        let column = self.bare_column_identifier(column);
        format!("ALTER TABLE {table_ref} ADD COLUMN {column} {data_type}")
    }

    /// The maximum of `column` over the rows read, `NULL` when there are
    /// none. Used by every `MAX(<timestamp>)` read Rocky interprets as "no
    /// rows yet" when NULL: freshness, the incremental watermark, the
    /// replication watermark. `column` is validated by the caller.
    ///
    /// Default: `MAX(<column>)`, which is NULL over no rows in standard SQL.
    /// ClickHouse overrides: its `max` over no rows returns the type's
    /// default (`1970-01-01 00:00:00` for a `DateTime`), not NULL.
    fn max_aggregate(&self, column: &str) -> String {
        format!("MAX({})", self.bare_column_identifier(column))
    }

    /// `expr` minus `amount` `unit`s, where `unit` is a singular upper-case
    /// keyword (`SECOND`, `MINUTE`, `HOUR`, `DAY`). Used for an incremental
    /// model's `lookback` against `MAX(<watermark>)`.
    ///
    /// Default: `<expr> - <interval_literal>`. SQL Server has no interval
    /// type and overrides with `DATEADD(<unit>, -<amount>, <expr>)`.
    fn subtract_interval_expr(&self, expr: &str, amount: u32, unit: &str) -> String {
        format!("{expr} - {}", self.interval_literal(amount, unit))
    }

    /// A predicate that is always true, for an `@incremental_filter` on a
    /// run that loads every row.
    ///
    /// Default: `TRUE`. SQL Server has no boolean literal and overrides with
    /// `(1 = 1)`.
    fn true_predicate(&self) -> &'static str {
        "TRUE"
    }

    /// `SELECT <select_list> <rest>`, returning at most `limit` rows. `rest`
    /// starts at `FROM` and may carry `WHERE` / `GROUP BY` / `ORDER BY`.
    ///
    /// Default: a trailing `LIMIT <n>`. SQL Server overrides with `SELECT
    /// TOP (<n>)` — T-SQL has no `LIMIT`.
    fn select_limited(&self, select_list: &str, rest: &str, limit: u64) -> String {
        format!("SELECT {select_list} {rest} LIMIT {limit}")
    }

    /// `SELECT <select_list> FROM (<inner>) AS <alias>`, returning at most
    /// `limit` rows. `inner` is a whole query, possibly starting with `WITH`.
    ///
    /// Default: `SELECT … FROM (<inner>) AS <alias> LIMIT <n>`. SQL Server
    /// overrides to use `TOP` and to lift `inner`'s CTEs, which T-SQL refuses
    /// inside a derived table.
    fn wrap_select_limited(
        &self,
        inner: &str,
        alias: &str,
        select_list: &str,
        limit: u64,
    ) -> String {
        format!("SELECT {select_list} FROM ({inner}) AS {alias} LIMIT {limit}")
    }

    /// SQL query that returns one row per user table in a catalog/schema,
    /// with `table_name` as the first column.
    ///
    /// Used by the quality pipeline when a `[[tables]]` entry omits
    /// `table` — every table in the schema is then checked.
    ///
    /// Default implementation uses the ANSI catalog-prefixed
    /// `information_schema` form (`{catalog}.information_schema.tables`
    /// filtered by `table_schema`), which works for Databricks Unity
    /// Catalog, Snowflake, and BigQuery. Warehouses without a
    /// catalog-prefixed information schema (e.g. DuckDB) must override.
    ///
    /// `catalog` and `schema` are validated as SQL identifiers before
    /// interpolation; callers should pass the already-validated values.
    fn list_tables_sql(&self, catalog: &str, schema: &str) -> AdapterResult<String> {
        rocky_sql::validation::validate_identifier(catalog).map_err(AdapterError::new)?;
        rocky_sql::validation::validate_identifier(schema).map_err(AdapterError::new)?;
        Ok(format!(
            "SELECT table_name FROM {catalog}.information_schema.tables \
             WHERE table_schema = '{schema}'"
        ))
    }

    /// Build a dialect-specific boolean SQL predicate that matches when
    /// `column` matches `pattern` (`REGEXP` / `RLIKE` / `REGEXP_LIKE` /
    /// `REGEXP_CONTAINS`, depending on the warehouse).
    ///
    /// Used by `TestType::RegexMatch`. The default impl returns an
    /// error — adapters that support regex must override.
    /// `column` is already validated as a SQL identifier; `pattern` is
    /// already validated against the strict allowlist
    /// ([`crate::tests::validate_regex_pattern`]).
    fn regex_match_predicate(&self, _column: &str, _pattern: &str) -> AdapterResult<String> {
        Err(AdapterError::msg(
            "regex_match not supported by this dialect",
        ))
    }

    /// Build a dialect-specific SQL expression equivalent to
    /// `CURRENT_DATE - N days`. Used by `TestType::OlderThanNDays`.
    /// The default impl uses the ANSI
    /// `CURRENT_DATE - INTERVAL 'N' DAY` form, which works for
    /// Databricks, Snowflake, and DuckDB. BigQuery overrides because
    /// it requires `DATE_SUB(CURRENT_DATE(), INTERVAL N DAY)`.
    fn date_minus_days_expr(&self, days: u32) -> AdapterResult<String> {
        Ok(format!("CURRENT_DATE - INTERVAL '{days}' DAY"))
    }

    /// A timestamp literal for a `time_interval` window bound: the partition
    /// filter (`<time_column> >= <start> AND … < <end>`) and the
    /// `@start_date` / `@end_date` placeholders. `ts` is whole seconds, UTC.
    ///
    /// Default: `'YYYY-MM-DD HH:MM:SS'`. SQL Server overrides: under
    /// `SET DATEFORMAT dmy` (or a language that implies it) that string
    /// compared with a `DATETIME` column reads as year-day-month.
    fn timestamp_literal(&self, ts: &DateTime<Utc>) -> String {
        format!("'{}'", ts.format("%Y-%m-%d %H:%M:%S"))
    }

    /// A SQL interval literal of `amount` units, where `unit` is a singular
    /// upper-case keyword (`SECOND`, `MINUTE`, `HOUR`, `DAY`). Used for an
    /// incremental model's `lookback`, subtracted from `MAX(<watermark>)`.
    ///
    /// Default: the ANSI `INTERVAL '<n>' <UNIT>` form, which DuckDB,
    /// Databricks and Trino accept. BigQuery overrides with the unquoted
    /// `INTERVAL <n> <UNIT>`, Snowflake with the single-string
    /// `INTERVAL '<n> <UNIT>'`.
    fn interval_literal(&self, amount: u32, unit: &str) -> String {
        format!("INTERVAL '{amount}' {unit}")
    }

    /// SQL expression returning the current timestamp. Used by
    /// `TestType::NotInFuture`.
    ///
    /// Default: `CURRENT_TIMESTAMP` (ANSI keyword, no parens). Works for
    /// Databricks, Snowflake, DuckDB. BigQuery overrides to
    /// `CURRENT_TIMESTAMP()` because it requires the function form.
    fn current_timestamp_expr(&self) -> &'static str {
        "CURRENT_TIMESTAMP"
    }

    /// The dialect's variable-length string type name, for an explicit
    /// `CAST(... AS <type>)`. Used by the data-grounding tools to coerce a
    /// column to text for min/max display and value listing, by surrogate
    /// keys, and to type `snapshot_id` in the snapshot bootstrap DDL.
    ///
    /// Default: `"VARCHAR"` — accepted by DuckDB, Snowflake and Trino.
    /// Dialects that need another spelling override it, for example
    /// BigQuery (`"STRING"`), where `VARCHAR` is not a type.
    fn string_type_name(&self) -> &'static str {
        "VARCHAR"
    }

    /// Build a deterministic surrogate-key SQL expression over `columns`,
    /// modeled on dbt-utils' `generate_surrogate_key`: each input is coerced to
    /// text and NULL-coalesced to a fixed sentinel, the inputs are joined with a
    /// `-` separator, and the concatenation is MD5-hashed.
    ///
    /// The default form — `md5(cast(coalesce(cast(c as <str>), '<sentinel>') ||
    /// '-' || … as <str>))` — matches dbt's default adapter (Databricks,
    /// Snowflake, DuckDB concatenate with `||`). BigQuery overrides
    /// this to wrap the hash in `to_hex(...)` and concatenate with `concat(...)`.
    /// Trino overrides it because its `md5` takes `varbinary`:
    /// `lower(to_hex(md5(to_utf8(...))))`.
    /// Byte-exact parity with a specific dbt project's output is validated by
    /// the SQL parity harness, which is the source of truth for case/spacing.
    ///
    /// Column references are interpolated as given; the caller is responsible
    /// for validating them.
    fn surrogate_key_expr(&self, columns: &[&str]) -> String {
        let str_type = self.string_type_name();
        let fields: Vec<String> = columns
            .iter()
            .map(|c| format!("coalesce(cast({c} as {str_type}), '_dbt_utils_surrogate_key_null_')"))
            .collect();
        let concatenated = if fields.is_empty() {
            "''".to_string()
        } else {
            fields.join(" || '-' || ")
        };
        format!("md5(cast({concatenated} as {str_type}))")
    }

    /// Build a validated, dialect-correct table reference for the
    /// data-grounding tools from an already-split list of name segments.
    ///
    /// `parts` is 2 (`schema.table`) or 3 (`catalog.schema.table`)
    /// segments. The result is interpolated directly into
    /// `SELECT * FROM <ref> ...`, so it must be both injection-safe
    /// (every segment validated) and syntactically correct for the
    /// dialect.
    ///
    /// Default: validate each segment with the strict SQL-identifier rule
    /// and join with dots, unquoted. This matches the behavior the
    /// grounding path has always had on DuckDB, Snowflake, and Databricks
    /// — unquoted, so Snowflake folds the segments to its default
    /// uppercase casing rather than locking in a case-sensitive quoted
    /// name. BigQuery overrides this because its project (catalog) segment
    /// allows hyphens (which the strict rule rejects) and a hyphenated ref
    /// parses as subtraction unless backtick-quoted.
    ///
    /// # Errors
    ///
    /// Returns an error if `parts` is not 2 or 3 segments, or if any
    /// segment fails identifier validation.
    fn ground_table_ref(&self, parts: &[&str]) -> AdapterResult<String> {
        if !(2..=3).contains(&parts.len()) {
            return Err(AdapterError::msg(
                "table reference must be `schema.table` or `catalog.schema.table`",
            ));
        }
        for part in parts {
            rocky_sql::validation::validate_identifier(part).map_err(AdapterError::new)?;
        }
        Ok(parts.join("."))
    }

    /// Build a NULL-safe inequality predicate: `lhs` differs from `rhs`,
    /// treating two NULLs as equal and a single NULL as a real difference.
    /// Used by SCD2 change detection on the watermark / check columns —
    /// bare SQL `!=` returns NULL when either side is NULL, which silently
    /// drops rows that transition NULL ↔ value.
    ///
    /// Default: `<lhs> IS DISTINCT FROM <rhs>` — supported by Snowflake,
    /// Databricks (Spark SQL), DuckDB, Trino, and BigQuery. Dialects
    /// without `IS DISTINCT FROM` must override (e.g. MySQL would emit
    /// `NOT (<lhs> <=> <rhs>)`).
    ///
    /// Callers are responsible for SQL-validating any identifiers they
    /// interpolate into `lhs` / `rhs` — this method does no validation of
    /// its arguments and treats them as already-trusted SQL fragments
    /// (table-qualified column references in the SCD2 callers).
    fn null_safe_neq(&self, lhs: &str, rhs: &str) -> String {
        format!("{lhs} IS DISTINCT FROM {rhs}")
    }

    /// Quote a column / table identifier for safe interpolation into
    /// generated SQL. The caller has already validated `name` against
    /// the SQL-identifier allowlist; this method picks the dialect's
    /// quoting style.
    ///
    /// Default: `"name"` (DuckDB / Snowflake / Databricks accept double
    /// quotes for identifiers). BigQuery overrides to backticks because
    /// double-quoted strings in BigQuery are STRING literals, not
    /// identifiers — using the default on BQ produces SQL that
    /// type-checks the column name against the literal text rather than
    /// the column itself.
    ///
    /// Used by checksum-bisection's per-row fetch and the default
    /// `checksum_chunks` impl, where dialect-correct quoting is
    /// load-bearing for a query that interpolates the column name into
    /// numeric comparisons.
    fn quote_identifier(&self, name: &str) -> String {
        format!("\"{name}\"")
    }

    /// The quoted form [`SqlDialect::merge_into`] writes for a configured
    /// column name. `name` is a validated plain identifier.
    ///
    /// The default is [`SqlDialect::quote_identifier`], which keeps the name
    /// as written. A dialect that folds bare names, and whose MERGE quotes the
    /// folded form, overrides this.
    fn merge_column_identifier(&self, name: &str) -> String {
        self.quote_identifier(name)
    }

    /// A quoted form of `name` that resolves as the bare name would, so a
    /// reserved word (`order`) stays usable. `name` is a validated plain
    /// identifier.
    ///
    /// Snowflake overrides this: it folds a bare name to upper case, though
    /// its MERGE quotes the name as written.
    fn bare_column_identifier(&self, name: &str) -> String {
        self.merge_column_identifier(name)
    }

    /// Whether this warehouse's `clone_table_for_branch` writes to
    /// `{source.catalog}.{branch_schema}.{table}`.
    ///
    /// `true` for Databricks, Snowflake, BigQuery and Spark. The default is
    /// `false`: the portable clone writes `{branch_schema}.{table}` and
    /// ignores the catalog (DuckDB, Postgres, Trino, ClickHouse, SQL Server
    /// and others). `rocky preview create` uses this to create the branch
    /// schema where the clone writes.
    fn branch_clone_uses_catalog(&self) -> bool {
        false
    }

    /// A select-list `*` that leaves out the named columns, or `None` when
    /// the warehouse has no form for it.
    ///
    /// DuckDB and Snowflake spell it `* EXCLUDE (a, b)`. Databricks and
    /// BigQuery spell it `* EXCEPT (a, b)`. Trino has neither, so the default
    /// is `None`, and a caller that needs one refuses instead of guessing.
    ///
    /// The names are emitted as given. Callers pass them as
    /// [`SqlDialect::bare_column_identifier`] renders them, which resolves as
    /// the bare name would.
    ///
    /// Quarantine `split` mode uses it to keep its label columns out of the
    /// valid table (#1937).
    fn star_excluding(&self, columns: &[&str]) -> Option<String> {
        let _ = columns;
        None
    }

    /// Does this warehouse read backslash escape sequences inside a QUOTED
    /// identifier?
    ///
    /// `false` for every dialect but BigQuery. DuckDB, Snowflake, Databricks
    /// and Trino treat a backslash as an ordinary character there and escape
    /// the delimiter by doubling it, so `raw\` is an ordinary schema name.
    /// BigQuery's quoted identifiers take string-literal escapes, so a name
    /// ending in a backslash consumes the closing backtick (#1939).
    ///
    /// Callers that build an identifier from a name they did not validate
    /// need this to know whether a backslash ends the identifier early.
    fn identifier_takes_backslash_escapes(&self) -> bool {
        false
    }

    /// How this warehouse's lexer reads a single-quoted string literal.
    ///
    /// The literal twin of [`SqlDialect::quote_identifier`]. Feed the answer
    /// to [`rocky_sql::literal::encode_string_literal`] — or call
    /// [`crate::sql_gen::string_literal`], which does it for you — instead of
    /// splicing a value into `'…'` by hand.
    ///
    /// **There is deliberately no default.** A default would let a new
    /// adapter inherit one dialect's lexer rule silently, and a silently
    /// wrong lexer rule is exactly the defect this method exists to remove:
    /// it corrupts values on some dialects and lets a quote close the literal
    /// on others. An implementor states a one-word fact about its own lexer.
    ///
    /// That is a claim about the trait, so it is guarded like one. Every
    /// implementation in the tree supplies the method, so *adding* a default
    /// would leave the whole suite green. The guard is a `trybuild` case:
    /// `rocky-core-compiletest/tests/compile_fail/missing_literal_escape.rs`
    /// implements every other required method and omits this one, and is
    /// pinned to fail with `E0046`.
    fn literal_escape(&self) -> LiteralEscape;

    /// SQL expression that computes a single-row hash over `columns`,
    /// returning an integer wide enough to feed `BIT_XOR(...)` for
    /// chunk-checksum aggregation in
    /// [`WarehouseAdapter::checksum_chunks`].
    ///
    /// **No portable default exists** — the per-warehouse native hash
    /// functions all return integer types but the SQL surface differs
    /// (DuckDB `hash(...)`, Databricks `xxhash64(concat_ws(...))`,
    /// Snowflake `HASH(...)`, BigQuery
    /// `FARM_FINGERPRINT(TO_JSON_STRING(STRUCT(...)))`). The default impl
    /// returns an error so adapters that haven't overridden surface a
    /// helpful message at `--algorithm=bisection` time rather than
    /// emitting broken SQL.
    ///
    /// `columns` arrive unquoted (the checksum builders pass the primary
    /// key first); the dialect validates and quotes them and must produce a SQL
    /// fragment safe to embed under `BIT_XOR(...)` and `GROUP BY
    /// chunk_id`.
    fn row_hash_expr(&self, _columns: &[String]) -> AdapterResult<String> {
        Err(AdapterError::msg(
            "row_hash_expr not supported by this dialect; required for \
             the checksum-bisection diff",
        ))
    }

    /// Returns `true` when changing a column's data type from
    /// `target_type` to `source_type` is safe enough to handle via
    /// `ALTER TABLE` instead of dropping and recreating the table.
    ///
    /// "Safe" means existing target values can be losslessly
    /// reinterpreted under the new type — typically a strict widening
    /// (`INT → BIGINT`) or a representation change with no value loss
    /// (`INT → STRING`). Each dialect's allowlist reflects its own
    /// type system; the default impl encodes Databricks/Spark
    /// conventions plus DECIMAL precision and VARCHAR length widening.
    /// Adapters with different type names (BigQuery `INT64` /
    /// `NUMERIC` / `FLOAT64` / `BIGNUMERIC`) override.
    fn is_safe_type_widening(&self, source_type: &str, target_type: &str) -> bool {
        crate::drift::default_is_safe_type_widening(source_type, target_type)
    }

    /// Whether a source column of type `source_type` and a column of this
    /// warehouse reported as `target_type` are the same type, so drift
    /// detection sees no change. The default compares the strings, ignoring
    /// case. A warehouse whose `DESCRIBE` reports several names as one type
    /// (Snowflake: every float is 64-bit) overrides, so a source that spells
    /// the type another way does not drift on every run.
    fn types_equivalent(&self, source_type: &str, target_type: &str) -> bool {
        source_type.eq_ignore_ascii_case(target_type)
    }

    /// SQL to change a column's data type as part of drift evolution.
    ///
    /// Default emits the ANSI `ALTER TABLE x ALTER COLUMN y TYPE z`
    /// form (works for Databricks / Snowflake / DuckDB). BigQuery
    /// overrides — it requires `ALTER COLUMN y SET DATA TYPE z`.
    ///
    /// `column` is validated as a SQL identifier and `new_type` against
    /// the strict type allowlist
    /// ([`crate::sql_gen::validate_sql_type`]) before interpolation.
    /// `table_ref` should already be a fully formatted dialect-specific
    /// reference — the caller obtains it via `format_table_ref`.
    fn alter_column_type_sql(
        &self,
        table_ref: &str,
        column: &str,
        new_type: &str,
    ) -> AdapterResult<String> {
        rocky_sql::validation::validate_identifier(column).map_err(AdapterError::new)?;
        crate::sql_gen::validate_sql_type(new_type).map_err(AdapterError::new)?;
        let column = self.bare_column_identifier(column);
        Ok(format!(
            "ALTER TABLE {table_ref} ALTER COLUMN {column} TYPE {new_type}"
        ))
    }

    /// Optional statement to run **once** immediately before the per-column
    /// `alter_column_type_sql` widenings, e.g. to enable a table feature the
    /// `ALTER` depends on.
    ///
    /// Returns `None` when no prelude is needed — the default for every
    /// dialect except Databricks, which enables the Delta
    /// `delta.enableTypeWidening` table feature here so the subsequent
    /// `ALTER COLUMN … TYPE …` is accepted on both freshly-created and
    /// pre-existing tables. Emitted by
    /// [`crate::drift::generate_alter_column_sql`] as the first statement of
    /// the returned batch, so it runs before any column is altered.
    ///
    /// `table_ref` is already a fully formatted dialect-specific reference —
    /// the caller obtains it via `format_table_ref`.
    fn pre_alter_column_type_sql(&self, _table_ref: &str) -> Option<AdapterResult<String>> {
        None
    }
}

// ---------------------------------------------------------------------------
// Governance
// ---------------------------------------------------------------------------

/// Target for a tag operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TagTarget {
    Catalog(String),
    Schema {
        catalog: String,
        schema: String,
    },
    Table {
        catalog: String,
        schema: String,
        table: String,
    },
    /// A SQL view (no physical storage). Tagged via `ALTER VIEW ... SET TAGS`
    /// rather than `ALTER TABLE`. Emitted for view-format transformation
    /// models so their `[governance.tags]` land on the right securable.
    View {
        catalog: String,
        schema: String,
        view: String,
    },
}

/// A concrete masking policy resolved for a specific environment.
///
/// The pipeline config supplies a default `[mask]` block keyed by
/// classification tag; each `[mask.<env>]` block overrides individual
/// strategies. At apply time Rocky resolves classifications → strategies
/// for the active environment and passes the result to the adapter as a
/// `MaskingPolicy`.
///
/// `column_strategies` maps **column name → strategy** (not tag → strategy);
/// the translation from classification tag to strategy happens above the
/// adapter layer so the adapter only needs to know what to apply to each
/// column.
#[derive(Debug, Clone, Default)]
pub struct MaskingPolicy {
    /// Column name → resolved [`MaskStrategy`] for that column.
    pub column_strategies: BTreeMap<String, MaskStrategy>,
}

impl MaskingPolicy {
    /// Returns `true` when no columns need masking (either no classifications
    /// matched or every resolved strategy is [`MaskStrategy::None`]).
    pub fn is_empty(&self) -> bool {
        self.column_strategies.is_empty()
            || self
                .column_strategies
                .values()
                .all(|s| *s == MaskStrategy::None)
    }
}

/// Optional governance capabilities for warehouses that support
/// catalog/schema lifecycle, tagging, and permission management.
///
/// Not all warehouses support governance — this trait is queried
/// via `Option<&dyn GovernanceAdapter>` at runtime.
#[async_trait]
pub trait GovernanceAdapter: Send + Sync {
    /// Apply tags to a catalog, schema, or table.
    async fn set_tags(
        &self,
        target: &TagTarget,
        tags: &BTreeMap<String, String>,
    ) -> AdapterResult<()>;

    /// Query current grants on a catalog or schema.
    async fn get_grants(&self, target: &GrantTarget) -> AdapterResult<Vec<Grant>>;

    /// Apply GRANT statements.
    async fn apply_grants(&self, grants: &[Grant]) -> AdapterResult<()>;

    /// Apply REVOKE statements.
    async fn revoke_grants(&self, grants: &[Grant]) -> AdapterResult<()>;

    /// Bind a catalog to a specific workspace (for workspace isolation).
    /// `binding_type` is the Databricks API string, e.g. `"BINDING_TYPE_READ_WRITE"`.
    /// Not all warehouses support this; default returns Ok.
    async fn bind_workspace(
        &self,
        catalog: &str,
        workspace_id: u64,
        binding_type: &str,
    ) -> AdapterResult<()>;

    /// Set catalog isolation mode.
    /// Not all warehouses support this; default returns Ok.
    async fn set_isolation(&self, catalog: &str, enabled: bool) -> AdapterResult<()>;

    /// List current workspace bindings for a catalog.
    ///
    /// Returns the tuples `(workspace_id, binding_type)` currently applied
    /// to the catalog. Used by reconciliation to diff desired-vs-current
    /// bindings alongside grants.
    ///
    /// # Errors
    ///
    /// The trait default returns an `AdapterError` so adapters that don't
    /// support workspace bindings must explicitly override and declare their
    /// semantics (either "silently Ok with `vec![]`" or "surface the gap").
    /// `NoopGovernanceAdapter`, `SnowflakeGovernanceAdapter`, and
    /// `BigQueryGovernanceAdapter` override to return `Ok(vec![])`; the
    /// Databricks adapter implements the Unity Catalog workspace-bindings API.
    async fn list_workspace_bindings(&self, _catalog: &str) -> AdapterResult<Vec<(u64, String)>> {
        Err(AdapterError::msg(
            "list_workspace_bindings not supported by this adapter",
        ))
    }

    /// Remove a workspace binding from a catalog.
    ///
    /// Used by reconciliation to drop bindings that exist on the catalog
    /// but aren't in the desired state.
    ///
    /// # Errors
    ///
    /// The trait default returns an `AdapterError`; adapters that don't
    /// support workspace bindings override to return `Ok(())` (silent
    /// success, matching `bind_workspace`/`set_isolation` semantics).
    async fn remove_workspace_binding(
        &self,
        _catalog: &str,
        _workspace_id: u64,
    ) -> AdapterResult<()> {
        Err(AdapterError::msg(
            "remove_workspace_binding not supported by this adapter",
        ))
    }

    /// Apply classification tags to individual columns of a table.
    ///
    /// `column_tags` maps **column name → (tag-key → tag-value)**. The outer
    /// key is the column, the inner map is an arbitrary set of tag pairs —
    /// `set_tags`' column-scoped cousin. Column-level tagging is a
    /// Databricks-specific Unity Catalog capability; other adapters
    /// override to return an `AdapterError` signalling the gap so the
    /// mismatch is visible at plan/run time rather than silently skipped.
    ///
    /// Rocky calls this after writing a model's bytes so the tags land on
    /// the freshly-materialized table — matching the `set_tags` timing.
    ///
    /// # Errors
    ///
    /// The trait default returns an `AdapterError` to force adapters to
    /// declare explicit semantics. `NoopGovernanceAdapter` overrides to
    /// `Ok(())` so pipelines that declare classifications against a
    /// no-governance warehouse degrade gracefully; Snowflake / BigQuery
    /// surface the gap by returning an error.
    async fn apply_column_tags(
        &self,
        _table: &TableRef,
        _column_tags: &BTreeMap<String, BTreeMap<String, String>>,
    ) -> AdapterResult<()> {
        Err(AdapterError::msg(
            "apply_column_tags not supported by this adapter",
        ))
    }

    /// Apply a column-level masking policy to a table.
    ///
    /// `policy.column_strategies` maps column name → [`MaskStrategy`].
    /// `env` is the currently-active environment name (e.g., `"dev"`,
    /// `"prod"`), which Rocky uses to disambiguate per-env policy names
    /// at the warehouse layer. Adapters must:
    ///
    /// 1. Generate one masking function per distinct strategy (idempotent
    ///    `CREATE OR REPLACE` — two models with the same strategy share
    ///    a function).
    /// 2. Bind each column to its function via the warehouse's
    ///    column-masking primitive (Databricks: `ALTER TABLE ... ALTER
    ///    COLUMN ... SET MASK ...`).
    /// 3. Leave columns with [`MaskStrategy::None`] untouched (or clear
    ///    any existing mask, at the adapter's discretion).
    ///
    /// # Errors
    ///
    /// The trait default returns an `AdapterError`. Only Databricks
    /// implements masking in v1 — Snowflake / BigQuery default-unsupported
    /// until Rocky gains native demand for those dialects.
    async fn apply_masking_policy(
        &self,
        _table: &TableRef,
        _policy: &MaskingPolicy,
        _env: &str,
    ) -> AdapterResult<()> {
        Err(AdapterError::msg(
            "apply_masking_policy not supported by this adapter",
        ))
    }

    /// Reconcile a flattened role graph against the warehouse's native
    /// role/group system, scoped to the given `catalogs`.
    ///
    /// `roles` is the post-[`crate::role_graph::flatten_role_graph`]
    /// map: each [`rocky_ir::ResolvedRole`] carries its own permissions
    /// plus every transitive ancestor's, deduped and sorted. `catalogs`
    /// is the set of Unity Catalog / warehouse catalogs the current
    /// `rocky run` touched — the adapter emits per-catalog GRANT
    /// statements for each `(role, permission)` pair against every
    /// catalog in the slice. Group creation (e.g. Databricks SCIM
    /// `rocky_role_*`) is catalog-independent and fires once per role
    /// regardless of how many catalogs are in scope.
    ///
    /// An empty `catalogs` slice is a valid call: the adapter still
    /// creates groups so the warehouse is ready for later runs that
    /// *do* touch catalogs; it just skips GRANT emission.
    ///
    /// Adapters translate this into warehouse-specific primitives — on
    /// Databricks / Unity Catalog that means a group per role
    /// (convention: `rocky_role_<name>`) plus GRANT statements bound to
    /// the group; on Snowflake it would be `CREATE ROLE` + per-role
    /// GRANTs.
    ///
    /// # Errors
    ///
    /// The trait default returns an `AdapterError` to match the other
    /// optional capabilities (`apply_column_tags`,
    /// `apply_masking_policy`). [`NoopGovernanceAdapter`] overrides to
    /// `Ok(())` so pipelines with a `[role.*]` block against a
    /// no-governance warehouse degrade gracefully — the resolver itself
    /// still catches cycles at config-load time, the adapter just skips
    /// the no-op application.
    async fn reconcile_role_graph(
        &self,
        _roles: &BTreeMap<String, rocky_ir::ResolvedRole>,
        _catalogs: &[&str],
    ) -> AdapterResult<()> {
        Err(AdapterError::msg(
            "reconcile_role_graph not supported by this adapter",
        ))
    }

    /// Apply a data-retention policy to a table.
    ///
    /// Rocky calls this after a successful DAG run for every model whose
    /// sidecar declared `retention = "<N>[dy]"`. The resolved
    /// [`RetentionPolicy`] carries `duration_days: u32` — adapters turn
    /// that into warehouse-native retention DDL:
    ///
    /// - **Databricks (Delta):** pair of `TBLPROPERTIES` — both
    ///   `delta.logRetentionDuration` and
    ///   `delta.deletedFileRetentionDuration` updated to `'{N} days'`.
    /// - **Snowflake:** `ALTER TABLE ... SET
    ///   DATA_RETENTION_TIME_IN_DAYS = {N}` (Snowflake enforces its
    ///   edition-specific cap — 90 for Standard, 365 for Enterprise —
    ///   server-side; Rocky emits the DDL and surfaces any rejection).
    /// - **BigQuery / DuckDB:** not supported (no first-class
    ///   time-travel retention knob at the config level). The trait
    ///   default returns an error, which the runtime downgrades to a
    ///   `warn!` — the run is not aborted.
    ///
    /// # Errors
    ///
    /// The trait default returns an `AdapterError`. Adapters must declare
    /// explicit semantics: [`NoopGovernanceAdapter`] returns `Ok(())` so
    /// pipelines targeting a no-governance warehouse degrade gracefully;
    /// Databricks + Snowflake implement the DDL; BigQuery falls through
    /// to the default.
    async fn apply_retention_policy(
        &self,
        _table: &TableRef,
        _retention: &RetentionPolicy,
    ) -> AdapterResult<()> {
        Err(AdapterError::msg(
            "apply_retention_policy not supported by this adapter",
        ))
    }

    /// Read the warehouse-observed retention period for a table, in days.
    ///
    /// This is the read-side counterpart to [`Self::apply_retention_policy`]:
    /// `rocky retention-status --drift` calls it to compare the
    /// warehouse-side value against the declared `retention = "<N>[dy]"`
    /// sidecar. Adapters translate it to their warehouse's native probe:
    ///
    /// - **Databricks (Delta):** `SHOW TBLPROPERTIES ... (
    ///   'delta.deletedFileRetentionDuration')` and parse the `"interval N days"`
    ///   / `"N days"` value string.
    /// - **Snowflake:** `SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN TABLE ...`
    ///   and parse the integer value column.
    /// - **BigQuery / DuckDB:** not supported — the trait default returns
    ///   `Ok(None)`, which `retention-status --drift` surfaces as "no
    ///   warehouse value observed" rather than as an error.
    ///
    /// Returning `Ok(None)` is the declared way to signal "unsupported on
    /// this adapter" — it lets the CLI probe every model uniformly without
    /// having to branch on adapter kind first.
    ///
    /// # Errors
    ///
    /// Returns an [`AdapterError`] on network / auth / malformed-response
    /// failures. The trait default returns `Ok(None)` so callers can probe
    /// unsupported adapters safely.
    async fn read_retention_days(&self, _table: &TableRef) -> AdapterResult<Option<u32>> {
        Ok(None)
    }

    /// Write a recipe-manifest attestation into a table's warehouse-side
    /// metadata.
    ///
    /// `properties` is a set of already-built `recipe_manifest.<field>` keys
    /// (see
    /// [`RECIPE_MANIFEST_TBLPROP_PREFIX`](crate::catalog::RECIPE_MANIFEST_TBLPROP_PREFIX))
    /// carrying the recipe-identity triple plus manifest carrier fields
    /// (`producer`, `subject`). Rocky calls this after a model materializes so
    /// the attestation travels with the table and can be read back and verified
    /// offline by [`rocky-verify`] with no engine installed.
    ///
    /// The write is issued as a post-create `ALTER TABLE ... SET TBLPROPERTIES`
    /// on adapters that support it — deliberately **not** folded into the
    /// CREATE DDL, whose inline properties feed the hashed IR. Writing after
    /// creation keeps the identity hash-neutral.
    ///
    /// # Default: silent no-op
    ///
    /// Unlike the user-declared capabilities ([`Self::apply_column_tags`],
    /// [`Self::apply_retention_policy`]) whose trait default *errors* to force
    /// adapters to declare explicit semantics, the recipe-manifest write is an
    /// **ambient engine attestation** the user did not opt into per-model. The
    /// honest degrade on a warehouse without a custom-property carrier is to
    /// skip it silently, so the default returns `Ok(())`. This is why the write
    /// no-ops "automatically" on DuckDB (its [`NoopGovernanceAdapter`]),
    /// Snowflake, and BigQuery without any per-adapter override — only
    /// Databricks (Delta `TBLPROPERTIES`) implements it. The `rocky run` caller
    /// treats a failure here as best-effort (warn, never fail the run).
    ///
    /// [`rocky-verify`]: https://rocky-data.dev/reference/rocky-manifest-spec/
    ///
    /// # Errors
    ///
    /// Returns an [`AdapterError`] on a network / auth / SQL failure for
    /// adapters that implement the write. The default never errors.
    async fn write_recipe_manifest(
        &self,
        _table: &TableRef,
        _properties: &BTreeMap<String, String>,
    ) -> AdapterResult<()> {
        Ok(())
    }
}

/// No-op governance adapter for warehouses that don't support catalog
/// lifecycle, tagging, or permission management.
///
/// All operations silently succeed (return `Ok(())` or empty results).
/// `rocky run` uses this when the target warehouse doesn't have a
/// governance implementation, ensuring governance config blocks are
/// processed without errors — the operations are simply skipped.
///
/// ```rust
/// use rocky_core::traits::NoopGovernanceAdapter;
/// let gov = NoopGovernanceAdapter;
/// // All trait methods return Ok/empty — no warehouse calls made.
/// ```
pub struct NoopGovernanceAdapter;

#[async_trait]
impl GovernanceAdapter for NoopGovernanceAdapter {
    async fn set_tags(
        &self,
        _target: &TagTarget,
        _tags: &BTreeMap<String, String>,
    ) -> AdapterResult<()> {
        Ok(())
    }

    async fn get_grants(&self, _target: &GrantTarget) -> AdapterResult<Vec<Grant>> {
        Ok(vec![])
    }

    async fn apply_grants(&self, _grants: &[Grant]) -> AdapterResult<()> {
        Ok(())
    }

    async fn revoke_grants(&self, _grants: &[Grant]) -> AdapterResult<()> {
        Ok(())
    }

    async fn bind_workspace(
        &self,
        _catalog: &str,
        _workspace_id: u64,
        _binding_type: &str,
    ) -> AdapterResult<()> {
        Ok(())
    }

    async fn set_isolation(&self, _catalog: &str, _enabled: bool) -> AdapterResult<()> {
        Ok(())
    }

    async fn list_workspace_bindings(&self, _catalog: &str) -> AdapterResult<Vec<(u64, String)>> {
        Ok(vec![])
    }

    async fn remove_workspace_binding(
        &self,
        _catalog: &str,
        _workspace_id: u64,
    ) -> AdapterResult<()> {
        Ok(())
    }

    async fn apply_column_tags(
        &self,
        _table: &TableRef,
        _column_tags: &BTreeMap<String, BTreeMap<String, String>>,
    ) -> AdapterResult<()> {
        // No-op governance treats classification as optional metadata:
        // pipelines that declare classifications against a warehouse
        // without governance degrade gracefully. Surfacing the gap is the
        // compiler's job (W004), not this adapter's.
        Ok(())
    }

    async fn apply_masking_policy(
        &self,
        _table: &TableRef,
        _policy: &MaskingPolicy,
        _env: &str,
    ) -> AdapterResult<()> {
        // Same rationale as `apply_column_tags`.
        Ok(())
    }

    async fn reconcile_role_graph(
        &self,
        _roles: &BTreeMap<String, rocky_ir::ResolvedRole>,
        _catalogs: &[&str],
    ) -> AdapterResult<()> {
        // Same rationale as `apply_column_tags` / `apply_masking_policy`:
        // a no-governance warehouse silently accepts role-graph config so
        // pipelines downgrade gracefully. Cycle / unknown-parent errors
        // still surface at config-load time via flatten_role_graph.
        Ok(())
    }

    async fn apply_retention_policy(
        &self,
        _table: &TableRef,
        _retention: &RetentionPolicy,
    ) -> AdapterResult<()> {
        // No-op governance treats retention as optional metadata: pipelines
        // targeting a no-governance warehouse (DuckDB, or any adapter
        // without a governance impl) degrade gracefully instead of aborting
        // a successful run.
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Recording governance adapter
// ---------------------------------------------------------------------------

/// One [`GovernanceAdapter`] call, captured by [`RecordingGovernanceAdapter`].
///
/// There is exactly one variant per trait method, including the ones with a
/// default body. A method that went unrecorded would make every "this issued
/// no governance calls" assertion pass for the wrong reason, so the mapping is
/// pinned by `every_governance_method_is_recorded`.
#[derive(Debug, Clone)]
pub enum GovernanceCall {
    SetTags {
        target: TagTarget,
        tags: BTreeMap<String, String>,
    },
    GetGrants {
        target: GrantTarget,
    },
    ApplyGrants {
        grants: Vec<Grant>,
    },
    RevokeGrants {
        grants: Vec<Grant>,
    },
    BindWorkspace {
        catalog: String,
        workspace_id: u64,
        binding_type: String,
    },
    SetIsolation {
        catalog: String,
        enabled: bool,
    },
    ListWorkspaceBindings {
        catalog: String,
    },
    RemoveWorkspaceBinding {
        catalog: String,
        workspace_id: u64,
    },
    ApplyColumnTags {
        table: TableRef,
        column_tags: BTreeMap<String, BTreeMap<String, String>>,
    },
    ApplyMaskingPolicy {
        table: TableRef,
        policy: MaskingPolicy,
        env: String,
    },
    ReconcileRoleGraph {
        roles: BTreeMap<String, rocky_ir::ResolvedRole>,
        catalogs: Vec<String>,
    },
    ApplyRetentionPolicy {
        table: TableRef,
        retention: RetentionPolicy,
    },
    ReadRetentionDays {
        table: TableRef,
    },
    WriteRecipeManifest {
        table: TableRef,
        properties: BTreeMap<String, String>,
    },
}

impl GovernanceCall {
    /// The trait method this call came from, spelled exactly as in the trait.
    ///
    /// Assertions read better against these names than against the variants:
    /// `assert_eq!(log.methods(), ["set_tags"])` says what the code did.
    pub fn method(&self) -> &'static str {
        match self {
            Self::SetTags { .. } => "set_tags",
            Self::GetGrants { .. } => "get_grants",
            Self::ApplyGrants { .. } => "apply_grants",
            Self::RevokeGrants { .. } => "revoke_grants",
            Self::BindWorkspace { .. } => "bind_workspace",
            Self::SetIsolation { .. } => "set_isolation",
            Self::ListWorkspaceBindings { .. } => "list_workspace_bindings",
            Self::RemoveWorkspaceBinding { .. } => "remove_workspace_binding",
            Self::ApplyColumnTags { .. } => "apply_column_tags",
            Self::ApplyMaskingPolicy { .. } => "apply_masking_policy",
            Self::ReconcileRoleGraph { .. } => "reconcile_role_graph",
            Self::ApplyRetentionPolicy { .. } => "apply_retention_policy",
            Self::ReadRetentionDays { .. } => "read_retention_days",
            Self::WriteRecipeManifest { .. } => "write_recipe_manifest",
        }
    }
}

/// The shared call log a [`RecordingGovernanceAdapter`] writes into.
///
/// Governance call sites take the adapter by value (`Box<dyn
/// GovernanceAdapter>`) or borrow one they do not own, so a test cannot read
/// the adapter back after handing it over. The log is a separate, cloneable
/// handle: clone it before constructing the adapter and the assertions still
/// have somewhere to look.
#[derive(Debug, Clone, Default)]
pub struct GovernanceLog {
    calls: std::sync::Arc<std::sync::Mutex<Vec<GovernanceCall>>>,
}

impl GovernanceLog {
    /// Every call recorded so far, oldest first.
    pub fn calls(&self) -> Vec<GovernanceCall> {
        self.lock().clone()
    }

    /// The method name of every call recorded so far, oldest first.
    pub fn methods(&self) -> Vec<&'static str> {
        self.lock().iter().map(GovernanceCall::method).collect()
    }

    /// `true` when nothing has been recorded.
    ///
    /// Read this only alongside a test proving the same wiring *does* record
    /// when a call happens. On its own it cannot tell "no governance call was
    /// issued" from "this adapter was never reached".
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn push(&self, call: GovernanceCall) {
        self.lock().push(call);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<GovernanceCall>> {
        // A panicking test must not turn every later assertion into a second
        // panic about poisoning — recover the log so the first failure stays
        // the one that gets reported.
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// A [`GovernanceAdapter`] that records every call and then forwards it.
///
/// Wraps another adapter — [`NoopGovernanceAdapter`] by default — so inserting
/// the recorder does not change what the code under test observes: every
/// return value, including the errors the unsupported-operation defaults
/// produce, is the inner adapter's.
///
/// ```rust
/// use rocky_core::traits::{GovernanceLog, RecordingGovernanceAdapter};
/// let log = GovernanceLog::default();
/// let governance = RecordingGovernanceAdapter::new(log.clone());
/// // hand `governance` to the code under test, then:
/// assert!(log.is_empty());
/// ```
pub struct RecordingGovernanceAdapter {
    log: GovernanceLog,
    inner: Box<dyn GovernanceAdapter>,
}

impl RecordingGovernanceAdapter {
    /// Record into `log`, forwarding to [`NoopGovernanceAdapter`].
    pub fn new(log: GovernanceLog) -> Self {
        Self {
            log,
            inner: Box::new(NoopGovernanceAdapter),
        }
    }

    /// Record into `log`, forwarding to `inner`.
    ///
    /// Use this to keep a real adapter's behaviour — or a fake that returns
    /// specific errors — while still seeing the call sequence.
    pub fn wrapping(log: GovernanceLog, inner: Box<dyn GovernanceAdapter>) -> Self {
        Self { log, inner }
    }
}

#[async_trait]
impl GovernanceAdapter for RecordingGovernanceAdapter {
    async fn set_tags(
        &self,
        target: &TagTarget,
        tags: &BTreeMap<String, String>,
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::SetTags {
            target: target.clone(),
            tags: tags.clone(),
        });
        self.inner.set_tags(target, tags).await
    }

    async fn get_grants(&self, target: &GrantTarget) -> AdapterResult<Vec<Grant>> {
        self.log.push(GovernanceCall::GetGrants {
            target: target.clone(),
        });
        self.inner.get_grants(target).await
    }

    async fn apply_grants(&self, grants: &[Grant]) -> AdapterResult<()> {
        self.log.push(GovernanceCall::ApplyGrants {
            grants: grants.to_vec(),
        });
        self.inner.apply_grants(grants).await
    }

    async fn revoke_grants(&self, grants: &[Grant]) -> AdapterResult<()> {
        self.log.push(GovernanceCall::RevokeGrants {
            grants: grants.to_vec(),
        });
        self.inner.revoke_grants(grants).await
    }

    async fn bind_workspace(
        &self,
        catalog: &str,
        workspace_id: u64,
        binding_type: &str,
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::BindWorkspace {
            catalog: catalog.to_string(),
            workspace_id,
            binding_type: binding_type.to_string(),
        });
        self.inner
            .bind_workspace(catalog, workspace_id, binding_type)
            .await
    }

    async fn set_isolation(&self, catalog: &str, enabled: bool) -> AdapterResult<()> {
        self.log.push(GovernanceCall::SetIsolation {
            catalog: catalog.to_string(),
            enabled,
        });
        self.inner.set_isolation(catalog, enabled).await
    }

    async fn list_workspace_bindings(&self, catalog: &str) -> AdapterResult<Vec<(u64, String)>> {
        self.log.push(GovernanceCall::ListWorkspaceBindings {
            catalog: catalog.to_string(),
        });
        self.inner.list_workspace_bindings(catalog).await
    }

    async fn remove_workspace_binding(
        &self,
        catalog: &str,
        workspace_id: u64,
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::RemoveWorkspaceBinding {
            catalog: catalog.to_string(),
            workspace_id,
        });
        self.inner
            .remove_workspace_binding(catalog, workspace_id)
            .await
    }

    async fn apply_column_tags(
        &self,
        table: &TableRef,
        column_tags: &BTreeMap<String, BTreeMap<String, String>>,
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::ApplyColumnTags {
            table: table.clone(),
            column_tags: column_tags.clone(),
        });
        self.inner.apply_column_tags(table, column_tags).await
    }

    async fn apply_masking_policy(
        &self,
        table: &TableRef,
        policy: &MaskingPolicy,
        env: &str,
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::ApplyMaskingPolicy {
            table: table.clone(),
            policy: policy.clone(),
            env: env.to_string(),
        });
        self.inner.apply_masking_policy(table, policy, env).await
    }

    async fn reconcile_role_graph(
        &self,
        roles: &BTreeMap<String, rocky_ir::ResolvedRole>,
        catalogs: &[&str],
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::ReconcileRoleGraph {
            roles: roles.clone(),
            catalogs: catalogs.iter().map(|c| (*c).to_string()).collect(),
        });
        self.inner.reconcile_role_graph(roles, catalogs).await
    }

    async fn apply_retention_policy(
        &self,
        table: &TableRef,
        retention: &RetentionPolicy,
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::ApplyRetentionPolicy {
            table: table.clone(),
            retention: *retention,
        });
        self.inner.apply_retention_policy(table, retention).await
    }

    async fn read_retention_days(&self, table: &TableRef) -> AdapterResult<Option<u32>> {
        self.log.push(GovernanceCall::ReadRetentionDays {
            table: table.clone(),
        });
        self.inner.read_retention_days(table).await
    }

    async fn write_recipe_manifest(
        &self,
        table: &TableRef,
        properties: &BTreeMap<String, String>,
    ) -> AdapterResult<()> {
        self.log.push(GovernanceCall::WriteRecipeManifest {
            table: table.clone(),
            properties: properties.clone(),
        });
        self.inner.write_recipe_manifest(table, properties).await
    }
}

// ---------------------------------------------------------------------------
// Type mapping
// ---------------------------------------------------------------------------

/// Maps between warehouse-specific type strings and Rocky's unified type system.
///
/// Each warehouse adapter provides a `TypeMapper` implementation. The compiler
/// uses it to convert warehouse column types to `RockyType` for type checking.
///
/// The `RockyType` enum is defined in `rocky-core::types` (relocated from
/// `rocky-compiler::types` in Typed-IR Option B Phase 1). This trait uses
/// string-based type names so that adapter crates don't have to depend on the
/// typed representation directly.
pub trait TypeMapper: Send + Sync {
    /// Parse a warehouse-specific type string into a structured representation.
    /// Returns the type name normalized to uppercase, with parsed precision/scale
    /// for DECIMAL types.
    ///
    /// Examples: "STRING" → "STRING", "DECIMAL(10,2)" → "DECIMAL(10,2)",
    ///           "VARCHAR" → "VARCHAR"
    fn normalize_type(&self, warehouse_type: &str) -> String;

    /// Check if two warehouse type strings represent compatible types.
    fn types_compatible(&self, type_a: &str, type_b: &str) -> bool;
}

// ---------------------------------------------------------------------------
// Batch checks
// ---------------------------------------------------------------------------

/// What a batch query read for one table (#1928).
///
/// Every table a batch method answers for gets one of these, so the reason a
/// table could not be read travels with the result instead of only reaching
/// the adapter's log. A table missing from the result entirely is still
/// reported not evaluated by the caller, with a generic reason.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BatchReading<T> {
    /// The warehouse answered, and the answer read as `T`. For freshness a
    /// SQL `NULL` maximum is readable data (`max_timestamp: None`), not this
    /// method's failure.
    Readable(T),
    /// The warehouse answered for this table, but the answer could not be
    /// read. The string says why, in words an operator can act on.
    Unreadable(String),
}

/// One table's answer from a batch query.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchTableResult<T> {
    pub table: TableRef,
    pub reading: BatchReading<T>,
}

/// Result of a batch row count query: `COUNT(*)` per table.
pub type RowCountResult = BatchTableResult<u64>;

/// Result of a batch freshness query.
pub type FreshnessResult = BatchTableResult<Freshness>;

/// What a freshness query measures for one table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Freshness {
    /// `MAX(<timestamp_column>)`. `None` is a SQL NULL, which the warehouse
    /// answers both for an empty table and for a non-empty table whose
    /// timestamp column holds no value; `row_count` is what tells them apart.
    pub max_timestamp: Option<DateTime<Utc>>,
    /// `COUNT(*)` measured in the same query as `max_timestamp`, when the
    /// adapter asked for it. `None` means the adapter did not report a count
    /// (a query written before #1930), so a NULL `max_timestamp` cannot be
    /// told apart from an empty table and the caller treats it as one. An
    /// adapter that counts must report the count on EVERY row it answers,
    /// so the absent case stays distinguishable from a zero.
    #[serde(default)]
    pub row_count: Option<u64>,
}

/// Optional batch check execution for warehouses that support
/// batched queries (e.g., UNION ALL aggregation).
///
/// The three batched operations are independent: an adapter may batch one
/// and not another. Snowflake and BigQuery batch `batch_describe_schema`
/// only.
///
/// # Saying "I cannot batch this" (#1719)
///
/// An adapter that cannot batch an operation says so through
/// [`supports_row_counts`](Self::supports_row_counts) /
/// [`supports_freshness`](Self::supports_freshness), and the caller runs the
/// per-table [`WarehouseAdapter`] path instead. It must **not** say so by
/// returning `Err`: an `Err` means the query ran and failed, which the
/// replication runner reports as a check it could not evaluate — a failed
/// check that gates the run. Snowflake and BigQuery used to return
/// `Err("not yet implemented")` as a fallback signal, and every row-count and
/// freshness check on those warehouses failed on healthy data.
#[async_trait]
pub trait BatchCheckAdapter: Send + Sync {
    /// Whether this adapter can answer [`batch_row_counts`](Self::batch_row_counts).
    ///
    /// Defaults to `true`: the method has no default body, so an adapter that
    /// implements the trait at all has written one. An adapter that returns
    /// `false` is never asked, and the caller falls back to one
    /// `SELECT COUNT(*)` per table through [`WarehouseAdapter`].
    fn supports_row_counts(&self) -> bool {
        true
    }

    /// Whether this adapter can answer [`batch_freshness`](Self::batch_freshness).
    ///
    /// Defaults to `true`, on the same reasoning as
    /// [`supports_row_counts`](Self::supports_row_counts). An adapter that
    /// returns `false` is never asked, and the caller falls back to one
    /// `SELECT COUNT(*), MAX(<timestamp_column>)` per table.
    fn supports_freshness(&self) -> bool {
        true
    }

    /// Execute row count queries for multiple tables in a single batch.
    ///
    /// Called only when [`supports_row_counts`](Self::supports_row_counts)
    /// returns `true`. An `Err` from here is a query that failed, never
    /// "unimplemented". A table whose cell could not be read is returned as
    /// [`BatchReading::Unreadable`] with the reason, not left out.
    async fn batch_row_counts(&self, tables: &[TableRef]) -> AdapterResult<Vec<RowCountResult>>;

    /// Execute freshness queries for multiple tables in a single batch.
    ///
    /// Called only when [`supports_freshness`](Self::supports_freshness)
    /// returns `true`. An `Err` from here is a query that failed, never
    /// "unimplemented". A table whose cells could not be read is returned as
    /// [`BatchReading::Unreadable`] with the reason, not left out.
    async fn batch_freshness(
        &self,
        tables: &[TableRef],
        timestamp_col: &str,
    ) -> AdapterResult<Vec<FreshnessResult>>;

    /// Describe all tables in a schema in a single batched query.
    ///
    /// Replaces N per-table `DESCRIBE TABLE` calls with a single
    /// `information_schema.columns` query when the warehouse supports it.
    /// Returns column metadata keyed by table name (lowercase).
    ///
    /// Default: returns a `not supported` error so callers fall back to the
    /// per-table [`WarehouseAdapter::describe_table`] path.
    async fn batch_describe_schema(
        &self,
        _catalog: &str,
        _schema: &str,
    ) -> AdapterResult<std::collections::HashMap<String, Vec<ColumnInfo>>> {
        Err(AdapterError::msg(
            "batch_describe_schema not supported by this adapter",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `Debug` output prints a resolved `${VAR}` value as `${NAME}` (#1919).
    #[test]
    fn adapter_error_debug_prints_a_resolved_value_as_its_name() {
        const SECRET: &str = "adapter-host-1919-e2f7";
        crate::secret_registry::register_substitution("RV_ADAPTER_DBG", SECRET);
        let err = AdapterError::msg(format!("connect to {SECRET} failed"));
        let debug = format!("{err:?}");
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_ADAPTER_DBG}"), "{debug}");
    }

    // Verify that trait objects can be constructed (compile-time check).
    fn _assert_discovery_object_safe(_: &dyn DiscoveryAdapter) {}
    fn _assert_warehouse_object_safe(_: &dyn WarehouseAdapter) {}
    fn _assert_governance_object_safe(_: &dyn GovernanceAdapter) {}
    fn _assert_batch_check_object_safe(_: &dyn BatchCheckAdapter) {}
    // SqlDialect is not async, but still needs to be object-safe.
    fn _assert_dialect_object_safe(_: &dyn SqlDialect) {}

    // -----------------------------------------------------------------
    // RecordingGovernanceAdapter
    // -----------------------------------------------------------------

    /// Method names inside the `{ … }` block a `header` line opens, where
    /// `header` is a line of this file with no leading whitespace.
    ///
    /// Reading the source is the only way to compare a trait's declared
    /// surface against what one impl overrides: a method the recorder does
    /// not override still *compiles*, because the trait default supplies a
    /// body — it just silently never reaches the log.
    fn method_names_in_block(header: &str) -> Vec<String> {
        let source = include_str!("traits.rs");
        let opens: Vec<usize> = source
            .lines()
            .enumerate()
            .filter(|(_, line)| *line == header)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(
            opens.len(),
            1,
            "expected exactly one line reading {header:?}, found {}",
            opens.len()
        );

        let mut names = Vec::new();
        for line in source.lines().skip(opens[0] + 1) {
            if line == "}" {
                break;
            }
            let Some(rest) = line.strip_prefix("    ") else {
                continue;
            };
            let rest = rest.strip_prefix("async ").unwrap_or(rest);
            let Some(rest) = rest.strip_prefix("fn ") else {
                continue;
            };
            let Some(name) = rest.split('(').next() else {
                continue;
            };
            names.push(name.to_string());
        }
        names.sort();
        names
    }

    /// A `GovernanceAdapter` method the recorder does not override inherits
    /// the trait default, runs, and writes nothing to the log — so a "this
    /// issued no governance calls" assertion would pass while the call was
    /// made. Adding a method to the trait must therefore fail here until the
    /// recorder covers it.
    #[test]
    fn every_governance_method_is_recorded() {
        let declared = method_names_in_block("pub trait GovernanceAdapter: Send + Sync {");
        let recorded =
            method_names_in_block("impl GovernanceAdapter for RecordingGovernanceAdapter {");

        assert!(
            declared.len() >= 14,
            "the trait scan found only {declared:?} — the scan is broken, not the trait"
        );
        assert_eq!(
            declared, recorded,
            "every GovernanceAdapter method must be recorded; \
             add the missing variant to GovernanceCall and override the method"
        );
    }

    /// The positive control for every "the log is empty" assertion: the same
    /// wiring, with calls actually made, records them in order and names each
    /// one after the method it came from.
    #[tokio::test]
    async fn a_recorded_call_names_the_method_it_came_from() {
        let log = GovernanceLog::default();
        let governance = RecordingGovernanceAdapter::new(log.clone());

        assert!(log.is_empty(), "nothing has been called yet");

        governance.apply_grants(&[]).await.unwrap();
        governance.set_isolation("analytics", true).await.unwrap();
        governance
            .set_tags(
                &TagTarget::Catalog("analytics".to_string()),
                &BTreeMap::new(),
            )
            .await
            .unwrap();

        assert_eq!(
            log.methods(),
            vec!["apply_grants", "set_isolation", "set_tags"],
            "calls are recorded in the order they were made"
        );
    }

    /// The recorder is transparent: it forwards to the adapter it wraps and
    /// returns that adapter's answer unchanged, errors included. A double
    /// that swallowed the inner error would make the code under test take a
    /// path it does not take in production.
    #[tokio::test]
    async fn the_recorder_returns_what_its_inner_adapter_returns() {
        let noop_log = GovernanceLog::default();
        let over_noop = RecordingGovernanceAdapter::new(noop_log.clone());
        assert!(
            over_noop.list_workspace_bindings("analytics").await.is_ok(),
            "NoopGovernanceAdapter overrides list_workspace_bindings with Ok"
        );

        let minimal_log = GovernanceLog::default();
        let over_minimal =
            RecordingGovernanceAdapter::wrapping(minimal_log.clone(), Box::new(MinimalGovernance));
        let err = over_minimal
            .list_workspace_bindings("analytics")
            .await
            .expect_err("MinimalGovernance inherits the erroring trait default");
        assert!(
            err.to_string().contains("list_workspace_bindings"),
            "unexpected error: {err}"
        );

        assert_eq!(noop_log.methods(), vec!["list_workspace_bindings"]);
        assert_eq!(minimal_log.methods(), vec!["list_workspace_bindings"]);
    }

    /// A log handed out before the adapter was boxed still sees the calls.
    /// Governance call sites take `Box<dyn GovernanceAdapter>` by value, so
    /// this is the only way a test gets its assertions back.
    #[tokio::test]
    async fn the_log_outlives_the_adapter_it_was_given_to() {
        let log = GovernanceLog::default();
        let boxed: Box<dyn GovernanceAdapter> =
            Box::new(RecordingGovernanceAdapter::new(log.clone()));

        async fn consume(governance: Box<dyn GovernanceAdapter>) {
            governance.apply_grants(&[]).await.unwrap();
        }
        consume(boxed).await;

        assert_eq!(log.methods(), vec!["apply_grants"]);
    }

    // Default workspace-binding primitives error out so adapters that don't
    // support the concept must override with explicit semantics.
    struct MinimalGovernance;

    #[async_trait]
    impl GovernanceAdapter for MinimalGovernance {
        async fn set_tags(
            &self,
            _target: &TagTarget,
            _tags: &BTreeMap<String, String>,
        ) -> AdapterResult<()> {
            Ok(())
        }
        async fn get_grants(&self, _target: &GrantTarget) -> AdapterResult<Vec<Grant>> {
            Ok(vec![])
        }
        async fn apply_grants(&self, _grants: &[Grant]) -> AdapterResult<()> {
            Ok(())
        }
        async fn revoke_grants(&self, _grants: &[Grant]) -> AdapterResult<()> {
            Ok(())
        }
        async fn bind_workspace(
            &self,
            _catalog: &str,
            _workspace_id: u64,
            _binding_type: &str,
        ) -> AdapterResult<()> {
            Ok(())
        }
        async fn set_isolation(&self, _catalog: &str, _enabled: bool) -> AdapterResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn trait_default_list_workspace_bindings_errors() {
        let err = MinimalGovernance
            .list_workspace_bindings("cat")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("list_workspace_bindings"));
    }

    #[tokio::test]
    async fn trait_default_remove_workspace_binding_errors() {
        let err = MinimalGovernance
            .remove_workspace_binding("cat", 123)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("remove_workspace_binding"));
    }

    #[tokio::test]
    async fn trait_default_write_recipe_manifest_is_ok_noop() {
        // Unlike the workspace-binding primitives, the recipe-manifest write
        // defaults to a silent no-op so it degrades gracefully on adapters
        // without a custom-property carrier — MinimalGovernance inherits it.
        let table = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        let mut props = BTreeMap::new();
        props.insert("recipe_manifest.program_hash".to_string(), "ab".to_string());
        assert!(
            MinimalGovernance
                .write_recipe_manifest(&table, &props)
                .await
                .is_ok()
        );
        // And the DuckDB-backing NoopGovernanceAdapter no-ops the same way,
        // without any override of its own.
        assert!(
            NoopGovernanceAdapter
                .write_recipe_manifest(&table, &props)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn noop_governance_overrides_workspace_bindings() {
        let noop = NoopGovernanceAdapter;
        assert!(
            noop.list_workspace_bindings("cat")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(noop.remove_workspace_binding("cat", 123).await.is_ok());
    }

    // Default classification / masking primitives: same "must override"
    // contract as the workspace-binding primitives — adapters must declare
    // whether they support the capability.

    #[tokio::test]
    async fn trait_default_apply_column_tags_errors() {
        let t = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        let err = MinimalGovernance
            .apply_column_tags(&t, &BTreeMap::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("apply_column_tags"));
    }

    #[tokio::test]
    async fn trait_default_apply_masking_policy_errors() {
        let t = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        let err = MinimalGovernance
            .apply_masking_policy(&t, &MaskingPolicy::default(), "prod")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("apply_masking_policy"));
    }

    #[tokio::test]
    async fn noop_governance_accepts_classification_and_masking() {
        let noop = NoopGovernanceAdapter;
        let t = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        assert!(noop.apply_column_tags(&t, &BTreeMap::new()).await.is_ok());
        assert!(
            noop.apply_masking_policy(&t, &MaskingPolicy::default(), "prod")
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn trait_default_reconcile_role_graph_errors() {
        let err = MinimalGovernance
            .reconcile_role_graph(&BTreeMap::new(), &[])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("reconcile_role_graph"));
    }

    #[tokio::test]
    async fn noop_governance_accepts_role_graph() {
        let noop = NoopGovernanceAdapter;
        assert!(
            noop.reconcile_role_graph(&BTreeMap::new(), &[])
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn trait_default_apply_retention_policy_errors() {
        let t = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        let err = MinimalGovernance
            .apply_retention_policy(&t, &RetentionPolicy { duration_days: 90 })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("apply_retention_policy"));
    }

    #[tokio::test]
    async fn noop_governance_accepts_retention() {
        let noop = NoopGovernanceAdapter;
        let t = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        assert!(
            noop.apply_retention_policy(&t, &RetentionPolicy { duration_days: 90 })
                .await
                .is_ok()
        );
    }

    // `read_retention_days` is the read-side probe used by
    // `rocky retention-status --drift`. Unlike the other governance
    // capabilities, the trait default is `Ok(None)` — an adapter that
    // doesn't implement it should degrade to "no observation" rather than
    // erroring, so the CLI can probe every model uniformly without
    // branching on adapter kind.
    #[tokio::test]
    async fn trait_default_read_retention_days_returns_none() {
        let t = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        let got = MinimalGovernance.read_retention_days(&t).await.unwrap();
        assert!(
            got.is_none(),
            "trait default should return Ok(None), got {got:?}"
        );
    }

    #[tokio::test]
    async fn noop_governance_read_retention_days_returns_none() {
        let noop = NoopGovernanceAdapter;
        let t = TableRef {
            catalog: "c".into(),
            schema: "s".into(),
            table: "t".into(),
        };
        // Noop inherits the default (it doesn't override). Assert the
        // behaviour Noop consumers depend on: no warehouse observation
        // when no governance impl is wired.
        assert!(noop.read_retention_days(&t).await.unwrap().is_none());
    }

    #[test]
    fn masking_policy_is_empty() {
        let empty = MaskingPolicy::default();
        assert!(empty.is_empty());

        let mut all_none = MaskingPolicy::default();
        all_none
            .column_strategies
            .insert("email".into(), MaskStrategy::None);
        all_none
            .column_strategies
            .insert("phone".into(), MaskStrategy::None);
        assert!(
            all_none.is_empty(),
            "all-None policies are effectively empty"
        );

        let mut with_hash = MaskingPolicy::default();
        with_hash
            .column_strategies
            .insert("email".into(), MaskStrategy::Hash);
        assert!(!with_hash.is_empty());
    }

    #[test]
    fn mask_strategy_serde_roundtrip() {
        for (strat, wire) in [
            (MaskStrategy::Hash, "\"hash\""),
            (MaskStrategy::Redact, "\"redact\""),
            (MaskStrategy::Partial, "\"partial\""),
            (MaskStrategy::None, "\"none\""),
        ] {
            let s = serde_json::to_string(&strat).unwrap();
            assert_eq!(s, wire);
            let parsed: MaskStrategy = serde_json::from_str(wire).unwrap();
            assert_eq!(parsed, strat);
        }
    }
}

/// A stub dialect for this crate's own literal-encoding tests.
///
/// A real adapter dialect cannot stand in here: a dev-dependency on an
/// adapter crate links a second instance of `rocky-core`, so its dialect
/// implements that instance's `SqlDialect`, not this one's. The stub answers
/// the lexer fact it is built with and the handful of methods a SQL
/// generator calls; the real dialects are exercised in the adapter crates.
#[cfg(test)]
pub(crate) mod test_dialects {
    use super::{AdapterError, AdapterResult, LiteralEscape, SqlDialect};

    /// A dialect that answers exactly the lexer rule it carries.
    pub(crate) struct StubDialect(pub(crate) LiteralEscape);

    impl SqlDialect for StubDialect {
        fn watermark_hold_back(
            &self,
            _timestamp_col: &str,
            _held_max: &chrono::DateTime<chrono::Utc>,
            _nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            unimplemented!("not used by this test dialect")
        }

        fn literal_escape(&self) -> LiteralEscape {
            self.0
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
            _target: &str,
            _source_sql: &str,
            _keys: &[std::sync::Arc<str>],
            _update_cols: &rocky_ir::ColumnSelection,
        ) -> AdapterResult<String> {
            unimplemented!("not reached by literal-encoding tests")
        }

        fn select_clause(
            &self,
            _columns: &rocky_ir::ColumnSelection,
            _metadata: &[rocky_ir::MetadataColumn],
        ) -> AdapterResult<String> {
            unimplemented!("not reached by literal-encoding tests")
        }

        fn watermark_where(
            &self,
            _timestamp_col: &str,
            _last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> AdapterResult<String> {
            unimplemented!("not reached by literal-encoding tests")
        }

        fn describe_table_sql(&self, table_ref: &str) -> String {
            format!("DESCRIBE TABLE {table_ref}")
        }

        fn drop_table_sql(&self, table_ref: &str) -> String {
            format!("DROP TABLE IF EXISTS {table_ref}")
        }

        fn create_catalog_sql(&self, _name: &str) -> Option<AdapterResult<String>> {
            None
        }

        fn create_schema_sql(
            &self,
            _catalog: &str,
            _schema: &str,
        ) -> Option<AdapterResult<String>> {
            None
        }

        fn tablesample_clause(&self, _percent: u32) -> Option<String> {
            None
        }

        fn insert_overwrite_partition(
            &self,
            _target: &str,
            _partition_filter: &str,
            _select_sql: &str,
        ) -> AdapterResult<Vec<String>> {
            unimplemented!("not reached by literal-encoding tests")
        }
    }
}
