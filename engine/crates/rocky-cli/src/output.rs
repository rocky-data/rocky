use rocky_core::env_string::EnvString;
use std::collections::{BTreeMap, HashMap};
use std::hash::{DefaultHasher, Hasher};

use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use rocky_compiler::compile::PhaseTimings;
use rocky_compiler::diagnostic::Diagnostic;
use rocky_observe::metrics::MetricsSnapshot;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use rocky_core::checks::CheckResult;

/// Compute a stable 16-char hex fingerprint for a sequence of SQL statements.
///
/// Used by [`MaterializationMetadata::sql_hash`] so downstream orchestrators
/// (Dagster) can detect "what changed?" between runs without diffing full
/// SQL bodies. The hash is computed over the joined statements separated by
/// `;\n` so reordering or whitespace changes inside a single statement still
/// fingerprint differently.
///
/// Uses [`std::hash::DefaultHasher`] (currently SipHash-1-3) which is
/// stable within a single Rust release. Cross-release stability is not
/// guaranteed — fingerprints should not be persisted across Rocky CLI
/// upgrades. For run-to-run "did this change since last run?" comparisons
/// inside a single deployment, it's a good fit.
///
/// Implementation note (§P4.3): statements are fed into the hasher
/// incrementally instead of via `statements.join(";\n")` — the concatenated
/// string used to allocate an O(total_chars) intermediate buffer per call.
/// The byte sequence fed to the hasher is preserved (each statement's bytes
/// followed by `;\n` between adjacent entries, with str's `0xff`
/// end-marker) so the emitted fingerprint is bit-for-bit identical to the
/// join-then-hash version — existing persisted `sql_hash` values in state
/// stores stay comparable.
pub fn sql_fingerprint(statements: &[String]) -> String {
    let mut hasher = DefaultHasher::new();
    for (i, stmt) in statements.iter().enumerate() {
        if i > 0 {
            hasher.write(b";\n");
        }
        hasher.write(stmt.as_bytes());
    }
    // Match `str::hash`'s terminator byte so the stream matches
    // `statements.join(";\n").hash(&mut hasher)` exactly.
    hasher.write_u8(0xff);
    format!("{:016x}", hasher.finish())
}

/// Stable 16-char hex fingerprint of a `rocky.toml` file's raw bytes.
///
/// Stored on [`rocky_core::state::RunRecord::config_hash`] so consumers can
/// detect "did the config change between these two runs?" without diffing
/// full TOML bodies. Hashing delegates to
/// [`rocky_core::config::config_fingerprint_bytes`] — the same
/// implementation `load_rocky_config_fingerprinted` captures at load time —
/// so a path-based fingerprint of an unswapped file is byte-identical to the
/// loaded snapshot's `LoadedConfig::fingerprint`. Intra-release-stable, not
/// cross-release-stable.
///
/// Output-only convenience: the execution paths thread the fingerprint
/// captured at their single load site instead of re-reading the path (#1120).
/// Returns `"unknown"` on read failure — record persistence should never
/// fail because the config file became unreadable between load and finalize.
pub fn config_fingerprint(config_path: &std::path::Path) -> String {
    match std::fs::read(config_path) {
        Ok(bytes) => rocky_core::config::config_fingerprint_bytes(&bytes),
        Err(_) => "unknown".to_string(),
    }
}

/// JSON output for `rocky discover`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DiscoverOutput {
    pub version: String,
    pub command: String,
    pub sources: Vec<SourceOutput>,
    /// Pipeline-level data quality check configuration. Present when the
    /// pipeline declares a `[checks]` block in `rocky.toml`. Downstream
    /// orchestrators (e.g. Dagster) consume this to attach asset-level
    /// freshness policies and check expectations without re-reading
    /// `rocky.toml` themselves.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checks: Option<ChecksConfigOutput>,
    /// Tables filtered out of `sources` because they were reported by the
    /// discovery adapter but do not exist in the source warehouse. Same
    /// shape as `RunOutput.excluded_tables` so consumers can use one
    /// parser. Empty when nothing was filtered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_tables: Vec<ExcludedTableOutput>,
    /// Sources the discovery adapter attempted to fetch metadata for and
    /// failed (transient HTTP error, timeout, rate-limit budget exhausted,
    /// auth blip). Their absence from `sources` does NOT mean they were
    /// removed upstream — consumers diffing against a prior run must treat
    /// failed sources as "unknown state, do not delete." Empty when
    /// discovery completed cleanly. See FR-014.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_sources: Vec<FailedSourceOutput>,
    /// Number of schema-cache entries written by this invocation.
    ///
    /// Populated by `rocky discover --with-schemas` — the explicit
    /// warm-up path for the schema cache. Zero — and omitted from the
    /// wire format — when `--with-schemas` isn't set, so fixtures
    /// captured without the flag stay byte-stable.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub schemas_cached: usize,
    /// Source schemas seen for the first time relative to the prior persisted
    /// `discover` snapshot — the catch-a-duplicate-at-onboarding signal.
    /// Populated only when the pipeline's discovery config sets
    /// `report_new_sources`; empty (and omitted from the wire format)
    /// otherwise. The first-ever discover of a pipeline establishes the
    /// baseline and reports none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_sources: Vec<String>,
    /// Groups of ≥2 discovered sources sharing the SAME external object id but
    /// resolving to DIFFERENT target paths — the same underlying object
    /// onboarded twice. Populated only when discovery's `on_collision` is
    /// `warn`/`error` and the adapter supplies `external_object_id`; empty (and
    /// omitted from the wire format) otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collision_candidates: Vec<CollisionCandidateOutput>,
    /// `true` when the pipeline starts its own source syncs
    /// (`[pipeline.<name>.source.discovery.sync] trigger = true`). Rocky then
    /// advances each connector's `last_sync_at` itself, so an orchestrator
    /// that runs the pipeline whenever `last_sync_at` moves (the Dagster
    /// source sensor) would start a second run per sync, and should stand
    /// down. Read from config, not from run state, so it does not change with
    /// `rocky run --no-sync-trigger`. Omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sync_trigger: bool,
}

/// A cross-source collision: one external object id mapped to more than one
/// target path (the same object onboarded twice under different schemas).
#[derive(Debug, Serialize, JsonSchema)]
pub struct CollisionCandidateOutput {
    /// The shared external object id (e.g. a Fivetran ad-account id).
    pub external_object_id: String,
    /// The distinct source schemas that resolve to it (≥2), sorted.
    pub sources: Vec<String>,
}

/// Pipeline-level checks configuration projected into the discover output.
///
/// This is intentionally a thin projection of `rocky_core::config::ChecksConfig`
/// — only the fields downstream orchestrators currently consume are exposed.
/// Add fields as new integrations need them.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ChecksConfigOutput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness: Option<FreshnessConfigOutput>,
    /// Resolved per-model check names the pipeline will emit as
    /// `CheckResult.name` at run time, keyed by unqualified table/model name.
    /// Only the NON-default checks are listed — the four defaults
    /// (row_count/column_match/freshness/anomaly) are well-known and
    /// pre-declared by consumers. A consumer (e.g. Dagster) declares an
    /// asset-check spec per name so the spec name byte-matches the emitted
    /// result. Empty (and omitted) when no non-default checks are configured.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub configured_checks: BTreeMap<String, Vec<ResolvedCheckNameOutput>>,
}

/// A resolved check name `rocky discover` projects so a consumer can
/// pre-declare a matching check spec. `name` byte-matches the
/// `CheckResult.name` the runner emits at run time. `candidate` is `true` for
/// names whose existence depends on runtime-discovered siblings
/// (`cross_source_overlap`) and so may not be emitted on every run.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ResolvedCheckNameOutput {
    pub name: String,
    /// The check-kind tag: `custom` | `assertion` | `null_rate` |
    /// `cross_source_overlap`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub candidate: bool,
}

/// Freshness check configuration projected into the discover output.
///
/// Just the scalar threshold: `[checks.freshness]` has no per-schema
/// `overrides` key. One existed and parsed but nothing on the check path
/// ever read it, so it was removed rather than exposed here (#1620).
#[derive(Debug, Serialize, JsonSchema)]
pub struct FreshnessConfigOutput {
    /// The age in seconds at which the check first fails: the smaller of
    /// `warn_after` / `error_after` (the deprecated `threshold_seconds`
    /// when the block uses it).
    pub threshold_seconds: u64,
}

/// A discovered source (connector, schema, integration — terminology varies by adapter).
#[derive(Debug, Serialize, JsonSchema)]
pub struct SourceOutput {
    pub id: String,
    /// Schema pattern components parsed from the source schema name.
    /// Keys are the component names from the schema pattern config.
    /// e.g., {"tenant": "acme", "regions": ["us_west"], "source": "shopify"}
    pub components: IndexMap<String, serde_json::Value>,
    pub source_type: String,
    pub last_sync_at: Option<DateTime<Utc>>,
    pub tables: Vec<TableOutput>,
    /// Adapter-namespaced metadata surfaced by the discovery adapter.
    ///
    /// Keys are conventionally prefixed with the adapter kind (e.g.
    /// `fivetran.service`, `fivetran.connector_id`,
    /// `fivetran.custom_reports`, `fivetran.custom_tables`,
    /// `fivetran.schema_prefix`) so entries from different adapters don't
    /// collide when an orchestrator folds them into an asset graph. Values
    /// are opaque `serde_json::Value` — Rocky relays service-specific
    /// payloads rather than modelling them.
    ///
    /// Empty for adapters that haven't opted in; the field is skipped
    /// from the wire format in that case so existing fixtures stay
    /// byte-stable. Populated per-adapter in the discover command — see
    /// [`rocky_core::source::DiscoveredConnector::metadata`].
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub metadata: IndexMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TableOutput {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
}

/// JSON output for `rocky run`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RunOutput {
    pub version: String,
    pub command: String,
    /// Terminal status of the run. `success` / `partial_failure` / `failure`
    /// match the lifecycle semantics callers already understand; the two
    /// `skipped_*` variants short-circuit via the idempotency key (see
    /// `idempotency_key` below). Always populated — non-skipped runs derive
    /// this field from `tables_failed` / materialization counts, so JSON
    /// consumers no longer need to re-derive status from counts themselves.
    pub status: rocky_core::state::RunStatus,
    /// Prior run whose idempotency key deflected this call, or the run
    /// currently holding the in-flight claim. Populated only when `status`
    /// is `skipped_idempotent` or `skipped_in_flight`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped_by_run_id: Option<String>,
    /// The `--idempotency-key` value this run was invoked with, echoed back
    /// for operator cross-reference in logs and `rocky history`. `None` for
    /// runs that didn't pass the flag.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Pipeline type that was executed (e.g., "replication").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline_type: Option<String>,
    pub filter: String,
    pub duration_ms: u64,
    pub tables_copied: usize,
    /// Total number of failed tables/models for the run, **including**
    /// pre-execution compile failures: a model that fails to type-check is
    /// counted here even though it never reached the execution phase. This is
    /// the authoritative failure count — consumers should key overall pass/fail
    /// on the top-level `tables_failed` / `status` / `errors`, not on
    /// `execution.tables_failed`, which counts only execution-phase (copy /
    /// runtime) failures and excludes models excluded before execution.
    pub tables_failed: usize,
    /// `true` when this run's declared checks failed in a way that must fail
    /// the run: at least one **error-severity** check failed **and** the
    /// pipeline's `[pipeline.<name>.checks] fail_on_error` gate is on.
    ///
    /// A check the engine could not evaluate counts as a failure: every
    /// `not_evaluated` result carries `passed: false`, except a check the
    /// configuration does not apply to, which passes and does not gate (a
    /// cross-source overlap group holding a sibling with no key column,
    /// #1654). This reads `passed`, never `not_evaluated`.
    ///
    /// Deliberately NOT folded into `tables_failed`, which stays a count of
    /// tables and models and never counts checks. This is a gate, not a
    /// tally: it is `false` when every failed check is warning-severity, and
    /// `false` whenever the pipeline sets `fail_on_error = false`. The raw
    /// per-check outcomes are in `check_results` either way — count those if
    /// you want the number of failed checks.
    ///
    /// `derive_run_status` reads it, so a run whose only failure is the check
    /// gate still reports `partial_failure` / `failure` here, in the persisted
    /// run record, and in the process exit code. Omitted from the JSON when
    /// `false`, so a run that did not trip the gate is unchanged on the wire.
    ///
    /// # A resumed run can inherit this from the run it resumed (#1720)
    ///
    /// One case sets it without a matching failure in this run's own
    /// `check_results`: a resume of a run that was itself gated. The resume
    /// re-copies only the tables the earlier run left, and check inputs are
    /// built only from the tables the current invocation copies — so a
    /// violation on a table the resume skipped is never re-evaluated. The
    /// verdict is therefore carried forward from the resumed run's
    /// `RunRecord::check_gate_failed` (state schema v25) rather than
    /// re-derived, so the resume cannot record `Success` while the gate
    /// stands.
    ///
    /// A consumer that sees `check_gate_failed: true` with clean
    /// `check_results` is reading exactly that case; `resumed_from` names the
    /// run whose gate it is, and the process message says so too. Count
    /// `check_results` for this run's OWN failures; read this field for
    /// "may I treat the run as green?" — the answer there is no.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub check_gate_failed: bool,
    /// `true` when this run auto-applied additive schema drift whose
    /// post-apply `verify_after` gate did not confirm it.
    ///
    /// The gate runs after the run record exists, because it reads that
    /// record's check outcomes. It yields `Err` when a required check failed
    /// **or did not run at all** — a required check that is absent from
    /// `RunRecord::check_outcomes` fails it closed. There is no rollback
    /// substrate on a plain warehouse target, so the migration stands until a
    /// human reverts it.
    ///
    /// # Why this is its own field and not `check_gate_failed`
    ///
    /// The two verdicts do not imply one another, and the absent-check case is
    /// exactly where they diverge:
    ///
    /// ```text
    ///   a required check is ABSENT      -> verify_after fails closed
    ///                                   -> nothing failed, so the check gate
    ///                                      has nothing to gate on: false
    ///   fail_on_error = false           -> every check is advisory, so the
    ///                                      check gate is always false, while
    ///                                      verify_after can still fail
    /// ```
    ///
    /// In both, `check_gate_failed` is `false` while an auto-applied migration
    /// stands unverified. Deriving one from the other would fail open on the
    /// two shapes that matter most (#1732).
    ///
    /// # What reads it
    ///
    /// [`crate::commands::run`]'s resume gate, beside `check_gate_failed`. A
    /// run that copied every table it planned and could not verify its own
    /// migration has no copy work left for a resume to do, but it does carry a
    /// synthetic `<verify_after>` entry in `models_executed` — and the resume
    /// gate admits a run "because a model failed, and the model phase re-runs".
    /// That entry is not a model, nothing re-runs, and the resume recorded
    /// `Success` over an unconfirmed migration.
    ///
    /// Like `check_gate_failed`, an admitted resume inherits it: the resume
    /// re-runs `verify_after` only for drift IT auto-applies, so an earlier
    /// unverified migration is never re-examined. Omitted from the JSON when
    /// `false`, so a run that verified cleanly is unchanged on the wire.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub verify_after_failed: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub tables_skipped: usize,
    /// Tables that the discovery adapter reported as enabled but that do not
    /// exist in the source warehouse (e.g. Fivetran has them configured but
    /// hasn't synced them, or they carry the `do_not_alter__` broken-table
    /// marker). Surfaced so orchestrators can flag the gap in their UIs
    /// instead of silently dropping the assets.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_tables: Vec<ExcludedTableOutput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumed_from: Option<String>,
    /// True when running in shadow mode (targets rewritten).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shadow: bool,
    /// Comparison of this run's shadow objects with production, before cleanup.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadow_comparison: Option<CompareOutput>,
    /// Run-local ownership for cleanup after every mixed-run comparison.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) owned_shadow_objects: Vec<crate::commands::shadow_lifecycle::ShadowObject>,
    /// Measured duration and attempt trail of models that failed in the
    /// classified-retry loop, keyed by model name. Read by `to_run_record`
    /// to fill the failed model's execution (#2470). Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) failed_attempts:
        std::collections::BTreeMap<String, crate::commands::resilience::FailedModelAttempts>,
    /// The model whose failure stopped a fail-fast run, staged here until the
    /// entry point records the run's one error entry for it
    /// ([`RunOutput::push_fail_fast_error`]).
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) fail_fast_model: Option<String>,
    /// The model a fail-fast run stopped after, kept once
    /// [`RunOutput::push_fail_fast_error`] has consumed `fail_fast_model`.
    /// Read by the `model_statuses` roll-up. Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) fail_fast_stopped_after: Option<String>,
    /// The models the transformation executor was asked to run, each with the
    /// asset key its materialization carries, staged once the selection and
    /// any shadow rewrite are settled. Read by the `model_statuses` roll-up.
    /// Empty when the executor stopped before it had a selection. Not part of
    /// the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) execution_set: Vec<(String, Vec<String>)>,
    /// Models the executor held back without running them and without a
    /// `contained` entry: descendants of a model that failed to compile or
    /// whose function could not be created, and descendants of an open volume
    /// breach. Each carries the direct upstreams that withheld it. Read by the
    /// `model_statuses` roll-up. Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) withheld_models: std::collections::BTreeMap<String, Vec<String>>,
    /// The freeze fence stopped the run at a layer boundary, so every model
    /// not yet run was held back. Read by the `model_statuses` roll-up. Not
    /// part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) frozen_stop: bool,
    /// The failed run this run retried (`rocky run --retry-failed`), written
    /// to the run record. Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) retry_of: Option<String>,
    /// Models an enforced `[[tests]]` failure marked failed after their write.
    /// `to_run_record` records them as failed executions, as it does for a
    /// volume breach. Each carries the message that names its failing tests.
    /// Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) test_failed_models: std::collections::BTreeMap<String, String>,
    /// Recipe hash of each model that compiled and then failed without a
    /// materialization, for its `FailureRecord`. Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) failed_recipe_hashes: std::collections::BTreeMap<String, String>,
    /// Models that failed next to the one that stopped a fail-fast run, in
    /// the same parallel layer. The JSON reports only the first failure;
    /// `to_run_record` stores these too. Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) unreported_failures: Vec<UnreportedFailure>,
    /// Content-addressed models this run did not build: model -> the run whose
    /// output it pointed the table at. `to_run_record` records it on the
    /// execution. Not part of the JSON.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) reused_models: std::collections::BTreeMap<String, String>,
    /// `errors` index -> the model whose measurement in `failed_attempts`
    /// belongs to that entry. Matching by entry, never by name, so a
    /// replication table that shares a model's bare name gets nothing.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) error_models: std::collections::BTreeMap<usize, String>,
    /// `errors` index -> the measured copy attempts of a failed replication
    /// table (#2470). Keyed by entry, so a model that shares the table's name
    /// keeps its own measurement.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) table_attempts:
        std::collections::BTreeMap<usize, crate::commands::resilience::FailedModelAttempts>,
    pub materializations: Vec<MaterializationOutput>,
    /// Per-model build/skip/reuse decision + reason, surfaced for
    /// transformation runs so orchestrators can explain *why* each model
    /// ran, was skipped, or was reused. Recorded by the `--skip-unchanged`
    /// gate, by `[reuse]` and by the column-level skip (`[reuse]
    /// column_level`, on by default). Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_decisions: Vec<ModelDecisionOutput>,
    /// Models withheld this run after an upstream compile failure, or while
    /// `[resilience] contain_failures` continues disjoint subgraphs after a
    /// runtime failure. This is the blast radius of failures in `errors[]`.
    /// Empty (and omitted) when no model was withheld.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contained: Vec<ContainedModelOutput>,
    /// What happened to each model this run was asked to build: built,
    /// failed, skipped or never started. A roll-up of `materializations`,
    /// `errors`, `model_decisions` and `contained`; it changes none of them.
    /// Empty (and omitted) when every model was built, so a clean run is
    /// unchanged on the wire. Transformation pipelines and model-only runs
    /// (`--model`, `--select`, `--retry-failed`) only: a replication run, with
    /// or without models, never has it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_statuses: Vec<ModelRunStatusOutput>,
    /// The `[[tests]]` this run evaluated after building models, one entry per
    /// test (`[run] tests_on_run = "report" | "enforce"`, or `rocky run
    /// --tests`). Omitted when no test ran (`tests_on_run = "off"`, or a run
    /// that built no model with a `[[tests]]` entry). The default is `enforce`,
    /// so a default run lists its results here. The same list is persisted on
    /// the run record, where `rocky plan promote` reads it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub test_results: Vec<RunTestResultOutput>,
    pub check_results: Vec<TableCheckOutput>,
    /// Row-quarantine outcomes — one entry per table the quality
    /// pipeline quarantined. Empty for runs that did not use
    /// `[pipeline.x.checks.quarantine]`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quarantine: Vec<QuarantineOutput>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anomalies: Vec<AnomalyOutput>,
    /// One entry per table the run considered for row-count anomaly
    /// detection, saying whether the detector evaluated it. Empty for a run
    /// with no batched checks. See [`AnomalyEvaluationOutput`] — without it,
    /// an empty `anomalies` list means both "nothing anomalous" and "nothing
    /// was looked at" (#1790).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anomaly_evaluated: Vec<AnomalyEvaluationOutput>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<TableErrorOutput>,
    pub execution: ExecutionSummary,
    pub metrics: Option<MetricsSnapshot>,
    pub permissions: PermissionSummary,
    pub drift: DriftSummary,
    /// Per-model partition execution summaries, present only when the run
    /// touched one or more `time_interval` models. Empty for runs that
    /// didn't execute any partitioned models.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partition_summaries: Vec<PartitionSummary>,
    /// `true` when the run was cancelled by a SIGINT (Ctrl-C). Surfaced so
    /// orchestrators can distinguish "user interrupted" from "run failed".
    /// Tables that hadn't reached `Success` or `Failed` at interrupt time
    /// are recorded as `TableStatus::Interrupted` in the state store.
    /// Always serialised (even when `false`) so consumers don't have to
    /// treat its absence specially.
    pub interrupted: bool,
    /// Aggregate cost attribution across every materialization in this
    /// run (per-model entries + run totals). `None` for DuckDB-only
    /// pipelines or when no materializations produced a cost number.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_summary: Option<RunCostSummary>,
    /// Budget breaches detected at end of run. Empty when no
    /// `[budget]` block is configured or all configured limits were
    /// respected. Each breach is also emitted as a `budget_breach`
    /// [`rocky_observe::events::PipelineEvent`] and fires the
    /// `on_budget_breach` hook so subscribers see them live.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub budget_breaches: Vec<BudgetBreachOutput>,
    /// Monthly product budgets checked at the end of this run: one entry per
    /// `[product_budget.<name>]` that names a product, for each month the
    /// run touched. Empty (and omitted) when no product budget is set, or the
    /// run is not a production run. A breach never changes the exit code.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub product_budgets: Vec<RunProductBudget>,
    /// Scheduling warnings from physical-read edge derivation (#1275):
    /// mutual physical reads serialized by a deterministic order, models
    /// whose SQL could not be parsed for table references, and colliding
    /// targets. Empty (and omitted) when none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scheduling_warnings: Vec<String>,
    /// One line per product output whose row count fell outside its
    /// declared `[product.output.volume]` range at `warning` severity.
    /// An `error`-severity breach is in `errors` instead. Empty (and
    /// omitted) when none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volume_warnings: Vec<String>,
    /// The source row counts this production run took when it started, one
    /// entry per `[[product.source.volume]]` range whose product output is
    /// in the run's selection. A run-level fact: a count is kept even when
    /// the output model is later skipped or refused. Empty (and omitted)
    /// when the run judged no source range.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_volumes: Vec<SourceVolumeCheckOutput>,
    /// Set when an active freeze marker, not the run's own work, withheld
    /// work in this run (#2569). `status` still reports the failure. The
    /// scheduler reads it from the run record to stop retrying while the
    /// freeze stands. Omitted for every other run, including one the freeze
    /// fence stopped because it could not list the markers (a fault, which
    /// stays retryable). The first freeze that withheld work is kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<rocky_core::state::RunHold>,
    /// Soft warnings raised by the per-table override resolver — one
    /// entry per `[[table_overrides]]` rule that matched zero
    /// `(connector, table)` pairs this run, or whose connector half
    /// resolved nothing. Discovery-time-only — the pipeline runs to
    /// completion regardless. Empty for runs whose pipeline declares
    /// no overrides.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub override_warnings: Vec<OverrideWarningOutput>,
    /// How many discovered tables each `[[table_overrides]]` rule matches,
    /// one row per rule in declaration order. Counted after `--filter` and
    /// BEFORE the warehouse check that excludes tables missing from the
    /// source, by the same function `rocky plan` calls, so the two report
    /// the same numbers for the same project. Empty (and omitted) when no
    /// rules are declared.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub override_match_counts: Vec<OverrideMatchCountOutput>,
    /// One row per source connector the run waited for under
    /// `[pipeline.<name>.source.discovery.sync] wait = true`, plus one per
    /// connector it started a sync on or found paused under `trigger = true`.
    /// A connector that was not syncing when a wait-only run began is not
    /// listed. Empty (and omitted) when no `sync` table is configured or
    /// nothing was running.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_syncs: Vec<SourceSyncOutput>,
    /// Problems in the project's `consumers/` records (`E060`): a file that
    /// does not load, a duplicate name, a `depends_on` entry that names no
    /// model, or an unreadable directory. A consumer is metadata about readers
    /// of the models, so these never stop a model from being written and are
    /// never counted as a failed table. `rocky compile` and `rocky ci` do
    /// refuse on them. Empty (and omitted) when the records are sound.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumer_diagnostics: Vec<Diagnostic>,
}

/// How many discovered tables one `[[table_overrides]]` rule matches. See
/// [`RunOutput::override_match_counts`] and
/// [`PlanOutput::override_match_counts`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
pub struct OverrideMatchCountOutput {
    /// Position of the rule in `[[table_overrides]]`, 0-based.
    pub rule_index: usize,
    /// Echo of `match.connector` from the rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,
    /// Echo of `match.table` from the rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// Discovered `(connector, table)` pairs the rule matches, after
    /// `--filter` and before tables missing from the source are excluded.
    pub matched_tables: usize,
}

impl OverrideMatchCountOutput {
    /// One row per rule, in declaration order, from the counts
    /// [`crate::commands::count_override_rule_matches`] returns.
    pub fn rows(
        rules: &[rocky_core::config::TableOverride],
        counts: &[usize],
    ) -> Vec<OverrideMatchCountOutput> {
        rules
            .iter()
            .zip(counts)
            .enumerate()
            .map(
                |(rule_index, (rule, &matched_tables))| OverrideMatchCountOutput {
                    rule_index,
                    connector: rule.match_.connector.clone(),
                    table: rule.match_.table.clone(),
                    matched_tables,
                },
            )
            .collect()
    }
}

/// What `rocky run` did on one source connector: waited for a sync that was
/// running when the run began, started a sync (`triggered`), or found the
/// connector paused.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct SourceSyncOutput {
    /// Source connector id.
    pub id: String,
    /// The connector's schema name in the source destination.
    pub schema: String,
    /// How the wait ended: `succeeded`, `failed`, `timeout` (still syncing when
    /// `wait_timeout_secs` ran out), `unknown` (the sync ended but no
    /// timestamp moved), `interrupted` (a shutdown signal), `error` (the
    /// status reads failed; `detail` names the error), `paused` (the
    /// connector is paused, so no sync was started) or `trigger_failed` (the
    /// sync request failed; `detail` names the cause).
    pub outcome: rocky_core::source_sync::SourceSyncOutcome,
    /// Whole seconds from the start of the wait to this outcome.
    pub waited_secs: u64,
    /// The connector's last successful sync after the wait.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_sync_at: Option<DateTime<Utc>>,
    /// The error text behind an `error` or `trigger_failed` outcome, or the
    /// note on an `interrupted` row whose sync request may have been sent.
    /// Absent for every other outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Rocky started this sync (`[...discovery.sync] trigger = true`): the
    /// source took the request, or a signal came while it was in flight and it
    /// may have been sent (the `detail` says so). Absent when the row is a
    /// sync Rocky only waited for, and when the source refused the request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub triggered: bool,
}

/// Soft warning surfaced on
/// [`RunOutput::override_warnings`] when an override rule matched no
/// discovered table this run (after `--filter`, before tables missing from
/// the source are excluded).
///
/// Distinct kinds let orchestrators (Dagster) branch on cause without
/// parsing free-form messages.
#[derive(Debug, Serialize, JsonSchema)]
pub struct OverrideWarningOutput {
    /// Position of the rule in `[[table_overrides]]`, 0-based — same
    /// index the validator's error messages use.
    pub rule_index: usize,
    /// Coarse kind: `"zero_match"` (rule matched no pair at all) or
    /// `"connector_match_empty"` (the connector half of the match
    /// resolved nothing).
    pub kind: String,
    /// Human-readable explanation, for logs and Dagster UI rendering.
    pub message: String,
    /// Echo of `match.connector` from the rule, for cross-reference.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,
    /// Echo of `match.table` from the rule, for cross-reference.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
}

/// Per-model cost attribution entry inside [`RunCostSummary`].
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ModelCostEntry {
    /// Asset key path for the model this entry covers.
    pub asset_key: Vec<String>,
    pub duration_ms: u64,
    /// Observed cost for this materialization. `None` when the adapter
    /// type isn't billed or the formula couldn't be computed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
}

/// Aggregate cost attribution for a `rocky run` invocation.
///
/// The run finalizer walks every [`MaterializationOutput`] in
/// [`RunOutput::materializations`], computes a per-model dollar cost
/// using [`rocky_core::cost::compute_observed_cost_usd`], and stuffs the
/// totals here. Consumers (Dagster, custom dashboards) can then read
/// either the per-model breakdown or the run total without re-deriving
/// the cost model themselves.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct RunCostSummary {
    /// Sum of every per-model `cost_usd` that produced a number.
    /// `None` when no materialization produced a cost.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cost_usd: Option<f64>,
    /// Wall-clock time summed across every materialization. Separate
    /// from [`RunOutput::duration_ms`] (which includes setup /
    /// governance overhead) so budget enforcement can target
    /// model-compute time specifically.
    pub total_duration_ms: u64,
    /// Sum of every per-model `bytes_scanned` that produced a number.
    /// `None` when no materialization reported a byte count (the
    /// non-BigQuery adapters today, which still inherit the default
    /// stub on `WarehouseAdapter::execute_statement_with_stats`).
    /// Surfaced so consumers — and the `[budget]` `max_bytes_scanned`
    /// gate — can read scan volume without re-walking
    /// [`RunOutput::materializations`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes_scanned: Option<u64>,
    /// Per-model cost attribution, ordered as in
    /// [`RunOutput::materializations`].
    pub per_model: Vec<ModelCostEntry>,
    /// Adapter type the cost formula was parameterised against, for
    /// audit. Values mirror `AdapterConfig.type`: "databricks",
    /// "snowflake", "bigquery", "duckdb".
    pub adapter_type: String,
}

/// One budget breach surfaced on [`RunOutput::budget_breaches`].
///
/// Kept as a CLI-side struct (rather than re-using
/// [`rocky_core::config::BudgetBreach`]) so the JSON schema lives
/// alongside the other `rocky run` output types. The fields mirror
/// `BudgetBreach` one-to-one.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct BudgetBreachOutput {
    /// Which limit was breached: `"max_usd"`, `"max_duration_ms"`, or
    /// `"max_bytes_scanned"`.
    pub limit_type: String,
    pub limit: f64,
    pub actual: f64,
}

/// One per-model budget breach surfaced on
/// [`PreviewCostOutput::projected_per_model_budget_breaches`].
///
/// Same fields as [`BudgetBreachOutput`] plus `model_name`. Kept as a
/// distinct type so the run-level `budget_breaches` shape stays
/// untouched; downstream consumers iterate the two surfaces with
/// separate code paths or merge them deliberately.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct PerModelBudgetBreachOutput {
    /// Name of the model whose resolved per-model budget was breached.
    pub model_name: String,
    /// Which limit was breached: `"max_usd"`, `"max_duration_ms"`, or
    /// `"max_bytes_scanned"`.
    pub limit_type: String,
    /// Effective limit applied — i.e. the field-inheritance result of
    /// per-model overrides composed against the project-level
    /// `[budget]`. Surfaced as the resolved value rather than the raw
    /// override so PR readers see the limit they actually crossed.
    pub limit: f64,
    pub actual: f64,
    /// Resolved on-breach action for this model: `"warn"` or `"error"`.
    /// When `"error"`, this breach would fail the run if merged.
    /// Defaults from the project-level config when the sidecar omits
    /// `on_breach`.
    pub on_breach: String,
}

fn is_zero(v: &usize) -> bool {
    *v == 0
}

/// Summary of execution parallelism and throughput.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ExecutionSummary {
    pub concurrency: usize,
    pub tables_processed: usize,
    /// Source tables whose **copy failed** on the replication path (the
    /// `table_errors` count). Transformation-model runtime failures — including
    /// contained-cause failures — are reported in `errors` and the top-level
    /// `RunOutput.tables_failed`, not here; transformation-only runs leave the
    /// whole `execution` block unpopulated. For overall run pass/fail, read
    /// the top-level `tables_failed` / `status`, never this field.
    pub tables_failed: usize,
    /// Whether adaptive concurrency (AIMD throttle) was enabled for this run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adaptive_concurrency: bool,
    /// Final concurrency level at end of run (may differ from initial if
    /// adaptive concurrency adjusted it). Only present when adaptive
    /// concurrency is enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_concurrency: Option<usize>,
    /// Number of rate-limit signals (HTTP 429 / UC_REQUEST_LIMIT_EXCEEDED)
    /// that triggered concurrency reduction. Only present when adaptive
    /// concurrency is enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limits_detected: Option<u64>,
}

/// Whether the row-count anomaly detector evaluated one table.
///
/// One entry per table in the run's batches, whatever happened. A consumer
/// reading [`RunOutput::anomalies`] alone cannot tell "the detector ran and
/// found nothing" from "the detector never ran": both are an empty list
/// (#1790). Dagster read the empty list as a pass, so a run with
/// `row_count = false` showed a green anomaly check for a detector that had
/// not run.
///
/// The detector runs only when row-count checks are on, the run has a state
/// store, the table's row count was measured, and its history could be read.
/// `not_evaluated_reason` names which of those was missing, because the
/// remedy differs: one is a config line, another is how the run was invoked.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AnomalyEvaluationOutput {
    /// Fully-qualified table the entry is about, the same key
    /// [`AnomalyOutput::table`] uses.
    pub table: String,
    /// Dagster-style asset key path (`[source_type, ...components, table]`),
    /// the same value [`MaterializationOutput::asset_key`] carries for this
    /// table. Added (#2073) so the Dagster Pipes emitter can report this
    /// verdict as a `report_asset_check` without re-deriving the mapping
    /// `batch_asset_keys` already has — the same reason
    /// [`TableCheckOutput::asset_key`] exists.
    pub asset_key: Vec<String>,
    /// `true` when the detector compared this table's count against its
    /// history. An anomaly, if any, is in [`RunOutput::anomalies`].
    pub evaluated: bool,
    /// Why the detector did not evaluate this table. Set exactly when
    /// `evaluated` is `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_evaluated_reason: Option<String>,
}

/// Row count anomaly detected by historical baseline comparison.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AnomalyOutput {
    pub table: String,
    /// Dagster-style asset key path, same convention as
    /// [`AnomalyEvaluationOutput::asset_key`] (#2073).
    pub asset_key: Vec<String>,
    pub current_count: u64,
    pub baseline_avg: f64,
    pub deviation_pct: f64,
    pub reason: String,
}

/// Coarse-grained failure classification for an entry on
/// [`RunOutput::errors`]. Lets orchestrators branch on the kind of
/// failure (retry, page someone, surface in the UI) without parsing the
/// free-form `error` string.
///
/// Variants partition the [`rocky_databricks::connector::ConnectorError`]
/// and [`rocky_snowflake::connector::ConnectorError`] spaces; `Unknown`
/// is the fallback for non-connector failures (drift, governance,
/// adapter-internal errors) where the error reached the output layer
/// already type-erased.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum FailureKind {
    /// TCP / TLS / DNS / connection-establishment failure.
    ConnectionFailed,
    /// Credentials rejected, token expired or otherwise invalid.
    AuthFailed,
    /// Warehouse rejected the SQL — syntax error, schema mismatch,
    /// missing permission, semantic analysis failure.
    QueryRejected,
    /// Retry-worthy failure — 5xx, network glitch, statement aborted by
    /// a transient warehouse condition.
    Transient,
    /// Rate limit hit or a configured budget cap (retry budget, circuit
    /// breaker, account-level quota).
    QuotaExceeded,
    /// Requested catalog / schema / table not present.
    NotFound,
    /// A model failed to compile (parse / type-check / contract
    /// diagnostic) before any SQL was issued — e.g. a `time_interval`
    /// model whose `time_column` is absent from its SELECT output
    /// (E020). The model never reached the warehouse; the run surfaces
    /// it as a failure instead of silently skipping it.
    CompileError,
    /// Fallback when the failure could not be classified — e.g. errors
    /// raised outside the connector layer that reach this struct
    /// type-erased through `anyhow::Error`.
    #[default]
    Unknown,
}

impl FailureKind {
    /// The label this kind has in JSON, for the run record.
    pub fn as_str(self) -> &'static str {
        match self {
            FailureKind::ConnectionFailed => "connection-failed",
            FailureKind::AuthFailed => "auth-failed",
            FailureKind::QueryRejected => "query-rejected",
            FailureKind::Transient => "transient",
            FailureKind::QuotaExceeded => "quota-exceeded",
            FailureKind::NotFound => "not-found",
            FailureKind::CompileError => "compile-error",
            FailureKind::Unknown => "unknown",
        }
    }
}

impl From<&rocky_databricks::connector::ConnectorError> for FailureKind {
    fn from(err: &rocky_databricks::connector::ConnectorError) -> Self {
        use rocky_databricks::connector::ConnectorError as E;
        match err {
            E::Auth(_) => FailureKind::AuthFailed,
            E::Http(e) => {
                if e.is_connect() {
                    FailureKind::ConnectionFailed
                } else if e.is_timeout() {
                    FailureKind::Transient
                } else {
                    FailureKind::ConnectionFailed
                }
            }
            E::StatementFailed { .. } => FailureKind::QueryRejected,
            // The submit did not answer by the deadline: the statement may
            // have been accepted, with no id to cancel. Not `Transient`: a
            // retry could run it twice (#2768).
            E::Timeout { .. } => FailureKind::Unknown,
            // The client stopped waiting while the statement may still run
            // (a cancel was sent first). Not `Transient`, for the same reason.
            E::Abandoned { .. } => FailureKind::Unknown,
            E::Canceled { .. } => FailureKind::Unknown,
            E::UnexpectedState { .. } => FailureKind::Unknown,
            E::ApiError { status, .. } => match status {
                401 | 403 => FailureKind::AuthFailed,
                404 => FailureKind::NotFound,
                429 => FailureKind::QuotaExceeded,
                500..=599 => FailureKind::Transient,
                _ => FailureKind::QueryRejected,
            },
            // A tripped breaker is a *budget cap* — sustained transient
            // pressure exhausted the retry budget — not a one-off
            // transient blip. Match the [`FailureKind::QuotaExceeded`]
            // doc-comment ("Rate limit hit or a configured budget cap
            // (retry budget, circuit breaker, account-level quota)")
            // and the Fivetran-side classification, so the dagster
            // handler (which keys on `failure_kind == quota-exceeded`)
            // can surface a retriable `dg.Failure` with the engine's
            // cooldown hint instead of treating it as a fail-fast
            // transient error.
            E::CircuitBreakerOpen { .. } => FailureKind::QuotaExceeded,
            E::RetryBudgetExhausted { .. } => FailureKind::QuotaExceeded,
            // Arrow-disposition path failures from `execute_sql_arrow`.
            // The statement landed but the result payload was either
            // empty (no chunks where we expected some) or undecodable
            // (IPC parse / `concat_batches` mismatch). Both are
            // adapter-side defects we can't retry past, so classify
            // as `QueryRejected` (the closest "warehouse handed back
            // something we can't use" bucket).
            E::NoArrowChunks { .. } | E::Arrow(_) => FailureKind::QueryRejected,
            E::IncompleteResult { .. } => FailureKind::Unknown,
            E::ResentAfterUnknown { last } => Self::from(&**last),
        }
    }
}

impl From<&rocky_snowflake::connector::ConnectorError> for FailureKind {
    fn from(err: &rocky_snowflake::connector::ConnectorError) -> Self {
        use rocky_snowflake::connector::ConnectorError as E;
        match err {
            E::Auth(_) => FailureKind::AuthFailed,
            E::Http(e) => {
                if e.is_connect() {
                    FailureKind::ConnectionFailed
                } else if e.is_timeout() {
                    FailureKind::Transient
                } else {
                    FailureKind::ConnectionFailed
                }
            }
            E::StatementFailed { .. } => FailureKind::QueryRejected,
            // See the databricks branch above.
            E::Timeout { .. } | E::Abandoned { .. } => FailureKind::Unknown,
            E::ApiError { status, .. } => match status {
                401 | 403 => FailureKind::AuthFailed,
                404 => FailureKind::NotFound,
                429 => FailureKind::QuotaExceeded,
                500..=599 => FailureKind::Transient,
                _ => FailureKind::QueryRejected,
            },
            // See the databricks branch above — breaker trips are
            // `QuotaExceeded` (budget cap), not `Transient`.
            E::CircuitBreakerOpen { .. } => FailureKind::QuotaExceeded,
            E::RetryBudgetExhausted { .. } => FailureKind::QuotaExceeded,
            E::IncompleteResult { .. } => FailureKind::Unknown,
            E::ResentAfterUnknown { last } => Self::from(&**last),
        }
    }
}

impl From<&rocky_trino::connector::TrinoError> for FailureKind {
    fn from(err: &rocky_trino::connector::TrinoError) -> Self {
        use rocky_trino::connector::TrinoError as E;
        match err {
            E::Auth(_) => Self::AuthFailed,
            E::Http(e) if e.is_timeout() => Self::Transient,
            E::Http(_) => Self::ConnectionFailed,
            E::HttpStatus { status, .. } => match status {
                401 | 403 => Self::AuthFailed,
                404 => Self::NotFound,
                429 => Self::QuotaExceeded,
                500..=599 => Self::Transient,
                _ => Self::QueryRejected,
            },
            E::QueryFailed { error_name, .. } => match error_name.as_str() {
                "TABLE_NOT_FOUND" => Self::NotFound,
                "NO_NODES_AVAILABLE"
                | "REMOTE_TASK_ERROR"
                | "REMOTE_TASK_MISMATCH"
                | "REMOTE_HOST_GONE"
                | "PAGE_TRANSPORT_ERROR"
                | "PAGE_TRANSPORT_TIMEOUT"
                | "SERVER_STARTING_UP"
                | "SERVER_SHUTTING_DOWN" => Self::Transient,
                _ => Self::QueryRejected,
            },
            // See the databricks branch: the query may still run (#2768).
            E::Timeout { .. } | E::Abandoned { .. } => Self::Unknown,
            E::MalformedResponse(_)
            | E::UntrustedNextUri { .. }
            | E::ArrowEncodingUnavailable
            | E::ArrowDecode(_) => Self::Unknown,
        }
    }
}

impl From<&rocky_postgres::PgError> for FailureKind {
    fn from(err: &rocky_postgres::PgError) -> Self {
        use rocky_postgres::PgError as E;
        if err.is_auth() {
            return Self::AuthFailed;
        }
        if err.is_missing_object() {
            return Self::NotFound;
        }
        match err {
            E::Config(_) | E::Tls(_) => Self::ConnectionFailed,
            // No SQLSTATE: the server never answered (DNS, refused, TLS).
            E::Connect { sqlstate: None, .. } => Self::ConnectionFailed,
            E::Connect { .. } | E::Query { .. } if err.is_transient() => Self::Transient,
            // 53xxx insufficient resources other than too-many-connections
            // (disk full, out of memory) and 54xxx program limits.
            E::Query { sqlstate, .. } if sqlstate.starts_with("53") => Self::QuotaExceeded,
            E::Connect { .. } => Self::ConnectionFailed,
            E::Query { .. } => Self::QueryRejected,
            E::Transport(_) | E::Timeout { .. } => Self::Transient,
            E::NotFound { .. } => Self::NotFound,
        }
    }
}

impl From<&rocky_bigquery::connector::BigQueryError> for FailureKind {
    fn from(err: &rocky_bigquery::connector::BigQueryError) -> Self {
        type E = rocky_bigquery::connector::BigQueryError;
        match err {
            E::Auth(_) => Self::AuthFailed,
            E::Http(e) if e.is_timeout() => Self::Transient,
            E::Http(_) => Self::ConnectionFailed,
            E::ApiError { status, .. } => match status
                .split_whitespace()
                .next()
                .and_then(|code| code.parse::<u16>().ok())
            {
                Some(401 | 403) => Self::AuthFailed,
                Some(404) => Self::NotFound,
                Some(429) => Self::QuotaExceeded,
                Some(500..=599) => Self::Transient,
                Some(_) => Self::QueryRejected,
                None => Self::Unknown,
            },
            E::TableNotFound { .. } => Self::NotFound,
            E::JobError { .. } | E::LoadJobError { .. } => Self::QueryRejected,
            // See the databricks branch: the job may still run (#2768).
            // `ResultLost`: the job succeeded but its result was lost, so its
            // outcome is unknown to Rocky and it must not be retried.
            E::Timeout { .. } | E::Abandoned { .. } | E::NoJobReference | E::ResultLost { .. } => {
                Self::Unknown
            }
            E::RetryBudgetExhausted { .. } => Self::QuotaExceeded,
            E::StorageRead(_) => Self::Unknown,
            E::ResentAfterUnknown { last } => Self::from(&**last),
        }
    }
}

/// Extract the warehouse-reported cooldown (in whole seconds) from a
/// typed connector error, when the variant carries one. Populated only
/// for `CircuitBreakerOpen` against breakers configured with timed
/// half-open recovery (`retry.circuit_breaker_recovery_timeout_secs`);
/// every other variant returns `None`. Surfaces on
/// [`TableErrorOutput::cooldown_seconds`] so orchestrators can derive a
/// `retry_after` hint without re-parsing config — warehouse-side mirror
/// of the Fivetran `FailedSourceOutput.cooldown_seconds` path.
fn cooldown_from_databricks(err: &rocky_databricks::connector::ConnectorError) -> Option<u64> {
    use rocky_databricks::connector::ConnectorError as E;
    match err.last_attempt() {
        E::CircuitBreakerOpen {
            cooldown_seconds, ..
        } => *cooldown_seconds,
        _ => None,
    }
}

fn cooldown_from_snowflake(err: &rocky_snowflake::connector::ConnectorError) -> Option<u64> {
    use rocky_snowflake::connector::ConnectorError as E;
    match err.last_attempt() {
        E::CircuitBreakerOpen {
            cooldown_seconds, ..
        } => *cooldown_seconds,
        _ => None,
    }
}

/// Walk an `anyhow::Error`'s `chain()` looking for a typed
/// `ConnectorError` and classify it via [`FailureKind`]. Returns
/// [`FailureKind::Unknown`] when no recognised connector enum is reachable.
///
/// Production-path note: adapter calls go through one of two `Box<dyn
/// Error>` wrapper types — [`rocky_adapter_sdk::AdapterError`] (the
/// adapter-SDK trait boundary; used for e.g. Databricks volume / Snowflake
/// stage file staging) or [`rocky_core::traits::AdapterError`] (what every
/// `WarehouseAdapter` method, including the databricks/snowflake/trino/
/// bigquery `execute_statement*` path, actually returns) — and both
/// wrappers' `Error::source()` impl returns the *inner*'s source, so a bare
/// `chain()` walk skips past either wrapper straight to whatever the
/// `ConnectorError` carries (e.g. `reqwest::Error`) and never sees the
/// connector variant itself (#2064). To handle that, each cause is also
/// downcast to both wrapper types via [`probe_wrapped_adapter_cause`];
/// when matched, its inner error is probed for the typed `ConnectorError`.
///
/// Many existing call sites in `run.rs` still build their `anyhow`
/// errors via `anyhow::anyhow!("…{e}")`, which stringifies the
/// `AdapterError` and drops the type. Migrating those to `.context(…)`
/// is a separate, mechanical follow-up — the classifier is correct,
/// its reach grows as those sites are converted.
fn classify_cause(cause: &(dyn std::error::Error + 'static)) -> Option<FailureKind> {
    if let Some(e) = cause.downcast_ref::<rocky_databricks::connector::ConnectorError>() {
        return Some(e.into());
    }
    if let Some(e) = cause.downcast_ref::<rocky_snowflake::connector::ConnectorError>() {
        return Some(e.into());
    }
    if let Some(e) = cause.downcast_ref::<rocky_trino::connector::TrinoError>() {
        return Some(e.into());
    }
    if let Some(e) = cause.downcast_ref::<rocky_bigquery::connector::BigQueryError>() {
        return Some(e.into());
    }
    if let Some(e) = cause.downcast_ref::<rocky_postgres::PgError>() {
        return Some(e.into());
    }
    None
}

/// Probe a single error link for a typed warehouse connector error and
/// project it into both [`FailureKind`] and the optional cooldown hint.
/// Returns `Some((kind, cooldown))` on a match, `None` otherwise — used
/// by [`classify_anyhow_error_with_cooldown`] so a tripped warehouse
/// breaker surfaces its `recovery_timeout` on
/// [`TableErrorOutput::cooldown_seconds`] without re-walking the chain.
fn classify_cause_with_cooldown(
    cause: &(dyn std::error::Error + 'static),
) -> Option<(FailureKind, Option<u64>)> {
    if let Some(e) = cause.downcast_ref::<rocky_databricks::connector::ConnectorError>() {
        return Some((e.into(), cooldown_from_databricks(e)));
    }
    if let Some(e) = cause.downcast_ref::<rocky_snowflake::connector::ConnectorError>() {
        return Some((e.into(), cooldown_from_snowflake(e)));
    }
    if let Some(e) = cause.downcast_ref::<rocky_trino::connector::TrinoError>() {
        return Some((e.into(), None));
    }
    if let Some(e) = cause.downcast_ref::<rocky_bigquery::connector::BigQueryError>() {
        return Some((e.into(), None));
    }
    if let Some(e) = cause.downcast_ref::<rocky_postgres::PgError>() {
        return Some((e.into(), None));
    }
    None
}

/// Downcast a single chain link to whichever `AdapterError` wrapper type
/// Rocky's adapters use — [`rocky_adapter_sdk::AdapterError`] or
/// [`rocky_core::traits::AdapterError`] (#2064: warehouse adapters return
/// the latter, not the former the classifiers previously assumed) — and
/// walk from its `inner()` through `source()` the same way
/// [`classify_adapter_error_with_cooldown`] does. The caller's probe can
/// extract either a failure classification or a status from the same chain.
/// Returns `None` when no wrapper or matching inner cause is found.
fn probe_wrapped_adapter_cause<T>(
    cause: &(dyn std::error::Error + 'static),
    probe: impl Fn(&(dyn std::error::Error + 'static)) -> Option<T>,
) -> Option<T> {
    let inner: &(dyn std::error::Error + 'static) =
        if let Some(e) = cause.downcast_ref::<rocky_adapter_sdk::AdapterError>() {
            e.inner()
        } else {
            cause
                .downcast_ref::<rocky_core::traits::AdapterError>()?
                .inner()
        };
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(inner);
    while let Some(c) = cause {
        if let Some(value) = probe(c) {
            return Some(value);
        }
        cause = c.source();
    }
    None
}

pub fn classify_anyhow_error(err: &anyhow::Error) -> FailureKind {
    for cause in err.chain() {
        if let Some(kind) = classify_cause(cause) {
            return kind;
        }
        if let Some((kind, _)) = probe_wrapped_adapter_cause(cause, classify_cause_with_cooldown) {
            return kind;
        }
    }
    FailureKind::Unknown
}

/// Like [`classify_anyhow_error`], but also extracts the
/// engine-supplied cooldown hint when the typed connector variant
/// carries one (currently only warehouse `CircuitBreakerOpen` against a
/// breaker configured with `circuit_breaker_recovery_timeout_secs`).
/// Returns `(FailureKind, Option<u64>)`; the cooldown is the
/// warehouse-side analogue of `FailedSourceOutput.cooldown_seconds` and
/// feeds [`TableErrorOutput::cooldown_seconds`] so dagster-rocky can
/// project it onto a retriable `dg.Failure` without re-parsing
/// `rocky.toml`.
pub fn classify_anyhow_error_with_cooldown(err: &anyhow::Error) -> (FailureKind, Option<u64>) {
    for cause in err.chain() {
        if let Some(pair) = classify_cause_with_cooldown(cause) {
            return pair;
        }
        if let Some(pair) = probe_wrapped_adapter_cause(cause, classify_cause_with_cooldown) {
            return pair;
        }
    }
    (FailureKind::Unknown, None)
}

/// One chain link's answer to [`statement_may_still_run`]: `Some` when the
/// link is a Databricks, Snowflake, BigQuery or Trino connector error, `None`
/// otherwise.
fn cause_may_still_run(cause: &(dyn std::error::Error + 'static)) -> Option<bool> {
    if let Some(e) = cause.downcast_ref::<rocky_databricks::connector::ConnectorError>() {
        return Some(e.may_still_run());
    }
    if let Some(e) = cause.downcast_ref::<rocky_snowflake::connector::ConnectorError>() {
        return Some(e.may_still_run());
    }
    if let Some(e) = cause.downcast_ref::<rocky_bigquery::connector::BigQueryError>() {
        return Some(e.may_still_run());
    }
    if let Some(e) = cause.downcast_ref::<rocky_trino::connector::TrinoError>() {
        return Some(e.may_still_run());
    }
    None
}

/// Whether `err` carries a connector error that says its statement may still
/// run on the warehouse (a Databricks, Snowflake, BigQuery or Trino `Timeout`
/// or `Abandoned`, or a BigQuery `NoJobReference`), or that finished without
/// Rocky reading its result (a BigQuery `ResultLost`).
/// A caller must not resubmit that work: it could run twice (#2768).
///
/// Walks the chain the way [`classify_anyhow_error`] does, through both
/// `AdapterError` wrappers. The first connector error found decides.
/// `false` when the chain holds no connector error of those four adapters.
pub fn statement_may_still_run(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(answer) = cause_may_still_run(cause) {
            return answer;
        }
        if let Some(answer) = probe_wrapped_adapter_cause(cause, cause_may_still_run) {
            return answer;
        }
    }
    false
}

/// One chain link's answer to [`statement_outcome_unknown`]: `Some` when the
/// link is a connector error of one of the typed adapters, `None` otherwise.
fn cause_outcome_unknown(cause: &(dyn std::error::Error + 'static)) -> Option<bool> {
    if let Some(e) = cause.downcast_ref::<rocky_databricks::connector::ConnectorError>() {
        return Some(e.outcome_unknown());
    }
    if let Some(e) = cause.downcast_ref::<rocky_snowflake::connector::ConnectorError>() {
        return Some(e.outcome_unknown());
    }
    if let Some(e) = cause.downcast_ref::<rocky_bigquery::connector::BigQueryError>() {
        return Some(e.outcome_unknown());
    }
    if let Some(e) = cause.downcast_ref::<rocky_postgres::connector::PgError>() {
        return Some(e.outcome_unknown());
    }
    if let Some(e) = cause.downcast_ref::<rocky_clickhouse::connector::ChError>() {
        return Some(e.outcome_unknown());
    }
    if let Some(e) = cause.downcast_ref::<rocky_spark::connector::SparkError>() {
        return Some(e.outcome_unknown());
    }
    if let Some(e) = cause.downcast_ref::<rocky_sqlserver::connector::SqlServerError>() {
        return Some(e.outcome_unknown());
    }
    // A transport error that failed to connect never reached Trino. The
    // client does not send a Trino submit again.
    if let Some(e) = cause.downcast_ref::<rocky_trino::connector::TrinoError>() {
        use rocky_trino::connector::TrinoError as E;
        return Some(match e {
            E::Http(e) => !e.is_connect(),
            E::HttpStatus { status, .. } => (500..=599).contains(status),
            E::MalformedResponse(_)
            | E::UntrustedNextUri { .. }
            | E::ArrowEncodingUnavailable
            | E::ArrowDecode(_) => true,
            E::Timeout { .. } | E::Abandoned { .. } => true,
            E::Auth(_) | E::QueryFailed { .. } => false,
        });
    }
    None
}

/// Whether `err`, returned by a statement that writes, leaves unknown whether
/// the warehouse applied the write (#2800).
///
/// `true` for a connector error that may follow a submit the warehouse
/// accepted: a 5xx after the connector's own resends, a transport error other
/// than a failed connect, a run-level retry budget spent on such an error, a
/// result Rocky could not read, and every error [`statement_may_still_run`]
/// accepts. `false` for an answer that the write did not apply (the warehouse
/// rejected or failed the statement, a 4xx, a failed connect, an open breaker,
/// an auth failure), and when the chain holds no connector error of the typed
/// adapters.
///
/// Walks the chain the way [`statement_may_still_run`] does.
pub fn statement_outcome_unknown(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(answer) = cause_outcome_unknown(cause) {
            return answer;
        }
        if let Some(answer) = probe_wrapped_adapter_cause(cause, cause_outcome_unknown) {
            return answer;
        }
    }
    false
}

/// [`classify_anyhow_error_with_cooldown`] for a bare
/// [`rocky_core::traits::AdapterError`], as `WarehouseAdapter` methods return.
///
/// `rocky_core`'s `AdapterError::source()` returns its inner error's source,
/// skipping the inner error itself, so this starts at [`inner`] and walks
/// `source()` from there — the same walk [`probe_wrapped_adapter_cause`]
/// now runs on a *wrapped* `AdapterError` found inside an `anyhow::Error`
/// chain; this is the entry point for a caller holding the bare type
/// directly, with no `anyhow::Error` to walk.
///
/// [`inner`]: rocky_core::traits::AdapterError::inner
pub fn classify_adapter_error_with_cooldown(
    err: &rocky_core::traits::AdapterError,
) -> (FailureKind, Option<u64>) {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(err.inner());
    while let Some(c) = cause {
        if let Some(pair) = classify_cause_with_cooldown(c) {
            return pair;
        }
        cause = c.source();
    }
    (FailureKind::Unknown, None)
}

/// Recover the HTTP status from a single error link if it is a Databricks
/// or Snowflake `ConnectorError::ApiError`.
fn api_status_from_cause(cause: &(dyn std::error::Error + 'static)) -> Option<u16> {
    use rocky_databricks::connector::ConnectorError as Dbx;
    use rocky_snowflake::connector::ConnectorError as Sf;
    if let Some(Dbx::ApiError { status, .. }) = cause.downcast_ref::<Dbx>().map(Dbx::last_attempt) {
        return Some(*status);
    }
    if let Some(Sf::ApiError { status, .. }) = cause.downcast_ref::<Sf>().map(Sf::last_attempt) {
        return Some(*status);
    }
    None
}

/// Frame a warehouse error into an actionable, user-facing message when
/// it carries a recognised HTTP auth status.
///
/// Maps `403` and `401` (Databricks / Snowflake `ApiError`) to a concise
/// remediation hint, keeping the raw status + body out of the headline.
/// Returns `None` for any other failure (including BigQuery, which has no
/// typed `ApiError` status path) so the caller falls back to the raw
/// error string.
///
/// `target` is a human label for what was being accessed (a table ref or
/// adapter name), interpolated into the framed message.
fn frame_status(status: u16, target: &str) -> Option<String> {
    match status {
        403 => Some(format!(
            "permission denied on `{target}` (HTTP 403) — verify the adapter principal \
             has the required grants"
        )),
        401 => Some(
            "authentication rejected (HTTP 401) — the token or credential may be \
             expired or invalid"
                .to_string(),
        ),
        _ => None,
    }
}

/// Walk an `anyhow` error chain, including both adapter wrappers, for a
/// recognised warehouse auth status. See [`frame_status`].
pub fn frame_warehouse_anyhow_error(err: &anyhow::Error, target: &str) -> Option<String> {
    for cause in err.chain() {
        if let Some(status) = api_status_from_cause(cause) {
            return frame_status(status, target);
        }
        if let Some(status) = probe_wrapped_adapter_cause(cause, api_status_from_cause) {
            return frame_status(status, target);
        }
    }
    None
}

/// Frame a `rocky_core::traits::AdapterError` (the type returned by
/// `WarehouseAdapter::ping`) for a recognised warehouse auth status.
///
/// Probes the boxed `inner` error and its `source()` chain for a
/// Databricks / Snowflake `ConnectorError::ApiError`. See
/// [`frame_status`].
pub fn frame_warehouse_adapter_error(
    err: &rocky_core::traits::AdapterError,
    target: &str,
) -> Option<String> {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(err.inner());
    while let Some(c) = cause {
        if let Some(status) = api_status_from_cause(c) {
            return frame_status(status, target);
        }
        cause = c.source();
    }
    None
}

/// A model failure that reaches the run record but not the run's JSON. See
/// [`RunOutput::unreported_failures`].
#[derive(Debug)]
pub(crate) struct UnreportedFailure {
    pub model: String,
    pub error: String,
    pub failure_kind: FailureKind,
}

/// Error from a table that failed during parallel processing.
#[derive(Debug, Serialize, JsonSchema)]
pub struct TableErrorOutput {
    pub asset_key: Vec<String>,
    pub error: String,
    /// Coarse classification of the failure so orchestrators can branch
    /// on kind (retry, page, surface) without parsing `error`. Defaults
    /// to [`FailureKind::Unknown`] for errors that reached the output
    /// layer type-erased.
    #[serde(default)]
    pub failure_kind: FailureKind,
    /// Backoff hint in whole seconds. Populated by adapters whose
    /// failure mode carries a known cooldown — currently only the
    /// Databricks and Snowflake warehouse adapters when their shared
    /// circuit breaker trips (and the breaker was configured with
    /// `retry.circuit_breaker_recovery_timeout_secs`). Orchestrators
    /// (Dagster, etc.) use it as a `retry_after` hint when scheduling
    /// a delayed re-run. Mirrors the source-side shape on
    /// [`FailedSourceOutput::cooldown_seconds`]. Absent for failure
    /// classes without an engine-supplied hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_seconds: Option<u64>,
}

/// A table that the discovery adapter reported but that is missing from
/// the source warehouse, so the run skipped it. Tracked separately from
/// `errors` because it is not a runtime failure — the row never made it
/// past the pre-flight existence check.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ExcludedTableOutput {
    /// Dagster-style asset key path (`[source_type, ...components, table]`).
    pub asset_key: Vec<String>,
    /// Source schema the table was expected to live in.
    pub source_schema: String,
    /// Bare table name as reported by the discovery adapter.
    pub table_name: String,
    /// Why the table was excluded. Currently always
    /// `"missing_from_source"` but kept as a free-form field so future
    /// causes (disabled, sync_paused, ...) can be added without a
    /// schema break.
    pub reason: String,
}

/// A source the discovery adapter attempted to fetch metadata for and failed.
///
/// Surfaced on `DiscoverOutput.failed_sources` so downstream consumers can
/// distinguish a transient fetch failure from a deletion when diffing
/// successive discover snapshots (FR-014).
#[derive(Debug, Serialize, JsonSchema)]
pub struct FailedSourceOutput {
    /// Adapter-side identifier for the source (e.g. Fivetran connector_id).
    pub id: String,
    /// Source schema name the adapter would have written into.
    pub schema: String,
    /// Adapter type (`"fivetran"`, `"airbyte"`, `"iceberg"`, ...).
    pub source_type: String,
    /// Coarse error class so consumers can branch without parsing the
    /// `message`. One of `"transient"` / `"timeout"` / `"rate_limit"` /
    /// `"auth"` / `"unknown"`.
    pub error_class: String,
    /// Human-readable error from the adapter — for logs / debugging only.
    /// Don't pattern-match on this; use `error_class` for branching.
    pub message: String,
    /// Backoff hint in whole seconds. Populated by adapters whose
    /// failure mode carries a known cooldown — currently only the
    /// Fivetran adapter when its shared circuit breaker trips.
    /// Orchestrators use it as a `retry_after` hint when scheduling a
    /// delayed re-discover. Absent for failure classes without an
    /// engine-supplied hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_seconds: Option<u64>,
}

impl FailedSourceOutput {
    /// Project a `rocky_core` `FailedSource` into the wire shape.
    pub fn from_engine(failed: rocky_core::source::FailedSource) -> Self {
        Self {
            id: failed.id,
            schema: failed.schema,
            source_type: failed.source_type,
            error_class: failed.error_class.to_string(),
            message: failed.message,
            cooldown_seconds: failed.cooldown_seconds,
        }
    }
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct MaterializationOutput {
    pub asset_key: Vec<String>,
    /// Operator-visible actions taken while materializing this model.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    pub rows_copied: Option<u64>,
    pub duration_ms: u64,
    /// Wall-clock timestamp captured at the moment the engine began
    /// executing this model. Used by `RunOutput::to_run_record` to
    /// build accurate per-model windows on the persisted
    /// `ModelExecution` — replaces the prior lossy reconstruction
    /// (`finished_at - duration`) that mis-ordered parallel runs.
    /// `finished_at` is derived as `started_at + duration_ms`; keeping
    /// one source of truth avoids drift between the two.
    pub started_at: DateTime<Utc>,
    pub metadata: MaterializationMetadata,
    /// Partition window this materialization targeted, present only when
    /// the model's strategy is `time_interval`. `None` for unpartitioned
    /// strategies (full_refresh, incremental, merge).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<PartitionInfo>,
    /// Observed dollar cost of this materialization, computed post-hoc
    /// from the adapter-appropriate formula (duration × DBU rate for
    /// Databricks/Snowflake, bytes × $/TB for BigQuery, zero for
    /// DuckDB). `None` when the warehouse type isn't billed or the
    /// adapter didn't report the inputs the formula needs. Populated by
    /// the run finalizer via
    /// `rocky_core::cost::compute_observed_cost_usd`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Adapter-reported bytes figure used for cost accounting, summed
    /// across all statements executed for this materialization. This
    /// is the *billing-relevant* number per adapter, not literal scan
    /// volume — so anyone comparing this to a warehouse console should
    /// know which column lines up.
    ///
    /// - **BigQuery:** `statistics.query.totalBytesBilled` (with the
    ///   10 MB per-query minimum already applied) — matches the
    ///   BigQuery console's "Bytes billed" field, **not** "Bytes
    ///   processed". Fed straight into
    ///   [`rocky_core::cost::compute_observed_cost_usd`] to produce
    ///   `cost_usd`.
    /// - **Databricks:** when populated, byte count from the
    ///   statement-execution manifest (`total_byte_count`); `None`
    ///   today until the manifest plumbing lands.
    /// - **Snowflake:** `None` — deferred by design (QUERY_HISTORY
    ///   round-trip cost; Snowflake cost is duration × DBU, not
    ///   bytes-driven).
    /// - **DuckDB:** `None` — no billed-bytes concept.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_scanned: Option<u64>,
    /// Adapter-reported bytes-written figure, summed across all
    /// statements. Currently `None` on every adapter — BigQuery doesn't
    /// expose a bytes-written figure for query jobs, and the Databricks
    /// / Snowflake paths haven't wired it yet. Reserved so a future
    /// release can populate it without a schema break.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_written: Option<u64>,
    /// Bytes the statements moved out of the warehouse's region, summed
    /// over the statements that reported it. No adapter reports it yet, so
    /// it is absent today. `bytes_scanned` and `bytes_written` are not
    /// egress. Carried onto the run record for `rocky cost --month`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_bytes: Option<u64>,
    /// Tenant this materialization is attributed to, taken from the
    /// discover-time schema-pattern `{tenant}` component. Present only
    /// for replication pipelines whose schema pattern declares a
    /// `{tenant}` placeholder; transformation / `time_interval` models
    /// and non-tenant patterns leave it `None`. Carried onto the
    /// persisted `rocky_core::state::ModelExecution` by
    /// [`RunOutput::to_run_record`] so `rocky cost --by tenant` can roll
    /// per-model cost up to a tenant dimension. Omitted from JSON when
    /// `None` so non-tenant outputs stay byte-identical.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// Warehouse-side job identifiers for the SQL statements rocky
    /// issued to materialize this output. Populated for adapters whose
    /// REST API surfaces a job reference per statement (BigQuery
    /// today via `jobReference.jobId`).
    ///
    /// Useful for cross-checking rocky's reported figures against the
    /// warehouse's own statistics — e.g., feeding a job ID into
    /// `bq show -j <id>` and comparing `totalBytesBilled` to
    /// [`Self::bytes_scanned`]. Empty `Vec` for adapters that don't
    /// surface a job concept (DuckDB) or haven't wired it yet
    /// (Databricks, Snowflake).
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub job_ids: Vec<String>,
    /// The classified-retry attempt trail for this materialization: one
    /// [`AttemptRecord`](rocky_core::state::AttemptRecord) per try. Empty
    /// (and omitted from JSON) for a clean first-try success — the run loop
    /// only stamps a trail once a retry actually happened, so a non-retried
    /// build's output stays byte-identical to before this layer shipped.
    /// [`RunOutput::to_run_record`] copies this verbatim onto the persisted
    /// `ModelExecution.attempts` — one attempt type on both the wire and the
    /// state record.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub attempts: Vec<rocky_core::state::AttemptRecord>,
    /// State-internal skip-gate outputs, co-located with the model they
    /// describe so [`RunOutput::to_run_record`] can copy them onto the
    /// persisted `ModelExecution` without a second name-keyed map. Stamped
    /// by the `--skip-unchanged` gate after a successful build; `None` when
    /// the gate is off or the model was not skip-eligible.
    ///
    /// Never serialized and never part of the JSON schema (via
    /// `#[serde(skip)]` and `#[schemars(skip)]`) — mirrors the
    /// `name_declared` internal-field pattern on `ModelConfig`. Keeps the
    /// skip-gate state out of every `*Output` codegen surface.
    #[serde(skip)]
    #[schemars(skip)]
    pub skip_internal: Option<ModelSkipState>,
    /// State-internal recipe-identity slice (`recipe_hash` + `env_hash` +
    /// scheme), co-located with the model so [`RunOutput::to_run_record`] can
    /// stamp it onto the persisted `ModelExecution`. Computed at the per-model
    /// execution site; `None` keeps default behavior byte-identical for any
    /// path that has not (yet) been wired to compute it.
    ///
    /// Never serialized and never part of the JSON schema (via `#[serde(skip)]`
    /// and `#[schemars(skip)]`) — same pattern as [`Self::skip_internal`].
    #[serde(skip)]
    #[schemars(skip)]
    pub recipe_identity: Option<RecipeIdentityInternal>,
    /// State-internal record of the model and table this materialization
    /// wrote, stamped onto the persisted
    /// [`rocky_core::state::ModelExecution::output_target`] by
    /// [`RunOutput::to_run_record`]. Set on the transformation-model paths;
    /// `None` on replication copies. Read back by `rocky run --defer
    /// --defer-state`.
    ///
    /// Never serialized and never part of the JSON schema — same pattern as
    /// [`Self::recipe_identity`].
    #[serde(skip)]
    #[schemars(skip)]
    pub output_target: Option<rocky_core::state::RecordedTarget>,
    /// State-internal per-output-column content hashes, co-located with the
    /// model so [`RunOutput::to_run_record`] can stamp them onto the persisted
    /// `ModelExecution.output_column_hashes`. Populated only by the
    /// content-addressed runner on a genuine unpartitioned build; `None`
    /// everywhere else (every non-content-addressed path, reuse, partitioned).
    ///
    /// Never serialized and never part of the JSON schema (via `#[serde(skip)]`
    /// and `#[schemars(skip)]`) — same pattern as [`Self::recipe_identity`].
    #[serde(skip)]
    #[schemars(skip)]
    pub output_column_hashes: Option<Vec<rocky_core::state::ColumnHash>>,
    /// State-internal consumer-side per-column baseline for this model, carried
    /// so [`RunOutput::to_run_record`] can route it onto the persisted
    /// [`rocky_core::state::ModelExecution::upstream_freshness`] as
    /// [`UpstreamSig`](rocky_core::state::UpstreamSig) entries whose
    /// `consumed_column_hashes` record what this model consumed from each
    /// upstream at build time. Populated only by the content-addressed runner
    /// on a genuine build whose consumed-column set is provably complete;
    /// `None` everywhere else. Consumer-side and local (Fork 2), never
    /// producer-now-vs-prior; captured only, nothing consults it yet.
    ///
    /// Never serialized and never part of the JSON schema (via `#[serde(skip)]`
    /// and `#[schemars(skip)]`) — same pattern as [`Self::output_column_hashes`].
    #[serde(skip)]
    #[schemars(skip)]
    pub consumed_column_baseline: Option<Vec<rocky_core::state::UpstreamSig>>,
    /// State-internal version identity of the output this materialization
    /// wrote (RV1-P1b), stamped at the execution site right after the write.
    /// [`RunOutput::to_run_record`] copies it onto the persisted
    /// [`rocky_core::state::ModelExecution::output_version`].
    ///
    /// Never serialized and never part of the JSON schema (via `#[serde(skip)]`
    /// and `#[schemars(skip)]`) — same pattern as [`Self::output_column_hashes`].
    /// RV1-P2 decides the public shape.
    #[serde(skip)]
    #[schemars(skip)]
    pub output_version: Option<rocky_core::state::OutputVersion>,
    /// The bytes the output table stores, measured in one batch after the
    /// run's last model (`run_stored_bytes::PendingStoredBytes`). `None` is
    /// unknown. [`RunOutput::to_run_record`]
    /// copies it onto the persisted
    /// [`rocky_core::state::ModelExecution::stored_bytes`]; `rocky cost`
    /// shows it.
    ///
    /// Never serialized and never part of the JSON schema (via `#[serde(skip)]`
    /// and `#[schemars(skip)]`), so the `rocky run` output is unchanged.
    #[serde(skip)]
    #[schemars(skip)]
    pub stored_bytes: Option<rocky_core::state::StoredBytes>,
    /// The product volume check on this output, when a product declares
    /// `[product.output.volume]` for the model and this was a production
    /// build. Absent otherwise. A `time_interval` model carries one on each
    /// partition this run wrote, judging that partition's rows. That includes
    /// partitions written in a run where another partition failed to run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<VolumeCheckOutput>,
    /// State-internal facts about this build's write that the volume check
    /// needs (the count before the write, the rows the warehouse reported).
    /// Set by the plain transformation path; `None` everywhere else.
    ///
    /// Never serialized and never part of the JSON schema — same pattern as
    /// [`Self::stored_bytes`].
    #[serde(skip)]
    #[schemars(skip)]
    pub write_evidence: Option<WriteEvidence>,
    /// What this build read from each upstream table, measured from the
    /// DuckDB query profile. Each read carries the rows scanned, the columns
    /// read and an estimated byte count (`est_bytes`, fixed-width columns
    /// only). Scans that name no table (a file, a table function) are counted
    /// in `unattributed_scans`.
    ///
    /// Absent when nothing was measured: a non-DuckDB adapter, a shadow,
    /// branch or backfill run, a snapshot or time-interval model, or a
    /// profile that could not be read. Absent never means zero reads.
    /// [`RunOutput::to_run_record`] copies it onto the persisted
    /// [`rocky_core::state::ModelExecution::upstream_reads`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_reads: Option<rocky_core::state::UpstreamReads>,
}

/// What one build's write left behind for the product volume check, taken
/// by the plain transformation path. State-internal: never serialized.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteEvidence {
    /// The build created the table or replaced all of it (a first-run
    /// bootstrap, `--full-refresh`, a full-refresh strategy), so every row
    /// in it is this build's.
    pub created_or_replaced: bool,
    /// `SELECT COUNT(*)` on the table right before the write, taken only
    /// when a `rows_added` volume needs it. `Err` is why the count failed.
    pub rows_before: Option<Result<u64, String>>,
    /// The rows the warehouse reported the build's one strategy statement
    /// changed (the INSERT or the MERGE). `None` when no statement ran, more
    /// than one did, or the one did not report.
    pub rows_reported: Option<u64>,
}

/// The row count `rocky run` took on a product output after its build,
/// judged against the product's `[product.output.volume]`.
///
/// What is counted depends on the output model's strategy; `basis` says
/// which (`total_rows`, `rows_added`, `rows_touched`, `partition_rows`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct VolumeCheckOutput {
    /// The product that declares the range.
    pub product: String,
    /// The Rocky model counted: the product's output model.
    pub model: String,
    /// What `row_count` counts: `total_rows` (the whole table, for a
    /// full-refresh output), `rows_added` (the rows this run appended,
    /// for an incremental output), `rows_touched` (the rows this run's
    /// MERGE inserted or updated, matched rows included even when their
    /// values did not change, for a merge output or an incremental one with
    /// a `unique_key`), or `partition_rows` (the rows in this partition, for
    /// a time-interval output, which is judged one partition at a time).
    /// Absent when
    /// the strategy is not counted (`volume-strategy-unsupported`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basis: Option<rocky_core::product::spec::VolumeBasis>,
    /// The count judged, on `basis`. Absent when no count was taken or it
    /// could not be read (`verdict = "not_evaluated"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// The declared `min_rows` (inclusive), when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rows: Option<u64>,
    /// The declared `max_rows` (inclusive), when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<u64>,
    /// The declared severity: `warning` (the default) or `error`.
    pub severity: rocky_core::product::spec::VolumeSeverity,
    /// `in_range`, `below_min`, `above_max`, or `not_evaluated`.
    /// `not_evaluated` is never a failure.
    pub verdict: rocky_core::product::spec::VolumeVerdict,
    /// Why the verdict is `not_evaluated`, or what an out-of-range count
    /// means for the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// True when an open volume breach, from this run or an earlier one,
    /// holds the model failed (#2581). The count itself may be in range. The
    /// model stays failed until the breached rows are rebuilt or the breach
    /// is cleared with `rocky product clear-breach`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub held_by_open_breach: bool,
}

/// One source row count `rocky run` took when a production run started,
/// judged against a product's `[[product.source.volume]]` range.
///
/// The count is the source table's total rows before the run writes
/// anything (`SELECT COUNT(*)`), not the rows the build reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SourceVolumeCheckOutput {
    /// The product that declares the range.
    pub product: String,
    /// The product's output model: the model an `error` breach refuses.
    pub model: String,
    /// The source table, as the spec lists it.
    pub table: String,
    /// The table's total rows at run start. Absent when no count was taken
    /// or it could not be read (`verdict = "not_evaluated"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// The declared `min_rows` (inclusive), when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rows: Option<u64>,
    /// The declared `max_rows` (inclusive), when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<u64>,
    /// The declared severity: `warning` (the default) or `error`.
    pub severity: rocky_core::product::spec::VolumeSeverity,
    /// `in_range`, `below_min`, `above_max`, or `not_evaluated`. At
    /// `error`, an out-of-range count and a count that could not be taken
    /// both refuse the output model; a cancelled run refuses nothing.
    pub verdict: rocky_core::product::spec::VolumeVerdict,
    /// Why the verdict is `not_evaluated`, or what the breach did to the
    /// output model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl VolumeCheckOutput {
    /// The persisted twin of this check, for the run record. `partition` is
    /// the key of the partition it judged, for a `time_interval` model.
    pub fn to_record(&self, partition: Option<String>) -> rocky_core::state::OutputVolumeRecord {
        rocky_core::state::OutputVolumeRecord {
            product: self.product.clone(),
            model: self.model.clone(),
            partition,
            basis: self.basis,
            row_count: self.row_count,
            min_rows: self.min_rows,
            max_rows: self.max_rows,
            severity: self.severity,
            verdict: self.verdict,
            reason: self.reason.clone(),
        }
    }
}

impl SourceVolumeCheckOutput {
    /// The persisted twin of this row, for the run record.
    pub fn to_record(&self) -> rocky_core::state::SourceVolumeRecord {
        rocky_core::state::SourceVolumeRecord {
            product: self.product.clone(),
            model: self.model.clone(),
            table: self.table.clone(),
            row_count: self.row_count,
            min_rows: self.min_rows,
            max_rows: self.max_rows,
            severity: self.severity,
            verdict: self.verdict,
            reason: self.reason.clone(),
        }
    }
}

impl VolumeCheckOutput {
    /// True when this check marks its model failed: an out-of-range count
    /// at `error` severity.
    pub fn fails_the_model(&self) -> bool {
        self.severity == rocky_core::product::spec::VolumeSeverity::Error
            && self.verdict.is_out_of_range()
    }

    /// True when the run record marks this check's build failed: it breached
    /// at `error` itself, or an open breach holds the model failed.
    pub fn fails_the_build(&self) -> bool {
        self.fails_the_model() || self.held_by_open_breach
    }
}

/// State-internal skip-gate result for one materialized model, carried on
/// [`MaterializationOutput`] from the gate to `to_run_record`.
///
/// Best-effort optimization metadata only — not a result-equivalence proof.
#[derive(Debug, Clone)]
pub struct ModelSkipState {
    /// Cosmetic-invariant logic key for the built model (`None` when the
    /// model could not be canonicalised).
    pub skip_hash: Option<String>,
    /// Per-upstream freshness signatures observed for this build.
    pub upstream_freshness: Vec<rocky_core::state::UpstreamSig>,
}

/// State-internal recipe-identity slice for one materialized model, carried on
/// [`MaterializationOutput`] from the per-model execution site (where the typed
/// IR and the adapter are both in scope) to `to_run_record`, which stamps it —
/// together with the input side derived from [`ModelSkipState`] — onto the
/// persisted [`rocky_core::state::ModelExecution`].
///
/// Holds only the two hashes that need per-model / adapter context:
/// `recipe_hash` (the program identity, from the model's IR) and `env_hash`
/// (engine + adapter/dialect). The input side is recomputed in
/// `to_run_record` from the observed upstream signatures. Never serialized and
/// never part of the JSON schema — mirrors the `skip_internal` pattern.
#[derive(Debug, Clone)]
pub struct RecipeIdentityInternal {
    /// blake3 (hex) of the canonical `ModelIr` JSON —
    /// [`rocky_core::recipe_identity::recipe_hash`].
    pub recipe_hash: String,
    /// blake3 (hex) of the run's [`rocky_core::recipe_identity::EnvIdentity`].
    pub env_hash: String,
    /// The [`rocky_core::recipe_identity::HASH_SCHEME`] tag in force.
    pub hash_scheme: String,
}

/// Derive the persisted `(input_hash, input_proof_class)` for one materialized
/// model from its observed upstream freshness signatures.
///
/// The input side of the recipe-identity triple is populated only when this
/// run actually *observed* inputs — i.e. the `--skip-unchanged` gate ran and
/// recorded per-upstream watermark/rowcount signatures on
/// [`MaterializationOutput::skip_internal`]. Those observed signatures fold
/// into an [`rocky_core::recipe_identity::UpstreamIdentity::Watermark`] set,
/// yielding a `"heuristic"` (weak) input hash — honest about attesting
/// freshness, not byte-identity.
///
/// Returns `(None, None)` on the default run path (no gate, no observed
/// inputs), on a non-canonicalisable model (`skip_hash` absent), or when no
/// upstream signatures were captured. A bare "no upstreams" hash is
/// deliberately *not* fabricated: the declared inputs already live inside
/// `recipe_hash`, so an empty-upstream input hash would add nothing and would
/// misleadingly read as a strong claim.
/// Compute the per-model recipe-identity carrier (`recipe_hash` + `env_hash` +
/// scheme) at a model's execution site, where the typed IR and the warehouse
/// adapter are both in scope.
///
/// `recipe_hash` is the program identity (canonical `ModelIr` JSON); `env_hash`
/// folds the engine version and the `adapter_name` (the dialect identity, e.g.
/// `WarehouseAdapter::dialect().name()`), never the hostname. The input side of
/// the triple is derived later, in [`RunOutput::to_run_record`], from the
/// observed upstream signatures — see [`derive_input_identity`].
///
/// For a `time_interval` model, pass the **static** IR (`window = None`) so the
/// recipe hash is partition-invariant. It holds the model's surrogate keys.
pub(crate) fn recipe_identity_internal(
    model_ir: &rocky_ir::ModelIr,
    adapter_name: &str,
) -> RecipeIdentityInternal {
    let recipe_hash = rocky_core::recipe_identity::recipe_hash(model_ir)
        .to_hex()
        .to_string();
    let env = rocky_core::recipe_identity::EnvIdentity {
        engine_version: env!("CARGO_PKG_VERSION").to_string(),
        adapter: adapter_name.to_string(),
        exec_config: std::collections::BTreeMap::new(),
    };
    let env_hash = rocky_core::recipe_identity::env_hash(&env)
        .to_hex()
        .to_string();
    RecipeIdentityInternal {
        recipe_hash,
        env_hash,
        hash_scheme: rocky_core::recipe_identity::HASH_SCHEME.to_string(),
    }
}

fn derive_input_identity(mat: &MaterializationOutput) -> (Option<String>, Option<String>) {
    let Some(skip) = mat.skip_internal.as_ref() else {
        return (None, None);
    };
    let Some(skip_hash) = skip.skip_hash.as_deref() else {
        return (None, None);
    };
    if skip.upstream_freshness.is_empty() {
        return (None, None);
    }
    let upstreams: Vec<rocky_core::recipe_identity::UpstreamIdentity> = skip
        .upstream_freshness
        .iter()
        .map(
            |sig| rocky_core::recipe_identity::UpstreamIdentity::Watermark {
                upstream_key: sig.upstream_key.clone(),
                max_ts: sig.max_ts.map(|ts| ts.to_rfc3339()),
                row_count: sig.row_count,
            },
        )
        .collect();
    let target_identity = mat.asset_key.join(".");
    let input_hash =
        rocky_core::recipe_identity::compute_input_hash(skip_hash, &target_identity, &upstreams)
            .to_hex()
            .to_string();
    let proof_class = rocky_core::recipe_identity::proof_class_for(&upstreams)
        .as_str()
        .to_string();
    (Some(input_hash), Some(proof_class))
}

/// Build the `recipe_manifest.*` warehouse-metadata key-value set for one
/// materialized model, ready to hand to
/// [`GovernanceAdapter::write_recipe_manifest`](rocky_core::traits::GovernanceAdapter::write_recipe_manifest).
///
/// This is the **engine → manifest** name mapping applied at write time. It
/// reads the recipe-identity triple stamped on
/// [`MaterializationOutput::recipe_identity`] (never recomputing it) and folds
/// in the manifest carrier fields, keying each under
/// [`RECIPE_MANIFEST_TBLPROP_PREFIX`](rocky_core::catalog::RECIPE_MANIFEST_TBLPROP_PREFIX):
///
/// | manifest field | `recipe_manifest.*` key | source |
/// |---|---|---|
/// | `manifest_version` | `manifest_version` | constant `"0.1"` |
/// | `hash_scheme` | `hash_scheme` | `recipe_identity.hash_scheme` |
/// | `program_hash` | `program_hash` | `recipe_identity.recipe_hash` |
/// | `env_hash` | `env_hash` | `recipe_identity.env_hash` |
/// | `inputs_hash` | `inputs_hash` | `derive_input_identity` (omitted when `None`) |
/// | `inputs_proof_class` | `inputs_proof_class` | `derive_input_identity` (travels with `inputs_hash`) |
/// | `producer.name` | `producer.name` | constant `"rocky"` |
/// | `producer.version` | `producer.version` | `engine_version` |
/// | `subject.model` | `subject.model` | last segment of `asset_key` |
/// | `subject.run_id` | `subject.run_id` | `run_id` |
/// | `subject.status` | `subject.status` | `"success"` (a materialized model succeeded) |
///
/// The `inputs_hash` / `inputs_proof_class` pair is written **both or
/// neither** — the manifest spec's honesty invariant. On a default
/// (non-`--skip-unchanged`, non-reuse) run neither is present, matching a
/// managed Databricks run that observes no content-hashed inputs.
///
/// Returns `None` when the materialization carries no recipe-identity (a path
/// that did not stamp it) or has no `asset_key` to name the subject — the
/// caller then skips the write for that model.
pub(crate) fn recipe_manifest_properties(
    mat: &MaterializationOutput,
    run_id: &str,
    engine_version: &str,
) -> Option<std::collections::BTreeMap<String, String>> {
    let identity = mat.recipe_identity.as_ref()?;
    let model = mat.asset_key.last()?;

    let prefix = rocky_core::catalog::RECIPE_MANIFEST_TBLPROP_PREFIX;
    let mut props = std::collections::BTreeMap::new();
    let mut put = |field: &str, value: String| {
        props.insert(format!("{prefix}{field}"), value);
    };

    put("manifest_version", "0.1".to_string());
    put("hash_scheme", identity.hash_scheme.clone());
    put("program_hash", identity.recipe_hash.clone());
    put("env_hash", identity.env_hash.clone());

    let (input_hash, proof_class) = derive_input_identity(mat);
    // Both-or-neither: the manifest spec's dependentRequired invariant.
    if let (Some(ih), Some(pc)) = (input_hash, proof_class) {
        put("inputs_hash", ih);
        put("inputs_proof_class", pc);
    }

    put("producer.name", "rocky".to_string());
    put("producer.version", engine_version.to_string());
    put("subject.model", model.clone());
    put("subject.run_id", run_id.to_string());
    put("subject.status", "success".to_string());

    Some(props)
}

/// The per-model build decision the engine made this run — what the
/// skip-gate and content-addressed reuse machinery actually decided.
///
/// Reporting-only: this never changes build behavior, it surfaces a decision
/// that otherwise only reaches the run log. See
/// [`RunOutput::model_decisions`] for when one is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum ModelDecision {
    /// The model was (re-)materialized this run — its SQL ran (or its
    /// content-addressed write executed).
    Build,
    /// The `--skip-unchanged` gate proved the model's logic and upstream
    /// data unchanged since the last successful build and skipped
    /// re-materialization.
    Skip,
    /// A content-addressed model pointed-to a prior run's already-written
    /// parquet via a zero-copy commit instead of executing its SQL.
    Reused,
}

impl ModelDecision {
    /// The token persisted on the run record. The same as the JSON form.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ModelDecision::Build => "build",
            ModelDecision::Skip => "skip",
            ModelDecision::Reused => "reused",
        }
    }
}

/// Persisted reason codes for decisions taken outside the skip gate. The gate's
/// own codes are [`crate::commands::skip_gate::GateReason::as_str`]. Stored in
/// the state store: never rename one.
pub(crate) mod decision_code {
    pub(crate) const CONSUMED_COLUMNS_UNCHANGED: &str = "consumed_columns_unchanged";
    pub(crate) const REUSED_PRIOR_BYTES: &str = "reused_prior_bytes";
    pub(crate) const NO_REUSABLE_RUN: &str = "no_reusable_run";
    pub(crate) const CONTENT_ADDRESSED: &str = "content_addressed";
    pub(crate) const TIME_INTERVAL: &str = "time_interval";
}

/// One per-model decision entry on [`RunOutput::model_decisions`].
///
/// Surfaces the skip/build/reuse verdict the engine reached for a single
/// transformation model, plus a short human-readable reason that mirrors the
/// gate's actual decision point (never re-derived — threaded from the
/// evaluation result). Orchestrators (Dagster) and the VS Code extension use
/// it to explain *why* a model ran, was skipped, or was reused.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ModelDecisionOutput {
    /// The model's name (matches the model entry in the project DAG).
    pub model: String,
    /// What the engine decided for this model.
    pub decision: ModelDecision,
    /// Short human-readable justification reflecting the exact decision the
    /// gate made (e.g. "logic and upstream data unchanged since last build",
    /// "not skip-eligible", "upstream data may have changed", "reused prior
    /// run's bytes (strong proof)").
    pub reason: String,
    /// Stable token for [`Self::reason`], persisted on the run record (#2759).
    /// Not part of this payload.
    #[serde(skip)]
    pub reason_code: &'static str,
    /// The prior run a `reused` model points to. Persisted, not in this payload.
    #[serde(skip)]
    pub reused_from_run_id: Option<String>,
}

/// What happened to one model in a transformation run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ModelRunStatus {
    /// The model was materialized this run.
    Built,
    /// The model's build or a post-write check failed, or it failed to compile.
    Failed,
    /// The model was not built on purpose. `reason` says why.
    Skipped,
    /// The run ended before the model started.
    NotStarted,
}

/// Why a model has status `skipped` or `not_started`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ModelRunStatusReason {
    /// The skip gate proved the model unchanged.
    Unchanged,
    /// A prior run's bytes were reused instead of running the SQL.
    Reused,
    /// An upstream model failed. `blocked_by` names it.
    UpstreamFailed,
    /// The run stopped (a fail-fast stop, or an interrupt) before this model.
    RunStopped,
    /// A freeze on the model's scope held it back.
    Frozen,
}

/// One per-model entry on [`RunOutput::model_statuses`].
///
/// A roll-up of the run's other fields. It never changes build behavior.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ModelRunStatusOutput {
    /// The model's name (matches the model entry in the project DAG).
    pub model: String,
    /// What happened to the model.
    pub status: ModelRunStatus,
    /// Why the model was skipped or not started. Omitted for `built` and
    /// `failed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<ModelRunStatusReason>,
    /// For `upstream_failed`: the failed or withheld upstream models that
    /// reach this one. Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_by: Vec<String>,
}

/// One `[[tests]]` outcome on [`RunOutput::test_results`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RunTestResultOutput {
    /// The model the test belongs to.
    pub model: String,
    /// The test type (`not_null`, `unique`, `accepted_values`, ...).
    pub test_type: String,
    /// The column the test checks, when it checks one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// `error` or `warning`. Only `error` can fail a model.
    pub severity: String,
    /// `pass`, `fail`, or `error` (the test query could not run).
    pub status: String,
    /// What the test found, or why it could not run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl From<&rocky_core::state::RunTestRecord> for RunTestResultOutput {
    fn from(r: &rocky_core::state::RunTestRecord) -> Self {
        Self {
            model: r.model.clone(),
            test_type: r.test_type.clone(),
            column: r.column.clone(),
            severity: r.severity.clone(),
            status: r.status.clone(),
            detail: r.detail.clone(),
        }
    }
}

impl From<&RunTestResultOutput> for rocky_core::state::RunTestRecord {
    fn from(r: &RunTestResultOutput) -> Self {
        Self {
            model: r.model.clone(),
            test_type: r.test_type.clone(),
            column: r.column.clone(),
            severity: r.severity.clone(),
            status: r.status.clone(),
            detail: r.detail.clone(),
        }
    }
}

/// One model withheld from a run because an upstream failed (or was itself
/// withheld) and failure-containment continued the disjoint subgraphs.
///
/// This is the blast radius of a failure — the run's `errors[]` name the root
/// cause(s). A withheld model was **not built** this run: its target was left
/// untouched (never rebuilt on a failed upstream's stale/missing output). This
/// is model-graph containment, distinct from the quality pipeline's row-level
/// `quarantine` surface.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ContainedModelOutput {
    /// The withheld model's name (matches the model entry in the project DAG).
    pub model: String,
    /// The failed-or-withheld upstream(s) that reach this model — its direct
    /// poisoned dependencies. The run's `errors[]` carry the root-cause detail.
    pub blocked_by: Vec<String>,
    /// Operator hint: resolve the named upstream failure(s), then re-run.
    pub unblock_hint: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct MaterializationMetadata {
    pub strategy: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watermark: Option<DateTime<Utc>>,
    /// Fully-qualified target table identifier in `catalog.schema.table`
    /// format. Useful for click-through links to the warehouse UI from
    /// the Dagster asset detail page. Always set when the materialization
    /// targets a known table.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_table_full_name: Option<String>,
    /// Short hash (16 hex chars) of the generated SQL string. Lets
    /// orchestrators detect "what changed?" between runs without
    /// diffing full SQL bodies. Computed via `xxh3_64` of the
    /// canonical SQL the engine sent to the warehouse.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql_hash: Option<String>,
    /// Number of columns in the materialized table's typed schema.
    /// Populated for derived models (where the compiler resolved a
    /// typed schema); `None` for source-replication tables that
    /// inherit their schema from upstream.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_count: Option<u64>,
    /// Compile time in milliseconds for the model that produced this
    /// materialization. Populated only for derived models. Mirrors
    /// the relevant slice of `PhaseTimings.total_ms`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compile_time_ms: Option<u64>,
}

/// Partition window information for a single `time_interval`
/// materialization.
///
/// `key` is the canonical Rocky partition key (e.g. `"2026-04-07"` for
/// daily; `"2026-04-07T13"` for hourly). `start` / `end` are the half-open
/// `[start, end)` window the SQL substituted for `@start_date` /
/// `@end_date`. `batched_with` lists any additional partition keys that
/// were merged into this batch when `batch_size > 1` — empty for the
/// default one-partition-per-statement case.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct PartitionInfo {
    pub key: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub batched_with: Vec<String>,
}

/// Per-model summary of `time_interval` partition execution.
///
/// One entry per partitioned model touched by the run. Lets dagster-rocky
/// (and other orchestrators) display per-model partition stats without
/// re-counting the per-partition `MaterializationOutput.partition` entries.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct PartitionSummary {
    pub model: String,
    pub partitions_planned: usize,
    pub partitions_succeeded: usize,
    pub partitions_failed: usize,
    /// Planned partitions that never started because a shutdown signal
    /// cancelled the run (#1606). A skipped partition has no state row, so
    /// `--missing` re-plans it. Counts plans, as the other fields do.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub partitions_skipped: usize,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TableCheckOutput {
    pub asset_key: Vec<String>,
    pub checks: Vec<CheckResult>,
}

/// Row-quarantine outcome for a single table processed by the quality
/// pipeline. Emitted when `[pipeline.x.checks.quarantine]` is enabled
/// and the table has at least one error-severity row-level assertion
/// that lowers to a boolean predicate.
///
/// Row counts are reported when the warehouse adapter supplies them.
/// Adapters that cannot count rows written by a `CREATE OR REPLACE
/// TABLE` leave the counts as `None`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct QuarantineOutput {
    /// Dagster-style asset key path
    /// (`[catalog, schema, table]`) of the source table the quarantine
    /// acted on.
    pub asset_key: Vec<String>,
    /// Quarantine mode that was applied. One of `"split"`, `"tag"`,
    /// `"drop"` (matches [`rocky_core::config::QuarantineMode`]).
    pub mode: String,
    /// Fully-qualified `catalog.schema.table` name of the `__valid`
    /// output table. Empty for `mode = "tag"` (source is rewritten in
    /// place).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub valid_table: String,
    /// Fully-qualified name of the `__quarantine` output table. Empty
    /// for `mode = "drop"` (failing rows discarded) and `mode = "tag"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub quarantine_table: String,
    /// Number of rows in the `__valid` output, when the adapter can
    /// report it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub valid_rows: Option<u64>,
    /// Number of rows in the `__quarantine` output, when the adapter
    /// can report it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quarantined_rows: Option<u64>,
    /// `true` when every quarantine statement executed successfully and,
    /// for `mode = "split"`, the intermediate label table was dropped.
    /// `false` also adds a failing `quarantine:execute` check, counts the
    /// table in `tables_failed` and itemises it in `errors`, so the run fails
    /// whatever `fail_on_error` says; inspect `error` for details.
    pub ok: bool,
    /// The first failing statement's role and error, if any. For
    /// `mode = "split"`, a failure to drop the intermediate label table is
    /// appended after it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PermissionSummary {
    pub grants_added: usize,
    pub grants_revoked: usize,
    pub catalogs_created: usize,
    pub schemas_created: usize,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DriftSummary {
    pub tables_checked: usize,
    pub tables_drifted: usize,
    pub actions_taken: Vec<DriftActionOutput>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DriftActionOutput {
    pub table: String,
    /// Dagster-style asset key path (`[source_type, ...components, table]`)
    /// for this table, the same value [`MaterializationOutput::asset_key`]
    /// carries. Added (#2073) so the Dagster Pipes emitter can report drift
    /// as a `report_asset_check` keyed on the asset, instead of passing
    /// `table` (a bare `catalog.schema.table` string, not a Dagster asset
    /// key) as the asset key.
    pub asset_key: Vec<String>,
    pub action: String,
    pub reason: String,
}

/// JSON output for `rocky plan`.
///
/// `statements` enumerates the warehouse SQL Rocky would emit. The three
/// `*_actions` collections are a parallel view of the control-plane
/// governance work `rocky run` would do *after* a successful DAG — the
/// classification / masking / retention reconcile pass. These never show
/// up as SQL; they fire through [`rocky_core::traits::GovernanceAdapter`]
/// methods (e.g. `apply_column_tags`, `apply_masking_policy`,
/// `apply_retention_policy`). Projects without any `[classification]`,
/// `[mask]`, or `retention` config get empty lists — the fields
/// `skip_serializing_if = Vec::is_empty`, so JSON consumers written
/// against the earlier shape are byte-stable.
///
/// ## Plan-persistence additions
///
/// `plan_id`, `plan_kind`, `created_at`, `models`, and `execution_layers`
/// are additive — all have `skip_serializing_if` so existing fixtures and
/// consumers that do not include a compile step remain byte-stable. When
/// `rocky plan` runs against a project with a `models/` directory, these
/// fields are populated and the plan is persisted to `.rocky/plans/`.
/// One model `rocky plan` left out of the preview, and why.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SkippedModel {
    /// The model's name, as declared in its sidecar.
    pub model: String,
    /// Why no statement was previewed for it.
    pub reason: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PlanOutput {
    pub version: String,
    pub command: String,
    pub filter: String,
    /// Environment name passed via `--env <name>`. Propagates to
    /// `mask_actions` so the preview resolves `[mask.<env>]` overrides
    /// on top of the workspace `[mask]` defaults. `None` when the flag
    /// is absent — preview resolves against defaults only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    pub statements: Vec<PlannedStatement>,
    /// Column-tag applications the governance reconciler would issue
    /// via `apply_column_tags`. One row per `(model, column, tag)`
    /// triple declared in a model sidecar's `[classification]` block.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub classification_actions: Vec<ClassificationAction>,
    /// Masking-policy applications the governance reconciler would
    /// issue via `apply_masking_policy`. One row per `(model, column,
    /// tag)` where the tag resolves to a strategy for the active env.
    /// Unresolved tags are intentionally omitted — `rocky compliance`
    /// is the diagnostic surface for that gap.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mask_actions: Vec<MaskAction>,
    /// Retention-policy applications the governance reconciler would
    /// issue via `apply_retention_policy`. One row per model whose
    /// sidecar declares `retention = "<N>[dy]"`. `warehouse_preview`
    /// shows the warehouse-native SQL that the current adapter would
    /// compile the policy to (Databricks / Snowflake); `None` on
    /// warehouses without a first-class retention knob.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retention_actions: Vec<RetentionAction>,
    /// Models excluded from the SQL preview or refused by compilation, with
    /// the reason for each. This includes SQL that needs a live warehouse to
    /// render, compiler errors, and `ephemeral` models, which are inlined into
    /// their consumers and render no statement of their own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<SkippedModel>,

    // ---- D-3 stage 2: pre-execution budget diagnostics ------------------
    //
    // E027 diagnostics emitted when `rocky plan` resolves real catalog
    // stats (via `DESCRIBE DETAIL` / Iceberg snapshot summary) and finds
    // a model whose projected cost exceeds its declared `[budget]`
    // ceiling. Empty when no models have a `[budget]` block, when no
    // real stats are available (non-Databricks / non-Iceberg adapters),
    // or when the project has no `models/` directory.
    //
    // A non-empty list does NOT by itself fail `rocky plan` — severity
    // follows the per-model `on_breach` policy (`warn` or `error`).
    // Callers that want strict pre-flight enforcement should check
    // `has_budget_errors` instead.
    /// Per-model E027 budget-exceeded diagnostics produced at plan time
    /// using real catalog statistics. Severity reflects the model's
    /// `on_breach` policy (`"warn"` or `"error"`). Empty when no
    /// ceiling was exceeded or no real stats were available.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub budget_diagnostics: Vec<Diagnostic>,
    /// `true` when at least one entry in `budget_diagnostics` has
    /// error-level severity (`on_breach = "error"`). Callers can use
    /// this flag to fail a pipeline-as-code check without inspecting
    /// individual diagnostic severities.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_budget_errors: bool,

    // ---- Phase 2 plan-spine fields (Cluster 3 B) ------------------------
    //
    // Populated when `rocky plan` compiles a `models/` directory and
    // persists a run plan. Absent for replication-only invocations and
    // projects without a `models/` directory, so existing consumers are
    // byte-stable.
    /// Full 64-char blake3 plan identifier. Present when the plan was
    /// persisted to `.rocky/plans/<plan_id>.json`. Apply with:
    /// `rocky apply <plan_id>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
    /// Plan kind wire name (`"run"`). Present when `plan_id` is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_kind: Option<String>,
    /// UTC timestamp when the plan was persisted. Present when `plan_id`
    /// is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    /// Qualified model names that will be executed by `rocky apply`. Empty
    /// for replication-only plans. Informational — re-derived at apply time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<String>,
    /// Execution layers (topological order) as a list-of-lists of model
    /// names. Models within a layer can execute concurrently. Informational —
    /// re-derived at apply time. Empty for replication-only plans.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub execution_layers: Vec<Vec<String>>,

    // ---- Semantic breaking-change verdict (decision-support) ------------
    //
    // Populated only when `rocky plan --semantic` runs AND a baseline
    // compile is available (the `--base` git ref's models compiled
    // cleanly alongside the working tree). The verdict is REPORTING-ONLY:
    // it never gates, skips, or alters which statements are planned, and
    // a `breaking` finding does not change the exit code. The hard gate
    // lives on `rocky plan promote`.
    //
    // `None` (omitted) on a default `rocky plan`, when `--semantic` is
    // absent, or when no baseline could be materialized — so existing
    // consumers and fixtures stay byte-stable.
    /// Semantic change-impact verdict from the typed-IR breaking-change
    /// classifier, surfaced as decision-support at plan time. Present only
    /// when `--semantic` ran with a usable baseline. See
    /// [`SemanticPlanVerdict`] — note its `caveat`: the classifier diffs
    /// OUTPUT SCHEMA only and is blind to schema-stable value changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breaking_verdict: Option<SemanticPlanVerdict>,

    // ---- Intent check (RV2-P1, experimental, report-only) ---------------
    /// Result of `rocky plan --intent <intent>`: one verdict per changed
    /// model. **Experimental.** Present only when `--intent` is set.
    /// REPORT-ONLY: it relaxes no gate and never changes the exit code. It
    /// lives on the output, not in the persisted plan, so it does not enter
    /// `plan_id`. See [`IntentCheckOutput`] and its `caveat`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent_check: Option<IntentCheckOutput>,

    // ---- Cost preview (report-only) -------------------------------------
    /// What applying this plan would rebuild and roughly cost, computed
    /// before any model runs. Present when the plan covers transformation
    /// models. Every figure is an estimate: see [`PlanCostPreview::source`].
    /// REPORT-ONLY: it never changes `models`, `skipped`, the budget fields,
    /// or the exit code, and it is not part of the persisted plan, so it does
    /// not enter `plan_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_preview: Option<PlanCostPreview>,

    // ---- First-run fills -------------------------------------------------
    /// The `time_interval` models whose first run fills from
    /// `first_partition` when this plan is applied: no partition is recorded
    /// for them in the state store, and the plan names no partition flag.
    /// One row per model, the over-the-limit case included. The persisted
    /// plan records which models fill, and an agent's apply refuses a fill
    /// its plan did not record.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub first_run_fills: Vec<PlanFirstRunFill>,
    /// How many discovered tables each `[[table_overrides]]` rule matches,
    /// for a replication plan. The same function `rocky run` uses counts
    /// them, so the numbers agree with [`RunOutput::override_match_counts`]
    /// for the same project and `--filter`. Plan does not ask the warehouse
    /// which source tables exist, and run counts before it excludes them.
    /// Empty (and omitted) when no rules are declared.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub override_match_counts: Vec<OverrideMatchCountOutput>,
}

/// One row of [`PlanOutput::first_run_fills`].
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct PlanFirstRunFill {
    /// The model.
    pub model: String,
    /// Partitions from `from` to `to`, both included.
    pub partitions: usize,
    /// The first partition key: the model's `first_partition`.
    pub from: String,
    /// The last partition key: the partition current when the plan was made.
    /// An apply on a later day or hour fills up to its own current partition.
    pub to: String,
    /// `true` when the first run builds every partition in the range.
    /// `false` when the range is over the first-run limit (1000 partitions):
    /// the run then builds only the latest partition.
    pub fills: bool,
}

/// Where a `rocky plan` cost estimate came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CostEstimateSource {
    /// Rocky's offline cost model over the compiled DAG. It uses fixed
    /// placeholder statistics for source tables and never contacts the
    /// warehouse. Good for comparing plans, not for budgeting.
    Heuristic,
    /// The warehouse's own estimate (`EXPLAIN` or a dry run) for the
    /// generated SQL. Requested with `rocky plan --cost-estimate adapter`.
    Adapter,
    /// Totals that combine both sources, because the adapter could not
    /// estimate some models.
    Mixed,
}

/// The cost preview on [`PlanOutput::cost_preview`].
///
/// Each total is the sum over every model, and is `None` when any model
/// lacks the figure, so a total never covers only part of the plan. A total
/// with `source: mixed` adds adapter and heuristic figures. `cost_delta_usd`
/// compares an adapter
/// estimate with the observed cost of the last successful production run
/// of the same models. It is `None` unless every model has both.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct PlanCostPreview {
    /// Always `true`. Every figure in this object is an estimate made before
    /// execution, not a measurement.
    pub is_estimate: bool,
    /// Where the totals came from.
    pub source: CostEstimateSource,
    /// Number of models the plan rebuilds (the rebuild scope).
    pub models_to_rebuild: usize,
    /// Estimated bytes the rebuild reads, summed over every model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_bytes_scanned: Option<u64>,
    /// Estimated cost of the rebuild in USD, summed over every model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_cost_usd: Option<f64>,
    /// Observed cost in USD of the same models in the last successful
    /// production run, priced from the state store. `None` when any model
    /// has no such run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_cost_usd: Option<f64>,
    /// `estimated_cost_usd - previous_cost_usd`. Present only when the
    /// estimate came from the adapter for every model and every model has a
    /// previous cost. A heuristic estimate is never compared with an
    /// observed cost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_delta_usd: Option<f64>,
    /// One row per rebuilt model, in plan order.
    pub models: Vec<PlanModelCost>,
    /// Why a figure is missing, for example an adapter estimate that failed
    /// for one model. Empty when nothing is missing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// One model's row in [`PlanCostPreview::models`].
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct PlanModelCost {
    /// Model name.
    pub model: String,
    /// Where this model's estimate came from (`heuristic` or `adapter`).
    pub source: CostEstimateSource,
    /// Estimated rows the model produces (heuristic) or reads (adapter).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<u64>,
    /// Estimated bytes the model reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_bytes_scanned: Option<u64>,
    /// Estimated cost in USD.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_cost_usd: Option<f64>,
    /// `"low"` for a heuristic estimate, whose source statistics are
    /// placeholders. `None` for an adapter estimate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<String>,
    /// Observed cost in USD of this model in the last successful production
    /// run that built it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_cost_usd: Option<f64>,
}

/// The closed list of intents `rocky plan --intent` accepts.
///
/// Version 1 has one intent. Each intent has a written predicate that the
/// check measures on the data. clap rejects any other value.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, clap::ValueEnum,
)]
#[serde(rename_all = "kebab-case")]
#[value(rename_all = "kebab-case")]
pub enum PlanIntent {
    /// Same schema. The base and head outputs are equal multisets of rows.
    Refactor,
}

impl PlanIntent {
    /// The wire name (`"refactor"`).
    pub fn as_str(self) -> &'static str {
        match self {
            PlanIntent::Refactor => "refactor",
        }
    }
}

/// The verdict for one changed model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum IntentVerdict {
    /// The effect satisfies the intent on the recorded inputs.
    Match,
    /// The effect breaks the intent. `reason` says how.
    Mismatch,
    /// The check could not decide. `reason` says why.
    Unverified,
}

/// Why a model got `mismatch` or `unverified`. A closed list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum IntentCheckReason {
    /// Mismatch: the column names, types or order differ.
    SchemaDiffers,
    /// Mismatch: the outputs are different multisets of rows.
    RowsDiffer,
    /// Mismatch: the model exists at the base ref and not in the working tree.
    ModelRemoved,
    /// Unverified: the target adapter is not DuckDB.
    AdapterUnsupported,
    /// Unverified: the model does not exist at the base ref.
    NoBase,
    /// Unverified: the models at the base ref could not be read or compiled.
    BaseUnavailable,
    /// Unverified: the SQL calls a volatile builtin, or two builds of the
    /// same SQL disagree.
    Nondeterministic,
    /// Unverified: the materialization strategy is not supported.
    UnsupportedStrategy,
    /// Unverified: a build or a comparison query failed.
    BuildFailed,
}

/// One column of a built output: its name and its warehouse type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
pub struct IntentColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}

/// The intent verdict for one changed model.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ModelIntentVerdict {
    /// The model name, as declared in its sidecar.
    pub model: String,
    pub verdict: IntentVerdict,
    /// Set for every `mismatch` and every `unverified`. Unset for `match`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<IntentCheckReason>,
    /// Plain-text detail, such as the error text of a failed build.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Row count of the base build.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_base: Option<u64>,
    /// Row count of the head build.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_head: Option<u64>,
    /// Rows in the base output and not in the head output (multiset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_only_in_base: Option<u64>,
    /// Rows in the head output and not in the base output (multiset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_only_in_head: Option<u64>,
    /// The base output columns. Set only when `reason` is `schema_differs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_base: Option<Vec<IntentColumn>>,
    /// The head output columns. Set only when `reason` is `schema_differs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_head: Option<Vec<IntentColumn>>,
    /// Changed models upstream of this one. Both builds read the
    /// materialized upstream tables, so this model's verdict does not cover
    /// the upstream change. Empty when no upstream model changed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstream_changed: Vec<String>,
}

/// Counts of each verdict in [`IntentCheckOutput::models`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, JsonSchema)]
pub struct IntentCheckSummary {
    #[serde(rename = "match")]
    pub matched: u64,
    pub mismatch: u64,
    pub unverified: u64,
}

/// Result of `rocky plan --intent <intent>`. **Experimental. Report-only.**
///
/// Rocky runs the SQL of each changed model at `base_ref` and from the
/// working tree, in one read-only statement, and compares the two outputs
/// exactly. It creates no table. See [`INTENT_CHECK_CAVEAT`] for what a `match`
/// does and does not mean.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct IntentCheckOutput {
    /// The intent that was checked.
    pub intent: PlanIntent,
    /// The git ref the working tree was compared against (`--base`).
    pub base_ref: String,
    /// The target adapter type (for example `"duckdb"`).
    pub adapter: String,
    /// Extra builds of the base SQL used to detect nondeterminism.
    pub probes: u32,
    /// What a verdict means and what it does not check. Always set.
    pub caveat: String,
    /// One verdict per changed model, sorted by model name.
    pub models: Vec<ModelIntentVerdict>,
    pub summary: IntentCheckSummary,
}

/// Verbatim caveat carried by every [`IntentCheckOutput`].
pub const INTENT_CHECK_CAVEAT: &str = "A match means no difference on the recorded inputs. \
It is not a proof for other inputs. The check compares the SELECT output only. It does not \
check masks, classifications, targets, strategies or any other model config. Each model is \
built against the materialized upstream tables, so per-model matches do not add up to an \
end-to-end match. The verdict is report-only: it relaxes no gate and never changes the exit \
code.";

/// Decision-support verdict from the typed-IR breaking-change classifier,
/// attached to `PlanOutput` when `rocky plan --semantic` runs against a
/// usable baseline.
///
/// # Scope and blindness
///
/// The classifier diffs the typed **output schema** of each model between
/// the baseline git ref and the working tree (column drop/add/type
/// narrowing, nullability, materialization keys, masks, target rename).
/// It is **blind to schema-stable value changes**: a `WHERE` / `JOIN`-key
/// / `CASE` rewrite that changes every output row but leaves the column
/// list and types untouched produces **no finding**. An empty `findings`
/// list therefore means "no output-schema change was detected" — it is
/// **not** a completeness or safety signal that the data is unchanged.
/// The [`Self::caveat`] field carries this statement verbatim so a
/// consumer that only reads the JSON cannot miss it.
///
/// # Reporting-only
///
/// This verdict never gates the plan. Even a `breaking`-severity finding
/// leaves the planned statements and the process exit code unchanged. The
/// hard gate (which blocks on `breaking`) lives on `rocky plan promote`.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct SemanticPlanVerdict {
    /// Verbatim statement of what the classifier does and does not see.
    /// Always populated — present even when `findings` is empty, because
    /// "no findings" is the case most easily misread as "safe". See the
    /// type-level docs for why this is load-bearing.
    pub caveat: String,
    /// The git ref the working tree was diffed against (the `--base`
    /// value, default `"main"`).
    pub base_ref: String,
    /// Classified output-schema findings (one per detected change),
    /// including `info`-severity entries. Each finding carries its own
    /// `model`, tagged `change.kind`, and `severity`
    /// (`breaking` / `warning` / `info`). Empty when no output-schema
    /// change was detected — which, per `caveat`, is not a safety signal.
    pub findings: Vec<rocky_core::breaking_change::BreakingFinding>,
}

/// Verbatim caveat text embedded in every [`SemanticPlanVerdict::caveat`].
///
/// Single source of truth so the JSON payload and the text-mode render
/// never drift. States plainly that the classifier diffs OUTPUT SCHEMA and
/// is blind to schema-stable value changes, and that an empty finding list
/// is not a completeness signal.
pub const SEMANTIC_VERDICT_CAVEAT: &str = "This verdict diffs OUTPUT SCHEMA only \
(columns, types, nullability, materialization keys, masks, target). It is BLIND to \
schema-stable value changes: a WHERE / JOIN-key / CASE rewrite that changes every output \
row but not the schema produces no finding. An empty findings list means no output-schema \
change was detected — it is NOT a signal that the data or the model is unchanged.";

#[derive(Debug, Serialize, JsonSchema)]
pub struct PlannedStatement {
    pub purpose: String,
    pub target: String,
    pub sql: String,
}

/// Classification-tag application row in `PlanOutput.classification_actions`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ClassificationAction {
    /// Model name the action targets.
    pub model: String,
    /// Column name the tag will be applied to.
    pub column: String,
    /// Free-form classification tag (e.g. `"pii"`, `"confidential"`).
    pub tag: String,
}

/// Masking-policy application row in `PlanOutput.mask_actions`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct MaskAction {
    /// Model name the action targets.
    pub model: String,
    /// Column name the mask will be applied to.
    pub column: String,
    /// Classification tag the mask is resolved against.
    pub tag: String,
    /// Wire name of the resolved strategy (`"hash"`, `"redact"`,
    /// `"partial"`, `"none"`). Matches `MaskStrategy::as_str`.
    pub resolved_strategy: String,
}

/// Retention-policy application row in `PlanOutput.retention_actions`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RetentionAction {
    /// Model name the action targets.
    pub model: String,
    /// Retention duration parsed from the sidecar (`"90d"` → 90,
    /// `"1y"` → 365). Flat day count — no leap-year semantics.
    pub duration_days: u32,
    /// Warehouse-native preview of the SQL / TBLPROPERTIES Rocky would
    /// issue for this model on the active adapter. `None` on warehouses
    /// that don't support a first-class retention knob (BigQuery,
    /// DuckDB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warehouse_preview: Option<String>,
}

/// JSON output for `rocky compile`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CompileOutput {
    pub version: String,
    pub command: String,
    /// Number of models this result describes — the whole project, or `1`
    /// when `--model` selects one. Not a project-wide total under a selector.
    pub models: usize,
    /// Number of execution layers this result describes.
    ///
    /// Under `--model` only the layers containing the selected model are
    /// counted, so this reports `1`. It is not the selected model's depth in
    /// the DAG, and not how many layers a rebuild of it would need — treat it
    /// as informative only when no selector is passed.
    pub execution_layers: usize,
    /// Diagnostics for the models this result describes. Under `--model`,
    /// filtered to those whose owning model name equals the selector exactly —
    /// so a diagnostic raised against a different model is absent even when
    /// that model is an upstream of the selected one.
    ///
    /// Attribution is not always a model you can select: import diagnostics
    /// (`E033`, `E034`, `W012`) carry the import name and `W011` carries a
    /// contract name, none of which are valid `--model` values. A target
    /// collision (`E036`) is attached to every participating model, so one
    /// diagnostic can appear under several selectors.
    pub diagnostics: Vec<Diagnostic>,
    /// Whether the diagnostics this result describes include error-severity
    /// entries — and, for the CLI, whether the command exits non-zero.
    ///
    /// Under `--model` this is computed from the exact-attribution filter
    /// above, so it says nothing about whether the selected model's upstreams
    /// compile: an error attributed to another model is filtered out and
    /// leaves this `false`, even though `rocky run` would classify that model
    /// as a compile error and exclude it from execution. A failure that aborts
    /// compilation outright rather than emitting a diagnostic — an unparseable
    /// model, a semantic-graph or contract-load failure — fails the command
    /// before any scoping applies. To learn whether a model can be built,
    /// compile without a selector.
    pub has_errors: bool,
    pub compile_timings: PhaseTimings,
    /// Per-model details extracted from each model's TOML frontmatter.
    /// Empty when the project has no models. Downstream consumers
    /// (`dagster-rocky` to surface per-model freshness policies and
    /// partition-keyed assets) iterate this list rather than re-loading
    /// model frontmatter themselves.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models_detail: Vec<ModelDetail>,
    /// Expanded SQL for each model after macro substitution. Only
    /// populated when `--expand-macros` is passed. Keys are model names,
    /// values are the SQL after all `@macro()` calls have been replaced.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub expanded_sql: HashMap<String, String>,
    /// User-defined functions declared under `functions/` that passed
    /// validation, with the models that call each one. Under `--model`,
    /// only the selected function, or the functions the selected model
    /// calls. Empty (and omitted) when the project declares none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub functions: Vec<FunctionDetail>,
}

/// A user-defined function in `CompileOutput.functions`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct FunctionDetail {
    pub name: String,
    /// `name(arg TYPE, ...) RETURNS TYPE`, as declared.
    pub signature: String,
    /// Declared return type, as written.
    pub returns: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deterministic: Option<bool>,
    /// Models that call this function directly. `rocky run` creates the
    /// function before any of them is built.
    pub called_by: Vec<String>,
    /// Other project functions this function's body calls (created first).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub calls: Vec<String>,
}

/// Per-model summary projected from `rocky_core::models::ModelConfig`.
///
/// Intentionally excludes fields that change run-to-run (timings,
/// diagnostics) — those live on the run-level outputs. This is the
/// stable, declarative shape of one compiled model, suitable for
/// orchestrators that build asset definitions ahead of execution.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelDetail {
    pub name: String,
    /// Materialization strategy as the wire-shape `StrategyConfig`
    /// (`{"type": "...", ...}`).
    pub strategy: rocky_core::models::StrategyConfig,
    /// Target table coordinates.
    pub target: rocky_core::models::TargetConfig,
    /// Per-model freshness expectation, when declared in the model's
    /// TOML frontmatter. `None` when not configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness: Option<rocky_core::models::ModelFreshnessConfig>,
    /// How the contract was discovered: `"auto"` (sibling `.contract.toml`),
    /// `"explicit"` (via `--contracts` flag), or absent when no contract.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_source: Option<String>,
    /// DAG-propagated cost estimate for this model. Populated at compile
    /// time using heuristic cardinality propagation (no warehouse round-trip).
    /// `None` when no upstream table statistics are available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_hint: Option<CostHint>,
    /// Names of models this model directly depends on. Derived from the
    /// model's TOML `depends_on` list or auto-resolved from SQL table
    /// references. Empty when the model has no upstream dependencies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// Model-level governance tags — the model's own `[tags]` block merged
    /// over any config-group `[tags]` baseline (sidecar > group). Free-form
    /// key/value strings describing the model as a whole (`domain`, `tier`,
    /// `owner`, …). `dagster-rocky` projects these onto the derived asset's
    /// Dagster tags, so a governed fan-out declared once on a config group is
    /// visible to the orchestrator end-to-end. Empty when none are declared.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub tags: std::collections::BTreeMap<String, String>,
}

/// Heuristic cost estimate derived from DAG-aware cardinality propagation.
///
/// These numbers are directional — useful for comparing models within a
/// project and surfacing expensive operations in the LSP, but not precise
/// enough to substitute for a warehouse EXPLAIN. Use `rocky estimate` for
/// warehouse-backed estimates.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CostHint {
    /// Estimated number of output rows.
    pub estimated_rows: u64,
    /// Estimated total output bytes.
    pub estimated_bytes: u64,
    /// Estimated compute cost in USD.
    pub estimated_cost_usd: f64,
    /// Confidence level: `"low"`, `"medium"`, or `"high"`.
    pub confidence: String,
}

impl CompileOutput {
    pub fn new(
        models: usize,
        execution_layers: usize,
        diagnostics: Vec<Diagnostic>,
        has_errors: bool,
        compile_timings: PhaseTimings,
    ) -> Self {
        CompileOutput {
            version: VERSION.to_string(),
            command: "compile".to_string(),
            models,
            execution_layers,
            diagnostics,
            has_errors,
            compile_timings,
            models_detail: vec![],
            expanded_sql: HashMap::new(),
            functions: vec![],
        }
    }

    /// Attach the project's user-defined functions.
    #[must_use]
    pub fn with_functions(mut self, functions: Vec<FunctionDetail>) -> Self {
        self.functions = functions;
        self
    }

    /// Attach per-model details and return self.
    #[must_use]
    pub fn with_models_detail(mut self, details: Vec<ModelDetail>) -> Self {
        self.models_detail = details;
        self
    }

    /// The error diagnostics that block a caller which only builds models:
    /// every error except a consumer record problem (`E060`), which is about
    /// a dashboard's `depends_on`, not about any model.
    #[must_use]
    pub fn model_error_lines(&self) -> Vec<String> {
        self.diagnostics
            .iter()
            .filter(|d| d.is_error() && !rocky_compiler::consumers::is_consumer_diagnostic(d))
            .map(|d| format!("{}: {}", d.code, d.message))
            .collect()
    }

    /// The consumer record problems (`E060`) this compile found, to report
    /// without blocking on them.
    #[must_use]
    pub fn consumer_problem_lines(&self) -> Vec<String> {
        self.diagnostics
            .iter()
            .filter(|d| rocky_compiler::consumers::is_consumer_diagnostic(d))
            .map(|d| format!("{}: {}", d.code, d.message))
            .collect()
    }

    /// Attach expanded SQL (post-macro-expansion) for each model.
    #[must_use]
    pub fn with_expanded_sql(mut self, expanded: HashMap<String, String>) -> Self {
        self.expanded_sql = expanded;
        self
    }
}

/// JSON output for `rocky test`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct TestOutput {
    pub version: String,
    pub command: String,
    pub total: usize,
    pub passed: usize,
    pub failed: usize,
    pub failures: Vec<TestFailure>,
    /// Per-model outcomes for the (DuckDB-backed) model-execution test —
    /// passes too, not just failures. Lets the VS Code Inspector Tests tab
    /// and the dagster integration render "good_mart: pass" without
    /// inferring it from `total - failures`. Empty when only declarative
    /// tests ran. Filtered to `--model` when that flag is set.
    #[serde(default)]
    pub model_results: Vec<ModelTestResult>,
    /// Compiler diagnostics from the compile `rocky test` ran.
    ///
    /// Errors already fail the command, so what shows up here is everything
    /// that does not: `W001`, `W004`, `W005`, `P002`, `I001`, `I002`,
    /// `I003`. The runner has always carried them and the output dropped
    /// them (#1617). `rocky test` is the command most likely to run in CI,
    /// and it compiles with empty source schemas, so it is where an
    /// unchecked-contract report is most likely to exist. Empty when the
    /// compile reported nothing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<Diagnostic>,
    /// Results from declarative `[[tests]]` in model sidecars.
    /// Present only when `--declarative` is used.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub declarative: Option<DeclarativeTestSummary>,
    /// Results from fixture-driven `[[test]]` unit tests in model sidecars.
    /// Present only when at least one model declares a `[[test]]` block.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit_tests: Option<UnitTestSummary>,
}

/// One failed test, mirroring the (name, error) tuple in
/// `rocky_engine::test_runner::TestResult::failures` but with named fields
/// because schemars/JSON Schema can't represent positional tuples cleanly.
#[derive(Debug, Serialize, JsonSchema)]
pub struct TestFailure {
    pub name: String,
    pub error: String,
}

/// One per-model outcome from the local model-execution test.
///
/// `status` is `"pass"` or `"fail"`. `error` is set only when `status =
/// "fail"`. Mirrors `rocky_engine::test_runner::ModelTestResult` with the
/// status flattened to a string so consumers (Pydantic, TypeScript) get a
/// stable, JSON-Schema-friendly shape.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelTestResult {
    pub model: String,
    /// `"pass"` or `"fail"`.
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Summary of declarative test execution (from `[[tests]]` in model sidecars).
#[derive(Debug, Serialize, JsonSchema)]
pub struct DeclarativeTestSummary {
    pub total: usize,
    pub passed: usize,
    pub failed: usize,
    pub warned: usize,
    pub errored: usize,
    pub results: Vec<DeclarativeTestResult>,
}

/// Result of a single declarative test assertion.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DeclarativeTestResult {
    /// Model name the test belongs to.
    pub model: String,
    /// Fully-qualified target table (catalog.schema.table).
    pub table: String,
    /// Test type (e.g., "not_null", "unique", "row_count_range").
    pub test_type: String,
    /// Column under test, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// "pass", "fail", or "error".
    pub status: String,
    /// Severity declared in the sidecar ("error" or "warning").
    pub severity: String,
    /// Human-readable detail (e.g., "3 NULL rows found" or execution error).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The SQL that was executed.
    pub sql: String,
}

/// Summary of fixture-driven unit-test execution (from `[[test]]` blocks in
/// model sidecars). The per-test `results` reuse the engine's
/// [`rocky_core::unit_test::UnitTestResult`] shape (model, test, passed,
/// error, and row-level mismatches).
#[derive(Debug, Serialize, JsonSchema)]
pub struct UnitTestSummary {
    pub total: usize,
    pub passed: usize,
    pub failed: usize,
    pub results: Vec<rocky_core::unit_test::UnitTestResult>,
}

impl TestOutput {
    pub fn new(total: usize, passed: usize, failures: Vec<TestFailure>) -> Self {
        TestOutput {
            version: VERSION.to_string(),
            command: "test".to_string(),
            total,
            passed,
            failed: failures.len(),
            failures,
            model_results: Vec::new(),
            diagnostics: Vec::new(),
            declarative: None,
            unit_tests: None,
        }
    }

    /// Attach the compile's diagnostics. Returns `self` for chaining.
    ///
    /// Errors have already failed the command by the time this is called, so
    /// this carries the warnings, lints and info codes that used to vanish.
    pub fn with_diagnostics(mut self, diagnostics: Vec<Diagnostic>) -> Self {
        self.diagnostics = diagnostics;
        self
    }

    /// Attach per-model results from the engine test runner. Returns `self`
    /// so callers can chain it onto `new(...)`.
    pub fn with_model_results(mut self, results: Vec<ModelTestResult>) -> Self {
        self.model_results = results;
        self
    }

    /// Attach fixture-driven unit-test results. Returns `self` for chaining.
    pub fn with_unit_tests(mut self, summary: UnitTestSummary) -> Self {
        self.unit_tests = Some(summary);
        self
    }
}

/// A warning for each `[budget]` limit the run could not check, because the
/// adapter reported no figure for it (#2776). Call it only for a run that
/// built at least one model: with none, every figure is absent.
///
/// Snowflake, for example, reports no bytes scanned, so `max_bytes_scanned`
/// can never trip there. Saying so keeps a limit that is silently skipped
/// from reading as a limit that held.
fn unchecked_budget_limits(
    budget_cfg: &rocky_core::config::BudgetConfig,
    observed_cost: Option<f64>,
    observed_bytes: Option<u64>,
) -> Vec<String> {
    let mut unchecked = Vec::new();
    if let (Some(limit), None) = (budget_cfg.max_bytes_scanned, observed_bytes) {
        unchecked.push(format!(
            "[budget] max_bytes_scanned = {limit} was not checked: the adapter reported no bytes-scanned figure for this run"
        ));
    }
    if let (Some(limit), None) = (budget_cfg.max_usd, observed_cost) {
        unchecked.push(format!(
            "[budget] max_usd = {limit} was not checked: the adapter reported no cost figure for this run"
        ));
    }
    unchecked
}

/// JSON output for `rocky ci`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CiOutput {
    pub version: String,
    pub command: String,
    pub compile_ok: bool,
    pub tests_ok: bool,
    pub models_compiled: usize,
    pub tests_passed: usize,
    pub tests_failed: usize,
    pub exit_code: i32,
    pub diagnostics: Vec<Diagnostic>,
    pub failures: Vec<TestFailure>,
}

impl CiOutput {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        compile_ok: bool,
        tests_ok: bool,
        models_compiled: usize,
        tests_passed: usize,
        tests_failed: usize,
        exit_code: i32,
        diagnostics: Vec<Diagnostic>,
        failures: Vec<TestFailure>,
    ) -> Self {
        CiOutput {
            version: VERSION.to_string(),
            command: "ci".to_string(),
            compile_ok,
            tests_ok,
            models_compiled,
            tests_passed,
            tests_failed,
            exit_code,
            diagnostics,
            failures,
        }
    }
}

/// JSON output for `rocky ci-diff`.
///
/// Reports which models changed between two git refs, with optional
/// column-level structural diffs when compilation succeeds on both sides.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CiDiffOutput {
    pub version: String,
    pub command: String,
    /// Git ref used as the comparison base (e.g. `main`).
    pub base_ref: String,
    /// Git ref for the incoming changes (typically `HEAD`).
    pub head_ref: String,
    /// Aggregate counts of changed models.
    pub summary: rocky_core::ci_diff::DiffSummary,
    /// Per-model diff results.
    pub models: Vec<rocky_core::ci_diff::DiffResult>,
    /// Pre-rendered Markdown suitable for posting as a GitHub PR comment.
    pub markdown: String,
    /// Classified semantic findings from the typed-IR breaking-change
    /// classifier. Only populated when `ci-diff` is invoked with
    /// `--semantic` and both base + HEAD compiles succeed; omitted from
    /// JSON output when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub breaking_findings: Vec<rocky_core::breaking_change::BreakingFinding>,
    /// Which snapshot was compared against the base: `head` (the HEAD
    /// commit; uncommitted edits ignored) or `working_tree` (files on disk,
    /// including staged, unstaged and untracked changes).
    pub mode: CiDiffMode,
    /// Commit the base side was read from: the merge base of `base_ref` and
    /// HEAD. Omitted when git could not compute one and `base_ref` itself
    /// was used (e.g. a shallow clone).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit: Option<String>,
    /// Models whose lineage is known to be incomplete (#2377), among the
    /// changed models and every model downstream of them on HEAD, sorted by
    /// name (#2397). Impact through them may be under-reported. A removed
    /// model's downstream is read from the base side. `[]` means none.
    ///
    /// `None` (`null`) when it is not known: models changed but the HEAD side
    /// did not compile. A payload with no such field comes from an older
    /// build: read it as unknown, never as complete.
    #[serde(default)]
    pub incomplete_lineage: Option<Vec<IncompleteLineageRecord>>,
}

/// Which code snapshot `rocky ci-diff` / `rocky lineage-diff` compares
/// against the base.
///
/// Selection (which files changed) and compilation (what those files
/// contain) always read the same snapshot, so the report never mixes a
/// committed file list with uncommitted contents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CiDiffMode {
    /// Compare the HEAD commit, read from git objects. The default.
    #[default]
    Head,
    /// Compare the working tree: staged, unstaged, untracked, renamed and
    /// deleted files on disk (`--working-tree`).
    WorkingTree,
}

impl CiDiffMode {
    /// Label for the head side in headers and `head_ref`.
    #[must_use]
    pub fn head_label(self) -> &'static str {
        match self {
            CiDiffMode::Head => "HEAD",
            CiDiffMode::WorkingTree => "WORKTREE",
        }
    }
}

impl CiDiffOutput {
    pub fn new(
        base_ref: String,
        head_ref: String,
        summary: rocky_core::ci_diff::DiffSummary,
        models: Vec<rocky_core::ci_diff::DiffResult>,
    ) -> Self {
        let markdown = rocky_core::ci_diff::format_diff_markdown(&models);
        CiDiffOutput {
            version: VERSION.to_string(),
            command: "ci-diff".to_string(),
            base_ref,
            head_ref,
            summary,
            models,
            markdown,
            breaking_findings: Vec::new(),
            mode: CiDiffMode::Head,
            base_commit: None,
            incomplete_lineage: None,
        }
    }

    /// Attach the incomplete-lineage list (#2397) and fold it into
    /// [`Self::markdown`], the pre-rendered PR comment, so a reader sees that
    /// impact may be under-reported.
    #[must_use]
    pub fn with_incomplete_lineage(
        mut self,
        records: Option<Vec<IncompleteLineageRecord>>,
    ) -> Self {
        self.markdown
            .push_str(&incomplete_lineage_markdown(records.as_deref()));
        self.incomplete_lineage = records;
        self
    }

    /// Record which snapshot was compared and the base commit it was read
    /// from.
    #[must_use]
    pub fn with_snapshot(mut self, mode: CiDiffMode, base_commit: Option<String>) -> Self {
        self.mode = mode;
        self.base_commit = base_commit;
        self
    }

    /// Attach semantic breaking-change findings to this output.
    ///
    /// Also folds them into [`Self::markdown`]. That field is the pre-rendered
    /// PR comment, and a semantic finding can exist with **no** structural rows
    /// at all — a `groups/*.toml` or `_defaults.toml` edit retargets models
    /// without touching a model file. Leaving the Markdown to the structural
    /// summary alone would post "No data changes detected" over a breaking
    /// change.
    pub fn with_breaking_findings(
        mut self,
        findings: Vec<rocky_core::breaking_change::BreakingFinding>,
    ) -> Self {
        if !findings.is_empty() {
            // Gate on the same predicate the structural renderer branches on
            // (`DiffSummary::is_clean`), not on `models.is_empty()`. An
            // all-`Unchanged` rows vec is clean to the renderer but non-empty
            // here, which would leave "No data changes detected" standing above
            // a findings table.
            self.markdown =
                markdown_with_findings(&self.markdown, self.summary.is_clean(), &findings);
        }
        self.breaking_findings = findings;
        self
    }
}

/// Render the semantic findings into the pre-rendered Markdown report.
///
/// When there are no structural rows the structural renderer has already
/// emitted its "No data changes detected" verdict; replace that line rather
/// than contradicting it two paragraphs later.
pub(crate) fn markdown_with_findings(
    structural: &str,
    structural_is_empty: bool,
    findings: &[rocky_core::breaking_change::BreakingFinding],
) -> String {
    use rocky_core::breaking_change::BreakingSeverity;

    // Total on purpose: callers that rendered without `--semantic`, or whose
    // classifier found nothing, get the structural Markdown back untouched
    // rather than an empty findings table.
    if findings.is_empty() {
        return structural.to_string();
    }

    let breaking = findings.iter().filter(|f| f.is_breaking()).count();
    let mut out = if structural_is_empty {
        let verdict = if breaking > 0 {
            format!(
                "No model files changed, but **{breaking} breaking change(s)** were detected in the compiled project.\n"
            )
        } else {
            "No model files changed. Semantic findings below are informational.\n".to_string()
        };
        structural.replace("No data changes detected.\n", &verdict)
    } else {
        structural.to_string()
    };

    out.push_str(&format!(
        "\n### Semantic findings ({} total, {breaking} breaking)\n\n",
        findings.len()
    ));
    out.push_str("| Severity | Change |\n|----------|--------|\n");
    for finding in findings {
        let severity = match finding.severity {
            BreakingSeverity::Breaking => "**BREAKING**",
            BreakingSeverity::Warning => "warning",
            BreakingSeverity::Info => "info",
        };
        // A model or column name can contain `|` or a backtick — nothing
        // validates `config.name` as an identifier — and either one breaks the
        // table row it lands in. `{:?}` escapes quotes and control chars, not
        // these.
        let cell = format!("{:?}", finding.change)
            .replace('|', "\\|")
            .replace('`', "'");
        out.push_str(&format!("| {severity} | `{cell}` |\n"));
    }
    out.push('\n');
    out
}

/// Where a recorded run wrote its results, as `rocky history` and
/// `rocky cost` report it (#2201).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunScopeKind {
    /// Wrote production targets.
    Production,
    /// `rocky run --shadow` / `--shadow-schema`: wrote shadow targets.
    Shadow,
    /// `rocky run --branch <name>`: wrote a named Rocky branch.
    Branch,
    /// Recorded before runs carried a scope (#2200). Where it wrote is unknown.
    /// Also what a reader of an older payload without the field sees.
    #[default]
    Unrecorded,
}

impl RunScopeKind {
    /// The scope of `run`. A record with no scope that names a Rocky branch
    /// is a branch run: that field predates the scope.
    #[must_use]
    pub fn of(run: &rocky_core::state::RunRecord) -> Self {
        use rocky_core::state::RunScope;
        match &run.run_scope {
            Some(RunScope::Production) => Self::Production,
            Some(RunScope::Shadow { .. }) => Self::Shadow,
            Some(RunScope::Branch { .. }) => Self::Branch,
            None if run.rocky_branch.is_some() => Self::Branch,
            None => Self::Unrecorded,
        }
    }

    /// The lowercase label the JSON uses, for table output.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Production => "production",
            Self::Shadow => "shadow",
            Self::Branch => "branch",
            Self::Unrecorded => "unrecorded",
        }
    }
}

/// Which runs a report about production counted (#2201).
///
/// Shadow and branch runs are never counted. Runs recorded before runs
/// carried a scope are counted or not per report, and
/// `unrecorded_runs_counted` says which.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProductionRunScope {
    /// `true` when runs with no recorded scope count as production in this
    /// report. Their write target is unknown.
    pub unrecorded_runs_counted: bool,
    /// Runs recorded as production that the report read.
    pub production_runs: u64,
    /// Runs with no recorded scope that the report read.
    pub unrecorded_runs: u64,
    /// Shadow and branch runs the report left out.
    pub excluded_runs: u64,
}

impl ProductionRunScope {
    /// Read up to `cap` runs a production report counts, newest first, with
    /// the tally — the scope filter runs INSIDE the scan, before the cap.
    ///
    /// Filtering a capped page afterwards would let a burst of shadow or
    /// branch runs push every production run out of the page, and the report
    /// would show nothing. `keep` narrows both sides (a time window, say).
    /// `excluded_runs` counts at most `cap` left-out runs.
    pub fn read(
        store: &rocky_core::state::StateStore,
        cap: usize,
        unrecorded: rocky_core::state::UnrecordedScope,
        keep: impl Fn(&rocky_core::state::RunRecord) -> bool,
    ) -> Result<(Vec<rocky_core::state::RunRecord>, Self), rocky_core::state::StateError> {
        use rocky_core::state::ProductionScope;
        let counted =
            store.list_runs_matching(cap, |r| keep(r) && r.counts_as_production(unrecorded))?;
        let left_out =
            store.list_runs_matching(cap, |r| keep(r) && !r.counts_as_production(unrecorded))?;
        let mut tally = Self {
            unrecorded_runs_counted: unrecorded == rocky_core::state::UnrecordedScope::Count,
            ..Self::default()
        };
        for run in counted.iter().chain(&left_out) {
            match run.production_scope() {
                ProductionScope::Production => tally.production_runs += 1,
                ProductionScope::Unrecorded => tally.unrecorded_runs += 1,
                ProductionScope::NotProduction => tally.excluded_runs += 1,
            }
        }
        Ok((counted, tally))
    }

    /// One plain sentence for table output, or `None` when every run read
    /// was a recorded production run.
    #[must_use]
    pub fn note(&self) -> Option<String> {
        let mut parts = Vec::new();
        if self.excluded_runs > 0 {
            parts.push(format!(
                "{} shadow/branch run(s) left out",
                self.excluded_runs
            ));
        }
        if self.unrecorded_runs > 0 {
            let how = if self.unrecorded_runs_counted {
                "counted as production"
            } else {
                "left out"
            };
            parts.push(format!(
                "{} run(s) with no recorded scope {how}",
                self.unrecorded_runs
            ));
        }
        (!parts.is_empty()).then(|| format!("production runs only: {}", parts.join("; ")))
    }
}

/// JSON output for `rocky optimize`.
///
/// `recommendations` is empty when no run history exists; `message` is
/// populated in that case to explain why.
#[derive(Debug, Serialize, JsonSchema)]
pub struct OptimizeOutput {
    pub version: String,
    pub command: String,
    pub recommendations: Vec<OptimizeRecommendation>,
    pub total_models_analyzed: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Which runs the recommendations were computed from. Shadow and branch
    /// runs are left out; runs with no recorded scope are counted, so history
    /// from before #2200 still informs the averages (#2201).
    #[serde(default)]
    pub run_scope: ProductionRunScope,
}

/// One materialization-strategy recommendation. Mirrors
/// `rocky_core::optimize::MaterializationCost` but lives in the CLI
/// crate so we don't have to derive JsonSchema across the workspace.
#[derive(Debug, Serialize, JsonSchema)]
pub struct OptimizeRecommendation {
    pub model_name: String,
    pub current_strategy: String,
    pub recommended_strategy: String,
    pub estimated_monthly_savings: f64,
    pub reasoning: String,
    /// Projected per-run compute cost (USD). Populated from
    /// `rocky_core::optimize::MaterializationCost::compute_cost_per_run`
    /// so Dagster's `checks.py` can surface it as metadata without
    /// re-deriving from config.
    pub compute_cost_per_run: f64,
    /// Projected monthly storage cost (USD).
    pub storage_cost_per_month: f64,
    /// How many downstream models depend on this one. Drives whether
    /// the recommendation favours table materialisation (many
    /// consumers) vs a view.
    pub downstream_references: u64,
}

impl OptimizeOutput {
    pub fn new(recommendations: Vec<OptimizeRecommendation>) -> Self {
        let count = recommendations.len();
        OptimizeOutput {
            version: VERSION.to_string(),
            command: "optimize".to_string(),
            recommendations,
            total_models_analyzed: count,
            message: None,
            run_scope: ProductionRunScope::default(),
        }
    }

    pub fn empty(message: impl Into<String>) -> Self {
        OptimizeOutput {
            version: VERSION.to_string(),
            command: "optimize".to_string(),
            recommendations: vec![],
            total_models_analyzed: 0,
            message: Some(message.into()),
            run_scope: ProductionRunScope::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// Estimate
// ---------------------------------------------------------------------------

/// JSON output for `rocky estimate`.
///
/// `estimates` is empty when the project declares no models; `message` is
/// populated in that case to explain why, mirroring [`OptimizeOutput`]. An
/// unknown `--model` is an error, not an empty result.
#[derive(Debug, Serialize, JsonSchema)]
pub struct EstimateOutput {
    pub version: String,
    pub command: String,
    pub estimates: Vec<ModelEstimate>,
    pub total_models: usize,
    /// Total estimated cost in USD across all models. `None` when no
    /// individual model produced a cost estimate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_estimated_cost_usd: Option<f64>,
    /// Why `estimates` is empty, when it is. Absent whenever `estimates` is
    /// non-empty.
    ///
    /// Populated for both empty cases: no model matched (`--model` is refused
    /// outright, so this means the project declares none), and models matched
    /// but none produced an estimate because SQL generation or `EXPLAIN`
    /// failed for every one of them.
    ///
    /// Without this, an empty `estimates` array was the command's only signal
    /// that it had nothing to report — and the text path said `No models
    /// found.` while the JSON path said nothing at all, so the human was told
    /// and the machine was not (#1428).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Models `EXPLAIN` was never asked about, with the reason: SQL
    /// generation failed, the model's SQL could not be shown to be one
    /// statement, or the DuckDB database could not be opened read-only.
    /// Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<EstimateGap>,
    /// Models whose `EXPLAIN` failed, with the reason. Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub explain_failed: Vec<EstimateGap>,
}

/// Cost estimate for a single model.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelEstimate {
    pub model_name: String,
    /// Estimated bytes that would be scanned (if available).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_bytes_scanned: Option<u64>,
    /// Estimated number of rows (if available).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<u64>,
    /// Estimated compute cost in USD (derived from warehouse pricing model).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_cost_usd: Option<f64>,
    /// Raw EXPLAIN output from the warehouse.
    pub raw_explain: String,
}

/// A model that has no entry in [`EstimateOutput::estimates`], and why.
#[derive(Debug, Serialize, JsonSchema)]
pub struct EstimateGap {
    pub model_name: String,
    pub reason: String,
}

impl EstimateOutput {
    pub fn new(estimates: Vec<ModelEstimate>) -> Self {
        let count = estimates.len();
        let total_cost: f64 = estimates.iter().filter_map(|e| e.estimated_cost_usd).sum();
        let total_cost = if total_cost > 0.0 {
            Some(total_cost)
        } else {
            None
        };
        EstimateOutput {
            version: VERSION.to_string(),
            command: "estimate".to_string(),
            estimates,
            total_models: count,
            total_estimated_cost_usd: total_cost,
            message: None,
            skipped: Vec::new(),
            explain_failed: Vec::new(),
        }
    }

    /// An empty result that says why — see [`OptimizeOutput::empty`].
    pub fn empty(message: impl Into<String>) -> Self {
        EstimateOutput {
            message: Some(message.into()),
            ..EstimateOutput::new(vec![])
        }
    }
}

/// JSON output for `rocky history` (all runs view).
///
/// When invoked with `--model <name>`, the dispatch returns
/// `ModelHistoryOutput` instead. The two shapes share the version/command
/// header but differ in their primary collection field, which is why they
/// are separate types rather than one enum.
#[derive(Debug, Serialize, JsonSchema)]
pub struct HistoryOutput {
    pub version: String,
    pub command: String,
    pub runs: Vec<RunHistoryRecord>,
    pub count: usize,
    /// Runs that started — a replication run's checkpoint header or another
    /// run kind's start marker is in the ledger — but have NO run record: still running, crashed, or the record write failed (#1884). Their presence means `runs` is not the
    /// complete history. Not counted in `count`. Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unrecorded_runs: Vec<UnrecordedRunRecord>,
}

/// A run whose start is in the ledger but whose run record is not (#1884).
/// See [`HistoryOutput::unrecorded_runs`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct UnrecordedRunRecord {
    pub run_id: String,
    pub started_at: DateTime<Utc>,
    /// The pipeline the run was building, when recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// The ledger evidence the run left: a replication `checkpoint` header
    /// or, for every other run kind, a `run_started` marker.
    pub evidence: UnrecordedRunEvidence,
    /// Tables the run planned to copy. Set for checkpoint evidence only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_tables: Option<usize>,
    /// `true` when a later recorded run of the same tables retired this
    /// checkpoint for resume. The record is still missing. Always `false`
    /// for a `run_started` marker.
    pub superseded: bool,
}

/// What left an [`UnrecordedRunRecord`] in the ledger (#1884).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum UnrecordedRunEvidence {
    /// A replication run's resume checkpoint header.
    Checkpoint,
    /// A non-replication run's start marker (transformation, quality,
    /// snapshot, model-only, backfill).
    RunStarted,
}

/// JSON output for `rocky history --model <name>`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelHistoryOutput {
    pub version: String,
    pub command: String,
    pub model: String,
    pub executions: Vec<ModelExecutionRecord>,
    pub count: usize,
    /// Rolling statistics over the most recent N successful executions.
    /// Present only when `--rolling-stats` is passed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rolling_stats: Option<RollingStats>,
}

/// Rolling statistics computed over the most recent N successful executions
/// of a model. Populated by `rocky history --model <name> --rolling-stats`.
///
/// Statistics use population standard deviation (divided by N, not N-1),
/// so `std_dev` is exactly 0 when all samples are equal.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RollingStats {
    /// Maximum number of executions requested for the rolling window.
    pub window: usize,
    /// Actual number of successful executions used (≤ window; may be
    /// smaller when model history is shorter than the requested window).
    pub samples: usize,
    /// Rolling statistics for the `rows_affected` dimension.
    /// Computed only over executions where `rows_affected` is not null.
    pub rows_affected: RollingDimension,
    /// Rolling statistics for the `duration_ms` dimension.
    pub duration_ms: RollingDimension,
    /// Composite health score in `[0.0, 1.0]`.
    ///
    /// Computed as `1.0 - clamp((max(|z_rows|, |z_duration|) - 2.0) / 4.0, 0.0, 1.0)`.
    /// A score of `1.0` means both z-scores are within 2σ of the mean;
    /// `0.0` means at least one z-score is 6σ or more.
    pub health_score: f64,
}

/// Per-dimension rolling statistics (mean, std dev, latest z-score).
#[derive(Debug, Serialize, JsonSchema)]
pub struct RollingDimension {
    /// Population mean over the sample window.
    pub mean: f64,
    /// Population standard deviation (÷N) over the sample window.
    pub std_dev: f64,
    /// Z-score of the most recent execution relative to the window.
    ///
    /// `None` when fewer than 2 samples are available or when `std_dev`
    /// is exactly 0 (all samples are equal — no meaningful deviation).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_z_score: Option<f64>,
}

/// One persisted skip, build or reuse decision in `rocky history`.
///
/// The values are strings, not enums: a newer engine can add a code without
/// breaking a consumer generated from this schema.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RunModelDecisionRecord {
    /// The model's name.
    pub model_name: String,
    /// `build`, `skip` or `reused`. The decision, not proof the model was
    /// built: `models` carries the outcomes.
    pub decision: String,
    /// Stable token naming why: `skipped_unchanged`,
    /// `consumed_columns_unchanged`, `reused_prior_bytes`, `not_eligible`,
    /// `upstreams_not_enumerable`, `no_state_store`, `no_prior_build`,
    /// `last_build_not_success`, `no_logic_key`, `logic_changed`,
    /// `upstream_changed`, `target_not_found`, `no_reusable_run`,
    /// `content_addressed` or `time_interval`.
    pub reason_code: String,
    /// The prior run a `reused` model points to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reused_from_run_id: Option<String>,
}

/// One run from the state store, mirroring `rocky_core::state::RunRecord`
/// with serializable field types (no enums or non-JSON-friendly Rust types).
///
/// The governance audit fields (`triggering_identity`, `session_source`,
/// `git_commit`, `git_branch`, `idempotency_key`, `target_catalog`,
/// `hostname`, `rocky_version`) are only populated in the
/// `rocky history --audit` shape; the default shape continues to emit
/// just the existing 7 fields. The `#[serde(skip_serializing_if = "…")]`
/// attributes keep the default payload byte-identical to schema v5
/// unless `--audit` flips the fields on.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RunHistoryRecord {
    pub run_id: String,
    pub started_at: DateTime<Utc>,
    pub status: String,
    pub trigger: String,
    pub models_executed: usize,
    /// Duration in milliseconds (`finished_at - started_at`).
    pub duration_ms: u64,
    /// Per-model execution details for this run.
    pub models: Vec<RunModelRecord>,
    /// The pipeline this run executed (`rocky run --pipeline <name>`), when
    /// recorded. `None` for model-only or backfill runs. Not audit-gated — it is
    /// an operational join key, always emitted when present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// The scheduler submission id — `rocky tick` stamps it via
    /// `ROCKY_SUBMISSION_ID`, so this is the join key to a tick's
    /// `TickOutput.executed[].submission_id`. `None` for manually launched runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<String>,
    /// The named Rocky branch this run wrote to (`rocky run --branch
    /// <name>`), or `None` for a production / plain-`--shadow` run. Distinct
    /// from `git_branch` — see `RunRecord::rocky_branch` (#2032). Not
    /// audit-gated — like [`Self::pipeline`], it is an operational join key
    /// (`rocky preview diff`/`preview cost` pair a run by this field), always
    /// emitted when present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rocky_branch: Option<String>,
    /// Where the run wrote: `production`, `shadow`, `branch`, or
    /// `unrecorded` for a run recorded before runs carried a scope (#2201).
    /// Always emitted, like [`Self::pipeline`], because readers that report
    /// on production count only `production` runs.
    #[serde(default)]
    pub run_scope: RunScopeKind,
    /// The skip, build and reuse decisions this run recorded. Omitted when
    /// it recorded none. An absent list does not say which options were on,
    /// and never means that nothing was skipped. Not audit-gated.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_decisions: Vec<RunModelDecisionRecord>,

    // --- Governance audit trail (populated only with `--audit`) ---
    /// Resolved caller identity (Unix `$USER` / Windows `$USERNAME`).
    /// `None` in CI / container contexts where no human caller is
    /// discernible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub triggering_identity: Option<String>,
    /// The person whose named token started this run through `rocky serve
    /// --token-file`. Absent for any other run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<JobActor>,
    /// Session origin — `"cli"`, `"dagster"`, `"lsp"`, or `"http_api"`.
    /// Emitted as the lowercase variant string so JSON consumers can
    /// match on it without knowing the Rust enum shape.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_source: Option<String>,
    /// `git rev-parse HEAD` at claim time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_commit: Option<String>,
    /// `git symbolic-ref --short HEAD` at claim time, or `None` on
    /// detached HEAD.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    /// The `--idempotency-key` value supplied to `rocky run`, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Best-available target catalog — the `catalog_template` for
    /// replication pipelines, the literal `target.catalog` for
    /// transformation/quality/snapshot/load.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_catalog: Option<String>,
    /// Machine hostname that produced the run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    /// `CARGO_PKG_VERSION` of the `rocky` binary, or `"<pre-audit>"`
    /// on schema-v5 rows that predate the audit trail.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rocky_version: Option<String>,

    /// The `[[tests]]` outcomes this run recorded, passes included
    /// (`[run] tests_on_run` / `rocky run --tests`). Omitted when the run
    /// recorded none. The record does not say why: the tests were off, the
    /// built models declare none, or the run stopped before them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub test_results: Vec<RunTestResultOutput>,
}

/// Per-model execution record embedded in [`RunHistoryRecord`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct RunModelRecord {
    pub model_name: String,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_affected: Option<u64>,
    pub status: String,
    /// The recipe-identity triple recorded for this execution, when
    /// present. See [`RecipeIdentityView`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_identity: Option<RecipeIdentityView>,
}

/// One model execution from the state store, mirroring
/// `rocky_core::state::ModelExecution`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelExecutionRecord {
    /// The run that recorded this execution. Always set by this version;
    /// optional so a client can still read the output of an older binary.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub started_at: DateTime<Utc>,
    /// When the execution finished. Always set by this version; optional for
    /// the same reason as `run_id`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<DateTime<Utc>>,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_affected: Option<u64>,
    pub status: String,
    pub sql_hash: String,
    /// The table this execution wrote, as `catalog.schema.table` (no catalog
    /// where the warehouse has none). Absent when it was not recorded: a
    /// failed execution, a replicated table, a snapshot pipeline, or a run
    /// recorded by an older version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// The bytes the table stored right after this execution wrote it. Read
    /// `stored_bytes_basis` to tell an exact figure from an estimate. Absent
    /// when unknown, never `0` in its place.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
    /// How `stored_bytes` was measured: `data_files` (exact) or
    /// `allocated_blocks` (an estimate that overstates a small table).
    /// Present exactly when `stored_bytes` is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes_basis: Option<rocky_core::state::StoredBytesBasis>,
    /// The recipe-identity triple recorded for this execution, when
    /// present. See [`RecipeIdentityView`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_identity: Option<RecipeIdentityView>,
}

// ── Recipe identity surface ─────────────────────────────────────────────────
//
// The (recipe_hash, input_hash, env_hash) triple, surfaced on the model
// records of `history` / `trace` / `catalog` and queried by
// `rocky history --recipe <hash>`. Read back from the persisted
// `ModelExecution`; the internal capture path lives in `RecipeIdentityInternal`
// above. Kept in one contiguous block.

/// The recipe-identity triple surfaced on a model record — the answer to
/// "what exact program, over what inputs, in what environment produced this?".
///
/// Read back from the persisted [`rocky_core::state::ModelExecution`]. Every
/// field is optional: a record written before the triple was captured (state
/// schema predating it) or a failed execution carries none of them, and the
/// input side is absent on the default run path (which observes no inputs).
/// The whole object is omitted from JSON when nothing was recorded — see
/// [`Self::from_execution`] — so output for pre-triple records is unchanged.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct RecipeIdentityView {
    /// The program **identity** key: blake3 (hex) of the canonical
    /// `ModelIr` JSON. Stable across environments and engine versions for
    /// the same program text. The value `rocky history --recipe <hash>`
    /// filters on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_hash: Option<String>,
    /// The **input** key: blake3 (hex) over the run's observed input
    /// identities. Present only when the run actually observed inputs (the
    /// `--skip-unchanged` gate's upstream freshness signatures, or the
    /// content-addressed reuse spine); absent on the default run path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_hash: Option<String>,
    /// Strength of [`Self::input_hash`]: `"strong"` (every observed upstream
    /// is a content hash — offline byte-verifiable) or `"heuristic"` (at
    /// least one is a freshness signature, attesting freshness rather than
    /// byte-identity). Carried so a weak input hash is never presented as a
    /// content claim. `None` whenever [`Self::input_hash`] is `None`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_proof_class: Option<String>,
    /// The **environment** key: blake3 (hex) over the engine version and the
    /// adapter / dialect identity. Excludes the hostname by construction.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_hash: Option<String>,
    /// The hash-scheme tag (`"v1"`) in force when the triple was computed,
    /// so a future canonicalisation change is an explicit new scheme rather
    /// than a silent history fork.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_scheme: Option<String>,
}

impl RecipeIdentityView {
    /// Read the surfaced triple from a persisted [`ModelExecution`], or
    /// `None` when the execution recorded no recipe identity at all (a
    /// pre-triple or failed record). Returning `None` keeps the enclosing
    /// model record's JSON byte-identical to its pre-triple shape.
    ///
    /// [`ModelExecution`]: rocky_core::state::ModelExecution
    #[must_use]
    pub fn from_execution(exec: &rocky_core::state::ModelExecution) -> Option<Self> {
        if exec.recipe_hash.is_none()
            && exec.input_hash.is_none()
            && exec.input_proof_class.is_none()
            && exec.env_hash.is_none()
            && exec.hash_scheme.is_none()
        {
            return None;
        }
        Some(Self {
            recipe_hash: exec.recipe_hash.clone(),
            input_hash: exec.input_hash.clone(),
            input_proof_class: exec.input_proof_class.clone(),
            env_hash: exec.env_hash.clone(),
            hash_scheme: exec.hash_scheme.clone(),
        })
    }
}

/// JSON output for `rocky history --recipe <hash>` — every recorded
/// execution of one exact program (`recipe_hash`), across all runs.
///
/// The "what produced this?" query: given a `recipe_hash` (read from any
/// model record's [`RecipeIdentityView`]), list every time that exact program
/// ran — newest run first — with the run it belonged to and its per-execution
/// input / environment identity.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RecipeHistoryOutput {
    pub version: String,
    pub command: String,
    /// The `recipe_hash` the history was filtered on, echoed back.
    pub recipe_hash: String,
    pub executions: Vec<RecipeExecutionRecord>,
    pub count: usize,
}

/// One execution of a given `recipe_hash`, embedded in
/// [`RecipeHistoryOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct RecipeExecutionRecord {
    /// The run this execution belonged to.
    pub run_id: String,
    /// Model name as recorded in the run.
    pub model_name: String,
    pub started_at: DateTime<Utc>,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_affected: Option<u64>,
    pub status: String,
    pub sql_hash: String,
    /// The recipe-identity triple for this execution. Its `recipe_hash`
    /// matches the top-level filter; `input_hash` / `env_hash` can differ
    /// run-to-run for the same program (different inputs, different engine
    /// version).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_identity: Option<RecipeIdentityView>,
}

/// JSON output for `rocky metrics`.
///
/// All optional fields are present-or-absent depending on the flags
/// (`--trend`, `--alerts`, `--column`). The empty case (no snapshots
/// available) sets `message` and leaves the collections empty.
#[derive(Debug, Serialize, JsonSchema)]
pub struct MetricsOutput {
    pub version: String,
    pub command: String,
    pub model: String,
    pub snapshots: Vec<MetricsSnapshotEntry>,
    pub count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alerts: Vec<MetricsAlert>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_trend: Vec<ColumnTrendPoint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Quality snapshots skipped, while reading the newest ones, because a
    /// shadow or branch run wrote them (#2201): they measured a
    /// non-production table. A snapshot whose run carries no recorded scope,
    /// or whose run record is gone, is kept. Omitted when zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub excluded_non_production_snapshots: usize,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct MetricsSnapshotEntry {
    pub run_id: String,
    pub timestamp: DateTime<Utc>,
    pub row_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness_lag_seconds: Option<u64>,
    pub null_rates: IndexMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct MetricsAlert {
    #[serde(rename = "type")]
    pub kind: String,
    pub severity: String,
    pub message: String,
    pub run_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ColumnTrendPoint {
    pub run_id: String,
    pub timestamp: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub null_rate: Option<f64>,
    pub row_count: u64,
}

/// JSON output for `rocky ai "<intent>"`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AiGenerateOutput {
    pub version: String,
    pub command: String,
    pub intent: String,
    pub format: String,
    pub name: String,
    pub source: String,
    pub attempts: usize,
    /// Path of the body file (`.rocky` or `.sql`) written to the models
    /// directory, when emission succeeded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body_path: Option<String>,
    /// Path of the `.toml` sidecar written next to the body, when emission
    /// succeeded. The sidecar carries the materialization strategy and
    /// target coordinates so Rocky's model loader picks the generated
    /// model up without manual editing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sidecar_path: Option<String>,
}

/// JSON output for `rocky ai-sync`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AiSyncOutput {
    pub version: String,
    pub command: String,
    pub proposals: Vec<AiSyncProposal>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AiSyncProposal {
    pub model: String,
    pub intent: String,
    pub diff: String,
    pub proposed_source: String,
    /// Whether a stored upstream-schema baseline existed for this model.
    /// `false` on the first sync of a model: the proposal follows declared
    /// intent only, and the current upstream schemas become the baseline.
    /// Optional on the wire: an engine older than this field never had one.
    #[serde(default)]
    pub upstream_baseline_found: bool,
    /// Upstream column changes since the baseline, one human-readable line
    /// each. Empty when there is no baseline or nothing changed.
    #[serde(default)]
    pub upstream_changes: Vec<String>,
    /// Whether `--apply` wrote this proposal to the model file and
    /// advanced its upstream baseline. Always `false` without `--apply`.
    #[serde(default)]
    pub applied: bool,
}

/// JSON output for `rocky ai-explain`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AiExplainOutput {
    pub version: String,
    pub command: String,
    pub explanations: Vec<AiExplanation>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AiExplanation {
    pub model: String,
    pub intent: String,
    pub saved: bool,
}

/// JSON output for `rocky ai-test`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AiTestOutput {
    pub version: String,
    pub command: String,
    pub results: Vec<AiTestModelResult>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AiTestModelResult {
    pub model: String,
    pub tests: Vec<AiTestAssertion>,
    pub saved: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AiTestAssertion {
    pub name: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
}

/// JSON output for `rocky ai-contract <model>`.
///
/// Reports the AI-drafted data contract for a model, grounded in the observed
/// per-column profile of its target table. The drafted contract is
/// compile-verified against the model before it's reported, so a successful
/// response is a contract that `rocky compile` accepts.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AiContractOutput {
    pub version: String,
    pub command: String,
    /// The model the contract was drafted for.
    pub model: String,
    /// Number of LLM attempts taken to reach a compile-verified contract.
    pub attempts: usize,
    /// The drafted contract serialized as `.contract.toml`.
    pub contract_toml: String,
    /// Path the contract was written to, beside the model file, when `--save`
    /// was passed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub saved_path: Option<String>,
    /// The observed per-column profile that grounded the draft.
    pub profile: Vec<AiContractColumnProfile>,
    /// Declared column types the compiler could NOT check, one message each.
    ///
    /// The drafting loop only fails on error-severity diagnostics. A column
    /// whose type Rocky could not infer reports `I003` instead, and the
    /// declared type is then accepted without being compared to anything.
    /// With a cold schema cache that is every leaf column, so an empty
    /// `errors` list is not evidence the declared types are right. Empty
    /// when every declared type was actually checked.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unverified_types: Vec<String>,
    /// Optional columns the draft declares that the model does not produce.
    ///
    /// `W010`, dropped by the same error-only filter as `unverified_types`.
    /// A required column that is missing fails the draft outright (`E010`);
    /// an optional one only warns, so a drafted column name the model never
    /// emits went unreported. Empty when every declared column exists.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmatched_columns: Vec<String>,
    /// `nullable = false` claims the draft withheld, one message per column.
    ///
    /// The column had no NULLs in the profiled table, but Rocky cannot prove
    /// it non-null from the model SQL and the source schemas it has, so
    /// `E012` would refuse the claim. The draft leaves `nullable` unset for
    /// it, which promises nothing, instead of writing `nullable = true`.
    /// Empty when every `nullable = false` in the draft was proven.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unproven_non_null: Vec<String>,
    /// Leaf source tables Rocky could not describe in the warehouse, one
    /// message each (`schema.table: reason`).
    ///
    /// `rocky ai-contract` reads the column types of every table the
    /// project's models read and no model writes, so the drafted types and
    /// `nullable = false` claims are checked against the warehouse. A table
    /// listed here kept its schema-cache entry, or stayed untyped without one.
    /// Empty when every leaf source was described.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unresolved_sources: Vec<String>,
    /// The drafted data checks, as `[[tests]]` blocks for the model's sidecar.
    ///
    /// They come from the same profile as the contract, so the two cannot
    /// disagree. Left out when the profile supports no check; `check_notes`
    /// then says why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks_toml: Option<String>,
    /// Path of the sidecar the checks were added to, when `--save` was passed.
    ///
    /// Left out when there was no check to add, or the model has no sidecar.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saved_checks_path: Option<String>,
    /// What to know when you review the checks, one message each: no unique
    /// key was found, a check already exists, or a check could not be drafted
    /// or saved.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub check_notes: Vec<String>,
    /// What to know about the contract, one message each: a file in the
    /// project's `contracts/` directory wins over the one beside the model, or
    /// the draft belongs to one version of a versioned model.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contract_notes: Vec<String>,
}

/// Observed profile of one column, as reported by `rocky ai-contract`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AiContractColumnProfile {
    pub name: String,
    /// Inferred Rocky type name.
    #[serde(rename = "type")]
    pub type_name: String,
    pub rows: u64,
    pub nulls: u64,
    pub null_rate: f64,
    pub distinct: u64,
    /// Observed low-cardinality domain. Empty above the cardinality cap. It is
    /// not encoded into the contract file. A drafted `accepted_values` check
    /// may hold it.
    pub observed_values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
}

/// JSON output for `rocky profile <model> [--column <col>]`.
///
/// A per-column data profile (row / null / distinct counts, min / max, and the
/// low-cardinality domain) for a model's target table, computed by a single
/// aggregate query per column, on any configured warehouse. Each query scans
/// the whole table, which costs money on a metered warehouse. When profiling
/// cannot run (no materialized table to read), it reports `unavailable` with
/// an empty `columns` list rather than erroring.
///
/// When the model's declared target isn't materialized (the agentic authoring
/// loop pre-`rocky run`, or a replication-pipeline POC that doesn't run the
/// transformation models), profile falls back to the model's first resolvable
/// source table. The fallback is labelled via `profiled_table` (the table
/// actually queried) and `fell_back_from` (the missing target), so consumers
/// can surface "source preview, not model output" in the UI.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ProfileOutput {
    pub version: String,
    pub command: String,
    pub model: String,
    /// Fully-qualified table actually profiled, unquoted (e.g.
    /// `warehouse.staging.raw_orders` or `raw__orders.orders`). When `fell_back_from` is set, this differs from
    /// the model's declared target. Omitted when `unavailable` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profiled_table: Option<String>,
    /// When set, profile fell back to a source because the model's declared
    /// target wasn't materialized; carries the declared-target FQN that was
    /// missing. `None` when the declared target was profiled directly.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fell_back_from: Option<String>,
    /// One entry per profiled column.
    pub columns: Vec<ProfileColumnStats>,
    /// Set when profiling could not run (e.g. the target is not materialized
    /// and no source table could be resolved).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable: Option<String>,
}

/// Observed data profile for one column.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ProfileColumnStats {
    pub name: String,
    /// Inferred Rocky type name.
    #[serde(rename = "type")]
    pub type_name: String,
    pub rows: u64,
    pub nulls: u64,
    pub null_rate: f64,
    pub distinct: u64,
    /// Observed low-cardinality domain (empty above the cardinality cap).
    pub observed_values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
    /// Up to N distinct non-null values, sorted. Chosen pseudo-randomly by a
    /// hash of each value, so a re-run on unchanged data returns the same
    /// set whatever the scan order. Present only when
    /// `rocky profile --sample N` asked for them; unlike `observed_values` it
    /// covers high-cardinality columns too.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample_values: Option<Vec<String>>,
}

/// JSON output for `rocky lineage-diff <base_ref>`.
///
/// Combines the structural per-column diff produced by `rocky ci-diff`
/// (added/removed/type-changed columns between two git refs) with the
/// downstream blast-radius from `rocky lineage --downstream` (consumers
/// of each changed column, traced through HEAD's semantic graph).
///
/// The markdown payload is rendered server-side and ready to drop into a
/// PR comment — answers "what does this PR change downstream?" in one
/// command.
///
/// `downstream_consumers` is traced **downstream from HEAD**, so a removed
/// column reports an empty set there. Removed columns instead carry
/// `consumer_impact`: each direct consumer on the base side (or HEAD side),
/// classified by comparing the base and HEAD lineage graphs.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageDiffOutput {
    pub version: String,
    pub command: String,
    /// Git ref used as the comparison base (e.g. `main`).
    pub base_ref: String,
    /// Git ref for the incoming changes (typically `HEAD`).
    pub head_ref: String,
    pub summary: rocky_core::ci_diff::DiffSummary,
    /// Per-changed-model entries, each with per-column downstream traces.
    pub results: Vec<LineageDiffResult>,
    /// Pre-rendered Markdown suitable for posting as a GitHub PR comment.
    pub markdown: String,
    /// Which snapshot was compared against the base. See [`CiDiffMode`].
    pub mode: CiDiffMode,
    /// Commit the base side was read from (merge base of `base_ref` and
    /// HEAD). Omitted when it could not be computed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit: Option<String>,
    /// Models whose lineage is known to be incomplete (#2377), among the
    /// changed models and every model downstream of them on HEAD, sorted by
    /// name (#2397). Impact through them may be under-reported. A removed
    /// model's downstream is read from the base side. `[]` means none.
    ///
    /// `None` (`null`) when it is not known: models changed but the HEAD side
    /// did not compile. A payload with no such field comes from an older
    /// build: read it as unknown, never as complete.
    #[serde(default)]
    pub incomplete_lineage: Option<Vec<IncompleteLineageRecord>>,
}

/// One model's worth of structural + lineage diff.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageDiffResult {
    pub model_name: String,
    pub status: rocky_core::ci_diff::ModelDiffStatus,
    pub column_changes: Vec<LineageColumnChange>,
}

/// Per-column structural change augmented with downstream consumers.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageColumnChange {
    pub column_name: String,
    pub change_type: rocky_core::ci_diff::ColumnChangeType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_type: Option<String>,
    /// Columns reached by walking the lineage graph downstream from
    /// `(model_name, column_name)` on HEAD's compile. Empty when the
    /// column no longer exists on HEAD (e.g. for removed columns) or
    /// when the trace finds no consumers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub downstream_consumers: Vec<LineageQualifiedColumn>,
    /// For a removed (or renamed-away) column: what happened to each model
    /// that read it directly, found by comparing the base and HEAD lineage
    /// graphs. Includes reads through value lineage and through row
    /// selection (join keys, filters, group keys, window keys). Omitted for
    /// other change types and when no consumer was found.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumer_impact: Vec<LineageConsumerImpact>,
}

/// One direct consumer of a removed column, classified.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct LineageConsumerImpact {
    /// The consumer model.
    pub model: String,
    pub status: ConsumerImpactStatus,
    /// Consumer output columns involved: the HEAD-side columns for
    /// `newly_broken`, the base-side columns otherwise. Empty when the read
    /// affects every column (a filter or join key).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    /// How the consumer reads the column: `value`, or a row-selection kind
    /// (`join_key`, `filter`, `group_by`, `having`, `qualify`,
    /// `window_partition`, `window_order`, `distinct_on`, `order_limit`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub via: Vec<String>,
    /// One-line, human-readable explanation of the classification.
    pub reason: String,
}

/// What happened to a consumer of a removed column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ConsumerImpactStatus {
    /// HEAD still reads (or newly reads) the removed column. This consumer
    /// breaks.
    NewlyBroken,
    /// Lineage could not decide: HEAD did not compile, or the consumer
    /// mentions the column in a place lineage cannot attribute.
    Unknown,
    /// The consumer model no longer exists on HEAD.
    Deleted,
    /// The consumer still exists on HEAD and provably no longer reads the
    /// column.
    Repaired,
}

impl std::fmt::Display for ConsumerImpactStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ConsumerImpactStatus::NewlyBroken => "newly broken",
            ConsumerImpactStatus::Unknown => "unknown",
            ConsumerImpactStatus::Deleted => "deleted",
            ConsumerImpactStatus::Repaired => "repaired",
        })
    }
}

/// JSON output for `rocky lineage <model>` (model lineage shape).
///
/// When invoked with `--column <col>` (or `model.column` syntax), the
/// dispatch returns `ColumnLineageOutput` instead — the two shapes share
/// version/command/model headers but otherwise differ enough to keep
/// separate.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageOutput {
    pub version: String,
    pub command: String,
    pub model: String,
    pub columns: Vec<LineageColumnDef>,
    pub upstream: Vec<String>,
    pub downstream: Vec<String>,
    pub edges: Vec<LineageEdgeRecord>,
    /// Per-node metadata for every model referenced by this lineage view
    /// (the focal model plus each endpoint of `edges`). Lets consumers
    /// (e.g. the VS Code subgraph drill-in) cluster nodes by their
    /// resolved target schema or source identity instead of parsing the
    /// qualified node name. Empty when no nodes were resolved; older
    /// JSON payloads cached locally may omit the field entirely.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<LineageNodeDef>,
    /// Downstream consumers (dashboards, notebooks, ML jobs, applications
    /// declared in `consumers/`) that read the focal model, directly or
    /// through the models downstream of it. Sorted by name. These are not
    /// models, so they are not part of `downstream`. Omitted when none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumers: Vec<LineageConsumerRecord>,
    /// Models in this view (the focal model and every model upstream and
    /// downstream of it) whose lineage is known to be incomplete, sorted by name
    /// (#2377). Impact through them may be under-reported. `[]` means none.
    ///
    /// Always written. A payload with no such field comes from an older
    /// build: read it as unknown, never as complete.
    pub incomplete_lineage: Option<Vec<IncompleteLineageRecord>>,
}

/// The Markdown section that reports incomplete lineage in a diff's PR
/// comment (#2397). Empty for `Some([])`; one line saying it is not known
/// for `None`.
pub(crate) fn incomplete_lineage_markdown(records: Option<&[IncompleteLineageRecord]>) -> String {
    let Some(records) = records else {
        return "\n_Lineage completeness is not known: the HEAD side did not compile._\n"
            .to_string();
    };
    if records.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n**Lineage incomplete** (impact may be under-reported):\n\n");
    for record in records {
        // A model name can hold a backtick; it would end the code span.
        out.push_str(&format!(
            "- `{}`: {}\n",
            record.model.replace('`', "'"),
            record.gaps_label()
        ));
    }
    out
}

/// A model whose column lineage is known to be incomplete (#2377).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
pub struct IncompleteLineageRecord {
    /// The model.
    pub model: String,
    /// The constructs in it that Rocky does not trace, such as
    /// `natural_join` or `set_operation`. `None` when they were never
    /// computed (unknown).
    pub gaps: Option<Vec<rocky_sql::lineage::LineageGap>>,
}

impl IncompleteLineageRecord {
    /// The gaps as one human-readable line, `not computed` when unknown.
    pub(crate) fn gaps_label(&self) -> String {
        match &self.gaps {
            Some(gaps) => gaps
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; "),
            None => "not computed".to_string(),
        }
    }
}

/// One downstream consumer in a `rocky lineage` view.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageConsumerRecord {
    /// Consumer name.
    pub name: String,
    /// `dashboard`, `notebook`, `ml`, `application`, `analysis` or `other`.
    pub kind: String,
    /// Owner, when declared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Where to find it, when declared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// What it is for, when declared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// `true` when the consumer reads the focal model itself; `false` when
    /// it reads only models downstream of it.
    pub direct: bool,
}

/// JSON output for `rocky lineage <model> --column <col>`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ColumnLineageOutput {
    pub version: String,
    pub command: String,
    pub model: String,
    pub column: String,
    /// Direction of the trace walk: `"upstream"` (producers) or `"downstream"`
    /// (consumers). Defaults to upstream when `--column` is set without
    /// direction flags, matching the historical default.
    pub direction: String,
    pub trace: Vec<LineageEdgeRecord>,
    /// Every downstream column that transitively consumes
    /// `(model, column)`, deduplicated and deterministically sorted. An
    /// author-time "what does changing this column affect" signal,
    /// always populated regardless of `direction` so the default
    /// (upstream) trace still carries the blast radius. Inspection only —
    /// this never feeds a build/skip/reuse decision. Empty when the
    /// column has no consumers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub downstream_consumers: Vec<LineageQualifiedColumn>,
    /// Row-selection edges along the trace: columns that decide which rows
    /// or groups exist (join keys, filters, group keys, window keys) rather
    /// than feeding a value. `trace` stays value-derivation only.
    ///
    /// Upstream: the row-selection inputs of every model on the value trace,
    /// for the traced column. Downstream: the models whose rows the traced
    /// column (or a column derived from it) filters, joins, groups or
    /// partitions. Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_selection: Vec<RowSelectionEdgeRecord>,
    /// Models whose lineage is known to be incomplete, sorted by name
    /// (#2377): the focal model, every model upstream of it, and every model
    /// downstream of it (by model dependency, so a reader with no traced
    /// column edge is included). `trace`, `downstream_consumers` and
    /// `row_selection` may be under-reported through them. `[]` means none.
    ///
    /// Always written. A payload with no such field comes from an older
    /// build: read it as unknown, never as complete.
    pub incomplete_lineage: Option<Vec<IncompleteLineageRecord>>,
}

/// One row-selection lineage edge. See `ColumnLineageOutput::row_selection`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RowSelectionEdgeRecord {
    /// The column that influences row selection.
    pub source: LineageQualifiedColumn,
    /// The model whose rows it influences.
    pub target_model: String,
    /// The single output column affected (window keys). Omitted when the
    /// edge affects every output column of `target_model`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_column: Option<String>,
    /// `join_key`, `filter`, `group_by`, `having`, `qualify`,
    /// `window_partition`, `window_order`, `distinct_on` or `order_limit`.
    pub kind: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageColumnDef {
    pub name: String,
    /// Inferred column type, rendered as a Rocky type string (e.g.
    /// `STRING`, `INT64`, `DECIMAL(10,2)`, `TIMESTAMP`). Omitted when
    /// the type could not be inferred — typically a `SELECT *` against
    /// an upstream whose schema isn't cached, or a model that did not
    /// pass typecheck.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_type: Option<String>,
}

/// Per-node metadata for the lineage graph.
///
/// One entry per distinct model referenced by `LineageOutput.edges`
/// (plus the focal model). Carries cluster keys consumers can use to
/// group nodes without having to parse the qualified node name. Either
/// optional field may be absent — `target_schema` is `None` for nodes
/// that aren't project models, and `source_id` is `None` for nodes that
/// are project models (i.e. the two fields are mutually exclusive in
/// practice).
#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageNodeDef {
    /// Qualified node identifier as it appears in `edges[].source.model`
    /// and `edges[].target.model`. Stable across the rest of the payload.
    pub model: String,
    /// Resolved target schema for project models, from the model's
    /// declared target config. Omitted for external sources and any
    /// node Rocky couldn't resolve to a project model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_schema: Option<String>,
    /// Source identifier for nodes that represent an external source
    /// (i.e. a referenced table outside the project model set). The
    /// value mirrors how the SQL referenced the source so consumers can
    /// key on it directly. Omitted for project models.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_id: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageEdgeRecord {
    pub source: LineageQualifiedColumn,
    pub target: LineageQualifiedColumn,
    /// Transform kind: "direct", "cast", "expression", etc. Stringified
    /// from `rocky_sql::lineage::TransformKind` to avoid pulling schemars
    /// into rocky-sql.
    pub transform: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct LineageQualifiedColumn {
    pub model: String,
    pub column: String,
}

/// JSON output for `rocky catalog`.
///
/// A persisted, queryable snapshot of column-level lineage across the
/// project. Emitted to `./.rocky/catalog/catalog.json` (default) so any
/// non-Rocky consumer (BI tool, governance dashboard, PR bot) can read
/// the artifact without invoking the engine. The CLI's own stdout is a
/// one-screen summary; this struct is the structured payload backing
/// `--output json`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CatalogOutput {
    pub version: String,
    pub command: String,
    pub generated_at: DateTime<Utc>,
    /// Pipeline name used to build the catalog. When the project has
    /// multiple pipelines, this is the first one in declaration order.
    pub project_name: String,
    /// Stable fingerprint of the `rocky.toml` bytes. Lets a downstream
    /// consumer detect whether the catalog was built against a config
    /// that has since changed.
    pub config_hash: String,
    /// Identifier of the last successful run that produced these assets,
    /// when known. Absent until the catalog is enriched with run-history
    /// metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    /// Which runs the run-history enrichment read (#2201). Shadow and branch
    /// runs never set `last_run_id` or an asset's `last_materialized_at`;
    /// runs recorded before runs carried a scope do. Absent when the state
    /// store could not be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_scope: Option<ProductionRunScope>,
    pub assets: Vec<CatalogAsset>,
    pub edges: Vec<CatalogEdge>,
    pub stats: CatalogStats,
}

/// A single asset (model or source) in the catalog.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CatalogAsset {
    /// Fully-qualified target identifier (`catalog.schema.table`) when
    /// resolvable, otherwise the model name.
    pub fqn: String,
    /// Model or source name as it appears in lineage edges.
    pub model_name: String,
    /// Whether the asset is a project-managed model or an external source.
    pub kind: AssetKind,
    pub columns: Vec<CatalogColumn>,
    pub upstream_models: Vec<String>,
    pub downstream_models: Vec<String>,
    /// Free-form natural-language description of the asset's purpose,
    /// when supplied via the model's sidecar config.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intent: Option<String>,
    /// Timestamp of the last successful materialization, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_materialized_at: Option<DateTime<Utc>>,
    /// Identifier of the last successful run that produced the asset,
    /// when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    /// Recipe-identity triple from the asset's most recent successful
    /// materialization, when known. See [`RecipeIdentityView`]. `None` for
    /// source-kind assets (no execution) and for models built before the
    /// triple was captured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_identity: Option<RecipeIdentityView>,
    /// Access level, ownership and version, when the model declares any of
    /// them. Absent for sources and for models with no governance keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub governance: Option<CatalogGovernance>,
}

/// Model governance on a [`CatalogAsset`]: access level, ownership group and
/// owner, and model version.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CatalogGovernance {
    /// `private`, `protected` (the default) or `public`.
    pub access: String,
    /// Ownership group (`access_group`, else the config `group`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Group owner's name, from the group file's `[owner]`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_name: Option<String>,
    /// Group owner's email, from the group file's `[owner]`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_email: Option<String>,
    /// Unversioned model name, for a model version or the latest alias.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub versioned_model: Option<String>,
    /// This model's version. Absent on the latest alias.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
    /// The latest version of [`Self::versioned_model`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<u32>,
    /// Deprecation date of this version (`YYYY-MM-DD`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deprecation_date: Option<String>,
}

impl CatalogGovernance {
    /// Governance of a model, or `None` when it declares no access, group,
    /// owner or version.
    pub fn from_config(config: &rocky_core::models::ModelConfig) -> Option<Self> {
        let gov = &config.governance;
        if gov.access.is_none()
            && gov.access_group.is_none()
            && gov.owner.is_none()
            && gov.version.is_none()
        {
            return None;
        }
        let v = gov.version.as_ref();
        Some(Self {
            access: gov.effective_access().to_string(),
            group: gov.access_group.clone(),
            owner_name: gov.owner.as_ref().and_then(|o| o.name.clone()),
            owner_email: gov.owner.as_ref().and_then(|o| o.email.clone()),
            versioned_model: v.map(|v| v.model.clone()),
            version: v.and_then(|v| v.version),
            latest_version: v.map(|v| v.latest_version),
            deprecation_date: v.and_then(|v| v.deprecation_date).map(|d| d.to_string()),
        })
    }
}

/// A column on a catalog asset.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CatalogColumn {
    pub name: String,
    /// Declared or inferred type of the column, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_type: Option<String>,
    /// Whether the column accepts nulls, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nullable: Option<bool>,
    /// Human-readable description from the sidecar `[columns]` table, when set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A single column-level lineage edge.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CatalogEdge {
    pub source_model: String,
    pub source_column: String,
    pub target_model: String,
    pub target_column: String,
    /// Transform kind: "direct", "cast", "expression", or
    /// "aggregation: <fn>". Stringified to match the existing lineage
    /// edge shape.
    pub transform: String,
    /// Confidence the producing edge is fully understood. `Medium` is
    /// emitted for star-expanded projections (where lineage is inferred
    /// rather than parsed from an explicit projection); `High` for
    /// edges sourced from explicit columns.
    pub confidence: EdgeConfidence,
}

/// Confidence grading for a [`CatalogEdge`].
///
/// Coarse-grained on purpose: every consumer threshold-checks at "good
/// enough", and a 3-bucket enum is simpler than a numeric score. A
/// numeric `confidence_score` field can be added alongside this enum
/// later without breaking callers.
#[derive(Debug, Serialize, JsonSchema)]
pub enum EdgeConfidence {
    High,
    Medium,
    Low,
}

/// Asset kind discriminator for [`CatalogAsset`].
#[derive(Debug, Serialize, JsonSchema)]
pub enum AssetKind {
    Source,
    Model,
    View,
    MaterializedView,
}

/// Aggregate counts for the emitted catalog.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CatalogStats {
    pub asset_count: usize,
    pub column_count: usize,
    pub edge_count: usize,
    /// Number of assets whose lineage was derived from `SELECT *` (and
    /// is therefore inferred rather than parsed). Surfaces partial-lineage
    /// coverage as a single number in the summary.
    pub assets_with_star: usize,
    /// Number of columns with no producing edge — typically the result
    /// of a star expansion that could not resolve an upstream column.
    pub orphan_columns: usize,
    pub duration_ms: u64,
}

/// JSON output for `rocky state show`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct StateOutput {
    pub version: String,
    pub command: String,
    pub watermarks: Vec<WatermarkEntry>,
    /// redb state-schema version this binary supports. Pair with
    /// `schema_version_on_disk` to make a compatibility decision without
    /// parsing a human error string: `on_disk > supported` means the file was
    /// written by a newer engine (forward-incompatible). See the
    /// state-schema-deploy-safety contract.
    pub schema_version_supported: u32,
    /// redb state-schema version stamped in the on-disk state file, or `null`
    /// when no state file exists yet or it predates schema versioning.
    pub schema_version_on_disk: Option<u32>,
}

/// JSON output for `rocky state schedule pause|resume`.
///
/// The runtime schedule hold: `paused = true` after a pause, `false` after a
/// resume; `changed = false` means the flag already held the requested value
/// (the command is idempotent — a repeated pause is not a second action).
#[derive(Debug, Serialize, JsonSchema)]
pub struct ScheduleHoldOutput {
    pub version: String,
    pub command: String,
    /// The pipeline whose schedule the hold applies to.
    pub pipeline: String,
    /// The hold state after this command.
    pub paused: bool,
    /// `false` when the flag already held the requested value.
    pub changed: bool,
    /// The state file this hold was written to. A scheduler reads the flag
    /// only if it uses the SAME file — a `serve --scheduler --state-path X`
    /// is controlled by running this command with that same `--state-path`,
    /// not by the project default. Surfaced so a wrong-instance pause can
    /// never be silently "successful".
    pub state_path: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct WatermarkEntry {
    pub table: String,
    pub last_value: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// An earlier copy applied, or may have applied, rows past `last_value`
    /// without storing a new watermark. The next incremental run refuses the
    /// table. Omitted when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub append_unconfirmed: bool,
}

/// Result of repairing incremental cursors from physical target tables.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReconcileWatermarkOutput {
    pub version: String,
    pub command: String,
    pub pipeline: String,
    pub dry_run: bool,
    pub watermarks: Vec<ReconciledWatermark>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ReconciledWatermark {
    pub table: String,
    pub previous: Option<DateTime<Utc>>,
    pub target_max: Option<DateTime<Utc>>,
    /// `null` means the empty target's cursor was cleared.
    pub watermark: Option<DateTime<Utc>>,
}

/// JSON output for `rocky state clear-schema-cache`.
///
/// `dry_run = true` reports what *would* be deleted without touching
/// redb; `dry_run = false` deletes the entries. `entries_deleted` is
/// the actual removed count (or would-be-removed count in dry-run).
#[derive(Debug, Serialize, JsonSchema)]
pub struct ClearSchemaCacheOutput {
    pub version: String,
    pub command: String,
    /// Number of entries removed (or that would be removed in dry-run
    /// mode). Zero when the cache was already empty.
    pub entries_deleted: usize,
    /// `true` when `--dry-run` was set; the cache is left untouched.
    pub dry_run: bool,
}

/// JSON output for `rocky state retention sweep`.
///
/// Mirrors [`rocky_core::retention::SweepReport`] with the
/// version/command envelope every CLI JSON output carries. `dry_run = true`
/// reports counts that *would* result without touching the state store.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RetentionSweepOutput {
    pub version: String,
    pub command: String,
    /// `true` when `--dry-run` was set; the state store was left untouched.
    pub dry_run: bool,
    /// Configured retention window in days at the time of the sweep.
    pub max_age_days: u32,
    /// Configured per-domain floor at the time of the sweep.
    pub min_runs_kept: u32,
    /// Domains that were considered in this sweep, as the canonical
    /// lowercase strings (`"history"`, `"lineage"`, `"audit"`).
    pub domains: Vec<String>,
    /// Run records (`run_history`) deleted, or that would be deleted in
    /// dry-run mode.
    pub runs_deleted: u64,
    /// Run records remaining after the sweep.
    pub runs_kept: u64,
    /// DAG snapshots (`dag_snapshots`) deleted, or that would be deleted.
    pub lineage_deleted: u64,
    /// DAG snapshots remaining.
    pub lineage_kept: u64,
    /// Quality snapshots (`quality_history`) deleted, or that would be
    /// deleted.
    pub audit_deleted: u64,
    /// Quality snapshots remaining.
    pub audit_kept: u64,
    /// JSONL trace files removed by the last-N-by-mtime sweep. Always
    /// zero for the explicit `rocky state retention sweep` command —
    /// the trace sweep is only invoked from `rocky run`'s end-of-run
    /// auto-sweep.
    pub traces_deleted: u64,
    /// Wall-clock duration of the sweep in milliseconds.
    pub duration_ms: u64,
}

/// JSON output for `rocky list pipelines`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ListPipelinesOutput {
    pub version: String,
    pub command: String,
    pub pipelines: Vec<ListPipelineEntry>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListPipelineEntry {
    pub name: String,
    pub pipeline_type: String,
    pub target_adapter: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_adapter: Option<String>,
    pub depends_on: Vec<String>,
    pub concurrency: String,
}

impl ListPipelinesOutput {
    pub fn new(pipelines: Vec<ListPipelineEntry>) -> Self {
        Self {
            version: VERSION.to_string(),
            command: "list_pipelines".to_string(),
            pipelines,
        }
    }
}

/// JSON output for `rocky list adapters`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ListAdaptersOutput {
    pub version: String,
    pub command: String,
    pub adapters: Vec<ListAdapterEntry>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListAdapterEntry {
    pub name: String,
    pub adapter_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
}

impl ListAdaptersOutput {
    pub fn new(adapters: Vec<ListAdapterEntry>) -> Self {
        Self {
            version: VERSION.to_string(),
            command: "list_adapters".to_string(),
            adapters,
        }
    }
}

/// JSON output for `rocky list models`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ListModelsOutput {
    pub version: String,
    pub command: String,
    pub models: Vec<ListModelEntry>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListModelEntry {
    pub name: String,
    pub target: String,
    pub strategy: String,
    pub depends_on: Vec<String>,
    pub has_contract: bool,
}

impl ListModelsOutput {
    pub fn new(models: Vec<ListModelEntry>) -> Self {
        Self {
            version: VERSION.to_string(),
            command: "list_models".to_string(),
            models,
        }
    }
}

/// JSON output for `rocky list sources`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ListSourcesOutput {
    pub version: String,
    pub command: String,
    pub sources: Vec<ListSourceEntry>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListSourceEntry {
    pub pipeline: String,
    pub adapter: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub discovery_adapter: Option<String>,
    pub components: Vec<String>,
}

impl ListSourcesOutput {
    pub fn new(sources: Vec<ListSourceEntry>) -> Self {
        Self {
            version: VERSION.to_string(),
            command: "list_sources".to_string(),
            sources,
        }
    }
}

/// JSON output for `rocky compare`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CompareOutput {
    pub version: String,
    pub command: String,
    pub filter: String,
    pub tables_compared: usize,
    pub tables_passed: usize,
    pub tables_warned: usize,
    /// Targets with no confirmed production object. These do not fail the run.
    pub tables_no_baseline: usize,
    pub tables_failed: usize,
    pub results: Vec<TableCompareResult>,
    pub overall_verdict: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TableCompareResult {
    pub production_table: String,
    pub shadow_table: String,
    pub row_count_match: bool,
    /// Null when the warehouse count could not be read.
    pub production_count: Option<u64>,
    /// Null when the warehouse count could not be read.
    pub shadow_count: Option<u64>,
    /// Null unless both counts were read.
    pub row_count_diff_pct: Option<f64>,
    pub schema_match: bool,
    pub schema_diffs: Vec<String>,
    pub verdict: String,
    /// Read errors for an `error` row, or threshold reasons for `warn`/`fail`.
    /// Empty for `pass`.
    pub reasons: Vec<String>,
}

/// JSON output for `rocky compact`.
///
/// Two shapes share this struct:
///
/// - **Single-model (`rocky compact <fqn>`)**: `model` is set; `scope`,
///   `catalog`, `tables`, and `totals` are absent. Byte-stable with
///   envelopes that predate the catalog-scope flag.
/// - **Catalog scope (`rocky compact --catalog <name>`)**: `model` is
///   absent, `scope = "catalog"`, `catalog` is set, `tables` keys per-FQN
///   statement bundles, and `totals` carries aggregate counts. The flat
///   `statements` field still carries every SQL statement across all
///   tables for consumers that just iterate it.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct CompactOutput {
    pub version: String,
    pub command: String,
    /// Set when invoked as `rocky compact <fqn>`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Set when invoked as `rocky compact --catalog <name>`. Stores the
    /// catalog identifier as resolved (lowercased to match the
    /// managed-table resolver's normalization).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    /// `"catalog"` for the catalog-scoped path; absent for single-model
    /// invocations to keep their envelope byte-stable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub dry_run: bool,
    pub target_size_mb: u64,
    /// Flat list of every SQL statement across every table. Single-model
    /// invocations have one bundle here; `--catalog` invocations have
    /// the concatenation of every per-table bundle (in the same order
    /// as `tables`'s key iteration order).
    pub statements: Vec<NamedStatement>,
    /// Per-table breakdown, keyed by fully-qualified table name. Present
    /// only on `--catalog` invocations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tables: Option<BTreeMap<String, CompactTableEntry>>,
    /// Aggregate counts across the catalog. Present only on `--catalog`
    /// invocations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub totals: Option<CompactTotals>,
    /// Plan identifier (full 64-char blake3 hex). Populated when the plan is
    /// persisted to `.rocky/plans/` so it can be applied later via
    /// `rocky compact apply <plan_id>`. Absent when plan persistence is skipped
    /// (e.g. `--measure-dedup` path).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
}

/// Per-table compaction plan inside a `--catalog` envelope.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct CompactTableEntry {
    pub statements: Vec<NamedStatement>,
}

/// Aggregate counts over a `rocky compact --catalog` invocation.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct CompactTotals {
    pub table_count: usize,
    pub statement_count: usize,
}

/// Named SQL statement (purpose + sql), reused by compact and archive.
///
/// `sql` is optional in preparation for the v2 persisted plan format
/// (Cluster 3 C — "SQL as `.o` files"). Today's emission path always
/// populates `Some(string)` for both stdout JSON and the persisted plan;
/// the v2 format will write `None` and rely on the apply path to
/// regenerate SQL from the plan's typed IR.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct NamedStatement {
    pub purpose: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sql: Option<String>,
}

/// JSON output for `rocky archive`.
///
/// Mirrors [`CompactOutput`]: single-model invocations populate `model`
/// and leave the catalog-scope fields absent; `--catalog` invocations
/// populate `catalog`, `scope = "catalog"`, `tables`, and `totals`. The
/// flat `statements` list carries every statement across every table.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct ArchiveOutput {
    pub version: String,
    pub command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Set when invoked as `rocky archive --catalog <name>`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    /// `"catalog"` for the catalog-scoped path; absent for single-model
    /// invocations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub older_than: String,
    pub older_than_days: u64,
    pub dry_run: bool,
    pub statements: Vec<NamedStatement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tables: Option<BTreeMap<String, ArchiveTableEntry>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub totals: Option<ArchiveTotals>,
    /// Plan identifier (full 64-char blake3 hex). Populated when the plan is
    /// persisted to `.rocky/plans/` so it can be applied later via
    /// `rocky archive apply <plan_id>`. Absent when plan persistence is skipped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
}

/// Per-table archive plan inside a `--catalog` envelope.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct ArchiveTableEntry {
    pub statements: Vec<NamedStatement>,
}

/// Aggregate counts over a `rocky archive --catalog` invocation.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct ArchiveTotals {
    pub table_count: usize,
    pub statement_count: usize,
}

/// Result of executing one SQL statement during `rocky compact apply` or
/// `rocky archive apply`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct StatementResult {
    /// Human-readable purpose label (mirrors `NamedStatement.purpose`).
    pub purpose: String,
    /// The SQL that was executed.
    pub sql: String,
    /// Whether the adapter accepted the statement without error.
    pub success: bool,
    /// Execution duration in milliseconds. Zero when execution was skipped
    /// due to a prior statement failure in the same apply run.
    pub duration_ms: u64,
    /// Adapter error message. `None` when `success == true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// JSON output for `rocky compact apply <plan_id>`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CompactApplyOutput {
    pub version: String,
    pub command: String,
    /// The plan that was applied.
    pub plan_id: String,
    pub executed_at: DateTime<Utc>,
    /// Per-statement results, in the order they were executed.
    pub statements: Vec<StatementResult>,
    /// `true` when all statements succeeded; `false` on the first failure
    /// (remaining statements are still reported with `success: false`
    /// and `duration_ms: 0`).
    pub success: bool,
}

/// JSON output for `rocky archive apply <plan_id>`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ArchiveApplyOutput {
    pub version: String,
    pub command: String,
    /// The plan that was applied.
    pub plan_id: String,
    pub executed_at: DateTime<Utc>,
    /// Per-statement results, in the order they were executed.
    pub statements: Vec<StatementResult>,
    /// `true` when all statements succeeded; `false` on the first failure.
    pub success: bool,
}

// ---------------------------------------------------------------------------
// Plan + Apply spine (Cluster 3 B, Phase 2)
// ---------------------------------------------------------------------------

/// Operational metadata persisted by `rocky plan` for a run-kind plan.
///
/// ## Design note: operational-metadata-only (no full IR)
///
/// `ProjectIr` round-trip via serde would be a substantial refactor and
/// is deferred to a future phase. Instead we persist the flags that
/// produced this plan — `rocky apply` re-derives the `ProjectIr` by
/// re-compiling with the same flags. The trade-off: apply always re-compiles
/// (fast, CPU-only, no network) rather than deserialising a potentially
/// large IR snapshot. Phase 3 can sharpen this if re-execution from the
/// pinned record without re-compile becomes a requirement.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunPlan {
    /// Optional filter that was passed to `rocky plan` (e.g. `"client=acme"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// Pipeline name if `--pipeline` was specified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// Single compiled model to execute (`--model`). Skips replication.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Branch name if `--branch` was specified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Single partition key (`--partition`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// Range lower bound (`--from`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_from: Option<String>,
    /// Range upper bound (`--to`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_to: Option<String>,
    /// Whether `--latest` was specified.
    #[serde(default)]
    pub latest: bool,
    /// Whether `--missing` was specified. Resolved against the state store
    /// at apply time (the partition set is computed when the plan is
    /// applied, not when it is planned).
    #[serde(default)]
    pub missing: bool,
    /// Lookback window (`--lookback`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lookback: Option<u32>,
    /// Partition parallelism (`--parallel`, default 1).
    #[serde(default = "default_parallel")]
    pub parallel: u32,
    /// Whether `--all` was passed (run both replication and models).
    #[serde(default)]
    pub run_all: bool,
    /// Optional governance environment (`--env`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// Models directory used for transformation execution (`--models`).
    /// Defaults to `models/` when unset, resolved relative to the config.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models_dir: Option<String>,
    /// Resume a failed run by `run_id` (`--resume`). At apply time this is
    /// passed through to the run path unchanged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<String>,
    /// Resume the most recent failed run (`--resume-latest`). The actual
    /// `run_id` is resolved against the state store at apply time.
    #[serde(default)]
    pub resume_latest: bool,
    /// Run in shadow mode (`--shadow`). When set, `shadow_suffix` /
    /// `shadow_schema` describe the shadow target. Mutually exclusive with
    /// `branch`; clap rejects the combination at plan time.
    #[serde(default)]
    pub shadow: bool,
    /// Suffix appended to table names in shadow mode (`--shadow-suffix`).
    /// Only meaningful when `shadow == true` or `branch.is_some()`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadow_suffix: Option<String>,
    /// Override schema for shadow tables (`--shadow-schema`).
    /// Only meaningful when `shadow == true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadow_schema: Option<String>,
    /// Run all pipelines as a unified DAG (`--dag`). When `true`, apply
    /// dispatches to the DAG runner instead of the standard run path.
    #[serde(default)]
    pub dag: bool,
    /// Caller-supplied idempotency key (`--idempotency-key` or
    /// `ROCKY_IDEMPOTENCY_KEY`). Different keys produce different plan_ids
    /// (the hash discriminates) — there is no key-rewriting at apply time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Governance override resolved at plan time from `--governance-override`
    /// (`@file.json` is read at plan time; the parsed struct is persisted so
    /// apply does not need filesystem access to the original file).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub governance_override: Option<rocky_core::config::GovernanceOverride>,
    /// Qualified model names discovered at plan time. Used to populate
    /// `PlanOutput.models` and surfaced in `rocky apply` dry-run info.
    /// Re-derived at apply time via recompile; this list is informational.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<String>,
    /// Execution layers (topological order) discovered at plan time.
    /// Informational — re-derived at apply time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub execution_layers: Vec<Vec<String>>,
    /// Product identity this plan fulfils (e.g. `"product:revenue_daily"`).
    /// Opaque to the engine — never parsed, only carried in the hashed
    /// payload and compared for equality. Set together with `spec_digest`
    /// or not at all. When unset the serialized payload is byte-identical
    /// to the pre-product shape, so every legacy plan_id stays stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub product_id: Option<String>,
    /// Digest of the approved product spec this plan was authored against
    /// (e.g. `"sha256:<hex>"`). Opaque to the engine; `rocky apply
    /// --expect-spec-digest` compares it for equality and a plan carrying
    /// it refuses a bare apply. Set together with `product_id` or not at
    /// all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_digest: Option<String>,
    /// The stated intent of the change this plan carries (`rocky plan
    /// --intent <intent>`). **Experimental.** Recorded so the plan says what
    /// its author claimed. The verdict that checks the claim is NOT
    /// persisted: plan files are a trusted input (#1943), so an unsigned
    /// verdict here would be forgeable. When unset the serialized payload is
    /// byte-identical to the pre-intent shape, so every legacy plan_id stays
    /// stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<PlanIntent>,
}

fn default_parallel() -> u32 {
    1
}

// ---------------------------------------------------------------------------
// Supervised backfill (propose-only)
// ---------------------------------------------------------------------------

/// The composed, review-gated recovery plan emitted by `rocky backfill`.
///
/// A backfill re-runs *existing* recipes over a scoped window — it never
/// rewrites SQL to "fix" data. The command composes the set of models to
/// rebuild (the affected models plus their downstream lineage closure), the
/// order to rebuild them in, the partition window where models are
/// partitioned, and an estimated cost. The plan is persisted and **always**
/// requires a human sign-off (`rocky review <plan-id> --approve`) before
/// `rocky apply` will execute it, regardless of any configured policy —
/// backfills are where blast radius hides.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct BackfillOutput {
    /// Rocky version that composed the plan.
    pub version: String,
    /// Always `"backfill"`.
    pub command: String,
    /// What surfaced the affected models: `"manual"` (explicit `--model`) or
    /// `"last_run_failure"` (seeded from the previous run's failed models,
    /// i.e. the contained/quarantined window).
    pub trigger: String,
    /// The persisted plan identifier (64-char blake3 hex). Feed it to
    /// `rocky review <plan-id> --approve` then `rocky apply <plan-id>`.
    pub plan_id: String,
    /// Always `true` — a backfill plan is unconditionally review-gated.
    pub requires_review: bool,
    /// The models that triggered the backfill (the failure/gap seeds), before
    /// the downstream closure is added.
    pub seed_models: Vec<String>,
    /// The full set of models to rebuild — the seeds plus their downstream
    /// lineage closure — in topological (dependency-first) order.
    pub models: Vec<String>,
    /// Topological execution layers over the closure. Models in the same layer
    /// are independent; each layer runs after the previous completes.
    pub execution_layers: Vec<Vec<String>>,
    /// Partition window applied to partitioned models in the closure, when a
    /// `--from`/`--to` range was supplied. Absent when the backfill is a full
    /// rebuild of each model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_scope: Option<BackfillPartitionScope>,
    /// Best-effort cost projection for the rebuild. Always an *estimate*.
    pub cost_estimate: BackfillCostEstimate,
    /// The exact command that clears the review gate.
    pub review_command: String,
    /// The exact command that executes the plan once reviewed.
    pub apply_command: String,
    /// Composition warnings the reviewer must weigh before approving. Today:
    /// `incremental` / `microbatch` closure members, whose transformation
    /// re-run is a bare `INSERT INTO … <model SQL>` — depending on the model's
    /// own filtering it appends duplicate rows or loads nothing, rather than
    /// rebuilding a window. Empty (and omitted from JSON) when the closure
    /// carries no such member.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Human-readable one-line summary.
    pub message: String,
}

/// The partition window a backfill scopes partitioned models to.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct BackfillPartitionScope {
    /// Range lower bound (`--from`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Range upper bound (`--to`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// The closure models that declare a partitioned (`time_interval`)
    /// materialization — the ones the window actually applies to. Empty when
    /// no model in the closure is partitioned (the window is then inert).
    pub models: Vec<String>,
}

/// A best-effort, label-as-estimate cost projection for a backfill.
///
/// The projection re-uses the same historical-observed cost formula as
/// `rocky cost`: each closure model's most recent recorded execution is
/// priced by the warehouse cost model. It is offline (no warehouse
/// round-trip) and therefore approximate — `is_estimate` is always `true`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct BackfillCostEstimate {
    /// Always `true` — this is a projection, not a measured cost.
    pub is_estimate: bool,
    /// How the figure was derived: `"historical_observed"` when at least one
    /// closure model had a prior execution to price, else `"unavailable"`.
    pub basis: String,
    /// Summed estimated compute cost in USD, or `None` when no closure model
    /// has priced execution history (or the warehouse is unbilled, e.g.
    /// DuckDB).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cost_usd: Option<f64>,
    /// Per-model breakdown, in closure order.
    pub per_model: Vec<BackfillModelCost>,
}

/// Per-model entry in a [`BackfillCostEstimate`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct BackfillModelCost {
    /// The model name.
    pub model_name: String,
    /// Estimated compute cost in USD for one rebuild, or `None` when the model
    /// has no priced execution history.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Observed duration (ms) of the priced historical execution, when found.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// The run the historical figure was read from, for provenance.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_run_id: Option<String>,
}

/// Current version of the `rocky dag` graph-export contract.
///
/// See [`DagOutput::schema_version`] for the bump policy.
fn default_dag_schema_version() -> String {
    "1".to_string()
}

// Phase 2 plan-spine note: plan_id / plan_kind / created_at / models /
// execution_layers fields are added directly to `PlanOutput` (inline fields,
// not a wrapper) so the existing `"plan"` command wire key in
// `parse_rocky_output` works unchanged. All fields use `skip_serializing_if`
// so existing consumers and fixtures remain byte-stable when the compile path
// is absent.

/// A connector snapshot recorded in a `ReplicationPlan` for stale-source
/// detection at apply time.
///
/// Volatile fields are intentionally omitted: `last_sync_at` is a
/// wall-clock value that wiggles every sync, and the adapter-namespaced
/// `metadata` map can include fields like rate-limit counters that
/// change without altering the replication contract. Only the identity
/// of the source (`id`, `schema`, `source_type`) and the table list
/// (sorted, name + row_count) influence the plan_id digest.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct ReplicationConnectorSnapshot {
    pub id: String,
    pub schema: String,
    pub source_type: String,
    /// Tables discovered for this connector. Sorted by `name` so the
    /// serialized payload is deterministic across discover runs.
    pub tables: Vec<ReplicationTableSnapshot>,
}

/// A table snapshot inside a `ReplicationConnectorSnapshot`.
///
/// `row_count` is captured when the discovery adapter surfaces it
/// (DuckDB does; Fivetran does not). Including the count in the
/// snapshot means a row-count change between plan and apply marks the
/// plan stale — that's intentional for the row-count-aware adapters,
/// since downstream materializations may depend on size class.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct ReplicationTableSnapshot {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
}

/// Plan payload persisted by `rocky plan` for a replication-only project.
///
/// A "replication-only" project is one with no `models/` directory (or
/// where `models/` exists but compile returns zero models). For those
/// the `RunPlan` spine has nothing to persist — there are no models
/// to re-derive at apply time. This payload captures the full
/// `RockyConfig` plus the discovered source state so the plan_id is
/// genuinely content-addressed: same config + same source state ⇒
/// same plan_id.
///
/// ## Design call: plan-time discovery (not apply-time)
///
/// Discovery already runs inside `rocky plan` today (the existing
/// statement preview iterates discovered connectors). Capturing the
/// snapshot in the plan payload is essentially free I/O-wise and
/// gives us a deterministic plan_id keyed on observable inputs.
/// Apply re-runs discovery and asserts the snapshot still matches —
/// any drift fails with a clear "re-plan and re-apply" error before
/// SQL is emitted.
///
/// ## What is NOT in the snapshot
///
/// - `last_sync_at` (volatile, not part of the replication contract)
/// - Adapter-namespaced `metadata` map (rate-limit counters etc.
///   change without altering what gets replicated)
///
/// Including those would invite "I planned, waited 5 minutes, and now
/// the plan is stale" surprises with no actionable difference.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ReplicationPlan {
    /// `--filter` passed to `rocky plan` (e.g. `"client=acme"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// `--pipeline` if specified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// `--env` for governance preview.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// `--idempotency-key` (or `ROCKY_IDEMPOTENCY_KEY`). Different keys
    /// produce different plan_ids — the hash discriminates, mirroring
    /// `RunPlan`'s behaviour.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// `--resume <run_id>` if set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<String>,
    /// `--resume-latest` toggle. Resolved against the state store at
    /// apply time, like `RunPlan.resume_latest`.
    #[serde(default)]
    pub resume_latest: bool,
    /// Run in shadow mode (`--shadow`), with `shadow_suffix` / `shadow_schema`
    /// describing the shadow target — the same contract as [`RunPlan`].
    ///
    /// Skipped when `false`, unlike `RunPlan.shadow` which always serializes.
    /// `plan_id` is `blake3({kind, payload})`, so emitting `"shadow": false`
    /// would give every unchanged replication project a new plan id purely
    /// because these fields were added. The asymmetry with `RunPlan` is
    /// deliberate and costs nothing: a plan that did not request shadow reads
    /// back identically either way.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shadow: bool,
    /// Suffix appended to table names in shadow mode (`--shadow-suffix`).
    ///
    /// `None` when shadow was not requested — the CLI normalises clap's
    /// `_rocky_shadow` default away before it reaches the plan, so this never
    /// carries a default nobody asked for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadow_suffix: Option<String>,
    /// Override schema for shadow tables (`--shadow-schema`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadow_schema: Option<String>,
    /// `--branch <name>`. Internally equivalent to `--shadow --shadow-schema
    /// <branch.schema_prefix>`, and clap rejects it combined with either, so
    /// `shadow` is `false` when this is set — persisting it is what stops a
    /// branch run from replaying as a production run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Governance override resolved at plan time from
    /// `--governance-override`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub governance_override: Option<rocky_core::config::GovernanceOverride>,
    /// Full `RockyConfig` snapshot, serialised after env-var
    /// substitution. Captured verbatim — apply does not try to extract
    /// "the replication-relevant subset" because that's a footgun: any
    /// hidden runtime dependency on a config field that isn't in the
    /// subset would silently break replay. Cheaper to keep the whole
    /// config and let the hash do its job.
    pub config_snapshot: serde_json::Value,
    /// A keyed digest of each top-level config section, taken over the
    /// RESOLVED values (#1919).
    ///
    /// Since #1919 `config_snapshot` holds each resolved `${VAR}` value as
    /// `${NAME}`, so an environment value that changes between plan and apply
    /// leaves it unchanged. These digests do change, and apply compares them.
    /// Keyed (BLAKE3 with the project's `.rocky/plan-digest.key`), so a short
    /// value cannot be guessed back from the plan file. Credentials still
    /// serialize as `"***"` and are not covered, as before.
    ///
    /// `None` on a plan written before this field. Its snapshot holds the
    /// resolved values, and apply compares those the old way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_digests: Option<std::collections::BTreeMap<String, String>>,
    /// Credential-free identity of the state authority this plan was reviewed
    /// against — which ledger holds its watermarks, freezes, budgets and
    /// idempotency keys.
    ///
    /// `config_snapshot` cannot answer this: `valkey_url` is redacted whole, so
    /// a Valkey A-to-B swap compares equal, and the resolved `--state-path`
    /// comes from the caller and never appears in the config. Without this a
    /// plan could pass the config comparison and still apply against a
    /// different ledger. Optional so plans written before this field still
    /// deserialize; absent means "not recorded", and apply skips the check
    /// rather than refusing every older plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_authority: Option<String>,
    /// Discovered connectors sorted by `id`. Tables within each
    /// connector are sorted by `name`. Apply re-discovers and asserts
    /// byte-equality against this snapshot before running SQL.
    pub source_state_snapshot: Vec<ReplicationConnectorSnapshot>,
}

/// JSON output for `rocky apply <plan-id>`.
///
/// Wraps the inner apply output (compact / archive / run) with a top-level
/// `plan_id` envelope so consumers can correlate the apply result back to the
/// plan that generated it without examining the inner payload's command field.
///
/// ## Shape decision: envelope (not discriminated enum)
///
/// A discriminated enum with `CompactApplyOutput | ArchiveApplyOutput | RunOutput`
/// would produce noisier `JsonSchema` derivations (nested `oneOf` with
/// overlapping field names). An envelope with `inner: serde_json::Value` is
/// simpler and lets consumers fall back to the per-command schema they already
/// know for the `command` field (`"compact apply"` / `"archive apply"` / `"run"`).
#[derive(Debug, Serialize, JsonSchema)]
pub struct ApplyOutput {
    pub version: String,
    /// Always `"apply"` — the top-level command selector in `parse_rocky_output`.
    pub command: String,
    /// The plan that was applied (full 64-char blake3 hex).
    pub plan_id: String,
    /// `PlanKind` wire name: `"compact"`, `"archive"`, or `"run"`.
    pub plan_kind: String,
    /// Whether all statements / materializations succeeded.
    pub success: bool,
    /// The full inner apply result, embedded verbatim. Shape depends on
    /// `plan_kind`:
    /// - `"compact"` → `CompactApplyOutput`
    /// - `"archive"` → `ArchiveApplyOutput`
    /// - `"run"`     → `RunOutput`
    pub result: serde_json::Value,
}

/// JSON output for `rocky compact --measure-dedup` (Layer 0 storage experiment).
///
/// Measures cross-table partition dedup across all Rocky-managed tables in
/// a project. The `raw` and `semantic` numbers are both **partition-level
/// lower bounds** on byte-level dedup — two partitions that share 99% of
/// their row groups but differ on a single row will appear fully distinct
/// here. The optional `calibration` block (populated by `--calibrate-bytes`)
/// hashes actual row-group bytes on a sampled subset of tables to give a
/// sharper, more expensive second number.
///
/// The measurement is **engine-scoped**: warehouse-native `HASH()` is not
/// portable across engines (Databricks ≠ Snowflake ≠ DuckDB), so the
/// `engine` field must be carried with any published result.
#[derive(Debug, Serialize, JsonSchema)]
pub struct CompactDedupOutput {
    pub version: String,
    pub command: String,
    /// Warehouse engine identifier (`"databricks"`, `"snowflake"`, `"duckdb"`).
    /// Measurements are not comparable across engines because `HASH()` is
    /// not portable.
    pub engine: String,
    /// Project name from `rocky.toml`.
    pub project: String,
    /// Whether the measurement was scoped to Rocky-managed tables
    /// (`"managed"`) or included all warehouse tables (`"all"`).
    pub scope: String,
    pub tables_scanned: usize,
    pub partitions_scanned: usize,
    /// Dedup computed over all columns (what a byte-level chunk store
    /// would actually deduplicate).
    pub raw: DedupSummary,
    /// Dedup computed after excluding Rocky-owned metadata columns. The
    /// gap between `raw` and `semantic` is "dedup we'd unlock if we
    /// ignored Rocky's own per-row metadata."
    pub semantic: DedupSummary,
    /// Columns excluded from the `semantic` hash.
    pub excluded_columns: Vec<String>,
    /// Top-N table pairs by shared partition count (from the `semantic`
    /// measurement).
    pub top_dedup_pairs: Vec<DedupPair>,
    /// Per-table breakdown showing which tables contribute most to the
    /// duplicate set.
    pub per_table: Vec<TableDedupContribution>,
    /// Byte-level calibration on a sampled subset of tables. Present only
    /// when `--calibrate-bytes` was passed. Produces a sharper estimate
    /// at the cost of pulling raw rows and hashing them locally.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub calibration: Option<ByteCalibration>,
    pub measured_at: DateTime<Utc>,
    pub duration_ms: u64,
}

/// Summary of a single dedup measurement (raw or semantic).
///
/// `dedup_ratio` is a **lower bound** on true byte-level dedup — see the
/// docstring on [`CompactDedupOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct DedupSummary {
    pub total_rows: u64,
    pub unique_partitions: usize,
    pub duplicate_partitions: usize,
    /// 0.0..=1.0. Partition-level lower bound on byte-level dedup.
    pub dedup_ratio: f64,
    /// 0.0..=100.0. Estimated storage savings if duplicate partitions
    /// were collapsed to a single copy.
    pub estimated_savings_pct: f64,
}

/// A pair of tables that share duplicate partitions.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DedupPair {
    pub table_a: String,
    pub table_b: String,
    pub shared_partitions: usize,
    pub shared_rows: u64,
}

/// Per-table contribution to the overall duplicate set.
#[derive(Debug, Serialize, JsonSchema)]
pub struct TableDedupContribution {
    pub table: String,
    pub partitions: usize,
    pub partitions_shared_with_others: usize,
    /// 0.0..=100.0. Share of this table's partitions that are duplicates
    /// of some other table's partitions.
    pub contribution_pct: f64,
}

/// Byte-level calibration block populated by `--calibrate-bytes`.
///
/// Samples a handful of tables (default: 3), pulls their rows via
/// `SELECT *`, hashes each row group with blake3 in-process, and
/// computes byte-level dedup on the sample. The `lower_bound_multiplier`
/// is the ratio `byte_dedup_pct / partition_dedup_pct` — it tells you
/// how much of a floor the cheap partition-level measurement actually is.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ByteCalibration {
    /// Which tables were hashed at byte level.
    pub tables_sampled: Vec<String>,
    /// Partition-level `SUM(HASH())` dedup recomputed on the sample
    /// (so it's directly comparable to `byte_dedup_pct`).
    pub partition_dedup_pct: f64,
    /// Byte-level blake3 dedup on the same sample.
    pub byte_dedup_pct: f64,
    /// `byte_dedup_pct / partition_dedup_pct`. A value >1.0 means the
    /// cheap partition-level measurement is genuinely underestimating.
    pub lower_bound_multiplier: f64,
}

/// JSON output for `rocky profile-storage`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ProfileStorageOutput {
    pub version: String,
    pub command: String,
    pub model: String,
    pub profile_sql: String,
    pub recommendations: Vec<EncodingRecommendationOutput>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct EncodingRecommendationOutput {
    pub column: String,
    pub data_type: String,
    pub estimated_cardinality: String,
    pub recommended_encoding: String,
    pub reasoning: String,
}

/// JSON output for `rocky import-dbt`.
///
/// The `report` field is the per-model migration report from
/// `rocky_compiler::import::report::generate_report`. We hold it as
/// `serde_json::Value` (typed as `any` in JSON Schema) to avoid pulling
/// `JsonSchema` derives all the way through `rocky-compiler::import`. The
/// downstream Pydantic/TS bindings will see it as a free-form object.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ImportDbtOutput {
    pub version: String,
    pub command: String,
    pub import_method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dbt_version: Option<String>,
    pub imported: usize,
    pub warnings: usize,
    pub failed: usize,
    pub sources_found: usize,
    pub sources_mapped: usize,
    pub tests_found: usize,
    pub tests_converted: usize,
    pub tests_converted_custom: usize,
    pub tests_skipped: usize,
    /// Total dbt unit-test definitions (`manifest.unit_tests`) seen
    /// across all imported manifests.
    #[serde(default)]
    pub unit_tests_found: usize,
    /// Number of dbt unit tests written as Rocky `[[test]]` blocks in
    /// per-model sidecar TOML files.
    #[serde(default)]
    pub unit_tests_converted: usize,
    /// Number of dbt unit tests dropped — orphan target model, non-`dict`
    /// fixture format, or otherwise unsupported shape.
    #[serde(default)]
    pub unit_tests_skipped: usize,
    /// Number of dbt resources the importer does not translate that were
    /// detected and skipped (snapshots, metrics, semantic models), plus the
    /// exposures and exposure dependencies that could not be carried over to
    /// a consumer.
    #[serde(default)]
    pub constructs_dropped: usize,
    /// Number of dbt exposures written as downstream consumers
    /// (`consumers/<name>.toml`).
    #[serde(default)]
    pub consumers_imported: usize,
    /// Number of dbt models whose enforced `contract` was written to a
    /// `{model}.contract.toml` but not fully: a column type Rocky has no name
    /// for, or a constraint Rocky does not check (`unique`, `check`, ...).
    #[serde(default)]
    pub contracts_dropped: usize,
    pub macros_detected: usize,
    pub imported_models: Vec<String>,
    pub warning_details: Vec<ImportDbtWarning>,
    /// Typed structured warnings — payload-carrying variants for dbt
    /// config Rocky can't auto-translate (dropped tags, dropped hooks,
    /// unresolvable macros, etc.). Coexists with `warning_details` —
    /// orchestrators that don't know about this field still see the
    /// flat string warnings under `warning_details`.
    #[serde(default)]
    pub structured_warnings: Vec<ImportDbtStructuredWarning>,
    pub failed_details: Vec<ImportDbtFailure>,
    /// Free-form per-model migration report payload.
    pub report: serde_json::Value,
    /// Metadata about the emitted Rocky repo. Present when `--output-dir`
    /// triggered repo emission (the default for `rocky import-dbt`).
    /// Absent when emission was skipped or failed before disk writes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub emission: Option<ImportDbtEmission>,
}

/// Files-on-disk metadata for the runnable Rocky repo emitted by
/// `rocky import-dbt --output-dir <out>`.
///
/// Consumers (Dagster, vscode) treat this block as the contract for "where
/// the importer wrote things." Absence of the block on `ImportDbtOutput`
/// means no repo was emitted (e.g. dry-run mode in a follow-up).
#[derive(Debug, Serialize, JsonSchema)]
pub struct ImportDbtEmission {
    /// Resolved output directory.
    pub out_dir: String,
    /// Path to the generated `rocky.toml`.
    pub rocky_toml_path: String,
    /// Path to the generated `MIGRATION-NOTES.md`.
    pub migration_notes_path: String,
    /// Number of dbt models successfully translated and written under `models/`.
    pub models_translated_count: usize,
    /// Number of dbt model files seen but not translated (failed entries).
    pub models_skipped_count: usize,
    /// Number of files copied from `<dbt_project>/seeds/` into `<out>/seeds/`.
    pub seeds_copied_count: usize,
    /// Rocky adapter type written into `[adapter]` (`duckdb` / `databricks` / …).
    pub adapter_type: String,
    /// dbt profile `type` value the importer mapped from. Useful when the
    /// caller passed `--target-adapter` and we want to surface the original.
    pub original_dbt_adapter_type: String,
    /// Env vars referenced by the emitted `[adapter]` block. Surfaced in
    /// `MIGRATION-NOTES.md` under "Required env vars".
    pub required_env_vars: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ImportDbtWarning {
    pub model: String,
    pub category: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<String>,
}

/// Lifecycle hook kind for [`ImportDbtStructuredWarning::DroppedHook`].
#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ImportDbtHookKind {
    Pre,
    Post,
}

/// Typed structured warning for dbt config that Rocky can't translate
/// automatically. Each variant carries the source payload so the
/// downstream UI (Dagster, VS Code) can route specific kinds into
/// per-kind UI affordances without parsing free-form text.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ImportDbtStructuredWarning {
    /// A dbt materialization with no direct Rocky equivalent. The
    /// importer fell back to the closest match (typically
    /// `full_refresh`).
    UnsupportedMaterialization {
        model: String,
        dbt_materialization: String,
        action: String,
    },
    /// `databricks_tags` block dropped — Rocky's `[classification]`
    /// block + `rocky-databricks` governance surface covers the same
    /// use case but requires manual config.
    DroppedDatabricksTags {
        model: String,
        tags: std::collections::BTreeMap<String, String>,
    },
    /// `pre_hook` or `post_hook` dropped — Rocky supports lifecycle
    /// hooks via the `[[hook]]` block in `rocky.toml`.
    DroppedHook {
        model: String,
        hook_kind: ImportDbtHookKind,
        sql: String,
    },
    /// `on_schema_change` dropped — Rocky exposes the equivalent via
    /// per-pipeline `[drift]` policy.
    DroppedOnSchemaChange {
        model: String,
        dbt_value: String,
        rocky_equivalent: String,
    },
    /// A custom Jinja macro call survived `dbt compile` — defined
    /// out-of-tree. The user needs to hand-port the macro.
    UnresolvableMacro {
        model: String,
        macro_name: String,
        first_call_site_line: usize,
    },
    /// A microbatch model is missing the required `event_time` field —
    /// the importer fell back to `full_refresh`.
    MicrobatchMissingEventTime { model: String },
    /// A dbt microbatch model was remapped: to an idempotent `merge`
    /// (`mapped_to = "merge"`) when it has a `unique_key`, or kept append-only
    /// (`mapped_to = "append"`) when it does not.
    MicrobatchMapped { model: String, mapped_to: String },
    /// A dbt construct the importer does not translate was detected and
    /// skipped (snapshot, source freshness, grants, meta, metric, semantic
    /// model, an exposure, or an exposure dependency that is not a model),
    /// surfaced so a migration is never silently lossy.
    DroppedConstruct {
        construct: String,
        name: String,
        detail: String,
    },
    /// A dbt model `contract` (`enforced: true`) was written to
    /// `{model}.contract.toml`, but part of it has no Rocky check.
    /// `typed_columns` counts columns whose `data_type` is left unchecked (no
    /// Rocky type for it on the manifest's warehouse). `not_null_constraints`
    /// counts `not_null` and `primary_key` constraints, which are not checked
    /// because Rocky cannot prove a column NOT NULL from the sources.
    /// `constraints` counts the others (`unique`, `check`, ...). Review the
    /// generated file.
    DroppedContract {
        model: String,
        typed_columns: usize,
        constraints: usize,
        not_null_constraints: usize,
        contract_path: String,
    },
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ImportDbtFailure {
    pub name: String,
    pub reason: String,
}

/// JSON output for `rocky hooks list`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct HooksListOutput {
    pub hooks: Vec<HookEntry>,
    pub total: usize,
    /// Configured `[hook.webhooks]` endpoints. Each URL is cut to its scheme
    /// and host, because a webhook URL often carries a token in its path or
    /// query. Empty for a project with no webhooks.
    pub webhooks: Vec<WebhookEntry>,
}

/// One configured webhook in [`HooksListOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct WebhookEntry {
    pub event: String,
    /// The endpoint's scheme and host only (`https://hooks.example.com`).
    /// Never the path, query, port or credentials. A URL that does not parse
    /// prints as `<redacted>`.
    pub url: String,
    pub method: String,
    pub timeout_ms: u64,
    pub on_failure: String,
    /// Whether the webhook is fire-and-forget.
    pub async_mode: bool,
    pub retry_count: u32,
    /// Names of the headers the webhook sets. Never their values.
    pub header_keys: Vec<String>,
    /// The preset the webhook was built from, when it names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct HookEntry {
    pub event: String,
    pub command: String,
    pub timeout_ms: u64,
    pub on_failure: String,
    pub env_keys: Vec<String>,
}

/// JSON output for `rocky validate-migration`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ValidateMigrationOutput {
    pub version: String,
    pub command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dbt_version: Option<String>,
    pub models_imported: usize,
    pub models_failed: usize,
    pub total_tests: usize,
    pub total_contracts: usize,
    pub total_warnings: usize,
    pub validations: Vec<ModelValidationOutput>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelValidationOutput {
    pub model: String,
    pub present_in_dbt: bool,
    pub present_in_rocky: bool,
    pub compile_ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dbt_description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rocky_intent: Option<String>,
    pub test_count: usize,
    pub contracts_generated: usize,
    pub warnings: Vec<String>,
}

/// JSON output for `rocky test-adapter`.
///
/// Mirrors `rocky_adapter_sdk::conformance::ConformanceResult` with the
/// status/category enums stringified, so we don't have to add `JsonSchema`
/// to the SDK crate.
#[derive(Debug, Serialize, JsonSchema)]
pub struct TestAdapterOutput {
    pub adapter: String,
    pub sdk_version: String,
    pub tests_run: usize,
    pub tests_passed: usize,
    pub tests_failed: usize,
    pub tests_skipped: usize,
    pub results: Vec<TestAdapterTestResult>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TestAdapterTestResult {
    pub name: String,
    /// Stringified `TestCategory`: "connection", "ddl", "dml", "query",
    /// "types", "dialect", "governance", "discovery", "batch_checks".
    pub category: String,
    /// Stringified `TestStatus`: "passed", "failed", "skipped".
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub duration_ms: u64,
}

// ---------------------------------------------------------------------------
// rocky lint
// ---------------------------------------------------------------------------

/// JSON output for `rocky lint`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LintOutput {
    pub version: String,
    pub command: String,
    /// Number of `.sql` files read.
    pub files_checked: usize,
    /// Findings left after any `--fix` pass, ordered by file, line and column.
    pub findings: Vec<LintFinding>,
    /// Finding counts by severity.
    pub counts: LintCounts,
    /// Findings `--fix` rewrote. `0` without `--fix`.
    pub fixed: usize,
    /// Files `--fix` changed.
    pub files_fixed: Vec<String>,
    /// Files whose SQL did not parse. The AST rules (`S001`, `S003`, `S004`)
    /// did not run on them; the text rules did.
    pub ast_rules_skipped: Vec<String>,
}

impl LintOutput {
    pub fn new(files_checked: usize) -> Self {
        LintOutput {
            version: VERSION.to_string(),
            command: "lint".to_string(),
            files_checked,
            findings: vec![],
            counts: LintCounts::default(),
            fixed: 0,
            files_fixed: vec![],
            ast_rules_skipped: vec![],
        }
    }
}

/// One `rocky lint` finding.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LintFinding {
    /// Rule code, e.g. `S001`.
    pub code: String,
    /// Short rule name, e.g. `ambiguous-column`.
    pub rule: String,
    pub severity: rocky_core::config::LintSeverity,
    pub file: String,
    /// 1-based line.
    pub line: u64,
    /// 1-based column, counted in characters.
    pub col: u64,
    pub message: String,
    /// Short suggestion for the fix.
    pub hint: String,
    /// `true` when `rocky lint --fix` can rewrite this finding.
    pub fixable: bool,
}

/// Finding counts by severity for `rocky lint`.
#[derive(Debug, Default, Serialize, JsonSchema)]
pub struct LintCounts {
    pub error: usize,
    pub warning: usize,
    pub info: usize,
}

/// JSON output for `rocky hooks test <event>`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct HooksTestOutput {
    pub event: String,
    /// One of "no_hooks", "continue", "abort".
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Free-form Debug rendering of the hook result, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
}

// ---------------------------------------------------------------------------
// rocky validate
// ---------------------------------------------------------------------------

/// JSON output for `rocky validate`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ValidateOutput {
    pub version: String,
    pub command: String,
    pub valid: bool,
    pub adapters: Vec<ValidateAdapterStatus>,
    pub pipelines: Vec<ValidatePipelineStatus>,
    pub models: ValidateModelsStatus,
    pub messages: Vec<ValidateMessage>,
}

/// Status of a single adapter in the validate output.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ValidateAdapterStatus {
    pub name: String,
    pub adapter_type: String,
    pub ok: bool,
}

/// Status of a single pipeline in the validate output.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ValidatePipelineStatus {
    pub name: String,
    pub pipeline_type: String,
    pub strategy: String,
    pub catalog_template: String,
    pub schema_template: String,
    pub ok: bool,
}

/// Status of the models directory in the validate output.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ValidateModelsStatus {
    pub found: bool,
    pub count: usize,
    pub dag_valid: bool,
}

/// A structured diagnostic message from `rocky validate`.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ValidateMessage {
    /// One of "ok", "warn", "error", "lint".
    pub severity: String,
    /// Machine-readable code (e.g. "V001", "L001").
    pub code: String,
    pub message: String,
    /// File path associated with this message, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// Config field path associated with this message, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
}

impl Default for ValidateOutput {
    fn default() -> Self {
        Self::new()
    }
}

impl ValidateOutput {
    pub fn new() -> Self {
        ValidateOutput {
            version: VERSION.to_string(),
            command: "validate".to_string(),
            valid: true,
            adapters: vec![],
            pipelines: vec![],
            models: ValidateModelsStatus {
                found: false,
                count: 0,
                dag_valid: false,
            },
            messages: vec![],
        }
    }

    /// Push a message and downgrade `valid` to false if severity is "error".
    ///
    /// A message can quote a config value, so its text prints each resolved
    /// `${VAR}` value as `${NAME}` (#1919). Every message goes through here.
    pub fn push(&mut self, mut msg: ValidateMessage) {
        if msg.severity == "error" {
            self.valid = false;
        }
        msg.message = rocky_core::secret_registry::render_placeholders(&msg.message);
        self.messages.push(msg);
    }
}

/// JSON output for `rocky seed`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SeedOutput {
    pub version: String,
    pub command: String,
    pub seeds_dir: String,
    pub tables_loaded: usize,
    pub tables_failed: usize,
    pub tables: Vec<SeedTableOutput>,
    pub duration_ms: u64,
}

/// A single seed table result within `SeedOutput`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SeedTableOutput {
    pub name: String,
    pub target: String,
    pub rows: usize,
    pub columns: usize,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// --- Load output ---

/// JSON output for `rocky connector test <name>`.
///
/// The command runs the connector once per `[[run]]` in its
/// `connector-test.toml`, feeding each run the state the run before it
/// returned. It loads nothing and saves no state.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ConnectorTestOutput {
    pub version: String,
    pub command: String,
    /// The `[connector.<name>]` key.
    pub connector: String,
    /// The test spec that was read.
    pub spec: String,
    /// `true` when every run passed every check.
    pub passed: bool,
    /// One entry per run that started, in order. A failed run stops the
    /// test, so later runs are not listed.
    pub runs: Vec<ConnectorTestRunOutput>,
    /// Problems that do not fail the test, such as a stale helper copy.
    pub warnings: Vec<String>,
}

/// One run of `rocky connector test`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ConnectorTestRunOutput {
    /// 1 for the first run.
    pub run: u32,
    /// The rows the spec expects.
    pub expected_rows: u64,
    /// The rows the connector wrote; absent when the run failed before its
    /// result was verified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    /// Parquet files the run wrote.
    pub files: u64,
    /// The state check the spec declares for this run, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_check: Option<ConnectorTestStateCheck>,
    pub passed: bool,
    /// Why the run failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A state check a `[[run]]` in `connector-test.toml` declares:
/// `unchanged` (the run must return the state it was given) or `advanced`
/// (the run must return another state).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorTestStateCheck {
    Unchanged,
    Advanced,
}

/// JSON output for `rocky load`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LoadOutput {
    pub version: String,
    pub command: String,
    pub source_dir: String,
    pub format: String,
    pub files_loaded: usize,
    pub files_failed: usize,
    pub total_rows: u64,
    pub total_bytes: u64,
    pub files: Vec<LoadFileOutput>,
    pub duration_ms: u64,
    /// Set by `rocky load --connector`: what the child connector run did.
    /// Absent for a load from a directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connector: Option<ConnectorLoadInfo>,
}

/// How a `rocky load --connector` run ended: `loaded` (the batch is in the
/// target table and the connector state is saved), `skipped` (another run
/// holds the claim for this batch, so nothing ran) or `failed` (see `error`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorLoadStatus {
    Loaded,
    Skipped,
    Failed,
}

/// Who supports a child connector, as its manifest declares: `reference`
/// (the author says the Rocky project maintains and tests it), `community`
/// (not tested in CI by the Rocky project) or `unknown` (the manifest does
/// not say). The author declares it. Rocky does not verify it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorSupportTier {
    Reference,
    Community,
    Unknown,
}

impl From<Option<rocky_core::connector::SupportTier>> for ConnectorSupportTier {
    fn from(tier: Option<rocky_core::connector::SupportTier>) -> Self {
        use rocky_core::connector::SupportTier;
        match tier {
            Some(SupportTier::Reference) => Self::Reference,
            Some(SupportTier::Community) => Self::Community,
            None => Self::Unknown,
        }
    }
}

/// The license a `rocky load` output reports when the manifest declares none.
pub const UNKNOWN_CONNECTOR_LICENSE: &str = "unknown";

/// The child connector part of a `rocky load --connector` result.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ConnectorLoadInfo {
    /// The `[connector.<name>]` key.
    pub name: String,
    pub status: ConnectorLoadStatus,
    /// Attempts that ran, counting the successful one. 0 when skipped.
    pub attempts: u32,
    /// Batches committed before this run.
    pub commit_seq_before: u64,
    /// Batches committed after this run. Equal to `commit_seq_before` unless
    /// `status` is `loaded`.
    pub commit_seq_after: u64,
    /// True when this run took over an expired in-flight claim. A prior run
    /// may then have promoted its batch before it crashed, and this run may
    /// load a duplicate batch.
    pub adopted_expired_claim: bool,
    /// The hosts the manifest declares. Declared, not enforced.
    pub egress_hosts: Vec<String>,
    /// The `license` the manifest declares, or `unknown` when it declares
    /// none. Declared, not checked.
    pub license: String,
    /// The `support_tier` the manifest declares, or `unknown`.
    pub support_tier: ConnectorSupportTier,
    /// Why the run failed. Present only when `status` is `failed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A single file result within `LoadOutput`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct LoadFileOutput {
    pub file: String,
    pub target: String,
    pub rows_loaded: u64,
    pub bytes_read: u64,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Result of the data-contract gate, when the load pipeline declares a
    /// contract. `None` for ungated loads. On a failed gate the data was not
    /// promoted to the target; the violations explain why.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract: Option<rocky_core::contracts::ContractResult>,
}

// --- Snapshot output ---

/// Output for `rocky snapshot --output json`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SnapshotOutput {
    pub version: String,
    pub command: String,
    pub pipeline: String,
    pub source: String,
    pub target: String,
    pub dry_run: bool,
    pub steps_total: usize,
    pub steps_ok: usize,
    pub steps: Vec<SnapshotStepOutput>,
    pub duration_ms: u64,
}

/// A single SQL step within a snapshot run.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SnapshotStepOutput {
    pub step: String,
    pub sql: String,
    pub status: String,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// --- Docs output ---

/// Output for `rocky docs --output json`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DocsOutput {
    pub version: String,
    pub command: String,
    pub output_path: String,
    pub models_count: usize,
    pub pipelines_count: usize,
    pub duration_ms: u64,
    /// What was written: `site` (a directory), `html` (one file) or
    /// `parquet` (a directory of tables).
    pub format: String,
    /// External tables the models read.
    pub sources_count: usize,
    /// Downstream consumers (`consumers/`) the documentation lists.
    pub consumers_count: usize,
    /// Files written, relative to `output_path` (for `html`, the file name).
    pub files: Vec<String>,
}

const VERSION: &str = env!("CARGO_PKG_VERSION");

impl DiscoverOutput {
    pub fn new(sources: Vec<SourceOutput>) -> Self {
        DiscoverOutput {
            version: VERSION.to_string(),
            command: "discover".to_string(),
            sources,
            checks: None,
            excluded_tables: vec![],
            failed_sources: vec![],
            schemas_cached: 0,
            new_sources: vec![],
            collision_candidates: vec![],
            sync_trigger: false,
        }
    }

    /// Set whether the pipeline starts its own source syncs and return self.
    #[must_use]
    pub fn with_sync_trigger(mut self, sync_trigger: bool) -> Self {
        self.sync_trigger = sync_trigger;
        self
    }

    /// Attach the projected pipeline checks config and return self.
    #[must_use]
    pub fn with_checks(mut self, checks: Option<ChecksConfigOutput>) -> Self {
        self.checks = checks;
        self
    }

    /// Attach the list of tables filtered out of `sources` and return self.
    #[must_use]
    pub fn with_excluded_tables(mut self, excluded: Vec<ExcludedTableOutput>) -> Self {
        self.excluded_tables = excluded;
        self
    }

    /// Attach the list of sources whose discovery fetch failed and return self.
    #[must_use]
    pub fn with_failed_sources(mut self, failed: Vec<FailedSourceOutput>) -> Self {
        self.failed_sources = failed;
        self
    }

    /// Record the number of schema-cache entries written by
    /// `rocky discover --with-schemas` and return self.
    ///
    /// Zero is the canonical "flag absent" value and is skipped from the
    /// wire format (see the `#[serde(skip_serializing_if = "is_zero")]`
    /// attribute on the field).
    #[must_use]
    pub fn with_schemas_cached(mut self, schemas_cached: usize) -> Self {
        self.schemas_cached = schemas_cached;
        self
    }

    /// Attach the list of first-seen source schemas (opt-in via the
    /// discovery config's `report_new_sources`) and return self.
    #[must_use]
    pub fn with_new_sources(mut self, new_sources: Vec<String>) -> Self {
        self.new_sources = new_sources;
        self
    }

    /// Attach detected cross-source collisions (opt-in via discovery's
    /// `on_collision`) and return self.
    #[must_use]
    pub fn with_collision_candidates(mut self, candidates: Vec<CollisionCandidateOutput>) -> Self {
        self.collision_candidates = candidates;
        self
    }
}

impl ChecksConfigOutput {
    /// Project the engine `ChecksConfig` into its CLI output shape.
    ///
    /// `executed_kinds` is the set of check kinds the pipeline type actually
    /// runs (see `PipelineConfig::executed_check_kinds`) — names are projected
    /// only for kinds the runner will execute, so discover never advertises a
    /// check that won't produce a result. `sources` supplies the
    /// `(source_type, table)` pairs the projection (and the cross-source
    /// overlap grouping) needs. Returns `None` when nothing is surfaced.
    pub fn from_engine(
        cfg: &rocky_core::config::ChecksConfig,
        executed_kinds: &[rocky_core::checks::CheckKind],
        sources: &[SourceOutput],
    ) -> Option<Self> {
        use rocky_core::checks::CheckKind;

        let freshness = cfg.freshness.as_ref().map(|f| FreshnessConfigOutput {
            threshold_seconds: f.thresholds().budget_seconds().unwrap_or(0),
        });

        let mut configured_checks: BTreeMap<String, Vec<ResolvedCheckNameOutput>> = BTreeMap::new();

        // (source_type, table) pairs across discovered sources.
        let pairs: Vec<(String, String)> = sources
            .iter()
            .flat_map(|s| {
                s.tables
                    .iter()
                    .map(move |t| (s.source_type.clone(), t.name.clone()))
            })
            .collect();
        let unique_tables: std::collections::BTreeSet<&str> =
            pairs.iter().map(|(_, t)| t.as_str()).collect();

        // Every discovered table gets the full per-table derivation: custom,
        // null_rate, assertions ON THIS TABLE, and cross_source_overlap when
        // it has ≥2 siblings under the same source type. Shared with the
        // pre-run collision guards (`rocky-core::config`, `rocky-cli`'s
        // `run.rs`) so none of the three can disagree about which names a
        // table emits (#1941).
        for &table in &unique_tables {
            let sibling_source_types: Vec<String> = pairs
                .iter()
                .filter(|(_, t)| t == table)
                .map(|(source_type, _)| source_type.clone())
                .collect();
            let names = rocky_core::config::resolved_check_names_for_table(
                cfg,
                executed_kinds,
                table,
                &sibling_source_types,
            );
            if names.is_empty() {
                continue;
            }
            configured_checks
                .entry(table.to_string())
                .or_default()
                .extend(names.into_iter().map(|n| ResolvedCheckNameOutput {
                    name: n.name,
                    kind: n.kind.as_str().to_string(),
                    candidate: n.candidate,
                }));
        }

        // An assertion whose table was NOT among the discovered tables still
        // gets its resolved name projected — `rocky discover` declares the
        // spec even though this snapshot didn't discover the table, so a
        // consumer can pre-declare it before the table shows up. Unlike the
        // discovered-table loop above this does not also add custom/null_rate
        // entries for that table: those apply only once the table is
        // actually materialized, which this snapshot has no evidence of.
        if executed_kinds.contains(&CheckKind::Assertions) {
            for assertion in &cfg.assertions {
                if unique_tables.contains(assertion.table.as_str()) {
                    continue; // already covered by the loop above
                }
                configured_checks
                    .entry(assertion.table.clone())
                    .or_default()
                    .push(ResolvedCheckNameOutput {
                        name: assertion.resolved_name(),
                        kind: "assertion".into(),
                        candidate: false,
                    });
            }
        }

        if freshness.is_none() && configured_checks.is_empty() {
            return None;
        }
        Some(ChecksConfigOutput {
            freshness,
            configured_checks,
        })
    }
}

#[cfg(test)]
mod checks_config_projection_tests {
    use super::*;
    use rocky_core::checks::CheckKind;

    fn source(source_type: &str, table: &str) -> SourceOutput {
        SourceOutput {
            id: format!("{source_type}.{table}"),
            components: IndexMap::new(),
            source_type: source_type.to_string(),
            last_sync_at: None,
            tables: vec![TableOutput {
                name: table.to_string(),
                row_count: None,
            }],
            metadata: IndexMap::new(),
        }
    }

    fn checks_cfg() -> rocky_core::config::ChecksConfig {
        toml::from_str(
            r#"
null_rate = { columns = ["amount"], threshold = 0.1 }
cross_source_overlap = { keys = ["id"] }

[[custom]]
name = "has_rows"
sql = "SELECT COUNT(*) FROM {table}"
threshold = 1

[[assertions]]
name = "id_not_null"
table = "orders"
type = "not_null"
column = "id"
"#,
        )
        .unwrap()
    }

    #[test]
    fn replication_projects_all_kinds_with_overlap_marked_candidate() {
        // Two sources sharing (source_type, table) form an overlap sibling group.
        let sources = vec![source("duckdb", "orders"), source("duckdb", "orders")];
        let out = ChecksConfigOutput::from_engine(
            &checks_cfg(),
            rocky_core::config::ReplicationPipelineConfig::EXECUTED_CHECK_KINDS,
            &sources,
        )
        .expect("projection present");

        let names = &out.configured_checks["orders"];
        let by_name: std::collections::HashMap<&str, &ResolvedCheckNameOutput> =
            names.iter().map(|n| (n.name.as_str(), n)).collect();
        assert!(by_name.contains_key("has_rows"));
        assert!(by_name.contains_key("null_rate:amount"));
        assert!(by_name.contains_key("id_not_null"));
        let overlap = by_name
            .get("cross_source_overlap:duckdb.orders")
            .expect("overlap name projected");
        assert!(overlap.candidate, "overlap names must be marked candidate");
        // The exact-name checks are not candidates.
        assert!(!by_name["has_rows"].candidate);
    }

    #[test]
    fn gates_out_kinds_the_pipeline_type_does_not_run() {
        // A quality-style executed set runs custom + assertions but NOT
        // null_rate / cross_source_overlap — those must not be projected.
        let sources = vec![source("duckdb", "orders")];
        let executed = &[
            CheckKind::RowCount,
            CheckKind::Custom,
            CheckKind::Assertions,
        ];
        let out = ChecksConfigOutput::from_engine(&checks_cfg(), executed, &sources)
            .expect("custom + assertion still project");

        let names: Vec<&str> = out.configured_checks["orders"]
            .iter()
            .map(|n| n.name.as_str())
            .collect();
        assert!(names.contains(&"has_rows"));
        assert!(names.contains(&"id_not_null"));
        assert!(
            !names.iter().any(|n| n.starts_with("null_rate")),
            "null_rate must be gated out: {names:?}"
        );
        assert!(
            !names.iter().any(|n| n.starts_with("cross_source_overlap")),
            "cross_source_overlap must be gated out: {names:?}"
        );
    }
}

/// Governance audit-trail values threaded into
/// [`RunOutput::to_run_record`] at run finalise time. Mirrors the 8
/// audit fields on [`rocky_core::state::RunRecord`] (§1.4).
///
/// Populated once per invocation by
/// `rocky_cli::commands::run_audit::AuditContext::detect` and then
/// re-used for every `persist_run_record` call site (model-only
/// happy path, interrupted, replication main exit). Re-collecting at
/// every call site would stamp the interrupted exit path with a
/// different `hostname` than the initial claim on a machine that
/// changed identity mid-run — unlikely, but trivially prevented by
/// caching the bundle up front.
#[derive(Debug, Clone)]
pub struct RunRecordAudit {
    pub triggering_identity: Option<String>,
    pub actor: Option<rocky_core::config::PrincipalRef>,
    pub session_source: rocky_core::state::SessionSource,
    pub git_commit: Option<String>,
    pub git_branch: Option<String>,
    pub idempotency_key: Option<String>,
    pub target_catalog: Option<String>,
    pub hostname: String,
    pub rocky_version: String,
    /// The named Rocky branch this run wrote to (`rocky run --branch
    /// <name>`), or `None`. See `RunRecord::rocky_branch` (#2032) — this is
    /// NOT `git_branch`.
    pub rocky_branch: Option<String>,
    pub run_scope: rocky_core::state::RunScope,
}

impl RunRecordAudit {
    /// Test-only constructor — every field set to a sentinel that
    /// makes any field confusion in a unit test obvious. Never used
    /// outside `#[cfg(test)]` call sites, so the `_test` suffix is an
    /// API tripwire rather than an invariant.
    #[cfg(test)]
    pub fn test_sentinels() -> Self {
        Self {
            triggering_identity: None,
            actor: None,
            session_source: rocky_core::state::SessionSource::Cli,
            git_commit: None,
            git_branch: None,
            idempotency_key: None,
            target_catalog: None,
            hostname: "output-test-host".to_string(),
            rocky_version: "0.0.0-test".to_string(),
            rocky_branch: None,
            run_scope: rocky_core::state::RunScope::Production,
        }
    }
}

impl RunOutput {
    pub fn new(filter: String, duration_ms: u64, concurrency: usize) -> Self {
        RunOutput {
            version: VERSION.to_string(),
            command: "run".to_string(),
            status: rocky_core::state::RunStatus::Success,
            skipped_by_run_id: None,
            idempotency_key: None,
            pipeline_type: Some("replication".to_string()),
            scheduling_warnings: Vec::new(),
            volume_warnings: Vec::new(),
            source_volumes: Vec::new(),
            hold: None,
            filter,
            duration_ms,
            tables_copied: 0,
            tables_failed: 0,
            check_gate_failed: false,
            verify_after_failed: false,
            tables_skipped: 0,
            excluded_tables: vec![],
            resumed_from: None,
            shadow: false,
            shadow_comparison: None,
            owned_shadow_objects: vec![],
            failed_attempts: Default::default(),
            fail_fast_model: None,
            fail_fast_stopped_after: None,
            execution_set: Vec::new(),
            withheld_models: Default::default(),
            frozen_stop: false,
            retry_of: None,
            test_failed_models: Default::default(),
            failed_recipe_hashes: Default::default(),
            unreported_failures: Default::default(),
            reused_models: Default::default(),
            test_results: Vec::new(),
            error_models: Default::default(),
            table_attempts: Default::default(),
            materializations: vec![],
            model_decisions: vec![],
            contained: vec![],
            model_statuses: vec![],
            check_results: vec![],
            quarantine: vec![],
            anomalies: vec![],
            anomaly_evaluated: vec![],
            errors: vec![],
            execution: ExecutionSummary {
                concurrency,
                tables_processed: 0,
                tables_failed: 0,
                adaptive_concurrency: false,
                final_concurrency: None,
                rate_limits_detected: None,
            },
            metrics: None,
            permissions: PermissionSummary {
                grants_added: 0,
                grants_revoked: 0,
                catalogs_created: 0,
                schemas_created: 0,
            },
            drift: DriftSummary {
                tables_checked: 0,
                tables_drifted: 0,
                actions_taken: vec![],
            },
            partition_summaries: vec![],
            interrupted: false,
            cost_summary: None,
            budget_breaches: vec![],
            product_budgets: vec![],
            override_warnings: vec![],
            override_match_counts: vec![],
            source_syncs: vec![],
            consumer_diagnostics: vec![],
        }
    }

    /// Walk every [`MaterializationOutput`] already pushed onto this
    /// run, populate per-model `cost_usd` via the adapter-specific
    /// formula, and aggregate the totals into [`RunCostSummary`].
    ///
    /// Always safe to call — no-op for unbilled adapters (fivetran,
    /// airbyte), zero-cost for DuckDB, etc. Split from
    /// [`RunOutput::check_and_record_budget`] so the interrupt path
    /// can surface per-model cost without firing budget breach events
    /// on partial work.
    pub fn populate_cost_summary(
        &mut self,
        adapter_type: &str,
        cost_cfg: &rocky_core::config::CostSection,
    ) {
        let Some(wh) = rocky_core::cost::WarehouseType::from_adapter_type(adapter_type) else {
            return;
        };

        let dbu_per_hour =
            rocky_core::cost::warehouse_size_to_dbu_per_hour(&cost_cfg.warehouse_size);
        let cost_per_dbu = cost_cfg.compute_cost_per_dbu_or_default();

        let mut per_model = Vec::with_capacity(self.materializations.len());
        let mut any_cost_computed = false;
        let mut total_cost = 0.0;
        let mut total_duration_ms: u64 = 0;
        let mut any_bytes_reported = false;
        let mut total_bytes: u64 = 0;

        for mat in &mut self.materializations {
            // BigQuery: `mat.bytes_scanned` is populated by the adapter
            // from `statistics.query.totalBytesBilled`.
            // Databricks / Snowflake / DuckDB still inherit the default
            // [`rocky_core::traits::WarehouseAdapter::execute_statement_with_stats`]
            // stub which returns `None`, so those adapters continue to
            // compute cost from `duration_ms` alone; wiring their native
            // stats (Databricks `result.manifest.total_byte_count`,
            // Snowflake `statistics.queryLoad`) is a follow-up.
            let cost = rocky_core::cost::compute_observed_cost_usd(
                wh,
                mat.bytes_scanned,
                mat.duration_ms,
                dbu_per_hour,
                cost_per_dbu,
            );
            mat.cost_usd = cost;
            if let Some(c) = cost {
                any_cost_computed = true;
                total_cost += c;
            }
            total_duration_ms = total_duration_ms.saturating_add(mat.duration_ms);
            if let Some(b) = mat.bytes_scanned {
                any_bytes_reported = true;
                total_bytes = total_bytes.saturating_add(b);
            }
            per_model.push(ModelCostEntry {
                asset_key: mat.asset_key.clone(),
                duration_ms: mat.duration_ms,
                cost_usd: cost,
            });
        }

        let total_cost_usd = if any_cost_computed {
            Some(total_cost)
        } else {
            None
        };
        let total_bytes_scanned = if any_bytes_reported {
            Some(total_bytes)
        } else {
            None
        };

        self.cost_summary = Some(RunCostSummary {
            total_cost_usd,
            total_duration_ms,
            total_bytes_scanned,
            per_model,
            adapter_type: adapter_type.to_string(),
        });
    }

    /// Run the [`rocky_core::config::BudgetConfig`] check against the
    /// already-populated [`RunCostSummary`] and [`Self::duration_ms`].
    ///
    /// For each breached dimension, emits a `budget_breach`
    /// [`rocky_observe::events::PipelineEvent`] on the global event bus
    /// (so hook subscribers and Dagster see breaches live) and records
    /// the breach on [`Self::budget_breaches`] (so JSON consumers can
    /// read it synchronously).
    ///
    /// Returns `Err` when `budget_cfg.on_breach = "error"` and any
    /// configured limit was exceeded. In every other case — including
    /// `on_breach = "warn"` with a breach — returns `Ok(())` so the
    /// event fires but the run still succeeds.
    ///
    /// No-op when [`rocky_core::config::BudgetConfig::is_unset`].
    pub fn check_and_record_budget(
        &mut self,
        budget_cfg: &rocky_core::config::BudgetConfig,
        run_id: Option<&str>,
    ) -> anyhow::Result<()> {
        if budget_cfg.is_unset() {
            return Ok(());
        }

        let observed_cost = self.cost_summary.as_ref().and_then(|s| s.total_cost_usd);
        let observed_bytes = self
            .cost_summary
            .as_ref()
            .and_then(|s| s.total_bytes_scanned);
        // A run that built nothing has no figures to report on any adapter,
        // and nothing for a limit to catch, so it gets no warning.
        if !self.materializations.is_empty() {
            for unchecked in unchecked_budget_limits(budget_cfg, observed_cost, observed_bytes) {
                tracing::warn!("{unchecked}");
            }
        }
        let breaches = budget_cfg.check_breaches(observed_cost, self.duration_ms, observed_bytes);
        if breaches.is_empty() {
            return Ok(());
        }

        let bus = rocky_observe::events::global_event_bus();
        for b in &breaches {
            let mut evt = rocky_observe::events::PipelineEvent::new("budget_breach")
                .with_metadata("limit_type", serde_json::json!(b.limit_type.as_str()))
                .with_metadata("limit", serde_json::json!(b.limit))
                .with_metadata("actual", serde_json::json!(b.actual));
            if let Some(rid) = run_id {
                evt = evt.with_run_id(rid);
            }
            // Annotate the active span with this breach as an OTel
            // span event before fanning out to bus subscribers. No-op
            // when the `otel` feature is off.
            rocky_observe::events::record_span_event(&evt);
            bus.emit(evt);
        }

        self.budget_breaches = breaches
            .iter()
            .map(|b| BudgetBreachOutput {
                limit_type: b.limit_type.as_str().to_string(),
                limit: b.limit,
                actual: b.actual,
            })
            .collect();

        match budget_cfg.on_breach {
            rocky_core::config::BudgetBreachAction::Warn => Ok(()),
            rocky_core::config::BudgetBreachAction::Error => {
                let joined = breaches
                    .iter()
                    .map(|b| {
                        format!(
                            "{}: actual {} > limit {}",
                            b.limit_type.as_str(),
                            b.actual,
                            b.limit
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ");
                Err(anyhow::anyhow!("budget exceeded — {joined}"))
            }
        }
    }

    /// Build a [`rocky_core::state::RunRecord`] from the finalised output,
    /// ready for [`rocky_core::state::StateStore::record_run`].
    ///
    /// Each [`MaterializationOutput`] becomes a success-status
    /// [`rocky_core::state::ModelExecution`]; each
    /// [`TableErrorOutput`] becomes a failure-status entry. Per-model
    /// windows use `MaterializationOutput::started_at` (stamped at
    /// execution time) and derive `finished_at` as
    /// `started_at + duration_ms` — parallel runs preserve their real
    /// ordering on the stored `RunRecord`.
    ///
    /// `model_name` is derived from the last element of
    /// [`MaterializationOutput::asset_key`] to match how `rocky cost` /
    /// `rocky history` reference models.
    ///
    /// # Audit context
    ///
    /// Every `RunRecord` stamps the governance audit trail (schema v6,
    /// §1.4) from an
    /// [`rocky_core::state::RunRecordAudit`] bundle. Callers collect
    /// the fields once at claim time via
    /// `rocky_cli::commands::run_audit::AuditContext::detect`.
    #[allow(clippy::too_many_arguments)]
    pub fn to_run_record(
        &self,
        run_id: &str,
        started_at: DateTime<Utc>,
        finished_at: DateTime<Utc>,
        config_hash: String,
        trigger: rocky_core::state::RunTrigger,
        status: rocky_core::state::RunStatus,
        audit: RunRecordAudit,
    ) -> rocky_core::state::RunRecord {
        let mut models = Vec::with_capacity(self.materializations.len() + self.errors.len());

        // RV1-P1b: one summary warning per run for failed version reads,
        // instead of one per table.
        if let Some(summary) = crate::commands::run_output_version::observe_failed_summary(
            self.materializations.iter().map(|m| {
                (
                    m.asset_key.last().map_or("<unknown>", String::as_str),
                    m.output_version.as_ref(),
                )
            }),
        ) {
            tracing::warn!("{summary}");
        }

        // Whether `tests_on_run = "enforce"` failed the model this
        // materialization built. Matched on the Rocky model in
        // `output_target` only: every transformation output carries it, the
        // asset key's last segment is the table name (which differs when
        // `[target] table` is set), and a replication table never matches.
        let test_failed = |mat: &MaterializationOutput| {
            mat.output_target
                .as_ref()
                .and_then(|target| self.test_failed_models.get(&target.model))
        };
        // Models whose materialization below is recorded `failed`: an
        // `error` volume breach, or a failing test under `tests_on_run =
        // "enforce"`. Each execution is failed by its own check, so a
        // time-interval model fails only the partitions that breached; the
        // model's `errors` entry is not recorded again for any of them (see
        // below). A model that failed with no materialization in this run
        // keeps its `errors` entry, so the run record still holds a failed
        // execution for it.
        let failed_materialized: std::collections::BTreeSet<String> = self
            .materializations
            .iter()
            .filter_map(|mat| {
                if let Some(volume) = mat.volume.as_ref().filter(|v| v.fails_the_build()) {
                    Some(volume.model.clone())
                } else if test_failed(mat).is_some() {
                    mat.output_target
                        .as_ref()
                        .map(|target| target.model.clone())
                } else {
                    None
                }
            })
            .collect();
        let output_volumes: Vec<rocky_core::state::OutputVolumeRecord> = self
            .materializations
            .iter()
            .filter_map(|mat| {
                mat.volume
                    .as_ref()
                    .map(|volume| volume.to_record(mat.partition.as_ref().map(|p| p.key.clone())))
            })
            .collect();

        for mat in &self.materializations {
            let duration_ms = mat.duration_ms;
            let model_started = mat.started_at;
            let model_finished = model_started
                + chrono::Duration::milliseconds(duration_ms.min(i64::MAX as u64) as i64);
            let model_name = mat
                .asset_key
                .last()
                .cloned()
                .unwrap_or_else(|| "<unknown>".to_string());
            let (input_hash, input_proof_class) = derive_input_identity(mat);
            let check_failure = |cause: &str, error: String| rocky_core::state::FailureRecord {
                cause: cause.to_string(),
                failure_kind: None,
                failure_class: None,
                error: crate::commands::resilience::stored_failure_error(&error),
                recipe_hash: None,
            };
            let failure = match mat.volume.as_ref().filter(|v| v.fails_the_build()) {
                Some(volume) => Some(check_failure(
                    "volume",
                    crate::commands::run_volume::failure_summary(
                        volume,
                        mat.partition.as_ref().map(|p| p.key.as_str()),
                    ),
                )),
                None => test_failed(mat).map(|error| check_failure("test", error.clone())),
            };
            models.push(rocky_core::state::ModelExecution {
                model_name,
                started_at: model_started,
                finished_at: model_finished,
                duration_ms,
                rows_affected: mat.rows_copied,
                // An error-severity volume breach marks the build failed
                // after the fact: the table is written, but it is not a
                // success, a delivery, or a skip baseline. This is the one
                // execution for the model; its `errors` entry is not
                // recorded again below.
                status: if failure.is_some() {
                    "failed".to_string()
                } else {
                    "success".to_string()
                },
                sql_hash: mat.metadata.sql_hash.clone().unwrap_or_default(),
                // State-internal skip-gate inputs, populated on a successful
                // build by the `--skip-unchanged` gate via `skip_internal`.
                // `None` whenever the gate is off or the model was not
                // skip-eligible — its absence simply forces a rebuild next run.
                skip_hash: mat.skip_internal.as_ref().and_then(|s| s.skip_hash.clone()),
                // The consumer-side upstream baseline. A skip-eligible plain
                // model carries its freshness signatures via `skip_internal`; a
                // content-addressed model carries the per-column consumer
                // baseline via `consumed_column_baseline`. A model is at most
                // one of the two, so `or_else` picks whichever is present (both
                // land on `upstream_freshness` as `UpstreamSig` entries). The
                // per-column baseline is captured only — the skip gate never
                // reads a content-addressed model's `upstream_freshness`.
                upstream_freshness: mat
                    .skip_internal
                    .as_ref()
                    .map(|s| s.upstream_freshness.clone())
                    .or_else(|| mat.consumed_column_baseline.clone()),
                bytes_scanned: mat.bytes_scanned,
                bytes_written: mat.bytes_written,
                egress_bytes: mat.egress_bytes,
                tenant: mat.tenant.clone(),
                // Recipe identity. `recipe_hash` / `env_hash` / scheme come
                // from the per-model carrier stamped at the execution site;
                // the input side is derived here from the observed upstream
                // freshness signatures (see `derive_input_identity`) — `None`
                // on the default path, which observes no inputs.
                recipe_hash: mat.recipe_identity.as_ref().map(|r| r.recipe_hash.clone()),
                env_hash: mat.recipe_identity.as_ref().map(|r| r.env_hash.clone()),
                hash_scheme: mat.recipe_identity.as_ref().map(|r| r.hash_scheme.clone()),
                input_hash: input_hash.clone(),
                input_proof_class,
                // Per-output-column content hashes, populated by the
                // content-addressed runner on a genuine unpartitioned build;
                // `None` on every other path (carried straight through).
                output_column_hashes: mat.output_column_hashes.clone(),
                // Classified-retry attempt trail (schema v16). Execution
                // metadata — carried alongside the identity hashes above,
                // never inside them, so a retried-then-succeeded build stays
                // byte-indistinguishable downstream from a first-try success.
                attempts: mat.attempts.clone(),
                // The output's version identity, stamped at the execution
                // site right after the write (RV1-P1b). State only.
                output_version: mat.output_version.clone(),
                // Where this model wrote, for `rocky run --defer-state`.
                output_target: mat.output_target.clone(),
                due_at: None,
                wait_for_upstream_ms: None,
                // The output table's stored bytes, measured at the execution
                // site right after the write. `None` is unknown.
                stored_bytes: mat.stored_bytes,
                row_count: mat.volume.as_ref().and_then(|v| v.row_count),
                upstream_reads: mat.upstream_reads.clone(),
                // A content-addressed pointer reuse, keyed like `test_failed`.
                reused_from_run_id: mat
                    .output_target
                    .as_ref()
                    .and_then(|target| self.reused_models.get(&target.model).cloned()),
                failure,
            });
        }

        // Models whose materializations above already record the failure
        // (`failed_materialized`). Their `errors` entry would be a second
        // execution.

        // The execution of a model that failed with no materialization.
        let failed_execution =
            |model_name: String,
             failed: Option<&crate::commands::resilience::FailedModelAttempts>,
             error: &str,
             failure_kind: FailureKind,
             recipe_hash: Option<&String>| {
                rocky_core::state::ModelExecution {
                    reused_from_run_id: None,
                    row_count: None,
                    model_name,
                    started_at,
                    finished_at,
                    duration_ms: failed.map_or(0, |f| f.duration_ms),
                    rows_affected: None,
                    status: "failed".to_string(),
                    sql_hash: String::new(),
                    // A failed execution never seeds a skip baseline.
                    skip_hash: None,
                    upstream_freshness: None,
                    bytes_scanned: None,
                    bytes_written: None,
                    egress_bytes: None,
                    // Errors carry only the asset key, not the parsed schema
                    // components, so the tenant dimension is unavailable here.
                    tenant: None,
                    // A failed execution captured no recipe identity — consistent
                    // with its `None` skip_hash / empty sql_hash above.
                    recipe_hash: None,
                    input_hash: None,
                    input_proof_class: None,
                    env_hash: None,
                    hash_scheme: None,
                    // A failed execution recorded no output columns.
                    output_column_hashes: None,
                    // The attempt trail the retry layer measured for this model,
                    // or a replication table's copy attempts, terminal failed
                    // attempt last. Empty for a first-try failure and for a
                    // run-level error.
                    attempts: failed.map(|f| f.attempts.clone()).unwrap_or_default(),
                    // A failed execution recorded no output version ("not
                    // recorded"); it may have written nothing at all.
                    output_version: None,
                    stored_bytes: None,
                    upstream_reads: None,
                    output_target: None,
                    due_at: None,
                    wait_for_upstream_ms: None,
                    failure: Some(rocky_core::state::FailureRecord {
                        cause: "error".to_string(),
                        failure_kind: Some(failure_kind.as_str().to_string()),
                        failure_class: failed.and_then(|f| f.failure_class).map(str::to_string),
                        error: crate::commands::resilience::stored_failure_error(error),
                        recipe_hash: recipe_hash.cloned(),
                    }),
                }
            };

        for (idx, err) in self.errors.iter().enumerate() {
            // A run that stopped at its first failure reports one entry under
            // an entry-point placeholder (`<runtime>`, `<selection>`, a
            // pipeline name, `backfill`); the execution is recorded under the
            // failed model's own name, as contained mode does. The JSON
            // `asset_key` is not touched.
            let model_name = self.error_models.get(&idx).cloned().unwrap_or_else(|| {
                err.asset_key
                    .last()
                    .cloned()
                    .unwrap_or_else(|| "<unknown>".to_string())
            });
            // A failed replication copy (it carries its own attempts) is
            // never the model's duplicate, even when it shares the name.
            // Nor is a model that also failed to run: one partition failed in
            // the warehouse while another breached its volume range. Only that
            // failure leaves a measurement; a check failure does not.
            if failed_materialized.contains(&model_name)
                && !self.table_attempts.contains_key(&idx)
                && !self.failed_attempts.contains_key(&model_name)
            {
                continue;
            }
            // The retry loop's measurement for this model, when it ran
            // through one: real compute time and every attempt (#2470).
            // A failed replication copy carries its own measurement.
            let failed = self.table_attempts.get(&idx).or_else(|| {
                self.error_models
                    .get(&idx)
                    .and_then(|m| self.failed_attempts.get(m))
            });
            models.push(failed_execution(
                model_name,
                failed,
                &err.error,
                err.failure_kind,
                // Only an entry that stands for a model: a replication table
                // can share its name.
                self.error_models
                    .get(&idx)
                    .filter(|_| !self.table_attempts.contains_key(&idx))
                    .and_then(|m| self.failed_recipe_hashes.get(m)),
            ));
        }
        for unreported in &self.unreported_failures {
            models.push(failed_execution(
                unreported.model.clone(),
                self.failed_attempts.get(&unreported.model),
                &unreported.error,
                unreported.failure_kind,
                self.failed_recipe_hashes.get(&unreported.model),
            ));
        }

        // Flatten every executed check's pass/fail across all tables so a later
        // reader (the `verify_after` policy gate) can confirm a named check ran
        // and passed without re-executing it.
        //
        // `not_evaluated` rides along because `passed` alone cannot tell a
        // measured pass from a check that ran and measured nothing, and the
        // gate would confirm the second (#1715). It is in scope here; before
        // v27 it was dropped at this line.
        let check_outcomes = self
            .check_results
            .iter()
            .flat_map(|table| &table.checks)
            .map(|c| rocky_core::state::CheckOutcome {
                name: c.name.clone(),
                passed: c.passed,
                not_evaluated: c.not_evaluated.clone(),
            })
            .collect();

        rocky_core::state::RunRecord {
            run_id: run_id.to_string(),
            started_at,
            finished_at,
            status,
            models_executed: models,
            trigger,
            config_hash,
            triggering_identity: audit.triggering_identity,
            actor: audit.actor,
            session_source: audit.session_source,
            git_commit: audit.git_commit,
            git_branch: audit.git_branch,
            idempotency_key: audit.idempotency_key,
            target_catalog: audit.target_catalog,
            hostname: audit.hostname,
            rocky_version: audit.rocky_version,
            rocky_branch: audit.rocky_branch,
            retry_of: self.retry_of.clone(),
            test_results: self.test_results.iter().map(Into::into).collect(),
            run_scope: Some(audit.run_scope),
            check_outcomes,
            pipeline: None,
            submission_id: None,
            // The severity-resolved check-gate verdict, persisted so a later
            // reader can ask "did the checks gate this run?" without
            // re-deriving it from `check_outcomes` (which carries no severity)
            // or guessing from `models_executed` (which is orthogonal to it).
            // The resume gate reads exactly this field (#1720).
            check_gate_failed: self.check_gate_failed,
            // The post-apply verification verdict, persisted for the same
            // reason and read by the same refusal. Deliberately NOT derived
            // from `check_gate_failed`: the two diverge on exactly the shapes
            // that matter (a required check that is absent, and
            // `fail_on_error = false`), so deriving one from the other fails
            // open (#1732).
            verify_after_failed: self.verify_after_failed,
            queued_ms: None,
            source_volumes: self
                .source_volumes
                .iter()
                .map(SourceVolumeCheckOutput::to_record)
                .collect(),
            output_volumes,
            hold: self.hold.clone(),
            model_decisions: self
                .model_decisions
                .iter()
                .map(|d| rocky_core::state::ModelDecisionRecord {
                    model_name: d.model.clone(),
                    decision: d.decision.as_str().to_string(),
                    reason_code: d.reason_code.to_string(),
                    reused_from_run_id: d.reused_from_run_id.clone(),
                })
                .collect(),
        }
    }

    /// Record an error entry that belongs to `model`, so its run record can
    /// take the model's measured attempts (#2470).
    pub(crate) fn push_model_error(&mut self, err: TableErrorOutput, model: &str) {
        self.error_models
            .insert(self.errors.len(), model.to_string());
        self.errors.push(err);
    }

    /// Record the error entry of a failed replication copy, so its run record
    /// carries the table's name and measured copy time (#2470).
    pub(crate) fn push_table_error(
        &mut self,
        err: TableErrorOutput,
        table: &str,
        measured: crate::commands::resilience::FailedModelAttempts,
    ) {
        let idx = self.errors.len();
        self.error_models.insert(idx, table.to_string());
        self.table_attempts.insert(idx, measured);
        self.errors.push(err);
    }

    /// Keep the measured time of a failed model that the retry loop did not
    /// run (content-addressed, `time_interval`), so its run record keeps its
    /// compute (#2470). There was no retry, so the trail is empty and
    /// `duration_ms` is the total. An entry already left for the model wins.
    pub(crate) fn record_unretried_failure(&mut self, model: &str, duration_ms: u64) {
        self.failed_attempts.entry(model.to_string()).or_insert(
            crate::commands::resilience::FailedModelAttempts {
                duration_ms,
                attempts: Vec::new(),
                failure_class: None,
            },
        );
    }

    /// Record the one error entry of a run that stopped at its first failure.
    /// The entry's key is entry-point specific (`<selection>`, `<runtime>`, a
    /// pipeline name, `backfill`); the staged `fail_fast_model` says which
    /// model it stands for.
    pub(crate) fn push_fail_fast_error(&mut self, err: TableErrorOutput) {
        match self.fail_fast_model.take() {
            Some(model) => {
                self.fail_fast_stopped_after = Some(model.clone());
                self.push_model_error(err, &model);
            }
            None => self.errors.push(err),
        }
    }

    /// Roll the run's per-model outcomes up into [`Self::model_statuses`].
    ///
    /// Reads `execution_set` (the models the executor was asked to run) and
    /// classifies each one, first match wins:
    ///
    /// ```text
    ///   skipped  upstream_failed  in `contained` or `withheld_models`
    ///   failed                    in error_models, or a compile-error entry
    ///   skipped  unchanged/reused decision Skip / Reused
    ///   built                     has a materialization
    ///   skipped  frozen           the freeze fence stopped the run
    ///   not_started run_stopped   the run was interrupted or stopped fail-fast
    /// ```
    ///
    /// A model that matches nothing on any other run is left out rather than
    /// guessed. The list stays empty when every covered model was built.
    pub(crate) fn roll_up_model_statuses(&mut self) {
        self.model_statuses.clear();
        if self.execution_set.is_empty() {
            return;
        }
        let failed: std::collections::BTreeSet<&str> = self
            .error_models
            .values()
            .map(String::as_str)
            .chain(
                self.errors
                    .iter()
                    .filter(|e| matches!(e.failure_kind, FailureKind::CompileError))
                    .filter_map(|e| match e.asset_key.as_slice() {
                        [model] => Some(model.as_str()),
                        _ => None,
                    }),
            )
            .collect();
        let stopped = self.interrupted || self.fail_fast_stopped_after.is_some();
        let mut statuses = Vec::with_capacity(self.execution_set.len());
        for (model, asset_key) in &self.execution_set {
            let blocked_by = self
                .contained
                .iter()
                .find(|c| &c.model == model)
                .map(|c| c.blocked_by.clone())
                .or_else(|| self.withheld_models.get(model).cloned());
            let decision = self.model_decisions.iter().find(|d| &d.model == model);
            let (status, reason, blocked_by) = if let Some(blocked_by) = blocked_by {
                (
                    ModelRunStatus::Skipped,
                    Some(ModelRunStatusReason::UpstreamFailed),
                    blocked_by,
                )
            } else if failed.contains(model.as_str()) {
                (ModelRunStatus::Failed, None, Vec::new())
            } else if let Some(decision) = decision
                .filter(|d| matches!(d.decision, ModelDecision::Skip | ModelDecision::Reused))
            {
                let reason = match decision.decision {
                    ModelDecision::Reused => ModelRunStatusReason::Reused,
                    ModelDecision::Skip | ModelDecision::Build => ModelRunStatusReason::Unchanged,
                };
                (ModelRunStatus::Skipped, Some(reason), Vec::new())
            } else if self
                .materializations
                .iter()
                .any(|m| &m.asset_key == asset_key)
            {
                (ModelRunStatus::Built, None, Vec::new())
            } else if self.frozen_stop {
                (
                    ModelRunStatus::Skipped,
                    Some(ModelRunStatusReason::Frozen),
                    Vec::new(),
                )
            } else if stopped {
                (
                    ModelRunStatus::NotStarted,
                    Some(ModelRunStatusReason::RunStopped),
                    Vec::new(),
                )
            } else {
                continue;
            };
            statuses.push(ModelRunStatusOutput {
                model: model.clone(),
                status,
                reason,
                blocked_by,
            });
        }
        if statuses.iter().any(|s| s.status != ModelRunStatus::Built) {
            self.model_statuses = statuses;
        }
    }

    /// The extra human-readable lines for a run with models that did not
    /// build: one per such model, then a hint when a fail-fast run left
    /// models unstarted. Empty when [`Self::model_statuses`] is empty.
    pub(crate) fn model_status_lines(&self) -> Vec<String> {
        let stopped_after = |this: &Self| match &this.fail_fast_stopped_after {
            Some(model) => format!("run stopped after {model} failed"),
            None if this.interrupted => "run interrupted".to_string(),
            None => "run stopped".to_string(),
        };
        let mut lines = Vec::new();
        let mut any_not_started = false;
        for s in &self.model_statuses {
            match s.status {
                ModelRunStatus::Built => {}
                ModelRunStatus::Failed => lines.push(format!("  failed: {}", s.model)),
                ModelRunStatus::NotStarted => {
                    any_not_started = true;
                    lines.push(format!(
                        "  not started: {} ({})",
                        s.model,
                        stopped_after(self)
                    ));
                }
                ModelRunStatus::Skipped => {
                    let why = match s.reason {
                        Some(ModelRunStatusReason::Unchanged) => "unchanged".to_string(),
                        Some(ModelRunStatusReason::Reused) => "reused".to_string(),
                        Some(ModelRunStatusReason::UpstreamFailed) => {
                            format!("upstream failed: {}", s.blocked_by.join(", "))
                        }
                        Some(ModelRunStatusReason::Frozen) => "frozen".to_string(),
                        Some(ModelRunStatusReason::RunStopped) | None => stopped_after(self),
                    };
                    lines.push(format!("  skipped: {} ({why})", s.model));
                }
            }
        }
        if any_not_started && self.fail_fast_stopped_after.is_some() {
            lines.push(
                "  hint: run with `[resilience] contain_failures = true` to keep building \
                 models that do not depend on the failure."
                    .to_string(),
            );
        }
        lines
    }

    /// Print [`Self::model_status_lines`] the way the run summary prints.
    pub(crate) fn print_model_status_lines(&self) {
        for line in self.model_status_lines() {
            crate::status_line!("{line}");
        }
    }

    /// Failed checks across every table result, bucketed as
    /// `(error_severity, warning_severity)`.
    ///
    /// Severity grades a MEASUREMENT: `severity = "warning"` means "a violation
    /// is advisory", not "a check I could not run is advisory" (#1741). A
    /// FAILURE carrying `not_evaluated` is bucketed as an error whatever its
    /// severity says; a failure without it is bucketed at its declared
    /// severity.
    ///
    /// `not_evaluated` on its own is not a failure. A passing check is skipped
    /// before severity is read at all, which is what keeps
    /// `cross_source_overlap_not_applicable` — a reason carried with
    /// `passed: true` — out of both buckets.
    ///
    /// ```text
    ///   passed   not_evaluated   declared     bucket
    ///   false    Some(reason)    warning  ->  error     <- never advisory
    ///   false    Some(reason)    error    ->  error
    ///   false    None            warning  ->  warning
    ///   false    None            error    ->  error
    ///   true     -               -        ->  neither
    /// ```
    ///
    /// Two locks hold row one. Every `*_not_evaluated` constructor in
    /// `rocky_core::checks` hard-codes `Error`;
    /// `not_evaluated_constructors_fail_and_round_trip_through_json` asserts
    /// that for the seven it lists BY HAND, so an eighth constructor would not
    /// fail it automatically. The `not_evaluated` arm below reads the field
    /// directly and does not depend on that list. The second lock is
    /// there because the first one is not enough on its own: #1871 overwrote
    /// that severity AFTER construction at two call sites in `commands/run.rs`,
    /// and this function — reading severity alone — let the run through.
    ///
    /// Pinned by `check_failures_by_severity_buckets_every_unevaluated_check_as_an_error`
    /// and `the_gate_buckets_an_unevaluated_failure_as_an_error_whatever_its_severity`.
    ///
    /// Shared by the replication gate (`commands/run.rs`) and the quality
    /// runner (`commands/run_local.rs`) so both bucket identically.
    pub fn check_failures_by_severity(&self) -> (usize, usize) {
        use rocky_core::tests::TestSeverity;
        let mut error = 0usize;
        let mut warning = 0usize;
        for table in &self.check_results {
            for check in &table.checks {
                if check.passed {
                    continue;
                }
                // Read before severity, not after: this is the whole point of
                // the second lock. A result whose severity was overwritten
                // after construction still gates (#1871).
                if check.not_evaluated.is_some() {
                    error += 1;
                    continue;
                }
                match check.severity {
                    TestSeverity::Error => error += 1,
                    TestSeverity::Warning => warning += 1,
                }
            }
        }
        (error, warning)
    }

    /// Derive the [`rocky_core::state::RunStatus`] from the output's
    /// end-state counters. Interrupt (`self.interrupted`) with no
    /// materializations → `Failure`; with at least one → `PartialFailure`.
    /// Same rule for failed-table counts. Clean completion → `Success`.
    ///
    /// "Progress" is either a replicated table (`tables_copied`) or a
    /// materialized transformation model (`materializations`) — the
    /// transformation path tracks built models in `materializations`
    /// rather than `tables_copied`, so a partial transformation run (one
    /// model built, another failed to compile) correctly reports
    /// `PartialFailure` instead of a total `Failure`.
    ///
    /// A tripped check gate (`check_gate_failed`) is a problem too, on the
    /// same footing as a failed table: a replication run that copied every
    /// table and then failed an error-severity check is a `PartialFailure`,
    /// not a `Success` (#1598). The gate is a separate field precisely so
    /// this does not require inflating `tables_failed`, whose documented
    /// meaning is a count of tables and models.
    pub fn derive_run_status(&self) -> rocky_core::state::RunStatus {
        let has_progress = self.tables_copied > 0 || !self.materializations.is_empty();
        // `verify_after_failed` joins the gate for the same reason it exists: a
        // resume that INHERITS it has `tables_failed == 0` of its own, so
        // without this it derives `Success` and `latest_successful_run` starts
        // matching a run whose auto-applied migration nobody confirmed
        // (#1732). On the run that raised it, `tables_failed` was already
        // incremented, so this changes nothing there.
        let has_problem = self.interrupted
            || self.tables_failed > 0
            || self.check_gate_failed
            || self.verify_after_failed;
        let has_problem = has_problem
            || self
                .shadow_comparison
                .as_ref()
                .is_some_and(|comparison| comparison.tables_failed > 0);
        match (has_progress, has_problem) {
            (_, false) => rocky_core::state::RunStatus::Success,
            (true, true) => rocky_core::state::RunStatus::PartialFailure,
            (false, true) => rocky_core::state::RunStatus::Failure,
        }
    }
}

impl PlanOutput {
    pub fn new(filter: String) -> Self {
        PlanOutput {
            version: VERSION.to_string(),
            command: "plan".to_string(),
            filter,
            env: None,
            statements: vec![],
            classification_actions: vec![],
            mask_actions: vec![],
            retention_actions: vec![],
            skipped: vec![],
            budget_diagnostics: vec![],
            has_budget_errors: false,
            plan_id: None,
            plan_kind: None,
            created_at: None,
            models: vec![],
            execution_layers: vec![],
            breaking_verdict: None,
            intent_check: None,
            cost_preview: None,
            first_run_fills: vec![],
            override_match_counts: vec![],
        }
    }
}

impl StateOutput {
    pub fn new(watermarks: Vec<WatermarkEntry>, schema_version_on_disk: Option<u32>) -> Self {
        StateOutput {
            version: VERSION.to_string(),
            command: "state".to_string(),
            watermarks,
            schema_version_supported: rocky_core::state::current_schema_version(),
            schema_version_on_disk,
        }
    }
}

impl ScheduleHoldOutput {
    pub fn new(pipeline: &str, paused: bool, changed: bool, state_path: &std::path::Path) -> Self {
        ScheduleHoldOutput {
            version: VERSION.to_string(),
            command: "state-schedule-hold".to_string(),
            pipeline: pipeline.to_string(),
            paused,
            changed,
            state_path: state_path.display().to_string(),
        }
    }
}

impl ClearSchemaCacheOutput {
    pub fn new(entries_deleted: usize, dry_run: bool) -> Self {
        ClearSchemaCacheOutput {
            version: VERSION.to_string(),
            command: "state-clear-schema-cache".to_string(),
            entries_deleted,
            dry_run,
        }
    }
}

impl RetentionSweepOutput {
    pub fn new(
        report: &rocky_core::retention::SweepReport,
        policy: &rocky_core::retention::StateRetentionConfig,
        dry_run: bool,
    ) -> Self {
        RetentionSweepOutput {
            version: VERSION.to_string(),
            command: "state-retention-sweep".to_string(),
            dry_run,
            max_age_days: policy.max_age_days,
            min_runs_kept: policy.min_runs_kept,
            domains: policy.applies_to.iter().map(ToString::to_string).collect(),
            runs_deleted: report.runs_deleted,
            runs_kept: report.runs_kept,
            lineage_deleted: report.lineage_deleted,
            lineage_kept: report.lineage_kept,
            audit_deleted: report.audit_deleted,
            audit_kept: report.audit_kept,
            traces_deleted: report.traces_deleted,
            duration_ms: report.duration_ms,
        }
    }
}

// ---------------------------------------------------------------------------
// rocky dag
// ---------------------------------------------------------------------------

/// JSON output for `rocky dag`.
///
/// Projects the engine's internal [`UnifiedDag`] into an enriched,
/// orchestrator-friendly shape: every pipeline stage becomes a node with
/// its target table coordinates, materialization strategy, freshness SLA,
/// partition shape, and direct upstream dependencies.
///
/// Consumers (dagster-rocky) can build a complete, connected asset graph
/// from a single `rocky dag --output json` call.
///
/// [`UnifiedDag`]: rocky_core::unified_dag::UnifiedDag
#[derive(Debug, Serialize, JsonSchema)]
pub struct DagOutput {
    pub version: String,
    /// Version of the graph-export contract this payload conforms to.
    ///
    /// Distinct from `version` (the engine release, which churns every
    /// release): `schema_version` identifies the *shape* of the graph
    /// export — the node/edge/lineage fields orchestrators build an asset
    /// graph from. It is bumped only on a backward-incompatible change to
    /// that shape, so an orchestrator can pin against it across engine
    /// releases. Additive, backward-compatible field additions do not bump
    /// it (and surface through codegen-drift CI instead). Always emitted;
    /// older payloads that predate the field are treated as `"1"`.
    #[serde(default = "default_dag_schema_version")]
    pub schema_version: String,
    pub command: String,
    /// Every stage in the pipeline as an enriched DAG node.
    pub nodes: Vec<DagNodeOutput>,
    /// Directed edges between nodes (from → to).
    pub edges: Vec<DagEdgeOutput>,
    /// Topologically-sorted execution layers. Nodes within the same
    /// layer have no mutual dependencies and can execute in parallel.
    pub execution_layers: Vec<Vec<String>>,
    /// Summary counts for the DAG.
    pub summary: DagSummaryOutput,
    /// Column-level lineage edges across all models. Only populated
    /// when `--column-lineage` is passed; empty otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_lineage: Vec<LineageEdgeRecord>,
    /// Why `column_lineage` is **not** an answer, when it is not one.
    ///
    /// An empty `column_lineage` used to mean two different things with no
    /// way to tell them apart: a project that genuinely has no column-level
    /// lineage, and a project whose lineage could not be computed. A consumer
    /// reading zero edges off a project Rocky failed to parse would conclude
    /// there is nothing to trace (#1320).
    ///
    /// `None` means the list is authoritative **for a run that asked for
    /// lineage** — including when it is empty, which is the complete answer
    /// for a project with no transformation models. `Some` carries a
    /// human-readable reason and means the list must not be read as "no
    /// lineage".
    ///
    /// Without `--column-lineage` this stays `None` and the list stays empty,
    /// because nothing was computed and nothing failed. A consumer that did
    /// not request lineage cannot conclude anything from either field — it
    /// knows whether it passed the flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_lineage_unavailable: Option<String>,
}

/// One node in the enriched DAG, projected for orchestrators.
///
/// Cross-references the engine's internal `UnifiedNode` with model
/// configs, seeds, and pipeline configs to attach the metadata that
/// orchestrators need (target, strategy, freshness, partition shape).
#[derive(Debug, Serialize, JsonSchema)]
pub struct DagNodeOutput {
    /// Unique identifier: `{kind}:{name}` (e.g. `transformation:stg_orders`).
    pub id: String,
    /// Node kind: `source`, `load`, `transformation`, `quality`,
    /// `snapshot`, `seed`, `test`, `replication`.
    pub kind: String,
    /// Human-readable label (usually the pipeline or model name).
    pub label: String,
    /// Pipeline name from `rocky.toml`, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// Target table coordinates. Present for transformation, seed,
    /// load, and snapshot nodes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<rocky_core::models::TargetConfig>,
    /// Materialization strategy. Present for transformation nodes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy: Option<rocky_core::models::StrategyConfig>,
    /// Per-model freshness expectation from the model sidecar.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness: Option<rocky_core::models::ModelFreshnessConfig>,
    /// Partition shape for time-interval models. `None` for
    /// unpartitioned strategies.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_shape: Option<PartitionShapeOutput>,
    /// Upstream node IDs (derived from DAG edges).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// Whether the serving process's current compile covers this node, i.e.
    /// whether `GET /api/v1/models/{label}` can serve it (#2011).
    ///
    /// Set only by `GET /api/v1/dag`, and only on `transformation` nodes.
    /// The DAG reads every transformation pipeline's own models directory;
    /// `rocky serve` compiles one. A node the compile did not cover is
    /// `false`, so a client can draw it without offering a detail link that
    /// answers 404. Also `false` while the server holds no compile result
    /// (the compile failed or has not finished): the detail route cannot
    /// serve the model then either.
    ///
    /// The two reads are not one snapshot: the graph is read from disk when
    /// the route is asked, the compile is the last one `serve` published. A
    /// model added a moment ago can be `false` until the next compile.
    ///
    /// Absent from `rocky dag`, which has no separate compile to compare
    /// against, and from every non-transformation node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compiled: Option<bool>,
}

/// Partition shape metadata for time-interval nodes.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PartitionShapeOutput {
    /// Time granularity: `"daily"`, `"hourly"`, `"monthly"`, `"yearly"`.
    pub granularity: String,
    /// First partition key, if declared in the model sidecar.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_partition: Option<String>,
}

/// One directed edge in the DAG output.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DagEdgeOutput {
    /// Upstream node ID.
    pub from: String,
    /// Downstream node ID.
    pub to: String,
    /// Semantic classification: `"data"`, `"check"`, `"governance"`.
    pub edge_type: String,
}

/// Summary counts for the DAG.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DagSummaryOutput {
    pub total_nodes: usize,
    pub total_edges: usize,
    pub execution_layers: usize,
    pub counts_by_kind: BTreeMap<String, usize>,
}

/// Output of `rocky run --dag`: per-node execution results plus aggregate counts.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DagRunOutput {
    pub version: String,
    pub command: String,
    /// Scheduling warnings from dependency inference — physical-read
    /// derivation (mutual reads serialized deterministically, unparseable
    /// models, colliding targets) and label inference (label collisions
    /// where only one claimant orders the reader, unparseable models).
    /// Empty when none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Total nodes across all layers.
    pub total_nodes: usize,
    /// Number of execution layers (Kahn topological depth).
    pub total_layers: usize,
    /// Nodes that completed successfully.
    pub completed: usize,
    /// Nodes whose dispatcher returned an error.
    pub failed: usize,
    /// Nodes skipped because an upstream failed (or because the dispatcher
    /// declined to handle them, e.g. Test nodes).
    pub skipped: usize,
    /// Wall-clock duration of the entire DAG execution.
    pub duration_ms: u64,
    /// Per-node execution records, sorted by (layer, id).
    pub nodes: Vec<DagRunNodeOutput>,
    /// Problems in the project's `consumers/` records (`E060`). Reported once
    /// for the whole graph; they never fail a node. Empty (and omitted) when
    /// the records are sound.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumer_diagnostics: Vec<Diagnostic>,
}

/// Per-node record in a [`DagRunOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct DagRunNodeOutput {
    /// Node identifier (e.g. `transformation:stg_orders`).
    pub id: String,
    /// Node kind: `source`, `replication`, `transformation`, `quality`,
    /// `snapshot`, `load`, `seed`, `test`.
    pub kind: String,
    /// Human-readable label (usually the pipeline or model name).
    pub label: String,
    /// Layer index (0-based): the node's ordering position in the DAG.
    /// Same-layer nodes are dispatched together, but nodes that share a
    /// state file execute one at a time — so a shared layer bounds
    /// ordering, not wall-clock overlap. Seed nodes and nodes writing
    /// distinct state files do run concurrently.
    pub layer: usize,
    /// Status: `pending`, `running`, `completed`, `failed`, `skipped`.
    pub status: String,
    /// Wall-clock duration of this node's execution.
    pub duration_ms: u64,
    /// Failure reason. Present iff `status = "failed"` (or `"skipped"` due to
    /// upstream failure).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// JSON output for `rocky tick` — one demand-reconciliation pass.
///
/// A tick evaluates every scheduled pipeline's standing demand once, runs what
/// is due (sequentially, via child `rocky run` processes), and records the
/// outcome. This payload is the machine surface: an orchestration wrapper (a
/// systemd timer, cron, CI) reads it to see what ran, what was suppressed, and
/// why.
///
/// **Honesty note:** exit code `0` does NOT mean the estate is healthy. A
/// pipeline sitting in `failure_backoff`/`partial_backoff` produces quiet
/// exit-`0` ticks after the tick that first observed its failure. Exit codes
/// alert on *this tick's* work; ongoing sickness is carried by the `skipped`
/// reasons + `counts` here and the `consecutive_failures` metric. Alert on
/// those, not on exit codes alone.
///
/// The feature is **experimental** while the native reconciler soaks.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TickOutput {
    pub version: String,
    pub command: String,
    /// True when invoked with `--dry-run`: demand was evaluated and reported,
    /// but nothing executed and no state was written.
    pub dry_run: bool,
    /// The instant the tick evaluated demand against (`--now`, or the wall
    /// clock). Echoed for determinism and audit — occurrence math, `after`, and
    /// freshness are all resolved as of this instant.
    pub now: DateTime<Utc>,
    /// Per-pipeline evaluation: the demand sources considered, whether the
    /// pipeline was due, and the per-source reason.
    pub evaluated: Vec<PipelineDemandStatus>,
    /// Demands that ran to a terminal outcome this tick, in execution order.
    pub executed: Vec<ExecutedRunOutput>,
    /// Demands suppressed this tick, each with a stable reason string.
    pub skipped: Vec<SkippedDemandOutput>,
    /// True when the whole tick was skipped because a live reconciler already
    /// held the tick lock (a `tick_in_progress` skip is also emitted in
    /// `skipped`). The CLI still exits `0`.
    pub tick_in_progress: bool,
    /// True when this tick proceeded via the wedge override — it found the tick
    /// lock held but its heartbeat stale past the takeover window, so it ran
    /// without the lock and leaned on the claim state machine for correctness.
    /// Surfaced loudly because it signals a wedged prior reconciler.
    pub lock_overridden: bool,
    /// Roll-up counts across `evaluated`/`executed`/`skipped`.
    pub counts: TickCounts,
    /// Wall-clock duration of the whole tick, including child run time.
    pub duration_ms: u64,
}

/// One pipeline's demand evaluation this tick.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PipelineDemandStatus {
    /// The pipeline name.
    pub pipeline: String,
    /// Whether any source made the pipeline due this tick.
    pub due: bool,
    /// The source that made it due (`cron` | `after` | `freshness` | `webhook`),
    /// when `due` is true.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub due_source: Option<String>,
    /// The logical timestamp of the due demand (the cron occurrence, the max
    /// upstream-success time, or the staleness-breach detection time), when
    /// `due` is true.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logical_ts: Option<DateTime<Utc>>,
    /// Per-source outcome for every source considered (the due source included,
    /// with reason `due`).
    pub sources: Vec<SourceEvaluation>,
}

/// One demand source's outcome within a pipeline's evaluation.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SourceEvaluation {
    /// The demand source: `cron` | `after` | `freshness` | `webhook`.
    pub source: String,
    /// The reason string for this source: `due` | `not_due` | `disabled` |
    /// `catchup_skipped` | `failure_backoff` | `partial_backoff` | `freeze_hold`
    /// | `superseded` | `history_unavailable`.
    pub reason: String,
    /// When the source becomes eligible again — present for `failure_backoff`,
    /// `partial_backoff` and `freeze_hold`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<DateTime<Utc>>,
    /// Number of missed cron occurrences — present for `catchup_skipped`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missed: Option<u32>,
}

/// One demand that executed to a terminal outcome this tick.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ExecutedRunOutput {
    /// The pipeline that ran.
    pub pipeline: String,
    /// The source that made it due: `cron` | `after` | `freshness` | `webhook`.
    pub source: String,
    /// The logical timestamp of the demand.
    pub logical_ts: DateTime<Utc>,
    /// The submission id of the recorded attempt — the precise join key between
    /// this demand and *its* run record (`rocky history` shows the same id).
    /// This is the reconciler's demand↔run identity; there is no separate
    /// `run_id` field because a run is joined to its demand by `submission_id`.
    pub submission_id: String,
    /// The child's exit code: `0` success, `2` partial, `1`/other failure.
    pub exit_code: i32,
    /// The mapped terminal outcome: `success` | `partial` | `failure`.
    pub outcome: String,
    /// Total submissions made for this demand — the claim's monotonic audit
    /// counter across its whole lifetime, so in-tick retries AND earlier
    /// released cycles of a standing demand all count. `1` only when this
    /// was the demand's first-ever submission.
    pub attempts: u32,
    /// Set when an active freeze marker held this run (#2569): the freeze, not
    /// the pipeline, stopped it. A held run is not retried and does not fail
    /// the tick. Omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<rocky_core::state::RunHold>,
}

/// One demand suppressed this tick.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SkippedDemandOutput {
    /// The pipeline the skip belongs to. `None` for a whole-tick skip
    /// (`tick_in_progress`, `state_busy`), which is not tied to a single
    /// pipeline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// The demand source, when the skip is source-specific: `cron` | `after` |
    /// `freshness` | `webhook`. `None` for a pipeline- or tick-level skip.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Why it was skipped: `not_due` | `disabled` | `in_flight` |
    /// `tick_in_progress` | `catchup_skipped` | `failure_backoff` |
    /// `partial_backoff` | `freeze_hold` | `dedup` | `history_unavailable` |
    /// `state_busy` | `spool_unreadable`.
    ///
    /// `spool_unreadable` is pipeline-less and `webhook`-sourced: something is
    /// at `.rocky/pending-demands` that could not be read (a dangling symlink,
    /// a permission denial, a file where the directory belongs), so no pending
    /// webhook demand was consumed this tick. An ABSENT spool directory is the
    /// ordinary shape for a project that takes no webhooks and never produces
    /// this — it reads as an empty list, not a fault. The next tick does not
    /// fix any of the causes that do produce it (#1731).
    pub reason: String,
    /// When the demand becomes eligible again — present for `failure_backoff`
    /// and `partial_backoff`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<DateTime<Utc>>,
    /// Number of missed cron occurrences — present for `catchup_skipped`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missed: Option<u32>,
}

/// Roll-up counts for a tick.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TickCounts {
    /// Pipelines evaluated this tick.
    pub evaluated: usize,
    /// Pipelines found due.
    pub due: usize,
    /// Demands executed to a terminal outcome.
    pub executed: usize,
    /// Executed runs that succeeded (exit 0).
    pub succeeded: usize,
    /// Executed runs that were partial (exit 2), not counting runs a freeze
    /// held.
    pub partial: usize,
    /// Executed runs that failed (exit 1/other), not counting runs a freeze
    /// held.
    pub failed: usize,
    /// Executed runs an active freeze marker held (#2569). Their `outcome` is
    /// still `failure` or `partial`, but they are not in `failed` or `partial`
    /// and do not fail the tick.
    #[serde(default)]
    pub held: usize,
    /// Demands suppressed (the length of `skipped`).
    pub skipped: usize,
}

/// A read-only snapshot of the scheduler: what is scheduled, when each pipeline
/// last evaluated and fired, when it is next expected to, what is claimed in
/// flight, and whether a reconciler holds the tick lock.
///
/// API-only (`GET /api/v1/schedule`), so it carries no `version`/`command`
/// preamble — it mirrors [`MetaOutput`] and `JobStatus`, not the CLI-backed
/// [`TickOutput`].
///
/// This is a **status read, not an evaluation**: it reports stored cursors,
/// claims and lock state without deciding what is due. `rocky tick --dry-run`
/// is the evaluation. Keeping the two apart makes this endpoint side-effect
/// free and `O(pipelines)` rather than `O(runs × pipelines)`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ScheduleStatusOutput {
    /// The instant this snapshot was taken. Every projection below is relative
    /// to it.
    pub now: DateTime<Utc>,
    /// The project timezone cron occurrences resolve in.
    pub timezone: String,
    /// Whether a reconciler currently holds the tick lock.
    pub tick_lock: ScheduleLockStatus,
    /// Every schedulable pipeline declaring a `[schedule]`, sorted by name.
    /// Load pipelines are excluded — they are not schedulable (a scheduled load
    /// would re-ingest every discovered file), so reporting one as scheduled
    /// would promise a fire that can never happen.
    pub pipelines: Vec<SchedulePipelineStatus>,
    /// Roll-up counts across `pipelines`.
    pub counts: ScheduleStatusCounts,
}

/// The tick lock's state.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ScheduleLockStatus {
    /// Lock state. Note `free` is the normal steady state — see
    /// [`TickLockState`].
    pub state: TickLockState,
    /// Age of the lock's heartbeat in seconds, when one is readable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heartbeat_age_seconds: Option<u64>,
}

/// Tick-lock states.
///
/// **`free` is the normal steady state.** The lock is held only for the
/// duration of a tick, and a tick is short relative to the poll interval, so a
/// perfectly healthy scheduler reports `free` on almost every request. It does
/// not mean "no scheduler is running" — for that, compare `last_evaluated_at`
/// against the schedule's cadence.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TickLockState {
    /// No lock file exists — no tick has ever run in this project.
    Never,
    /// Not currently held. The normal state between ticks.
    Free,
    /// Held by a live reconciler (fresh heartbeat) — a tick is in progress.
    Held,
    /// Held with a heartbeat stale past the takeover window: a wedged
    /// reconciler. The next tick overrides the lock and proceeds.
    Wedged,
}

/// One scheduled pipeline's status.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SchedulePipelineStatus {
    /// The pipeline name.
    pub pipeline: String,
    /// False when the schedule declares `enabled = false`.
    pub enabled: bool,
    /// True when the pipeline is paused at runtime by `rocky state schedule
    /// pause`. A paused pipeline does not fire until `rocky state schedule
    /// resume`, whatever its triggers say. False when no state store exists
    /// yet: no pause was ever recorded.
    pub paused: bool,
    /// The cron expression, when one is configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// Upstream pipelines driving the `after` trigger.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,
    /// The resolved freshness budget in seconds, when that trigger is active.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness_budget_seconds: Option<u64>,
    /// Catch-up policy: `latest` (fire the newest missed occurrence) or `skip`
    /// (jump the anchor forward, firing none of them).
    pub catchup: String,
    /// When the reconciler last evaluated this pipeline's demand. Staleness
    /// here — not the tick lock — is what indicates a dead timer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_evaluated_at: Option<DateTime<Utc>>,
    /// The logical timestamp of the last occurrence that fired.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_fire_logical_ts: Option<DateTime<Utc>>,
    /// When the last attempt started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// The last attempt's terminal outcome (`success` | `partial` | `failure`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_attempt_outcome: Option<String>,
    /// Consecutive failures driving the backoff ladder.
    pub consecutive_failures: u32,
    /// True when no tick has recorded a cron anchor yet. The first tick records
    /// the anchor *without* firing, so `next_fire_at` is not yet projectable —
    /// which is a different thing from "this will never fire".
    pub awaiting_first_anchor: bool,
    /// When the cron is next expected to fire.
    ///
    /// **A timestamp in the past means overdue.** The projection is anchored on
    /// the stored cursor, not on the clock, so a stalled timer reports the slot
    /// it missed rather than a healthy-looking future one. Null for
    /// `after`/`freshness` schedules, which have no projectable instant.
    ///
    /// A paused pipeline (`paused`) does not fire at this instant. The value is
    /// the occurrence that becomes due when it is resumed, subject to
    /// `catchup`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<DateTime<Utc>>,
    /// The cron slots in the next 24 hours after `now`, oldest first.
    ///
    /// A slot is a time the cron expression matches. Slots missed between two
    /// ticks follow the pipeline's `catchup` setting: `latest` runs one of them
    /// and `skip` runs none. Computed by the engine from the same anchor and catch-up rules as
    /// `next_fire_at`. A slot that is already due is not listed. Empty (and
    /// left out) for `after`/`freshness` schedules, a disabled schedule, and a
    /// cron with no fire anchor yet, and for a paused pipeline (it does not fire
    /// until resumed). At most 1440 entries, so a cron with a seconds field can
    /// list fewer than 24 hours.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub planned_fires: Vec<DateTime<Utc>>,
    /// The active backoff window, when the pipeline is throttled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throttle: Option<ScheduleThrottleStatus>,
    /// Claims recorded for this pipeline, newest occurrence first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub claims: Vec<ScheduleClaimStatus>,
    /// The config error making this pipeline unschedulable, when its schedule
    /// cannot be resolved. The reconciler fails closed and never fires it, so
    /// this is why an otherwise-configured pipeline is silent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_error: Option<String>,
    /// Delivery state of the most urgent product deadline this pipeline
    /// delivers: a product whose spec declares `deliver_by` and whose output
    /// model the pipeline builds. For a transformation pipeline, that is a
    /// non-ephemeral model its `models` glob selects, with the same root,
    /// models directory and glob as `rocky run`. The models are loaded, not
    /// compiled, so a compile error is not seen. When its models directory
    /// is absent or cannot be located, or a model fails to load, `rocky run`
    /// builds nothing, so the pipeline has no `delivery` (see
    /// `latest_start`); `rocky product status` still shows that product's
    /// last delivery. For any other pipeline type, it is any such model
    /// the pipeline's newest production run that built one built, within the
    /// newest 500 runs. The estimate times the whole pipeline run. Absent
    /// when no source shows the pipeline building a product with a deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryStatus>,
    /// The latest time this pipeline can start and still meet every product
    /// deadline it feeds, directly or through pipelines that run `after` it.
    /// Present on each pipeline that has a `delivery`; on each
    /// transformation pipeline whose models cannot all be read, whenever any
    /// product declares `deliver_by` (then `unknown`, reason
    /// `models_unreadable`, with a `warning`: neither config nor run history
    /// can show that it builds no deadlined output model); and on every
    /// pipeline any of those runs `after`, directly or through others.
    /// Absent otherwise. A deadline only derives this value: it never adds
    /// an `after` edge and never moves a cron.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_start: Option<LatestStartStatus>,
}

/// The latest start of a scheduled pipeline, derived from the product
/// deadlines it feeds.
///
/// `latest_start(P) = min(next_due_at of a deadline P serves, latest_start of
/// each pipeline that runs after P and feeds one) - p90(P)`. The p90 is the
/// pipeline's run time over its last 20 successful production runs. Any
/// unknown term on the way makes the answer `unknown`, with `reasons`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LatestStartStatus {
    /// `known` when every term on every chain to a deadline is known;
    /// `unknown` otherwise, and then `at` is absent and `reasons` says why.
    pub state: LatestStartState,
    /// Why the latest start is `unknown`: every reason found on the way,
    /// sorted, each once. Empty (and omitted) when `known`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<LatestStartUnknownReason>,
    /// The latest start, when `known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<DateTime<Utc>>,
    /// The product whose deadline gives the minimum, when `known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub product: Option<String>,
    /// That product's next deadline, when `known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<DateTime<Utc>>,
    /// The pipelines on the way whose p90 is unknown (fewer than 5
    /// successful production runs). Present only with the reason
    /// `missing_estimate`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_estimate: Vec<String>,
    /// How the pipeline's own cron compares with `at`. See [`CronCheck`].
    pub cron_check: CronCheck,
    /// True in two cases, both about the pipeline's own cron. `cron_check`
    /// is `too_late` and the pipeline has a cron: the next cron fire
    /// (`next_fire_at`) is later than `at`. Or `cron_check` is `overdue`,
    /// `at` is known, and `now` is already later than `at`. False otherwise:
    /// also when `state` is `unknown`, and always for a pipeline with no
    /// cron, even when its `cron_check` is `too_late` (it has no cron to be
    /// late; its `after` trigger is what may start it late). So alert on
    /// `warning`, not on this field alone. A fire exactly at `at` is in
    /// time. Rocky warns only; it never changes the cron.
    pub cron_too_late: bool,
    /// Why the schedule may miss the deadline: when `cron_check` is
    /// `too_late`, `overdue` or `disabled`, or when the pipeline's models
    /// cannot all be read (reason `models_unreadable`). That warning names
    /// the products whose output model config or run history shows it
    /// building, when there are any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    /// When `cron_check` is `relies_on_after`: the `after` trigger is what
    /// starts the pipeline in time. For a pipeline with a cron, the cron
    /// alone would start it too late; for one with no cron, the `after`
    /// trigger is its only trigger. Also when a pipeline with no cron reads
    /// `not_judged` because no `after` upstream is known late but some
    /// cannot be judged: the note names those upstreams.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Whether a latest start could be derived.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LatestStartState {
    /// Every term on the way is known: `at` is reported.
    Known,
    /// Some term on the way is unknown: no answer. `reasons` says which.
    Unknown,
}

/// Why a latest start is `unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LatestStartUnknownReason {
    /// A pipeline on the way has fewer than 5 successful production runs, so
    /// it has no p90. `missing_estimate` names it.
    MissingEstimate,
    /// A product's `deliver_by` cron finds no next occurrence.
    NoNextDeadline,
    /// A transformation pipeline on the way has an absent or unlocatable
    /// models directory, or a model that fails to load, so `rocky run`
    /// builds nothing for it. Reported for every such pipeline whenever any
    /// product declares `deliver_by`: neither config nor run history can
    /// show that it builds no deadlined output model.
    ModelsUnreadable,
    /// The `[schedule] after` graph has a cycle on the way to a deadline.
    Cycle,
    /// Subtracting a p90 leaves the representable date range.
    Overflow,
}

impl From<rocky_core::delivery::UnknownReason> for LatestStartUnknownReason {
    fn from(reason: rocky_core::delivery::UnknownReason) -> Self {
        use rocky_core::delivery::UnknownReason;
        match reason {
            UnknownReason::MissingEstimate => Self::MissingEstimate,
            UnknownReason::NoNextDeadline => Self::NoNextDeadline,
            UnknownReason::ModelsUnreadable => Self::ModelsUnreadable,
            UnknownReason::Cycle => Self::Cycle,
            UnknownReason::Overflow => Self::Overflow,
        }
    }
}

/// How a pipeline's cron compares with its latest start.
///
/// Checked in this order; the first that applies wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CronCheck {
    /// The schedule is disabled or cannot be resolved, or the pipeline is
    /// paused (`rocky state schedule pause`), so the scheduler does not
    /// start it: neither its cron nor its `after` trigger will meet the
    /// deadline. `warning` says which. A pause is reported here even when a
    /// slot is already overdue.
    Disabled,
    /// `next_fire_at` is earlier than `now`: a cron slot was missed and has
    /// not run. The same strict test as `counts.overdue`. Reported whether
    /// or not the latest start is known. `warning` says so. When `at` is
    /// known and `now` is later than it, `cron_too_late` is `true` too.
    Overdue,
    /// Nothing to compare: the latest start is `unknown` (unless the
    /// pipeline has no cron and an `after` upstream is known late: then
    /// `too_late`); or the pipeline
    /// has a cron with no next fire (no fire anchor yet, or no next
    /// occurrence); or the pipeline has neither a cron nor an `after`
    /// trigger (it runs by hand or by freshness only); or it has no cron,
    /// no `after` upstream is known late, and some `after` upstream cannot
    /// be judged (an unknown latest start, or a `cron_check` of
    /// `not_judged`). In that last case there is no warning, and `note`
    /// names the upstreams that cannot be judged.
    NotJudged,
    /// The next cron fire is at or before `at`.
    OnTime,
    /// The pipeline may start too late. Two cases. It has a cron whose next
    /// fire is later than `at`, and it has no `after` trigger, or some
    /// `after` upstream is not judged in time (see `relies_on_after`), late
    /// or not judged: `cron_too_late` is `true`. Or it has no cron, runs
    /// only `after` other pipelines, and some of them are known late (a
    /// `cron_check` of `too_late`, `overdue` or `disabled`):
    /// `cron_too_late` is `false`, as it has no cron. This holds even when
    /// its own latest start is `unknown`. `warning` says so in
    /// both cases and names the upstreams not judged in time.
    TooLate,
    /// The `after` trigger starts the pipeline in time: it runs `after`
    /// other pipelines, and every one of them has a known latest start and a
    /// `cron_check` of `on_time` or `relies_on_after`. Either the pipeline
    /// has a cron whose next fire is later than `at` (`note` says the cron
    /// alone would be late), or it has no cron at all (`note` says the
    /// `after` trigger alone starts it). `cron_too_late` is `false`.
    ReliesOnAfter,
}

/// What [`LatestStartStatus::from_latest_start`] judges a cron by.
#[derive(Debug, Clone)]
pub struct CronContext {
    /// The status read's clock.
    pub now: DateTime<Utc>,
    /// Whether the pipeline has a cron at all. Kept apart from
    /// `next_fire_at`: a cron with no next fire yet (no fire anchor) is not
    /// judged, while a pipeline with no cron is judged by its `after`
    /// trigger.
    pub has_cron: bool,
    /// The pipeline's projected next cron fire, if any.
    pub next_fire_at: Option<DateTime<Utc>>,
    /// Whether the schedule is enabled and resolves.
    pub enabled: bool,
    /// Whether the pipeline is paused at runtime. The scheduler starts
    /// nothing for a paused pipeline until it is resumed.
    pub paused: bool,
    /// The pipeline's `after` trigger, and whether its upstreams are judged
    /// in time.
    pub after: AfterTrigger,
}

/// A pipeline's `after` trigger, as [`CronContext`] sees it.
///
/// Each `after` upstream is in time (a known latest start and a
/// `cron_check` of `on_time` or `relies_on_after`), known late (a
/// `cron_check` of `too_late`, `overdue` or `disabled`), or cannot be
/// judged (anything else: an unknown latest start, or `not_judged`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AfterTrigger {
    /// The pipeline has no `after` trigger.
    Absent,
    /// Every `after` upstream is in time.
    UpstreamsInTime,
    /// No `after` upstream is known late, but some cannot be judged. Holds
    /// those upstreams, in `after` order. A pipeline with no cron then reads
    /// `not_judged`; one with a late cron still reads `too_late`.
    UpstreamsNotJudged(Vec<String>),
    /// Some `after` upstream is known late. Holds every upstream not in
    /// time, late or not judged, in `after` order. The pipeline reads
    /// `too_late` when it has no cron or its cron is late.
    UpstreamsLate(Vec<String>),
}

impl LatestStartStatus {
    /// Project a core [`rocky_core::delivery::LatestStart`] onto the output
    /// shape, and judge the cron against it.
    pub fn from_latest_start(
        latest: rocky_core::delivery::LatestStart,
        cron: &CronContext,
    ) -> Self {
        let ts = |t: DateTime<Utc>| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let (state, reasons, at, product, due_at, missing_estimate) = match latest {
            rocky_core::delivery::LatestStart::Known {
                at,
                product,
                due_at,
            } => (
                LatestStartState::Known,
                Vec::new(),
                Some(at),
                Some(product),
                Some(due_at),
                Vec::new(),
            ),
            rocky_core::delivery::LatestStart::Unknown {
                reasons,
                missing_estimate,
            } => (
                LatestStartState::Unknown,
                reasons.into_iter().map(Into::into).collect(),
                None,
                None,
                None,
                missing_estimate,
            ),
        };

        let cron_check = if !cron.enabled || cron.paused {
            CronCheck::Disabled
        } else if !cron.has_cron {
            // No cron: only the `after` trigger starts the pipeline (the
            // reconciler runs it once its upstreams succeed). Judge that
            // trigger. With no `after` either, it runs by hand or by
            // freshness: nothing to judge.
            match (&cron.after, at) {
                // An upstream known late cannot start this pipeline in time,
                // whether or not this pipeline's own latest start is known.
                (AfterTrigger::UpstreamsLate(_), _) => CronCheck::TooLate,
                // An upstream that cannot be judged, with none known late:
                // nothing is known to be late, so no verdict either.
                (_, None) | (AfterTrigger::Absent | AfterTrigger::UpstreamsNotJudged(_), _) => {
                    CronCheck::NotJudged
                }
                (AfterTrigger::UpstreamsInTime, Some(_)) => CronCheck::ReliesOnAfter,
            }
        } else {
            // A cron with no next fire (awaiting its first anchor, or no next
            // occurrence) is `NotJudged` below, whatever its `after`.
            match (cron.next_fire_at, at) {
                (Some(fire), _) if fire < cron.now => CronCheck::Overdue,
                (Some(fire), Some(at)) if fire > at => match &cron.after {
                    AfterTrigger::UpstreamsInTime => CronCheck::ReliesOnAfter,
                    // The cron is known late, so an upstream that cannot be
                    // judged leaves it `too_late`: `after` cannot be relied on.
                    AfterTrigger::Absent
                    | AfterTrigger::UpstreamsNotJudged(_)
                    | AfterTrigger::UpstreamsLate(_) => CronCheck::TooLate,
                },
                (Some(_), Some(_)) => CronCheck::OnTime,
                (None, _) | (Some(_), None) => CronCheck::NotJudged,
            }
        };
        // The upstreams not judged in time, for the texts below.
        let untimely = match &cron.after {
            AfterTrigger::UpstreamsNotJudged(names) | AfterTrigger::UpstreamsLate(names) => names
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", "),
            AfterTrigger::Absent | AfterTrigger::UpstreamsInTime => String::new(),
        };

        // What the deadline asks for, for the texts below.
        let wanted = match (at, &product, due_at) {
            (Some(at), Some(product), Some(due)) => format!(
                "the latest start is {} for product `{product}`, due {}",
                ts(at),
                ts(due)
            ),
            _ => "the latest start is unknown".to_string(),
        };
        let (warning, note) = match (cron_check, cron.next_fire_at) {
            (CronCheck::TooLate, _) if !cron.has_cron => (
                Some(format!(
                    "the pipeline has no cron and runs only `after` other pipelines, and the \
                     `after` trigger cannot be relied on to start it in time: some upstream is \
                     known late (too late, overdue or disabled); not in time: {untimely}; \
                     {wanted}"
                )),
                None,
            ),
            (CronCheck::NotJudged, _)
                if !cron.has_cron && matches!(cron.after, AfterTrigger::UpstreamsNotJudged(_)) =>
            {
                (
                    None,
                    Some(format!(
                        "the pipeline has no cron and runs only `after` other pipelines; no \
                     upstream is known late, but {untimely} cannot be judged (an unknown \
                     latest start, or not judged), so this pipeline is not judged either; \
                     {wanted}"
                    )),
                )
            }
            (CronCheck::ReliesOnAfter, _) if !cron.has_cron => (
                None,
                Some(format!(
                    "the pipeline has no cron; the `after` trigger starts it, and every \
                     upstream is judged in time; {wanted}"
                )),
            ),
            (CronCheck::Disabled, _) => {
                // Name every cause: resuming alone does not start a disabled
                // schedule.
                let resume = "resume it with `rocky state schedule resume <pipeline>`";
                let cause = match (cron.enabled, cron.paused) {
                    (true, true) => format!("the pipeline is paused ({resume})"),
                    (false, true) => format!(
                        "the schedule is disabled or cannot be resolved, and the pipeline is \
                         paused (also {resume})"
                    ),
                    (_, false) => "the schedule is disabled or cannot be resolved".to_string(),
                };
                (
                    Some(format!(
                        "{cause}, so the scheduler will not start this pipeline for the \
                         deadline it feeds: {wanted}"
                    )),
                    None,
                )
            }
            (CronCheck::Overdue, Some(fire)) => (
                Some(format!(
                    "the cron is overdue: the fire at {} was missed and has not run; {wanted}",
                    ts(fire)
                )),
                None,
            ),
            (CronCheck::TooLate, Some(fire)) => (
                Some(format!(
                    "the cron starts too late to meet the deadline: the next fire at {} is \
                     after the latest start{}; {wanted}",
                    ts(fire),
                    if untimely.is_empty() {
                        String::new()
                    } else {
                        format!(
                            ", and the `after` trigger cannot be relied on: {untimely} has an \
                             unknown latest start or is not judged in time"
                        )
                    }
                )),
                None,
            ),
            (CronCheck::ReliesOnAfter, Some(fire)) => (
                None,
                Some(format!(
                    "the cron alone would start too late: the next fire at {} is after the \
                     latest start; the `after` trigger is relied on to start it in time; {wanted}",
                    ts(fire)
                )),
            ),
            (CronCheck::Overdue | CronCheck::TooLate | CronCheck::ReliesOnAfter, None)
            | (CronCheck::NotJudged | CronCheck::OnTime, _) => (None, None),
        };

        Self {
            state,
            reasons,
            at,
            product,
            due_at,
            missing_estimate,
            cron_check,
            // A pipeline with no cron has no cron to be late: its `too_late`
            // is carried by `warning` alone.
            cron_too_late: cron.has_cron
                && (cron_check == CronCheck::TooLate
                    || (cron_check == CronCheck::Overdue && at.is_some_and(|at| cron.now > at))),
            warning,
            note,
        }
    }
}

/// An active backoff window.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ScheduleThrottleStatus {
    /// Which backoff is suppressing the demand.
    pub kind: ScheduleThrottleKind,
    /// When the demand becomes eligible again.
    pub resume_at: DateTime<Utc>,
}

/// Why a demand is currently suppressed.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleThrottleKind {
    /// The failure backoff ladder (grows with `consecutive_failures`).
    FailureBackoff,
    /// The fixed backoff applied after a partial run.
    PartialBackoff,
    /// The flat re-probe after a run an active freeze marker held (#2569).
    FreezeHold,
}

/// One claim recorded against a pipeline.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ScheduleClaimStatus {
    /// The demand source (`cron` | `after` | `freshness` | `webhook`).
    pub source: String,
    /// Claim state (`submitted` | `released` | `completed`).
    pub state: String,
    /// The terminal outcome, when the claim is `completed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    /// The submission id — the join key to `GET /api/v1/jobs/{id}` and to run
    /// history.
    pub submission_id: String,
    /// The occurrence this claim belongs to. Null for a webhook demand, whose
    /// claim key carries a minted id rather than an instant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logical_ts: Option<DateTime<Utc>>,
    /// Attempts made against this claim.
    pub attempts: u32,
}

/// Roll-up counts over the reported pipelines.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ScheduleStatusCounts {
    /// Pipelines declaring a schedule (the length of `pipelines`).
    pub scheduled: usize,
    /// Of those, how many are enabled.
    pub enabled: usize,
    /// How many are currently inside a backoff window.
    pub throttled: usize,
    /// How many have a `submitted` claim — a run believed to be in flight.
    pub in_flight: usize,
    /// How many are paused at runtime (`paused`).
    pub paused: usize,
    /// How many have a `next_fire_at` in the past (overdue). A paused
    /// pipeline is not counted: it is held, not late.
    pub overdue: usize,
    /// How many declare a schedule that cannot be resolved.
    pub config_errors: usize,
}

/// Delivery state of one product deadline: was the latest delivery on time,
/// and is the next one at risk.
///
/// Reported by `rocky product status` and, per pipeline, by the scheduler
/// status. `on_time` and `late_by_seconds` are facts about the latest
/// delivery. `at_risk` rests on [`DurationEstimateStatus`], and is `null`
/// whenever the estimate is `unknown`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DeliveryStatus {
    /// The product whose deadline this is.
    pub product: String,
    /// The model the product delivers.
    pub output_model: String,
    /// The product's `deliver_by` cron expression.
    pub deliver_by: String,
    /// The timezone `deliver_by` is read in.
    pub timezone: String,
    /// The deadline the latest delivery served, when its run recorded one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_due_at: Option<DateTime<Utc>>,
    /// When the latest production delivery finished.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_delivered_at: Option<DateTime<Utc>>,
    /// Whether the latest delivery met its deadline. `null` when no
    /// delivery recorded a deadline.
    pub on_time: Option<bool>,
    /// How late the latest delivery was, in seconds; `0` when on time.
    /// `null` when no delivery recorded a deadline.
    pub late_by_seconds: Option<u64>,
    /// The deadline the next delivery must meet. A time in the past means
    /// the next delivery is already late.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_due_at: Option<DateTime<Utc>>,
    /// True when the p90 duration is longer than the time left before
    /// `next_due_at`. `null` when the estimate is `unknown`: no verdict.
    pub at_risk: Option<bool>,
    /// The duration estimate `at_risk` rests on.
    pub estimate: DurationEstimateStatus,
}

/// A p50/p90 duration estimate and the sample behind it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DurationEstimateStatus {
    /// `known` with at least 5 runs; `unknown` below that, and then no
    /// verdict rests on the estimate.
    pub state: EstimateState,
    /// What was timed: `model_delivery` (run start to the model's finish)
    /// or `pipeline_run` (run start to run finish).
    pub basis: EstimateBasis,
    /// How many production runs the estimate read.
    pub n: usize,
    /// The most runs it reads (the newest 20).
    pub window: usize,
    /// Median duration in milliseconds, when `known`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_ms: Option<u64>,
    /// 90th-percentile duration in milliseconds, when `known`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p90_ms: Option<u64>,
    /// True when the newest 5 runs were all slower than the p90 of the
    /// older ones, so `p90_ms` is the slowest of those 5.
    pub growth: bool,
}

/// Whether a duration estimate has enough runs to judge from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EstimateState {
    /// At least 5 runs: the band is reported.
    Known,
    /// Fewer than 5 runs: no band, no verdict.
    Unknown,
}

/// What a duration estimate timed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EstimateBasis {
    /// From run start to the product's output model finishing.
    ModelDelivery,
    /// From run start to run finish, for the whole pipeline.
    PipelineRun,
}

impl DurationEstimateStatus {
    /// Project a core estimate onto the output shape.
    pub fn from_estimate(
        estimate: &rocky_core::delivery::DurationEstimate,
        basis: EstimateBasis,
    ) -> Self {
        let band = estimate.band;
        Self {
            state: match band {
                Some(_) => EstimateState::Known,
                None => EstimateState::Unknown,
            },
            basis,
            n: estimate.n,
            window: estimate.window,
            p50_ms: band.map(|band| band.p50_ms),
            p90_ms: band.map(|band| band.p90_ms),
            growth: band.is_some_and(|band| band.growth),
        }
    }
}

impl DeliveryStatus {
    /// Judge `deadline` from the store and build the output row.
    ///
    /// Reads the latest production delivery of the deadline's model. Uses
    /// `estimate` for `at_risk`. Without a store there is no delivery and no
    /// estimate, so every verdict is `null`.
    ///
    /// # Errors
    ///
    /// Returns an error when run history cannot be read.
    pub fn judge(
        deadline: &rocky_core::delivery::ProductDeadline,
        store: Option<&rocky_core::state::StateStore>,
        estimate: &rocky_core::delivery::DurationEstimate,
        basis: EstimateBasis,
        now: DateTime<Utc>,
    ) -> Result<Self, rocky_core::state::StateError> {
        let last = match store {
            Some(store) => store
                .last_delivery(
                    &deadline.output_model,
                    rocky_core::state::UnrecordedScope::Exclude,
                    None,
                )?
                .map(|execution| rocky_core::delivery::LastDelivery {
                    finished_at: execution.finished_at,
                    due_at: execution.due_at,
                }),
            None => None,
        };
        let verdict =
            rocky_core::delivery::delivery_verdict(&deadline.deliver_by, last, estimate, now);
        Ok(Self {
            product: deadline.product.clone(),
            output_model: deadline.output_model.clone(),
            deliver_by: deadline.deliver_by.cron.clone(),
            timezone: deadline.deliver_by.tz.name().to_string(),
            last_due_at: verdict.last_due_at,
            last_delivered_at: verdict.last_delivered_at,
            on_time: verdict.on_time,
            late_by_seconds: verdict.late_by_seconds,
            next_due_at: verdict.next_due_at,
            at_risk: verdict.at_risk,
            estimate: DurationEstimateStatus::from_estimate(estimate, basis),
        })
    }
}

// ---------------------------------------------------------------------------

/// JSON output for `rocky state schedule spool`, mirrored by
/// `GET /api/v1/schedule/spool`.
///
/// The webhook spool is the queue of demands accepted by the ingress but not
/// yet consumed by a tick. [`ScheduleStatusOutput`] is blind to it: that
/// snapshot reports *claims*, which exist only once a tick has picked a demand
/// up, so a demand sitting here appears nowhere in `GET /api/v1/schedule`.
/// This output is the missing half — what has been accepted and is still
/// waiting.
///
/// **Pending only.** Consumed demands are excluded: `.done` tombstones are the
/// 24h idempotency window for `kind = id`, not outstanding work. Already
/// quarantined files are excluded from `pending` too and counted in
/// `counts.corrupt`.
///
/// **Fail-closed on an unreadable spool.** A spool directory that is present
/// but cannot be read is an error, never an empty list. That distinction is
/// the whole bug class behind #1710/#1752/#1731: a present-but-unreadable
/// spool that read as empty let every wrapper see a healthy tick while the
/// webhook demand source was silently not firing. An *absent* spool is
/// different and is fine — it means no webhook has ever been accepted here.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ScheduleSpoolOutput {
    pub version: String,
    pub command: String,
    /// The spool directory this listing was read from
    /// (`<project>/.rocky/pending-demands`).
    ///
    /// Surfaced for the same reason [`ScheduleHoldOutput`] names its state
    /// file: a `serve --scheduler` rooted at a different project has a
    /// different spool, and reading the wrong one must not look like an empty
    /// queue.
    pub spool_path: String,
    /// Outstanding demands, oldest first, tie-broken by `demand_uid` so the
    /// order is total. Empty when nothing is queued.
    ///
    /// This is arrival order, which is **not** the order a tick consumes them
    /// in: a spool file is named for the blake3 of its `(pipeline, kind,
    /// token)` dedup tuple, so the tick's sorted-by-filename walk is
    /// deterministic but unrelated to time. Arrival order is what an operator
    /// triaging a stuck queue needs.
    pub pending: Vec<SpoolPendingEntry>,
    /// Entries that could not be reported, with the reason for each. Never
    /// silently dropped — a demand this command cannot read is still a demand
    /// blocking the queue, and staying quiet about it is the #1731 failure one
    /// level up.
    pub skipped: Vec<SpoolSkippedEntry>,
    /// Roll-up counts over this listing.
    pub counts: SpoolCounts,
}

impl ScheduleSpoolOutput {
    /// Assemble the document, deriving `counts` from the lists so the two can
    /// never disagree.
    pub fn new(
        spool_path: String,
        pending: Vec<SpoolPendingEntry>,
        skipped: Vec<SpoolSkippedEntry>,
        corrupt: usize,
    ) -> Self {
        ScheduleSpoolOutput {
            version: VERSION.to_string(),
            command: "state-schedule-spool".to_string(),
            spool_path,
            counts: SpoolCounts {
                pending: pending.len(),
                skipped: skipped.len(),
                corrupt,
            },
            pending,
            skipped,
        }
    }
}

/// One demand accepted by the webhook ingress and not yet consumed.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SpoolPendingEntry {
    /// The uid minted at acceptance. This is the claim-key discriminator and
    /// the join key to a claim in [`ScheduleStatusOutput`] once a tick picks
    /// the demand up.
    pub demand_uid: String,
    /// The target pipeline. Validated against the config before acceptance,
    /// so this always names a pipeline that existed when the demand arrived.
    pub pipeline: String,
    /// `id` or `body` — which dedup discipline the demand was accepted under.
    pub kind: String,
    /// The raw dedup token.
    ///
    /// For `kind = id` this is **caller-supplied text**, taken verbatim from
    /// the delivery header and never interpreted by the engine; for
    /// `kind = body` it is a copy of `body_hash`. Present because it is the
    /// dedup key an operator needs when a webhook appears stuck.
    ///
    /// Because a caller controls it, a consumer must render it as inert text.
    /// The browser UI does: React escapes by default and no production
    /// component uses `dangerouslySetInnerHTML` (`engine/ui/src/components.tsx`),
    /// with the pattern in `SamplePanel.test.tsx` pinning a hostile string as
    /// text and never as an element.
    pub token: String,
    /// When the ingress accepted the demand.
    pub received_at: DateTime<Utc>,
    /// blake3 hex of the raw request body.
    pub body_hash: String,
}

/// A spool entry this listing could not report, and why.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SpoolSkippedEntry {
    /// The file name within the spool directory. Only the name, not the full
    /// path, which `spool_path` already carries.
    pub file: String,
    /// Why it was skipped: `unreadable` (the file could not be read),
    /// `malformed` (its JSON did not parse), or `bad_timestamp` (its
    /// `received_at` is not a valid RFC3339 instant).
    pub reason: String,
    /// The underlying detail, for an operator deciding what to do with the
    /// file.
    pub detail: String,
}

/// Roll-up counts over a spool listing.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SpoolCounts {
    /// Outstanding demands reported in `pending`.
    pub pending: usize,
    /// Entries in `skipped`.
    pub skipped: usize,
    /// Files already quarantined as corrupt by a previous tick. These are not
    /// in `pending` or `skipped` — the queue has set them aside — but a
    /// non-zero count means demands were accepted and never ran.
    pub corrupt: usize,
}

/// The running server's posture, served by `GET /api/v1/settings`.
///
/// **An allowlist, not a config dump.** Every field below is projected
/// individually, by hand, in `crate::api::settings_output` — from a
/// [`rocky_server::state::SettingsSnapshot`] of primitives plus two fieldless
/// enum labels taken out of the config file, after which the config is dropped.
/// No `RockyConfig` is serialised or `Debug`-printed anywhere on that path:
/// `AdapterConfig`'s `Debug` prints its `.extra` map, which is unbounded
/// caller-supplied TOML, so a config that merely *passed through* this type
/// would be a disclosure surface.
///
/// No secret appears — not the Bearer token, not `ROCKY_WEBHOOK_SECRET`. The
/// token is reported as its name and scope; the webhook secret as whether it is
/// usable.
///
/// To be exact about what enforces that: the **projection function** does, not
/// the type. Rust would happily let a future field carry a secret. What makes
/// it hold is that the projection names every field explicitly, and three tests
/// stand behind it — `settings_reports_exactly_the_allowlisted_fields` fails
/// when a field is *added*, `settings_never_discloses_a_configured_secret`
/// greps this document for three real configured secrets, and
/// `no_safe_route_discloses_a_configured_secret` greps every safe route for the
/// same three.
///
/// **API-only, deliberately.** There is no `rocky settings` verb, because this
/// document describes *a server that is running* and a one-shot CLI invocation
/// would have to invent one. [`ScheduleStatusOutput`] is the established
/// precedent for a route with no CLI oracle.
///
/// **Freshness.** Everything except `state_backend` and `concurrency_control`
/// is fixed when the process starts and cannot change while it runs.
///
/// Those two come from `rocky.toml`, and are read **once, on the first request
/// to this route**, then fixed for the life of the process. Deliberately not at
/// startup: on a plain `rocky serve` nothing on the path to binding the
/// listener reads a file, and an eager read would put one there — letting a
/// `rocky.toml` that is a FIFO or sits on a stalled mount stop the server
/// binding at all. (`--scheduler` without an explicit `--poll-interval` already
/// reads the config before binding; that path is unchanged.)
///
/// That read is bounded by one permit and a deadline, so a stuck file cannot
/// starve the server either: a caller that finds it busy gets `503
/// engine_busy`, and one whose read blows the deadline gets `504
/// settings_config_timeout`. Every other field is unaffected.
///
/// So they are a snapshot, not a live view, and the scheduler re-reads that
/// same file every tick — a config edited after the first request to this route
/// is not reflected here, while the scheduler acts on the new one.
#[derive(Debug, Serialize, JsonSchema)]
pub struct SettingsOutput {
    /// The host the listener is bound to, verbatim (`127.0.0.1`, `0.0.0.0`, …).
    ///
    /// The same `String` `ServeConfig` binds — `serve` lends one value to both,
    /// so this cannot name a host the server is not actually on.
    pub bind_host: String,
    /// Extra `Host` header values the `Host`/`Origin` guard accepts.
    ///
    /// This is what is **enforced**, not what was typed: the guard runs on a
    /// loopback bind, on a `--ui` bind and with `--tls-terminated`, so this is
    /// `[]` on a non-loopback bind with neither flag, whatever `--allowed-host`
    /// said. Reporting the raw flag list would claim a guard that is not
    /// running.
    pub allowed_hosts: Vec<String>,
    /// The CORS allowlist actually installed. Empty means same-origin only.
    ///
    /// Like `allowed_hosts`, this is what is **enforced**: `build_cors_layer`
    /// drops an `--allowed-origin` that is not a valid header value, and an
    /// origin it could not install grants nothing. Both this and the layer come
    /// from one derivation, so the report cannot drift from the layer.
    pub allowed_origins: Vec<String>,
    /// Whether a resident reconciler is running (`--scheduler`).
    pub scheduler: bool,
    /// Whether the embedded browser UI is served at `/ui/` (`--ui`).
    pub ui: bool,
    /// Whether `ROCKY_WEBHOOK_SECRET` can sign a webhook.
    ///
    /// Reported even when `scheduler` is `false`, which is the point: it tells
    /// an operator what will happen when they turn the scheduler on.
    pub webhook_secret: WebhookSecretStatus,
    /// The configured Bearer token, as its name and scope — never its value.
    ///
    /// `null` means **no token is configured**, which the server permits only on
    /// a loopback bind (`api::serve` refuses to bind a non-loopback host with no
    /// auth). That is the most exposure-relevant answer this route gives, so it
    /// is a distinguishable `null` rather than a token named "none".
    pub token: Option<TokenSettings>,
    /// `[state] backend`, as read on the first request to this route. `null`
    /// when there was no readable config — `config_status` says which.
    pub state_backend: Option<rocky_core::config::StateBackend>,
    /// `[state] concurrency_control` as the writers resolve it, read at the
    /// same moment as `state_backend`: `cas` when it is requested (explicitly,
    /// or as the default on `s3`, `gcs` and `tiered`) and the backend can do
    /// it; otherwise `off`, so an explicit `cas` on `local` or `valkey` reports
    /// `off`. The writers' startup conditional-write probe is not run for it,
    /// so `rocky doctor` is where a store that falls back to `off` after the
    /// probe shows up. `null` on the same condition as `state_backend`.
    pub concurrency_control: Option<rocky_core::config::ConcurrencyControl>,
    /// What happened when `rocky.toml` was read.
    ///
    /// Carried so a `null` backend is explainable: a project with no config and
    /// a project whose config is broken are different facts, and no other HTTP
    /// route distinguishes them today.
    pub config_status: ConfigStatus,
}

/// Whether `ROCKY_WEBHOOK_SECRET` can actually sign a webhook.
///
/// Named by operator consequence rather than by error kind — the question this
/// answers is "what happens if I turn the scheduler on?".
#[derive(Debug, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WebhookSecretStatus {
    /// Set, non-blank, readable. Webhook requests must carry a signature.
    Present,
    /// Not set. On a loopback bind the webhook accepts UNSIGNED requests; on a
    /// non-loopback bind the route answers `404`.
    Absent,
    /// Set, but blank or not valid UTF-8. `--scheduler` will refuse to start —
    /// the startup gate rejects both.
    SetButUnusable,
}

/// What happened when `rocky.toml` was read at server start.
#[derive(Debug, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConfigStatus {
    /// Read and parsed.
    Loaded,
    /// No `rocky.toml`. An ordinary fact about the project, not a failure.
    Absent,
    /// Present, but could not be read or parsed. The server still started —
    /// `rocky serve` does not require a config — but the scheduler will skip
    /// every tick until it parses.
    Unreadable,
}

/// The configured Bearer token, described without disclosing it.
#[derive(Debug, Serialize, JsonSchema)]
pub struct TokenSettings {
    /// `default` for the one shared token. With `--token-file`, the name of the
    /// person whose token sent this request.
    pub name: String,
    /// What the token may do.
    pub scope: TokenScopeLabel,
}

/// The spellings `--token-scope` accepts.
#[derive(Debug, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum TokenScopeLabel {
    /// Every route, mutating included.
    Full,
    /// Safe HTTP methods only; anything else is refused `403`.
    ReadOnly,
}

/// When set, [`print_json`] emits compact (single-line) JSON instead of
/// pretty-printed. Used by `rocky run --watch` to honour its
/// newline-delimited-stream contract: each iteration's `RunOutput` lands
/// as one parseable line on stdout, with the human-readable banner
/// (`[watch] watching ...`, `[watch] detected change`, `[watch] run
/// completed in ...`) on stderr. Non-watch one-shot commands keep
/// pretty-printing because they're read by humans.
///
/// Process-global because the streaming contract spans every `run()`
/// call site reachable from the watch loop, and threading a flag through
/// every helper that calls `print_json` would touch dozens of signatures
/// for a behaviour that only one caller cares about today. If a future
/// command needs both modes interleaved, swap this for a `&Renderer`
/// passed explicitly down the call tree.
pub static COMPACT_JSON: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Prints output as JSON or formatted table.
pub fn print_json<T: Serialize>(output: &T) -> anyhow::Result<()> {
    let json = if COMPACT_JSON.load(std::sync::atomic::Ordering::Relaxed) {
        serde_json::to_string(output)?
    } else {
        serde_json::to_string_pretty(output)?
    };
    println!("{json}");
    Ok(())
}

/// Process-global flag: when set, stdout is reserved exclusively for the JSON
/// document, so human-readable progress/summary lines must go to stderr.
///
/// The unified-DAG path (`rocky run --dag`, `rocky apply`) drives each node as
/// a sub-run with `json = false`, so those sub-runs take their human-summary
/// branch and would otherwise print "transformation pipeline complete: …",
/// "Copied N tables …", "Seed complete: …" etc. to stdout *before* the outer
/// `DagRunOutput` JSON payload. With `-o json` the orchestrator contract is
/// that stdout is exactly one JSON document, so we flip this flag once at the
/// top of a JSON-mode run and have the summary printers emit to stderr via
/// [`status_line!`] instead. Human (table) mode never sets it.
static STDOUT_RESERVED_FOR_JSON: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Reserve stdout for the JSON document — see [`STDOUT_RESERVED_FOR_JSON`].
///
/// Idempotent and set-only: called once when a run resolves to JSON output.
pub fn reserve_stdout_for_json() {
    STDOUT_RESERVED_FOR_JSON.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether human progress/summary lines must be routed to stderr instead of
/// stdout — see [`STDOUT_RESERVED_FOR_JSON`]. Consulted by [`status_line!`].
pub fn is_stdout_reserved_for_json() -> bool {
    STDOUT_RESERVED_FOR_JSON.load(std::sync::atomic::Ordering::Relaxed)
}

/// Print a human-readable progress/summary line, honoring the
/// stdout-reserved-for-JSON contract.
///
/// Identical to `println!` in human/table mode. When stdout is reserved for a
/// JSON document (see [`reserve_stdout_for_json`]) the line is routed to stderr
/// so it can't precede or corrupt the JSON payload an orchestrator parses from
/// stdout. Use this for every run-path summary line that lives in a
/// non-`output_json` branch.
#[macro_export]
macro_rules! status_line {
    ($($arg:tt)*) => {{
        if $crate::output::is_stdout_reserved_for_json() {
            eprintln!($($arg)*);
        } else {
            println!($($arg)*);
        }
    }};
}

#[cfg(test)]
mod model_detail_sql_cap_tests {
    use super::*;

    #[test]
    fn short_sql_is_served_whole() {
        let (sql, cut) = cap_model_sql("SELECT 1");
        assert_eq!(sql, "SELECT 1");
        assert!(!cut);
    }

    #[test]
    fn sql_exactly_at_the_cap_is_not_cut() {
        let sql = "x".repeat(MODEL_DETAIL_SQL_CAP_BYTES);
        let (served, cut) = cap_model_sql(&sql);
        assert_eq!(served.len(), MODEL_DETAIL_SQL_CAP_BYTES);
        assert!(!cut);
    }

    #[test]
    fn typed_column_keeps_nested_struct_nullability_and_renders_a_label() {
        use rocky_ir::types::{RockyType, StructField, TypedColumn};

        let column = TypedColumn {
            name: "address".to_string(),
            data_type: RockyType::Struct(vec![
                StructField {
                    name: "street".to_string(),
                    data_type: RockyType::String,
                    nullable: true,
                },
                StructField {
                    name: "zip".to_string(),
                    data_type: RockyType::Decimal {
                        precision: 5,
                        scale: 0,
                    },
                    nullable: false,
                },
            ]),
            nullable: false,
        };
        let out = TypedColumnOutput::from_typed_column(&column);
        // The label drops the inner nullability; the structured type keeps it.
        assert_eq!(
            out.data_type_display,
            "STRUCT<street:STRING,zip:DECIMAL(5,0)>"
        );
        assert_eq!(out.data_type, column.data_type);
        let json = serde_json::to_value(&out).unwrap();
        assert_eq!(json["data_type"]["Struct"][0]["nullable"], true);
        assert_eq!(json["data_type"]["Struct"][1]["nullable"], false);
        assert_eq!(json["nullable"], false);
    }

    #[test]
    fn long_sql_is_cut_on_a_char_boundary() {
        // Fill up to one byte short of the cap, then a 2-byte character
        // straddles it: the cut must fall back to the boundary before it.
        let mut sql = "x".repeat(MODEL_DETAIL_SQL_CAP_BYTES - 1);
        sql.push('é');
        sql.push_str("SELECT 1");
        let (served, cut) = cap_model_sql(&sql);
        assert!(cut);
        assert_eq!(served.len(), MODEL_DETAIL_SQL_CAP_BYTES - 1);
        assert!(sql.starts_with(&served));
    }
}

#[cfg(test)]
mod cost_finalize_tests {
    use super::*;
    use rocky_core::config::{BudgetBreachAction, BudgetConfig, CostSection};

    fn mat(asset_key: &[&str], duration_ms: u64) -> MaterializationOutput {
        MaterializationOutput {
            volume: None,
            write_evidence: None,
            asset_key: asset_key.iter().map(|s| (*s).to_string()).collect(),
            notes: vec![],
            attempts: Vec::new(),
            rows_copied: None,
            duration_ms,
            started_at: Utc::now(),
            metadata: MaterializationMetadata {
                strategy: "full_refresh".to_string(),
                watermark: None,
                target_table_full_name: None,
                sql_hash: None,
                column_count: None,
                compile_time_ms: None,
            },
            partition: None,
            cost_usd: None,
            bytes_scanned: None,
            bytes_written: None,
            egress_bytes: None,
            tenant: None,
            job_ids: Vec::new(),
            skip_internal: None,
            recipe_identity: None,
            output_column_hashes: None,
            consumed_column_baseline: None,
            output_version: None,
            stored_bytes: None,
            upstream_reads: None,
            output_target: None,
        }
    }

    fn sample_identity() -> RecipeIdentityInternal {
        RecipeIdentityInternal {
            recipe_hash: "2148e619b51421f51cfb3fac423145fe245bbe409b74f31c22d703ab07453036"
                .to_string(),
            env_hash: "bbf2c2045328f738683a6336df5fa61b5f00076aeaed7c495c04f9d6991d92bd"
                .to_string(),
            hash_scheme: "v1".to_string(),
        }
    }

    #[test]
    fn recipe_manifest_properties_none_without_identity() {
        let m = mat(&["wh", "silver", "orders"], 100);
        assert!(
            super::recipe_manifest_properties(&m, "run-1", "1.58.0").is_none(),
            "a materialization without recipe_identity yields no manifest props"
        );
    }

    #[test]
    fn recipe_manifest_properties_default_run_omits_inputs() {
        // Default run path: recipe_identity stamped, but skip_internal is None
        // (no observed inputs) — inputs_hash/inputs_proof_class must both be
        // absent, matching a managed Databricks run.
        let mut m = mat(&["wh", "silver", "orders"], 100);
        m.recipe_identity = Some(sample_identity());
        let props = super::recipe_manifest_properties(&m, "run-42", "1.58.0").unwrap();

        assert_eq!(props["recipe_manifest.manifest_version"], "0.1");
        assert_eq!(props["recipe_manifest.hash_scheme"], "v1");
        assert_eq!(
            props["recipe_manifest.program_hash"],
            "2148e619b51421f51cfb3fac423145fe245bbe409b74f31c22d703ab07453036"
        );
        assert_eq!(
            props["recipe_manifest.env_hash"],
            "bbf2c2045328f738683a6336df5fa61b5f00076aeaed7c495c04f9d6991d92bd"
        );
        assert_eq!(props["recipe_manifest.producer.name"], "rocky");
        assert_eq!(props["recipe_manifest.producer.version"], "1.58.0");
        assert_eq!(props["recipe_manifest.subject.model"], "orders");
        assert_eq!(props["recipe_manifest.subject.run_id"], "run-42");
        assert_eq!(props["recipe_manifest.subject.status"], "success");
        assert!(
            !props.contains_key("recipe_manifest.inputs_hash"),
            "no observed inputs → inputs_hash omitted"
        );
        assert!(
            !props.contains_key("recipe_manifest.inputs_proof_class"),
            "no observed inputs → inputs_proof_class omitted (both-or-neither)"
        );
    }

    #[test]
    fn recipe_manifest_properties_with_observed_inputs_writes_pair() {
        // When the run observed inputs (skip-gate populated upstream
        // signatures), inputs_hash + inputs_proof_class travel together.
        let mut m = mat(&["wh", "silver", "orders"], 100);
        m.recipe_identity = Some(sample_identity());
        m.skip_internal = Some(ModelSkipState {
            skip_hash: Some("skip-key-fixed".to_string()),
            upstream_freshness: vec![rocky_core::state::UpstreamSig {
                upstream_key: "wh.raw.events".to_string(),
                max_ts: None,
                row_count: Some(42),
                change_marker: None,
                consumed_column_hashes: None,
            }],
        });
        let props = super::recipe_manifest_properties(&m, "run-7", "1.58.0").unwrap();
        assert!(props.contains_key("recipe_manifest.inputs_hash"));
        assert_eq!(
            props["recipe_manifest.inputs_proof_class"], "heuristic",
            "a watermark upstream is a heuristic (freshness, not byte-identity) claim"
        );
    }

    #[test]
    fn populate_cost_summary_no_op_on_unbilled_adapter() {
        let mut out = RunOutput::new(String::new(), 1000, 1);
        out.materializations.push(mat(&["a", "b", "c"], 1000));
        out.populate_cost_summary("fivetran", &CostSection::default());
        assert!(out.cost_summary.is_none(), "unbilled adapters skip cost");
        assert!(out.materializations[0].cost_usd.is_none());
    }

    #[test]
    fn populate_cost_summary_duckdb_is_zero() {
        let mut out = RunOutput::new(String::new(), 1000, 1);
        out.materializations.push(mat(&["a", "b"], 2000));
        out.populate_cost_summary("duckdb", &CostSection::default());
        let summary = out.cost_summary.as_ref().unwrap();
        assert_eq!(summary.adapter_type, "duckdb");
        assert_eq!(summary.total_duration_ms, 2000);
        assert_eq!(summary.total_cost_usd, Some(0.0));
        assert_eq!(summary.per_model.len(), 1);
        assert_eq!(summary.per_model[0].cost_usd, Some(0.0));
        assert_eq!(out.materializations[0].cost_usd, Some(0.0));
    }

    #[test]
    fn populate_cost_summary_bigquery_uses_bytes_scanned() {
        // When the BigQuery adapter populates `bytes_scanned` from
        // `statistics.query.totalBytesBilled`, `populate_cost_summary`
        // must produce a real dollar figure rather than the `None` it
        // returned before the plumbing landed.
        // 1 TB billed at $6.25/TB → $6.25.
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        let mut m = mat(&["orders"], 1_000);
        m.bytes_scanned = Some(1_000_000_000_000); // 1 TB.
        out.materializations.push(m);
        out.populate_cost_summary("bigquery", &CostSection::default());
        let summary = out
            .cost_summary
            .as_ref()
            .expect("BigQuery is a billed warehouse");
        let total = summary.total_cost_usd.expect("bytes_scanned drives cost");
        assert!((total - 6.25).abs() < 1.0e-6, "total cost = {total}");
        assert_eq!(out.materializations[0].cost_usd, Some(6.25));
    }

    #[test]
    fn populate_cost_summary_bigquery_none_when_bytes_missing() {
        // When the adapter doesn't report bytes (e.g. a DDL that
        // BigQuery returned without `statistics`), the cost column
        // stays `None` — don't silently fall back to a duration-based
        // figure that would be off by orders of magnitude for a
        // bytes-priced warehouse.
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        out.materializations.push(mat(&["orders"], 1_000));
        out.populate_cost_summary("bigquery", &CostSection::default());
        let summary = out.cost_summary.as_ref().unwrap();
        assert!(summary.total_cost_usd.is_none());
        assert!(out.materializations[0].cost_usd.is_none());
    }

    #[test]
    fn populate_cost_summary_databricks_uses_duration() {
        let mut out = RunOutput::new(String::new(), 3_600_000, 1);
        out.materializations.push(mat(&["orders"], 1_800_000));
        out.materializations.push(mat(&["customers"], 1_800_000));
        let cost_cfg = CostSection {
            storage_cost_per_gb_month: Some(0.023),
            compute_cost_per_dbu: Some(0.40),
            warehouse_size: "Medium".to_string(),
            min_history_runs: 5,
            ..Default::default()
        };
        out.populate_cost_summary("databricks", &cost_cfg);

        let summary = out.cost_summary.as_ref().unwrap();
        // 1 hr total on Medium (24 DBU/hr) at $0.40/DBU = $9.60.
        let total = summary.total_cost_usd.unwrap();
        assert!((total - 9.60).abs() < 1.0e-6, "total cost = {total}");
        assert_eq!(summary.per_model.len(), 2);
    }

    #[test]
    fn check_and_record_budget_noop_when_unset() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        let budget = BudgetConfig::default();
        assert!(out.check_and_record_budget(&budget, None).is_ok());
        assert!(out.budget_breaches.is_empty());
    }

    #[test]
    fn check_and_record_budget_warn_flags_but_succeeds() {
        let mut out = RunOutput::new(String::new(), 7_200_000, 1);
        out.materializations.push(mat(&["huge"], 7_200_000));
        out.populate_cost_summary(
            "databricks",
            &CostSection {
                storage_cost_per_gb_month: Some(0.023),
                compute_cost_per_dbu: Some(0.40),
                warehouse_size: "Medium".to_string(),
                min_history_runs: 5,
                ..Default::default()
            },
        );
        let budget = BudgetConfig {
            max_usd: Some(5.0),
            max_duration_ms: Some(60_000),
            max_bytes_scanned: None,
            on_breach: BudgetBreachAction::Warn,
        };
        assert!(out.check_and_record_budget(&budget, Some("run-1")).is_ok());
        assert_eq!(out.budget_breaches.len(), 2);
    }

    #[test]
    fn check_and_record_budget_error_returns_err() {
        let mut out = RunOutput::new(String::new(), 120_000, 1);
        out.materializations.push(mat(&["over"], 120_000));
        out.populate_cost_summary("duckdb", &CostSection::default());
        let budget = BudgetConfig {
            max_usd: None,
            max_duration_ms: Some(60_000),
            max_bytes_scanned: None,
            on_breach: BudgetBreachAction::Error,
        };
        let result = out.check_and_record_budget(&budget, None);
        assert!(result.is_err(), "error mode must return Err on breach");
        assert_eq!(out.budget_breaches.len(), 1);
        assert_eq!(out.budget_breaches[0].limit_type, "max_duration_ms");
    }

    #[test]
    fn check_and_record_budget_trips_on_max_bytes_scanned() {
        // Synthetic run: two BigQuery-style materializations each
        // reporting 1_000_000 bytes scanned. With
        // `max_bytes_scanned = 1_000_000`, total of 2_000_000 must
        // trip the breach and (because `on_breach = "error"`) return
        // `Err`.
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        let mut m1 = mat(&["a"], 500);
        m1.bytes_scanned = Some(1_000_000);
        let mut m2 = mat(&["b"], 500);
        m2.bytes_scanned = Some(1_000_000);
        out.materializations.push(m1);
        out.materializations.push(m2);
        out.populate_cost_summary("bigquery", &CostSection::default());
        assert_eq!(
            out.cost_summary
                .as_ref()
                .and_then(|s| s.total_bytes_scanned),
            Some(2_000_000),
        );

        let budget = BudgetConfig {
            max_usd: None,
            max_duration_ms: None,
            max_bytes_scanned: Some(1_000_000),
            on_breach: BudgetBreachAction::Error,
        };
        let result = out.check_and_record_budget(&budget, Some("run-bytes"));
        assert!(result.is_err(), "scan-volume breach must return Err");
        assert_eq!(out.budget_breaches.len(), 1);
        assert_eq!(out.budget_breaches[0].limit_type, "max_bytes_scanned");
        assert!((out.budget_breaches[0].limit - 1_000_000.0).abs() < f64::EPSILON);
        assert!((out.budget_breaches[0].actual - 2_000_000.0).abs() < f64::EPSILON);
    }

    #[test]
    fn a_budget_limit_with_no_reported_figure_is_named_as_unchecked() {
        let budget = rocky_core::config::BudgetConfig {
            max_usd: Some(5.0),
            max_duration_ms: None,
            max_bytes_scanned: Some(1_000_000),
            ..Default::default()
        };
        let unchecked = super::unchecked_budget_limits(&budget, None, None);
        assert_eq!(unchecked.len(), 2, "{unchecked:?}");
        assert!(unchecked[0].contains("max_bytes_scanned = 1000000 was not checked"));
        assert!(unchecked[1].contains("max_usd = 5 was not checked"));
        assert!(super::unchecked_budget_limits(&budget, Some(1.0), Some(10)).is_empty());
        let unset = rocky_core::config::BudgetConfig::default();
        assert!(super::unchecked_budget_limits(&unset, None, None).is_empty());
    }

    #[test]
    fn check_and_record_budget_no_breach_when_max_bytes_scanned_unset() {
        // Same synthetic 2 MB run, but `max_bytes_scanned` defaults to
        // `None` — no breach regardless of scan total.
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        let mut m = mat(&["a"], 500);
        m.bytes_scanned = Some(2_000_000);
        out.materializations.push(m);
        out.populate_cost_summary("bigquery", &CostSection::default());

        let budget = BudgetConfig::default();
        assert!(out.check_and_record_budget(&budget, None).is_ok());
        assert!(out.budget_breaches.is_empty());
    }
}

#[cfg(test)]
mod run_record_tests {
    use super::*;
    use rocky_core::state::{RunStatus, RunTrigger};

    fn mat(
        asset_key: &[&str],
        duration_ms: u64,
        sql_hash: Option<&str>,
        started_at: DateTime<Utc>,
    ) -> MaterializationOutput {
        MaterializationOutput {
            volume: None,
            write_evidence: None,
            asset_key: asset_key.iter().map(|s| (*s).to_string()).collect(),
            notes: vec![],
            attempts: Vec::new(),
            rows_copied: Some(42),
            duration_ms,
            started_at,
            metadata: MaterializationMetadata {
                strategy: "full_refresh".to_string(),
                watermark: None,
                target_table_full_name: None,
                sql_hash: sql_hash.map(str::to_string),
                column_count: None,
                compile_time_ms: None,
            },
            partition: None,
            cost_usd: None,
            bytes_scanned: None,
            bytes_written: None,
            egress_bytes: None,
            tenant: None,
            job_ids: Vec::new(),
            skip_internal: None,
            recipe_identity: None,
            output_column_hashes: None,
            consumed_column_baseline: None,
            output_version: None,
            stored_bytes: None,
            upstream_reads: None,
            output_target: None,
        }
    }

    fn fixed_start() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-04-21T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn to_run_record_uses_per_model_started_at() {
        let mut out = RunOutput::new(String::new(), 5_000, 1);
        out.tables_copied = 2;
        let run_started = fixed_start();
        // Simulate parallel execution: orders starts at +0s (runs
        // 1.5s), customers starts at +0.5s (runs 0.8s). Under the old
        // lossy reconstruction both would share the same finished_at
        // and have started_at rebuilt from the wrong end.
        let orders_start = run_started;
        let customers_start = run_started + chrono::Duration::milliseconds(500);
        out.materializations
            .push(mat(&["s", "orders"], 1_500, Some("abc123"), orders_start));
        out.materializations
            .push(mat(&["s", "customers"], 800, None, customers_start));

        let run_finished = run_started + chrono::Duration::seconds(5);
        let record = out.to_run_record(
            "run-test-1",
            run_started,
            run_finished,
            "cfghash".to_string(),
            RunTrigger::Manual,
            RunStatus::Success,
            RunRecordAudit::test_sentinels(),
        );

        assert_eq!(record.run_id, "run-test-1");
        assert_eq!(record.config_hash, "cfghash");
        assert_eq!(record.models_executed.len(), 2);

        let orders = &record.models_executed[0];
        assert_eq!(orders.model_name, "orders");
        assert_eq!(orders.status, "success");
        assert_eq!(orders.duration_ms, 1_500);
        assert_eq!(orders.rows_affected, Some(42));
        assert_eq!(orders.sql_hash, "abc123");
        // Each model's started_at mirrors the MaterializationOutput's;
        // finished_at is derived as started_at + duration (preserves
        // parallel overlap rather than collapsing to run.finished_at).
        assert_eq!(orders.started_at, orders_start);
        assert_eq!(
            orders.finished_at,
            orders_start + chrono::Duration::milliseconds(1_500)
        );

        let customers = &record.models_executed[1];
        assert_eq!(customers.model_name, "customers");
        assert_eq!(customers.sql_hash, "", "sql_hash none → empty string");
        assert_eq!(customers.started_at, customers_start);
        assert_eq!(
            customers.finished_at,
            customers_start + chrono::Duration::milliseconds(800)
        );
    }

    fn record_of(out: &RunOutput) -> rocky_core::state::RunRecord {
        let start = fixed_start();
        out.to_run_record(
            "run-tests",
            start,
            start + chrono::Duration::seconds(5),
            "cfghash".to_string(),
            RunTrigger::Manual,
            RunStatus::Failure,
            RunRecordAudit::test_sentinels(),
        )
    }

    fn model_mat(model: &str, table: &str) -> MaterializationOutput {
        let mut m = mat(&["s", table], 10, None, fixed_start());
        m.output_target = Some(rocky_core::state::RecordedTarget {
            model: model.to_string(),
            catalog: "c".to_string(),
            schema: "s".to_string(),
            table: table.to_string(),
        });
        m
    }

    fn model_error(out: &mut RunOutput, model: &str) {
        out.errors.push(TableErrorOutput {
            asset_key: vec!["s".to_string(), model.to_string()],
            error: "failed a test".to_string(),
            failure_kind: FailureKind::default(),
            cooldown_seconds: None,
        });
        out.error_models
            .insert(out.errors.len() - 1, model.to_string());
    }

    /// #2632: a pointer reuse is recorded as a reuse. A build carries no
    /// mark, and its record has no `reused_from_run_id` key.
    #[test]
    fn a_pointer_reuse_is_recorded_as_a_reuse() {
        let mut out = RunOutput::new(String::new(), 5_000, 1);
        out.materializations.push(model_mat("daily", "daily_t"));
        out.materializations.push(model_mat("built", "built"));
        out.reused_models
            .insert("daily".to_string(), "run-R".to_string());
        let record = record_of(&out);
        let marks: Vec<_> = record
            .models_executed
            .iter()
            .map(|e| (e.rocky_model_name(), e.reused_from_run_id.as_deref()))
            .collect();
        assert_eq!(marks, [("daily", Some("run-R")), ("built", None)]);

        let build = serde_json::to_value(&record.models_executed[1]).unwrap();
        assert!(build.get("reused_from_run_id").is_none(), "{build}");
        let back: rocky_core::state::ModelExecution = serde_json::from_value(build).unwrap();
        assert!(back.reused_from_run_id.is_none());
    }

    /// An enforce failure with no materialization (a time-interval model that
    /// wrote no partition) keeps its `errors` entry: one failed execution.
    #[test]
    fn a_test_failure_with_no_materialization_is_one_failed_execution() {
        let mut out = RunOutput::new(String::new(), 5_000, 1);
        out.test_failed_models
            .insert("daily".to_string(), "failed a test".to_string());
        model_error(&mut out, "daily");
        let record = record_of(&out);
        let daily: Vec<_> = record
            .models_executed
            .iter()
            .filter(|e| e.model_name == "daily")
            .collect();
        assert_eq!(daily.len(), 1, "{:?}", record.models_executed);
        assert_eq!(daily[0].status, "failed");
    }

    /// A failed replication copy of a table that shares a failed model's
    /// name keeps its own failed execution.
    #[test]
    fn a_failed_same_named_replication_copy_keeps_its_execution() {
        let mut out = RunOutput::new(String::new(), 5_000, 1);
        out.test_failed_models
            .insert("daily".to_string(), "failed a test".to_string());
        out.materializations.push(model_mat("daily", "daily"));
        out.errors.push(TableErrorOutput {
            asset_key: vec!["raw".to_string(), "daily".to_string()],
            error: "copy failed".to_string(),
            failure_kind: FailureKind::default(),
            cooldown_seconds: None,
        });
        out.error_models.insert(0, "daily".to_string());
        out.table_attempts.insert(
            0,
            crate::commands::resilience::FailedModelAttempts {
                duration_ms: 7,
                attempts: Vec::new(),
                failure_class: None,
            },
        );
        let record = record_of(&out);
        let failed = record
            .models_executed
            .iter()
            .filter(|e| e.model_name == "daily" && e.status == "failed")
            .count();
        assert_eq!(failed, 2, "{:?}", record.models_executed);
    }

    /// Every partition of a model that failed enforce is recorded failed,
    /// matched by model name though the table is named otherwise, and the
    /// `errors` entry is not recorded a second time. A replication table
    /// of the model's name is not touched.
    #[test]
    fn a_test_failure_fails_every_partition_by_model_name_only() {
        let mut out = RunOutput::new(String::new(), 5_000, 1);
        out.test_failed_models
            .insert("daily".to_string(), "failed a test".to_string());
        for _ in 0..3 {
            out.materializations.push(model_mat("daily", "daily_tbl"));
        }
        out.materializations
            .push(mat(&["raw", "daily"], 10, None, fixed_start()));
        model_error(&mut out, "daily");
        let record = record_of(&out);
        let statuses: Vec<(&str, &str)> = record
            .models_executed
            .iter()
            .map(|e| (e.model_name.as_str(), e.status.as_str()))
            .collect();
        assert_eq!(
            statuses,
            [
                ("daily_tbl", "failed"),
                ("daily_tbl", "failed"),
                ("daily_tbl", "failed"),
                ("daily", "success"),
            ],
            "{statuses:?}"
        );
    }

    /// The stored label is the one the run's JSON shows, for every kind.
    #[test]
    fn the_stored_failure_kind_is_the_json_label() {
        for kind in [
            FailureKind::ConnectionFailed,
            FailureKind::AuthFailed,
            FailureKind::QueryRejected,
            FailureKind::Transient,
            FailureKind::QuotaExceeded,
            FailureKind::NotFound,
            FailureKind::CompileError,
            FailureKind::Unknown,
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), kind.as_str());
        }
    }

    /// One partition fails its check and another fails in the warehouse: the
    /// warehouse error is stored too, not dropped as the check's duplicate.
    #[test]
    fn a_run_error_beside_a_failed_check_keeps_its_own_execution() {
        let mut out = RunOutput::new(String::new(), 5_000, 1);
        out.test_failed_models
            .insert("daily".to_string(), "failed a test".to_string());
        out.materializations.push(model_mat("daily", "daily"));
        model_error(&mut out, "daily");
        out.errors[0].error = "bad cast".to_string();
        out.record_unretried_failure("daily", 12);
        let causes: Vec<_> = record_of(&out)
            .models_executed
            .into_iter()
            .map(|e| e.failure.expect("a stored reason"))
            .map(|f| (f.cause, f.error))
            .collect();
        assert_eq!(
            causes,
            [
                ("test".to_string(), "failed a test".to_string()),
                ("error".to_string(), "bad cast".to_string()),
            ]
        );
    }

    /// The content-addressed consumer baseline (`consumed_column_baseline`)
    /// must land on the persisted `ModelExecution.upstream_freshness` — the
    /// 🔴 The load-bearing identity invariant for classified retry, at the
    /// state-write boundary: an execution that carries an attempt trail
    /// produces byte-identical *identity* to one that doesn't — attempt history
    /// rides on `ModelExecution.attempts` alongside the identity fields, never
    /// inside them.
    #[test]
    fn to_run_record_keeps_attempt_trail_out_of_identity() {
        use rocky_core::state::AttemptRecord;

        let started = fixed_start();
        let identity = RecipeIdentityInternal {
            recipe_hash: "recipe-abc".to_string(),
            env_hash: "env-def".to_string(),
            hash_scheme: "v1".to_string(),
        };
        let out_cols = Some(vec![rocky_core::state::ColumnHash {
            column: "amount".to_string(),
            hash: "out-hash".to_string(),
        }]);

        // Two materializations identical in every identity-bearing field; one
        // recovered after a transient retry (so it carries a trail), the other
        // a clean first try (empty trail).
        let build_mat = |attempts: Vec<AttemptRecord>| {
            let mut m = mat(&["s", "orders"], 1_000, Some("sql-xyz"), started);
            m.recipe_identity = Some(identity.clone());
            m.output_column_hashes = out_cols.clone();
            m.attempts = attempts;
            m
        };
        let clean = build_mat(Vec::new());
        let retried = build_mat(vec![
            AttemptRecord {
                attempt: 1,
                outcome: "failed".to_string(),
                failure_class: Some("transient".to_string()),
                transient_kind: Some("server_busy".to_string()),
                error: Some("lock".to_string()),
                backoff_ms: Some(0),
                duration_ms: 3,
            },
            AttemptRecord {
                attempt: 2,
                outcome: "success".to_string(),
                failure_class: None,
                transient_kind: None,
                error: None,
                backoff_ms: None,
                duration_ms: 5,
            },
        ]);

        let to_exec = |m: MaterializationOutput| {
            let mut out = RunOutput::new(String::new(), 1_000, 1);
            out.tables_copied = 1;
            out.materializations.push(m);
            out.to_run_record(
                "run-id",
                started,
                started + chrono::Duration::seconds(1),
                "cfg".to_string(),
                RunTrigger::Manual,
                RunStatus::Success,
                RunRecordAudit::test_sentinels(),
            )
            .models_executed
            .remove(0)
        };
        let clean_exec = to_exec(clean);
        let retried_exec = to_exec(retried);

        // Identity fields byte-identical across the two.
        assert_eq!(clean_exec.recipe_hash, retried_exec.recipe_hash);
        assert_eq!(clean_exec.input_hash, retried_exec.input_hash);
        assert_eq!(clean_exec.env_hash, retried_exec.env_hash);
        assert_eq!(clean_exec.hash_scheme, retried_exec.hash_scheme);
        assert_eq!(clean_exec.sql_hash, retried_exec.sql_hash);
        assert_eq!(
            clean_exec.output_column_hashes,
            retried_exec.output_column_hashes
        );
        // Only the attempt trail differs — and it is faithfully carried through.
        assert!(clean_exec.attempts.is_empty());
        assert_eq!(retried_exec.attempts.len(), 2);
        assert_eq!(
            retried_exec.attempts[0].failure_class.as_deref(),
            Some("transient")
        );
    }

    /// consumer-side per-column baseline (schema v13). A content-addressed
    /// model has no `skip_internal`, so the `or_else` route in `to_run_record`
    /// is what carries it. Proves the baseline is durable end-to-end.
    #[test]
    fn to_run_record_lands_consumer_baseline_on_upstream_freshness() {
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        out.tables_copied = 1;
        let started = fixed_start();
        let mut m = mat(&["cat", "sch", "d"], 100, Some("sqlh"), started);
        // Content-addressed model: no skip_internal, only the consumer baseline.
        assert!(m.skip_internal.is_none());
        m.consumed_column_baseline = Some(vec![rocky_core::state::UpstreamSig {
            upstream_key: "cat.sch.u".to_string(),
            max_ts: None,
            row_count: None,
            change_marker: None,
            consumed_column_hashes: Some(vec![rocky_core::state::ColumnHash {
                column: "id".to_string(),
                hash: "h_id".to_string(),
            }]),
        }]);
        out.materializations.push(m);

        let record = out.to_run_record(
            "run-baseline-1",
            started,
            started + chrono::Duration::seconds(1),
            "cfg".to_string(),
            RunTrigger::Manual,
            RunStatus::Success,
            RunRecordAudit::test_sentinels(),
        );

        let d = &record.models_executed[0];
        let sigs = d
            .upstream_freshness
            .as_ref()
            .expect("consumer baseline routed onto upstream_freshness");
        assert_eq!(sigs.len(), 1);
        assert_eq!(sigs[0].upstream_key, "cat.sch.u");
        assert_eq!(
            sigs[0].consumed_column_hashes,
            Some(vec![rocky_core::state::ColumnHash {
                column: "id".to_string(),
                hash: "h_id".to_string(),
            }])
        );
    }

    #[test]
    fn to_run_record_maps_errors_to_failed_entries() {
        let mut out = RunOutput::new(String::new(), 2_000, 1);
        out.tables_copied = 1;
        out.tables_failed = 1;
        let run_started = fixed_start();
        out.materializations
            .push(mat(&["s", "orders"], 1_000, Some("ok"), run_started));
        out.errors.push(TableErrorOutput {
            asset_key: vec!["s".to_string(), "broken".to_string()],
            error: "connection refused".to_string(),
            failure_kind: FailureKind::Unknown,
            cooldown_seconds: None,
        });

        let started = fixed_start();
        let finished = started + chrono::Duration::seconds(2);
        let record = out.to_run_record(
            "run-test-2",
            started,
            finished,
            String::new(),
            RunTrigger::Manual,
            out.derive_run_status(),
            RunRecordAudit::test_sentinels(),
        );

        assert_eq!(record.models_executed.len(), 2);
        let failed = record
            .models_executed
            .iter()
            .find(|m| m.status == "failed")
            .expect("failed entry present");
        assert_eq!(failed.model_name, "broken");
        assert_eq!(failed.duration_ms, 0);
        assert!(matches!(record.status, RunStatus::PartialFailure));
    }

    /// #2470: a failed model's execution keeps the retry loop's measured
    /// duration and attempts; an error with no measurement stays at zero.
    #[test]
    fn to_run_record_keeps_failed_models_duration_and_attempts() {
        let mut out = RunOutput::new(String::new(), 2_000, 1);
        out.tables_failed = 2;
        // "unmeasured" has no model attribution, and shares a bare name with
        // nothing; "table" is a replication-style entry that must not take
        // the measurement even though a model named "table" failed too.
        for (name, model) in [
            ("broken", Some("broken")),
            ("unmeasured", None),
            ("table", None),
        ] {
            let entry = TableErrorOutput {
                asset_key: vec![name.to_string()],
                error: "boom".to_string(),
                failure_kind: FailureKind::Unknown,
                cooldown_seconds: None,
            };
            match model {
                Some(m) => out.push_model_error(entry, m),
                None => out.errors.push(entry),
            }
        }
        let attempt = |n: u32, ms: u64| rocky_core::state::AttemptRecord {
            attempt: n,
            outcome: "failed".to_string(),
            failure_class: Some("transient".to_string()),
            transient_kind: None,
            error: Some("boom".to_string()),
            backoff_ms: None,
            duration_ms: ms,
        };
        out.failed_attempts.insert(
            "table".to_string(),
            crate::commands::resilience::FailedModelAttempts {
                duration_ms: 99,
                attempts: Vec::new(),
                failure_class: None,
            },
        );
        out.failed_attempts.insert(
            "broken".to_string(),
            crate::commands::resilience::FailedModelAttempts {
                duration_ms: 40,
                attempts: vec![attempt(1, 30), attempt(2, 40)],
                failure_class: Some("transient"),
            },
        );

        let started = fixed_start();
        let record = out.to_run_record(
            "run-test-2470",
            started,
            started + chrono::Duration::seconds(2),
            String::new(),
            RunTrigger::Manual,
            out.derive_run_status(),
            RunRecordAudit::test_sentinels(),
        );
        let find = |n: &str| {
            record
                .models_executed
                .iter()
                .find(|m| m.model_name == n)
                .unwrap()
        };
        let broken = find("broken");
        assert_eq!(broken.status, "failed");
        assert_eq!(broken.duration_ms, 40);
        assert_eq!(broken.attempts.len(), 2);
        let reason = broken.failure.as_ref().expect("a stored reason");
        assert_eq!(reason.cause, "error");
        assert_eq!(reason.failure_class.as_deref(), Some("transient"));
        let unmeasured = find("unmeasured");
        assert_eq!(unmeasured.duration_ms, 0);
        assert!(unmeasured.attempts.is_empty());
        let reason = unmeasured.failure.as_ref().expect("a stored reason");
        assert_eq!(reason.failure_class, None);
        assert_eq!(find("table").duration_ms, 0, "matched by entry, not name");
    }

    #[test]
    fn to_run_record_carries_tenant_onto_model_execution() {
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        out.tables_copied = 1;
        let run_started = fixed_start();
        let mut m = mat(
            &["shopify", "acme", "orders"],
            1_000,
            Some("h"),
            run_started,
        );
        m.tenant = Some("acme".to_string());
        out.materializations.push(m);

        let started = fixed_start();
        let finished = started + chrono::Duration::seconds(1);
        let record = out.to_run_record(
            "run-tenant",
            started,
            finished,
            String::new(),
            RunTrigger::Manual,
            out.derive_run_status(),
            RunRecordAudit::test_sentinels(),
        );

        assert_eq!(record.models_executed.len(), 1);
        assert_eq!(
            record.models_executed[0].tenant.as_deref(),
            Some("acme"),
            "tenant on the materialization must flow onto the persisted ModelExecution"
        );
    }

    /// The upstream reads ride from the materialization onto the persisted
    /// execution, and a materialization without them has no `upstream_reads`
    /// key in its JSON.
    #[test]
    fn to_run_record_carries_upstream_reads_and_the_key_is_omitted_when_none() {
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        out.tables_copied = 2;
        let started = fixed_start();
        let mut measured = mat(&["orders"], 1_000, Some("h"), started);
        measured.upstream_reads = Some(rocky_core::state::UpstreamReads {
            reads: vec![rocky_core::state::UpstreamRead {
                table: "memory.raw.events".into(),
                rows_scanned: 5000,
                projected_columns: vec!["id".into()],
                est_bytes: Some(40_000),
            }],
            unattributed_scans: 0,
        });
        out.materializations.push(measured);
        out.materializations
            .push(mat(&["customers"], 1_000, Some("h"), started));

        let json = serde_json::to_value(&out.materializations).unwrap();
        assert_eq!(json[0]["upstream_reads"]["reads"][0]["rows_scanned"], 5000);
        assert!(json[1].get("upstream_reads").is_none());

        let record = out.to_run_record(
            "run-reads",
            started,
            started + chrono::Duration::seconds(1),
            String::new(),
            RunTrigger::Manual,
            out.derive_run_status(),
            RunRecordAudit::test_sentinels(),
        );
        assert_eq!(
            record.models_executed[0]
                .upstream_reads
                .as_ref()
                .unwrap()
                .reads[0]
                .table,
            "memory.raw.events"
        );
        assert_eq!(record.models_executed[1].upstream_reads, None);
    }

    #[test]
    fn to_run_record_carries_output_column_hashes_onto_model_execution() {
        let mut out = RunOutput::new(String::new(), 1_000, 1);
        out.tables_copied = 1;
        let run_started = fixed_start();
        let mut m = mat(&["orders"], 1_000, Some("h"), run_started);
        // A content-addressed build stamps its producer-side per-column hashes
        // onto the carrier; `to_run_record` must copy them onto the persisted
        // `ModelExecution.output_column_hashes`.
        m.output_column_hashes = Some(vec![
            rocky_core::state::ColumnHash {
                column: "id".to_string(),
                hash: "hash-id".to_string(),
            },
            rocky_core::state::ColumnHash {
                column: "amount".to_string(),
                hash: "hash-amount".to_string(),
            },
        ]);
        out.materializations.push(m);

        let started = fixed_start();
        let finished = started + chrono::Duration::seconds(1);
        let record = out.to_run_record(
            "run-colhash",
            started,
            finished,
            String::new(),
            RunTrigger::Manual,
            out.derive_run_status(),
            RunRecordAudit::test_sentinels(),
        );

        assert_eq!(record.models_executed.len(), 1);
        let hashes = record.models_executed[0]
            .output_column_hashes
            .as_ref()
            .expect("output_column_hashes must flow onto the persisted ModelExecution");
        assert_eq!(hashes.len(), 2);
        assert_eq!(hashes[0].column, "id");
        assert_eq!(hashes[0].hash, "hash-id");
        assert_eq!(hashes[1].column, "amount");
        assert_eq!(hashes[1].hash, "hash-amount");
    }

    #[test]
    fn derive_run_status_clean_success() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.tables_copied = 3;
        assert!(matches!(out.derive_run_status(), RunStatus::Success));
    }

    #[test]
    fn derive_run_status_interrupted_with_progress_is_partial() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.tables_copied = 2;
        out.interrupted = true;
        assert!(matches!(out.derive_run_status(), RunStatus::PartialFailure));
    }

    #[test]
    fn derive_run_status_interrupted_no_progress_is_failure() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.interrupted = true;
        assert!(matches!(out.derive_run_status(), RunStatus::Failure));
    }

    #[test]
    fn derive_run_status_failed_tables_no_progress_is_failure() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.tables_failed = 2;
        assert!(matches!(out.derive_run_status(), RunStatus::Failure));
    }

    #[test]
    fn derive_run_status_materialized_model_with_failure_is_partial() {
        // The transformation path records progress in `materializations`
        // (not `tables_copied`). A run that built one model and failed
        // another (e.g. a compile error) must be a PartialFailure, not a
        // total Failure.
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.materializations
            .push(mat(&["", "marts", "good"], 10, Some("h"), fixed_start()));
        out.tables_failed = 1;
        assert!(matches!(out.derive_run_status(), RunStatus::PartialFailure));
    }

    /// A failing check bag for one table, as the replication runner
    /// assembles it.
    fn checks_for(table: &str, checks: Vec<rocky_core::checks::CheckResult>) -> TableCheckOutput {
        TableCheckOutput {
            asset_key: vec!["wh".to_string(), "staging".to_string(), table.to_string()],
            checks,
        }
    }

    /// #1598: a replication run that copied every table and then failed an
    /// error-severity check under `fail_on_error` is a `PartialFailure`, not a
    /// `Success`. Before the gate existed `derive_run_status` read only
    /// `tables_copied` / `tables_failed` / `interrupted`, so this run
    /// persisted `Success`, told idempotency it succeeded, and exited 0.
    #[test]
    fn derive_run_status_check_gate_on_a_fully_copied_run_is_partial() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.tables_copied = 2;
        out.check_results.push(checks_for(
            "orders",
            vec![rocky_core::checks::check_row_count(10, 7)],
        ));
        out.check_gate_failed = true;
        assert!(matches!(out.derive_run_status(), RunStatus::PartialFailure));
        assert_eq!(
            out.tables_failed, 0,
            "the gate must not inflate the documented table/model count"
        );
    }

    /// The honest-failure half of #1598: the gate is the only thing that
    /// changes a status. A failed check with the gate off — `severity =
    /// "warning"`, or `fail_on_error = false` — leaves a healthy run
    /// `Success`, exactly as before.
    #[test]
    fn derive_run_status_ignores_failed_checks_without_the_gate() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.tables_copied = 2;
        out.check_results.push(checks_for(
            "orders",
            vec![rocky_core::checks::check_row_count(10, 7)],
        ));
        assert!(!out.check_gate_failed);
        assert!(matches!(out.derive_run_status(), RunStatus::Success));
    }

    /// Severity grades a MEASUREMENT, so it only ever reaches the buckets from
    /// a check that ran (#1741). A `not_evaluated` failure is always an error;
    /// only a measured violation can land in the warning bucket.
    ///
    /// This replaces `..._buckets_not_evaluated_by_its_own_severity`, whose
    /// name asserted the behaviour #1741 removes: a declared-advisory check
    /// used to stay advisory when it failed to run, so a broken query cleared
    /// the gate on a run that had measured nothing.
    #[test]
    fn check_failures_by_severity_buckets_every_unevaluated_check_as_an_error() {
        use rocky_core::tests::TestSeverity;
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.check_results.push(checks_for(
            "orders",
            vec![
                // Neither ran. Both gate, whatever the config declared.
                rocky_core::checks::row_count_not_evaluated("the source query failed"),
                rocky_core::checks::assertion_not_evaluated(
                    "not_null:name",
                    "not_null",
                    Some("name".to_string()),
                    "the assertion query failed",
                ),
                // Ran, violated, declared advisory: the one warning.
                rocky_core::checks::check_assertion(
                    "not_null:email",
                    "not_null",
                    Some("email".to_string()),
                    3,
                    false,
                    TestSeverity::Warning,
                ),
                rocky_core::checks::check_row_count(10, 10),
            ],
        ));
        assert_eq!(out.check_failures_by_severity(), (2, 1));
    }

    /// The same rule, asserted where the site guards cannot mask it (#1871).
    ///
    /// The test above builds its unevaluated checks from the constructors, so
    /// it passes whether the gate reads `not_evaluated` or only the `Error`
    /// those constructors chose. It proves the CONSTRUCTORS are right, not the
    /// gate. This one hand-builds the state no constructor can produce —
    /// `not_evaluated` set AND `Warning` — which is exactly what #1871
    /// produced by overwriting severity after construction.
    ///
    /// So this test is what fails when the gate's `not_evaluated` arm is
    /// removed. Delete that arm and the count below is `(0, 1)`: the
    /// run reports one warning, the gate reads zero errors, and a replication
    /// run that measured nothing exits 0 with `status: "Success"`.
    #[test]
    fn the_gate_buckets_an_unevaluated_failure_as_an_error_whatever_its_severity() {
        use rocky_core::tests::TestSeverity;

        // The #1871 shape, built the way #1871 built it.
        let mut downgraded =
            rocky_core::checks::row_count_not_evaluated("the row count query failed");
        downgraded.severity = TestSeverity::Warning;
        assert!(
            downgraded.not_evaluated.is_some() && !downgraded.passed,
            "the fixture must carry the unevaluated shape: {downgraded:?}"
        );

        let mut out = RunOutput::new(String::new(), 0, 1);
        out.check_results
            .push(checks_for("orders", vec![downgraded]));

        assert_eq!(
            out.check_failures_by_severity(),
            (1, 0),
            "a check that did not run gates however its severity was written"
        );
    }

    /// The whole point of the gate being a separate field: the persisted
    /// record agrees with the JSON, and it records NO failed model. The resume
    /// gate reads exactly that ("no model failed" + a complete checkpoint) to
    /// refuse a resume that would copy nothing.
    #[test]
    fn a_check_gated_run_records_partial_failure_and_no_failed_model() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        out.tables_copied = 1;
        out.check_results.push(checks_for(
            "orders",
            vec![rocky_core::checks::check_row_count(10, 7)],
        ));
        out.check_gate_failed = true;

        let started = fixed_start();
        let record = out.to_run_record(
            "run-checkgate",
            started,
            started + chrono::Duration::seconds(1),
            String::new(),
            RunTrigger::Manual,
            out.derive_run_status(),
            RunRecordAudit::test_sentinels(),
        );

        assert!(matches!(record.status, RunStatus::PartialFailure));
        assert!(
            !record
                .models_executed
                .iter()
                .any(|m| m.status.as_str() == "failed"),
            "a failed check is not a failed model"
        );
        assert_eq!(record.check_outcomes.len(), 1);
        assert!(!record.check_outcomes[0].passed);
    }

    /// The wire this fix exists to close (#1715). The REAL producer
    /// (`to_run_record`) feeds the REAL consumer
    /// (`unverified_required_checks`, which is what both `verify_after` gates
    /// call), so a hand-built outcome cannot hide the drop.
    ///
    /// Before v27 the map at the construction site kept `{ name, passed }` and
    /// discarded `not_evaluated`, so a passing-but-unmeasured overlap check
    /// reached the gate indistinguishable from a real reading and confirmed a
    /// rule requiring it.
    ///
    /// Deleting `not_evaluated: c.not_evaluated.clone()` from `to_run_record`
    /// fails this test. Deleting the gate's `NotEvaluated` arm fails it too.
    #[test]
    fn an_unmeasured_passing_check_reaches_the_gate_as_unverifiable() {
        use rocky_core::tests::TestSeverity;

        let mut out = RunOutput::new(String::new(), 0, 1);
        out.tables_copied = 1;
        out.check_results.push(checks_for(
            "orders",
            vec![
                // The reachable shape: passes, measures nothing (#1706).
                rocky_core::checks::cross_source_overlap_not_applicable(
                    "cross_source_overlap:duckdb.orders",
                    vec!["duckdb.orders".to_string()],
                    "only one contributing table carries the configured key",
                    TestSeverity::Error,
                ),
                // A genuine reading, to prove the refusal is not blanket.
                rocky_core::checks::check_row_count(10, 10),
            ],
        ));

        let started = fixed_start();
        let record = out.to_run_record(
            "run-1715",
            started,
            started + chrono::Duration::seconds(1),
            String::new(),
            RunTrigger::Manual,
            out.derive_run_status(),
            RunRecordAudit::test_sentinels(),
        );

        // The reason survives the persist. `passed` alone still says "true".
        let overlap = record
            .check_outcomes
            .iter()
            .find(|c| c.name == "cross_source_overlap:duckdb.orders")
            .expect("the overlap outcome is persisted");
        assert!(overlap.passed, "the shape under test is a PASSING outcome");
        assert_eq!(
            overlap.not_evaluated.as_deref(),
            Some("only one contributing table carries the configured key"),
            "the reason must survive to_run_record — dropping it here is the bug"
        );

        // The gate refuses it, and names why.
        let refused = rocky_core::state::unverified_required_checks(
            &record.check_outcomes,
            &["cross_source_overlap:duckdb.orders".to_string()],
        );
        assert_eq!(refused.len(), 1, "an unmeasured pass is not a confirmation");
        assert!(
            refused[0].contains("not evaluated")
                && refused[0].contains("only one contributing table"),
            "the refusal names the recorded reason, got {:?}",
            refused[0]
        );

        // A measured pass is still confirmed — the gate did not become blanket.
        assert!(
            rocky_core::state::unverified_required_checks(
                &record.check_outcomes,
                &["row_count".to_string()],
            )
            .is_empty(),
            "a check that measured something and passed still confirms"
        );
    }

    /// The new field is omitted from the wire when the gate did not trip, so
    /// every run that does not trip it emits the same JSON as before.
    #[test]
    fn check_gate_failed_is_omitted_from_json_unless_it_tripped() {
        let mut out = RunOutput::new(String::new(), 0, 1);
        let clean = serde_json::to_value(&out).unwrap();
        assert!(clean.get("check_gate_failed").is_none());

        out.check_gate_failed = true;
        let tripped = serde_json::to_value(&out).unwrap();
        assert_eq!(tripped["check_gate_failed"], serde_json::json!(true));
    }

    #[test]
    fn compile_error_failure_kind_serializes_kebab_case() {
        // The codegen-driven wire contract: `FailureKind::CompileError`
        // must serialize as the kebab-case literal Dagster/VS Code branch on.
        let json = serde_json::to_string(&FailureKind::CompileError).unwrap();
        assert_eq!(json, "\"compile-error\"");
    }

    #[test]
    fn config_fingerprint_stable_for_same_bytes() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), b"[adapter]\ntype = \"duckdb\"\n").unwrap();
        let h1 = config_fingerprint(tmp.path());
        let h2 = config_fingerprint(tmp.path());
        assert_eq!(h1, h2);
        assert_eq!(h1.len(), 16, "16 hex chars");
        assert_ne!(h1, "unknown");
    }

    #[test]
    fn config_fingerprint_differs_when_bytes_differ() {
        let tmp1 = tempfile::NamedTempFile::new().unwrap();
        let tmp2 = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp1.path(), b"one").unwrap();
        std::fs::write(tmp2.path(), b"two").unwrap();
        assert_ne!(
            config_fingerprint(tmp1.path()),
            config_fingerprint(tmp2.path())
        );
    }

    #[test]
    fn config_fingerprint_missing_file_returns_unknown() {
        assert_eq!(
            config_fingerprint(std::path::Path::new("/does/not/exist.toml")),
            "unknown"
        );
    }
}

#[cfg(test)]
mod sql_fingerprint_tests {
    use super::sql_fingerprint;
    use std::hash::{DefaultHasher, Hash, Hasher};

    /// Reference implementation: the pre-§P4.3 `statements.join(";\n").hash(…)`
    /// path. Used to prove the streaming version produces bit-identical output
    /// (critical — `sql_hash` values are persisted in state and compared
    /// across runs, so any drift would invalidate history).
    fn reference_fingerprint(statements: &[String]) -> String {
        let joined = statements.join(";\n");
        let mut hasher = DefaultHasher::new();
        joined.hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    }

    #[test]
    fn fingerprint_matches_join_then_hash_for_empty_input() {
        let stmts: Vec<String> = vec![];
        assert_eq!(sql_fingerprint(&stmts), reference_fingerprint(&stmts));
    }

    #[test]
    fn fingerprint_matches_join_then_hash_for_single_stmt() {
        let stmts = vec!["SELECT 1".to_string()];
        assert_eq!(sql_fingerprint(&stmts), reference_fingerprint(&stmts));
    }

    #[test]
    fn fingerprint_matches_join_then_hash_for_multiple_stmts() {
        let stmts = vec![
            "CREATE TABLE t(x INT)".to_string(),
            "INSERT INTO t VALUES(1)".to_string(),
            "UPDATE t SET x = 2 WHERE x = 1".to_string(),
            "DELETE FROM t".to_string(),
        ];
        assert_eq!(sql_fingerprint(&stmts), reference_fingerprint(&stmts));
    }

    #[test]
    fn fingerprint_matches_for_empty_strings_in_slice() {
        let stmts = vec!["".to_string(), "SELECT 1".to_string(), "".to_string()];
        assert_eq!(sql_fingerprint(&stmts), reference_fingerprint(&stmts));
    }

    #[test]
    fn fingerprint_order_sensitive() {
        let a = vec!["SELECT 1".to_string(), "SELECT 2".to_string()];
        let b = vec!["SELECT 2".to_string(), "SELECT 1".to_string()];
        assert_ne!(sql_fingerprint(&a), sql_fingerprint(&b));
    }

    #[test]
    fn fingerprint_preserves_output_width() {
        let stmts = vec!["SELECT 1".to_string()];
        assert_eq!(sql_fingerprint(&stmts).len(), 16);
    }
}

/// JSON output for `rocky branch create` and `rocky branch show`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BranchOutput {
    pub version: String,
    pub command: String,
    pub branch: BranchEntry,
}

/// JSON output for `rocky branch list`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BranchListOutput {
    pub version: String,
    pub command: String,
    pub branches: Vec<BranchEntry>,
    pub total: usize,
}

/// A single branch record in JSON output.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BranchEntry {
    pub name: String,
    pub schema_prefix: String,
    pub created_by: String,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// JSON output for `rocky branch delete`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BranchDeleteOutput {
    pub version: String,
    pub command: String,
    pub name: String,
    /// Whether a record was actually removed (false if the branch didn't exist).
    pub removed: bool,
}

// ---------------------------------------------------------------------------
// Branch approval / promote — types
// ---------------------------------------------------------------------------

/// Identity of an approver, captured at sign time.
///
/// Email is sourced from `git config user.email`; name from
/// `git config user.name`. Hostname is best-effort from the `hostname` crate
/// and surfaced as an audit aid only — it is not part of the trust boundary.
/// Set `ROCKY_SCRUB_HOST` in the environment to replace the hostname with
/// `"redacted"` when recording public demos.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ApproverIdentity {
    pub email: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub host: String,
    pub source: ApproverSource,
}

/// Where the approval signature was produced.
///
/// `Local` is a CLI or MCP sign-off on this machine. `HttpApi` is a sign-off
/// made through `POST /api/v1/jobs/approve`: the child `rocky review
/// --approve` runs with `ROCKY_SESSION_SOURCE=http_api`. It names the channel,
/// not the person. The identity beside it is the server's git identity, and
/// nothing proves a browser made the call. `CiOidc` and `Pat` are reserved
/// for future CI / OIDC paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApproverSource {
    Local,
    CiOidc,
    Pat,
    HttpApi,
}

/// Algorithm tag for an [`ApprovalSignature`].
///
/// The discriminator is on disk from day one so future "real" cryptographic
/// signing variants slot in without migrating existing artifacts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SignatureAlgorithm {
    /// blake3 over a canonical-JSON encoding of the artifact payload, with
    /// the approver's git identity bound into the hashed bytes. Detects
    /// tamper-after-write but is not asymmetric crypto — see the
    /// approval-flow docs for the security model.
    Blake3CanonicalJson,
}

/// Signature attached to an [`ApprovalArtifact`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ApprovalSignature {
    pub algorithm: SignatureAlgorithm,
    /// Hex-encoded digest. For `Blake3CanonicalJson`, this is the 32-byte
    /// blake3 hash printed as 64 lowercase hex characters.
    pub digest: String,
}

/// On-disk approval record for a single approver against a single branch.
///
/// One file per approver under `./.rocky/approvals/<branch>/<approval_id>.json`.
/// `branch_state_hash` binds the approval to the branch's content-addressed
/// state at sign time; if the branch's hash changes (config bytes change),
/// every existing artifact for that branch becomes stale and `branch promote`
/// will refuse to honour it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ApprovalArtifact {
    /// Sortable monotonic identifier — timestamp prefix + random tail.
    pub approval_id: String,
    pub branch: String,
    pub branch_state_hash: String,
    pub approver: ApproverIdentity,
    pub signed_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub signature: ApprovalSignature,
}

/// JSON output for `rocky branch approve`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ApproveOutput {
    pub version: String,
    pub command: String,
    pub artifact: ApprovalArtifact,
    /// Where the artifact landed on disk.
    pub artifact_path: String,
}

/// Categorical kind of an [`AuditEvent`] emitted by `branch promote`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditEventKind {
    PromoteStarted,
    PromoteCompleted,
    PromoteFailed,
    /// Emitted when the approval gate was bypassed via `--skip-approval` or
    /// the `ROCKY_BRANCH_APPROVAL_SKIP` env-var override. The skip reason is
    /// recorded so a future audit can tell flag-skip apart from env-skip.
    ApprovalSkipped,
    /// Emitted when the semantic breaking-change gate blocked the promote.
    /// The findings list is carried on the parent [`AuditEvent`] so reviewers
    /// see exactly which structural changes triggered the block.
    BreakingChangesBlocked,
    /// Emitted when the semantic breaking-change gate detected one or more
    /// `Breaking`-severity findings but the operator overrode the block via
    /// `--allow-breaking`. Records the findings so the override leaves an
    /// audit trail equivalent to `ApprovalSkipped`.
    BreakingChangesAllowed,
    /// Emitted when the semantic breaking-change gate could not run — for
    /// example because the base ref failed to compile under the current
    /// Rocky version. Fail-open: the gate is skipped and the promote
    /// proceeds, but the reason is recorded so the bypass is auditable.
    BreakingChangesGateSkipped,
    /// Emitted when the promote was refused (#2609). Either a model's newest
    /// test evidence holds an error-severity `[[tests]]` failure, or the
    /// evidence is missing: the branch has no run, its newest run failed, a
    /// model that declares error-severity tests was last built with no
    /// recorded test result, or the models could not be loaded to tell.
    /// `reason` names each cause.
    FailingTestsBlocked,
    /// Emitted when the operator overrode a refusal with
    /// `--allow-failing-tests`. The refusal was a failing error-severity test
    /// or missing test evidence. `reason` names which.
    FailingTestsAllowed,
    /// Emitted when the promote has no passing test evidence to rely on: the
    /// branch has no run, its newest run failed, a model that declares
    /// error-severity tests was last built with no recorded test result, or
    /// the models could not be loaded to tell. Each such gap refuses the
    /// promote, and this event records it when `--allow-failing-tests`
    /// overrode the refusal. It is also recorded, with no flag, for what
    /// Rocky could not check here, which only warns: no branch run in the
    /// local state store under a remote `[state]` backend, or a pipeline
    /// whose models directory does not exist. `reason` says which.
    TestEvidenceMissing,
    /// Emitted by `rocky plan promote` when the plan has been successfully
    /// written to `.rocky/plans/<plan_id>.json`. Carries the plan_id so an
    /// audit consumer can correlate plan creation to a subsequent
    /// `rocky apply` event without scanning the filesystem.
    PromotePlanCreated,
}

/// Single audit-trail event emitted during `branch promote`.
///
/// Routed to stdout JSON only in v1; persistent audit storage is a follow-up.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AuditEvent {
    pub kind: AuditEventKind,
    pub at: DateTime<Utc>,
    pub actor: ApproverIdentity,
    pub branch: String,
    pub branch_state_hash: String,
    /// Free-form context. Populated for `ApprovalSkipped` to record the
    /// origin of the skip, and for `BreakingChangesGateSkipped` to record
    /// why the gate could not run (e.g. "base ref did not compile"). Empty
    /// for routine state events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Breaking-change findings carried by `BreakingChangesBlocked` and
    /// `BreakingChangesAllowed` events. Always absent for other kinds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub breaking_changes: Option<Vec<rocky_core::breaking_change::BreakingFinding>>,
}

/// One per-target promote step in [`BranchPromoteOutput::targets`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PromoteTarget {
    /// Fully-qualified production target (catalog.schema.table).
    pub target: String,
    /// Fully-qualified branch source the promote read from
    /// (catalog.branch_schema.table).
    pub source: String,
    /// SQL statement dispatched to the adapter for this target.
    pub statement: String,
    /// Whether the per-target SQL succeeded. Failures abort the run; on a
    /// failure this is `false` for the failing target and absent for any
    /// targets that never started.
    pub succeeded: bool,
    /// Adapter / SQL error text when `succeeded` is `false`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// JSON output for `rocky branch promote`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BranchPromoteOutput {
    pub version: String,
    pub command: String,
    pub branch: String,
    pub branch_state_hash: String,
    /// Approval artifacts that satisfied the gate at promote time. Empty when
    /// the gate was disabled (`required = false`) or skipped.
    pub approvals_used: Vec<ApprovalArtifact>,
    /// Approval artifacts loaded from disk that failed verification, with
    /// the reason for rejection. Surfaced even on a successful promote so
    /// operators can spot stale artifacts to clean up.
    pub approvals_rejected: Vec<RejectedApproval>,
    /// Semantic breaking-change findings produced by the pre-promote gate.
    /// Empty when the gate ran and found no breaking changes; absent when
    /// the gate was skipped (compile failure on either side). When present
    /// and non-empty either the promote was blocked or `--allow-breaking`
    /// was set — see the audit trail for which.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub breaking_changes: Option<Vec<rocky_core::breaking_change::BreakingFinding>>,
    /// One entry per managed target the promote attempted, in dispatch order.
    pub targets: Vec<PromoteTarget>,
    /// Audit-trail events emitted during this invocation, in order. At
    /// minimum: `PromoteStarted` plus one of `PromoteCompleted` /
    /// `PromoteFailed`. `ApprovalSkipped` precedes `PromoteStarted` when
    /// the gate was bypassed.
    pub audit: Vec<AuditEvent>,
    /// True when every target's SQL succeeded.
    pub success: bool,
}

/// An approval artifact that was loaded from disk but rejected.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RejectedApproval {
    pub approval_id: String,
    /// One of: `bad_signature`, `state_hash_mismatch`, `expired`,
    /// `signer_not_allowed`, `parse_error`.
    pub reason: String,
    pub detail: String,
}

/// Production object read by a promoted view.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PromoteUpstream {
    pub catalog: String,
    pub schema: String,
    pub table: String,
}

/// Per-model promote step captured in a [`PromotePlan`].
///
/// Mirrors the shape of [`PromoteTarget`] but contains only plan-time fields
/// (`target`, `source`, structured coordinates, `strategy`, `statement`). Execution outcome (`succeeded`, `error`)
/// is added at apply time and lives on [`PromoteTarget`].
///
/// `statement` is persisted verbatim so `rocky apply` executes the **exact**
/// SQL generated at plan time — skipping re-discovery and ensuring the
/// `plan_id` digest is invalidated if the SQL would differ.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PromoteTargetPlan {
    /// Fully-qualified production target (catalog.schema.table).
    pub target: String,
    /// Fully-qualified branch source the promote will read from
    /// (catalog.branch_schema.table).
    pub source: String,
    /// Structured destination coordinates. Display names may contain dots.
    pub target_catalog: String,
    pub target_schema: String,
    pub target_table: String,
    pub source_catalog: String,
    pub source_schema: String,
    pub source_table: String,
    /// The strategy approved at plan time. Only full_refresh and view apply.
    pub strategy: String,
    /// Dialect-quoted replacement SQL, generated at plan time.
    pub statement: String,
    /// Optional dialect-required DROP issued before `statement`.
    pub pre_drop_statement: Option<String>,
    /// Production objects read by this view that this plan does not replace.
    pub production_upstreams: Vec<PromoteUpstream>,
}

/// Persisted payload for a `rocky plan promote` run plan.
///
/// Written to `.rocky/plans/<plan_id>.json` by `rocky plan promote` and read
/// back by `rocky apply <plan_id>` (dispatched as `PlanKind::Promote`).
///
/// ## What is persisted vs re-derived
///
/// - **Persisted**: branch name + refs, state hash at plan time, approval
///   artifacts used/rejected, breaking-change findings, per-target SQL
///   statements, and the plan-time audit events.
/// - **Re-derived at apply time**: nothing related to approvals or
///   breaking-change gate — those gates ran at plan time and their
///   outcomes are captured here. The warehouse adapter is resolved at apply
///   time (to call `execute_statement`), but discovery is NOT re-run.
///
/// Because discovery is not re-run, a safety check that lives *inside*
/// discovery does not execute on this path — which is how the duplicate
/// physical-target refusal was absent from `branch promote --plan <id>` and
/// `rocky apply <promote-plan>` (#1310). Such checks belong at
/// `run_promote_apply`, the seam all three entrypoints cross, and that is
/// where the duplicate-target refusal now lives. "Discovery is not re-run"
/// therefore means *this plan is the reviewed artifact*, not *nothing is
/// checked at apply*.
///
/// The general rule, from the #1325 audit across all nine `PlanKind`s: a
/// guard over the plan **payload** replays by definition; a guard over
/// **derived** state (discovery output, compiled models, live warehouse
/// shape) is only re-established where that derivation repeats at apply.
/// `Replication` re-runs discovery and so is unaffected; promote does not.
/// When adding a plan-build-time check, ask which entrypoints reach the line
/// rather than whether the check is correct.
///
/// ## Branch state drift at apply time
///
/// `branch_state_hash` reflects the branch metadata + config bytes at plan
/// time. If the branch's config or metadata changes between `rocky plan
/// promote` and `rocky apply`, the persisted hash differs from the live hash.
/// By default, `rocky apply` does **not** re-check the hash — the gates
/// already ran at plan time, and that is the point of the plan/apply split.
/// Operators who need a strict re-check can re-run `rocky plan promote` to
/// produce a fresh plan.
///
/// Warehouse table contents are not covered by `branch_state_hash` in v1 —
/// if a branch's tables are mutated between plan and apply, `rocky apply`
/// will promote whatever data is in the branch schema at apply time.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PromotePlan {
    /// Branch name being promoted.
    pub branch_name: String,
    /// The resolved pipeline the promote targets were built against
    /// (`resolve_pipeline`'s output at plan time — never ambiguous, even on a
    /// single-pipeline config where `--pipeline` was omitted). `rocky apply
    /// <plan-id>` reads this instead of re-resolving from the config, so
    /// applying a promote plan is never ambiguous on a multi-pipeline
    /// project. Absent on plans written before this field existed; apply
    /// falls back to `resolve_pipeline(None)` for those, unchanged from
    /// before this field was added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// Git ref that `base_ref` was resolved to at plan time (e.g. `"main"`).
    pub base_ref: String,
    /// Git HEAD SHA at plan time — informational for audit purposes.
    pub head_ref: String,
    /// Content-addressed hash of the branch metadata + config bytes at plan
    /// time. Stored for audit purposes; not re-validated at apply time.
    pub branch_state_hash: String,
    /// Approval artifacts that satisfied the gate at plan time.
    pub approvals_used: Vec<ApprovalArtifact>,
    /// Approval artifacts loaded from disk that failed verification at plan
    /// time.
    pub approvals_rejected: Vec<RejectedApproval>,
    /// Semantic breaking-change findings produced by the pre-promote gate at
    /// plan time. Empty when the gate ran and found no breaking changes;
    /// absent when the gate was skipped (compile failure on either side).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub breaking_changes: Option<Vec<rocky_core::breaking_change::BreakingFinding>>,
    /// Whether `--allow-breaking` was set at plan time.
    #[serde(default)]
    pub allow_breaking: bool,
    /// Whether `--allow-failing-tests` was set at plan time.
    #[serde(default)]
    pub allow_failing_tests: bool,
    /// Per-model SQL plan, in dispatch order. SQL is persisted verbatim so
    /// `rocky apply` executes the exact statements generated at plan time.
    pub targets: Vec<PromoteTargetPlan>,
    /// Plan-time audit events (approvals gate + breaking-change gate outcomes).
    /// Apply-time events (`PromoteStarted`, `PromoteCompleted`, `PromoteFailed`)
    /// are appended in `BranchPromoteOutput.audit` at apply time.
    pub plan_audit: Vec<AuditEvent>,
    /// When this plan was persisted.
    pub created_at: DateTime<Utc>,
}

/// The person an approval record names, in `rocky review --status` and the
/// product commands.
///
/// It is shown, never enforced: no policy rule and no approval gate reads it
/// (`docs/adr/ADR-IDENTITY-WRITES.md`, section 6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ApprovedBy {
    /// The approver's id. `unnamed` when the approval was recorded and nobody
    /// named the approver.
    pub id: String,
    /// Where the id came from. `serve_token` means `rocky serve` checked a
    /// named token. `flag` and `env` are what the caller said. `default` means
    /// that nobody named the approver.
    pub source: rocky_core::config::PrincipalIdSource,
    /// Whether there is proof of the id that a gate may rely on. Always
    /// `false` until signed approvals exist, for `serve_token` too: the server
    /// checked a token, but a process on its host can write the same record.
    #[serde(default)]
    pub verified: bool,
}

impl From<rocky_core::config::PrincipalRef> for ApprovedBy {
    fn from(actor: rocky_core::config::PrincipalRef) -> Self {
        Self {
            id: actor.id.to_string(),
            source: actor.source,
            // ADR-IDENTITY-WRITES, R10.
            verified: false,
        }
    }
}

/// JSON output for `rocky review <plan-id> --status` — the marker oracle.
///
/// A read-only projection of the plan's review state: whether a well-formed
/// sign-off marker naming the plan exists, who approved it and when, and the
/// plan's product binding when it carries one. The fulfillment runner polls
/// this instead of probing the marker path (the marker file itself stays an
/// engine-internal artifact).
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReviewStatusOutput {
    pub version: String,
    /// Always `"review_status"`.
    pub command: String,
    /// The plan whose review state was read (64-char blake3 hex).
    pub plan_id: String,
    /// The plan's kind (e.g. `"ai_authored"`, `"run"`, `"backfill"`).
    pub kind: String,
    /// Whether a well-formed sign-off marker naming this plan exists. `false`
    /// means the plan awaits review; a malformed or mismatched marker is an
    /// ERROR from the command, never reported as a status.
    pub reviewed: bool,
    /// When the approval was recorded, from the marker.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reviewed_at: Option<DateTime<Utc>>,
    /// Best-effort git identity of the approver, from the marker.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approver: Option<ApproverIdentity>,
    /// The person the approval row names. Read only from the row that the
    /// marker points to, in the local state store. Absent when the plan is not
    /// approved, and when the approver is unknown: the marker points to no row
    /// (an approval from an older release), or that row cannot be read here.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approved_by: Option<ApprovedBy>,
    /// Count of breaking-severity findings the approver signed off on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub breaking_change_count: Option<u64>,
    /// Product identity from the plan payload, when the plan is
    /// product-bound (opaque; never parsed by the engine).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub product_id: Option<String>,
    /// Approved-spec digest from the plan payload, when product-bound.
    /// Applying such a plan requires `rocky apply --expect-spec-digest`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spec_digest: Option<String>,
}

/// JSON output of `rocky fulfill <product>` — the reconciler's stop
/// report: how far the loop advanced, why it stopped, and the exact
/// next command when one exists.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct FulfillOutput {
    pub version: String,
    /// Always `"fulfill"`.
    pub command: String,
    /// The product name the loop was asked to drive.
    pub product: String,
    /// `product:<name>`.
    pub product_id: String,
    /// The state the record was left in (its wire tag, e.g.
    /// `"needs_input"`, `"proposed"`, `"observing"`, `"blocked"`,
    /// `"observed_failing"` — applied, and the applied output is failing
    /// a check the product declared about itself).
    pub state: String,
    /// Why the loop stopped, in plain language.
    pub message: String,
    /// The exact command that unblocks it, when one exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_command: Option<String>,
    /// The approved spec digest the state was reached under, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spec_digest: Option<String>,
    /// The pinned plan, while one is in flight.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
}

/// A DROP permitted when a model switches between a table and a view.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ConditionalDrop {
    pub model: String,
    pub target: String,
    pub existing_kind: String,
    pub drop_sql: String,
}

/// JSON output for `rocky review <plan-id>`.
///
/// `rocky review` is the human sign-off gate for an AI-authored plan. It
/// compares the working-tree models against `base_ref`, classifies the
/// semantic delta, and either reports the findings (dry run) or — with
/// `--approve` — writes a review marker that unblocks `rocky apply`.
///
/// The marker is written even when breaking changes exist, on the premise
/// that the human approving has seen this report and is signing off on them
/// explicitly. `breaking_changes` therefore always lists the full classified
/// delta so the approval is informed.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReviewOutput {
    pub version: String,
    pub command: String,
    /// The AI-authored plan being reviewed (64-char blake3 hex).
    pub plan_id: String,
    /// Git ref the working tree was compared against (default `HEAD`).
    pub base_ref: String,
    /// True when this invocation wrote the approval marker (i.e. `--approve`
    /// was set). When false, the review was a dry run and `rocky apply` stays
    /// blocked.
    pub approved: bool,
    /// True when the approval marker is now present on disk as a result of
    /// this invocation. Mirrors `approved` today; kept distinct so callers
    /// reading the JSON do not have to infer marker state from the flag.
    pub marker_written: bool,
    /// The ledger key of the approval row this invocation recorded in the
    /// policy-decision ledger (`"{timestamp}|{plan_id}|{model}"`), the same
    /// key `rocky audit` and `rocky brief` cite. Absent on a dry run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_ref: Option<String>,
    /// Semantic breaking-change findings between `base_ref` and the working
    /// tree. Empty when the classifier ran and found no breaking changes;
    /// absent when the gate was skipped (compile failure on either side, or
    /// the models directory was unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub breaking_changes: Option<Vec<rocky_core::breaking_change::BreakingFinding>>,
    /// Conditional kind-switch DROPs at their effective execution targets.
    pub conditional_drops: Vec<ConditionalDrop>,
    /// Human-readable summary of the review outcome.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// JSON output for `rocky review --queue` — the pending-review work queue.
///
/// Lists every `require_review` policy decision that has not yet been
/// satisfied by a sign-off marker, ranked so the change most in need of a
/// human floats to the top. The rank blends three signals: how much sits
/// downstream of the model (blast radius), how disruptive the change class is
/// (a breaking schema change outranks an additive one), and how long the
/// escalation has waited (staleness). Each entry carries the exact
/// `rocky review <plan_id> --approve` invocation that clears it — the queue
/// is a triage view; the approval path is unchanged.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReviewQueueOutput {
    pub version: String,
    pub command: String,
    /// Human-readable description of the ordering, e.g.
    /// `"blast_radius × change_class × staleness"`.
    pub ranking: String,
    /// Count of pending escalations in the queue.
    pub total: u64,
    /// Count of outstanding `require_review` ledger rows excluded from the
    /// queue because their `plan_id` resolves to no persisted plan file —
    /// decision-only custody rows (e.g. refused drafts, auto-apply
    /// evaluations) that nothing could approve. They stay in the audit
    /// ledger; they are just not approvable queue items.
    pub excluded_non_plan_rows: u64,
    /// The pending escalations, highest-priority first.
    pub pending: Vec<ReviewQueueEntry>,
}

/// One pending `require_review` escalation inside [`ReviewQueueOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReviewQueueEntry {
    /// The plan whose approval clears this escalation.
    pub plan_id: String,
    /// Composite ledger key (`"{timestamp}|{plan_id}|{model}"`) — the stable
    /// identity a governor drills into via `rocky audit --for`.
    pub decision_ref: String,
    /// RFC 3339 timestamp when the decision was recorded.
    pub timestamp: String,
    /// Who authored the change (`human` / `agent`).
    pub principal: rocky_core::config::PolicyPrincipal,
    /// The id of the actor behind the escalation (RV4-P1). `null` when the
    /// row was written before ids existed. Self-asserted and unverified.
    pub principal_id: Option<String>,
    /// The capability that was evaluated (its `schema_change.*` refinement is
    /// the change class the ranking weighs).
    pub capability: rocky_core::config::PolicyCapability,
    /// The model the escalation is about. On a plan-level escalation
    /// (`backfill` / `gc` / `restore`) this is a human label — `"backfill: 3
    /// model(s)"` — and not a model name; the names are in `models`.
    pub model: String,
    /// The graph keys this entry stands for — names of compiled models, and
    /// only those: the set the ledger row recorded, or its bare `model` when
    /// the compiled graph has a model of that name. It is the set
    /// `blast_radius` was computed over and what `rocky audit --for` will
    /// match. **Empty means unknown**, never "no models": a subject that is
    /// not a compiled model (a replication target is gated by table name; a
    /// plan-level row's `model` is a label), a model since removed, a failed
    /// compile, or a row from before its producer recorded the set. `model`
    /// is display text and is not to be parsed.
    ///
    /// A key here is for ranking and audit. It is **not** a licence to read
    /// rows — `preview_model` is.
    pub models: Vec<String>,
    /// The one model of this entry that `GET /api/v1/models/{name}/rows`
    /// would admit, decided by that route's own rules — its front door (the
    /// strict config, the adapter registry, one resolvable pipeline with no
    /// name given) and its admission of the model (a valid name, in the
    /// compiled project, not time-interval, no compile errors, a single
    /// SELECT) — or `null`: the entry names no model or several, the route's
    /// front door is shut for this project, or the route would refuse the
    /// one model it names (a dotted name, a model a restore plan recorded
    /// that is gone from the current project, a model that no longer
    /// compiles). A consumer offers a sample from this and from nothing else.
    ///
    /// What this cannot promise is the request itself: the adapter's
    /// reachability and credentials at query time, the masking of classified
    /// columns, the route's concurrency and time limits. Those refusals
    /// arrive as the route's own envelope and render as themselves.
    pub preview_model: Option<String>,
    /// Index of the winning `[[policy.rules]]` entry, or `null` when the
    /// escalation came from the default posture.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule_id: Option<usize>,
    /// Human-readable explanation of how `require_review` was reached.
    pub reason: String,
    /// Count of models that transitively consume this one — the blast radius
    /// the ranking weighs. `null` when the model could not be located in the
    /// compiled graph (e.g. it was removed), in which case the ranking treats
    /// the blast radius as zero and this entry says so.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blast_radius: Option<u64>,
    /// The change-class weight the ranking used (breaking > bare verb >
    /// additive / value-only).
    pub change_class_weight: u32,
    /// How long the escalation has waited, in whole seconds.
    pub staleness_seconds: i64,
    /// The composite priority score. Higher sorts first. Reported so a
    /// consumer can re-rank or explain the ordering without recomputing it.
    pub score: f64,
    /// The exact command that clears this escalation.
    pub approve_command: String,
}

/// JSON output for `rocky policy check`.
///
/// An explain surface: reports the *base* effect the agent policy plane
/// resolves for a `(principal, capability, model)` triple, the winning
/// rule (if any), and why. The check itself is read-only and static; the
/// same evaluator is enforced at `apply`, `promote`, and the MCP write
/// tools, where active freezes and autonomy-budget burn are also
/// projected and can only tighten the effect reported here.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyCheckOutput {
    pub version: String,
    pub command: String,
    /// The principal that was checked (`human` / `agent`).
    pub principal: rocky_core::config::PolicyPrincipal,
    /// The capability that was checked.
    pub capability: rocky_core::config::PolicyCapability,
    /// The model that was checked.
    pub model: String,
    /// Resolved effect: `allow`, `require_review`, or `deny`.
    pub effect: rocky_core::config::PolicyEffect,
    /// Zero-based index of the winning rule in `[[policy.rules]]`, or
    /// `null` when the decision came from a short-circuit (`read`) or the
    /// default posture (no rule matched).
    pub matched_rule: Option<usize>,
    /// Human-readable explanation of how the effect was reached.
    pub reason: String,
    /// The compiled model attributes the matcher read.
    pub model_attributes: PolicyModelAttributes,
}

/// The compiled attributes of the checked model, echoed back so the
/// explain output is self-contained.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyModelAttributes {
    /// Model-level governance tags.
    pub tags: BTreeMap<String, String>,
    /// Distinct column-classification values present on the model.
    pub classifications: Vec<String>,
    /// Medallion/semantic layer (the model's `layer` tag), if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer: Option<String>,
    /// Whether the model sits behind a contract (best-effort: a sibling
    /// `.contract.toml` exists).
    pub contracted: bool,
    /// Direct downstream-consumer count (models that `depends_on` this one).
    /// Informational — the `max_downstreams` ceiling reads
    /// [`Self::reachable_downstreams`].
    pub downstreams: u64,
    /// Transitive downstream reachability — the full blast radius (direct +
    /// indirect), excluding the model itself. This is what a rule's
    /// `max_downstreams` ceiling is compared against. `null` when the blast
    /// radius could not be computed (the ceiling then fails closed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reachable_downstreams: Option<u64>,
}

/// JSON output for `rocky policy test` — the scenario-assertion runner.
///
/// Runs every `[[policy.tests]]` scenario through the real policy evaluator
/// and reports, per scenario, whether the resolved effect matched the
/// expectation. A non-empty `failed` count fails the command (non-zero exit),
/// so a policy edit that would silently open a hole is caught in CI.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyTestOutput {
    pub version: String,
    pub command: String,
    /// Total scenarios asserted.
    pub total: usize,
    /// How many scenarios resolved to their expected effect.
    pub passed: usize,
    /// How many scenarios resolved to a different effect than expected.
    pub failed: usize,
    /// Per-scenario results, in declaration order.
    pub results: Vec<PolicyTestResult>,
}

/// The outcome of one `[[policy.tests]]` scenario.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyTestResult {
    /// The scenario's name.
    pub name: String,
    /// `true` when the resolved effect equalled `expected`.
    pub passed: bool,
    /// The principal that was checked.
    pub principal: rocky_core::config::PolicyPrincipal,
    /// The capability that was checked.
    pub capability: rocky_core::config::PolicyCapability,
    /// The synthetic model name the scenario targeted.
    pub model: String,
    /// The effect the scenario expected.
    pub expected: rocky_core::config::PolicyEffect,
    /// The effect the evaluator actually resolved.
    pub actual: rocky_core::config::PolicyEffect,
    /// Zero-based index of the rule that decided `actual`, or `null` when the
    /// decision came from a short-circuit (`read`) or the default posture.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_rule: Option<usize>,
    /// The evaluator's explanation of how `actual` was reached — the decisive
    /// context on a failure.
    pub reason: String,
}

/// JSON output for `rocky policy freeze` / `rocky policy unfreeze` — the kill
/// switch.
///
/// A freeze records a decision entry per matched principal into the existing
/// policy-decision ledger; at the enforcement seam an active freeze forces
/// `deny`. `unfreeze` records a superseding entry that lifts it. No config file
/// is rewritten and no new table is created.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyFreezeOutput {
    pub version: String,
    /// `policy_freeze` or `policy_unfreeze`.
    pub command: String,
    /// `true` when this call lifted a freeze rather than establishing one.
    pub lifted: bool,
    /// The scope selector the freeze targets (`any`, `layer=…`, `tag=…`, …).
    pub scope: String,
    /// RFC 3339 wall clock when the freeze/unfreeze was recorded.
    pub recorded_at: String,
    /// One entry per affected principal.
    pub entries: Vec<PolicyFreezeEntry>,
    /// Advisory notes about enforcement status — e.g. a warning that the
    /// freeze was recorded but is inert because the project has no `[policy]`
    /// block. Empty when the freeze is enforceable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// One principal's freeze/unfreeze record inside a [`PolicyFreezeOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyFreezeEntry {
    /// The principal whose actions were frozen/unfrozen.
    pub principal: rocky_core::config::PolicyPrincipal,
    /// The recorded effect (`deny` for a freeze, `allow` for an unfreeze).
    pub effect: rocky_core::config::PolicyEffect,
    /// Composite ledger key citation (`"{timestamp}|{plan_id}|{scope}"`).
    pub decision_ref: String,
    /// The freeze decision's `plan_id`.
    pub plan_id: String,
    /// Human-readable description of the freeze/unfreeze.
    pub reason: String,
}

/// JSON output for `rocky policy show`, and the body of `GET /api/v1/policy`:
/// the policy plane as configured and as it stands.
///
/// The rules carry their position in `[[policy.rules]]` as `id`, the only
/// identity a rule has today and the number `rocky policy check` reports as
/// `matched_rule`.
///
/// `freezes` is every freeze in force **that this reader could see**, from the
/// decision ledger and the durable freeze markers, and `freeze_sources` says
/// what it saw. That qualifier is load-bearing and is not a hedge:
///
/// - `not_consulted` on both means no `[policy]` block, so the enforcement
///   gate answers before it reads a freeze source and nothing is in force.
/// - `local_mirror` on the ledger means a remote `[state]` backend, where the
///   authority is remote and this read-only producer will not download it.
///   A freeze recorded by another pod can be absent from `freezes` while an
///   apply, which downloads first, still denies. Only when the ledger reads
///   `read` or `absent` is the list exhaustive.
///
/// A source that exists but cannot be read is an error, never an empty list:
/// an empty list would say "nothing is frozen" for a plane whose freezes could
/// not be read at all.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyRulesOutput {
    pub version: String,
    /// Always `"policy_show"`.
    pub command: String,
    /// Whether `rocky.toml` carries a `[policy]` block. `false` is the default
    /// posture: no rules, `default_agent_effect` as the engine defaults it.
    pub configured: bool,
    pub policy_version: u32,
    /// The effect an agent gets when no rule matches.
    pub default_agent_effect: rocky_core::config::PolicyEffect,
    /// The rules in file order.
    pub rules: Vec<PolicyRuleEntry>,
    /// The freezes in force that this reader could see, ledger entries first,
    /// then markers. Read `freeze_sources` before treating it as exhaustive:
    /// a `local_mirror` ledger read may be missing another pod's freeze.
    pub freezes: Vec<PolicyFreezeInForce>,
    pub freeze_sources: PolicyFreezeSources,
}

/// One `[[policy.rules]]` entry.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyRuleEntry {
    /// Zero-based position in `[[policy.rules]]`; the `matched_rule` that
    /// `rocky policy check` reports.
    pub id: usize,
    pub principal: rocky_core::config::PolicyPrincipal,
    pub capability: rocky_core::config::PolicyCapability,
    pub effect: rocky_core::config::PolicyEffect,
    pub scope: PolicyRuleScopeOutput,
    /// Post-apply verification: the named checks that must pass after a
    /// mutation this rule governs. A failing or absent named check halts the
    /// apply. Two rules that differ only here govern differently, so the
    /// document carries it; without it a reader cannot tell them apart.
    ///
    /// A rule's `conditions` is deliberately NOT carried. The engine parses it
    /// and never evaluates it, its shape is unbounded, and `${VAR}` in a config
    /// string is resolved before parsing — so an authored condition can hold a
    /// resolved secret that no key-based redaction could find. It decides
    /// nothing, so nothing is lost by leaving it out.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verify_after: Vec<EnvString>,
    /// The rolling failure ceiling that degrades this rule's effect.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub autonomy_budget: Option<PolicyAutonomyBudgetOutput>,
}

/// A rule's scope as authored. An empty list or `None` means the field does
/// not narrow the rule.
///
/// Every field here is a matching predicate EXCEPT `max_downstreams`, which is
/// evaluated after the rule matches.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyRuleScopeOutput {
    pub any: bool,
    pub models: Vec<EnvString>,
    pub tags: BTreeMap<EnvString, EnvString>,
    pub classifications: Vec<EnvString>,
    pub exclude_classifications: Vec<EnvString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contracted: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer: Option<EnvString>,
    /// The blast-radius ceiling, applied AFTER the rule matches: an `allow`
    /// degrades to `require_review` when the target's transitive downstream
    /// count exceeds this, or cannot be computed. `deny` and `require_review`
    /// rules are unaffected, and the rule still matches either way.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_downstreams: Option<u64>,
}

/// A rule's autonomy budget: `failures` within `window` degrade its effect.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyAutonomyBudgetOutput {
    pub failures: u64,
    pub window: EnvString,
    /// Verify-after failures this rule has burned inside `window`, counted
    /// by the evaluator's own counter. The budget is exhausted when `used`
    /// reaches `failures`. Absent when `window` does not parse (the
    /// evaluator never trips such a budget), and absent when the ledger
    /// source is `local_mirror`: a mirror of a remote ledger can be missing
    /// or stale, so any count from it could be too low.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub used: Option<u64>,
}

/// One freeze in force.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyFreezeInForce {
    /// `"ledger"` (a `rocky policy freeze` decision) or `"marker"` (a durable
    /// freeze marker in the remote object tier).
    pub source: String,
    /// The frozen principal. Absent ONLY on a marker whose body could not be
    /// read: the loader widens such a marker to scope `any` and to both
    /// principals so it fails closed. It is not a marker that deliberately
    /// froze both, and a reader must not present it as one — the `reason` says
    /// the body was unreadable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<rocky_core::config::PolicyPrincipal>,
    /// The scope selector as given to `rocky policy freeze`; `any` is every model.
    pub scope: String,
    pub reason: String,
    /// When the freeze was recorded, when the source recorded it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// The ledger decision's plan id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
    /// The marker's id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freeze_id: Option<String>,
}

/// Which freeze sources the report read.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PolicyFreezeSources {
    /// How the decision ledger was read.
    pub ledger: PolicyLedgerSource,
    /// How the durable freeze markers were read.
    pub markers: PolicyMarkerSource,
}

/// How the decision ledger was read for a policy report.
///
/// An enum rather than a string because a consumer BRANCHES on it: the text
/// renderer prints the incomplete-freeze-list warning on `LocalMirror` alone.
/// As a bare string the producer and that branch were joined by nothing —
/// renaming the written value compiled fine and silently retired the warning,
/// with the tests on both ends still green (#1909).
///
/// The wire form is unchanged: the same four snake_case strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PolicyLedgerSource {
    /// A local backend, read in full.
    Read,
    /// A local backend with no state store yet. Proven absent, not assumed: a
    /// path that exists but cannot be read is an error.
    Absent,
    /// A remote `[state]` backend. What was read is the local mirror, which
    /// may be stale or empty; the remote authority was NOT downloaded, because
    /// this is a read-only route and the download replaces the local ledger. A
    /// freeze recorded by another pod can be missing here while an apply,
    /// which does download first, still denies.
    LocalMirror,
    /// No `[policy]` block, so nothing is in force and the enforcement gate
    /// reads no ledger either.
    NotConsulted,
}

/// How the durable freeze markers were read for a policy report.
///
/// A separate enum from [`PolicyLedgerSource`], not a shared one: the two
/// answer different questions and only two of their values coincide. A shared
/// enum would let a match on the ledger claim to handle `NotConfigured`, which
/// a ledger read cannot produce.
///
/// The wire form is unchanged: the same three snake_case strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PolicyMarkerSource {
    /// The `[state]` backend has a durable object tier, read in full. Reads
    /// are NOT gated on `freeze_marker_writes`: that flag gates writes only,
    /// and an existing marker stays enforced after it is turned off, so a
    /// reader that honoured it would hide a live freeze.
    Read,
    /// The backend keeps no durable object tier.
    NotConfigured,
    /// No `[policy]` block, as above.
    NotConsulted,
}

/// JSON output for `rocky audit` — the agent-policy decision ledger.
///
/// Lists every policy decision recorded at a mutating enforcement seam
/// (`rocky apply` / promote), oldest first. Reads are never recorded, so this
/// is exclusively the trail of *governed mutations* the plane evaluated.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditOutput {
    pub version: String,
    pub command: String,
    /// The product the ledger was filtered to (`--product <name>`), absent
    /// when the whole ledger is listed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub product: Option<AuditProductScope>,
    /// The `--actor` / `--since` filter applied, absent when neither was
    /// given.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<AuditFilter>,
    /// How many rows in range carry no principal id (written before ids
    /// existed) and so an `--actor <id>` filter dropped them. `0` without an
    /// `--actor` filter, and under `--actor unrecorded`, which lists them.
    /// Defaulted, so a consumer reading an older binary's output sees `0`.
    #[serde(default)]
    pub unattributed_skipped: u64,
    /// Every recorded policy decision, oldest first. Under `product`, only
    /// the rows whose `model` is that product's output model. Under `filter`,
    /// only the rows that match it.
    pub decisions: Vec<AuditDecisionEntry>,
}

/// The `--actor` / `--since` filter of `rocky audit` (RV4-P1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
pub struct AuditFilter {
    /// The principal id the rows were filtered to. `unrecorded` selects the
    /// rows with no id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    /// The inclusive lower bound, as an RFC 3339 UTC timestamp. A row is kept
    /// when its timestamp is at or after this.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
}

/// The product filter of `rocky audit --product <name>`, resolved from the
/// product's spec before the ledger is read.
///
/// A product owns exactly one output model (`product.output.model`, which
/// defaults to the product name), and the ledger records one row per plan per
/// model, so the product's rows are the rows about that model. No plan file or
/// journal is consulted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
pub struct AuditProductScope {
    /// The product name as given.
    pub name: String,
    /// The output model the rows were filtered to.
    pub output_model: String,
}

/// One recorded policy decision in the [`AuditOutput`] ledger.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditDecisionEntry {
    /// RFC 3339 timestamp when the decision was recorded.
    pub timestamp: String,
    /// The plan the decision governed.
    pub plan_id: String,
    /// Who was acting (`human` / `agent`).
    pub principal: rocky_core::config::PolicyPrincipal,
    /// The capability that was evaluated.
    pub capability: rocky_core::config::PolicyCapability,
    /// The model the decision was about. A resolved `${VAR}` value prints as
    /// `${NAME}` (#1919).
    pub model: EnvString,
    /// The resolved verdict (`allow` / `require_review` / `deny`).
    pub effect: rocky_core::config::PolicyEffect,
    /// Index of the winning `[[policy.rules]]` entry, or `null` for the
    /// default posture.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule_id: Option<usize>,
    /// Human-readable explanation of how the effect was reached. A resolved
    /// `${VAR}` value prints as `${NAME}` (#1919).
    pub reason: EnvString,
    /// The id of the actor behind the decision (RV4-P1). `null` means
    /// unrecorded: the row was written before ids existed. `unnamed` means
    /// nobody named the actor.
    pub principal_id: Option<String>,
    /// Where the id came from (`flag`, `env`, `mcp_profile`, `default`,
    /// `serve_token`). `null` when the id is unrecorded.
    pub principal_id_source: Option<rocky_core::config::PrincipalIdSource>,
    /// Which of the person's named tokens was used. Present only when the
    /// source is `serve_token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal_token_id: Option<String>,
    /// Whether there is proof of the id that a gate may rely on. Always
    /// `false` until signed approvals exist, for `serve_token` too: the server
    /// checked a token, but a process on its host can write the same row.
    /// Defaulted, so a consumer reading an older binary's output sees `false`.
    #[serde(default)]
    pub principal_id_verified: bool,
    /// What kind of event the row records. Only `evaluation` carries a policy
    /// verdict in `effect`; an `approval` row's `allow` is a person's sign-off
    /// on the plan (`rocky review --approve`).
    pub kind: BriefDecisionKind,
    /// The channel an approval came through (`cli`, `http_api`). Present only
    /// on an `approval` row whose channel this binary can read. An approval
    /// through `rocky mcp` reads `cli`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_channel: Option<rocky_core::state::SessionSource>,
}

// ---------------------------------------------------------------------------
// `rocky audit --for` — the custody chain drill-down
// ---------------------------------------------------------------------------

/// What `rocky audit --for <selector>` resolved its selector to.
///
/// The selector is resolved in priority order: a 64-char hex string with a
/// plan file on disk is a [`AuditSubjectKind::Plan`]; a string matching a
/// `run_id` in the run ledger is a [`AuditSubjectKind::Run`]; a string the
/// decision ledger keys rows by is likewise a [`AuditSubjectKind::Plan`]
/// (the plan file may be gone, or the id may be a decision-only custody key
/// that never had one); anything else is treated as a
/// [`AuditSubjectKind::Model`] name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditSubjectKind {
    /// A model / table name — the primary custody-chain entry point.
    Model,
    /// A `run_id` from the run ledger.
    Run,
    /// A `plan_id` — a 64-char blake3 hex with a plan file on disk, or any
    /// id the decision ledger keys rows by (including decision-only custody
    /// ids like `freeze:…` / `draft:…` / `autoapply:…`, which never had a
    /// plan file).
    Plan,
    /// A `product:<name>` subject whose `products/<name>.toml` spec loads
    /// (#2003). Resolved through the spec's one output model, the same join
    /// `rocky audit --product <name>` scopes the ledger by: the decisions whose
    /// graph keys name that model, the runs that executed it, its blast
    /// radius.
    Product,
}

/// JSON output for `rocky audit --for <table|run|plan>` — the custody chain.
///
/// A one-query drill-down assembled link by link from the data Rocky already
/// records: who proposed the change and what the policy plane decided
/// ([`Self::decisions`]), what the plan changed ([`Self::plan`]), which runs
/// materialized it ([`Self::runs`]), what a post-apply verification found
/// ([`Self::verify_after`]), and what sits downstream in its blast radius
/// ([`Self::blast_radius`]).
///
/// Every link fails closed the same way the estate brief does: a link whose
/// signal is genuinely not recorded renders [`SectionAvailability::Unavailable`]
/// with a note, never a fabricated or assumed value. Post-apply verification
/// outcomes are persisted as decision-ledger custody rows (non-empty
/// `verify_after`), so [`Self::verify_after`] renders them when they exist and
/// says "not recorded" when none exist for the subject. The run ledger is not
/// keyed to policy decisions, so a `run` selector cannot join back to a
/// decision. The blast radius is recomputed from the current compiled graph
/// (a live query, not a stored snapshot).
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditForOutput {
    pub version: String,
    pub command: String,
    /// The selector as supplied on the command line.
    pub subject: String,
    /// What the selector resolved to.
    pub subject_kind: AuditSubjectKind,
    /// Whether the selector matched anything at all (a decision, a run, a plan
    /// file, or a model in the graph). `false` when nothing referenced it —
    /// every link is then empty and says why.
    pub resolved: bool,
    /// Who proposed the change and what the policy plane decided — the
    /// persisted decision ledger, scoped to this subject.
    pub decisions: AuditChainDecisions,
    /// What the governing plan changed (its embedded per-model change
    /// classification).
    pub plan: AuditChainPlan,
    /// Runs that materialized the subject.
    pub runs: AuditChainRuns,
    /// What a post-apply verification found — the verification custody rows
    /// recorded against the subject's plan.
    pub verify_after: AuditChainVerify,
    /// What sits downstream of the subject — the CLL blast radius.
    pub blast_radius: AuditChainBlastRadius,
}

/// Decision link of the custody chain: the policy-decision ledger scoped to
/// the subject (by model for a model selector, by plan_id for a plan
/// selector).
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditChainDecisions {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub total: u64,
    /// The matching decisions, newest first.
    pub entries: Vec<AuditDecisionEntry>,
}

/// Plan link of the custody chain: what the governing plan changed, read from
/// the plan file's embedded change-classification.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditChainPlan {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The plan that governed the subject (the newest one, for a model
    /// selector). `null` when no plan file could be located.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
    /// The plan's authoring principal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<rocky_core::config::PolicyPrincipal>,
    /// The plan kind (`run` / `ai_authored` / …).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Whether the base↔head change classification was available when the
    /// plan was authored. `false` means every planned model was treated as a
    /// breaking change (fail-closed), and `changes` reflects that.
    pub diff_available: bool,
    /// The per-model change classification the plan carried — the persisted
    /// stand-in for the typed diff. The full field-level `diff_project_ir`
    /// output is not persisted for run plans, only this classification is.
    pub changes: Vec<AuditPlanChange>,
}

/// One model's change classification inside [`AuditChainPlan`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditPlanChange {
    pub model: String,
    /// The change class the plan recorded for this model
    /// (`schema_change.additive` / `schema_change.breaking` / `value_change`
    /// / a bare verb).
    pub capability: rocky_core::config::PolicyCapability,
}

/// Run link of the custody chain: runs that materialized the subject.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditChainRuns {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub total: u64,
    /// Matching runs, newest first.
    pub runs: Vec<AuditRunEntry>,
}

/// One run inside [`AuditChainRuns`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditRunEntry {
    pub run_id: String,
    pub status: String,
    pub started_at: String,
    pub finished_at: String,
    /// Best-effort caller identity recorded on the run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub triggering_identity: Option<String>,
}

/// Verify-after link of the custody chain.
///
/// Post-apply verification outcomes are persisted to the decision ledger as
/// custody rows with a non-empty `verify_after` check list — the two-step
/// `rocky apply` gate writes one per verified apply, and the drift auto-apply
/// path writes them under its `autoapply-verify:<run_id>` plan id. This link
/// renders those rows for the subject's plan. When none exist the link says
/// so plainly ("not recorded") — never a smoothed-over "verification passed".
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditChainVerify {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Count of verification custody rows found for the subject.
    pub total: u64,
    /// The verification outcomes, newest first.
    pub entries: Vec<AuditVerifyEntry>,
}

/// One post-apply verification outcome inside [`AuditChainVerify`] — a
/// decision-ledger custody row with a non-empty `verify_after` check list.
///
/// The ledger records the required check names, the aggregate verdict
/// (`allow` = every named check passed, `deny` = a check failed or was absent
/// and the apply halted), and a human-readable reason; per-check pass/fail
/// detail beyond that lives only in the reason string, which is rendered
/// verbatim rather than re-parsed.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditVerifyEntry {
    /// RFC 3339 timestamp when the verification outcome was recorded.
    pub timestamp: String,
    /// The plan id the custody row was filed under (the applied plan, or the
    /// auto-apply path's `autoapply-verify:<run_id>`).
    pub plan_id: String,
    /// The named post-apply checks the verification required. A resolved
    /// `${VAR}` value prints as `${NAME}` (#1919).
    pub checks: Vec<EnvString>,
    /// Whether the verification passed (`allow` custody row) or failed
    /// (`deny`).
    pub passed: bool,
    /// The recorded outcome from the custody row, with each resolved `${VAR}`
    /// value printed as `${NAME}` (#1919).
    pub reason: EnvString,
}

/// Blast-radius link of the custody chain: the models that transitively
/// consume the subject, recomputed from the current compiled graph.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditChainBlastRadius {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The model the blast radius was computed for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Direct downstream consumers (one hop).
    pub direct: Vec<String>,
    /// All transitive downstream consumers (the full closure, sorted).
    pub transitive: Vec<String>,
    /// Size of the transitive closure.
    pub total: u64,
}

// ---------------------------------------------------------------------------
// `rocky audit --scorecard` — the decisions-by-group trust scorecard
// ---------------------------------------------------------------------------

/// The dimension a scorecard groups policy decisions by.
///
/// Each maps to a field the ledger persists on every decision: `principal`
/// groups by who acted (`agent` / `human`), `rule` by the winning
/// `[[policy.rules]]` index, and `scope` by the concrete model the decision was
/// about (the ledger records the matched model, not the rule's scope
/// predicates).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ScorecardDimension {
    /// Group by who acted (`agent` / `human`).
    Principal,
    /// Group by the winning `[[policy.rules]]` index (or the default posture).
    Rule,
    /// Group by the concrete model the decision was about.
    Scope,
}

/// JSON output for `rocky audit --scorecard` — a trust-calibration digest.
///
/// A decisions-by-group aggregation over the persisted policy-decision ledger,
/// windowed by `--window`. It is the evidence base for widening or tightening
/// autonomy, and it informs human judgment only — nothing here is wired to any
/// automatic policy change.
///
/// Only metrics the ledger actually persists are computed. Post-apply
/// verification outcomes *are* persisted (custody rows with a non-empty
/// `verify_after` check list), so [`Self::verify_after`] reports their pass
/// rate when any fall in the window. Reverts and escalation-resolution
/// latency are not persisted; they are declared in
/// [`Self::unavailable_metrics`] as `unavailable` with the reason, never
/// faked into a number — and `verify_after_pass_rate` joins that list only
/// when no verification row falls in the window. A ledger read failure
/// renders the whole scorecard `unavailable` rather than a smoothed-over
/// zero.
#[derive(Debug, Serialize, JsonSchema)]
pub struct AuditScorecardOutput {
    pub version: String,
    pub command: String,
    /// The grouping dimension (`--by`).
    pub by: ScorecardDimension,
    /// The window as requested (`all`, `30d`, `24h`, …).
    pub window: String,
    /// Lower bound of the window (RFC 3339), or `null` for all-time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_start: Option<String>,
    /// Whether the scorecard could be composed at all: `unavailable` when the
    /// ledger could not be read (fail-closed), `no_data` when no decision falls
    /// in the window, `available` otherwise.
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Total decisions in the window, across all groups.
    pub total_decisions: u64,
    /// One row per group, ranked by decision count descending.
    pub groups: Vec<ScorecardGroup>,
    /// Aggregate of the post-apply verification custody rows in the window
    /// (rows with a non-empty `verify_after` check list). `null` when no
    /// verification row falls in the window — then `verify_after_pass_rate`
    /// is declared in [`Self::unavailable_metrics`] instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify_after: Option<ScorecardVerifyAfter>,
    /// Metrics the persisted ledger cannot support for this window, declared
    /// plainly rather than computed. Each is `unavailable` with the reason it
    /// cannot be derived.
    pub unavailable_metrics: Vec<ScorecardUnavailableMetric>,
}

/// The verify-after aggregate inside an [`AuditScorecardOutput`]: pass/fail
/// counts over the post-apply verification custody rows in the window.
///
/// Each row's aggregate verdict is its recorded `effect` (`allow` = every
/// named check passed, `deny` = a check failed or was absent and the apply
/// halted), so the pass rate summarizes exactly what the ledger persists.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ScorecardVerifyAfter {
    /// Verification custody rows in the window.
    pub total: u64,
    /// Rows whose verdict was `allow` (every named check passed).
    pub passed: u64,
    /// Rows whose verdict was `deny` (a named check failed or was absent).
    pub failed: u64,
    /// `passed / total`.
    pub pass_rate: f64,
}

/// One group's decision aggregate in an [`AuditScorecardOutput`].
///
/// Every rate is a ratio over [`Self::total`] and is independently
/// recomputable from [`Self::decision_refs`], which lists the exact ledger keys
/// (`timestamp|plan_id|model`) that composed the group — so the aggregate
/// summarizes citable rows, never an unverifiable number.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ScorecardGroup {
    /// The group label: a principal (`agent` / `human`), a rule (`rule 3` /
    /// `default posture`), or a model/scope name — per the scorecard's `by`.
    pub key: String,
    /// Decisions in this group within the window.
    pub total: u64,
    /// Decisions the plane allowed outright.
    pub allow: u64,
    /// Decisions the plane escalated to human review.
    pub require_review: u64,
    /// Decisions the plane denied.
    pub deny: u64,
    /// `allow / total` — the proposal acceptance rate.
    pub acceptance_rate: f64,
    /// `deny / total` — the denial rate.
    pub denial_rate: f64,
    /// `require_review / total` — the escalation rate.
    pub review_rate: f64,
    /// The ledger keys that composed this group (`timestamp|plan_id|model`),
    /// newest first — the citations backing every count above.
    pub decision_refs: Vec<String>,
}

/// A metric the scorecard cannot compute from the persisted ledger for this
/// window.
///
/// Declared explicitly (not silently omitted) so the honesty is
/// machine-readable: a consumer sees the metric name, that it is `unavailable`,
/// and exactly why.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ScorecardUnavailableMetric {
    /// The metric identifier (`reverts`, `escalation_latency`, or
    /// `verify_after_pass_rate` when no verification row falls in the
    /// window).
    pub metric: String,
    /// Always [`SectionAvailability::Unavailable`].
    pub availability: SectionAvailability,
    /// Why the metric cannot be derived from the persisted ledger.
    pub note: String,
}

// ---------------------------------------------------------------------------
// `rocky brief` — the governor's estate digest
// ---------------------------------------------------------------------------

/// Whether a brief section's underlying query succeeded and had data.
///
/// The digest is composed section-by-section from independent typed queries
/// over the state store and the decision ledger. Each section fails closed:
/// a query that returns nothing renders as [`SectionAvailability::NoData`],
/// and a source that is not wired into the state store at all renders as
/// [`SectionAvailability::Unavailable`] with a note — never as a
/// smoothed-over "all clear". A brief that claims more than the ledger holds
/// poisons the whole surface, so the marker is machine-readable, not prose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SectionAvailability {
    /// The query ran and the section carries data for the window.
    Available,
    /// The query ran cleanly but nothing fell inside the window.
    NoData,
    /// The underlying signal is not recorded in the state store, so the
    /// section cannot be composed. Accompanied by a `note` explaining why.
    Unavailable,
}

/// How the digest window was resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BriefSinceMode {
    /// Everything recorded since the previous `--since last` digest (the
    /// stored cursor). Advances the cursor on success.
    Last,
    /// A rolling 24-hour window ending now. Does not touch the cursor.
    #[serde(rename = "24h")]
    Hours24,
    /// A rolling 7-day window ending now. Does not touch the cursor.
    #[serde(rename = "7d")]
    Days7,
}

/// JSON output for `rocky brief` — the governor's estate digest.
///
/// A typed projection of the state store and the policy-decision ledger over
/// a time window: agent activity by principal, runs, drift, freshness,
/// quality, cost, and the ranked queue of decisions still awaiting a human.
/// It is composed template-first from typed queries — there is no narration
/// layer — and every line item carries a ledger citation (`run_id`,
/// `plan_id`, or the composite `decision_ref`) so a claim can be
/// independently checked against `rocky audit` / `rocky replay`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefOutput {
    pub version: String,
    pub command: String,
    /// RFC 3339 wall clock when the digest was generated (the window's upper
    /// bound).
    pub generated_at: String,
    /// How the window was resolved.
    pub since_mode: BriefSinceMode,
    /// RFC 3339 lower bound of the window. `null` only for a first-ever
    /// `--since last` with no stored cursor — the digest then spans all of
    /// recorded history.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_timestamp: Option<String>,
    /// The project's `rocky.toml` is present and could not be loaded.
    ///
    /// The digest still renders: six of its nine sections take no config at
    /// all, and one of those — the escalation list — has no other route, since
    /// `rocky review --queue` refuses on the same error (#1704). Nothing is
    /// computed from defaults: `cost`, `autonomy` and `scheduler` are
    /// `unavailable` carrying this same text as their note.
    ///
    /// Present here as well as on those notes so a reader does not have to
    /// sniff note strings to learn the digest is degraded. `rocky brief` exits
    /// non-zero when it is set. Omitted from the JSON when the config loaded,
    /// or when the project has none (#1727).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_error: Option<String>,
    /// Agent- and human-authored policy decisions in the window, grouped by
    /// principal and effect.
    pub agent_activity: BriefAgentActivitySection,
    /// Decisions that resolved to `require_review` and still need a human,
    /// ranked.
    pub escalations: BriefEscalationsSection,
    /// Pipeline runs in the window, with the ones needing attention listed.
    pub runs: BriefRunsSection,
    /// Schema drift observed in the window.
    pub drift: BriefDriftSection,
    /// Freshness / SLO status in the window.
    pub freshness: BriefFreshnessSection,
    /// Data-quality status in the window.
    pub quality: BriefQualitySection,
    /// Cost and budget burn across the window's runs.
    pub cost: BriefCostSection,
    /// Autonomy-budget degradations and active policy freezes — the dynamic
    /// tightening currently in force across the estate.
    pub autonomy: BriefAutonomySection,
    /// The resident scheduler: runtime holds, consecutive failures,
    /// scheduler-triggered runs in the window, and incident bundles.
    pub scheduler: BriefSchedulerSection,
    /// Which of the window's runs the digest counted (#2201). A brief
    /// reports on production: shadow and branch runs are left out of every
    /// run-derived section. Runs recorded before runs carried a scope are
    /// counted, so a pre-upgrade failure is never hidden.
    #[serde(default)]
    pub run_scope: ProductionRunScope,
}

/// Scheduler section — a *current-state* projection over the schedule cursors
/// plus the window's scheduler-triggered runs and the incident directory.
///
/// Fails closed: `unavailable` when the state store or incidents directory
/// cannot be read, `no_data` when nothing is scheduled. Never a smoothed
/// narrative — a paused pipeline or a climbing failure count is the point.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefSchedulerSection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Pipelines carrying a schedule cursor.
    pub scheduled_pipelines: u64,
    /// Pipelines under a runtime hold (`rocky state schedule pause`), by name.
    pub paused: Vec<String>,
    /// Pipelines with a nonzero consecutive-failure count, worst first.
    pub consecutive_failures: Vec<BriefSchedulerFailureEntry>,
    /// Scheduler-spawned runs inside the digest window (trigger `schedule`
    /// or `webhook` — both flow through the resident scheduler's claim
    /// machine).
    pub runs_in_window: u64,
    /// ...of which failed.
    pub failed_in_window: u64,
    /// Incident bundles currently retained on disk.
    pub incident_count: u64,
    /// The newest incident bundle, as a project-relative path
    /// (`.rocky/incidents/<name>`), when any exist.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_incident: Option<String>,
}

/// One pipeline's consecutive-failure standing inside
/// [`BriefSchedulerSection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefSchedulerFailureEntry {
    pub pipeline: String,
    pub consecutive_failures: u32,
}

/// Autonomy section — rules whose autonomy budget is currently exhausted
/// (degraded to `require_review`) and policy freezes in force.
///
/// This is a *current-state* projection over the whole decision ledger — each
/// budget uses its own configured window, independent of the digest's
/// `--since`. It fails closed: `unavailable` when the ledger or config can't be
/// read, or when `[state]` is a remote backend, nothing is frozen, and either a
/// `[policy]` rule has an `autonomy_budget` or a `[policy]` block exists with no
/// durable freeze-marker tier read (Valkey, or an unreadable tier). The local
/// ledger is only a mirror there: budget failures are not counted, freezes may
/// be missing, and the note says which. `no_data` when nothing is degraded or
/// frozen.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefAutonomySection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Rules whose budget is exhausted right now — each auto-degraded to
    /// `require_review` until its failures age out of the window.
    pub degraded_rules: Vec<BriefDegradedRule>,
    /// Policy freezes currently in force.
    pub active_freezes: Vec<BriefActiveFreeze>,
}

/// A budget-exhausted (degraded) rule inside [`BriefAutonomySection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefDegradedRule {
    /// Index of the degraded `[[policy.rules]]` entry.
    pub rule_id: usize,
    /// Verify-after failures counted in the window.
    pub failures: u64,
    /// The rule's configured failure ceiling.
    pub limit: u64,
    /// The rule's configured window (`7d`, `24h`, …).
    // A resolved `${VAR}` prints as its `${NAME}` (#1919). A plain comment,
    // so the exported schema and its generated bindings stay unchanged.
    pub window: EnvString,
}

/// An active policy freeze inside [`BriefAutonomySection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefActiveFreeze {
    pub principal: rocky_core::config::PolicyPrincipal,
    /// The scope selector the freeze targets.
    pub scope: String,
    /// RFC 3339 wall clock when the freeze was recorded — the citation.
    pub frozen_at: String,
    /// The freeze decision's `plan_id`.
    pub plan_id: String,
    /// `true` when this row stands for a durable freeze marker whose body
    /// could not be read. Such a marker is in force for both principals on
    /// scope `any`, and is listed once per principal. `rocky policy unfreeze`
    /// lifts it only with no `--principal` and scope `any`. Omitted when
    /// `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unreadable_marker: bool,
}

/// Agent-activity section — the policy-decision ledger rolled up by principal.
///
/// The counters count policy EVALUATIONS only (#2043). The ledger also holds
/// freeze and unfreeze rows (an operator's act, recorded as `deny` / `allow`)
/// and post-apply verification rows (whose `effect` is a check verdict), and
/// none of those is a policy decision. Every row in the window is still
/// listed in `decisions`, with its `kind`, so `total` can be smaller than the
/// length of `decisions`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefAgentActivitySection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Policy evaluations in the window. Not the length of `decisions`:
    /// freeze, unfreeze and verification rows are listed but not counted.
    pub total: u64,
    /// Evaluations that allowed the plan.
    pub allow: u64,
    /// Evaluations that required review.
    pub require_review: u64,
    /// Evaluations that denied the plan.
    pub deny: u64,
    /// One roll-up of evaluations per acting principal (`human` / `agent`).
    pub by_principal: Vec<BriefPrincipalActivity>,
    /// Every ledger row in the window, newest first, each fully cited and
    /// labelled with its `kind` — evaluations and the rows the counters skip.
    pub decisions: Vec<BriefDecisionEntry>,
}

/// Per-principal evaluation counts inside [`BriefAgentActivitySection`].
/// Like the section's own counters, these count policy evaluations only.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefPrincipalActivity {
    pub principal: rocky_core::config::PolicyPrincipal,
    /// Policy evaluations by this principal in the window.
    pub total: u64,
    pub allow: u64,
    pub require_review: u64,
    pub deny: u64,
}

/// What kind of event a ledger row records, so a reader can tell a policy
/// evaluation from the other rows the policy-decision ledger holds.
///
/// Mirrors `rocky_core::state::DecisionKind`, the one classifier (#1957).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BriefDecisionKind {
    /// A policy gate evaluated a plan. `effect` is the policy verdict.
    Evaluation,
    /// A post-apply verification row. `effect` says whether the named checks
    /// passed; it is not a policy verdict.
    VerifyAfterCustody,
    /// An operator froze a scope. Recorded with `effect = deny`.
    Freeze,
    /// An operator lifted a freeze. Recorded with `effect = allow`.
    Unfreeze,
    /// A person approved a plan with `rocky review --approve`. Recorded with
    /// `effect = allow`; it is a sign-off, not a policy verdict.
    Approval,
}

impl From<rocky_core::state::DecisionKind> for BriefDecisionKind {
    fn from(kind: rocky_core::state::DecisionKind) -> Self {
        use rocky_core::state::DecisionKind;
        match kind {
            DecisionKind::Evaluation => BriefDecisionKind::Evaluation,
            DecisionKind::VerifyAfterCustody => BriefDecisionKind::VerifyAfterCustody,
            DecisionKind::Freeze => BriefDecisionKind::Freeze,
            DecisionKind::Unfreeze => BriefDecisionKind::Unfreeze,
            DecisionKind::Approval => BriefDecisionKind::Approval,
        }
    }
}

/// One recorded policy decision, cited for the digest.
///
/// `decision_ref` is the composite ledger key
/// (`"{timestamp}|{plan_id}|{model}"`) — the stable identity a governor drills
/// into via `rocky audit`. `plan_id` and `rule_id` are the other two
/// citations: which plan the decision governed and which `[[policy.rules]]`
/// entry won.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct BriefDecisionEntry {
    /// RFC 3339 timestamp when the decision was recorded.
    pub timestamp: String,
    /// Composite ledger key that uniquely identifies this decision.
    pub decision_ref: String,
    /// The plan the decision governed.
    pub plan_id: String,
    pub principal: rocky_core::config::PolicyPrincipal,
    pub capability: rocky_core::config::PolicyCapability,
    /// The model the decision was about.
    pub model: String,
    pub effect: rocky_core::config::PolicyEffect,
    /// What kind of row this is. Only `evaluation` rows carry a policy
    /// verdict in `effect`, and only they are counted by the agent-activity
    /// counters.
    pub kind: BriefDecisionKind,
    /// Index of the winning `[[policy.rules]]` entry, or `null` for the
    /// default posture.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule_id: Option<usize>,
    /// Human-readable explanation of how the effect was reached.
    pub reason: String,
}

/// Escalations section — `require_review` decisions still awaiting a human.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefEscalationsSection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub total: u64,
    /// How the queue is ordered. `"recency"` in v0; blast-radius ranking
    /// (CLL × classification × staleness) is a later phase.
    pub ranking: String,
    /// The pending decisions, ranked, each fully cited.
    pub pending: Vec<BriefDecisionEntry>,
}

/// Runs section — the run ledger rolled up by status.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefRunsSection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub total: u64,
    pub succeeded: u64,
    pub partial_failure: u64,
    pub failed: u64,
    /// Runs that did not fully succeed, newest first — the exception view.
    /// Each cites its `run_id`.
    pub attention: Vec<BriefRunEntry>,
}

/// A single run needing attention inside [`BriefRunsSection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefRunEntry {
    /// The run's identifier — the citation to drill in via `rocky replay`.
    pub run_id: String,
    pub status: String,
    pub trigger: String,
    pub started_at: String,
    pub finished_at: String,
    /// Models within the run that did not report `success`.
    pub failed_models: Vec<BriefFailedModel>,
}

/// A non-successful model execution inside a [`BriefRunEntry`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefFailedModel {
    pub model_name: String,
    pub status: String,
}

/// Drift section — schema drift recorded in the state store.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefDriftSection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Drift events in the window, newest first.
    pub events: Vec<BriefDriftEntry>,
}

/// A single schema-drift observation inside [`BriefDriftSection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefDriftEntry {
    pub timestamp: String,
    /// The DAG graph hash the change was observed against — the citation for
    /// this drift snapshot.
    pub graph_hash: String,
    /// Human-readable description of the change.
    pub change: String,
}

/// Freshness / SLO section, derived from recorded quality snapshots.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefFreshnessSection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Per-model freshness lag, worst first. Each cites its `run_id`.
    pub models: Vec<BriefFreshnessEntry>,
}

/// A single model's freshness reading inside [`BriefFreshnessSection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefFreshnessEntry {
    pub model_name: String,
    pub run_id: String,
    pub freshness_lag_seconds: u64,
    pub observed_at: String,
}

/// Quality / check section, derived from recorded quality snapshots.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefQualitySection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Per-model quality readings, newest first. Each cites its `run_id`.
    pub models: Vec<BriefQualityEntry>,
}

/// A single model's quality reading inside [`BriefQualitySection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefQualityEntry {
    pub model_name: String,
    pub run_id: String,
    pub observed_at: String,
    pub row_count: u64,
    /// The highest per-column null rate observed for the model, if any
    /// columns were profiled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_null_rate: Option<f64>,
}

/// Cost section — per-run cost re-derived over the window, plus budget burn.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefCostSection {
    pub availability: SectionAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The billed-warehouse adapter cost was computed against, if resolvable
    /// from `rocky.toml`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter_type: Option<String>,
    pub run_count: u64,
    /// Summed observed cost across the window. `null` when no run produced
    /// enough data to compute a cost (e.g. DuckDB, which has no billing).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cost_usd: Option<f64>,
    pub total_duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes_scanned: Option<u64>,
    /// Per-run cost in the window, priciest first. Each cites its `run_id`.
    pub per_run: Vec<BriefRunCost>,
    /// Budget-burn status against the configured per-run `[budget] max_usd`,
    /// when one is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget: Option<BriefBudgetStatus>,
}

/// Per-run cost inside [`BriefCostSection`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefRunCost {
    pub run_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_scanned: Option<u64>,
}

/// Budget-burn status against the configured per-run ceiling.
#[derive(Debug, Serialize, JsonSchema)]
pub struct BriefBudgetStatus {
    /// The configured `[budget] max_usd` per-run ceiling.
    pub max_usd_per_run: f64,
    /// How many runs in the window exceeded the ceiling.
    pub runs_over_budget: u64,
    /// The priciest run in the window (its citation), when a cost was
    /// computed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worst_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worst_run_cost_usd: Option<f64>,
}

/// JSON output for `rocky replay <run_id|latest>`.
///
/// Inspection-only surface over the state store's [`RunRecord`]: shows every
/// model that ran, with the SQL hash, row counts, bytes, and timings
/// captured at the time. Re-execution is the separate `rocky replay
/// --execute` surface ([`ReplayExecuteOutput`]), which re-runs recorded
/// models on an ephemeral engine and byte-compares to the recording.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReplayOutput {
    pub version: String,
    pub command: String,
    pub run_id: String,
    pub status: String,
    pub trigger: String,
    pub started_at: String,
    pub finished_at: String,
    pub config_hash: String,
    pub models: Vec<ReplayModelOutput>,
}

/// A single model execution inside a replayed run.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReplayModelOutput {
    pub model_name: String,
    pub status: String,
    pub started_at: String,
    pub finished_at: String,
    pub duration_ms: u64,
    pub sql_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_affected: Option<u64>,
    /// Adapter-reported bytes figure used for cost accounting. This is
    /// the *billing-relevant* number per adapter, not literal scan
    /// volume:
    ///
    /// - **BigQuery:** `totalBytesBilled` — includes the 10 MB
    ///   per-query minimum floor; matches the BigQuery console's
    ///   "Bytes billed" field, **not** "Bytes processed".
    /// - **Databricks:** when populated, byte count from the
    ///   statement-execution manifest (`total_byte_count`); `None`
    ///   today until the manifest plumbing lands.
    /// - **Snowflake:** `None` — deferred by design (QUERY_HISTORY
    ///   round-trip cost; Snowflake cost is duration × DBU, not
    ///   bytes-driven).
    /// - **DuckDB:** `None` — no billed-bytes concept.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_scanned: Option<u64>,
    /// Adapter-reported bytes-written figure. Currently `None` on
    /// every adapter — BigQuery doesn't expose a bytes-written figure
    /// for query jobs, and the Databricks / Snowflake paths haven't
    /// wired it yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_written: Option<u64>,
}

/// JSON output for `rocky replay --at <run_id> --check`.
///
/// Read-only replayability audit: classifies every model in a recorded run
/// as replayable or not, using only the state-store ledger — the model's
/// [`rocky_core::state::ProvenanceRecord`] (which embeds the canonical
/// `ModelIr`) and the content-addressed artifact rows. Nothing is executed
/// and the working tree is never read: the recording is the source of truth.
///
/// A model is `replayable` when its provenance record exists, its embedded
/// IR parses under the current engine, and every declared input resolves
/// from the ledger. The `nondeterministic` flag on each model is orthogonal
/// to the verdict — a nondeterministic model is still replayable, but a
/// future re-execution may legitimately diverge.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReplayCheckOutput {
    pub version: String,
    pub command: String,
    pub run_id: String,
    /// Recorded run status (`success`, `partial_failure`, ...).
    pub status: String,
    /// `true` iff every model in the run is replayable.
    pub replayable: bool,
    /// Total number of models considered (after any `--model` filter).
    pub model_count: usize,
    /// Number of those models classified replayable.
    pub replayable_count: usize,
    pub models: Vec<ReplayCheckModelOutput>,
}

/// Per-model replayability verdict inside a [`ReplayCheckOutput`].
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ReplayCheckModelOutput {
    pub model_name: String,
    /// `replayable` or `non_replayable`.
    pub verdict: String,
    /// Human-readable reasons the model is not replayable; empty when
    /// replayable.
    pub reasons: Vec<String>,
    /// Whether a provenance record was found for this `(run, model)`.
    pub has_provenance: bool,
    /// Whether the embedded canonical `ModelIr` deserialized under the
    /// current engine. `false` both when there is no provenance and when a
    /// provenance record's IR failed to parse (an IR forward-compat break).
    pub ir_parseable: bool,
    /// Static-scan non-determinism flag (via `rocky_sql::determinism`): the
    /// model's SQL contains a volatile construct (`now()`, `current_timestamp`,
    /// `random()`, an unresolved function, ...). Orthogonal to `verdict`.
    pub nondeterministic: bool,
    /// Match-strength label carried on the provenance record (`strong` or
    /// `heuristic`); `null` when no provenance was found.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proof_class: Option<String>,
    /// Per-input resolvability, one entry per declared upstream.
    pub inputs: Vec<ReplayCheckInputOutput>,
}

/// Resolvability of one declared upstream inside a
/// [`ReplayCheckModelOutput`].
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ReplayCheckInputOutput {
    /// Fully-qualified `catalog.schema.table` identity of the upstream.
    pub upstream_key: String,
    /// `content` (a recorded blake3 in the artifact ledger) or `watermark`
    /// (a freshness signal over a mutable source).
    pub kind: String,
    /// Whether this input resolves from the ledger for a deterministic replay.
    pub resolvable: bool,
    /// Why the input does not resolve; `null` when resolvable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// JSON output for `rocky replay --at <run_id> --execute [--verify]`.
///
/// Re-execution surface. Each model's recipe is reconstructed from its
/// recorded [`rocky_core::state::ProvenanceRecord`] — never the working tree —
/// re-executed, and its output artifact's blake3 re-derived. With `--verify`
/// that digest is compared against the recorded output hash and a per-model
/// verdict is emitted. Execution runs on an in-memory DuckDB engine by
/// default; with `--warehouse` it runs on the configured live warehouse
/// instead, materializing replayed outputs into an isolated replay schema
/// (see `replay_schema`) and encoding the recomputed artifact with the live
/// table's physical column mapping so the digest is directly comparable to
/// what the content-addressed writer recorded.
///
/// Two modes share this shape:
///
/// - `--model <m>` re-executes a single, *self-contained* recipe on a throwaway
///   engine. A recipe with recorded content upstreams is `non_replayable` in
///   this mode — resolving those inputs is the DAG mode below.
/// - no `--model` re-executes the *whole run* in topological order on one
///   shared engine, materializing each upstream's **replayed** output so a
///   downstream `SELECT` reads the replayed bytes (never the recorded
///   object-store bytes, never production). A downstream whose in-run upstream
///   could not be replayed is `non_replayable` (fail-closed cascade); an
///   upstream not produced by any model in this run, or a mutable-source
///   watermark, is likewise `non_replayable` rather than substituted.
///
/// No production identity is ever touched in either mode: the local path's
/// entire in-memory engine is an ephemeral replay namespace discarded after
/// the run, and the warehouse path writes only into the isolated
/// `replay_schema`, dropped after the run unless `--keep` is passed.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ReplayExecuteOutput {
    pub version: String,
    pub command: String,
    pub run_id: String,
    /// Recorded run status (`success`, `partial_failure`, ...).
    pub status: String,
    /// Whether `--verify` was requested (blake3 comparison performed).
    pub verified: bool,
    /// Total number of models considered (after any `--model` filter).
    pub model_count: usize,
    /// Number of models whose re-execution reproduced the recorded output
    /// byte-for-byte. Always `0` when `--verify` was not requested.
    pub bit_exact_count: usize,
    /// Isolated warehouse schema the replayed outputs were materialized
    /// into (`--warehouse` only; absent on the local re-execution path).
    /// Replay never writes to the production location of any recorded
    /// target — every replayed table lands in this namespace, one schema
    /// per catalog touched.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_schema: Option<String>,
    /// Whether the replay namespace was removed after the run
    /// (`--warehouse` only). `true` when no replay schema remains on the
    /// warehouse; `false` when `--keep` was passed or a drop failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_schema_dropped: Option<bool>,
    pub models: Vec<ReplayExecuteModelOutput>,
}

/// Per-model re-execution verdict inside a [`ReplayExecuteOutput`].
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ReplayExecuteModelOutput {
    pub model_name: String,
    /// The verdict for this model. One of:
    ///
    /// - `bit_exact` — re-execution reproduced the recorded output blake3
    ///   (reachable only through a successful re-execution whose digest
    ///   matched the recording);
    /// - `diverged` — re-execution succeeded but the blake3 differs (expected
    ///   when `nondeterministic` is set; a genuine reproducibility gap
    ///   otherwise);
    /// - `executed` — re-executed without `--verify`, so no comparison was
    ///   made;
    /// - `non_replayable` — the recording alone was insufficient to
    ///   re-execute the model (see `reasons`).
    ///
    /// A `value_equal_order_diff` verdict is reserved for a later
    /// order-insensitive refinement; v1 compares the raw blake3 only, so a
    /// row-order difference reports `diverged` (over-sensitivity fails safe).
    pub verdict: String,
    /// Static-scan non-determinism flag (via `rocky_sql::determinism`). When
    /// `true`, a `diverged` verdict is expected rather than a failure.
    pub nondeterministic: bool,
    /// The recorded output blake3 carried on the provenance record; `null`
    /// when the record held no output hash.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recorded_hash: Option<String>,
    /// The blake3 re-derived by this replay execution; `null` when the recipe
    /// was not executed (a `non_replayable` verdict).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub computed_hash: Option<String>,
    /// Rows produced by the re-execution; `null` when not executed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    /// Human-readable reasons for a `non_replayable` verdict, or a note on an
    /// expected `diverged`; empty on a clean `bit_exact`.
    pub reasons: Vec<String>,
}

/// JSON output for `rocky gc --derivable --dry-run`.
///
/// A read-only inventory of Rocky-managed content-addressed artifacts whose
/// recorded recipe makes them reclamation candidates — *derivable*. Nothing
/// is deleted or planned for deletion: this surface is inventory-only, so the
/// whole product is the report.
///
/// `derivable` is an eligibility verdict, not a rebuild guarantee. It states
/// that a recipe was recorded and bound to this artifact's bytes — not that
/// `rocky restore` can rebuild them. Restore covers a narrower set (recipes
/// that read no recorded upstreams; see [`Self::notes`]), so an artifact can
/// be `derivable` here and still have no working recovery route today.
///
/// The candidate universe is the content-addressed artifact ledger, grouped
/// by content hash (each distinct hash is one physical artifact; managed
/// bytes count each hash once). An artifact is `derivable` only when **all
/// six** eligibility checks hold — recipe recorded, recipe bound to this
/// artifact's output hash, replayable, unreferenced, policy allows, past the
/// age threshold. Every check fails closed (any doubt keeps the artifact
/// non-derivable) and is reported per candidate, so each verdict is auditable
/// rather than asserted.
///
/// Scope caveat surfaced in [`Self::notes`]: refcounts see *Rocky's* pointers
/// only. A warehouse-side reference Rocky never recorded (a BI extract, a
/// notebook `SELECT INTO`) is invisible here; the age threshold is the
/// mitigation, and this release measures written-age, not read-recency.
#[derive(Debug, Serialize, JsonSchema)]
pub struct GcReportOutput {
    pub version: String,
    pub command: String,
    /// Total physical bytes of Rocky-managed artifacts, counting each
    /// distinct content hash once.
    pub managed_bytes: u64,
    /// Physical bytes of the derivable subset (distinct content hashes whose
    /// six checks all pass).
    pub derivable_bytes: u64,
    /// [`Self::derivable_bytes`] as a percentage of [`Self::managed_bytes`];
    /// `null` when there are no managed bytes (nothing to divide by).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub derivable_pct: Option<f64>,
    /// Number of distinct content hashes considered.
    pub artifact_count: usize,
    /// How many of those are derivable.
    pub derivable_count: usize,
    /// Whether read-activity tracking backed the age/activity check. Always
    /// `false` in this release: the age check is written-age only (see
    /// [`GcCheckOutput`]), stated conservatively rather than inferred.
    pub read_tracking_available: bool,
    /// The minimum written-age (in days) an artifact must reach to pass the
    /// age/activity check.
    pub min_age_days: i64,
    /// Report-wide caveats an operator must read before trusting the numbers
    /// (Rocky-external references, estimate labeling, unwired policy plane).
    pub notes: Vec<String>,
    /// One entry per distinct content hash, newest write first.
    pub candidates: Vec<GcCandidateOutput>,
}

/// One reclamation candidate inside a [`GcReportOutput`] — a single
/// content-addressed artifact (identified by its content hash) with its six
/// printed eligibility checks.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct GcCandidateOutput {
    /// Model that produced the artifact.
    pub model_name: String,
    /// Run that produced it (joins to the provenance + execution records).
    pub run_id: String,
    /// Content hash (hex) of the artifact bytes — the reclamation unit.
    pub blake3_hash: String,
    /// Physical size of the artifact in bytes.
    pub size_bytes: u64,
    /// When the artifact was written (RFC 3339). Doubles as the conservative
    /// last-access proxy: Rocky has no read-tracking on this adapter, so
    /// write-time is the only defensible recency signal.
    pub written_at: String,
    /// How many ledger rows point at these bytes. `1` means Rocky holds a
    /// single reference (reclaimable on that axis); `> 1` means the bytes are
    /// shared (a branch or replayed run) and must never be evicted.
    pub refcount: u64,
    /// The recipe-identity key (hex) of the producing execution — the "what
    /// exact program produced this?" id. `null` when the producing execution
    /// predates recipe-identity capture; the provenance record still carries
    /// the canonical program.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_id: Option<String>,
    /// Input match-strength label carried on the provenance record (`strong`
    /// or `heuristic`); `null` when no provenance was found.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_proof_class: Option<String>,
    /// Estimated cost to rebuild the artifact via replay.
    pub rebuild_cost: GcRebuildCostOutput,
    /// `true` iff every one of [`Self::checks`] passed.
    pub derivable: bool,
    /// The six eligibility checks, each with its pass/fail and a
    /// human-readable justification. Order is stable:
    /// `recipe_recorded`, `recipe_produces_output`, `replayable`,
    /// `unreferenced`, `policy_allows`, `age_threshold`.
    pub checks: Vec<GcCheckOutput>,
}

/// One printed eligibility check inside a [`GcCandidateOutput`].
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct GcCheckOutput {
    /// Stable check id: `recipe_recorded`, `recipe_produces_output`,
    /// `replayable`, `unreferenced`, `policy_allows`, or `age_threshold`.
    pub check: String,
    /// Whether the check passed. A candidate is derivable only when all six
    /// are `true`.
    pub passed: bool,
    /// Why the check reached that verdict — the auditable justification.
    pub detail: String,
}

/// Estimated rebuild cost for a [`GcCandidateOutput`].
///
/// Derived from the *recorded* build's metrics via the same cost model
/// `rocky cost` uses — a replay re-runs the recipe, so its original
/// execution's duration and scanned bytes are the honest predictor. Always
/// an estimate ([`Self::estimated`] is always `true`), never a measured
/// rebuild.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct GcRebuildCostOutput {
    /// Always `true`: this figure is modeled from the recorded build, not
    /// measured by re-running it.
    pub estimated: bool,
    /// Duration of the recorded build in milliseconds — the wall-clock a
    /// replay would repeat.
    pub source_duration_ms: u64,
    /// Bytes scanned by the recorded build; `null` when the adapter didn't
    /// report a figure (mirrors [`rocky_core::state::ModelExecution::bytes_scanned`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_bytes_scanned: Option<u64>,
    /// Estimated USD to rebuild, priced by `compute_observed_cost_usd` over
    /// the recorded metrics; `null` when the config or adapter can't price it
    /// (no `rocky.toml`, or a non-billed adapter).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_usd: Option<f64>,
}

/// One artifact scheduled for eviction inside a persisted `rocky gc` plan
/// ([`GcPlan`]).
///
/// Captures the identity of a single derivable artifact — enough to (a)
/// re-locate its exact ledger row at apply time, (b) re-verify eligibility
/// against the live ledger, and (c) write a complete restore tombstone. The
/// recipe-identity triple is captured at plan time from the producing
/// execution.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct GcPlanEviction {
    /// Model that produced the artifact.
    pub model_name: String,
    /// Run that produced it — half of the provenance key a restore would
    /// replay from.
    pub run_id: String,
    /// Content hash (hex) of the artifact bytes — the eviction unit and the
    /// identity a restore would re-compute and compare against.
    pub blake3_hash: String,
    /// Object-store path of the artifact — the byte location a physical
    /// reclamation deletes and a restore would re-materialize to.
    pub file_path: String,
    /// Physical size of the artifact in bytes.
    pub size_bytes: u64,
    /// Delta commit version the artifact was attached to.
    pub commit_version: u64,
    /// When the artifact was written (RFC 3339).
    pub written_at: String,
    /// Recipe-identity hash of the producing execution; `null` for a
    /// pre-identity build.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_hash: Option<String>,
    /// Input-closure hash of the producing execution; `null` when unrecorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_hash: Option<String>,
    /// Input match-strength (`strong` / `heuristic`); `null` when unrecorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_proof_class: Option<String>,
    /// Environment hash of the producing execution; `null` when unrecorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_hash: Option<String>,
    /// Hash-scheme version of the producing execution; `null` when unrecorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_scheme: Option<String>,
}

/// The persisted payload of a `rocky gc --derivable` plan
/// ([`crate::plan_store::PlanKind::Gc`]).
///
/// Lists only the artifacts the derivability inventory proved are **derivable**
/// — every one passed all six fail-closed checks at plan time. Apply
/// re-verifies each against the live ledger before evicting, so this list is a
/// scoped proposal, never a blind delete order.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct GcPlan {
    /// Engine version that authored the plan.
    pub version: String,
    /// The minimum written-age (days) threshold the inventory applied.
    pub min_age_days: i64,
    /// Sum of [`GcPlanEviction::size_bytes`] across [`Self::evictions`].
    pub total_bytes: u64,
    /// The derivable artifacts proposed for eviction.
    pub evictions: Vec<GcPlanEviction>,
}

/// JSON output of `rocky gc --derivable` (plan mode — no `--dry-run`).
///
/// The plan has been written to the plan store; this reports its id and the
/// scoped proposal. Deletion is symmetric-caution gated: the operator must
/// `rocky review <plan-id> --approve` and then `rocky apply <plan-id>` — the
/// plan itself never deletes.
#[derive(Debug, Serialize, JsonSchema)]
pub struct GcPlanOutput {
    pub version: String,
    pub command: String,
    /// The persisted plan id — pass to `rocky review` then `rocky apply`.
    pub plan_id: String,
    /// Number of derivable artifacts proposed for eviction.
    pub eviction_count: usize,
    /// Total bytes proposed for reclamation.
    pub total_bytes: u64,
    /// Always `true`: a `gc` plan is unconditionally review-gated before apply.
    pub review_required: bool,
    /// Operator caveats (e.g. re-verification at apply, restore's narrower
    /// coverage, scope). Each eviction records a durable tombstone pointing at
    /// the recipe's provenance — the path `rocky restore <target>` *attempts* a
    /// hash-exact rebuild from, which succeeds only for a recipe that reads no
    /// recorded upstreams (a multi-input recipe is refused).
    pub notes: Vec<String>,
    /// The proposed evictions.
    pub evictions: Vec<GcPlanEviction>,
}

/// One artifact successfully evicted by `rocky apply <gc-plan>` — a tombstone
/// was recorded and the ledger row retired.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct GcEvictedOutput {
    pub model_name: String,
    pub run_id: String,
    pub blake3_hash: String,
    pub size_bytes: u64,
    /// Always `true` on this list — the durable restore tombstone was written
    /// atomically with the ledger-row retirement before anything else happened.
    pub tombstone_recorded: bool,
    /// Whether the bytes were physically deleted through the object-store
    /// adapter. **Currently always `false`:** physical reclamation is not
    /// implemented (it needs a protocol-aware VACUUM), so eviction is
    /// ledger-only and `[gc] physical_delete = true` is a hard error. The bytes
    /// stay in place; the durable tombstone records the recipe pointer a later
    /// `rocky restore` uses to *attempt* a rebuild (see `physical_status`).
    pub physical_reclaimed: bool,
    /// Human-readable physical-reclamation outcome. Since eviction is
    /// ledger-only, this is always `not attempted — physical reclamation is
    /// future protocol-aware VACUUM work; the tombstone + retired ledger row is
    /// the eviction of record`.
    pub physical_status: String,
}

/// One artifact `rocky apply <gc-plan>` **refused** to evict because it was no
/// longer derivable at apply time (the fail-closed re-verification caught
/// ledger drift since plan time — e.g. a new reference appeared).
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct GcRefusedOutput {
    pub model_name: String,
    pub run_id: String,
    pub blake3_hash: String,
    pub size_bytes: u64,
    /// Why the eviction was refused (the failing check summary).
    pub reason: String,
    /// The eligibility checks as re-evaluated at apply time, so the refusal is
    /// auditable rather than asserted.
    pub failed_checks: Vec<GcCheckOutput>,
}

/// JSON output of `rocky apply <gc-plan>`.
///
/// Reports the eviction outcome per planned artifact. Deletion is the highest
/// -stakes operation, so the output is exhaustive: what was evicted (with its
/// tombstone), what was refused (with the live failing checks), and what was
/// an idempotent no-op (already evicted by a prior apply).
#[derive(Debug, Serialize, JsonSchema)]
pub struct GcApplyOutput {
    pub version: String,
    pub command: String,
    pub plan_id: String,
    /// Artifacts evicted — tombstone written, ledger row retired.
    pub evicted: Vec<GcEvictedOutput>,
    /// Artifacts refused because they were no longer derivable at apply time.
    pub refused: Vec<GcRefusedOutput>,
    /// Content hashes of plan entries that were already absent from the ledger
    /// (a prior apply evicted them) — idempotent no-ops, not failures.
    pub already_evicted: Vec<String>,
    /// Total bytes evicted.
    pub bytes_evicted: u64,
    /// Total bytes refused.
    pub bytes_refused: u64,
    /// Count of evicted artifacts.
    pub evicted_count: usize,
    /// Count of refused artifacts.
    pub refused_count: usize,
    /// Operator caveats (e.g. eviction is ledger-only, restore's narrower
    /// coverage). Each eviction's tombstone records a durable pointer to the
    /// recipe's provenance — the path `rocky restore <target>` *attempts* a
    /// hash-exact rebuild from, which succeeds only for a recipe that reads no
    /// recorded upstreams (a multi-input recipe is refused).
    pub notes: Vec<String>,
}

/// One tombstoned artifact scheduled for restoration inside a persisted
/// `rocky restore` plan ([`RestorePlan`]).
///
/// Captures the tombstone's full identity — enough to (a) re-locate the exact
/// live tombstone at apply time (the plan is advisory; apply re-resolves
/// against the live custody ledger), and (b) report the restoration to the
/// reviewer. Identity is always the full `(run, model, path, hash)` tuple.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RestorePlanRestoration {
    /// Model that produced the evicted artifact.
    pub model_name: String,
    /// Run that produced it — half of the provenance key the restore replays
    /// from.
    pub run_id: String,
    /// Content hash (hex) of the evicted bytes — the identity the restore
    /// re-computes and asserts equality against **before any write**.
    pub blake3_hash: String,
    /// Object-store path the restore re-materializes to (the tombstoned
    /// location).
    pub file_path: String,
    /// Physical size of the evicted artifact in bytes.
    pub size_bytes: u64,
    /// Delta commit version the artifact was attached to, for correlation.
    pub commit_version: u64,
    /// When the artifact was evicted (RFC 3339) — with the hash, this is the
    /// tombstone's ledger key.
    pub evicted_at: String,
    /// The `rocky gc` plan that authorized the eviction (custody back-link).
    pub gc_plan_id: String,
    /// Recipe-identity hash captured on the tombstone; `null` when unrecorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_hash: Option<String>,
    /// Input-closure hash captured on the tombstone; `null` when unrecorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_hash: Option<String>,
    /// Input match-strength (`strong` / `heuristic`); `null` when unrecorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_proof_class: Option<String>,
}

/// The persisted payload of a `rocky restore <target>` plan
/// ([`crate::plan_store::PlanKind::Restore`]).
///
/// Names the tombstone(s) the target resolved to — unambiguously, or the plan
/// was never written. Apply re-resolves each against the live custody ledger
/// and refuses anything that no longer matches at full identity.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RestorePlan {
    /// Engine version that authored the plan.
    pub version: String,
    /// The user-supplied target the resolution matched (model name,
    /// `model@recipe-prefix`, or a content-hash prefix).
    pub target: String,
    /// The tombstoned artifacts to restore.
    pub restorations: Vec<RestorePlanRestoration>,
}

/// JSON output of `rocky restore <target>` (plan mode).
///
/// The plan has been written to the plan store; this reports its id and the
/// resolved tombstone(s). Restoration is symmetric-caution gated like gc: the
/// operator must `rocky review <plan-id> --approve` and then
/// `rocky apply <plan-id>` — the plan itself writes nothing.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RestorePlanOutput {
    pub version: String,
    pub command: String,
    /// The persisted plan id — pass to `rocky review` then `rocky apply`.
    pub plan_id: String,
    /// The user-supplied target the resolution matched.
    pub target: String,
    /// Number of tombstoned artifacts the plan restores.
    pub restoration_count: usize,
    /// Total tombstoned bytes the plan restores.
    pub total_bytes: u64,
    /// Always `true`: a restore plan is unconditionally review-gated.
    pub review_required: bool,
    /// Operator caveats (re-derivation source, hash-exactness gate,
    /// no-overwrite rule).
    pub notes: Vec<String>,
    /// The resolved restorations.
    pub restorations: Vec<RestorePlanRestoration>,
}

/// One artifact successfully restored by `rocky apply <restore-plan>` — the
/// recomputed blake3 matched the tombstoned hash, the bytes are present at the
/// tombstoned path, and the ledger row was reinstated.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct RestoredOutput {
    pub model_name: String,
    pub run_id: String,
    pub blake3_hash: String,
    pub file_path: String,
    pub size_bytes: u64,
    /// Always `true` on this list: the rebuilt bytes' blake3 equalled the
    /// tombstoned hash **before** any write became visible.
    pub hash_verified: bool,
    /// `true` when the restore physically wrote the rebuilt bytes to the
    /// tombstoned path; `false` when verified bytes were already present
    /// there (an idempotent "already present, verified" restore — the ledger
    /// row was still reinstated if missing).
    pub bytes_written: bool,
    /// Human-readable restoration outcome.
    pub status: String,
}

/// One artifact `rocky apply <restore-plan>` **refused** to restore: the
/// ledger row was NOT reinstated (no restore of record). Most refusals are
/// pre-write — a fail-closed verification caught a mismatch before anything was
/// written — but a refusal can also follow a successful, hash-verified
/// content-addressed write whose atomic ledger reinstatement then lost a race.
/// In that case the verified bytes are already at the tombstoned path and are
/// safe to reuse on a re-run (the re-apply verifies and completes idempotently).
/// A refusal therefore guarantees only that the ledger was not changed, not
/// that nothing was written.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct RestoreRefusedOutput {
    pub model_name: String,
    pub run_id: String,
    pub blake3_hash: String,
    pub size_bytes: u64,
    /// Why the restoration was refused. A recomputed-hash mismatch is
    /// surfaced honestly — it means the tombstone's rebuild claim failed,
    /// which is itself a finding, never papered over.
    pub reason: String,
}

/// JSON output of `rocky apply <restore-plan>`.
///
/// Reports the restoration outcome per planned tombstone: restored (rebuilt
/// hash-exact, or verified already-present), refused (with the exact
/// fail-closed reason), or already restored (idempotent no-op verified
/// against the live bytes).
#[derive(Debug, Serialize, JsonSchema)]
pub struct RestoreApplyOutput {
    pub version: String,
    pub command: String,
    pub plan_id: String,
    /// Artifacts restored — hash-verified bytes at the tombstoned path and a
    /// reinstated ledger row.
    pub restored: Vec<RestoredOutput>,
    /// Artifacts refused by a fail-closed guard; the ledger was not reinstated
    /// for them. Usually pre-write, but verified content-addressed bytes may
    /// already be on disk (a lost ledger-reinstatement race) and are safe to
    /// reuse on re-apply — a refusal means the ledger was not changed, not that
    /// nothing was written.
    pub refused: Vec<RestoreRefusedOutput>,
    /// Content hashes of plan entries whose tombstone was already consumed by
    /// a prior restore and whose live bytes re-verified — idempotent no-ops.
    pub already_restored: Vec<String>,
    /// Count of restored artifacts.
    pub restored_count: usize,
    /// Count of refused artifacts.
    pub refused_count: usize,
    /// Total bytes restored (including verified-already-present bytes).
    pub bytes_restored: u64,
    /// Operator caveats (re-derivation engine, verification order, overwrite
    /// rule).
    pub notes: Vec<String>,
}

/// JSON output for `rocky trace <run_id|latest>`.
///
/// Sibling to [`ReplayOutput`] but with offset-relative timings so
/// downstream consumers (Dagster asset Gantt, custom dashboards) can
/// render the run as a timeline without re-deriving the run start.
#[derive(Debug, Serialize, JsonSchema)]
pub struct TraceOutput {
    pub version: String,
    pub command: String,
    pub run_id: String,
    pub status: String,
    pub trigger: String,
    pub started_at: String,
    pub finished_at: String,
    pub run_duration_ms: u64,
    /// Number of concurrent lanes the scheduler used during this run.
    /// `1` for fully sequential pipelines, `>1` when the DAG had
    /// independent models that the executor materialized in parallel.
    pub lane_count: usize,
    pub models: Vec<TraceModelEntry>,
}

/// One model execution entry inside [`TraceOutput`]. `start_offset_ms`
/// is the wall-clock offset from the run start; `lane` identifies the
/// concurrency lane for Gantt rendering (entries on the same lane
/// never overlap in time).
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct TraceModelEntry {
    pub model_name: String,
    pub status: String,
    pub start_offset_ms: i64,
    pub duration_ms: u64,
    pub sql_hash: String,
    /// Greedy first-fit concurrency lane. Populated by the renderer;
    /// deserializing clients don't need to supply it.
    #[serde(default)]
    pub lane: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_affected: Option<u64>,
    /// Adapter-reported bytes figure used for cost accounting. This is
    /// the *billing-relevant* number per adapter, not literal scan
    /// volume:
    ///
    /// - **BigQuery:** `totalBytesBilled` — includes the 10 MB
    ///   per-query minimum floor; matches the BigQuery console's
    ///   "Bytes billed" field, **not** "Bytes processed".
    /// - **Databricks:** when populated, byte count from the
    ///   statement-execution manifest (`total_byte_count`); `None`
    ///   today until the manifest plumbing lands.
    /// - **Snowflake:** `None` — deferred by design (QUERY_HISTORY
    ///   round-trip cost; Snowflake cost is duration × DBU, not
    ///   bytes-driven).
    /// - **DuckDB:** `None` — no billed-bytes concept.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_scanned: Option<u64>,
    /// Adapter-reported bytes-written figure. Currently `None` on
    /// every adapter — BigQuery doesn't expose a bytes-written figure
    /// for query jobs, and the Databricks / Snowflake paths haven't
    /// wired it yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_written: Option<u64>,
    /// The recipe-identity triple recorded for this execution, when
    /// present. See [`RecipeIdentityView`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipe_identity: Option<RecipeIdentityView>,
}

/// JSON output for `rocky cost <run_id|latest>`.
///
/// Historical per-run cost attribution read from the embedded state
/// store's [`rocky_core::state::RunRecord`]. Re-derives per-model cost
/// via [`rocky_core::cost::compute_observed_cost_usd`] — the same
/// formula [`RunOutput::populate_cost_summary`] applies at the end of
/// a live run. The per-model and per-run totals make the "what did my
/// last run cost?" question answerable from the recorded run alone,
/// without re-materialising tables.
///
/// # Adapter type resolution
///
/// The `RunRecord` only carries `config_hash`, not the adapter type.
/// The command loads `rocky.toml` to resolve the billed-warehouse type.
/// When the config can't be loaded (working-dir mismatch, missing file,
/// parse error), the output degrades gracefully: `adapter_type` stays
/// `None` and `cost_usd` is `None` on every model, but durations and
/// byte counts are still populated from the stored record.
///
/// # BigQuery note
///
/// Because [`rocky_core::state::ModelExecution::bytes_scanned`] is
/// persisted, this command can return a real cost figure for BigQuery
/// runs even though the live `rocky run` path currently reports
/// `cost_usd: None` for BQ (adapter bytes-scanned plumbing is a
/// follow-up).
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct CostOutput {
    pub version: String,
    pub command: String,
    pub run_id: String,
    pub status: String,
    pub trigger: String,
    pub started_at: String,
    pub finished_at: String,
    pub duration_ms: u64,
    /// Adapter type the cost formula was parameterised against, for
    /// audit. Mirrors `AdapterConfig.type`. `None` when the config
    /// couldn't be loaded or the adapter isn't a billed warehouse.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter_type: Option<String>,
    /// Sum of every per-model `cost_usd` that produced a number.
    /// `None` when no model produced a cost.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cost_usd: Option<f64>,
    /// Wall-clock time summed across every model execution.
    pub total_duration_ms: u64,
    /// Sum of per-model `bytes_scanned`. `None` when no model reported
    /// bytes scanned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes_scanned: Option<u64>,
    /// Sum of per-model `bytes_written`. `None` when no model reported
    /// bytes written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes_written: Option<u64>,
    pub per_model: Vec<PerModelCostHistorical>,
    /// Grouped cost rollup, present only when `--by <dimension>` is
    /// passed. `--by model` produces one group per model; `--by tenant`
    /// produces one group per tenant (models with no recorded tenant
    /// land in an `"<unattributed>"` bucket). `None` (and omitted from
    /// JSON) for a plain `rocky cost` invocation, so the default output
    /// shape is unchanged. `per_model` is always present regardless of
    /// grouping.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub groups: Option<Vec<CostGroup>>,
    /// Where the reported run wrote (#2201). `rocky cost latest` reports the
    /// newest production run: shadow and branch runs are skipped, and a run
    /// recorded before runs carried a scope is eligible and reads
    /// `unrecorded` here. An explicit run id reports that run, whatever its
    /// scope.
    #[serde(default)]
    pub run_scope: RunScopeKind,
}

/// One grouped row in [`CostOutput::groups`], emitted when `rocky cost`
/// is run with `--by <dimension>`.
///
/// Each group sums the per-model figures of the executions that share the
/// grouping key (a tenant, or a model name). The cost roll-up uses the
/// same `compute_observed_cost_usd` figures as [`PerModelCostHistorical`],
/// so a `--by tenant` total equals the sum of its members' `cost_usd`.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct CostGroup {
    /// Dimension the grouping was performed on: `"tenant"` or `"model"`.
    pub dimension: String,
    /// The grouping key's value — the tenant name, the model name, or
    /// the literal `"<unattributed>"` for the `--by tenant` bucket that
    /// collects executions with no recorded tenant.
    pub key: String,
    /// Number of model executions rolled into this group.
    pub model_count: u64,
    /// Sum of every member's `cost_usd` that produced a number. `None`
    /// when no member produced a cost.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cost_usd: Option<f64>,
    /// Wall-clock time summed across the group's member executions.
    pub total_duration_ms: u64,
    /// Sum of the group's member `bytes_scanned`. `None` when no member
    /// reported bytes scanned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes_scanned: Option<u64>,
    /// Sum of the group's member `bytes_written`. `None` when no member
    /// reported bytes written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes_written: Option<u64>,
}

/// A unit a monthly cost figure is counted in. Units are never added to each
/// other, and the two storage bases are never added together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CostUnit {
    // Milliseconds of model wall-clock time.
    ComputeMs,
    // Byte-hours of stored data, measured as the summed size of data files.
    StorageByteHoursDataFiles,
    // Byte-hours of stored data, measured as allocated storage blocks (an
    // estimate).
    StorageByteHoursAllocatedBlocks,
    // Bytes moved out of the warehouse's region, as an adapter reported
    // them. No adapter reports it yet, so this unit does not appear today.
    EgressBytes,
    // AI input tokens recorded in this state store, as the provider
    // reported them.
    AiInputTokens,
    // AI output tokens recorded in this state store, as the provider
    // reported them.
    AiOutputTokens,
}

impl From<rocky_core::cost_split::Unit> for CostUnit {
    fn from(unit: rocky_core::cost_split::Unit) -> Self {
        use rocky_core::cost_split::Unit;
        match unit {
            Unit::ComputeMs => Self::ComputeMs,
            Unit::StorageDataFiles => Self::StorageByteHoursDataFiles,
            Unit::StorageAllocatedBlocks => Self::StorageByteHoursAllocatedBlocks,
            Unit::EgressBytes => Self::EgressBytes,
            Unit::AiInputTokens => Self::AiInputTokens,
            Unit::AiOutputTokens => Self::AiOutputTokens,
        }
    }
}

/// How a table version's cost was split across the models that read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CostSplitBasis {
    // Exact bytes read. Reserved: nothing records it yet.
    Bytes,
    // Estimated bytes read: rows scanned times the width of the projected
    // columns.
    EstimatedBytes,
    // Rows scanned, with no weight for how wide a row is.
    RowsScannedUnweighted,
    // Nothing usable was measured. The owner keeps the cost; an unowned
    // table's cost goes to `unallocated`.
    OwnerPays,
}

impl From<rocky_core::cost_split::SplitBasis> for CostSplitBasis {
    fn from(basis: rocky_core::cost_split::SplitBasis) -> Self {
        use rocky_core::cost_split::SplitBasis;
        match basis {
            SplitBasis::Bytes => Self::Bytes,
            SplitBasis::EstimatedBytes => Self::EstimatedBytes,
            SplitBasis::RowsScannedUnweighted => Self::RowsScannedUnweighted,
            SplitBasis::OwnerPays => Self::OwnerPays,
        }
    }
}

/// A whole-number amount in one [`CostUnit`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct CostAmount {
    pub unit: CostUnit,
    /// Whole units: milliseconds, byte-hours rounded down per interval,
    /// bytes, or tokens.
    pub amount: u64,
}

/// What a product paid for one table it reads, in one unit.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AllocatedUpstreamCost {
    /// The model whose table was read.
    pub table: String,
    pub unit: CostUnit,
    pub basis: CostSplitBasis,
    /// What this product was charged.
    pub amount: u64,
    /// The whole cost that was split, so `amount / of_total` is the share.
    pub of_total: u64,
    /// The scan was so small that the proportions say little.
    pub low_confidence: bool,
    /// The table has not been rebuilt since, in a month that is not over:
    /// a later reader can still change this share.
    pub provisional: bool,
}

/// A share of an owned table's cost that a reader did not pay.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SharedNotChargedCost {
    /// The owned model whose table was read.
    pub table: String,
    /// The model that read it.
    pub reader: String,
    pub unit: CostUnit,
    pub basis: CostSplitBasis,
    /// The reader's share. It stays with the table's owner.
    pub amount: u64,
}

/// One product's month inside [`ProductMonthCostOutput`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProductMonthCost {
    pub product: String,
    /// The model the product owns.
    pub output_model: String,
    /// What the product's own executions cost, before any split. A memo for
    /// reading `kept` beside it: it is never summed and is not part of the
    /// invariant.
    pub built: Vec<CostAmount>,
    /// The part of `built` the product still pays after other products pay
    /// for what they read.
    pub kept: Vec<CostAmount>,
    /// The part of `kept` that came back from readers outside every product.
    pub owner_residual: Vec<CostAmount>,
    /// What the product pays for tables it reads.
    pub allocated_upstream: Vec<AllocatedUpstreamCost>,
    /// Shares of the product's tables that readers did not pay.
    pub shared_not_charged: Vec<SharedNotChargedCost>,
    /// What the product is charged: `kept` plus `allocated_upstream`.
    pub charged: Vec<CostAmount>,
    /// `charged` in USD, priced only from prices set in `[cost]`. Present
    /// only when `money_status` is `priced`. It covers compute, storage,
    /// egress when an adapter reported it this month, and AI tokens when
    /// this state store recorded calls this month and recorded the whole
    /// month. A figure whose part is `not_measured` or (for AI tokens)
    /// `partial` is not in it.
    pub money: Option<f64>,
    /// Why `money` is or is not present.
    pub money_status: MoneyStatus,
    /// `charged` priced one figure at a time.
    pub money_parts: Vec<MoneyPart>,
    /// The product's `[product_budget.<name>]` checked against `charged`, as
    /// of this report. Absent when the product has no budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<ProductBudgetStatus>,
    /// Each time this month the product went over its budget, in run order.
    /// Found by checking the budget again after each production run of the
    /// month. A product that goes over, back under and over again has two
    /// events. An event is never withdrawn, even when a later run moves the
    /// product back under. Empty (and omitted) when there was none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub breach_events: Vec<ProductBudgetBreachEvent>,
    /// Why `breach_events` was not computed, when it was not: replaying the
    /// month would split more executions than the report allows (the reason
    /// gives the runs, the executions and the cap). `budget` is still
    /// checked. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breach_events_skipped: Option<String>,
}

/// The verdict of a monthly product budget, or of one of its limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProductBudgetVerdict {
    // Every limit was checked and none is exceeded.
    InBudget,
    // At least one limit is exceeded.
    Breached,
    // A limit could not be checked: run history does not cover the month,
    // `max_usd` has no price, or the figure a limit tests was not measured.
    // Never read as in budget.
    NotEvaluated,
}

/// Which `[product_budget.<name>]` limit a [`ProductBudgetCheck`] tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProductBudgetLimitType {
    // Charged model time, in hours.
    MaxComputeHours,
    // Charged stored data, in GB-months (1 GB = 2^30 bytes), one storage
    // basis at a time.
    MaxStorageGbMonth,
    // Charged USD, priced from `[cost]`.
    MaxUsd,
}

impl ProductBudgetLimitType {
    /// The config key, also the `limit_type` of the `on_budget_breach` hook.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MaxComputeHours => "max_compute_hours",
            Self::MaxStorageGbMonth => "max_storage_gb_month",
            Self::MaxUsd => "max_usd",
        }
    }
}

/// One limit of a product budget, checked against the product's charge.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ProductBudgetCheck {
    pub limit_type: ProductBudgetLimitType,
    /// For `max_storage_gb_month`, the storage basis checked. Absent for the
    /// other limits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<CostUnit>,
    /// The configured limit.
    pub limit: f64,
    /// The month-to-date figure the limit tests. Absent when it is not known.
    pub actual: Option<f64>,
    /// `breached` when `actual` is greater than `limit`. Equal is in budget.
    pub verdict: ProductBudgetVerdict,
    /// Why the limit is `not_evaluated`. On a `max_usd` limit that is
    /// `breached` from the priced figures alone (`actual` is then that
    /// floor), what the figure leaves out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A product's monthly budget, checked once.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ProductBudgetStatus {
    /// `breached` when any limit is breached. Otherwise `not_evaluated`
    /// when any limit could not be checked, or when run history does not
    /// cover the month (then always). Otherwise `in_budget`.
    pub verdict: ProductBudgetVerdict,
    /// What a breach does. Only `warn`: the run's exit code does not change.
    pub on_breach: rocky_core::config::ProductBudgetBreachAction,
    /// One check per limit set (two for `max_storage_gb_month` when both
    /// storage bases were measured).
    pub checks: Vec<ProductBudgetCheck>,
    /// Why the budget as a whole is `not_evaluated`, when it is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
}

/// One time a product went over its monthly budget.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ProductBudgetBreachEvent {
    /// The production run after which the product was first over.
    pub run_id: String,
    /// When that run finished (RFC 3339). The budget was checked as of then.
    pub at: String,
    /// The limits that were exceeded at that run.
    pub breached: Vec<ProductBudgetCheck>,
}

/// One product budget checked at the end of a `rocky run`, on
/// [`RunOutput::product_budgets`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunProductBudget {
    pub product: String,
    /// The month checked, `YYYY-MM`, in the project's `[schedule].timezone`.
    pub month: String,
    /// The budget as of the end of this run.
    pub budget: ProductBudgetStatus,
    /// Present when this run is the one that moved the product over its
    /// budget. The `on_budget_breach` hook fired once for each limit in it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breach_event: Option<ProductBudgetBreachEvent>,
}

/// One product's current month, on `rocky product status`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProductCostMonth {
    /// The month, `YYYY-MM`, in `timezone`.
    pub month: String,
    /// The project's `[schedule].timezone`.
    pub timezone: String,
    /// The instant the month was computed (RFC 3339).
    pub as_of: String,
    /// Whether run history reaches back far enough to cover the month.
    pub history_complete: bool,
    /// The product's row from `rocky cost --month <month> --by product`.
    pub cost: ProductMonthCost,
}

/// Whether a money figure in the monthly report could be computed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MoneyStatus {
    // Every measured figure has a price set in `[cost]`. A figure whose
    // amount is 0 costs $0 with or without a price.
    Priced,
    // A measured figure has no price in `[cost]`. Rocky's shipped default
    // prices are never used here.
    NoPrice,
    // Rocky did not measure this figure this month. It is unknown, not $0.
    NotMeasured,
    // Run history does not cover the whole month, so the amounts are
    // partial and no money is shown for them. On the `ai_tokens` part
    // alone: the state store started recording AI calls after the month
    // began, so calls before that are unknown; the part is left out of
    // the total.
    Partial,
}

/// What a [`MoneyPart`] prices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MoneyFigure {
    // `compute_ms`, priced by `compute_cost_per_machine_hour`.
    Compute,
    // `storage_byte_hours_data_files`, priced by `storage_cost_per_gb_month`.
    StorageDataFiles,
    // `storage_byte_hours_allocated_blocks`, priced by
    // `storage_cost_per_gb_month`.
    StorageAllocatedBlocks,
    // `egress_bytes`, priced by `cross_region_transfer_cost_per_gb`
    // (1 GB = 2^30 bytes). `not_measured` when no production execution in
    // the month reported egress, which is every month today: no adapter
    // reports it yet.
    Egress,
    // `ai_input_tokens` plus `ai_output_tokens`, priced by
    // `ai_cost_per_million_tokens`, one blended price for input and output.
    // Covers the calls recorded in this state store only: developer spend,
    // with no production scope. `not_measured` when the month has no
    // recorded call with token counts.
    AiTokens,
}

/// One figure of a monthly money total.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct MoneyPart {
    pub figure: MoneyFigure,
    pub status: MoneyStatus,
    /// USD. Present only when `status` is `priced`.
    pub usd: Option<f64>,
}

/// Executions the monthly report could not measure. Counts, never amounts.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct CostNotMeasured {
    /// Production executions that failed and recorded no time; their compute
    /// is lost. One that wrote its table is still a version.
    pub failed_executions: u64,
    /// Tables whose storage before their first measurement this month is
    /// unknown, because run history does not reach back far enough.
    pub storage_unknown_tables: u64,
    /// Distinct table names (lowercased, as the read named them, so `c.s.t`
    /// and `s.t` count twice). A name is counted when at least one read of it
    /// this month
    /// found no earlier recorded build: a source Rocky does not build, a
    /// table that matches two models, or a table built before the history
    /// Rocky keeps or before the reader began. The same name can also be
    /// charged for later reads. The cost of an unlinked read is not split.
    pub unattributed_read_tables: u64,
    /// Production executions this month that reported no egress, counted
    /// only when at least one execution did report it (then the egress
    /// figure is a floor). Zero when none reported: egress is then not
    /// measured at all.
    #[serde(default)]
    pub egress_unreported_executions: u64,
    /// AI calls this month whose response did not report both token
    /// counts. They add nothing to the AI amounts.
    #[serde(default)]
    pub ai_calls_without_usage: u64,
    /// AI usage records the state store could not read: spool lines that did
    /// not parse (dropped when the spool was drained, or skipped now) and
    /// table rows it could not decode. Their tokens are in no AI amount, so
    /// the AI figure is a floor when this is above zero.
    #[serde(default)]
    pub ai_records_dropped: u64,
}

/// `rocky cost --month YYYY-MM --by product`: one month of production cost,
/// split across data products, in physical units, with money in USD where
/// `[cost]` sets a price.
///
/// For every unit, `sum(charged) + unallocated` equals `measured_total`,
/// exactly, AI tokens included. Shadow and branch spend (`shadow_branch`)
/// and `not_measured` sit outside that equation. An AI call about a model a
/// product owns is charged to that product; every other call is
/// `unallocated`. Money is priced from each figure on its own,
/// so the money figures are floating point and are not claimed to add up
/// to the cent.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProductMonthCostOutput {
    pub version: String,
    /// `"cost_by_product"`.
    pub command: String,
    /// The month, `YYYY-MM`, in `timezone`.
    pub month: String,
    /// The IANA time zone the month is cut in: the project's
    /// `[schedule].timezone`.
    pub timezone: String,
    /// First instant of the month, UTC (RFC 3339).
    pub month_start: String,
    /// First instant of the next month, UTC (RFC 3339).
    pub month_end: String,
    /// The instant the report was computed. Storage accrues to the earlier
    /// of this and `month_end`.
    pub as_of: String,
    /// Whether run history reaches back far enough to cover the month. When
    /// false, state retention may have swept runs the month needs, and
    /// every figure is partial.
    pub history_complete: bool,
    /// One entry per product that owns a model, sorted by name.
    pub products: Vec<ProductMonthCost>,
    /// Cost of tables no product owns that no measured reader took.
    pub unallocated: Vec<CostAmount>,
    /// Shadow and branch compute, and egress where reported. Real spend,
    /// but not production.
    pub shadow_branch: Vec<CostAmount>,
    /// Everything measured in production this month.
    pub measured_total: Vec<CostAmount>,
    /// `measured_total` in USD. Present only when
    /// `measured_total_money_status` is `priced`.
    pub measured_total_money: Option<f64>,
    pub measured_total_money_status: MoneyStatus,
    pub measured_total_money_parts: Vec<MoneyPart>,
    /// `unallocated` in USD. Present only when `unallocated_money_status`
    /// is `priced`.
    pub unallocated_money: Option<f64>,
    pub unallocated_money_status: MoneyStatus,
    pub unallocated_money_parts: Vec<MoneyPart>,
    pub not_measured: CostNotMeasured,
    /// Things that make the report less complete than it looks: a product
    /// spec that did not load, a model graph that could not be read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// A single model's cost attribution inside [`CostOutput`].
///
/// Distinct from [`ModelCostEntry`] (which lives on
/// [`RunCostSummary`]) because the historical surface carries the
/// richer fields the state store actually persists: model name (not
/// asset-key vector), row/byte counts, and the recorded per-model
/// status.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct PerModelCostHistorical {
    pub model_name: String,
    /// Tenant this execution was attributed to, read back from the
    /// persisted `rocky_core::state::ModelExecution::tenant`. Present
    /// only for replication executions whose source schema declared a
    /// `{tenant}` component; `None` (and omitted from JSON) otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    pub status: String,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_affected: Option<u64>,
    /// Adapter-reported bytes figure used for cost accounting. This is
    /// the *billing-relevant* number per adapter, not literal scan
    /// volume:
    ///
    /// - **BigQuery:** `totalBytesBilled` — includes the 10 MB
    ///   per-query minimum floor; matches the BigQuery console's
    ///   "Bytes billed" field, **not** "Bytes processed".
    /// - **Databricks:** when populated, byte count from the
    ///   statement-execution manifest (`total_byte_count`); `None`
    ///   today until the manifest plumbing lands.
    /// - **Snowflake:** `None` — deferred by design (QUERY_HISTORY
    ///   round-trip cost; Snowflake cost is duration × DBU, not
    ///   bytes-driven).
    /// - **DuckDB:** `None` — no billed-bytes concept.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_scanned: Option<u64>,
    /// Adapter-reported bytes-written figure. Currently `None` on
    /// every adapter — BigQuery doesn't expose a bytes-written figure
    /// for query jobs, and the Databricks / Snowflake paths haven't
    /// wired it yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_written: Option<u64>,
    /// Observed cost for this execution. `None` when the adapter
    /// isn't a billed warehouse, the config couldn't be loaded, or
    /// the formula inputs were unavailable (e.g. BigQuery without
    /// `bytes_scanned`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// The bytes the model's output table stored right after this
    /// execution wrote it, read back from the persisted
    /// `rocky_core::state::ModelExecution::stored_bytes`. Read
    /// `stored_bytes_basis` to tell an exact figure from an estimate.
    ///
    /// `None` (and omitted from JSON) means unknown: a view, a
    /// replicated table, a `time_interval` partition, an adapter that
    /// cannot measure it (every adapter except DuckDB today), an
    /// in-memory DuckDB database, a failed measurement, or a run
    /// recorded before this field existed. There is no run total: the
    /// bases differ, so a sum would mix exact and estimated figures.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
    /// How `stored_bytes` was measured: `data_files` (exact Parquet
    /// data-file bytes, content-addressed outputs) or `allocated_blocks`
    /// (an estimate: DuckDB storage blocks times the block size, which
    /// overstates a small table). Present exactly when `stored_bytes` is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes_basis: Option<rocky_core::state::StoredBytesBasis>,
    /// What the execution read from each upstream table, read back from the
    /// persisted `rocky_core::state::ModelExecution::upstream_reads`. It is a
    /// measurement, not a cost: `est_bytes` is an estimate from fixed-width
    /// column types, and nothing here splits an upstream's cost.
    ///
    /// Omitted when not measured: a non-DuckDB adapter, a shadow, branch or
    /// backfill run, a failed profile read, or a run recorded before this
    /// field existed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_reads: Option<rocky_core::state::UpstreamReads>,
}

// ---------------------------------------------------------------------------
// `rocky compliance` — governance compliance rollup
// ---------------------------------------------------------------------------

/// JSON output for `rocky compliance`.
///
/// A thin rollup over the project's governance config: classification sidecars
/// (`[classification]` per model) + project-level `[mask]` / `[mask.<env>]`
/// policy. Answers the question **"are all classified columns masked
/// wherever policy says they should be?"** without making any warehouse
/// calls — purely a static resolver over `rocky.toml` + model sidecars.
///
/// Consumers (CI gates, dagster) dispatch on the top-level `command` field
/// (`"compliance"`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ComplianceOutput {
    /// `CARGO_PKG_VERSION` at the time this payload was emitted.
    pub version: String,
    /// Always `"compliance"`. Consumers key dispatch off this field.
    pub command: String,
    /// Aggregate tallies over the full `per_column` / `exceptions` lists.
    pub summary: ComplianceSummary,
    /// One entry per `(model, column)` pair carrying a classification tag.
    /// When `--exceptions-only` is set, this list is filtered to only the
    /// pairs whose `envs` contain at least one exception.
    pub per_column: Vec<ColumnClassificationStatus>,
    /// The unmasked-where-expected list. An exception fires when a
    /// classification tag has no resolved masking strategy **and** the tag
    /// is not on the project-level `[classifications] allow_unmasked`
    /// advisory list.
    pub exceptions: Vec<ComplianceException>,
}

/// Aggregate counters for a compliance report.
///
/// All three counters are over `(model, column, env)` triples — so a
/// single classified column evaluated across three envs contributes up to
/// three to `total_classified`. This matches the granularity of
/// `total_exceptions` and `total_masked`, keeping the invariant
/// `total_classified = total_masked + total_exceptions + <allow_listed
/// unresolved>` (the third term is not counted in either bucket, so it
/// surfaces implicitly as the gap).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ComplianceSummary {
    /// Total `(model, column, env)` triples across every classified
    /// column in the project, expanded across the env enumeration.
    pub total_classified: u64,
    /// Triples where a masking strategy successfully resolved
    /// (`enforced = true`). `MaskStrategy::None` ("explicit identity —
    /// no masking") counts as masked here because the project has
    /// deliberately opted out, which is a conscious policy decision
    /// rather than an enforcement gap.
    pub total_masked: u64,
    /// Triples where no masking strategy resolved and the classification
    /// tag is **not** on the `allow_unmasked` advisory list. Matches the
    /// length of [`ComplianceOutput::exceptions`].
    pub total_exceptions: u64,
}

/// Per-`(model, column)` report: the classification tag and the resolved
/// masking status across every evaluated environment.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ColumnClassificationStatus {
    /// Model name — matches `ModelConfig::name` (the `.toml` sidecar key
    /// or the `.sql`/`.rocky` filename stem).
    pub model: String,
    /// Column name — the key under the model's `[classification]` block.
    pub column: String,
    /// Free-form classification tag (e.g., `"pii"`, `"confidential"`).
    /// The engine does not enum-constrain these — projects coin tags as
    /// needed.
    pub classification: String,
    /// One entry per evaluated environment. When `--env X` is set, this
    /// is a single-element list labeled `"X"`. When unset, it expands
    /// across the union of the defaults (labeled `"default"`) and every
    /// named `[mask.<env>]` override block.
    pub envs: Vec<EnvMaskingStatus>,
}

/// Masking status for one `(model, column, env)` triple.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct EnvMaskingStatus {
    /// Environment label. `"default"` when the row came from the
    /// unscoped `[mask]` block; otherwise the name of the matching
    /// `[mask.<env>]` override, or the raw `--env` value.
    pub env: String,
    /// Resolved masking strategy. One of `"hash"`, `"redact"`,
    /// `"partial"`, `"none"`, or `"unresolved"` when no strategy
    /// applies to this classification tag in this env.
    pub masking_strategy: String,
    /// `true` iff `masking_strategy != "unresolved"`. Allow-listed tags
    /// (on `[classifications] allow_unmasked`) still report
    /// `enforced = false` — the allow list only suppresses the
    /// [`ComplianceException`] emission, not the underlying fact that
    /// no strategy resolved.
    pub enforced: bool,
}

/// A single compliance exception — a classified column with no resolved
/// masking strategy in some environment, and whose classification tag is
/// **not** on the advisory allow list.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ComplianceException {
    pub model: String,
    pub column: String,
    pub env: String,
    /// Human-readable explanation. Always of the shape
    /// `"no masking strategy resolves for classification tag '<tag>'"`
    /// in v1; future variants (e.g., adapter-specific violations) may
    /// widen this.
    pub reason: String,
}

// ---------------------------------------------------------------------------
// Retention status
// ---------------------------------------------------------------------------

/// JSON output for `rocky retention-status`.
///
/// Reports which models declare a `retention = "<N>[dy]"` sidecar value and
/// — when `--drift` is set in a future release — whether the warehouse's
/// current retention matches. Today `warehouse_days` is always `None`
/// because the probe is deferred to v2; the schema is stable so v2 can
/// populate the field without a JSON shape break.
#[derive(Debug, Serialize, JsonSchema)]
pub struct RetentionStatusOutput {
    pub version: String,
    pub command: String,
    pub models: Vec<ModelRetentionStatus>,
    /// Why `models` is empty, when it is. Absent whenever `models` is
    /// non-empty.
    ///
    /// Reachable only under `--drift`, which reports just the models that
    /// declare a retention policy: a project with no models fails to compile
    /// before reaching this output, and an unknown `--model` is refused
    /// rather than returning an empty result. When `--model` scopes the run
    /// the message describes that model, not the project — an empty `models`
    /// array otherwise gave a project-wide impression from a single-model
    /// query (#1428).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Per-model retention declaration + (eventually) warehouse-observed value.
///
/// - `configured_days` is `None` when the model's sidecar has no
///   `retention` key.
/// - `warehouse_days` is populated by the (v2) `--drift` probe via
///   `SHOW TBLPROPERTIES` on Databricks or `SHOW PARAMETERS ... FOR
///   TABLE` on Snowflake. Always `None` in v1.
/// - `in_sync` is `true` iff `configured_days == warehouse_days`, or
///   both are `None`. A model with no configured retention is never
///   flagged as out-of-sync.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelRetentionStatus {
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub configured_days: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warehouse_days: Option<u32>,
    pub in_sync: bool,
}

impl RetentionStatusOutput {
    pub fn new(models: Vec<ModelRetentionStatus>) -> Self {
        RetentionStatusOutput {
            version: VERSION.to_string(),
            command: "retention-status".to_string(),
            models,
            message: None,
        }
    }

    /// An empty result that says why — see [`OptimizeOutput::empty`].
    pub fn empty(message: impl Into<String>) -> Self {
        RetentionStatusOutput {
            message: Some(message.into()),
            ..RetentionStatusOutput::new(vec![])
        }
    }
}

// ---------------------------------------------------------------------------
// `rocky preview` — PR preview workflow
//
// Three subcommands compose into a single PR comment:
//   * `preview create` — pruned re-run on a per-PR branch with copy-from-base
//                        for unchanged upstream
//   * `preview diff`   — structural + sampled row-level diff vs. base
//   * `preview cost`   — per-model bytes/duration/USD delta vs. base
//
// The shapes below are stable wire contracts: changing them requires
// regenerating dagster Pydantic + vscode TypeScript bindings via
// `just codegen` (see `engine/CLAUDE.md`).
// ---------------------------------------------------------------------------

/// JSON output for `rocky preview rows`.
///
/// A sample of result rows for a single transformation model (or one of its
/// CTEs), executed against the pipeline's configured adapter. Classified
/// columns are masked inline before execution, so the rows match what the
/// materialized target would expose; a classified column whose tag resolves
/// to no mask strategy refuses the preview (`masking_unresolved`) rather than
/// returning raw values, unless the project lists that tag under
/// `[classifications.allow_unmasked]`, which returns it unmasked on purpose.
/// `truncated` is `true` when the model produced at least `limit_applied`
/// rows.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewRowsOutput {
    pub version: String,
    pub command: String,
    /// Model whose output was sampled.
    pub model: String,
    /// CTE within the model that was isolated, if `--cte` was given.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cte: Option<String>,
    /// Output column names, in order.
    pub columns: Vec<String>,
    /// Sampled rows; each row is a list of JSON-encoded cell values aligned
    /// to `columns`.
    pub rows: Vec<Vec<serde_json::Value>>,
    /// Number of rows returned (≤ `limit_applied`).
    pub row_count: usize,
    /// The `LIMIT` applied to the preview query.
    pub limit_applied: u32,
    /// `true` when `row_count` reached `limit_applied` — more rows may exist.
    pub truncated: bool,
    /// The exact SQL executed (carries no credentials). Useful for debugging
    /// the masking projection and CTE isolation.
    pub executed_sql: String,
    /// Adapter the preview ran against (e.g. `"duckdb"`, `"databricks"`).
    pub adapter_kind: String,
    pub duration_ms: u64,
}

/// JSON output for `rocky preview create`.
///
/// Records the prune-and-copy decision plus the run summary for the branch
/// execution. The `prune_set` lists models that re-executed; the `copy_set`
/// lists models pre-populated from the base schema instead of being
/// re-run. `skipped_set` is the empty-cost residue — neither changed
/// nor downstream of a change.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewCreateOutput {
    pub version: String,
    pub command: String,
    /// Branch name registered in the state store. Mirrors the `name`
    /// from `rocky branch create`.
    pub branch_name: String,
    /// Schema prefix the branch run wrote into (e.g. `branch__fix_price`).
    pub branch_schema: String,
    /// Git ref the change set was computed against. Mirrors `--base`.
    pub base_ref: String,
    /// Git SHA the diff was computed from (typically `HEAD`).
    pub head_ref: String,
    /// Models that re-executed against the branch.
    pub prune_set: Vec<PreviewPrunedModel>,
    /// Models pre-populated from the base schema instead of re-running.
    /// Empty in Phase 1 if no models could be safely copied.
    pub copy_set: Vec<PreviewCopiedModel>,
    /// Models neither in the prune set nor copied — the column-level
    /// pruner determined they are unaffected and not depended on by any
    /// pruned model. Names only; rationale lives in the diff layer.
    pub skipped_set: Vec<String>,
    /// `RunRecord` id for the branch execution. Empty when no models
    /// re-executed (a no-op preview where every changed model pruned
    /// to zero downstream).
    pub run_id: String,
    /// `succeeded`, `partial`, or `failed` — mirrors `RunRecord.status`.
    pub run_status: String,
    pub duration_ms: u64,
}

/// One entry in [`PreviewCreateOutput::prune_set`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewPrunedModel {
    pub model_name: String,
    /// `"changed"` for models the diff identified directly, or
    /// `"downstream_of_changed"` for models pulled in by column-level
    /// lineage from a changed model.
    pub reason: String,
    /// Columns the diff reports as changed on this model. Only
    /// populated when `reason = "changed"`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_columns: Vec<String>,
}

/// One entry in [`PreviewCreateOutput::copy_set`].
///
/// `copy_strategy` reports `"ctas"` for every successful copy regardless
/// of which SQL primitive the adapter emitted under the hood. Databricks
/// uses `SHALLOW CLONE` and BigQuery uses `CREATE TABLE ... COPY` (both
/// metadata-only); DuckDB and Snowflake fall through to the portable
/// CTAS default. Surfacing the per-adapter strategy in the wire output
/// is a follow-up.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewCopiedModel {
    pub model_name: String,
    pub source_schema: String,
    pub target_schema: String,
    pub copy_strategy: String,
}

/// JSON output for `rocky preview diff`.
///
/// Combines the structural diff (column added/removed/type-changed) from
/// the existing `rocky_core::ci_diff` machinery with a row-level diff
/// produced by either the sampled or the checksum-bisection algorithm.
/// Each per-model entry's `algorithm` field carries a `kind`
/// discriminator (`"sampled"` or `"bisection"`) plus the matching
/// payload.
///
/// **Sampled correctness ceiling.** The sampled algorithm reads
/// `LIMIT N` rows ordered by primary key (or first column). Changes
/// outside that window appear as no-change unless the row count itself
/// differs; `sampling_window.coverage_warning = true` flags that risk.
/// **Bisection** walks the chunk lattice exhaustively over a
/// single-column primary key; `bisection_stats.depth_capped = true`
/// flags the rare case where the recursion bottomed out at the depth
/// cap before reaching leaf size. `summary.any_coverage_warning` rolls
/// both signals up.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewDiffOutput {
    pub version: String,
    pub command: String,
    pub branch_name: String,
    pub base_ref: String,
    /// Present when no run was recorded on `base_ref`: the diff is NOT
    /// computed against any stand-in (an empty summary is returned) and this
    /// note explains the absence and the remedy (#1345).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_note: Option<String>,
    pub summary: PreviewDiffSummary,
    pub models: Vec<PreviewModelDiff>,
    /// Pre-rendered Markdown suitable for posting as a GitHub PR comment.
    pub markdown: String,
}

/// Aggregate diff counts for [`PreviewDiffOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewDiffSummary {
    pub models_with_changes: usize,
    pub models_unchanged: usize,
    /// Models whose row-count delta could not be computed — the warehouse
    /// adapter or materialization strategy reported no `rows_affected` on
    /// the branch side, the base side, or both (#2032). These are counted
    /// separately from `models_unchanged`: "no recorded delta" is not the
    /// same claim as "no change", and folding the two together is exactly
    /// the false-clean report this field exists to prevent. A model here
    /// contributes `null` (not `0`) to its own `rows_added`/`rows_removed`
    /// and is excluded from `total_rows_added`/`total_rows_removed`, so
    /// those totals are a floor, not an exact count, whenever this is > 0.
    pub models_unknown: usize,
    /// Sum of `rows_added` over models with a KNOWN delta only — models
    /// counted in `models_unknown` contribute nothing here (never `0`,
    /// which would be indistinguishable from a genuine no-op).
    pub total_rows_added: u64,
    pub total_rows_removed: u64,
    pub total_rows_changed: u64,
    /// `true` if **any** per-model diff is either a sampled diff with
    /// `sampling_window.coverage_warning = true` or a bisection diff
    /// with `bisection_stats.depth_capped = true`. Both conditions
    /// indicate the row-level findings might be incomplete and a
    /// reviewer shouldn't infer "no change" from a clean result.
    pub any_coverage_warning: bool,
}

/// Per-model diff. Combines a structural (column-level) delta with a
/// row-level diff that was produced by either the sampled or the
/// checksum-bisection algorithm. The active algorithm is encoded by the
/// `kind` discriminator on [`PreviewModelDiffAlgorithm`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewModelDiff {
    pub model_name: String,
    pub structural: PreviewStructuralDiff,
    /// Row-level diff payload, tagged by which algorithm produced it.
    /// Different models in the same run can carry different variants:
    /// a model with a single-column integer primary key runs through
    /// the bisection kernel, while a model that lacks a usable PK
    /// falls back to the sampled algorithm.
    pub algorithm: PreviewModelDiffAlgorithm,
}

/// Row-level diff payload tagged by which algorithm produced it. The
/// `kind` discriminator (`"sampled"` or `"bisection"`) lets consumers
/// reading the JSON pick the right shape without having to check
/// optional fields.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PreviewModelDiffAlgorithm {
    /// Sampled diff — `LIMIT N` rows ordered by primary key (or first
    /// column). Carries a coverage warning when changes outside the
    /// sampling window are not surfaced.
    Sampled {
        sampled: PreviewSampledRowDiff,
        sampling_window: PreviewSamplingWindow,
    },
    /// Checksum-bisection exhaustive diff. Walks the chunk lattice and
    /// materializes leaves for row-by-row compare. Carries
    /// [`BisectionStatsOutput`] so consumers can audit the recursion
    /// trace.
    Bisection {
        diff: PreviewBisectionRowDiff,
        bisection_stats: BisectionStatsOutput,
    },
}

/// Row-level diff produced by the checksum-bisection algorithm. All
/// counts are exhaustive over the diffed table — no sampling window.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewBisectionRowDiff {
    pub rows_added: u64,
    pub rows_removed: u64,
    pub rows_changed: u64,
    /// Up to `--max-samples` (default 5) representative changed rows
    /// surfaced from the leaves. Bisection samples only carry the
    /// primary key — column-level diffs are not retained on the
    /// kernel's leaf record. Empty when no rows differ.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub samples: Vec<PreviewRowSample>,
}

/// CLI-side mirror of [`rocky_core::compare::bisection::BisectionStats`].
/// Kept separate so the JSON schema lives alongside the rest of the
/// `rocky preview diff` output types — same pattern as
/// [`BudgetBreachOutput`] mirroring `rocky_core::config::BudgetBreach`.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct BisectionStatsOutput {
    /// Total non-empty chunk-checksum entries returned across both
    /// sides and all recursion levels.
    pub chunks_examined: u64,
    /// Number of leaf chunks materialized for row-by-row diff.
    pub leaves_materialized: u64,
    /// Maximum recursion depth reached.
    pub depth_max: u32,
    /// `true` if the runner hit the `max_depth` cap before any chunk
    /// fell below the leaf threshold. The dense range was still
    /// materialized exhaustively, so the diff is correct — just slower.
    pub depth_capped: bool,
    /// How the runner split the primary-key space into chunks. One of
    /// `"int_range"`, `"composite"`, `"hash_bucket"`, `"first_column"`.
    pub split_strategy: String,
    /// Rows on the base side whose primary-key column was NULL.
    /// Excluded from chunk membership; counted at the root so a
    /// null-PK divergence surfaces instead of silently dropping rows.
    pub null_pk_rows_base: u64,
    /// Rows on the branch side whose primary-key column was NULL.
    pub null_pk_rows_branch: u64,
}

impl BisectionStatsOutput {
    /// Mirror a [`rocky_core::compare::bisection::BisectionStats`] into
    /// the CLI-side output shape. The `split_strategy` enum is
    /// flattened to its serde wire tag so the JSON schema doesn't have
    /// to drag the rocky-core enum through `JsonSchema`.
    pub fn from_kernel(stats: &rocky_core::compare::bisection::BisectionStats) -> Self {
        let split_strategy = match stats.split_strategy {
            rocky_core::traits::SplitStrategy::IntRange => "int_range",
            rocky_core::traits::SplitStrategy::Composite => "composite",
            rocky_core::traits::SplitStrategy::HashBucket => "hash_bucket",
            rocky_core::traits::SplitStrategy::FirstColumn => "first_column",
        }
        .to_string();
        BisectionStatsOutput {
            chunks_examined: stats.chunks_examined,
            leaves_materialized: stats.leaves_materialized,
            depth_max: stats.depth_max,
            depth_capped: stats.depth_capped,
            split_strategy,
            null_pk_rows_base: stats.null_pk_rows_base,
            null_pk_rows_branch: stats.null_pk_rows_branch,
        }
    }
}

/// Column-level structural diff. Mirrors the shape produced by
/// `rocky ci-diff` at the column granularity.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewStructuralDiff {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_columns: Vec<String>,
    /// One entry per column whose type changed. Each carries `name`,
    /// `from`, `to`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub type_changes: Vec<PreviewColumnTypeChange>,
}

/// One column-type change entry.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewColumnTypeChange {
    pub name: String,
    pub from: String,
    pub to: String,
}

/// Sampled row-level diff. All counts are over the sampling window.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewSampledRowDiff {
    /// `None` — emitted as JSON `null`, deliberately NOT omitted via
    /// `skip_serializing_if` — when the row count needed to compute this
    /// delta was unavailable on the branch side, the base side, or both
    /// (an ordinary transformation run's adapter/strategy reports no
    /// `rows_affected`). `Some(0)` means a genuine, measured no-op; `null`
    /// means unmeasured. Collapsing the two into `0` is the exact defect
    /// this field exists to prevent — a full-refresh model going from 10
    /// rows to 20 must never report `rows_added: 0` (#2032).
    pub rows_added: Option<u64>,
    /// Same absent-vs-zero contract as `rows_added`.
    pub rows_removed: Option<u64>,
    pub rows_changed: u64,
    /// Up to `--max-samples` (default 5) representative changed rows
    /// for human review. Pure noise when sampling found no change.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub samples: Vec<PreviewRowSample>,
}

/// One representative changed row in [`PreviewSampledRowDiff::samples`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewRowSample {
    pub primary_key: String,
    /// Pairs of `(column_name, base_value, branch_value)` for every
    /// column that differs on this row.
    pub changes: Vec<PreviewRowSampleChange>,
}

/// One `(column, base, branch)` triple in [`PreviewRowSample::changes`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewRowSampleChange {
    pub column: String,
    pub base_value: String,
    pub branch_value: String,
}

/// Sampling-window metadata surfaced verbatim in the PR comment.
///
/// `coverage_warning = true` flags that the row count outside the
/// sampling window is non-trivial; reviewers should not infer "no
/// change" from a clean sample if this flag is set.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewSamplingWindow {
    pub ordered_by: String,
    pub limit: usize,
    /// Sampling-strategy tag. `"first_n_by_order"` is the standard
    /// PK-ordered window; `"not_yet_sampled"` is a placeholder used
    /// when the sampling layer didn't run (e.g. the structural-only
    /// fallback path).
    pub coverage: String,
    pub coverage_warning: bool,
}

/// JSON output for `rocky preview cost`.
///
/// Diff layer over `rocky cost latest`'s machinery. Per-model deltas
/// are computed by looking up the latest base-schema `RunRecord` and
/// the branch run's `RunRecord` and subtracting field-by-field.
///
/// `models_skipped_via_copy` is the prune-set complement: copied
/// models did not run on the branch, so their delta is `None` and
/// their savings accrue to `savings_from_copy_usd`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewCostOutput {
    pub version: String,
    pub command: String,
    pub branch_name: String,
    /// `RunRecord` id for the latest base-schema run that the branch
    /// is being compared against. `None` when no base run exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_run_id: Option<String>,
    /// `RunRecord` id for the branch execution. Empty when the branch
    /// run was a no-op (every changed model pruned to zero downstream).
    pub branch_run_id: String,
    pub summary: PreviewCostSummary,
    pub per_model: Vec<PreviewModelCostDelta>,
    /// Budget breaches projected against the branch totals — populated
    /// only when the project declares a `[budget]` block. Lets a PR
    /// reviewer (and a CI gate) see "this PR would breach the run-level
    /// `max_usd` / `max_duration_ms` / `max_bytes_scanned` if merged"
    /// before the merge actually happens. Empty when no budget is
    /// configured or the projected totals stay within every limit.
    /// Mirrors the `RunOutput.budget_breaches` shape so the same
    /// downstream consumers (PR-comment templates, JSON listeners) can
    /// process both with one code path.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub projected_budget_breaches: Vec<BudgetBreachOutput>,
    /// Budget breaches projected against per-model branch totals —
    /// populated only when at least one model's resolved budget (its
    /// sidecar `[budget]` composed against the project-level config) is
    /// breached. Each entry carries `model_name` plus the same
    /// `limit_type` / `limit` / `actual` triple as
    /// [`Self::projected_budget_breaches`], with the resolved
    /// `on_breach` so downstream consumers can render
    /// advisory-vs-blocking per row. Empty when no per-model breach is
    /// projected. Strictly additive — kept on a separate field so
    /// existing consumers of `projected_budget_breaches` (which
    /// continues to surface only project-level breaches) are
    /// unaffected.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub projected_per_model_budget_breaches: Vec<PerModelBudgetBreachOutput>,
    pub markdown: String,
}

/// Aggregate cost rollup for [`PreviewCostOutput`].
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewCostSummary {
    /// Sum of every per-model `branch_cost_usd` that produced a number.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_branch_cost_usd: Option<f64>,
    /// Sum of every per-model `base_cost_usd` (limited to models in
    /// the prune set — copied models contribute 0 here, accounted for
    /// in `savings_from_copy_usd`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_base_cost_usd: Option<f64>,
    /// `total_branch_cost_usd - total_base_cost_usd`. Positive = the
    /// PR costs more to run than `main`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_usd: Option<f64>,
    /// Sum of every per-model `branch_duration_ms`. Used to project the
    /// `[budget]` `max_duration_ms` limit at preview time.
    pub total_branch_duration_ms: u64,
    /// Sum of every per-model `branch_bytes_scanned` that produced a
    /// number. `None` when no branch model reported a byte count
    /// (mirrors `RunOutput.cost.total_bytes_scanned` semantics — the
    /// non-BigQuery adapters today still inherit the default stub on
    /// `WarehouseAdapter::execute_statement_with_stats`). Used to
    /// project the `[budget]` `max_bytes_scanned` limit at preview time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_branch_bytes_scanned: Option<u64>,
    /// Number of models that did not run on the branch because they
    /// were copied from base. Their savings show up below.
    pub models_skipped_via_copy: usize,
    /// Sum of `base_cost_usd` for every copied model — the cost the
    /// PR avoided by copying instead of re-running. `None` when no
    /// base costs are available for the copied models.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub savings_from_copy_usd: Option<f64>,
}

/// Per-model cost delta.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PreviewModelCostDelta {
    pub model_name: String,
    /// `true` if this model was copied from base instead of re-run.
    /// When true, `branch_*` fields are `None` / `0` and the savings
    /// for this row roll into [`PreviewCostSummary::savings_from_copy_usd`].
    pub skipped_via_copy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_usd: Option<f64>,
    pub branch_duration_ms: u64,
    pub base_duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_bytes_scanned: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_bytes_scanned: Option<u64>,
}

impl PreviewCreateOutput {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        branch_name: String,
        branch_schema: String,
        base_ref: String,
        head_ref: String,
        prune_set: Vec<PreviewPrunedModel>,
        copy_set: Vec<PreviewCopiedModel>,
        skipped_set: Vec<String>,
        run_id: String,
        run_status: String,
        duration_ms: u64,
    ) -> Self {
        PreviewCreateOutput {
            version: VERSION.to_string(),
            command: "preview-create".to_string(),
            branch_name,
            branch_schema,
            base_ref,
            head_ref,
            prune_set,
            copy_set,
            skipped_set,
            run_id,
            run_status,
            duration_ms,
        }
    }
}

impl PreviewDiffOutput {
    pub fn new(
        branch_name: String,
        base_ref: String,
        base_note: Option<String>,
        summary: PreviewDiffSummary,
        models: Vec<PreviewModelDiff>,
        markdown: String,
    ) -> Self {
        PreviewDiffOutput {
            version: VERSION.to_string(),
            command: "preview-diff".to_string(),
            branch_name,
            base_ref,
            base_note,
            summary,
            models,
            markdown,
        }
    }
}

impl PreviewCostOutput {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        branch_name: String,
        base_run_id: Option<String>,
        branch_run_id: String,
        summary: PreviewCostSummary,
        per_model: Vec<PreviewModelCostDelta>,
        projected_budget_breaches: Vec<BudgetBreachOutput>,
        projected_per_model_budget_breaches: Vec<PerModelBudgetBreachOutput>,
        markdown: String,
    ) -> Self {
        PreviewCostOutput {
            version: VERSION.to_string(),
            command: "preview-cost".to_string(),
            branch_name,
            base_run_id,
            branch_run_id,
            summary,
            per_model,
            projected_budget_breaches,
            projected_per_model_budget_breaches,
            markdown,
        }
    }
}

/// Structured error body returned by the `rocky serve` HTTP API.
///
/// Every non-2xx `/api/v1` response carries this envelope: the HTTP status
/// line carries the error *class* (`400`/`401`/`404`/`409`/`500`/`503`) and
/// the body carries a stable machine token plus a human message and an
/// optional actionable hint. Embedders switch on [`code`](Self::code) and
/// surface [`message`](Self::message) / [`remediation_hint`](Self::remediation_hint)
/// to operators.
///
/// Stable codes emitted today: `engine_not_ready` (no compile available
/// yet), `engine_busy` (state locked by a running job — retryable),
/// `state_needs_migration` (`409`: the state store lacks tables this server
/// reads and a read never creates them; one read-write command — a
/// `rocky run` — migrates it; not retryable), `model_not_found`,
/// `run_not_found` (a run id, or `latest` on an empty store, names no
/// recorded run), `job_not_found`, `mutation_in_progress` (a `run`/`apply` job already holds
/// the mutation permit — carries [`running_job_id`](Self::running_job_id)),
/// `job_not_running` (`409`: a cancel named a job that has finished),
/// `job_not_cancellable` (`409`: a cancel named a job this server process
/// did not start, such as a scheduled run), `bad_request`, `unauthorized`,
/// `internal_error`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ErrorEnvelope {
    /// Stable machine token, e.g. `"model_not_found"`.
    pub code: String,
    /// Human-readable description of what went wrong.
    pub message: String,
    /// Actionable next step, or `null` when none applies.
    pub remediation_hint: Option<String>,
    /// The `job_id` of the run/apply job currently holding the mutation permit,
    /// on a `409 mutation_in_progress` (and, when known, on a
    /// `503 engine_busy`). Omitted for every other error. Additive,
    /// serde-defaulted — embedders that predate it simply never see it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_job_id: Option<String>,
}

/// Feature-detection payload for `GET /api/v1/meta`.
///
/// Fingerprints the running engine + bound config so an embedder can pin
/// against a build without version-sniffing. Every field is computed at
/// request time — none are baked literals — so `state_schema_version`,
/// `schemas_hash`, and `config_hash` track the live engine and the on-disk
/// config even across a long-running sidecar.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct MetaOutput {
    /// Engine release (`CARGO_PKG_VERSION`).
    pub engine_version: String,
    /// Current state-store schema version, read from the engine's
    /// `current_schema_version()` getter at request time (never a literal).
    pub state_schema_version: u32,
    /// Fingerprint of the exported JSON-schema set (the `schemas/*.schema.json`
    /// contract). Derived from the live registered schemas, so it moves on
    /// every codegen; embedders detect an output-shape change without
    /// version-sniffing.
    pub schemas_hash: String,
    /// Fingerprint of the resolved `rocky.toml` (contents + path) this
    /// sidecar bound, recomputed per request. `null` when no config resolved.
    pub config_hash: Option<String>,
    /// Feature/capability tokens the build advertises.
    pub capabilities: Vec<String>,
    /// The `/api/v1` routes this build serves.
    pub routes: Vec<String>,
    /// What the bearer token on this request may do: `full` reaches every route,
    /// `read_only` only safe methods. `null` when no token is configured (a
    /// loopback server without `--ui`, which asks no request for one). The UI
    /// reads it to enable or disable its write controls. Never the secret.
    pub token_scope: Option<MetaTokenScope>,
    /// Whether this request could approve a plan or a product: its token is a
    /// person's named token (class `human`) with scope `full`. The UI reads it
    /// to enable or disable its approve controls.
    #[serde(default)]
    pub can_approve: bool,
}

/// The scope of the token a `rocky serve` was started with, as
/// `GET /api/v1/meta` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MetaTokenScope {
    /// Every route, mutating ones included.
    Full,
    /// `GET`, `HEAD` and `OPTIONS` only.
    ReadOnly,
}

// --- The five estate routes (server-only, no CLI counterpart) ---
//
// `GET /api/v1/health`, `/models`, `/models/{name}`, `/dag/layers` and
// `/dag/status` used to answer with ad-hoc `serde_json::Value` objects and
// were marked "outside the `/api/v1` value contract". They are the routes a
// UI leans on hardest, so they now carry typed payloads, exported through the
// same schema registry as every CLI output. None has a CLI twin: the CLI has
// no verb that lists compiled models with their graph edges, and the DAG
// status is populated by the in-process executor only.

/// Liveness payload for the auth-exempt `GET /api/v1/health`.
///
/// Server-lifecycle only: it says the process answers HTTP and which engine
/// release it is. It carries no project state, so it is safe to hand to a
/// prober that holds no token.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct HealthOutput {
    /// Always `"ok"` when the server answers at all.
    pub status: String,
    /// Engine release (`CARGO_PKG_VERSION`).
    pub version: String,
}

/// The project a sidecar serves, for `GET /api/v1/project`: what the
/// server-rendered dashboard at `/` used to show, as a typed payload.
///
/// Server-only, no CLI twin. Bounded by construction: names of pipelines
/// and adapters (a handful), counts for models and diagnostics, and the one
/// newest run. The model names are on `GET /api/v1/models` and the DAG.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProjectOutput {
    /// The directory the bound `rocky.toml` lives in, or `rocky` when no
    /// config is bound.
    pub name: String,
    /// The bound config's path; `null` when the sidecar has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_path: Option<String>,
    /// Why the config could not be loaded, when it could not. The lists
    /// below are then empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_error: Option<String>,
    /// Every `[pipeline.<name>]`, in config order.
    pub pipelines: Vec<ProjectPipelineOutput>,
    /// Every `[adapter.<name>]`, in config order.
    pub adapters: Vec<ProjectAdapterOutput>,
    /// Why the last compile produced no result, when it did not: the models
    /// could not be read, a model failed to load, the compile task panicked.
    /// While this stands `models_compiled` is absent and
    /// `diagnostics.has_errors` is `true`, whatever an earlier compile found:
    /// a project whose models cannot be compiled is not a clean project, and
    /// counts from a compile that no longer describes it are not shown
    /// beside its failure (#1823). Absent when the last compile produced a
    /// result, and before the first compile finishes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compile_error: Option<String>,
    /// Models in the in-memory compile result. Absent (not `null`) before
    /// the first compile finishes and while `compile_error` stands; absent
    /// with no `compile_error` is the pending state, which the browser UI
    /// shows as pending rather than as zero diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models_compiled: Option<u64>,
    /// The compile's diagnostics, counted.
    pub diagnostics: ProjectDiagnosticsOutput,
    /// The newest run in the state store the server resolved; `null` when
    /// none was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run: Option<ProjectRunOutput>,
    /// Whether `[branch.approval] required = true` in the bound config, read
    /// per request. The browser UI offers branch promote only when this is
    /// `true`, and the server refuses a promote job otherwise. Absent when the
    /// config could not be loaded (see `config_error`) or none is bound: an
    /// unknown answer is not shown as `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_approval_required: Option<bool>,
}

/// One pipeline of the bound config.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProjectPipelineOutput {
    pub name: String,
    /// `replication`, `transformation`, `quality`, `snapshot` or `load`.
    pub pipeline_type: String,
}

/// One adapter of the bound config.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProjectAdapterOutput {
    pub name: String,
    /// The adapter's `type` as configured (`duckdb`, `databricks`, …).
    pub adapter_type: String,
}

/// The compile's diagnostics, counted. All zero before the first compile.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProjectDiagnosticsOutput {
    pub total: u64,
    pub warnings: u64,
    /// `true` when the compile reported an error-severity diagnostic — and
    /// also when the last compile produced no result at all
    /// (`compile_error` on the project), with `total` and `warnings` at
    /// zero: "did not compile" is never "no errors" (#1823).
    pub has_errors: bool,
}

/// The newest run, as the dashboard summarised it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ProjectRunOutput {
    pub run_id: String,
    /// RFC 3339.
    pub started_at: String,
    /// RFC 3339.
    pub finished_at: String,
    /// The run's recorded status (`Success`, `PartialFailure`, `Failure`, …).
    pub status: String,
    pub models_executed: u64,
    /// What started it (`Manual`, `Schedule`, `Webhook`, …).
    pub trigger: String,
    /// Where it wrote (#2201). The last run reported here is the newest
    /// production run, or one recorded before runs carried a scope
    /// (`unrecorded`); shadow and branch runs are never reported here.
    #[serde(default)]
    pub run_scope: RunScopeKind,
}

/// The compiled model list for `GET /api/v1/models`.
///
/// One entry per model in the in-memory compile result, sorted by model name
/// (the graph itself iterates in topological order). Bounded by the project's
/// model count: the whole list is what an estate screen renders, so there is
/// no pagination and no per-request cap beyond that.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ModelListOutput {
    /// Every compiled model.
    pub models: Vec<ModelListEntry>,
    /// `models.len()`, repeated so a consumer can assert it received the
    /// whole list.
    pub count: usize,
}

/// One row of [`ModelListOutput`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ModelListEntry {
    /// Model name.
    pub name: String,
    /// Number of inferred output columns.
    pub columns: usize,
    /// Whether the model uses `SELECT *`, so its schema depends on upstream.
    pub has_star: bool,
    /// Direct upstream model names.
    pub upstream: Vec<String>,
    /// Direct downstream model names.
    pub downstream: Vec<String>,
}

/// Cap on the SQL text carried by [`ModelDetailOutput::sql`], in bytes.
///
/// Model detail is the one estate route whose size is not bounded by the
/// model count — a single model's SQL can be arbitrarily long — so it carries
/// an explicit cap. A model past the cap is still served; its SQL is cut and
/// the payload says so (`sql_truncated`, `sql_bytes`).
pub const MODEL_DETAIL_SQL_CAP_BYTES: usize = 256 * 1024;

/// Cut `sql` to at most [`MODEL_DETAIL_SQL_CAP_BYTES`] bytes on a character
/// boundary. Returns the (possibly cut) text and whether it was cut.
pub fn cap_model_sql(sql: &str) -> (String, bool) {
    if sql.len() <= MODEL_DETAIL_SQL_CAP_BYTES {
        return (sql.to_string(), false);
    }
    let mut end = MODEL_DETAIL_SQL_CAP_BYTES;
    while !sql.is_char_boundary(end) {
        end -= 1;
    }
    (sql[..end].to_string(), true)
}

/// One model's detail for `GET /api/v1/models/{name}`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ModelDetailOutput {
    /// Model name.
    pub name: String,
    /// The model's SQL text, capped at [`MODEL_DETAIL_SQL_CAP_BYTES`] bytes.
    /// When it was cut, `sql_truncated` is `true` and `sql_bytes` carries the
    /// full length, so a consumer never mistakes a cut text for the whole.
    pub sql: String,
    /// Whether `sql` was cut at the cap.
    pub sql_truncated: bool,
    /// Length of the full SQL text in bytes, cut or not.
    pub sql_bytes: usize,
    /// Path to the source file, as the compiler recorded it.
    pub file_path: String,
    /// Inferred output columns.
    pub columns: Vec<ModelColumnOutput>,
    /// Type-checked columns, or `null` when the type checker produced none
    /// for this model. Each carries the structured type and its label.
    pub typed_columns: Option<Vec<TypedColumnOutput>>,
    /// Whether the model uses `SELECT *`, so its schema depends on upstream.
    pub has_star: bool,
    /// Direct upstream model names.
    pub upstream: Vec<String>,
    /// Direct downstream model names.
    pub downstream: Vec<String>,
}

/// One inferred output column of a model.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ModelColumnOutput {
    /// Column name.
    pub name: String,
}

/// One type-checked column of a model.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TypedColumnOutput {
    /// Column name.
    pub name: String,
    /// The inferred type, structured and lossless — a struct field keeps its
    /// own nullability, which the display string drops.
    pub data_type: rocky_ir::types::RockyType,
    /// Rocky's human rendering of `data_type`, e.g. `INT64`,
    /// `DECIMAL(10,2)` or `STRUCT<a:INT64>`. A label, not a parser input.
    pub data_type_display: String,
    /// Whether the column may be `NULL`.
    pub nullable: bool,
}

impl TypedColumnOutput {
    /// Project one type-checked column, keeping the structured type and
    /// rendering the label beside it.
    pub fn from_typed_column(column: &rocky_ir::types::TypedColumn) -> Self {
        Self {
            name: column.name.clone(),
            data_type: column.data_type.clone(),
            data_type_display: column.data_type.to_string(),
            nullable: column.nullable,
        }
    }
}

/// The execution layers for `GET /api/v1/dag/layers`.
///
/// Bounded by the project's model count: every model appears in exactly one
/// layer.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DagLayersOutput {
    /// Topologically sorted layers. Models in one layer have no mutual
    /// dependencies and can run in parallel.
    pub layers: Vec<Vec<String>>,
    /// Number of models across all layers.
    pub total_models: usize,
}

/// The latest recorded DAG execution for `GET /api/v1/dag/status`.
///
/// Populated by the in-process executor only; there is no CLI counterpart.
/// The route answers `503 engine_not_ready` until one execution has been
/// recorded. Bounded by the node count of that execution.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DagStatusOutput {
    /// When the execution finished (UTC).
    pub completed_at: DateTime<Utc>,
    /// The aggregate execution result.
    pub result: DagExecutionOutput,
}

/// Aggregate result of one DAG execution.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DagExecutionOutput {
    /// One record per node the executor visited.
    pub nodes: Vec<DagNodeResultOutput>,
    /// Number of execution layers.
    pub total_layers: usize,
    /// Number of nodes in the DAG.
    pub total_nodes: usize,
    /// Nodes that completed.
    pub completed: usize,
    /// Nodes that failed.
    pub failed: usize,
    /// Nodes skipped because an ancestor failed.
    pub skipped: usize,
    /// Wall-clock duration of the whole execution, in milliseconds.
    pub duration_ms: u64,
}

/// One node's record inside [`DagExecutionOutput`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DagNodeResultOutput {
    /// Node id.
    pub id: String,
    /// Node kind, e.g. `model` or `test`.
    pub kind: String,
    /// Human label.
    pub label: String,
    /// Final status of the node.
    pub status: DagNodeStatusOutput,
    /// The execution layer the node ran in.
    pub layer: usize,
    /// Node duration, in milliseconds.
    pub duration_ms: u64,
    /// Error message when the node failed; omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Status of one node in a recorded DAG execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeStatusOutput {
    /// Node has not started yet.
    Pending,
    /// Node is currently executing.
    Running,
    /// Node completed successfully.
    Completed,
    /// Node failed; `error` is attached.
    Failed,
    /// Node was skipped because an ancestor failed.
    Skipped,
}

/// The kind of long-running operation a job wraps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum JobKind {
    /// `rocky run` — materializes tables. Takes the mutation permit.
    Run,
    /// `rocky plan` — previews and persists a plan. Non-mutating; no permit.
    Plan,
    /// `rocky apply` — executes a persisted plan. Takes the mutation permit.
    Apply,
    /// `rocky review <plan_id> --approve` — writes the sign-off marker that
    /// unblocks `apply`. Takes the mutation permit, so an approval cannot
    /// land while a run or an apply is in flight.
    Approve,
    /// `rocky test` — runs the models' tests in local DuckDB. Reads the project,
    /// writes no warehouse state; no permit.
    Test,
    /// `rocky ci` — compile + test without warehouse credentials. Non-mutating;
    /// no permit.
    Ci,
    /// `rocky policy freeze` — the kill switch: records a freeze decision in the
    /// policy-decision ledger (and a durable marker on a remote `[state]`).
    /// Takes the mutation permit: even on a remote `[state]` backend it opens
    /// the local store, which a run holds for its whole run. A browser freeze
    /// is refused (`409 mutation_in_progress`) while a run, apply or approve
    /// is in progress; retry once it finishes, or cancel that job.
    Freeze,
    /// `rocky policy unfreeze` — lifts a freeze. Takes the mutation permit.
    Unfreeze,
    /// `rocky preview create` — registers a branch in the state store and copies
    /// the unchanged models into the warehouse schema `branch__<name>`. Takes the
    /// mutation permit: it opens the state store for write and writes warehouse
    /// objects. It reads production tables and writes only the branch schema; it
    /// does not re-run the changed models (`run_status` is `planned`). `preview
    /// diff` and `preview cost` are not jobs.
    Preview,
    /// `rocky plan promote <branch>` — runs the branch's approval and
    /// breaking-change gates and writes a promote plan. It writes no warehouse
    /// object and no state: the plan file is the only output, and applying it
    /// (`rocky apply <plan_id>`, kind `apply`) is what replaces production
    /// tables. Non-mutating; no permit. The server refuses it unless
    /// `[branch.approval] required = true`.
    Promote,
    /// `rocky product approve <name>` — approves the product's current working
    /// spec: writes an immutable digest-addressed snapshot file and records the
    /// approval, the loop state and a journal row in one state-store
    /// transaction. Takes the mutation permit. The record names the server's git
    /// identity and the channel `http_api`; it does not prove a browser made the
    /// call.
    #[serde(rename = "product_approve")]
    ProductApprove,
    /// `rocky compact <table>` or `rocky compact --catalog <name>` — writes a
    /// compaction plan (`OPTIMIZE` and `VACUUM` per table) to `.rocky/plans/`.
    /// It writes no warehouse object and runs no statement, so it takes no permit. For a replication pipeline, `--catalog` asks the source adapter to discover tables.
    /// Applying the plan (`apply`, with the returned `plan_id`) is what runs the
    /// statements.
    Compact,
    /// `rocky ci-diff` — the structural model diff between a git ref and the
    /// `HEAD` commit, with the column lineage it moves. Uncommitted edits are
    /// not compared. Read-only: the job writes nothing itself, except its job
    /// record, which the server keeps in its state store (by default
    /// `models/.rocky-state.redb`, inside the project). It reads `data/seed.sql`
    /// from `HEAD`; a seed committed there runs as it does for `rocky ci-diff`,
    /// so a seed with `COPY ... TO` or `ATTACH` still writes where it says. Its
    /// git commands set `GIT_OPTIONAL_LOCKS=0` and `GIT_NO_LAZY_FETCH=1`, so in
    /// a partial clone a missing object fails the job and nothing is fetched.
    /// It takes no mutation permit, so it
    /// never blocks a run. At most one runs at a time; a second submission is
    /// refused `409 mutation_in_progress`.
    Diff,
    /// `rocky lineage-diff` — the same comparison as `diff` (a git ref against
    /// the `HEAD` commit; uncommitted edits are not compared), with each
    /// changed column's downstream consumers and, for a removed column,
    /// `consumer_impact`. The result is a `LineageDiffOutput`, which names both
    /// refs (`base_ref`, `head_ref`) and the merge-base commit. It runs under
    /// the same rules as `diff`: read-only, the seed read from `HEAD`, the same
    /// git environment, and no mutation permit. It shares the diff's
    /// single-flight slot, so while a `diff` or a `lineage_diff` runs, a second
    /// one of either kind is refused `409 mutation_in_progress`.
    #[serde(rename = "lineage_diff")]
    LineageDiff,
}

impl JobKind {
    /// The persisted name of this kind: the string [`JobKind::parse`] reads
    /// back, and the `kind` a job record carries. For every kind but
    /// `Approve` it is also the subcommand; see [`JobKind::subcommand`].
    pub fn verb(self) -> &'static str {
        match self {
            JobKind::Run => "run",
            JobKind::Plan => "plan",
            JobKind::Apply => "apply",
            JobKind::Approve => "approve",
            JobKind::Test => "test",
            JobKind::Ci => "ci",
            JobKind::Freeze => "freeze",
            JobKind::Unfreeze => "unfreeze",
            JobKind::Preview => "preview",
            JobKind::Promote => "promote",
            JobKind::ProductApprove => "product_approve",
            JobKind::Compact => "compact",
            JobKind::Diff => "diff",
            JobKind::LineageDiff => "lineage_diff",
        }
    }

    /// The `rocky` subcommand this kind spawns. `Approve` runs `review` with
    /// `--approve`; there is no `rocky approve` verb. `Freeze` and `Unfreeze`
    /// run `policy` and `Preview` runs `preview`; the argv builder adds the verb
    /// (`freeze`, `unfreeze`, `create`) after it. `Promote` runs `plan` and the
    /// builder adds `promote`; `ProductApprove` runs `product` and the builder
    /// adds `approve`; `Compact` runs `compact` and the builder adds the table
    /// or `--catalog`.
    pub fn subcommand(self) -> &'static str {
        match self {
            JobKind::Run => "run",
            JobKind::Plan => "plan",
            JobKind::Apply => "apply",
            JobKind::Approve => "review",
            JobKind::Test => "test",
            JobKind::Ci => "ci",
            JobKind::Freeze | JobKind::Unfreeze => "policy",
            JobKind::Preview => "preview",
            JobKind::Promote => "plan",
            JobKind::ProductApprove => "product",
            JobKind::Compact => "compact",
            JobKind::Diff => "ci-diff",
            JobKind::LineageDiff => "lineage-diff",
        }
    }

    /// Whether this kind takes the single mutation permit. `run` and `apply`
    /// change warehouse state; `approve` changes what `apply` may do; `freeze`
    /// and `unfreeze` write the policy ledger in the state store; `preview`
    /// registers a branch in the state store and writes the branch schema in the
    /// warehouse; `product_approve` writes the approval snapshot and the state
    /// store. `plan`, `promote`, `test` and `ci` only preview or check.
    pub fn mutates(self) -> bool {
        match self {
            JobKind::Run
            | JobKind::Apply
            | JobKind::Approve
            | JobKind::Freeze
            | JobKind::Unfreeze
            | JobKind::Preview
            | JobKind::ProductApprove => true,
            JobKind::Plan
            | JobKind::Test
            | JobKind::Ci
            | JobKind::Promote
            | JobKind::Compact
            | JobKind::Diff
            | JobKind::LineageDiff => false,
        }
    }

    /// Whether this kind is one of the read-only diff jobs (`diff`,
    /// `lineage_diff`): they share one single-flight slot and the same
    /// read-only git environment.
    pub fn is_diff(self) -> bool {
        matches!(self, JobKind::Diff | JobKind::LineageDiff)
    }

    /// Parse the persisted string form; unknown values map to `None`.
    pub fn parse(s: &str) -> Option<JobKind> {
        match s {
            "run" => Some(JobKind::Run),
            "plan" => Some(JobKind::Plan),
            "apply" => Some(JobKind::Apply),
            "approve" => Some(JobKind::Approve),
            "test" => Some(JobKind::Test),
            "ci" => Some(JobKind::Ci),
            "freeze" => Some(JobKind::Freeze),
            "unfreeze" => Some(JobKind::Unfreeze),
            "preview" => Some(JobKind::Preview),
            "promote" => Some(JobKind::Promote),
            "product_approve" => Some(JobKind::ProductApprove),
            "compact" => Some(JobKind::Compact),
            "diff" => Some(JobKind::Diff),
            "lineage_diff" => Some(JobKind::LineageDiff),
            _ => None,
        }
    }
}

/// Lifecycle state of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    /// Accepted, not yet started.
    Queued,
    /// The underlying `rocky <kind>` subprocess is executing.
    Running,
    /// The subprocess exited 0.
    Succeeded,
    /// The subprocess exited non-zero, or could not be launched.
    Failed,
    /// `POST /api/v1/jobs/{id}/cancel` signalled the subprocess, and it then
    /// exited non-zero. A job that exits 0 after the signal is `succeeded`:
    /// it finished before the signal could stop it.
    Cancelled,
}

impl JobState {
    /// Parse the persisted string form; unknown values map to `None`.
    pub fn parse(s: &str) -> Option<JobState> {
        match s {
            "queued" => Some(JobState::Queued),
            "running" => Some(JobState::Running),
            "succeeded" => Some(JobState::Succeeded),
            "failed" => Some(JobState::Failed),
            "cancelled" => Some(JobState::Cancelled),
            _ => None,
        }
    }
}

/// The person a checked named token stands for (`rocky serve --token-file`).
///
/// It says that a holder of that token sent the request to this server. A
/// process on the server's host could write the same name, so treat it as a
/// record, not as a proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct JobActor {
    /// The person: the entry's `name` in the token file.
    pub name: String,
    /// Which of that person's tokens was used. Absent when the record does
    /// not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_id: Option<String>,
}

/// Status of a `rocky serve` long-running job (`GET /api/v1/jobs/{id}`).
///
/// The presentation type over `rocky-core`'s `PersistedJob`: it carries the
/// same lifecycle facts with typed [`JobKind`]/[`JobState`] enums for embedder
/// ergonomics, and — once the job is terminal — the canonical
/// `RunOutput` / `PlanOutput` / `ApplyOutput` the underlying subprocess emitted,
/// embedded **verbatim** in [`result`](Self::result). An embedder switches on
/// [`kind`](Self::kind) to know which schema `result` conforms to (the same
/// `run` / `plan` / `apply` schemas the CLI exports).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct JobStatus {
    /// Opaque job identifier (as returned by `POST /api/v1/jobs/{kind}`).
    pub job_id: String,
    /// Which operation the job wraps.
    pub kind: JobKind,
    /// Current lifecycle state.
    pub state: JobState,
    /// When the job was submitted (RFC 3339).
    pub submitted_at: String,
    /// When execution started (RFC 3339), or `null` if not yet.
    pub started_at: Option<String>,
    /// When the job reached a terminal state (RFC 3339), or `null` if not yet.
    pub finished_at: Option<String>,
    /// `true` when the server's own scheduler started the job: a scheduled run
    /// or a webhook. Absent for a job submitted over HTTP, and for a job an
    /// older `rocky` recorded.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub from_scheduler: bool,
    /// The person whose named token submitted the job (`rocky serve
    /// --token-file`). The server checked the token.
    /// Absent when the server has no token file, and for a scheduled run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<JobActor>,
    /// The first person whose named token stopped the job. Present as soon as
    /// the stop is delivered. A job that finished first keeps it and is still
    /// `succeeded`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_by: Option<JobActor>,
    /// Failure detail when [`state`](Self::state) is [`JobState::Failed`], what
    /// stopped the job when it is [`JobState::Cancelled`], else `null`.
    pub error: Option<String>,
    /// The canonical output of the underlying `rocky <kind>` command, embedded
    /// verbatim once the job is terminal (`null` while queued/running). Its
    /// shape is the `run` / `plan` / `apply` schema selected by
    /// [`kind`](Self::kind).
    pub result: Option<serde_json::Value>,
    /// How many `SIGTERM`s `POST /api/v1/jobs/{id}/cancel` (or the server's
    /// shutdown) has delivered to the job: `1` is the stop, `2` the forced
    /// exit. Present only while the job is in flight and this server process
    /// runs it, so its
    /// presence also says the job can be cancelled here. Absent for a
    /// finished job, a scheduled run, or another process's record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminates_delivered: Option<u32>,
}

/// The jobs `rocky serve` knows (`GET /api/v1/jobs`), newest first.
///
/// Every job in flight, plus the [`JOB_LIST_FINISHED_LIMIT`] newest finished
/// ones. Each entry is the [`JobStatus`] `GET /api/v1/jobs/{id}` serves for
/// that id, scrubbed the same way.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct JobListOutput {
    /// The jobs, newest `submitted_at` first.
    pub jobs: Vec<JobStatus>,
    /// `true` when the durable job table was read whole. `false` when
    /// another process held the state store (a `rocky run` holds it for its
    /// whole run), or when a durable record did not decode and was left out.
    /// `jobs` then still holds every job this server process can cancel, and
    /// other jobs are unknown.
    pub complete: bool,
}

/// How many finished jobs `GET /api/v1/jobs` lists at most. Jobs in flight
/// are never cut.
pub const JOB_LIST_FINISHED_LIMIT: usize = 50;

#[cfg(test)]
mod policy_freeze_source_tests {
    //! #1909. The two source fields became enums so a consumer that BRANCHES
    //! on them cannot be silently detached from the producer. The claim that
    //! bought is "the wire form does not move" — and nothing else pins it.
    //!
    //! These are the exact strings the fields carried as `String`, and they
    //! are what the exported schema, the generated Pydantic models and the
    //! generated TypeScript all enumerate. A renamed variant, an added one, or
    //! a lost `#[serde(rename_all = "snake_case")]` changes the bytes on
    //! `GET /api/v1/policy` for every existing client.
    use super::*;

    fn wire<T: Serialize>(value: &T) -> String {
        serde_json::to_value(value)
            .expect("serializes")
            .as_str()
            .expect("a unit variant is a JSON string")
            .to_string()
    }

    #[test]
    fn every_ledger_source_keeps_the_string_it_had() {
        assert_eq!(wire(&PolicyLedgerSource::Read), "read");
        assert_eq!(wire(&PolicyLedgerSource::Absent), "absent");
        assert_eq!(wire(&PolicyLedgerSource::LocalMirror), "local_mirror");
        assert_eq!(wire(&PolicyLedgerSource::NotConsulted), "not_consulted");
    }

    #[test]
    fn every_marker_source_keeps_the_string_it_had() {
        assert_eq!(wire(&PolicyMarkerSource::Read), "read");
        assert_eq!(wire(&PolicyMarkerSource::NotConfigured), "not_configured");
        assert_eq!(wire(&PolicyMarkerSource::NotConsulted), "not_consulted");
    }

    /// The whole struct, so a field rename is caught too — the enums pin the
    /// values, this pins the keys they sit under.
    #[test]
    fn the_freeze_sources_object_is_byte_identical_to_the_string_version() {
        let sources = PolicyFreezeSources {
            ledger: PolicyLedgerSource::LocalMirror,
            markers: PolicyMarkerSource::NotConfigured,
        };
        assert_eq!(
            serde_json::to_string(&sources).expect("serializes"),
            r#"{"ledger":"local_mirror","markers":"not_configured"}"#,
        );
    }
}

#[cfg(test)]
mod ci_diff_markdown_tests {
    //! [`CiDiffOutput::markdown`] is the pre-rendered PR comment. A semantic
    //! finding can exist with no structural rows — shared config such as
    //! `groups/*.toml` retargets models without touching a model file — so the
    //! Markdown must not report a clean run in that state.
    use super::*;
    use rocky_core::breaking_change::{BreakingChange, BreakingFinding, BreakingSeverity};
    use rocky_core::ci_diff::DiffSummary;

    fn empty_output() -> CiDiffOutput {
        CiDiffOutput::new(
            "main".to_string(),
            "HEAD".to_string(),
            DiffSummary {
                total_models: 0,
                unchanged: 0,
                modified: 0,
                added: 0,
                removed: 0,
            },
            vec![],
        )
    }

    /// #2397: the list reaches JSON and the PR-comment Markdown. `None` is
    /// written as `null` and said in the Markdown; `[]` adds nothing. The
    /// schema does not require the field, so an older payload without it
    /// reads as unknown.
    #[test]
    fn incomplete_lineage_reaches_json_and_markdown() {
        let record = IncompleteLineageRecord {
            model: "b".to_string(),
            gaps: Some(vec![rocky_sql::lineage::LineageGap::NaturalJoin]),
        };
        let out = empty_output().with_incomplete_lineage(Some(vec![record]));
        let json = serde_json::to_value(&out).unwrap();
        assert_eq!(json["incomplete_lineage"][0]["model"], "b", "{json:#}");
        assert_eq!(json["incomplete_lineage"][0]["gaps"][0], "natural_join");
        assert!(
            out.markdown.contains("**Lineage incomplete**")
                && out.markdown.contains("- `b`: NATURAL join"),
            "{}",
            out.markdown
        );

        let unknown = empty_output().with_incomplete_lineage(None);
        let json = serde_json::to_value(&unknown).unwrap();
        assert!(json["incomplete_lineage"].is_null(), "{json:#}");
        assert!(
            json.as_object().unwrap().contains_key("incomplete_lineage"),
            "always written"
        );
        assert!(
            unknown
                .markdown
                .contains("Lineage completeness is not known"),
            "{}",
            unknown.markdown
        );

        let none = empty_output().with_incomplete_lineage(Some(Vec::new()));
        assert_eq!(none.markdown, empty_output().markdown);
        assert_eq!(
            serde_json::to_value(&none).unwrap()["incomplete_lineage"],
            serde_json::json!([])
        );

        for schema in [
            serde_json::to_value(schemars::schema_for!(CiDiffOutput)).unwrap(),
            serde_json::to_value(schemars::schema_for!(LineageDiffOutput)).unwrap(),
        ] {
            let required = schema["required"].as_array().unwrap();
            assert!(
                !required.iter().any(|r| r == "incomplete_lineage"),
                "{required:?}"
            );
            assert!(schema["properties"]["incomplete_lineage"].is_object());
        }
    }

    fn model_removed() -> BreakingFinding {
        BreakingFinding {
            change: BreakingChange::ModelRemoved {
                model: "poc.marts.orders".to_string(),
            },
            severity: BreakingSeverity::Breaking,
        }
    }

    #[test]
    fn no_structural_rows_still_reports_a_breaking_finding() {
        let clean = empty_output();
        assert!(
            clean.markdown.contains("No data changes detected"),
            "precondition: the structural renderer reports clean"
        );

        let output = empty_output().with_breaking_findings(vec![model_removed()]);
        assert!(
            !output.markdown.contains("No data changes detected"),
            "a breaking finding must not be posted as a clean report:\n{}",
            output.markdown
        );
        assert!(output.markdown.contains("breaking change(s)"));
        assert!(output.markdown.contains("BREAKING"));
        assert!(output.markdown.contains("poc.marts.orders"));
    }

    #[test]
    fn no_findings_leaves_the_structural_markdown_untouched() {
        let baseline = empty_output();
        let output = empty_output().with_breaking_findings(vec![]);
        assert_eq!(output.markdown, baseline.markdown);
        assert!(output.breaking_findings.is_empty());

        // Called directly (the human-output path does), an empty findings list
        // must not append an empty table.
        assert_eq!(
            markdown_with_findings(&baseline.markdown, true, &[]),
            baseline.markdown
        );
    }

    /// A clean structural verdict is decided by `DiffSummary::is_clean`, not by
    /// `models.is_empty()`. Rows that are all `Unchanged` are clean to the
    /// renderer while leaving the vec non-empty.
    #[test]
    fn all_unchanged_rows_still_replace_the_clean_verdict() {
        let structural = "### Rocky CI Diff\n\nNo data changes detected.\n";
        let rendered = markdown_with_findings(structural, true, &[model_removed()]);
        assert!(!rendered.contains("No data changes detected"));
        assert!(rendered.contains("breaking change(s)"));
    }

    /// A `|` or backtick in a model name must not break the table row it lands
    /// in — nothing validates `config.name` as a SQL identifier.
    #[test]
    fn findings_table_escapes_pipes_and_backticks() {
        let finding = BreakingFinding {
            change: BreakingChange::ModelRemoved {
                model: "poc.marts.or|ders`x".to_string(),
            },
            severity: BreakingSeverity::Breaking,
        };
        let rendered = markdown_with_findings("### Rocky CI Diff\n\n", false, &[finding]);
        let row = rendered
            .lines()
            .find(|l| l.contains("BREAKING"))
            .expect("a findings row");
        assert!(
            !row.contains('`') || row.matches('`').count() == 2,
            "row: {row}"
        );
        assert_eq!(
            row.matches(" | ").count(),
            1,
            "an unescaped pipe would split the row into extra cells: {row}"
        );
    }
}

#[cfg(test)]
mod failure_kind_tests {
    //! Mapping coverage for [`FailureKind`] against the warehouse connector
    //! enums. Each new Trino and BigQuery case crosses the core adapter
    //! wrapper used by warehouse methods.
    use super::*;
    type BqE = rocky_bigquery::connector::BigQueryError;
    use rocky_databricks::connector::ConnectorError as DbE;
    use rocky_snowflake::connector::ConnectorError as SnE;
    use rocky_trino::connector::TrinoError as TrE;

    fn assert_core_wrapped<E: std::error::Error + Send + Sync + 'static>(
        connector: E,
        kind: FailureKind,
    ) {
        let err = anyhow::Error::new(rocky_core::traits::AdapterError::new(connector))
            .context("warehouse statement failed");
        assert_eq!(classify_anyhow_error(&err), kind);
        assert_eq!(classify_anyhow_error_with_cooldown(&err), (kind, None));
    }

    #[test]
    fn trino_variants_classify_through_core_wrapper() {
        let cases = [
            (
                TrE::Auth(rocky_trino::auth::AuthError::NoAuth),
                FailureKind::AuthFailed,
            ),
            (
                TrE::HttpStatus {
                    status: 401,
                    message: String::new(),
                },
                FailureKind::AuthFailed,
            ),
            (
                TrE::HttpStatus {
                    status: 403,
                    message: String::new(),
                },
                FailureKind::AuthFailed,
            ),
            (
                TrE::HttpStatus {
                    status: 404,
                    message: String::new(),
                },
                FailureKind::NotFound,
            ),
            (
                TrE::HttpStatus {
                    status: 429,
                    message: String::new(),
                },
                FailureKind::QuotaExceeded,
            ),
            (
                TrE::HttpStatus {
                    status: 503,
                    message: String::new(),
                },
                FailureKind::Transient,
            ),
            (
                TrE::HttpStatus {
                    status: 400,
                    message: String::new(),
                },
                FailureKind::QueryRejected,
            ),
            (
                TrE::QueryFailed {
                    state: String::new(),
                    error_code: 1,
                    error_name: "TABLE_NOT_FOUND".into(),
                    message: String::new(),
                },
                FailureKind::NotFound,
            ),
            (
                TrE::QueryFailed {
                    state: String::new(),
                    error_code: 1,
                    error_name: "REMOTE_HOST_GONE".into(),
                    message: String::new(),
                },
                FailureKind::Transient,
            ),
            (
                TrE::QueryFailed {
                    state: String::new(),
                    error_code: 1,
                    error_name: "SYNTAX_ERROR".into(),
                    message: String::new(),
                },
                FailureKind::QueryRejected,
            ),
            // #2768: a query that may still run is never `Transient`.
            (
                TrE::Timeout {
                    timeout_secs: 30,
                    last_state: "RUNNING".into(),
                },
                FailureKind::Unknown,
            ),
            (
                TrE::Abandoned {
                    id: "q1".into(),
                    cancel: rocky_core::statement_cancel::AbandonCancel::Requested,
                    cause: Box::new(TrE::HttpStatus {
                        status: 503,
                        message: String::new(),
                    }),
                },
                FailureKind::Unknown,
            ),
            (
                TrE::MalformedResponse("missing rows".into()),
                FailureKind::Unknown,
            ),
            (
                TrE::UntrustedNextUri {
                    coordinator: "a".into(),
                    next: "b".into(),
                },
                FailureKind::Unknown,
            ),
            (TrE::ArrowEncodingUnavailable, FailureKind::Unknown),
            (TrE::ArrowDecode("bad IPC".into()), FailureKind::Unknown),
        ];
        for (error, kind) in cases {
            assert_core_wrapped(error, kind);
        }
        let http = reqwest::Client::new()
            .get("://invalid")
            .build()
            .unwrap_err();
        assert_core_wrapped(TrE::Http(http), FailureKind::ConnectionFailed);
    }

    #[test]
    fn bigquery_variants_classify_through_core_wrapper() {
        let api = |status: &str| BqE::ApiError {
            status: status.into(),
            message: String::new(),
        };
        let cases = [
            (
                BqE::Auth(rocky_bigquery::auth::AuthError::NoAuth),
                FailureKind::AuthFailed,
            ),
            (api("401 Unauthorized"), FailureKind::AuthFailed),
            (api("403 Forbidden"), FailureKind::AuthFailed),
            (api("404 Not Found"), FailureKind::NotFound),
            (api("429 Too Many Requests"), FailureKind::QuotaExceeded),
            (api("503 Service Unavailable"), FailureKind::Transient),
            (api("400 Bad Request"), FailureKind::QueryRejected),
            (api("missing jobReference"), FailureKind::Unknown),
            (
                BqE::JobError {
                    reason: "invalidQuery".into(),
                    message: String::new(),
                },
                FailureKind::QueryRejected,
            ),
            (
                BqE::LoadJobError {
                    reason: "invalid".into(),
                    message: String::new(),
                },
                FailureKind::QueryRejected,
            ),
            // #2768: a job that may still run is never `Transient`.
            (BqE::Timeout { timeout_secs: 30 }, FailureKind::Unknown),
            (
                BqE::Abandoned {
                    job_id: "j1".into(),
                    cancel: rocky_core::statement_cancel::AbandonCancel::Requested,
                    cause: Box::new(api("503 Service Unavailable")),
                },
                FailureKind::Unknown,
            ),
            (BqE::NoJobReference, FailureKind::Unknown),
            (
                BqE::ResultLost {
                    job_id: "j2".into(),
                    cause: Box::new(api("503 Service Unavailable")),
                },
                FailureKind::Unknown,
            ),
            (
                BqE::RetryBudgetExhausted { limit: 3 },
                FailureKind::QuotaExceeded,
            ),
            (
                BqE::StorageRead(rocky_bigquery::storage_read::StorageReadError::NoStreams),
                FailureKind::Unknown,
            ),
        ];
        for (error, kind) in cases {
            assert_core_wrapped(error, kind);
        }
        let http = reqwest::Client::new()
            .get("://invalid")
            .build()
            .unwrap_err();
        assert_core_wrapped(BqE::Http(http), FailureKind::ConnectionFailed);
    }

    #[test]
    fn framing_walks_core_wrapper_for_both_warehouses() {
        for (connector, status) in [(db_api(401), 401), (db_api(403), 403)] {
            let err = anyhow::Error::new(rocky_core::traits::AdapterError::new(connector))
                .context("running materialization");
            let framed = frame_warehouse_anyhow_error(&err, "cat.sch.tbl").unwrap();
            assert!(framed.contains(&format!("HTTP {status}")));
        }
        for (connector, status) in [(sn_api(401), 401), (sn_api(403), 403)] {
            let err = anyhow::Error::new(rocky_core::traits::AdapterError::new(connector))
                .context("running materialization");
            let framed = frame_warehouse_anyhow_error(&err, "cat.sch.tbl").unwrap();
            assert!(framed.contains(&format!("HTTP {status}")));
        }
    }

    fn db_api(status: u16) -> DbE {
        DbE::ApiError {
            status,
            body: String::new(),
        }
    }

    fn sn_api(status: u16) -> SnE {
        SnE::ApiError {
            status,
            body: String::new(),
        }
    }

    // ---- Databricks ConnectorError → FailureKind --------------------------

    #[test]
    fn databricks_auth_maps_to_auth_failed() {
        let e = DbE::Auth(rocky_databricks::auth::AuthError::NoAuthConfigured);
        assert_eq!(FailureKind::from(&e), FailureKind::AuthFailed);
    }

    #[test]
    fn databricks_statement_failed_maps_to_query_rejected() {
        let e = DbE::StatementFailed {
            id: "stmt-1".into(),
            message: "syntax error".into(),
        };
        assert_eq!(FailureKind::from(&e), FailureKind::QueryRejected);
    }

    /// #2768: a statement that timed out may still run (or have been
    /// accepted), so it is never reported as `Transient`.
    #[test]
    fn databricks_timeout_maps_to_unknown() {
        let e = DbE::Timeout {
            id: "stmt-1".into(),
            seconds: 30,
        };
        assert_eq!(FailureKind::from(&e), FailureKind::Unknown);
    }

    /// #2768: a statement the client stopped waiting on may still run, so it
    /// is never reported as `Transient` (an orchestrator would retry it),
    /// even when the poll error behind it was a 503 or a timeout.
    #[test]
    fn databricks_abandoned_maps_to_unknown() {
        for cause in [
            DbE::Timeout {
                id: "stmt-1".into(),
                seconds: 30,
            },
            DbE::ApiError {
                status: 503,
                body: "unavailable".into(),
            },
        ] {
            let e = DbE::Abandoned {
                id: "stmt-1".into(),
                cancel: rocky_core::statement_cancel::AbandonCancel::Requested,
                cause: Box::new(cause),
            };
            assert_eq!(FailureKind::from(&e), FailureKind::Unknown);
        }
    }

    #[test]
    fn databricks_canceled_maps_to_unknown() {
        let e = DbE::Canceled {
            id: "stmt-1".into(),
        };
        assert_eq!(FailureKind::from(&e), FailureKind::Unknown);
    }

    #[test]
    fn databricks_unexpected_state_maps_to_unknown() {
        let e = DbE::UnexpectedState {
            id: "stmt-1".into(),
            state: "FOO".into(),
        };
        assert_eq!(FailureKind::from(&e), FailureKind::Unknown);
    }

    #[test]
    fn databricks_api_error_401_403_maps_to_auth_failed() {
        assert_eq!(FailureKind::from(&db_api(401)), FailureKind::AuthFailed);
        assert_eq!(FailureKind::from(&db_api(403)), FailureKind::AuthFailed);
    }

    #[test]
    fn databricks_api_error_404_maps_to_not_found() {
        assert_eq!(FailureKind::from(&db_api(404)), FailureKind::NotFound);
    }

    #[test]
    fn databricks_api_error_429_maps_to_quota_exceeded() {
        assert_eq!(FailureKind::from(&db_api(429)), FailureKind::QuotaExceeded);
    }

    #[test]
    fn databricks_api_error_5xx_maps_to_transient() {
        for status in [500u16, 502, 503, 504, 599] {
            assert_eq!(
                FailureKind::from(&db_api(status)),
                FailureKind::Transient,
                "status {status}",
            );
        }
    }

    #[test]
    fn databricks_api_error_other_maps_to_query_rejected() {
        assert_eq!(FailureKind::from(&db_api(400)), FailureKind::QueryRejected);
        assert_eq!(FailureKind::from(&db_api(409)), FailureKind::QueryRejected);
    }

    #[test]
    fn databricks_circuit_breaker_maps_to_quota_exceeded() {
        // CircuitBreakerOpen is a budget-cap signal (sustained transient
        // pressure exhausted the breaker) — see the doc-comment on
        // `FailureKind::QuotaExceeded` and the dagster-side handler
        // keyed on `failure_kind == "quota-exceeded"`.
        let e = DbE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: None,
        };
        assert_eq!(FailureKind::from(&e), FailureKind::QuotaExceeded);
        let e = DbE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: Some(120),
        };
        assert_eq!(FailureKind::from(&e), FailureKind::QuotaExceeded);
        assert_eq!(cooldown_from_databricks(&e), Some(120));
    }

    #[test]
    fn databricks_retry_budget_exhausted_maps_to_quota_exceeded() {
        let e = DbE::RetryBudgetExhausted { limit: 10 };
        assert_eq!(FailureKind::from(&e), FailureKind::QuotaExceeded);
    }

    // ---- Snowflake ConnectorError → FailureKind ---------------------------

    #[test]
    fn snowflake_auth_maps_to_auth_failed() {
        let e = SnE::Auth(rocky_snowflake::auth::AuthError::NoAuthConfigured);
        assert_eq!(FailureKind::from(&e), FailureKind::AuthFailed);
    }

    #[test]
    fn snowflake_statement_failed_maps_to_query_rejected() {
        let e = SnE::StatementFailed {
            handle: "h-1".into(),
            message: "compile error".into(),
        };
        assert_eq!(FailureKind::from(&e), FailureKind::QueryRejected);
    }

    /// #2768: see `databricks_timeout_maps_to_unknown`.
    #[test]
    fn snowflake_timeout_maps_to_unknown() {
        let e = SnE::Timeout {
            handle: "h-1".into(),
            seconds: 60,
        };
        assert_eq!(FailureKind::from(&e), FailureKind::Unknown);
    }

    /// #2768: see `databricks_abandoned_maps_to_unknown`.
    #[test]
    fn snowflake_abandoned_maps_to_unknown() {
        let e = SnE::Abandoned {
            handle: "h-1".into(),
            cancel: rocky_core::statement_cancel::AbandonCancel::Requested,
            cause: Box::new(SnE::Timeout {
                handle: "h-1".into(),
                seconds: 60,
            }),
        };
        assert_eq!(FailureKind::from(&e), FailureKind::Unknown);
    }

    #[test]
    fn snowflake_api_error_401_403_maps_to_auth_failed() {
        assert_eq!(FailureKind::from(&sn_api(401)), FailureKind::AuthFailed);
        assert_eq!(FailureKind::from(&sn_api(403)), FailureKind::AuthFailed);
    }

    #[test]
    fn snowflake_api_error_404_maps_to_not_found() {
        assert_eq!(FailureKind::from(&sn_api(404)), FailureKind::NotFound);
    }

    #[test]
    fn snowflake_api_error_429_maps_to_quota_exceeded() {
        assert_eq!(FailureKind::from(&sn_api(429)), FailureKind::QuotaExceeded);
    }

    #[test]
    fn snowflake_api_error_5xx_maps_to_transient() {
        for status in [500u16, 502, 503, 504, 599] {
            assert_eq!(
                FailureKind::from(&sn_api(status)),
                FailureKind::Transient,
                "status {status}",
            );
        }
    }

    #[test]
    fn snowflake_api_error_other_maps_to_query_rejected() {
        assert_eq!(FailureKind::from(&sn_api(400)), FailureKind::QueryRejected);
        assert_eq!(FailureKind::from(&sn_api(422)), FailureKind::QueryRejected);
    }

    #[test]
    fn snowflake_circuit_breaker_maps_to_quota_exceeded() {
        // See the databricks counterpart above — breaker trips are a
        // budget-cap signal, not a one-off transient blip.
        let e = SnE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: None,
        };
        assert_eq!(FailureKind::from(&e), FailureKind::QuotaExceeded);
        let e = SnE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: Some(60),
        };
        assert_eq!(FailureKind::from(&e), FailureKind::QuotaExceeded);
        assert_eq!(cooldown_from_snowflake(&e), Some(60));
    }

    #[test]
    fn snowflake_retry_budget_exhausted_maps_to_quota_exceeded() {
        let e = SnE::RetryBudgetExhausted { limit: 10 };
        assert_eq!(FailureKind::from(&e), FailureKind::QuotaExceeded);
    }

    // ---- classify_anyhow_error chain walk --------------------------------

    #[test]
    fn classify_anyhow_walks_chain_for_databricks_connector_error() {
        let err = anyhow::Error::new(DbE::StatementFailed {
            id: "s".into(),
            message: "boom".into(),
        })
        .context("running materialization");
        assert_eq!(classify_anyhow_error(&err), FailureKind::QueryRejected);
    }

    #[test]
    fn classify_anyhow_walks_chain_for_snowflake_connector_error() {
        let err = anyhow::Error::new(SnE::ApiError {
            status: 503,
            body: "unavailable".into(),
        })
        .context("running materialization");
        assert_eq!(classify_anyhow_error(&err), FailureKind::Transient);
    }

    #[test]
    fn classify_anyhow_returns_unknown_when_no_connector_error_in_chain() {
        let err = anyhow::anyhow!("some non-connector failure");
        assert_eq!(classify_anyhow_error(&err), FailureKind::Unknown);
    }

    // ---- classify_anyhow_error_with_cooldown chain walk ------------------

    /// A typed breaker error inside a `rocky_core` `AdapterError`, as a
    /// warehouse adapter returns it, keeps its kind and cooldown — both
    /// through the bare-`AdapterError` entry point and (#2064) through the
    /// `anyhow::Error` chain walk a warehouse failure actually crosses on
    /// its way to `TableErrorOutput`.
    #[test]
    fn classify_adapter_error_with_cooldown_sees_the_connector_error_inside() {
        let err = rocky_core::traits::AdapterError::new(DbE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: Some(180),
        });
        assert_eq!(
            classify_adapter_error_with_cooldown(&err),
            (FailureKind::QuotaExceeded, Some(180)),
        );
        // The anyhow walk sees the SAME wrapper the bare check above does —
        // `classify_wrapped_adapter_cause` downcasts to `rocky_core`'s
        // `AdapterError` too, not only the SDK's.
        assert_eq!(
            classify_anyhow_error_with_cooldown(&anyhow::Error::new(
                rocky_core::traits::AdapterError::new(DbE::CircuitBreakerOpen {
                    consecutive_failures: 5,
                    cooldown_seconds: Some(180),
                })
            )),
            (FailureKind::QuotaExceeded, Some(180)),
        );
        assert_eq!(
            classify_adapter_error_with_cooldown(&rocky_core::traits::AdapterError::msg("boom")),
            (FailureKind::Unknown, None),
        );
    }

    #[test]
    fn classify_anyhow_with_cooldown_extracts_databricks_breaker_cooldown() {
        let conn_err = DbE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: Some(180),
        };
        let err = anyhow::Error::new(conn_err).context("running materialization");
        assert_eq!(
            classify_anyhow_error_with_cooldown(&err),
            (FailureKind::QuotaExceeded, Some(180)),
        );
    }

    #[test]
    fn classify_anyhow_with_cooldown_extracts_snowflake_breaker_cooldown() {
        let conn_err = SnE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: Some(60),
        };
        let err = anyhow::Error::new(conn_err).context("running materialization");
        assert_eq!(
            classify_anyhow_error_with_cooldown(&err),
            (FailureKind::QuotaExceeded, Some(60)),
        );
    }

    #[test]
    fn classify_anyhow_with_cooldown_returns_none_when_breaker_has_no_recovery_timeout() {
        // Manual-reset-only breakers (no `circuit_breaker_recovery_timeout_secs`
        // configured) trip with `cooldown_seconds: None` — kind still flips
        // to `QuotaExceeded` but the hint is absent.
        let conn_err = DbE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: None,
        };
        let err = anyhow::Error::new(conn_err);
        assert_eq!(
            classify_anyhow_error_with_cooldown(&err),
            (FailureKind::QuotaExceeded, None),
        );
    }

    #[test]
    fn classify_anyhow_with_cooldown_returns_none_for_non_breaker_failure() {
        let conn_err = DbE::ApiError {
            status: 503,
            body: "unavailable".into(),
        };
        let err = anyhow::Error::new(conn_err);
        assert_eq!(
            classify_anyhow_error_with_cooldown(&err),
            (FailureKind::Transient, None),
        );
    }

    #[test]
    fn classify_anyhow_with_cooldown_unwraps_adapter_error_wrapping_breaker() {
        // Mirrors the production path (#2064): a `WarehouseAdapter` method
        // wraps its `ConnectorError` in `rocky_core::traits::AdapterError`
        // (not the SDK's) before it crosses into anyhow — the cooldown
        // walker must descend through THIS wrapper just like its
        // FailureKind-only counterpart.
        let conn_err = DbE::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: Some(300),
        };
        let adapter_err = rocky_core::traits::AdapterError::new(conn_err);
        let err = anyhow::Error::new(adapter_err);
        assert_eq!(
            classify_anyhow_error_with_cooldown(&err),
            (FailureKind::QuotaExceeded, Some(300)),
        );
    }

    #[test]
    fn classify_anyhow_unwraps_adapter_error_wrapping_databricks_connector() {
        // Mirrors the production path (#2064): `execute_statement` et al.
        // wrap their `ConnectorError` in `rocky_core::traits::AdapterError`,
        // the type `WarehouseAdapter` methods actually return.
        let conn_err = DbE::ApiError {
            status: 429,
            body: String::new(),
        };
        let adapter_err = rocky_core::traits::AdapterError::new(conn_err);
        let err = anyhow::Error::new(adapter_err).context("execute_statement failed");
        assert_eq!(classify_anyhow_error(&err), FailureKind::QuotaExceeded);
    }

    /// The OTHER wrapper: `rocky_adapter_sdk::AdapterError` is not the
    /// `WarehouseAdapter` return type, but it is still a real production
    /// path (Databricks volume / Snowflake stage file staging — see
    /// `rocky-databricks/src/volume.rs`, `rocky-snowflake/src/stage.rs`), so
    /// the classifier must keep unwrapping it too.
    #[test]
    fn classify_anyhow_unwraps_adapter_error_wrapping_snowflake_connector() {
        let conn_err = SnE::ApiError {
            status: 503,
            body: "unavailable".into(),
        };
        let adapter_err = rocky_adapter_sdk::AdapterError::new(conn_err);
        let err = anyhow::Error::new(adapter_err).context("execute_statement failed");
        assert_eq!(classify_anyhow_error(&err), FailureKind::Transient);
    }

    // ---- Serialization contract ------------------------------------------

    #[test]
    fn failure_kind_serializes_to_kebab_case() {
        let cases = [
            (FailureKind::ConnectionFailed, "\"connection-failed\""),
            (FailureKind::AuthFailed, "\"auth-failed\""),
            (FailureKind::QueryRejected, "\"query-rejected\""),
            (FailureKind::Transient, "\"transient\""),
            (FailureKind::QuotaExceeded, "\"quota-exceeded\""),
            (FailureKind::NotFound, "\"not-found\""),
            (FailureKind::Unknown, "\"unknown\""),
        ];
        for (kind, expected) in cases {
            assert_eq!(
                serde_json::to_string(&kind).expect("serialize"),
                expected,
                "{kind:?}"
            );
        }
    }

    #[test]
    fn failure_kind_default_is_unknown() {
        assert_eq!(FailureKind::default(), FailureKind::Unknown);
    }

    // ---- run.rs-style conversion preserves typed variant ----------------
    //
    // These pin the conversion idiom now used in `commands/run.rs`. They
    // ensure that the way `run.rs` materializes its `anyhow::Error`s
    // (`.map_err(anyhow::Error::from)?` for bare wraps, and
    // `anyhow::Error::from(e).context(...)` for prefixed wraps) keeps the
    // typed `AdapterError` in the source chain so `classify_anyhow_error`
    // can downcast to it and map to the correct `FailureKind`. The old
    // `anyhow::anyhow!("{e}")` pattern stringified the typed error before
    // the wrap and made the classifier fall through to `Unknown`.
    //
    // Three connector variants are pinned to prove the wiring isn't
    // variant-specific.
    fn db_adapter_err(conn: DbE) -> rocky_adapter_sdk::AdapterError {
        rocky_adapter_sdk::AdapterError::new(conn)
    }

    fn sn_adapter_err(conn: SnE) -> rocky_adapter_sdk::AdapterError {
        rocky_adapter_sdk::AdapterError::new(conn)
    }

    #[test]
    fn run_path_bare_wrap_preserves_databricks_statement_failed() {
        // Mirrors `.map_err(anyhow::Error::from)?` on an
        // `AdapterResult<()>` returned from `WarehouseAdapter::execute_statement`.
        let result: rocky_adapter_sdk::AdapterResult<()> =
            Err(db_adapter_err(DbE::StatementFailed {
                id: "stmt-1".into(),
                message: "syntax error".into(),
            }));
        let err: anyhow::Error = result.map_err(anyhow::Error::from).unwrap_err();
        assert_eq!(classify_anyhow_error(&err), FailureKind::QueryRejected);
    }

    #[test]
    fn run_path_bare_wrap_preserves_snowflake_transient() {
        let result: rocky_adapter_sdk::AdapterResult<()> = Err(sn_adapter_err(SnE::ApiError {
            status: 503,
            body: "unavailable".into(),
        }));
        let err: anyhow::Error = result.map_err(anyhow::Error::from).unwrap_err();
        assert_eq!(classify_anyhow_error(&err), FailureKind::Transient);
    }

    #[test]
    fn run_path_bare_wrap_preserves_databricks_quota_exceeded() {
        let result: rocky_adapter_sdk::AdapterResult<()> = Err(db_adapter_err(DbE::ApiError {
            status: 429,
            body: String::new(),
        }));
        let err: anyhow::Error = result.map_err(anyhow::Error::from).unwrap_err();
        assert_eq!(classify_anyhow_error(&err), FailureKind::QuotaExceeded);
    }

    #[test]
    fn run_path_context_wrap_preserves_databricks_statement_failed() {
        // Mirrors `anyhow::Error::from(e).context(format!("..."))` used at
        // the run.rs bootstrap / model-failed / partition record sites.
        let adapter_err = db_adapter_err(DbE::StatementFailed {
            id: "stmt-1".into(),
            message: "compile error".into(),
        });
        let err = anyhow::Error::from(adapter_err).context(format!(
            "bootstrap of '{}' for model '{}' failed",
            "tgt", "m"
        ));
        assert_eq!(classify_anyhow_error(&err), FailureKind::QueryRejected);
    }

    #[test]
    fn run_path_context_wrap_preserves_snowflake_auth_failed() {
        let adapter_err = sn_adapter_err(SnE::ApiError {
            status: 401,
            body: String::new(),
        });
        let err = anyhow::Error::from(adapter_err).context("model 'orders' failed");
        assert_eq!(classify_anyhow_error(&err), FailureKind::AuthFailed);
    }

    #[test]
    fn run_path_unconverted_anyhow_macro_still_returns_unknown() {
        // Negative control: the old lossy pattern still drops the typed
        // variant. If this ever starts returning the typed kind, the
        // classifier behaviour shifted and the rest of these pins should
        // be reviewed.
        let adapter_err = db_adapter_err(DbE::StatementFailed {
            id: "stmt-1".into(),
            message: "syntax".into(),
        });
        let err = anyhow::anyhow!("{adapter_err}");
        assert_eq!(classify_anyhow_error(&err), FailureKind::Unknown);
    }

    // ---- EF8: user-facing framing of 403 / 401 ----------------------------

    #[test]
    fn frame_403_and_401_produce_distinct_actionable_messages() {
        // anyhow path (run.rs table errors): wrap the typed ConnectorError
        // through the SDK AdapterError, as the real run path does.
        let e403: anyhow::Error = db_adapter_err(db_api(403)).into();
        let e401: anyhow::Error = db_adapter_err(db_api(401)).into();

        let m403 = frame_warehouse_anyhow_error(&e403, "cat.sch.tbl").expect("403 must frame");
        let m401 = frame_warehouse_anyhow_error(&e401, "cat.sch.tbl").expect("401 must frame");

        // The whole point of keying on status (not FailureKind, which
        // collapses both to AuthFailed): the two messages differ.
        assert_ne!(m403, m401);
        assert!(m403.contains("permission denied"));
        assert!(m403.contains("cat.sch.tbl"));
        assert!(m401.contains("authentication rejected"));
    }

    #[test]
    fn frame_non_auth_status_falls_back_to_none() {
        // A 500 is not an auth failure — keep the raw error, don't frame.
        let e: anyhow::Error = db_adapter_err(db_api(500)).into();
        assert!(frame_warehouse_anyhow_error(&e, "t").is_none());
    }

    #[test]
    fn frame_adapter_error_path_for_doctor_ping() {
        // doctor pings return rocky_core::traits::AdapterError, whose inner
        // is reached via the new inner() accessor.
        let e = rocky_core::traits::AdapterError::new(db_api(403));
        let framed = frame_warehouse_adapter_error(&e, "warehouse_a").expect("403 frames");
        assert!(framed.contains("permission denied"));

        let e_sf = rocky_core::traits::AdapterError::new(sn_api(401));
        let framed_sf = frame_warehouse_adapter_error(&e_sf, "warehouse_b").expect("401 frames");
        assert!(framed_sf.contains("authentication rejected"));
    }
}
