//! The opt-in `rocky run --skip-unchanged` model-skip gate.
//!
//! The gate lets `rocky run` skip re-materializing a transformation model
//! when **both** of these look unchanged since the model's last *successful*
//! build:
//!
//! - **B2 — logic unchanged:** the model's cosmetic-invariant logic key
//!   ([`rocky_ir::ModelIr::skip_hash`]) matches the one stored on the prior
//!   successful [`ModelExecution`].
//! - **B3 — upstream data unchanged:** every upstream is provably stable —
//!   an upstream Rocky model that was *skipped* (not built) this run, or a
//!   raw source whose `MAX(ts)` (and, behind an opt-in, `COUNT(*)`) matches
//!   the signature recorded on the prior build.
//!
//! # The load-bearing safety rule
//!
//! A wrong skip is **silent production staleness** — the worst failure a
//! transformation engine can have. So the gate is, by construction:
//!
//! - **default-OFF** (see [`super::run::SkipGateConfig::is_active`]),
//! - **fail-safe** — *every* missing, unreadable, or ambiguous input resolves
//!   to **build**. There is exactly one code path that yields `Skip`, and it
//!   requires *all* of the clauses below to hold. Skipping a model on
//!   B2-alone (ignoring whether upstream data changed) is precisely the bug
//!   this module exists to prevent, so B2 and B3 are both mandatory.
//! - **never a correctness proof** — `skip_hash` equality and a stable
//!   freshness signature are *heuristics*. Non-deterministic SQL is screened
//!   out up front, and `--force-rebuild` always rebuilds.
//!
//! # Clauses (skip IFF all hold)
//!
//! - (A) the feature is enabled and this is not a force-rebuild / shadow run
//!   (checked by the caller via [`super::run::SkipGateConfig::is_active`]);
//! - (B) the model is **skip-eligible** — deterministic SQL (or an explicit
//!   per-model `deterministic = true`), a plain strategy (not
//!   `content_addressed` / `time_interval`), and `[skip] eligible != false`;
//! - (C) a prior **successful** `ModelExecution` exists (the single latest
//!   execution, and its `status == "success"`);
//! - (D) that prior execution carries a usable `skip_hash`;
//! - (E) the current IR canonicalises to a `skip_hash`;
//! - (F) (D) == (E) — **B2**;
//! - (G) every upstream is provably unchanged — **B3**.

use std::collections::HashMap;

use rocky_core::state::{ModelExecution, StateStore, UpstreamSig};
use rocky_core::traits::WarehouseAdapter;
use rocky_ir::ModelIr;

use crate::output::ModelSkipState;

/// This-run outcome for a model, threaded through [`super::run::execute_models`]
/// so a downstream model can see whether any upstream Rocky model was *built*
/// (data may have changed) versus *skipped* (data is unchanged by definition).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// The model was materialized this run — treat as a changed input for
    /// every downstream (clause G recursion).
    Built,
    /// The model was skipped this run — its output is identical to the prior
    /// successful build, so it is an unchanged input for downstreams.
    Skipped,
}

/// Why the gate reached a given build-or-skip outcome for one model.
///
/// One variant per *actual return point* in [`SkipGate::evaluate`] — the
/// reason is recorded at the point the gate decided, never re-derived, so the
/// surfaced justification cannot drift from what the gate did. Mirrors the
/// fail-closed [`super::reuse_decision::BuildReason`] pattern: each `Build`
/// variant names the first clause that did not hold (first-failing-point), and
/// there is exactly one `Skip` reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GateReason {
    // ---- Skip (the single all-clauses-hold path) ----
    /// Clauses (B)–(G) all held: logic key matched and every upstream is
    /// provably unchanged.
    Skipped,

    // ---- Build (first failing clause) ----
    /// (B) the model is not skip-eligible — explicit opt-out, a
    /// non-plain strategy (`content_addressed` / `time_interval`), or
    /// non-deterministic SQL.
    NotEligible,
    /// (G, source side) the model's upstreams could not be provably
    /// enumerated — a CTE, a subquery, a set operation, or any other shape
    /// the conservative lineage whitelist rejects — so B3 is unprovable.
    UpstreamsNotEnumerable,
    /// (C) no state store is available to read a prior baseline from.
    NoStateStore,
    /// (C) no prior successful build of this model exists to compare against.
    NoPriorBuild,
    /// (C) the latest recorded build of this model did not succeed, so it is
    /// not a trustworthy baseline.
    LastBuildNotSuccess,
    /// (D)/(E) the prior build or the current IR has no comparable logic key.
    NoLogicKey,
    /// (F) the model's logic key changed since the last build — **B2** failed.
    LogicChanged,
    /// (G) an upstream may have changed since the last build (an upstream
    /// Rocky model was rebuilt, or a raw source's freshness signature moved
    /// or could not be proven stable) — **B3** failed.
    UpstreamChanged,
}

impl GateReason {
    /// Stable lowercase token for structured logs / programmatic branching.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            GateReason::Skipped => "skipped_unchanged",
            GateReason::NotEligible => "not_eligible",
            GateReason::UpstreamsNotEnumerable => "upstreams_not_enumerable",
            GateReason::NoStateStore => "no_state_store",
            GateReason::NoPriorBuild => "no_prior_build",
            GateReason::LastBuildNotSuccess => "last_build_not_success",
            GateReason::NoLogicKey => "no_logic_key",
            GateReason::LogicChanged => "logic_changed",
            GateReason::UpstreamChanged => "upstream_changed",
        }
    }

    /// Short human-readable justification for the run output's per-model
    /// `reason` field. Phrased to read truthfully whichever way the gate went.
    pub(crate) fn message(self) -> &'static str {
        match self {
            GateReason::Skipped => "logic and upstream data unchanged since last build",
            GateReason::NotEligible => {
                "not skip-eligible (non-deterministic, opt-out, or special strategy)"
            }
            GateReason::UpstreamsNotEnumerable => {
                "upstreams not provably enumerable (e.g. CTE or subquery)"
            }
            GateReason::NoStateStore => "no state store to compare against",
            GateReason::NoPriorBuild => "no prior successful build to compare against",
            GateReason::LastBuildNotSuccess => "last build did not succeed",
            GateReason::NoLogicKey => "no comparable logic key",
            GateReason::LogicChanged => "model logic changed since last build",
            GateReason::UpstreamChanged => "upstream data may have changed since last build",
        }
    }
}

/// Outcome of evaluating the gate for one model. Both variants carry the
/// [`GateReason`] recorded at the decision point so the run output can surface
/// an accurate per-model justification.
pub(crate) enum GateDecision {
    /// Build the model. On a *successful* build the caller stamps `skip_state`
    /// onto the `MaterializationOutput` so the current logic key + upstream
    /// signatures are persisted for the next run's comparison. `reason` is the
    /// first clause that did not permit a skip.
    Build {
        skip_state: ModelSkipState,
        reason: GateReason,
    },
    /// Skip the model — do not re-materialize, do not advance any watermark
    /// or rowcount; the prior successful state stays authoritative.
    Skip { reason: GateReason },
}

/// Per-run gate context shared across the layer loop in `execute_models`.
///
/// Built once per run; its `verdict_map` accumulates as layers complete (the
/// per-layer barrier guarantees every upstream's verdict is recorded before a
/// downstream layer is gated).
pub(crate) struct SkipGate<'a> {
    /// Resolved gate configuration (feature flags, tolerances).
    cfg: super::run::SkipGateConfig,
    /// Lowercased identities that belong to a **project model** — either the
    /// model's name or its `catalog.schema.table` target. Lets B3 classify a
    /// referenced table as "produced by a Rocky model" (→ recursion verdict)
    /// vs "raw source" (→ `MAX(ts)`/`COUNT(*)` freshness probe).
    model_identities: std::collections::HashSet<String>,
    /// `model name` → resolved upstream **model** names (the DAG edges). The
    /// authoritative recursion signal — a name here is always a project model.
    depends_on: HashMap<String, Vec<String>>,
    /// This-run verdict per model. Read by clause G's recursion; written by
    /// the caller as each model is built or skipped.
    verdict_map: HashMap<String, Verdict>,
    /// Models that call a project user-defined function (`functions/`).
    /// Never eligible: the logic hash covers the model's SQL, not the bodies
    /// of the functions it calls, so a function-only edit would go unseen.
    function_callers: std::collections::HashSet<String>,
    /// Marker so the unused-lifetime bound is meaningful even if the borrow
    /// set changes; keeps the struct tied to the compile result's scope.
    _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> SkipGate<'a> {
    /// Build the gate context from the resolved config and the compiled
    /// project. Cheap — just two index maps over the model list.
    pub(crate) fn new(
        cfg: super::run::SkipGateConfig,
        project: &'a rocky_compiler::project::Project,
    ) -> Self {
        let mut model_identities = std::collections::HashSet::new();
        let mut depends_on = HashMap::with_capacity(project.models.len());
        for model in &project.models {
            model_identities.insert(model.config.name.to_lowercase());
            let t = &model.config.target;
            // Both the fully-qualified `catalog.schema.table` and the
            // schema-qualified `schema.table` form, since a referenced table
            // may be written either way.
            model_identities
                .insert(format!("{}.{}.{}", t.catalog, t.schema, t.table).to_lowercase());
            model_identities.insert(format!("{}.{}", t.schema, t.table).to_lowercase());
        }
        for node in &project.dag_nodes {
            depends_on.insert(node.name.clone(), node.depends_on.clone());
        }
        Self {
            cfg,
            model_identities,
            depends_on,
            verdict_map: HashMap::new(),
            function_callers: std::collections::HashSet::new(),
            _marker: std::marker::PhantomData,
        }
    }

    /// The resolved gate configuration (for the caller's `is_active()` guard).
    pub(crate) fn config(&self) -> &super::run::SkipGateConfig {
        &self.cfg
    }

    /// Record a model's this-run verdict (built or skipped). Must be called
    /// for every model before the next layer is gated.
    pub(crate) fn record(&mut self, model_name: &str, verdict: Verdict) {
        self.verdict_map.insert(model_name.to_string(), verdict);
    }

    /// Evaluate the gate for one model.
    ///
    /// Returns [`GateDecision::Skip`] only when every clause (B)–(G) holds.
    /// Any failure — non-eligible, no prior success, missing/unequal hash, an
    /// upstream that built this run, an unprovable upstream signal, or any
    /// state/warehouse read error — yields [`GateDecision::Build`] (carrying
    /// the freshly-computed signatures to persist on success).
    ///
    /// Always computes the current `skip_hash` + upstream signatures so the
    /// `Build` path can persist them; the work is cheap (one hash, one
    /// `SELECT MAX`/`COUNT` per raw source) and only runs when the gate is
    /// active.
    pub(crate) async fn evaluate(
        &self,
        model: &rocky_core::models::Model,
        typed_ir: &ModelIr,
        warehouse: &dyn WarehouseAdapter,
        state_store: Option<&StateStore>,
    ) -> GateDecision {
        // Current logic key + upstream signatures, needed for the Build path
        // regardless of the verdict. `None` upstream sigs ⇒ we could not
        // enumerate this model's raw-source upstreams (SQL won't parse) ⇒ B3
        // is unprovable ⇒ the model must build.
        let current_skip_hash = typed_ir.skip_hash().map(|h| h.to_hex().to_string());
        let upstream_sigs = self.compute_upstream_sigs(model, warehouse).await;
        let skip_state = ModelSkipState {
            skip_hash: current_skip_hash.clone(),
            upstream_freshness: upstream_sigs.clone().unwrap_or_default(),
        };
        // Build outcome carrying the first-failing-clause reason. The reason
        // is recorded at the return point so it cannot drift from the actual
        // decision (mirrors `reuse_decision::BuildReason`).
        let build = |reason: GateReason| GateDecision::Build {
            skip_state: skip_state.clone(),
            reason,
        };

        // (B) eligibility.
        if !self.is_eligible(model, typed_ir) {
            return build(GateReason::NotEligible);
        }

        // Raw-source upstreams must be enumerable to prove B3. A lineage shape
        // the conservative whitelist rejects (CTE, subquery, set op, …) or
        // unparseable SQL ⇒ unknown upstreams ⇒ build.
        let Some(upstream_sigs) = upstream_sigs else {
            return build(GateReason::UpstreamsNotEnumerable);
        };

        // State store is required to read a prior baseline. No store ⇒ build.
        let Some(store) = state_store else {
            return build(GateReason::NoStateStore);
        };

        // (C) a prior *successful* execution — the single latest execution,
        // which must itself be a success. We never scan past it for an older
        // success: a more recent failure must force a rebuild (the latest
        // build attempt is the authoritative baseline).
        //
        // The latest PRODUCTION execution (#2201). The gate only runs on
        // production runs, so its baseline must be a production build: a
        // shadow or branch build of the same SQL wrote another table, and
        // skipping on it would leave the production table stale. A run
        // recorded before runs carried a scope is not trusted either — where
        // it wrote is unknown, and a build is always safe.
        let prior = match store.get_model_history_matching(&model.config.name, 1, |run| {
            run.counts_as_production(rocky_core::state::UnrecordedScope::Exclude)
        }) {
            Ok(mut history) => history.pop(),
            Err(_) => return build(GateReason::NoPriorBuild),
        };
        let Some(prior) = prior else {
            return build(GateReason::NoPriorBuild);
        };
        if prior.status != "success" {
            return build(GateReason::LastBuildNotSuccess);
        }

        // (D)/(E)/(F) — B2. Both hashes present and equal.
        let (Some(prior_hash), Some(current_hash)) =
            (prior.skip_hash.as_deref(), current_skip_hash.as_deref())
        else {
            return build(GateReason::NoLogicKey);
        };
        if prior_hash != current_hash {
            return build(GateReason::LogicChanged);
        }

        // (G) — B3. Every upstream provably unchanged.
        if !self.upstream_unchanged(model, &prior, &upstream_sigs) {
            return build(GateReason::UpstreamChanged);
        }

        GateDecision::Skip {
            reason: GateReason::Skipped,
        }
    }

    /// Mark the models that call a project user-defined function as never
    /// eligible (see [`Self::function_callers`]).
    #[must_use]
    pub(crate) fn with_function_callers(
        mut self,
        callers: std::collections::HashSet<String>,
    ) -> Self {
        self.function_callers = callers;
        self
    }

    /// Clause (B): is this model eligible to be skipped at all?
    ///
    /// Requires a plain strategy, deterministic SQL (or an explicit
    /// `[skip] deterministic = true`), and `[skip] eligible != Some(false)`.
    fn is_eligible(&self, model: &rocky_core::models::Model, typed_ir: &ModelIr) -> bool {
        let skip_cfg = model.config.skip.as_ref();

        // Explicit opt-out always wins.
        if matches!(skip_cfg.and_then(|s| s.eligible), Some(false)) {
            return false;
        }

        // A UDF caller's output can change with no change to its own SQL,
        // even under `[skip] deterministic = true`.
        if self.function_callers.contains(&model.config.name) {
            return false;
        }

        // Plain strategy only: content_addressed + time_interval are excluded
        // (their write/partition semantics aren't modelled by B2∧B3). NOTE:
        // full_refresh IS eligible — a deterministic full_refresh whose logic
        // and inputs are unchanged re-produces byte-identical output.
        if !super::run::is_plain_strategy(model) {
            return false;
        }

        // Determinism: a per-model assertion overrides the static scan in
        // either direction; otherwise trust the conservative scan
        // (unknown function ⇒ non-deterministic ⇒ not eligible).
        match skip_cfg.and_then(|s| s.deterministic) {
            Some(declared) => declared,
            None => rocky_sql::determinism::is_deterministic(&typed_ir.sql),
        }
    }

    /// Clause (G): every upstream of `model` is provably unchanged.
    ///
    /// Two upstream kinds:
    /// - **Rocky-model upstreams** (`depends_on`): unchanged iff the model was
    ///   *skipped* this run. If it was *built* (or has no recorded verdict),
    ///   its data may have changed ⇒ the downstream rebuilds.
    /// - **Raw-source upstreams** (IR `source`/`sources` not produced by any
    ///   project model): unchanged iff the freshly-computed signature matches
    ///   the one stored on the prior build, within `lag_tolerance_seconds`.
    ///
    /// Any upstream we cannot *prove* unchanged ⇒ `false` ⇒ build.
    fn upstream_unchanged(
        &self,
        model: &rocky_core::models::Model,
        prior: &ModelExecution,
        current_sigs: &[UpstreamSig],
    ) -> bool {
        // An `incremental` model without a `lookback` that has a `unique_key`
        // or is not a plain copy of one table (#2795): its target's watermark can sit below a
        // raw source's `MAX(ts)`, and a late row in that gap is loaded by a
        // build while `MAX(ts)` and `COUNT(*)` both hold. No raw-source
        // signal proves it unchanged: always build. A model that reads only
        // project models still follows their verdicts, in the recursion below.
        if !current_sigs.is_empty() && max_ts_never_proves(model) {
            return false;
        }

        // A declared dependency on something that is not a model of this
        // project — a seed or load pipeline the `--dag` graph resolved
        // (#2138) — carries no signature the gate can compare, and the
        // compile drops it from the model graph, so the recursion below
        // never sees it. Its table may have just been reloaded: fail closed.
        if model
            .config
            .depends_on
            .iter()
            .any(|dep| !self.depends_on.contains_key(dep))
        {
            return false;
        }

        // Recursion: any upstream Rocky model built this run ⇒ changed input.
        if let Some(deps) = self.depends_on.get(&model.config.name) {
            for dep in deps {
                match self.verdict_map.get(dep) {
                    Some(Verdict::Skipped) => {} // unchanged — fine
                    // Built, or no verdict recorded (shouldn't happen given the
                    // per-layer barrier, but treat as changed ⇒ build).
                    _ => return false,
                }
            }
        }

        // Raw-source freshness: compare the current signatures against the
        // prior build's. Missing prior freshness ⇒ can't prove ⇒ build.
        let Some(prior_sigs) = prior.upstream_freshness.as_ref() else {
            return current_sigs.is_empty();
        };
        let prior_by_key: HashMap<&str, &UpstreamSig> = prior_sigs
            .iter()
            .map(|s| (s.upstream_key.as_str(), s))
            .collect();

        let max_ts_sufficient = max_ts_is_sufficient(&model.config.strategy);
        for cur in current_sigs {
            let Some(prev) = prior_by_key.get(cur.upstream_key.as_str()) else {
                // An upstream with no prior signature can't be proven stable.
                return false;
            };
            if !self.sig_unchanged(prev, cur, max_ts_sufficient) {
                return false;
            }
        }
        true
    }

    /// Compare a stored vs current upstream signature for stability.
    ///
    /// Stable iff the applicable signal proves no movement:
    /// - `MAX(ts)`: both present, not lower than the prior reading, and
    ///   within `lag_tolerance_seconds`;
    /// - else `COUNT(*)` (only when `skip_rowcount_fallback` and both present
    ///   and equal).
    ///
    /// A signature carrying neither a usable timestamp nor (when enabled) a
    /// rowcount is **unprovable** ⇒ `false` ⇒ build.
    ///
    /// When `max_ts_sufficient` is `false` (see [`max_ts_is_sufficient`]),
    /// both readings must be present and within tolerance, and then the
    /// rowcount fallback decides. A missing reading means changed.
    fn sig_unchanged(
        &self,
        prev: &UpstreamSig,
        cur: &UpstreamSig,
        max_ts_sufficient: bool,
    ) -> bool {
        // Watermark first (the stronger signal).
        if let (Some(prev_ts), Some(cur_ts)) = (prev.max_ts, cur.max_ts) {
            if !watermark_within_tolerance(prev_ts, cur_ts, self.cfg.lag_tolerance_seconds) {
                return false;
            }
            if max_ts_sufficient {
                return true;
            }
        } else if !max_ts_sufficient {
            // A model that needs both signals has no proof without both
            // readings: a failed probe never hands the decision to COUNT.
            return false;
        }
        // Rowcount fallback, only when explicitly enabled.
        if self.cfg.rowcount_fallback
            && let (Some(prev_n), Some(cur_n)) = (prev.row_count, cur.row_count)
        {
            return prev_n == cur_n;
        }
        // No usable signal ⇒ cannot prove unchanged.
        false
    }

    /// Compute the current freshness signature for every **raw-source**
    /// upstream of `model` — the tables it reads in `FROM`/`JOIN` that are
    /// NOT produced by a project model (those are covered by the B3 recursion
    /// verdict, not a freshness query).
    ///
    /// Returns `None` when the model's upstreams cannot be fully enumerated —
    /// an unknown / incomplete upstream set is unprovable, so the caller must
    /// build. The model's lineage must be **provably complete** for the simple
    /// FROM/JOIN walk before the enumerated source set is trusted:
    /// [`rocky_sql::lineage_complete::lineage_is_provably_complete`] is a
    /// conservative whitelist — only a single plain `SELECT` over bare tables,
    /// with no CTEs and no sub-queries anywhere, is accepted. Anything else
    /// (a subquery in `FROM`, a `PIVOT`/`UNNEST`/nested-join table-factor, an
    /// `IN (SELECT …)` / `EXISTS` / scalar sub-select, a CTE, a set operation,
    /// or any future construct the lineage walk would silently drop) forces
    /// `None` ⇒ build. The lineage walk records a dropped table-factor as the
    /// opaque `(subquery)` marker (derived tables) or nothing at all (the other
    /// variants), so its source set could be incomplete — and proving B3
    /// against an upstream we never examined is exactly the silent-staleness
    /// bug the gate exists to prevent.
    ///
    /// For each raw source we read `MAX(<ts>)` when the model declares a
    /// timestamp column (the incremental strategy) and `COUNT(*)`
    /// when `skip_rowcount_fallback` is enabled. Read failures leave the
    /// corresponding field `None` (⇒ that upstream is later judged unprovable
    /// ⇒ build) — they never collapse to "stable".
    async fn compute_upstream_sigs(
        &self,
        model: &rocky_core::models::Model,
        warehouse: &dyn WarehouseAdapter,
    ) -> Option<Vec<UpstreamSig>> {
        let ts_column = strategy_timestamp_column(&model.config.strategy);

        // Completeness gate (whitelist): trust the plain FROM/JOIN enumeration
        // only when the SQL is a shape for which that walk provably surfaces
        // *every* upstream — a single plain `SELECT` over bare tables, no CTEs,
        // no sub-queries anywhere. Anything else (subquery in FROM,
        // PIVOT/UNNEST/nested-join, IN/EXISTS/scalar sub-select, CTE, set op,
        // or any future construct the lineage walk would silently drop) is
        // unprovable ⇒ `None` ⇒ the caller builds. This is the load-bearing
        // fail-safe against skipping on an upstream we never examined.
        if !rocky_sql::lineage_complete::lineage_is_provably_complete(&model.sql) {
            return None;
        }

        // Enumerate the tables the model reads. Unparseable SQL ⇒ `None` ⇒ the
        // caller builds (we can't prove inputs are unchanged). The completeness
        // gate above already guarantees the source set is exhaustive; we use
        // `extract_lineage` (not `referenced_tables`) so the `(subquery)`
        // marker is preserved rather than silently dropped, as defence in depth.
        let lineage = rocky_sql::lineage::extract_lineage(&model.sql).ok()?;

        let mut sigs = Vec::new();
        for source in &lineage.source_tables {
            let name = &source.name;
            // Belt-and-braces: the completeness gate already rejects any model
            // whose FROM is a subquery, so this marker should never appear here
            // — but if it ever did, we still cannot enumerate the real
            // upstreams ⇒ unprovable ⇒ build.
            if name == "(subquery)" {
                return None;
            }
            let lname = name.to_lowercase();
            // Produced by a project model ⇒ governed by the recursion verdict,
            // not a freshness probe. Match by model name or target identity.
            if self.model_identities.contains(&lname) {
                continue;
            }

            // `name` is already a (possibly-qualified) table reference. It came
            // from the parsed AST, so the components are valid identifiers; we
            // interpolate it directly (the per-component validation lives in
            // `query_max_ts` for the ts column, the only user-typed part).
            let max_ts = match ts_column {
                Some(col) => query_max_ts(warehouse, name.as_str(), col).await,
                None => None,
            };
            let row_count = if self.cfg.rowcount_fallback {
                query_row_count(warehouse, name.as_str()).await
            } else {
                None
            };

            sigs.push(UpstreamSig {
                upstream_key: lname,
                max_ts,
                row_count,
                // The plain-strategy skip gate captures freshness only; the
                // consumer-side per-column baseline is content-addressed-path
                // only (recorded by the content-addressed runner).
                consumed_column_hashes: None,
            });
        }
        Some(sigs)
    }
}

/// Decide whether a `MAX(ts)` reading counts as unchanged since the prior one.
///
/// The gap is compared at full precision, never rounded: a watermark that
/// moved by 500 ms has moved, so with the default tolerance of `0` only an
/// identical reading counts as unchanged. (An earlier version compared
/// `num_seconds()`, which truncates toward zero and so let any sub-second
/// advance skip the model.)
///
/// A watermark that went backwards is always a change, whatever the
/// tolerance. A lower `MAX(ts)` means rows were deleted or the table was
/// reloaded, never a late-arriving micro-update. The tolerance covers only
/// a forward move.
fn watermark_within_tolerance(
    prev: chrono::DateTime<chrono::Utc>,
    cur: chrono::DateTime<chrono::Utc>,
    tolerance_seconds: u64,
) -> bool {
    if cur < prev {
        return false;
    }
    let gap = cur - prev;
    // A tolerance too large for `TimeDelta` covers every representable gap.
    i64::try_from(tolerance_seconds)
        .ok()
        .and_then(chrono::TimeDelta::try_seconds)
        .is_none_or(|tolerance| gap <= tolerance)
}

/// Whether an unchanged `MAX(ts)` is enough to call a source unchanged for
/// this strategy.
///
/// Not for an `incremental` model with a `lookback`. Its build re-reads the
/// rows below the watermark, so a late row or an update inside the lookback
/// window changes its output while the source `MAX(ts)` stays put. For it a
/// moved `MAX(ts)` still means build, but an unchanged one only lets the
/// rowcount fallback decide. A `lookback` of `0` re-reads nothing, so it is
/// no lookback here.
fn max_ts_is_sufficient(strategy: &rocky_core::models::StrategyConfig) -> bool {
    !matches!(
        strategy,
        rocky_core::models::StrategyConfig::Incremental {
            lookback: Some(lb),
            ..
        } if lb.amount > 0
    )
}

/// Whether no raw-source signal can prove this model unchanged: an
/// `incremental` model without a `lookback` that is not a plain copy of one
/// table ([`copies_every_source_row`], #2795), or that has a `unique_key`.
///
/// Its build reads only the rows above the target's own `MAX(ts)`. When the
/// SQL drops rows, that watermark can sit below the source `MAX(ts)`, so a
/// late row between the two changes the output while the source `MAX(ts)`
/// and `COUNT(*)` stay put. A `lookback` of `0` is no lookback (the build
/// re-reads nothing), so it counts here too. A model with a real lookback
/// keeps its own rule ([`max_ts_is_sufficient`]).
///
/// A `unique_key` build upserts on the key; it does not copy. When one batch
/// holds two rows for a key, the upsert can keep the older one, which also leaves the
/// target's watermark below the source `MAX(ts)`.
fn max_ts_never_proves(model: &rocky_core::models::Model) -> bool {
    let rocky_core::models::StrategyConfig::Incremental {
        timestamp_column,
        unique_key,
        filter_column,
        lookback,
        on_schema_change: _,
    } = &model.config.strategy
    else {
        return false;
    };
    if lookback.is_some_and(|lb| lb.amount > 0) {
        return false;
    }
    if !unique_key.is_empty() {
        return true;
    }
    let Some(ts) = timestamp_column.as_deref() else {
        return true;
    };
    !copies_every_source_row(&model.sql, ts, filter_column.as_deref())
}

/// Whether every warehouse lexes `sql` as the parser does, so no clause can
/// hide in a part the two read differently. Refused:
/// - a backslash (string, identifier and comment escapes differ);
/// - a carriage return without a line feed, any other control character
///   except a tab or line feed, and non-ASCII whitespace (a warehouse can end
///   a `--` comment there);
/// - a block comment that holds `/*` (some warehouses nest comments);
/// - any token but a bare or backtick-quoted word, `,` `.` `*` `(` `)` `;`
///   `@`, whitespace and comments, so no string or double-quoted name.
fn lexes_plainly(sql: &str) -> bool {
    use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};

    let plain_char = |c: char| match c {
        '\\' => false,
        '\t' | '\n' | '\r' => true,
        _ => !c.is_control() && (c.is_ascii() || !c.is_whitespace()),
    };
    if !sql.chars().all(plain_char) || sql.replace("\r\n", "\n").contains('\r') {
        return false;
    }
    let Ok(tokens) = Tokenizer::new(&rocky_sql::dialect::DatabricksDialect, sql).tokenize() else {
        return false;
    };
    tokens.iter().all(|token| match token {
        Token::Word(word) => matches!(word.quote_style, None | Some('`')),
        // `/*/` inside the comment opens a nested one for a nesting lexer.
        Token::Whitespace(Whitespace::MultiLineComment(comment)) => {
            !comment.contains("/*") && !comment.ends_with('/')
        }
        Token::Whitespace(_)
        | Token::Comma
        | Token::Period
        | Token::Mul
        | Token::LParen
        | Token::RParen
        | Token::SemiColon
        | Token::AtSign
        | Token::EOF => true,
        _ => false,
    })
}

/// Whether `sql` is provably a plain copy of one table: every source row,
/// with the watermark column `ts` unchanged, and `@incremental_filter`
/// comparing that column.
///
/// A whitelist, so anything not matched is not a plain copy:
/// - text every warehouse lexes as the parser does ([`lexes_plainly`]);
/// - one `SELECT` over one table name, with no `JOIN`, table function,
///   alias without `AS`, alias column list, sample, partition, time travel,
///   hint or `ONLY`;
/// - no `WITH`, and no `WHERE` other than a lone `@incremental_filter`
///   placeholder (the watermark filter itself);
/// - no `PREWHERE`, `GROUP BY`, `HAVING`, `QUALIFY`, `DISTINCT`, `TOP`,
///   `LIMIT`, `OFFSET`, `FETCH`, lock (`FOR UPDATE`) or other trailing
///   clause; `ORDER BY` only over columns, without `WITH FILL`;
/// - a projection of plain columns, `*` or `table.*` (`EXCEPT` and `EXCLUDE`
///   allowed), with no other column renamed to `ts`;
/// - a qualified column, `*` or `filter_column` only when the qualifier is
///   the table's alias or, with no alias, its trailing name parts, so a
///   struct field is never read as a column;
/// - no `filter_column` other than `ts`.
///
/// Names compare in their exact case: a warehouse can hold `ts` and `TS`.
///
/// An unparseable body is not a plain copy. The `Query`, `Select` and table
/// structs are destructured in full, so a new parser field must be accepted
/// or refused here before this compiles.
fn copies_every_source_row(sql: &str, ts: &str, filter_column: Option<&str>) -> bool {
    use sqlparser::ast::{
        Expr, GroupByExpr, Ident, ObjectName, ObjectNamePart, OrderBy, OrderByKind, Query, Select,
        SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableAlias, TableFactor,
        TableWithJoins, Value, WildcardAdditionalOptions,
    };

    if !lexes_plainly(sql) {
        return false;
    }
    let Ok(Statement::Query(query)) = rocky_sql::parser::parse_single_statement(sql) else {
        return false;
    };
    let Query {
        with: None,
        body,
        order_by,
        limit_clause: None,
        fetch: None,
        locks,
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators,
    } = query.as_ref()
    else {
        return false;
    };
    if !locks.is_empty() || !pipe_operators.is_empty() {
        return false;
    }
    let SetExpr::Select(select) = body.as_ref() else {
        return false;
    };
    let Select {
        select_token: _,
        optimizer_hints,
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: _,
        projection,
        exclude: None,
        into: None,
        from,
        lateral_views,
        prewhere: None,
        selection,
        connect_by,
        group_by: GroupByExpr::Expressions(group_exprs, group_modifiers),
        cluster_by,
        distribute_by,
        sort_by,
        having: None,
        named_window,
        qualify: None,
        window_before_qualify: _,
        value_table_mode: None,
        flavor: _,
    } = select.as_ref()
    else {
        return false;
    };
    if !(optimizer_hints.is_empty()
        && lateral_views.is_empty()
        && connect_by.is_empty()
        && group_exprs.is_empty()
        && group_modifiers.is_empty()
        && cluster_by.is_empty()
        && distribute_by.is_empty()
        && sort_by.is_empty()
        && named_window.is_empty())
    {
        return false;
    }
    let [TableWithJoins { relation, joins }] = from.as_slice() else {
        return false;
    };
    let TableFactor::Table {
        name: ObjectName(name_parts),
        alias,
        args: None,
        with_hints,
        version: None,
        with_ordinality: false,
        partitions,
        json_path: None,
        sample: None,
        index_directives,
        inheritance: None,
    } = relation
    else {
        return false;
    };
    if !(joins.is_empty()
        && with_hints.is_empty()
        && partitions.is_empty()
        && index_directives.is_empty())
    {
        return false;
    }
    let alias = match alias {
        None => None,
        Some(TableAlias {
            explicit: true,
            name,
            columns,
            at: None,
        }) if columns.is_empty() => Some(name),
        Some(_) => return false,
    };
    let part_ident = |part: &'_ ObjectNamePart| -> Option<Ident> {
        match part {
            ObjectNamePart::Identifier(ident) => Some(ident.clone()),
            ObjectNamePart::Function(_) => None,
        }
    };
    let Some(table) = name_parts
        .iter()
        .map(part_ident)
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    // The names a qualifier may use: the alias, or else the table's own
    // trailing name parts.
    let is_table = |qualifier: &[&str]| -> bool {
        let names: Vec<&Ident> = match alias {
            Some(alias) => vec![alias],
            None => table.iter().collect(),
        };
        !qualifier.is_empty()
            && qualifier.len() <= names.len()
            && names[names.len() - qualifier.len()..]
                .iter()
                .zip(qualifier)
                .all(|(name, q)| name.value == *q)
    };
    let column_ref = |parts: &[Ident]| -> Option<Ident> {
        let (column, qualifier) = parts.split_last()?;
        let qualifier: Vec<&str> = qualifier.iter().map(|q| q.value.as_str()).collect();
        (qualifier.is_empty() || is_table(&qualifier)).then(|| column.clone())
    };
    let column = |expr: &Expr| match expr {
        Expr::Identifier(ident) => Some(ident.clone()),
        Expr::CompoundIdentifier(parts) => column_ref(parts),
        _ => None,
    };
    let plain_wildcard = |opts: &WildcardAdditionalOptions| {
        let WildcardAdditionalOptions {
            wildcard_token: _,
            // These three only remove columns.
            opt_ilike: _,
            opt_exclude: _,
            opt_except: _,
            opt_replace,
            opt_rename,
            opt_alias,
        } = opts;
        opt_replace.is_none() && opt_rename.is_none() && opt_alias.is_none()
    };
    let plain_projection = projection.iter().all(|item| match item {
        SelectItem::UnnamedExpr(expr) => column(expr).is_some(),
        SelectItem::ExprWithAlias { expr, alias } => {
            column(expr).is_some_and(|col| !alias.value.eq_ignore_ascii_case(ts) || col.value == ts)
        }
        SelectItem::ExprWithAliases { .. } => false,
        SelectItem::Wildcard(opts) => plain_wildcard(opts),
        SelectItem::QualifiedWildcard(
            SelectItemQualifiedWildcardKind::ObjectName(ObjectName(parts)),
            opts,
        ) => {
            parts
                .iter()
                .map(part_ident)
                .collect::<Option<Vec<_>>>()
                .is_some_and(|parts| {
                    let qualifier: Vec<&str> = parts.iter().map(|q| q.value.as_str()).collect();
                    is_table(&qualifier)
                })
                && plain_wildcard(opts)
        }
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(_), _) => false,
    });
    // `ORDER BY` drops no row, but an expression in it can (a set-returning
    // function), and `WITH FILL` adds rows.
    let plain_order = match order_by {
        None => true,
        Some(OrderBy {
            kind,
            interpolate: None,
        }) => match kind {
            OrderByKind::All(_) => true,
            OrderByKind::Expressions(exprs) => exprs.iter().all(|order| {
                order.with_fill.is_none()
                    && matches!(
                        order.expr,
                        Expr::Identifier(_) | Expr::CompoundIdentifier(_)
                    )
            }),
        },
        Some(_) => false,
    };
    let lone_placeholder = |expr: &Expr| {
        matches!(expr, Expr::Value(v) if matches!(&v.value, Value::Placeholder(p)
            if p == rocky_core::incremental_filter::PLACEHOLDER))
    };
    // The placeholder compares `filter_column` when set (`<column>` or
    // `<table>.<column>`). Another column breaks the proof.
    let filter_compares_ts = filter_column.is_none_or(|filter| {
        let mut qualifier: Vec<&str> = filter.split('.').collect();
        qualifier.pop().is_some_and(|col| col == ts)
            && (qualifier.is_empty() || is_table(&qualifier))
    });
    plain_projection
        && plain_order
        && filter_compares_ts
        && selection.as_ref().is_none_or(lone_placeholder)
}

/// The timestamp column a strategy tracks, if any. Used to issue the B3
/// `SELECT MAX(<col>)` watermark probe against raw sources.
fn strategy_timestamp_column(strategy: &rocky_core::models::StrategyConfig) -> Option<&str> {
    match strategy {
        rocky_core::models::StrategyConfig::Incremental {
            timestamp_column, ..
        } => timestamp_column.as_deref(),
        rocky_core::models::StrategyConfig::Microbatch {
            timestamp_column, ..
        } => Some(timestamp_column.as_str()),
        _ => None,
    }
}

/// `SELECT MAX(<ts>) FROM <ref>`, parsed to a UTC timestamp. `None` on any
/// failure / NULL / unparseable value — the fail-safe so a flaky probe forces
/// a rebuild rather than a wrong skip.
async fn query_max_ts(
    warehouse: &dyn WarehouseAdapter,
    table_ref: &str,
    ts_column: &str,
) -> Option<chrono::DateTime<chrono::Utc>> {
    if rocky_sql::validation::validate_identifier(ts_column).is_err() {
        return None;
    }
    let sql = format!(
        "SELECT {} FROM {table_ref}",
        warehouse.dialect().max_aggregate(ts_column)
    );
    let result = warehouse.execute_query(&sql).await.ok()?;
    let cell = result.rows.first().and_then(|r| r.first())?;
    cell.as_str().and_then(super::run::parse_timestamp_cell)
}

/// `SELECT COUNT(*) FROM <ref>`. `None` on any failure / unparseable value.
async fn query_row_count(warehouse: &dyn WarehouseAdapter, table_ref: &str) -> Option<u64> {
    let sql = format!("SELECT COUNT(*) FROM {table_ref}");
    let result = warehouse.execute_query(&sql).await.ok()?;
    let cell = result.rows.first().and_then(|r| r.first())?;
    match cell {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.parse::<u64>().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2138 × skip gate (red-team finding): under `--dag` a model's
    /// `depends_on` may name a seed the compile drops from the model graph.
    /// The seed may have just reloaded and carries no signature, so the gate
    /// must not treat the model's inputs as unchanged. Control: the same
    /// model without that dependency, against the same empty baseline, is
    /// unchanged.
    #[test]
    fn a_declared_dependency_outside_the_project_is_never_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let models = dir.path();
        std::fs::write(models.join("stg.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("stg.toml"),
            "name = \"stg\"\ndepends_on = [\"countries\"]\n\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"stg\"\n",
        )
        .unwrap();
        std::fs::write(models.join("plain.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("plain.toml"),
            "name = \"plain\"\n\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"plain\"\n",
        )
        .unwrap();
        let compiled = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
            models_dir: models.to_path_buf(),
            external_dependencies: std::collections::BTreeSet::from(["countries".to_string()]),
            ..Default::default()
        })
        .expect("the external name is accepted");
        let gate = SkipGate::new(
            super::super::run::SkipGateConfig {
                feature_enabled: true,
                force_rebuild: false,
                rowcount_fallback: false,
                lag_tolerance_seconds: 0,
                shadow_or_branch: false,
                full_refresh: false,
                tests_on_run: Default::default(),
                test_batching: Default::default(),
            },
            &compiled.project,
        );
        let prior: ModelExecution = serde_json::from_value(serde_json::json!({
            "model_name": "stg",
            "started_at": "2026-05-01T00:00:00Z",
            "finished_at": "2026-05-01T00:00:00Z",
            "duration_ms": 1,
            "rows_affected": null,
            "status": "success",
            "sql_hash": "h",
            "upstream_freshness": [],
        }))
        .unwrap();
        let stg = compiled.project.model("stg").unwrap();
        let plain = compiled.project.model("plain").unwrap();
        assert!(!gate.upstream_unchanged(stg, &prior, &[]));
        assert!(gate.upstream_unchanged(plain, &prior, &[]));
    }

    /// Every `GateReason` carries a stable, distinct log token and a
    /// non-empty human message. Guards against a silent reason-table drift
    /// (a trust-sensitive surface: a misleading reason is worse than none).
    /// A model that calls a project UDF is never eligible — not even under
    /// `[skip] deterministic = true` — because its logic hash covers its own
    /// SQL, not the function bodies it calls.
    #[test]
    fn udf_callers_are_never_eligible() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(
            tmp.path().join("m.sql"),
            "SELECT cents_to_dollars(amount) AS usd FROM raw.orders",
        )
        .unwrap();
        std::fs::write(
            tmp.path().join("m.toml"),
            "[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"c\"\n\
             schema = \"s\"\n[skip]\ndeterministic = true\n",
        )
        .unwrap();
        let models = rocky_core::models::load_models_from_dir(tmp.path(), None).unwrap();
        let project = rocky_compiler::project::Project::from_models(models).unwrap();
        let model = project.model("m").unwrap().clone();
        let ir = model.to_model_ir();
        let cfg = super::super::run::SkipGateConfig {
            feature_enabled: true,
            force_rebuild: false,
            rowcount_fallback: false,
            lag_tolerance_seconds: 0,
            shadow_or_branch: false,
            full_refresh: false,
            tests_on_run: Default::default(),
            test_batching: Default::default(),
        };
        let gate = SkipGate::new(cfg, &project);
        assert!(
            gate.is_eligible(&model, &ir),
            "the assertion alone makes it eligible"
        );
        let gate = SkipGate::new(cfg, &project)
            .with_function_callers(std::iter::once("m".to_string()).collect());
        assert!(!gate.is_eligible(&model, &ir));
    }

    /// B3a finding: a watermark that advanced by less than one second has
    /// moved. With the default tolerance of `0`, only an identical reading is
    /// unchanged; a tolerance compares the exact gap, in both directions.
    #[test]
    fn a_sub_second_watermark_advance_is_a_change() {
        use chrono::{TimeDelta, TimeZone, Utc};
        let prev = Utc.with_ymd_and_hms(2026, 11, 15, 12, 0, 0).unwrap();
        let half = TimeDelta::milliseconds(500);

        assert!(watermark_within_tolerance(prev, prev, 0));
        assert!(!watermark_within_tolerance(prev, prev + half, 0));
        assert!(!watermark_within_tolerance(prev, prev - half, 0));
        assert!(!watermark_within_tolerance(
            prev,
            prev + TimeDelta::microseconds(1),
            0
        ));

        assert!(watermark_within_tolerance(prev, prev + half, 1));
        // Backwards is a change at any tolerance: rows left the table.
        assert!(!watermark_within_tolerance(prev, prev - half, 60));
        assert!(!watermark_within_tolerance(
            prev,
            prev - TimeDelta::seconds(30),
            60
        ));
        assert!(watermark_within_tolerance(
            prev,
            prev + TimeDelta::seconds(30),
            60
        ));
        assert!(watermark_within_tolerance(
            prev,
            prev + TimeDelta::seconds(1),
            1
        ));
        assert!(!watermark_within_tolerance(
            prev,
            prev + TimeDelta::seconds(1) + TimeDelta::microseconds(1),
            1
        ));
        assert!(watermark_within_tolerance(
            prev,
            prev + TimeDelta::days(365 * 100),
            u64::MAX
        ));
        // Fits an `i64` but not a `TimeDelta` in seconds: the second overflow path.
        assert!(watermark_within_tolerance(
            prev,
            prev + TimeDelta::days(365 * 100),
            i64::MAX as u64
        ));
    }

    /// The same finding through the gate's own comparison: a stored and a
    /// current signature 500 ms apart are not unchanged at the default
    /// tolerance, so the model builds.
    #[test]
    fn sig_unchanged_treats_a_sub_second_advance_as_changed() {
        let project = rocky_compiler::project::Project::from_models(Vec::new()).unwrap();
        let gate = SkipGate::new(
            super::super::run::SkipGateConfig {
                feature_enabled: true,
                force_rebuild: false,
                rowcount_fallback: false,
                lag_tolerance_seconds: 0,
                shadow_or_branch: false,
                full_refresh: false,
                tests_on_run: Default::default(),
                test_batching: Default::default(),
            },
            &project,
        );
        let sig = |ts: &str| -> UpstreamSig {
            serde_json::from_value(serde_json::json!({
                "upstream_key": "c.raw.orders",
                "max_ts": ts,
            }))
            .unwrap()
        };
        let prev = sig("2026-11-15T12:00:00.100Z");
        assert!(gate.sig_unchanged(&prev, &sig("2026-11-15T12:00:00.100Z"), true));
        assert!(!gate.sig_unchanged(&prev, &sig("2026-11-15T12:00:00.600Z"), true));
    }

    /// B3a: for a lookback model an unchanged `MAX(ts)` is necessary, not
    /// sufficient. Over every combination of a moved or unchanged `MAX(ts)`
    /// and `COUNT(*)`, with the fallback on and off, the not-sufficient mode
    /// skips only where the sufficient mode skips too, and only when
    /// `COUNT(*)` also held.
    #[test]
    fn max_ts_not_sufficient_only_tightens() {
        let project = rocky_compiler::project::Project::from_models(Vec::new()).unwrap();
        let sig = |ts: &str, n: u64| -> UpstreamSig {
            serde_json::from_value(serde_json::json!({
                "upstream_key": "c.raw.events",
                "max_ts": ts,
                "row_count": n,
            }))
            .unwrap()
        };
        let prev = sig("2026-11-15T12:00:00Z", 10);
        for rowcount_fallback in [false, true] {
            let gate = SkipGate::new(
                super::super::run::SkipGateConfig {
                    feature_enabled: true,
                    force_rebuild: false,
                    rowcount_fallback,
                    lag_tolerance_seconds: 0,
                    shadow_or_branch: false,
                    full_refresh: false,
                    tests_on_run: Default::default(),
                    test_batching: Default::default(),
                },
                &project,
            );
            // One-sided readings: a failed `MAX(ts)` probe on either side.
            let no_ts: UpstreamSig = serde_json::from_value(serde_json::json!({
                "upstream_key": "c.raw.events",
                "row_count": 10,
            }))
            .unwrap();
            assert!(!gate.sig_unchanged(&prev, &no_ts, false));
            assert!(!gate.sig_unchanged(&no_ts, &prev, false));
            for (ts, n) in [
                ("2026-11-15T12:00:00Z", 10),
                ("2026-11-15T12:00:00Z", 11),
                ("2026-11-15T12:00:01Z", 10),
                ("2026-11-15T12:00:01Z", 11),
            ] {
                let cur = sig(ts, n);
                let strict = gate.sig_unchanged(&prev, &cur, false);
                let loose = gate.sig_unchanged(&prev, &cur, true);
                assert!(!strict || loose, "{ts} {n} fallback={rowcount_fallback}");
                let expected = rowcount_fallback && ts == "2026-11-15T12:00:00Z" && n == 10;
                assert_eq!(strict, expected, "{ts} {n} fallback={rowcount_fallback}");
            }
        }
        let lookback: rocky_core::models::StrategyConfig = toml::from_str(
            "type = \"incremental\"\ntimestamp_column = \"ts\"\nlookback = \"1 day\"\n",
        )
        .unwrap();
        let plain: rocky_core::models::StrategyConfig =
            toml::from_str("type = \"incremental\"\ntimestamp_column = \"ts\"\n").unwrap();
        assert!(!max_ts_is_sufficient(&lookback));
        assert!(max_ts_is_sufficient(&plain));
        let zero: rocky_core::models::StrategyConfig = toml::from_str(
            "type = \"incremental\"\ntimestamp_column = \"ts\"\nlookback = \"0 days\"\n",
        )
        .unwrap();
        assert!(
            max_ts_is_sufficient(&zero),
            "a zero lookback is no lookback"
        );
    }

    /// #2795: the placeholder must compare the probed timestamp column, as
    /// a column of the source table.
    #[test]
    fn filter_column_must_name_the_timestamp_column() {
        let sql = "SELECT * FROM raw.events AS e WHERE @incremental_filter";
        for filter in [None, Some("ts"), Some("e.ts")] {
            assert!(copies_every_source_row(sql, "ts", filter), "{filter:?}");
        }
        for filter in [
            "_synced_at",
            "e._synced_at",
            "payload.ts",
            "events.ts",
            "TS",
            "e.TS",
            "E.ts",
        ] {
            assert!(
                !copies_every_source_row(sql, "ts", Some(filter)),
                "{filter}"
            );
        }
    }

    fn incremental_model(sql: &str, strategy_extra: &str) -> rocky_core::models::Model {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("m.sql"), sql).unwrap();
        std::fs::write(
            tmp.path().join("m.toml"),
            format!(
                "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"ts\"\n\
                 {strategy_extra}\n[target]\ncatalog = \"c\"\nschema = \"s\"\n"
            ),
        )
        .unwrap();
        rocky_core::models::load_models_from_dir(tmp.path(), None)
            .unwrap()
            .remove(0)
    }

    /// #2795, use site: the model's `filter_column` reaches the check.
    #[test]
    fn a_filter_column_other_than_the_timestamp_never_proves() {
        let sql = "SELECT * FROM raw.events WHERE @incremental_filter";
        assert!(!max_ts_never_proves(&incremental_model(sql, "")));
        assert!(!max_ts_never_proves(&incremental_model(
            sql,
            "filter_column = \"ts\""
        )));
        assert!(max_ts_never_proves(&incremental_model(
            sql,
            "filter_column = \"_synced_at\""
        )));
    }

    /// #2795: a `unique_key` build upserts on the key, so a plain copy with one
    /// is never proven. A real `lookback` keeps its own rule.
    #[test]
    fn a_unique_key_never_proves() {
        let sql = "SELECT id, ts FROM raw.events";
        assert!(!max_ts_never_proves(&incremental_model(sql, "")));
        assert!(max_ts_never_proves(&incremental_model(
            sql,
            "unique_key = [\"id\"]"
        )));
        assert!(!max_ts_never_proves(&incremental_model(
            sql,
            "unique_key = [\"id\"]\nlookback = \"1 day\""
        )));
    }

    /// #2795: the always-build rule needs a raw source. A filtered model
    /// that reads only skipped project models still follows their verdicts.
    #[test]
    fn the_filtered_incremental_rule_needs_a_raw_source() {
        let model = incremental_model("SELECT id, ts FROM raw.events WHERE id <> 10", "");
        assert!(max_ts_never_proves(&model));
        let project = rocky_compiler::project::Project::from_models(vec![model.clone()]).unwrap();
        let gate = SkipGate::new(
            super::super::run::SkipGateConfig {
                feature_enabled: true,
                force_rebuild: false,
                rowcount_fallback: true,
                lag_tolerance_seconds: 0,
                shadow_or_branch: false,
                full_refresh: false,
                tests_on_run: Default::default(),
                test_batching: Default::default(),
            },
            &project,
        );
        let sig = serde_json::json!({
            "upstream_key": "raw.events",
            "max_ts": "2026-05-01T00:00:00Z",
            "row_count": 10,
        });
        let prior: ModelExecution = serde_json::from_value(serde_json::json!({
            "model_name": "m",
            "started_at": "2026-05-01T00:00:00Z",
            "finished_at": "2026-05-01T00:00:00Z",
            "duration_ms": 1,
            "rows_affected": null,
            "status": "success",
            "sql_hash": "h",
            "upstream_freshness": [sig.clone()],
        }))
        .unwrap();
        let current: UpstreamSig = serde_json::from_value(sig).unwrap();
        assert!(gate.upstream_unchanged(&model, &prior, &[]));
        assert!(!gate.upstream_unchanged(&model, &prior, &[current]));
    }

    /// #2795: only SQL that provably passes every source row through counts
    /// as unfiltered. Every row-dropping clause, and anything unparseable,
    /// counts as filtered, so the model builds.
    #[test]
    fn copies_every_source_row_is_a_whitelist() {
        for sql in [
            "SELECT id, ts FROM raw.events",
            "SELECT * FROM raw.events",
            "SELECT id, ts FROM raw.events WHERE @incremental_filter",
            "SELECT id, ts FROM raw.events ORDER BY ts",
            "SELECT events.id, raw.events.ts FROM raw.events",
            "SELECT events.* FROM raw.events",
            "SELECT e.id, e.ts FROM raw.events AS e",
            "SELECT e.* FROM raw.events AS e",
            "SELECT id AS order_id, ts FROM raw.events",
            "SELECT id, ts AS ts FROM raw.events",
            "SELECT id, `ts` AS ts FROM raw.events",
            "SELECT `id`, ts FROM `raw`.`events`",
            // These only remove columns, order rows or limit nothing.
            "SELECT * EXCEPT (id) FROM raw.events",
            "SELECT * EXCLUDE (id) FROM raw.events",
            "SELECT * FROM raw.events ORDER BY ALL",
            "SELECT * FROM raw.events LIMIT ALL",
            // A comment that every warehouse ends where the parser does.
            "-- copy\nSELECT id, ts\r\nFROM raw.events /* all rows */;\r\n",
        ] {
            assert!(copies_every_source_row(sql, "ts", None), "{sql}");
        }
        for sql in [
            // The projection changes, aggregates, expands or renames rows.
            "SELECT id, CAST(ts AS DATE) AS ts FROM raw.events WHERE @incremental_filter",
            "SELECT id, DATE_TRUNC('day', ts) AS ts FROM raw.events",
            "SELECT MIN(ts) AS ts FROM raw.events",
            "SELECT id, ts, UNNEST(items) AS item FROM raw.events",
            "SELECT id, synced_at AS ts FROM raw.events",
            "SELECT * REPLACE (CAST(ts AS DATE) AS ts) FROM raw.events",
            // The table factor samples or calls a function.
            "SELECT id, ts FROM raw.events TABLESAMPLE (10 PERCENT)",
            "SELECT * FROM read_parquet('x.parquet')",
            "SELECT TOP 5 id, ts FROM raw.events",
            "SELECT id, ts FROM raw.events FETCH FIRST 5 ROWS ONLY",
            "SELECT id, ts FROM raw.events WHERE id <> 10",
            "SELECT id, ts FROM raw.events WHERE @incremental_filter AND id <> 10",
            "SELECT e.id, e.ts FROM raw.events AS e JOIN raw.users AS u ON e.uid = u.id",
            "SELECT e.id, e.ts FROM raw.events AS e LEFT JOIN raw.users AS u ON e.uid = u.id",
            "SELECT id, ts FROM raw.events, raw.users",
            "SELECT id, MAX(ts) AS ts FROM raw.events GROUP BY id",
            "SELECT id, ts FROM raw.events GROUP BY ALL",
            "SELECT id, COUNT(*) AS n FROM raw.events GROUP BY id HAVING COUNT(*) > 1",
            "SELECT id, ts FROM raw.events QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts) = 1",
            "SELECT DISTINCT id, ts FROM raw.events",
            "SELECT id, ts FROM raw.events LIMIT 5",
            "SELECT id, ts FROM raw.events OFFSET 5",
            "SELECT id, ts FROM raw.events UNION ALL SELECT id, ts FROM raw.more",
            "WITH e AS (SELECT * FROM raw.events) SELECT * FROM e",
            "SELECT id, ts FROM (SELECT * FROM raw.events WHERE id > 1) t",
            // An alias column list renames columns, so `ts` may be another one.
            "SELECT id, ts FROM main.events AS e(id, created, ts)",
            // A qualifier that is not the table reads a struct field.
            "SELECT id, payload.ts FROM main.events",
            "SELECT id, payload.ts AS ts FROM main.events",
            "SELECT id, main.ts FROM main.events",
            "SELECT id, events.ts FROM main.events AS e",
            "SELECT payload.* FROM main.events",
            // A double-quoted name, or a single-quoted string.
            "SELECT id AS 'order_id', ts FROM raw.events",
            "SELECT id, \"TS\" FROM main.events",
            "SELECT id, \"TS\" AS ts FROM main.events",
            "SELECT * ILIKE 'i%' FROM main.events",
            // A rename must name the timestamp column in its exact case.
            "SELECT id, TS AS ts FROM main.events",
            "SELECT id, `TS` AS ts FROM main.events",
            // A qualifier must match the alias or table in its exact case.
            "SELECT E.ts FROM main.events AS e",
            // An alias without `AS` can be a clause the parser does not know.
            "SELECT * FROM raw.events FINAL",
            "SELECT e.id, e.ts FROM raw.events e",
            // A comment or character the warehouse may read differently.
            "SELECT * FROM raw.events -- copy\r WHERE id <> 10",
            "SELECT * FROM raw.events -- copy\u{2028} WHERE id <> 10",
            "SELECT * FROM raw.events -- copy\u{b} WHERE id <> 10",
            "SELECT * FROM raw.events -- copy \\\n",
            "SELECT * FROM raw.events /* a /* b */",
            "SELECT * FROM raw.events /* a /*/",
            // Clauses that lock, skip or add rows, or read part of a table.
            "SELECT id, ts FROM raw.events FOR UPDATE SKIP LOCKED",
            "SELECT id, ts FROM raw.events ORDER BY UNNEST(items)",
            "not sql at all",
        ] {
            assert!(!copies_every_source_row(sql, "ts", None), "{sql}");
        }
        // The parser refuses these, so no later check sees them.
        for sql in [
            "SELECT id, ts FROM raw.events AS e FINAL",
            "SELECT id, ts FROM raw.events ORDER BY ts WITH FILL",
            "SELECT id, ts FROM raw.events PREWHERE id > 1",
            "SELECT id, ts FROM ONLY raw.events",
        ] {
            assert!(
                rocky_sql::parser::parse_single_statement(sql).is_err(),
                "{sql}"
            );
            assert!(!copies_every_source_row(sql, "ts", None), "{sql}");
        }
    }

    #[test]
    fn gate_reason_tables_are_stable_and_distinct() {
        let all = [
            GateReason::Skipped,
            GateReason::NotEligible,
            GateReason::UpstreamsNotEnumerable,
            GateReason::NoStateStore,
            GateReason::NoPriorBuild,
            GateReason::LastBuildNotSuccess,
            GateReason::NoLogicKey,
            GateReason::LogicChanged,
            GateReason::UpstreamChanged,
        ];
        let mut tokens = std::collections::HashSet::new();
        for r in all {
            assert!(!r.as_str().is_empty(), "as_str must be non-empty");
            assert!(!r.message().is_empty(), "message must be non-empty");
            assert!(
                tokens.insert(r.as_str()),
                "as_str token must be unique: {}",
                r.as_str()
            );
        }
        // Spot-check the two load-bearing build reasons so a careless edit
        // that swaps B2/B3 wording trips the test.
        assert_eq!(
            GateReason::LogicChanged.message(),
            "model logic changed since last build"
        );
        assert_eq!(
            GateReason::UpstreamChanged.message(),
            "upstream data may have changed since last build"
        );
    }
}
