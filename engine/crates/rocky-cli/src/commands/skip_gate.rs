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
//!   the signature recorded on the prior build. Where the adapter has a
//!   per-table change marker, a moved or one-sided marker vetoes the skip
//!   (#2895); an equal marker proves nothing on its own.
//!   An `incremental` model without a `lookback` that reads a raw source is
//!   never proven unchanged.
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
//! - (G) every upstream is provably unchanged — **B3**. A project-model
//!   upstream must have been skipped this run, and its latest build must not
//!   have started after this model's baseline build started. Every table read
//!   that is not one of the model's dependency edges is probed as a raw source;
//! - (H) the model's target table exists.

use std::collections::HashMap;

use rocky_core::state::{ModelExecution, StateStore, UpstreamSig};
use rocky_core::traits::WarehouseAdapter;
use rocky_ir::ModelIr;

use crate::output::ModelSkipState;

/// How many gate evaluations of one layer may run at once when the adapter
/// runs statements concurrently (see
/// [`WarehouseAdapter::supports_concurrent_execution`]). Each evaluation sends
/// only small reads (a describe, a `MAX`, a `COUNT`), so a fixed bound keeps
/// the round trips overlapped without flooding the warehouse (#2876). The
/// run also caps it at `--parallel`, so `--parallel 1` stays serial.
pub(crate) const PROBE_CONCURRENCY: usize = 8;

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
    /// (H) the target table is missing, or the existence probe failed.
    TargetNotFound,
}

impl GateReason {
    /// Stable lowercase token for structured logs / programmatic branching.
    /// Persisted on the run record (#2759): never rename one.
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
            GateReason::TargetNotFound => "target_not_found",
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
            GateReason::TargetNotFound => "target table missing or not readable",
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
    /// Lowercased identities that belong to a **project model** (the model's
    /// name, `schema.table` or `catalog.schema.table` target), each mapped to
    /// the models that carry it. A read is left to the recursion verdict only
    /// when every model carrying its identity is a dependency edge of the
    /// reader; any other read is a raw source (→ freshness probe).
    model_identities: HashMap<String, std::collections::HashSet<String>>,
    /// [`Self::model_identities`] in the case each is written in, for a
    /// reader whose warehouse matches names exactly (#3230).
    exact_identities: HashMap<String, std::collections::HashSet<String>>,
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
    /// The warehouses each model runs on. They decide where a comment or a
    /// string ends, so they decide what SQL the scans below see (#2693).
    target_dialects: &'a rocky_compiler::operand_check::TargetDialects,
}

impl<'a> SkipGate<'a> {
    /// Build the gate context from the resolved config and the compiled
    /// project. Cheap — just two index maps over the model list.
    pub(crate) fn new(
        cfg: super::run::SkipGateConfig,
        project: &'a rocky_compiler::project::Project,
    ) -> Self {
        let mut model_identities: HashMap<String, std::collections::HashSet<String>> =
            HashMap::new();
        let mut exact_identities: HashMap<String, std::collections::HashSet<String>> =
            HashMap::new();
        let mut depends_on = HashMap::with_capacity(project.models.len());
        for model in &project.models {
            let t = &model.config.target;
            // Both the fully-qualified `catalog.schema.table` and the
            // schema-qualified `schema.table` form, since a referenced table
            // may be written either way.
            for identity in [
                model.config.name.clone(),
                format!("{}.{}.{}", t.catalog, t.schema, t.table),
                format!("{}.{}", t.schema, t.table),
            ] {
                exact_identities
                    .entry(identity.clone())
                    .or_default()
                    .insert(model.config.name.clone());
                model_identities
                    .entry(identity.to_lowercase())
                    .or_default()
                    .insert(model.config.name.clone());
            }
        }
        for node in &project.dag_nodes {
            depends_on.insert(node.name.clone(), node.depends_on.clone());
        }
        Self {
            cfg,
            model_identities,
            exact_identities,
            depends_on,
            verdict_map: HashMap::new(),
            function_callers: std::collections::HashSet::new(),
            target_dialects: &project.target_dialects,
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
    /// `Build` path can persist them. The work is one hash, plus per raw
    /// source a `SELECT MAX`/`COUNT`, plus one change-marker query when the
    /// model can skip (no per-run cache). It only runs when the gate is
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
        // The change marker can only veto a skip, so a model that can never
        // skip does not pay for the probe (#3073). DuckDB's marker reads the
        // whole table.
        let eligible = self.is_eligible(model, typed_ir);
        let upstream_sigs = self
            .compute_upstream_sigs(model, warehouse, self.can_skip(model, eligible))
            .await;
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
        if !eligible {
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
        let prior = match store.get_rocky_model_history_matching(&model.config.name, 1, |run| {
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
        if !self.upstream_unchanged(model, &prior, &upstream_sigs)
            || self.upstream_built_since(model, &prior, store)
        {
            return build(GateReason::UpstreamChanged);
        }

        // (H) the target is there. The state store can outlive a dropped
        // table, and a skip would leave it missing. Any probe error builds.
        if !target_exists(warehouse, model).await {
            return build(GateReason::TargetNotFound);
        }

        GateDecision::Skip {
            reason: GateReason::Skipped,
        }
    }

    /// Evaluate the gate for every model of one layer, at most `concurrency`
    /// at a time, and return the decisions in input order.
    ///
    /// The gate's warehouse probes (the raw-source `MAX`/`COUNT` reads and the
    /// clause (H) target describe) are round trips. Run one model after the
    /// other, they add up across a large project with few changes (#2876).
    /// Models in one layer never depend on each other, and [`Self::evaluate`]
    /// reads only verdicts of earlier layers, so evaluating them at once
    /// changes no decision. Each decision still comes from [`Self::evaluate`]
    /// alone: a probe that fails still means build.
    ///
    /// A `concurrency` of `0` is treated as `1`.
    pub(crate) async fn evaluate_layer(
        &self,
        models: &[(&rocky_core::models::Model, &ModelIr)],
        warehouse: &dyn WarehouseAdapter,
        state_store: Option<&StateStore>,
        concurrency: usize,
    ) -> Vec<GateDecision> {
        use futures::StreamExt;
        // `FuturesOrdered` yields in push order, so the run output lists the
        // decisions in the same order as a serial run. A plain loop, not a
        // stream combinator with a closure: a closure over these borrows
        // makes the caller's future fail its `Send` bound.
        let limit = concurrency.max(1);
        let mut pending = futures::stream::FuturesOrdered::new();
        let mut decisions = Vec::with_capacity(models.len());
        for &(model, ir) in models {
            if pending.len() >= limit
                && let Some(decision) = pending.next().await
            {
                decisions.push(decision);
            }
            pending.push_back(self.evaluate(model, ir, warehouse, state_store));
        }
        while let Some(decision) = pending.next().await {
            decisions.push(decision);
        }
        decisions
    }

    /// Whether any upstream model's latest build started after this model's
    /// baseline build started — for example by a `--model` run that rebuilt
    /// the upstream alone, which a later run then skips. An upstream with no
    /// readable successful build is treated as rebuilt.
    ///
    /// Runs recorded before runs carried a scope count here: a build is
    /// always the safe answer.
    ///
    /// Start times are compared, not finish times: a recorded `finished_at`
    /// is the start plus a duration whose clock began earlier, so within one
    /// run it can read later than the next model's start.
    fn upstream_built_since(
        &self,
        model: &rocky_core::models::Model,
        prior: &ModelExecution,
        store: &StateStore,
    ) -> bool {
        self.depends_on.get(&model.config.name).is_some_and(|deps| {
            deps.iter().any(|dep| {
                let latest = store
                    .get_rocky_model_history_matching(dep, 1, |run| {
                        run.counts_as_production(rocky_core::state::UnrecordedScope::Count)
                    })
                    .ok()
                    .and_then(|mut history| history.pop());
                latest.is_none_or(|up| up.status != "success" || up.started_at > prior.started_at)
            })
        })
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
            None => rocky_sql::determinism::is_deterministic(
                &typed_ir.sql,
                self.target_dialects.parse_dialect(&model.config.name),
            ),
        }
    }

    /// Whether the gate could ever skip this model, so a change marker could
    /// matter. `eligible` is clause (B). Beyond it, an `incremental` model
    /// with no lookback always builds (#2795). Without the rowcount fallback,
    /// only an unchanged `MAX(ts)` can prove a source unchanged, so the model
    /// needs a timestamp column and a strategy where `MAX(ts)` is enough. An
    /// `incremental` model with a lookback is not one (#3085): see
    /// [`max_ts_is_sufficient`].
    ///
    /// Keep in step with `docs/src/content/docs/guides/skip-and-defer.md`, the
    /// DuckDB bullet under "What the signals miss": it says that with
    /// `skip_rowcount_fallback` off, any model reads nothing. That holds only
    /// while no eligible strategy keeps its own timestamp column, passes
    /// `max_ts_is_sufficient` and stays out of `reads_above_own_watermark`.
    /// An `incremental` model with no lookback meets the first two but that
    /// last check excludes it. If a strategy passes all three, change the line.
    fn can_skip(&self, model: &rocky_core::models::Model, eligible: bool) -> bool {
        let strategy = &model.config.strategy;
        eligible
            && !reads_above_own_watermark(strategy)
            && (self.cfg.rowcount_fallback
                || (strategy_timestamp_column(strategy).is_some()
                    && max_ts_is_sufficient(strategy)))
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
        // An `incremental` model without a `lookback` that reads a raw source
        // always builds (#2795): its target's watermark can sit below the
        // source `MAX(ts)`, and a late row in that gap is loaded by a build
        // while `MAX(ts)` and `COUNT(*)` both hold. A model that reads only
        // project models still follows their verdicts, in the recursion below.
        if !current_sigs.is_empty() && reads_above_own_watermark(&model.config.strategy) {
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
    ///
    /// The change marker is checked before both, as a veto only (#2895): see
    /// [`change_marker_vetoes`].
    fn sig_unchanged(
        &self,
        prev: &UpstreamSig,
        cur: &UpstreamSig,
        max_ts_sufficient: bool,
    ) -> bool {
        if change_marker_vetoes(prev.change_marker.as_deref(), cur.change_marker.as_deref()) {
            return false;
        }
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

    /// Whether the read `key` (see [`Self::read_key`]) resolves to a
    /// dependency edge of `reader`.
    fn reads_a_dependency(&self, reader: &str, key: &str) -> bool {
        let identities = if self.target_dialects.matches_names_exactly(reader) {
            &self.exact_identities
        } else {
            &self.model_identities
        };
        let (Some(producers), Some(deps)) = (identities.get(key), self.depends_on.get(reader))
        else {
            return false;
        };
        producers.iter().all(|p| deps.contains(p))
    }

    /// The name a read of `reader` is matched and recorded by: lower-cased,
    /// or unquoted in its own case where `Orders` and `orders` are two tables.
    fn read_key(&self, reader: &str, name: &str) -> String {
        if self.target_dialects.matches_names_exactly(reader) {
            name.split('.')
                .map(rocky_core::physical_edges::unquote_identifier)
                .collect::<Vec<_>>()
                .join(".")
        } else {
            name.to_lowercase()
        }
    }

    /// Compute the current freshness signature for every **raw-source**
    /// upstream of `model` — the tables it reads in `FROM`/`JOIN` that do not
    /// resolve to one of its dependency edges (those are covered by the B3
    /// recursion verdict, not a freshness query). A read of a table with the
    /// model's own name, or of a project model it has no edge to, is probed.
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
        probe_marker: bool,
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
        let dialect = self.target_dialects.parse_dialect(&model.config.name);
        if !rocky_sql::lineage_complete::lineage_is_provably_complete(&model.sql, dialect) {
            return None;
        }

        // Enumerate the tables the model reads. Unparseable SQL ⇒ `None` ⇒ the
        // caller builds (we can't prove inputs are unchanged). The completeness
        // gate above already guarantees the source set is exhaustive; we use
        // `extract_lineage` (not `referenced_tables`) so the `(subquery)`
        // marker is preserved rather than silently dropped, as defence in depth.
        let lineage = rocky_sql::lineage::extract_lineage_with(&model.sql, dialect).ok()?;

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
            let key = self.read_key(&model.config.name, name);
            // A dependency edge ⇒ governed by the recursion verdict, not a
            // freshness probe. Match by model name or target identity. A name
            // match alone proves nothing: a model never depends on itself, and
            // a bare read of its own name reads some other table.
            if self.reads_a_dependency(&model.config.name, &key) {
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
            let change_marker = if probe_marker {
                query_change_marker(warehouse, name.as_str()).await
            } else {
                None
            };

            sigs.push(UpstreamSig {
                upstream_key: key,
                max_ts,
                row_count,
                change_marker,
                // The plain-strategy skip gate captures freshness only; the
                // consumer-side per-column baseline is content-addressed-path
                // only (recorded by the content-addressed runner).
                consumed_column_hashes: None,
            });
        }
        Some(sigs)
    }
}

/// Whether the upstream's change marker proves it changed (#2895).
///
/// `MAX(ts)` and `COUNT(*)` miss a write that keeps both, such as a
/// same-count `UPDATE`. The adapter's change marker advances on every write,
/// so a marker that moved is a change. A marker on only one side is a change
/// too: a failed probe now, or a baseline recorded before the marker (or on
/// an adapter without one), proves nothing. Only when neither side has a
/// marker do the other signals decide alone.
///
/// The veto only ever tightens. An equal marker does not prove the upstream
/// unchanged: the other signals must still hold.
fn change_marker_vetoes(prev: Option<&str>, cur: Option<&str>) -> bool {
    match (prev, cur) {
        (None, None) => false,
        (Some(prev), Some(cur)) => prev != cur,
        (Some(_), None) | (None, Some(_)) => true,
    }
}

/// The adapter's change marker for a raw-source read, or `None`.
///
/// Probed only for the names [`marker_table_ref`] accepts for the
/// warehouse's dialect. Any other name gets no marker, and the veto does not
/// apply. A probe error is `None` too, logged as a warning: with a marker in
/// the baseline, that one-sided reading forces a build. A probe that fails on
/// every run leaves `None` on both sides, so the old rules decide alone; the
/// warning is the only sign of that.
async fn query_change_marker(warehouse: &dyn WarehouseAdapter, table_ref: &str) -> Option<String> {
    let table = marker_table_ref(table_ref, warehouse.dialect().name())?;
    match warehouse.skip_gate_change_marker(&table).await {
        Ok(marker) => marker,
        Err(e) => {
            tracing::warn!(
                table = %table_ref,
                error = %e,
                "skip_gate_change_marker failed; the skip gate checks this source without a change marker"
            );
            None
        }
    }
}

/// The table a source name reads, for the change marker probe, or `None`.
///
/// The quoting rules differ per warehouse, so each quoted form is accepted on
/// its own dialect only. Every part must still be a plain identifier.
fn marker_table_ref(table_ref: &str, dialect: &str) -> Option<rocky_ir::TableRef> {
    match dialect {
        "bigquery" => bigquery_table_ref(table_ref),
        "snowflake" => snowflake_table_ref(table_ref),
        "duckdb" => duckdb_table_ref(table_ref),
        _ => plain_three_part_ref(table_ref),
    }
}

/// A DuckDB `catalog.schema.table`, `schema.table` or bare `table` name, each
/// part a plain identifier, written plain or in double quotes (#2962, #3073).
/// DuckDB matches names without regard to case, so a quoted part probes the
/// same table as its plain spelling. A part that needs its quotes (a space, a
/// dot, a quote) gets no marker. A bare name has empty catalog and schema: the
/// adapter formats it back to the bare name, and the probe runs on the
/// adapter's one connection, so DuckDB resolves it as the model's own read
/// does.
fn duckdb_table_ref(table_ref: &str) -> Option<rocky_ir::TableRef> {
    let parts = table_ref
        .split('.')
        .map(|part| {
            let name = part
                .strip_prefix('"')
                .and_then(|rest| rest.strip_suffix('"'))
                .unwrap_or(part);
            rocky_sql::validation::validate_identifier(name)
                .ok()
                .map(str::to_string)
        })
        .collect::<Option<Vec<_>>>()?;
    let (catalog, schema, table) = match parts.as_slice() {
        [catalog, schema, table] => (catalog.clone(), schema.clone(), table.clone()),
        [schema, table] => (String::new(), schema.clone(), table.clone()),
        [table] => (String::new(), String::new(), table.clone()),
        _ => return None,
    };
    Some(rocky_ir::TableRef {
        catalog,
        schema,
        table,
    })
}

/// `catalog.schema.table`, each part a plain identifier. A shorter name
/// resolves against the session's default catalog, and filling one in could
/// probe a different table.
fn plain_three_part_ref(table_ref: &str) -> Option<rocky_ir::TableRef> {
    let parts: Vec<&str> = table_ref.split('.').collect();
    let [catalog, schema, table] = parts.as_slice() else {
        return None;
    };
    for part in [catalog, schema, table] {
        rocky_sql::validation::validate_identifier(part).ok()?;
    }
    Some(rocky_ir::TableRef {
        catalog: (*catalog).to_string(),
        schema: (*schema).to_string(),
        table: (*table).to_string(),
    })
}

/// A BigQuery `project.dataset.table` path, with any of it in backticks:
/// `` `my-project.raw.orders` ``, `` `my-project`.raw.orders `` and
/// `` `my-project`.`raw`.`orders` `` name the same table. A dot inside
/// backticks separates parts, as BigQuery reads it. A hyphenated project must
/// be quoted to parse, so a quoted project takes the GCP project-ID rule.
/// BigQuery names are case-sensitive and are kept as written.
fn bigquery_table_ref(table_ref: &str) -> Option<rocky_ir::TableRef> {
    // Each part, with whether it was written inside backticks.
    let mut parts: Vec<(&str, bool)> = Vec::new();
    let mut rest = table_ref;
    loop {
        let tail = if let Some(quoted) = rest.strip_prefix('`') {
            let (path, tail) = quoted.split_once('`')?;
            parts.extend(path.split('.').map(|part| (part, true)));
            tail
        } else {
            let end = rest.find('.').unwrap_or(rest.len());
            let (part, tail) = rest.split_at(end);
            parts.push((part, false));
            tail
        };
        if tail.is_empty() {
            break;
        }
        rest = tail.strip_prefix('.')?;
    }
    let [(catalog, quoted), (schema, _), (table, _)] = parts.as_slice() else {
        return None;
    };
    if *quoted {
        rocky_sql::validation::validate_gcp_project_id(catalog).ok()?;
    } else {
        rocky_sql::validation::validate_identifier(catalog).ok()?;
    }
    for part in [schema, table] {
        rocky_sql::validation::validate_identifier(part).ok()?;
    }
    Some(rocky_ir::TableRef {
        catalog: (*catalog).to_string(),
        schema: (*schema).to_string(),
        table: (*table).to_string(),
    })
}

/// A Snowflake `database.schema.table` or `schema.table` name, each part
/// quoted or not. The parts returned are the stored names: a quoted part as
/// written, an unquoted part in upper case, as Snowflake resolves it.
///
/// A two-part name keeps an empty catalog. The adapter then reads the
/// session's database, which is the one the model's own read resolves in.
fn snowflake_table_ref(table_ref: &str) -> Option<rocky_ir::TableRef> {
    let parts = table_ref
        .split('.')
        .map(|part| {
            match part
                .strip_prefix('"')
                .and_then(|rest| rest.strip_suffix('"'))
            {
                Some(name) => rocky_sql::validation::validate_identifier(name)
                    .ok()
                    .map(str::to_string),
                None => rocky_sql::validation::validate_identifier(part)
                    .ok()
                    .map(str::to_ascii_uppercase),
            }
        })
        .collect::<Option<Vec<_>>>()?;
    let (catalog, schema, table) = match parts.as_slice() {
        [catalog, schema, table] => (catalog.clone(), schema.clone(), table.clone()),
        [schema, table] => (String::new(), schema.clone(), table.clone()),
        _ => return None,
    };
    Some(rocky_ir::TableRef {
        catalog,
        schema,
        table,
    })
}

/// Whether the model's target table can be described. A missing table, an
/// empty description or a probe error all answer `false`.
async fn target_exists(
    warehouse: &dyn WarehouseAdapter,
    model: &rocky_core::models::Model,
) -> bool {
    let target = &model.config.target;
    let table = rocky_ir::TableRef {
        catalog: target.catalog.clone(),
        schema: target.schema.clone(),
        table: target.table.clone(),
    };
    warehouse
        .describe_table(&table)
        .await
        .is_ok_and(|columns| !columns.is_empty())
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
/// rowcount fallback decide.
fn max_ts_is_sufficient(strategy: &rocky_core::models::StrategyConfig) -> bool {
    !matches!(
        strategy,
        rocky_core::models::StrategyConfig::Incremental {
            lookback: Some(_),
            ..
        }
    )
}

/// Whether this strategy's build reads only the rows above the target's own
/// `MAX(ts)`: an `incremental` model with no `lookback`. A `lookback` of `0`
/// re-reads nothing, so it is no lookback here.
///
/// No raw-source signal proves such a model unchanged (#2795). Its target's
/// watermark can sit below the source `MAX(ts)`, for example when the SQL
/// filters or joins rows away, or when a `unique_key` upsert keeps the older
/// of two rows for one key. A late row between the two changes the output
/// while the source `MAX(ts)` and `COUNT(*)` stay put. The gate does not try
/// to prove from the SQL that a model copies every row.
fn reads_above_own_watermark(strategy: &rocky_core::models::StrategyConfig) -> bool {
    matches!(
        strategy,
        rocky_core::models::StrategyConfig::Incremental { lookback, .. }
            if lookback.is_none_or(|lb| lb.amount == 0)
    )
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

    /// #3230: where `Orders` and `orders` are two tables, a read of `Orders`
    /// is not covered by a dependency on the model that writes `orders`, so it
    /// is probed.
    #[test]
    fn an_exact_reader_is_covered_only_by_a_read_spelled_as_the_dependency() {
        use rocky_compiler::operand_check::{OperandDialect, TargetDialects};
        let dir = tempfile::tempdir().unwrap();
        for (name, sql, dep) in [
            ("orders", "SELECT 1 AS id", ""),
            (
                "reader",
                "SELECT id FROM s.Orders",
                "depends_on = [\"orders\"]\n",
            ),
        ] {
            std::fs::write(dir.path().join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                dir.path().join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n{dep}\n[target]\ncatalog = \"c\"\n\
                     schema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
        let folded = TargetDialects::uniform(Some(OperandDialect::DuckDb).into());
        let mut exact = folded.clone();
        exact.set_exact_default_schema("s");
        for (dialects, covered) in [(folded, true), (exact, false)] {
            let compiled =
                rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
                    models_dir: dir.path().to_path_buf(),
                    target_dialects: dialects,
                    ..Default::default()
                })
                .expect("compile");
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
            let key = gate.read_key("reader", "s.Orders");
            assert_eq!(gate.reads_a_dependency("reader", &key), covered, "{key}");
            let key = gate.read_key("reader", "s.orders");
            assert!(gate.reads_a_dependency("reader", &key), "{key}");
        }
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

    /// #2693: DuckDB nests comments, so this model calls `random()` there. Read
    /// flat, the call is inside a string and the model looks deterministic.
    /// Mutation that must turn this red: scan with `ParseDialect::UNTARGETED`
    /// in `is_eligible`.
    #[test]
    fn a_random_call_only_the_target_sees_is_never_skipped() {
        use rocky_compiler::operand_check::{OperandDialect, TargetDialects};
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(
            tmp.path().join("m.sql"),
            "SELECT a AS /* /* */ ' */ x, random() AS r -- '\n FROM raw.t",
        )
        .unwrap();
        std::fs::write(
            tmp.path().join("m.toml"),
            "[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\n",
        )
        .unwrap();
        for (target, eligible) in [
            (OperandDialect::DuckDb, false),
            // Control: Trino reads the same text flat, so it runs no `random()`.
            (OperandDialect::Trino, true),
        ] {
            let models = rocky_core::models::load_models_from_dir(tmp.path(), None).unwrap();
            let project = rocky_compiler::project::Project::from_models_for_targets(
                models,
                &Default::default(),
                &TargetDialects::uniform(Some(target).into()),
            )
            .unwrap();
            let model = project.model("m").unwrap();
            let gate = SkipGate::new(rowcount_cfg(), &project);
            assert_eq!(
                gate.is_eligible(model, &model.to_model_ir()),
                eligible,
                "{target:?}"
            );
        }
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
    }

    /// #2795: only an `incremental` strategy with no `lookback` (or `0`) is
    /// under the always-build rule. A real `lookback` keeps its own rule, and
    /// no other strategy is touched.
    #[test]
    fn only_incremental_without_lookback_reads_above_its_own_watermark() {
        let strategy = |toml_str: &str| -> rocky_core::models::StrategyConfig {
            toml::from_str(toml_str).unwrap()
        };
        let incremental = "type = \"incremental\"\ntimestamp_column = \"ts\"\n";
        for extra in [
            "",
            "lookback = \"0 days\"",
            "unique_key = [\"id\"]",
            "filter_column = \"ts\"",
        ] {
            assert!(
                reads_above_own_watermark(&strategy(&format!("{incremental}{extra}"))),
                "{extra}"
            );
        }
        assert!(!reads_above_own_watermark(&strategy(&format!(
            "{incremental}lookback = \"1 day\""
        ))));
        assert!(!reads_above_own_watermark(&strategy(
            "type = \"full_refresh\""
        )));
    }

    /// #2795, use site: the rule needs a raw source. The model builds when it
    /// reads one, whatever its SQL, and follows the project-model verdicts
    /// when it reads none.
    #[test]
    fn the_incremental_rule_needs_a_raw_source() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("m.sql"), "SELECT id, ts FROM raw.events").unwrap();
        std::fs::write(
            tmp.path().join("m.toml"),
            "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"ts\"\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\n",
        )
        .unwrap();
        let model = rocky_core::models::load_models_from_dir(tmp.path(), None)
            .unwrap()
            .remove(0);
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

    /// Every reason code a run record stores. A rename leaves old and new
    /// rows with two names for one cause (#3018), so each is pinned by value.
    #[test]
    fn stored_reason_codes_are_pinned_and_distinct() {
        use crate::output::decision_code as code;

        let gate = [
            (GateReason::Skipped, "skipped_unchanged"),
            (GateReason::NotEligible, "not_eligible"),
            (
                GateReason::UpstreamsNotEnumerable,
                "upstreams_not_enumerable",
            ),
            (GateReason::NoStateStore, "no_state_store"),
            (GateReason::NoPriorBuild, "no_prior_build"),
            (GateReason::LastBuildNotSuccess, "last_build_not_success"),
            (GateReason::NoLogicKey, "no_logic_key"),
            (GateReason::LogicChanged, "logic_changed"),
            (GateReason::UpstreamChanged, "upstream_changed"),
            (GateReason::TargetNotFound, "target_not_found"),
        ];
        let outside_gate = [
            (
                code::CONSUMED_COLUMNS_UNCHANGED,
                "consumed_columns_unchanged",
            ),
            (code::REUSED_PRIOR_BYTES, "reused_prior_bytes"),
            (code::NO_REUSABLE_RUN, "no_reusable_run"),
            (code::CONTENT_ADDRESSED, "content_addressed"),
            (code::TIME_INTERVAL, "time_interval"),
        ];
        let mut tokens = std::collections::HashSet::new();
        for (reason, pinned) in gate {
            // No wildcard: a new variant does not compile until it is added
            // here, and then belongs in the table above.
            match reason {
                GateReason::Skipped
                | GateReason::NotEligible
                | GateReason::UpstreamsNotEnumerable
                | GateReason::NoStateStore
                | GateReason::NoPriorBuild
                | GateReason::LastBuildNotSuccess
                | GateReason::NoLogicKey
                | GateReason::LogicChanged
                | GateReason::UpstreamChanged
                | GateReason::TargetNotFound => {}
            }
            assert_eq!(reason.as_str(), pinned);
            assert!(!reason.message().is_empty(), "message must be non-empty");
            assert!(tokens.insert(pinned), "code used twice: {pinned}");
        }
        for (actual, pinned) in outside_gate {
            assert_eq!(actual, pinned);
            assert!(tokens.insert(pinned), "code used twice: {pinned}");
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

    /// A warehouse that answers `COUNT(*)` with a fixed count and the change
    /// marker with whatever the test set last. `None` is "this adapter has
    /// no marker"; `Err` is a failed probe. Every marker probe is recorded.
    struct MarkerWarehouse {
        dialect: crate::testing::RecordingDialect,
        row_count: u64,
        marker: std::sync::Mutex<Result<Option<String>, ()>>,
        probed: std::sync::Mutex<Vec<String>>,
    }

    impl MarkerWarehouse {
        fn new(row_count: u64, marker: Option<&str>) -> Self {
            Self {
                dialect: crate::testing::RecordingDialect,
                row_count,
                marker: std::sync::Mutex::new(Ok(marker.map(str::to_string))),
                probed: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn set_marker(&self, marker: Result<Option<&str>, ()>) {
            *self.marker.lock().unwrap() = marker.map(|m| m.map(str::to_string));
        }
    }

    #[async_trait::async_trait]
    impl WarehouseAdapter for MarkerWarehouse {
        fn dialect(&self) -> &dyn rocky_core::traits::SqlDialect {
            &self.dialect
        }

        async fn execute_statement(&self, _sql: &str) -> rocky_core::traits::AdapterResult<()> {
            Ok(())
        }

        async fn execute_query(
            &self,
            sql: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            if sql.starts_with("SELECT MAX(") {
                return Ok(rocky_core::traits::QueryResult {
                    columns: vec!["m".to_string()],
                    rows: vec![vec![serde_json::Value::Null]],
                });
            }
            assert!(sql.starts_with("SELECT COUNT(*) FROM "), "{sql}");
            Ok(rocky_core::traits::QueryResult {
                columns: vec!["n".to_string()],
                rows: vec![vec![serde_json::json!(self.row_count)]],
            })
        }

        async fn describe_table(
            &self,
            _table: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<rocky_ir::ir::ColumnInfo>> {
            Ok(Vec::new())
        }

        async fn source_change_marker(
            &self,
            _table: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Option<String>> {
            panic!("the skip gate must read skip_gate_change_marker, not the prune marker");
        }

        async fn skip_gate_change_marker(
            &self,
            table: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Option<String>> {
            self.probed.lock().unwrap().push(table.full_name());
            self.marker
                .lock()
                .unwrap()
                .clone()
                .map_err(|()| rocky_core::traits::AdapterError::msg("injected marker failure"))
        }
    }

    /// The gate's view of one model over one raw source, with the rowcount
    /// fallback on (a `full_refresh` model has no timestamp to probe).
    fn rowcount_gate_and_model(
        sql: &str,
    ) -> (rocky_compiler::project::Project, rocky_core::models::Model) {
        gate_and_model_with(sql, "type = \"full_refresh\"\n", "")
    }

    /// Like [`rowcount_gate_and_model`], with the `[strategy]` body and any
    /// extra TOML (placed after `[target]`) set by the caller.
    fn gate_and_model_with(
        sql: &str,
        strategy: &str,
        extra: &str,
    ) -> (rocky_compiler::project::Project, rocky_core::models::Model) {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("m.sql"), sql).unwrap();
        std::fs::write(
            tmp.path().join("m.toml"),
            format!("[strategy]\n{strategy}[target]\ncatalog = \"c\"\nschema = \"s\"\n{extra}"),
        )
        .unwrap();
        let models = rocky_core::models::load_models_from_dir(tmp.path(), None).unwrap();
        let project = rocky_compiler::project::Project::from_models(models).unwrap();
        let model = project.model("m").unwrap().clone();
        (project, model)
    }

    /// A minimal `ModelIr` for `evaluate`: the gate reads its SQL and hash.
    fn ir_for(sql: &str) -> ModelIr {
        ModelIr::transformation(
            rocky_ir::TargetRef {
                catalog: "c".into(),
                schema: "s".into(),
                table: "m".into(),
            },
            rocky_ir::MaterializationStrategy::FullRefresh,
            vec![],
            sql.to_string(),
            rocky_ir::GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        )
    }

    fn rowcount_cfg() -> super::super::run::SkipGateConfig {
        super::super::run::SkipGateConfig {
            feature_enabled: true,
            force_rebuild: false,
            rowcount_fallback: true,
            lag_tolerance_seconds: 0,
            shadow_or_branch: false,
            full_refresh: false,
            tests_on_run: Default::default(),
            test_batching: Default::default(),
        }
    }

    fn prior_with(sigs: &[UpstreamSig]) -> ModelExecution {
        serde_json::from_value(serde_json::json!({
            "model_name": "m",
            "started_at": "2026-12-01T00:00:00Z",
            "finished_at": "2026-12-01T00:00:00Z",
            "duration_ms": 1,
            "rows_affected": null,
            "status": "success",
            "sql_hash": "h",
            "upstream_freshness": sigs,
        }))
        .unwrap()
    }

    /// #2895: a same-count `UPDATE` keeps `COUNT(*)`, so before the marker
    /// the gate skipped it. The adapter's change marker moves on the write,
    /// and the gate now builds. Control: the same reading with the marker
    /// unchanged still skips, so the test is not passing on a broken probe.
    #[tokio::test]
    async fn a_same_count_write_with_a_moved_marker_is_a_change() {
        let (project, model) = rowcount_gate_and_model("SELECT id FROM c.raw.orders");
        let gate = SkipGate::new(rowcount_cfg(), &project);
        let wh = MarkerWarehouse::new(10, Some("v1"));

        let baseline = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert_eq!(baseline.len(), 1);
        assert_eq!(baseline[0].row_count, Some(10));
        assert_eq!(baseline[0].change_marker.as_deref(), Some("v1"));
        assert_eq!(*wh.probed.lock().unwrap(), vec!["c.raw.orders".to_string()]);
        let prior = prior_with(&baseline);

        // Untouched: same count, same marker ⇒ unchanged.
        let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert!(gate.upstream_unchanged(&model, &prior, &now));

        // A same-count UPDATE: the count holds, the marker moves ⇒ changed.
        wh.set_marker(Ok(Some("v2")));
        let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert_eq!(now[0].row_count, Some(10));
        assert!(!gate.upstream_unchanged(&model, &prior, &now));

        // A failed probe against a marker baseline ⇒ changed.
        wh.set_marker(Err(()));
        let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert_eq!(now[0].change_marker, None);
        assert!(!gate.upstream_unchanged(&model, &prior, &now));
    }

    /// #2962: the same-count write against a real DuckDB database. Before
    /// the DuckDB marker, `COUNT(*)` held and the gate skipped. Control: the
    /// untouched source still skips.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_same_count_write_on_duckdb_is_a_change() {
        let (project, model) = rowcount_gate_and_model("SELECT id FROM raw.orders");
        let gate = SkipGate::new(rowcount_cfg(), &project);
        let wh = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().unwrap();
        wh.execute_statement(
            "CREATE SCHEMA raw; CREATE TABLE raw.orders (id INTEGER, amount INTEGER); \
             INSERT INTO raw.orders VALUES (1, 10), (2, 20)",
        )
        .await
        .unwrap();

        let baseline = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert_eq!(baseline[0].row_count, Some(2));
        assert!(baseline[0].change_marker.is_some());
        let prior = prior_with(&baseline);

        let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert!(gate.upstream_unchanged(&model, &prior, &now));

        wh.execute_statement("UPDATE raw.orders SET amount = 11 WHERE id = 1")
            .await
            .unwrap();
        let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert_eq!(now[0].row_count, Some(2));
        assert!(!gate.upstream_unchanged(&model, &prior, &now));
    }

    /// A baseline without a marker (recorded before #2895) against a current
    /// reading with one proves nothing: the gate builds once. An adapter with
    /// no marker on either side keeps the old `COUNT(*)` decision, so the
    /// veto never turns a build into a skip and never changes those adapters.
    #[tokio::test]
    async fn a_one_sided_marker_builds_and_no_marker_keeps_the_old_rule() {
        let (project, model) = rowcount_gate_and_model("SELECT id FROM c.raw.orders");
        let gate = SkipGate::new(rowcount_cfg(), &project);

        let no_marker = MarkerWarehouse::new(10, None);
        let old_baseline = gate
            .compute_upstream_sigs(&model, &no_marker, true)
            .await
            .unwrap();
        assert_eq!(old_baseline[0].change_marker, None);
        let prior = prior_with(&old_baseline);

        let now = gate
            .compute_upstream_sigs(&model, &no_marker, true)
            .await
            .unwrap();
        assert!(gate.upstream_unchanged(&model, &prior, &now));

        let with_marker = MarkerWarehouse::new(10, Some("v1"));
        let now = gate
            .compute_upstream_sigs(&model, &with_marker, true)
            .await
            .unwrap();
        assert!(!gate.upstream_unchanged(&model, &prior, &now));

        // An equal marker never overrides a moved count.
        let prior = prior_with(&now);
        let grown = MarkerWarehouse::new(11, Some("v1"));
        let now = gate
            .compute_upstream_sigs(&model, &grown, true)
            .await
            .unwrap();
        assert!(!gate.upstream_unchanged(&model, &prior, &now));
    }

    /// Off Snowflake, a two-part name resolves against the session's default
    /// catalog, so it is never probed and keeps no marker.
    #[tokio::test]
    async fn a_two_part_name_is_never_probed_for_a_marker() {
        let (project, model) = rowcount_gate_and_model("SELECT id FROM raw.orders");
        let gate = SkipGate::new(rowcount_cfg(), &project);
        let wh = MarkerWarehouse::new(10, Some("v1"));
        let sigs = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
        assert_eq!(sigs[0].change_marker, None);
        assert!(wh.probed.lock().unwrap().is_empty());
    }

    /// #3073: a bare name and quoted names get a marker on DuckDB, so a
    /// same-count write to them is a change.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_same_count_write_to_a_bare_or_quoted_name_on_duckdb_is_a_change() {
        for from in ["orders", "\"orders\"", "main.\"orders\"", "\"main\".orders"] {
            let (project, model) = rowcount_gate_and_model(&format!("SELECT id FROM {from}"));
            let gate = SkipGate::new(rowcount_cfg(), &project);
            let wh = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().unwrap();
            wh.execute_statement(
                "CREATE TABLE orders (id INTEGER, amount INTEGER); \
                 INSERT INTO orders VALUES (1, 10), (2, 20)",
            )
            .await
            .unwrap();

            let baseline = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
            assert!(baseline[0].change_marker.is_some(), "{from}");
            let prior = prior_with(&baseline);
            let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
            assert!(gate.upstream_unchanged(&model, &prior, &now), "{from}");

            wh.execute_statement("UPDATE orders SET amount = 11 WHERE id = 1")
                .await
                .unwrap();
            let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
            assert_eq!(now[0].row_count, Some(2), "{from}");
            assert!(!gate.upstream_unchanged(&model, &prior, &now), "{from}");
        }
    }

    /// #3073: `evaluate` does not read the marker for a model that can never
    /// skip: one that opts out, an incremental model with no lookback, and
    /// the default config with no timestamp column and no rowcount fallback.
    #[test]
    fn can_skip_is_false_for_a_model_that_can_never_skip() {
        let (project, model) = rowcount_gate_and_model("SELECT id FROM c.raw.orders");
        let gate = SkipGate::new(rowcount_cfg(), &project);
        assert!(gate.can_skip(&model, true));
        assert!(!gate.can_skip(&model, false));

        let mut no_signal = rowcount_cfg();
        no_signal.rowcount_fallback = false;
        let gate = SkipGate::new(no_signal, &project);
        assert!(!gate.can_skip(&model, true));
    }

    /// #3085: an `incremental` model with a lookback needs the rowcount
    /// fallback to skip, because an unchanged `MAX(ts)` alone proves nothing
    /// for it. Without the fallback it can never skip. Controls: the same
    /// model with the fallback on, and a strategy where `MAX(ts)` is enough
    /// with the fallback off, can both skip.
    #[test]
    fn can_skip_needs_the_rowcount_fallback_for_a_lookback_model() {
        let sql = "SELECT id FROM c.raw.orders";
        let lookback = "type = \"incremental\"\ntimestamp_column = \"ts\"\nlookback = \"1 day\"\n";
        let mut no_fallback = rowcount_cfg();
        no_fallback.rowcount_fallback = false;

        let (project, model) = gate_and_model_with(sql, lookback, "");
        assert!(!SkipGate::new(no_fallback, &project).can_skip(&model, true));
        assert!(SkipGate::new(rowcount_cfg(), &project).can_skip(&model, true));

        // Control: a timestamp alone is enough where `MAX(ts)` is sufficient.
        // No loaded plain strategy has one today (`microbatch` loads as
        // `time_interval`), so the strategy is set by hand to reach the branch.
        let mut model = model;
        model.config.strategy = rocky_core::models::StrategyConfig::Microbatch {
            timestamp_column: "ts".into(),
            granularity: rocky_ir::TimeGrain::Hour,
        };
        assert!(max_ts_is_sufficient(&model.config.strategy));
        assert!(SkipGate::new(no_fallback, &project).can_skip(&model, true));
    }

    /// #3085: `can_skip` agrees with the comparison. With the fallback off,
    /// a lookback model's raw source never reads as unchanged, even when
    /// `MAX(ts)` holds, so reading its marker would be wasted.
    #[test]
    fn a_lookback_model_without_the_fallback_never_proves_a_source_unchanged() {
        let sql = "SELECT id FROM c.raw.orders";
        let lookback = "type = \"incremental\"\ntimestamp_column = \"ts\"\nlookback = \"1 day\"\n";
        let (project, model) = gate_and_model_with(sql, lookback, "");
        let mut no_fallback = rowcount_cfg();
        no_fallback.rowcount_fallback = false;
        let sig: UpstreamSig = serde_json::from_value(serde_json::json!({
            "upstream_key": "c.raw.orders",
            "max_ts": "2026-11-15T12:00:00Z",
            "row_count": 10,
        }))
        .unwrap();
        let prior = prior_with(std::slice::from_ref(&sig));
        let gate = SkipGate::new(no_fallback, &project);
        assert!(!gate.upstream_unchanged(&model, &prior, std::slice::from_ref(&sig)));
        // Control: the fallback on proves the same reading unchanged.
        let gate = SkipGate::new(rowcount_cfg(), &project);
        assert!(gate.upstream_unchanged(&model, &prior, std::slice::from_ref(&sig)));
    }

    /// #3073: `evaluate` itself reads no marker for a model that can never
    /// skip, and records none in the state it persists. A control model that
    /// can skip is probed, so the test is not passing on a dead probe.
    #[tokio::test]
    async fn evaluate_reads_no_marker_for_a_model_that_cannot_skip() {
        let sql = "SELECT id FROM c.raw.orders";
        let incremental = "type = \"incremental\"\ntimestamp_column = \"ts\"\n";
        let cases = [
            (
                "opt-out",
                "type = \"full_refresh\"\n",
                "[skip]\neligible = false\n",
            ),
            ("incremental, no lookback", incremental, ""),
        ];
        for (label, strategy, extra) in cases {
            let (project, model) = gate_and_model_with(sql, strategy, extra);
            let gate = SkipGate::new(rowcount_cfg(), &project);
            let wh = MarkerWarehouse::new(10, Some("v1"));
            let decision = gate.evaluate(&model, &ir_for(sql), &wh, None).await;
            assert!(wh.probed.lock().unwrap().is_empty(), "{label}");
            let GateDecision::Build { skip_state, .. } = decision else {
                panic!("{label}: expected a build");
            };
            assert!(
                skip_state
                    .upstream_freshness
                    .iter()
                    .all(|u| u.change_marker.is_none()),
                "{label}"
            );
        }

        // No timestamp column and no rowcount fallback: no signal can prove
        // a source unchanged.
        let (project, model) = rowcount_gate_and_model(sql);
        let mut no_signal = rowcount_cfg();
        no_signal.rowcount_fallback = false;
        let gate = SkipGate::new(no_signal, &project);
        let wh = MarkerWarehouse::new(10, Some("v1"));
        let GateDecision::Build { skip_state, .. } =
            gate.evaluate(&model, &ir_for(sql), &wh, None).await
        else {
            panic!("no signal: expected a build");
        };
        assert!(wh.probed.lock().unwrap().is_empty());
        assert!(
            skip_state
                .upstream_freshness
                .iter()
                .all(|u| u.change_marker.is_none()),
            "no signal"
        );

        // An incremental model with a lookback and the fallback off: an
        // unchanged `MAX(ts)` alone cannot prove it unchanged (#3085).
        let (lb_project, lb_model) = gate_and_model_with(
            sql,
            "type = \"incremental\"\ntimestamp_column = \"ts\"\nlookback = \"1 day\"\n",
            "",
        );
        let mut lb_cfg = rowcount_cfg();
        lb_cfg.rowcount_fallback = false;
        let gate = SkipGate::new(lb_cfg, &lb_project);
        let wh = MarkerWarehouse::new(10, Some("v1"));
        let GateDecision::Build { skip_state, .. } =
            gate.evaluate(&lb_model, &ir_for(sql), &wh, None).await
        else {
            panic!("lookback, fallback off: expected a build");
        };
        assert!(
            wh.probed.lock().unwrap().is_empty(),
            "lookback, fallback off"
        );
        assert!(
            skip_state
                .upstream_freshness
                .iter()
                .all(|u| u.change_marker.is_none()),
            "lookback, fallback off"
        );

        // Control: the same model with the fallback on is probed and the
        // marker lands in the persisted state.
        let gate = SkipGate::new(rowcount_cfg(), &project);
        let wh = MarkerWarehouse::new(10, Some("v1"));
        let GateDecision::Build { skip_state, .. } =
            gate.evaluate(&model, &ir_for(sql), &wh, None).await
        else {
            panic!("expected a build with no state store");
        };
        assert_eq!(*wh.probed.lock().unwrap(), vec!["c.raw.orders".to_string()]);
        assert_eq!(
            skip_state.upstream_freshness[0].change_marker.as_deref(),
            Some("v1")
        );
    }

    /// A reserved word or a digit-leading name needs its quotes in DuckDB.
    /// The probe writes them, so the marker exists and a same-count write
    /// is a change.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_same_count_write_to_a_reserved_or_digit_name_on_duckdb_is_a_change() {
        for table in ["order", "2024_orders"] {
            let (project, model) = rowcount_gate_and_model(&format!("SELECT id FROM \"{table}\""));
            let gate = SkipGate::new(rowcount_cfg(), &project);
            let wh = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().unwrap();
            wh.execute_statement(&format!(
                "CREATE TABLE \"{table}\" (id INTEGER, amount INTEGER); \
                 INSERT INTO \"{table}\" VALUES (1, 10), (2, 20)"
            ))
            .await
            .unwrap();

            let baseline = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
            assert!(baseline[0].change_marker.is_some(), "{table}");
            let prior = prior_with(&baseline);
            // Control: an untouched source reads as unchanged, so the
            // count and marker queries both worked.
            let untouched = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
            assert_eq!(untouched[0].row_count, Some(2), "{table}");
            assert!(
                gate.upstream_unchanged(&model, &prior, &untouched),
                "{table}"
            );
            wh.execute_statement(&format!("UPDATE \"{table}\" SET amount = 11 WHERE id = 1"))
                .await
                .unwrap();
            let now = gate.compute_upstream_sigs(&model, &wh, true).await.unwrap();
            assert_eq!(now[0].row_count, Some(2), "{table}");
            assert!(!gate.upstream_unchanged(&model, &prior, &now), "{table}");
        }
    }

    fn parts(t: Option<rocky_ir::TableRef>) -> Option<(String, String, String)> {
        t.map(|t| (t.catalog, t.schema, t.table))
    }

    fn owned(c: &str, s: &str, t: &str) -> Option<(String, String, String)> {
        Some((c.to_string(), s.to_string(), t.to_string()))
    }

    /// The source names the lineage walk produces for `from`, so the tests
    /// below cover what the gate actually sees.
    fn source_name(from: &str) -> String {
        let lineage =
            rocky_sql::lineage::extract_lineage(&format!("SELECT id FROM {from}")).unwrap();
        lineage.source_tables[0].name.clone()
    }

    #[test]
    fn marker_table_ref_accepts_only_three_plain_identifiers_elsewhere() {
        for dialect in ["databricks", "postgres"] {
            assert_eq!(
                parts(marker_table_ref("c.raw.orders", dialect)),
                owned("c", "raw", "orders")
            );
            for bad in [
                "orders",
                "raw.orders",
                "a.b.c.d",
                "`c`.`raw`.`orders`",
                "`my-project.raw.orders`",
                "`my-project`.raw.orders",
                "\"C\".raw.orders",
                "\"raw\".\"orders\"",
                "c..orders",
                "c.raw.or-ders",
                "my-project.raw.orders",
            ] {
                assert!(marker_table_ref(bad, dialect).is_none(), "{bad}");
            }
        }
    }

    /// DuckDB reads `schema.table` too, with an empty catalog, so the
    /// adapter formats it back to the text the model reads (#2962).
    #[test]
    fn marker_table_ref_reads_a_duckdb_two_part_name() {
        for (from, expected) in [
            ("raw.orders", owned("", "raw", "orders")),
            ("c.raw.orders", owned("c", "raw", "orders")),
            ("orders", owned("", "", "orders")),
            ("\"orders\"", owned("", "", "orders")),
            ("\"raw\".\"orders\"", owned("", "raw", "orders")),
            ("\"C\".raw.orders", owned("C", "raw", "orders")),
        ] {
            assert_eq!(
                parts(marker_table_ref(&source_name(from), "duckdb")),
                expected,
                "{from}"
            );
        }
        for bad in [
            "a.b.c.d",
            "\"my table\"",
            "\"raw.orders\"",
            "raw.\"or\"\"ders\"",
            "raw..orders",
            "raw.or-ders",
            "`raw`.orders",
        ] {
            assert!(marker_table_ref(bad, "duckdb").is_none(), "{bad}");
        }
    }

    /// A BigQuery project with a hyphen must be backtick-quoted to parse, and
    /// the whole path in one pair of backticks is the usual spelling (#2964).
    #[test]
    fn marker_table_ref_reads_a_bigquery_backticked_path() {
        for from in [
            "`my-project.raw.orders`",
            "`my-project`.raw.orders",
            "`my-project`.`raw`.`orders`",
            "`my-project`.`raw`.orders",
            "`my-project.raw`.orders",
            "`my-project`.`raw.orders`",
        ] {
            assert_eq!(
                parts(marker_table_ref(&source_name(from), "bigquery")),
                owned("my-project", "raw", "orders"),
                "{from}"
            );
        }
        // BigQuery names are case-sensitive and stay as written.
        assert_eq!(
            parts(marker_table_ref("`Raw_DB.Raw.Orders`", "bigquery")),
            None,
            "a quoted project takes the GCP project-ID rule"
        );
        assert_eq!(
            parts(marker_table_ref("proj.Raw.Orders", "bigquery")),
            owned("proj", "Raw", "Orders")
        );
        for bad in [
            "`raw.orders`",
            "raw.orders",
            "`my-project.raw.orders.x`",
            "`my-project.raw.or-ders`",
            "`my-project..orders`",
            "`My-Project`.raw.orders",
            "`a`.raw.orders",
            "my-project.raw.orders",
            "`c.raw.orders",
            "my-project`.raw.orders",
            "`my-project`raw.orders",
            "`my-project.raw.orders`.",
        ] {
            assert!(marker_table_ref(bad, "bigquery").is_none(), "{bad}");
        }
    }

    /// Snowflake keeps a quoted name's case and upper-cases an unquoted one
    /// (#2964). A two-part name keeps an empty catalog.
    #[test]
    fn marker_table_ref_folds_snowflake_names_to_the_stored_names() {
        for (from, expected) in [
            ("\"raw\".\"orders\"", owned("", "raw", "orders")),
            ("raw.orders", owned("", "RAW", "ORDERS")),
            (
                "\"acme\".\"raw\".\"orders\"",
                owned("acme", "raw", "orders"),
            ),
            ("acme.raw.orders", owned("ACME", "RAW", "ORDERS")),
            ("acme.\"Raw\".orders", owned("ACME", "Raw", "ORDERS")),
        ] {
            assert_eq!(
                parts(marker_table_ref(&source_name(from), "snowflake")),
                expected,
                "{from}"
            );
        }
        for bad in [
            "orders",
            "\"orders\"",
            "a.b.c.d",
            "\"a.b\".orders",
            "\"raw.orders",
            "\"ra\"\"w\".orders",
            "raw.\"or ders\"",
            "`raw`.orders",
            "raw..orders",
        ] {
            assert!(marker_table_ref(bad, "snowflake").is_none(), "{bad}");
        }
    }

    /// The trait default hands the gate the prune marker, so an adapter that
    /// has only `source_change_marker` (Databricks) keeps its veto.
    #[tokio::test]
    async fn skip_gate_change_marker_defaults_to_the_prune_marker() {
        let wh = PruneOnly(crate::testing::RecordingDialect);
        let marker = query_change_marker(&wh, "c.raw.orders").await;
        assert_eq!(marker.as_deref(), Some("m:c.raw.orders"));
    }

    /// The backtick-quoted project form gets a marker on BigQuery only. On
    /// Databricks, which also quotes with backticks, a hyphenated catalog
    /// keeps no marker, as before #2895.
    #[tokio::test]
    async fn backtick_project_gets_a_marker_only_on_bigquery() {
        let quoted = "`prod-analytics`.raw.orders";
        let databricks = PruneOnly(rocky_databricks::dialect::DatabricksSqlDialect);
        assert_eq!(query_change_marker(&databricks, quoted).await, None);
        // A plain name still gets one on Databricks.
        assert_eq!(
            query_change_marker(&databricks, "c.raw.orders")
                .await
                .as_deref(),
            Some("m:c.raw.orders")
        );
        let bigquery = PruneOnly(rocky_bigquery::dialect::BigQueryDialect);
        assert_eq!(
            query_change_marker(&bigquery, quoted).await.as_deref(),
            Some("m:prod-analytics.raw.orders")
        );
    }

    /// An adapter with only `source_change_marker`, under any dialect.
    struct PruneOnly<D>(D);
    #[async_trait::async_trait]
    impl<D: rocky_core::traits::SqlDialect + 'static> WarehouseAdapter for PruneOnly<D> {
        fn dialect(&self) -> &dyn rocky_core::traits::SqlDialect {
            &self.0
        }
        async fn execute_statement(&self, _: &str) -> rocky_core::traits::AdapterResult<()> {
            Ok(())
        }
        async fn execute_query(
            &self,
            _: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            unreachable!()
        }
        async fn describe_table(
            &self,
            _: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<rocky_ir::ir::ColumnInfo>> {
            Ok(Vec::new())
        }
        async fn source_change_marker(
            &self,
            table: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Option<String>> {
            Ok(Some(format!("m:{}", table.full_name())))
        }
    }

    #[test]
    fn change_marker_vetoes_a_moved_or_one_sided_marker() {
        assert!(!change_marker_vetoes(None, None));
        assert!(!change_marker_vetoes(Some("a"), Some("a")));
        assert!(change_marker_vetoes(Some("a"), Some("b")));
        assert!(change_marker_vetoes(Some("a"), None));
        assert!(change_marker_vetoes(None, Some("a")));
    }
}
