//! `rocky backfill` — compose a review-gated, scoped recovery plan.
//!
//! A backfill re-runs *existing* recipes over a scoped window; it never
//! rewrites SQL to "fix" data. On a failure or gap trigger, this command:
//!
//! 1. resolves the **affected models** — either an explicit `--model` set
//!    (manual) or the previous run's failed models (`--from-last-run`, i.e.
//!    the contained/quarantined window),
//! 2. expands them to their **downstream lineage closure** (everything that
//!    consumed the stale/missing output and must be rebuilt),
//! 3. orders that closure topologically (dependency-first),
//! 4. scopes partitioned models to a `--from`/`--to` window when supplied,
//! 5. estimates the rebuild cost from historical observations (offline),
//! 6. persists the plan as a `PlanKind::Backfill` and emits it.
//!
//! Step 6 binds the project's **routing identity** (adapters + pipelines) into
//! the plan, and `rocky apply` re-derives it and refuses on any mismatch — or
//! on its absence, because a backfill is governed by kind. So this command
//! REFUSES a `rocky.toml` it cannot load strictly, including one that is not
//! there at all (#1680): without it the identity cannot be produced and the
//! composed plan could only ever be refused at apply.
//!
//! The plan is **always** review-gated: `rocky apply <plan-id>` refuses to run
//! it until `rocky review <plan-id> --approve` has recorded a sign-off marker,
//! regardless of any configured policy. Backfills are where blast radius
//! hides, so the review gate is a hard rule here — not policy-tunable.
//!
//! Once approved, execution reuses the standard run path (classified retry +
//! failure containment); see [`crate::commands::run::execute_backfill_set`].

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use anyhow::{Context, Result, bail};
use rocky_compiler::compile::CompileResult;
use rocky_compiler::diagnostic::Severity;
use rocky_core::config::{PolicyCapability, PolicyPrincipal};
use rocky_core::cost::{WarehouseType, compute_observed_cost_usd, warehouse_size_to_dbu_per_hour};
use rocky_core::models::StrategyConfig;
use rocky_core::state::StateStore;
use rocky_ir::dag::{DagNode, execution_layers};

use crate::commands::audit::{blast_radius_of, project_compiler_config};
use crate::commands::containment::{ProducerIndex, ReadResolution, TwoPartReading, reaches};
use crate::commands::review::record_plan_review_escalation;
use crate::commands::run::backfill_target_adapter;
use crate::commands::run_dag_exec::default_catalog_of;
use crate::output::{
    BackfillCostEstimate, BackfillModelCost, BackfillOutput, BackfillPartitionScope, RunPlan,
    print_json,
};
use crate::plan_store::{EmbeddedCapabilities, PlanKind, write_plan_governed};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Upper bound on recent runs scanned when pricing the backfill from history.
const COST_HISTORY_SCAN: usize = 100;

/// Execute `rocky backfill`.
///
/// Resolves the worktree root from the process cwd (mirroring
/// [`crate::commands::run_apply`]) and delegates to [`run_backfill_in`].
#[allow(clippy::too_many_arguments)]
pub async fn run_backfill(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    seed_models: &[String],
    from_last_run: bool,
    partition_from: Option<&str>,
    partition_to: Option<&str>,
    include_downstream: bool,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<()> {
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    run_backfill_in(
        &cwd,
        config_path,
        state_path,
        models_dir,
        seed_models,
        from_last_run,
        partition_from,
        partition_to,
        include_downstream,
        actor,
        output_json,
    )
    .await
}

/// Inner implementation — takes an explicit project `root` so tests can pass a
/// temp dir without touching the process-global cwd. The plans directory, the
/// config and the models directory are all read under `root`, as apply reads
/// them (#2340).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_backfill_in(
    root: &Path,
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    seed_models: &[String],
    from_last_run: bool,
    partition_from: Option<&str>,
    partition_to: Option<&str>,
    include_downstream: bool,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<()> {
    if from_last_run && !seed_models.is_empty() {
        bail!(
            "pass either explicit --model names or --from-last-run, not both — \
             they are two ways to seed the same backfill"
        );
    }

    // Read the config and the models under `root`, as `rocky apply` and
    // `rocky review` do (#2340): the plan binds what it read here, and apply
    // re-reads `root.join(...)`. A relative `root` that is not the cwd would
    // otherwise plan one directory and apply another. `models_dir` itself is
    // persisted as given, because apply joins it to `root` once more. The CLI
    // passes the absolute cwd as `root`, so its behaviour does not change.
    let config_path = &root.join(config_path);
    let models_dir_at_root = crate::commands::apply::plan_models_dir(root, Some(models_dir));

    // The state store is opened only for the short reads that need it
    // (--from-last-run seeds and the cost estimate), never across the compile
    // or the warehouse describe below. A read-only handle still holds redb's
    // exclusive file lock, so a handle kept open here would make the schema
    // cache load fail and every other command see `Busy` while the describe
    // waits on the warehouse (#2914).

    // 1. Compile first so lineage + strategy are available, and so the seed
    //    resolution can validate names against the real model graph.
    let compiler_config = project_compiler_config(config_path, state_path, &models_dir_at_root)
        .context("failed to compile the project for backfill composition")?;
    let mut compiled = rocky_compiler::compile::compile(&compiler_config)
        .context("failed to compile the project for backfill composition")?;

    // 2. Resolve the affected seed models + the trigger label.
    let (seeds, trigger) = if from_last_run {
        let store = StateStore::open_read_only(state_path)
            .ok()
            .with_context(|| {
                format!(
                    "no state store at {} — --from-last-run needs run history",
                    state_path.display()
                )
            })?;
        // The handle drops at the end of this block, before the describe.
        (seeds_from_last_run(&store, &compiled)?, "last_run_failure")
    } else {
        if seed_models.is_empty() {
            bail!(
                "nothing to backfill — pass one or more --model <name> to rebuild, \
                 or --from-last-run to seed from the previous run's failed models"
            );
        }
        let mut seeds: Vec<String> = seed_models.to_vec();
        seeds.sort();
        seeds.dedup();
        // Validate explicit seeds against the model graph.
        let unknown: Vec<String> = seeds
            .iter()
            .filter(|s| compiled.semantic_graph.model_schema(s).is_none())
            .cloned()
            .collect();
        if !unknown.is_empty() {
            bail!(
                "unknown model(s) requested for backfill: {}. \
                 Run `rocky compile` to see the model names in this project.",
                unknown.join(", ")
            );
        }
        (seeds, "manual")
    };

    // The project config, loaded ONCE for everything below.
    //
    // REFUSE rather than `.ok()` (#1680). A backfill plan is always governed
    // (`PlanKind::Backfill` forces the `Agent` principal by kind — see
    // `plan_store::default_principal_for_kind` — so a human apply cannot escape
    // it) and is stamped `CURRENT_FINGERPRINT_VERSION`, which makes
    // `GovernedRunContext::require_fingerprint` true. A plan whose
    // `config_identity` is `None` therefore hits `verify_routing_identity`'s
    // `None if self.require_fingerprint` arm and is refused at apply, always.
    // Composing it writes an artifact nobody can use and a review-queue
    // escalation nobody can clear.
    //
    // The STRICT loader is deliberate, and it is the one exception to the
    // "offline command → tolerant loader" rule. The identity is
    // `config_policy_identity`, which serializes the whole adapter struct
    // INCLUDING connection fields, and apply recomputes it from a strict load.
    // A tolerant load that kept a literal `${DATABRICKS_HOST}` would bind an
    // identity apply could never match — a false refusal at apply instead of an
    // honest one here. The comparison must be strict on both sides.
    //
    // Loaded HERE, above the closure (which needs the target adapter's type) and
    // the cost estimate, on purpose: `estimate_cost` used to
    // do its own `.ok()` load, so the refusal's position was what kept that
    // second swallow unreachable. One load, passed down, cannot drift.
    let backfill_cfg = rocky_core::config::load_rocky_config(config_path).with_context(|| {
        format!(
            "failed to load config from {} — a backfill plan binds the routing identity \
             (adapters + pipelines) that `rocky apply` verifies before it executes, so a config \
             that does not load here could only produce a plan apply would refuse",
            config_path.display()
        )
    })?;

    // Check the contract types the cache cannot settle as `rocky plan` and
    // `rocky run` check them (#2896): describe the sources on the warehouse
    // the apply runs on, before the compile errors below refuse. The apply
    // replays this map and never describes live. The warehouse is opened
    // only when a contract needs it.
    let described = crate::commands::run::describe_sources_on_adapter(
        &compiled,
        &compiler_config,
        &backfill_cfg,
        &backfill_target_adapter(&backfill_cfg),
    )
    .await;
    crate::commands::run::settle_contracts_with_described_sources(
        &mut compiled,
        &compiler_config,
        &described,
    );

    // How the apply's warehouse binds a two-part read (#2824).
    let reading = two_part_reading(&backfill_cfg);

    // 3. Expand to the downstream lineage closure.
    let closure = compute_closure(&seeds, &compiled, include_downstream, &reading);

    // Compilation can return Ok with errors for individual models. Refuse
    // before writing anything when the resolved backfill would include one.
    let errors: Vec<_> = compiled
        .diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Error && closure.contains(&d.model))
        .collect();
    if !errors.is_empty() {
        for diagnostic in &errors {
            eprintln!(
                "model '{}': {}: {}",
                diagnostic.model, diagnostic.code, diagnostic.message
            );
        }
        let named: Vec<String> = errors
            .iter()
            .map(|d| format!("{} ({})", d.code, d.model))
            .collect();
        bail!(
            "backfill refused: {} compile error(s) in its model scope: {}",
            errors.len(),
            named.join(", ")
        );
    }

    // 4. Order the closure topologically (dependency-first), using only the
    //    intra-closure dependencies — upstreams outside the closure are healthy
    //    and are not rebuilt.
    let dep_by_model: HashMap<&str, &[String]> = compiled
        .project
        .dag_nodes
        .iter()
        .map(|n| (n.name.as_str(), n.depends_on.as_slice()))
        .collect();
    let ClosureOrder { layers, skipped } = order_closure(
        &closure,
        &dep_by_model,
        &physical_reader_edges(&compiled, &reading),
    )?;
    let ordered: Vec<String> = layers.iter().flatten().cloned().collect();

    // 5. Partition scope: which closure models are partitioned, and the window.
    let partitioned: Vec<String> = ordered
        .iter()
        .filter(|name| {
            compiled
                .project
                .model(name)
                .is_some_and(|m| matches!(m.config.strategy, StrategyConfig::TimeInterval { .. }))
        })
        .cloned()
        .collect();
    let partition_scope = if partition_from.is_some() || partition_to.is_some() {
        Some(BackfillPartitionScope {
            from: partition_from.map(str::to_string),
            to: partition_to.map(str::to_string),
            models: partitioned,
        })
    } else {
        None
    };

    // Reviewer-facing composition warnings. An `incremental` / `microbatch`
    // closure member cannot actually be rebuilt by re-running it: its
    // transformation SQL-gen is a bare `INSERT INTO … <model SQL>` (no
    // watermark or window literal threaded in), so a re-run either appends
    // every selected row again or — if the model self-filters against its own
    // target — inserts nothing. The reviewer must know the approved "rebuild"
    // does not repair those members' historical rows.
    let mut warnings: Vec<String> = ordered
        .iter()
        .filter_map(|name| {
            let strategy = &compiled.project.model(name)?.config.strategy;
            let label = match strategy {
                StrategyConfig::Incremental { .. } => "incremental",
                StrategyConfig::Microbatch { .. } => "microbatch",
                _ => return None,
            };
            Some(format!(
                "'{name}' is {label}: its re-run is an unguarded INSERT of the model's SELECT \
                 (append/no-op, not a windowed rebuild) — repair its history via a full-refresh \
                 variant or a manual window, then re-run"
            ))
        })
        .collect();
    warnings.extend(skipped.iter().map(|(reader, producer)| {
        format!(
            "'{reader}' may read '{producer}', but ordering '{reader}' after it would close a \
             cycle, so the plan's order leaves that edge out"
        )
    }));

    // 6. Cost estimate from historical observations (offline). Best-effort:
    // a manual backfill still composes (with an unavailable estimate) without
    // a state store. The read handle drops here so the escalation write below
    // can open its own handle on the same store.
    let store = StateStore::open_read_only(state_path).ok();
    let cost_estimate = estimate_cost(&ordered, store.as_ref(), &backfill_cfg);
    drop(store);

    // 7. Persist the plan (always review-gated).
    let run_plan = build_run_plan(models_dir, &ordered, &layers, partition_from, partition_to);
    // A backfill executes the same on-disk models it plans; bind their
    // compiled-IR fingerprint + routing identity so the apply-time TOCTOU gate
    // rejects a change.
    let identity = crate::commands::apply::config_policy_identity(&backfill_cfg);
    let config_identity = Some(identity.clone());
    // A backfill runs with no `--env`, so the governance identity + mask resolve
    // the env defaults (roles + cache-selection are env-invariant).
    let governance_identity = crate::commands::apply::governance_policy_identity(&backfill_cfg);
    // Execution-control identity (#1095(a)): `[run]`/`[reuse]`/`[resilience]`,
    // symmetric with the apply choke-point. (Hooks are refused under a governed
    // apply, #1095(c), not bound here.)
    let exec_control_identity = crate::commands::apply::execution_control_identity(&backfill_cfg);
    // Finding #4: a backfill is selection-scoped (`model_set`) and reconciles
    // ONLY tags, never masks (run.rs `execute_backfill_set` → tags), so the mask
    // is NOT bound — matching the apply choke-point, which sees `model_set` and
    // skips the mask. An empty map ⇒ empty `effective_masks`.
    let resolved_mask: std::collections::BTreeMap<String, rocky_ir::MaskStrategy> =
        std::collections::BTreeMap::new();
    // Capture the REVIEWED source-schema snapshot (finding #2) the same way
    // `compile_project` seeded the compile above (cache, `ttl_override(None)`), so
    // apply replays these exact schemas → `typed_columns` cannot drift. `Some` is
    // authoritative even when empty (a cold cache → apply types from empty).
    let reviewed_source_schemas: Option<
        std::collections::BTreeMap<String, Vec<rocky_compiler::types::TypedColumn>>,
    > = Some({
        let schema_cfg = backfill_cfg.cache.schemas.clone().with_ttl_override(None);
        crate::source_schemas::load_cached_source_schemas(&schema_cfg, state_path)
            .into_iter()
            .collect()
    });
    // Fold the seeding-independent extras (surrogate-key sidecars #1, contract
    // presence/contents #3, effective mask C) into the bound fingerprint so the
    // apply-time TOCTOU gate rejects a post-plan swap of any, built from the SAME
    // `models_dir` the apply choke-point re-reads.
    let extras = crate::commands::apply::ExecutionExtras::build(
        &crate::commands::apply::resolved_surrogate_keys(
            &models_dir_at_root,
            &compiled.project.models,
        )?,
        &compiled.project.models,
        &compiled.contract_files,
        &resolved_mask,
    );
    let capabilities = EmbeddedCapabilities {
        first_run_fills: Default::default(),
        diff_available: true,
        changed: ordered
            .iter()
            .map(|m| (m.clone(), PolicyCapability::Backfill))
            .collect(),
        models_fingerprint: crate::commands::apply::execution_ir_fingerprint(
            &compiled.project.models,
            &identity,
            &governance_identity,
            &exec_control_identity,
            &extras,
        ),
        // The models alone, as `approval_scope::scope_models_only_fingerprint`
        // hashes one unit: no identities, and the mask is already empty here.
        models_only_fingerprint: crate::commands::apply::execution_ir_fingerprint(
            &compiled.project.models,
            "",
            "",
            "",
            &extras,
        ),
        config_identity,
        fingerprint_version: crate::plan_store::CURRENT_FINGERPRINT_VERSION,
        reviewed_source_schemas,
        // Name-sorted for a stable `plan_id`; empty is left out of the JSON.
        described_source_schemas: described.into_iter().collect(),
    };
    let plan_id = write_plan_governed(
        root,
        PlanKind::Backfill,
        &run_plan,
        PolicyPrincipal::Agent,
        capabilities,
    )
    .context("failed to persist the backfill plan")?;

    // A backfill's apply bails on the missing review marker before
    // `evaluate_apply_policy` could record anything, so record its escalation
    // at creation — this one plan-level row is what puts it in the review
    // queue (and in front of the governor's MCP approve path).
    record_plan_review_escalation(
        state_path,
        &plan_id,
        PolicyPrincipal::Agent,
        actor,
        PolicyCapability::Backfill,
        &format!("backfill: {} model(s)", ordered.len()),
        // The label above is a summary, not a graph key. These are the keys:
        // every model in the resolved closure, so the queue can rank the plan
        // by its widest downstream radius instead of by age alone (#1766).
        ordered.clone(),
        "backfill plan awaits review — backfills are unconditionally review-gated (blast \
         radius hides in scoped rebuilds)",
    );

    let message = format!(
        "composed a backfill of {} model(s) ({} seed → {} closure); review required before apply",
        ordered.len(),
        seeds.len(),
        ordered.len(),
    );

    let output = BackfillOutput {
        version: VERSION.to_string(),
        command: "backfill".to_string(),
        trigger: trigger.to_string(),
        plan_id: plan_id.clone(),
        requires_review: true,
        seed_models: seeds,
        models: ordered,
        execution_layers: layers,
        partition_scope,
        cost_estimate,
        review_command: format!("rocky review {plan_id} --approve"),
        apply_command: format!("rocky apply {plan_id}"),
        warnings,
        message: message.clone(),
    };

    if output_json {
        print_json(&output)?;
    } else {
        print_table(&output);
    }
    Ok(())
}

/// Seed a backfill from the most recent run's failed models — the
/// contained/quarantined window a `PartialFailure` left behind.
///
/// A failure is only a usable seed when it was recorded against a real model
/// name. Failures the run loop could only attribute to a sentinel
/// (`<cycle>`, or a failure outside the model phase) are dropped, and a clear error asks
/// for an explicit `--model`. Enabling failure containment (`[resilience]
/// contain_failures`) records the model by name, which makes this trigger
/// resolve the contained window directly.
///
/// "The most recent run" is the most recent production run (#2201): a
/// backfill rebuilds production targets, so a shadow or branch run's failures
/// say nothing about what production is missing. A run recorded before runs
/// carried a scope is eligible, as it was before.
fn seeds_from_last_run(store: &StateStore, compiled: &CompileResult) -> Result<Vec<String>> {
    let latest = last_production_run(store)?;
    let mut failed: Vec<String> = latest
        .models_executed
        .iter()
        .filter(|m| m.status == "failed")
        .map(|m| m.model_name.clone())
        .collect();
    failed.sort();
    failed.dedup();
    if failed.is_empty() {
        bail!(
            "the most recent run '{}' recorded no failed models — nothing to backfill. \
             Pass explicit --model names to force a rebuild.",
            latest.run_id
        );
    }

    // Keep only failures that map to a real model; drop run-loop sentinels.
    let seeds: Vec<String> = failed
        .iter()
        .filter(|m| compiled.semantic_graph.model_schema(m).is_some())
        .cloned()
        .collect();
    if seeds.is_empty() {
        bail!(
            "the most recent run '{}' failed, but its failure was not attributed to a \
             named model (recorded as: {}). `[resilience] contain_failures` is on by default, \
             and this project set it to false. Remove that setting so failures are named, or pass \
             explicit --model names to backfill.",
            latest.run_id,
            failed.join(", ")
        );
    }
    Ok(seeds)
}

/// The run `--from-last-run` seeds from: the newest production run, or a
/// run recorded before runs carried a scope. See [`seeds_from_last_run`].
fn last_production_run(store: &StateStore) -> Result<rocky_core::state::RunRecord> {
    let runs = store
        .list_runs_matching(1, |r| {
            r.counts_as_production(rocky_core::state::UnrecordedScope::Count)
        })
        .context("failed to read run history for --from-last-run")?;
    runs.into_iter()
        .next()
        .context("no production runs recorded yet — nothing to backfill from --from-last-run")
}

/// The two-part reading of the warehouse a backfill apply runs on
/// ([`backfill_target_adapter`]), with the default catalog its config gives.
fn two_part_reading(cfg: &rocky_core::config::RockyConfig) -> TwoPartReading {
    cfg.adapters
        .get(&backfill_target_adapter(cfg))
        .map_or(TwoPartReading::SchemaTable, |adapter| {
            TwoPartReading::for_dialect(&adapter.adapter_type, default_catalog_of(adapter))
        })
}

/// The set of models to rebuild: the seeds plus (optionally) their transitive
/// downstream lineage closure.
fn compute_closure(
    seeds: &[String],
    compiled: &CompileResult,
    include_downstream: bool,
    reading: &TwoPartReading,
) -> BTreeSet<String> {
    let mut closure: BTreeSet<String> = seeds.iter().cloned().collect();
    if include_downstream {
        for seed in seeds {
            if let Some((_, transitive)) = blast_radius_of(compiled, seed) {
                closure.extend(transitive);
            }
        }
        extend_with_physical_readers(&mut closure, compiled, reading);
    }
    closure
}

/// The producers one model reads by name, split by what ordering may do with
/// the edge.
#[derive(Debug)]
struct ReaderEdges {
    reader: String,
    /// Ordered like a declared dependency: a cycle through one fails the plan.
    firm: Vec<String>,
    /// Reached only by the `catalog.table` reading of a two-part read, which
    /// may be wrong. [`order_closure`] leaves one out when it closes a cycle,
    /// as the run's containment ordering does (#2824).
    catalog_table: Vec<String>,
    /// Reached only by a read Rocky cannot bind, such as one that may be a
    /// `WITH` name or a table (`ModelSchema::possible_reads`, #3385). The
    /// weakest guess: placed after `catalog_table`, and left out of the order
    /// when it closes a cycle.
    possible: Vec<String>,
}

/// The [`ReaderEdges`] of every model that has any. `firm` and `catalog_table`
/// are filled only for a model whose read set is provably enumerable; they are
/// the `physical ∪ bare` half of the containment plane's edge set, resolved
/// against the produced-target index. Ref-declared dependencies are NOT
/// included (the semantic graph already carries them).
fn physical_reader_edges(compiled: &CompileResult, reading: &TwoPartReading) -> Vec<ReaderEdges> {
    let producers = ProducerIndex::of_project(&compiled.project, reading);

    compiled
        .project
        .models
        .iter()
        .filter_map(|m| {
            let dialect = compiled
                .project
                .target_dialects
                .parse_dialect(&m.config.name);
            let lineage =
                rocky_sql::lineage_complete::lineage_is_provably_complete(&m.sql, dialect)
                    .then(|| rocky_sql::lineage::extract_lineage_with(&m.sql, dialect).ok())
                    .flatten();
            let schema = compiled.semantic_graph.model_schema(&m.config.name);
            // A bare name the compile did not bind to this producer. It stays a
            // guess: as a firm edge it could fail the plan on a cycle.
            let bound = |p: &String| schema.is_none_or(|s| s.upstream.contains(p));
            let mut possible: BTreeSet<String> = schema
                .into_iter()
                .flat_map(|s| s.possible_reads.iter().cloned())
                .collect();
            let mut firm: Vec<String> = Vec::new();
            let mut catalog_table: Vec<String> = Vec::new();
            for read in lineage.into_iter().flat_map(|l| l.source_tables) {
                match producers.resolve(&m.config.name, &read.name) {
                    ReadResolution::Edges(models) if !read.name.contains('.') => {
                        let (sure, guessed): (Vec<_>, Vec<_>) = models.into_iter().partition(bound);
                        firm.extend(sure);
                        possible.extend(guessed);
                    }
                    ReadResolution::Edges(models) => firm.extend(models),
                    ReadResolution::CatalogTable {
                        schema_edge,
                        other_edges,
                    } => {
                        firm.extend(schema_edge);
                        catalog_table.extend(other_edges);
                    }
                    ReadResolution::Ambiguous | ReadResolution::External => {}
                }
            }
            firm.retain(|p| *p != m.config.name);
            catalog_table.retain(|p| *p != m.config.name && !firm.contains(p));
            possible
                .retain(|p| *p != m.config.name && !firm.contains(p) && !catalog_table.contains(p));
            let possible: Vec<String> = possible.into_iter().collect();
            let any = !(firm.is_empty() && catalog_table.is_empty() && possible.is_empty());
            any.then(|| ReaderEdges {
                reader: m.config.name.clone(),
                firm,
                catalog_table,
                possible,
            })
        })
        .collect()
}

/// Fold **physical-name consumers** into the closure, to a fixpoint.
///
/// The semantic graph carries only `ref()` edges — a raw-SQL model reading a
/// closure member's *target table by physical name* (`marts.orders_current`)
/// has no graph edge, yet it consumed exactly the stale output this recovery
/// exists to repair, and the runtime containment plane models that edge
/// (`ref ∪ physical ∪ bare`). Resolve every model's enumerable reads against
/// the produced-target index ([`ProducerIndex`], the same machinery
/// containment uses) and pull matching readers — plus THEIR `ref()`
/// downstream — into the closure until nothing new is added.
///
/// Scope mirrors containment's documented guarantee: readers whose read sets
/// cannot be fully enumerated (CTEs, sub-queries — `lineage_is_provably_
/// complete` rejects them) are best-effort out; declare the dependency with
/// `ref()` for the hard guarantee. That limit is for the `firm` and
/// `catalog_table` reads. A [`ReaderEdges::possible`] read joins for any model.
fn extend_with_physical_readers(
    closure: &mut BTreeSet<String>,
    compiled: &CompileResult,
    reading: &TwoPartReading,
) {
    let physical_edges = physical_reader_edges(compiled, reading);

    loop {
        let mut grew = false;
        for edges in &physical_edges {
            let reader = &edges.reader;
            if closure.contains(reader) {
                continue;
            }
            let mut read_producers = edges
                .firm
                .iter()
                .chain(&edges.catalog_table)
                .chain(&edges.possible);
            if read_producers.any(|p| closure.contains(p)) {
                closure.insert(reader.clone());
                if let Some((_, transitive)) = blast_radius_of(compiled, reader) {
                    closure.extend(transitive);
                }
                grew = true;
            }
        }
        if !grew {
            break;
        }
    }
}

/// A closure's execution layers, and the `(reader, producer)`
/// guessed edges left out of them because each would close a cycle.
#[derive(Debug)]
struct ClosureOrder {
    layers: Vec<Vec<String>>,
    skipped: Vec<(String, String)>,
}

/// Topologically order a closure using only its intra-closure dependencies.
///
/// Upstreams outside the closure are healthy and not rebuilt, so they impose
/// no ordering constraint on the backfill. The result mirrors the order the
/// run path builds the closure in (the project's topological layers, filtered
/// to the set), so the emitted plan and the eventual execution agree.
///
/// Declared dependencies and firm reads are placed first. Each
/// `catalog.table` edge, then each [`ReaderEdges::possible`] edge, is added in
/// sorted order, unless it would close a cycle. Two `possible` edges between
/// the same models are both left out. The reader stays in the closure either way.
fn order_closure(
    closure: &BTreeSet<String>,
    dep_by_model: &HashMap<&str, &[String]>,
    physical_edges: &[ReaderEdges],
) -> Result<ClosureOrder> {
    // Physical/bare reads impose the same ordering constraint as `ref()`
    // edges within the closure: a reader rebuilt before its producer would
    // consume the exact stale rows this recovery repairs.
    let mut depends_on: BTreeMap<String, BTreeSet<String>> = closure
        .iter()
        .map(|m| {
            let declared = dep_by_model.get(m.as_str()).copied().unwrap_or(&[]);
            let upstreams = declared
                .iter()
                .filter(|d| closure.contains(*d))
                .cloned()
                .collect();
            (m.clone(), upstreams)
        })
        .collect();
    // The tier comes first, so the weaker guess is the one a cycle leaves out.
    let mut guesses: BTreeSet<(u8, &str, &str)> = BTreeSet::new();
    for edges in physical_edges {
        let Some(upstreams) = depends_on.get_mut(&edges.reader) else {
            continue;
        };
        upstreams.extend(edges.firm.iter().filter(|p| closure.contains(*p)).cloned());
        for (tier, producers) in [(0, &edges.catalog_table), (1, &edges.possible)] {
            for producer in producers.iter().filter(|p| closure.contains(*p)) {
                guesses.insert((tier, edges.reader.as_str(), producer.as_str()));
            }
        }
    }
    let mut skipped = Vec::new();
    for &(tier, reader, producer) in &guesses {
        // Ordered already, by a declared dependency or a stronger read.
        if reaches(&depends_on, reader, producer) {
            continue;
        }
        // Two unbound reads of each other's table order neither model, as in
        // a run: the model names must not choose.
        let mutual = tier == 1 && guesses.contains(&(tier, producer, reader));
        if mutual || reaches(&depends_on, producer, reader) {
            skipped.push((reader.to_string(), producer.to_string()));
        } else if let Some(upstreams) = depends_on.get_mut(reader) {
            upstreams.insert(producer.to_string());
        }
    }
    let nodes: Vec<DagNode> = depends_on
        .into_iter()
        .map(|(name, upstreams)| DagNode {
            name,
            depends_on: upstreams.into_iter().collect(),
        })
        .collect();
    let layers = execution_layers(&nodes)
        .map_err(|e| anyhow::anyhow!("failed to order the backfill closure: {e:?}"))?;
    Ok(ClosureOrder { layers, skipped })
}

/// Build the persisted `RunPlan` payload for the backfill. The apply path
/// reads `models` (the closure), `execution_layers`, `models_dir`, and the
/// partition window off this.
fn build_run_plan(
    models_dir: &Path,
    ordered: &[String],
    layers: &[Vec<String>],
    partition_from: Option<&str>,
    partition_to: Option<&str>,
) -> RunPlan {
    RunPlan {
        filter: None,
        pipeline: None,
        model: None,
        branch: None,
        partition: None,
        partition_from: partition_from.map(str::to_string),
        partition_to: partition_to.map(str::to_string),
        latest: false,
        missing: false,
        lookback: None,
        parallel: 1,
        run_all: false,
        env: None,
        models_dir: Some(models_dir.to_string_lossy().into_owned()),
        resume: None,
        resume_latest: false,
        shadow: false,
        shadow_suffix: None,
        shadow_schema: None,
        dag: false,
        idempotency_key: None,
        governance_override: None,
        models: ordered.to_vec(),
        execution_layers: layers.to_vec(),
        // A backfill re-runs existing recipes; it is never product-bound.
        product_id: None,
        spec_digest: None,
        intent: None,
    }
}

/// Price the backfill from the most recent recorded execution of each closure
/// model, using the same warehouse cost formula as `rocky cost`. Offline and
/// approximate — always surfaced as an estimate.
fn estimate_cost(
    ordered: &[String],
    store: Option<&StateStore>,
    cfg: &rocky_core::config::RockyConfig,
) -> BackfillCostEstimate {
    let warehouse = resolve_warehouse(cfg);
    let latest_exec = latest_success_executions(store, ordered);

    let mut per_model = Vec::with_capacity(ordered.len());
    let mut total = 0.0;
    let mut any_priced = false;
    for model in ordered {
        let found = latest_exec.get(model);
        let cost = found.and_then(|(exec, _)| {
            warehouse.and_then(|(wh, dbu_per_hour, cost_per_dbu)| {
                compute_observed_cost_usd(
                    wh,
                    exec.bytes_scanned,
                    exec.duration_ms,
                    dbu_per_hour,
                    cost_per_dbu,
                )
            })
        });
        if let Some(c) = cost {
            total += c;
            any_priced = true;
        }
        per_model.push(BackfillModelCost {
            model_name: model.clone(),
            cost_usd: cost,
            duration_ms: found.map(|(exec, _)| exec.duration_ms),
            source_run_id: found.map(|(_, run_id)| run_id.clone()),
        });
    }

    BackfillCostEstimate {
        is_estimate: true,
        basis: if any_priced {
            "historical_observed".to_string()
        } else {
            "unavailable".to_string()
        },
        total_cost_usd: any_priced.then_some(total),
        per_model,
    }
}

/// The most recent successful execution of each requested model, scanning the
/// last [`COST_HISTORY_SCAN`] runs newest-first. Returns `(execution, run_id)`
/// per model that has one.
fn latest_success_executions(
    store: Option<&StateStore>,
    models: &[String],
) -> HashMap<String, (rocky_core::state::ModelExecution, String)> {
    let mut out: HashMap<String, (rocky_core::state::ModelExecution, String)> = HashMap::new();
    let Some(store) = store else {
        return out;
    };
    // Production runs only (#2201): the estimate prices a production rebuild.
    let Ok(runs) = store.list_runs_matching(COST_HISTORY_SCAN, |r| {
        r.counts_as_production(rocky_core::state::UnrecordedScope::Count)
    }) else {
        return out;
    };
    let wanted: BTreeSet<&str> = models.iter().map(String::as_str).collect();
    // `list_runs` is newest-first, so the first execution we see for a model is
    // the most recent one — keep it and never overwrite.
    for run in &runs {
        for exec in &run.models_executed {
            if exec.status == "success"
                && wanted.contains(exec.model_name.as_str())
                && !out.contains_key(&exec.model_name)
            {
                out.insert(exec.model_name.clone(), (exec.clone(), run.run_id.clone()));
            }
        }
    }
    out
}

/// Resolve `(warehouse, dbu_per_hour, cost_per_dbu)` from the ALREADY-LOADED
/// config, or `None` when it names no billed warehouse.
///
/// Takes the config rather than a path (#1680): it used to re-load with
/// `.ok()?`, a second swallow of the same error the caller now refuses on.
fn resolve_warehouse(cfg: &rocky_core::config::RockyConfig) -> Option<(WarehouseType, f64, f64)> {
    let preferred = cfg
        .adapters
        .get("default")
        .map(|a| a.adapter_type.clone())
        .or_else(|| cfg.adapters.values().next().map(|a| a.adapter_type.clone()))?;
    let wh = WarehouseType::from_adapter_type(&preferred)?;
    let dbu_per_hour = warehouse_size_to_dbu_per_hour(&cfg.cost.warehouse_size);
    Some((wh, dbu_per_hour, cfg.cost.compute_cost_per_dbu_or_default()))
}

/// Render the composed plan as a concise human-readable report.
fn print_table(out: &BackfillOutput) {
    println!("backfill plan {} (trigger: {})", out.plan_id, out.trigger);
    println!("  seeds:   {}", out.seed_models.join(", "));
    println!("  rebuild: {} model(s)", out.models.len());
    for (i, layer) in out.execution_layers.iter().enumerate() {
        println!("    layer {}: {}", i + 1, layer.join(", "));
    }
    if let Some(scope) = &out.partition_scope {
        let from = scope.from.as_deref().unwrap_or("-");
        let to = scope.to.as_deref().unwrap_or("-");
        println!(
            "  partitions: {}..{} over [{}]",
            from,
            to,
            scope.models.join(", ")
        );
    }
    for w in &out.warnings {
        println!("  ⚠ {w}");
    }
    match out.cost_estimate.total_cost_usd {
        Some(c) => println!(
            "  est. cost: ${c:.6} (estimate, {})",
            out.cost_estimate.basis
        ),
        None => println!("  est. cost: - ({})", out.cost_estimate.basis),
    }
    println!("  review required before apply:");
    println!("    {}", out.review_command);
    println!("    {}", out.apply_command);
}

#[cfg(test)]
mod tests {
    /// Drive the async plan composer from a sync test.
    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a test runtime")
            .block_on(future)
    }
    use super::*;

    /// The smallest `rocky.toml` the strict loader accepts. `rocky backfill`
    /// needs one because the plan binds the routing identity.
    const DUCKDB: TwoPartReading = TwoPartReading::SchemaOrCatalogTable {
        default_catalog: None,
    };

    fn reading_of(config: &str) -> TwoPartReading {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, config).unwrap();
        two_part_reading(&rocky_core::config::load_rocky_config(&path).unwrap())
    }

    /// #2824: the plan takes the reading of the adapter its apply runs on.
    #[test]
    fn two_part_reading_follows_the_target_adapter() {
        let reading = |warehouse: &str| {
            reading_of(&format!(
                "[adapter.wh]\ntype = \"{warehouse}\"\n\n\
                 [adapter.other]\ntype = \"duckdb\"\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target]\nadapter = \"wh\"\n"
            ))
        };

        assert!(matches!(
            reading("duckdb"),
            TwoPartReading::SchemaOrCatalogTable { .. }
        ));
        assert_eq!(reading("snowflake"), TwoPartReading::SchemaTable);
    }

    /// #2824: with no pipeline the apply takes the adapter named `default`,
    /// and the plan reads names for that same adapter, default catalog
    /// included.
    #[cfg(feature = "duckdb")]
    #[test]
    fn two_part_reading_without_a_pipeline_takes_the_default_adapter() {
        assert_eq!(
            reading_of("[adapter]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n"),
            TwoPartReading::SchemaOrCatalogTable {
                default_catalog: Some("wh".to_string())
            }
        );
    }

    const MINIMAL_CONFIG: &str = "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n";

    /// Parses as TOML but fails a validator: `fivetran` is discovery-only and
    /// needs `kind = "discovery"`. Present-and-broken, not absent.
    const BROKEN_CONFIG: &str =
        "[adapter.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n";

    fn deps(pairs: &[(&str, &[&str])]) -> HashMap<String, Vec<String>> {
        pairs
            .iter()
            .map(|(name, ds)| {
                (
                    name.to_string(),
                    ds.iter().map(ToString::to_string).collect(),
                )
            })
            .collect()
    }

    /// FIX: the recovery closure folds PHYSICAL-name consumers in. A raw-SQL
    /// reader of a seed's target table has no `ref()` edge — the semantic
    /// graph alone leaves it out and the approved recovery leaves it stale —
    /// but the runtime containment plane models exactly that edge, so the
    /// closure must too. Its own `ref()` downstream rides along, and the plan
    /// layers order the reader strictly after its producer.
    #[test]
    fn closure_includes_physical_readers_of_seed_targets() {
        use rocky_compiler::compile::{self, CompilerConfig};

        let dir = tempfile::TempDir::new().unwrap();
        let write = |name: &str, sql: &str, table: &str| {
            std::fs::write(dir.path().join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                dir.path().join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{table}\"\n"
                ),
            )
            .unwrap();
        };
        write("a", "SELECT 1 AS id", "a_tbl");
        // Physical 2-part read of a's target — no ref edge to `a`.
        write("d", "SELECT id FROM s.a_tbl", "d_tbl");
        // Bare-read downstream of the physical reader. A bare read binds to
        // the model that WRITES the table (#1354), so it names `d_tbl`.
        write("e", "SELECT id FROM d_tbl", "e_tbl");

        let config = CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let compiled = compile::compile(&config).unwrap();

        let closure = compute_closure(&["a".to_string()], &compiled, true, &DUCKDB);
        assert!(closure.contains("a"));
        assert!(
            closure.contains("d"),
            "the physical reader of a's target must join the closure: {closure:?}"
        );
        assert!(
            closure.contains("e"),
            "the physical reader's ref() downstream rides along: {closure:?}"
        );

        // And the plan layers order the reader strictly after its producer.
        let dep_by_model: HashMap<&str, &[String]> = compiled
            .project
            .dag_nodes
            .iter()
            .map(|n| (n.name.as_str(), n.depends_on.as_slice()))
            .collect();
        let layers = order_closure(
            &closure,
            &dep_by_model,
            &physical_reader_edges(&compiled, &DUCKDB),
        )
        .unwrap()
        .layers;
        let layer_of = |name: &str| {
            layers
                .iter()
                .position(|l| l.iter().any(|m| m == name))
                .unwrap_or_else(|| panic!("{name} missing from layers {layers:?}"))
        };
        assert!(
            layer_of("a") < layer_of("d"),
            "physical reader must be layered after its producer: {layers:?}"
        );
        assert!(layer_of("d") < layer_of("e"));
    }

    /// #3230: on ClickHouse a read in another case than the seed's target is
    /// another table, so its reader is not rebuilt.
    #[test]
    fn closure_leaves_out_a_reader_of_another_case_on_clickhouse() {
        use rocky_compiler::compile::{self, CompilerConfig};
        use rocky_compiler::operand_check::{OperandTarget, TargetDialects};

        let dir = tempfile::TempDir::new().unwrap();
        for (name, sql) in [
            ("a", "SELECT 1 AS id"),
            ("other", "SELECT id FROM s.A"),
            ("spelled", "SELECT id FROM s.a"),
        ] {
            std::fs::write(dir.path().join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                dir.path().join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[target]\ncatalog = \"c\"\nschema = \"s\"\n\
                     table = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
        let clickhouse = TargetDialects::uniform(OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        });
        for (target_dialects, joins) in [(clickhouse, false), (TargetDialects::default(), true)] {
            let compiled = compile::compile(&CompilerConfig {
                models_dir: dir.path().to_path_buf(),
                target_dialects,
                ..Default::default()
            })
            .unwrap();
            let closure = compute_closure(
                &["a".to_string()],
                &compiled,
                true,
                &TwoPartReading::SchemaTable,
            );
            assert_eq!(closure.contains("other"), joins, "{closure:?}");
            assert!(closure.contains("spelled"), "{closure:?}");
        }
    }

    /// #2824: a reader that names a seed's target as `catalog.table` joins the
    /// closure, also when another model matches the same read as
    /// `schema.table`.
    #[test]
    fn closure_includes_catalog_table_readers() {
        use rocky_compiler::compile::{self, CompilerConfig};

        let dir = tempfile::TempDir::new().unwrap();
        let write = |name: &str, sql: &str, catalog: &str, schema: &str, table: &str| {
            std::fs::write(dir.path().join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                dir.path().join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"{catalog}\"\nschema = \"{schema}\"\n\
                     table = \"{table}\"\n"
                ),
            )
            .unwrap();
        };
        write("a", "SELECT 1 AS id", "c2", "main", "t");
        write("d", "SELECT id FROM c2.t", "c", "s", "d_tbl");
        write("other", "SELECT 1 AS id", "z", "c2", "t");

        let config = CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let compiled = compile::compile(&config).unwrap();

        for seed in ["a", "other"] {
            let closure = compute_closure(&[seed.to_string()], &compiled, true, &DUCKDB);
            assert!(closure.contains("d"), "seed {seed}: {closure:?}");
        }

        // Elsewhere `c2.t` is `schema.table` only: `a` has no reader.
        let closure = compute_closure(
            &["a".to_string()],
            &compiled,
            true,
            &TwoPartReading::SchemaTable,
        );
        assert!(!closure.contains("d"), "{closure:?}");
    }

    fn compile_models(models: &[(&str, &str, &str)]) -> (tempfile::TempDir, CompileResult) {
        compile_models_on(models, Default::default())
    }

    fn compile_models_on(
        models: &[(&str, &str, &str)],
        target_dialects: rocky_compiler::operand_check::TargetDialects,
    ) -> (tempfile::TempDir, CompileResult) {
        use rocky_compiler::compile::{self, CompilerConfig};

        let dir = tempfile::TempDir::new().unwrap();
        for (name, sql, config) in models {
            std::fs::write(dir.path().join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                dir.path().join(format!("{name}.toml")),
                format!("name = \"{name}\"\n{config}"),
            )
            .unwrap();
        }
        let compiled = compile::compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            target_dialects,
            ..Default::default()
        })
        .unwrap();
        (dir, compiled)
    }

    fn order(compiled: &CompileResult, seed: &str) -> ClosureOrder {
        let closure = compute_closure(&[seed.to_string()], compiled, true, &DUCKDB);
        let dep_by_model: HashMap<&str, &[String]> = compiled
            .project
            .dag_nodes
            .iter()
            .map(|n| (n.name.as_str(), n.depends_on.as_slice()))
            .collect();
        order_closure(
            &closure,
            &dep_by_model,
            &physical_reader_edges(compiled, &DUCKDB),
        )
        .unwrap()
    }

    /// #2824: `<database>.bad` names the target of a model with no `catalog`,
    /// so its reader joins the closure of a config with no pipeline.
    #[cfg(feature = "duckdb")]
    #[test]
    fn closure_includes_default_catalog_readers() {
        let target = |table: &str| {
            format!(
                "\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"\"\nschema = \"s\"\ntable = \"{table}\"\n"
            )
        };
        let (_dir, compiled) = compile_models(&[
            ("bad", "SELECT 1 AS id", &target("bad")),
            ("reader", "SELECT id FROM wh.bad", &target("reader_tbl")),
        ]);
        let reading = reading_of("[adapter]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n");

        let closure = compute_closure(&["bad".to_string()], &compiled, true, &reading);
        assert!(closure.contains("reader"), "{closure:?}");
    }

    /// #2824: a `catalog.table` edge that closes a cycle is left out of the
    /// order. Both models stay in the closure and the plan does not fail.
    #[test]
    fn order_closure_leaves_out_a_catalog_table_edge_that_closes_a_cycle() {
        let target = |table: &str| {
            format!(
                "\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c2\"\nschema = \"main\"\ntable = \"{table}\"\n"
            )
        };
        let with_dep = format!("depends_on = [\"b\"]\n{}", target("a"));
        let (_dir, compiled) = compile_models(&[
            ("a", "SELECT 1 AS id", &with_dep),
            ("b", "SELECT id FROM c2.a", &target("b")),
        ]);

        let order = order(&compiled, "b");
        assert_eq!(order.layers, vec![vec!["b"], vec!["a"]]);
        assert_eq!(order.skipped, vec![("b".to_string(), "a".to_string())]);
    }

    /// #3385: on Snowflake `"orders"` beside a `WITH` name `orders` may be the
    /// table, so its reader is rebuilt, after `orders`, as with no `WITH`.
    #[test]
    fn closure_includes_a_reader_that_may_read_a_with_name() {
        use rocky_compiler::operand_check::{OperandDialect, OperandTarget, TargetDialects};

        const UNSURE: &str = "WITH orders AS (SELECT 1 AS id) SELECT status FROM \"orders\"";
        let target = |table: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{table}\"\n")
        };
        let snowflake = || {
            TargetDialects::uniform(OperandTarget::Targets {
                dialects: vec![OperandDialect::Snowflake],
                unruled: Vec::new(),
            })
        };
        for mart in ["SELECT status FROM \"orders\"", UNSURE] {
            let (_dir, compiled) = compile_models_on(
                &[
                    ("orders", "SELECT 1 AS id, 2 AS status", &target("orders")),
                    // Sorts before `orders`: only the edge puts it later.
                    ("mart", mart, &target("mart")),
                    ("leaf", "SELECT status FROM mart", &target("leaf")),
                ],
                snowflake(),
            );
            let order = order(&compiled, "orders");
            assert_eq!(
                order.layers,
                vec![vec!["orders"], vec!["mart"], vec!["leaf"]],
                "{mart}"
            );
            assert!(order.skipped.is_empty(), "{mart}");
        }

        // `orders` must run after `mart`: the guess is left out and reported.
        let after_mart = format!("depends_on = [\"mart\"]\n{}", target("orders"));
        let (_dir, compiled) = compile_models_on(
            &[
                ("orders", "SELECT 1 AS id, 2 AS status", &after_mart),
                ("mart", UNSURE, &target("mart")),
            ],
            snowflake(),
        );
        for seed in ["orders", "mart"] {
            let order = order(&compiled, seed);
            assert_eq!(order.layers, vec![vec!["mart"], vec!["orders"]], "{seed}");
            assert_eq!(
                order.skipped,
                vec![("mart".to_string(), "orders".to_string())],
                "{seed}"
            );
        }
    }

    /// #3387: a read in a place that derives no edge is rebuilt, and after the
    /// model it reads. One that would close a cycle is left out of the order.
    #[test]
    fn closure_includes_a_reader_that_reads_in_an_unlisted_place() {
        let target = |table: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{table}\"\n")
        };
        let ephemeral = format!("[strategy]\ntype = \"ephemeral\"\n{}", target("orders"));
        let plain = target("orders");
        for (orders, mart) in [
            (
                &plain,
                "SELECT * FROM orders PIVOT (SUM(id) FOR status IN (1, 2))",
            ),
            (&plain, "SELECT 1 AS status LIMIT (SELECT id FROM orders)"),
            (&plain, "SELECT status FROM IDENTIFIER('orders')"),
            (&ephemeral, "SELECT status FROM \"orders\""),
        ] {
            let (_dir, compiled) = compile_models(&[
                ("orders", "SELECT 1 AS id, 2 AS status", orders),
                ("mart", mart, &target("mart")),
                ("leaf", "SELECT 1 AS one FROM mart", &target("leaf")),
            ]);
            let order = order(&compiled, "orders");
            assert_eq!(
                order.layers,
                vec![vec!["orders"], vec!["mart"], vec!["leaf"]],
                "{mart}"
            );
            assert!(order.skipped.is_empty(), "{mart}");
        }

        let after_mart = format!("depends_on = [\"mart\"]\n{plain}");
        let (_dir, compiled) = compile_models(&[
            ("orders", "SELECT 1 AS id", &after_mart),
            (
                "mart",
                "SELECT 1 AS id LIMIT (SELECT id FROM orders)",
                &target("mart"),
            ),
        ]);
        let order = order(&compiled, "orders");
        assert_eq!(order.layers, vec![vec!["mart"], vec!["orders"]]);
        assert_eq!(
            order.skipped,
            vec![("mart".to_string(), "orders".to_string())]
        );
    }

    /// #3385: a bare name that two models write (`E056`) may read either, so
    /// its reader counts for both.
    #[test]
    fn blast_radius_includes_an_ambiguous_reader_of_each_writer() {
        let target = |schema: &str, table: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"{schema}\"\ntable = \"{table}\"\n")
        };
        let (_dir, compiled) = compile_models(&[
            ("a", "SELECT 1 AS id", &target("s1", "t")),
            ("b", "SELECT 1 AS id", &target("s2", "t")),
            ("reader", "SELECT id FROM t", &target("s1", "reader")),
        ]);
        for writer in ["a", "b"] {
            let reader = vec!["reader".to_string()];
            assert_eq!(
                blast_radius_of(&compiled, writer),
                Some((reader.clone(), reader))
            );
        }
    }

    /// #3385: a binding the compile drops to break a cycle (`D013`) counts,
    /// and its edge is left out of the order instead of failing the plan.
    #[test]
    fn a_dropped_binding_counts_and_does_not_fail_the_plan() {
        let target = |table: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{table}\"\n")
        };
        let after_b = format!("depends_on = [\"b\"]\n{}", target("a_tbl"));
        let (_dir, compiled) = compile_models(&[
            ("a", "SELECT 1 AS id", &after_b),
            ("b", "SELECT id FROM a_tbl", &target("b")),
        ]);
        assert!(compiled.diagnostics.iter().any(|d| &*d.code == "D013"));
        let reader = vec!["b".to_string()];
        assert_eq!(
            blast_radius_of(&compiled, "a"),
            Some((reader.clone(), reader))
        );
        for seed in ["a", "b"] {
            let order = order(&compiled, seed);
            assert_eq!(order.layers, vec![vec!["b"], vec!["a"]], "{seed}");
            assert_eq!(
                order.skipped,
                vec![("b".to_string(), "a".to_string())],
                "{seed}"
            );
        }
    }

    /// #3385: two models write `orders`. Rocky picks the one of that name, but
    /// the search path may choose the other, so the reader counts for both. A
    /// `depends_on` entry does not change what the warehouse reads.
    #[test]
    fn blast_radius_includes_the_writer_a_name_tie_break_did_not_pick() {
        let target = |schema: &str, table: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"{schema}\"\ntable = \"{table}\"\n")
        };
        for declared in ["", "depends_on = [\"orders\"]\n"] {
            let reader = format!("{declared}{}", target("s", "reader"));
            let (_dir, compiled) = compile_models(&[
                ("orders", "SELECT 1 AS id", &target("staging", "orders")),
                ("reader", "SELECT id FROM orders", &reader),
                ("fct", "SELECT id FROM reader", &target("marts", "orders")),
            ]);
            let of_fct = blast_radius_of(&compiled, "fct").unwrap().0;
            assert_eq!(of_fct, ["reader"], "{declared}");
            let order = order(&compiled, "orders");
            assert_eq!(
                order.layers,
                vec![vec!["orders"], vec!["reader"], vec!["fct"]]
            );
            assert_eq!(
                order.skipped,
                vec![("reader".to_string(), "fct".to_string())]
            );
        }
    }

    /// #3385: a known default schema settles which writer a bare name reaches,
    /// so the other one counts no reader. Its edge can still close a cycle, and
    /// that does not fail the plan.
    #[test]
    fn a_known_default_schema_limits_the_count() {
        use rocky_compiler::operand_check::{OperandDialect, OperandTarget, TargetDialects};

        let target = |schema: &str, table: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"{schema}\"\ntable = \"{table}\"\n")
        };
        for orders_schema in ["main", "staging"] {
            let mut dialects = TargetDialects::uniform(OperandTarget::Targets {
                dialects: vec![OperandDialect::DuckDb],
                unruled: Vec::new(),
            });
            dialects.set_default_schema("main");
            let (_dir, compiled) = compile_models_on(
                &[
                    ("orders", "SELECT 1 AS id", &target(orders_schema, "orders")),
                    ("reader", "SELECT id FROM orders", &target("s", "reader")),
                    ("fct", "SELECT id FROM reader", &target("marts", "orders")),
                ],
                dialects,
            );
            let of = |model: &str| blast_radius_of(&compiled, model).unwrap().0;
            assert_eq!(of("orders"), ["reader"], "{orders_schema}");
            assert!(of("fct").is_empty(), "{orders_schema}");
            let order = order(&compiled, "orders");
            assert_eq!(
                order.layers,
                vec![vec!["orders"], vec!["reader"], vec!["fct"]],
                "{orders_schema}"
            );
        }
    }

    /// #3385: two guesses that contradict each other order neither model.
    #[test]
    fn mutual_guesses_order_neither_model() {
        let target = |schema: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"{schema}\"\ntable = \"orders\"\n")
        };
        let (_dir, compiled) = compile_models(&[
            ("a", "SELECT id FROM orders", &target("staging")),
            ("b", "SELECT id FROM orders", &target("marts")),
        ]);
        let order = order(&compiled, "a");
        assert_eq!(order.layers, vec![vec!["a", "b"]]);
        assert_eq!(
            order.skipped,
            vec![
                ("a".to_string(), "b".to_string()),
                ("b".to_string(), "a".to_string())
            ]
        );

        // A declared dependency sets the order: only the other guess is out.
        let after_b = format!("depends_on = [\"b\"]\n{}", target("staging"));
        let (_dir, compiled) = compile_models(&[
            ("a", "SELECT id FROM orders", &after_b),
            ("b", "SELECT id FROM orders", &target("marts")),
        ]);
        let order = self::order(&compiled, "a");
        assert_eq!(order.layers, vec![vec!["b"], vec!["a"]]);
        assert_eq!(order.skipped, vec![("b".to_string(), "a".to_string())]);
    }

    /// #3385: a read of the reader's own table name may reach another model
    /// that writes that name in another schema.
    #[test]
    fn blast_radius_includes_a_reader_whose_own_table_has_the_name() {
        let target = |schema: &str| {
            format!("\n[target]\ncatalog = \"c\"\nschema = \"{schema}\"\ntable = \"orders\"\n")
        };
        for sql in [
            "SELECT status FROM orders",
            "SELECT status FROM (SELECT status FROM orders) AS o",
        ] {
            let (_dir, compiled) = compile_models(&[
                ("orders", "SELECT 1 AS status", &target("staging")),
                ("mart_orders", sql, &target("marts")),
            ]);
            let reader = vec!["mart_orders".to_string()];
            assert_eq!(
                blast_radius_of(&compiled, "orders"),
                Some((reader.clone(), reader)),
                "{sql}"
            );
            assert_eq!(
                order(&compiled, "orders").layers,
                vec![vec!["orders"], vec!["mart_orders"]],
                "{sql}"
            );
        }
    }

    /// Ordering is dependency-first and drops out-of-closure upstreams.
    #[test]
    fn order_closure_is_dependency_first_within_the_set() {
        // Graph: a → b → c → d. Closure = {b, c, d} (a is a healthy upstream
        // outside the closure). b must come before c before d, and a imposes
        // no constraint because it is not in the set.
        let owned = deps(&[("b", &["a"]), ("c", &["b"]), ("d", &["c"])]);
        let dep_by_model: HashMap<&str, &[String]> = owned
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        let closure: BTreeSet<String> = ["b", "c", "d"].iter().map(ToString::to_string).collect();

        let layers = order_closure(&closure, &dep_by_model, &[]).unwrap().layers;
        let flat: Vec<String> = layers.iter().flatten().cloned().collect();
        assert_eq!(flat, vec!["b", "c", "d"]);
        // `a` is never scheduled — it is a healthy upstream, not part of the
        // rebuild set.
        assert!(!flat.iter().any(|m| m == "a"));
    }

    /// Two independent seeds land in the same first layer; their shared
    /// downstream lands strictly after both.
    #[test]
    fn order_closure_layers_independent_models_together() {
        let owned = deps(&[("x", &[]), ("y", &[]), ("z", &["x", "y"])]);
        let dep_by_model: HashMap<&str, &[String]> = owned
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        let closure: BTreeSet<String> = ["x", "y", "z"].iter().map(ToString::to_string).collect();

        let layers = order_closure(&closure, &dep_by_model, &[]).unwrap().layers;
        assert_eq!(layers.len(), 2, "two topological layers");
        assert!(layers[0].contains(&"x".to_string()));
        assert!(layers[0].contains(&"y".to_string()));
        assert_eq!(layers[1], vec!["z".to_string()]);
    }

    /// An empty history yields an "unavailable" estimate with per-model `None`
    /// costs — never a fabricated figure.
    #[test]
    fn estimate_cost_unavailable_without_history() {
        let models = vec!["m1".to_string(), "m2".to_string()];
        // No store, and a config path that does not exist ⇒ no warehouse.
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(&cfg_path, MINIMAL_CONFIG).unwrap();
        let cfg = rocky_core::config::load_rocky_config(&cfg_path).unwrap();
        let est = estimate_cost(&models, None, &cfg);
        assert!(est.is_estimate);
        assert_eq!(est.basis, "unavailable");
        assert!(est.total_cost_usd.is_none());
        assert_eq!(est.per_model.len(), 2);
        assert!(est.per_model.iter().all(|m| m.cost_usd.is_none()));
    }

    /// FIX: a backfill plan is unconditionally review-gated but its apply
    /// bails before `evaluate_apply_policy` runs — so plan creation itself
    /// must record the `require_review` ledger row that puts it in the
    /// decision-driven review queue.
    #[test]
    fn backfill_plan_records_review_escalation_and_enters_queue() {
        use rocky_core::config::PolicyEffect;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models_dir = root.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        for (name, sql) in [
            ("a", "SELECT id FROM source.raw.t"),
            ("b", "SELECT id FROM a"),
        ] {
            std::fs::write(models_dir.join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                models_dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
        let state_path = root.join("state.redb");
        // A loadable `rocky.toml` is now REQUIRED (#1680): the plan binds the
        // routing identity apply verifies, and a plan without one is refused at
        // apply. This fixture used to leave it absent, which composed a plan
        // that could never be applied.
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, MINIMAL_CONFIG).unwrap();

        block_on(run_backfill_in(
            root,
            &config_path,
            &state_path,
            &models_dir,
            &["a".to_string()],
            false,
            None,
            None,
            true,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        ))
        .unwrap();

        // The plan file landed under <root>/.rocky/plans.
        let plans_dir = root.join(".rocky").join("plans");
        let plan_id = std::fs::read_dir(&plans_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|e| {
                let name = e.file_name().into_string().ok()?;
                name.strip_suffix(".json").map(str::to_string)
            })
            .next()
            .expect("a backfill plan file must exist");

        // Plan creation recorded exactly one plan-level escalation row.
        let decisions = {
            let store = StateStore::open_read_only(&state_path).unwrap();
            store.list_policy_decisions().unwrap()
        };
        assert_eq!(decisions.len(), 1, "one plan-level row, not one per model");
        let d = &decisions[0];
        assert_eq!(d.plan_id, plan_id);
        assert_eq!(d.effect, PolicyEffect::RequireReview);
        assert_eq!(d.capability, PolicyCapability::Backfill);
        assert_eq!(d.principal, PolicyPrincipal::Agent);
        assert!(d.model.contains("2 model(s)"), "scope summary: {}", d.model);
        // #1766: the summary above is a LABEL. These are the graph keys, and
        // this assertion is the only thing that proves the production call site
        // passes the real closure — every other test for this behaviour calls
        // `record_plan_review_escalation` directly with a set it made up, so
        // replacing `ordered.clone()` with `Vec::new()` at the call site would
        // leave all of them green.
        assert_eq!(
            d.models,
            vec!["a".to_string(), "b".to_string()],
            "the recorded set is the resolved closure, seed first"
        );

        // And the decision-driven review queue now lists the backfill.
        let queue = crate::commands::review::compute_review_queue(
            root,
            &config_path,
            &state_path,
            &models_dir,
        )
        .unwrap();
        assert_eq!(queue.total, 1);
        assert_eq!(queue.pending[0].plan_id, plan_id);
        assert_eq!(queue.excluded_non_plan_rows, 0);
        assert_eq!(
            queue.pending[0].approve_command,
            format!("rocky review {plan_id} --approve")
        );
        // And it ranks on a MEASURED radius rather than "unknown", which is the
        // whole point of #1766. `a` reaches `b`; `b` reaches nothing; the union
        // is one model. Blank the recorded set at the call site and this reads
        // `None`.
        assert_eq!(
            queue.pending[0].blast_radius,
            Some(1),
            "the closure {{a, b}} reaches b and nothing further"
        );
    }

    /// The persisted `RunPlan` carries the closure, layers, partition window,
    /// and models_dir the apply path replays.
    #[test]
    fn build_run_plan_carries_scope() {
        let ordered = vec!["a".to_string(), "b".to_string()];
        let layers = vec![vec!["a".to_string()], vec!["b".to_string()]];
        let plan = build_run_plan(
            Path::new("models"),
            &ordered,
            &layers,
            Some("2026-01"),
            Some("2026-03"),
        );
        assert_eq!(plan.models, ordered);
        assert_eq!(plan.execution_layers, layers);
        assert_eq!(plan.partition_from.as_deref(), Some("2026-01"));
        assert_eq!(plan.partition_to.as_deref(), Some("2026-03"));
        assert_eq!(plan.models_dir.as_deref(), Some("models"));
        assert_eq!(plan.parallel, 1);
        assert!(!plan.run_all);
    }

    /// #1325: a composed backfill never carries a shape that
    /// `validate_run_plan_execution_shape` rejects — `dag && model` (#1173) or
    /// `dag && resume` (#1543 follow-up).
    ///
    /// The backfill apply arm does NOT call that validation, and is safe only
    /// because it never reads those fields. This pins the plan-time half of
    /// that argument: if backfill ever becomes DAG-aware, model-scoped, or
    /// resume-aware at compose time, this fails and points at the apply arm's
    /// doc comment, which says to add the shape check there.
    ///
    /// It does not — and cannot cheaply — pin the apply-time half, which stays
    /// a structural guarantee documented at `run_apply_backfill_plan`.
    #[test]
    fn build_run_plan_never_composes_the_shape_apply_does_not_validate() {
        let plan = build_run_plan(
            Path::new("models"),
            &["a".to_string()],
            &[vec!["a".to_string()]],
            None,
            None,
        );
        assert!(
            !(plan.dag && plan.model.is_some()),
            "a composed backfill carries the contradictory dag+model shape that the \
             backfill apply arm does not validate — add validate_run_plan_execution_shape \
             to run_apply_backfill_plan"
        );
        assert!(
            !(plan.dag && (plan.resume.is_some() || plan.resume_latest)),
            "a composed backfill carries the contradictory dag+resume shape that the \
             backfill apply arm does not validate — add validate_run_plan_execution_shape \
             to run_apply_backfill_plan"
        );
        assert!(
            !(plan.resume.is_some() && plan.resume_latest),
            "a composed backfill carries both resume selectors, the shape that the backfill \
             apply arm does not validate — add validate_run_plan_execution_shape to \
             run_apply_backfill_plan"
        );
    }

    // ------------------------------------------------------------------
    // #1680 — a backfill plan must carry a routing identity or not exist.
    // ------------------------------------------------------------------

    /// Loads under the credential-TOLERANT loader, refuses under the strict
    /// one this site keeps on purpose.
    const UNSET_CREDENTIAL_CONFIG_1680: &str = "[adapters.wh]\ntype = \"databricks\"\n\
         host = \"${ROCKY_T_1680_BACKFILL_UNSET}\"\n";

    /// Two models and a state store, ready for `run_backfill_in`.
    fn seed_backfill_project(root: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let models_dir = root.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        for (name, sql) in [
            ("a", "SELECT id FROM source.raw.t"),
            ("b", "SELECT id FROM a"),
        ] {
            std::fs::write(models_dir.join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                models_dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
        (models_dir, root.join("state.redb"))
    }

    fn compose(root: &Path, config_path: &Path) -> Result<()> {
        let (models_dir, state_path) = seed_backfill_project(root);
        block_on(run_backfill_in(
            root,
            config_path,
            &state_path,
            &models_dir,
            &["a".to_string()],
            false,
            None,
            None,
            true,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        ))
    }

    /// FAIL-BEFORE: with NO `rocky.toml` the routing identity cannot be
    /// produced, and `rocky apply` refuses such a plan unconditionally
    /// (`PlanKind::Backfill` forces the agent principal, so
    /// `require_fingerprint` is always true). Composing it writes an artifact
    /// nobody can use and an escalation nobody can clear. On unmodified
    /// production code this returns `Ok` and persists that plan.
    #[test]
    fn backfill_refuses_when_the_routing_identity_cannot_be_produced() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        assert!(!config_path.exists());

        let err = compose(root, &config_path)
            .expect_err("a backfill with no loadable config must refuse");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("failed to load config from") && rendered.contains("rocky.toml"),
            "the refusal must name the config file, got: {rendered}"
        );
        assert!(
            rendered.contains("routing identity"),
            "the refusal must say WHY a backfill needs the config: {rendered}"
        );
        assert!(
            !root.join(".rocky").join("plans").exists(),
            "a refused backfill must persist no plan"
        );
    }

    /// The credential-placeholder case, which is why this ONE site keeps the
    /// strict loader. `config_policy_identity` serializes the whole adapter
    /// struct, connection fields included, and `rocky apply` recomputes it
    /// from a strict load. A tolerant load holding a literal `${VAR}` would
    /// bind an identity apply can never match — a false refusal at apply
    /// instead of an honest one here.
    #[test]
    fn backfill_refuses_a_config_whose_credentials_do_not_resolve() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, UNSET_CREDENTIAL_CONFIG_1680).unwrap();

        assert!(
            rocky_core::config::load_optional_project_config(Some(&config_path))
                .expect("the tolerant loader accepts it")
                .is_some(),
            "the fixture must be one the TOLERANT loader accepts, or this proves nothing"
        );
        assert!(
            compose(root, &config_path).is_err(),
            "the identity the apply gate compares must come from a STRICT load"
        );
    }

    /// The healthy path, and the invariant behind the refusal: a composed
    /// backfill plan ALWAYS carries a `config_identity`.
    #[test]
    fn a_composed_backfill_always_binds_a_routing_identity() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, MINIMAL_CONFIG).unwrap();

        compose(root, &config_path).expect("a loadable config composes a backfill");

        let plans_dir = root.join(".rocky").join("plans");
        let plan_id = std::fs::read_dir(&plans_dir)
            .unwrap()
            .filter_map(std::result::Result::ok)
            .filter_map(|e| {
                let name = e.file_name().into_string().ok()?;
                name.strip_suffix(".json").map(str::to_string)
            })
            .next()
            .expect("a plan file");
        let plan = crate::plan_store::read_plan(root, &plan_id).unwrap();
        assert!(
            plan.embedded_capabilities().config_identity.is_some(),
            "every composed backfill binds the identity apply verifies"
        );
    }

    /// The broken-config case already refuses UPSTREAM, at the step-1 compile
    /// (`audit::compile_project`, converted by #1667). Pinned so a later
    /// refactor that moves the compile cannot silently reopen it.
    #[test]
    fn backfill_refuses_a_present_but_unloadable_config() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, BROKEN_CONFIG).unwrap();

        let err = compose(root, &config_path).expect_err("a broken config must refuse");
        assert!(
            format!("{err:#}").contains("failed to load config from"),
            "the refusal must name the config file, got: {err:#}"
        );
    }

    /// #2201: `--from-last-run` seeds from the newest PRODUCTION run, and the
    /// cost estimate prices from production builds. A newer shadow run's
    /// failures and timings are not production's.
    #[test]
    fn last_run_and_cost_history_read_production_runs_only() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let record = |id: &str, hour: u32, scope: serde_json::Value, status: &str| {
            let at = format!("2026-05-01T{hour:02}:00:00Z");
            let run: rocky_core::state::RunRecord = serde_json::from_value(serde_json::json!({
                "run_id": id,
                "started_at": at,
                "finished_at": at,
                "status": "PartialFailure",
                "models_executed": [{
                    "model_name": "m",
                    "started_at": at,
                    "finished_at": at,
                    "duration_ms": 1,
                    "rows_affected": null,
                    "status": status,
                    "sql_hash": id,
                }],
                "trigger": "Manual",
                "config_hash": "c",
                "run_scope": scope,
            }))
            .unwrap();
            store.record_run(&run).unwrap();
        };
        record("prod", 1, serde_json::json!("production"), "success");
        record(
            "shadow",
            2,
            serde_json::json!({"shadow": {"schema": null}}),
            "success",
        );

        assert_eq!(last_production_run(&store).unwrap().run_id, "prod");
        let latest = latest_success_executions(Some(&store), &["m".to_string()]);
        assert_eq!(latest["m"].1, "prod");

        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let run: rocky_core::state::RunRecord = serde_json::from_value(serde_json::json!({
            "run_id": "branch",
            "started_at": "2026-05-01T00:00:00Z",
            "finished_at": "2026-05-01T00:00:00Z",
            "status": "Failure",
            "models_executed": [],
            "trigger": "Manual",
            "config_hash": "c",
            "run_scope": {"branch": {"name": "b"}},
        }))
        .unwrap();
        store.record_run(&run).unwrap();
        let err = last_production_run(&store).unwrap_err();
        assert!(format!("{err:#}").contains("no production runs"), "{err:#}");
    }
}
