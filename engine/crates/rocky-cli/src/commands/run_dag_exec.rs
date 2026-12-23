//! `rocky run --dag` — execute every pipeline as a unified DAG.
//!
//! Builds the unified DAG from `rocky.toml` + the loaded models/seeds, then
//! invokes the [`DagExecutor`] with a dispatcher that delegates each node to
//! its existing per-pipeline-type entrypoint (replication / transformation /
//! quality / snapshot / load / seed).
//!
//! Results are emitted as a [`DagRunOutput`] in JSON mode so orchestrators
//! can correlate per-node status, timing, and errors.

#[cfg(feature = "duckdb")]
use rocky_core::env_string::ExposeOpt;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, Result};
use tracing::{info, warn};

use rocky_core::dag_executor::{
    DagExecutionResult, DagExecutor, INTERRUPTED_REASON, NodeDispatcher, NodeFuture, NodeStatus,
};
use rocky_core::unified_dag::{self, NodeId, NodeKind};
// Moved to `rocky-compiler` so `rocky serve` compiles the same set (#2011).
pub(super) use rocky_compiler::models_loader::load_transformation_models;

use super::run::{PartitionRunOptions, SkipRunOptions};
use crate::output::{DagRunNodeOutput, DagRunOutput, print_json};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Runs one pipeline sub-run: `(config_path, loaded, state_path,
/// pipeline_name, model_name, partition_opts, skip_opts, shadow_config) ->
/// Result<(), String>`.
///
/// Injected into [`CliDispatcher`] so the outer run options flow to a single,
/// observable seam. Production wraps [`super::run::run`] with the DAG sub-run's
/// fixed arguments ([`default_sub_runner`]); tests substitute a recorder that
/// captures the exact [`PartitionRunOptions`], [`SkipRunOptions`],
/// `ShadowConfig` and `Arc<LoadedConfig>` the dispatch passes — so replacing
/// any of them with defaults, reloading config per node, or widening the
/// partition options back out to include `--parallel`, is caught.
type SubRunner = Arc<
    dyn Fn(
            PathBuf,
            Arc<rocky_core::config::LoadedConfig>,
            PathBuf,
            String,
            Option<String>,
            PartitionRunOptions,
            SkipRunOptions,
            Option<rocky_core::shadow::ShadowConfig>,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// The cancel side of one `rocky run --dag` (#1606).
///
/// `run` is the run's token and settle deadline from
/// [`super::run_cancel::for_run`]. Every sub-run runs inside its scope, so a
/// signal reaches the sub-run in flight as well as the executor, and a
/// replication sub-run's unbounded hold reaches the DAG's listener.
/// `not_started` collects the nodes whose future saw the cancel before it
/// began work: a node dispatched
/// in a layer can still be waiting for a concurrency permit or for its state
/// turn when the signal lands.
#[derive(Clone, Default)]
struct DagCancel {
    run: super::run_cancel::Shared,
    not_started: Arc<std::sync::Mutex<HashSet<String>>>,
}

impl DagCancel {
    fn new(run: super::run_cancel::Shared) -> Self {
        Self {
            run,
            not_started: Arc::default(),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.run.token().is_cancelled()
    }

    /// Call right before a node starts work. `Err` when the run is cancelled:
    /// the node is recorded as not started and must do nothing.
    fn may_start(&self, id: &NodeId) -> std::result::Result<(), String> {
        if !self.is_cancelled() {
            return Ok(());
        }
        self.not_started
            .lock()
            .expect("dag cancel set poisoned")
            .insert(id.0.clone());
        Err(INTERRUPTED_REASON.to_string())
    }

    /// Wrap `fut` so it checks [`Self::may_start`] before it runs.
    fn gated(&self, id: &NodeId, fut: NodeFuture) -> NodeFuture {
        let cancel = self.clone();
        let id = id.clone();
        Box::pin(async move {
            cancel.may_start(&id)?;
            fut.await
        })
    }

    fn not_started(&self) -> HashSet<String> {
        self.not_started
            .lock()
            .expect("dag cancel set poisoned")
            .clone()
    }
}

/// Whether the signal left a node unfinished: one failed (the sub-run in
/// flight settles as failed), or one was skipped because of the signal. A
/// signal that lands after the last node finished leaves none, and the DAG
/// then reports its normal outcome (#1606).
fn signal_left_a_node_unfinished(result: &DagExecutionResult) -> bool {
    result.nodes.iter().any(|n| match n.status {
        NodeStatus::Failed => true,
        NodeStatus::Skipped => n.error.as_deref() == Some(INTERRUPTED_REASON),
        NodeStatus::Pending | NodeStatus::Running | NodeStatus::Completed => false,
    })
}

/// Report the nodes in `not_started` as interrupted, then recount (#1606).
///
/// The executor saw each of them return an error and counted it as failed.
/// None of them ran: each saw the cancel before it started. So each becomes
/// `Skipped` with [`INTERRUPTED_REASON`], the same record the executor writes
/// for a node it did not dispatch at all.
fn report_not_started_as_interrupted(
    result: &mut DagExecutionResult,
    not_started: &HashSet<String>,
) {
    for node in &mut result.nodes {
        if not_started.contains(&node.id) {
            node.status = NodeStatus::Skipped;
            node.error = Some(INTERRUPTED_REASON.to_string());
        }
    }
    let count = |status: NodeStatus| result.nodes.iter().filter(|n| n.status == status).count();
    let (completed, failed, skipped) = (
        count(NodeStatus::Completed),
        count(NodeStatus::Failed),
        count(NodeStatus::Skipped),
    );
    result.completed = completed;
    result.failed = failed;
    result.skipped = skipped;
}

/// Grants each pipeline-bound sub-run an exclusive turn on its state file
/// (#1312).
///
/// Every sub-run drives [`super::run::run`], which holds the state store's
/// exclusive writer flock for its **whole duration**, and the executor
/// dispatches a layer's nodes concurrently, bounded only when `--parallel`
/// asks for it (#1288) and unbounded otherwise. Without a turnstile
/// the first sub-run to open the store wins and every same-layer sibling
/// sharing the state file dies on `LockHeldByOther` — deterministically, for a
/// project as small as two independent `SELECT 1` models. The flock-side retry
/// (#1234/#1314) cannot absorb this: its budget is milliseconds, and the
/// winner legitimately holds the lock for as long as its models take.
///
/// So sub-runs sharing a state file take turns instead of racing. The map is
/// keyed by the state path because *that* is the invariant — one writer per
/// state file — not "one sub-run at a time": nodes writing genuinely distinct
/// state files still overlap, and a test pins that so this can never quietly
/// become a global serializer. Today [`CliDispatcher`] threads one canonical
/// path to every pipeline-bound node, so in practice the map holds one entry
/// and the DAG's pipeline-bound nodes execute one at a time — which is
/// strictly better than what it replaces: before this gate, "concurrency"
/// between such nodes meant one ran and the rest crashed.
///
/// Seed nodes bypass the turnstile: [`super::seed::run_seed`] never opens the
/// state store, so serializing seeds would forfeit real parallelism for no
/// soundness gain.
struct StateTurnstile {
    turns: std::sync::Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
}

impl StateTurnstile {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            turns: std::sync::Mutex::new(HashMap::new()),
        })
    }

    /// Wait for, and take, the exclusive turn for `path`. The turn is released
    /// when the returned guard drops — callers hold it across the whole
    /// sub-run, because that is exactly how long `run()` holds the flock.
    async fn turn(&self, path: &Path) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut turns = self.turns.lock().expect("state turnstile poisoned");
            Arc::clone(turns.entry(path.to_path_buf()).or_default())
        };
        gate.lock_owned().await
    }
}

/// The [`SubRunner`] tests use: drives one pipeline through [`super::run::run`]
/// with the DAG sub-run's fixed arguments (no `--defer`, an empty `--var` map,
/// config-derived TTL, no idempotency key). Only `run_with_dag_and_contracts`
/// threads the outer `--var` map; `run_with_dag`, which `rocky apply` uses,
/// passes none. Only `config`, `loaded`, `state`, `pipeline`,
/// `model_name`, `partition_opts`, and `skip_opts` vary per node — `loaded` is
/// always a clone of the ONE snapshot `run_with_dag` captured, never a per-node
/// reload, and transformation nodes supply their model name so each node
/// materializes only itself; other pipeline nodes pass `None`.
///
/// Because each transformation model runs as its own sub-run — with its own
/// [`super::skip_gate::SkipGate`] instance — `--skip-unchanged` cannot observe a
/// sibling model's this-run build/skip verdict across nodes. A model with a
/// Rocky-model upstream therefore always rebuilds under `--dag --skip-unchanged`:
/// the gate treats an upstream carrying no in-run verdict as changed (see
/// `SkipGate::upstream_unchanged`). That is fail-safe — never a stale skip — but
/// more conservative than a single monolithic run, where the per-layer barrier
/// makes every upstream verdict visible. Raw-source freshness skips still apply.
///
/// `actor` is the outer run's principal, recorded on every sub-run.
/// `external_dependencies` are the names [`dag_external_dependencies`] took
/// from the graph. Every sub-run compiles with them, so a model whose
/// `depends_on` names a seed or load pipeline is not refused as naming an
/// unknown model (#2138): the graph already ordered it after that node.
///
/// Tests call this; `run_with_dag_and_contracts` builds the same runner
/// through [`sub_runner_with_contracts`].
#[cfg(test)]
fn default_sub_runner(
    actor: rocky_core::config::PrincipalRef,
    external_dependencies: Arc<std::collections::BTreeSet<String>>,
) -> SubRunner {
    sub_runner_with_contracts(
        actor,
        external_dependencies,
        None,
        None,
        rocky_core::run_vars::RunVars::new(),
        None,
    )
}

/// The options every `--dag` sub-run carries. The graph judged `consumers/`
/// and logged each problem once, so a sub-run does not log them again.
fn sub_run_defer_options(
    external_dependencies: &std::collections::BTreeSet<String>,
    project: Option<rocky_compiler::compile::ProjectContext>,
) -> super::run::DeferOptions {
    super::run::DeferOptions {
        external_dependencies: external_dependencies.clone(),
        project,
        consumers_logged_by_caller: true,
        ..super::run::DeferOptions::default()
    }
}

/// [`default_sub_runner`] with `rocky run --dag --contracts <DIR>`: every
/// sub-run compiles against `contracts_dir` instead of the project
/// `contracts/` directory. A contract error on a model still keeps that node
/// from writing, and the executor skips its descendants.
fn sub_runner_with_contracts(
    actor: rocky_core::config::PrincipalRef,
    external_dependencies: Arc<std::collections::BTreeSet<String>>,
    contracts_dir: Option<PathBuf>,
    project: Option<rocky_compiler::compile::ProjectContext>,
    run_vars: rocky_core::run_vars::RunVars,
    // The direct-run policy gate (#2610), already evaluated over the graph's
    // models, seeds and model-less writes; a replication sub-run still gates
    // its discovered targets with it.
    direct_gate: Option<super::run_policy_gate::DirectRunGate>,
) -> SubRunner {
    Arc::new(
        move |config_path: PathBuf,
              loaded: Arc<rocky_core::config::LoadedConfig>,
              state_path: PathBuf,
              pipeline_name: String,
              model_name: Option<String>,
              partition_opts,
              skip_opts,
              shadow_config: Option<rocky_core::shadow::ShadowConfig>| {
            let actor = actor.clone();
            let contracts_dir = contracts_dir.clone();
            let run_vars = run_vars.clone();
            let defer_opts = sub_run_defer_options(&external_dependencies, project.clone());
            let direct_gate = direct_gate.clone();
            Box::pin(async move {
                super::run::run_with_direct_gate(
                    &config_path,
                    loaded,
                    None,
                    Some(&pipeline_name),
                    &state_path,
                    None,
                    false, // json — sub-runs print to stdout if not silenced
                    None,
                    false,
                    None,
                    false,
                    shadow_config.as_ref(),
                    &partition_opts,
                    model_name.as_deref(),
                    // DAG sub-runs inherit config-derived TTL.
                    None,
                    // DAG sub-runs do not accept `--idempotency-key`.
                    None,
                    // DAG sub-runs inherit no `--env`.
                    None,
                    // No `--defer` under `--dag`; this carries only the
                    // graph's seed and load names (#2138).
                    &defer_opts,
                    // The build-escape-hatch overlay (`--force-rebuild` /
                    // `--no-reuse`) threaded from the outer `rocky run --dag`.
                    &skip_opts,
                    // The outer `--var` map, the same one the graph builder
                    // substituted (#2379).
                    &run_vars,
                    // No run_id override — DAG sub-runs mint their own ids.
                    None,
                    // DAG sub-runs are not governed two-step applies — no gate.
                    None,
                    // `--assume-fresh-state` is not surfaced on the DAG path.
                    false,
                    None, // #1460: DAG sub-run, no persisted plan
                    // A DAG node is never the selected-model guard: it only
                    // swaps the contracts directory.
                    contracts_dir
                        .as_deref()
                        .map(super::run::RunContracts::Directory),
                    &actor,
                    // No adapter registry override.
                    None,
                    direct_gate.as_ref(),
                )
                .await
                .map(|_| ())
                .map_err(|e| format!("{e:#}"))
            })
        },
    )
}

/// Execute `rocky run --dag`: run every pipeline in dependency order.
///
/// `state_path` is the canonical state location already resolved by the
/// caller (`main.rs` via `resolve_state_path_ns`, honoring `--state-path` /
/// `--state-namespace` / the `<models>/.rocky-state.redb` default). Each
/// per-pipeline sub-run is driven through `run()` against this same path, so
/// the unified-DAG path shares the project's canonical state with every other
/// `rocky run` invocation — it must never invent its own `.rocky_state` file.
// Eight parameters, one over clippy's threshold. Grouping them into a struct
// would be a wider change than #1288 warrants and would obscure the one
// property that matters here: `node_concurrency` is passed SEPARATELY from
// `partition_opts`, so a caller cannot accidentally hand over the
// default-folded value. `super::run::run` carries the same allow for the same
// reason.
#[allow(clippy::too_many_arguments)]
pub async fn run_with_dag(
    config_path: &Path,
    // The caller's ONE fingerprinted config snapshot (#1120). Taken as a
    // parameter rather than loaded here so a governed `rocky apply` of a
    // `--dag` plan executes the *same instance* its apply gate read and
    // fingerprinted: this function performs NO config load of its own, and a
    // `rocky.toml` swap between the gate and DAG execution can no longer make
    // the DAG run a different config than the one that was approved (#1289).
    //
    // Non-optional on purpose. An `Option` would leave a fallback load in
    // place, so a future caller could silently reopen the window; requiring
    // the snapshot enforces "no config read" at compile time, the same shape
    // `run_seed` / `run_load` adopted for #1120.
    loaded: std::sync::Arc<rocky_core::config::LoadedConfig>,
    state_path: &Path,
    json: bool,
    // The caller's time-interval partition options. Every sub-run must receive
    // the same *selection*; otherwise an explicit historical partition silently
    // degrades to `Latest` (#1283). The `parallel` field is deliberately not
    // honored *per sub-run* — see [`sub_run_partition_opts`]; it is honored
    // once, here, as a bound on node fan-out (`node_concurrency` below).
    partition_opts: &PartitionRunOptions,
    // Build-escape-hatch overlay (`--force-rebuild` / `--no-reuse`). Threaded
    // into every sub-run so `rocky run --dag --force-rebuild` actually forces a
    // build (and `--no-reuse` disables content-addressed reuse + column-skip)
    // instead of being silently dropped at the DAG boundary.
    skip_opts: &super::run::SkipRunOptions,
    // `--shadow` / `--branch`, threaded into every sub-run. Dropping it at the
    // DAG boundary is what let `rocky run --dag --shadow` write production
    // targets (#1272). Each sub-run is an ordinary `run()`, so it gets whatever
    // isolation that pipeline kind supports — and the kinds that support none
    // now refuse rather than write production.
    shadow_config: Option<&rocky_core::shadow::ShadowConfig>,
    // `--parallel` as the caller spelled it: `None` when the flag was not
    // passed. It bounds how many NODES execute at once.
    //
    // Deliberately NOT `partition_opts.parallel`, which has the non-`--dag`
    // default of 4 folded in and so cannot say whether a bound was requested.
    // Adopting that default here would cap a wide DAG that runs unbounded
    // today — a silent slowdown for a correctness fix, which is why #1288 was
    // split out of #1290 rather than ridden along with it. Unset therefore
    // keeps the historical unbounded fan-out.
    node_concurrency: Option<u32>,
    // Who is running (RV4-P1), handed to every sub-run.
    actor: &rocky_core::config::PrincipalRef,
) -> Result<()> {
    run_with_dag_and_contracts(
        config_path,
        loaded,
        state_path,
        json,
        partition_opts,
        skip_opts,
        shadow_config,
        node_concurrency,
        actor,
        None,
        &rocky_core::run_vars::RunVars::new(),
        // A governed `rocky apply` of a `--dag` plan and the tests: no
        // direct-run gate (the apply gates its plan).
        None,
    )
    .await
}

/// [`run_with_dag`] with `rocky run --dag --contracts <DIR>`. `None` reads
/// the project `contracts/` directory, as [`run_with_dag`] does.
#[allow(clippy::too_many_arguments)]
pub async fn run_with_dag_and_contracts(
    config_path: &Path,
    loaded: std::sync::Arc<rocky_core::config::LoadedConfig>,
    state_path: &Path,
    json: bool,
    partition_opts: &PartitionRunOptions,
    skip_opts: &super::run::SkipRunOptions,
    shadow_config: Option<&rocky_core::shadow::ShadowConfig>,
    node_concurrency: Option<u32>,
    actor: &rocky_core::config::PrincipalRef,
    contracts_dir: Option<&Path>,
    // `--var name=value`. The graph builder and every sub-run read the same
    // map, so the edges and the SQL that runs cannot differ (#2379).
    run_vars: &rocky_core::run_vars::RunVars,
    // The direct-run policy gate (#2610): `Some` for a CLI `rocky run --dag`.
    // The whole graph is gated once before any node runs.
    direct_gate: Option<&super::run_policy_gate::DirectRunGate>,
) -> Result<()> {
    // Seed nodes do not pass through run(), so reject broken Pipes before
    // the DAG can execute any node.
    crate::pipes::PipesEmitter::validate_requested()?;
    // Under `-o json` the orchestrator contract is that stdout is exactly one
    // JSON document (the `DagRunOutput` below). Sub-runs are dispatched with
    // `json = false` so they don't each emit their own JSON payload, which
    // means they take their human-summary branch — route those lines to stderr
    // so they can't precede the JSON on stdout. See `crate::status_line!`.
    if json {
        crate::output::reserve_stdout_for_json();
    }

    // The run's one cancellation token (#1606), taken before the graph is
    // planned so a signal during planning is not lost. It owns the signal
    // listener (or adopts an enclosing scope's token). The executor checks it
    // before each node, and every sub-run adopts it, so a signal stops new
    // work and lets the sub-run in flight settle within the grace.
    let run_cancel = super::run_cancel::for_run();
    let cancel = DagCancel::new(run_cancel.shared());

    // ONE fingerprinted config snapshot for the WHOLE DAG (#1120): the DAG
    // build below and every per-node sub-run execute this same instance
    // (`Arc::clone` per node in the dispatcher), so a `rocky.toml` swap
    // mid-DAG cannot make later nodes execute a different config than the
    // one the DAG was built from.
    //
    // It now arrives from the caller (#1289) rather than being loaded here.
    // Loading it here made this the ONE apply path that re-read `rocky.toml`
    // after its gate had already read and fingerprinted it, so a swap in that
    // window executed a config the gate never approved while still reporting
    // success against the reviewed plan id.
    let cfg = &loaded.config;

    // The unified DAG plus every ordering edge inferable from what each model
    // reads — everything decided before a node is dispatched. A governed
    // `rocky apply` of a `--dag` plan comes through this same call, so it sees
    // the same edges. A label two producers share that a reader cannot pin to
    // one of them by its target refuses the DAG here, before any node runs.
    let PlannedDag {
        runtime,
        seeds_dir,
        seed_pipeline,
        ephemeral_nodes,
    } = plan_runtime_dag(config_path, cfg, run_vars)?;
    let dag = runtime.dag;
    let physical_edge_warnings = runtime.warnings;
    for w in &physical_edge_warnings {
        tracing::warn!("{w}");
    }
    // Same refusal the plain path applies, through the same function — "strict"
    // must not mean two different things depending on how the run started
    // (#1355). Placed before the executor is built, so a refused run dispatches
    // no nodes.
    super::run::refuse_on_scheduling_warnings(cfg.run.strict_scheduling, &physical_edge_warnings)?;

    // `--dag` cannot isolate a run, so it refuses to pretend it can.
    //
    // #1272 was filed because `--dag --shadow` silently wrote production. The
    // obvious repair — thread `shadow_config` into every sub-run — is necessary
    // but NOT sufficient, and shipping it alone would have replaced a visible
    // wrong with an invisible one. Three independent reasons, each verified:
    //
    // 1. **Cross-model reads are not routed.** The DAG dispatches each
    //    transformation model as its own ONE-model sub-run, so
    //    `apply_shadow_rewrite` runs with `model_name_filter = Some(this
    //    model)`. Its rename set is every OTHER routed model, and with a single
    //    routed model that set is empty — nothing is rewritten. For `a -> b`,
    //    `b_shadow` is therefore built by reading PRODUCTION `a`. Measured: with
    //    `a` changed to emit 2, a shadow run yields `a_shadow = 2` and
    //    `b_shadow = 1`, and exits 0. That is a false green — the operator then
    //    compares shadow against production and sees agreement that the run
    //    never established.
    // 2. **Seeds are not routed.** A seed node dispatches to `seed::run_seed`,
    //    which takes no shadow config and DROPs, recreates and repopulates its
    //    CONFIGURED target.
    // 3. **Snapshot and load are unrouted** and already refuse inside `run()`.
    //
    // A fourth reason stood here until the source/target split was finished:
    // replication suffix mode read `<source_schema>.<table><suffix>`, i.e. its
    // own shadow target. #1280 split `TableTask` into `source_table_name` /
    // `target_table_name` and #1383 applied the split, but the replication
    // `ModelIr`'s `SourceRef` kept the target name until it was fixed, so the
    // claim outlived the field it described. The three reasons above are
    // independent of it and the refusal is unchanged.
    //
    // Refusing whole rather than carving out the narrow survivors (a
    // single-model DAG; replication under `schema_override`) is deliberate:
    // every carve-out is another surface for exactly this class of defect, and
    // this path has now produced four of them. Lift the refusal when the DAG
    // executes its transformation models as one shadow-aware unit — at which
    // point the per-node `shadow_config` threading below is what carries it.
    // Tracked as #1279.
    if shadow_config.is_some() {
        anyhow::bail!(
            "--shadow / --branch is not supported by `rocky run --dag`: the DAG runs each model \
             as its own sub-run, so a model's reads of an upstream built by this same run are \
             NOT redirected to that upstream's shadow target — the downstream shadow table would \
             be built from production data and the run would still report success. Seed, \
             snapshot and load nodes are not routed at all. Run the shadow pipeline without \
             `--dag` (a single `rocky run --shadow` routes every selected model and rewrites \
             the reads between them), or run the DAG without the flag"
        );
    }

    // The direct-run policy gate (#2610), over every node that writes before
    // discovery: transformation models, seeds (which never pass through
    // `run()`) and model-less pipelines. One evaluation for the whole graph,
    // before any node runs, so a deny writes nothing.
    if let Some(gate) = direct_gate {
        let dag_id = format!("dag-{}", chrono::Utc::now().format("%Y%m%d-%H%M%S-%3f"));
        super::run_policy_gate::gate_dag(
            gate,
            cfg,
            config_path,
            state_path,
            &dag_id,
            dag.nodes
                .iter()
                .map(|n| (n.kind, n.label.as_str(), n.pipeline.as_deref())),
        )
        .await?;
    }

    info!(
        nodes = dag.node_count(),
        edges = dag.edge_count(),
        "executing unified DAG"
    );

    // Map each node to its owning pipeline (when it has one). The dispatcher
    // needs the pipeline name to drive `run()`; a per-model node's *label* is
    // the model name, not the pipeline, so it can't be used as the pipeline.
    let node_pipelines: HashMap<NodeId, String> = dag
        .nodes
        .iter()
        .filter_map(|n| n.pipeline.as_ref().map(|p| (n.id.clone(), p.clone())))
        .collect();
    let (seed_pipeline, seed_pipeline_refusal) = match seed_pipeline {
        Ok(name) => (Some(name), None),
        Err(reason) => (None, Some(reason)),
    };

    // `consumers/` is judged once for the whole graph: every sub-run shares
    // this context, and the problems are reported on the graph's output, not
    // counted against any node.
    let project = rocky_compiler::consumers::project_context(config_path, &loaded.config);
    let consumer_diagnostics = rocky_compiler::consumers::diagnose_project(&project);
    for diagnostic in &consumer_diagnostics {
        warn!(
            consumer = diagnostic.model.as_str(),
            code = &*diagnostic.code,
            message = &*diagnostic.message,
            "consumer record problem - reported, the run is not stopped"
        );
    }

    let dispatcher = CliDispatcher {
        config_path: config_path.to_path_buf(),
        loaded: std::sync::Arc::clone(&loaded),
        state_path: state_path.to_path_buf(),
        seeds_dir,
        node_pipelines,
        ephemeral_nodes,
        seed_pipeline,
        seed_pipeline_refusal,
        partition_opts: partition_opts.clone(),
        skip_opts: *skip_opts,
        shadow_config: shadow_config.cloned(),
        sub_runner: sub_runner_with_contracts(
            actor.clone(),
            Arc::new(dag_external_dependencies(&dag)),
            contracts_dir.map(Path::to_path_buf),
            Some(project.clone()),
            run_vars.clone(),
            direct_gate.map(super::run_policy_gate::DirectRunGate::pregated),
        ),
        state_turns: StateTurnstile::new(),
        cancel: cancel.clone(),
    };
    let executor = dag_executor_with_bound(dispatcher, node_concurrency);
    let mut result = executor
        .execute_until(&dag, &|| cancel.is_cancelled())
        .await
        .context("DAG execution failed")?;
    let interrupted = cancel.is_cancelled() && signal_left_a_node_unfinished(&result);
    if interrupted {
        report_not_started_as_interrupted(&mut result, &cancel.not_started());
    }

    if json {
        let output = DagRunOutput {
            version: VERSION.into(),
            command: "run --dag".into(),
            consumer_diagnostics: consumer_diagnostics.clone(),
            warnings: physical_edge_warnings.clone(),
            total_nodes: result.total_nodes,
            total_layers: result.total_layers,
            completed: result.completed,
            failed: result.failed,
            skipped: result.skipped,
            duration_ms: result.duration_ms,
            nodes: result
                .nodes
                .iter()
                .map(|n| DagRunNodeOutput {
                    id: n.id.clone(),
                    kind: n.kind.clone(),
                    label: n.label.clone(),
                    layer: n.layer,
                    status: status_str(&n.status).to_string(),
                    duration_ms: n.duration_ms,
                    error: n.error.clone(),
                })
                .collect(),
        };
        print_json(&output)?;
    } else {
        println!(
            "DAG run: {} nodes across {} layers ({} completed, {} failed, {} skipped) in {}ms",
            result.total_nodes,
            result.total_layers,
            result.completed,
            result.failed,
            result.skipped,
            result.duration_ms
        );
    }

    // A cancelled DAG (#1606) exits 130 whatever else happened, as a
    // cancelled `rocky run` does: checked before the failure count, so a node
    // that failed during the settle still reads as interrupted. Each sub-run
    // that started has already settled itself: its record is written and its
    // claim released.
    if interrupted {
        let not_started = result
            .nodes
            .iter()
            .filter(|n| n.error.as_deref() == Some(INTERRUPTED_REASON))
            .count();
        crate::status_line!(
            "[rocky] DAG run interrupted: {not_started} of {} node(s) not started",
            result.total_nodes
        );
        // A DAG run writes no run record of its own.
        return Err(anyhow::Error::new(super::run::Interrupted {
            custody: super::run::RecordCustody::Lost,
        }));
    }
    if result.had_failures() {
        anyhow::bail!("DAG execution had {} failed node(s)", result.failed);
    }
    Ok(())
}

/// The names a model's `depends_on` may give that the graph resolved to a
/// node other than a model: every seed, and every pipeline with a load node
/// (a load pipeline, or a replication pipeline's load). A per-model sub-run
/// compiles models only, so it is told these names are satisfied outside it
/// (#2138). A name that a model also carries never reaches a sub-run: the
/// graph refuses a `depends_on` on it as ambiguous.
fn dag_external_dependencies(
    dag: &rocky_core::unified_dag::UnifiedDag,
) -> std::collections::BTreeSet<String> {
    dag_external_names(
        dag.nodes
            .iter()
            .map(|n| (n.kind, n.label.as_str(), n.pipeline.as_deref())),
    )
}

/// [`dag_external_dependencies`] over `(kind, label, pipeline)` node tuples,
/// for the policy gates, so they compile with the names the sub-runs use.
pub(super) fn dag_external_names<'a>(
    nodes: impl IntoIterator<Item = (NodeKind, &'a str, Option<&'a str>)>,
) -> std::collections::BTreeSet<String> {
    nodes
        .into_iter()
        .filter_map(|(kind, label, pipeline)| match kind {
            NodeKind::Seed => Some(label.to_string()),
            NodeKind::Load => pipeline.map(str::to_string),
            NodeKind::Source
            | NodeKind::Replication
            | NodeKind::Transformation
            | NodeKind::Quality
            | NodeKind::Snapshot
            | NodeKind::Test => None,
        })
        .collect()
}

/// What [`run_with_dag`] schedules from: the graph with every inferred edge,
/// and where its seeds come from.
#[derive(Debug)]
struct PlannedDag {
    runtime: unified_dag::RuntimeDag,
    seeds_dir: PathBuf,
    /// The pipeline the `Seed` nodes load against, or why none could be chosen
    /// ([`sole_adapter_pipeline`]). Resolved once, here, because the graph
    /// needs the catalog it implies for a seed's target, and the dispatcher
    /// must load the seeds against the very pipeline the graph assumed.
    seed_pipeline: std::result::Result<String, SeedPipelineRefusal>,
    /// Transformation nodes of `ephemeral` models. They build nothing — every
    /// consumer's SQL already inlines them — so the dispatcher skips them.
    ephemeral_nodes: HashSet<NodeId>,
}

/// Refuse a `--dag` run when a transformation pipeline's models directory
/// does not exist and the pipeline does not set `allow_empty_models = true`.
/// The same rule, and the same error, as a single-pipeline `rocky run`. A
/// `--dag` run executes every pipeline, so every missing one is checked; the
/// first in config order is named. Called while planning, before any node
/// runs or any state is written.
fn refuse_missing_models_dirs(
    cfg: &rocky_core::config::RockyConfig,
    missing_roots: &[(String, std::path::PathBuf)],
) -> Result<()> {
    use rocky_core::config::PipelineConfig;
    for (pipeline, dir) in missing_roots {
        let allowed = matches!(
            cfg.pipelines.get(pipeline),
            Some(PipelineConfig::Transformation(t)) if t.allow_empty_models
        );
        if !allowed {
            return Err(super::run_local::missing_models_dir_error(dir, pipeline));
        }
    }
    Ok(())
}

/// Kind, label and owning pipeline of every node the graph holds, for the
/// apply's policy gate.
pub(super) fn dag_gate_nodes(
    config_path: &Path,
    cfg: &rocky_core::config::RockyConfig,
    run_vars: &rocky_core::run_vars::RunVars,
) -> Result<Vec<(unified_dag::NodeKind, String, Option<String>)>> {
    Ok(plan_runtime_dag(config_path, cfg, run_vars)?
        .runtime
        .dag
        .nodes
        .into_iter()
        .map(|n| (n.kind, n.label, n.pipeline))
        .collect())
}

/// Load the project's models and seeds and build the graph `--dag` executes.
///
/// Everything [`run_with_dag`] does before it dispatches a node, split out so
/// a test can drive the production path — model loading, seed discovery, the
/// catalog each adapter establishes, and [`unified_dag::build_runtime_dag`] —
/// without executing anything.
fn plan_runtime_dag(
    config_path: &Path,
    cfg: &rocky_core::config::RockyConfig,
    run_vars: &rocky_core::run_vars::RunVars,
) -> Result<PlannedDag> {
    // Load models from the model set each transformation pipeline actually
    // declares — NOT a hardcoded `<config_dir>/models`. Hardcoding it was wrong
    // in both directions: a pipeline with `models = "transforms/**"` loaded
    // nothing, built zero transformation nodes, and reported success; and a
    // project with no transformation pipeline at all was still forced to
    // validate a `models/` directory that only transformation pipelines
    // consume (`add_transformation_nodes`), so an unrelated broken model there
    // failed a replication-only run that `rocky run` executes happily.
    let loaded_models = load_transformation_models(config_path, cfg)?;
    refuse_missing_models_dirs(cfg, &loaded_models.missing_roots)?;
    let mut models_by_pipeline = loaded_models.by_pipeline;
    // Each node's sub-run compiles its model with `@var()` replaced by the
    // `--var` value, or its inline default when none was supplied. The graph
    // reads the same SQL with the same map, so a model whose `@var()` would
    // not parse still derives its edges, and a cycle through it is refused
    // before any node runs.
    for model in models_by_pipeline.values_mut().flatten() {
        model.sql = rocky_core::run_vars::substitute_run_vars(&model.sql, run_vars).sql;
    }
    let ephemeral_nodes: HashSet<NodeId> = models_by_pipeline
        .values()
        .flatten()
        .filter(|m| {
            matches!(
                m.config.strategy,
                rocky_core::models::StrategyConfig::Ephemeral
            )
        })
        .map(|m| NodeId::new("transformation", &m.config.name))
        .collect();

    // Seed-discovery errors are NOT recoverable into "no seeds": seed nodes and
    // the seed→model edges that order a model after the seed it reads are built
    // only from this list. Swallowing a malformed seed sidecar drops the seed
    // node, leaves the model unordered, and lets it run against whatever the
    // previous run left in the table — a green DAG over stale data.
    let seeds_dir = config_path.parent().unwrap_or(Path::new(".")).join("seeds");
    let seeds = if seeds_dir.is_dir() {
        rocky_core::seeds::discover_seeds(&seeds_dir)
            .map_err(|e| anyhow::anyhow!("{e}"))
            .with_context(|| format!("failed to discover seeds in {}", seeds_dir.display()))?
    } else {
        Vec::new()
    };

    // The pipeline the seed nodes will load against, and so the catalog a seed
    // with no sidecar catalog lands in — the seed loader's own default for it.
    // When no single pipeline can be chosen the seed nodes fail at dispatch,
    // and the seeds' catalog is unknown to the graph.
    let seed_pipeline = sole_adapter_pipeline(cfg, &seeds);
    let seed_default_catalog = seed_pipeline
        .as_ref()
        .ok()
        .and_then(|name| cfg.pipelines.get(name))
        .map(super::seed::default_seed_catalog);

    // Built in ONE place and in one order (see `build_runtime_dag`): declared
    // and compiler edges, then physical-read edges (exact, catalog fallback,
    // bare guess), then by-name label edges to seeds and loads — a model that
    // reads a seed or load is ordered after it without an explicit
    // `depends_on`, and a guess never displaces an exact edge.
    // Model-to-model edges come from the compiler's binding of each read, the
    // one a plain `rocky run` and `rocky test` act on, not from a second
    // matcher over node labels (#1629).
    let all_models: Vec<rocky_core::models::Model> =
        models_by_pipeline.values().flatten().cloned().collect();
    let target_dialects = super::compile::target_dialects(Some(cfg), config_path);
    let model_edges = rocky_compiler::resolve::derived_model_edges(&all_models, &target_dialects);
    let runtime = unified_dag::build_runtime_dag_with_model_edges(
        cfg,
        &models_by_pipeline,
        &seeds,
        seed_default_catalog.as_deref(),
        &default_catalog_of,
        &model_edges,
        &|model| target_dialects.parse_dialect(model),
    )
    .context("failed to build unified DAG")?;
    Ok(PlannedDag {
        runtime,
        seeds_dir,
        seed_pipeline,
        ephemeral_nodes,
    })
}

/// The catalog a warehouse resolves a catalogless `[target]` in, from the
/// adapter's config alone — or `None` when it cannot be said without
/// connecting, which is every adapter but DuckDB (#1629).
///
/// For DuckDB it is the name DuckDB gives the primary database: the file's
/// base name, or `memory`. That is the derivation `DuckDbWarehouseAdapter`
/// applies to the path it opens (`WarehouseAdapter::default_catalog`), which
/// is what a plain `rocky run` asks — so `rocky run` and `rocky run --dag`
/// bind the same reads. A test pins the two together.
#[cfg(feature = "duckdb")]
pub(crate) fn default_catalog_of(adapter: &rocky_core::config::AdapterConfig) -> Option<String> {
    (adapter.adapter_type == "duckdb").then(|| {
        rocky_duckdb::dialect::catalog_name_for_path(
            adapter.path.expose_opt().unwrap_or(":memory:"),
        )
    })
}

/// Without the `duckdb` feature there is no adapter whose catalog can be
/// established from its config, so no catalogless target is ever bound.
#[cfg(not(feature = "duckdb"))]
pub(crate) fn default_catalog_of(_adapter: &rocky_core::config::AdapterConfig) -> Option<String> {
    None
}

/// Why [`sole_adapter_pipeline`] could not resolve a single pipeline for a
/// seed, when it could not — distinguished so the `Seed` dispatch arm can
/// name the actual disagreement instead of one generic sentence for two
/// different problems.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeedPipelineRefusal {
    /// The project's pipelines don't all target the same warehouse adapter.
    AdapterMismatch,
    /// Every pipeline shares one adapter, but at least one discovered seed
    /// has no explicit sidecar `[target].catalog`, and the project's
    /// replication pipelines don't all resolve the same default catalog for
    /// it (see [`crate::commands::seed::default_seed_catalog`]).
    CatalogMismatch,
}

/// The pipeline to load a `Seed` node against, for `run_seed`'s adapter (and,
/// for a seed with no explicit `[target]`, default catalog) selection
/// (#2018).
///
/// A seed has no pipeline of its own: `seeds_dir` is one project-global
/// directory, not one per pipeline — `unified_dag::build_unified_dag` adds
/// seed nodes as explicitly "pipeline-independent". Standalone `rocky seed`
/// without `--pipeline` already refuses unless the project has exactly one
/// pipeline, because it has no other way to pick a target adapter. `--dag`
/// has no operator to ask.
///
/// Resolves to a pipeline only when BOTH hold:
///
/// 1. Every pipeline in the project shares ONE warehouse adapter name — in
///    that case it does not matter which pipeline `run_seed` receives for
///    adapter selection, because there is only one adapter it could choose.
/// 2. Every DISCOVERED seed either declares its own sidecar
///    `[target].catalog` explicitly, or the project's replication pipelines
///    (if any) all resolve the SAME default catalog via
///    [`crate::commands::seed::default_seed_catalog`] — `run_seed`'s
///    `default_catalog` for a seed with no explicit catalog is NOT a
///    function of the adapter alone; it reads the CHOSEN pipeline's
///    replication `catalog_template` (or `"main"`), so two replication
///    pipelines on one adapter with different fixed templates would let
///    whichever one this function prefers silently pick the catalog for
///    every such seed.
///
/// Prefers a replication pipeline when one exists (matching `run_seed`'s own
/// `default_catalog`, which only resolves a template for a replication
/// pipeline), else the first pipeline BY NAME — `cfg.pipelines` is an
/// `IndexMap` populated by `toml`'s deserializer in sorted key order, not
/// TOML declaration order.
///
/// Three more capable designs were tried and rejected, each by an
/// independent red-team pass that found a route to a silently wrong
/// warehouse or catalog:
///
/// 1. Picking the project's sole *replication* pipeline unconditionally: on
///    a project with a replication pipeline on one adapter and the seed's
///    real reader on a DIFFERENT one, the seed refreshes the unread adapter
///    and leaves a stale same-named table on the reader's adapter
///    untouched — the DAG reports success over silently wrong data.
/// 2. Resolving from the seed's downstream consumers, verified against the
///    consumer's own SQL: still routed off a bare/qualified table-name
///    match derived from `unified_dag`'s inference machinery, which cannot
///    prove the matched name is physically the SAME adapter connection —
///    two different DuckDB files can share a catalog *name* (as this file's
///    own test fixtures do), so a same-named table on the WRONG adapter
///    could still pass.
/// 3. Resolving purely on adapter agreement (condition 1 alone, no condition
///    2): sound for the seed's WAREHOUSE, but not for its default CATALOG —
///    see condition 2 above.
///
/// A project whose pipelines use different adapters, or whose replication
/// pipelines disagree on a seed's default catalog, has no single correct
/// answer without knowing exactly which physical warehouse (and catalog)
/// the seed's real reader expects — a question this rule deliberately does
/// not try to answer from the DAG — so it stays refused, exactly as
/// `rocky seed` (no `--pipeline`) already refuses an ambiguous project.
fn sole_adapter_pipeline(
    cfg: &rocky_core::config::RockyConfig,
    seeds: &[rocky_core::seeds::SeedFile],
) -> Result<String, SeedPipelineRefusal> {
    let mut adapters = cfg
        .pipelines
        .values()
        .map(rocky_core::config::PipelineConfig::target_adapter);
    let first_adapter = adapters
        .next()
        .ok_or(SeedPipelineRefusal::AdapterMismatch)?;
    if !adapters.all(|adapter| adapter == first_adapter) {
        return Err(SeedPipelineRefusal::AdapterMismatch);
    }

    let any_seed_missing_catalog = seeds.iter().any(|seed| {
        seed.config
            .target
            .as_ref()
            .and_then(|t| t.catalog.as_deref())
            .is_none()
    });
    if any_seed_missing_catalog {
        let mut replication_catalogs = cfg
            .pipelines
            .values()
            .filter(|pipeline| {
                matches!(pipeline, rocky_core::config::PipelineConfig::Replication(_))
            })
            .map(super::seed::default_seed_catalog);
        if let Some(first_catalog) = replication_catalogs.next()
            && !replication_catalogs.all(|catalog| catalog == first_catalog)
        {
            return Err(SeedPipelineRefusal::CatalogMismatch);
        }
    }

    cfg.pipelines
        .iter()
        .find(|(_, pipeline)| {
            matches!(pipeline, rocky_core::config::PipelineConfig::Replication(_))
        })
        .or_else(|| cfg.pipelines.iter().next())
        .map(|(name, _)| name.clone())
        .ok_or(SeedPipelineRefusal::AdapterMismatch)
}

fn status_str(s: &NodeStatus) -> &'static str {
    match s {
        NodeStatus::Pending => "pending",
        NodeStatus::Running => "running",
        NodeStatus::Completed => "completed",
        NodeStatus::Failed => "failed",
        NodeStatus::Skipped => "skipped",
    }
}

/// Dispatcher that turns each `NodeKind` into a future calling the matching
/// CLI command function.
///
/// Each pipeline-bound node is dispatched via `super::run::run()` against its
/// owning pipeline. Transformation nodes also pass their model label so each
/// per-model node materializes only itself; load / quality / snapshot nodes
/// continue to run their whole pipeline. `Seed` nodes load their CSV directly,
/// `Test` nodes are no-ops, and `Source` nodes are markers.
struct CliDispatcher {
    config_path: std::path::PathBuf,
    /// The ONE fingerprinted config snapshot captured by `run_with_dag`.
    /// Every pipeline-bound sub-run receives an `Arc::clone` of this same
    /// instance — never a per-node reload — so a `rocky.toml` swap mid-DAG
    /// cannot redirect later nodes (#1120).
    loaded: Arc<rocky_core::config::LoadedConfig>,
    /// Canonical state path threaded from the caller. Every sub-run drives
    /// `run()` against this shared path so the unified-DAG path reads and
    /// writes the project's canonical `.rocky-state.redb` (or the namespaced
    /// / `--state-path` override) — never a private `.rocky_state` file.
    state_path: std::path::PathBuf,
    /// `seeds/` directory next to the config, used to dispatch `Seed` nodes.
    seeds_dir: std::path::PathBuf,
    /// Maps each pipeline-bound node to its owning pipeline name. Seed and
    /// source-marker nodes carry no entry (their `pipeline` is `None`).
    node_pipelines: HashMap<NodeId, String>,
    /// Transformation nodes of `ephemeral` models, which the dispatcher skips:
    /// a direct sub-run of one is refused (E038), and there is nothing to
    /// build — compile inlines the model into each consumer.
    ephemeral_nodes: HashSet<NodeId>,
    /// The pipeline `Seed` nodes load against — [`sole_adapter_pipeline`]
    /// resolved once for the whole DAG, since every seed uses the same rule
    /// (#2018). `None` when unresolved (see [`SeedPipelineRefusal`], carried
    /// in [`Self::seed_pipeline_refusal`]); `run_seed` refuses it exactly as
    /// standalone `rocky seed` (no `--pipeline`) already does on an
    /// ambiguous project.
    seed_pipeline: Option<String>,
    /// Why [`Self::seed_pipeline`] is `None`, when it is — `None` here too
    /// when `seed_pipeline` resolved. Lets the `Seed` dispatch arm name the
    /// actual disagreement (adapter vs. default catalog) instead of one
    /// sentence for two different problems.
    seed_pipeline_refusal: Option<SeedPipelineRefusal>,
    /// The outer DAG invocation's time-interval partition options, exactly as
    /// the caller passed them. [`Self::dispatch`] narrows them through
    /// [`sub_run_partition_opts`] on the way to each sub-run — the selection
    /// travels, the concurrency does not.
    partition_opts: PartitionRunOptions,
    /// The `--force-rebuild` / `--no-reuse` build-escape-hatch overlay, threaded
    /// from the outer `run_with_dag` so each sub-run honors it. `Copy`, so the
    /// per-node closure captures a value (no borrow escaping the dispatcher).
    skip_opts: super::run::SkipRunOptions,
    /// `--shadow` / `--branch`, threaded from the outer `run_with_dag` so each
    /// sub-run honors it. Dropping it here is what let `rocky run --dag
    /// --shadow` write production targets (#1272).
    shadow_config: Option<rocky_core::shadow::ShadowConfig>,
    /// The injected sub-run driver. Production is [`default_sub_runner`]; tests
    /// substitute a recorder to observe the `skip_opts` each sub-run receives.
    sub_runner: SubRunner,
    /// Serializes pipeline-bound sub-runs per state file — see
    /// [`StateTurnstile`] (#1312). One turnstile per DAG run, shared by every
    /// node the dispatcher creates.
    state_turns: Arc<StateTurnstile>,
    /// The run's cancel token and the nodes that saw it before they started
    /// (#1606). Every node future checks it right before it starts work.
    cancel: DagCancel,
}

/// The partition options one DAG sub-run receives: the caller's **selection**,
/// with concurrency pinned to 1.
///
/// The two halves of [`PartitionRunOptions`] answer different questions and the
/// DAG owns only one of them.
///
/// `--partition` / `--from`/`--to` / `--latest` / `--missing` / `--lookback`
/// choose *which* partitions to build. They must reach every sub-run: dropping
/// them is what made `rocky run --dag --partition 2020-01-01` rebuild the
/// latest partition and exit 0 (#1283).
///
/// `--parallel` chooses *how many* things run at once, and the DAG owns that
/// dimension at the node level — [`run_with_dag`] now applies the flag there
/// (#1288). Honoring it per sub-run *as well* would give node-fan-out ×
/// per-partition-fan-out, so the narrowing below stays exactly as it was:
/// applying one bound twice is what makes it a multiplication.
/// `rocky run` refuses that multiplication by construction:
/// `super::run::execute_models` excludes `time_interval` from concurrent model
/// execution precisely because it "already self-parallelizes per-partition".
/// The DAG must not reintroduce what the non-DAG path is careful to avoid, so
/// per-sub-run concurrency stays at 1 — byte-identical to the value the DAG
/// passed before any selection was threaded.
///
/// `--parallel` now has a single meaning on both paths, and this function is
/// still where the DAG half is *refused*: the bound is applied once, to node
/// fan-out, in [`run_with_dag`]. Threading it here as well is what would give
/// node-fan-out x per-partition-fan-out (#1288).
/// The node-fan-out bound to replay from a stored plan's `parallel` field.
///
/// `rocky plan`'s own `--parallel` is `default_value = "1"`, so a stored **1**
/// cannot be told apart from a flag the planner never typed — bounding on it
/// would serialize every plan whose author simply omitted it, which is most of
/// them. Any other value can only have been typed, and discarding it ignores an
/// intent the plan unambiguously records.
///
/// Lives here, beside [`node_concurrency_limit`], rather than inline at the
/// `apply` call site, so the rule has one definition that a test can call.
pub(crate) fn replayed_node_concurrency(stored: u32) -> Option<u32> {
    (stored != 1).then_some(stored)
}

/// Build the DAG executor with the caller's node-fan-out bound applied.
///
/// Separate from [`run_with_dag`] so the wiring is assertable: dropping the
/// bound here is invisible to any test that merely executes a DAG, because
/// unbounded and bounded-above-the-node-count run identically.
fn dag_executor_with_bound<D: rocky_core::dag_executor::NodeDispatcher + 'static>(
    dispatcher: D,
    node_concurrency: Option<u32>,
) -> DagExecutor<D> {
    DagExecutor::new(dispatcher, node_concurrency_limit(node_concurrency))
}

/// How many DAG nodes may execute at once, from `--parallel` as the caller
/// spelled it.
///
/// One bound, applied once. Each sub-run executes a single partition at a time
/// ([`sub_run_partition_opts`] pins it to 1), so this is a ceiling on *nodes*
/// and the flag is not additionally multiplied inside each one.
///
/// It is **not** a ceiling on warehouse queries in general, and the difference
/// matters for a replication node: `run` builds its own table-level semaphore
/// from `[execution] concurrency` (default 32), which `--parallel` has never
/// governed on either path. So `--parallel 1` under `--dag` admits one node at
/// a time; a replication Load node may still run many tables inside it.
///
/// - `None` (flag absent) keeps the historical **unbounded** fan-out. Adopting
///   the non-`--dag` default of 4 here would silently cap a wide DAG that runs
///   today, which is why #1288 was split out of #1290 instead of riding along.
/// - `Some(0)` becomes 1. A zero-permit semaphore never admits anyone, so the
///   run would hang; `--parallel 0` reads as "no concurrency", never as
///   "unbounded", and the neighbouring meaning is the safe one.
fn node_concurrency_limit(parallel: Option<u32>) -> Option<usize> {
    parallel.map(|n| n.max(1) as usize)
}

fn sub_run_partition_opts(caller: &PartitionRunOptions) -> PartitionRunOptions {
    // Destructured field-by-field rather than `..caller.clone()` ON PURPOSE.
    // Struct-update syntax would silently thread any field added later, which
    // is right for another selection knob and wrong for another concurrency or
    // resource knob — exactly the mistake this function exists to prevent. The
    // exhaustive pattern stops compiling instead, so the next field has to pick
    // a side deliberately.
    let PartitionRunOptions {
        partition,
        from,
        to,
        latest,
        missing,
        lookback,
        parallel: _,
    } = caller;
    PartitionRunOptions {
        partition: partition.clone(),
        from: from.clone(),
        to: to.clone(),
        latest: *latest,
        missing: *missing,
        lookback: *lookback,
        parallel: 1,
    }
}

impl NodeDispatcher for CliDispatcher {
    fn dispatch(&self, id: &NodeId, kind: NodeKind, label: &str) -> Option<NodeFuture> {
        let config_path = self.config_path.clone();
        // `Arc::clone`, NOT a reload: every node executes the one snapshot.
        let loaded = Arc::clone(&self.loaded);
        let state_path = self.state_path.clone();
        // The narrowing happens HERE, at the one seam every sub-run crosses,
        // rather than where the dispatcher is built — so no construction path
        // can hand a sub-run the caller's `--parallel`.
        let partition_opts = sub_run_partition_opts(&self.partition_opts);
        let skip_opts = self.skip_opts;
        let shadow_config = self.shadow_config.clone();
        let sub_runner = self.sub_runner.clone();
        let label = label.to_string();
        match kind {
            NodeKind::Test => {
                // Tests run as part of `transformation` execution; the DAG
                // entry is informational. Return None → marked Skipped.
                None
            }
            // An ephemeral model builds nothing: each consumer's SQL inlines
            // it. Skipped (not failed), so its descendants still run.
            NodeKind::Transformation if self.ephemeral_nodes.contains(id) => None,
            NodeKind::Source => {
                // Source nodes represent the extract side of a replication
                // pipeline — handled by the corresponding load node, so the
                // source itself is a marker.
                Some(self.cancel.gated(
                    id,
                    Box::pin(async move {
                        info!(label = %label, "DAG: source marker (no-op)");
                        Ok(())
                    }),
                ))
            }
            NodeKind::Seed => {
                // A seed is not a pipeline — driving it through `run()` would
                // fail with "pipeline '<seed>' not found in config". Load the
                // matching CSV directly via `run_seed` (which fires the seed's
                // pre/post hooks). The node label is the seed name, so a name
                // filter selects exactly this seed. The dispatcher's captured
                // snapshot is threaded in — `run_seed` performs no config
                // re-read (#1120), so a `rocky.toml` swap mid-DAG cannot make
                // a warehouse-mutating seed node execute config B while the
                // rest of the DAG runs A.
                //
                // `seed_pipeline` (#2018) is set only when every pipeline in
                // the project shares one warehouse adapter AND (for a seed
                // with no explicit sidecar `[target].catalog`) every
                // replication pipeline resolves the same default catalog —
                // in which case it doesn't matter which pipeline is named,
                // so every seed uses the same value. Absent otherwise, in
                // which case `run_seed` refuses exactly as standalone
                // `rocky seed` (no `--pipeline`) already does on a
                // multi-pipeline project — see `sole_adapter_pipeline`.
                let seeds_dir = self.seeds_dir.clone();
                let seed_pipeline = self.seed_pipeline.clone();
                let seed_pipeline_refusal = self.seed_pipeline_refusal;
                let seed_future: NodeFuture = Box::pin(async move {
                    // `resolve_pipeline` inside `run_seed` is about to hit the
                    // same "which pipeline" ambiguity standalone `rocky seed`
                    // refuses on — but under `--dag` there is no `--pipeline`
                    // flag to suggest, so reframe it in terms the operator can
                    // act on here.
                    //
                    // Gated on more than `seed_pipeline.is_none()` and
                    // `pipelines.len() > 1` (not `!= 1`, which would also
                    // fire — wrongly — for a zero-pipeline project, whose
                    // real problem is "no pipelines defined", not an adapter
                    // or catalog disagreement): `run_seed` builds its
                    // `AdapterRegistry` BEFORE resolving the pipeline
                    // (`seed.rs`), so an unrelated adapter-construction
                    // failure on a multi-pipeline project would otherwise
                    // also get mislabeled as a resolution problem. The
                    // rendered error is checked for the literal context
                    // `resolve_pipeline` attaches in `run_seed`
                    // ("failed to resolve pipeline for seed") so only an
                    // actual resolution failure is reframed.
                    let maybe_ambiguous =
                        seed_pipeline.is_none() && loaded.config.pipelines.len() > 1;
                    let result = super::seed::run_seed(
                        &loaded,
                        &seeds_dir,
                        seed_pipeline.as_deref(),
                        Some(&label),
                        false,
                    )
                    .await;
                    let result = result.map_err(|e| {
                        if maybe_ambiguous
                            && format!("{e:#}").contains("failed to resolve pipeline for seed")
                        {
                            let sentence = match seed_pipeline_refusal {
                                Some(SeedPipelineRefusal::CatalogMismatch) => {
                                    "rocky run --dag cannot pick a default catalog for this \
                                     seed: it has no explicit sidecar [target] catalog, and \
                                     the project's replication pipelines do not all resolve \
                                     the same default catalog, so there is no single pipeline \
                                     to default to; give this seed an explicit [target] \
                                     catalog, give every replication pipeline the same \
                                     catalog_template, or load it outside --dag with \
                                     `rocky seed --pipeline <name>`"
                                }
                                _ => {
                                    "rocky run --dag cannot pick a warehouse adapter for this \
                                     seed: the project's pipelines do not all use the same \
                                     adapter, so there is no single pipeline to default to; \
                                     give every pipeline the same adapter, or load this seed \
                                     outside --dag with `rocky seed --pipeline <name>`"
                                }
                            };
                            e.context(sentence)
                        } else {
                            e
                        }
                    });
                    result.map_err(|e| format!("{e:#}"))
                });
                Some(self.cancel.gated(id, seed_future))
            }
            _ => {
                // Pipeline-bound nodes (transformation / load / quality /
                // snapshot, plus the replication sugar's load node). Drive
                // `run()` against the node's *owning pipeline*, not its label:
                // a per-model transformation node's label is the model name,
                // which is not a pipeline.
                let pipeline_name = match self.node_pipelines.get(id) {
                    Some(p) => p.clone(),
                    None => {
                        return Some(Box::pin(async move {
                            Err(format!(
                                "DAG node '{label}' has no associated pipeline to execute"
                            ))
                        }));
                    }
                };
                let model_name = matches!(kind, NodeKind::Transformation).then_some(label.clone());
                // Drive the sub-run through the injected [`SubRunner`] against
                // the canonical state path the caller resolved, threading the
                // partition selection and the build-escape-hatch options so
                // they are honored per sub-run rather than dropped at the DAG
                // boundary.
                let state_turns = Arc::clone(&self.state_turns);
                let cancel = self.cancel.clone();
                let id = id.clone();
                Some(Box::pin(async move {
                    // Take the exclusive turn for this state file BEFORE the
                    // sub-run opens the store, and hold it until the sub-run
                    // finishes — `run()` holds the writer flock for exactly
                    // that long (#1312). Waiting here pends the node future;
                    // the executor's other layers of work are unaffected.
                    let _turn = state_turns.turn(&state_path).await;
                    // The turn can take as long as a sibling's whole sub-run,
                    // so the cancel check comes after it (#1606).
                    cancel.may_start(&id)?;
                    // The executor runs each node on its own task, which does
                    // not inherit a task-local. So the run's token and
                    // deadline are handed to the sub-run here: its `for_run`
                    // adopts them and spawns no listener of its own.
                    cancel
                        .run
                        .scope((sub_runner)(
                            config_path,
                            loaded,
                            state_path,
                            pipeline_name,
                            model_name,
                            partition_opts,
                            skip_opts,
                            shadow_config,
                        ))
                        .await
                }))
            }
        }
    }
}

#[cfg(test)]
mod run_opts_threading_tests {
    #[test]
    fn a_dag_sub_run_does_not_log_consumer_problems_again() {
        let options = super::sub_run_defer_options(&std::collections::BTreeSet::new(), None);
        assert!(options.consumers_logged_by_caller);
    }

    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use rocky_core::config::LoadedConfig;
    use rocky_core::dag_executor::NodeDispatcher;
    use rocky_core::unified_dag::{NodeId, NodeKind};

    use super::super::run::{PartitionRunOptions, SkipRunOptions};
    use super::{CliDispatcher, StateTurnstile, SubRunner};

    type RecordedSubRun = (Option<String>, PartitionRunOptions, SkipRunOptions);

    #[test]
    fn dag_discovery_honors_a_literal_prefix_model_glob() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n[target]\ncatalog = \"w\"\nschema = \"s\"\ntable = \"orders\"\n",
        )
        .unwrap();
        std::fs::write(models.join("customers.sql"), "SELECT 2 AS id\n").unwrap();
        std::fs::write(models.join("customers.toml"), "name = [\n").unwrap();
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"p.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\nmodels = \"models/ord*.sql\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();

        let loaded = super::load_transformation_models(&config_path, &cfg)
            .expect("a malformed non-matching sidecar must not block DAG discovery");
        let models = loaded
            .by_pipeline
            .get("silver")
            .expect("silver pipeline must be present");
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].config.name, "orders");
    }

    /// A loaded snapshot for dispatcher tests, built through the real
    /// fingerprinted loader over a minimal temp config.
    pub(super) fn test_loaded_config() -> Arc<LoadedConfig> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            "[adapter.db]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n",
        )
        .unwrap();
        Arc::new(rocky_core::config::load_rocky_config_fingerprinted(&path).unwrap())
    }

    /// Build a dispatcher over `n` transformation nodes wired to `recorder`,
    /// returning the dispatcher and the node ids in dispatch order.
    fn dispatcher_with_nodes(
        loaded: Arc<LoadedConfig>,
        partition_opts: PartitionRunOptions,
        skip_opts: SkipRunOptions,
        shadow_config: Option<rocky_core::shadow::ShadowConfig>,
        recorder: SubRunner,
        n: usize,
    ) -> (CliDispatcher, Vec<NodeId>) {
        let mut node_pipelines = HashMap::new();
        let node_ids: Vec<NodeId> = (0..n)
            .map(|i| {
                let id = NodeId::new("transformation", &format!("dim_orders_{i}"));
                node_pipelines.insert(id.clone(), "analytics".to_string());
                id
            })
            .collect();
        let dispatcher = CliDispatcher {
            config_path: std::path::PathBuf::from("rocky.toml"),
            loaded,
            state_path: std::path::PathBuf::from(".rocky-state.redb"),
            seeds_dir: std::path::PathBuf::from("seeds"),
            node_pipelines,
            ephemeral_nodes: std::collections::HashSet::new(),
            seed_pipeline: None,
            seed_pipeline_refusal: None,
            partition_opts,
            skip_opts,
            shadow_config,
            sub_runner: recorder,
            state_turns: StateTurnstile::new(),
            cancel: super::DagCancel::default(),
        };
        (dispatcher, node_ids)
    }

    /// The whole sub-run options contract in one test: the partition
    /// **selection** and the build escape hatches reach each sub-run verbatim,
    /// and `--parallel` does **not**.
    ///
    /// Three defects meet here. `SkipRunOptions::default()` used to replace the
    /// escape hatches. An empty `PartitionRunOptions` used to replace the
    /// selection, so `--partition <historical>` silently rebuilt the latest
    /// partition (#1283). And threading the options wholesale would carry
    /// `--parallel` — whose `rocky run` default is 4, against the 1 this
    /// boundary has always passed — into a fan-out the DAG does not bound
    /// (#1288, and see [`sub_run_partition_opts`]).
    ///
    /// Non-vacuous, and it guards the call site rather than a helper: the
    /// recorder captures what a real `dispatch()` hands the sub-runner, so
    /// reverting the narrowing to `self.partition_opts.clone()` fails on
    /// `parallel`, and dropping it to `default()` fails on the selection. The
    /// dispatcher is deliberately given `parallel: 3` — a value no assertion
    /// below expects to survive. (The historical-partition behavior is proven
    /// end-to-end further down; the content-addressed escape-hatch behavior
    /// needs S3 and is exercised by the live sandbox.)
    #[tokio::test]
    async fn dispatch_passes_the_selection_but_not_the_concurrency_to_each_sub_run() {
        let recorded: Arc<Mutex<Vec<RecordedSubRun>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = recorded.clone();
        // A recorder sub-runner: capture the skip_opts and return Ok without
        // running a real pipeline.
        let recorder: SubRunner = Arc::new(
            move |_config,
                  _loaded,
                  _state,
                  _pipeline,
                  model_name,
                  partition_opts,
                  skip_opts,
                  _shadow| {
                let sink = sink.clone();
                Box::pin(async move {
                    sink.lock()
                        .unwrap()
                        .push((model_name, partition_opts, skip_opts));
                    Ok(())
                })
            },
        );

        let skip_opts = SkipRunOptions {
            skip_unchanged: false,
            force_rebuild: true,
            no_reuse: true,
            no_prune: false,
            full_refresh: false,
            no_sync_trigger: false,
            no_source_sync: false,
            tests_on_run: None,
            batch_tests: false,
        };
        let partition_opts = PartitionRunOptions {
            partition: Some("2020-01-02".into()),
            from: Some("2020-01-01".into()),
            to: Some("2020-01-03".into()),
            latest: true,
            missing: true,
            lookback: Some(2),
            parallel: 3,
        };
        let (dispatcher, node_ids) = dispatcher_with_nodes(
            test_loaded_config(),
            partition_opts,
            skip_opts,
            None,
            recorder,
            1,
        );

        // Drive a real pipeline-node dispatch through the production path.
        let fut = dispatcher
            .dispatch(&node_ids[0], NodeKind::Transformation, "dim_orders_0")
            .expect("a pipeline node dispatches a future");
        fut.await.expect("recorder sub-runner returns Ok");

        let got = recorded.lock().unwrap();
        assert_eq!(got.len(), 1, "exactly one sub-run was dispatched");
        assert_eq!(
            got[0].0.as_deref(),
            Some("dim_orders_0"),
            "a transformation node's dispatched label is its model scope"
        );
        let opts = &got[0].1;
        // Every selection field survives verbatim — this is #1283.
        assert_eq!(opts.partition.as_deref(), Some("2020-01-02"));
        assert_eq!(opts.from.as_deref(), Some("2020-01-01"));
        assert_eq!(opts.to.as_deref(), Some("2020-01-03"));
        assert!(opts.latest);
        assert!(opts.missing);
        assert_eq!(opts.lookback, Some(2));
        // ...and concurrency does not. The dispatcher holds 3; the sub-run
        // must see 1, because the DAG applies the bound ONCE, at the node
        // level (#1288). Threading it wholesale makes this 3 — the same bound
        // applied twice, which is a multiplication.
        assert_eq!(
            opts.parallel, 1,
            "--parallel must NOT reach the sub-run: the DAG already applies it \
             to node fan-out, so applying it again here multiplies (#1288)"
        );
        assert!(
            got[0].2.force_rebuild,
            "--force-rebuild must reach the sub-run, not be dropped to default()"
        );
        assert!(
            got[0].2.no_reuse,
            "--no-reuse must reach the sub-run, not be dropped to default()"
        );
    }

    /// #1272 regression: `rocky run --dag --shadow` / `--branch` must reach
    /// EVERY sub-run. Pre-fix, `default_sub_runner` passed a hardcoded `None`
    /// into `run()`'s `shadow_config` slot, so the flag was silently dropped at
    /// the DAG boundary and every node wrote its PRODUCTION target — the run
    /// reporting success the whole time.
    ///
    /// Non-vacuous, and deliberately mirroring
    /// [`dispatch_passes_the_threaded_skip_opts_to_each_sub_run`], which exists
    /// to catch a silent drop at this same boundary: a recording [`SubRunner`]
    /// captures the EXACT `ShadowConfig` each dispatch passes. Reverting the
    /// dispatch argument to `None` records `None` and fails the first assertion.
    ///
    /// The values asserted are deliberately NOT `ShadowConfig::default()` — a
    /// revert that substituted a default-constructed config rather than `None`
    /// would still fail on the suffix and the schema override. Three nodes,
    /// because the drop this guards against was per-node: one node proves the
    /// argument is wired, three prove no node is served a different value.
    ///
    /// (The behavioural end-to-end proof — a `--dag --shadow` run leaving
    /// production untouched — is the transformation arm's own coverage in
    /// `run.rs`; this test owns the boundary, which is where the defect was.)
    #[tokio::test]
    async fn dispatch_passes_the_threaded_shadow_config_to_each_sub_run() {
        type RecordedShadow = (Option<String>, Option<rocky_core::shadow::ShadowConfig>);
        let recorded: Arc<Mutex<Vec<RecordedShadow>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = recorded.clone();
        let recorder: SubRunner = Arc::new(
            move |_config,
                  _loaded,
                  _state,
                  _pipeline,
                  model_name,
                  _partition,
                  _skip_opts,
                  shadow| {
                let sink = sink.clone();
                Box::pin(async move {
                    sink.lock().unwrap().push((model_name, shadow));
                    Ok(())
                })
            },
        );

        let shadow_config = rocky_core::shadow::ShadowConfig {
            suffix: "_pr1272_shadow".to_string(),
            schema_override: Some("isolated_ns".to_string()),
            cleanup_after: false,
            branch: None,
        };
        let (dispatcher, node_ids) = dispatcher_with_nodes(
            test_loaded_config(),
            PartitionRunOptions::default(),
            SkipRunOptions::default(),
            Some(shadow_config),
            recorder,
            3,
        );

        for (i, id) in node_ids.iter().enumerate() {
            let fut = dispatcher
                .dispatch(id, NodeKind::Transformation, &format!("dim_orders_{i}"))
                .expect("a pipeline node dispatches a future");
            fut.await.expect("recorder sub-runner returns Ok");
        }

        let got = recorded.lock().unwrap();
        assert_eq!(got.len(), 3, "every node dispatched a sub-run");
        for (i, (model_name, shadow)) in got.iter().enumerate() {
            let shadow = shadow.as_ref().unwrap_or_else(|| {
                panic!(
                    "node {i} ({model_name:?}) received no shadow config: `--shadow` / `--branch` \
                     was dropped at the DAG boundary, so this sub-run would write its production \
                     target"
                )
            });
            assert_eq!(
                shadow.suffix, "_pr1272_shadow",
                "node {i} must receive the threaded suffix, not a default-constructed config"
            );
            assert_eq!(
                shadow.schema_override.as_deref(),
                Some("isolated_ns"),
                "node {i} must receive the threaded schema override"
            );
        }
    }

    /// WP-01 PR-B (#1120): every DAG sub-run receives the SAME
    /// `Arc<LoadedConfig>` instance — an `Arc::clone` of the one snapshot
    /// `run_with_dag` captured, never a per-node reload.
    ///
    /// Non-vacuous: the recorder captures the exact `Arc` each dispatch
    /// passes; `Arc::ptr_eq` fails if the dispatch is ever reverted to
    /// loading (or rebuilding) a config per node, even if the contents were
    /// equal.
    #[tokio::test]
    async fn dispatch_passes_the_same_loaded_config_arc_to_every_sub_run() {
        let recorded: Arc<Mutex<Vec<Arc<LoadedConfig>>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = recorded.clone();
        let recorder: SubRunner = Arc::new(
            move |_config, loaded, _state, _pipeline, _model, _partition, _skip, _shadow| {
                let sink = sink.clone();
                Box::pin(async move {
                    sink.lock().unwrap().push(loaded);
                    Ok(())
                })
            },
        );

        let loaded = test_loaded_config();
        let (dispatcher, node_ids) = dispatcher_with_nodes(
            Arc::clone(&loaded),
            PartitionRunOptions::default(),
            SkipRunOptions::default(),
            None,
            recorder,
            3,
        );

        for (i, id) in node_ids.iter().enumerate() {
            let fut = dispatcher
                .dispatch(id, NodeKind::Transformation, &format!("dim_orders_{i}"))
                .expect("a pipeline node dispatches a future");
            fut.await.expect("recorder sub-runner returns Ok");
        }

        let got = recorded.lock().unwrap();
        assert_eq!(got.len(), 3, "all three sub-runs were dispatched");
        for (i, received) in got.iter().enumerate() {
            assert!(
                Arc::ptr_eq(received, &loaded),
                "sub-run {i} must receive the dispatcher's own Arc (one snapshot per DAG), \
                 not a reloaded/rebuilt config"
            );
        }
    }
}

#[cfg(test)]
mod dag_cancel_tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rocky_core::dag_executor::{
        DagExecutionResult, INTERRUPTED_REASON, NodeDispatcher, NodeResult, NodeStatus,
    };
    use rocky_core::unified_dag::NodeKind;

    use super::{DagCancel, StateTurnstile, SubRunner, report_not_started_as_interrupted};

    fn node(id: &str, status: NodeStatus, error: Option<&str>) -> NodeResult {
        NodeResult {
            id: id.into(),
            kind: "transformation".into(),
            label: id.into(),
            status,
            layer: 0,
            duration_ms: 0,
            error: error.map(str::to_string),
        }
    }

    /// The executor counted a node that saw the cancel before it started as
    /// failed. It never ran, so it is reported as interrupted and the counts
    /// follow. A node that genuinely failed stays failed.
    /// A signal after the last node finished leaves the DAG's normal outcome.
    /// A plain skip (a Test node) is not the signal's doing.
    #[test]
    fn a_signal_after_the_last_node_leaves_no_node_unfinished() {
        let mut result = DagExecutionResult {
            nodes: vec![
                node("built", NodeStatus::Completed, None),
                node("test", NodeStatus::Skipped, None),
            ],
            total_layers: 1,
            total_nodes: 2,
            completed: 1,
            failed: 0,
            skipped: 1,
            duration_ms: 0,
        };
        assert!(!super::signal_left_a_node_unfinished(&result));
        result.nodes[1] = node("later", NodeStatus::Skipped, Some(INTERRUPTED_REASON));
        assert!(super::signal_left_a_node_unfinished(&result));
        result.nodes[1] = node("in_flight", NodeStatus::Failed, Some("run was interrupted"));
        assert!(super::signal_left_a_node_unfinished(&result));
    }

    #[test]
    fn a_node_that_never_started_is_reported_as_interrupted() {
        let mut result = DagExecutionResult {
            nodes: vec![
                node("done", NodeStatus::Completed, None),
                node("broke", NodeStatus::Failed, Some("boom")),
                node("waited", NodeStatus::Failed, Some(INTERRUPTED_REASON)),
                node("later", NodeStatus::Skipped, Some(INTERRUPTED_REASON)),
            ],
            total_layers: 1,
            total_nodes: 4,
            completed: 1,
            failed: 2,
            skipped: 1,
            duration_ms: 0,
        };
        let not_started: HashSet<String> = ["waited".to_string()].into();
        report_not_started_as_interrupted(&mut result, &not_started);

        let waited = &result.nodes[2];
        assert_eq!(waited.status, NodeStatus::Skipped);
        assert_eq!(waited.error.as_deref(), Some(INTERRUPTED_REASON));
        assert_eq!(
            result.nodes[1].status,
            NodeStatus::Failed,
            "a real failure stays"
        );
        assert_eq!(
            (result.completed, result.failed, result.skipped),
            (1, 1, 2),
            "{result:?}"
        );
        assert!(result.had_failures(), "the real failure still counts");
    }

    fn counting_runner(calls: Arc<AtomicUsize>) -> SubRunner {
        Arc::new(move |_c, _l, _s, _p, _m, _po, _so, _sh| {
            let calls = Arc::clone(&calls);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        })
    }

    /// A node whose future is polled after the cancel starts no sub-run and is
    /// recorded as not started (#1606).
    #[tokio::test]
    async fn a_cancelled_run_starts_no_sub_run() {
        let calls = Arc::new(AtomicUsize::new(0));
        let loaded = super::run_opts_threading_tests::test_loaded_config();
        let (mut dispatcher, ids) = super::state_turnstile_tests::dispatcher(
            loaded,
            counting_runner(Arc::clone(&calls)),
            StateTurnstile::new(),
            ".rocky-state.redb",
            1,
        );
        let shared = super::super::run_cancel::Shared::default();
        let token = shared.token().clone();
        dispatcher.cancel = DagCancel::new(shared);
        let fut = dispatcher
            .dispatch(&ids[0], NodeKind::Transformation, "m0")
            .expect("a pipeline node dispatches a future");
        token.cancel();

        assert_eq!(fut.await, Err(INTERRUPTED_REASON.to_string()));
        assert_eq!(calls.load(Ordering::SeqCst), 0, "no sub-run may start");
        assert_eq!(
            dispatcher.cancel.not_started(),
            HashSet::from([ids[0].0.clone()])
        );
    }

    /// The cancel check comes after the state turn. The second node waits for
    /// the turn while the first sub-run runs; the signal lands during that
    /// sub-run; the second node must then not start (#1606).
    #[tokio::test]
    async fn a_node_waiting_for_its_state_turn_does_not_start_after_a_cancel() {
        let shared = super::super::run_cancel::Shared::default();
        let token = shared.token().clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let runner: SubRunner = {
            let (token, calls) = (token.clone(), Arc::clone(&calls));
            Arc::new(move |_c, _l, _s, _p, _m, _po, _so, _sh| {
                let (token, calls) = (token.clone(), Arc::clone(&calls));
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    // Let the sibling reach the turnstile and wait on it.
                    tokio::task::yield_now().await;
                    token.cancel();
                    Ok(())
                })
            })
        };
        let loaded = super::run_opts_threading_tests::test_loaded_config();
        let (mut dispatcher, ids) = super::state_turnstile_tests::dispatcher(
            loaded,
            runner,
            StateTurnstile::new(),
            ".rocky-state.redb",
            2,
        );
        dispatcher.cancel = DagCancel::new(shared);
        let first = dispatcher
            .dispatch(&ids[0], NodeKind::Transformation, "m0")
            .expect("future");
        let second = dispatcher
            .dispatch(&ids[1], NodeKind::Transformation, "m1")
            .expect("future");
        let (first, second) = tokio::join!(first, second);

        assert_eq!(first, Ok(()), "the sub-run in flight runs to its end");
        assert_eq!(second, Err(INTERRUPTED_REASON.to_string()));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// Each sub-run adopts the DAG's token. The executor runs a node on its
    /// own task, which inherits no task-local, so without the explicit scope
    /// the sub-run would make a fresh token and its own signal listener, and
    /// would not see the DAG's cancel.
    #[tokio::test]
    async fn a_sub_run_adopts_the_dag_token() {
        let shared = super::super::run_cancel::Shared::default();
        let token = shared.token().clone();
        let seen = Arc::new(std::sync::Mutex::new(None::<bool>));
        let runner: SubRunner = {
            let (token, seen) = (token.clone(), Arc::clone(&seen));
            Arc::new(move |_c, _l, _s, _p, _m, _po, _so, _sh| {
                let (token, seen) = (token.clone(), Arc::clone(&seen));
                Box::pin(async move {
                    let ambient = super::super::run_cancel::ambient();
                    token.cancel();
                    *seen.lock().expect("seen poisoned") =
                        Some(ambient.is_some_and(|t| t.is_cancelled()));
                    Ok(())
                })
            })
        };
        let loaded = super::run_opts_threading_tests::test_loaded_config();
        let (mut dispatcher, ids) = super::state_turnstile_tests::dispatcher(
            loaded,
            runner,
            StateTurnstile::new(),
            ".rocky-state.redb",
            1,
        );
        dispatcher.cancel = DagCancel::new(shared);
        let fut = dispatcher
            .dispatch(&ids[0], NodeKind::Transformation, "m0")
            .expect("future");
        // Run it on its own task, as the executor does.
        tokio::spawn(fut)
            .await
            .expect("node task")
            .expect("sub-run ok");
        assert_eq!(
            *seen.lock().expect("seen poisoned"),
            Some(true),
            "the sub-run must see the DAG's token as its ambient token"
        );
    }
}

#[cfg(test)]
mod state_turnstile_tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use rocky_core::config::LoadedConfig;
    use rocky_core::dag_executor::NodeDispatcher;
    use rocky_core::unified_dag::{NodeId, NodeKind};

    use super::super::run::{PartitionRunOptions, SkipRunOptions};
    use super::{CliDispatcher, StateTurnstile, SubRunner};

    /// A dispatcher over `n` transformation nodes with an explicit state path
    /// and a caller-supplied turnstile — the two knobs these tests turn.
    pub(super) fn dispatcher(
        loaded: Arc<LoadedConfig>,
        runner: SubRunner,
        state_turns: Arc<StateTurnstile>,
        state_path: &str,
        n: usize,
    ) -> (CliDispatcher, Vec<NodeId>) {
        let mut node_pipelines = HashMap::new();
        let node_ids: Vec<NodeId> = (0..n)
            .map(|i| {
                let id = NodeId::new("transformation", &format!("m{i}"));
                node_pipelines.insert(id.clone(), "analytics".to_string());
                id
            })
            .collect();
        let dispatcher = CliDispatcher {
            config_path: std::path::PathBuf::from("rocky.toml"),
            loaded,
            state_path: std::path::PathBuf::from(state_path),
            seeds_dir: std::path::PathBuf::from("seeds"),
            node_pipelines,
            ephemeral_nodes: std::collections::HashSet::new(),
            seed_pipeline: None,
            seed_pipeline_refusal: None,
            partition_opts: PartitionRunOptions::default(),
            skip_opts: SkipRunOptions::default(),
            shadow_config: None,
            sub_runner: runner,
            state_turns,
            cancel: super::DagCancel::default(),
        };
        (dispatcher, node_ids)
    }

    /// The #1312 invariant at the dispatch seam: two nodes naming the SAME
    /// state file never run concurrently.
    ///
    /// The probe holds each "run" open for 40ms while recording the in-flight
    /// high-water mark; `tokio::join!` polls both futures together, so without
    /// the turnstile both enter the window and the mark reads 2 (verified by
    /// neutering the `turn()` acquisition — this assertion goes red). With it,
    /// the mark cannot exceed 1: the second future pends on the turn until the
    /// first guard drops.
    #[tokio::test]
    async fn same_state_file_sub_runs_take_turns() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let (inf, maxs) = (in_flight.clone(), max_seen.clone());
        let runner: SubRunner = Arc::new(move |_c, _l, _s, _p, _m, _po, _so, _sh| {
            let (inf, maxs) = (inf.clone(), maxs.clone());
            Box::pin(async move {
                let now = inf.fetch_add(1, Ordering::SeqCst) + 1;
                maxs.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                inf.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            })
        });
        let loaded = super::run_opts_threading_tests::test_loaded_config();
        let (dispatcher, ids) = dispatcher(
            loaded,
            runner,
            StateTurnstile::new(),
            ".rocky-state.redb",
            2,
        );
        let f0 = dispatcher
            .dispatch(&ids[0], NodeKind::Transformation, "m0")
            .expect("transformation node must dispatch");
        let f1 = dispatcher
            .dispatch(&ids[1], NodeKind::Transformation, "m1")
            .expect("transformation node must dispatch");
        let (r0, r1) = tokio::join!(f0, f1);
        r0.expect("first sub-run must succeed");
        r1.expect("second sub-run must succeed");
        assert_eq!(
            max_seen.load(Ordering::SeqCst),
            1,
            "sub-runs sharing a state file must take turns, not race the \
             writer flock"
        );
    }

    /// The over-serialization guard: nodes naming DISTINCT state files still
    /// overlap. Each sub-run waits at a two-party barrier that only releases
    /// when both are inside a run simultaneously — if the turnstile ever
    /// collapsed into a global serializer, the second sub-run could not start
    /// while the first waited, the rendezvous would never complete, and the
    /// timeout turns that hang into a failure.
    #[tokio::test]
    async fn distinct_state_files_still_run_concurrently() {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let b = barrier.clone();
        let runner: SubRunner = Arc::new(move |_c, _l, _s, _p, _m, _po, _so, _sh| {
            let b = b.clone();
            Box::pin(async move {
                b.wait().await;
                Ok(())
            })
        });
        let loaded = super::run_opts_threading_tests::test_loaded_config();
        let turns = StateTurnstile::new();
        let (d_a, ids_a) = dispatcher(
            loaded.clone(),
            runner.clone(),
            Arc::clone(&turns),
            "a-state.redb",
            1,
        );
        let (d_b, ids_b) = dispatcher(loaded, runner, turns, "b-state.redb", 1);
        let f_a = d_a
            .dispatch(&ids_a[0], NodeKind::Transformation, "m0")
            .expect("transformation node must dispatch");
        let f_b = d_b
            .dispatch(&ids_b[0], NodeKind::Transformation, "m0")
            .expect("transformation node must dispatch");
        let (r_a, r_b) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(f_a, f_b) })
                .await
                .expect(
                    "distinct state files must run concurrently — cross-path \
             serialization would deadlock this rendezvous",
                );
        r_a.expect("sub-run a must succeed");
        r_b.expect("sub-run b must succeed");
    }
}

#[cfg(all(test, feature = "duckdb"))]
mod tests {
    use super::*;

    use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

    /// `--parallel` bounds DAG node fan-out, and an absent flag does not.
    ///
    /// Before #1288 `run_with_dag` built its executor with no bound at all, so
    /// `rocky run --dag --parallel 1` ran every node in a layer concurrently —
    /// the flag documented as "pass `--parallel 1` to force fully serial" did
    /// not force anything. The `None` case is the control *and* the
    /// compatibility guarantee: adopting the non-`--dag` default of 4 would cap
    /// a wide DAG that runs unbounded today.
    ///
    /// Mutation that must turn this red: `parallel.map(|n| n.max(1) as usize)`
    /// → `Some(parallel.unwrap_or(4).max(1) as usize)`, i.e. folding in the
    /// non-`--dag` default.
    #[test]
    fn parallel_bounds_node_fan_out_only_when_it_is_asked_for() {
        assert_eq!(
            node_concurrency_limit(None),
            None,
            "an absent --parallel must keep the historical unbounded fan-out"
        );
        assert_eq!(node_concurrency_limit(Some(1)), Some(1));
        assert_eq!(node_concurrency_limit(Some(8)), Some(8));
    }

    /// The bound reaches the executor `run_with_dag` actually builds.
    ///
    /// Review caught that `node_concurrency_limit` alone proves nothing about
    /// production: deleting the `with_max_concurrency` call left every test
    /// green, because a DAG executes identically whether it is unbounded or
    /// bounded above its node count. This asserts the wiring itself.
    ///
    /// Mutation that must turn this red: drop the `Some(n) =>` arm of
    /// `dag_executor_with_bound` so it always builds an unbounded executor.
    #[test]
    fn the_bound_reaches_the_executor_that_is_built() {
        struct NoopDispatcher;
        impl rocky_core::dag_executor::NodeDispatcher for NoopDispatcher {
            fn dispatch(
                &self,
                _id: &rocky_core::unified_dag::NodeId,
                _kind: rocky_core::unified_dag::NodeKind,
                _label: &str,
            ) -> Option<rocky_core::dag_executor::NodeFuture> {
                None
            }
        }

        assert_eq!(
            dag_executor_with_bound(NoopDispatcher, Some(3)).max_concurrency(),
            Some(3),
            "an explicit --parallel must reach the executor"
        );
        assert_eq!(
            dag_executor_with_bound(NoopDispatcher, Some(0)).max_concurrency(),
            Some(1),
            "--parallel 0 must reach it as 1, not as unbounded"
        );
        assert_eq!(
            dag_executor_with_bound(NoopDispatcher, None).max_concurrency(),
            None,
            "an absent --parallel must leave the executor unbounded"
        );
    }

    /// A stored plan's `--parallel` is replayed when it carries intent.
    ///
    /// `rocky plan`'s own `--parallel` is `default_value = "1"`, so a stored
    /// **1** cannot be told from a flag the planner never typed — bounding on
    /// it would serialize every plan whose author simply omitted it. Any other
    /// value can only have been typed, and discarding it ignores an intent the
    /// plan unambiguously records. Review caught the first revision discarding
    /// *all* stored values on the strength of the ambiguous one.
    ///
    /// Mutation that must turn this red: replay unconditionally
    /// (`Some(parallel)`), or discard unconditionally (`None`).
    #[test]
    fn a_planned_bound_is_replayed_unless_it_is_the_ambiguous_default() {
        use super::replayed_node_concurrency as replayed;

        assert_eq!(
            replayed(1),
            None,
            "a stored 1 is indistinguishable from an omitted flag and must not \
             silently serialize a plan whose author never asked"
        );
        assert_eq!(
            replayed(2),
            Some(2),
            "an unambiguous bound must be replayed"
        );
        assert_eq!(replayed(8), Some(8));
    }

    /// `--parallel 0` is one, never unbounded.
    ///
    /// `DagExecutor` turns the limit into a semaphore, and a zero-permit
    /// semaphore admits nobody — the run would hang rather than go fast. Of the
    /// two neighbouring readings, "no concurrency" is the safe one, and it is
    /// also what `--parallel 0` says.
    #[test]
    fn a_zero_parallel_is_serial_not_unbounded() {
        assert_eq!(node_concurrency_limit(Some(0)), Some(1));
    }

    /// The one config snapshot every [`run_with_dag`] caller must supply
    /// (#1289). Production callers get theirs from the apply gate; a test that
    /// is not exercising the gate loads it the same way `rocky run --dag`
    /// does. Tests that need to prove the snapshot is *honored* build it
    /// themselves and then mutate `rocky.toml` — see
    /// `a_stored_dag_plan_executes_the_gates_snapshot_not_a_reload`.
    fn dag_snapshot(config_path: &Path) -> std::sync::Arc<rocky_core::config::LoadedConfig> {
        std::sync::Arc::new(
            rocky_core::config::load_rocky_config_fingerprinted(config_path)
                .expect("test fixture config must load"),
        )
    }

    fn cell_i64(v: &serde_json::Value) -> i64 {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            .unwrap_or_else(|| panic!("expected integer cell, got {v:?}"))
    }

    /// Red-team (#1120, seed leg): a `Seed` node dispatch executes the
    /// dispatcher's CAPTURED config snapshot, not a fresh `rocky.toml` read.
    /// The drill: capture the snapshot (adapter → warehouse A), swap
    /// `rocky.toml` to point at warehouse B, then dispatch the seed node —
    /// the rows must land in A and B must never be created. Pre-fix,
    /// `run_seed` took the config PATH and reloaded it internally, so the
    /// warehouse-mutating seed node executed config B while the rest of the
    /// DAG ran A. (The signature change — `run_seed(&LoadedConfig, …)` —
    /// enforces "no config read" at compile time; this proves the dispatch
    /// threads the right instance.)
    #[tokio::test]
    async fn seed_dispatch_executes_the_captured_snapshot_not_a_reload() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("a")).unwrap();
        std::fs::create_dir_all(root.join("b")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        std::fs::write(
            root.join("seeds/countries.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/countries.toml"),
            "name = \"countries\"\n\n\
             [target]\n\
             catalog = \"wh\"\n\
             schema = \"seeds\"\n\
             table = \"countries\"\n",
        )
        .unwrap();

        // Both configs use the SAME catalog name (`wh` — the DuckDB file
        // stem), so the seed SQL is valid under either; only the physical
        // warehouse file differs. Whichever config executes decides where
        // the rows land.
        let config_path = root.join("rocky.toml");
        let db_a = root.join("a/wh.duckdb");
        let db_b = root.join("b/wh.duckdb");
        let config_for = |db: &std::path::Path| {
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n",
                db.display()
            )
        };
        std::fs::write(&config_path, config_for(&db_a)).unwrap();
        let loaded = Arc::new(
            rocky_core::config::load_rocky_config_fingerprinted(&config_path)
                .expect("load snapshot A"),
        );
        // The mid-DAG swap: after the capture, rocky.toml points at B.
        std::fs::write(&config_path, config_for(&db_b)).unwrap();

        let dispatcher = CliDispatcher {
            config_path: config_path.clone(),
            loaded,
            state_path: root.join(".rocky-state.redb"),
            seeds_dir: root.join("seeds"),
            node_pipelines: HashMap::new(),
            ephemeral_nodes: std::collections::HashSet::new(),
            seed_pipeline: None,
            seed_pipeline_refusal: None,
            partition_opts: PartitionRunOptions::default(),
            skip_opts: SkipRunOptions::default(),
            shadow_config: None,
            sub_runner: default_sub_runner(
                rocky_core::config::PrincipalRef::unnamed(),
                Arc::default(),
            ),
            state_turns: StateTurnstile::new(),
            cancel: super::DagCancel::default(),
        };
        let id = NodeId::new("seed", "countries");
        let fut = dispatcher
            .dispatch(&id, NodeKind::Seed, "countries")
            .expect("a seed node dispatches a future");
        fut.await.expect("seed node loads");

        assert!(
            !db_b.exists(),
            "the seed must never touch the swapped-in config's warehouse (B)"
        );
        let adapter = DuckDbWarehouseAdapter::open(&db_a).expect("warehouse A exists");
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT COUNT(*) FROM wh.seeds.countries")
            .unwrap();
        assert_eq!(
            cell_i64(&rows.rows[0][0]),
            2,
            "the seed's rows must land in the CAPTURED snapshot's warehouse (A)"
        );
    }

    /// End-to-end acceptance for B6: under `run --dag`, a `Seed` node loads its
    /// CSV (firing its pre/post hooks), and a model that reads the seed via SQL
    /// is ordered after it and materializes against the loaded data.
    #[tokio::test]
    async fn seed_node_loads_fires_hooks_and_dependent_model_materializes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();

        let db_path = root.join("proj.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();

        std::fs::write(
            root.join("seeds/countries.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();
        // `post_hook` materializes a marker only reachable if the hook fired
        // after the load; `pre_hook` writes a marker before the load. Both
        // prove the seed's hooks ran under the DAG path.
        std::fs::write(
            root.join("seeds/countries.toml"),
            "name = \"countries\"\n\
             pre_hook = [\"CREATE TABLE proj.pre_marker AS SELECT 1 AS fired\"]\n\
             post_hook = [\"CREATE TABLE proj.seeds.post_marker AS SELECT COUNT(*) AS n FROM proj.seeds.countries\"]\n\n\
             [target]\n\
             catalog = \"proj\"\n\
             schema = \"seeds\"\n\
             table = \"countries\"\n",
        )
        .unwrap();

        // Model reads the seed via SQL (no explicit `depends_on`, which the
        // compiler would reject for a non-model). `run_with_dag` infers the
        // seed→model edge from this `FROM` reference.
        std::fs::write(
            root.join("models/dim_country.sql"),
            "SELECT code, name FROM proj.seeds.countries\n",
        )
        .unwrap();
        std::fs::write(
            root.join("models/dim_country.toml"),
            "name = \"dim_country\"\n\n\
             [target]\n\
             catalog = \"proj\"\n\
             schema = \"silver\"\n\
             table = \"dim_country\"\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let state_path = root.join(".rocky-state.redb");
        run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("run --dag should succeed");

        // Open the resulting database and assert all three conditions.
        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();

        // (1) Seed loaded its 2 data rows.
        let seed_rows = guard
            .execute_sql("SELECT COUNT(*) FROM proj.seeds.countries")
            .unwrap();
        assert_eq!(cell_i64(&seed_rows.rows[0][0]), 2, "seed rows");

        // (2) Pre and post hooks both fired.
        let pre = guard
            .execute_sql("SELECT fired FROM proj.pre_marker")
            .unwrap();
        assert_eq!(cell_i64(&pre.rows[0][0]), 1, "pre_hook marker");
        let post = guard
            .execute_sql("SELECT n FROM proj.seeds.post_marker")
            .unwrap();
        assert_eq!(cell_i64(&post.rows[0][0]), 2, "post_hook marker");

        // (3) The dependent model materialized against the seed's rows. If the
        // seed had not run first, its `FROM` would have failed — so a populated
        // table also proves the inferred seed→model ordering.
        let model_rows = guard
            .execute_sql("SELECT COUNT(*) FROM proj.silver.dim_country")
            .unwrap();
        assert_eq!(cell_i64(&model_rows.rows[0][0]), 2, "model rows");
    }

    /// #2138: a model whose `depends_on` names a seed must not fail its
    /// `--dag` sub-run.
    ///
    /// The graph orders `dim_country` after `seed:countries` from the
    /// `depends_on` alone — the model's SQL never reads the seed, so no
    /// physical or label edge exists. Before the fix the model's per-model
    /// sub-run compiled models only and refused `countries` as an unknown
    /// model, so the node failed and the DAG exited non-zero.
    #[tokio::test]
    async fn a_model_depending_on_a_seed_by_name_runs_under_dag() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        let db_path = root.join("proj.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();
        std::fs::write(root.join("seeds/countries.csv"), "code\nUS\nGB\n").unwrap();
        std::fs::write(
            root.join("seeds/countries.toml"),
            "name = \"countries\"\n\n[target]\ncatalog = \"proj\"\nschema = \"seeds\"\ntable = \"countries\"\n",
        )
        .unwrap();
        std::fs::write(root.join("models/stg.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            root.join("models/stg.toml"),
            "name = \"stg\"\ndepends_on = [\"countries\"]\n\n\
             [target]\ncatalog = \"proj\"\nschema = \"silver\"\ntable = \"stg\"\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let cfg = dag_snapshot(&config_path);
        let planned = plan_runtime_dag(
            &config_path,
            &cfg.config,
            &rocky_core::run_vars::RunVars::new(),
        )
        .expect("graph builds");
        assert!(
            planned.runtime.dag.edges.iter().any(|e| {
                e.from == NodeId::new("seed", "countries")
                    && e.to == NodeId::new("transformation", "stg")
            }),
            "the declared depends_on orders the model after the seed"
        );
        assert_eq!(
            dag_external_dependencies(&planned.runtime.dag),
            std::collections::BTreeSet::from(["countries".to_string()])
        );

        run_with_dag(
            &config_path,
            cfg,
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("a depends_on naming a seed must not fail the model's sub-run");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT COUNT(*) FROM proj.silver.stg")
            .unwrap();
        assert_eq!(cell_i64(&rows.rows[0][0]), 1, "the model materialized");
    }

    /// #2138 negative control: only names the graph resolved to a seed or
    /// load are accepted. A misspelled `depends_on` is still an unknown
    /// dependency — the model's node fails and the DAG run fails.
    #[tokio::test]
    async fn a_misspelled_depends_on_still_fails_under_dag() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        let db_path = root.join("proj.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.silver]\ntype = \"transformation\"\n\n\
                 [pipeline.silver.target]\nadapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\nauto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();
        std::fs::write(root.join("seeds/countries.csv"), "code\nUS\n").unwrap();
        std::fs::write(
            root.join("seeds/countries.toml"),
            "name = \"countries\"\n\n[target]\ncatalog = \"proj\"\nschema = \"seeds\"\ntable = \"countries\"\n",
        )
        .unwrap();
        std::fs::write(root.join("models/stg.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            root.join("models/stg.toml"),
            "name = \"stg\"\ndepends_on = [\"countires\"]\n\n\
             [target]\ncatalog = \"proj\"\nschema = \"silver\"\ntable = \"stg\"\n",
        )
        .unwrap();
        let config_path = root.join("rocky.toml");
        let err = run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect_err("a misspelled depends_on must still fail");
        assert!(format!("{err:#}").contains("failed node"), "{err:#}");
    }

    /// #2018: `rocky run --dag` must load a seed on a project with MORE THAN
    /// ONE pipeline, not refuse with "multiple pipelines defined".
    ///
    /// Pre-fix, the `Seed` dispatch arm called `run_seed` with a hardcoded
    /// `None` pipeline; `run_seed`'s `resolve_pipeline(None)` refuses unless
    /// the project has exactly one pipeline — which this fixture, by design
    /// (a replication pipeline `ingest` plus a transformation pipeline
    /// `transform` depending on it), does not. The seed node then FAILED and
    /// its dependent model was skipped as an upstream failure.
    ///
    /// Non-vacuous: `stg_orders` reads the table `ingest` replicates, so
    /// asserting its row count also proves `ingest` itself completed — a
    /// broken fix that leaves the seed unresolved would fail before this
    /// model ever ran, not vacuously pass it.
    #[tokio::test]
    async fn seed_loads_on_a_dag_with_more_than_one_pipeline() {
        use rocky_core::traits::WarehouseAdapter;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();

        let db_path = root.join("wh.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.ingest]\n\
                 type = \"replication\"\n\
                 strategy = \"full_refresh\"\n\n\
                 [pipeline.ingest.source.discovery]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.ingest.source.schema_pattern]\n\
                 prefix = \"raw__\"\n\
                 separator = \"__\"\n\
                 components = [\"source\"]\n\n\
                 [pipeline.ingest.target]\n\
                 adapter = \"local\"\n\
                 catalog_template = \"wh\"\n\
                 schema_template = \"staging__{{source}}\"\n\n\
                 [pipeline.ingest.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n\n\
                 [pipeline.transform]\n\
                 type = \"transformation\"\n\
                 depends_on = [\"ingest\"]\n\n\
                 [pipeline.transform.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.transform.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();

        // Pre-existing "source" data `ingest` replicates — the schema_pattern
        // above discovers it as source `shop`, table `orders_src`.
        {
            let seed_db = DuckDbWarehouseAdapter::open(&db_path).unwrap();
            seed_db
                .execute_statement("CREATE SCHEMA raw__shop")
                .await
                .unwrap();
            seed_db
                .execute_statement(
                    "CREATE TABLE raw__shop.orders_src AS SELECT 1 AS id, 100 AS amount",
                )
                .await
                .unwrap();
        }

        std::fs::write(
            root.join("seeds/orders.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/orders.toml"),
            "name = \"orders\"\n\n\
             [target]\n\
             catalog = \"wh\"\n\
             schema = \"seeds\"\n\
             table = \"orders\"\n",
        )
        .unwrap();

        // Reads BOTH the table `ingest` replicates and the seed's own
        // table — no explicit `depends_on` (a seed is not a model the
        // compiler's semantic graph knows about); `run_with_dag`'s SQL
        // `FROM`-reference inference orders this model after both, mirroring
        // the issue's repro where the seed's own failure skipped this node
        // as an upstream failure.
        std::fs::write(
            root.join("models/stg_orders.sql"),
            "SELECT o.id, o.amount, s.code \
             FROM wh.staging__shop.orders_src o, wh.seeds.orders s\n",
        )
        .unwrap();
        std::fs::write(
            root.join("models/stg_orders.toml"),
            "name = \"stg_orders\"\n\n\
             [target]\n\
             catalog = \"wh\"\n\
             schema = \"silver\"\n\
             table = \"stg_orders\"\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let state_path = root.join(".rocky-state.redb");
        run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("run --dag must complete the seed node on a multi-pipeline project");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();

        let seed_rows = guard
            .execute_sql("SELECT COUNT(*) FROM wh.seeds.orders")
            .unwrap();
        assert_eq!(
            cell_i64(&seed_rows.rows[0][0]),
            2,
            "seed node completed, not FAILED"
        );

        // The dependent model is not skipped: it materializes against the
        // table `ingest` replicated.
        let model_rows = guard
            .execute_sql("SELECT COUNT(*) FROM wh.silver.stg_orders")
            .unwrap();
        assert_eq!(
            cell_i64(&model_rows.rows[0][0]),
            2,
            "downstream model must not be skipped (1 replicated row x 2 seed rows)"
        );
    }

    /// #2018: a seed on a multi-pipeline project, all sharing ONE warehouse
    /// adapter, refreshes a STALE same-named table rather than leaving it
    /// (or writing beside it).
    ///
    /// `ingest` (replication) and `transform` (transformation, reading the
    /// seed) both point at the SAME DuckDB file — the only shape
    /// `sole_adapter_pipeline` ever resolves without refusing. Non-vacuous:
    /// the seed's own target table is seeded with a sentinel row
    /// (`code = "STALE"`) before the run. Asserting the model output holds
    /// the FRESH seed rows, not the sentinel, proves the seed node actually
    /// ran (a node that dispatched but silently no-opped, or that raced the
    /// model instead of ordering before it, would still leave the sentinel
    /// visible).
    #[tokio::test]
    async fn seed_refreshes_a_stale_table_when_all_pipelines_share_one_adapter() {
        use rocky_core::traits::WarehouseAdapter;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();

        let db_path = root.join("wh.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.ingest]\n\
                 type = \"replication\"\n\
                 strategy = \"full_refresh\"\n\n\
                 [pipeline.ingest.source.discovery]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.ingest.source.schema_pattern]\n\
                 prefix = \"raw__\"\n\
                 separator = \"__\"\n\
                 components = [\"source\"]\n\n\
                 [pipeline.ingest.target]\n\
                 adapter = \"local\"\n\
                 catalog_template = \"wh\"\n\
                 schema_template = \"staging__{{source}}\"\n\n\
                 [pipeline.ingest.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n\n\
                 [pipeline.transform]\n\
                 type = \"transformation\"\n\
                 depends_on = [\"ingest\"]\n\n\
                 [pipeline.transform.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.transform.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();

        // Minimal source data so `ingest` has something to replicate;
        // irrelevant to what this test pins beyond letting the DAG complete
        // cleanly.
        {
            let source_db = DuckDbWarehouseAdapter::open(&db_path).unwrap();
            source_db
                .execute_statement("CREATE SCHEMA raw__shop")
                .await
                .unwrap();
            source_db
                .execute_statement("CREATE TABLE raw__shop.orders_src AS SELECT 1 AS id")
                .await
                .unwrap();

            // A STALE same-named seed table, as if left by an earlier run.
            source_db
                .execute_statement("CREATE SCHEMA wh.seeds")
                .await
                .unwrap();
            source_db
                .execute_statement(
                    "CREATE TABLE wh.seeds.orders AS SELECT 'STALE' AS code, 'stale row' AS name",
                )
                .await
                .unwrap();
        }

        std::fs::write(
            root.join("seeds/orders.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/orders.toml"),
            "name = \"orders\"\n\n\
             [target]\n\
             catalog = \"wh\"\n\
             schema = \"seeds\"\n\
             table = \"orders\"\n",
        )
        .unwrap();

        // Reads the seed directly (no explicit `depends_on`; the SQL `FROM`
        // reference is inferred) — the freshness of THIS read is what the
        // test proves.
        std::fs::write(
            root.join("models/stg_orders.sql"),
            "SELECT code, name FROM wh.seeds.orders\n",
        )
        .unwrap();
        std::fs::write(
            root.join("models/stg_orders.toml"),
            "name = \"stg_orders\"\n\n\
             [target]\n\
             catalog = \"wh\"\n\
             schema = \"silver\"\n\
             table = \"stg_orders\"\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let state_path = root.join(".rocky-state.redb");
        run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("run --dag should complete the seed and its downstream model");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let model_rows = guard
            .execute_sql("SELECT code FROM wh.silver.stg_orders ORDER BY code")
            .unwrap();
        let codes: Vec<String> = model_rows
            .rows
            .iter()
            .map(|r| r[0].as_str().unwrap_or_default().to_string())
            .collect();
        assert_eq!(
            codes,
            vec!["GB".to_string(), "US".to_string()],
            "the model must read the FRESH seed rows, not the stale sentinel"
        );
    }

    /// #2018: a project whose pipelines use DIFFERENT warehouse adapters has
    /// no single correct answer for which one a seed belongs to, and
    /// `--dag` must refuse rather than guess — naming the adapter
    /// disagreement, not a generic failure.
    ///
    /// Two independent red-team passes each found a way an earlier, more
    /// capable resolution rule (the project's sole replication pipeline;
    /// then a downstream consumer's own SQL, checked against the seed's
    /// resolved target) could still route a multi-adapter project's seed to
    /// the wrong warehouse. `sole_adapter_pipeline` only ever resolves when
    /// every pipeline shares one adapter — on two DIFFERENT adapters it has
    /// no candidate to offer at all, so the failure class cannot occur
    /// here.
    ///
    /// Dispatches the `Seed` node directly (the same pattern
    /// `seed_dispatch_executes_the_captured_snapshot_not_a_reload` uses)
    /// rather than through `run_with_dag`, whose only externally visible
    /// error is the generic "DAG execution had N failed node(s)" — direct
    /// dispatch is the one path that returns the actual per-node message
    /// text `CliDispatcher::dispatch`'s `Seed` arm builds, which is what
    /// this test pins.
    ///
    /// Non-vacuous: asserts the message names the adapter disagreement AND
    /// that the seed's target table was created on NEITHER adapter.
    /// `AdapterRegistry::from_config` (inside `run_seed`) DOES open both
    /// DuckDB files as a side effect of registry construction — the refusal
    /// happens after that, before any WRITE, which is why the assertion
    /// checks for the seed's table specifically rather than for the files'
    /// existence.
    #[tokio::test]
    async fn seed_refuses_when_the_projects_pipelines_use_different_adapters() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("a")).unwrap();
        std::fs::create_dir_all(root.join("b")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();

        let db_a = root.join("a/wh.duckdb");
        let db_b = root.join("b/wh.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.a]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [adapter.b]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.alpha]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.alpha.target]\n\
                 adapter = \"a\"\n\n\
                 [pipeline.beta]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.beta.target]\n\
                 adapter = \"b\"\n",
                db_a.display(),
                db_b.display()
            ),
        )
        .unwrap();

        std::fs::write(
            root.join("seeds/orders.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/orders.toml"),
            "name = \"orders\"\n\n\
             [target]\n\
             catalog = \"wh\"\n\
             schema = \"seeds\"\n\
             table = \"orders\"\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let loaded = dag_snapshot(&config_path);
        let refusal = sole_adapter_pipeline(&loaded.config, &[])
            .expect_err("two different adapters must not resolve");
        assert_eq!(refusal, SeedPipelineRefusal::AdapterMismatch);

        let dispatcher = CliDispatcher {
            config_path: config_path.clone(),
            loaded,
            state_path: root.join(".rocky-state.redb"),
            seeds_dir: root.join("seeds"),
            node_pipelines: HashMap::new(),
            ephemeral_nodes: std::collections::HashSet::new(),
            seed_pipeline: None,
            seed_pipeline_refusal: Some(refusal),
            partition_opts: PartitionRunOptions::default(),
            skip_opts: SkipRunOptions::default(),
            shadow_config: None,
            sub_runner: default_sub_runner(
                rocky_core::config::PrincipalRef::unnamed(),
                Arc::default(),
            ),
            state_turns: StateTurnstile::new(),
            cancel: super::DagCancel::default(),
        };
        let id = NodeId::new("seed", "orders");
        let fut = dispatcher
            .dispatch(&id, NodeKind::Seed, "orders")
            .expect("a seed node dispatches a future");
        let err = fut.await.expect_err("must refuse, not guess");
        assert!(
            err.contains("cannot pick a warehouse adapter"),
            "unexpected error: {err}"
        );

        for db in [&db_a, &db_b] {
            let adapter = DuckDbWarehouseAdapter::open(db).unwrap();
            let conn = adapter.shared_connector();
            let guard = conn.lock().unwrap();
            assert!(
                guard.execute_sql("SELECT * FROM wh.seeds.orders").is_err(),
                "the seed must not have been written to {db:?} — the refusal must \
                 happen before any write"
            );
        }
    }

    /// #2018 round 3: two replication pipelines sharing ONE warehouse
    /// adapter, but with DIFFERENT fixed `catalog_template`s, must not let
    /// a seed with no explicit sidecar `[target].catalog` silently pick
    /// whichever one happens to be preferred.
    ///
    /// `run_seed`'s `default_catalog` (`commands/seed.rs`,
    /// `default_seed_catalog`) is not purely a function of the ADAPTER —
    /// for a seed missing its own catalog, it reads the CHOSEN pipeline's
    /// replication `catalog_template`. Resolving purely on adapter
    /// agreement (condition 1 of `sole_adapter_pipeline` alone) would have
    /// silently picked `ingest_x`'s or `ingest_y`'s catalog depending only
    /// on which sorts first, with no way for an operator to tell which one
    /// "won".
    #[tokio::test]
    async fn seed_refuses_when_replication_pipelines_disagree_on_default_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("seeds")).unwrap();

        let db_path = root.join("wh.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.ingest_x]\n\
                 type = \"replication\"\n\
                 strategy = \"full_refresh\"\n\n\
                 [pipeline.ingest_x.source.discovery]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.ingest_x.source.schema_pattern]\n\
                 prefix = \"raw_x__\"\n\
                 separator = \"__\"\n\
                 components = [\"source\"]\n\n\
                 [pipeline.ingest_x.target]\n\
                 adapter = \"local\"\n\
                 catalog_template = \"catx\"\n\
                 schema_template = \"staging__{{source}}\"\n\n\
                 [pipeline.ingest_y]\n\
                 type = \"replication\"\n\
                 strategy = \"full_refresh\"\n\n\
                 [pipeline.ingest_y.source.discovery]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.ingest_y.source.schema_pattern]\n\
                 prefix = \"raw_y__\"\n\
                 separator = \"__\"\n\
                 components = [\"source\"]\n\n\
                 [pipeline.ingest_y.target]\n\
                 adapter = \"local\"\n\
                 catalog_template = \"caty\"\n\
                 schema_template = \"staging__{{source}}\"\n",
                db_path.display()
            ),
        )
        .unwrap();

        // No explicit `[target]` at all — the seed's default catalog is
        // exactly what's ambiguous here.
        std::fs::write(
            root.join("seeds/orders.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();
        std::fs::write(root.join("seeds/orders.toml"), "name = \"orders\"\n").unwrap();

        let config_path = root.join("rocky.toml");
        let loaded = dag_snapshot(&config_path);
        let seeds = rocky_core::seeds::discover_seeds(&root.join("seeds")).unwrap();
        let refusal = sole_adapter_pipeline(&loaded.config, &seeds)
            .expect_err("disagreeing replication catalogs must not resolve");
        assert_eq!(refusal, SeedPipelineRefusal::CatalogMismatch);

        let dispatcher = CliDispatcher {
            config_path: config_path.clone(),
            loaded,
            state_path: root.join(".rocky-state.redb"),
            seeds_dir: root.join("seeds"),
            node_pipelines: HashMap::new(),
            ephemeral_nodes: std::collections::HashSet::new(),
            seed_pipeline: None,
            seed_pipeline_refusal: Some(refusal),
            partition_opts: PartitionRunOptions::default(),
            skip_opts: SkipRunOptions::default(),
            shadow_config: None,
            sub_runner: default_sub_runner(
                rocky_core::config::PrincipalRef::unnamed(),
                Arc::default(),
            ),
            state_turns: StateTurnstile::new(),
            cancel: super::DagCancel::default(),
        };
        let id = NodeId::new("seed", "orders");
        let fut = dispatcher
            .dispatch(&id, NodeKind::Seed, "orders")
            .expect("a seed node dispatches a future");
        let err = fut.await.expect_err("must refuse, not guess");
        assert!(
            err.contains("cannot pick a default catalog"),
            "unexpected error: {err}"
        );
    }

    /// #2018 round 3: the "prefer a replication pipeline" tie-break in
    /// `sole_adapter_pipeline` is observable — it decides a catalog-less
    /// seed's default catalog — and must not be an accident of iteration
    /// order.
    ///
    /// `zzz_ingest` (replication) sorts AFTER `aaa_transform`
    /// (transformation) by name, so an unpinned "first pipeline by name"
    /// rule would pick `aaa_transform` and default the seed to catalog
    /// `"main"`. Asserts the seed instead lands in `wh` — `zzz_ingest`'s
    /// `catalog_template` — proving the replication preference, not
    /// iteration order, decided it.
    ///
    /// Mutation-checked: dropping the `.find(is_replication)` preference
    /// (falling straight to `.next()`) turns this red — the seed lands in
    /// `main.seeds.orders` instead of `wh.seeds.orders`.
    #[tokio::test]
    async fn seed_without_a_catalog_prefers_the_replication_pipelines_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();

        let db_path = root.join("wh.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.aaa_transform]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.aaa_transform.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.zzz_ingest]\n\
                 type = \"replication\"\n\
                 strategy = \"full_refresh\"\n\n\
                 [pipeline.zzz_ingest.source.discovery]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.zzz_ingest.source.schema_pattern]\n\
                 prefix = \"raw__\"\n\
                 separator = \"__\"\n\
                 components = [\"source\"]\n\n\
                 [pipeline.zzz_ingest.target]\n\
                 adapter = \"local\"\n\
                 catalog_template = \"wh\"\n\
                 schema_template = \"staging__{{source}}\"\n\n\
                 [pipeline.zzz_ingest.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();

        // No explicit `[target]` — the seed's landing catalog is exactly
        // what this test pins.
        std::fs::write(
            root.join("seeds/orders.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();
        std::fs::write(root.join("seeds/orders.toml"), "name = \"orders\"\n").unwrap();

        let config_path = root.join("rocky.toml");
        run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("run --dag should resolve the replication pipeline's catalog");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT COUNT(*) FROM wh.seeds.orders")
            .unwrap();
        assert_eq!(
            cell_i64(&rows.rows[0][0]),
            2,
            "the seed must land in the replication pipeline's catalog (wh), \
             not \"main\" — proving the replication preference decided it, \
             not alphabetical iteration order"
        );
    }

    /// #1272 sentinel: `rocky run --dag --shadow` must not touch a production
    /// seed table.
    ///
    /// A seed node dispatches to `run_seed`, which DROPs and repopulates the
    /// seed's CONFIGURED target and accepts no shadow config — so before the
    /// refusal, a shadow DAG isolated the models and destroyed the seed tables
    /// beside them, exit 0.
    ///
    /// Non-vacuous by construction, and deliberately NOT resting on the error
    /// string: the CSV grows to three rows between the two runs, so a seed node
    /// that executed would leave three rows behind. Asserting the production
    /// table still holds the original two proves the seed did not run, rather
    /// than proving an error was formatted. Deleting the refusal makes the row
    /// count 3 and fails it.
    #[tokio::test]
    async fn shadow_dag_refuses_seeds_and_leaves_the_production_seed_table_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("seeds")).unwrap();

        let db_path = root.join("proj.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\
                 allow_empty_models = true\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/countries.toml"),
            "name = \"countries\"\n\n\
             [target]\n\
             catalog = \"proj\"\n\
             schema = \"seeds\"\n\
             table = \"countries\"\n",
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/countries.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let state_path = root.join(".rocky-state.redb");

        // Establish the production seed table: two rows.
        run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("the non-shadow DAG seeds production");

        // Grow the CSV. A seed node that runs now would leave three rows.
        std::fs::write(
            root.join("seeds/countries.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\nFR,France\n",
        )
        .unwrap();

        let shadow_config = rocky_core::shadow::ShadowConfig {
            suffix: "_rocky_shadow".to_string(),
            schema_override: None,
            cleanup_after: false,
            branch: None,
        };
        let err = run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            Some(&shadow_config),
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect_err("a shadow DAG containing a seed must be refused");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("--shadow / --branch is not supported by `rocky run --dag`"),
            "the DAG refuses shadow before executing anything: {msg}"
        );

        // The sentinel: production still holds the ORIGINAL two rows, so the
        // seed node never executed.
        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT COUNT(*) FROM proj.seeds.countries")
            .unwrap();
        assert_eq!(
            cell_i64(&rows.rows[0][0]),
            2,
            "the shadow run must not have repopulated the production seed table"
        );
    }

    /// #1272: `rocky run --dag --shadow` must refuse rather than build a
    /// downstream shadow table from PRODUCTION data.
    ///
    /// This is the measurement that decided the refusal. `b` reads `a`; the DAG
    /// dispatches each as its own one-model sub-run, so `apply_shadow_rewrite`
    /// sees a single routed model and its rename set — every OTHER routed model
    /// — is empty. Nothing in `b`'s SQL is rewritten.
    ///
    /// Before the refusal this test recorded, with `a` changed to emit 2:
    ///   proj.silver.a = 1, proj.silver.b = 1        (production, untouched)
    ///   proj.silver.a_shadow = 2                    (isolated correctly)
    ///   proj.silver.b_shadow = 1                    <-- read PRODUCTION a
    /// and `run_with_dag` returned Ok. A false green: the operator compares
    /// shadow against production and sees an agreement the run never
    /// established.
    ///
    /// The assertion is on the ABSENCE of the shadow tables, not on the error
    /// text, so it fails if the refusal is ever lifted without the routing
    /// landing first — `b_shadow` reappearing with the stale value 1 is exactly
    /// the defect.
    #[tokio::test]
    async fn shadow_dag_refuses_rather_than_build_a_downstream_from_production() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        let db_path = root.join("proj.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.silver]\ntype = \"transformation\"\n\n\
                 [pipeline.silver.target]\nadapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\nauto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();
        std::fs::write(root.join("models/a.sql"), "SELECT 1 AS v\n").unwrap();
        std::fs::write(
            root.join("models/a.toml"),
            "name = \"a\"\n\n[target]\ncatalog = \"proj\"\nschema = \"silver\"\ntable = \"a\"\n",
        )
        .unwrap();
        std::fs::write(root.join("models/b.sql"), "SELECT v FROM proj.silver.a\n").unwrap();
        std::fs::write(
            root.join("models/b.toml"),
            "name = \"b\"\n\n[target]\ncatalog = \"proj\"\nschema = \"silver\"\ntable = \"b\"\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let state_path = root.join(".rocky-state.redb");
        run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("the non-shadow DAG builds production");

        // Divergence: an isolated run would have to compute 2 all the way
        // through, so a downstream holding 1 proves it read production.
        std::fs::write(root.join("models/a.sql"), "SELECT 2 AS v\n").unwrap();

        let shadow_config = rocky_core::shadow::ShadowConfig {
            suffix: "_shadow".to_string(),
            schema_override: None,
            cleanup_after: false,
            branch: None,
        };
        run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            Some(&shadow_config),
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect_err("a shadow DAG must be refused, not silently mis-isolated");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        for table in ["proj.silver.a_shadow", "proj.silver.b_shadow"] {
            assert!(
                guard
                    .execute_sql(&format!("SELECT v FROM {table}"))
                    .is_err(),
                "{table} must not exist: the refusal fires before the executor runs"
            );
        }
        // Production is untouched by the refused run.
        let prod_b = guard.execute_sql("SELECT v FROM proj.silver.b").unwrap();
        assert_eq!(cell_i64(&prod_b.rows[0][0]), 1, "production b untouched");
    }

    #[tokio::test]
    async fn historical_partition_selection_reaches_dag_model_sub_run() {
        use rocky_core::traits::WarehouseAdapter;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models).unwrap();

        let db_path = root.join("proj.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();
        std::fs::write(
            models.join("daily_orders.sql"),
            "SELECT CAST(order_at AS DATE) AS order_date, COUNT(*) AS order_count \
             FROM raw__orders.orders \
             WHERE order_at >= @start_date AND order_at < @end_date \
             GROUP BY 1\n",
        )
        .unwrap();
        std::fs::write(
            models.join("daily_orders.toml"),
            "depends_on = []\n\n\
             [[sources]]\ncatalog = \"\"\nschema = \"raw__orders\"\ntable = \"orders\"\n\n\
             [strategy]\ntype = \"time_interval\"\ntime_column = \"order_date\"\n\
             granularity = \"day\"\nfirst_partition = \"2020-01-01\"\nlookback = 0\n\n\
             [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"daily_orders\"\n",
        )
        .unwrap();

        {
            let seed = DuckDbWarehouseAdapter::open(&db_path).unwrap();
            seed.execute_statement("CREATE SCHEMA raw__orders")
                .await
                .unwrap();
            seed.execute_statement(
                "CREATE TABLE raw__orders.orders AS \
                 SELECT TIMESTAMP '2020-01-01 12:00:00' AS order_at",
            )
            .await
            .unwrap();
        }

        let partition_opts = PartitionRunOptions {
            partition: Some("2020-01-01".into()),
            parallel: 1,
            ..Default::default()
        };
        run_with_dag(
            &root.join("rocky.toml"),
            dag_snapshot(&root.join("rocky.toml")),
            &root.join(".rocky-state.redb"),
            false,
            &partition_opts,
            &SkipRunOptions::default(),
            None,
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("historical DAG partition run should succeed");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql(
                "SELECT CAST(order_date AS VARCHAR), order_count \
                 FROM proj.marts.daily_orders",
            )
            .unwrap();
        assert_eq!(rows.rows.len(), 1, "the requested partition materializes");
        assert_eq!(rows.rows[0][0].as_str(), Some("2020-01-01"));
        assert_eq!(cell_i64(&rows.rows[0][1]), 1);
    }

    /// 🔴 #1261 regression, CLI seam: a project with TWO transformation
    /// pipelines, each with its own models directory, must build and execute.
    ///
    /// The `unified_dag` unit tests own the graph shape; this owns the wiring
    /// that feeds it — `load_transformation_models` keying models by the
    /// pipeline whose configured directory they came from. Pre-fix this project
    /// could not run at all: every model got a node under both pipelines and the
    /// DAG failed with `circular dependency detected involving: [...]` before
    /// executing anything.
    ///
    /// Non-vacuous: it asserts BOTH targets materialize, so collapsing the
    /// attribution back to one flat list fails at DAG build, and mis-attributing
    /// a model to the wrong pipeline fails at execution (the sub-run is scoped
    /// to its pipeline, which would not find the model).
    /// Nested roots reach ONE file through two pipelines — that is a shared
    /// claim, not a duplicate name, and must be reported as such.
    ///
    /// `alpha = "transforms/**"` and `beta = "transforms/staging/**"`: the
    /// one-level loader returns `transforms/staging/orders` for BOTH. Keying the
    /// duplicate check on each pipeline's base directory saw two different bases
    /// and reported "declared in both <path> and <same path>" — naming one file
    /// twice and never reaching the error that can name `alpha` and `beta`.
    /// Keying on the resolved file instead makes the two cases distinguishable.
    #[test]
    fn nested_pipeline_roots_reaching_one_file_report_the_shared_claim() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("transforms/staging")).unwrap();
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter]\ntype = \"duckdb\"\npath = \"p.duckdb\"\n\n\
             [pipeline.alpha]\ntype = \"transformation\"\nmodels = \"transforms/**\"\n\n\
             [pipeline.alpha.target]\nadapter = \"default\"\n\n\
             [pipeline.beta]\ntype = \"transformation\"\nmodels = \"transforms/staging/**\"\n\n\
             [pipeline.beta.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        std::fs::write(
            root.join("transforms/staging/orders.sql"),
            "SELECT 1 AS id\n",
        )
        .unwrap();
        std::fs::write(
            root.join("transforms/staging/orders.toml"),
            "depends_on = []\n\n[target]\ncatalog = \"p\"\nschema = \"s\"\ntable = \"orders\"\n",
        )
        .unwrap();

        let config_path = root.join("rocky.toml");
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        // Loading must SUCCEED — one file reached twice is not a duplicate name.
        let by_pipeline = load_transformation_models(&config_path, &cfg)
            .expect("one file reached through two roots is not a duplicate name")
            .by_pipeline;

        // ...and the shared claim is then reported by the DAG, which can name
        // the pipelines.
        let err = rocky_core::unified_dag::build_unified_dag(&cfg, &by_pipeline, &[])
            .expect_err("two pipelines claiming one model must be refused");
        let msg = err.to_string();
        assert!(msg.contains("alpha") && msg.contains("beta"), "got: {msg}");
        assert!(
            !msg.contains("duplicate model name"),
            "must not be reported as a duplicate name: {msg}"
        );
    }

    /// Guards the seam that per-pipeline attribution nearly broke: a duplicate
    /// model name inside ONE pipeline's tree.
    ///
    /// The loader reads a base directory plus one level below it, so a single
    /// pipeline can reach `orders` at both `transforms/orders` and
    /// `transforms/staging/orders`. Keying the duplicate check on the resolved
    /// DIRECTORY — needed so two pipelines sharing a directory reach
    /// `build_unified_dag`, which names them — silently let that through,
    /// because both copies resolve to the same directory. The check is per
    /// pipeline as well as across directories.
    #[test]
    fn a_duplicate_name_inside_one_pipelines_tree_is_still_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("transforms/staging")).unwrap();
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter]\ntype = \"duckdb\"\npath = \"p.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\nmodels = \"transforms/**\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        for sub in ["transforms", "transforms/staging"] {
            std::fs::write(root.join(sub).join("orders.sql"), "SELECT 1 AS id\n").unwrap();
            std::fs::write(
                root.join(sub).join("orders.toml"),
                "depends_on = []\n\n[target]\ncatalog = \"p\"\nschema = \"s\"\ntable = \"orders\"\n",
            )
            .unwrap();
        }

        let cfg = rocky_core::config::load_rocky_config(&root.join("rocky.toml")).unwrap();
        let err = load_transformation_models(&root.join("rocky.toml"), &cfg)
            .expect_err("one pipeline reaching the same model name twice must fail");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("duplicate model name 'orders'"),
            "must name the model, got: {msg}"
        );
    }

    #[tokio::test]
    async fn two_transformation_pipelines_with_distinct_model_dirs_both_execute() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models/silver")).unwrap();
        std::fs::create_dir_all(root.join("models/gold")).unwrap();
        let db_path = root.join("proj.duckdb");

        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\
                 models = \"models/silver/**\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n\n\
                 [pipeline.gold]\n\
                 type = \"transformation\"\n\
                 models = \"models/gold/**\"\n\
                 depends_on = [\"silver\"]\n\n\
                 [pipeline.gold.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.gold.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();

        std::fs::write(root.join("models/silver/stg.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            root.join("models/silver/stg.toml"),
            "depends_on = []\n\n[target]\ncatalog = \"proj\"\nschema = \"s\"\ntable = \"stg\"\n",
        )
        .unwrap();
        std::fs::write(root.join("models/gold/fct.sql"), "SELECT 2 AS id\n").unwrap();
        std::fs::write(
            root.join("models/gold/fct.toml"),
            "depends_on = []\n\n[target]\ncatalog = \"proj\"\nschema = \"g\"\ntable = \"fct\"\n",
        )
        .unwrap();

        run_with_dag(
            &root.join("rocky.toml"),
            dag_snapshot(&root.join("rocky.toml")),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &SkipRunOptions::default(),
            None,
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("a two-transformation-pipeline DAG must build and run");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        for (table, expected) in [("proj.s.stg", 1i64), ("proj.g.fct", 2i64)] {
            let rows = guard
                .execute_sql(&format!("SELECT id FROM {table}"))
                .unwrap_or_else(|e| panic!("{table} should have materialized: {e}"));
            assert_eq!(rows.rows.len(), 1, "{table} row count");
            assert_eq!(cell_i64(&rows.rows[0][0]), expected, "{table} value");
        }
    }

    #[tokio::test]
    async fn transformation_nodes_execute_only_their_model() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models).unwrap();

        let db_path = root.join("proj.duckdb");
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();

        std::fs::write(
            models.join("a.sql"),
            "SELECT id, ts FROM (SELECT 1 AS id, TIMESTAMP '2026-01-01 00:00:00' AS ts) AS source WHERE ts >= @start_date AND ts < @end_date\n",
        )
        .unwrap();
        std::fs::write(
            models.join("a.toml"),
            "name = \"a\"\n\n\
             [strategy]\n\
             type = \"microbatch\"\n\
             timestamp_column = \"ts\"\n\
             granularity = \"hour\"\n\n\
             [target]\n\
             catalog = \"proj\"\n\
             schema = \"silver\"\n\
             table = \"a\"\n",
        )
        .unwrap();

        std::fs::write(
            models.join("b.sql"),
            "SELECT id, ts FROM proj.silver.a WHERE ts >= @start_date AND ts < @end_date\n",
        )
        .unwrap();
        std::fs::write(
            models.join("b.toml"),
            "name = \"b\"\n\
             depends_on = [\"a\"]\n\n\
             [strategy]\n\
             type = \"microbatch\"\n\
             timestamp_column = \"ts\"\n\
             granularity = \"hour\"\n\n\
             [target]\n\
             catalog = \"proj\"\n\
             schema = \"silver\"\n\
             table = \"b\"\n",
        )
        .unwrap();

        run_with_dag(
            &root.join("rocky.toml"),
            dag_snapshot(&root.join("rocky.toml")),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions {
                partition: Some("2026-01-01T00".into()),
                ..Default::default()
            },
            &crate::commands::run::SkipRunOptions::default(),
            None,
            // Unbounded node fan-out: these tests predate `--parallel`
            // bounding it and do not exercise concurrency (#1288).
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("run --dag should succeed");

        let adapter = DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        for table in ["a", "b"] {
            let rows = guard
                .execute_sql(&format!("SELECT COUNT(*) FROM proj.silver.{table}"))
                .unwrap();
            assert_eq!(
                cell_i64(&rows.rows[0][0]),
                1,
                "{table} must materialize exactly once"
            );
        }
    }

    // -----------------------------------------------------------------------
    // The graph `--dag` schedules from (#1629). These drive `plan_runtime_dag`
    // — the function `run_with_dag` calls — over a project on disk, so model
    // loading, seed discovery, each adapter's established catalog and the
    // inference passes are the production ones.
    // -----------------------------------------------------------------------

    /// One model of a fixture project: `(name, catalog, schema, table, sql)`.
    type FixtureModel<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str);

    /// Write a DuckDB project: `rocky.toml` = the `local` adapter (a file
    /// named `db.duckdb`, so the catalog DuckDB gives it is `db`) plus
    /// `pipelines`, and one sidecar pair per model under `models/`.
    fn write_fixture_project(root: &Path, pipelines: &str, models: &[FixtureModel<'_>]) {
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n{pipelines}",
                root.join("db.duckdb").display()
            ),
        )
        .unwrap();
        for (name, catalog, schema, table, sql) in models {
            std::fs::write(root.join(format!("models/{name}.sql")), format!("{sql}\n")).unwrap();
            std::fs::write(
                root.join(format!("models/{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"{catalog}\"\nschema = \"{schema}\"\ntable = \"{table}\"\n"
                ),
            )
            .unwrap();
        }
    }

    /// A transformation pipeline named `name` writing through `local`.
    fn transformation_block(name: &str) -> String {
        format!(
            "[pipeline.{name}]\ntype = \"transformation\"\n\n[pipeline.{name}.target]\nadapter = \"local\"\n\n"
        )
    }

    /// The graph `run_with_dag` would schedule, planned from `root`.
    fn plan_fixture(root: &Path) -> Result<PlannedDag> {
        let config_path = root.join("rocky.toml");
        let loaded = dag_snapshot(&config_path);
        plan_runtime_dag(
            &config_path,
            &loaded.config,
            &rocky_core::run_vars::RunVars::new(),
        )
    }

    /// Whether node `from` must complete before node `to` (ids, `kind:name`).
    fn planned_edge(planned: &PlannedDag, from: &str, to: &str) -> bool {
        planned
            .runtime
            .dag
            .edges
            .iter()
            .any(|e| e.from.0 == from && e.to.0 == to)
    }

    /// The execution phase of a node, from the planned graph.
    fn planned_phase(planned: &PlannedDag, id: &str) -> usize {
        unified_dag::execution_phases(&planned.runtime.dag)
            .expect("the planned graph is acyclic")
            .iter()
            .position(|phase| phase.iter().any(|n| n.id.0 == id))
            .unwrap_or_else(|| panic!("no node {id}"))
    }

    /// `--var` reaches the graph builder (#2379). Model `b` reads the table
    /// its `@var(src, other)` marker names, so the edge `a -> b` exists only
    /// when the supplied value, not the inline default, is substituted before
    /// the graph is built.
    ///
    /// Mutation that must turn this red: pass `RunVars::new()` to
    /// `substitute_run_vars` in `plan_runtime_dag`.
    /// A `--dag` run follows the single-pipeline rule: a transformation
    /// pipeline whose models directory is missing refuses the plan, before
    /// any node runs, unless it sets `allow_empty_models = true`. Before, the
    /// absence was recorded and ignored, so a mistyped glob built zero nodes
    /// for that pipeline and the run exited 0.
    #[test]
    fn run_dag_refuses_a_missing_models_dir_unless_allowed() {
        for allow in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let key = if allow {
                "allow_empty_models = true\n"
            } else {
                ""
            };
            let pipelines = format!(
                "{}[pipeline.gone]\ntype = \"transformation\"\nmodels = \"missing/**\"\n{key}\n\
                 [pipeline.gone.target]\nadapter = \"local\"\n\n",
                transformation_block("t")
            );
            write_fixture_project(
                dir.path(),
                &pipelines,
                &[("a", "db", "main", "a", "SELECT 1 AS id")],
            );
            let result = plan_fixture(dir.path());
            if allow {
                let planned = result.expect("allow_empty_models keeps the skip");
                assert!(
                    planned
                        .runtime
                        .dag
                        .nodes
                        .iter()
                        .any(|n| n.id.0 == "transformation:a"),
                    "the present pipeline still plans its model"
                );
            } else {
                let Err(err) = result else {
                    panic!("a missing dir must refuse");
                };
                let msg = format!("{err:#}");
                assert!(
                    msg.contains("missing")
                        && msg.contains("does not exist")
                        && msg.contains("allow_empty_models = true")
                        && msg.contains("[pipeline.gone]"),
                    "the refusal names the path and the key: {msg}"
                );
            }
        }
    }

    /// An EXISTING empty models directory is not refused by `--dag`: that
    /// pipeline contributes no nodes and the plan succeeds. Only a missing
    /// directory is refused. (A single-pipeline `rocky run` fails on an empty
    /// directory instead; see `run_local`.)
    #[test]
    fn run_dag_plans_an_existing_empty_models_dir_as_no_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let pipelines = format!(
            "{}[pipeline.hollow]\ntype = \"transformation\"\nmodels = \"empty/**\"\n\n\
             [pipeline.hollow.target]\nadapter = \"local\"\n\n",
            transformation_block("t")
        );
        write_fixture_project(
            dir.path(),
            &pipelines,
            &[("a", "db", "main", "a", "SELECT 1 AS id")],
        );
        std::fs::create_dir(dir.path().join("empty")).unwrap();
        let planned = plan_fixture(dir.path()).expect("an empty existing dir plans");
        assert!(
            planned
                .runtime
                .dag
                .nodes
                .iter()
                .any(|n| n.id.0 == "transformation:a")
        );
    }

    #[test]
    fn run_dag_graph_builder_substitutes_the_supplied_var() {
        let dir = tempfile::tempdir().unwrap();
        write_fixture_project(
            dir.path(),
            &transformation_block("t"),
            &[
                ("a", "db", "main", "a", "SELECT 1 AS id"),
                (
                    "b",
                    "db",
                    "main",
                    "b",
                    "SELECT id FROM db.main.@var(src, other)",
                ),
            ],
        );
        let config_path = dir.path().join("rocky.toml");
        let loaded = dag_snapshot(&config_path);

        let default = plan_runtime_dag(
            &config_path,
            &loaded.config,
            &rocky_core::run_vars::RunVars::new(),
        )
        .expect("plans with the inline default");
        assert!(
            !planned_edge(&default, "transformation:a", "transformation:b"),
            "with no `--var`, `b` reads `other`, not `a`"
        );

        let vars = rocky_core::run_vars::RunVars::parse_pairs(&["src=a".to_string()]).unwrap();
        let supplied =
            plan_runtime_dag(&config_path, &loaded.config, &vars).expect("plans with --var");
        assert!(
            planned_edge(&supplied, "transformation:a", "transformation:b"),
            "with `--var src=a`, `b` reads `a`, so the graph must order `a` first"
        );
    }

    /// `--var` reaches every model a `--dag` run executes (#2379): two
    /// independent models, one with a required marker and one with an inline
    /// default that the supplied value overrides.
    ///
    /// Mutation that must turn this red: pass `RunVars::new()` instead of
    /// `&run_vars` to `run_with_explicit_contracts` in
    /// `sub_runner_with_contracts`.
    #[tokio::test]
    async fn run_dag_passes_var_to_every_model() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[
                (
                    "m1",
                    "db",
                    "main",
                    "m1",
                    "SELECT '@var(region)' AS region, '@var(tag, dflt)' AS tag",
                ),
                (
                    "m2",
                    "db",
                    "main",
                    "m2",
                    "SELECT '@var(region)' AS region, '@var(tag, dflt)' AS tag",
                ),
            ],
        );
        let config_path = root.join("rocky.toml");
        let state_path = root.join(".rocky-state.redb");
        let vars = rocky_core::run_vars::RunVars::parse_pairs(&[
            "region=emea".to_string(),
            "tag=supplied".to_string(),
        ])
        .unwrap();
        run_with_dag_and_contracts(
            &config_path,
            dag_snapshot(&config_path),
            &state_path,
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            &vars,
            None,
        )
        .await
        .expect("run --dag --var should succeed");

        let adapter = DuckDbWarehouseAdapter::open(&root.join("db.duckdb")).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        for table in ["m1", "m2"] {
            let rows = guard
                .execute_sql(&format!("SELECT region, tag FROM db.main.{table}"))
                .unwrap();
            assert_eq!(rows.rows.len(), 1, "{table} has one row");
            assert_eq!(rows.rows[0][0], "emea", "{table}: --var region reached it");
            assert_eq!(
                rows.rows[0][1], "supplied",
                "{table}: --var tag overrides the inline default"
            );
        }
    }

    /// #2618 under `--dag`: `bad`'s SQL does not parse. Its node fails, the
    /// node of `reads_bad` (which reads `db.main.bad`) is skipped, and
    /// `unrelated` still builds, because each node's sub-run refuses only the
    /// unparseable model. Before #2618 every node's compile failed.
    #[tokio::test]
    async fn run_dag_fails_only_the_unparseable_model_and_its_readers() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[
                (
                    "bad",
                    "db",
                    "main",
                    "bad",
                    "SELECT * EXCLUDE (id FROM nowhere",
                ),
                (
                    "reads_bad",
                    "db",
                    "main",
                    "reads_bad",
                    "SELECT id FROM db.main.bad",
                ),
                ("unrelated", "db", "main", "unrelated", "SELECT 1 AS id"),
            ],
        );
        let config_path = root.join("rocky.toml");
        let err = run_with_dag(
            &config_path,
            dag_snapshot(&config_path),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect_err("the unparseable model's node fails the DAG run");
        assert!(format!("{err:#}").contains("failed node"), "{err:#}");

        let adapter = DuckDbWarehouseAdapter::open(&root.join("db.duckdb")).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT COUNT(*) FROM db.main.unrelated")
            .expect("`unrelated` built");
        assert_eq!(cell_i64(&rows.rows[0][0]), 1, "`unrelated` built");
        let rows = guard
            .execute_sql(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_name IN ('bad', 'reads_bad')",
            )
            .unwrap();
        assert_eq!(
            cell_i64(&rows.rows[0][0]),
            0,
            "neither `bad` nor its reader built"
        );
    }

    /// #1629's repro through the production planner. `customers` writes
    /// `customers_v2` and reads `db.silver.rollup` — `rollup`'s exact target;
    /// `rollup` bare-reads `customers`, a model NAME it does not reach. The
    /// graph takes model edges from the compiler, which binds that read to no
    /// model, so `rollup` runs first and no label guess is made or dropped.
    #[test]
    fn run_dag_orders_the_1629_repro_by_the_compilers_edges() {
        let dir = tempfile::tempdir().unwrap();
        write_fixture_project(
            dir.path(),
            &transformation_block("t"),
            &[
                (
                    "customers",
                    "db",
                    "prod",
                    "customers_v2",
                    "SELECT y FROM db.silver.rollup",
                ),
                (
                    "rollup",
                    "db",
                    "silver",
                    "rollup",
                    "SELECT 1 AS y FROM customers",
                ),
            ],
        );
        let planned = plan_fixture(dir.path()).expect("the repro plans");
        assert!(planned_edge(
            &planned,
            "transformation:rollup",
            "transformation:customers"
        ));
        assert!(!planned_edge(
            &planned,
            "transformation:customers",
            "transformation:rollup"
        ));
        assert!(
            planned.runtime.labels.skipped_cycle_edges.is_empty(),
            "{:?}",
            planned.runtime.labels
        );
        assert!(
            planned_phase(&planned, "transformation:rollup")
                < planned_phase(&planned, "transformation:customers")
        );
    }

    /// The compiler's binding orders a read the physical pass cannot see
    /// (#1629): a read of an ephemeral model, which writes no table, so no
    /// physical edge reaches it and the label pass no longer matches models.
    #[test]
    fn run_dag_orders_a_read_of_an_ephemeral_model_by_the_compilers_edge() {
        let dir = tempfile::tempdir().unwrap();
        write_fixture_project(
            dir.path(),
            &transformation_block("t"),
            &[
                ("eph", "db", "s", "eph", "SELECT 2 AS id"),
                ("summary", "db", "marts", "summary", "SELECT id FROM eph"),
            ],
        );
        std::fs::write(
            dir.path().join("models/eph.toml"),
            "name = \"eph\"\n\n[strategy]\ntype = \"ephemeral\"\n\n\
             [target]\ncatalog = \"db\"\nschema = \"s\"\ntable = \"eph\"\n",
        )
        .unwrap();
        let planned = plan_fixture(dir.path()).expect("plans");
        assert!(planned_edge(
            &planned,
            "transformation:eph",
            "transformation:summary"
        ));
    }

    /// The catalog `run --dag` establishes for a DuckDB adapter must be the
    /// one the adapter reports to a plain `rocky run`, or the two schedulers
    /// bind different reads. Compared for every path shape `catalog_name_for_path`
    /// distinguishes.
    #[test]
    fn run_dag_and_the_adapter_agree_on_a_duckdb_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for file in [
            Some("db.duckdb"),
            Some("main.duckdb"),
            Some("my.warehouse.duckdb"),
            Some(":memory:"),
            None,
        ] {
            let path_line = file.map_or(String::new(), |f| {
                let path = if f == ":memory:" {
                    f.to_string()
                } else {
                    root.join(f).display().to_string()
                };
                format!("path = \"{path}\"\n")
            });
            let config_path = root.join("rocky.toml");
            std::fs::write(
                &config_path,
                format!("[adapter.local]\ntype = \"duckdb\"\n{path_line}"),
            )
            .unwrap();
            let loaded = dag_snapshot(&config_path);
            let adapter_cfg = loaded.config.adapters.get("local").expect("adapter");
            let registry = crate::registry::AdapterRegistry::from_config(&loaded.config)
                .expect("registry builds");
            let warehouse = registry.warehouse_adapter("local").expect("warehouse");
            assert_eq!(
                default_catalog_of(adapter_cfg),
                warehouse.default_catalog(),
                "path {file:?}: `run --dag` and the adapter must name the same catalog"
            );
            assert!(warehouse.default_catalog().is_some(), "path {file:?}");
        }
    }

    /// Only DuckDB can name a catalogless target's catalog from its config;
    /// anything else establishes nothing rather than guessing.
    #[test]
    fn no_other_adapter_establishes_a_catalog() {
        let databricks: rocky_core::config::AdapterConfig = serde_json::from_value(
            serde_json::json!({ "type": "databricks", "host": "h", "http_path": "/p" }),
        )
        .expect("databricks fixture");
        assert_eq!(default_catalog_of(&databricks), None);
    }

    /// #1629 P1 through the production planner: a catalogless producer is
    /// ordered before a read that names the catalog its DuckDB file gives it,
    /// and not before a read of another catalog's table of the same name.
    #[test]
    fn a_catalogless_producer_is_ordered_by_the_catalog_its_adapter_names() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[
                ("orders_model", "", "silver", "orders_v2", "SELECT 1 AS id"),
                (
                    "mart",
                    "db",
                    "silver",
                    "mart",
                    "SELECT id FROM db.silver.orders_v2",
                ),
                (
                    "elsewhere",
                    "db",
                    "silver",
                    "elsewhere",
                    "SELECT id FROM other.silver.orders_v2",
                ),
            ],
        );
        let planned = plan_fixture(root).expect("plan");
        assert!(
            planned_edge(
                &planned,
                "transformation:orders_model",
                "transformation:mart"
            ),
            "{:?}",
            planned.runtime.physical
        );
        assert!(
            !planned_edge(
                &planned,
                "transformation:orders_model",
                "transformation:elsewhere"
            ),
            "a read naming ANOTHER catalog is not this producer's table"
        );
        assert!(
            planned_phase(&planned, "transformation:orders_model")
                < planned_phase(&planned, "transformation:mart")
        );
    }

    /// The review's P2 construction through the production planner: a load
    /// pipeline named like a model. The reader means the load; the order is
    /// load, reader, model — whichever pipeline sorts first in the config.
    #[test]
    fn a_reader_of_a_label_a_load_shares_is_ordered_after_the_load() {
        for models_pipeline in ["a_models", "z_models"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            write_fixture_project(
                root,
                &format!(
                    "{}[pipeline.shared]\ntype = \"load\"\nsource_dir = \"data/\"\n\n\
                     [pipeline.shared.target]\nadapter = \"local\"\ncatalog = \"prod\"\n\
                     schema = \"bronze\"\ntable = \"shared\"\n",
                    transformation_block(models_pipeline)
                ),
                &[
                    (
                        "shared",
                        "prod",
                        "silver",
                        "shared_output",
                        "SELECT y FROM prod.silver.reader_output",
                    ),
                    (
                        "reader",
                        "prod",
                        "silver",
                        "reader_output",
                        "SELECT x FROM prod.bronze.shared",
                    ),
                ],
            );
            let planned = plan_fixture(root).expect("the read names the load's target");
            assert!(
                planned_edge(&planned, "load:shared", "transformation:reader"),
                "{models_pipeline}: the reader reads the load's table"
            );
            assert!(
                !planned_edge(&planned, "transformation:shared", "transformation:reader"),
                "{models_pipeline}: it must never wait for the same-named model"
            );
            let (load, reader, model) = (
                planned_phase(&planned, "load:shared"),
                planned_phase(&planned, "transformation:reader"),
                planned_phase(&planned, "transformation:shared"),
            );
            assert!(
                load < reader && reader < model,
                "{models_pipeline}: no model may run before its input: \
                 load={load} reader={reader} model={model}"
            );
        }
    }

    /// #2202 item 2: a seed and a model writing one table are refused at
    /// graph build even when nothing reads the table. Before, the model gate
    /// looked at models only, so the two became unordered nodes and
    /// whichever finished last decided the rows.
    #[test]
    fn a_seed_and_a_model_writing_one_table_are_refused_without_a_reader() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[("orders_copy", "main", "seeds", "orders", "SELECT 1 AS id")],
        );
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        std::fs::write(root.join("seeds/orders.csv"), "id\n1\n").unwrap();
        let err = plan_fixture(root).expect_err("two writers of one table must refuse");
        let message = format!("{err:#}");
        assert!(
            matches!(
                err.downcast_ref::<unified_dag::UnifiedDagError>(),
                Some(unified_dag::UnifiedDagError::DuplicateProducerTarget { .. })
            ),
            "{message}"
        );
        assert!(
            message.contains("model 'orders_copy' (target main.seeds.orders)")
                && message.contains("seed 'orders' (target main.seeds.orders)")
                && message.contains("adapter 'local'"),
            "{message}"
        );

        // The control: the model writes another schema, and the plan builds.
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[("orders_copy", "main", "silver", "orders", "SELECT 1 AS id")],
        );
        plan_fixture(root).expect("different tables plan cleanly");
    }

    /// #2202 item 2: a load pipeline and a model writing one table are
    /// refused at graph build, as two models would be.
    #[test]
    fn a_load_pipeline_and_a_model_writing_one_table_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &format!(
                "{}[pipeline.ingest]\ntype = \"load\"\nsource_dir = \"data/\"\n\n\
                 [pipeline.ingest.target]\nadapter = \"local\"\ncatalog = \"prod\"\n\
                 schema = \"bronze\"\ntable = \"events\"\n",
                transformation_block("t")
            ),
            &[("events_copy", "prod", "bronze", "events", "SELECT 1 AS id")],
        );
        let err = plan_fixture(root).expect_err("two writers of one table must refuse");
        let message = format!("{err:#}");
        assert!(
            message.contains("load pipeline 'ingest' (target prod.bronze.events)")
                && message.contains("model 'events_copy' (target prod.bronze.events)"),
            "{message}"
        );
    }

    /// #2202 item 3 through the production planner: a model whose
    /// `depends_on` names a label a seed and a model share is refused, not
    /// bound to whichever node was built last.
    #[test]
    fn depends_on_a_label_a_seed_and_a_model_share_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[
                ("orders", "main", "silver", "orders", "SELECT 1 AS id"),
                ("mart", "main", "marts", "mart", "SELECT 1 AS id"),
            ],
        );
        std::fs::write(
            root.join("models/mart.toml"),
            "name = \"mart\"\ndepends_on = [\"orders\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"main\"\nschema = \"marts\"\ntable = \"mart\"\n",
        )
        .unwrap();
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        std::fs::write(root.join("seeds/orders.csv"), "id\n1\n").unwrap();
        let message = format!(
            "{:#}",
            plan_fixture(root).expect_err("an ambiguous depends_on must refuse")
        );
        assert!(
            message.contains("model 'mart' declares depends_on 'orders'")
                && message.contains("model 'orders' and seed 'orders'"),
            "{message}"
        );
    }

    /// Two writers of one table, through the production planner and real seed
    /// discovery. A model `orders` writes `main.seeds.orders`, and so does the
    /// sidecar-free seed `orders.csv`: the seed loader defaults it to the
    /// `seeds` schema and to the catalog of the pipeline the seeds load
    /// against (`main`, its fallback, for a project with no replication
    /// pipeline), and drops and recreates whatever is there. Since #2202 the
    /// duplicate-target gate refuses the two writers before any read is
    /// resolved; the message still names both, with their targets.
    #[test]
    fn a_sidecar_free_seed_and_a_model_writing_one_table_make_its_readers_ambiguous() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[
                ("orders", "main", "seeds", "orders", "SELECT 1 AS id"),
                (
                    "mart",
                    "main",
                    "marts",
                    "mart",
                    "SELECT id FROM main.seeds.orders",
                ),
            ],
        );
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        std::fs::write(root.join("seeds/orders.csv"), "id\n1\n").unwrap();
        let message = format!(
            "{:#}",
            plan_fixture(root).expect_err("two possible writers of one table must refuse")
        );
        assert!(
            message.contains("model 'orders' (target main.seeds.orders)")
                && message.contains("seed 'orders' (target main.seeds.orders)"),
            "the refusal names both writers: {message}"
        );
    }

    /// The same shape when the model writes another catalog: the seeds load
    /// against a pipeline whose default catalog is `main`, so a read of
    /// `prod.seeds.orders` cannot be the seed's table and the plan is accepted,
    /// with the reader after the model. Without the seed pipeline's default
    /// catalog in the graph the seed would count as possibly in `prod`, and
    /// this valid project would be refused.
    #[test]
    fn a_sidecar_free_seed_does_not_block_a_model_writing_another_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[
                ("orders", "prod", "seeds", "orders", "SELECT 1 AS id"),
                (
                    "mart",
                    "prod",
                    "marts",
                    "mart",
                    "SELECT id FROM prod.seeds.orders",
                ),
            ],
        );
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        std::fs::write(root.join("seeds/orders.csv"), "id\n1\n").unwrap();
        let planned = plan_fixture(root).expect("the seed is in `main`, not `prod`");
        assert!(planned_edge(
            &planned,
            "transformation:orders",
            "transformation:mart"
        ));
        assert!(!planned_edge(
            &planned,
            "seed:orders",
            "transformation:mart"
        ));
    }

    /// The same project when the model writes a schema the seed's default
    /// cannot be: the read names the model alone, so the plan is accepted and
    /// the reader is ordered after the model, not the seed.
    #[test]
    fn a_read_naming_a_schema_a_sidecar_free_seed_cannot_be_in_resolves_to_the_model() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &transformation_block("t"),
            &[
                ("orders", "main", "silver", "orders", "SELECT 1 AS id"),
                (
                    "mart",
                    "main",
                    "marts",
                    "mart",
                    "SELECT id FROM main.silver.orders",
                ),
            ],
        );
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        std::fs::write(root.join("seeds/orders.csv"), "id\n1\n").unwrap();
        let planned = plan_fixture(root).expect("the read cannot be the seed's table");
        assert!(planned_edge(
            &planned,
            "transformation:orders",
            "transformation:mart"
        ));
        assert!(!planned_edge(
            &planned,
            "seed:orders",
            "transformation:mart"
        ));
    }

    /// The refusal reaches `run --dag` itself: a bare read of a label a model
    /// and a load share refuses the run before any node is dispatched, and the
    /// message names both producers.
    #[tokio::test]
    async fn run_dag_refuses_an_unresolvable_shared_label_before_running_anything() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &format!(
                "{}[pipeline.shared]\ntype = \"load\"\nsource_dir = \"data/\"\n\n\
                 [pipeline.shared.target]\nadapter = \"local\"\ncatalog = \"prod\"\n\
                 schema = \"bronze\"\ntable = \"shared\"\n",
                transformation_block("t")
            ),
            &[
                ("shared", "prod", "silver", "shared_output", "SELECT 1 AS y"),
                (
                    "reader",
                    "prod",
                    "silver",
                    "reader_output",
                    "SELECT x FROM shared",
                ),
            ],
        );
        let err = run_with_dag(
            &root.join("rocky.toml"),
            dag_snapshot(&root.join("rocky.toml")),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect_err("an ambiguous label must refuse the run");
        let message = format!("{err:#}");
        assert!(
            message.contains("model 'shared' (target prod.silver.shared_output)")
                && message.contains("load pipeline 'shared' (target prod.bronze.shared)"),
            "the refusal names both producers: {message}"
        );
        assert!(
            !root.join("db.duckdb").exists(),
            "nothing was dispatched, so no warehouse was touched"
        );
    }

    /// End to end: a catalogless producer and the read that names its
    /// catalog run in dependency order under `rocky run --dag` and the
    /// consumer sees the producer's rows. Nodes run one at a time
    /// (`--parallel 1`), in dispatch order, and the consumer sorts first: with
    /// no edge between them it would be dispatched first and fail on a table
    /// that does not exist yet, so the run only succeeds when the graph
    /// orders the pair.
    #[tokio::test]
    async fn run_dag_builds_a_catalogless_producer_before_the_read_that_names_its_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_fixture_project(
            root,
            &format!(
                "{}[pipeline.t.target.governance]\nauto_create_schemas = true\n",
                transformation_block("t")
            ),
            // The consumer sorts BEFORE the producer, so without the edge it
            // is the one dispatched first. The producer's table is not its
            // model's name, so the by-name pass cannot order the pair by luck:
            // only the catalog match can.
            &[
                (
                    "a_mart",
                    "db",
                    "silver",
                    "a_mart",
                    "SELECT id FROM db.silver.z_orders",
                ),
                ("z_model", "", "silver", "z_orders", "SELECT 1 AS id"),
            ],
        );
        run_with_dag(
            &root.join("rocky.toml"),
            dag_snapshot(&root.join("rocky.toml")),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            // `--parallel 1`: one node at a time, in dispatch order.
            Some(1),
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("run --dag should succeed");
        let adapter = DuckDbWarehouseAdapter::open(&root.join("db.duckdb")).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT COUNT(*) FROM db.silver.a_mart")
            .unwrap();
        assert_eq!(
            cell_i64(&rows.rows[0][0]),
            1,
            "the consumer read the producer's row"
        );
    }

    /// A second adapter and a declared target in another catalog do not
    /// compete with the catalogless producer of the reader's table. The
    /// existing row makes a missing edge observable as a stale successful run.
    #[tokio::test]
    async fn run_dag_ignores_other_catalog_and_adapter_before_fallback_uniqueness() {
        use rocky_core::traits::WarehouseAdapter;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in ["reader", "producer", "other"] {
            std::fs::create_dir_all(root.join(format!("models/{name}"))).unwrap();
        }
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [adapter.other]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.reader]\ntype = \"transformation\"\nmodels = \"models/reader/**\"\n\n\
                 [pipeline.reader.target]\nadapter = \"local\"\n\n\
                 [pipeline.reader.target.governance]\nauto_create_schemas = true\n\n\
                 [pipeline.producer]\ntype = \"transformation\"\nmodels = \"models/producer/**\"\n\n\
                 [pipeline.producer.target]\nadapter = \"local\"\n\n\
                 [pipeline.producer.target.governance]\nauto_create_schemas = true\n\n\
                 [pipeline.other]\ntype = \"transformation\"\nmodels = \"models/other/**\"\n\n\
                 [pipeline.other.target]\nadapter = \"other\"\n\n\
                 [pipeline.other.target.governance]\nauto_create_schemas = true\n",
                root.join("db.duckdb").display(),
                root.join("other.duckdb").display()
            ),
        )
        .unwrap();
        for (directory, name, catalog, table, sql) in [
            (
                "reader",
                "a_reader",
                "db",
                "result",
                "SELECT id FROM db.silver.orders",
            ),
            ("producer", "z_producer", "", "orders", "SELECT 2 AS id"),
            (
                "other",
                "other_producer",
                "other",
                "orders",
                "SELECT 3 AS id",
            ),
        ] {
            let model_dir = root.join(format!("models/{directory}"));
            std::fs::write(model_dir.join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                model_dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"{catalog}\"\nschema = \"silver\"\ntable = \"{table}\"\n"
                ),
            )
            .unwrap();
        }

        let local = DuckDbWarehouseAdapter::open(&root.join("db.duckdb")).unwrap();
        local
            .execute_statement("CREATE SCHEMA silver")
            .await
            .unwrap();
        local
            .execute_statement("CREATE TABLE silver.orders AS SELECT 1 AS id")
            .await
            .unwrap();
        drop(local);

        let planned = plan_fixture(root).expect("plan the same graph run_with_dag executes");
        assert!(
            planned_edge(
                &planned,
                "transformation:z_producer",
                "transformation:a_reader"
            ),
            "{:?}",
            planned.runtime.physical
        );
        run_with_dag(
            &root.join("rocky.toml"),
            dag_snapshot(&root.join("rocky.toml")),
            &root.join(".rocky-state.redb"),
            false,
            &PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            Some(1),
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("the read waits for the in-run producer");

        let local = DuckDbWarehouseAdapter::open(&root.join("db.duckdb")).unwrap();
        let conn = local.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT id FROM db.silver.result")
            .unwrap();
        assert_eq!(cell_i64(&rows.rows[0][0]), 2, "stale row was consumed");
    }
}
