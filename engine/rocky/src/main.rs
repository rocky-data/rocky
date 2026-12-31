use std::io::IsTerminal;
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{ArgGroup, Parser, Subcommand};
use rocky_cli::commands::CostEstimateMode;
use tracing::warn;

/// Extended help text for the shared `--filter` flag on `rocky plan`,
/// `rocky run`, and `rocky compare`. Shown via `--help` (not `-h`).
///
/// Keep this in sync with `docs/src/content/docs/reference/filters.md`.
const FILTER_LONG_HELP: &str = "\
Filter sources by component value. Exactly one `key=value` pair per \
invocation.

SYNTAX
    --filter <key>=<value>

    The first `=` separates key from value. Subsequent `=` characters
    are treated as part of the value, so `--filter name=a=b` parses to
    key=\"name\" and value=\"a=b\".

KEYS
    `id`        — match against the connector's unique id (bypasses
                  schema parsing). Useful for Fivetran connector ids.
    any other   — match against a named component parsed out of the
                  source schema via the pipeline's `schema_pattern`
                  (see `components = [...]` in rocky.toml).

MULTI-VALUED COMPONENTS
    Components declared with the `...` suffix (e.g. `regions...`) can
    hold multiple values. A filter like `--filter regions=us_west`
    matches any source whose parsed `regions` list CONTAINS `us_west`.

EXAMPLES
    # Run everything for tenant `acme`
    rocky run --filter tenant=acme

    # Dry-run a single Fivetran connector by id
    rocky plan --filter id=conn_abc123

    # Compare shadow vs prod for every source in region `us_west`
    # (works because `regions...` is a multi-valued component)
    rocky compare --filter regions=us_west

GRAMMAR
    filter      = key \"=\" value
    key         = ident
    value       = any-char*    (must be non-empty)
    ident       = a component name from your schema_pattern, or `id`

NOT SUPPORTED (yet)
    * Boolean AND/OR combinations (one filter per invocation only)
    * Wildcards / regex / partial match
    * Exclusion (`key!=value`)

See `docs/reference/filters` for the full reference and more examples.
";

/// `--parallel`'s default for the non-`--dag` path.
///
/// Applied at the consumer rather than by `clap`, because `--dag` has to
/// distinguish an unset flag (keep its historical unbounded node fan-out) from
/// an explicit `--parallel 4` (bound it to 4) — a `default_value` erases that
/// difference before any handler sees it (#1288).
const DEFAULT_PARALLEL: u32 = 4;

/// `--parallel` as the non-`--dag` execution path sees it.
///
/// A named function rather than an inline `unwrap_or` so a test can assert the
/// *production* default rather than restating it. Review caught that an
/// assertion written as `parse(..).unwrap_or(DEFAULT_PARALLEL) == 4` proves
/// nothing: it re-applies the default itself, so changing this one would leave
/// it green.
fn effective_parallel(flag: Option<u32>) -> u32 {
    flag.unwrap_or(DEFAULT_PARALLEL)
}

#[derive(Parser)]
#[command(name = "rocky", version, about = "Rust SQL transformation engine")]
struct Cli {
    /// Pipeline config file
    #[arg(short, long, default_value = "rocky.toml")]
    config: PathBuf,

    /// Output format.
    ///
    /// When unset, Rocky picks a default by inspecting stdout: human-readable
    /// `table` when stdout is an interactive terminal, `json` otherwise (so
    /// piped consumers — Dagster, the LSP, CI — keep getting machine-readable
    /// JSON). Pass `--output json` or `--output table` to force one explicitly.
    #[arg(short, long, global = true)]
    output: Option<OutputFormat>,

    /// State store path.
    ///
    /// When unset, Rocky resolves the location via
    /// [`rocky_core::state::resolve_cli_state_path`]: `<models>/.rocky-state.redb`,
    /// with `<models>` the `models/` directory beside the config file, is the
    /// canonical default for new projects, but a legacy
    /// `.rocky-state.redb` in the current directory keeps working (with
    /// a one-time deprecation warning on stderr) so existing watermarks,
    /// branch state, partitions, and run history aren't silently left
    /// behind. Passing this flag explicitly is always honoured verbatim
    /// and skips the fallback logic.
    #[arg(long)]
    state_path: Option<PathBuf>,

    /// Per-pipeline / per-client state-file namespace.
    ///
    /// redb permits one writer per state file, so fanning out one `rocky run`
    /// per pipeline or client against the single global
    /// `<models>/.rocky-state.redb` forces those independent runs to serialize
    /// on one advisory lock. Passing `--state-namespace <key>` routes this
    /// invocation to its own `<models>/.rocky-state/<key>.redb` (its own lock,
    /// its own remote object key), so runs on distinct namespaces proceed
    /// concurrently with zero shared corruption surface.
    ///
    /// `<key>` must be a SQL identifier (`^[a-zA-Z0-9_]+$`) — it becomes a
    /// path segment, so anything else is rejected.
    ///
    /// Precedence: an explicit `--state-path` is a hard override that
    /// **disables** namespacing for that invocation. Otherwise this flag wins
    /// over `[state] namespacing` in `rocky.toml`. Default (neither set) is the
    /// single global state file — byte-identical to today.
    ///
    /// Namespaced files start fresh; the legacy global file is never moved or
    /// auto-seeded. Carry watermarks forward manually if needed (copy the
    /// global file to `<models>/.rocky-state/<key>.redb`, or point
    /// `--state-path` at it for the first run).
    #[arg(long)]
    state_namespace: Option<String>,

    /// Override `[cache.schemas] ttl_seconds` for this invocation.
    ///
    /// Precedence: `--cache-ttl` > `[cache.schemas] ttl_seconds` in
    /// `rocky.toml` > built-in default (86400s / 24h).
    ///
    /// `--cache-ttl 0` treats every entry as instantly stale (the read
    /// path returns an empty map). To disable the cache entirely, set
    /// `[cache.schemas] enabled = false` in `rocky.toml` instead.
    ///
    /// Applies to the CLI read path only (`rocky compile`, `rocky run`,
    /// etc.); the `rocky lsp` daemon and `rocky serve` continue to use
    /// the config-derived TTL because daemon lifetimes outlive a single
    /// invocation flag.
    #[arg(long, global = true)]
    cache_ttl: Option<u64>,

    /// Authoring principal for the agent-policy plane (`human` | `agent`).
    ///
    /// Stamped onto plans created by `rocky plan` as an advisory/display
    /// record. Enforcement (`rocky apply`, every `rocky branch promote`
    /// entrypoint, and an agent's `rocky run` under the `run` capability)
    /// does NOT key off that stored stamp: the gate evaluates the
    /// most-restrictive of the *runtime* principal (this flag) and the plan's
    /// kind default, so an agent runner is always gated as agent — and all
    /// three promote entrypoints resolve and enforce this identity identically.
    /// The CLI surface default is `human`; a harness driving `rocky` announces
    /// itself with `--principal agent` (or `ROCKY_PRINCIPAL=agent`). An explicit
    /// `--principal` always wins and is the only way to lower an env-raised
    /// floor (a downgrade warns). Absent `[policy]`, this flag has no effect.
    #[arg(long, global = true, value_enum)]
    principal: Option<PolicyPrincipalArg>,

    /// A name for who is acting, recorded on every policy decision.
    ///
    /// Lowercase letters, digits, `.`, `_` and `-`, at most 63 bytes. No `@`,
    /// so an email address is refused. `unnamed`, `unrecorded` and every id
    /// starting `mcp-` (the MCP server's own) are reserved. The id is self-asserted: Rocky does not verify it, and
    /// `rocky audit` shows it as `verified: false`. It is a label, not an
    /// enforcement input — `--principal` (the class) still decides the gate.
    ///
    /// Precedence: this flag, then `ROCKY_PRINCIPAL_ID`, then (for `rocky
    /// mcp` only) `mcp-<profile>`, then `unnamed`. An invalid value is an
    /// error; an empty `ROCKY_PRINCIPAL_ID` counts as unset. Rocky never reads `$USER` or a CI variable for it.
    #[arg(long = "principal-id", global = true, value_name = "ID")]
    principal_id: Option<String>,

    /// Read who is acting from stdin. `rocky serve` starts a job with it; see
    /// `rocky_core::serve_caller`.
    #[arg(
        long = "caller-from-stdin",
        hide = true,
        conflicts_with = "principal_id"
    )]
    caller_from_stdin: bool,

    #[command(subcommand)]
    command: Command,
}

/// Resolve who is acting, for the `principal_ref` every decision row carries
/// (RV4-P1).
///
/// The person `rocky serve` handed to this process wins ([`adopt_serve_caller`]
/// refuses to have another name beside it). That is the only way to the source
/// `serve_token`.
///
/// Otherwise the precedence is: `--principal-id`, then `ROCKY_PRINCIPAL_ID`, then
/// `mcp-<profile>` when `mcp_profile` is set (only `rocky mcp` passes it),
/// then `unnamed`. An invalid flag or env value is a hard error, the same
/// fail-closed rule as `ROCKY_PRINCIPAL`. A `ROCKY_PRINCIPAL_ID` that is not
/// valid Unicode is an error too, never a silent fall-through.
///
/// Deliberately reads no `$USER`, `$USERNAME` or CI variable: a personal
/// account name does not belong in a shared remote ledger by default, and CI
/// identity is the signed OIDC work of RV4-P2.
fn resolve_cli_principal_id(
    flag: Option<&str>,
    mcp_profile: Option<&str>,
) -> Result<rocky_core::config::PrincipalRef> {
    if let Some(caller) = rocky_core::serve_caller::current() {
        return Ok(caller.clone());
    }
    let env = match std::env::var("ROCKY_PRINCIPAL_ID") {
        Ok(v) => Some(v),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("invalid ROCKY_PRINCIPAL_ID: the value is not valid Unicode")
        }
    };
    Ok(rocky_core::config::PrincipalRef::resolve(
        flag,
        env.as_deref(),
        mcp_profile,
    )?)
}

/// Resolve the effective CLI authoring principal per the frozen §3 precedence.
///
/// The CLI surface floor is `human`. `ROCKY_PRINCIPAL` may *raise* to `agent`
/// but never silently lower it; an explicit `--principal` always wins and is
/// the only way to lower below an env-raised floor (a downgrade warns on
/// stderr). Invalid `ROCKY_PRINCIPAL` values are a hard error (fail-closed),
/// not a silent fallback.
fn resolve_cli_principal(
    flag: Option<PolicyPrincipalArg>,
) -> Result<rocky_core::config::PolicyPrincipal> {
    use rocky_core::config::PolicyPrincipal;

    // The env floor: `ROCKY_PRINCIPAL` can only raise restrictiveness (→ agent).
    let env_agent = match std::env::var("ROCKY_PRINCIPAL") {
        Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
            "agent" => Some(true),
            "human" => Some(false),
            other => {
                anyhow::bail!("invalid ROCKY_PRINCIPAL='{other}': expected 'human' or 'agent'")
            }
        },
        Err(_) => None,
    };

    if let Some(flag) = flag {
        let resolved: PolicyPrincipal = flag.into();
        // Warn when an explicit flag lowers an env-raised agent floor.
        if resolved == PolicyPrincipal::Human && env_agent == Some(true) {
            eprintln!(
                "warning: --principal human overrides ROCKY_PRINCIPAL=agent — \
                 the agent policy floor is lowered for this invocation"
            );
        }
        return Ok(resolved);
    }

    Ok(match env_agent {
        Some(true) => PolicyPrincipal::Agent,
        _ => PolicyPrincipal::Human,
    })
}

#[derive(Clone, clap::ValueEnum, PartialEq, Eq, Debug)]
enum OutputFormat {
    Json,
    Table,
    /// Markdown. Only `rocky brief` renders a distinct Markdown document; on
    /// every other command it is treated as the non-JSON (`table`) format.
    Md,
}

/// `--tests` mode for `rocky run`. Mirrors `[run] tests_on_run`, kept here so
/// `clap::ValueEnum` does not need to leak into `rocky-core`.
#[derive(Clone, Copy, clap::ValueEnum, PartialEq, Eq, Debug)]
enum TestsModeArg {
    Off,
    Report,
    Enforce,
}

impl From<TestsModeArg> for rocky_core::config::TestsOnRun {
    fn from(arg: TestsModeArg) -> Self {
        match arg {
            TestsModeArg::Off => Self::Off,
            TestsModeArg::Report => Self::Report,
            TestsModeArg::Enforce => Self::Enforce,
        }
    }
}

/// `--since` window for `rocky brief`.
#[derive(Clone, Copy, clap::ValueEnum, PartialEq, Eq, Debug)]
enum BriefSinceArg {
    /// Everything since the previous `--since last` digest (the stored
    /// cursor). Advances the cursor on success.
    Last,
    /// A rolling 24-hour window ending now.
    #[value(name = "24h")]
    Hours24,
    /// A rolling 7-day window ending now.
    #[value(name = "7d")]
    Days7,
}

impl From<BriefSinceArg> for rocky_cli::commands::BriefSince {
    fn from(arg: BriefSinceArg) -> Self {
        match arg {
            BriefSinceArg::Last => rocky_cli::commands::BriefSince::Last,
            BriefSinceArg::Hours24 => rocky_cli::commands::BriefSince::Hours24,
            BriefSinceArg::Days7 => rocky_cli::commands::BriefSince::Days7,
        }
    }
}

/// The `--by` grouping dimension for `rocky audit --scorecard`. Maps to
/// [`rocky_cli::output::ScorecardDimension`], kept here so `clap::ValueEnum`
/// does not need to leak into the output crate.
#[derive(Clone, Copy, clap::ValueEnum)]
enum ScorecardByArg {
    /// Group by who acted (`agent` / `human`).
    Principal,
    /// Group by the winning policy rule (or the default posture).
    Rule,
    /// Group by the model the decision was about.
    Scope,
}

impl From<ScorecardByArg> for rocky_cli::output::ScorecardDimension {
    fn from(arg: ScorecardByArg) -> Self {
        match arg {
            ScorecardByArg::Principal => rocky_cli::output::ScorecardDimension::Principal,
            ScorecardByArg::Rule => rocky_cli::output::ScorecardDimension::Rule,
            ScorecardByArg::Scope => rocky_cli::output::ScorecardDimension::Scope,
        }
    }
}

/// Resolve the effective output format from the (optional) `--output` flag.
///
/// Precedence: an explicit `--output json|table` always wins. When the flag is
/// unset, default by TTY-detection — `table` for an interactive terminal,
/// `json` otherwise. The non-TTY (pipe) fallback to `json` is load-bearing:
/// Dagster, the LSP, and CI capture stdout as a pipe and rely on JSON.
///
/// Split out as a pure function so the precedence logic is unit-testable
/// without a real terminal (`is_terminal()` itself can't be exercised in a
/// test harness, hence the bool parameter).
fn resolve_output(explicit: Option<OutputFormat>, is_tty: bool) -> OutputFormat {
    match explicit {
        Some(fmt) => fmt,
        None if is_tty => OutputFormat::Table,
        None => OutputFormat::Json,
    }
}

/// Artefact family selector for `rocky catalog --format`.
///
/// Maps 1:1 to [`rocky_cli::commands::CatalogFormat`]. Kept in
/// `main.rs` so `clap::ValueEnum` does not need to leak into the CLI
/// library crate.
#[derive(Clone, Copy, clap::ValueEnum)]
enum CatalogFormatArg {
    Json,
    Parquet,
    Both,
}

impl From<CatalogFormatArg> for rocky_cli::commands::CatalogFormat {
    fn from(value: CatalogFormatArg) -> Self {
        match value {
            CatalogFormatArg::Json => Self::Json,
            CatalogFormatArg::Parquet => Self::Parquet,
            CatalogFormatArg::Both => Self::Both,
        }
    }
}

/// CLI alias for `rocky compile --target-dialect`. Short names
/// (`dbx`, `sf`, `bq`, `duckdb`) are the user-facing spelling; they map
/// 1:1 to `rocky_cli::commands::Dialect`.
#[derive(Clone, Copy, clap::ValueEnum)]
enum TargetDialect {
    Dbx,
    Sf,
    Bq,
    Duckdb,
}

impl From<TargetDialect> for rocky_cli::commands::Dialect {
    fn from(value: TargetDialect) -> Self {
        match value {
            TargetDialect::Dbx => Self::Databricks,
            TargetDialect::Sf => Self::Snowflake,
            TargetDialect::Bq => Self::BigQuery,
            TargetDialect::Duckdb => Self::DuckDB,
        }
    }
}

/// Gate-condition values for `rocky compliance --fail-on`. The only
/// supported value in v1 is `exception` (exit 1 when any compliance
/// exception is emitted); the enum leaves room for future conditions
/// (e.g., `warning`) without a breaking CLI change.
#[derive(Clone, Copy, clap::ValueEnum)]
enum ComplianceFailOn {
    Exception,
}

/// CLI spelling of the policy principal for `rocky policy check`.
#[derive(Clone, Copy, clap::ValueEnum)]
enum PolicyPrincipalArg {
    Human,
    Agent,
}

impl From<PolicyPrincipalArg> for rocky_core::config::PolicyPrincipal {
    fn from(value: PolicyPrincipalArg) -> Self {
        match value {
            PolicyPrincipalArg::Human => Self::Human,
            PolicyPrincipalArg::Agent => Self::Agent,
        }
    }
}

/// CLI spelling of the policy capability for `rocky policy check`. The
/// dotted refinements (`schema_change.additive`, …) keep their wire names.
#[derive(Clone, Copy, clap::ValueEnum)]
enum PolicyCapabilityArg {
    Read,
    Propose,
    Apply,
    Promote,
    Backfill,
    Gc,
    Restore,
    Retry,
    Run,
    Quarantine,
    #[value(name = "schema_change.additive")]
    SchemaChangeAdditive,
    #[value(name = "schema_change.breaking")]
    SchemaChangeBreaking,
    #[value(name = "value_change")]
    ValueChange,
}

impl From<PolicyCapabilityArg> for rocky_core::config::PolicyCapability {
    fn from(value: PolicyCapabilityArg) -> Self {
        use rocky_core::config::PolicyCapability as C;
        match value {
            PolicyCapabilityArg::Read => C::Read,
            PolicyCapabilityArg::Propose => C::Propose,
            PolicyCapabilityArg::Apply => C::Apply,
            PolicyCapabilityArg::Promote => C::Promote,
            PolicyCapabilityArg::Backfill => C::Backfill,
            PolicyCapabilityArg::Gc => C::Gc,
            PolicyCapabilityArg::Restore => C::Restore,
            PolicyCapabilityArg::Retry => C::Retry,
            PolicyCapabilityArg::Run => C::Run,
            PolicyCapabilityArg::Quarantine => C::Quarantine,
            PolicyCapabilityArg::SchemaChangeAdditive => C::SchemaChangeAdditive,
            PolicyCapabilityArg::SchemaChangeBreaking => C::SchemaChangeBreaking,
            PolicyCapabilityArg::ValueChange => C::ValueChange,
        }
    }
}

/// Every top-level `rocky` verb. `rocky --help` lists them in the groups in
/// [`HELP_GROUPS`], with the core verbs first .
#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Command {
    /// Initialize a new Rocky project
    Init {
        /// Project directory name
        #[arg(default_value = ".")]
        path: String,
        /// Project template: duckdb (default), databricks-fivetran,
        /// snowflake, bigquery, trino
        #[arg(long, default_value = "duckdb")]
        template: String,
    },

    /// Execute a previously-generated plan (compact / archive / run).
    ///
    /// `rocky apply <plan-id>` reads the plan from `.rocky/plans/<plan-id>.json`
    /// and dispatches by kind:
    ///   - compact plan → OPTIMIZE/VACUUM statements
    ///   - archive plan → DELETE/VACUUM statements
    ///   - run plan     → full pipeline re-execution with the persisted flags
    ///
    /// Generate a run plan with `rocky plan` (models/ must be present).
    Apply {
        /// Plan identifier (64-char blake3 hex) returned by `rocky plan`,
        /// `rocky compact`, or `rocky archive`.
        plan_id: String,
        /// Refuse unless the plan payload's `spec_digest` equals this value
        /// (an opaque string compare — e.g. "sha256:<hex>").
        ///
        /// The gate is fail-closed both ways: a plan that carries a product
        /// identity refuses a bare apply (this flag is REQUIRED for it), and
        /// passing the flag against a plan with no `spec_digest` refuses
        /// too. Checked before any policy gate arm.
        #[arg(long)]
        expect_spec_digest: Option<String>,
    },

    /// Review an AI-authored plan before it can be applied, or list the queue.
    ///
    /// AI agents can author plans, but a bare `rocky apply` refuses to execute
    /// an AI-authored plan until a human has reviewed it. `rocky review
    /// <plan-id>` compiles the working-tree models, diffs them against
    /// `--base`, and reports the breaking-change findings. With `--approve` it
    /// records a sign-off marker that unblocks `rocky apply <plan-id>`.
    ///
    /// `rocky review --queue` lists every pending `require_review` escalation,
    /// ranked by blast radius × change class × staleness, each with the exact
    /// `rocky review <plan-id> --approve` command that clears it.
    Review {
        /// Plan identifier (64-char blake3 hex) to review. Omitted with
        /// `--queue`.
        plan_id: Option<String>,
        /// Git ref to diff the working-tree models against.
        #[arg(long, default_value = "HEAD")]
        base: String,
        /// Record the human sign-off, writing the review marker that
        /// unblocks `rocky apply`. Without this flag the review is a dry run.
        #[arg(long)]
        approve: bool,
        /// List the pending-review queue instead of reviewing a single plan.
        #[arg(long)]
        queue: bool,
        /// Report the plan's review state (typed, read-only): whether a
        /// well-formed sign-off marker naming it exists, who approved it and
        /// when, and its product binding. A malformed or mismatched marker
        /// is an error, never a status.
        #[arg(long, conflicts_with_all = ["approve", "queue"])]
        status: bool,
        /// Models directory used to rank the queue by downstream blast radius.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },

    /// Compose a scoped, review-gated backfill plan for recovery.
    ///
    /// A backfill re-runs *existing* recipes over a scoped window — it never
    /// rewrites SQL. Given the affected models (explicit `--model`, or the
    /// previous run's failed models via `--from-last-run`), it composes the
    /// downstream lineage closure to rebuild, orders it topologically, scopes
    /// partitioned models to a `--from`/`--to` window, and estimates the cost.
    ///
    /// The plan is ALWAYS review-gated: `rocky apply <plan-id>` refuses it until
    /// `rocky review <plan-id> --approve` records a sign-off, regardless of
    /// policy. Once approved, execution reuses the standard run path (classified
    /// retry + failure containment).
    Backfill {
        /// A model to rebuild (repeatable). Its downstream lineage closure is
        /// rebuilt with it. Mutually exclusive with `--from-last-run`.
        #[arg(long = "model")]
        model: Vec<String>,
        /// Seed the backfill from the previous run's failed models — the
        /// contained/quarantined window a partial failure left behind.
        #[arg(long, conflicts_with = "model")]
        from_last_run: bool,
        /// Partition-window lower bound applied to partitioned models. Both
        /// bounds are required together (mirroring `rocky run --from/--to`):
        /// a lone bound would be recorded into the reviewed plan as a range
        /// but execute as "latest partition only", silently shrinking the
        /// approved scope.
        #[arg(long, requires = "to")]
        from: Option<String>,
        /// Partition-window upper bound applied to partitioned models.
        #[arg(long, requires = "from")]
        to: Option<String>,
        /// Rebuild only the named/seed models, not their downstream closure.
        #[arg(long)]
        no_downstream: bool,
        /// Models directory to compose the backfill against.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },

    /// Agent-authority policy plane — declare, enforce, audit.
    ///
    /// A `[policy]` block grades what a principal may do (allow, require
    /// review, or deny); the same evaluator is enforced at `apply`,
    /// `promote`, and the MCP write tools, and decisions are recorded to
    /// the audit ledger. `rocky policy check` explains the base decision a
    /// `(principal, capability, model)` triple resolves to — the live
    /// seams also project active freezes and autonomy-budget burn, which
    /// only tighten it. `test` pins scenarios for CI, and `freeze` is the
    /// kill switch.
    Policy {
        #[command(subcommand)]
        subcommand: PolicySubcommand,
    },

    /// Spec-driven data products — verify posture, lower, approve.
    ///
    /// A product spec (`products/<name>.toml`) declares WHAT a data
    /// product must be — grain, columns, checks, freshness,
    /// classifications — and lowers onto primitives the engine already
    /// enforces (contracts, declarative tests, sidecar metadata, policy
    /// posture). The spec introduces no new runtime semantics: a field
    /// that cannot lower is refused at parse time rather than shimmed.
    Product {
        #[command(subcommand)]
        subcommand: ProductSubcommand,
    },

    /// Drive a product's fulfillment loop as far as it can go, then
    /// stop with a precise ask (EXPERIMENTAL).
    ///
    /// One invocation advances the reconciler — elicit → approve-spec →
    /// lower → draft (worker-profile agent driver) → verify → governed
    /// propose → human review → digest-gated apply → observe — and
    /// every stop prints the state, why it stopped, and the exact next
    /// command. Exit codes: 0 = clean stop (including a `needs_input`
    /// ask and `observing`), 2 = `blocked`, 3 = parked at
    /// `applying_unknown` for a human, 4 = `observed_failing` — the plan
    /// applied and the applied output is failing a check the product
    /// declared about itself (each distinct from the generic error exit
    /// 1, so scripts can tell them apart).
    ///
    /// `rocky fulfill approve-spec <product>` is the same authority
    /// transition as `rocky product approve` — one implementation, two
    /// spellings.
    #[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
    Fulfill {
        #[command(subcommand)]
        subcommand: Option<FulfillSubcommand>,
        /// Product name (`products/<name>.toml`).
        product: Option<String>,
        /// Re-enter a blocked product after fixing the printed remedy.
        #[arg(long)]
        retry: bool,
    },

    /// Show the agent-policy decision ledger, or a subject's custody chain.
    ///
    /// Bare `rocky audit` lists every policy decision recorded at a mutating
    /// enforcement seam (`rocky apply` / promote), oldest first. Reads are
    /// never recorded, so this is the audit trail of governed mutations the
    /// policy plane evaluated.
    ///
    /// `rocky audit --for <table|run|plan>` drills into the custody chain for a
    /// single subject: who proposed the change and what policy decided, what
    /// the plan changed, which runs materialized it, what verification found,
    /// and what sits downstream in its blast radius — the alert → full-chain
    /// path in one command. A link whose signal is not recorded says so rather
    /// than fabricating a value.
    Audit {
        /// Drill into the custody chain for a single subject — a model/table
        /// name, a `run_id`, or a `plan_id`.
        #[arg(long = "for")]
        for_subject: Option<String>,
        /// Aggregate the decision ledger into a trust scorecard (acceptance /
        /// denial / escalation rates by group) instead of listing decisions.
        #[arg(long, conflicts_with = "for_subject")]
        scorecard: bool,
        /// Scorecard grouping dimension. Only meaningful with `--scorecard`.
        #[arg(long = "by", value_enum, default_value_t = ScorecardByArg::Principal, requires = "scorecard")]
        by: ScorecardByArg,
        /// Scorecard window: `all` (default), or a `<N>d` / `<N>h` duration
        /// like `30d`. Only meaningful with `--scorecard`.
        #[arg(long, requires = "scorecard")]
        window: Option<String>,
        /// List only the decisions about one product: the rows whose model
        /// is the product's output model (`product.output.model`, default
        /// the product name), read from `products/<NAME>.toml`.
        #[arg(long, conflicts_with_all = ["for_subject", "scorecard"])]
        product: Option<String>,
        /// List only the decisions one actor made: the rows whose principal
        /// id is `<ID>` (see the global `--principal-id`). `unrecorded` lists
        /// the rows written before ids existed. Ids are self-asserted and
        /// unverified. This filter reads no environment variable.
        #[arg(long, value_name = "ID", conflicts_with_all = ["for_subject", "scorecard"])]
        actor: Option<String>,
        /// List only the decisions recorded at or after this time.
        /// `YYYY-MM-DD` (00:00 UTC), an RFC 3339 timestamp with an offset, or
        /// a `<N>d` / `<N>h` duration back from now (e.g. `7d`).
        #[arg(long, value_name = "WHEN", conflicts_with_all = ["for_subject", "scorecard"])]
        since: Option<String>,
        /// Models directory used to compute the downstream blast radius.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },

    /// The governor's estate digest — what happened and what needs you.
    ///
    /// A typed projection of the state store and the policy-decision ledger
    /// over a window: decisions awaiting review (ranked), agent activity by
    /// principal, runs, drift, freshness, quality, and cost. Composed
    /// template-first from typed queries — every line cites a `run_id`,
    /// `plan_id`, or `decision_ref`, and a section whose signal is not
    /// recorded fails closed to `unavailable` rather than a false all-clear.
    ///
    /// `--output json` is the machine surface; the default (or `--output md`)
    /// renders a Slack/email-ready Markdown digest a webhook hook can post.
    Brief {
        /// Window: `last` (since the previous `--since last` digest — the
        /// stored cursor, which this advances), `24h`, or `7d`.
        #[arg(long, value_enum, default_value_t = BriefSinceArg::Last)]
        since: BriefSinceArg,
    },

    /// Evaluate standing schedule demand once and run what is due (EXPERIMENTAL).
    ///
    /// A one-shot demand reconciler: it reads each pipeline's
    /// `[pipeline.<name>.schedule]` block (`cron`, `after`, `freshness`), works
    /// out what is due right now, and runs it sequentially via child `rocky run`
    /// processes. There is no daemon — drive it from an external timer (a
    /// systemd timer, cron, or CI) on a short interval and it becomes
    /// SLO/cron/dependency scheduling with no orchestrator.
    ///
    /// Exit codes mirror `rocky run`: `0` = nothing due or all runs succeeded,
    /// `2` = at least one run failed or was partial, `1` = the tick could not
    /// proceed (config invalid, state unopenable). Note that exit `0` does NOT
    /// mean the estate is healthy — a pipeline in `failure_backoff` produces
    /// quiet exit-`0` ticks; alert on the `skipped` reasons and
    /// `consecutive_failures` in the JSON, not on exit codes alone. A tick that
    /// finds the state store held by another `rocky` process skips whole with
    /// exit `0` and a `state_busy` entry in `skipped[]` (normal contention with
    /// a live run; the next timer tick retries).
    ///
    /// Experimental while the native reconciler soaks; external orchestrators
    /// (Dagster, Airflow) remain first-class ways to run Rocky.
    Tick {
        /// Evaluate and report what would run, but execute nothing and write no
        /// state. Use it to preview a schedule before wiring the timer.
        #[arg(long)]
        dry_run: bool,
        /// Restrict the tick to a single pipeline; default = every scheduled
        /// pipeline.
        #[arg(long)]
        pipeline: Option<String>,
        /// Evaluate demand as of this RFC3339 instant instead of the wall clock.
        /// Exists for determinism (tests, replay, catch-up previews). It moves
        /// scheduling decisions only; it never ages files on disk, so it cannot
        /// expire the webhook dedup window.
        #[arg(long, hide_short_help = true)]
        now: Option<String>,
    },

    /// Validate config without connecting to any APIs
    Validate,

    /// Discover connectors and tables from the source
    Discover {
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
        /// Warm the schema cache for every discovered source.
        ///
        /// For each `(catalog, schema)` pair reachable via the source
        /// adapter, issues one `batch_describe_schema` round-trip and
        /// persists the per-table columns to `state.redb::schema_cache`.
        /// Subsequent `rocky compile` / `rocky lsp` invocations pick up
        /// the entries via the schema cache instead of typechecking
        /// leaf models as `Unknown`. Errors on individual sources are
        /// logged and skipped — one bad source does not abort the
        /// warm-up.
        #[arg(long)]
        with_schemas: bool,
        /// Write a canonical Fivetran state envelope to `<PATH>` for
        /// every Fivetran adapter declared in the project config.
        ///
        /// Single Fivetran adapter: the envelope is written to
        /// `<PATH>` directly.
        ///
        /// Multiple Fivetran adapters: each envelope is written to
        /// `<PATH>.<account_hash>.<destination_id>.json` where
        /// `account_hash` is the same short SHA-256-derived token
        /// the per-host rate-limit budget uses to namespace state
        /// files. This keeps two adapters that share a destination_id
        /// name (Fivetran destination ids are not globally unique)
        /// from racing each other on the same file.
        ///
        /// The write is idempotent: a sibling `<PATH>.blake3` file
        /// records the content hash. If the freshly-computed hash
        /// matches the on-disk value the JSON file is left alone,
        /// so downstream `stat(2)` watchers only fire when the
        /// upstream Fivetran state actually changed.
        ///
        /// Connectors whose `connectors/{id}/schemas` endpoint returns
        /// 404 (state `incomplete`/`broken`/paused-pre-schema, etc.)
        /// are excluded from the envelope's `schemas` map and logged
        /// at WARN; they still appear in `connectors` with their
        /// status fields. Exits non-zero only when every connector
        /// returns 404, so the envelope count won't always match the
        /// Fivetran UI total.
        #[arg(long, value_name = "PATH")]
        emit_fivetran_state_to: Option<PathBuf>,
        /// Skip the persistent state cache on read and force a fresh
        /// API fetch. Successful fetches still write back to the
        /// cache so a subsequent invocation picks up the fresh data.
        ///
        /// Useful when an operator suspects the cache is stale (e.g.
        /// after rolling a Fivetran credential) and wants the next
        /// envelope to come straight from the wire. The state-cache
        /// dependencies are configured via `[adapter.<name>.cache]`
        /// — see the Fivetran integration docs.
        #[arg(long)]
        no_cache: bool,
    },

    /// Generate SQL without executing (dry-run) — the deliberate, auditable
    /// first half of the two-step rollout.
    ///
    /// `rocky plan` + `rocky apply <plan-id>` is the canonical path for
    /// production and PR gating: the plan is persisted at
    /// `.rocky/plans/<plan-id>.json` so it can be inspected and reviewed
    /// before any data is touched. For local iteration where you just want
    /// the pipeline to run now, the single-step `rocky run` is the sibling.
    ///
    /// With no subcommand: emits a replication-pipeline SQL dry-run plus an
    /// optional `RunPlan` blueprint (when a `models/` directory is present).
    ///
    /// Subcommands extend the plan spine:
    ///   `rocky plan promote <branch>` — run approval + breaking-change gates
    ///   and persist a `PromotePlan` that `rocky apply <plan-id>` can execute.
    ///
    /// The flag surface mirrors `rocky run` (except `--watch`, which is
    /// inherently a runtime re-run loop with no plan/apply semantics). Each
    /// flag is captured into the persisted `RunPlan` so `rocky apply
    /// <plan-id>` replays the same intent. Flags whose semantics depend on
    /// state observed at apply time — `--resume-latest`, `--missing` — are
    /// evaluated at apply time, not plan time.
    ///
    /// Those default-plan flags are refused when a subcommand follows — the
    /// guard sits at the head of the dispatch. NOT clap's
    /// `args_conflicts_with_subcommands`: that also conflicts INHERITED GLOBALS
    /// placed before the subcommand, so `rocky plan --output json promote b`
    /// and `rocky plan --principal agent promote b` — both legitimate, both
    /// consumed by the promote path — would be refused (#1550).
    Plan {
        /// Optional subcommand (e.g. `promote`). When absent, runs the default
        /// replication dry-run plan.
        #[command(subcommand)]
        subcommand: Option<PlanSubcommand>,
        /// Filter sources by component value (e.g., --filter client=acme).
        /// Applies to the default plan subcommand only.
        #[arg(long, long_help = FILTER_LONG_HELP, global = false)]
        filter: Option<String>,
        /// Pipeline name (required if multiple pipelines are defined).
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        pipeline: Option<String>,
        /// Execute a single compiled model by name (skips replication).
        /// Alternative to --filter for model-only execution.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        model: Option<String>,
        /// dbt-style node selection (see `rocky run --select`). A persisted
        /// plan carries one model, so the selection must resolve to exactly
        /// one model; it is then planned as `--model <name>`.
        /// Applies to the default plan subcommand only.
        #[arg(short = 's', long, value_name = "SELECTOR", num_args = 1.., global = false)]
        select: Vec<String>,
        /// Remove models from `--select` (same grammar).
        /// Applies to the default plan subcommand only.
        #[arg(long, value_name = "SELECTOR", num_args = 1.., global = false)]
        exclude: Vec<String>,
        /// Git ref for `state:` selectors (default: main).
        /// Applies to the default plan subcommand only.
        #[arg(long, value_name = "REF", global = false)]
        state_ref: Option<String>,
        /// Additional governance config (JSON or @file.json), merged with defaults.
        /// Resolved at plan time and persisted into the `RunPlan` payload.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        governance_override: Option<String>,
        /// Models directory for transformation execution.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        models: Option<PathBuf>,
        /// Execute both replication and compiled models.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        all: bool,
        /// Resume a failed replication run; mints a new `run_id` and records the prior one as `resumed_from`.
        /// Mutually exclusive with `--resume-latest`, for the same reason as on
        /// `rocky run`: a plan carrying both would discard the named run id at
        /// apply time.
        /// Applies to the default plan subcommand only.
        #[arg(long, conflicts_with = "resume_latest", global = false)]
        resume: Option<String>,
        /// Resume the most recent failed replication run; mints a new `run_id` and records the prior one as `resumed_from`.
        /// Resolved against the state store at apply time.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        resume_latest: bool,
        /// Run in shadow mode: write to shadow targets instead of production.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        shadow: bool,
        /// Suffix appended to table names. Requires --shadow; conflicts with --branch.
        /// --shadow alone uses _rocky_shadow.
        /// Applies to the default plan subcommand only.
        #[arg(
            long,
            default_value = "_rocky_shadow",
            requires = "shadow",
            global = false
        )]
        shadow_suffix: String,
        /// Override schema for shadow tables. Requires --shadow; conflicts with --branch.
        /// Applies to the default plan subcommand only.
        #[arg(long, requires = "shadow", global = false)]
        shadow_schema: Option<String>,
        /// Execute the run against a named branch created with `rocky branch
        /// create`. Internally equivalent to `--shadow --shadow-schema
        /// <branch.schema_prefix>`; mutually exclusive with the shadow flags.
        /// Applies to the default plan subcommand only.
        #[arg(long, conflicts_with_all = ["shadow", "shadow_schema", "shadow_suffix"], global = false)]
        branch: Option<String>,

        // ----- time_interval partition selection -----
        /// Run a single partition by canonical key (e.g. 2026-04-07 for daily,
        /// 2026-04 for monthly). Errors if the format doesn't match the
        /// model's granularity. Mutually exclusive with --from/--to/--latest/--missing.
        /// Applies to the default plan subcommand only.
        #[arg(long, conflicts_with_all = ["from", "to", "latest", "missing"], global = false)]
        partition: Option<String>,
        /// Lower bound of a closed partition range (inclusive). Both bounds
        /// must align to the model's grain. Requires --to.
        /// Applies to the default plan subcommand only.
        #[arg(long, requires = "to", conflicts_with_all = ["partition", "latest", "missing"], global = false)]
        from: Option<String>,
        /// Upper bound of a closed partition range (inclusive). Requires --from.
        /// Applies to the default plan subcommand only.
        #[arg(long, requires = "from", conflicts_with_all = ["partition", "latest", "missing"], global = false)]
        to: Option<String>,
        /// Run the partition containing now() (UTC). Default for time_interval
        /// models when no other selection flag is given.
        /// Applies to the default plan subcommand only.
        #[arg(long, conflicts_with_all = ["partition", "from", "to", "missing"], global = false)]
        latest: bool,
        /// Run the partitions missing from the state store (computed from
        /// model's first_partition → now). Errors if first_partition is unset.
        /// Resolved against the state store at apply time.
        /// Applies to the default plan subcommand only.
        #[arg(long, conflicts_with_all = ["partition", "from", "to", "latest"], global = false)]
        missing: bool,
        /// Recompute the previous N partitions in addition to the selected
        /// ones (CLI override beats model's TOML lookback). Standard handling
        /// for late-arriving data.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        lookback: Option<u32>,
        /// Run N partitions concurrently (default 1). Warehouse-query
        /// parallelism only — state writes serialize through redb.
        /// Applies to the default plan subcommand only.
        #[arg(long, default_value = "1", global = false)]
        parallel: u32,

        /// Run all pipelines as a unified DAG, in dependency order.
        /// Each pipeline is a node; cross-pipeline `depends_on` edges define
        /// execution order. Layers run in parallel.
        ///
        /// Incompatible with `--resume` / `--resume-latest`, and with the
        /// flags the DAG runner does not apply (`--filter`, `--pipeline`,
        /// `--model`, `--models`, `--idempotency-key`,
        /// `--governance-override`, `--env`, `--all`). Rejected at parse time: a
        /// persisted `RunPlan` carrying one of those never replays it into
        /// its DAG sub-runs (see the `run_plan.dag` arm in `apply.rs`), so
        /// the plan would apply as an unscoped run of every pipeline (#3040).
        /// `ROCKY_IDEMPOTENCY_KEY` in the environment conflicts too: clap
        /// counts an env-var value as given.
        /// Applies to the default plan subcommand only.
        #[arg(
            long,
            conflicts_with_all = [
                "resume",
                "resume_latest",
                "filter",
                "pipeline",
                "model",
                "models",
                "idempotency_key",
                "governance_override",
                "env",
                "all",
            ],
            global = false
        )]
        dag: bool,

        /// Caller-supplied opaque key used to dedup this run against prior
        /// runs with the same key. Persisted into the `RunPlan`; the plan_id
        /// is a content-hash of the payload, so plans differing only by
        /// idempotency-key get distinct plan_ids — the hash discriminates.
        ///
        /// Supported on every state backend: `local` (a redb write
        /// transaction), `valkey`/`tiered` (`SET NX EX`), and `s3`/`gcs`
        /// (a conditional PUT). The initial claim is race-free on every
        /// backend; recovery from a crashed prior claim is best-effort —
        /// two callers can both adopt one stale claim.
        ///
        /// ⚠️ Keys are stored verbatim in the state store; do NOT put
        /// secrets in idempotency keys.
        ///
        /// Falls back to the `ROCKY_IDEMPOTENCY_KEY` environment variable
        /// when the flag is not given. Useful for orchestrators that
        /// already plumb an idempotency key through env (cron wrappers,
        /// Airflow pod templates, ad-hoc CI bash scripts).
        /// Applies to the default plan subcommand only.
        #[arg(
            long,
            value_name = "KEY",
            env = "ROCKY_IDEMPOTENCY_KEY",
            global = false
        )]
        idempotency_key: Option<String>,

        /// Scope the governance preview (`mask_actions`) to a specific
        /// environment. When set, `[mask.<env>]` overrides from
        /// `rocky.toml` overlay the workspace `[mask]` defaults in the
        /// preview — matches the shape `rocky compliance --env <name>`
        /// already uses. Classification tagging and retention policies
        /// are env-invariant and previewed regardless.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        env: Option<String>,

        /// Also run the typed-IR breaking-change classifier against `--base`
        /// and attach the change-impact verdict under `breaking_verdict` in
        /// the JSON output (and a `-- semantic verdict --` block in text
        /// mode).
        ///
        /// Decision-support only: the verdict NEVER gates the plan — planned
        /// statements and the exit code are unchanged even on a `breaking`
        /// finding, and the verdict is omitted (never fabricated) when no
        /// baseline is available. The classifier diffs OUTPUT SCHEMA and is
        /// blind to schema-stable value changes (a WHERE / JOIN-key / CASE
        /// rewrite that changes values but not the schema). The hard gate
        /// lives on `rocky plan promote`.
        /// Applies to the default plan subcommand only.
        #[arg(long, global = false)]
        semantic: bool,
        /// State the intent of this change, and check it on the data.
        /// **Experimental.** The only value is `refactor`: the change must
        /// keep each changed model's output schema and rows. Rocky runs
        /// each changed model's SQL from `--base` and from the working tree,
        /// with read-only statements, and compares the outputs exactly. It
        /// creates no table. The result goes under `intent_check` in the
        /// JSON output.
        ///
        /// Report-only: the verdict relaxes no gate and never changes the
        /// exit code. The intent is recorded in the persisted plan; the
        /// verdict is not. DuckDB targets only; other adapters report
        /// `unverified`. Works where `rocky plan --model` works.
        /// Applies to the default plan subcommand only.
        #[arg(long, value_enum, global = false)]
        intent: Option<rocky_cli::output::PlanIntent>,
        /// Git ref the working tree is compared against (default: main).
        /// Used by `--semantic`, by `--intent`, and by the change
        /// classification embedded in every persisted run plan.
        /// Applies to the default plan subcommand only.
        #[arg(long, default_value = "main", global = false)]
        base: String,
        /// How the plan's `cost_preview` is estimated.
        ///
        /// `heuristic` (default) uses Rocky's offline cost model over the
        /// compiled DAG and never contacts the warehouse. `adapter` asks the
        /// warehouse to estimate each planned model's generated SQL
        /// (`EXPLAIN` or a dry run, as `rocky estimate` does) and falls back
        /// to the heuristic for any model it cannot estimate. Either way the
        /// preview is report-only and never changes the plan or the exit code.
        /// Applies to the default plan subcommand only.
        #[arg(long, value_enum, default_value = "heuristic", global = false)]
        cost_estimate: CostEstimateMode,
    },

    /// Execute the full pipeline in one step: discover → drift → create → copy → check.
    ///
    /// `rocky run` is the imperative single-step path — a fused plan+apply for
    /// local development and automation where you want the pipeline to execute
    /// now. For deliberate, auditable rollouts (production, PR gating) use the
    /// two-step `rocky plan` + `rocky apply <plan-id>`, which persists the plan
    /// at `.rocky/plans/<plan-id>.json` so it can be reviewed before it runs.
    Run {
        /// Filter sources by component value (e.g., --filter client=acme)
        #[arg(long, long_help = FILTER_LONG_HELP)]
        filter: Option<String>,
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
        /// Execute a single compiled model by name (skips replication).
        /// Alternative to --filter for model-only execution.
        #[arg(long)]
        model: Option<String>,
        /// `--select` / `--exclude` build the selected transformation models
        /// (skips replication). Unselected upstreams are read as they exist
        /// in the warehouse (dbt semantics); combine with `--defer` to read
        /// them from production. A selection of one model runs exactly like
        /// `--model`.
        #[command(flatten)]
        selection: SelectArgs,
        /// Contracts directory for this run's compiles. Defaults to the
        /// project `contracts/` directory beside the models directory. With
        /// `--model` and `--pipeline` it also requires the selected model to
        /// have a contract there.
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Additional governance config (JSON or @file.json), merged with defaults
        #[arg(long)]
        governance_override: Option<String>,
        /// Models directory for transformation execution
        #[arg(long)]
        models: Option<PathBuf>,
        /// Execute both replication and compiled models
        #[arg(long)]
        all: bool,
        /// Resume a failed replication run; mints a new `run_id` and records the prior one as `resumed_from`.
        /// Mutually exclusive with `--resume-latest`: the resolver gives
        /// `--resume-latest` precedence, so accepting both silently discarded
        /// the run id the operator actually named.
        #[arg(long, conflicts_with = "resume_latest")]
        resume: Option<String>,
        /// Resume the most recent failed replication run; mints a new `run_id` and records the prior one as `resumed_from`
        #[arg(long)]
        resume_latest: bool,
        /// Rerun the failed and never-built models of a failed transformation
        /// run. Without a value, the run is the latest of the pipeline (and
        /// `--branch`) that did not succeed; with one, that run. A model is
        /// not rerun when the run built it with the SQL it has now; the models
        /// downstream of a rerun model are rerun too. A model the run skipped
        /// as unchanged or reused is rebuilt. Retrying a failed retry rebuilds
        /// the models the first run built. Needs a local `[state]` backend. Refuses
        /// when the run succeeded or nothing is left to retry. Not `--resume`:
        /// it re-selects models and keeps no checkpoint.
        #[arg(
            long,
            value_name = "RUN_ID",
            num_args = 0..=1,
            conflicts_with_all = [
                "resume", "resume_latest", "watch", "dag", "model", "select", "exclude", "shadow",
                "shadow_schema", "defer", "defer_to", "defer_to_state", "defer_run_id",
            ],
        )]
        retry_failed: Option<Option<String>>,
        /// Run in shadow mode: write to shadow targets instead of production
        #[arg(long)]
        shadow: bool,
        /// Keep shadow objects after the run so a separate `rocky compare` can read them.
        #[arg(long, requires = "shadow", conflicts_with = "watch")]
        keep_shadow: bool,
        /// Suffix appended to table names. Requires --shadow; conflicts with --branch.
        /// --shadow alone uses _rocky_shadow.
        #[arg(long, default_value = "_rocky_shadow", requires = "shadow")]
        shadow_suffix: String,
        /// Override schema for shadow tables. Requires --shadow; conflicts with --branch.
        #[arg(long, requires = "shadow")]
        shadow_schema: Option<String>,
        /// Execute the run against a named branch created with `rocky branch
        /// create`. Internally equivalent to `--shadow --shadow-schema
        /// <branch.schema_prefix>`; mutually exclusive with the shadow flags.
        #[arg(long, conflicts_with_all = ["shadow", "shadow_schema", "shadow_suffix"])]
        branch: Option<String>,

        // ----- time_interval partition selection -----
        /// Run a single partition by canonical key (e.g. 2026-04-07 for daily,
        /// 2026-04 for monthly). Errors if the format doesn't match the
        /// model's granularity. Mutually exclusive with --from/--to/--latest/--missing.
        #[arg(long, conflicts_with_all = ["from", "to", "latest", "missing"])]
        partition: Option<String>,
        /// Lower bound of a closed partition range (inclusive). Both bounds
        /// must align to the model's grain. Requires --to.
        #[arg(long, requires = "to", conflicts_with_all = ["partition", "latest", "missing"])]
        from: Option<String>,
        /// Upper bound of a closed partition range (inclusive). Requires --from.
        #[arg(long, requires = "from", conflicts_with_all = ["partition", "latest", "missing"])]
        to: Option<String>,
        /// Run the partition containing now() (UTC). Default for time_interval
        /// models when no other selection flag is given.
        #[arg(long, conflicts_with_all = ["partition", "from", "to", "missing"])]
        latest: bool,
        /// Run the partitions missing from the state store (computed from
        /// model's first_partition → now). Errors if first_partition is unset.
        #[arg(long, conflicts_with_all = ["partition", "from", "to", "latest"])]
        missing: bool,
        /// Recompute the previous N partitions in addition to the selected
        /// ones (CLI override beats model's TOML lookback). Standard handling
        /// for late-arriving data.
        #[arg(long)]
        lookback: Option<u32>,
        /// Concurrency for warehouse-bound work (default 4; pass
        /// `--parallel 1` for one model or partition at a time, or any N to
        /// override). It does NOT bound a replication pipeline's table
        /// fan-out, which comes from that pipeline's `[execution] concurrency`
        /// (default 32).
        /// Drives both per-partition execution for `time_interval` models
        /// and intra-layer concurrency for transformation models: models in
        /// the same dependency layer run up to N at a time, with a barrier
        /// at each layer boundary. Warehouse-query parallelism only — state
        /// writes serialize through redb, and DuckDB always runs serial.
        ///
        /// Under `--dag` it bounds how many NODES run at once — each sub-run
        /// executes one partition at a time, so the flag is not multiplied
        /// inside a node. It is a ceiling on nodes, not on every warehouse
        /// query: a replication node still uses its pipeline's `[execution]
        /// concurrency` for table fan-out, which `--parallel` has never
        /// governed on either path (#1288).
        ///
        /// Left unset, `--dag` keeps its historical UNBOUNDED node fan-out
        /// rather than adopting the default of 4 — capping a wide DAG that
        /// runs today would be a silent slowdown, so the bound applies only
        /// when you ask for it. The non-`--dag` default is unchanged at 4.
        #[arg(long)]
        parallel: Option<u32>,

        /// Run all pipelines as a unified DAG, in dependency order.
        /// Each pipeline is a node; cross-pipeline `depends_on` edges define
        /// execution order. Layers run in parallel.
        ///
        /// Incompatible with `--resume` / `--resume-latest`, and with the
        /// flags the DAG runner does not apply (`--filter`, `--pipeline`,
        /// `--model`, `--idempotency-key`, `--governance-override`, `--env`,
        /// `--all`). Rejected at parse time. The runner takes none of those arguments
        /// and its sub-runner passes `None` for each (a DAG sub-run
        /// reconciles no masks, so `--env` has nothing to scope), so the
        /// combination used to run every pipeline unscoped while reporting
        /// success — the #1543 fail-open shape, on the widest-blast-radius
        /// path (#3040). `ROCKY_IDEMPOTENCY_KEY` in the environment conflicts
        /// too: clap counts an env-var value as given. Same reasoning as the
        /// `--models` bail below.
        #[arg(
            long,
            conflicts_with_all = [
                "resume",
                "resume_latest",
                "filter",
                "pipeline",
                "model",
                "idempotency_key",
                "governance_override",
                "env",
                "all",
            ]
        )]
        dag: bool,

        /// Caller-supplied opaque key used to dedup this run against prior
        /// runs with the same key. If a prior run with this key completed
        /// successfully (or any terminal status under `dedup_on = "any"`),
        /// this call exits early with `status = skipped_idempotent` and no
        /// work is done. If another caller currently holds the key's
        /// in-flight claim, exits with `skipped_in_flight`.
        ///
        /// Supported on every state backend: `local` (a redb write
        /// transaction), `valkey`/`tiered` (`SET NX EX`), and `s3`/`gcs`
        /// (a conditional PUT). The initial claim is race-free on every
        /// backend; recovery from a crashed prior claim is best-effort —
        /// two callers can both adopt one stale claim.
        ///
        /// ⚠️ Keys are stored verbatim in the state store; do NOT put
        /// secrets in idempotency keys.
        ///
        /// Falls back to the `ROCKY_IDEMPOTENCY_KEY` environment variable
        /// when the flag is not given. Useful for orchestrators that
        /// already plumb an idempotency key through env (cron wrappers,
        /// Airflow pod templates, ad-hoc CI bash scripts).
        #[arg(long, value_name = "KEY", env = "ROCKY_IDEMPOTENCY_KEY")]
        idempotency_key: Option<String>,

        /// Scope the post-DAG governance reconcile to a specific
        /// environment. Flows into the masking resolver
        /// (`resolve_mask_for_env`) so `[mask.<env>]` overrides overlay
        /// the workspace `[mask]` defaults during
        /// `apply_masking_policy`. Classification tagging and retention
        /// policies are env-invariant (no `[classification.<env>]` /
        /// `[retention.<env>]` shapes exist); role-graph reconcile is
        /// also env-invariant. Matches `rocky plan --env` and `rocky
        /// compliance --env`.
        #[arg(long)]
        env: Option<String>,

        /// Re-run the pipeline whenever a watched model file changes;
        /// Ctrl-C to stop.
        ///
        /// Watches the rocky.toml. It also watches the directory passed
        /// with `--models`, when that directory exists. Without `--models`,
        /// it watches the models glob base of each transformation pipeline
        /// (only the `--pipeline` one, when named) that exists at startup.
        /// A directory inside another watched one is not watched twice.
        /// Filesystem events are debounced for ~200 ms so a
        /// quick burst of editor saves triggers exactly one re-run. With
        /// `--output json`, each iteration emits one `RunOutput` JSON
        /// object on stdout (newline-delimited stream); banner / change
        /// notices are written to stderr.
        ///
        /// v0 limitations: incompatible with `--dag`, `--resume` /
        /// `--resume-latest`, `--idempotency-key`, and `--model`. Each is
        /// rejected at parse time.
        #[arg(
            long,
            conflicts_with_all = [
                "dag",
                "resume",
                "resume_latest",
                "idempotency_key",
                "model",
            ],
        )]
        watch: bool,

        /// Build only the selected models locally, resolving unbuilt upstream
        /// `ref()`s to an existing (production) schema — the dbt-style "defer"
        /// dev convenience.
        ///
        /// Takes effect together with `--model <name>`: the selected model
        /// builds normally, while its bare references to models you did NOT
        /// build are qualified to the deferred upstream's own target schema
        /// (its production home) so they read existing tables instead of
        /// failing on a missing local table. Without `--model`, a full run
        /// builds every model and there is nothing to defer, so the flag is
        /// inert. Default OFF ⇒ behavior is unchanged.
        ///
        /// Applies to transformation models. Mutually exclusive with `--dag`
        /// (cross-pipeline defer is out of scope).
        #[arg(long, conflicts_with = "dag")]
        defer: bool,

        /// Schema the deferred upstream `ref()`s resolve to when `--defer` is
        /// set. Defaults to each unbuilt upstream's own configured target
        /// schema (its production home); pass this to point every deferred
        /// reference at a single schema instead (catalog + table preserved).
        #[arg(long, value_name = "SCHEMA", requires = "defer")]
        defer_to: Option<String>,

        /// Saved production state the deferred upstreams resolve from when
        /// `--defer` is set: the path of a Rocky state store file, for
        /// example a copy of production's `.rocky-state.redb`.
        ///
        /// Each unbuilt upstream a selected model reads resolves to the table
        /// the newest successful production run in that store recorded for
        /// it (catalog, schema and table). The store is opened read-only. The
        /// run refuses before any write when the store is missing, has an
        /// incompatible state schema version, or has no recorded table for a
        /// needed upstream. Mutually exclusive with `--defer-to`.
        #[arg(
            long,
            value_name = "PATH",
            requires = "defer",
            conflicts_with = "defer_to"
        )]
        defer_to_state: Option<PathBuf>,

        /// Read deferred upstreams only from this production run in the
        /// `--defer-to-state` store, instead of the newest run that built each
        /// upstream.
        #[arg(long, value_name = "RUN_ID", requires = "defer_to_state")]
        defer_run_id: Option<String>,

        /// Skip re-materializing transformation models whose logic and
        /// upstream data both appear unchanged since the last successful
        /// build.
        ///
        /// This is a best-effort optimization, NOT a guarantee of result-
        /// equivalence. A model is eligible only when its SQL is provably
        /// deterministic (no `CURRENT_TIMESTAMP`, `RANDOM()`, unresolved
        /// UDFs, …) and it uses a plain materialization strategy; anything
        /// non-deterministic, ambiguous, or unverifiable always rebuilds.
        /// Per-model `[skip]` sidecar blocks can opt an individual model in
        /// or out. Turns the gate on for this invocation regardless of the
        /// `[run] skip_unchanged` config value. Use `--force-rebuild` to
        /// override.
        #[arg(long)]
        skip_unchanged: bool,

        /// Force every selected model to build, bypassing the
        /// `--skip-unchanged` gate AND the content-addressed column-level
        /// skip entirely. The escape hatch when you want a guaranteed rebuild
        /// (e.g. after a non-logic change the IR hash can't see, like a UDF
        /// redefinition or a session-setting change).
        #[arg(long)]
        force_rebuild: bool,

        /// Evaluate each built model's `[[tests]]` against the table the run
        /// just wrote, before its downstream models build. `off` runs no
        /// test. `report` records the results in `test_results` and never
        /// fails a model. `enforce` also fails the model on an error-severity
        /// test that fails or cannot run, so its downstream does not build;
        /// the table it wrote stays in place. A warning-severity test never
        /// fails a model. Overrides `[run] tests_on_run` for this invocation.
        #[arg(long, value_enum, value_name = "MODE")]
        tests: Option<TestsModeArg>,

        /// Batch each built model's default-config `unique` tests into one
        /// query, and its `not_null` tests into another, when it has at
        /// least two of that type. A test with `severity = "warning"`, a
        /// `filter` or a `composite` test still runs alone. If a batch query fails, its tests
        /// rerun one by one. The per-test results are the same; only the
        /// number of queries changes. Off by default.
        #[arg(long)]
        batch_tests: bool,

        /// Disable content-addressed reuse for this invocation, even when
        /// `[reuse]` is enabled in config.
        ///
        /// When `[reuse]` is on, a content-addressed model whose declared
        /// inputs byte-for-byte match a prior strong run may point a new Delta
        /// commit at that run's already-written parquet instead of executing
        /// its SQL — a fail-closed decision that BUILDs on any doubt. This
        /// flag is the escape hatch that forces every content-addressed model
        /// to BUILD, parallel to `--force-rebuild` for `--skip-unchanged`: it
        /// disables both the point-to reuse decision and the `[reuse]
        /// column_level` skip. Default OFF.
        #[arg(long)]
        no_reuse: bool,

        /// Force a full replication pass for this invocation, disabling
        /// `[pipeline] prune_unchanged` skip-unchanged pruning even when the
        /// config opts in. Use after a manual target-side mutation to re-copy
        /// every table regardless of whether its source changed. No effect
        /// when `prune_unchanged` is off. Default OFF.
        #[arg(long)]
        no_prune: bool,

        /// Do not start a source sync for this run, even when
        /// `[pipeline.<name>.source.discovery.sync] trigger = true`. The run
        /// still waits for a sync that is already running. Does not change
        /// `sync_trigger` in `rocky discover`; set `trigger = false` in the
        /// config for that. Default OFF.
        #[arg(long)]
        no_sync_trigger: bool,

        /// Rebuild transformation `incremental` models from scratch with
        /// `CREATE OR REPLACE TABLE ... AS`, resolving every
        /// `@incremental_filter` to `TRUE`. Other strategies are unaffected:
        /// `merge` / `delete_insert` SQL often selects only recent rows, so
        /// rebuilding from it could drop history. Also turns off the
        /// `--skip-unchanged` gate. Default OFF.
        #[arg(long)]
        full_refresh: bool,

        /// Refuse the run when the config defines any `[hook]` command or
        /// `[hook.webhooks]` entry that would fire, before anything fires.
        /// For CI jobs that run a config they do not trust, such as a pull
        /// request's `rocky.toml`; the `rocky-preview` action passes it by
        /// default. Not supported with `--watch`. Default OFF.
        #[arg(long, conflicts_with = "watch")]
        refuse_hooks: bool,

        /// Per-run variable substituted into model SQL. Repeatable:
        /// `--var region=us --var since=2024-01-01`.
        ///
        /// Each occurrence of the marker `@var(name)` in a model's SQL is
        /// replaced with the supplied value at compile time (the operator owns
        /// any quoting, e.g. `where region = '@var(region)'`). A reference may
        /// carry an inline default — `@var(name, default)` — used when the var
        /// is not passed. A `@var(name)` with no value and no default is a
        /// compile error naming the variable.
        ///
        /// The value may contain `=` (split is on the first `=` only). This is
        /// distinct from `${ENV}` config-time interpolation in `rocky.toml`.
        #[arg(long = "var", value_name = "NAME=VALUE")]
        var: Vec<String>,

        /// Audited disaster-recovery escape hatch: treat a failed remote-state
        /// download as an intentional fresh start. Requires a remote `[state]`
        /// backend (s3, gcs, valkey, or tiered).
        ///
        /// By default a failed download leaves the local ledger explicitly
        /// non-authoritative (fail-closed): auto-applies are refused and the
        /// run's state uploads are suppressed so local state is never pushed
        /// over a remote it could not read. When the remote is known-gone and
        /// the estate is being rebuilt, this flag asserts the fresh start is
        /// deliberate — the run proceeds with a trusted empty ledger, uploads
        /// re-enabled, and a structured audit record is emitted. It never
        /// overrides the governed-run fail-closed bail.
        #[arg(long, conflicts_with_all = ["dag", "watch"])]
        assume_fresh_state: bool,
    },

    /// Compare shadow tables against production tables
    Compare {
        /// Filter sources by component value (e.g., --filter client=acme)
        #[arg(long, long_help = FILTER_LONG_HELP)]
        filter: Option<String>,
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
        /// Suffix used in shadow mode (default: _rocky_shadow)
        #[arg(long, default_value = "_rocky_shadow")]
        shadow_suffix: String,
        /// Schema override used in shadow mode
        #[arg(long)]
        shadow_schema: Option<String>,
        /// Comparison thresholds as JSON (e.g., '{"row_count_diff_pct_fail": 0.05}')
        #[arg(long)]
        thresholds: Option<String>,
    },

    /// Load files (CSV, Parquet, JSONL) from a directory into the warehouse
    Load {
        /// Source directory containing data files (overrides pipeline config)
        #[arg(long)]
        source_dir: Option<PathBuf>,
        /// File format: csv, parquet, jsonl (default: auto-detect from extension)
        #[arg(long)]
        format: Option<String>,
        /// Target table name (default: derived from file name)
        #[arg(long)]
        target: Option<String>,
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
        /// Truncate target table(s) before loading
        #[arg(long)]
        truncate: bool,
        /// Run the child connector `[connector.<name>]` once and load the
        /// Parquet files it writes into its target table. Cannot be combined
        /// with the per-file options above.
        #[arg(
            long,
            value_name = "NAME",
            conflicts_with_all = ["source_dir", "format", "target", "pipeline", "truncate"]
        )]
        connector: Option<String>,
    },

    /// Scaffold and test child connectors.
    ///
    /// A child connector is a program `rocky load --connector <name>` runs.
    /// It writes Parquet files and a result file; Rocky loads the files and
    /// saves the connector's state.
    Connector {
        #[command(subcommand)]
        subcommand: ConnectorSubcommand,
    },

    /// Load CSV seed files into the warehouse
    Seed {
        /// Seeds directory (default: seeds/)
        #[arg(long, default_value = "seeds")]
        seeds: PathBuf,
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
        /// Load only a specific seed by name
        #[arg(long)]
        filter: Option<String>,
    },

    /// Execute SCD Type 2 snapshot pipeline (history-preserving MERGE)
    Snapshot {
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
        /// Show generated SQL without executing
        #[arg(long)]
        dry_run: bool,
    },

    /// Generate project documentation: a static site, or Parquet tables
    ///
    /// The default writes a navigable site (model and source pages, search,
    /// an interactive lineage graph) into a directory. It needs no server and
    /// makes no network requests. `--output-path` ending in `.html` writes a
    /// single-page catalog instead. `--format parquet` writes the compiled
    /// project graph as Parquet tables (models, columns, edges,
    /// column_lineage, tests, contracts, sources, consumers) that DuckDB can query.
    Docs {
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// Output directory for the site and for Parquet tables, or a file
        /// ending in `.html` for a single-page catalog (default: docs/site)
        #[arg(long = "output-path", default_value = "docs/site")]
        output_path: PathBuf,
        /// Output shape: `site` (default) or `parquet`
        #[arg(long, value_enum, default_value = "site")]
        format: rocky_cli::commands::DocsFormat,
        /// Directory of `<model>.contract.toml` files to show as contracts,
        /// in addition to contracts that sit next to a model
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Per-run variable substituted into model SQL (repeatable), as in
        /// `rocky compile --var`. Column metadata comes from an offline
        /// compile; a required `@var(name)` left unset is a compile error,
        /// and docs then render without column tables.
        #[arg(long = "var", value_name = "NAME=VALUE")]
        var: Vec<String>,
        #[command(flatten)]
        selection: SelectArgs,
    },

    /// Inspect or manage the state store.
    ///
    /// Bare `rocky state` shows stored watermarks (the default since
    /// before Arc 7). Subcommands cover schema-cache maintenance and
    /// similar targeted operations.
    State {
        #[command(subcommand)]
        action: Option<StateAction>,
    },

    /// Compile models: resolve dependencies, type check, validate contracts
    Compile {
        /// Models directory. Without it, every transformation pipeline's
        /// models compile together, in one project graph (a project with no
        /// transformation pipeline reads `models`).
        #[arg(long)]
        models: Option<PathBuf>,
        /// Contracts directory
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Filter to a single model (exact name). Cannot be combined with
        /// `--select`.
        #[arg(long)]
        model: Option<String>,
        #[command(flatten)]
        selection: SelectArgs,
        /// Show expanded SQL after macro substitution
        #[arg(long)]
        expand_macros: bool,
        /// Reject non-portable SQL constructs for the given warehouse
        /// target. Emits error-severity P001 diagnostics (Arc 6).
        #[arg(long, value_enum)]
        target_dialect: Option<TargetDialect>,
        /// Run `data/seed.sql` against an in-memory DuckDB before compiling
        /// and use its `information_schema` as the source-of-truth for
        /// raw source schemas. Turns leaf .sql models from `Unknown`
        /// columns into concrete types.
        #[arg(long)]
        with_seed: bool,

        /// Treat every known source schema as authoritative: a direct
        /// reference to a column the source lacks is the E041 error even when
        /// the schema came from a seed (`--with-seed`) or an untrusted cache
        /// entry, which otherwise warn with W041. A read of a table missing
        /// from a known schema is the E045 error instead of the W045 warning.
        /// Same as `[cache.schemas] strict_sources = true`.
        #[arg(long)]
        strict_sources: bool,

        /// Refuse a contract column whose declared type Rocky cannot check:
        /// the `I003` info note becomes the `E059` error, which names the
        /// model, the column and why its type is unknown. Same as
        /// `[contracts] strict = true`.
        #[arg(long)]
        strict_contracts: bool,

        /// Per-run variable substituted into model SQL (repeatable). Resolves
        /// `@var(name)` markers to the supplied value so `rocky compile` type-
        /// checks the same SQL `rocky run --var …` would execute. A required
        /// `@var(name)` with no value and no inline default is a compile error.
        #[arg(long = "var", value_name = "NAME=VALUE")]
        var: Vec<String>,

        /// Treat these warning codes as errors (comma-separated or
        /// repeatable), e.g. `--deny-warnings W042,W043`. A listed warning
        /// is reported at error severity and fails the compile.
        #[arg(long = "deny-warnings", value_name = "CODES", value_delimiter = ',')]
        deny_warnings: Vec<String>,

        /// EXPERIMENTAL. Attach to a dbt project instead of reading Rocky
        /// models: read `<DIR>/target/manifest.json` (and `run_results.json`)
        /// on every invocation, translate it in memory with the
        /// `rocky import-dbt` rules, and compile the result. Writes nothing
        /// under `<DIR>`; ignores `--config`. Refuses what `import-dbt`
        /// refuses.
        #[arg(
            long = "dbt-project",
            value_name = "DIR",
            conflicts_with_all = ["models", "with_seed"]
        )]
        dbt_project: Option<PathBuf>,
    },

    /// Publish a snapshot of this project's compiled IR for consumers to
    /// vendor (cross-team contracts).
    ///
    /// Compiles the project and writes its typed `ProjectIr` as JSON. A
    /// consumer project vendors that file and references it via an
    /// `[imports.<name>]` block; the consumer's `rocky compile` then fails
    /// (E030) if this project drops a column the consumer still reads. Use
    /// `--with-seed` so the snapshot carries concrete column types — without
    /// it, the contract has nothing to check against.
    PublishIr {
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// Contracts directory
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Output path for the snapshot JSON file
        #[arg(long, default_value = "project-ir.json")]
        out: PathBuf,
        /// Run `data/seed.sql` against an in-memory DuckDB before compiling
        /// so leaf models resolve concrete column types in the snapshot.
        #[arg(long)]
        with_seed: bool,
    },

    /// Maintain `[imports.<name>]` producer-contract baselines/pins.
    Imports {
        #[command(subcommand)]
        action: ImportsAction,
    },

    /// Show the full unified DAG (all pipeline stages and dependencies)
    Dag {
        /// Models directory. Omit to use each transformation pipeline's own
        /// configured `models` location — which is what `rocky run --dag` does,
        /// and what makes the two agree. Passing this overrides the location
        /// for EVERY transformation pipeline, so a project with more than one
        /// is refused rather than silently building each model twice (#1261).
        #[arg(long)]
        models: Option<PathBuf>,
        /// Seeds directory
        #[arg(long)]
        seeds: Option<PathBuf>,
        /// Contracts directory
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Include column-level lineage edges (requires compilation)
        #[arg(long)]
        column_lineage: bool,
    },

    /// Emit the runnable SQL each transformation model would produce.
    ///
    /// Compiles the project offline (no warehouse connection, no engine to
    /// run it) and renders the dialect-correct SQL — the same SQL `rocky run`
    /// would execute, including declared surrogate-key columns. The dialect is
    /// the configured target adapter (from `rocky.toml`), defaulting to DuckDB.
    /// This is the tested exit path: a project always reduces to plain SQL
    /// files you can run directly or hand to a dbt / hand-SQL fallback, so
    /// depending on Rocky is never a one-way door.
    EmitSql {
        /// Models directory. Default: `models`, or the `--pipeline`'s own
        /// configured models location when `--pipeline` is given.
        #[arg(long)]
        models: Option<PathBuf>,
        /// Filter to a single model (exact name). Cannot be combined with
        /// `--select`.
        #[arg(long)]
        model: Option<String>,
        #[command(flatten)]
        selection: SelectArgs,
        /// Write one `<model>.sql` file per model into this directory.
        /// When omitted, the concatenated SQL is printed to stdout.
        #[arg(long)]
        out_dir: Option<PathBuf>,

        /// Per-run variable substituted into model SQL (repeatable). Resolves
        /// `@var(name)` markers to the supplied value (or inline default) so
        /// the emitted SQL shows the resolved text.
        #[arg(long = "var", value_name = "NAME=VALUE")]
        var: Vec<String>,

        /// Transformation pipeline whose target adapter (and so SQL dialect)
        /// the SQL is emitted for. Required if the project defines more than
        /// one transformation pipeline. Without `--models`, the pipeline's own
        /// models location is used.
        #[arg(long)]
        pipeline: Option<String>,
    },

    /// Emit a project-wide column-level lineage snapshot.
    ///
    /// Walks the SemanticGraph and writes a persisted catalog artifact
    /// (default: `./.rocky/catalog/`) so any non-Rocky consumer can
    /// read column-level lineage without invoking the engine. The
    /// snapshot is emitted as `catalog.json` (single-file front door),
    /// `edges.parquet` (one row per column-lineage edge), and
    /// `assets.parquet` (one row per asset column). Use `--format` to
    /// restrict the output to a single artefact family.
    Catalog {
        /// Models directory.
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// Output directory for the catalog artifacts.
        ///
        /// Defaults to `./.rocky/catalog/`. The JSON file is written
        /// to `<out>/catalog.json`; the Parquet files to
        /// `<out>/edges.parquet` and `<out>/assets.parquet`.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Which artefact family to emit.
        ///
        /// `json` writes only `catalog.json`; `parquet` writes only
        /// `edges.parquet` + `assets.parquet`; `both` (the default)
        /// writes all three.
        #[arg(long, value_enum, default_value_t = CatalogFormatArg::Both)]
        format: CatalogFormatArg,
        /// Scope the snapshot to a single warehouse catalog.
        ///
        /// Mirrors `compact --catalog` and `archive --catalog`. When
        /// set, only assets whose FQN sits in the named catalog are
        /// emitted, and edges referencing dropped assets are pruned.
        #[arg(long)]
        catalog: Option<String>,
    },

    /// Show column-level lineage for a model
    Lineage {
        /// Model name (or model.column)
        target: String,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// Specific column to trace
        #[arg(long)]
        column: Option<String>,
        /// Output format: "dot" for Graphviz
        #[arg(long)]
        format: Option<String>,
        /// Trace downstream (consumers) instead of upstream (sources).
        /// Mutually exclusive with --upstream; default is upstream.
        #[arg(long, conflicts_with = "upstream")]
        downstream: bool,
        /// Trace upstream (sources). Default when neither is set; use this
        /// flag for explicitness in scripted callers.
        #[arg(long)]
        upstream: bool,
    },

    /// Generate a model from natural language intent using AI
    Ai {
        /// Natural language description of what to generate
        intent: String,
        /// Output format: "rocky" or "sql"
        #[arg(long)]
        format: Option<String>,
        /// Models directory (compiled to ground the prompt in real schemas,
        /// and the destination directory for the generated body + sidecar).
        /// If the directory doesn't exist or fails to compile, generation
        /// proceeds without schema context.
        #[arg(long, default_value = "models")]
        models: String,
        /// Materialization strategy for the generated model. Written into
        /// the emitted `.toml` sidecar's `[strategy]` block.
        ///
        /// Accepted: `full_refresh` (default), `merge`.
        /// `incremental` is refused: on a transformation model it re-inserts
        /// every row on each run (E037). `ephemeral` is refused: a generated
        /// model has no consumer yet to inline it into. Other
        /// strategies in `StrategyConfig` (`time_interval`, `delete_insert`,
        /// `microbatch`) require richer flag plumbing and are deliberately
        /// out of scope for this first cut.
        #[arg(long, default_value = "full_refresh")]
        materialization: String,
        /// Required for `--materialization merge`. Columns that uniquely
        /// identify a row for upsert. Maps to `[strategy] unique_key` in
        /// the emitted sidecar TOML.
        ///
        /// Accepts a comma-separated list (`--unique-key id,created_at`)
        /// or repeated flags (`--unique-key id --unique-key created_at`).
        /// Omitting the flag for `--materialization merge` emits an
        /// incomplete sidecar that `rocky run` will reject until you fill
        /// in `unique_key` by hand.
        #[arg(long, value_delimiter = ',', num_args = 0..)]
        unique_key: Vec<String>,
        /// Target table coordinates as `catalog.schema.table`. Defaults to
        /// `generated.ai.<model_name>`, matching the in-memory default
        /// used during AI compile-verify.
        #[arg(long)]
        target: Option<String>,
        /// Overwrite an existing body or sidecar file at the destination
        /// path. Without this flag, an existing file fails the command
        /// loudly so generated output never silently clobbers user-authored
        /// models.
        #[arg(long)]
        overwrite: bool,
    },

    /// Detect schema changes and propose intent-guided model updates
    AiSync {
        /// Apply proposed changes (default: dry run)
        #[arg(long)]
        apply: bool,
        /// Filter to specific model
        #[arg(long)]
        model: Option<String>,
        /// Only show models that have intent metadata
        #[arg(long)]
        with_intent: bool,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: String,
    },

    /// Generate intent descriptions from existing model code
    AiExplain {
        /// Model name to explain
        model: Option<String>,
        /// Explain all models without intent
        #[arg(long)]
        all: bool,
        /// Save generated intent to TOML config
        #[arg(long)]
        save: bool,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: String,
    },

    /// Generate test assertions from model intent
    AiTest {
        /// Model name to generate tests for
        model: Option<String>,
        /// Generate tests for all models
        #[arg(long)]
        all: bool,
        /// Save tests to tests/ directory
        #[arg(long)]
        save: bool,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: String,
    },

    /// AI-draft a data contract and matching data checks from a model's
    /// observed data
    AiContract {
        /// Model whose target table to profile and draft a contract for
        model: String,
        /// Save the contract to `<model>.contract.toml` beside the model file,
        /// and add the checks to the model's sidecar as `[[tests]]` blocks
        /// (default: print both to stdout)
        #[arg(long)]
        save: bool,
        /// Include observed cell VALUES (min/max + low-cardinality domain
        /// samples) in the prompt sent to Anthropic. Off by default — only
        /// schema and aggregate statistics (row/null/distinct counts) leave
        /// the machine. Opt in when sending sample values is acceptable.
        #[arg(long)]
        with_data: bool,
        /// Models directory (compiled to obtain the model's inferred schema)
        #[arg(long, default_value = "models")]
        models: String,
    },

    /// Profile a model's target table per column — row/null/distinct/min/max
    /// (a full table scan)
    Profile {
        /// Model whose target table to profile
        model: String,
        /// Profile only this column (default: every column)
        #[arg(long)]
        column: Option<String>,
        /// Also return up to N distinct non-null values per column
        /// (`sample_values`, at most 100), chosen pseudo-randomly by a hash of
        /// each value, so a re-run on unchanged data returns the same values.
        /// Default 0: no row values beyond min/max and the low-cardinality
        /// domain.
        #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u32).range(0..=100))]
        sample: u32,
        /// Models directory (compiled to obtain the model's inferred schema)
        #[arg(long, default_value = "models")]
        models: String,
    },

    /// Create a sample project with DuckDB (no credentials needed)
    Playground {
        /// Directory name for the playground project
        #[arg(default_value = "rocky-playground")]
        path: String,
        /// Template: quickstart. (`ecommerce` and `showcase` were removed: their
        /// projects built no models.)
        #[arg(long, default_value = "quickstart")]
        template: String,
    },

    /// Validate a dbt-to-Rocky migration (compare projects)
    ValidateMigration {
        /// Path to dbt project directory
        #[arg(long)]
        dbt_project: PathBuf,
        /// Path to Rocky project directory (optional, for side-by-side comparison)
        #[arg(long)]
        rocky_project: Option<PathBuf>,
        /// Number of rows to sample per table. Accepted but currently
        /// ignored: `validate-migration` imports the dbt project,
        /// compares model names against the optional Rocky project, and
        /// reports which dbt tests convert to Rocky contracts — it does
        /// not verify Rocky-side checks and opens no warehouse adapter.
        #[arg(long)]
        sample_size: Option<usize>,
    },

    /// Import a dbt project as a runnable Rocky repo
    ImportDbt {
        /// Path to dbt project directory
        #[arg(long)]
        dbt_project: PathBuf,
        /// Output directory for the emitted Rocky repo (rocky.toml + models/ + seeds/)
        #[arg(long = "output-dir", default_value = "rocky-out")]
        output_dir: PathBuf,
        /// Path to manifest.json (auto-detected from target/ if omitted)
        #[arg(long)]
        manifest: Option<PathBuf>,
        /// Force regex-based import (skip manifest.json even if available)
        #[arg(long)]
        no_manifest: bool,
        /// Override the Rocky adapter type (`duckdb`, `databricks`, `snowflake`, `bigquery`).
        /// Defaults to whatever `<dbt_project>/profiles.yml` declares — or `duckdb` when
        /// the profile cannot be parsed or maps to an unsupported warehouse.
        #[arg(long = "target-adapter")]
        target_adapter: Option<String>,
        /// Replace contents of `--output-dir` if it already exists and is non-empty.
        /// Without this flag, the importer refuses to write into a non-empty directory.
        #[arg(long)]
        overwrite: bool,
        /// Skip dbt unit-test (`manifest.unit_tests`) translation entirely.
        /// Models, seeds, and generic tests still import; every unit test is
        /// reported under `unit_tests_skipped`. Use when a manifest carries
        /// unit-test fixtures the Rocky sidecar can't represent.
        #[arg(long = "skip-unit-tests")]
        skip_unit_tests: bool,
        /// How to translate dbt microbatch models. `merge` (default) keeps the
        /// historical idempotent-merge mapping for back-compat. `time_interval`
        /// emits a bounded per-partition `time_interval` model
        /// (`@start_date`/`@end_date` window + lookback), falling back to merge
        /// with a warning when the body can't be rewritten safely. Manifest
        /// import only.
        #[arg(long = "microbatch-as", default_value = "merge", value_parser = ["merge", "time_interval"])]
        microbatch_as: String,
    },

    /// Vendor dbt Hub packages (e.g. Fivetran connector packages) as Rocky
    /// models: dbt compiles once, then Rocky owns the models.
    Package {
        #[command(subcommand)]
        action: PackageAction,
    },

    /// Interactive SQL shell against the configured warehouse
    Shell {
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
    },

    /// Make named tokens for `rocky serve --token-file`
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },

    /// Start HTTP API server exposing the compiler's semantic graph
    Serve {
        /// Models directory (defaults to `models`)
        ///
        /// Held as an `Option` rather than carrying `default_value = "models"`
        /// so the server can tell "the user pointed me at this directory" from
        /// "nobody said". `GET /api/v1/dag` overrides every transformation
        /// pipeline's own models directory with this one, and doing that to an
        /// untouched default reproduced #1261 over HTTP.
        #[arg(long)]
        models: Option<PathBuf>,
        /// Contracts directory
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Bind host. Defaults to loopback. Binding a non-loopback host
        /// (e.g. `0.0.0.0`) requires `--token` so model SQL and run
        /// history don't leak on the LAN.
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Port to listen on
        #[arg(long, default_value = "8080")]
        port: u16,
        /// Watch for file changes and auto-recompile
        #[arg(long)]
        watch: bool,
        /// Bearer token. When set, every request must carry it except the
        /// exempt paths (`/api/v1/health`, and the HMAC-checked webhook
        /// route); when unset, a loopback server asks no request for a
        /// token, but still refuses a request whose `Host` does not name it
        /// (see `--allowed-host`). Falls back to the `ROCKY_SERVE_TOKEN` env
        /// var when omitted. Required when `--host` is non-loopback,
        /// including with
        /// `--ui`. With `--ui` on loopback and no token, a per-process token
        /// is generated: full scope (operator mode) unless `--read-only`,
        /// `--allowed-host` or `--allowed-origin` is given.
        #[arg(long)]
        token: Option<String>,
        /// A TOML file with one named token per entry, so each job record says
        /// who submitted it. Falls back to `ROCKY_SERVE_TOKEN_FILE`. Replaces
        /// `--token`, `--token-scope` and `--read-only`, which are refused
        /// with it. Every API request then needs a token, on loopback too,
        /// except `GET /api/v1/health` and the signed webhook. `--scheduler`
        /// needs `ROCKY_WEBHOOK_SECRET`. The file is read on every request
        /// with a token, so a revoked token stops at once. It must be outside
        /// the project, and not writable by other local users. A `full` entry
        /// is accepted only on a loopback bind with no `--allowed-host` and no
        /// `--allowed-origin`, or with `--tls-terminated`. Unix only.
        #[arg(long = "token-file", value_name = "PATH")]
        token_file: Option<PathBuf>,
        /// States that a proxy in front of this server terminates TLS, and
        /// that nothing else on the network reaches its port. The server
        /// speaks plain http and cannot check either. It then accepts `full`
        /// named tokens on a shared server, so people can run, apply and
        /// approve through the proxy. Needs `--token-file`, and
        /// `--allowed-host` with the proxy's name. Checks `Host` on every
        /// bind, marks the session cookie `Secure`, and refuses a sign-in or
        /// a write from a page loaded over `http` (loopback excepted).
        #[arg(long = "tls-terminated")]
        tls_terminated: bool,
        /// What `--token` may do. `full` (the default) reaches every route,
        /// but cannot approve: that needs a named token (see `--token-file`).
        /// `read-only` authenticates the same way but is refused `403` on any
        /// request whose method is not `GET`, `HEAD`, or `OPTIONS`. Falls
        /// back to `ROCKY_SERVE_TOKEN_SCOPE`. Setting a scope without a token
        /// is an error, except with `--ui` on loopback, which gets a
        /// generated token of that scope. With `--ui`, `full` is accepted
        /// only on a loopback bind with no `--allowed-host` and no
        /// `--allowed-origin`.
        #[arg(long = "token-scope", value_name = "SCOPE", value_parser = ["full", "read-only"])]
        token_scope: Option<String>,
        /// The same as `--token-scope read-only`. With `--ui`, it gives a
        /// view-only UI: the browser cannot run, plan, approve or apply.
        /// Conflicts with `--token-scope full`.
        #[arg(long = "read-only")]
        read_only: bool,
        /// CORS allowlist. Repeat for each origin (e.g.
        /// `--allowed-origin http://localhost:5173`). The default
        /// allowlist is empty (same-origin only). With `--ui`, any entry
        /// marks the server as shared, so the UI keeps a read-only token.
        #[arg(long = "allowed-origin", value_name = "ORIGIN")]
        allowed_origins: Vec<String>,
        /// Serve the browser UI at `/ui/`. Release binaries carry it; from
        /// source, build with `--features ui`. On loopback with no token
        /// configured, a per-process token is generated: a new one each time
        /// the server starts. It is full scope (operator mode: the UI can
        /// run, plan and apply as the user running the server, and cannot
        /// approve: that needs a named token, see `--token-file`) unless
        /// `--read-only` is given, or `--allowed-host` / `--allowed-origin`
        /// mark the server as shared. Operator mode is for a single-user
        /// machine. On a shared host, or any non-loopback host, pass
        /// `--token` with `--read-only`. With `--scheduler`,
        /// `ROCKY_WEBHOOK_SECRET` is required. Prints the address to open,
        /// token included.
        #[arg(long)]
        ui: bool,
        /// An extra `Host` header value to accept, for a reverse proxy in
        /// front of the server. Repeat for each. The `Host` check runs on
        /// every loopback bind and on every `--ui` bind: loopback names and
        /// the bind host are always accepted; any other `Host` is refused
        /// `421`. A non-loopback bind runs the check only with `--ui` or
        /// `--tls-terminated`.
        /// With `--ui`, marks the server as shared, so the UI keeps a
        /// read-only token.
        #[arg(long = "allowed-host", value_name = "HOST")]
        allowed_hosts: Vec<String>,
        /// With `--ui`: open the printed address in the default browser once
        /// the listener is bound — after the startup sweep, never before, so
        /// the page lands on a server that answers. The address, token
        /// included, is handed to the system opener (`open`, `xdg-open`,
        /// `rundll32`) as an argument, so it is visible in the process list
        /// while the opener runs — the same secret the terminal shows. A
        /// missing opener, or one that exits non-zero, is a warning; the
        /// server still starts and still prints the address. Refused without
        /// `--ui`.
        #[arg(long)]
        open: bool,
        /// Run the resident scheduler alongside the API: a timer-driven loop
        /// that evaluates every pipeline's `[schedule]` and runs what is due,
        /// exactly like `rocky tick` on a cron, but in-process (experimental).
        /// On SIGTERM/ctrl-c the server drains a running scheduled child before
        /// exiting. One instance per project directory.
        #[arg(long)]
        scheduler: bool,
        /// Seconds between scheduler ticks (default 15). Only meaningful with
        /// `--scheduler`. Must be ≥ 1 — a zero interval would busy-spin the loop.
        #[arg(long, value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(1..))]
        poll_interval_seconds: Option<u64>,
        /// Seconds a running scheduled child may keep going after a shutdown
        /// signal before it is terminated (default 60). Only meaningful with
        /// `--scheduler`.
        #[arg(long, value_name = "SECONDS")]
        drain_timeout_seconds: Option<u64>,
    },

    /// Start Language Server Protocol server for IDE integration
    Lsp {
        /// Accept --stdio for compatibility (stdio is always the transport)
        #[arg(long, hide = true)]
        stdio: bool,
    },

    /// Run local model tests via DuckDB (no warehouse needed)
    ///
    /// With `--declarative`, runs `[[tests]]` from model sidecars against
    /// the configured warehouse adapter instead of DuckDB.
    #[cfg(feature = "duckdb")]
    Test {
        /// Models directory (default `models`). With `--declarative` and
        /// neither `--models` nor `--pipeline`, every transformation
        /// pipeline's own models run, each against its pipeline's warehouse.
        #[arg(long)]
        models: Option<PathBuf>,
        /// Contracts directory
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Test a single model (exact name). Cannot be combined with
        /// `--select`.
        #[arg(long)]
        model: Option<String>,
        #[command(flatten)]
        selection: SelectArgs,
        /// Run declarative [[tests]] from model sidecars against the warehouse
        #[arg(long)]
        declarative: bool,
        /// Pipeline name (only used with --declarative). Runs that one
        /// pipeline's declarative tests.
        #[arg(long)]
        pipeline: Option<String>,
        /// With `--declarative`: batch each model's default-config `unique`
        /// tests into one query, and its `not_null` tests into another, when
        /// it has at least two of that type. A test with
        /// `severity = "warning"`, a `filter` or a `composite` test still runs alone. If a batch query
        /// fails, its tests rerun one by one. The per-test results are the
        /// same; only the number of queries changes. Off by default.
        #[arg(long, requires = "declarative")]
        batch_tests: bool,
        /// Per-run variable substituted into model SQL (repeatable). Resolves
        /// `@var(name)` markers to the supplied value so a required-`@var`
        /// model type-checks under `rocky test`, mirroring `rocky compile
        /// --var` / `rocky run --var`. A required `@var(name)` with no value
        /// and no inline default is a compile error.
        #[arg(long = "var", value_name = "NAME=VALUE")]
        var: Vec<String>,
        /// Refuse each fixture `[[test]]` whose model's target warehouse is
        /// not DuckDB alone (another warehouse, several, or none resolved),
        /// instead of running it on DuckDB. A refused test fails the run.
        /// Without it, such a test runs on DuckDB and its result says so.
        #[arg(long, conflicts_with = "declarative")]
        strict_dialect: bool,
    },

    /// Run CI pipeline: compile + test without warehouse credentials
    #[cfg(feature = "duckdb")]
    Ci {
        /// Models directory. Without it, every transformation pipeline's
        /// models compile together and run in one in-memory DuckDB, so a
        /// model reads the outputs of the pipelines it depends on.
        #[arg(long)]
        models: Option<PathBuf>,
        /// Contracts directory
        #[arg(long)]
        contracts: Option<PathBuf>,
        /// Per-run variable substituted into model SQL (repeatable). Resolves
        /// `@var(name)` markers to the supplied value so a required-`@var`
        /// model passes the CI gate, mirroring `rocky compile --var` / `rocky
        /// run --var`. A required `@var(name)` with no value and no inline
        /// default is a compile error.
        #[arg(long = "var", value_name = "NAME=VALUE")]
        var: Vec<String>,
        /// Refuse a contract column whose declared type Rocky cannot check:
        /// the `I003` info note becomes the `E059` error. Same as
        /// `[contracts] strict = true`.
        #[arg(long)]
        strict_contracts: bool,
    },

    /// Detect changed models between git refs and generate a structural diff report
    ///
    /// Compares model files between a base ref (default: main) and HEAD,
    /// compiles both versions to extract schemas, and produces a report
    /// showing which models changed and how (added/modified/removed columns).
    /// Outputs JSON (for CI pipelines) and Markdown (for PR comments).
    CiDiff {
        /// Git ref to compare against (default: main)
        #[arg(default_value = "main")]
        base_ref: String,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// Also run the typed-IR semantic breaking-change classifier and
        /// surface findings under `breaking_findings` in the JSON output.
        ///
        /// Informational only — even a `Breaking` finding does not change
        /// the exit code. The hard gate lives on `rocky branch promote`.
        #[arg(long)]
        semantic: bool,
        /// Compare the working tree instead of the HEAD commit. Selection and
        /// compilation then both include staged, unstaged, untracked, renamed
        /// and deleted files. By default both read the HEAD commit, so
        /// uncommitted edits are ignored.
        #[arg(long)]
        working_tree: bool,
        /// Read `data/seed.sql` from the `HEAD` commit instead of the working
        /// tree, so an uncommitted seed never runs. `rocky serve`'s diff job
        /// passes it. The default reads the file on disk.
        #[arg(long)]
        seed_from_head: bool,
    },

    /// Per-changed-column downstream impact, formatted for PR review
    ///
    /// Combines the structural diff from `rocky ci-diff` (added / removed /
    /// type-changed columns between two git refs) with the downstream
    /// blast-radius from `rocky lineage --downstream` (consumers of each
    /// changed column on HEAD's compile). Outputs JSON (for CI pipelines)
    /// and Markdown (drop into a GitHub PR comment) so reviewers see in
    /// one command which downstream columns each PR change reaches.
    LineageDiff {
        /// Git ref to compare against (default: main)
        #[arg(default_value = "main")]
        base_ref: String,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// Compare the working tree instead of the HEAD commit (see
        /// `rocky ci-diff --working-tree`).
        #[arg(long)]
        working_tree: bool,
        /// Read `data/seed.sql` from the `HEAD` commit instead of the working
        /// tree, so an uncommitted seed never runs. `rocky serve`'s
        /// lineage-diff job passes it. The default reads the file on disk.
        #[arg(long)]
        seed_from_head: bool,
    },

    /// Scaffold a new warehouse adapter crate
    InitAdapter {
        /// Adapter name (e.g., "bigquery", "redshift")
        name: String,
    },

    /// Discover and inspect process adapters installed on `$PATH`.
    ///
    /// Rocky follows the `cargo`-subcommand convention: any `rocky-<name>`
    /// executable on `$PATH` is treated as a process adapter named `<name>`.
    /// See `engine/examples/process-adapter-echo/PROTOCOL.md` for the wire
    /// protocol.
    Adapter {
        #[command(subcommand)]
        subcommand: AdapterAction,
    },

    /// Run conformance tests against an adapter
    TestAdapter {
        /// Built-in adapter name (databricks, snowflake, duckdb)
        #[arg(long)]
        adapter: Option<String>,
        /// Path to process adapter binary
        #[arg(long)]
        command: Option<String>,
        /// Adapter config as JSON string
        #[arg(long, name = "adapter-config")]
        adapter_config: Option<String>,
    },

    /// Show run history and model execution history
    History {
        /// Filter to a specific model
        #[arg(long)]
        model: Option<String>,
        /// Show every recorded execution of one exact program, identified by
        /// its recipe hash (read from any model record's `recipe_identity`
        /// in `rocky history`/`trace`/`catalog` JSON). The "what produced
        /// this?" query. Conflicts with `--model`.
        #[arg(long, conflicts_with = "model")]
        recipe: Option<String>,
        /// Show exactly one run by its id, in the same shape as the list
        /// (`count` is 1). A run the store does not hold is an error.
        /// Conflicts with `--model`, `--recipe` and `--since`.
        #[arg(long, value_name = "RUN_ID", conflicts_with_all = ["model", "recipe", "since"])]
        run: Option<String>,
        /// Only show runs since this date (ISO 8601 or YYYY-MM-DD)
        #[arg(long)]
        since: Option<String>,
        /// Include the governance audit trail for each run (identity,
        /// git commit, branch, hostname, session source, target catalog,
        /// idempotency key, rocky version). Default output omits these
        /// fields for byte-stability with schema v5 consumers.
        #[arg(long)]
        audit: bool,
        /// Augment `--model` output with rolling statistics (mean, std dev,
        /// z-score, and health score) computed over the most recent N
        /// successful executions. Requires `--model`.
        #[arg(long)]
        rolling_stats: bool,
        /// Window size for `--rolling-stats` (number of successful executions).
        #[arg(long, default_value_t = 20)]
        window: usize,
    },

    /// Show quality metrics for a model
    Metrics {
        /// Model name
        model: String,
        /// Show trend over recent runs
        #[arg(long)]
        trend: bool,
        /// Filter to a specific column
        #[arg(long)]
        column: Option<String>,
        /// Show quality alerts
        #[arg(long)]
        alerts: bool,
    },

    /// Analyze materialization costs and recommend strategy changes
    Optimize {
        /// Path to models directory (used to compute downstream references)
        #[arg(long, default_value = "models")]
        models: String,
        /// Filter to a specific model
        #[arg(long)]
        model: Option<String>,
    },

    /// Dry-run cost estimation via warehouse EXPLAIN
    Estimate {
        /// Path to models directory
        #[arg(long, default_value = "models")]
        models: String,
        /// Filter to a specific model
        #[arg(long)]
        model: Option<String>,
        /// Pipeline name (required if multiple pipelines)
        #[arg(long)]
        pipeline: Option<String>,
        /// Print extra context for each model (full EXPLAIN plan, pricing rates, models skipped before EXPLAIN).
        #[arg(long)]
        verbose: bool,
    },

    /// Generate OPTIMIZE/VACUUM SQL for storage compaction, or apply a saved plan.
    ///
    /// `rocky compact <model>` — generate and persist a compaction plan.
    /// `rocky compact apply <plan-id>` — execute a previously-generated plan.
    #[command(args_conflicts_with_subcommands = true)]
    #[command(group(
        ArgGroup::new("compact_scope")
            .args(["model", "catalog", "measure_dedup"])
            .required(false)
            .multiple(false),
    ))]
    Compact {
        /// Apply a previously-generated compact plan.
        #[command(subcommand)]
        action: Option<CompactAction>,
        /// Target table (catalog.schema.table). Required unless one of
        /// --catalog or --measure-dedup is set, or the `apply` subcommand is used.
        model: Option<String>,
        /// Target file size (e.g., "256MB")
        #[arg(long)]
        target_size: Option<String>,
        /// Show SQL without executing
        #[arg(long)]
        dry_run: bool,
        /// Scope compaction to every Rocky-managed table in this catalog.
        /// Resolves the managed-table set from the pipeline config (no
        /// warehouse round trip) and aggregates per-table OPTIMIZE/VACUUM
        /// SQL into one envelope. Mutually exclusive with --model and
        /// --measure-dedup (enforced via the `compact_scope` ArgGroup).
        #[arg(long)]
        catalog: Option<String>,
        /// Measure cross-table dedup ratio across all Rocky-managed tables
        /// in the project (Layer 0 storage experiment). Project-wide; does
        /// not take a model argument.
        #[arg(long)]
        measure_dedup: bool,
        /// Comma-separated columns to exclude from the "semantic" dedup
        /// hash. Defaults to the Rocky-owned metadata columns:
        /// `_loaded_by,_loaded_at,_fivetran_synced,_synced_at`.
        #[arg(long, requires = "measure_dedup")]
        exclude_columns: Option<String>,
        /// Also run byte-level calibration on a sampled subset of tables
        /// (default: 3). Produces a sharper but more expensive second
        /// number alongside the cheap partition-level one.
        #[arg(long, requires = "measure_dedup")]
        calibrate_bytes: bool,
        /// Scan all warehouse tables instead of only Rocky-managed ones.
        /// By default, `--measure-dedup` scopes to tables the pipeline
        /// manages (discovered via source adapters or model configs).
        #[arg(long, requires = "measure_dedup")]
        all_tables: bool,
    },

    /// Profile storage and recommend column encodings
    ProfileStorage {
        /// Target table (catalog.schema.table)
        model: String,
    },

    /// Manage and test shell lifecycle hooks
    Hooks {
        #[command(subcommand)]
        action: HooksAction,
    },

    /// Manage named virtual branches (schema-prefix branches).
    ///
    /// A branch is the persistent, named analogue of `--shadow` mode: it
    /// records a `schema_prefix` in the state store and, when `rocky run
    /// --branch <name>` is invoked, every model target has the prefix
    /// applied. Warehouse-native clones (Delta `SHALLOW CLONE`, Snowflake
    /// zero-copy `CLONE`) are a follow-up.
    Branch {
        #[command(subcommand)]
        action: BranchAction,
    },

    /// Inspect a recorded run from the state store.
    ///
    /// Shows every model that ran with SQL hash, row counts, bytes, and
    /// timings captured at the time. Useful for "what exactly ran at
    /// 03:15 UTC?" and as the reproducibility artefact for branch +
    /// replay.
    ///
    /// With `--check`, runs a read-only replayability audit instead of the
    /// inspection view: for each model it classifies whether the recording
    /// alone is sufficient to re-execute it (provenance present, embedded IR
    /// parses under the current engine, inputs resolvable from the ledger)
    /// and flags static non-determinism. Nothing is executed.
    ///
    /// With `--execute`, re-executes the recorded recipes (see the flag docs
    /// below) either on a local DuckDB engine or, with `--warehouse`, against
    /// the configured live warehouse in an isolated replay schema.
    Replay {
        /// Run id or the literal `latest`. May also be given via `--at`.
        target: Option<String>,
        /// Run id or the literal `latest` (alternative to the positional
        /// argument).
        #[arg(long, value_name = "RUN_ID")]
        at: Option<String>,
        /// Filter to a single model within the run
        #[arg(long)]
        model: Option<String>,
        /// Run a read-only replayability audit instead of the inspection view.
        #[arg(long)]
        check: bool,
        /// Re-execute the recorded recipe instead of inspecting: reconstructs
        /// the recipe from the recording (never the working tree), runs its
        /// `SELECT`, and re-derives the output hash. Runs on an ephemeral
        /// in-memory DuckDB engine by default; see `--warehouse` for live
        /// warehouse re-execution.
        #[arg(long)]
        execute: bool,
        /// With `--execute`, compare the re-derived output blake3 against the
        /// recorded hash and emit a per-model verdict (`bit_exact` /
        /// `diverged` / `non_replayable`).
        #[arg(long)]
        verify: bool,
        /// With `--execute`, re-execute on the live warehouse configured in
        /// rocky.toml instead of a local engine. Content-addressed models
        /// only: the recomputed artifact is encoded with the live table's
        /// physical column mapping, so `--verify` compares against exactly
        /// what the content-addressed writer recorded. All replay writes go
        /// into an isolated replay schema — never the production location of
        /// any recorded target — and that schema is dropped afterwards
        /// unless `--keep` is passed.
        #[arg(long)]
        warehouse: bool,
        /// With `--warehouse`, keep the isolated replay schema (and the
        /// replayed tables in it) after the run for inspection instead of
        /// dropping it.
        #[arg(long)]
        keep: bool,
    },

    /// Render a completed run as a timeline.
    ///
    /// Sibling to `rocky replay` but tuned for "I can see everything
    /// that happened" — per-model offsets, duration bars, concurrency
    /// lanes. Reads from the state store's `RunRecord`.
    Trace {
        /// Run id or the literal `latest`
        target: String,
        /// Filter to a single model within the run
        #[arg(long)]
        model: Option<String>,
    },

    /// Roll up per-model cost attribution for a recorded run.
    ///
    /// Reads a `RunRecord` from the state store and re-derives per-model
    /// cost via `compute_observed_cost_usd` — the same formula
    /// `rocky run` uses for the live summary. Adapter type is resolved
    /// from `rocky.toml`; when the config can't be loaded the command
    /// still emits durations and byte counts, with `cost_usd` set to
    /// `null`.
    Cost {
        /// Run id or the literal `latest`. Omit it with `--month`.
        #[arg(required_unless_present = "month", conflicts_with = "month")]
        target: Option<String>,
        /// Filter to a single model within the run
        #[arg(long, conflicts_with = "month")]
        model: Option<String>,
        /// Roll the per-model cost up by a dimension: `tenant` (the
        /// discover-time schema-pattern `{tenant}` component) or
        /// `model`. Adds a `groups` array to the output; `per_model`
        /// is always present regardless. Omit for the flat per-model
        /// view. With `--month`, the only value is `product`.
        #[arg(long, value_name = "DIMENSION")]
        by: Option<String>,
        /// Report one calendar month (`YYYY-MM`, cut in the project's
        /// `[schedule].timezone`) instead of one run, split across data
        /// products in physical units: model time in milliseconds and
        /// stored byte-hours, plus money in USD where `[cost]` sets a price.
        /// Needs `--by product`.
        #[arg(long, value_name = "YYYY-MM", requires = "by")]
        month: Option<String>,
    },

    /// Inventory Rocky-managed artifacts eligible for reclamation.
    ///
    /// `--derivable --dry-run` joins the content-addressed artifact ledger
    /// against replayability verdicts, ledger refcounts, and recipe
    /// provenance to report which stored bytes carry a recorded recipe bound
    /// to them — reclamation candidates rather than assets. Each candidate
    /// prints all six eligibility checks (recipe recorded, recipe bound to
    /// this artifact's output hash, replayable, unreferenced, policy allows,
    /// past the age threshold), and the header states how much of managed
    /// storage is derivable. `derivable` is an eligibility verdict, not a
    /// promise that `rocky restore` can rebuild the artifact — restore covers
    /// only recipes that read no recorded upstreams.
    ///
    /// `--dry-run` is the read-only inventory. Without it, `--derivable` writes
    /// a review-gated GC *plan* (it never deletes directly) — approve it with
    /// `rocky review <plan-id> --approve`, then `rocky apply <plan-id>` executes
    /// the eviction (a restore tombstone + ledger retirement per artifact).
    Gc {
        /// Restrict to the derivability inventory / plan (the only mode today).
        #[arg(long)]
        derivable: bool,
        /// Preview only — emit the read-only inventory instead of writing a
        /// plan. Omit to write a review-gated reclamation plan.
        #[arg(long)]
        dry_run: bool,
        /// Minimum written-age, in days, an artifact must reach to pass the
        /// age/activity eligibility check. Conservative: this measures build
        /// time, not read-recency (no read-tracking on this adapter).
        #[arg(long, value_name = "DAYS", default_value_t = 7)]
        min_age_days: i64,
    },

    /// Restore a gc-evicted artifact from its durable tombstone, hash-exact.
    ///
    /// A gc tombstone points at the recipe that produced the evicted bytes;
    /// `rocky restore` attempts to rebuild them from that recipe and refuses
    /// unless the recomputed hash matches. It can only do so for a recipe that
    /// reads no recorded upstreams — a multi-input recipe is refused (multi-input
    /// DAG re-derivation is a later phase), so not every evicted artifact has a
    /// working restore path. It resolves `<target>` (a model name, `model@<recipe-prefix>`,
    /// or a content-hash prefix) to exactly one tombstone — refusing ambiguity
    /// with the candidates listed — and writes a review-gated *restore plan*
    /// (it never writes bytes directly). Approve it with `rocky review
    /// <plan-id> --approve`, then `rocky apply <plan-id>` re-derives the
    /// artifact from its recorded recipe, asserts the recomputed blake3 equals
    /// the tombstoned hash BEFORE any write becomes visible, re-materializes
    /// the bytes at the tombstoned path (never overwriting mismatched bytes),
    /// and reinstates the ledger row. Restoration is symmetric-caution gated
    /// like gc: even a human restore goes through review.
    Restore {
        /// The artifact to restore: a model name, `model@<recipe-hash-prefix>`,
        /// or a content-hash prefix (≥ 8 hex chars). Ambiguous targets are
        /// refused with the matching candidates listed.
        target: String,
    },

    /// PR preview workflow — pruned re-run on a per-PR branch with
    /// data + cost diff vs. the base ref.
    ///
    /// Three subcommands compose into a single PR comment:
    ///
    /// * `preview create` registers a branch, copies unchanged upstream
    ///   from the base schema, and re-runs only changed models + their
    ///   downstream;
    /// * `preview diff` produces a structural + sampled row-level diff
    ///   between branch and base;
    /// * `preview cost` produces a per-model bytes/duration/USD delta.
    Preview {
        #[command(subcommand)]
        action: PreviewAction,
    },

    /// Report per-model data retention configuration.
    ///
    /// Walks the compiled model set and reports each model's declared
    /// `retention = "<N>[dy]"` value (or `null` when unset). Use
    /// `--model <name>` to scope. `--drift` is accepted for forward
    /// compatibility but is a v2 feature — today it filters to models
    /// with a declared policy and leaves `warehouse_days` null.
    RetentionStatus {
        /// Models directory (defaults to `models/` relative to rocky.toml)
        #[arg(long)]
        models: Option<PathBuf>,
        /// Scope the report to a single model by name
        #[arg(long)]
        model: Option<String>,
        /// Probe the warehouse for the currently-applied retention
        /// (stretch: deferred to v2 — today this filters to configured
        /// models but does not fill `warehouse_days`).
        #[arg(long)]
        drift: bool,
    },

    /// Check source and model freshness against the warehouse.
    ///
    /// Reads `MAX(loaded_at_field)` for every `[[pipeline.<name>.sources]]`
    /// entry with a `freshness` block, and `MAX(time_column)` (or the last
    /// successful build) for every model `[freshness]` block. Reports
    /// `pass` / `warn` / `error` / `runtime_error` per check and exits 1 on
    /// any `error` or `runtime_error`.
    Freshness {
        /// Check only this transformation pipeline (default: all of them)
        #[arg(long)]
        pipeline: Option<String>,
    },

    /// List project contents: pipelines, adapters, models, sources
    ///
    /// Bare `rocky list` (optionally with `--select` / `--exclude`) lists
    /// models, like `dbt ls`.
    List {
        #[command(subcommand)]
        action: Option<ListAction>,
        /// Models directory (bare `rocky list` only)
        #[arg(long, default_value = "models")]
        models: PathBuf,
        #[command(flatten)]
        selection: SelectArgs,
    },

    /// Run health checks and report system status
    Doctor {
        /// Run only a specific check (config, state, adapters, pipelines, state_sync, statement_timeout)
        #[arg(long)]
        check: Option<String>,
        /// Run a named set of checks. `local` reads local files only: it skips
        /// the remote state probes (`state_rw`, `state_concurrency`), the
        /// warehouse and discovery logins (`auth`) and the Databricks
        /// `statement_timeout` read. Cannot be combined with `--check`.
        #[arg(long, value_enum, default_value_t, conflicts_with = "check")]
        check_set: rocky_cli::commands::DoctorCheckSet,
        /// Print extra context for each check (config path, state file size, adapter type, credential type).
        #[arg(long)]
        verbose: bool,
    },

    /// Governance compliance rollup: classification tags + `[mask]`
    /// policy. Answers "are all classified columns masked wherever
    /// policy says they should be?"
    Compliance {
        /// Scope the report to a single environment (e.g. `prod`). When
        /// unset, the report expands across the defaults plus every
        /// `[mask.<env>]` override block declared in `rocky.toml`.
        #[arg(long)]
        env: Option<String>,
        /// Filter `per_column` to only rows that produced at least one
        /// exception. The `exceptions` list is unaffected.
        #[arg(long)]
        exceptions_only: bool,
        /// Exit 1 when any exception is emitted. Useful as a CI gate:
        /// `rocky compliance --fail-on exception` in a pipeline blocks
        /// merges that leave classified columns unmasked.
        #[arg(long, value_name = "CONDITION")]
        fail_on: Option<ComplianceFailOn>,
        /// Models directory to scan for `[classification]` sidecars.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },

    /// Run performance benchmarks (requires DuckDB feature)
    #[cfg(feature = "duckdb")]
    Bench {
        /// Benchmark group to run (compile, dag, sql_gen, startup, or all)
        #[arg(default_value = "all")]
        group: String,
        /// Number of models for compile benchmarks
        #[arg(long)]
        models: Option<usize>,
        /// Output format: json for machine-readable
        #[arg(long, default_value = "table")]
        format: String,
        /// Save results to a JSON baseline file
        #[arg(long)]
        save: Option<String>,
        /// Compare against a saved baseline file
        #[arg(long)]
        compare: Option<String>,
    },

    /// Archive old data partitions, or apply a saved archive plan.
    ///
    /// `rocky archive --older-than 90d [--model <fqn>]` — generate and persist
    /// an archive plan.
    /// `rocky archive apply <plan-id>` — execute a previously-generated plan.
    #[command(args_conflicts_with_subcommands = true)]
    Archive {
        /// Apply a previously-generated archive plan.
        #[command(subcommand)]
        action: Option<ArchiveAction>,
        /// Age threshold (e.g., "90d", "6m", "1y"). Required unless `apply` is used.
        #[arg(long, required = false)]
        older_than: Option<String>,
        /// Filter to a specific model. Mutually exclusive with --catalog.
        #[arg(long, conflicts_with = "catalog")]
        model: Option<String>,
        /// Scope archive to every Rocky-managed table in this catalog.
        /// Resolves the managed-table set from the pipeline config (no
        /// warehouse round trip) and aggregates per-table DELETE/VACUUM
        /// SQL into one envelope. Mutually exclusive with --model.
        #[arg(long)]
        catalog: Option<String>,
        /// Show SQL without executing
        #[arg(long)]
        dry_run: bool,
    },

    /// Watch models directory and auto-recompile on file changes
    Watch {
        /// Models directory (default: `models/` beside the config file)
        #[arg(long)]
        models: Option<PathBuf>,
        /// Contracts directory
        #[arg(long)]
        contracts: Option<PathBuf>,
    },

    /// Format .rocky files (normalize indentation, trim whitespace)
    Fmt {
        /// Files or directories to format (default: current directory)
        #[arg(default_value = ".")]
        paths: Vec<PathBuf>,
        /// Check mode: exit non-zero if any file needs formatting (for CI)
        #[arg(long)]
        check: bool,
    },

    /// Lint model SQL for style (`S001`-`S007`).
    ///
    /// Reads `.sql` files and reports ambiguous unqualified columns, bare
    /// `JOIN`, `SELECT *` in a final result, column order, keyword
    /// capitalisation, trailing whitespace and tabs. `--fix` rewrites the
    /// mechanical rules in place. Rules are switched off or re-graded in the
    /// `[lint]` section of `rocky.toml`. Exits non-zero when a finding has
    /// `error` severity.
    Lint {
        /// `.sql` files or directories to lint (default: `models`)
        paths: Vec<PathBuf>,
        /// Rewrite the fixable findings in place (`S002`, `S005`, `S006`, `S007`)
        #[arg(long)]
        fix: bool,
    },

    /// Export JSON Schema files for every CLI `--output json` payload type.
    ///
    /// Used by the dagster + vscode codegen pipelines to derive Pydantic
    /// models and TypeScript interfaces from a single Rust source of truth.
    /// Run `rocky export-schemas schemas/` from the monorepo root to refresh.
    ExportSchemas {
        /// Output directory for the .schema.json files
        #[arg(default_value = "schemas")]
        output_dir: PathBuf,
    },

    /// Generate an OpenAPI 3.1 document for the `rocky serve` HTTP API.
    ///
    /// Assembles `components/schemas` from the same JSON Schema registry as
    /// `export-schemas`, builds `paths` from the `/api/v1` route table, and
    /// validates the result against the OpenAPI 3.1 meta-schema before writing.
    /// Run `rocky export-openapi docs/public/openapi.json` from the monorepo
    /// root to refresh the committed artifact.
    ExportOpenapi {
        /// Output path for the OpenAPI document (`.json`)
        #[arg(default_value = "docs/public/openapi.json")]
        output_path: PathBuf,
    },

    /// Generate shell completion script for the given shell
    #[command(
        long_about = "Generate shell completion script for the given shell.\n\nEXAMPLES\n    rocky completions zsh  > ~/.zsh/completions/_rocky\n    rocky completions bash > /etc/bash_completion.d/rocky\n    rocky completions fish > ~/.config/fish/completions/rocky.fish"
    )]
    Completions {
        /// Target shell: bash, elvish, fish, powershell, or zsh
        shell: clap_complete::Shell,
    },

    /// Run the Model Context Protocol (MCP) server over stdio.
    ///
    /// Exposes Rocky's verification and data-grounding tools (compile,
    /// plan_preview, lineage, test, list, inspect_schema, sample_rows,
    /// profile_column), the policy-gated write path (draft_model,
    /// draft_contract, draft_check, draft_metadata, propose), and the
    /// governor surface (estate_brief, review_queue, audit_query, ...) so
    /// any MCP-capable agent harness can drive Rocky. Long-running: serves
    /// until the client disconnects. Materialization stays human-gated — the
    /// `propose` tool only writes an AI-authored plan; a human runs
    /// `rocky review --approve` + `rocky apply`. No profile writes a sign-off
    /// marker unless you ask for one: `review_queue` lists the pending queue
    /// everywhere, but its approve action is served ONLY on
    /// `--profile approver`. Use `--profile worker` to serve only the minimal
    /// drafting allowlist to an untrusted worker.
    Mcp {
        /// Pipeline config file the server resolves the project from.
        #[arg(long, default_value = "rocky.toml")]
        config: PathBuf,
        /// Tool surface to serve. `default` exposes every tool but REFUSES the
        /// `review_queue` approve action (listing the queue still works);
        /// `approver` is `default` plus that one action, for a server the
        /// operator intends to be able to write human sign-off markers;
        /// `worker` is the minimal drafting allowlist for untrusted workers:
        /// the read/inspect grounding tools, compile / test / breaking_change
        /// / dependents, draft_model, and the prompts — no check, contract,
        /// metadata, propose, review, or schedule surface.
        #[arg(long, value_enum, default_value_t = McpProfileArg::Default)]
        profile: McpProfileArg,
    },
}

/// Clap-facing mirror of [`rocky_mcp::McpProfile`], kept CLI-local so the
/// rocky-mcp crate stays clap-free.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum McpProfileArg {
    /// Every tool, but `review_queue` cannot approve (it still lists).
    Default,
    /// Every tool, and `review_queue` MAY approve — write a sign-off marker.
    Approver,
    /// Minimal drafting-worker allowlist.
    Worker,
}

impl From<McpProfileArg> for rocky_mcp::McpProfile {
    fn from(value: McpProfileArg) -> Self {
        match value {
            McpProfileArg::Default => rocky_mcp::McpProfile::Default,
            McpProfileArg::Approver => rocky_mcp::McpProfile::Approver,
            McpProfileArg::Worker => rocky_mcp::McpProfile::Worker,
        }
    }
}

#[derive(Subcommand)]
enum CompactAction {
    /// Execute a previously-generated compact plan against the warehouse.
    Apply {
        /// Plan identifier (64-char blake3 hex) returned by `rocky compact <model>`.
        plan_id: String,
    },
}

#[derive(Subcommand)]
enum ArchiveAction {
    /// Execute a previously-generated archive plan against the warehouse.
    Apply {
        /// Plan identifier (64-char blake3 hex) returned by `rocky archive --older-than <dur>`.
        plan_id: String,
    },
}

#[derive(Subcommand)]
enum HooksAction {
    /// List all configured hooks
    List,
    /// Fire a test event to validate hook scripts
    Test {
        /// Event name (e.g., on_pipeline_start, on_materialize_error)
        event: String,
    },
}

#[derive(Subcommand)]
enum AdapterAction {
    /// List `rocky-<name>` process adapters discovered on `$PATH`.
    ///
    /// Each entry is spawned long enough to read its manifest; adapters that
    /// fail to initialize still appear with an error message so broken
    /// installs are visible rather than silently skipped.
    List,
    /// Print the manifest for an installed process adapter.
    Info {
        /// Adapter name (resolved to `rocky-<name>` on `$PATH`).
        name: String,
    },
}

/// Algorithm selector for `rocky preview diff`. Hidden from `--help` for
/// now because bisection is opt-in: the JSON output is unchanged and the
/// result lands in tracing logs only.
#[derive(Clone, Copy, clap::ValueEnum)]
enum PreviewDiffAlgorithm {
    Sampled,
    Bisection,
}

#[derive(Subcommand)]
enum PreviewAction {
    /// Register a branch, copy unchanged upstream from the base schema,
    /// and re-run only changed models + their downstream.
    Create {
        /// Git ref to compare against (default: main)
        #[arg(long, default_value = "main")]
        base: String,
        /// Branch name. When omitted, derived from the current git
        /// branch via `pr_preview_<branch>` so PRs that re-run inherit
        /// the same branch entry.
        #[arg(long)]
        name: Option<String>,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },
    /// Produce a structural + sampled row-level diff between the preview
    /// branch and the base schema for every model in the prune set.
    Diff {
        /// Branch name registered by `preview create`.
        #[arg(long)]
        name: String,
        /// Git ref to compare data against (default: main)
        #[arg(long, default_value = "main")]
        base: String,
        /// Diff algorithm: `sampled` (default — structural delta from the
        /// run records) or `bisection` (exhaustive checksum-bisection on
        /// each Merge-strategy model with a single integer / numeric
        /// primary key). Bisection results are surfaced via tracing
        /// today; the JSON output shape is unchanged.
        #[arg(long, value_enum, default_value_t = PreviewDiffAlgorithm::Sampled, hide = true)]
        algorithm: PreviewDiffAlgorithm,
        /// Models directory (used by bisection to discover each
        /// model's primary-key column).
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },
    /// Produce a per-model bytes/duration/USD delta between the preview
    /// branch's run and the latest base-schema run.
    Cost {
        /// Branch name registered by `preview create`.
        #[arg(long)]
        name: String,
        /// Models directory. Used to load per-model `[budget]` overrides
        /// from sidecars so the projected-breach surface includes
        /// per-model breaches alongside the project-level totals.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },
    /// Sample result rows for a single transformation model (or one of its
    /// CTEs), with classified columns masked inline.
    Rows {
        /// Model to preview.
        #[arg(long)]
        model: String,
        /// Preview a single named CTE within the model instead of its final
        /// output.
        #[arg(long)]
        cte: Option<String>,
        /// Maximum number of rows to return.
        #[arg(long, default_value_t = 100)]
        limit: u32,
        /// Allow execution against a non-DuckDB warehouse (may incur query
        /// cost). Local DuckDB projects don't need this.
        #[arg(long)]
        allow_warehouse: bool,
        /// Pipeline whose target adapter to run against (required when the
        /// project defines more than one pipeline).
        #[arg(long)]
        pipeline: Option<String>,
        /// Models directory.
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// Preview an ad-hoc SQL snippet read from this file instead of the
        /// model's compiled SQL (used by the editor's "Preview Selection").
        /// `--model` still names the enclosing model: if it has masked columns,
        /// ad-hoc preview is refused to avoid leaking pre-mask values.
        /// Mutually exclusive with `--cte`.
        #[arg(long)]
        sql_file: Option<PathBuf>,
    },
}

/// Subcommands under `rocky fulfill`.
#[derive(Subcommand)]
enum FulfillSubcommand {
    /// Approve the product's current spec revision.
    ///
    /// The SAME authority transition as `rocky product approve` (one
    /// implementation, two spellings): the immutable digest-addressed
    /// snapshot file is written first, then ONE state-store transaction
    /// compare-and-swaps the approval record, the fulfillment state, and
    /// the journal row. A second approver racing this one fails its CAS
    /// cleanly and is shown the winning digest.
    ApproveSpec {
        /// Product name (`products/<name>.toml`).
        product: String,
    },
}

/// Subcommands under `rocky product`.
#[derive(Subcommand)]
enum ProductSubcommand {
    /// Verify the frozen `propose_only` trust posture for a product.
    ///
    /// Fail-closed checks against the engine's own policy evaluator: a
    /// `[policy]` block must exist with `default_agent_effect =
    /// "require_review"`, agent propose must resolve `allow` through an
    /// explicit budget-free rule scoped to exactly this product's output
    /// model, and agent apply must resolve `require_review` or `deny`.
    /// Then every classification tag must resolve to a `[mask]` strategy
    /// or an `allow_unmasked` allowance (an error here, where compile
    /// only warns W004), and product identities must not collide.
    ///
    /// Exits 0 on pass, 1 on needs-input (a paste-ready `[policy]` block
    /// is printed), 2 on fail.
    Verify {
        /// Product name (`products/<name>.toml`).
        product: String,
    },

    /// Verify, then lower the product spec onto engine primitives.
    ///
    /// Phase A (before drafting) renders the spec-owned
    /// `models/<model>.contract.toml`; Phase B (after the drafted sidecar
    /// exists) merges spec-owned metadata into `models/<model>.toml`,
    /// preserving the worker's `name`, `intent`, and appended tests.
    /// Every generation commits via staged same-directory writes with
    /// the lowering manifest renamed last as the commit marker; a
    /// crashed commit is recovered before the next one stages.
    Compile {
        /// Product name (`products/<name>.toml`).
        product: String,
    },

    /// Report a product's spec, lowering, approval, and loop state.
    ///
    /// Read-only: byte-verifies committed artifacts against the lowering
    /// manifest, re-verifies the approval snapshot against its recorded
    /// digest, and reports (never resolves) a pending staging journal.
    Status {
        /// Product name (`products/<name>.toml`).
        product: String,
    },
    /// List every product the project knows, one status row each.
    ///
    /// The union of `products/*.toml` and every name the state store holds
    /// a fulfillment or approval record for, sorted by name — so a product
    /// whose spec file was deleted still lists, with `spec_present =
    /// false`. Read-only. An empty project lists nothing and exits 0.
    List,

    /// Print a product's fulfillment journal: every persisted transition,
    /// in append order.
    ///
    /// Read through the same store function the fulfillment loop reads
    /// through, so this shows what the loop sees. A known product with no
    /// rows prints an empty journal; a product the project does not know
    /// (no `products/<name>.toml`, no store record) exits 1. Read-only.
    Journal {
        /// Product name (`products/<name>.toml`).
        product: String,
    },

    /// Approve the current spec revision — a human authority transition.
    ///
    /// Writes the immutable digest-addressed snapshot
    /// (`.rocky/fulfillment/<name>/approved-<hex>.toml`) first, then one
    /// state-store transaction that records the approval, moves the
    /// fulfillment state to `spec_approved`, and appends the journal row
    /// — all-or-nothing. Re-approving the already-approved digest is a
    /// no-op; racing another approver loses cleanly, naming the winning
    /// digest.
    Approve {
        /// Product name (`products/<name>.toml`).
        product: String,
        /// Refuse unless the working spec's digest is exactly this
        /// (`sha256:<hex>`, as `rocky product status` prints it). Nothing is
        /// written on a mismatch. Without it, the spec on disk when the
        /// command runs is approved.
        #[arg(long)]
        expect_digest: Option<String>,
    },

    /// Clear a product output's open volume breach by hand.
    ///
    /// An `error` volume breach holds the output model failed in every run
    /// until the breached rows are rebuilt. This deletes that marker without
    /// a rebuild, for a breach you have judged acceptable. The next run
    /// judges the model as usual. Idempotent: with no open breach it reports
    /// that and changes nothing.
    ClearBreach {
        /// Product name (`products/<name>.toml`).
        product: String,
        /// The product's output model whose breach to clear.
        #[arg(long)]
        model: String,
    },
}

/// Subcommands under `rocky connector`.
#[derive(Subcommand)]
enum ConnectorSubcommand {
    /// Write a new child connector: a manifest, a program and a helper.
    ///
    /// The scaffold reads a fixed list of rows and keeps a cursor, so it
    /// loads as written. Replace its `fetch()` with code that reads your
    /// source. Prints the `[connector.<name>]` block to add to rocky.toml.
    Init {
        /// Connector name: letters, digits and underscores.
        name: String,
        /// Directory to create (default: `connectors/<name>`). Must not exist.
        #[arg(long)]
        dir: Option<PathBuf>,
        /// Language of the scaffold.
        #[arg(long, value_enum, default_value_t = rocky_cli::commands::ConnectorLang::Python)]
        lang: rocky_cli::commands::ConnectorLang,
    },

    /// Run a connector against recorded input and check what it returns.
    ///
    /// Reads `connector-test.toml` beside the manifest: one `[[run]]` per
    /// run, each with option overrides and the rows it must write. Each run
    /// gets the state the run before it returned. Every Parquet file must
    /// have one schema. Loads nothing, saves no state and passes no
    /// secrets. Exits non-zero when a check fails.
    Test {
        /// The `[connector.<name>]` key in rocky.toml.
        name: String,
        /// Spec file (default: `connector-test.toml` beside the manifest).
        #[arg(long)]
        spec: Option<PathBuf>,
    },
}

/// Subcommands under `rocky policy`.
#[derive(Subcommand)]
enum PolicySubcommand {
    /// Explain the policy decision for a `(principal, capability, model)`.
    ///
    /// Compiles the project to read the model's attributes (tags,
    /// classifications, layer, contracted status), evaluates them against
    /// the `[policy]` block, and prints the resolved effect, the winning
    /// rule, and the reason. Read-only, and static: the enforcement seams
    /// (`apply`, `promote`, the MCP write tools) start from this decision
    /// and additionally project active freezes and autonomy-budget burn,
    /// which can only tighten it.
    Check {
        /// The principal attempting the action.
        #[arg(long, value_enum)]
        principal: PolicyPrincipalArg,
        /// The capability being attempted.
        #[arg(long, value_enum)]
        capability: PolicyCapabilityArg,
        /// The target model name.
        #[arg(long)]
        model: String,
        /// Models directory to compile for model attributes.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },

    /// Show the policy plane: the rules with their positions, the default
    /// posture, and every freeze in force.
    ///
    /// Reads `rocky.toml`, the decision ledger and, when `[state]` keeps them,
    /// the durable freeze markers. A source that exists but cannot be read is
    /// an error, never an empty list. `rocky serve` answers the same JSON at
    /// `GET /api/v1/policy`.
    Show {},

    /// Run the project's `[[policy.tests]]` scenario assertions.
    ///
    /// Each scenario declares a `(principal, capability, target)` triple and
    /// the effect it must resolve to; the runner feeds each through the same
    /// evaluator `rocky policy check` uses and exits non-zero if any resolved
    /// effect differs from its expectation — the CI safety net that stops a
    /// policy edit from silently opening a hole.
    Test {},

    /// Freeze matched rules to `deny` — the kill switch.
    ///
    /// Records a freeze decision into the policy-decision ledger; at the
    /// enforcement seam an active freeze forces `deny` for the matched
    /// `(principal, scope)`. No config file is rewritten. Omitting
    /// `--principal` freezes both principals; omitting `--scope` freezes every
    /// model. Freezing is always allowed. Lift with `rocky policy unfreeze`.
    Freeze {
        /// Principal to freeze (default: both `agent` and `human`).
        #[arg(long, value_enum)]
        principal: Option<PolicyPrincipalArg>,
        /// Scope selector to freeze: `any` (default), `layer=<n>`,
        /// `model=<glob>`, `classification=<v>`, or `tag=<key>[=<value>]`.
        #[arg(long)]
        scope: Option<String>,
        /// Human-readable reason recorded with the freeze (on the ledger row
        /// and the durable freeze marker). Defaults to a synthesized
        /// description.
        #[arg(long)]
        reason: Option<String>,
    },

    /// Lift a matching freeze (records a superseding decision).
    ///
    /// Pass the same `--principal` / `--scope` used to freeze. This is the
    /// in-band inverse; a policy-change PR is the other way to lift a freeze.
    Unfreeze {
        /// Principal to unfreeze (default: both `agent` and `human`).
        #[arg(long, value_enum)]
        principal: Option<PolicyPrincipalArg>,
        /// Scope selector to unfreeze (must match the freeze's scope).
        #[arg(long)]
        scope: Option<String>,
        /// Human-readable reason recorded with the unfreeze (on the ledger
        /// row and the durable unfreeze marker). Defaults to a synthesized
        /// description.
        #[arg(long)]
        reason: Option<String>,
    },
}

/// Subcommands under `rocky plan`.
#[derive(Subcommand)]
enum PlanSubcommand {
    /// Plan a branch promotion — run the approval + breaking-change gates
    /// and persist a `PromotePlan` to `.rocky/plans/<plan_id>.json`.
    ///
    /// The breaking-change gate compares the models against `--base`.
    ///
    /// On success emits a `PlanOutput` with `plan_kind: "promote"` and the
    /// `plan_id` needed for `rocky apply <plan_id>`.
    ///
    /// The gates are NOT re-run at apply time — they are captured in the
    /// persisted plan. This enables a CI-friendly "plan in the PR, apply
    /// on merge" workflow.
    Promote {
        /// Branch name to promote.
        name: String,
        /// Git ref to diff against for the breaking-change gate.
        #[arg(long, default_value = "main")]
        base: String,
        /// Bypass the semantic breaking-change gate. Always records a
        /// `BreakingChangesAllowed` audit event in the plan so the
        /// override is auditable.
        #[arg(long)]
        allow_breaking: bool,
        /// Bypass the failing-tests gate. `promote` refuses a branch when a
        /// model's newest test evidence on it holds an error-severity
        /// `[[tests]]` failure (see `rocky run --tests`). It also overrides a
        /// refusal for missing test evidence (no branch run, a failed newest
        /// run, a tested model built with no recorded result). An override of
        /// a real refusal records a `FailingTestsAllowed` audit event.
        #[arg(long)]
        allow_failing_tests: bool,
        /// Filter sources by component value (e.g., --filter client=acme).
        /// On transformation pipelines, supported keys are
        /// `table`, `model`, `catalog`, `schema`.
        #[arg(long)]
        filter: Option<String>,
        /// Pipeline name to plan against — required when `rocky.toml`
        /// defines more than one pipeline. Omit when there is exactly one.
        #[arg(long)]
        pipeline: Option<String>,
        /// Models directory used by the breaking-change gate.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },
}

#[derive(Subcommand)]
enum BranchAction {
    /// Create a new branch
    Create {
        /// Branch name (e.g., `fix_price`, `feature_new_join`)
        name: String,
        /// Optional description, surfaced in `rocky branch list`
        #[arg(long)]
        description: Option<String>,
    },
    /// Delete a branch entry. Does not drop warehouse tables.
    Delete {
        /// Branch name
        name: String,
    },
    /// List all branches
    List,
    /// Show details for a single branch
    Show {
        /// Branch name
        name: String,
    },
    /// Diff a branch's table set against production targets.
    ///
    /// Reuses the `rocky compare` machinery — looks up the branch's
    /// `schema_prefix` in the state store and compares the branch
    /// schema (e.g. `branch__myfeature`) against the pipeline's
    /// production target schemas.
    Compare {
        /// Branch name
        name: String,
        /// Filter sources by component value (e.g., --filter client=acme)
        #[arg(long)]
        filter: Option<String>,
        /// Pipeline name (required if multiple pipelines are defined)
        #[arg(long)]
        pipeline: Option<String>,
    },
    /// Sign a content-addressed approval artifact for a branch.
    ///
    /// Writes one file per approver under
    /// `./.rocky/approvals/<branch>/<approval_id>.json`. The artifact binds
    /// the approver's git identity to the branch's current state hash;
    /// `rocky branch promote` later refuses to run unless the on-disk
    /// approvals satisfy `[branch.approval]`.
    Approve {
        /// Branch name
        name: String,
        /// Optional free-form note persisted in the artifact.
        #[arg(long)]
        message: Option<String>,
        /// Override the destination path. Defaults to
        /// `./.rocky/approvals/<branch>/<approval_id>.json`.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Promote a branch's tables to their production targets.
    ///
    /// Enumerates the configured pipeline's production targets, runs the
    /// optional `[branch.approval]` gate, runs the semantic
    /// breaking-change gate against `--base-ref`, and dispatches
    /// `CREATE OR REPLACE TABLE prod.<x> AS SELECT * FROM
    /// branch__<name>.<x>` per target. Both replication and transformation
    /// pipelines are supported — replication walks the discovery surface,
    /// transformation walks the `models` glob.
    ///
    /// When `--plan <plan-id>` is given, the gates are skipped and the
    /// pre-built promote plan is applied directly. The positional `<name>`
    /// argument is optional in this case — if supplied it is validated
    /// against the plan's `branch_name` field.
    Promote {
        /// Branch name (optional when --plan is given — the plan carries the name)
        #[arg(required = false)]
        name: Option<String>,
        /// Apply an existing promote plan instead of re-running gates.
        /// Pass the 64-char plan_id returned by `rocky plan promote`.
        #[arg(long)]
        plan: Option<String>,
        /// Filter sources by component value (e.g., --filter client=acme).
        /// On transformation pipelines, supported keys are
        /// `table`, `model`, `catalog`, `schema`.
        #[arg(long)]
        filter: Option<String>,
        /// Pipeline name to promote — required when `rocky.toml` defines
        /// more than one pipeline. Omit when there is exactly one.
        #[arg(long)]
        pipeline: Option<String>,
        /// Bypass the approval gate. Always emits an `ApprovalSkipped`
        /// audit event so the bypass leaves a paper trail.
        #[arg(long)]
        skip_approval: bool,
        /// Bypass the semantic breaking-change gate. Always emits a
        /// `BreakingChangesAllowed` audit event so the override leaves a
        /// paper trail.
        #[arg(long)]
        allow_breaking: bool,
        /// Bypass the failing-tests gate. `promote` refuses a branch when a
        /// model's newest test evidence on it holds an error-severity
        /// `[[tests]]` failure (see `rocky run --tests`). It also overrides a
        /// refusal for missing test evidence (no branch run, a failed newest
        /// run, a tested model built with no recorded result). An override of
        /// a real refusal records a `FailingTestsAllowed` audit event.
        #[arg(long)]
        allow_failing_tests: bool,
        /// Git ref to diff against for the breaking-change gate.
        #[arg(long, default_value = "main")]
        base_ref: String,
        /// Models directory used by the breaking-change gate.
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },
}

/// Subcommands under `rocky imports`.
#[derive(Subcommand)]
enum ImportsAction {
    /// Advance vendored import baselines to the current snapshot (the explicit
    /// "I reviewed and accept the producer's current state" gesture). Reports
    /// any stale pin without rewriting `rocky.toml`.
    Update {
        /// Read-only CI guard: report what is out of date and exit non-zero
        /// without writing anything.
        #[arg(long)]
        check: bool,
    },
}

/// Flags shared by `rocky package add` and `rocky package update`.
#[derive(clap::Args)]
struct PackageBuildArgs {
    /// dbt var for the package, `key=value` (repeatable). The value is read as
    /// YAML (`false`, `5`, `[a, b]`). Recorded in rocky-packages.lock and
    /// replayed by `update`.
    #[arg(long = "vars", value_name = "KEY=VALUE")]
    vars: Vec<String>,
    /// The `rocky.toml` adapter dbt compiles against (default: the only
    /// warehouse adapter).
    #[arg(long)]
    adapter: Option<String>,
    /// Schema the vendored models build into (default: the warehouse's
    /// default schema, e.g. `main` on DuckDB).
    #[arg(long = "target-schema")]
    target_schema: Option<String>,
    /// Path to the dbt executable (default: `dbt` on PATH).
    #[arg(long)]
    dbt: Option<PathBuf>,
    /// Import an already-compiled dbt project instead of running dbt: reads
    /// `<dir>/target/manifest.json` and `<dir>/package-lock.yml`.
    #[arg(long)]
    compiled: Option<PathBuf>,
    /// Run `dbt run --empty --full-refresh` before compiling, so macros that
    /// introspect upstream models (Fivetran staging columns, `dbt_utils.star`)
    /// see real columns. Writes empty `rocky_package_build*` schemas to the
    /// warehouse and runs the package's hooks. Off by default (compile only;
    /// such a package is then refused with E055). `update` reuses the mode in
    /// rocky-packages.lock; `--build-empty=false` switches back.
    #[arg(long = "build-empty", num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    build_empty: Option<bool>,
    /// Accept `--vars` names that look like credentials (`*_token`,
    /// `*_password`, `*_key`, ...). Vars are stored in clear text in
    /// rocky-packages.lock.
    #[arg(long = "allow-secret-var")]
    allow_secret_var: bool,
    /// Stop a dbt step (`deps`, `run --empty`, `compile`) that runs longer
    /// than this many seconds (default 1800).
    #[arg(long = "dbt-timeout", value_name = "SECONDS")]
    dbt_timeout: Option<u64>,
}

impl PackageBuildArgs {
    fn into_options(self) -> rocky_cli::commands::PackageBuildOptions {
        rocky_cli::commands::PackageBuildOptions {
            vars: self.vars,
            adapter: self.adapter,
            target_schema: self.target_schema,
            dbt: self.dbt,
            compiled: self.compiled,
            build_empty: self.build_empty,
            allow_secret_var: self.allow_secret_var,
            dbt_timeout: self.dbt_timeout,
        }
    }
}

/// Subcommands under `rocky package`.
#[derive(Subcommand)]
enum PackageAction {
    /// Vendor a dbt Hub package: `<namespace>/<name>[@<version-spec>]`, e.g.
    /// `fivetran/stripe@>=1.0.0,<2.0.0`.
    Add {
        spec: String,
        #[command(flatten)]
        build: PackageBuildArgs,
    },
    /// Recompile vendored packages and update their files. Files you edited
    /// are kept; the new upstream version is written beside them as
    /// `<file>.incoming`.
    Update {
        /// Package to update (default: all).
        name: Option<String>,
        #[command(flatten)]
        build: PackageBuildArgs,
    },
    /// List vendored packages and any locally edited files.
    List,
    /// Delete a vendored package's files and its lock entry.
    Remove {
        name: String,
        /// Also delete vendored files you edited.
        #[arg(long)]
        force: bool,
    },
}

/// Subcommands under `rocky state`.
#[derive(Subcommand)]
enum StateAction {
    /// Show stored watermarks (same as bare `rocky state`).
    Show,
    /// Set incremental cursors to MAX(timestamp_column) in recorded targets.
    ReconcileWatermark {
        /// Replication pipeline whose recorded plans own the targets.
        #[arg(long)]
        pipeline: String,
        /// Physical catalog.schema.table target. Repeat to select targets.
        #[arg(long = "table")]
        tables: Vec<String>,
        /// Show the target values without writing state.
        #[arg(long)]
        dry_run: bool,
    },
    /// Flush the cached `DESCRIBE TABLE` results.
    ///
    /// Removes every `SCHEMA_CACHE` entry from `state.redb`. The next
    /// `rocky run` (write tap) or `rocky discover --with-schemas` warms
    /// the cache back up — until then, `rocky compile` falls back to
    /// `RockyType::Unknown` for leaf models.
    ///
    /// Use cases:
    ///   * After a manual warehouse DDL change, when TTL expiry would
    ///     be too slow.
    ///   * Before a strict-CI run that must typecheck against fresh
    ///     warehouse metadata.
    ///   * Debugging a suspected stale-cache typecheck mismatch.
    ///
    /// The cache is explicitly opt-in to clear (no prompt): entries are
    /// cheap to rebuild, and a missing state store is treated as "nothing
    /// to flush" rather than an error so the command is safe to run on
    /// an ephemeral CI runner.
    ClearSchemaCache {
        /// Show what would be removed without touching the cache.
        #[arg(long)]
        dry_run: bool,
    },
    /// Retention controls for the state store's history tables.
    Retention {
        #[command(subcommand)]
        action: RetentionAction,
    },
    /// Runtime schedule controls: pause or resume a pipeline's schedule, or
    /// list the webhook demands waiting for a tick.
    Schedule {
        #[command(subcommand)]
        action: ScheduleAction,
    },
}

/// Subcommands under `rocky token`.
#[derive(Subcommand)]
enum TokenAction {
    /// Make a 256-bit secret and the `[[token]]` entry for it.
    ///
    /// The secret goes to stderr, once, and Rocky stores it nowhere. The
    /// entry goes to stdout and holds a digest, so `>>` to a file saves the
    /// entry without the secret. A bad value is refused before anything
    /// prints. Do not run this in CI: a CI log keeps the secret.
    New {
        /// This token's own id, such as `alice-laptop`. Never reuse one: this
        /// command cannot see your file, so it cannot check.
        #[arg(long)]
        token_id: String,
        /// The person who will hold the token, such as `alice`.
        #[arg(long)]
        name: String,
        /// `human`, or `agent` for a token whose jobs follow the agent policy
        /// rules and which cannot approve.
        #[arg(long, value_enum)]
        class: PolicyPrincipalArg,
        /// What the token may do. `full` runs, applies and approves;
        /// `read-only` only reads.
        #[arg(long, value_parser = ["full", "read-only"])]
        scope: String,
        /// When the token stops working: an RFC 3339 time in the future, such
        /// as `2027-06-30T00:00:00Z`, or `never`.
        #[arg(long)]
        expires: String,
    },
}

/// Subcommands under `rocky state schedule`.
#[derive(Subcommand)]
enum ScheduleAction {
    /// Pause a pipeline's schedule: a durable hold that suppresses every
    /// demand source (cron, after, freshness, webhook) until resumed, with a
    /// `paused` skip recorded each tick. Reaches a RUNNING `serve --scheduler`
    /// immediately — unlike editing `[schedule] enabled`, which a resident
    /// scheduler cannot see until restart.
    ///
    /// The hold controls whichever scheduler reads the SAME state file this
    /// command writes. A `serve --scheduler --state-path X` is controlled by
    /// `rocky --state-path X state schedule pause <pipeline>` — the output
    /// names the file acted on so a wrong-instance pause is never silent.
    Pause {
        /// The pipeline whose schedule to pause.
        pipeline: String,
    },
    /// Resume a paused pipeline's schedule. The human-only counterpart of the
    /// agent-facing `pause_schedule` MCP tool: resuming re-enables autonomous
    /// runs, so it is deliberately not exposed to agents.
    Resume {
        /// The pipeline whose schedule to resume.
        pipeline: String,
    },
    /// List the webhook demands accepted but not yet consumed by a tick.
    ///
    /// `GET /api/v1/schedule` reports claims, which exist only after a tick
    /// picks a demand up — so a demand queued here is invisible there. Read
    /// this when a webhook was delivered and its pipeline never ran.
    ///
    /// A spool that is present but unreadable is an error, not an empty list:
    /// "nothing is queued" and "we cannot tell" must never look the same.
    Spool,
}

/// Subcommands under `rocky state retention`.
#[derive(Subcommand)]
enum RetentionAction {
    /// Sweep run history, DAG snapshots, and quality snapshots
    /// according to `[state.retention]` in `rocky.toml`.
    ///
    /// Operational tables (schema cache, watermarks, partition records)
    /// are never touched. The most recent `min_runs_kept` rows in each
    /// domain are preserved unconditionally.
    Sweep {
        /// Plan the sweep without deleting anything. Reports the same
        /// counts an apply run would produce, modulo concurrent writers.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum ListAction {
    /// List all pipelines defined in the project
    Pipelines,
    /// List all adapters defined in the project
    Adapters,
    /// List all transformation models in the models directory
    Models {
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
        #[command(flatten)]
        selection: SelectArgs,
    },
    /// List source configurations for each pipeline
    Sources,
    /// Show what a model depends on (reads depends_on from sidecar TOMLs)
    Deps {
        /// Model name to inspect
        model: String,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },
    /// Show what depends on a model (reverse dependency lookup)
    Consumers {
        /// Model name to inspect
        model: String,
        /// Models directory
        #[arg(long, default_value = "models")]
        models: PathBuf,
    },
}

/// dbt-style node selection flags, shared by every command that subsets
/// models. Grammar: `docs/src/content/docs/reference/node-selection.md`.
#[derive(clap::Args, Debug, Clone, Default)]
struct SelectArgs {
    /// Select models with dbt-style node selection: names and globs
    /// (`stg_*`), graph operators (`+m`, `m+`, `2+m`, `m+3`, `@m`), and
    /// methods (`tag:`, `path:`, `file:`, `config.materialized:`, `source:`,
    /// `consumer:<name>` for the models a downstream consumer reads,
    /// `selector:<name>` for an entry of the `[selectors]` table in rocky.toml,
    /// `state:modified`, `state:new`). Space-separated terms union;
    /// comma-joined terms intersect. Repeatable.
    #[arg(short = 's', long = "select", value_name = "SELECTOR", num_args = 1..)]
    select: Vec<String>,
    /// Remove models from the selection, using the same grammar as
    /// `--select`. Without `--select`, excludes from every model.
    #[arg(long, value_name = "SELECTOR", num_args = 1..)]
    exclude: Vec<String>,
    /// Git ref that `state:modified` / `state:new` diff against (committed
    /// changes `<ref>...HEAD`, as `rocky ci-diff` does). Default: main.
    #[arg(long, value_name = "REF")]
    state_ref: Option<String>,
    /// `state:` selectors compare the working tree (staged, unstaged and
    /// untracked files) instead of committed changes, as
    /// `rocky ci-diff --working-tree` does.
    #[arg(long)]
    state_working_tree: bool,
}

impl SelectArgs {
    fn into_selection(self) -> rocky_cli::selection::SelectionArgs {
        rocky_cli::selection::SelectionArgs {
            select: self.select,
            exclude: self.exclude,
            state_ref: self.state_ref,
            state_working_tree: self.state_working_tree,
            required_model: None,
            run_vars: Default::default(),
        }
    }
}

/// Split `--model` from `--select` / `--exclude`. With no selection flag,
/// `--model` keeps its exact-name path (and its "model not found" error).
/// With one, `--model <name>` folds in as `--select name:<name>`; passing both
/// `--model` and `--select` is refused.
fn split_model_and_selection(
    model: Option<String>,
    selection: SelectArgs,
    run_vars: &rocky_core::run_vars::RunVars,
) -> Result<(Option<String>, Option<rocky_cli::selection::SelectionArgs>)> {
    let mut selection = selection.into_selection();
    selection.run_vars = run_vars.clone();
    if !selection.is_active() {
        return Ok((model, None));
    }
    Ok((None, Some(selection.with_model(model.as_deref())?)))
}

/// Restore the kernel-default SIGPIPE disposition so that piping the CLI
/// into `head`, `less`, `jq | head`, etc. terminates the process cleanly
/// (exit 141) instead of aborting on an `EPIPE` panic from `println!`.
///
/// Rust's standard library installs `SIG_IGN` for SIGPIPE at startup, which
/// makes every subsequent `write(2)` return `EPIPE`; `println!` / `writeln!`
/// then panic, and a panic in the main thread with `panic = "abort"`
/// surfaces as SIGABRT (exit 134). Restoring `SIG_DFL` gives us the POSIX
/// convention instead.
#[cfg(unix)]
fn reset_sigpipe() {
    // SAFETY: `signal(2)` is async-signal-safe, and we call it as the very
    // first statement of `main()` — before `Cli::parse()`, before the tokio
    // runtime is built, and therefore before any threads exist. Restoring
    // `SIG_DFL` only changes process-wide disposition to the kernel default;
    // the worst case if the invariant (single-threaded, pre-runtime) were
    // violated would be a transient race on the signal table, not UB.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

#[cfg(not(unix))]
fn reset_sigpipe() {
    // Windows has no SIGPIPE; `WriteFile` on a closed pipe returns an error
    // that Rust surfaces as `ErrorKind::BrokenPipe` without aborting.
}

/// Take the caller that `rocky serve` wrote to this job's stdin, then point
/// stdin at `/dev/null`, so nothing this process starts gets the channel.
fn adopt_serve_caller(principal_id: Option<&str>) -> Result<()> {
    // clap checks `conflicts_with` only for a flag given before the
    // subcommand; one placed after it reaches `cli.principal_id` unchecked.
    if principal_id.is_some() {
        anyhow::bail!(
            "{} cannot be used with --principal-id: they could name two people",
            rocky_core::serve_caller::CALLER_FROM_STDIN_FLAG
        );
    }
    if std::env::var_os("ROCKY_PRINCIPAL_ID").is_some() {
        anyhow::bail!(
            "{} cannot be used with ROCKY_PRINCIPAL_ID: they could name two people",
            rocky_core::serve_caller::CALLER_FROM_STDIN_FLAG
        );
    }
    rocky_core::serve_caller::adopt(std::io::stdin().lock())?;
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd as _;
        let null = std::fs::File::open("/dev/null").context("failed to open /dev/null")?;
        // SAFETY: both descriptors are open, and no other thread exists yet, so
        // nothing else is using stdin. `dup2` clears close-on-exec on the copy.
        if unsafe { libc::dup2(null.as_raw_fd(), libc::STDIN_FILENO) } == -1 {
            return Err(std::io::Error::last_os_error()).context("failed to close the job's stdin");
        }
    }
    Ok(())
}

/// Synchronous entry point. Parses the CLI first so clap can handle
/// `--version` / `--help` / `--completions` via its own short-circuit
/// (it calls `process::exit(0)` before we ever reach here) without
/// paying the tokio runtime construction cost. Only async commands
/// get the full runtime + tracing + miette setup (§P3.10).
///
/// Before this, `#[tokio::main]` wrapped the whole entry and built the
/// multi-thread runtime unconditionally — `rocky --version` used to take
/// ~100 ms cold just spinning up worker threads and registering the
/// global subscriber. Splitting it drops that to ~5 ms for the
/// fast-exit flags, which matters for shell prompt integrations and
/// editor-extension startup checks.
/// The first supplied default-plan flag, if any.
///
/// `rocky plan`'s own flags are declared `global = false` and documented
/// "Applies to the default plan subcommand only". The `Some(PlanSubcommand)`
/// dispatch reads none of them, so supplying one used to be accepted and
/// silently discarded (#1550).
///
/// Deliberately NOT clap's `args_conflicts_with_subcommands`. That conflicts
/// inherited GLOBALS as well when they appear before the subcommand, which
/// would refuse `rocky plan --output json promote b` — legitimate, and consumed
/// by the promote path. This sees only the flags `plan` itself declares.
///
/// Detection is by VALUE, not by clap's `ValueSource`. The three flags carrying
/// a `default_value` (`--shadow-suffix`, `--parallel`, `--base`) are compared
/// against that default, so passing one explicitly AT its default is not
/// reported — an invocation indistinguishable from omitting it, and identical
/// in effect.
fn offending_default_plan_flag(flags: &[(&'static str, bool)]) -> Option<&'static str> {
    flags
        .iter()
        .find(|(_, supplied)| *supplied)
        .map(|(name, _)| *name)
}

/// The models directory `rocky compile`, `rocky test` and `rocky ci` read:
/// `--models` as typed, or else `models/` beside the config file. The
/// compile reads `contracts/` and `functions/` beside this directory, so
/// `rocky --config sub/rocky.toml ci` run from another directory must find
/// `sub/models`, `sub/contracts` and `sub/functions`, not the ones under the
/// working directory. With the default `--config rocky.toml` this is
/// `models`, as before.
fn models_dir_or_default(
    config: &std::path::Path,
    models: Option<&std::path::Path>,
) -> std::path::PathBuf {
    match models {
        Some(dir) => dir.to_path_buf(),
        None => config
            .parent()
            .unwrap_or_else(|| std::path::Path::new(""))
            .join("models"),
    }
}

/// Which models `rocky compile` / `rocky ci` / `rocky test --declarative`
/// read: the named `--models` directory, or the whole project when none was
/// named. Decided by presence, so `--models models` keeps reading that one
/// directory.
fn model_scope(models: Option<&std::path::Path>) -> rocky_cli::commands::ModelScope {
    match models {
        Some(_) => rocky_cli::commands::ModelScope::Dir,
        None => rocky_cli::commands::ModelScope::WholeProject,
    }
}

/// How long process exit waits for blocking-pool work that is still running.
///
/// Dropping a `tokio` runtime waits — with no bound — for every `spawn_blocking`
/// task that has already started. That wait is invisible while a command runs to
/// completion, because nothing is in flight by then. It is reachable whenever a
/// future is dropped mid-statement, which is exactly what `rocky run --watch`
/// does when a signal lands during an iteration: the watch loop's `select!`
/// drops the iteration, `main` returns, and the process then sat waiting for the
/// abandoned statement after the operator pressed Ctrl-C (#1590).
///
/// # What this bounds, and what it does not
///
/// Only the **blocking pool**. Runtime shutdown drops async tasks immediately,
/// with or without this timeout, so nothing changes for the adapters that await
/// an async client — Databricks, Snowflake, BigQuery, Trino — or for the
/// content-addressed S3 path. Those were already abandoned the instant the
/// future was dropped.
///
/// The blocking pool carries two different kinds of work, and the timeout
/// cannot tell them apart:
///
/// - **Warehouse statements.** The DuckDB adapter runs every statement in
///   `spawn_blocking`. Each of those closures issues one statement, so cutting
///   one is the same as a crash during it and the WAL covers it. The one
///   closure that used to issue several — the loader's truncate-then-load — is
///   now a single explicit transaction for this reason
///   (`rocky-duckdb/src/loader.rs`).
/// - **State-ledger commits.** Deferred watermarks, table-progress checkpoints
///   and source markers are all handed to `spawn_blocking` so the redb fsync
///   does not stall the async task (`rocky-cli/src/commands/run.rs`).
///
/// The second kind is the known cost of this timeout, and it is deliberate
/// rather than overlooked. A redb batch is atomic, so a cut commit cannot tear
/// the ledger — but it can leave it *logically stale*. If a replication table's
/// rows committed in the warehouse and its watermark commit is then cut, the
/// next run re-reads from the old watermark and appends the same delta twice.
/// The unbounded drop this replaces would let that commit finish, at the price
/// of the hang it also produces.
///
/// Since #1606 `rocky run` has a cancellation token that separates "stop
/// starting warehouse work" from "settle the state tail": a signalled run
/// flushes its watermarks and writes its record before it returns, and
/// `--watch` drops an iteration only after it failed to settle within its own
/// grace. This timeout is now the backstop for that dropped case — a statement
/// still in flight on the blocking pool — not the thing that orders the state
/// tail.
///
/// # Why five seconds
///
/// `shutdown_timeout` is strictly the bounded form of what the drop already
/// does, so this can only make an exit faster; there is no slower path to
/// regress. The number trades two things off:
///
/// - **Long enough** that work about to land still lands. A redb commit is
///   normally milliseconds; five seconds is three orders of magnitude of
///   headroom, which is what keeps the staleness above rare rather than
///   routine.
/// - **Short enough** that the operator is not stuck. Once `main` returns there
///   is no escape hatch: `tokio`'s signal handler is still installed
///   process-wide, so a second Ctrl-C during this window does nothing and only
///   SIGKILL would work.
///
/// Five seconds is a deliberate budget, not a default — well clear of a local
/// commit, and well inside the patience of someone who has already asked rocky
/// to stop.
const RUNTIME_SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// The groups `rocky --help` shows, in order.
///
/// The first group is the core verb set. Clap cannot group subcommands under
/// headings, so [`with_grouped_help`] renders this table into the root help
/// template. Grouping changes only the help text: every verb, alias and
/// output schema stays as it is. A visible verb missing from this table is
/// listed under "Other commands", so a new verb never drops out of help.
const HELP_GROUPS: &[(&str, &[&str])] = &[
    (
        "Core commands",
        &[
            "compile", "run", "test", "plan", "review", "apply", "policy",
        ],
    ),
    ("Getting started", &["init", "playground"]),
    (
        "Model development",
        &[
            "validate",
            "discover",
            "dag",
            "catalog",
            "lineage",
            "lineage-diff",
            "ci",
            "ci-diff",
            "preview",
            "compare",
            "branch",
            "list",
            "emit-sql",
            "lint",
            "imports",
            "publish-ir",
        ],
    ),
    (
        "Data loading",
        &["load", "connector", "seed", "snapshot", "backfill"],
    ),
    (
        "Governance",
        &[
            "audit",
            "brief",
            "compliance",
            "product",
            "fulfill",
            "gc",
            "restore",
        ],
    ),
    (
        "Operations",
        &[
            "doctor",
            "state",
            "history",
            "replay",
            "trace",
            "cost",
            "metrics",
            "optimize",
            "profile",
            "profile-storage",
            "compact",
            "archive",
            "retention-status",
            "hooks",
            "tick",
        ],
    ),
    ("dbt migration", &["import-dbt", "validate-migration"]),
    (
        "AI",
        &[
            "ai",
            "ai-sync",
            "ai-explain",
            "ai-test",
            "ai-contract",
            "mcp",
        ],
    ),
    (
        "Integrations and tooling",
        &[
            "serve",
            "token",
            "lsp",
            "export-schemas",
            "export-openapi",
            "completions",
            "test-adapter",
            "init-adapter",
            "adapter",
        ],
    ),
    (
        "Other tools",
        &["docs", "shell", "estimate", "bench", "watch", "fmt"],
    ),
];

/// Parse the command line with the grouped root help.
///
/// Behaves like `Cli::parse()`: a parse error or `--help` prints and exits.
fn parse_cli() -> Cli {
    use clap::{CommandFactory, FromArgMatches};
    let mut cmd = with_grouped_help(Cli::command());
    let mut matches = cmd.get_matches_mut();
    Cli::from_arg_matches_mut(&mut matches)
        .map_err(|e| e.format(&mut cmd))
        .unwrap_or_else(|e| e.exit())
}

/// Replace the flat "Commands:" list in the root help with [`HELP_GROUPS`].
fn with_grouped_help(cmd: clap::Command) -> clap::Command {
    let listing = grouped_subcommand_listing(&cmd);
    let header = cmd.get_styles().get_header();
    let template = format!(
        "{{before-help}}{{about-with-newline}}\n{{usage-heading}} {{usage}}\n\n{listing}\
         {}Options:{}\n{{options}}{{after-help}}",
        header.render(),
        header.render_reset()
    );
    cmd.help_template(template)
}

/// Render the visible subcommands of `cmd`, grouped by [`HELP_GROUPS`].
fn grouped_subcommand_listing(cmd: &clap::Command) -> String {
    use std::fmt::Write as _;
    let styles = cmd.get_styles();
    let (header, literal) = (styles.get_header(), styles.get_literal());
    let visible: Vec<&clap::Command> = cmd.get_subcommands().filter(|c| !c.is_hide_set()).collect();
    let width = visible
        .iter()
        .map(|c| c.get_name().len())
        .max()
        .unwrap_or(0);

    let mut out = String::new();
    let mut section = |title: &str, cmds: &[&clap::Command]| {
        if cmds.is_empty() {
            return;
        }
        let _ = writeln!(out, "{}{title}:{}", header.render(), header.render_reset());
        for c in cmds {
            let about = c.get_about().map(ToString::to_string).unwrap_or_default();
            let _ = writeln!(
                out,
                "  {}{:width$}{}  {about}",
                literal.render(),
                c.get_name(),
                literal.render_reset(),
            );
        }
        out.push('\n');
    };

    let mut placed = std::collections::HashSet::new();
    for (title, names) in HELP_GROUPS {
        let cmds: Vec<&clap::Command> = names
            .iter()
            .filter_map(|n| visible.iter().copied().find(|c| c.get_name() == *n))
            .collect();
        placed.extend(names.iter().copied());
        section(title, &cmds);
    }
    let rest: Vec<&clap::Command> = visible
        .iter()
        .copied()
        .filter(|c| !placed.contains(c.get_name()))
        .collect();
    section("Other commands", &rest);
    out
}

fn main() -> Result<()> {
    // Must run before `Cli::parse()`: clap emits `--help` / `--version`
    // through `println!`, which panics on EPIPE if SIGPIPE is ignored.
    reset_sigpipe();

    let cli = parse_cli();
    // Before anything here can start a process or a thread.
    if cli.caller_from_stdin {
        adopt_serve_caller(cli.principal_id.as_deref())?;
    }
    // A Pipes writer must receive EPIPE as a Rust error. With SIG_DFL,
    // Dagster closing its stream would kill this process before the run
    // releases its idempotency claim. Keep the ordinary CLI pipe behavior
    // above for help/version and commands that never open a Pipes channel.
    #[cfg(unix)]
    if std::env::var_os(rocky_cli::pipes::ENV_PIPES_CONTEXT).is_some()
        && matches!(
            &cli.command,
            Command::Run { .. }
                | Command::Apply { .. }
                | Command::Snapshot { .. }
                | Command::Fulfill { .. }
        )
    {
        // SAFETY: this runs before the Tokio runtime and its threads exist.
        unsafe { libc::signal(libc::SIGPIPE, libc::SIG_IGN) };
    }
    // Resolve the effective output format: an explicit `--output` always wins;
    // otherwise TTY-detect (table at a terminal, json when piped). Computed
    // here because `json` feeds both `init_tracing` and the miette hook.
    let output = resolve_output(cli.output.clone(), std::io::stdout().is_terminal());
    let json = matches!(output, OutputFormat::Json);

    // Install the rustls crypto provider before any TLS handshake. Runs
    // after `Cli::parse()` so the `--version` / `--help` fast-exit stays
    // untouched, and before the runtime so every async command (discover,
    // doctor, ...) sees the process-level default. See `install_crypto_provider`.
    install_crypto_provider();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to build tokio runtime")?;

    // Bound the shutdown wait — see `RUNTIME_SHUTDOWN_GRACE`.
    //
    // `shutdown_timeout` consumes the runtime, so it cannot be reached by a
    // `?` or a panic escaping `block_on`. `catch_unwind` keeps the two ordered
    // on every exit path: the payload is re-raised unchanged afterwards, so the
    // panic message, the hook and the exit status are all what they were. In
    // the release profile `panic = "abort"` means the `Err` arm is never taken;
    // it is the debug binary `install-dev.sh` builds by default, and `cargo
    // test`, that unwind.
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(run_async(cli, json))
    }));
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_GRACE);
    match outcome {
        Ok(result) => result,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// Install the process-level rustls [`CryptoProvider`] before any TLS.
///
/// The dependency graph compiles in *both* rustls crypto backends —
/// `ring` (via `object_store` and `ureq`) and `aws_lc_rs` (via
/// `jsonwebtoken` + `rustls`). With two providers present, rustls cannot
/// determine a default from crate features, so the first
/// `rustls::ClientConfig::builder()` — which `reqwest` calls when building
/// the HTTPS client for `discover`, `doctor`, and every other network path
/// — panics with *"Could not automatically determine the process-level
/// CryptoProvider from Rustls crate features"*. Installing aws-lc-rs
/// explicitly resolves the ambiguity; it matches the aws-lc-rs stack already
/// in the tree (`reqwest` `rustls`, `tonic` `tls-aws-lc`, `jsonwebtoken`
/// `aws_lc_rs`).
///
/// Idempotent: a no-op if a provider was already installed (the `Err`
/// returned by [`install_default`] carries the existing provider, which we
/// intentionally discard).
///
/// [`CryptoProvider`]: rustls::crypto::CryptoProvider
/// [`install_default`]: rustls::crypto::CryptoProvider::install_default
fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Parse `--governance-override` from its CLI string form.
///
/// Accepts an inline JSON object (`'{...}'`) or an `@file.json` reference. The
/// parsed `GovernanceOverride` is used both by `rocky run` directly and by
/// `rocky plan` to capture intent into the persisted `RunPlan` payload.
fn parse_governance_override(
    raw: Option<&str>,
) -> Result<Option<rocky_core::config::GovernanceOverride>> {
    let Some(s) = raw else {
        return Ok(None);
    };
    let parsed: rocky_core::config::GovernanceOverride = if let Some(path) = s.strip_prefix('@') {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read governance override file: {path}"))?;
        serde_json::from_str(&content)
            .with_context(|| format!("failed to parse governance override from {path}"))?
    } else {
        serde_json::from_str(s).context("failed to parse governance override JSON")?
    };
    Ok(Some(parsed))
}

/// Process exit-code convention for the `rocky` CLI.
///
/// Each non-zero code means a distinct condition so wrappers
/// (Dagster, CI, shell scripts) can branch without parsing output:
///
/// | code | meaning |
/// |------|---------|
/// | `0`  | success |
/// | `1`  | total / generic failure (e.g. `rocky run` with no tables copied, config error) |
/// | `2`  | partial/failed work: `rocky run` some tables materialized + some failed, or `rocky tick` had at least one executed run fail or come back partial (Dagster `allow_partial=True` keys on this) |
/// | `3`  | `rocky doctor` found a Critical health check |
/// | `4`  | `rocky fulfill` applied a plan whose output fails a declared check |
/// | `130`| interrupted by SIGINT / SIGTERM |
///
/// `2` is reserved for run/tick partial-or-failed work (both surface it via the
/// shared `PartialFailure` sentinel); doctor-critical was split off to `3` so
/// it no longer collides with it. `rocky ci` exits `0` or `1`, and its JSON
/// `exit_code` reports that same code; warnings do not change it.
/// Resolve the state-file namespace for this invocation, if any.
///
/// Precedence:
/// 1. An explicit `--state-path` disables namespacing entirely (returns
///    `None`); the explicit path is honored verbatim downstream. Checked here
///    so a `--state-namespace` typo doesn't error out a run that the explicit
///    path already pins.
/// 2. `--state-namespace <key>` — validated as a SQL identifier
///    (`^[a-zA-Z0-9_]+$`); an invalid key is a hard error so a path-traversal
///    or tenant-collision value never silently composes a file path.
/// 3. `[state] namespacing = "pipeline"` — best-effort: load the config and, if
///    exactly one pipeline is defined (or it resolves unambiguously), use its
///    name. If the config can't be loaded or the pipeline is ambiguous, fall
///    back to the global state file rather than failing the invocation (a
///    convenience knob should never block a command that doesn't even touch a
///    single pipeline). Use `--state-namespace` for explicit multi-pipeline /
///    multi-tenant fan-out.
fn resolve_state_namespace(cli: &Cli) -> Result<Option<String>> {
    // Explicit --state-path wins and disables namespacing.
    if cli.state_path.is_some() {
        return Ok(None);
    }

    if let Some(ns) = cli.state_namespace.as_deref() {
        rocky_core::state::validate_namespace(ns).map_err(|e| {
            anyhow::anyhow!(
                "invalid --state-namespace '{ns}': {e}. A state namespace becomes a \
                 file path segment, so it must be a SQL identifier (^[a-zA-Z0-9_]+$)."
            )
        })?;
        return Ok(Some(ns.to_string()));
    }

    // Config-driven `[state] namespacing = "pipeline"`. Best-effort: this site
    // runs for every command, so a config that doesn't parse (or isn't a
    // single-pipeline project) must not hard-fail here.
    let Ok(cfg) = rocky_core::config::load_rocky_config(&cli.config) else {
        return Ok(None);
    };
    // Ambiguous (multiple pipelines), empty, or a pipeline name that is not a
    // valid file segment: fall back to the global file. The user should pass
    // `--state-namespace` to fan out. `rocky mcp` and `rocky lsp` derive the
    // same namespace through the same helper (#2587).
    Ok(cfg.state_namespace().map(str::to_string))
}

async fn run_async(cli: Cli, json: bool) -> Result<()> {
    // Install miette's fancy handler for rich error rendering in text mode.
    // In JSON mode we skip it — errors are serialized as structured data.
    if !json {
        miette::set_hook(Box::new(|_| {
            Box::new(
                miette::MietteHandlerOpts::new()
                    .terminal_links(true)
                    .context_lines(2)
                    .tab_width(4)
                    .build(),
            )
        }))
        .ok(); // Ignore if already set (e.g., in tests)
    }

    // Init structured logging (JSON when output is JSON, human-readable
    // otherwise). When the `otel` feature is enabled and
    // `OTEL_EXPORTER_OTLP_ENDPOINT` is set, this also registers the
    // `tracing-opentelemetry` layer + W3C `TraceContextPropagator` so
    // every existing `info_span!` is exported via OTLP gRPC. The
    // returned guard owns the OTel batch span processor's tracer
    // provider — bind it to a `_` prefix so it lives until the end of
    // `run_async`; dropping it earlier loses the final batch on exit.
    let _tracing_guard = rocky_observe::tracing_setup::init_tracing(json);

    // Adopt an upstream `TRACEPARENT`, when one was handed to this process, as
    // the parent of the root spans opened below — so a `rocky run` spawned by
    // `rocky serve --scheduler` reports inside the `scheduler.tick` trace
    // rather than as an unrelated one, and so does any invocation an
    // orchestrator or CI job launches with the variable exported. Must be
    // bound (not discarded): the context stays installed only while the guard
    // lives, and the root spans are opened by the dispatch below. Inert
    // without `TRACEPARENT`, on a malformed value, and in a build without the
    // `otel` feature — never a failure, always a self-rooted trace.
    let _remote_parent = rocky_observe::tracing_setup::adopt_remote_parent();

    let config_path = cli.config.clone();

    // Apply can write policy state before its run reaches PipesEmitter::detect.
    // DAG seeds bypass that detector, and watch absorbs iteration errors.
    // Validate these binary entry points before any of those paths begin.
    if matches!(
        &cli.command,
        Command::Run { .. }
            | Command::Apply { .. }
            | Command::Snapshot { .. }
            | Command::Fulfill { .. }
    ) {
        rocky_cli::pipes::PipesEmitter::validate_requested()?;
    }

    // Resolve `--state-path` once so every command below sees the same
    // canonical location. When the caller didn't pass `--state-path`
    // explicitly, the resolver prefers `<models>/.rocky-state.redb`
    // (the new default — matches `rocky lsp`), falls back to a legacy
    // `.rocky-state.redb` in CWD with a one-time deprecation warning on
    // stderr, and picks the new default for fresh projects.
    //
    // `models_dir` here is `models/` beside the config file — the directory
    // `rocky mcp` and `rocky lsp` resolve against, so all three read one
    // store (#2589). A store left at the old default, `./models` under the
    // working directory, keeps working with a warning to move it. The
    // per-command `--models` override (on `rocky run`, `rocky compile`,
    // etc.) intentionally doesn't feed back in — the state file lives
    // with the project, not with a one-shot `--models` override.
    //
    // Namespacing (opt-in, default off): redb permits one writer per state
    // file, so fanning out one `rocky run` per pipeline/client against the
    // single global file serializes them on one advisory lock.
    // `--state-namespace <key>` (or `[state] namespacing = "pipeline"`) routes
    // this invocation to its own `<models>/.rocky-state/<key>.redb`. An
    // explicit `--state-path` is a hard override that disables namespacing.
    // The default (neither set) is byte-identical to today.
    // Every command, including the ones that read only the state store
    // (`rocky audit`, `rocky history`), renders a resolved `${VAR}` value as
    // `${NAME}` only if the registry holds it. Prime it from the config text
    // up front; this never fails (#1919).
    rocky_core::config::prime_secret_registry(&cli.config);
    let state_namespace: Option<String> = resolve_state_namespace(&cli)?;
    let resolved = rocky_core::state::resolve_cli_state_path(
        cli.state_path.as_deref(),
        state_namespace.as_deref(),
        &cli.config,
        std::path::Path::new("models"),
    );
    if let Some(ref w) = resolved.warning {
        warn!(target: "rocky::state_path", "{w}");
    }
    let state_path: PathBuf = resolved.path;

    let result: Result<()> = match cli.command {
        Command::Init { path, template } => rocky_cli::commands::init(&path, Some(&template)),
        Command::Apply {
            plan_id,
            expect_spec_digest,
        } => {
            // The enforcement principal is the apply-time runtime identity
            // (`--principal` / `ROCKY_PRINCIPAL`), NOT the plan's stored field:
            // an agent running `rocky apply` is gated as agent regardless of the
            // (tamperable) plan file. Combined most-restrictively with the
            // plan's kind-forced principal inside each seam.
            let runtime_principal = resolve_cli_principal(cli.principal)?;
            let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
            rocky_cli::commands::run_apply(
                &cli.config,
                &plan_id,
                &state_path,
                runtime_principal,
                &actor,
                expect_spec_digest.as_deref(),
                json,
            )
            .await
        }
        Command::Review {
            plan_id,
            base,
            approve,
            queue,
            status,
            models,
        } => {
            if queue {
                rocky_cli::commands::run_review_queue(&cli.config, &state_path, &models, json)
            } else if status {
                let Some(plan_id) = plan_id else {
                    anyhow::bail!("`rocky review --status` needs a <plan-id>");
                };
                rocky_cli::commands::run_review_status(&state_path, &plan_id, json)
            } else {
                let Some(plan_id) = plan_id else {
                    anyhow::bail!(
                        "`rocky review` needs a <plan-id> to review, or `--queue` to list the \
                         pending-review queue"
                    );
                };
                // Resolved only on an approval, so a malformed
                // `ROCKY_PRINCIPAL_ID` cannot refuse a dry run.
                let approval = if approve {
                    Some(rocky_cli::commands::ApprovalContext {
                        actor: resolve_cli_principal_id(cli.principal_id.as_deref(), None)?,
                        principal: resolve_cli_principal(cli.principal)?,
                    })
                } else {
                    None
                };
                rocky_cli::commands::run_review(
                    &cli.config,
                    &state_path,
                    &plan_id,
                    &base,
                    approval,
                    json,
                )
                .await
            }
        }
        Command::Backfill {
            model,
            from_last_run,
            from,
            to,
            no_downstream,
            models,
        } => {
            rocky_cli::commands::run_backfill(
                &cli.config,
                &state_path,
                &models,
                &model,
                from_last_run,
                from.as_deref(),
                to.as_deref(),
                !no_downstream,
                &resolve_cli_principal_id(cli.principal_id.as_deref(), None)?,
                json,
            )
            .await
        }
        Command::Fulfill {
            subcommand,
            product,
            retry,
        } => match subcommand {
            Some(FulfillSubcommand::ApproveSpec { product }) => {
                rocky_fulfill::run_fulfill_approve_spec(&cli.config, &state_path, &product, json)
            }
            None => match product {
                Some(product) => {
                    rocky_fulfill::run_fulfill(
                        &cli.config,
                        &state_path,
                        &product,
                        retry,
                        &resolve_cli_principal_id(cli.principal_id.as_deref(), None)?,
                        json,
                    )
                    .await
                }
                None => anyhow::bail!(
                    "usage: rocky fulfill <product> [--retry] | rocky fulfill approve-spec \
                     <product>"
                ),
            },
        },
        Command::Product { subcommand } => match subcommand {
            ProductSubcommand::Verify { product } => {
                rocky_cli::commands::run_product_verify(&cli.config, &product, json)
            }
            ProductSubcommand::Compile { product } => {
                rocky_cli::commands::run_product_compile(&cli.config, &product, &state_path, json)
            }
            ProductSubcommand::Status { product } => {
                rocky_cli::commands::run_product_status(&cli.config, &product, &state_path, json)
            }
            ProductSubcommand::List => {
                rocky_cli::commands::run_product_list(&cli.config, &state_path, json)
            }
            ProductSubcommand::Journal { product } => {
                rocky_cli::commands::run_product_journal(&cli.config, &product, &state_path, json)
            }
            ProductSubcommand::Approve {
                product,
                expect_digest,
            } => rocky_cli::commands::run_product_approve(
                &cli.config,
                &product,
                &state_path,
                expect_digest.as_deref(),
                json,
            ),
            ProductSubcommand::ClearBreach { product, model } => {
                rocky_cli::commands::run_product_clear_breach(
                    &cli.config,
                    &product,
                    &model,
                    &state_path,
                    json,
                )
                .await
            }
        },
        Command::Policy { subcommand } => match subcommand {
            PolicySubcommand::Check {
                principal,
                capability,
                model,
                models,
            } => rocky_cli::commands::run_policy_check(
                &cli.config,
                &models,
                principal.into(),
                capability.into(),
                &model,
                json,
            ),
            PolicySubcommand::Test {} => rocky_cli::commands::run_policy_test(&cli.config, json),
            PolicySubcommand::Show {} => {
                rocky_cli::commands::run_policy_show(&cli.config, &state_path, json).await
            }
            PolicySubcommand::Freeze {
                principal,
                scope,
                reason,
            } => rocky_cli::commands::run_policy_freeze(
                &cli.config,
                &state_path,
                principal.map(Into::into),
                scope,
                reason,
                false,
                &resolve_cli_principal_id(cli.principal_id.as_deref(), None)?,
                json,
            ),
            PolicySubcommand::Unfreeze {
                principal,
                scope,
                reason,
            } => rocky_cli::commands::run_policy_freeze(
                &cli.config,
                &state_path,
                principal.map(Into::into),
                scope,
                reason,
                true,
                &resolve_cli_principal_id(cli.principal_id.as_deref(), None)?,
                json,
            ),
        },
        Command::Audit {
            for_subject,
            scorecard,
            by,
            window,
            product,
            actor,
            since,
            models,
        } => {
            if scorecard {
                rocky_cli::commands::run_audit_scorecard(
                    &state_path,
                    by.into(),
                    window.as_deref(),
                    json,
                )
            } else {
                match for_subject {
                    Some(selector) => rocky_cli::commands::run_audit_for(
                        &cli.config,
                        &state_path,
                        &models,
                        &selector,
                        json,
                    ),
                    None => rocky_cli::commands::run_audit(
                        &state_path,
                        product.as_deref(),
                        actor.as_deref(),
                        since.as_deref(),
                        json,
                    ),
                }
            }
        }
        Command::Brief { since } => {
            rocky_cli::commands::run_brief(&state_path, &cli.config, since.into(), json)
        }
        Command::Tick {
            dry_run,
            pipeline,
            now,
        } => {
            rocky_cli::commands::run_tick(&cli.config, &state_path, dry_run, pipeline, now, json)
                .await
        }
        Command::Validate => rocky_cli::commands::validate(&cli.config, json),
        Command::Discover {
            pipeline,
            with_schemas,
            emit_fivetran_state_to,
            no_cache,
        } => {
            rocky_cli::commands::discover(
                &cli.config,
                pipeline.as_deref(),
                &state_path,
                with_schemas,
                emit_fivetran_state_to.as_deref(),
                no_cache,
                json,
            )
            .await
        }
        Command::Plan {
            subcommand,
            filter,
            pipeline,
            model,
            select,
            exclude,
            state_ref,
            governance_override,
            models: models_dir,
            all,
            resume,
            resume_latest,
            shadow,
            shadow_suffix,
            shadow_schema,
            branch,
            partition,
            from,
            to,
            latest,
            missing,
            lookback,
            parallel,
            dag,
            idempotency_key,
            env,
            semantic,
            intent,
            base,
            cost_estimate,
        } => {
            // #1550: a default-plan flag alongside a plan subcommand used to be
            // ACCEPTED and then silently discarded — the dispatch below reads
            // none of them, so `rocky plan --resume-latest promote <b>` ran the
            // promote and threw the flag away. Checked here, before any work,
            // and only over the flags `plan` itself declares: inherited globals
            // (`--output`, `--principal`) are consumed by the promote path and
            // must keep working before the subcommand.
            let non_default_cost = cost_estimate != CostEstimateMode::Heuristic;
            if subcommand.is_some()
                && let Some(flag) = offending_default_plan_flag(&[
                    ("--filter", filter.is_some()),
                    ("--pipeline", pipeline.is_some()),
                    ("--model", model.is_some()),
                    ("--select", !select.is_empty()),
                    ("--exclude", !exclude.is_empty()),
                    ("--state-ref", state_ref.is_some()),
                    ("--governance-override", governance_override.is_some()),
                    ("--models", models_dir.is_some()),
                    ("--all", all),
                    ("--resume", resume.is_some()),
                    ("--resume-latest", resume_latest),
                    ("--shadow", shadow),
                    ("--shadow-suffix", shadow_suffix != "_rocky_shadow"),
                    ("--shadow-schema", shadow_schema.is_some()),
                    ("--branch", branch.is_some()),
                    ("--partition", partition.is_some()),
                    ("--from", from.is_some()),
                    ("--to", to.is_some()),
                    ("--latest", latest),
                    ("--missing", missing),
                    ("--lookback", lookback.is_some()),
                    ("--parallel", parallel != 1),
                    ("--dag", dag),
                    ("--idempotency-key", idempotency_key.is_some()),
                    ("--env", env.is_some()),
                    ("--semantic", semantic),
                    ("--intent", intent.is_some()),
                    ("--base", base != "main"),
                    ("--cost-estimate", non_default_cost),
                ])
            {
                anyhow::bail!(
                    "{flag} applies to the default `rocky plan`, and a plan subcommand was \
                     given. It would be accepted and then ignored. Drop it, or run \
                     `rocky plan {flag} ...` without the subcommand."
                );
            }
            match subcommand {
                None => {
                    // Mirror the `rocky run` guard: --idempotency-key is mutually
                    // exclusive with --resume / --resume-latest. Enforced at plan
                    // time so a malformed plan never lands on disk.
                    if idempotency_key.is_some() && (resume.is_some() || resume_latest) {
                        anyhow::bail!(
                            "--idempotency-key cannot be combined with --resume / --resume-latest \
                         (resume is an explicit override of idempotent skip)"
                        );
                    }
                    let selection = rocky_cli::selection::SelectionArgs {
                        select,
                        exclude,
                        state_ref,
                        state_working_tree: false,
                        required_model: None,
                        run_vars: Default::default(),
                    };
                    let model = if selection.is_active() {
                        anyhow::ensure!(
                            !all && filter.is_none() && !dag,
                            "--select / --exclude cannot be combined with --all, --filter, or --dag"
                        );
                        let selection = selection.with_model(model.as_deref())?;
                        let set = rocky_cli::commands::resolve_run_selection(
                            &cli.config,
                            &state_path,
                            cli.cache_ttl,
                            pipeline.as_deref(),
                            models_dir.as_deref(),
                            &selection,
                            rocky_cli::selection::UnparseableModels::Refuse,
                        )?;
                        match set.len() {
                            0 => anyhow::bail!(
                                "the selection matched no models; no plan was written"
                            ),
                            1 => set.into_iter().next(),
                            n => anyhow::bail!(
                                "the selection resolved to {n} models, but a persisted plan \
                                 carries one model; narrow the selection, or use `rocky run \
                                 --select` to build several models in one step"
                            ),
                        }
                    } else {
                        model
                    };
                    let gov_override = parse_governance_override(governance_override.as_deref())?;
                    let partition_opts = rocky_cli::commands::PartitionRunOptions {
                        partition,
                        from,
                        to,
                        latest,
                        missing,
                        lookback,
                        parallel,
                    };
                    // Only persist `shadow_suffix` when shadow mode is actually
                    // requested (either --shadow or --branch). Otherwise it's the
                    // clap default `_rocky_shadow` and would pollute every plan's
                    // payload — and change the plan_id hash — for plans where the
                    // flag is meaningless.
                    let shadow_suffix = if shadow || branch.is_some() {
                        Some(shadow_suffix)
                    } else {
                        None
                    };
                    let run_options = rocky_cli::commands::PlanRunOptions {
                        model,
                        all,
                        resume,
                        resume_latest,
                        shadow,
                        shadow_suffix,
                        shadow_schema,
                        branch,
                        dag,
                        idempotency_key,
                        governance_override: gov_override,
                        models_dir,
                        partition_opts,
                        principal: Some(resolve_cli_principal(cli.principal)?),
                        intent,
                    };
                    rocky_cli::commands::plan(
                        &cli.config,
                        filter.as_deref(),
                        pipeline.as_deref(),
                        env.as_deref(),
                        &run_options,
                        semantic,
                        &base,
                        &state_path,
                        cost_estimate,
                        json,
                    )
                    .await
                }
                Some(PlanSubcommand::Promote {
                    name,
                    base,
                    allow_breaking,
                    allow_failing_tests,
                    filter: promote_filter,
                    pipeline: promote_pipeline,
                    models,
                }) => {
                    let cwd = std::env::current_dir()
                        .context("failed to get current working directory")?;
                    rocky_cli::commands::plan_promote(
                        &cwd,
                        &cli.config,
                        &models,
                        &base,
                        &name,
                        promote_filter.as_deref(),
                        promote_pipeline.as_deref(),
                        allow_breaking,
                        allow_failing_tests,
                        &state_path,
                        resolve_cli_principal(cli.principal)?,
                        json,
                    )
                    .await
                }
            }
        }
        Command::Run {
            filter,
            pipeline,
            model,
            selection,
            contracts,
            governance_override,
            models: models_dir,
            all: run_all,
            resume,
            resume_latest,
            retry_failed,
            shadow,
            keep_shadow,
            shadow_suffix,
            shadow_schema,
            branch,
            partition,
            from,
            to,
            latest,
            missing,
            lookback,
            parallel,
            dag,
            idempotency_key,
            env,
            watch,
            defer,
            defer_to,
            defer_to_state,
            defer_run_id,
            skip_unchanged,
            force_rebuild,
            tests,
            batch_tests,
            no_reuse,
            no_prune,
            no_sync_trigger,
            full_refresh,
            refuse_hooks,
            var,
            assume_fresh_state,
        } => {
            // `--select` / `--exclude`: resolve to model names up front. One
            // model becomes `--model` (the unchanged single-model path); more
            // ride `DeferOptions::selected_models` into the same model-only arm.
            let mut selection = selection.into_selection();
            // The selector graph substitutes `@var(...)` before it parses model
            // SQL, with the same `--var` values the run itself uses (#2315).
            selection.run_vars = rocky_core::run_vars::RunVars::parse_pairs(&var)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            // `--retry-failed` resolves to a model selection and the pipeline it
            // belongs to, then takes the same model-only path as `--select`.
            let mut pipeline = pipeline;
            let mut retry_pipeline: Option<(String, String)> = None;
            let retry_selection = match retry_failed {
                Some(run_id) => {
                    anyhow::ensure!(
                        filter.is_none() && !run_all,
                        "--retry-failed reruns models of a transformation pipeline and cannot \
                         be combined with --filter or --all"
                    );
                    Some(rocky_cli::commands::resolve_retry_failed(
                        &cli.config,
                        &state_path,
                        pipeline.as_deref(),
                        models_dir.as_deref(),
                        run_id.as_deref(),
                        branch.as_deref(),
                    )?)
                }
                None => None,
            };
            let (model, selected_models) = if let Some(retry) = retry_selection {
                tracing::info!(
                    run_id = retry.run_id.as_str(),
                    models = retry.models.len(),
                    "retrying failed and unbuilt models"
                );
                pipeline = Some(retry.pipeline.clone());
                retry_pipeline = Some((retry.pipeline, retry.run_id));
                let mut set = retry.models;
                if set.len() == 1 {
                    (set.pop_first(), None)
                } else {
                    (None, Some(set))
                }
            } else if selection.is_active() {
                anyhow::ensure!(
                    !dag && !watch
                        && !run_all
                        && filter.is_none()
                        && resume.is_none()
                        && !resume_latest,
                    "--select / --exclude choose transformation models and cannot be combined \
                     with --dag, --watch, --all, --filter, --resume, or --resume-latest"
                );
                let selection = selection.with_model(model.as_deref())?;
                let mut set = rocky_cli::commands::resolve_run_selection(
                    &cli.config,
                    &state_path,
                    cli.cache_ttl,
                    pipeline.as_deref(),
                    models_dir.as_deref(),
                    &selection,
                    rocky_cli::selection::UnparseableModels::Keep,
                )?;
                if set.is_empty() {
                    // dbt semantics: an empty selection is "nothing to do",
                    // not an error. The warning is already logged. JSON
                    // callers still get a (empty, successful) `RunOutput`.
                    if json {
                        let mut output = rocky_cli::output::RunOutput::new(String::new(), 0, 1);
                        output.pipeline_type = Some("transformation".to_string());
                        output.status = output.derive_run_status();
                        rocky_cli::output::print_json(&output)?;
                    }
                    return Ok(());
                }
                if set.len() == 1 {
                    (set.pop_first(), None)
                } else {
                    (None, Some(set))
                }
            } else {
                (model, None)
            };
            // Reject an unsupported pipeline using config alone. Resolving a
            // branch opens the state store, even when it is read-only.
            if let Some(name) = branch.as_ref() {
                rocky_cli::commands::validate_branch_name(name)?;
                let config = rocky_core::config::load_rocky_config(&cli.config)?;
                let pending_shadow = rocky_core::shadow::ShadowConfig {
                    suffix: shadow_suffix.clone(),
                    schema_override: None,
                    cleanup_after: false,
                    branch: Some(name.clone()),
                };
                // A multi-model `--select` takes the model-only path, so it
                // is gated like `--model`.
                let selected_model = model.as_deref().or_else(|| {
                    selected_models
                        .as_ref()
                        .and_then(|set| set.first())
                        .map(String::as_str)
                });
                rocky_cli::commands::require_shadow_support_for_config(
                    &config,
                    pipeline.as_deref(),
                    selected_model,
                    &pending_shadow,
                )?;
            }
            // Resolve branch names through the shared name-to-schema funnel.
            let branch_shadow_config = branch
                .as_ref()
                .map(|name| {
                    rocky_cli::commands::resolve_branch_shadow_config(
                        &state_path,
                        name,
                        shadow_suffix.clone(),
                    )
                })
                .transpose()?;
            // Parse `--var name=value` pairs into the run-variable map. A
            // malformed pair (no `=`, empty/invalid name) is a clear CLI error.
            let run_vars = rocky_core::run_vars::RunVars::parse_pairs(&var)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            // Every compile reads the project `contracts/` directory without a
            // flag, on every run shape, and a model with a contract error is
            // not written. `--contracts` swaps the directory. With `--model`
            // outside `--dag` it is also the selected-model guard: the model
            // must have a contract there, and `run` refuses the options that
            // guard cannot cover.
            if contracts.is_some() && watch {
                anyhow::bail!(
                    "--contracts is not supported with --watch; put the contracts in the \
                     project `contracts/` directory, which every run reads"
                );
            }
            let run_contracts = contracts.as_deref().map(|dir| {
                if model.is_some() && !dag {
                    rocky_cli::commands::RunContracts::SelectedModelGuard(dir)
                } else {
                    rocky_cli::commands::RunContracts::Directory(dir)
                }
            });
            // `--models` is not threaded into the `--dag` dispatch path either.
            // The unified DAG resolves each transformation pipeline's own
            // `models` glob from rocky.toml, so an override passed here would be
            // silently ignored and the DAG built from a different set of files
            // than the caller asked for. Reject it loudly.
            if models_dir.is_some() && dag {
                anyhow::bail!(
                    "--models is not supported with --dag (it would be silently \
                     dropped); the unified DAG resolves each transformation \
                     pipeline's own `models` glob from rocky.toml"
                );
            }
            // --idempotency-key is mutually exclusive with --resume / --resume-latest:
            // a resume is an explicit override and should never be short-circuited.
            if idempotency_key.is_some() && (resume.is_some() || resume_latest) {
                anyhow::bail!(
                    "--idempotency-key cannot be combined with --resume / --resume-latest \
                     (resume is an explicit override of idempotent skip)"
                );
            }
            // --assume-fresh-state only makes sense against a remote `[state]`
            // backend: it elects past a FAILED remote download. On the Local
            // backend there is no remote download to elect past, so the flag
            // can only mean operator confusion — reject it before any work. A
            // genuinely-absent config resolves to the Local default; any other
            // config error aborts (the run would refuse the same config).
            if assume_fresh_state {
                let backend = match rocky_core::config::load_rocky_config(&cli.config) {
                    Ok(cfg) => cfg.state.backend,
                    Err(rocky_core::config::ConfigError::FileNotFound { .. }) => {
                        rocky_core::config::StateBackend::Local
                    }
                    Err(e) => {
                        return Err(anyhow::Error::new(e).context(format!(
                            "cannot validate --assume-fresh-state: {} failed to load, so the \
                             [state] backend cannot be resolved",
                            cli.config.display()
                        )));
                    }
                };
                if matches!(backend, rocky_core::config::StateBackend::Local) {
                    anyhow::bail!(
                        "--assume-fresh-state requires a remote `[state]` backend (s3, gcs, \
                         valkey, or tiered): with the local backend there is no remote-state \
                         download whose failure could be treated as a fresh start"
                    );
                }
            }
            // Parse governance override (JSON string or @file.json)
            let gov_override = parse_governance_override(governance_override.as_deref())?;

            // Resolve --branch to the same machinery as --shadow. clap
            // guarantees branch can't coexist with `shadow` / `shadow_schema`.
            let shadow_config = if let Some(config) = branch_shadow_config {
                Some(config)
            } else if shadow {
                Some(rocky_core::shadow::ShadowConfig {
                    suffix: shadow_suffix,
                    schema_override: shadow_schema,
                    // A one-off `--shadow` object is disposable: it exists to
                    // be compared against production and then go away
                    // (#1273). This honours the documented default that
                    // nothing read before — the `false` here is what made
                    // shadow objects accumulate and let the next run write
                    // over its own leftover. The `--branch` arm above keeps
                    // `false` deliberately: a named branch's objects are the
                    // point of the branch.
                    cleanup_after: !keep_shadow,
                    branch: None,
                })
            } else {
                None
            };

            let partition_opts = rocky_cli::commands::PartitionRunOptions {
                partition,
                from,
                to,
                latest,
                missing,
                lookback,
                // The non-`--dag` default is 4, unchanged. `--dag` needs to
                // tell "unset" from "explicitly 4", so the flag stays an
                // `Option` up to here and the default is applied at its one
                // consumer rather than by clap (#1288).
                parallel: effective_parallel(parallel),
            };

            let defer_opts = rocky_cli::commands::DeferOptions {
                enabled: defer,
                defer_to,
                defer_state: defer_to_state.map(|path| rocky_cli::commands::DeferStateSource {
                    path,
                    run_id: defer_run_id,
                }),
                selected_models,
                record_pipeline: retry_pipeline.as_ref().map(|(p, _)| p.clone()),
                retry_of: retry_pipeline.map(|(_, id)| id),
                ..Default::default()
            };

            // CLI overlay for the opt-in model-skip gate. Default-OFF: both
            // flags absent ⇒ the gate never engages and the run is
            // byte-identical to before the gate existed.
            let skip_opts = rocky_cli::commands::SkipRunOptions {
                skip_unchanged,
                force_rebuild,
                no_reuse,
                no_prune,
                full_refresh,
                no_sync_trigger,
                no_source_sync: false,
                tests_on_run: tests.map(Into::into),
                batch_tests,
            };
            // Who is running (RV4-P1): stamped on the drift auto-apply
            // custody rows. Resolved here, once, for all three run shapes.
            let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
            // The principal class the `[policy]` plane gates the run as
            // (#2610): an agent is evaluated under the `run` capability. A
            // human, or a project with no `[policy]`, is never gated.
            let direct_gate = rocky_cli::commands::DirectRunGate::new(
                resolve_cli_principal(cli.principal)?,
                actor.clone(),
            );

            if watch {
                // `--watch` wraps the standard run path in a filesystem
                // watcher loop. clap conflict declarations on the
                // `--watch` arg already reject `--dag`, `--resume`,
                // `--resume-latest`, `--idempotency-key`, and `--model`,
                // so the watch wrapper can pass `None` for each.
                rocky_cli::commands::run_with_watch(
                    &cli.config,
                    filter.as_deref(),
                    pipeline.as_deref(),
                    &state_path,
                    gov_override.as_ref(),
                    json,
                    models_dir.as_deref(),
                    run_all,
                    shadow_config.as_ref(),
                    &partition_opts,
                    cli.cache_ttl,
                    env.as_deref(),
                    // Every file save re-runs the pipeline, so a trigger
                    // would start a vendor sync per save. `--watch` waits for
                    // a running sync but never starts one.
                    &rocky_cli::commands::SkipRunOptions {
                        no_sync_trigger: true,
                        ..skip_opts
                    },
                    &run_vars,
                    &actor,
                    Some(&direct_gate),
                )
                .await
            } else if dag {
                // `rocky run --dag` has no apply gate above it, so it loads the
                // one snapshot itself and hands it down. `run_with_dag` takes it
                // as a required parameter so that no caller can re-read the file
                // between a gate and execution (#1289).
                let loaded = std::sync::Arc::new(
                    rocky_core::config::load_rocky_config_fingerprinted(&cli.config).with_context(
                        || format!("failed to load config from {}", cli.config.display()),
                    )?,
                );
                if refuse_hooks {
                    rocky_cli::commands::refuse_configured_side_effects(&loaded.config.hooks)?;
                }
                // No outer `select!` on a signal here (#1606). Dropping the
                // DAG future skipped every settle step and exited 1. The DAG
                // owns its cancellation token now: on a signal it starts no
                // further node, lets the sub-run in flight settle, and
                // returns `Interrupted`, which maps to exit 130 below.
                rocky_cli::commands::run_with_dag_and_contracts(
                    &cli.config,
                    loaded,
                    &state_path,
                    json,
                    &partition_opts,
                    &skip_opts,
                    shadow_config.as_ref(),
                    // The raw flag, NOT `partition_opts.parallel` — that one
                    // has the default folded in and can no longer say whether
                    // the caller asked for a bound (#1288).
                    parallel,
                    &actor,
                    contracts.as_deref(),
                    &run_vars,
                    Some(&direct_gate),
                )
                .await
            } else {
                // `rocky run` is the first-class fused plan+apply convenience
                // for local iteration and automation; it routes through
                // `apply::run_apply_inline_for_run`. The canonical auditable
                // two-step (`rocky plan` + `rocky apply <plan-id>`) remains
                // available for production / PR gating.
                //
                // `rocky_cli::commands::run` handles SIGINT internally so it
                // can flush watermarks + mark in-flight tables as
                // `Interrupted` in the state store. On first Ctrl-C it
                // returns `Err` wrapping `rocky_cli::commands::Interrupted`;
                // the main() error handler below maps that to exit code 130.
                // No outer `select!` here — letting the internal handler own
                // the signal is what makes graceful cancellation possible.
                rocky_cli::commands::run_apply_inline_for_run(
                    &cli.config,
                    filter.as_deref(),
                    pipeline.as_deref(),
                    &state_path,
                    gov_override.as_ref(),
                    json,
                    models_dir.as_deref(),
                    run_all,
                    resume.as_deref(),
                    resume_latest,
                    shadow_config.as_ref(),
                    &partition_opts,
                    model.as_deref(),
                    cli.cache_ttl,
                    idempotency_key.as_deref(),
                    env.as_deref(),
                    &defer_opts,
                    &skip_opts,
                    &run_vars,
                    assume_fresh_state,
                    run_contracts,
                    &actor,
                    refuse_hooks,
                    direct_gate.principal,
                )
                .await
            }
        }
        Command::Compare {
            filter,
            pipeline,
            shadow_suffix,
            shadow_schema,
            thresholds,
        } => {
            let thresholds = match thresholds {
                Some(ref s) => {
                    serde_json::from_str(s).context("failed to parse thresholds JSON")?
                }
                None => rocky_core::compare::ComparisonThresholds::default(),
            };
            let shadow_cfg = rocky_core::shadow::ShadowConfig {
                suffix: shadow_suffix,
                schema_override: shadow_schema,
                cleanup_after: false,
                branch: None,
            };
            rocky_cli::commands::compare(
                &cli.config,
                filter.as_deref(),
                pipeline.as_deref(),
                &shadow_cfg,
                &thresholds,
                json,
            )
            .await
        }
        Command::Load {
            source_dir,
            format,
            target,
            pipeline,
            truncate,
            connector,
        } => {
            // WP-01 PR-B (2b): load the fingerprinted snapshot ONCE and thread
            // it (#1120 — `run_load` no longer self-loads), plus the SAME
            // canonical `state_path` resolved above for every command (the Run
            // dispatch passes the identical binding), replacing load's legacy
            // `<config_dir>/.rocky_state`. A standalone `rocky load` is never
            // plan-gated, so its terminal-upload durability follows the
            // configured `[state] on_upload_failure` (`ConfigDefault`).
            let loaded = rocky_core::config::load_rocky_config_fingerprinted(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;
            if let Some(connector) = connector {
                rocky_cli::commands::run_connector_load(
                    &cli.config,
                    &loaded,
                    &state_path,
                    &connector,
                    json,
                )
                .await
            } else {
                rocky_cli::commands::run_load(
                    &cli.config,
                    &loaded,
                    &state_path,
                    source_dir.as_deref(),
                    format.as_deref(),
                    target.as_deref(),
                    pipeline.as_deref(),
                    truncate,
                    rocky_core::state_sync::FinalizeDurability::ConfigDefault,
                    json,
                    None, // `rocky load` owns no signal listener
                )
                .await
            }
        }
        Command::Seed {
            seeds,
            pipeline,
            filter,
        } => {
            // One fingerprinted load, threaded in — `run_seed` performs no
            // internal config re-read (#1120), so the executed adapter is the
            // one this load resolved.
            let loaded = rocky_core::config::load_rocky_config_fingerprinted(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;
            rocky_cli::commands::run_seed(
                &loaded,
                &seeds,
                pipeline.as_deref(),
                filter.as_deref(),
                json,
            )
            .await
        }
        Command::Snapshot { pipeline, dry_run } => {
            rocky_cli::commands::run_snapshot(&cli.config, pipeline.as_deref(), dry_run, json).await
        }
        Command::Docs {
            models,
            output_path,
            format,
            contracts,
            var,
            selection,
        } => {
            let run_vars = rocky_core::run_vars::RunVars::parse_pairs(&var)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            rocky_cli::commands::run_docs(
                &cli.config,
                &models,
                &output_path,
                &state_path,
                cli.cache_ttl,
                &run_vars,
                json,
                Some(&{
                    let mut selection = selection.into_selection();
                    selection.run_vars = run_vars.clone();
                    selection
                }),
                format,
                contracts.as_deref(),
            )
        }
        Command::State { action } => match action {
            None | Some(StateAction::Show) => rocky_cli::commands::state_show(&state_path, json),
            Some(StateAction::ReconcileWatermark {
                pipeline,
                tables,
                dry_run,
            }) => {
                rocky_cli::commands::state_reconcile_watermark(
                    &cli.config,
                    &state_path,
                    &pipeline,
                    &tables,
                    dry_run,
                    json,
                )
                .await
            }
            Some(StateAction::ClearSchemaCache { dry_run }) => {
                rocky_cli::commands::state_clear_schema_cache(&state_path, dry_run, json)
            }
            Some(StateAction::Retention {
                action: RetentionAction::Sweep { dry_run },
            }) => {
                rocky_cli::commands::state_retention_sweep(&cli.config, &state_path, dry_run, json)
            }
            // `Spool` is a read and carries no pipeline, so it cannot go
            // through the hold's `(pipeline, paused)` shape — the holds
            // collapse to that tuple among themselves and the read dispatches
            // on its own.
            Some(StateAction::Schedule {
                action: ScheduleAction::Spool,
            }) => rocky_cli::commands::state_schedule_spool(&cli.config, json),
            Some(StateAction::Schedule { action }) => {
                let (pipeline, paused) = match action {
                    ScheduleAction::Pause { pipeline } => (pipeline, true),
                    ScheduleAction::Resume { pipeline } => (pipeline, false),
                    // Dispatched above; listed so a new variant fails this
                    // build rather than falling into the hold path.
                    ScheduleAction::Spool => unreachable!("dispatched above"),
                };
                rocky_cli::commands::state_schedule_hold(
                    &cli.config,
                    &state_path,
                    &pipeline,
                    paused,
                    json,
                )
            }
        },
        Command::Compile {
            models,
            contracts,
            model,
            selection,
            expand_macros,
            target_dialect,
            with_seed,
            strict_sources,
            strict_contracts,
            var,
            deny_warnings,
            dbt_project,
        } => {
            let run_vars = rocky_core::run_vars::RunVars::parse_pairs(&var)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let (model, selection) = split_model_and_selection(model, selection, &run_vars)?;
            if let Some(dbt_project) = dbt_project {
                rocky_cli::commands::run_compile_dbt_attach(
                    &dbt_project,
                    contracts.as_deref(),
                    model.as_deref(),
                    json,
                    expand_macros,
                    target_dialect.map(Into::into),
                    cli.cache_ttl,
                    &run_vars,
                    strict_sources,
                    strict_contracts,
                    &deny_warnings,
                    selection.as_ref(),
                )
            } else {
                let scope = model_scope(models.as_deref());
                rocky_cli::commands::run_compile_with_options(
                    Some(cli.config.as_path()),
                    &state_path,
                    &models_dir_or_default(&cli.config, models.as_deref()),
                    scope,
                    contracts.as_deref(),
                    model.as_deref(),
                    json,
                    expand_macros,
                    target_dialect.map(Into::into),
                    with_seed,
                    cli.cache_ttl,
                    &run_vars,
                    strict_sources,
                    strict_contracts,
                    &deny_warnings,
                    selection.as_ref(),
                )
            }
        }
        Command::PublishIr {
            models,
            contracts,
            out,
            with_seed,
        } => rocky_cli::commands::run_publish_ir(
            &cli.config,
            &models,
            contracts.as_deref(),
            &out,
            with_seed,
        ),
        Command::Imports { action } => match action {
            ImportsAction::Update { check } => {
                rocky_cli::commands::run_imports_update(&cli.config, check)
            }
        },
        Command::Dag {
            models,
            seeds,
            contracts,
            column_lineage,
        } => rocky_cli::commands::run_dag(
            &cli.config,
            &state_path,
            models.as_deref(),
            seeds.as_deref(),
            contracts.as_deref(),
            column_lineage,
            json,
            cli.cache_ttl,
        ),
        Command::EmitSql {
            models,
            model,
            selection,
            out_dir,
            var,
            pipeline,
        } => {
            let run_vars = rocky_core::run_vars::RunVars::parse_pairs(&var)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let (model, selection) = split_model_and_selection(model, selection, &run_vars)?;
            let state_ctx = rocky_cli::selection::StateContext {
                config_path: &cli.config,
                state_path: &state_path,
                cache_ttl_override: cli.cache_ttl,
            };
            rocky_cli::commands::run_emit_sql_with_selection(
                Some(cli.config.as_path()),
                models.as_deref(),
                model.as_deref(),
                out_dir.as_deref(),
                &run_vars,
                selection.as_ref().map(|s| (s, &state_ctx)),
                pipeline.as_deref(),
            )
        }
        Command::Catalog {
            models,
            out,
            format,
            catalog,
        } => {
            let out_dir = out.unwrap_or_else(rocky_cli::commands::catalog_default_out_dir);
            rocky_cli::commands::run_catalog(
                &cli.config,
                &state_path,
                &models,
                &out_dir,
                format.into(),
                catalog.as_deref(),
                json,
                cli.cache_ttl,
            )
            .await
        }
        Command::Lineage {
            target,
            models,
            column,
            format,
            downstream,
            upstream: _,
        } => rocky_cli::commands::run_lineage(
            &cli.config,
            &state_path,
            &models,
            &target,
            column.as_deref(),
            format.as_deref(),
            downstream,
            json,
            cli.cache_ttl,
        ),
        Command::Ai {
            intent,
            format,
            models,
            materialization,
            unique_key,
            target,
            overwrite,
        } => {
            // Collapse empty Vec → None so the downstream renderer can
            // distinguish "user didn't pass --unique-key" from "user passed
            // an explicit list" without an extra Option<Vec<String>> on
            // the clap side.
            let unique_key = if unique_key.is_empty() {
                None
            } else {
                Some(unique_key)
            };
            rocky_cli::commands::run_ai(
                &cli.config,
                &state_path,
                &intent,
                format.as_deref(),
                &models,
                json,
                cli.cache_ttl,
                &materialization,
                unique_key,
                target.as_deref(),
                overwrite,
            )
            .await
        }
        Command::AiSync {
            apply,
            model,
            with_intent,
            models,
        } => {
            rocky_cli::commands::run_ai_sync(
                &cli.config,
                &state_path,
                &models,
                apply,
                model.as_deref(),
                with_intent,
                json,
                cli.cache_ttl,
            )
            .await
        }
        Command::AiExplain {
            model,
            all,
            save,
            models,
        } => {
            rocky_cli::commands::run_ai_explain(
                &cli.config,
                &state_path,
                &models,
                model.as_deref(),
                all,
                save,
                json,
                cli.cache_ttl,
            )
            .await
        }
        Command::AiTest {
            model,
            all,
            save,
            models,
        } => {
            rocky_cli::commands::run_ai_test(
                &cli.config,
                &state_path,
                &models,
                model.as_deref(),
                all,
                save,
                json,
                cli.cache_ttl,
            )
            .await
        }
        Command::AiContract {
            model,
            save,
            with_data,
            models,
        } => {
            rocky_cli::commands::run_ai_contract(
                &cli.config,
                &state_path,
                &models,
                &model,
                save,
                with_data,
                json,
                cli.cache_ttl,
            )
            .await
        }
        Command::Profile {
            model,
            column,
            sample,
            models,
        } => {
            rocky_cli::commands::run_profile(
                &cli.config,
                &state_path,
                &models,
                &model,
                column.as_deref(),
                sample,
                json,
                cli.cache_ttl,
            )
            .await
        }
        Command::Playground { path, template } => {
            rocky_cli::commands::run_playground_with_template(&path, &template)
        }
        Command::ValidateMigration {
            dbt_project,
            rocky_project,
            sample_size,
        } => rocky_cli::commands::run_validate_migration(
            &dbt_project,
            rocky_project.as_deref(),
            sample_size,
            json,
        ),
        Command::ImportDbt {
            dbt_project,
            output_dir,
            manifest,
            no_manifest,
            target_adapter,
            overwrite,
            skip_unit_tests,
            microbatch_as,
        } => rocky_cli::commands::run_import_dbt(
            &dbt_project,
            &output_dir,
            manifest.as_deref(),
            no_manifest,
            target_adapter.as_deref(),
            overwrite,
            skip_unit_tests,
            &microbatch_as,
            json,
        ),
        Command::Package { action } => match action {
            PackageAction::Add { spec, build } => rocky_cli::commands::run_package_add(
                &cli.config,
                &spec,
                &build.into_options(),
                json,
            ),
            PackageAction::Update { name, build } => rocky_cli::commands::run_package_update(
                &cli.config,
                name.as_deref(),
                &build.into_options(),
                json,
            ),
            PackageAction::List => rocky_cli::commands::run_package_list(&cli.config, json),
            PackageAction::Remove { name, force } => {
                rocky_cli::commands::run_package_remove(&cli.config, &name, force, json)
            }
        },
        Command::Shell { pipeline } => {
            rocky_cli::commands::run_shell(&cli.config, pipeline.as_deref()).await
        }
        Command::Serve {
            models,
            contracts,
            host,
            port,
            watch,
            token,
            token_file,
            tls_terminated,
            token_scope,
            read_only,
            allowed_origins,
            ui,
            allowed_hosts,
            open,
            scheduler,
            poll_interval_seconds,
            drain_timeout_seconds,
        } => {
            // Presence only, and it REFUSES on a path that has an entry it
            // cannot read. `cli.config.exists()` followed a symlink, so a
            // dangling `rocky.toml` read as "no config" and serve started
            // config-less: no [mask]/[freshness] on any compile, the default
            // schema-cache posture, and the webhook spool relocated to
            // ./.rocky (#1729). `None` is still the honest no-config answer.
            let config = rocky_cli::commands::resolve_serve_config_path(&cli.config)?;
            // The store `serve` reads. An explicit `--state-path` is the hard
            // override, as everywhere. A resolved namespace — the
            // `--state-namespace` flag, or the config's `[state] namespacing`
            // — routes the server to `<its models>/.rocky-state/<key>.redb`,
            // the same derivation every other command makes against its
            // models directory, so the server answers from the store the
            // commands that set the namespace wrote. Before, the server
            // silently read the default store instead. With neither, the
            // override stays `None` and serve derives its default from its
            // own `--models`, not from the global `models` resolution above.
            //
            // Without `--models`, serve reads the project beside the config
            // and the store the CLI resolved above, so it agrees with
            // `rocky run`, MCP and the LSP (#2589).
            let serve_models_dir = models_dir_or_default(&cli.config, models.as_deref());
            let serve_models = serve_models_dir.as_path();
            let serve_state_path: Option<PathBuf> =
                match (&cli.state_path, &state_namespace, models.is_some()) {
                    (Some(explicit), _, _) => Some(explicit.clone()),
                    (None, _, false) => Some(state_path.clone()),
                    (None, Some(ns), true) => Some(
                        rocky_core::state::resolve_state_path_ns(None, serve_models, Some(ns)).path,
                    ),
                    (None, None, true) => None,
                };
            rocky_cli::commands::run_serve(
                // Everything else the server does with this path — compiling,
                // watching, deriving the default state path — is unchanged by
                // whether it was typed or defaulted, so it still receives one
                // concrete directory. Only the DAG projection needs to know.
                serve_models,
                models.is_some(),
                contracts.as_deref(),
                config,
                host,
                port,
                watch,
                token,
                token_scope,
                read_only,
                allowed_origins,
                ui,
                allowed_hosts,
                open,
                scheduler,
                poll_interval_seconds,
                drain_timeout_seconds,
                serve_state_path.as_deref(),
                token_file,
                tls_terminated,
            )
            .await
        }
        Command::Token {
            action:
                TokenAction::New {
                    token_id,
                    name,
                    class,
                    scope,
                    expires,
                },
        } => {
            if matches!(cli.output, Some(OutputFormat::Json | OutputFormat::Md)) {
                anyhow::bail!(
                    "rocky token new prints text only, so that its secret does not end up in a \
                     document that gets logged. Drop --output"
                );
            }
            rocky_cli::commands::run_token_new(
                &rocky_cli::commands::NewToken {
                    token_id,
                    name,
                    class: class.into(),
                    scope: scope.parse()?,
                    expires,
                },
                &mut std::io::stdout(),
                &mut std::io::stderr(),
            )
        }
        Command::Lsp { stdio: _ } => {
            rocky_cli::commands::run_lsp(cli.state_path.clone(), cli.state_namespace.clone()).await
        }
        #[cfg(feature = "duckdb")]
        Command::Test {
            models,
            contracts,
            model,
            selection,
            declarative,
            pipeline,
            batch_tests,
            var,
            strict_dialect,
        } => {
            let run_vars = rocky_core::run_vars::RunVars::parse_pairs(&var)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let (model, selection) = split_model_and_selection(model, selection, &run_vars)?;
            if declarative && selection.is_some() {
                anyhow::bail!(
                    "--select / --exclude are not yet supported with --declarative; use --model"
                );
            }
            let models_dir = &models_dir_or_default(&cli.config, models.as_deref());
            if declarative {
                rocky_cli::commands::run_declarative_tests(
                    &cli.config,
                    models_dir,
                    model_scope(models.as_deref()),
                    pipeline.as_deref(),
                    model.as_deref(),
                    rocky_cli::commands::TestBatching::from_flag(batch_tests),
                    json,
                )
                .await
            } else {
                let state_ctx = rocky_cli::selection::StateContext {
                    config_path: &cli.config,
                    state_path: &state_path,
                    cache_ttl_override: cli.cache_ttl,
                };
                rocky_cli::commands::run_test_with_selection(
                    Some(cli.config.as_path()),
                    models_dir,
                    contracts.as_deref(),
                    model.as_deref(),
                    json,
                    &run_vars,
                    selection.as_ref().map(|s| (s, &state_ctx)),
                    strict_dialect,
                )
            }
        }
        #[cfg(feature = "duckdb")]
        Command::Ci {
            models,
            contracts,
            var,
            strict_contracts,
        } => {
            let run_vars = rocky_core::run_vars::RunVars::parse_pairs(&var)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            rocky_cli::commands::run_ci(
                &cli.config,
                &models_dir_or_default(&cli.config, models.as_deref()),
                model_scope(models.as_deref()),
                contracts.as_deref(),
                json,
                &run_vars,
                strict_contracts,
            )
        }
        Command::CiDiff {
            base_ref,
            models,
            semantic,
            working_tree,
            seed_from_head,
        } => rocky_cli::commands::run_ci_diff(
            &cli.config,
            &state_path,
            &base_ref,
            &models,
            json,
            semantic,
            cli.cache_ttl,
            rocky_cli::commands::ci_diff_mode(working_tree),
            rocky_cli::commands::seed_read(seed_from_head),
        ),
        Command::LineageDiff {
            base_ref,
            models,
            working_tree,
            seed_from_head,
        } => rocky_cli::commands::run_lineage_diff(
            &cli.config,
            &state_path,
            &base_ref,
            &models,
            json,
            cli.cache_ttl,
            rocky_cli::commands::ci_diff_mode(working_tree),
            rocky_cli::commands::seed_read(seed_from_head),
        ),
        Command::InitAdapter { name } => rocky_cli::commands::run_init_adapter(&name),
        Command::Connector { subcommand } => match subcommand {
            ConnectorSubcommand::Init { name, dir, lang } => {
                rocky_cli::commands::run_connector_init(&name, dir.as_deref(), lang)
            }
            ConnectorSubcommand::Test { name, spec } => {
                let loaded = rocky_core::config::load_rocky_config_fingerprinted(&cli.config)
                    .with_context(|| {
                        format!("failed to load config from {}", cli.config.display())
                    })?;
                rocky_cli::commands::run_connector_test(
                    &cli.config,
                    &loaded,
                    &name,
                    spec.as_deref(),
                    json,
                )
                .await
            }
        },
        Command::TestAdapter {
            adapter,
            command,
            adapter_config,
        } => match (adapter, command) {
            (Some(name), _) => {
                // `run_test_adapter_builtin` now falls back to PATH-based
                // `rocky-<name>` resolution when `name` isn't a known
                // compiled-in adapter, so the config string needs to flow
                // through for process adapters too.
                rocky_cli::commands::run_test_adapter_builtin(
                    &name,
                    adapter_config.as_deref(),
                    json,
                )
                .await
            }
            (_, Some(cmd)) => {
                rocky_cli::commands::run_test_adapter(&cmd, adapter_config.as_deref(), json).await
            }
            (None, None) => {
                anyhow::bail!("either --adapter or --command is required for test-adapter")
            }
        },
        Command::Adapter { subcommand } => match subcommand {
            AdapterAction::List => rocky_cli::commands::run_adapter_list(json).await,
            AdapterAction::Info { name } => {
                rocky_cli::commands::run_adapter_info(&name, json).await
            }
        },
        Command::History {
            model,
            recipe,
            run,
            since,
            audit,
            rolling_stats,
            window,
        } => rocky_cli::commands::run_history(
            &state_path,
            model.as_deref(),
            since.as_deref(),
            audit,
            rolling_stats,
            window,
            recipe.as_deref(),
            run.as_deref(),
            json,
        ),
        Command::Metrics {
            model,
            trend,
            column,
            alerts,
        } => rocky_cli::commands::run_metrics(
            &state_path,
            &model,
            trend,
            column.as_deref(),
            alerts,
            json,
        ),
        Command::Optimize { models, model } => {
            let models_path = std::path::Path::new(&models);
            let models_dir = if models_path.is_dir() {
                Some(models_path)
            } else {
                None
            };
            rocky_cli::commands::run_optimize(
                &state_path,
                &cli.config,
                models_dir,
                model.as_deref(),
                json,
            )
        }
        Command::Estimate {
            models,
            model,
            pipeline,
            verbose,
        } => {
            rocky_cli::commands::run_estimate(
                &cli.config,
                std::path::Path::new(&models),
                pipeline.as_deref(),
                model.as_deref(),
                json,
                verbose,
            )
            .await
        }
        Command::Compact {
            action,
            model,
            target_size,
            dry_run,
            catalog,
            measure_dedup,
            exclude_columns,
            calibrate_bytes,
            all_tables,
        } => {
            if let Some(CompactAction::Apply { plan_id }) = action {
                // Direct-alias route (`rocky compact apply --plan`): resolve the
                // apply-time principal via the SAME resolver the generic `apply`
                // arm uses, so the sink gates under `PolicyCapability::Apply`
                // regardless of which route reached it.
                let runtime_principal = resolve_cli_principal(cli.principal)?;
                let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
                rocky_cli::commands::run_compact_apply(
                    &cli.config,
                    &plan_id,
                    &state_path,
                    runtime_principal,
                    &actor,
                    json,
                )
                .await
            } else if measure_dedup {
                let cols = exclude_columns.as_deref().map(|s| {
                    s.split(',')
                        .map(str::trim)
                        .map(String::from)
                        .collect::<Vec<_>>()
                });
                rocky_cli::commands::run_measure_dedup(
                    &cli.config,
                    cols,
                    calibrate_bytes,
                    all_tables,
                    json,
                )
                .await
            } else if let Some(catalog) = catalog {
                rocky_cli::commands::run_compact_catalog(
                    &cli.config,
                    &catalog,
                    target_size.as_deref(),
                    dry_run,
                    json,
                )
                .await
            } else {
                let model = model.ok_or_else(|| {
                    anyhow::anyhow!(
                        "one of <model>, --catalog, or --measure-dedup is required, \
                         or use `rocky compact apply <plan-id>`"
                    )
                })?;
                rocky_cli::commands::run_compact(
                    &cli.config,
                    &model,
                    target_size.as_deref(),
                    dry_run,
                    json,
                )
            }
        }
        Command::ProfileStorage { model } => rocky_cli::commands::run_profile_storage(&model, json),
        Command::Hooks { action } => match action {
            HooksAction::List => rocky_cli::commands::run_hooks_list(&cli.config, json),
            HooksAction::Test { event } => {
                rocky_cli::commands::run_hooks_test(&cli.config, &event, json).await
            }
        },
        Command::Branch { action } => match action {
            BranchAction::Create { name, description } => rocky_cli::commands::run_branch_create(
                &state_path,
                &name,
                description.as_deref(),
                json,
            ),
            BranchAction::Delete { name } => {
                rocky_cli::commands::run_branch_delete(&state_path, &name, json)
            }
            BranchAction::List => rocky_cli::commands::run_branch_list(&state_path, json),
            BranchAction::Show { name } => {
                rocky_cli::commands::run_branch_show(&state_path, &name, json)
            }
            BranchAction::Compare {
                name,
                filter,
                pipeline,
            } => {
                rocky_cli::commands::run_branch_compare(
                    &state_path,
                    &cli.config,
                    &name,
                    filter.as_deref(),
                    pipeline.as_deref(),
                    json,
                )
                .await
            }
            BranchAction::Approve { name, message, out } => {
                rocky_cli::commands::run_branch_approve(
                    &state_path,
                    &cli.config,
                    &name,
                    message.as_deref(),
                    out.as_deref(),
                    json,
                )
            }
            BranchAction::Promote {
                name,
                plan,
                filter,
                pipeline,
                skip_approval,
                allow_breaking,
                allow_failing_tests,
                base_ref,
                models,
            } => {
                if let Some(plan_id) = plan {
                    // --plan flag: apply a pre-built promote plan. The approval
                    // and breaking-change gates already ran when the plan was
                    // built, so they are not re-run here — but the agent-policy
                    // gate IS enforced (same as `rocky apply <promote-plan>`),
                    // keyed on the promote-time runtime principal, NOT the
                    // plan's stored stamp.
                    let runtime_principal = resolve_cli_principal(cli.principal)?;
                    let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
                    let cwd = std::env::current_dir()
                        .context("failed to get current working directory")?;
                    rocky_cli::commands::run_branch_promote_from_plan(
                        &cwd,
                        &cli.config,
                        &plan_id,
                        name.as_deref(),
                        pipeline.as_deref(),
                        &state_path,
                        runtime_principal,
                        &actor,
                        json,
                    )
                    .await
                } else {
                    // Bare-verb: internally chains plan + apply (the flow its
                    // deprecation notice documents). The approval + breaking
                    // gates run at plan-build; the agent-policy gate runs at
                    // apply, keyed on the runtime principal — so bare promote
                    // gates identically to `rocky apply <promote-plan>` and
                    // `rocky branch promote --plan`.
                    rocky_cli::deprecation::warn(
                        rocky_cli::deprecation::BRANCH_PROMOTE_DEPRECATION,
                    );
                    let branch_name = name.ok_or_else(|| {
                        anyhow::anyhow!(
                            "branch name is required when not using --plan. \
                             Usage: `rocky branch promote <name>` or \
                             `rocky branch promote --plan <plan-id>`"
                        )
                    })?;
                    let runtime_principal = resolve_cli_principal(cli.principal)?;
                    let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
                    let cwd = std::env::current_dir()
                        .context("failed to get current working directory")?;
                    rocky_cli::commands::run_branch_promote(
                        &cwd,
                        &state_path,
                        &cli.config,
                        &models,
                        &base_ref,
                        &branch_name,
                        filter.as_deref(),
                        pipeline.as_deref(),
                        skip_approval,
                        allow_breaking,
                        allow_failing_tests,
                        runtime_principal,
                        &actor,
                        json,
                    )
                    .await
                }
            }
        },
        Command::Replay {
            target,
            at,
            model,
            check,
            execute,
            verify,
            warehouse,
            keep,
        } => {
            let run_ref = at.or(target).ok_or_else(|| {
                anyhow::anyhow!(
                    "provide a run id (positional or --at <RUN_ID>), or the literal 'latest'"
                )
            })?;
            if verify && !execute {
                anyhow::bail!("`--verify` requires `--execute`");
            }
            if warehouse && !execute {
                anyhow::bail!("`--warehouse` requires `--execute`");
            }
            if keep && !warehouse {
                anyhow::bail!("`--keep` requires `--warehouse`");
            }
            if execute && warehouse {
                rocky_cli::commands::run_replay_execute_warehouse(
                    &cli.config,
                    &state_path,
                    &run_ref,
                    model.as_deref(),
                    verify,
                    keep,
                    json,
                )
                .await
            } else if execute {
                rocky_cli::commands::run_replay_execute(
                    &cli.config,
                    &state_path,
                    &run_ref,
                    model.as_deref(),
                    verify,
                    json,
                )
                .await
            } else if check {
                rocky_cli::commands::run_replay_check(&state_path, &run_ref, model.as_deref(), json)
            } else {
                rocky_cli::commands::run_replay(&state_path, &run_ref, model.as_deref(), json)
            }
        }
        Command::Trace { target, model } => {
            rocky_cli::commands::run_trace(&state_path, &target, model.as_deref(), json)
        }
        Command::Cost {
            target,
            model,
            by,
            month,
        } => rocky_cli::commands::run_cost(
            &state_path,
            &cli.config,
            target.as_deref(),
            model.as_deref(),
            by.as_deref(),
            month.as_deref(),
            json,
        ),
        Command::Gc {
            derivable,
            dry_run,
            min_age_days,
        } => {
            if !derivable {
                anyhow::bail!(
                    "`rocky gc` currently supports only the derivability inventory — pass `--derivable`"
                );
            }
            if dry_run {
                rocky_cli::commands::run_gc_derivable(&state_path, &cli.config, min_age_days, json)
            } else {
                // Plan mode: write a review-gated GC plan. The invoker principal
                // is stamped on the plan as an advisory record; apply does not
                // enforce against it. The gc apply gate evaluates the runtime
                // applier (agent-scoped `deny agent gc` fires when an agent
                // applies), so an agent-run *apply* — not the stored stamp — is
                // what a deny rule catches. The review gate is unconditional
                // either way. Never deletes.
                let principal = resolve_cli_principal(cli.principal)?;
                let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
                rocky_cli::commands::run_gc_plan(
                    &state_path,
                    &cli.config,
                    min_age_days,
                    principal,
                    &actor,
                    json,
                )
            }
        }
        Command::Restore { target } => {
            // Plan mode: resolve the tombstone and write a review-gated restore
            // plan. The invoker principal is stamped on the plan as an advisory
            // record; apply does not enforce against it. The apply gate
            // evaluates the runtime applier (agent-scoped `deny agent restore`
            // fires when an agent applies), so an agent-run *apply* — not the
            // stored stamp — is what a deny rule catches. The review gate is
            // unconditional either way. Writes no bytes.
            let principal = resolve_cli_principal(cli.principal)?;
            let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
            rocky_cli::commands::run_restore_plan(&state_path, &target, principal, &actor, json)
        }
        Command::Preview { action } => match action {
            PreviewAction::Create { base, name, models } => {
                rocky_cli::commands::run_preview_create(
                    &cli.config,
                    &state_path,
                    &models,
                    &base,
                    name.as_deref(),
                    json,
                )
                .await
            }
            PreviewAction::Diff {
                name,
                base,
                algorithm,
                models,
            } => {
                let algorithm = match algorithm {
                    PreviewDiffAlgorithm::Sampled => {
                        rocky_cli::commands::PreviewDiffAlgorithmSelector::Sampled
                    }
                    PreviewDiffAlgorithm::Bisection => {
                        rocky_cli::commands::PreviewDiffAlgorithmSelector::Bisection
                    }
                };
                rocky_cli::commands::run_preview_diff(
                    &cli.config,
                    &state_path,
                    &models,
                    &name,
                    &base,
                    algorithm,
                    json,
                )
                .await
            }
            PreviewAction::Cost { name, models } => {
                rocky_cli::commands::run_preview_cost(
                    &cli.config,
                    &state_path,
                    &models,
                    &name,
                    json,
                )
                .await
            }
            PreviewAction::Rows {
                model,
                cte,
                limit,
                allow_warehouse,
                pipeline,
                models,
                sql_file,
            } => {
                rocky_cli::commands::run_preview_rows(
                    &cli.config,
                    &state_path,
                    &model,
                    cte.as_deref(),
                    limit,
                    allow_warehouse,
                    pipeline.as_deref(),
                    &models,
                    sql_file.as_deref(),
                    json,
                )
                .await
            }
        },
        Command::RetentionStatus {
            models,
            model,
            drift,
        } => {
            let models_dir = models.unwrap_or_else(|| PathBuf::from("models"));
            rocky_cli::commands::run_retention_status(
                &cli.config,
                &models_dir,
                model.as_deref(),
                drift,
                json,
            )
            .await
        }
        Command::Freshness { pipeline } => {
            rocky_cli::commands::run_freshness(&cli.config, &state_path, pipeline.as_deref(), json)
                .await
        }
        Command::List {
            action,
            models: list_models_dir,
            selection: list_selection,
        } => {
            if action.is_some() && list_selection.select.len() + list_selection.exclude.len() > 0 {
                anyhow::bail!(
                    "put --select / --exclude after the subcommand: `rocky list models --select ...`"
                );
            }
            let state_ctx = rocky_cli::selection::StateContext {
                config_path: &cli.config,
                state_path: &state_path,
                cache_ttl_override: cli.cache_ttl,
            };
            match action {
                None => rocky_cli::commands::list_models_selected(
                    &list_models_dir,
                    json,
                    &list_selection.into_selection(),
                    &state_ctx,
                ),
                Some(ListAction::Pipelines) => {
                    rocky_cli::commands::list_pipelines(&cli.config, json)
                }
                Some(ListAction::Adapters) => rocky_cli::commands::list_adapters(&cli.config, json),
                Some(ListAction::Models { models, selection }) => {
                    rocky_cli::commands::list_models_selected(
                        &models,
                        json,
                        &selection.into_selection(),
                        &state_ctx,
                    )
                }
                Some(ListAction::Sources) => rocky_cli::commands::list_sources(&cli.config, json),
                Some(ListAction::Deps { model, models }) => {
                    rocky_cli::commands::list_deps(&model, &models, json)
                }
                Some(ListAction::Consumers { model, models }) => {
                    rocky_cli::commands::list_consumers(&model, &models, json)
                }
            }
        }
        Command::Doctor {
            check,
            check_set,
            verbose,
        } => {
            rocky_cli::commands::doctor(
                &cli.config,
                &state_path,
                json,
                check.as_deref(),
                check_set,
                verbose,
            )
            .await
        }
        Command::Compliance {
            env,
            exceptions_only,
            fail_on,
            models,
        } => rocky_cli::commands::run_compliance(
            &cli.config,
            &models,
            env.as_deref(),
            exceptions_only,
            matches!(fail_on, Some(ComplianceFailOn::Exception)),
            json,
        ),
        #[cfg(feature = "duckdb")]
        Command::Bench {
            group,
            models,
            format,
            save,
            compare,
        } => rocky_cli::commands::run_bench(
            &group,
            models,
            &format,
            save.as_deref(),
            compare.as_deref(),
        ),
        Command::Archive {
            action,
            older_than,
            model,
            catalog,
            dry_run,
        } => {
            if let Some(ArchiveAction::Apply { plan_id }) = action {
                // Direct-alias route (`rocky archive apply --plan`): resolve the
                // apply-time principal via the SAME resolver the generic `apply`
                // arm uses, so the destructive DELETE + VACUUM gates under
                // `PolicyCapability::Apply` regardless of which route reached it.
                let runtime_principal = resolve_cli_principal(cli.principal)?;
                let actor = resolve_cli_principal_id(cli.principal_id.as_deref(), None)?;
                rocky_cli::commands::run_archive_apply(
                    &cli.config,
                    &plan_id,
                    &state_path,
                    runtime_principal,
                    &actor,
                    json,
                )
                .await
            } else {
                let older_than = older_than.ok_or_else(|| {
                    anyhow::anyhow!(
                        "--older-than is required when not using `rocky archive apply <plan-id>`"
                    )
                })?;
                match catalog {
                    Some(catalog) => {
                        rocky_cli::commands::run_archive_catalog(
                            &cli.config,
                            &catalog,
                            &older_than,
                            dry_run,
                            json,
                        )
                        .await
                    }
                    None => rocky_cli::commands::run_archive(
                        &cli.config,
                        model.as_deref(),
                        &older_than,
                        dry_run,
                        json,
                    ),
                }
            }
        }
        Command::Watch { models, contracts } => {
            // Without `--models`, watch the project beside the config and read
            // the store the CLI resolved, so it agrees with `rocky run`, MCP
            // and the LSP (#2589). `--models` keeps its own derivation.
            let watch_models = models_dir_or_default(&cli.config, models.as_deref());
            rocky_cli::commands::run_watch(
                &watch_models,
                contracts.as_deref(),
                state_namespace.as_deref(),
                models.is_none().then_some(state_path.as_path()),
                json,
            )
            .await
        }
        Command::Lint { paths, fix } => {
            rocky_cli::commands::run_lint(&cli.config, &paths, fix, json)
        }
        Command::Fmt { paths, check } => rocky_cli::commands::run_fmt(&paths, check),
        Command::ExportSchemas { output_dir } => rocky_cli::commands::export_schemas(&output_dir),
        Command::ExportOpenapi { output_path } => rocky_cli::commands::export_openapi(&output_path),
        Command::Completions { shell } => {
            rocky_cli::commands::run_completions::<Cli>(shell, &mut std::io::stdout());
            Ok(())
        }
        Command::Mcp { config, profile } => {
            let profile: rocky_mcp::McpProfile = profile.into();
            // `--principal-id` / `ROCKY_PRINCIPAL_ID` on the server process
            // win; otherwise the server acts as `mcp-<profile>`.
            let actor =
                resolve_cli_principal_id(cli.principal_id.as_deref(), Some(profile.name()))?;
            // An explicit `--state-path` reaches the server, so its decision
            // rows land in the store the caller chose (#2278).
            rocky_mcp::serve_stdio(
                config,
                profile,
                actor,
                cli.state_path.clone(),
                cli.state_namespace.clone(),
            )
            .await
        }
    };

    // SIGINT: map `commands::Interrupted` to the conventional shell exit
    // code (128 + SIGINT). Only `rocky run` currently emits this; other
    // commands fall through to the default exit-1-on-error below.
    if let Err(ref err) = result
        && err
            .downcast_ref::<rocky_cli::commands::Interrupted>()
            .is_some()
    {
        std::process::exit(130);
    }

    // Partial-success: map `commands::PartialFailure` to exit code 2.
    // The valid `RunOutput` JSON has already been written to stdout in
    // `run.rs` before the sentinel was returned, so dagster's
    // `allow_partial=True` path can parse it and surface per-table
    // results rather than treating the whole run as a hard failure.
    // Total failure (no tables copied) keeps exit code 1 — that branch
    // doesn't produce the partial-success sentinel.
    if let Err(ref err) = result
        && err
            .downcast_ref::<rocky_cli::commands::PartialFailure>()
            .is_some()
    {
        std::process::exit(2);
    }

    // Same exit-2 partial-success contract for a replication run that copied
    // its data and then failed its declared check gate (#1598). A separate
    // sentinel type because the operator advice differs — a failed copy is
    // resumable, a failed check is not — but the code is the same: real work
    // landed, and a real problem was reported. The `RunOutput` JSON (carrying
    // `status: "PartialFailure"` and `check_gate_failed: true`) is already on
    // stdout, so dagster's `allow_partial=True` path parses it as usual.
    if let Err(ref err) = result
        && err
            .downcast_ref::<rocky_cli::commands::CheckGateFailure>()
            .is_some()
    {
        std::process::exit(2);
    }

    if let Err(ref err) = result
        && err
            .downcast_ref::<rocky_cli::commands::ShadowComparisonFailure>()
            .is_some()
    {
        std::process::exit(2);
    }

    // In text mode, try to upgrade config errors to rich miette diagnostics
    // with source spans and suggestions. JSON mode returns structured errors
    // unchanged for orchestrators (e.g., Dagster).
    if let Err(ref err) = result
        && !json
        && let Some(diagnostic) =
            rocky_cli::error_reporter::try_upgrade_config_error(err, &config_path)
    {
        eprintln!("{:?}", miette::Report::new(diagnostic));
        std::process::exit(1);
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, Parser};
    use std::sync::Mutex;

    /// Every policy capability is a `--capability` value (#2651). The match
    /// is exhaustive over the core enum, so a new capability does not compile
    /// until it has a CLI value, and the round trip proves each value maps
    /// back to the capability it names.
    #[test]
    fn every_policy_capability_is_a_cli_value() {
        use clap::ValueEnum;
        use rocky_core::config::PolicyCapability as C;
        fn arg_for(c: C) -> PolicyCapabilityArg {
            match c {
                C::Read => PolicyCapabilityArg::Read,
                C::Propose => PolicyCapabilityArg::Propose,
                C::Apply => PolicyCapabilityArg::Apply,
                C::Promote => PolicyCapabilityArg::Promote,
                C::Backfill => PolicyCapabilityArg::Backfill,
                C::Gc => PolicyCapabilityArg::Gc,
                C::Restore => PolicyCapabilityArg::Restore,
                C::Retry => PolicyCapabilityArg::Retry,
                C::Run => PolicyCapabilityArg::Run,
                C::Quarantine => PolicyCapabilityArg::Quarantine,
                C::SchemaChangeAdditive => PolicyCapabilityArg::SchemaChangeAdditive,
                C::SchemaChangeBreaking => PolicyCapabilityArg::SchemaChangeBreaking,
                C::ValueChange => PolicyCapabilityArg::ValueChange,
            }
        }
        for arg in PolicyCapabilityArg::value_variants() {
            let core = C::from(*arg);
            let wire = serde_json::to_value(core).unwrap();
            let name = arg.to_possible_value().unwrap();
            assert_eq!(wire, name.get_name(), "the CLI value is the wire name");
            assert_eq!(C::from(arg_for(core)), core);
        }
        assert!(
            PolicyCapabilityArg::from_str("run", false).is_ok(),
            "`run` is accepted"
        );
    }

    // -----------------------------------------------------------------------
    // resolve_output — `--output` default resolution
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // `rocky mcp --profile` — the #1517 approve opt-in
    // -----------------------------------------------------------------------

    /// The refusal message in `rocky-mcp` tells the operator to run `rocky mcp
    /// --profile approver`. This proves clap actually PARSES that exact
    /// spelling: `ValueEnum` derives the value name from the variant, so a
    /// rename would leave the message pointing at a flag that errors out —
    /// precisely the 3am failure the opt-in exists to prevent.
    #[test]
    fn mcp_profile_arg_accepts_approver() {
        // `try_parse_with_big_stack`, not a bare `try_parse_from`: clap's
        // generated parse code for this `Cli` overflows the 2 MB test-thread
        // stack in a debug build. See that helper's comment — production
        // `main()` parses on the OS-default 8 MB stack and is unaffected.
        let cli = try_parse_with_big_stack(&["rocky", "mcp", "--profile", "approver"]);
        let Command::Mcp { profile, .. } = cli.command else {
            panic!("expected the mcp command");
        };
        assert_eq!(profile, McpProfileArg::Approver);
        assert_eq!(
            rocky_mcp::McpProfile::from(profile),
            rocky_mcp::McpProfile::Approver,
            "the CLI mirror maps to the profile that serves approving"
        );
    }

    /// `rocky mcp` with NO flag is the shape the issue was about: it must land
    /// on the profile that refuses to approve.
    #[test]
    fn mcp_with_no_profile_flag_cannot_approve() {
        let cli = try_parse_with_big_stack(&["rocky", "mcp"]);
        let Command::Mcp { profile, .. } = cli.command else {
            panic!("expected the mcp command");
        };
        assert_eq!(profile, McpProfileArg::Default);
        assert_eq!(
            rocky_mcp::McpProfile::from(profile),
            rocky_mcp::McpProfile::Default,
        );
    }

    /// The worker profile is untouched by #1517 — same spelling, same mapping.
    #[test]
    fn mcp_profile_arg_worker_is_unchanged() {
        let cli = try_parse_with_big_stack(&["rocky", "mcp", "--profile", "worker"]);
        let Command::Mcp { profile, .. } = cli.command else {
            panic!("expected the mcp command");
        };
        assert_eq!(
            rocky_mcp::McpProfile::from(profile),
            rocky_mcp::McpProfile::Worker,
        );
    }

    // -----------------------------------------------------------------------
    // #2027 — `--help` strings must describe the behaviour the code has
    // -----------------------------------------------------------------------

    /// `rocky init --help` must list every template `commands/init.rs`
    /// actually accepts, not just three of the five.
    #[test]
    fn init_help_lists_all_five_templates() {
        let mut init_cmd = command_with_big_stack()
            .find_subcommand("init")
            .expect("init subcommand exists")
            .clone();
        let help = init_cmd.render_long_help().to_string();
        assert!(
            help.contains("trino"),
            "init --help must list trino: {help}"
        );
        assert!(
            help.contains("bigquery"),
            "init --help must list bigquery: {help}"
        );
    }

    /// `rocky validate-migration --help` must say `--sample-size` is
    /// ignored, not promise warehouse-based sampling that
    /// `run_validate_migration` never performs (`_sample_size` is unused).
    #[test]
    fn validate_migration_help_says_sample_size_is_ignored() {
        let mut sub = command_with_big_stack()
            .find_subcommand("validate-migration")
            .expect("validate-migration subcommand exists")
            .clone();
        let help = sub.render_long_help().to_string();
        assert!(
            help.contains("ignored"),
            "validate-migration --help must say sample-size is ignored: {help}"
        );
    }

    /// #2032: `preview diff --sample-size` was accepted and silently
    /// ignored (bound as `_sample_size`, never read). Unlike
    /// `validate-migration --sample-size` (#2027, kept and documented as
    /// ignored), no code path exists that the flag was ever meant to
    /// drive, so it was REMOVED from clap rather than merely documented —
    /// a caller passing it now gets a clear parse error instead of a
    /// silently-discarded value. `--help` must not offer a flag that no
    /// longer exists.
    #[test]
    fn preview_diff_help_does_not_offer_sample_size() {
        let mut preview = command_with_big_stack()
            .find_subcommand("preview")
            .expect("preview subcommand exists")
            .clone();
        let diff = preview
            .find_subcommand_mut("diff")
            .expect("preview diff subcommand exists");
        let help = diff.render_long_help().to_string();
        assert!(
            !help.contains("sample-size"),
            "preview diff --help must not offer the removed --sample-size flag: {help}"
        );
    }

    /// The removal is a hard parse error, not a quiet drop: a caller
    /// (script, CI workflow) still passing `--sample-size` gets told so
    /// immediately, rather than having the value silently discarded the
    /// way it was before this fix (#2032).
    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "expects a PARSE FAILURE, which the Cli-returning helper cannot express; the \
                  call already runs on an 8 MB spawned thread"
    )]
    fn preview_diff_rejects_removed_sample_size_flag() {
        let result = std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(s, || {
                    Cli::try_parse_from([
                        "rocky",
                        "preview",
                        "diff",
                        "--name",
                        "pr_preview_fix_price",
                        "--sample-size",
                        "500",
                    ])
                    .map(|_| ())
                    .map_err(|e| e.kind())
                })
                .expect("spawn parser thread")
                .join()
                .expect("parser thread panicked")
        });
        assert!(
            result.is_err(),
            "--sample-size must no longer parse for `preview diff`"
        );
    }

    /// `rocky run --help` must not claim `s3`/`gcs` idempotency backends
    /// error at flag-parse time — `IdempotencyBackend::from_state_config`
    /// maps both to `ObjectStore` and attempts a conditional PUT instead.
    #[test]
    fn run_help_does_not_claim_object_store_backends_error_at_parse_time() {
        let mut sub = command_with_big_stack()
            .find_subcommand("run")
            .expect("run subcommand exists")
            .clone();
        let help = sub.render_long_help().to_string();
        assert!(
            !help.contains("error at flag-parse time"),
            "run --help must not claim s3/gcs error at parse time: {help}"
        );
    }

    #[test]
    fn resolve_output_explicit_json_wins_over_tty() {
        assert_eq!(
            resolve_output(Some(OutputFormat::Json), true),
            OutputFormat::Json
        );
    }

    #[test]
    fn resolve_output_explicit_table_wins_over_pipe() {
        assert_eq!(
            resolve_output(Some(OutputFormat::Table), false),
            OutputFormat::Table
        );
    }

    #[test]
    fn resolve_output_default_tty_is_table() {
        assert_eq!(resolve_output(None, true), OutputFormat::Table);
    }

    /// Load-bearing: a piped (non-TTY) stdout must default to JSON so
    /// Dagster / LSP / CI keep parsing structured output.
    #[test]
    fn resolve_output_default_pipe_is_json() {
        assert_eq!(resolve_output(None, false), OutputFormat::Json);
    }

    /// An explicit `--output md` (used by `rocky brief`) passes through
    /// unchanged and is not the JSON format.
    #[test]
    fn resolve_output_explicit_md_passes_through() {
        assert_eq!(
            resolve_output(Some(OutputFormat::Md), true),
            OutputFormat::Md
        );
        assert!(!matches!(
            resolve_output(Some(OutputFormat::Md), false),
            OutputFormat::Json
        ));
    }

    /// Serialises every env-mutating test in this module so concurrent
    /// `cargo test` threads don't race on the shared process env.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    /// SAFETY: callers MUST hold `ENV_LOCK` for the duration of any
    /// `set_env` / `remove_env` call and any subsequent read that
    /// depends on the value. Edition 2024 marked `std::env::set_var` /
    /// `remove_var` unsafe because they race with reads in other
    /// threads; the lock closes that hole for our tests.
    fn set_env(key: &str, value: &str) {
        unsafe {
            std::env::set_var(key, value);
        }
    }

    fn remove_env(key: &str) {
        unsafe {
            std::env::remove_var(key);
        }
    }

    /// The grouped root help, rendered on a big stack (see
    /// [`command_with_big_stack`]).
    fn grouped_root_help_with_big_stack() -> (Vec<String>, String) {
        std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(s, || {
                    let cmd = Cli::command();
                    let visible = cmd
                        .get_subcommands()
                        .filter(|c| !c.is_hide_set())
                        .map(|c| c.get_name().to_string())
                        .collect();
                    let help = with_grouped_help(cmd).render_help().to_string();
                    (visible, help)
                })
                .expect("spawn help thread")
                .join()
                .expect("help thread panicked")
        })
    }

    /// RV5-P3: every verb in `HELP_GROUPS` exists, and none is listed twice.
    /// A renamed or removed verb fails here instead of silently vanishing
    /// from its group.
    #[test]
    fn help_groups_name_only_real_verbs_once() {
        let (visible, _) = grouped_root_help_with_big_stack();
        let mut seen = std::collections::HashSet::new();
        for (title, names) in HELP_GROUPS {
            for name in *names {
                assert!(
                    visible.iter().any(|v| v == name),
                    "`{name}` in help group `{title}` is not a visible rocky verb"
                );
                assert!(seen.insert(*name), "`{name}` is listed in two help groups");
            }
        }
    }

    /// RV5-P3: the root help lists every visible verb exactly once, leads
    /// with the core verbs, and still lists the options.
    #[test]
    fn root_help_groups_every_verb_with_core_first() {
        let (visible, help) = grouped_root_help_with_big_stack();
        let listed: Vec<&str> = help
            .lines()
            .filter_map(|l| l.strip_prefix("  "))
            .filter(|l| !l.starts_with(' ') && !l.starts_with('-'))
            .filter_map(|l| l.split_whitespace().next())
            .collect();
        for verb in &visible {
            let n = listed.iter().filter(|l| **l == verb.as_str()).count();
            assert_eq!(
                n, 1,
                "`{verb}` must appear exactly once in rocky --help:\n{help}"
            );
        }
        let core = help.find("Core commands:").expect("core heading");
        for heading in ["Getting started:", "Other tools:", "Options:"] {
            assert!(
                help.find(heading).expect(heading) > core,
                "`{heading}` must come after the core verbs"
            );
        }
        assert_eq!(
            &listed[..7],
            &[
                "compile", "run", "test", "plan", "review", "apply", "policy"
            ],
            "the core verbs lead the help"
        );
        assert!(help.contains("--config"), "the root options stay listed");
        assert!(!help.contains("\nCommands:"), "the flat list is replaced");
    }

    /// Spawn the clap parser on a scoped thread with an 8 MB stack.
    ///
    /// `Cli`/`Command` is intentionally large — `Command` carries every
    /// subcommand's argument set inline (see
    /// `#[allow(clippy::large_enum_variant)]` on `enum Command`). The
    /// flag-surface parity work (#535) widened `Command::Plan` materially,
    /// and clap's generated `FromArgMatches` code now allocates a parsed
    /// `Cli` that exceeds Rust's default 2 MB test-thread stack on Linux
    /// (macOS gets larger defaults; CI is where the overflow shows up).
    /// A scoped thread keeps the workaround local to test code; production
    /// `main()` uses the OS-default 8 MB thread stack and is unaffected.
    #[allow(
        clippy::disallowed_methods,
        reason = "this IS the sanctioned wrapper the disallowed-methods entry points callers at"
    )]
    fn try_parse_with_big_stack(args: &[&str]) -> Cli {
        std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(s, || {
                    Cli::try_parse_from(args).expect("parse should succeed")
                })
                .expect("spawn parser thread")
                .join()
                .expect("parser thread panicked")
        })
    }

    #[test]
    fn connector_init_parses_its_name_dir_and_language() {
        let cli =
            try_parse_with_big_stack(&["rocky", "connector", "init", "orders", "--dir", "c/o"]);
        let Command::Connector {
            subcommand: ConnectorSubcommand::Init { name, dir, lang },
        } = cli.command
        else {
            panic!("`rocky connector init` parsed as another command");
        };
        assert_eq!(name, "orders");
        assert_eq!(dir, Some(PathBuf::from("c/o")));
        assert_eq!(lang, rocky_cli::commands::ConnectorLang::Python);
    }

    /// Same overflow, same fix, for building the `clap::Command` graph
    /// itself rather than parsing through it (`Cli::command()` walks the
    /// same subcommand tree `try_parse_with_big_stack` above documents —
    /// confirmed by a `SIGABRT: stack overflow` on the default test-thread
    /// stack when a `--help`-snapshot test called `Cli::command()` directly).
    fn command_with_big_stack() -> clap::Command {
        std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(s, Cli::command)
                .expect("spawn command-builder thread")
                .join()
                .expect("command-builder thread panicked")
        })
    }

    /// `--principal-id` is global (before or after the subcommand), and
    /// `rocky audit --actor/--since` parse and refuse `--for`/`--scorecard`.
    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "a conflict check needs the parse error, which the wrapper turns into a panic"
    )]
    fn principal_id_flag_and_audit_actor_since_parse() {
        let cli = try_parse_with_big_stack(&[
            "rocky",
            "--principal-id",
            "alice",
            "audit",
            "--actor",
            "bob",
            "--since",
            "7d",
        ]);
        assert_eq!(cli.principal_id.as_deref(), Some("alice"));
        let Command::Audit { actor, since, .. } = cli.command else {
            panic!("expected the audit command");
        };
        assert_eq!(actor.as_deref(), Some("bob"));
        assert_eq!(since.as_deref(), Some("7d"));

        let cli =
            try_parse_with_big_stack(&["rocky", "policy", "freeze", "--principal-id", "ops-1"]);
        assert_eq!(cli.principal_id.as_deref(), Some("ops-1"));

        for conflicting in [
            vec!["rocky", "audit", "--actor", "a", "--for", "fct"],
            vec!["rocky", "audit", "--since", "7d", "--scorecard"],
        ] {
            let parsed = std::thread::scope(|s| {
                let owned: Vec<String> = conflicting.iter().map(ToString::to_string).collect();
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn_scoped(s, move || Cli::try_parse_from(&owned).is_ok())
                    .expect("spawn parser thread")
                    .join()
                    .expect("parser thread panicked")
            });
            assert!(!parsed, "{conflicting:?} must be a clap conflict");
        }
    }

    /// The CLI resolver: a flag wins and is validated; `rocky mcp` falls back
    /// to `mcp-<profile>`; nothing set is `unnamed`. (The env leg is pinned by
    /// `PrincipalRef::resolve`'s own tests in rocky-core; this test does not
    /// touch the process environment, so it only runs its env-independent
    /// cases when `ROCKY_PRINCIPAL_ID` is unset.)
    #[test]
    fn resolve_cli_principal_id_precedence_without_env() {
        use rocky_core::config::PrincipalIdSource;
        let r = resolve_cli_principal_id(Some("alice"), Some("worker")).unwrap();
        assert_eq!(
            (r.id.as_str(), r.source),
            ("alice", PrincipalIdSource::Flag)
        );
        assert!(resolve_cli_principal_id(Some("Alice"), None).is_err());
        assert!(resolve_cli_principal_id(Some("unnamed"), None).is_err());
        if std::env::var_os("ROCKY_PRINCIPAL_ID").is_none() {
            let r = resolve_cli_principal_id(None, Some("worker")).unwrap();
            assert_eq!(
                (r.id.as_str(), r.source),
                ("mcp-worker", PrincipalIdSource::McpProfile)
            );
            let r = resolve_cli_principal_id(None, None).unwrap();
            assert_eq!(
                (r.id.as_str(), r.source),
                ("unnamed", PrincipalIdSource::Default)
            );
        }
    }

    /// Every `plan`-declared flag must appear in the #1550 guard's list.
    ///
    /// The guard is an explicit array in the dispatch, so a flag added to
    /// `Plan` later would be silently unguarded — accepted alongside a
    /// subcommand and dropped, which is the exact bug. This reads both lists
    /// out of this file and compares them, so the omission fails here.
    #[test]
    fn every_plan_flag_is_covered_by_the_subcommand_guard() {
        let src = include_str!("main.rs");
        let variant = between(src, "    Plan {\n", "\n    },\n").expect("the Plan variant");

        let mut declared: Vec<String> = Vec::new();
        for chunk in variant.split("#[arg(").skip(1) {
            let (attrs, rest) = chunk.split_once(")]").expect("arg attribute");
            if !attrs.contains("global = false") {
                continue;
            }
            let field = rest
                .lines()
                .find(|l| l.contains(':') && !l.trim_start().starts_with("///"))
                .and_then(|l| l.trim().split(':').next().map(str::to_string))
                .expect("field name");
            declared.push(format!("--{}", field.replace('_', "-")));
        }
        assert!(
            declared.len() > 15,
            "expected plan to declare many own flags, found {declared:?} — the scan broke and \
             this test would pass vacuously"
        );

        let guard = between(
            src,
            "offending_default_plan_flag(&[\n",
            "\n                ])",
        )
        .expect("guard");
        let missing: Vec<&String> = declared
            .iter()
            .filter(|flag| !guard.contains(&format!("(\"{flag}\"")))
            .collect();
        assert!(
            missing.is_empty(),
            "these `plan` flags are missing from the #1550 subcommand guard, so they would be \
             accepted alongside a subcommand and silently dropped: {missing:?}"
        );
    }

    /// Substring between two markers — enough to read this file's own source
    /// without adding a regex dependency for one test.
    fn between(src: &str, open: &str, close: &str) -> Option<String> {
        let start = src.find(open)? + open.len();
        let end = src[start..].find(close)? + start;
        Some(src[start..end].to_string())
    }

    /// A global flag placed BEFORE a plan subcommand must still parse.
    ///
    /// This is why the fix is not clap's `args_conflicts_with_subcommands`:
    /// that conflicts inherited globals too, so
    /// `rocky plan --output json promote b` — legitimate, and consumed by the
    /// promote path — was refused. Found by independent review; this test is
    /// the coverage that was missing when it was.
    #[test]
    fn globals_before_a_plan_subcommand_still_parse() {
        for argv in [
            vec!["rocky", "plan", "--output", "json", "promote", "b"],
            vec!["rocky", "plan", "-o", "json", "promote", "b"],
            vec!["rocky", "plan", "--principal", "agent", "promote", "b"],
        ] {
            let cli = try_parse_with_big_stack(&argv);
            let Command::Plan { subcommand, .. } = cli.command else {
                panic!("expected the plan command for {argv:?}");
            };
            assert!(subcommand.is_some(), "{argv:?} must still parse");
        }
    }

    /// The guard reports the FIRST supplied flag and stays quiet otherwise.
    #[test]
    fn offending_default_plan_flag_reports_only_what_was_supplied() {
        assert_eq!(
            offending_default_plan_flag(&[("--filter", false), ("--shadow", false)]),
            None
        );
        assert_eq!(
            offending_default_plan_flag(&[("--filter", false), ("--shadow", true)]),
            Some("--shadow")
        );
    }

    /// `--dag` drops the resume flags on the floor: `run_with_dag` takes no
    /// resume arguments and `default_sub_runner` passes `None` / `false` for
    /// both, so `rocky run --dag --resume-latest` used to exit 0 having rebuilt
    /// every pipeline from scratch — #1543's fail-open shape on the widest
    /// path. Both spellings, on both `run` and `plan`, must now fail at parse
    /// time; `--dag` on its own still parses.
    ///
    /// The same loop pins the dual-selector pair. `--resume <id>
    /// --resume-latest` also parsed, and `resolve_resume_progress` checks
    /// `resume_latest` first, so the run id the operator named was discarded
    /// without a word.
    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "expects a PARSE FAILURE, which the Cli-returning helper cannot express; the \
                  call already runs on an 8 MB spawned thread"
    )]
    fn dag_conflicts_with_the_resume_flags() {
        // `ROCKY_IDEMPOTENCY_KEY` set by another test thread would make the
        // bare `--dag` positive control below a clap conflict (#3040).
        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        for conflicting in [
            vec!["rocky", "run", "--dag", "--resume-latest"],
            vec!["rocky", "run", "--dag", "--resume", "run-1"],
            vec!["rocky", "plan", "--dag", "--resume-latest"],
            vec!["rocky", "plan", "--dag", "--resume", "run-1"],
            // Both selectors at once: `resolve_resume_progress` checks
            // `resume_latest` first, so this used to parse and silently
            // discard `run-1`.
            vec!["rocky", "run", "--resume", "run-1", "--resume-latest"],
            vec!["rocky", "plan", "--resume", "run-1", "--resume-latest"],
        ] {
            let parsed = std::thread::scope(|s| {
                let owned: Vec<String> = conflicting.iter().map(ToString::to_string).collect();
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn_scoped(s, move || Cli::try_parse_from(&owned).is_ok())
                    .expect("spawn parser thread")
                    .join()
                    .expect("parser thread panicked")
            });
            assert!(!parsed, "{conflicting:?} must be a clap conflict");
        }

        // Positive control: the conflict must not have made `--dag` itself
        // unusable, and a resume without `--dag` still parses.
        let cli = try_parse_with_big_stack(&["rocky", "run", "--dag"]);
        let Command::Run {
            dag,
            resume,
            resume_latest,
            ..
        } = cli.command
        else {
            panic!("expected the run command");
        };
        assert!(dag && resume.is_none() && !resume_latest);

        let cli = try_parse_with_big_stack(&["rocky", "run", "--resume-latest"]);
        let Command::Run {
            dag, resume_latest, ..
        } = cli.command
        else {
            panic!("expected the run command");
        };
        assert!(resume_latest && !dag);
    }

    /// `--dag` drops `--filter`, `--pipeline`, `--model`, `--idempotency-key`,
    /// `--governance-override` and `--env` (and `plan --dag` drops `--models`)
    /// (#3040): the runner has no slot for them, so the combination used to
    /// run every pipeline unscoped and exit 0. Both `run` and `plan` must fail
    /// at parse time, also when the key comes from `ROCKY_IDEMPOTENCY_KEY`.
    /// Bare `--dag`, and each flag without `--dag`, must still parse.
    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "expects a PARSE FAILURE, which the Cli-returning helper cannot express; the \
                  call already runs on an 8 MB spawned thread"
    )]
    fn dag_conflicts_with_scope_flags_the_runner_drops() {
        fn parses(args: &[&str]) -> bool {
            std::thread::scope(|s| {
                let owned: Vec<String> = args.iter().map(ToString::to_string).collect();
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn_scoped(s, move || Cli::try_parse_from(&owned).is_ok())
                    .expect("spawn parser thread")
                    .join()
                    .expect("parser thread panicked")
            })
        }

        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        for conflicting in [
            vec!["rocky", "run", "--dag", "--filter", "client=acme"],
            vec!["rocky", "run", "--dag", "--pipeline", "p1"],
            vec!["rocky", "run", "--dag", "--model", "m"],
            vec!["rocky", "run", "--dag", "--idempotency-key", "k1"],
            vec!["rocky", "run", "--dag", "--governance-override", "{}"],
            vec!["rocky", "run", "--dag", "--env", "prod"],
            vec!["rocky", "run", "--dag", "--all"],
            vec!["rocky", "plan", "--dag", "--all"],
            vec!["rocky", "plan", "--dag", "--filter", "client=acme"],
            vec!["rocky", "plan", "--dag", "--pipeline", "p1"],
            vec!["rocky", "plan", "--dag", "--model", "m"],
            vec!["rocky", "plan", "--dag", "--models", "other_models"],
            vec!["rocky", "plan", "--dag", "--idempotency-key", "k1"],
            vec!["rocky", "plan", "--dag", "--governance-override", "{}"],
            vec!["rocky", "plan", "--dag", "--env", "prod"],
        ] {
            assert!(
                !parses(&conflicting),
                "{conflicting:?} must be a clap conflict"
            );
        }

        // Positive controls: `--dag` alone, and each flag without `--dag`.
        for ok in [
            vec!["rocky", "run", "--dag"],
            vec!["rocky", "plan", "--dag"],
            vec!["rocky", "run", "--env", "prod"],
            vec!["rocky", "plan", "--env", "prod"],
            vec!["rocky", "run", "--all"],
            vec!["rocky", "plan", "--all"],
            vec!["rocky", "plan", "--models", "other_models"],
            vec!["rocky", "plan", "--governance-override", "{}"],
        ] {
            assert!(parses(&ok), "{ok:?} must parse");
        }

        // The key from the environment counts as given: clap treats an
        // env-var value as explicit when it checks conflicts.
        set_env("ROCKY_IDEMPOTENCY_KEY", "from-env");
        let run_dag = parses(&["rocky", "run", "--dag"]);
        let plan_dag = parses(&["rocky", "plan", "--dag"]);
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        assert!(
            !run_dag,
            "ROCKY_IDEMPOTENCY_KEY must conflict with run --dag"
        );
        assert!(
            !plan_dag,
            "ROCKY_IDEMPOTENCY_KEY must conflict with plan --dag"
        );
    }

    fn parse_run_idempotency_key(args: &[&str]) -> Option<String> {
        let cli = try_parse_with_big_stack(args);
        match cli.command {
            Command::Run {
                idempotency_key, ..
            } => idempotency_key,
            _ => panic!("expected Run subcommand"),
        }
    }

    /// FF-WP1: the wire contract is the LITERAL flag string
    /// `--expect-spec-digest` — clap derives it from the `expect_spec_digest`
    /// field, and a field rename would silently rename the flag the
    /// fulfillment runner (and the SDK) shell out with. Pin it.
    #[test]
    fn apply_expect_spec_digest_flag_parses_by_its_literal_name() {
        let cli = try_parse_with_big_stack(&[
            "rocky",
            "apply",
            "abc123",
            "--expect-spec-digest",
            "sha256:feed",
        ]);
        match cli.command {
            Command::Apply {
                plan_id,
                expect_spec_digest,
            } => {
                assert_eq!(plan_id, "abc123");
                assert_eq!(expect_spec_digest.as_deref(), Some("sha256:feed"));
            }
            _ => panic!("expected Apply subcommand"),
        }

        // And the flag stays optional: a bare apply parses with None.
        let cli = try_parse_with_big_stack(&["rocky", "apply", "abc123"]);
        match cli.command {
            Command::Apply {
                expect_spec_digest, ..
            } => assert_eq!(expect_spec_digest, None),
            _ => panic!("expected Apply subcommand"),
        }
    }

    /// The browser UI and the server shell out with the LITERAL flag
    /// `--expect-digest`; a field rename would silently rename it. Pin it, and
    /// pin that it stays optional for a terminal approval.
    #[test]
    fn product_approve_expect_digest_flag_parses_by_its_literal_name() {
        let cli = try_parse_with_big_stack(&[
            "rocky",
            "product",
            "approve",
            "revenue_daily",
            "--expect-digest",
            "sha256:feed",
        ]);
        match cli.command {
            Command::Product {
                subcommand:
                    ProductSubcommand::Approve {
                        product,
                        expect_digest,
                    },
            } => {
                assert_eq!(product, "revenue_daily");
                assert_eq!(expect_digest.as_deref(), Some("sha256:feed"));
            }
            _ => panic!("expected product approve"),
        }
        let cli = try_parse_with_big_stack(&["rocky", "product", "approve", "revenue_daily"]);
        match cli.command {
            Command::Product {
                subcommand: ProductSubcommand::Approve { expect_digest, .. },
            } => assert_eq!(expect_digest, None),
            _ => panic!("expected product approve"),
        }
    }

    /// #2019: `rocky branch compare <name> --pipeline <name>` must parse —
    /// clap rejected `--pipeline` on `branch compare` entirely before this
    /// fix (`error: unexpected argument '--pipeline' found`), the flag
    /// stays optional (a bare `branch compare <name>` still parses to
    /// `pipeline: None`), and `rocky apply <plan-id>` still has NO
    /// `--pipeline` flag — the fix reads it from the persisted plan instead,
    /// per the issue's "don't add `--pipeline` to `apply`" constraint.
    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "the apply/--pipeline half expects a PARSE FAILURE, which the Cli-returning \
                  big-stack helper cannot express; run on a scoped 8 MB thread instead"
    )]
    fn branch_compare_pipeline_flag_parses_and_apply_still_has_none() {
        let cli = try_parse_with_big_stack(&[
            "rocky",
            "branch",
            "compare",
            "ci-demo",
            "--pipeline",
            "transform",
        ]);
        match cli.command {
            Command::Branch { action } => match action {
                BranchAction::Compare { name, pipeline, .. } => {
                    assert_eq!(name, "ci-demo");
                    assert_eq!(pipeline.as_deref(), Some("transform"));
                }
                _ => panic!("expected BranchAction::Compare"),
            },
            _ => panic!("expected Branch subcommand"),
        }

        // The flag stays optional.
        let cli = try_parse_with_big_stack(&["rocky", "branch", "compare", "ci-demo"]);
        match cli.command {
            Command::Branch { action } => match action {
                BranchAction::Compare { pipeline, .. } => assert_eq!(pipeline, None),
                _ => panic!("expected BranchAction::Compare"),
            },
            _ => panic!("expected Branch subcommand"),
        }

        // `rocky apply <plan-id> --pipeline transform` must still be REJECTED
        // — `apply` carries no such flag.
        let msg = std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(s, || {
                    match Cli::try_parse_from([
                        "rocky",
                        "apply",
                        "abc123",
                        "--pipeline",
                        "transform",
                    ]) {
                        Ok(_) => panic!("`apply` must not accept `--pipeline`"),
                        Err(e) => e.to_string(),
                    }
                })
                .expect("spawn parser thread")
                .join()
                .expect("parser thread panicked")
        });
        assert!(
            msg.contains("unexpected argument") || msg.contains("--pipeline"),
            "expected an unrecognized-argument error naming --pipeline, got: {msg}"
        );
    }

    /// FF-WP1: `rocky review --status` parses by its literal flag name, and
    /// clap rejects combining it with `--approve` / `--queue`.
    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "expects a PARSE FAILURE, which the Cli-returning helper cannot express; the \
                  call already runs on an 8 MB spawned thread"
    )]
    fn review_status_flag_parses_and_conflicts() {
        let cli = try_parse_with_big_stack(&["rocky", "review", "abc123", "--status"]);
        match cli.command {
            Command::Review {
                plan_id,
                status,
                approve,
                queue,
                ..
            } => {
                assert_eq!(plan_id.as_deref(), Some("abc123"));
                assert!(status);
                assert!(!approve);
                assert!(!queue);
            }
            _ => panic!("expected Review subcommand"),
        }

        for conflicting in [
            vec!["rocky", "review", "abc123", "--status", "--approve"],
            vec!["rocky", "review", "--status", "--queue"],
        ] {
            let parsed = std::thread::scope(|s| {
                let owned: Vec<String> = conflicting.iter().map(ToString::to_string).collect();
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn_scoped(s, move || Cli::try_parse_from(&owned).is_ok())
                    .expect("spawn parser thread")
                    .join()
                    .expect("parser thread panicked")
            });
            assert!(!parsed, "{conflicting:?} must be a clap conflict");
        }
    }

    /// Regression for the 1.45.0 startup abort: the dependency graph
    /// compiles in BOTH rustls crypto backends (`ring` via
    /// hyper-rustls/reqwest, `aws_lc_rs` via jsonwebtoken/rustls), so rustls
    /// can't pick a provider from crate features and
    /// `rustls::ClientConfig::builder()` — the exact call `reqwest` makes
    /// when constructing its HTTPS client for `discover` / `doctor` — panics
    /// with "Could not automatically determine the process-level
    /// CryptoProvider". `install_crypto_provider()` installs aws-lc-rs as the
    /// process default, so the builder resolves it instead of bailing.
    ///
    /// This test hits the panic site directly: delete the
    /// `install_crypto_provider()` call below and the test panics with the
    /// production message, which is the proof the guard works.
    #[test]
    fn crypto_provider_install_lets_default_tls_config_build() {
        // Mirrors what `main()` runs before any TLS. Idempotent.
        install_crypto_provider();

        // `ClientConfig::builder()` consults the process-level default first
        // and only falls back to the (ambiguous, panicking) crate-feature
        // detection when none is installed. After the install it builds.
        // rustls 0.23.49 deprecates `builder()`. It stays here because
        // `builder_with_provider()` would skip the lookup under test.
        #[allow(deprecated)]
        let _config = rustls::ClientConfig::builder()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
    }

    #[test]
    fn idempotency_key_explicit_flag_wins() {
        let _guard = ENV_LOCK.lock().unwrap();
        set_env("ROCKY_IDEMPOTENCY_KEY", "from_env");
        let key = parse_run_idempotency_key(&["rocky", "run", "--idempotency-key", "from_flag"]);
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        assert_eq!(key.as_deref(), Some("from_flag"));
    }

    #[test]
    fn idempotency_key_falls_back_to_env_var() {
        let _guard = ENV_LOCK.lock().unwrap();
        set_env("ROCKY_IDEMPOTENCY_KEY", "from_env");
        let key = parse_run_idempotency_key(&["rocky", "run"]);
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        assert_eq!(key.as_deref(), Some("from_env"));
    }

    #[test]
    fn idempotency_key_none_when_neither_set() {
        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        let key = parse_run_idempotency_key(&["rocky", "run"]);
        assert!(key.is_none());
    }

    // ------------------------------------------------------------------------
    // `rocky run --defer` flag-surface tests.
    // ------------------------------------------------------------------------

    fn parse_run_defer(args: &[&str]) -> (bool, Option<String>) {
        let cli = try_parse_with_big_stack(args);
        match cli.command {
            Command::Run {
                defer, defer_to, ..
            } => (defer, defer_to),
            _ => panic!("expected Run subcommand"),
        }
    }

    /// Parse on the 8 MiB stack and return whether parsing *succeeded* — used
    /// by the conflict / requires tests (the recursive clap derive overflows
    /// the default test-thread stack).
    #[allow(
        clippy::disallowed_methods,
        reason = "expects a PARSE FAILURE, which the Cli-returning helper cannot express; the \
                  call already runs on an 8 MB spawned thread"
    )]
    fn parse_run_ok(args: &[&str]) -> bool {
        let owned: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
        std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(s, || Cli::try_parse_from(&owned).is_ok())
                .expect("spawn parser thread")
                .join()
                .expect("parser thread panicked")
        })
    }

    #[test]
    fn defer_defaults_off() {
        let (defer, defer_to) = parse_run_defer(&["rocky", "run"]);
        assert!(!defer, "--defer is off by default");
        assert!(defer_to.is_none());
    }

    #[test]
    fn defer_flag_parses() {
        let (defer, defer_to) = parse_run_defer(&["rocky", "run", "--model", "x", "--defer"]);
        assert!(defer);
        assert!(defer_to.is_none());
    }

    #[test]
    fn defer_to_sets_schema_and_implies_defer_required() {
        let (defer, defer_to) = parse_run_defer(&[
            "rocky",
            "run",
            "--model",
            "x",
            "--defer",
            "--defer-to",
            "prod",
        ]);
        assert!(defer);
        assert_eq!(defer_to.as_deref(), Some("prod"));
    }

    #[test]
    fn defer_to_without_defer_is_rejected() {
        // `--defer-to` requires `--defer`.
        assert!(
            !parse_run_ok(&["rocky", "run", "--defer-to", "prod"]),
            "--defer-to without --defer must be rejected at parse time"
        );
    }

    #[test]
    fn defer_conflicts_with_dag() {
        assert!(
            !parse_run_ok(&["rocky", "run", "--defer", "--dag"]),
            "--defer and --dag are mutually exclusive (cross-pipeline defer is out of scope)"
        );
    }

    // ------------------------------------------------------------------------
    // `rocky plan` flag-surface parity tests.
    //
    // The new flags backfilled onto `rocky plan` mirror `rocky run`. These
    // tests pin the clap surface: same flag names, same semantics. The
    // round-trip end-to-end (plan → persist → apply → run) is tested in
    // `crates/rocky-cli/src/commands/apply.rs`.
    // ------------------------------------------------------------------------

    /// Helper: parse `rocky plan` flags and assert we got the bare-plan
    /// (no subcommand) shape.
    #[allow(clippy::type_complexity)]
    fn parse_plan_flags<F, T>(args: &[&str], extract: F) -> T
    where
        F: FnOnce(
            Option<String>,             // filter
            Option<String>,             // pipeline
            Option<String>,             // model
            Option<String>,             // governance_override
            Option<std::path::PathBuf>, // models_dir
            bool,                       // all
            Option<String>,             // resume
            bool,                       // resume_latest
            bool,                       // shadow
            String,                     // shadow_suffix
            Option<String>,             // shadow_schema
            Option<String>,             // branch
            Option<String>,             // partition
            Option<String>,             // from
            Option<String>,             // to
            bool,                       // latest
            bool,                       // missing
            Option<u32>,                // lookback
            u32,                        // parallel
            bool,                       // dag
            Option<String>,             // idempotency_key
            Option<String>,             // env
        ) -> T,
    {
        let cli = try_parse_with_big_stack(args);
        match cli.command {
            Command::Plan {
                subcommand: None,
                filter,
                pipeline,
                model,
                governance_override,
                models,
                all,
                resume,
                resume_latest,
                shadow,
                shadow_suffix,
                shadow_schema,
                branch,
                partition,
                from,
                to,
                latest,
                missing,
                lookback,
                parallel,
                dag,
                idempotency_key,
                env,
                // `--semantic` / `--base` are decision-support flags (D3) and
                // are exercised by their own tests in
                // `crates/rocky-cli/src/commands/plan.rs`; this run/plan
                // flag-parity helper does not thread them.
                semantic: _,
                intent: _,
                base: _,
                // Node selection resolves to `--model` before the plan is
                // built; covered by `rocky/tests/node_selection.rs`.
                select: _,
                exclude: _,
                state_ref: _,
                cost_estimate: _,
            } => extract(
                filter,
                pipeline,
                model,
                governance_override,
                models,
                all,
                resume,
                resume_latest,
                shadow,
                shadow_suffix,
                shadow_schema,
                branch,
                partition,
                from,
                to,
                latest,
                missing,
                lookback,
                parallel,
                dag,
                idempotency_key,
                env,
            ),
            _ => panic!("expected bare Plan subcommand"),
        }
    }

    #[test]
    fn plan_accepts_resume_latest() {
        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        let resume_latest = parse_plan_flags(
            &["rocky", "plan", "--resume-latest"],
            |_, _, _, _, _, _, _, resume_latest, _, _, _, _, _, _, _, _, _, _, _, _, _, _| {
                resume_latest
            },
        );
        assert!(resume_latest, "--resume-latest should parse to true");
    }

    #[test]
    fn plan_accepts_shadow_with_suffix() {
        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        let (shadow, shadow_suffix) = parse_plan_flags(
            &["rocky", "plan", "--shadow", "--shadow-suffix", "_my_shadow"],
            |_, _, _, _, _, _, _, _, shadow, shadow_suffix, _, _, _, _, _, _, _, _, _, _, _, _| {
                (shadow, shadow_suffix)
            },
        );
        assert!(shadow);
        assert_eq!(shadow_suffix, "_my_shadow");
    }

    #[test]
    fn plan_accepts_partition_range() {
        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        let (from, to) = parse_plan_flags(
            &[
                "rocky",
                "plan",
                "--from",
                "2026-01-01",
                "--to",
                "2026-01-31",
            ],
            |_, _, _, _, _, _, _, _, _, _, _, _, _, from, to, _, _, _, _, _, _, _| (from, to),
        );
        assert_eq!(from.as_deref(), Some("2026-01-01"));
        assert_eq!(to.as_deref(), Some("2026-01-31"));
    }

    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "expects a PARSE FAILURE, which the Cli-returning helper cannot express; the \
                  call already runs on an 8 MB spawned thread"
    )]
    fn plan_rejects_branch_with_shadow() {
        // clap should reject this combination at parse time via the
        // `conflicts_with_all = ["shadow", "shadow_schema"]` modifier.
        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        let result = std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(s, || {
                    Cli::try_parse_from(["rocky", "plan", "--branch", "feature_x", "--shadow"])
                        .map(|_| ())
                        .map_err(|e| e.kind())
                })
                .expect("spawn parser thread")
                .join()
                .expect("parser thread panicked")
        });
        assert!(
            result.is_err(),
            "--branch and --shadow must be mutually exclusive"
        );
    }

    /// #2314: the multi-pipeline refusal tells the operator to pass
    /// `--pipeline <name>`; `emit-sql` must parse that spelling.
    #[test]
    fn emit_sql_accepts_pipeline_flag() {
        let cli = try_parse_with_big_stack(&["rocky", "emit-sql", "--pipeline", "p2"]);
        let Command::EmitSql { pipeline, .. } = cli.command else {
            panic!("expected the emit-sql command");
        };
        assert_eq!(pipeline.as_deref(), Some("p2"));
    }

    #[test]
    fn plan_idempotency_key_falls_back_to_env_var() {
        let _guard = ENV_LOCK.lock().unwrap();
        set_env("ROCKY_IDEMPOTENCY_KEY", "plan_env_key");
        let key = parse_plan_flags(
            &["rocky", "plan"],
            |_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, idempotency_key, _| {
                idempotency_key
            },
        );
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        assert_eq!(key.as_deref(), Some("plan_env_key"));
    }

    #[test]
    fn plan_accepts_dag_and_parallel_but_not_all_with_dag() {
        let _guard = ENV_LOCK.lock().unwrap();
        remove_env("ROCKY_IDEMPOTENCY_KEY");
        let (all, dag, parallel) = parse_plan_flags(
            &["rocky", "plan", "--all", "--parallel", "4"],
            |_, _, _, _, _, all, _, _, _, _, _, _, _, _, _, _, _, _, parallel, dag, _, _| {
                (all, dag, parallel)
            },
        );
        assert!(all);
        assert!(!dag);
        assert_eq!(parallel, 4);
        // `--all` with `--dag` is a clap conflict (#3056).
        let (_, dag, parallel) = parse_plan_flags(
            &["rocky", "plan", "--dag", "--parallel", "4"],
            |_, _, _, _, _, all, _, _, _, _, _, _, _, _, _, _, _, _, parallel, dag, _, _| {
                (all, dag, parallel)
            },
        );
        assert!(dag);
        assert_eq!(parallel, 4);
    }

    /// `rocky run`'s effective `--parallel` default is still 4, and the flag
    /// still reports an explicit value — but the CLI layer now preserves
    /// "unset" so `--dag` can tell it from an explicit `4` (#1288).
    ///
    /// Both halves are asserted deliberately. Moving a default from `clap` to
    /// its consumer is exactly the refactor that silently drops it, so the
    /// effective-default case below is the guarantee the previous version of
    /// this test provided and must keep providing.
    #[test]
    fn run_parallel_preserves_unset_and_still_defaults_to_four() {
        fn run_parallel(args: &[&str]) -> Option<u32> {
            match try_parse_with_big_stack(args).command {
                Command::Run { parallel, .. } => parallel,
                _ => panic!("expected Run subcommand"),
            }
        }

        assert_eq!(
            run_parallel(&["rocky", "run"]),
            None,
            "an absent --parallel must stay absent: `--dag` keeps its unbounded \
             node fan-out only when it can see the flag was not passed"
        );
        assert_eq!(
            effective_parallel(run_parallel(&["rocky", "run"])),
            4,
            "the EFFECTIVE non-dag default must still be 4 — asserted through \
             the production fold, not by re-applying the default here"
        );
        assert_eq!(
            effective_parallel(run_parallel(&["rocky", "run", "--parallel", "1"])),
            1,
            "an explicit value must survive the fold"
        );
        assert_eq!(
            run_parallel(&["rocky", "run", "--parallel", "1"]),
            Some(1),
            "--parallel 1 must still reach execution as 1"
        );
        assert_eq!(
            run_parallel(&["rocky", "run", "--parallel", "8"]),
            Some(8),
            "explicit value must override the default"
        );
        assert_eq!(
            run_parallel(&["rocky", "run", "--parallel", "4"]),
            Some(4),
            "an explicit 4 must be distinguishable from an unset flag — the \
             whole reason the default moved out of clap"
        );
    }
}
