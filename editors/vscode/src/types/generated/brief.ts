/* eslint-disable */
/**
 * AUTO-GENERATED — do not edit by hand.
 * Source: schemas/brief.schema.json
 * Run `just codegen` from the monorepo root to regenerate.
 */

/**
 * Whether a brief section's underlying query succeeded and had data.
 *
 * The digest is composed section-by-section from independent typed queries over the state store and the decision ledger. Each section fails closed: a query that returns nothing renders as [`SectionAvailability::NoData`], and a source that is not wired into the state store at all renders as [`SectionAvailability::Unavailable`] with a note — never as a smoothed-over "all clear". A brief that claims more than the ledger holds poisons the whole surface, so the marker is machine-readable, not prose.
 */
export type SectionAvailability = "available" | "no_data" | "unavailable";
/**
 * Who is attempting an action.
 *
 * `agent` is a non-human caller (an AI harness authoring, applying, or remediating). `human` is a person. In v0 the principal is supplied explicitly (`rocky policy check --principal …`); auto-detection is a later phase.
 */
export type PolicyPrincipal = "human" | "agent";
/**
 * The class of action a policy rule governs.
 *
 * `read` is always allowed (short-circuit). The mutating verbs (`propose` … `quarantine`) name coarse operations; `schema_change.additive`, `schema_change.breaking`, and `value_change` are *refinements* of the apply/promote verbs — a rule naming a bare verb (`apply`/`promote`) matches those refinements too, but a rule naming a refinement matches only that exact refinement.
 */
export type PolicyCapability =
  | "read"
  | "propose"
  | "apply"
  | "promote"
  | "backfill"
  | "gc"
  | "restore"
  | "retry"
  | "run"
  | "quarantine"
  | "schema_change.additive"
  | "schema_change.breaking"
  | "value_change";
/**
 * The verdict a policy rule (or the default posture) yields.
 *
 * Ordered by restrictiveness for incomparable-rule tie-breaking: `Deny` is a hard override (handled separately), and among non-deny verdicts `RequireReview` is more restrictive than `Allow`.
 */
export type PolicyEffect = "allow" | "require_review" | "deny";
/**
 * What kind of event a ledger row records, so a reader can tell a policy evaluation from the other rows the policy-decision ledger holds.
 *
 * Mirrors `rocky_core::state::DecisionKind`, the one classifier (#1957).
 */
export type BriefDecisionKind = "evaluation" | "verify_after_custody" | "freeze" | "unfreeze" | "approval";
/**
 * How the digest window was resolved.
 */
export type BriefSinceMode = "last" | "24h" | "7d";

/**
 * JSON output for `rocky brief` — the governor's estate digest.
 *
 * A typed projection of the state store and the policy-decision ledger over a time window: agent activity by principal, runs, drift, freshness, quality, cost, and the ranked queue of decisions still awaiting a human. It is composed template-first from typed queries — there is no narration layer — and every line item carries a ledger citation (`run_id`, `plan_id`, or the composite `decision_ref`) so a claim can be independently checked against `rocky audit` / `rocky replay`.
 */
export interface BriefOutput {
  /**
   * Agent- and human-authored policy decisions in the window, grouped by principal and effect.
   */
  agent_activity: BriefAgentActivitySection;
  /**
   * Autonomy-budget degradations and active policy freezes — the dynamic tightening currently in force across the estate.
   */
  autonomy: BriefAutonomySection;
  command: string;
  /**
   * The project's `rocky.toml` is present and could not be loaded.
   *
   * The digest still renders: six of its nine sections take no config at all, and one of those — the escalation list — has no other route, since `rocky review --queue` refuses on the same error (#1704). Nothing is computed from defaults: `cost`, `autonomy` and `scheduler` are `unavailable` carrying this same text as their note.
   *
   * Present here as well as on those notes so a reader does not have to sniff note strings to learn the digest is degraded. `rocky brief` exits non-zero when it is set. Omitted from the JSON when the config loaded, or when the project has none (#1727).
   */
  config_error?: string | null;
  /**
   * Cost and budget burn across the window's runs.
   */
  cost: BriefCostSection;
  /**
   * Schema drift observed in the window.
   */
  drift: BriefDriftSection;
  /**
   * Decisions that resolved to `require_review` and still need a human, ranked.
   */
  escalations: BriefEscalationsSection;
  /**
   * Freshness / SLO status in the window.
   */
  freshness: BriefFreshnessSection;
  /**
   * RFC 3339 wall clock when the digest was generated (the window's upper bound).
   */
  generated_at: string;
  /**
   * Data-quality status in the window.
   */
  quality: BriefQualitySection;
  /**
   * Which of the window's runs the digest counted (#2201). A brief reports on production: shadow and branch runs are left out of every run-derived section. Runs recorded before runs carried a scope are counted, so a pre-upgrade failure is never hidden.
   */
  run_scope?: ProductionRunScope;
  /**
   * Pipeline runs in the window, with the ones needing attention listed.
   */
  runs: BriefRunsSection;
  /**
   * The resident scheduler: runtime holds, consecutive failures, scheduler-triggered runs in the window, and incident bundles.
   */
  scheduler: BriefSchedulerSection;
  /**
   * How the window was resolved.
   */
  since_mode: BriefSinceMode;
  /**
   * RFC 3339 lower bound of the window. `null` only for a first-ever `--since last` with no stored cursor — the digest then spans all of recorded history.
   */
  since_timestamp?: string | null;
  version: string;
  [k: string]: unknown;
}
/**
 * Agent-activity section — the policy-decision ledger rolled up by principal.
 *
 * The counters count policy EVALUATIONS only (#2043). The ledger also holds freeze and unfreeze rows (an operator's act, recorded as `deny` / `allow`) and post-apply verification rows (whose `effect` is a check verdict), and none of those is a policy decision. Every row in the window is still listed in `decisions`, with its `kind`, so `total` can be smaller than the length of `decisions`.
 */
export interface BriefAgentActivitySection {
  /**
   * Evaluations that allowed the plan.
   */
  allow: number;
  availability: SectionAvailability;
  /**
   * One roll-up of evaluations per acting principal (`human` / `agent`).
   */
  by_principal: BriefPrincipalActivity[];
  /**
   * Every ledger row in the window, newest first, each fully cited and labelled with its `kind` — evaluations and the rows the counters skip.
   */
  decisions: BriefDecisionEntry[];
  /**
   * Evaluations that denied the plan.
   */
  deny: number;
  note?: string | null;
  /**
   * Evaluations that required review.
   */
  require_review: number;
  /**
   * Policy evaluations in the window. Not the length of `decisions`: freeze, unfreeze and verification rows are listed but not counted.
   */
  total: number;
  [k: string]: unknown;
}
/**
 * Per-principal evaluation counts inside [`BriefAgentActivitySection`]. Like the section's own counters, these count policy evaluations only.
 */
export interface BriefPrincipalActivity {
  allow: number;
  deny: number;
  principal: PolicyPrincipal;
  require_review: number;
  /**
   * Policy evaluations by this principal in the window.
   */
  total: number;
  [k: string]: unknown;
}
/**
 * One recorded policy decision, cited for the digest.
 *
 * `decision_ref` is the composite ledger key (`"{timestamp}|{plan_id}|{model}"`) — the stable identity a governor drills into via `rocky audit`. `plan_id` and `rule_id` are the other two citations: which plan the decision governed and which `[[policy.rules]]` entry won.
 */
export interface BriefDecisionEntry {
  capability: PolicyCapability;
  /**
   * Composite ledger key that uniquely identifies this decision.
   */
  decision_ref: string;
  effect: PolicyEffect;
  /**
   * What kind of row this is. Only `evaluation` rows carry a policy verdict in `effect`, and only they are counted by the agent-activity counters.
   */
  kind: BriefDecisionKind;
  /**
   * The model the decision was about.
   */
  model: string;
  /**
   * The plan the decision governed.
   */
  plan_id: string;
  principal: PolicyPrincipal;
  /**
   * Human-readable explanation of how the effect was reached.
   */
  reason: string;
  /**
   * Index of the winning `[[policy.rules]]` entry, or `null` for the default posture.
   */
  rule_id?: number | null;
  /**
   * RFC 3339 timestamp when the decision was recorded.
   */
  timestamp: string;
  [k: string]: unknown;
}
/**
 * Autonomy section — rules whose autonomy budget is currently exhausted (degraded to `require_review`) and policy freezes in force.
 *
 * This is a *current-state* projection over the whole decision ledger — each budget uses its own configured window, independent of the digest's `--since`. It fails closed: `unavailable` when the ledger or config can't be read, or when `[state]` is a remote backend, nothing is frozen, and either a `[policy]` rule has an `autonomy_budget` or a `[policy]` block exists with no durable freeze-marker tier read (Valkey, or an unreadable tier). The local ledger is only a mirror there: budget failures are not counted, freezes may be missing, and the note says which. `no_data` when nothing is degraded or frozen.
 */
export interface BriefAutonomySection {
  /**
   * Policy freezes currently in force.
   */
  active_freezes: BriefActiveFreeze[];
  availability: SectionAvailability;
  /**
   * Rules whose budget is exhausted right now — each auto-degraded to `require_review` until its failures age out of the window.
   */
  degraded_rules: BriefDegradedRule[];
  note?: string | null;
  [k: string]: unknown;
}
/**
 * An active policy freeze inside [`BriefAutonomySection`].
 */
export interface BriefActiveFreeze {
  /**
   * RFC 3339 wall clock when the freeze was recorded — the citation.
   */
  frozen_at: string;
  /**
   * The freeze decision's `plan_id`.
   */
  plan_id: string;
  principal: PolicyPrincipal;
  /**
   * The scope selector the freeze targets.
   */
  scope: string;
  /**
   * `true` when this row stands for a durable freeze marker whose body could not be read. Such a marker is in force for both principals on scope `any`, and is listed once per principal. `rocky policy unfreeze` lifts it only with no `--principal` and scope `any`. Omitted when `false`.
   */
  unreadable_marker?: boolean;
  [k: string]: unknown;
}
/**
 * A budget-exhausted (degraded) rule inside [`BriefAutonomySection`].
 */
export interface BriefDegradedRule {
  /**
   * Verify-after failures counted in the window.
   */
  failures: number;
  /**
   * The rule's configured failure ceiling.
   */
  limit: number;
  /**
   * Index of the degraded `[[policy.rules]]` entry.
   */
  rule_id: number;
  /**
   * The rule's configured window (`7d`, `24h`, …).
   */
  window: string;
  [k: string]: unknown;
}
/**
 * Cost section — per-run cost re-derived over the window, plus budget burn.
 */
export interface BriefCostSection {
  /**
   * The billed-warehouse adapter cost was computed against, if resolvable from `rocky.toml`.
   */
  adapter_type?: string | null;
  availability: SectionAvailability;
  /**
   * Budget-burn status against the configured per-run `[budget] max_usd`, when one is set.
   */
  budget?: BriefBudgetStatus | null;
  note?: string | null;
  /**
   * Per-run cost in the window, priciest first. Each cites its `run_id`.
   */
  per_run: BriefRunCost[];
  run_count: number;
  total_bytes_scanned?: number | null;
  /**
   * Summed observed cost across the window. `null` when no run produced enough data to compute a cost (e.g. DuckDB, which has no billing).
   */
  total_cost_usd?: number | null;
  total_duration_ms: number;
  [k: string]: unknown;
}
/**
 * Budget-burn status against the configured per-run ceiling.
 */
export interface BriefBudgetStatus {
  /**
   * The configured `[budget] max_usd` per-run ceiling.
   */
  max_usd_per_run: number;
  /**
   * How many runs in the window exceeded the ceiling.
   */
  runs_over_budget: number;
  worst_run_cost_usd?: number | null;
  /**
   * The priciest run in the window (its citation), when a cost was computed.
   */
  worst_run_id?: string | null;
  [k: string]: unknown;
}
/**
 * Per-run cost inside [`BriefCostSection`].
 */
export interface BriefRunCost {
  bytes_scanned?: number | null;
  cost_usd?: number | null;
  duration_ms: number;
  run_id: string;
  [k: string]: unknown;
}
/**
 * Drift section — schema drift recorded in the state store.
 */
export interface BriefDriftSection {
  availability: SectionAvailability;
  /**
   * Drift events in the window, newest first.
   */
  events: BriefDriftEntry[];
  note?: string | null;
  [k: string]: unknown;
}
/**
 * A single schema-drift observation inside [`BriefDriftSection`].
 */
export interface BriefDriftEntry {
  /**
   * Human-readable description of the change.
   */
  change: string;
  /**
   * The DAG graph hash the change was observed against — the citation for this drift snapshot.
   */
  graph_hash: string;
  timestamp: string;
  [k: string]: unknown;
}
/**
 * Escalations section — `require_review` decisions still awaiting a human.
 */
export interface BriefEscalationsSection {
  availability: SectionAvailability;
  note?: string | null;
  /**
   * The pending decisions, ranked, each fully cited.
   */
  pending: BriefDecisionEntry[];
  /**
   * How the queue is ordered. `"recency"` in v0; blast-radius ranking (CLL × classification × staleness) is a later phase.
   */
  ranking: string;
  total: number;
  [k: string]: unknown;
}
/**
 * Freshness / SLO section, derived from recorded quality snapshots.
 */
export interface BriefFreshnessSection {
  availability: SectionAvailability;
  /**
   * Per-model freshness lag, worst first. Each cites its `run_id`.
   */
  models: BriefFreshnessEntry[];
  note?: string | null;
  [k: string]: unknown;
}
/**
 * A single model's freshness reading inside [`BriefFreshnessSection`].
 */
export interface BriefFreshnessEntry {
  freshness_lag_seconds: number;
  model_name: string;
  observed_at: string;
  run_id: string;
  [k: string]: unknown;
}
/**
 * Quality / check section, derived from recorded quality snapshots.
 */
export interface BriefQualitySection {
  availability: SectionAvailability;
  /**
   * Per-model quality readings, newest first. Each cites its `run_id`.
   */
  models: BriefQualityEntry[];
  note?: string | null;
  [k: string]: unknown;
}
/**
 * A single model's quality reading inside [`BriefQualitySection`].
 */
export interface BriefQualityEntry {
  /**
   * The highest per-column null rate observed for the model, if any columns were profiled.
   */
  max_null_rate?: number | null;
  model_name: string;
  observed_at: string;
  row_count: number;
  run_id: string;
  [k: string]: unknown;
}
/**
 * Which runs a report about production counted (#2201).
 *
 * Shadow and branch runs are never counted. Runs recorded before runs carried a scope are counted or not per report, and `unrecorded_runs_counted` says which.
 */
export interface ProductionRunScope {
  /**
   * Shadow and branch runs the report left out.
   */
  excluded_runs: number;
  /**
   * Runs recorded as production that the report read.
   */
  production_runs: number;
  /**
   * Runs with no recorded scope that the report read.
   */
  unrecorded_runs: number;
  /**
   * `true` when runs with no recorded scope count as production in this report. Their write target is unknown.
   */
  unrecorded_runs_counted: boolean;
  [k: string]: unknown;
}
/**
 * Runs section — the run ledger rolled up by status.
 */
export interface BriefRunsSection {
  /**
   * Runs that did not fully succeed, newest first — the exception view. Each cites its `run_id`.
   */
  attention: BriefRunEntry[];
  availability: SectionAvailability;
  failed: number;
  note?: string | null;
  partial_failure: number;
  succeeded: number;
  total: number;
  [k: string]: unknown;
}
/**
 * A single run needing attention inside [`BriefRunsSection`].
 */
export interface BriefRunEntry {
  /**
   * Models within the run that did not report `success`.
   */
  failed_models: BriefFailedModel[];
  finished_at: string;
  /**
   * The run's identifier — the citation to drill in via `rocky replay`.
   */
  run_id: string;
  started_at: string;
  status: string;
  trigger: string;
  [k: string]: unknown;
}
/**
 * A non-successful model execution inside a [`BriefRunEntry`].
 */
export interface BriefFailedModel {
  model_name: string;
  status: string;
  [k: string]: unknown;
}
/**
 * Scheduler section — a *current-state* projection over the schedule cursors plus the window's scheduler-triggered runs and the incident directory.
 *
 * Fails closed: `unavailable` when the state store or incidents directory cannot be read, `no_data` when nothing is scheduled. Never a smoothed narrative — a paused pipeline or a climbing failure count is the point.
 */
export interface BriefSchedulerSection {
  availability: SectionAvailability;
  /**
   * Pipelines with a nonzero consecutive-failure count, worst first.
   */
  consecutive_failures: BriefSchedulerFailureEntry[];
  /**
   * ...of which failed.
   */
  failed_in_window: number;
  /**
   * Incident bundles currently retained on disk.
   */
  incident_count: number;
  /**
   * The newest incident bundle, as a project-relative path (`.rocky/incidents/<name>`), when any exist.
   */
  latest_incident?: string | null;
  note?: string | null;
  /**
   * Pipelines under a runtime hold (`rocky state schedule pause`), by name.
   */
  paused: string[];
  /**
   * Scheduler-spawned runs inside the digest window (trigger `schedule` or `webhook` — both flow through the resident scheduler's claim machine).
   */
  runs_in_window: number;
  /**
   * Pipelines carrying a schedule cursor.
   */
  scheduled_pipelines: number;
  [k: string]: unknown;
}
/**
 * One pipeline's consecutive-failure standing inside [`BriefSchedulerSection`].
 */
export interface BriefSchedulerFailureEntry {
  consecutive_failures: number;
  pipeline: string;
  [k: string]: unknown;
}
