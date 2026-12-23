/* eslint-disable */
/**
 * AUTO-GENERATED — do not edit by hand.
 * Source: schemas/history.schema.json
 * Run `just codegen` from the monorepo root to regenerate.
 */

/**
 * Where a recorded run wrote its results, as `rocky history` and `rocky cost` report it (#2201).
 */
export type RunScopeKind = "production" | "shadow" | "branch" | "unrecorded";
/**
 * What left an [`UnrecordedRunRecord`] in the ledger (#1884).
 */
export type UnrecordedRunEvidence = "checkpoint" | "run_started";

/**
 * JSON output for `rocky history` (all runs view).
 *
 * When invoked with `--model <name>`, the dispatch returns `ModelHistoryOutput` instead. The two shapes share the version/command header but differ in their primary collection field, which is why they are separate types rather than one enum.
 */
export interface HistoryOutput {
  command: string;
  count: number;
  runs: RunHistoryRecord[];
  /**
   * Runs that started — a replication run's checkpoint header or another run kind's start marker is in the ledger — but have NO run record: still running, crashed, or the record write failed (#1884). Their presence means `runs` is not the complete history. Not counted in `count`. Omitted when empty.
   */
  unrecorded_runs?: UnrecordedRunRecord[];
  version: string;
  [k: string]: unknown;
}
/**
 * One run from the state store, mirroring `rocky_core::state::RunRecord` with serializable field types (no enums or non-JSON-friendly Rust types).
 *
 * The governance audit fields (`triggering_identity`, `session_source`, `git_commit`, `git_branch`, `idempotency_key`, `target_catalog`, `hostname`, `rocky_version`) are only populated in the `rocky history --audit` shape; the default shape continues to emit just the existing 7 fields. The `#[serde(skip_serializing_if = "…")]` attributes keep the default payload byte-identical to schema v5 unless `--audit` flips the fields on.
 */
export interface RunHistoryRecord {
  /**
   * The person whose named token started this run through `rocky serve --token-file`. Absent for any other run.
   */
  actor?: JobActor | null;
  /**
   * Duration in milliseconds (`finished_at - started_at`).
   */
  duration_ms: number;
  /**
   * `git symbolic-ref --short HEAD` at claim time, or `None` on detached HEAD.
   */
  git_branch?: string | null;
  /**
   * `git rev-parse HEAD` at claim time.
   */
  git_commit?: string | null;
  /**
   * Machine hostname that produced the run.
   */
  hostname?: string | null;
  /**
   * The `--idempotency-key` value supplied to `rocky run`, if any.
   */
  idempotency_key?: string | null;
  /**
   * The skip, build and reuse decisions this run recorded. Omitted when it recorded none. An absent list does not say which options were on, and never means that nothing was skipped. Not audit-gated.
   */
  model_decisions?: RunModelDecisionRecord[];
  /**
   * Per-model execution details for this run.
   */
  models: RunModelRecord[];
  models_executed: number;
  /**
   * The pipeline this run executed (`rocky run --pipeline <name>`), when recorded. `None` for model-only or backfill runs. Not audit-gated — it is an operational join key, always emitted when present.
   */
  pipeline?: string | null;
  /**
   * The named Rocky branch this run wrote to (`rocky run --branch <name>`), or `None` for a production / plain-`--shadow` run. Distinct from `git_branch` — see `RunRecord::rocky_branch` (#2032). Not audit-gated — like [`Self::pipeline`], it is an operational join key (`rocky preview diff`/`preview cost` pair a run by this field), always emitted when present.
   */
  rocky_branch?: string | null;
  /**
   * `CARGO_PKG_VERSION` of the `rocky` binary, or `"<pre-audit>"` on schema-v5 rows that predate the audit trail.
   */
  rocky_version?: string | null;
  run_id: string;
  /**
   * Where the run wrote: `production`, `shadow`, `branch`, or `unrecorded` for a run recorded before runs carried a scope (#2201). Always emitted, like [`Self::pipeline`], because readers that report on production count only `production` runs.
   */
  run_scope?: RunScopeKind & string;
  /**
   * Session origin — `"cli"`, `"dagster"`, `"lsp"`, or `"http_api"`. Emitted as the lowercase variant string so JSON consumers can match on it without knowing the Rust enum shape.
   */
  session_source?: string | null;
  started_at: string;
  status: string;
  /**
   * The scheduler submission id — `rocky tick` stamps it via `ROCKY_SUBMISSION_ID`, so this is the join key to a tick's `TickOutput.executed[].submission_id`. `None` for manually launched runs.
   */
  submission_id?: string | null;
  /**
   * Best-available target catalog — the `catalog_template` for replication pipelines, the literal `target.catalog` for transformation/quality/snapshot/load.
   */
  target_catalog?: string | null;
  /**
   * The `[[tests]]` outcomes this run recorded, passes included (`[run] tests_on_run` / `rocky run --tests`). Omitted when the run recorded none. The record does not say why: the tests were off, the built models declare none, or the run stopped before them.
   */
  test_results?: RunTestResultOutput[];
  trigger: string;
  /**
   * Resolved caller identity (Unix `$USER` / Windows `$USERNAME`). `None` in CI / container contexts where no human caller is discernible.
   */
  triggering_identity?: string | null;
  [k: string]: unknown;
}
/**
 * The person a checked named token stands for (`rocky serve --token-file`).
 *
 * It says that a holder of that token sent the request to this server. A process on the server's host could write the same name, so treat it as a record, not as a proof.
 */
export interface JobActor {
  /**
   * The person: the entry's `name` in the token file.
   */
  name: string;
  /**
   * Which of that person's tokens was used. Absent when the record does not say.
   */
  token_id?: string | null;
  [k: string]: unknown;
}
/**
 * One persisted skip, build or reuse decision in `rocky history`.
 *
 * The values are strings, not enums: a newer engine can add a code without breaking a consumer generated from this schema.
 */
export interface RunModelDecisionRecord {
  /**
   * `build`, `skip` or `reused`. The decision, not proof the model was built: `models` carries the outcomes.
   */
  decision: string;
  /**
   * The model's name.
   */
  model_name: string;
  /**
   * Stable token naming why: `skipped_unchanged`, `consumed_columns_unchanged`, `reused_prior_bytes`, `not_eligible`, `upstreams_not_enumerable`, `no_state_store`, `no_prior_build`, `last_build_not_success`, `no_logic_key`, `logic_changed`, `upstream_changed`, `target_not_found`, `no_reusable_run`, `content_addressed` or `time_interval`.
   */
  reason_code: string;
  /**
   * The prior run a `reused` model points to.
   */
  reused_from_run_id?: string | null;
  [k: string]: unknown;
}
/**
 * Per-model execution record embedded in [`RunHistoryRecord`].
 */
export interface RunModelRecord {
  duration_ms: number;
  model_name: string;
  /**
   * The recipe-identity triple recorded for this execution, when present. See [`RecipeIdentityView`].
   */
  recipe_identity?: RecipeIdentityView | null;
  rows_affected?: number | null;
  status: string;
  [k: string]: unknown;
}
/**
 * The recipe-identity triple surfaced on a model record — the answer to "what exact program, over what inputs, in what environment produced this?".
 *
 * Read back from the persisted [`rocky_core::state::ModelExecution`]. Every field is optional: a record written before the triple was captured (state schema predating it) or a failed execution carries none of them, and the input side is absent on the default run path (which observes no inputs). The whole object is omitted from JSON when nothing was recorded — see [`Self::from_execution`] — so output for pre-triple records is unchanged.
 */
export interface RecipeIdentityView {
  /**
   * The **environment** key: blake3 (hex) over the engine version and the adapter / dialect identity. Excludes the hostname by construction.
   */
  env_hash?: string | null;
  /**
   * The hash-scheme tag (`"v1"`) in force when the triple was computed, so a future canonicalisation change is an explicit new scheme rather than a silent history fork.
   */
  hash_scheme?: string | null;
  /**
   * The **input** key: blake3 (hex) over the run's observed input identities. Present only when the run actually observed inputs (the `--skip-unchanged` gate's upstream freshness signatures, or the content-addressed reuse spine); absent on the default run path.
   */
  input_hash?: string | null;
  /**
   * Strength of [`Self::input_hash`]: `"strong"` (every observed upstream is a content hash — offline byte-verifiable) or `"heuristic"` (at least one is a freshness signature, attesting freshness rather than byte-identity). Carried so a weak input hash is never presented as a content claim. `None` whenever [`Self::input_hash`] is `None`.
   */
  input_proof_class?: string | null;
  /**
   * The program **identity** key: blake3 (hex) of the canonical `ModelIr` JSON. Stable across environments and engine versions for the same program text. The value `rocky history --recipe <hash>` filters on.
   */
  recipe_hash?: string | null;
  [k: string]: unknown;
}
/**
 * One `[[tests]]` outcome on [`RunOutput::test_results`].
 */
export interface RunTestResultOutput {
  /**
   * The column the test checks, when it checks one.
   */
  column?: string | null;
  /**
   * What the test found, or why it could not run.
   */
  detail?: string | null;
  /**
   * The model the test belongs to.
   */
  model: string;
  /**
   * `error` or `warning`. Only `error` can fail a model.
   */
  severity: string;
  /**
   * `pass`, `fail`, or `error` (the test query could not run).
   */
  status: string;
  /**
   * The test type (`not_null`, `unique`, `accepted_values`, ...).
   */
  test_type: string;
  [k: string]: unknown;
}
/**
 * A run whose start is in the ledger but whose run record is not (#1884). See [`HistoryOutput::unrecorded_runs`].
 */
export interface UnrecordedRunRecord {
  /**
   * The ledger evidence the run left: a replication `checkpoint` header or, for every other run kind, a `run_started` marker.
   */
  evidence: UnrecordedRunEvidence;
  /**
   * The pipeline the run was building, when recorded.
   */
  pipeline?: string | null;
  run_id: string;
  started_at: string;
  /**
   * `true` when a later recorded run of the same tables retired this checkpoint for resume. The record is still missing. Always `false` for a `run_started` marker.
   */
  superseded: boolean;
  /**
   * Tables the run planned to copy. Set for checkpoint evidence only.
   */
  total_tables?: number | null;
  [k: string]: unknown;
}
