/* eslint-disable */
/**
 * AUTO-GENERATED — do not edit by hand.
 * Source: schemas/job_list.schema.json
 * Run `just codegen` from the monorepo root to regenerate.
 */

/**
 * The kind of long-running operation a job wraps.
 */
export type JobKind =
  | "run"
  | "plan"
  | "apply"
  | "approve"
  | "test"
  | "ci"
  | "freeze"
  | "unfreeze"
  | "preview"
  | "promote"
  | "product_approve"
  | "compact"
  | "diff"
  | "lineage_diff";
/**
 * Lifecycle state of a job.
 */
export type JobState = "queued" | "running" | "succeeded" | "failed" | "cancelled";

/**
 * The jobs `rocky serve` knows (`GET /api/v1/jobs`), newest first.
 *
 * Every job in flight, plus the [`JOB_LIST_FINISHED_LIMIT`] newest finished ones. Each entry is the [`JobStatus`] `GET /api/v1/jobs/{id}` serves for that id, scrubbed the same way.
 */
export interface JobListOutput {
  /**
   * `true` when the durable job table was read whole. `false` when another process held the state store (a `rocky run` holds it for its whole run), or when a durable record did not decode and was left out. `jobs` then still holds every job this server process can cancel, and other jobs are unknown.
   */
  complete: boolean;
  /**
   * The jobs, newest `submitted_at` first.
   */
  jobs: JobStatus[];
  [k: string]: unknown;
}
/**
 * Status of a `rocky serve` long-running job (`GET /api/v1/jobs/{id}`).
 *
 * The presentation type over `rocky-core`'s `PersistedJob`: it carries the same lifecycle facts with typed [`JobKind`]/[`JobState`] enums for embedder ergonomics, and — once the job is terminal — the canonical `RunOutput` / `PlanOutput` / `ApplyOutput` the underlying subprocess emitted, embedded **verbatim** in [`result`](Self::result). An embedder switches on [`kind`](Self::kind) to know which schema `result` conforms to (the same `run` / `plan` / `apply` schemas the CLI exports).
 */
export interface JobStatus {
  /**
   * The person whose named token submitted the job (`rocky serve --token-file`). The server checked the token, unlike `principal`. Absent when the server has no token file, and for a scheduled run.
   */
  actor?: JobActor | null;
  /**
   * The first person whose named token stopped the job. Present as soon as the stop is delivered. A job that finished first keeps it and is still `succeeded`.
   */
  cancelled_by?: JobActor | null;
  /**
   * Failure detail when [`state`](Self::state) is [`JobState::Failed`], what stopped the job when it is [`JobState::Cancelled`], else `null`.
   */
  error?: string | null;
  /**
   * When the job reached a terminal state (RFC 3339), or `null` if not yet.
   */
  finished_at?: string | null;
  /**
   * Opaque job identifier (as returned by `POST /api/v1/jobs/{kind}`).
   */
  job_id: string;
  /**
   * Which operation the job wraps.
   */
  kind: JobKind;
  /**
   * The advisory, spoofable `X-Rocky-Principal` recorded for audit, or `null`. Never an authorization input under the single-shared-secret auth ceiling.
   */
  principal?: string | null;
  /**
   * The canonical output of the underlying `rocky <kind>` command, embedded verbatim once the job is terminal (`null` while queued/running). Its shape is the `run` / `plan` / `apply` schema selected by [`kind`](Self::kind).
   */
  result?: {
    [k: string]: unknown;
  };
  /**
   * When execution started (RFC 3339), or `null` if not yet.
   */
  started_at?: string | null;
  /**
   * Current lifecycle state.
   */
  state: JobState;
  /**
   * When the job was submitted (RFC 3339).
   */
  submitted_at: string;
  /**
   * How many `SIGTERM`s `POST /api/v1/jobs/{id}/cancel` (or the server's shutdown) has delivered to the job: `1` is the stop, `2` the forced exit. Present only while the job is in flight and this server process runs it, so its presence also says the job can be cancelled here. Absent for a finished job, a scheduled run, or another process's record.
   */
  terminates_delivered?: number | null;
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
