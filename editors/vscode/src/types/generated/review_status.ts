/* eslint-disable */
/**
 * AUTO-GENERATED — do not edit by hand.
 * Source: schemas/review_status.schema.json
 * Run `just codegen` from the monorepo root to regenerate.
 */

/**
 * Where a [`PrincipalId`] came from.
 *
 * `flag`, `env`, `mcp_profile` and `default` are self-asserted. `serve_token` is what `rocky serve` read from a checked named token; a process on the server's host can write the same row, so no gate may read it (`docs/adr/ADR-IDENTITY-WRITES.md`). RV4-P2 adds signed sources (a local key, CI OIDC). A new variant is a change in meaning for an older binary, so the phase that adds one bumps the state schema.
 */
export type PrincipalIdSource = "flag" | "env" | "mcp_profile" | "default" | "serve_token";
/**
 * Where the approval signature was produced.
 *
 * `Local` is a CLI or MCP sign-off on this machine. `HttpApi` is a sign-off made through `POST /api/v1/jobs/approve`: the child `rocky review --approve` runs with `ROCKY_SESSION_SOURCE=http_api`. It names the channel, not the person. The identity beside it is the server's git identity, and nothing proves a browser made the call. `CiOidc` and `Pat` are reserved for future CI / OIDC paths.
 */
export type ApproverSource = "local" | "ci_oidc" | "pat" | "http_api";

/**
 * JSON output for `rocky review <plan-id> --status` — the marker oracle.
 *
 * A read-only projection of the plan's review state: whether a well-formed sign-off marker naming the plan exists, who approved it and when, and the plan's product binding when it carries one. The fulfillment runner polls this instead of probing the marker path (the marker file itself stays an engine-internal artifact).
 */
export interface ReviewStatusOutput {
  /**
   * The person the approval row names. Read only from the row that the marker points to, in the local state store. Absent when the plan is not approved, and when the approver is unknown: the marker points to no row (an approval from an older release), or that row cannot be read here.
   */
  approved_by?: ApprovedBy | null;
  /**
   * Best-effort git identity of the approver, from the marker.
   */
  approver?: ApproverIdentity | null;
  /**
   * Count of breaking-severity findings the approver signed off on.
   */
  breaking_change_count?: number | null;
  /**
   * Always `"review_status"`.
   */
  command: string;
  /**
   * The plan's kind (e.g. `"ai_authored"`, `"run"`, `"backfill"`).
   */
  kind: string;
  /**
   * The plan whose review state was read (64-char blake3 hex).
   */
  plan_id: string;
  /**
   * Product identity from the plan payload, when the plan is product-bound (opaque; never parsed by the engine).
   */
  product_id?: string | null;
  /**
   * Whether a well-formed sign-off marker naming this plan exists. `false` means the plan awaits review; a malformed or mismatched marker is an ERROR from the command, never reported as a status.
   */
  reviewed: boolean;
  /**
   * When the approval was recorded, from the marker.
   */
  reviewed_at?: string | null;
  /**
   * Approved-spec digest from the plan payload, when product-bound. Applying such a plan requires `rocky apply --expect-spec-digest`.
   */
  spec_digest?: string | null;
  version: string;
  [k: string]: unknown;
}
/**
 * The person an approval record names, in `rocky review --status` and the product commands.
 *
 * It is shown, never enforced: no policy rule and no approval gate reads it (`docs/adr/ADR-IDENTITY-WRITES.md`, section 6).
 */
export interface ApprovedBy {
  /**
   * The approver's id. `unnamed` when the approval was recorded and nobody named the approver.
   */
  id: string;
  /**
   * Where the id came from. `serve_token` means `rocky serve` checked a named token. `flag` and `env` are what the caller said. `default` means that nobody named the approver.
   */
  source: PrincipalIdSource;
  /**
   * Whether there is proof of the id that a gate may rely on. Always `false` until signed approvals exist, for `serve_token` too: the server checked a token, but a process on its host can write the same record.
   */
  verified?: boolean;
  [k: string]: unknown;
}
/**
 * Identity of an approver, captured at sign time.
 *
 * Email is sourced from `git config user.email`; name from `git config user.name`. Hostname is best-effort from the `hostname` crate and surfaced as an audit aid only — it is not part of the trust boundary. Set `ROCKY_SCRUB_HOST` in the environment to replace the hostname with `"redacted"` when recording public demos.
 */
export interface ApproverIdentity {
  email: string;
  host: string;
  name?: string | null;
  source: ApproverSource;
  [k: string]: unknown;
}
