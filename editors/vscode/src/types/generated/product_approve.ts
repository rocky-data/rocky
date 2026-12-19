/* eslint-disable */
/**
 * AUTO-GENERATED — do not edit by hand.
 * Source: schemas/product_approve.schema.json
 * Run `just codegen` from the monorepo root to regenerate.
 */

/**
 * Where a [`PrincipalId`] came from.
 *
 * `flag`, `env`, `mcp_profile` and `default` are self-asserted. `serve_token` is what `rocky serve` read from a checked named token; a process on the server's host can write the same row, so no gate may read it (`docs/adr/ADR-IDENTITY-WRITES.md`). RV4-P2 adds signed sources (a local key, CI OIDC). A new variant is a change in meaning for an older binary, so the phase that adds one bumps the state schema.
 */
export type PrincipalIdSource = "flag" | "env" | "mcp_profile" | "default" | "serve_token";

/**
 * JSON output of `rocky product approve`.
 */
export interface ProductApproveOutput {
  /**
   * True when this exact digest was already approved and nothing was re-written.
   */
  already_approved: boolean;
  /**
   * RFC3339 approval instant.
   */
  approved_at: string;
  /**
   * The person whose `rocky serve` named token approved. Absent when the record names none: the approval was made in a terminal, or by a release that did not record one.
   */
  approved_by?: ApprovedBy | null;
  /**
   * Best-effort approver identity recorded on the approval.
   */
  approver: string;
  command: string;
  /**
   * The resolved output model name.
   */
  output_model: string;
  /**
   * The fulfillment state tag before this approval, if any.
   */
  previous_state?: string | null;
  /**
   * `product:<name>`.
   */
  product_id: string;
  /**
   * Project-root-relative path of the immutable snapshot file.
   */
  snapshot_path: string;
  /**
   * The approved `sha256:<hex>` spec digest.
   */
  spec_digest: string;
  /**
   * The fulfillment state after this approval (`spec_approved`).
   */
  state: string;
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
