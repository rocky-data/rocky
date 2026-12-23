import type { ApprovedBy, ApproverIdentity } from "@rocky-types/review_status";

/**
 * Who approved, as far as the engine's record says.
 *
 * Two identities can be on one approval, and they are not the same person:
 * `approved_by` is who the record names, and the git identity is whoever runs
 * the machine. Over the HTTP API that is the server's git user. So the git
 * identity is always labelled, and never stands in for the approver.
 */

/** The named person and how the name got there, or `null` when nobody is named. */
export function namedPerson(who: ApprovedBy | null | undefined): string | null {
  if (who === null || who === undefined) return null;
  switch (who.source) {
    case "serve_token":
      // Not "verified": a process on the server's host can write the same row.
      return `${who.id} (the server checked their token)`;
    case "flag":
    case "env":
      return `${who.id} (named by the caller, not checked)`;
    case "mcp_profile":
      return `${who.id} (an MCP server)`;
    case "default":
      return null;
  }
}

/** The approver of a change: the person on the approval row the marker names. */
export function approverLine(
  approver: ApproverIdentity | null | undefined,
  approvedBy: ApprovedBy | null | undefined,
): string {
  const person = namedPerson(approvedBy);
  const how = approver === null || approver === undefined ? "approved" : `approved ${CHANNEL[approver.source]}`;
  if (person !== null) return `${how} by ${person}`;
  // "Nobody was named" is a fact from the row. An absent `approved_by` is not:
  // the row could not be read here, or the approval came before rows had names.
  const nobody = approvedBy === null || approvedBy === undefined ? "the approver is unknown" : "nobody named the approver";
  if (approver === null || approver === undefined) return `${how}; ${nobody}`;
  return `${how}; ${nobody}. ${approver.source === "http_api" ? "This server's" : "The terminal user's"} git identity: ${approver.email}`;
}

const CHANNEL: Record<ApproverIdentity["source"], string> = {
  http_api: "over the HTTP API",
  local: "locally",
  ci_oidc: "from CI (OIDC)",
  pat: "with a personal access token",
};

/** What the engine appends to the git identity of a product approval made over the HTTP API. */
const HTTP_API_LABEL = " (http_api)";

/**
 * The approver of a data product. Its record holds a name only for a named
 * token, and the channel only inside the git identity string.
 */
export function productApproverLine(approver: string, approvedBy: ApprovedBy | null | undefined): string {
  const person = namedPerson(approvedBy);
  if (person !== null) return `approved by ${person}`;
  const owner = approver.endsWith(HTTP_API_LABEL) ? "this server's" : "the terminal user's";
  return `the record names no person; ${owner} git identity: ${approver.replace(HTTP_API_LABEL, "")}`;
}
