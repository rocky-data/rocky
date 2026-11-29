# ADR-IDENTITY-WRITES — Per-person identity for writes on a shared server

**Status:** Proposed (2026-11-29). No ruling below is taken. No engine code.

**Tracks:** [#2718](https://github.com/rocky-data/rocky/issues/2718): named tokens per person, and an approval ledger row that records who approved.
**Builds on:** [`ADR-TRUST.md`](ADR-TRUST.md). It does not edit that ADR's accepted decisions. Where the two conflict, this file raises a ruling.

---

## Summary

- A named token per person lets `rocky serve` say who sent a request.
- That statement is the server's word. It holds against a caller who has only HTTP. It does not hold against anyone who can run `rocky` on the server host, or write its state.
- The approval ledger row already exists. What it lacks is a name.
- ADR-TRUST also requires signed approvals. A click with a token signs nothing. That conflict is ruling R1.

---

## Context: what is true today

### One token, no names

`rocky serve` holds one secret with one scope, `full` or `read-only` (`rocky-server/src/auth.rs::ServeToken`). The browser session cookie is a keyed hash of that one secret and scope (`rocky-server/src/ui_session.rs`). On a non-loopback bind with `--ui`, the token must be read-only (`rocky-cli/src/commands/serve.rs`). So a shared UI cannot write at all today. A token-less loopback server without `--ui` accepts writes with no credential. The server terminates no TLS.

Without `--ui`, a non-loopback server may hold a `full` token. So several people can already share one write secret, and nothing tells them apart.

### Where a "who" is recorded

| Record | What it holds | Replicated? | Is it the HTTP caller? |
|---|---|---|---|
| Approval row (`PolicyDecisionRecord` with `approval`) | `principal_ref`, class, channel | Yes | No. `unnamed`, class `human` |
| Review marker (`.rocky/plans/<id>.reviewed.json`) | The server's git email | No, a file | No. It names the server's git user |
| Product approval (`ProductApprovalRecord.approver`) | `"<git email> (http_api)"` | No, local-only table | No. Server's git user |
| Branch approval (file under `.rocky/approvals/`) | Git email, name, host | No, a file | Not reachable over HTTP |
| Job record (`PersistedJob.principal`) | The `X-Rocky-Principal` header | No, local-only table | Claimed by the caller, unchecked |
| Run record (`RunRecord.triggering_identity`) | `$USER` of the process | Yes | No. The server's OS user |
| Policy rows from apply, freeze, unfreeze and other jobs | `principal_ref` | Yes | No. See below |

The UI shows the person behind an approval from the review marker (`engine/ui/src/review/PlanDetail.tsx::approverLine`). Over HTTP that is the server's git user, not the person who clicked.

### A finding that does not wait for this design

`rocky-cli/src/api.rs::job_subprocess_command` removes `ROCKY_PRINCIPAL_ID` and `ROCKY_PRINCIPAL` from the child **only for `approve`**. Every other job kind inherits them. If the server was started with `ROCKY_PRINCIPAL_ID=alice`, an `apply` or `freeze` that another person starts over HTTP writes a ledger row naming `alice`.

The two variables differ. `ROCKY_PRINCIPAL` is the class, and `docs/src/content/docs/guides/embedding.md` tells operators to set it to `agent` on the server so agent rules fire. Removing it for other job kinds would loosen policy. Only the id should be removed. `approve` removes both today, so an HTTP approval is recorded as `human`.

### Writes the server accepts

`run`, `apply`, `approve`, `freeze`, `unfreeze`, `preview`, `promote`, `product_approve`, `compact` jobs; `POST /jobs/{id}/cancel`; `POST /compile`; the webhook trigger. `plan`, `test`, `ci` and `diff` are also `POST`. A read-only token is refused all of them. Cancel records no identity. The webhook authenticates with an HMAC secret, not a person.

---

## Decision (proposed)

### 1. What a named token proves

```
 person ──token──▶ rocky serve ──"this is alice"──▶ rocky <verb> child ──▶ ledger
         HTTP       checks the digest               trusts what it is told
        └── proven ──┘        └──────── not proven: same host, same OS user ────────┘
```

It proves that a holder of alice's token sent the request. It does not prove that alice did. It does not stop the operator of the host, or any local process that can run `rocky` or write the state store, from writing a row that says `alice`. ADR-TRUST §3 already states this limit for the host.

A remote caller with a `full` token is not harmless either. It can run jobs with the server's warehouse credentials. Attribution is not warehouse authorization.

### 2. The token file

- One file, given by `--token-file` or `ROCKY_SERVE_TOKEN_FILE`. The server refuses a path inside the project root, because a worker can write there.
- One entry per token: `name`, `class` (`human` or `agent`), `scope`, `digest`, optional `expires`, optional `revoked`.
- `name` follows the `PrincipalId` grammar. Reserved ids are refused.
- The file stores a digest of the secret, never the secret. Secrets are 256 random bits, so a fast hash is enough. A prefix (`rocky_`) helps secret scanners. The server compares every entry in constant time.
- Duplicate names or duplicate digests refuse the whole file.
- **A name is never reused.** A retired entry stays with `revoked = true`, so history stays unambiguous. The loader cannot detect a deleted entry, so the docs must say not to delete one.
- **Revocation needs no restart.** The server re-reads the file when it changes. A file that cannot be read or parsed refuses every named token (fail closed).
- The session cookie binds the entry's name and digest. Removing or revoking an entry ends its sessions on the next request.
- A named token signs in through the `POST /login` form only. `GET /login?t=` would put a personal secret in proxy logs and browser history. The server-generated operator token keeps the link.
- The Helm chart mounts the file from `existingSecret`. It takes no secret value.

### 3. How the name reaches a record

- `PrincipalIdSource` gains `serve_token` (ADR-TRUST §1 names it).
- The server passes the authenticated name and class to each job child through a private channel that it sets itself. It removes the inherited `ROCKY_PRINCIPAL_ID` for **every** job kind.
- `--principal-id` and `ROCKY_PRINCIPAL_ID` can never produce source `serve_token`. This stops mistakes, not a hostile local process (§1).
- **Class takes the stricter of two:** the entry's class and the server's `ROCKY_PRINCIPAL`. A token can make a request `agent`. It can never make an agent server `human`. This also applies to `approve`, which drops the server class today.
- The job record gets the authenticated `actor`. `X-Rocky-Principal` stays a separate, unverified label, or is removed (R7).
- Cancel records `cancelled_by` on the job record.
- The webhook stays unattributed. It is a machine caller.

### 4. The approval ledger row

No new row and no new table. The row from `rocky review --approve` already carries `principal_ref`, class and channel. With a named token it carries `{id: "alice", source: serve_token}`.

Other records:
- `ProductApprovalRecord` gains an optional `actor`. The table is local-only, so this name does not replicate. `product approve` writes no policy row today.
- The review marker keeps its git identity as a display field. The apply gate does not change.
- Runs record the actor in an optional `RunRecord` field, so a run is traceable when no `[policy]` block writes a row (R5).
- `plan` records the author on `PersistedPlan` (ADR-TRUST §1), outside the `plan_id` digest. This lets a later self-approval check compare names.
- Optional fields are omitted when empty, so existing rows and `plan_id` values do not change.

### 5. What the UI shows

`review status` gains an `approved_by` object `{id, source, verified}`, read from the ledger row, not from the marker. When it is present, the UI shows it as the person. When it is absent, the UI says the approval has no named person, and shows the git identity labelled as the server's.

`rocky audit` sets `principal_id_verified: true` only for `serve_token` rows (and later signed sources). The docs must say that this means "the server checked a token" (§1).

### 6. No gate reads the name in the first phase

`serve_token` is recorded and shown. No policy rule, apply gate or `min_approvers` count reads it until R1 is ruled. The reason is §1: a local process can write the same row.

---

## Rulings needed

Each one is a security or trust-boundary choice. None is taken.

| # | Question | Recommendation | If yes | If no |
|---|---|---|---|---|
| R1 | ADR-TRUST §2 says every approval is signed and a missing signature refuses. A token click signs nothing. §1 also says a verified id reaches a gate only through a signed record or OIDC, yet lists `serve_token` as enforceable. Until signing ships, are token approvals recorded and shown only, with the signed form decided before ADR-TRUST's signed approvals ship? | Yes. | Phase 1 changes no gate. A follow-up picks: (a) the server signs the record with its own key, naming the token holder; (b) token approvals are a labelled weaker class a policy may accept; or (c) UI approval is refused once signing is required. | Pick (a), (b) or (c) now. (a) needs a server key and key custody first. |
| R2 | An earlier ruling says a browser token approves only as a named person (2026-10-06). Today the loopback operator token approves as `unnamed`. Does the HTTP API refuse `approve` and `product_approve` without a named token, loopback included? | Yes. | A solo user needs a one-entry token file to approve in the browser. The terminal path is unchanged. A default changes. | Operator mode still approves as `unnamed`, and the 2026-10-06 ruling needs an exception. |
| R3 | When a token file is set, is the single `--token` / `ROCKY_SERVE_TOKEN` refused? | Yes. Both together is a start-up error. | No anonymous write path stays open beside the named ones. The webhook is unchanged. | The shared token keeps working, and its writes read as `unnamed`. |
| R4 | May a non-loopback `--ui` server accept `full` named tokens? | Not in phase 1. Later, only with a token file, `--allowed-host`, and an explicit flag that states TLS is terminated in front. | Shared UI writes wait for the later phase. The "done when" UI part works on loopback first. | Lift the refusal in phase 1. Secrets then cross a network the server cannot secure. |
| R5 | Must every mutating request leave a replicated record of its actor, not only the policy rows? | Yes for runs (a `RunRecord` field). No new ledger table. | Apply, run and promote are traceable on other pods. Cancel and compile stay on the local job record. | Only approvals and policy rows name a person. A run without `[policy]` names nobody. |
| R6 | Are scopes only `full` and `read-only`? | Yes for now. | Anyone who may approve may also run and apply. | Add an `approve` scope: approve without run or apply. A route table must then be kept. |
| R7 | Keep the unchecked `X-Rocky-Principal` header? | Remove it before 2.0. | One identity field. Embedders that send it lose the label. API change. | Keep it, shown apart from `actor` and labelled unverified. |
| R8 | Fix the inherited `ROCKY_PRINCIPAL_ID` for all job kinds now, ahead of named tokens? | Yes. | Those rows read `unnamed`. A server that set the id to label its jobs loses the label. | The wrong name stays until phase 2. |

Not ruled here, and unchanged: ADR-TRUST's signed approvals, key custody, break-glass and CI OIDC. Agent approvals still need OIDC (2026-10-04). An `agent`-class token does not satisfy that.

**Ruling out.** The issue allows it. If R-items are rejected as a whole, the honest alternative is: the shared UI stays read-only, approvals happen in a terminal or CI, and the docs say the server cannot name people. The embedding guide already points to a proxy for per-user identity.

---

## Footprint and phases

- **State schema:** the new `PrincipalIdSource` variant needs a bump (its doc comment says so). An older binary reads the whole `principal_ref` as unrecorded.
- **Generated surfaces:** `principal_id_source` is a generated enum. Widening it broke a released SDK before. The SDK must accept the new value in a release that ships before the engine emits it. `just codegen`, `just regen-fixtures`, OpenAPI, TypeScript, Pydantic.
- **New CLI surface:** `--token-file`, and a command that mints a secret and prints its entry once.

| Phase | Content | Needs |
|---|---|---|
| 0 | Remove the inherited id for all job kinds | R8 |
| 1 | Token file, auth, cookie binding, sign-in form, actor on job records, `cancelled_by` | R3, R6, R7 |
| 2 | `serve_token` in ledger and run records, schema bump, SDK first | R1, R5 |
| 3 | `approved_by` in status and UI; refuse unnamed HTTP approval | R2 |
| 4 | Shared non-loopback writes | R4 |

The issue is done after phase 3, with the UI part shown on loopback. Phase 4 is what makes it true on a shared network bind.

---

## Validation

Each test must fail with its change reverted.

- Two tokens, two approvals: the two rows name two people.
- A revoked or removed token gets `401` with no restart, with a bearer header and with its cookie.
- A token file inside the project root, with duplicate names, or unparseable: refused.
- A server started with `ROCKY_PRINCIPAL_ID=alice`: no job started by `bob` writes `alice`.
- A server with `ROCKY_PRINCIPAL=agent` and a `human` token: the row's class is `agent`.
- `--principal-id` and the environment cannot produce source `serve_token`.
- No gate result changes between a named and an unnamed approval (phase 1 and 2).
- The UI shows the ledger actor, not the server's git email, for an HTTP approval.
- The secret never appears in a log, a job record, the settings route or an error.

---

## Alternatives considered

| Alternative | Why not |
|---|---|
| A reverse proxy sends the user name in a header | Any caller that reaches the server directly can set the header. Needs a proxy-to-server secret. Possible later as a separate source. |
| Login with an identity provider (SSO) | Needs a session service and a public callback. The ruled scope is self-hosted, no tenancy, named tokens (2026-09-09). |
| Tokens in `rocky.toml` | A worker can write the project. |
| Each person runs their own `rocky serve` | No shared server, which is what the issue asks for. |
| The browser holds a signing key | Strongest. Depends on ADR-TRUST's identity root, which is not built. It is R1 option for later. |

---

## What this does not close

- A hostile local process (ADR-TRUST §3, #1491).
- Who the approver is when the approval is made in a terminal. That stays self-asserted until signed approvals.
- `min_approvers` counting files, not people (ADR-TRUST §2.2 rule 8).
- Warehouse-side identity. Jobs use the server's credentials.

---

## Open doubts

**Least confident:** how the server hands the name to the child (§3). Any channel a child reads, a local user can imitate. If a later gate reads `serve_token`, that is a forgery path. The alternative, the server writing the rows itself, splits the write from the work it records.

**Most important thing that may be missing:** whether anyone runs one shared writing server today. Without TLS and with one project per server, the first real use may be a team behind a proxy that already knows its users. A short answer from one operator would settle whether R4 and the proxy alternative deserve a different order.
