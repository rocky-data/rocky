# ADR-IDENTITY-WRITES — Per-person identity for writes on a shared server

**Status:** Accepted (2026-11-29). Rulings R1 to R11 are accepted as recommended. Phase 0 (R8) has shipped in [#2837](https://github.com/rocky-data/rocky/pull/2837). Phase 1 is built, with the removal of `X-Rocky-Principal` and the job's `principal` (R7, [#3119](https://github.com/rocky-data/rocky/issues/3119)); a job the scheduler started has `from_scheduler` instead. `rocky token new` mints a token ([#3121](https://github.com/rocky-data/rocky/issues/3121)). Phase 2 is built: the hand-off is one line on the job's stdin, read when a hidden flag says so. The class is not in that line. It stays in `ROCKY_PRINCIPAL`, which a process the job starts inherits, so an agent's job stays an agent's. `decision_ref`, the actors and the plan author are stored. Phase 3 is built: plan and product status and the UI show `approved_by`, and the server refuses an approval with no named token (R2). `GET /api/v1/meta` also reports `can_approve`, so the UI can disable its approve buttons before the server refuses; it decides nothing. No command shows the plan author yet. Phase 4 is built: R4 is lifted by `--tls-terminated` with `--allowed-host` and `--token-file`. The Helm chart mounts the token file ([#3120](https://github.com/rocky-data/rocky/issues/3120)). It passes `--tls-terminated` only with `serve.tlsTerminated` on ([#3189](https://github.com/rocky-data/rocky/pull/3189)); otherwise every live entry in a chart install must be `read-only`.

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

`rocky serve` holds one secret with one scope, `full` or `read-only` (`rocky-server/src/auth.rs::ServeToken`). The browser session cookie is a keyed hash of that one secret and scope (`rocky-server/src/ui_session.rs`). On a non-loopback bind with `--ui`, the token must be read-only (`rocky-cli/src/commands/serve.rs`). So a shared UI bound to the network cannot write today. (An SSH tunnel or port-forward to a loopback server can, because the server cannot see it.) With `--ui`, a loopback server named with `--allowed-host` or `--allowed-origin` (a proxy on the same host) is also refused `full` scope. A token-less loopback server without `--ui` accepts writes with no credential. The server terminates no TLS.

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
| Policy rows from apply, freeze, unfreeze and other jobs | `principal_ref` | Yes | No. `unnamed`. See below |

The UI shows the person behind an approval from the review marker (`engine/ui/src/review/PlanDetail.tsx::approverLine`). Over HTTP that is the server's git user, not the person who clicked.

### The server's principal id in child processes

The server's own `ROCKY_PRINCIPAL_ID` names whoever started it, not the caller.

- **HTTP jobs.** No job child inherits it (`rocky-cli/src/api.rs::job_subprocess_command`, shipped in #2837). Rows a job writes read `unnamed`. Before that change, only `approve` removed it.
- **Scheduled runs and webhook-triggered runs.** They still inherit it. `rocky-core/src/schedule/spawn.rs` removes neither variable, and a test pins that so a scheduled run is governed like a manual one (`the_child_is_a_bare_rocky_run_with_no_principal_of_its_own`, #1416). R9 keeps this.

The two variables differ. `ROCKY_PRINCIPAL` is the class, and `docs/src/content/docs/guides/embedding.md` tells operators to set it to `agent` on the server so agent rules fire. Removing it from other job kinds would loosen policy. So only `approve` removes it, and an HTTP approval is recorded as `human`.

### Writes the server accepts

`run`, `apply`, `approve`, `freeze`, `unfreeze`, `preview`, `promote`, `product_approve`, `compact` jobs; `POST /jobs/{id}/cancel`; `POST /compile`; the webhook trigger. `plan`, `test`, `ci`, `diff` and `lineage_diff` are also `POST`. A read-only token is refused all of them **except the webhook**, which skips the bearer check. It checks an HMAC secret only when one is configured: on loopback without `ROCKY_WEBHOOK_SECRET` it accepts unsigned requests. Cancel records no identity, and any `full` token may cancel any job. `rocky mcp --profile approver` also approves (`mcp-approver`, class `agent`); this design does not change it. That path is an agent approval without OIDC today, and stays outside this design.

---

## Decision

### 1. What a named token proves

```
 person ──token──▶ rocky serve ──"this is alice"──▶ rocky <verb> child ──▶ ledger
         HTTP       checks the digest               trusts what it is told
        └── proven ──┘        └──────── not proven: same host, same OS user ────────┘
```

It proves that a holder of alice's token sent the request. It does not prove that alice did. It does not stop the operator of the host, or any local process that can run `rocky` or write the state store, from writing a row that says `alice`. ADR-TRUST §3 already states this limit for the host.

A remote caller with a `full` token is not harmless either. It can run jobs with the server's warehouse credentials. Attribution is not warehouse authorization.

### 2. The token file

- One file, given by `--token-file` or `ROCKY_SERVE_TOKEN_FILE`. The server refuses a path inside the project root, because a worker can write there. It refuses a file, or a parent directory, that other local users can write. Writers must replace the file atomically.
- One entry per token: `token_id`, `name`, `class` (`human` or `agent`), `scope`, `digest`, `expires` (a time, or `never`) and `revoked` (`true` or `false`). All fields are required, so an entry cut off by a partial write fails to parse.
- `name` is the person. It follows the `PrincipalId` grammar. Reserved ids are refused. `token_id` is the credential. This lets one person rotate, or hold a laptop token and a script token.
- `token_id` and `digest` are unique across the file, or the whole file is refused. A `token_id` is never reused. A retired entry stays with `revoked = true`. The loader cannot detect a deleted entry, so the docs must say not to delete one.
- A `name` identifies one person for the life of the project. The loader cannot check this. It is an operator rule.
- The file stores a digest, never the secret. Secrets are 256 random bits, so a fast hash is enough. A prefix (`rocky_`) helps secret scanners. The server compares every entry in constant time.
- **Revocation needs no restart.** The server checks the resolved file on each authenticated request, not only through a file watcher. A Kubernetes secret volume updates by swapping a symlink, and a `subPath` mount never updates; the chart must not use `subPath`. A file that cannot be read or parsed refuses every named token (fail closed).
- `expires` is checked on every request, cookie requests included.
- The session cookie binds `token_id` and digest. Removing or revoking an entry ends its sessions on the next request. The cookie otherwise lives until restart. There is no logout.
- A named token signs in through the `POST /login` form only. `GET /login?t=` would put a personal secret in proxy logs and browser history.
- With a token file set: authentication is required on loopback too, no operator token is generated, and the webhook requires a secret (R3).
- The Helm chart mounts the file from `existingSecret`. It takes no secret value.

### 3. How the name reaches a record

- `PrincipalIdSource` gains `serve_token` (ADR-TRUST §1 names it).
- The server hands the name, `token_id` and class to each job child over a channel it creates for that child, such as an inherited pipe. The child reads it once and closes or removes it **before it starts any process**. Otherwise a hook, adapter or git call would inherit the name and could approve as that person.
- No HTTP job child inherits the server's `ROCKY_PRINCIPAL_ID` (done, #2837).
- `--principal-id` and `ROCKY_PRINCIPAL_ID` can never produce source `serve_token`. This stops mistakes, not a hostile local process (§1).
- **Class, for jobs other than approvals:** the stricter of the entry's class and the server's `ROCKY_PRINCIPAL`. A token can make a request `agent`. It can never make an agent server `human`. For an `agent` token, the server sets `ROCKY_PRINCIPAL=agent` on the job child. For a `human` token, it leaves the server's value as it is. This holds from phase 1, before the channel above exists.
- **Class, for `approve` and `product_approve`:** the approver is the token holder, so the entry's class counts and the server's class is ignored. (`approve` drops the server's class today. `product approve` records no class.) An `agent`-class token is refused (R11).
- The job record gets the authenticated `actor` and `token_id`. The unchecked `X-Rocky-Principal` label is removed (R7, done in #3119).
- Cancel records `cancelled_by` on the job record.
- The webhook and the scheduler are machine callers. Their rows never carry a token holder's name. They carry the server's own id label, if set (R9).

### 4. The approval ledger row

No new row and no new table. The row from `rocky review --approve` already carries `principal_ref`, class and channel. With a named token it carries `{id: "alice", source: serve_token}`, plus an optional `token_id` beside it.

**The marker must name its row.** One plan can have several approval rows: a retried `--approve` records another. Rows replicate and markers do not. So a row picked by `plan_id` can name someone who did not make the approval the gate reads. The marker therefore stores the key of the row written with it (`decision_ref`).

Other records:
- `ProductApprovalRecord` gains an optional `actor` and `token_id`. The table is local-only, so the name does not replicate. `product approve` writes no policy row today.
- The review marker keeps its git identity as a display field. The apply gate does not change.
- `RunRecord` gains an optional actor, so a run is traceable when no `[policy]` block writes a row (R5). Only `rocky run` writes run records. Promote and compact do not.
- `plan` records the author on `PersistedPlan` (ADR-TRUST §1), outside the `plan_id` digest. This lets a later self-approval check compare names.
- Optional fields are omitted when empty, so existing rows and `plan_id` values do not change.
- An HTTP approval still needs the server's git identity for the marker, as today.

### 5. What the UI shows

`review status` gains `approved_by` `{id, source, verified}`. It reads **only the row the marker names**, and only if that row's `plan_id` matches. This adds a state read to `review status`. No marker means no approver, whatever rows exist. If the named row is not readable here, the UI says the person is unknown. It never falls back to another row.

Product approvals show the record's `actor` in the same way (`engine/ui/src/governor/ProductApprove.tsx`).

When there is no named person, the UI says so. It shows the git identity, labelled as the server's only when the marker's source is `http_api`; otherwise it is the terminal user's. A marker without `decision_ref` (written before this change) shows the person as unknown.

`principal_id_verified` stays `false` for `serve_token` (R10).

### 6. No gate reads the name in the first phase

`serve_token` is recorded and shown. No policy rule, apply gate or `min_approvers` count reads the **name** until the signed form of a token approval is decided (the follow-up in R1). The reason is §1: a local process can write the same row. The token's **class** does reach the policy gates (§3).

---

## Rulings

Each one is a security or trust-boundary choice. All eleven are accepted as recommended (2026-11-29), so each takes its "On yes" column. "On no" records the option not taken. R8 has shipped (#2837).

| # | Question | Recommendation | On yes | On no |
|---|---|---|---|---|
| R1 | A token click signs nothing, but ADR-TRUST §2 refuses an unsigned approval. §1 lets a verified id reach a gate only through a signed record or OIDC, yet lists `serve_token` as enforceable. Keep token approvals as record-and-display only for now, and decide their signed form before ADR-TRUST's signed approvals ship? | Yes. | Phase 1 changes no gate on the name. A follow-up picks: (a) the server signs the record, naming the token holder. This conflicts with ADR-TRUST §3, where only the operator can make a human approval, so it needs an amendment. (b) Token approvals are a labelled weaker class a policy may accept. (c) UI approval is refused once signing is required. | Pick (a), (b) or (c) now. (a) also needs a server key and its custody. |
| R2 | An earlier ruling says a browser token approves only as a named person (2026-10-06). Today the loopback operator token approves as `unnamed`. Refuse `approve` and `product_approve` over HTTP without a named token, loopback included? | Yes. | A solo user needs a one-entry token file to approve in the browser. The terminal path is unchanged. A default changes. | Operator mode still approves as `unnamed`, and the 2026-10-06 ruling needs an exception. |
| R3 | When a token file is set, close every other way in, as one package: refuse `--token`, require auth on loopback, generate no operator token, require a webhook secret? | Yes, all four. `--token` with a token file is a start-up error. "No" to any one part: say which. | No write is accepted without a named token or a signed webhook. | A shared or anonymous path stays open, and its writes read as `unnamed`. |
| R4 | Through phase 3, refuse `full` named tokens on every non-loopback or fronted server, with or without `--ui`? (The single `--token` keeps its behaviour today.) | Yes. Later, lift it only with `--allowed-host` and an explicit flag stating that TLS is terminated in front. | Personal write secrets do not cross a path the server cannot secure. The issue is met for one operator on one host. Shared writes wait for phase 4. | Allow them from phase 1. An API-only server on the network may take `full` named tokens without TLS of its own. |
| R5 | Add the actor to `RunRecord` only, and no new replicated record for any other request? | Yes. No new ledger table. | `rocky run` and apply-runs are traceable on other pods. Promote, compact, cancel and compile name a person only through a policy row or the local job record. | A new replicated record for every mutating request. |
| R6 | Keep two scopes, `full` and `read-only`? | Yes for now. | Anyone who may approve may also run and apply. | Add an `approve` scope and keep a per-route table. |
| R7 | Remove the unchecked `X-Rocky-Principal` header before 2.0? | Yes. | One identity field. Embedders that send it lose the label. API change. | Keep it, shown apart from `actor` and labelled unverified. |
| R8 | Remove the inherited `ROCKY_PRINCIPAL_ID` from all HTTP job children now, ahead of named tokens? | Yes. | Those rows read `unnamed`. A server that set the id to label its jobs loses the label. The embedding guide changes. | The wrong name stays until phase 2. |
| R9 | Leave scheduled and webhook-triggered runs inheriting the server's `ROCKY_PRINCIPAL_ID`, as #1416 pins? | Yes. There the id is the operator's own label for the server's machine work, not a claim about a person. | No change to the spawner. The docs say what the id means on these rows. | Remove the id from the spawner and revise the #1416 test. |
| R10 | Keep `principal_id_verified: false` for `serve_token` until signing ships, showing the source as the evidence? | Yes. A local process can write the same row, and ADR-TRUST lets a gate read a verified id. This departs from ADR-TRUST's source table, which marks `serve_token` verified. | The flag keeps meaning "proof a gate may rely on". The UI says "checked by the server". | `true` for `serve_token`, with the docs stating that it means only "the server checked a token". |
| R11 | Refuse HTTP `approve` and `product_approve` from an `agent`-class token? | Yes. An agent approval needs OIDC (2026-10-04). | Only `human`-class tokens approve in the browser. | Record the approval with class `agent`. |

Not ruled here, and unchanged: ADR-TRUST's signed approvals, key custody, break-glass and CI OIDC.

**Not chosen: ruling the feature out.** The issue allows it. The honest alternative was: the shared UI stays read-only, approvals happen in a terminal or CI, and the docs say the server cannot name people. The embedding guide already points to a proxy for per-user identity.

---

## Footprint and phases

- **State schema:** the new `PrincipalIdSource` variant needs a bump (its doc comment says so). Remote ledger keys are qualified by schema version, so during a rolling upgrade old and new pods do not see each other's new rows. An older binary reading a new row sees no `principal_ref`.
- **Generated surfaces:** `principal_id_source` is a generated enum. Widening it broke a released SDK before. The regenerated SDK is released **before** the engine release that emits the value. `just codegen`, `just regen-fixtures`, OpenAPI, TypeScript, Pydantic.
- **New CLI surface:** `--token-file`, and a command that mints a secret and prints its entry once.

| Phase | Content | Needs |
|---|---|---|
| 0 | Remove the inherited id from HTTP job children; fix the embedding guide. **Shipped (#2837).** | R8, R9 |
| 1 | Token file, auth, cookie binding, sign-in form, actor on job records, `cancelled_by`, **the class rules of §3 (including `ROCKY_PRINCIPAL=agent` on the child of an `agent` token) and the refusal of `agent` approvals** | R3, R4, R6, R7, R11 |
| 2 | The child hand-off channel; `serve_token` in ledger, product-approval and run records; `PersistedPlan` author; `decision_ref` in the marker; SDK first, then schema bump | R1, R5, R10 |
| 3 | `approved_by` in plan and product status and UI; refuse unnamed HTTP approval | R2 |
| 4 | Shared writes on a fronted or non-loopback server: `--tls-terminated` (see below) | R4 lifted |

**How phase 4 lifts R4.** `--tls-terminated` is the operator's statement that a proxy terminates TLS in front and that nothing else on the network reaches the port. The server cannot check it, so it is a flag with no variable and no default. It is refused without `--token-file`, and without an `--allowed-host` that names something other than loopback; `--allowed-origin` does not replace that name. With it:

- A `full` entry is accepted on any bind. A shared `--token` gains nothing.
- The `Host` guard runs on a non-loopback bind without `--ui` too. Otherwise nothing would check the name the flag requires.
- The session cookie is always `Secure`, even if the proxy sends no `X-Forwarded-Proto`.
- A sign-in, or a write with the cookie, from an `http` page is refused, except from a loopback origin (a port-forward).

A bearer request sent straight to the port in clear text is not detected.

The class rules ship with the first release that reads `class`. Token class never exists unenforced.

**What "done" means.** Phase 3 meets the issue's tests for an operator on one host. A *shared* server, which is the issue's title, needs phase 4. The issue stays open until then, or the maintainer narrows it.

---

## Validation

Each test must fail with its change reverted.

- Two tokens, two approvals: the two rows name two people.
- A revoked, removed or expired token gets `401` with no restart, with a bearer header and with its cookie. Covered for an atomic rename and a symlink swap.
- A rotated token (new `token_id`, same name) works, and rows tell the two apart.
- A token file inside the project root, writable by others, with a duplicate `token_id` or digest, or unparseable: refused.
- With a token file: `--token` is a start-up error; a request with no token is refused; no token is generated; an unsigned webhook is refused; `GET /login?t=` refuses a named token.
- A server started with `ROCKY_PRINCIPAL_ID=alice`: no HTTP job started by `bob` writes `alice`. (#2837 tests the unnamed case.)
- A server with no `ROCKY_PRINCIPAL` and an `agent` token: an `apply` job's row has class `agent`.
- A server with `ROCKY_PRINCIPAL=agent` and a `human` token: an `apply` row has class `agent`; an approval row has class `human`.
- An `agent` token cannot approve.
- A process started by a job child does not inherit the hand-off channel, and cannot write a `serve_token` row through `--principal-id`, the environment or that channel.
- `--principal-id` and the environment cannot produce source `serve_token`.
- Same class, named or unnamed: the same gate result.
- Two approval rows for one plan: status names the one the marker names. A row with no marker, or a marker with no `decision_ref`: status names nobody.
- A named `run` job writes the actor on its `RunRecord`.
- Cancel by `bob` writes `cancelled_by: bob` on the job record.
- A truncated token file is refused.
- The UI shows that person for a plan approval and for a product approval, not the server's git email.
- `--tls-terminated` with a named proxy: a `full` entry starts on loopback and non-loopback, with and without `--ui`. Without the proxy's name, or without a token file: refused.
- Through a proxy: a sign-in and a cookie write with the proxy's `Host` and an `https` origin name the person. Another `Host` gets `421`. An `http` page gets `403`.
- The secret never appears in a log, a job record, the settings route or an error.

---

## Alternatives considered

| Alternative | Why not |
|---|---|
| A reverse proxy sends the user name in a header | Any caller that reaches the server directly can set the header. Needs a proxy-to-server secret. Possible later as a separate source. |
| Login with an identity provider (SSO) | Needs a session service and a public callback. The ruled scope is self-hosted, no tenancy, named tokens (2026-09-09). |
| Tokens in `rocky.toml` | A worker can write the project. |
| Each person runs their own `rocky serve` | No shared server, which is what the issue asks for. |
| The browser holds a signing key | Strongest. Depends on ADR-TRUST's identity root, which is not built. A later option under R1. |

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
