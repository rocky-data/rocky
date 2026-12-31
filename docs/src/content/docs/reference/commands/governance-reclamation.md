---
title: Governance & Reclamation Commands
description: Agent policy checks, the decision-ledger audit trail, review gating, the governor's brief, backfill recovery, and storage reclamation and restore
sidebar:
  order: 6
---

These commands govern what an agent, or a person, may change. They also record what was decided and reclaim storage.

One rule runs through all of them: the review gate. Every mutating plan on this page needs an approval marker before `rocky apply` will execute it. `rocky review <plan-id> --approve` writes that marker. The read-only commands write nothing at all.

For the concepts behind the policy plane and the agent authoring loop, see [Operating Rocky with agents](/concepts/operating-rocky-with-agents/).

---

## `rocky gc`

Inventory Rocky-managed, content-addressed artifacts whose recorded recipe makes them reclamation candidates, and plan their eviction.

```bash
# Read-only inventory: what is derivable, and why (or why not)
rocky gc --derivable --dry-run

# Write a review-gated reclamation plan (never deletes directly)
rocky gc --derivable
```

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--derivable` | `bool` | `false` | Restrict to the derivability inventory / plan (the only mode today). |
| `--dry-run` | `bool` | `false` | Emit the read-only inventory instead of writing a plan. |
| `--min-age-days <DAYS>` | `int` | `7` | Minimum written-age an artifact must reach to pass the age check. Measures build time, not read recency. |

### The six derivability checks

An artifact is *derivable* only when all six checks pass.

1. Its recipe identity was recorded, with a strong input closure, in a shape `rocky restore` can rebuild: content-addressed, with no partition columns and no recorded upstreams. A partitioned artifact, or one built from other tables (a multi-input recipe), is not evicted yet, because `rocky restore` cannot rebuild it. gc and restore run the same check, so the two cannot disagree.
2. The recipe's provenance records this artifact's exact output hash. The recipe must be bound to these specific bytes, not to a sibling output and not to a re-materialization at a new hash.
3. The ledger's replay-check verdict says the artifact is replayable and deterministic.
4. Nothing references it.
5. Policy allows reclamation.
6. It is past the age threshold.

Every check fails closed. Any doubt keeps the artifact.

### Review gating and what eviction means

A `gc` plan is **unconditionally review-gated**: `rocky apply <plan-id>` refuses it until `rocky review <plan-id> --approve` records a sign-off, and at apply time every eviction is re-verified against the live ledger. An entry that is no longer derivable (for example, a new reference appeared since plan time) is refused, with the failing checks reported.

A `gc` plan is gated as an `agent` whoever applies it, so a `deny` or `require_review` rule scoped to `agent` and `gc` also applies to an interactive `rocky gc`. This keeps an unattended gc (a cron job or a daemon with no `ROCKY_PRINCIPAL`) under the same rules.

Eviction is ledger-only: a durable restore tombstone is written and the ledger row retired in one transaction. No physical byte-delete follows. Reclaiming the bytes safely needs a protocol-aware VACUUM (retention windows plus TOCTOU-safe deletion against concurrent re-adds), which is future work, so `[gc] physical_delete = true` is a hard error rather than a silent no-op.

### What restore can and cannot undo

**Treat eviction as removal with a recorded rebuild path, not as a reversible operation.** The rebuild path may not work for every artifact.

`rocky restore` rebuilds an evicted artifact from the recipe its tombstone references. It refuses unless the recomputed content hash matches the tombstoned one.

Restore covers the same set gc evicts, or more. Restore attempts a rebuild only for a recipe that is non-partitioned, content-addressed, and reads no recorded upstream. A partitioned recipe or one with any recorded upstream is refused outright, because partitioned restore and multi-input DAG re-derivation are later phases. gc calls the same check before it marks an artifact derivable, so it does not evict such an artifact until restore can rebuild it.

Even a supported recipe can refuse. Any of these stops it:

- a missing provenance binding,
- canonical IR that will not deserialize,
- an unreachable object store or table state,
- a hash that no longer reproduces,
- a path outside the storage prefix,
- a lost race on ledger reinstatement.

Re-running the pipeline is not a substitute. A re-run recomputes from the current upstreams and need not reproduce the evicted bytes.

`rocky gc` applies to the content-addressed write path only.

---

## `rocky restore`

Write a review-gated plan to rebuild an artifact that `rocky gc` evicted. Restore never writes bytes directly.

```bash
rocky restore <target>
rocky review <plan-id> --approve
rocky apply <plan-id>
```

### Arguments

| Argument | Type | Default | Description |
|----------|------|---------|-------------|
| `target` | `string` | **(required)** | The artifact: a model name, `model@<recipe-hash-prefix>`, or a content-hash prefix of at least 8 hex characters. An ambiguous target is refused, with the matching candidates listed. |

The plan is review-gated even for a person. At apply time, Rocky rebuilds the artifact from the recipe its tombstone references. It checks that the recomputed blake3 hash equals the tombstoned hash before any write becomes visible. Then it writes the bytes at the tombstoned path, never over mismatched bytes, and reinstates the ledger row.

See [What restore can and cannot undo](#what-restore-can-and-cannot-undo) for every case that refuses.

---

## `rocky backfill`

Compose a scoped recovery plan: which models to re-run, in what order, over what partition window, at what estimated cost.

```bash
# Recover the window a contained (partial-failure) run left behind
rocky backfill --from-last-run

# Rebuild one model and its downstream closure over a window
rocky backfill --model fct_orders --from 2026-07-01 --to 2026-07-07
```

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--model <NAME>` | `string` (repeatable) | | A model to rebuild. Its downstream lineage closure is included. |
| `--from-last-run` | `bool` | `false` | Seed the backfill from the previous run's failed models. Conflicts with `--model`. |
| `--from <KEY>` / `--to <KEY>` | `string` | | Partition-window bounds applied to partitioned models. Each requires the other. |
| `--no-downstream` | `bool` | `false` | Rebuild only the named/seed models, not their downstream closure. |
| `--models <DIR>` | `path` | `models` | Models directory to compose the backfill against. |

The closure also includes a model that may read one of its tables, when Rocky cannot tell which table the read reaches. An example is `FROM "orders"` beside `WITH orders AS (…)` on Snowflake.

A backfill re-runs **existing** recipes over a scoped window — it never rewrites SQL. The plan is **always review-gated, regardless of policy**: a backfill can hide blast radius behind a routine-looking recovery, so it always requires `rocky review <plan-id> --approve` before `rocky apply`. Once approved, execution reuses the standard run path (classified retry and failure containment included).

---

## `rocky policy`

The agent-authority policy plane. A `[policy]` rule in `rocky.toml` resolves a `(principal, capability, scope)` triple to one of three effects: `allow`, `require_review`, or `deny`. Rocky enforces the resolved effect at the mutating [seams](/reference/glossary/#seam). The seams are `rocky apply`, branch promote, the MCP write tools, an agent's `rocky run` (the `run` capability), and drift auto-apply. Drift auto-apply runs in `rocky run` when `auto_apply_additive_drift` is on. For an agent's `rocky run`, `require_review` and `deny` both refuse the run, because a one-step run has no plan to review. With no `[policy]` block, behaviour is unchanged.

```bash
rocky policy check --principal agent --capability apply --model fct_orders
rocky policy test
rocky policy show
rocky policy freeze --principal agent --scope 'model=fct_*'
rocky policy unfreeze --principal agent --scope 'model=fct_*'
```

| Subcommand | What it does |
|---|---|
| `check` | Explain the effect the policy plane resolves for a `(principal, capability, model)` triple: the verdict, the winning rule, and the reason. Read-only. |
| `test` | Run the project's `[[policy.tests]]` scenario assertions through the real evaluator; exits non-zero if any resolved effect differs from its expectation, so a policy edit cannot silently open a hole in CI. |
| `show` | The policy plane as it stands: the rules in file order with their position as `id` (the `matched_rule` that `check` reports), each rule's scope and its `verify_after` checks, the default agent effect, each rule's `autonomy_budget.used` (the verify-after failures it burned inside its window), and the freezes in force that the read could see. Read-only. A source that exists but cannot be read is an error, never an empty list. `freeze_sources` says how each source was read. Read it before you treat the freeze list as complete: the two cases below say when it is not. |
| `freeze` | The kill switch. Records a freeze decision in the decision ledger; at the enforcement seam an active freeze forces `deny` for the matched `(principal, scope)`. No config file is rewritten, and freezing is always allowed. Omitting `--principal` freezes both principals; omitting `--scope` freezes every model. |
| `unfreeze` | Lift a matching freeze by recording a superseding decision. Pass the same `--principal` / `--scope` used to freeze. |

### Flags

| Subcommand | Flag | Type | Default | Description |
|---|---|---|---|---|
| `check` | `--principal <P>` | `human` \| `agent` | **(required)** | The principal attempting the action. |
| `check` | `--capability <C>` | see below | **(required)** | The capability attempted. |
| `check` | `--model <NAME>` | `string` | **(required)** | The target model. |
| `check` | `--models <DIR>` | `path` | `models` | Models directory to compile for the model's attributes. |
| `freeze`, `unfreeze` | `--principal <P>` | `human` \| `agent` | both | The principal to freeze or unfreeze. |
| `freeze`, `unfreeze` | `--scope <SCOPE>` | `string` | `any` | `any`, `layer=<n>`, `model=<glob>`, `classification=<v>` or `tag=<key>[=<value>]`. `unfreeze` must match the freeze's scope. |
| `freeze`, `unfreeze` | `--reason <TEXT>` | `string` | a generated description | Reason recorded on the ledger row and the durable marker. |

The capabilities are `read`, `propose`, `apply`, `promote`, `backfill`, `gc`, `restore`, `retry`, `run`, `quarantine`, `schema_change.additive`, `schema_change.breaking` and `value_change`. `check --capability`, a `[[policy.rules]]` rule and a `[[policy.tests]]` scenario accept all of them. `test` and `show` take no flags.

`check --capability run` answers for an agent's `rocky run` of one model, without `--branch`, in a project with a `[policy]` block. Two cases differ from what the run gate does. A project with no `[policy]` block reports the default posture, but `rocky run` is not gated there. A `rocky run --branch` waives the default posture, so only an explicit `run` rule decides it, and `check` does not model that. The run gate also decides replication tables and model-less writes, which `check` cannot name.

Policy can only tighten at runtime: freeze and the autonomy-budget degradation move effects toward `require_review` / `deny`, never toward `allow`.

`show` reports two things rather than hiding them:

- **No `[policy]` block means nothing is in force.** The enforcement gate answers `NotConfigured` before it reads a freeze source, so a freeze recorded earlier enforces nothing until a `[policy]` block exists. `show` reads no source and reports both as `not_consulted`.
- **On a remote `[state]` backend the ledger is read from the local mirror.** A governed apply downloads the authoritative remote ledger before it gates, and that download replaces the local ledger file. `show` is read-only and does not do it. It reports `freeze_sources.ledger` as `local_mirror`, so a freeze recorded by another pod can be missing from the list while an apply still denies on it. For the same reason `autonomy_budget.used` is left out, because a stale or missing mirror would show a count that is too low. A command that downloads remote state first, such as `rocky run` or a governed apply, refreshes the mirror. No separate command only pulls it.

Durable freeze markers are read wherever the `[state]` backend has an object tier, whatever `freeze_marker_writes` says. That flag gates writes only, and a marker written while it was on stays enforced after it is turned off.

`rocky serve` answers `rocky policy show --output json` byte for byte at `GET /api/v1/policy`.

---

## `rocky brief`

The governor's estate digest: what happened over the window and what needs a human.

```bash
rocky brief                 # since the last digest (advances the stored cursor)
rocky brief --since 24h
rocky brief --since 7d --output json
```

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--since <WINDOW>` | `last` \| `24h` \| `7d` | `last` | The window. `last` reads since the previous `--since last` digest and advances that stored cursor. |

Read-only, apart from that cursor. Rocky composes the brief from typed queries over the state store and the decision ledger. The digest covers:

- decisions awaiting review, ranked;
- agent activity by principal. The counts are policy evaluations only. Freeze, unfreeze, and post-apply verification rows are listed with their `kind` but not counted, so a freeze never shows as a deny;
- runs, drift, freshness, quality, and cost;
- the resident scheduler's posture: paused pipelines, consecutive-failure streaks, scheduler-spawned runs in the window, and the incident-bundle spool.

Every event line cites a `run_id`, a `plan_id`, or a `decision_ref`. The scheduler's posture lines carry pipeline names and counts. Its incident line carries the newest bundle's project-relative path.

A section whose signal is not recorded reports `unavailable` rather than a false all-clear. The default output is a Markdown digest ready to paste into Slack or an email. `--output json` is the machine surface.

`rocky serve` answers the same JSON at `GET /api/v1/brief?since=last|24h|7d`, except `generated_at` and `since_timestamp`. The route never advances the cursor, so `since=last` reads it as it stands, and the route's default is `7d`.

---

## `rocky audit`

The policy-decision ledger and the custody chain behind any subject.

```bash
rocky audit                                  # every recorded policy decision, oldest first
rocky audit --for fct_orders                 # custody chain for a table, run_id, or plan_id
rocky audit --scorecard --by principal --window 30d
rocky audit --actor alice --since 2026-10-01 # what one actor did since a date
rocky audit --actor unrecorded               # rows written before principal ids existed
```

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--for <SUBJECT>` | `string` | | Drill into the custody chain for a model/table name, a `run_id`, or a `plan_id`: who proposed, what policy decided, what the plan changed, which runs materialized it, what verification found, and the downstream blast radius. |
| `--scorecard` | `bool` | `false` | Aggregate the ledger into acceptance / denial / escalation rates instead of listing decisions. |
| `--by <DIM>` | `principal` \| `rule` \| `scope` | `principal` | Scorecard grouping dimension. Requires `--scorecard`. |
| `--window <W>` | `string` | `all` | Scorecard window, e.g. `30d` or `12h`. Requires `--scorecard`. |
| `--product <NAME>` | `string` | | List only the decisions about one product: the rows whose model is the product's output model (`product.output.model`, default the product name), read from `products/<NAME>.toml`. Conflicts with `--for` and `--scorecard`. |
| `--actor <ID>` | `string` | | List only the decisions one actor made: the rows whose principal id is `<ID>`. `unrecorded` lists the rows with no id. Composes with `--product` and `--since`. Conflicts with `--for` and `--scorecard`. Reads no environment variable. |
| `--since <WHEN>` | `string` | | List only the decisions recorded at or after `<WHEN>`. Accepts `YYYY-MM-DD` (00:00 UTC), an RFC 3339 timestamp with an offset (Rocky converts it to UTC), or a `<N>d` / `<N>h` duration back from now. A future time lists nothing. Conflicts with `--for` and `--scorecard`. |
| `--models <DIR>` | `path` | `models` | Models directory used to compute the downstream blast radius for `--for`. |

Read-only. Only mutating enforcement seams record decisions — reads are never logged — so the ledger is the audit trail of governed mutations. A signal the ledger does not persist is reported as *not recorded* rather than inferred, and the scorecard is wired to no automatic policy change.

### Principal ids

Each decision records two things about the actor. The class (`human` or `agent`) is what the policy gates enforce. The principal id is a name for who acted. Set it with the global `--principal-id` flag or `ROCKY_PRINCIPAL_ID`. When neither is set, the id is `unnamed`. A job submitted to `rocky serve` over HTTP does not inherit the server's `ROCKY_PRINCIPAL_ID`. Its rows name the holder of the [named token](/guides/embedding/#named-tokens) that submitted it, or read `unnamed` when there is none. The text output shows both as `class(id)`, for example `agent(mcp-worker)`.

Each JSON entry carries `kind`: `evaluation` for a policy decision, or `verify_after_custody`, `freeze`, `unfreeze` or `approval`. Only `evaluation` rows count in the scorecard and in the brief's counts. An `approval` row comes from `rocky review --approve`. Its `effect` is `allow` as a sign-off, not a policy verdict, and `approval_channel` names the channel (`cli` or `http_api`). The text output prints a row that is not an evaluation by its kind, for example `approval (cli) [effect allow]`.

Each JSON entry also carries `principal_id`, `principal_id_source` (`flag`, `env`, `mcp_profile`, `default` or `serve_token`) and `principal_id_verified`. With `serve_token`, `rocky serve` checked a named token, and `principal_token_id` says which of the person's tokens it was. Every other id is self-asserted. `principal_id_verified` is always `false`: a process on the server's host can write a `serve_token` row too. A row written before ids existed has `principal_id: null`, and the text output shows `unrecorded`. An `--actor <ID>` filter cannot match those rows. The output counts them in `unattributed_skipped`, and the text output prints a note.

`rocky serve` answers the same data over HTTP:

- the ledger at `GET /api/v1/audit`, byte for byte. The route takes `product=<name>`, `actor=<id>` and `since=<when>`, which filter as the CLI flags do. A malformed `actor` or `since` is a `400`.
- the scorecard at `GET /api/v1/audit/scorecard?by=<dim>&window=<w>`, byte for byte except `window_start` for a duration window.
- the custody chain at `GET /api/v1/custody/{subject}`, byte for byte.

---

## `rocky review`

The human sign-off that unblocks a gated plan.

```bash
rocky review --queue                 # pending escalations, ranked, each with its approve command
rocky review <plan-id>               # dry-run review: diff + breaking-change findings
rocky review <plan-id> --approve     # record the sign-off that unblocks rocky apply
rocky review <plan-id> --status      # typed, read-only: is the sign-off marker in place?
```

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--queue` | `bool` | `false` | List pending `require_review` escalations, ranked by blast radius, change class, and staleness. |
| `--base <REF>` | `string` | `HEAD` | Git ref to diff the working-tree models against. |
| `--approve` | `bool` | `false` | Record an approval row in the policy-decision ledger, then the sign-off marker. Without it, the review is a dry run. |
| `--status` | `bool` | `false` | Report the plan's review state without changing it: whether a well-formed marker naming the plan exists, who approved it and when, and the plan's product binding. Conflicts with `--approve` and `--queue`. |
| `--models <DIR>` | `path` | `models` | Models directory used to rank the queue by downstream blast radius. |

`rocky apply` refuses an AI-authored, policy-escalated, `gc`, `backfill`, or `restore` plan until a review marker exists for it. `--approve` does two things, in this order:

1. It records one approval row in the policy-decision ledger that `rocky audit` reads. The row goes to the `[state]` backend: the local state file, or the shared remote state. A remote write uses the same fail-closed seam as `rocky policy freeze`: download, record, upload, and under `concurrency_control = "cas"` a replay on a conflict. If the row cannot be recorded, no marker is written and the plan stays blocked.
2. It writes the review marker that `rocky apply` checks.

```
rocky review <plan-id> --approve
  ledger row ── fails ──▶ error, no marker, apply stays blocked
      │
   recorded
      ▼
  marker ── fails ──▶ error names the row: "approval recorded as <decision_ref>"
      │
   written ──▶ rocky apply <plan-id> runs on this machine
```

The marker is a local file, so it unblocks `rocky apply` on this machine only. The ledger row is visible to every reader of the shared ledger. If the marker write fails after the row is recorded, run `--approve` again. That records a second row.

The row names the approver by principal id (`--principal-id` or `ROCKY_PRINCIPAL_ID`, else `unnamed`) and class (`human` or `agent`). It also names the channel: `cli` for a terminal and for `rocky mcp`, and `http_api` for an approval from `rocky serve`. An approval from `rocky serve`, the browser UI included, records `human` and the holder of the [named token](/guides/embedding/#named-tokens) that sent it. The server refuses an approval with no named token. The server's `ROCKY_PRINCIPAL_ID` and `ROCKY_PRINCIPAL` name the operator who started it, not the caller, so the approve job drops them. The approver's git email stays in the local marker only. The marker also stores the row's ledger key, because one plan can have several approval rows. `--output json` gives the row's ledger key in `decision_ref`.

For a `gc`, `restore`, `compact` or `archive` plan, `--approve` reads `rocky.toml` to find the `[state]` backend. With no `rocky.toml`, the row goes to the local state file. A `rocky.toml` that is present but does not load refuses the approval, with no row and no marker. A dry run of these plans reads no config.

The marker must do more than exist. Apply parses it and checks that it names the exact plan; a truncated marker, or one copied from another plan, is refused with its own distinct error. The marker is written atomically (staged, then renamed), so a crash mid-approval leaves no marker at all. `--status` reads the same oracle and reports it as typed JSON — a tool that polls for approval should use it instead of probing the marker file.

`--status` names the person in `approved_by`:

| `approved_by` | Meaning |
|---|---|
| `source: "serve_token"` | `rocky serve` checked this person's named token. |
| `source: "flag"` or `"env"` | The caller gave this name. Nobody checked it. |
| `source: "mcp_profile"` | An MCP server approved. |
| `id: "unnamed"`, `source: "default"` | The approval was recorded and nobody was named. |
| absent | The approver is unknown: the marker points to no row (an older release wrote it), or the row cannot be read in the local state file. |

It is read only from the row the marker points to, never from another approval of the same plan. It does not change `reviewed`, and no gate reads it. `verified` is always `false` until approvals are signed. `approver` is the git identity in the marker. For an approval from `rocky serve`, that is the server's git user, not the approver.
