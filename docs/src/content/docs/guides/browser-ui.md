---
title: The Browser UI
description: "What rocky serve --ui shows: thirteen areas in a sidebar, nine of which open a screen today. How to open it, operator mode, and what it can and cannot do."
sidebar:
  order: 3
---

`rocky serve --ui` serves a browser UI for one project. It shows the project's models and runs, the changes waiting for approval, and the policy decisions and product history the engine recorded. On your own machine, the UI can also make changes (see [Operator mode](#operator-mode)). Every value on the page comes from a typed `/api/v1` payload. Most are the same payloads the CLI prints with `--output json`.

![A tour of the Rocky browser UI: the Project screen with its lineage, the changes waiting for approval, an agent's breaking change that needs approval, the Inbox, a model's trace, and a data product's delivery and cost](/demo-ui-tour.gif)

The UI ships inside the release binaries and the container image. A sidebar lists thirteen areas in four groups, each under a small uppercase heading. Eleven open a screen today:

```
  WORK
    Inbox            what waits for you now
    Changes          changes that need approval, one change in full
  DATA
    Project          models, their lineage and runs
    Catalog          every model and source, with columns and lineage
    Runs             the newest 50 runs, one run in full
    Scheduler        what runs on its own, and what needs you
    Quality          test results runs recorded, and freshness
    Data products    each data product, and its history
  GOVERN
    Oversight        agent activity, compliance, trace, audit log
    Policies         the policy rules and what they allow
  SYSTEM
    Settings         how the server runs, health checks, packages, hooks
```

The other two are not links. See [Areas without a screen](#areas-without-a-screen). On a screen narrower than 1024 pixels the sidebar folds behind an **Areas** button.

## Open the UI

On your own machine, start the server from the project directory:

```bash
rocky serve --ui
```

The server prints one address:

```
Rocky UI: http://127.0.0.1:8080/login?t=<secret>
```

Open that address, or add `--open` to open it in your default browser. The link signs you in. See [Sign-in and the session cookie](#sign-in-and-the-session-cookie).

With no token configured on a loopback host (`127.0.0.1`, `::1` or `localhost`), the server generates a per-process token and prints a note on stderr. It works until the server stops. Each start makes a new one, so an old address stops working after a restart. On any other host, `--ui` refuses to start without `--token` and `--read-only` (or `--token-scope read-only`).

The generated token has full scope. This is [operator mode](#operator-mode). For a view-only UI, add `--read-only`:

```bash
rocky serve --ui --read-only
rocky serve --ui --token "$(openssl rand -hex 16)" --read-only   # a chosen token survives restarts
```

The address also goes to stdout, so it lands in a terminal log, `docker logs`, a service journal and browser history. On a shared host, an ssh port-forward, a devcontainer, a Codespace or behind a proxy, choose the token yourself and use `--read-only`.

### Sign-in and the session cookie

The token travels in the query of one request, `GET /login?t=<token>`. The server checks it in constant time. On a match it answers `303` to `/ui/` and sets a session cookie, `rocky_ui_<tag>` (the tag differs per server; `HttpOnly`, `SameSite=Strict`, a session cookie; `Secure` when a TLS proxy sends `X-Forwarded-Proto: https`). The cookie holds a keyed hash of the token, with a key that is new for each server process, so a restart ends every session. The page never holds the token.

The server logs no request URIs and never echoes the token. The `/login` answers send `Cache-Control: no-store` and `Referrer-Policy: no-referrer`. A reverse proxy may log the query string of `/login`: configure it not to, or rotate the token.

A cookie session can also write, but only from the page. A write must carry an `Origin` that names this server exactly (or an `--allowed-origin` entry) and the header `X-Rocky-UI: 1`, or the answer is `403 ui_write_not_from_ui`. A read-only token stays read-only in a cookie session. Scripts and embedders keep using `Authorization: Bearer <token>`.

**With a [token file](/guides/embedding/#named-tokens)**, the server prints `http://<host>:<port>/login` with no token in it. Each person opens that page and pastes their own token. The server does not accept a personal token in a link, because links stay in logs and browser history. The page can make changes when that person's token has scope `full`. Revoking the token ends its sessions at the next request.

If the link is stale or wrong, `/login` answers `401` with a page that has a field for the token. Without a session, `/ui/` shows **Session expired**. Open the newest `Rocky UI:` link from the console.

To run the UI somewhere other than your own machine, use the [container image](/guides/run-the-image/) or the [Helm chart](/guides/kubernetes/). The chart serves the UI by default.

## Inbox

The sidebar shows a badge on Inbox when something waits on you, and on Changes when approval decisions wait. The Inbox badge counts what the **Waiting on you** card lists: approval decisions plus runs that need attention. The Changes badge counts decisions only. The page reads both again on each navigation, and every 30 seconds while the tab is visible. No badge means nothing waits, or a count could not be read (for example, while a run holds the state store). If the digest could not read the runs, the Inbox shows no badge, because it cannot vouch for a total. Open the Inbox to see which part is missing.

The page shows the digest that `rocky brief` prints, for a window you pick (7 days by default). The UI and the CLI use different words: the Inbox is `rocky brief` (it prints "Needs you"), an approval request is an escalation, and an action is a capability. A summary line comes first: decisions waiting, how the runs went, and whether a change freeze or degraded rule is in force. Cards follow. The first lists each change that waits for approval as a row with a **Review change** button. The others are agent activity (with a bar of allowed, needed approval and blocked), runs, agent limits (degraded rules and active change freezes), cost, drift, freshness, quality and the scheduler.

The **Recent runs** card sits below **Waiting on you**. It reads `GET /api/v1/runs`, which returns the newest 50 runs, so it does not use the window you picked. Three tiles count the runs that succeeded, partly failed and failed. Each tile says its window, such as "of the last 50 runs". A skipped tile appears only when some run was skipped.

Below the tiles is one lane per pipeline, with one cell per run, oldest on the left. Green is succeeded, amber is partly failed, red is failed and grey is skipped. Click a cell to open that run's custody chain. Runs that recorded no pipeline (a model-only run, for example) share one lane. **Health by pipeline** shows each pipeline's newest run, one square per model, and names any model that did not succeed.

The page reads the runs once when it opens, and again when you press **Refresh**. It does not poll them, because the route locks the state file for a moment. If the read fails, each tile shows a grey `-`.

![The Inbox: a badge of 1 on Inbox and on Changes, a summary line saying one change waits and two runs succeeded, one change for revenue_daily with a Review change button, and a Recent runs card with two succeeded, no partly failed and no failed runs, and the health of the newest run](/ui-governor-brief.png)

A card says so when its data was not available. A signal the engine could not read shows as a grey `-`, and hovering it gives the reason. It is never shown as zero. A part with nothing in the window says so in its own words, such as "no runs in the window".

## Project

The printed address opens Project, even though Inbox is first in the sidebar. It shows the project as the engine compiled it. The strip at the top names the config file, the pipelines and adapters, the compiled models with their diagnostics, and the newest run.

![The Project screen for the playground project: a project strip with one transformation pipeline, one DuckDB adapter and three compiled models, the newest run, Plan a change (disabled, because the project has no replication pipeline), Run, Test, CI and Refresh buttons, and the lineage of raw_orders, customer_orders and revenue_summary](/ui-estate.png)

Below the strip, the Lineage panel draws every model and the edges between them. Click a model to open its columns (with types, where the compiler inferred them) and its compiled SQL. The server caps the SQL at 256 KiB and says so when it cuts it. Further down are the recent runs and the queued triggers: webhook calls waiting in the spool that the scheduler has not picked up yet. If the server cannot read the spool, the panel shows that error instead of a count. The pipelines that declare a `[schedule]` are on [Scheduler](#scheduler).

An open model also has a **Rebuild check**. It picks the newest run in the runs list that executed the model, reads `GET /api/v1/runs/<run>/replay-check?model=<name>` once, and says whether the recording of that run alone can rebuild the table: a verdict sentence, a Why table (program recorded, program readable by this engine, inputs recorded, same result every time) and an Inputs table. Nothing runs. Rocky writes provenance only when `[reuse] enabled = true`; without it the verdict is "Not recorded" and the other rows are grey dashes, not findings. **Runs of this exact program** reads `GET /api/v1/recipes/<hash>/history` for the recipe hash the runs list holds for that model and run, or shows a grey dash with the reason. The panel shows `rocky replay <run> --check` and `rocky history --recipe <hash>` as copyable code.

Project has three tabs: Overview, the screen above, Problems (`/ui/estate/problems`) and Maintenance (`/ui/estate/maintenance`). Problems lists every compile diagnostic (`GET /api/v1/compile`) and lint finding (`GET /api/v1/lint`) in one table, errors first, with filters for severity and source. A fixable finding shows the command `rocky lint --fix` with the fixable files; the page changes no file. Both routes are read once when the tab opens. If a route is not read, or the style rules skipped a file whose SQL did not parse, the page says so and does not show a green "No errors or warnings."

Maintenance has two sections. Retention lists each model that declares a retention (`GET /api/v1/retention`). Its warehouse value is read only when you press **Read from the warehouse**, which sends `GET /api/v1/retention?drift=true` with the `X-Rocky-Allow-Warehouse: true` consent header. Only Databricks and Snowflake have a retention probe. A row is amber only when the warehouse value is a number that differs from the declared one. An empty warehouse value is a grey dash, marked "not compared". Derivable artifacts reads `GET /api/v1/gc/derivable`: the artifacts in Rocky's artifact ledger with a recorded recipe bound to their bytes. These are ledger artifacts, not warehouse tables. Derivable does not mean safe to delete, and it does not promise that `rocky restore` succeeds. The page deletes nothing: it shows `rocky gc --derivable`, which writes a plan for review. `rocky apply` checks each artifact again and evicts from the ledger only, so it frees no bytes. Both local reads run once when the tab opens.

## Catalog

Catalog reads `GET /api/v1/catalog` once when it opens. That is the snapshot `rocky catalog --output json` prints, built from the project the server compiled. It reads no warehouse. A sentence at the top gives the asset and column-link counts, when the catalog was built, and how many assets use `SELECT *` (their column lineage is inferred, not parsed). Four cards follow: assets (models and sources), columns (and how many have a type), column links (and how many are high confidence), and assets that use `SELECT *`.

The assets table lists each model and source with its kind, column count, upstream and downstream count, owner and last build. A filter box narrows the table on the page; it reads nothing again. A model's name opens it on the Project screen (`/ui/estate?model=<name>`). The Project screen keeps the open model in the address, and says so when the link names no compiled model. A source has no model page, so it is not a link. Build times count production runs only, and the page says how many shadow or branch runs it left out. If the server could not read the run history, the build time is a grey `-` that says so, not "never built".

## Runs

Runs reads `GET /api/v1/runs` once when it opens. The route returns the newest 50 runs, so every count names its window, such as "of the last 50 runs", or "(all that are recorded)" when there are fewer. Older runs are on the command line: `rocky history`. The page does not poll.

The page shows, in order: a sentence with how many runs succeeded, partly failed and failed (the counts include shadow and branch runs); a note when runs started but left no record (still running, crashed, or the record write failed); **Needs a look**, the failed and partly failed runs; four cards (the last counts shadow and branch runs); and the runs table with status, pipeline, trigger, models, duration and start time. A shadow or branch run is tagged `shadow` or `branch <name>`. A run that recorded no scope is tagged `scope not recorded`: where it wrote is not known.

Open a run to see its models, the failed ones first, with each model's duration and row count. The run id links to the run's trace. For a production or a named-branch run, the panel shows the command that runs the pipeline again (`rocky run --pipeline <name>`, with `--branch <name>` for a branch run) as copyable code. A shadow run, a run with no recorded scope and a run with no pipeline get a grey `-` with the reason: the run history does not record a shadow run's schema or suffix, or where an unscoped run wrote. The page has no Run or Re-run button.

## Scheduler

Scheduler (`/ui/scheduler`) reads `GET /api/v1/schedule` and `GET /api/v1/schedule/spool` once when it opens, and again on **Refresh**. It does not poll. It is marked Experimental, as the scheduler is.

The page shows, in order: a sentence that says how many things need you; **To act on** (config errors, a wedged scheduler lock, overdue pipelines, repeated failures, deadlines at risk, paused pipelines, and webhook triggers that could not be read); six tiles (enabled, running, overdue, throttled, config errors, and the scheduler lock with its heartbeat age); the pipeline table sorted by next fire, with each cron in words (for simple expressions) and as written; the planned fires of the next 24 hours; and the webhook triggers that are pending, skipped or corrupt. A pause is a note, not a thing to act on: the count leaves it out. The page writes nothing. Each action is a command to copy, such as `rocky state schedule resume <pipeline>`.

## Quality

Quality has two tabs: **Tests** (`/ui/quality`) and **Freshness** (`/ui/quality/freshness`).

**Tests** shows the `[[tests]]` results that runs recorded, from `test_results` on `GET /api/v1/runs`. A run records them unless `[run] tests_on_run` (or `--tests`) is `off`; the default is `enforce`. To record them without failing a model, run `rocky run --tests report`. The page reads the newest 50 runs once and keeps the latest result of each test (model, test type and column), so a test that ran in ten runs counts once. A result is marked "older" when a newer production run ran the model again (it may have failed) and recorded no result for that test. Shadow and branch runs are left out, and the page says how many. A run with no results says nothing about the tests: it is not "all passed". When no run recorded any result, the page says so and shows `rocky run --tests report`. A `fail` at severity `warning` is amber, a `fail` at severity `error` is red (in `enforce` mode it fails the model), and `error` means the test query could not run. A test that could not run keeps the page from reading as all passed.

**Freshness** reads `GET /api/v1/freshness`, which queries the warehouse: it reads the newest load time of each table with a freshness limit. Nothing is read when the tab opens. Press **Check freshness** to run the check; only that request sends `X-Rocky-Allow-Warehouse: true`. Each press queries again, and the button is disabled while a check runs. The page shows how many tables are fresh, getting old, too old or could not be checked, the tables that need a look first, and every table with its age and limits. A table with no load time at all is "never loaded", not "too old". A refusal is shown as itself and is not retried: `403` (the warehouse read was refused), `503 engine_busy` (another warehouse read is running; press **Check again** in a moment) and `504` (the check passed its time limit).

## Changes

The Changes screen lists the changes that policy marked **Needs approval**, by a rule or by the default for agents. The CLI calls a change a plan: this is the list `rocky review --queue` prints. The engine ranks the queue by impact (downstream models affected) × change class × staleness. A breaking schema change weighs 3, a bare `apply`, `promote` or `backfill` weighs 2, and anything else weighs 1.

Open a change to see why it waits:

![One change in the Changes screen: an agent's run change that needs approval, a breaking finding that the email column of dim_customer is dropped, the default policy effect that asked for approval, a sample-rows button, and an Approval panel with the Proposed, Approve and Apply steps, an Approve change button and the rocky review --approve command to copy](/ui-review.png)

The change screen shows:

- **What it would break.** The breaking-change findings against `HEAD`, or why that check could not run.
- **Why it needs approval.** The rule, the action, the actor and the impact behind the `require_review` decision.
- **The spec this change was made against.** For a data product change only: whether the product spec changed after the change was made.
- **Sample rows.** Nothing is read until you ask. The button runs the model's query against the warehouse for up to 20 rows, and that query has a cost. It appears only when the change names exactly one model to sample.
- **Approval.** A panel with three steps (Proposed, Approve, Apply), the **Approve change** and **Apply change** buttons, and the command to copy.

Sample rows are masked before they leave the engine. The workspace `[mask]` block decides first: a strategy masks the column, and `none` returns it raw. `[classifications.allow_unmasked]` is only the fallback for a tag that block does not answer. The engine refuses the whole sample when a classified column has no `[mask]` entry and is not in the list, or is answered only under `[mask.<env>]`. The refusal names every column and tag, and both ways out.

In operator mode, the change screen can apply the change. It can approve the change only if you signed in with your own [named token](/guides/embedding/#named-tokens), of class `human`, because the approval records who approved. Otherwise the buttons are disabled and say why. You can always approve in a terminal:

```bash
rocky review <plan-id> --approve
```

An approval records a row in the audit log before it writes the review marker. An approval from this page records the channel `http_api`, and the row names you. The page then shows your name, and that the server checked your token. For an approval made elsewhere, it shows the name on that approval's own row. If nobody was named, or the row cannot be read here, the page says so. It shows the git identity beside that, and says whose it is. Every job drops the server's `ROCKY_PRINCIPAL_ID`, and the approve job also drops `ROCKY_PRINCIPAL`, because they name the operator who started the server, not you. See [`rocky review`](/reference/commands/governance-reclamation/#rocky-review).

A change bound to a data product shows a **Spec digest you approved** box instead. It is always empty when the page opens. Type the digest of the spec you approved: it is `approval.spec_digest` in `rocky product status <name>`, never the change's own digest, or the change would be compared with itself. Apply stays off until the change is approved and the box holds a digest. The page asks you to confirm and sends exactly that digest. The engine refuses the apply if the digests differ, and the page shows the engine's last `Error:` lines (paths and secrets removed) naming both. The terminal form:

```bash
rocky apply <plan-id> --expect-spec-digest <the spec digest you approved>
```

The change status records approval, not apply. The Apply step shows as done only after an apply from this page succeeds. Otherwise, once the change is approved, it shows as not known. The run itself is on Project.

Apply runs the models as they are on disk, so it checks the change's models first. If a model was added, removed or edited after the change was made, apply refuses with `plan_models_changed`: plan again, review, and apply that. A plan made before the check refuses with `plan_snapshot_missing`. The check compares models only, so a config edit after approval does not refuse it. See [What apply checks for staleness](/reference/commands/core-pipeline/#what-apply-checks-for-staleness).

## Data products

Data products shows each [data product](/reference/commands/products/): its status (the fulfillment loop state), its current spec digest, whether its approval is recorded, and its history. The history lists every event the engine recorded for the product, in order.

![The data product screen for revenue_daily: the status is observing, the approval is recorded, and the Delivery and cost panel shows no deadline, no declared volumes, no known schedule, and this month's cost with no money figure because [cost] sets no price](/ui-governor-product.png)

In operator mode, a product whose spec has no approval, or whose current spec differs from the approved one, shows an **Approve the spec** section. See [Approve a product spec](#approve-a-product-spec).

### Delivery and cost

Each product's page has a **Delivery and cost** panel. It is read-only: you change a deadline or a budget in the files, not here.

- **Delivery** shows the spec's `deliver_by` deadline, whether the latest delivery was on time or how late it was, and whether the next one is at risk. The engine keeps the latest delivery only. The declared row-count ranges of the output and the sources show with their latest verdict.
- **Schedules** lists the scheduled pipelines that deliver this product, with their latest start. It is marked Experimental.
- **Cost this month** is the product's row of `rocky cost --month <month> --by product`, read from `GET /api/v1/cost/month`: its total cost, net cost and own build cost, its shared upstream cost (what it pays for tables it reads), shares nobody paid, and its `[product_budget.<name>]` verdict with each breach event.

Each cost figure says how sure it is: **measured**, **estimated** (split by estimated bytes, or storage by allocated blocks), **rows only** (split by rows scanned), **not measured** or **no price**. A figure Rocky did not measure, or one `[cost]` gives no price, never shows as `0` or `$0`. When run history does not cover the whole month, the panel says the month is partial and shows no money total. A share a later reader can still change is marked provisional.

## Oversight

Oversight answers "what did the agents do, and was it allowed?" It has five tabs, each matching a CLI view:

| Tab | Shows | Matches |
|---|---|---|
| Agent activity | Allowed, needed-approval and blocked rates for a window. Group by actor, rule or model decided on. Lists the metrics the audit log cannot support, with the reason. | `rocky audit --scorecard` |
| Agents | Requests that Rocky's policy gated as an agent, from the audit log: how each name was given, its requests (one per change) and their outcomes. A person can appear here too. | `rocky audit` |
| Compliance | Whether each classified column is masked in each environment, and the columns that are not. | `rocky compliance` |
| Trace | Every recorded decision about a subject: a model, a run id, a change id, or another recorded id such as `freeze:global`. Shows its decisions, change, applying runs, post-apply checks and impact. | `rocky audit --for <subject>` |
| Audit log | The whole policy decision log, oldest first. Filter to one data product. | `rocky audit`, `rocky audit --product <name>` |

### Agents

The Agents tab lists the requests that Rocky's policy gated as an agent. It reads the audit log for the last 1, 7 or 30 days. A person can appear here: backfill, gc and AI-authored plans are always gated as agents, even when a person applies them. Each row is one name: how it was named, how many requests it made and how they ended (allowed, needed approval, blocked).

A request is one change, found by its plan id. A change that touches several models usually writes one gate decision per model, so the Requests column shows both counts. A draft plan id such as `draft:<model>` names a model, not a change, so each draft decision counts as its own request. The outcome bar counts decisions. Decisions about the same change, retries included, count as one request, which shows its worst outcome. A change whose decisions carry two names counts under each name. Under the table, the Audit log link opens the whole log. The detail panel shows the `rocky audit --actor <id> --since <N>d` command that lists one agent's rows.

Most names are self-asserted. An agent names itself with `ROCKY_PRINCIPAL_ID`, a flag or its MCP profile. Rocky records the name but does not verify it. A name marked **named token** comes from a token that `rocky serve` checked. Treat a name as a label, not a proof: many agents can share one name, and default MCP agents all use `mcp-default`. Rows with no name show as `unnamed` or `unrecorded`.

An outcome is the policy decision when the request was made. A later approval is not shown here: see the Trace tab. The Needed approval count covers requests whose worst outcome was needing approval.

The audit log does not record an agent's channel yet, so the Channel column shows a dash, with that reason as its tooltip. Rules and change freezes act on all agents as a class, never on one name.

The audit log also records the drift decisions `rocky run` made on its own, applied or refused, as agent decisions, under a plan id that starts with `autoapply:`. The tab leaves those decisions out and says how many.

### Compliance

The Compliance tab answers "are the classified columns masked where policy says they should be?" It reads `GET /api/v1/compliance` once, when the tab opens. The read is static: it checks `rocky.toml` and the model sidecars and calls no warehouse. A refused read shows the engine's error, never a count of zero.

The page opens with one sentence, then the **Exceptions** table (model, column, environment, reason). An exception is a classified column with no masking strategy in an environment, whose tag is not on the `[classifications] allow_unmasked` list. `rocky compliance --fail-on exception` exits 1 on these. The opening sentence counts distinct columns that have an exception in at least one environment. The first two cards count columns (classified, and masked in every environment). The last two count column × environment pairs, and say so: pairs left unmasked on purpose, and exceptions, with the number of columns they fall in. The Exceptions card is red above zero and green at zero. A `[mask.default]` block makes the engine report two `default` rows for a column; the page shows one, the less masked of the two.

Each classified column shows one chip per environment. Green means a strategy (`hash`, `redact` or `partial`) is applied. Amber means unmasked on purpose: the strategy is `none`, or no strategy applies and the tag is on the allow list. Red means an exception. The Environment picker narrows the page to one environment without a new read. The footer shows the CI command as copyable code.

![The Trace tab for the model revenue_daily: a table of twelve policy decisions, agent proposals and breaking-change evaluations and the human approvals that applied them](/ui-governor-custody.png)

## Policies

Policies (`/ui/governor/policies`) shows who may change what. It reads `GET /api/v1/policy` once, when you open it, the same report as `rocky policy show`. It does not poll. The rules are read-only here: to change one, edit the `[policy]` block of `rocky.toml` in a reviewed commit.

The page opens with one sentence: how many rules, what an agent gets when no rule matches, how many change freezes are in force, and how many rules have used up their autonomy budget. The change freezes in force come next, then the rules.

The **Rules** table lists the rules in file order. Each row shows the actor, the action, the scope, the outcome, the `verify_after` checks and the autonomy budget. The order does not decide alone. A matching deny always wins. Otherwise a rule wins over another when it matches every condition the other matches, plus more. When neither rule covers the other, the stricter outcome wins, then the earlier rule. A refined action, such as `schema_change.breaking`, counts as one more condition. An autonomy budget shows how many verify-after failures the rule had in its window, out of how many it allows. A rule that used up its budget has an amber row: its allow needs review until the failures leave the window. When the engine did not count the failures, the count is a grey dash with the reason, never 0. The last row is the default for an agent when no rule matches. A human is never gated when no rule matches.

With no `[policy]` block, the page says there are no rules yet and shows the defaults. The engine then reads no change freeze, so the page says the freezes were not read, not that there are none.

Each change freeze in force shows its actor, scope, reason, when it started and where it was recorded (the decision ledger or a durable marker). On a remote `[state]` backend the list can miss a change freeze that another server recorded, and the page says so. In operator mode, **Lift change freeze** runs the same `unfreeze` job as the Inbox (see [Change freeze](#change-freeze)). The page then reads the policy again. A read-only page shows the `rocky policy unfreeze` command instead.

## Settings

Settings shows how the server runs. It changes nothing: edit `rocky.toml` or the `rocky serve` flags, then restart. Each tab reads its routes once, when you open it, and does not poll. A read that fails affects that part only. A refused read shows the status and the error code, and often a command to run.

- **General** (`/ui/settings`) reads `GET /api/v1/settings`, `/api/v1/meta` and `/api/v1/project`. It starts with the access mode: no token, a full token or a read-only token. Then it shows the bind host, the allowed hosts and origins, the browser UI and the scheduler. It also shows the webhook secret (amber when not set), the state backend, and the project's adapters and pipelines. If `rocky.toml` did not load, the page says so and shows `rocky validate`.
- **Health check** (`/ui/settings/health`) reads `GET /api/v1/doctor`, which runs the local checks only, as `rocky doctor --check-set local` does. It does not run `state_rw`, `state_concurrency`, `auth` or `statement_timeout`, so passing checks say nothing about a warehouse login. Each check shows its status, name and time. For its message and suggestions, run the command the page shows. **Run checks** reads again. The time shown is when the page got the answer.
- **Dependencies** (`/ui/settings/dependencies`) reads `GET /api/v1/packages`. A vendored package is a package copied into your project. Each one shows its version, the wanted range and its model count. It also lists files that were changed, are missing, or have a new upstream copy waiting.
- **Alerts** (`/ui/settings/alerts`) reads `GET /api/v1/hooks`. A hook shows its program name only, never its arguments. A webhook shows its scheme and host only. Variables and headers show by name, never by value. The page cannot send a test: it shows `rocky hooks test <event>`, which runs the hooks for that event.

## Areas without a screen

Two of the thirteen areas open nothing today. The sidebar folds them under **No page yet**. Open the fold to see each name with its reason as plain text. The reasons stay hidden until you open it.

| Area | What the sidebar says |
|---|---|
| Projects | One project for now: the one this server runs. |
| Agents & Clusters | No page yet. Agent activity is on Oversight. |

## Operator mode

Operator mode lets the page make changes: run, plan a change, test, run CI, approve and apply, start and lift a change freeze, create a branch, promote a branch (only when the project requires a branch approval), approve a product's spec, plan and apply a table optimization, and cancel a running job. They run as the OS user who started the server, like the VS Code extension. It is on when the token has full scope. The page then shows **Operator mode — changes run as this server's user** at all times. To approve a change or a product's spec, you also need your own [named token](/guides/embedding/#named-tokens).

With a read-only token, the write controls are disabled and say why. While a job runs, its button says `running…`. A failed job shows its errors, or the final `Error:` lines, never the server's log lines.

`rocky serve --ui` turns operator mode on by itself when the bind is loopback, you gave no token, and you gave neither `--allowed-host` nor `--allowed-origin`. The server then prints one note on stderr. A server with `--allowed-host` or `--allowed-origin` is shared: it generates a read-only token and refuses `--token-scope full`. To let several people make changes there, see [Shared writes](/guides/embedding/#shared-writes).

Know these limits:

- **The printed link is a write credential.** The `/login?t=` link carries a full-scope token. Anything that captures stdout holds it (`docker logs`, CI logs, scrollback, a log shipper, synced browser history). It works until the server stops. Use `--read-only` wherever output is captured or shared.
- **A tunnel or local proxy looks local.** An SSH `-L` tunnel, `kubectl port-forward`, or a same-machine proxy (nginx, Caddy) that sends `Host: 127.0.0.1` keeps the server in operator mode. Use `--read-only`, or name the proxy host with `--allowed-host`.
- **`--open` shows the token** in the opener's command line, which other local users can read with `ps`. On a shared machine, pass `--token` and `--read-only`.
- **Other local pages get the cookie.** Browsers do not separate cookies by port. A page from another server on this machine receives it but cannot write with it, because a write needs this server's exact origin and `X-Rocky-UI: 1`. Each server uses its own cookie name, so two servers do not end each other's sessions.
- **One shared token does everything but approve.** It can plan and apply, as the CLI user can. It names nobody, so the server refuses an approval with it (`403 approval_needs_named_token`). Approve in a terminal, or start the server with `--token-file`. One entry is enough if you work alone. On Windows, approve in a terminal. On a server that is bound to a network or uses `--allowed-host` or `--allowed-origin`, a named token with full scope needs a [TLS proxy and `--tls-terminated`](/guides/embedding/#shared-writes).
- **The webhook route has its own secret.** `/api/v1/hooks/trigger/{pipeline}` checks an HMAC signature. It is the one write route outside the Bearer token.

An approval from the UI records your name from the token, the channel `http_api`, and the server's git identity. It does not prove a browser made the call. Every write job takes the project's single write slot. While another holds it, a new write answers `409 mutation_in_progress`: retry when the job ends. The routes, bodies and error codes are in the [Embedding guide](/guides/embedding/#mutations-are-jobs-you-poll).

### Change freeze

A change freeze blocks the matching actions until you lift it. The CLI calls it a freeze. The **Inbox** has a **Change freeze** form below the agent limits section. Pick an actor (`agent`, `human` or both) and a scope (`any`, `layer=<n>`, `model=<glob>`, `classification=<v>` or `tag=<key>[=<value>]`), add a reason if you want one, and press **Start change freeze**. The page asks you to confirm. Each change freeze in force has a **Lift change freeze** button that lifts that freeze's actor and scope.

A durable freeze marker whose body cannot be read is in force for both actors on every model. It is listed once, as **unreadable marker**. Its lift sends no actor and scope `any`, and lifts every unreadable marker and every change freeze on scope `any`, for both actors. The confirm text says so.

The buttons run `rocky policy freeze` and `rocky policy unfreeze` on the server. The page shows the result's notes under the button. A change freeze with no `[policy]` block is recorded but enforced nowhere, and shows as a warning. Both commands open the local state store, even on a remote `[state]` backend, and a run holds that store for its whole run. So a change freeze answers `409 mutation_in_progress` while a run, apply or approve is in progress. A run this server did not start holds the store but not the slot, so a change freeze then fails on the store lock. On a remote backend with durable markers, the marker is already written and the run stops at its next fence, but a retry writes a second marker. Retry after that run ends. With a [token file](/guides/embedding/#named-tokens), the audit log row names the person at the page. Without one, it reads `unnamed`: the job drops the server's `ROCKY_PRINCIPAL_ID`.

### Create a branch

The **Project** screen has a **Create branch** panel. The CLI calls it a preview. Give a branch name (optional) and a base ref (optional, default `main`). The page asks you to confirm, then runs `rocky preview create` on the server. With no name, the server derives one from the current branch of its git checkout, so every click from the same checkout gives the same name, and a name already in use fails the job. The job registers the branch locally and copies each unchanged model from production into the warehouse schema `branch__<name>`. Production is only read. Depending on the warehouse, each copy is a metadata-only clone or a full copy, which costs compute and storage. The confirm text says so.

The job does not re-run the changed models. The page lists them as "planned but not re-run".

- A copy that fails for one model does not fail the job. The page warns, names the model, and shows "planned but not copied". The server log says why.
- A branch with no changed models copies nothing, with a warning.
- If the job fails after it registered the branch, the branch stays registered, so a retry needs a new name.
- The page shows only model names, the schema name and fixed words, never warehouse error text.

The project folder must be inside a git repository, because the changed models come from `git diff` between the base ref and `HEAD`.

### Promote a branch

The **Project** screen has a **Promote branch** panel. Promote replaces production tables with the contents of a branch, so the page offers it only when `rocky.toml` sets `[branch.approval] required = true` (shown as `branch_approval_required` in `GET /api/v1/project`). Otherwise the panel shows one line that says why and names the key. The page cannot sign the branch approval: a browser click would record it as `local` although it came over the network, and one session could approve and promote its own branch. Sign it in a terminal:

```bash
rocky branch approve <branch>
```

```
Plan promote branch ──▶ change planned, tables listed ──▶ Promote branch (confirm) ──▶ production tables replaced
 (checks the approval                nothing in production              applies that exact change,
  and breaking changes)              has changed yet                    it is not planned again
```

1. Pick a branch and press **Plan promote branch**. The server runs `rocky plan promote <branch>`, writes a promote plan and replaces nothing. The page lists every production table the change would replace. A refused plan shows the engine's last `Error:` lines.
2. Press **Promote branch**. The confirm text names every production table that will be replaced. The page then applies the change by its id, through the same apply as the Changes screen. Rocky cannot undo it. The result lists each table as replaced or not replaced.

The server enforces the same rules for calls that skip the page (`409 branch_approval_not_required`, `409 promote_plan_not_approved`). See [Apply](/guides/embedding/#mutations-are-jobs-you-poll). For a promote change, the change screen shows Apply to production disabled, with the reason and the terminal command, unless the project requires a branch approval.

### Approve a product spec

A product's page shows **Approve spec** when the current spec has no approval, or differs from the approved one. The confirm question names the product, the spec digest the page read, the output model, and the approval it replaces. The server then runs `rocky product approve <name> --expect-digest <digest>`. If the spec on disk changed after the page read it, the command refuses with `approval-digest-mismatch`, names both digests and writes nothing: read the spec again. The result also says when the spec was already approved. The engine refuses a new spec revision while fulfillment work is in flight, and the page shows that refusal.

The approval records your name from your [named token](/guides/embedding/#named-tokens), and the product page shows it. Without a named token, the button is disabled and the page shows the terminal command. The record also stores the server's git identity, as `<server git email> (http_api)`. A terminal approval stores the bare email and no name. If the server cannot read `git config user.email`, or it is `unknown`, the job fails with `approver_identity_unresolved` and writes nothing.

### Optimize tables

The **Project** screen has an **Optimize tables** panel. It runs `OPTIMIZE` and `VACUUM` on Delta tables, on Databricks only, in two steps. The CLI calls it compact.

1. Choose **One table** (`catalog.schema.table`) or **Every managed table in a catalog**, then press **Plan optimize tables**. The server runs `rocky compact <table>` or `rocky compact --catalog <name>`, which writes a plan file and runs no statement. The page shows the statement count, the table count, the target file size and every table. If the command could not save the plan, the page says so and offers no apply.
2. Press **Optimize tables**. The confirm text names every table. The page applies the change by its id, so what runs is the change you saw. Rocky cannot undo it.

The page never passes `--dry-run`, because that still writes an applicable plan. The plan step is the preview, and it takes no write slot. The panel has no archive option. See [What the UI cannot do](#what-the-ui-cannot-do).

### Jobs in the corner

Every job the page starts also gets a card in the bottom-right corner. The card stays when you open another screen. While any job runs, the top bar says how many: "1 job running". It counts the jobs this browser tab started, plus the jobs this server process was running when the page read its job list, from `GET /api/v1/jobs`. It does not count a job another process runs, such as a scheduled run, or a job started in another tab after that read. While the page reads the list, or if it cannot, the top bar says "Running jobs unknown", never that no job runs. While a run holds the state store, the server lists only the jobs it can cancel: the page brings those back and the top bar says "Other jobs unknown". After a failed or partial read, the page reads the list again each time a job it follows ends. It never reads the list on a timer.

| The job | Its card |
|---|---|
| Running | How long it has run, and **Cancel** in operator mode |
| Succeeded | "Done" and how long it ran. The card closes after 6 seconds. |
| Failed | The first line of the failure, with the rest under **Details**. It stays until you close it. |
| Cancelled | "Cancelled". It stays until you close it. |
| Not started | The job that holds the project. A second write is refused at once, never queued. |
| Cannot reach the engine | The page keeps trying. The job may still be running. |
| Outcome unknown | The page could no longer read the job, which may have finished. Check Runs or the audit log first. |

A card never starts a write again. A failed apply, approval or change freeze is started again from its own screen, behind that screen's confirm step.

If you leave a screen while its job runs and come back, the screen shows that job, and how it ended. After you have seen the end and left again, the screen starts clean. Reloading the page drops the cards of finished jobs. A job that still runs on this server process comes back as a card, named by its kind ("Run", "Apply"), with **Cancel** at the step the engine reached. Its screen does not show it, because the engine does not record which screen started it. A scheduled run gets no card, because Cancel cannot reach it.

The engine reports no progress while a job runs, and keeps no log the page can read. So a card shows neither.

### Cancel a running job

While a job runs, operator mode shows a **Cancel** button under it, and on its card (not on a read-only page). It calls `POST /api/v1/jobs/{id}/cancel`:

```
Cancel     ─▶ SIGTERM (handled like Ctrl-C)                    ─▶ the button becomes "Force stop"
Force stop ─▶ SIGTERM again: cancel warehouse statements, exit  ─▶ SIGKILL after 15 s if still running
Force stop ─▶ (pressed again) SIGKILL to the job's process group ─▶ the job stops at once
```

The button follows the engine's own count of delivered SIGTERMs (`terminates_delivered`, in the cancel answer and in each status read), not the presses the page saw. So a lost answer, or a reload, does not put the button a step behind. The job ends `cancelled`, or `succeeded` if it exits 0 anyway. It keeps the write slot until its process has exited. The error codes (`409 job_not_running`, `409 job_not_cancellable`) are in the [Embedding guide](/guides/embedding/#mutations-are-jobs-you-poll). What a cancelled job leaves:

- **A run or apply of a replication pipeline, after Cancel**, stops like Ctrl-C. It starts no new table copies, lets the copies in flight finish, saves their watermarks, marks the other tables `Interrupted` and exits `130`. Run history shows a partial failure. `rocky run --resume-latest` copies the rest.
- **Any other job, after Cancel** (models, a plan, an approval), stops at once. Rocky has no clean-stop step for these yet ([#1606](https://github.com/rocky-data/rocky/issues/1606)). A warehouse statement in flight is cut, and the warehouse keeps or drops it whole. A state write in flight is all or nothing. Models that finished stay built.
- **After Force stop**, a run first asks Databricks, Snowflake, BigQuery and Trino to cancel the statements it still waits on. Then any job stops like a crash. An incremental replication table can have its rows landed before its watermark was saved. On DuckDB, Databricks, Snowflake and BigQuery, the next run reads the watermark back from the target table first, so it does not copy the same rows twice. On other warehouses, prefer Cancel.

A plan file cut part-way is refused at apply. Cancel reaches only jobs this server process started (a scheduled run answers `409 job_not_cancellable`). On Windows there is no SIGTERM, so Cancel kills the job at once. Stopping `rocky serve` with Ctrl-C or `SIGTERM` sends each running job the same SIGTERM as Cancel, and waits up to 5 seconds for it to be sent.

## What the UI cannot do

- **With a read-only token, it cannot write.** A read-only token gets `403 forbidden_read_only_token` on `POST /api/v1/jobs/run` and every other token-checked write.
- **It cannot apply or run an archive plan.** Archive deletes rows and then vacuums with no retention window, so it cannot be undone. The change screen shows no Apply button for an archive change, and the server answers `409 archive_apply_terminal_only` to `POST /api/v1/jobs/apply` for one. `rocky archive` stays in a terminal. Apply the plan there with `rocky apply <plan-id>`.
- **It cannot sign a branch approval.** Sign it in a terminal with `rocky branch approve <branch>`.
- **It cannot know the spec digest for you.** A change bound to a data product applies only with a digest you type, and the digest must come from the approval.
- **It cannot edit policy rules.** The Oversight screens report decisions, and the Policies screen reads the rules back from `/api/v1/policy`. The rules live in the `[policy]` block of `rocky.toml`. The only policy writes are `rocky policy freeze` and `rocky policy unfreeze`. In operator mode the page runs them for you (see [Change freeze](#change-freeze)).

## How the server protects the page

With `--ui`, the server adds the checks in [Security defaults](/guides/embedding/#security-defaults): `--ui` refuses to start on a non-loopback host without a token and refuses a full-scope shared token there, the host and origin checks run (also on a loopback server without `--ui`), and `--ui --scheduler` refuses to start without `ROCKY_WEBHOOK_SECRET`. Every UI file response carries a Content Security Policy: scripts and fonts from this server only, styles from this server or inline, and no framing.

Behind a reverse proxy, name the proxy host with `--allowed-host`:

```bash
rocky serve --ui --host 0.0.0.0 --token "$TOKEN" --read-only \
  --allowed-host rocky.internal
```

That UI is view-only. If the proxy terminates TLS, people can also make changes through it, each with a named token. See [Shared writes](/guides/embedding/#shared-writes).

The [`rocky serve` reference](/reference/commands/development/#rocky-serve) lists every flag. The [Embedding guide](/guides/embedding/) covers the HTTP API.
