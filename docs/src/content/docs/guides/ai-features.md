---
title: AI Features
description: Generate models from a plain-English description, sync schema changes, and draft tests and contracts with Rocky's AI commands.
sidebar:
  order: 16
---

Rocky's AI commands call Claude to help you write models. Rocky does not call Claude at run time. It calls Claude only when you ask: through a `rocky ai*` command, an AI action in the editor, or an MCP tool. Treat generated files as a draft. Review them and run checks before execution.

| Command | What it does |
|---|---|
| `rocky ai "intent"` | Writes a new model (Rocky DSL, or SQL with `--format sql`) and its `.toml` sidecar into `--models` (default `models`). |
| `rocky ai-explain` | Writes an intent description for existing models. `--save` stores it in the sidecar. |
| `rocky ai-sync` | Proposes updates to models that carry intent, as a diff. `--apply` writes it. |
| `rocky ai-test` | Writes SQL assertions from intent, column schema and target table. |
| `rocky ai-contract` | Drafts a `.contract.toml` and matching data checks from one profile of the target table. |

Flags and JSON output: [AI Commands](/reference/commands/ai/). To let an agent drive Rocky instead, see [Operating Rocky with Agents](/concepts/operating-rocky-with-agents/) and [MCP Authoring](/concepts/mcp-authoring/).

## 1. Setup

```bash
export ANTHROPIC_API_KEY="sk-ant-..."
```

Add it to your shell profile to keep it. Rocky uses `claude-sonnet-4-6`. The provider, model and attempt limit are fixed. Nothing else needs configuring.

`rocky ai` and `rocky ai-contract` check each draft and retry with the errors, for up to 3 attempts. The other three commands make one request for each model. The default output token budget is `4096`. Raise it in `rocky.toml`:

```toml
[ai]
max_tokens = 8192
```

`max_tokens` is also the per-request cap sent to the Anthropic Messages API. A command that exceeds the cumulative budget stops with a `TokenBudgetExceeded` error. See [`[ai]`](/reference/configuration/#ai).

Verify the setup with `rocky ai "hello world model that selects 1 as id"`. Without a key you see `Error: ANTHROPIC_API_KEY not set. Set it to use `rocky ai`.`

## 2. Generate a model from intent

An **intent** is a plain-English description of what a model does. `rocky ai` writes the model body and a matching `.toml` sidecar into the models directory, so the next `rocky apply` loads it.

```bash
rocky ai "monthly revenue by product category from orders and products, completed orders only"
```

```
Generated model: monthly_category_revenue (rocky)
Attempts: 1
Wrote: models/monthly_category_revenue.rocky
Wrote: models/monthly_category_revenue.toml
```

The sidecar defaults to `[strategy] type = "full_refresh"` and `[target] = generated.ai.<model_name>`. The output is Rocky DSL. Pass `--format sql` for standard SQL.

### Pick a materialization + target

`--materialization` takes `full_refresh` (default) or `merge`. Pair `merge` with `--unique-key`. Add `--target` to land the output in a real catalog and schema. `--overwrite` replaces an existing body or sidecar. The rules for `incremental` (`E037`) and `ephemeral` are in the [flag table](/reference/commands/ai/#rocky-ai).

```bash
rocky ai "daily order facts from stg_orders" \
  --materialization merge --unique-key order_date \
  --target analytics.marts.fct_orders_daily
```

The sidecar (`models/fct_orders_daily.toml`) then carries:

```toml
name = "fct_orders_daily"

[strategy]
type = "merge"
unique_key = ["order_date"]

[target]
catalog = "analytics"
schema = "marts"
table = "fct_orders_daily"
```

Pass `-o json` for the machine-readable result.

## 3. Grounding and validation

`rocky ai` compiles the project in `--models` (default `models`) before it sends your intent. When that succeeds, the prompt carries typed schemas: column names, types and graph context. If the directory is missing or fails to compile, `rocky ai` generates without schemas.

```
   your intent
        │
        ▼
  ┌─────────────┐  candidate  ┌────────────────────┐
  │ LLM writes  │────────────►│ Rocky validator    │
  │ the model   │             │ (project context)  │
  └─────────────┘             └─────────┬──────────┘
        ▲        errors = feedback      │ no new error
        └──────── (up to 3 attempts) ◄──┤
        exhausted: refuse, no files     ▼
                                files written for review
```

A diagnostic carries a code and a suggested fix. `rocky ai` sends it back to Claude on the next attempt. `rocky ai-sync` does not use this loop: see [Schema change sync](#5-schema-change-sync).

Validation does not make generated code safe to accept:

- The type checker is lenient about unresolved columns. A missing reference can produce `Unknown`, which suppresses type-based findings. `I002` reports only a partially unknown output schema.
- It does not establish that your warehouse supports every function, or that the SQL returns the intended values.

Generating a model executes no warehouse SQL. If all three attempts fail, Rocky refuses and writes no files. Review the files, run the tests, then use `rocky plan` and `rocky apply`.

## 4. Add intent to existing models

Intent is a plain-English description stored in the model's TOML config. `ai-sync` and `ai-test` read it as context.

```toml
name = "fct_daily_revenue"
intent = """
Calculate daily revenue by product category.
Join orders with products, filter to completed orders only.
Revenue is quantity * unit_price after discounts.
Grain: one row per date per category.
"""
depends_on = ["stg_orders", "dim_products"]

[strategy]
type = "full_refresh"

[target]
catalog = "analytics"
schema = "warehouse"
table = "fct_daily_revenue"
```

`rocky ai-explain` writes the intent for you:

```bash
rocky ai-explain fct_daily_revenue --save      # one model
rocky ai-explain --all --save --models models  # every model with no intent yet
rocky ai-explain --all --models models         # review only, change no file
```

`--save` writes each description into the `.toml` sidecar. Models that already have an `intent` are skipped. Read and correct generated intent before you save it.

Intent is optional. A model without it still compiles, tests and runs.

A good intent helps `ai-sync` and `ai-test`. Write it for a colleague who has not seen the model:

- **State the grain:** `Grain: one row per customer per month`.
- **Define key columns** by business meaning.
- **Say why you filter:** `Filter to completed orders only because revenue counts fulfilled transactions`.
- **Give the formula** for each calculated column.
- **Name the source models** you join.

`intent = "Revenue model."` is too vague: `ai-sync` cannot propose a sound update from it.

## 5. Schema change sync

When an upstream model renames a column, changes a type or adds a column, `rocky ai-sync` proposes matching edits to the downstream models that carry intent. It works in four steps:

1. Compile the project to build the semantic graph and typed schemas.
2. Compare each model's upstream column types with a stored baseline.
3. Ask Claude once for an update that keeps the intent and absorbs those changes.
4. Print the change as a diff.

The printed diff is not validated. `--apply` runs a parse and type check on each proposal alone. It does not retry. It stops at the first proposal that fails. Proposals before that one are already written. That check ignores the rest of the project and the model's own config, so run `rocky compile` after you apply.

The baseline lives next to the state store, in `<state>.ai-sync.json`. On a model's first sync no baseline exists. Rocky says so, proposes from intent alone, and saves the current upstream schemas as the baseline. After that, a baseline advances only when `--apply` writes its proposal.

```bash
rocky ai-sync --models models           # dry run
rocky ai-sync --models models --apply   # write the proposals
```

```
Model: fct_daily_revenue (intent: "Calculate daily revenue by product category...")
- unit_price -> unit_price_local
  revenue = quantity * unit_price * (1 - discount)
  revenue = quantity * unit_price_local * (1 - discount)

Run with --apply to update models.
```

Filter with `--model <name>`. Pass `--with-intent` to process only models that have intent. Rocky skips a model with no intent, because the LLM would have no context.

## 6. Generate test assertions

```bash
rocky ai-test fct_daily_revenue          # print
rocky ai-test --all --save --models models   # write to tests/
```

`--save` writes each assertion to `tests/`, a sibling of your models directory, as a flat `<model>_<assertion>.sql` file that returns 0 rows when the assertion holds.

```sql
-- Test: grain_uniqueness
-- No duplicate rows per date and category
SELECT order_date, category, COUNT(*) as n
FROM fct_daily_revenue
GROUP BY order_date, category
HAVING n > 1
```

### Run the generated tests

`rocky test` and `rocky ci` do **not** pick these files up. `rocky test` runs your models on DuckDB and the `[[tests]]` in model sidecars, and never reads `tests/`. Run the assertions yourself against DuckDB, wire them into your own CI step, or rewrite them as `[[tests]]` blocks.

## 7. Draft a data contract and its checks

`rocky ai-contract` profiles a model's target table, on any configured warehouse, and drafts a contract from what it sees. It compiles the draft to check it. From the same profile it also drafts the matching data checks, as `[[tests]]` blocks.

```bash
rocky ai-contract fct_daily_revenue          # print both drafts
rocky ai-contract fct_daily_revenue --save   # write the contract, add the checks to the sidecar
```

```
                     ┌──▶ contract ──▶ <model>.contract.toml   (rocky compile)
  one table profile ─┤       │
                     └───────┴──▶ checks ──▶ [[tests]] in <model>.toml   (rocky run, rocky test --declarative)
```

The checks follow fixed rules, with no second AI request. Rocky drafts a check only for a claim the contract or the model makes, and only when every profiled row passes it. So the two drafts cannot disagree.

| Check | Drafted when | Severity |
|---|---|---|
| `not_null` | The column has no NULLs, and the contract says `nullable = false` or it is the model's `unique_key`. | `error` |
| `not_null` | The column has no NULLs, and the contract lists it as `required` or `protected`, or Rocky removed `nullable = false` from the draft because it cannot prove it. | `warning` |
| `unique` | Every row is distinct, and the column is the model's `unique_key`. | `error` |
| `unique` | Every row is distinct, and the contract lists the column as `required` or `protected`. | `warning` |
| `accepted_values` | With `--with-data` only: a text column with at most 25 values, each standing for 10 rows or more on average. | `warning` |

A contract may say `nullable = true` for a column that has a `not_null` check. That is not a conflict. `nullable = true` says the SQL does not prove the column is never NULL. The check looks at the rows.

Review both drafts before you save them. `rocky run` runs the saved checks by default, and a failed `error` check stops the models downstream. Rocky tells you when it finds no unique key. It never drafts a check the model already has. A model with no sidecar gets no checks saved: copy the printed blocks by hand. If the save fails, Rocky leaves the model's files as they were and still prints both drafts.

An ephemeral model is refused, because Rocky builds no table for it. Draft the contract for a model that reads it.

For a [versioned model](/concepts/model-governance/), save the drafts for one version, such as `orders_v2`. `--save` refuses the bare name `orders`, which is a view with no files of its own.

By default only the schema and aggregate counts (rows, nulls, distinct values) leave the machine. `--with-data` also sends min and max values, and samples of columns with few distinct values.

## 8. Adopt intent on an existing project

1. Run `rocky ai-explain --all --save` to write an intent for every model.
2. Read the intents and edit anything that reads wrong.
3. Run `rocky ai-test --all --save` to write a baseline set of assertions.
4. From here, `rocky ai-sync` proposes updates from each model's intent and its upstream schema changes.

## 9. Intent in the IDE

The [VS Code extension](/guides/ide-setup/) shows a model's intent on hover (above the column list) and as the model's first child in the Outline panel.
