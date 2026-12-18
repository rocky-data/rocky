# Multi-Layer Pipeline

A bronze, silver, gold pipeline with a data contract on the gold model. It
shows how Rocky resolves a layered graph and how a contract gates the compile.

## The layer graph

```
  BRONZE                 SILVER                     GOLD
  models/bronze/         models/silver/             models/gold/

  raw_events.sql  ──►    stg_events.rocky   ──►  fct_user_activity.rocky
  reads                  drops NULL keys          groups by user_id
  source.raw.events      adds event flags               │
                                                        ▼
                                                  contracts/
                                                  fct_user_activity.contract.toml

                         stg_users.rocky    ──►  dim_users.rocky
                         reads source.raw.users   one row per user
                         drops NULL keys          name, email, country
```

Bronze copies the source columns with no transformation. Silver removes rows
with NULL keys and adds computed columns. Gold has two models.
`fct_user_activity` aggregates the events per user. `dim_users` holds the
user profile columns. A query joins the two on `user_id`.

The fact model groups `stg_events` alone, with no join. A `group` after a
`join` reads two relations. Both have a `user_id` column, so the bare group
key is ambiguous (`E029`). The DSL cannot qualify a group key, so the example
keeps the join out of the grouped model.

## Files

```
multi-layer/
  rocky.toml
  models/
    bronze/raw_events.sql          + raw_events.toml
    silver/stg_events.rocky        + stg_events.toml
    silver/stg_users.rocky         + stg_users.toml
    gold/fct_user_activity.rocky   + fct_user_activity.toml
    gold/dim_users.rocky           + dim_users.toml
  contracts/
    fct_user_activity.contract.toml
```

Rocky walks `models/` recursively, so the layer directories are for humans.
The graph comes from the model bodies, not from the folder names.

## Compile the graph

Run these from the repository root. Rocky reads `rocky.toml` from the working
directory by default, so the `cd` is what lets the rest omit `--config`.

```bash
cd engine/examples/multi-layer
rocky compile
```

```
  ✓ raw_events (9 columns)
  ✓ stg_events (10 columns)
  ✓ fct_user_activity (6 columns)
  ✓ stg_users (6 columns)
  ✓ dim_users (4 columns)
  ...
  Compiled: 5 models, 0 errors, 0 warnings
```

The `...` stands for info lines, not errors. Rocky prints one `I002` and
five `I003` lines, because the example ships no source schemas (see below).
The compile exits `0`.

## The contract gate

`contracts/fct_user_activity.contract.toml` declares six columns with a type
and a nullability flag, plus two rules:

- `required` lists `user_id`, `total_events`, `first_event_date`, and
  `last_event_date`. Each must appear in the model's output columns.
- `protected` lists `user_id`. It must also appear in the output, so dropping
  it from the model is a violation.

The compiler raises a different error code for each contract check:

| Check | Code | Raised when |
|---|---|---|
| `required` column present | `E010` | a `required` column is missing from the model output |
| `protected` column present | `E013` | a `protected` column is missing from the model output |
| declared `type` matches | `E011` | the inferred type differs from the declared one |
| declared `nullable` matches | `E012` | the column is nullable and the contract declares `nullable = false` |
| no new nullable column | `E014` | `[rules] no_new_nullable = true` and the model outputs a nullable column the contract does not declare |

`E014` is opt-in. This contract does not set `no_new_nullable`, so it never
fires here.

The type check does not guess. When Rocky cannot infer a column's type, it
does not compare types. It reports `I003` instead, at info severity, and the
compile does not fail on it. So `E011` means the two types disagree, never that
Rocky could not tell.

A declared column that the model does not output is a warning, not an error,
unless `required` lists it. The code is `W010` and the message is
`contract column '<name>' not found in model output`. This contract declares
six columns, and all six are in the model output, so no `W010` appears here.

`rocky compile` reads the project's `contracts/` directory beside `models/`
with no flag, so the plain compile above already checks this contract. Pass
`--contracts <dir>` to read contracts from another directory:

```bash
rocky compile --contracts contracts/
```

The example ships no source schemas, so Rocky cannot infer the declared
types. It reports `I003` once for each declared column it cannot type, at
info severity. `total_events` is a `count()`, so Rocky types it and checks
its declared `Int64`.

## Why three key columns are `nullable = true`

The contract expects `user_id`, `first_event_date`, and `last_event_date` to
be never NULL. Rocky cannot prove that at compile time. The example ships no
source schema to read NOT NULL from. Rocky also does not read a
`where ... is not null` filter when it infers nullability, so silver's
`where user_id is not null` does not count. With `nullable = false` on those columns, the compile
fails with `E012` once per column and exits `1`. That is the gate doing its
job.

The contract therefore marks those three columns `nullable = true`, and
`fct_user_activity.toml` adds a `not_null` test for each one. The tests check
the data when the model runs, which is the route the `E012` help line names.
The `COALESCE` route does not fit here. A `COALESCE(user_id, 0)` invents a
key for a row that should not exist.

`total_events` stays `nullable = false`. A `count()` is never NULL, and Rocky
knows it.

## What `rocky run` does here

`rocky run` on its own executes the replication stage, not the models. Its
source pattern matches no schema in a fresh DuckDB database, so it reports
`Copied 0 tables` and exits `0`.

`rocky run --models models/` executes the models and fails. The sidecars
target `warehouse.bronze`, `warehouse.silver`, and `warehouse.gold`, and a
DuckDB session has no catalog called `warehouse`. The models also read
`source.raw.events` and `source.raw.users`, which this example does not ship.

`rocky compile` and `rocky plan` need neither a catalog nor a source table.

## Where `--config` goes

`--config` is a top-level flag, not a per-command flag. It comes before the
subcommand, never after:

```bash
rocky --config rocky.toml compile   # works
rocky compile --config rocky.toml   # error: unexpected argument '--config' found
```

The commands above omit it, because `--config` already defaults to
`rocky.toml` in the working directory.

To run from somewhere else, pass `--models` and `--contracts` as well. Both
resolve against the working directory, not against the config:

```bash
rocky --config engine/examples/multi-layer/rocky.toml compile \
  --models engine/examples/multi-layer/models/ \
  --contracts engine/examples/multi-layer/contracts/
```
