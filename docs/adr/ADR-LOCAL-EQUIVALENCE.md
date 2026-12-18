# ADR-LOCAL-EQUIVALENCE — When may a DuckDB unit-test verdict stand for another warehouse

**Status:** Accepted (advisor-ruled 2026-12-10, confirmed by the maintainer). Only Phase 0 is ordered; each later phase needs its own order.

**Phase 0 as built.** §3 and §6 assume the verdict field (Phase 2), the flag and the schema cache as a type source (Phase 3). Until those exist:

- Types come only from the fixture's `types`.
- A declared type with no table entry fails the test. So does a declared type on a model whose target cannot be read (another warehouse, several targets, none). Running untyped would drop what the author asked for.
- Type tables exist for Databricks, Snowflake and BigQuery only (`rocky-core/src/fixture_types.rs`).

When Phase 2 adds the verdict, the two failures may become `unverified`.

**Issue:** #2758. Follows #2755 (shipped as #2764).

---

## Context

### The problem

`rocky test` runs a `[[test]]` on DuckDB, whatever the model's target is. Since #2764 each result for a non-DuckDB target carries a `dialect` notice, and `--strict-dialect` refuses those tests. A user with a Snowflake, BigQuery or Databricks project now has two choices: a result that may be wrong, or no result.

This ADR defines a third: a local result that is known to match the target, for a limited set of SQL. Everything outside the set reads "unverified".

### What is already true in-tree

| Fact | Where |
|---|---|
| The test runs the compiled model SQL, with incremental and `time_interval` placeholders filled by local stand-ins. | `rocky-core/src/sql_gen.rs::local_test_sql` |
| The target changes only the notice or the refusal, never the SQL. | `rocky-engine/src/test_runner.rs::plan_model_unit_tests` |
| The unit-test compile gets no source schemas and no targets. | `test_runner.rs::run_unit_tests` (`CompilerConfig::default`) |
| A fixture has no column types. DuckDB infers them from literals. | `rocky-core/src/unit_test.rs::TestFixture`, `fixture_to_sql` |
| `expect` rows are also untyped literals. DuckDB compares with `EXCEPT ALL`, which coerces. | `test_runner.rs::expected_table_sql`, `run_one_unit_test` |
| `parse_sql` reads every target's SQL with one dialect, `DatabricksDialect`. | `rocky-sql/src/parser.rs` |
| Most expression types never reach a model's typed columns. The expression rules are latent and shape diagnostics only. | [ADR-TYPES](ADR-TYPES.md), "Where an inferred type reaches a consumer" |
| `transpile.rs` is textual. Its function patterns match case-sensitively with no left word boundary. Its function patterns map only `NVL` into DuckDB (it also maps types). Only `rocky-wasm` calls it. | `rocky-sql/src/transpile.rs` |
| A fail-closed static scan over model SQL already exists as a precedent. It covers expressions and row limits, not every clause. | `rocky-sql/src/determinism.rs` |

### Why "every function and type" is not enough

The issue asks for a list of functions and types. Many differences between engines have no function in them. Measured on DuckDB 2.0.1 (the bundled version):

| SQL | DuckDB 2.0.1 result | What can differ on a warehouse |
|---|---|---|
| `SELECT 1/2` | `0.5` | integer division and result type |
| `ORDER BY x DESC` over `1, NULL, 2` | `2, 1, NULL` | where `NULL` sorts |
| `concat('a', NULL)` | `'a'` | `NULL` handling |
| `greatest(1, NULL)` | `1` | `NULL` handling |
| `'a' = 'A'` | `false` | collation |
| column `"Name"`, read as `name` | resolves | identifier case folding |
| fixture `1.50` and `20.125` in one column | `DECIMAL(5,3)` | the declared type upstream |
| fixture `'2026-01-01'` | `VARCHAR` | a `DATE` upstream |

The warehouse column lists **candidates**. No warehouse was queried for this ADR. The differential suite (§5) settles each one.

### What "provable" can mean

There is no formal proof here. A differential suite gives evidence: for these constructs, these input types and these values, both engines answered alike. This ADR therefore uses **verified**, with a stated scope, and never "proven" in output or docs (Open question Q4).

The claim a verified result makes is narrow:

> For this test's input rows, the target warehouse would run the model without error and give an output that this test judges the same way.

It does not say that the model is correct, that upstream models are correct, or that the incremental form of the model behaves like the full-load form.

---

## Decision

### 1. A fail-closed gate, not a translator

The test runs the **same SQL** it runs today. The change adds a gate that reads the SQL and the types and answers `verified` or `unverified` with reasons. No SQL is rewritten.

```
 compiled test SQL + typed inputs + target
          │
          ▼
   lex check ──▶ parse ──▶ typed walk ──▶ every node on the target's list?
      │            │           │                 │
      └────────────┴───────────┴──── any "no" ───┴──▶ unverified (reason)
                                                 │
                                                yes ──▶ verified
```

Rewrites (Phase 4) come later. Each rewrite rule is a list entry of its own, with its own differential cases.

### 2. What the gate checks

1. **Text.** The three readers (Rocky's parser, DuckDB, the warehouse) must read the same tokens. The rule is an explicit allowlist of token forms; any other form is refused. So double-quoted and backtick-quoted tokens, backslashes in string literals, `//`, `#` and non-standard comments are refused. So is a number followed directly by an identifier character: DuckDB 2.0.1 reads `SELECT 1L` as `1 AS L`, which a warehouse with typed number suffixes reads differently.
2. **Every AST node.** The walk is an exhaustive `match` with no `_ =>` arm, over statements, query clauses, table factors, join kinds, expressions, operators and literals. Every struct the walk reaches is destructured with all its fields named and no `..`; the walk stops at a refused node, so it needs no match on DDL structs such as the `#[non_exhaustive]` `OnInsert` (for example `Function`: `filter`, `over`, `null_treatment`, `within_group`, `parameters`; `Select`: `distinct`, `top`, `qualify`, `connect_by`, `lateral_views`). A new `sqlparser` variant or field must fail the build, not pass the gate. A field that is set and not on the list gives `unverified`: `COUNT(*) FILTER (WHERE x > 1)` is refused.
3. **Types.** A list entry is keyed by construct, operand types (as exact target type strings) and target dialect, and it records the **result type on the target and the result type on DuckDB**. The derivation carries both. A function name alone is never an entry. A literal entry is keyed by its value range. Any operand of `Unknown` type gives `unverified`.
4. **Names.** Output and input column names that differ only by case are refused. So is any name whose meaning depends on quoting. Every column reference must resolve to exactly one input column, with no select-alias reference outside `ORDER BY` (DuckDB accepts one in `WHERE`). A name that is both a select alias and an input column in scope is refused when any clause refers to it: `SELECT COALESCE(x, 0) AS x, COUNT(*) AS c FROM t GROUP BY x` groups by the input column on DuckDB, and BigQuery documents that a select alias overrides a `FROM` name there. An identifier on the target's reserved-word list, or one the target reads as a function without parentheses (such as `current_role`), is refused, for table names as well as column names (`increment` runs on DuckDB and is reserved on Snowflake). BigQuery table names are case-sensitive, so the case rule covers table names too. Duplicate output names are refused (DuckDB renames the second one in `CREATE TABLE AS`), and so is a `*` that cannot be expanded. Every output must be a plain column or carry an explicit alias: `SELECT id, COUNT(*) FROM orders GROUP BY id` is refused, because DuckDB names the second column `count_star()` and `CREATE TABLE AS` on BigQuery or Snowflake needs a name. A comparison, `IS NULL` or `NOT` that is the direct operand of another comparison or `IS NULL` is refused unless it is in parentheses: DuckDB reads `a = b IS NULL` as `(a = b) IS NULL`, and other engines may group it differently. A CTE or alias whose name is also a table the query reads is refused (DuckDB reads the real table in `WITH orders AS (SELECT id FROM orders) SELECT id FROM orders`; other engines may not). `==` parses to the same node as `=`, so only the token allowlist in item 1 refuses it. Unit tests compile with `CompilerConfig::default`, so an `@var` uses its default, not the run's `--var`, and the claim covers that SQL only. The claim covers `CREATE TABLE AS`. Views, dynamic tables and materialized views are `unverified`. The claim and the post-run checks cover every output column, including ones `expect` omits (the runner compares only the columns `expect.rows` names).
5. **What is executed.** The gate reads the SQL the runner sends to DuckDB, after macro expansion and `local_test_sql`. Project UDFs are `unverified` in v1. `time_interval` models and models with an incremental placeholder are `unverified` in v1, because the test SQL differs from the production statement. An ephemeral upstream is mocked by its fixture, and the claim covers only the model under test. A verdict is computed only when the SQL ran on DuckDB without error. `ran_on_duckdb` is set before execution, so it is not enough: a DuckDB run error is `unverified`, because the post-run checks cannot run. Every listed function must be a name a project cannot redefine (`udf.rs`, `BUILTIN_NAMES`, warning W051); a test pins that.

**Run-time checks.** The gate has the test's exact rows, so after the run it also checks values. Each DuckDB output column's type must be the recorded DuckDB type the derivation predicts, and each output value must fit the recorded target type. If either fails, the result is `unverified`. This matters: DuckDB 2.0.1 widens `SUM` over `BIGINT` to `HUGEINT`, where a warehouse that keeps `BIGINT` overflows. An entry whose intermediate values can overflow needs a bound check on the inputs. For `SUM`, the bound is per group, over the rows that reach that aggregate (after joins and CTEs, not the fixture rows). The sum of the positive values and the sum of the negative values must each fit the target type: a running sum can overflow even when the final sum fits. The gate computes both with a second DuckDB query over the aggregate's input. If that query fails, the result is `unverified`. An entry with no such check stays off the list.

The existing typechecker cannot supply item 3: most expression types are `Unknown` on a model's columns (see ADR-TYPES). The gate needs its own derivation over the listed constructs, which returns a type only when it can justify it. It must not change `ModelIr::typed_columns` or any diagnostic. This is the largest single piece of work here.

### 3. Typed inputs and a typed comparison

A test is `unverified` unless every input column the model reads has a declared type, **and the run used typed tables built from the types the gate used.** A verdict is never `verified` after a run on untyped data.

- Source of the type, in order: a type declared on the fixture, in the target's type names; else the schema cache for that upstream; else none.
- The entry key keeps the exact target type string. `RockyType` (ADR-TYPES §5) is not enough on its own: it can merge types that behave differently, such as a padded `CHAR(n)` and `STRING`. v1 admits only types that DuckDB can hold with every value round-tripping. The per-adapter write tables ADR-TYPES §5 requires are a dependency of Phase 0 where they do not exist yet.
- A fixture type that disagrees with the schema cache is reported, and the test is `unverified`.
- The fixture table is created with those types, and each value is checked to round-trip. A decimal written as a TOML float is refused if the float cannot carry it.
- An `expect` value must round-trip exactly through the output column's type, or the test **fails**, with or without the flag. A plain cast would create false passes: `CAST(1.5 AS INTEGER)` is `2`, so an expected `1.5` would match an actual `2`, and adding types to a failing test would turn it into a pass. The same holds for a fixture value that does not round-trip (`1.5` into an `INTEGER` column is stored as `2`): the test fails, it is never built with the lossy value. `NULL` equals `NULL`.
- Two cases. (a) No flag and no declared types: today's run, untyped, for every target. The verdict is always `unverified`, with the reason "fixtures ran untyped". (b) The test declares types, or `--strict-equivalence` is set: typed tables are built and the round-trip refusal applies. Under the flag, tables may be built from cached types, and the verdict names the cache. Without the flag, the schema cache never changes what runs. It only reports a disagreement with a declared type. Outside the flag, every other "refused" in this section reads `unverified`. The round-trip failure above is the exception: it fails the test in both modes. A DuckDB-only project's fixtures, comparison and SQL do not change, and a declared type there is ignored.
- An empty typed fixture creates an empty table (`fixture_to_sql` returns `None` for empty rows today).
- v1 refuses floating-point inputs and outputs, time-zone-aware timestamps, and `expect.ordered`. An ordered claim needs a total order, which needs a check of its own.

### 4. The v1 list is small

Candidates for the first list: column references, integer, decimal, string, boolean and date literals; `=`, `<>`, `<`, `>`, `AND`, `OR`, `NOT`, `IS NULL`; `CASE`; `COALESCE`; inner and left equi-joins; `GROUP BY` (each item a column reference: a literal or a column position such as `GROUP BY 1` is `unverified`, since BigQuery may refuse a literal there) with `COUNT`, `MIN`, `MAX`, and `SUM` over integers and decimals.

Not in v1: `WHERE`, `HAVING`, CTEs, subqueries and `DISTINCT` (unlisted, so `unverified` until they get entries), division, string concatenation, string functions, window functions, `LIMIT`, set operations, casts, date arithmetic, anything reading the clock or the session.

No entry is accepted on the strength of documentation. Each enters only through the suite.

**Session settings.** Rocky cannot see the user's warehouse session at test time. Each warehouse's list file names a finite set of settings that the suite varies (for Databricks, ANSI mode among them). A construct is listed only if its answer is the same across that set. A verified result assumes the default of every setting outside it, and the docs say so. Column and database collations are also invisible locally. A verified result assumes default collation, and the docs say so.

### 5. The differential suite

One live suite per warehouse, `#[ignore]`-gated like the existing `dialect_sweep_live.rs` tests.

- Each entry has a case set: its types, with `NULL`, boundary values, empty input, duplicate rows, case and trailing-space variants, non-ASCII text.
- A live run executes each case on the warehouse, in the production `CREATE TABLE AS` form, and writes `data/equivalence_<dialect>.txt`: the entry, the cases, **the warehouse's recorded answers, its result types and DuckDB's result types**, the warehouse version, the settings and the date. It is generated, never hand-edited (the `duckdb_signatures.txt` pattern).
- CI runs the DuckDB half on every PR and compares its answers with the recorded warehouse answers, and its types with the recorded DuckDB types. This needs no credentials. A DuckDB version bump runs the same comparison offline and fails only when an answer changes.
- CI cannot re-check the recorded warehouse answers. They go stale when the vendor ships a change. The live suite is re-run before an engine release that changes the list, and the verified output names the date of the evidence.
- A warehouse with no list file has no verified results. One warehouse's list says nothing about another.
- Evidence has a maximum age. Past it (the value is set in Phase 3, and is an open point until then), the verdict is `unverified`, even if the list is unchanged.

Mutation rule: for each gate refusal there is a test that fails if the refusal is removed.

### 6. Output and flags

- `dialect` keeps its three `status` values. No new enum variant (widening an engine enum breaks a released SDK).
- `UnitTestDialect` gains one optional field, `equivalence`: `{ verdict: "verified" | "unverified", reasons: [...], evidence_date }`. It is present whenever the target's adapter has a gate, with or without a list file (Phase 2 ships the gate with an empty list, so every verdict carries reasons). It is absent for an adapter with no gate. `evidence_date` is absent when no list file exists. This needs the codegen cascade (`just codegen`, fixtures).
- A DuckDB-only model: unchanged, no gate.
- `multiple_targets`: always `unverified` in v1. Types are declared in one target's type names, and `evidence_date` is one value, so a model with two targets has no single set of either.
- `unresolved_target` and adapters with no list: never `verified`.
- `rocky test` default: unchanged. The test runs on today's untyped fixtures and comparison and is marked; the verdict is added. Nothing in §3 changes what runs without the flag, except for a test that declares its own types (§3 case b).
- The verdict has two values only. Adding a third later would widen an enum. The names follow `IntentVerdict` (`unverified`).
- A new opt-in flag, `--strict-equivalence` (MCP argument `strict_equivalence`), conflicts with `--declarative` and `--strict-dialect`. It refuses every test that carries a `dialect` notice and is not `verified`, including one with no `equivalence` field and one with an unresolved target. DuckDB-only tests run. Because `verified` needs post-run checks, the flag runs the test and refuses it afterwards. Such a test reports `refused: true` and `passed: false`, puts the reason in `error` and in `equivalence.reasons`, keeps `ran_on_duckdb: true`, and keeps any `mismatches`. When a test both mismatches and is `unverified`, the mismatch is reported first in `error` and the refusal reason is appended. The doc comment on `UnitTestDialect.refused` ("refused instead of running it") changes to cover both refusals, and the generated TypeScript comment follows via `just codegen`. `dialect_warning` names this flag's refusals before its "ran on DuckDB" message, and `rocky fulfill` must not read them as `strict_dialect` refusals. Its help says it is weaker than `--strict-dialect`.
- #2765 shipped a `[fulfill] strict_dialect` key. This ADR adds no matching `strict_equivalence` key in v1. That is deferred, and `rocky fulfill` gets the verdict only.
- `--strict-dialect` keeps its meaning (refuse every non-DuckDB test), so a list defect cannot turn an existing refusal into a pass (Open question Q2).
- `rocky ci` runs no `[[test]]` blocks today, so it gets no verdict and no flag. Adding unit tests to `rocky ci` is outside this ADR.
- The MCP `test` tool and `rocky fulfill` carry the verdict through `test_output` (see #2765).

---

## Consequences

- A user gets a local answer for simple models, and a named reason for the rest.
- Early coverage will be low. Division, strings, casts and dates are common, and all start outside the list.
- The maximum age of evidence can turn a strict CI job red with no code change.
- Each new entry costs a live run. The warehouse half is evidence at a date, not a guarantee.
- A wrong list entry, derivation or comparison rule produces a false pass. This is the main risk, and it is why the walk is fail-closed, the entries are typed and values are checked after the run.

**Does not close:** correctness of the incremental or partitioned form; collation differences; UDFs; any warehouse without a suite.

### Phases

| Phase | Content | Size |
|---|---|---|
| 0 | Fixture types, typed fixture and `expect` tables, the type write tables they need | M |
| 1 | Harness that runs a model with its fixtures on the first warehouse. The suite needs it, and a warehouse-executed test mode would reuse it | M |
| 2 | Gate with an empty list (all `unverified`, with reasons), output field | M |
| 3 | Suite for the first warehouse, v1 list, `--strict-equivalence` | L |
| 4 | Rewrite rules, one per construct; more entries; second warehouse | per item |

Phase 2 on its own tells users why their SQL cannot be checked. Counting those reasons over real projects orders Phases 3 and 4.

---

## Alternatives considered

**Run the unit test on the warehouse.** Send the model with its fixtures as inline rows, in the target dialect. `fixture_to_sql` already takes a dialect. The answer is the warehouse's own, with no list and no translation, and it covers nearly all SQL. It costs credentials, network, warehouse time, and a safe rewrite of table references: a reference that is missed would read real data, so it must fail closed. It does not serve a CI job without warehouse access. It is not exclusive with this ADR (Open question Q1).

**Use or extend `transpile.rs`.** Rejected. Text replacement cannot see types, and a translation is not evidence of equal behaviour.

**A third-party transpiler.** Rejected for the same reason. It could propose rewrites in Phase 4, each still checked by the suite.

**A list of functions and types only** (the issue's wording). Rejected: see the table above.

---

## Validation

- Exhaustive-match walk: adding a node variant or a struct field fails the build.
- One refusal test per gate rule, each checked by mutation.
- The differential suite, per warehouse, and the DuckDB replay in CI.
- A DuckDB project's output and SQL stay unchanged (assert the SQL text).

---

## Open questions for ratification

| # | Question | Recommendation | Decides |
|---|---|---|---|
| Q1 | Warehouse-executed unit tests, the local gate, or both, and in what order? | Typed fixtures (Phase 0), then the warehouse harness, then the local gate. Offering warehouse execution as a `rocky test` mode is a separate decision. | Maintainer for the mode; the build order is an agent call. |
| Q2 | What happens to an `unverified` test? | Default runs and marks, as today. `--strict-equivalence` refuses. The issue's wording ("run only when provably the same") would instead stop running them by default. | Maintainer |
| Q3 | Which warehouse first? | Databricks, weakly: `parse_sql` already reads SQL with `DatabricksDialect`. Against it: Databricks may differ from DuckDB's lexing more than the others (double-quoted strings, backslashes, number suffixes), and ANSI mode doubles the suite. | Advisor-ruled |
| Q4 | Say "verified" with a date, or "proven"? | "Verified", with the negative value `unverified`. | Maintainer |

## Least confident about

That the type derivation and the comparison rules admit no false pass. They are new code with no precedent here, and the differential suite tests list entries, not them. The post-run type and value checks in §2 narrow this.

Also unmeasured: whether the v1 list covers enough real models to be worth building, and whether users have warehouse credentials where they run `rocky test`. Running the walk without types over the playground and a dbt-import corpus, before Phase 0, gives an upper bound on coverage.

## Most important thing possibly missed

Warehouse-side state that nothing local detects: collation, session policy, and settings outside the named set. A difference that no case set exercises, such as rounding at a precision edge inside an aggregate, can also pass.
