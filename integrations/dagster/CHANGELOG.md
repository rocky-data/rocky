# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.76.0] — 2026-12-30

Pairs with engine 1.99.0. The floor stays `rocky-sdk>=0.35.0`. Install 0.37.0 to read the new `approved_by`, `checks_toml` and `stored_bytes` fields.

### Fixed

- When an asset group runs several filters and a later `rocky run` raises, the step now reports the materializations and checks of the filters that finished, then fails with the original error. Before, they were lost, so Dagster showed nothing for tables that were built.
- With `satisfy_empty_outputs`, a run that stopped early (a raised error or a quota breach) no longer stamps a zero-row materialization for tables it never reached. Only tables the engine reported as pruned get one.
- The `RockyComponent` state write now fails when `rocky compile` or `rocky optimize` prints JSON that does not match the schema, which usually means the `rocky` binary and `dagster-rocky` versions do not match. Before, the mismatch was only logged as a warning, and the checks and freshness built from that output disappeared. A missing binary, a timeout, a failed command with no JSON, and output that is not valid JSON still log a warning and leave the slot out. With `discover_on_missing_state` and without `strict_build`, a failed first state write is logged and the code server loads no assets, so set `strict_build` to fail the load instead.

## [1.75.0] — 2026-12-01

Pairs with engine 1.97.0. Needs `rocky-sdk>=0.35.0`, so the floor rises from `0.29.0`.

### Fixed

- The contract checks now fail on the engine's `E062` (a repeated output name the contract constrains) and `E063` (`[rules] no_extra_columns`). Before, both were unmapped and dropped, so the check passed on a violated contract. `no_extra_columns` alone now turns the column-constraints check on, and an `E062` on a contract with only `required` or `protected` fails that check.

### Changed

- With engine 1.93.0, rocky-sdk 0.32.0 and older reject the new AI-token cost units, so `RockyResource.cost_by_product()` and `product_status()` raise once a month records an AI call. The new floor fixes this.
- With engine 1.96.0 and later, a project with a model whose SQL does not parse now makes `compile` raise, through rocky-sdk 0.35.0, instead of returning a result with models missing.

## [1.74.0] — 2026-10-23

Pairs with engine 1.89.0. Needs `rocky-sdk>=0.29.0`, so the floor rises from `0.28.0`.

### Added

- `RockyResource.cost_by_product(month)` delegates to `RockyClient.cost_by_product` (`rocky cost --month YYYY-MM --by product`).
- `rocky_source_sensor` stands down when the Rocky pipeline starts its own Fivetran syncs (`rocky discover` reports `sync_trigger: true`). Rocky advances each connector's `last_sync_at` itself in that case, so reacting to it would start a second run for every sync. The sensor still advances its cursor, emits no `RunRequest` and skips the tick with a reason. Pass `include_rocky_triggered=True` to keep the old behaviour. A sync that Fivetran starts on its own schedule no longer fires the sensor for such a pipeline; the next Rocky run picks it up. `DiscoverResult.sync_trigger` needs `rocky-sdk` with the field; an older binary or SDK reads as `False` and the sensor is unchanged. The other direction of skew is not covered: a new engine with an older `dagster-rocky` has no stand-down, so its sensor keeps firing a second run for every sync Rocky starts. Upgrade `dagster-rocky` together with the engine, or set `trigger = false` on pipelines that a sensor watches.

## [1.73.0] — 2026-10-21

Pairs with engine 1.88.0. Needs `rocky-sdk>=0.28.0`, so the floor rises from `0.27.0`.

### Added

- The re-exported `ProductStatusOutput` gains an optional `delivery`, and `ProductSpec` gains `deliver_by` and `timezone`. These come from the generated `rocky-sdk` models; nothing in the resource reads them yet.

## [1.72.0] — 2026-10-20

Pairs with engine 1.87.0. Needs `rocky-sdk>=0.27.0`, so the floor rises from `0.26.0`.

### Changed

- `freshness_policy_from_model` reads the engine's new freshness grammar. A model's `FreshnessPolicy` window is the smaller of its `warn_after` and `error_after`, or the deprecated `max_lag_seconds`. A model with no usable level gets no policy.
- The scaffolded `rocky.toml` comments out `error_after = "24h"` for pipeline freshness, in place of `threshold_seconds = 86400`.

## [1.71.0] — 2026-10-17

### Changed

- `state_path` on `RockyResource` and `RockyComponent` now defaults to `None`. The `--state-path` flag is omitted, so the engine resolves the state file itself. Before, the default was `.rocky-state.redb`. An explicit value still works. This needs `rocky-sdk>=0.26.0`, so the floor rises from `0.18.0`.

### Fixed

- `RockyComponent.write_state_to_path` keeps the existing state file when `rocky discover` fails, and logs a warning. It writes an empty discover envelope only when no state file exists yet. This covers only local-filesystem state management. The versioned-storage and code-server flows write to a new temporary path each time, so a failed `discover` there still writes an empty envelope.

## [1.70.0] — 2026-10-09

Pairs with engine 1.80.0. Works with `rocky-sdk` 0.18.0 or later.

### Fixed

- **Strict contracts fail the contract check.** With `--strict-contracts` or `[contracts] strict = true`, engine 1.80.0 reports a contract type it cannot check as the error `E059`. The contract checks map it to `contract_column_constraints`. Without the mapping, the check passed although the compile reported the error.

## [1.69.0] — 2026-10-07

Pairs with engine 1.77.0 and `rocky-sdk` 0.18.0.

### Added

- **`RockyResource.package_list()`** returns the dbt packages vendored with `rocky package` (`PackageListOutput`), including locally edited files. The mutating `package` verbs stay on `rocky_sdk.RockyClient`: they rewrite model files, which is a development step, not an orchestration step.

### Fixed

- Pipes mode no longer fails the step when a declared check gets no result from Rocky. `RockyResource` sends its declared checks to the engine (`rocky_declared_checks` in the Pipes extras) and maps the engine's not-evaluated rows to failing warnings; a pruned table keeps its previous result. An engine older than this change sends no rows, and the check reports no verdict, never a pass. (#2160)
- **DAG assets skip ephemeral models.** `build_dag_specs` / `build_dag_multi_assets` no longer create an asset for a `type = "ephemeral"` transformation node, which `rocky run --model` refuses with `E038`. A consumer's dependency and column lineage on an ephemeral model map to that model's own upstreams.
- **Derived-model assets skip ephemeral models.** With `surface_derived_models = true`, `build_model_specs` no longer creates an asset for a `type = "ephemeral"` model from `rocky compile`. A consumer depends on the ephemeral model's own upstreams instead, transitively, as in the DAG assets.
- **Chained models in one DAG multi-asset run in dependency order.** `build_dag_multi_assets` ran and yielded the selected models in set order. When two chained transformation models shared a group, Dagster could raise `DagsterInvariantViolationError` (an asset yielded before its dependency), and the downstream model could run against stale data. The group now runs its models in a stable topological order.

### Changed

- **The `rocky-sdk` floor rises to `>=0.18.0`**: `RockyResource.package_list()` calls `RockyClient.package_list`, which 0.17.0 does not have.

## [1.68.0] — 2026-10-03

Pairs with engine 1.76.0 and `rocky-sdk` 0.17.0.

### Added

- **`RockyResource.reconcile_watermark(pipeline, *, tables=None, dry_run=False)`** runs `rocky state reconcile-watermark` through `RockyClient`, with the usual `RockyError` to `dagster.Failure` translation. (#1814)

### Changed

- **The `rocky-sdk` floor rises to `>=0.17.0`**: `resource.py` imports `ReconcileWatermarkOutput`, which 0.16.0 does not have.
- **Breaking: upgrade the engine to 1.76.0 together with this release.** Through `rocky-sdk` 0.17.0, `plan_promote()` cannot parse a non-empty promote plan from engine 1.75.0 or earlier.
- Dependencies: urllib3 2.8.0 (security fixes). (#2224)

## [1.67.0] — 2026-09-30

Pairs with engine 1.75.0 and `rocky-sdk` 0.16.0.

### Added

- **`anomaly_evaluation_results(run_result, *, key_resolver)` yields the anomaly check's verdict for every table the detector considered.** It is exported from `dagster_rocky`. A table the detector evaluated and found clean yields a passing `row_count_anomaly` result. A table it did not evaluate yields `passed=False` with severity `WARN`, `status="not_evaluated"` and the engine's reason in `rocky/reason`. `RockyComponent` calls it after the anomaly results, so a table that has an anomaly keeps its failing result. (#1790)

### Changed

- **`row_count_anomaly` is no longer green when the detector never ran.** The check was in `PASS_BY_ABSENCE_CHECK_NAMES` on the reasoning that the engine reports an anomaly only when it has one, so silence is clean. That holds only if the producer is unconditional, and this one is not: with `row_count = false`, no state store, an unmeasured count or an unreadable history, no detector runs and the check was badged green anyway (#1790). The engine now reports per table whether it evaluated one (`RunResult.anomaly_evaluated`), so an evaluated table with no anomaly passes, and a table the detector skipped reports `passed=False` with severity WARN, `status="not_evaluated"` and the engine's reason. A table with an anomaly keeps its existing failing result. **On upgrade: a check that was green can turn amber** — on any pipeline where the detector was not running, and against an engine too old to send the new field. `compliance_exception` stays a pass-by-absence check: a crashed `rocky compliance` already yields an explicit not-evaluated result rather than nothing. (#1790)
- **The engine floor is 1.35.0, and the "no plan_id" failure says so.** `MIN_ROCKY_VERSION` (re-exported from `rocky-sdk`) moves from `1.34.0` to `1.35.0`, which is the engine that first gave replication-only projects a content-addressed `plan_id`, so a 1.34.x binary is refused up front instead of failing inside `run_pipes` after passing the check. The constant ships in `rocky-sdk` 0.16.0, which this release now requires. The `dg.Failure` raised when `rocky plan` emits no `plan_id` also names `engine-v1.35+` rather than `1.34+`, so it no longer tells a user to install a version they already have. (#1984)
- **The `rocky-sdk` floor rises from `>=0.15.0` to `>=0.16.0`. With `rocky-sdk` 0.15.0, the row-count anomaly check fails when it runs.** `anomaly_evaluation_results` reads `RunResult.anomaly_evaluated`, which `rocky-sdk` 0.15.0 does not define. So `import dagster_rocky` still works, but a run result that reaches the check raises `AttributeError`. `rocky-sdk` 0.16.0 is also the release that carries the `MIN_ROCKY_VERSION` of `1.35.0` this package re-exports. The engine-floor entry above says that refusal needs this floor to be raised. This release raises it. Upgrade `rocky-sdk` in the same step. (#1984, #1790)

### Fixed

- **`init_rocky_project()` writes a `rocky.toml` the engine accepts.** The scaffold's template used the top-level `[source]`, `[warehouse]`, `[target]`, `[replication]` and `[checks]` tables that no current engine reads: `rocky validate` failed on it with `V001 unknown field 'checks'`, so a scaffolded project could never validate or run. Its header and README also said `rocky run --config rocky.toml`, which exits 2 because `--config` is a global flag and belongs before the verb. The template now declares `[adapter]` plus `[pipeline.main]`, a `full_refresh` copy of every `src__*` schema with `row_count` and `column_match` checks, so no source column is required; the incremental strategy and the freshness check stay in the file as a commented opt-in that names the load-timestamp column they need. Validated against engine 1.74.0 and run twice on a seeded DuckDB source with matching counts. Both command lines put `--config` first; the README's install one-liner points at `engine/install.sh` on `main`, because the release-asset URL it used returns 404, and its Fivetran link points at the docs site instead of a README that does not exist. The scaffold also writes a `.gitignore` for the DuckDB file, `.rocky/` and the state store that the first run creates. (#1991)
- **A Pipes `drift` check result now arrives as an `AssetObservation`, matching the streaming path.** `drift` (`DRIFT_CHECK_NAME`) is intentionally never a declared check spec, so left to the generic undeclared-check handling it would fall into `_undeclared_check_observation`'s "declared specs are stale, refresh the state" warning — the wrong diagnosis for a check that was never meant to be declared. The new `_drift_pipes_result_to_observation` converts it instead: `rocky/drift_action` / `rocky/drift_reason` / `rocky/drift_table` metadata, same as `drift_observations` on the streaming side (run-level `rocky/drift_tables_checked` / `rocky/drift_tables_drifted` aggregates aren't included — not available on a single Pipes check message). (#2073)
- **`execution_mode="pipes"` now actually delivers its events, and stops printing a misleading warning on every run — three engine-side bugs (#2163, #2159, #2166); no source change here for any of them.** All three meant every Pipes-launched run either did nothing over the wire, crashed decoding the first message, or logged "[pipes] did not receive any messages from external process" even on a run where everything else worked — see the engine CHANGELOG for the full detail. Practically: before upgrading the engine, `run_pipes()` and `RockyComponent(execution_mode="pipes")` looked idle or failed for reasons that had nothing to do with your `rocky.toml`; a plain `run_pipes()` call on an asset with no declared check specs went silently green with nothing reported, and a `RockyComponent` in pipes mode failed its step on every run because none of its declared checks ever got an answer. After upgrading the engine, real materializations and check results arrive, a run failure you were not previously seeing may now surface, and that warning stops appearing on a healthy run. This package's own test suite gained three tests in `test_pipes_mode.py` that drive Dagster's real message-decoding path (not a mock) against message streams captured from real engine launches, to catch a regression on any side of that wire format again. (engine #2163, #2159, #2166)

## [1.66.0] — 2026-09-12

Pairs with engine 1.74.0 and `rocky-sdk` 0.15.0.

### Added

- **`RockyResource` gains `product_list()`, `product_journal()` and `schedule_spool()`.** Each delegates to the `RockyClient` method of the same name and returns its typed result: `ProductListOutput`, `ProductJournalOutput` or `ScheduleSpoolOutput`. A client error is raised as a `dagster.Failure`. `schedule_spool()` lets a sensor tell an idle queue from demands piling up. `GET /api/v1/schedule` shows only the demands a tick has already claimed. (#1677, #1686, #1899)

  They need engine 1.74.0. None of the three verbs is in engine 1.73.0, and the SDK's `MIN_ROCKY_VERSION = "1.34.0"` check does not catch this. Against an older binary the call fails at the CLI.

### Changed

- **The `rocky-sdk` floor rises from `>=0.13.0` to `>=0.15.0`. An older SDK stops `dagster_rocky` from importing at all.** `resource.py` imports `ProductJournalOutput`, `ProductListOutput` and `ScheduleSpoolOutput` by name at module level, and `dagster_rocky/__init__.py` imports `resource.py`. None of the three exists in `rocky-sdk` 0.14.0. So with 0.14.0 installed, plain `import dagster_rocky` raises `ImportError`. The component also reads `RunResult.check_gate_failed`, which 0.14.0 does not have. Upgrade `rocky-sdk` in the same step.

- Regenerated test fixtures for engine 1.74.0. The state-store schema is v30, and the `doctor` fixtures report `state schema v30 matches this binary`. The `compile`, `ci`, `contracts/compile` and `test` fixtures carry the reworded `I003` suggestion. `test` and `lineage/test` carry the new top-level `diagnostics` list.

### Fixed

- **In the default `streaming` mode, a check-gated Rocky run on source assets no longer finishes as a green Dagster step when no failing asset check explains it.** Since #1671 the engine fails a run on its error-severity checks and sets `check_gate_failed`. `RockyClient.run` passes `allow_partial=True`, so that run came back as a parsed result, not an error. Nothing in this package read the flag. So a gated run could finish green, for example when the failing check's asset was outside the step's selection. A `cross_source_overlap` verdict lands on one sibling, chosen by materialization order, so a partial selection can miss it.

  Now, in the default `streaming` mode:
  - The step log carries an error line when `check_gate_failed` is set.
  - A failing check on an asset outside the selection is logged as a warning that names it. Before, it was dropped without a word.
  - After it yields every result, the step raises `dagster.Failure` if the gate stands and no failing asset check was yielded. The message lists the failing checks it could not report, or says that none reached the step.

  The backstop stays quiet when a failing asset check is visible, so an ordinary failed check is not reported twice. It also fires on a resumed run that inherited a standing gate, whose own `check_results` are clean. Transformation-model assets get the error line but not the backstop. `pipes` mode is unchanged by this fix. (#1753)

- **A declared check the engine did not produce no longer reports as passed.** In `streaming` mode, the placeholder pass reported such a check as `passed=True` on any materialized table. Its metadata said "not produced by rocky", but the badge showed a pass. Now a missing *measurement* reports `passed=False` at `WARN`. This covers `row_count`, `column_match`, `freshness` when it is declared, and configured checks surfaced with `surface_configured_checks: true`. Group checks such as `cross_source_overlap` are handled earlier and are unaffected. The two *event* checks, `row_count_anomaly` and `compliance_exception`, still pass when the engine sends nothing, because the engine emits them only when it has something to report. An unmaterialized table keeps its "table not materialized" placeholder, unchanged.

  **This turns some green badges into warnings.** `row_count` and `column_match` are declared on every asset, and both can be switched off in `rocky.toml`. A table whose run did not produce them now shows a warning instead of a pass. `rocky discover` does not expose those two toggles, so Dagster cannot tell "switched off" from "not measured". (#1782)

- **A compliance scan that crashed now reports "not evaluated", not passed.** With `surface_compliance: true`, a `rocky compliance` failure was logged and swallowed. Nothing was reported for `compliance_exception`, so in `streaming` mode the placeholder reported it green: for an event check, the engine sending nothing reads as clean. Now each selected asset gets a `compliance_exception` result with `passed=False` at `WARN`. Its metadata carries `status: not_evaluated`, and the failure goes in `reason`. This applies in both execution modes. The materialization still succeeds: a failed governance read degrades a check, it does not fail the run. (#1896)

  `row_count_anomaly` has the same shape and is not fixed. When the engine's anomaly detector does not run, for example with `row_count = false`, the check still reports green. #1790 stays open for it.

- **A check result Rocky produced but the component never declared no longer fails the step in `pipes` mode, and no longer vanishes in `streaming` mode.** The two paths did different things with the same input. `streaming` dropped the result without a word. `pipes` handed it to Dagster, which raised `DagsterInvariantViolationError` — "Received unexpected AssetCheckResult" — and failed the whole step. Adding `[checks.freshness]` to `rocky.toml` without refreshing the component state was enough to reach it.

  Both paths now filter on the same `(asset_key, check_name)` set. A result with no declared spec is logged as a warning that names the asset, the check, the verdict and the likely cause, and its verdict is recorded as an `AssetObservation` on the asset. An observation cannot gate a run and no asset-check alert fires on it — declare the spec for that — but the value is on the asset's timeline instead of nowhere. Refresh the component state after editing `[checks]` in `rocky.toml`; a non-default check also needs `surface_configured_checks: true`. (#1673)

- **A failed `cross_source_overlap` check is now visible in Dagster.** It reached nobody before. Two rules cancelled it out: the component excluded `cross_source_overlap` from its declared check specs, and the emit side dropped any result whose check was not declared. An operator saw the run degrade with no named check to explain it.

  The check is now declared, and it is declared only on assets whose Rocky source type its name targets — the engine's projection is keyed by table name alone, so `cross_source_overlap:duckdb.orders` used to be a candidate for a `postgres.orders` asset too. `cross_source_overlap` is a *group* check: the engine evaluates it once per sibling group and reports the verdict on the sibling it copied first, which is not knowable when the specs are built. The siblings that did not carry this run's verdict report **nothing** for that check, plus one INFO line naming the sibling that did. A check that never ran must not read green — and it must not read amber either, which on a three-sibling group would be two permanent warning failures on every run. Dagster already has a state for this: a declared check with no evaluation stays `PLANNED` for the run and resolves to `SKIPPED` once the run finishes without failing. **Note what that means for asset health, which the first version of this entry got wrong:** a `SKIPPED` latest check does not leave the badge blank — `AssetCheckHealthState` falls back to the last *completed* record, so the previous run's verdict is presented as current health. A sibling that once carried a failing overlap therefore stays degraded on every run it is not the carrier, including after the overlap is fixed, because a clean run writes a completed record only on the new carrier and the carrier is materialization order. #1728 tracked this and is now closed; the behaviour described here is unchanged.

  The check's own numbers now reach the UI too: `overlap_count`, `contributing_tables` and a sample of the overlapping keys. So does `not_evaluated` — the reason the engine gives when it declines to run a check, on every check kind, which is the difference between "no overlap" and "never measured". Needs `surface_configured_checks: true` on the component. (#1669)

- **A project whose `rocky discover` state reports no `[checks.freshness]` no longer shows a `freshness` check on its assets. It used to show one, and it was green.** The engine emits a `freshness` result only when `rocky.toml` declares `[checks.freshness]`. `RockyComponent` declared the check spec on every asset anyway, so on every materialized table the placeholder pass reported `freshness` as `passed=True` with the status "not produced by rocky". The badge was green for a check that never ran. The spec is now declared only when `rocky discover` reports a freshness config — the same condition that already decides the pipeline-level Dagster `FreshnessPolicy`. A per-model `[freshness]` frontmatter still gives that one asset a `FreshnessPolicy`; it never produced a `freshness` check result, so it does not bring the check back.

  **This removes a check from your assets.** Anything that selects `freshness` by name — an asset-check selection, a job, an alert, a sensor — stops matching on a project that never configured freshness. Add `[checks.freshness]` to `rocky.toml` to get the check back, and refresh the component state so `rocky discover` reports it.

  **Refresh the state whenever you change `[checks]`.** The component's state key is the config path, not the file's contents, so editing `rocky.toml` does not refresh the cache. If you REMOVE `[checks.freshness]` and do not refresh, the spec stays declared and the check keeps reporting the same false green. Gating on the discover projection cannot close that half.

  `row_count` and `column_match` can also be switched off in `rocky.toml`. `rocky discover` exposes no toggle for them, so Dagster cannot tell they were switched off; that needs an engine change. Until then, #1782 reports a table whose run did not produce them as a warning, not a false green. (#1645)

- **A contract whose model the compiler did not find no longer reports green.** `rocky compile` emits `W011` when a `.contract.toml` names a model the project does not contain, and it emits that *instead of* validating, so none of the `E010`-`E014` violation codes can follow. Dagster mapped neither, and an unmapped code was dropped, so every declared contract check for that model passed. The usual way in is a rename: the contract file still names `orders`, a source table is still called `orders` so the check specs are declared, and the compiled project has no such model. Each declared check now fails at `WARN` and carries `rocky/contract_model_not_found`, matching how a missing compile result is reported. (#1644)

- **A contract check now fails as "not verified" when there is no `rocky compile` output. Before, it passed.** `RockyComponent` caches `rocky compile` when it writes its state. That step is best-effort: if the binary is missing, the compile times out or crashes, or `models_dir` does not exist, the `compile` slot is left out of the state and the component keeps working. Contract checks read their verdict from that slot's diagnostics. A missing slot read as an empty list, and an empty list means "nothing to report", so every declared contract check went green with no compile behind it.

  The two cases are now told apart. With a cached compile and no diagnostics for the model, the check passes as before. With no cached compile, each declared contract check reports `passed=False` at `WARN` severity, with `rocky/compile_missing = true` and a `status` that says why. The run logs a warning too. Refresh the state after `rocky compile` succeeds to clear it. (#1619)

  For hand-rolled assets, `contract_check_results_from_diagnostics()` now accepts `diagnostics=None` to mean "no compile output". An empty list keeps its old meaning. `CONTRACT_COMPILE_MISSING_METADATA_KEY` is exported.

- **In the default `streaming` mode, a source asset with a matching `.contract.toml` no longer fails its run with `returned an output ... multiple times`.** The placeholder pass that covers declared checks the engine did not produce also covered the contract checks, and reported each one as passing ("not produced by rocky"). The contract pass then reported the same check a second time, and Dagster failed the step. The contract results are now built first and the placeholder pass skips them, so each contract check is reported exactly once. Only `execution_mode="streaming"` was affected; `"pipes"` has no placeholder pass. (#1619)

## [1.65.0] — 2026-09-03

Pairs with engine 1.73.0 and `rocky-sdk` 0.14.0. The `rocky-sdk>=0.13.0` floor is unchanged: nothing here reads a field that 0.13.0 lacks.

### Changed

- **`I003` maps to the contract column-constraints check.** The engine now reports a contract-typed column whose type it could not infer (`I003`, informational). The check keeps passing and the code is listed in the check's metadata, next to `W010`, so an operator can see which contract columns the compiler could not confirm.
- Regenerated test fixtures for engine 1.73.0: the state-store schema is v23, the `compile` and `ci` fixtures carry the `I003` diagnostic, and the `doctor` fixtures report `state schema v23 matches this binary`.

## [1.64.0] — 2026-08-26

### Added

- **`RockyResource` gains four `product_*` methods.** `product_verify()`, `product_compile()`, `product_approve()` and `product_status()` each take a product name and run the matching `rocky product <verb>`. They return the typed results `ProductVerifyOutput`, `ProductCompileOutput`, `ProductApproveOutput` and `ProductStatusOutput`, all re-exported from `dagster_rocky.types`.

  **`product_verify()` does not raise on a bad posture — read `status`, not the exit code.** The CLI exits 1 or 2 on `needs_input` and `fail`, but still prints the full JSON report, so the SDK reads it anyway. `result.status` is `pass` / `needs_input` / `fail`; on `needs_input`, `result.paste_block` carries the corrected `[policy]` block to put in `rocky.toml`. The other three methods behave like every sibling: a non-zero exit becomes a `dagster.Failure`.

  `rocky product` is a new engine subcommand — engine-v1.71.0 does not have it. The SDK's minimum-binary check is `MIN_ROCKY_VERSION = "1.34.0"`, far below any engine that has these verbs, so it does not catch this. Against an older binary the call fails at the CLI, not at the version check. (#1483)

### Changed

- **The `rocky-sdk` floor rises from `>=0.12.0` to `>=0.13.0`. An older SDK stops `dagster_rocky` importing at all.** The four product result types are generated in the SDK, and `dagster_rocky.types` re-exports the SDK's surface. `resource.py` imports the four names at module level, and `dagster_rocky/__init__.py` imports `resource.py` — so with `rocky-sdk` 0.12.0 installed, plain `import dagster_rocky` raises `ImportError: cannot import name 'ProductApproveOutput'`. This is not confined to the new methods; nothing in the package loads. Upgrade `rocky-sdk` in the same step. (#1483)

### Fixed

- **A `no_new_nullable` contract violation now fails its asset check. On 1.63.0 it reported a pass.** Up to engine-v1.71.0 the engine parsed `[rules] no_new_nullable` and enforced nothing, so no diagnostic ever reached the check and the check was green by default. The engine now raises **E014** for a nullable output column that the contract does not declare in `[[columns]]`.

  `dagster-rocky` maps each contract diagnostic to a check by its code, and **drops any code it does not know, silently**. E014 was not in that map. Meanwhile `contract_column_constraints` is switched on as soon as `no_new_nullable` is set. So `dagster-rocky` 1.63.0 paired with the new engine emits that check, reports it **passing**, and the contract is being violated the whole time. Upgrade the engine and this package together, or that pairing gives you a false green. E014 is now mapped to `contract_column_constraints`.

  On upgrade: a project that sets `no_new_nullable = true` and outputs an undeclared nullable column now sees that asset check **fail** where it used to pass. That is the fix working. `no_new_nullable` defaults to false, so a project that never set it is unaffected. (#1467)

## [1.63.0] — 2026-08-18

### Added

- **`RockyResource.review_status()`** — mirrors the SDK method, so a Dagster op can check whether a plan is approved before applying it. (#1472)

### Fixed

- **A project with two or more transformation pipelines can now produce an asset graph.** `RockyComponent` caches `rocky.dag(...)`, and that call forced a whole-project `--models`, which the engine refuses on a multi-transformation project — so definitions failed to build at all. The DAG call now lets each pipeline resolve its own models root. (#1348)

- **Transformation assets execute under their own pipeline.** `run_model` is called with `pipeline=node.pipeline`, so the engine resolves the pipeline the node was discovered in rather than a project-wide root. A node whose `pipeline` is unset falls back to the previous behaviour. (#1348, #1292)

## [1.62.0] — 2026-08-11

### Changed

- **The build backend is now bounded: `hatchling>=1.30.1,<1.32`.** Same reason as `rocky-sdk`: hatchling 1.32.0 (2026-08-11) emits `Metadata-Version: 2.5`, which the twine in our pinned publish action rejects at upload. `dagster-release` uses that same action, so it would have failed identically. Runtime dependencies are unaffected — this constrains only how the wheel is built. (#1420)

- Development dependencies refreshed (ruff 0.15.18 → 0.16.2, `tqdm`, `tomlkit`, `pytz`, `tzdata`, `typing-extensions`, `platformdirs`). The `rocky-sdk>=0.9.1` floor is unchanged. (#1420)

### Fixed

- **`run_streaming()` and `run_pipes()` can select a pipeline.** Both methods now
  accept the same `pipeline=` keyword as buffered `run()`. Streaming forwards it
  to `rocky run --pipeline`; Pipes persists it through `rocky plan --pipeline`.
  This restores both execution modes for projects with multiple pipelines. (#1401)

- **Two DAG nodes resolving to one Dagster asset key are refused, with a message that names them.** The engine deliberately permits the same `catalog.schema.table` on two different adapters — `reject_duplicate_physical_targets` keys on `(adapter, target)` — while the default translator keys a transformation asset on the target triple alone, and neither `DagNodeOutput` nor `TargetConfig` carries the adapter, so the collision cannot be expressed in an asset key at all. Dagster did catch this, but only at repository build and only because the specs differ (`rocky/node_id` is stamped into each), and its `Received conflicting AssetSpecs with the same key` names neither the models, nor their pipelines, nor the adapters that make the project legal upstream. `build_dag_specs` now refuses as soon as the keys are known, listing each colliding key with its node ids and pipelines. The check runs **after** the translator, keyed on what it returned, so a project that already disambiguates with a custom `get_dag_node_asset_key` is unaffected. (#1349)

- **A failing `rocky dag` no longer loads the legacy graph in its place.** `_dag_payload` caught every exception and omitted the DAG slot, and the loader read a missing slot as "this cache predates DAG mode" and fell back to the discover-based graph. That fallback is not a degraded version of the real graph — it has different assets and different dependencies — so a project whose DAG could not be built got a code location that loaded, looked plausible, and materialized a plan the project does not describe, behind a log warning.

  The write now records **provenance** for the DAG slot (`dag_status`: `success` / `failed` / `disabled`), and the loader branches on it. A recorded failure refuses. So does a state written with `dag_mode` **off** and then loaded with it on — the state key is `RockyComponent[<config_path>]` and does not include `dag_mode`, so turning the mode on does not by itself invalidate the cache, and treating that state as a pre-DAG payload reintroduced the same wrong-graph bug by another route. Under `strict_build` the write re-raises instead of persisting, matching the discover slot: in `dag_mode` the DAG slot *is* the asset graph, not one of the best-effort augmentation slots. A `dag_status` the writer never emits — an unrecognised value, a non-string, or a key present with a JSON null — also refuses rather than being read as "no failure recorded"; only a genuinely absent key is treated as legacy.

  **Two limits worth stating.** A state written by an earlier version carries no `dag_status`, and "predates DAG support" and "the old writer swallowed a DAG failure" are indistinguishable on disk — so an existing deployment whose cached `rocky dag` was already failing keeps falling back until its state is rewritten, at which point the ambiguity disappears permanently. `strict_build` refuses that ambiguous case rather than tolerating it. And the triggering condition is narrower than "any multi-pipeline project": `rocky dag` refuses when two transformation pipelines claim the **same model**, which is what the SDK's invocation produces for any project with two or more of them, because `RockyClient.dag()` always passes `--models` and the engine clones that one model list into every transformation pipeline (#1348). (#1341)

## [1.61.1] — 2026-07-19

### Changed

- Floors on `rocky-sdk>=0.9.1`, picking up the regenerated engine-v1.66.0 config bindings (the `[state] concurrency_control` compare-and-swap option) re-exported via `dagster_rocky.types`. No resource or asset behaviour changes.

## [1.61.0] — 2026-07-18

### Added

- Re-exports the engine-v1.65.0 / rocky-sdk 0.9.0 output types — the `rocky tick` scheduler and the freeze-marker surfaces — via `dagster_rocky.types`.

### Changed

- Floors on `rocky-sdk>=0.9.0` so the re-exported result types (freeze markers, scheduler output) are guaranteed present in the published wheel.

### Fixed

- **Model-aware resource methods now scan the configured `models_dir`** (via
  `rocky-sdk` — forward `--models`). Previously `optimize()`, `branch_promote()`,
  `plan_promote()`, `ai()`, and `retention_status()` silently used the engine's
  default `models/` on a custom layout — misclassified `optimize`
  recommendations, a **silently-skipped breaking-change gate** on
  promote, `ai` generating into the wrong directory, and a `NoModels` error from
  `retention_status`. `retention_status(env=...)` now raises a clear `ValueError`
  (`rocky retention-status` has no `--env` flag). Requires `rocky-sdk>=0.8.3`.

## [1.60.0] — 2026-07-12

### Changed

- **Floor raised to `rocky-sdk>=0.7.0`.** Picks up the SDK's generated types for `rocky replay --execute` and `rocky restore` plan + apply so a `dagster-rocky` consumer resolves them through `dagster_rocky.types` without relying on latest-SDK resolution. No behavior change in the integration itself.
- Internal resource efficiency and health-probe pass (no public API change). (#1101)

## [1.59.0] — 2026-07-10

### Changed

- **Floor raised to `rocky-sdk>=0.6.0`.** Picks up the SDK's generated types for `rocky gc` plan + apply so a `dagster-rocky` consumer resolves them through `dagster_rocky.types` without relying on latest-SDK resolution. No behavior change in the integration itself.


## [1.58.0] — 2026-07-10

### Changed

- **Floor raised to `rocky-sdk>=0.5.0`.** Picks up the SDK's generated types for the new policy and self-healing surfaces (`rocky policy test`, `rocky policy freeze`, autonomy budgets, and policy-gated additive-drift auto-apply custody) so a `dagster-rocky` consumer resolves them through `dagster_rocky.types` without relying on latest-SDK resolution. No behavior change in the integration itself.


## [1.57.0] — 2026-07-09

### Changed

- **Floor raised to `rocky-sdk>=0.4.0`.** Picks up the SDK's generated types for the new `rocky gc --derivable`, `rocky backfill`, and policy-check surfaces, so a `dagster-rocky` consumer resolves them through `dagster_rocky.types` without relying on latest-SDK resolution. No behavior change in the integration itself.

## [1.56.0] — 2026-07-09

### Added

- **Model-failure containment surfaces as Dagster asset observations.** When a `rocky run` withholds models because an upstream failed (the `contained[]` blast radius, emitted under `[resilience] contain_failures`), each withheld model now gets a `dg.AssetObservation` carrying the containment reason (`rocky/contained`, `rocky/blocked_by`, `rocky/unblock_hint`), and its declared checks report that reason instead of the generic "table not materialized" placeholder. A contained model is deliberately left unmaterialized — the inverse of the empty-output signalling pattern — so a same-run downstream correctly cascade-skips and the blast radius stays visible; it is never given a fake-green zero-row result, even with `satisfy_empty_outputs=True`. Buffered/streaming execution modes only. Requires `rocky-sdk>=0.3.1`, which surfaces `RunResult.contained` (the floor is raised accordingly).

## [1.55.0] — 2026-07-08

### Changed

- **Floors on `rocky-sdk>=0.2.0`** to pick up the generated types for the engine-v1.57.0 output surface (replay, recipe history, agent policy, `brief`, and the `rocky serve` job/meta/error types), re-exported through `dagster_rocky.types`. (#1033–#1052)

### Fixed

- **Pruned-table handling for `prune_unchanged` runs.** A replication run that pruned an unchanged source table is now mapped to its asset/check status correctly instead of surfacing as a missing materialization. (#1025)

## [1.54.1] — 2026-07-02

### Fixed

- **A `rocky run` watchdog timeout now surfaces as a non-retryable `dg.Failure`.** `_rocky_error_to_failure` builds the `RockyTimeoutError` branch with `allow_retries=False`, so a blanket op `RetryPolicy` no longer retries a deterministic over-budget run. Re-running at the same budget re-fails by construction, so the old default turned one over-budget run into roughly 4x the budget in futile retries. The remedy for a genuinely borderline run is a larger per-call budget via `timeout_fn` (added in 1.54.0), not a same-budget re-run. The transient circuit-breaker path (`retry_after_seconds`) stays retryable, and consumers without a `RetryPolicy` are unaffected. (#1021)

## [1.54.0] — 2026-07-02

### Added

- **`RockyResource.timeout_fn` — a per-call watchdog-budget resolver.** Mirrors the existing per-call resolver pattern (`shadow_suffix_fn` / `governance_override_fn` / `idempotency_key_fn`), but the resolved value is threaded to the SDK watchdog as a per-call `timeout_seconds` override rather than a CLI argument (`timeout_seconds` is not a CLI flag). `run` / `run_streaming` / `run_pipes` also accept an explicit `timeout_seconds` (caller value wins; the resolver fires when omitted; `None` falls back to the static `timeout_seconds`). Lets a tenant-collapsed pipeline keep a tight hang-detection watchdog for the light tenants and grant only the heavy handful a larger copy budget, without a blanket relaxation. In Pipes mode the budget bounds only the watchdog-backed plan step, consistent with the documented apply-step contract. (#1012)

### Changed

- Floor `rocky-sdk>=0.1.7` — `timeout_fn` forwards the resolved budget to `RockyClient.run(timeout_seconds=…)`, the per-call override added in rocky-sdk 0.1.7.

## [1.53.0] — 2026-06-28

### Added

- **`rocky_source_sensor`'s `BacklogCap` now counts only the sensor's own runs.** A stable `rocky/sensor=<name>` tag is stamped on every emitted `RunRequest` and AND-ed into the in-flight count, so a co-tagged run from another job no longer inflates the cap — the false back-pressure that hit any multi-job deployment sharing a tag key. Adds an optional `BacklogCap.scope_tags` for further narrowing; the self-scoped count is the default. (#995, FR-028)
- **`TenantConfig.scope_runs_to_selection`** (opt-in, default off) scopes a tenant-collapse run to the connectors the host actually selected, emitting one `rocky run --filter id=<source>` per selected connector instead of re-copying the whole tenant on every partition run. The narrowing only kicks in when the host selected a *strict subset* of the tenant's connectors; a full or empty selection still runs the whole tenant via `{component}={value}`. Each `id=` filter targets the active partition's own source, so per-tenant physical isolation is preserved. Default off keeps the existing full-tenant behavior. (FR-048)

## [1.52.0] — 2026-06-23

### Added

- **Engine check severity now maps to the Dagster asset-check severity.** A check the engine reports with `severity = "warning"` (configured in `rocky.toml`) is emitted as `AssetCheckSeverity.WARN`; `"error"` (the default) stays `ERROR`. Applies to every surfaced check on both the `RockyComponent` path and the `emit_check_results` / `load_rocky_assets` functional path. The advisory level is also surfaced in the check metadata so it's visible on a *passing* check, where Dagster doesn't render the severity. (Dagster Pipes mode is unaffected for now — the engine's Pipes path reports checks with a fixed `ERROR` severity; mapping the configured severity there is a separate engine follow-up.) (#959)

### Changed

- **Raised the `rocky-sdk` floor to `>=0.1.5`** — the severity mapping reads `CheckResult.severity`, added to the SDK's wide model in 0.1.5. Released sdk-first so the published `dagster-rocky` wheel resolves the field from PyPI (not the monorepo path); a stale `>=0.1.4` floor would have silently mapped every check back to `ERROR`. (#959)
- **Behavior change on upgrade:** a *failing* check configured `severity = "warning"` now emits `WARN` instead of `ERROR`, so it no longer degrades asset health. Alert policies keyed to `ASSET_HEALTH_DEGRADED` (and automation conditions gated on check health) will stop firing for advisory-severity check failures. This is the intended advisory semantics, but review any policy that relied on the prior always-`ERROR` behavior before upgrading. (#959)

## [1.51.0] — 2026-06-23

### Added

- **`RockyComponent.surface_configured_checks`** (opt-in, default off) pre-declares one Dagster asset-check spec per engine-resolved configured check — per-asset `assertions`, `custom`, and `null_rate` — so they surface in the UI before any run, not just the four defaults. Names come verbatim from `rocky discover` and are sanitized to Dagster-valid form on both the declare and emit sides. (#955, #956)

### Changed

- Raised the `rocky-sdk` floor to `>=0.1.4` — the component now reads the `configured_checks` projection.
- Refreshed locked dependencies (`dagster` 1.13.10, `sqlalchemy` 2.0.51, `pytest` 9.1.1, `ruff` 0.15.18, plus transitives). The `dagster>=1.13.8` floor is unchanged — 1.13.10 is a bug-fix release with nothing on the integration's surface. Full suite (646 tests) green. (#939)

## [1.50.0] — 2026-06-19

### Added

- **Model governance tags on derived asset specs.** `RockyDagsterTranslator.get_model_tags` now projects a model's resolved `[tags]` (its own, inherited from its config group) as first-class Dagster tags — usable in asset selection (`tag:domain=finance`) — alongside the synthesized `rocky/*` metadata. Both keys **and values** are sanitized to Dagster's tag charset (Dagster validates values at `AssetSpec` construction too), and the synthesized keys keep their `/` so a governance tag can't clobber Rocky's own metadata. Requires `rocky-sdk` with `ModelDetail.tags`; older SDKs degrade to no governance tags. (#921, #924)

## [1.49.0] — 2026-06-14

### Changed

- **`dagster-rocky` now delegates to the standalone `rocky-sdk`.** The typed result models and the `RockyClient` they back moved into the `rocky-sdk` package; `dagster-rocky` is now a thin Dagster adapter over it and floors on `rocky-sdk>=0.1.0`. `dagster_rocky.types` and `dagster_rocky.types_generated` re-export the SDK's surface, so existing `from dagster_rocky import RunResult` / `parse_rocky_output` imports keep working unchanged. (#874)
- Refreshed locked dependencies (dagster 1.13.9, ruff 0.15.17, structlog 26.1.0). (#884)

## [1.48.0] — 2026-06-08

### Changed

- Regenerated the Pydantic bindings for engine 1.51.0's state-schema deploy-safety work: `StateOutput` (`rocky state show`) gains `schema_version_supported` + `schema_version_on_disk`, and the `rocky-project` config schema gains `[state] on_schema_mismatch`. No integration code change is needed to use the new engine `state_schema` doctor check — a `RockyResource` with `strict_doctor_checks=["state_rw", "state_schema"]` matches the engine's critical check by name and blocks the run from launching when a pod meets forward-incompatible on-disk state. (#865)

## [1.47.0] — 2026-06-07

### Added

- **`RockyComponent.satisfy_empty_outputs`.** Opt-in (default `False`) mode for subset / partition runs. Rocky runs at source granularity, so a partition run (e.g. a tenant-collapse `rocky run --filter client=<X>`) copies only the tables that have data for that partition. Dagster treats a *selected* output that yields no event as skipped, and `can_subset=True` does **not** prune — a single unyielded dependency makes the executor wholesale-skip any *same-run* downstream `@multi_asset` that depends on it, so the consolidation layer for a sparse `(partition × connector)` never materialised while the run still reported SUCCESS (silent data loss). With the flag on, the op additionally emits a zero-row `MaterializeResult` (marked `rocky/empty_for_partition=True`, exported as `EMPTY_FOR_PARTITION_METADATA_KEY`) for every selected-but-uncopied key, so the dependency is satisfied and the downstream runs and applies its own subset logic. **Failed** tables are excluded — a copy that errored keeps its downstream skipped so the failure stays visible and retriable rather than being papered over with a fake-green zero. Supported only on the default `execution_mode="streaming"`, non-`dag_mode` path; `build_defs` raises a clear error if combined with `execution_mode="pipes"` (can't distinguish absent from failed over the Pipes wire) or `dag_mode=True` (separate emission path).

## [1.46.1] — 2026-06-06

### Added

- **`RockyComponent.op_tags`.** Dagster `op_tags` applied to every generated rocky-executing op, so a host can place rocky ops in a Dagster pool and bound how many `rocky run` invocations hit a shared (e.g. pod-local) `.rocky-state.redb` at once. The engine takes an exclusive single-writer lock per state file and fails fast on contention, and run-queue `tag_concurrency_limits` only serialize *across* runs — so this is the host-side knob for cross-run serialization (the complement to the tenant-collapse coalescing below and to `state_namespace`'s per-resource isolation). (#861)

### Changed

- Regenerated the `rocky_project` Pydantic bindings to pick up the corrected `[reuse]` config descriptions (auditable reuse performs a real zero-copy point-to when enabled, not a no-op). (#860)

### Fixed

- **Tenant-collapse now materialises a tenant in one op.** A collapsed tenant with several connectors previously produced one partitioned `multi_asset` op per `(source_type, non-tenant components)` group, and each op ran the byte-identical full-tenant `rocky run`. Selecting the whole graph in one run fanned them out as parallel ops that collided on the engine's single-writer state lock (`state store … is locked by another process`) and did N× redundant work. The collapse path now builds a single partitioned op that issues one `rocky run` per `(run, partition)` and demuxes the result across all the tenant's collapsed keys. Asset keys are unchanged (materialisation/check history is preserved); the op name changes from `rocky_<connector>` to `rocky_tenant_<partitions_name>`. With `surface_derived_models=True` the source op and derived-model ops can still contend within a run — use the new `op_tags` to pool them. (#861)
- **Tenant-collapse no longer double-emits when two results fold onto one key.** When a tenant had a duplicate source record for a single `(tenant, table)` (e.g. a dead + live connector replicating the same table), `rocky run` returned two results that remapped to the same collapsed asset key and the op crashed with `DagsterInvariantViolationError` after the copy ran. `_emit_results` now dedups materialisations on emit (first wins, with a warning), mirroring the existing check/anomaly guards. (#861)

## [1.46.0] — 2026-06-06

### Added

- **Surface `discover` cross-source collisions + new sources.** `RockyComponent` / the discover-parsing path now expose the engine's cross-source collision detection (tables that collide across sources) and the `new_sources` first-seen diff, so an operator sees ambiguous or newly-appeared source tables in Dagster instead of only in the CLI. (#852)
- **Validate the graph-export `schema_version`.** The integration now checks the versioned `rocky dag` graph-export contract's `schema_version` and fails fast on an incompatible engine rather than silently mis-parsing. (#852)
- **Tenant-as-partition collapse for `RockyComponent`.** Collapse per-tenant assets onto a single partitioned definition (tenant = partition key) with per-partition asset-check history, instead of one asset per tenant. (#858)

### Changed

- Regenerated the Pydantic bindings for the engine 1.50 decision-support output schemas — `RunOutput.model_decisions` and the `rocky plan --semantic` verdict. (#853, #856, #857)

## [1.45.0] — 2026-06-05

### Added

- **`RockyResource.state_namespace` (and the matching `RockyComponent` field).** Exposes the engine's `--state-namespace`: set it to a SQL identifier and this resource's commands route run state to `<models>/.rocky-state/<namespace>.redb` instead of the single global state file, so independent fan-out runs (e.g. one resource per client/tenant) don't serialize on a single redb writer lock. Mutually exclusive with `state_path` — when set, `--state-namespace` is sent and the explicit `--state-path` is omitted, because an explicit `--state-path` disables namespacing engine-side.
- **`defer` / `defer_to` on `run` / `run_streaming` / `run_pipes`.** Pass `--defer` / `--defer-to <schema>` so unbuilt upstream `ref()`s resolve against a production schema instead of being rebuilt. Inert on a full build; meaningful when a subset is materialized.
- Regenerated the Pydantic bindings for the engine 1.49 output schemas (`discover`, `dag`, `load`, `run`, project).

### Changed

- Raised the `dagster` floor `>=1.13.7` → `>=1.13.8` (the current latest) and refreshed the locked Python dependencies within-major (`pydantic` 2.13.4, `pytest` 9.0.3, `ruff` 0.15.16, plus transitives). No caps added; the full suite passes.

## [1.44.0] — 2026-06-02

### Changed

- **Cache the resolved `rocky` binary path.** `shutil.which(binary_path)` previously ran on every subprocess spawn (each `_build_cmd`) and again on the version check, rescanning `$PATH` each time. The resolved path is now memoized once per resource lifetime, so each spawn skips the lookup. The missing-binary behaviour is preserved: when `which` returns `None` the configured `binary_path` is used unchanged, and the downstream subprocess `FileNotFoundError` still surfaces the install-hint `dg.Failure`.
- **`run`/`run_streaming` collapse to a single `rocky run` spawn.** Both methods previously spawned `rocky plan` then `rocky apply <plan_id>` — two process cold starts per materialization. `rocky run` is the engine's fused plan+apply path and emits the same `RunOutput` (identical materializations, check results, drift, costs, and partial-success exit codes), so the run path now spawns one process instead of two. `run_streaming` consequently streams all engine output to `context.log` in a single pass. `run_pipes` deliberately keeps the two-step `rocky plan` + `rocky apply` shape so it can surface the persisted `plan_id` as Dagster Pipes `extras` for operator correlation. Note: the collapsed `run`/`run_streaming` paths no longer write the engine-side audit plan artifact at `.rocky/plans/<plan_id>.json` (it was never consumed by the integration); use `run_pipes`, or invoke `rocky plan` directly, when a persisted plan is required.
- Refreshed the locked Python dependencies to their latest minor/patch within the current major (no major-version jumps). `ruff` `0.15.14` → `0.15.15` and `datamodel-code-generator` `0.58.0` → `0.59.0`; `dagster` (1.13.7), `pydantic` (2.13.4), `pygments` (2.20.0), and `pytest` (9.0.3) were already at the latest within-major. No caps added; full suite green.
- Raised the minimum `dagster` version from `>=1.13.2` to `>=1.13.7` (the current latest) to match the version CI resolves and tests. The `RockyComponent` path relies on `dagster.components.*` APIs from preview namespaces; advertising the tested floor is more honest than an older lower bound that CI never exercises. This is a hygiene change — the previous floor was not broken (those symbols import on earlier releases), so no behaviour changes. The full suite passes against 1.13.7.

### Fixed

- **Guard against a non-dict `plan` JSON payload.** When the engine returned a plan document that wasn't a JSON object (for example an error payload), the resource raised an uncaught `AttributeError` while inspecting it. It now validates the shape and surfaces a clear `dg.Failure` instead.

## [1.43.0] — 2026-05-30

Companion to engine `v1.47.0`. Codegen-driven — regenerated Pydantic bindings for the engine's `rocky profile` output (the new `profile_schema`) and updated `rocky test` results, plus documentation examples on the public health helpers and a dependency refresh. No new resource wiring or behaviour.

## [1.42.0] — 2026-05-25

Companion to engine `v1.44.0`. Codegen-driven — regenerated Pydantic bindings for the engine's new AI surface (`rocky ai-contract`, `rocky preview rows`, and the `rocky review` AI-authored-plan gate). No new resource wiring or behaviour.

### Changed

- **`types_generated/{ai_contract,preview_rows,review}_schema.py`** generated for the engine's new `rocky ai-contract`, `rocky preview rows`, and `rocky review` output schemas. The new models are additive, so parsing of fixtures captured before this cut stays byte-stable.

## [1.41.0] — 2026-05-24

Companion to engine `v1.43.0`. The dagster side picks up the warehouse-cooldown parity work plus the regenerated Pydantic bindings for the engine's new config and compile-output surface (the `[freshness]` block and the W005 freshness-coverage diagnostic, the `AdapterConfig.extra` escape hatch). Codegen-driven — no new resource wiring or behaviour beyond the cooldown handler below.

### Changed

- **`_run_filters`: honour engine-supplied `TableError.cooldown_seconds`** for the `retry_after_seconds` hint on quota-exceeded breaches. Closes the warehouse-side parity gap PR #624 documented as a follow-up: when a Databricks or Snowflake circuit breaker trips on a config with `circuit_breaker_recovery_timeout_secs` set, the engine now stamps the warehouse's configured cooldown onto each breach error; the dagster handler reads it (preferring the largest reported cooldown when multiple are present) and projects it onto `dg.Failure.metadata.retry_after_seconds` instead of the hard-coded 300s constant. The constant is retained as a fallback for two cases: (a) manual-reset-only breakers (no `recovery_timeout` configured) emit `None`, (b) older engine binaries don't yet emit the field. Three new tests pin (a) engine-cooldown-wins, (b) largest-cooldown-wins when multiple breaches surface, (c) fallback for `None`.
- **`TableError.cooldown_seconds: int | None = None`** added to the hand-written Pydantic model in `dagster_rocky/types.py`. Default-`None` preserves byte-stable parsing of fixtures captured before the warehouse-cooldown-parity cut.
- **`types_generated/run_schema.py`** regenerated to surface the new optional `TableErrorOutput.cooldown_seconds` field shipped in the matching engine cut.
- **`types_generated/{compile,dag,rocky_project,adapter_config}_schema.py`** regenerated for the engine's `[freshness]` config (project default + per-model `expected_lag_seconds`), the W005 freshness-coverage diagnostic now surfaced in compile/dag output, and the `[adapter.<name>.extra]` escape hatch on `AdapterConfig`. Parsing of fixtures captured before this cut stays byte-stable — the new fields are all optional.

## [1.40.0] — 2026-05-21

Companion to engine `v1.42.0`. Ships the dagster-side half of the Fivetran 429 self-healing fix ([#624](https://github.com/rocky-data/rocky/pull/624)): when the engine surfaces a `quota-exceeded` `TableError` (sustained 429s tripping the shared Fivetran circuit breaker), the component now yields partial materializations from succeeded filters and raises a retriable `dg.Failure` with a `retry_after_seconds` metadata hint so user-configured `RetryPolicy` schedules the next attempt past the breaker cooldown. Picks up the regenerated `discover_schema.py` for the new `FailedSourceOutput.cooldown_seconds` field.

### Changed

- **`_run_filters`: surface Fivetran storm signal as retriable `dg.Failure`** ([#624](https://github.com/rocky-data/rocky/pull/624)). When any `RunResult.errors[*].failure_kind == "quota-exceeded"` (the engine-side post-fix signal that sustained 429s tripped the shared circuit breaker, or the per-run retry budget was exhausted), the per-filter loop now (a) accumulates partial `RunResult`s, (b) yields `MaterializeResult` / `AssetCheckResult` events for the succeeded filters via the existing `_emit_results` path, then (c) raises `dg.Failure(allow_retries=True, description=..., metadata={"retry_after_seconds": MetadataValue.int(300), "failure_kind": "quota-exceeded"})`. The 300s default mirrors `CircuitConfig::default().cooldown` on the engine side; per-error cooldown threading through `TableErrorOutput` is a follow-up. Dagster's run-retry policy honours the `retry_after_seconds` hint when configured. New test `test_quota_exceeded_failure_kind_raises_retriable_failure` covers the partial-yield + retriable-metadata path.
- **`types_generated/discover_schema.py`** regenerated to surface the new optional `FailedSourceOutput.cooldown_seconds` field shipped in engine `v1.42.0`.

## [1.39.0] — 2026-05-21

Codegen-companion release to engine `v1.41.0`. Regenerated `dagster_rocky/types_generated/state_retention_sweep_schema.py` picks up the engine's new `SweepReport.traces_deleted` field from PR [#616](https://github.com/rocky-data/rocky/pull/616) (Arc 4 span retention). No new resource methods, sensors, or schedules — pure codegen cascade.

### Changed

- **Codegen pickup of `SweepReport.traces_deleted`** (engine `v1.41.0` — [#616](https://github.com/rocky-data/rocky/pull/616)). Regenerated `dagster_rocky/types_generated/state_retention_sweep_schema.py` adds the new `traces_deleted: int` field on `SweepReport`. Surfaces alongside the existing `runs_deleted` / `lineage_deleted` / `audit_deleted` counters from the engine's `auto_sweep_retention_at_end_of_run` path; dagster consumers of `rocky run --output json` reading the per-run state-retention surface now see how many JSONL trace files the engine swept on the latest run. Re-exported from `dagster_rocky.types`.

## [1.38.1] — 2026-05-20

Patch release picking up the dagster-side work that landed after `1.38.0` shipped earlier the same day. A **stderr mirroring fix** for Dagster step processes — engine binary stderr now reaches the step's own fd so the "View error" link surfaces engine-side errors instead of just an opaque exit code. Plus the codegen cascade from engine `v1.40.0` picks up the new `PlanOutput.budget_diagnostics` + `has_budget_errors` fields, so dagster consumers of `rocky plan --output json` can read per-model `[budget]` ceiling breaches as typed Pydantic data — a natural hook for a Dagster asset check to block downstream materialization when an `on_breach = "error"` model exceeds its ceiling.

### Fixed

- **`RockyProcess`: mirror rocky stderr to step process file descriptor** ([#607](https://github.com/rocky-data/rocky/pull/607)). The engine binary's stderr was previously inherited from the parent runner — engine-side panics and structured error output went to the orchestrator's logs rather than the per-step capture Dagster's UI surfaces. After this fix the engine's stderr is wired through to the step fd; a Dagster materialization that fails because (e.g.) a `rocky run` panics now shows the panic message in the step UI, not just a non-zero exit code.

### Changed

- **Codegen pickup of `PlanOutput.budget_diagnostics` + `has_budget_errors`** (engine `v1.40.0` — [#606](https://github.com/rocky-data/rocky/pull/606)). Regenerated `dagster_rocky/types_generated/plan_schema.py` adds the per-model `[budget]` ceiling diagnostics surface. `has_budget_errors: bool` signals whether any Error-severity breach was emitted (i.e. an `on_breach = "error"` model exceeded its ceiling) — the natural hook for a Dagster asset check to block downstream materialization. Re-exported from `dagster_rocky.types`.

## [1.38.0] — 2026-05-20

One small addition this cut: `RockyResource.discover()` now accepts an optional `emit_fivetran_state_to: str | Path | None` kwarg that passes through to the engine's `rocky discover --emit-fivetran-state-to <PATH>` flag (shipped in engine `v1.38.0`). Designed for orchestrator hooks that ship Rocky's canonical Fivetran view to a downstream consumer (S3, Valkey, a sibling sensor) without re-fetching from the Fivetran API — the engine writes the envelope atomically (tmp + rename) and idempotently (blake3 sentinel; mtime stable on no-op rewrite), so a watcher can rely on the file path without coordinating with Rocky. The envelope is only delivered to the file; `DiscoverResult` is unchanged.

### Added

- **`RockyResource.discover(emit_fivetran_state_to=...)`** ([#597](https://github.com/rocky-data/rocky/pull/597)). New optional kwarg. `str` and `pathlib.Path` inputs both work — `Path` is stringified at argv-build time. Composes cleanly with the existing `pipeline` kwarg (`--pipeline` first, `--emit-fivetran-state-to` second). Four new tests in `tests/test_resource.py` pin: omit-by-default, `str` pass-through, `Path` coercion, and composition with `pipeline`.

### Added

- **`RockyResource.discover(emit_fivetran_state_to=...)`**. New optional kwarg. `str` and `pathlib.Path` inputs both work — `Path` is stringified at argv-build time. Composes cleanly with the existing `pipeline` kwarg (`--pipeline` first, `--emit-fivetran-state-to` second). Four new tests in `tests/test_resource.py` pin: omit-by-default, `str` pass-through, `Path` coercion, and composition with `pipeline`.

## [1.37.0] — 2026-05-19

Companion release to engine `v1.39.0`. Pure codegen cascade plus one test-only tightening — no new dagster API surface. The regenerated Pydantic models in `dagster_rocky/types_generated/` pick up the engine's `rocky import-dbt` unit-test bridge ([#594](https://github.com/rocky-data/rocky/pull/594)): `ImportDbtOutput` gains the optional `unit_tests_found / unit_tests_converted / unit_tests_skipped` counters and `ImportWarningCategory` gains two new variants (`orphan_unit_test`, `unsupported_unit_test_format`). Strictly additive — re-exported from `dagster_rocky.types` so existing consumers see no breakage.

### Changed

- **Backlog cap edge-case coverage on `rocky_source_sensor`** ([#504](https://github.com/rocky-data/rocky/pull/504)). Two new test cases pin behavior at the boundary: cap exactly equal to the backlog (skip none, emit all), and cap of 1 with N > 1 tags pending (deterministic ordering by tag-key). No runtime change; this is a regression-pinning addition to the suite that landed alongside FR-015 in v1.36.0.

## [1.36.0] — 2026-05-19

Companion release to engine `v1.38.0`. Pure codegen cascade — no new dagster API surface. The regenerated Pydantic models in `dagster_rocky/types_generated/` pick up six engine-side shape changes from this triple-cut:

1. **`FivetranStateEnvelope`** (engine FR-C, [#583](https://github.com/rocky-data/rocky/pull/583)) — new top-level model exposing the canonical Fivetran view (destination + connectors + per-connector schemas) that `rocky discover --emit-fivetran-state-to` writes. Re-exported from `dagster_rocky.types` under both the generated name and a legacy `FivetranStateEnvelopeOutput` alias.
2. **`FivetranCacheConfig`** (engine FR-A, [#584](https://github.com/rocky-data/rocky/pull/584)) — new optional `cache: FivetranCacheConfig | None` field on `RockyConfig`'s Fivetran adapter variant, with the 5-backend enum (`none` / `file` / `object_store` / `valkey` / `tiered`) and per-backend config fields.
3. **`StrategyConfig::View` / `MaterializedView` / `DynamicTable`** (engine Wave 1, [#585](https://github.com/rocky-data/rocky/pull/585)) — three new strategy variants on the strategy union; `DynamicTable` carries the `target_lag` field for Snowflake dynamic tables.
4. **`FivetranRatelimitConfig` / `FivetranStampedeConfig` / `FivetranCircuitBreakerConfig`** (engine resilience layers 2/1/3, [#589](https://github.com/rocky-data/rocky/pull/589)) — three new optional config blocks on the Fivetran adapter variant exposing the cross-pod budget backend selector, stampede-lock backend, and circuit-breaker thresholds.
5. **`AdapterConfig.retry: RetryConfig | None`** (engine [#589](https://github.com/rocky-data/rocky/pull/589)) — typed retry-config knob now declarable from Dagster code that constructs `RockyResource` configs.
6. **`ImportDbtStructuredWarning`** (engine Wave 2, [#590](https://github.com/rocky-data/rocky/pull/590)) — new typed warning enum on `ImportDbtOutput.structured_warnings[*]`: `UnsupportedMaterialization`, `DroppedDatabricksTags`, `DroppedHook`, `DroppedOnSchemaChange`, `UnresolvableMacro`, `MicrobatchMissingEventTime`. Plus a new `ImportDbtHookKind` enum (`pre_hook` / `post_hook`) used by the `DroppedHook` variant. Existing string-warning surface stays unchanged.

Strictly additive — re-exported from `dagster_rocky.types` under both the generated and legacy import paths so existing consumers see no breakage. Wheel re-cut against the v1.38.0 engine binary.

## [1.35.0] — 2026-05-19

Companion release to engine `v1.37.0`. Pydantic models regenerated via `just codegen` pick up four engine-side changes: (1) the `[plan_store]` config block is dropped from `RockyConfig` (engine Cluster 3 C — C-7); (2) the new `[[table_overrides]]` array lands on `ReplicationPipelineConfig` (engine PR-B3); (3) `LineageNode.target_schema` + `source_id` and `LineageColumnDef.data_type` enrich the `LineageOutput` model; (4) the legacy `TableError` model now exposes the engine's `failure_kind` discriminator on `RunResult.errors[*]`. Pure codegen cascade plus the one-line legacy-model patch — no new dagster API surface. Wheel re-cut against the v1.37.0 engine binary.

### Added

- **`ReplicationPipelineConfig.table_overrides`** (engine `v1.37.0` — commit `56199841`). Pydantic model regenerated from the engine's JSON schema; the field is `list[TableOverride] | None`. Each `TableOverride` carries a `match` block (table / schema / connector glob patterns) plus per-field overrides for `strategy`, `merge_keys`, `merge_keys_fallback`, `timestamp_column`, `target_table`, `target_schema`. Strictly additive — re-exported from `dagster_rocky.types` under both the generated and legacy import paths so existing consumers see no breakage.
- **`LineageNode.target_schema` + `source_id`, `LineageColumnDef.data_type`** (engine `v1.37.0` — commits `cbfaed43` + `d959f924`). Pydantic models regenerated from the engine's JSON schema. Strictly additive optional fields on `LineageOutput` — downstream Dagster assets that parse `rocky lineage --output json` via the typed Pydantic surface see the new fields without further code changes.

### Changed

- **Codegen pickup of engine `[plan_store]` removal (Cluster 3 C — C-7).** The `PlanStoreConfig` and `PlanStoreFormat` Pydantic models drop out of `dagster_rocky/types_generated/rocky_project_schema.py` along with the `plan_store` field on the root `RockyConfig`. Dagster code that constructs `RockyResource` configs no longer accepts a `plan_store` block (the engine now rejects it at parse time). Pure codegen cascade; no new dagster API surface.

### Fixed

- **`TableError.failure_kind` now surfaces on `RunResult.errors[*]`.** The legacy hand-written `TableError` Pydantic model previously stripped the engine's `failure_kind` field during parsing — only the generated `TableErrorOutput` model exposed it. Added `failure_kind: str = "unknown"` to the legacy model so downstream Dagster assets that read `RunResult.errors[*].failure_kind` see the engine-emitted classifier directly. Strictly additive; the default makes the field forward-compatible with older engine binaries that don't emit it.

## [1.34.0] — 2026-05-18

Companion release to engine `v1.36.0`. The regenerated Pydantic models in `dagster_rocky/types_generated/` pick up the new `merge_keys` and `merge_keys_fallback` fields on `ReplicationPipelineConfig` from engine v1.36.0's replication `strategy = "merge"` (engine [#561](https://github.com/rocky-data/rocky/pull/561)). No new dagster API surface — pure codegen cascade. Wheel re-cut against the v1.36.0 engine binary. Dagster code that constructs `RockyResource` configs against engine v1.36.0+ can now declare `strategy = "merge"` on replication pipelines and supply the keys via the typed config; consumers parsing Rocky JSON output via Pydantic see the new optional fields without overriding `extra = "forbid"`. Also bundles a small fix to `RockyComponent`'s state-cache plumbing so the JSON written to the discover/compile/optimize caches now uses the same field-alias convention as the rocky CLI (matches the existing `dag()` call at `component.py:655`).

### Added

- **`ReplicationPipelineConfig.merge_keys` and `merge_keys_fallback`** (engine `v1.36.0` — [#561](https://github.com/rocky-data/rocky/pull/561)). Pydantic model regenerated from the engine's JSON schema; both fields are optional `list[str] | None`. Strictly additive — re-exported from `dagster_rocky.types` under both the generated and legacy import paths so existing consumers see no breakage. Use of the new `strategy = "merge"` value on the replication-pipeline strategy literal requires engine `v1.36.0` or newer at runtime; the engine fails fast at config-parse time if `strategy = "merge"` lacks both `merge_keys` and `merge_keys_fallback`.

### Fixed

- **`RockyComponent` state-cache JSON now serializes with field aliases** (`by_alias=True`) across `discover()`, `compile()`, and `optimize()` payloads in `component.py`. Previously these three call sites emitted Python attribute names; the matching `dag()` call already used `by_alias=True`, so cache contents were inconsistent across commands. Downstream consumers that round-trip the cached JSON through Pydantic with `populate_by_name = False` (the default for `extra = "forbid"` re-parsing) now see the canonical CLI-shape field names everywhere. No public API change; the in-memory Pydantic objects are unchanged. Three-line internal fix.

## [1.33.0] — 2026-05-18

Companion release to engine `v1.35.0`. Two changes ship: (a) `RockyResource`'s replication-only fallback to `rocky run` is removed — the engine's new `PlanKind::Replication` lets the plan/apply pair handle every project shape uniformly; (b) `_emit_results` no longer crashes on cross-schema same-table-name collisions, closing a failure mode where a Rocky run with row-count anomalies could fail the multi-asset op after every table had already been copied.

### Changed

- **`RockyResource` replication-only path migrated from `rocky run` fallback to `rocky plan` + `rocky apply <plan-id>`** (engine `v1.35.0` — Cluster 3 B Phase 5b). With engine `v1.35.0`, `rocky plan` now returns a non-null content-addressed `plan_id` for every project shape — including replication-only projects (no `models/` directory, or `models/` with zero compiled models). All three exec methods on `RockyResource` (`run`, `run_streaming`, `run_pipes`) now route uniformly through `rocky plan` + `rocky apply <plan-id>` without the special-case fallback to `rocky run` that shipped in `v1.31.0`. A null `plan_id` from an older engine now surfaces as `dg.Failure` with an engine-`v1.34.0`+ upgrade hint instead of silently routing into the dropped fallback. **Version-skew contract:** this wheel requires engine `v1.34.0` or newer; pin `dagster-rocky<1.33` if a downgrade is needed. The public method signatures and return types of `run(...)`, `run_streaming(...)`, and `run_pipes(...)` are unchanged. `_build_run_args` and the `ROCKY_SUPPRESS_DEPRECATION` env-var stay for direct `rocky run` callers (CI scripts, bare `branch promote`) that don't go through `_apply_plan`.

### Fixed

- **`_emit_results` no longer crashes on cross-schema same-table-name collisions.** Two independent guards in `component.py` close the failure mode where a Rocky run with row-count anomalies could fail the multi-asset op with `DagsterInvariantViolationError: ... returned an output "..._row_count_anomaly" multiple times` after every table had already been copied successfully:
  - **Part A — resolver disambiguation.** `_build_table_resolver`'s last-segment fallback previously returned an arbitrary dict-iteration winner when a bare identifier matched multiple translator-mapped keys (e.g. the same connector/table loaded under multiple region prefixes). It now refuses to guess on ambiguity: a unique last-segment match still resolves; an ambiguous match returns `None` and logs a single WARN line. Adopters can disambiguate by emitting schema- or catalog-qualified identifiers (`schema.table` / `catalog.schema.table`) which the trailing-tuple loop resolves deterministically.
  - **Part B — defensive emit-time dedup.** The table-check and anomaly loops in `_emit_results` now consult `yielded_checks` before emitting, so a same-`(asset_key, check_name)` duplicate is silently dropped (with a debug log) rather than reaching Dagster's duplicate-output invariant. With Part A applied this branch is unreachable for the resolver-collision shape; the dedup guards against any other path that could legitimately yield the same check twice.

  Behaviour change for adopters relying on the previous fuzzy fallback: an ambiguous bare-segment lookup that previously returned an arbitrary winner now drops the event. Adopters whose translator keys are full schema-qualified suffixes (the common case) see zero change.

## [1.32.0] — 2026-05-18

Companion release to engine `v1.34.0`. The dagster bindings pick up the new `failure_kind` discriminator on `RunOutput.errors[*]` via the regenerated Pydantic models. No new dagster API surface — pure codegen cascade. The engine-side `run.rs` typed-error-preserving refactor that ships in `v1.34.0` is what makes the discriminator practically useful in production: downstream Dagster assets that key off run-output errors can now branch on a stable classification rather than `unknown`. Wheel re-cut against the v1.34.0 engine binary.

### Added

- **`RunOutput.errors[*].failure_kind`** typed discriminator (engine `v1.34.0`). Pydantic model regenerated from the engine's JSON schema; the field is an enum with values `connection-failed`, `auth-failed`, `query-rejected`, `transient`, `quota-exceeded`, `not-found`, `unknown`. Strictly additive — re-exported from `dagster_rocky.types` under both the generated and legacy import paths so existing consumers see no breakage. Dagster code that reads `RunResult.errors[...]` can now pattern-match on `.failure_kind` to drive retry / alerting / on-call-routing decisions instead of grepping the error string.

## [1.31.0] — 2026-05-17

Companion release to engine `v1.33.0`. `RockyResource` is migrated to the canonical `rocky plan` + `rocky apply <plan-id>` flow: every Dagster materialization now persists an auditable plan artifact under `.rocky/plans/<plan_id>.json` (the same id a `rocky plan` CLI invocation would produce) and then dispatches `rocky apply` for execution. The public method signatures and return types of `run(...)`, `run_streaming(...)`, and `run_pipes(...)` are preserved. Projects without a `models/` directory next to the config keep their previous single-subprocess `rocky run` argv via an automatic replication-only fallback, so behaviour is preserved for replication-only pipelines. To keep stderr quiet for that fallback path, every subprocess invocation now sets `ROCKY_SUPPRESS_DEPRECATION=1` by default (overrideable via the env var) so the engine's `rocky run` / `rocky branch promote <name>` deprecation notices don't surface as Dagster log noise.

### Changed

- **Migrate `RockyResource` from `rocky run` to canonical `rocky plan` + `rocky apply <plan-id>` flow** (Cluster 3 B Phase 5). The three execution methods — `run(...)`, `run_streaming(...)`, and `run_pipes(...)` — now invoke `rocky plan` first (buffered, single-digit seconds), capture the persisted `plan_id`, then dispatch `rocky apply <plan_id>` via the existing process model for that method (buffered / streamed-to-`context.log` / Dagster Pipes). Every Dagster materialization now writes an auditable plan artifact at `.rocky/plans/<plan_id>.json` — the same id a `rocky plan` CLI invocation would produce. The public method signatures and return types are unchanged (`run()` and `run_streaming()` still return `RunResult`; `run_pipes()` still returns `PipesClientCompletedInvocation`). Notable subtleties:
  - **Replication-only fallback.** Projects without a `models/` directory next to the config cannot persist a plan (`rocky plan` emits `plan_id = null`); the integration falls back to the legacy single-subprocess `rocky run` argv automatically — behavior-preserving for those projects.
  - **`run_pipes` extras wiring.** When a `plan_id` is persisted, it is also surfaced as `extras={"plan_id": ...}` on the `PipesSubprocessClient.run` call so Dagster shows the plan id as run metadata.
  - **`run_streaming` log narrative.** Plan-phase stderr is forwarded to the `dagster_rocky` module logger only (not to `context.log`); apply-phase stderr streams to `context.log` exactly as before. Operators watching the run viewer for discover/drift progress will see those lines start when the apply step starts.
  - **`ROCKY_SUPPRESS_DEPRECATION=1` kept.** The replication-only fallback still invokes `rocky run`, so the deprecation-suppress env-var on the per-subprocess env stays in place. Operators can override via the env var as before.
  - **Engine compatibility.** Requires engine `v1.32.0` or newer (where `rocky plan` + `rocky apply <plan-id>` ship with full flag-surface parity). `MIN_ROCKY_VERSION` stays at `1.0.0`; the parity check is unchanged.
- **Suppress engine deprecation notices on every subprocess invocation.** Companion to engine Phase 4 (alias deprecation for `rocky run` / `rocky branch promote <name>`). `RockyResource._run_rocky_with_log_sink` passes a per-subprocess environment to `subprocess.Popen` with `ROCKY_SUPPRESS_DEPRECATION=1` set (`setdefault`, so operators can override). Without this, every dagster-driven `rocky run` (now reduced to the replication-only fallback path, per the entry above) would emit a `[deprecated]` line into stderr and surface as Dagster log noise.

## [1.30.0] — 2026-05-15

Companion release to engine `v1.32.0`. Wires the Cluster 3 B plan/apply spine into the dagster integration.

### Added

- **`RockyResource.plan(...)` method.** Mirrors `compile`. Calls `rocky plan --output json`, returns the typed `PlanOutput` with `plan_id`, `plan_kind`, `created_at`, plus the existing legacy plan fields. Companion to engine [#523](https://github.com/rocky-data/rocky/pull/523).
- **`RockyResource.apply(plan_id, ...)` method.** Mirrors `run` but takes a `plan_id`. Dispatches whatever `PlanKind` the plan has. Returns `ApplyOutput { plan_id, kind, result }` envelope. Companion to engine [#523](https://github.com/rocky-data/rocky/pull/523).
- **`RockyResource.plan_promote(branch, base, allow_breaking=False, ...)` method.** Mirrors `branch_promote` but returns a typed `PromotePlan` (with `branch_state_hash`, `approvals_used`, `breaking_changes`, `targets[]`) — the breaking-change gate runs at plan time. Companion to engine [#527](https://github.com/rocky-data/rocky/pull/527).
- **New typed surfaces** re-exported from `dagster_rocky/types.py`: `CompactApplyOutput`, `ArchiveApplyOutput`, `StatementResult`, `PromotePlan`, `PromoteTargetPlan`, `ApplyOutput`, `PlanOutput` (evolved with new fields).
- **`parse_rocky_output()` dispatch entries** for `"compact apply"`, `"archive apply"`, `"plan"`, `"apply"`, `"plan promote"` commands.

### Changed

- `BranchPromoteOutput` JSON shape is unchanged — bare `branch promote` produces byte-stable output even though the engine internally chains plan + apply now.

### Dependencies

- `uv lock --upgrade` SemVer-compatible bumps: `idna` 3.14→3.15, `requests` 2.33.1→2.34.2, `ruff` 0.15.12→0.15.13, `typeguard` 4.5.1→4.5.2, `pyreadline3` 3.5.4→3.5.6.

## [1.29.0] — 2026-05-13

Companion release to engine `v1.31.0`. Headline: **`BreakingChange` / `BreakingFinding` / `BreakingSeverity` types are now first-class on the generated Pydantic surface** — Cluster 3 E (semantic breaking-change diff) shipped end-to-end on the engine side ([#508](https://github.com/rocky-data/rocky/pull/508) classifier, [#509](https://github.com/rocky-data/rocky/pull/509) `rocky ci-diff --semantic`, [#510](https://github.com/rocky-data/rocky/pull/510) `rocky branch promote` gate) and the regenerated Pydantic models flow through `dagster_rocky.types_generated.ci_diff_schema` and `dagster_rocky.types_generated.branch_promote_schema`, so consumers parsing `rocky ci-diff --semantic` or `rocky branch promote` JSON output now see the typed findings + the three new `AuditEventKind` variants (`BreakingChangesBlocked` / `BreakingChangesAllowed` / `BreakingChangesGateSkipped`). Wheel re-cut against the v1.31.0 engine binary.

### Added

- **`BreakingChange` / `BreakingFinding` / `BreakingSeverity` types** (engine [#508](https://github.com/rocky-data/rocky/pull/508)). New Pydantic models in `dagster_rocky.types_generated.ci_diff_schema` and `dagster_rocky.types_generated.branch_promote_schema` covering the 16-variant `BreakingChange` enum + the three severity levels.
- **`CiDiffOutput.breaking_findings`** field (engine [#509](https://github.com/rocky-data/rocky/pull/509)). Skip-if-empty on the wire; consumers of `rocky ci-diff --semantic` JSON output read findings here.
- **`BranchPromoteOutput.breaking_changes`** field and `AuditEventKind.{BreakingChangesBlocked, BreakingChangesAllowed, BreakingChangesGateSkipped}` variants (engine [#510](https://github.com/rocky-data/rocky/pull/510)). Surfaced through the regenerated `branch_promote_schema` so Dagster ops inspecting promote audit trails can pattern-match on the new variants.

### Changed

- **Note on `datamodel-codegen` numbering**: adding new `JsonSchema`-deriving variants reshuffles `Kind*` / `BreakingChange*` class names in `preview_diff_schema.py` and adjacent files by encounter order. Pure rename churn, no behaviour change. Existing consumers should reference classes via the parent discriminated-union types (`BreakingChange`, `Kind`) rather than the numbered sub-classes.

## [1.28.0] — 2026-05-12

Companion release to engine `v1.30.0`. Headline: **regenerated `MaterializationStrategy` enum picks up `content_addressed`** — the new strategy added to the engine IR ([#496](https://github.com/rocky-data/rocky/pull/496)) and accepted by the TOML sidecar ([#497](https://github.com/rocky-data/rocky/pull/497)) flows through codegen into `dagster_rocky.types_generated.adapter_config_schema` and `dagster_rocky.types_generated.rocky_project_schema`, so consumers parsing Rocky JSON output via Pydantic now see `content_addressed` as a valid discriminator without overriding `extra = "forbid"`. The rest of the engine cycle (rocky-iceberg writer Phases 1–5, `rocky-ir` crate extraction, Plan enum deletion, dbt importer GA framing, arrow+parquet 54→58) is source-invisible to the dagster integration — no JSON output struct shape changed. Wheel re-cut against the v1.30.0 engine binary.

### Added

- **`MaterializationStrategy = "content_addressed"`** (engine [#496](https://github.com/rocky-data/rocky/pull/496) + [#497](https://github.com/rocky-data/rocky/pull/497)). New literal value on the regenerated `MaterializationStrategy` enum surfaced by `dagster_rocky.types_generated.adapter_config_schema` / `rocky_project_schema`. Strictly additive — existing strategy values are unchanged and re-exported from `dagster_rocky.types` under both generated and legacy names.

### Changed

- **`uv lock --upgrade`** ([#474](https://github.com/rocky-data/rocky/pull/474)). Lockfile refresh across transitive dependencies; no direct dependency floor moved.

## [1.27.0] — 2026-05-09

Companion release to engine `v1.29.0`. Source-invisible cycle — the `dagster_rocky.types_generated` layer is unchanged. Engine [#448](https://github.com/rocky-data/rocky/pull/448) (`auto_create_schemas` honoured on transformation pipelines), [#449](https://github.com/rocky-data/rocky/pull/449) (DuckDB MERGE unqualified-LHS), [#453](https://github.com/rocky-data/rocky/pull/453) (state-store error propagation on the model-only run path), and [#454](https://github.com/rocky-data/rocky/pull/454) (security audit fixes) are all transparent to the typed-resource layer — no JSON output struct touched. Wheel re-cut against the v1.29.0 engine binary.

## [1.26.0] — 2026-05-08

Companion release to engine `v1.28.0`. Source-invisible cycle — the `dagster_rocky.types_generated` layer is unchanged. Engine [#441](https://github.com/rocky-data/rocky/pull/441) (`rocky init --template trino`), [#442](https://github.com/rocky-data/rocky/pull/442) (Docker conformance harness behind `trino-conformance` cargo feature), [#443](https://github.com/rocky-data/rocky/pull/443) (`rocky-trino` drops `is_experimental` → adapter promoted from Experimental to Beta), and [#444](https://github.com/rocky-data/rocky/pull/444) (`#[ignore]` pairing for live-coordinator conformance tests under `--all-features`) are all transparent to the typed-resource layer. Wheel re-cut against the v1.28.0 engine binary.

## [1.25.0] — 2026-05-07

Companion release to engine `v1.27.0`. Headline: **regenerated `ImportDbtOutput` Pydantic model** picking up the new optional `emission` block from engine [#428](https://github.com/rocky-data/rocky/pull/428) — `rocky import-dbt` now writes a runnable Rocky repo (`rocky.toml`, per-model SQL + sidecars, verbatim seeds, `MIGRATION-NOTES.md`) and reports the emitted paths + counts via `ImportDbtOutput.emission`. Engine [#433](https://github.com/rocky-data/rocky/pull/433) (dbt generic-test mapping → `[[checks]]`) flows through the same `ImportDbtOutput` shape. Engine [#427](https://github.com/rocky-data/rocky/pull/427) (rocky-trino v0 adapter), [#423](https://github.com/rocky-data/rocky/pull/423) (`rocky run --watch`), and [#435](https://github.com/rocky-data/rocky/pull/435)/[#436](https://github.com/rocky-data/rocky/pull/436) (validate known-types fix + registry-driven refactor) are source-invisible to the dagster integration — the `dagster_rocky.types_generated` layer is otherwise unchanged this cycle. Wheel re-cut against the v1.27.0 engine binary.

### Added

- **`ImportDbtOutput.emission`** (engine [#428](https://github.com/rocky-data/rocky/pull/428)). New `Optional[ImportDbtEmission]` field on the regenerated `ImportDbtOutput` Pydantic model carrying `out_dir`, `rocky_toml_path`, `migration_notes_path`, `models_translated_count`, `models_skipped_count`, `seeds_copied_count`, `adapter_type`, `original_dbt_adapter_type`, and `required_env_vars`. Populated when `rocky import-dbt` is invoked with `--output-dir`; `None` for the legacy validation-only mode. Strictly additive — re-exported from `dagster_rocky.types` for the soft-swap import path.

## [1.24.0] — 2026-05-05

Companion release to engine `v1.26.0`. Headline: **regenerated `AiGenerateOutput` Pydantic model** picking up the new `body_path` + `sidecar_path` fields from engine [#414](https://github.com/rocky-data/rocky/pull/414) — `rocky ai "<intent>"` now writes both the body and a sidecar to disk and reports the resulting paths in the typed JSON output. Engine [#413](https://github.com/rocky-data/rocky/pull/413) (AI prompt tightening) and engine [#415](https://github.com/rocky-data/rocky/pull/415) (env-var substitution in model sidecars) are source-invisible to the dagster integration — the `dagster_rocky.types_generated` layer is otherwise unchanged this cycle. Wheel re-cut against the v1.26.0 engine binary.

### Added

- **`AiGenerateOutput.body_path` + `.sidecar_path`** (engine [#414](https://github.com/rocky-data/rocky/pull/414)). Two new `Optional[str]` fields on the regenerated `AiGenerateOutput` Pydantic model, populated only when `rocky ai` writes the generated model to disk (which is now the default surface — the previous stdout-only mode is gone). Consumers of `RockyResource` that drive `rocky ai` can read `result.body_path` / `result.sidecar_path` to locate the emitted files for downstream actions (e.g. opening them in an editor, kicking off a follow-up `rocky run` against the new model). Strictly additive — re-exported from `dagster_rocky.types` for the soft-swap import path.

## [1.23.0] — 2026-05-04

Companion release to engine `v1.25.0`. Headline: **`RockyResource.branch_approve()` + `RockyResource.branch_promote()`** typed-resource methods that drive the engine's new file-based branch approval gate (engine [#388](https://github.com/rocky-data/rocky/pull/388)). Dagster code can now sign branch approvals and promote branches via `RockyResource` without parsing JSON by hand — the regenerated `dagster_rocky.types_generated.{branch_approve_schema,branch_promote_schema}` exposes `BranchApproveOutput` and `BranchPromoteOutput` (typed `branch_state_hash`, `approvals_used`, `approvals_rejected`, `targets`, `audit`, `success`) as Pydantic v2 models. Engine [#386](https://github.com/rocky-data/rocky/pull/386) (doc-comment Arc-framing strip) propagated through codegen as a small description-text diff on `cost_schema.py` — no shape change.

### Added

- **`RockyResource.branch_approve(...)` + `RockyResource.branch_promote(...)`** (engine [#388](https://github.com/rocky-data/rocky/pull/388)). Two new methods on `RockyResource` that drive the engine's `rocky branch approve` and `rocky branch promote` verbs and return parsed `BranchApproveOutput` / `BranchPromoteOutput`. `branch_promote(name, skip_approval=False, ...)` surfaces the file-based approval gate in the typed return — consumers branch on `result.approvals_used` / `result.approvals_rejected` / `result.audit` / `result.success` without re-parsing the CLI JSON. `skip_approval=True` passes `--skip-approval` to bypass an enabled `[branch.approval]` gate and stamps an `ApprovalSkipped` audit event. Tested in `tests/test_branch_approval.py` against fixture round-trips covering the approved-and-promoted, unapproved-blocked, and skip-approval paths.
- **`BranchApproveOutput` + `BranchPromoteOutput` in `dagster_rocky.types`** (engine [#388](https://github.com/rocky-data/rocky/pull/388)). The regenerated `dagster_rocky.types_generated.branch_approve_schema` and `branch_promote_schema` expose the engine's new typed output structs as Pydantic v2 models. Re-exported from `dagster_rocky.types` for the soft-swap import path. The `__init__.py` barrel picks up both types.

## [1.22.0] — 2026-05-03

Companion release to engine `v1.24.0`. The `dagster_rocky.types_generated` layer is unchanged this cycle — engine [#365](https://github.com/rocky-data/rocky/pull/365) (OTel spans), [#366](https://github.com/rocky-data/rocky/pull/366) (catalog Parquet emit), [#367](https://github.com/rocky-data/rocky/pull/367) (typed-IR internals), and [#368](https://github.com/rocky-data/rocky/pull/368) (catalog state-store enrichment + scope) are all source-invisible to the dagster integration. **Observable downstream:** `RockyResource.catalog()` results now have fully-populated `last_run_id` and `last_materialized_at` fields where they were previously stubbed `None` — Dagster code that branches on `if asset.last_run_id is None` will see populated values for assets that have ever materialized successfully. The catalog artifact at `./.rocky/catalog/` now also includes `edges.parquet` + `assets.parquet` alongside `catalog.json`; the typed-resource layer continues to parse the JSON and the Parquet files are file-only artifacts for downstream BI / DuckDB consumption. Wheel re-cut against the v1.24.0 engine binary.

## [1.21.0] — 2026-05-02

Companion release to engine `v1.23.0`. Headline: **`RockyResource.catalog()`** — new typed-resource method that drives `rocky catalog` and returns a parsed `CatalogOutput`, so Dagster code can consume the engine's project-wide column-level lineage snapshot without parsing JSON by hand. The `dagster_rocky.types_generated` layer regenerates against the new `CatalogOutput` family, the additive `sweep_interval_seconds` / `sweep_budget_ms` fields on `StateRetentionConfig` (engine [#355](https://github.com/rocky-data/rocky/pull/355)), and the additive `PreviewCostOutput.projected_per_model_budget_breaches` field plus the new `PerModelBudgetBreachOutput` model from per-model `[budget]` blocks (engine [#361](https://github.com/rocky-data/rocky/pull/361)). No source-level migration required for existing callers — additive throughout.

### Added

- **`RockyResource.catalog(...)` typed-resource method** (engine [#356](https://github.com/rocky-data/rocky/pull/356)). New method on `RockyResource` that invokes `rocky catalog` and returns a parsed `CatalogOutput` with the column-level lineage graph for the project. Reads the JSON artifact at `./.rocky/catalog/catalog.json` (or the `--out` override) and round-trips it through the regenerated `dagster_rocky.types_generated.catalog_schema` so consumers get full Pydantic typing on `assets`, `edges`, `stats`, the `AssetKind` and `EdgeConfidence` enums, and the `assets_with_star` partial-coverage signal. Tested via the live binary in `tests/scenarios.py` + a fixture round-trip in `tests/test_types.py`.
- **`CatalogOutput` family in `dagster_rocky.types`** (engine [#356](https://github.com/rocky-data/rocky/pull/356)). The regenerated `dagster_rocky.types_generated.catalog_schema` exposes `CatalogOutput`, `CatalogAsset`, `CatalogColumn`, `CatalogEdge`, `CatalogStats`, `AssetKind`, and `EdgeConfidence` as Pydantic v2 models. Re-exported from `dagster_rocky.types` for the soft-swap import path.
- **`PreviewCostOutput.projected_per_model_budget_breaches` + `PerModelBudgetBreachOutput`** (engine [#361](https://github.com/rocky-data/rocky/pull/361)). New `List[PerModelBudgetBreachOutput]` field on the regenerated `PreviewCostOutput`. Each entry carries `model_name` plus the `limit_type` / `limit` / `actual` triple, alongside the resolved `on_breach` so consumers can render advisory-vs-blocking per row. Strictly additive — kept on a separate field so existing consumers of `projected_budget_breaches` (which continues to surface only project-level breaches) are unaffected. Re-exported from `dagster_rocky.types` for the soft-swap import path.
- **`StateRetentionConfig.sweep_interval_seconds` + `.sweep_budget_ms`** (engine [#355](https://github.com/rocky-data/rocky/pull/355)). Two additive fields on the regenerated `StateRetentionConfig` Pydantic model carrying the auto-sweep cadence (default 3600s) and soft wall-clock budget (default 5000ms). Existing configs round-trip without changes — the defaults are populated server-side so consumers that don't set them keep working.



Companion release to engine `v1.22.0`. The `dagster_rocky.types_generated` layer regenerates against the engine's checksum-bisection diff output, the rolling-stats history block, the projected-budget-breaches preview-cost block, and the new state-store retention sweep. The typed-resource layer absorbs the engine's breaking `PreviewModelDiff` shape change automatically — Dagster code that consumes `RockyResource.preview_diff(...)` results doesn't need any source-level migration, the new tagged-enum is exposed as a Pydantic discriminated union.

### Added

- **`PreviewModelDiff.algorithm` discriminated union** (engine [#347](https://github.com/rocky-data/rocky/pull/347)). The regenerated `dagster_rocky.types_generated.preview_diff_schema` exposes the engine's new `PreviewModelDiffAlgorithm` tagged enum as a Pydantic v2 discriminated union with two variants — `Sampled { sampled, sampling_window }` and `Bisection { diff, bisection_stats }`. Consumers branch on `model.algorithm.kind`. The `summary.any_coverage_warning` field stays in place but its semantic widens — it now fires on either sampled-with-coverage-warning or bisection-with-depth-cap.
- **`PreviewCostOutput.projected_budget_breaches`** (engine [#343](https://github.com/rocky-data/rocky/pull/343)). New `List[BudgetBreachOutput]` field on the regenerated `PreviewCostOutput`. Mirrors `RunOutput.budget_breaches` so PR-comment templates and JSON listeners can process both with one code path.
- **`ModelHistoryOutput.rolling_stats`** (engine [#348](https://github.com/rocky-data/rocky/pull/348)). New `Optional[RollingStats]` field exposing rolling z-score on `rows_affected` and `duration_ms` plus a composite `health_score`. Populated when the upstream call passes `--rolling-stats`.
- **`RetentionSweepOutput`** (engine [#349](https://github.com/rocky-data/rocky/pull/349)). New typed wrapper around the `rocky state retention sweep` JSON output — per-domain delete/keep counts plus the dry-run flag.

### Changed

- **`PreviewModelDiff` shape restructure absorbed automatically.** The legacy `model.sampled` / `model.sampling_window` fields move under `model.algorithm` per engine [#347](https://github.com/rocky-data/rocky/pull/347). User code that touched `RockyResource.preview_diff(...)` results through the typed `dagster_rocky.types` re-exports keeps working — Pydantic auto-resolves to the right variant via the `kind` discriminator. Direct readers of the underlying JSON (e.g., `subprocess.run(["rocky", "preview", "diff", "-o", "json"])` and `json.loads`) need to migrate; the `dagster_rocky` typed path absorbs the change.

## [1.19.0] — 2026-05-01

Companion release to engine `v1.21.0`. Headlines: **`RockyComponent.strict_build`** turns three "log and swallow" paths in `build_defs` into hard failures for adopters who never want an empty asset graph to ship as healthy, and **`_run_rocky` streams stderr to the module logger as it runs** so cold-start discover calls no longer go silent for 60+ seconds. Picks up regenerated Pydantic models for `MaterializationOutput.job_ids`.

### Added

- **`RockyComponent.strict_build` opt-in** ([#325](https://github.com/rocky-data/rocky/pull/325)). New boolean field, default `False`. When set to `True`, three "log and swallow" paths in `build_defs` are converted into hard failures: (1) `_maybe_cold_start_discover` re-raises a failing `write_state_to_path` instead of warning and falling through to the empty-state path, (2) `build_defs_from_state` raises `dg.Failure` when state is missing or contains zero discover sources instead of returning empty `Definitions`, and (3) the discover slot of `write_state_to_path` re-raises instead of writing an empty discover envelope. Compile and optimize slots stay best-effort even under `strict_build` — they are augmentation surfaces (compiler diagnostics, optimize recommendations) rather than the asset graph itself, so a missing slot does not signal a broken graph. Use when an empty Rocky asset graph is never an acceptable code-server load — fail the deploy rather than ship a healthy-looking deployment with no assets. Default-off preserves existing behaviour for adopters who rely on best-effort load with empty graph as their failure mode.
- **Regenerated `MaterializationOutput.job_ids` Pydantic field** (engine [#337](https://github.com/rocky-data/rocky/pull/337)). New `List[str]` field carrying the warehouse-side job IDs of the statements each materialization issued. Empty `[]` for adapters that don't surface a job id; consumers can branch on `len(mat.job_ids) > 0` without a None check.

### Changed

- **`RockyResource._run_rocky` streams stderr to the module logger as it runs** ([#336](https://github.com/rocky-data/rocky/pull/336)). Every read-only Rocky CLI invocation that doesn't have a Dagster execution context — `discover`, `compile`, `optimize`, `dag`, `state`, `lineage`, `cost`, `compliance`, `retention_status`, `test`, `ci`, `state_health`, `doctor`, hooks helpers — used to call `subprocess.run(capture_output=True)`, which buffered stderr until exit. Rocky's tracing layer always writes progress lines to stderr, so a 53-connector `rocky discover` produced 60+ seconds of total silence in `dg dev` cold starts and code-server reloads even though the binary was healthy. The buffered path now shares the same `Popen` + sole-reader-threads + watchdog model as `_run_rocky_streaming`, with each stderr line forwarded to the `dagster_rocky.resource` module logger via `_log.info("rocky: %s", line)` instead of a Dagster `context.log`. No public-API change; no caller change. Adopters who want a quieter console can downgrade `dagster_rocky.resource` to WARN. Side effects of the model swap: timeout enforcement now runs through `os.killpg(SIGKILL)` for the buffered path too (instead of `subprocess.TimeoutExpired`), and failure metadata now exposes `stderr_tail` (last 20 lines, capped at 8 KB) instead of `stderr` (full buffer, capped at 8 KB).

## [1.18.1] — 2026-05-01

Patch release. Defensive dedup of asset specs and check specs to survive duplicate table records from `rocky discover`.

### Fixed

- **Defensive dedupe of asset specs and check specs in `RockyComponent`.** When `rocky discover` returned the same `(asset_key, name)` tuple twice — typically a single source whose `tables` list contained the same table name twice, often from upstream metadata races — `_build_check_specs` appended `DEFAULT_CHECK_NAMES` once per duplicate spec, the resulting list contained duplicate `(asset_key, name)` check spec tuples, and `@multi_asset(check_specs=...)` raised `DagsterInvalidDefinitionError`. Symptom: every Rocky-derived asset disappeared from the user's Dagster graph for one bad discover record. Fix is two-layered: (1) `_build_group_contexts` now dedupes by `AssetKey` per group as it walks the discover output and logs a warning naming the offending key + source id, and (2) `_build_check_specs` filters by `(asset_key, name)` as it builds — belt-and-suspenders for any future code path that bypasses the group-level dedup. The matching root-cause fix lives in the engine; this is the orchestrator-side hardening so a single weird source record degrades gracefully instead of taking down the whole asset graph.

## [1.18.0] — 2026-05-01

Companion release to engine `v1.20.0`. Picks up the regenerated Pydantic models for the new catalog-scope shapes on `rocky compact` and `rocky archive`.

### Changed

- **Regenerated `CompactOutput` / `ArchiveOutput` Pydantic models** ([#315](https://github.com/rocky-data/rocky/pull/315)). `model` relaxes from required to optional (`Optional[str]`); four new optional fields land on each — `catalog`, `scope`, `tables` (mapping FQN → per-table statement bundle), and `totals` (`table_count`, `statement_count`). Single-model JSON output is byte-stable, so existing consumers parsing only `model` + `statements` keep working unchanged. New types in `dagster_rocky.types_generated`: `CompactTableEntry`, `CompactTotals`, `ArchiveTableEntry`, `ArchiveTotals`. No changes to the dispatch table in `parse_rocky_output()` — the command discriminator is unchanged.

## [1.17.0] — 2026-04-30

Minor release. Headline: **three additive enhancements to `rocky_source_sensor`** driven by downstream-consumer operational learnings — backlog cap, lifecycle hooks, and resource-key injection. Companion to engine `v1.19.1` but doesn't require it; works against any engine `≥ 1.17.4`.

### Added

- **`rocky_source_sensor` per-tag-key backlog cap (FR-015).** New opt-in `backlog_cap=BacklogCap(tag_key=..., max_in_flight=..., statuses=...)` argument that consults `context.instance.get_runs(...)` before each emit and suppresses the `RunRequest` when the in-flight count for the matched tag value is at or above the cap. The cursor still advances on suppression so the in-flight run picks up the latest data via Rocky's per-source state — avoiding the stuck-tick failure mode where freezing the cursor would re-detect the same sync forever. Default off; existing call sites unchanged. New `BacklogCap` NamedTuple is exported from the package root.
- **`rocky_source_sensor` lifecycle hooks (FR-016).** Three new optional best-effort callbacks — `on_run_request_emitted`, `on_failed_sources`, `on_skip` — each receiving a frozen-dataclass context (`EmitContext` / `FailedSourcesContext` / `SkipContext`). Hooks fire after the sensor decides what to do and never block emits; raised exceptions are caught and logged at WARN. Lets consumers attach OTel metrics, alert webhooks, or audit logs without wrapping the sensor. The four new public types (`EmitContext`, `FailedSourcesContext`, `SkipContext`, plus the existing FR-015 `BacklogCap`) are exported from the package root.
- **`rocky_source_sensor` resource-key injection (FR-017).** The `rocky_resource` argument now accepts either a `RockyResource` instance (legacy form, closure-captured) or a string key (new default `"rocky"`) that the sensor resolves through Dagster's required-resource injection at evaluation time. The keyed form is swap-safe (per-deployment overrides actually apply to the sensor), mock-friendly (`dg.build_sensor_context(resources={"rocky": ...})` works without monkeypatching), and removes the build-order coupling that previously forced the resource to exist before sensor construction. Existing instance-form call sites keep working with no change.

## [1.16.0] — 2026-04-30

Companion release to engine `v1.19.0`. Picks up the regenerated Pydantic model for the new `rocky lineage-diff` command surface and wires it into the dispatch table.

### Added

- **`LineageDiffOutput` Pydantic model + `parse_rocky_output` route** ([#298](https://github.com/rocky-data/rocky/pull/298)). Regenerated from engine v1.19.0's `lineage_diff.schema.json`. New `lineage_diff_schema.py` in `types_generated/`; barrel + curated `types.py` re-exports `LineageDiffOutput`, `LineageDiffResult`, `LineageColumnChange`. `parse_rocky_output` dispatch table grew a `"lineage-diff" → LineageDiffOutput` entry so PyPI consumers decode `lineage-diff` envelopes via the existing facade. Round-tripped end-to-end before merge.

## [1.15.0] — 2026-04-29

Companion release to engine `v1.18.0`. Picks up regenerated Pydantic models for the `rocky preview` command surface (`PreviewCreateOutput` / `PreviewDiffOutput` / `PreviewCostOutput`) and ships a P1 hardening cluster in the resource + component layer.

### Added

- **`PreviewCreateOutput` / `PreviewDiffOutput` / `PreviewCostOutput` Pydantic models** ([#279](https://github.com/rocky-data/rocky/pull/279), [#280](https://github.com/rocky-data/rocky/pull/280)). Regenerated from engine v1.18.0's JSON schemas. Resource / orchestration helpers can now parse `rocky preview <subcommand> --output json` end-to-end without dropping back to raw dicts.

### Fixed

- **`_compile_payload` / `_optimize_payload` propagate `ValidationError` as structured `dg.Failure`** ([#289](https://github.com/rocky-data/rocky/pull/289)). When the engine binary disagrees with the bundled Pydantic models on the JSON shape, the component now surfaces a `dg.Failure` with a "schema mismatch — built against a different rocky binary" message instead of swallowing the parse error and returning `None`. Other transport errors (timeout, missing binary, malformed JSON) remain best-effort.
- **`_verify_engine_version` strips pre-release / build suffixes before semver compare** ([#289](https://github.com/rocky-data/rocky/pull/289)). Versions like `1.17.4-dev` / `1.17.4-rc.1` / `1.17.4+sha.abc123` no longer bypass the version check by failing to parse — the suffixes are stripped before the tuple compare. Closes the silent skip on dev / RC engine builds.
- **`branch_deploy_shadow_suffix` validates `pr_number`** ([#289](https://github.com/rocky-data/rocky/pull/289)). Only positive integer strings are accepted; non-numeric input falls through to the (already-sanitized) `deployment_name` branch instead of being interpolated raw into a schema name.
- **`_collect_lineage` parallelizes per-model `rocky lineage` calls** ([#289](https://github.com/rocky-data/rocky/pull/289)). Fan-out across a bounded `ThreadPoolExecutor` (cap 8 workers); per-PR projects with hundreds of models no longer wait serially through every `rocky lineage --target`.
- **FR-014 `failed_sources` actually reaches `rocky_source_sensor`** ([#284](https://github.com/rocky-data/rocky/pull/284)). The defensive `getattr(result, "failed_sources", None) or []` in 1.14.2 was always returning `[]` because the hand-written `DiscoverResult` in `types.py` didn't declare the field — only the regenerated `DiscoverOutput` did. The sensor now consumes the generated type's field directly, so the warning fires and the silent-drop class of bug is actually covered on the orchestrator side.
- **Argv + stderr redaction in subprocess errors** ([#284](https://github.com/rocky-data/rocky/pull/284)). `dg.Failure` payloads from `RockyResource.run` no longer leak credential-bearing argv (`--token`, env-passthrough secrets) or full stderr buffers into the Dagster UI / structured logs. Both surfaces now run through a shared redaction helper before they leave the process.

## [1.14.2] — 2026-04-26

Companion release to engine `v1.17.4`. Picks up the regenerated Pydantic models for the new `DiscoverOutput.failed_sources` wire field, and threads a sensor-side warning through so projects using `rocky_source_sensor` learn about transient discover failures without misreading them as deletions.

### Added

- **`rocky_source_sensor` warns on `failed_sources` and skips cursor advance for failed ids** ([#270](https://github.com/rocky-data/rocky/pull/270)). When `rocky discover` (now `engine ≥ 1.17.4`) reports any sources that failed metadata fetch, the sensor logs a warning naming the failed ids and leaves their cursor entries untouched so the next tick can re-evaluate them — preventing the asset-graph-shrinkage failure mode where a transient adapter failure looked indistinguishable from a deletion. Sensor still emits run requests for the healthy subset.
- **`DiscoverOutput.failed_sources` Pydantic field** ([#270](https://github.com/rocky-data/rocky/pull/270)). Regenerated `types_generated/discover_schema.py` from the engine's updated JSON schema. Each entry is a `FailedSourceOutput` with `id` / `schema` / `source_type` / `error_class` / `message`. Older engines without the field continue to parse — `failed_sources` defaults to `None` / empty.

### Notes

- Requires engine `≥ 1.17.4` to actually receive `failed_sources` from `rocky discover`. Earlier engines simply omit the field, which the sensor handles gracefully (it treats the absence as "no failures reported").

## [1.14.1] — 2026-04-25

### Fixed

- **`RockyComponent` YAML schema derivation regression (FR-013).** The
  `post_state_write_hook` field added in 1.14.0 had a bare
  `Callable[[Path], None] | None` annotation, which made
  `derive_model_type(RockyComponent)` raise `ResolutionException`
  with no resolver registered. Any YAML-driven load
  (`load_from_defs_folder`, `dg dev`, anything that resolves a
  `defs.yaml` whose `type:` points at `RockyComponent` or a subclass)
  crashed during model derivation regardless of whether the project
  set the hook field. The field now carries a `dg.Resolver` with
  `model_field_type=type(None)`: callables remain settable from
  Python kwargs, but YAML cannot configure the hook (attempting to do
  so raises `ResolutionException` instead of silently dropping the
  value). Pre-existing dagster-rocky tests instantiated the component
  programmatically and bypassed the schema resolver, so the regression
  slipped through 1.14.0 — `tests/test_component.py` now pins
  `derive_model_type` directly and parametrizes over the bool toggles
  released in the same wave.

## [1.14.0] — 2026-04-25

`RockyComponent` genericity wave ([#264](https://github.com/rocky-data/rocky/pull/264)) — three behaviours that every adopter was reimplementing in a subclass move into the framework. All three default off so existing components see no change.

### Added

- **`RockyComponent.discover_on_missing_state: bool = False`** — when
  on, `build_defs` runs `write_state_to_path()` synchronously if the
  local state file is absent at code-server load. Skipped under
  `using_dagster_dev()` (dev relies on the CLI workflow) and for
  non-local-filesystem state management. Failures are logged and
  swallowed so the code server still boots — the status quo for
  missing state is "no Rocky assets" anyway, so the fallback is
  strictly an improvement. Closes the cold-start window where a fresh
  ephemeral pod with no pre-seeded state would yield an empty
  `Definitions` until the next out-of-band sensor tick.

- **`RockyComponent.post_state_write_hook: Callable[[Path], None] | None = None`**
  — optional callback invoked with the state-file path immediately
  after `write_state_to_path()` succeeds. Fires on every successful
  write (cold-start fallback, `dg defs state refresh`, framework
  state-refresh paths). Hook exceptions are logged and swallowed so
  a failing side-effect (typically an S3 / Valkey push of the
  freshly-written cache) cannot block code-server boot. Set
  programmatically in a subclass; YAML resolution of arbitrary
  callables is left to adopters.

- **`RockyComponent.surface_column_lineage: bool = False`** — when on,
  `build_defs` walks `models_dir/*.toml` (skipping `_*.toml` and
  `*.contract.toml`), calls `rocky lineage` per model, and merges the
  resulting `dagster.TableColumnLineage` into each matching
  `AssetSpec`'s `metadata["dagster/column_lineage"]` slot. Match is by
  leaf segment of the asset key — the stock translator and most
  custom translators preserve the model name there. Per-model
  failures (binary missing, lineage compile error, malformed SQL) log
  and skip that entry; a missing `models_dir` is a no-op. Pairs with
  the existing `build_column_lineage()` helper, which has been the
  building block but had no automatic surfacing path.

### Changed

- **Per-slot exception scope in `write_state_to_path` widened from
  `dg.Failure` to `Exception`.** `_compile_payload`, `_optimize_payload`,
  `_dag_payload`, and the discover try/except now log via
  `_log.warning(..., exc_info=True)` and omit the slot on any
  exception. The narrower predicate let real production failures
  (subprocess timeouts, `MemoryError` on large discover dumps,
  transient state-store I/O errors, malformed JSON, future-engine
  `pydantic.ValidationError`) abort the whole write *after* a
  successful discover, throwing away usable state. Same slot-omit
  semantics as before — just robust against the actual exception
  surface.

- **`write_state_to_path` materializes intermediate directories**
  before writing. The framework's local-filesystem path
  (`_store_local_filesystem_state`) `shutil.rmtree`s the state dir
  before calling write, so a missing parent is the expected normal
  case. Previously relied on the dir already existing.

## [1.13.0] — 2026-04-24

Tracks engine 1.17.0 (governance-waveplan polish wave). Three new `RockyResource` / `RockyComponent` surfaces plus a breaking pre-flight validator on the `governance_override` payload:

- **Pluggable per-call kwarg resolvers** on `RockyResource` (engine [#248](https://github.com/rocky-data/rocky/pull/248)) — inject `shadow_suffix` / `governance_override` / `idempotency_key` from the Dagster run context on every call without hand-rolling a composition wrapper.
- **`RockyComponent.surface_compliance` + `.surface_retention_status`** ([#249](https://github.com/rocky-data/rocky/pull/249)) — opt-in YAML attributes auto-wire `rocky compliance` + `rocky retention-status` onto the Dagster asset graph. Default off.
- **Pre-flight `governance_override.workspace_ids` validator** ([#250](https://github.com/rocky-data/rocky/pull/250)) — `dg.Failure` before subprocess spawn when the payload would silently revoke every workspace binding. Complements the engine-side guard; runs post-resolver so it covers `governance_override_fn` outputs too.
- **`PlanResult` governance preview fields** ([#251](https://github.com/rocky-data/rocky/pull/251)) — `env`, `classification_actions`, `mask_actions`, `retention_actions` re-exported alongside `PlanResult`.

### Added

- **`PlanResult` carries the governance preview from engine 1.16.0 follow-up.** New fields on `PlanResult`: `env: str | None`, `classification_actions: list[ClassificationAction]`, `mask_actions: list[MaskAction]`, `retention_actions: list[RetentionAction]`. All default to `[]` / `None` so existing consumers are unaffected. The three action types are re-exported from the package barrel alongside `PlanResult`. Wire shape matches the engine's additive JSON output (`skip_serializing_if = "Vec::is_empty"` on every new field), so parsing a pre-1.16 `rocky plan --output json` still round-trips cleanly.
- **Pluggable per-call kwarg resolvers on `RockyResource`** — three optional callable fields (`shadow_suffix_fn`, `governance_override_fn`, `idempotency_key_fn`) that fire per `run` / `run_streaming` / `run_pipes` invocation to inject kwargs derived from the Dagster run context. Motivated by deployments that need to compute `shadow_suffix` / `governance_override` / `idempotency_key` from the Dagster run context on every call and were previously forced to hand-roll a composition wrapper around the resource.

  Design points (pinned by tests):
  - **Caller-wins.** A resolver fires only when the kwarg is absent from the call; caller-supplied values always win.
  - **`None` is a no-op.** Resolvers can return `None` to opt out conditionally (e.g. outside a branch deploy).
  - **`ResolverContext` is frozen.** Each resolver receives a frozen Pydantic snapshot of the Dagster context, the `filter`, the invoking method, and the caller-supplied kwargs.
  - **`run()` passes `context=None`** (it has no context parameter); `run_streaming()` and `run_pipes()` pass the positional Dagster context.
  - **Resolver exceptions surface as `dg.Failure`** with the resolver's `__qualname__` in the description. A resolver that raises `dg.Failure` directly has its original description preserved.

- **`shadow_suffix_resolver()` convenience factory** in `dagster_rocky.branch_deploy` — returns a `Resolver` closure that calls `branch_deploy_shadow_suffix()` ignoring its context. Wire it into `RockyResource(shadow_suffix_fn=shadow_suffix_resolver())` to auto-inject the branch-deploy suffix on every run method without conditional caller code.

- **Pre-flight `governance_override.workspace_ids` validator.** `RockyResource.run()`, `run_streaming()`, `run_pipes()`, and `resume_run()` now refuse a `governance_override` payload whose `workspace_ids` is an empty list unless the opt-in `allow_empty_workspace_ids=True` is also set. Validation runs on the post-resolver value so the check covers kwargs produced by `governance_override_fn` too. Mirrors the engine-side guard in `rocky run` so the error surfaces as a `dg.Failure` **before** the subprocess is spawned — faster feedback, a cleaner stack trace, and no half-applied warehouse state from a payload that was only ever meant to be a no-op. Omitting `workspace_ids` (or passing `governance_override=None`) still skips the reconciler, unchanged. See the engine CHANGELOG for the full migration note.

- **`RockyResource.compliance(env=None)` / `RockyResource.retention_status(env=None)`** — first-class resource methods that shell out to `rocky compliance` / `rocky retention-status --output json` and return parsed `ComplianceOutput` / `RetentionStatusOutput`. Both accept an optional `env` kwarg that forwards as `--env <env>`. Metadata-only reads against the state store — no warehouse round-trip in v1.
- **`compliance_check_results(output, *, key_resolver)`** (in `observability.py`) — folds a `ComplianceOutput` into one aggregated `AssetCheckResult` (severity `WARN`, `passed=False`) per asset with exceptions. Metadata surface: `rocky/compliance_exception_count`, `rocky/compliance_models`, `rocky/compliance_reasons`, `rocky/compliance_total_{classified,exceptions,masked}`. Exceptions whose model doesn't resolve via the caller's resolver fold into a sentinel `AssetKey(["_compliance"])` so the signal stays visible. Aggregation is deliberate: Dagster rejects duplicate `(asset_key, check_name)` pairs per materialization, so multiple exceptions for the same model (typically one per env) must collapse into one result.
- **`retention_observations(output, *, key_resolver)`** (in `observability.py`) — folds a `RetentionStatusOutput` into one `AssetObservation` per `ModelRetentionStatus` row, keyed by model. Metadata surface: `rocky/retention_model`, `rocky/retention_configured_days` (omitted when `None`), `rocky/retention_warehouse_days` (omitted when `None` — the v1 engine always reports `None` here; the `--drift` warehouse probe is a v2 follow-up), `rocky/retention_in_sync`. Observation (not check) is the right primitive: retention is a configuration signal, not a pass/fail.
- **`COMPLIANCE_CHECK_NAME`, `COMPLIANCE_FALLBACK_ASSET_KEY`, `RETENTION_OBSERVATION_NAME`** — module constants + public re-exports for consumers who want to key on the check / observation names outside the component bridge.
- **`RockyComponent.surface_compliance: bool = False` + `surface_retention_status: bool = False`** — new opt-in YAML attributes. When `surface_compliance` is on, the component pre-declares a `compliance_exception` `AssetCheckSpec` per asset (so the check is visible in the UI before any run) and invokes `RockyResource.compliance()` once per materialization batch. When `surface_retention_status` is on, the component invokes `RockyResource.retention_status()` and yields observations. Binary failures are logged and swallowed — same tolerance as the drift / anomaly path. Both flags default to `False` so existing deployments see no behaviour change.

  Adopters flip both on with two lines in `defs.yaml`:

  ```yaml
  type: dagster_rocky.RockyComponent
  attributes:
    binary_path: rocky
    config_path: rocky/rocky.toml
    surface_compliance: true
    surface_retention_status: true
  ```

- **New top-level re-exports**: `ResolverContext`, `Resolver`, `shadow_suffix_resolver`.

## [1.12.0] — 2026-04-23

Tracks engine 1.16.0 (governance waveplan). New `ComplianceOutput` + `RetentionStatusOutput` Pydantic models, extended `RockyOutput` union, regenerated bindings for classification / masking / role-graph / retention config surfaces.

### Added

- **`ComplianceOutput` and its subtypes** (`ComplianceSummary`, `ColumnClassificationStatus`, `EnvMaskingStatus`, `ComplianceException`) re-exported from the generated barrel (engine [#242](https://github.com/rocky-data/rocky/pull/242)). `parse_rocky_output()` dispatches `"compliance"` → `ComplianceOutput`; the output joins the `RockyOutput` union.
- **`RetentionStatusOutput` + `ModelRetentionStatus`** re-exported from the generated barrel (engine [#244](https://github.com/rocky-data/rocky/pull/244)). `parse_rocky_output()` dispatches `"retention-status"` → `RetentionStatusOutput`; the output joins the `RockyOutput` union. `ModelRetentionStatus.warehouse_days` is `Optional[int]` and always `None` in v1 — the engine's `--drift` warehouse probe is a v2 follow-up; the schema is stable.

### Changed

- **Generated types refreshed** for engine 1.16.0:
  - `RunRecord` (history output) gains the 8-field governance audit trail: `triggering_identity` / `session_source` (`Cli` / `Dagster` / `Lsp` / `HttpApi`) / `git_commit` / `git_branch` / `idempotency_key` / `target_catalog` / `hostname` / `rocky_version` (engine [#240](https://github.com/rocky-data/rocky/pull/240)).
  - `rocky-project.schema.json` regenerated — `ModelConfig` now surfaces `classification: dict[str, str]` + `retention: RetentionPolicy | None`; `RockyConfig` surfaces `mask: dict[str, MaskEntry]`, `classifications: ClassificationsConfig`, `roles: dict[str, RoleConfig]`.
  - `MaskStrategy` enum surfaced in the project schema (`hash` / `redact` / `partial` / `none`).

## [1.11.0] — 2026-04-23

Tracks engine 1.15.0. Adds the `idempotency_key` kwarg to every `RockyResource` run method (wraps FR-004). One PR since v1.10.0.

### Added

- **`idempotency_key: str | None = None` kwarg** on `RockyResource.run()`, `run_streaming()`, and `run_pipes()` (engine [#235](https://github.com/rocky-data/rocky/pull/235), FR-004). Forwards to the CLI as `--idempotency-key <KEY>`. Defence-in-depth below Dagster's `run_key` — catches pod retries, Kafka re-delivery, webhook duplicates, and any duplicate sensor-tick that slipped past `run_key`.

  When the key dedups, the returned `RunResult` surfaces `status = "SkippedIdempotent"` (or `"SkippedInFlight"`) and `skipped_by_run_id` carrying the prior or in-flight `run_id`. Downstream Dagster handlers can key off `result.status.startswith("Skipped")` to emit `AssetObservation` events instead of `MaterializeResult`s for the skip cases.

  ⚠️ Keys are stored **verbatim** in the state store — do not put secrets in idempotency keys.

### Changed

- **Generated types refreshed** for engine 1.15.0: new `status: RunStatus` / `skipped_by_run_id: str | None` / `idempotency_key: str | None` fields on `RunResult`; `RunStatus` enum now includes `SkippedIdempotent` + `SkippedInFlight` variants alongside `Success` / `PartialFailure` / `Failure`. New `IdempotencyConfig` / `DedupPolicy` types surfacing the `[state.idempotency]` TOML block in the project schema.
- **Regenerated fixtures** for all `run.json` / `run_*.json` test fixtures — every captured output now carries `"status": "Success"` (13 fixtures updated).

## [1.10.0] — 2026-04-23

Tracks engine 1.14.0. Ships four GOLD-origin feature requests (Pipes execution mode, strict doctor on startup, `state_health()` accessor, `cost()` wiring) plus a sub-second `state_health()` follow-up. Four PRs since v1.9.0.

### Added

- **`RockyResource.cost()` method** (#218) — wraps `rocky cost <run_id|latest>` and returns a typed `CostOutput`. Closes the Dagster wiring follow-up deferred by engine PR #202. Dispatch-table entry, `regen_fixtures.sh` capture step, and `test_generated_fixtures.py` parse-guard shipped together. No `--model` filter yet (CLI flag exists; follow-up).
- **`RockyComponent` Pipes execution mode** (FR-001, #224) — opt-in `execution_mode="pipes"` wraps `run_pipes` as the execution backend. Custom `RockyPipesMessageReader` subclass catches events at source with `asset_key_fn` + `include_keys` support. 30 new tests. **Spec deviation worth flagging:** `asset_key_fn` signature is `Callable[[list[str]], dg.AssetKey | None]` (not the FR's `Callable[[SourceInfo | ModelInfo], AssetKey]`) because Pipes carries slash-joined paths on the wire, not model objects.
- **Strict `rocky doctor` on `RockyResource` startup** (FR-006, #224) — `setup_for_execution` runs `rocky doctor` when `strict_doctor: bool = False` / `strict_doctor_checks: list[str]` opts in. **Spec deviation:** strictness surface flipped from `fail_on_doctor_critical: list[str] | Literal["none", "all"]` to two fields because Dagster's Pydantic config serializer rejects the `Union` with `DagsterInvalidPythonicConfigDefinitionError`; same semantic space.
- **`RockyResource.state_health()` accessor** (FR-003, #227) — returns a typed `StateHealthResult` Pydantic model. Parses `rocky.toml` backend via `tomllib`, fetches `rocky history` for last-run info, optionally runs a doctor probe; sensor-tick safe (doctor/history failures degrade to typed `None` / error fields rather than propagating `dg.Failure`). 24 new tests.

### Changed

- **`RockyResource.doctor(check=...)` filter** (#229) — optional `check: str | None = None` kwarg forwards to `rocky doctor --check <id>`. `state_health()` now calls `doctor(check="state_rw")` instead of the full doctor suite, cutting probe cost from full-doctor (~1 s) to sub-100 ms. Closes the known follow-up from #227.
- **`SourceInfo.metadata` now carries adapter-namespaced keys** forwarded by the translator (engine #225). Fivetran connectors surface `fivetran.service` / `fivetran.connector_id` / `fivetran.schema_prefix` / `fivetran.custom_tables` / `fivetran.custom_reports` as Dagster asset metadata.
- **Generated types refreshed** for engine 1.14.0: new `ClearSchemaCacheOutput`, new `schemas_cached` field on `DiscoverOutput`, new `metadata` field on `SourceOutput`, new `bytes_scanned` / `bytes_written` on `MaterializationOutput`.

## [1.9.0] — 2026-04-22

Tracks engine 1.13.0 (state-backend reliability hardening + `state_rw` doctor check).

### Changed

- **`types_generated/rocky_project_schema.py` picks up the new `StateConfig.retry` + `StateConfig.on_upload_failure` fields** and the new `StateUploadFailureMode` Pydantic enum from engine 1.13.0. Fully additive — existing code consuming `StateConfig` continues to validate; new fields default to the engine's defaults. IDE hover / Pyright on `StateConfig` now shows the new fields.
- **`tests/fixtures_generated/doctor.json` + `doctor_ci/doctor.json` regenerated** for the new `state_rw` doctor check row in engine 1.13.0. Test-only; no wheel surface change.

## [1.8.0] — 2026-04-21

Tracks engine 1.12.0 (Arc 1 wave 2 + cleanup cascade).

### Fixed

- **`RockyResource.run_streaming` two-readers race on `proc.stderr` (#208)** — the previous implementation spawned a daemon stderr forwarder thread that read `proc.stderr` via `TextIOWrapper` iteration **while** the main thread called `proc.communicate(timeout=…)`, which reads the same pipe FD via raw `os.read`. This violated CPython's documented `subprocess` contract ("the process must have been started with the stream set to `PIPE` and the stream must not be read from otherwise") and under production stderr traffic the `TimeoutExpired` path intermittently failed to fire. Observed twice in production (2026-04-18 and 2026-04-19) where the subprocess ran for hours against a 30-minute configured timeout, triggering a 58-run Dagster queue backlog on the second incident. The race is now eliminated by making the stderr forwarder and a new stdout accumulator the **sole readers** of their pipes, and enforcing the wall-clock timeout externally via a watchdog thread that kills the process group (see Added). Audit of `run_pipes` against upstream `dagster.PipesSubprocessClient` confirmed no analogous bug (upstream inherits stdio by default — no PIPE FDs, no reader threads — and calls `process.wait()` without a timeout); pipes does have a separate gap (no wall-clock timeout at all, only SIGINT on Dagster cancel) that is out of scope for this release.

### Added

- **Watchdog-based subprocess timeout enforcement in `run_streaming` (#208)** — `_run_rocky_streaming` now uses a `threading.Event`-driven watchdog daemon thread that calls `os.killpg(os.getpgid(proc.pid), signal.SIGKILL)` (POSIX) or `proc.kill()` (Windows) when `timeout_seconds` elapses. The main thread calls `proc.wait()` with no timeout; enforcement is pipe-FD-independent so traffic patterns on stderr no longer affect timeout semantics. `Popen` is launched with `start_new_session=True` on POSIX so rocky gets its own process group and any child processes (adapter subprocesses, hook scripts) are reaped alongside the parent. Watchdog-fire is detected via `proc.returncode == -signal.SIGKILL` and surfaces a `dg.Failure` with `description` matching `"timed out after Ns (watchdog-killed)"` and `stderr_tail` / `duration_ms` / `pid` metadata — distinguishable from a native non-zero exit.
- **Separate single-reader threads for stdout and stderr in `run_streaming` (#208)** — the dedicated stdout accumulator (`_accumulate_stdout`) and the existing stderr forwarder (`_forward_stderr_to_context`) each own their pipe end-to-end, restoring conformance with CPython's subprocess contract. Live stderr streaming to `context.log.info` is preserved (the feature that motivated `run_streaming` in the first place).
- **Structured start/end subprocess logging in `run_streaming` (#208)** — one `INFO` line on `Popen` success (`pid`, `timeout_s`, `cmd`) and one on process exit with `pid`, `returncode`, `duration_ms`, `outcome` (`"success"` / `"failure"` / `"partial-success"` / `"timeout-killed"`). Emitted via the module logger `dagster_rocky.resource._log`. Closes the observability gap that made post-mortems on the 2026-04-18 / 2026-04-19 hangs harder than they needed to be.
- **`CostOutput` + `PerModelCostHistorical` Pydantic bindings** (#202) — generated from the new `rocky cost <run_id|latest>` engine schema. Reachable today via `dagster_rocky.types_generated.cost_schema.CostOutput`; `RockyResource.cost(...)` + `parse_rocky_output` dispatch + fixture are a small follow-up (explicitly deferred in #202).
- **`OptimizeRecommendation.compute_cost_per_run` / `storage_cost_per_month` / `downstream_references`** (#203) — regenerated Pydantic bindings now expose the three fields `checks.py:54-59` reads on each recommendation. Previously hand-written drift caused `AttributeError` once `rocky optimize` started producing non-empty recommendations.
- **`MaterializationOutput.started_at: datetime`** (#206) — real per-model wall-clock timestamp captured at execution time, propagated through the regenerated `run_schema.py`. Makes parallel-run ordering honest on the persisted `RunRecord` consumers read via `RockyResource.history()` / `.replay()` / `.cost()`.

### Changed

- **`HistoryResult` soft-swapped to `HistoryOutput`** (#203). Completes the Phase 2 generated-types migration that had been silent because `rocky history` always returned empty. `HistoryResult` / `ModelHistoryResult` are now aliases of the generated CLI-shape classes; hand-written `RunRecord`-shape versions had `finished_at`, `config_hash`, and `models_executed` as a list — none of which the CLI actually emits. `tests/scenarios.py::HISTORY` + the parse assertion were retrofitted to the CLI shape. No external API break: same class names, same import paths.

### Internal

- **`scripts/_normalize_fixture.py`** (#203) gained `WALL_CLOCK_ID_FIELDS = {"run_id"}` and `DERIVED_FROM_WALL_CLOCK_FIELDS = {"compute_cost_per_run", "estimated_monthly_savings"}` so the test-fixture corpus stays byte-stable across regens now that `run_id` and wall-clock-derived cost numbers appear in non-empty arrays.

## [1.7.0] — 2026-04-20

Tracks engine 1.11.0. Regenerated Pydantic bindings for the trust-system arcs (Arcs 1–7 first waves + Arc 6 wave 2 + Arc 7 wave 2 wave-1).

### Added — Trust-system Arc 1 bindings

Pydantic models for the four new engine schemas:

- `BranchOutput` / `BranchEntry` (from `rocky branch create|show`)
- `BranchListOutput` (from `rocky branch list`)
- `BranchDeleteOutput` (from `rocky branch delete`)
- `ReplayOutput` / `ReplayModelOutput` (from `rocky replay <run_id|latest>`)

`ColumnLineageOutput` picks up a new `direction` field (`"upstream"` / `"downstream"`) — additive, no parsing changes for existing consumers.

### Added — Trust-system Arc 2 bindings

- `RunOutput.cost_summary` and per-materialization `cost_usd` flow through the regenerated `RunOutput` model.
- `BudgetConfig` (from `rocky.toml [budget]`) and the `budget_breach` PipelineEvent shape are now typed.

### Added — Trust-system Arc 3 bindings

- `circuit_breaker_tripped` / `_recovered` PipelineEvent variants in the regenerated event union.

### Added — Trust-system Arc 4 bindings

- `TraceOutput` / `TraceLane` / `TraceMaterialization` typed shape for `rocky trace <run_id|latest>` JSON consumers.

### Added — Trust-system Arc 5 bindings

- `AiGenerateOutput.models` field for scoped AI prompt context.

### Added — Trust-system Arc 6 wave 2 bindings

- `PortabilityConfig` (from `[portability]` block) added to the `RockyProject` schema. Lowercase `Dialect` enum (`databricks` / `snowflake` / `bigquery` / `duckdb`) round-trips through the `target_dialect` field.

### Added — Trust-system Arc 7 wave 2 wave-1 bindings

- No new schemas; `--with-seed` is a CLI-only flag that doesn't change any output struct shape. Bindings unchanged for this PR.

### Note

Arc 6 wave 1 (P001) and Arc 7 wave 1 (P002) emit diagnostics that flow through the existing `Diagnostic` shape — no new Pydantic models needed. Codes `P001` (error) and `P002` (warning) appear in the `code` field as plain strings.

## [1.6.0] — 2026-04-20

### Added — Regenerated Pydantic bindings for engine 1.10.0

Engine 1.10.0 closes the perf-resilience roadmap's active arc. The regenerated bindings in `types_generated/` surface the additive schema changes from that push:

- **`PipelineEvent` retry fields** — every adapter retry loop now emits events with `attempt`, `max_attempts`, and `error_class` fields so Dagster subscribers can distinguish "retry 3/5" from "final failure" without string-matching error messages.
- **Hook context schemas** — 15 lifecycle events (`pipeline_start`, `discover_complete`, `compile_complete`, `before_model_run` / `after_model_run` / `model_error`, `before_materialize` / `after_materialize` / `materialize_error`, `before_checks` / `check_result` / `after_checks`, `drift_detected`, `anomaly_detected`, `state_synced`, `pipeline_complete`, `pipeline_error`) wired into `rocky run`. Schemas are exported for subscribers that want to type hook-context JSON.
- **Top-level `[retry]` config** — cross-adapter shared `RetryBudget`. Pydantic parser picks up the new config key; unset = per-adapter budgets (prior behaviour).
- **Additive `CompileOutput` timing fields** from §P3.1's incremental path.

No source code changes in `dagster_rocky` itself — `RockyResource` + `RockyComponent` + the Pipes path all continue to work unchanged against engine 1.10.0. Regenerated models in `types_generated/` pick up the new fields automatically.

Fixture refresh via `just regen-fixtures` against the 1.10.0 binary — committed as part of the engine-v1.10.0 release PR (not re-committed here).

### Upgrading

Pin `rocky >= 1.10.0` in orchestrator environments when upgrading to `dagster-rocky 1.6.0`. Old Rocky binaries (< 1.10.0) that don't emit the new fields may surface Pydantic validation errors on `PipelineEvent` — the retry-event fields are non-optional in the regenerated schema because the engine always serialises them when the adapter is on a retry path.

## [1.5.0] — 2026-04-17

### Added — `RunOutput.interrupted` and regenerated Pydantic bindings for engine 1.8.0

Engine 1.8.0 shipped graceful SIGINT / SIGTERM handling for `rocky run` and a silent-wrong-result fix for BigQuery async polling. On the dagster side, the regenerated bindings surface a new required field on the run payload:

- **`RunOutput.interrupted: bool`** — `true` when the run was cancelled by a shutdown signal. Paired with the engine-side `TableStatus.INTERRUPTED` enum value on the corresponding `TableProgress` rows, so orchestrators can distinguish "user interrupted / pod evicted" from "run failed" and from "run succeeded".

`interrupted` is always serialised by the engine (no skip-if-false), so existing consumers pick it up without code changes — but old Rocky binaries that don't emit the field will now produce a Pydantic validation error. Pin \`rocky >= 1.8.0\` in orchestrator environments when upgrading.

No source code changes in `dagster_rocky` itself — \`RockyResource\` + \`RockyComponent\` + the Pipes path all continue to work unchanged against engine 1.8.0. The regenerated model in \`types_generated/run_schema.py\` picks up the field automatically.

Fixture refresh via \`just regen-fixtures\` against the 1.8.0 binary.

### Upgrading

\`dagster-rocky\` ships independently from the engine. To consume engine 1.8.0 features, either install \`engine-v1.8.0\` on the orchestrator's \`$PATH\` or re-vendor the binary via \`scripts/vendor_rocky.sh\` before updating your pipeline code. Pair updates are recommended: the engine's interrupt-handling and BigQuery polling fixes are silently beneficial on the runtime side even if you don't read \`RunOutput.interrupted\` yet.

## [1.4.0] — 2026-04-17

### Added — Pydantic models for the `rocky_project` schema

Engine 1.7.0 closed the `rocky-project.schema.json` autogen arc — the VS Code-facing project config schema is now fully generated from Rust types. The regenerated bindings ship a new `dagster_rocky.types_generated.rocky_project_schema` module with typed models covering every `RockyConfig` field: `RockyConfig`, `StateConfig`, `CostSection`, `HooksConfig`, `SchemaEvolutionConfig`, `AdapterConfig`, `RetryConfig`, plus the full pipeline surface (`ReplicationPipelineConfig`, `TransformationPipelineConfig`, `QualityPipelineConfig`, `SnapshotPipelineConfig`, `LoadPipelineConfig`) and every assertion / quarantine / governance / load subtype.

No source code changes in `dagster_rocky` itself — the models are published for parity with the CLI-output bindings and as the typed foundation for future orchestrator-side config introspection. Existing consumers are unaffected; `RockyResource` continues to invoke `rocky` as a subprocess.

Fixture refresh via `just regen-fixtures` under the 1.7.0 binary.

### Upgrading

`dagster-rocky` ships independently from the engine. To consume engine 1.7.0 features, either install `engine-v1.7.0` on the orchestrator's `$PATH` or re-vendor the binary via `scripts/vendor_rocky.sh` before updating your pipeline code.

## [1.3.0] — 2026-04-17

### Added — Regenerated Pydantic bindings for engine 1.5.0 + 1.6.0

Engine-side DQX parity work (Phases 1–4) and the `AdapterConfig` JsonSchema derive landed a large crop of new fields in the typed output surface. The regenerated bindings (via `just codegen`) now include:

- **`RunOutput.quarantine: list[QuarantineOutput]`** — row-quarantine outcomes per table (mode, valid/quarantine table names, row counts, ok/error state).
- **`CheckResult.severity: Literal["error", "warning"]`** — per-check severity on every quality check.
- **`CheckDetails.Assertion { kind, column, failing_rows }`** — new variant covering row-level assertions (`not_null`, `unique`, `accepted_values`, `relationships`, `expression`, `row_count_range`, `in_range`, `regex_match`, `aggregate`, `composite`, `not_in_future`, `older_than_n_days`).
- **`AdapterConfig`, `AdapterKind`, `RetryConfig`** — new `adapter_config_schema.py` module with typed models for the adapter-config section.
- Refreshed test fixtures in `tests/fixtures_generated/` with the 1.6.0 version stamp.

No source code changes in `dagster_rocky` itself — pure binding regeneration plus the version bump. Consumers upgrading to engine 1.5.0+ get typed access to every new field; older configs continue to parse because the new fields are all optional / default-empty.

### Upgrading the vendored binary

`dagster-rocky` ships independently from the engine. To consume engine 1.6.0 features, either install `engine-v1.6.0` on the orchestrator's `$PATH` or re-vendor the binary via `scripts/vendor_rocky.sh` before updating your pipeline code.

## [1.2.6] — 2026-04-16

### Added — `DagRunOutput` Pydantic model

Regenerated bindings (via `just codegen`) include the new
`dagster_rocky.types_generated.dag_run_schema.DagRunOutput` and
`DagRunNodeOutput` Pydantic models, picked up from engine 1.2.0's
`rocky run --dag` output. Dagster consumers can now `model_validate_json`
on the output of `rocky run --dag --output json` to get typed per-node
execution results (id, kind, label, layer, status, duration_ms, error).

No source code changes in `dagster_rocky` itself — pure binding
regeneration to keep the typed surface in sync with the engine.

## [Unreleased pre-1.2.6]

### v0.4 — First-class Dagster integration

dagster-rocky 0.4 closes most of the meaningful gaps between dagster-rocky and a "first-class
Dagster integration" — freshness policies, sensors, schedules, drift/anomaly events, partition
support, project scaffold, dg CLI integration, automation conditions, and health probes.

#### Added — Core asset wiring

- **Source `[checks.freshness]` → `FreshnessPolicy`** (T1.1). `RockyComponent` and
  `load_rocky_assets()` automatically attach `dg.FreshnessPolicy.time_window(fail_window=...)` to
  every source-replication asset when `[checks.freshness]` is configured in `rocky.toml`. Uses the
  modern Dagster 1.12+ API, not the deprecated `FreshnessPolicy(maximum_lag_minutes=...)` ctor.
  See `docs/dagster/freshness.md`.
- **Per-model freshness from model TOML frontmatter** (T1.2). Models with `[freshness] max_lag_seconds`
  declared in their TOML get a per-model `FreshnessPolicy` that overrides the pipeline-level default
  for matching tables. Reads from the new `compile.models_detail` field on the engine side.

#### Added — Helpers (standalone, importable from package root)

- **`rocky_source_sensor()`** (T1.3) — Dagster sensor that polls `rocky discover`, tracks
  `last_sync_at` per source in a JSON cursor, and emits `RunRequest` events when sources advance.
  Two granularities: `per_source` (one RunRequest per source) and `per_group` (one per Dagster
  group). Uses datetime parsing for cursor comparison so mixed timezone offsets work correctly.
- **`build_rocky_schedule()`** (T1.5) — thin factory wrapping `dg.ScheduleDefinition` with sensible
  defaults and a `rocky/schedule` namespace tag.
- **`drift_observations(run_result, key_resolver=...)`** (T4.1) — yields one `dg.AssetObservation`
  per drift action. Drift is a structural change, not pass/fail, so observation is the right
  primitive.
- **`anomaly_check_results(run_result, key_resolver=...)`** (T4.2) — yields one `dg.AssetCheckResult`
  per row-count anomaly with severity `WARN`. Check name is the new module constant
  `ANOMALY_CHECK_NAME` (`"row_count_anomaly"`).
- **`optimize_metadata_for_keys(optimize_result, model_to_key=...)`** (T4.4) — builds a
  `{AssetKey: metadata}` dict from a `rocky optimize` result for merging into `AssetSpec.metadata`
  at load time.
- **Contract checks: `discover_contract_rules` + `contract_check_specs_for_model` +
  `contract_check_results_from_diagnostics`** (T4.3) — purely Python translation of Rocky's
  `.contract.toml` validation (compile-time codes E010, E011, E012, E013, W010) into native
  Dagster `AssetCheckSpec` and `AssetCheckResult` events. Three check kinds:
  `contract_required_columns`, `contract_protected_columns`, `contract_column_constraints`.
  Pre-declared per matching model when `RockyComponent` is configured with a `contracts_dir`.
- **Derived-model surfacing: `build_model_specs` + `split_model_specs_by_partition_shape`
  + `ModelGroup`** — translate `compile.models_detail` into per-model `AssetSpec`
  instances and bucket them by partitioning shape so each multi-asset has a single
  consistent `PartitionsDefinition`. Pure-function builders for users with
  hand-rolled multi-assets; `RockyComponent` wires them automatically when the new
  `surface_derived_models=True` config flag is enabled. See
  `docs/dagster/derived-models.md`.
- **Branch deployment detection: `BranchDeploymentInfo` + `is_branch_deployment` +
  `branch_deployment_info` + `branch_deploy_shadow_suffix`** (T5.3, descoped) — read the
  standard Dagster+ env vars (`DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT`, `_DEPLOYMENT_NAME`,
  `_PULL_REQUEST_ID`, `_GIT_SHA`) and derive a stable shadow suffix
  (`_dagster_pr_<n>` / `_dagster_<name>`) for `rocky run --shadow`. The original T5.3
  plan also called for GitHub PR comment posting; that was dropped per the v0.4 review.
  See `docs/dagster/branch-deployments.md`.
- **Partition surface in types/resource (Phase 3 cascade)** — `MaterializationInfo` and
  `RunResult` mirror the engine-side `PartitionInfo` and `PartitionSummary` types.
  `RockyResource.run()` accepts seven new keyword-only partition flags:
  `partition`, `partition_from`, `partition_to`, `latest`, `missing`, `lookback`,
  `parallel`. The flags are defensive — `partition_from` without `partition_to`
  emits neither `--from` nor `--to` rather than an engine error.
- **`RockyResource.run_streaming(context, ...)`** (T2, Pipes-style) — Pipes-style
  alternative to `run()` that spawns rocky via `subprocess.Popen`, forwards rocky's
  stderr (where the engine's `tracing` layer writes `info!()` / `warn!()` macros) to
  `context.log.info` line-by-line as the run progresses, and parses the final stdout
  JSON into a `RunResult` after the subprocess exits. Accepts the same kwargs as
  `run()` (governance override + all 7 partition flags). On failure, captures the
  last 20 stderr lines into the `dg.Failure` metadata as `stderr_tail`. See
  `docs/dagster/pipes.md`.
- **`RockyResource.run_pipes(context, ...)`** (T2, full Dagster Pipes) — full Dagster
  Pipes integration via `dg.PipesSubprocessClient`. The rocky engine (v0.4+) detects
  the `DAGSTER_PIPES_CONTEXT` and `DAGSTER_PIPES_MESSAGES` env vars that the client
  sets, and emits structured Pipes messages on the messages channel:
  `report_asset_materialization` per copied table (with strategy / duration_ms /
  rows_copied / target_table_full_name / sql_hash / partition_key metadata),
  `report_asset_check` per check, and `log` events for run start, completion, and
  drift actions. Returns a `PipesClientCompletedInvocation`; users chain
  `.get_results()` to extract the materialization events Dagster constructed from
  the Pipes messages. This is the canonical Dagster Pipes integration pattern.
- **Richer `MaterializationMetadata` fields** (T1.4) — `target_table_full_name` (always
  set when targeting a known table), `sql_hash` (16-char hex fingerprint of the SQL
  the engine sent to the warehouse, populated for `time_interval` materializations).
  `column_count` and `compile_time_ms` are scaffolded but require derived-model
  output threading; deferred to a follow-up.
- **`build_column_lineage(lineage, model_to_key=...)`** (T4.6) — translates a Rocky
  `ModelLineageResult` into a Dagster `dg.TableColumnLineage` ready to attach to
  `MaterializeResult.metadata`.
- **`partitions_def_for_time_interval()`** + **`partitions_def_for_model_detail()`** (T3) — convert
  Rocky `time_interval` strategies into Dagster's `Hourly|Daily|Monthly|TimeWindow` partitions
  definitions. Hour/month grain key formats convert via `rocky_to_dagster_partition_key()` and
  `dagster_to_rocky_partition_key()` (round-trip idempotent for all grains).
- **`partition_key_arg()`** + **`partition_range_args()`** — CLI argument builders for
  `rocky run --partition` / `--from` / `--to`.
- **`rocky_eager_automation()`** + **`rocky_cron_automation(cron, tz)`** (T5.2) — modern
  `dg.AutomationCondition.eager()` and `on_cron()` for Rocky-managed assets. Replaces the
  deprecated `AutoMaterializePolicy.eager()` API.
- **`rocky_healthcheck(rocky)`** (T5.5) — wrapper around `RockyResource.doctor()` that returns a
  `HealthcheckResult(healthy, doctor_result, error)` dataclass. Suitable for Dagster+ code-location
  health probes, custom asset checks, and ops.
- **`init_rocky_project(target_dir)`** (T5.1) — bootstraps a complete Rocky + Dagster project
  skeleton (defs.yaml + DuckDB-backed rocky.toml + models/ + README.md). Refuses to overwrite
  existing files unless `overwrite=True`.

#### Added — Wired into `RockyComponent` automatically

- **Drift events as `dg.AssetObservation`** — replaces `context.log.warning` for drift detection.
  Asset timeline shows discrete events with `rocky/drift_action`, `rocky/drift_reason`,
  `rocky/drift_table`, and drift count metadata.
- **Anomalies as `dg.AssetCheckResult` with severity `WARN`** — replaces `context.log.warning` for
  row-count anomalies. The `row_count_anomaly` check is pre-declared via
  `DEFAULT_CHECK_NAMES` so the spec is visible in the UI before any run; placeholder check results
  cover the no-anomaly case.
- **Contract checks pre-declared from `contracts_dir`** (T4.3). When `RockyComponent` is
  configured with `contracts_dir`, the component walks `*.contract.toml` files at load time and
  pre-declares one `AssetCheckSpec` per declared rule kind on every asset whose table name
  matches a contract file. At materialization time, contract diagnostics from the cached compile
  state are translated into `AssetCheckResult` events (E010 → required columns; E013 → protected
  columns; E011/E012 → column constraints; W010 → column constraints with severity WARN).
- **Derived-model surfacing in `RockyComponent`** (opt-in via `surface_derived_models=True`).
  When enabled, `build_defs_from_state` additionally builds one `AssetSpec` per entry in
  `compile.models_detail`, splits them by partitioning shape, and creates one multi-asset per
  shape (`rocky_models_daily`, `rocky_models_unpartitioned`, etc.). Each multi-asset uses
  `can_subset=False` until `rocky run --model <name>` lands on the engine side; per-asset
  freshness, optimize metadata, contract specs, and `PartitionsDefinition` all flow through
  automatically.
- **Live log streaming via `_run_filters` (T2)**. The component's standard execution path
  (`_run_filters` inside `_make_rocky_asset`) now calls `RockyResource.run_streaming(context, ...)`
  by default instead of the buffered `run()`. Users get live `rocky: ...` log lines in the
  Dagster run viewer for the duration of every materialization, instead of waiting for the
  subprocess to exit. The behavior is automatic — no config flag, no opt-in. To fall back to
  the buffered path (e.g. in tests that don't want to mock `subprocess.Popen`), call
  `_run_filters(..., streaming=False)`.
- **Per-model freshness override in `_build_group_contexts`** — uses `per_model_freshness_policies()`
  to look up per-table policies, falling back to the pipeline-level default.

#### Added — `dg` CLI integration (T5.1)

- New `[project.entry-points."dagster_dg_cli.registry_modules"]` entry in `pyproject.toml` so
  `dg list components` and `dg scaffold defs dagster_rocky.RockyComponent <name>` discover
  `RockyComponent` automatically without manual configuration.

#### Engine-side changes (consumed by dagster-rocky)

These shipped in the engine to support dagster-rocky's v0.4 features:

- `[checks.freshness]` is now projected into `rocky discover --output json` as the new `checks`
  field on `DiscoverOutput`.
- New `ModelFreshnessConfig` struct + `freshness: Option<ModelFreshnessConfig>` field on `ModelConfig`.
- New `ModelDetail` struct + `models_detail: Vec<ModelDetail>` field on `CompileOutput`.
- `time_interval` materialization strategy fully wired through `rocky-core` (separate engine work).

#### Changed

- `DEFAULT_CHECK_NAMES` is now a 4-tuple (was 3): `("row_count", "column_match", "freshness",
  "row_count_anomaly")`. Existing tests asserting check counts must update from `× 3` to `× 4`.
- `_log_run_diagnostics` no longer logs drift or anomaly warnings — those flow through structured
  events. Contract violations are still logged. Removed `ANOMALY_LOG_THRESHOLD_PCT` constant.
- `_build_group_contexts` now accepts an optional `model_policies: dict[str, FreshnessPolicy]`
  argument. Backwards compatible — defaults to no overrides.

#### Documentation

Seven new doc pages under `docs/src/content/docs/dagster/`:

- `freshness.md` (order 9)
- `sensors.md` (order 10)
- `schedules.md` (order 11)
- `observability.md` (order 12)
- `partitions.md` (order 13)
- `automation.md` (order 14)
- `health.md` (order 15)
- `scaffold.md` (order 16)

#### Tests

- 9 new test modules (sensor, schedules, observability, column_lineage, automation, health,
  scaffold, partitions, freshness extension).
- 91+ new tests; total suite now 155+ tests, all passing.

#### Migration from v0.3.0

No breaking API changes. The default `RockyComponent` behavior is additive:

- Drift and anomaly events now appear in the asset timeline. Users with existing alerting on
  `context.log.warning` should migrate to alerts on `AssetObservation` and `AssetCheckResult`.
- The `row_count_anomaly` check is added to every Rocky asset. Tests that count check specs need
  to update from `× 3` to `× 4`.

See [GitHub Releases (filtered to dagster-rocky)](https://github.com/rocky-data/rocky/releases?q=dagster) for detailed release notes. dagster-rocky is released from the `rocky-data/rocky` monorepo under the `dagster-v*` tag prefix.
