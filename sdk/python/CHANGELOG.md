# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.37.0] — 2026-12-26

For engine 1.99.0.

### Upgrade notes

- **Use 0.37.0 with engine 1.99.0.**
- **Release and install this version before the engine that writes named callers.** That engine's audit output can hold `principal_id_source: "serve_token"`. Rocky SDK 0.36.0 rejects the value.
- **Numbered generated enums moved again.** For example, `audit_for_schema` no longer has `PrincipalIdSource5`. Do not import numbered helpers.

### Added

- `AiContractOutput` has the new fields `checks_toml`, `saved_checks_path` and `check_notes`: the data checks that `rocky ai-contract` drafts with the contract (#3215). The new field `contract_notes` holds notes about the contract. An older engine leaves them out.
- The generated audit models gain `principal_token_id`, and `principal_id_source` accepts `serve_token`. A run in the generated history model gains `actor` and `model_decisions`, the skip, build and reuse decisions that the run recorded (#2759).
- `ReviewStatusOutput` and a product's approval gain `approved_by` (`id`, `source`, `verified`): the person the approval record names. `ProductApproveOutput` gains it too, and the generated `/meta` model gains `can_approve`.
- Each execution in `ModelHistoryResult`, which `RockyClient.history(model=...)` returns, gains `run_id`, `finished_at`, `target`, `stored_bytes` and `stored_bytes_basis` (#3289). They are `None` when the engine did not record them, or is too old to send them.

### Changed

- The generated `JobStatus` and `JobListOutput` models lose `principal` and gain `from_scheduler`, `True` for a job the server's scheduler started (#3119). Use `actor` for the person who submitted a job.
- With engine 1.99.0, `RockyClient.plan()` returns empty `classification_actions`, `mask_actions` and `retention_actions`. `rocky plan` lists those rows only where `rocky run` reconciles governance, which needs `--all` or `--models`. The method passes neither, so an empty list does not mean "not configured" (#3074).

### Fixed

- **A failed command that leaves cut-off JSON now raises `RockyCommandError`** (#3349), with the exit code and the last stderr lines. A non-zero exit counts as a partial result only when stdout is one complete JSON object. For the cut-off case, `run`, `run_model`, `resume_run`, `apply`, `compile`, `test`, `ci`, `doctor`, `freshness` and `product_verify` raised `RockyOutputParseError` before. Code that catches only that class for this case must also catch `RockyCommandError`. Other methods raised `RockyPartialFailure`, a subclass of `RockyCommandError`.

## [0.36.0] — 2026-12-11

For engine 1.98.0.

### Upgrade notes

- **Use 0.36.0 with engine 1.98.0.** Engine 1.98.0 adds the job kind `lineage_diff`. The generated `JobStatus` and `JobListOutput` of 0.35.0 reject it.
- **The generated `ScheduleStatusOutput` needs engine 1.98.0.** `paused`, on each pipeline and in `counts`, is a required field. Output from engine 1.97.0 or older fails to parse with this model. `RockyClient` never parses that output.
- **Numbered generated enums moved again.** In `job_status_schema`, `JobKind14`–`JobKind26` are now `JobKind15`–`JobKind27`. Do not import numbered helpers. Use the named classes (`JobStatus`, `JobListOutput`).

### Added

- `ScheduleStatusOutput` gains `paused` on each pipeline and in `counts`, and `planned_fires`, the cron slots of the next 24 hours.
- `JobStatus.kind` accepts `lineage_diff`.
- The autonomy budget in the `rocky policy show` output gains `used`.
- `AiSyncProposal` gains `applied`, `true` when `--apply` wrote the proposal.
- `WatermarkEntry`, hand-written and generated, gains `append_unconfirmed`. The next incremental run refuses a table where it is true.

## [0.35.0] — 2026-12-01

For engine 1.97.0.

### Added

- Generated models gain the fields of the server reads added in engine 1.95.0 and later (estimate, history, hooks, tests, jobs), and `[fulfill] strict_dialect`.
- Generated model `JobListOutput`, the body of the server's `GET /api/v1/jobs`. `JobStatus` gains the optional `terminates_delivered`, so an older SDK reads the new body unchanged.

### Changed

- `RockyClient.compile()` raises `RockyCommandError` when the output holds an `E074` diagnostic. The engine now reports a model whose SQL does not parse per model, and leaves it and its readers out of the result. The client refuses that result, so a caller (Dagster among them) does not silently build from a project with models missing. The HTTP path still raises on the server's error.

## [0.34.0] — 2026-11-23

### Upgrade notes

- **Use 0.34.0 with engine 1.94.0.** Engine 1.94.0 emits policy capability `run` and new audit kinds (`failing_tests_allowed`, `failing_tests_blocked`, `test_evidence_missing`). Rocky SDK 0.33.0 rejects those values, so upgrade the SDK with the engine.

### Added

- Child connector license and tier (engine, unreleased). The generated `ConnectorLoadInfo` in `load_schema` gains `license` and `support_tier`, with the new enum `ConnectorSupportTier` (`reference`, `community`, `unknown`).

## [0.33.0] — 2026-11-14

For engine 1.93.0. Every new field is optional, so this release still parses older engines' output.

### Upgrade notes

- **0.32.0 cannot parse `rocky cost --month` from engine 1.93.0 once an AI call is recorded in that month.** Its generated `CostUnit` rejects `ai_input_tokens` and `ai_output_tokens`, and `egress_bytes`, which no adapter reports yet. `RockyClient.cost_by_product()` then raises, and `RockyClient.product_status()` can too, because it carries the same month cost. dagster-rocky wraps both. Upgrade to 0.33.0 before you run engine 1.93.0.
- **0.32.0 cannot parse `rocky schedule status` from engine 1.93.0 when a source is freeze-held.** Its generated `ScheduleStatusOutput` rejects the throttle kind `freeze_hold`. Upgrade to 0.33.0 if you read schedule status with the generated models. `RockyClient` itself never parses that output.
- **Numbered generated enums moved.** In `compile_schema`, `Type1`–`Type11` are now `Type3`–`Type13`. In `dag_schema`, `Type13`–`Type23` are now `Type15`–`Type25`. In `rocky_project_schema`, `Type` is now `Type28`, and `Type25`–`Type43` are now `Type29`–`Type47`. Most old names still import but name a different enum: `compile_schema.Type3` was `time_interval` and is now `incremental`. Do not import numbered helpers. Use the named classes (`CompileOutput`, `AdapterConfig` and so on).

### Added

- Freeze holds (engine #2569). A schedule throttle's `kind` accepts `freeze_hold` (new generated `ScheduleThrottleKind3`). New generated `RunHold` (`kind`, `freeze_id`, `scope`, `reason`): `RunResult.hold` and the tick's `ExecutedRunOutput.hold` are set when an active freeze marker withheld work. `TickCounts` gains `held`, and its `failed` and `partial` no longer count runs a freeze held.
- Open volume breaches (engine #2581). New generated `ProductClearBreachOutput`, for `rocky product clear-breach`, and `ProductVolumeBreachStatus`. `ProductStatusOutput` gains `open_volume_breaches`, and `VolumeCheckOutput` gains `held_by_open_breach`. `RockyClient` has no method for `clear-breach` yet, and `parse_rocky_output()` does not route its output: import the model from `rocky_sdk.types_generated`.
- Volume ranges judged per load (engine #2584). `VolumeCheckOutput` and the product status `ProductVolumeStatus` gain `basis` (`total_rows`, `rows_added`, `rows_touched` or `partition_rows`). `ProductVolumeStatus` gains `reason`, set when the verdict is `not_evaluated`.
- AI-token and egress cost (engine #2584). `CostUnit` gains `egress_bytes`, `ai_input_tokens` and `ai_output_tokens`. The month cost's `not_measured` gains `egress_unreported_executions`, `ai_calls_without_usage` and `ai_records_dropped`. `MaterializationOutput`, the hand-written `MaterializationInfo` and `ModelExecution` gain `egress_bytes`; no adapter fills it yet.
- `AiContractOutput` gains `unresolved_sources`: source tables the engine could not describe from the warehouse (engine #2579).
- DuckDB `attach` config (engine #2580, #2585). The generated `AdapterConfig` gains `attach`, a list of Iceberg REST catalogs or DuckLake stores, with the new `DuckDbAttachS3` and `DuckDbAttachAuthorization`.

### Changed

- `RockyClient.profile()` and `RockyClient.ai_contract()` no longer say DuckDB only: engine 1.93.0 profiles on any configured warehouse (engine #2583). `sample > 0` is still DuckDB only; on another warehouse the profile comes back with `unavailable` set. `ProfileOutput.profiled_table` now carries the catalog when the target has one.
- Generated docstrings follow engine 1.93.0, among them the product volume range, which is now judged per load.

## [0.32.0] — 2026-11-10

For engine 1.92.0. Engine 1.92.0 is the first release that fills the money fields added in 0.31.0.

### Added

- Monthly product budgets. The generated `ProductMonthCost` gains `budget`, `breach_events` and `breach_events_skipped`, `RunOutput` gains `product_budgets`, and `ProductStatusOutput` gains `cost_month` and `cost_month_error`; each is `None` or empty when the engine leaves it out. New generated models: `ProductBudgetStatus`, `ProductBudgetCheck`, `ProductBudgetBreachEvent`, `ProductBudgetVerdict`, `ProductBudgetLimitType`, `RunProductBudget` and `ProductCostMonth`. The generated project config gains `ProductBudgetConfig` and `ProductBudgetBreachAction`.

## [0.31.0] — 2026-11-08

### Added

- The generated `ConnectorConfig` gains an optional `options`: the `[connector.<name>.options]` table, any TOML table, that engine 1.91.0 passes to the connector program as `options.json`.
- The generated transformation pipeline config gains an optional `allow_empty_models`.
- The generated `ProductMonthCost` and `ProductMonthCostOutput` gain money fields (filled by the engine release after 1.91.0): `money`, `money_status` and `money_parts` per product, and `measured_total_money*` and `unallocated_money*` per month. New generated models: `MoneyStatus`, `MoneyFigure` and `MoneyPart`.

### Changed

- The generated types now come from `datamodel-code-generator` 0.91 (was below 0.84). The only change: `HealthCheck.details` is now `list[Detail]`, where `Detail` is a `list[str]` of exactly two items. A `details` row with any other length now fails validation. The dev dependency is pinned to `>=0.91.0,<0.92`.
- The generated `[state]` config's `on_schema_mismatch` no longer defaults to `"recreate"`; it defaults to `None`, which means the backend default (engine 1.91.0: `fail` on `local`, `recreate` on remote backends).
- Generated docstrings for `extension_directory` and the schema-mismatch policies follow engine 1.91.0.
- The generated project `CostSection` no longer defaults `storage_cost_per_gb_month` to `0.023` or `compute_cost_per_dbu` to `0.4`. Both are `None` when unset.

## [0.30.0] — 2026-11-07

### Added

- The generated `RunOutput` gains `source_volumes` (`SourceVolumeCheckOutput`: `product`, `model`, `table`, `row_count`, `min_rows`, `max_rows`, `severity`, `verdict`, `reason`), one row per declared source row range a production run checked. `RunResult.source_volumes` carries the same rows. `SourceVolumeCheckOutput` is exported from `rocky_sdk.types_generated`.
- The generated `ProductStatusOutput` gains an optional `source_volumes` (`ProductSourceVolumeStatus`), and the generated product spec's `SourceSpec` an optional `volume` (`SourceVolumeSpec`).
- The generated `ConnectorConfig` gains an optional `keep_scratch`.

### Changed

- The generated volume-severity enums are renumbered: `VolumeSeverity` and `VolumeSeverity5`–`VolumeSeverity7` are now `VolumeSeverity3`–`VolumeSeverity6`. Code that imports one of these numbered names must follow the rename; the values are unchanged.
- Development dependencies are refreshed. `datamodel-code-generator` stays below 0.84, because 0.90 changes the generated `HealthCheck.details` type.

## [0.29.0] — 2026-10-23

### Added

- `RockyClient.cost_by_product(month)` runs `rocky cost --month YYYY-MM --by product` and returns the generated `ProductMonthCostOutput` (production cost per data product, in physical units). `ProductMonthCostOutput` and its related models are exported from `rocky_sdk.types_generated`.
- The generated `LoadOutput` gains an optional `connector` (`ConnectorLoadInfo`), the result of `rocky load --connector`.
- `MaterializationInfo` and the generated run and cost models gain an optional `upstream_reads` (`UpstreamReads`: per upstream table the rows scanned, the projected columns and an estimated byte count). `UpstreamReads` is exported from `rocky_sdk.types`.
- `RunResult` gains `source_syncs`: one loose `dict` row per source connector the run waited for or started a sync on (`id`, `schema`, `outcome`, `waited_secs`, `last_sync_at`, `triggered`, `detail`). The generated `RunOutput` carries the typed `SourceSyncOutput`.
- `DiscoverResult` gains `sync_trigger` (default `False`): `True` when the pipeline starts its own source syncs. An orchestrator that reacts to `last_sync_at` should stand down for such a pipeline.
- The generated `ProductSpec` output gains an optional `volume` (`VolumeSpec`: `min_rows`, `max_rows`, `severity`), the declared row range of a product's output.
- `RunResult` and the generated run models gain `volume_warnings`, and `MaterializationInfo` and the generated materialization model an optional `volume` (`VolumeCheckOutput`: the row count, the range and the verdict). `VolumeCheckOutput` is exported from `rocky_sdk.types_generated`.
- The generated `ProductStatusOutput` gains an optional `volume` (`ProductVolumeStatus`).

## [0.28.0] — 2026-10-21

Pairs with engine 1.88.0.

### Added

- The generated `ProductSpec` model gains `deliver_by` and `timezone`, the optional delivery deadline of a product spec.
- The generated `ProductStatusOutput` and `SchedulePipelineStatus` models gain an optional `delivery` (`DeliveryStatus`, with a `DurationEstimateStatus` estimate). Both are exported from `rocky_sdk.types_generated`.
- The generated `SchedulePipelineStatus` model gains an optional `latest_start` (`LatestStartStatus`), exported from `rocky_sdk.types_generated`.
- The generated config models gain `region` on pipeline sources, targets and `[ai]`, a `residency` section (`ResidencyConfig`, `ResidencyAllow`), and the DuckDB adapter's `offline` and `extension_directory`.

## [0.27.0] — 2026-10-20

Pairs with engine 1.87.0.

### Added

- `ModelFreshnessConfig` gains `warn_after`, `error_after`, `time_column` and `severity`, and a `budget_seconds()` method. The new module-level `freshness_budget_seconds()` returns the seconds until a model first reports stale: the smaller of `warn_after` and `error_after`, or the deprecated `max_lag_seconds`. It mirrors the engine's freshness grammar (an integer and one unit of `s`, `h` or `d`).
- Generated models for the engine 1.87.0 outputs: stored bytes per model in `rocky cost`, approval rows in `rocky audit` and `rocky brief` (`kind`, `approval_channel`), `ReviewOutput.decision_ref`, and a model's `warn_after` / `error_after` in the compile and dag outputs.
- The generated config models gain `warn_after` / `error_after` on pipeline, project and product freshness, and the three new `[cost]` prices: `compute_cost_per_machine_hour`, `cross_region_transfer_cost_per_gb` and `ai_cost_per_million_tokens`.

### Changed

- These fields are now optional, because a block written with `warn_after` / `error_after` does not carry them. Code that read them as always set must handle `None`.
  - `ModelFreshnessConfig.max_lag_seconds`.
  - `threshold_seconds` on the generated pipeline and project freshness models.
  - `max_lag` on the generated product freshness model.

## [0.26.0] — 2026-10-17

### Changed

- `RockyClient(state_path=...)` now defaults to `None`. The client omits `--state-path`, so the engine resolves the state file itself. Before, it always sent `--state-path .rocky-state.redb`. An explicit `state_path` still works.

### Fixed

- The lazy `rocky --version` check no longer marks itself done after a timeout, an `OSError`, or an unparseable version. The next call retries the check, up to three attempts in all. Then the client stops checking. A hanging `rocky --version` costs at most three probes. The client logs one warning.

## [0.25.0] — 2026-10-16

### Added

- `CiDiffOutput.incomplete_lineage` and `LineageDiffOutput.incomplete_lineage`: the changed models, and the models downstream of them, whose lineage is known to be incomplete. `None` (HEAD did not compile, or an older engine) means unknown, not complete. `IncompleteLineageRecord` is now exported from `rocky_sdk.types_generated`.

### Changed

- The generated `RockyType` models change the `DecimalUnsized` tag to an object that carries the scale: `{"DecimalUnsized": {"scale": 2}}`, with `scale` `None` when the engine does not know it. Before, it was the bare string `"DecimalUnsized"`.

## [0.24.0] — 2026-10-16

### Added

- `PlanResult.override_match_counts` and `RunResult.override_match_counts`: how many tables each `[[table_overrides]]` rule matches. `rocky plan` and `rocky run` report the same numbers.
- `ModelLineageResult.incomplete_lineage` and `ColumnLineageResult.incomplete_lineage`: the models whose lineage is known to be incomplete. `None` (an older engine) means unknown, not complete.
- The generated `RockyType` models gain the `DecimalUnsized` tag: a decimal whose precision and scale the engine does not claim, such as `SUM` over a decimal.

## [0.23.0] — 2026-10-15

### Changed

- Generated models follow the `schemars` 1.x schemas. `Decimal.precision` and `Decimal.scale` now reject values above 255. `HooksConfig` accepts its per-event hook keys as typed extras. The `HookConfigOrList` class is gone from `rocky_project_schema`; its union is now inline.

## [0.22.1] — 2026-10-14

### Fixed

- **`rocky-sdk[classify]` installs a laya that the SDK accepts again.** 0.22.0 pinned the extra to `laya==0.4.2`, but `rocky_sdk.classify` accepts only laya 0.3.26, which its accuracy was measured on. So `suggest(..., use_model=True)` always raised `ImportError`. The extra is back to `laya==0.3.26`. If you installed 0.22.0 with `classify`, upgrade to 0.22.1.

## [0.22.0] — 2026-10-14

Pairs with engine 1.81.0.

### Changed

- Generated models follow engine 1.81.0. `JobStatus.state` gains `cancelled`, so code that matches every state needs the new case. The error envelope documents the `job_not_running` and `job_not_cancellable` codes. `SettingsOutput.allowed_hosts` is now also reported on a loopback bind without `--ui`.
- `datamodel-code-generator` is now 0.83.0 (Dependabot #100). The generated model-detail types change shape: the recursive `RockyType` is now a `RootModel` class, not an inline union, so a column's `data_type` value is read through `.root`. `Array` and `Map` elements are `RockyType` roots too, read through `.root`. A `Map` now must have exactly two entries.

## [0.21.0] — 2026-10-09

Pairs with engine 1.80.0.

### Changed

- Generated models follow engine 1.80.0. `RunOutput` and `DagRunOutput` gain `consumer_diagnostics`, the `E060` consumer errors a run reports without failing. `LineageOutput` gains `consumers`, the downstream consumers that read the model. `DocsOutput` gains `consumers_count`, `ImportDbtOutput` gains `consumers_imported`, and the `rocky.toml` model gains `[contracts] strict`.
- The hand-written `RunResult` in `rocky_sdk.types` also gains `consumer_diagnostics`, and `ModelLineageResult` gains `consumers` as loose `dict` entries.

## [0.20.0] — 2026-10-09

Pairs with engine 1.79.0.

### Changed

- Generated models follow engine 1.79.0. New: `LintOutput` (`rocky lint`), the `rocky docs` site and Parquet outputs, project metadata, and `[selectors]` in the `rocky.toml` model. `PlanOutput` gains `cost_preview` and `first_run_fills`.
- The hand-written `PlanOutput` in `rocky_sdk.types` also gains `cost_preview` and `first_run_fills`. Both are kept as loose `dict` values; the typed shape is on the generated model.
- New enum values and fields: job kind `approve`, approver source `http_api`, and `MetaOutput.token_scope`. `ImportDbtOutput` gains a `not_null_constraints` count, and its contract warning now says the contract was written. Code that matches these enums exhaustively must add the new values.

## [0.19.0] — 2026-10-08

Pairs with engine 1.78.0.

### Changed

- Generated models follow engine 1.78.0. Row-selection lineage edges can now have the kinds `distinct_on` and `order_limit`; `kind` stays a string, so older code keeps working.
- The adapter `extra` map and the DuckDB, Databricks and Snowflake connection fields print a resolved `${VAR}` as `${NAME}` (engine change; the generated field docs now say so).

## [0.18.0] — 2026-10-07

Pairs with engine 1.77.0.

### Added

- **`RockyClient.profile(model, *, column=None, sample=0)`** wraps `rocky profile` and returns `ProfileOutput`. `sample > 0` needs the engine release that adds `rocky profile --sample`.
- **`rocky_sdk.classify`**: an opt-in aid that suggests personal-data `[classification]` tags for a model's columns. `suggest()` writes nothing. A person accepts or rejects each suggestion, and `apply_accepted()` adds only the accepted tags to the model sidecar. It never changes an existing tag. Pattern rules run with no extra dependencies. The optional extra `rocky-sdk[classify]` adds the local Laya model (`laya==0.3.26`, PyTorch), which looks again at columns the rules left untagged. On a 160-column test set the combination found 68 of 72 personal-data columns, and 24 of its 92 suggestions were wrong.
- **`RockyClient.package_add(spec, *, vars=None, target_schema=None, compiled=None, build_empty=None, allow_secret_var=False, dbt_timeout=None)`**, `package_update(name=None, ...)`, `package_list()` and `package_remove(name, *, force=False)` wrap the new `rocky package` verbs, which vendor dbt Hub packages as Rocky models. They return `PackageAddOutput`, `PackageUpdateOutput`, `PackageListOutput` and `PackageRemoveOutput`. A refusal (`E055`) raises `RockyCommandError`; findings to review (`W055`) are in `diagnostics`.

### Changed

- Generated models follow engine 1.77.0, including the new `package_*` and `freshness` outputs. The `package_*` methods need engine 1.77.0.

## [0.17.0] — 2026-10-03

Pairs with engine 1.76.0.

### Added

- **`RockyClient.reconcile_watermark(pipeline, *, tables=None, dry_run=False)`** wraps the new `rocky state reconcile-watermark` and returns `ReconcileWatermarkOutput`. It sets each incremental cursor from the target's maximum timestamp. Needs engine 1.76.0. (#1814)
- **`RunResult.shadow_comparison`**: the comparison a `rocky run --shadow` makes before it drops its shadow objects. Absent on ordinary runs. (#2198)
- Generated models follow the engine: `ReviewOutput.conditional_drops` (#2217) and `CompareOutput.tables_no_baseline` (#2198).

### Changed

- **Breaking: `plan_promote()` needs engine 1.76.0.** Promote plan targets gain required fields (structured coordinates, `strategy`, `pre_drop_statement`, `production_upstreams`; #2024). Parsing a non-empty promote plan from engine 1.75.0 or earlier fails on the missing fields. Upgrade the engine with the SDK.

## [0.16.0] — 2026-09-30

Pairs with engine 1.75.0.

### Added

- **Worked `Example:` blocks on the six `product_*` client methods.** `product_verify`, `product_compile`, `product_approve`, `product_status`, `product_list` and `product_journal` now carry the same reST-style example the other typed methods use. `product_verify`'s example branches on `status` rather than a caught exception; `product_journal`'s distinguishes a known product with an empty journal from a product the project does not know, which raises `RockyCommandError`. (#1802)

### Changed

- **`RunResult` gains `anomaly_evaluated`.** One `AnomalyEvaluation` entry per table the run considered for row-count anomaly detection, saying whether the detector evaluated it and, when it did not, why. `RunResult.anomalies` alone means both "nothing anomalous" and "nothing looked at" (#1790). Added to the hand-written runtime models and the generated ones; an engine that does not emit the field parses as before, with an empty list. (#1790)
- **`ModelDetail` loses `incrementality_hint`, and `OptimizeResult` loses `incrementality_note`.** The generated models and the hand-written runtime models follow the engine, which stopped emitting both: the hint recommended `type = "incremental"` on transformation models, which the engine now refuses (E037). (#1990)
- **`ReviewQueueEntry.classification_weight` is renamed `change_class_weight`.** The generated model follows the engine's rename: the weight is the change class of the escalated decision (a breaking schema change outranks a bare mutating verb, which outranks an additive or value-only change), and it never read a column classification. The field is required, so code that names it breaks at parse time rather than reading a `None`. Needs the engine release that carries the rename; against an older binary the SDK sees the old key and the model rejects it. (#2009)
- **`MIN_ROCKY_VERSION` is `1.35.0`, up from `1.34.0`.** The floor is shared with `dagster-rocky`, whose plan/apply path needs a `plan_id` from `rocky plan` for every project shape, and a replication-only project first got a content-addressed `plan_id` in engine 1.35.0. Against a 1.34.x binary the old floor passed the version check and the run then failed with "rocky plan did not emit a plan_id", with a hint naming the version already installed. A 1.34.x binary is now refused by `RockyVersionError` before any command runs. (#1984)
- **`DriftAction`, `AnomalyResult` and `AnomalyEvaluation` gain `asset_key`.** The Dagster-style asset key path, the same convention `MaterializationInfo`/`TableError` already carry, so a consumer can key off it without re-deriving it from `table`. Added to the hand-written runtime models and the generated ones, required on both — no back-compat default for an engine that predates this field, matching every other required field in `schemas/run.schema.json`. Needs engine #2073. (#2073)
- **`RockyClient` no longer passes inherited `DAGSTER_PIPES_*` variables to the `rocky` it starts.** A script that Dagster launched through Pipes, and that calls `rocky` through `RockyClient`, used to hand `rocky` the script's own Pipes channel. From the next engine release, `rocky` refuses to run when it cannot open that channel. The client now removes every `DAGSTER_PIPES_*` variable from the child environment of its ordinary calls. Dagster's own Pipes launch of `rocky apply` (through `PipesSubprocessClient`) keeps them. (#2164)
- **`MaterializationInfo` gains `notes`.** A list of run notes for one materialization. It holds a completed switch between `view` and `full_refresh`, and why `drop_existing_kind` was not used after a failed kind probe. It is empty when there is nothing to report. Added to the hand-written runtime models and the generated `MaterializationOutput`. An engine that does not emit the field parses as before, with an empty list. (#2037)
- **`PlanResult` gains `skipped`.** One `SkippedModel` (`model` and `reason`) for each model `rocky plan` left out of the preview: a strategy the compiler refuses (`ephemeral`, E038), or SQL that needs a live warehouse to render. It is empty when every model rendered. Added to the hand-written runtime models and the generated ones. An engine that does not emit the field parses as before, with an empty list. (#1996)
- **`RunResult.contained` now also fills after an upstream compile failure.** The field and `ContainedModel` are unchanged. The engine now withholds the declared downstream models of a selected model that fails to compile, and lists them there whether or not `[resilience] contain_failures` is on. Only the docstrings change. (#2101)
- **`RockyClient.plan()` says a compile refusal raises `RockyCommandError`.** The engine now refuses to persist a plan when compilation reports an error for a planned model, and exits with code 1 (#2173). `plan()` raises, as it does for any failing command. The docstring now says so, and says a `plan_id` exists only when Rocky persisted a plan. No code change.
- **Regenerated models for engine 1.75.0.** For a consumer of the generated models:
  - `SettingsOutput` and `TokenSettings` are new, for `GET /api/v1/settings`. They are exported from `rocky_sdk.types_generated`. There is no client method, because the route has no CLI command (#1907).
  - `TableCompareResult.production_count`, `shadow_count` and `row_count_diff_pct` are now nullable. A count Rocky could not read is `None`, not zero. `TableCompareResult` also gains a **required** `reasons: list[str]`, so code that builds one by hand must supply it (#2137).
  - `PreviewDiffSummary` gains a **required** `models_unknown`. `PreviewSampledRowDiff.rows_added` and `rows_removed` are nullable: `None` means the row count was not measured, which is not the same as zero (#2032).
  - `RunHistoryRecord` gains an optional `rocky_branch`, the `--branch` name a run wrote to (#2032).
  - `PromotePlan` gains an optional `pipeline`, the pipeline the promote was built against (#2019).
  - The generated `FreshnessConfig` loses `overrides`, because the engine removed the key (#1620).
  - Doc comments and example defaults change. The example defaults for `anomaly_threshold_pct` and `fail_on_error` on the pipeline config models now read `50.0` and `True` (#1924). `ErrorEnvelope` lists the `state_needs_migration` code (#1981). The `ephemeral` variant of `StrategyConfig` says Rocky refuses the strategy with E038 (#1996). The example `PreviewCreateOutput` schema prefix uses underscores (#2137).

## [0.15.0] — 2026-09-12

Pairs with engine 1.74.0.

### Added

- **Three typed client methods: `product_list()`, `product_journal()` and `schedule_spool()`.** `product_list()` runs `rocky product list` and returns a `ProductListOutput`, one status row per product (#1677). `product_journal(product)` runs `rocky product journal <name>` and returns a `ProductJournalOutput`, the product's fulfillment journal in append order (#1686). `schedule_spool()` runs `rocky state schedule spool` and returns a `ScheduleSpoolOutput`: the webhook demands that no tick has consumed yet (#1899). All three only read.

  **They need engine 1.74.0.** None of the three verbs is in engine 1.73.0. The SDK's minimum-binary check is still `MIN_ROCKY_VERSION = "1.34.0"`, so it does not catch this. Against an older binary the call fails at the CLI, not at the version check.

- **`parse_rocky_output()` routes three new commands:** `product_list`, `product_journal` and `state-schedule-spool`. The `RockyOutput` union includes the three models, and the schema-parity test maps each to its schema file.

- **`RunResult` gains `check_gate_failed` and `verify_after_failed`.** Both are on the hand-written model that `run()` returns and on the generated `RunOutput`. On `RunResult` both default to `False`; on the generated `RunOutput` both default to `None`. The engine leaves each out of the JSON when it is `false`.
  - `check_gate_failed` is `True` when an error-severity check failed and the pipeline's `fail_on_error` gate is on. It is a gate, not a tally. Count `check_results` for the number of failed checks. A resumed run can inherit it from the run it resumed, with clean `check_results` of its own. (#1671, #1734)
  - `verify_after_failed` is `True` when the run auto-applied additive schema drift and the post-apply `verify_after` gate did not confirm it. It is a separate verdict: `check_gate_failed` can be `False` while this one is `True`. (#1749)

- **`not_evaluated` is on every generated check-result variant.** In 0.14.0 only the cross-source overlap variant had it. Every generated check-result variant in `run_schema.py` now carries it (seven at this version), and its docstring says it applies to every check kind: a failed query, an unreadable result cell, a refused SQL fragment or a misconfigured key. While it is set, the numeric fields are placeholders, not readings. `passed` is `False` in those cases, except for a check the configuration does not apply to, which passes. The hand-written `CheckResult` already had the field; only its comment changed. (#1652, #1706)

- **`test()` now returns the compiler diagnostics from the compile that `rocky test` runs.** `TestResult` is an alias of the generated `TestOutput`, which gains `diagnostics`: the non-error diagnostics, such as `W001`, `P002` and `I003`. Errors already fail the command. It defaults to `None` when the engine does not send it. (#1661)

- **`ai_contract()` reports what the drafting loop did not check.** `AiContractOutput` gains `unverified_types`, the declared column types the compiler could not compare (`I003`), and `unmatched_columns`, the optional declared columns the model does not produce (`W010`). An empty `errors` list is not evidence that the declared types are right. (#1660)

- **New generated models, importable from `rocky_sdk.types_generated` only.**
  - Shapes of the `rocky serve` HTTP API: `HealthOutput`, `ModelListOutput`, `ModelDetailOutput`, `DagLayersOutput` and `DagStatusOutput` (#1665), and `ProjectOutput` (#1690, #1849), with their nested models.
  - CLI outputs that have no client method: `DocsOutput` and `SnapshotOutput` (#1759); `ListPipelinesOutput`, `ListAdaptersOutput`, `ListModelsOutput` and `ListSourcesOutput` (#1810); `PolicyRulesOutput` for `rocky policy show` (#1874, #1913).
  - Nested models: `SpoolCounts`, `SpoolPendingEntry` and `SpoolSkippedEntry` inside `ScheduleSpoolOutput`, and `AuditProductScope` (see below).

  The `rocky_sdk.types_generated` barrel gains 42 names. Only five are re-exported from `rocky_sdk.types` and the top-level `rocky_sdk`: `ProductListOutput`, `ProductListEntry`, `ProductJournalOutput`, `ProductJournalEntry` and `ScheduleSpoolOutput`. `parse_rocky_output()` does not route any of the models listed above. For `DocsOutput`, `SnapshotOutput`, the four `List*Output` models and `PolicyRulesOutput`, it raises `ValueError: Unknown Rocky command type`.

### Changed

- **`ReviewQueueEntry` gains a required `models` list and an optional `preview_model`.** `models` names the compiled models the entry stands for. An empty list means "unknown", not "no models". `preview_model` is the one model a row sample can be offered for, or `None`. The `model` docstring now says that on a plan-level escalation (`backfill` / `gc` / `restore`) it is a display label such as `"backfill: 3 model(s)"`, not a model name. (#1828)

  **Output from an older engine fails validation against this model.** Engines before 1.74.0 do not emit `models`. No client method and no `parse_rocky_output()` route returns `ReviewQueueOutput`, so this reaches only code that imports it from `rocky_sdk.types_generated` and validates `rocky review --queue` output itself.

- **Generated enum class names shifted in four modules. Unlike 0.13.0, none shifts silently.** #1874 added `policy_show_schema`, and datamodel-codegen renumbered the positional `Policy*` enum names in four other modules:

  | Module | Was | Is now |
  |---|---|---|
  | `review_queue_schema` | `PolicyCapability64` … `74`, `PolicyPrincipal16` | `PolicyCapability77` … `87`, `PolicyPrincipal18` |
  | `policy_test_schema` | `PolicyCapability51` … `61`, `PolicyEffect19` / `20`, `PolicyPrincipal13` | `PolicyCapability64` … `74`, `PolicyEffect22` / `23`, `PolicyPrincipal15` |
  | `product_verify_schema` | `PolicyEffect21` / `22` / `23` | `PolicyEffect24` / `25` / `26` |
  | `rocky_project_schema` | `PolicyCapability77` … `87`, `PolicyEffect24` / `25` / `26`, `PolicyPrincipal19` | `PolicyCapability90` … `100`, `PolicyEffect27` / `28` / `29`, `PolicyPrincipal21` |

  Each old name is gone from its own module. A direct import such as `from rocky_sdk.types_generated.review_queue_schema import PolicyCapability64` now raises `ImportError`. Some old names now exist in a *different* module. For example, `PolicyCapability64` … `74` are now in `policy_test_schema`. None of these names is exported from `rocky_sdk.types` or from the `rocky_sdk.types_generated` barrel. No `BaseModel` class in the four modules was renamed.

- **Smaller additions to existing models.**
  - `AuditOutput.product` (optional, an `AuditProductScope`): the product filter of `rocky audit --product <name>`, with the output model the ledger rows were filtered to. (#1685)
  - `BriefOutput.config_error` (optional): set when `rocky.toml` is present and could not be loaded. The digest still renders. `rocky brief` exits non-zero when it is set. (#1755)
  - `SkippedDemandOutput.reason` can now be `spool_unreadable`: something is at `.rocky/pending-demands` that could not be read, so no pending webhook demand was consumed that tick. A missing spool directory does not produce it. (#1752)

- **Docstring-only updates.** `FulfillOutput.state` lists `observed_failing` (#1539). `ContractResult.warnings` can carry a required column whose type Rocky could not compare (#1643). In the project model: `ChecksConfig.anomaly_threshold_pct` now says `0` disables detection and a non-finite value is refused when the config loads (#1793, #1832). `FulfillConfig.briefs_dir` lists `data-repair.md` (#1539). `RequiredColumn.type` says an unrecognised declared type goes to `ContractResult.warnings` and is not compared, and an unrecognised *landed* type refuses the load (#1805).

## [0.14.0] — 2026-09-03

Pairs with engine 1.73.0.

### Added

- **`not_evaluated` on a cross-source overlap check result.** The generated `run_schema.py` and the hand-written runtime model in `types.py` both carry the new field. It is set, with the reason, whenever the engine could not run the check — a refused key expression, a misconfigured key, or a warehouse query failure (syntax, permission, transport). Such a check fails and stays in the tally. `overlap_count` is a measurement only while `not_evaluated` is `None`; before this field a check that never ran reported `overlap_count: 0`, which reads as "no overlap found". Older SDKs drop the field silently.

### Removed

- **`SchemaEvolutionConfig` and `RockyProject.schema_evolution`.** The engine removed the `[schema_evolution]` block, which nothing ever read. Its core config loader now refuses a config that declares it (`rocky run`, `plan`, `compile`, `validate`, `emit-sql`); eleven user-facing entrypoints — `rocky lineage`, eight MCP tools, the LSP's compile paths and `rocky serve`'s `POST /api/v1/compile` recompile path — still suppress that error and carry on (#1625). The `GET /api/v1/compile` this client calls reports it. The generated project model follows the loader.

### Changed

- The generated project model's docstrings for `unique_expr`, `expression` and the check `filter` fields now say what the engine does with them: spliced in as written, with a refusal for a statement terminator and for constructs the target dialects lex differently, and otherwise unbounded. They previously said the caller is responsible for sandboxing.

## [0.13.0] — 2026-08-26

### Added

- **Four typed client methods for `rocky product`.** `product_verify()`, `product_compile()`, `product_approve()` and `product_status()` each shell `rocky product <verb> <name>` and return a typed report. They need a `rocky` binary that carries the `rocky product` verbs; an older binary refuses with `unrecognized subcommand 'product'`. (#1483)

  `product_verify()` is the one with a trap. `rocky product verify` exits **1** on `needs_input` and **2** on `fail`, but prints the full JSON report either way. The method therefore passes `allow_partial=True` and returns that report instead of raising — the same pattern `doctor()` uses. **Triage the `status` field, not the exit code.** `status` is `pass` / `needs_input` / `fail`; on `needs_input` the `paste_block` field carries the corrected `[policy]` block to paste into `rocky.toml`.

- **Seven new result models, all additive.** `ProductVerifyOutput`, `ProductCompileOutput`, `ProductApproveOutput` and `ProductStatusOutput` for the four verbs; `ProductApprovalOutput` and `ProductArtifactOutput`, nested inside the compile and status reports; and `FulfillOutput` for `rocky fulfill`. All seven import from `rocky_sdk`, from `rocky_sdk.types` and from `rocky_sdk.types_generated`. **No existing result model gained or lost a field** in this release. (#1483, #1492)

- **`parse_rocky_output()` routes five new commands.** `product_verify`, `product_compile`, `product_approve`, `product_status` and `fulfill`. In 0.12.0 each of those payloads raised `ValueError: Unknown Rocky command type: 'product_verify'`. (#1483, #1492)

  **`fulfill` routes, but no client method produces it.** `RockyClient` has no `fulfill()` — the four `product_*` methods above are the whole client surface added here. To get a `FulfillOutput`, run `rocky fulfill <product> --output json` yourself and hand the string to `parse_rocky_output()`.

- **`rocky_sdk.types_generated.rocky_product_schema`** — models for the product spec file `products/<name>.toml`: `SpecFile`, `ProductSpec`, `OutputSpec`, `SourceSpec`, `TrustSpec`, `ColumnSpec` and `FreshnessSpec`. Like every other config-shaped model in this SDK, they live only in their own submodule. `from rocky_sdk.types_generated import ProductSpec` fails with `ImportError`; import from the full submodule path instead. (#1483)

### Changed

- **A `rocky.toml` carrying a `[fulfill]` block now validates. In 0.12.0 it did not.** `RockyConfig` sets `extra="forbid"`, and it had no `fulfill` field — so `RockyConfig.model_validate()` on a config with `[fulfill]` failed with a Pydantic `ValidationError`: `Extra inputs are not permitted`. The field now exists and parses into a `FulfillConfig`, with `briefs_dir` (a relative path of brief overrides) and `driver` (either the `subprocess` variant or the `replay` variant).

  A config with no `[fulfill]` block parses exactly as before — `fulfill` defaults to an empty block with both fields `None`. This reaches only code that validates `rocky.toml` through `RockyConfig`; the engine reads its own config and never goes through this model. (#1492)

- **Generated enum class names shifted inside `rocky_sdk.types_generated.rocky_project_schema`, and 18 of them shift silently.** Two new `[fulfill]` driver variants sort earlier in the schema, so datamodel-codegen renumbered everything after them by two.

  **The silent ones — 18 names that still import and now mean something else:**

  | Name | Was | Is now |
  |---|---|---|
  | `Type` | `replication` pipeline tag | `subprocess` driver tag |
  | `Type23` … `Type39` | 17 tags, one meaning each | each carries what `Type25` … `Type41` carries |

  Every one of `Type`, `Type23` … `Type39` still resolves. None kept its members — the comparison is 18 changed, 0 unchanged. So `Type27.not_null`, valid in 0.12.0, now raises `AttributeError` at **use**, because `Type27` is the `snapshot` tag. Nothing fails at import, and nothing warns.

  **The loud ones — 3 names that no longer exist here:** `PolicyEffect21` / `22` / `23`. Importing one from `rocky_project_schema` now raises `ImportError`. Their members moved to `PolicyEffect24` / `25` / `26`. The old three names still exist, but in the **new** `product_verify_schema` module, describing the same three effects for a different output — so an import that silently resolves from there is describing something else.

  These are datamodel-codegen's positional names. They renumber whenever a schema gains a definition that sorts earlier — here the two new `[fulfill]` driver variants. **None of them is exported from `rocky_sdk.types` or from the `rocky_sdk.types_generated` barrel**, so only a direct `from rocky_sdk.types_generated.rocky_project_schema import ...` can reach one. The models meant to be used — `RockyConfig`, `PolicyConfig`, the pipeline classes and the quality-assertion classes — keep their names, their fields, and the exact strings they accept. (#1492)

## [0.12.0] — 2026-08-18

### Added

- **`review_status()`** — a typed read of a plan's review marker, backed by the new `review_status` schema. Markers are parse-and-match validated, so a truncated or mispasted one reports unapproved rather than approving. (#1472)

### Fixed

- **`dag()` no longer forces a whole-project models override, which made multi-transformation projects undiscoverable.** It always sent `--models <models_dir>`. The engine reads that as an explicit *whole-project* override and assigns that one directory's models to **every** transformation pipeline, so a project with two of them was refused outright — `model 'x' is claimed by transformation pipelines a and b` — before any caller could see a DAG. `models_dir` now defaults to `None` and the flag is omitted, so each pipeline resolves its own configured root (the branch `rocky run --dag` already used). Pass `models_dir=` to ask for the override deliberately. (#1348)

- **`run_model()` accepts `pipeline=`, so execution resolves the same root discovery did.** With `pipeline` set, `--pipeline` is sent and `--models` is not: the engine resolves that pipeline's own root. This has to move together with the change above — a node discovered in one root but built from another is silently different SQL for the same asset. Note `--models` never helped here: the engine refuses a bare `--model` on a multi-transformation project whether or not it is passed. Leaving `pipeline` at `None` keeps the previous argv byte-for-byte. (#1348, #1292)

  If you construct `RockyClient(models_dir=…)` with a value that disagrees with the root your `rocky.toml` pipelines declare, `dag()` now follows the config rather than the client field. That is the intended direction, but it is a behaviour change worth knowing about.

### Fixed

- **AI parse errors now name a command the CLI accepts.** `RockyParseError` from `ai_sync()`, `ai_explain()`, and `ai_test()` reported the command as `ai sync` / `ai explain` / `ai test`. Those forms are rejected by the CLI — `rocky ai` takes a positional intent — so anyone diagnosing malformed output was handed a command that fails. They now read `ai-sync`, `ai-explain`, and `ai-test`. (#1443)

### Removed

- **BREAKING: `DriftOutput` is no longer exported.** It modelled the output of a `rocky drift` command that does not exist, so nothing could ever produce a payload for it to parse. `DriftSummary` and `DriftActionOutput` remain available and are unchanged — drift is reported on `RunResult.drift`. (#1431)

  `DriftOutput` was importable from `rocky_sdk.types` and `rocky_sdk.types_generated` in the released `sdk-v0.11.0`, so removing it breaks any code that imports the name — even though no code could obtain an instance of it. **This must ship as a minor bump (`0.12.0`), not a patch**: pre-1.0, minor is the only signal available for a breaking change, and a changelog note alone does not stop an existing resolver from picking the new version up.

  **The surviving types also move module.** `DriftSummary` and `DriftActionOutput` keep their field shapes and their top-level exports from `rocky_sdk.types` / `rocky_sdk.types_generated`, but in `0.11.0` the barrel resolved them from `rocky_sdk.types_generated.drift_schema`, and that module is deleted here — they now resolve from `run_schema`. Two consequences beyond the `DriftOutput` name:

  - `from rocky_sdk.types_generated.drift_schema import DriftSummary` (a direct submodule import) raises `ModuleNotFoundError`.
  - Pickles of `0.11.0` instances record `drift_schema` as the defining module, so they fail to load — including instances obtained through the top-level export.

  No compatibility shim is offered, because it could not survive: `just codegen-sdk` runs `rm -rf src/rocky_sdk/types_generated` and restores only `__init__.py` from git, so a hand-written `drift_schema.py` would be deleted by the next codegen run. Import the two types from `rocky_sdk.types` instead, which is stable across this change.

  `dagster-rocky` is unaffected — it references `DriftOutput` nowhere, and `import dagster_rocky.types` succeeds against this change.

## [0.11.0] — 2026-08-11

### Added

- **New generated result models.** `state_schedule_hold_schema` covers the runtime schedule pause/resume surface, and `brief_schema` gains the scheduler section. Both are additive — no existing model changed shape — but they are new public types, which is why this is a minor rather than a patch. (#1334, #1339)

- **Worked examples on `RockyClient`'s four core methods, executed in CI.** `run()`, `plan()`, `apply()` and `dag()` carry runnable docstring examples, and a new test module executes them so the documentation cannot drift from the client's actual signatures. (#1387)

### Changed

- Regenerated types pick up engine-side additions to the run, dag, ci-diff, promote-plan, preview-diff, project and tick schemas. (#1352, #1356, #1360, #1384, #1385)

- **The build backend is now bounded: `hatchling>=1.30.1,<1.32`.** It was previously unbounded, so each release built against whatever had just been published. hatchling 1.32.0 landed on 2026-08-11 and emits `Metadata-Version: 2.5`, which the twine bundled in our pinned publish action rejects — the wheel built cleanly and failed at upload. The bound is a range rather than a single pin because the transition is not monotonic: 1.30.0 emitted 2.5, 1.30.1 reverted to 2.4, and 1.32.0 re-landed it. Runtime dependencies are unaffected; this constrains only how the wheel is built. (#1420)

- Development dependencies refreshed (ruff 0.15.18 → 0.16.2, `typing-extensions`, `packaging`, `platformdirs`, `typeguard`). (#1420)

## [0.10.0] — 2026-07-24

### Added

- Generated Pydantic model `ScheduleStatusOutput` for the engine-v1.67.0 `GET /api/v1/schedule` endpoint — a read-only snapshot of every scheduled pipeline's configuration, last/next fire, active backoff, in-flight claims, and tick-lock state. Additive — existing models and every `RockyClient` method are unchanged.

### Changed

- Regenerated bindings for the engine-v1.67.0 `rocky gc` / `rocky restore` output surface, tracking the corrected `physical_reclaimed` / `derivable` field semantics (documentation-level; the wire shape is unchanged).

## [0.9.1] — 2026-07-19

### Changed

- Regenerated config bindings for engine-v1.66.0: the `rocky.toml` `[state]` block gains a `concurrency_control` field (`"off"` | `"cas"`) for compare-and-swap remote-state writes. Additive; every `RockyClient` method is unchanged.

## [0.9.0] — 2026-07-18

### Added

- Generated Pydantic models for the engine-v1.65.0 output surface: the `rocky tick` scheduler (`TickOutput`) and the object-store freeze markers surfaced by `rocky policy freeze` and `rocky brief`. `rocky history --output json` now carries the scheduler `submission_id` and `pipeline` join keys. Additive — existing models and every `RockyClient` method are unchanged.

## [0.8.3] — 2026-07-17

### Fixed

- **Model-aware commands now forward the configured `models_dir`.** An audit of
  every `RockyClient` method's argv against the engine CLI found several methods
  that accept `--models` but never received it, so a custom `models_dir` was
  silently ignored (the engine fell back to its default `models/`):
  - **`optimize()`** — a custom layout silently reported `downstream_references: 0`
    for every model (the engine's model-DAG scan degrades to empty on a missing
    dir), misclassifying the recommended materialization strategy: a model with
    2+ consumers never routed to the "materialize once (table)" branch.
  - **`branch_promote()` / `plan_promote()`** — the semantic breaking-change gate
    silently **skipped** when the default `models/` was absent, promoting
    potentially-breaking changes unchecked. It now runs against the real layout.
  - **`ai()`** — the engine grounds the prompt on, and writes the generated model
    into, `models_dir`; without `--models` a custom-layout client generated
    against and wrote the new model into the wrong directory.
  - **`retention_status()`** — a custom layout previously failed with `NoModels`;
    it now scans the configured directory (compliance parity).
- **`retention_status()` rejects the unsupported `env` option.** `rocky
  retention-status` has no `--env` flag (unlike `compliance`), so passing `env`
  hard-errored at the CLI. It now raises a clear `ValueError` before spawning a
  subprocess. (Latent since #874.)

### Changed

- **`compliance()` / `retention_status()` no longer emit a redundant `--output
  json`.** The shared argv builder already supplies the global `--output json`;
  the duplicated per-method copy is removed. No behavior change.

## [0.8.2] — 2026-07-16

### Fixed

- **`RockyClient.compliance()` now honors the configured `models_dir`.** The SDK forwards
  `--models <models_dir>` instead of allowing the engine to silently scan its default `models/`
  directory, preventing false empty compliance reports in custom-layout projects. (#1128)

## [0.8.1] — 2026-07-16

### Fixed

- **`RockyClient.metrics()` no longer silently ignores options in server mode.** Passing
  CLI-only `trend`, `column`, or `alerts` options when `server_url` is set now raises a
  clear `ValueError` before making an HTTP request. (#1122)
- **`RockyClient.compile()` no longer silently ignores `model_filter` in server mode.** Passing
  `model_filter` when `server_url` is set now raises a clear `ValueError` before making an HTTP
  request, instead of returning unfiltered whole-project diagnostics. (#1124)

## [0.8.0] — 2026-07-14

### Fixed

- **`rocky apply <restore-plan>` output now parses instead of failing as `GcApplyOutput`.** Restore-apply and gc-apply both print `command: "apply"` with a required `refused` field, so both SDK dispatch paths (which keyed on `refused`, or mapped `"apply"` unconditionally to `GcApplyOutput`) misclassified every restore result and rejected it with missing-field validation errors. `RockyClient.apply()` and `parse_rocky_output()` now discriminate on the disjoint, always-present markers `restored` (routing to `RestoreApplyOutput`) and `evicted` (routing to `GcApplyOutput`), and the generated `RestoreApplyOutput` (shipped in 0.7.0) is wired into the `ApplyResult` / `RockyOutput` unions. GC apply parsing is unchanged. (#1111, fixes #1110)

## [0.7.0] — 2026-07-12

### Added

- **Generated types for the engine-v1.64.0 output surface** — `rocky replay --execute` (`replay_execute`) and `rocky restore` plan + apply (`restore_plan`, `restore_apply`), plus the new `restore` value on the policy-capability enum propagated across the embedding schemas. Additive — existing parses are unaffected.

### Changed

- Internal client efficiency and health-probe pass (no public API change). (#1101)

## [0.6.0] — 2026-07-10

### Added

- **Generated types for `rocky gc` plan + apply** (`gc_plan`, `gc_apply` and their nested candidate / tombstone shapes). Additive — existing parses are unaffected.


## [0.5.0] — 2026-07-10

### Added

- **Generated types for the new policy and self-healing surfaces.** `rocky policy test` (`PolicyTestOutput` / `PolicyTestResult`), `rocky policy freeze` (`PolicyFreezeOutput` / `PolicyFreezeEntry`), the `autonomy_budget` rule field on the policy config, and the auto-apply custody carried on the policy-decision / audit output for policy-gated additive-drift auto-apply. Additive — existing parses are unaffected.


## [0.4.0] — 2026-07-09

### Added

- **Generated types for the new CLI surfaces.** `rocky gc --derivable` (`GcReportOutput` + `GcCandidateOutput` / `GcCheckOutput` / `GcRebuildCostOutput`), `rocky backfill` (`BackfillOutput` + `BackfillCostEstimate` / `BackfillModelCost` / `BackfillPartitionScope`), and the new `reachable_downstreams` field on the policy-check model attributes. Additive — existing parses are unaffected.

## [0.3.1] — 2026-07-09

### Fixed

- **`RunResult.contained` now surfaces through `parse_rocky_output`.** The `contained[]` model-failure containment field shipped on the generated `RunOutput` in 0.3.0, but `parse_rocky_output` dispatches `run` to the hand-written `RunResult`, which did not declare the field — so Pydantic's default `extra="ignore"` silently dropped it. The hand-written `RunResult` now carries `contained: list[ContainedModel]` (empty when the engine omits it), so a consumer surfacing the withheld-model blast radius (e.g. `dagster-rocky`) reads the values instead of always seeing nothing.

## [0.3.0] — 2026-07-08

### Added

- **Generated types for the engine-v1.58.0 output surface.** New Pydantic models track the CLI's new JSON outputs: the audit trust scorecard (`audit_scorecard`) and the custody drill-down + review queue (`audit_for`, `review_queue`). The `run` output gains two additive fields — a `contained[]` list of withheld models (model-failure containment) and an `attempts[]` retry trail per execution (classified retry). All additive — existing calls are unchanged and the new models are available to import. (#1055, #1056, #1057, #1058)

## [0.2.0] — 2026-07-08

### Added

- **Generated types for the engine-v1.57.0 output surface.** New Pydantic models track the CLI's new JSON outputs: replay (`replay_check`, `replay_execute`), recipe history (`recipe_history`), the agent-policy plane (`policy_check`, `audit`), the governor's `brief`, and the `rocky serve` API surface (`job_status`, `meta`, `error_envelope`). The recipe-identity triple (`recipe_hash`/`input_hash`/`input_proof_class`/`env_hash`/`hash_scheme`) now populates on the `history()` / `catalog()` result models. All additive — existing calls are unchanged; the new models are available to import. (#1033–#1052)

## [0.1.7] — 2026-07-02

### Added

- **Per-call `timeout_seconds` override on `RockyClient.run()` / `run_cli()`.** The watchdog budget could previously only be set once at client construction, so a single wall-clock had to cover the whole `rocky run` (discover → copy every table → state upload). A tenant-collapsed run that copies a heavy tenant's tables in one invocation could not have both fast hang detection and a generous copy budget. `run()` / `run_cli()` now accept an optional `timeout_seconds` that overrides the construction-time budget for that one invocation — it is what the watchdog waits on and what `RockyTimeoutError` reports. Unset preserves the existing behavior exactly (forwarded only when supplied). Non-positive values raise `ValueError` before any subprocess spawns. (#1012)

## [0.1.6] — 2026-06-27

### Changed

- **Regenerated `types_generated/` for engine 1.55.0.** `RunOutput.errors[].failure_kind` gains the `compile-error` variant — `rocky run` now reports a model that fails to compile as a first-class run failure (non-zero exit, `status` `failure`/`partial_failure`), surfacing the diagnostic in `errors[]` so a `RockyClient` consumer can parse and classify it. Additive; older binaries that don't emit it are unaffected. (engine #975)

## [0.1.5] — 2026-06-23

### Added

- **`CheckResult.severity`** — the per-check failure severity (`"error"` | `"warning"`) the engine already emits on `rocky run` check results. The hand-written wide model omitted the field, so Pydantic's default `extra="ignore"` silently dropped the wire value and any consumer mapping it (e.g. `dagster-rocky`'s asset-check severity) only ever saw the default. Additive; defaults to `"error"` for older binaries that don't emit it, so existing parses are unaffected. (#959)

## [0.1.4] — 2026-06-23

### Added

- `ChecksConfig.configured_checks` — the resolved per-model check names `rocky discover` now projects, typed as `ResolvedCheckName` (`name`, `kind`, `candidate`). Regenerated `types_generated/` for the engine 1.54.0 discover schema. Consumed by `dagster-rocky`'s `surface_configured_checks`. Additive — existing parses are unaffected. (#955)

## [0.1.3] — 2026-06-22

### Changed

- Regenerated `types_generated/` for the engine 1.53.0 output schemas: `import-dbt` gains the `microbatch_mapped` / `dropped_construct` structured-warning variants and a `constructs_dropped` count, `cost` gains the grouped-rollup `groups` array, and the cross-team-contract path exposes the new E031/E032/E034 diagnostics. Additive — existing parses are unaffected.
- Refreshed locked dev-dependencies (`datamodel-code-generator` 0.64.1, `pytest` 9.1.1, `ruff` 0.15.18). Regenerated `types_generated/` with the new generator — byte-identical output, no drift. (#939)

## [0.1.2] — 2026-06-19

### Added

- **`ModelDetail.tags`** — model-level governance tags (`{key: value}` strings) resolved from a model's `[tags]` block and its config group, parsed from `rocky compile`'s `models_detail[].tags`. `None` when none are declared. (#921)

### Fixed

- **`rocky test` / `rocky ci` output now parses its `failures` correctly.** `TestResult` and `CiResult` are now aliases of the generated `TestOutput` / `CiOutput`. The previous hand-written shapes declared `failures` as positional `[name, error]` lists and raised on any non-empty failure list — the engine emits `{name, error}` objects. Per-model outcomes (`model_results`) and the `declarative` / `unit_tests` summaries are now exposed too. (#924)

## [0.1.1] — 2026-06-14

### Added

- **Runnable quickstart example** (`examples/quickstart.py`) plus a real-binary CI smoke test that exercises it against an actual `rocky` build. (#876)

### Changed

- Refreshed locked dev-dependencies (datamodel-code-generator 0.63.0, ruff 0.15.17). (#885)

## [0.1.0] — 2026-06-12

### Added

- Initial release of `rocky-sdk` — a standalone, typed Python client (`RockyClient`) over the `rocky` CLI, owning the generated Pydantic result models and the `RockyError` hierarchy. `dagster-rocky` now delegates to it. (#874)

See [GitHub Releases](https://github.com/rocky-data/rocky/releases) for detailed release notes.
