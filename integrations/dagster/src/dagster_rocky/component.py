"""RockyComponent — state-backed Dagster component for Rocky.

The component has two phases:

1. ``write_state_to_path()`` calls ``rocky discover`` (and ``rocky compile``
   when models are present) and persists the result as JSON.
2. ``build_defs_from_state()`` reads that cached JSON on every code-server
   load and turns it into a set of subset-aware ``multi_asset`` definitions.

When materialized, each multi-asset shells out to ``rocky run`` for the
selected subset of sources and yields:

* one :class:`dagster.MaterializeResult` per copied table, with strategy,
  rows-copied, watermark and duration metadata,
* one :class:`dagster.AssetCheckResult` per declared check
  (``row_count`` / ``column_match`` / ``freshness``), and
* placeholder ``AssetCheckResult`` events for declared checks that Rocky
  did not produce, so the Dagster UI never shows "did not yield expected
  outputs" warnings.
"""

from __future__ import annotations

import importlib
import json
import logging
import os
import re
from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Annotated, Any, Literal

import dagster as dg
from dagster._core.definitions.metadata.metadata_set import NamespacedMetadataSet

# Status enum for the event-log query in ``_latest_completed_check_verdict``.
# Not re-exported from the public ``dagster`` namespace in 1.13.x, but the
# same storage surface ``DagsterInstance.get_latest_asset_check_evaluation_record``
# is built on.
from dagster._core.storage.asset_check_execution_record import (
    AssetCheckExecutionRecordStatus,
)
from dagster._utils.env import using_dagster_dev

# Prefer the public `dagster.components` re-exports over the deep private
# module paths — same objects (identity-verified), far less churn risk across
# Dagster upgrades. The remaining `dagster._core.*` / `dagster_shared.*` /
# `dagster.components.utils.*` imports below have no public re-export yet.
from dagster.components import (
    DefsStateConfig,
    DefsStateConfigArgs,
    ResolvedDefsStateConfig,
    StateBackedComponent,
)
from dagster.components.utils.project_paths import get_local_state_path
from dagster.components.utils.translation import TranslationFn, TranslationFnResolver
from dagster_shared.serdes.objects.models.defs_state_info import DefsStateManagementType
from pydantic import ValidationError

from .checks import check_metadata, dagster_check_severity
from .column_lineage import build_column_lineage
from .contracts import (
    GROUP_CHECK_METADATA_KEY,
    ContractRules,
    configured_check_specs_for_model,
    contract_check_results_from_diagnostics,
    contract_check_specs_for_model,
    discover_contract_rules,
    sanitize_check_name,
)
from .derived_models import (
    ModelGroup,
    build_model_specs,
    split_model_specs_by_partition_shape,
)
from .freshness import (
    FRESHNESS_CHECK_NAME,
    freshness_is_configured,
    freshness_policy_from_checks,
    per_model_freshness_policies,
)
from .observability import (
    ANOMALY_CHECK_NAME,
    COMPLIANCE_CHECK_NAME,
    DRIFT_CHECK_NAME,
    anomaly_check_results,
    anomaly_evaluation_results,
    compliance_check_results,
    drift_observations,
    optimize_metadata_for_keys,
    retention_observations,
)
from .resource import DEFAULT_TIMEOUT_SECONDS, Resolver, RockyResource
from .sensor import rocky_source_sensor
from .translator import RockyDagsterTranslator, strip_tenant_component
from .types import (
    CompileResult,
    ContainedModel,
    DagResult,
    Diagnostic,
    DiscoverResult,
    ModelLineageResult,
    OptimizeResult,
    RunResult,
    Severity,
    SourceInfo,
    TableInfo,
)

_log = logging.getLogger(__name__)

#: Maximum bytes of the Pydantic ``ValidationError`` payload surfaced in the
#: schema-mismatch ``dg.Failure``. Engine schema breaks can produce hundreds of
#: nested validation paths; a hard cap keeps the run-viewer message scannable
#: without losing the leading errors that pinpoint the drifted field.
_VALIDATION_ERROR_PREVIEW_BYTES: int = 1500

#: Worker cap for the parallel ``rocky lineage`` fan-out in
#: :meth:`RockyComponent._collect_lineage`. Each worker spawns a full
#: ``rocky lineage`` subprocess that compiles every model in
#: ``models_dir``, so memory grows linearly with worker count. Eight
#: keeps cold-start fast (~Nx speedup vs. serial) without OOM-ing the
#: code-server pod on large model trees.
_COLUMN_LINEAGE_MAX_WORKERS: int = 8

#: Fallback cooldown for the ``retry_after_seconds`` metadata hint when
#: a run terminates with a ``quota-exceeded`` ``failure_kind`` but the
#: engine-side ``TableError.cooldown_seconds`` is absent — i.e. when
#: the warehouse breaker that tripped wasn't configured with a
#: ``circuit_breaker_recovery_timeout_secs``, or the engine binary is
#: older than the warehouse-cooldown-parity cut. Matches
#: ``rocky_fivetran::circuit_breaker::CircuitConfig::default().cooldown``
#: (300s) on the engine side. When ``TableError.cooldown_seconds`` is
#: populated, that value wins over this constant.
_FIVETRAN_QUOTA_COOLDOWN_DEFAULT_SECONDS: int = 300

#: Wire-form failure_kind for the Fivetran-storm signal — emitted by
#: ``rocky_fivetran::client::is_remote_failure`` when sustained 429s
#: trip the shared circuit breaker or exhaust the per-run retry budget.
#: Matches the codegen'd ``FailureKind5.quota_exceeded`` value.
_QUOTA_EXCEEDED_FAILURE_KIND: str = "quota-exceeded"

#: Graph-export ``schema_version`` this build of ``dagster-rocky`` was
#: generated against (matches the ``DagOutput.schema_version`` default in
#: ``types_generated/dag_schema.py``). ``rocky dag --output json`` carries
#: its own ``schema_version`` identifying the *shape* of the graph export.
#: When the engine bumps it on a backward-incompatible change,
#: :func:`_warn_if_dag_schema_newer` logs a tolerant warning so an older
#: integration loading a newer graph degrades gracefully instead of
#: hard-failing — additive field additions never bump it, so a matching or
#: older version is always safe to consume.
_SUPPORTED_DAG_SCHEMA_VERSION: str = "1"


def _engine_schema_mismatch_failure(command: str, exc: ValidationError) -> dg.Failure:
    """Build a ``dg.Failure`` for a Pydantic schema-mismatch on ``rocky <command>``.

    A ``ValidationError`` from a CLI output parse almost always means the
    installed ``rocky`` binary emits a JSON shape that ``dagster-rocky``
    does not recognise — typically because the two were built from
    different versions. Surface that as a structured failure so the
    operator sees an actionable message instead of a missing
    checks/freshness slot.
    """
    detail = str(exc)
    if len(detail) > _VALIDATION_ERROR_PREVIEW_BYTES:
        detail = detail[:_VALIDATION_ERROR_PREVIEW_BYTES] + " …(truncated)"
    return dg.Failure(
        description=(
            f"Engine output schema mismatch on `rocky {command}` — `dagster-rocky` "
            f"was built against a different `rocky` binary version. "
            f"Run `rocky --version` to confirm the installed engine, then either "
            f"upgrade the binary or pin `dagster-rocky` to the matching release."
        ),
        metadata={
            "command": dg.MetadataValue.text(command),
            "validation_error": dg.MetadataValue.text(detail),
        },
    )


def _is_schema_mismatch(exc: BaseException) -> bool:
    """Return whether ``exc`` was caused by CLI output of the wrong shape.

    Walks the whole ``__cause__`` chain: the resource raises ``dg.Failure``
    from the SDK's ``RockyOutputParseError``, which is itself raised from the
    Pydantic ``ValidationError``.

    Pydantic also raises ``ValidationError`` for text that is not JSON, or is
    cut off, with the error type ``json_invalid``. That is not a mismatch, and
    the SDK's ``kind`` does not separate the two.
    """
    cause: BaseException | None = exc
    while cause is not None:
        if isinstance(cause, ValidationError):
            return all(error["type"] != "json_invalid" for error in cause.errors())
        cause = cause.__cause__
    return False


if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping, Sequence
    from collections.abc import Set as AbstractSet

#: Metadata key stamped on the zero-row ``MaterializeResult`` that the
#: ``satisfy_empty_outputs`` mode emits for a *selected* output Rocky did
#: not copy in a subset / partition run. ``True`` marks the materialization
#: as a dependency-satisfying placeholder — the table was absent or empty
#: for this partition, not really copied — so downstream consumers (and the
#: Dagster UI) can tell it apart from a genuine copy. See
#: :attr:`RockyComponent.satisfy_empty_outputs`.
EMPTY_FOR_PARTITION_METADATA_KEY: str = "rocky/empty_for_partition"

#: Built-in Rocky check names. Pre-declared as ``AssetCheckSpec`` so the
#: Dagster UI knows about them before any execution happens. The
#: ``row_count_anomaly`` check is emitted with severity WARN whenever Rocky
#: detects a row-count deviation above its anomaly threshold; the other
#: three are pass/fail with severity ERROR.
#:
#: ``freshness`` is conditional: the engine emits a ``freshness`` result only
#: when the pipeline declares ``[checks.freshness]``, so
#: :func:`_build_check_specs` declares that one spec only when
#: :func:`~.freshness.freshness_is_configured` is ``True``. Declaring it
#: unconditionally made :func:`_emit_placeholder_checks` report a check that
#: never ran as ``passed=True`` on every materialized table (#1645).
DEFAULT_CHECK_NAMES: tuple[str, ...] = (
    "row_count",
    "column_match",
    FRESHNESS_CHECK_NAME,
    ANOMALY_CHECK_NAME,
)

#: The checks for which "the engine reported nothing" genuinely means "nothing
#: is wrong". An EVENT check: the engine emits a result only when it has an
#: exception to report, so silence is the clean verdict and a passing
#: placeholder states the truth.
#:
#: Every other check is a MEASUREMENT. Silence there means the measurement was
#: not taken, which is not the same as taking it and finding nothing — so its
#: placeholder reports ``passed=False`` (#1645). This is the same rule the
#: engine settled in #1741 one layer down: a check that did not run is not a
#: check that passed.
#:
#: ``row_count_anomaly`` was here too, and that was wrong (#1790). The
#: reasoning holds only if the PRODUCER is unconditional, and the anomaly
#: detector is not: it runs only when row-count checks are on, the run has a
#: state store, the count was measured and the history could be read. With
#: ``row_count = false`` the detector never ran and this list reported it
#: green. The engine now says per table whether it evaluated one
#: (``RunResult.anomaly_evaluated``), so the name does not need to be here.
#:
#: ``compliance_exception`` stays, and its producer IS checked: a crashed
#: ``rocky compliance`` yields an explicit not-evaluated result rather than
#: nothing (see ``_emit_governance_events``), so silence here means a scan
#: that ran and found no exception.
PASS_BY_ABSENCE_CHECK_NAMES: frozenset[str] = frozenset({COMPLIANCE_CHECK_NAME})


@dataclass(frozen=True)
class RockyTableProps:
    """Properties of a Rocky source table, exposed as Jinja template variables
    in the ``translation`` YAML field.

    Users can reference these in ``defs.yaml`` to customize asset keys, groups,
    and tags without writing Python::

        translation:
          key: "raw/{{ source_type }}/{{ group_name }}/{{ table_name }}"
          group: "{{ group_name }}"
          tags:
            team: "{{ source_type }}"
    """

    source_id: str
    source_type: str
    group_name: str
    table_name: str
    row_count: int | None


def _rocky_table_template_vars(props: RockyTableProps) -> dict[str, object]:
    return {
        "source_id": props.source_id,
        "source_type": props.source_type,
        "group_name": props.group_name,
        "table_name": props.table_name,
        "row_count": props.row_count,
    }


class RockyMetadataSet(NamespacedMetadataSet):
    """Structured metadata for Rocky assets, visible in the Dagster UI."""

    source_id: str | None = None
    source_type: str | None = None
    strategy: str | None = None
    watermark: str | None = None
    rows_copied: int | None = None
    duration_ms: int | None = None
    #: Fully-qualified target table identifier
    #: (``catalog.schema.table``). T1.4.
    target_table_full_name: str | None = None
    #: 16-char hex fingerprint of the SQL the engine sent to the
    #: warehouse. Lets users detect "what changed?" between runs. T1.4.
    sql_hash: str | None = None
    #: Number of columns in the materialized table's typed schema.
    #: T1.4.
    column_count: int | None = None
    #: Compile time in milliseconds. T1.4.
    compile_time_ms: int | None = None

    @classmethod
    def namespace(cls) -> str:
        return "dagster-rocky"


# ---------------------------------------------------------------------------
# Internal data structures
# ---------------------------------------------------------------------------


@dataclass
class _GroupBuild:
    """Per-group context accumulated while walking the discover output.

    A "group" is the unit of execution: one Dagster ``multi_asset`` per
    Rocky group (typically tenant/client). The group bundles every spec,
    every source id and the filter that materializes them.

    Tenant-as-partition collapse (when ``RockyComponent.tenant`` is set):
    a group instead bundles the sources that differ *only* by the tenant
    component, collapsed into one partitioned spec per
    ``(non-tenant components, table)``. The extra fields below carry the
    tenant ``PartitionsDefinition``, the tenant component name, and a
    ``partition_key → original filter value`` map so the execution
    ``--filter`` always targets the right per-tenant catalog even if a
    custom :meth:`RockyDagsterTranslator.get_partition_key` canonicalises
    the key. They are unset (``None`` / empty) on the default path.
    """

    name: str
    specs: list[dg.AssetSpec] = field(default_factory=list)
    source_ids: set[str] = field(default_factory=set)
    filter: str = ""
    key_to_source_id: dict[dg.AssetKey, str] = field(default_factory=dict)
    rocky_key_to_dagster_key: dict[tuple[str, ...], dg.AssetKey] = field(default_factory=dict)
    # Tenant-as-partition collapse fields (default path leaves these unset).
    partitions_def: dg.PartitionsDefinition | None = None
    tenant_component: str | None = None
    partition_key_to_filter_value: dict[str, str] = field(default_factory=dict)
    #: table name → collapsed asset key, the run-time fallback for engine
    #: materialization keys whose tenant is not yet in the load-time map.
    collapsed_key_by_table: dict[str, dg.AssetKey] = field(default_factory=dict)
    #: Per-partition selection map for the opt-in connector scoping:
    #: ``partition key (tenant) → {collapsed asset key → that tenant's
    #: source id}``. Lets a tenant-collapse run narrow to the host-selected
    #: connectors via ``id=`` filters that stay tenant-correct — each id is
    #: the *active partition's* own source — even though the collapsed key is
    #: itself tenant-agnostic. Populated only on the collapse path; the
    #: default path (and the no-tenant path) leave it empty.
    partition_key_to_selection_source_ids: dict[str, dict[dg.AssetKey, str]] = field(
        default_factory=dict
    )
    #: Mirrors ``TenantConfig.scope_runs_to_selection`` onto the group so
    #: :func:`_tenant_partition_filters` can read the opt-in at run time.
    scope_runs_to_selection: bool = False


@dataclass
class _CompileState:
    """Compile diagnostics + error flag pulled from cached state.

    ``compiled`` is ``False`` when the state has no ``compile`` slot — the
    compile failed, or never ran, when the state was written. Then
    ``diagnostics`` is empty for lack of a compile, not for lack of
    findings, and a consumer must not read it as "clean" (#1619).
    """

    has_errors: bool = False
    diagnostics: list[Diagnostic] = field(default_factory=list)
    compiled: bool = False

    @classmethod
    def from_result(cls, result: CompileResult | None) -> _CompileState:
        if result is None:
            return cls()
        return cls(has_errors=result.has_errors, diagnostics=result.diagnostics, compiled=True)


# ---------------------------------------------------------------------------
# Component
# ---------------------------------------------------------------------------


def _reject_post_state_write_hook_in_yaml(value: object) -> None:
    if value is not None:
        raise dg.DagsterInvalidConfigError(
            "post_state_write_hook cannot be set from YAML — set it programmatically "
            "on a RockyComponent subclass instead.",
            errors=[],
            config_value=value,
        )
    return None


def _reject_resolver_callable_in_yaml(field_name: str, value: object) -> None:
    """Mirror :func:`_reject_post_state_write_hook_in_yaml` for the three
    per-call resolver callables forwarded to :class:`RockyResource`.

    The resolvers (``shadow_suffix_fn``, ``governance_override_fn``,
    ``idempotency_key_fn``) are arbitrary :class:`ResolverContext`
    callables — not config-shaped values — so they cannot be expressed
    in ``defs.yaml`` and must be set programmatically on a
    :class:`RockyComponent` subclass.
    """
    if value is not None:
        raise dg.DagsterInvalidConfigError(
            f"{field_name} cannot be set from YAML — set it programmatically "
            "on a RockyComponent subclass instead. See the branch_deploy module "
            "for the canonical shadow_suffix_fn use case.",
            errors=[],
            config_value=value,
        )
    return None


class TenantConfig(dg.Model, dg.Resolvable):
    """Declares one source component as the *tenant axis* for the
    tenant-as-partition collapse.

    When set on :attr:`RockyComponent.tenant`, sources that differ *only*
    by ``component`` are collapsed into one client-agnostic
    ``AssetSpec`` (+ ``AssetCheckSpec``) per ``(non-tenant components,
    table)``, partitioned by a :class:`dagster.DynamicPartitionsDefinition`
    whose keys are the tenant values. This removes the
    ``O(tenants × connectors × tables)`` asset-spec growth that OOMs the
    code-server snapshot, while keeping per-tenant physical isolation
    (each partition still materialises via ``rocky run --filter
    {component}={partition_key}`` into that tenant's own catalog).

    Attributes:
        component: Which ``source.components`` key is the tenant axis
            (e.g. ``"client"``).
        partitions_name: Name of the ``DynamicPartitionsDefinition`` that
            holds the tenant values. Reused across the location, so pick a
            stable, unique name (e.g. ``"rocky_clients"``).
        sync_partitions_from_discover: When ``True`` (default), the
            component's sensor adds newly-discovered tenant values to the
            partition set on each tick (via ``dynamic_partitions_requests``).
            Set ``False`` to manage the partition set out-of-band.
        scope_runs_to_selection: When ``True``, a tenant partition run scopes
            to the connectors the host actually selected — emitting one
            ``rocky run --filter id=<source>`` per selected connector (each
            source id is that tenant's own catalog, so physical isolation
            holds) — instead of re-copying the whole tenant. The narrowing
            only kicks in when the host selected a *strict subset* of the
            tenant's connectors; a full or empty selection still runs the
            whole tenant via ``{component}={value}``. Default ``False``
            preserves the original full-tenant behavior.
    """

    component: str
    partitions_name: str
    sync_partitions_from_discover: bool = True
    scope_runs_to_selection: bool = False


class RockyComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Loads Rocky-managed tables as materializable Dagster assets.

    Calls ``rocky discover`` during state refresh and caches the result.
    On code-location load, builds executable assets from the cached state.
    When materialized, assets run ``rocky run --filter <key>=<value>`` and
    yield rich metadata + check results.

    Example:

        .. code-block:: yaml

            # defs.yaml
            type: dagster_rocky.RockyComponent
            attributes:
              binary_path: rocky
              config_path: config/rocky.toml
    """

    binary_path: str = "rocky"
    config_path: str = "rocky.toml"
    state_path: str | None = None
    #: Optional per-namespace state file (engine ``--state-namespace``); mirrors
    #: :attr:`RockyResource.state_namespace`. When set to a SQL identifier, the
    #: resource this component builds routes run state to
    #: ``<models>/.rocky-state/<namespace>.redb`` instead of the single global
    #: file, so independent fan-out runs don't serialize on one redb writer lock.
    #: Mutually exclusive with ``state_path`` on the run path. Default ``None``.
    state_namespace: str | None = None
    models_dir: str = "models"
    contracts_dir: str | None = None
    translator_class: str | None = None
    #: Optional YAML-level asset spec translation. Allows customizing asset
    #: keys, groups, and tags directly in ``defs.yaml`` without writing a
    #: Python ``RockyDagsterTranslator`` subclass. Template variables
    #: ``source_id``, ``source_type``, ``group_name``, ``table_name``, and
    #: ``row_count`` are available. Applied *after* the translator builds
    #: the base spec, so both mechanisms compose.
    translation: (
        Annotated[
            TranslationFn[RockyTableProps],
            TranslationFnResolver(
                template_vars_for_translation_fn=_rocky_table_template_vars,
            ),
        ]
        | None
    ) = None
    defs_state: ResolvedDefsStateConfig = DefsStateConfigArgs.local_filesystem()
    #: When ``True``, ``write_state_to_path`` also runs ``rocky optimize`` and
    #: persists the result alongside discover/compile. ``build_defs_from_state``
    #: then merges per-model strategy recommendations into ``AssetSpec.metadata``
    #: at load time so the Dagster UI surfaces ``rocky/current_strategy``,
    #: ``rocky/recommended_strategy``, ``rocky/estimated_monthly_savings``, and
    #: ``rocky/optimize_reasoning`` without requiring a run. ``rocky optimize``
    #: analyzes run history — on first invocation with no history it is a no-op.
    surface_optimize_metadata: bool = True
    #: When ``True``, ``build_defs_from_state`` also surfaces derived models
    #: (the entries in ``compile.models_detail``) as their own Dagster
    #: assets. One multi-asset is created per partitioning shape so all
    #: specs inside it share a single ``PartitionsDefinition``. Defaults
    #: to ``False`` for backwards compat — turning it on adds new asset
    #: keys to the code location which may require run-config or
    #: alerting updates.
    #:
    #: Limitation: until ``rocky run --model <name>`` lands on the engine
    #: side, derived-model multi-assets use ``can_subset=False`` (selecting
    #: any subset materializes the whole group). Per-model freshness,
    #: optimize metadata, and partition definitions all still apply
    #: per-asset. Contract checks do not: they are declared only on source
    #: assets whose table name matches a ``.contract.toml`` file
    #: (``build_model_specs`` accepts ``contract_rules_by_model`` and
    #: ignores it).
    surface_derived_models: bool = False
    #: When ``True``, use the DAG-driven asset builder that creates a
    #: single connected asset graph from ``rocky dag``. Every pipeline
    #: stage (source, load, transformation, seed, quality, snapshot)
    #: becomes a Dagster asset with fully resolved upstream dependencies.
    #: Supersedes the separate ``discover`` + ``surface_derived_models``
    #: paths. Defaults to ``False`` for backward compatibility; will
    #: become the default in a future release.
    dag_mode: bool = False
    #: When ``True``, ``build_defs_from_state`` includes a
    #: :func:`rocky_source_sensor` definition that polls ``rocky discover``
    #: and emits ``RunRequest`` events when upstream connectors produce
    #: new data. Bundling the sensor inside the component follows Dagster's
    #: design guide: the component is the single source of truth for all
    #: definitions related to this integration. Defaults to ``False``
    #: so existing deployments are unaffected.
    enable_sensor: bool = False
    #: Controls whether the sensor emits one ``RunRequest`` per source
    #: (``"per_source"``) or per Dagster group (``"per_group"``).
    sensor_granularity: Literal["per_source", "per_group"] = "per_source"
    #: Minimum interval between sensor evaluations in seconds.
    sensor_interval_seconds: int = 300
    #: Execution mode for the component-backed multi-asset.
    #:
    #: * ``"streaming"`` (default) — each ``rocky run`` invocation is
    #:   buffered by :meth:`RockyResource.run_streaming`, and the
    #:   component's own ``_emit_results`` translates Rocky's JSON output
    #:   into Dagster events (materializations, checks, drift
    #:   observations, anomalies, contract results). Preserves the
    #:   historical behaviour so upgrading is a no-op.
    #: * ``"pipes"`` — each ``rocky run`` invocation goes through the
    #:   Dagster Pipes protocol via :meth:`RockyResource.run_pipes`. The
    #:   engine emits structured materialization / check events directly
    #:   over the Pipes wire, and the run viewer's
    #:   ``MaterializationEvent`` / ``AssetCheckEvaluation`` entries come
    #:   from the engine rather than from JSON post-processing. Asset-key
    #:   translation and subset filtering happen at the reader layer via
    #:   :class:`RockyPipesMessageReader`, so engine-native paths
    #:   (``[source_type, *components, table]``) resolve to the
    #:   Dagster-translated keys this component declares. The buffered
    #:   ``_emit_results`` pass is skipped in this mode — Pipes is the
    #:   single source of truth for run events, so running both would
    #:   double-emit.
    execution_mode: Literal["streaming", "pipes"] = "streaming"
    #: Optional Dagster ``op_tags`` applied to every generated rocky-executing
    #: op (the source-replication multi-assets and, when surfaced, the
    #: derived-model multi-assets). The intended use is op-level concurrency:
    #: each ``rocky run`` opens the engine's single-writer state store
    #: (``.rocky-state.redb``) for the watermark write and *fails fast* if
    #: another writer holds the exclusive lock, so two rocky ops executing
    #: concurrently against the same state file collide. Run-queue
    #: ``tag_concurrency_limits`` only serialize *across* runs; to bound rocky
    #: ops within and across runs, place them in a Dagster pool — e.g.
    #: ``op_tags={"dagster/concurrency_key": "rocky"}`` (or the newer
    #: ``{"dagster/pool": "rocky"}``) — and cap that pool at 1 in the
    #: instance's concurrency config. The tenant-collapse path already
    #: coalesces a run's per-tenant work into one op (see
    #: :func:`_coalesce_collapsed_groups`), so within-run contention does not
    #: arise there; this knob covers cross-run contention on a shared (e.g.
    #: pod-local) state file. Empty (default) sets no tags.
    op_tags: dict[str, str] = {}
    #: When ``True``, run ``rocky doctor`` at resource startup and fail
    #: fast on critical checks. Forwarded to
    #: :attr:`RockyResource.strict_doctor`. Default ``False`` preserves
    #: the tolerant behaviour of earlier releases — doctor is not
    #: invoked on startup.
    strict_doctor: bool = False
    #: Per-check allowlist for the strict doctor gate. Forwarded to
    #: :attr:`RockyResource.strict_doctor_checks`. Empty (default) +
    #: ``strict_doctor=True`` means fail on any critical check;
    #: non-empty scopes the fail-fast gate to just those check names.
    strict_doctor_checks: list[str] = []
    #: When ``True``, the multi-asset invokes :meth:`RockyResource.compliance`
    #: once per materialization batch and folds each
    #: :class:`~.types.ComplianceException` into a ``compliance_exception``
    #: :class:`dg.AssetCheckResult` (severity ``WARN``) on the matching
    #: asset. Pre-declares a :class:`dg.AssetCheckSpec` per asset so the
    #: check is visible in the Dagster UI before any run — materializations
    #: with no exceptions emit a passing placeholder via
    #: :func:`_emit_placeholder_checks`. Default ``False`` preserves zero
    #: behaviour change.
    surface_compliance: bool = False
    #: When ``True``, pre-declares one :class:`dg.AssetCheckSpec` per
    #: engine-resolved *configured* (non-default) check name, per model, so the
    #: Dagster UI surfaces per-asset assertions / custom / null_rate checks
    #: before any run — not just the four defaults. Names come VERBATIM from
    #: ``discover.checks.configured_checks`` (the engine's resolved-name
    #: projection); they are never re-derived in Python, so each spec name
    #: byte-matches the ``CheckResult.name`` the engine emits and the result
    #: lands against the spec instead of being dropped by
    #: :func:`_emit_results`. ``candidate`` (cross_source_overlap) names are
    #: excluded — that group check is emitted once for the whole sibling set, so
    #: per-asset specs would leave non-emitting siblings with a misleading
    #: passing placeholder. Results flow through the existing emit path
    #: unchanged; a configured check not produced by a given run gets a passing
    #: placeholder via :func:`_emit_placeholder_checks`. Default ``False``
    #: preserves zero behaviour change.
    surface_configured_checks: bool = False
    #: When ``True``, the multi-asset invokes
    #: :meth:`RockyResource.retention_status` once per materialization batch
    #: and emits one :class:`dg.AssetObservation` per
    #: :class:`~.types.ModelRetentionStatus` row on the matching asset.
    #: Observation (not check) is the right primitive because retention is
    #: a configuration signal — ``in_sync=False`` means the warehouse's
    #: current retention differs from the project's declaration, which is
    #: a change to surface on the timeline rather than a pass/fail.
    #: Default ``False`` preserves zero behaviour change.
    surface_retention_status: bool = False
    #: When ``True``, ``build_defs`` runs :meth:`write_state_to_path`
    #: synchronously if the local state file is missing at code-server
    #: load. Skipped under :func:`using_dagster_dev` because dev relies
    #: on the local CLI workflow (``dg dev`` + sensor-driven refresh)
    #: rather than cold-start behaviour. Only applies when state
    #: management is local-filesystem (versioned / code-server modes
    #: handle missing state through their own paths). Failures are
    #: logged and swallowed so the code server still boots — the
    #: status quo for missing state is "no Rocky assets" anyway, so
    #: the fallback is strictly an improvement.
    discover_on_missing_state: bool = False
    #: Optional callable invoked with the state-file path immediately
    #: after :meth:`write_state_to_path` succeeds (whether triggered
    #: by the cold-start fallback, an explicit ``dg defs state refresh``,
    #: or the framework's own state-refresh paths). Hook exceptions
    #: are logged and swallowed — the hook must not block code-server
    #: boot. Typical use: push the freshly-written state to a durable
    #: store (S3, Valkey, etc.) so the next ephemeral pod boots with
    #: the cache pre-warmed. Set programmatically in a subclass —
    #: callables are not YAML-resolvable, so the YAML schema for this
    #: field accepts only ``null`` and any non-null YAML value raises
    #: ``ResolutionException`` (see ``_reject_post_state_write_hook_in_yaml``).
    post_state_write_hook: Annotated[
        Callable[[Path], None] | None,
        dg.Resolver(
            lambda _ctx, _val: _reject_post_state_write_hook_in_yaml(_val),
            model_field_type=type(None),
            description=(
                "Reserved — set programmatically in a subclass. Cannot be "
                "configured from YAML; arbitrary callables are not "
                "YAML-resolvable."
            ),
        ),
    ] = None
    #: When ``True``, ``build_defs`` calls ``rocky lineage`` per derived
    #: model at component-load time and merges the resulting
    #: :class:`dagster.TableColumnLineage` into each matching
    #: ``AssetSpec``'s ``metadata["dagster/column_lineage"]`` slot.
    #: Per-model failures (binary missing, lineage compile error,
    #: malformed SQL) are logged and the lineage entry is skipped —
    #: never blocks the component load. Match is by leaf segment of
    #: the asset key, so it works with the stock translator and any
    #: translator that preserves the model name as the last key
    #: segment. Default ``False`` because N derived models = N CLI
    #: invocations on every code-server load.
    surface_column_lineage: bool = False
    #: Subprocess timeout for any one ``rocky`` CLI invocation, in
    #: seconds. Forwarded to :attr:`RockyResource.timeout_seconds` so
    #: every ``rocky plan`` / ``rocky apply`` / ``rocky discover`` /
    #: ``rocky compile`` invocation made by the component honours the
    #: same wall-clock cap. Defaults to one hour, matching the
    #: resource-level default. The Pipes apply step does **not** honour
    #: this timeout — see :meth:`RockyResource.run_pipes` for the Pipes
    #: timeout contract.
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS
    #: Optional URL for a running ``rocky serve`` instance. When set, the
    #: resource's ``compile()`` / ``lineage()`` / ``metrics()`` calls hit
    #: the HTTP API instead of spawning a subprocess. Forwarded to
    #: :attr:`RockyResource.server_url`.
    server_url: str | None = None
    #: Optional resolver that produces a ``shadow_suffix`` per ``rocky run``
    #: invocation. The component-backed multi-asset forwards this directly
    #: to :attr:`RockyResource.shadow_suffix_fn`, so users following
    #: :mod:`.branch_deploy` patterns (e.g.
    #: :func:`branch_deploy.shadow_suffix_resolver`) get the same
    #: branch-deploy shadowing semantics under
    #: :class:`RockyComponent` as they do constructing a bare
    #: :class:`RockyResource`. Set programmatically in a subclass —
    #: callables are not YAML-resolvable, so the YAML schema for this
    #: field accepts only ``null``.
    shadow_suffix_fn: Annotated[
        Resolver | None,
        dg.Resolver(
            lambda _ctx, _val: _reject_resolver_callable_in_yaml("shadow_suffix_fn", _val),
            model_field_type=type(None),
            description=(
                "Reserved — set programmatically in a subclass. Cannot be "
                "configured from YAML; arbitrary callables are not "
                "YAML-resolvable. See branch_deploy.shadow_suffix_resolver."
            ),
        ),
    ] = None
    #: Optional resolver for ``governance_override``. Forwarded to
    #: :attr:`RockyResource.governance_override_fn`. Same YAML-rejection
    #: contract as :attr:`shadow_suffix_fn`.
    governance_override_fn: Annotated[
        Resolver | None,
        dg.Resolver(
            lambda _ctx, _val: _reject_resolver_callable_in_yaml("governance_override_fn", _val),
            model_field_type=type(None),
            description=(
                "Reserved — set programmatically in a subclass. Cannot be "
                "configured from YAML; arbitrary callables are not "
                "YAML-resolvable."
            ),
        ),
    ] = None
    #: Optional resolver for ``idempotency_key``. Forwarded to
    #: :attr:`RockyResource.idempotency_key_fn`. Same YAML-rejection
    #: contract as :attr:`shadow_suffix_fn`.
    idempotency_key_fn: Annotated[
        Resolver | None,
        dg.Resolver(
            lambda _ctx, _val: _reject_resolver_callable_in_yaml("idempotency_key_fn", _val),
            model_field_type=type(None),
            description=(
                "Reserved — set programmatically in a subclass. Cannot be "
                "configured from YAML; arbitrary callables are not "
                "YAML-resolvable."
            ),
        ),
    ] = None
    #: When ``True``, several "log and swallow" paths in :meth:`build_defs`
    #: are converted into hard failures. Use when an empty Rocky asset
    #: graph is never an acceptable outcome — better to fail the
    #: code-server load than ship a healthy-looking deployment with no
    #: assets.
    #:
    #: Specifically, when set to ``True``:
    #:
    #: * :meth:`_maybe_cold_start_discover` failures re-raise instead of
    #:   logging at WARN and falling through to the empty-state path.
    #: * :meth:`build_defs_from_state` raises :class:`dg.Failure` when
    #:   the state file is missing or contains zero discover sources,
    #:   instead of returning empty :class:`dg.Definitions`.
    #: * The discover slot of :meth:`write_state_to_path` re-raises
    #:   instead of writing an empty discover envelope.
    #:
    #: Compile and optimize stay best-effort even under ``strict_build``
    #: — they are augmentation slots (compiler diagnostics surfaced as
    #: checks, optimize recommendations as metadata) rather than the
    #: asset graph itself. A missing compile slot does not mean the
    #: graph is broken; a missing discover slot does. The exception is
    #: output that does not match the schema: that fails the state write
    #: with or without ``strict_build``.
    #:
    #: Default ``False`` preserves the existing behaviour for adopters
    #: who rely on "best-effort load with empty graph" as their failure
    #: mode.
    strict_build: bool = False
    #: Opt-in tenant-as-partition collapse. When set, sources that differ
    #: only by the named tenant component are collapsed into one
    #: partitioned ``AssetSpec`` (+ ``AssetCheckSpec``) per
    #: ``(non-tenant components, table)``, partitioned by a
    #: ``DynamicPartitionsDefinition`` of tenant values — removing the
    #: ``O(tenants)`` asset-spec growth that OOMs the code-server snapshot.
    #: ``None`` (default) is byte-identical to today's one-spec-per-source
    #: behaviour. See :class:`TenantConfig`.
    tenant: TenantConfig | None = None
    #: When ``True``, a subset / partition run that copies only *some* of the
    #: selected outputs additionally emits a lightweight zero-row
    #: :class:`dg.MaterializeResult` for every *selected-but-uncopied* asset
    #: key (marked with ``rocky/empty_for_partition=True``).
    #:
    #: **Why this exists.** Rocky runs at source granularity, so a single
    #: ``rocky run --filter <tenant>`` materialises only the tables that have
    #: data for that partition. Dagster's executor treats a selected output
    #: that yields no event as *skipped*, and ``can_subset=True`` does **not**
    #: prune: a single unyielded dependency makes the executor wholesale-skip
    #: any *same-run* downstream ``@multi_asset`` that depends on it — its own
    #: ``can_subset`` + runtime filter never get to run. For a sparse
    #: ``(partition × connector)`` whose data is a strict subset of the
    #: connector's table set, the downstream consolidation layer then never
    #: materialises and the run still reports SUCCESS — silent data loss.
    #:
    #: Emitting a zero-row result for the absent keys *produces* the output,
    #: so the dependency is satisfied and the downstream step runs and applies
    #: its own subset logic. **Failed** tables are deliberately *excluded*
    #: from this — a copy that errored keeps skipping its downstream so the
    #: failure stays visible and retriable, rather than being papered over
    #: with a fake-green zero.
    #:
    #: **Trade-off.** Producing an output emits an ``ASSET_MATERIALIZATION``
    #: event, so a sparse partition records many zero-row materialisations per
    #: run. They are clearly marked via ``rocky/empty_for_partition`` and give
    #: per-partition table-presence visibility, but they are noise — hence
    #: opt-in, default ``False`` (behaviour byte-for-byte unchanged when off).
    #:
    #: Only the default ``execution_mode="streaming"`` non-``dag_mode`` path
    #: is supported: over Dagster Pipes the integration cannot distinguish an
    #: absent table from a failed one, and ``dag_mode`` uses a separate
    #: emission path. ``build_defs`` raises if the flag is combined with
    #: either, rather than silently no-op'ing or masking a failure.
    satisfy_empty_outputs: bool = False

    @property
    def defs_state_config(self) -> DefsStateConfig:
        return DefsStateConfig.from_args(
            self.defs_state,
            default_key=f"RockyComponent[{self.config_path}]",
        )

    # ------------------------------------------------------------------ #
    # Resource and translator construction                               #
    # ------------------------------------------------------------------ #

    def _get_rocky_resource(self) -> RockyResource:
        # Thread every field RockyResource accepts so users adopting
        # RockyComponent get parity with a bare RockyResource. Skipping
        # any of these caused silent footguns — most notably users
        # following the branch_deploy.shadow_suffix_resolver pattern who
        # then adopted RockyComponent would lose shadowing and write to
        # production tables on PR runs.
        return RockyResource(
            binary_path=self.binary_path,
            config_path=self.config_path,
            state_path=self.state_path,
            state_namespace=self.state_namespace,
            models_dir=self.models_dir,
            contracts_dir=self.contracts_dir,
            strict_doctor=self.strict_doctor,
            strict_doctor_checks=self.strict_doctor_checks,
            timeout_seconds=self.timeout_seconds,
            server_url=self.server_url,
            shadow_suffix_fn=self.shadow_suffix_fn,
            governance_override_fn=self.governance_override_fn,
            idempotency_key_fn=self.idempotency_key_fn,
        )

    def _get_translator(self) -> RockyDagsterTranslator:
        if self.translator_class is None:
            return RockyDagsterTranslator()

        if "." not in self.translator_class:
            raise ValueError(
                f"translator_class must be a dotted module path "
                f"(e.g. 'my_module.MyClass'), got {self.translator_class!r}"
            )
        module_path, class_name = self.translator_class.rsplit(".", 1)
        module = importlib.import_module(module_path)
        return getattr(module, class_name)()

    # ------------------------------------------------------------------ #
    # State refresh                                                      #
    # ------------------------------------------------------------------ #

    def write_state_to_path(self, state_path: Path) -> None:
        """Persist ``rocky discover`` (and ``rocky compile`` when possible) as JSON.

        The state file stores discovery and compile (and optionally optimize)
        results so that :meth:`build_defs_from_state` can surface compiler
        diagnostics as asset checks and merge optimize recommendations into
        ``AssetSpec.metadata``. Compile and optimize are best-effort: if either
        fails, discovery state is still written and the slot is left empty.
        The exception is output that does not match the schema, which raises
        ``dg.Failure`` and writes no state.

        Per-slot exception handling catches :class:`Exception` (not just
        :class:`dg.Failure`). The resource methods raise ``dg.Failure`` for
        expected failures, but subprocess timeouts, ``MemoryError`` from
        large discover dumps, transient state-store I/O errors, malformed
        JSON, and Pydantic validation errors against future engine versions
        all surface as non-``Failure`` exceptions. Without the broader
        catch any of these would abort the write *after* a successful
        discover, throwing away usable state.
        """
        rocky = self._get_rocky_resource()

        try:
            discover_payload = json.loads(rocky.discover().model_dump_json(by_alias=True))
        except Exception:
            # Discover can fail on multi-pipeline configs without a pipeline
            # arg, or when no replication pipeline exists. In dag_mode the
            # DAG output is the primary data source, so an empty discover
            # envelope is acceptable. Log so operators can triage the
            # underlying cause.
            #
            # Under ``strict_build`` adopters have explicitly opted into
            # "fail the deploy rather than ship a partial graph", so the
            # exception propagates instead of being swallowed.
            if self.strict_build:
                raise
            if state_path.exists():
                # Keep the last-known-good state rather than clobbering a
                # usable graph with an empty envelope on a transient failure.
                _log.warning(
                    "rocky discover failed during state write — keeping the "
                    "existing state file at %s",
                    state_path,
                    exc_info=True,
                )
                return
            _log.warning(
                "rocky discover failed during state write — no previous state "
                "exists, writing empty discover envelope",
                exc_info=True,
            )
            discover_payload = {
                "version": "0.0.0",
                "command": "discover",
                "sources": [],
            }

        state: dict = {
            "discover": discover_payload,
        }

        compile_payload = self._compile_payload(rocky)
        if compile_payload is not None:
            state["compile"] = compile_payload

        if self.surface_optimize_metadata:
            optimize_payload = self._optimize_payload(rocky)
            if optimize_payload is not None:
                state["optimize"] = optimize_payload

        # DAG mode: cache the full unified DAG alongside discover/compile.
        #
        # In `dag_mode` the DAG slot IS the asset graph, so it belongs with
        # `discover` rather than with the `compile`/`optimize` augmentation
        # slots: a missing DAG here does not mean "less metadata", it means the
        # graph this component is supposed to build could not be produced.
        # `strict_build` therefore re-raises, exactly as the discover slot does.
        #
        # Without `strict_build`, the write still succeeds — persistence must
        # not depend on the binary being reachable — but it records **why** the
        # slot is absent. A payload that predates DAG support and a payload
        # whose DAG genuinely failed are otherwise indistinguishable at load
        # time, and only the first is safely recoverable (#1341).
        # `dag_status` is written on BOTH branches, because an absent `dag` key
        # has more causes than "the DAG failed" — the state key is
        # `RockyComponent[<config_path>]` and does not include `dag_mode`, so a
        # state written with the mode OFF is reused verbatim when it is turned
        # on. Recording only a failure marker left that case indistinguishable
        # from a pre-DAG payload, and it fell back to the discover graph — the
        # very bug this fixes, reached by a different route (#1341).
        if self.dag_mode:
            try:
                state["dag"] = self._dag_payload(rocky)
                state["dag_status"] = "success"
            except Exception as exc:
                if self.strict_build:
                    raise
                _log.warning(
                    "rocky dag failed during state write — recording the failure "
                    "so the load does not mistake it for a pre-DAG payload",
                    exc_info=True,
                )
                state["dag_status"] = "failed"
                state["dag_error"] = {"message": f"{type(exc).__name__}: {exc}"}
        else:
            # Not a failure — the DAG was never attempted. Distinguishing this
            # from "attempted and failed" is what makes turning `dag_mode` on
            # against an existing state safe.
            state["dag_status"] = "disabled"

        state_path.parent.mkdir(parents=True, exist_ok=True)
        # Atomic write: serialise to a sibling ``.tmp`` file then ``os.replace``
        # into place. A SIGKILL / OOM / disk-full event mid-``write_text``
        # would otherwise leave the canonical state file truncated, and the
        # next :meth:`build_defs_from_state` would fail to JSON-parse it and
        # ship an empty graph. ``os.replace`` is atomic on POSIX and Windows
        # provided both paths sit on the same filesystem; keeping the tmp
        # file as a sibling under ``state_path.parent`` guarantees that.
        tmp_path = state_path.with_suffix(state_path.suffix + ".tmp")
        tmp_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
        os.replace(tmp_path, state_path)

        if self.post_state_write_hook is not None:
            try:
                self.post_state_write_hook(state_path)
            except Exception:
                # Hook is a side-effect channel (typically pushing the
                # written state to a durable store). A failing hook must
                # not abort the write — the file is already on disk.
                _log.warning(
                    "post_state_write_hook failed — state on disk is intact",
                    exc_info=True,
                )

    def _compile_payload(self, rocky: RockyResource) -> dict | None:
        """Return compile JSON, or ``None`` if compile cannot/should not run.

        Schema-validation failures (Pydantic ``ValidationError``) are *not*
        swallowed: they almost always mean ``dagster-rocky`` was built
        against a different ``rocky`` binary version, and silently dropping
        the compile slot would make checks/freshness vanish without any
        operator-visible signal. Those re-raise as ``dg.Failure``. All
        other failures (missing binary, subprocess timeout, malformed
        JSON, OOM) remain best-effort: they log and omit the slot.
        """
        if not Path(self.models_dir).is_dir():
            return None
        try:
            return json.loads(rocky.compile().model_dump_json(by_alias=True))
        except ValidationError as exc:
            raise _engine_schema_mismatch_failure("compile", exc) from exc
        except dg.Failure as exc:
            if _is_schema_mismatch(exc):
                raise
            _log.warning(
                "rocky compile failed during state write — slot omitted",
                exc_info=True,
            )
            return None
        except Exception:
            # Compile is best-effort: missing binary, partial errors,
            # subprocess timeouts, OOM during large dumps, and malformed
            # JSON should not block discovery state from being written.
            # The diagnostics surfaced through `rocky compile` already
            # cover the user-facing errors when it does run.
            _log.warning(
                "rocky compile failed during state write — slot omitted",
                exc_info=True,
            )
            return None

    def _optimize_payload(self, rocky: RockyResource) -> dict | None:
        """Return optimize JSON, or ``None`` if optimize cannot run.

        Same best-effort semantics as ``_compile_payload`` for transport
        errors (missing binary, empty run history, subprocess failure).
        Schema-validation failures (``ValidationError``) propagate as
        ``dg.Failure`` — see ``_compile_payload`` for the rationale.
        """
        if not Path(self.models_dir).is_dir():
            # A replication-only project has no models dir; skip the spawn
            # (mirrors _compile_payload — optimize has nothing to analyze).
            return None
        try:
            return json.loads(rocky.optimize().model_dump_json(by_alias=True))
        except ValidationError as exc:
            raise _engine_schema_mismatch_failure("optimize", exc) from exc
        except dg.Failure as exc:
            if _is_schema_mismatch(exc):
                raise
            _log.warning(
                "rocky optimize failed during state write — slot omitted",
                exc_info=True,
            )
            return None
        except Exception:
            _log.warning(
                "rocky optimize failed during state write — slot omitted",
                exc_info=True,
            )
            return None

    def _dag_payload(self, rocky: RockyResource) -> dict:
        """Return DAG JSON, raising if `rocky dag` fails.

        Deliberately **not** best-effort. The caller decides what a failure
        means, because the two possible answers are not interchangeable: under
        ``strict_build`` the deploy should fail, and otherwise the write should
        still succeed but record that the DAG failed rather than leaving an
        absence a later load would read as "this payload predates DAG support"
        (#1341).
        """
        return json.loads(rocky.dag(column_lineage=True).model_dump_json(by_alias=True))

    def _build_defs_from_dag(
        self,
        context: dg.ComponentLoadContext,
        state_path: Path,
    ) -> dg.Definitions:
        """Build asset definitions from the cached ``rocky dag`` output.

        Falls back to the discover-based flow if the DAG slot is missing
        from the cached state (e.g., first run before ``dag_mode`` was set).
        """
        from .dag_assets import build_dag_multi_assets

        raw = json.loads(state_path.read_text(encoding="utf-8"))
        if "dag" not in raw:
            # An absent DAG slot has FOUR causes, not two, and only one of them
            # is safely recoverable. Falling back builds the discover-based
            # graph, which has different assets and different dependencies — a
            # code location that loads, looks plausible, and materializes a plan
            # the project does not describe (#1341).
            #
            # `dag_status` is what tells them apart. It is absent only on states
            # written before this field existed.
            # `in`, not `.get()` — a key present with a JSON null is corruption,
            # not a legacy payload, and `.get()` cannot tell them apart. That
            # collapse is the same ambiguity this change exists to remove.
            has_status = "dag_status" in raw
            status = raw.get("dag_status")

            if status == "failed":
                detail = raw.get("dag_error")
                message = (
                    detail.get("message", "(no message)")
                    if isinstance(detail, dict)
                    else "(malformed dag_error)"
                )
                raise dg.Failure(
                    description=(
                        "RockyComponent dag_mode=True: the cached state records that "
                        "`rocky dag` failed, so there is no DAG to build assets from. "
                        "Refusing to fall back to the discover-based graph, which has "
                        "different assets and dependencies than this project. Fix the "
                        "underlying failure and rewrite the state.\n\n"
                        f"Recorded failure: {message}"
                    ),
                )

            if status == "disabled":
                raise dg.Failure(
                    description=(
                        "RockyComponent dag_mode=True, but the cached state was written "
                        "with dag_mode off, so it contains no DAG. The state key does not "
                        "include dag_mode, so turning the mode on does not by itself "
                        "invalidate the cache. Rewrite the state (redeploy / re-run the "
                        "state write) so the DAG is produced. Refusing to fall back to "
                        "the discover-based graph, which has different assets and "
                        "dependencies than the DAG you asked for."
                    ),
                )

            if has_status:
                # Present but not a value this writer emits. Either a newer
                # version wrote it, or the state was hand-edited. Treating an
                # unrecognised status as "no failure recorded" is the same
                # unknown-reads-as-safe mistake this whole change exists to
                # remove, so it fails closed and says what it saw.
                raise dg.Failure(
                    description=(
                        "RockyComponent dag_mode=True: the cached state carries an "
                        f"unrecognised dag_status ({status!r}). Expected 'success', "
                        "'failed' or 'disabled'. Refusing rather than guessing that it "
                        "means success — falling back would build the discover-based "
                        "graph, which has different assets and dependencies. Rewrite "
                        "the state with a matching version of this component."
                    ),
                )

            # No `dag_status` key at all: written before this field existed, so
            # its cause genuinely cannot be recovered — "predates DAG support" and
            # "the old writer swallowed a DAG failure" look identical on disk.
            #
            # `strict_build` adopters have opted into "fail rather than ship a
            # partial graph", so they get the safe answer. Everyone else keeps
            # today's behaviour and a loud warning; the ambiguity disappears the
            # first time the state is rewritten, because the writer now always
            # records a status.
            if status is None:
                if self.strict_build:
                    raise dg.Failure(
                        description=(
                            "RockyComponent strict_build=True, dag_mode=True: the cached "
                            "state predates DAG provenance tracking, so it cannot be "
                            "distinguished from one whose `rocky dag` failed. Rewrite the "
                            "state to resolve this, or unset strict_build to fall back."
                        ),
                    )
                _log.warning(
                    "RockyComponent dag_mode=True: cached state has no dag_status, so it "
                    "cannot be told apart from one whose `rocky dag` failed under an "
                    "older writer. Falling back to the discover-based graph, which has "
                    "different assets and dependencies. Rewrite the state to remove this "
                    "ambiguity."
                )

            # Graceful fallback: re-enter the non-DAG path. Call the helper
            # directly rather than `build_defs_from_state` to avoid mutating
            # `self.dag_mode` — that would persist across code-server reloads
            # and poison subsequent `write_state_to_path` calls (line 564).
            return self._build_defs_from_discover(context, state_path)

        # Use model_validate_json to correctly handle Pydantic field aliases
        # (e.g., "from" → from_, "schema" → schema_).
        dag_result = DagResult.model_validate_json(json.dumps(raw["dag"]))
        discover_result = DiscoverResult.model_validate_json(json.dumps(raw["discover"]))
        _warn_if_dag_schema_newer(dag_result)
        _warn_discover_signals(discover_result)
        translator = self._get_translator()
        rocky = self._get_rocky_resource()

        assets = build_dag_multi_assets(
            dag_result,
            rocky=rocky,
            translator=translator,
            discover_result=discover_result,
        )

        return dg.Definitions(
            assets=assets,
            resources={"rocky": rocky},
        )

    # ------------------------------------------------------------------ #
    # Definition building                                                #
    # ------------------------------------------------------------------ #

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Override to add cold-start fallback discover and column-lineage surfacing.

        Both behaviours are opt-in (``discover_on_missing_state`` and
        ``surface_column_lineage``) and default to off, so the fast path
        is unchanged from :meth:`StateBackedComponent.build_defs`.
        """
        self._validate_satisfy_empty_outputs()
        self._maybe_cold_start_discover(context)
        defs = super().build_defs(context)
        if self.surface_column_lineage:
            defs = self._attach_column_lineage(defs)
        return defs

    def _validate_satisfy_empty_outputs(self) -> None:
        """Fail fast on ``satisfy_empty_outputs`` in an unsupported mode.

        The empty-output emission only lives on the streaming
        ``_emit_results`` path and depends on telling an *absent* table
        apart from a *failed* one (``RunResult.errors`` carries the failed
        keys). Neither holds for:

        * ``execution_mode="pipes"`` — the engine reports only what it
          copied over the Pipes wire, so the integration cannot exclude a
          failed table from the empty-emit, and a zero-row success on a
          table that actually errored is *worse* than today's skip.
        * ``dag_mode=True`` — the connected-graph assets are built by
          :func:`dag_assets.build_dag_multi_assets`, a separate emission
          path the flag is not wired into, so it would silently no-op.

        The flag is opt-in and new, so raising here cannot regress an
        existing deployment — and a clear load-time error beats a silent
        no-op (footgun) or a masked failure (the very thing the flag
        exists to prevent).
        """
        if not self.satisfy_empty_outputs:
            return
        if self.execution_mode == "pipes":
            raise dg.DagsterInvalidConfigError(
                "satisfy_empty_outputs=True is not supported with "
                'execution_mode="pipes": over Dagster Pipes the integration '
                "cannot distinguish a table that was absent for the partition "
                "from one that failed to copy, so it would stamp a zero-row "
                'success on a failed table. Use execution_mode="streaming" '
                "(the default).",
                errors=[],
                config_value="pipes",
            )
        if self.dag_mode:
            raise dg.DagsterInvalidConfigError(
                "satisfy_empty_outputs=True is not supported with dag_mode=True: "
                "the connected-graph assets are built by a separate emission "
                "path that the empty-output mode is not wired into. Unset one "
                "of the two.",
                errors=[],
                config_value=True,
            )

    def _maybe_cold_start_discover(self, context: dg.ComponentLoadContext) -> None:
        """Run :meth:`write_state_to_path` synchronously when state is absent.

        Skipped when ``discover_on_missing_state`` is off, under
        :func:`using_dagster_dev` (dev relies on the CLI workflow), and
        for non-local-filesystem state management (those modes own
        missing-state recovery through their own paths). Failures are
        logged and swallowed — the component falls through to its normal
        empty-state behaviour, same as if the fallback had not been
        configured.
        """
        if not self.discover_on_missing_state:
            return
        if using_dagster_dev():
            return
        if self.defs_state_config.management_type != DefsStateManagementType.LOCAL_FILESYSTEM:
            return
        state_path = get_local_state_path(self.defs_state_config.key, context.project_root)
        if state_path.exists():
            return
        try:
            self.write_state_to_path(state_path)
        except Exception:
            if self.strict_build:
                raise
            _log.warning(
                "RockyComponent fallback discover failed — component will load with no assets",
                exc_info=True,
            )

    def _attach_column_lineage(self, defs: dg.Definitions) -> dg.Definitions:
        """Walk ``models_dir``, run ``rocky lineage`` per model, attach to specs.

        Best-effort: a missing ``models_dir`` is a no-op, per-model
        failures are logged and skipped, and an empty result returns
        ``defs`` unchanged. Match is by leaf segment of the asset key,
        which lines up with the stock translator's
        ``[source_type, *components, table]`` shape.
        """
        models_dir = Path(self.models_dir)
        if not models_dir.is_dir():
            return defs

        rocky = self._get_rocky_resource()
        lineage_by_model = self._collect_lineage(rocky, models_dir)
        if not lineage_by_model:
            return defs

        def _merge(spec: dg.AssetSpec) -> dg.AssetSpec:
            leaf = spec.key.path[-1] if spec.key.path else ""
            lineage = lineage_by_model.get(leaf)
            if lineage is None:
                return spec
            merged = dict(spec.metadata or {})
            merged["dagster/column_lineage"] = lineage
            return spec.replace_attributes(metadata=merged)

        return defs.map_asset_specs(func=_merge)

    @staticmethod
    def _collect_lineage(
        rocky: RockyResource,
        models_dir: Path,
    ) -> dict[str, dg.TableColumnLineage]:
        """Return ``{model_name: TableColumnLineage}`` for every model in ``models_dir``.

        Walks ``models_dir/*.toml``, skipping ``_*.toml`` (directory-level
        defaults) and ``*.contract.toml`` (contract files) — same predicate
        the framework uses elsewhere to decide "what's a model." Calls
        ``rocky lineage --target <model>`` once per model; failures (binary
        missing, lineage compile error, malformed SQL) log and skip that
        entry.

        The per-model ``rocky lineage`` invocations are dispatched via a
        bounded :class:`ThreadPoolExecutor` so a project with N models
        does not pay N times the cold-start latency. Worker count is
        capped at :data:`_COLUMN_LINEAGE_MAX_WORKERS` to avoid OOM-ing
        the code-server pod — each worker spawns a full subprocess that
        compiles ``models_dir``.
        """
        model_names = sorted(
            p.stem
            for p in models_dir.rglob("*.toml")
            if not p.name.startswith("_") and not p.name.endswith(".contract.toml")
        )
        if not model_names:
            return {}

        def _one(model_name: str) -> tuple[str, dg.TableColumnLineage | None]:
            try:
                lineage = rocky.lineage(target=model_name)
            except Exception:
                _log.warning(
                    "rocky lineage %s failed during column-lineage attach — skipping",
                    model_name,
                    exc_info=True,
                )
                return model_name, None
            if not isinstance(lineage, ModelLineageResult):
                # Defensive: ``lineage(target=...)`` without a column always
                # returns ``ModelLineageResult``; the column-level shape
                # would not fit ``TableColumnLineage`` anyway.
                return model_name, None
            try:
                return model_name, build_column_lineage(lineage)
            except Exception:
                _log.warning(
                    "build_column_lineage(%s) failed — skipping",
                    model_name,
                    exc_info=True,
                )
                return model_name, None

        max_workers = min(_COLUMN_LINEAGE_MAX_WORKERS, len(model_names))
        out: dict[str, dg.TableColumnLineage] = {}
        with ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="rocky-lineage",
        ) as pool:
            for model_name, lineage in pool.map(_one, model_names):
                if lineage is not None:
                    out[model_name] = lineage
        return out

    def build_defs_from_state(
        self,
        context: dg.ComponentLoadContext,
        state_path: Path | None,
    ) -> dg.Definitions:
        """Build materializable assets from the cached discover/compile state."""
        if state_path is None:
            if self.strict_build:
                raise dg.Failure(
                    description=(
                        "RockyComponent strict_build=True: cannot build asset "
                        "graph from missing state. Either pre-seed state, set "
                        "discover_on_missing_state=true, or unset strict_build."
                    ),
                )
            return dg.Definitions()

        # DAG-mode: build the full connected asset graph from ``rocky dag``.
        if self.dag_mode:
            return self._build_defs_from_dag(context, state_path)

        return self._build_defs_from_discover(context, state_path)

    def _build_defs_from_discover(
        self,
        context: dg.ComponentLoadContext,
        state_path: Path,
    ) -> dg.Definitions:
        """Build assets from the legacy discover/compile/optimize state shape.

        Reached either when ``dag_mode`` is off, or via the
        :meth:`_build_defs_from_dag` fallback when the cached state predates
        DAG mode (no ``"dag"`` key).
        """
        discover, compile_result, optimize_result = _load_state(state_path)
        _warn_discover_signals(discover)
        if self.strict_build and not discover.sources:
            raise dg.Failure(
                description=(
                    "RockyComponent strict_build=True: cannot build asset "
                    f"graph from state at {state_path} — discover envelope "
                    "contains zero sources. Either pre-seed state, set "
                    "discover_on_missing_state=true, or unset strict_build."
                ),
            )
        compile_state = _CompileState.from_result(compile_result)

        translator = self._get_translator()
        rocky = self._get_rocky_resource()

        # Per-model freshness policies — sourced from `rocky compile`
        # frontmatter rather than `[checks.freshness]`. The component
        # surfaces source-replication tables as assets, so a per-model
        # policy attaches when the source table name matches a compiled
        # model name (typically when models reference a source via
        # `[[sources]]`). The pipeline-level freshness from
        # `[checks.freshness]` is the fallback for everything else.
        model_policies = per_model_freshness_policies(compile_result)

        # Tenant-as-partition collapse (opt-in). When configured, sources
        # differing only by the tenant component collapse into one
        # partitioned spec per (non-tenant components, table); the tenant
        # value becomes a DynamicPartitionsDefinition key. Otherwise the
        # default one-spec-per-source path runs unchanged.
        tenant_partitions_def: dg.DynamicPartitionsDefinition | None = None
        if self.tenant is not None:
            tenant_partitions_def = dg.DynamicPartitionsDefinition(name=self.tenant.partitions_name)
            groups = _build_collapsed_group_contexts(
                discover,
                translator,
                self.tenant,
                tenant_partitions_def,
                model_policies,
                translation=self.translation,
            )
            # Coalesce all of a tenant's collapsed connector-groups into ONE
            # partitioned op. Every group derives the same tenant --filter and
            # runs the byte-identical full-tenant `rocky run`, so running them
            # as parallel ops in one run (a) collides on the engine's
            # single-writer state lock and (b) does N× redundant work. One op
            # issues one `rocky run` per (run, partition) and demuxes the
            # result across all the tenant's collapsed keys.
            groups = _coalesce_collapsed_groups(
                groups, name=f"tenant_{_safe_asset_name(self.tenant.partitions_name)}"
            )
        else:
            groups = _build_group_contexts(
                discover,
                translator,
                model_policies,
                translation=self.translation,
            )

        # Optimize metadata — merged into AssetSpec.metadata at load time
        # when surface_optimize_metadata=True. The model_to_key map is
        # built from source-replication assets where the table name
        # matches a Rocky-optimize model name. Mostly a no-op until
        # derived models are surfaced as their own assets, but defensible
        # plumbing for the case where source table names match.
        if optimize_result is not None:
            model_to_key: dict[str, dg.AssetKey] = {
                spec.key.path[-1]: spec.key for group in groups for spec in group.specs
            }
            optimize_meta = optimize_metadata_for_keys(optimize_result, model_to_key=model_to_key)
            _merge_optimize_metadata(groups, optimize_meta)

        # Contract checks (T4.3) — when contracts_dir is configured, walk
        # the directory for .contract.toml files and pre-declare check
        # specs per matching asset. The match heuristic is the same as
        # optimize: source table name must equal the contract file's
        # model name. Mostly a no-op until derived models are surfaced
        # as their own assets.
        contract_rules_by_model: dict[str, ContractRules] = (
            discover_contract_rules(Path(self.contracts_dir))
            if self.contracts_dir is not None
            else {}
        )

        # Configured non-default check names per model, sourced from the
        # engine's discover projection. Names are used VERBATIM (never
        # re-derived in Python) so the pre-declared spec name byte-matches the
        # CheckResult.name the engine emits — see surface_configured_checks.
        #
        # `candidate` names (cross_source_overlap) ARE declared, and collected
        # separately as group-check names. They used to be excluded, because a
        # GROUP check the engine emits once (on one sibling asset) left every
        # other sibling with a passing placeholder that reflected no
        # evaluation. The emit side then dropped the one real result too, so a
        # FAILED overlap check reached nobody (#1669). Declaring them and
        # emitting an explicit "not evaluated on this asset" result on the
        # non-carrier siblings keeps the real verdict visible without inventing
        # a green one — see `_emit_placeholder_checks`.
        configured_checks_by_model: dict[str, list[str]] = {}
        group_check_names: set[str] = set()
        if self.surface_configured_checks and discover.checks is not None:
            configured_checks_by_model = {
                table: [c.name for c in names]
                for table, names in discover.checks.configured_checks.items()
            }
            group_check_names = {
                c.name
                for names in discover.checks.configured_checks.values()
                for c in names
                if c.candidate
            }

        # `freshness` is declared only when the pipeline configures it. The
        # engine gates its `freshness` CheckResult on `[checks.freshness]`
        # (`run.rs`), so an unconditional spec would leave every materialized
        # table with a placeholder that reads green for a check that never ran
        # (#1645). Same predicate as the PIPELINE-LEVEL FreshnessPolicy above,
        # so the badge and that policy cannot disagree. A per-model
        # `[freshness]` frontmatter can still put a FreshnessPolicy on one
        # asset (`model_policies` wins over the default in
        # `_build_group_contexts`) — that is Dagster's own staleness
        # evaluation and it never produced a `freshness` CheckResult, so it
        # does not want a check spec either.
        #
        # Caveat: this reads the CACHED discover state, and the state key is
        # the config PATH, not the file's contents — so editing `rocky.toml`
        # never refreshes it on its own. Stale state is wrong BOTH ways.
        # Freshness ADDED without a refresh: the spec is not declared and
        # `_emit_results` drops the engine's result (Pipes fails the step
        # instead). Freshness REMOVED without a refresh: the spec is still
        # declared, nothing is emitted, and the placeholder reports the green
        # verdict #1645 is about. Gating on the projection cannot close that
        # half — refresh the state after changing `[checks]`. The
        # `configured_checks` surface below has the same property.
        check_specs = _build_check_specs(
            groups,
            contract_rules_by_model,
            declare_freshness=freshness_is_configured(discover.checks),
            surface_compliance=self.surface_compliance,
            configured_checks_by_model=configured_checks_by_model,
            group_check_names=group_check_names,
            partitions_def=tenant_partitions_def,
        )

        # Bucket check specs by asset key once (O(checks)) instead of, per group,
        # scanning the flat check_specs list with an inner `any(... for s in
        # group.specs)` — that was O(checks × specs), ~70% of a large (2k-table)
        # definitions build, paid on every code-server load and step
        # reconstruction. Each asset key belongs to exactly one group, so a
        # spec lands in one group's list.
        check_specs_by_key: dict[dg.AssetKey, list[dg.AssetCheckSpec]] = defaultdict(list)
        for cs in check_specs:
            check_specs_by_key[cs.asset_key].append(cs)

        assets: list[dg.AssetsDefinition] = [
            _make_rocky_asset(
                group=group,
                check_specs=[
                    cs
                    for key in {s.key for s in group.specs}
                    for cs in check_specs_by_key.get(key, ())
                ],
                rocky=rocky,
                compile_state=compile_state,
                contract_rules_by_model=contract_rules_by_model,
                execution_mode=self.execution_mode,
                surface_compliance=self.surface_compliance,
                surface_retention_status=self.surface_retention_status,
                satisfy_empty_outputs=self.satisfy_empty_outputs,
                op_tags=self.op_tags or None,
            )
            for group in groups
        ]

        # Derived-model surface (opt-in via surface_derived_models). Each
        # partition shape becomes its own multi-asset so the
        # PartitionsDefinition is consistent within each multi-asset.
        if self.surface_derived_models and compile_result is not None:
            model_specs = build_model_specs(
                compile_result,
                translator=translator,
                optimize_result=optimize_result,
                contract_rules_by_model=contract_rules_by_model,
            )
            for model_group in split_model_specs_by_partition_shape(model_specs):
                assets.append(
                    _make_derived_model_asset(
                        group=model_group,
                        rocky=rocky,
                        models_dir=self.models_dir,
                        fallback_filter=_first_source_filter(discover),
                        compile_state=compile_state,
                        op_tags=self.op_tags or None,
                    )
                )

        sensors: list[dg.SensorDefinition] = []
        if self.enable_sensor and assets:
            sensors.append(
                rocky_source_sensor(
                    rocky_resource=rocky,
                    target=assets,
                    granularity=self.sensor_granularity,
                    translator=translator,
                    name=f"rocky_source_sensor_{_safe_asset_name(self.config_path)}",
                    minimum_interval_seconds=self.sensor_interval_seconds,
                    # Tenant-as-partition mode: when configured, the sensor
                    # adds new tenant values to the partition set and emits
                    # one partitioned RunRequest per triggered source.
                    tenant_component=self.tenant.component if self.tenant else None,
                    tenant_partitions_name=(self.tenant.partitions_name if self.tenant else None),
                    sync_partitions_from_discover=(
                        self.tenant.sync_partitions_from_discover if self.tenant else True
                    ),
                )
            )

        return dg.Definitions(
            assets=assets,
            sensors=sensors or None,
            resources={"rocky": rocky},
        )


# ---------------------------------------------------------------------------
# Discover / DAG signal surfacing
# ---------------------------------------------------------------------------


def _warn_discover_signals(discover: DiscoverResult) -> None:
    """Log build-time warnings for cross-source collisions and new sources.

    ``rocky discover`` surfaces two onboarding signals that the component
    would otherwise parse and drop:

    * ``collision_candidates`` — groups of ≥2 sources sharing the SAME
      external object id but resolving to DIFFERENT target paths (the same
      underlying object onboarded twice under different schemas). Populated
      only when discovery's ``on_collision`` is ``warn``/``error``.
    * ``new_sources`` — source schemas seen for the first time relative to
      the prior persisted discover snapshot (the catch-a-duplicate-at-
      onboarding signal). Populated only when ``report_new_sources`` is set.

    Both are *build-time* discover data, not ``rocky run`` output, so they
    surface as module-logger warnings here (called from both the discover
    and DAG build paths) rather than as run-time asset checks. They are
    deliberately not attached as per-asset metadata: ``SourceOutput``
    decomposes the source schema into ``components`` and carries no raw
    schema-name field, so a collision/new-source schema string cannot be
    reliably mapped back to a specific Dagster asset key.
    """
    collisions = discover.collision_candidates or []
    for collision in collisions:
        _log.warning(
            "rocky discover: cross-source collision — external object id %r "
            "resolves to %d sources (%s). The same underlying object appears "
            "to be onboarded more than once under different schemas; review "
            "the listed sources for a duplicate.",
            collision.external_object_id,
            len(collision.sources),
            ", ".join(collision.sources),
        )

    new_sources = discover.new_sources or []
    if new_sources:
        _log.warning(
            "rocky discover: %d new source schema(s) seen for the first time "
            "since the last discover snapshot (%s). Confirm these are "
            "intentional onboardings and not duplicates of existing sources.",
            len(new_sources),
            ", ".join(new_sources),
        )


def _warn_if_dag_schema_newer(dag_result: DagResult) -> None:
    """Warn (never fail) when the graph-export ``schema_version`` is newer.

    ``rocky dag --output json`` carries a ``schema_version`` identifying the
    *shape* of the graph export. This integration was generated against
    :data:`_SUPPORTED_DAG_SCHEMA_VERSION`. Forward-compat contract: an older
    integration must still load a newer graph (additive field additions
    don't bump the version), so a newer ``schema_version`` is surfaced as a
    tolerant warning, never a hard failure.

    The comparison is numeric — a lexical string compare would order
    ``"10"`` before ``"2"``. A non-numeric or absent value is treated as
    "no newer signal" and silently ignored so a future non-integer scheme
    can't crash an older integration.
    """
    try:
        payload_version = int(dag_result.schema_version or _SUPPORTED_DAG_SCHEMA_VERSION)
        supported_version = int(_SUPPORTED_DAG_SCHEMA_VERSION)
    except (TypeError, ValueError):
        return
    if payload_version > supported_version:
        _log.warning(
            "rocky dag schema_version=%s is newer than the version this "
            "dagster-rocky build was generated against (%s). The asset graph "
            "was built tolerantly and may not reflect newer graph-export "
            "fields — upgrade dagster-rocky to match the rocky binary to pick "
            "them up.",
            dag_result.schema_version,
            _SUPPORTED_DAG_SCHEMA_VERSION,
        )


# ---------------------------------------------------------------------------
# State loading
# ---------------------------------------------------------------------------


def _load_state(
    state_path: Path,
) -> tuple[DiscoverResult, CompileResult | None, OptimizeResult | None]:
    """Read the on-disk state file.

    Expected format::

        {"discover": {...}, "compile": {...}, "optimize": {...}}

    The ``compile`` and ``optimize`` slots are optional. Returns ``None``
    for missing slots so callers can handle each independently.
    """
    raw = json.loads(state_path.read_text(encoding="utf-8"))

    discover = DiscoverResult.model_validate(raw["discover"])
    compile_data = raw.get("compile")
    compile_result = (
        CompileResult.model_validate(compile_data) if compile_data is not None else None
    )
    optimize_data = raw.get("optimize")
    optimize_result = (
        OptimizeResult.model_validate(optimize_data) if optimize_data is not None else None
    )
    return discover, compile_result, optimize_result


def _merge_optimize_metadata(
    groups: list[_GroupBuild],
    optimize_meta: dict[dg.AssetKey, dict[str, dg.MetadataValue]],
) -> None:
    """Merge per-key optimize metadata into the AssetSpecs of the given groups.

    Mutates the specs in place by replacing them with new specs that have
    the optimize metadata merged into ``AssetSpec.metadata``. ``AssetSpec``
    is immutable, so we use ``dataclasses.replace``-style ``replace_attributes``.
    Specs without a matching entry in ``optimize_meta`` are left unchanged.
    """
    for group in groups:
        new_specs: list[dg.AssetSpec] = []
        for spec in group.specs:
            extra = optimize_meta.get(spec.key)
            if extra is None:
                new_specs.append(spec)
                continue
            merged = dict(spec.metadata or {})
            merged.update(extra)
            new_specs.append(spec.replace_attributes(metadata=merged))
        group.specs = new_specs


# ---------------------------------------------------------------------------
# Group / spec construction
# ---------------------------------------------------------------------------


def _build_filter(source: SourceInfo) -> str:
    """Build a ``key=value`` filter string from the first scalar component."""
    for k, v in source.components.items():
        if isinstance(v, str):
            return f"{k}={v}"
    return ""


def _native_rocky_key(source: SourceInfo, table_name: str) -> tuple[str, ...]:
    """Mirror the asset key Rocky's CLI emits in run output.

    Rocky uses ``[source_type, *components, table]``. The translator may
    remap that to a different Dagster ``AssetKey``, in which case we need
    the original tuple to look up the remapped key on the way back in.
    """
    parts: list[str] = [source.source_type]
    for v in source.components.values():
        if isinstance(v, list):
            parts.extend(v)
        else:
            parts.append(str(v))
    parts.append(table_name)
    return tuple(parts)


def _build_group_contexts(
    discover: DiscoverResult,
    translator: RockyDagsterTranslator,
    model_policies: dict[str, dg.FreshnessPolicy] | None = None,
    *,
    translation: TranslationFn[RockyTableProps] | None = None,
) -> list[_GroupBuild]:
    """Walk the discover output and accumulate one ``_GroupBuild`` per group.

    Args:
        discover: The discover result to walk.
        translator: Translator for asset key / group / tag derivation.
        model_policies: Optional per-model freshness policies indexed by
            model name. When a source table's name matches a model name
            in this map, the per-model policy wins over the pipeline-level
            ``[checks.freshness]`` default. ``None`` means the default
            applies to every asset.
        translation: Optional YAML-level translation function. Applied after
            the translator builds the base spec.
    """
    groups: dict[str, _GroupBuild] = defaultdict(lambda: _GroupBuild(name=""))
    default_policy = freshness_policy_from_checks(discover.checks)
    model_policies = model_policies or {}

    for source in discover.sources:
        group_name = translator.get_group_name(source)
        group = groups[group_name]
        if not group.name:
            group.name = group_name
            group.filter = _build_filter(source)
        group.source_ids.add(source.id)

        # Track AssetKeys already accumulated for this group so a duplicate
        # ``(source, table)`` pair from ``rocky discover`` (or two distinct
        # tables that happen to translate to the same key) doesn't smuggle
        # the same spec — and therefore the same set of check specs — into
        # the build twice. ``@multi_asset(check_specs=...)`` rejects
        # duplicate ``(asset_key, name)`` tuples with
        # ``DagsterInvalidDefinitionError``, which would otherwise drop
        # *every* Rocky-derived asset from the user's graph for one bad
        # discover record. Drop the duplicate, log a warning naming the
        # offending key + source id so it's traceable, and keep building.
        seen_keys: set[dg.AssetKey] = {spec.key for spec in group.specs}

        for table in source.tables:
            # Per-model freshness wins over pipeline-level when the source
            # table name matches a compiled model name. This makes
            # `models/<table>.toml [freshness]` overrides the default for
            # that one asset.
            policy = model_policies.get(table.name, default_policy)
            spec = _build_asset_spec(
                source,
                table,
                translator,
                policy,
                translation=translation,
            )
            if spec.key in seen_keys:
                _log.warning(
                    "Dropping duplicate Rocky asset spec for key %s "
                    "(source id=%s, table=%s) — `rocky discover` returned "
                    "the same (asset_key, table) twice in this group; the "
                    "first occurrence wins.",
                    spec.key.to_user_string(),
                    source.id,
                    table.name,
                )
                continue
            seen_keys.add(spec.key)
            group.specs.append(spec)
            group.key_to_source_id[spec.key] = source.id
            group.rocky_key_to_dagster_key[_native_rocky_key(source, table.name)] = spec.key

    return list(groups.values())


# ---------------------------------------------------------------------------
# Tenant-as-partition collapse
# ---------------------------------------------------------------------------

#: Per-tenant metadata keys that are meaningless on a collapsed (client-
#: agnostic) spec — they describe one arbitrary member source, not the
#: union. Stripped from the collapsed spec so the asset never advertises a
#: single tenant's id / sync time / row count as if it were the whole.
_PER_TENANT_METADATA_KEYS: frozenset[str] = frozenset(
    {
        "source_id",
        "last_sync_at",
        "row_count",
        "dagster-rocky/source_id",
    }
)


def _union_member_tables(members: list[SourceInfo]) -> list[TableInfo]:
    """Union the tables across all members of a collapsed group, by name.

    A collapsed spec must cover every table any tenant has: if
    tenant A has a table tenant B lacks, the table still gets an asset; the
    partition for a tenant missing it simply no-ops at ``rocky run`` time.
    First occurrence of each name wins (stable order by first appearance).
    """
    seen: set[str] = set()
    tables: list[TableInfo] = []
    for member in members:
        for table in member.tables:
            if table.name not in seen:
                seen.add(table.name)
                tables.append(table)
    return tables


def _unique_collapsed_group_name(representative: SourceInfo, used: set[str]) -> str:
    """Return a unique, op-name-safe stem for a collapsed group.

    Built from ``source_type`` + every (non-tenant) component value — i.e.
    the collapsed asset-key prefix — so it is 1:1 with the group key, unlike
    ``get_group_name`` (only the first string component), which collides
    across groups that share that component and crashes the implicit
    ``__ASSET_JOB`` on duplicate op names.

    Each part is sanitised to ``[A-Za-z0-9_]`` (the valid op-name charset)
    and ``used`` is keyed on the *sanitised* result — so two raw stems that
    differ only in characters sanitisation collapses (``a-b`` vs ``a.b``)
    still get distinct op names instead of silently re-colliding after
    ``_safe_asset_name``. Deterministic: dict order of ``components`` is
    stable, so the same discover state yields the same name (no asset churn
    across reloads).
    """
    parts = [representative.source_type]
    for value in representative.components.values():
        parts.append("__".join(value) if isinstance(value, list) else str(value))
    base = re.sub(r"[^A-Za-z0-9_]", "_", "_".join(parts))
    name = base
    suffix = 2
    while name in used:
        name = f"{base}_{suffix}"
        suffix += 1
    used.add(name)
    return name


def _neutralize_tenant_metadata(spec: dg.AssetSpec) -> dg.AssetSpec:
    """Drop per-tenant metadata keys from a collapsed spec.

    The spec is built from one representative member, so ``source_id`` /
    ``last_sync_at`` / ``row_count`` reflect that single tenant. Removing
    them prevents the collapsed asset from advertising one tenant's values
    as the whole. ``source_type`` (shared across tenants) is retained.
    """
    if not spec.metadata:
        return spec
    cleaned = {k: v for k, v in spec.metadata.items() if k not in _PER_TENANT_METADATA_KEYS}
    if len(cleaned) == len(spec.metadata):
        return spec
    return spec.replace_attributes(metadata=cleaned)


def _build_collapsed_group_contexts(
    discover: DiscoverResult,
    translator: RockyDagsterTranslator,
    tenant: TenantConfig,
    partitions_def: dg.PartitionsDefinition,
    model_policies: dict[str, dg.FreshnessPolicy] | None = None,
    *,
    translation: TranslationFn[RockyTableProps] | None = None,
) -> list[_GroupBuild]:
    """Collapse sources differing only by the tenant component.

    Groups discovered sources by *every component except* the tenant axis,
    and emits **one partitioned spec per ``(non-tenant components, table)``**
    instead of one spec per ``(tenant, …, table)``. The tenant value
    becomes a Dagster partition key (on ``partitions_def``); execution
    routes it back to ``--filter {component}={value}`` via
    :attr:`_GroupBuild.partition_key_to_filter_value`.

    Distinct from :func:`_build_group_contexts` on purpose: that path's
    per-source ``seen_keys`` de-dup would treat the intended N-sources →
    1-key collapse as N−1 "duplicate discover records" and warn/drop them.

    Sources that lack the tenant component, or whose tenant value is not a
    scalar string, are skipped (logged) — they cannot be placed on the
    tenant partition axis.
    """
    model_policies = model_policies or {}
    default_policy = freshness_policy_from_checks(discover.checks)

    # Group by (source_type, non-tenant components). source_type MUST be in
    # the key: the collapsed asset key is [source_type, *non_tenant, table],
    # so two sources that share components but differ in source_type are
    # genuinely distinct assets and must not collapse together. Sorted items
    # make the key deterministic regardless of dict ordering.
    grouped: dict[tuple[str, tuple[tuple[str, str | tuple[str, ...]], ...]], list[SourceInfo]] = (
        defaultdict(list)
    )
    for source in discover.sources:
        tenant_value = source.components.get(tenant.component)
        if not isinstance(tenant_value, str):
            _log.warning(
                "Tenant collapse: skipping source id=%s — tenant component %r is %s "
                "(expected a scalar string).",
                source.id,
                tenant.component,
                "missing" if tenant_value is None else "list-valued",
            )
            continue
        non_tenant = {k: v for k, v in source.components.items() if k != tenant.component}
        component_key = tuple(
            sorted((k, tuple(v) if isinstance(v, list) else v) for k, v in non_tenant.items())
        )
        grouped[(source.source_type, component_key)].append(source)

    # Op names must be unique across the location: the implicit __ASSET_JOB
    # rejects two ops with the same name. The default path keys groups *by*
    # get_group_name (unique by construction), but the collapse keys by the
    # full (source_type, non-tenant) tuple — get_group_name (first string
    # component) is NOT unique across those, so derive a name from the whole
    # group key and disambiguate defensively.
    used_names: set[str] = set()
    groups: list[_GroupBuild] = []
    for members in grouped.values():
        representative = strip_tenant_component(members[0], tenant.component)
        group = _GroupBuild(name=_unique_collapsed_group_name(representative, used_names))
        group.partitions_def = partitions_def
        group.tenant_component = tenant.component
        group.source_ids = {m.id for m in members}
        group.scope_runs_to_selection = tenant.scope_runs_to_selection

        # Single chokepoint for the tenant key: translator.get_partition_key
        # (default None → raw component value). Map each key back to the raw
        # component value so --filter targets the real per-tenant catalog
        # even if a custom hook canonicalises the key.
        for member in members:
            raw_value = member.components[tenant.component]
            assert isinstance(raw_value, str)  # guarded above
            override = translator.get_partition_key(member)
            partition_key = raw_value if override is None else override
            existing = group.partition_key_to_filter_value.get(partition_key)
            if existing is not None and existing != raw_value:
                # A custom get_partition_key folded two distinct catalogs onto
                # one key — the second would silently shadow the first and make
                # its catalog unreachable. Surface it instead of dropping data.
                _log.warning(
                    "Tenant collapse: partition key %r maps to multiple catalog "
                    "values (%r and %r); get_partition_key must be 1:1 with the "
                    "tenant component. Keeping %r.",
                    partition_key,
                    existing,
                    raw_value,
                    existing,
                )
                continue
            group.partition_key_to_filter_value[partition_key] = raw_value

        seen_keys: set[dg.AssetKey] = set()
        spec_key_by_table: dict[str, dg.AssetKey] = {}
        for table in _union_member_tables(members):
            policy = model_policies.get(table.name, default_policy)
            spec = _build_asset_spec(
                representative,
                table,
                translator,
                policy,
                translation=translation,
            )
            spec = _neutralize_tenant_metadata(spec)
            spec = spec.replace_attributes(partitions_def=partitions_def)
            if spec.key in seen_keys:
                # Two non-tenant tables collapsing to the same key — keep
                # the first, as the non-collapsed path does.
                _log.warning(
                    "Tenant collapse: dropping duplicate collapsed key %s (table=%s).",
                    spec.key.to_user_string(),
                    table.name,
                )
                continue
            seen_keys.add(spec.key)
            group.specs.append(spec)
            spec_key_by_table[table.name] = spec.key

        # Run-time fallback for a tenant the sensor added after the last state
        # refresh (absent from the with-tenant map below): table-name leaf →
        # collapsed key. Unique per table within a group, so unambiguous.
        group.collapsed_key_by_table = dict(spec_key_by_table)

        # Map every member's WITH-tenant native key back to the collapsed
        # spec key. The engine runs the *real* (un-collapsed) source under
        # `rocky run --filter {component}={tenant}`, so its materialization
        # keys always carry the tenant component
        # (``[source_type, *components-incl-tenant, table]``). _emit_results
        # remaps those engine keys via this map — registering the stripped
        # representative key alone would miss every per-tenant
        # materialization and silently drop it. One entry per (member,
        # table) → the shared collapsed spec key; at run time only the
        # active partition's keys are emitted.
        for member in members:
            # Re-derive this member's partition key exactly as the
            # partition_key_to_filter_value loop above does (translator
            # override, else the raw component value) so the selection map is
            # keyed by the SAME partition key the run later sees in
            # ``context.partition_key``.
            raw_value = member.components[tenant.component]
            assert isinstance(raw_value, str)  # guarded above
            override = translator.get_partition_key(member)
            member_partition_key = raw_value if override is None else override
            for member_table in member.tables:
                spec_key = spec_key_by_table.get(member_table.name)
                if spec_key is not None:
                    group.rocky_key_to_dagster_key[_native_rocky_key(member, member_table.name)] = (
                        spec_key
                    )
                    # {collapsed key → this tenant's source id} so a
                    # host-selected connector subset can scope the run via a
                    # tenant-correct ``id=`` filter (the collapsed key alone
                    # is tenant-agnostic and would lose the active tenant).
                    group.partition_key_to_selection_source_ids.setdefault(
                        member_partition_key, {}
                    )[spec_key] = member.id
        groups.append(group)

    return groups


def _coalesce_collapsed_groups(
    groups: list[_GroupBuild],
    *,
    name: str,
) -> list[_GroupBuild]:
    """Merge every tenant-collapsed group of a location into ONE ``_GroupBuild``.

    :func:`_build_collapsed_group_contexts` keys groups by
    ``(source_type, non-tenant components)``, so a tenant with several
    connectors yields several groups — and, left as-is, several Dagster
    ``multi_asset`` ops. Each op derives the *same* tenant ``--filter``
    (:func:`_tenant_partition_filters` is group-agnostic) and runs the
    byte-identical ``rocky run --filter {tenant}={value}`` over the whole
    tenant, then filters the result down to its own keys. That is doubly
    wrong against the engine's single-writer state store:

    * **Lock contention** — every op opens ``.rocky-state.redb`` for the
      watermark write (and the idempotency claim, if keyed); the store takes an
      exclusive advisory lock and *fails fast* (``StateError::LockHeldByOther``),
      so concurrent ops in one run collide rather than serialize.
    * **Redundant work** — N ops re-run the identical full-tenant command, an
      N× wall-clock and engine-work regression.

    Collapsing them into one op issues exactly one ``rocky run`` per
    ``(run, partition)`` and demuxes its results across all the tenant's
    collapsed keys via the merged ``rocky_key_to_dagster_key``. Every
    collapsed group already shares the tenant ``DynamicPartitionsDefinition``,
    so the union is a single partitioned op — the natural shape for
    "one run materialises one tenant".

    The merge is collision-aware:

    * **specs / native-key map** — unioned; a duplicate collapsed spec key or
      native key (only reachable when two groups' component *values* coincide)
      keeps the first and warns, mirroring :func:`_build_group_contexts`.
    * **collapsed_key_by_table** (the new-tenant table-leaf fallback) — table
      names are NOT unique across connectors, so any name mapping to more than
      one collapsed key is *ambiguous* and is dropped from the merged fallback
      (with a warning). The exact ``rocky_key_to_dagster_key`` lookup still
      resolves every *known* tenant; only a tenant onboarded after the last
      state refresh AND carrying a cross-connector duplicate table name loses
      the fallback — and is then dropped by :func:`_emit_results` rather than
      misattributed, the same fail-safe-over-guess stance as
      :func:`_build_table_resolver`.

    Returns ``[]`` for an empty input and ``[merged]`` otherwise (always one
    op on the collapse path, so the op name stays stable as connectors come
    and go).
    """
    if not groups:
        return []

    merged = _GroupBuild(name=name)
    merged.partitions_def = groups[0].partitions_def
    merged.tenant_component = groups[0].tenant_component
    merged.scope_runs_to_selection = groups[0].scope_runs_to_selection

    spec_keys: set[dg.AssetKey] = set()
    # table name → its single collapsed key, or None once a second distinct key
    # is seen (ambiguous across connectors → excluded from the fallback).
    table_to_key: dict[str, dg.AssetKey | None] = {}

    for group in groups:
        merged.source_ids |= group.source_ids

        # Union the per-partition selection map. Each group is a distinct
        # connector (keyed by its non-tenant components), so within a given
        # partition the groups' collapsed keys are disjoint — there is no real
        # (partition_key, key) collision. ``setdefault`` keeps the first
        # defensively, matching the spec / native-key merges below.
        for pkey, key_source_ids in group.partition_key_to_selection_source_ids.items():
            dest = merged.partition_key_to_selection_source_ids.setdefault(pkey, {})
            for spec_key, source_id in key_source_ids.items():
                dest.setdefault(spec_key, source_id)

        for spec in group.specs:
            if spec.key in spec_keys:
                _log.warning(
                    "Tenant coalesce: dropping duplicate collapsed spec %s across "
                    "connectors; the first occurrence wins.",
                    spec.key.to_user_string(),
                )
                continue
            spec_keys.add(spec.key)
            merged.specs.append(spec)

        for asset_key, source_id in group.key_to_source_id.items():
            merged.key_to_source_id.setdefault(asset_key, source_id)

        for native_key, dagster_key in group.rocky_key_to_dagster_key.items():
            existing = merged.rocky_key_to_dagster_key.get(native_key)
            if existing is not None and existing != dagster_key:
                _log.warning(
                    "Tenant coalesce: native key %s maps to multiple collapsed keys "
                    "across connectors (%s, %s); keeping the first.",
                    native_key,
                    existing.to_user_string(),
                    dagster_key.to_user_string(),
                )
                continue
            merged.rocky_key_to_dagster_key[native_key] = dagster_key

        for partition_key, filter_value in group.partition_key_to_filter_value.items():
            existing_value = merged.partition_key_to_filter_value.get(partition_key)
            if existing_value is not None and existing_value != filter_value:
                _log.warning(
                    "Tenant coalesce: partition key %r maps to multiple filter values "
                    "across connectors (%r, %r); keeping the first.",
                    partition_key,
                    existing_value,
                    filter_value,
                )
                continue
            merged.partition_key_to_filter_value[partition_key] = filter_value

        for table_name, collapsed_key in group.collapsed_key_by_table.items():
            if table_name not in table_to_key:
                table_to_key[table_name] = collapsed_key
            elif table_to_key[table_name] != collapsed_key:
                table_to_key[table_name] = None  # ambiguous across connectors

    merged.collapsed_key_by_table = {t: k for t, k in table_to_key.items() if k is not None}
    ambiguous = sorted(t for t, k in table_to_key.items() if k is None)
    if ambiguous:
        _log.warning(
            "Tenant coalesce: table name(s) %s map to more than one collapsed key "
            "across connectors; excluded from the new-tenant table-leaf fallback. "
            "Known tenants resolve via the exact native-key map; a tenant onboarded "
            "after the last state refresh carrying one of these table names will be "
            "dropped by _emit_results rather than misattributed. Refresh discover "
            "state to register it.",
            ambiguous,
        )

    return [merged]


def _build_asset_spec(
    source: SourceInfo,
    table: TableInfo,
    translator: RockyDagsterTranslator,
    freshness_policy: dg.FreshnessPolicy | None,
    *,
    translation: TranslationFn[RockyTableProps] | None = None,
) -> dg.AssetSpec:
    """Build a single ``AssetSpec`` for one Rocky table."""
    key = translator.get_asset_key(source, table)
    deps = translator.get_asset_deps(source, table)
    metadata = {
        **translator.get_metadata(source, table),
        **RockyMetadataSet(source_id=source.id, source_type=source.source_type),
    }
    # Declare upstream deps for lineage visibility in the UI. This does NOT
    # block Rocky execution on upstream materialization — execution ordering
    # is controlled by automation policies, not deps.
    if deps:
        metadata["rocky/upstream_keys"] = dg.MetadataValue.text(", ".join(str(d) for d in deps))

    spec = dg.AssetSpec(
        key=key,
        group_name=translator.get_group_name(source),
        tags=translator.get_tags(source, table),
        metadata=metadata,
        deps=deps or None,
        kinds={"rocky", source.source_type},
        freshness_policy=freshness_policy,
    )

    if translation is not None:
        props = RockyTableProps(
            source_id=source.id,
            source_type=source.source_type,
            group_name=translator.get_group_name(source),
            table_name=table.name,
            row_count=table.row_count,
        )
        spec = translation(spec, props)

    return spec


#: Prefix of the engine's cross-source-overlap check name
#: (``cross_source_overlap:{source_type}.{table}``, built by
#: ``rocky_core::checks::cross_source_overlap_name``). Read ONLY to decide
#: which assets a group-check spec targets — the spec name itself always comes
#: verbatim from the discover projection. See
#: :func:`_group_check_targets_source_types`.
_OVERLAP_CHECK_PREFIX: str = "cross_source_overlap"


def _group_check_targets_source_types(name: str, source_types: set[str]) -> bool:
    """Does this group-check name apply to an asset with these Rocky source types?

    ``discover.checks.configured_checks`` is keyed by TABLE name only, so the
    candidate name ``cross_source_overlap:duckdb.orders`` is projected under
    ``orders`` and would otherwise be declared on *every* asset whose table is
    ``orders`` — including a ``postgres.orders`` that is not in that sibling
    group and can never receive the verdict.

    Fail OPEN: a name whose shape this does not recognise (a future group-check
    kind, a renamed prefix) returns ``True``, so the spec is declared on every
    same-named asset — noisier, but never a silently undeclared check whose
    result is then dropped. Same for an asset with no known source type.
    """
    kind, sep, rest = name.partition(":")
    if kind != _OVERLAP_CHECK_PREFIX or not sep or not source_types:
        return True
    return any(rest.startswith(f"{source_type}.") for source_type in source_types)


def _build_check_specs(
    groups: list[_GroupBuild],
    contract_rules_by_model: dict[str, ContractRules] | None = None,
    *,
    declare_freshness: bool,
    surface_compliance: bool = False,
    configured_checks_by_model: dict[str, list[str]] | None = None,
    group_check_names: set[str] | None = None,
    partitions_def: dg.PartitionsDefinition | None = None,
) -> list[dg.AssetCheckSpec]:
    """Pre-declare check specs for every asset in every group.

    Emits the ``DEFAULT_CHECK_NAMES`` per asset (row_count, column_match,
    freshness, row_count_anomaly), minus ``freshness`` when
    ``declare_freshness`` is ``False``.

    ``declare_freshness`` is required — there is no default — because the
    wrong answer is silent. The engine emits a ``freshness`` result only when
    the pipeline declares ``[checks.freshness]``; pass
    :func:`~.freshness.freshness_is_configured` of the discover projection.
    Declared-but-never-produced made :func:`_emit_placeholder_checks` report
    ``passed=True`` on every materialized table (#1645). The other two
    switchable defaults (``row_count`` / ``column_match``) cannot be gated the
    same way yet: ``ChecksConfigOutput`` exposes no toggle for them, so Dagster
    has no way to know they were switched off.

    When ``contract_rules_by_model`` is provided, additionally emits one
    AssetCheckSpec per declared contract rule kind for assets whose
    table name matches a key in the map. The contract specs are gated
    on the presence of the matching rule kind in the contract file
    (e.g. a contract with only `[[columns]]` constraints does NOT get a
    `contract_required_columns` spec).

    ``group_check_names`` names the subset of ``configured_checks_by_model``
    the engine evaluates once per sibling GROUP (the ``candidate`` names in
    the discover projection — today only ``cross_source_overlap``). Those
    specs are stamped with :data:`GROUP_CHECK_METADATA_KEY`, and are declared
    only on assets whose Rocky source type the name targets: the projection is
    keyed by TABLE name alone, so ``cross_source_overlap:duckdb.orders`` would
    otherwise also land on a ``postgres.orders`` asset that is not in that
    sibling group. The spec NAME still comes verbatim from discover; only the
    targeting reads the name, and a name whose shape it does not recognise is
    declared on every same-named asset (fail open to the prior behaviour)
    rather than dropped.

    When ``surface_compliance`` is ``True``, additionally pre-declares a
    ``compliance_exception`` :class:`dg.AssetCheckSpec` per asset so the
    UI surfaces it before any run — matches the ``row_count_anomaly``
    pattern (check exists even if the current run produces no exceptions,
    in which case :func:`_emit_placeholder_checks` emits a passing
    placeholder).

    When ``partitions_def`` is provided, every emitted check spec is
    partitioned by it. This is the tenant-as-partition path: with the
    collapsed asset's tenant ``DynamicPartitionsDefinition`` attached, each
    check *evaluation* is recorded against its tenant partition, so the
    per-partition execution **history** (``get_asset_check_execution_history``
    with a partition filter) retains a distinct verdict per tenant rather
    than the unpartitioned shared ``(asset_key, check_name)`` row.

    Caveat (Dagster 1.13.x): ``AssetCheckSpec(partitions_def=...)`` is a
    **preview** API, and the *latest/summary* status that drives the UI
    check badge (``AssetCheckSummaryRecord``) is still last-writer-wins
    across partitions — only the raw history is per-partition. In-run
    blocking-check gating is unaffected (it reads the yielded result, not
    storage). Must equal the collapsed asset's ``partitions_def`` (Dagster
    enforces the match). Defaults to ``None`` — the unpartitioned,
    byte-identical-to-prior path.
    """
    contract_rules_by_model = contract_rules_by_model or {}
    specs: list[dg.AssetCheckSpec] = []
    # Belt-and-suspenders dedupe: ``_build_group_contexts`` already drops
    # duplicate ``AssetSpec``s within a group, but a future code path
    # (custom ``translation``, derived-model surfaces, or a caller that
    # builds ``_GroupBuild`` directly) could still hand us a
    # ``group.specs`` list with the same key twice. ``@multi_asset``
    # raises ``DagsterInvalidDefinitionError`` on duplicate
    # ``(asset_key, name)`` check spec tuples — which would tear down
    # every Rocky-derived asset for one bad input — so filter as we
    # build.
    seen: set[tuple[dg.AssetKey, str]] = set()

    def _add(spec: dg.AssetCheckSpec) -> None:
        marker = (spec.asset_key, spec.name)
        if marker in seen:
            _log.warning(
                "Dropping duplicate Rocky asset check spec %s on %s — "
                "upstream produced the same (asset_key, name) twice; "
                "the first occurrence wins.",
                spec.name,
                spec.asset_key.to_user_string(),
            )
            return
        seen.add(marker)
        specs.append(spec)

    group_check_names = group_check_names or set()

    for group in groups:
        # Rocky source type(s) behind each asset key — ``_native_rocky_key``
        # puts the source type first, and a tenant-collapsed key can fold
        # several native keys (hence a set) onto one asset.
        source_types_by_key: dict[dg.AssetKey, set[str]] = defaultdict(set)
        for native_key, dagster_key in group.rocky_key_to_dagster_key.items():
            if native_key:
                source_types_by_key[dagster_key].add(native_key[0])

        for spec in group.specs:
            # Default checks (4 per asset, 3 without a freshness config)
            for check_name in DEFAULT_CHECK_NAMES:
                if check_name == FRESHNESS_CHECK_NAME and not declare_freshness:
                    continue
                _add(
                    dg.AssetCheckSpec(
                        name=check_name, asset=spec.key, partitions_def=partitions_def
                    )
                )

            # Governance compliance check (Wave B, opt-in)
            if surface_compliance:
                _add(
                    dg.AssetCheckSpec(
                        name=COMPLIANCE_CHECK_NAME, asset=spec.key, partitions_def=partitions_def
                    )
                )

            # Contract checks (per declared rule kind, when matched)
            table_name = spec.key.path[-1]
            rules = contract_rules_by_model.get(table_name)
            if rules is not None:
                for contract_spec in contract_check_specs_for_model(
                    spec.key, rules, partitions_def=partitions_def
                ):
                    _add(contract_spec)

            # Configured non-default checks (opt-in via surface_configured_checks).
            # Names come VERBATIM from the engine's discover projection so the
            # spec name byte-matches the CheckResult.name the engine emits.
            configured_names = (configured_checks_by_model or {}).get(table_name)
            if configured_names:
                targeted = [
                    name
                    for name in configured_names
                    if name not in group_check_names
                    or _group_check_targets_source_types(
                        name, source_types_by_key.get(spec.key, set())
                    )
                ]
                for configured_spec in configured_check_specs_for_model(
                    spec.key,
                    targeted,
                    partitions_def=partitions_def,
                    group_check_names=group_check_names,
                ):
                    _add(configured_spec)

    return specs


# ---------------------------------------------------------------------------
# Asset factory
# ---------------------------------------------------------------------------


def _safe_asset_name(group_name: str) -> str:
    return group_name.replace("-", "_").replace(".", "_")


def _first_source_filter(discover: DiscoverResult) -> str:
    """Return a sentinel filter suitable for ``rocky run`` model-only execution.

    ``rocky run`` requires a ``--filter`` argument. Derived-model
    materialization wants to run models without (necessarily) refreshing
    a specific source. Picking the first scalar component of the first
    discovered source produces a filter that matches at least one
    source's replication phase, so the source-replication phase isn't
    a no-op error. The resulting source materializations are dropped by
    ``_emit_results`` because they're not in the multi-asset's
    ``selected_keys``.

    Returns ``"_dagster_models_only=__none__"`` if no source is
    discovered — that filter matches nothing, so the source-replication
    phase is a no-op (the model execution phase still runs).
    """
    for source in discover.sources:
        for k, v in source.components.items():
            if isinstance(v, str):
                return f"{k}={v}"
    return "_dagster_models_only=__none__"


def _make_derived_model_asset(
    *,
    group: ModelGroup,
    rocky: RockyResource,
    models_dir: str,
    fallback_filter: str,
    compile_state: _CompileState,
    op_tags: dict[str, str] | None = None,
) -> dg.AssetsDefinition:
    """Build a multi-asset that runs every derived model in a partition shape group.

    All specs in the group share one ``PartitionsDefinition`` (or none).
    The multi-asset uses ``can_subset=False`` because Rocky's ``rocky run``
    has no per-model filter today — selecting any subset of the group's
    assets materializes the whole group. When the engine adds
    ``rocky run --model <name>``, this can be flipped to ``can_subset=True``
    with a per-model filter pass.

    Materialization invokes ``rocky run --filter <fallback>
    --models <dir> --all``. The ``--filter`` is a sentinel pointing at
    the first discovered source so the engine accepts the command;
    source-replication MaterializeResult events for that source are
    dropped naturally because the multi-asset only DECLARES derived-model
    AssetSpecs.

    Partition flags (``--partition`` / ``--from`` / ``--to``) are
    threaded from ``context.partition_key`` / ``context.partition_key_range``
    when the group is partitioned.
    """
    asset_name = f"rocky_{_safe_asset_name(group.name)}"

    @dg.multi_asset(
        name=asset_name,
        specs=group.specs,
        can_subset=False,
        partitions_def=group.partitions_def,
        op_tags=op_tags,
    )
    def _asset(context):
        _log_compile_diagnostics(context, compile_state)

        partition_kwargs: dict[str, object] = {}
        if group.partitions_def is not None:
            if context.has_partition_key_range:
                key_range = context.partition_key_range
                partition_kwargs["partition_from"] = key_range.start
                partition_kwargs["partition_to"] = key_range.end
            elif context.has_partition_key:
                partition_kwargs["partition"] = context.partition_key

        context.log.info(
            f"Executing rocky run --models {models_dir} --all "
            f"(filter={fallback_filter!r}, partition_kwargs={partition_kwargs})"
        )
        result = rocky.run(
            filter=fallback_filter,
            run_models=True,
            **partition_kwargs,  # type: ignore[arg-type]
        )
        context.log.info(
            f"Rocky completed: {result.tables_copied} copied, "
            f"{result.tables_failed} failed in {result.duration_ms}ms"
        )
        _log_run_diagnostics(context, result)

        # Yield MaterializeResult only for the model assets in this group.
        # The selected_keys are all of group.specs (can_subset=False).
        selected_keys = {spec.key for spec in group.specs}
        yield from _emit_derived_model_results(
            result=result,
            selected_keys=selected_keys,
            key_by_model_name=_model_name_to_key(group.specs),
        )

    return _asset


def _model_name_to_key(specs: list[dg.AssetSpec]) -> dict[str, dg.AssetKey]:
    """Map each derived-model spec's Rocky model name to its Dagster asset key.

    The authoritative name source is the ``rocky/model_name`` tag the stock
    translator stamps on every derived-model spec (second pass, so it wins any
    collision). The key's last path segment — the target table, which usually
    equals the model name — is kept as a fallback so name-based lookups still
    resolve under a custom translator that drops the tag.
    """
    key_by_name: dict[str, dg.AssetKey] = {}
    for spec in specs:
        key_by_name.setdefault(spec.key.path[-1], spec.key)
    for spec in specs:
        tag_name = (spec.tags or {}).get("rocky/model_name")
        if tag_name:
            key_by_name[tag_name] = spec.key
    return key_by_name


def _contained_models_failure(contained: list[ContainedModel]) -> dg.Failure:
    """Build the loud failure for model(s) this op ran that containment withheld.

    A contained model was **not built** — its upstream failed and
    ``[resilience] contain_failures`` withheld it. Failing the op with the
    blast-radius reason (``blocked_by`` / ``unblock_hint``) surfaces *why* in
    the run viewer, instead of Dagster's generic "did not yield expected
    outputs" error for the unyielded output.
    """
    lines: list[str] = []
    blocked_by: list[str] = []
    for entry in contained:
        blocked = ", ".join(entry.blocked_by) or "an upstream failure"
        line = (
            f"Model '{entry.model}' was not built: withheld by failure "
            f"containment (blocked by {blocked})."
        )
        if entry.unblock_hint:
            line = f"{line} {entry.unblock_hint}"
        lines.append(line)
        for upstream in entry.blocked_by:
            if upstream not in blocked_by:
                blocked_by.append(upstream)
    return dg.Failure(
        description="\n".join(lines),
        metadata={
            "rocky/contained": dg.MetadataValue.bool(True),
            "rocky/blocked_by": dg.MetadataValue.text(", ".join(blocked_by)),
        },
    )


def _emit_derived_model_results(
    *,
    result: RunResult,
    selected_keys: set[dg.AssetKey],
    key_by_model_name: Mapping[str, dg.AssetKey] | None = None,
) -> Iterator[dg.MaterializeResult]:
    """Yield ``MaterializeResult`` for the derived-model assets in ``selected_keys``.

    Walks ``result.materializations`` and emits one MaterializeResult per
    materialization whose remapped asset key is in ``selected_keys``.
    Source-replication materializations (which Rocky also emits when the
    fallback filter matches a source) are dropped silently.

    When the run withheld one of this op's models via failure containment
    (``result.contained``, resolved through ``key_by_model_name``), a
    :class:`dg.Failure` naming the model, its ``blocked_by`` upstream(s) and
    the ``unblock_hint`` is raised **after** the loop — so sibling models'
    materializations are recorded first and the containment reason reaches the
    run viewer instead of the generic unyielded-output error.
    """
    for mat in result.materializations:
        # Derived-model materializations identify their key directly via
        # mat.asset_key, which is the ``[catalog, schema, table]`` tuple
        # the engine uses internally.
        asset_key = dg.AssetKey(mat.asset_key)
        if asset_key not in selected_keys:
            continue
        metadata: dict[str, dg.MetadataValue] = {
            **RockyMetadataSet(
                strategy=mat.metadata.strategy,
                duration_ms=mat.duration_ms,
                rows_copied=mat.rows_copied,
                watermark=(
                    mat.metadata.watermark.isoformat()
                    if mat.metadata.watermark is not None
                    else None
                ),
                target_table_full_name=mat.metadata.target_table_full_name,
                sql_hash=mat.metadata.sql_hash,
                column_count=mat.metadata.column_count,
                compile_time_ms=mat.metadata.compile_time_ms,
            ),
            "dagster/duration_ms": dg.MetadataValue.int(mat.duration_ms),
        }
        if mat.rows_copied is not None:
            metadata["dagster/row_count"] = dg.MetadataValue.int(mat.rows_copied)
        if mat.partition is not None:
            metadata["rocky/partition_key"] = dg.MetadataValue.text(mat.partition.key)
        yield dg.MaterializeResult(
            asset_key=asset_key,
            metadata=metadata,
        )

    contained_here = [
        entry
        for entry in result.contained
        if (key_by_model_name or {}).get(entry.model) in selected_keys
    ]
    if contained_here:
        raise _contained_models_failure(contained_here)


def _make_rocky_asset(
    *,
    group: _GroupBuild,
    check_specs: list[dg.AssetCheckSpec],
    rocky: RockyResource,
    compile_state: _CompileState,
    contract_rules_by_model: dict[str, ContractRules] | None = None,
    execution_mode: Literal["streaming", "pipes"] = "streaming",
    surface_compliance: bool = False,
    surface_retention_status: bool = False,
    satisfy_empty_outputs: bool = False,
    op_tags: dict[str, str] | None = None,
) -> dg.AssetsDefinition:
    """Create a multi-asset that executes ``rocky run`` for one group.

    Subset-aware: when Dagster selects only some of the group's assets,
    we run ``--filter id=<source_id>`` per selected source instead of the
    full group filter.

    Two execution modes, controlled by ``execution_mode``:

    * ``"streaming"`` — Rocky's JSON output is post-processed by
      :func:`_emit_results` to produce Dagster events.
    * ``"pipes"`` — Rocky emits Dagster events directly over the Pipes
      protocol; the buffered ``_emit_results`` pass is skipped.
      Contract check results remain sourced from compile diagnostics in
      both modes because those are a build-time signal, not a run-time
      signal.

    Governance surfaces (``surface_compliance`` / ``surface_retention_status``):
    both are opt-in and default to ``False``. When on, the asset invokes
    :meth:`RockyResource.compliance` / :meth:`RockyResource.retention_status`
    after the run loop and folds each output through the matching
    observability helper. Emitted in both execution modes because
    governance state lives in the state store, not in the ``rocky run``
    JSON — so Pipes doesn't carry them either.
    """
    contract_rules_by_model = contract_rules_by_model or {}

    @dg.multi_asset(
        name=f"rocky_{_safe_asset_name(group.name)}",
        specs=group.specs,
        check_specs=check_specs,
        can_subset=True,
        partitions_def=group.partitions_def,
        op_tags=op_tags,
    )
    def _asset(context):
        _log_compile_diagnostics(context, compile_state)

        selected_keys = set(context.selected_asset_keys)
        # Tenant-collapsed groups derive their filter from the run's tenant
        # partition key (→ that tenant's own catalog); the default path
        # uses the group / per-source filter.
        if group.partitions_def is not None and group.tenant_component is not None:
            filters = _tenant_partition_filters(group, context, selected_keys)
        else:
            filters = _select_filters(group, selected_keys, context)

        # Governance events (Waves B + C-2, opt-in). Collected first so
        # the compliance check pairs can be passed into ``_emit_results``
        # via ``extra_yielded_checks`` — otherwise the placeholder pass
        # would emit a passing ``compliance_exception`` alongside each
        # real WARN result, triggering Dagster's "output returned
        # multiple times" invariant. Emitted in both execution modes
        # because the compliance / retention-status rollups live in the
        # state store — Pipes carries run events, not governance metadata.
        #
        # Compliance results whose ``(asset_key, check_name)`` is not
        # pre-declared in ``check_specs`` are dropped with a warning —
        # ``compliance_check_results`` may yield against the
        # ``_compliance`` sentinel key (for model names the resolver
        # can't map) or against assets outside the group selection,
        # neither of which can be declared at spec-build time. Same
        # guard as ``_emit_results`` applies to anomaly results.
        declared_check_pairs: set[tuple[dg.AssetKey, str]] = {
            (cs.asset_key, cs.name) for cs in check_specs
        }
        governance_events: list[dg.AssetCheckResult | dg.AssetObservation] = []
        compliance_yielded: set[tuple[dg.AssetKey, str]] = set()
        if surface_compliance or surface_retention_status:
            for event in _emit_governance_events(
                context=context,
                rocky=rocky,
                group=group,
                selected_keys=selected_keys,
                surface_compliance=surface_compliance,
                surface_retention_status=surface_retention_status,
            ):
                if isinstance(event, dg.AssetCheckResult):
                    pair = (event.asset_key, event.check_name)
                    if pair not in declared_check_pairs:
                        context.log.warning(
                            f"compliance result for undeclared asset "
                            f"{event.asset_key.to_user_string()!r} "
                            f"(check {event.check_name!r}) — dropping. "
                            f"This happens when a compliance exception targets "
                            f"a model outside the current group's selection or "
                            f"folds into the {COMPLIANCE_CHECK_NAME} sentinel "
                            f"key. Surface this asset on the component to "
                            f"receive the result."
                        )
                        continue
                    compliance_yielded.add(pair)
                    governance_events.append(event)
                elif isinstance(event, dg.AssetObservation):
                    # Observations are unconstrained by declared specs —
                    # pass through unchanged.
                    governance_events.append(event)

        # Contract check results — sourced from compile diagnostics, not
        # from the run, so they are known before the run and emitted in
        # both modes (Pipes doesn't carry a build-time signal). Each
        # declared contract spec gets exactly one result; specs without
        # a matching contract are skipped.
        #
        # Built BEFORE the run so their ``(asset_key, check_name)`` pairs can
        # prime ``_emit_results``'s dedup set, the same way the compliance
        # results do above. The streaming placeholder pass walks every
        # declared spec — contract specs included — and would otherwise emit
        # a passing "not produced by rocky" placeholder for each contract
        # check, after which Dagster rejects the real result as an output
        # returned twice (#1619). Yielded in each branch BEFORE the
        # quota-breach raise below, so the record survives the retriable
        # failure the same way the materializations do.
        contract_results: list[dg.AssetCheckResult] = []
        if contract_rules_by_model:
            if not compile_state.compiled:
                context.log.warning(
                    "No rocky compile output in the cached state (rocky compile "
                    "failed, or did not run, when the state was written) — "
                    "contract checks will report as not verified"
                )
            contract_results = list(
                _emit_contract_check_results(
                    group=group,
                    selected_keys=selected_keys,
                    compile_state=compile_state,
                    contract_rules_by_model=contract_rules_by_model,
                )
            )
        contract_yielded: set[tuple[dg.AssetKey, str]] = {
            (r.asset_key, r.check_name) for r in contract_results
        }

        if execution_mode == "pipes":
            finished_filters: list[str] = []
            try:
                yield from _run_filters_pipes(
                    context=context,
                    rocky=rocky,
                    filters=filters,
                    group=group,
                    selected_keys=selected_keys,
                    declared_check_pairs=declared_check_pairs,
                    check_specs=check_specs,
                    pre_yielded_checks=compliance_yielded | contract_yielded,
                    instance=context.instance,
                    finished_filters=finished_filters,
                )
            except Exception:
                # A later filter failed after others finished: still report
                # the results this component holds, then fail with that error.
                if finished_filters:
                    yield from governance_events
                    yield from contract_results
                raise
            # In pipes mode, the placeholder pass inside ``_emit_results``
            # doesn't run — but we still need to yield the collected
            # governance events so the surfaces are wired in both modes.
            yield from governance_events
            yield from contract_results
        else:
            results, quota_breach_cooldown, run_error = _run_filters(context, rocky, filters)
            # Nothing finished, so there is nothing to report before failing.
            if run_error is not None and not results:
                raise run_error

            if len(results) > 1:
                context.log.info(
                    f"Total across {len(results)} sources: "
                    f"{sum(r.tables_copied for r in results)} tables in "
                    f"{sum(r.duration_ms for r in results)}ms"
                )

            # Yield governance events first so Dagster sees them before
            # the placeholder pass. ``extra_yielded_checks`` primes
            # ``_emit_results``'s dedup set so the placeholder doesn't
            # double-emit ``compliance_exception`` against the same key.
            yield from governance_events
            yield from _emit_results(
                results=results,
                check_specs=check_specs,
                selected_keys=selected_keys,
                rocky_key_to_dagster_key=group.rocky_key_to_dagster_key,
                extra_yielded_checks=compliance_yielded | contract_yielded,
                collapsed_key_by_table=group.collapsed_key_by_table or None,
                satisfy_empty_outputs=satisfy_empty_outputs,
                instance=context.instance,
                log=context.log,
                run_incomplete=run_error is not None or quota_breach_cooldown is not None,
            )
            yield from contract_results

            # A later filter raised: the finished filters are reported above,
            # so the step now fails with the original error.
            if run_error is not None:
                raise run_error

            # If a filter surfaced the Fivetran-storm signal, raise the
            # retriable failure AFTER yielding materializations from
            # the successful filters so partial progress is preserved
            # in the asset graph and the operator's retry only re-runs
            # what was lost.
            if quota_breach_cooldown is not None:
                raise _quota_breach_failure(quota_breach_cooldown)

    return _asset


def _run_filters_pipes(
    *,
    context: dg.AssetExecutionContext,
    rocky: RockyResource,
    filters: list[str],
    group: _GroupBuild,
    selected_keys: set[dg.AssetKey],
    declared_check_pairs: set[tuple[dg.AssetKey, str]],
    check_specs: Sequence[dg.AssetCheckSpec] = (),
    pre_yielded_checks: AbstractSet[tuple[dg.AssetKey, str]] = frozenset(),
    instance: dg.DagsterInstance | None = None,
    finished_filters: list[str] | None = None,
) -> Iterator[object]:
    """Execute ``rocky run`` for each filter over the Dagster Pipes protocol.

    Invokes :meth:`RockyResource.run_pipes` per filter with the group's
    ``rocky_key_to_dagster_key`` lookup plumbed as ``asset_key_fn`` so the
    engine-native paths in Pipes events resolve to the Dagster keys this
    component declared. ``include_keys`` is plumbed too so events for
    unselected tables are dropped at the reader layer — Rocky runs at
    source granularity even on partial subsets, so without the filter
    the run viewer would show events for tables the user didn't request.

    ``declared_check_pairs`` is the multi-asset's declared
    ``(asset_key, check_name)`` set — the SAME set the compliance path and
    :func:`_emit_results` filter against. It is required, with no default,
    because the wrong answer is silent: an empty default would read as
    "nothing is declared" and drop every check, and a "pass everything
    through" default is exactly the bug. Rocky emits check results the
    component never declared (a `[checks]` edit with no state refresh, or a
    non-default check with ``surface_configured_checks`` off); yielding one
    made Dagster raise ``DagsterInvariantViolationError`` and FAIL THE STEP
    (#1673). They are now filtered out here and carried as an
    ``AssetObservation`` with a warning, the same as on the streaming path.

    **Every declared check gets a verdict (#2160).** Dagster fails the step
    when a declared check yields nothing, and over Pipes the integration
    cannot tell a table that was never reached from one whose copy failed. So
    the declared checks the engine owes (every declared pair on a selected
    asset, minus the ones this component yields itself —
    ``pre_yielded_checks``, the compliance and contract results — and minus
    group checks, which yield nothing by design) are sent to the engine as
    Pipes ``extras`` (``rocky_declared_checks``, keyed by the engine-native
    path). The engine answers each one it did not produce with a
    ``passed=False`` row whose ``rocky/not_evaluated_cause`` says why. Those
    rows are mapped here:

    - ``pruned_unchanged`` carries the last recorded verdict forward, exactly
      as the streaming placeholder does (:func:`_pruned_check_placeholder`);
    - every other cause is yielded as sent: a WARN failure, never a pass;
    - when several rows answer one pair (every filter's run is sent the whole
      declared map, and two native tables can fold onto one asset), the most
      telling cause wins (:data:`_NOT_EVALUATED_CAUSE_PRIORITY`): a failed
      copy over anything, a carried-forward prune only over "never reached";
    - a real result for the pair wins over every not-evaluated row. When a
      ``copy_failed`` row is shadowed that way (one folded native table
      failed, another produced the check) a warning names it — the result
      already yielded cannot be withdrawn.

    A pass-by-absence check (:data:`PASS_BY_ABSENCE_CHECK_NAMES`, i.e.
    ``compliance_exception``) is not sent: its producer is the compliance scan
    this component runs itself, which yields an explicit failure on every
    asset when it crashes. So an asset it reported nothing for gets the same
    passing "no exception reported" verdict the streaming placeholder gives.

    A declared pair that still has no result once every filter has run (an
    engine that predates #2160) gets a ``passed=False`` WARN result naming
    that gap. Fail-closed: it reports no verdict rather than failing the whole
    step, and never stamps a pass.

    If a filter raises, the remaining filters are skipped. The held rows from
    the filters that finished are still yielded, then the error is re-raised.
    Each finished filter is appended to ``finished_filters``.
    """
    rocky_key_to_dagster_key = group.rocky_key_to_dagster_key
    group_check_pairs = {
        (cs.asset_key, cs.name) for cs in check_specs if cs.metadata.get(GROUP_CHECK_METADATA_KEY)
    }
    owed_pairs = sorted(
        (
            pair
            for pair in declared_check_pairs
            if pair[0] in selected_keys
            and pair not in pre_yielded_checks
            and pair not in group_check_pairs
        ),
        key=lambda pair: (pair[0].to_user_string(), pair[1]),
    )
    engine_owed_pairs = [pair for pair in owed_pairs if pair[1] not in PASS_BY_ABSENCE_CHECK_NAMES]
    native_paths_by_key: dict[dg.AssetKey, list[tuple[str, ...]]] = defaultdict(list)
    for native_path, dagster_key in rocky_key_to_dagster_key.items():
        native_paths_by_key[dagster_key].append(native_path)
    declared_checks: dict[str, list[str]] = {}
    for asset_key, check_name in engine_owed_pairs:
        for native_path in native_paths_by_key.get(asset_key, ()):
            declared_checks.setdefault("/".join(native_path), []).append(check_name)
    yielded: set[tuple[dg.AssetKey, str]] = set()
    not_evaluated: dict[tuple[dg.AssetKey, str], tuple[str, dg.AssetCheckResult]] = {}

    def asset_key_fn(path: list[str]) -> dg.AssetKey | None:
        # Exact tuple match — engine and component agree on the shape
        # (``[source_type, *components, table]``). Drift events carry this
        # full shape too, as of #2073 (previously a bare source-side table
        # identifier, which only the last-segment fallback below could
        # resolve). The fallback stays for any single-segment path — e.g. a
        # captured fixture or a binary older than #2073.
        key = rocky_key_to_dagster_key.get(tuple(path))
        if key is not None:
            return key
        # Last-segment fallback — but only when unambiguous. After the tenant
        # coalesce the map spans connectors, so a bare table name can match
        # several collapsed keys; returning an arbitrary dict-iteration winner
        # would misattribute the event (and Pipes' ``include_keys`` can't catch
        # it, since the wrong key is also selected). Distinct native keys that
        # fold onto the *same* collapsed key stay unambiguous (set of one).
        # Mirror :func:`_build_table_resolver`: refuse to guess.
        last = path[-1]
        candidates = {
            candidate
            for tup, candidate in rocky_key_to_dagster_key.items()
            if tup and tup[-1] == last
        }
        if len(candidates) == 1:
            return next(iter(candidates))
        if len(candidates) > 1:
            _log.warning(
                "Ambiguous Rocky table identifier %r in a pipes event: matched %d "
                "collapsed keys via the last-segment fallback. Refusing to guess; "
                "dropping the event. Emit the schema- or catalog-qualified form to "
                "resolve deterministically.",
                "/".join(path),
                len(candidates),
            )
        return None

    run_error: Exception | None = None
    for f in filters:
        context.log.info(f"Executing (pipes): rocky run --filter {f}")
        try:
            invocation = rocky.run_pipes(
                context,
                filter=f,
                asset_key_fn=asset_key_fn,
                include_keys=selected_keys,
                declared_checks=declared_checks or None,
            )
            for result in invocation.get_results():
                # Drift is never a declared check spec (see DRIFT_CHECK_NAME) —
                # convert it to the same AssetObservation shape the streaming
                # path's `drift_observations` yields, before the generic
                # undeclared-check path below, whose "declared specs are stale"
                # warning is the wrong diagnosis for a check that was never
                # meant to be declared (#2073).
                if (
                    isinstance(result, dg.AssetCheckResult)
                    and result.asset_key is not None
                    and result.check_name == DRIFT_CHECK_NAME
                ):
                    yield _drift_pipes_result_to_observation(result)
                    continue
                # The engine's explicit "not evaluated" answer to a declared check
                # (#2160). Held until every filter has run, so a real result for
                # the same pair — from another native table folding onto this
                # asset — wins instead of colliding with it.
                cause = _pipes_not_evaluated_cause(result)
                if (
                    cause is not None
                    and isinstance(result, dg.AssetCheckResult)
                    and result.asset_key is not None
                    and result.check_name is not None
                    and (result.asset_key, result.check_name) in declared_check_pairs
                ):
                    pair = (result.asset_key, result.check_name)
                    held = not_evaluated.get(pair)
                    if held is None or _not_evaluated_rank(cause) > _not_evaluated_rank(held[0]):
                        not_evaluated[pair] = (cause, result)
                    continue
                # Only ``AssetCheckResult`` is constrained by the declared specs.
                # Pipes reports a check as a TOP-LEVEL result (see
                # ``PipesMessageHandler._handle_report_asset_check``), never nested
                # inside a ``MaterializeResult``, so there is no second place to
                # look. A result with no ``asset_key``/``check_name`` cannot be
                # paired against the declared set — Dagster resolves those itself
                # when unambiguous — so it passes through unchanged.
                if (
                    isinstance(result, dg.AssetCheckResult)
                    and result.asset_key is not None
                    and result.check_name is not None
                    and (result.asset_key, result.check_name) not in declared_check_pairs
                ):
                    observation = _undeclared_check_observation(
                        asset_key=result.asset_key,
                        check_name=result.check_name,
                        passed=result.passed,
                        metadata=result.metadata,
                        selected_keys=selected_keys,
                        log=context.log,
                    )
                    if observation is not None:
                        yield observation
                    continue
                if (
                    isinstance(result, dg.AssetCheckResult)
                    and result.asset_key is not None
                    and result.check_name is not None
                ):
                    yielded.add((result.asset_key, result.check_name))
                yield result
        except Exception as exc:
            context.log.warning(
                f"rocky run failed for filter '{f}'; skipping remaining filters and "
                f"reporting the finished ones before failing the step."
            )
            run_error = exc
            break
        if finished_filters is not None:
            finished_filters.append(f)

    for pair, (cause, result) in not_evaluated.items():
        if pair in yielded or pair in pre_yielded_checks:
            if cause == "copy_failed" and pair in yielded:
                context.log.warning(
                    f"Check {pair[1]!r} on {pair[0].to_user_string()!r}: one Rocky table "
                    f"folding onto this asset failed its copy, but another produced a "
                    f"result, which was already reported. The asset's verdict reflects "
                    f"only the table that produced it."
                )
            continue
        yielded.add(pair)
        if cause == "pruned_unchanged":
            yield _pruned_check_placeholder(pair[0], pair[1], instance)
        else:
            yield result

    # Do not fill in the unanswered pairs for a broken-off run: the step fails,
    # and "the engine sent nothing" would be the wrong reason.
    if run_error is not None:
        raise run_error

    for asset_key, check_name in owed_pairs:
        if (asset_key, check_name) in yielded:
            continue
        if check_name in PASS_BY_ABSENCE_CHECK_NAMES:
            yield dg.AssetCheckResult(
                asset_key=asset_key,
                check_name=check_name,
                passed=True,
                severity=dg.AssetCheckSeverity.WARN,
                metadata={"status": dg.MetadataValue.text(f"no {check_name} reported by rocky")},
            )
            continue
        status = (
            "no verdict from rocky over Pipes: the engine sent neither a result "
            "nor a not-evaluated row for this check (an engine that predates "
            "declared-check reporting, or a table outside this run)"
        )
        yield dg.AssetCheckResult(
            asset_key=asset_key,
            check_name=check_name,
            passed=False,
            severity=dg.AssetCheckSeverity.WARN,
            metadata={
                "status": dg.MetadataValue.text(status),
                "rocky/not_evaluated_cause": dg.MetadataValue.text("no_verdict"),
            },
        )


#: Which engine not-evaluated cause wins when several answer one declared
#: check (#2160): the one that says the most about the asset. A failed copy
#: beats everything; "never reached" loses to everything, including a prune
#: (whose prior verdict is then carried forward). An unknown cause from a
#: newer engine ranks below ``not_reached``.
_NOT_EVALUATED_CAUSE_PRIORITY: tuple[str, ...] = (
    "copy_failed",
    "excluded",
    "not_produced",
    "pruned_unchanged",
    "not_reached",
)


def _not_evaluated_rank(cause: str) -> int:
    """Higher is more telling; see :data:`_NOT_EVALUATED_CAUSE_PRIORITY`."""
    try:
        return len(_NOT_EVALUATED_CAUSE_PRIORITY) - _NOT_EVALUATED_CAUSE_PRIORITY.index(cause)
    except ValueError:
        return 0


def _pipes_not_evaluated_cause(result: object) -> str | None:
    """The engine's ``rocky/not_evaluated_cause`` on a Pipes check row, if any.

    Only the engine's answers to declared checks (#2160) carry it; a real
    result, and the anomaly detector's own not-evaluated row, do not.
    """
    if not isinstance(result, dg.AssetCheckResult):
        return None
    value = (result.metadata or {}).get("rocky/not_evaluated_cause")
    value = getattr(value, "value", value)
    return value if isinstance(value, str) else None


def _emit_governance_events(
    *,
    context: dg.AssetExecutionContext,
    rocky: RockyResource,
    group: _GroupBuild,
    selected_keys: set[dg.AssetKey],
    surface_compliance: bool,
    surface_retention_status: bool,
) -> Iterator[dg.AssetCheckResult | dg.AssetObservation]:
    """Fold ``rocky compliance`` / ``rocky retention-status`` into Dagster events.

    Both calls are metadata-only reads against the state store — cheap
    enough to run once per materialization batch. Errors are logged and
    swallowed so a transient governance read never fails a whole
    materialization; the drift / anomaly path has the same tolerance
    (a binary failure surfaces via the materialization itself).

    Asset-key resolution reuses the group's ``rocky_key_to_dagster_key``
    lookup — compliance exceptions and retention rows identify models by
    name, so the resolver tries an exact last-segment match against the
    selected subset. Models that don't resolve to a selected asset key
    either fall back to the sentinel ``_compliance`` key (exceptions) or
    are silently skipped (retention observations).
    """
    model_to_key = {tup[-1]: key for tup, key in group.rocky_key_to_dagster_key.items() if tup}

    def resolver(model_name: str) -> dg.AssetKey | None:
        key = model_to_key.get(model_name)
        if key is not None and key in selected_keys:
            return key
        return None

    if surface_compliance:
        try:
            compliance_output = rocky.compliance()
        except Exception as exc:  # noqa: BLE001
            # A crashed scan is not a clean scan. `compliance_exception` is in
            # PASS_BY_ABSENCE_CHECK_NAMES, so yielding nothing here would let
            # the placeholder report `passed=True` — a green badge for a scan
            # that never produced a verdict (#1790). Say so on every asset that
            # declared the spec, which is every selected one.
            context.log.warning(f"rocky compliance failed, reporting it on every asset: {exc}")
            for key in sorted(selected_keys, key=lambda k: k.path):
                yield dg.AssetCheckResult(
                    asset_key=key,
                    check_name=COMPLIANCE_CHECK_NAME,
                    passed=False,
                    severity=dg.AssetCheckSeverity.WARN,
                    metadata={
                        "status": "not_evaluated",
                        "reason": f"rocky compliance failed: {exc}",
                    },
                )
        else:
            yield from compliance_check_results(compliance_output, key_resolver=resolver)

    if surface_retention_status:
        try:
            retention_output = rocky.retention_status()
        except Exception as exc:  # noqa: BLE001
            context.log.warning(f"rocky retention-status failed, skipping retention events: {exc}")
        else:
            yield from retention_observations(retention_output, key_resolver=resolver)


def _emit_contract_check_results(
    *,
    group: _GroupBuild,
    selected_keys: set[dg.AssetKey],
    compile_state: _CompileState,
    contract_rules_by_model: dict[str, ContractRules],
) -> Iterator[dg.AssetCheckResult]:
    """Yield ``AssetCheckResult`` for every declared contract spec in the group.

    Walks each spec in the group, checks if the spec's table name matches
    a contract in ``contract_rules_by_model``, and emits one
    ``AssetCheckResult`` per declared rule kind by translating compile
    diagnostics. Skips specs that aren't in ``selected_keys`` so
    partial-subset runs don't emit results for unselected assets.

    When ``compile_state.compiled`` is ``False`` there is no compile output
    to translate, so ``None`` is passed through and every declared check
    fails as "not verified" rather than passing on an empty list (#1619).
    """
    diagnostics = compile_state.diagnostics if compile_state.compiled else None
    for spec in group.specs:
        if spec.key not in selected_keys:
            continue
        table_name = spec.key.path[-1]
        rules = contract_rules_by_model.get(table_name)
        if rules is None:
            continue
        yield from contract_check_results_from_diagnostics(
            diagnostics,
            asset_key=spec.key,
            model_name=table_name,
            rules=rules,
        )


# ---------------------------------------------------------------------------
# Asset execution helpers
# ---------------------------------------------------------------------------


def _log_compile_diagnostics(
    context: dg.AssetExecutionContext,
    compile_state: _CompileState,
) -> None:
    for diag in compile_state.diagnostics:
        msg = f"[{diag.code}] {diag.model}: {diag.message}"
        if diag.severity == Severity.error:
            context.log.error(f"Compile error: {msg}")
        elif diag.severity == Severity.warning:
            context.log.warning(f"Compile warning: {msg}")
    if compile_state.has_errors:
        context.log.error("Rocky compilation has errors — execution may produce unexpected results")


def _select_filters(
    group: _GroupBuild,
    selected_keys: set[dg.AssetKey],
    context: dg.AssetExecutionContext,
) -> list[str]:
    """Pick group-level filter or per-source filters depending on subset."""
    needed_source_ids = {
        group.key_to_source_id[k] for k in selected_keys if k in group.key_to_source_id
    }

    if not needed_source_ids or needed_source_ids == group.source_ids:
        return [group.filter]

    context.log.info(
        f"Subset execution: {len(needed_source_ids)}/{len(group.source_ids)} sources "
        f"selected for group '{group.name}'"
    )
    return [f"id={sid}" for sid in sorted(needed_source_ids)]


def _tenant_partition_filters(
    group: _GroupBuild,
    context: dg.AssetExecutionContext,
    selected_keys: set[dg.AssetKey],
) -> list[str]:
    """Build the per-tenant ``--filter`` for a collapsed, partitioned run.

    Maps the run's tenant partition key back to the original component
    value (via :attr:`_GroupBuild.partition_key_to_filter_value`, falling
    back to the key itself for the clean no-canonicalisation case) and
    returns ``["{tenant_component}={value}"]`` — scoping ``rocky run`` to
    that one tenant's catalog, preserving physical isolation.

    Each partition materialises in its own run (Dagster's default
    multi-run backfill), so exactly one partition key is present.
    ``BackfillPolicy.single_run()`` (a partition *range* in one run) is
    rejected: a single ``--filter`` value cannot span tenant catalogs.

    Connector scoping (opt-in, off by default): when
    :attr:`_GroupBuild.scope_runs_to_selection` is set AND the host
    selected a *strict subset* of this tenant's connectors, return one
    ``id=<source>`` filter per selected connector instead of the whole
    tenant. Each id is looked up in
    :attr:`_GroupBuild.partition_key_to_selection_source_ids` for the
    *active partition*, so the source it targets is that tenant's own
    catalog — ``id`` is globally unique, so isolation holds even though the
    collapsed asset key is tenant-agnostic. A full selection (every
    connector) or an empty / unmapped selection (e.g. a brand-new tenant
    not yet in the map) falls back to the whole-tenant filter — fewer runs,
    and the safe default when the subset can't be resolved.
    """
    if not context.has_partition_key:
        raise dg.Failure(
            description=(
                "Tenant-collapsed Rocky asset materialised without a single partition "
                "key. Tenant partitions require one run per tenant — select a tenant "
                "partition or run a per-partition (multi-run) backfill. "
                "BackfillPolicy.single_run() is not supported: one --filter value "
                "cannot target multiple tenant catalogs."
            ),
        )
    partition_key = context.partition_key
    filter_value = group.partition_key_to_filter_value.get(partition_key, partition_key)
    assert group.tenant_component is not None  # set whenever partitions_def is
    tenant_filter = f"{group.tenant_component}={filter_value}"

    if group.scope_runs_to_selection:
        # Source ids for THIS partition's connectors only — the strict-subset
        # comparison must be against the active tenant's source set, never the
        # group-wide ``source_ids`` (which spans every tenant).
        partition_source_ids = group.partition_key_to_selection_source_ids.get(partition_key, {})
        needed_source_ids = {
            partition_source_ids[k] for k in selected_keys if k in partition_source_ids
        }
        partition_source_set = set(partition_source_ids.values())
        if needed_source_ids and needed_source_ids != partition_source_set:
            scoped = [f"id={sid}" for sid in sorted(needed_source_ids)]
            context.log.info(
                f"Tenant partition '{partition_key}': scoping to "
                f"{len(needed_source_ids)}/{len(partition_source_set)} selected "
                f"connectors → {scoped}"
            )
            return scoped
        context.log.info(
            f"Tenant partition '{partition_key}': selection covers the whole tenant "
            f"(or is unresolved) → --filter {tenant_filter}"
        )
        return [tenant_filter]

    context.log.info(f"Tenant partition '{partition_key}' → --filter {tenant_filter}")
    return [tenant_filter]


def _run_filters(
    context: dg.AssetExecutionContext,
    rocky: RockyResource,
    filters: list[str],
    *,
    streaming: bool = True,
) -> tuple[list[RunResult], int | None, Exception | None]:
    """Execute ``rocky run`` for each filter and emit per-run log lines.

    By default uses :meth:`RockyResource.run_streaming` so the engine's
    stderr (where the Rust ``tracing`` layer writes ``info!()`` /
    ``warn!()`` macros) flows live into the Dagster run viewer instead
    of buffering until the subprocess exits. Set ``streaming=False`` to
    fall back to the buffered :meth:`run` path (mostly useful for
    tests that don't want to mock ``subprocess.Popen``).

    Returns ``(results, cooldown_seconds, error)``. ``error`` is the exception
    a filter raised, or ``None``. The loop stops there, and ``results`` holds
    the filters that finished, so the caller can report them before re-raising.
    ``cooldown_seconds`` is
    non-``None`` when at least one filter surfaced a ``quota-exceeded``
    ``TableError`` — the post-FR Fivetran shared-breaker storm signal.
    On the breach the loop stops after the offending filter, succeeded
    results are still returned so the caller can yield their
    materializations before raising a retriable :class:`dg.Failure`.
    """
    results: list[RunResult] = []
    cooldown_seconds: int | None = None
    for f in filters:
        context.log.info(f"Executing: rocky run --filter {f}")
        try:
            result = rocky.run_streaming(context, filter=f) if streaming else rocky.run(filter=f)
        except Exception as exc:
            context.log.warning(
                f"rocky run failed for filter '{f}'; skipping remaining filters and "
                f"reporting the {len(results)} finished before failing the step."
            )
            return results, cooldown_seconds, exc
        context.log.info(
            f"Rocky completed: {result.tables_copied} copied, "
            f"{result.tables_failed} failed in {result.duration_ms}ms"
        )
        _log_run_diagnostics(context, result)
        results.append(result)
        breach_cooldown = _quota_breach_cooldown(result)
        if breach_cooldown is not None:
            cooldown_seconds = breach_cooldown
            context.log.warning(
                f"Circuit breaker tripped during filter '{f}' "
                f"(`failure_kind == quota-exceeded`); skipping remaining filters "
                f"and surfacing a retriable failure with retry_after_seconds={cooldown_seconds}."
            )
            break
    return results, cooldown_seconds, None


def _quota_breach_cooldown(result: RunResult) -> int | None:
    """Return the cooldown to honour for a quota-exceeded breach, or
    ``None`` if no breach occurred.

    Prefers the engine-supplied ``TableError.cooldown_seconds`` (the
    warehouse breaker's configured ``recovery_timeout``, or the Fivetran
    breaker's ``CircuitConfig.cooldown``) over the
    :data:`_FIVETRAN_QUOTA_COOLDOWN_DEFAULT_SECONDS` fallback. The
    fallback covers two cases: (a) the breaker that tripped wasn't
    configured with a recovery timeout, so the engine emits
    ``cooldown_seconds: None``; (b) an older engine binary doesn't yet
    emit the field. When multiple quota-exceeded errors are present
    (rare — the engine breaks out of the run on first trip), the largest
    populated cooldown wins so we honour the most conservative backoff.
    """
    breach_cooldowns = [
        err.cooldown_seconds
        for err in result.errors
        if err.failure_kind == _QUOTA_EXCEEDED_FAILURE_KIND
    ]
    if not breach_cooldowns:
        return None
    populated = [c for c in breach_cooldowns if c is not None]
    return max(populated) if populated else _FIVETRAN_QUOTA_COOLDOWN_DEFAULT_SECONDS


def _quota_breach_failure(cooldown_seconds: int) -> dg.Failure:
    """Build the retriable :class:`dg.Failure` raised on a quota-exceeded breach.

    ``allow_retries=True`` lets Dagster's :class:`RetryPolicy` reschedule the
    run; ``retry_after_seconds`` is a metadata hint orchestrators can read to
    delay the next attempt past the breaker cooldown.

    The breach signal originates from either the Fivetran shared circuit
    breaker (sustained 429s on discover-time fetches) or a warehouse
    circuit breaker (Databricks or Snowflake — sustained transient
    pressure on a run-time SQL statement). The ``cooldown_seconds`` is
    the engine's configured ``recovery_timeout`` for whichever breaker
    tripped, or :data:`_FIVETRAN_QUOTA_COOLDOWN_DEFAULT_SECONDS` when
    the engine didn't supply one (older binary, manual-reset-only
    breaker).
    """
    return dg.Failure(
        description=(
            "Circuit breaker tripped (sustained transient pressure exhausted "
            f"the per-call retry budget); backing off {cooldown_seconds}s "
            "before the next attempt."
        ),
        allow_retries=True,
        metadata={
            "retry_after_seconds": dg.MetadataValue.int(cooldown_seconds),
            "failure_kind": dg.MetadataValue.text(_QUOTA_EXCEEDED_FAILURE_KIND),
        },
    )


def _log_run_diagnostics(
    context: dg.AssetExecutionContext,
    result: RunResult,
) -> None:
    """Log run-level errors.

    Drift and anomalies are NOT logged here — they're emitted as
    structured Dagster events (``AssetObservation`` and ``AssetCheckResult``
    respectively) by :func:`_emit_results`. Logging them here too would
    duplicate the signal in the Dagster UI. (There is no run-level
    ``contracts`` block on the wire — ``rocky run`` surfaces contract
    outcomes through ``check_results``, not a top-level ``contracts`` field —
    so the previously-dead contract-violation log was removed.)
    """
    for err in result.errors:
        context.log.error(f"Table failed: {err.error}")
    # The engine's own verdict on its checks. Nothing in this package read it
    # before #1728: `RockyClient.run` passes `allow_partial=True`, so a
    # check-gated exit 2 comes back as a parsed result rather than raising, and
    # the step finished successful while the engine said it had failed the run.
    if result.check_gate_failed:
        context.log.error(
            "Rocky failed this run on its checks (check_gate_failed): at least one "
            "error-severity check failed or could not be evaluated while fail_on_error "
            "was on. A resumed run can also inherit a standing gate from the run it "
            "resumed, in which case this run's own check_results are clean."
        )


#: Metadata key stamped on the :class:`dg.AssetObservation` that carries a
#: check result Rocky produced but the component never declared as an
#: ``AssetCheckSpec``. The verdict cannot be recorded as an asset check
#: (Dagster rejects a result outside the declared specs — in Pipes mode it
#: fails the whole step, #1673), so it is recorded as an observation on the
#: same asset instead of vanishing.
UNDECLARED_CHECK_METADATA_KEY: str = "rocky/undeclared_check"


def _undeclared_check_observation(
    *,
    asset_key: dg.AssetKey,
    check_name: str,
    passed: bool,
    metadata: Mapping[str, Any] | None,
    selected_keys: AbstractSet[dg.AssetKey],
    log: logging.Logger | dg.DagsterLogManager,
) -> dg.AssetObservation | None:
    """Warn about a check result with no declared spec, and carry its verdict.

    Shared by BOTH execution paths so they agree on one behaviour: the
    streaming path used to drop such a result silently, while the Pipes path
    yielded it and Dagster raised ``DagsterInvariantViolationError``, failing
    the step (#1673). Neither is right — a configuration edit must not become
    a hard step failure, and a FAILED check must not reach nobody (#1669).

    Returns an :class:`dg.AssetObservation` carrying the verdict when the
    asset is part of this step, else ``None``. An observation is the right
    primitive because it is unconstrained by the declared ``check_specs``: it
    records the value on the asset's timeline without claiming to be a check
    evaluation (it cannot gate, and no alert on the check key fires — declare
    the spec for that). The warning is logged either way.
    """
    verdict = "passed" if passed else "FAILED"
    log.warning(
        f"Rocky reported check {check_name!r} on "
        f"{asset_key.to_user_string()!r} ({verdict}), but the component "
        f"declared no matching check spec. Recording it as an "
        f"AssetObservation — Dagster rejects an AssetCheckResult outside the "
        f"declared check_specs, which fails the whole step in pipes mode. "
        f"Likely cause: the declared specs are stale — refresh the component "
        f"state (`dg defs state refresh`) after editing `[checks]` in "
        f"rocky.toml. A non-default check (custom / null_rate / assertion / "
        f"cross_source_overlap) additionally needs "
        f"`surface_configured_checks: true` on the component."
    )
    if asset_key not in selected_keys:
        # An observation on an asset this step does not own would put an event
        # on someone else's timeline. Dagster tolerates it; we still refuse —
        # the warning above is the record.
        return None
    observation_metadata: dict[str, Any] = {
        UNDECLARED_CHECK_METADATA_KEY: dg.MetadataValue.bool(True),
        "rocky/check_name": dg.MetadataValue.text(check_name),
        "rocky/check_passed": dg.MetadataValue.bool(passed),
        "status": dg.MetadataValue.text(
            f"undeclared check {check_name!r}: {verdict} — no AssetCheckSpec "
            f"was declared for it, so the verdict is recorded here instead"
        ),
    }
    observation_metadata.update(metadata or {})
    return dg.AssetObservation(
        asset_key=asset_key,
        description=f"Rocky check {check_name!r} ({verdict}) — not declared as an asset check",
        metadata=observation_metadata,
    )


def _drift_pipes_result_to_observation(result: dg.AssetCheckResult) -> dg.AssetObservation:
    """Convert a Pipes ``drift`` check result into the ``AssetObservation``
    shape :func:`drift_observations` yields on the streaming path.

    ``drift`` (:data:`DRIFT_CHECK_NAME`) is intentionally never a declared
    check spec, so left alone it would fall into
    :func:`_undeclared_check_observation` below, whose "declared specs are
    stale, refresh the state" warning is the wrong diagnosis for a check
    that was never meant to be declared — Pipes has no separate
    "observation" verb, so the engine reports drift as an
    ``AssetCheckResult`` like any other ``report_asset_check`` message
    (#2073).

    ``rocky/drift_tables_checked`` / ``rocky/drift_tables_drifted``, which
    :func:`drift_observations` also sets, are NOT included here — those are
    run-level aggregates from ``RunResult.drift``, not available on a
    single Pipes check message.
    """
    meta = result.metadata or {}
    metadata: dict[str, Any] = {}
    for source_key, target_key in (
        ("action", "rocky/drift_action"),
        ("reason", "rocky/drift_reason"),
        ("table", "rocky/drift_table"),
    ):
        if source_key in meta:
            metadata[target_key] = meta[source_key]
    action_value = meta.get("action")
    description = (
        f"Schema drift: {action_value.value}" if action_value is not None else "Schema drift"
    )
    return dg.AssetObservation(
        asset_key=result.asset_key,
        description=description,
        metadata=metadata,
    )


def _emit_results(
    *,
    results: list[RunResult],
    check_specs: list[dg.AssetCheckSpec],
    selected_keys: set[dg.AssetKey],
    rocky_key_to_dagster_key: dict[tuple[str, ...], dg.AssetKey],
    extra_yielded_checks: set[tuple[dg.AssetKey, str]] | None = None,
    collapsed_key_by_table: dict[str, dg.AssetKey] | None = None,
    satisfy_empty_outputs: bool = False,
    instance: dg.DagsterInstance | None = None,
    log: logging.Logger | dg.DagsterLogManager | None = None,
    run_incomplete: bool = False,
) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult | dg.AssetObservation]:
    """Yield Dagster events for every materialization, check, drift event and anomaly.

    Three filters apply:

    1. **Subset filter**: Rocky always runs at source granularity, so a single
       ``rocky run`` may emit results for tables the caller did not actually
       request. Yielding those would crash with
       ``DagsterInvariantViolationError``.
    2. **Declared-check filter**: Rocky may emit additional check kinds that
       were not pre-declared (e.g. ``null_rate`` when
       ``surface_configured_checks`` is off, or any check added to
       ``rocky.toml`` since the component state was refreshed). Dagster
       rejects checks outside the declared ``check_specs``, so they are not
       yielded as checks — but they are no longer dropped silently either:
       each one logs a warning and is carried as an
       :class:`dg.AssetObservation` (#1669, #1673). The Pipes path applies the
       SAME filter through the same helper, where it previously failed the
       step instead.
    3. **Subset filter on drift/anomaly**: drift and anomaly events are also
       restricted to ``selected_keys`` so partial-subset runs don't emit
       events for tables the caller did not request.

    Three structured event kinds are emitted:

    * :class:`dg.MaterializeResult` — one per copied table.
    * :class:`dg.AssetCheckResult` — one per declared Rocky check, plus one
      ``row_count_anomaly`` (severity WARN) per Rocky-detected anomaly.
    * :class:`dg.AssetObservation` — one per drift action (ALTER COLUMN,
      DROP+RECREATE, etc.), plus one per model withheld by failure containment
      (``RunResult.contained`` — a model not built because an upstream failed
      under ``[resilience] contain_failures``). Both are structural signals,
      not pass/fail, so observation is the right primitive. A contained model
      is deliberately left *unmaterialized* (the inverse of the empty-output
      pass) so a same-run downstream cascade-skips and the blast radius stays
      visible; the observation carries the ``rocky/blocked_by`` /
      ``rocky/unblock_hint`` reason. This wiring is buffered/streaming only —
      Pipes mode does not reach ``_emit_results``, and its wire cannot tell a
      contained model apart from an absent one.

    When ``satisfy_empty_outputs`` is set, a final pass emits a zero-row
    :class:`dg.MaterializeResult` (marked
    :data:`EMPTY_FOR_PARTITION_METADATA_KEY`) for every *selected* key that
    got neither a real materialization nor an error — i.e. a table that was
    absent or empty for this partition. This *produces* the output so a
    same-run downstream that depends on it is not wholesale-skipped by the
    executor (``can_subset`` does not prune unyielded deps). **Errored**
    keys are excluded so a failed copy keeps its downstream skipped — a
    failure must stay visible, not be masked by a fake-green zero. See
    :attr:`RockyComponent.satisfy_empty_outputs`.

    ``run_incomplete`` means a filter raised, or a quota breach stopped the
    run, so ``results`` does not cover every selected key. The caller fails the
    step after this returns. An absent key may then be a table no run reached,
    so only keys the engine reported as pruned get a zero-row result, and the
    check-gate backstop stays quiet so it does not replace the caller's error.
    """

    def remap(raw_key: list[str]) -> dg.AssetKey:
        exact = rocky_key_to_dagster_key.get(tuple(raw_key))
        if exact is not None:
            return exact
        # Tenant-collapse fallback: the engine emits keys WITH the tenant
        # component, and the load-time map is built from cached discover
        # state — so a tenant the sensor added *after* the last state refresh
        # (the self-service-onboarding flow) is absent from the map and its
        # materialization would otherwise be dropped. Within a collapsed
        # group the table-name leaf is 1:1 with the collapsed key, so fall
        # back to it. Only collapsed groups pass this map; the default path
        # is unchanged.
        if collapsed_key_by_table and raw_key:
            collapsed = collapsed_key_by_table.get(raw_key[-1])
            if collapsed is not None:
                return collapsed
        return dg.AssetKey(raw_key)

    selected_resolver = _build_table_resolver(rocky_key_to_dagster_key, selected_keys)

    declared_checks: set[tuple[dg.AssetKey, str]] = {(cs.asset_key, cs.name) for cs in check_specs}

    materializations = [mat for r in results for mat in r.materializations]
    table_checks = [tc for r in results for tc in r.check_results]

    materialized_keys: set[dg.AssetKey] = set()
    for mat in materializations:
        asset_key = remap(mat.asset_key)
        if asset_key not in selected_keys:
            continue
        if asset_key in materialized_keys:
            # Two engine results remapped to the same Dagster key in one op.
            # The tenant-collapse fold (every member's with-tenant native key
            # → one collapsed key) makes this reachable whenever a tenant has
            # duplicate source records for a single (tenant, table) — e.g. a
            # dead + live Fivetran connector both replicating the same table.
            # Dagster rejects a second MaterializeResult for the same key with
            # DagsterInvariantViolationError, so dedup on emit, mirroring the
            # yielded_checks / anomaly guards below. Safe at run time: only one
            # partition's tenant is active per run, so each collapsed key has
            # exactly one legitimate result and any repeat is a true duplicate
            # — this does NOT re-introduce the build-time N-sources→1-spec fold
            # the collapse path deliberately keeps (that is a spec-dedup axis,
            # not a run-time emission one).
            _log.warning(
                "Skipping duplicate MaterializeResult for %s — two Rocky results "
                "mapped to the same asset key in this op (likely a duplicate "
                "source record for one collapsed (tenant, table)); the first "
                "occurrence wins.",
                asset_key.to_user_string(),
            )
            continue
        materialized_keys.add(asset_key)
        # Emit BOTH the rocky-namespaced metadata (via RockyMetadataSet) AND
        # the canonical Dagster Insights field aliases (`dagster/row_count`,
        # `dagster/duration_ms`). Dagster+ Insights picks up the
        # `dagster/`-prefixed fields automatically and renders them as
        # cost / throughput metrics in the Insights dashboards. The
        # rocky-namespaced fields stay for Rocky-specific consumers.
        metadata: dict[str, dg.MetadataValue] = {
            **RockyMetadataSet(
                strategy=mat.metadata.strategy,
                duration_ms=mat.duration_ms,
                rows_copied=mat.rows_copied,
                watermark=(
                    mat.metadata.watermark.isoformat()
                    if mat.metadata.watermark is not None
                    else None
                ),
                target_table_full_name=mat.metadata.target_table_full_name,
                sql_hash=mat.metadata.sql_hash,
                column_count=mat.metadata.column_count,
                compile_time_ms=mat.metadata.compile_time_ms,
            ),
            "dagster/duration_ms": dg.MetadataValue.int(mat.duration_ms),
        }
        if mat.rows_copied is not None:
            metadata["dagster/row_count"] = dg.MetadataValue.int(mat.rows_copied)

        yield dg.MaterializeResult(
            asset_key=asset_key,
            metadata=metadata,
        )

    yielded_checks: set[tuple[dg.AssetKey, str]] = set(extra_yielded_checks or ())
    # Failing checks this step could not report as checks, for the gate
    # backstop at the end. A cross_source_overlap verdict is a GROUP check the
    # engine attaches to one sibling in materialization order, so the carrier
    # is not knowable when specs are built — a partial selection that spans
    # every source but omits the carrier drops the whole result (#1728).
    unreported_failures: list[str] = []
    failing_checks_yielded = False
    for table_check in table_checks:
        asset_key = remap(table_check.asset_key)
        if asset_key not in selected_keys:
            # Dropped by the selection filter, which runs BEFORE the
            # declaration filter below — so `_undeclared_check_observation`
            # never saw it and #1709's fix did not reach this path. An
            # observation is not available either: Dagster rejects an event on
            # an asset outside the step. Name it in the log and remember it, so
            # a gated run cannot finish green on silence (#1728).
            failing = [c for c in table_check.checks if not c.passed]
            for check in failing:
                unreported_failures.append(f"{asset_key.to_user_string()}:{check.name}")
                (log or _log).warning(
                    "Rocky reported a FAILED check '%s' on %s, which this step did not "
                    "select — it cannot be recorded as an asset check here. %s",
                    check.name,
                    asset_key.to_user_string(),
                    check.not_evaluated or "",
                )
            continue
        for check in table_check.checks:
            # Sanitize the engine name (it may carry ``:`` / ``.`` separators,
            # e.g. ``null_rate:amount``) to the Dagster-valid form used when the
            # spec was declared, so configured checks match instead of being
            # dropped. Identity for the default/contract/compliance names.
            check_name = sanitize_check_name(check.name)
            spec_key = (asset_key, check_name)
            if spec_key not in declared_checks:
                observation = _undeclared_check_observation(
                    asset_key=asset_key,
                    check_name=check_name,
                    passed=check.passed,
                    metadata=check_metadata(check),
                    selected_keys=selected_keys,
                    log=log or _log,
                )
                if observation is not None:
                    yield observation
                continue
            if spec_key in yielded_checks:
                _log.debug(
                    "Skipping duplicate AssetCheckResult emission: %s for %s "
                    "(already yielded earlier in this op)",
                    check_name,
                    asset_key,
                )
                continue
            yielded_checks.add(spec_key)
            if not check.passed:
                # The gate backstop below stays quiet while a failing check is
                # visible as a check.
                failing_checks_yielded = True
            yield dg.AssetCheckResult(
                asset_key=asset_key,
                check_name=check_name,
                passed=check.passed,
                severity=dagster_check_severity(check),
                metadata=check_metadata(check),
            )

    # Drift events → AssetObservation. Drift is a structural change, not a
    # pass/fail check, so observation is the correct primitive.
    for run_result in results:
        yield from drift_observations(run_result, key_resolver=selected_resolver)

    # Anomalies → AssetCheckResult with severity WARN. The check name is
    # pre-declared in DEFAULT_CHECK_NAMES so the spec is visible in the UI
    # before any run. A table with no anomaly gets its verdict from
    # `anomaly_evaluation_results` below, not from a placeholder — this check
    # left PASS_BY_ABSENCE_CHECK_NAMES, so its placeholder now reports
    # `passed=False` (#1790).
    for run_result in results:
        for anomaly_result in anomaly_check_results(run_result, key_resolver=selected_resolver):
            spec_key = (anomaly_result.asset_key, ANOMALY_CHECK_NAME)
            if spec_key not in declared_checks:
                continue
            if spec_key in yielded_checks:
                _log.debug(
                    "Skipping duplicate row_count_anomaly emission for %s "
                    "(already yielded earlier in this op)",
                    anomaly_result.asset_key,
                )
                continue
            yielded_checks.add(spec_key)
            yield anomaly_result

    # The verdict for every OTHER table the detector considered: evaluated and
    # clean, or not evaluated and why. Yielded after the anomalies so a table
    # that has one keeps its `passed=False` — the dedup below drops the pass
    # this would otherwise add for the same (asset, check) pair (#1790).
    for run_result in results:
        for evaluation_result in anomaly_evaluation_results(
            run_result, key_resolver=selected_resolver
        ):
            spec_key = (evaluation_result.asset_key, ANOMALY_CHECK_NAME)
            if spec_key not in declared_checks or spec_key in yielded_checks:
                continue
            yielded_checks.add(spec_key)
            yield evaluation_result

    # Model-failure containment → AssetObservation. A model in ``contained``
    # was withheld this run because an upstream failed (or was itself withheld)
    # and ``[resilience] contain_failures`` continued the disjoint subgraphs —
    # the blast radius of the failures in ``errors``. This is the deliberate
    # INVERSE of the empty-output emission below: a contained model was NOT
    # built, so we must NOT stamp a (fake-green) MaterializeResult on it. Left
    # unmaterialized, a same-run downstream that depends on it correctly
    # cascade-skips (``can_subset`` does not prune unyielded deps) — the blast
    # radius stays visible instead of being masked. We surface the *reason*
    # (blocked_by / unblock_hint) as an ``AssetObservation`` — the same
    # non-materializing primitive used for drift — so the containment shows up
    # on the asset timeline. ``contained.model`` is a single model name, so it
    # resolves through the same string resolver as drift/anomaly. The resolved
    # keys are collected so the guards below can (1) exclude them from the
    # empty-output pass and (2) enrich their declared checks' placeholders.
    #
    # This only covers the buffered/streaming ``_emit_results`` path. Pipes mode
    # (``execution_mode="pipes"``) never reaches here — it emits over the Pipes
    # wire, which reports only what the engine copied and so cannot tell a
    # contained model apart from an absent one (the same constraint
    # ``_validate_satisfy_empty_outputs`` cites). dag_mode is a separate emission
    # path. Neither is wired for containment.
    contained_by_key: dict[dg.AssetKey, ContainedModel] = {}
    for run_result in results:
        for contained in run_result.contained:
            asset_key = selected_resolver(contained.model)
            if asset_key is None:
                continue
            if asset_key in contained_by_key:
                # Same model withheld across two results in this op — keep the
                # first, mirroring the first-wins dedup on materializations.
                continue
            contained_by_key[asset_key] = contained
            yield dg.AssetObservation(
                asset_key=asset_key,
                description=(
                    f"Withheld by failure containment — blocked by "
                    f"{', '.join(contained.blocked_by) or 'an upstream failure'}"
                ),
                metadata={
                    "rocky/contained": dg.MetadataValue.bool(True),
                    "rocky/blocked_by": dg.MetadataValue.text(", ".join(contained.blocked_by)),
                    "rocky/unblock_hint": dg.MetadataValue.text(contained.unblock_hint),
                },
            )

    # Empty-output satisfaction (opt-in). For a subset / partition run, emit
    # a zero-row MaterializeResult for every selected key that was neither
    # copied nor errored, so a same-run downstream depending on it isn't
    # wholesale-skipped by the executor. Errored keys are subtracted so a
    # failed copy stays a visible, retriable skip rather than a fake-green
    # zero. Computed AFTER the dedup'd materialization loop, so it only ever
    # covers keys with no real result (preserving the first-wins guard).
    #
    # Safety guard: the no-fake-green guarantee rests on the engine itemising
    # *every* failed table in ``errors`` (with an ``asset_key``) so it can be
    # subtracted — the current engine sets ``tables_failed = errors.len()``
    # from one source (run.rs). If a result reports more failures than it
    # itemises (e.g. an older binary that emits the ``tables_failed`` count
    # but not per-table ``errors``), we cannot tell which absent key is
    # actually a hidden failure — so we skip the empty-emit for that whole
    # batch and let the downstream skip exactly as today. A visible skip
    # beats a zero-row success that masks a failure.
    # Tables the engine pruned as unchanged since the last successful copy
    # (`prune_unchanged`). They emit no materialization but are not failures:
    # treat them as unchanged — a distinct zero-row continuity stamp, and their
    # declared checks keep their prior result rather than flipping to a WARN
    # placeholder (see `_emit_placeholder_checks`).
    pruned_keys = {
        remap(et.asset_key)
        for r in results
        for et in r.excluded_tables
        if et.reason == "unchanged_since_last_copy"
    } & selected_keys

    if satisfy_empty_outputs and run_incomplete:
        errored_keys = {remap(err.asset_key) for r in results for err in r.errors}
        yield from _empty_output_results(
            pruned_keys - materialized_keys - errored_keys - set(contained_by_key),
            pruned_keys,
        )
    elif satisfy_empty_outputs:
        unattributable = any(r.tables_failed > len(r.errors) for r in results)
        if unattributable:
            _log.warning(
                "satisfy_empty_outputs: a rocky run reported more failures "
                "(tables_failed) than it itemised in `errors`, so failed tables "
                "cannot be excluded from the empty-output emission. Skipping the "
                "empty-output pass for this op — same-run downstreams will skip "
                "as before — rather than risk stamping a zero-row success on a "
                "table that actually failed. Upgrade the rocky engine to a build "
                "that itemises every failed table."
            )
        else:
            errored_keys = {remap(err.asset_key) for r in results for err in r.errors}
            # Subtract contained keys too: a withheld model must stay
            # unmaterialized so the downstream cascade-skips, exactly as an
            # errored key does. Without this, the empty-output pass would stamp
            # a fake-green zero-row MaterializeResult on it and mask the blast
            # radius — the same invariant enforced for errored keys.
            empty_keys = selected_keys - materialized_keys - errored_keys - set(contained_by_key)
            yield from _empty_output_results(empty_keys, pruned_keys)
    elif pruned_keys:
        # Pruning produced skipped tables but there is no empty-output pass to
        # stamp them, so their assets aren't materialized this run and a same-run
        # downstream will skip. Make the coupling visible.
        _log.warning(
            "prune_unchanged skipped %d table(s) this run, but satisfy_empty_outputs "
            "is off — their assets are not materialized, so same-run downstreams will "
            "skip. Enable satisfy_empty_outputs (streaming mode) to emit the zero-row "
            "continuity signal for pruned tables.",
            len(pruned_keys),
        )

    yield from _emit_placeholder_checks(
        check_specs=check_specs,
        selected_keys=selected_keys,
        yielded_checks=yielded_checks,
        materialized_keys=materialized_keys,
        pruned_keys=pruned_keys,
        contained_by_key=contained_by_key,
        instance=instance,
        log=log or _log,
    )

    # THE BACKSTOP (#1728). Raised after every event above is yielded, the same
    # ordering `_emit_derived_model_results` uses for containment: the step's
    # real results are recorded first, then it fails.
    #
    # The engine failed this run on its checks. `RockyClient.run` passes
    # `allow_partial=True`, so that exit 2 comes back as a parsed result rather
    # than raising — and if the failing check could not be reported as an asset
    # check, the step finished GREEN while the engine said it had failed.
    #
    # Deliberately narrow, so it never fires on the ordinary shape: if any
    # failing AssetCheckResult was yielded, the gate is already visible in the
    # UI and on the asset's health, and this stays quiet. It fires only when the
    # gate stands and nothing in this step explains it — a group check whose
    # carrier sibling is outside the selection, a check whose spec was never
    # declared, or a resume that inherited a standing gate with clean
    # check_results of its own (#1720).
    gated = [r for r in results if r.check_gate_failed]
    if gated and not failing_checks_yielded and not run_incomplete:
        detail = (
            "\n\nFailing checks this step could not report as asset checks:\n  "
            + "\n  ".join(unreported_failures)
            if unreported_failures
            else (
                "\n\nNo failing check reached this step at all. Either the failing "
                "check's asset is outside this step's selection, its spec was never "
                "declared, or this run inherited a standing gate from the run it "
                "resumed (its own check_results are clean in that case)."
            )
        )
        raise dg.Failure(
            description=(
                "Rocky failed this run on its checks (check_gate_failed), but no failing "
                "asset check in this step explains it — so the step would otherwise have "
                "finished successfully. Refusing to report green on a run the engine "
                "gated." + detail
            ),
        )


def _empty_output_results(
    empty_keys: Iterable[dg.AssetKey],
    pruned_keys: AbstractSet[dg.AssetKey] = frozenset(),
) -> Iterator[dg.MaterializeResult]:
    """Yield a zero-row, dependency-satisfying result per absent key.

    Each carries :data:`EMPTY_FOR_PARTITION_METADATA_KEY` ``=True`` (and a
    human-readable reason) so consumers and the Dagster UI can tell it apart
    from a real copy, plus ``dagster/row_count=0`` for Insights. Keys are
    yielded in a deterministic (sorted) order so the emitted event stream
    doesn't depend on set-iteration order. The caller is responsible for
    having already removed copied and errored keys from ``empty_keys``.

    Keys in ``pruned_keys`` were skipped by ``prune_unchanged`` because the
    source was unchanged since the last copy — a different situation from a
    genuinely absent/empty table, so they carry a distinct reason and a
    ``rocky/pruned_unchanged`` flag. The prior copy's data still stands.
    """
    for key in sorted(empty_keys, key=lambda k: k.to_user_string()):
        pruned = key in pruned_keys
        reason = (
            "source unchanged since last copy — pruned by prune_unchanged; prior data stands"
            if pruned
            else "no rows copied for this partition (table absent or empty in the filtered run)"
        )
        yield dg.MaterializeResult(
            asset_key=key,
            metadata={
                EMPTY_FOR_PARTITION_METADATA_KEY: dg.MetadataValue.bool(True),
                "rocky/reason": dg.MetadataValue.text(reason),
                "rocky/pruned_unchanged": dg.MetadataValue.bool(pruned),
                "dagster/row_count": dg.MetadataValue.int(0),
            },
        )


def _build_table_resolver(
    rocky_key_to_dagster_key: dict[tuple[str, ...], dg.AssetKey],
    selected_keys: set[dg.AssetKey],
) -> Callable[[str], dg.AssetKey | None]:
    """Return a resolver that maps Rocky table identifiers to selected keys.

    Rocky's drift/anomaly events identify tables by a single string that
    may be the bare table name, ``schema.table``, or
    ``catalog.schema.table``. The resolver:

    1. Splits the identifier on ``.`` and tries each trailing tuple
       against ``rocky_key_to_dagster_key``.
    2. Falls back to matching by the last path segment.
    3. Filters the result through ``selected_keys`` so partial-subset
       runs don't emit events for unselected tables.

    Returns ``None`` for any unresolvable or unselected table.
    """

    def resolve(table_name: str) -> dg.AssetKey | None:
        parts = table_name.split(".")
        for start in range(len(parts)):
            tup = tuple(parts[start:])
            if tup in rocky_key_to_dagster_key:
                key = rocky_key_to_dagster_key[tup]
                return key if key in selected_keys else None
        # Fallback: match by last path segment, but only if unique. When two
        # translator-mapped tables share the same last segment (e.g. the same
        # connector loaded under multiple region prefixes), an arbitrary
        # dict-iteration winner would silently collapse distinct Rocky tables
        # onto one Dagster asset — which causes DagsterInvariantViolationError
        # downstream once both emit a check/anomaly/drift event in the same op.
        last = parts[-1]
        candidates = [
            key
            for tup, key in rocky_key_to_dagster_key.items()
            if tup and tup[-1] == last and key in selected_keys
        ]
        if len(candidates) == 1:
            return candidates[0]
        if len(candidates) > 1:
            _log.warning(
                "Ambiguous Rocky table identifier %r: matched %d translator-mapped keys "
                "via last-segment fallback. Refusing to guess; dropping event. "
                "Adopters can disambiguate by emitting the schema-qualified "
                "(schema.table) or catalog-qualified (catalog.schema.table) form, "
                "which the trailing-tuple lookup resolves deterministically.",
                table_name,
                len(candidates),
            )
        return None

    return resolve


def _latest_completed_check_verdict(
    instance: dg.DagsterInstance | None,
    check_key: dg.AssetCheckKey,
) -> tuple[bool, dg.AssetCheckSeverity] | None:
    """Return ``(passed, severity)`` from the last completed evaluation of ``check_key``.

    Backs the pruned-table placeholder in :func:`_emit_placeholder_checks`: a
    ``prune_unchanged`` skip must carry the prior verdict forward, not stamp an
    unconditional pass — the engine records the prune marker when the *copy*
    succeeds, before data checks run, so a failing check would otherwise be
    flipped green for as long as the source stays unchanged.

    Reads the event log via ``get_asset_check_execution_history`` with a
    completed-status filter instead of
    ``DagsterInstance.get_latest_asset_check_evaluation_record`` because the
    *current* run records a PLANNED row for every declared check at run
    creation — the unfiltered "latest" is therefore almost always this run's
    own PLANNED record, never the last real verdict.

    Returns ``None`` when there is no instance (direct ``_emit_results``
    calls), no completed evaluation on record, or the storage query fails —
    callers treat all three as "no prior verdict to carry forward".
    """
    if instance is None:
        return None
    try:
        records = instance.event_log_storage.get_asset_check_execution_history(
            check_key,
            limit=1,
            status={
                AssetCheckExecutionRecordStatus.SUCCEEDED,
                AssetCheckExecutionRecordStatus.FAILED,
            },
        )
    except Exception:
        # A placeholder must never crash the op — degrade to the no-prior
        # path (an explicit "no recorded result" pass) and leave a trail.
        _log.warning(
            "Could not read the prior evaluation for check %r on %s from the "
            "event log; emitting the pruned-table placeholder without a "
            "carried-forward verdict.",
            check_key.name,
            check_key.asset_key.to_user_string(),
            exc_info=True,
        )
        return None
    if not records:
        return None
    record = records[0]
    evaluation = record.evaluation
    if evaluation is None:
        # Completed records always carry an evaluation event per the storage
        # invariant; fall back to the row status if that ever changes.
        succeeded = record.status == AssetCheckExecutionRecordStatus.SUCCEEDED
        return succeeded, dg.AssetCheckSeverity.ERROR
    return evaluation.passed, evaluation.severity


def _pruned_check_placeholder(
    asset_key: dg.AssetKey,
    check_name: str,
    instance: dg.DagsterInstance | None,
) -> dg.AssetCheckResult:
    """The verdict for a declared check on a ``prune_unchanged``-pruned table.

    Carries the last completed evaluation forward (see
    :func:`_latest_completed_check_verdict`); with none on record, passes with
    an explicit "pruned before this check ever ran" status. Shared by the
    streaming placeholder pass and the Pipes path, where the engine names the
    prune as the ``pruned_unchanged`` not-evaluated cause (#2160).
    """
    prior = _latest_completed_check_verdict(instance, dg.AssetCheckKey(asset_key, check_name))
    if prior is None:
        return dg.AssetCheckResult(
            asset_key=asset_key,
            check_name=check_name,
            passed=True,
            description=(
                "source unchanged since last copy (prune_unchanged) — "
                "table was pruned before this check ever ran; no "
                "recorded result to carry forward"
            ),
            metadata={
                "status": dg.MetadataValue.text(
                    "not checked: source unchanged since last copy "
                    "(prune_unchanged) — no prior evaluation on record"
                ),
                "rocky/pruned_unchanged": dg.MetadataValue.bool(True),
            },
        )
    prior_passed, prior_severity = prior
    return dg.AssetCheckResult(
        asset_key=asset_key,
        check_name=check_name,
        passed=prior_passed,
        severity=prior_severity,
        description=(
            "source unchanged — not re-evaluated; carrying forward the last recorded result"
        ),
        metadata={
            "status": dg.MetadataValue.text(
                "not re-checked: source unchanged since last copy "
                "(prune_unchanged) — carrying forward the last "
                f"recorded result "
                f"({'passed' if prior_passed else 'failed'})"
            ),
            "rocky/pruned_unchanged": dg.MetadataValue.bool(True),
        },
    )


def _emit_placeholder_checks(
    *,
    check_specs: list[dg.AssetCheckSpec],
    selected_keys: set[dg.AssetKey],
    yielded_checks: set[tuple[dg.AssetKey, str]],
    materialized_keys: set[dg.AssetKey],
    pruned_keys: AbstractSet[dg.AssetKey] = frozenset(),
    contained_by_key: Mapping[dg.AssetKey, ContainedModel] = MappingProxyType({}),
    instance: dg.DagsterInstance | None = None,
    log: logging.Logger | dg.DagsterLogManager | None = None,
) -> Iterator[dg.AssetCheckResult]:
    """Emit placeholders for declared checks Rocky did not produce.

    Without these, Dagster logs "did not yield expected outputs" warnings
    for any pre-declared check that the actual run didn't cover.

    A check on a ``prune_unchanged``-pruned table is neither run nor a failure:
    the source is unchanged, so the last real evaluation still holds — and is
    what the placeholder must report. The prune marker is recorded when the
    *copy* succeeds, before data checks run, so the prior evaluation may well
    be a failure; carrying it forward (verdict + severity, read from
    ``instance`` via :func:`_latest_completed_check_verdict`) keeps a red check
    red instead of silently flipping it green. When no completed evaluation is
    on record (or no ``instance`` is available), the placeholder passes with an
    explicit "pruned before this check ever ran" status. Both variants carry
    ``rocky/pruned_unchanged=True`` so the UI can tell them from real
    evaluations.

    A GROUP check (a spec carrying :data:`GROUP_CHECK_METADATA_KEY` — today
    only ``cross_source_overlap``) is evaluated once for a whole sibling
    group, and the engine reports the verdict on ONE member: the first
    sibling it copied in that run (``run.rs`` attaches it to
    ``siblings[0]``). Which member that is depends on run order and on the
    subset, so it cannot be predicted when the specs are built — and the
    group does not run at all when fewer than two siblings are copied.

    Every other member gets **no result at all**, plus one INFO line naming
    the sibling that carried the verdict. Not a passing placeholder (that is
    the green verdict for a check that never ran, #1645/#1669), and not a
    failing one either: a three-sibling group would then show two warning
    failures on every run, for ever — the same "placeholder that reflects no
    evaluation" the original exclusion existed to avoid, only amber instead
    of green.

    Yielding nothing is Dagster's own way to say "planned, did not run".
    Dagster writes an ``ASSET_CHECK_EVALUATION_PLANNED`` record for every
    declared check in the step; a check with no evaluation keeps status
    ``PLANNED``, and ``AssetCheckExecutionRecord.resolve_status`` maps
    ``PLANNED`` on a finished, non-failed run to
    ``AssetCheckExecutionResolvedStatus.SKIPPED`` — "the run finished, didn't
    fail, but the check didn't execute". So the run records a SKIP for this
    check, and the last real verdict stays attached to the earlier run id it
    came from. Verified by probe on Dagster 1.13.17, not assumed.

    This branch runs BEFORE the pruned / contained branches: those explain
    why the ASSET was skipped, which is not why this CHECK has no verdict,
    and the pruned branch would otherwise carry a prior verdict forward as
    though it were this run's.

    A check on a model in ``contained_by_key`` was withheld by failure
    containment (its upstream failed). It is unmaterialized, so it would
    otherwise get the generic "table not materialized" WARN placeholder — which
    says nothing about *why*. Instead it reports the containment reason
    (``blocked_by`` / ``unblock_hint``) so the check surfaces the blast-radius
    cause, mirroring the pruned-table special-case above. Still ``passed=False``
    / WARN — the model was not built and the check did not run; the hard error
    lives on the root-cause asset in ``errors``.
    """
    # Which asset carried each check's verdict this run — the sibling the
    # engine reported a group check on. Built once, not scanned per spec.
    carriers_by_check_name: dict[str, list[dg.AssetKey]] = defaultdict(list)
    for yielded_key, yielded_name in yielded_checks:
        carriers_by_check_name[yielded_name].append(yielded_key)

    for cs in check_specs:
        if cs.asset_key not in selected_keys:
            continue
        if (cs.asset_key, cs.name) in yielded_checks:
            continue

        if cs.metadata.get(GROUP_CHECK_METADATA_KEY):
            carriers = sorted(
                key.to_user_string()
                for key in carriers_by_check_name.get(cs.name, ())
                if key != cs.asset_key
            )
            where = (
                f"this run evaluated it on {', '.join(carriers)}"
                if carriers
                else "it was not evaluated in this run"
            )
            (log or _log).info(
                f"Group check {cs.name!r} has no verdict for "
                f"{cs.asset_key.to_user_string()!r}: {where}. Rocky evaluates "
                f"a cross-source overlap once for the whole sibling group and "
                f"reports it on the sibling it copied first; it does not run "
                f"at all when fewer than two siblings are copied. Dagster "
                f"records the check as skipped for this run."
            )
            continue

        contained = contained_by_key.get(cs.asset_key)
        if contained is not None:
            blocked = ", ".join(contained.blocked_by) or "an upstream failure"
            status = f"not checked: model withheld by failure containment (blocked by {blocked})"
            if contained.unblock_hint:
                status = f"{status} — {contained.unblock_hint}"
            yield dg.AssetCheckResult(
                asset_key=cs.asset_key,
                check_name=cs.name,
                passed=False,
                severity=dg.AssetCheckSeverity.WARN,
                metadata={"status": dg.MetadataValue.text(status)},
            )
            continue

        if cs.asset_key in pruned_keys:
            yield _pruned_check_placeholder(cs.asset_key, cs.name, instance)
            continue

        materialized = cs.asset_key in materialized_keys
        if not materialized:
            reason = "table not materialized"
            severity = dg.AssetCheckSeverity.WARN
            passed = False
        elif cs.name in PASS_BY_ABSENCE_CHECK_NAMES:
            # An event check. No event means no anomaly, so silence IS the
            # clean verdict and the placeholder states it.
            reason = f"no {cs.name} reported by rocky"
            severity = dg.AssetCheckSeverity.WARN
            passed = True
        else:
            # A measurement the engine did not take. This used to report
            # `passed=True` on a materialized table, so a `row_count` switched
            # off in `rocky.toml` — or one the engine simply never emitted —
            # showed a green badge for a measurement nobody made (#1645). The
            # `status` metadata was already honest; the verdict was not, and
            # the badge shows the verdict.
            #
            # WARN, not ERROR: a missing measurement is a gap in evidence, not
            # a detected fault, and an unproduced check should not fail a run
            # that was otherwise fine.
            reason = f"not produced by rocky (check type: {cs.name})"
            severity = dg.AssetCheckSeverity.WARN
            passed = False

        yield dg.AssetCheckResult(
            asset_key=cs.asset_key,
            check_name=cs.name,
            passed=passed,
            severity=severity,
            metadata={"status": dg.MetadataValue.text(reason)},
        )
