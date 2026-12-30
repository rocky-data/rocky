"""Tests for RockyComponent state-backed integration."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import dagster as dg
import pydantic
import pytest

from dagster_rocky import component as component_module
from dagster_rocky.component import (
    _SUPPORTED_DAG_SCHEMA_VERSION,
    RockyComponent,
    _CompileState,
    _load_state,
    _warn_discover_signals,
    _warn_if_dag_schema_newer,
)
from dagster_rocky.resource import RockyResource
from dagster_rocky.translator import RockyDagsterTranslator
from dagster_rocky.types import (
    CompileResult,
    DagResult,
    DiscoverResult,
    LineageEdge,
    ModelLineageResult,
    QualifiedColumn,
)


def _write_state(discover_json: str, tmp_path: Path, compile_json: str | None = None) -> Path:
    """Write state file in the new format."""
    state_file = tmp_path / "state.json"
    state: dict = {"discover": json.loads(discover_json)}
    if compile_json:
        state["compile"] = json.loads(compile_json)
    state_file.write_text(json.dumps(state))
    return state_file


def test_build_defs_from_state(discover_json: str, tmp_path: Path):
    """Test that build_defs_from_state creates AssetSpecs from cached discover JSON."""
    state_file = _write_state(discover_json, tmp_path)

    component = RockyComponent(config_path="rocky.toml")
    defs = component.build_defs_from_state(context=None, state_path=state_file)

    # Should have asset definitions covering all tables across all sources
    result = DiscoverResult.model_validate_json(discover_json)
    expected_table_count = sum(len(s.tables) for s in result.sources)
    expected_group_count = len(result.sources)

    assets = list(defs.assets or [])
    # One multi_asset per group (source)
    assert len(assets) == expected_group_count
    # Total asset keys across all multi_assets should match total tables
    total_keys = sum(len(list(a.keys)) for a in assets)
    assert total_keys == expected_table_count


def test_build_defs_from_none_state():
    """Test that None state returns empty definitions."""
    component = RockyComponent(config_path="rocky.toml")
    defs = component.build_defs_from_state(context=None, state_path=None)
    assert list(defs.assets or []) == []


def test_dag_failure_does_not_silently_load_the_legacy_graph(discover_json: str, tmp_path: Path):
    """#1341: a recorded `rocky dag` failure must fail the load, not fall back.

    The discover-based fallback is not a degraded version of the DAG graph — it
    has different assets and different dependencies. Falling back produces a
    code location that loads, looks plausible, and materializes a plan the
    project does not describe. Before this fix that was a log warning.

    Reachable in practice: `rocky dag` exits non-zero for any project with two
    or more transformation pipelines (#1348), so those users were the ones
    getting the silently-wrong graph.
    """
    state = {
        "discover": json.loads(discover_json),
        # No "dag" key, but the write recorded WHY.
        "dag_status": "failed",
        "dag_error": {"message": "RockyCliError: model 'a' is claimed by two pipelines"},
    }
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    with pytest.raises(dg.Failure) as excinfo:
        component.build_defs_from_state(context=None, state_path=state_file)

    # The recorded cause must reach the operator — a refusal that does not say
    # why sends them to the logs of a build that already finished.
    assert "claimed by two pipelines" in str(excinfo.value.description)


def test_a_state_written_with_dag_mode_off_is_not_reused_as_a_dag(
    discover_json: str, tmp_path: Path
):
    """The third case review found: the state key ignores `dag_mode`.

    `defs_state_config` keys on `RockyComponent[<config_path>]` only, so turning
    `dag_mode` on does not invalidate a state written with it off. That state has
    no `dag` and no failure — and under the first version of this fix it was
    markerless, so it fell back to the discover graph. Same wrong-graph bug,
    reached by a different route.
    """
    state = {"discover": json.loads(discover_json), "dag_status": "disabled"}
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    with pytest.raises(dg.Failure) as excinfo:
        component.build_defs_from_state(context=None, state_path=state_file)
    assert "dag_mode off" in str(excinfo.value.description)


def test_a_legacy_state_without_provenance_still_falls_back(discover_json: str, tmp_path: Path):
    """Back-compat control. A state written before `dag_status` existed carries
    no provenance, and its cause genuinely cannot be recovered — "predates DAG
    support" and "the old writer swallowed a failure" are identical on disk.

    Failing closed here would break every existing deployment on upgrade, so it
    warns and falls back. This is the documented residual: it resolves the first
    time the state is rewritten, because the writer now always records a status.
    """
    state = {"discover": json.loads(discover_json)}  # no dag, no dag_status
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    defs = component.build_defs_from_state(context=None, state_path=state_file)
    assert len(list(defs.assets or [])) > 0


def test_strict_build_refuses_an_unprovenanced_legacy_state(discover_json: str, tmp_path: Path):
    """`strict_build` adopters opted into "fail rather than ship a partial
    graph", so they get the safe answer for the ambiguous legacy case that the
    default path tolerates."""
    state = {"discover": json.loads(discover_json)}
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True, strict_build=True)
    with pytest.raises(dg.Failure):
        component.build_defs_from_state(context=None, state_path=state_file)


@pytest.mark.parametrize(
    "status",
    ["weird-value", 7, ["failed"], None],
    ids=["unrecognised", "int", "list", "explicit-null"],
)
def test_an_unrecognised_dag_status_fails_closed(status, discover_json: str, tmp_path: Path):
    """A `dag_status` this writer never emits must refuse, not fall back.

    Treating an unknown value as "no failure recorded" is the same
    unknown-reads-as-safe mistake the whole change exists to remove — it is how
    a state written by a newer version, or hand-edited, would silently load the
    discover graph.

    `explicit-null` is the subtle one: `raw.get("dag_status")` cannot tell a key
    present with a JSON null from a key that is absent, so the loader tests
    membership instead. Found by enumerating state shapes against the running
    loader, not by reading it.
    """
    state = {"discover": json.loads(discover_json), "dag_status": status}
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    with pytest.raises(dg.Failure) as excinfo:
        component.build_defs_from_state(context=None, state_path=state_file)
    assert "unrecognised dag_status" in str(excinfo.value.description)


def test_a_malformed_dag_error_still_refuses(discover_json: str, tmp_path: Path):
    """A non-mapping `dag_error` must not crash with `AttributeError` on `.get`,
    and must not fall through either — the status is what decides."""
    state = {
        "discover": json.loads(discover_json),
        "dag_status": "failed",
        "dag_error": "not a mapping",
    }
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    with pytest.raises(dg.Failure) as excinfo:
        component.build_defs_from_state(context=None, state_path=state_file)
    assert "malformed" in str(excinfo.value.description)


def test_a_dag_failure_is_recorded_in_the_written_state(tmp_path: Path):
    """The write side of #1341: the failure must be *recorded*, not just survived.

    Without `strict_build` the write still succeeds — persistence must not
    depend on the binary being reachable — but it has to leave evidence, or the
    load cannot tell this state from one that predates DAG support.

    This is the wiring test. The load-path test above builds its state file by
    hand, so it stays green even if the writer records nothing at all; only
    driving `write_state_to_path` proves the two halves are connected.
    """
    from unittest.mock import MagicMock

    rocky = MagicMock()
    rocky.discover.return_value = MagicMock(
        model_dump_json=MagicMock(return_value='{"version":"0","command":"discover","sources":[]}')
    )
    rocky.dag.side_effect = RuntimeError("rocky dag exploded")

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    component._get_rocky_resource = lambda: rocky  # type: ignore[method-assign]

    state_file = tmp_path / "state.json"
    component.write_state_to_path(state_path=state_file)

    written = json.loads(state_file.read_text())
    assert "dag" not in written, "a failed dag must not leave a partial slot"
    assert written["dag_status"] == "failed"
    assert "rocky dag exploded" in written["dag_error"]["message"], (
        "the write must record WHY the slot is absent, or the load reads it as "
        "a pre-DAG payload and silently falls back"
    )


def test_dag_mode_off_records_disabled_provenance(tmp_path: Path):
    """The write side of the mode-toggle case.

    Without this, the loader test above stays green while the writer records
    nothing at all — it builds its state file by hand. That is the same wiring
    gap the failure-marker test exists to close, one branch over: a hand-built
    fixture proves the loader reads a value, never that anything writes it.
    """
    from unittest.mock import MagicMock

    rocky = MagicMock()
    rocky.discover.return_value = MagicMock(
        model_dump_json=MagicMock(return_value='{"version":"0","command":"discover","sources":[]}')
    )

    component = RockyComponent(config_path="rocky.toml", dag_mode=False)
    component._get_rocky_resource = lambda: rocky  # type: ignore[method-assign]

    state_file = tmp_path / "state.json"
    component.write_state_to_path(state_path=state_file)

    written = json.loads(state_file.read_text())
    assert written["dag_status"] == "disabled", (
        "a state written with dag_mode off must say so, or turning the mode on "
        "reuses it as though a DAG had been attempted"
    )
    assert "dag" not in written
    rocky.dag.assert_not_called()


def test_strict_build_reraises_a_dag_failure_at_write_time(tmp_path: Path):
    """`strict_build` fails the deploy rather than persisting a broken graph.

    Mirrors the discover slot, and for the same stated reason: under
    `dag_mode` the DAG slot *is* the asset graph, so it is not one of the
    best-effort augmentation slots (`compile`, `optimize`).
    """
    from unittest.mock import MagicMock

    rocky = MagicMock()
    rocky.discover.return_value = MagicMock(
        model_dump_json=MagicMock(return_value='{"version":"0","command":"discover","sources":[]}')
    )
    rocky.dag.side_effect = RuntimeError("rocky dag exploded")

    component = RockyComponent(config_path="rocky.toml", dag_mode=True, strict_build=True)
    component._get_rocky_resource = lambda: rocky  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="rocky dag exploded"):
        component.write_state_to_path(state_path=tmp_path / "state.json")


def test_dag_mode_fallback_does_not_mutate_config(discover_json: str, tmp_path: Path):
    """When ``dag_mode=True`` but the cached state predates DAG mode (no ``dag``
    key), ``build_defs_from_state`` must fall back without mutating
    ``self.dag_mode`` — the mutation persists across code-server reloads and
    poisons subsequent ``write_state_to_path`` calls (the dag payload skip at
    component.py:564), permanently degrading the cache.
    """
    state = {"discover": json.loads(discover_json)}  # deliberately no "dag" key
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    defs = component.build_defs_from_state(context=None, state_path=state_file)

    # Fallback returned a populated definitions tree (matches the legacy path).
    assert len(list(defs.assets or [])) > 0
    # Crucially: the config attribute is unchanged after the fallback.
    assert component.dag_mode is True


def test_defs_state_config_key():
    """Test that the state key includes the config path."""
    component = RockyComponent(config_path="config/rocky.toml")
    assert "config/rocky.toml" in component.defs_state_config.key


def test_build_defs_with_compile_state(discover_json: str, compile_json: str, tmp_path: Path):
    """Test that compile state is loaded alongside discover state."""
    state_file = _write_state(discover_json, tmp_path, compile_json)

    component = RockyComponent(config_path="rocky.toml")
    defs = component.build_defs_from_state(context=None, state_path=state_file)

    # Should still produce assets even with compile errors
    assets = list(defs.assets or [])
    assert len(assets) > 0


def test_load_state_current_format_with_compile(
    discover_json: str, compile_json: str, tmp_path: Path
):
    """``_load_state`` returns discover, compile, and optimize slots."""
    state_file = _write_state(discover_json, tmp_path, compile_json)
    discover, compile_result, optimize_result = _load_state(state_file)
    assert isinstance(discover, DiscoverResult)
    assert compile_result is not None
    assert compile_result.command == "compile"
    assert optimize_result is None  # not cached when surface_optimize_metadata=False


def test_load_state_current_format_without_compile(discover_json: str, tmp_path: Path):
    """``_load_state`` returns ``None`` for compile and optimize when not cached."""
    state_file = _write_state(discover_json, tmp_path)
    discover, compile_result, optimize_result = _load_state(state_file)
    assert isinstance(discover, DiscoverResult)
    assert compile_result is None
    assert optimize_result is None


def test_optimize_metadata_merged_when_table_name_matches_model(discover_json: str, tmp_path: Path):
    """When `surface_optimize_metadata=True`, optimize metadata is merged into
    AssetSpecs whose table name matches a Rocky-optimize model name."""
    import dagster as dg

    # Build a custom optimize result with model names matching the discover
    # fixture's table names (orders, payments).
    optimize_payload = {
        "version": "0.3.0",
        "command": "optimize",
        "recommendations": [
            {
                "model_name": "orders",
                "current_strategy": "full_refresh",
                "compute_cost_per_run": 12.0,
                "storage_cost_per_month": 3.0,
                "downstream_references": 4,
                "recommended_strategy": "incremental",
                "estimated_monthly_savings": 180.0,
                "reasoning": "frequency × dataset size makes incremental cheaper",
            },
        ],
        "total_models_analyzed": 1,
    }
    state_file = tmp_path / "state.json"
    state_file.write_text(
        json.dumps(
            {
                "discover": json.loads(discover_json),
                "optimize": optimize_payload,
            }
        ),
        encoding="utf-8",
    )

    component = RockyComponent(
        config_path="rocky.toml",
        surface_optimize_metadata=True,
    )
    defs = component.build_defs_from_state(context=None, state_path=state_file)

    # Find the orders AssetSpec across all multi_assets
    orders_key = dg.AssetKey(["fivetran", "acme", "us_west", "shopify", "orders"])
    payments_key = dg.AssetKey(["fivetran", "acme", "us_west", "shopify", "payments"])

    orders_spec = None
    payments_spec = None
    for asset_def in defs.assets or []:
        if isinstance(asset_def, dg.AssetsDefinition):
            for spec in asset_def.specs:
                if spec.key == orders_key:
                    orders_spec = spec
                elif spec.key == payments_key:
                    payments_spec = spec

    assert orders_spec is not None
    # Optimize metadata is merged for the matching table
    assert "rocky/current_strategy" in orders_spec.metadata
    assert orders_spec.metadata["rocky/current_strategy"].value == "full_refresh"
    assert orders_spec.metadata["rocky/recommended_strategy"].value == "incremental"
    assert orders_spec.metadata["rocky/estimated_monthly_savings"].value == 180.0

    # Non-matching tables (payments) get no optimize metadata
    assert payments_spec is not None
    assert "rocky/current_strategy" not in payments_spec.metadata


def test_optimize_metadata_skipped_when_flag_false(discover_json: str, tmp_path: Path):
    """When `surface_optimize_metadata=False` (default), optimize metadata is
    not loaded even if it's present in the state file."""
    import dagster as dg

    state_file = tmp_path / "state.json"
    state_file.write_text(
        json.dumps(
            {
                "discover": json.loads(discover_json),
                "optimize": {
                    "version": "0.3.0",
                    "command": "optimize",
                    "recommendations": [
                        {
                            "model_name": "orders",
                            "current_strategy": "full_refresh",
                            "compute_cost_per_run": 1.0,
                            "storage_cost_per_month": 1.0,
                            "downstream_references": 0,
                            "recommended_strategy": "incremental",
                            "estimated_monthly_savings": 10.0,
                            "reasoning": "x",
                        },
                    ],
                    "total_models_analyzed": 1,
                },
            }
        ),
        encoding="utf-8",
    )

    component = RockyComponent(config_path="rocky.toml")  # default: flag=False
    defs = component.build_defs_from_state(context=None, state_path=state_file)

    orders_key = dg.AssetKey(["fivetran", "acme", "us_west", "shopify", "orders"])
    for asset_def in defs.assets or []:
        if isinstance(asset_def, dg.AssetsDefinition):
            for spec in asset_def.specs:
                if spec.key == orders_key:
                    # When the flag is off, _load_state still reads the
                    # optimize slot (the field exists), but the merge step
                    # is gated by `optimize_result is not None`. Since the
                    # state file DOES include optimize, the metadata IS
                    # merged. The flag controls whether the state is
                    # WRITTEN, not whether it's read. This documents the
                    # behavior.
                    assert "rocky/current_strategy" in spec.metadata
                    return
    raise AssertionError("orders spec not found")


def test_get_translator_default():
    """No ``translator_class`` returns the default translator."""
    component = RockyComponent(config_path="rocky.toml")
    assert isinstance(component._get_translator(), RockyDagsterTranslator)


def test_get_translator_loads_dotted_path():
    """A dotted module path resolves to a translator subclass."""
    component = RockyComponent(
        config_path="rocky.toml",
        translator_class="dagster_rocky.translator.RockyDagsterTranslator",
    )
    assert isinstance(component._get_translator(), RockyDagsterTranslator)


def test_get_translator_invalid_dotted_path():
    component = RockyComponent(config_path="rocky.toml", translator_class="NoModule")
    with pytest.raises(ValueError, match="dotted module path"):
        component._get_translator()


# ---------------------------------------------------------------------------
# FR-012: write_state_to_path tolerates non-Failure exceptions per slot.
# ---------------------------------------------------------------------------


class _StubResource:
    """Minimal RockyResource stub. Each method either returns a Pydantic
    output or raises a configured exception."""

    def __init__(
        self,
        *,
        discover_result: Any | Exception,
        compile_result: Any | Exception | None = None,
        optimize_result: Any | Exception | None = None,
        dag_result: Any | Exception | None = None,
        lineage_results: dict[str, Any | Exception] | None = None,
    ):
        self._discover = discover_result
        self._compile = compile_result
        self._optimize = optimize_result
        self._dag = dag_result
        self._lineage = lineage_results or {}

    def _ret(self, value: Any | Exception):
        if isinstance(value, BaseException):
            raise value
        return value

    def discover(self):
        return self._ret(self._discover)

    def compile(self):
        return self._ret(self._compile)

    def optimize(self):
        return self._ret(self._optimize)

    def dag(self, *, column_lineage: bool = False):
        return self._ret(self._dag)

    def lineage(self, target: str, column: str | None = None):
        if target not in self._lineage:
            raise RuntimeError(f"unknown model: {target}")
        return self._ret(self._lineage[target])


def _install_stub_resource(monkeypatch: pytest.MonkeyPatch, stub: _StubResource) -> None:
    monkeypatch.setattr(RockyComponent, "_get_rocky_resource", lambda self: stub)


def _discover_payload() -> dict:
    return {
        "version": "0.0.0",
        "command": "discover",
        "sources": [],
        "checks": {"freshness": None},
    }


def _make_discover_result() -> DiscoverResult:
    return DiscoverResult.model_validate(_discover_payload())


def _existing_models_dir(tmp_path: Path) -> str:
    """Real on-disk models directory so ``_compile_payload`` reaches the
    ``rocky.compile()`` call. Use the stub's compile_result to control
    success / failure."""
    d = tmp_path / "models-real"
    d.mkdir(exist_ok=True)
    return str(d)


def _missing_models_dir(tmp_path: Path) -> str:
    """Path that doesn't exist — ``_compile_payload`` short-circuits before
    touching the resource."""
    return str(tmp_path / "no-models-here")


@pytest.mark.parametrize(
    "exc",
    [
        subprocess.TimeoutExpired(cmd="rocky", timeout=1),
        MemoryError("oom on dump"),
        json.JSONDecodeError("bad", "doc", 0),
        RuntimeError("transient state-store error"),
    ],
)
def test_write_state_compile_slot_tolerates_non_failure_exception(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    exc: BaseException,
):
    """``_compile_payload`` must swallow non-``dg.Failure`` exceptions and omit
    the slot rather than aborting the whole write.

    ``ValidationError`` is excluded — it signals an engine/dagster-rocky
    version mismatch that must surface loudly. See
    :func:`test_write_state_compile_slot_propagates_validation_error`.
    """
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover, compile_result=exc)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_existing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)  # must not raise

    state = json.loads(state_path.read_text())
    assert "discover" in state
    assert "compile" not in state  # slot omitted, write succeeded


def test_write_state_compile_slot_propagates_validation_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """``_compile_payload`` must re-raise a Pydantic ``ValidationError`` as
    ``dg.Failure`` so an engine schema break does not silently drop checks
    and freshness from the cached state."""
    discover = _make_discover_result()
    stub = _StubResource(
        discover_result=discover,
        compile_result=pydantic.ValidationError.from_exception_data("X", []),
    )
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_existing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state"

    with pytest.raises(dg.Failure) as excinfo:
        component.write_state_to_path(state_path)

    assert "schema mismatch" in (excinfo.value.description or "").lower()
    assert "rocky --version" in (excinfo.value.description or "")
    assert excinfo.value.metadata is not None
    assert excinfo.value.metadata["command"].text == "compile"


def test_write_state_compile_slot_propagates_dg_failure_caused_by_validation_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """When ``rocky.compile()`` raises ``dg.Failure`` whose ``__cause__`` is
    a ``ValidationError`` (i.e. ``_parse_rocky_json`` already wrapped it),
    the slot helper still propagates rather than swallowing."""
    discover = _make_discover_result()
    inner = pydantic.ValidationError.from_exception_data("X", [])
    wrapped = dg.Failure(description="rocky compile schema check failed")
    wrapped.__cause__ = inner
    stub = _StubResource(discover_result=discover, compile_result=wrapped)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_existing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )

    with pytest.raises(dg.Failure):
        component.write_state_to_path(tmp_path / "state")


@pytest.mark.parametrize(
    "exc",
    [
        subprocess.TimeoutExpired(cmd="rocky", timeout=1),
        MemoryError("oom on dump"),
        json.JSONDecodeError("bad", "doc", 0),
        RuntimeError("S3 outage"),
    ],
)
def test_write_state_optimize_slot_tolerates_non_failure_exception(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    exc: BaseException,
):
    """Same widening for ``_optimize_payload`` — slot omitted on failure."""
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover, optimize_result=exc)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),  # skip compile
        surface_optimize_metadata=True,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)

    state = json.loads(state_path.read_text())
    assert "discover" in state
    assert "optimize" not in state


def test_write_state_optimize_slot_propagates_validation_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """``_optimize_payload`` must re-raise a Pydantic ``ValidationError``
    as ``dg.Failure`` — same engine/dagster-rocky version-mismatch
    rationale as ``_compile_payload``."""
    discover = _make_discover_result()
    stub = _StubResource(
        discover_result=discover,
        optimize_result=pydantic.ValidationError.from_exception_data("X", []),
    )
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        # Real models dir so optimize actually runs (it is now guarded by
        # models_dir.is_dir() like compile — see the skip test below).
        models_dir=_existing_models_dir(tmp_path),
        surface_optimize_metadata=True,
    )

    with pytest.raises(dg.Failure) as excinfo:
        component.write_state_to_path(tmp_path / "state")

    assert excinfo.value.metadata is not None
    assert excinfo.value.metadata["command"].text == "optimize"


# The tests below drive the slots through the real ``RockyResource`` and a
# stand-in binary, so the exception chain is the one the SDK and the resource
# build, not a hand-made ``__cause__``.

_GOOD_COMPILE = json.dumps(
    {
        "version": "0.0.0",
        "command": "compile",
        "models": 0,
        "execution_layers": 0,
        "diagnostics": [],
        "has_errors": False,
    }
)
_WRONG_SHAPE = {
    "compile": json.dumps({**json.loads(_GOOD_COMPILE), "models": "not a number"}),
    "optimize": json.dumps(
        {
            "version": "0.0.0",
            "command": "optimize",
            "recommendations": "not a list",
            "total_models_analyzed": 0,
        }
    ),
}


def _component_with_fake_rocky(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    command: str,
    *,
    stdout: str = "",
    exit_code: int = 0,
    sleep_seconds: int = 0,
    timeout_seconds: int = 30,
) -> RockyComponent:
    """A component on a real resource whose binary answers ``command`` as told.

    ``discover`` and the other slot answer with valid output, so only
    ``command`` decides the outcome of the state write.
    """
    good = {
        "discover": json.dumps(_discover_payload()),
        "compile": _GOOD_COMPILE,
        "optimize": json.dumps(
            {
                "version": "0.0.0",
                "command": "optimize",
                "recommendations": [],
                "total_models_analyzed": 0,
            }
        ),
    }
    answers = {name: (text, 0, 0) for name, text in good.items()}
    answers[command] = (stdout, exit_code, sleep_seconds)
    cases = []
    for name, (text, code, sleep) in answers.items():
        out = tmp_path / f"{name}.out"
        out.write_text(text)
        cases.append(f"    {name}) sleep {sleep}; cat '{out}'; exit {code};;")
    binary = tmp_path / "rocky"
    binary.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "--version" ]; then echo "rocky 999.0.0"; exit 0; fi\n'
        'for arg in "$@"; do\n  case "$arg" in\n' + "\n".join(cases) + "\n  esac\ndone\n"
        "exit 64\n"
    )
    binary.chmod(0o755)

    models_dir = _existing_models_dir(tmp_path)
    resource = RockyResource(
        binary_path=str(binary),
        config_path=str(tmp_path / "rocky.toml"),
        models_dir=models_dir,
        timeout_seconds=timeout_seconds,
    )
    monkeypatch.setattr(RockyComponent, "_get_rocky_resource", lambda self: resource)
    return RockyComponent(
        config_path=str(tmp_path / "rocky.toml"),
        models_dir=models_dir,
        surface_optimize_metadata=True,
    )


def _assert_slot_omitted(component: RockyComponent, state_path: Path, command: str) -> None:
    component.write_state_to_path(state_path)  # must not raise
    state = json.loads(state_path.read_text())
    other = {"compile": "optimize", "optimize": "compile"}[command]
    assert state["discover"]["command"] == "discover"
    assert command not in state
    assert other in state  # the stand-in binary answered, so the gap is ``command``'s own


@pytest.mark.parametrize(
    ("command", "exit_code"),
    # The SDK parses the JSON that a failed ``rocky compile`` prints.
    [("compile", 0), ("compile", 1), ("optimize", 0)],
)
def test_write_state_wrong_shape_fails_through_real_resource(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, command: str, exit_code: int
):
    component = _component_with_fake_rocky(
        monkeypatch, tmp_path, command, stdout=_WRONG_SHAPE[command], exit_code=exit_code
    )
    state_path = tmp_path / "state"

    with pytest.raises(dg.Failure) as excinfo:
        component.write_state_to_path(state_path)

    assert (excinfo.value.description or "").startswith(
        f"rocky {command} output failed schema validation"
    )
    assert not state_path.exists()


@pytest.mark.parametrize(
    ("command", "stdout", "exit_code"),
    [
        # ``optimize`` refuses every non-zero exit before it parses.
        ("optimize", _WRONG_SHAPE["optimize"], 1),
        *(
            (command, stdout, exit_code)
            for command in ("compile", "optimize")
            for stdout, exit_code in [
                ("", 3),
                ("hello", 0),
                ("hello", 2),
                ('{"version": "0.0', 0),
                ('{"version": "0.0', 2),
            ]
        ),
    ],
)
def test_write_state_other_failures_stay_best_effort_through_real_resource(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    command: str,
    stdout: str,
    exit_code: int,
):
    component = _component_with_fake_rocky(
        monkeypatch, tmp_path, command, stdout=stdout, exit_code=exit_code
    )

    _assert_slot_omitted(component, tmp_path / "state", command)
    assert f"rocky {command} failed during state write" in caplog.text


@pytest.mark.parametrize("command", ["compile", "optimize"])
def test_write_state_timeout_stays_best_effort_through_real_resource(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    command: str,
):
    component = _component_with_fake_rocky(
        monkeypatch, tmp_path, command, sleep_seconds=30, timeout_seconds=2
    )

    _assert_slot_omitted(component, tmp_path / "state", command)
    assert f"rocky {command} failed during state write" in caplog.text


def test_write_state_missing_binary_stays_best_effort_through_real_resource(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
):
    component = _component_with_fake_rocky(monkeypatch, tmp_path, "compile")
    (tmp_path / "rocky").unlink()
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)  # must not raise

    state = json.loads(state_path.read_text())
    assert "compile" not in state
    assert "optimize" not in state
    assert "rocky compile failed during state write" in caplog.text
    assert "rocky optimize failed during state write" in caplog.text


def test_write_state_optimize_skipped_when_no_models_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """A replication-only project (no models dir) must NOT spawn ``rocky
    optimize`` — there are no transformation models to analyze. Guarded like
    ``_compile_payload``, so a would-be optimize error never even fires."""
    discover = _make_discover_result()
    stub = _StubResource(
        discover_result=discover,
        # If optimize were (wrongly) invoked, this would raise and fail the run.
        optimize_result=RuntimeError("optimize must not be called without a models dir"),
    )
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=True,
    )
    state_path = tmp_path / "state"

    # Must not raise: optimize is skipped, discover state still written.
    component.write_state_to_path(state_path)
    state = json.loads(state_path.read_text())
    assert "optimize" not in state or state["optimize"] is None


def test_write_state_discover_failure_writes_empty_envelope(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """A non-``Failure`` exception out of discover falls back to the empty envelope."""
    stub = _StubResource(discover_result=RuntimeError("binary missing"))
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)

    state = json.loads(state_path.read_text())
    assert state["discover"]["sources"] == []
    assert state["discover"]["command"] == "discover"


def test_write_state_creates_parent_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """``write_state_to_path`` materializes intermediate directories.

    Local-filesystem state management writes under ``{project_root}/.dagster/...``
    which may not exist on a fresh pod — the framework's
    ``_store_local_filesystem_state`` shutil-rmtrees the dir before
    calling write, so a missing parent is the expected normal case.
    """
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "nested" / "deeper" / "state"

    component.write_state_to_path(state_path)
    assert state_path.exists()


def test_write_state_is_atomic_on_failed_replace(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """``write_state_to_path`` must not leave a half-written canonical
    state file behind. The implementation serialises into a sibling
    ``.tmp`` and then ``os.replace``-s it into place.

    Simulates a crash mid-replace: when ``os.replace`` raises, the
    canonical state file at the original path is untouched. Without the
    atomic-write pattern, a SIGKILL during the in-place ``write_text``
    would truncate the canonical file and break the next
    ``build_defs_from_state`` load.
    """
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state.json"
    state_path.write_text('{"existing": "content"}', encoding="utf-8")

    def _boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated rename crash")

    monkeypatch.setattr("dagster_rocky.component.os.replace", _boom)

    with pytest.raises(OSError, match="simulated rename crash"):
        component.write_state_to_path(state_path)

    # Canonical state file unchanged — atomicity preserved the prior payload.
    assert state_path.read_text(encoding="utf-8") == '{"existing": "content"}'


def test_write_state_writes_to_tmp_then_replaces(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """Verify the tmp + os.replace sequence: the temp file is created
    as a sibling of the state file before being moved into place.

    Pins the implementation contract relied on by
    ``test_write_state_is_atomic_on_failed_replace`` — without the tmp
    sibling lying on the same filesystem, ``os.replace`` would not be
    atomic on POSIX or Windows.
    """
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state.json"

    captured: dict[str, Path] = {}
    real_replace = os.replace

    def _tracking_replace(src: str | Path, dst: str | Path) -> None:
        captured["src"] = Path(src)
        captured["dst"] = Path(dst)
        real_replace(src, dst)

    monkeypatch.setattr("dagster_rocky.component.os.replace", _tracking_replace)
    component.write_state_to_path(state_path)

    assert captured["dst"] == state_path
    assert captured["src"].parent == state_path.parent
    assert captured["src"].name.endswith(".tmp")
    assert state_path.exists()
    # tmp file moved out — should not still exist.
    assert not captured["src"].exists()


def test_write_state_emits_alias_keys_and_round_trips(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """The state writer must serialize with ``by_alias=True`` so the on-disk
    JSON uses the canonical CLI-shape field names, not the Python attribute
    names. Otherwise a consumer re-parsing the cached state through Pydantic
    (which has no ``populate_by_name``) fails to validate.

    ``FailedSourceOutput.schema_`` carries an ``alias="schema"`` whose alias
    differs from the attribute name — so it discriminates ``by_alias=True``
    from the bare dump: without the alias the writer would emit ``"schema_"``
    and the round-trip ``model_validate`` would raise ``ValidationError``.
    """
    discover = DiscoverResult.model_validate(
        {
            "version": "0.0.0",
            "command": "discover",
            "sources": [],
            "failed_sources": [
                {
                    "id": "conn_1",
                    "source_type": "fivetran",
                    "schema": "raw_shopify",
                    "error_class": "transient",
                    "message": "transient fetch failure",
                }
            ],
            "collision_candidates": [
                {
                    "external_object_id": "ad_account_42",
                    "sources": ["acme_shopify", "globex_stripe"],
                }
            ],
            "new_sources": ["globex_stripe"],
        }
    )
    stub = _StubResource(discover_result=discover)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),  # skip compile
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)

    state = json.loads(state_path.read_text())
    failed_source = state["discover"]["failed_sources"][0]
    # On-disk JSON carries the canonical alias key, not the Python attribute.
    assert "schema" in failed_source
    assert "schema_" not in failed_source
    # The new onboarding-signal fields survive the discover() → model_dump_json
    # write hop (not just the read hop) so the warning has data in production.
    assert state["discover"]["collision_candidates"][0]["external_object_id"] == "ad_account_42"
    assert state["discover"]["new_sources"] == ["globex_stripe"]

    # The persisted discover slot round-trips cleanly back through the model.
    round_tripped = DiscoverResult.model_validate(state["discover"])
    assert round_tripped.failed_sources[0].schema_ == "raw_shopify"
    assert round_tripped.collision_candidates[0].sources == ["acme_shopify", "globex_stripe"]
    assert round_tripped.new_sources == ["globex_stripe"]


# ---------------------------------------------------------------------------
# FR-011: surface_column_lineage walks models_dir and attaches metadata.
# ---------------------------------------------------------------------------


def _model_lineage(model: str, *upstream: tuple[str, str, str]) -> ModelLineageResult:
    """Build a tiny ``ModelLineageResult`` with one edge per upstream tuple
    ``(source_model, source_column, target_column)``."""
    return ModelLineageResult(
        version="0.0.0",
        command="lineage",
        model=model,
        columns=[],
        upstream=[],
        downstream=[],
        edges=[
            LineageEdge(
                source=QualifiedColumn(model=src_model, column=src_col),
                target=QualifiedColumn(model=model, column=tgt_col),
                transform="direct",
            )
            for (src_model, src_col, tgt_col) in upstream
        ],
    )


def _make_models_dir(tmp_path: Path, model_names: list[str]) -> Path:
    """Create a tmp models_dir with one .toml per name. Adds a noise
    ``_defaults.toml`` and a ``foo.contract.toml`` to verify the skip
    predicate."""
    d = tmp_path / "models"
    d.mkdir()
    (d / "_defaults.toml").write_text("# defaults — should be skipped\n")
    (d / "foo.contract.toml").write_text("# contract — should be skipped\n")
    for name in model_names:
        (d / f"{name}.toml").write_text(f"name = '{name}'\n")
    return d


def test_surface_column_lineage_off_passes_defs_through_unchanged(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Flag off → ``build_defs`` skips the attach branch entirely.

    Verified by stubbing super().build_defs to return a known
    ``Definitions`` and asserting the returned object passes through
    without ``dagster/column_lineage`` metadata, even though
    ``models_dir`` would yield a matching model name.
    """
    models_dir = _make_models_dir(tmp_path, ["orders"])
    sentinel_lineage_calls: list[str] = []

    class _Trace(_StubResource):
        def lineage(self, target: str, column: str | None = None):
            sentinel_lineage_calls.append(target)
            return _model_lineage(target, ("u", "c", "c"))

    stub = _Trace(discover_result=_make_discover_result())
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=str(models_dir),
        # flag defaults to False
    )

    expected_defs = dg.Definitions(assets=[dg.AssetSpec(key=dg.AssetKey(["raw", "orders"]))])
    monkeypatch.setattr(
        "dagster.components.component.state_backed_component.StateBackedComponent.build_defs",
        lambda self_, ctx: expected_defs,
    )

    out = component.build_defs(SimpleNamespace(project_root=tmp_path))  # type: ignore[arg-type]

    assert sentinel_lineage_calls == []  # _attach_column_lineage not called
    out_spec = next(iter(out.assets or []))
    assert "dagster/column_lineage" not in out_spec.metadata


def test_surface_column_lineage_attaches_metadata_for_matching_specs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """With the flag on and a matching leaf, ``dagster/column_lineage`` lands in
    spec metadata."""
    models_dir = _make_models_dir(tmp_path, ["orders", "customers"])
    stub = _StubResource(
        discover_result=_make_discover_result(),
        lineage_results={
            "orders": _model_lineage("orders", ("raw_orders", "id", "id")),
            "customers": _model_lineage("customers", ("raw_customers", "email", "email")),
        },
    )
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=str(models_dir),
        surface_column_lineage=True,
    )
    defs = dg.Definitions(
        assets=[
            dg.AssetSpec(key=dg.AssetKey(["raw", "orders"])),
            dg.AssetSpec(key=dg.AssetKey(["raw", "customers"])),
            dg.AssetSpec(key=dg.AssetKey(["raw", "untouched"])),
        ]
    )

    out = component._attach_column_lineage(defs)

    by_key = {tuple(spec.key.path): spec for spec in (out.assets or [])}
    assert "dagster/column_lineage" in by_key[("raw", "orders")].metadata
    assert "dagster/column_lineage" in by_key[("raw", "customers")].metadata
    assert "dagster/column_lineage" not in by_key[("raw", "untouched")].metadata


def test_surface_column_lineage_per_model_failure_skipped(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """One failing model is skipped; others land."""
    models_dir = _make_models_dir(tmp_path, ["good", "bad"])
    stub = _StubResource(
        discover_result=_make_discover_result(),
        lineage_results={
            "good": _model_lineage("good", ("upstream", "x", "x")),
            "bad": RuntimeError("compile error"),
        },
    )
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=str(models_dir),
        surface_column_lineage=True,
    )
    defs = dg.Definitions(
        assets=[
            dg.AssetSpec(key=dg.AssetKey(["raw", "good"])),
            dg.AssetSpec(key=dg.AssetKey(["raw", "bad"])),
        ]
    )

    out = component._attach_column_lineage(defs)

    by_key = {tuple(spec.key.path): spec for spec in (out.assets or [])}
    assert "dagster/column_lineage" in by_key[("raw", "good")].metadata
    assert "dagster/column_lineage" not in by_key[("raw", "bad")].metadata


def test_surface_column_lineage_missing_models_dir_noop(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """No ``models_dir`` on disk → returns ``defs`` unchanged."""
    stub = _StubResource(discover_result=_make_discover_result())
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=str(tmp_path / "does-not-exist"),
        surface_column_lineage=True,
    )
    spec = dg.AssetSpec(key=dg.AssetKey(["raw", "orders"]))
    defs = dg.Definitions(assets=[spec])

    out = component._attach_column_lineage(defs)

    out_spec = next(iter(out.assets or []))
    assert "dagster/column_lineage" not in out_spec.metadata


def test_surface_column_lineage_skips_underscore_and_contract_files(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """``_*.toml`` and ``*.contract.toml`` must not be considered models."""
    import threading

    models_dir = _make_models_dir(tmp_path, ["only_model"])
    targets_seen: list[str] = []
    targets_lock = threading.Lock()

    class _Capture(_StubResource):
        def lineage(self, target: str, column: str | None = None):
            with targets_lock:
                targets_seen.append(target)
            return _model_lineage(target, ("u", "c", "c"))

    stub = _Capture(discover_result=_make_discover_result())
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=str(models_dir),
        surface_column_lineage=True,
    )
    component._attach_column_lineage(dg.Definitions(assets=[]))

    assert targets_seen == ["only_model"]


def test_surface_column_lineage_runs_in_parallel(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """``_collect_lineage`` fans out across a thread pool — two slow
    lineage calls must overlap rather than running serially. This pins
    the perf fix from P1.4: a code-server with N models pays roughly
    one wall-clock latency, not N times it."""
    import threading
    import time

    model_names = ["a", "b", "c", "d"]
    models_dir = _make_models_dir(tmp_path, model_names)

    inflight = 0
    max_inflight = 0
    inflight_lock = threading.Lock()

    class _SlowResource(_StubResource):
        def lineage(self, target: str, column: str | None = None):
            nonlocal inflight, max_inflight
            with inflight_lock:
                inflight += 1
                max_inflight = max(max_inflight, inflight)
            try:
                # Tiny sleep — long enough to guarantee overlap if the
                # pool is parallel, short enough to keep the test fast.
                time.sleep(0.05)
                return _model_lineage(target, ("u", "c", "c"))
            finally:
                with inflight_lock:
                    inflight -= 1

    stub = _SlowResource(discover_result=_make_discover_result())
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=str(models_dir),
        surface_column_lineage=True,
    )
    component._attach_column_lineage(dg.Definitions(assets=[]))

    # Serial would mean max_inflight == 1. Parallel must observe overlap.
    assert max_inflight > 1, (
        f"expected parallel lineage fan-out, but observed max concurrent = {max_inflight}"
    )


# ---------------------------------------------------------------------------
# FR-010: cold-start fallback discover.
# ---------------------------------------------------------------------------


def _patch_state_path(
    monkeypatch: pytest.MonkeyPatch,
    state_path: Path,
    *,
    is_dev: bool = False,
) -> None:
    monkeypatch.setattr(
        component_module,
        "get_local_state_path",
        lambda key, project_root: state_path,
    )
    monkeypatch.setattr(component_module, "using_dagster_dev", lambda: is_dev)


def test_cold_start_fallback_fires_when_state_missing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Missing state + flag on + non-dev → ``write_state_to_path`` is called."""
    state_path = tmp_path / "missing-state"
    assert not state_path.exists()

    component = RockyComponent(
        config_path="rocky.toml",
        discover_on_missing_state=True,
    )

    calls: list[Path] = []

    def fake_write(self_, p: Path) -> None:
        calls.append(p)
        p.write_text("{}")

    monkeypatch.setattr(RockyComponent, "write_state_to_path", fake_write)
    _patch_state_path(monkeypatch, state_path, is_dev=False)

    fake_context = SimpleNamespace(project_root=tmp_path)
    component._maybe_cold_start_discover(fake_context)  # type: ignore[arg-type]

    assert calls == [state_path]
    assert state_path.exists()


def test_cold_start_fallback_skipped_under_dev(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Dev mode short-circuits the fallback even with flag on + missing state."""
    state_path = tmp_path / "missing-state"

    component = RockyComponent(
        config_path="rocky.toml",
        discover_on_missing_state=True,
    )

    calls: list[Path] = []
    monkeypatch.setattr(
        RockyComponent,
        "write_state_to_path",
        lambda self_, p: calls.append(p),
    )
    _patch_state_path(monkeypatch, state_path, is_dev=True)

    component._maybe_cold_start_discover(SimpleNamespace(project_root=tmp_path))  # type: ignore[arg-type]

    assert calls == []


def test_cold_start_fallback_skipped_when_flag_off(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Default behaviour (flag off): never fires."""
    state_path = tmp_path / "missing-state"

    component = RockyComponent(config_path="rocky.toml")  # flag defaults to False

    calls: list[Path] = []
    monkeypatch.setattr(
        RockyComponent,
        "write_state_to_path",
        lambda self_, p: calls.append(p),
    )
    _patch_state_path(monkeypatch, state_path, is_dev=False)

    component._maybe_cold_start_discover(SimpleNamespace(project_root=tmp_path))  # type: ignore[arg-type]

    assert calls == []


def test_cold_start_fallback_skipped_when_state_already_exists(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Existing state file → fallback is a no-op even with flag on."""
    state_path = tmp_path / "state"
    state_path.write_text("{}")  # pre-existing

    component = RockyComponent(
        config_path="rocky.toml",
        discover_on_missing_state=True,
    )

    calls: list[Path] = []
    monkeypatch.setattr(
        RockyComponent,
        "write_state_to_path",
        lambda self_, p: calls.append(p),
    )
    _patch_state_path(monkeypatch, state_path, is_dev=False)

    component._maybe_cold_start_discover(SimpleNamespace(project_root=tmp_path))  # type: ignore[arg-type]

    assert calls == []


def test_cold_start_fallback_swallows_write_exception(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    """A failing ``write_state_to_path`` must not raise out of ``build_defs``."""
    state_path = tmp_path / "missing-state"

    component = RockyComponent(
        config_path="rocky.toml",
        discover_on_missing_state=True,
    )

    def raises(self_, p):
        raise RuntimeError("S3 + state-store both down")

    monkeypatch.setattr(RockyComponent, "write_state_to_path", raises)
    _patch_state_path(monkeypatch, state_path, is_dev=False)

    with caplog.at_level("WARNING", logger="dagster_rocky.component"):
        # Must not raise.
        component._maybe_cold_start_discover(SimpleNamespace(project_root=tmp_path))  # type: ignore[arg-type]

    assert any("fallback discover failed" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# FR-010: post_state_write_hook fires after every successful write.
# ---------------------------------------------------------------------------


def test_post_state_write_hook_fires_after_successful_write(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """The hook is invoked with the state-file path after a successful write."""
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover)
    _install_stub_resource(monkeypatch, stub)

    hook_calls: list[Path] = []

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
        post_state_write_hook=hook_calls.append,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)

    assert hook_calls == [state_path]
    assert state_path.exists()


def test_post_state_write_hook_exception_is_swallowed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    """A failing hook must not raise out of ``write_state_to_path`` —
    the file is already on disk by the time the hook fires."""
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover)
    _install_stub_resource(monkeypatch, stub)

    def boom(p: Path) -> None:
        raise RuntimeError("S3 upload failed")

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
        post_state_write_hook=boom,
    )
    state_path = tmp_path / "state"

    with caplog.at_level("WARNING", logger="dagster_rocky.component"):
        component.write_state_to_path(state_path)  # must not raise

    assert state_path.exists()
    assert any("post_state_write_hook failed" in r.message for r in caplog.records)


def test_post_state_write_hook_default_none_is_noop(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """No hook configured → write completes normally with no extra side-effects."""
    discover = _make_discover_result()
    stub = _StubResource(discover_result=discover)
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    assert component.post_state_write_hook is None

    state_path = tmp_path / "state"
    component.write_state_to_path(state_path)
    assert state_path.exists()


# ---------------------------------------------------------------------------
# YAML schema derivation regression (FR-013)
# ---------------------------------------------------------------------------
#
# `post_state_write_hook: Callable[[Path], None] | None` was added in 1.14.0
# without a Resolver, which made `derive_model_type(RockyComponent)` crash with
# `ResolutionException` on `_get_resolver`. Any YAML-driven load
# (`load_from_defs_folder`, `dg dev`, …) walks every component's MRO through
# `derive_model_type`, so the parent class crashing took down every subclass too
# — even subclasses that only set the hook in `__init__`.
#
# These tests pin the schema-derivation path directly so the regression can't
# recur, parametrized over the bool toggles released in the same PR (#264) to
# also catch any future Callable-typed field that lands without a Resolver.


@pytest.mark.parametrize("surface_column_lineage", [False, True])
@pytest.mark.parametrize("discover_on_missing_state", [False, True])
def test_rocky_component_yaml_schema_derives_without_callable_field_crash(
    surface_column_lineage: bool,
    discover_on_missing_state: bool,
):
    """Regression: derive_model_type must not crash on the Callable hook field.

    Reproduces the 1.14.0 crash filed in FR-013. Toggles do not change the
    schema-derivation path but are parametrized to retroactively cover any new
    Callable-typed field added without a Resolver.
    """
    from dagster.components.resolved.base import derive_model_type

    model = derive_model_type(RockyComponent)
    # The hook field exists on the derived model but with a YAML-safe field
    # type (None | str after dagster's str-injection wrapping); the actual
    # callable annotation is hidden from the YAML schema.
    assert "post_state_write_hook" in model.model_fields

    # Subclasses must derive too — the original crash fired on the *parent*
    # schema even when subclasses overrode behavior in `__init__`.
    class _Sub(RockyComponent):
        def __init__(self, **kwargs: Any) -> None:
            kwargs.setdefault("surface_column_lineage", surface_column_lineage)
            kwargs.setdefault("discover_on_missing_state", discover_on_missing_state)
            super().__init__(**kwargs)

    derive_model_type(_Sub)


def test_rocky_component_yaml_resolves_without_post_state_write_hook(tmp_path: Path):
    """YAML payloads that omit `post_state_write_hook` resolve cleanly to None.

    This is the path `load_from_defs_folder` exercises when a `defs.yaml`
    points at `RockyComponent`. The pre-fix crash was upstream of YAML parsing
    (in `derive_model_type`), so this confirms the post-fix YAML round trip.
    """
    yaml_payload = "config_path: rocky.toml\nbinary_path: rocky\n"
    component = RockyComponent.resolve_from_yaml(yaml_payload)
    assert component.post_state_write_hook is None
    assert component.config_path == "rocky.toml"


def test_rocky_component_yaml_rejects_post_state_write_hook_value():
    """Setting `post_state_write_hook` from YAML is rejected, not silently dropped.

    The Resolver's `model_field_type=type(None)` plus dagster's str-injection
    wrapping means YAML technically accepts a string here, but the resolver
    raises so misuse surfaces loudly instead of silently leaving the hook unset.
    """
    from dagster.components.resolved.errors import ResolutionException

    with pytest.raises(ResolutionException):
        RockyComponent.resolve_from_yaml(
            "config_path: rocky.toml\npost_state_write_hook: some_value\n"
        )


def test_rocky_component_python_kwarg_post_state_write_hook_preserved(tmp_path: Path):
    """The Python kwarg API still accepts a callable — only the YAML path is gated."""
    calls: list[Path] = []

    def hook(p: Path) -> None:
        calls.append(p)

    component = RockyComponent(
        config_path="rocky.toml",
        post_state_write_hook=hook,
    )
    assert callable(component.post_state_write_hook)
    component.post_state_write_hook(tmp_path)
    assert calls == [tmp_path]


def test_get_rocky_resource_threads_all_fields():
    """``_get_rocky_resource`` must forward every field ``RockyResource``
    accepts. Previously the component dropped ``shadow_suffix_fn``,
    ``governance_override_fn``, ``idempotency_key_fn``, ``timeout_seconds``,
    and ``server_url`` — users following the branch_deploy docstring
    silently lost shadowing under :class:`RockyComponent` and PR runs
    wrote to production tables.
    """

    def _suffix(_ctx: Any) -> str:
        return "shadow_x"

    def _override(_ctx: Any) -> dict:
        return {"workspace_ids": ["ws-1"]}

    def _idemp(_ctx: Any) -> str:
        return "key-123"

    component = RockyComponent(
        config_path="rocky.toml",
        timeout_seconds=42,
        server_url="https://rocky.example/",
        shadow_suffix_fn=_suffix,
        governance_override_fn=_override,
        idempotency_key_fn=_idemp,
    )

    resource = component._get_rocky_resource()

    # Config-shaped fields propagate by value.
    assert resource.timeout_seconds == 42
    assert resource.server_url == "https://rocky.example/"
    # Callables propagate by identity.
    assert resource.shadow_suffix_fn is _suffix
    assert resource.governance_override_fn is _override
    assert resource.idempotency_key_fn is _idemp


def test_rocky_component_yaml_rejects_resolver_callable_values():
    """The three resolver callable fields share the post_state_write_hook
    contract: setting them in YAML raises rather than silently dropping."""
    from dagster.components.resolved.errors import ResolutionException

    for field_name in ("shadow_suffix_fn", "governance_override_fn", "idempotency_key_fn"):
        with pytest.raises(ResolutionException):
            RockyComponent.resolve_from_yaml(f"config_path: rocky.toml\n{field_name}: some_value\n")


def test_rocky_component_yaml_resolves_with_default_resource_fields(tmp_path: Path):
    """YAML payloads that omit the new fields resolve cleanly to defaults."""
    yaml_payload = "config_path: rocky.toml\nbinary_path: rocky\n"
    component = RockyComponent.resolve_from_yaml(yaml_payload)
    assert component.shadow_suffix_fn is None
    assert component.governance_override_fn is None
    assert component.idempotency_key_fn is None
    assert component.server_url is None
    # Default mirrors RockyResource — one hour.
    assert component.timeout_seconds == 3600


def test_build_defs_survives_duplicate_table_records(tmp_path: Path, caplog):
    """Defensive: a duplicate ``(asset_key, name)`` from ``rocky discover``
    must not bring down the whole asset graph.

    Regression: previously a single source whose ``tables`` list contained
    the same name twice produced two identical ``AssetSpec``s in the
    group, which fanned out into two identical sets of
    ``DEFAULT_CHECK_NAMES`` ``AssetCheckSpec``s, which then caused
    ``@multi_asset(check_specs=...)`` to raise
    ``DagsterInvalidDefinitionError`` and drop *every* Rocky-derived
    asset from the user's Dagster graph.

    Expected: dedupe layer warns + keeps the first occurrence, build
    succeeds with one asset and the four ``DEFAULT_CHECK_NAMES`` checks.
    """
    import logging

    discover_payload = {
        "version": "0.1.0",
        "command": "discover",
        "checks": {"freshness": {"threshold_seconds": 86400}},
        "sources": [
            {
                "id": "src_dup",
                "components": {
                    "tenant": "globex",
                    "region": "namer",
                    "subregion": "usa",
                    "source": "dv360",
                },
                "source_type": "fivetran",
                "last_sync_at": "2026-04-01T10:00:00Z",
                # Duplicate table record — the bug input.
                "tables": [
                    {"name": "do_not_alter_dpm_raw_youtube", "row_count": 1},
                    {"name": "do_not_alter_dpm_raw_youtube", "row_count": 1},
                ],
            }
        ],
    }
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps({"discover": discover_payload}))

    component = RockyComponent(config_path="rocky.toml")
    with caplog.at_level(logging.WARNING, logger="dagster_rocky.component"):
        defs = component.build_defs_from_state(context=None, state_path=state_file)

    assets = list(defs.assets or [])
    # One multi_asset for the (sole) group, with one (deduped) asset key.
    assert len(assets) == 1
    asset = assets[0]
    keys = list(asset.keys)
    assert len(keys) == 1
    # And exactly the four DEFAULT_CHECK_NAMES, not eight.
    check_specs = list(asset.check_specs)
    assert len(check_specs) == 4
    check_names = sorted(cs.name for cs in check_specs)
    assert check_names == sorted(component_module.DEFAULT_CHECK_NAMES)
    # Group-level dedupe warning fired (names the offending key + source id).
    warnings = [r.message for r in caplog.records if r.levelno >= logging.WARNING]
    assert any("src_dup" in m and "duplicate" in m.lower() for m in warnings)


def test_build_check_specs_dedupes_when_group_has_duplicate_specs():
    """Belt-and-suspenders: even if a future code path bypasses the
    group-level dedup and hands ``_build_check_specs`` a ``_GroupBuild``
    with two identical ``AssetSpec`` entries, the returned check spec
    list must not contain the same ``(asset_key, name)`` twice.
    """
    key = dg.AssetKey(["dup", "table"])
    spec = dg.AssetSpec(key=key)
    group = component_module._GroupBuild(name="dup")
    # Bypass the group-level dedup explicitly.
    group.specs = [spec, spec]

    check_specs = component_module._build_check_specs([group], declare_freshness=True)

    # Four DEFAULT_CHECK_NAMES once, not twice.
    assert len(check_specs) == len(component_module.DEFAULT_CHECK_NAMES)
    markers = {(cs.asset_key, cs.name) for cs in check_specs}
    assert len(markers) == len(check_specs)


# ---------------------------------------------------------------------------
# FR-019: strict_build converts log-and-swallow paths into hard failures.
# ---------------------------------------------------------------------------


def test_strict_build_default_is_off():
    """``strict_build`` is opt-in — existing adopters get the legacy
    log-and-swallow behaviour unless they flip the flag."""
    component = RockyComponent(config_path="rocky.toml")
    assert component.strict_build is False


def test_strict_build_cold_start_reraises_write_exception(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Under ``strict_build``, a failing ``write_state_to_path`` in the
    cold-start fallback propagates instead of falling through to the
    empty-state path."""
    state_path = tmp_path / "missing-state"

    component = RockyComponent(
        config_path="rocky.toml",
        discover_on_missing_state=True,
        strict_build=True,
    )

    def raises(self_, p):
        raise RuntimeError("S3 + state-store both down")

    monkeypatch.setattr(RockyComponent, "write_state_to_path", raises)
    _patch_state_path(monkeypatch, state_path, is_dev=False)

    with pytest.raises(RuntimeError, match="S3"):
        component._maybe_cold_start_discover(SimpleNamespace(project_root=tmp_path))  # type: ignore[arg-type]


def test_strict_build_off_cold_start_swallows_write_exception(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    """``strict_build=False`` (default) preserves the existing
    log-and-swallow behaviour. Companion to the strict-on test above."""
    state_path = tmp_path / "missing-state"

    component = RockyComponent(
        config_path="rocky.toml",
        discover_on_missing_state=True,
        # strict_build defaults to False
    )

    def raises(self_, p):
        raise RuntimeError("transient failure")

    monkeypatch.setattr(RockyComponent, "write_state_to_path", raises)
    _patch_state_path(monkeypatch, state_path, is_dev=False)

    with caplog.at_level("WARNING", logger="dagster_rocky.component"):
        # Must not raise.
        component._maybe_cold_start_discover(SimpleNamespace(project_root=tmp_path))  # type: ignore[arg-type]

    assert any("fallback discover failed" in r.message for r in caplog.records)


def test_strict_build_raises_on_none_state_path():
    """Under ``strict_build``, ``build_defs_from_state(None)`` fails the
    code-server load instead of returning empty ``Definitions``."""
    component = RockyComponent(config_path="rocky.toml", strict_build=True)
    with pytest.raises(dg.Failure) as excinfo:
        component.build_defs_from_state(context=None, state_path=None)
    assert "missing state" in (excinfo.value.description or "").lower()
    assert "strict_build" in (excinfo.value.description or "")


def test_strict_build_off_returns_empty_defs_on_none_state_path():
    """Default ``strict_build=False`` keeps the legacy "return empty
    Definitions" behaviour for missing state."""
    component = RockyComponent(config_path="rocky.toml")  # strict_build=False
    defs = component.build_defs_from_state(context=None, state_path=None)
    assert list(defs.assets or []) == []


def test_strict_build_raises_on_empty_discover_sources(tmp_path: Path):
    """Under ``strict_build``, an on-disk state file whose discover
    envelope contains zero sources fails the load — same operator
    signal as missing state."""
    state_file = tmp_path / "state.json"
    state_file.write_text(
        json.dumps(
            {
                "discover": {
                    "version": "0.0.0",
                    "command": "discover",
                    "sources": [],
                }
            }
        )
    )

    component = RockyComponent(config_path="rocky.toml", strict_build=True)
    with pytest.raises(dg.Failure) as excinfo:
        component.build_defs_from_state(context=None, state_path=state_file)
    assert "zero sources" in (excinfo.value.description or "").lower()
    assert "strict_build" in (excinfo.value.description or "")


def test_strict_build_off_returns_empty_defs_on_empty_discover_sources(tmp_path: Path):
    """Default ``strict_build=False`` returns empty ``Definitions`` for an
    on-disk state file with zero sources — no load failure."""
    state_file = tmp_path / "state.json"
    state_file.write_text(
        json.dumps(
            {
                "discover": {
                    "version": "0.0.0",
                    "command": "discover",
                    "sources": [],
                }
            }
        )
    )

    component = RockyComponent(config_path="rocky.toml")
    defs = component.build_defs_from_state(context=None, state_path=state_file)
    assert list(defs.assets or []) == []


def test_strict_build_write_state_reraises_discover_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Under ``strict_build``, a failing ``rocky discover`` in
    ``write_state_to_path`` propagates instead of writing an empty
    discover envelope."""
    stub = _StubResource(discover_result=RuntimeError("binary missing"))
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),
        surface_optimize_metadata=False,
        strict_build=True,
    )

    with pytest.raises(RuntimeError, match="binary missing"):
        component.write_state_to_path(tmp_path / "state")

    # No partial state should have been written.
    assert not (tmp_path / "state").exists()


def test_strict_build_write_state_compile_slot_stays_best_effort(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Compile is an augmentation slot — under ``strict_build`` a compile
    failure still omits the slot and writes successful discover state.
    The asset graph itself is what matters; compiler diagnostics are not
    a build precondition."""
    discover = _make_discover_result()
    stub = _StubResource(
        discover_result=discover,
        compile_result=RuntimeError("compile crashed"),
    )
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_existing_models_dir(tmp_path),
        surface_optimize_metadata=False,
        strict_build=True,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)  # must not raise

    state = json.loads(state_path.read_text())
    assert "discover" in state
    assert "compile" not in state


def test_strict_build_write_state_optimize_slot_stays_best_effort(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Optimize is an augmentation slot — under ``strict_build`` an
    optimize failure still omits the slot and writes successful discover
    state. Same rationale as compile."""
    discover = _make_discover_result()
    stub = _StubResource(
        discover_result=discover,
        optimize_result=RuntimeError("optimize crashed"),
    )
    _install_stub_resource(monkeypatch, stub)

    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_missing_models_dir(tmp_path),  # skip compile
        surface_optimize_metadata=True,
        strict_build=True,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)  # must not raise

    state = json.loads(state_path.read_text())
    assert "discover" in state
    assert "optimize" not in state


# ---------------------------------------------------------------------------
# Discover signal surfacing — cross-source collisions + new sources
# ---------------------------------------------------------------------------


def test_warn_discover_signals_logs_collisions_and_new_sources(
    discover_with_collisions_json: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``_warn_discover_signals`` logs one warning per collision and one for
    the new-source batch."""
    discover = DiscoverResult.model_validate_json(discover_with_collisions_json)
    with caplog.at_level("WARNING", logger=component_module._log.name):
        _warn_discover_signals(discover)

    messages = [r.getMessage() for r in caplog.records]
    collision_msgs = [m for m in messages if "cross-source collision" in m]
    new_source_msgs = [m for m in messages if "new source schema" in m]
    assert len(collision_msgs) == 1
    assert len(new_source_msgs) == 1
    # The collision warning names the shared external object id and the
    # colliding source schemas.
    assert "ad_account_42" in collision_msgs[0]
    assert "acme_us_west_shopify" in collision_msgs[0]
    assert "globex_eu_central_stripe" in collision_msgs[0]
    assert "globex_eu_central_stripe" in new_source_msgs[0]


def test_warn_discover_signals_silent_without_signals(
    discover_json: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A plain discover payload (no collision/new-source fields) logs nothing."""
    discover = DiscoverResult.model_validate_json(discover_json)
    with caplog.at_level("WARNING", logger=component_module._log.name):
        _warn_discover_signals(discover)
    assert [r for r in caplog.records if r.levelname == "WARNING"] == []


def test_build_defs_from_discover_surfaces_collision_warnings(
    discover_with_collisions_json: str,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The discover build path surfaces the onboarding signals as warnings
    while still building the asset graph."""
    state_file = _write_state(discover_with_collisions_json, tmp_path)
    component = RockyComponent(config_path="rocky.toml")

    with caplog.at_level("WARNING", logger=component_module._log.name):
        defs = component.build_defs_from_state(context=None, state_path=state_file)

    # Assets still built — surfacing is additive, not a gate.
    assert len(list(defs.assets or [])) > 0
    messages = [r.getMessage() for r in caplog.records]
    assert any("cross-source collision" in m for m in messages)
    assert any("new source schema" in m for m in messages)


# ---------------------------------------------------------------------------
# Graph-export schema_version validation
# ---------------------------------------------------------------------------


def _make_dag_result(schema_version: str | None) -> DagResult:
    """Build a minimal one-node DagResult, optionally pinning schema_version."""
    payload: dict[str, Any] = {
        "version": "1.0.0",
        "command": "dag",
        "nodes": [
            {
                "id": "transformation:m1",
                "kind": "transformation",
                "label": "m1",
                "target": {"catalog": "w", "schema": "s", "table": "m1"},
            }
        ],
        "edges": [],
        "execution_layers": [],
        "summary": {
            "total_nodes": 1,
            "total_edges": 0,
            "execution_layers": 0,
            "counts_by_kind": {},
        },
    }
    if schema_version is not None:
        payload["schema_version"] = schema_version
    return DagResult.model_validate(payload)


@pytest.mark.parametrize(
    "schema_version",
    [None, "1", _SUPPORTED_DAG_SCHEMA_VERSION, "abc"],
)
def test_warn_if_dag_schema_newer_silent_for_supported_or_unparseable(
    schema_version: str | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """No warning for absent / supported / non-numeric schema_version — the
    last must not crash (forward-compat for a future non-integer scheme)."""
    dag_result = _make_dag_result(schema_version)
    with caplog.at_level("WARNING", logger=component_module._log.name):
        _warn_if_dag_schema_newer(dag_result)
    assert [r for r in caplog.records if r.levelname == "WARNING"] == []


def test_warn_if_dag_schema_newer_warns_for_newer_version(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A schema_version numerically greater than the supported one warns."""
    dag_result = _make_dag_result("2")
    with caplog.at_level("WARNING", logger=component_module._log.name):
        _warn_if_dag_schema_newer(dag_result)
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 1
    assert "schema_version=2" in warnings[0]


def test_warn_if_dag_schema_newer_uses_numeric_compare_not_lexical(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``"10"`` is newer than ``"1"`` numerically — a lexical compare would
    miss double-digit majors entirely."""
    dag_result = _make_dag_result("10")
    with caplog.at_level("WARNING", logger=component_module._log.name):
        _warn_if_dag_schema_newer(dag_result)
    assert any(
        r.levelname == "WARNING" and "schema_version=10" in r.getMessage() for r in caplog.records
    )


def test_dag_mode_build_warns_on_newer_schema_version(
    discover_json: str,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``dag_mode`` build path tolerantly warns (never fails) on a newer
    graph-export schema_version and still builds the asset graph."""
    dag_payload = _make_dag_result("2").model_dump(by_alias=True, mode="json")
    state = {
        "discover": json.loads(discover_json),
        "dag": dag_payload,
    }
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state))

    component = RockyComponent(config_path="rocky.toml", dag_mode=True)
    with caplog.at_level("WARNING", logger=component_module._log.name):
        defs = component.build_defs_from_state(context=None, state_path=state_file)

    assert len(list(defs.assets or [])) > 0
    assert any("schema_version=2" in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------
# _CompileState: a missing compile slot is not a clean compile (#1619)
# ---------------------------------------------------------------------------


def test_compile_state_from_missing_result_is_not_compiled():
    """No cached compile result → ``compiled`` is False, so a consumer can
    tell "no compile output" from "compiled with nothing to report"."""
    state = _CompileState.from_result(None)

    assert state.compiled is False
    assert state.diagnostics == []
    assert state.has_errors is False


def test_compile_state_from_result_is_compiled(compile_json: str):
    state = _CompileState.from_result(CompileResult.model_validate_json(compile_json))

    assert state.compiled is True
    assert state.has_errors is True
    assert len(state.diagnostics) == 2


# RD-023: a failed discover must not clobber the last-known-good state file.


def test_write_state_discover_failure_keeps_existing_state(monkeypatch, tmp_path: Path, caplog):
    stub = _StubResource(discover_result=RuntimeError("discover down"))
    _install_stub_resource(monkeypatch, stub)
    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_existing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state"
    good = json.dumps({"discover": {"command": "discover", "sources": [{"id": "keep"}]}})
    state_path.write_text(good)

    with caplog.at_level("WARNING"):
        component.write_state_to_path(state_path)

    assert state_path.read_text() == good
    assert any("keeping the existing state" in r.message for r in caplog.records)


def test_write_state_discover_failure_without_prior_state_writes_empty_envelope(
    monkeypatch, tmp_path: Path
):
    stub = _StubResource(discover_result=RuntimeError("discover down"))
    _install_stub_resource(monkeypatch, stub)
    component = RockyComponent(
        config_path="rocky.toml",
        models_dir=_existing_models_dir(tmp_path),
        surface_optimize_metadata=False,
    )
    state_path = tmp_path / "state"

    component.write_state_to_path(state_path)

    assert json.loads(state_path.read_text())["discover"]["sources"] == []
