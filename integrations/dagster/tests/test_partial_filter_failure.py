"""A later ``rocky run`` failing must not lose the filters that already finished."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from dagster_rocky.component import RockyComponent
from dagster_rocky.resource import RockyResource
from dagster_rocky.types import RunResult

WEST = dg.AssetKey(["fivetran", "acme", "us_west", "shopify", "orders"])
EAST = dg.AssetKey(["fivetran", "acme", "us_east", "shopify", "orders"])


def _discover() -> dict:
    return {
        "version": "0.1.0",
        "command": "discover",
        "sources": [
            {
                "id": f"src_{region}",
                "components": {"tenant": "acme", "region": region, "source": "shopify"},
                "source_type": "fivetran",
                "tables": [{"name": "orders"}],
            }
            for region in ("us_west", "us_east")
        ],
    }


def _west_result() -> RunResult:
    return RunResult.model_validate(
        {
            "version": "0.3.0",
            "command": "run",
            "filter": "id=src_us_west",
            "duration_ms": 10,
            "tables_copied": 1,
            "tables_failed": 0,
            "materializations": [
                {
                    "asset_key": WEST.path,
                    "rows_copied": 1,
                    "duration_ms": 1,
                    "metadata": {"strategy": "full_refresh"},
                }
            ],
            "check_results": [
                {"asset_key": WEST.path, "checks": [{"name": "row_count", "passed": True}]}
            ],
            "permissions": {
                "grants_added": 0,
                "grants_revoked": 0,
                "catalogs_created": 0,
                "schemas_created": 0,
            },
            "drift": {"tables_checked": 0, "tables_drifted": 0, "actions_taken": []},
        }
    )


def _materialize(tmp_path: Path, **component_kwargs):
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps({"discover": _discover()}))
    component = RockyComponent(config_path="rocky.toml", **component_kwargs)
    defs = component.build_defs_from_state(context=None, state_path=state_file)
    with patch(
        "dagster_rocky.component._select_filters",
        return_value=["id=src_us_west", "id=src_us_east"],
    ):
        return dg.materialize(
            list(defs.assets or []),
            resources={"rocky": RockyResource(config_path="rocky.toml")},
            raise_on_error=False,
        )


def _failure_message(result) -> str:
    (failure,) = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    return str(failure.event_specific_data.user_failure_data) + str(
        failure.event_specific_data.error
    )


def _materialized(result) -> set[dg.AssetKey]:
    return {e.asset_key for e in result.get_asset_materialization_events()}


def _checks(result) -> dict[tuple[dg.AssetKey, str], bool]:
    return {(e.asset_key, e.check_name): e.passed for e in result.get_asset_check_evaluations()}


@pytest.mark.parametrize("satisfy_empty_outputs", [False, True])
def test_streaming_second_filter_raising_keeps_the_first(
    tmp_path: Path, satisfy_empty_outputs: bool
):
    with patch.object(
        RockyResource,
        "run_streaming",
        side_effect=[_west_result(), dg.Failure(description="second filter broke")],
    ):
        result = _materialize(tmp_path, satisfy_empty_outputs=satisfy_empty_outputs)

    assert not result.success
    assert "second filter broke" in _failure_message(result)
    # EAST was never built, so it gets no materialization, not even a zero-row one.
    assert _materialized(result) == {WEST}
    assert _checks(result)[(WEST, "row_count")] is True
    assert _checks(result).get((EAST, "row_count")) is not True


def test_streaming_first_filter_raising_reports_nothing(tmp_path: Path):
    with patch.object(
        RockyResource, "run_streaming", side_effect=dg.Failure(description="first broke")
    ):
        result = _materialize(tmp_path)

    assert not result.success
    assert "first broke" in _failure_message(result)
    assert _materialized(result) == set()
    assert _checks(result) == {}


def test_quota_breach_does_not_stamp_unreached_tables_empty(tmp_path: Path):
    from dagster_rocky.types import TableError  # noqa: PLC0415

    breached = _west_result()
    breached.errors = [TableError(asset_key=["x"], error="429", failure_kind="quota-exceeded")]
    breached.tables_failed = 1
    with patch.object(RockyResource, "run_streaming", return_value=breached):
        result = _materialize(tmp_path, satisfy_empty_outputs=True)

    assert not result.success
    assert _materialized(result) == {WEST}


def test_pipes_second_filter_raising_keeps_the_first(tmp_path: Path):
    invocation = MagicMock()
    invocation.get_results.return_value = [
        dg.MaterializeResult(asset_key=WEST),
        # Held until every filter has run, so a raise must still flush it.
        dg.AssetCheckResult(
            asset_key=WEST,
            check_name="row_count",
            passed=False,
            metadata={"rocky/not_evaluated_cause": "excluded"},
        ),
    ]
    with patch.object(
        RockyResource,
        "run_pipes",
        side_effect=[invocation, dg.Failure(description="second filter broke")],
    ):
        result = _materialize(tmp_path, execution_mode="pipes")

    assert not result.success
    assert "second filter broke" in _failure_message(result)
    assert _materialized(result) == {WEST}
    assert _checks(result) == {(WEST, "row_count"): False}
