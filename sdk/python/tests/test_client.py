"""Unit tests for RockyClient — argv construction, version gate, subprocess
plumbing, governance pre-flight, and HTTP fallback. All offline: the binary is
mocked at ``rocky_sdk.client.subprocess``.
"""

from __future__ import annotations

import io
import json
import signal
import subprocess
import threading
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

from rocky_sdk import RockyClient
from rocky_sdk.exceptions import (
    RockyBinaryNotFoundError,
    RockyCommandError,
    RockyGovernanceError,
    RockyOutputParseError,
    RockyPartialFailure,
    RockyServerError,
    RockyTimeoutError,
    RockyVersionError,
)

DISCOVER_JSON = '{"version": "1.0.0", "command": "discover", "sources": []}'


def _fake_popen(*, stdout: str = "", stderr: str = "", returncode: int = 0) -> MagicMock:
    """A Popen double whose stdout/stderr are line-iterable streams."""
    proc = MagicMock()
    proc.pid = 4321
    proc.stdout = io.StringIO(stdout)
    proc.stderr = io.StringIO(stderr)
    proc.returncode = returncode
    proc.wait.return_value = returncode
    return proc


@contextmanager
def _hung_popen(*, stderr: str = "slow\n"):
    """A Popen double that blocks in ``wait()`` until the watchdog kills it.

    Patches ``kill_process_group`` (so no real signal is sent) to release the
    blocked ``wait()`` with the POSIX SIGKILL exit status — the shape a genuine
    watchdog kill produces.
    """
    proc = MagicMock()
    proc.pid = 4321
    proc.stdout = io.StringIO("")
    proc.stderr = io.StringIO(stderr)
    killed = threading.Event()

    def _wait() -> int:
        killed.wait(timeout=30)  # released by the (patched) watchdog kill
        proc.returncode = -signal.SIGKILL
        return proc.returncode

    proc.wait.side_effect = _wait
    with (
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        patch("rocky_sdk.client.kill_process_group", side_effect=lambda _p: killed.set()),
    ):
        yield proc


def _client(**kwargs) -> RockyClient:
    client = RockyClient(binary_path="rocky", **kwargs)
    # Skip the lazy ``rocky --version`` round-trip for argv/subprocess tests.
    client._version_checked = True
    return client


# --------------------------------------------------------------------------- #
# argv construction
# --------------------------------------------------------------------------- #


def test_build_cmd_passes_an_explicit_state_path():
    client = _client(config_path="r.toml", state_path="s.redb")
    with patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"):
        cmd = client._build_cmd(["discover"])
    assert cmd == [
        "/bin/rocky",
        "--config",
        "r.toml",
        "--state-path",
        "s.redb",
        "--output",
        "json",
        "discover",
    ]


def test_build_cmd_omits_state_path_by_default():
    """With no ``state_path`` the engine resolves the state location itself."""
    client = _client(config_path="r.toml")
    with patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"):
        cmd = client._build_cmd(["discover"])
    assert cmd == ["/bin/rocky", "--config", "r.toml", "--output", "json", "discover"]


def test_build_cmd_uses_state_namespace_when_set():
    client = _client(state_namespace="tenant_a")
    with patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"):
        cmd = client._build_cmd(["state"])
    assert "--state-namespace" in cmd
    assert "tenant_a" in cmd
    assert "--state-path" not in cmd


def test_reconcile_watermark_builds_selected_dry_run_command():
    client = _client()
    payload = json.dumps(
        {
            "version": "1.75.0",
            "command": "state-reconcile-watermark",
            "pipeline": "bronze",
            "dry_run": True,
            "watermarks": [],
        }
    )
    with patch.object(client, "run_cli", return_value=payload) as run_cli:
        result = client.reconcile_watermark("bronze", tables=["wh.raw.orders"], dry_run=True)
    assert result.dry_run
    run_cli.assert_called_once_with(
        [
            "state",
            "reconcile-watermark",
            "--pipeline",
            "bronze",
            "--table",
            "wh.raw.orders",
            "--dry-run",
        ]
    )


def test_build_run_args_threads_every_flag():
    client = _client(models_dir="models")
    args = client._build_run_args(
        "tenant=acme",
        governance_override={"workspace_ids": ["w1"]},
        run_models=True,
        partition_from="2026-01-01",
        partition_to="2026-01-31",
        lookback=3,
        parallel=4,
        shadow_suffix="_pr42",
        idempotency_key="key-1",
        defer=True,
        defer_to="prod",
    )
    assert args[:3] == ["run", "--filter", "tenant=acme"]
    assert "--governance-override" in args
    assert "--models" in args and "--all" in args
    assert "--from" in args and "--to" in args
    assert args[args.index("--shadow") : args.index("--shadow") + 3] == [
        "--shadow",
        "--shadow-suffix",
        "_pr42",
    ]
    assert "--lookback" in args and "3" in args
    assert "--defer" in args and "--defer-to" in args


def test_build_plan_args_mirrors_run_with_plan_verb():
    client = _client()
    run = client._build_run_args("c=1", governance_override=None, latest=True)
    plan = client._build_plan_args("c=1", governance_override=None, latest=True)
    assert run[0] == "run"
    assert plan[0] == "plan"
    assert run[1:] == plan[1:]


def test_compliance_threads_models_dir():
    client = _client(models_dir="custom-models")
    output = json.dumps(
        {
            "version": "1.64.0",
            "command": "compliance",
            "summary": {"total_classified": 0, "total_exceptions": 0, "total_masked": 0},
            "per_column": [],
            "exceptions": [],
        }
    )
    with patch.object(client, "run_cli", return_value=output) as run_cli:
        client.compliance(env="prod")
    # ``--output json`` is supplied globally by ``_build_cmd``; the method must
    # not append a second redundant copy.
    run_cli.assert_called_once_with(["compliance", "--models", "custom-models", "--env", "prod"])


def test_optimize_threads_models_dir():
    client = _client(models_dir="custom-models")
    output = json.dumps(
        {
            "version": "1.64.0",
            "command": "optimize",
            "recommendations": [],
            "total_models_analyzed": 0,
        }
    )
    with patch.object(client, "run_cli", return_value=output) as run_cli:
        client.optimize(model="fct_orders")
    # ``--models`` must be forwarded so downstream_references is computed against
    # the configured layout, not the engine's default ``models/``.
    run_cli.assert_called_once_with(
        ["optimize", "--models", "custom-models", "--model", "fct_orders"]
    )


def test_retention_status_threads_models_dir():
    client = _client(models_dir="custom-models")
    output = json.dumps({"version": "1.64.0", "command": "retention-status", "models": []})
    with patch.object(client, "run_cli", return_value=output) as run_cli:
        client.retention_status()
    # ``--models`` forwarded (compliance parity); no redundant ``--output json``.
    run_cli.assert_called_once_with(["retention-status", "--models", "custom-models"])


def test_freshness_returns_report_on_failing_exit():
    # ``rocky freshness`` exits 1 on an ``error`` source but still prints the
    # report; the client must parse it (allow_partial) rather than raise.
    client = _client()
    output = json.dumps(
        {
            "version": "1.76.0",
            "command": "freshness",
            "checked_at": "2026-10-04T12:00:00Z",
            "sources": [
                {
                    "name": "raw.orders",
                    "pipeline": "silver",
                    "table": "raw.orders",
                    "loaded_at_field": "loaded_at",
                    "measured_from": "warehouse",
                    "max_loaded_at": None,
                    "age_seconds": None,
                    "error_after_seconds": 86400,
                    "status": "error",
                    "message": "no rows to measure",
                }
            ],
            "models": [],
            "summary": {"pass": 0, "warn": 0, "error": 1, "runtime_error": 0},
        }
    )
    with patch.object(client, "run_cli", return_value=output) as run_cli:
        result = client.freshness(pipeline="silver")
    run_cli.assert_called_once_with(["freshness", "--pipeline", "silver"], allow_partial=True)
    assert result.sources[0].status.value == "error"
    assert result.summary.error == 1


def test_retention_status_rejects_env():
    # ``rocky retention-status`` has no ``--env`` flag (unlike ``compliance``);
    # passing env must raise before any subprocess spawns, not hard-error at clap.
    client = _client()
    with (
        patch.object(client, "run_cli") as run_cli,
        pytest.raises(ValueError, match="env is not supported by retention-status"),
    ):
        client.retention_status(env="prod")
    run_cli.assert_not_called()


def test_branch_promote_threads_models_dir():
    # --models must reach the breaking-change gate; without it a custom layout
    # silently skips the gate (missing default ``models/``).
    client = _client(models_dir="custom-models")
    with (
        patch.object(client, "run_cli", return_value="{}") as run_cli,
        patch("rocky_sdk.client._parse_rocky_json"),
    ):
        client.branch_promote("feature-x", filter="client=acme", skip_approval=True)
    run_cli.assert_called_once_with(
        [
            "branch",
            "promote",
            "feature-x",
            "--models",
            "custom-models",
            "--filter",
            "client=acme",
            "--skip-approval",
        ]
    )


def test_plan_promote_threads_models_dir():
    client = _client(models_dir="custom-models")
    with (
        patch.object(client, "run_cli", return_value="{}") as run_cli,
        patch("rocky_sdk.client._parse_rocky_json"),
    ):
        client.plan_promote("feature-x", base="main", allow_breaking=True)
    run_cli.assert_called_once_with(
        [
            "plan",
            "promote",
            "feature-x",
            "--base",
            "main",
            "--models",
            "custom-models",
            "--allow-breaking",
        ]
    )


def test_ai_threads_models_dir():
    # ``rocky ai`` grounds on and *writes into* models_dir, so a custom layout
    # must forward --models or the generated model lands in the wrong directory.
    client = _client(models_dir="custom-models")
    with (
        patch.object(client, "run_cli", return_value="{}") as run_cli,
        patch("rocky_sdk.client._parse_rocky_json"),
    ):
        client.ai("build a daily revenue model")
    run_cli.assert_called_once_with(
        ["ai", "build a daily revenue model", "--format", "rocky", "--models", "custom-models"]
    )


# --------------------------------------------------------------------------- #
# version gate
# --------------------------------------------------------------------------- #


def test_verify_version_raises_on_old_binary():
    client = RockyClient(binary_path="rocky")
    completed = MagicMock(stdout="rocky 1.2.0\n")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", return_value=completed),
        pytest.raises(RockyVersionError) as exc,
    ):
        client._verify_engine_version()
    assert exc.value.detected_version == "1.2.0"
    assert exc.value.min_version == "1.35.0"


def test_verify_version_accepts_dev_suffix_at_or_above_floor():
    client = RockyClient(binary_path="rocky")
    completed = MagicMock(stdout="rocky 1.40.0-dev\n")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", return_value=completed),
    ):
        client._verify_engine_version()  # no raise
    assert client._version_checked is True


def test_verify_version_accepts_two_component_version_at_floor():
    """A short "X.Y" version compares as "X.Y.0", not below it."""
    client = RockyClient(binary_path="rocky")
    completed = MagicMock(stdout="rocky 1.35\n")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", return_value=completed),
    ):
        client._verify_engine_version()  # no raise
    assert client._version_checked is True


def test_verify_version_enforces_despite_trailing_build_metadata():
    """ "rocky 1.2.0 (abc123)" must still be gated, not silently skipped."""
    client = RockyClient(binary_path="rocky")
    completed = MagicMock(stdout="rocky 1.2.0 (abc123)\n")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", return_value=completed),
        pytest.raises(RockyVersionError) as exc,
    ):
        client._verify_engine_version()
    assert exc.value.min_version == "1.35.0"


def test_verify_version_refuses_the_last_engine_without_a_replication_plan_id():
    """1.34.x passes a 1.34.0 floor and then fails at run time in the dagster
    adapter with "rocky plan did not emit a plan_id", because a replication-only
    project first got a content-addressed plan_id in 1.35.0 (#1984). The floor
    has to refuse it up front."""
    client = RockyClient(binary_path="rocky")
    completed = MagicMock(stdout="rocky 1.34.9\n")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", return_value=completed),
        pytest.raises(RockyVersionError) as exc,
    ):
        client._verify_engine_version()
    assert exc.value.detected_version == "1.34.9"
    assert exc.value.min_version == "1.35.0"


def test_verify_version_stops_retrying_after_three_transient_failures(caplog):
    """A hanging `rocky --version` costs at most three probes, not one per call."""
    client = RockyClient(binary_path="rocky")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch(
            "rocky_sdk.client.subprocess.run",
            side_effect=subprocess.TimeoutExpired("rocky", 10),
        ) as run,
        caplog.at_level("WARNING", logger="rocky_sdk"),
    ):
        for _ in range(6):
            client._verify_engine_version()
    assert run.call_count == 3
    assert client._version_checked is False
    assert len([r for r in caplog.records if "minimum-version" in r.message]) == 1


def test_verify_version_still_refuses_old_binary_on_every_call():
    """The attempt cap counts transient failures only, never a real version error."""
    client = RockyClient(binary_path="rocky")
    completed = MagicMock(stdout="rocky 1.2.0\n")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", return_value=completed),
    ):
        for _ in range(5):
            with pytest.raises(RockyVersionError):
                client._verify_engine_version()


def test_verify_version_missing_binary():
    client = RockyClient(binary_path="rocky")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="rocky"),
        patch("rocky_sdk.client.subprocess.run", side_effect=FileNotFoundError),
        pytest.raises(RockyBinaryNotFoundError),
    ):
        client._verify_engine_version()


# --------------------------------------------------------------------------- #
# subprocess plumbing (run_cli)
# --------------------------------------------------------------------------- #


def test_run_cli_returns_stdout_on_success():
    client = _client()
    proc = _fake_popen(stdout=DISCOVER_JSON, returncode=0)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        out = client.run_cli(["discover"])
    assert out == DISCOVER_JSON


def test_run_cli_strips_inherited_pipes_environment(monkeypatch):
    monkeypatch.setenv("DAGSTER_PIPES_CONTEXT", "outer-context")
    monkeypatch.setenv("DAGSTER_PIPES_MESSAGES", "outer-messages")
    monkeypatch.setenv("DAGSTER_PIPES_FUTURE", "outer-future")
    monkeypatch.setenv("ROCKY_TEST_PRESERVE", "ordinary-value")
    client = _client()
    proc = _fake_popen(stdout=DISCOVER_JSON)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc) as popen:
        client.run_cli(["discover"])
    child_env = popen.call_args.kwargs["env"]
    assert not any(key.startswith("DAGSTER_PIPES_") for key in child_env)
    assert child_env["ROCKY_TEST_PRESERVE"] == "ordinary-value"


def test_version_probe_strips_inherited_pipes_environment(monkeypatch):
    monkeypatch.setenv("DAGSTER_PIPES_CONTEXT", "outer-context")
    monkeypatch.setenv("DAGSTER_PIPES_MESSAGES", "outer-messages")
    client = RockyClient(binary_path="rocky")
    with patch("rocky_sdk.client.subprocess.run") as run:
        run.return_value.stdout = "rocky 99.0.0"
        client._verify_engine_version()
    child_env = run.call_args.kwargs["env"]
    assert not any(key.startswith("DAGSTER_PIPES_") for key in child_env)


def test_run_cli_partial_returned_when_allowed():
    client = _client()
    proc = _fake_popen(stdout='{"command": "run"}', returncode=2)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        out = client.run_cli(["run"], allow_partial=True)
    assert out == '{"command": "run"}'


def test_run_cli_partial_raises_when_not_allowed():
    client = _client()
    proc = _fake_popen(stdout='{"command": "run"}', stderr="boom\n", returncode=2)
    with (
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        pytest.raises(RockyPartialFailure) as exc,
    ):
        client.run_cli(["run"], allow_partial=False)
    assert exc.value.returncode == 2
    assert exc.value.stdout == '{"command": "run"}'
    assert "boom" in exc.value.stderr_tail


@pytest.mark.parametrize("allow_partial", [True, False])
@pytest.mark.parametrize(
    "stdout",
    [
        '{"tables": [',
        '{"command": "run"',
        '{"command": "run"} trailing',
        '[{"command": "run"}]',
        '"run"',
    ],
)
def test_run_cli_nonzero_exit_without_a_complete_object_is_a_failure(stdout, allow_partial, caplog):
    client = _client()
    proc = _fake_popen(stdout=stdout, stderr="boom\n", returncode=2)
    with (
        caplog.at_level("INFO"),
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        pytest.raises(RockyCommandError) as exc,
    ):
        client.run_cli(["run"], allow_partial=allow_partial)
    assert type(exc.value) is RockyCommandError
    assert exc.value.returncode == 2
    assert "boom" in exc.value.stderr_tail
    assert "outcome=failure" in caplog.text


@pytest.mark.parametrize(
    "call",
    [lambda c: c.compile(), lambda c: c.apply("a" * 64)],
    ids=["compile", "apply"],
)
def test_typed_method_reports_cut_off_json_as_a_command_failure(call):
    client = _client()
    proc = _fake_popen(stdout='{"tables": [', stderr="boom\n", returncode=2)
    with (
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        pytest.raises(RockyCommandError) as exc,
    ):
        call(client)
    assert type(exc.value) is RockyCommandError
    assert exc.value.returncode == 2
    assert "boom" in exc.value.stderr_tail


def test_run_cli_zero_exit_returns_stdout_without_parsing_it():
    client = _client()
    proc = _fake_popen(stdout='{"tables": [', returncode=0)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        assert client.run_cli(["run"]) == '{"tables": ['


def test_run_cli_hard_failure_carries_stderr_tail():
    client = _client()
    proc = _fake_popen(stdout="not json", stderr="line1\nfatal: nope\n", returncode=1)
    with (
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        pytest.raises(RockyCommandError) as exc,
    ):
        client.run_cli(["discover"])
    assert exc.value.returncode == 1
    assert "fatal: nope" in exc.value.stderr_tail


def test_run_cli_stderr_tail_is_bounded_to_last_20_lines():
    # A long verbose run must not retain the whole stderr stream — only the
    # last 20 lines are ever surfaced, so the reader's sink is capped there.
    client = _client()
    noise = "".join(f"line {i}\n" for i in range(1000))
    proc = _fake_popen(stdout="not json", stderr=noise, returncode=1)
    with (
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        pytest.raises(RockyCommandError) as exc,
    ):
        client.run_cli(["discover"])
    tail_lines = exc.value.stderr_tail.splitlines()
    assert len(tail_lines) == 20
    assert tail_lines[0] == "line 980"
    assert tail_lines[-1] == "line 999"


def test_run_cli_timeout_when_watchdog_kills():
    client = _client(timeout_seconds=0.05)
    with (
        patch("rocky_sdk.client.os.name", "posix"),
        _hung_popen(),
        pytest.raises(RockyTimeoutError) as exc,
    ):
        client.run_cli(["run"], allow_partial=True)
    assert exc.value.timeout_seconds == client.timeout_seconds


def test_run_cli_external_sigkill_is_not_a_timeout():
    """A SIGKILL the watchdog did not deliver (e.g. the OOM killer) is a
    command failure — reporting it as a timeout hides the real cause."""
    client = _client(timeout_seconds=3600)
    proc = _fake_popen(stdout="", stderr="Killed\n", returncode=-signal.SIGKILL)
    with (
        patch("rocky_sdk.client.os.name", "posix"),
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        pytest.raises(RockyCommandError) as exc,
    ):
        client.run_cli(["run"])
    assert exc.value.returncode == -signal.SIGKILL
    assert "Killed" in exc.value.stderr_tail


def test_run_cli_per_call_timeout_overrides_static():
    """A per-call ``timeout_seconds`` supersedes the construction-time budget."""
    client = _client(timeout_seconds=3600)
    with (
        patch("rocky_sdk.client.os.name", "posix"),
        _hung_popen(),
        pytest.raises(RockyTimeoutError) as exc,
    ):
        client.run_cli(["run"], allow_partial=True, timeout_seconds=0.05)
    # The error carries the effective (per-call) budget, not the static 3600.
    assert exc.value.timeout_seconds == 0.05


def test_run_cli_none_timeout_uses_static_budget():
    """``timeout_seconds=None`` leaves the construction-time budget in force."""
    client = _client(timeout_seconds=0.05)
    with (
        patch("rocky_sdk.client.os.name", "posix"),
        _hung_popen(stderr=""),
        pytest.raises(RockyTimeoutError) as exc,
    ):
        client.run_cli(["run"], allow_partial=True, timeout_seconds=None)
    assert exc.value.timeout_seconds == 0.05


@pytest.mark.parametrize("bad", [0, -1, -900])
def test_run_cli_rejects_nonpositive_timeout(bad):
    """A resolver bug returning a non-positive budget fails loudly, not silently."""
    client = _client()
    with (
        patch("rocky_sdk.client.subprocess.Popen") as popen,
        pytest.raises(ValueError, match="timeout_seconds must be a positive"),
    ):
        client.run_cli(["run"], timeout_seconds=bad)
    # Rejected before any subprocess is spawned.
    popen.assert_not_called()


def test_run_forwards_per_call_timeout_to_watchdog():
    """``run()`` threads its ``timeout_seconds`` down to the watchdog boundary."""
    client = _client(timeout_seconds=3600)
    with (
        patch("rocky_sdk.client.os.name", "posix"),
        _hung_popen(stderr=""),
        pytest.raises(RockyTimeoutError) as exc,
    ):
        client.run("client=cocacola", timeout_seconds=0.05)
    assert exc.value.timeout_seconds == 0.05


def test_run_cli_binary_not_found():
    client = _client()
    with (
        patch("rocky_sdk.client.subprocess.Popen", side_effect=FileNotFoundError),
        pytest.raises(RockyBinaryNotFoundError),
    ):
        client.run_cli(["discover"])


@pytest.mark.parametrize("exc", [PermissionError, NotADirectoryError])
def test_run_cli_non_executable_binary_maps_to_typed_error(exc):
    # RockyBinaryNotFoundError's contract is "could not be found *or executed*":
    # a non-executable file (PermissionError) or a bad path component
    # (NotADirectoryError) must surface as the typed error, not a raw OSError.
    client = _client()
    with (
        patch("rocky_sdk.client.subprocess.Popen", side_effect=exc),
        pytest.raises(RockyBinaryNotFoundError),
    ):
        client.run_cli(["discover"])


def test_run_cli_log_callback_receives_stderr_lines():
    client = _client()
    proc = _fake_popen(stdout=DISCOVER_JSON, stderr="progress 1\nprogress 2\n", returncode=0)
    seen: list[str] = []
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        client.run_cli(["discover"], log_callback=seen.append)
    assert seen == ["progress 1", "progress 2"]


# --------------------------------------------------------------------------- #
# typed method end-to-end (mocked binary)
# --------------------------------------------------------------------------- #


def test_discover_parses_into_model():
    client = _client()
    proc = _fake_popen(stdout=DISCOVER_JSON, returncode=0)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        result = client.discover()
    assert result.command == "discover"
    assert result.sources == []


# --------------------------------------------------------------------------- #
# governance pre-flight
# --------------------------------------------------------------------------- #


def test_governance_empty_workspace_ids_rejected():
    with pytest.raises(RockyGovernanceError):
        RockyClient.validate_governance_override({"workspace_ids": []})


def test_governance_empty_allowed_with_consent():
    RockyClient.validate_governance_override(
        {"workspace_ids": [], "allow_empty_workspace_ids": True}
    )


def test_governance_non_list_rejected():
    with pytest.raises(RockyGovernanceError):
        RockyClient.validate_governance_override({"workspace_ids": "w1"})


def test_governance_none_and_absent_are_noops():
    RockyClient.validate_governance_override(None)
    RockyClient.validate_governance_override({"grants": []})


def test_run_validates_governance_before_spawn():
    client = _client()
    # Popen must never be reached — governance fails first.
    with (
        patch("rocky_sdk.client.subprocess.Popen") as popen,
        pytest.raises(RockyGovernanceError),
    ):
        client.run("tenant=acme", governance_override={"workspace_ids": []})
    popen.assert_not_called()


# --------------------------------------------------------------------------- #
# HTTP fallback
# --------------------------------------------------------------------------- #


def test_http_fallback_used_for_compile_when_server_url_set():
    client = _client(server_url="http://localhost:8080")
    body = (
        '{"version": "1", "command": "compile", "models": 0, '
        '"execution_layers": 0, "diagnostics": [], "has_errors": false}'
    )
    resp = MagicMock()
    resp.read.return_value = body.encode()
    resp.__enter__.return_value = resp
    resp.__exit__.return_value = False
    with patch("rocky_sdk.client.urllib.request.urlopen", return_value=resp):
        result = client.compile()
    assert result.command == "compile"


def test_compile_raises_on_a_refused_model():
    """A model the engine refused as unparseable (E074) is left out of the
    compile result, so the client refuses instead of returning it."""
    from rocky_sdk.exceptions import RockyCommandError

    client = _client()
    body = (
        '{"version": "1", "command": "compile", "models": 1, '
        '"execution_layers": 1, "has_errors": true, "diagnostics": ['
        '{"code": "E074", "severity": "Error", "model": "bad", '
        '"message": "SQL does not parse"}]}'
    )
    with (
        patch.object(client, "run_cli", return_value=body),
        pytest.raises(RockyCommandError) as excinfo,
    ):
        client.compile()
    assert "[E074] bad" in excinfo.value.stderr_tail


def test_http_error_raises_server_error():
    import urllib.error

    client = _client(server_url="http://localhost:8080")
    with (
        patch(
            "rocky_sdk.client.urllib.request.urlopen",
            side_effect=urllib.error.URLError("refused"),
        ),
        pytest.raises(RockyServerError),
    ):
        client.compile()


def test_http_metrics_uses_default_endpoint():
    client = _client(server_url="http://localhost:8080")
    body = '{"version":"1","command":"metrics","model":"orders","snapshots":[],"count":0}'
    with patch.object(client, "_http_get", return_value=body) as http_get:
        result = client.metrics("orders")
    http_get.assert_called_once_with("/api/v1/models/orders/metrics")
    assert result.model == "orders"


@pytest.mark.parametrize("kwargs", [{"trend": True}, {"column": "email"}, {"alerts": True}])
def test_http_metrics_rejects_cli_only_options(kwargs):
    client = _client(server_url="http://localhost:8080")
    with (
        patch.object(client, "_http_get") as http_get,
        pytest.raises(ValueError, match="not supported when server_url is set"),
    ):
        client.metrics("orders", **kwargs)
    http_get.assert_not_called()


def test_http_compile_uses_default_endpoint():
    client = _client(server_url="http://localhost:8080")
    body = (
        '{"version":"1","command":"compile","models":0,'
        '"execution_layers":0,"diagnostics":[],"has_errors":false}'
    )
    with patch.object(client, "_http_get", return_value=body) as http_get:
        result = client.compile()
    http_get.assert_called_once_with("/api/v1/compile")
    assert result.command == "compile"


def test_http_compile_rejects_model_filter():
    client = _client(server_url="http://localhost:8080")
    with (
        patch.object(client, "_http_get") as http_get,
        pytest.raises(ValueError, match="not supported when server_url is set"),
    ):
        client.compile("orders")
    http_get.assert_not_called()


# --------------------------------------------------------------------------- #
# apply() — dispatch by real wire shape (there is NO wrapping envelope)
# --------------------------------------------------------------------------- #

# A run-shaped ``rocky apply`` output — what a run / replication / ai_authored /
# backfill plan prints. Note ``command == "run"``, NOT ``"apply"``, and NO
# ``{plan_id, plan_kind, success, result}`` envelope: the old ``ApplyOutput``
# shadow required exactly that envelope and so never validated a real payload.
_RUN_APPLY_JSON = json.dumps(
    {
        "version": "1.63.0",
        "command": "run",
        "status": "Success",
        "filter": "source=orders",
        "duration_ms": 42,
        "tables_copied": 1,
        "tables_failed": 0,
        "tables_skipped": 0,
        "materializations": [
            {
                "asset_key": ["db", "s", "orders"],
                "rows_copied": 10,
                "duration_ms": 5,
                "metadata": {"strategy": "full_refresh"},
                "started_at": "2026-01-01T00:00:00Z",
                "attempts": [{"attempt": 1, "outcome": "success", "duration_ms": 5}],
                "cost_usd": 0.0,
                "job_ids": [],
            }
        ],
        "check_results": [],
        "errors": [],
        "interrupted": False,
        "shadow": False,
        "permissions": {
            "grants_added": 0,
            "grants_revoked": 0,
            "catalogs_created": 0,
            "schemas_created": 0,
        },
        "drift": {"tables_checked": 1, "tables_drifted": 0, "actions_taken": []},
        "execution": {
            "concurrency": 1,
            "tables_processed": 1,
            "tables_failed": 0,
            "adaptive_concurrency": False,
        },
    }
)

# A ``gc`` plan's apply output — ``command == "apply"`` WITH gc markers.
_GC_APPLY_JSON = json.dumps(
    {
        "version": "1.63.0",
        "command": "apply",
        "plan_id": "a" * 64,
        "evicted": [
            {
                "model_name": "stale_model",
                "run_id": "run-1",
                "blake3_hash": "deadbeef",
                "size_bytes": 2048,
                # Eviction is ledger-only: the engine never emits a physical
                # reclaim, so these mirror real output (always false + the exact
                # future-work status string).
                "physical_reclaimed": False,
                "physical_status": (
                    "not attempted — physical reclamation is future protocol-aware "
                    "VACUUM work; the tombstone + retired ledger row is the eviction "
                    "of record"
                ),
                "tombstone_recorded": True,
            }
        ],
        "refused": [],
        "already_evicted": [],
        "bytes_evicted": 2048,
        "bytes_refused": 0,
        "evicted_count": 1,
        "refused_count": 0,
        "notes": ["eviction is ledger-only; physical reclamation is future work"],
    }
)

# A ``restore`` plan's apply output — also ``command == "apply"``, but with
# restore-specific markers. The shared ``refused`` field must not route it to gc.
_RESTORE_APPLY_JSON = json.dumps(
    {
        "version": "1.64.0",
        "command": "apply",
        "plan_id": "b" * 64,
        "restored": [
            {
                "model_name": "orders",
                "run_id": "run-1",
                "blake3_hash": "deadbeef",
                "size_bytes": 2048,
                "file_path": "s3://warehouse/orders.parquet",
                "status": "restored",
                "bytes_written": True,
                "hash_verified": True,
            }
        ],
        "refused": [],
        "already_restored": [],
        "restored_count": 1,
        "refused_count": 0,
        "bytes_restored": 2048,
        "notes": ["rebuilt bytes verified before publication"],
    }
)


def _run_apply(client: RockyClient, stdout: str):
    proc = _fake_popen(stdout=stdout, returncode=0)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        return client.apply("a" * 64)


def test_apply_run_shaped_plan_returns_run_result():
    """A run / replication plan apply prints a bare ``RunOutput`` (command="run").
    ``apply()`` must parse it as a populated ``RunResult`` — the backfilled
    ``status`` / ``tables_skipped`` / per-materialization ``attempts`` survive."""
    from rocky_sdk.types import RunResult

    result = _run_apply(_client(), _RUN_APPLY_JSON)
    assert isinstance(result, RunResult)
    assert result.command == "run"
    assert result.status == "Success"
    assert result.tables_copied == 1
    assert result.materializations[0].attempts[0].attempt == 1
    assert result.materializations[0].started_at is not None


def test_apply_gc_plan_returns_gc_apply_output():
    """A ``gc`` plan apply prints ``command:"apply"`` with gc markers →
    ``GcApplyOutput`` (populated evicted list, not the empty happy path)."""
    from rocky_sdk.types import GcApplyOutput

    result = _run_apply(_client(), _GC_APPLY_JSON)
    assert isinstance(result, GcApplyOutput)
    assert result.evicted_count == 1
    assert result.evicted[0].model_name == "stale_model"
    assert result.bytes_evicted == 2048


def test_apply_restore_plan_returns_restore_apply_output():
    from rocky_sdk.types import RestoreApplyOutput

    result = _run_apply(_client(), _RESTORE_APPLY_JSON)
    assert isinstance(result, RestoreApplyOutput)
    assert result.restored_count == 1
    assert result.restored[0].model_name == "orders"
    assert result.bytes_restored == 2048


def test_apply_expect_spec_digest_appends_the_literal_flag():
    """``expect_spec_digest`` appends ``--expect-spec-digest <digest>`` to the
    argv; the default keeps the previous argv byte-for-byte (no flag)."""
    client = _client()
    with patch.object(client, "run_cli", return_value=_RUN_APPLY_JSON) as run_cli:
        client.apply("a" * 64, expect_spec_digest="sha256:feed")
    args = run_cli.call_args[0][0]
    assert args == ["apply", "a" * 64, "--expect-spec-digest", "sha256:feed"], args

    with patch.object(client, "run_cli", return_value=_RUN_APPLY_JSON) as run_cli:
        client.apply("a" * 64)
    args = run_cli.call_args[0][0]
    assert args == ["apply", "a" * 64], args


_REVIEW_STATUS_JSON = json.dumps(
    {
        "version": "1.70.1",
        "command": "review_status",
        "plan_id": "a" * 64,
        "kind": "ai_authored",
        "reviewed": True,
        "reviewed_at": "2026-08-18T09:00:00Z",
        "approver": {
            "email": "dev@example.com",
            "host": "localhost",
            "source": "local",
        },
        "breaking_change_count": 0,
        "product_id": "product:revenue_daily",
        "spec_digest": "sha256:0123abcd",
    }
)


_PRODUCT_VERIFY_JSON = json.dumps(
    {
        "version": "1.71.0",
        "command": "product_verify",
        "product_id": "product:revenue_daily",
        "spec_digest": "sha256:" + "a" * 64,
        "output_model": "revenue_daily",
        "status": "needs_input",
        "reason": "rocky.toml has no [policy] block.",
        "paste_block": "[policy]\nversion = 1\n",
    }
)

_PRODUCT_APPROVE_JSON = json.dumps(
    {
        "version": "1.71.0",
        "command": "product_approve",
        "product_id": "product:revenue_daily",
        "spec_digest": "sha256:" + "a" * 64,
        "output_model": "revenue_daily",
        "approver": "dev@example.com",
        "approved_at": "2026-08-19T00:00:00Z",
        "snapshot_path": ".rocky/fulfillment/revenue_daily/approved-" + "a" * 64 + ".toml",
        "state": "spec_approved",
        "already_approved": False,
    }
)


def test_product_verify_argv_allows_nonzero_and_parses():
    """``product_verify`` shells ``product verify <name>`` with
    ``allow_partial=True`` — the CLI exits 1/2 on needs_input/fail while
    still printing the full JSON report, and callers triage ``status``
    from the payload (the doctor pattern)."""
    from rocky_sdk.types import ProductVerifyOutput

    client = _client()
    with patch.object(client, "run_cli", return_value=_PRODUCT_VERIFY_JSON) as run_cli:
        report = client.product_verify("revenue_daily")
    args, kwargs = run_cli.call_args
    assert args[0] == ["product", "verify", "revenue_daily"]
    assert kwargs.get("allow_partial") is True
    assert isinstance(report, ProductVerifyOutput)
    assert report.status == "needs_input"
    assert report.paste_block is not None


def test_product_compile_approve_status_argv_and_typed_parse():
    from rocky_sdk.types import (
        ProductApproveOutput,
        ProductCompileOutput,
        ProductStatusOutput,
    )

    compile_json = json.dumps(
        {
            "version": "1.71.0",
            "command": "product_compile",
            "product_id": "product:revenue_daily",
            "spec_digest": "sha256:" + "a" * 64,
            "spec_path": "products/revenue_daily.toml",
            "output_model": "revenue_daily",
            "phase": "lowered_contract",
            "artifacts": [
                {
                    "path": "models/revenue_daily.contract.toml",
                    "sha256": "sha256:" + "b" * 64,
                }
            ],
            "manifest_path": ".rocky/fulfillment/revenue_daily/lowering-manifest.json",
        }
    )
    status_json = json.dumps(
        {
            "version": "1.71.0",
            "command": "product_status",
            "product": "revenue_daily",
            "spec_present": True,
            "product_id": "product:revenue_daily",
            "spec_digest": "sha256:" + "a" * 64,
            "output_model": "revenue_daily",
            "committed_phase": "merged",
            "artifact_problems": [],
            "staging_journal_present": False,
            "journal_rows": 1,
        }
    )
    client = _client()
    with patch.object(client, "run_cli", return_value=compile_json) as run_cli:
        compiled = client.product_compile("revenue_daily")
    assert run_cli.call_args[0][0] == ["product", "compile", "revenue_daily"]
    assert isinstance(compiled, ProductCompileOutput)
    assert compiled.phase == "lowered_contract"
    assert compiled.artifacts[0].path == "models/revenue_daily.contract.toml"

    with patch.object(client, "run_cli", return_value=_PRODUCT_APPROVE_JSON) as run_cli:
        approved = client.product_approve("revenue_daily")
    assert run_cli.call_args[0][0] == ["product", "approve", "revenue_daily"]
    assert isinstance(approved, ProductApproveOutput)
    assert approved.already_approved is False
    assert approved.state == "spec_approved"

    with patch.object(client, "run_cli", return_value=status_json) as run_cli:
        status = client.product_status("revenue_daily")
    assert run_cli.call_args[0][0] == ["product", "status", "revenue_daily"]
    assert isinstance(status, ProductStatusOutput)
    assert status.committed_phase == "merged"
    assert status.journal_rows == 1


def test_cost_by_product_argv_and_typed_parse():
    """``cost_by_product`` shells ``cost --month <m> --by product`` and parses
    the physical-unit split."""
    from rocky_sdk.types import ProductMonthCostOutput

    payload = {
        "version": "1.89.0",
        "command": "cost_by_product",
        "month": "2026-10",
        "timezone": "UTC",
        "month_start": "2026-10-01T00:00:00+00:00",
        "month_end": "2026-11-01T00:00:00+00:00",
        "as_of": "2026-11-02T00:00:00+00:00",
        "history_complete": False,
        "products": [],
        "unallocated": [{"unit": "compute_ms", "amount": 7}],
        "shadow_branch": [],
        "measured_total": [{"unit": "compute_ms", "amount": 7}],
        "measured_total_money": None,
        "measured_total_money_status": "partial",
        "measured_total_money_parts": [{"figure": "compute", "status": "no_price", "usd": None}],
        "unallocated_money": None,
        "unallocated_money_status": "partial",
        "unallocated_money_parts": [{"figure": "compute", "status": "no_price", "usd": None}],
        "not_measured": {
            "failed_executions": 1,
            "storage_unknown_tables": 0,
            "unattributed_read_tables": 0,
        },
    }
    client = _client()
    with patch.object(client, "run_cli", return_value=json.dumps(payload)) as run_cli:
        report = client.cost_by_product("2026-10")
    assert run_cli.call_args[0][0] == ["cost", "--month", "2026-10", "--by", "product"]
    assert isinstance(report, ProductMonthCostOutput)
    assert report.history_complete is False
    assert report.unallocated[0].amount == 7
    assert report.not_measured.failed_executions == 1
    assert report.measured_total_money is None
    assert report.measured_total_money_status == "partial"


def test_product_list_argv_and_typed_parse():
    """``product_list`` shells ``product list`` with no positional and parses
    the sorted row set; an empty project is an empty list, not an error."""
    from rocky_sdk.types import ProductListOutput

    list_json = json.dumps(
        {
            "version": "1.74.0",
            "command": "product_list",
            "products": [
                {
                    "name": "revenue_daily",
                    "spec_present": True,
                    "product_id": "product:revenue_daily",
                    "committed_phase": "merged",
                    "artifact_problems": 0,
                    "staging_journal_present": False,
                    "fulfill_state": "spec_approved",
                    "journal_rows": 1,
                }
            ],
            "count": 1,
        }
    )
    client = _client()
    with patch.object(client, "run_cli", return_value=list_json) as run_cli:
        listed = client.product_list()
    assert run_cli.call_args[0][0] == ["product", "list"]
    assert isinstance(listed, ProductListOutput)
    assert listed.count == 1
    assert listed.products[0].fulfill_state == "spec_approved"

    empty_json = json.dumps(
        {"version": "1.74.0", "command": "product_list", "products": [], "count": 0}
    )
    with patch.object(client, "run_cli", return_value=empty_json):
        assert client.product_list().products == []


def _package_report(name: str = "stripe") -> dict:
    return {
        "name": name,
        "hub": "fivetran/stripe",
        "version": "1.10.1",
        "version_spec": ">=1.0.0,<2.0.0",
        "dbt_version": "1.12.5",
        "adapter": "duckdb",
        "target_schema": "main",
        "vars_hash": "blake3:00",
        "mode": "build-empty",
        "includes": [],
        "models": ["stg_stripe__charge"],
        "models_added": ["stg_stripe__charge"],
        "models_removed": [],
        "sources": [
            {"name": "stripe.charge", "catalog": "dev", "schema": "stripe", "table": "charge"}
        ],
        "tests_mapped": 1,
        "tests_dropped": [],
        "incremental_fallbacks": [],
        "failed_models": [],
        "files_written": ["models/packages/stripe/stg_stripe__charge.sql"],
        "files_incoming": [],
        "files_deleted": [],
        "files_kept_edited": [],
        "files_unchanged": 0,
    }


def test_package_add_argv_and_typed_parse():
    """``package_add`` passes the spec, each var, and the build flags, and
    parses the vendor report with its W055 diagnostics."""
    from rocky_sdk.types import PackageAddOutput

    add_json = json.dumps(
        {
            "version": "1.76.0",
            "command": "package_add",
            "lockfile": "rocky-packages.lock",
            "package": _package_report(),
            "diagnostics": [{"code": "W055", "severity": "warning", "message": "1 dbt test(s)"}],
        }
    )
    client = _client()
    with patch.object(client, "run_cli", return_value=add_json) as run_cli:
        added = client.package_add(
            "fivetran/stripe@>=1.0.0,<2.0.0",
            vars={"stripe_schema": "raw_stripe"},
            target_schema="analytics",
            compiled="/tmp/dbt",
            build_empty=True,
            allow_secret_var=True,
            dbt_timeout=60,
        )
    assert run_cli.call_args[0][0] == [
        "package",
        "add",
        "fivetran/stripe@>=1.0.0,<2.0.0",
        "--vars",
        "stripe_schema=raw_stripe",
        "--target-schema",
        "analytics",
        "--compiled",
        "/tmp/dbt",
        "--build-empty",
        "--allow-secret-var",
        "--dbt-timeout",
        "60",
    ]
    assert isinstance(added, PackageAddOutput)
    assert added.package.models == ["stg_stripe__charge"]
    assert added.diagnostics[0].code == "W055"


def test_package_update_list_remove_argv_and_typed_parse():
    """``package_update`` / ``package_list`` / ``package_remove`` shell the
    matching verbs and parse their outputs."""
    from rocky_sdk.types import PackageListOutput, PackageRemoveOutput, PackageUpdateOutput

    client = _client()
    update_json = json.dumps(
        {
            "version": "1.76.0",
            "command": "package_update",
            "lockfile": "rocky-packages.lock",
            "packages": [_package_report()],
            "diagnostics": [],
        }
    )
    with patch.object(client, "run_cli", return_value=update_json) as run_cli:
        updated = client.package_update("stripe")
    assert run_cli.call_args[0][0] == ["package", "update", "stripe"]
    assert isinstance(updated, PackageUpdateOutput)
    with patch.object(client, "run_cli", return_value=update_json) as run_cli:
        client.package_update()
    assert run_cli.call_args[0][0] == ["package", "update"]
    with patch.object(client, "run_cli", return_value=update_json) as run_cli:
        client.package_update("stripe", build_empty=False)
    assert run_cli.call_args[0][0] == ["package", "update", "stripe", "--build-empty=false"]

    list_json = json.dumps(
        {
            "version": "1.76.0",
            "command": "package_list",
            "lockfile": "rocky-packages.lock",
            "packages": [],
            "count": 0,
        }
    )
    with patch.object(client, "run_cli", return_value=list_json) as run_cli:
        listed = client.package_list()
    assert run_cli.call_args[0][0] == ["package", "list"]
    assert isinstance(listed, PackageListOutput)
    assert listed.count == 0

    remove_json = json.dumps(
        {
            "version": "1.76.0",
            "command": "package_remove",
            "lockfile": "rocky-packages.lock",
            "name": "stripe",
            "files_deleted": ["models/packages/stripe/stg_stripe__charge.sql"],
        }
    )
    with patch.object(client, "run_cli", return_value=remove_json) as run_cli:
        removed = client.package_remove("stripe", force=True)
    assert run_cli.call_args[0][0] == ["package", "remove", "stripe", "--force"]
    assert isinstance(removed, PackageRemoveOutput)


def test_product_journal_argv_and_typed_parse():
    """``product_journal`` shells ``product journal <name>`` and parses the
    rows in append order; a known product with no rows is an empty journal."""
    from rocky_sdk.types import ProductJournalOutput

    journal_json = json.dumps(
        {
            "version": "1.74.0",
            "command": "product_journal",
            "product": "revenue_daily",
            "product_id": "product:revenue_daily",
            "rows": [
                {
                    "seq": 1,
                    "at": "2026-08-19T00:00:00Z",
                    "event": "spec approved",
                    "to_state": "spec_approved",
                    "spec_digest": "sha256:" + "a" * 64,
                }
            ],
            "count": 1,
        }
    )
    client = _client()
    with patch.object(client, "run_cli", return_value=journal_json) as run_cli:
        journal = client.product_journal("revenue_daily")
    assert run_cli.call_args[0][0] == ["product", "journal", "revenue_daily"]
    assert isinstance(journal, ProductJournalOutput)
    assert journal.count == 1
    assert journal.rows[0].event == "spec approved"
    assert journal.rows[0].from_state is None
    assert journal.rows[0].plan_id is None

    empty_json = json.dumps(
        {
            "version": "1.74.0",
            "command": "product_journal",
            "product": "revenue_daily",
            "product_id": "product:revenue_daily",
            "rows": [],
            "count": 0,
        }
    )
    with patch.object(client, "run_cli", return_value=empty_json):
        assert client.product_journal("revenue_daily").rows == []


def test_review_status_argv_and_typed_parse():
    """``review_status`` shells ``review <plan-id> --status`` and parses the
    typed marker oracle, including the product pair the applier echoes back
    via ``expect_spec_digest``."""
    from rocky_sdk.types import ReviewStatusOutput

    client = _client()
    with patch.object(client, "run_cli", return_value=_REVIEW_STATUS_JSON) as run_cli:
        status = client.review_status("a" * 64)
    args = run_cli.call_args[0][0]
    assert args == ["review", "a" * 64, "--status"], args
    assert isinstance(status, ReviewStatusOutput)
    assert status.reviewed is True
    assert status.product_id == "product:revenue_daily"
    assert status.spec_digest == "sha256:0123abcd"


def test_review_status_pending_accepts_absent_optionals():
    """The pending shape skip-serializes every marker-derived field."""
    from rocky_sdk.types import ReviewStatusOutput

    pending = json.dumps(
        {
            "version": "1.70.1",
            "command": "review_status",
            "plan_id": "b" * 64,
            "kind": "backfill",
            "reviewed": False,
        }
    )
    client = _client()
    with patch.object(client, "run_cli", return_value=pending):
        status = client.review_status("b" * 64)
    assert isinstance(status, ReviewStatusOutput)
    assert status.reviewed is False
    assert status.approver is None
    assert status.spec_digest is None


def test_apply_unknown_shape_raises_named_parse_error():
    """An unrecognized apply shape raises a clear parse error naming the
    received command instead of silently mis-parsing."""
    result_json = json.dumps({"version": "1", "command": "totally-new-apply-kind"})
    proc = _fake_popen(stdout=result_json, returncode=0)
    with (
        patch("rocky_sdk.client.subprocess.Popen", return_value=proc),
        pytest.raises(RockyOutputParseError) as excinfo,
    ):
        _client().apply("a" * 64)
    assert "totally-new-apply-kind" in excinfo.value.parse_error


# --------------------------------------------------------------------------- #
# test_adapter() — the ConformanceResult shadow raised on ANY real output
# --------------------------------------------------------------------------- #


def test_test_adapter_parses_real_conformance_payload():
    """``rocky test-adapter`` output carries NO ``version`` / ``command`` keys,
    so the old hand-written ``ConformanceResult`` (which required them) raised on
    every real payload. The generated ``TestAdapterOutput`` alias parses it —
    tested with a POPULATED results list, not the empty happy path."""
    payload = json.dumps(
        {
            "adapter": "duckdb",
            "sdk_version": "0.6.0",
            "tests_run": 2,
            "tests_passed": 1,
            "tests_failed": 1,
            "tests_skipped": 0,
            "results": [
                {
                    "name": "connection",
                    "category": "connection",
                    "status": "passed",
                    "duration_ms": 3,
                },
                {
                    "name": "types",
                    "category": "types",
                    "status": "failed",
                    "message": "unsupported type",
                    "duration_ms": 5,
                },
            ],
        }
    )
    proc = _fake_popen(stdout=payload, returncode=0)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        result = _client().test_adapter(adapter="duckdb")
    assert result.adapter == "duckdb"
    assert result.tests_failed == 1
    assert result.results[1].status == "failed"
    assert result.results[1].message == "unsupported type"


# --------------------------------------------------------------------------- #
# ai_sync() — the AiSyncProposal shadow required a phantom ``current_source``
# --------------------------------------------------------------------------- #


def test_ai_sync_parses_populated_proposals_without_phantom_field():
    """A real ``AiSyncProposal`` is ``{model, intent, diff, proposed_source}`` —
    no ``current_source``. The old shadow required ``current_source``, so
    ``ai_sync`` raised whenever the proposals list was non-empty (the empty-list
    happy path masked it). Tested with a POPULATED proposal."""
    payload = json.dumps(
        {
            "version": "1.63.0",
            "command": "ai_sync",
            "proposals": [
                {
                    "model": "revenue",
                    "intent": "add tax column",
                    "diff": "@@ +tax",
                    "proposed_source": "SELECT *, tax FROM raw",
                }
            ],
        }
    )
    proc = _fake_popen(stdout=payload, returncode=0)
    with patch("rocky_sdk.client.subprocess.Popen", return_value=proc):
        result = _client().ai_sync()
    assert len(result.proposals) == 1
    assert result.proposals[0].model == "revenue"
    assert result.proposals[0].proposed_source == "SELECT *, tax FROM raw"


def test_build_plan_args_rejects_defer():
    # ``--defer`` / ``--defer-to`` are declared on the ``Run`` clap variant only,
    # so the ``plan`` verb rejects them at argument parsing. The shared argv
    # builder appended them for both verbs on the premise that the engine had
    # backfilled every ``run`` flag onto ``plan`` -- false for these two (#1404).
    #
    # The reachable caller is dagster's ``RockyResource.run_pipes``, which puts
    # ``defer`` into its build kwargs and calls this builder; the public
    # ``RockyClient.plan()`` never exposed the argument. Refuse here, where the
    # argv is assembled, so every route through it is covered.
    client = _client()
    for kwargs in ({"defer": True}, {"defer_to": "prod"}, {"defer": True, "defer_to": "prod"}):
        with pytest.raises(ValueError, match="defer/defer_to are not supported by rocky plan"):
            client._build_plan_args("x=y", governance_override=None, **kwargs)


def test_build_plan_args_without_defer_is_unaffected():
    # The guard must not disturb the ordinary plan path.
    argv = _client()._build_plan_args("x=y", governance_override=None, pipeline="bronze")
    assert argv[0] == "plan"
    assert "--defer" not in argv and "--defer-to" not in argv
    assert argv[argv.index("--pipeline") + 1] == "bronze"


def test_run_still_accepts_defer():
    # The flags are legitimate on ``run`` -- the fix must scope to the plan verb
    # only, or it would break the deferred-resolution workflow it is protecting.
    client = _client()
    argv = client._build_run_args(
        "x=y",
        governance_override=None,
        defer=True,
        defer_to="prod",
    )
    assert argv[0] == "run"
    assert "--defer" in argv
    assert argv[argv.index("--defer-to") + 1] == "prod"


# --------------------------------------------------------------------------- #
# #1348 — discovery and execution must resolve the same models root
# --------------------------------------------------------------------------- #


def _dag_payload(nodes: list[dict]) -> str:
    return json.dumps(
        {
            "version": "1.70.1",
            "command": "dag",
            "nodes": nodes,
            "edges": [],
            "execution_layers": [],
            "summary": {
                "total_nodes": len(nodes),
                "total_edges": 0,
                "execution_layers": 1,
                "counts_by_kind": {},
            },
        }
    )


def _run_payload() -> str:
    return json.dumps(
        {
            "version": "1.70.1",
            "command": "run",
            "filter": "",
            "duration_ms": 0,
            "tables_copied": 0,
            "materializations": [],
            "check_results": [],
            "permissions": {
                "grants_added": 0,
                "grants_revoked": 0,
                "catalogs_created": 0,
                "schemas_created": 0,
            },
            "drift": {"tables_checked": 0, "tables_drifted": 0, "actions_taken": []},
        }
    )


def test_dag_default_is_unchanged_so_no_existing_caller_moves():
    """Omitting ``models_dir`` must keep the previous argv byte-for-byte.

    Changing the default would make discovery follow the config while
    ``run_model()`` (without ``pipeline``) still forced ``self.models_dir`` — a
    model discovered from one root and materialized from another, which is the
    split #1348 warns about. Per-pipeline resolution is opt-in instead.
    """
    client = _client(models_dir="custom-models")
    with patch.object(client, "run_cli", return_value=_dag_payload([])) as run_cli:
        client.dag()
    args = run_cli.call_args[0][0]
    assert args == ["dag", "--models", "custom-models"], args


def test_dag_opts_in_to_per_pipeline_resolution_with_an_explicit_none():
    """``--models`` is a whole-project override, not a hint.

    The engine assigns that one directory to *every* transformation pipeline, so
    a project with two of them is refused outright. `None` omits it so each
    pipeline resolves its own configured root (#1348).
    """
    client = _client(models_dir="custom-models")
    client._engine_version = (1, 70, 1)
    with patch.object(client, "run_cli", return_value=_dag_payload([])) as run_cli:
        client.dag(models_dir=None)
    args = run_cli.call_args[0][0]
    assert args == ["dag"], args
    assert "--models" not in args


def test_dag_still_allows_an_explicit_whole_project_override():
    """A caller who genuinely wants the override can still ask for it."""
    client = _client(models_dir="custom-models")
    with patch.object(client, "run_cli", return_value=_dag_payload([])) as run_cli:
        client.dag(models_dir="one-root")
    args = run_cli.call_args[0][0]
    assert args == ["dag", "--models", "one-root"], args


def test_run_model_scopes_to_the_pipeline_and_drops_the_override():
    client = _client(models_dir="custom-models")
    client._engine_version = (1, 70, 1)
    with patch.object(client, "run_cli", return_value=_run_payload()) as run_cli:
        client.run_model("stg_orders", pipeline="alpha")
    args = run_cli.call_args[0][0]
    assert args == ["run", "--model", "stg_orders", "--pipeline", "alpha"], args
    # Passing both would override the pipeline's own root with a project-wide
    # one — the discovery/execution split #1348 warns about.
    assert "--models" not in args


def test_run_model_without_a_pipeline_keeps_the_previous_argv():
    """Single-pipeline callers must be unaffected."""
    client = _client(models_dir="custom-models")
    with patch.object(client, "run_cli", return_value=_run_payload()) as run_cli:
        client.run_model("stg_orders")
    args = run_cli.call_args[0][0]
    assert args == ["run", "--model", "stg_orders", "--models", "custom-models"], args


def test_discovery_and_execution_resolve_the_same_root_for_a_discovered_node():
    """#1348 acceptance: asserted, not read.

    Drives execution from the node ``dag()`` actually returned, so a change that
    stops threading the node's pipeline fails here — which two independent argv
    assertions would not catch.
    """
    client = _client(models_dir="custom-models")
    nodes = [
        {"id": "transformation:one", "kind": "transformation", "label": "one", "pipeline": "alpha"},
        {"id": "transformation:two", "kind": "transformation", "label": "two", "pipeline": "beta"},
    ]
    client._engine_version = (1, 70, 1)
    with patch.object(client, "run_cli", return_value=_dag_payload(nodes)) as run_cli:
        dag = client.dag(models_dir=None)
    discovery_args = run_cli.call_args[0][0]
    assert "--models" not in discovery_args, discovery_args

    for node in dag.nodes:
        with patch.object(client, "run_cli", return_value=_run_payload()) as run_cli:
            client.run_model(node.label, pipeline=node.pipeline)
        exec_args = run_cli.call_args[0][0]
        # Execution names the node's own pipeline, so the engine resolves that
        # pipeline's configured root — the same one discovery used.
        assert "--pipeline" in exec_args, exec_args
        assert exec_args[exec_args.index("--pipeline") + 1] == node.pipeline
        # Neither side forces a whole-project root, so they cannot disagree.
        assert "--models" not in exec_args, exec_args


def test_per_pipeline_mode_refuses_an_engine_that_predates_it():
    """An accepted-but-older binary does something different, silently.

    Per-pipeline DAG resolution shipped in engine 1.68.0 and pipeline-scoped
    model execution in 1.69.0, but ``MIN_ROCKY_VERSION`` is 1.35.0 — so both
    opt-ins have to state their own floor. Without this, a 1.68 binary would
    discover a pipeline's configured root and then execute from ``models/``
    relative to the process CWD, which can build a same-named decoy.
    """
    client = _client(models_dir="custom-models")

    client._engine_version = (1, 67, 0)
    with pytest.raises(RockyVersionError):
        client.dag(models_dir=None)

    client._engine_version = (1, 68, 0)
    with pytest.raises(RockyVersionError):
        client.run_model("stg_orders", pipeline="alpha")

    # 1.68 is enough for discovery on its own.
    with patch.object(client, "run_cli", return_value=_dag_payload([])):
        client.dag(models_dir=None)


def test_unknown_engine_version_warns_rather_than_blocking():
    """Matches the surrounding fail-open policy, but must not be silent."""
    client = _client(models_dir="custom-models")
    client._engine_version = None
    client._version_checked = True
    with (
        patch.object(client, "run_cli", return_value=_dag_payload([])),
        patch.object(client._logger, "warning") as warn,
    ):
        client.dag(models_dir=None)
    assert warn.called, "a skipped version gate must be logged"


SPOOL_OUTPUT = json.dumps(
    {
        "version": "1.73.0",
        "command": "state-schedule-spool",
        "spool_path": "/srv/analytics/.rocky/pending-demands",
        "pending": [
            {
                "demand_uid": "4f1c",
                "pipeline": "orders",
                "kind": "id",
                "token": "8a72-delivery",
                "received_at": "2026-09-10T10:00:00Z",
                "body_hash": "deadbeef",
            }
        ],
        "skipped": [],
        "counts": {"pending": 1, "skipped": 0, "corrupt": 0},
    }
)


def test_schedule_spool_argv():
    """The read takes no arguments and forwards no ``--models``.

    The spool is anchored to the project root via the config, not to the models
    directory, so threading ``--models`` here would be noise the CLI ignores.
    """
    client = _client(models_dir="custom-models")
    with patch.object(client, "run_cli", return_value=SPOOL_OUTPUT) as run_cli:
        result = client.schedule_spool()
    run_cli.assert_called_once_with(["state", "schedule", "spool"])
    assert result.counts.pending == 1
    assert result.pending[0].pipeline == "orders"


def test_schedule_spool_parses_the_typed_document():
    """The client returns the typed model, not a dict.

    `received_at` arriving as a datetime is the point of the engine parsing the
    stored string rather than passing it through.
    """
    client = _client()
    with patch.object(client, "run_cli", return_value=SPOOL_OUTPUT):
        result = client.schedule_spool()
    assert result.pending[0].received_at.year == 2026
    assert result.spool_path.endswith("pending-demands")


@pytest.mark.parametrize(
    "run_kwargs",
    [
        {"side_effect": subprocess.TimeoutExpired(cmd="rocky", timeout=10)},
        {"side_effect": OSError("boom")},
        {"return_value": MagicMock(stdout="")},
        {"return_value": MagicMock(stdout="rocky not-a-version\n")},
    ],
)
def test_verify_version_transient_failure_is_not_cached_and_retries(run_kwargs, caplog):
    client = RockyClient(binary_path="rocky")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", **run_kwargs),
        caplog.at_level("WARNING"),
    ):
        client._verify_engine_version()
        client._verify_engine_version()
    assert client._version_checked is False
    # Warned once, not once per call.
    assert sum("minimum-version" in r.message for r in caplog.records) == 1

    good = MagicMock(stdout="rocky 99.0.0\n")
    with (
        patch("rocky_sdk.client.shutil.which", return_value="/bin/rocky"),
        patch("rocky_sdk.client.subprocess.run", return_value=good),
    ):
        client._verify_engine_version()
    assert client._version_checked is True
