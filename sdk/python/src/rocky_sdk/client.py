"""RockyClient — typed Python client wrapping the Rocky CLI binary.

The client exposes one method per Rocky CLI command. Each method builds the
right argv, invokes the binary via subprocess (or hits the ``rocky serve`` HTTP
API when ``server_url`` is set), parses the JSON output, and returns a Pydantic
model from :mod:`rocky_sdk.types`. Failures surface as
:class:`rocky_sdk.exceptions.RockyError` subclasses.

``run`` accepts a ``log_callback`` so callers (notebooks, orchestrators, the
``dagster-rocky`` adapter) can route the engine's live stderr progress wherever
they want. The subprocess concurrency model — single reader per pipe plus an
external watchdog — lives in :mod:`rocky_sdk._subprocess`.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import signal
import subprocess
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from pydantic import BaseModel, ValidationError

from rocky_sdk._subprocess import (
    accumulate_stdout,
    forward_stderr_to_sink,
    kill_process_group,
    redact_argv,
)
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
from rocky_sdk.types import (
    AiContractOutput,
    AiExplainResult,
    AiResult,
    AiSyncResult,
    AiTestResult,
    ApproveOutput,
    ArchiveApplyOutput,
    BranchPromoteOutput,
    CatalogOutput,
    CiResult,
    ColumnLineageResult,
    CompactApplyOutput,
    CompileResult,
    ComplianceOutput,
    ConformanceResult,
    CostOutput,
    DagResult,
    DiscoverResult,
    DoctorResult,
    FreshnessOutput,
    GcApplyOutput,
    HistoryResult,
    MetricsResult,
    ModelHistoryResult,
    ModelLineageResult,
    OptimizeResult,
    PackageAddOutput,
    PackageListOutput,
    PackageRemoveOutput,
    PackageUpdateOutput,
    PlanResult,
    ProductApproveOutput,
    ProductCompileOutput,
    ProductJournalOutput,
    ProductListOutput,
    ProductMonthCostOutput,
    ProductStatusOutput,
    ProductVerifyOutput,
    ProfileOutput,
    PromotePlan,
    ReconcileWatermarkOutput,
    RestoreApplyOutput,
    RetentionStatusOutput,
    ReviewStatusOutput,
    RunResult,
    ScheduleSpoolOutput,
    StateResult,
    TestResult,
    ValidateMigrationResult,
)

# Return type of :meth:`RockyClient.apply`. ``rocky apply <plan-id>`` does not
# emit a wrapping envelope — each plan kind prints its own output, so the parsed
# result is a discriminated union over those shapes. See :func:`_parse_apply`.
ApplyResult = (
    RunResult
    | GcApplyOutput
    | RestoreApplyOutput
    | CompactApplyOutput
    | ArchiveApplyOutput
    | BranchPromoteOutput
)

# Default subprocess timeout for any single Rocky CLI invocation. One hour is
# generous enough for full pipeline runs but still bounds runaway processes.
DEFAULT_TIMEOUT_SECONDS = 3600

# HTTP read timeout for the optional ``rocky serve`` fallback used by
# compile/lineage/metrics. Kept short — these endpoints are read-only.
DEFAULT_HTTP_TIMEOUT_SECONDS = 30

# Minimum Rocky binary version this SDK release is compatible with. Checked
# lazily on the first CLI invocation; an older binary raises
# :class:`RockyVersionError`. The floor is shared with the dagster-rocky adapter,
# whose plan/apply path needs a ``plan_id`` from ``rocky plan`` for every
# project shape; a replication-only project first got a content-addressed
# ``plan_id`` in engine 1.35.0 (#1984).
MIN_ROCKY_VERSION = "1.35.0"

# Transient `rocky --version` failures (timeout, OSError, unparseable output)
# allowed before the gate is skipped for the client's lifetime. Bounds the cost
# of a hanging binary to a few probes instead of one per command.
_MAX_VERSION_CHECK_ATTEMPTS = 3


class _Unset:
    """Sentinel distinguishing "argument omitted" from an explicit ``None``.

    Needed where ``None`` is itself meaningful — see :meth:`RockyClient.dag`,
    where omitting ``models_dir`` must keep the previous behaviour while an
    explicit ``None`` opts in to per-pipeline resolution.
    """

    __slots__ = ()


_UNSET = _Unset()

# Bytes of an inner payload surfaced on an error so the cause is visible without
# dumping potentially-MB blobs.
_JSON_ERROR_PREVIEW_BYTES = 500

_TModel = TypeVar("_TModel", bound=BaseModel)


def _parse_rocky_json(output: str, model_cls: type[_TModel], *, command: str) -> _TModel:
    """Parse Rocky CLI JSON into ``model_cls`` or raise :class:`RockyOutputParseError`.

    Pydantic raises ``ValidationError`` for both malformed JSON and schema drift;
    this wrapper distinguishes the two (``kind="json"`` vs ``"validation"``) and
    attaches the raw stdout so the caller can see what the binary actually wrote.
    """
    try:
        return model_cls.model_validate_json(output)
    except ValidationError as exc:
        raise RockyOutputParseError(
            command, stdout=output or "", parse_error=str(exc), kind="validation"
        ) from exc
    except json.JSONDecodeError as exc:
        # Defense in depth — pydantic wraps JSON errors in ValidationError in
        # modern versions, but this catches direct ``json.loads`` usage too.
        raise RockyOutputParseError(
            command, stdout=output or "", parse_error=str(exc), kind="json"
        ) from exc


def _validate_payload(
    payload: object, model_cls: type[_TModel], *, command: str, raw: str
) -> _TModel:
    """Validate an *already-parsed* JSON payload into ``model_cls``.

    Use this on the dispatch paths that ``json.loads`` the output to sniff a
    discriminant field (``command`` / apply-envelope): validating the parsed
    payload avoids re-parsing the same multi-MB string a second time via
    ``model_validate_json``. ``raw`` is the original stdout, surfaced on error
    so the caller still sees exactly what the binary wrote.
    """
    try:
        return model_cls.model_validate(payload)
    except ValidationError as exc:
        raise RockyOutputParseError(
            command, stdout=raw or "", parse_error=str(exc), kind="validation"
        ) from exc


def _parse_run_or_apply(output: str, *, command: str) -> RunResult:
    """Parse ``rocky run`` / ``rocky apply`` JSON into a :class:`RunResult`.

    ``rocky run`` stdout is the bare ``RunResult``. ``rocky apply`` stdout is the
    ``{plan_id, plan_kind, success, result}`` envelope; the inner ``result`` is
    the ``RunResult`` payload, unwrapped here. A ``success: false`` envelope
    raises :class:`RockyOutputParseError` (``kind="envelope"``) so a failed apply
    never reads as a successful run.
    """
    try:
        payload = json.loads(output)
    except json.JSONDecodeError as exc:
        raise RockyOutputParseError(
            command, stdout=output or "", parse_error=str(exc), kind="json"
        ) from exc

    if isinstance(payload, dict) and payload.get("command") == "apply":
        inner = payload.get("result")
        if not isinstance(inner, dict):
            raise RockyOutputParseError(
                command,
                stdout=output or "",
                parse_error="apply envelope missing inner result (expected dict under `result`)",
                kind="envelope",
                plan_id=str(payload.get("plan_id", "")),
                plan_kind=str(payload.get("plan_kind", "")),
            )
        if payload.get("success") is False:
            inner_preview = json.dumps(inner)[:_JSON_ERROR_PREVIEW_BYTES]
            raise RockyOutputParseError(
                command,
                stdout=output or "",
                parse_error="rocky reported success=false on the apply envelope",
                kind="envelope",
                plan_id=str(payload.get("plan_id", "")),
                plan_kind=str(payload.get("plan_kind", "")),
                inner_result_preview=inner_preview,
            )
        # Validate the unwrapped inner dict directly — no dumps→re-parse round trip.
        return _validate_payload(inner, RunResult, command=command, raw=output)

    # Non-envelope: `payload` is already the parsed RunResult dict; validate it
    # once instead of re-parsing `output` via model_validate_json.
    return _validate_payload(payload, RunResult, command=command, raw=output)


def _parse_apply(output: str) -> ApplyResult:
    """Parse ``rocky apply <plan-id>`` stdout by its actual ``command`` / shape.

    ``rocky apply`` never emits a wrapping envelope. The apply path for each plan
    kind prints its own output, discriminated by the top-level ``command`` field:

    * ``"run"`` — run / replication / ai_authored / backfill plans →
      :class:`RunResult`.
    * ``"compact apply"`` → :class:`CompactApplyOutput`.
    * ``"archive apply"`` → :class:`ArchiveApplyOutput`.
    * ``"branch promote"`` → :class:`BranchPromoteOutput`.
    * ``"apply"`` with restore markers (``restored``) →
      :class:`RestoreApplyOutput`.
    * ``"apply"`` with gc markers (``evicted``) →
      :class:`GcApplyOutput`.

    Anything else raises :class:`RockyOutputParseError` naming the received
    ``command`` so a schema change surfaces loudly instead of silently
    mis-parsing.
    """
    try:
        payload = json.loads(output)
    except json.JSONDecodeError as exc:
        raise RockyOutputParseError(
            "apply", stdout=output or "", parse_error=str(exc), kind="json"
        ) from exc

    if not isinstance(payload, dict):
        raise RockyOutputParseError(
            "apply",
            stdout=output or "",
            parse_error=f"apply output is not a JSON object: {payload!r}",
            kind="validation",
        )

    # `payload` is already parsed for the dispatch below; validate it directly
    # rather than re-parsing `output` a second time via model_validate_json.
    command = payload.get("command", "")
    if command == "run":
        return _validate_payload(payload, RunResult, command="apply", raw=output)
    if command == "compact apply":
        return _validate_payload(payload, CompactApplyOutput, command="apply", raw=output)
    if command == "archive apply":
        return _validate_payload(payload, ArchiveApplyOutput, command="apply", raw=output)
    if command == "branch promote":
        return _validate_payload(payload, BranchPromoteOutput, command="apply", raw=output)
    if command == "apply" and "restored" in payload:
        return _validate_payload(payload, RestoreApplyOutput, command="apply", raw=output)
    if command == "apply" and "evicted" in payload:
        return _validate_payload(payload, GcApplyOutput, command="apply", raw=output)

    raise RockyOutputParseError(
        "apply",
        stdout=output or "",
        parse_error=(
            f"unrecognized apply output (command={command!r}); expected one of "
            "'run' / 'compact apply' / 'archive apply' / 'branch promote' / "
            "restore apply / gc apply"
        ),
        kind="validation",
    )


def _validate_governance_override(override: dict | None) -> None:
    """Guard against the silent full-revoke footgun before spawning the binary.

    Mirrors the engine-side check so callers see the error in-process rather than
    paying a subprocess round-trip. Semantics match the engine exactly:

    * ``None`` / omitted → no-op.
    * ``workspace_ids`` absent → no-op (binding reconciliation skipped).
    * ``workspace_ids`` not a list → error.
    * ``workspace_ids = []`` without ``allow_empty_workspace_ids`` → error
      (would revoke every existing workspace binding on the target catalog).
    * ``workspace_ids = []`` with ``allow_empty_workspace_ids = True`` → no-op.
    * non-empty list → no-op.
    """
    if override is None:
        return
    if not isinstance(override, dict):
        raise RockyGovernanceError(
            f"governance_override must be a dict (or None), got {type(override).__name__}."
        )
    if "workspace_ids" not in override:
        return
    ws_ids = override["workspace_ids"]
    if not isinstance(ws_ids, list):
        raise RockyGovernanceError(
            f"governance_override.workspace_ids must be a list, got {type(ws_ids).__name__}."
        )
    if not ws_ids and not override.get("allow_empty_workspace_ids"):
        raise RockyGovernanceError(
            "governance_override.workspace_ids is empty. Rocky's binding reconciler "
            "would revoke every workspace binding on the target catalog. Pass "
            "allow_empty_workspace_ids=True if that's intentional, or omit the "
            "workspace_ids key to skip binding reconciliation."
        )


def _is_complete_json_object(stdout: str) -> bool:
    """Whether ``stdout`` is one complete JSON object, not a cut-off one.

    A process that dies while it writes leaves text that starts with ``{`` but
    does not parse. That is a failed command, not a partial result.
    """
    try:
        return isinstance(json.loads(stdout), dict)
    except (ValueError, RecursionError):
        return False


class RockyClient:
    """Typed client over the ``rocky`` CLI binary.

    Args:
        config_path: Path to ``rocky.toml``.
        binary_path: Path to the ``rocky`` binary (default ``"rocky"`` on PATH).
        state_path: Optional path to the state store file. ``None`` (default)
            omits ``--state-path`` so the engine resolves the location itself.
            Mutually exclusive with ``state_namespace``.
        state_namespace: Optional per-namespace state key (engine
            ``--state-namespace``). When set, ``--state-path`` is omitted.
        models_dir: Directory containing model files for model-aware commands,
            including compile, lineage, test, CI, AI, and compliance.
        contracts_dir: Optional directory containing contract files.
        server_url: Optional ``rocky serve`` URL. When set, ``compile``,
            ``lineage`` and ``metrics`` use the HTTP API instead of a subprocess.
        timeout_seconds: Wall-clock timeout for any one CLI invocation.
        logger: Logger for subprocess lifecycle + default stderr forwarding.
            Defaults to the ``rocky_sdk`` logger.
        mirror_stderr: When ``True``, also write each rocky stderr line to this
            process's ``sys.stderr`` (so an outer capture that only sees the real
            fds — e.g. Dagster's compute-log capture — preserves rocky tracing).
            Default ``False`` for clean library output.
    """

    def __init__(
        self,
        *,
        config_path: str = "rocky.toml",
        binary_path: str = "rocky",
        state_path: str | None = None,
        state_namespace: str | None = None,
        models_dir: str = "models",
        contracts_dir: str | None = None,
        server_url: str | None = None,
        timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
        logger: logging.Logger | None = None,
        mirror_stderr: bool = False,
    ) -> None:
        self.config_path = config_path
        self.binary_path = binary_path
        self.state_path = state_path
        self.state_namespace = state_namespace
        self.models_dir = models_dir
        self.contracts_dir = contracts_dir
        self.server_url = server_url
        self.timeout_seconds = timeout_seconds
        self._logger = logger or logging.getLogger("rocky_sdk")
        self._mirror_stderr = mirror_stderr
        self._resolved_binary: str | None = None
        self._version_checked = False
        self._version_warned = False
        self._version_attempts = 0
        # Parsed engine version, when it could be determined. Kept so a
        # per-feature floor can be checked without re-running ``--version``.
        self._engine_version: tuple[int, int, int] | None = None

    # ------------------------------------------------------------------ #
    # Binary resolution + version gate                                   #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _rocky_env() -> dict[str, str]:
        """Keep an outer Dagster Pipes launch out of ordinary Rocky calls."""
        return {
            key: value for key, value in os.environ.items() if not key.startswith("DAGSTER_PIPES_")
        }

    def _resolve_binary(self) -> str:
        """Resolve and memoize the path to the rocky binary.

        ``shutil.which`` walks ``$PATH`` once; the result is cached. When
        ``which`` returns ``None`` (bare name missing from ``$PATH``, or an
        absolute path that does not exist) the configured ``binary_path`` is
        returned unchanged so the downstream subprocess error still fires.
        """
        if self._resolved_binary is not None:
            return self._resolved_binary
        binary = shutil.which(self.binary_path) or self.binary_path
        self._resolved_binary = binary
        return binary

    def _warn_version_check_skipped(self, reason: str) -> None:
        """Log (once per client) that the version gate was skipped.

        ``_version_checked`` stays ``False`` so the next call retries the check,
        up to :data:`_MAX_VERSION_CHECK_ATTEMPTS` attempts in all.
        """
        self._version_attempts += 1
        if self._version_warned:
            return
        self._version_warned = True
        self._logger.warning(
            "%s; skipping the minimum-version (%s) check for this call. "
            "The check is retried up to %d times in all, then skipped for this client",
            reason,
            MIN_ROCKY_VERSION,
            _MAX_VERSION_CHECK_ATTEMPTS,
        )

    def _verify_engine_version(self) -> None:
        """Check the binary meets :data:`MIN_ROCKY_VERSION` (lazy, cached).

        Raises:
            RockyBinaryNotFoundError: The binary is missing.
            RockyVersionError: The binary is older than the minimum.
        """
        if self._version_checked or self._version_attempts >= _MAX_VERSION_CHECK_ATTEMPTS:
            return

        binary = self._resolve_binary()
        try:
            result = subprocess.run(
                [binary, "--version"],
                env=self._rocky_env(),
                capture_output=True,
                text=True,
                check=False,
                timeout=10,
            )
        except FileNotFoundError:
            raise RockyBinaryNotFoundError(self.binary_path) from None
        except (subprocess.TimeoutExpired, OSError):
            # Best-effort — don't block the actual command on a slow/odd env.
            # Do not mark the check done: a transient failure must not skip the
            # gate for the life of the client. Retry on the next call; warn once.
            self._warn_version_check_skipped("rocky --version timed out or could not be run")
            return

        # ``rocky --version`` outputs "rocky X.Y.Z" or just "X.Y.Z".
        version_str = result.stdout.strip().removeprefix("rocky ").strip()
        if not version_str:
            # Fail open (don't block the real command) but make it visible —
            # a silently-skipped gate is how an incompatible binary slips
            # through and surfaces later as a confusing parse error.
            self._warn_version_check_skipped("rocky --version produced no parseable version")
            return

        # First whitespace-delimited token is the version — trailing build
        # metadata like "1.34.0 (abc123)" must not defeat the gate. Then
        # strip pre-release / build suffix so dev builds (``1.17.4-dev``,
        # ``1.17.4+sha.abc``) gate against the matching release.
        core_version = version_str.split()[0].split("-", 1)[0].split("+", 1)[0]
        try:
            detected = tuple(int(p) for p in core_version.split(".")[:3])
            required = tuple(int(p) for p in MIN_ROCKY_VERSION.split(".")[:3])
        except ValueError:
            self._warn_version_check_skipped(f"could not parse rocky version {version_str!r}")
            return

        # Pad both sides to three components so a short version ("1.34")
        # compares as its semver equivalent ("1.34.0") — tuple comparison
        # would otherwise sort (1, 34) below (1, 34, 0) and reject it.
        detected += (0,) * (3 - len(detected))
        required += (0,) * (3 - len(required))
        self._engine_version = detected  # type: ignore[assignment]

        if detected < required:
            raise RockyVersionError(version_str, MIN_ROCKY_VERSION, binary)

        self._version_checked = True

    def _require_engine(self, minimum: str, feature: str) -> None:
        """Refuse a *feature* whose floor is above :data:`MIN_ROCKY_VERSION`.

        The package-wide minimum is deliberately low, so a method relying on
        newer engine behaviour has to state its own floor. Without this, an
        accepted-but-older binary silently does something different — the worst
        outcome here being a model discovered from one models root and executed
        from another.

        Matches the surrounding fail-open policy: when the version could not be
        determined the call proceeds with a warning, because a slow or unusual
        environment should not block every command. A silently skipped gate is
        how an incompatible binary reaches a confusing failure later, so the
        skip is logged.
        """
        self._verify_engine_version()
        if self._engine_version is None:
            self._logger.warning(
                "engine version unknown; proceeding with %s, which needs rocky >= %s",
                feature,
                minimum,
            )
            return
        required = tuple(int(x) for x in minimum.split(".")[:3])
        required += (0,) * (3 - len(required))
        if self._engine_version < required:
            detected = ".".join(str(x) for x in self._engine_version)
            raise RockyVersionError(detected, minimum, self._resolve_binary())

    # ------------------------------------------------------------------ #
    # argv construction                                                  #
    # ------------------------------------------------------------------ #

    def _build_cmd(self, args: list[str]) -> list[str]:
        """Prefix ``args`` with the binary + global flags (--config/--state/--output)."""
        binary = self._resolve_binary()
        cmd = [binary, "--config", self.config_path]
        # ``--state-namespace`` and ``--state-path`` are mutually exclusive: the
        # engine disables namespacing when an explicit ``--state-path`` is
        # present, so send exactly one. With neither set, the engine resolves
        # the state location itself.
        if self.state_namespace is not None:
            cmd += ["--state-namespace", self.state_namespace]
        elif self.state_path is not None:
            cmd += ["--state-path", self.state_path]
        cmd += ["--output", "json", *args]
        return cmd

    def _build_run_args(
        self,
        filter: str,
        *,
        governance_override: dict | None,
        pipeline: str | None = None,
        run_models: bool = False,
        partition: str | None = None,
        partition_from: str | None = None,
        partition_to: str | None = None,
        latest: bool = False,
        missing: bool = False,
        lookback: int | None = None,
        parallel: int | None = None,
        shadow_suffix: str | None = None,
        idempotency_key: str | None = None,
        defer: bool = False,
        defer_to: str | None = None,
    ) -> list[str]:
        """Build the argv for a fused ``rocky run`` invocation.

        Single source of truth for the run-path flag plumbing — adding a flag is
        a one-place change. Defensive: ``partition_from`` without ``partition_to``
        emits neither (the engine requires both for range mode).
        """
        return self._build_run_or_plan_args(
            "run",
            filter,
            governance_override=governance_override,
            pipeline=pipeline,
            run_models=run_models,
            partition=partition,
            partition_from=partition_from,
            partition_to=partition_to,
            latest=latest,
            missing=missing,
            lookback=lookback,
            parallel=parallel,
            shadow_suffix=shadow_suffix,
            idempotency_key=idempotency_key,
            defer=defer,
            defer_to=defer_to,
        )

    def _build_plan_args(
        self,
        filter: str,
        *,
        governance_override: dict | None,
        pipeline: str | None = None,
        run_models: bool = False,
        partition: str | None = None,
        partition_from: str | None = None,
        partition_to: str | None = None,
        latest: bool = False,
        missing: bool = False,
        lookback: int | None = None,
        parallel: int | None = None,
        shadow_suffix: str | None = None,
        idempotency_key: str | None = None,
        defer: bool = False,
        defer_to: str | None = None,
    ) -> list[str]:
        """Build the argv for ``rocky plan``.

        Used by the two-step plan + apply path (e.g. dagster Pipes) that needs the
        persisted ``plan_id``. ``--watch`` is intentionally omitted (no run-path
        counterpart; orchestrators own the re-run cadence).

        Raises:
            ValueError: ``defer`` or ``defer_to`` was supplied. Both flags exist
                on ``rocky run`` only, so the CLI rejects them at argument
                parsing and the plan never runs. Refused here, before spawning a
                subprocess, matching how the client already handles ``env`` on
                ``retention_status`` (#1404).
        """
        if defer or defer_to is not None:
            raise ValueError(
                "defer/defer_to are not supported by rocky plan (the flags are "
                "declared on `rocky run` only). Use run() for deferred "
                "resolution, or drop the argument from the plan call."
            )
        return self._build_run_or_plan_args(
            "plan",
            filter,
            governance_override=governance_override,
            pipeline=pipeline,
            run_models=run_models,
            partition=partition,
            partition_from=partition_from,
            partition_to=partition_to,
            latest=latest,
            missing=missing,
            lookback=lookback,
            parallel=parallel,
            shadow_suffix=shadow_suffix,
            idempotency_key=idempotency_key,
            defer=defer,
            defer_to=defer_to,
        )

    def _build_run_or_plan_args(
        self,
        verb: str,
        filter: str,
        *,
        governance_override: dict | None,
        pipeline: str | None,
        run_models: bool,
        partition: str | None,
        partition_from: str | None,
        partition_to: str | None,
        latest: bool,
        missing: bool,
        lookback: int | None,
        parallel: int | None,
        shadow_suffix: str | None,
        idempotency_key: str | None,
        defer: bool,
        defer_to: str | None,
    ) -> list[str]:
        """Shared flag plumbing for ``run`` and ``plan``.

        The engine backfilled MOST ``run`` flags onto ``plan``, but not all:
        ``--defer`` / ``--defer-to`` are declared on the ``Run`` clap variant
        only. Callers building the ``plan`` verb must reject them before they
        reach argv -- see :meth:`_build_plan_args` (#1404). Treating the two
        verbs as flag-identical is what produced an argv the CLI refuses to
        parse.
        """
        args = [verb, "--filter", filter]
        if pipeline is not None:
            args.extend(["--pipeline", pipeline])
        if governance_override:
            args.extend(["--governance-override", json.dumps(governance_override)])
        if run_models:
            args.extend(["--models", self.models_dir, "--all"])
        if shadow_suffix is not None:
            args.extend(["--shadow", "--shadow-suffix", shadow_suffix])
        if partition is not None:
            args.extend(["--partition", partition])
        if partition_from is not None and partition_to is not None:
            args.extend(["--from", partition_from, "--to", partition_to])
        if latest:
            args.append("--latest")
        if missing:
            args.append("--missing")
        if lookback is not None:
            args.extend(["--lookback", str(lookback)])
        if parallel is not None:
            args.extend(["--parallel", str(parallel)])
        if idempotency_key is not None:
            args.extend(["--idempotency-key", idempotency_key])
        if defer:
            args.append("--defer")
        if defer_to is not None:
            args.extend(["--defer-to", defer_to])
        return args

    # ------------------------------------------------------------------ #
    # Subprocess + HTTP plumbing                                         #
    # ------------------------------------------------------------------ #

    def run_cli(
        self,
        args: list[str],
        *,
        allow_partial: bool = False,
        log_callback: Callable[[str], None] | None = None,
        timeout_seconds: int | None = None,
    ) -> str:
        """Execute the Rocky CLI and return stdout.

        Spawns the binary via ``subprocess.Popen`` with separated stdout/stderr,
        starts dedicated reader threads on each pipe, and relies on an external
        watchdog thread (not ``communicate(timeout=)``) to enforce the wall-clock
        timeout. Each non-empty stderr line is appended to a failure-tail buffer
        and handed to ``log_callback`` for live routing.

        Args:
            args: CLI arguments after the global flags. ``--config``,
                ``--state-path`` / ``--state-namespace`` and ``--output json``
                are inserted automatically by :meth:`_build_cmd`.
            allow_partial: Return stdout on a non-zero exit when stdout is one
                complete JSON object (Rocky's partial-success semantics).
            log_callback: Per-stderr-line sink. Defaults to the client's logger
                (``"rocky: <line>"`` at INFO).
            timeout_seconds: Per-call wall-clock override for the watchdog. When
                ``None`` (default), the client's construction-time
                ``timeout_seconds`` governs. When set it must be positive, and
                overrides that budget for this one invocation only.

        Raises:
            RockyBinaryNotFoundError: The binary is missing.
            RockyTimeoutError: The subprocess exceeded the effective timeout (the
                per-call ``timeout_seconds`` when given, else the client default).
            ValueError: ``timeout_seconds`` was supplied and non-positive.
            RockyPartialFailure: Non-zero exit, stdout is one complete JSON
                object, and ``allow_partial=False``.
            RockyCommandError: Any other non-zero exit, including one that left
                cut-off JSON on stdout.
        """
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ValueError(
                f"timeout_seconds must be a positive number of seconds, got {timeout_seconds!r}"
            )
        # A per-call override wins for this invocation only; otherwise the
        # construction-time budget governs the watchdog and the timeout error.
        effective_timeout = self.timeout_seconds if timeout_seconds is None else timeout_seconds
        self._verify_engine_version()
        cmd = self._build_cmd(args)
        sink = log_callback or (lambda line: self._logger.info("rocky: %s", line))

        # Inherit the parent environment and force-suppress engine deprecation
        # notices (operator-overridable via setdefault).
        rocky_env = self._rocky_env()
        rocky_env.setdefault("ROCKY_SUPPRESS_DEPRECATION", "1")
        popen_kwargs: dict[str, object] = {
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "bufsize": 1,  # line-buffered so readers see lines as they're written
            "env": rocky_env,
        }
        # POSIX-only process-group isolation so the watchdog's os.killpg reaches
        # any children rocky spawns. Windows has no equivalent; proc.kill()
        # handles the single-process case.
        if os.name != "nt":
            popen_kwargs["start_new_session"] = True

        t0 = time.monotonic()
        try:
            proc = subprocess.Popen(cmd, **popen_kwargs)  # noqa: S603 - typed argv
        except (FileNotFoundError, PermissionError, NotADirectoryError):
            # RockyBinaryNotFoundError's contract is "could not be found *or
            # executed*" — a non-executable file (PermissionError) or a path
            # component that isn't a directory maps to the same typed error
            # instead of leaking a raw OSError to the caller.
            raise RockyBinaryNotFoundError(self.binary_path) from None

        self._logger.info(
            "rocky subprocess started: pid=%s timeout_s=%s cmd=%s",
            proc.pid,
            effective_timeout,
            " ".join(redact_argv(cmd)),
        )

        # Sole-reader threads must start before proc.wait() so they drain the
        # pipe buffers concurrently with rocky writing (else a large write
        # blocks rocky and we deadlock).
        #
        # stderr is bounded: only the last 20 lines are ever consumed (the
        # failure tail below), so a multi-hour verbose run (engine `info!`
        # tracing goes to stderr) does not accumulate tens of MB for 20 lines
        # of value. The reader still sees and forwards every line live.
        stderr_lines: deque[str] = deque(maxlen=20)
        stdout_chunks: list[str] = []
        stderr_reader = threading.Thread(
            target=forward_stderr_to_sink,
            args=(proc.stderr, sink, stderr_lines),
            kwargs={"mirror_to_stderr": self._mirror_stderr},
            daemon=True,
            name="rocky-stderr-forwarder",
        )
        stdout_reader = threading.Thread(
            target=accumulate_stdout,
            args=(proc.stdout, stdout_chunks),
            daemon=True,
            name="rocky-stdout-accumulator",
        )
        stderr_reader.start()
        stdout_reader.start()

        # Watchdog: hard-kill the process group if not dismissed within timeout.
        # `watchdog_killed` records that the watchdog itself performed the kill,
        # so a timeout is never inferred from the exit status alone — an external
        # SIGKILL (e.g. the kernel OOM killer) also yields returncode == -9 and
        # must surface as a command failure, not a timeout.
        fired = threading.Event()
        watchdog_killed = threading.Event()

        def _watchdog() -> None:
            if not fired.wait(effective_timeout):
                watchdog_killed.set()
                kill_process_group(proc)

        watchdog = threading.Thread(target=_watchdog, daemon=True, name="rocky-watchdog")
        watchdog.start()

        try:
            # No timeout on wait(): the watchdog enforces it by killing the
            # process externally. communicate(timeout=) raced with the stderr
            # reader on the same pipe FD and failed to fire.
            proc.wait()
        finally:
            # Dismiss the watchdog first, then drain the readers (the pipes are
            # closed on the subprocess side, so the readers hit EOF and exit).
            fired.set()
            watchdog.join(timeout=1.0)
            stderr_reader.join(timeout=2.0)
            stdout_reader.join(timeout=2.0)

        duration_ms = int((time.monotonic() - t0) * 1000)
        stdout = "".join(stdout_chunks)
        stderr_tail = "\n".join(stderr_lines)

        # A timeout requires both signals: the watchdog fired AND the exit status
        # reflects its kill (POSIX: -SIGKILL; Windows: proc.kill() exits non-zero).
        # The returncode guard drops the race where the process finished on its
        # own in the instant before the kill landed.
        if os.name == "nt":
            killed_by_watchdog = watchdog_killed.is_set() and proc.returncode != 0
        else:
            killed_by_watchdog = watchdog_killed.is_set() and proc.returncode == -signal.SIGKILL

        # Parsed once, and never on a timeout or a clean exit: stdout can be large.
        is_partial = (
            not killed_by_watchdog and proc.returncode != 0 and _is_complete_json_object(stdout)
        )

        if killed_by_watchdog:
            outcome = "timeout-killed"
        elif proc.returncode == 0:
            outcome = "success"
        elif allow_partial and is_partial:
            outcome = "partial-success"
        else:
            outcome = "failure"

        self._logger.info(
            "rocky subprocess ended: pid=%s returncode=%s duration_ms=%d outcome=%s",
            proc.pid,
            proc.returncode,
            duration_ms,
            outcome,
        )

        if killed_by_watchdog:
            raise RockyTimeoutError(
                effective_timeout,
                stderr_tail=stderr_tail,
                duration_ms=duration_ms,
                pid=proc.pid,
            )

        if proc.returncode == 0:
            return stdout

        if is_partial:
            if allow_partial:
                return stdout
            raise RockyPartialFailure(
                proc.returncode,
                stdout=stdout,
                stderr_tail=stderr_tail,
                duration_ms=duration_ms,
            )

        raise RockyCommandError(proc.returncode, stderr_tail=stderr_tail, duration_ms=duration_ms)

    def _http_get(self, path: str) -> str:
        """GET a JSON document from the ``rocky serve`` HTTP API."""
        if self.server_url is None:
            raise RockyServerError("", error="HTTP fallback called but server_url is not set")
        url = f"{self.server_url.rstrip('/')}{path}"
        try:
            with urllib.request.urlopen(  # noqa: S310 - URL from validated config
                url, timeout=DEFAULT_HTTP_TIMEOUT_SECONDS
            ) as resp:
                return resp.read().decode("utf-8")
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            raise RockyServerError(url, error=str(exc)) from None

    # ------------------------------------------------------------------ #
    # Governance pre-flight (exposed for callers that build their own argv)
    # ------------------------------------------------------------------ #

    @staticmethod
    def validate_governance_override(override: dict | None) -> None:
        """Raise :class:`RockyGovernanceError` if ``override`` would full-revoke.

        See :func:`_validate_governance_override` for the exact semantics.
        """
        _validate_governance_override(override)

    # ------------------------------------------------------------------ #
    # Discovery & execution                                              #
    # ------------------------------------------------------------------ #

    def discover(
        self,
        *,
        pipeline: str | None = None,
        emit_fivetran_state_to: str | Path | None = None,
    ) -> DiscoverResult:
        """Run ``rocky discover`` and return the parsed result.

        Args:
            pipeline: Pipeline name (required when multiple pipelines are defined).
            emit_fivetran_state_to: Optional path to write the canonical Fivetran
                state envelope to as a side effect (atomic + idempotent). The
                envelope is delivered only to the file, not in the return value.

        Example:

            List each discovered source and its tables::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.discover(pipeline="bronze")

                for source in result.sources:
                    print(source.id, source.source_type)
                    for table in source.tables:
                        print("  ", table.name, table.row_count)

            :attr:`~rocky_sdk.types.DiscoverResult.failed_sources` is the field
            to check before acting on absence. A source missing from
            ``sources`` because its metadata fetch failed is NOT evidence it
            was removed upstream, so a consumer diffing against a prior run
            must not delete on that basis::

                if result.failed_sources:
                    # Unknown state — reconcile later rather than deleting.
                    raise RuntimeError(f"{len(result.failed_sources)} sources unreadable")
        """
        args = ["discover"]
        if pipeline is not None:
            args.extend(["--pipeline", pipeline])
        if emit_fivetran_state_to is not None:
            args.extend(["--emit-fivetran-state-to", str(emit_fivetran_state_to)])
        return _parse_rocky_json(self.run_cli(args), DiscoverResult, command="discover")

    def plan(
        self,
        filter: str | None = None,
        *,
        pipeline: str | None = None,
        env: str | None = None,
    ) -> PlanResult:
        """Run ``rocky plan`` and return the parsed plan.

        When Rocky persists a plan, it writes a content-addressed file at
        ``.rocky/plans/<plan_id>.json``. Pass its ``plan_id`` to
        :meth:`apply` to execute it. A compile refusal raises
        :class:`RockyCommandError` and persists no plan.

        Example:

            Review the planned statements, then execute the plan::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                plan = client.plan("client=acme")

                for statement in plan.statements:
                    print(statement.purpose, "->", statement.target)
                    print(statement.sql)

                # Apply a persisted plan, including a replication-only plan.
                if plan.plan_id is not None:
                    result = client.apply(plan.plan_id)

            Governance previews (``classification_actions``,
            ``mask_actions``, ``retention_actions``) are always empty from
            this method. ``rocky plan`` lists them only where ``rocky run``
            reconciles governance, which needs ``--all`` or ``--models``, and
            this method passes neither. Run the CLI with ``--all`` or
            ``--models`` to see them. An empty list does not mean "not
            configured". ``env`` therefore changes no governance row here.
        """
        args = ["plan"]
        if filter is not None:
            args.extend(["--filter", filter])
        if pipeline is not None:
            args.extend(["--pipeline", pipeline])
        if env is not None:
            args.extend(["--env", env])
        return _parse_rocky_json(self.run_cli(args), PlanResult, command="plan")

    def apply(self, plan_id: str, *, expect_spec_digest: str | None = None) -> ApplyResult:
        """Run ``rocky apply <plan-id>`` and return the parsed result.

        Reads ``.rocky/plans/<plan_id>.json`` and dispatches by kind. Each plan
        kind's apply path prints its OWN output (there is no wrapping envelope),
        so the return type is a discriminated union: run / replication /
        ai_authored / backfill plans yield a :class:`RunResult`; ``restore`` and
        ``gc`` plans yield :class:`RestoreApplyOutput` and :class:`GcApplyOutput`,
        respectively; compact / archive / promote plans yield their respective
        outputs. See :func:`_parse_apply`.

        Args:
            plan_id: The 64-char blake3 plan identifier.
            expect_spec_digest: Passes ``--expect-spec-digest``: the engine
                refuses unless the plan payload's ``spec_digest`` equals this
                exact string. The gate is fail-closed both ways — a
                product-bound plan REQUIRES it (a bare apply is refused), and
                passing it against a plan with no ``spec_digest`` is refused
                too. The value MUST come from your own independently approved
                product-spec source (the approved spec snapshot you intend to
                fulfil) — NEVER from :meth:`review_status`. The plan carries
                the digest it was authored against, so feeding
                ``review_status.spec_digest`` back here compares the plan
                against itself and always passes; the gate then proves
                nothing. Use ``review_status.spec_digest`` only to DETECT what
                the plan pinned, and compare it against your approved
                snapshot's digest.

        Example:

            Because the return type is a union, narrow before reading
            kind-specific fields — ``tables_copied`` exists on a run-shaped
            result and on none of the others::

                from rocky_sdk import RockyClient, RunResult

                client = RockyClient(config_path="rocky.toml")
                result = client.apply("a1b2c3d4")

                if isinstance(result, RunResult):
                    print(result.tables_copied, "copied;", result.tables_failed, "failed")
                else:
                    # gc / restore / compact / archive / promote plan kinds.
                    print(type(result).__name__)
        """
        args = ["apply", plan_id]
        if expect_spec_digest is not None:
            args.extend(["--expect-spec-digest", expect_spec_digest])
        return _parse_apply(self.run_cli(args, allow_partial=True))

    def review_status(self, plan_id: str) -> ReviewStatusOutput:
        """Run ``rocky review <plan-id> --status`` and return the typed state.

        The read-only marker oracle: whether a well-formed sign-off marker
        naming the plan exists (``reviewed``), who approved it and when, and
        the plan's product binding (``product_id`` / ``spec_digest``) when it
        carries one. Poll this instead of probing the marker file — the marker
        is an engine-internal artifact, and a malformed or mismatched marker
        is a command ERROR here (raised as :class:`RockyCommandError`), never
        a silent ``reviewed=False``.

        ``spec_digest`` here is what the PLAN pinned — use it to detect the
        plan's binding, never as the expectation you pass back to
        :meth:`apply` (that comparison is the plan against itself, and always
        passes). The apply-time expectation comes from your own approved
        product-spec snapshot.

        Example:

            Wait for the human sign-off, verify the plan pinned the spec
            revision YOU approved, then apply with that independently held
            digest::

                # The digest of the spec revision you approved, from your own
                # source of truth — not read back from the plan.
                approved_digest = my_product_spec.approved_digest

                status = client.review_status(plan_id)
                if not status.reviewed:
                    raise RuntimeError("plan not signed off yet")
                if status.spec_digest != approved_digest:
                    raise RuntimeError(
                        f"plan was authored against {status.spec_digest}, "
                        f"not the approved {approved_digest} — re-propose"
                    )
                client.apply(plan_id, expect_spec_digest=approved_digest)
        """
        return _parse_rocky_json(
            self.run_cli(["review", plan_id, "--status"]),
            ReviewStatusOutput,
            command="review_status",
        )

    def product_verify(self, product: str) -> ProductVerifyOutput:
        """Run ``rocky product verify <product>`` and return the typed report.

        The frozen ``propose_only`` posture (default require_review, an
        exactly-scoped budget-free agent propose-allow, apply
        require_review/deny), classification-tag resolution, and identity
        collisions — evaluated by the engine's own policy evaluator against
        the post-image the lowering would create. ``status`` is ``pass`` /
        ``needs_input`` / ``fail``; on ``needs_input`` the ``paste_block``
        field carries the corrected ``[policy]`` block.

        The CLI exits 1/2 on the non-pass statuses but still prints the full
        JSON report — ``allow_partial=True`` returns that JSON (the doctor
        pattern), so callers triage ``status`` from the result, not from the
        exit code.

        Example:

            Branch on ``status``, not on a caught exception, since the
            non-pass statuses are not errors here::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.product_verify("orders_mart")

                if result.status == "pass":
                    print("verified:", result.spec_digest)
                elif result.status == "needs_input":
                    print("edit [policy] to:")
                    print(result.paste_block)
                else:
                    print("verify failed:", result.reason)
        """
        return _parse_rocky_json(
            self.run_cli(["product", "verify", product], allow_partial=True),
            ProductVerifyOutput,
            command="product_verify",
        )

    def product_compile(self, product: str) -> ProductCompileOutput:
        """Run ``rocky product compile <product>`` — verify, then lower.

        Phase A renders the spec-owned contract; Phase B (once the drafted
        sidecar exists) merges the spec-owned metadata. Every generation
        commits through the staged journaled protocol with the manifest
        rename as the marker.

        Example:

            Compile, then check whether the working spec has moved past
            the approval it was last checked against::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.product_compile("orders_mart")

                print(result.phase, "->", result.manifest_path)
                for artifact in result.artifacts:
                    print(" ", artifact.path, artifact.sha256)

                if result.spec_matches_approval is False:
                    print("spec has moved past the approval: re-approve before fulfilling")
        """
        return _parse_rocky_json(
            self.run_cli(["product", "compile", product]),
            ProductCompileOutput,
            command="product_compile",
        )

    def product_approve(self, product: str) -> ProductApproveOutput:
        """Run ``rocky product approve <product>`` — the authority transition.

        Writes the immutable digest-addressed snapshot first, then one
        state-store transaction (approval record + fulfillment state +
        journal row). Re-approving the already-approved digest is a no-op
        with ``already_approved = True``.

        Example:

            Distinguish a fresh approval from a repeat of one already on
            record::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.product_approve("orders_mart")

                if result.already_approved:
                    print("already approved at", result.approved_at)
                else:
                    print("approved", result.spec_digest, "by", result.approver)
        """
        return _parse_rocky_json(
            self.run_cli(["product", "approve", product]),
            ProductApproveOutput,
            command="product_approve",
        )

    def product_status(self, product: str) -> ProductStatusOutput:
        """Run ``rocky product status <product>`` — the read-only report.

        Spec identity, committed lowering phase, artifact byte-verification,
        pending staging journal, approval + snapshot integrity, and the
        persisted fulfillment state. Never mutates.

        Example:

            Check byte-verification before trusting a committed artifact
            downstream::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.product_status("orders_mart")

                if not result.spec_present:
                    # False covers both "no products/orders_mart.toml" and
                    # "the file exists but does not parse". spec_error says
                    # which, when the CLI knows.
                    print("no usable spec:", result.spec_error)
                elif result.artifact_problems:
                    print("byte-verification failed:", result.artifact_problems)
                else:
                    print(result.committed_phase, "committed;", result.journal_rows, "journal rows")
        """
        return _parse_rocky_json(
            self.run_cli(["product", "status", product]),
            ProductStatusOutput,
            command="product_status",
        )

    def product_list(self) -> ProductListOutput:
        """Run ``rocky product list`` — every product, one status row each.

        The union of ``products/*.toml`` and every name the state store
        holds a fulfillment or approval record for, sorted by name. A
        project with no products returns an empty list, not an error.
        Never mutates.

        Example:

            List every product with its committed phase, flagging any
            whose committed artifacts no longer match their manifest::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.product_list()

                for product in result.products:
                    print(product.name, product.committed_phase, product.fulfill_state)
                    if product.artifact_problems:
                        print("  byte-verification problems:", product.artifact_problems)
        """
        return _parse_rocky_json(
            self.run_cli(["product", "list"]),
            ProductListOutput,
            command="product_list",
        )

    def package_add(
        self,
        spec: str,
        *,
        vars: dict[str, str] | None = None,
        target_schema: str | None = None,
        compiled: str | None = None,
        build_empty: bool | None = None,
        allow_secret_var: bool = False,
        dbt_timeout: int | None = None,
        timeout_seconds: int | None = None,
    ) -> PackageAddOutput:
        """Run ``rocky package add <namespace>/<name>[@<version>]``.

        Vendors a dbt Hub package (e.g. ``fivetran/stripe@>=1.0.0,<2.0.0``)
        as Rocky models under ``models/packages/<package>/`` and records it in
        ``rocky-packages.lock``. Runs dbt once (``deps``, ``compile``) unless
        ``compiled`` names an already-compiled dbt project. ``build_empty=True``
        first runs ``dbt run --empty``, which writes empty
        ``rocky_package_build*`` schemas to the warehouse and runs package
        hooks; packages whose macros read upstream columns (Fivetran staging)
        need it or ``compiled``, and are refused (E055) without either.
        ``allow_secret_var`` accepts credential-like var names (vars are
        stored in clear text in the lockfile); ``dbt_timeout`` limits each dbt
        step, in seconds (engine default 1800).
        A refusal raises ``RockyCommandError``; findings to review (W055) come
        back in ``diagnostics``.

        Example:

            Vendor the Fivetran Stripe package and check what did not map::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.package_add(
                    "fivetran/stripe@>=1.0.0,<2.0.0",
                    vars={"stripe_schema": "raw_stripe"},
                    build_empty=True,
                )

                print(len(result.package.models), "models vendored")
                for d in result.diagnostics:
                    print(d.code, d.message)
        """
        args = ["package", "add", spec, *_package_build_args(vars, target_schema, compiled)]
        args.extend(_build_empty_args(build_empty))
        args.extend(_dbt_run_args(allow_secret_var, dbt_timeout))
        return _parse_rocky_json(
            self.run_cli(args, timeout_seconds=timeout_seconds),
            PackageAddOutput,
            command="package_add",
        )

    def package_update(
        self,
        name: str | None = None,
        *,
        vars: dict[str, str] | None = None,
        compiled: str | None = None,
        build_empty: bool | None = None,
        allow_secret_var: bool = False,
        dbt_timeout: int | None = None,
        timeout_seconds: int | None = None,
    ) -> PackageUpdateOutput:
        """Run ``rocky package update [<name>]``.

        Recompiles vendored packages (all of them when ``name`` is ``None``)
        in the mode recorded in the lockfile; ``build_empty`` overrides it.
        Files you edited are never overwritten: when upstream also changed
        one, the new version is written beside it as ``<file>.incoming``.

        Example:

            Update every package and list the files that need a manual merge::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.package_update()

                for pkg in result.packages:
                    for path in pkg.files_incoming:
                        print("merge by hand:", path, "->", path + ".incoming")
        """
        args = ["package", "update"]
        if name is not None:
            args.append(name)
        args.extend(_package_build_args(vars, None, compiled))
        args.extend(_build_empty_args(build_empty))
        args.extend(_dbt_run_args(allow_secret_var, dbt_timeout))
        return _parse_rocky_json(
            self.run_cli(args, timeout_seconds=timeout_seconds),
            PackageUpdateOutput,
            command="package_update",
        )

    def package_list(self) -> PackageListOutput:
        """Run ``rocky package list`` — vendored packages from the lockfile,
        with any locally edited, missing, or pending ``.incoming`` files.
        Never mutates.

        Example:

            Flag packages with local edits::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                for pkg in client.package_list().packages:
                    print(pkg.name, pkg.version, len(pkg.models), "models")
                    if pkg.files_modified:
                        print("  edited:", pkg.files_modified)
        """
        return _parse_rocky_json(
            self.run_cli(["package", "list"]),
            PackageListOutput,
            command="package_list",
        )

    def package_remove(self, name: str, *, force: bool = False) -> PackageRemoveOutput:
        """Run ``rocky package remove <name>``.

        Deletes the package's vendored files and its lock entry. Refuses
        (``RockyCommandError``, E055) when you edited a vendored file, unless
        ``force`` is set.

        Example:

            Remove a package, keeping edits safe by default::

                from rocky_sdk import RockyClient, RockyCommandError

                client = RockyClient(config_path="rocky.toml")
                try:
                    result = client.package_remove("stripe")
                except RockyCommandError as exc:
                    print("refused:", exc.stderr_tail)
                else:
                    print(len(result.files_deleted), "files deleted")
        """
        args = ["package", "remove", name]
        if force:
            args.append("--force")
        return _parse_rocky_json(
            self.run_cli(args),
            PackageRemoveOutput,
            command="package_remove",
        )

    def product_journal(self, product: str) -> ProductJournalOutput:
        """Run ``rocky product journal <name>`` — the product's fulfillment
        journal, every persisted transition in append order.

        Read through the same store function the fulfillment loop reads
        through. A known product with no rows returns an empty journal; a
        product the project does not know fails with ``RockyCommandError``
        (exit 1). Never mutates.

        Example:

            An unknown product surfaces as
            :class:`~rocky_sdk.exceptions.RockyCommandError`, with the
            engine's reason in ``stderr_tail``. An empty journal is a normal
            result with no rows, not an error, so do not read one as the
            other::

                from rocky_sdk import RockyClient, RockyCommandError

                client = RockyClient(config_path="rocky.toml")

                try:
                    result = client.product_journal("orders_mart")
                except RockyCommandError as exc:
                    print("product journal failed:", exc.stderr_tail)
                else:
                    if not result.rows:
                        print("orders_mart has no fulfillment history yet")
                    for row in result.rows:
                        print(row.seq, row.at, row.event, "->", row.to_state)
        """
        return _parse_rocky_json(
            self.run_cli(["product", "journal", product]),
            ProductJournalOutput,
            command="product_journal",
        )

    def run(
        self,
        filter: str,
        governance_override: dict | None = None,
        *,
        pipeline: str | None = None,
        run_models: bool = False,
        partition: str | None = None,
        partition_from: str | None = None,
        partition_to: str | None = None,
        latest: bool = False,
        missing: bool = False,
        lookback: int | None = None,
        parallel: int | None = None,
        shadow_suffix: str | None = None,
        idempotency_key: str | None = None,
        defer: bool = False,
        defer_to: str | None = None,
        log_callback: Callable[[str], None] | None = None,
        timeout_seconds: int | None = None,
    ) -> RunResult:
        """Run ``rocky run --filter <key=value>`` and return the parsed result.

        Spawns a single fused plan+apply ``rocky run``. Partial success (some
        tables fail, others succeed) returns the parsed result so callers can act
        on the tables that did materialize.

        Args:
            filter: Component filter (e.g. ``"client=acme"``).
            governance_override: Optional per-run governance config (workspace_ids,
                grants), merged additively with ``rocky.toml`` defaults. Validated
                in-process before the spawn.
            run_models: Also execute compiled models (``--models`` + ``--all``).
            partition / partition_from / partition_to / latest / missing /
                lookback / parallel: Partition selection (see the CLI docs).
            shadow_suffix: Enable shadow mode with this table-name suffix.
            idempotency_key: Opaque dedup token. ⚠️ stored verbatim — no secrets.
            defer / defer_to: Resolve unbuilt ``ref()`` upstreams against an
                existing schema instead of rebuilding.
            log_callback: Per-stderr-line sink for live progress (e.g. ``print``).
            timeout_seconds: Per-call watchdog override (positive seconds). When
                ``None`` (default), the client's construction-time
                ``timeout_seconds`` governs this run. A tenant-collapsed run that
                copies a heavy client's tables in one invocation can pass a larger
                budget here without relaxing it for every other run.

        Example:

            Run one client's tables and stream progress, then act on partial
            success — a failed run still reports what DID materialize::

                from rocky_sdk import RockyClient

                client = RockyClient(config_path="rocky.toml")
                result = client.run("client=acme", log_callback=print)

                print(result.status, result.tables_copied, "copied")

                # Partial success is a normal return, not an exception: check
                # `errors` rather than assuming a returned result means success.
                # `asset_key` is the path as a list of segments, not a string.
                for failure in result.errors:
                    print("failed:", ".".join(failure.asset_key), failure.error)

            To also execute compiled models in the same invocation, pass
            ``run_models=True``::

                result = client.run("client=acme", run_models=True)
        """
        _validate_governance_override(governance_override)
        run_args = self._build_run_args(
            filter,
            governance_override=governance_override,
            pipeline=pipeline,
            run_models=run_models,
            partition=partition,
            partition_from=partition_from,
            partition_to=partition_to,
            latest=latest,
            missing=missing,
            lookback=lookback,
            parallel=parallel,
            shadow_suffix=shadow_suffix,
            idempotency_key=idempotency_key,
            defer=defer,
            defer_to=defer_to,
        )
        # Forward the per-call override only when supplied so the default path
        # calls ``run_cli`` exactly as before (construction-time budget wins).
        if timeout_seconds is None:
            stdout = self.run_cli(run_args, allow_partial=True, log_callback=log_callback)
        else:
            stdout = self.run_cli(
                run_args,
                allow_partial=True,
                log_callback=log_callback,
                timeout_seconds=timeout_seconds,
            )
        return _parse_run_or_apply(stdout, command="run")

    def run_model(
        self,
        model_name: str,
        *,
        pipeline: str | None = None,
        filter: str | None = None,
        partition: str | None = None,
        partition_from: str | None = None,
        partition_to: str | None = None,
        latest: bool = False,
        missing: bool = False,
        lookback: int | None = None,
        parallel: int | None = None,
    ) -> RunResult:
        """Run ``rocky run --model <name>`` for a single compiled model.

        ``--model`` skips the replication phase and executes only the named model.

        ``pipeline`` names the transformation pipeline the model belongs to. When
        given, ``--models`` is **not** sent: the engine resolves that pipeline's
        own configured root, which is what :meth:`dag` discovers against. On a
        project with two or more transformation pipelines the engine refuses a
        bare ``--model`` regardless of ``--models`` ("cannot know which pipeline
        (and adapter) the model belongs to"), so ``--pipeline`` is the only way
        to execute one — and passing both would override the pipeline's root
        with a whole-project one, which is the discovery/execution split #1348
        warns about.

        Leaving ``pipeline`` at ``None`` keeps the previous argv exactly, for
        single-pipeline callers.
        """
        args = ["run", "--model", model_name]
        if pipeline is not None:
            self._require_engine("1.69.0", "run_model(pipeline=...)")
            args.extend(["--pipeline", pipeline])
        else:
            args.extend(["--models", self.models_dir])
        if filter is not None:
            args.extend(["--filter", filter])
        if partition is not None:
            args.extend(["--partition", partition])
        if partition_from is not None and partition_to is not None:
            args.extend(["--from", partition_from, "--to", partition_to])
        if latest:
            args.append("--latest")
        if missing:
            args.append("--missing")
        if lookback is not None:
            args.extend(["--lookback", str(lookback)])
        if parallel is not None:
            args.extend(["--parallel", str(parallel)])
        return _parse_rocky_json(self.run_cli(args, allow_partial=True), RunResult, command="run")

    def resume_run(
        self,
        run_id: str | None = None,
        *,
        filter: str = "",
        governance_override: dict | None = None,
    ) -> RunResult:
        """Resume a failed run from where it left off (latest when ``run_id`` is None)."""
        _validate_governance_override(governance_override)
        args: list[str] = ["run"]
        if run_id is not None:
            args.extend(["--resume", run_id])
        else:
            args.append("--resume-latest")
        if filter:
            args.extend(["--filter", filter])
        if governance_override:
            args.extend(["--governance-override", json.dumps(governance_override)])
        return _parse_rocky_json(self.run_cli(args, allow_partial=True), RunResult, command="run")

    def state(self) -> StateResult:
        """Run ``rocky state`` and return the parsed watermarks/checkpoints."""
        return _parse_rocky_json(self.run_cli(["state"]), StateResult, command="state")

    def reconcile_watermark(
        self, pipeline: str, *, tables: list[str] | None = None, dry_run: bool = False
    ) -> ReconcileWatermarkOutput:
        """Set incremental cursors from the recorded physical targets."""
        args = ["state", "reconcile-watermark", "--pipeline", pipeline]
        for table in tables or []:
            args.extend(["--table", table])
        if dry_run:
            args.append("--dry-run")
        return _parse_rocky_json(
            self.run_cli(args), ReconcileWatermarkOutput, command="state-reconcile-watermark"
        )

    def schedule_spool(self) -> ScheduleSpoolOutput:
        """Run ``rocky state schedule spool``: webhook demands not yet consumed.

        ``GET /api/v1/schedule`` reports *claims*, which exist only once a tick
        has picked a demand up. A webhook that was accepted and has not run yet
        appears in no claim and no run history, so this is the only view of that
        queue.

        Reads only; takes no arguments. A spool directory that is present but
        unreadable raises rather than returning an empty queue — "nothing is
        queued" and "we cannot tell" are different answers.
        """
        return _parse_rocky_json(
            self.run_cli(["state", "schedule", "spool"]),
            ScheduleSpoolOutput,
            command="state-schedule-spool",
        )

    # ------------------------------------------------------------------ #
    # Branch approval / promote                                          #
    # ------------------------------------------------------------------ #

    def branch_approve(
        self, name: str, *, message: str | None = None, out: str | None = None
    ) -> ApproveOutput:
        """Run ``rocky branch approve <name>`` and return the signed artifact."""
        args = ["branch", "approve", name]
        if message is not None:
            args.extend(["--message", message])
        if out is not None:
            args.extend(["--out", out])
        return _parse_rocky_json(self.run_cli(args), ApproveOutput, command="branch approve")

    def branch_promote(
        self, name: str, *, filter: str | None = None, skip_approval: bool = False
    ) -> BranchPromoteOutput:
        """Run ``rocky branch promote <name>`` and return the parsed result.

        Forwards ``--models`` so the semantic breaking-change gate runs against
        the configured layout. Without it the engine defaults to ``models/`` and,
        for a custom ``models_dir``, the gate silently skips (missing directory)
        — promoting potentially-breaking changes unchecked.
        """
        args = ["branch", "promote", name, "--models", self.models_dir]
        if filter is not None:
            args.extend(["--filter", filter])
        if skip_approval:
            args.append("--skip-approval")
        return _parse_rocky_json(self.run_cli(args), BranchPromoteOutput, command="branch promote")

    def plan_promote(
        self,
        name: str,
        *,
        base: str = "main",
        allow_breaking: bool = False,
        filter: str | None = None,
    ) -> PromotePlan:
        """Run ``rocky plan promote <name>`` — gates at plan time, persists a plan.

        Forwards ``--models`` so the hard breaking-change gate runs against the
        configured layout (see :meth:`branch_promote`).
        """
        args = ["plan", "promote", name, "--base", base, "--models", self.models_dir]
        if allow_breaking:
            args.append("--allow-breaking")
        if filter is not None:
            args.extend(["--filter", filter])
        return _parse_rocky_json(self.run_cli(args), PromotePlan, command="plan promote")

    # ------------------------------------------------------------------ #
    # Compiler / analysis (HTTP when server_url is set, CLI otherwise)   #
    # ------------------------------------------------------------------ #

    def compile(self, model_filter: str | None = None) -> CompileResult:
        """Run ``rocky compile`` (or the HTTP API when ``server_url`` is set).

        Raises:
            ValueError: ``model_filter`` is used with ``server_url`` (the HTTP
                compile endpoint compiles the whole project only).
            RockyCommandError: the output holds an ``E074`` diagnostic: a
                model's SQL does not parse, so it and its readers are missing
                from the result. ``stderr_tail`` lists each ``E074``.
        """
        if self.server_url is not None and model_filter is not None:
            raise ValueError("model_filter is not supported when server_url is set")
        if self.server_url is not None:
            return _parse_rocky_json(
                self._http_get("/api/v1/compile"), CompileResult, command="compile"
            )
        args = ["compile", "--models", self.models_dir]
        if self.contracts_dir is not None:
            args.extend(["--contracts", self.contracts_dir])
        if model_filter is not None:
            args.extend(["--model", model_filter])
        result = _parse_rocky_json(
            self.run_cli(args, allow_partial=True), CompileResult, command="compile"
        )
        # `rocky compile` reports a model whose SQL does not parse as E074
        # and leaves it, and every model that reads it, out of the result.
        # A caller that builds from the result would silently lose them, so
        # refuse as the engine did before it reported per model.
        refused = [d for d in result.diagnostics if d.code == "E074"]
        if refused:
            raise RockyCommandError(
                1,
                stderr_tail="\n".join(f"[E074] {d.model}: {d.message}" for d in refused),
                command="compile",
            )
        return result

    def lineage(
        self, target: str, column: str | None = None
    ) -> ModelLineageResult | ColumnLineageResult:
        """Run ``rocky lineage`` (or the HTTP API when ``server_url`` is set)."""
        if self.server_url is not None:
            if column is not None:
                output = self._http_get(f"/api/v1/models/{target}/lineage/{column}")
                return _parse_rocky_json(output, ColumnLineageResult, command="lineage")
            output = self._http_get(f"/api/v1/models/{target}/lineage")
            return _parse_rocky_json(output, ModelLineageResult, command="lineage")

        args = ["lineage", "--models", self.models_dir, target]
        if column is not None:
            args.extend(["--column", column])
        output = self.run_cli(args)
        if column is not None:
            return _parse_rocky_json(output, ColumnLineageResult, command="lineage")
        return _parse_rocky_json(output, ModelLineageResult, command="lineage")

    def catalog(self, *, out: str | None = None) -> CatalogOutput:
        """Run ``rocky catalog`` and return the project-wide lineage snapshot."""
        args = ["catalog", "--models", self.models_dir]
        if out is not None:
            args.extend(["--out", out])
        return _parse_rocky_json(self.run_cli(args), CatalogOutput, command="catalog")

    def dag(
        self,
        *,
        column_lineage: bool = False,
        models_dir: str | None | _Unset = _UNSET,
    ) -> DagResult:
        """Run ``rocky dag`` and return the full unified DAG.

        ``--models`` is an explicit *whole-project* override: the engine gives
        that one directory's models to **every** transformation pipeline, so a
        project with two of them is refused outright (``model 'x' is claimed by
        transformation pipelines a and b``), which made such projects
        undiscoverable (#1348).

        ``models_dir`` is three-state, so no existing caller changes:

        * **omitted** — send ``--models <self.models_dir>``, exactly as before.
        * ``None`` — *opt in* to per-pipeline resolution: omit the flag so each
          pipeline resolves its own configured root, the branch
          ``rocky run --dag`` already used. Needs engine >= 1.68.0.
        * a string — that whole-project override, deliberately.

        Opt in on both sides or neither. Pair ``models_dir=None`` with
        ``run_model(pipeline=...)``: opting in here alone would have discovery
        read a pipeline's own root while execution still forced
        ``self.models_dir``, which is the split #1348 warns about — a model
        discovered from one directory and materialized from another.
        """
        args = ["dag"]
        if isinstance(models_dir, _Unset):
            args.extend(["--models", self.models_dir])
        elif models_dir is not None:
            args.extend(["--models", models_dir])
        else:
            self._require_engine("1.68.0", "dag(models_dir=None)")
        if self.contracts_dir is not None:
            args.extend(["--contracts", self.contracts_dir])
        if column_lineage:
            args.append("--column-lineage")
        return _parse_rocky_json(self.run_cli(args), DagResult, command="dag")

    # ------------------------------------------------------------------ #
    # Local testing                                                      #
    # ------------------------------------------------------------------ #

    def test(self, model_filter: str | None = None) -> TestResult:
        """Run ``rocky test`` (local DuckDB execution, no warehouse creds)."""
        args = ["test", "--models", self.models_dir]
        if self.contracts_dir is not None:
            args.extend(["--contracts", self.contracts_dir])
        if model_filter is not None:
            args.extend(["--model", model_filter])
        return _parse_rocky_json(self.run_cli(args, allow_partial=True), TestResult, command="test")

    def ci(self) -> CiResult:
        """Run ``rocky ci`` (compile + test) and return the parsed result."""
        args = ["ci", "--models", self.models_dir]
        if self.contracts_dir is not None:
            args.extend(["--contracts", self.contracts_dir])
        return _parse_rocky_json(self.run_cli(args, allow_partial=True), CiResult, command="ci")

    # ------------------------------------------------------------------ #
    # Observability (HTTP when server_url is set, CLI otherwise)         #
    # ------------------------------------------------------------------ #

    def history(
        self, model: str | None = None, since: str | None = None
    ) -> HistoryResult | ModelHistoryResult:
        """Run ``rocky history`` and return the parsed run history."""
        args: list[str] = ["history"]
        if model is not None:
            args.extend(["--model", model])
        if since is not None:
            args.extend(["--since", since])
        output = self.run_cli(args)
        if model is not None:
            return _parse_rocky_json(output, ModelHistoryResult, command="history")
        return _parse_rocky_json(output, HistoryResult, command="history")

    def metrics(
        self,
        model: str,
        *,
        trend: bool = False,
        column: str | None = None,
        alerts: bool = False,
    ) -> MetricsResult:
        """Run ``rocky metrics`` (or the HTTP API when ``server_url`` is set).

        Raises:
            ValueError: A CLI-only metrics option is used with ``server_url``.
        """
        if self.server_url is not None and (trend or column is not None or alerts):
            raise ValueError("trend, column, and alerts are not supported when server_url is set")
        if self.server_url is not None:
            return _parse_rocky_json(
                self._http_get(f"/api/v1/models/{model}/metrics"),
                MetricsResult,
                command="metrics",
            )
        args = ["metrics", model]
        if trend:
            args.append("--trend")
        if column is not None:
            args.extend(["--column", column])
        if alerts:
            args.append("--alerts")
        return _parse_rocky_json(self.run_cli(args), MetricsResult, command="metrics")

    def optimize(self, model: str | None = None) -> OptimizeResult:
        """Run ``rocky optimize`` and return materialization recommendations.

        Forwards ``--models`` so the engine can build the model DAG and compute
        each model's ``downstream_references`` accurately. Without it the engine
        defaults to ``models/`` and, for a custom ``models_dir``, silently reports
        ``downstream_references: 0`` for every model — skewing the recommended
        materialization strategy (table vs view).
        """
        args: list[str] = ["optimize", "--models", self.models_dir]
        if model is not None:
            args.extend(["--model", model])
        return _parse_rocky_json(self.run_cli(args), OptimizeResult, command="optimize")

    def cost(self, run_id: str = "latest") -> CostOutput:
        """Run ``rocky cost <run_id>`` and return historical cost attribution."""
        return _parse_rocky_json(self.run_cli(["cost", run_id]), CostOutput, command="cost")

    def cost_by_product(self, month: str) -> ProductMonthCostOutput:
        """Run ``rocky cost --month <month> --by product``.

        One calendar month of production cost (``YYYY-MM``, cut in the
        project's ``[schedule].timezone``), split across data products in
        physical units: model time in milliseconds and stored byte-hours. Money
        (``money``, ``money_status``) is in USD, only from prices set in
        ``[cost]``; ``money`` is ``None`` unless ``money_status`` is
        ``"priced"``. For every unit, the sum of each product's ``charged`` plus
        ``unallocated`` equals ``measured_total``. Check ``history_complete``
        before trusting a total: ``False`` means state retention may have
        swept runs the month needs.
        """
        return _parse_rocky_json(
            self.run_cli(["cost", "--month", month, "--by", "product"]),
            ProductMonthCostOutput,
            command="cost_by_product",
        )

    # ------------------------------------------------------------------ #
    # AI Level 3 commands                                                #
    # ------------------------------------------------------------------ #

    def ai(self, intent: str, format: str = "rocky") -> AiResult:
        """Generate a model from a natural-language intent.

        Forwards ``--models`` so the engine grounds the prompt on — and writes the
        generated model into — the configured ``models_dir`` rather than the
        default ``models/``.
        """
        return _parse_rocky_json(
            self.run_cli(["ai", intent, "--format", format, "--models", self.models_dir]),
            AiResult,
            command="ai",
        )

    def ai_sync(
        self, *, apply: bool = False, model: str | None = None, with_intent: bool = False
    ) -> AiSyncResult:
        """Detect schema changes and propose intent-guided updates."""
        args = ["ai-sync", "--models", self.models_dir]
        if apply:
            args.append("--apply")
        if model is not None:
            args.extend(["--model", model])
        if with_intent:
            args.append("--with-intent")
        return _parse_rocky_json(self.run_cli(args), AiSyncResult, command="ai-sync")

    def ai_explain(
        self, model: str | None = None, *, all: bool = False, save: bool = False
    ) -> AiExplainResult:
        """Generate intent descriptions from existing model code."""
        args: list[str] = ["ai-explain", "--models", self.models_dir]
        if model is not None:
            args.append(model)
        if all:
            args.append("--all")
        if save:
            args.append("--save")
        return _parse_rocky_json(self.run_cli(args), AiExplainResult, command="ai-explain")

    def ai_test(
        self, model: str | None = None, *, all: bool = False, save: bool = False
    ) -> AiTestResult:
        """Generate test assertions from intent."""
        args: list[str] = ["ai-test", "--models", self.models_dir]
        if model is not None:
            args.append(model)
        if all:
            args.append("--all")
        if save:
            args.append("--save")
        return _parse_rocky_json(self.run_cli(args), AiTestResult, command="ai-test")

    def profile(self, model: str, *, column: str | None = None, sample: int = 0) -> ProfileOutput:
        """Profile a model's target table per column (a full table scan).

        ``sample > 0`` adds up to that many random distinct non-null values per
        column (``sample_values``, at most 100). Needs engine 1.77.0 or later.
        ``sample`` is DuckDB only: on another warehouse the profile comes back
        with ``unavailable`` set.
        """
        args: list[str] = ["profile", model, "--models", self.models_dir]
        if column is not None:
            args.extend(["--column", column])
        if sample:
            args.extend(["--sample", str(sample)])
        return _parse_rocky_json(self.run_cli(args), ProfileOutput, command="profile")

    def ai_contract(self, model: str, *, save: bool = False) -> AiContractOutput:
        """AI-draft a data contract and matching checks from a model's observed data."""
        args: list[str] = ["ai-contract", model, "--models", self.models_dir]
        if save:
            args.append("--save")
        return _parse_rocky_json(self.run_cli(args), AiContractOutput, command="ai contract")

    # ------------------------------------------------------------------ #
    # Hooks                                                              #
    # ------------------------------------------------------------------ #

    def hooks_list(self) -> str:
        """List configured hooks (returns raw stdout)."""
        return self.run_cli(["hooks", "list"])

    def hooks_test(self, event: str) -> str:
        """Fire a test hook event (returns raw stdout)."""
        return self.run_cli(["hooks", "test", event])

    # ------------------------------------------------------------------ #
    # Migration / adapter / doctor / governance                         #
    # ------------------------------------------------------------------ #

    def validate_migration(
        self,
        dbt_project: str,
        rocky_project: str | None = None,
        *,
        sample_size: int | None = None,
    ) -> ValidateMigrationResult:
        """Compare a dbt project against a Rocky import."""
        args = ["validate-migration", "--dbt-project", dbt_project]
        if rocky_project is not None:
            args.extend(["--rocky-project", rocky_project])
        if sample_size is not None:
            args.extend(["--sample-size", str(sample_size)])
        return _parse_rocky_json(self.run_cli(args), ValidateMigrationResult, command="validate")

    def test_adapter(
        self, adapter: str | None = None, command: str | None = None
    ) -> ConformanceResult:
        """Run adapter conformance tests."""
        args: list[str] = ["test-adapter"]
        if adapter is not None:
            args.extend(["--adapter", adapter])
        if command is not None:
            args.extend(["--command", command])
        return _parse_rocky_json(self.run_cli(args), ConformanceResult, command="conformance")

    def doctor(self, *, check: str | None = None) -> DoctorResult:
        """Run ``rocky doctor`` and return the parsed health-check results.

        ``rocky doctor`` exits 3 when any check is critical, but still prints
        the full JSON report. ``allow_partial=True`` returns that JSON instead
        of raising, so a critical check surfaces as a parsed ``DoctorResult``
        (with the critical check inside it) rather than a ``RockyPartialFailure``
        — callers triage severity from the result, not from the exit code.
        """
        args = ["doctor"]
        if check is not None:
            args.extend(["--check", check])
        return _parse_rocky_json(
            self.run_cli(args, allow_partial=True), DoctorResult, command="doctor"
        )

    def compliance(self, *, env: str | None = None) -> ComplianceOutput:
        """Run ``rocky compliance`` against ``models_dir`` and return the governance rollup."""
        args = ["compliance", "--models", self.models_dir]
        if env is not None:
            args.extend(["--env", env])
        return _parse_rocky_json(self.run_cli(args), ComplianceOutput, command="compliance")

    def freshness(self, *, pipeline: str | None = None) -> FreshnessOutput:
        """Run ``rocky freshness`` and return per-source and per-model freshness.

        Each entry carries ``max_loaded_at``, ``age_seconds`` and a ``status`` of
        ``pass``, ``warn``, ``error`` or ``runtime_error``. The CLI exits 1 when
        any check is ``error`` or ``runtime_error``; the JSON report is still
        returned (``allow_partial=True``), so read ``summary`` to gate on it.
        """
        args = ["freshness"]
        if pipeline is not None:
            args.extend(["--pipeline", pipeline])
        return _parse_rocky_json(
            self.run_cli(args, allow_partial=True), FreshnessOutput, command="freshness"
        )

    def retention_status(self, *, env: str | None = None) -> RetentionStatusOutput:
        """Run ``rocky retention-status`` against ``models_dir`` and return per-model status.

        Forwards ``--models`` (like :meth:`compliance`) so a custom ``models_dir``
        is honored; without it the engine defaults to ``models/`` and a
        custom-layout project errors with ``NoModels``.

        Raises:
            ValueError: ``env`` is set. ``rocky retention-status`` has no
                ``--env`` flag (unlike ``compliance``) — retention is not
                environment-scoped, so passing ``env`` would hard-error at the
                CLI. Raised in-process instead of paying a subprocess round-trip.
        """
        if env is not None:
            raise ValueError("env is not supported by retention-status (the CLI has no --env flag)")
        args = ["retention-status", "--models", self.models_dir]
        return _parse_rocky_json(
            self.run_cli(args), RetentionStatusOutput, command="retention-status"
        )


def _package_build_args(
    vars: dict[str, str] | None, target_schema: str | None, compiled: str | None
) -> list[str]:
    """Flags shared by ``rocky package add`` and ``rocky package update``."""
    args: list[str] = []
    for key, value in (vars or {}).items():
        args.extend(["--vars", f"{key}={value}"])
    if target_schema is not None:
        args.extend(["--target-schema", target_schema])
    if compiled is not None:
        args.extend(["--compiled", compiled])
    return args


def _build_empty_args(build_empty: bool | None) -> list[str]:
    """``--build-empty[=false]`` for ``rocky package add`` / ``update``; ``None``
    leaves the engine default (compile only on ``add``, the lockfile's mode on
    ``update``)."""
    if build_empty is None:
        return []
    return ["--build-empty"] if build_empty else ["--build-empty=false"]


def _dbt_run_args(allow_secret_var: bool, dbt_timeout: int | None) -> list[str]:
    """``--allow-secret-var`` and ``--dbt-timeout`` for ``rocky package add`` /
    ``update``."""
    args = ["--allow-secret-var"] if allow_secret_var else []
    if dbt_timeout is not None:
        args.extend(["--dbt-timeout", str(dbt_timeout)])
    return args
