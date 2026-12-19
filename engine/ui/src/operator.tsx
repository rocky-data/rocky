/**
 * Operator mode: what this page may change, and the controls that change it.
 *
 * The engine says what the session's token may do in `GET /api/v1/meta`
 * (`token_scope`). `full` is operator mode: the page can run, plan, test, run ci
 * and apply, and every change runs as the OS user who started `rocky serve`.
 * Approving also needs a person's named token (`can_approve`).
 * `read_only` shows the same controls, disabled, with the reason. `null`
 * means the server has no token at all (a loopback server without `--ui`,
 * the `just ui-dev` loop), which accepts writes too.
 *
 * Reading and writing must LOOK different, so the shell draws an indicator
 * the whole time operator mode is on (`OperatorBanner`).
 */

import { EyeIcon, ShieldExclamationIcon } from "@heroicons/react/20/solid";
import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";
import type { JobKind, JobStatus } from "@rocky-types/job_status";
import type { MetaOutput, MetaTokenScope } from "@rocky-types/meta";
import { ApiError } from "./api";
import { JOB_POLL_MS, JobStore, defaultJobClient, idleRecord, jobKey } from "./jobs/store";
import type { CancelView, JobClient, JobView } from "./jobs/store";
import { JobStoreContext } from "./jobs/context";
import { READ_BUTTON } from "./components";

/** What the page may do. */
export type WriteAccess =
  | {
      kind: "operator";
      scope: MetaTokenScope | null;
      /** Whether the token names a person, which an approval needs. */
      canApprove: boolean;
    }
  | { kind: "read_only"; reason: string };

/** Why a read-only page cannot write, said the same way everywhere. */
export const READ_ONLY_REASON = "This UI was started read-only (rocky serve --ui --read-only).";

/** Until the engine has said, nothing can be pressed. */
const UNKNOWN: WriteAccess = {
  kind: "read_only",
  reason: "The engine has not said yet what this UI may change.",
};

/** Why an approve button is off while other writes work. */
export const APPROVE_NEEDS_PERSON =
  "An approval records who approved, so it needs your own named token (rocky serve --token-file), of class human. Or approve in a terminal.";

/** Why this page cannot approve although it may write, or nothing. */
export function approveBlockedReason(access: WriteAccess): string | undefined {
  return access.kind === "operator" && !access.canApprove ? APPROVE_NEEDS_PERSON : undefined;
}

/** The access the engine's `token_scope` and `can_approve` grant. */
export function accessFromMeta(meta: Pick<MetaOutput, "token_scope" | "can_approve">): WriteAccess {
  const canApprove = meta.can_approve === true;
  switch (meta.token_scope) {
    case "read_only":
      return { kind: "read_only", reason: READ_ONLY_REASON };
    case "full":
      return { kind: "operator", scope: "full", canApprove };
    case null:
    case undefined:
      return { kind: "operator", scope: null, canApprove };
  }
}

const WriteAccessContext = createContext<WriteAccess>(UNKNOWN);

export const WriteAccessProvider = WriteAccessContext.Provider;

export function useWriteAccess(): WriteAccess {
  return useContext(WriteAccessContext);
}

/** The words of the indicator. Exported so tests pin one string. */
export const OPERATOR_MODE_LABEL = "Operator mode — changes run as this server's user";

/**
 * Always visible while the page can change things, so a write never looks
 * like a read. Read-only says so too, more quietly.
 *
 * Drawn as a pill at the end of a slim bar, not as a full-width amber band:
 * the band read as an alarm on every screen, and an alarm that never goes
 * away stops being read. The pill keeps the same words, the same role and
 * the same place — the sticky top, above every lane — and stays amber.
 */
export function OperatorBanner({ access, jobs }: { access: WriteAccess; jobs?: ReactNode }) {
  if (access.kind === "operator") {
    return (
      <div className="flex flex-wrap items-center justify-end gap-2 border-b border-zinc-200 bg-white/90 px-4 py-1.5 backdrop-blur-sm sm:px-6 lg:px-8 dark:border-white/10 dark:bg-zinc-950/90">
        <div
          role="status"
          aria-label="Operator mode"
          className="inline-flex items-center gap-1.5 rounded-lg border sm:rounded-full border-amber-400 bg-amber-50 px-2.5 py-0.5 text-xs font-medium text-amber-900 dark:border-amber-700 dark:bg-amber-950/60 dark:text-amber-200"
        >
          <ShieldExclamationIcon aria-hidden="true" className="size-3.5 shrink-0" />
          {OPERATOR_MODE_LABEL}
        </div>
        {jobs}
      </div>
    );
  }
  return (
    <div className="flex justify-end border-b border-zinc-200 bg-white/90 px-4 py-1.5 backdrop-blur-sm sm:px-6 lg:px-8 dark:border-white/10 dark:bg-zinc-950/90">
      <div
        role="status"
        aria-label="Read-only"
        className="inline-flex items-center gap-1.5 rounded-lg border sm:rounded-full border-zinc-300 px-2.5 py-0.5 text-xs text-zinc-600 dark:border-zinc-700 dark:text-zinc-300"
      >
        <EyeIcon aria-hidden="true" className="size-3.5 shrink-0" />
        Read-only. {access.reason}
      </div>
    </div>
  );
}

export type { CancelAnswer, CancelSignal, CancelView, JobClient, JobView } from "./jobs/store";
export { JOB_POLL_MS, defaultJobClient } from "./jobs/store";

/** The cancel control `useJob` hands to `JobLine`. */
export interface JobCancel {
  view: CancelView;
  /** A stop was delivered to this job, so the button now offers a forced stop. */
  stopping: boolean;
  /**
   * A forced stop (the second terminate) was delivered too. The engine kills
   * the job if it has not exited 15 s later; one more press kills it at once.
   */
  forced: boolean;
  request: () => void;
}

/** Where a job of this kind is kept, and what it is called in the tray. */
export interface JobSlot {
  /**
   * What the job is about: a change id, a product, a model, a branch. Two
   * controls with the same kind and subject share one job; leave a page and
   * come back, and the control shows the job it started.
   */
  subject?: string;
  /** The job in words, for its tray card. Defaults to the kind. */
  label?: string;
  /** How often a running job is read again (tests shorten it). */
  pollMs?: number;
  /**
   * Another slot this one is shown under (an apply, for its plan): this job
   * is kept for the page while that one runs or has an unseen end.
   */
  heldBy?: string;
}

/**
 * Submit a job and follow it to the end. The shell's job store owns the
 * reads (`JobTrayProvider`), so the job outlives this page; without a shell
 * the hook keeps a private store that ends with the page. `onDone` runs once
 * with the terminal record while this page is shown, so the caller can
 * refresh what the job changed.
 */
export function useJob(
  kind: JobKind,
  client: JobClient = defaultJobClient,
  onDone?: (job: JobStatus) => void,
  slot: JobSlot = {},
): {
  view: JobView;
  /** What the job in this slot was submitted with, or `null` before any. */
  body: Record<string, unknown> | null;
  start: (body?: Record<string, unknown>) => void;
  cancel: JobCancel;
} {
  const shared = useContext(JobStoreContext);
  const [own] = useState(() => (shared === null ? new JobStore(slot.pollMs ?? JOB_POLL_MS) : null));
  useEffect(() => {
    if (own === null) return;
    // StrictMode mounts twice in development: the second mount revives it.
    own.revive();
    return () => own.dispose();
  }, [own]);
  const store = shared ?? (own as JobStore);
  const key = jobKey(kind, slot.subject);
  const label = slot.label ?? kind;
  const [idle] = useState(() => idleRecord(key, kind, label));
  const record = useSyncExternalStore(store.subscribe, () => {
    const found = store.get(key);
    // An ended job every page has left is not this visit's state.
    return found === undefined || found.forgotten ? idle : found;
  });
  const heldBy = slot.heldBy;
  useEffect(() => store.attach(key, heldBy), [store, key, heldBy]);

  const done = useRef(onDone);
  useEffect(() => {
    done.current = onDone;
  }, [onDone]);
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  // One pending "refresh when it ends" per key this page moved away from.
  const pending = useRef(new Map<string, () => void>());
  useEffect(() => {
    const waits = pending.current;
    return () => {
      for (const stop of waits.values()) stop();
      waits.clear();
    };
  }, []);
  useEffect(() => {
    const waits = pending.current;
    // Back on a key: its own listener below replaces the pending one. A key can
    // come from the address (`?model=`), so only a stored function is called.
    const pendingStop = waits.get(key);
    if (typeof pendingStop === "function") pendingStop();
    waits.delete(key);
    const stop = store.onDone(key, (job) => done.current?.(job));
    return () => {
      stop();
      if (!mounted.current) return;
      // The subject changed while this key's job runs (another model was
      // picked): still refresh once when that job ends, if the page is shown.
      const left = store.get(key);
      if (left === undefined || left.view.kind !== "running") return;
      const jobId = left.view.jobId;
      const once = store.onDone(key, (job) => {
        if (job.job_id !== jobId) return;
        once();
        waits.delete(key);
        if (mounted.current) done.current?.(job);
      });
      waits.set(key, once);
    };
  }, [store, key]);

  const start = useCallback(
    (body: Record<string, unknown> = {}) => store.start(key, kind, label, client, body),
    [store, key, kind, label, client],
  );
  const request = useCallback(() => store.cancel(key), [store, key]);

  return {
    view: record.view,
    body: record.body,
    start,
    cancel: { view: record.cancel, stopping: record.stopping, forced: record.terminates >= 2, request },
  };
}

/** Whether a job is in flight, so its button stays pressed. */
export function jobBusy(view: JobView): boolean {
  return view.kind === "submitting" || view.kind === "running";
}

/** What a button says while its job is in flight. */
export const RUNNING_LABEL = "running…";

/**
 * A control that changes something. In read-only mode it is drawn disabled —
 * never hidden, so the reader knows the action exists. The read-only reason
 * is the button's tooltip only: the shell banner already says it once, so
 * it is not repeated under every button. A reason of this button's own
 * (`disabledReason`, such as "Approve the plan first.") is shown beside it.
 * While its job is in flight the button is disabled and says "running…".
 */
export function WriteButton({
  label,
  busy = false,
  busyLabel = RUNNING_LABEL,
  disabledReason,
  onClick,
  primary = false,
}: {
  label: string;
  busy?: boolean;
  /** What the button says after its label while busy. */
  busyLabel?: string;
  /** A reason this action cannot run now, beyond read-only mode. */
  disabledReason?: string;
  onClick: () => void;
  /**
   * The one action the screen exists for (Run, Approve, Apply): solid
   * orange. Every other write keeps the amber outline. Both stay apart from
   * the neutral grey of a read, so a write never looks like a read.
   */
  primary?: boolean;
}) {
  const access = useWriteAccess();
  const readOnlyReason = access.kind === "read_only" ? access.reason : undefined;
  const ownReason = readOnlyReason === undefined ? disabledReason : undefined;
  const disabled = readOnlyReason !== undefined || disabledReason !== undefined || busy;
  return (
    <span className="inline-flex flex-col items-start gap-0.5">
      <button
        type="button"
        onClick={onClick}
        disabled={disabled}
        aria-busy={busy}
        title={readOnlyReason ?? disabledReason}
        className={`inline-flex h-9 items-center rounded-md border px-3 text-sm font-semibold focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-orange-500 disabled:cursor-not-allowed disabled:border-zinc-300 disabled:bg-zinc-100 disabled:text-zinc-400 dark:disabled:border-zinc-700 dark:disabled:bg-zinc-900 dark:disabled:text-zinc-500 ${
          primary
            ? "border-orange-500 bg-orange-500 text-zinc-950 hover:bg-orange-400"
            : "border-amber-400 bg-amber-50 text-amber-900 hover:bg-amber-100 dark:border-amber-700 dark:bg-amber-950 dark:text-amber-100 dark:hover:bg-amber-900"
        }`}
      >
        {busy ? `${label}: ${busyLabel}` : label}
      </button>
      {ownReason !== undefined && (
        <span className="max-w-xs text-xs text-zinc-500 dark:text-zinc-400">{ownReason}</span>
      )}
    </span>
  );
}

/**
 * A two-step control: the first press asks, the second runs. A freeze, an
 * unfreeze and a preview create change shared state, so none runs on one click.
 */
export function ConfirmedWrite({
  label,
  question,
  confirmLabel,
  busy,
  disabledReason,
  onConfirm,
}: {
  label: string;
  question: string;
  confirmLabel: string;
  busy: boolean;
  /** A reason this action cannot run now, beyond read-only mode. */
  disabledReason?: string;
  onConfirm: () => void;
}) {
  const [asking, setAsking] = useState(false);
  if (!asking || busy || disabledReason !== undefined) {
    return <WriteButton label={label} busy={busy} disabledReason={disabledReason} onClick={() => setAsking(true)} />;
  }
  return (
    <div
      role="group"
      aria-label={question}
      className="space-y-2 rounded-md border border-amber-300 p-3 dark:border-amber-700"
    >
      <p className="text-sm text-zinc-800 dark:text-zinc-100">{question}</p>
      <div className="flex flex-wrap items-center gap-2">
        <WriteButton
          label={confirmLabel}
          primary
          onClick={() => {
            setAsking(false);
            onConfirm();
          }}
        />
        <button type="button" className={READ_BUTTON} onClick={() => setAsking(false)}>
          Back
        </button>
      </div>
    </div>
  );
}

/** The most of a failure the page shows, in characters. */
export const FAILURE_MAX_CHARS = 1_500;

/** A JSON tracing event: an object with a `level`. Other JSON is kept. */
function isJsonTracingEvent(line: string): boolean {
  try {
    const value: unknown = JSON.parse(line);
    return value !== null && typeof value === "object" && "level" in value;
  } catch {
    return false;
  }
}

/** A line a `tracing` subscriber wrote: a JSON event, ANSI-coloured, or `fmt`. */
function isTracingLine(line: string): boolean {
  const trimmed = line.trimStart();
  if (trimmed.startsWith("{")) return isJsonTracingEvent(trimmed);
  return (
    trimmed.startsWith("\u001b") ||
    /^\d{4}-\d{2}-\d{2}T/.test(trimmed) ||
    /^(TRACE|DEBUG|INFO|WARN|ERROR) /.test(trimmed)
  );
}

function cap(text: string): string {
  return text.length <= FAILURE_MAX_CHARS ? text : `${text.slice(0, FAILURE_MAX_CHARS)}…`;
}

/**
 * What a failed job says, concisely.
 *
 * First the structured errors of the child's own output (`result.errors`,
 * e.g. `model 'dim_customer' failed: ...`). Then, for `test` and `ci`, the
 * model and code of each compile error (`result.diagnostics`) and the names
 * of the failed tests (`result.failures`). Their message text is not shown:
 * the server does not strip paths or SQL from it. Failing that, the final
 * `Error:` / `Caused by:` block of `error`, with any tracing lines dropped:
 * a server run with `RUST_LOG` can carry SQL and local paths there. Never
 * the raw stderr. Capped at [`FAILURE_MAX_CHARS`].
 */
export function failureSummary(job: JobStatus): string {
  const result = job.result as { errors?: unknown } | null | undefined;
  if (result !== null && typeof result === "object" && Array.isArray(result.errors)) {
    const lines = result.errors
      .map((entry: unknown) => {
        if (entry === null || typeof entry !== "object") return null;
        const { asset_key, error } = entry as { asset_key?: unknown; error?: unknown };
        if (typeof error !== "string" || error.trim() === "") return null;
        const where = Array.isArray(asset_key) ? asset_key.join(".") : "";
        return where === "" ? error.trim() : `${where}: ${error.trim()}`;
      })
      .filter((line): line is string => line !== null);
    if (lines.length > 0) return cap(lines.join("\n"));
  }
  const checks = testAndCiFailures(job.result);
  if (checks.length > 0) return cap(checks.join("\n"));
  const lines = (job.error ?? "").split("\n").filter((line) => !isTracingLine(line));
  let start = -1;
  lines.forEach((line, index) => {
    if (line.startsWith("Error:")) start = index;
  });
  const text = (start >= 0 ? lines.slice(start) : lines.slice(-10)).join("\n").trim();
  return text === "" ? "The job ended without a message." : cap(text);
}

/** The compile error codes and failed test names of a `test` or `ci` result. */
function testAndCiFailures(result: unknown): string[] {
  if (result === null || typeof result !== "object") return [];
  const { diagnostics, failures } = result as { diagnostics?: unknown; failures?: unknown };
  const lines: string[] = [];
  if (Array.isArray(diagnostics)) {
    for (const entry of diagnostics as unknown[]) {
      if (entry === null || typeof entry !== "object") continue;
      const { severity, code, model } = entry as Record<string, unknown>;
      if (severity !== "Error") continue;
      const head = [model, code].filter((part) => typeof part === "string" && part !== "").join(" ");
      lines.push(head === "" ? "Compile error" : `Compile error: ${head}`);
    }
  }
  if (Array.isArray(failures)) {
    const names = (failures as unknown[])
      .map((entry) => (entry !== null && typeof entry === "object" ? (entry as { name?: unknown }).name : undefined))
      .filter((name): name is string => typeof name === "string" && name !== "");
    if (names.length > 0) lines.push(`Failed tests: ${names.join(", ")}`);
  }
  return lines;
}

/** What the Cancel button says once a stop was delivered to the job. */
export const FORCE_STOP_LABEL = "Force stop";

/**
 * Cancel for a running job, in operator mode only (a read-only page did not
 * start the job and cannot stop it, so it shows nothing). The first press
 * asks the job to stop, as Ctrl-C does: a replication run finishes the
 * copies in flight and saves its state before it stops. If it does not stop,
 * the button then offers a forced stop: a second terminate, on which the run
 * cancels its warehouse statements and exits. The engine kills it if it is
 * still running 15 s later, and a third press kills it at once.
 */
function CancelControl({ cancel }: { cancel: JobCancel }) {
  const access = useWriteAccess();
  if (access.kind !== "operator") return null;
  const view = cancel.view;
  const label = cancel.stopping ? FORCE_STOP_LABEL : "Cancel";
  const killed = view.kind === "sent" && view.signal === "kill";
  const busy = view.kind === "sending" || killed;
  return (
    <div className="space-y-0.5">
      <WriteButton label={label} busy={busy} busyLabel="stopping…" onClick={cancel.request} />
      {cancel.stopping && !cancel.forced && !busy && (
        <p className="text-[11px] text-zinc-500 dark:text-zinc-400">
          Asked the job to stop, as Ctrl-C does. A run finishes the copies in flight first.
        </p>
      )}
      {killed && (
        <p className="text-[11px] text-zinc-500 dark:text-zinc-400">
          Kill sent. The job should end now. The warehouse may still be running its statements.
        </p>
      )}
      {cancel.forced && !busy && (
        <p className="text-[11px] text-zinc-500 dark:text-zinc-400">
          Forced stop sent. The run cancels its warehouse statements, then exits. If it is still running 15 s later,
          the engine kills it. Press again to kill it now.
        </p>
      )}
      {view.kind === "refused" && (
        <p role="alert" className="text-[11px] text-red-700 dark:text-red-300">
          Cancel refused.{" "}
          {view.error instanceof ApiError
            ? `${view.error.envelope.code}: ${view.error.envelope.message}`
            : view.error.message}
        </p>
      )}
    </div>
  );
}

/**
 * One line saying where a job stands. A `409 mutation_in_progress` says so
 * plainly: another run, apply, approve, freeze, unfreeze, preview or product approval is going, wait for it. Given a
 * `cancel`, a running job also shows the Cancel button (operator mode only).
 */
export function JobLine({ label, view, cancel }: { label: string; view: JobView; cancel?: JobCancel }) {
  switch (view.kind) {
    case "idle":
      return null;
    case "submitting":
      return <p className="text-xs text-zinc-600 dark:text-zinc-300">{label}: submitting…</p>;
    case "running":
      return (
        <div className="space-y-1">
          <p className="text-xs text-zinc-600 dark:text-zinc-300">
            {label}: running (job <code>{view.jobId}</code>)…
          </p>
          {cancel !== undefined && <CancelControl cancel={cancel} />}
        </div>
      );
    case "refused": {
      const error = view.error;
      if (error instanceof ApiError && error.envelope.code === "mutation_in_progress") {
        return (
          <p role="alert" className="text-xs text-amber-800 dark:text-amber-300">
            {label}: not started. Another run, apply, approve, change freeze, lift of a change freeze, branch creation or product approval is already in progress on this
            project. Wait for it to finish, then try again.
          </p>
        );
      }
      const text =
        error instanceof ApiError
          ? `${error.envelope.code}: ${error.envelope.remediation_hint ?? error.envelope.message}`
          : error.message;
      return (
        <p role="alert" className="text-xs text-red-700 dark:text-red-300">
          {label}: refused. {text}
        </p>
      );
    }
    case "lost":
      return (
        <p role="status" className="text-xs text-warn-ink">
          {label}: outcome unknown. The page lost track of job <code>{view.jobId}</code>, which may have
          finished. Check Runs or the audit log before you try again.
        </p>
      );
    case "done":
      if (view.job.state === "cancelled") {
        return (
          <p role="status" className="text-xs text-amber-800 dark:text-amber-300">
            {label}: cancelled.
          </p>
        );
      }
      return view.job.state === "succeeded" ? (
        <p className="text-xs text-emerald-700 dark:text-emerald-300">{label}: done.</p>
      ) : (
        <p role="alert" className="whitespace-pre-wrap break-words text-xs text-red-700 dark:text-red-300">
          {label}: failed. {failureSummary(view.job)}
        </p>
      );
  }
}
