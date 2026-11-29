/**
 * The job tray: one card per job this tab started, stacked bottom-right,
 * kept across page changes (design: "Job progress pattern"). When the page
 * loads, it reads the engine's job list once (`GET /api/v1/jobs`), so a job
 * this engine process runs comes back after a reload, with its Cancel step.
 *
 * What the engine can say decides what a card says. `GET /api/v1/jobs/{id}`
 * has the state, the times and the final output, so a card shows how long a
 * job has run, and how it ended. It has no progress and no log, so a card
 * shows neither. The engine queues nothing: a write while another holds the
 * project is refused at once, and its card says which job holds it.
 *
 * No card submits a write. A failed apply, approve or freeze is started
 * again from its own page, behind that page's confirm step and checks.
 */

import { CheckIcon, ExclamationTriangleIcon, XMarkIcon } from "@heroicons/react/20/solid";
import { useContext, useEffect, useState, useSyncExternalStore, type ReactNode } from "react";
import { ApiError } from "../api";
import { failureSummary, useWriteAccess } from "../operator";
import { navigateTo, usePathname } from "../router";
import { JobStoreContext } from "./context";
import { JobStore, UNREACHABLE_AFTER, type JobListClient, type JobRecord } from "./store";

/**
 * The shell's job store, for the whole tab. Tests hand one in. `adopt` is
 * the client the engine's job list is read with, once, as soon as it is
 * given: the shell gives it when the engine has answered, so the page knows
 * it has a session. Without it the list is never read.
 */
export function JobTrayProvider({
  store,
  adopt,
  children,
}: {
  store?: JobStore;
  adopt?: JobListClient;
  children: ReactNode;
}) {
  const [own] = useState(() => store ?? new JobStore());
  useEffect(() => {
    own.revive();
    return () => own.dispose();
  }, [own]);
  useEffect(() => {
    if (adopt !== undefined) own.adopt(adopt);
  }, [own, adopt]);
  return <JobStoreContext.Provider value={own}>{children}</JobStoreContext.Provider>;
}

function useRecords(store: JobStore): JobRecord[] {
  return useSyncExternalStore(store.subscribe, store.all);
}

function useListRead(store: JobStore) {
  return useSyncExternalStore(store.subscribe, store.listRead);
}

function inFlight(record: JobRecord): boolean {
  return record.view.kind === "submitting" || record.view.kind === "running";
}

/** Seconds as a short duration: "8 s", "2 min 5 s". */
export function shortDuration(ms: number): string {
  const seconds = Math.max(0, Math.round(ms / 1000));
  if (seconds < 60) return `${seconds} s`;
  const minutes = Math.floor(seconds / 60);
  const rest = seconds % 60;
  return rest === 0 ? `${minutes} min` : `${minutes} min ${rest} s`;
}

/** Now, again every second while `active`. */
function useNow(active: boolean): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) return;
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, [active]);
  return now;
}

/** The engine's own run time for a finished job, when it recorded both ends. */
function ranFor(record: JobRecord): string | null {
  if (record.view.kind !== "done") return null;
  const { started_at, finished_at } = record.view.job;
  if (started_at == null || finished_at == null) return null;
  const ms = Date.parse(finished_at) - Date.parse(started_at);
  return Number.isFinite(ms) ? shortDuration(ms) : null;
}

/**
 * "N jobs running", in the top bar while any job the tray follows is in
 * flight: the jobs this tab started, and the jobs this engine process was
 * running when the page read its job list. A job another process runs, and
 * a job started in another tab after that read, are not counted.
 * If the list could not be read, it says so: no count is not "no jobs".
 */
export function RunningJobs() {
  const store = useContext(JobStoreContext);
  if (store === null) return null;
  return <RunningJobsCount store={store} />;
}

const UNKNOWN_TITLE: Record<"reading" | "partial" | "failed", string> = {
  reading: "The page is still reading the engine's job list.",
  partial:
    "The engine's state store was busy, so the page read only the jobs this engine process runs. Another job may be running.",
  failed: "The page could not read the engine's job list, so a job that runs now may not show here.",
};

function RunningJobsCount({ store }: { store: JobStore }) {
  const count = useRecords(store).filter(inFlight).length;
  const listRead = useListRead(store);
  const unknown = listRead === "reading" || listRead === "partial" || listRead === "failed";
  if (count === 0 && !unknown) return null;
  return (
    <span className="inline-flex items-center gap-2">
      {count > 0 && (
        <span
          role="status"
          title="Jobs started in this tab, and jobs this engine process was running when the page read its job list. Not counted: jobs another process runs, such as a scheduled run, and jobs started in another tab after that read."
          className="inline-flex items-center gap-2 rounded-full border border-line bg-surface px-3 py-1 text-xs font-medium text-ink"
        >
          <span
            aria-hidden="true"
            className="size-2.5 animate-spin rounded-full border-2 border-run border-r-transparent"
          />
          {count === 1 ? "1 job running" : `${count} jobs running`}
        </span>
      )}
      {unknown && (
        <span
          role="status"
          title={UNKNOWN_TITLE[listRead]}
          className="inline-flex items-center gap-2 rounded-full border border-line bg-surface px-3 py-1 text-xs font-medium text-muted"
        >
          {count === 0 ? "Running jobs unknown" : "Other jobs unknown"}
        </span>
      )}
    </span>
  );
}

/** The cards, bottom-right. Nothing while no job is shown. */
export function JobTray() {
  const store = useContext(JobStoreContext);
  if (store === null) return null;
  return <Cards store={store} />;
}

function Cards({ store }: { store: JobStore }) {
  const shown = useRecords(store).filter((record) => !record.closed);
  const now = useNow(shown.some(inFlight));
  if (shown.length === 0) return null;
  return (
    <section
      aria-label="Jobs"
      className="pointer-events-none fixed right-4 bottom-4 z-50 flex max-h-[calc(100vh-2rem)] w-[min(380px,calc(100vw-2rem))] flex-col gap-3 overflow-y-auto"
    >
      {shown.map((record) => (
        <Card key={record.key} record={record} now={now} store={store} />
      ))}
    </section>
  );
}

type CardTone = "pending" | "running" | "ok" | "fail" | "warn";

const BADGE: Record<CardTone, string> = {
  pending: "bg-surface-2 text-muted",
  running: "bg-run-soft text-run-ink",
  ok: "bg-ok-soft text-ok-ink",
  fail: "bg-fail-soft text-fail-ink",
  warn: "bg-warn-soft text-warn-ink",
};

function Badge({ tone }: { tone: CardTone }) {
  return (
    <span aria-hidden="true" className={`inline-flex size-6 shrink-0 items-center justify-center rounded-full ${BADGE[tone]}`}>
      {tone === "ok" ? (
        <CheckIcon className="size-4" />
      ) : tone === "fail" ? (
        <XMarkIcon className="size-4" />
      ) : tone === "warn" ? (
        <ExclamationTriangleIcon className="size-4" />
      ) : (
        <span className={`size-2 rounded-full ${tone === "running" ? "bg-run" : "bg-muted"}`} />
      )}
    </span>
  );
}

const CARD_BUTTON =
  "inline-flex h-8 items-center rounded-md border border-line bg-surface px-3 text-xs font-medium text-ink hover:bg-hover focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-orange-500 disabled:cursor-not-allowed disabled:text-muted";

/** What a card says: its tone, its line under the label, and any detail. */
function describe(
  record: JobRecord,
  now: number,
): { tone: CardTone; line: string; time?: string; detail?: string } {
  const view = record.view;
  switch (view.kind) {
    case "idle":
    case "submitting":
      return { tone: "pending", line: "Sending…" };
    case "running":
      if (record.failedReads >= UNREACHABLE_AFTER) {
        return { tone: "warn", line: "Cannot reach the engine. Still trying." };
      }
      return {
        tone: "running",
        line: record.stopping ? "Stopping…" : "Running",
        time: record.stopping ? undefined : shortDuration(now - record.submittedAt),
      };
    case "refused": {
      const error = view.error;
      const holder = error instanceof ApiError ? error.envelope.running_job_id : undefined;
      return {
        tone: "warn",
        line:
          typeof holder === "string"
            ? `Not started. Job ${holder} holds the project. Try again when it ends.`
            : "Not started. Another job holds the project. Try again when it ends.",
      };
    }
    case "lost":
      return {
        tone: "warn",
        line: "Outcome unknown. The page lost track of this job, which may have finished.",
        detail: `Job ${view.jobId}. Check Runs or the audit log before you try again.`,
      };
    case "done": {
      const took = ranFor(record);
      switch (view.job.state) {
        case "succeeded":
          return { tone: "ok", line: "Done", time: took ?? undefined };
        case "cancelled":
          return { tone: "warn", line: "Cancelled" };
        default: {
          const summary = failureSummary(view.job);
          const [first, ...rest] = summary.split("\n");
          return { tone: "fail", line: first, detail: rest.length > 0 ? summary : undefined };
        }
      }
    }
  }
}

function Card({
  record,
  now,
  store,
}: {
  record: JobRecord;
  now: number;
  store: JobStore;
}) {
  const access = useWriteAccess();
  const pathname = usePathname();
  const { tone, line, time, detail } = describe(record, now);
  const failed = tone === "fail";
  const running = record.view.kind === "running";
  const cancel = record.cancel;
  // The three presses: stop, forced stop, kill. Sending, or the kill already
  // sent: nothing more a press can do.
  const killed = cancel.kind === "sent" && cancel.signal === "kill";
  const cancelSpent = cancel.kind === "sending" || killed;
  const cancelLabel = cancelSpent
    ? "Stopping…"
    : record.terminates >= 2
      ? "Kill now"
      : record.stopping
        ? "Force stop"
        : "Cancel";
  const cancelHint = !running
    ? null
    : killed
      ? "Kill sent. The job should end now. The warehouse may still be running its statements."
      : cancel.kind === "sending"
        ? null
        : record.terminates >= 2
          ? "Forced stop sent. The run cancels its warehouse statements, then exits. If it is still running 15 s later, the engine kills it. Press again to kill it now."
          : record.stopping
            ? "Asked the job to stop, as Ctrl-C does. A run finishes the copies in flight first."
            : null;
  const elsewhere = record.from !== "" && record.from !== pathname;
  return (
    <article
      aria-label={record.label}
      className={`pointer-events-auto rounded-xl border bg-surface shadow-lg ${failed ? "border-fail/40" : "border-line"}`}
    >
      <div className="flex items-start gap-3 px-4 pt-3.5 pb-3">
        <Badge tone={tone} />
        <div className="min-w-0 flex-1 space-y-0.5">
          <p className="text-sm font-semibold text-ink">{record.label}</p>
          {/* One live region per card, with the state only: the ticking time
              sits outside it, so a screen reader is not told every second.
              The page that started the job already alerts a failure. */}
          <p className="text-[13px] break-words text-muted">
            <span role={failed && elsewhere ? "alert" : "status"}>{line}</span>
            {time !== undefined && <span> · {time}</span>}
          </p>
          {cancelHint !== null && <p className="text-xs text-muted">{cancelHint}</p>}
          {running && cancel.kind === "refused" && (
            <p role="alert" className="text-xs text-fail-ink">
              Cancel refused.{" "}
              {cancel.error instanceof ApiError
                ? `${cancel.error.envelope.code}: ${cancel.error.envelope.message}`
                : cancel.error.message}
            </p>
          )}
        </div>
        {!inFlight(record) && (
          <button
            type="button"
            aria-label={`Close: ${record.label}`}
            onClick={() => store.close(record.key)}
            className="-m-1 rounded p-1 text-muted hover:text-ink"
          >
            <XMarkIcon aria-hidden="true" className="size-4" />
          </button>
        )}
      </div>
      {detail !== undefined && (
        <details className="px-4 pb-3 pl-13">
          <summary className="cursor-pointer text-xs text-muted">Details</summary>
          <pre className="mt-1 max-h-40 overflow-auto rounded-md border border-divider bg-surface-2 p-2 font-mono text-[11px] whitespace-pre-wrap break-words text-ink-2">
            {detail}
          </pre>
        </details>
      )}
      {(running && access.kind === "operator" && record.cancellable) || (failed && elsewhere) ? (
        <div className="flex flex-wrap gap-2 px-4 pb-3.5 pl-13">
          {running && access.kind === "operator" && record.cancellable && (
            <button
              type="button"
              className={CARD_BUTTON}
              disabled={cancelSpent}
              onClick={() => store.cancel(record.key)}
            >
              {cancelLabel}
            </button>
          )}
          {failed && elsewhere && (
            <button type="button" className={CARD_BUTTON} onClick={() => navigateTo(record.from)}>
              Open the page it ran from
            </button>
          )}
        </div>
      ) : null}
    </article>
  );
}
