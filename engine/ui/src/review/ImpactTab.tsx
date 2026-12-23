import { useState } from "react";
import { CheckIcon, ClipboardDocumentIcon } from "@heroicons/react/20/solid";
import type { CiDiffOutput, ColumnDiff, DiffResult } from "@rocky-types/ci_diff";
import type { JobStatus } from "@rocky-types/job_status";
import { CommandBlock } from "../CommandBlock";
import { Missing, READ_BUTTON, StatusCard, TABLE } from "../components";
import {
  JobLine,
  WriteButton,
  defaultJobClient,
  jobBusy,
  useJob,
  useWriteAccess,
  type JobClient,
} from "../operator";
import { describeFinding } from "./findings";
import { Readers, lineageResultOf, newlyBroken, readersCommand } from "./Readers";
import type { LineageDiffOutput } from "@rocky-types/lineage_diff";

/** The base ref the diff compares with when the reader types none. */
export const DEFAULT_BASE = "main";

/** What the diff job is called on its tray card. */
export const DIFF_JOB_LABEL = "Compare with base";

/** What the lineage-diff job is called on its tray card. */
export const READERS_JOB_LABEL = "Trace column readers";

/**
 * The terminal command that gives the same report: the flags the diff job
 * passes. `--semantic` runs the breaking-change classifier, and
 * `--seed-from-head` reads `data/seed.sql` from the commit, not from disk.
 */
export function diffCommand(base: string): string {
  return `rocky ci-diff ${base === "" ? DEFAULT_BASE : base} --semantic --seed-from-head --output json`;
}

/** The `ci-diff` result a succeeded diff job carries, or `null` when it carries none. */
export function diffResultOf(job: JobStatus): CiDiffOutput | null {
  const result = job.result;
  if (result === undefined || result === null || typeof result !== "object") return null;
  const candidate = result as Partial<CiDiffOutput>;
  if (!Array.isArray(candidate.models) || typeof candidate.markdown !== "string") return null;
  return result as CiDiffOutput;
}

/** A model row's stable key: its target when known, as two rows can share a name. */
function modelKey(model: DiffResult, index: number): string {
  return model.resolved_target ?? `${model.model_name}#${index}`;
}

/**
 * Whether the column lists can be read as complete. `ci-diff` leaves them
 * empty when a side does not compile, so an empty list is not always "no
 * column changed".
 *
 * - `unknown`: `incomplete_lineage` is null. The last commit (or, for a
 *   removed model, the base) did not compile, so no column was compared.
 * - `partial`: no breaking finding came back. Either none exist, or a side
 *   did not compile; the report does not say which.
 * - `read`: findings came back, so both sides compiled.
 */
export type ColumnRead =
  | { kind: "unknown"; reason: string }
  | { kind: "partial"; reason: string }
  | { kind: "read" };

export const COLUMNS_UNKNOWN_REASON =
  "Not known: a side did not compile, so no column was compared.";
export const COLUMNS_PARTIAL_REASON =
  "May be incomplete: if a side did not compile, its columns were not compared. The report does not say whether one did.";

export function columnRead(diff: CiDiffOutput): ColumnRead {
  if (diff.incomplete_lineage === null || diff.incomplete_lineage === undefined) {
    return { kind: "unknown", reason: COLUMNS_UNKNOWN_REASON };
  }
  if ((diff.breaking_findings ?? []).length === 0) {
    return { kind: "partial", reason: COLUMNS_PARTIAL_REASON };
  }
  return { kind: "read" };
}

/** Findings a reader must act on: breaking and warning. `info` is only counted. */
function actionable(diff: CiDiffOutput) {
  return (diff.breaking_findings ?? []).filter((finding) => finding.severity !== "info");
}

function changedModels(diff: CiDiffOutput): DiffResult[] {
  return diff.models.filter((model) => model.status !== "unchanged");
}

function findingsSub(findings: NonNullable<CiDiffOutput["breaking_findings"]>): string {
  const warnings = findings.filter((finding) => finding.severity === "warning").length;
  const info = findings.filter((finding) => finding.severity === "info").length;
  return `${warnings} ${warnings === 1 ? "warning" : "warnings"}, ${info} for information`;
}

function columnCount(diff: CiDiffOutput): number {
  return diff.models.reduce((total, model) => total + (model.column_changes?.length ?? 0), 0);
}

const CHANGE_LABEL: Record<ColumnDiff["change_type"], string> = {
  added: "added",
  removed: "removed",
  type_changed: "type changed",
};

/** The head side in words: the commit, or the files on disk. */
function headWords(diff: CiDiffOutput): string {
  return diff.mode === "working_tree" ? "the files on disk" : `the last commit (${diff.head_ref})`;
}

/**
 * The Impact tab of a change: run `rocky ci-diff` on click and show what it
 * found.
 *
 * The diff compares the project's last commit with a base ref. It does not
 * read this change's plan, so the page prints both refs and says so.
 *
 * Who reads each changed column is a second job, `rocky lineage-diff`, run on
 * its own click after the diff. The two share one slot on the server, so
 * neither starts while the other runs.
 */
export function ImpactTab({ jobs = defaultJobClient }: { jobs?: JobClient }) {
  const access = useWriteAccess();
  const diff = useJob("diff", jobs, undefined, { label: DIFF_JOB_LABEL });
  const sentBase = typeof diff.body?.base === "string" ? diff.body.base : null;
  const [base, setBase] = useState(sentBase ?? DEFAULT_BASE);
  const trace = useJob("lineage_diff", jobs, undefined, { label: READERS_JOB_LABEL });
  const diffBusy = jobBusy(diff.view);
  const traceBusy = jobBusy(trace.view);
  const busy = diffBusy || traceBusy;
  const succeeded = diff.view.kind === "done" && diff.view.job.state === "succeeded" ? diff.view.job : null;
  const result = succeeded === null ? null : diffResultOf(succeeded);
  const trimmed = base.trim();
  const traced = trace.view.kind === "done" && trace.view.job.state === "succeeded" ? trace.view.job : null;
  const report = traced === null ? null : lineageResultOf(traced);
  // A report from before this diff, or from another base, is not its readers.
  const current =
    report !== null &&
    result !== null &&
    succeeded !== null &&
    traced !== null &&
    Date.parse(traced.submitted_at) >= Date.parse(succeeded.submitted_at) &&
    report.base_ref === result.base_ref &&
    (report.base_commit ?? null) === (result.base_commit ?? null);
  const stale = report !== null && result !== null && !current;

  return (
    <div className="space-y-4">
      <StatusSentence result={result} ran={succeeded !== null} />

      <section aria-label="Compare" className="space-y-3 rounded-lg border border-line bg-surface p-5">
        <p className="text-sm text-ink-2">
          The diff compares the project&apos;s last commit with a base branch. It does not read this change&apos;s
          plan, and it ignores edits that are not committed.
        </p>
        {access.kind === "read_only" ? (
          <div className="space-y-2">
            <p className="text-xs text-muted">This page is read-only. Run the diff in a terminal:</p>
            <CommandBlock command={diffCommand(trimmed)} />
            <p className="text-xs text-muted">To see who reads each changed column:</p>
            <CommandBlock command={readersCommand(trimmed)} />
          </div>
        ) : (
          <div className="flex flex-wrap items-end gap-3">
            <label className="flex flex-col gap-1 text-xs text-ink-2">
              Base ref
              <input
                value={base}
                onChange={(event) => setBase(event.target.value)}
                disabled={busy}
                spellCheck={false}
                className="h-9 rounded-md border border-line bg-surface px-2 font-mono text-sm text-ink"
              />
            </label>
            <WriteButton
              label={DIFF_JOB_LABEL}
              busy={diffBusy}
              disabledReason={
                trimmed === "" ? "Type a base ref." : traceBusy ? "Wait for the reader trace to end." : undefined
              }
              onClick={() => diff.start({ base: trimmed, semantic: true })}
            />
          </div>
        )}
        <JobLine label={DIFF_JOB_LABEL} view={diff.view} cancel={diff.cancel} />
        {succeeded !== null && result === null && (
          <p role="alert" className="text-xs text-fail-ink">
            The diff job ended without a report the page can read.
          </p>
        )}
      </section>

      {result !== null && <DiffReport diff={result} readers={current ? report : null} />}

      {result !== null && (
        <section aria-label="Trace readers" className="space-y-3 rounded-lg border border-line bg-surface p-5">
          <p className="text-sm text-ink-2">
            Find the models that read each changed column, against the same base. This runs a second job.
          </p>
          <WriteButton
            label={READERS_JOB_LABEL}
            busy={traceBusy}
            disabledReason={diffBusy ? "Wait for the diff to end." : undefined}
            onClick={() => trace.start({ base: result.base_ref })}
          />
          <JobLine label={READERS_JOB_LABEL} view={trace.view} cancel={trace.cancel} />
          {traced !== null && report === null && (
            <p role="alert" className="text-xs text-fail-ink">
              The trace job ended without a report the page can read.
            </p>
          )}
          {stale && (
            <p className="text-xs text-warn-ink">
              The last reader trace is from an earlier run or another base, so it is not shown. Run it again.
            </p>
          )}
        </section>
      )}

      {current && report !== null && <Readers report={report} />}
    </div>
  );
}

function StatusSentence({ result, ran }: { result: CiDiffOutput | null; ran: boolean }) {
  let text: string;
  if (result === null) {
    text = ran ? "The diff ran, but its report could not be read." : "Not compared yet. Compare with a base branch to see what this project's last commit changes.";
  } else {
    const changed = changedModels(result).length;
    const findings = result.breaking_findings ?? [];
    const breaking = findings.filter((finding) => finding.severity === "breaking").length;
    const breakingWords =
      findings.length === 0
        ? "; whether any change breaks is not known"
        : breaking > 0
          ? `, with ${breaking} breaking ${breaking === 1 ? "change" : "changes"}`
          : ", with no breaking change";
    const what = changed === 0 ? "changes no model" : `changes ${changed} ${changed === 1 ? "model" : "models"}${breakingWords}`;
    text = `Compared with ${result.base_ref}, ${headWords(result)} ${what}.`;
  }
  return (
    <p role="status" className="text-base font-medium text-ink">
      {text}
    </p>
  );
}

function DiffReport({ diff, readers }: { diff: CiDiffOutput; readers: LineageDiffOutput | null }) {
  const findings = diff.breaking_findings ?? [];
  const toAct = actionable(diff);
  const gaps = diff.incomplete_lineage;
  const changed = changedModels(diff);
  const columns = columnRead(diff);
  const broken = readers === null ? [] : newlyBroken(readers);
  return (
    <>
      {(toAct.length > 0 || broken.length > 0 || (gaps !== null && gaps !== undefined && gaps.length > 0)) && (
        <section aria-label="To act on" className="space-y-3 rounded-lg border border-line bg-surface p-5">
          <h3 className="text-base font-semibold text-ink">To act on</h3>
          {toAct.length > 0 && (
            <ul aria-label="Breaking-change findings" className="divide-y divide-divider">
              {toAct.map((finding, index) => (
                // Findings carry no id; the list is replaced whole on each run.
                <li key={index} className="flex items-baseline gap-3 py-2 text-sm first:pt-0 last:pb-0">
                  <span
                    className={`shrink-0 rounded-md px-1.5 py-0.5 text-xs font-semibold first-letter:uppercase ${
                      finding.severity === "breaking"
                        ? "bg-fail-soft text-fail-ink"
                        : "bg-warn-soft text-warn-ink"
                    }`}
                  >
                    {finding.severity}
                  </span>
                  <span className="text-ink">{describeFinding(finding)}</span>
                </li>
              ))}
            </ul>
          )}
          {broken.length > 0 && (
            <ul aria-label="Newly broken readers" className="space-y-1">
              {broken.map((entry, index) => (
                // Two result rows can share a name, so the position is part of the key.
                <li key={`${index}:${entry.column}>${entry.reader}`} className="flex items-baseline gap-3 text-sm">
                  <span className="shrink-0 rounded-md bg-fail-soft px-1.5 py-0.5 text-xs font-semibold text-fail-ink">
                    Newly broken
                  </span>
                  <span className="text-ink">
                    <span className="font-mono">{entry.reader}</span> still reads the removed column{" "}
                    <span className="font-mono">{entry.column}</span>
                  </span>
                </li>
              ))}
            </ul>
          )}
          {gaps !== null && gaps !== undefined && gaps.length > 0 && (
            <div className="space-y-1">
              <p className="text-sm text-ink">
                Lineage is incomplete for these models, so impact through them may be under-reported:
              </p>
              <ul aria-label="Lineage gaps" className="list-disc pl-5 text-sm text-ink-2">
                {gaps.map((gap) => (
                  <li key={gap.model}>
                    <span className="font-mono">{gap.model}</span>
                    {gap.gaps !== null && gap.gaps !== undefined && gap.gaps.length > 0 && (
                      <span className="text-muted"> ({gap.gaps.map((kind) => kind.replace(/_/g, " ")).join(", ")})</span>
                    )}
                  </li>
                ))}
              </ul>
            </div>
          )}
        </section>
      )}

      <section aria-label="Impact counts" className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <StatusCard
          label="breaking"
          tone={findings.some((finding) => finding.severity === "breaking") ? "risk" : "muted"}
          value={
            findings.length > 0 ? (
              findings.filter((finding) => finding.severity === "breaking").length
            ) : (
              <Missing reason="No finding was reported. The diff does not say whether none exist or a side did not compile." />
            )
          }
          sub={findings.length > 0 ? findingsSub(findings) : "not known"}
        />
        <StatusCard
          label="models changed"
          value={changed.length}
          sub={`${diff.summary.added} added, ${diff.summary.modified} modified, ${diff.summary.removed} removed`}
        />
        <StatusCard
          label="columns changed"
          value={columns.kind === "unknown" ? <Missing reason={columns.reason} /> : columnCount(diff)}
          sub={columns.kind === "unknown" ? "not known" : columns.kind === "partial" ? "may be incomplete" : undefined}
        />
        <StatusCard
          label="lineage gaps"
          tone={gaps !== null && gaps !== undefined && gaps.length > 0 ? "warn" : "muted"}
          value={
            gaps === null || gaps === undefined ? (
              <Missing reason="Not known: the last commit did not compile (or, for a removed model, the base did not)." />
            ) : (
              gaps.length
            )
          }
          sub={gaps === null || gaps === undefined ? "not known" : undefined}
        />
      </section>

      <ColumnTable models={changed} read={columns} />

      <section aria-label="What was compared" className="space-y-2 rounded-lg border border-line bg-surface p-5">
        <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-4 gap-y-1 text-sm">
          <dt className="text-muted">Base</dt>
          <dd className="font-mono text-ink">
            {diff.base_ref}
            {diff.base_commit !== null && diff.base_commit !== undefined ? (
              <span className="text-muted"> (merge base {diff.base_commit.slice(0, 12)})</span>
            ) : (
              <span className="text-muted"> (no merge base: the ref itself was read)</span>
            )}
          </dd>
          <dt className="text-muted">Compared</dt>
          <dd className="font-mono text-ink">{diff.mode === "working_tree" ? "files on disk" : diff.head_ref}</dd>
        </dl>
        <CopyMarkdown markdown={diff.markdown} />
      </section>
    </>
  );
}

/**
 * Changed columns, grouped by model. Row counts are not shown: `ci-diff`
 * reads no data, so it never fills them.
 */
function ColumnTable({ models, read }: { models: DiffResult[]; read: ColumnRead }) {
  if (models.length === 0) {
    return <p className="text-sm text-muted">No model changed, so no column changed.</p>;
  }
  return (
    <div className={TABLE.scroller} tabIndex={0} aria-label="Changed columns">
      <table className={TABLE.table}>
        <thead className={TABLE.head}>
          <tr>
            <th className={TABLE.th}>Model</th>
            <th className={TABLE.th}>Column</th>
            <th className={TABLE.th}>Change</th>
            <th className={TABLE.th}>Old to new type</th>
          </tr>
        </thead>
        {models.map((model, index) => {
          const columns = model.column_changes ?? [];
          return (
            <tbody key={modelKey(model, index)}>
              <tr className={`${TABLE.row} bg-surface-2`}>
                <td className={`${TABLE.td} font-mono font-medium text-ink`} colSpan={2}>
                  {model.resolved_target ?? model.model_name}
                </td>
                <td className={`${TABLE.td} text-ink-2`} colSpan={2}>
                  model {model.status}
                </td>
              </tr>
              {columns.length === 0 ? (
                <tr className={TABLE.row}>
                  <td className={TABLE.td} />
                  <td className={`${TABLE.td} text-muted`} colSpan={3}>
                    {read.kind === "unknown" ? (
                      <>
                        <Missing reason={read.reason} /> columns not compared
                      </>
                    ) : read.kind === "partial" ? (
                      "no column change found (or a side did not compile)"
                    ) : (
                      "no column change"
                    )}
                  </td>
                </tr>
              ) : (
                columns.map((column) => (
                  <tr key={column.column_name} className={TABLE.row}>
                    <td className={TABLE.td} />
                    <td className={`${TABLE.td} font-mono text-ink`}>{column.column_name}</td>
                    <td className={`${TABLE.td} ${column.change_type === "removed" ? "text-fail-ink" : "text-ink-2"}`}>
                      {CHANGE_LABEL[column.change_type]}
                    </td>
                    <td className={`${TABLE.td} font-mono text-ink-2`}>
                      {column.old_type ?? <Missing reason={column.change_type === "added" ? "The column is new." : "Not recorded."} />}
                      {" → "}
                      {column.new_type ?? <Missing reason={column.change_type === "removed" ? "The column is removed." : "Not recorded."} />}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          );
        })}
      </table>
    </div>
  );
}

function CopyMarkdown({ markdown }: { markdown: string }) {
  const [state, setState] = useState<"idle" | "copied" | "failed">("idle");
  const canCopy = typeof navigator !== "undefined" && navigator.clipboard !== undefined;
  if (!canCopy) return null;
  return (
    <div className="flex items-center gap-2">
      <button
        type="button"
        className={READ_BUTTON}
        onClick={() => {
          navigator.clipboard.writeText(markdown).then(
            () => setState("copied"),
            () => setState("failed"),
          );
        }}
      >
        {state === "copied" ? (
          <CheckIcon aria-hidden="true" className="size-4" />
        ) : (
          <ClipboardDocumentIcon aria-hidden="true" className="size-4" />
        )}
        Copy as Markdown
      </button>
      {state === "copied" && <span className="text-xs text-ok-ink">Copied.</span>}
      {state === "failed" && <span className="text-xs text-fail-ink">The browser refused the copy.</span>}
    </div>
  );
}
