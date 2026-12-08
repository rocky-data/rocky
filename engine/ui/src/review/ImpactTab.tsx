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

/** The base ref the diff compares with when the reader types none. */
export const DEFAULT_BASE = "main";

/** What the diff job is called on its tray card. */
export const DIFF_JOB_LABEL = "Compare with base";

/**
 * The terminal command that gives the same report. `--semantic` is always
 * passed, so the breaking-change classifier runs as it does from the page.
 */
export function diffCommand(base: string): string {
  return `rocky ci-diff ${base === "" ? DEFAULT_BASE : base} --semantic --output json`;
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

function changedModels(diff: CiDiffOutput): DiffResult[] {
  return diff.models.filter((model) => model.status !== "unchanged");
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
 * Who reads each changed column (`consumer_impact`) is not shown: no route
 * returns `lineage-diff` yet (#2858).
 */
export function ImpactTab({ jobs = defaultJobClient }: { jobs?: JobClient }) {
  const access = useWriteAccess();
  const diff = useJob("diff", jobs, undefined, { label: DIFF_JOB_LABEL });
  const sentBase = typeof diff.body?.base === "string" ? diff.body.base : null;
  const [base, setBase] = useState(sentBase ?? DEFAULT_BASE);
  const busy = jobBusy(diff.view);
  const succeeded = diff.view.kind === "done" && diff.view.job.state === "succeeded" ? diff.view.job : null;
  const result = succeeded === null ? null : diffResultOf(succeeded);
  const trimmed = base.trim();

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
              busy={busy}
              disabledReason={trimmed === "" ? "Type a base ref." : undefined}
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

      {result !== null && <DiffReport diff={result} />}
    </div>
  );
}

function StatusSentence({ result, ran }: { result: CiDiffOutput | null; ran: boolean }) {
  let text: string;
  if (result === null) {
    text = ran ? "The diff ran, but its report could not be read." : "Not compared yet. Compare with a base branch to see what this project's last commit changes.";
  } else {
    const changed = changedModels(result).length;
    const breaking = (result.breaking_findings ?? []).filter((finding) => finding.severity === "breaking").length;
    const what =
      changed === 0
        ? "changes no model"
        : `changes ${changed} ${changed === 1 ? "model" : "models"}${
            breaking > 0 ? `, with ${breaking} breaking ${breaking === 1 ? "change" : "changes"}` : ""
          }`;
    text = `Compared with ${result.base_ref}, ${headWords(result)} ${what}.`;
  }
  return (
    <p role="status" className="text-base font-medium text-ink">
      {text}
    </p>
  );
}

function DiffReport({ diff }: { diff: CiDiffOutput }) {
  const findings = diff.breaking_findings ?? [];
  const gaps = diff.incomplete_lineage;
  const changed = changedModels(diff);
  return (
    <>
      {(findings.length > 0 || (gaps !== null && gaps !== undefined && gaps.length > 0)) && (
        <section aria-label="To act on" className="space-y-3 rounded-lg border border-line bg-surface p-5">
          <h3 className="text-base font-semibold text-ink">To act on</h3>
          {findings.length > 0 && (
            <ul aria-label="Breaking-change findings" className="divide-y divide-divider">
              {findings.map((finding, index) => (
                // Findings carry no id; the list is replaced whole on each run.
                <li key={index} className="flex items-baseline gap-3 py-2 text-sm first:pt-0 last:pb-0">
                  <span
                    className={`shrink-0 rounded-md px-1.5 py-0.5 text-xs font-semibold first-letter:uppercase ${
                      finding.severity === "breaking"
                        ? "bg-fail-soft text-fail-ink"
                        : finding.severity === "warning"
                          ? "bg-warn-soft text-warn-ink"
                          : "bg-surface-2 text-ink-2"
                    }`}
                  >
                    {finding.severity}
                  </span>
                  <span className="text-ink">{describeFinding(finding)}</span>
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
          sub={findings.length > 0 ? `${findings.length} findings in all` : "not known"}
        />
        <StatusCard
          label="models changed"
          value={changed.length}
          sub={`${diff.summary.added} added, ${diff.summary.modified} modified, ${diff.summary.removed} removed`}
        />
        <StatusCard label="columns changed" value={columnCount(diff)} />
        <StatusCard
          label="lineage gaps"
          tone={gaps !== null && gaps !== undefined && gaps.length > 0 ? "warn" : "muted"}
          value={
            gaps === null || gaps === undefined ? (
              <Missing reason="Not known: models changed but the last commit did not compile." />
            ) : (
              gaps.length
            )
          }
          sub={gaps === null || gaps === undefined ? "not known" : undefined}
        />
      </section>

      <ColumnTable models={changed} />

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

function rowCount(value: number | null | undefined, reason: string) {
  return value === null || value === undefined ? <Missing reason={reason} /> : value.toLocaleString("en-US");
}

/** Changed columns, grouped by model. Row counts belong to the model, so they sit on its row. */
function ColumnTable({ models }: { models: DiffResult[] }) {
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
                <td className={`${TABLE.td} text-ink-2`}>model {model.status}</td>
                <td className={`${TABLE.td} text-ink-2`}>
                  rows {rowCount(model.row_count_before, model.status === "added" ? "The model is new: no rows before." : "Not counted on the base side.")}
                  {" → "}
                  {rowCount(model.row_count_after, model.status === "removed" ? "The model is removed: no rows after." : "Not counted on the compared side.")}
                </td>
              </tr>
              {columns.length === 0 ? (
                <tr className={TABLE.row}>
                  <td className={TABLE.td} />
                  <td className={`${TABLE.td} text-muted`} colSpan={3}>
                    no column changes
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
