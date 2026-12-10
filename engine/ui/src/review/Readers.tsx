/**
 * Who reads each changed column, from a `rocky lineage-diff` report.
 *
 * The report is read on its own: it is never joined with the `ci-diff` rows
 * by model name, as two rows can share a name. An empty reader list is not
 * "no reader": the report leaves it empty when a side did not compile too.
 */

import type {
  ConsumerImpactStatus,
  LineageColumnChange,
  LineageConsumerImpact,
  LineageDiffOutput,
} from "@rocky-types/lineage_diff";
import type { JobStatus } from "@rocky-types/job_status";
import { Missing, TABLE } from "../components";

/** The terminal command that gives the same report as the job. */
export function readersCommand(base: string): string {
  return `rocky lineage-diff ${base === "" ? "main" : base} --seed-from-head --output json`;
}

/** The `lineage-diff` result a succeeded job carries, or `null` when it carries none. */
export function lineageResultOf(job: JobStatus): LineageDiffOutput | null {
  const result = job.result;
  if (result === undefined || result === null || typeof result !== "object") return null;
  const candidate = result as Partial<LineageDiffOutput>;
  if (!Array.isArray(candidate.results) || typeof candidate.base_ref !== "string") return null;
  return result as LineageDiffOutput;
}

const STATUS: Record<ConsumerImpactStatus, { label: string; className: string }> = {
  newly_broken: { label: "newly broken", className: "bg-fail-soft text-fail-ink" },
  deleted: { label: "deleted", className: "bg-fail-soft text-fail-ink" },
  repaired: { label: "repaired", className: "bg-ok-soft text-ok-ink" },
  unknown: { label: "unknown", className: "bg-surface-2 text-ink-2" },
};

function statusOf(status: string): { label: string; className: string } {
  // A newer engine can send a status this page does not know: shown in grey.
  return STATUS[status as ConsumerImpactStatus] ?? { label: status, className: STATUS.unknown.className };
}

/** Readers of a removed column that HEAD still reads: the reader must act. */
export function newlyBroken(report: LineageDiffOutput): { column: string; reader: string }[] {
  return report.results.flatMap((model) =>
    model.column_changes.flatMap((change) =>
      (change.consumer_impact ?? [])
        .filter((impact) => impact.status === "newly_broken")
        .map((impact) => ({ column: `${model.model_name}.${change.column_name}`, reader: impact.model })),
    ),
  );
}

const NOT_COMPILED = "Not known: a side did not compile, so readers could not be traced.";

/** `null` or absent: the engine could not tell whether lineage is complete. */
function lineageUnknown(report: LineageDiffOutput): boolean {
  return report.incomplete_lineage === null || report.incomplete_lineage === undefined;
}

const REMOVED = "removed";

function NoReader({ unknown }: { unknown: boolean }) {
  return unknown ? (
    <>
      <Missing reason={NOT_COMPILED} /> readers not known
    </>
  ) : (
    <span className="text-muted">no reader found</span>
  );
}

const NOT_TRACED = "Not known: lineage traced no read of this column in this model.";

/** The kinds that stay within named output columns. Every other kind picks rows, so it reaches all of them. */
const COLUMN_SCOPED = new Set(["value", "window_partition", "window_order"]);

/** Which of the reader's output columns the read reaches, in words. */
function reach(columns: string[], via: string[]): string {
  if (columns.length === 0) return "every column";
  const named = columns.join(", ");
  return via.every((kind) => COLUMN_SCOPED.has(kind)) ? named : `${named}; rows of every column`;
}

function Impact({ impact }: { impact: LineageConsumerImpact }) {
  const status = statusOf(impact.status);
  const columns = impact.columns ?? [];
  const via = impact.via ?? [];
  return (
    <li className="space-y-0.5">
      <div className="flex flex-wrap items-baseline gap-2">
        <span className={`rounded-md px-1.5 py-0.5 text-xs font-semibold ${status.className}`}>{status.label}</span>
        <span className="font-mono text-ink">{impact.model}</span>
        <span className="text-xs text-muted">
          {columns.length === 0 && via.length === 0 ? (
            <>
              <Missing reason={NOT_TRACED} /> columns not known
            </>
          ) : (
            reach(columns, via)
          )}
          {via.length > 0 && ` · via ${via.map((kind) => kind.replace(/_/g, " ")).join(", ")}`}
        </span>
      </div>
      <p className="text-xs text-ink-2">{impact.reason}</p>
    </li>
  );
}

/** The readers of one changed column: classified for a removed one, listed otherwise. */
function ColumnReaders({ change, unknown }: { change: LineageColumnChange; unknown: boolean }) {
  if (change.change_type === REMOVED) {
    const impacts = change.consumer_impact ?? [];
    if (impacts.length === 0) return <NoReader unknown={unknown} />;
    return (
      <ul className="space-y-2">
        {impacts.map((impact) => (
          <Impact key={impact.model} impact={impact} />
        ))}
      </ul>
    );
  }
  const readers = change.downstream_consumers ?? [];
  if (readers.length === 0) return <NoReader unknown={unknown} />;
  return (
    <ul className="font-mono text-ink">
      {readers.map((reader) => (
        <li key={`${reader.model}.${reader.column}`}>
          {reader.model}.{reader.column}
        </li>
      ))}
    </ul>
  );
}

export function Readers({ report }: { report: LineageDiffOutput }) {
  const unknown = lineageUnknown(report);
  const gaps = report.incomplete_lineage ?? [];
  return (
    <section aria-label="Who reads changed columns" className="space-y-3">
      <h3 className="text-base font-semibold text-ink">Who reads changed columns</h3>
      <p className="text-sm text-ink-2">
        Compared with <span className="font-mono">{report.base_ref}</span>
        {report.base_commit !== null && report.base_commit !== undefined && (
          <span className="text-muted"> (merge base {report.base_commit.slice(0, 12)})</span>
        )}
        , head <span className="font-mono">{report.mode === "working_tree" ? "files on disk" : report.head_ref}</span>.
        The trace read the head when it ran, which can be later than the diff above. Removed columns show what
        happened to each model that read them. A reader that lineage could not trace is not listed.
      </p>
      {gaps.length > 0 && (
        <p className="text-sm text-warn-ink">
          Lineage is incomplete for {gaps.map((gap) => gap.model).join(", ")}, so readers may be missing.
        </p>
      )}
      {report.results.length === 0 ? (
        <p className="text-sm text-muted">No model changed, so there is no column to trace.</p>
      ) : (
        <div className={TABLE.scroller} tabIndex={0} aria-label="Column readers">
          <table className={TABLE.table}>
            <thead className={TABLE.head}>
              <tr>
                <th className={TABLE.th}>Column</th>
                <th className={TABLE.th}>Change</th>
                <th className={TABLE.th}>Read by</th>
              </tr>
            </thead>
            <tbody>
              {report.results.map((model, index) =>
                model.column_changes.length === 0 ? (
                  <tr key={`${model.model_name}#${index}`} className={TABLE.row}>
                    <td className={`${TABLE.td} font-mono text-ink`}>{model.model_name}</td>
                    <td className={`${TABLE.td} text-ink-2`}>model {model.status}</td>
                    <td className={`${TABLE.td} text-muted`}>
                      {unknown ? (
                        <>
                          <Missing reason={NOT_COMPILED} /> columns not compared
                        </>
                      ) : (
                        "no changed column found (or a side did not compile)"
                      )}
                    </td>
                  </tr>
                ) : (
                  model.column_changes.map((change) => (
                    <tr key={`${model.model_name}#${index}.${change.column_name}`} className={TABLE.row}>
                      <td className={`${TABLE.td} font-mono text-ink`}>
                        {model.model_name}.{change.column_name}
                      </td>
                      <td className={`${TABLE.td} text-ink-2`}>{change.change_type.replace(/_/g, " ")}</td>
                      <td className={TABLE.td}>
                        <ColumnReaders change={change} unknown={unknown} />
                      </td>
                    </tr>
                  ))
                ),
              )}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
