import { useEffect, useRef, useState, type ReactNode } from "react";
import type { GcCandidateOutput, GcReportOutput } from "@rocky-types/gc";
import type { ModelRetentionStatus, RetentionStatusOutput } from "@rocky-types/retention_status";
import { ApiError, apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { Missing } from "../components";
import { CONSENT_HEADER } from "../data/FreshnessTab";
import { DATA_TABLE, NotRead, Section, Stat, StatusSentence, TONE_PILL, plural, type DataTone } from "../data/shared";
import { clipHead, formatInstant } from "../format";
import { type Resource, useResource } from "./useResource";

export type RetentionLoader = () => Promise<RetentionStatusOutput>;
export type GcLoader = () => Promise<GcReportOutput>;

/** `GET /api/v1/retention`: each model's declared retention. Probes no warehouse. */
export const defaultRetentionLoader: RetentionLoader = () => apiGet<RetentionStatusOutput>("retention");

/**
 * `GET /api/v1/retention?drift=true` with the warehouse consent. Called only
 * from the Read from the warehouse button, never on a page load: on Databricks
 * and Snowflake it queries each table's retention, which costs what those
 * queries cost.
 */
export const defaultRetentionDriftLoader: RetentionLoader = () =>
  apiGet<RetentionStatusOutput>("retention?drift=true", { headers: { [CONSENT_HEADER]: "true" } });

/** `GET /api/v1/gc/derivable`: the artifact ledger's reclamation report. Writes nothing. */
export const defaultGcLoader: GcLoader = () => apiGet<GcReportOutput>("gc/derivable");

/** The CLI step that writes a reclamation plan. The page never writes one. */
export const GC_PLAN_COMMAND = "rocky gc --derivable";

/** Why a warehouse value can be empty after a read: the payload does not say which. */
export const NO_WAREHOUSE_VALUE =
  "the warehouse read gave no value: the table has no retention set, its adapter has no retention probe (only Databricks and Snowflake have one), or the read failed";

type Drift =
  | { kind: "idle" }
  | { kind: "reading" }
  | { kind: "ready"; value: RetentionStatusOutput }
  | { kind: "refused"; error: ApiError }
  | { kind: "unreachable"; message: string };

/** How one model's retention compares with the warehouse. */
export type Comparison = "not_read" | "not_compared" | "in_sync" | "out_of_sync";

export interface RetentionRow {
  model: string;
  configured: number | null;
  warehouse: number | null;
  comparison: Comparison;
}

function days(value: number | null | undefined): number | null {
  return typeof value === "number" ? value : null;
}

/**
 * One row per model that declares a retention. The engine's `in_sync` is not
 * read: it is `configured == warehouse`, so a value nobody read would count
 * as a mismatch. A row is out of sync only when both values are numbers and
 * differ; an empty warehouse value is "not compared", never amber.
 */
export function retentionRows(
  declared: ModelRetentionStatus[] | null,
  drift: ModelRetentionStatus[] | null,
): RetentionRow[] {
  const byModel = new Map<string, RetentionRow>();
  for (const entry of declared ?? []) {
    const configured = days(entry.configured_days);
    if (configured === null) continue;
    byModel.set(entry.model, { model: entry.model, configured, warehouse: null, comparison: "not_read" });
  }
  if (drift !== null) {
    for (const row of byModel.values()) row.comparison = "not_compared";
    for (const entry of drift) {
      const configured = days(entry.configured_days);
      const warehouse = days(entry.warehouse_days);
      if (configured === null) continue;
      const comparison: Comparison =
        warehouse === null ? "not_compared" : warehouse === configured ? "in_sync" : "out_of_sync";
      byModel.set(entry.model, { model: entry.model, configured, warehouse, comparison });
    }
  }
  return [...byModel.values()].sort(
    (a, b) => COMPARISON_RANK[a.comparison] - COMPARISON_RANK[b.comparison] || a.model.localeCompare(b.model),
  );
}

const COMPARISON_RANK: Record<Comparison, number> = { out_of_sync: 0, not_compared: 1, not_read: 2, in_sync: 3 };
const COMPARISON_TONE: Record<Comparison, DataTone> = {
  out_of_sync: "warn",
  not_compared: "none",
  not_read: "none",
  in_sync: "ok",
};
const COMPARISON_WORDS: Record<Comparison, string> = {
  out_of_sync: "out of sync",
  not_compared: "not compared",
  not_read: "not read",
  in_sync: "in sync",
};

function count(rows: RetentionRow[], comparison: Comparison): number {
  return rows.filter((row) => row.comparison === comparison).length;
}

/** Bytes as `512 B`, `1.5 KiB`, `3.2 MiB`, `1.25 GiB`. */
export function formatBytes(value: number): string {
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KiB`;
  if (value < 1024 * 1024 * 1024) return `${(value / (1024 * 1024)).toFixed(1)} MiB`;
  return `${(value / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
}

/**
 * The status sentence. A section that was not read is named, never counted
 * as zero; retention that was not read from the warehouse is "not compared",
 * never "in sync".
 */
export function verdict(
  declared: ModelRetentionStatus[] | null,
  drift: Drift,
  rows: RetentionRow[],
  gc: GcReportOutput | null,
): { tone: DataTone; words: string } {
  const parts: string[] = [];
  let tone: DataTone = "ok";
  const outOfSync = count(rows, "out_of_sync");
  if (declared === null && drift.kind !== "ready") {
    parts.push("The declared retention was not read.");
    tone = "none";
  } else if (rows.length === 0) {
    parts.push("No model declares a retention.");
  } else if (drift.kind !== "ready") {
    parts.push(
      `${plural(rows.length, "model declares", "models declare")} a retention, not yet compared with the warehouse.`,
    );
    tone = "none";
  } else {
    const notCompared = count(rows, "not_compared");
    if (outOfSync > 0) {
      parts.push(`${plural(outOfSync, "model's retention differs", "models' retention differs")} from the warehouse.`);
      tone = "warn";
    } else if (notCompared === rows.length) {
      parts.push("The warehouse gave no retention value to compare.");
      tone = "none";
    } else {
      parts.push("Every retention the warehouse gave matches its declaration.");
    }
    if (notCompared > 0 && notCompared < rows.length) {
      parts.push(`${plural(notCompared, "model was", "models were")} not compared.`);
      if (tone === "ok") tone = "none";
    }
  }
  if (gc === null) {
    parts.push("The artifact ledger was not read.");
    if (tone === "ok") tone = "none";
  } else if (gc.derivable_count > 0) {
    parts.push(
      `${plural(gc.derivable_count, "ledger artifact is", "ledger artifacts are")} derivable (${formatBytes(gc.derivable_bytes)}).`,
    );
  } else {
    parts.push("No ledger artifact is derivable.");
  }
  return { tone, words: parts.join(" ") };
}

function ready<T>(resource: Resource<T>): T | null {
  return resource.kind === "ready" ? resource.value : null;
}

const BUTTON =
  "inline-flex h-9 items-center rounded-ctl border border-line bg-surface px-3 text-sm font-medium text-ink hover:bg-hover focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent disabled:cursor-not-allowed disabled:opacity-60";

/**
 * Maintenance: retention and derivable ledger artifacts. The declared
 * retention (`GET /retention`) and the ledger report (`GET /gc/derivable`)
 * are local reads, read once when the tab opens. The warehouse retention
 * read runs only on a press, with the consent header on that one request.
 * Nothing here writes: a reclamation plan is a CLI step.
 */
export function MaintenanceTab({
  loadRetention = defaultRetentionLoader,
  loadRetentionDrift = defaultRetentionDriftLoader,
  loadGc = defaultGcLoader,
  now,
}: {
  loadRetention?: RetentionLoader;
  loadRetentionDrift?: RetentionLoader;
  loadGc?: GcLoader;
  now?: number;
}) {
  const declared = useResource(loadRetention, [loadRetention]);
  const gc = useResource(loadGc, [loadGc]);
  const [drift, setDrift] = useState<Drift>({ kind: "idle" });
  const live = useRef(true);
  useEffect(() => {
    live.current = true;
    return () => {
      live.current = false;
    };
  }, []);

  const readWarehouse = () => {
    setDrift({ kind: "reading" });
    loadRetentionDrift().then(
      (value) => {
        if (live.current) setDrift({ kind: "ready", value });
      },
      (error: unknown) => {
        if (!live.current) return;
        setDrift(
          error instanceof ApiError ? { kind: "refused", error } : { kind: "unreachable", message: String(error) },
        );
      },
    );
  };

  const loading = declared.kind === "loading" || gc.kind === "loading";
  const declaredModels = ready(declared)?.models ?? null;
  const rows = retentionRows(declaredModels, drift.kind === "ready" ? drift.value.models : null);
  const report = ready(gc);
  const sentence = verdict(declaredModels, drift, rows, report);
  const outOfSync = rows.filter((row) => row.comparison === "out_of_sync");
  const undeclared = declaredModels?.filter((m) => days(m.configured_days) === null).length ?? 0;

  return (
    <div className="space-y-6">
      {loading ? (
        <p className="text-sm text-muted">Reading the declared retention and the artifact ledger…</p>
      ) : (
        <StatusSentence tone={sentence.tone}>
          <strong className="font-semibold">{sentence.words}</strong>
        </StatusSentence>
      )}

      {outOfSync.length > 0 && (
        <Section label="To act on">
          <ul className="list-disc space-y-2 pl-5 text-sm text-ink-2">
            <li>
              The warehouse retention of {outOfSync.map((row) => row.model).join(", ")} differs from the declared
              value. To check it again from a terminal:
              <CommandBlock command="rocky retention-status --drift" />
            </li>
          </ul>
        </Section>
      )}

      <Section
        label="Retention"
        detail="Each model's declared retention, and what the warehouse holds once you read it."
      >
        <div className="r-card flex flex-wrap items-center justify-between gap-3 p-4">
          <p className="max-w-2xl text-sm text-ink-2">
            Reading from the warehouse <strong className="font-semibold text-ink">queries the warehouse</strong> for
            the retention of each model that declares one. Nothing is queried until you press the button, and each
            press queries again.
          </p>
          <button
            type="button"
            onClick={readWarehouse}
            // Nothing to compare when the declared read says no model declares one.
            disabled={drift.kind === "reading" || (declaredModels !== null && rows.length === 0)}
            className={BUTTON}
          >
            {drift.kind === "reading"
              ? "Reading…"
              : drift.kind === "idle"
                ? "Read from the warehouse"
                : "Read again"}
          </button>
        </div>
        {declared.kind !== "loading" && declared.kind !== "ready" && (
          <NotRead resource={declared} what="the declared retention" />
        )}
        <DriftState drift={drift} />
        {rows.length > 0 && <RetentionTable rows={rows} drift={drift} />}
        {declaredModels !== null && rows.length === 0 && drift.kind !== "reading" && !(drift.kind === "ready" && drift.value.message) && (
          <p className="text-sm text-muted">No model declares a retention.</p>
        )}
        {undeclared > 0 && (
          <p className="text-xs text-muted">
            {plural(undeclared, "model declares", "models declare")} no retention.
          </p>
        )}
      </Section>

      <Section
        label="Derivable artifacts"
        detail="Artifacts in Rocky's artifact ledger with a recorded recipe bound to their bytes. These are ledger artifacts, not warehouse tables. Derivable does not mean safe to delete, and it does not promise that a restore succeeds."
      >
        {gc.kind === "loading" && <p className="text-sm text-muted">Reading the artifact ledger…</p>}
        {gc.kind !== "loading" && gc.kind !== "ready" && <NotRead resource={gc} what="the artifact ledger" />}
        {report !== null && <GcReport report={report} now={now} />}
      </Section>
    </div>
  );
}

function DriftState({ drift }: { drift: Drift }) {
  switch (drift.kind) {
    case "idle":
      return null;
    case "reading":
      return <p className="text-sm text-muted">Querying the warehouse…</p>;
    case "unreachable":
      return (
        <div role="alert" className="rounded-card border border-fail bg-fail-soft p-4 text-sm text-fail-ink">
          <p className="font-medium">The engine could not be reached, so the warehouse retention was not read.</p>
          <p className="mt-1 text-xs">{drift.message}</p>
        </div>
      );
    case "refused":
      return (
        <div role="alert" className="rounded-card border border-fail bg-fail-soft p-4 text-sm text-fail-ink">
          <p className="font-medium">
            The engine refused the warehouse read ({drift.error.status} <code>{drift.error.envelope.code}</code>), so
            no retention was compared.
          </p>
          <p className="mt-1 text-xs">{drift.error.envelope.remediation_hint ?? drift.error.envelope.message}</p>
        </div>
      );
    case "ready":
      return drift.value.message ? <p className="text-sm text-muted">{drift.value.message}</p> : null;
  }
}

function warehouseCell(row: RetentionRow, drift: Drift): ReactNode {
  if (row.warehouse !== null) return `${row.warehouse} days`;
  if (row.comparison === "not_read") {
    return (
      <Missing
        reason={
          drift.kind === "idle" || drift.kind === "reading"
            ? "not read from the warehouse yet"
            : drift.kind === "refused"
              ? "the engine refused the warehouse read"
              : drift.kind === "unreachable"
                ? "the engine could not be reached"
                : "the warehouse read did not finish"
        }
      />
    );
  }
  return <Missing reason={NO_WAREHOUSE_VALUE} />;
}

function RetentionTable({ rows, drift }: { rows: RetentionRow[]; drift: Drift }) {
  return (
    <div className={DATA_TABLE.scroller} tabIndex={0} role="region" aria-label="Retention by model">
      <table className={DATA_TABLE.table}>
        <thead className={DATA_TABLE.head}>
          <tr>
            <th className={DATA_TABLE.th}>Model</th>
            <th className={DATA_TABLE.th}>Declared</th>
            <th className={DATA_TABLE.th}>Warehouse</th>
            <th className={DATA_TABLE.th}>Compared</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr
              key={row.model}
              data-comparison={row.comparison}
              className={`${DATA_TABLE.row} ${row.comparison === "out_of_sync" ? "bg-warn-soft" : ""}`}
            >
              <td className={`${DATA_TABLE.td} font-mono text-xs`}>{row.model}</td>
              <td className={DATA_TABLE.td}>{row.configured} days</td>
              <td className={DATA_TABLE.td}>{warehouseCell(row, drift)}</td>
              <td className={DATA_TABLE.td}>
                <span
                  className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium ${TONE_PILL[COMPARISON_TONE[row.comparison]]}`}
                >
                  {COMPARISON_WORDS[row.comparison]}
                </span>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** A content hash cut to its head, the full value in `title`, in theme tokens. */
function HashCell({ hash }: { hash: string }) {
  const clipped = clipHead(hash);
  if (!clipped.clipped) return <span title={hash}>{clipped.text}</span>;
  return (
    <span title={hash}>
      {clipped.head}
      <span aria-hidden="true" className="text-muted">
        …
      </span>
    </span>
  );
}

function failedChecks(candidate: GcCandidateOutput): string[] {
  return candidate.checks.filter((check) => !check.passed).map((check) => check.check);
}

function GcReport({ report, now }: { report: GcReportOutput; now?: number }) {
  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
        <Stat label="Artifacts considered" value={report.artifact_count} />
        <Stat
          label="Derivable"
          value={report.derivable_count}
        />
        <Stat label="Managed size" value={formatBytes(report.managed_bytes)} />
        <Stat
          label="Derivable size"
          value={formatBytes(report.derivable_bytes)}
          sub={
            typeof report.derivable_pct === "number" ? (
              `${report.derivable_pct.toFixed(1)}% of managed`
            ) : (
              <Missing reason="no managed bytes to divide by" />
            )
          }
        />
      </div>
      {report.candidates.length === 0 ? (
        <p className="text-sm text-muted">The artifact ledger holds no artifact.</p>
      ) : (
        <div className={DATA_TABLE.scroller} tabIndex={0} role="region" aria-label="Ledger artifacts">
          <table className={DATA_TABLE.table}>
            <thead className={DATA_TABLE.head}>
              <tr>
                <th className={DATA_TABLE.th}>Model</th>
                <th className={DATA_TABLE.th}>Artifact</th>
                <th className={DATA_TABLE.th}>Size</th>
                <th className={DATA_TABLE.th}>Written</th>
                <th className={DATA_TABLE.th}>References</th>
                <th className={DATA_TABLE.th}>Verdict</th>
              </tr>
            </thead>
            <tbody>
              {report.candidates.map((candidate) => {
                const failed = failedChecks(candidate);
                return (
                  <tr key={candidate.blake3_hash} className={DATA_TABLE.row}>
                    <td className={`${DATA_TABLE.td} font-mono text-xs`}>{candidate.model_name}</td>
                    <td className={`${DATA_TABLE.td} font-mono text-xs`}>
                      <HashCell hash={candidate.blake3_hash} />
                    </td>
                    <td className={`${DATA_TABLE.td} tabular-nums`}>{formatBytes(candidate.size_bytes)}</td>
                    <td className={DATA_TABLE.td}>{formatInstant(candidate.written_at, now)}</td>
                    <td className={`${DATA_TABLE.td} tabular-nums`}>{candidate.refcount}</td>
                    <td className={`${DATA_TABLE.td} whitespace-normal`}>
                      {candidate.derivable ? (
                        <span className={`inline-flex rounded-full px-2.5 py-0.5 text-xs font-medium ${TONE_PILL.none}`}>
                          derivable
                        </span>
                      ) : (
                        <span title={candidate.checks.filter((c) => !c.passed).map((c) => c.detail).join("\n")}>
                          <span className={`inline-flex rounded-full px-2.5 py-0.5 text-xs font-medium ${TONE_PILL.none}`}>
                            kept
                          </span>
                          <span className="ml-2 font-mono text-xs text-muted">{failed.join(", ")}</span>
                        </span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
      {report.derivable_count > 0 && (
        <div className="space-y-1 text-sm text-ink-2">
          <p>
            This page deletes nothing. <span className="font-mono">rocky apply</span> checks each artifact again,
            may evict fewer than the plan lists, and evicts from the ledger only: it frees no bytes. To write a plan
            for review, in a terminal:
          </p>
          <CommandBlock command={GC_PLAN_COMMAND} />
          <p className="text-xs text-muted">
            Then <span className="font-mono">rocky review &lt;plan-id&gt; --approve</span> and{" "}
            <span className="font-mono">rocky apply &lt;plan-id&gt;</span>.
          </p>
        </div>
      )}
      <div className="space-y-1 text-xs text-muted">
        <p>
          An artifact must be at least {report.min_age_days} days old, measured from when it was written.
          {report.read_tracking_available ? "" : " Rocky does not track reads, so a recently read artifact can still pass."}
        </p>
        {report.notes.length > 0 && (
          <ul className="list-disc space-y-1 pl-5">
            {report.notes.map((note) => (
              <li key={note}>{note}</li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}
