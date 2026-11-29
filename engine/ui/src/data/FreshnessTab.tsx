import { useEffect, useRef, useState } from "react";
import type { FreshnessCheckResult, FreshnessOutput, FreshnessStatus } from "@rocky-types/freshness";
import { ApiError, apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { Missing } from "../components";
import { formatInstant } from "../format";
import { DATA_TABLE, Section, Stat, StatusSentence, TONE_PILL, plural, type DataTone } from "./shared";

export type FreshnessLoader = () => Promise<FreshnessOutput>;

/** The per-request consent `GET /api/v1/freshness` needs on a remote adapter. */
export const CONSENT_HEADER = "X-Rocky-Allow-Warehouse";

/**
 * `GET /api/v1/freshness` with the warehouse consent. Called only from the
 * Check freshness button, never on a page load: the read queries the
 * warehouse, which costs what those queries cost.
 */
export const defaultFreshnessLoader: FreshnessLoader = () =>
  apiGet<FreshnessOutput>("freshness", { headers: { [CONSENT_HEADER]: "true" } });

type Check =
  | { kind: "idle" }
  | { kind: "checking" }
  | { kind: "ready"; value: FreshnessOutput }
  | { kind: "refused"; error: ApiError }
  | { kind: "unreachable"; message: string };

const STATUS_TONE: Record<FreshnessStatus, DataTone> = {
  pass: "ok",
  warn: "warn",
  error: "fail",
  runtime_error: "none",
};

const STATUS_WORDS: Record<FreshnessStatus, string> = {
  pass: "fresh",
  warn: "getting old",
  error: "too old",
  runtime_error: "could not check",
};

/**
 * The words for one row. A table with no load time at all (empty, every value
 * NULL, never built) is graded at its worst limit by the engine; it is not
 * "too old", it was never loaded.
 */
export function statusWords(row: FreshnessCheckResult): string {
  if ((row.status === "warn" || row.status === "error") && row.age_seconds == null) return "never loaded";
  return STATUS_WORDS[row.status];
}

const STATUS_RANK: Record<FreshnessStatus, number> = { error: 0, runtime_error: 1, warn: 2, pass: 3 };

/** Seconds as `3 h 10 m`, `12 m`, `40 s`. A negative age is a clock ahead of the server. */
export function formatAge(seconds: number): string {
  if (!Number.isFinite(seconds)) return String(seconds);
  if (seconds < 0) return "in the future (clock skew)";
  const s = Math.floor(seconds);
  if (s < 60) return `${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} m`;
  const h = Math.floor(m / 60);
  if (h < 48) return m % 60 === 0 ? `${h} h` : `${h} h ${m % 60} m`;
  const d = Math.floor(h / 24);
  return h % 24 === 0 ? `${d} d` : `${d} d ${h % 24} h`;
}

/**
 * The Freshness tab. `GET /api/v1/freshness` queries the warehouse
 * (`MAX(loaded_at)` of each table with a freshness block), so nothing is read
 * until the viewer presses the button, and the consent header goes with that
 * one request only. A refusal is shown as itself; nothing retries on its own.
 */
export function FreshnessTab({ load = defaultFreshnessLoader, now }: { load?: FreshnessLoader; now?: number }) {
  const [check, setCheck] = useState<Check>({ kind: "idle" });
  const live = useRef(true);
  useEffect(() => {
    live.current = true;
    return () => {
      live.current = false;
    };
  }, []);

  const run = () => {
    setCheck({ kind: "checking" });
    load().then(
      (value) => {
        if (live.current) setCheck({ kind: "ready", value });
      },
      (error: unknown) => {
        if (!live.current) return;
        setCheck(
          error instanceof ApiError ? { kind: "refused", error } : { kind: "unreachable", message: String(error) },
        );
      },
    );
  };

  const checking = check.kind === "checking";
  return (
    <div className="space-y-6">
      <div className="r-card flex flex-wrap items-center justify-between gap-3 p-4">
        <p className="max-w-2xl text-sm text-ink-2">
          Checking freshness <strong className="font-semibold text-ink">queries the warehouse</strong>: it reads the
          newest load time of every table that declares a freshness limit. Nothing is queried until you press the
          button, and each press queries again.
        </p>
        <button
          type="button"
          onClick={run}
          disabled={checking}
          className="inline-flex h-9 items-center rounded-ctl border border-line bg-surface px-3 text-sm font-medium text-ink hover:bg-hover focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent disabled:cursor-not-allowed disabled:opacity-60"
        >
          {checking ? "Checking…" : check.kind === "idle" ? "Check freshness" : "Check again"}
        </button>
      </div>
      <CheckState check={check} now={now} />
    </div>
  );
}

function CheckState({ check, now }: { check: Check; now?: number }) {
  switch (check.kind) {
    case "idle":
      return (
        <p className="text-sm text-muted">
          Not checked yet. No freshness is shown until the warehouse has been asked.
        </p>
      );
    case "checking":
      return <p className="text-sm text-muted">Querying the warehouse…</p>;
    case "unreachable":
      return (
        <Refusal title="The engine could not be reached, so freshness was not checked." detail={check.message} />
      );
    case "refused":
      return <RefusedCheck error={check.error} />;
    case "ready":
      return <FreshnessBody output={check.value} now={now} />;
  }
}

function Refusal({ title, detail, tone = "fail" }: { title: string; detail?: string; tone?: "fail" | "warn" }) {
  const box = tone === "fail" ? "border-fail bg-fail-soft text-fail-ink" : "border-warn bg-warn-soft text-warn-ink";
  return (
    <div role="alert" className={`rounded-card border p-4 text-sm ${box}`}>
      <p className="font-medium">{title}</p>
      {detail && <p className="mt-1 text-xs">{detail}</p>}
    </div>
  );
}

/** Each refusal the route answers, by its code: they have different fixes. */
function RefusedCheck({ error }: { error: ApiError }) {
  const { status, envelope } = error;
  const detail = envelope.remediation_hint ?? envelope.message;
  if (status === 403) {
    return (
      <Refusal
        title="The engine refused the warehouse read (403), so freshness was not checked."
        detail={`${envelope.code}: ${detail}`}
      />
    );
  }
  if (status === 503 && envelope.code === "engine_busy") {
    return (
      <Refusal
        tone="warn"
        title="Another warehouse read is running. One runs at a time, so freshness was not checked."
        detail="Press Check again in a moment."
      />
    );
  }
  if (status === 504) {
    return (
      <Refusal
        title="The check did not finish in time (504), so no result is shown."
        detail={`${detail} The warehouse may still be running the query.`}
      />
    );
  }
  return (
    <Refusal
      title={`The engine refused the check (${status} ${envelope.code}), so freshness was not checked.`}
      detail={detail}
    />
  );
}

function FreshnessBody({ output, now }: { output: FreshnessOutput; now?: number }) {
  const rows: (FreshnessCheckResult & { kind: "source" | "model" })[] = [
    ...output.sources.map((c) => ({ ...c, kind: "source" as const })),
    ...output.models.map((c) => ({ ...c, kind: "model" as const })),
  ].sort((a, b) => STATUS_RANK[a.status] - STATUS_RANK[b.status] || a.name.localeCompare(b.name));
  const { pass, warn, error, runtime_error } = output.summary;
  const total = rows.length;
  const tone: DataTone = error > 0 ? "fail" : warn > 0 || runtime_error > 0 ? "warn" : total > 0 ? "ok" : "none";
  const needsLook = rows.filter((r) => r.status !== "pass");
  const warnings = output.warnings ?? [];

  return (
    <div className="space-y-6">
      <StatusSentence tone={tone}>
        {total === 0
          ? `Checked ${formatInstant(output.checked_at, now)}: no table declares a freshness limit.`
          : `Checked ${formatInstant(output.checked_at, now)}: ${pass} fresh, ${warn} getting old, ${error} too old, ${runtime_error} could not be checked, of ${plural(total, "table", "tables")}.`}
      </StatusSentence>
      {warnings.length > 0 && (
        <div className="rounded-card border border-warn bg-warn-soft p-4 text-sm text-warn-ink">
          <p className="font-medium">What the report could not check:</p>
          <ul className="mt-1 list-disc pl-5">
            {warnings.map((w) => (
              <li key={w}>{w}</li>
            ))}
          </ul>
        </div>
      )}

      {total > 0 && (
        <Section label="Needs a look" detail="Too old first, then tables that could not be checked, then getting old.">
          {needsLook.length === 0 ? (
            <p className="text-sm text-ink-2">Every table is within its limits.</p>
          ) : (
            <FreshnessTable rows={needsLook} label="Needs a look" />
          )}
        </Section>
      )}

      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <Stat label="Fresh" value={pass} sub="within limits" tone={pass > 0 ? "ok" : "none"} />
        <Stat label="Getting old" value={warn} sub="past the warn limit, or never loaded with only a warn limit" tone={warn > 0 ? "warn" : "none"} />
        <Stat label="Too old" value={error} sub="past the error limit, or never loaded" tone={error > 0 ? "fail" : "none"} />
        <Stat label="Could not check" value={runtime_error} sub="the query failed, or the config is invalid" />
      </div>

      {total > 0 && (
        <Section label="Tables" detail="Age is measured from the loaded_at column, or from the last build when none is set.">
          <FreshnessTable rows={rows} label="Tables" />
        </Section>
      )}

      <div className="space-y-1">
        <p className="text-xs text-muted">The same check on the command line:</p>
        <CommandBlock command="rocky freshness" />
      </div>
    </div>
  );
}

function limitText(seconds: number | null | undefined): string | null {
  return seconds == null ? null : formatAge(seconds);
}

function FreshnessTable({ rows, label }: { rows: (FreshnessCheckResult & { kind: "source" | "model" })[]; label: string }) {
  return (
    <div className={DATA_TABLE.scroller} tabIndex={0} role="group" aria-label={`${label}, scrollable`}>
      <table className={DATA_TABLE.table} aria-label={label}>
        <thead className={DATA_TABLE.head}>
          <tr>
            {["Table", "Kind", "Pipeline", "Age", "Limits", "Status"].map((c) => (
              <th key={c} scope="col" className={DATA_TABLE.th}>
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, index) => {
            const warnAt = limitText(row.warn_after_seconds);
            const errorAt = limitText(row.error_after_seconds);
            return (
              <tr key={`${row.kind}:${row.pipeline}:${row.name}:${index}`} className={DATA_TABLE.row}>
                <td className={DATA_TABLE.td}>
                  <span className="font-mono">{row.name}</span>
                  {row.message && <div className="max-w-md whitespace-normal text-xs text-muted">{row.message}</div>}
                </td>
                <td className={DATA_TABLE.td}>{row.kind}</td>
                <td className={DATA_TABLE.td}>{row.pipeline}</td>
                <td className={`${DATA_TABLE.td} tabular-nums`}>
                  {row.age_seconds == null ? (
                    <Missing
                      reason={
                        row.message ??
                        "no load time was found: the table is empty, every value is NULL, or the model was never built"
                      }
                    />
                  ) : (
                    formatAge(row.age_seconds)
                  )}
                </td>
                <td className={DATA_TABLE.td}>
                  {warnAt === null && errorAt === null ? (
                    <Missing reason="no limit is set" />
                  ) : (
                    [warnAt && `warn ${warnAt}`, errorAt && `error ${errorAt}`].filter(Boolean).join(" · ")
                  )}
                </td>
                <td className={DATA_TABLE.td}>
                  <span data-status={row.status} className={`rounded-chip px-1.5 py-0.5 text-xs font-medium ${TONE_PILL[STATUS_TONE[row.status]]}`}>
                    {statusWords(row)}
                  </span>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
