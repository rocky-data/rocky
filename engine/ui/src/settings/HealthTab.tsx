import { useState } from "react";
import type { DoctorOutput, HealthStatus } from "@rocky-types/doctor";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { NotRead, StatusSentence, plural, type DataTone } from "../data/shared";
import { useResource } from "../estate/useResource";
import { formatInstant } from "../format";
import { Card, Loading, Pill } from "./shared";

export type DoctorLoader = () => Promise<DoctorOutput>;

export const defaultDoctorLoader: DoctorLoader = () => apiGet<DoctorOutput>("doctor");

const STATUS_TONE: Record<HealthStatus, DataTone> = {
  healthy: "ok",
  warning: "warn",
  critical: "fail",
};

/** The verdict, counted from the checks themselves. */
export function verdict(output: DoctorOutput): { tone: DataTone; words: string } {
  const total = output.checks.length;
  if (total === 0) return { tone: "none", words: "No checks were reported." };
  const critical = output.checks.filter((c) => c.status === "critical").length;
  const warning = output.checks.filter((c) => c.status === "warning").length;
  if (critical > 0) {
    const also = warning > 0 ? ` and ${plural(warning, "warning", "warnings")}` : "";
    return { tone: "fail", words: `Not working: ${plural(critical, "critical check", "critical checks")}${also}.` };
  }
  if (warning > 0) {
    return { tone: "warn", words: `Working, with ${plural(warning, "warning", "warnings")}.` };
  }
  return { tone: "ok", words: `${plural(total, "local check", "local checks")} passed.` };
}

/**
 * `GET /api/v1/doctor`: the local checks only, so it makes no warehouse and
 * no network call. Read once when the tab opens, and again on Run checks.
 */
export function HealthTab({ load = defaultDoctorLoader, now = Date.now }: { load?: DoctorLoader; now?: () => number }) {
  const [attempt, setAttempt] = useState(0);
  // The engine's report carries no timestamp, so the time shown is when this
  // page got the answer.
  const report = useResource(async () => ({ output: await load(), readAt: now() }), [attempt]);
  const running = report.kind === "loading";
  return (
    <div className="space-y-5">
      {report.kind === "loading" ? (
        <Loading what="the health report" />
      ) : report.kind !== "ready" ? (
        <NotRead resource={report} what="the health report" />
      ) : (
        <Verdict output={report.value.output} readAt={report.value.readAt} />
      )}
      <div className="r-card flex flex-wrap items-center justify-between gap-3 p-4">
        <p className="max-w-2xl text-sm text-ink-2">
          Local checks only: they read files and call no warehouse. Not run here:{" "}
          <code>state_rw</code>, <code>state_concurrency</code>, <code>auth</code> and{" "}
          <code>statement_timeout</code>.
        </p>
        <button
          type="button"
          className="inline-flex h-9 items-center rounded-ctl border border-line bg-surface px-3 text-sm font-medium text-ink hover:bg-hover focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent disabled:cursor-not-allowed disabled:opacity-60"
          disabled={running}
          onClick={() => setAttempt((n) => n + 1)}
        >
          {running ? "Running checks…" : "Run checks"}
        </button>
      </div>
      {report.kind === "ready" && <Report output={report.value.output} />}
    </div>
  );
}

/** The status sentence, first on the page. */
function Verdict({ output, readAt }: { output: DoctorOutput; readAt: number }) {
  const { tone, words } = verdict(output);
  const spent = output.checks.reduce((sum, check) => sum + check.duration_ms, 0);
  return (
    <StatusSentence tone={tone}>
      <strong className="font-semibold">{words}</strong>{" "}
      {tone === "ok" ? "" : `${plural(output.checks.length, "check", "checks")} · `}
      {spent} ms · read {formatInstant(new Date(readAt).toISOString())}
    </StatusSentence>
  );
}

function Report({ output }: { output: DoctorOutput }) {
  return (
    <>
      {output.checks.length > 0 && (
        <ul aria-label="Checks" className="r-card">
          {output.checks.map((check) => (
            <li
              key={check.name}
              className="grid gap-x-4 gap-y-1 border-t border-divider px-5 py-3 text-sm first:border-t-0 sm:grid-cols-[6rem_12rem_1fr_4rem]"
            >
              <span>
                <Pill tone={STATUS_TONE[check.status]}>{check.status}</Pill>
              </span>
              <code className="font-mono text-xs break-all text-ink">{check.name}</code>
              <div className="min-w-0 text-ink">
                <p className="break-words whitespace-pre-line">{check.message}</p>
                {check.details && check.details.length > 0 && (
                  <dl className="mt-1 text-xs text-muted">
                    {check.details.map(([key, value], index) => (
                      <div key={`${index}-${key}`} className="flex flex-wrap gap-x-2">
                        <dt className="font-mono">{key}</dt>
                        <dd className="min-w-0 break-all">{value}</dd>
                      </div>
                    ))}
                  </dl>
                )}
              </div>
              <span className="font-mono text-xs text-muted sm:text-right">{check.duration_ms} ms</span>
            </li>
          ))}
        </ul>
      )}
      {output.suggestions.length > 0 && (
        <Card title="Suggestions">
          <ol className="list-decimal border-t border-divider py-3 pr-5 pl-10 text-sm text-ink">
            {output.suggestions.map((suggestion, index) => (
              <li key={index} className="py-0.5 break-words whitespace-pre-line">
                {suggestion}
              </li>
            ))}
          </ol>
        </Card>
      )}
      <div className="max-w-xl space-y-1">
        <p className="text-xs text-muted">The same checks in a terminal:</p>
        <CommandBlock command="rocky doctor --check-set local" />
      </div>
    </>
  );
}
