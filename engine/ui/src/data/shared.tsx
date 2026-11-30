import type { ReactNode } from "react";
import type { HistoryOutput } from "@rocky-types/history";
import { apiGet } from "../api";
import type { Resource } from "../estate/useResource";

/** `GET /api/v1/runs`: the newest 50 runs, newest first. Shared by Runs and Quality. */
export type RunsLoader = () => Promise<HistoryOutput>;

export const defaultRunsLoader: RunsLoader = () => apiGet<HistoryOutput>("runs");

export function plural(n: number, one: string, many: string): string {
  return `${n} ${n === 1 ? one : many}`;
}

/**
 * The four tones the data screens draw, as theme tokens: ok is green, warn
 * (needs a look, not failed) is amber, fail is red, none is a fact that asks
 * nothing. Blue is kept for blocked, which no data screen shows.
 */
export type DataTone = "ok" | "warn" | "fail" | "none";

export const TONE_TEXT: Record<DataTone, string> = {
  ok: "text-ok-ink",
  warn: "text-warn-ink",
  fail: "text-fail-ink",
  none: "text-ink-2",
};

export const TONE_PILL: Record<DataTone, string> = {
  ok: "bg-ok-soft text-ok-ink",
  warn: "bg-warn-soft text-warn-ink",
  fail: "bg-fail-soft text-fail-ink",
  none: "bg-surface-2 text-ink-2",
};

const STAT_BORDER: Record<DataTone, string> = {
  none: "border-line",
  ok: "border-ok",
  warn: "border-warn",
  fail: "border-fail",
};

const STAT_VALUE: Record<DataTone, string> = {
  none: "text-ink",
  ok: "text-ok-ink",
  warn: "text-warn-ink",
  fail: "text-fail-ink",
};

/** A count card. Only a value that was read is drawn: an unread section has no card. */
export function Stat({
  label,
  value,
  sub,
  tone = "none",
}: {
  label: string;
  value: ReactNode;
  sub?: ReactNode;
  tone?: DataTone;
}) {
  return (
    <div data-tone={tone} className={`rounded-card border bg-surface p-4 ${STAT_BORDER[tone]}`}>
      <div className="text-xs text-muted">{label}</div>
      <div className={`mt-1 text-2xl font-semibold tabular-nums ${STAT_VALUE[tone]}`}>{value}</div>
      {sub != null && sub !== "" && <div className="mt-1 text-xs text-muted">{sub}</div>}
    </div>
  );
}

/** The one-line verdict at the top of a screen. */
export function StatusSentence({ tone, children }: { tone: DataTone; children: ReactNode }) {
  const box: Record<DataTone, string> = {
    ok: "border-ok bg-ok-soft text-ok-ink",
    warn: "border-warn bg-warn-soft text-warn-ink",
    fail: "border-fail bg-fail-soft text-fail-ink",
    none: "border-line bg-surface text-ink-2",
  };
  return (
    <p role="status" data-tone={tone} className={`rounded-md border px-4 py-3 text-sm ${box[tone]}`}>
      {children}
    </p>
  );
}

/**
 * A read that did not land: the server's envelope, or the network's message.
 * Never a zero: the section it stands for was not read.
 */
export function NotRead<T>({
  resource,
  what,
}: {
  resource: Exclude<Resource<T>, { kind: "ready" } | { kind: "loading" }>;
  what: string;
}) {
  if (resource.kind === "unreachable") {
    return (
      <div role="alert" className="rounded-card border border-fail bg-fail-soft p-4 text-sm text-fail-ink">
        <p className="font-medium">The engine could not be reached, so {what} was not read.</p>
        <p className="mt-1 text-xs">{resource.message}</p>
      </div>
    );
  }
  const { status, envelope } = resource.error;
  return (
    <div role="alert" className="rounded-card border border-fail bg-fail-soft p-4 text-sm text-fail-ink">
      <p className="font-medium">
        The engine refused the read ({status} <code>{envelope.code}</code>), so {what} was not read.
      </p>
      <p className="mt-1 text-xs">{envelope.remediation_hint ?? envelope.message}</p>
    </div>
  );
}

/** The shared table look (`components.tsx` `TABLE`), in theme tokens. */
export const DATA_TABLE = {
  scroller: "overflow-x-auto rounded-card border border-line bg-surface focus-visible:outline-2 focus-visible:outline-accent",
  table: "w-full min-w-max text-left text-sm text-ink",
  head: "border-b border-line bg-surface-2 text-xs text-muted",
  th: "px-3 py-2 font-medium",
  row: "border-t border-divider first:border-t-0",
  td: "px-3 py-2 align-top",
} as const;

/** A section heading with its one-line purpose under it. */
export function Section({
  label,
  detail,
  children,
}: {
  label: string;
  detail?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section aria-label={label} className="space-y-2">
      <h3 className="text-base font-semibold text-ink">{label}</h3>
      {detail != null && <p className="text-sm text-muted">{detail}</p>}
      {children}
    </section>
  );
}
