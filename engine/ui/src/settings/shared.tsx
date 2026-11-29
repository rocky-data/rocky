import type { ReactNode } from "react";
import { CommandBlock } from "../CommandBlock";
import { Missing } from "../components";
import { TONE_PILL, type DataTone } from "../data/shared";
import type { Resource } from "../estate/useResource";

/** A card with a heading, an optional line under it, and its rows. */
export function Card({ title, detail, children }: { title: string; detail?: ReactNode; children: ReactNode }) {
  return (
    <section aria-label={title} className="r-card overflow-hidden">
      <div className="px-5 py-4">
        <h3 className="text-base font-semibold text-ink">{title}</h3>
        {detail != null && <p className="mt-1 text-sm text-muted">{detail}</p>}
      </div>
      {children}
    </section>
  );
}

/** One label and its value, with an optional note under the value. */
export function Row({ label, note, children }: { label: string; note?: ReactNode; children: ReactNode }) {
  return (
    <div className="grid gap-x-4 gap-y-1 border-t border-divider px-5 py-3 text-sm sm:grid-cols-[13rem_1fr]">
      <span className="text-muted">{label}</span>
      <div className="min-w-0 text-ink">
        <div className="break-words">{children}</div>
        {note != null && <div className="mt-0.5 text-xs text-muted">{note}</div>}
      </div>
    </div>
  );
}

export function Pill({ tone, children }: { tone: DataTone; children: ReactNode }) {
  return (
    <span className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium ${TONE_PILL[tone]}`}>
      {children}
    </span>
  );
}

/** Names as chips, or a grey "-" with the reason when there are none to show. */
export function Chips({ values, none }: { values: string[]; none: string }) {
  if (values.length === 0) return <Missing reason={none} />;
  return (
    <span className="flex flex-wrap gap-1.5">
      {values.map((value, index) => (
        <span key={`${index}-${value}`} className="rounded-chip bg-surface-2 px-2 py-0.5 font-mono text-xs text-ink-2">
          {value}
        </span>
      ))}
    </span>
  );
}

export function Loading({ what }: { what: string }) {
  return <p className="text-sm text-muted">Reading {what}…</p>;
}

/**
 * A Settings read that did not land. A refusal shows the status, the error code
 * and the command, if there is one that explains it. It draws no message text.
 */
export function SettingsNotRead<T>({
  resource,
  what,
  command,
}: {
  resource: Exclude<Resource<T>, { kind: "ready" } | { kind: "loading" }>;
  what: string;
  command?: string;
}) {
  return (
    <div role="alert" className="rounded-card border border-fail bg-fail-soft p-4 text-sm text-fail-ink">
      <p className="font-medium">
        {resource.kind === "unreachable" ? (
          <>The engine could not be reached, so {what} was not read.</>
        ) : (
          <>
            The engine refused the read ({resource.error.status} <code>{resource.error.envelope.code}</code>), so{" "}
            {what} was not read.
          </>
        )}
      </p>
      {resource.kind === "unreachable" ? (
        <p className="mt-1 text-xs">Check that rocky serve is running, then reload the page.</p>
      ) : command === undefined ? (
        <p className="mt-1 text-xs">Reload the page to read it again.</p>
      ) : (
        <div className="mt-2 max-w-xl space-y-1">
          <p className="text-xs">For the details, in a terminal:</p>
          <CommandBlock command={command} />
        </div>
      )}
    </div>
  );
}
