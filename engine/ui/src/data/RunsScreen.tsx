import { useState } from "react";
import { XMarkIcon } from "@heroicons/react/20/solid";
import type { HistoryOutput, RunHistoryRecord, UnrecordedRunRecord } from "@rocky-types/history";
import { CommandBlock } from "../CommandBlock";
import { Clip, EmptyState, Missing, ScreenHeader, runStatusLabel } from "../components";
import { useResource } from "../estate/useResource";
import { formatDuration, formatInstant } from "../format";
import { CustodyLink } from "../governor/links";
import {
  BUCKET_LABEL,
  RUNS_ROUTE_CAP,
  bucketCounts,
  countsAsProduction,
  modelOk,
  runBucket,
  windowPhrase,
  type RunBucket,
} from "../governor/runLaneModel";
import {
  DATA_TABLE,
  NotRead,
  Section,
  Stat,
  StatusSentence,
  TONE_PILL,
  TONE_TEXT,
  defaultRunsLoader,
  plural,
  type DataTone,
  type RunsLoader,
} from "./shared";

const BUCKET_TONE: Record<RunBucket, DataTone> = {
  succeeded: "ok",
  partly_failed: "warn",
  failed: "fail",
  skipped: "none",
  other: "none",
};

/** The engine's decision reason codes, in words. An unknown code is shown as it is. */
const REASON_WORDS: Record<string, string> = {
  skipped_unchanged: "logic and upstream data unchanged since the last build",
  consumed_columns_unchanged: "the columns it reads are unchanged since the last build",
  reused_prior_bytes: "pointed at a prior run's files",
  not_eligible: "not eligible for a skip",
  upstreams_not_enumerable: "its upstreams could not all be listed",
  no_state_store: "no state store to compare against",
  no_prior_build: "no prior successful build",
  last_build_not_success: "the last build did not succeed",
  no_logic_key: "no comparable logic key",
  logic_changed: "its logic changed",
  upstream_changed: "upstream data may have changed",
  target_not_found: "its target table was missing or unreadable",
  no_reusable_run: "no prior run's files could be reused",
  content_addressed: "content-addressed write",
  time_interval: "time-interval models are never skipped",
};

/** Skips and reuses first: they are what a build-everything run does not have. */
const DECISION_ORDER: Record<string, number> = { skip: 0, reused: 1, build: 2 };

const NO_PIPELINE = "this run recorded no pipeline: a model-only or backfill run";

/** Newest first, whatever order the route used. */
function newestFirst(runs: RunHistoryRecord[]): RunHistoryRecord[] {
  return [...runs].sort((a, b) => b.started_at.localeCompare(a.started_at));
}

/**
 * Where a run wrote, in words, or `null` for a production run. A record with
 * no `run_scope` (an older engine) is a branch run when it names a branch.
 */
export function scopeTag(run: RunHistoryRecord): string | null {
  const scope: string | undefined = run.run_scope;
  switch (scope) {
    case "production":
      return null;
    case "shadow":
      return "shadow";
    case "branch":
      return run.rocky_branch ? `branch ${run.rocky_branch}` : "branch";
    case "unrecorded":
      return "scope not recorded";
    case undefined:
      return run.rocky_branch ? `branch ${run.rocky_branch}` : null;
    default:
      return scope;
  }
}

export type RerunCommand = { command: string } | { reason: string };

/** A shell word: as it is when it holds only safe characters, else single-quoted. */
export function shellQuote(word: string): string {
  return /^[A-Za-z0-9_.-]+$/.test(word) ? word : `'${word.replace(/'/g, `'\\''`)}'`;
}

/**
 * The command that runs this run's pipeline again, for a production or a
 * named-branch run only. The route sends a shadow run's scope kind but not its
 * `--shadow-schema` or `--shadow-suffix`, so plain `--shadow` could write to
 * another place; a run with no recorded scope may not have written to
 * production. Neither gets a command, and the reason says why.
 */
export function rerunCommand(run: RunHistoryRecord): RerunCommand {
  if (!run.pipeline) return { reason: `${NO_PIPELINE}, so the command that started it is not known` };
  const base = `rocky run --pipeline ${shellQuote(run.pipeline)}`;
  const scope: string | undefined = run.run_scope;
  switch (scope) {
    case "production":
      return { command: base };
    case "branch":
      return run.rocky_branch
        ? { command: `${base} --branch ${shellQuote(run.rocky_branch)}` }
        : { reason: "this branch run recorded no branch name, so the command is not known" };
    case "shadow":
      return {
        reason: "the run history records a shadow run's scope but not its shadow schema or suffix, so the exact command is not known",
      };
    case "unrecorded":
    case undefined:
      // A branch name still proves a branch run; without one, where it wrote is not known.
      return run.rocky_branch
        ? { command: `${base} --branch ${shellQuote(run.rocky_branch)}` }
        : { reason: "this run recorded no scope, so where it wrote, and the command, are not known" };
    default:
      return { reason: `this run's scope (${scope}) is not one this page knows, so the command is not known` };
  }
}

/** The models of a run, the ones that did not succeed first. */
export function modelsFailedFirst(run: RunHistoryRecord) {
  return [...run.models].sort((a, b) => Number(modelOk(a.status)) - Number(modelOk(b.status)));
}

/**
 * The Runs screen, from `GET /api/v1/runs`: the newest 50 runs the state
 * store recorded. Read once when the screen opens; it does not poll.
 */
export function RunsScreen({ load = defaultRunsLoader, now }: { load?: RunsLoader; now?: number }) {
  const runs = useResource(load, [load]);
  return (
    <div className="space-y-4">
      <ScreenHeader
        title="Runs"
        detail={`The newest ${RUNS_ROUTE_CAP} runs the state store recorded. Older runs are on the command line: rocky history.`}
      />
      {runs.kind === "loading" && <p className="text-sm text-muted">Loading runs…</p>}
      {(runs.kind === "refused" || runs.kind === "unreachable") && <NotRead resource={runs} what="the runs list" />}
      {runs.kind === "ready" && <RunsBody output={runs.value} now={now} />}
    </div>
  );
}

function RunsBody({ output, now }: { output: HistoryOutput; now?: number }) {
  const runs = newestFirst(output.runs);
  const [selected, setSelected] = useState<string | null>(null);
  const open = runs.find((run) => run.run_id === selected) ?? null;
  const unrecorded = output.unrecorded_runs ?? [];

  if (runs.length === 0) {
    return (
      <div className="space-y-4">
        <EmptyState title="No runs recorded" detail="The state store holds no run record yet." />
        <Unrecorded runs={unrecorded} />
      </div>
    );
  }

  const counts = bucketCounts(runs);
  const span = windowPhrase(runs.length);
  const needsLook = runs.filter((run) => (runBucket(run.status) === "failed" || runBucket(run.status) === "partly_failed"));
  // As the Inbox counts them: a run recorded before runs carried a scope counts as production.
  const elsewhere = runs.filter((run) => !countsAsProduction(run)).length;
  const tone: DataTone =
    counts.failed > 0 ? "fail" : counts.partly_failed > 0 ? "warn" : counts.succeeded > 0 ? "ok" : "none";
  const extra = [
    counts.skipped > 0 ? `, ${counts.skipped} skipped` : "",
    counts.other > 0 ? `, ${counts.other} with another status` : "",
  ].join("");

  return (
    <div className="space-y-6">
      <StatusSentence tone={tone}>
        {`Of the last ${runs.length} ${runs.length === 1 ? "run" : "runs"}${runs.length < RUNS_ROUTE_CAP ? " (all that are recorded)" : ""}: ${counts.succeeded} succeeded, ${counts.partly_failed} partly failed, ${counts.failed} failed${extra}. The counts include every scope: production, shadow and branch runs.`}
      </StatusSentence>
      <Unrecorded runs={unrecorded} />

      <Section label="Needs a look" detail={`Failed and partly failed runs, newest first, ${span}.`}>
        {needsLook.length === 0 ? (
          <p className="text-sm text-ink-2">No run failed, {span}.</p>
        ) : (
          <ul className="r-card divide-y divide-divider">
            {needsLook.map((run) => (
              <li key={run.run_id} className="flex flex-wrap items-center gap-x-4 gap-y-1 px-4 py-3 text-sm">
                <span className={`font-medium ${TONE_TEXT[BUCKET_TONE[runBucket(run.status)]]}`}>
                  {BUCKET_LABEL[runBucket(run.status)]}
                </span>
                <span className="text-ink">{run.pipeline ?? <Missing reason={NO_PIPELINE} />}</span>
                <ScopeChip run={run} />
                <span className="text-muted">
                  {plural(run.models.filter((m) => !modelOk(m.status)).length, "model", "models")} not ok
                </span>
                <span className="text-muted">{formatInstant(run.started_at, now)}</span>
                <button
                  type="button"
                  onClick={() => setSelected(run.run_id)}
                  className="ml-auto rounded-ctl border border-line px-2 py-1 text-xs font-medium text-ink hover:bg-hover"
                >
                  Open
                  <span className="sr-only"> run {run.run_id}</span>
                </button>
              </li>
            ))}
          </ul>
        )}
      </Section>

      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <Stat label="Succeeded" value={counts.succeeded} sub={span} tone={counts.succeeded > 0 ? "ok" : "none"} />
        <Stat label="Partly failed" value={counts.partly_failed} sub={span} tone={counts.partly_failed > 0 ? "warn" : "none"} />
        <Stat label="Failed" value={counts.failed} sub={span} tone={counts.failed > 0 ? "fail" : "none"} />
        <Stat label="Shadow or branch" value={elsewhere} sub={`runs that did not write to production, ${span}`} />
      </div>

      <div className={open ? "grid gap-4 lg:grid-cols-[minmax(0,1fr)_360px]" : ""}>
        <Section label="All runs" detail={`Newest first, ${span}. Open a run for its models.`}>
          <div className={DATA_TABLE.scroller} tabIndex={0} role="group" aria-label="Runs, scrollable">
            <table className={DATA_TABLE.table} aria-label="Runs">
              <thead className={DATA_TABLE.head}>
                <tr>
                  {["Status", "Pipeline", "Trigger", "Models", "Duration", "Started"].map((c) => (
                    <th key={c} scope="col" className={DATA_TABLE.th}>
                      {c}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {runs.map((run) => {
                  const bucket = runBucket(run.status);
                  const notOk = run.models.filter((m) => !modelOk(m.status)).length;
                  return (
                    <tr key={run.run_id} data-selected={run.run_id === selected || undefined} className={`${DATA_TABLE.row} ${run.run_id === selected ? "bg-hover" : ""}`}>
                      <td className={`${DATA_TABLE.td} font-medium ${TONE_TEXT[BUCKET_TONE[bucket]]}`}>
                        {runStatusLabel(run.status)}
                      </td>
                      <td className={DATA_TABLE.td}>
                        <div className="flex flex-wrap items-center gap-2">
                          <span>{run.pipeline ?? <Missing reason={NO_PIPELINE} />}</span>
                          <ScopeChip run={run} />
                        </div>
                        <button
                          type="button"
                          onClick={() => setSelected(run.run_id)}
                          aria-label={`Open run ${run.run_id}`}
                          className="r-id hover:text-ink hover:underline"
                        >
                          <Clip value={run.run_id} keepEnds />
                        </button>
                      </td>
                      <td className={DATA_TABLE.td}>{run.trigger}</td>
                      <td className={`${DATA_TABLE.td} tabular-nums`}>
                        {run.models_executed}
                        {notOk > 0 && <span className="text-fail-ink"> · {notOk} not ok</span>}
                      </td>
                      <td className={`${DATA_TABLE.td} tabular-nums`}>{formatDuration(run.duration_ms)}</td>
                      <td className={DATA_TABLE.td}>{formatInstant(run.started_at, now)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </Section>
        {open && <RunPanel run={open} now={now} onClose={() => setSelected(null)} />}
      </div>
    </div>
  );
}

/** Where a run wrote, as a chip; nothing for a production run. */
function ScopeChip({ run }: { run: RunHistoryRecord }) {
  const tag = scopeTag(run);
  if (tag === null) return null;
  return <span className="rounded-chip border border-line px-1.5 py-0.5 text-xs text-ink-2">{tag}</span>;
}

/** Runs that started but left no record: the list above is not the whole history. */
function Unrecorded({ runs }: { runs: UnrecordedRunRecord[] }) {
  if (runs.length === 0) return null;
  return (
    <div className="rounded-card border border-warn bg-warn-soft p-4 text-sm text-warn-ink">
      <p>
        {plural(runs.length, "run started but has", "runs started but have")} no run record: still running, crashed,
        or the record write failed. They are not in the table or the counts.
      </p>
      <ul className="mt-2 flex flex-wrap gap-2">
        {runs.map((run) => (
          <li key={run.run_id} className="font-mono text-xs">
            <Clip value={run.run_id} keepEnds />
          </li>
        ))}
      </ul>
    </div>
  );
}

function RunPanel({ run, now, onClose }: { run: RunHistoryRecord; now?: number; onClose: () => void }) {
  const bucket = runBucket(run.status);
  const models = modelsFailedFirst(run);
  const notOk = models.filter((m) => !modelOk(m.status)).length;
  const command = rerunCommand(run);
  const tag = scopeTag(run);
  return (
    <aside aria-label="Run details" className="r-card space-y-4 self-start p-4">
      <div className="flex items-start justify-between gap-2">
        <h3 className="text-base font-semibold text-ink">
          {run.pipeline ?? "No pipeline"} ·{" "}
          <span className={TONE_TEXT[BUCKET_TONE[bucket]]}>{runStatusLabel(run.status)}</span>
        </h3>
        <button type="button" onClick={onClose} className="rounded-ctl p-1 text-muted hover:bg-hover hover:text-ink">
          <XMarkIcon aria-hidden="true" className="size-4" />
          <span className="sr-only">Close the run details</span>
        </button>
      </div>
      <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm">
        <dt className="text-muted">Run</dt>
        <dd className="font-mono text-xs">
          <CustodyLink subject={run.run_id} clip />
        </dd>
        <dt className="text-muted">Started</dt>
        <dd>{formatInstant(run.started_at, now)}</dd>
        <dt className="text-muted">Duration</dt>
        <dd>{formatDuration(run.duration_ms)}</dd>
        <dt className="text-muted">Trigger</dt>
        <dd>{run.trigger}</dd>
        <dt className="text-muted">Wrote to</dt>
        <dd>{tag ?? "production"}</dd>
      </dl>
      <p className="text-xs text-muted">The run id links to its trace: what ran, who asked, and what it changed.</p>

      <section aria-label="Models of this run" className="space-y-2">
        <h4 className="text-sm font-semibold text-ink">
          Models · {models.length - notOk} ok{notOk > 0 ? `, ${notOk} not ok` : ""}
        </h4>
        {models.length === 0 ? (
          <p className="text-sm text-ink-2">This run recorded no model.</p>
        ) : (
          <ul className="divide-y divide-divider text-sm">
            {models.map((model, index) => {
              const ok = modelOk(model.status);
              return (
                <li key={`${model.model_name}-${index}`} className="flex flex-wrap items-center gap-x-3 gap-y-1 py-1.5">
                  <span className="font-mono text-xs text-ink">{model.model_name}</span>
                  <span className={`rounded-chip px-1.5 py-0.5 text-xs font-medium ${TONE_PILL[ok ? "ok" : "fail"]}`}>
                    {model.status}
                  </span>
                  <span className="ml-auto text-xs text-muted tabular-nums">
                    {formatDuration(model.duration_ms)} ·{" "}
                    {model.rows_affected == null ? (
                      <Missing reason="the run recorded no row count for this model" />
                    ) : (
                      `${model.rows_affected} rows`
                    )}
                  </span>
                </li>
              );
            })}
          </ul>
        )}
      </section>

      <Decisions run={run} />

      <div className="space-y-1">
        <p className="text-xs text-muted">Run this pipeline again from a terminal:</p>
        {"reason" in command ? (
          <p className="text-sm">
            <Missing reason={command.reason} />
          </p>
        ) : (
          <CommandBlock command={command.command} />
        )}
      </div>
    </aside>
  );
}

/**
 * What the run decided per model: skip, reuse or build, and why. A decision
 * is not an outcome: the models list above says what was built.
 */
function Decisions({ run }: { run: RunHistoryRecord }) {
  const decisions = [...(run.model_decisions ?? [])].sort(
    (a, b) => (DECISION_ORDER[a.decision] ?? 3) - (DECISION_ORDER[b.decision] ?? 3),
  );
  return (
    <section aria-label="Skip and reuse decisions" className="space-y-2">
      <h4 className="text-sm font-semibold text-ink">Skip and reuse decisions</h4>
      {decisions.length === 0 ? (
        <p className="text-sm text-ink-2">
          None recorded. This does not mean that nothing was skipped.
        </p>
      ) : (
        <>
          <p className="text-xs text-muted">
            A decision is not an outcome. A model marked build may have failed or never started.
          </p>
          <ul className="divide-y divide-divider text-sm">
            {decisions.map((d, index) => (
              <li key={`${d.model_name}-${index}`} className="flex flex-wrap items-center gap-x-3 gap-y-1 py-1.5">
                <span className="font-mono text-xs text-ink">{d.model_name}</span>
                <span className="rounded-chip border border-line px-1.5 py-0.5 text-xs font-medium text-ink-2">
                  {d.decision}
                </span>
                <span className="text-xs text-muted">{REASON_WORDS[d.reason_code] ?? d.reason_code}</span>
                {d.reused_from_run_id && (
                  <span className="text-xs text-muted">
                    from <CustodyLink subject={d.reused_from_run_id} clip />
                  </span>
                )}
              </li>
            ))}
          </ul>
        </>
      )}
    </section>
  );
}
