import { ArrowPathIcon } from "@heroicons/react/20/solid";
import type { ReactNode } from "react";
import type { ScheduleSpoolOutput } from "@rocky-types/schedule_spool";
import type { SchedulePipelineStatus, ScheduleStatusOutput } from "@rocky-types/schedule_status";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { EmptyState, Missing, READ_BUTTON, ScreenHeader } from "../components";
import { DATA_TABLE, NotRead, Section, Stat, StatusSentence, TONE_PILL, plural, type DataTone } from "../data/shared";
import { useResource, type Resource } from "../estate/useResource";
import { formatDuration, formatInstant } from "../format";
import { cronWords } from "./cron";
import { byNextFire, isOverdue, itemsToActOn, pipelineStatus, type Item } from "./model";

export interface SchedulerLoaders {
  schedule: () => Promise<ScheduleStatusOutput>;
  spool: () => Promise<ScheduleSpoolOutput>;
}

export const defaultSchedulerLoaders: SchedulerLoaders = {
  schedule: () => apiGet<ScheduleStatusOutput>("schedule"),
  spool: () => apiGet<ScheduleSpoolOutput>("schedule/spool"),
};

/** The engine lists at most this many planned fires per pipeline. */
const FIRES_CAP = 1440;
/** How many planned fires a row lists before it only counts the rest. */
const FIRES_SHOWN = 6;

/**
 * The scheduler: `GET /api/v1/schedule` and `GET /api/v1/schedule/spool`,
 * read once when the screen opens and again on Refresh. There is no route
 * that writes a schedule, so every action is a command to run.
 */
export function SchedulerScreen({ loaders = defaultSchedulerLoaders }: { loaders?: SchedulerLoaders }) {
  const schedule = useResource(loaders.schedule, [loaders]);
  const spool = useResource(loaders.spool, [loaders]);
  const refresh = () => {
    schedule.reload();
    spool.reload();
  };
  const status = schedule.kind === "ready" ? schedule.value : null;
  const queue = spool.kind === "ready" ? spool.value : null;
  const items = itemsToActOn(status, queue);
  return (
    <div className="space-y-6">
      <ScreenHeader title="Scheduler" detail="What runs on its own, and what needs you.">
        <span className="inline-flex h-9 items-center rounded-full border border-line px-3 text-xs font-medium text-ink-2">
          Experimental
        </span>
        <button type="button" onClick={refresh} className={READ_BUTTON}>
          <ArrowPathIcon aria-hidden="true" className="size-4" />
          Refresh
        </button>
      </ScreenHeader>

      {status !== null && <Sentence status={status} items={items} spool={spool} />}
      {schedule.kind === "loading" && <p className="text-sm text-muted">Loading the schedules…</p>}
      {(schedule.kind === "refused" || schedule.kind === "unreachable") && (
        <NotRead resource={schedule} what="the schedules" />
      )}

      {items.length > 0 && <ToActOn items={items} />}

      {status !== null && <Tiles status={status} />}
      {status !== null && <Pipelines status={status} />}
      {status !== null && <NextDay status={status} />}
      <Triggers spool={spool} />

      <div className="max-w-xl space-y-1">
        <p className="text-xs text-muted">What the scheduler would start now, without starting it:</p>
        <CommandBlock command="rocky tick --dry-run" />
      </div>
    </div>
  );
}

/** The one-line verdict, first on the page. */
function Sentence({
  status,
  items,
  spool,
}: {
  status: ScheduleStatusOutput;
  items: Item[];
  spool: Resource<ScheduleSpoolOutput>;
}) {
  const counted = items.filter((item) => item.tone !== "none").length;
  const unread = spool.kind === "refused" || spool.kind === "unreachable";
  const scheduled = status.counts.scheduled;
  let tone: DataTone = items.some((i) => i.tone === "fail") ? "fail" : counted > 0 ? "warn" : "ok";
  let words: string;
  if (counted > 0) {
    words = `${plural(counted, "thing needs", "things need")} you.`;
  } else if (scheduled === 0) {
    tone = "none";
    words = "No pipeline declares a [schedule].";
  } else {
    words = `${plural(scheduled, "pipeline", "pipelines")} scheduled, nothing needs you.`;
  }
  if (unread && tone === "ok") tone = "none";
  return (
    <StatusSentence tone={tone}>
      <strong className="font-semibold">{words}</strong>
      {unread && " The webhook triggers were not read, so this does not cover them."}{" "}
      Read {formatInstant(status.now)}.
    </StatusSentence>
  );
}

function ToActOn({ items }: { items: Item[] }) {
  return (
    <Section label="To act on">
      <ul aria-label="To act on" className="r-card">
        {items.map((item) => (
          <li key={item.key} data-tone={item.tone} className="r-row">
            <div className="min-w-0 flex-1">
              <p className="text-sm font-medium break-words text-ink">
                <span className={`mr-2 rounded-chip px-2 py-0.5 text-xs ${TONE_PILL[item.tone]}`}>
                  {item.tone === "fail" ? "Failing" : item.tone === "warn" ? "Check" : "Note"}
                </span>
                {item.title}
              </p>
              <p className="mt-1 text-sm break-words text-ink-2">{item.detail}</p>
            </div>
            {item.command && (
              <div className="w-full max-w-sm">
                <CommandBlock command={item.command} />
              </div>
            )}
          </li>
        ))}
      </ul>
    </Section>
  );
}

function Tiles({ status }: { status: ScheduleStatusOutput }) {
  const { counts, tick_lock } = status;
  const heartbeat = tick_lock.heartbeat_age_seconds;
  return (
    <div className="grid gap-3 sm:grid-cols-3 lg:grid-cols-6" role="group" aria-label="Scheduler status">
      <Stat
        label="Enabled"
        value={counts.enabled}
        sub={`of ${counts.scheduled} scheduled · ${counts.paused} paused`}
      />
      <Stat label="Running" value={counts.in_flight} />
      <Stat label="Overdue" value={counts.overdue} tone={counts.overdue > 0 ? "warn" : "none"} />
      <Stat label="Throttled" value={counts.throttled} tone={counts.throttled > 0 ? "warn" : "none"} />
      <Stat label="Config errors" value={counts.config_errors} tone={counts.config_errors > 0 ? "fail" : "none"} />
      <Stat
        label="Scheduler lock"
        value={tick_lock.state}
        tone={tick_lock.state === "wedged" ? "fail" : "none"}
        sub={
          heartbeat == null ? (
            <>
              heartbeat <Missing reason="the engine read no heartbeat for the lock" />
            </>
          ) : (
            `heartbeat ${formatDuration(heartbeat * 1000)} ago`
          )
        }
      />
    </div>
  );
}

const COLUMNS = ["Pipeline", "Status", "Cron", "Next fire", "Last attempt", "Failures in a row", "Delivery deadline"];

function Pipelines({ status }: { status: ScheduleStatusOutput }) {
  const now = Date.parse(status.now);
  if (status.pipelines.length === 0) {
    return (
      <EmptyState
        title="No schedules configured"
        detail="No pipeline declares a [schedule], so the scheduler has nothing to evaluate."
      />
    );
  }
  return (
    <Section label="Pipelines" detail={`Sorted by next fire. Cron is evaluated in ${status.timezone}.`}>
      <div className={DATA_TABLE.scroller} tabIndex={0} role="group" aria-label="Schedules, scrollable">
        <table className={DATA_TABLE.table} aria-label="Schedules">
          <thead className={DATA_TABLE.head}>
            <tr>
              {COLUMNS.map((c) => (
                <th key={c} scope="col" className={DATA_TABLE.th}>
                  {c}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {[...status.pipelines].sort(byNextFire).map((pipeline) => (
              <Row key={pipeline.pipeline} pipeline={pipeline} now={now} />
            ))}
          </tbody>
        </table>
      </div>
    </Section>
  );
}

/** Why a pipeline has no time to fire next. */
function noNextFire(pipeline: SchedulePipelineStatus): string {
  if (pipeline.config_error) return "the schedule does not resolve";
  if (!pipeline.cron) return "no cron: it runs on an upstream pipeline or on stale data";
  if (!pipeline.enabled) return "the schedule is disabled";
  if (pipeline.awaiting_first_anchor) return "no tick has recorded a starting point yet";
  return "the cron has no next occurrence";
}

function Row({ pipeline, now }: { pipeline: SchedulePipelineStatus; now: number }) {
  const { tone, words } = pipelineStatus(pipeline, now);
  const cron = pipeline.cron;
  const wordsForCron = cron ? cronWords(cron) : null;
  const delivery = pipeline.delivery;
  const due = delivery?.next_due_at;
  return (
    <tr className={DATA_TABLE.row}>
      <td className={`${DATA_TABLE.td} font-mono`}>{pipeline.pipeline}</td>
      <td className={DATA_TABLE.td}>
        <span className={`rounded-chip px-2 py-0.5 text-xs font-medium ${TONE_PILL[tone]}`}>{words}</span>
      </td>
      <td className={DATA_TABLE.td}>
        {cron ? (
          <>
            <div>{wordsForCron ?? <Missing reason="this expression has no plain wording here" />}</div>
            <code className="font-mono text-xs text-muted">{cron}</code>
          </>
        ) : (
          <Missing reason="the pipeline declares no cron" />
        )}
      </td>
      <td className={DATA_TABLE.td}>
        {pipeline.next_fire_at ? (
          <span className={isOverdue(pipeline, now) ? "text-warn-ink" : undefined}>
            {formatInstant(pipeline.next_fire_at)}
          </span>
        ) : (
          <Missing reason={noNextFire(pipeline)} />
        )}
      </td>
      <td className={DATA_TABLE.td}>
        {pipeline.last_attempt_at ? (
          <>
            <div>{formatInstant(pipeline.last_attempt_at, now)}</div>
            <div className="text-xs text-muted">{pipeline.last_attempt_outcome ?? "no outcome recorded yet"}</div>
          </>
        ) : (
          <Missing reason="no attempt is recorded" />
        )}
      </td>
      <td className={`${DATA_TABLE.td} tabular-nums ${pipeline.consecutive_failures > 0 ? "text-warn-ink" : ""}`}>
        {pipeline.consecutive_failures}
      </td>
      <td className={DATA_TABLE.td}>
        {!delivery ? (
          <Missing reason="no product deadline is known for this pipeline" />
        ) : (
          <>
            <div>{due ? formatInstant(due) : <Missing reason="the next deadline is not known" />}</div>
            <div className="text-xs">
              <span className="text-muted">{delivery.product} · </span>
              {delivery.at_risk === true ? (
                <span className={`rounded-chip px-1.5 ${TONE_PILL.warn}`}>at risk</span>
              ) : delivery.at_risk === false ? (
                <span className="text-muted">not at risk</span>
              ) : (
                <span className="text-muted">risk unknown: too few runs</span>
              )}
            </div>
          </>
        )}
      </td>
    </tr>
  );
}

/** Why a pipeline lists no planned fire. */
function noPlannedFires(pipeline: SchedulePipelineStatus): string {
  if (pipeline.paused) return "paused";
  if (pipeline.next_fire_at == null) return noNextFire(pipeline);
  if (!pipeline.enabled) return "the schedule is disabled";
  return "no cron slot in the next 24 hours";
}

function NextDay({ status }: { status: ScheduleStatusOutput }) {
  if (status.pipelines.length === 0) return null;
  return (
    <Section
      label="Next 24 hours"
      detail="Cron slots after the time above. A slot that is already due is not listed."
    >
      <ul aria-label="Planned fires" className="r-card">
        {[...status.pipelines].sort(byNextFire).map((pipeline) => {
          const fires = pipeline.planned_fires ?? [];
          return (
            <li key={pipeline.pipeline} className="r-row">
              <span className="w-48 shrink-0 font-mono text-sm break-all text-ink">{pipeline.pipeline}</span>
              {fires.length === 0 ? (
                <span className="text-sm text-muted">None: {noPlannedFires(pipeline)}.</span>
              ) : (
                <span className="min-w-0 flex-1 text-sm text-ink-2">
                  {plural(fires.length, "fire", "fires")}:{" "}
                  {fires.slice(0, FIRES_SHOWN).map((at) => formatInstant(at)).join(", ")}
                  {fires.length > FIRES_SHOWN && `, and ${fires.length - FIRES_SHOWN} more`}
                  {fires.length >= FIRES_CAP && " (the list stops here, before 24 hours may be over)"}
                </span>
              )}
            </li>
          );
        })}
      </ul>
    </Section>
  );
}

function Triggers({ spool }: { spool: Resource<ScheduleSpoolOutput> }) {
  let body: ReactNode;
  if (spool.kind === "loading") {
    body = <p className="text-sm text-muted">Loading the webhook triggers…</p>;
  } else if (spool.kind !== "ready") {
    body = <NotRead resource={spool} what="the webhook triggers" />;
  } else {
    body = <Spool spool={spool.value} />;
  }
  return (
    <Section label="Webhook triggers" detail="Calls the webhook accepted that no tick has picked up yet.">
      {body}
    </Section>
  );
}

function SpoolTable({ label, columns, rows }: { label: string; columns: string[]; rows: ReactNode[][] }) {
  return (
    <div className={DATA_TABLE.scroller} tabIndex={0} role="group" aria-label={`${label}, scrollable`}>
      <table className={DATA_TABLE.table} aria-label={label}>
        <thead className={DATA_TABLE.head}>
          <tr>
            {columns.map((c) => (
              <th key={c} scope="col" className={DATA_TABLE.th}>
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((cells, i) => (
            <tr key={i} className={DATA_TABLE.row}>
              {cells.map((cell, j) => (
                <td key={j} className={`${DATA_TABLE.td} break-all`}>
                  {cell}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** Every value here can be caller-supplied text; React renders it as text. */
function Spool({ spool }: { spool: ScheduleSpoolOutput }) {
  const { counts } = spool;
  return (
    <div className="space-y-3">
      <div className="grid gap-3 sm:grid-cols-3" role="group" aria-label="Webhook trigger counts">
        <Stat label="Pending" value={counts.pending} />
        <Stat label="Skipped" value={counts.skipped} tone={counts.skipped > 0 ? "warn" : "none"} sub="could not be read" />
        <Stat label="Corrupt" value={counts.corrupt} tone={counts.corrupt > 0 ? "warn" : "none"} sub="set aside, never ran" />
      </div>
      {spool.pending.length > 0 && (
        <SpoolTable
          label="Pending triggers"
          columns={["Pipeline", "Received", "Dedup by", "Token"]}
          rows={spool.pending.map((entry) => [
            <span key="p" className="font-mono">{entry.pipeline}</span>,
            formatInstant(entry.received_at),
            entry.kind,
            <code key="t" className="font-mono text-xs">{entry.token}</code>,
          ])}
        />
      )}
      {spool.skipped.length > 0 && (
        <SpoolTable
          label="Skipped triggers"
          columns={["File", "Reason", "Detail"]}
          rows={spool.skipped.map((entry) => [
            <code key="f" className="font-mono text-xs">{entry.file}</code>,
            entry.reason,
            entry.detail,
          ])}
        />
      )}
      <CommandBlock command="rocky state schedule spool" />
    </div>
  );
}
