/**
 * What the Scheduler screen reads out of `GET /api/v1/schedule` and
 * `/schedule/spool`. Every verdict here repeats a field the engine wrote;
 * "overdue" repeats the test behind `counts.overdue` (a missed slot on a
 * pipeline that is not paused).
 */
import type { SchedulePipelineStatus, ScheduleStatusOutput } from "@rocky-types/schedule_status";
import type { ScheduleSpoolOutput } from "@rocky-types/schedule_spool";
import type { DataTone } from "../data/shared";
import { shellQuote } from "../data/RunsScreen";
import { formatInstant } from "../format";

export function isOverdue(pipeline: SchedulePipelineStatus, now: number): boolean {
  const next = pipeline.next_fire_at;
  return !pipeline.paused && next != null && Date.parse(next) < now;
}

export function isRunning(pipeline: SchedulePipelineStatus): boolean {
  return (pipeline.claims ?? []).some((claim) => claim.state === "submitted");
}

/** The one word, and tone, a pipeline's row carries. The first that applies. */
export function pipelineStatus(pipeline: SchedulePipelineStatus, now: number): { tone: DataTone; words: string } {
  if (pipeline.config_error) return { tone: "fail", words: "Config error" };
  if (pipeline.paused) return { tone: "none", words: "Paused" };
  if (!pipeline.enabled) return { tone: "none", words: "Disabled" };
  if (isRunning(pipeline)) return { tone: "none", words: "Running" };
  if (isOverdue(pipeline, now)) return { tone: "warn", words: "Overdue" };
  if (pipeline.throttle) return { tone: "warn", words: "Throttled" };
  if (pipeline.consecutive_failures > 0) return { tone: "warn", words: "Failing" };
  return { tone: "ok", words: "Scheduled" };
}

/** Next fire first; a pipeline with none comes last, then by name. */
export function byNextFire(a: SchedulePipelineStatus, b: SchedulePipelineStatus): number {
  const at = (p: SchedulePipelineStatus) => (p.next_fire_at ? Date.parse(p.next_fire_at) : Number.POSITIVE_INFINITY);
  const left = at(a);
  const right = at(b);
  if (left !== right) return left < right ? -1 : 1;
  return a.pipeline.localeCompare(b.pipeline);
}

export interface Item {
  key: string;
  /** `none` is a fact to know about, such as a pause: it is not counted. */
  tone: DataTone;
  title: string;
  detail: string;
  command?: string;
}

function pipelineItems(pipeline: SchedulePipelineStatus, now: number): Item[] {
  const name = pipeline.pipeline;
  const items: Item[] = [];
  const add = (kind: string, tone: DataTone, title: string, detail: string, command?: string) =>
    items.push({ key: `${kind}:${name}`, tone, title: `${name}: ${title}`, detail, command });

  if (pipeline.config_error) {
    add("config", "fail", "the schedule does not resolve", pipeline.config_error, "rocky validate");
  }
  if (pipeline.paused) {
    add(
      "paused",
      "none",
      "paused",
      "It does not run until it is resumed.",
      `rocky state schedule resume ${shellQuote(name)}`,
    );
  }
  if (isOverdue(pipeline, now)) {
    add(
      "overdue",
      "warn",
      "overdue",
      `A cron slot was due at ${formatInstant(pipeline.next_fire_at)} and has not run.`,
      "rocky tick --dry-run",
    );
  }
  if (pipeline.consecutive_failures > 0) {
    add(
      "failures",
      "warn",
      `${pipeline.consecutive_failures} ${pipeline.consecutive_failures === 1 ? "failure" : "failures"} in a row`,
      pipeline.throttle
        ? `Held by ${pipeline.throttle.kind} until ${formatInstant(pipeline.throttle.resume_at)}.`
        : "The latest attempts did not succeed.",
      "rocky history",
    );
  }
  if (pipeline.delivery?.at_risk) {
    const { product, next_due_at } = pipeline.delivery;
    add(
      "delivery",
      "warn",
      `delivery of ${product} is at risk`,
      `The usual run time is longer than the time left before ${formatInstant(next_due_at)}.`,
      `rocky product status ${shellQuote(product)}`,
    );
  }
  if (pipeline.latest_start?.warning) {
    add("latest-start", "warn", "may miss a deadline", pipeline.latest_start.warning);
  }
  return items;
}

/** Everything to act on, worst first. A spool that was not read adds nothing. */
export function itemsToActOn(
  status: ScheduleStatusOutput | null,
  spool: ScheduleSpoolOutput | null,
): Item[] {
  const items: Item[] = [];
  if (status !== null) {
    const now = Date.parse(status.now);
    if (status.tick_lock.state === "wedged") {
      items.push({
        key: "lock",
        tone: "fail",
        title: "The scheduler lock is wedged",
        detail: "Its holder has stopped sending a heartbeat.",
        command: "rocky doctor",
      });
    }
    for (const pipeline of status.pipelines) items.push(...pipelineItems(pipeline, now));
  }
  if (spool !== null) {
    if (spool.counts.skipped > 0) {
      items.push({
        key: "skipped",
        tone: "warn",
        title: `${spool.counts.skipped} webhook ${spool.counts.skipped === 1 ? "trigger" : "triggers"} could not be read`,
        detail: "The reasons are under Webhook triggers below.",
        command: "rocky state schedule spool",
      });
    }
    if (spool.counts.corrupt > 0) {
      items.push({
        key: "corrupt",
        tone: "warn",
        title: `${spool.counts.corrupt} webhook ${spool.counts.corrupt === 1 ? "trigger was" : "triggers were"} set aside as corrupt`,
        detail: "These triggers were accepted and never ran.",
        command: "rocky state schedule spool",
      });
    }
  }
  const rank: Record<DataTone, number> = { fail: 0, warn: 1, ok: 2, none: 3 };
  return items.sort((a, b) => rank[a.tone] - rank[b.tone]);
}
