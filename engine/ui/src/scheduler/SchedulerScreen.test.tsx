import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { ScheduleSpoolOutput } from "@rocky-types/schedule_spool";
import type { SchedulePipelineStatus, ScheduleStatusOutput } from "@rocky-types/schedule_status";
import { ApiError } from "../api";
import { afterTenMinutes } from "../test/noPolling";
import { cronWords } from "./cron";
import { SchedulerScreen, type SchedulerLoaders } from "./SchedulerScreen";

function pipeline(name: string, over: Partial<SchedulePipelineStatus> = {}): SchedulePipelineStatus {
  return {
    pipeline: name,
    enabled: true,
    paused: false,
    consecutive_failures: 0,
    awaiting_first_anchor: false,
    catchup: "latest",
    ...over,
  };
}

function status(pipelines: SchedulePipelineStatus[], over: Partial<ScheduleStatusOutput> = {}): ScheduleStatusOutput {
  return {
    now: "2026-12-10T12:00:00Z",
    timezone: "UTC",
    tick_lock: { state: "free", heartbeat_age_seconds: 4 },
    counts: {
      scheduled: pipelines.length,
      enabled: pipelines.filter((p) => p.enabled).length,
      config_errors: pipelines.filter((p) => p.config_error).length,
      in_flight: 0,
      overdue: 0,
      paused: pipelines.filter((p) => p.paused).length,
      throttled: 0,
    },
    pipelines,
    ...over,
  };
}

const EMPTY_SPOOL: ScheduleSpoolOutput = {
  command: "state-schedule-spool",
  version: "1.0.0",
  counts: { pending: 0, skipped: 0, corrupt: 0 },
  pending: [],
  skipped: [],
  spool_path: "/p/.rocky/pending-demands",
};

function loaders(over: Partial<SchedulerLoaders> = {}): SchedulerLoaders {
  return { schedule: async () => status([]), spool: async () => EMPTY_SPOOL, ...over };
}

describe("cronWords", () => {
  it("words the shapes it can be sure of", () => {
    expect(cronWords("* * * * *")).toBe("every minute");
    expect(cronWords("*/15 * * * *")).toBe("every 15 minutes");
    expect(cronWords("5 * * * *")).toBe("every hour at minute 5");
    expect(cronWords("0 */6 * * *")).toBe("every 6 hours at minute 0");
    expect(cronWords("30 2 * * *")).toBe("every day at 02:30");
    expect(cronWords("0 9 * * 1-5")).toBe("Monday to Friday at 09:00");
    expect(cronWords("0 9 * * MON")).toBe("every Monday at 09:00");
    expect(cronWords("0 9 * * 7")).toBe("every Sunday at 09:00");
    expect(cronWords("0 0 1 * *")).toBe("on day 1 of each month at 00:00");
  });

  it("says nothing about a shape it cannot be sure of", () => {
    for (const cron of ["*/7 * * * *", "*/15 9 * * *", "0 9 1 * 1", "0 9 * 6 *", "0 0 9 * * *", "0,30 * * * *", "0 25 * * *"]) {
      expect(cronWords(cron), cron).toBeNull();
    }
  });
});

describe("SchedulerScreen", () => {
  it("sorts by next fire and shows cron in words and raw", async () => {
    const schedule = status([
      pipeline("later", { cron: "0 */6 * * *", next_fire_at: "2026-12-10T18:00:00Z" }),
      pipeline("triggered", { after: ["later"] }),
      pipeline("soon", { cron: "*/15 * * * *", next_fire_at: "2026-12-10T12:15:00Z" }),
    ]);
    render(<SchedulerScreen loaders={loaders({ schedule: async () => schedule })} />);
    const table = await screen.findByRole("table", { name: "Schedules" });
    const names = within(table)
      .getAllByRole("row")
      .slice(1)
      .map((row) => within(row).getAllByRole("cell")[0].textContent);
    expect(names).toEqual(["soon", "later", "triggered"]);
    expect(within(table).getByText("every 15 minutes")).toBeInTheDocument();
    expect(within(table).getByText("*/15 * * * *")).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("3 pipelines scheduled, nothing needs you.");
  });

  it("lists what to act on with the command, and counts a pause as neither", async () => {
    const schedule = status([
      pipeline("broken", { config_error: "cron does not parse" }),
      pipeline("held", { paused: true, cron: "0 * * * *", next_fire_at: "2026-12-10T11:00:00Z" }),
      pipeline("late", {
        cron: "0 * * * *",
        next_fire_at: "2026-12-10T11:00:00Z",
        delivery: {
          product: "revenue",
          output_model: "m",
          deliver_by: "0 13 * * *",
          timezone: "UTC",
          at_risk: true,
          next_due_at: "2026-12-10T13:00:00Z",
          estimate: { basis: "pipeline_run", growth: false, n: 20, state: "known", window: 20 },
        },
      }),
    ]);
    render(<SchedulerScreen loaders={loaders({ schedule: async () => schedule })} />);
    const list = await screen.findByRole("list", { name: "To act on" });
    expect(within(list).getByText("rocky validate")).toBeInTheDocument();
    expect(within(list).getByText("rocky state schedule resume held")).toBeInTheDocument();
    expect(within(list).getByText(/delivery of revenue is at risk/)).toBeInTheDocument();
    expect(within(list).getByText(/late: overdue/)).toBeInTheDocument();
    // A paused slot in the past is held, not overdue.
    expect(within(list).queryByText(/held: overdue/)).toBeNull();
    expect(screen.getByRole("status")).toHaveTextContent("3 things need you.");
    const table = screen.getByRole("table", { name: "Schedules" });
    expect(within(table).getByText("at risk")).toBeInTheDocument();
  });

  it("lists planned fires and why a pipeline has none", async () => {
    const fires = Array.from({ length: 8 }, (_, i) => `2026-12-10T${13 + i}:00:00Z`);
    const schedule = status([
      pipeline("hourly", { cron: "0 * * * *", next_fire_at: fires[0], planned_fires: fires }),
      pipeline("held", { paused: true, cron: "0 * * * *" }),
    ]);
    render(<SchedulerScreen loaders={loaders({ schedule: async () => schedule })} />);
    const list = await screen.findByRole("list", { name: "Planned fires" });
    expect(list).toHaveTextContent("8 fires:");
    expect(list).toHaveTextContent("and 2 more");
    expect(list).toHaveTextContent("None: paused.");
  });

  it("shows pending, skipped and corrupt triggers, and renders a token as text", async () => {
    const spool: ScheduleSpoolOutput = {
      ...EMPTY_SPOOL,
      counts: { pending: 1, skipped: 1, corrupt: 2 },
      pending: [
        {
          pipeline: "core",
          token: "<img src=x onerror=alert(1)>",
          kind: "id",
          body_hash: "h",
          demand_uid: "u",
          received_at: "2026-12-10T11:00:00Z",
        },
      ],
      skipped: [{ file: "a.json", reason: "malformed", detail: "bad JSON" }],
    };
    const { container } = render(<SchedulerScreen loaders={loaders({ spool: async () => spool })} />);
    expect(await screen.findByRole("table", { name: "Pending triggers" })).toHaveTextContent("<img src=x");
    expect(container.querySelector("img")).toBeNull();
    expect(screen.getByRole("table", { name: "Skipped triggers" })).toHaveTextContent("malformed");
    expect(screen.getByRole("status")).toHaveTextContent("2 things need you.");
  });

  it("never counts a spool it could not read, and does not call it fine", async () => {
    const refused = new ApiError(500, { code: "spool_unreadable", message: "no" });
    render(
      <SchedulerScreen
        loaders={loaders({
          schedule: async () => status([pipeline("core")]),
          spool: async () => {
            throw refused;
          },
        })}
      />,
    );
    expect(await screen.findByText("spool_unreadable")).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("were not read");
    expect(screen.getByRole("status")).toHaveAttribute("data-tone", "none");
    expect(screen.queryByRole("group", { name: "Webhook trigger counts" })).toBeNull();
  });

  it("shows a refused schedule read as the refusal, with no tiles", async () => {
    const refused = new ApiError(503, { code: "engine_not_ready", message: "no" });
    render(
      <SchedulerScreen
        loaders={loaders({
          schedule: async () => {
            throw refused;
          },
        })}
      />,
    );
    expect(await screen.findByText("engine_not_ready")).toBeInTheDocument();
    expect(screen.queryByRole("group", { name: "Scheduler status" })).toBeNull();
    expect(screen.queryByRole("status")).toBeNull();
  });

  it("reads once, and again on Refresh only", async () => {
    let reads = 0;
    const counting = loaders({
      schedule: async () => {
        reads += 1;
        return status([]);
      },
    });
    await afterTenMinutes(() => {
      render(<SchedulerScreen loaders={counting} />);
    });
    expect(reads).toBe(1);
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    expect(await screen.findByText("No schedules configured")).toBeInTheDocument();
    expect(reads).toBe(2);
  });
});
