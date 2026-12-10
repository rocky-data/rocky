import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { DagOutput } from "@rocky-types/dag";
import type { HistoryOutput } from "@rocky-types/history";
import type { ModelDetailOutput } from "@rocky-types/model_detail";
import type { ModelListOutput } from "@rocky-types/model_list";
import type { ProjectOutput } from "@rocky-types/project";
import type { ScheduleSpoolOutput } from "@rocky-types/schedule_spool";
import type { ScheduleStatusOutput } from "@rocky-types/schedule_status";
import dagFixture from "@rocky-fixtures/dag.json";
import historyFixture from "@rocky-fixtures/history.json";
import mixedDag from "../test/fixtures/dag-mixed-kinds.json";
import staleDag from "../test/fixtures/dag-stale-compile.json";
import staleModels from "../test/fixtures/model-list-stale-compile.json";
import { ApiError } from "../api";
import { NOT_RECORDED } from "../format";
import { EstateScreen, type EstateLoaders } from "./EstateScreen";
import { NOT_COMPILED } from "./ModelNode";

const capturedDag = dagFixture as unknown as DagOutput;
const capturedHistory = historyFixture as unknown as HistoryOutput;
/** The captured DAG that has a transformation node in it. See its README. */
const mixedNodes = (mixedDag as unknown as DagOutput).nodes;
/** One `rocky serve` whose DAG draws a model written after its last compile. */
const partDag = staleDag as unknown as DagOutput;
const partModels = staleModels as unknown as ModelListOutput;

const NOW = Date.parse("2026-09-05T08:00:00Z");

const project: ProjectOutput = {
  name: "playground",
  config_path: "/tmp/playground/rocky.toml",
  pipelines: [{ name: "playground", pipeline_type: "transformation" }],
  adapters: [{ name: "default", adapter_type: "duckdb" }],
  models_compiled: 2,
  diagnostics: { total: 1, warnings: 1, has_errors: false },
  last_run: {
    run_id: "run-SENTINEL",
    started_at: "2026-09-05T07:59:00Z",
    finished_at: "2026-09-05T07:59:10Z",
    status: "Success",
    models_executed: 2,
    trigger: "Manual",
  },
};

const emptySchedule: ScheduleStatusOutput = {
  counts: { config_errors: 0, enabled: 0, in_flight: 0, paused: 0, overdue: 0, scheduled: 0, throttled: 0 },
  now: "2026-09-05T08:00:00Z",
  pipelines: [],
  tick_lock: { state: "never" },
  timezone: "UTC",
};

const emptySpool: ScheduleSpoolOutput = {
  command: "state-schedule-spool",
  counts: { pending: 0, skipped: 0, corrupt: 0 },
  pending: [],
  skipped: [],
  spool_path: "/tmp/playground/.rocky/pending-demands",
  version: "0",
};

const detail = (name: string): ModelDetailOutput => ({
  name,
  file_path: `models/${name}.sql`,
  sql: `SELECT 1 AS id -- ${name}`,
  sql_bytes: 20,
  sql_truncated: false,
  has_star: false,
  columns: [{ name: "id" }],
  upstream: [],
  downstream: [],
  typed_columns: [
    { name: "id", data_type: { type: "Int64" } as never, data_type_display: "INT64", nullable: false },
  ],
});

function loaders(overrides: Partial<EstateLoaders> = {}): EstateLoaders {
  return {
    project: async () => project,
    dag: async () => capturedDag,
    models: async () => partModels,
    runs: async () => capturedHistory,
    schedule: async () => emptySchedule,
    spool: async () => emptySpool,
    detail: async (name) => detail(name),
    replayCheck: async () => {
      throw new ApiError(404, { code: "run_not_found", message: "no run" });
    },
    recipeHistory: async () => {
      throw new Error("no recipe hash, so no history read");
    },
    ...overrides,
  };
}

describe("EstateScreen", () => {
  it("renders the playground's captured DAG and its newest run", async () => {
    render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
    const list = await screen.findByRole("list", { name: "Models in the lineage" });
    const items = within(list)
      .getAllByRole("listitem")
      .map((item) => item.textContent ?? "");
    for (const node of capturedDag.nodes) {
      expect(items.some((text) => text.startsWith(`${node.label} (layer`))).toBe(true);
    }
    const runs = await screen.findByRole("table", { name: "Runs" });
    const newest = capturedHistory.runs[0];
    expect(within(runs).getAllByText("Succeeded").length).toBeGreaterThan(0);
    expect(within(runs).getAllByTitle(newest.run_id).length).toBeGreaterThan(0);
    expect(screen.getByText(`${capturedHistory.count} run(s) in the newest 50`)).toBeInTheDocument();
    expect(screen.getByText("No schedules configured")).toBeInTheDocument();
  });

  it("keeps each panel's producer route in a tooltip, not on the page", async () => {
    render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
    await screen.findByRole("list", { name: "Models in the lineage" });

    // The route answers "where does this come from" for the reader who asks,
    // and costs nothing for the reader who does not. This is the idiom the
    // governor tabs already use.
    for (const [heading, route] of [
      ["Overview", "GET /api/v1/project"],
      ["Lineage", "GET /api/v1/dag + GET /api/v1/models"],
      ["Runs", "GET /api/v1/runs"],
      ["Schedule", "GET /api/v1/schedule + GET /api/v1/schedule/spool"],
    ]) {
      const h = screen.getByRole("heading", { name: heading });
      expect(h).toHaveAttribute("title", route);
      // Navigating by heading still announces just the panel's name.
      expect(h.textContent).toBe(heading);
      // The route is not on the page as visible text. `hidden` is excluded
      // explicitly: testing-library ignores only script and style by default,
      // so the description element would otherwise match here.
      expect(screen.queryByText(route, { ignore: "[hidden], script, style" })).toBeNull();
      // ...but it is not hover-only either: a `title` is not in the tab order
      // and screen readers treat it inconsistently. The description is
      // `hidden`, so it is not announced a second time in reading order.
      const describedBy = h.getAttribute("aria-describedby");
      const description = describedBy ? document.getElementById(describedBy) : null;
      expect(description?.textContent).toBe(route);
      expect(description).toHaveAttribute("hidden");
    }
  });

  it("gives the wide tables their own scroller, so the page body does not move", async () => {
    // Measured before this: the widest cell pushed the whole page sideways at
    // 320px, taking every panel above and below it. The scroller has to be on
    // the table, not the page.
    render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
    const runs = await screen.findByRole("table", { name: "Runs" });
    expect(runs.closest(".overflow-x-auto")).not.toBeNull();
  });

  it("renders a hostile model name and SQL as text, never as markup", async () => {
    const hostile = '<img src=x onerror="alert(1)">';
    const dag: DagOutput = {
      ...capturedDag,
      nodes: [{ id: hostile, label: hostile, kind: "Model" }],
      edges: [],
      execution_layers: [[hostile]],
    };
    const { container } = render(
      <EstateScreen
        loaders={loaders({
          dag: async () => dag,
          detail: async (name) => ({ ...detail(name), sql: `SELECT '${hostile}'` }),
        })}
        refreshMs={0}
        now={NOW}
      />,
    );
    const list = await screen.findByRole("list", { name: "Models in the lineage" });
    const items = within(list)
      .getAllByRole("listitem")
      .map((item) => item.textContent ?? "");
    expect(items.some((text) => text.startsWith(hostile))).toBe(true);
    expect(container.querySelector("img")).toBeNull();
  });

  it("renders unrecorded schedule fields as the status and a config error in red text", async () => {
    const schedule: ScheduleStatusOutput = {
      ...emptySchedule,
      counts: { ...emptySchedule.counts, scheduled: 2, enabled: 1, config_errors: 1, paused: 1 },
      pipelines: [
        {
          pipeline: "core",
          enabled: true,
          paused: true,
          cron: "0 * * * *",
          next_fire_at: null,
          last_attempt_outcome: null,
          consecutive_failures: 0,
          awaiting_first_anchor: true,
          catchup: "skip",
        },
        {
          pipeline: "broken",
          enabled: false,
          paused: false,
          config_error: "cron does not parse",
          consecutive_failures: 3,
          awaiting_first_anchor: false,
          catchup: "skip",
        },
      ],
      tick_lock: { state: "free", heartbeat_age_seconds: 4 },
    };
    render(<EstateScreen loaders={loaders({ schedule: async () => schedule })} refreshMs={0} now={NOW} />);
    const table = await screen.findByRole("table", { name: "Schedules" });
    const core = within(table).getByText("core").closest("tr") as HTMLElement;
    expect(within(core).getAllByText(NOT_RECORDED)).toHaveLength(2);
    expect(within(core).getByText("0 * * * *")).toBeInTheDocument();
    expect(within(core).getByText("paused")).toBeInTheDocument();
    const broken = within(table).getByText("broken").closest("tr") as HTMLElement;
    expect(within(broken).queryByText("paused")).toBeNull();
    expect(within(table).getByText(/config error: cron does not parse/)).toBeInTheDocument();
    expect(screen.getByText("free")).toBeInTheDocument();
  });

  // #1900: the claims snapshot cannot see a demand still in the spool, so the
  // panel reads the spool too and shows what is waiting.
  it("shows the webhook triggers queued in the spool", async () => {
    const spool: ScheduleSpoolOutput = {
      ...emptySpool,
      counts: { pending: 3, skipped: 1, corrupt: 2 },
    };
    render(<EstateScreen loaders={loaders({ spool: async () => spool })} refreshMs={0} now={NOW} />);
    const group = await screen.findByRole("group", { name: "Queued webhook triggers" });
    for (const [label, value] of [
      ["queued triggers", "3"],
      ["unreadable triggers", "1"],
      ["quarantined", "2"],
    ]) {
      const card = within(group).getByText(label).closest("[data-tone]") as HTMLElement;
      expect(within(card).getByText(value)).toBeInTheDocument();
    }
  });

  // A spool the server cannot read is that error on the panel, never 0
  // waiting — the #1710/#1752/#1731 bug class. The claims still render.
  it("shows a refused spool read as the refusal, never as zero waiting", async () => {
    const refused = new ApiError(500, {
      code: "spool_unreadable",
      message: "the spool directory could not be read",
      remediation_hint: "inspect the spool directory's permissions",
    });
    render(
      <EstateScreen
        loaders={loaders({
          spool: async () => {
            throw refused;
          },
        })}
        refreshMs={0}
        now={NOW}
      />,
    );
    expect(await screen.findByText("spool_unreadable")).toBeInTheDocument();
    expect(screen.queryByRole("group", { name: "Queued webhook triggers" })).toBeNull();
    expect(screen.queryByText("queued triggers")).toBeNull();
    expect(await screen.findByText("No schedules configured")).toBeInTheDocument();
  });

  it("shows a refused producer's envelope in its own panel while the others render", async () => {
    const refused = new ApiError(503, {
      code: "engine_not_ready",
      message: "no compile yet",
      remediation_hint: "retry shortly",
    });
    render(
      <EstateScreen
        loaders={loaders({
          dag: async () => {
            throw refused;
          },
        })}
        refreshMs={0}
        now={NOW}
      />,
    );
    expect(await screen.findByText("engine_not_ready")).toBeInTheDocument();
    expect(screen.getByText("retry shortly")).toBeInTheDocument();
    expect(await screen.findByRole("table", { name: "Runs" })).toBeInTheDocument();
  });

  describe("which models open", () => {
    /** The DAG list's line for one label, once it has rendered. */
    async function lineFor(label: string): Promise<string> {
      const list = await screen.findByRole("list", { name: "Models in the lineage" });
      const line = within(list)
        .getAllByRole("listitem")
        .map((item) => item.textContent ?? "")
        .find((text) => text.startsWith(`${label} (layer`));
      if (line === undefined) throw new Error(`no line for ${label}`);
      return line;
    }

    it("marks a model the server did not compile, from the model list", async () => {
      render(
        <EstateScreen loaders={loaders({ dag: async () => partDag })} refreshMs={0} now={NOW} />,
      );
      await waitFor(async () => expect(await lineFor("weekly_revenue")).toContain(NOT_COMPILED));
      expect(await lineFor("raw_orders")).not.toContain(NOT_COMPILED);
      expect(screen.queryByText(/Could not read which models/)).toBeNull();
    });

    it("says the list was refused, and marks no model, rather than guessing", async () => {
      const refused = new ApiError(503, { code: "engine_not_ready", message: "no compile yet" });
      render(
        <EstateScreen
          loaders={loaders({
            dag: async () => partDag,
            models: async () => {
              throw refused;
            },
          })}
          refreshMs={0}
          now={NOW}
        />,
      );
      expect(
        await screen.findByText(/Could not read which models the server compiled \(refused \(503\): engine_not_ready\)/),
      ).toBeInTheDocument();
      expect(await lineFor("weekly_revenue")).not.toContain(NOT_COMPILED);
    });

    it("reads a cut list as unknown, so no real model is marked absent", async () => {
      const cut: ModelListOutput = { ...partModels, count: partModels.count + 1 };
      render(
        <EstateScreen
          loaders={loaders({ dag: async () => partDag, models: async () => cut })}
          refreshMs={0}
          now={NOW}
        />,
      );
      expect(await screen.findByText(/the list says 4 but carries 3/)).toBeInTheDocument();
      expect(await lineFor("weekly_revenue")).not.toContain(NOT_COMPILED);
    });

    describe("the recheck while a model is outside the compile", () => {
      // Fake timers, so the interval runs exactly when the test says and a
      // busy machine cannot make these pass or fail on timing.
      beforeEach(() => vi.useFakeTimers());
      afterEach(() => vi.useRealTimers());

      /** Let pending loads settle and effects run, then move the clock. */
      const advance = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms));

      /** The DAG list's line for one label, read synchronously. */
      function line(label: string): string {
        const list = screen.getByRole("list", { name: "Models in the lineage" });
        const found = within(list)
          .getAllByRole("listitem")
          .map((item) => item.textContent ?? "")
          .find((text) => text.startsWith(`${label} (layer`));
        if (found === undefined) throw new Error(`no line for ${label}`);
        return found;
      }

      const withWeekly: ModelListOutput = {
        count: partModels.count + 1,
        models: [
          ...partModels.models,
          { name: "weekly_revenue", columns: 2, has_star: false, upstream: [], downstream: [] },
        ],
      };

      it("reads the list again until the compile catches up, then stops", async () => {
        // `/dag` reads the disk now; `/models` reads the last compile, which
        // `serve --watch` replaces a moment later. The mark must not outlive it.
        let compiledYet = false;
        const models = vi.fn(async () => (compiledYet ? withWeekly : partModels));
        render(
          <EstateScreen
            loaders={loaders({ dag: async () => partDag, models })}
            refreshMs={0}
            recheckMs={5_000}
            now={NOW}
          />,
        );
        await advance(0);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);
        expect(models).toHaveBeenCalledTimes(1);

        compiledYet = true;
        await advance(5_000);
        expect(models).toHaveBeenCalledTimes(2);
        expect(line("weekly_revenue")).not.toContain(NOT_COMPILED);

        // Nothing is outside the compile now, so the rechecks stop.
        await advance(30_000);
        expect(models).toHaveBeenCalledTimes(2);
      });

      it("lets a recheck slower than the interval land, instead of dropping it", async () => {
        // A read that takes longer than `recheckMs` must still land. If the
        // next tick dropped it, every read would be dropped and the model
        // would stay marked, and blocked, although the server now serves it.
        let compiledYet = false;
        const models = vi.fn(
          () =>
            new Promise<ModelListOutput>((resolve) => {
              const answer = compiledYet ? withWeekly : partModels;
              setTimeout(() => resolve(answer), compiledYet ? 12_000 : 0);
            }),
        );
        render(
          <EstateScreen
            loaders={loaders({ dag: async () => partDag, models })}
            refreshMs={0}
            recheckMs={5_000}
            now={NOW}
          />,
        );
        await advance(0);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);

        compiledYet = true;
        await advance(5_000);
        expect(models).toHaveBeenCalledTimes(2);
        // Two more ticks pass while that read is out; neither starts another.
        await advance(10_000);
        expect(models).toHaveBeenCalledTimes(2);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);

        await advance(2_000);
        expect(line("weekly_revenue")).not.toContain(NOT_COMPILED);
      });

      it("does not read the list again when every model in the graph is compiled", async () => {
        const models = vi.fn(async () => withWeekly);
        render(
          <EstateScreen
            loaders={loaders({ dag: async () => partDag, models })}
            refreshMs={0}
            recheckMs={5_000}
            now={NOW}
          />,
        );
        await advance(0);
        expect(line("weekly_revenue")).not.toContain(NOT_COMPILED);
        await advance(30_000);
        expect(models).toHaveBeenCalledTimes(1);
      });

      const refused = () => {
        throw new ApiError(503, { code: "engine_not_ready", message: "recompiling" });
      };

      /** A models loader that gives these answers in order, then the last one forever. */
      function answering(...answers: Array<() => ModelListOutput>) {
        let next = 0;
        return vi.fn(async () => answers[Math.min(next++, answers.length - 1)]());
      }

      it("keeps reading across a refused recheck, and gates again once it reads", async () => {
        // A recompile that fails clears the server's compile, so a recheck can
        // answer `503 engine_not_ready`. The rechecks must not stop there, or a
        // model really outside the compile stays clickable onto a 404 for good.
        const models = answering(
          () => partModels,
          refused,
          () => partModels,
        );
        render(
          <EstateScreen
            loaders={loaders({ dag: async () => partDag, models })}
            refreshMs={0}
            recheckMs={5_000}
            now={NOW}
          />,
        );
        await advance(0);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);

        await advance(5_000);
        expect(models).toHaveBeenCalledTimes(2);
        // Unknown now: no stale list stands in for the compile.
        expect(line("weekly_revenue")).not.toContain(NOT_COMPILED);
        expect(screen.getByText(/Could not read which models/)).toHaveTextContent(
          "refused (503): engine_not_ready",
        );

        await advance(5_000);
        expect(models).toHaveBeenCalledTimes(3);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);
        expect(screen.queryByText(/Could not read which models/)).toBeNull();
      });

      it("keeps reading while refused, even when the last list covered every model", async () => {
        // Every drawn model was in the last list, so nothing was outside it.
        // A Refresh then reads a refused list; the model has since moved out of
        // the compile. The rechecks must still run until a list reads.
        const models = answering(
          () => withWeekly,
          refused,
          () => partModels,
        );
        render(
          <EstateScreen
            loaders={loaders({ dag: async () => partDag, models })}
            refreshMs={0}
            recheckMs={5_000}
            now={NOW}
          />,
        );
        await advance(0);
        await advance(30_000);
        expect(models).toHaveBeenCalledTimes(1);
        expect(line("weekly_revenue")).not.toContain(NOT_COMPILED);

        fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
        await advance(0);
        expect(models).toHaveBeenCalledTimes(2);

        await advance(5_000);
        expect(models).toHaveBeenCalledTimes(3);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);
      });

      it("reads the list again when a read is cut", async () => {
        // A list whose count disagrees with its entries is read as unknown,
        // so it is no more of an answer than a refusal.
        const cut: ModelListOutput = { ...partModels, count: partModels.count + 1 };
        const models = answering(() => cut, () => partModels);
        render(
          <EstateScreen
            loaders={loaders({ dag: async () => partDag, models })}
            refreshMs={0}
            recheckMs={5_000}
            now={NOW}
          />,
        );
        await advance(0);
        expect(line("weekly_revenue")).not.toContain(NOT_COMPILED);

        await advance(5_000);
        expect(models).toHaveBeenCalledTimes(2);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);
      });

      it("reads the list again when the first read is refused", async () => {
        const models = answering(refused, () => partModels);
        render(
          <EstateScreen
            loaders={loaders({ dag: async () => partDag, models })}
            refreshMs={0}
            recheckMs={5_000}
            now={NOW}
          />,
        );
        await advance(0);
        expect(line("weekly_revenue")).not.toContain(NOT_COMPILED);

        await advance(5_000);
        expect(models).toHaveBeenCalledTimes(2);
        expect(line("weekly_revenue")).toContain(NOT_COMPILED);
      });
    });

    it("reads the model list again when the DAG is refreshed", async () => {
      const models = vi.fn(async () => partModels);
      render(
        <EstateScreen loaders={loaders({ dag: async () => partDag, models })} refreshMs={0} now={NOW} />,
      );
      await waitFor(() => expect(models).toHaveBeenCalledTimes(1));
      fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
      await waitFor(() => expect(models).toHaveBeenCalledTimes(2));
    });
  });

  it("opens the model a ?model= link names, as the catalog links it", async () => {
    window.history.pushState(null, "", "/ui/estate?model=customer_orders");
    try {
      render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
      expect(await screen.findByText("SELECT 1 AS id -- customer_orders")).toBeInTheDocument();
    } finally {
      window.history.pushState(null, "", "/ui/estate");
    }
  });

  it("says so when a ?model= link names no compiled model", async () => {
    window.history.pushState(null, "", "/ui/estate?model=nope");
    try {
      render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
      expect(await screen.findByText(/No compiled model is named/)).toHaveTextContent("nope");
      // The address no longer names it.
      await waitFor(() => expect(window.location.search).toBe(""));
    } finally {
      window.history.pushState(null, "", "/ui/estate");
    }
  });

  it("follows Back and Forward: the pane shows the model the address names", async () => {
    window.history.pushState(null, "", "/ui/estate");
    try {
      render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
      await screen.findByRole("list", { name: "Models in the lineage" });
      expect(screen.queryByText("SELECT 1 AS id -- customer_orders")).toBeNull();
      act(() => {
        window.history.pushState(null, "", "/ui/estate?model=customer_orders");
        window.dispatchEvent(new PopStateEvent("popstate"));
      });
      expect(await screen.findByText("SELECT 1 AS id -- customer_orders")).toBeInTheDocument();
      act(() => {
        window.history.pushState(null, "", "/ui/estate");
        window.dispatchEvent(new PopStateEvent("popstate"));
      });
      await waitFor(() => expect(screen.queryByText("SELECT 1 AS id -- customer_orders")).toBeNull());
    } finally {
      window.history.pushState(null, "", "/ui/estate");
    }
  });

  it("takes the model out of the address when its detail is closed", async () => {
    window.history.pushState(null, "", "/ui/estate?model=customer_orders");
    try {
      render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
      await screen.findByText("SELECT 1 AS id -- customer_orders");
      const length = window.history.length;
      fireEvent.click(within(screen.getByRole("complementary")).getByRole("button", { name: "Close" }));
      await waitFor(() => expect(window.location.search).toBe(""));
      expect(window.location.pathname).toBe("/ui/estate");
      // Replaced, not pushed: Back does not reopen it.
      expect(window.history.length).toBe(length);
    } finally {
      window.history.pushState(null, "", "/ui/estate");
    }
  });

  it("opens a model's detail under the name the route can serve", async () => {
    render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
    await screen.findByRole("list", { name: "Models in the lineage" });
    // What the panel sends is covered in DagPanel.test.tsx, which renders the
    // real canvas. This covers the other half: what the pane does with the
    // name it is handed. The loader here answers only for a name the real
    // route answers for, so handing it a `kind:`-prefixed id fails the test
    // rather than passing on a fake that accepts any string.
    const model = mixedNodes.find((node) => node.kind === "transformation");
    expect(model).toBeDefined();
    const strictLoader: EstateLoaders["detail"] = async (name) => {
      const servable = mixedNodes
        .filter((node) => node.kind === "transformation")
        .map((node) => node.label);
      if (!servable.includes(name)) {
        throw new ApiError(404, { code: "model_not_found", message: name });
      }
      return detail(name);
    };
    const { getByText, getByRole } = within(
      render(<DetailHarness name={model!.label} load={strictLoader} />).container,
    );
    await waitFor(() => expect(getByRole("complementary")).toBeInTheDocument());
    expect(getByText(`SELECT 1 AS id -- ${model!.label}`)).toBeInTheDocument();
    expect(getByText("INT64")).toBeInTheDocument();
  });
});

import { ModelDetail } from "./ModelDetail";

function DetailHarness({ name, load }: { name: string; load: EstateLoaders["detail"] }) {
  return <ModelDetail name={name} load={load} onClose={() => {}} runs={{ kind: "loading" }} />;
}

describe("The Promote panel on the estate", () => {
  it("is not offered when the project does not require a branch approval, and names the key", async () => {
    render(
      <EstateScreen
        loaders={loaders({ project: async () => ({ ...project, branch_approval_required: false }) })}
        refreshMs={0}
        now={NOW}
      />,
    );
    const panel = await screen.findByRole("region", { name: "Promote branch" });
    await within(panel).findByText(/Promote branch is not offered here/);
    expect(panel.textContent).toContain("[branch.approval] required = true");
    expect(within(panel).queryByRole("button")).toBeNull();
  });

  it("says the config could not be read when the project does not say", async () => {
    render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
    const panel = await screen.findByRole("region", { name: "Promote branch" });
    await within(panel).findByText(/could not be read/);
    expect(within(panel).queryByRole("button")).toBeNull();
  });

  it("is offered when the project requires a branch approval", async () => {
    render(
      <EstateScreen
        loaders={loaders({ project: async () => ({ ...project, branch_approval_required: true }) })}
        refreshMs={0}
        now={NOW}
      />,
    );
    const panel = await screen.findByRole("region", { name: "Promote branch" });
    await waitFor(() => expect(panel.textContent).not.toContain("Loading"));
    expect(panel.textContent).not.toContain("Promote branch is not offered here");
    expect(panel.textContent).not.toContain("could not be read");
  });
});

describe("ProjectStrip", () => {
  it("renders the project's config, pipelines, adapters and newest run", async () => {
    render(<EstateScreen loaders={loaders()} refreshMs={0} now={NOW} />);
    expect(await screen.findByText("playground (transformation)")).toBeInTheDocument();
    expect(screen.getByText("default (duckdb)")).toBeInTheDocument();
    expect(screen.getByText("/tmp/playground/rocky.toml")).toBeInTheDocument();
    expect(screen.getByText("1 diagnostics, 1 warnings")).toBeInTheDocument();
    expect(screen.getByText(/Succeeded · Manual · 2 model\(s\)/)).toBeInTheDocument();
  });

  it("renders a hostile project name as text and a config error in the card", async () => {
    const hostile = '<b onmouseover="alert(1)">x</b>';
    const { container } = render(
      <EstateScreen
        loaders={loaders({
          project: async () => ({
            ...project,
            name: hostile,
            config_error: "rocky.toml: expected a table",
            pipelines: [],
            adapters: [],
          }),
        })}
        refreshMs={0}
        now={NOW}
      />,
    );
    expect(await screen.findByText(hostile)).toBeInTheDocument();
    expect(screen.getByText("rocky.toml: expected a table")).toBeInTheDocument();
    expect(container.querySelector("b")).toBeNull();
  });

  it("says that the compile failed, with its reason, instead of counting diagnostics", async () => {
    render(
      <EstateScreen
        loaders={loaders({
          project: async () => ({
            ...project,
            compile_error: "models: the link cannot be resolved",
            models_compiled: undefined,
            diagnostics: { total: 0, warnings: 0, has_errors: true },
          }),
        })}
        refreshMs={0}
        now={NOW}
      />,
    );
    expect(
      await screen.findByText("compile failed: models: the link cannot be resolved"),
    ).toBeInTheDocument();
    expect(screen.queryByText("0 diagnostics, 0 warnings, errors")).toBeNull();
  });

  it("shows the state before the first compile as pending, not as zero diagnostics", async () => {
    render(
      <EstateScreen
        loaders={loaders({
          project: async () => ({
            ...project,
            models_compiled: undefined,
            diagnostics: { total: 0, warnings: 0, has_errors: false },
          }),
        })}
        refreshMs={0}
        now={NOW}
      />,
    );
    expect(await screen.findByText("compile pending")).toBeInTheDocument();
    expect(screen.queryByText("0 diagnostics, 0 warnings")).toBeNull();
  });

  it("tones the newest run the way the runs table does", async () => {
    render(
      <EstateScreen
        loaders={loaders({
          project: async () => ({
            ...project,
            last_run: { ...project.last_run!, status: "PartialFailure" },
          }),
        })}
        refreshMs={0}
        now={NOW}
      />,
    );
    const label = await screen.findByText("newest run");
    // Amber, as in the table: a partial failure is not a failed run.
    expect(label.closest("[data-tone]")).toHaveAttribute("data-tone", "warn");
  });

  it("says when no run was recorded", async () => {
    render(
      <EstateScreen
        loaders={loaders({ project: async () => ({ ...project, last_run: undefined }) })}
        refreshMs={0}
        now={NOW}
      />,
    );
    expect(await screen.findByText("the state store holds no run yet")).toBeInTheDocument();
  });
});
