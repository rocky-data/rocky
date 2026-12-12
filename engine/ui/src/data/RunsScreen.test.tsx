import { fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { HistoryOutput } from "@rocky-types/history";
import { ApiError } from "../api";
import { afterTenMinutes } from "../test/noPolling";
import { run } from "../test/runs";
import { RunsScreen, rerunCommand, scopeTag, shellQuote } from "./RunsScreen";

const NOW = Date.parse("2026-11-25T23:00:00Z");

const HISTORY: HistoryOutput = {
  command: "history",
  version: "1.0.0",
  count: 3,
  runs: [
    run({
      run_id: "run-20261125-220222-352",
      started_at: "2026-11-25T22:02:22Z",
      status: "PartialFailure",
      models_executed: 3,
      models: [
        { model_name: "orders", status: "success", duration_ms: 10, rows_affected: 5 },
        { model_name: "products", status: "failed", duration_ms: 3, rows_affected: null },
        { model_name: "customers", status: "success", duration_ms: 12, rows_affected: 7 },
      ],
    }),
    run({
      run_id: "run-20261125-220221-101",
      started_at: "2026-11-25T22:02:21Z",
      pipeline: "reporting",
      trigger: "Schedule",
      run_scope: "branch",
      rocky_branch: "feat",
      models_executed: 5,
      duration_ms: 192,
    }),
    run({
      run_id: "run-20261125-220209-781",
      started_at: "2026-11-25T22:02:09Z",
      pipeline: null,
      status: "Failure",
      models_executed: 1,
      models: [{ model_name: "fct", status: "failed", duration_ms: 1 }],
    }),
  ],
};

function card(label: string): HTMLElement {
  return screen.getByText(label, { selector: "div" }).parentElement as HTMLElement;
}

afterEach(() => vi.restoreAllMocks());

describe("RunsScreen", () => {
  it("maps each run into the table, newest first", async () => {
    render(<RunsScreen load={async () => HISTORY} now={NOW} />);
    const table = await screen.findByRole("table", { name: "Runs" });
    const rows = within(table).getAllByRole("row").slice(1);
    const cells = rows.map((row) => within(row).getAllByRole("cell").map((c) => c.textContent));
    expect([cells[0][0], ...cells[0].slice(2, 5)]).toEqual(["Partly failed", "Manual", "3 · 1 not ok", "82ms"]);
    expect(cells[0][1]).toMatch(/^ingest/);
    expect(within(rows[0]).getByRole("button", { name: "Open run run-20261125-220222-352" })).toBeInTheDocument();
    expect(cells[1][0]).toBe("Succeeded");
    expect(cells[1][1]).toContain("branch feat");
    expect(cells[2][0]).toBe("Failed");
    // A run with no pipeline is a grey dash with its reason, not an empty cell.
    expect(within(rows[2]).getByRole("img", { name: /no pipeline/ })).toBeInTheDocument();
  });

  it("names the window in the sentence and on every count", async () => {
    render(<RunsScreen load={async () => HISTORY} now={NOW} />);
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Of the last 3 runs (all that are recorded): 1 succeeded, 1 partly failed, 1 failed.",
    );
    for (const label of ["Succeeded", "Partly failed", "Failed"]) {
      expect(within(card(label)).getByText("of the last 3 runs (all that are recorded)")).toBeInTheDocument();
    }
    expect(within(card("Shadow or branch")).getByText("1")).toBeInTheDocument();
    expect(screen.getByText(/The newest 50 runs/)).toBeInTheDocument();
  });

  it("says the last 50, not all of history, when the route's cap is reached", async () => {
    const full: HistoryOutput = {
      ...HISTORY,
      count: 50,
      runs: Array.from({ length: 50 }, (_, i) =>
        run({ run_id: `run-${String(i).padStart(2, "0")}`, started_at: `2026-11-25T21:${String(i).padStart(2, "0")}:00Z` }),
      ),
    };
    render(<RunsScreen load={async () => full} now={NOW} />);
    expect(await screen.findByRole("status")).toHaveTextContent("Of the last 50 runs: 50 succeeded");
    expect(screen.getByRole("status")).not.toHaveTextContent("all that are recorded");
    expect(within(card("Succeeded")).getByText("of the last 50 runs")).toBeInTheDocument();
  });

  it("opens a run's panel with failed models first, its trace link and its command", async () => {
    render(<RunsScreen load={async () => HISTORY} now={NOW} />);
    await screen.findByRole("table", { name: "Runs" });
    fireEvent.click(screen.getByRole("button", { name: "Open run run-20261125-220222-352" }));
    const panel = screen.getByRole("complementary", { name: "Run details" });
    const models = within(within(panel).getByRole("region", { name: "Models of this run" })).getAllByRole("listitem");
    expect(models.map((li) => li.textContent?.split(/failed|success/)[0])).toEqual(["products", "orders", "customers"]);
    expect(within(panel).getByText("Models · 2 ok, 1 not ok")).toBeInTheDocument();
    expect(within(panel).getByRole("link", { name: "run-20261125-220222-352" })).toHaveAttribute(
      "href",
      "/ui/governor/custody/run-20261125-220222-352",
    );
    expect(within(panel).getByText("rocky run --pipeline ingest")).toBeInTheDocument();
    // A missing row count is a dash with its reason.
    expect(within(panel).getByRole("img", { name: /no row count/ })).toBeInTheDocument();
  });

  it("shows a run's skip and reuse decisions, an unknown code as it is", async () => {
    const output: HistoryOutput = {
      ...HISTORY,
      runs: [
        run({
          run_id: "run-d",
          model_decisions: [
            { model_name: "built", decision: "build", reason_code: "logic_changed" },
            { model_name: "kept", decision: "skip", reason_code: "skipped_unchanged" },
            { model_name: "pointed", decision: "reused", reason_code: "a_later_code", reused_from_run_id: "run-0" },
          ],
        }),
      ],
    };
    render(<RunsScreen load={async () => output} now={NOW} />);
    fireEvent.click(await screen.findByRole("button", { name: "Open run run-d" }));
    const section = screen.getByRole("region", { name: "Skip and reuse decisions" });
    expect(section).toHaveTextContent("A decision is not an outcome.");
    const items = within(section).getAllByRole("listitem");
    expect(items.map((li) => li.textContent)).toEqual([
      "keptskiplogic and upstream data unchanged since the last build",
      expect.stringContaining("pointedreuseda_later_code"),
      "builtbuildits logic changed",
    ]);
    expect(within(items[1]).getByRole("link", { name: "run-0" })).toHaveAttribute("href", "/ui/governor/custody/run-0");
  });

  it("says no decision was recorded, never that nothing was skipped", async () => {
    render(<RunsScreen load={async () => HISTORY} now={NOW} />);
    await screen.findByRole("table", { name: "Runs" });
    fireEvent.click(screen.getByRole("button", { name: "Open run run-20261125-220222-352" }));
    expect(screen.getByRole("region", { name: "Skip and reuse decisions" })).toHaveTextContent("None recorded.");
  });

  it("offers no command for a run that recorded no pipeline", async () => {
    render(<RunsScreen load={async () => HISTORY} now={NOW} />);
    await screen.findByRole("table", { name: "Runs" });
    fireEvent.click(screen.getByRole("button", { name: "Open run run-20261125-220209-781" }));
    const panel = screen.getByRole("complementary", { name: "Run details" });
    expect(within(panel).queryByText(/^rocky run/)).toBeNull();
    expect(within(panel).getByRole("img", { name: /command that started it is not known/ })).toBeInTheDocument();
  });

  it.each([
    ["shadow", /shadow schema or suffix/],
    ["unrecorded", /no scope/],
  ] as const)("shows a %s run's command as a dash with its reason", async (scope, reason) => {
    const output: HistoryOutput = { ...HISTORY, runs: [run({ run_id: "run-s", run_scope: scope })] };
    render(<RunsScreen load={async () => output} now={NOW} />);
    fireEvent.click(await screen.findByRole("button", { name: "Open run run-s" }));
    const panel = screen.getByRole("complementary", { name: "Run details" });
    expect(within(panel).queryByText(/^rocky run/)).toBeNull();
    expect(within(panel).getByRole("img", { name: reason })).toBeInTheDocument();
  });

  it("says the counts take in every scope, and tags each run that needs a look with its own", async () => {
    const output: HistoryOutput = {
      ...HISTORY,
      runs: [...HISTORY.runs, run({ run_id: "run-sh", status: "Failure", run_scope: "shadow", started_at: "2026-11-25T22:01:00Z" })],
    };
    render(<RunsScreen load={async () => output} now={NOW} />);
    expect(await screen.findByRole("status")).toHaveTextContent("The counts include every scope: production, shadow and branch runs.");
    const look = within(screen.getByRole("region", { name: "Needs a look" })).getAllByRole("listitem");
    expect(look).toHaveLength(3);
    expect(look[2]).toHaveTextContent("shadow");
    expect(look[0]).not.toHaveTextContent("shadow");
  });

  it("is green only when some run succeeded", async () => {
    const skipped: HistoryOutput = { ...HISTORY, runs: [run({ run_id: "run-k", status: "SkippedIdempotent" })] };
    render(<RunsScreen load={async () => skipped} now={NOW} />);
    expect(await screen.findByRole("status")).toHaveAttribute("data-tone", "none");
  });

  it("reads /runs over the real loader with no warehouse consent header", async () => {
    const calls: { url: string; headers: Record<string, string> }[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init: RequestInit) => {
        calls.push({ url, headers: init.headers as Record<string, string> });
        return new Response(JSON.stringify(HISTORY), { status: 200 });
      }),
    );
    try {
      render(<RunsScreen now={NOW} />);
      await screen.findByRole("table", { name: "Runs" });
      expect(calls.map((c) => c.url)).toEqual(["/api/v1/runs"]);
      expect(Object.keys(calls[0].headers).map((h) => h.toLowerCase())).not.toContain("x-rocky-allow-warehouse");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("draws no Run or Re-run button: this screen writes nothing", async () => {
    render(<RunsScreen load={async () => HISTORY} now={NOW} />);
    await screen.findByRole("table", { name: "Runs" });
    fireEvent.click(screen.getByRole("button", { name: "Open run run-20261125-220222-352" }));
    expect(screen.queryByRole("button", { name: /re-?run|run pipeline/i })).toBeNull();
  });

  it("shows a refused read as the refusal, never as zero runs", async () => {
    render(
      <RunsScreen
        load={async () => {
          throw new ApiError(503, { code: "engine_busy", message: "state store busy" });
        }}
      />,
    );
    expect(await screen.findByRole("alert")).toHaveTextContent("503 engine_busy");
    expect(screen.queryByText("Succeeded")).toBeNull();
    expect(screen.queryByText("0")).toBeNull();
    expect(screen.queryByText("No runs recorded")).toBeNull();
  });

  it("says the list is incomplete when runs started without a record", async () => {
    const output: HistoryOutput = {
      ...HISTORY,
      unrecorded_runs: [{ run_id: "run-crashed", started_at: "2026-11-25T22:03:00Z", evidence: "run_started", superseded: false }],
    };
    render(<RunsScreen load={async () => output} now={NOW} />);
    expect(await screen.findByText(/1 run started but has no run record/)).toBeInTheDocument();
  });

  it("reads once and never polls", async () => {
    const load = vi.fn(async () => HISTORY);
    await afterTenMinutes(() => render(<RunsScreen load={load} now={NOW} />));
    expect(screen.getByRole("table", { name: "Runs" })).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(1);
  });
});

describe("scopeTag and rerunCommand", () => {
  it("tags only runs that did not write to production", () => {
    expect(scopeTag(run({ run_scope: "production" }))).toBeNull();
    expect(scopeTag(run({ run_scope: "shadow" }))).toBe("shadow");
    expect(scopeTag(run({ run_scope: "unrecorded" }))).toBe("scope not recorded");
    expect(scopeTag(run({ run_scope: undefined, rocky_branch: "b1" }))).toBe("branch b1");
  });

  it("gives a command only for a production or a named-branch run", () => {
    expect(rerunCommand(run({ run_scope: "production" }))).toEqual({ command: "rocky run --pipeline ingest" });
    expect(rerunCommand(run({ run_scope: "branch", rocky_branch: "feat" }))).toEqual({
      command: "rocky run --pipeline ingest --branch feat",
    });
    // The route does not carry a shadow run's schema or suffix.
    expect(rerunCommand(run({ run_scope: "shadow" }))).toEqual({ reason: expect.stringMatching(/shadow schema or suffix/) });
    // A run with no recorded scope may not have written to production.
    expect(rerunCommand(run({ run_scope: "unrecorded" }))).toEqual({ reason: expect.stringMatching(/no scope/) });
    expect(rerunCommand(run({ run_scope: "branch", rocky_branch: null }))).toHaveProperty("reason");
    expect(rerunCommand(run({ pipeline: null }))).toHaveProperty("reason");
    // An older record with no scope at all is not taken for production.
    expect(rerunCommand(run({ run_scope: undefined }))).toEqual({ reason: expect.stringMatching(/no scope/) });
    expect(rerunCommand(run({ run_scope: undefined, rocky_branch: "b1" }))).toEqual({
      command: "rocky run --pipeline ingest --branch b1",
    });
  });

  it("quotes a pipeline or branch name the shell would split", () => {
    expect(shellQuote("ingest_v2.daily-1")).toBe("ingest_v2.daily-1");
    expect(shellQuote("my pipe")).toBe("'my pipe'");
    expect(shellQuote("a'b;rm")).toBe("'a'\\''b;rm'");
    expect(rerunCommand(run({ pipeline: "a b", run_scope: "branch", rocky_branch: "x$y" }))).toEqual({
      command: "rocky run --pipeline 'a b' --branch 'x$y'",
    });
  });
});
