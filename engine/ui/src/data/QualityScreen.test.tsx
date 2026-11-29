import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { FreshnessOutput } from "@rocky-types/freshness";
import type { HistoryOutput, RunTestResultOutput } from "@rocky-types/history";
import { ApiError } from "../api";
import { afterTenMinutes } from "../test/noPolling";
import { CONSENT_HEADER } from "./FreshnessTab";
import { QualityScreen } from "./QualityScreen";
import { run } from "../test/runs";

const NOW = Date.parse("2026-11-25T23:00:00Z");

function result(over: Partial<RunTestResultOutput>): RunTestResultOutput {
  return { model: "orders", test_type: "not_null", column: "id", severity: "error", status: "pass", ...over };
}

const HISTORY: HistoryOutput = {
  command: "history",
  version: "1.0.0",
  count: 4,
  runs: [
    run({
      run_id: "run-new",
      started_at: "2026-11-25T22:02:00Z",
      test_results: [
        result({ status: "pass" }),
        result({ model: "fct_orders", test_type: "unique", column: "order_id", status: "fail", detail: "2 duplicate rows" }),
        result({ model: "customers", column: "email", status: "fail", severity: "warning", detail: "3 null rows" }),
        result({ model: "customers", test_type: "accepted_values", column: "tier", status: "error", detail: "the test could not run" }),
      ],
    }),
    // No results: says nothing about the tests.
    run({ run_id: "run-silent", started_at: "2026-11-25T22:01:00Z" }),
    // An older failure of a test that now passes: not counted again.
    run({ run_id: "run-old", started_at: "2026-11-25T21:00:00Z", test_results: [result({ status: "fail", detail: "1 null row" })] }),
    // A branch run's results are left out.
    run({
      run_id: "run-branch",
      started_at: "2026-11-25T22:03:00Z",
      run_scope: "branch",
      rocky_branch: "feat",
      test_results: [result({ model: "branch_only", status: "fail" })],
    }),
  ],
};

const FRESHNESS: FreshnessOutput = {
  command: "freshness",
  version: "1.0.0",
  checked_at: "2026-11-25T22:04:00Z",
  summary: { pass: 1, warn: 1, error: 0, runtime_error: 1 },
  sources: [
    { name: "raw_products", table: "db.raw.products", pipeline: "ingest", status: "warn", age_seconds: 11400, warn_after_seconds: 7200, error_after_seconds: 21600, measured_from: "warehouse", loaded_at_field: "_synced" },
    { name: "raw_orders", table: "db.raw.orders", pipeline: "ingest", status: "pass", age_seconds: 720, warn_after_seconds: 7200, error_after_seconds: 21600, measured_from: "warehouse" },
  ],
  models: [
    { name: "category_mix", table: "db.rep.category_mix", pipeline: "reporting", status: "runtime_error", age_seconds: null, message: "column updated_at not found", measured_from: "warehouse" },
  ],
  warnings: ["pipeline 'old' has no models directory"],
};

function card(label: string): HTMLElement {
  return screen.getByText(label, { selector: "div" }).parentElement as HTMLElement;
}

function at(path: string) {
  window.history.pushState(null, "", path);
}

afterEach(() => {
  at("/ui/");
  vi.restoreAllMocks();
});

describe("Quality: Tests", () => {
  beforeEach(() => at("/ui/quality"));

  it("counts the latest result of each test, never the same test twice", async () => {
    render(<QualityScreen loadRuns={async () => HISTORY} now={NOW} />);
    await screen.findByRole("table", { name: "Tests by model" });
    expect(within(card("Passed")).getByText("1 of 4")).toBeInTheDocument();
    expect(within(card("Failed")).getByText("1")).toBeInTheDocument();
    expect(within(card("Warnings")).getByText("1")).toBeInTheDocument();
    expect(within(card("Could not run")).getByText("1")).toBeInTheDocument();
    // The branch run's failure is not among them.
    expect(screen.queryByText("branch_only")).toBeNull();
    expect(screen.getByText(/1 shadow or branch run is left out/)).toBeInTheDocument();
  });

  it("keeps two results of one run that share a model, test type and column", async () => {
    const twin: HistoryOutput = {
      ...HISTORY,
      runs: [
        run({
          run_id: "run-twin",
          test_results: [
            result({ test_type: "composite", column: null, status: "pass" }),
            result({ test_type: "composite", column: null, status: "fail", detail: "1 row" }),
          ],
        }),
      ],
    };
    render(<QualityScreen loadRuns={async () => twin} now={NOW} />);
    const table = await screen.findByRole("table", { name: "Needs a look" });
    expect(within(table).getAllByRole("row")).toHaveLength(2);
    expect(within(card("Passed")).getByText("1 of 2")).toBeInTheDocument();
  });

  it("does not read as all passed when a test could not run", async () => {
    const output: HistoryOutput = {
      ...HISTORY,
      runs: [run({ run_id: "run-e", test_results: [result({ status: "pass" }), result({ column: "x", status: "error" })] })],
    };
    render(<QualityScreen loadRuns={async () => output} now={NOW} />);
    const status = await screen.findByRole("status");
    expect(status).toHaveTextContent("1 passed, 0 failed, 0 warned, 1 could not run.");
    expect(status).not.toHaveAttribute("data-tone", "ok");
  });

  it("marks a result older than its model's newest production run", async () => {
    const rebuilt: HistoryOutput = {
      ...HISTORY,
      runs: [
        run({
          run_id: "run-build",
          started_at: "2026-11-25T22:30:00Z",
          models: [{ model_name: "orders", status: "success", duration_ms: 1 }],
        }),
        ...HISTORY.runs,
      ],
    };
    render(<QualityScreen loadRuns={async () => rebuilt} now={NOW} />);
    const byModel = await screen.findByRole("table", { name: "Tests by model" });
    const orders = within(byModel).getAllByRole("row").find((r) => r.textContent?.startsWith("orders"));
    expect(orders).toHaveTextContent("older: ran again");
    const fct = within(byModel).getAllByRole("row").find((r) => r.textContent?.startsWith("fct_orders"));
    expect(fct).not.toHaveTextContent("older");
    expect(screen.getByText(/1 result is older than its model's newest run/)).toBeInTheDocument();
  });

  it("reads the Tests tab's runs with no warehouse consent header", async () => {
    const calls: { url: string; headers: Record<string, string> }[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init: RequestInit) => {
        calls.push({ url, headers: init.headers as Record<string, string> });
        return new Response(JSON.stringify(HISTORY), { status: 200 });
      }),
    );
    try {
      render(<QualityScreen now={NOW} />);
      await screen.findByRole("table", { name: "Tests by model" });
      expect(calls.map((c) => c.url)).toEqual(["/api/v1/runs"]);
      expect(Object.keys(calls[0].headers).map((h) => h.toLowerCase())).not.toContain("x-rocky-allow-warehouse");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("puts failures first, then warnings, then could-not-run, each with its run linked", async () => {
    render(<QualityScreen loadRuns={async () => HISTORY} now={NOW} />);
    const table = await screen.findByRole("table", { name: "Needs a look" });
    const rows = within(table).getAllByRole("row").slice(1);
    expect(rows.map((r) => within(r).getAllByRole("cell")[0].textContent)).toEqual(["failed", "warning", "could not run"]);
    expect(within(rows[0]).getByText("2 duplicate rows")).toBeInTheDocument();
    expect(within(rows[0]).getByRole("link", { name: "run-new" })).toHaveAttribute("href", "/ui/governor/custody/run-new");
  });

  it("names the window and says these are the results runs recorded", async () => {
    render(<QualityScreen loadRuns={async () => HISTORY} now={NOW} />);
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Latest result of each of 4 tests, of the last 4 runs (all that are recorded): 1 passed, 1 failed, 1 warned, 1 could not run.",
    );
    expect(screen.getByText(/the results runs recorded/)).toBeInTheDocument();
    // 3 production runs read, one of them recorded nothing.
    expect(screen.getByText(/1 run of 3 recorded no test result; it says nothing about the tests and is not counted as passed/)).toBeInTheDocument();
  });

  it("never reads runs with no results as all passed", async () => {
    const silent: HistoryOutput = { ...HISTORY, count: 2, runs: [run({ run_id: "a" }), run({ run_id: "b" })] };
    render(<QualityScreen loadRuns={async () => silent} now={NOW} />);
    expect(await screen.findByRole("status")).toHaveTextContent(
      "No test results recorded, of the last 2 runs (all that are recorded). That is not “all passed”",
    );
    expect(screen.queryByText("Passed", { selector: "div" })).toBeNull();
    expect(screen.getByText("rocky run --tests report")).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("tests_on_run was off");
  });

  it("shows a refused runs read as the refusal, never as zero tests", async () => {
    render(
      <QualityScreen
        loadRuns={async () => {
          throw new ApiError(503, { code: "engine_busy", message: "busy" });
        }}
      />,
    );
    expect(await screen.findByRole("alert")).toHaveTextContent("503 engine_busy");
    expect(screen.queryByText("Passed", { selector: "div" })).toBeNull();
    expect(screen.queryByText("No test results recorded")).toBeNull();
    expect(screen.queryByText(/0 passed/)).toBeNull();
  });

  it("reads once and never polls", async () => {
    const load = vi.fn(async () => HISTORY);
    await afterTenMinutes(() => render(<QualityScreen loadRuns={load} now={NOW} />));
    expect(screen.getByRole("table", { name: "Tests by model" })).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(1);
  });
});

describe("Quality: Freshness", () => {
  /** The real loader, over a fake `fetch`: what leaves the page is what is checked. */
  function fakeFetch(answer: () => Response) {
    const calls: { url: string; headers: Record<string, string> }[] = [];
    const fn = vi.fn(async (url: string, init: RequestInit) => {
      calls.push({ url, headers: init.headers as Record<string, string> });
      return answer();
    });
    vi.stubGlobal("fetch", fn);
    return calls;
  }

  afterEach(() => vi.unstubAllGlobals());

  it("sends nothing before the click, then one request with the consent header", async () => {
    at("/ui/quality");
    const calls = fakeFetch(() => new Response(JSON.stringify(FRESHNESS), { status: 200 }));
    render(<QualityScreen loadRuns={async () => HISTORY} now={NOW} />);
    await screen.findByRole("table", { name: "Tests by model" });
    // Opening the tab reads nothing either.
    fireEvent.click(screen.getByRole("link", { name: "Freshness" }));
    expect(await screen.findByRole("button", { name: "Check freshness" })).toBeInTheDocument();
    expect(screen.getByText(/queries the warehouse/)).toBeInTheDocument();
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    expect(calls).toHaveLength(0);

    fireEvent.click(screen.getByRole("button", { name: "Check freshness" }));
    await screen.findByRole("table", { name: "Tables" });
    expect(calls).toHaveLength(1);
    expect(calls[0].url).toBe("/api/v1/freshness");
    expect(calls[0].headers[CONSENT_HEADER]).toBe("true");
  });

  it("shows nothing as checked, and no zero, before the click", () => {
    at("/ui/quality/freshness");
    const load = vi.fn(async () => FRESHNESS);
    render(<QualityScreen loadRuns={async () => HISTORY} loadFreshness={load} now={NOW} />);
    expect(screen.getByText(/Not checked yet/)).toBeInTheDocument();
    expect(screen.queryByText("Fresh", { selector: "div" })).toBeNull();
    expect(screen.queryByText("0")).toBeNull();
    expect(load).not.toHaveBeenCalled();
  });

  it("maps the report into the sentence, the cards and the table", async () => {
    at("/ui/quality/freshness");
    render(<QualityScreen loadRuns={async () => HISTORY} loadFreshness={async () => FRESHNESS} now={NOW} />);
    fireEvent.click(screen.getByRole("button", { name: "Check freshness" }));
    const table = await screen.findByRole("table", { name: "Tables" });
    expect(screen.getByRole("status")).toHaveTextContent("1 fresh, 1 getting old, 0 too old, 1 could not be checked, of 3 tables.");
    expect(within(card("Getting old")).getByText("1")).toBeInTheDocument();
    const rows = within(table).getAllByRole("row").slice(1);
    const first = within(rows[0]).getAllByRole("cell").map((c) => c.textContent);
    expect(first[0]).toContain("category_mix");
    expect(within(rows[0]).getByRole("img", { name: /column updated_at not found/ })).toBeInTheDocument();
    const products = within(rows[1]).getAllByRole("cell").map((c) => c.textContent);
    expect(products).toEqual(["raw_products", "source", "ingest", "3 h 10 m", "warn 2 h · error 6 h", "getting old"]);
    expect(screen.getByText("pipeline 'old' has no models directory")).toBeInTheDocument();
  });

  it.each([
    [403, "warehouse_gated", "refused the warehouse read (403)"],
    [503, "engine_busy", "Another warehouse read is running"],
    [504, "freshness_timeout", "did not finish in time (504)"],
    [503, "config_error", "refused the check (503 config_error)"],
  ])("says what a %i %s means, and does not retry on its own", async (status, code, words) => {
    at("/ui/quality/freshness");
    const load = vi.fn(async (): Promise<FreshnessOutput> => {
      throw new ApiError(status, { code, message: "m", remediation_hint: "hint" });
    });
    render(<QualityScreen loadRuns={async () => HISTORY} loadFreshness={load} now={NOW} />);
    fireEvent.click(screen.getByRole("button", { name: "Check freshness" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(words);
    expect(screen.queryByText("Fresh", { selector: "div" })).toBeNull();
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    expect(load).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "Check again" })).toBeEnabled();
  });

  it("says never loaded, not too old, for a table with no load time", async () => {
    at("/ui/quality/freshness");
    const empty: FreshnessOutput = {
      ...FRESHNESS,
      summary: { pass: 0, warn: 0, error: 1, runtime_error: 0 },
      sources: [],
      models: [{ name: "empty_t", table: "db.x.empty_t", pipeline: "p", status: "error", age_seconds: null, measured_from: "warehouse", error_after_seconds: 3600 }],
      warnings: [],
    };
    render(<QualityScreen loadRuns={async () => HISTORY} loadFreshness={async () => empty} now={NOW} />);
    fireEvent.click(screen.getByRole("button", { name: "Check freshness" }));
    const table = await screen.findByRole("table", { name: "Tables" });
    expect(within(table).getByText("never loaded")).toBeInTheDocument();
    expect(within(table).queryByText("too old")).toBeNull();
  });

  it("disables the button while a check is running", async () => {
    at("/ui/quality/freshness");
    let finish: (value: FreshnessOutput) => void = () => {};
    const load = vi.fn(() => new Promise<FreshnessOutput>((resolve) => (finish = resolve)));
    render(<QualityScreen loadRuns={async () => HISTORY} loadFreshness={load} now={NOW} />);
    fireEvent.click(screen.getByRole("button", { name: "Check freshness" }));
    const busy = screen.getByRole("button", { name: "Checking…" });
    expect(busy).toBeDisabled();
    fireEvent.click(busy);
    expect(load).toHaveBeenCalledTimes(1);
    finish(FRESHNESS);
    await waitFor(() => expect(screen.getByRole("button", { name: "Check again" })).toBeEnabled());
  });
});
