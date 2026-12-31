import { beforeEach, describe, expect, it, vi } from "vitest";

const run = vi.fn();
const showSql = vi.fn();
const showError = vi.fn();
const showInfo = vi.fn();

const { RockyCliError } = vi.hoisted(() => ({
  RockyCliError: class extends Error {
    constructor(
      message: string,
      public readonly stderr = "",
      public readonly cancelled = false,
    ) {
      super(message);
    }
  },
}));

vi.mock("vscode", () => ({
  window: {
    showInformationMessage: (...a: unknown[]) => showInfo(...a),
    showErrorMessage: vi.fn(),
  },
}));
vi.mock("../config", () => ({ resolveProjectRoot: () => "/proj/a" }));
vi.mock("../rockyCli", () => ({
  runRockyJsonWithProgress: (...a: unknown[]) => run(...a),
  showRockyError: (...a: unknown[]) => showError(...a),
  RockyCliError,
}));
vi.mock("../webviews/runSummary", () => ({ showRunSummary: vi.fn() }));
vi.mock("../commands/ui", () => ({
  confirmAction: vi.fn(),
  ensureWorkspace: () => true,
  promptForInput: async () => "client=acme",
  showJsonInEditor: vi.fn(),
  showSqlInEditor: (...a: unknown[]) => showSql(...a),
}));

import { plan } from "../commands/run";
import { initPlanCostStore, readPlanCost } from "../planCostStore";

describe("plan command records the cost preview", () => {
  beforeEach(() => {
    const map = new Map<string, unknown>();
    initPlanCostStore({
      get: <T>(k: string) => map.get(k) as T | undefined,
      update: (k, v) => {
        map.set(k, v);
        return Promise.resolve();
      },
    });
    run.mockReset();
  });

  it("stores what it parsed, scoped to the project root it ran in", async () => {
    run.mockResolvedValue({
      command: "plan",
      filter: "client=acme",
      statements: [],
      cost_preview: {
        is_estimate: true,
        models_to_rebuild: 1,
        source: "adapter",
        models: [{ model: "a", source: "adapter", estimated_cost_usd: 0.1 }],
      },
    });
    await plan();
    expect(run.mock.calls[0][2]).toMatchObject({ cwd: "/proj/a" });
    const got = readPlanCost("/proj/a")!;
    expect(got.filter).toBe("client=acme");
    expect(got.models[0]).toMatchObject({ model: "a", estimatedCostUsd: 0.1 });
    expect(readPlanCost("/proj/b")).toBeNull();
  });

  it("records nothing when the CLI fails", async () => {
    run.mockRejectedValue(new Error("boom"));
    await plan();
    expect(readPlanCost("/proj/a")).toBeNull();
  });
});

describe("plan command shows breaking changes", () => {
  const SQL = "-- [create] db.t\nSELECT 1;";
  const statements = [{ purpose: "create", target: "db.t", sql: "SELECT 1" }];
  const verdict = {
    base_ref: "main",
    caveat: "c",
    findings: [
      { severity: "breaking", change: { kind: "model_removed", model: "m" } },
    ],
  };
  const argsOf = (call: number): string[] => run.mock.calls[call][1];

  beforeEach(() => {
    for (const mock of [run, showSql, showError, showInfo]) mock.mockReset();
  });

  it("asks for the check and prints the verdict above the SQL", async () => {
    run.mockResolvedValue({ statements, breaking_verdict: verdict });
    await plan();
    expect(run).toHaveBeenCalledTimes(1);
    expect(argsOf(0)).toEqual(
      expect.arrayContaining(["--semantic", "--base", "main"]),
    );
    const text: string = showSql.mock.calls[0][0];
    expect(text).toMatch(/^-- Breaking changes: 1 found/);
    expect(text.endsWith(`\n\n${SQL}`)).toBe(true);
  });

  it("shows the SQL and says there is no baseline without a verdict", async () => {
    run.mockResolvedValue({ statements });
    await plan();
    const text: string = showSql.mock.calls[0][0];
    expect(text).toContain("There is no baseline to compare with.");
    expect(text).toContain(SQL);
  });

  it("plans again without the check when the check fails", async () => {
    run
      .mockRejectedValueOnce(
        new RockyCliError(
          "Command failed",
          '{"level":"INFO"}\nerror: unexpected argument \'--semantic\' found\n',
        ),
      )
      .mockResolvedValueOnce({ statements });
    await plan();
    expect(argsOf(1)).toEqual([
      "plan",
      "--filter",
      "client=acme",
      "--output",
      "json",
    ]);
    const text: string = showSql.mock.calls[0][0];
    expect(text).toContain("not checked. The check failed.");
    expect(text).toContain(
      "Reason: error: unexpected argument '--semantic' found",
    );
    expect(text).toContain(SQL);
    expect(showError).not.toHaveBeenCalled();
  });

  it("reports a plan that fails without the check too", async () => {
    run.mockRejectedValue(new RockyCliError("boom"));
    await plan();
    expect(run).toHaveBeenCalledTimes(2);
    expect(showError).toHaveBeenCalledTimes(1);
    expect(showSql).not.toHaveBeenCalled();
  });

  it("does not plan again after the user cancels", async () => {
    run.mockRejectedValue(new RockyCliError("killed", "", true));
    await plan();
    expect(run).toHaveBeenCalledTimes(1);
    expect(showSql).not.toHaveBeenCalled();
  });

  it("opens the view for a breaking change with no statements", async () => {
    run.mockResolvedValue({ statements: [], breaking_verdict: verdict });
    await plan();
    const text: string = showSql.mock.calls[0][0];
    expect(text).toContain("1 found");
    expect(text).toContain("-- No statements.");
  });

  it("says what the check covers with no statements and no findings", async () => {
    run.mockResolvedValue({
      statements: [],
      breaking_verdict: { ...verdict, findings: [] },
    });
    await plan();
    expect(showSql).not.toHaveBeenCalled();
    expect(showInfo.mock.calls[0][0]).toBe(
      "Rocky plan: no statements. Breaking changes: none found, compared with main. " +
        "This check covers the output schema of every model, not changes in row values.",
    );
  });

  it("puts the verdict in the message when there is nothing to open", async () => {
    run.mockResolvedValue({ statements: [] });
    await plan();
    expect(showSql).not.toHaveBeenCalled();
    expect(showInfo.mock.calls[0][0]).toContain("There is no baseline");
  });
});
