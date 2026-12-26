import { describe, expect, it, vi } from "vitest";

vi.mock("vscode", () => ({}));

import type { BreakingFinding, PlanOutput } from "../types/generated/plan";
import {
  planVerdict,
  planVerdictHeadline,
  renderPlanVerdict,
} from "../planVerdict";

const SCOPE =
  "-- This check covers the output schema of every model, not changes in row values.";

const planWith = (findings?: BreakingFinding[]): PlanOutput => ({
  version: "1.98.0",
  command: "plan",
  filter: "client=acme",
  statements: [],
  ...(findings
    ? { breaking_verdict: { base_ref: "main", caveat: "c", findings } }
    : {}),
});

const dropped: BreakingFinding = {
  severity: "breaking",
  change: {
    kind: "column_dropped",
    model: "db.main.revenue",
    column: "first_order",
    data_type: "DATE",
  },
};
const bodyChanged: BreakingFinding = {
  severity: "info",
  change: { kind: "sql_body_changed", model: "db.main.orders" },
};

const render = (findings?: BreakingFinding[]) =>
  renderPlanVerdict(planVerdict(planWith(findings)));

describe("renderPlanVerdict", () => {
  it("lists the affected models and the changes, breaking first", () => {
    expect(render([bodyChanged, dropped])).toBe(
      [
        "-- Breaking changes: 1 found, compared with main.",
        "-- Affected models: db.main.revenue, db.main.orders",
        "--   [breaking] column dropped: db.main.revenue.first_order (DATE)",
        "--   [info] SQL changed: db.main.orders",
        SCOPE,
      ].join("\n"),
    );
  });

  it("counts warnings apart from breaking changes", () => {
    const warning: BreakingFinding = { ...dropped, severity: "warning" };
    expect(planVerdictHeadline(planVerdict(planWith([warning])))).toBe(
      "Breaking changes: none found, 1 warning, compared with main.",
    );
  });

  it("states the scope when nothing was found", () => {
    expect(render([])).toBe(
      `-- Breaking changes: none found, compared with main.\n${SCOPE}`,
    );
  });

  it("says there is no baseline, and never that nothing was found", () => {
    const text = render(undefined);
    expect(text).toContain("not checked. There is no baseline to compare with.");
    expect(text).toContain(SCOPE);
    expect(text).not.toMatch(/none found|no breaking/i);
  });

  it("does not read a verdict without findings as clean", () => {
    const plan = planWith([]);
    delete (plan.breaking_verdict as Record<string, unknown>).findings;
    expect(planVerdict(plan).kind).toBe("no_baseline");
  });

  it("keeps every line a comment when a value holds a line break", () => {
    const text = render([
      {
        severity: "breaking",
        change: { kind: "model_removed", model: "a\nDROP TABLE x;\r\nb\u2028c" },
      },
    ]);
    for (const line of text.split(/[\r\n\u2028]/)) {
      expect(line).toMatch(/^-- /);
    }
  });
});
