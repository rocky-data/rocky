import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { CompileOutput } from "@rocky-types/compile";
import type { LintOutput } from "@rocky-types/lint";
import { ApiError } from "../api";
import { projectTabFromSegment } from "./EstateScreen";
import { ProblemsTab, filterProblems, sortProblems, verdict, type Problem } from "./ProblemsTab";

const COMPILE = {
  command: "compile",
  version: "1",
  models: 2,
  execution_layers: 1,
  has_errors: true,
  compile_timings: {},
  diagnostics: [
    { code: "W001", message: "unused column", model: "orders", severity: "Warning", span: null },
    {
      code: "E001",
      message: "unknown column",
      model: "users",
      severity: "Error",
      span: { file: "models/users.sql", line: 3, col: 5 },
      suggestion: "did you mean id?",
    },
  ],
} as unknown as CompileOutput;

const LINT = {
  command: "lint",
  version: "1",
  ast_rules_skipped: [],
  counts: { error: 0, warning: 1, info: 0 },
  files_checked: 2,
  files_fixed: [],
  fixed: 0,
  findings: [
    {
      code: "S001",
      col: 1,
      file: "models/a.sql",
      fixable: true,
      hint: "spell out the columns",
      line: 2,
      message: "select star",
      rule: "no-select-star",
      severity: "warning",
    },
  ],
} as unknown as LintOutput;

const refused = () => Promise.reject(new ApiError(503, { code: "engine_not_ready", message: "no compile", remediation_hint: null } as never));

describe("ProblemsTab", () => {
  it("lists both sources, errors first, with the fix command", async () => {
    render(<ProblemsTab loadCompile={async () => COMPILE} loadLint={async () => LINT} />);
    const table = await screen.findByRole("region", { name: "Problems" });
    const rows = within(table).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(3);
    expect(rows[0]).toHaveTextContent("E001");
    expect(screen.getByText("rocky lint --fix models/a.sql", { selector: "code" })).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("1 error and 2 warnings.");
  });

  it("names every fixable file, quoting one that needs it", async () => {
    const lint = {
      ...LINT,
      findings: [
        ...LINT.findings,
        { ...LINT.findings[0], file: "reporting/b.sql" },
        { ...LINT.findings[0], file: "reporting/b.sql", line: 9 },
        { ...LINT.findings[0], file: "my models/c.sql" },
        { ...LINT.findings[0], file: "reporting/d.sql", fixable: false },
      ],
    } as unknown as LintOutput;
    render(<ProblemsTab loadCompile={async () => COMPILE} loadLint={async () => lint} />);
    await screen.findByRole("region", { name: "Problems" });
    expect(
      screen.getByText("rocky lint --fix models/a.sql reporting/b.sql 'my models/c.sql'", { selector: "code" }),
    ).toBeInTheDocument();
  });

  it("filters by source and severity", async () => {
    render(<ProblemsTab loadCompile={async () => COMPILE} loadLint={async () => LINT} />);
    await screen.findByRole("region", { name: "Problems" });
    fireEvent.change(screen.getByLabelText("Source"), { target: { value: "lint" } });
    expect(screen.getByText("Showing 1 of 3")).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText("Severity"), { target: { value: "error" } });
    expect(screen.getByText("No problem matches these filters.")).toBeInTheDocument();
  });

  it("never counts an unread source as zero", async () => {
    render(<ProblemsTab loadCompile={refused} loadLint={async () => LINT} />);
    expect(await screen.findByRole("alert")).toHaveTextContent("503");
    expect(screen.getByRole("status")).toHaveTextContent("Not read: compile diagnostics.");
    expect(screen.getByRole("status")).not.toHaveTextContent("No errors or warnings");
  });
});

const CLEAN_COMPILE = { ...COMPILE, has_errors: false, diagnostics: [] } as unknown as CompileOutput;
const CLEAN_LINT = { ...LINT, counts: { error: 0, warning: 0, info: 0 }, findings: [] } as unknown as LintOutput;

describe("ProblemsTab, what it must not hide", () => {
  it("is green only when both sources are read and clean", async () => {
    render(<ProblemsTab loadCompile={async () => CLEAN_COMPILE} loadLint={async () => CLEAN_LINT} />);
    expect(await screen.findByRole("status")).toHaveTextContent("No errors or warnings.");
    expect(screen.getByText("The compiler and the linter reported nothing.")).toBeInTheDocument();
  });

  it("is not green with one source unread and the other clean", async () => {
    render(<ProblemsTab loadCompile={refused} loadLint={async () => CLEAN_LINT} />);
    const status = await screen.findByRole("status");
    expect(status).toHaveTextContent("No errors or warnings in what was read.");
    expect(status).toHaveTextContent("Not read: compile diagnostics.");
    expect(status.className).not.toMatch(/ok/);
    expect(screen.queryByText("The compiler and the linter reported nothing.")).not.toBeInTheDocument();
  });

  it("names the files the style rules skipped and is not green", async () => {
    const skipped = { ...CLEAN_LINT, ast_rules_skipped: ["models/a.sql"] } as unknown as LintOutput;
    render(<ProblemsTab loadCompile={async () => CLEAN_COMPILE} loadLint={async () => skipped} />);
    const status = await screen.findByRole("status");
    expect(status).not.toHaveTextContent(/^No errors or warnings\.$/);
    expect(status).toHaveTextContent("did not run on 1 file");
    expect(screen.getByRole("note")).toHaveTextContent("models/a.sql");
    expect(screen.queryByText("The compiler and the linter reported nothing.")).not.toBeInTheDocument();
  });

  it("counts a note and a read-only source without saying nothing was found", () => {
    const info: Problem = {
      source: "compile", severity: "info", code: "I003", message: "m", location: null, model: null, advice: null, fixable: false,
    };
    const words = verdict([info], null).words;
    expect(words).toContain("No errors or warnings in what was read.");
    expect(words).toContain("1 note");
    expect(words).toContain("Not read: lint findings.");
    expect(verdict([info], null).tone).toBe("none");
  });

  it("shows a grey dash where the compiler gave no location", async () => {
    render(<ProblemsTab loadCompile={async () => COMPILE} loadLint={async () => CLEAN_LINT} />);
    const table = await screen.findByRole("region", { name: "Problems" });
    const warning = within(table).getAllByRole("row").find((row) => row.textContent?.includes("W001"))!;
    expect(warning).toHaveTextContent("-");
    expect(warning).not.toHaveTextContent("models/");
  });
});

describe("the Problems address", () => {
  it("opens Problems only on its own segment", () => {
    expect(projectTabFromSegment("problems")).toBe("problems");
    expect(projectTabFromSegment(null)).toBe("overview");
    expect(projectTabFromSegment("other")).toBe("overview");
  });
});

describe("helpers", () => {
  const p = (severity: Problem["severity"]): Problem => ({
    source: "lint", severity, code: "X", message: "m", location: null, model: null, advice: null, fixable: false,
  });
  it("sorts by severity and filters", () => {
    const sorted = sortProblems([p("info"), p("error"), p("warning")]);
    expect(sorted.map((x) => x.severity)).toEqual(["error", "warning", "info"]);
    expect(filterProblems(sorted, "warning", "all")).toHaveLength(1);
  });
  it("says nothing was read when both are null", () => {
    expect(verdict(null, null).tone).toBe("none");
    expect(verdict([], []).tone).toBe("ok");
  });
});
