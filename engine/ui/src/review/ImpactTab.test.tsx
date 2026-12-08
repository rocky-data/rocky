import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { CiDiffOutput } from "@rocky-types/ci_diff";
import type { JobStatus } from "@rocky-types/job_status";
import { READ_ONLY_REASON, WriteAccessProvider, type JobClient } from "../operator";
import { DIFF_JOB_LABEL, ImpactTab, diffCommand, diffResultOf } from "./ImpactTab";

// No live capture of a `ci-diff` payload exists in the fixture roster, so this
// one is written here, typed against the generated schema.
const DIFF: CiDiffOutput = {
  version: "1.96.0",
  command: "ci-diff",
  base_ref: "main",
  head_ref: "HEAD",
  mode: "head",
  base_commit: "0123456789abcdef0123",
  summary: { total_models: 3, unchanged: 0, modified: 2, added: 1, removed: 0 },
  models: [
    {
      model_name: "orders",
      status: "modified",
      resolved_target: "main.silver.orders",
      row_count_before: 1200,
      row_count_after: 1250,
      column_changes: [
        { column_name: "total", change_type: "type_changed", old_type: "BIGINT", new_type: "INTEGER" },
        { column_name: "legacy_flag", change_type: "removed", old_type: "BOOLEAN" },
      ],
    },
    {
      model_name: "customers",
      status: "added",
      resolved_target: "main.silver.customers",
      row_count_after: 40,
      column_changes: [{ column_name: "id", change_type: "added", new_type: "BIGINT" }],
    },
    { model_name: "orders", status: "modified", resolved_target: "main.gold.orders" },
  ],
  markdown: "## Rocky diff\n\n| model | status |\n",
  breaking_findings: [
    {
      severity: "breaking",
      change: {
        kind: "column_type_changed",
        model: "orders",
        column: "total",
        old_type: "BIGINT",
        new_type: "INTEGER",
        narrowing: true,
      },
    },
    { severity: "warning", change: { kind: "column_dropped", model: "orders", column: "legacy_flag", data_type: "BOOLEAN" } },
  ],
  incomplete_lineage: [{ model: "orders", gaps: ["natural_join"] }],
};

function succeeded(result: unknown): JobStatus {
  return {
    job_id: "job-1",
    kind: "diff",
    state: "succeeded",
    submitted_at: "2026-12-08T10:00:00Z",
    finished_at: "2026-12-08T10:00:05Z",
    result: result as JobStatus["result"],
  };
}

function client(result: unknown = DIFF): JobClient & { submit: ReturnType<typeof vi.fn> } {
  return {
    submit: vi.fn(async () => ({ job_id: "job-1" })),
    status: vi.fn(async () => succeeded(result)),
    cancel: vi.fn(),
  };
}

function operator(ui: React.ReactNode) {
  return <WriteAccessProvider value={{ kind: "operator", scope: "full" }}>{ui}</WriteAccessProvider>;
}

async function runDiff(jobs: JobClient) {
  render(operator(<ImpactTab jobs={jobs} />));
  fireEvent.click(screen.getByRole("button", { name: DIFF_JOB_LABEL }));
  await screen.findByRole("region", { name: "Impact counts" }, { timeout: 4000 });
}

function card(label: string): HTMLElement {
  const counts = screen.getByRole("region", { name: "Impact counts" });
  const found = within(counts)
    .getAllByText(label)
    .map((node) => node.closest("[data-tone]"))
    .find((node): node is HTMLElement => node instanceof HTMLElement);
  if (found === undefined) throw new Error(`no card ${label}`);
  return found;
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe("ImpactTab", () => {
  it("runs nothing until clicked, and says the diff does not read the plan", () => {
    const jobs = client();
    render(operator(<ImpactTab jobs={jobs} />));
    expect(jobs.submit).not.toHaveBeenCalled();
    expect(screen.getByRole("status").textContent).toContain("Not compared yet");
    expect(document.body.textContent).toContain("It does not read this change's plan");
  });

  it("submits a semantic diff against the typed base", async () => {
    const jobs = client();
    render(operator(<ImpactTab jobs={jobs} />));
    fireEvent.change(screen.getByLabelText("Base ref"), { target: { value: " release " } });
    fireEvent.click(screen.getByRole("button", { name: DIFF_JOB_LABEL }));
    await waitFor(() => expect(jobs.submit).toHaveBeenCalledWith("diff", { base: "release", semantic: true }));
  });

  it("shows the status sentence, things to act on, counts, and the column table", async () => {
    await runDiff(client());
    expect(screen.getByRole("status").textContent).toBe(
      "Compared with main, the last commit (HEAD) changes 3 models, with 1 breaking change.",
    );
    const toAct = screen.getByRole("region", { name: "To act on" });
    expect(toAct.textContent).toContain("orders.total changes type, BIGINT to INTEGER (narrowing)");
    expect(toAct.textContent).toContain("natural join");

    expect(card("breaking").textContent).toContain("1");
    expect(card("breaking").textContent).toContain("2 findings in all");
    expect(card("models changed").textContent).toContain("3");
    expect(card("columns changed").textContent).toContain("3");
    expect(card("lineage gaps").textContent).toContain("1");

    const table = screen.getByRole("table");
    // Two rows share the name `orders`: each is keyed and shown by its target.
    expect(within(table).getByText("main.silver.orders")).toBeTruthy();
    expect(within(table).getByText("main.gold.orders")).toBeTruthy();
    expect(within(table).getByText("legacy_flag")).toBeTruthy();
    // Row counts sit on the model row, once, not on each column row.
    expect(within(table).getAllByText(/^rows/)).toHaveLength(3);
    expect(table.textContent).toContain("1,200 → 1,250");
    // An added model has no rows before: a dash with the reason.
    expect(within(table).getByRole("img", { name: /The model is new: no rows before/ })).toBeTruthy();
    expect(within(table).getByRole("img", { name: /The column is new/ })).toBeTruthy();

    const compared = screen.getByRole("region", { name: "What was compared" });
    expect(compared.textContent).toContain("merge base 0123456789ab");
  });

  it("never counts an unread section as zero", async () => {
    await runDiff(client({ ...DIFF, breaking_findings: undefined, incomplete_lineage: null }));
    expect(within(card("breaking")).getByRole("img", { name: /does not say whether none exist/ })).toBeTruthy();
    expect(within(card("lineage gaps")).getByRole("img", { name: /did not compile/ })).toBeTruthy();
    expect(card("breaking").textContent).not.toMatch(/\b0\b/);
    expect(screen.queryByRole("region", { name: "To act on" })).toBeNull();
  });

  it("counts an empty lineage list as zero gaps", async () => {
    await runDiff(client({ ...DIFF, incomplete_lineage: [] }));
    expect(card("lineage gaps").textContent).toContain("0");
  });

  it("copies the diff's markdown field verbatim", async () => {
    const writeText = vi.fn(async () => undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    await runDiff(client());
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Copy as Markdown" }));
    });
    expect(writeText).toHaveBeenCalledWith(DIFF.markdown);
    expect(await screen.findByText("Copied.")).toBeTruthy();
  });

  it("shows the terminal command instead of the button on a read-only page", () => {
    const jobs = client();
    render(
      <WriteAccessProvider value={{ kind: "read_only", reason: READ_ONLY_REASON }}>
        <ImpactTab jobs={jobs} />
      </WriteAccessProvider>,
    );
    expect(screen.queryByRole("button", { name: DIFF_JOB_LABEL })).toBeNull();
    expect(screen.getByText(diffCommand("main"))).toBeTruthy();
  });

  it("says so when a succeeded job carries no readable report", async () => {
    const jobs = client({ unexpected: true });
    render(operator(<ImpactTab jobs={jobs} />));
    fireEvent.click(screen.getByRole("button", { name: DIFF_JOB_LABEL }));
    expect(await screen.findByText(/without a report the page can read/, undefined, { timeout: 4000 })).toBeTruthy();
    expect(diffResultOf(succeeded(null))).toBeNull();
  });
});
