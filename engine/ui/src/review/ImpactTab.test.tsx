import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { CiDiffOutput } from "@rocky-types/ci_diff";
import type { JobStatus } from "@rocky-types/job_status";
import type { LineageDiffOutput } from "@rocky-types/lineage_diff";
import { READ_ONLY_REASON, WriteAccessProvider, type JobClient } from "../operator";
import { DIFF_JOB_LABEL, ImpactTab, READERS_JOB_LABEL, diffCommand, diffResultOf } from "./ImpactTab";
import { lineageResultOf, readersCommand } from "./Readers";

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
      column_changes: [
        { column_name: "total", change_type: "type_changed", old_type: "BIGINT", new_type: "INTEGER" },
        { column_name: "legacy_flag", change_type: "removed", old_type: "BOOLEAN" },
      ],
    },
    {
      model_name: "customers",
      status: "added",
      resolved_target: "main.silver.customers",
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
    { severity: "info", change: { kind: "sql_body_changed", model: "customers" } },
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
  return <WriteAccessProvider value={{ kind: "operator", scope: "full", canApprove: true }}>{ui}</WriteAccessProvider>;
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
    expect(card("breaking").textContent).toContain("1 warning, 1 for information");
    expect(card("models changed").textContent).toContain("3");
    expect(card("columns changed").textContent).toContain("3");
    expect(card("lineage gaps").textContent).toContain("1");

    const table = screen.getByRole("table");
    // Two rows share the name `orders`: each is keyed and shown by its target.
    expect(within(table).getByText("main.silver.orders")).toBeTruthy();
    expect(within(table).getByText("main.gold.orders")).toBeTruthy();
    expect(within(table).getByText("legacy_flag")).toBeTruthy();
    // `ci-diff` never counts rows, so the table has no row-count cell.
    expect(table.textContent).not.toMatch(/\brows\b/);
    expect(within(table).getByRole("img", { name: /The column is new/ })).toBeTruthy();
    // Both sides compiled (findings came back): an empty list is no change.
    expect(table.textContent).toContain("no column change");
    expect(table.textContent).not.toContain("or a side did not compile");

    const compared = screen.getByRole("region", { name: "What was compared" });
    expect(compared.textContent).toContain("merge base 0123456789ab");
  });

  it("never counts an unread section as zero", async () => {
    // What `ci-diff` sends when the last commit does not compile: no findings,
    // no lineage list, and every column list empty (so absent).
    const uncompiled: CiDiffOutput = {
      ...DIFF,
      breaking_findings: undefined,
      incomplete_lineage: null,
      models: DIFF.models.map((model) => ({ ...model, column_changes: undefined })),
    };
    await runDiff(client(uncompiled));
    expect(within(card("breaking")).getByRole("img", { name: /does not say whether none exist/ })).toBeTruthy();
    expect(within(card("lineage gaps")).getByRole("img", { name: /did not compile/ })).toBeTruthy();
    expect(within(card("columns changed")).getByRole("img", { name: /no column was compared/ })).toBeTruthy();
    for (const label of ["breaking", "columns changed", "lineage gaps"]) {
      expect(card(label).textContent, label).not.toMatch(/\b0\b/);
    }
    const table = screen.getByRole("table");
    expect(table.textContent).not.toContain("no column change");
    expect(within(table).getAllByText(/columns not compared/)).toHaveLength(3);
    expect(screen.getByRole("status").textContent).toContain("whether any change breaks is not known");
    expect(screen.queryByRole("region", { name: "To act on" })).toBeNull();
  });

  it("says column counts may be incomplete when no finding came back", async () => {
    await runDiff(
      client({
        ...DIFF,
        breaking_findings: undefined,
        incomplete_lineage: [],
        models: [{ model_name: "orders", status: "modified", resolved_target: "main.silver.orders" }],
      }),
    );
    expect(card("columns changed").textContent).toContain("may be incomplete");
    expect(screen.getByRole("table").textContent).toContain("no column change found (or a side did not compile)");
  });

  it("lists only breaking and warning findings to act on; info is only counted", async () => {
    await runDiff(client());
    const toAct = screen.getByRole("region", { name: "To act on" });
    expect(within(toAct).getAllByRole("listitem").length).toBeGreaterThan(0);
    expect(toAct.textContent).not.toContain("sql body changed");
    expect(toAct.textContent).not.toMatch(/\binfo\b/);
    cleanup();
    const onlyInfo = client({ ...DIFF, incomplete_lineage: [], breaking_findings: [DIFF.breaking_findings![2]] });
    await runDiff(onlyInfo);
    expect(screen.queryByRole("region", { name: "To act on" })).toBeNull();
  });

  it("shows the flags the job passes in the terminal command", () => {
    expect(diffCommand("main")).toBe("rocky ci-diff main --semantic --seed-from-head --output json");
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

const LINEAGE: LineageDiffOutput = {
  version: "1.96.0",
  command: "lineage-diff",
  base_ref: "main",
  head_ref: "HEAD",
  mode: "head",
  base_commit: "0123456789abcdef0123",
  summary: DIFF.summary,
  markdown: "",
  incomplete_lineage: [],
  results: [
    {
      model_name: "orders",
      status: "modified",
      column_changes: [
        {
          column_name: "legacy_flag",
          change_type: "removed",
          consumer_impact: [
            { model: "still_reads", status: "newly_broken", reason: "HEAD still reads it", via: ["join_key"] },
            { model: "cannot_tell", status: "unknown", reason: "ambiguous mention" },
            { model: "mixed", status: "unknown", reason: "mixed read", columns: ["amount"], via: ["filter", "value"] },
            { model: "windowed", status: "unknown", reason: "window read", columns: ["rank"], via: ["window_order"] },
            { model: "gone", status: "deleted", reason: "consumer model was removed on HEAD" },
            { model: "fixed", status: "repaired", reason: "HEAD no longer reads it" },
          ],
        },
        {
          column_name: "total",
          change_type: "type_changed",
          downstream_consumers: [{ model: "revenue", column: "sum_total" }],
        },
        { column_name: "unused", change_type: "removed" },
      ],
    },
  ],
};

/** A client whose answers follow the job kind it was last asked to run. */
function twoJobs(lineage: unknown = LINEAGE, submittedAt = "2026-12-08T10:01:00Z", diff: CiDiffOutput = DIFF) {
  const jobs = {
    submit: vi.fn(async (kind: string) => ({ job_id: kind })),
    status: vi.fn(async (id: string) =>
      id === "diff"
        ? { ...succeeded(diff), job_id: id }
        : { ...succeeded(lineage), job_id: id, kind: "lineage_diff" as const, submitted_at: submittedAt },
    ),
    cancel: vi.fn(),
  };
  return jobs as unknown as JobClient & { submit: typeof jobs.submit };
}

async function runTrace(jobs: JobClient) {
  await runDiff(jobs);
  fireEvent.click(screen.getByRole("button", { name: READERS_JOB_LABEL }));
}

describe("ImpactTab readers", () => {
  it("traces readers only on its own click, with the diff's base and no semantic flag", async () => {
    const jobs = twoJobs();
    await runDiff(jobs);
    expect(jobs.submit).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole("button", { name: READERS_JOB_LABEL }));
    await waitFor(() => expect(jobs.submit).toHaveBeenLastCalledWith("lineage_diff", { base: "main" }));
  });

  it("shows every status, keeps unknown, and lists newly broken to act on", async () => {
    await runTrace(twoJobs());
    const section = await screen.findByRole("region", { name: "Who reads changed columns" }, { timeout: 4000 });
    for (const [label, token] of [
      ["newly broken", "text-fail-ink"],
      ["deleted", "text-fail-ink"],
      ["repaired", "text-ok-ink"],
      ["unknown", "text-ink-2"],
    ]) {
      for (const badge of within(section).getAllByText(label)) expect(badge.className, label).toContain(token);
    }
    expect(section.textContent).toContain("revenue.sum_total");
    expect(section.textContent).toContain("every column · via join key");
    expect(section.textContent).toContain("amount; rows of every column · via filter, value");
    expect(section.textContent).toContain("rank · via window order");
    // An ambiguous mention carries no columns and no via: that is not "every column".
    const untraced = within(section).getByText("cannot_tell").closest("li")!;
    expect(untraced.textContent).toContain("columns not known");
    expect(untraced.textContent).not.toContain("every column");
    expect(within(untraced).getByRole("img", { name: /traced no read/ })).toBeTruthy();
    expect(section.textContent).toContain("can be later than the diff");
    expect(section.textContent).toContain("no reader found");
    const broken = screen.getByRole("list", { name: "Newly broken readers" });
    expect(broken.textContent).toContain("still_reads still reads the removed column orders.legacy_flag");
    expect(broken.textContent).not.toContain("cannot_tell");
  });

  it("opens To act on for a newly broken reader alone", async () => {
    await runTrace(twoJobs(LINEAGE, undefined, { ...DIFF, breaking_findings: [], incomplete_lineage: [] }));
    const broken = await screen.findByRole("list", { name: "Newly broken readers" }, { timeout: 4000 });
    const toAct = screen.getByRole("region", { name: "To act on" });
    expect(toAct.contains(broken)).toBe(true);
    expect(within(toAct).queryByRole("list", { name: "Breaking-change findings" })).toBeNull();
    expect(within(toAct).queryByRole("list", { name: "Lineage gaps" })).toBeNull();
  });

  it("does not say there is no reader when lineage is not known", async () => {
    await runTrace(
      twoJobs({
        ...LINEAGE,
        incomplete_lineage: null,
        results: [
          { model_name: "orders", status: "modified", column_changes: [{ column_name: "a", change_type: "added" }] },
          { model_name: "customers", status: "modified", column_changes: [] },
        ],
      }),
    );
    const section = await screen.findByRole("region", { name: "Who reads changed columns" }, { timeout: 4000 });
    expect(section.textContent).not.toContain("no reader found");
    expect(section.textContent).toContain("readers not known");
    expect(section.textContent).toContain("columns not compared");
  });

  it("hides a trace of another base or an earlier run", async () => {
    for (const jobs of [
      twoJobs({ ...LINEAGE, base_commit: "ffffffffffffffffffff" }),
      twoJobs(LINEAGE, "2026-12-08T09:00:00Z"),
    ]) {
      await runTrace(jobs);
      expect(await screen.findByText(/so it is not shown/, undefined, { timeout: 4000 })).toBeTruthy();
      expect(screen.queryByRole("region", { name: "Who reads changed columns" })).toBeNull();
      expect(screen.queryByRole("list", { name: "Newly broken readers" })).toBeNull();
      cleanup();
    }
  });

  it("says so when the trace carries no readable report", async () => {
    await runTrace(twoJobs({ unexpected: true }));
    expect(await screen.findByText(/trace job ended without a report/, undefined, { timeout: 4000 })).toBeTruthy();
    expect(lineageResultOf(succeeded(null))).toBeNull();
  });

  it("shows the terminal command on a read-only page", () => {
    render(
      <WriteAccessProvider value={{ kind: "read_only", reason: READ_ONLY_REASON }}>
        <ImpactTab jobs={client()} />
      </WriteAccessProvider>,
    );
    expect(screen.getByText(readersCommand("main"))).toBeTruthy();
    expect(readersCommand("main")).toBe("rocky lineage-diff main --seed-from-head --output json");
  });
});
