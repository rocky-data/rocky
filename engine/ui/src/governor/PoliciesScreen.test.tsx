import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { JobStatus } from "@rocky-types/job_status";
import type { PolicyRulesOutput } from "@rocky-types/policy_show";
import { ApiError } from "../api";
import { READ_ONLY_REASON, WriteAccessProvider, type JobClient } from "../operator";
import { afterTenMinutes } from "../test/noPolling";
import { PoliciesScreen, budgetUsedUp, scopeParts, unfreezeCommand } from "./PoliciesScreen";

// No live capture of `GET /api/v1/policy` is in the fixture roster, so this
// one is written here, typed against the generated schema.
const SCOPE_ANY = { any: true, classifications: [], exclude_classifications: [], models: [], tags: {} };

const OUTPUT: PolicyRulesOutput = {
  command: "policy_show",
  version: "1.96.0",
  policy_version: 1,
  configured: true,
  default_agent_effect: "require_review",
  freeze_sources: { ledger: "read", markers: "not_configured" },
  freezes: [
    {
      source: "ledger",
      plan_id: "plan-1",
      principal: "agent",
      scope: "layer=gold",
      reason: "quarter close",
      since: "2026-12-07T09:00:00Z",
    },
  ],
  rules: [
    {
      id: 0,
      principal: "agent",
      capability: "apply",
      effect: "allow",
      scope: {
        any: false,
        layer: "silver",
        classifications: ["pii"],
        exclude_classifications: ["secret"],
        models: ["orders_*"],
        tags: { team: "core" },
        contracted: true,
        max_downstreams: 5,
      },
      verify_after: ["row_count", "not_null_id"],
      autonomy_budget: { failures: 3, window: "7d", used: 3 },
    },
    {
      id: 1,
      principal: "agent",
      capability: "schema_change.breaking",
      effect: "deny",
      scope: SCOPE_ANY,
      autonomy_budget: { failures: 2, window: "24h", used: 1 },
    },
    {
      id: 2,
      principal: "human",
      capability: "promote",
      effect: "require_review",
      scope: SCOPE_ANY,
    },
  ],
};

const EMPTY: PolicyRulesOutput = {
  ...OUTPUT,
  configured: false,
  rules: [],
  freezes: [],
  freeze_sources: { ledger: "not_consulted", markers: "not_consulted" },
};

function client(): JobClient & { submit: ReturnType<typeof vi.fn> } {
  const done: JobStatus = {
    job_id: "job-1",
    kind: "unfreeze",
    state: "succeeded",
    submitted_at: "2026-12-08T10:00:00Z",
    finished_at: "2026-12-08T10:00:01Z",
    result: undefined,
  };
  return {
    submit: vi.fn(async () => ({ job_id: "job-1" })),
    status: vi.fn(async () => done),
    cancel: vi.fn(),
  };
}

function operator(ui: React.ReactNode) {
  return <WriteAccessProvider value={{ kind: "operator", scope: "full", canApprove: true }}>{ui}</WriteAccessProvider>;
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe("PoliciesScreen", () => {
  it("lists the rules in file order, then the agent default as the last row", async () => {
    render(operator(<PoliciesScreen load={async () => OUTPUT} jobs={client()} />));
    const table = await screen.findByRole("table", { name: "Rules" });
    const rows = within(table).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(4);
    expect(rows.map((row) => within(row).getAllByRole("cell")[0].textContent)).toEqual(["0", "1", "2", "default"]);
    const last = within(rows[3]).getAllByRole("cell");
    expect(last[1].textContent).toBe("agent");
    expect(last[4].textContent).toBe("needs review");
  });

  it("marks a rule whose budget is used up amber, and says its allow now needs review", async () => {
    render(operator(<PoliciesScreen load={async () => OUTPUT} jobs={client()} />));
    const table = await screen.findByRole("table", { name: "Rules" });
    const [used, notUsed] = within(table).getAllByRole("row").slice(1);
    expect(used).toHaveAttribute("data-used-up");
    expect(used.className).toContain("bg-warn-soft");
    expect(used.textContent).toContain("now needs review");
    expect(used.textContent).toContain("3 of 3 failures in 7d (used up)");
    expect(notUsed).not.toHaveAttribute("data-used-up");
    expect(notUsed.textContent).toContain("1 of 2 failures in 24h");
  });

  it("shows a missing budget count as a grey dash with the reason, never 0", async () => {
    const output: PolicyRulesOutput = {
      ...OUTPUT,
      freeze_sources: { ledger: "local_mirror", markers: "read" },
      rules: [{ ...OUTPUT.rules[0], autonomy_budget: { failures: 3, window: "7d" } }],
    };
    render(operator(<PoliciesScreen load={async () => output} jobs={client()} />));
    const table = await screen.findByRole("table", { name: "Rules" });
    const row = within(table).getAllByRole("row")[1];
    expect(row).not.toHaveAttribute("data-used-up");
    const dash = within(row).getByRole("img", { name: /remote \[state\] backend/ });
    expect(dash.textContent).toBe("-");
    expect(row.textContent).not.toContain("0 of 3");
    // The freeze list from a local mirror can miss another server's freeze.
    expect(screen.getByRole("status").textContent).toContain("that this server could see");
    expect(screen.getByRole("note").textContent).toContain("can miss a change freeze");
  });

  it("puts the freezes in force first, with the status sentence above them", async () => {
    render(operator(<PoliciesScreen load={async () => OUTPUT} jobs={client()} />));
    const freezes = await screen.findByRole("region", { name: "Change freezes" });
    const rules = screen.getByRole("region", { name: "Rules" });
    const status = screen.getByRole("status");
    expect(status.compareDocumentPosition(freezes) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(freezes.compareDocumentPosition(rules) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(status.textContent).toBe(
      "3 rules; an agent gets needs review when none matches. 1 change freeze in force, and 1 rule has used up its autonomy budget.",
    );
    expect(freezes.textContent).toContain("quarter close");
    expect(freezes.textContent).toContain("layer=gold");
  });

  it("lifts a freeze through the unfreeze job after a confirm, then reads the policy again", async () => {
    const jobs = client();
    const load = vi.fn(async () => OUTPUT);
    render(operator(<PoliciesScreen load={load} jobs={jobs} />));
    const lift = await screen.findByRole("button", { name: "Lift change freeze: agent on layer=gold" });
    fireEvent.click(lift);
    expect(jobs.submit).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Confirm lift" }));
    await waitFor(() => expect(jobs.submit).toHaveBeenCalledWith("unfreeze", { principal: "agent", scope: "layer=gold" }));
    await waitFor(() => expect(load).toHaveBeenCalledTimes(2), { timeout: 4000 });
  });

  it("lifts an unreadable marker with no actor and scope any", () => {
    const marker = { source: "marker", freeze_id: "m-1", principal: null, scope: "any", reason: "unreadable body" };
    expect(unfreezeCommand(marker)).toBe("rocky policy unfreeze --scope any");
    expect(unfreezeCommand(OUTPUT.freezes[0])).toBe("rocky policy unfreeze --principal agent --scope 'layer=gold'");
  });

  it("shows the CLI command instead of the lift button on a read-only page", async () => {
    render(
      <WriteAccessProvider value={{ kind: "read_only", reason: READ_ONLY_REASON }}>
        <PoliciesScreen load={async () => OUTPUT} jobs={client()} />
      </WriteAccessProvider>,
    );
    const freezes = await screen.findByRole("region", { name: "Change freezes" });
    expect(within(freezes).queryByRole("button", { name: /Lift change freeze/ })).toBeNull();
    expect(freezes.textContent).toContain("rocky policy unfreeze --principal agent --scope 'layer=gold'");
  });

  it("with no [policy] block: no rules yet, the defaults, and freezes not read rather than zero", async () => {
    render(operator(<PoliciesScreen load={async () => EMPTY} jobs={client()} />));
    const status = await screen.findByRole("status");
    expect(status.textContent).toContain("No policy rules yet");
    expect(status.textContent).toContain("An agent gets needs review on every change, and a human is never gated.");
    const rules = screen.getByRole("region", { name: "Rules" });
    expect(rules.textContent).toContain("No rules yet.");
    expect(within(within(rules).getByRole("table")).getAllByRole("row")).toHaveLength(2);
    const freezes = screen.getByRole("region", { name: "Change freezes" });
    expect(within(freezes).getByRole("img", { name: /not read/ })).toBeInTheDocument();
    expect(freezes.textContent).not.toContain("No change freeze in force");
  });

  it("shows a refused read as the envelope", async () => {
    const refused = new ApiError(500, { code: "policy_unreadable", message: "cannot read the ledger" });
    render(operator(<PoliciesScreen load={async () => Promise.reject(refused)} jobs={client()} />));
    expect(await screen.findByText("policy_unreadable")).toBeInTheDocument();
  });

  it("reads once and does not poll", async () => {
    const load = vi.fn(async () => OUTPUT);
    await afterTenMinutes(() => render(operator(<PoliciesScreen load={load} jobs={client()} />)));
    expect(load).toHaveBeenCalledTimes(1);
  });
});

describe("scopeParts", () => {
  it("says every condition, and the downstream ceiling last", () => {
    expect(scopeParts(OUTPUT.rules[0].scope)).toEqual([
      "layer=silver",
      "model=orders_*",
      "tag=team=core",
      "classification=pii",
      "not classification=secret",
      "contracted",
      "at most 5 downstream models",
    ]);
    expect(scopeParts(SCOPE_ANY)).toEqual(["every model"]);
  });

  it("shows each engine condition once, however many globs, tags or classifications it holds", () => {
    expect(
      scopeParts({
        any: false,
        models: ["orders_*", "fct_*"],
        tags: { team: "core", pii: "" },
        classifications: ["pii", "phi"],
        exclude_classifications: ["secret", "restricted"],
      }),
    ).toEqual([
      "model=orders_* or fct_*",
      "tag=team=core and tag=pii",
      "classification=pii or phi",
      "not classification=secret or restricted",
    ]);
  });
});

describe("budgetUsedUp", () => {
  it("is false when the count is unknown", () => {
    expect(budgetUsedUp({ ...OUTPUT.rules[0], autonomy_budget: { failures: 1, window: "7d", used: null } })).toBe(false);
    expect(budgetUsedUp(OUTPUT.rules[0])).toBe(true);
    expect(budgetUsedUp(OUTPUT.rules[2])).toBe(false);
  });
});
