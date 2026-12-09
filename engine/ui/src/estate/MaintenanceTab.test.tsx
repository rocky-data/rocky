import { fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { GcReportOutput } from "@rocky-types/gc";
import type { RetentionStatusOutput } from "@rocky-types/retention_status";
import { ApiError } from "../api";
import { CONSENT_HEADER } from "../data/FreshnessTab";
import { projectTabFromSegment } from "./EstateScreen";
import { GC_PLAN_COMMAND, MaintenanceTab, formatBytes, retentionRows } from "./MaintenanceTab";

// The declared read: `warehouse_days` is never set, and the engine's
// `in_sync` is false for every declared model. Keys left out, as the server
// sends them (`skip_serializing_if`).
const DECLARED = {
  command: "retention-status",
  version: "1",
  models: [
    { model: "orders", configured_days: 30, in_sync: false },
    { model: "users", configured_days: 90, in_sync: false },
    { model: "events", configured_days: 7, in_sync: false },
    { model: "scratch", in_sync: true },
  ],
} as unknown as RetentionStatusOutput;

const DRIFT = {
  command: "retention-status",
  version: "1",
  models: [
    { model: "orders", configured_days: 30, warehouse_days: 14, in_sync: false },
    { model: "users", configured_days: 90, warehouse_days: 90, in_sync: true },
    { model: "events", configured_days: 7, in_sync: false },
  ],
} as unknown as RetentionStatusOutput;

const check = (name: string, passed: boolean) => ({ check: name, passed, detail: `${name} detail` });

const GC = {
  command: "gc",
  version: "1",
  artifact_count: 2,
  derivable_count: 1,
  derivable_bytes: 2048,
  derivable_pct: 50,
  managed_bytes: 4096,
  min_age_days: 7,
  read_tracking_available: false,
  notes: ["refcounts see Rocky's pointers only"],
  candidates: [
    {
      blake3_hash: "a".repeat(64),
      model_name: "orders",
      size_bytes: 2048,
      written_at: "2026-11-01T00:00:00Z",
      refcount: 1,
      run_id: "run-1",
      derivable: true,
      checks: [check("recipe_recorded", true), check("age_threshold", true)],
      rebuild_cost: { estimated: true, source_duration_ms: 10 },
    },
    {
      blake3_hash: "b".repeat(64),
      model_name: "users",
      size_bytes: 2048,
      written_at: "2026-11-30T00:00:00Z",
      refcount: 2,
      run_id: "run-2",
      derivable: false,
      checks: [check("recipe_recorded", true), check("unreferenced", false)],
      rebuild_cost: { estimated: true, source_duration_ms: 10 },
    },
  ],
} as unknown as GcReportOutput;

const EMPTY_GC = { ...GC, artifact_count: 0, derivable_count: 0, derivable_bytes: 0, managed_bytes: 0, derivable_pct: null, candidates: [] } as unknown as GcReportOutput;

const refused = () =>
  Promise.reject(new ApiError(503, { code: "engine_not_ready", message: "no compile", remediation_hint: null } as never));

function renderTab(overrides: Partial<Parameters<typeof MaintenanceTab>[0]> = {}) {
  const drift = vi.fn(async () => DRIFT);
  render(
    <MaintenanceTab
      loadRetention={async () => DECLARED}
      loadRetentionDrift={drift}
      loadGc={async () => GC}
      now={Date.parse("2026-12-08T00:00:00Z")}
      {...overrides}
    />,
  );
  return drift;
}

describe("MaintenanceTab, retention", () => {
  it("does not read the warehouse on load and marks nothing out of sync", async () => {
    const drift = renderTab();
    const table = await screen.findByRole("region", { name: "Retention by model" });
    expect(drift).not.toHaveBeenCalled();
    const rows = within(table).getAllByRole("row").slice(1);
    // `scratch` declares no retention, so it is not a row.
    expect(rows).toHaveLength(3);
    for (const row of rows) {
      expect(row).toHaveAttribute("data-comparison", "not_read");
      expect(within(row).getByRole("img")).toHaveAccessibleName(/not read from the warehouse yet/);
    }
    expect(screen.getByRole("status")).toHaveTextContent("3 models declare a retention, not yet compared");
    expect(screen.getByText("1 model declares no retention.")).toBeInTheDocument();
  });

  it("reads the warehouse on the press, and only a differing number is amber", async () => {
    const drift = renderTab();
    await screen.findByRole("region", { name: "Retention by model" });
    fireEvent.click(screen.getByRole("button", { name: "Read from the warehouse" }));
    expect(drift).toHaveBeenCalledTimes(1);
    await screen.findByRole("button", { name: "Read again" });
    const rows = within(screen.getByRole("region", { name: "Retention by model" })).getAllByRole("row").slice(1);
    expect(rows.map((row) => row.getAttribute("data-comparison"))).toEqual(["out_of_sync", "not_compared", "in_sync"]);
    expect(rows[0]).toHaveTextContent("orders");
    expect(rows[0]).toHaveClass("bg-warn-soft");
    expect(rows[1]).not.toHaveClass("bg-warn-soft");
    expect(within(rows[1]).getByRole("img")).toHaveAccessibleName(/no retention probe/);
    expect(screen.getByRole("status")).toHaveTextContent("1 model's retention differs from the warehouse. 1 model was not compared.");
    expect(screen.getByRole("status")).toHaveAttribute("data-tone", "warn");
  });

  it("shows a refused warehouse read as itself and keeps the declared rows", async () => {
    renderTab({ loadRetentionDrift: refused, loadGc: async () => EMPTY_GC });
    await screen.findByRole("region", { name: "Retention by model" });
    fireEvent.click(screen.getByRole("button", { name: "Read from the warehouse" }));
    expect(await screen.findByText(/refused the warehouse read/)).toBeInTheDocument();
    const rows = within(screen.getByRole("region", { name: "Retention by model" })).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(3);
    for (const row of rows) {
      expect(row).toHaveAttribute("data-comparison", "not_read");
      expect(within(row).getByRole("img")).toHaveAttribute("title", "the engine refused the warehouse read");
    }
    expect(screen.getByRole("status")).not.toHaveTextContent(/in sync|matches/);
  });

  it("never calls an all-empty warehouse read in sync", async () => {
    const allEmpty = { ...DRIFT, models: DRIFT.models.map(({ model, configured_days }) => ({ model, configured_days, in_sync: false })) };
    renderTab({ loadRetentionDrift: async () => allEmpty as unknown as RetentionStatusOutput, loadGc: async () => EMPTY_GC });
    await screen.findByRole("region", { name: "Retention by model" });
    fireEvent.click(screen.getByRole("button", { name: "Read from the warehouse" }));
    await screen.findByRole("button", { name: "Read again" });
    expect(screen.getByRole("status")).toHaveTextContent("The warehouse gave no retention value to compare.");
    expect(screen.getByRole("status")).toHaveAttribute("data-tone", "none");
  });

  it("names an unread declared retention instead of counting zero", async () => {
    renderTab({ loadRetention: refused });
    expect(await screen.findByText(/so the declared retention was not read/)).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("The declared retention was not read.");
    expect(screen.queryByText(/No model declares a retention/)).not.toBeInTheDocument();
  });
});

describe("MaintenanceTab, derivable artifacts", () => {
  it("lists ledger artifacts and shows the CLI step, with no write button", async () => {
    renderTab();
    const table = await screen.findByRole("region", { name: "Ledger artifacts" });
    const rows = within(table).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(2);
    expect(rows[0]).toHaveTextContent("derivable");
    expect(rows[1]).toHaveTextContent("kept");
    expect(rows[1]).toHaveTextContent("unreferenced");
    expect(screen.getByText(GC_PLAN_COMMAND)).toBeInTheDocument();
    expect(screen.getByText(/ledger artifacts, not warehouse tables/)).toBeInTheDocument();
    const buttons = screen.getAllByRole("button").map((b) => b.textContent);
    expect(buttons.filter((name) => /delete|reclaim|apply/i.test(name ?? ""))).toEqual([]);
    expect(screen.getByRole("status")).toHaveTextContent("1 ledger artifact is derivable (2.0 KiB).");
    expect(screen.getByText(/does not mean safe to delete/)).toBeInTheDocument();
    expect(screen.queryByText(/could be reclaimed|reclaimable/i)).not.toBeInTheDocument();
  });

  it("names an unread ledger and shows no plan command", async () => {
    renderTab({ loadGc: refused });
    expect(await screen.findByText(/so the artifact ledger was not read/)).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("The artifact ledger was not read.");
    expect(screen.queryByText(GC_PLAN_COMMAND)).not.toBeInTheDocument();
  });
});

describe("retentionRows", () => {
  it("ignores the engine's in_sync and a model with no declared retention", () => {
    const rows = retentionRows(DECLARED.models, null);
    expect(rows.map((row) => row.model)).toEqual(["events", "orders", "users"]);
    expect(rows.every((row) => row.comparison === "not_read")).toBe(true);
  });
});

describe("formatBytes", () => {
  it("prints each unit", () => {
    expect(formatBytes(512)).toBe("512 B");
    expect(formatBytes(1536)).toBe("1.5 KiB");
    expect(formatBytes(3 * 1024 * 1024)).toBe("3.0 MiB");
    expect(formatBytes(2 * 1024 * 1024 * 1024)).toBe("2.00 GiB");
  });
});

describe("projectTabFromSegment", () => {
  it("knows Maintenance", () => {
    expect(projectTabFromSegment("maintenance")).toBe("maintenance");
  });
});

describe("MaintenanceTab, what leaves the page", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("reads the two local routes on open without consent, and the warehouse only on the press, with it", async () => {
    const calls: { url: string; headers: Record<string, string> }[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init: RequestInit) => {
        calls.push({ url, headers: init.headers as Record<string, string> });
        const body = url.includes("gc/derivable") ? GC : url.includes("drift=true") ? DRIFT : DECLARED;
        return new Response(JSON.stringify(body), { status: 200 });
      }),
    );
    render(<MaintenanceTab />);
    await screen.findByRole("region", { name: "Ledger artifacts" });
    await screen.findByRole("region", { name: "Retention by model" });
    expect(calls.map((c) => c.url).sort()).toEqual(["/api/v1/gc/derivable", "/api/v1/retention"]);
    for (const call of calls) expect(call.headers[CONSENT_HEADER]).toBeUndefined();

    fireEvent.click(screen.getByRole("button", { name: "Read from the warehouse" }));
    await screen.findByRole("button", { name: "Read again" });
    expect(calls).toHaveLength(3);
    expect(calls[2].url).toBe("/api/v1/retention?drift=true");
    expect(calls[2].headers[CONSENT_HEADER]).toBe("true");
  });
});
