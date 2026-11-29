import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import type { CatalogAsset, CatalogOutput } from "@rocky-types/catalog";
import { ApiError } from "../api";
import { afterTenMinutes } from "../test/noPolling";
import { CatalogScreen } from "./CatalogScreen";

const NOW = Date.parse("2026-11-25T23:00:00Z");

function asset(over: Partial<CatalogAsset>): CatalogAsset {
  return {
    model_name: "m",
    fqn: "demo.main.m",
    kind: "Model",
    columns: [],
    upstream_models: [],
    downstream_models: [],
    ...over,
  };
}

const CATALOG: CatalogOutput = {
  command: "catalog",
  version: "1.0.0",
  config_hash: "abc",
  generated_at: "2026-11-25T22:02:00Z",
  project_name: "demo",
  run_scope: { excluded_runs: 2, production_runs: 5, unrecorded_runs: 0, unrecorded_runs_counted: true },
  stats: { asset_count: 3, assets_with_star: 1, column_count: 9, duration_ms: 4, edge_count: 7, orphan_columns: 0 },
  edges: [
    { source_model: "raw_orders", source_column: "id", target_model: "stg_orders", target_column: "id", transform: "direct", confidence: "High" },
    { source_model: "stg_orders", source_column: "id", target_model: "fct_revenue", target_column: "id", transform: "direct", confidence: "Medium" },
  ],
  assets: [
    asset({
      model_name: "fct_revenue",
      fqn: "demo.gold.fct_revenue",
      intent: "Revenue per customer",
      columns: [{ name: "id", data_type: "BIGINT" }, { name: "total" }],
      upstream_models: ["stg_orders"],
      governance: { access: "public", owner_name: "data team" },
      last_materialized_at: "2026-11-25T22:02:00Z",
    }),
    asset({
      model_name: "stg_orders",
      fqn: "demo.silver.stg_orders",
      kind: "View",
      columns: [{ name: "id", data_type: "BIGINT" }],
      upstream_models: ["raw_orders"],
      downstream_models: ["fct_revenue", "x"],
    }),
    asset({ model_name: "raw_orders", fqn: "shop_db.raw_orders", kind: "Source", columns: [{ name: "id", data_type: "INT" }] }),
  ],
};

function card(label: string): HTMLElement {
  return screen.getByText(label, { selector: "div" }).parentElement as HTMLElement;
}

describe("CatalogScreen", () => {
  it("maps the stats and the assets into the cards", async () => {
    render(<CatalogScreen load={async () => CATALOG} now={NOW} />);
    await screen.findByRole("table", { name: "Assets" });
    expect(within(card("Assets")).getByText("3")).toBeInTheDocument();
    expect(within(card("Assets")).getByText("2 models · 1 source")).toBeInTheDocument();
    expect(within(card("Columns")).getByText("9")).toBeInTheDocument();
    expect(within(card("Columns")).getByText("3 with a type")).toBeInTheDocument();
    expect(within(card("Column links")).getByText("7")).toBeInTheDocument();
    expect(within(card("Column links")).getByText("high confidence: 1")).toBeInTheDocument();
    expect(within(card("Use SELECT *")).getByText("1")).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("3 assets and 7 column links");
    expect(screen.getByRole("status")).toHaveTextContent("1 asset uses SELECT *");
  });

  it("links a model to its view on the Project screen, and a source to nothing", async () => {
    render(<CatalogScreen load={async () => CATALOG} now={NOW} />);
    const table = await screen.findByRole("table", { name: "Assets" });
    expect(within(table).getByRole("link", { name: "fct_revenue" })).toHaveAttribute("href", "/ui/estate?model=fct_revenue");
    expect(within(table).getByRole("link", { name: "stg_orders" })).toHaveAttribute("href", "/ui/estate?model=stg_orders");
    expect(within(table).queryByRole("link", { name: "raw_orders" })).toBeNull();
    const first = within(within(table).getAllByRole("row")[1]).getAllByRole("cell").map((c) => c.textContent);
    expect(first.slice(1, 5)).toEqual(["model", "2", "1 up · 0 down", "data team"]);
    // No owner is a dash with its reason.
    const second = within(table).getAllByRole("row")[2];
    expect(within(second).getByRole("img", { name: /declares no group or owner/ })).toBeInTheDocument();
    expect(screen.getByText(/2 shadow or branch runs were left out/)).toBeInTheDocument();
    // The engine read only the newest runs: 5 production + 2 left out.
    expect(within(second).getByRole("img", { name: /no successful production run of this asset in the newest 7 runs read/ })).toBeInTheDocument();
  });

  it("says the build time is unknown when the run history was not read, not that it never ran", async () => {
    const unread: CatalogOutput = { ...CATALOG, run_scope: null };
    render(<CatalogScreen load={async () => unread} now={NOW} />);
    const table = await screen.findByRole("table", { name: "Assets" });
    const stg = within(table).getAllByRole("row")[2];
    expect(within(stg).getByRole("img", { name: /run history could not be read/ })).toBeInTheDocument();
  });

  it("filters the assets on the page without reading again", async () => {
    const load = vi.fn(async () => CATALOG);
    render(<CatalogScreen load={load} now={NOW} />);
    const table = await screen.findByRole("table", { name: "Assets" });
    fireEvent.change(screen.getByLabelText("Filter"), { target: { value: "revenue" } });
    expect(within(table).getAllByRole("row")).toHaveLength(2);
    expect(screen.getByText(/1 of 3 assets match the filter/)).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText("Filter"), { target: { value: "nothing-like-it" } });
    expect(screen.getByText(/No asset matches/)).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(1);
  });

  it("shows a refused read as the refusal, never as zero assets", async () => {
    render(
      <CatalogScreen
        load={async () => {
          throw new ApiError(503, { code: "engine_not_ready", message: "compiling" });
        }}
      />,
    );
    expect(await screen.findByRole("alert")).toHaveTextContent("503 engine_not_ready");
    expect(screen.queryByText("Assets", { selector: "div" })).toBeNull();
    expect(screen.queryByText("0")).toBeNull();
    expect(screen.queryByText("No assets")).toBeNull();
  });

  it("reads once and never polls", async () => {
    const load = vi.fn(async () => CATALOG);
    await afterTenMinutes(() => render(<CatalogScreen load={load} now={NOW} />));
    expect(screen.getByRole("table", { name: "Assets" })).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(1);
  });
});
