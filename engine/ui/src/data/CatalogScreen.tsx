import { useState, type MouseEvent } from "react";
import type { AssetKind, CatalogAsset, CatalogOutput } from "@rocky-types/catalog";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { EmptyState, Missing, ScreenHeader } from "../components";
import { useResource } from "../estate/useResource";
import { formatInstant } from "../format";
import { estateModelPath, navigateTo } from "../router";
import { DATA_TABLE, NotRead, Section, Stat, StatusSentence, plural } from "./shared";

export type CatalogLoader = () => Promise<CatalogOutput>;

export const defaultCatalogLoader: CatalogLoader = () => apiGet<CatalogOutput>("catalog");

/** An asset kind in words. No default arm: a new variant is a type error. */
export function kindLabel(kind: AssetKind): string {
  switch (kind) {
    case "Source":
      return "source";
    case "Model":
      return "model";
    case "View":
      return "view";
    case "MaterializedView":
      return "materialized view";
  }
}

/** Every kind but a source is a compiled model the Project screen can open. */
function opensAsModel(asset: CatalogAsset): boolean {
  return asset.kind !== "Source";
}

/** Whether an asset matches the filter text: its name, its table or its description. */
export function matchesFilter(asset: CatalogAsset, filter: string): boolean {
  const needle = filter.trim().toLowerCase();
  if (needle === "") return true;
  return [asset.model_name, asset.fqn, asset.intent ?? ""].some((field) => field.toLowerCase().includes(needle));
}

function ownerOf(asset: CatalogAsset): string | null {
  const g = asset.governance;
  return g?.owner_name ?? g?.owner_email ?? g?.group ?? null;
}

/**
 * The catalog, from `GET /api/v1/catalog`: every model and source the server
 * compiled, with columns and column-level lineage. It reads no warehouse; run
 * times come from the state store. Read once when the screen opens.
 */
export function CatalogScreen({ load = defaultCatalogLoader, now }: { load?: CatalogLoader; now?: number }) {
  const catalog = useResource(load, [load]);
  return (
    <div className="space-y-4">
      <ScreenHeader
        title="Catalog"
        detail="Every model and source Rocky knows, with columns, owners and lineage."
      />
      {catalog.kind === "loading" && <p className="text-sm text-muted">Loading the catalog…</p>}
      {(catalog.kind === "refused" || catalog.kind === "unreachable") && (
        <NotRead resource={catalog} what="the catalog" />
      )}
      {catalog.kind === "ready" && <CatalogBody output={catalog.value} now={now} />}
    </div>
  );
}

function CatalogBody({ output, now }: { output: CatalogOutput; now?: number }) {
  const [filter, setFilter] = useState("");
  const { stats, assets, edges } = output;
  if (assets.length === 0) {
    return <EmptyState title="No assets" detail="The compiled project has no model and no source." />;
  }
  const sources = assets.filter((a) => a.kind === "Source").length;
  const models = assets.length - sources;
  const typed = assets.reduce((n, a) => n + a.columns.filter((c) => c.data_type != null && c.data_type !== "").length, 0);
  const high = edges.filter((e) => e.confidence === "High").length;
  const shown = assets.filter((a) => matchesFilter(a, filter));
  // Without the run history the build times are unknown, not absent.
  // The engine reads only the newest runs, so "never built" is not known.
  const scope = output.run_scope;
  const runsRead = scope == null ? 0 : scope.production_runs + scope.unrecorded_runs + scope.excluded_runs;
  const builtReason =
    scope == null
      ? "the run history could not be read, so the last build is not known"
      : `no successful production run of this asset in the newest ${plural(runsRead, "run", "runs")} read`;

  return (
    <div className="space-y-6">
      <StatusSentence tone={stats.assets_with_star > 0 || stats.orphan_columns > 0 ? "warn" : "ok"}>
        {`${plural(stats.asset_count, "asset", "assets")} and ${plural(stats.edge_count, "column link", "column links")}, built ${formatInstant(output.generated_at, now)}.`}
        {stats.assets_with_star > 0 &&
          ` ${plural(stats.assets_with_star, "asset uses", "assets use")} SELECT *, so its column lineage is inferred, not parsed.`}
        {stats.orphan_columns > 0 && ` ${plural(stats.orphan_columns, "column has", "columns have")} no producing link.`}
      </StatusSentence>

      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <Stat label="Assets" value={stats.asset_count} sub={`${plural(models, "model", "models")} · ${plural(sources, "source", "sources")}`} />
        <Stat label="Columns" value={stats.column_count} sub={`${typed} with a type`} />
        <Stat label="Column links" value={stats.edge_count} sub={`high confidence: ${high}`} />
        <Stat
          label="Use SELECT *"
          value={stats.assets_with_star}
          sub="lineage less precise"
          tone={stats.assets_with_star > 0 ? "warn" : "none"}
        />
      </div>

      <Section label="Assets" detail="Open a model to see its detail on the Project screen. A source has no model page.">
        <div className="flex items-center gap-2">
          <label htmlFor="catalog-filter" className="text-sm text-ink-2">
            Filter
          </label>
          <input
            id="catalog-filter"
            type="search"
            value={filter}
            onChange={(event) => setFilter(event.target.value)}
            placeholder="name, table or description"
            className="h-9 w-full max-w-sm rounded-ctl border border-line bg-surface px-2 text-sm text-ink placeholder:text-muted"
          />
        </div>
        {shown.length === 0 ? (
          <p className="text-sm text-ink-2">No asset matches “{filter}”.</p>
        ) : (
          <div className={DATA_TABLE.scroller} tabIndex={0} role="group" aria-label="Assets, scrollable">
            <table className={DATA_TABLE.table} aria-label="Assets">
              <thead className={DATA_TABLE.head}>
                <tr>
                  {["Name", "Kind", "Columns", "Lineage", "Owner", "Built"].map((c) => (
                    <th key={c} scope="col" className={DATA_TABLE.th}>
                      {c}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {shown.map((asset) => {
                  const owner = ownerOf(asset);
                  return (
                    <tr key={`${asset.kind}:${asset.model_name}`} className={DATA_TABLE.row}>
                      <td className={DATA_TABLE.td}>
                        {opensAsModel(asset) ? <ModelLink name={asset.model_name} /> : <span className="font-mono">{asset.model_name}</span>}
                        {asset.intent && <div className="text-xs text-muted">{asset.intent}</div>}
                      </td>
                      <td className={DATA_TABLE.td}>{kindLabel(asset.kind)}</td>
                      <td className={`${DATA_TABLE.td} tabular-nums`}>{asset.columns.length}</td>
                      <td className={`${DATA_TABLE.td} tabular-nums`}>
                        {asset.upstream_models.length} up · {asset.downstream_models.length} down
                      </td>
                      <td className={DATA_TABLE.td}>
                        {owner ?? <Missing reason="the model declares no group or owner" />}
                      </td>
                      <td className={DATA_TABLE.td}>
                        {asset.kind === "Source" ? (
                          <Missing reason="a source is loaded outside Rocky, so Rocky records no build" />
                        ) : asset.last_materialized_at ? (
                          formatInstant(asset.last_materialized_at, now)
                        ) : (
                          <Missing reason={builtReason} />
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
        <p className="text-xs text-muted">
          {shown.length === assets.length
            ? plural(assets.length, "asset", "assets")
            : `${shown.length} of ${plural(assets.length, "asset", "assets")} match the filter`}
          {output.run_scope != null && output.run_scope.excluded_runs > 0 &&
            `. Build times count production runs only: ${plural(output.run_scope.excluded_runs, "shadow or branch run was", "shadow or branch runs were")} left out`}
          .
        </p>
      </Section>

      <div className="space-y-1">
        <p className="text-xs text-muted">
          The same data on the command line. The CLI also writes it to <code>.rocky/catalog/catalog.json</code>:
        </p>
        <CommandBlock command="rocky catalog --output json" />
      </div>
    </div>
  );
}

function ModelLink({ name }: { name: string }) {
  const href = estateModelPath(name);
  return (
    <a
      href={href}
      onClick={(event: MouseEvent<HTMLAnchorElement>) => {
        event.preventDefault();
        navigateTo(href);
      }}
      className="font-mono text-accent-ink underline-offset-2 hover:underline"
    >
      {name}
    </a>
  );
}
