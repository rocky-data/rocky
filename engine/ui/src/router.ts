/**
 * The shell's client router: eight lanes under `/ui/`, each with optional
 * sub-routes (`/ui/governor/scorecard`). The server answers the shell for
 * every `/ui/*` path (U2-P1), so a deep link loads; in the page, a route
 * change is a `pushState`, not a reload. The sidebar's thirteen areas sit on
 * top of these lanes (`areas.ts`); no route changed for them.
 */

import { useEffect, useState } from "react";

export const UI_BASE = "/ui";

export type Lane = "estate" | "review" | "governor" | "catalog" | "runs" | "quality" | "settings" | "scheduler";

const LANES: readonly Lane[] = ["estate", "review", "governor", "catalog", "runs", "quality", "settings", "scheduler"];

/** The segments after `/ui`, empty for the shell's root. */
export function segmentsFromPath(pathname: string): string[] {
  const rest = pathname.startsWith(UI_BASE) ? pathname.slice(UI_BASE.length) : pathname;
  return rest.split("/").filter((s) => s.length > 0);
}

/** The lane a path selects. Anything unknown, including `/ui/`, is the estate. */
export function laneFromPath(pathname: string): Lane {
  const first = segmentsFromPath(pathname)[0];
  return LANES.find((lane) => lane === first) ?? "estate";
}

/** The segment after the lane, or `null`: `/ui/governor/scorecard` → `scorecard`. */
export function subpathFromPath(pathname: string): string | null {
  return segmentsFromPath(pathname)[1] ?? null;
}

export function pathForLane(lane: Lane, subpath?: string): string {
  return subpath ? `${UI_BASE}/${lane}/${subpath}` : `${UI_BASE}/${lane}`;
}

/** Change route without a reload; the hooks below hear the event. */
export function navigateTo(path: string, win: Window = window): void {
  win.history.pushState(null, "", path);
  win.dispatchEvent(new PopStateEvent("popstate"));
}

/** The address bar's path, following `navigateTo` and Back/Forward. */
export function usePathname(): string {
  const [pathname, setPathname] = useState(() => window.location.pathname);
  useEffect(() => {
    const onChange = () => setPathname(window.location.pathname);
    window.addEventListener("popstate", onChange);
    return () => window.removeEventListener("popstate", onChange);
  }, []);
  return pathname;
}

/** The current lane, following the address bar and `navigateTo`. */
export function useLane(): Lane {
  return laneFromPath(usePathname());
}

/** The current sub-route within the lane, following the address bar. */
export function useSubpath(): string | null {
  return subpathFromPath(usePathname());
}

/** Every segment after `/ui`, following the address bar: `[lane, screen, ...rest]`. */
export function useSegments(): string[] {
  return segmentsFromPath(usePathname());
}

/** The custody screen for a subject: a model name, a run id, a plan id or a custody id. */
export function custodyPath(subject: string): string {
  return `${UI_BASE}/governor/custody/${encodeURIComponent(subject)}`;
}

/**
 * The audit ledger, whole or scoped to one product's output model.
 *
 * A product is not a custody subject — custody resolves a model, a run or a
 * plan id, and `product:<name>` is none of those (#2003). The ledger scoped by
 * `?product=` is what the engine can actually answer about a product, so this
 * is where a product's decisions are linked from.
 */
export function auditPath(product?: string | null): string {
  return product
    ? `${UI_BASE}/governor/audit/${encodeURIComponent(product)}`
    : `${UI_BASE}/governor/audit`;
}

/**
 * The Project screen with one model's detail open. The model view has no
 * route of its own; the estate opens the model this query names.
 */
export function estateModelPath(model: string): string {
  return `${UI_BASE}/estate?model=${encodeURIComponent(model)}`;
}

/** The model a `?model=` query names, or `null`. */
export function modelFromSearch(search: string): string | null {
  const model = new URLSearchParams(search).get("model");
  return model !== null && model !== "" ? model : null;
}
