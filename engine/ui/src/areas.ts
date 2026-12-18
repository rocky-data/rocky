/**
 * The shell's thirteen areas, and which one a path belongs to.
 *
 * An area either opens a screen that exists or is disabled with its reason.
 * No route was renamed for the sidebar: deep links, the link helpers in
 * `router.ts` and the docs' screenshot script all navigate by address. Catalog,
 * Runs, Quality and Settings came later, each with a lane of its own.
 */

import type { ComponentType, SVGProps } from "react";
import {
  BeakerIcon,
  BellAlertIcon,
  BookOpenIcon,
  CalendarDaysIcon,
  ClipboardDocumentCheckIcon,
  Cog6ToothIcon,
  CpuChipIcon,
  CubeIcon,
  FolderIcon,
  PlayCircleIcon,
  ScaleIcon,
  ShieldCheckIcon,
  Squares2X2Icon,
} from "@heroicons/react/24/outline";
import { GOVERNOR_TABS, governorAreaOf, governorTabFromSegment } from "./governor/tabs";
import { UI_BASE, laneFromPath, segmentsFromPath } from "./router";

/** An area's icon: decorative, beside the name that carries the meaning. */
export type AreaIcon = ComponentType<SVGProps<SVGSVGElement>>;

export type AreaId =
  | "needs-you"
  | "projects"
  | "estate"
  | "catalog"
  | "runs"
  | "scheduler"
  | "quality"
  | "review"
  | "policies"
  | "products"
  | "governance"
  | "agents"
  | "settings";

export type Area =
  | {
      readonly id: AreaId;
      readonly label: string;
      readonly icon: AreaIcon;
      readonly kind: "link";
      readonly href: string;
    }
  | {
      readonly id: AreaId;
      readonly label: string;
      readonly icon: AreaIcon;
      readonly kind: "disabled";
      readonly reason: string;
    };

/**
 * In the order of the design brief. Each disabled reason says what is true
 * today, and where to look instead when something exists elsewhere: a route
 * with no page is not the same as nothing at all.
 */
export const AREAS: readonly Area[] = [
  {
    id: "needs-you",
    label: "Inbox",
    icon: BellAlertIcon,
    kind: "link",
    href: `${UI_BASE}/governor/brief`,
  },
  {
    id: "projects",
    label: "Projects",
    icon: FolderIcon,
    kind: "disabled",
    reason: "One project for now: the one this server runs.",
  },
  { id: "estate", label: "Project", icon: Squares2X2Icon, kind: "link", href: `${UI_BASE}/estate` },
  { id: "catalog", label: "Catalog", icon: BookOpenIcon, kind: "link", href: `${UI_BASE}/catalog` },
  { id: "runs", label: "Runs", icon: PlayCircleIcon, kind: "link", href: `${UI_BASE}/runs` },
  {
    id: "scheduler",
    label: "Scheduler",
    icon: CalendarDaysIcon,
    kind: "link",
    href: `${UI_BASE}/scheduler`,
  },
  { id: "quality", label: "Quality", icon: BeakerIcon, kind: "link", href: `${UI_BASE}/quality` },
  {
    id: "review",
    label: "Changes",
    icon: ClipboardDocumentCheckIcon,
    kind: "link",
    href: `${UI_BASE}/review`,
  },
  {
    id: "policies",
    label: "Policies",
    icon: ShieldCheckIcon,
    kind: "link",
    href: `${UI_BASE}/governor/policies`,
  },
  {
    id: "products",
    label: "Data products",
    icon: CubeIcon,
    kind: "link",
    href: `${UI_BASE}/governor/products`,
  },
  {
    id: "governance",
    label: "Oversight",
    icon: ScaleIcon,
    kind: "link",
    href: `${UI_BASE}/governor/scorecard`,
  },
  {
    id: "agents",
    label: "Agents & Clusters",
    icon: CpuChipIcon,
    kind: "disabled",
    reason: "No page yet. Agent activity is on Oversight.",
  },
  {
    id: "settings",
    label: "Settings",
    icon: Cog6ToothIcon,
    kind: "link",
    href: `${UI_BASE}/settings`,
  },
];

/**
 * The sidebar's sections, in order. Each lists only areas that open a screen
 * today: a group never holds a disabled area, so no entry is a dead link.
 * Settings is in its own group, last, apart from the work and the data.
 */
export const AREA_GROUPS: readonly {
  readonly id: string;
  readonly label: string;
  readonly areas: readonly AreaId[];
}[] = [
  { id: "work", label: "Work", areas: ["needs-you", "review"] },
  { id: "data", label: "Data", areas: ["estate", "catalog", "runs", "scheduler", "quality", "products"] },
  { id: "govern", label: "Govern", areas: ["governance", "policies"] },
  { id: "system", label: "System", areas: ["settings"] },
];

/** The disclosure that folds the areas that open nothing yet. */
export const NOT_YET_HEADING = "No page yet";

/**
 * Whether an area's screen carries its own tab bar. Governance does: its
 * Scorecard, Custody and Audit tabs; Quality does too: Tests and Freshness;
 * Settings, with its four; and Project (the estate): Overview, Problems and Maintenance. There the tab is the current page, and
 * the sidebar entry is only the current section — two `aria-current="page"`
 * marks on one page would tell a screen reader two different things are it.
 */
export function areaHasTabs(id: AreaId): boolean {
  if (id === "quality" || id === "settings" || id === "estate") return true;
  return GOVERNOR_TABS.filter((tab) => tab.area === id).length > 1;
}

/**
 * The area a path belongs to. It follows the lane router, so an unknown path
 * is Estate, as it always was; inside the governor lane it follows the lane's
 * own tab rule, so a bare `/ui/governor` is Needs you, because it opens the
 * brief.
 */
export function areaFromPath(pathname: string): AreaId {
  switch (laneFromPath(pathname)) {
    case "estate":
      return "estate";
    case "review":
      return "review";
    case "catalog":
      return "catalog";
    case "runs":
      return "runs";
    case "quality":
      return "quality";
    case "settings":
      return "settings";
    case "scheduler":
      return "scheduler";
    case "governor":
      return governorAreaOf(governorTabFromSegment(segmentsFromPath(pathname)[1]));
  }
}
