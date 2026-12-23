import { UI_BASE } from "../router";

/** The review lane's root, or one plan's detail page. */
export function reviewPath(planId?: string): string {
  return planId ? `${UI_BASE}/review/${encodeURIComponent(planId)}` : `${UI_BASE}/review`;
}

/** A change page's tabs: the change itself, and what it would impact. */
export type ChangeTab = "overview" | "impact";

/** One tab of a change page: `/ui/review/{plan_id}` or `/ui/review/{plan_id}/impact`. */
export function changeTabPath(planId: string, tab: ChangeTab): string {
  return tab === "overview" ? reviewPath(planId) : `${reviewPath(planId)}/impact`;
}

/** The tab a third address segment names; anything else is the overview. */
export function changeTabFromSegment(segment: string | undefined): ChangeTab {
  return segment === "impact" ? "impact" : "overview";
}
