import { ScreenHeader } from "../components";
import { navigateTo, pathForLane, useSubpath } from "../router";
import { FreshnessTab, defaultFreshnessLoader, type FreshnessLoader } from "./FreshnessTab";
import { defaultRunsLoader, type RunsLoader } from "./shared";
import { TestsTab } from "./TestsTab";

export const QUALITY_TABS = [
  { id: "tests", label: "Tests", path: pathForLane("quality"), producer: "GET /api/v1/runs (test_results)" },
  {
    id: "freshness",
    label: "Freshness",
    path: pathForLane("quality", "freshness"),
    producer: "GET /api/v1/freshness (queries the warehouse)",
  },
] as const;

export type QualityTab = (typeof QUALITY_TABS)[number]["id"];

/** `/ui/quality/freshness` is Freshness; the bare lane, or anything else, is Tests. */
export function qualityTabFromSegment(segment: string | null): QualityTab {
  return segment === "freshness" ? "freshness" : "tests";
}

/**
 * Quality: is the data right (Tests), and is it on time (Freshness). Each tab
 * is mounted only while it is open, so the Tests read happens on its tab and
 * the Freshness read only on its button.
 */
export function QualityScreen({
  loadRuns = defaultRunsLoader,
  loadFreshness = defaultFreshnessLoader,
  now,
}: {
  loadRuns?: RunsLoader;
  loadFreshness?: FreshnessLoader;
  now?: number;
}) {
  const tab = qualityTabFromSegment(useSubpath());
  return (
    <div className="space-y-4">
      <ScreenHeader
        title="Quality"
        detail={
          tab === "tests"
            ? "Is the data right: the test results runs recorded."
            : "Is the data on time: the age of the newest row in each table, against the limits you set."
        }
      />
      <nav aria-label="Quality screens" className="flex flex-wrap gap-x-4 gap-y-1 border-b border-line text-sm">
        {QUALITY_TABS.map((entry) => (
          <a
            key={entry.id}
            href={entry.path}
            aria-current={entry.id === tab ? "page" : undefined}
            title={entry.producer}
            onClick={(event) => {
              event.preventDefault();
              navigateTo(entry.path);
            }}
            className={
              entry.id === tab
                ? "-mb-px border-b-2 border-ink pb-2 font-medium text-ink"
                : "pb-2 text-ink-2 hover:text-ink"
            }
          >
            {entry.label}
          </a>
        ))}
      </nav>
      {tab === "tests" ? <TestsTab load={loadRuns} now={now} /> : <FreshnessTab load={loadFreshness} now={now} />}
    </div>
  );
}
