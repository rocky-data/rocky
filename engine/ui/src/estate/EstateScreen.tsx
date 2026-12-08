import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import type { DagOutput } from "@rocky-types/dag";
import type { HistoryOutput } from "@rocky-types/history";
import type { ModelDetailOutput } from "@rocky-types/model_detail";
import type { ModelListOutput } from "@rocky-types/model_list";
import type { ProjectOutput } from "@rocky-types/project";
import type { ScheduleSpoolOutput } from "@rocky-types/schedule_spool";
import type { ScheduleStatusOutput } from "@rocky-types/schedule_status";
import { apiGet } from "../api";
import { ArrowPathIcon } from "@heroicons/react/20/solid";
import { READ_BUTTON, ScreenHeader, StatusCard } from "../components";
import type { JobClient } from "../operator";
import { CompactControls } from "./CompactControls";
import { DagPanel } from "./DagPanel";
import { ModelDetail } from "./ModelDetail";
import {
  type RecipeHistoryLoader,
  type ReplayCheckLoader,
  defaultRecipeHistoryLoader,
  defaultReplayCheckLoader,
} from "./RebuildCheck";
import { type CompiledModels, anyNotCompiled, compiledModels, isWholeList } from "./nodeRoute";
import { PreviewControls } from "./PreviewControls";
import { PromoteControls } from "./PromoteControls";
import { ProjectActions, planUnavailable } from "./ProjectActions";
import { ProjectStrip } from "./ProjectStrip";
import { modelFromSearch, navigateTo, pathForLane, useSegments } from "../router";
import { ProblemsTab, type CompileLoader, type LintLoader } from "./ProblemsTab";
import { MaintenanceTab, type GcLoader, type RetentionLoader } from "./MaintenanceTab";
import { modelQueryFor } from "./modelQuery";
import { RunsPanel } from "./RunsPanel";
import { SchedulePanel, SpoolCounts } from "./SchedulePanel";
import { type Resource, useResource } from "./useResource";

/** The producers this screen reads. Tests hand in fixtures. */
export interface EstateLoaders {
  project: () => Promise<ProjectOutput>;
  dag: () => Promise<DagOutput>;
  /** The compiled model set: which DAG nodes the detail route can serve. */
  models: () => Promise<ModelListOutput>;
  runs: () => Promise<HistoryOutput>;
  schedule: () => Promise<ScheduleStatusOutput>;
  /** The webhook demands waiting in the spool, which `schedule` cannot see. */
  spool: () => Promise<ScheduleSpoolOutput>;
  detail: (name: string) => Promise<ModelDetailOutput>;
  /** One model's rebuild check, read once with its detail. */
  replayCheck: ReplayCheckLoader;
  recipeHistory: RecipeHistoryLoader;
}

export const defaultLoaders: EstateLoaders = {
  project: () => apiGet<ProjectOutput>("project"),
  dag: () => apiGet<DagOutput>("dag"),
  models: () => apiGet<ModelListOutput>("models"),
  runs: () => apiGet<HistoryOutput>("runs"),
  schedule: () => apiGet<ScheduleStatusOutput>("schedule"),
  spool: () => apiGet<ScheduleSpoolOutput>("schedule/spool"),
  detail: (name) => apiGet<ModelDetailOutput>(`models/${encodeURIComponent(name)}`),
  replayCheck: defaultReplayCheckLoader,
  recipeHistory: defaultRecipeHistoryLoader,
};

/** Runs and the schedule are ledger reads and refresh on their own; the DAG composes per request and refreshes on demand. */
export const LEDGER_REFRESH_MS = 30_000;

/**
 * How often the model list is read again while the graph shows a model
 * outside it, or while the latest read gave no whole list. `/dag` reads the
 * files on disk; `/models` reads the last compile, which `serve --watch`
 * replaces a moment after a file changes. A model marked "not compiled" only
 * because the compile had not caught up then opens within this interval,
 * without a Refresh. A read slower than the interval is not dropped: the
 * next one starts only after it lands (`useResource`).
 */
export const COMPILE_RECHECK_MS = 5_000;

export const PROJECT_TABS = [
  { id: "overview", label: "Overview", path: pathForLane("estate") },
  { id: "problems", label: "Problems", path: pathForLane("estate", "problems") },
  { id: "maintenance", label: "Maintenance", path: pathForLane("estate", "maintenance") },
] as const;

export type ProjectTab = (typeof PROJECT_TABS)[number]["id"];

/**
 * `/ui/estate/problems` is Problems, `/ui/estate/maintenance` is Maintenance;
 * the bare lane, or any other segment, is Overview.
 */
export function projectTabFromSegment(segment: string | null): ProjectTab {
  if (segment === "problems" || segment === "maintenance") return segment;
  return "overview";
}

function ProjectTabs({ tab }: { tab: ProjectTab }) {
  return (
    <nav aria-label="Project screens" className="flex flex-wrap gap-x-4 gap-y-1 border-b border-line text-sm">
      {PROJECT_TABS.map((entry) => (
        <a
          key={entry.id}
          href={entry.path}
          aria-current={entry.id === tab ? "page" : undefined}
          onClick={(event) => {
            event.preventDefault();
            // Already here: a push would add a history entry and drop `?model=`.
            if (entry.id !== tab) navigateTo(entry.path);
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
  );
}

/**
 * Project: the Overview (the DAG, the runs list, the schedule status),
 * Problems (compile diagnostics and lint findings) and Maintenance (retention
 * and reclaimable ledger artifacts). Each tab is mounted only while it is
 * open, so Problems and Maintenance read their routes on their tab, once.
 */
export function EstateScreen({
  loadCompile,
  loadLint,
  loadRetention,
  loadRetentionDrift,
  loadGc,
  ...overview
}: Parameters<typeof EstateOverview>[0] & {
  loadCompile?: CompileLoader;
  loadLint?: LintLoader;
  loadRetention?: RetentionLoader;
  loadRetentionDrift?: RetentionLoader;
  loadGc?: GcLoader;
}) {
  const segments = useSegments();
  // Only the estate lane has these tabs: `/ui/nope/problems` is the estate by
  // the lane rule, and it is Overview.
  const tab = projectTabFromSegment(segments[0] === "estate" ? (segments[1] ?? null) : null);
  if (tab === "problems") {
    return (
      <div className="space-y-4">
        <ScreenHeader title="Project" detail="What the compiler and the linter found in its models." />
        <ProjectTabs tab={tab} />
        <ProblemsTab loadCompile={loadCompile} loadLint={loadLint} />
      </div>
    );
  }
  if (tab === "maintenance") {
    return (
      <div className="space-y-4">
        <ScreenHeader title="Project" detail="Retention, and the ledger artifacts that could be reclaimed." />
        <ProjectTabs tab={tab} />
        <MaintenanceTab
          loadRetention={loadRetention}
          loadRetentionDrift={loadRetentionDrift}
          loadGc={loadGc}
          now={overview.now}
        />
      </div>
    );
  }
  return <EstateOverview {...overview} tabs={<ProjectTabs tab={tab} />} />;
}

/**
 * The estate: the DAG, the runs list, the schedule status. Each panel owns
 * its producer's state, so one refused route shows its envelope while the
 * others render.
 */
function EstateOverview({
  loaders = defaultLoaders,
  jobs,
  refreshMs = LEDGER_REFRESH_MS,
  recheckMs = COMPILE_RECHECK_MS,
  now,
  tabs,
}: {
  tabs?: ReactNode;
  loaders?: EstateLoaders;
  /** Where Run and Plan submit their jobs. Tests hand in a fake. */
  jobs?: JobClient;
  refreshMs?: number;
  recheckMs?: number;
  now?: number;
}) {
  const project = useResource(loaders.project, [loaders], refreshMs);
  const dag = useResource(loaders.dag, [loaders]);
  // Read with the DAG on Refresh, and again on an interval while `recheckNow`
  // below holds.
  const [recheck, setRecheck] = useState(false);
  const models = useResource(loaders.models, [loaders], recheck ? recheckMs : undefined);
  const runs = useResource(loaders.runs, [loaders], refreshMs);
  const schedule = useResource(loaders.schedule, [loaders], refreshMs);
  const spool = useResource(loaders.spool, [loaders], refreshMs);
  // A link from another screen (the catalog) names the model to open.
  const [selected, setSelected] = useState<string | null>(() => modelFromSearch(window.location.search));
  // Whether the open model came from the address (a link, Back, Forward) or a click.
  const fromAddress = useRef(selected !== null);
  // Bumped by Refresh, so an open model's detail is read again too.
  const [generation, setGeneration] = useState(0);

  // Keyed on the names, not on the list object. Every recheck delivers a new
  // object; an unchanged set keeps its identity, so the graph is not laid out
  // again for it.
  const fromList: CompiledModels =
    models.kind === "ready" ? compiledModels(models.value) : "unknown";
  const namesKey = fromList === "unknown" ? null : JSON.stringify([...fromList].sort());
  const compiled = useMemo<CompiledModels>(
    () => (namesKey === null ? "unknown" : new Set(JSON.parse(namesKey) as string[])),
    [namesKey],
  );

  // Read the list again while the graph shows a model outside it, AND while
  // the latest read gave no whole list (refused, unreachable, cut). Only the
  // latest read is ever used; an older list is not kept, because nothing
  // says which compile it describes. So the rechecks stop only when a whole
  // list has been read and no node is outside it. A refused read opens every
  // model until the next one lands, and while the list is refused for a
  // failed recompile, the detail route refuses too (`engine_not_ready`).
  const listUnread = models.kind !== "loading" && namesKey === null;
  const recheckNow =
    dag.kind === "ready" && (listUnread || anyNotCompiled(dag.value.nodes, compiled));
  useEffect(() => setRecheck(recheckNow), [recheckNow]);

  // An open model the server no longer compiles closes: its node is now
  // drawn as having no detail, and the pane would contradict it.
  const shown = selected !== null && (compiled === "unknown" || compiled.has(selected)) ? selected : null;
  // A model named by a link that the compile does not hold: said, not dropped.
  const [notFound, setNotFound] = useState<{ name: string; fromAddress: boolean } | null>(null);
  useEffect(() => {
    if (selected !== null && shown === null) {
      setNotFound({ name: selected, fromAddress: fromAddress.current });
      setSelected(null);
    }
  }, [selected, shown]);
  const select = (model: string | null) => {
    fromAddress.current = false;
    setNotFound(null);
    setSelected(model);
  };

  // Back, Forward and a sidebar link change the address under a mounted
  // screen: follow it, so the pane and the address agree.
  useEffect(() => {
    const onChange = () => {
      const model = modelFromSearch(window.location.search);
      fromAddress.current = model !== null;
      setNotFound(null);
      setSelected(model);
    };
    window.addEventListener("popstate", onChange);
    return () => window.removeEventListener("popstate", onChange);
  }, []);

  // The address names the open model, so a reload or a shared link opens it
  // again, and a closed one is not reopened by Back. `replaceState`: opening a
  // model is not a navigation.
  useEffect(() => {
    const next = modelQueryFor(window.location.search, selected);
    if (next !== null) window.history.replaceState(window.history.state, "", `${window.location.pathname}${next}`);
  }, [selected]);

  const planReason = planUnavailable(project.kind === "ready" ? project.value : null);

  const refreshAll = () => {
    project.reload();
    dag.reload();
    models.reload();
    runs.reload();
    schedule.reload();
    spool.reload();
    setGeneration((g) => g + 1);
  };

  return (
    <div className="space-y-8">
      <ScreenHeader title="Project" detail="Its models, their lineage, and what ran.">
        <ProjectActions jobs={jobs} onDone={refreshAll} planDisabledReason={planReason} />
        <button type="button" onClick={refreshAll} className={READ_BUTTON}>
          <ArrowPathIcon aria-hidden="true" className="size-4" />
          Refresh
        </button>
      </ScreenHeader>
      {tabs}

      <Panel title="Overview" producer="GET /api/v1/project">
        <Loaded resource={project}>{(value) => <ProjectStrip project={value} now={now} />}</Loaded>
      </Panel>

      <Panel title="Lineage" producer="GET /api/v1/dag + GET /api/v1/models">
        <Loaded resource={dag}>
          {(value) => (
            <div className={shown ? "grid gap-4 lg:grid-cols-[1fr_360px]" : ""}>
              <div>
                {notFound !== null && (
                  <p role="status" className="mb-2 rounded-md border border-warn bg-warn-soft px-3 py-2 text-sm text-warn-ink">
                    {notFound.fromAddress ? (
                      <>
                        No compiled model is named <span className="font-mono">{notFound.name}</span>. The link may name
                        a model that was renamed, removed, or not compiled yet.
                      </>
                    ) : (
                      <>
                        <span className="font-mono">{notFound.name}</span> is no longer in the compiled project, so its
                        detail closed. It was renamed or removed, or the compile has not caught up.
                      </>
                    )}
                  </p>
                )}
                <DagPanel dag={value} compiled={compiled} onSelect={select} />
                <UnknownCompile models={models} />
              </div>
              {shown && (
                <ModelDetail
                  key={generation}
                  name={shown}
                  load={loaders.detail}
                  runs={runs}
                  replayCheck={loaders.replayCheck}
                  recipeHistory={loaders.recipeHistory}
                  onClose={() => select(null)}
                  actions={
                    <ProjectActions
                      model={shown}
                      jobs={jobs}
                      onDone={refreshAll}
                      planDisabledReason={planReason}
                    />
                  }
                />
              )}
            </div>
          )}
        </Loaded>
      </Panel>

      <Panel title="Create branch" producer="POST /api/v1/jobs/preview">
        <PreviewControls jobs={jobs} onDone={refreshAll} />
      </Panel>

      <Panel title="Promote branch" producer="GET /api/v1/branches + POST /api/v1/jobs/promote">
        <PromoteControls
          approvalRequired={
            project.kind === "loading" ? undefined : project.kind === "ready" ? (project.value.branch_approval_required ?? null) : null
          }
          jobs={jobs}
          onDone={refreshAll}
        />
      </Panel>

      <Panel title="Optimize tables" producer="POST /api/v1/jobs/compact">
        <CompactControls jobs={jobs} onDone={refreshAll} />
      </Panel>

      <Panel title="Runs" producer="GET /api/v1/runs">
        <Loaded resource={runs}>{(value) => <RunsPanel history={value} now={now} />}</Loaded>
      </Panel>

      <Panel title="Schedule" producer="GET /api/v1/schedule + GET /api/v1/schedule/spool">
        <div className="space-y-3">
          {/* Its own resource, so a refused spool read shows as that refusal
              while the claims above still render — and never as 0 waiting. */}
          <Loaded resource={spool}>{(value) => <SpoolCounts spool={value} />}</Loaded>
          <Loaded resource={schedule}>
            {(value) => <SchedulePanel status={value} now={now} />}
          </Loaded>
        </div>
      </Panel>
    </div>
  );
}

/**
 * One panel and the route behind it.
 *
 * The route is a tooltip, not a line of the page. It answers "where does this
 * come from" for the reader who asks, and costs nothing for the reader who
 * does not — the idiom the governor tabs already use (`GovernorScreen`).
 */
function Panel({ title, producer, children }: { title: string; producer: string; children: ReactNode }) {
  const descriptionId = `producer-${title.toLowerCase().replace(/\s+/g, "-")}`;
  return (
    <section aria-label={title}>
      {/*
        The route reaches a mouse through `title` and assistive technology
        through `aria-describedby`. Both, because `title` alone is a mouse
        affordance — not in the tab order, and inconsistently announced.
        The description element is `hidden`, which keeps it out of the
        reading order while `aria-describedby` still takes its text: an
        `sr-only` sibling would be read a second time, since an otherwise
        unused `title` already becomes the accessible description.
      */}
      <h3
        className="mb-3 text-base font-semibold text-zinc-900 dark:text-zinc-100"
        title={producer}
        aria-describedby={descriptionId}
      >
        {title}
      </h3>
      <span id={descriptionId} hidden>
        {producer}
      </span>
      {children}
    </section>
  );
}

/**
 * Says so when the latest compiled model list could not be used, because then
 * no node is marked as outside the compile and one that is will open onto the
 * route's refusal. Nothing while the list is loading: that is not a failure.
 */
function UnknownCompile({ models }: { models: Resource<ModelListOutput> }) {
  let reason: string;
  switch (models.kind) {
    case "loading":
      return null;
    case "ready":
      if (isWholeList(models.value)) return null;
      reason = `the list says ${models.value.count} but carries ${models.value.models.length}`;
      break;
    case "refused":
      reason = `refused (${models.error.status}): ${models.error.envelope.code}`;
      break;
    case "unreachable":
      reason = "unreachable";
      break;
  }
  return (
    <p className="mt-1 text-xs text-amber-700 dark:text-amber-400">
      Could not read which models the server compiled ({reason}). Every model is offered, and one
      outside the compile opens onto an error. The list is read again every few seconds.
    </p>
  );
}

function Loaded<T>({ resource, children }: { resource: Resource<T>; children: (value: T) => ReactNode }) {
  switch (resource.kind) {
    case "loading":
      return <p className="text-sm text-zinc-500">Loading…</p>;
    case "refused":
      return (
        <StatusCard
          label={`refused (${resource.error.status})`}
          value={resource.error.envelope.code}
          tone="risk"
          sub={resource.error.envelope.remediation_hint ?? resource.error.envelope.message}
        />
      );
    case "unreachable":
      return <StatusCard label="engine" value="unreachable" tone="risk" sub={resource.message} />;
    case "ready":
      return <>{children(resource.value)}</>;
  }
}
