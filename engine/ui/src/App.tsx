import { JobTray, JobTrayProvider, RunningJobs } from "./jobs/JobTray";
import { defaultJobClient, type JobListClient } from "./jobs/store";
import {
  Component,
  useEffect,
  useId,
  useRef,
  useState,
  type ErrorInfo,
  type ReactNode,
} from "react";
import { Dialog, DialogBackdrop, DialogPanel, useClose } from "@headlessui/react";
import { Bars3Icon, ChevronRightIcon, XMarkIcon } from "@heroicons/react/24/outline";
import type { MetaOutput } from "@rocky-types/meta";
import type { BriefOutput } from "@rocky-types/brief";
import { ApiError, SESSION_EXPIRED_EVENT, apiGet } from "./api";
import {
  AREAS,
  AREA_GROUPS,
  NOT_YET_HEADING,
  areaFromPath,
  areaHasTabs,
  type Area,
  type AreaId,
} from "./areas";
import markUrl from "./assets/rocky-logo.svg";
import { EmptyState, StatusCard } from "./components";
import { EstateScreen } from "./estate/EstateScreen";
import { CatalogScreen } from "./data/CatalogScreen";
import { QualityScreen } from "./data/QualityScreen";
import { RunsScreen } from "./data/RunsScreen";
import { SchedulerScreen } from "./scheduler/SchedulerScreen";
import { SettingsScreen } from "./settings/SettingsScreen";
import { GovernorScreen } from "./governor/GovernorScreen";
import { ReviewScreen } from "./review/ReviewScreen";
import { laneFromPath, navigateTo, usePathname, type Lane } from "./router";
import {
  OperatorBanner,
  WriteAccessProvider,
  accessFromScope,
  type WriteAccess,
} from "./operator";

interface ErrorBoundaryState {
  error: Error | undefined;
}

class ErrorBoundary extends Component<{ children: ReactNode }, ErrorBoundaryState> {
  state: ErrorBoundaryState = { error: undefined };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { error };
  }

  componentDidCatch(error: Error, info: ErrorInfo): void {
    console.error("Rocky UI crashed:", error, info.componentStack);
  }

  render(): ReactNode {
    if (this.state.error) {
      return (
        <div className="p-4 text-red-700 dark:text-red-300">
          <p className="font-semibold">This screen hit an error.</p>
          <pre className="mt-2 whitespace-pre-wrap text-sm">{this.state.error.message}</pre>
        </div>
      );
    }
    return this.props.children;
  }
}

type EngineState =
  | { kind: "loading" }
  | { kind: "expired" }
  | { kind: "ready"; meta: MetaOutput }
  | { kind: "refused"; error: ApiError }
  | { kind: "unreachable"; message: string };

/**
 * The production reader, at module scope so its identity never changes.
 *
 * As a default parameter (`fetchMeta = () => apiGet(...)`) it was a NEW
 * function on every render, and the effect below depends on it: the effect
 * fetched, the answer set state, the state rendered, the render made another
 * function, and the effect ran again. An idle tab asked the engine for
 * `/api/v1/meta` about 15 times a second, for as long as it was open (#2075).
 */
const fetchMetaFromEngine = (): Promise<MetaOutput> => apiGet<MetaOutput>("meta");

/**
 * What waits on a person, as two counts: approval decisions, and runs that
 * need attention. The Inbox lists both, so its badge adds them; Changes lists
 * decisions only. A section the engine could not read is `null`, never zero.
 */
export type Waiting = { decisions: number | null; runs: number | null };

/**
 * The brief's counts, read from `/brief`: it compiles nothing and reads only
 * the ledger, so it is cheap enough to poll; `/review/queue` compiles the
 * project on every call to rank by blast radius, under the store's one
 * permit, and is not. Escalations are a current-state projection that the
 * window does not cut, so the shortest window reads the least. A runs section
 * with no data is an empty window (zero); an unavailable one is `null`. At
 * module scope for the same reason as `fetchMetaFromEngine`.
 */
const fetchWaitingFromEngine = (): Promise<Waiting> =>
  apiGet<BriefOutput>("brief?since=24h").then(({ escalations, runs }) => ({
    decisions: escalations.availability === "unavailable" ? null : escalations.total,
    runs: runs.availability === "unavailable" ? null : runs.availability === "available" ? runs.attention.length : 0,
  }));

/** The Inbox badge: decisions plus attention runs, or `null` when either was not read. */
export function inboxCount(waiting: Waiting | null): number | null {
  if (waiting === null || waiting.decisions === null || waiting.runs === null) return null;
  return waiting.decisions + waiting.runs;
}

/** How often the sidebar reads the waiting count again, while the page is open. */
export const WAITING_REFRESH_MS = 30_000;

/**
 * The waiting count for the sidebar badges, or `null` when it is not known.
 *
 * Read only once the engine has answered `meta`, again on every navigation
 * (an approval on the plan page changes it), and on an interval while the
 * tab is visible; a tab coming back reads at once. A read still in flight is
 * never doubled. A failed read clears the badge rather than keep a count it
 * can no longer vouch for: a badge is a hint, and a stale one says something
 * waits, or does not, that the engine did not just say. A `401` still ends
 * the session through `apiGet`'s own event.
 */
export function useWaitingCount(
  fetchWaiting: () => Promise<Waiting>,
  enabled: boolean,
  pathname: string,
  refreshMs: number = WAITING_REFRESH_MS,
): Waiting | null {
  const [count, setCount] = useState<Waiting | null>(null);
  // Shared across effect runs, so a navigation does not stack a second read
  // on one still running.
  const inFlight = useRef(false);
  useEffect(() => {
    if (!enabled) {
      setCount(null);
      return;
    }
    let cancelled = false;
    const read = () => {
      if (inFlight.current || document.visibilityState === "hidden") return;
      inFlight.current = true;
      fetchWaiting()
        .then(
          (total) => {
            if (!cancelled) setCount(total);
          },
          () => {
            if (!cancelled) setCount(null);
          },
        )
        .finally(() => {
          inFlight.current = false;
        });
    };
    read();
    const timer = refreshMs > 0 ? window.setInterval(read, refreshMs) : undefined;
    const onVisible = () => {
      if (document.visibilityState === "visible") read();
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      cancelled = true;
      if (timer !== undefined) window.clearInterval(timer);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [fetchWaiting, enabled, pathname, refreshMs]);
  return count;
}

/** The words a waiting count is announced with. Exported so tests pin one string. */
export function waitingLine(count: number, noun: "decision" | "item" = "decision"): string {
  return count === 1 ? `1 ${noun} waits on you` : `${count} ${noun}s wait on you`;
}

/**
 * The engine read, as a hook, so the shell can own it.
 *
 * The sidebar is drawn twice below the breakpoint — once fixed, once in the
 * drawer — and two mounted panels would be two reads of the same route. The
 * shell calls this once and hands the state to each copy.
 */
export function useEngineMeta(
  fetchMeta: () => Promise<MetaOutput> = fetchMetaFromEngine,
): EngineState {
  const [state, setState] = useState<EngineState>({ kind: "loading" });

  // Any `401`, from any panel, means the session is gone: a restarted
  // server made a new key, or the login link was never opened.
  useEffect(() => {
    const onExpired = () => setState({ kind: "expired" });
    window.addEventListener(SESSION_EXPIRED_EVENT, onExpired);
    return () => window.removeEventListener(SESSION_EXPIRED_EVENT, onExpired);
  }, []);

  useEffect(() => {
    let cancelled = false;
    fetchMeta()
      .then((meta) => {
        if (!cancelled) setState({ kind: "ready", meta });
      })
      .catch((error: unknown) => {
        if (cancelled) return;
        if (error instanceof ApiError && error.status === 401) setState({ kind: "expired" });
        else if (error instanceof ApiError) setState({ kind: "refused", error });
        else setState({ kind: "unreachable", message: String(error) });
      });
    return () => {
      cancelled = true;
    };
  }, [fetchMeta]);

  return state;
}

/**
 * The engine panel: `GET /api/v1/meta` with the session cookie. It proves the
 * whole path on every load: embedded assets, the login cookie, typed
 * payload, envelope on refusal.
 */
export function EnginePanel({
  fetchMeta = fetchMetaFromEngine,
}: {
  fetchMeta?: () => Promise<MetaOutput>;
}) {
  return <EngineLine state={useEngineMeta(fetchMeta)} />;
}

/** One engine state, drawn. Owns no read, so it can be drawn twice. */
export function EngineLine({ state }: { state: EngineState }) {
  // Unique per copy: two lines in one page must not share the id their
  // `aria-describedby` points at.
  const capabilitiesId = useId();

  switch (state.kind) {
    case "expired":
      return <SessionExpired />;
    case "loading":
      return <p className="text-sm text-zinc-500">Reaching the engine…</p>;
    case "refused":
      return (
        <StatusCard
          label={`refused (${state.error.status})`}
          value={state.error.envelope.code}
          tone="risk"
          sub={state.error.envelope.remediation_hint ?? state.error.envelope.message}
        />
      );
    case "unreachable":
      return <StatusCard label="engine" value="unreachable" tone="risk" sub={state.message} />;
    case "ready": {
      const { meta } = state;
      const count = meta.capabilities.length;
      const capabilities = meta.capabilities.join(", ");
      // One line, not three cards. It still proves the whole path works —
      // embedded assets, the session cookie, typed payload — but
      // it stops spending the top of every screen saying so. The full
      // capability list moves into a tooltip, the idiom the governor tabs
      // already use for their producer routes.
      return (
        <p className="text-xs text-zinc-600 dark:text-zinc-300">
          <span className="font-medium text-zinc-900 dark:text-zinc-100">
            rocky {meta.engine_version}
          </span>
          <Dot />
          state schema v{meta.state_schema_version}
          <Dot />
          {/*
            The names reach a mouse through `title` and assistive technology
            through `aria-describedby`. The description element is `hidden`,
            so it is not a second node in the reading order: an otherwise
            unused `title` already becomes the accessible description, and an
            `sr-only` sibling would then be announced twice.
          */}
          <span title={capabilities} aria-describedby={capabilitiesId}>
            {count} {count === 1 ? "capability" : "capabilities"}
          </span>
          <span id={capabilitiesId} hidden>
            {capabilities}
          </span>
        </p>
      );
    }
  }
}

/** The separator between the engine line's three facts. */
function Dot() {
  return <span className="px-1.5 text-zinc-400 dark:text-zinc-600">·</span>;
}

/** The words of the sign-in note. Exported so tests pin one string. */
export const SESSION_EXPIRED_TITLE = "Session expired";

/**
 * What the page is when the session is gone: any `401`.
 *
 * It is the whole page, not a banner above one: every lane's panels read the
 * API, and without a session each read is a refusal the viewer can do
 * nothing about. Four `REFUSED (401)` cards under one notice describe the
 * same single fact four times and read as a broken install.
 */
function SessionExpired() {
  return (
    <EmptyState
      title={SESSION_EXPIRED_TITLE}
      detail={
        <>
          Open the newest <code>Rocky UI:</code> link from the console. Each start of{" "}
          <code>rocky serve --ui</code> makes a new one, and a restart ends the old session.
          If you have your own token, <a href="/login">sign in again</a>.
        </>
      }
    />
  );
}

/** What each lane shows. */
function LaneScreen({
  lane,
  estate,
  review,
  governor,
  catalog,
  runs,
  quality,
  settings,
  scheduler,
}: {
  lane: Lane;
  estate: ReactNode;
  review: ReactNode;
  governor: ReactNode;
  catalog: ReactNode;
  runs: ReactNode;
  quality: ReactNode;
  settings: ReactNode;
  scheduler: ReactNode;
}) {
  switch (lane) {
    case "estate":
      return <>{estate}</>;
    case "review":
      return <>{review}</>;
    case "governor":
      return <>{governor}</>;
    case "catalog":
      return <>{catalog}</>;
    case "runs":
      return <>{runs}</>;
    case "quality":
      return <>{quality}</>;
    case "settings":
      return <>{settings}</>;
    case "scheduler":
      return <>{scheduler}</>;
  }
}

/**
 * Where the fixed sidebar takes over from the drawer: Tailwind's `lg`, which
 * the classes below spell as `lg:`. Kept here as the one place the number is
 * written, because the shell has to close the drawer when a resize crosses it.
 */
export const WIDE_ENOUGH_FOR_THE_SIDEBAR = "(min-width: 64rem)";

/**
 * The mark and the name. The mark is the same file the docs site serves as
 * its favicon, bundled with the page — nothing loads from another host.
 *
 * `alt=""`, because the mark says nothing the name beside it does not: a
 * screen reader that announced both would say "Rocky" twice. The caller
 * passes the display class, so each copy of the sidebar sets its own.
 */
function Wordmark({ className }: { className: string }) {
  return (
    <span className={`items-center gap-2 text-base font-semibold tracking-tight ${className}`}>
      {/* No CSS rounding: the mark draws its own rounded tile (`rx="36"` on a
          200-wide square), so a radius here would clip it at a different
          curve than the docs favicon shows. */}
      <img src={markUrl} alt="" width={28} height={28} />
      Rocky
    </span>
  );
}

/**
 * The thirteen areas. A link for an area with a screen; for one without, its
 * name and the reason as plain text — not a link, not in the tab order, and
 * marked disabled for assistive technology.
 */
function AreaLink({
  area,
  current,
  waiting,
  noun,
}: {
  area: Area & { kind: "link" };
  current: AreaId;
  /** What waits on a person in this area, when known and above zero. */
  waiting?: number;
  /** What the count counts: the Inbox lists decisions and runs, Changes decisions. */
  noun?: "decision" | "item";
}) {
  const here = area.id === current;
  const Icon = area.icon;
  // Unique per sidebar copy: the rail and the drawer each draw this link.
  const waitingId = useId();
  const showWaiting = waiting !== undefined && waiting > 0;
  // Folds the drawer this link is drawn in. Outside a dialog — the fixed rail
  // — the default context is a no-op, so the same link works in both copies.
  const close = useClose();
  return (
    <>
    <a
      href={area.href}
      // "page" unless the area's screen has tabs of its own; then the tab is
      // the page and this is the section it is in.
      aria-current={here ? (areaHasTabs(area.id) ? "true" : "page") : undefined}
      // The count is the link's description, not its name: the name stays
      // the area's, so finding the link by name still works.
      aria-describedby={showWaiting ? waitingId : undefined}
      onClick={(event) => {
        event.preventDefault();
        navigateTo(area.href);
        // Not left to the route change: tapping the area you are already on
        // pushes the same path, so `usePathname` sets an identical string,
        // React bails out, and the effect keyed on it never runs. The drawer
        // would stay open over the page it just failed to navigate away from.
        close();
      }}
      // Room at the end for the badge, so a long label or a large count
      // never runs under it.
      className={`group flex gap-x-3 rounded-md p-2 text-sm/6 font-semibold ${showWaiting ? "pr-12" : ""} ${
        here
          ? "bg-zinc-100 text-zinc-900 dark:bg-white/5 dark:text-white"
          : "text-zinc-700 hover:bg-zinc-100 hover:text-zinc-900 dark:text-zinc-400 dark:hover:bg-white/5 dark:hover:text-white"
      }`}
    >
      <Icon
        aria-hidden="true"
        className={`size-6 shrink-0 ${
          here
            ? "text-zinc-900 dark:text-white"
            : "text-zinc-400 group-hover:text-zinc-900 dark:group-hover:text-white"
        }`}
      />
      {area.label}
    </a>
    {showWaiting && (
      <>
        {/* Beside the link, not inside it, so the link's text stays the
            area's name. Drawn over the link's right end. */}
        <span
          aria-hidden="true"
          // orange-600: its shape keeps 3:1 against the white rail
          // as well as the dark one; the digit stays 4.5:1 on it.
          className="pointer-events-none absolute top-1/2 right-2 flex h-5 min-w-5 -translate-y-1/2 items-center justify-center rounded-full bg-orange-600 px-1.5 text-xs font-semibold text-zinc-950 tabular-nums"
        >
          {waiting}
        </span>
        <span id={waitingId} hidden>
          {waitingLine(waiting, noun)}
        </span>
      </>
    )}
    </>
  );
}

/**
 * The thirteen areas: first the nine that open a screen, then the four that do
 * not, folded under one "No page yet" disclosure (`NOT_YET_HEADING`). Six disabled rows with a
 * sentence each once filled half the rail and pushed the five real areas into a
 * minority of it; folded, they cost one row, and each reason is one click
 * away. A disabled entry is not a link — no tab stop — and says so to
 * assistive technology. The disclosure is a native `<details>`: keyboard and
 * screen-reader behaviour come from the browser, with no state here.
 */
/**
 * The badge an area shows: the Inbox adds attention runs to decisions because
 * its Waiting card lists both; Changes counts decisions. `undefined` is no badge.
 */
function badgeFor(id: AreaId, waiting: Waiting | null): number | undefined {
  if (waiting === null) return undefined;
  if (id === "needs-you") return inboxCount(waiting) ?? undefined;
  if (id === "review") return waiting.decisions ?? undefined;
  return undefined;
}

/** One sidebar section: a small uppercase heading that names its list. */
function AreaGroup({ label, children }: { label: string; children: ReactNode }) {
  const headingId = useId();
  return (
    <li>
      <h2 id={headingId} className="mb-1 text-xs/6 font-semibold tracking-wider text-muted uppercase">
        {label}
      </h2>
      <ul aria-labelledby={headingId} className="-mx-2 space-y-1">
        {children}
      </ul>
    </li>
  );
}

function AreaNav({ current, waiting }: { current: AreaId; waiting: Waiting | null }) {
  const open = AREAS.filter((area) => area.kind === "link");
  const notYet = AREAS.filter((area) => area.kind === "disabled");
  return (
    <nav aria-label="Areas" className="flex flex-1 flex-col">
      <ul className="flex flex-1 flex-col gap-y-6">
        {AREA_GROUPS.map((group) => (
          <AreaGroup key={group.id} label={group.label}>
            {group.areas.map((id) => {
              const area = open.find((entry) => entry.id === id);
              if (area === undefined) return null;
              return (
                <li key={area.id} className="relative">
                  <AreaLink
                    area={area as Area & { kind: "link" }}
                    current={current}
                    waiting={badgeFor(area.id, waiting)}
                    noun={area.id === "needs-you" ? "item" : "decision"}
                  />
                </li>
              );
            })}
          </AreaGroup>
        ))}
        <li className="border-t border-zinc-200 pt-4 dark:border-white/10">
          <details className="group/later -mx-2">
            <summary className="flex cursor-pointer list-none items-center gap-x-2 rounded-md p-2 text-xs/6 font-semibold text-zinc-500 hover:bg-zinc-100 hover:text-zinc-900 dark:text-zinc-400 dark:hover:bg-white/5 dark:hover:text-white [&::-webkit-details-marker]:hidden">
              <ChevronRightIcon
                aria-hidden="true"
                className="size-4 shrink-0 transition-transform group-open/later:rotate-90"
              />
              <span className="flex-1">{NOT_YET_HEADING}</span>
              <span className="font-normal tabular-nums">{notYet.length}</span>
            </summary>
            <ul className="mt-1 space-y-1">
              {notYet.map((area) => (
                <li key={area.id}>
                  <span
                    aria-disabled="true"
                    className="flex gap-x-3 rounded-md p-2 text-sm/6 text-zinc-500 dark:text-zinc-400"
                  >
                    <area.icon aria-hidden="true" className="mt-0.5 size-5 shrink-0 text-zinc-400 dark:text-zinc-500" />
                    <span>
                      <span className="font-semibold">{area.label}</span>
                      <span className="block text-xs text-zinc-500 dark:text-zinc-400">
                        {area.kind === "disabled" ? area.reason : ""}
                      </span>
                    </span>
                  </span>
                </li>
              ))}
            </ul>
          </details>
        </li>
      </ul>
    </nav>
  );
}

/**
 * What the sidebar holds, drawn once in the fixed rail and once in the
 * drawer — never both at the same time: the drawer exists only while it is
 * open, and above the breakpoint it closes itself.
 */
function SidebarContents({
  current,
  engine,
  waiting,
}: {
  current: AreaId;
  engine: ReactNode;
  waiting: Waiting | null;
}) {
  return (
    <div className="flex grow flex-col gap-y-5 overflow-y-auto border-r border-zinc-200 bg-white px-6 dark:border-white/10 dark:bg-zinc-900">
      <div className="flex h-16 shrink-0 items-center">
        <Wordmark className="flex" />
      </div>
      <AreaNav current={current} waiting={waiting} />
      {engine !== null && (
        <section
          aria-label="Engine"
          className="-mx-6 mt-auto border-t border-zinc-200 px-6 py-3 dark:border-white/10"
        >
          {engine}
        </section>
      )}
    </div>
  );
}

/**
 * The shell: the sidebar of areas, the engine line in its footer, and the
 * selected lane.
 *
 * The session check is **one boundary here**, above `LaneScreen` and the
 * engine line, rather than a gate inside each lane: any `401` (the meta read,
 * or a panel's, through `SESSION_EXPIRED_EVENT`) swaps the whole page for the
 * sign-in note. A lane cannot gate itself:
 * returning after its `useResource` calls is too late, the loads have already
 * started, and returning before them makes the hooks conditional. One boundary
 * is also the only shape that stays true when a lane is added — a per-lane
 * gate would let that lane fire requests nobody notices.
 *
 * Below `lg` the sidebar folds behind an Areas button and opens as a
 * slide-over. While the drawer is open the areas are in the page twice, but
 * only once for anyone reading it: the dialog marks the rest of the page
 * `inert` and `aria-hidden`, so the rail's copy offers no tab stop and no
 * second current link. It closes on every navigation, on a click that does
 * not navigate — the area you are already on — and when the viewport grows
 * past the breakpoint, where an open drawer would keep its focus trap over
 * the fixed sidebar. Escape and focus return are the dialog's own.
 *
 * The engine read is the shell's, not the sidebar's, so the drawer and the
 * rail draw the same one read. It also says what the page may change
 * (`token_scope`): the shell hands that to every control through
 * `WriteAccessProvider`, and draws the operator-mode bar, sticky at the top,
 * whenever the page can change things.
 */
export function App({
  engine,
  estate,
  review,
  governor,
  catalog,
  runs,
  quality,
  settings,
  scheduler,
  fetchMeta = fetchMetaFromEngine,
  fetchWaiting = fetchWaitingFromEngine,
  jobClient = defaultJobClient,
}: {
  engine?: ReactNode;
  estate?: ReactNode;
  review?: ReactNode;
  governor?: ReactNode;
  catalog?: ReactNode;
  runs?: ReactNode;
  quality?: ReactNode;
  settings?: ReactNode;
  scheduler?: ReactNode;
  fetchMeta?: () => Promise<MetaOutput>;
  /** The sidebar's waiting count. Tests hand in a fake. */
  fetchWaiting?: () => Promise<Waiting>;
  /** What the job tray reads the engine's job list with. Tests hand in a fake. */
  jobClient?: JobListClient;
}) {
  const pathname = usePathname();
  const lane: Lane = laneFromPath(pathname);
  const area = areaFromPath(pathname);
  const [menuOpen, setMenuOpen] = useState(false);
  // One read for both copies of the sidebar.
  const engineState = useEngineMeta(fetchMeta);
  const expired = engineState.kind === "expired";
  const engineLine = expired ? null : (engine ?? <EngineLine state={engineState} />);
  // What the page may change. Until the engine has said, nothing.
  const access: WriteAccess | null =
    engineState.kind === "ready" ? accessFromScope(engineState.meta.token_scope) : null;
  const areaLabel = AREAS.find((entry) => entry.id === area)?.label ?? "Rocky";
  // Read once the engine has answered, never before: until then the page
  // does not know it has a session, and after expiry there is none.
  const waiting = useWaitingCount(fetchWaiting, engineState.kind === "ready", pathname);

  // Fold on any route change, Back and Forward included, not only on a click.
  useEffect(() => setMenuOpen(false), [pathname]);

  // And when the viewport grows past the breakpoint, where the drawer is
  // hidden but would keep its focus trap and scroll lock over the page.
  useEffect(() => {
    if (typeof window.matchMedia !== "function") return;
    const wide = window.matchMedia(WIDE_ENOUGH_FOR_THE_SIDEBAR);
    const onChange = (event: MediaQueryListEvent) => {
      if (event.matches) setMenuOpen(false);
    };
    wide.addEventListener("change", onChange);
    return () => wide.removeEventListener("change", onChange);
  }, []);

  return (
    <ErrorBoundary>
      <WriteAccessProvider
        value={
          access ?? {
            kind: "read_only",
            reason: "The engine has not said yet what this UI may change.",
          }
        }
      >
      {/* The job list is read once the engine has answered, as the waiting count is. */}
      <JobTrayProvider adopt={engineState.kind === "ready" ? jobClient : undefined}>
      <div className="min-h-screen bg-zinc-50 text-zinc-900 dark:bg-zinc-950 dark:text-zinc-100">
        {/* The drawer, below `lg`. Mounted only while open. */}
        <Dialog
          open={menuOpen}
          onClose={setMenuOpen}
          aria-label="Areas"
          className="relative z-50 lg:hidden"
        >
          <DialogBackdrop
            transition
            className="fixed inset-0 bg-zinc-900/80 transition-opacity duration-300 ease-linear data-closed:opacity-0"
          />
          <div className="fixed inset-0 flex">
            <DialogPanel
              transition
              className="relative mr-16 flex w-full max-w-xs flex-1 transform transition duration-300 ease-in-out data-closed:-translate-x-full"
            >
              <div className="absolute top-0 left-full flex w-16 justify-center pt-5">
                <button type="button" onClick={() => setMenuOpen(false)} className="-m-2.5 p-2.5">
                  <span className="sr-only">Close the areas</span>
                  <XMarkIcon aria-hidden="true" className="size-6 text-white" />
                </button>
              </div>
              <SidebarContents current={area} engine={engineLine} waiting={waiting} />
            </DialogPanel>
          </div>
        </Dialog>

        {/* The fixed sidebar, `lg` and up. */}
        <div className="hidden lg:fixed lg:inset-y-0 lg:z-50 lg:flex lg:w-72 lg:flex-col">
          <SidebarContents current={area} engine={engineLine} waiting={waiting} />
        </div>

        <div className="sticky top-0 z-40 lg:pl-72">
        <div className="flex items-center gap-x-6 border-b border-zinc-200 bg-white px-4 py-4 sm:px-6 lg:hidden dark:border-white/10 dark:bg-zinc-900">
          <button
            type="button"
            aria-expanded={menuOpen}
            aria-haspopup="dialog"
            onClick={() => setMenuOpen(true)}
            className="-m-2.5 p-2.5 text-zinc-700 hover:text-zinc-900 dark:text-zinc-400 dark:hover:text-white"
          >
            <span className="sr-only">Areas</span>
            <Bars3Icon aria-hidden="true" className="size-6" />
          </button>
          <div className="flex-1 text-sm/6 font-semibold text-zinc-900 dark:text-white">
            {areaLabel}
          </div>
          <Wordmark className="flex" />
        </div>
        {access !== null && !expired && <OperatorBanner access={access} jobs={<RunningJobs />} />}
        </div>

        <main className="py-10 lg:pl-72">
          <div className="mx-auto max-w-6xl space-y-4 px-4 sm:px-6 lg:px-8">
            {expired ? (
              <SessionExpired />
            ) : (
              <LaneScreen
                lane={lane}
                estate={estate ?? <EstateScreen />}
                review={review ?? <ReviewScreen />}
                governor={governor ?? <GovernorScreen />}
                catalog={catalog ?? <CatalogScreen />}
                runs={runs ?? <RunsScreen />}
                quality={quality ?? <QualityScreen />}
                settings={settings ?? <SettingsScreen />}
                scheduler={scheduler ?? <SchedulerScreen />}
              />
            )}
          </div>
        </main>
        {/* A job outlives the page that started it; after expiry nothing can be read. */}
        {!expired && <JobTray />}
      </div>
      </JobTrayProvider>
      </WriteAccessProvider>
    </ErrorBoundary>
  );
}
