import { ScreenHeader } from "../components";
import { navigateTo, pathForLane, useSubpath } from "../router";
import { AlertsTab, type HooksLoader } from "./AlertsTab";
import { DependenciesTab, type PackagesLoader } from "./DependenciesTab";
import { GeneralTab, type MetaLoader, type ProjectLoader, type SettingsLoader } from "./GeneralTab";
import { HealthTab, type DoctorLoader } from "./HealthTab";

export const SETTINGS_TABS = [
  { id: "general", label: "General", path: pathForLane("settings") },
  { id: "health", label: "Health check", path: pathForLane("settings", "health") },
  { id: "dependencies", label: "Dependencies", path: pathForLane("settings", "dependencies") },
  { id: "alerts", label: "Alerts", path: pathForLane("settings", "alerts") },
] as const;

export type SettingsTab = (typeof SETTINGS_TABS)[number]["id"];

/** `/ui/settings/<tab>`; the bare lane, or anything else, is General. */
export function settingsTabFromSegment(segment: string | null): SettingsTab {
  return SETTINGS_TABS.find((tab) => tab.id === segment)?.id ?? "general";
}

export interface SettingsLoaders {
  loadSettings?: SettingsLoader;
  loadMeta?: MetaLoader;
  loadProject?: ProjectLoader;
  loadDoctor?: DoctorLoader;
  loadPackages?: PackagesLoader;
  loadHooks?: HooksLoader;
}

/**
 * Settings: how this server runs. Read-only. Each tab is mounted only while
 * it is open, so it reads its routes then, once, and never polls.
 */
export function SettingsScreen(loaders: SettingsLoaders) {
  const tab = settingsTabFromSegment(useSubpath());
  return (
    <div className="space-y-4">
      <ScreenHeader
        title="Settings"
        detail={
          <>
            How this server runs. Read-only: change these in <code>rocky.toml</code> or the <code>rocky serve</code>{" "}
            flags, then restart.
          </>
        }
      />
      <nav aria-label="Settings screens" className="flex flex-wrap gap-x-4 gap-y-1 border-b border-line text-sm">
        {SETTINGS_TABS.map((entry) => (
          <a
            key={entry.id}
            href={entry.path}
            aria-current={entry.id === tab ? "page" : undefined}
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
      {tab === "general" && (
        <GeneralTab
          loadSettings={loaders.loadSettings}
          loadMeta={loaders.loadMeta}
          loadProject={loaders.loadProject}
        />
      )}
      {tab === "health" && <HealthTab load={loaders.loadDoctor} />}
      {tab === "dependencies" && <DependenciesTab load={loaders.loadPackages} />}
      {tab === "alerts" && <AlertsTab load={loaders.loadHooks} />}
    </div>
  );
}
