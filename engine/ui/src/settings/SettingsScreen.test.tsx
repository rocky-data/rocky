import { fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { DoctorOutput } from "@rocky-types/doctor";
import type { HooksListOutput } from "@rocky-types/hooks_list";
import type { MetaOutput } from "@rocky-types/meta";
import type { PackageListEntry, PackageListOutput } from "@rocky-types/package_list";
import type { ProjectOutput } from "@rocky-types/project";
import type { SettingsOutput } from "@rocky-types/settings";
import { ApiError } from "../api";
import { afterTenMinutes } from "../test/noPolling";
import { SettingsScreen } from "./SettingsScreen";

const SETTINGS: SettingsOutput = {
  bind_host: "127.0.0.1",
  allowed_hosts: [],
  allowed_origins: [],
  scheduler: true,
  ui: true,
  webhook_secret: "absent",
  token: null,
  state_backend: "local",
  concurrency_control: "off",
  config_status: "loaded",
};

const META: MetaOutput = {
  engine_version: "9.9.9",
  state_schema_version: 36,
  schemas_hash: "h",
  config_hash: null,
  capabilities: [],
  routes: [],
  token_scope: null,
};

const PROJECT: ProjectOutput = {
  name: "shop",
  config_path: "/srv/work/shop/rocky.toml",
  pipelines: [{ name: "ingest", pipeline_type: "replication" }],
  adapters: [{ name: "default", adapter_type: "duckdb" }],
  models_compiled: 3,
  diagnostics: { total: 0, warnings: 0, has_errors: false },
  branch_approval_required: false,
};

const DOCTOR: DoctorOutput = {
  command: "doctor",
  overall: "warning",
  checks: [
    { name: "config", status: "healthy", message: "Config syntax valid", duration_ms: 12 },
    { name: "scheduler", status: "warning", message: "No tick yet", duration_ms: 3, details: [["lock", "free"]] },
  ],
  suggestions: ["Run rocky tick once"],
};

function pkg(over: Partial<PackageListEntry>): PackageListEntry {
  return {
    name: "stripe",
    hub: "fivetran/stripe",
    version: "1.2.0",
    version_spec: ">=1.0.0,<2.0.0",
    dbt_version: "1.9.0",
    adapter: "duckdb",
    target_schema: "stripe",
    mode: "vendored",
    compiled_at: "2026-11-01T00:00:00Z",
    includes: [],
    models: ["a", "b"],
    sources: [],
    files_modified: [],
    files_missing: [],
    files_incoming: [],
    ...over,
  };
}

const PACKAGES: PackageListOutput = {
  command: "package_list",
  version: "9.9.9",
  lockfile: "rocky-packages.lock",
  count: 2,
  packages: [
    pkg({}),
    pkg({
      name: "shopify",
      files_modified: ["models/x.sql", "models/y.sql"],
      files_missing: ["models/z.sql"],
      files_incoming: ["models/x.sql.incoming"],
    }),
  ],
};

const HOOKS: HooksListOutput = {
  total: 2,
  hooks: [
    {
      event: "on_pipeline_error",
      command: "curl …",
      timeout_ms: 10000,
      on_failure: "Warn",
      env_keys: ["SLACK_TOKEN"],
    },
  ],
  webhooks: [
    {
      event: "on_pipeline_complete",
      url: "https://hooks.example.com",
      method: "POST",
      timeout_ms: 1500,
      on_failure: "Abort",
      async_mode: true,
      retry_count: 2,
      header_keys: ["Authorization"],
    },
  ],
};

function loaders() {
  return {
    loadSettings: vi.fn(async () => SETTINGS),
    loadMeta: vi.fn(async () => META),
    loadProject: vi.fn(async () => PROJECT),
    loadDoctor: vi.fn(async () => DOCTOR),
    loadPackages: vi.fn(async () => PACKAGES),
    loadHooks: vi.fn(async () => HOOKS),
  };
}

function at(path: string) {
  window.history.pushState(null, "", path);
}

function refusal(status: number, code: string): ApiError {
  return new ApiError(status, { code, message: "no" });
}

afterEach(() => {
  at("/ui/");
  vi.restoreAllMocks();
});

describe("Settings: General", () => {
  beforeEach(() => at("/ui/settings"));

  it("leads with the access mode and flags a missing webhook secret", async () => {
    render(<SettingsScreen {...loaders()} />);
    const banner = (await screen.findByText("Operator mode: no token is set.")).closest("[role=status]");
    expect(banner).toHaveAttribute("data-tone", "warn");
    expect(screen.getByText("Not set").className).toContain("bg-warn-soft");
    expect(screen.getByText("on loopback the trigger route accepts unsigned calls")).toBeInTheDocument();
  });

  it.each([
    [{ token: { name: "default", scope: "read-only" as const } }, "Read-only token."],
    [{ token: { name: "default", scope: "full" as const } }, "Operator mode: the token has full access."],
  ])("names the mode a token gives: %o", async (over, title) => {
    render(<SettingsScreen {...loaders()} loadSettings={async () => ({ ...SETTINGS, ...over })} />);
    expect(await screen.findByText(title)).toBeInTheDocument();
  });

  it.each([
    [{ scheduler: false }, "the scheduler is off, so the trigger route is off too"],
    [{ bind_host: "0.0.0.0" }, "the trigger route answers 404 until it is set"],
  ])("does not claim unsigned calls are accepted: %o", async (over, note) => {
    render(<SettingsScreen {...loaders()} loadSettings={async () => ({ ...SETTINGS, ...over })} />);
    expect(await screen.findByText(note)).toBeInTheDocument();
    expect(screen.queryByText(/accepts unsigned/)).toBeNull();
  });

  it("shows the config file name only", async () => {
    render(<SettingsScreen {...loaders()} />);
    const project = await screen.findByRole("region", { name: "Project" });
    expect(within(project).getByText("rocky.toml")).toBeInTheDocument();
    expect(project.textContent).not.toContain("/srv/work");
  });

  it("reports a config that did not load by status and command", async () => {
    const marker = "MARKER-7f3a";
    const { container } = render(
      <SettingsScreen
        {...loaders()}
        loadProject={async () => ({
          ...PROJECT,
          config_error: `line 3: ${marker}`,
          compile_error: `models: ${marker}`,
          pipelines: [],
          adapters: [],
          models_compiled: undefined,
          branch_approval_required: undefined,
        })}
      />,
    );
    expect(await screen.findByText("did not load")).toBeInTheDocument();
    expect(screen.getByText("rocky validate")).toBeInTheDocument();
    expect(container.innerHTML).not.toContain(marker);
  });

  it("keeps the project when the settings read is refused", async () => {
    render(
      <SettingsScreen
        {...loaders()}
        loadSettings={async () => {
          throw refusal(503, "engine_busy");
        }}
      />,
    );
    expect(await screen.findByText("engine_busy")).toBeInTheDocument();
    expect(screen.getByRole("region", { name: "Project" })).toBeInTheDocument();
  });

  it("reads each route once and does not poll", async () => {
    const reads = loaders();
    await afterTenMinutes(() => render(<SettingsScreen {...reads} />));
    expect(reads.loadSettings).toHaveBeenCalledTimes(1);
    expect(reads.loadMeta).toHaveBeenCalledTimes(1);
    expect(reads.loadProject).toHaveBeenCalledTimes(1);
    expect(reads.loadDoctor).not.toHaveBeenCalled();
    expect(reads.loadHooks).not.toHaveBeenCalled();
  });
});

describe("Settings: Health check", () => {
  beforeEach(() => at("/ui/settings/health"));

  it("shows the verdict, each check and the suggestions", async () => {
    render(<SettingsScreen {...loaders()} />);
    expect(await screen.findByText("Working, with 1 warning.")).toBeInTheDocument();
    const checks = screen.getByRole("list", { name: "Checks" });
    expect(within(checks).getByText("No tick yet")).toBeInTheDocument();
    expect(within(checks).getByText("12 ms")).toBeInTheDocument();
    expect(within(checks).getByText("free")).toBeInTheDocument();
    expect(screen.getByText("Run rocky tick once")).toBeInTheDocument();
    expect(screen.getByText("rocky doctor --check-set local")).toBeInTheDocument();
  });

  it("puts the verdict before the note and the Run checks button", async () => {
    render(<SettingsScreen {...loaders()} />);
    const verdictText = await screen.findByText("Working, with 1 warning.");
    const button = screen.getByRole("button", { name: "Run checks" });
    expect(verdictText.compareDocumentPosition(button) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("reads again on Run checks, and on nothing else", async () => {
    const reads = loaders();
    await afterTenMinutes(() => render(<SettingsScreen {...reads} />));
    expect(reads.loadDoctor).toHaveBeenCalledTimes(1);
    fireEvent.click(await screen.findByRole("button", { name: "Run checks" }));
    expect(await screen.findByText("Working, with 1 warning.")).toBeInTheDocument();
    expect(reads.loadDoctor).toHaveBeenCalledTimes(2);
  });

  it("never says passed when the checks were not read", async () => {
    render(
      <SettingsScreen
        {...loaders()}
        loadDoctor={async () => {
          throw refusal(503, "engine_busy");
        }}
      />,
    );
    expect(await screen.findByText("engine_busy")).toBeInTheDocument();
    expect(screen.queryByText(/passed/)).toBeNull();
  });

  it("is not working when a check is critical", async () => {
    render(
      <SettingsScreen
        {...loaders()}
        loadDoctor={async () => ({
          ...DOCTOR,
          overall: "critical",
          checks: [{ name: "config", status: "critical" as const, message: "Config invalid", duration_ms: 0 }],
        })}
      />,
    );
    expect(await screen.findByText("Not working: 1 critical check.")).toBeInTheDocument();
  });
});

describe("Settings: Dependencies", () => {
  beforeEach(() => at("/ui/settings/dependencies"));

  it("shows version, wanted range, and every way files differ", async () => {
    render(<SettingsScreen {...loaders()} />);
    const table = await screen.findByRole("table", { name: "Packages" });
    expect(within(table).getAllByText(">=1.0.0,<2.0.0")).toHaveLength(2);
    expect(within(table).getByText("2 files changed locally").className).toContain("bg-warn-soft");
    expect(within(table).getByText("1 file missing")).toBeInTheDocument();
    expect(within(table).getByText("1 new upstream file waiting")).toBeInTheDocument();
    expect(within(table).getByText("match the lockfile")).toBeInTheDocument();
    expect(screen.getByRole("status").textContent).toContain("1 of 2 packages has files");
  });

  it("says when the lockfile lists no package", async () => {
    const reads = loaders();
    reads.loadPackages = vi.fn(async () => ({ ...PACKAGES, packages: [], count: 0 }));
    await afterTenMinutes(() => render(<SettingsScreen {...reads} />));
    expect(await screen.findByRole("status")).toHaveTextContent("No vendored packages: rocky-packages.lock lists none.");
    expect(reads.loadPackages).toHaveBeenCalledTimes(1);
  });
});

describe("Settings: Alerts", () => {
  beforeEach(() => at("/ui/settings/alerts"));

  it("lists hooks and webhooks with names of variables and headers", async () => {
    render(<SettingsScreen {...loaders()} />);
    const hooks = await screen.findByRole("table", { name: "Hooks" });
    expect(within(hooks).getByText("curl …")).toBeInTheDocument();
    expect(within(hooks).getByText("10 s")).toBeInTheDocument();
    expect(within(hooks).getByText("SLACK_TOKEN")).toBeInTheDocument();
    const webhooks = screen.getByRole("table", { name: "Webhooks" });
    expect(within(webhooks).getByText("https://hooks.example.com")).toBeInTheDocument();
    expect(within(webhooks).getByText("Authorization")).toBeInTheDocument();
    expect(within(webhooks).getByText("1500 ms")).toBeInTheDocument();
    expect(screen.getByText("rocky hooks test on_pipeline_error")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /send test/i })).toBeNull();
  });

  it("draws only the fields it names, never anything else the payload carries", async () => {
    const extra = "MARKER-91bd";
    const { container } = render(
      <SettingsScreen
        {...loaders()}
        loadHooks={async () => ({
          ...HOOKS,
          hooks: HOOKS.hooks.map((hook) => ({ ...hook, env: { SLACK_TOKEN: extra } })),
          webhooks: HOOKS.webhooks.map((hook) => ({ ...hook, headers: { Authorization: extra } })),
        })}
      />,
    );
    await screen.findByRole("table", { name: "Hooks" });
    expect(container.innerHTML).not.toContain(extra);
  });

  it("reads once and does not poll", async () => {
    const reads = loaders();
    await afterTenMinutes(() => render(<SettingsScreen {...reads} />));
    expect(reads.loadHooks).toHaveBeenCalledTimes(1);
    expect(reads.loadSettings).not.toHaveBeenCalled();
  });
});
