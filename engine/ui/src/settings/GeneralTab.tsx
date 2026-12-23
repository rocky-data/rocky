import type { ReactNode } from "react";
import type { MetaOutput } from "@rocky-types/meta";
import type { ProjectOutput } from "@rocky-types/project";
import type { SettingsOutput, WebhookSecretStatus } from "@rocky-types/settings";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { Missing } from "../components";
import { StatusSentence, plural, type DataTone } from "../data/shared";
import { useResource, type Resource } from "../estate/useResource";
import { Card, Chips, Loading, Pill, Row, SettingsNotRead } from "./shared";

export type SettingsLoader = () => Promise<SettingsOutput>;
export type MetaLoader = () => Promise<MetaOutput>;
export type ProjectLoader = () => Promise<ProjectOutput>;

export const defaultSettingsLoader: SettingsLoader = () => apiGet<SettingsOutput>("settings");
export const defaultMetaLoader: MetaLoader = () => apiGet<MetaOutput>("meta");
export const defaultProjectLoader: ProjectLoader = () => apiGet<ProjectOutput>("project");

/** The same three names `rocky serve` treats as loopback. */
export function isLoopback(host: string): boolean {
  return host === "127.0.0.1" || host === "::1" || host === "localhost";
}

/** True for every token: a shared one, a person's and an agent's. */
const APPROVAL_NEEDS_PERSON = "An approval needs a person's named token (rocky serve --token-file), or a terminal.";

/** The access banner: which mode the server is in, and why. */
function accessBanner(settings: SettingsOutput): { tone: DataTone; title: string; why: string } {
  if (settings.token === null || settings.token === undefined) {
    return {
      tone: "warn",
      title: "Operator mode: no token is set.",
      why: isLoopback(settings.bind_host)
        ? `Every request can run and apply. ${APPROVAL_NEEDS_PERSON} The server listens on loopback only.`
        : `Every request can run and apply. ${APPROVAL_NEEDS_PERSON}`,
    };
  }
  if (settings.token.scope === "read-only") {
    return {
      tone: "none",
      title: "Read-only token.",
      why: "The server refuses every write made with this token, so the page's write buttons are disabled.",
    };
  }
  return {
    tone: "warn",
    title: "Operator mode: the token has full access.",
    why: `Anyone holding it can run and apply. ${APPROVAL_NEEDS_PERSON} With rocky serve --ui on loopback, and no token given by --token or ROCKY_SERVE_TOKEN, the server makes one itself.`,
  };
}

function webhookSecret(settings: SettingsOutput): { tone: DataTone; words: string; note: string } {
  const status: WebhookSecretStatus = settings.webhook_secret;
  if (status === "present") {
    return {
      tone: "ok",
      words: "Set",
      note: settings.scheduler
        ? "webhook trigger calls must be signed"
        : "used once the scheduler is on; the trigger route is off without it",
    };
  }
  if (status === "set_but_unusable") {
    return {
      tone: "warn",
      words: "Set but unusable",
      note: "ROCKY_WEBHOOK_SECRET is blank or not valid text; rocky serve --scheduler refuses to start",
    };
  }
  let note = "the scheduler is off, so the trigger route is off too";
  if (settings.scheduler) {
    note = isLoopback(settings.bind_host)
      ? "on loopback the trigger route accepts unsigned calls"
      : "the trigger route answers 404 until it is set";
  }
  return { tone: "warn", words: "Not set", note };
}

function ReadSection<T>({
  resource,
  what,
  command,
  children,
}: {
  resource: Resource<T>;
  what: string;
  command?: string;
  children: (value: T) => ReactNode;
}) {
  if (resource.kind === "loading") return <Loading what={what} />;
  if (resource.kind !== "ready") return <SettingsNotRead resource={resource} what={what} command={command} />;
  return <>{children(resource.value)}</>;
}

function ServerSections({ settings, meta }: { settings: SettingsOutput; meta: Resource<MetaOutput> }) {
  const banner = accessBanner(settings);
  const secret = webhookSecret(settings);
  const guarded = settings.ui || isLoopback(settings.bind_host);
  return (
    <>
      <StatusSentence tone={banner.tone}>
        <strong className="font-semibold">{banner.title}</strong> {banner.why}
      </StatusSentence>
      <Card title="Access" detail="Who can reach the server, and what they can do">
        <Row
          label="Listens on"
          note={isLoopback(settings.bind_host) ? "loopback only: not reachable from other machines" : undefined}
        >
          <code className="font-mono">{settings.bind_host}</code>
        </Row>
        <Row label="Token">
          {settings.token ? (
            <>
              {settings.token.name} · {settings.token.scope}
            </>
          ) : (
            <Missing reason="No token configured" />
          )}
        </Row>
        <Row
          label="Extra allowed hosts"
          note={
            guarded
              ? "loopback names and the bind host are always accepted"
              : "this server runs no Host check"
          }
        >
          <Chips values={settings.allowed_hosts} none="No extra hosts" />
        </Row>
        <Row label="Allowed origins">
          {settings.allowed_origins.length > 0 ? (
            <Chips values={settings.allowed_origins} none="" />
          ) : (
            <span className="text-muted">same origin only</span>
          )}
        </Row>
      </Card>
      <Card title="Services" detail="What this server does besides answering the UI">
        <Row label="Browser UI" note={settings.ui ? "served at /ui/" : undefined}>
          <Pill tone={settings.ui ? "ok" : "none"}>{settings.ui ? "On" : "Off"}</Pill>
        </Row>
        <Row label="Scheduler" note={settings.scheduler ? "the schedule status is on Project" : undefined}>
          <Pill tone={settings.scheduler ? "ok" : "none"}>{settings.scheduler ? "On" : "Off"}</Pill>
        </Row>
        <Row label="Webhook secret" note={secret.note}>
          <Pill tone={secret.tone}>{secret.words}</Pill>
        </Row>
      </Card>
      <Card title="State" detail="Where Rocky keeps runs, decisions and the audit log">
        <Row
          label="Backend"
          note={
            meta.kind === "ready" ? `state schema v${meta.value.state_schema_version}` : undefined
          }
        >
          {settings.state_backend ? (
            <code className="font-mono">{settings.state_backend}</code>
          ) : (
            <Missing
              reason={settings.config_status === "absent" ? "No rocky.toml" : "rocky.toml could not be read"}
            />
          )}
        </Row>
        <Row label="Concurrency control">
          {settings.concurrency_control ? (
            <code className="font-mono">{settings.concurrency_control}</code>
          ) : (
            <Missing
              reason={settings.config_status === "absent" ? "No rocky.toml" : "rocky.toml could not be read"}
            />
          )}
        </Row>
      </Card>
    </>
  );
}

function fileName(path: string): string {
  return path.split(/[/\\]/).filter(Boolean).pop() ?? path;
}

/**
 * The project as the server read it. Only names, types, counts and whether
 * the config loaded are drawn from `GET /api/v1/project`.
 */
function ProjectCard({ project }: { project: ProjectOutput }) {
  const loaded = project.config_error === null || project.config_error === undefined;
  const unread = !loaded ? "rocky.toml did not load" : project.config_path ? "None in rocky.toml" : "No rocky.toml";
  return (
    <Card title="Project" detail="A full check of rocky.toml, which needs every ${VAR} in it to be set. The State card reads less of the file, once, so it can show a value when this check fails.">
      <Row label="Name">{project.name}</Row>
      <Row label="Config">
        {project.config_path ? (
          <span className="flex flex-wrap items-center gap-2">
            <code className="font-mono">{fileName(project.config_path)}</code>
            <Pill tone={loaded ? "ok" : "fail"}>{loaded ? "loaded" : "did not load"}</Pill>
          </span>
        ) : (
          <Missing reason="This server has no config" />
        )}
        {!loaded && (
          <div className="mt-2 max-w-xl">
            <CommandBlock command="rocky validate" />
          </div>
        )}
      </Row>
      <Row label="Adapters">
        <Chips values={project.adapters.map((a) => `${a.name} (${a.adapter_type})`)} none={unread} />
      </Row>
      <Row label="Pipelines">
        <Chips values={project.pipelines.map((p) => `${p.name} (${p.pipeline_type})`)} none={unread} />
      </Row>
      <Row label="Models compiled">
        {typeof project.models_compiled === "number" ? (
          plural(project.models_compiled, "model", "models")
        ) : (
          <Missing reason="This server has no compile result yet" />
        )}
      </Row>
      <Row label="Branch approval">
        {project.branch_approval_required === true ? (
          "Required"
        ) : project.branch_approval_required === false ? (
          "Not required"
        ) : (
          <Missing reason={unread} />
        )}
      </Row>
    </Card>
  );
}

export function GeneralTab({
  loadSettings = defaultSettingsLoader,
  loadMeta = defaultMetaLoader,
  loadProject = defaultProjectLoader,
}: {
  loadSettings?: SettingsLoader;
  loadMeta?: MetaLoader;
  loadProject?: ProjectLoader;
}) {
  // Three reads, each its own state: one refusal does not blank the others.
  const settings = useResource(loadSettings, []);
  const meta = useResource(loadMeta, []);
  const project = useResource(loadProject, []);
  return (
    <div className="space-y-5">
      <ReadSection resource={settings} what="the server setup">
        {(value) => <ServerSections settings={value} meta={meta} />}
      </ReadSection>
      <ReadSection resource={project} what="the project" command="rocky validate">
        {(value) => <ProjectCard project={value} />}
      </ReadSection>
      <ReadSection resource={meta} what="the engine version">
        {(value) => (
          <p className="text-xs text-muted">
            rocky {value.engine_version} · state schema v{value.state_schema_version}
          </p>
        )}
      </ReadSection>
    </div>
  );
}
