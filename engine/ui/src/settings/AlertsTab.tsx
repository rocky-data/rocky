import type { HooksListOutput } from "@rocky-types/hooks_list";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { DATA_TABLE, StatusSentence, plural } from "../data/shared";
import { useResource } from "../estate/useResource";
import { Card, Chips, Loading, SettingsNotRead } from "./shared";

export type HooksLoader = () => Promise<HooksListOutput>;

export const defaultHooksLoader: HooksLoader = () => apiGet<HooksListOutput>("hooks");

/** `method` is free text in `rocky.toml`, so only a known method is drawn. */
const HTTP_METHODS = new Set(["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"]);

/** A timeout in the largest unit that keeps it exact. */
export function formatTimeout(ms: number): string {
  return ms >= 1000 && ms % 1000 === 0 ? `${ms / 1000} s` : `${ms} ms`;
}

function Head({ names }: { names: string[] }) {
  return (
    <thead className={DATA_TABLE.head}>
      <tr>
        {names.map((name) => (
          <th key={name} scope="col" className={DATA_TABLE.th}>
            {name}
          </th>
        ))}
      </tr>
    </thead>
  );
}

const MONO = `${DATA_TABLE.td} font-mono text-xs`;

/**
 * `GET /api/v1/hooks`. The route runs no hook. It sends a command's program
 * name only, a webhook's scheme and host only, and the names (never the
 * values) of variables and headers. This draws those fields and no others.
 */
export function AlertsTab({ load = defaultHooksLoader }: { load?: HooksLoader }) {
  const hooks = useResource(load, []);
  if (hooks.kind === "loading") return <Loading what="the hook list" />;
  if (hooks.kind !== "ready") return <SettingsNotRead resource={hooks} what="the hook list" command="rocky hooks list" />;
  const { hooks: shell, webhooks, total } = hooks.value;
  const events = [...new Set([...shell, ...webhooks].map((entry) => entry.event))];
  return (
    <div className="space-y-5">
      <StatusSentence tone="none">
        {total === 0
          ? "No hooks or webhooks are configured."
          : `${plural(shell.length, "hook", "hooks")} and ${plural(webhooks.length, "webhook", "webhooks")} configured. rocky run does not act on their outcome.`}
      </StatusSentence>
      {shell.length > 0 && (
        <Card title="Hooks" detail="Commands Rocky runs when something happens. Only the program name is sent here: arguments and variable values are not.">
          <div className="overflow-x-auto border-t border-divider" tabIndex={0}>
            <table aria-label="Hooks" className={DATA_TABLE.table}>
              <Head names={["Event", "Program", "On failure", "Timeout", "Variable names"]} />
              <tbody>
                {shell.map((hook, index) => (
                  <tr key={`${hook.event}-${index}`} className={DATA_TABLE.row}>
                    <td className={MONO}>{hook.event}</td>
                    <td className={MONO}>{hook.command}</td>
                    <td className={DATA_TABLE.td}>{hook.on_failure}</td>
                    <td className={`${DATA_TABLE.td} tabular-nums`}>{formatTimeout(hook.timeout_ms)}</td>
                    <td className={DATA_TABLE.td}>
                      <Chips values={hook.env_keys} none="This hook sets no variables" />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      )}
      {webhooks.length > 0 && (
        <Card title="Webhooks" detail="Endpoints Rocky calls when something happens. Only the scheme and host are sent here, and header names without their values.">
          <div className="overflow-x-auto border-t border-divider" tabIndex={0}>
            <table aria-label="Webhooks" className={DATA_TABLE.table}>
              <Head names={["Event", "Endpoint", "Method", "On failure", "Timeout", "Retries", "Header names"]} />
              <tbody>
                {webhooks.map((hook, index) => (
                  <tr key={`${hook.event}-${index}`} className={DATA_TABLE.row}>
                    <td className={MONO}>{hook.event}</td>
                    <td className={MONO}>{hook.url}</td>
                    <td className={DATA_TABLE.td}>
                      {HTTP_METHODS.has(hook.method.toUpperCase()) ? hook.method : "…"}
                      {hook.async_mode && <span className="text-muted"> · async</span>}
                    </td>
                    <td className={DATA_TABLE.td}>{hook.on_failure}</td>
                    <td className={`${DATA_TABLE.td} tabular-nums`}>{formatTimeout(hook.timeout_ms)}</td>
                    <td className={`${DATA_TABLE.td} tabular-nums`}>{hook.retry_count}</td>
                    <td className={DATA_TABLE.td}>
                      <Chips values={hook.header_keys} none="This webhook sets no headers" />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      )}
      <div className="max-w-xl space-y-1">
        <p className="text-xs text-muted">
          {events.length > 0
            ? "To try an event from a terminal. This runs its hooks for real:"
            : "In a terminal:"}
        </p>
        <CommandBlock command="rocky hooks list" />
        {events.map((event) => (
          <CommandBlock key={event} command={`rocky hooks test ${event}`} />
        ))}
      </div>
    </div>
  );
}
