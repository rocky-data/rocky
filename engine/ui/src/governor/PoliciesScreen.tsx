import type {
  PolicyEffect,
  PolicyFreezeInForce,
  PolicyFreezeSources,
  PolicyRuleEntry,
  PolicyRuleScopeOutput,
  PolicyRulesOutput,
} from "@rocky-types/policy_show";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { Missing, ScreenHeader, StatusCard, TABLE } from "../components";
import { shellQuote } from "../data/RunsScreen";
import { useResource } from "../estate/useResource";
import { ConfirmedWrite, defaultJobClient, jobBusy, useJob, useWriteAccess, type JobClient } from "../operator";
import { FreezeJobLine } from "./FreezeControls";

export type PolicyLoader = () => Promise<PolicyRulesOutput>;

/** One read on open. The screen re-reads only after a lift succeeds. */
export const defaultPolicyLoader: PolicyLoader = () => apiGet<PolicyRulesOutput>("policy");

const SHOW_COMMAND = "rocky policy show";

/** An outcome in the UI's words. */
export const EFFECT_WORDS: Record<PolicyEffect, string> = {
  allow: "allow",
  require_review: "needs review",
  deny: "deny",
};

const EFFECT_CHIP: Record<PolicyEffect, string> = {
  allow: "bg-ok-soft text-ok-ink",
  require_review: "bg-warn-soft text-warn-ink",
  deny: "bg-fail-soft text-fail-ink",
};

function plural(n: number, one: string, many: string): string {
  return `${n} ${n === 1 ? one : many}`;
}

/**
 * A rule's scope, one entry per condition the engine counts
 * (`rocky-core/src/policy.rs`, `scope_constraints`). All model globs are one
 * condition (any one matches), all tags are one (every one must match), and
 * so are the classifications and the excluded classifications. `any` and a
 * scope that narrows nothing both cover every model. `max_downstreams` is
 * listed last: it is applied after the rule matches, not as a match condition.
 */
export function scopeParts(scope: PolicyRuleScopeOutput): string[] {
  const parts: string[] = [];
  if (scope.layer != null && scope.layer !== "") parts.push(`layer=${scope.layer}`);
  if (scope.models.length > 0) parts.push(`model=${scope.models.join(" or ")}`);
  const tags = Object.entries(scope.tags).map(([key, value]) => (value === "" ? `tag=${key}` : `tag=${key}=${value}`));
  if (tags.length > 0) parts.push(tags.join(" and "));
  if (scope.classifications.length > 0) parts.push(`classification=${scope.classifications.join(" or ")}`);
  if (scope.exclude_classifications.length > 0) {
    parts.push(`not classification=${scope.exclude_classifications.join(" or ")}`);
  }
  if (scope.contracted === true) parts.push("contracted");
  if (scope.contracted === false) parts.push("not contracted");
  if (parts.length === 0) parts.push("every model");
  if (scope.max_downstreams != null) parts.push(`at most ${scope.max_downstreams} downstream models`);
  return parts;
}

/**
 * Whether a rule's autonomy budget is used up: `used` reached `failures`.
 * An unknown `used` is not used up, and not "fine" either: the row shows a
 * grey dash, never a 0.
 */
export function budgetUsedUp(rule: PolicyRuleEntry): boolean {
  const budget = rule.autonomy_budget;
  return budget != null && budget.used != null && budget.used >= budget.failures;
}

/** Why `used` is absent, from the one fact the payload carries. */
function unknownUsedReason(sources: PolicyFreezeSources): string {
  return sources.ledger === "local_mirror"
    ? "not counted: the decision ledger is on a remote [state] backend, and the local copy can be stale"
    : "not counted: the budget window does not parse";
}

/**
 * Whether the freeze list holds every freeze in force. With no `[policy]`
 * block the engine reads no freeze source at all; with a remote ledger it
 * reads only the local copy.
 */
type FreezeReading = "not_read" | "partial" | "complete";

export function freezeReading(sources: PolicyFreezeSources): FreezeReading {
  if (sources.ledger === "not_consulted" && sources.markers === "not_consulted") return "not_read";
  if (sources.ledger === "local_mirror") return "partial";
  return "complete";
}

/**
 * The Policies screen, from `GET /api/v1/policy`: the rules as configured,
 * the default an agent gets when no rule matches, and the change freezes in
 * force. Read-only: a rule changes only through a reviewed commit to the
 * `[policy]` block of `rocky.toml`. The one write here is lifting a change
 * freeze, the same `unfreeze` job the Inbox runs.
 */
export function PoliciesScreen({
  load = defaultPolicyLoader,
  jobs = defaultJobClient,
}: {
  load?: PolicyLoader;
  jobs?: JobClient;
}) {
  const policy = useResource(load, [load]);
  return (
    <div className="space-y-4">
      <ScreenHeader
        title="Policies"
        detail="What agents and humans may change, and the change freezes in force. Rules change only through a reviewed commit."
      />
      {policy.kind === "loading" && <p className="text-sm text-muted">Loading policy…</p>}
      {policy.kind === "refused" && (
        <StatusCard
          label={`refused (${policy.error.status})`}
          value={policy.error.envelope.code}
          tone="risk"
          sub={policy.error.envelope.remediation_hint ?? policy.error.envelope.message}
        />
      )}
      {policy.kind === "unreachable" && (
        <StatusCard label="engine" value="unreachable" tone="risk" sub={policy.message} />
      )}
      {policy.kind === "ready" && <PolicyBody output={policy.value} jobs={jobs} onChanged={policy.reload} />}
    </div>
  );
}

function PolicyBody({
  output,
  jobs,
  onChanged,
}: {
  output: PolicyRulesOutput;
  jobs: JobClient;
  onChanged: () => void;
}) {
  const reading = freezeReading(output.freeze_sources);
  const usedUp = output.rules.filter(budgetUsedUp);
  return (
    <div className="space-y-4">
      <StatusSentence output={output} reading={reading} usedUp={usedUp.length} />
      {reading !== "not_read" && output.freezes.length > 0 && (
        <FreezesSection output={output} reading={reading} jobs={jobs} onChanged={onChanged} />
      )}
      <RulesSection output={output} />
      {reading === "not_read" || output.freezes.length === 0 ? (
        <FreezesSection output={output} reading={reading} jobs={jobs} onChanged={onChanged} />
      ) : null}
      <Footer />
    </div>
  );
}

function StatusSentence({
  output,
  reading,
  usedUp,
}: {
  output: PolicyRulesOutput;
  reading: FreezeReading;
  usedUp: number;
}) {
  const defaultWords = EFFECT_WORDS[output.default_agent_effect];
  if (!output.configured) {
    return (
      <p role="status" className="rounded-md border border-line bg-surface px-4 py-3 text-sm text-ink-2">
        No policy rules yet: <code>rocky.toml</code> has no <code>[policy]</code> block. An agent gets{" "}
        <strong>{defaultWords}</strong> on every change, and a human is never gated. No change freeze is enforced.
      </p>
    );
  }
  const attention = output.freezes.length > 0 || usedUp > 0;
  const freezeWords =
    reading === "partial"
      ? `${plural(output.freezes.length, "change freeze", "change freezes")} in force that this server could see (the list can miss another server's)`
      : `${plural(output.freezes.length, "change freeze", "change freezes")} in force`;
  return (
    <p
      role="status"
      className={`rounded-md border px-4 py-3 text-sm ${
        attention ? "border-warn bg-warn-soft text-warn-ink" : "border-line bg-surface text-ink-2"
      }`}
    >
      {plural(output.rules.length, "rule", "rules")}; an agent gets {defaultWords} when none matches. {freezeWords}
      {usedUp > 0 ? `, and ${plural(usedUp, "rule has", "rules have")} used up its autonomy budget` : ""}.
    </p>
  );
}

function EffectChip({ effect }: { effect: PolicyEffect }) {
  return (
    <span data-effect={effect} className={`rounded-chip px-2 py-0.5 text-xs font-medium ${EFFECT_CHIP[effect]}`}>
      {EFFECT_WORDS[effect]}
    </span>
  );
}

function ActorTag({ principal }: { principal: "agent" | "human" }) {
  return <span className={principal === "agent" ? "r-tag-agent" : "r-tag-human"}>{principal}</span>;
}

const RULE_COLUMNS = ["#", "Actor", "Action", "Scope", "Outcome", "Verify after", "Autonomy budget"];

function RulesSection({ output }: { output: PolicyRulesOutput }) {
  return (
    <section aria-label="Rules" className="space-y-2">
      <h3 className="text-base font-semibold text-ink">Rules</h3>
      <p className="text-sm text-muted">
        In file order. A matching deny always wins. Otherwise a rule wins over another when it matches every
        condition the other matches, plus more. When neither rule covers the other, the stricter outcome wins, then
        the earlier rule. A refined action, such as <code>schema_change.breaking</code>, counts as one more condition.
        A used-up autonomy budget turns an allow into needs review until the failures age out of the window.
      </p>
      {output.rules.length === 0 && (
        <p className="text-sm text-ink-2">No rules yet. Every change by an agent gets the default below.</p>
      )}
      <div className={TABLE.scroller}>
        <table className={TABLE.table} aria-label="Rules">
          <thead className={TABLE.head}>
            <tr>
              {RULE_COLUMNS.map((c) => (
                <th key={c} scope="col" className={TABLE.th}>
                  {c}
                </th>
              ))}
            </tr>
          </thead>
          <tbody className="text-ink">
            {output.rules.map((rule) => (
              <RuleRow key={rule.id} rule={rule} sources={output.freeze_sources} />
            ))}
            <tr className={`${TABLE.row} bg-surface-2`} data-default-row="">
              <td className={`${TABLE.td} text-muted`}>default</td>
              <td className={TABLE.td}>
                <ActorTag principal="agent" />
              </td>
              <td className={TABLE.td}>any change</td>
              <td className={`${TABLE.td} text-ink-2`}>no rule matches</td>
              <td className={TABLE.td}>
                <EffectChip effect={output.default_agent_effect} />
              </td>
              <td className={TABLE.td}>
                <Missing reason="the default has no verify-after checks" />
              </td>
              <td className={TABLE.td}>
                <Missing reason="the default has no autonomy budget" />
              </td>
            </tr>
          </tbody>
        </table>
      </div>
      <p className="text-xs text-muted">A human is never gated when no rule matches. Reading is always allowed.</p>
    </section>
  );
}

function RuleRow({ rule, sources }: { rule: PolicyRuleEntry; sources: PolicyFreezeSources }) {
  const usedUp = budgetUsedUp(rule);
  const budget = rule.autonomy_budget;
  const verify = rule.verify_after ?? [];
  return (
    <tr className={`${TABLE.row} ${usedUp ? "bg-warn-soft" : ""}`} data-used-up={usedUp ? "" : undefined}>
      <td className={`${TABLE.td} r-id`}>{rule.id}</td>
      <td className={TABLE.td}>
        <ActorTag principal={rule.principal} />
      </td>
      <td className={`${TABLE.td} font-mono text-xs`}>{rule.capability}</td>
      <td className={TABLE.td}>
        <ul className="flex flex-wrap gap-1.5" aria-label={`Scope of rule ${rule.id}`}>
          {scopeParts(rule.scope).map((part) => (
            <li key={part} className="rounded-chip border border-line px-2 py-0.5 font-mono text-xs text-ink-2">
              {part}
            </li>
          ))}
        </ul>
      </td>
      <td className={TABLE.td}>
        <EffectChip effect={rule.effect} />
        {usedUp && rule.effect === "allow" && (
          <span className="ml-2 text-xs text-warn-ink">now needs review</span>
        )}
      </td>
      <td className={`${TABLE.td} font-mono text-xs`}>
        {verify.length === 0 ? <Missing reason="this rule names no verify-after checks" /> : verify.join(", ")}
      </td>
      <td className={TABLE.td}>
        {budget == null ? (
          <Missing reason="this rule has no autonomy budget" />
        ) : (
          <span className={usedUp ? "font-medium text-warn-ink" : "text-ink-2"}>
            {budget.used == null ? <Missing reason={unknownUsedReason(sources)} /> : budget.used} of{" "}
            {plural(budget.failures, "failure", "failures")} in {budget.window}
            {usedUp ? " (used up)" : ""}
          </span>
        )}
      </td>
    </tr>
  );
}

function ledgerWords(sources: PolicyFreezeSources): string {
  switch (sources.ledger) {
    case "read":
      return "decision ledger read";
    case "absent":
      return "no decision ledger yet";
    case "local_mirror":
      return "decision ledger read from the local copy of a remote [state] backend";
    case "not_consulted":
      return "decision ledger not read";
  }
}

function markerWords(sources: PolicyFreezeSources): string {
  switch (sources.markers) {
    case "read":
      return "durable freeze markers read";
    case "not_configured":
      return "no durable freeze markers configured";
    case "not_consulted":
      return "durable freeze markers not read";
  }
}

function FreezesSection({
  output,
  reading,
  jobs,
  onChanged,
}: {
  output: PolicyRulesOutput;
  reading: FreezeReading;
  jobs: JobClient;
  onChanged: () => void;
}) {
  return (
    <section aria-label="Change freezes" className="space-y-2">
      <h3 className="text-base font-semibold text-ink">Change freezes</h3>
      {reading === "not_read" ? (
        <p className="text-sm text-ink-2">
          <Missing reason="not read: with no [policy] block the engine reads no freeze source" /> Not read: with no{" "}
          <code>[policy]</code> block, no change freeze is enforced.
        </p>
      ) : (
        <>
          <p className="text-sm text-muted">
            A change freeze blocks the matching actions until it is lifted. Sources: {ledgerWords(output.freeze_sources)};{" "}
            {markerWords(output.freeze_sources)}.
          </p>
          {reading === "partial" && (
            <p role="note" className="rounded-md border border-warn bg-warn-soft px-3 py-2 text-xs text-warn-ink">
              This list can miss a change freeze that another server recorded. An apply reads the remote ledger first,
              so it still obeys that freeze.
            </p>
          )}
          {output.freezes.length === 0 ? (
            <p className="text-sm text-ink-2">No change freeze in force.</p>
          ) : (
            <ul aria-label="Change freezes in force" className="r-card divide-y divide-divider">
              {output.freezes.map((freeze, index) => (
                <FreezeRow
                  key={`${freeze.source}|${freeze.freeze_id ?? ""}|${freeze.plan_id ?? ""}|${freeze.principal ?? ""}|${freeze.scope}|${index}`}
                  freeze={freeze}
                  jobs={jobs}
                  onChanged={onChanged}
                />
              ))}
            </ul>
          )}
        </>
      )}
    </section>
  );
}

/**
 * What a lift sends. A marker whose body could not be read has no principal:
 * it is in force for both actors on every model, and `rocky policy unfreeze`
 * lifts it only with no principal and scope `any`.
 */
export function unfreezeArgs(freeze: PolicyFreezeInForce): { principal?: "agent" | "human"; scope: string } {
  return freeze.principal == null ? { scope: "any" } : { principal: freeze.principal, scope: freeze.scope };
}

export function unfreezeCommand(freeze: PolicyFreezeInForce): string {
  const args = unfreezeArgs(freeze);
  const principal = args.principal === undefined ? "" : ` --principal ${args.principal}`;
  return `rocky policy unfreeze${principal} --scope ${shellQuote(args.scope)}`;
}

function scopeWords(scope: string): string {
  return scope === "any" ? "every model" : scope;
}

function FreezeRow({
  freeze,
  jobs,
  onChanged,
}: {
  freeze: PolicyFreezeInForce;
  jobs: JobClient;
  onChanged: () => void;
}) {
  const access = useWriteAccess();
  const unreadable = freeze.principal == null;
  const name = unreadable
    ? "unreadable marker (agent and human) on every model"
    : `${freeze.principal} on ${scopeWords(freeze.scope)}`;
  const label = `Lift change freeze: ${name}`;
  const unfreeze = useJob("unfreeze", jobs, onChanged, {
    subject: `${freeze.principal ?? "both"}|${freeze.scope}|${freeze.plan_id ?? freeze.freeze_id ?? ""}`,
    label,
  });
  return (
    <li className="space-y-2 px-4 py-3">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
        {freeze.principal == null ? (
          <span className="rounded-chip bg-warn-soft px-2 py-0.5 text-xs font-medium text-warn-ink">unreadable marker</span>
        ) : (
          <ActorTag principal={freeze.principal} />
        )}
        <span className="font-mono text-sm text-ink">{scopeWords(freeze.scope)}</span>
        <span className="text-xs text-muted">from the {freeze.source === "marker" ? "durable marker" : freeze.source}</span>
        <span className="text-xs text-muted">
          since {freeze.since == null ? <Missing reason="the source did not record when" /> : freeze.since}
        </span>
      </div>
      <p className="break-words text-sm text-ink-2">{freeze.reason}</p>
      {access.kind === "read_only" ? (
        <div className="space-y-1">
          <p className="text-xs text-muted">This page is read-only. Lift it in a terminal:</p>
          <CommandBlock command={unfreezeCommand(freeze)} />
        </div>
      ) : (
        <>
          <ConfirmedWrite
            label={label}
            question={
              unreadable
                ? "Lift every unreadable marker and every change freeze on scope any, for both agent and human? Those actions can run again."
                : `Lift the change freeze on ${name}? Those actions can run again.`
            }
            confirmLabel="Confirm lift"
            busy={jobBusy(unfreeze.view)}
            onConfirm={() => unfreeze.start(unfreezeArgs(freeze))}
          />
          <FreezeJobLine label={label} view={unfreeze.view} cancel={unfreeze.cancel} />
        </>
      )}
    </li>
  );
}

function Footer() {
  return (
    <div className="space-y-1">
      <p className="text-xs text-muted">
        To change a rule, edit the <code>[policy]</code> block of <code>rocky.toml</code> in a reviewed commit. The same
        report in a terminal:
      </p>
      <CommandBlock command={SHOW_COMMAND} />
    </div>
  );
}
