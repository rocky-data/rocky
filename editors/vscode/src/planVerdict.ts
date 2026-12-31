import type {
  BreakingSeverity,
  PlanOutput,
  SemanticPlanVerdict,
} from "./types/generated/plan";
import { formatBreakingChange } from "./webviews/reviewPanel";

/** The git ref `rocky plan --semantic` compares with. Passed as `--base`. */
export const PLAN_BASE_REF = "main";

/** Shown with every verdict, a clean one included. */
export const PLAN_SCOPE_NOTE =
  "This check covers the output schema of every model, not changes in row values.";

const SEVERITY_ORDER: Record<BreakingSeverity, number> = {
  breaking: 0,
  warning: 1,
  info: 2,
};

/**
 * What the plan view knows about breaking changes.
 *
 * `no_baseline`: the check ran and the CLI sent no verdict. The CLI omits the
 * verdict when it cannot compile one side. It does not say which side.
 * `failed`: the plan ran only without the check.
 */
export type PlanVerdict =
  | { kind: "checked"; verdict: SemanticPlanVerdict }
  | { kind: "no_baseline" }
  | { kind: "failed"; reason: string };

/** Read the verdict of a plan that ran with `--semantic`. */
export function planVerdict(result: PlanOutput): PlanVerdict {
  const verdict = result.breaking_verdict;
  // A payload without `findings` must not read as "nothing found".
  return verdict && Array.isArray(verdict.findings)
    ? { kind: "checked", verdict }
    : { kind: "no_baseline" };
}

/** One sentence that states the verdict. */
export function planVerdictHeadline(v: PlanVerdict): string {
  if (v.kind === "no_baseline") {
    return "Breaking changes: not checked. There is no baseline to compare with.";
  }
  if (v.kind === "failed") {
    return "Breaking changes: not checked. The check failed.";
  }
  const { base_ref, findings } = v.verdict;
  const count = (s: BreakingSeverity): number =>
    findings.filter((f) => f.severity === s).length;
  const breaking = count("breaking");
  const warnings = count("warning");
  const found = breaking > 0 ? `${breaking} found` : "none found";
  const extra =
    warnings > 0 ? `, ${warnings} warning${warnings === 1 ? "" : "s"}` : "";
  return `Breaking changes: ${found}${extra}, compared with ${base_ref}.`;
}

/** The verdict as SQL line comments, to print above the planned statements. */
export function renderPlanVerdict(v: PlanVerdict): string {
  const lines = [planVerdictHeadline(v)];
  if (v.kind === "no_baseline") {
    lines.push(
      `The check needs a models directory that compiles, both in the working tree and at the git ref "${PLAN_BASE_REF}".`,
    );
  } else if (v.kind === "failed") {
    lines.push(`Reason: ${v.reason}`);
  } else if (v.verdict.findings.length > 0) {
    const findings = [...v.verdict.findings].sort(
      (a, b) => SEVERITY_ORDER[a.severity] - SEVERITY_ORDER[b.severity],
    );
    const models = [...new Set(findings.map((f) => f.change.model))];
    lines.push(`Affected models: ${models.join(", ")}`);
    for (const f of findings) {
      lines.push(`  [${f.severity}] ${formatBreakingChange(f.change)}`);
    }
  }
  lines.push(PLAN_SCOPE_NOTE);
  return lines.map(sqlComment).join("\n");
}

/** A line break in a name or an error must not end the comment. */
function sqlComment(line: string): string {
  return `-- ${line.replace(/[\r\n\v\f\u0085\u2028\u2029]+/g, " ")}`;
}
