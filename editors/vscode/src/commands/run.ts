import * as vscode from "vscode";
import {
  RockyCliError,
  runRockyJsonWithProgress,
  showRockyError,
} from "../rockyCli";
import type {
  CompareResult,
  DiscoverResult,
  PlanResult,
  RunResult,
} from "../types/rockyJson";
import { resolveProjectRoot } from "../config";
import { recordPlanCost } from "../planCostStore";
import {
  PLAN_BASE_REF,
  PLAN_SCOPE_NOTE,
  planVerdict,
  planVerdictHeadline,
  renderPlanVerdict,
  type PlanVerdict,
} from "../planVerdict";
import { showRunSummary } from "../webviews/runSummary";
import {
  confirmAction,
  ensureWorkspace,
  promptForInput,
  showJsonInEditor,
  showSqlInEditor,
} from "./ui";

const FILTER_PLACEHOLDER = "e.g., client=acme";

export async function run(): Promise<void> {
  if (!ensureWorkspace()) return;

  const filter = await promptForInput("Pipeline filter (key=value)", {
    placeHolder: FILTER_PLACEHOLDER,
    required: true,
  });
  if (!filter) return;

  const confirmed = await confirmAction(
    `Run Rocky pipeline with filter "${filter}"?`,
    "Run",
    "This executes against your warehouse and may take several minutes.",
  );
  if (!confirmed) return;

  try {
    const result = await runRockyJsonWithProgress<RunResult>(
      `Running pipeline (${filter})...`,
      ["run", "--filter", filter, "--output", "json"],
      { timeoutMs: 0 }, // disable hard timeout — runs can be long
    );

    const copied = result.tables_copied ?? 0;
    const failed = result.tables_failed ?? 0;
    const skipped = result.tables_skipped ?? 0;
    const drifted = result.drift?.tables_drifted ?? 0;
    const summary = `Rocky run: ${copied} copied, ${failed} failed, ${skipped} skipped, ${drifted} drifted`;

    if (failed > 0) {
      vscode.window.showErrorMessage(summary);
    } else {
      vscode.window.showInformationMessage(summary);
    }
    showRunSummary(result);
  } catch (err) {
    showRockyError("Run failed", err);
  }
}

export async function plan(): Promise<void> {
  if (!ensureWorkspace()) return;

  const filter = await promptForInput("Pipeline filter (key=value)", {
    placeHolder: FILTER_PLACEHOLDER,
    required: true,
  });
  if (!filter) return;

  try {
    // Run in the project root the Inspector resolves, so the recorded cost
    // is for the same project the overlay shows.
    const cwd = resolveProjectRoot();
    const { result, verdict } = await runPlan(filter, cwd);

    // Keep the estimate for the Inspector's cost overlay ("from last plan").
    recordPlanCost(result, filter, cwd);

    const statements = result.statements ?? [];
    const hasFindings =
      verdict.kind === "checked" && verdict.verdict.findings.length > 0;
    if (statements.length === 0 && !hasFindings) {
      vscode.window.showInformationMessage(
        `Rocky plan: no statements. ${planVerdictHeadline(verdict)} ${PLAN_SCOPE_NOTE}`,
      );
      return;
    }

    const sql =
      statements.length === 0
        ? "-- No statements."
        : statements
            .map(
              (s) =>
                `-- [${s.purpose ?? "?"}] ${s.target ?? ""}\n${(s.sql ?? "").trim()};`,
            )
            .join("\n\n");

    await showSqlInEditor(`${renderPlanVerdict(verdict)}\n\n${sql}`);
  } catch (err) {
    showRockyError("Plan failed", err);
  }
}

/**
 * Plan with the breaking-change check. If that fails, plan again without it:
 * the check compiles the project twice more, so it can hit the timeout, and an
 * old CLI may not know the flag. A plan that fails both times throws.
 */
async function runPlan(
  filter: string,
  cwd: string | undefined,
): Promise<{ result: PlanResult; verdict: PlanVerdict }> {
  const args = ["plan", "--filter", filter, "--output", "json"];
  const opts = { timeoutMs: 60000, cwd };
  try {
    const result = await runRockyJsonWithProgress<PlanResult>(
      `Planning pipeline (${filter})...`,
      [...args, "--semantic", "--base", PLAN_BASE_REF],
      opts,
    );
    return { result, verdict: planVerdict(result) };
  } catch (err) {
    if (err instanceof RockyCliError && err.cancelled) throw err;
    const result = await runRockyJsonWithProgress<PlanResult>(
      `Planning pipeline (${filter}) without the breaking-change check...`,
      args,
      opts,
    );
    return { result, verdict: { kind: "failed", reason: failureReason(err) } };
  }
}

/** One line for the plan view. The output channel holds the full error. */
function failureReason(err: unknown): string {
  const stderr = err instanceof RockyCliError ? err.stderr : "";
  const message = err instanceof Error ? err.message : String(err);
  // The CLI also logs to stderr, so take the error line, not the first line.
  const line =
    stderr.split("\n").find((l) => /^error\b/i.test(l)) ??
    message.split("\n")[0];
  return line.trim();
}

export async function discover(): Promise<void> {
  if (!ensureWorkspace()) return;

  try {
    const result = await runRockyJsonWithProgress<DiscoverResult>(
      "Discovering sources...",
      ["discover", "--output", "json"],
      { timeoutMs: 120000 },
    );

    const sources = result.sources ?? [];
    const totalTables = sources.reduce(
      (sum, s) => sum + (s.tables?.length ?? 0),
      0,
    );
    vscode.window.showInformationMessage(
      `Rocky discover: ${sources.length} source${sources.length === 1 ? "" : "s"}, ${totalTables} table${totalTables === 1 ? "" : "s"}.`,
    );
    await showJsonInEditor(JSON.stringify(result));
  } catch (err) {
    showRockyError("Discover failed", err);
  }
}

export async function compare(): Promise<void> {
  if (!ensureWorkspace()) return;

  const filter = await promptForInput("Pipeline filter (key=value)", {
    placeHolder: FILTER_PLACEHOLDER,
    required: true,
  });
  if (!filter) return;

  try {
    const result = await runRockyJsonWithProgress<CompareResult>(
      `Comparing shadow vs production (${filter})...`,
      ["compare", "--filter", filter, "--output", "json"],
      { timeoutMs: 0 },
    );

    const verdict = result.overall_verdict ?? "unknown";
    const summary = `Rocky compare: ${verdict} — ${result.tables_passed ?? 0} passed, ${result.tables_warned ?? 0} warned, ${result.tables_failed ?? 0} failed`;

    if (verdict === "fail") {
      vscode.window.showErrorMessage(summary);
    } else if (verdict === "warn") {
      vscode.window.showWarningMessage(summary);
    } else {
      vscode.window.showInformationMessage(summary);
    }
    await showJsonInEditor(JSON.stringify(result));
  } catch (err) {
    showRockyError("Compare failed", err);
    const failed = failedCompareOutput(err);
    if (failed) {
      await showJsonInEditor(JSON.stringify(failed));
    }
  }
}

/** A failed compare still writes its per-table JSON before exiting non-zero. */
function failedCompareOutput(err: unknown): CompareResult | undefined {
  if (!err || typeof err !== "object" || !("stdout" in err) || !("kind" in err)) return;
  if (err.kind !== "exit" || typeof err.stdout !== "string") return;
  try {
    const value: unknown = JSON.parse(err.stdout);
    if (!value || typeof value !== "object") return;
    if (!("command" in value) || value.command !== "compare") return;
    if (!("results" in value) || !Array.isArray(value.results)) return;
    if (!("tables_failed" in value) || typeof value.tables_failed !== "number") return;
    return value as CompareResult;
  } catch {
    return;
  }
}
