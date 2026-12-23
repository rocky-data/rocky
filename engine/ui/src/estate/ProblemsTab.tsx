import { useState } from "react";
import type { CompileOutput } from "@rocky-types/compile";
import type { LintOutput } from "@rocky-types/lint";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { Missing } from "../components";
import { DATA_TABLE, NotRead, StatusSentence, TONE_PILL, plural, type DataTone } from "../data/shared";
import { type Resource, useResource } from "./useResource";

export type CompileLoader = () => Promise<CompileOutput>;
export type LintLoader = () => Promise<LintOutput>;

export const defaultCompileLoader: CompileLoader = () => apiGet<CompileOutput>("compile");
export const defaultLintLoader: LintLoader = () => apiGet<LintOutput>("lint");

type Severity = "error" | "warning" | "info";
type Source = "compile" | "lint";

/** One compile diagnostic or lint finding, in one shape. */
export interface Problem {
  source: Source;
  severity: Severity;
  code: string;
  message: string;
  /** `file:line` or `file:line:col`; null when the engine gave none. */
  location: string | null;
  /** The model a compile diagnostic belongs to. Lint findings carry none. */
  model: string | null;
  /** The compiler's suggestion or the lint hint; null when there is none. */
  advice: string | null;
  fixable: boolean;
}

const SEVERITY_RANK: Record<Severity, number> = { error: 0, warning: 1, info: 2 };
const SEVERITY_TONE: Record<Severity, DataTone> = { error: "fail", warning: "warn", info: "none" };

/** `rocky lint --fix` with the files to fix, each quoted when it needs it. */
function fixCommand(files: string[]): string {
  const quote = (f: string) => (/^[\w@%+=:,./-]+$/.test(f) ? f : `'${f.replace(/'/g, "'\\''")}'`);
  return ["rocky lint --fix", ...files.map(quote)].join(" ");
}

function compileProblems(output: CompileOutput): Problem[] {
  return output.diagnostics.map((d) => ({
    source: "compile",
    severity: d.severity.toLowerCase() as Severity,
    code: d.code,
    message: d.message,
    location: d.span ? `${d.span.file}:${d.span.line}:${d.span.col}` : null,
    model: d.model,
    advice: d.suggestion ?? null,
    fixable: false,
  }));
}

function lintProblems(output: LintOutput): Problem[] {
  return output.findings.map((f) => ({
    source: "lint",
    severity: f.severity,
    code: f.code,
    message: f.message,
    location: `${f.file}:${f.line}:${f.col}`,
    model: null,
    advice: f.hint === "" ? null : f.hint,
    fixable: f.fixable,
  }));
}

/** Errors first, then warnings, then info; the read order within a severity. */
export function sortProblems(problems: Problem[]): Problem[] {
  return problems
    .map((problem, index) => ({ problem, index }))
    .sort((a, b) => SEVERITY_RANK[a.problem.severity] - SEVERITY_RANK[b.problem.severity] || a.index - b.index)
    .map((entry) => entry.problem);
}

/** Filters keep a problem when both the severity and the source match. */
export function filterProblems(
  problems: Problem[],
  severity: Severity | "all",
  source: Source | "all",
): Problem[] {
  return problems.filter(
    (p) => (severity === "all" || p.severity === severity) && (source === "all" || p.source === source),
  );
}

function count(problems: Problem[], severity: Severity): number {
  return problems.filter((p) => p.severity === severity).length;
}

/**
 * The status sentence. A source that was not read is named, never counted as
 * zero: with one source unread the sentence says what was read and what was
 * not. Files the style rules skipped (their SQL did not parse) count as not
 * read too, so they keep the sentence off the green tone.
 */
export function verdict(
  compile: Problem[] | null,
  lint: Problem[] | null,
  skipped: string[] = [],
): { tone: DataTone; words: string } {
  const read = [...(compile ?? []), ...(lint ?? [])];
  const unread = [compile === null ? "compile diagnostics" : null, lint === null ? "lint findings" : null].filter(
    (name): name is string => name !== null,
  );
  if (compile === null && lint === null) {
    return { tone: "none", words: "Neither the compile diagnostics nor the lint findings were read." };
  }
  const errors = count(read, "error");
  const warnings = count(read, "warning");
  const infos = count(read, "info");
  const tail =
    (unread.length > 0 ? ` Not read: ${unread.join(" and ")}.` : "") +
    (skipped.length > 0
      ? ` The style rules did not run on ${plural(skipped.length, "file", "files")} that did not parse.`
      : "");
  if (errors > 0) {
    const also = warnings > 0 ? ` and ${plural(warnings, "warning", "warnings")}` : "";
    return { tone: "fail", words: `${plural(errors, "error", "errors")}${also}.${tail}` };
  }
  if (warnings > 0) return { tone: "warn", words: `${plural(warnings, "warning", "warnings")}, no errors.${tail}` };
  const notes = infos > 0 ? ` ${plural(infos, "note", "notes")}.` : "";
  if (unread.length > 0 || skipped.length > 0) {
    return { tone: "none", words: `No errors or warnings in what was read.${notes}${tail}` };
  }
  return { tone: "ok", words: `No errors or warnings.${notes}` };
}

function asProblems<T>(resource: Resource<T>, convert: (value: T) => Problem[]): Problem[] | null {
  return resource.kind === "ready" ? convert(resource.value) : null;
}

const SELECT =
  "h-9 rounded-ctl border border-line bg-surface px-2 text-sm text-ink focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent";

/**
 * Problems: every compile diagnostic (`GET /compile`) and lint finding
 * (`GET /lint`) in one list. Read-only: a fixable finding shows the command
 * that fixes it, and nothing here writes. Both routes are read once when the
 * tab opens; neither is polled.
 */
export function ProblemsTab({
  loadCompile = defaultCompileLoader,
  loadLint = defaultLintLoader,
}: {
  loadCompile?: CompileLoader;
  loadLint?: LintLoader;
}) {
  const compile = useResource(loadCompile, [loadCompile]);
  const lint = useResource(loadLint, [loadLint]);
  const [severity, setSeverity] = useState<Severity | "all">("all");
  const [source, setSource] = useState<Source | "all">("all");

  const loading = compile.kind === "loading" || lint.kind === "loading";
  const compileList = asProblems(compile, compileProblems);
  const lintList = asProblems(lint, lintProblems);
  const all = sortProblems([...(compileList ?? []), ...(lintList ?? [])]);
  const shown = filterProblems(all, severity, source);
  const fixable = all.filter((p) => p.fixable).length;
  const skipped = lint.kind === "ready" ? lint.value.ast_rules_skipped : [];
  // `rocky lint --fix` with no path reads only `models/`, so the command names
  // each fixable file.
  const fixFiles = lint.kind === "ready" ? [...new Set(lint.value.findings.filter((f) => f.fixable).map((f) => f.file))] : [];
  const sentence = verdict(compileList, lintList, skipped);

  return (
    <div className="space-y-5">
      {loading ? (
        <p className="text-sm text-muted">Reading the compile diagnostics and the lint findings…</p>
      ) : (
        <StatusSentence tone={sentence.tone}>
          <strong className="font-semibold">{sentence.words}</strong>
        </StatusSentence>
      )}

      {compile.kind !== "loading" && compile.kind !== "ready" && (
        <NotRead resource={compile} what="the compile result" />
      )}
      {lint.kind !== "loading" && lint.kind !== "ready" && <NotRead resource={lint} what="the lint result" />}

      {skipped.length > 0 && (
        <div role="note" className="max-w-xl space-y-1 text-sm text-ink-2">
          <p>The style rules S001, S003 and S004 did not run on these files, because their SQL did not parse:</p>
          <ul className="list-disc pl-5 font-mono text-xs break-all">
            {skipped.map((file) => (
              <li key={file}>{file}</li>
            ))}
          </ul>
        </div>
      )}

      {fixable > 0 && (
        <div className="max-w-xl space-y-1">
          <p className="text-sm text-ink-2">
            {plural(fixable, "finding is", "findings are")} fixable. This page changes no file. In a terminal:
          </p>
          <CommandBlock command={fixCommand(fixFiles)} />
        </div>
      )}

      {!loading && all.length > 0 && (
        <div className="flex flex-wrap items-center gap-3 text-sm">
          <label className="flex items-center gap-2 text-ink-2">
            Severity
            <select className={SELECT} value={severity} onChange={(e) => setSeverity(e.target.value as Severity | "all")}>
              <option value="all">All</option>
              <option value="error">Error</option>
              <option value="warning">Warning</option>
              <option value="info">Info</option>
            </select>
          </label>
          <label className="flex items-center gap-2 text-ink-2">
            Source
            <select className={SELECT} value={source} onChange={(e) => setSource(e.target.value as Source | "all")}>
              <option value="all">All</option>
              <option value="compile">Compile</option>
              <option value="lint">Lint</option>
            </select>
          </label>
          <span className="text-muted">
            Showing {shown.length} of {all.length}
          </span>
        </div>
      )}

      {!loading && all.length > 0 && shown.length === 0 && (
        <p className="text-sm text-muted">No problem matches these filters.</p>
      )}

      {shown.length > 0 && (
        <div className={DATA_TABLE.scroller} tabIndex={0} role="region" aria-label="Problems">
          <table className={DATA_TABLE.table}>
            <thead className={DATA_TABLE.head}>
              <tr>
                <th className={DATA_TABLE.th}>Severity</th>
                <th className={DATA_TABLE.th}>Source</th>
                <th className={DATA_TABLE.th}>Code</th>
                <th className={DATA_TABLE.th}>Where</th>
                <th className={DATA_TABLE.th}>Message</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((p, index) => (
                <tr key={`${p.source}-${p.code}-${index}`} className={DATA_TABLE.row}>
                  <td className={DATA_TABLE.td}>
                    <span
                      className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium ${TONE_PILL[SEVERITY_TONE[p.severity]]}`}
                    >
                      {p.severity}
                    </span>
                  </td>
                  <td className={DATA_TABLE.td}>{p.source}</td>
                  <td className={`${DATA_TABLE.td} font-mono text-xs`}>{p.code}</td>
                  <td className={`${DATA_TABLE.td} font-mono text-xs break-all`}>
                    {p.location ?? <Missing reason="the compiler gave no source location" />}
                    {p.model !== null && <div className="text-muted">{p.model}</div>}
                  </td>
                  <td className={`${DATA_TABLE.td} max-w-xl whitespace-normal`}>
                    <div>{p.message}</div>
                    {p.advice !== null && <div className="mt-0.5 text-xs text-muted">{p.advice}</div>}
                    {p.fixable && <div className="mt-0.5 text-xs text-ok-ink">Fixable with rocky lint --fix</div>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {!loading && all.length === 0 && compileList !== null && lintList !== null && skipped.length === 0 && (
        <p className="text-sm text-muted">The compiler and the linter reported nothing.</p>
      )}
    </div>
  );
}
