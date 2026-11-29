import type { HistoryOutput, RunHistoryRecord, RunTestResultOutput } from "@rocky-types/history";
import { CommandBlock } from "../CommandBlock";
import { EmptyState, Missing } from "../components";
import { useResource } from "../estate/useResource";
import { formatInstant } from "../format";
import { CustodyLink } from "../governor/links";
import { productionRuns, windowPhrase } from "../governor/runLaneModel";
import {
  DATA_TABLE,
  NotRead,
  Section,
  Stat,
  StatusSentence,
  TONE_PILL,
  defaultRunsLoader,
  plural,
  type DataTone,
  type RunsLoader,
} from "./shared";

/** How one recorded test result reads. */
export type TestVerdict = "passed" | "failed" | "warning" | "could_not_run" | "other";

/**
 * `pass` passed. A `fail` at severity `error` failed the model; at `warning` it
 * did not. `error` is a test whose query could not run: neither a pass nor a fail.
 */
export function testVerdict(result: RunTestResultOutput): TestVerdict {
  switch (result.status) {
    case "pass":
      return "passed";
    case "fail":
      return result.severity === "warning" ? "warning" : "failed";
    case "error":
      return "could_not_run";
    default:
      return "other";
  }
}

const VERDICT_TONE: Record<TestVerdict, DataTone> = {
  passed: "ok",
  failed: "fail",
  warning: "warn",
  could_not_run: "none",
  other: "none",
};

const VERDICT_WORDS: Record<TestVerdict, string> = {
  passed: "passed",
  failed: "failed",
  warning: "warning",
  could_not_run: "could not run",
  other: "other status",
};

/** Worst first: what to read first in "Needs a look". */
const VERDICT_RANK: Record<TestVerdict, number> = { failed: 0, warning: 1, could_not_run: 2, other: 3, passed: 4 };

export interface LatestResult {
  result: RunTestResultOutput;
  verdict: TestVerdict;
  run: RunHistoryRecord;
  /**
   * A newer production run that ran the model (it may have failed) but
   * recorded no result for this test, or `null`. The result may then
   * describe an older table than the one in place now.
   */
  rebuiltBy: RunHistoryRecord | null;
}

function testKey(result: RunTestResultOutput): string {
  return JSON.stringify([result.model, result.test_type, result.column ?? null]);
}

export interface TestsReading {
  /** The newest result of each test, from the newest run that recorded it. */
  latest: LatestResult[];
  /** Production runs read, and how many of them recorded any test result. */
  runsRead: number;
  runsWithResults: number;
  /** Shadow and branch runs, left out. */
  leftOut: number;
}

/**
 * The latest recorded result of each test. One test recurs in every run that
 * ran it, so results are never summed across runs: a result is dropped when a
 * newer run recorded one with the same model, test type and column. Inside one
 * run every result is kept, because two tests can share that key (two
 * `composite` tests on one model) and one must not hide the other. Shadow and
 * branch runs wrote elsewhere and are left out, as the Inbox leaves them out.
 */
export function readTests(output: HistoryOutput): TestsReading {
  const { counted, leftOut } = productionRuns(output.runs);
  const newest = [...counted].sort((a, b) => b.started_at.localeCompare(a.started_at));
  const newer = new Set<string>();
  const latest: LatestResult[] = [];
  let runsWithResults = 0;
  for (const run of newest) {
    const results = run.test_results ?? [];
    if (results.length > 0) runsWithResults += 1;
    const keys = results.map(testKey);
    results.forEach((result, i) => {
      if (!newer.has(keys[i])) latest.push({ result, verdict: testVerdict(result), run, rebuiltBy: null });
    });
    for (const key of keys) newer.add(key);
  }
  // `newest` is newest first, so the first run that built the model is its newest build.
  for (const entry of latest) {
    const build = newest.find((r) => r.models.some((m) => m.model_name === entry.result.model));
    if (build !== undefined && build.started_at > entry.run.started_at) entry.rebuiltBy = build;
  }
  return { latest, runsRead: counted.length, runsWithResults, leftOut };
}

/** Records the results without failing a model. `--tests` takes a mode. */
const RECORD_ONLY = "rocky run --tests report";

/**
 * The Tests tab, from the `test_results` of `GET /api/v1/runs`: the `[[tests]]`
 * results that runs recorded. `rocky run` runs the tests unless `[run]
 * tests_on_run` (or `--tests`) is `off`; the default is `enforce`.
 * A run that recorded none says nothing about the tests: it is not "all passed".
 */
export function TestsTab({ load = defaultRunsLoader, now }: { load?: RunsLoader; now?: number }) {
  const runs = useResource(load, [load]);
  switch (runs.kind) {
    case "loading":
      return <p className="text-sm text-muted">Loading the test results runs recorded…</p>;
    case "refused":
    case "unreachable":
      return <NotRead resource={runs} what="the runs list, which holds the test results," />;
    case "ready":
      return <TestsBody output={runs.value} now={now} />;
  }
}

function TestsBody({ output, now }: { output: HistoryOutput; now?: number }) {
  const reading = readTests(output);
  const span = windowPhrase(output.runs.length);
  const leftOutLine =
    reading.leftOut > 0 ? ` ${plural(reading.leftOut, "shadow or branch run is", "shadow or branch runs are")} left out.` : "";

  if (reading.latest.length === 0) {
    return (
      <div className="space-y-4">
        <StatusSentence tone="none">
          {`No test results recorded, ${span}.${leftOutLine} That is not “all passed”: tests_on_run was off, the built models declare no tests, or the runs stopped before them.`}
        </StatusSentence>
        <EmptyState
          title="No test results recorded"
          detail={
            <>
              A run records its <code>[[tests]]</code> results unless <code>[run] tests_on_run</code> in{" "}
              <code>rocky.toml</code>, or <code>--tests</code>, is <code>off</code>. The default is{" "}
              <code>enforce</code>. To record the results without failing a model:
            </>
          }
        />
        <CommandBlock command={RECORD_ONLY} />
      </div>
    );
  }

  const count = (v: TestVerdict) => reading.latest.filter((r) => r.verdict === v).length;
  const passed = count("passed");
  const failed = count("failed");
  const warned = count("warning");
  const couldNot = count("could_not_run");
  const total = reading.latest.length;
  const tone: DataTone = failed > 0 ? "fail" : warned > 0 ? "warn" : couldNot > 0 ? "none" : "ok";
  const silent = reading.runsRead - reading.runsWithResults;
  const needsLook = reading.latest
    .filter((r) => r.verdict !== "passed")
    .sort((a, b) => VERDICT_RANK[a.verdict] - VERDICT_RANK[b.verdict] || a.result.model.localeCompare(b.result.model));
  const sub = `latest result of each test, ${span}`;
  const older = reading.latest.filter((r) => r.rebuiltBy !== null).length;

  return (
    <div className="space-y-6">
      <StatusSentence tone={tone}>
        {`Latest result of each of ${plural(total, "test", "tests")}, ${span}: ${passed} passed, ${failed} failed, ${warned} warned, ${couldNot} could not run.`}
      </StatusSentence>
      <p className="text-sm text-ink-2">
        These are the results runs recorded. A run records them unless <code>[run] tests_on_run</code> (or{" "}
        <code>--tests</code>) is <code>off</code>; the default is <code>enforce</code>.{" "}
        {silent > 0 &&
          `${plural(silent, "run", "runs")} of ${reading.runsRead} recorded no test result; ${silent === 1 ? "it says" : "they say"} nothing about the tests and ${silent === 1 ? "is" : "are"} not counted as passed.`}
        {leftOutLine}
        {older > 0 &&
          ` ${plural(older, "result is", "results are")} older than ${older === 1 ? "its" : "their"} model's newest run, which recorded no result for ${older === 1 ? "it" : "them"}; ${older === 1 ? "it is" : "they are"} marked “older”.`}
      </p>

      <Section label="Needs a look" detail="Failures first, then warnings, then tests that could not run.">
        {needsLook.length === 0 ? (
          <p className="text-sm text-ink-2">Every test passed in its latest recorded result.</p>
        ) : (
          <ResultsTable rows={needsLook} label="Needs a look" now={now} />
        )}
      </Section>

      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <Stat label="Passed" value={`${passed} of ${total}`} sub={sub} tone={passed === total ? "ok" : "none"} />
        <Stat label="Failed" value={failed} sub={`severity error, can fail the model (in enforce mode); ${sub}`} tone={failed > 0 ? "fail" : "none"} />
        <Stat label="Warnings" value={warned} sub={`severity warning, does not block; ${sub}`} tone={warned > 0 ? "warn" : "none"} />
        <Stat label="Could not run" value={couldNot} sub={`the test query failed; ${sub}`} />
      </div>

      <Section label="By model" detail={`The latest recorded result of each test, grouped by model, ${span}.`}>
        <ByModel latest={reading.latest} now={now} />
      </Section>
    </div>
  );
}

/** Says that the model ran again after this result, in a run that recorded no result for it. The later run may have failed. */
function OlderMark({ rebuiltBy, now }: { rebuiltBy: RunHistoryRecord | null; now?: number }) {
  if (rebuiltBy === null) return null;
  return (
    <div
      data-older=""
      className="mt-0.5 font-sans text-xs text-warn-ink"
      title={`The model ran again in run ${rebuiltBy.run_id}, which recorded no result for this test`}
    >
      older: ran again {formatInstant(rebuiltBy.started_at, now)}
    </div>
  );
}

function VerdictPill({ verdict }: { verdict: TestVerdict }) {
  return (
    <span data-verdict={verdict} className={`rounded-chip px-1.5 py-0.5 text-xs font-medium ${TONE_PILL[VERDICT_TONE[verdict]]}`}>
      {VERDICT_WORDS[verdict]}
    </span>
  );
}

function ResultsTable({ rows, label, now }: { rows: LatestResult[]; label: string; now?: number }) {
  return (
    <div className={DATA_TABLE.scroller} tabIndex={0} role="group" aria-label={`${label}, scrollable`}>
      <table className={DATA_TABLE.table} aria-label={label}>
        <thead className={DATA_TABLE.head}>
          <tr>
            {["Status", "Model", "Test", "Column", "Detail", "Run"].map((c) => (
              <th key={c} scope="col" className={DATA_TABLE.th}>
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map(({ result, verdict, run, rebuiltBy }, index) => (
            <tr key={`${run.run_id}:${testKey(result)}:${index}`} className={DATA_TABLE.row}>
              <td className={DATA_TABLE.td}>
                <VerdictPill verdict={verdict} />
              </td>
              <td className={`${DATA_TABLE.td} font-mono`}>{result.model}</td>
              <td className={DATA_TABLE.td}>{result.test_type}</td>
              <td className={`${DATA_TABLE.td} font-mono`}>
                {result.column ?? <Missing reason="this test checks the whole model, not one column" />}
              </td>
              <td className={`${DATA_TABLE.td} max-w-md whitespace-normal text-ink-2`}>
                {result.detail ?? <Missing reason="the run recorded no detail for this result" />}
              </td>
              <td className={`${DATA_TABLE.td} font-mono text-xs`}>
                <CustodyLink subject={run.run_id} clip />
                <div className="text-muted">{formatInstant(run.started_at, now)}</div>
                <OlderMark rebuiltBy={rebuiltBy} now={now} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function ByModel({ latest, now }: { latest: LatestResult[]; now?: number }) {
  const byModel = new Map<string, LatestResult[]>();
  for (const row of latest) {
    const list = byModel.get(row.result.model);
    if (list) list.push(row);
    else byModel.set(row.result.model, [row]);
  }
  const models = [...byModel].map(([model, rows]) => {
    const worst = rows.reduce((w, r) => (VERDICT_RANK[r.verdict] < VERDICT_RANK[w] ? r.verdict : w), "passed" as TestVerdict);
    const newest = rows.reduce((n, r) => (r.run.started_at > n ? r.run.started_at : n), rows[0].run.started_at);
    const rebuiltBy = rows.find((r) => r.rebuiltBy !== null)?.rebuiltBy ?? null;
    return { model, rows, worst, newest, rebuiltBy };
  });
  models.sort((a, b) => VERDICT_RANK[a.worst] - VERDICT_RANK[b.worst] || a.model.localeCompare(b.model));
  return (
    <div className={DATA_TABLE.scroller} tabIndex={0} role="group" aria-label="Tests by model, scrollable">
      <table className={DATA_TABLE.table} aria-label="Tests by model">
        <thead className={DATA_TABLE.head}>
          <tr>
            {["Model", "Passed", "Status", "Latest result"].map((c) => (
              <th key={c} scope="col" className={DATA_TABLE.th}>
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {models.map(({ model, rows, worst, newest, rebuiltBy }) => (
            <tr key={model} className={DATA_TABLE.row}>
              <td className={`${DATA_TABLE.td} font-mono`}>{model}</td>
              <td className={`${DATA_TABLE.td} tabular-nums`}>
                {rows.filter((r) => r.verdict === "passed").length} of {rows.length}
              </td>
              <td className={DATA_TABLE.td}>
                <VerdictPill verdict={worst} />
              </td>
              <td className={DATA_TABLE.td}>
                {formatInstant(newest, now)}
                <OlderMark rebuiltBy={rebuiltBy} now={now} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
