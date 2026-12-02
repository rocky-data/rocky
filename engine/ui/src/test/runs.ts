import type { RunHistoryRecord } from "@rocky-types/history";

/** One run of `GET /api/v1/runs`, production and successful unless overridden. */
export function run(over: Partial<RunHistoryRecord>): RunHistoryRecord {
  return {
    run_id: "run-x",
    started_at: "2026-11-25T22:00:00Z",
    duration_ms: 82,
    models: [],
    models_executed: 0,
    status: "Success",
    trigger: "Manual",
    pipeline: "ingest",
    run_scope: "production",
    ...over,
  };
}
