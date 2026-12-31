/* eslint-disable */
/**
 * AUTO-GENERATED — do not edit by hand.
 * Source: schemas/ci_diff.schema.json
 * Run `just codegen` from the monorepo root to regenerate.
 */

/**
 * A single typed semantic change between two `ProjectIr` snapshots.
 *
 * Each variant carries the minimum identifying context (model + column + before/after values) needed for a CLI / PR-preview surface to render a useful message without re-loading either IR.
 */
export type BreakingChange =
  | {
      kind: "model_removed";
      model: string;
      [k: string]: unknown;
    }
  | {
      kind: "model_added";
      model: string;
      [k: string]: unknown;
    }
  | {
      column: string;
      data_type: string;
      kind: "column_dropped";
      model: string;
      [k: string]: unknown;
    }
  | {
      column: string;
      data_type: string;
      kind: "column_added";
      model: string;
      nullable: boolean;
      [k: string]: unknown;
    }
  | {
      column: string;
      kind: "column_type_changed";
      model: string;
      /**
       * `true` when the new type is not proven to keep every value of the old type unchanged (Int64 → Int32, fewer Decimal integer digits, any type → String, an undetermined type on either side).
       */
      narrowing: boolean;
      new_type: string;
      old_type: string;
      [k: string]: unknown;
    }
  | {
      column: string;
      kind: "column_nullability_changed";
      model: string;
      new_nullable: boolean;
      old_nullable: boolean;
      [k: string]: unknown;
    }
  | {
      column: string;
      kind: "column_reordered";
      model: string;
      new_index: number;
      old_index: number;
      [k: string]: unknown;
    }
  | {
      kind: "materialization_strategy_changed";
      model: string;
      new_strategy: string;
      old_strategy: string;
      [k: string]: unknown;
    }
  | {
      /**
       * Which key changed: `unique_key`, `timestamp_column`, `partition_by`, `time_column`, `granularity`, `target_lag`, `update_columns`, `storage_prefix`, or `partition_columns`.
       */
      key_kind: string;
      kind: "materialization_key_changed";
      model: string;
      new: string[];
      old: string[];
      [k: string]: unknown;
    }
  | {
      kind: "replication_columns_changed";
      model: string;
      new: string[];
      old: string[];
      [k: string]: unknown;
    }
  | {
      kind: "partition_by_changed";
      model: string;
      new: string[];
      old: string[];
      [k: string]: unknown;
    }
  | {
      kind: "target_renamed";
      model: string;
      new: string;
      old: string;
      [k: string]: unknown;
    }
  | {
      kind: "source_changed";
      model: string;
      new: string[];
      old: string[];
      [k: string]: unknown;
    }
  | {
      column: string;
      kind: "column_mask_changed";
      model: string;
      new_strategy?: string | null;
      old_strategy?: string | null;
      [k: string]: unknown;
    }
  | {
      kind: "lakehouse_format_changed";
      model: string;
      new: string;
      old: string;
      [k: string]: unknown;
    }
  | {
      kind: "sql_body_changed";
      model: string;
      [k: string]: unknown;
    };
/**
 * Severity classification for a single semantic change.
 */
export type BreakingSeverity = "breaking" | "warning" | "info";
/**
 * A construct whose lineage Rocky does not record, so a model that uses it has known-incomplete lineage (#2377).
 *
 * Impact analysis (`rocky lineage --downstream`, the blast radius) can then under-report: an edge the construct implies is missing. The list is what the extractor knows it skips. It is not a proof that everything else is traced.
 */
export type LineageGap =
  | "natural_join"
  | "group_by_all"
  | "set_operation"
  | "cte_body_row_selection"
  | "derived_table_row_selection"
  | "subquery_expression"
  | "nested_named_window"
  | "unmodelled_relation"
  | "unattributed_column"
  | "unresolved_projection"
  | "unresolved_star";
/**
 * Which code snapshot `rocky ci-diff` / `rocky lineage-diff` compares against the base.
 *
 * Selection (which files changed) and compilation (what those files contain) always read the same snapshot, so the report never mixes a committed file list with uncommitted contents.
 */
export type CiDiffMode = "head" | "working_tree";
/**
 * The kind of change observed for a single column.
 */
export type ColumnChangeType = "added" | "removed" | "type_changed";
/**
 * Status of a single model in the diff.
 */
export type ModelDiffStatus = "unchanged" | "modified" | "added" | "removed";

/**
 * JSON output for `rocky ci-diff`.
 *
 * Reports which models changed between two git refs, with optional column-level structural diffs when compilation succeeds on both sides.
 */
export interface CiDiffOutput {
  /**
   * Commit the base side was read from: the merge base of `base_ref` and HEAD. Omitted when git could not compute one and `base_ref` itself was used (e.g. a shallow clone).
   */
  base_commit?: string | null;
  /**
   * Git ref used as the comparison base (e.g. `main`).
   */
  base_ref: string;
  /**
   * Classified semantic findings from the typed-IR breaking-change classifier. Only populated when `ci-diff` is invoked with `--semantic` and both base + HEAD compiles succeed; omitted from JSON output when empty.
   */
  breaking_findings?: BreakingFinding[];
  command: string;
  /**
   * Git ref for the incoming changes (typically `HEAD`).
   */
  head_ref: string;
  /**
   * Models whose lineage is known to be incomplete (#2377), among the changed models and every model downstream of them on HEAD, sorted by name (#2397). Impact through them may be under-reported. A removed model's downstream is read from the base side. `[]` means none.
   *
   * `None` (`null`) when it is not known: models changed but the HEAD side did not compile. A payload with no such field comes from an older build: read it as unknown, never as complete.
   */
  incomplete_lineage?: IncompleteLineageRecord[] | null;
  /**
   * Pre-rendered Markdown suitable for posting as a GitHub PR comment.
   */
  markdown: string;
  /**
   * Which snapshot was compared against the base: `head` (the HEAD commit; uncommitted edits ignored) or `working_tree` (files on disk, including staged, unstaged and untracked changes).
   */
  mode: CiDiffMode;
  /**
   * Per-model diff results.
   */
  models: DiffResult[];
  /**
   * Aggregate counts of changed models.
   */
  summary: DiffSummary;
  version: string;
  [k: string]: unknown;
}
/**
 * A classified finding produced by [`diff_project_ir`].
 */
export interface BreakingFinding {
  change: BreakingChange;
  severity: BreakingSeverity;
  [k: string]: unknown;
}
/**
 * A model whose column lineage is known to be incomplete (#2377).
 */
export interface IncompleteLineageRecord {
  /**
   * The constructs in it that Rocky does not trace, such as `natural_join` or `set_operation`. `None` when they were never computed (unknown).
   */
  gaps?: LineageGap[] | null;
  /**
   * The model.
   */
  model: string;
  [k: string]: unknown;
}
/**
 * Diff result for a single warehouse object between two pipeline states.
 *
 * A row identifies a **target**, not a logical model. A model whose target moves is therefore reported twice — removed at its old target, added at its new one — because that is what happens in the warehouse: nothing drops the abandoned table. [`Self::model_name`] alone cannot distinguish those two rows, so [`Self::resolved_target`] carries the identity they differ on.
 */
export interface DiffResult {
  /**
   * Column-level changes (empty for unchanged models).
   */
  column_changes?: ColumnDiff[];
  /**
   * Logical model name — the sidecar `name`, or the filename stem when the classifier could not resolve a compiled model.
   *
   * Not unique across a result set: two rows share it when a model's target moved. Key on [`Self::resolved_target`] instead when one is present.
   */
  model_name: string;
  /**
   * The warehouse object this row describes, as `catalog.schema.table`.
   *
   * `None` when the classifier fell back to filename matching because a ref did not compile, and for callers that build results without a resolved project (e.g. the row-level comparison in `compare`).
   */
  resolved_target?: string | null;
  /**
   * Row count on the incoming (PR) side. `None` for removed models.
   */
  row_count_after?: number | null;
  /**
   * Row count on the base (target branch) side. `None` for added models.
   */
  row_count_before?: number | null;
  /**
   * Optional sample of changed rows for human review.
   */
  sample_changed_rows?: string[][] | null;
  /**
   * High-level status.
   */
  status: ModelDiffStatus;
  [k: string]: unknown;
}
/**
 * A single column-level difference within a model.
 */
export interface ColumnDiff {
  /**
   * Kind of change.
   */
  change_type: ColumnChangeType;
  /**
   * Column name.
   */
  column_name: string;
  /**
   * New data type (empty for removed columns).
   */
  new_type?: string | null;
  /**
   * Previous data type (empty for added columns).
   */
  old_type?: string | null;
  [k: string]: unknown;
}
/**
 * High-level summary across all models in a diff run.
 */
export interface DiffSummary {
  added: number;
  modified: number;
  removed: number;
  total_models: number;
  unchanged: number;
  [k: string]: unknown;
}
