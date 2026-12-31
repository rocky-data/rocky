//! Semantic breaking-change classifier over [`rocky_ir::ProjectIr`] snapshots.
//!
//! Compares two `ProjectIr` values and produces a list of typed
//! [`BreakingFinding`]s describing each structural change between them, plus
//! a severity classification ([`BreakingSeverity::Breaking`] /
//! [`BreakingSeverity::Warning`] / [`BreakingSeverity::Info`]).
//!
//! The classifier is consumed by two CLI surfaces:
//!
//! - `rocky ci-diff --semantic` — surfaces findings in PR-preview JSON.
//! - `rocky branch promote` — fail-fast gate on any `Breaking` finding
//!   unless `--allow-breaking` is set.
//!
//! Compared against text-shaped diff (the SQLMesh approach), this is
//! strictly more powerful: it classifies *structural* changes against the
//! typed IR rather than parsing emitted SQL strings.
//!
//! ## What counts as breaking
//!
//! "Breaking" means *the change can produce different SQL outputs for an
//! existing downstream consumer*. Driven by the recipe-hash-participating
//! fields documented at the top of `rocky_ir::ir`. Implementation-detail
//! fields (project-level DAG, lineage ordering) are intentionally not
//! diffed — changes to them never break downstream consumers.
//!
//! Severity rules:
//!
//! - [`BreakingSeverity::Breaking`]: column dropped, type narrowing,
//!   materialization strategy swap, partition columns changed, target
//!   renamed, lakehouse format swapped, model removed, column mask
//!   removed.
//! - [`BreakingSeverity::Warning`]: nullable → NOT NULL, column reordered
//!   (`SELECT *` consumers shift), column added as NOT NULL, mask added.
//! - [`BreakingSeverity::Info`]: model added, nullable column added,
//!   type widening (Int32 → Int64), NOT NULL → nullable.
//!
//! A type change is narrowing unless it is proven to keep every value of the
//! old type unchanged. A type Rocky could not determine
//! ([`RockyType::Unknown`]) proves nothing, so a change from it or to it is
//! `Breaking`.

use std::collections::BTreeMap;

use crate::models::{SurrogateKeySpec, SurrogateKeys};
use rocky_ir::{
    ColumnSelection, LakehouseFormat, LakehouseOptions, MaterializationStrategy, ModelIr,
    ProjectIr, RockyType, TargetRef, TypedColumn, decimal_parts_of,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Severity classification for a single semantic change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BreakingSeverity {
    /// Will break a downstream consumer that reads the model's prior shape.
    Breaking,
    /// May break consumers depending on usage; e.g. nullable → NOT NULL,
    /// column reordered.
    Warning,
    /// Informational only — purely additive or backwards-compatible.
    Info,
}

/// A single typed semantic change between two `ProjectIr` snapshots.
///
/// Each variant carries the minimum identifying context (model + column +
/// before/after values) needed for a CLI / PR-preview surface to render a
/// useful message without re-loading either IR.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BreakingChange {
    /// A model present on the base side is absent on the head side.
    ModelRemoved { model: String },
    /// A model present on the head side is absent on the base side.
    ModelAdded { model: String },
    /// A column present on the base side is absent on the head side.
    ColumnDropped {
        model: String,
        column: String,
        data_type: String,
    },
    /// A column was added.
    ColumnAdded {
        model: String,
        column: String,
        data_type: String,
        nullable: bool,
    },
    /// A column's data type changed.
    ColumnTypeChanged {
        model: String,
        column: String,
        old_type: String,
        new_type: String,
        /// `true` when the new type is not proven to keep every value of the
        /// old type unchanged (Int64 → Int32, fewer Decimal integer digits,
        /// any type → String, an undetermined type on either side).
        narrowing: bool,
    },
    /// A column's nullability flipped.
    ColumnNullabilityChanged {
        model: String,
        column: String,
        old_nullable: bool,
        new_nullable: bool,
    },
    /// A column's position in the output schema changed. `SELECT *`
    /// downstream consumers see different positional projection.
    ColumnReordered {
        model: String,
        column: String,
        old_index: usize,
        new_index: usize,
    },
    /// The materialization strategy switched between top-level variants
    /// (e.g. `FullRefresh` → `Incremental`).
    MaterializationStrategyChanged {
        model: String,
        old_strategy: String,
        new_strategy: String,
    },
    /// Materialization-specific key columns changed without the top-level
    /// variant changing (e.g. `Merge` `unique_key` rewritten,
    /// `Incremental` `timestamp_column` swapped).
    MaterializationKeyChanged {
        model: String,
        /// Which key changed: `unique_key`, `timestamp_column`, `partition_by`,
        /// `time_column`, `granularity`, `target_lag`, `update_columns`,
        /// `storage_prefix`, or `partition_columns`.
        key_kind: String,
        old: Vec<String>,
        new: Vec<String>,
    },
    /// Replication column-selection mode flipped between `All` and
    /// `Explicit(...)` or the explicit list changed.
    ReplicationColumnsChanged {
        model: String,
        old: Vec<String>,
        new: Vec<String>,
    },
    /// `LakehouseOptions::partition_by` changed without the strategy
    /// changing. Distinct from `MaterializationKeyChanged` since this lives
    /// on `format_options` rather than the strategy enum.
    PartitionByChanged {
        model: String,
        old: Vec<String>,
        new: Vec<String>,
    },
    /// Target table reference renamed (catalog, schema, or table component).
    TargetRenamed {
        model: String,
        old: String,
        new: String,
    },
    /// Source reference rebound to a different table.
    SourceChanged {
        model: String,
        old: Vec<String>,
        new: Vec<String>,
    },
    /// A column mask was added, removed, or its strategy changed.
    ColumnMaskChanged {
        model: String,
        column: String,
        old_strategy: Option<String>,
        new_strategy: Option<String>,
    },
    /// Lakehouse format switched (e.g. `DeltaTable` → `IcebergTable`).
    LakehouseFormatChanged {
        model: String,
        old: String,
        new: String,
    },
    /// SQL body changed without any other detectable structural change.
    /// Surfaced as `Info` because the typed-output shape is unchanged, but
    /// runtime row contents may differ.
    SqlBodyChanged { model: String },
}

impl BreakingChange {
    /// The model this change is about, as the externally-visible target name
    /// the diff pairs on (`target.full_name()`). Every variant carries a
    /// `model` field; this returns it uniformly so callers can group findings
    /// by model without matching each variant.
    pub fn model(&self) -> &str {
        match self {
            BreakingChange::ModelRemoved { model }
            | BreakingChange::ModelAdded { model }
            | BreakingChange::ColumnDropped { model, .. }
            | BreakingChange::ColumnAdded { model, .. }
            | BreakingChange::ColumnTypeChanged { model, .. }
            | BreakingChange::ColumnNullabilityChanged { model, .. }
            | BreakingChange::ColumnReordered { model, .. }
            | BreakingChange::MaterializationStrategyChanged { model, .. }
            | BreakingChange::MaterializationKeyChanged { model, .. }
            | BreakingChange::ReplicationColumnsChanged { model, .. }
            | BreakingChange::PartitionByChanged { model, .. }
            | BreakingChange::TargetRenamed { model, .. }
            | BreakingChange::SourceChanged { model, .. }
            | BreakingChange::ColumnMaskChanged { model, .. }
            | BreakingChange::LakehouseFormatChanged { model, .. }
            | BreakingChange::SqlBodyChanged { model } => model,
        }
    }
}

/// A classified finding produced by [`diff_project_ir`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct BreakingFinding {
    pub change: BreakingChange,
    pub severity: BreakingSeverity,
}

impl BreakingFinding {
    /// True when this finding's severity is [`BreakingSeverity::Breaking`].
    pub fn is_breaking(&self) -> bool {
        matches!(self.severity, BreakingSeverity::Breaking)
    }
}

/// Diff two [`ProjectIr`] snapshots and return classified semantic findings.
///
/// Models are paired by their `target.full_name()` (the externally-visible
/// table the model materializes into); the `name` field on `ModelIr` is an
/// internal identifier and not stable across renames.
///
/// The output is sorted by (model name, finding kind) so two diff runs with
/// the same inputs produce byte-identical JSON — important for `ci-diff`
/// regression tests and PR-preview review.
pub fn diff_project_ir(old: &ProjectIr, new: &ProjectIr) -> Vec<BreakingFinding> {
    let none = SurrogateKeys::new();
    diff_project_ir_with_keys(old, &none, new, &none)
}

/// [`diff_project_ir`], with each side's `[[surrogate_key]]` specs.
///
/// Model SQL does not hold the key columns (`rocky run` adds them), so a
/// change to a key can leave both IRs equal. A change to the inputs of a key
/// is reported as [`BreakingChange::SqlBodyChanged`]. A key that is added,
/// dropped or moved is reported as its column. Keys that cannot be read on
/// either side are a [`BreakingChange::MaterializationKeyChanged`] warning
/// with `key_kind` `surrogate_key`, so a run plan does not take the model as
/// a change of values only.
pub fn diff_project_ir_with_keys(
    old: &ProjectIr,
    old_keys: &SurrogateKeys,
    new: &ProjectIr,
    new_keys: &SurrogateKeys,
) -> Vec<BreakingFinding> {
    let old_by_target: BTreeMap<String, &ModelIr> = old
        .models
        .iter()
        .map(|m| (m.target.full_name(), m))
        .collect();
    let new_by_target: BTreeMap<String, &ModelIr> = new
        .models
        .iter()
        .map(|m| (m.target.full_name(), m))
        .collect();

    let mut findings: Vec<BreakingFinding> = Vec::new();

    for (target_name, old_model) in &old_by_target {
        match new_by_target.get(target_name) {
            None => findings.push(BreakingFinding {
                change: BreakingChange::ModelRemoved {
                    model: target_name.clone(),
                },
                severity: BreakingSeverity::Breaking,
            }),
            Some(new_model) => {
                let start = findings.len();
                diff_model(target_name, old_model, new_model, &mut findings);
                diff_surrogate_keys(
                    target_name,
                    (old_model, old_keys),
                    (new_model, new_keys),
                    start,
                    &mut findings,
                );
            }
        }
    }

    for target_name in new_by_target.keys() {
        if !old_by_target.contains_key(target_name) {
            findings.push(BreakingFinding {
                change: BreakingChange::ModelAdded {
                    model: target_name.clone(),
                },
                severity: BreakingSeverity::Info,
            });
        }
    }

    findings
}

// ---------------------------------------------------------------------------
// Per-model diff
// ---------------------------------------------------------------------------

fn diff_model(model_name: &str, old: &ModelIr, new: &ModelIr, findings: &mut Vec<BreakingFinding>) {
    diff_columns(model_name, &old.typed_columns, &new.typed_columns, findings);
    diff_materialization(
        model_name,
        &old.materialization,
        &new.materialization,
        findings,
    );
    diff_target(model_name, &old.target, &new.target, findings);
    diff_sources(model_name, old, new, findings);
    diff_columns_selection(model_name, &old.columns, &new.columns, findings);
    diff_lakehouse_format(model_name, &old.format, &new.format, findings);
    diff_partition_by(
        model_name,
        &old.format_options,
        &new.format_options,
        findings,
    );
    diff_column_masks(model_name, &old.column_masks, &new.column_masks, findings);

    // SQL body change — surface only if no other structural change explains
    // a regenerated SQL. Always `Info`: the typed-output shape is unchanged
    // by definition (typed_columns is diffed above), but row contents may
    // shift.
    if old.sql != new.sql {
        findings.push(BreakingFinding {
            change: BreakingChange::SqlBodyChanged {
                model: model_name.to_string(),
            },
            severity: BreakingSeverity::Info,
        });
    }
}

/// Report how the key columns `rocky run` adds to one model differ, where
/// the model's other findings, `findings[start..]`, do not already say so.
///
/// The typed columns hold a key column only on a schema the compiler knows in
/// full. Where they do not (a `SELECT *` from a raw table), an added, dropped
/// or moved key is read from the specs alone.
fn diff_surrogate_keys(
    model: &str,
    (old, old_keys): (&ModelIr, &SurrogateKeys),
    (new, new_keys): (&ModelIr, &SurrogateKeys),
    start: usize,
    findings: &mut Vec<BreakingFinding>,
) {
    let (old_specs, new_specs) = match (key_specs(old, old_keys), key_specs(new, new_keys)) {
        (Ok(old_specs), Ok(new_specs)) => (old_specs, new_specs),
        // Nothing shows what changed. The error text stays out: it can hold
        // a temporary path.
        (old_specs, new_specs) => {
            let names = |specs: Result<&[SurrogateKeySpec], &str>| match specs {
                Ok(specs) => specs.iter().map(|s| s.name.clone()).collect(),
                Err(_) => vec!["<unreadable>".to_string()],
            };
            findings.push(BreakingFinding {
                change: BreakingChange::MaterializationKeyChanged {
                    model: model.to_string(),
                    key_kind: "surrogate_key".to_string(),
                    old: names(old_specs),
                    new: names(new_specs),
                },
                severity: BreakingSeverity::Warning,
            });
            return;
        }
    };
    let typed = |ir: &ModelIr, name: &str| ir.typed_columns.iter().any(|c| c.name == name);
    // A key in either side's typed columns is `diff_columns`' to report.
    let shown = |name: &str| typed(old, name) || typed(new, name);
    // The type and nullability the typed columns give a key column.
    let data_type = || RockyType::Unknown.to_string();

    for spec in old_specs {
        if !new_specs.iter().any(|s| s.name == spec.name) && !shown(&spec.name) {
            findings.push(BreakingFinding {
                change: BreakingChange::ColumnDropped {
                    model: model.to_string(),
                    column: spec.name.clone(),
                    data_type: data_type(),
                },
                severity: BreakingSeverity::Breaking,
            });
        }
    }

    let mut inputs_changed = false;
    for (new_index, spec) in new_specs.iter().enumerate() {
        let Some(old_index) = old_specs.iter().position(|s| s.name == spec.name) else {
            if !shown(&spec.name) {
                findings.push(BreakingFinding {
                    change: BreakingChange::ColumnAdded {
                        model: model.to_string(),
                        column: spec.name.clone(),
                        data_type: data_type(),
                        nullable: true,
                    },
                    severity: BreakingSeverity::Info,
                });
            }
            continue;
        };
        inputs_changed |= old_specs[old_index].columns != spec.columns;
        // Most warehouses insert by position, so a moved key can swap values.
        // The indexes count the model's keys: the run adds them last.
        if old_index != new_index && !(typed(old, &spec.name) && typed(new, &spec.name)) {
            findings.push(BreakingFinding {
                change: BreakingChange::ColumnReordered {
                    model: model.to_string(),
                    column: spec.name.clone(),
                    old_index,
                    new_index,
                },
                severity: BreakingSeverity::Warning,
            });
        }
    }

    if inputs_changed
        && !findings[start..]
            .iter()
            .any(|f| matches!(f.change, BreakingChange::SqlBodyChanged { .. }))
    {
        findings.push(BreakingFinding {
            change: BreakingChange::SqlBodyChanged {
                model: model.to_string(),
            },
            severity: BreakingSeverity::Info,
        });
    }
}

/// The keys the run adds to `model`, in declared order. `Err` when the
/// model's keys could not be read.
fn key_specs<'a>(
    model: &ModelIr,
    keys: &'a SurrogateKeys,
) -> Result<&'a [SurrogateKeySpec], &'a str> {
    // An ephemeral model is inlined without its key.
    if matches!(model.materialization, MaterializationStrategy::Ephemeral) {
        return Ok(&[]);
    }
    match keys.get(model.name.as_ref()) {
        None => Ok(&[]),
        Some(Err(e)) => Err(e),
        Some(Ok(specs)) => Ok(specs),
    }
}

fn diff_columns(
    model: &str,
    old: &[TypedColumn],
    new: &[TypedColumn],
    findings: &mut Vec<BreakingFinding>,
) {
    let old_by_name: BTreeMap<&str, (usize, &TypedColumn)> = old
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.as_str(), (i, c)))
        .collect();
    let new_by_name: BTreeMap<&str, (usize, &TypedColumn)> = new
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.as_str(), (i, c)))
        .collect();

    for (name, (_old_idx, old_col)) in &old_by_name {
        match new_by_name.get(name) {
            None => findings.push(BreakingFinding {
                change: BreakingChange::ColumnDropped {
                    model: model.to_string(),
                    column: (*name).to_string(),
                    data_type: old_col.data_type.to_string(),
                },
                severity: BreakingSeverity::Breaking,
            }),
            Some((_new_idx, new_col)) => {
                if old_col.data_type != new_col.data_type {
                    let narrowing = is_type_narrowing(&old_col.data_type, &new_col.data_type);
                    findings.push(BreakingFinding {
                        change: BreakingChange::ColumnTypeChanged {
                            model: model.to_string(),
                            column: (*name).to_string(),
                            old_type: old_col.data_type.to_string(),
                            new_type: new_col.data_type.to_string(),
                            narrowing,
                        },
                        severity: if narrowing {
                            BreakingSeverity::Breaking
                        } else {
                            BreakingSeverity::Info
                        },
                    });
                }
                if old_col.nullable != new_col.nullable {
                    // Nullable → NOT NULL is breaking (consumers may have
                    // ingested NULLs that can no longer be stored).
                    // NOT NULL → Nullable is informational (purely relaxing).
                    let severity = if old_col.nullable && !new_col.nullable {
                        BreakingSeverity::Warning
                    } else {
                        BreakingSeverity::Info
                    };
                    findings.push(BreakingFinding {
                        change: BreakingChange::ColumnNullabilityChanged {
                            model: model.to_string(),
                            column: (*name).to_string(),
                            old_nullable: old_col.nullable,
                            new_nullable: new_col.nullable,
                        },
                        severity,
                    });
                }
            }
        }
    }

    for (name, (new_idx, new_col)) in &new_by_name {
        if !old_by_name.contains_key(name) {
            // NOT NULL additions are warnings (need a default for existing
            // consumers); nullable additions are pure info.
            let severity = if new_col.nullable {
                BreakingSeverity::Info
            } else {
                BreakingSeverity::Warning
            };
            findings.push(BreakingFinding {
                change: BreakingChange::ColumnAdded {
                    model: model.to_string(),
                    column: (*name).to_string(),
                    data_type: new_col.data_type.to_string(),
                    nullable: new_col.nullable,
                },
                severity,
            });
            let _ = new_idx; // reserved for future positional reporting
        }
    }

    // Reorder detection — only on columns that exist on both sides.
    for (name, (old_idx, _)) in &old_by_name {
        if let Some((new_idx, _)) = new_by_name.get(name)
            && old_idx != new_idx
        {
            findings.push(BreakingFinding {
                change: BreakingChange::ColumnReordered {
                    model: model.to_string(),
                    column: (*name).to_string(),
                    old_index: *old_idx,
                    new_index: *new_idx,
                },
                severity: BreakingSeverity::Warning,
            });
        }
    }
}

fn diff_materialization(
    model: &str,
    old: &MaterializationStrategy,
    new: &MaterializationStrategy,
    findings: &mut Vec<BreakingFinding>,
) {
    let old_tag = strategy_tag(old);
    let new_tag = strategy_tag(new);
    if old_tag != new_tag {
        findings.push(BreakingFinding {
            change: BreakingChange::MaterializationStrategyChanged {
                model: model.to_string(),
                old_strategy: old_tag.to_string(),
                new_strategy: new_tag.to_string(),
            },
            severity: BreakingSeverity::Breaking,
        });
        return;
    }

    // Same top-level variant — drill into the variant-specific fields.
    match (old, new) {
        (
            MaterializationStrategy::Incremental {
                timestamp_column: o_ts,
                unique_key: o_uk,
                ..
            },
            MaterializationStrategy::Incremental {
                timestamp_column: n_ts,
                unique_key: n_uk,
                ..
            },
        ) => {
            if o_ts != n_ts {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "timestamp_column".to_string(),
                        old: vec![o_ts.clone()],
                        new: vec![n_ts.clone()],
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
            // A transformation `incremental` key switches append <-> upsert
            // (or changes which rows an upsert replaces).
            let o_uk_vec: Vec<String> = o_uk.iter().map(std::string::ToString::to_string).collect();
            let n_uk_vec: Vec<String> = n_uk.iter().map(std::string::ToString::to_string).collect();
            if o_uk_vec != n_uk_vec {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "unique_key".to_string(),
                        old: o_uk_vec,
                        new: n_uk_vec,
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
        }
        (
            MaterializationStrategy::Merge {
                unique_key: o_uk,
                update_columns: o_uc,
            },
            MaterializationStrategy::Merge {
                unique_key: n_uk,
                update_columns: n_uc,
            },
        ) => {
            let o_uk_vec: Vec<String> = o_uk.iter().map(std::string::ToString::to_string).collect();
            let n_uk_vec: Vec<String> = n_uk.iter().map(std::string::ToString::to_string).collect();
            if o_uk_vec != n_uk_vec {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "unique_key".to_string(),
                        old: o_uk_vec,
                        new: n_uk_vec,
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
            let o_uc_vec = column_selection_to_vec(o_uc);
            let n_uc_vec = column_selection_to_vec(n_uc);
            if o_uc_vec != n_uc_vec {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "update_columns".to_string(),
                        old: o_uc_vec,
                        new: n_uc_vec,
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
        }
        (
            MaterializationStrategy::DynamicTable { target_lag: o },
            MaterializationStrategy::DynamicTable { target_lag: n },
        ) if o != n => findings.push(BreakingFinding {
            change: BreakingChange::MaterializationKeyChanged {
                model: model.to_string(),
                key_kind: "target_lag".to_string(),
                old: vec![o.clone()],
                new: vec![n.clone()],
            },
            severity: BreakingSeverity::Warning,
        }),
        (
            MaterializationStrategy::TimeInterval {
                time_column: o_tc,
                granularity: o_g,
                ..
            },
            MaterializationStrategy::TimeInterval {
                time_column: n_tc,
                granularity: n_g,
                ..
            },
        ) => {
            if o_tc != n_tc {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "time_column".to_string(),
                        old: vec![o_tc.clone()],
                        new: vec![n_tc.clone()],
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
            if o_g != n_g {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "granularity".to_string(),
                        old: vec![format!("{o_g:?}")],
                        new: vec![format!("{n_g:?}")],
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
        }
        (
            MaterializationStrategy::DeleteInsert { partition_by: o },
            MaterializationStrategy::DeleteInsert { partition_by: n },
        ) => {
            let o_vec: Vec<String> = o.iter().map(std::string::ToString::to_string).collect();
            let n_vec: Vec<String> = n.iter().map(std::string::ToString::to_string).collect();
            if o_vec != n_vec {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "partition_by".to_string(),
                        old: o_vec,
                        new: n_vec,
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
        }
        (
            MaterializationStrategy::Microbatch {
                timestamp_column: o_ts,
                granularity: o_g,
            },
            MaterializationStrategy::Microbatch {
                timestamp_column: n_ts,
                granularity: n_g,
            },
        ) => {
            if o_ts != n_ts {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "timestamp_column".to_string(),
                        old: vec![o_ts.clone()],
                        new: vec![n_ts.clone()],
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
            if o_g != n_g {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "granularity".to_string(),
                        old: vec![format!("{o_g:?}")],
                        new: vec![format!("{n_g:?}")],
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
        }
        (
            MaterializationStrategy::ContentAddressed {
                storage_prefix: o_sp,
                partition_columns: o_pc,
            },
            MaterializationStrategy::ContentAddressed {
                storage_prefix: n_sp,
                partition_columns: n_pc,
            },
        ) => {
            if o_sp != n_sp {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "storage_prefix".to_string(),
                        old: vec![o_sp.clone()],
                        new: vec![n_sp.clone()],
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
            if o_pc != n_pc {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "partition_columns".to_string(),
                        old: o_pc.clone(),
                        new: n_pc.clone(),
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
        }
        (MaterializationStrategy::Snapshot(o), MaterializationStrategy::Snapshot(n)) => {
            // A new key re-identifies every history row; renamed metadata
            // columns break every reader of the history. Change-detection and
            // hard-delete settings only affect future versions.
            let o_uk: Vec<String> = o.unique_key.iter().map(ToString::to_string).collect();
            let n_uk: Vec<String> = n.unique_key.iter().map(ToString::to_string).collect();
            if o_uk != n_uk {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "unique_key".to_string(),
                        old: o_uk,
                        new: n_uk,
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
            // What readers depend on: the metadata column names and how a
            // current version is marked. Adding `is_deleted` (a switch to
            // `new_record`) only adds a column, so it is compared only when
            // both sides write it.
            let reader_shape = |spec: &rocky_ir::SnapshotSpec, other: &rocky_ir::SnapshotSpec| {
                let meta = &spec.meta_columns;
                let mut shape = vec![
                    format!("valid_from={}", meta.valid_from),
                    format!("valid_to={}", meta.valid_to),
                    format!("is_current={}", meta.is_current.name().unwrap_or("<none>")),
                    format!("scd_id={}", meta.scd_id),
                    format!(
                        "updated_at={}",
                        meta.updated_at.as_deref().unwrap_or("<none>")
                    ),
                    format!(
                        "valid_to_current={}",
                        spec.valid_to_current.as_deref().unwrap_or("NULL")
                    ),
                ];
                if spec.hard_deletes == rocky_ir::SnapshotHardDeletes::NewRecord
                    && other.hard_deletes == rocky_ir::SnapshotHardDeletes::NewRecord
                {
                    shape.push(format!("is_deleted={}", meta.is_deleted));
                }
                shape
            };
            let o_meta = reader_shape(o, n);
            let n_meta = reader_shape(n, o);
            if o_meta != n_meta {
                findings.push(BreakingFinding {
                    change: BreakingChange::MaterializationKeyChanged {
                        model: model.to_string(),
                        key_kind: "snapshot_meta_column_names".to_string(),
                        old: o_meta,
                        new: n_meta,
                    },
                    severity: BreakingSeverity::Breaking,
                });
            }
        }
        // FullRefresh / MaterializedView / Ephemeral have no variant fields.
        _ => {}
    }
}

fn diff_target(model: &str, old: &TargetRef, new: &TargetRef, findings: &mut Vec<BreakingFinding>) {
    if old.full_name() != new.full_name() {
        findings.push(BreakingFinding {
            change: BreakingChange::TargetRenamed {
                model: model.to_string(),
                old: old.full_name(),
                new: new.full_name(),
            },
            severity: BreakingSeverity::Breaking,
        });
    }
}

fn diff_sources(model: &str, old: &ModelIr, new: &ModelIr, findings: &mut Vec<BreakingFinding>) {
    let old_sources = collect_sources(old);
    let new_sources = collect_sources(new);
    if old_sources != new_sources {
        findings.push(BreakingFinding {
            change: BreakingChange::SourceChanged {
                model: model.to_string(),
                old: old_sources,
                new: new_sources,
            },
            severity: BreakingSeverity::Breaking,
        });
    }
}

fn collect_sources(m: &ModelIr) -> Vec<String> {
    let mut acc: Vec<String> = Vec::new();
    if let Some(src) = &m.source {
        acc.push(src.full_name());
    }
    for src in &m.sources {
        acc.push(src.full_name());
    }
    acc.sort();
    acc
}

fn diff_columns_selection(
    model: &str,
    old: &Option<ColumnSelection>,
    new: &Option<ColumnSelection>,
    findings: &mut Vec<BreakingFinding>,
) {
    let old_vec = old
        .as_ref()
        .map(column_selection_to_vec)
        .unwrap_or_default();
    let new_vec = new
        .as_ref()
        .map(column_selection_to_vec)
        .unwrap_or_default();
    if old_vec != new_vec {
        findings.push(BreakingFinding {
            change: BreakingChange::ReplicationColumnsChanged {
                model: model.to_string(),
                old: old_vec,
                new: new_vec,
            },
            severity: BreakingSeverity::Breaking,
        });
    }
}

fn diff_lakehouse_format(
    model: &str,
    old: &Option<LakehouseFormat>,
    new: &Option<LakehouseFormat>,
    findings: &mut Vec<BreakingFinding>,
) {
    if old != new {
        findings.push(BreakingFinding {
            change: BreakingChange::LakehouseFormatChanged {
                model: model.to_string(),
                old: old
                    .as_ref()
                    .map(std::string::ToString::to_string)
                    .unwrap_or_else(|| "none".to_string()),
                new: new
                    .as_ref()
                    .map(std::string::ToString::to_string)
                    .unwrap_or_else(|| "none".to_string()),
            },
            severity: BreakingSeverity::Breaking,
        });
    }
}

fn diff_partition_by(
    model: &str,
    old: &Option<LakehouseOptions>,
    new: &Option<LakehouseOptions>,
    findings: &mut Vec<BreakingFinding>,
) {
    let old_pb = old
        .as_ref()
        .map(|o| o.partition_by.clone())
        .unwrap_or_default();
    let new_pb = new
        .as_ref()
        .map(|o| o.partition_by.clone())
        .unwrap_or_default();
    if old_pb != new_pb {
        findings.push(BreakingFinding {
            change: BreakingChange::PartitionByChanged {
                model: model.to_string(),
                old: old_pb,
                new: new_pb,
            },
            severity: BreakingSeverity::Breaking,
        });
    }
}

fn diff_column_masks(
    model: &str,
    old: &[rocky_ir::ColumnMask],
    new: &[rocky_ir::ColumnMask],
    findings: &mut Vec<BreakingFinding>,
) {
    let old_by_col: BTreeMap<&str, &rocky_ir::ColumnMask> =
        old.iter().map(|m| (m.column.as_ref(), m)).collect();
    let new_by_col: BTreeMap<&str, &rocky_ir::ColumnMask> =
        new.iter().map(|m| (m.column.as_ref(), m)).collect();

    for (col, old_mask) in &old_by_col {
        match new_by_col.get(col) {
            None => findings.push(BreakingFinding {
                change: BreakingChange::ColumnMaskChanged {
                    model: model.to_string(),
                    column: (*col).to_string(),
                    old_strategy: Some(format!("{:?}", old_mask.strategy)),
                    new_strategy: None,
                },
                // Removing a mask exposes previously-redacted data — treat
                // as Breaking under the trust-system framing.
                severity: BreakingSeverity::Breaking,
            }),
            Some(new_mask) => {
                if format!("{:?}", old_mask.strategy) != format!("{:?}", new_mask.strategy) {
                    findings.push(BreakingFinding {
                        change: BreakingChange::ColumnMaskChanged {
                            model: model.to_string(),
                            column: (*col).to_string(),
                            old_strategy: Some(format!("{:?}", old_mask.strategy)),
                            new_strategy: Some(format!("{:?}", new_mask.strategy)),
                        },
                        severity: BreakingSeverity::Warning,
                    });
                }
            }
        }
    }
    for (col, new_mask) in &new_by_col {
        if !old_by_col.contains_key(col) {
            findings.push(BreakingFinding {
                change: BreakingChange::ColumnMaskChanged {
                    model: model.to_string(),
                    column: (*col).to_string(),
                    old_strategy: None,
                    new_strategy: Some(format!("{:?}", new_mask.strategy)),
                },
                // Adding a mask changes the emitted SQL but doesn't break
                // existing consumers — they get masked output where they
                // previously got plaintext. Warning rather than Breaking.
                severity: BreakingSeverity::Warning,
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn strategy_tag(s: &MaterializationStrategy) -> &'static str {
    match s {
        MaterializationStrategy::FullRefresh => "full_refresh",
        MaterializationStrategy::Incremental { .. } => "incremental",
        MaterializationStrategy::Merge { .. } => "merge",
        MaterializationStrategy::View => "view",
        MaterializationStrategy::MaterializedView => "materialized_view",
        MaterializationStrategy::DynamicTable { .. } => "dynamic_table",
        MaterializationStrategy::TimeInterval { .. } => "time_interval",
        MaterializationStrategy::Ephemeral => "ephemeral",
        MaterializationStrategy::DeleteInsert { .. } => "delete_insert",
        MaterializationStrategy::Microbatch { .. } => "microbatch",
        MaterializationStrategy::ContentAddressed { .. } => "content_addressed",
        MaterializationStrategy::Snapshot(_) => "snapshot",
    }
}

fn column_selection_to_vec(sel: &ColumnSelection) -> Vec<String> {
    match sel {
        ColumnSelection::All => vec!["*".to_string()],
        ColumnSelection::Explicit(cols) => {
            cols.iter().map(std::string::ToString::to_string).collect()
        }
    }
}

/// Whether a type change is narrowing: not proven to keep every value of the
/// old type as the same value of the new type.
///
/// The arms above the last one list every pair that can be safe. The last arm
/// is the answer for all other pairs. It names every variant on both sides
/// and is not a `_`, so a new [`RockyType`] variant does not compile until it
/// is placed here.
fn is_type_narrowing(old: &RockyType, new: &RockyType) -> bool {
    use RockyType::*;
    // Equal types are no change, also inside a nested type, and also when
    // both are `Unknown`.
    if old == new {
        return false;
    }
    match (old, new) {
        (Int32, Int64 | Float64) | (Float32, Float64) => false,
        // Losing integer digits loses values as surely as losing scale does:
        // `(10,2)` to `(10,4)` goes from 8 integer digits to 6.
        (Int32 | Int64 | Decimal { .. }, Decimal { .. }) => {
            match (decimal_parts_of(old), decimal_parts_of(new)) {
                (Some((old_integer, old_scale)), Some((new_integer, new_scale))) => {
                    new_integer < old_integer || new_scale < old_scale
                }
                // A malformed decimal has no known digits.
                (None, _) | (_, None) => true,
            }
        }
        // The precision of a `DecimalUnsized` is not claimed (#2356), so it
        // is never too small. A known scale can be (#2398).
        (Int32 | Int64, DecimalUnsized { .. }) => false,
        (Decimal { .. } | DecimalUnsized { .. }, DecimalUnsized { scale: new_scale }) => {
            match (old.decimal_scale(), new_scale) {
                (Some(old_scale), Some(new_scale)) => *new_scale < old_scale,
                (Some(_), None) => false,
                (None, _) => true,
            }
        }
        (Array(old), Array(new)) => is_type_narrowing(old, new),
        (Map(old_key, old_value), Map(new_key, new_value)) => {
            is_type_narrowing(old_key, new_key) || is_type_narrowing(old_value, new_value)
        }
        (Struct(old), Struct(new)) => {
            old.len() != new.len()
                || old.iter().zip(new).any(|(old, new)| {
                    old.name != new.name
                        || old.nullable != new.nullable
                        || is_type_narrowing(&old.data_type, &new.data_type)
                })
        }
        (
            Boolean
            | Int32
            | Int64
            | Float32
            | Float64
            | Decimal { .. }
            | DecimalUnsized { .. }
            | String
            | Date
            | Timestamp
            | TimestampNtz
            | Binary
            | Array(_)
            | Map(..)
            | Struct(_)
            | Variant
            | Unknown,
            Boolean
            | Int32
            | Int64
            | Float32
            | Float64
            | Decimal { .. }
            | DecimalUnsized { .. }
            | String
            | Date
            | Timestamp
            | TimestampNtz
            | Binary
            | Array(_)
            | Map(..)
            | Struct(_)
            | Variant
            | Unknown,
        ) => true,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PolicyCapability;
    use crate::policy::classify_findings_by_model;
    use rocky_ir::{
        ColumnMask, ColumnSelection, GovernanceConfig, MaterializationStrategy, ModelIr, ProjectIr,
        SourceRef, StructField, TargetRef, TypedColumn, is_assignable,
    };
    use std::sync::Arc;

    /// #2356: a decimal with an unclaimed precision becoming sized (or an
    /// integer) can lose values; a sized decimal becoming unsized cannot,
    /// unless its known scale shrinks (#2398).
    #[test]
    fn decimal_unsized_narrowing_is_one_way() {
        let unsized_decimal = |scale| RockyType::DecimalUnsized { scale };
        let sized = RockyType::Decimal {
            precision: 38,
            scale: 2,
        };
        assert!(is_type_narrowing(&unsized_decimal(Some(2)), &sized));
        assert!(is_type_narrowing(&unsized_decimal(None), &RockyType::Int64));
        assert!(!is_type_narrowing(&sized, &unsized_decimal(Some(2))));
        assert!(!is_type_narrowing(&sized, &unsized_decimal(Some(4))));
        assert!(!is_type_narrowing(&sized, &unsized_decimal(None)));
        assert!(is_type_narrowing(
            &unsized_decimal(None),
            &RockyType::Float64
        ));

        // A known scale that shrinks drops fraction digits.
        assert!(is_type_narrowing(&sized, &unsized_decimal(Some(1))));
        assert!(is_type_narrowing(
            &unsized_decimal(Some(4)),
            &unsized_decimal(Some(2))
        ));
        assert!(!is_type_narrowing(
            &unsized_decimal(Some(2)),
            &unsized_decimal(Some(4))
        ));
        assert!(!is_type_narrowing(
            &unsized_decimal(Some(2)),
            &unsized_decimal(None)
        ));
        assert!(is_type_narrowing(
            &unsized_decimal(None),
            &unsized_decimal(Some(2))
        ));
    }

    fn dec(precision: u8, scale: u8) -> RockyType {
        RockyType::Decimal { precision, scale }
    }

    fn unsized_dec(scale: Option<u8>) -> RockyType {
        RockyType::DecimalUnsized { scale }
    }

    fn array(inner: RockyType) -> RockyType {
        RockyType::Array(Box::new(inner))
    }

    fn map(key: RockyType, value: RockyType) -> RockyType {
        RockyType::Map(Box::new(key), Box::new(value))
    }

    fn structure(fields: &[(&str, RockyType, bool)]) -> RockyType {
        RockyType::Struct(
            fields
                .iter()
                .map(|(name, data_type, nullable)| StructField {
                    name: (*name).to_string(),
                    data_type: data_type.clone(),
                    nullable: *nullable,
                })
                .collect(),
        )
    }

    /// The row and column of a variant in the table below. A new variant does
    /// not compile until it has a place here.
    fn table_index(ty: &RockyType) -> usize {
        match ty {
            RockyType::Boolean => 0,
            RockyType::Int32 => 1,
            RockyType::Int64 => 2,
            RockyType::Float32 => 3,
            RockyType::Float64 => 4,
            RockyType::Decimal { .. } => 5,
            RockyType::DecimalUnsized { .. } => 6,
            RockyType::String => 7,
            RockyType::Date => 8,
            RockyType::Timestamp => 9,
            RockyType::TimestampNtz => 10,
            RockyType::Binary => 11,
            RockyType::Array(_) => 12,
            RockyType::Map(..) => 13,
            RockyType::Struct(_) => 14,
            RockyType::Variant => 15,
            RockyType::Unknown => 16,
        }
    }

    /// The answer for every ordered pair of variants. `=` is no change, `s`
    /// is safe, `B` is breaking. The decimal is wide enough for `Int64`; the
    /// digit and nested rules have their own test below.
    #[test]
    fn type_change_table_covers_every_pair_of_variants() {
        use RockyType::*;
        #[rustfmt::skip]
        let table: [(RockyType, &str); 17] = [
            // new:                          b i I f F d u S D T N b A M S V ?
            (Boolean,                       "= B B B B B B B B B B B B B B B B"),
            (Int32,                         "B = s B s s s B B B B B B B B B B"),
            (Int64,                         "B B = B B s s B B B B B B B B B B"),
            (Float32,                       "B B B = s B B B B B B B B B B B B"),
            (Float64,                       "B B B B = B B B B B B B B B B B B"),
            (dec(38, 2),                    "B B B B B = s B B B B B B B B B B"),
            (unsized_dec(None),             "B B B B B B = B B B B B B B B B B"),
            (String,                        "B B B B B B B = B B B B B B B B B"),
            (Date,                          "B B B B B B B B = B B B B B B B B"),
            (Timestamp,                     "B B B B B B B B B = B B B B B B B"),
            (TimestampNtz,                  "B B B B B B B B B B = B B B B B B"),
            (Binary,                        "B B B B B B B B B B B = B B B B B"),
            (array(Int32),                  "B B B B B B B B B B B B = B B B B"),
            (map(String, Int32),            "B B B B B B B B B B B B B = B B B"),
            (structure(&[("a", Int32, true)]), "B B B B B B B B B B B B B B = B B"),
            (Variant,                       "B B B B B B B B B B B B B B B = B"),
            (Unknown,                       "B B B B B B B B B B B B B B B B ="),
        ];
        for (row, (old, answers)) in table.iter().enumerate() {
            assert_eq!(table_index(old), row, "{old} is in the wrong row");
            let answers: Vec<&str> = answers.split(' ').collect();
            assert_eq!(answers.len(), table.len(), "the row of {old}");
            for ((new, _), answer) in table.iter().zip(answers) {
                assert_eq!(answer == "=", old == new, "{old} to {new}");
                assert_eq!(
                    is_type_narrowing(old, new),
                    answer == "B",
                    "{old} to {new}, expected {answer}"
                );
            }
        }
    }

    /// Both sides of each decimal and nested rule.
    #[test]
    fn type_change_decimal_and_nested_boundaries() {
        use RockyType::*;
        let safe = [
            // 10 integer digits hold an `Int32`, 19 an `Int64`.
            (Int32, dec(10, 0)),
            (Int32, dec(12, 2)),
            (Int64, dec(19, 0)),
            (Int64, dec(21, 2)),
            (Int32, unsized_dec(Some(0))),
            (Int64, unsized_dec(Some(2))),
            (dec(10, 2), dec(12, 2)),
            (dec(10, 2), dec(12, 4)),
            (dec(10, 2), unsized_dec(None)),
            (dec(10, 2), unsized_dec(Some(2))),
            (dec(10, 2), unsized_dec(Some(3))),
            (unsized_dec(Some(2)), unsized_dec(None)),
            (unsized_dec(Some(2)), unsized_dec(Some(3))),
            (array(Int32), array(Int64)),
            (array(array(Int32)), array(array(Int64))),
            (array(dec(10, 2)), array(dec(12, 2))),
            (map(Int32, Date), map(Int64, Date)),
            (map(String, Int32), map(String, Int64)),
            // An inner type that is `Unknown` on both sides is no change.
            (map(Unknown, Int32), map(Unknown, Int64)),
            (
                structure(&[("a", Int32, true), ("b", Unknown, false)]),
                structure(&[("a", Int64, true), ("b", Unknown, false)]),
            ),
        ];
        for (old, new) in &safe {
            assert!(!is_type_narrowing(old, new), "{old} to {new} is safe");
            assert!(is_type_narrowing(new, old), "{new} to {old} is breaking");
        }

        let base = structure(&[("a", Int32, true), ("b", String, false)]);
        let breaking = [
            (Int32, dec(9, 0)),
            (Int32, dec(11, 2)),
            (Int64, dec(18, 0)),
            (Int64, dec(20, 2)),
            (dec(10, 2), dec(10, 1)),
            (dec(10, 2), dec(10, 4)),
            (dec(10, 2), dec(11, 4)),
            (dec(10, 2), dec(9, 2)),
            (dec(10, 0), Int64),
            (dec(10, 2), unsized_dec(Some(1))),
            (dec(10, 2), Float64),
            (unsized_dec(None), unsized_dec(Some(2))),
            (unsized_dec(Some(0)), Int64),
            // A scale above the precision is malformed: no known digits.
            (dec(2, 4), dec(38, 4)),
            (dec(10, 2), dec(2, 4)),
            (array(Int32), array(String)),
            (array(Int64), array(Unknown)),
            (array(Unknown), array(Int64)),
            (array(Int32), Int32),
            (Int32, array(Int32)),
            (map(Int64, Date), map(Int32, Date)),
            (map(String, Int32), map(Int32, Int32)),
            (map(Int32, Int64), map(Int64, Int32)),
            (base.clone(), structure(&[("a", Int32, true)])),
            (
                base.clone(),
                structure(&[("a", Int32, true), ("b", String, false), ("c", Date, true)]),
            ),
            (
                base.clone(),
                structure(&[("b", String, false), ("a", Int32, true)]),
            ),
            (
                base.clone(),
                structure(&[("a", Int32, true), ("renamed", String, false)]),
            ),
            (
                base.clone(),
                structure(&[("a", Int32, false), ("b", String, false)]),
            ),
            (
                base.clone(),
                structure(&[("a", Int32, true), ("b", String, true)]),
            ),
            // One safe field does not hide an unsafe one.
            (base, structure(&[("a", Int64, true), ("b", Date, false)])),
        ];
        for (old, new) in &breaking {
            assert!(is_type_narrowing(old, new), "{old} to {new} is breaking");
        }
    }

    /// For known scalar types, a change is safe exactly when the old type is
    /// assignable to the new one. The two exceptions are pairs that
    /// `is_assignable` accepts and that do not keep every value unchanged.
    #[test]
    fn type_narrowing_is_the_opposite_of_assignable_for_scalars() {
        use RockyType::*;
        let scalars = [
            Boolean,
            Int32,
            Int64,
            Float32,
            Float64,
            dec(9, 0),
            dec(10, 0),
            dec(19, 0),
            dec(10, 2),
            dec(10, 4),
            dec(12, 2),
            dec(38, 2),
            unsized_dec(None),
            unsized_dec(Some(0)),
            unsized_dec(Some(2)),
            unsized_dec(Some(4)),
            String,
            Date,
            Timestamp,
            TimestampNtz,
            Binary,
        ];
        for old in &scalars {
            for new in &scalars {
                let exception = matches!((old, new), (Int64, Float64) | (TimestampNtz, Timestamp));
                assert_eq!(
                    is_type_narrowing(old, new) == is_assignable(old, new),
                    exception,
                    "{old} to {new}"
                );
            }
        }
    }

    /// A type that appears or disappears is reported, never `Info`. A column
    /// with no type on either side is no change.
    #[test]
    fn unknown_on_one_side_is_breaking() {
        let with = |data_type| {
            let mut m = base_model();
            m.typed_columns[0].data_type = data_type;
            project(vec![m])
        };
        for (old, new) in [
            (RockyType::Unknown, RockyType::Int64),
            (RockyType::Int64, RockyType::Unknown),
        ] {
            let findings = diff_project_ir(&with(old), &with(new));
            assert!(
                matches!(
                    findings.as_slice(),
                    [BreakingFinding {
                        change: BreakingChange::ColumnTypeChanged {
                            narrowing: true,
                            ..
                        },
                        severity: BreakingSeverity::Breaking,
                    }]
                ),
                "{findings:?}"
            );
        }
        let same = diff_project_ir(&with(RockyType::Unknown), &with(RockyType::Unknown));
        assert!(same.is_empty(), "{same:?}");
    }

    fn typed_col(name: &str, ty: RockyType, nullable: bool) -> TypedColumn {
        TypedColumn {
            name: name.to_string(),
            data_type: ty,
            nullable,
        }
    }

    fn target(catalog: &str, schema: &str, table: &str) -> TargetRef {
        TargetRef {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            table: table.to_string(),
        }
    }

    fn source(catalog: &str, schema: &str, table: &str) -> SourceRef {
        SourceRef {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            table: table.to_string(),
        }
    }

    fn base_model() -> ModelIr {
        let mut m = ModelIr::replication(
            target("warehouse", "raw", "orders"),
            MaterializationStrategy::FullRefresh,
            source("source", "public", "orders"),
            ColumnSelection::All,
            Vec::new(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
        );
        m.typed_columns = vec![
            typed_col("id", RockyType::Int64, false),
            typed_col(
                "amount",
                RockyType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            typed_col("created_at", RockyType::Timestamp, false),
        ];
        m
    }

    fn project(models: Vec<ModelIr>) -> ProjectIr {
        ProjectIr {
            models,
            dag: Vec::new(),
            lineage_edges: Vec::new(),
        }
    }

    #[test]
    fn identical_projects_produce_no_findings() {
        let old = project(vec![base_model()]);
        let new = project(vec![base_model()]);
        assert!(diff_project_ir(&old, &new).is_empty());
    }

    fn keys_of(model: &ModelIr, specs: &[(&str, &[&str])]) -> SurrogateKeys {
        let specs = specs
            .iter()
            .map(|(name, columns)| crate::models::SurrogateKeySpec {
                name: (*name).to_string(),
                columns: columns.iter().map(ToString::to_string).collect(),
            })
            .collect();
        SurrogateKeys::from([(model.name.to_string(), Ok(specs))])
    }

    /// The findings for one unchanged model with `old` keys, then `new` keys.
    fn key_findings(
        model: &ModelIr,
        old: &SurrogateKeys,
        new: &SurrogateKeys,
    ) -> Vec<BreakingChange> {
        let ir = project(vec![model.clone()]);
        diff_project_ir_with_keys(&ir, old, &ir, new)
            .into_iter()
            .map(|f| f.change)
            .collect()
    }

    fn is_body_change(changes: &[BreakingChange]) -> bool {
        matches!(changes, [BreakingChange::SqlBodyChanged { .. }])
    }

    /// #3254: the IR SQL holds no key column, so only the specs show this.
    #[test]
    fn changed_key_inputs_are_a_body_change() {
        let m = base_model();
        let old = keys_of(&m, &[("sk", &["id"])]);
        let new = keys_of(&m, &[("sk", &["id", "amount"])]);
        assert!(is_body_change(&key_findings(&m, &old, &new)));
        assert!(key_findings(&m, &old, &old).is_empty());
    }

    /// The capability a run plan gives `findings`' one model.
    fn capability(model: &ModelIr, findings: &[BreakingChange]) -> PolicyCapability {
        let findings: Vec<BreakingFinding> = findings
            .iter()
            .map(|change| BreakingFinding {
                change: change.clone(),
                severity: BreakingSeverity::Info,
            })
            .collect();
        classify_findings_by_model(&findings)[&model.target.full_name()]
    }

    #[test]
    fn an_added_key_the_columns_do_not_show_is_an_added_column() {
        let m = base_model();
        let key = keys_of(&m, &[("sk", &["id"])]);
        let changes = key_findings(&m, &SurrogateKeys::new(), &key);
        assert!(
            matches!(
                changes.as_slice(),
                [BreakingChange::ColumnAdded { column, .. }] if column == "sk"
            ),
            "{changes:?}"
        );
        assert_eq!(
            capability(&m, &changes),
            PolicyCapability::SchemaChangeAdditive
        );
    }

    #[test]
    fn a_dropped_key_the_columns_do_not_show_is_a_dropped_column() {
        let m = base_model();
        let key = keys_of(&m, &[("sk", &["id"])]);
        let ir = project(vec![m.clone()]);
        let findings = diff_project_ir_with_keys(&ir, &key, &ir, &SurrogateKeys::new());
        assert!(
            matches!(
                findings.as_slice(),
                [BreakingFinding {
                    change: BreakingChange::ColumnDropped { column, .. },
                    severity: BreakingSeverity::Breaking,
                }] if column == "sk"
            ),
            "{findings:?}"
        );
        assert_eq!(
            classify_findings_by_model(&findings)[&m.target.full_name()],
            PolicyCapability::SchemaChangeBreaking
        );
    }

    /// A SQL change does not hide the dropped key.
    #[test]
    fn a_dropped_key_is_reported_beside_a_sql_change() {
        let old = base_model();
        let mut new = base_model();
        new.sql.push_str(" WHERE id > 0");
        let changes: Vec<BreakingChange> = diff_project_ir_with_keys(
            &project(vec![old.clone()]),
            &keys_of(&old, &[("sk", &["id"])]),
            &project(vec![new]),
            &SurrogateKeys::new(),
        )
        .into_iter()
        .map(|f| f.change)
        .collect();
        assert!(
            matches!(
                changes.as_slice(),
                [
                    BreakingChange::SqlBodyChanged { .. },
                    BreakingChange::ColumnDropped { .. }
                ]
            ),
            "{changes:?}"
        );
        assert_eq!(
            capability(&old, &changes),
            PolicyCapability::SchemaChangeBreaking
        );
    }

    #[test]
    fn swapped_keys_are_reordered_columns() {
        let m = base_model();
        let old = keys_of(&m, &[("a", &["id"]), ("b", &["amount"])]);
        let new = keys_of(&m, &[("b", &["amount"]), ("a", &["id"])]);
        let changes = key_findings(&m, &old, &new);
        assert!(
            matches!(
                changes.as_slice(),
                [
                    BreakingChange::ColumnReordered { .. },
                    BreakingChange::ColumnReordered { .. }
                ]
            ),
            "{changes:?}"
        );
        assert_eq!(
            capability(&m, &changes),
            PolicyCapability::SchemaChangeBreaking
        );
    }

    #[test]
    fn a_key_its_columns_already_show_stays_additive() {
        let old_model = base_model();
        let mut new_model = base_model();
        new_model
            .typed_columns
            .push(typed_col("sk", RockyType::String, true));
        let new_keys = keys_of(&new_model, &[("sk", &["id"])]);
        let findings = diff_project_ir_with_keys(
            &project(vec![old_model]),
            &SurrogateKeys::new(),
            &project(vec![new_model]),
            &new_keys,
        );
        assert!(
            matches!(
                findings.as_slice(),
                [BreakingFinding {
                    change: BreakingChange::ColumnAdded { .. },
                    ..
                }]
            ),
            "{findings:?}"
        );
    }

    #[test]
    fn an_unreadable_key_on_either_side_is_not_a_value_change() {
        let m = base_model();
        let good = keys_of(&m, &[("sk", &["id"])]);
        let bad = SurrogateKeys::from([(m.name.to_string(), Err("bad".to_string()))]);
        let mut edited = m.clone();
        edited.sql.push_str(" WHERE id > 0");
        for (old, new) in [(&bad, &good), (&good, &bad), (&bad, &bad)] {
            for head in [&m, &edited] {
                let findings = diff_project_ir_with_keys(
                    &project(vec![m.clone()]),
                    old,
                    &project(vec![head.clone()]),
                    new,
                );
                assert!(
                    findings.iter().any(|f| matches!(
                        &f.change,
                        BreakingChange::MaterializationKeyChanged { key_kind, .. }
                            if key_kind == "surrogate_key"
                    )),
                    "{findings:?}"
                );
                assert!(findings.iter().all(|f| !f.is_breaking()), "{findings:?}");
                assert_eq!(
                    classify_findings_by_model(&findings)[&m.target.full_name()],
                    PolicyCapability::SchemaChangeBreaking
                );
            }
        }
    }

    #[test]
    fn an_ephemeral_models_key_is_not_compared() {
        let mut m = base_model();
        m.materialization = MaterializationStrategy::Ephemeral;
        let old = keys_of(&m, &[("sk", &["id"])]);
        let new = keys_of(&m, &[("sk", &["amount"])]);
        assert!(key_findings(&m, &old, &new).is_empty());
    }

    #[test]
    fn model_removed_is_breaking() {
        let old = project(vec![base_model()]);
        let new = project(vec![]);
        let findings = diff_project_ir(&old, &new);
        assert_eq!(findings.len(), 1);
        assert!(findings[0].is_breaking());
        assert!(matches!(
            findings[0].change,
            BreakingChange::ModelRemoved { .. }
        ));
    }

    #[test]
    fn model_added_is_info() {
        let old = project(vec![]);
        let new = project(vec![base_model()]);
        let findings = diff_project_ir(&old, &new);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].severity, BreakingSeverity::Info);
        assert!(matches!(
            findings[0].change,
            BreakingChange::ModelAdded { .. }
        ));
    }

    #[test]
    fn column_dropped_is_breaking() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.typed_columns.pop();
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let dropped: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnDropped { .. }))
            .collect();
        assert_eq!(dropped.len(), 1);
        assert!(dropped[0].is_breaking());
    }

    #[test]
    fn column_added_nullable_is_info() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.typed_columns
            .push(typed_col("new_col", RockyType::String, true));
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let added: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnAdded { .. }))
            .collect();
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].severity, BreakingSeverity::Info);
    }

    #[test]
    fn column_added_not_null_is_warning() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.typed_columns
            .push(typed_col("required_col", RockyType::String, false));
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let added: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnAdded { .. }))
            .collect();
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].severity, BreakingSeverity::Warning);
    }

    #[test]
    fn type_widening_is_info() {
        // Int32 -> Int64 is widening.
        let mut old_m = base_model();
        old_m.typed_columns[0].data_type = RockyType::Int32;
        let mut new_m = base_model();
        new_m.typed_columns[0].data_type = RockyType::Int64;
        let old = project(vec![old_m]);
        let new = project(vec![new_m]);
        let findings = diff_project_ir(&old, &new);
        let type_changes: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnTypeChanged { .. }))
            .collect();
        assert_eq!(type_changes.len(), 1);
        assert_eq!(type_changes[0].severity, BreakingSeverity::Info);
    }

    #[test]
    fn type_narrowing_is_breaking() {
        let mut old_m = base_model();
        old_m.typed_columns[0].data_type = RockyType::Int64;
        let mut new_m = base_model();
        new_m.typed_columns[0].data_type = RockyType::Int32;
        let findings = diff_project_ir(&project(vec![old_m]), &project(vec![new_m]));
        let type_changes: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnTypeChanged { .. }))
            .collect();
        assert_eq!(type_changes.len(), 1);
        assert!(type_changes[0].is_breaking());
    }

    #[test]
    fn nullability_tightening_is_warning() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.typed_columns[1].nullable = false; // was nullable
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let nul: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnNullabilityChanged { .. }))
            .collect();
        assert_eq!(nul.len(), 1);
        assert_eq!(nul[0].severity, BreakingSeverity::Warning);
    }

    #[test]
    fn column_reorder_is_warning() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.typed_columns.swap(0, 2);
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let reorders: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnReordered { .. }))
            .collect();
        // Swapping 0 and 2 produces two reorder findings (both end columns
        // move).
        assert_eq!(reorders.len(), 2);
        for r in &reorders {
            assert_eq!(r.severity, BreakingSeverity::Warning);
        }
    }

    #[test]
    fn materialization_strategy_swap_is_breaking() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.materialization = MaterializationStrategy::Incremental {
            timestamp_column: "created_at".to_string(),
            unique_key: Vec::new(),
            lookback: None,
            filter_column: None,
        };
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let strat: Vec<_> = findings
            .iter()
            .filter(|f| {
                matches!(
                    f.change,
                    BreakingChange::MaterializationStrategyChanged { .. }
                )
            })
            .collect();
        assert_eq!(strat.len(), 1);
        assert!(strat[0].is_breaking());
    }

    #[test]
    fn merge_unique_key_change_is_breaking() {
        let mut old_m = base_model();
        old_m.materialization = MaterializationStrategy::Merge {
            unique_key: vec![Arc::from("id")],
            update_columns: ColumnSelection::All,
        };
        let mut new_m = base_model();
        new_m.materialization = MaterializationStrategy::Merge {
            unique_key: vec![Arc::from("id"), Arc::from("tenant")],
            update_columns: ColumnSelection::All,
        };
        let findings = diff_project_ir(&project(vec![old_m]), &project(vec![new_m]));
        let key_changes: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::MaterializationKeyChanged { .. }))
            .collect();
        assert_eq!(key_changes.len(), 1);
        assert!(key_changes[0].is_breaking());
    }

    #[test]
    fn target_rename_is_breaking() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.target = target("warehouse", "raw", "orders_v2");
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        // target rename surfaces as ModelRemoved + ModelAdded since models
        // are keyed by target.full_name(); explicit TargetRenamed would
        // only fire if the model's name (not target) is the key. This
        // matches user-facing semantics: a renamed target IS a new model
        // from a downstream consumer's perspective.
        let removed: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ModelRemoved { .. }))
            .collect();
        let added: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ModelAdded { .. }))
            .collect();
        assert_eq!(removed.len(), 1);
        assert_eq!(added.len(), 1);
        assert!(removed[0].is_breaking());
    }

    #[test]
    fn partition_by_change_is_breaking() {
        use rocky_ir::LakehouseOptions;
        let mut old_m = base_model();
        old_m.format_options = Some(LakehouseOptions {
            partition_by: vec!["day".to_string()],
            ..Default::default()
        });
        let mut new_m = base_model();
        new_m.format_options = Some(LakehouseOptions {
            partition_by: vec!["day".to_string(), "tenant".to_string()],
            ..Default::default()
        });
        let findings = diff_project_ir(&project(vec![old_m]), &project(vec![new_m]));
        let pb: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::PartitionByChanged { .. }))
            .collect();
        assert_eq!(pb.len(), 1);
        assert!(pb[0].is_breaking());
    }

    #[test]
    fn lakehouse_format_swap_is_breaking() {
        use rocky_ir::LakehouseFormat;
        let mut old_m = base_model();
        old_m.format = Some(LakehouseFormat::DeltaTable);
        let mut new_m = base_model();
        new_m.format = Some(LakehouseFormat::IcebergTable);
        let findings = diff_project_ir(&project(vec![old_m]), &project(vec![new_m]));
        let fmt: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::LakehouseFormatChanged { .. }))
            .collect();
        assert_eq!(fmt.len(), 1);
        assert!(fmt[0].is_breaking());
    }

    #[test]
    fn column_mask_removal_is_breaking() {
        use rocky_ir::mask::MaskStrategy;
        let mut old_m = base_model();
        old_m.column_masks = vec![ColumnMask {
            column: Arc::from("email"),
            strategy: MaskStrategy::Hash,
        }];
        let new_m = base_model();
        let findings = diff_project_ir(&project(vec![old_m]), &project(vec![new_m]));
        let mask: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::ColumnMaskChanged { .. }))
            .collect();
        assert_eq!(mask.len(), 1);
        assert!(mask[0].is_breaking());
    }

    #[test]
    fn source_change_is_breaking() {
        let mut old_m = base_model();
        old_m.source = Some(source("source", "public", "orders"));
        let mut new_m = base_model();
        new_m.source = Some(source("source", "public", "orders_v2"));
        let findings = diff_project_ir(&project(vec![old_m]), &project(vec![new_m]));
        let src: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::SourceChanged { .. }))
            .collect();
        assert_eq!(src.len(), 1);
        assert!(src[0].is_breaking());
    }

    #[test]
    fn sql_body_change_alone_is_info() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.sql = "SELECT 1".to_string();
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let sql: Vec<_> = findings
            .iter()
            .filter(|f| matches!(f.change, BreakingChange::SqlBodyChanged { .. }))
            .collect();
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0].severity, BreakingSeverity::Info);
    }

    #[test]
    fn findings_serialise_to_canonical_json() {
        let old = project(vec![base_model()]);
        let mut m = base_model();
        m.typed_columns.pop();
        let new = project(vec![m]);
        let findings = diff_project_ir(&old, &new);
        let json = serde_json::to_string(&findings).expect("findings serialise");
        assert!(json.contains("column_dropped"));
        assert!(json.contains("breaking"));
    }
}
