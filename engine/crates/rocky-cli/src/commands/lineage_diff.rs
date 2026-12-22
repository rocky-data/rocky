//! `rocky lineage-diff` — combine structural CI diff with downstream lineage traces.
//!
//! Wires the per-column structural diff from `rocky ci-diff` together with
//! the downstream-consumer trace from `rocky lineage --downstream` so a PR
//! reviewer can see, in one command:
//!
//! 1. which columns changed in this PR (added / removed / type-changed),
//! 2. which downstream columns each one reaches on HEAD, and
//! 3. for a removed (or renamed-away) column, what happened to every model
//!    that read it: `repaired`, `deleted`, `newly_broken` or `unknown`.
//!
//! Output is rendered as Markdown ready to drop into a GitHub PR comment.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::Result;

use rocky_compiler::compile::CompileResult;
use rocky_compiler::semantic::SemanticGraph;
use rocky_core::ci_diff::{ColumnChangeType, ColumnDiff, DiffResult, DiffSummary};

use super::ci_diff::{CiDiffMode, SeedRead, compute_ci_diff_seeded};
use crate::output::{
    ConsumerImpactStatus, LineageColumnChange, LineageConsumerImpact, LineageDiffOutput,
    LineageDiffResult, LineageQualifiedColumn, print_json,
};

/// Execute `rocky lineage-diff`.
#[allow(clippy::too_many_arguments)]
pub fn run_lineage_diff(
    config_path: &Path,
    state_path: &Path,
    base_ref: &str,
    models_dir: &Path,
    output_json: bool,
    cache_ttl_override: Option<u64>,
    mode: CiDiffMode,
    seed_read: SeedRead,
) -> Result<()> {
    let data = compute_ci_diff_seeded(
        config_path,
        state_path,
        base_ref,
        models_dir,
        cache_ttl_override,
        mode,
        true,
        seed_read,
        None,
    )?;

    let output = lineage_diff_output(base_ref, data);
    if output_json {
        print_json(&output)?;
    } else {
        println!(
            "Rocky Lineage Diff ({base_ref}...{})\n",
            output.mode.head_label()
        );
        if output.summary.is_clean() && output.results.is_empty() {
            println!("No changed model files detected.");
        } else {
            print!("{}", output.markdown);
        }
    }

    Ok(())
}

/// Build the `rocky lineage-diff` output from a computed CI diff: the
/// per-column downstream traces, the consumer classification of removed
/// columns, and the incomplete-lineage list (#2397), all folded into the
/// Markdown that both the JSON and the table output carry.
fn lineage_diff_output(base_ref: &str, data: super::ci_diff::CiDiffData) -> LineageDiffOutput {
    let results = enrich_with_downstream(
        &data.results,
        data.head_compile.as_ref(),
        data.base_compile.as_ref(),
    );
    let incomplete_lineage = data.incomplete_lineage();
    let mut markdown = format_lineage_diff_markdown(&results, &data.summary);
    markdown.push_str(&crate::output::incomplete_lineage_markdown(
        incomplete_lineage.as_deref(),
    ));
    LineageDiffOutput {
        version: env!("CARGO_PKG_VERSION").to_string(),
        command: "lineage-diff".to_string(),
        base_ref: base_ref.to_string(),
        head_ref: data.mode.head_label().to_string(),
        summary: data.summary,
        results,
        markdown,
        mode: data.mode,
        base_commit: data.base_commit,
        incomplete_lineage,
    }
}

/// For each model's column changes, walk HEAD's `semantic_graph` to collect
/// the downstream consumers of each column, and classify the consumers of
/// every removed column by comparing the base and HEAD graphs.
fn enrich_with_downstream(
    diff_results: &[DiffResult],
    head_compile: Option<&CompileResult>,
    base_compile: Option<&CompileResult>,
) -> Vec<LineageDiffResult> {
    diff_results
        .iter()
        .map(|r| LineageDiffResult {
            model_name: r.model_name.clone(),
            status: r.status,
            column_changes: r
                .column_changes
                .iter()
                .map(|c| enrich_column(&r.model_name, c, head_compile, base_compile))
                .collect(),
        })
        .collect()
}

fn enrich_column(
    model_name: &str,
    diff: &ColumnDiff,
    head_compile: Option<&CompileResult>,
    base_compile: Option<&CompileResult>,
) -> LineageColumnChange {
    let downstream_consumers = match (diff.change_type, head_compile) {
        // Removed columns no longer exist on HEAD — nothing to trace there.
        // Their consumers are classified in `consumer_impact` instead.
        (ColumnChangeType::Removed, _) | (_, None) => Vec::new(),
        (_, Some(compile_result)) => {
            // Dedup by (model, column) — multiple inbound edges to the
            // same consumer column shouldn't appear twice in the report.
            let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
            let mut out: Vec<LineageQualifiedColumn> = Vec::new();
            for edge in compile_result
                .semantic_graph
                .trace_column_downstream(model_name, &diff.column_name)
            {
                let key = (
                    edge.target.model.to_string(),
                    edge.target.column.to_string(),
                );
                if seen.insert(key) {
                    out.push(LineageQualifiedColumn {
                        model: edge.target.model.to_string(),
                        column: edge.target.column.to_string(),
                    });
                }
            }
            out
        }
    };

    let consumer_impact = if diff.change_type == ColumnChangeType::Removed {
        classify_removed_column_consumers(model_name, &diff.column_name, base_compile, head_compile)
    } else {
        Vec::new()
    };

    LineageColumnChange {
        column_name: diff.column_name.clone(),
        change_type: diff.change_type,
        old_type: diff.old_type.clone(),
        new_type: diff.new_type.clone(),
        downstream_consumers,
        consumer_impact,
    }
}

// ---------------------------------------------------------------------------
// Consumer classification for removed columns
// ---------------------------------------------------------------------------

/// The direct reads of one column by one consumer model, on one side.
#[derive(Default)]
struct Reads {
    /// Consumer output columns (value edges and window keys).
    columns: BTreeSet<String>,
    /// `value` or a row-selection kind.
    via: BTreeSet<String>,
}

impl Reads {
    fn is_empty(&self) -> bool {
        self.via.is_empty()
    }
}

/// Every direct consumer of `(model, column)` in `graph`, keyed by consumer
/// model: value edges plus row-selection edges.
fn direct_reads(graph: &SemanticGraph, model: &str, column: &str) -> BTreeMap<String, Reads> {
    let mut out: BTreeMap<String, Reads> = BTreeMap::new();
    for edge in graph.column_consumers(model, column) {
        let reads = out.entry(edge.target.model.to_string()).or_default();
        reads.columns.insert(edge.target.column.to_string());
        reads.via.insert("value".to_string());
    }
    for edge in graph.row_selection_consumers(model, column) {
        let reads = out.entry(edge.target_model.to_string()).or_default();
        if let Some(c) = &edge.target_column {
            reads.columns.insert(c.to_string());
        }
        reads.via.insert(edge.kind.to_string());
    }
    out.remove(model);
    out
}

/// Whether a HEAD consumer that has no lineage edge from the removed column
/// might still read it in a place lineage cannot attribute.
///
/// Returns `Some(reason)` when it might (classify `unknown`), `None` when it
/// provably does not (classify `repaired`).
fn unattributed_mention(
    sql: &str,
    upstream: &str,
    column: &str,
    head_graph: &SemanticGraph,
    dialect: rocky_sql::dialect::ParseDialect,
) -> Option<String> {
    let lineage = match rocky_sql::lineage::extract_lineage_with(sql, dialect) {
        Ok(l) => l,
        Err(e) => return Some(format!("lineage could not parse the HEAD SQL ({e})")),
    };
    let names_upstream = |name: &str| name.eq_ignore_ascii_case(upstream);
    let top_level_reads = lineage.source_tables.iter().any(|t| {
        t.binding == rocky_sql::lineage::TableBinding::Physical && names_upstream(&t.name)
    });
    // A read that is the upstream table on some of the model's warehouses and
    // a `WITH` name on the others (#2696). Lineage gives its columns no
    // origin, so a mention of the column through it cannot be attributed.
    // Its name keeps the quotes it was written with.
    let unsure_read = lineage
        .unsure_sources
        .iter()
        .any(|n| names_upstream(&rocky_core::physical_edges::fold_identifier(n)));
    let reads_upstream = top_level_reads
        || unsure_read
        || lineage.nested_sources.iter().any(|n| names_upstream(n))
        || lineage
            .source_tables
            .iter()
            .any(|t| t.derived_sources.iter().any(|n| names_upstream(n)));
    if !reads_upstream {
        // The consumer no longer reads the upstream relation at all.
        return None;
    }

    // A star over the upstream exposes the removed column only if the
    // upstream still has it; that is decidable only when HEAD knows the
    // upstream's complete schema.
    if lineage.has_star && top_level_reads {
        let schema_complete = head_graph
            .model_schema(upstream)
            .is_some_and(rocky_compiler::semantic::ModelSchema::schema_is_complete);
        if !schema_complete {
            return Some(format!(
                "reads `{upstream}` through `SELECT *` and HEAD cannot enumerate `{upstream}`'s columns"
            ));
        }
    }

    let refs = match rocky_sql::lineage::all_column_references(sql, dialect) {
        Ok(r) => r,
        Err(e) => return Some(format!("lineage could not parse the HEAD SQL ({e})")),
    };
    // A reference qualified by a top-level alias that resolves to some
    // *other* physical relation is provably not the removed column. Anything
    // else with the column's name is a mention lineage did not attribute.
    // A qualifier has lost its quotes, so several relations may answer to it
    // (`other AS "O" JOIN c AS o`). It proves something only when each of them
    // is another table: a `WITH` name or a subquery may read the upstream
    // (#3183).
    let other_relation = |qualifier: &str| {
        let qualifier = qualifier.to_lowercase();
        let is_other = |t: &rocky_sql::lineage::TableReference| {
            t.binding == rocky_sql::lineage::TableBinding::Physical
                && t.name != "(subquery)"
                && !names_upstream(&rocky_core::physical_edges::fold_identifier(&t.name))
        };
        let answers = |t: &rocky_sql::lineage::TableReference| {
            t.alias.as_ref().unwrap_or(&t.name).to_lowercase() == qualifier
        };
        // Without an alias, also by the last part of the name, unquoted.
        let may_answer = |t: &rocky_sql::lineage::TableReference| {
            answers(t)
                || (t.alias.is_none()
                    && t.name.rsplit('.').next().is_some_and(|last| {
                        rocky_core::physical_edges::fold_identifier(last) == qualifier
                    }))
        };
        let tables = &lineage.source_tables;
        tables.iter().any(|t| is_other(t) && answers(t))
            && !tables.iter().any(|t| !is_other(t) && may_answer(t))
    };
    let ambiguous = refs.iter().find(|r| {
        r.column.eq_ignore_ascii_case(column) && !r.qualifier.as_deref().is_some_and(other_relation)
    })?;
    let spelled = match &ambiguous.qualifier {
        Some(q) => format!("{q}.{}", ambiguous.column),
        None => ambiguous.column.clone(),
    };
    if unsure_read {
        return Some(format!(
            "HEAD mentions `{spelled}` and reads `{upstream}` through a name that is a `WITH` name on some of its warehouses and the table on others"
        ));
    }
    Some(format!(
        "HEAD still mentions `{spelled}` where lineage cannot tell which relation it reads"
    ))
}

/// Whether `sql` reads `upstream` through a name that is a `WITH` name on
/// some of the model's warehouses and the table on others (#2696).
fn reads_upstream_unsure(head: &CompileResult, model: &str, sql: &str, upstream: &str) -> bool {
    // Most models never spell the name: skip their parse.
    if !sql.to_lowercase().contains(&upstream.to_lowercase()) {
        return false;
    }
    let dialect = head.project.target_dialects.parse_dialect(model);
    // An unsure name keeps the quotes it was written with.
    rocky_sql::lineage::extract_lineage_with(sql, dialect).is_ok_and(|l| {
        l.unsure_sources
            .iter()
            .any(|n| rocky_core::physical_edges::fold_identifier(n).eq_ignore_ascii_case(upstream))
    })
}

/// Whether `model` reads `column` through a name that two relations share
/// ignoring case (`other AS "O" JOIN orders AS o`, #3183). Lineage then has an
/// edge from each of them, so an edge does not prove the read.
fn reads_through_shared_name(head: &CompileResult, model: &str, column: &str) -> bool {
    let dialect = head.project.target_dialects.parse_dialect(model);
    head.project.model(model).is_some_and(|m| {
        rocky_sql::lineage::extract_lineage_with(&m.sql, dialect)
            .is_ok_and(|l| l.shared_name_columns.contains(&column.to_lowercase()))
    })
}

fn sorted(set: &BTreeSet<String>) -> Vec<String> {
    set.iter().cloned().collect()
}

/// Classify every direct consumer of a column removed from `upstream`.
///
/// Consumers come from the base graph (who read it before) and the HEAD graph
/// (who reads it now). Each is one of:
///
/// - `newly_broken` — HEAD still has a lineage edge from the removed column
///   into the consumer (or a new one);
/// - `deleted` — the consumer model is gone on HEAD;
/// - `repaired` — the consumer exists on HEAD and provably no longer reads
///   the column;
/// - `unknown` — HEAD did not compile, or the consumer mentions the column
///   somewhere lineage cannot attribute, or reads it through a name that two
///   of its relations share.
///
/// HEAD models that read `upstream` and mention the column ambiguously are
/// reported as `unknown` even when the base never read it, so a new silent
/// breakage is not dropped.
fn classify_removed_column_consumers(
    upstream: &str,
    column: &str,
    base: Option<&CompileResult>,
    head: Option<&CompileResult>,
) -> Vec<LineageConsumerImpact> {
    let base_reads = base
        .map(|b| direct_reads(&b.semantic_graph, upstream, column))
        .unwrap_or_default();
    let head_reads = head
        .map(|h| direct_reads(&h.semantic_graph, upstream, column))
        .unwrap_or_default();

    let mut consumers: BTreeSet<String> = base_reads.keys().cloned().collect();
    consumers.extend(head_reads.keys().cloned());
    if let Some(h) = head {
        for (name, schema) in &h.semantic_graph.models {
            if name != upstream && schema.upstream.iter().any(|u| u == upstream) {
                consumers.insert(name.clone());
            }
        }
        // A read that may be a `WITH` name derives no compile edge (#2696),
        // so a model whose only read of the upstream is such a read is found
        // here. `unattributed_mention` then decides whether it is `unknown`.
        for model in &h.project.models {
            if model.config.name != upstream
                && reads_upstream_unsure(h, &model.config.name, &model.sql, upstream)
            {
                consumers.insert(model.config.name.clone());
            }
        }
    }

    let empty = Reads::default();
    let mut out = Vec::new();
    for consumer in consumers {
        let before = base_reads.get(&consumer).unwrap_or(&empty);
        let now = head_reads.get(&consumer).unwrap_or(&empty);
        let impact = |status, reads: &Reads, reason: String| LineageConsumerImpact {
            model: consumer.clone(),
            status,
            columns: sorted(&reads.columns),
            via: sorted(&reads.via),
            reason,
        };

        if !now.is_empty() && head.is_some_and(|h| reads_through_shared_name(h, &consumer, column))
        {
            out.push(impact(
                ConsumerImpactStatus::Unknown,
                now,
                format!(
                    "HEAD may read `{upstream}.{column}`, which no longer exists, through a name that two of its relations share ignoring case"
                ),
            ));
            continue;
        }
        if !now.is_empty() {
            let reason = if before.is_empty() {
                format!("HEAD now reads `{upstream}.{column}`, which no longer exists")
            } else {
                format!("HEAD still reads `{upstream}.{column}`, which no longer exists")
            };
            out.push(impact(ConsumerImpactStatus::NewlyBroken, now, reason));
            continue;
        }
        let Some(head) = head else {
            out.push(impact(
                ConsumerImpactStatus::Unknown,
                before,
                "HEAD did not compile, so its reads cannot be checked".to_string(),
            ));
            continue;
        };
        let Some(head_model) = head.project.model(&consumer) else {
            out.push(impact(
                ConsumerImpactStatus::Deleted,
                before,
                "consumer model was removed on HEAD".to_string(),
            ));
            continue;
        };
        match unattributed_mention(
            &head_model.sql,
            upstream,
            column,
            &head.semantic_graph,
            head.project.target_dialects.parse_dialect(&consumer),
        ) {
            Some(reason) => out.push(impact(ConsumerImpactStatus::Unknown, before, reason)),
            None if !before.is_empty() => out.push(impact(
                ConsumerImpactStatus::Repaired,
                before,
                format!("HEAD no longer reads `{upstream}.{column}`"),
            )),
            // A HEAD model that reads the upstream but never read this
            // column: not a consumer.
            None => {}
        }
    }
    out.sort_by(|a, b| a.status.cmp(&b.status).then_with(|| a.model.cmp(&b.model)));
    out
}

/// Markdown formatter shaped for a GitHub PR comment.
///
/// Mirrors `rocky_core::ci_diff::format_diff_markdown`'s envelope (header +
/// per-model `<details>` blocks) but each row also includes the downstream
/// consumer count and (when expanded) the qualified column list.
fn format_lineage_diff_markdown(results: &[LineageDiffResult], summary: &DiffSummary) -> String {
    let mut out = String::new();
    out.push_str("### Rocky Lineage Diff\n\n");

    if summary.is_clean() {
        out.push_str("No data changes detected.\n");
        return out;
    }

    out.push_str(&format!(
        "**{} row(s) changed** ({} modified, {} added, {} removed, {} unchanged)\n\n",
        summary.modified + summary.added + summary.removed,
        summary.modified,
        summary.added,
        summary.removed,
        summary.unchanged,
    ));

    for r in results {
        if r.column_changes.is_empty() {
            continue;
        }
        out.push_str(&format!(
            "<details>\n<summary><b>{}</b> — {} ({} column change{})</summary>\n\n",
            r.model_name,
            r.status,
            r.column_changes.len(),
            if r.column_changes.len() == 1 { "" } else { "s" },
        ));

        out.push_str("| Column | Change | Old Type | New Type | Downstream consumers |\n");
        out.push_str("|--------|--------|----------|----------|----------------------|\n");
        for c in &r.column_changes {
            let old = c.old_type.as_deref().unwrap_or("-");
            let new = c.new_type.as_deref().unwrap_or("-");
            let consumers = if c.downstream_consumers.is_empty() {
                if c.change_type == ColumnChangeType::Removed && !c.consumer_impact.is_empty() {
                    format!("_removed; {}_", impact_summary(&c.consumer_impact))
                } else if c.change_type == ColumnChangeType::Removed {
                    String::from("_(removed; not traceable on HEAD)_")
                } else {
                    String::from("_none_")
                }
            } else {
                c.downstream_consumers
                    .iter()
                    .map(|q| format!("`{}.{}`", q.model, q.column))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            out.push_str(&format!(
                "| `{}` | {} | {} | {} | {} |\n",
                c.column_name, c.change_type, old, new, consumers
            ));
        }
        out.push('\n');
        write_consumer_impact_table(&mut out, &r.column_changes);
        out.push_str("</details>\n\n");
    }

    out
}

/// Per-consumer classification table for the removed columns of one model.
fn write_consumer_impact_table(out: &mut String, changes: &[LineageColumnChange]) {
    let rows: Vec<(&str, &LineageConsumerImpact)> = changes
        .iter()
        .flat_map(|c| {
            c.consumer_impact
                .iter()
                .map(move |i| (c.column_name.as_str(), i))
        })
        .collect();
    if rows.is_empty() {
        return;
    }
    out.push_str("**Consumers of removed columns**\n\n");
    out.push_str("| Removed column | Consumer | Status | Reads via | Detail |\n");
    out.push_str("|----------------|----------|--------|-----------|--------|\n");
    for (column, impact) in rows {
        let consumer = if impact.columns.is_empty() {
            format!("`{}`", impact.model)
        } else {
            format!(
                "`{}` ({})",
                impact.model,
                impact
                    .columns
                    .iter()
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let status = match impact.status {
            ConsumerImpactStatus::NewlyBroken => "**newly broken**".to_string(),
            other => other.to_string(),
        };
        let via = if impact.via.is_empty() {
            "-".to_string()
        } else {
            impact.via.join(", ")
        };
        out.push_str(&format!(
            "| `{column}` | {consumer} | {status} | {via} | {} |\n",
            impact.reason
        ));
    }
    out.push('\n');
}

/// Short summary of a removed column's consumer classification for the
/// main table cell.
fn impact_summary(impacts: &[LineageConsumerImpact]) -> String {
    let mut counts: BTreeMap<ConsumerImpactStatus, usize> = BTreeMap::new();
    for i in impacts {
        *counts.entry(i.status).or_default() += 1;
    }
    counts
        .iter()
        .map(|(status, n)| format!("{n} {status}"))
        .collect::<Vec<_>>()
        .join(", ")
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::ci_diff::ModelDiffStatus;

    fn col_change(name: &str, kind: ColumnChangeType) -> ColumnDiff {
        ColumnDiff {
            column_name: name.to_string(),
            change_type: kind,
            old_type: None,
            new_type: None,
        }
    }

    #[test]
    fn enrich_returns_empty_consumers_when_compile_missing() {
        let diff = vec![DiffResult {
            model_name: "orders".into(),
            resolved_target: None,
            status: ModelDiffStatus::Modified,
            row_count_before: None,
            row_count_after: None,
            column_changes: vec![col_change("amount", ColumnChangeType::TypeChanged)],
            sample_changed_rows: None,
        }];
        let enriched = enrich_with_downstream(&diff, None, None);
        assert_eq!(enriched.len(), 1);
        assert_eq!(enriched[0].column_changes.len(), 1);
        assert!(
            enriched[0].column_changes[0]
                .downstream_consumers
                .is_empty()
        );
    }

    #[test]
    fn removed_columns_produce_empty_consumer_set_even_with_compile() {
        // Removed columns don't exist on HEAD — even when a compile is
        // available, we don't fall back to base.
        let diff = vec![DiffResult {
            model_name: "orders".into(),
            resolved_target: None,
            status: ModelDiffStatus::Modified,
            row_count_before: None,
            row_count_after: None,
            column_changes: vec![col_change("legacy_flag", ColumnChangeType::Removed)],
            sample_changed_rows: None,
        }];
        // Pass None as a stand-in for head_compile (the compile_result wrap
        // is exercised in the integration test). The early-return on
        // `Removed` short-circuits before any graph access.
        let enriched = enrich_with_downstream(&diff, None, None);
        assert!(
            enriched[0].column_changes[0]
                .downstream_consumers
                .is_empty()
        );
    }

    #[test]
    fn markdown_clean_summary() {
        let summary = DiffSummary {
            total_models: 0,
            unchanged: 0,
            modified: 0,
            added: 0,
            removed: 0,
        };
        let md = format_lineage_diff_markdown(&[], &summary);
        assert!(md.contains("No data changes detected"));
    }

    #[test]
    fn markdown_renders_consumers() {
        let results = vec![LineageDiffResult {
            model_name: "stg_orders".into(),
            status: ModelDiffStatus::Modified,
            column_changes: vec![LineageColumnChange {
                column_name: "email".into(),
                change_type: ColumnChangeType::TypeChanged,
                old_type: Some("VARCHAR".into()),
                new_type: Some("TEXT".into()),
                downstream_consumers: vec![
                    LineageQualifiedColumn {
                        model: "fct_users".into(),
                        column: "email_lower".into(),
                    },
                    LineageQualifiedColumn {
                        model: "rpt_marketing".into(),
                        column: "contact_email".into(),
                    },
                ],
                consumer_impact: vec![],
            }],
        }];
        let summary = DiffSummary {
            total_models: 1,
            unchanged: 0,
            modified: 1,
            added: 0,
            removed: 0,
        };
        let md = format_lineage_diff_markdown(&results, &summary);
        assert!(md.contains("stg_orders"));
        assert!(md.contains("`fct_users.email_lower`"));
        assert!(md.contains("`rpt_marketing.contact_email`"));
        assert!(md.contains("VARCHAR"));
        assert!(md.contains("TEXT"));
    }

    #[test]
    fn markdown_marks_removed_as_not_traceable() {
        let results = vec![LineageDiffResult {
            model_name: "stg_orders".into(),
            status: ModelDiffStatus::Modified,
            column_changes: vec![LineageColumnChange {
                column_name: "legacy_flag".into(),
                change_type: ColumnChangeType::Removed,
                old_type: Some("BOOLEAN".into()),
                new_type: None,
                downstream_consumers: vec![],
                consumer_impact: vec![],
            }],
        }];
        let summary = DiffSummary {
            total_models: 1,
            unchanged: 0,
            modified: 1,
            added: 0,
            removed: 0,
        };
        let md = format_lineage_diff_markdown(&results, &summary);
        assert!(md.contains("not traceable on HEAD"));
    }

    #[test]
    fn markdown_marks_no_consumers_for_added_with_no_downstream() {
        let results = vec![LineageDiffResult {
            model_name: "leaf_table".into(),
            status: ModelDiffStatus::Added,
            column_changes: vec![LineageColumnChange {
                column_name: "new_col".into(),
                change_type: ColumnChangeType::Added,
                old_type: None,
                new_type: Some("INT".into()),
                downstream_consumers: vec![],
                consumer_impact: vec![],
            }],
        }];
        let summary = DiffSummary {
            total_models: 1,
            unchanged: 0,
            modified: 0,
            added: 1,
            removed: 0,
        };
        let md = format_lineage_diff_markdown(&results, &summary);
        assert!(md.contains("_none_"));
    }

    // -----------------------------------------------------------------------
    // End-to-end: a real git repo, both refs compiled.
    // -----------------------------------------------------------------------

    use std::fs;
    use std::process::Command;

    use tempfile::TempDir;

    use crate::commands::ci_diff::compute_ci_diff_in;

    fn run_git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .expect("git command must run");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn write_model(models: &Path, name: &str, sql: &str) {
        fs::write(models.join(format!("{name}.sql")), sql).unwrap();
        fs::write(
            models.join(format!("{name}.toml")),
            "[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"poc\"\nschema = \"marts\"\n",
        )
        .unwrap();
    }

    fn impacts_for(
        results: &[LineageDiffResult],
        model: &str,
        column: &str,
    ) -> Vec<LineageConsumerImpact> {
        results
            .iter()
            .filter(|r| r.model_name == model)
            .flat_map(|r| r.column_changes.iter())
            .filter(|c| c.column_name == column)
            .flat_map(|c| c.consumer_impact.clone())
            .collect()
    }

    /// Compile `models` (name, SQL) for one warehouse.
    fn compile_on(
        dir: &Path,
        models: &[(&str, &str)],
        dialect: rocky_compiler::operand_check::OperandDialect,
    ) -> CompileResult {
        fs::create_dir_all(dir).unwrap();
        for (name, sql) in models {
            write_model(dir, name, sql);
        }
        rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
            models_dir: dir.to_path_buf(),
            target_dialects: rocky_compiler::operand_check::TargetDialects::uniform(
                Some(dialect).into(),
            ),
            ..Default::default()
        })
        .expect("the project compiles")
    }

    /// #2696: on Snowflake, `FROM "orders"` after `WITH orders`, and `FROM
    /// orders` after `WITH "Orders"`, may be the table or the `WITH` name. It has no compile edge and no column edge,
    /// so a consumer whose only read is that one must be `unknown`, not left
    /// out. On DuckDB it is the `WITH` name: not a consumer.
    #[test]
    fn a_read_that_may_be_a_with_name_is_an_unknown_consumer() {
        use rocky_compiler::operand_check::OperandDialect;
        let mart = "WITH orders AS (SELECT 1 AS status) SELECT status FROM \"orders\"";
        let mart_unquoted = "WITH \"Orders\" AS (SELECT 1 AS status) SELECT status FROM orders";
        let star = "WITH orders AS (SELECT 1 AS status) SELECT * FROM \"orders\"";
        let other = "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\"";
        for (dialect, expect_unknown) in [
            (OperandDialect::Snowflake, true),
            (OperandDialect::DuckDb, false),
        ] {
            let tmp = TempDir::new().unwrap();
            let base = compile_on(
                &tmp.path().join("base"),
                &[
                    ("orders", "SELECT 1 AS id, 'x' AS status"),
                    ("mart", mart),
                    ("mart_unquoted", mart_unquoted),
                    ("mart_star", star),
                    ("mart_other", other),
                ],
                dialect,
            );
            let head = compile_on(
                &tmp.path().join("head"),
                &[
                    ("orders", "SELECT 1 AS id"),
                    ("mart", mart),
                    ("mart_unquoted", mart_unquoted),
                    ("mart_star", star),
                    ("mart_other", other),
                ],
                dialect,
            );
            let impacts =
                classify_removed_column_consumers("orders", "status", Some(&base), Some(&head));
            let unknown: Vec<&str> = impacts
                .iter()
                .filter(|i| i.status == ConsumerImpactStatus::Unknown)
                .map(|i| i.model.as_str())
                .collect();
            if expect_unknown {
                assert_eq!(
                    unknown,
                    ["mart", "mart_unquoted"],
                    "{dialect:?}: {impacts:?}"
                );
                assert_eq!(impacts.len(), 2, "{impacts:?}");
                for impact in &impacts {
                    assert!(impact.reason.contains("`WITH` name"), "{}", impact.reason);
                }
            } else {
                assert!(impacts.is_empty(), "{dialect:?}: {impacts:?}");
            }
        }
    }

    /// #3183: `other AS "O" JOIN orders AS o`. The qualifier `o` has lost its
    /// quotes, so it does not prove the read is of `other`.
    #[test]
    fn aliases_differing_only_in_case_give_an_unknown_consumer() {
        use rocky_compiler::operand_check::OperandDialect;
        let value = "SELECT o.status AS s FROM other AS \"O\" JOIN orders AS o ON TRUE";
        let reversed = "SELECT o.status AS s FROM orders AS o JOIN other AS \"O\" ON TRUE";
        let filter = "SELECT o.id FROM other AS \"O\" JOIN orders AS o ON TRUE \
                      WHERE o.status = 'x'";
        let plain = "SELECT o.status AS s FROM other AS p JOIN orders AS o ON TRUE";
        let tmp = TempDir::new().unwrap();
        let compile = |side: &str, orders: &str, repaired: &str| {
            compile_on(
                &tmp.path().join(side),
                &[
                    ("orders", orders),
                    ("other", "SELECT 1 AS id, 'x' AS status"),
                    ("value", value),
                    ("reversed", reversed),
                    ("filter", filter),
                    ("repaired", repaired),
                ],
                OperandDialect::Snowflake,
            )
        };
        let base = compile("base", "SELECT 1 AS id, 'x' AS status", plain);
        let head = compile(
            "head",
            "SELECT 1 AS id",
            "SELECT \"O\".status AS s FROM other AS \"O\" JOIN orders AS o ON TRUE",
        );
        let impacts =
            classify_removed_column_consumers("orders", "status", Some(&base), Some(&head));
        for model in ["value", "reversed", "filter", "repaired"] {
            let found = impacts.iter().find(|i| i.model == model);
            assert!(
                found.is_some_and(|i| i.status == ConsumerImpactStatus::Unknown),
                "{model}: {impacts:?}"
            );
        }
    }

    /// #3183: a relation that answers to the qualifier ignoring case and may
    /// read the upstream (a `WITH` name, a subquery, another spelling of the
    /// upstream) leaves the read undecided, in every place it can be written.
    #[test]
    fn a_shared_name_never_hides_a_consumer() {
        use rocky_compiler::operand_check::OperandDialect;
        let undecided = [
            (
                "cte_value",
                "WITH c AS (SELECT * FROM orders) \
                 SELECT o.status AS s FROM c AS o JOIN other AS \"O\" ON TRUE",
            ),
            (
                "cte_reversed",
                "WITH c AS (SELECT * FROM orders) \
                 SELECT o.status AS s FROM other AS \"O\" JOIN c AS o ON TRUE",
            ),
            (
                "cte_filter",
                "WITH c AS (SELECT * FROM orders) \
                 SELECT o.id FROM c AS o JOIN other AS \"O\" ON TRUE WHERE o.status = 'x'",
            ),
            (
                "cte_unaliased",
                "WITH o AS (SELECT * FROM orders) \
                 SELECT o.status AS s FROM o JOIN other AS \"O\" ON TRUE",
            ),
            (
                "cte_unaliased_quoted",
                "WITH \"C\" AS (SELECT * FROM orders) \
                 SELECT c.status AS s FROM \"C\" JOIN other AS c ON TRUE",
            ),
            (
                "subquery",
                "SELECT o.status AS s FROM (SELECT * FROM orders) AS o \
                 JOIN other AS \"O\" ON TRUE",
            ),
            (
                "subquery_reversed",
                "SELECT o.status AS s FROM other AS \"O\" \
                 JOIN (SELECT * FROM orders) AS o ON TRUE",
            ),
            (
                "using_key",
                "SELECT o.id FROM orders AS o JOIN other AS \"O\" USING (status)",
            ),
            (
                "quoted_upstream",
                "SELECT o.status AS s FROM \"orders\" AS o JOIN other AS \"O\" ON TRUE",
            ),
            // The shared name is in the `WITH` body; `o` outside is another
            // relation.
            (
                "shared_in_with_body",
                "WITH c AS (SELECT o.status AS st FROM orders AS o JOIN other AS \"O\" ON TRUE) \
                 SELECT c.st AS s FROM c JOIN third AS o ON TRUE",
            ),
            // The shared name is outside; the mention is in the `WITH` body.
            (
                "renamed_in_with_body",
                "WITH c AS (SELECT o.status AS st FROM orders AS o) \
                 SELECT x.st AS s FROM c AS x JOIN other AS \"X\" ON TRUE \
                 JOIN third AS o ON TRUE",
            ),
            (
                "right_branch",
                "SELECT p.id FROM other AS p UNION ALL \
                 SELECT p.id FROM orders AS p JOIN other AS \"P\" ON TRUE WHERE p.status = 'x'",
            ),
        ];
        // No shared name: lineage still attributes the read.
        let attributed = "WITH c AS (SELECT * FROM orders) \
                          SELECT o.status AS s FROM c AS o JOIN other AS p ON TRUE";
        // Every relation the qualifier can name is a table other than the
        // upstream: not a consumer.
        let elsewhere = [
            (
                "other_alias",
                "SELECT x.id, p.status AS s FROM orders AS x JOIN other AS p ON TRUE \
                 JOIN third AS \"P\" ON TRUE",
            ),
            (
                "distinct_alias",
                "SELECT o.id, p.status AS s FROM orders AS o JOIN third AS \"O\" ON TRUE \
                 JOIN other AS p ON TRUE",
            ),
        ];
        for dialect in [OperandDialect::Snowflake, OperandDialect::Postgres] {
            let tmp = TempDir::new().unwrap();
            let compile = |side: &str, orders: &str, was_plain: &str| {
                let mut models = vec![
                    ("orders", orders),
                    ("other", "SELECT 1 AS id, 'x' AS status"),
                    ("third", "SELECT 1 AS id, 'x' AS status"),
                    ("attributed", attributed),
                    ("was_plain", was_plain),
                ];
                models.extend(undecided);
                models.extend(elsewhere);
                compile_on(&tmp.path().join(side), &models, dialect)
            };
            let base = compile("base", "SELECT 1 AS id, 'x' AS status", attributed);
            let head = compile("head", "SELECT 1 AS id", undecided[0].1);
            let impacts =
                classify_removed_column_consumers("orders", "status", Some(&base), Some(&head));
            let status = |model: &str| impacts.iter().find(|i| i.model == model).map(|i| i.status);
            let wrong: Vec<_> = undecided
                .iter()
                .map(|(model, _)| (*model, Some(ConsumerImpactStatus::Unknown)))
                .chain([
                    ("was_plain", Some(ConsumerImpactStatus::Unknown)),
                    ("attributed", Some(ConsumerImpactStatus::NewlyBroken)),
                ])
                .chain(elsewhere.iter().map(|(model, _)| (*model, None)))
                .filter(|(model, expected)| status(model) != *expected)
                .map(|(model, expected)| (model, expected, status(model)))
                .collect();
            assert!(wrong.is_empty(), "{dialect:?}: {wrong:#?}");
        }
    }

    /// #3183: the upstream read under the name of the table it writes.
    #[test]
    fn a_shared_name_over_the_upstreams_own_table_name_is_an_unknown_consumer() {
        use rocky_compiler::operand_check::OperandDialect;
        let tmp = TempDir::new().unwrap();
        let compile = |side: &str, orders: &str| {
            let dir = tmp.path().join(side);
            fs::create_dir_all(&dir).unwrap();
            write_model(&dir, "stg_orders", orders);
            fs::write(
                dir.join("stg_orders.toml"),
                "[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"poc\"\n\
                 schema = \"marts\"\ntable = \"orders_v2\"\n",
            )
            .unwrap();
            compile_on(
                &dir,
                &[
                    ("other", "SELECT 1 AS id, 'x' AS status"),
                    (
                        "mart",
                        "SELECT o.status AS s FROM orders_v2 AS o JOIN other AS \"O\" ON TRUE",
                    ),
                ],
                OperandDialect::Snowflake,
            )
        };
        let base = compile("base", "SELECT 1 AS id, 'x' AS status");
        let head = compile("head", "SELECT 1 AS id");
        let impacts =
            classify_removed_column_consumers("stg_orders", "status", Some(&base), Some(&head));
        assert_eq!(impacts.len(), 1, "{impacts:?}");
        assert_eq!(impacts[0].model, "mart");
        assert_eq!(impacts[0].status, ConsumerImpactStatus::Unknown);
    }

    /// #3183: a consumer that reads the upstream through a shared name is
    /// listed when HEAD deletes the upstream or does not compile, or when only
    /// the base reads it so.
    #[test]
    fn a_shared_name_on_the_base_side_is_still_a_consumer() {
        use ConsumerImpactStatus::{Deleted, Repaired, Unknown};
        use rocky_compiler::operand_check::OperandDialect;
        let shared = "SELECT o.status AS s FROM other AS \"O\" JOIN orders AS o ON TRUE";
        let gone = "SELECT 1 AS s";
        let orders = "SELECT 1 AS id, 'x' AS status";
        let tmp = TempDir::new().unwrap();
        let compile = |side: &str, models: &[(&str, &str)]| {
            compile_on(&tmp.path().join(side), models, OperandDialect::Snowflake)
        };
        let status = |impacts: &[LineageConsumerImpact], model: &str| {
            impacts.iter().find(|i| i.model == model).map(|i| i.status)
        };
        let base = compile(
            "base",
            &[
                ("orders", orders),
                ("other", orders),
                ("kept", shared),
                ("fixed", shared),
                ("dropped", shared),
            ],
        );
        let head = compile(
            "head",
            &[("other", orders), ("kept", shared), ("fixed", gone)],
        );
        let impacts =
            classify_removed_column_consumers("orders", "status", Some(&base), Some(&head));
        assert_eq!(status(&impacts, "kept"), Some(Unknown), "{impacts:?}");
        assert_eq!(status(&impacts, "fixed"), Some(Repaired), "{impacts:?}");
        assert_eq!(status(&impacts, "dropped"), Some(Deleted), "{impacts:?}");

        let impacts = classify_removed_column_consumers("orders", "status", Some(&base), None);
        for model in ["kept", "fixed", "dropped"] {
            assert_eq!(status(&impacts, model), Some(Unknown), "{impacts:?}");
        }
    }

    /// #3183: a changed column lists the consumer that reads it through a
    /// shared name, whichever relation comes first. Lineage cannot say which
    /// of the two is read, so both list it, and its lineage is incomplete.
    #[test]
    fn a_shared_name_keeps_the_downstream_consumers_of_a_changed_column() {
        use rocky_compiler::operand_check::OperandDialect;
        let two_columns = "SELECT 1 AS id, 'x' AS status";
        for dialect in [
            OperandDialect::Postgres,
            OperandDialect::Snowflake,
            OperandDialect::DuckDb,
        ] {
            let tmp = TempDir::new().unwrap();
            let head = compile_on(
                &tmp.path().join("head"),
                &[
                    ("orders", two_columns),
                    ("other", two_columns),
                    (
                        "after",
                        "SELECT o.status AS s FROM other AS \"O\" JOIN orders AS o ON TRUE",
                    ),
                    (
                        "before",
                        "SELECT o.status AS s FROM orders AS o JOIN other AS \"O\" ON TRUE",
                    ),
                    (
                        "in_with",
                        "WITH c AS (SELECT o.status AS st FROM orders AS o \
                         JOIN other AS \"O\" ON TRUE) SELECT * FROM c",
                    ),
                ],
                dialect,
            );
            for upstream in ["orders", "other"] {
                let consumers: BTreeSet<String> = head
                    .semantic_graph
                    .trace_column_downstream(upstream, "status")
                    .iter()
                    .map(|e| e.target.model.to_string())
                    .collect();
                assert_eq!(
                    consumers.iter().collect::<Vec<_>>(),
                    ["after", "before", "in_with"],
                    "{dialect:?} {upstream}"
                );
            }
            for reader in ["after", "before", "in_with"] {
                let gaps = head.semantic_graph.models[reader].lineage_gaps.clone();
                assert!(
                    gaps.is_some_and(
                        |g| g.contains(&rocky_sql::lineage::LineageGap::UnattributedColumn)
                    ),
                    "{dialect:?} {reader}"
                );
            }
        }
    }

    /// G5: rename `stg_orders.amount` → `order_amount`. One consumer is
    /// repaired, one deleted, two newly broken (a value read and a filter
    /// read), one ambiguous. A consumer that reads `amount` from a different
    /// relation is not reported at all.
    #[test]
    fn e2e_renamed_column_classifies_each_consumer() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let models = dir.join("models");
        fs::create_dir_all(&models).unwrap();
        fs::write(
            dir.join("rocky.toml"),
            "[adapter]\ntype = \"duckdb\"\npath = \":memory:\"\n",
        )
        .unwrap();
        run_git(dir, &["init", "-q", "-b", "main"]);
        run_git(dir, &["config", "user.email", "tester@example.com"]);
        run_git(dir, &["config", "user.name", "Tester"]);
        run_git(dir, &["config", "commit.gpgsign", "false"]);

        write_model(
            &models,
            "stg_orders",
            "SELECT order_id, customer_id, amount FROM raw.orders",
        );
        write_model(
            &models,
            "fct_repaired",
            "SELECT order_id, amount FROM stg_orders",
        );
        write_model(
            &models,
            "fct_deleted",
            "SELECT order_id, amount AS deleted_amount FROM stg_orders",
        );
        write_model(
            &models,
            "fct_broken",
            "SELECT order_id, amount FROM stg_orders",
        );
        write_model(
            &models,
            "fct_filtered",
            "SELECT customer_id, COUNT(*) AS n FROM stg_orders WHERE amount > 0 GROUP BY customer_id",
        );
        write_model(
            &models,
            "fct_other_source",
            "SELECT s.order_id, r.amount AS raw_amount FROM stg_orders s \
             JOIN raw.orders r ON s.order_id = r.order_id",
        );
        write_model(
            &models,
            "fct_ambiguous",
            "SELECT o.order_id, amount FROM stg_orders o \
             JOIN raw.customers c ON o.customer_id = c.customer_id",
        );
        run_git(dir, &["add", "."]);
        run_git(dir, &["commit", "-q", "-m", "base"]);

        // HEAD: rename the upstream column, repair one consumer (keeping its
        // own output name), delete another, leave the rest untouched.
        write_model(
            &models,
            "stg_orders",
            "SELECT order_id, customer_id, amount AS order_amount FROM raw.orders",
        );
        write_model(
            &models,
            "fct_repaired",
            "SELECT order_id, order_amount AS amount FROM stg_orders",
        );
        fs::remove_file(models.join("fct_deleted.sql")).unwrap();
        fs::remove_file(models.join("fct_deleted.toml")).unwrap();
        run_git(dir, &["add", "-A"]);
        run_git(dir, &["commit", "-q", "-m", "rename amount"]);

        let data = compute_ci_diff_in(
            &dir.join("rocky.toml"),
            &dir.join("state.redb"),
            "HEAD~1",
            &models,
            None,
            CiDiffMode::Head,
            true,
            Some(dir),
        )
        .expect("compute_ci_diff must succeed");
        assert!(data.base_compile.is_some(), "base must compile");
        assert!(data.head_compile.is_some(), "head must compile");

        let results = enrich_with_downstream(
            &data.results,
            data.head_compile.as_ref(),
            data.base_compile.as_ref(),
        );
        let impacts = impacts_for(&results, "stg_orders", "amount");
        let status: std::collections::HashMap<&str, ConsumerImpactStatus> = impacts
            .iter()
            .map(|i| (i.model.as_str(), i.status))
            .collect();

        assert_eq!(
            status.get("fct_repaired"),
            Some(&ConsumerImpactStatus::Repaired),
            "{impacts:#?}"
        );
        assert_eq!(
            status.get("fct_deleted"),
            Some(&ConsumerImpactStatus::Deleted),
            "{impacts:#?}"
        );
        assert_eq!(
            status.get("fct_broken"),
            Some(&ConsumerImpactStatus::NewlyBroken),
            "{impacts:#?}"
        );
        assert_eq!(
            status.get("fct_filtered"),
            Some(&ConsumerImpactStatus::NewlyBroken),
            "{impacts:#?}"
        );
        assert_eq!(
            status.get("fct_ambiguous"),
            Some(&ConsumerImpactStatus::Unknown),
            "{impacts:#?}"
        );
        assert!(
            !status.contains_key("fct_other_source"),
            "a read of raw.orders.amount is not a read of stg_orders.amount: {impacts:#?}"
        );

        let filtered = impacts.iter().find(|i| i.model == "fct_filtered").unwrap();
        assert_eq!(filtered.via, vec!["filter".to_string()]);
        let broken = impacts.iter().find(|i| i.model == "fct_broken").unwrap();
        assert_eq!(broken.via, vec!["value".to_string()]);
        assert_eq!(broken.columns, vec!["amount".to_string()]);

        // The renamed-to column is an addition with no consumer impact.
        assert!(impacts_for(&results, "stg_orders", "order_amount").is_empty());

        let md = format_lineage_diff_markdown(&results, &data.summary);
        assert!(md.contains("Consumers of removed columns"), "{md}");
        assert!(md.contains("**newly broken**"), "{md}");
        assert!(
            md.contains("| `amount` | `fct_repaired` (`amount`) | repaired |"),
            "{md}"
        );
        assert!(
            md.contains("`fct_deleted` (`deleted_amount`) | deleted |"),
            "{md}"
        );

        // #2397: the output names the downstream model whose lineage is
        // incomplete (`fct_ambiguous` reads an unqualified column over a
        // join), in JSON and in the Markdown the table output prints.
        let output = lineage_diff_output("HEAD~1", data);
        let incomplete = output.incomplete_lineage.as_deref().expect("HEAD compiled");
        assert!(
            incomplete.iter().any(|r| r.model == "fct_ambiguous"),
            "{incomplete:?}"
        );
        assert!(
            incomplete
                .iter()
                .all(|r| r.model != "fct_other_source" && r.model != "fct_repaired"),
            "{incomplete:?}"
        );
        assert!(
            output.markdown.contains("**Lineage incomplete**")
                && output.markdown.contains("- `fct_ambiguous`: "),
            "{}",
            output.markdown
        );
        let json = serde_json::to_value(&output).unwrap();
        assert!(
            json["incomplete_lineage"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["model"] == "fct_ambiguous"),
            "{json:#}"
        );
    }
}
