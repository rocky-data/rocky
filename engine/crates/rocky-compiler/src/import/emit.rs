//! Emit a runnable Rocky repo from a dbt project import result.
//!
//! Wraps [`super::dbt::ImportResult`] (the per-model translation output) and
//! [`super::dbt_profiles::ProfileResolution`] (the adapter mapping) into a
//! self-contained directory layout:
//!
//! ```text
//! <out>/
//! ├── rocky.toml
//! ├── models/
//! │   ├── _defaults.toml
//! │   ├── <name>.sql
//! │   └── <name>.toml
//! ├── consumers/              # one file per dbt exposure
//! │   └── <name>.toml
//! ├── seeds/
//! └── MIGRATION-NOTES.md
//! ```
//!
//! Macros, `dbt_packages/`, and singular tests are skipped by design — Rocky
//! has no Jinja runtime — and surface under "Known limitations" in
//! `MIGRATION-NOTES.md`. Canonical generic tests on models translate to
//! `[[tests]]` blocks. The goal is a `rocky compile`-clean repo, not a
//! line-for-line dbt clone.

use std::path::{Path, PathBuf};

use rocky_core::models::{ModelConfig, StrategyConfig};
use rocky_core::tests::{CompositeKind, TestDecl, TestSeverity, TestType};
use rocky_core::unit_test::UnitTestDef;
use serde::Serialize;

use super::dbt::{ImportResult, ImportedModel};
use super::dbt_profiles::ProfileResolution;

/// Outcome of emitting a Rocky repo on disk.
#[derive(Debug, Clone)]
pub struct EmissionResult {
    /// Resolved output directory (absolute or as supplied by the caller).
    pub out_dir: PathBuf,
    /// Number of dbt models successfully translated and written to disk.
    pub models_translated: usize,
    /// Number of dbt model files seen but not translated (failed entries).
    pub models_skipped: usize,
    /// Number of files copied from `<dbt_project>/seeds/` into `<out>/seeds/`.
    pub seeds_copied: usize,
    /// Number of `consumers/<name>.toml` files written, one per dbt exposure.
    pub consumers_written: usize,
    /// Path to the generated `MIGRATION-NOTES.md`.
    pub migration_notes_path: PathBuf,
    /// Path to the generated `rocky.toml`.
    pub rocky_toml_path: PathBuf,
    /// Models whose `materialized` fell through to the importer's catch-all
    /// (`full_refresh + TODO`). Surfaced in MIGRATION-NOTES.
    pub unknown_materializations: Vec<String>,
}

/// What the caller wants the importer to do when `out_dir` already exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverwritePolicy {
    /// Refuse if `out_dir` exists and is non-empty.
    Reject,
    /// Remove existing contents of `out_dir` before writing.
    ReplaceContents,
}

/// Inputs gathered before emission.
pub struct EmitInputs<'a> {
    pub dbt_project_dir: &'a Path,
    pub out_dir: &'a Path,
    pub overwrite: OverwritePolicy,
    pub profile: &'a ProfileResolution,
    pub default_catalog: &'a str,
    pub default_schema: &'a str,
    pub import: &'a ImportResult,
    /// Adapter override applied via `--target-adapter`, if any. Drives
    /// MIGRATION-NOTES wording.
    pub adapter_override_label: Option<String>,
}

/// Emit a runnable Rocky repo from the importer's result.
pub fn emit_repo(inputs: &EmitInputs<'_>) -> Result<EmissionResult, String> {
    prepare_out_dir(inputs.out_dir, inputs.overwrite)?;

    let models_dir = inputs.out_dir.join("models");
    std::fs::create_dir_all(&models_dir)
        .map_err(|e| format!("failed to create {}: {e}", models_dir.display()))?;

    let mut unknown_materializations: Vec<String> = Vec::new();
    let mut translated = 0usize;

    for model in &inputs.import.imported {
        let model = clone_model(model);
        // Strategy classification — dbt's `materialized` keys we don't map
        // 1:1 (e.g. `materialized_view`, `dynamic_table`, `seed`) all
        // arrive here as `FullRefresh`. We can detect them by walking the
        // import warnings.
        write_model_files(&model, &models_dir)?;
        translated += 1;
    }

    // Collect models whose dbt materialization had no Rocky equivalent
    // and fell back to FullRefresh. Sourced from the typed structured
    // warnings (Wave 2) so we don't false-flag models that hit warnings
    // for unrelated reasons (dropped tags, hooks, on_schema_change).
    for w in &inputs.import.structured_warnings {
        if let super::dbt::ImportDbtStructuredWarning::UnsupportedMaterialization { model, .. } = w
            && !unknown_materializations.contains(model)
        {
            unknown_materializations.push(model.clone());
        }
    }

    write_governance_files(&inputs.import.imported, &models_dir)?;

    let consumers_written =
        write_consumer_files(&inputs.import.consumers, &inputs.out_dir.join("consumers"))?;

    write_models_defaults(&models_dir, inputs.default_catalog, inputs.default_schema)?;

    let rocky_toml_path = inputs.out_dir.join("rocky.toml");
    write_rocky_toml(
        &rocky_toml_path,
        inputs.profile,
        inputs.default_catalog,
        inputs.default_schema,
    )?;

    let seeds_copied = copy_seeds(
        inputs.dbt_project_dir,
        inputs.out_dir,
        inputs.default_catalog,
        inputs.default_schema,
    )?;

    let migration_notes_path = inputs.out_dir.join("MIGRATION-NOTES.md");
    write_migration_notes(
        &migration_notes_path,
        &MigrationContext {
            project_name: inputs.import.project_name.as_deref(),
            dbt_version: inputs.import.dbt_version.as_deref(),
            translated,
            models_skipped: inputs.import.failed.len(),
            seeds_copied,
            consumers_written,
            tests_skipped: inputs.import.tests_found,
            macros_detected: inputs.import.macros_detected,
            unit_tests_found: inputs.import.unit_tests_found,
            unit_tests_converted: inputs.import.unit_tests_converted,
            unit_tests_skipped: inputs.import.unit_tests_skipped,
            warnings: &inputs.import.warnings,
            structured_warnings: &inputs.import.structured_warnings,
            failed: &inputs.import.failed,
            unknown_materializations: &unknown_materializations,
            profile: inputs.profile,
            adapter_override_label: inputs.adapter_override_label.as_deref(),
        },
    )?;

    Ok(EmissionResult {
        out_dir: inputs.out_dir.to_path_buf(),
        models_translated: translated,
        models_skipped: inputs.import.failed.len(),
        seeds_copied,
        consumers_written,
        migration_notes_path,
        rocky_toml_path,
        unknown_materializations,
    })
}

/// Write the governance files dbt kept outside model files:
///
/// - `models/groups/<group>.toml` with an `[owner]` table, for each dbt group
///   that has an owner and is used by an imported model;
/// - `models/<name>.toml`, one version declaration per versioned dbt model.
///   When the latest version already materializes to `<name>` (a dbt `alias`),
///   the declaration sets `latest_alias = false` so the alias view does not
///   collide with it.
fn write_governance_files(models: &[ImportedModel], models_dir: &Path) -> Result<(), String> {
    use std::collections::BTreeMap;

    let mut owners: BTreeMap<&str, &rocky_core::model_governance::GroupOwner> = BTreeMap::new();
    // base name -> (latest, [(v, deprecation)], latest target table)
    // (version, deprecation date) entries of one versioned model.
    type VersionEntries = Vec<(u32, Option<String>)>;
    let mut versions: BTreeMap<&str, (u32, VersionEntries)> = BTreeMap::new();
    let mut latest_tables: BTreeMap<&str, &str> = BTreeMap::new();
    for m in models {
        let gov = &m.config.governance;
        if let (Some(g), Some(owner)) = (gov.access_group.as_deref(), gov.owner.as_ref()) {
            owners.insert(g, owner);
        }
        if let Some(info) = &gov.version
            && let Some(v) = info.version
        {
            let entry = versions
                .entry(info.model.as_str())
                .or_insert((info.latest_version, Vec::new()));
            entry
                .1
                .push((v, info.deprecation_date.map(|d| d.to_string())));
            if v == info.latest_version {
                latest_tables.insert(info.model.as_str(), m.config.target.table.as_str());
            }
        }
    }

    if !owners.is_empty() {
        let groups_dir = models_dir.join("groups");
        std::fs::create_dir_all(&groups_dir)
            .map_err(|e| format!("failed to create {}: {e}", groups_dir.display()))?;
        for (group, owner) in owners {
            if !is_safe_model_file_stem(group) {
                return Err(format!("dbt group name {group:?} is not a safe file name"));
            }
            let mut body = String::from("# Imported from a dbt group definition.\n[owner]\n");
            if let Some(n) = &owner.name {
                body.push_str(&format!("name = \"{}\"\n", toml_escape(n)));
            }
            if let Some(e) = &owner.email {
                body.push_str(&format!("email = \"{}\"\n", toml_escape(e)));
            }
            let path = groups_dir.join(format!("{group}.toml"));
            std::fs::write(&path, body)
                .map_err(|e| format!("failed to write {}: {e}", path.display()))?;
        }
    }

    for (base, (latest, mut entries)) in versions {
        if !is_safe_model_file_stem(base) {
            return Err(format!("dbt model name {base:?} is not a safe file name"));
        }
        // An unversioned model with the same name would make `<base>.toml`
        // its sidecar, not a declaration.
        if models.iter().any(|m| m.name == base) {
            continue;
        }
        entries.sort_by_key(|(v, _)| *v);
        entries.dedup_by_key(|(v, _)| *v);
        let mut body = format!(
            "# Version declaration for the versioned dbt model `{base}`. Each version is\n\
             # the model `{base}_v<N>`; `{base}` itself reads the latest version.\n\
             latest_version = {latest}\n"
        );
        if latest_tables.get(base) == Some(&base) {
            body.push_str(
                "# The latest version already materializes to this name (dbt alias).\n\
                 latest_alias = false\n",
            );
        }
        for (v, deprecation) in entries {
            body.push_str(&format!("\n[[versions]]\nv = {v}\n"));
            if let Some(d) = deprecation {
                body.push_str(&format!("deprecation_date = \"{d}\"\n"));
            }
        }
        let path = models_dir.join(format!("{base}.toml"));
        std::fs::write(&path, body)
            .map_err(|e| format!("failed to write {}: {e}", path.display()))?;
    }
    Ok(())
}

/// Write one `consumers/<name>.toml` per consumer. Names were checked as
/// identifiers when the exposure was imported, so none can leave the directory.
fn write_consumer_files(
    consumers: &[rocky_core::consumers::Consumer],
    consumers_dir: &Path,
) -> Result<usize, String> {
    if consumers.is_empty() {
        return Ok(0);
    }
    std::fs::create_dir_all(consumers_dir)
        .map_err(|e| format!("failed to create {}: {e}", consumers_dir.display()))?;
    for consumer in consumers {
        if !is_safe_model_file_stem(&consumer.name) {
            return Err(format!("unsafe consumer name `{}`", consumer.name));
        }
        let path = consumers_dir.join(format!("{}.toml", consumer.name));
        std::fs::write(&path, consumer.to_toml())
            .map_err(|e| format!("failed to write {}: {e}", path.display()))?;
    }
    Ok(consumers.len())
}

fn clone_model(m: &ImportedModel) -> ImportedModel {
    ImportedModel {
        name: m.name.clone(),
        sql: m.sql.clone(),
        config: m.config.clone(),
        unit_tests: m.unit_tests.clone(),
        contract_toml: m.contract_toml.clone(),
    }
}

fn prepare_out_dir(out_dir: &Path, policy: OverwritePolicy) -> Result<(), String> {
    if out_dir.exists() {
        let is_empty = out_dir
            .read_dir()
            .map(|mut it| it.next().is_none())
            .unwrap_or(false);
        if !is_empty {
            match policy {
                OverwritePolicy::Reject => {
                    return Err(format!(
                        "{} already exists and is non-empty (pass --overwrite to replace contents)",
                        out_dir.display()
                    ));
                }
                OverwritePolicy::ReplaceContents => {
                    for entry in std::fs::read_dir(out_dir)
                        .map_err(|e| format!("read_dir({}): {e}", out_dir.display()))?
                    {
                        let entry = entry.map_err(|e| e.to_string())?;
                        let path = entry.path();
                        if path.is_dir() {
                            std::fs::remove_dir_all(&path)
                                .map_err(|e| format!("rm_rf({}): {e}", path.display()))?;
                        } else {
                            std::fs::remove_file(&path)
                                .map_err(|e| format!("rm({}): {e}", path.display()))?;
                        }
                    }
                }
            }
        }
    } else {
        std::fs::create_dir_all(out_dir)
            .map_err(|e| format!("failed to create {}: {e}", out_dir.display()))?;
    }
    Ok(())
}

fn write_model_files(model: &ImportedModel, models_dir: &Path) -> Result<(), String> {
    // A dbt manifest is a third-party build artifact; its node `name` flows
    // straight into these filesystem paths. Reject a name that is not a plain
    // filename component so a hostile or garbled manifest can't traverse
    // outside `models_dir` (`../../x`, `/etc/x`, `a/b`) with attacker-controlled
    // content — the write-side mirror of the read-side `safe_join_under` guard.
    if !is_safe_model_file_stem(&model.name) {
        return Err(format!(
            "model name {:?} is not a safe file name — model names may not \
             contain path separators, parent-dir (`..`), or absolute-path \
             components",
            model.name
        ));
    }
    let sql_path = models_dir.join(format!("{}.sql", model.name));
    let toml_path = models_dir.join(format!("{}.toml", model.name));

    // Annotate untranslated Jinja in the body so reviewers can find it.
    let annotated_sql = annotate_unsupported_jinja(&model.sql);
    std::fs::write(&sql_path, annotated_sql)
        .map_err(|e| format!("failed to write {}: {e}", sql_path.display()))?;

    let mut toml_body = render_model_sidecar(&model.config);
    if !model.unit_tests.is_empty() {
        toml_body.push_str(&render_unit_tests(&model.name, &model.unit_tests));
    }
    std::fs::write(&toml_path, toml_body)
        .map_err(|e| format!("failed to write {}: {e}", toml_path.display()))?;
    if let Some(contract) = &model.contract_toml {
        let contract_path = models_dir.join(format!("{}.contract.toml", model.name));
        std::fs::write(&contract_path, contract)
            .map_err(|e| format!("failed to write {}: {e}", contract_path.display()))?;
    }
    Ok(())
}

/// Serialize a model's unit tests as `[[test]]` blocks. Uses the `toml`
/// crate so the array-of-tables nesting (`[[test]]`, `[[test.given]]`,
/// `[test.expect]`) matches what the [`UnitTestDef`] deserializer expects.
///
/// TOML has no `null` type, so before serializing each test we strip
/// `null`-valued object keys from every fixture/expectation row (see
/// [`strip_null_fixture_cells`]). A null cell ports cleanly as an omitted
/// key; the run-side fixture builder unions the column set across rows and
/// materializes the absent cell back to SQL `NULL`. (FR-045)
///
/// Each test is serialized individually so a single test that is *still*
/// unrepresentable after null-stripping (e.g. a nested array/object TOML
/// can't express) is skipped with a warning rather than aborting the whole
/// import. The upstream importer already filters such tests in
/// `apply_dbt_unit_tests`; this is the defense-in-depth backstop so emission
/// can never fail on a stray shape.
pub(crate) fn render_unit_tests(model: &str, tests: &[UnitTestDef]) -> String {
    #[derive(Serialize)]
    struct Wrapper<'a> {
        test: [&'a UnitTestDef; 1],
    }
    let mut out = String::new();
    for test in tests {
        let stripped = strip_null_fixture_cells(test);
        match toml::to_string(&Wrapper { test: [&stripped] }) {
            Ok(body) => {
                out.push('\n');
                out.push_str(&body);
            }
            Err(e) => {
                tracing::warn!(
                    model = %model,
                    unit_test = %test.name,
                    reason = %e,
                    "skipping unit_test that can't be serialized to sidecar TOML",
                );
            }
        }
    }
    out
}

/// Return a copy of `test` with `null`-valued object keys removed from every
/// fixture (`given`) and expectation (`expect`) row.
///
/// TOML has no `null` type, so a row carrying a JSON `null` cell can't
/// serialize to the sidecar (`toml` fails the whole document with
/// "unsupported unit type"). Omitting the key lets the row port as
/// `CONVERTED`; the run-side fixture builder ([`fixture_to_sql`]) unions the
/// column set across rows and emits SQL `NULL` for any absent cell, so a
/// stripped cell round-trips to a NULL at test time. Non-null shapes (and any
/// `null` nested inside an array, which a key-strip can't reach) are left
/// untouched, preserving the genuine "still unserializable" signal. (FR-045)
///
/// [`fixture_to_sql`]: rocky_core::unit_test::fixture_to_sql
pub(crate) fn strip_null_fixture_cells(test: &UnitTestDef) -> UnitTestDef {
    fn strip_row_nulls(row: &mut serde_json::Value) {
        if let Some(obj) = row.as_object_mut() {
            obj.retain(|_, v| !v.is_null());
        }
    }
    let mut out = test.clone();
    for given in &mut out.given {
        for row in &mut given.rows {
            strip_row_nulls(row);
        }
    }
    for row in &mut out.expect.rows {
        strip_row_nulls(row);
    }
    out
}

/// Inject a comment line above any TODO/Jinja-leftover marker so reviewers
/// can grep for `# TODO: dbt-jinja-not-translated` in generated bodies.
pub(crate) fn annotate_unsupported_jinja(sql: &str) -> String {
    if !sql.contains("TODO: unsupported Jinja") {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + 64);
    out.push_str("-- TODO: dbt-jinja-not-translated — see MIGRATION-NOTES.md\n");
    out.push_str(sql);
    out
}

pub(crate) fn render_model_sidecar(config: &ModelConfig) -> String {
    // Lean serializer — matches the pattern used by `rocky ai` for sidecars
    // (see CHANGELOG #414): we deliberately do NOT serialize empty default
    // collections (`depends_on = []`, etc.) so the file stays compact. Every
    // manifest-derived string value goes through `toml_escape`.
    let mut out = String::new();
    out.push_str(&format!("name = \"{}\"\n", toml_escape(&config.name)));
    if !config.depends_on.is_empty() {
        let quoted: Vec<String> = config
            .depends_on
            .iter()
            .map(|s| format!("\"{}\"", toml_escape(s)))
            .collect();
        out.push_str(&format!("depends_on = [{}]\n", quoted.join(", ")));
    }
    if let Some(intent) = &config.intent {
        out.push_str(&format!("intent = \"{}\"\n", toml_escape(intent)));
    }
    // dbt `access` / `group`. A version's access is written per version file;
    // the shared declaration does not repeat it.
    if let Some(access) = config.governance.access {
        out.push_str(&format!("access = \"{access}\"\n"));
    }
    if let Some(group) = &config.governance.access_group {
        out.push_str(&format!("access_group = \"{}\"\n", toml_escape(group)));
    }
    out.push('\n');

    out.push_str("[strategy]\n");
    match &config.strategy {
        StrategyConfig::FullRefresh => {
            out.push_str("type = \"full_refresh\"\n");
        }
        StrategyConfig::Incremental {
            timestamp_column,
            unique_key,
            lookback,
            on_schema_change,
            filter_column,
        } => {
            out.push_str("type = \"incremental\"\n");
            if let Some(timestamp_column) = timestamp_column {
                out.push_str(&format!(
                    "timestamp_column = \"{}\"\n",
                    toml_escape(timestamp_column)
                ));
            }
            if !unique_key.is_empty() {
                let keys: Vec<String> = unique_key
                    .iter()
                    .map(|k| format!("\"{}\"", toml_escape(k)))
                    .collect();
                out.push_str(&format!("unique_key = [{}]\n", keys.join(", ")));
            }
            if let Some(lookback) = lookback {
                out.push_str(&format!("lookback = \"{lookback}\"\n"));
            }
            if let Some(filter_column) = filter_column {
                out.push_str(&format!(
                    "filter_column = \"{}\"\n",
                    toml_escape(filter_column)
                ));
            }
            if *on_schema_change != rocky_ir::OnSchemaChange::default() {
                out.push_str(&format!(
                    "on_schema_change = \"{}\"\n",
                    on_schema_change.as_str()
                ));
            }
        }
        StrategyConfig::Merge {
            unique_key,
            update_columns,
        } => {
            out.push_str("type = \"merge\"\n");
            let keys: Vec<String> = unique_key
                .iter()
                .map(|k| format!("\"{}\"", toml_escape(k)))
                .collect();
            out.push_str(&format!("unique_key = [{}]\n", keys.join(", ")));
            if let Some(cols) = update_columns {
                let cs: Vec<String> = cols
                    .iter()
                    .map(|c| format!("\"{}\"", toml_escape(c)))
                    .collect();
                out.push_str(&format!("update_columns = [{}]\n", cs.join(", ")));
            }
        }
        StrategyConfig::Ephemeral => {
            out.push_str("type = \"ephemeral\"\n");
        }
        StrategyConfig::View => {
            out.push_str("type = \"view\"\n");
        }
        StrategyConfig::MaterializedView => {
            out.push_str("type = \"materialized_view\"\n");
        }
        StrategyConfig::DynamicTable { target_lag } => {
            out.push_str("type = \"dynamic_table\"\n");
            out.push_str(&format!("target_lag = \"{}\"\n", toml_escape(target_lag)));
        }
        StrategyConfig::Microbatch {
            timestamp_column,
            granularity,
        } => {
            out.push_str("type = \"microbatch\"\n");
            out.push_str(&format!(
                "timestamp_column = \"{}\"\n",
                toml_escape(timestamp_column)
            ));
            let g = match granularity {
                rocky_ir::TimeGrain::Hour => "hour",
                rocky_ir::TimeGrain::Day => "day",
                rocky_ir::TimeGrain::Month => "month",
                rocky_ir::TimeGrain::Year => "year",
            };
            out.push_str(&format!("granularity = \"{g}\"\n"));
        }
        StrategyConfig::DeleteInsert { partition_by } => {
            out.push_str("type = \"delete_insert\"\n");
            let keys: Vec<String> = partition_by
                .iter()
                .map(|k| format!("\"{}\"", toml_escape(k)))
                .collect();
            out.push_str(&format!("partition_by = [{}]\n", keys.join(", ")));
        }
        StrategyConfig::TimeInterval {
            time_column,
            granularity,
            lookback,
            batch_size,
            first_partition,
        } => {
            out.push_str("type = \"time_interval\"\n");
            out.push_str(&format!("time_column = \"{}\"\n", toml_escape(time_column)));
            let g = match granularity {
                rocky_ir::TimeGrain::Hour => "hour",
                rocky_ir::TimeGrain::Day => "day",
                rocky_ir::TimeGrain::Month => "month",
                rocky_ir::TimeGrain::Year => "year",
            };
            out.push_str(&format!("granularity = \"{g}\"\n"));
            out.push_str(&format!("lookback = {lookback}\n"));
            out.push_str(&format!("batch_size = {}\n", batch_size.get()));
            if let Some(first) = first_partition {
                out.push_str(&format!("first_partition = \"{}\"\n", toml_escape(first)));
            }
        }
        // ContentAddressed doesn't arise from the dbt importer today; if we
        // ever hit one, fall back to full_refresh (the user can hand-edit the
        // sidecar). Matched explicitly (not via `_`) so a newly added strategy
        // forces a compile error here rather than silently degrading — the
        // exact failure mode FR-036 fixed.
        StrategyConfig::ContentAddressed { .. } => {
            out.push_str("type = \"full_refresh\"\n");
        }
        StrategyConfig::Snapshot { .. } => {
            render_snapshot_strategy(&config.strategy, &mut out);
        }
    }
    out.push('\n');

    out.push_str("[target]\n");
    out.push_str(&format!(
        "catalog = \"{}\"\n",
        toml_escape(&config.target.catalog)
    ));
    out.push_str(&format!(
        "schema = \"{}\"\n",
        toml_escape(&config.target.schema)
    ));
    out.push_str(&format!(
        "table = \"{}\"\n",
        toml_escape(&config.target.table)
    ));

    if !config.tags.is_empty() {
        out.push('\n');
        out.push_str("[tags]\n");
        for (k, v) in &config.tags {
            let key = if !k.is_empty()
                && k.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            {
                k.clone()
            } else {
                format!("{k:?}")
            };
            out.push_str(&format!("{key} = \"{}\"\n", toml_escape(v)));
        }
    }

    if !config.sources.is_empty() {
        out.push('\n');
        for src in &config.sources {
            out.push_str("[[sources]]\n");
            out.push_str(&format!("catalog = \"{}\"\n", toml_escape(&src.catalog)));
            out.push_str(&format!("schema = \"{}\"\n", toml_escape(&src.schema)));
            out.push_str(&format!("table = \"{}\"\n", toml_escape(&src.table)));
        }
    }

    if !config.tests.is_empty() {
        for test in &config.tests {
            out.push('\n');
            out.push_str(&render_test_decl(test));
        }
    }
    out
}

/// True when `name` is safe to use as a single `<name>.sql` / `<name>.toml`
/// filename component: non-empty, no path separators, no parent-/absolute-path
/// escape. A dbt manifest node name is third-party input, so a name failing
/// this (`../x`, `/etc/x`, `a/b`) must not reach a `models_dir.join(...)`.
/// The body of a `type = "snapshot"` `[strategy]` block. Every key stays in
/// the `[strategy]` table (inline tables only), so the caller's next header
/// still starts a new table.
fn render_snapshot_strategy(strategy: &StrategyConfig, out: &mut String) {
    let StrategyConfig::Snapshot {
        unique_key,
        snapshot_strategy,
        updated_at,
        check_cols,
        hard_deletes,
        invalidate_hard_deletes,
        snapshot_meta_column_names,
        valid_to_current,
    } = strategy
    else {
        return;
    };
    let list = |items: &[String]| {
        items
            .iter()
            .map(|c| format!("\"{}\"", toml_escape(c)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    out.push_str("type = \"snapshot\"\n");
    if let Some(key) = unique_key {
        out.push_str(&format!("unique_key = [{}]\n", list(&key.columns())));
    }
    if let Some(kind) = snapshot_strategy {
        let kind = match kind {
            rocky_core::snapshot_model::SnapshotStrategyKind::Timestamp => "timestamp",
            rocky_core::snapshot_model::SnapshotStrategyKind::Check => "check",
        };
        out.push_str(&format!("strategy = \"{kind}\"\n"));
    }
    if let Some(col) = updated_at {
        out.push_str(&format!("updated_at = \"{}\"\n", toml_escape(col)));
    }
    match check_cols {
        None => {}
        Some(rocky_core::snapshot_model::SnapshotCheckColsConfig::Keyword(word)) => {
            out.push_str(&format!("check_cols = \"{}\"\n", toml_escape(word)));
        }
        Some(rocky_core::snapshot_model::SnapshotCheckColsConfig::List(cols)) => {
            out.push_str(&format!("check_cols = [{}]\n", list(cols)));
        }
    }
    if let Some(mode) = hard_deletes {
        out.push_str(&format!("hard_deletes = \"{}\"\n", mode.as_str()));
    }
    if let Some(flag) = invalidate_hard_deletes {
        out.push_str(&format!("invalidate_hard_deletes = {flag}\n"));
    }
    if let Some(expr) = valid_to_current {
        out.push_str(&format!("valid_to_current = \"{}\"\n", toml_escape(expr)));
    }
    if let Some(meta) = snapshot_meta_column_names {
        let mut fields = vec![
            format!("valid_from = \"{}\"", toml_escape(&meta.valid_from)),
            format!("valid_to = \"{}\"", toml_escape(&meta.valid_to)),
        ];
        match meta.is_current.name() {
            Some(name) => fields.push(format!("is_current = \"{}\"", toml_escape(name))),
            None => fields.push("is_current = false".to_string()),
        }
        fields.push(format!("scd_id = \"{}\"", toml_escape(&meta.scd_id)));
        if let Some(col) = &meta.updated_at {
            fields.push(format!("updated_at = \"{}\"", toml_escape(col)));
        }
        fields.push(format!(
            "is_deleted = \"{}\"",
            toml_escape(&meta.is_deleted)
        ));
        out.push_str(&format!(
            "snapshot_meta_column_names = {{ {} }}\n",
            fields.join(", ")
        ));
    }
}

fn is_safe_model_file_stem(name: &str) -> bool {
    !name.is_empty()
        && !name.contains('/')
        && !name.contains('\\')
        && !Path::new(name).is_absolute()
        && Path::new(name).components().count() == 1
        && Path::new(name).file_name().and_then(|n| n.to_str()) == Some(name)
}

/// Escape a string for a double-quoted TOML basic string. dbt-manifest-derived
/// values (model/target/column names, refs, tag values) are not guaranteed to
/// be quote-, backslash-, or newline-free, so every interpolated value must go
/// through this — otherwise such a value could break, or inject extra keys
/// into, the generated sidecar TOML. Control characters (incl. a raw newline,
/// which is invalid inside a TOML basic string) are escaped too.
fn toml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Serialise a [`TestDecl`] as a `[[tests]]` block matching the canonical
/// Rocky model sidecar shape (`type = "..."`, `column = "..."`, plus
/// type-specific fields). Mirrors the derived serde untagged shape used
/// by `rocky-core::tests` so the emitted TOML round-trips through the
/// model loader.
fn render_test_decl(test: &TestDecl) -> String {
    let mut out = String::new();
    out.push_str("[[tests]]\n");
    match &test.test_type {
        TestType::NotNull => {
            out.push_str("type = \"not_null\"\n");
        }
        TestType::Unique => {
            out.push_str("type = \"unique\"\n");
        }
        TestType::AcceptedValues { values } => {
            out.push_str("type = \"accepted_values\"\n");
            let escaped: Vec<String> = values
                .iter()
                .map(|v| format!("\"{}\"", toml_escape(v)))
                .collect();
            out.push_str(&format!("values = [{}]\n", escaped.join(", ")));
        }
        TestType::Relationships {
            to_table,
            to_column,
        } => {
            out.push_str("type = \"relationships\"\n");
            out.push_str(&format!("to_table = \"{}\"\n", toml_escape(to_table)));
            out.push_str(&format!("to_column = \"{}\"\n", toml_escape(to_column)));
        }
        TestType::Composite { kind, columns } => {
            out.push_str("type = \"composite\"\n");
            let kind_str = match kind {
                CompositeKind::Unique => "unique",
            };
            out.push_str(&format!("kind = \"{kind_str}\"\n"));
            let cols: Vec<String> = columns
                .iter()
                .map(|c| format!("\"{}\"", toml_escape(c)))
                .collect();
            out.push_str(&format!("columns = [{}]\n", cols.join(", ")));
        }
        // dbt_expectations / dbt_utils long-tail mappings.
        TestType::InRange { min, max } => {
            out.push_str("type = \"in_range\"\n");
            if let Some(min) = min {
                out.push_str(&format!("min = \"{}\"\n", toml_escape(min)));
            }
            if let Some(max) = max {
                out.push_str(&format!("max = \"{}\"\n", toml_escape(max)));
            }
        }
        TestType::RegexMatch { pattern } => {
            out.push_str("type = \"regex_match\"\n");
            out.push_str(&format!("pattern = \"{}\"\n", toml_escape(pattern)));
        }
        TestType::Expression { expression } => {
            out.push_str("type = \"expression\"\n");
            out.push_str(&format!("expression = \"{}\"\n", toml_escape(expression)));
        }
        // The dbt importer maps only the canonical built-ins, composite
        // uniqueness, and the dbt_expectations/dbt_utils long-tail
        // (in_range / regex_match / expression) to `TestDecl`. Anything else
        // here would be programmer error — emit toml that won't load is worse
        // than a panic, so refuse.
        other => {
            unreachable!(
                "rocky import-dbt does not produce this TestDecl variant; got {:?}",
                std::mem::discriminant(other)
            );
        }
    }
    if let Some(col) = &test.column {
        out.push_str(&format!("column = \"{}\"\n", toml_escape(col)));
    }
    if test.severity != TestSeverity::Error {
        out.push_str("severity = \"warning\"\n");
    }
    if let Some(filter) = &test.filter {
        out.push_str(&format!("filter = \"{}\"\n", toml_escape(filter)));
    }
    out
}

fn write_models_defaults(
    models_dir: &Path,
    default_catalog: &str,
    default_schema: &str,
) -> Result<(), String> {
    let body =
        format!("[target]\ncatalog = \"{default_catalog}\"\nschema = \"{default_schema}\"\n");
    let path = models_dir.join("_defaults.toml");
    std::fs::write(&path, body).map_err(|e| format!("failed to write {}: {e}", path.display()))
}

fn write_rocky_toml(
    path: &Path,
    profile: &ProfileResolution,
    default_catalog: &str,
    default_schema: &str,
) -> Result<(), String> {
    // Per-model `[target]` lives in each sidecar (also surfaced via
    // `models/_defaults.toml`); the pipeline-level target only carries the
    // adapter ref. The `default_catalog`/`default_schema` arguments are kept
    // in the function signature for symmetry with `models/_defaults.toml` and
    // logged in a leading comment so reviewers can see which values the
    // sidecars inherit.
    let mut out = String::new();
    out.push_str("# rocky.toml — generated by `rocky import-dbt`\n");
    out.push_str("# Connection fields use ${VAR} env-var substitution. Set the env vars\n");
    out.push_str("# listed in MIGRATION-NOTES.md before running `rocky run`.\n");
    out.push_str(&format!(
        "# Default per-model target: catalog={default_catalog}, schema={default_schema} (see models/_defaults.toml).\n\n"
    ));
    out.push_str(&profile.adapter_toml);
    if !profile.adapter_toml.ends_with('\n') {
        out.push('\n');
    }
    out.push('\n');
    out.push_str("[pipeline.default]\n");
    out.push_str("type = \"transformation\"\n");
    out.push_str("models = \"models/**\"\n\n");
    out.push_str("[pipeline.default.target]\n");
    out.push_str("adapter = \"default\"\n");

    std::fs::write(path, out).map_err(|e| format!("failed to write {}: {e}", path.display()))
}

fn copy_seeds(
    dbt_project_dir: &Path,
    out_dir: &Path,
    default_catalog: &str,
    default_schema: &str,
) -> Result<usize, String> {
    let src = dbt_project_dir.join("seeds");
    if !src.exists() {
        return Ok(0);
    }
    let dst = out_dir.join("seeds");
    std::fs::create_dir_all(&dst)
        .map_err(|e| format!("failed to create {}: {e}", dst.display()))?;
    let mut count = 0;
    copy_dir_recursive(&src, &dst, &mut count)?;
    write_seed_sidecars(&dst, default_catalog, default_schema)?;
    Ok(count)
}

/// Pin each copied seed's target to the project's default catalog/schema.
///
/// Without a sidecar, `rocky seed` falls back to `main.seeds.<name>` for a
/// non-replication pipeline — a catalog that doesn't exist on the configured
/// warehouse, and a `seeds` schema the imported models (which `ref` seeds by
/// bare name) never look in. Writing a `<stem>.toml` per CSV that pins the
/// target to the same `catalog.schema` the models default to makes both
/// `rocky seed` and a subsequent bare-name `rocky run` resolve consistently.
///
/// Existing sidecars (a user may have authored one, or a prior `--overwrite`
/// run wrote one) are left untouched so we never clobber hand-tuned type
/// overrides.
fn write_seed_sidecars(
    seeds_dst: &Path,
    default_catalog: &str,
    default_schema: &str,
) -> Result<(), String> {
    let entries = std::fs::read_dir(seeds_dst)
        .map_err(|e| format!("read_dir({}): {e}", seeds_dst.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("csv") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let sidecar = seeds_dst.join(format!("{stem}.toml"));
        if sidecar.exists() {
            continue;
        }
        let body = format!(
            "# Generated by `rocky import-dbt`. Pins the seed target so\n\
             # `rocky seed` lands in the same catalog/schema the models read\n\
             # by bare name. Edit if your seeds live elsewhere.\n\
             [target]\n\
             catalog = \"{default_catalog}\"\n\
             schema = \"{default_schema}\"\n"
        );
        std::fs::write(&sidecar, body)
            .map_err(|e| format!("failed to write {}: {e}", sidecar.display()))?;
    }
    Ok(())
}

fn copy_dir_recursive(src: &Path, dst: &Path, count: &mut usize) -> Result<(), String> {
    for entry in std::fs::read_dir(src).map_err(|e| format!("read_dir({}): {e}", src.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if from.is_dir() {
            std::fs::create_dir_all(&to)
                .map_err(|e| format!("create_dir({}): {e}", to.display()))?;
            copy_dir_recursive(&from, &to, count)?;
        } else {
            std::fs::copy(&from, &to)
                .map_err(|e| format!("copy({} -> {}): {e}", from.display(), to.display()))?;
            *count += 1;
        }
    }
    Ok(())
}

struct MigrationContext<'a> {
    project_name: Option<&'a str>,
    dbt_version: Option<&'a str>,
    translated: usize,
    models_skipped: usize,
    seeds_copied: usize,
    consumers_written: usize,
    tests_skipped: usize,
    macros_detected: usize,
    unit_tests_found: usize,
    unit_tests_converted: usize,
    unit_tests_skipped: usize,
    warnings: &'a [super::dbt::ImportWarning],
    structured_warnings: &'a [super::dbt::ImportDbtStructuredWarning],
    failed: &'a [super::dbt::ImportFailure],
    unknown_materializations: &'a [String],
    profile: &'a ProfileResolution,
    adapter_override_label: Option<&'a str>,
}

/// Render the structured-warnings block of `MIGRATION-NOTES.md`. Each
/// variant gets a per-model bullet that includes the dropped payload
/// (tag values, hook SQL, macro names) so the user can paste it
/// directly into the Rocky config.
fn write_structured_warnings(
    out: &mut String,
    warnings: &[super::dbt::ImportDbtStructuredWarning],
) {
    use super::dbt::{HookKind, ImportDbtStructuredWarning as W};
    // Group warnings by model to keep the output scannable.
    let mut by_model: std::collections::BTreeMap<&str, Vec<&W>> = std::collections::BTreeMap::new();
    for w in warnings {
        let model = match w {
            W::UnsupportedMaterialization { model, .. }
            | W::DroppedDatabricksTags { model, .. }
            | W::DroppedHook { model, .. }
            | W::DroppedOnSchemaChange { model, .. }
            | W::UnresolvableMacro { model, .. }
            | W::MicrobatchMissingEventTime { model }
            | W::MicrobatchMapped { model, .. }
            | W::DroppedContract { model, .. } => model.as_str(),
            // Project-level drops have no owning model — group by their name.
            W::DroppedConstruct { name, .. } => name.as_str(),
        };
        by_model.entry(model).or_default().push(w);
    }
    for (model, items) in by_model {
        out.push_str(&format!("### `{model}`\n\n"));
        for w in items {
            match w {
                W::UnsupportedMaterialization {
                    dbt_materialization,
                    action,
                    ..
                } => {
                    out.push_str(&format!(
                        "- **Unsupported materialization** `{dbt_materialization}` — {action}\n"
                    ));
                }
                W::DroppedDatabricksTags { tags, .. } => {
                    out.push_str(
                        "- **Dropped `databricks_tags`** — copy into the model sidecar's `[classification]` block or wire via `rocky-databricks` governance:\n",
                    );
                    for (k, v) in tags {
                        out.push_str(&format!("  - `{k}` = `{v}`\n"));
                    }
                }
                W::DroppedHook { hook_kind, sql, .. } => {
                    let event = match hook_kind {
                        HookKind::Pre => "on_model_start",
                        HookKind::Post => "on_model_end",
                    };
                    let kind_label = match hook_kind {
                        HookKind::Pre => "pre_hook",
                        HookKind::Post => "post_hook",
                    };
                    out.push_str(&format!(
                        "- **Dropped `{kind_label}`** — translate into `[[hook]] event = \"{event}\"` in `rocky.toml`:\n"
                    ));
                    out.push_str(&format!("  ```sql\n  {sql}\n  ```\n"));
                }
                W::DroppedOnSchemaChange {
                    dbt_value,
                    rocky_equivalent,
                    ..
                } => {
                    out.push_str(&format!(
                        "- **Dropped `on_schema_change = '{dbt_value}'`** — set Rocky `[drift]` policy: {rocky_equivalent}\n"
                    ));
                }
                W::UnresolvableMacro {
                    macro_name,
                    first_call_site_line,
                    ..
                } => {
                    out.push_str(&format!(
                        "- **Unresolvable Jinja macro** `{macro_name}()` first called at line {first_call_site_line} — hand-port the macro logic\n"
                    ));
                }
                W::MicrobatchMissingEventTime { .. } => {
                    out.push_str(
                        "- **Microbatch missing `event_time`** — fell back to `full_refresh`. Add `event_time = '<timestamp_column>'` to the model's dbt config block\n",
                    );
                }
                W::MicrobatchMapped { mapped_to, .. } => {
                    if mapped_to == "merge" {
                        out.push_str(
                            "- **dbt microbatch → idempotent `merge`** — partition-replace became key-upsert; rows removed from the source window are not deleted. Review the `[strategy]` block.\n",
                        );
                    } else if mapped_to == "time_interval" {
                        out.push_str(
                            "- **dbt microbatch → `time_interval`** — the emitted SQL bounds each partition with `@start_date` and `@end_date`.\n",
                        );
                    } else {
                        out.push_str(
                            "- **dbt microbatch → `full_refresh`** — the model rebuilds in full. Add a `unique_key` for the default merge mapping, or select the time-interval import mode.\n",
                        );
                    }
                }
                W::DroppedConstruct {
                    construct,
                    name,
                    detail,
                } => {
                    out.push_str(&format!("- **Dropped {construct}** `{name}` — {detail}\n"));
                }
                W::DroppedContract {
                    typed_columns,
                    constraints,
                    contract_path,
                    ..
                } => {
                    out.push_str(&format!(
                        "- **Partly imported enforced contract** — `{contract_path}` was generated, but {typed_columns} column type(s) have no Rocky type name and {constraints} constraint(s) (`unique`, `check`, ...) are not checked. Review the file.\n"
                    ));
                }
            }
        }
        out.push('\n');
    }
}

fn write_migration_notes(path: &Path, ctx: &MigrationContext<'_>) -> Result<(), String> {
    let mut out = String::new();
    out.push_str("# Migration notes\n\n");
    out.push_str("Generated by `rocky import-dbt`. This file summarises the translation\n");
    out.push_str("of your dbt project into a runnable Rocky repo. Items under \"Known\n");
    out.push_str("limitations\" are out of scope by design — Rocky has no Jinja runtime —\n");
    out.push_str("and need a manual pass before `rocky run` will reproduce the dbt\n");
    out.push_str("behaviour.\n\n");

    out.push_str("## Overview\n\n");
    if let Some(name) = ctx.project_name {
        out.push_str(&format!("- dbt project: `{name}`\n"));
    }
    if let Some(v) = ctx.dbt_version {
        out.push_str(&format!("- dbt version: `{v}`\n"));
    }
    out.push_str(&format!(
        "- Adapter mapping: dbt `{}` → Rocky `{}`\n",
        ctx.profile.original_type,
        ctx.profile.kind.rocky_type()
    ));
    if let Some(label) = ctx.adapter_override_label {
        out.push_str(&format!("- Adapter override: `{label}`\n"));
    }
    out.push('\n');

    out.push_str("## Counts\n\n");
    out.push_str(&format!("- Models translated: {}\n", ctx.translated));
    out.push_str(&format!("- Models skipped: {}\n", ctx.models_skipped));
    out.push_str(&format!("- Seeds copied: {}\n", ctx.seeds_copied));
    out.push_str(&format!(
        "- Consumers written from dbt exposures (`consumers/`): {}\n",
        ctx.consumers_written
    ));
    out.push_str(&format!(
        "- dbt tests detected (canonical four mapped to `[[tests]]`; non-canonical surfaced as warnings): {}\n",
        ctx.tests_skipped
    ));
    out.push_str(&format!(
        "- dbt unit tests detected: {} (converted to Rocky `[[test]]` sidecars: {}, skipped: {})\n",
        ctx.unit_tests_found, ctx.unit_tests_converted, ctx.unit_tests_skipped,
    ));
    out.push_str(&format!(
        "- dbt macros detected (not translated — see Known limitations): {}\n",
        ctx.macros_detected
    ));
    out.push('\n');

    out.push_str("## Required env vars\n\n");
    if ctx.profile.env_vars.vars.is_empty() {
        out.push_str("- None — DuckDB adapter uses a local file path.\n");
    } else {
        for v in &ctx.profile.env_vars.vars {
            out.push_str(&format!("- `${{{v}}}`\n"));
        }
    }
    out.push('\n');

    out.push_str("## Known limitations\n\n");
    out.push_str(
        "- **dbt generic tests outside the canonical four** (`unique`, `not_null`, `accepted_values`, ",
    );
    out.push_str(
        "`relationships` are translated to `[[tests]]` on each model sidecar). Anything else ",
    );
    out.push_str(
        "(`dbt_utils.*`, `dbt_expectations.*`, project-defined generic tests, model-level tests) ",
    );
    out.push_str("is surfaced under the **Warnings** section below — not stubbed in the SQL.\n");
    out.push_str("- **Singular tests** in `tests/` (custom SQL) — copy and rewrite manually.\n");
    out.push_str("- **dbt macros / `dbt_packages/`** — Rocky has no Jinja runtime. Hand-port any ");
    out.push_str("logic to plain SQL or to a Rocky AI prompt.\n");
    out.push_str("- **Raw Jinja control flow** — a model with `{% if %}`, `{% for %}`, ");
    out.push_str("`{% set %}` or any other statement tag is refused on the raw (no-manifest) ");
    out.push_str("path, and listed under **Failed models** with the fix: run ");
    out.push_str("`dbt compile --full-refresh` and import with the manifest. The one exception ");
    out.push_str("is the `is_incremental()` filter of an incremental model, which is converted. ");
    out.push_str("Declared tests of a refused model are counted as skipped, not converted. ");
    out.push_str("An expression the importer cannot lower is left as a ");
    out.push_str("`/* TODO: unsupported Jinja expression */` comment.\n");
    if !ctx.unknown_materializations.is_empty() {
        out.push_str("- **Unmapped `materialized` values** (treated as `full_refresh`):\n");
        for name in ctx.unknown_materializations {
            out.push_str(&format!("  - `{name}`\n"));
        }
    }
    if matches!(
        ctx.profile.kind,
        super::dbt_profiles::AdapterKind::Unmapped(_)
    ) {
        out.push_str(&format!(
            "- **Adapter `{}` is not natively supported by Rocky** — the generated repo stubs ",
            ctx.profile.original_type
        ));
        out.push_str(
            "DuckDB so the project still loads. Replace the `[adapter]` block in `rocky.toml` once a Rocky adapter for your warehouse exists.\n",
        );
    }
    out.push('\n');

    if !ctx.structured_warnings.is_empty() {
        out.push_str("## Items to translate manually\n\n");
        out.push_str(
            "The dbt config below couldn't be auto-translated. Each entry points at the matching Rocky surface.\n\n",
        );
        write_structured_warnings(&mut out, ctx.structured_warnings);
    }

    if !ctx.warnings.is_empty() {
        out.push_str("## Warnings\n\n");
        for w in ctx.warnings {
            out.push_str(&format!(
                "- `{}` — {:?}: {}\n",
                w.model, w.category, w.message
            ));
        }
        out.push('\n');
    }

    if !ctx.failed.is_empty() {
        out.push_str("## Failed models\n\n");
        for f in ctx.failed {
            out.push_str(&format!("- `{}` — {}\n", f.name, f.reason));
        }
        out.push('\n');
    }

    out.push_str("## Next steps\n\n");
    out.push_str("1. Review `rocky.toml` and set the env vars listed above.\n");
    out.push_str(
        "2. Run `rocky compile` from the output directory to type-check the translated models.\n",
    );
    out.push_str("3. Run `rocky test` to exercise any seed data.\n");
    // Host is `rocky-data.dev` (docs/astro.config.mjs), not the old GitHub
    // Pages address. This string is compiled into the binary and written to a
    // user's disk as MIGRATION-NOTES.md, so a docs-side redirect cannot fix an
    // already-emitted note — and the `guides/migrate-from-dbt/` path must stay
    // stable for the same reason (#1433).
    out.push_str("4. See the [migration guide](https://rocky-data.dev/guides/migrate-from-dbt/) for the long tail.\n");

    std::fs::write(path, out).map_err(|e| format!("failed to write {}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn microbatch_import_notes_name_the_actual_mapping() {
        use super::super::dbt::ImportDbtStructuredWarning;

        for (mapped_to, expected) in [
            ("time_interval", "bounds each partition"),
            ("merge", "key-upsert"),
            ("full_refresh", "rebuilds in full"),
        ] {
            let mut notes = String::new();
            write_structured_warnings(
                &mut notes,
                &[ImportDbtStructuredWarning::MicrobatchMapped {
                    model: "events".into(),
                    mapped_to: mapped_to.into(),
                }],
            );
            assert!(notes.contains(expected), "{mapped_to}: {notes}");
            assert!(!notes.contains("append-only"), "{mapped_to}: {notes}");
        }
    }

    #[test]
    fn is_safe_model_file_stem_rejects_traversal() {
        assert!(is_safe_model_file_stem("stg_orders"));
        assert!(is_safe_model_file_stem("dim_customer_v2"));
        // Regression: a manifest node name must not traverse out of models_dir.
        assert!(!is_safe_model_file_stem("../../escaped"));
        assert!(!is_safe_model_file_stem("/etc/passwd"));
        assert!(!is_safe_model_file_stem("a/b"));
        assert!(!is_safe_model_file_stem("a\\b"));
        assert!(!is_safe_model_file_stem(".."));
        assert!(!is_safe_model_file_stem(""));
    }

    #[test]
    fn toml_escape_escapes_quotes_backslash_and_newline() {
        // Regression: an unescaped manifest value with a quote/newline could
        // break — or inject keys into — the generated sidecar TOML.
        assert_eq!(toml_escape(r#"a"b"#), r#"a\"b"#);
        assert_eq!(toml_escape(r"a\b"), r"a\\b");
        assert_eq!(toml_escape("a\nb"), r"a\nb");
        // The escaped value round-trips through a TOML parse as one string.
        let escaped = toml_escape("evil\"\nname = \"injected");
        let doc = format!("name = \"{escaped}\"\n");
        let parsed: toml::Value = toml::from_str(&doc).unwrap();
        assert!(parsed.get("injected").is_none(), "must not inject a key");
    }
    use crate::import::dbt::ImportMethod;
    use crate::import::dbt_profiles::{AdapterKind, resolution_for_kind};
    use rocky_core::models::{ModelConfig, StrategyConfig, TargetConfig};

    fn make_model(name: &str, strategy: StrategyConfig, sql: &str) -> ImportedModel {
        ImportedModel {
            name: name.to_string(),
            sql: sql.to_string(),
            unit_tests: vec![],
            contract_toml: None,
            config: ModelConfig {
                name: name.to_string(),
                depends_on: vec![],
                strategy,
                target: TargetConfig {
                    catalog: "warehouse".to_string(),
                    schema: "main".to_string(),
                    table: name.to_string(),
                },
                sources: vec![],
                adapter: None,
                intent: None,
                freshness: None,
                tests: vec![],
                format: None,
                format_options: None,
                classification: Default::default(),
                tags: Default::default(),
                governance: Default::default(),
                retention: None,
                budget: None,
                skip: None,
                name_declared: String::new(),
                target_table_declared: String::new(),
            },
        }
    }

    fn empty_result(imported: Vec<ImportedModel>) -> ImportResult {
        ImportResult {
            imported,
            warnings: vec![],
            structured_warnings: vec![],
            failed: vec![],
            sources_found: 0,
            sources_mapped: 0,
            import_method: ImportMethod::Regex,
            project_name: Some("test_proj".to_string()),
            dbt_version: None,
            tests_found: 0,
            tests_converted: 0,
            tests_converted_custom: 0,
            tests_skipped: 0,
            macros_detected: 0,
            macros_expanded: 0,
            macros_manifest_resolved: 0,
            macros_unsupported: 0,
            unit_tests_found: 0,
            unit_tests_converted: 0,
            unit_tests_skipped: 0,
            constructs_dropped: 0,
            contracts_dropped: 0,
            consumers: Vec::new(),
        }
    }

    #[test]
    fn emits_layout_with_models_and_rocky_toml() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();

        let imported = vec![make_model(
            "stg_orders",
            StrategyConfig::FullRefresh,
            "SELECT 1 AS id",
        )];
        let result = empty_result(imported);
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        let emission = emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        assert_eq!(emission.models_translated, 1);
        assert!(out_dir.path().join("rocky.toml").exists());
        assert!(out_dir.path().join("models/_defaults.toml").exists());
        assert!(out_dir.path().join("models/stg_orders.sql").exists());
        assert!(out_dir.path().join("models/stg_orders.toml").exists());
        assert!(out_dir.path().join("MIGRATION-NOTES.md").exists());

        let toml_body =
            std::fs::read_to_string(out_dir.path().join("models/stg_orders.toml")).unwrap();
        assert!(toml_body.contains("[strategy]"));
        assert!(toml_body.contains("type = \"full_refresh\""));
        assert!(toml_body.contains("[target]"));
    }

    #[test]
    fn emits_consumer_files_that_compile_clean() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();
        let mut result = empty_result(vec![make_model(
            "stg_orders",
            StrategyConfig::FullRefresh,
            "SELECT 1 AS id",
        )]);
        result.consumers = vec![rocky_core::consumers::Consumer {
            name: "weekly_board".to_string(),
            kind: rocky_core::consumers::ConsumerKind::Dashboard,
            owner: Some("Ana \"the\" owner".to_string()),
            url: Some("https://bi.example.com/board".to_string()),
            description: Some("two\nlines".to_string()),
            depends_on: vec!["stg_orders".to_string()],
            file_path: PathBuf::new(),
        }];
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        let emission = emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();
        assert_eq!(emission.consumers_written, 1);

        let loaded =
            rocky_core::consumers::load_consumers_from_dir(&out_dir.path().join("consumers"));
        assert!(loaded.errors.is_empty(), "{:?}", loaded.errors);
        assert_eq!(loaded.consumers[0].owner, result.consumers[0].owner);
        assert_eq!(
            loaded.consumers[0].description,
            result.consumers[0].description
        );

        // The emitted repo compiles with no E060.
        let compiled = crate::compile::compile(&crate::compile::CompilerConfig {
            models_dir: out_dir.path().join("models"),
            ..Default::default()
        })
        .unwrap();
        assert!(
            !compiled.diagnostics.iter().any(|d| &*d.code == "E060"),
            "{:?}",
            compiled.diagnostics
        );
        assert_eq!(compiled.consumers.len(), 1);
        let notes = std::fs::read_to_string(out_dir.path().join("MIGRATION-NOTES.md")).unwrap();
        assert!(notes.contains("Consumers written from dbt exposures"));
    }

    #[test]
    fn time_interval_strategy_serializes_and_round_trips() {
        use std::num::NonZeroU32;

        let config = ModelConfig {
            name: "fct_daily_orders".to_string(),
            depends_on: vec![],
            strategy: StrategyConfig::TimeInterval {
                time_column: "order_date".to_string(),
                granularity: rocky_ir::TimeGrain::Day,
                lookback: 2,
                batch_size: NonZeroU32::new(7).unwrap(),
                first_partition: Some("2024-01-01".to_string()),
            },
            target: TargetConfig {
                catalog: "warehouse".to_string(),
                schema: "main".to_string(),
                table: "fct_daily_orders".to_string(),
            },
            sources: vec![],
            adapter: None,
            intent: None,
            freshness: None,
            tests: vec![],
            format: None,
            format_options: None,
            classification: Default::default(),
            tags: Default::default(),
            governance: Default::default(),
            retention: None,
            budget: None,
            skip: None,
            name_declared: String::new(),
            target_table_declared: String::new(),
        };

        let sidecar = render_model_sidecar(&config);
        // Emits the partition fields, not the stale `full_refresh` fallback.
        assert!(sidecar.contains("type = \"time_interval\""));
        assert!(sidecar.contains("time_column = \"order_date\""));
        assert!(sidecar.contains("granularity = \"day\""));
        assert!(sidecar.contains("lookback = 2"));
        assert!(sidecar.contains("batch_size = 7"));
        assert!(sidecar.contains("first_partition = \"2024-01-01\""));
        assert!(!sidecar.contains("full_refresh"));

        // Round-trips: the emitted sidecar parses back as a TimeInterval with
        // the same fields, so `rocky run --partition <date>` substitutes
        // @start_date / @end_date instead of failing on the dropped placeholders.
        let parsed: ModelConfig = toml::from_str(&sidecar).unwrap();
        match parsed.strategy {
            StrategyConfig::TimeInterval {
                ref time_column,
                granularity,
                lookback,
                batch_size,
                ref first_partition,
            } => {
                assert_eq!(time_column, "order_date");
                assert_eq!(granularity, rocky_ir::TimeGrain::Day);
                assert_eq!(lookback, 2);
                assert_eq!(batch_size.get(), 7);
                assert_eq!(first_partition.as_deref(), Some("2024-01-01"));
            }
            other => panic!("expected TimeInterval, got {other:?}"),
        }
    }

    /// The emitter writes each model's strategy as the importer mapped it —
    /// no rewrite at write time. A dbt `ephemeral` model stays ephemeral (Rocky
    /// inlines it into its consumers); a `view` stays a view.
    #[test]
    fn an_emitted_sidecar_carries_the_mapped_strategy() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();
        let imported = vec![
            make_model("v_users", StrategyConfig::View, "SELECT 1"),
            make_model("t_users", StrategyConfig::FullRefresh, "SELECT 1"),
            make_model("e_users", StrategyConfig::Ephemeral, "SELECT 1"),
        ];
        let result = empty_result(imported);
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        for (model, expected) in [
            ("v_users", "view"),
            ("t_users", "full_refresh"),
            ("e_users", "ephemeral"),
        ] {
            let body = std::fs::read_to_string(out_dir.path().join(format!("models/{model}.toml")))
                .unwrap();
            assert!(
                body.contains(&format!("type = \"{expected}\"")),
                "{model}: {body}"
            );
        }
    }

    #[test]
    fn copies_seeds_directory() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dbt_dir.path().join("seeds")).unwrap();
        std::fs::write(dbt_dir.path().join("seeds/users.csv"), "id,name\n1,a\n").unwrap();

        let out_dir = tempfile::TempDir::new().unwrap();
        let result = empty_result(vec![]);
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        let emission = emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        assert_eq!(emission.seeds_copied, 1);
        assert!(out_dir.path().join("seeds/users.csv").exists());

        // A sidecar pins the seed target to the project default catalog/schema
        // so `rocky seed` loads where bare-name model refs resolve, instead of
        // the `main.seeds` fallback that fails on the configured warehouse.
        let sidecar = std::fs::read_to_string(out_dir.path().join("seeds/users.toml")).unwrap();
        assert!(sidecar.contains("catalog = \"warehouse\""), "{sidecar}");
        assert!(sidecar.contains("schema = \"main\""), "{sidecar}");
    }

    #[test]
    fn seed_sidecar_does_not_clobber_existing() {
        // A hand-authored sidecar (or one from a prior run) must survive an
        // import so type/target overrides aren't lost.
        let dbt_dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dbt_dir.path().join("seeds")).unwrap();
        std::fs::write(dbt_dir.path().join("seeds/users.csv"), "id,name\n1,a\n").unwrap();
        std::fs::write(
            dbt_dir.path().join("seeds/users.toml"),
            "[target]\ncatalog = \"custom\"\nschema = \"hand\"\n",
        )
        .unwrap();

        let out_dir = tempfile::TempDir::new().unwrap();
        let result = empty_result(vec![]);
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        let sidecar = std::fs::read_to_string(out_dir.path().join("seeds/users.toml")).unwrap();
        assert!(sidecar.contains("catalog = \"custom\""), "{sidecar}");
    }

    #[test]
    fn rejects_non_empty_dir_without_overwrite() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();
        std::fs::write(out_dir.path().join("existing.txt"), "noise").unwrap();

        let result = empty_result(vec![]);
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        let err = emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::Reject,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap_err();
        assert!(err.contains("--overwrite"));
    }

    #[test]
    fn replaces_contents_with_overwrite() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();
        std::fs::write(out_dir.path().join("stale.txt"), "old").unwrap();

        let result = empty_result(vec![make_model(
            "x",
            StrategyConfig::FullRefresh,
            "SELECT 1",
        )]);
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        assert!(!out_dir.path().join("stale.txt").exists());
        assert!(out_dir.path().join("rocky.toml").exists());
    }

    #[test]
    fn migration_notes_lists_required_env_vars_for_databricks() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();
        let result = empty_result(vec![]);
        let profile = resolution_for_kind(AdapterKind::Databricks, "databricks");

        emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "analytics",
            default_schema: "marts",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        let notes = std::fs::read_to_string(out_dir.path().join("MIGRATION-NOTES.md")).unwrap();
        assert!(notes.contains("DATABRICKS_TOKEN"));
        assert!(notes.contains("Required env vars"));
        assert!(notes.contains("Known limitations"));
        assert!(
            !notes.to_lowercase().contains("v0"),
            "GA framing: MIGRATION-NOTES must not reference 'v0'"
        );
    }

    #[test]
    fn emits_unit_test_blocks_that_round_trip() {
        use rocky_core::unit_test::{TestExpectation, TestFixture, UnitTestDef};

        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();

        let mut model = make_model("stg_orders", StrategyConfig::FullRefresh, "SELECT 1 AS id");
        model.unit_tests = vec![UnitTestDef {
            name: "stamps_order_key".into(),
            description: Some("order key stamped via md5".into()),
            given: vec![TestFixture {
                types: Default::default(),
                model_ref: "int_orders".into(),
                rows: vec![serde_json::json!({ "order_id": 1001, "customer_id": 50 })],
            }],
            expect: TestExpectation {
                rows: vec![serde_json::json!({ "order_key": "abc", "order_id": 1001 })],
                ordered: false,
            },
        }];

        let result = empty_result(vec![model]);
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        let body = std::fs::read_to_string(out_dir.path().join("models/stg_orders.toml"))
            .expect("sidecar written");
        assert!(
            body.contains("[[test]]"),
            "sidecar must declare a [[test]] block:\n{body}"
        );
        assert!(body.contains("stamps_order_key"));

        // Round-trip via the public UnitTestDef deserializer. The sidecar
        // contains other top-level keys (`name`, `[strategy]`, etc.) — we
        // pull `test` out by hand so the assertion focuses on the new
        // surface.
        #[derive(serde::Deserialize)]
        struct UnitTestsOnly {
            #[serde(default)]
            test: Vec<UnitTestDef>,
        }
        let parsed: UnitTestsOnly = toml::from_str(&body).expect("sidecar parses");
        assert_eq!(parsed.test.len(), 1);
        let ut = &parsed.test[0];
        assert_eq!(ut.name, "stamps_order_key");
        assert_eq!(ut.given.len(), 1);
        assert_eq!(ut.given[0].model_ref, "int_orders");
        assert_eq!(ut.expect.rows.len(), 1);
    }

    /// FR-045: `null` fixture/expectation cells are stripped before serialize
    /// (TOML has no null type), so the test serializes cleanly with the null
    /// key omitted — and the rest of the row survives.
    #[test]
    fn render_unit_tests_strips_null_cells_and_serializes() {
        use rocky_core::unit_test::{TestExpectation, TestFixture, UnitTestDef};

        let test = UnitTestDef {
            name: "null_handling".into(),
            description: None,
            given: vec![TestFixture {
                types: Default::default(),
                model_ref: "u".into(),
                // `note` set in row 1, null in row 2 (the union/mixed case).
                rows: vec![
                    serde_json::json!({ "id": 1, "note": "x" }),
                    serde_json::json!({ "id": 2, "note": null }),
                ],
            }],
            expect: TestExpectation {
                rows: vec![serde_json::json!({ "id": 1, "note": null })],
                ordered: false,
            },
        };

        let emitted = render_unit_tests("m", std::slice::from_ref(&test));
        assert!(
            emitted.contains("[[test]]") && emitted.contains("null_handling"),
            "null-bearing test must serialize:\n{emitted}"
        );

        // Re-parse: the null key is gone, the non-null cells remain.
        #[derive(serde::Deserialize)]
        struct UnitTestsOnly {
            #[serde(default)]
            test: Vec<UnitTestDef>,
        }
        let parsed: UnitTestsOnly = toml::from_str(&emitted).expect("emitted TOML re-parses");
        assert_eq!(parsed.test.len(), 1);
        let given_row2 = parsed.test[0].given[0].rows[1].as_object().unwrap();
        assert!(
            !given_row2.contains_key("note"),
            "the null `note` key must be omitted: {given_row2:?}"
        );
        assert_eq!(
            given_row2.get("id").and_then(serde_json::Value::as_i64),
            Some(2)
        );
        let expect_row = parsed.test[0].expect.rows[0].as_object().unwrap();
        assert!(!expect_row.contains_key("note"), "expect null cell omitted");
    }

    #[test]
    fn strip_null_fixture_cells_leaves_non_null_untouched() {
        use rocky_core::unit_test::{TestExpectation, TestFixture, UnitTestDef};

        let test = UnitTestDef {
            name: "t".into(),
            description: None,
            given: vec![TestFixture {
                types: Default::default(),
                model_ref: "u".into(),
                rows: vec![serde_json::json!({ "id": 1, "name": "a", "flag": false })],
            }],
            expect: TestExpectation {
                rows: vec![serde_json::json!({ "id": 1 })],
                ordered: false,
            },
        };
        let stripped = strip_null_fixture_cells(&test);
        let row = stripped.given[0].rows[0].as_object().unwrap();
        assert_eq!(row.len(), 3, "no keys dropped when nothing is null");
        // `false` is not null and must survive.
        assert_eq!(
            row.get("flag").and_then(serde_json::Value::as_bool),
            Some(false)
        );
    }

    #[test]
    fn renders_composite_uniqueness_test() {
        let decl = TestDecl {
            test_type: TestType::Composite {
                kind: CompositeKind::Unique,
                columns: vec!["order_id".to_string(), "line_number".to_string()],
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let toml = render_test_decl(&decl);
        assert!(toml.contains("type = \"composite\""), "{toml}");
        assert!(toml.contains("kind = \"unique\""), "{toml}");
        assert!(
            toml.contains("columns = [\"order_id\", \"line_number\"]"),
            "{toml}"
        );
        // Model-level: no `column =` line.
        assert!(!toml.contains("column ="), "{toml}");
    }

    #[test]
    fn migration_notes_counts_unit_tests() {
        let dbt_dir = tempfile::TempDir::new().unwrap();
        let out_dir = tempfile::TempDir::new().unwrap();
        let mut result = empty_result(vec![]);
        result.unit_tests_found = 5;
        result.unit_tests_converted = 4;
        result.unit_tests_skipped = 1;
        let profile = resolution_for_kind(AdapterKind::DuckDb, "duckdb");

        emit_repo(&EmitInputs {
            dbt_project_dir: dbt_dir.path(),
            out_dir: out_dir.path(),
            overwrite: OverwritePolicy::ReplaceContents,
            profile: &profile,
            default_catalog: "warehouse",
            default_schema: "main",
            import: &result,
            adapter_override_label: None,
        })
        .unwrap();

        let notes = std::fs::read_to_string(out_dir.path().join("MIGRATION-NOTES.md")).unwrap();
        assert!(notes.contains("dbt unit tests detected: 5"));
        assert!(notes.contains("converted to Rocky `[[test]]` sidecars: 4"));
        assert!(notes.contains("skipped: 1"));
    }
}
