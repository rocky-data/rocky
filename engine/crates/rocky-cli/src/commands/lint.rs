//! `rocky lint` — SQL style lint for model files.
//!
//! Reads `.sql` files, runs the rules in [`rocky_sql::style_lint`], applies
//! the `[lint]` section of `rocky.toml` (rules to disable, severity
//! overrides) and reports `file:line:col` findings. `--fix` rewrites the
//! mechanical rules in place. The command exits non-zero when a finding has
//! `error` severity.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use rocky_core::config::{LintConfig, LintSeverity};
use rocky_sql::style_lint::{self, RuleInfo, StyleFinding};

use crate::output::{LintCounts, LintFinding, LintOutput, print_json};

/// Severity a rule has when `[lint.severity]` does not override it.
fn default_severity(code: &str) -> LintSeverity {
    match code {
        "S003" | "S004" => LintSeverity::Info,
        _ => LintSeverity::Warning,
    }
}

/// A `[lint]` section that names a rule the engine does not have. The HTTP
/// route answers it as an invalid config, not as an internal failure.
#[derive(Debug, thiserror::Error)]
#[error("[lint] {key}: unknown rule `{code}` (known rules: {known})")]
pub(crate) struct LintConfigError {
    /// `disable` or `severity`.
    key: &'static str,
    /// The rule code the config names.
    code: String,
    /// The codes the engine has, comma-separated.
    known: String,
}

impl LintConfigError {
    /// The same report without the rule code the config names.
    pub(crate) fn redacted_message(&self) -> String {
        format!(
            "[lint] {}: unknown rule (known rules: {})",
            self.key, self.known
        )
    }
}

/// `[lint]` resolved against the rule table.
struct Settings {
    disabled: HashSet<&'static str>,
    severity: BTreeMap<&'static str, LintSeverity>,
}

impl Settings {
    /// Resolve `[lint]`. An unknown rule code is an error, so a typo never
    /// silently leaves a rule on.
    fn resolve(config: &LintConfig) -> Result<Self> {
        let known = |code: &str, key: &'static str| -> Result<&'static RuleInfo> {
            style_lint::rule_info(code).ok_or_else(|| {
                let codes: Vec<&str> = style_lint::RULES.iter().map(|r| r.code).collect();
                anyhow::Error::new(LintConfigError {
                    key,
                    code: code.to_string(),
                    known: codes.join(", "),
                })
            })
        };
        let mut disabled = HashSet::new();
        for code in &config.disable {
            disabled.insert(known(code, "disable")?.code);
        }
        let mut severity = BTreeMap::new();
        for (code, level) in &config.severity {
            severity.insert(known(code, "severity")?.code, *level);
        }
        Ok(Self { disabled, severity })
    }

    fn enabled(&self, code: &str) -> bool {
        !self.disabled.contains(code)
    }

    fn severity_of(&self, code: &str) -> LintSeverity {
        self.severity
            .get(code)
            .copied()
            .unwrap_or_else(|| default_severity(code))
    }
}

/// Split a model file into its `---toml` frontmatter and its SQL. The
/// frontmatter is TOML, so no style rule may read or rewrite it. The first
/// part is empty when the file has no complete frontmatter.
fn split_sql(content: &str) -> (&str, &str) {
    content.split_at(rocky_core::models::frontmatter_end(content).unwrap_or(0))
}

/// Lint the SQL of one model file. Returns the enabled findings, positioned
/// in the file, and whether the AST rules were skipped because the SQL did
/// not parse.
fn lint_text(content: &str, settings: &Settings) -> (Vec<StyleFinding>, bool) {
    let (frontmatter, sql) = split_sql(content);
    let report = style_lint::lint_style(sql);
    let lines = frontmatter.matches('\n').count() as u64;
    // The SQL starts on the closing `---` line, after the fence.
    let first_line_col = frontmatter
        .rsplit('\n')
        .next()
        .map_or(0, |l| l.chars().count() as u64);
    let findings = report
        .findings
        .into_iter()
        .filter(|f| settings.enabled(f.code))
        .map(|mut f| {
            if f.line == 1 {
                f.col += first_line_col;
            }
            f.line += lines;
            f
        })
        .collect();
    (findings, report.ast_rules_skipped)
}

/// Fix the SQL of one model file and keep its frontmatter byte for byte.
/// Returns `None` when there is nothing to write, and `Err` with the reason
/// when a fix must not be applied.
fn fix_text(content: &str, settings: &Settings) -> Result<Option<(String, usize)>, &'static str> {
    let (frontmatter, sql) = split_sql(content);
    let (fixed_sql, n) = style_lint::fix_style(sql, &|code| settings.enabled(code));
    if n == 0 || fixed_sql == sql {
        return Ok(None);
    }
    // With no closing `---`, the settings cannot be told apart from the SQL.
    if frontmatter.is_empty() && content.trim_start().starts_with("---toml") {
        return Err("has frontmatter with no closing `---`");
    }
    // A fix must not break a file the parser could read.
    let was_parsable = !style_lint::lint_style(sql).ast_rules_skipped;
    let still_parsable = !style_lint::lint_style(&fixed_sql).ast_rules_skipped;
    if was_parsable && !still_parsable {
        return Err("would stop parsing");
    }
    Ok(Some((format!("{frontmatter}{fixed_sql}"), n)))
}

/// Execute `rocky lint`.
///
/// `paths` are `.sql` files or directories (walked recursively). With no
/// paths the `models` directory is linted.
pub fn run_lint(config_path: &Path, paths: &[PathBuf], fix: bool, json: bool) -> Result<()> {
    let config = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("loading {}", config_path.display()))?;
    let settings = Settings::resolve(&config.map(|c| c.lint).unwrap_or_default())?;

    let output = lint_paths(paths, fix, &settings)?;

    if json {
        print_json(&output)?;
    } else {
        render_text(&output, fix);
    }

    if output.counts.error > 0 {
        std::process::exit(1);
    }
    Ok(())
}

/// The directories the server reads models from, absolute: every
/// transformation pipeline's existing models directory, as the server's own
/// compile reads them (#2011). An explicit `--models`, a project with no such
/// pipeline, or a project whose pipelines the loader refuses (so the compile
/// fell back to `models_dir`) gives `models_dir` alone.
pub(crate) fn served_model_roots(
    config: Option<&rocky_core::config::RockyConfig>,
    config_path: Option<&Path>,
    models_dir: &Path,
    models_dir_is_explicit: bool,
) -> Vec<PathBuf> {
    let mut roots: Vec<PathBuf> = Vec::new();
    if let (false, Some(config), Some(config_path)) = (models_dir_is_explicit, config, config_path)
    {
        // The server compiles the union only when the loader accepts it. A
        // refusal (a model name shared across pipelines, say) makes it compile
        // `models_dir` alone, and these roots must match that compile.
        let has_pipeline = config
            .pipelines
            .values()
            .any(|pipeline| pipeline.as_transformation().is_some());
        let union_loads = has_pipeline
            && rocky_compiler::models_loader::load_transformation_models(config_path, config)
                .is_ok();
        if union_loads {
            for tx in config
                .pipelines
                .values()
                .filter_map(|pipeline| pipeline.as_transformation())
            {
                if let Ok(crate::models_loader::ModelsDir::Present(dir)) =
                    crate::models_loader::locate_models_dir(&tx.models, config_path)
                {
                    roots.push(dir);
                }
            }
        }
    }
    if roots.is_empty() {
        roots.push(models_dir.to_path_buf());
    }
    let mut absolute: Vec<PathBuf> = Vec::new();
    for root in roots {
        let root = std::path::absolute(&root).unwrap_or(root);
        if !absolute.contains(&root) {
            absolute.push(root);
        }
    }
    absolute
}

/// The `rocky lint` report for `paths`, without `--fix`.
///
/// Pure: it reads the `.sql` files under `paths` and rewrites nothing.
/// `relative_to` makes each reported file path relative to that directory,
/// so the report carries no absolute local path.
///
/// # Errors
///
/// An unknown rule code in `[lint]`, or a path that cannot be read.
pub(crate) fn lint_report(
    lint: &LintConfig,
    paths: &[PathBuf],
    relative_to: &Path,
) -> Result<LintOutput> {
    let settings = Settings::resolve(lint)?;
    lint_paths_displayed(paths, false, &settings, Some(relative_to))
}

fn lint_paths(paths: &[PathBuf], fix: bool, settings: &Settings) -> Result<LintOutput> {
    lint_paths_displayed(paths, fix, settings, None)
}

fn lint_paths_displayed(
    paths: &[PathBuf],
    fix: bool,
    settings: &Settings,
    relative_to: Option<&Path>,
) -> Result<LintOutput> {
    let default_root = [PathBuf::from("models")];
    let roots: &[PathBuf] = if paths.is_empty() {
        &default_root
    } else {
        paths
    };
    let files = collect_sql_files(roots)?;

    let mut findings = Vec::new();
    let mut counts = LintCounts::default();
    let mut fixed = 0;
    let mut files_fixed = Vec::new();
    let mut ast_rules_skipped = Vec::new();

    for file in &files {
        let display = match relative_to {
            // A file outside the root keeps only its name: never an
            // absolute local path.
            Some(root) => match file.strip_prefix(root) {
                Ok(relative) => relative.display().to_string(),
                Err(_) => file
                    .file_name()
                    .map_or_else(String::new, |n| n.to_string_lossy().into_owned()),
            },
            None => file.display().to_string(),
        };
        let mut sql =
            std::fs::read_to_string(file).with_context(|| format!("reading {display}"))?;

        if fix {
            match fix_text(&sql, settings) {
                Ok(Some((fixed_content, n))) => {
                    rocky_core::staged_file::replace_file(file, fixed_content.as_bytes())
                        .with_context(|| format!("writing {display}"))?;
                    fixed += n;
                    files_fixed.push(display.clone());
                    sql = fixed_content;
                }
                Ok(None) => {}
                Err(reason) => eprintln!("skipped fix: {display} {reason}"),
            }
        }

        let (file_findings, skipped) = lint_text(&sql, settings);
        if skipped {
            ast_rules_skipped.push(display.clone());
        }
        for f in file_findings {
            let severity = settings.severity_of(f.code);
            match severity {
                LintSeverity::Error => counts.error += 1,
                LintSeverity::Warning => counts.warning += 1,
                LintSeverity::Info => counts.info += 1,
            }
            let info = style_lint::rule_info(f.code);
            findings.push(LintFinding {
                code: f.code.to_string(),
                rule: info.map_or_else(String::new, |r| r.name.to_string()),
                severity,
                file: display.clone(),
                line: f.line,
                col: f.col,
                message: f.message,
                hint: f.hint,
                fixable: info.is_some_and(|r| r.fixable),
            });
        }
    }

    Ok(LintOutput {
        findings,
        counts,
        fixed,
        files_fixed,
        ast_rules_skipped,
        ..LintOutput::new(files.len())
    })
}

fn render_text(out: &LintOutput, fix: bool) {
    for f in &out.findings {
        let level = match f.severity {
            LintSeverity::Error => "error",
            LintSeverity::Warning => "warning",
            LintSeverity::Info => "info",
        };
        println!(
            "{}:{}:{}: {level}[{}] {}",
            f.file, f.line, f.col, f.code, f.message
        );
        println!("    hint: {}", f.hint);
    }
    for file in &out.ast_rules_skipped {
        eprintln!("note: {file} did not parse; S001, S003 and S004 were skipped");
    }
    if fix {
        println!(
            "fixed {} finding(s) in {} file(s)",
            out.fixed,
            out.files_fixed.len()
        );
    }
    let fixable = out.findings.iter().filter(|f| f.fixable).count();
    println!(
        "{} file(s) checked: {} error(s), {} warning(s), {} info",
        out.files_checked, out.counts.error, out.counts.warning, out.counts.info
    );
    if fixable > 0 && !fix {
        println!("{fixable} finding(s) can be fixed with `rocky lint --fix`");
    }
}

// ---------------------------------------------------------------------------
// File discovery
// ---------------------------------------------------------------------------

fn collect_sql_files(roots: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for root in roots {
        if root.is_file() {
            if root.extension().is_some_and(|e| e == "sql") {
                files.push(root.clone());
            }
        } else if root.is_dir() {
            walk_dir(root, &mut files)?;
        } else {
            bail!("path does not exist: {}", root.display());
        }
    }
    files.sort();
    files.dedup();
    Ok(files)
}

fn walk_dir(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = entry?.path();
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if path.is_dir() {
            if !name.starts_with('.') && name != "target" && name != "node_modules" {
                walk_dir(&path, out)?;
            }
        } else if path.extension().is_some_and(|e| e == "sql") {
            out.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Settings {
        Settings::resolve(&LintConfig::default()).unwrap()
    }

    fn write(dir: &Path, name: &str, body: &str) -> PathBuf {
        let p = dir.join(name);
        std::fs::write(&p, body).unwrap();
        p
    }

    /// A rewrite that cannot complete leaves the file whole (#3282). A
    /// read-only directory stands in for the full disk: an in-place write
    /// would succeed there, a staged one cannot.
    #[cfg(unix)]
    #[test]
    fn a_failed_fix_leaves_the_file_whole() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("m.sql");
        std::fs::write(&file, "SELECT 1 AS id  \n").unwrap();
        let mode = |m| std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(m));
        mode(0o555).unwrap();
        // Root writes into a read-only directory anyway.
        let root = std::fs::File::create(dir.path().join("probe")).is_ok();
        let result = lint_paths(std::slice::from_ref(&file), true, &defaults());
        mode(0o755).unwrap();
        if !root {
            assert!(result.is_err());
            assert_eq!(
                std::fs::read_to_string(&file).unwrap(),
                "SELECT 1 AS id  \n"
            );
        }
    }

    #[test]
    fn reports_position_severity_and_counts() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "m.sql",
            "SELECT a.x, y FROM a JOIN b ON a.k = b.k  \n",
        );
        let out = lint_paths(&[dir.path().to_path_buf()], false, &defaults()).unwrap();
        let codes: Vec<&str> = out.findings.iter().map(|f| f.code.as_str()).collect();
        assert_eq!(codes, ["S001", "S002", "S006"]);
        assert_eq!(out.counts.warning, 3);
        assert_eq!(out.counts.error, 0);
        assert!(out.findings.iter().all(|f| f.line == 1 && f.col > 0));
        assert!(out.findings.iter().any(|f| f.fixable));
        assert_eq!(out.files_checked, 1);
    }

    #[test]
    fn disable_and_severity_come_from_config() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "m.sql", "SELECT * FROM t  \n");
        let config: LintConfig = toml::from_str(
            r#"
            disable = ["s006"]
            [severity]
            S003 = "error"
            "#,
        )
        .unwrap();
        let settings = Settings::resolve(&config).unwrap();
        let out = lint_paths(&[dir.path().to_path_buf()], false, &settings).unwrap();
        assert_eq!(out.findings.len(), 1);
        assert_eq!(out.findings[0].code, "S003");
        assert_eq!(out.findings[0].severity, LintSeverity::Error);
        assert_eq!(out.counts.error, 1);
    }

    #[test]
    fn unknown_rule_in_config_is_an_error() {
        let config: LintConfig = toml::from_str(r#"disable = ["S999"]"#).unwrap();
        let err = Settings::resolve(&config).err().unwrap().to_string();
        assert!(err.contains("S999"), "{err}");
        let config: LintConfig = toml::from_str("[severity]\nX1 = \"error\"").unwrap();
        assert!(Settings::resolve(&config).is_err());
    }

    #[test]
    fn fix_rewrites_mechanical_rules_and_keeps_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let p = write(
            dir.path(),
            "m.sql",
            "select a.x, b.y\nFROM a JOIN b ON a.k = b.k  \n",
        );
        let out = lint_paths(std::slice::from_ref(&p), true, &defaults()).unwrap();
        assert_eq!(
            std::fs::read_to_string(&p).unwrap(),
            "SELECT a.x, b.y\nFROM a INNER JOIN b ON a.k = b.k\n"
        );
        assert_eq!(out.fixed, 3);
        assert_eq!(out.files_fixed.len(), 1);
        assert!(out.findings.is_empty());
    }

    #[test]
    fn fix_leaves_report_only_findings_and_disabled_rules() {
        let dir = tempfile::tempdir().unwrap();
        let p = write(
            dir.path(),
            "m.sql",
            "SELECT * FROM a JOIN b ON a.k = b.k \n",
        );
        let config: LintConfig = toml::from_str(r#"disable = ["S002"]"#).unwrap();
        let settings = Settings::resolve(&config).unwrap();
        let out = lint_paths(std::slice::from_ref(&p), true, &settings).unwrap();
        assert_eq!(
            std::fs::read_to_string(&p).unwrap(),
            "SELECT * FROM a JOIN b ON a.k = b.k\n"
        );
        let codes: Vec<&str> = out.findings.iter().map(|f| f.code.as_str()).collect();
        assert_eq!(codes, ["S003"]);
    }

    #[test]
    fn clean_file_has_no_findings_and_is_not_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let sql =
            "SELECT o.id, i.amount\nFROM orders AS o\nINNER JOIN items AS i ON o.id = i.order_id\n";
        let p = write(dir.path(), "m.sql", sql);
        let out = lint_paths(std::slice::from_ref(&p), true, &defaults()).unwrap();
        assert!(out.findings.is_empty());
        assert_eq!(out.fixed, 0);
        assert_eq!(std::fs::read_to_string(&p).unwrap(), sql);
    }

    #[test]
    fn unparsable_file_still_gets_text_rules() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "m.sql", "SELECT FROM WHERE (  \n");
        let out = lint_paths(&[dir.path().to_path_buf()], false, &defaults()).unwrap();
        assert_eq!(out.ast_rules_skipped.len(), 1);
        assert!(out.findings.iter().any(|f| f.code == "S006"));
    }

    #[test]
    fn missing_path_is_an_error_and_non_sql_is_ignored() {
        assert!(lint_paths(&[PathBuf::from("/nonexistent/models")], false, &defaults()).is_err());
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "m.rocky", "from t  \n");
        write(dir.path(), "m.toml", "name = 'x'  \n");
        let out = lint_paths(&[dir.path().to_path_buf()], false, &defaults()).unwrap();
        assert_eq!(out.files_checked, 0);
    }

    /// Control: the playground models read their columns through aliases, so
    /// `S001` must stay silent on them. Every `S002` must sit on a real bare
    /// `JOIN`, and `--fix` must leave every file parsable and clean.
    #[test]
    fn playground_models_have_no_false_positives() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/playground");
        let mut files = Vec::new();
        collect_models(&root, &mut files);
        assert!(files.len() > 10, "found only {} model files", files.len());
        let settings = defaults();
        let mut bad = Vec::new();
        for f in &files {
            let sql = std::fs::read_to_string(f).unwrap();
            let (findings, skipped) = lint_text(&sql, &settings);
            for finding in &findings {
                let line = sql.lines().nth(finding.line as usize - 1).unwrap_or("");
                let at: String = line.chars().skip(finding.col as usize - 1).collect();
                let ok = match finding.code {
                    "S001" => false,
                    "S002" => at.to_ascii_lowercase().starts_with("join"),
                    _ => true,
                };
                if !ok {
                    bad.push(format!(
                        "{}:{}:{} {}",
                        f.display(),
                        finding.line,
                        finding.col,
                        finding.code
                    ));
                }
            }
            let fixed = match fix_text(&sql, &settings) {
                Ok(Some((fixed, _))) => fixed,
                Ok(None) => sql.clone(),
                Err(reason) => panic!("{}: {reason}", f.display()),
            };
            let (after, after_skipped) = lint_text(&fixed, &settings);
            if after_skipped != skipped || after.iter().any(|f| !f.fix.is_empty()) {
                bad.push(format!("{}: fix is not clean", f.display()));
            }
        }
        assert!(bad.is_empty(), "unexpected findings:\n{}", bad.join("\n"));
    }

    fn collect_models(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if name == "target" || name.starts_with('.') {
                    continue;
                }
                if name == "models" {
                    let _ = walk_dir(&p, out);
                } else {
                    collect_models(&p, out);
                }
            }
        }
    }

    /// `--fix` rewrote frontmatter keys that are also SQL keywords, so the
    /// loader ignored them (#3281).
    #[test]
    fn fix_leaves_frontmatter_byte_for_byte() {
        let frontmatter = "---toml\nname = \"m\"  \ngroup = \"ingest\"\n\
                           [target]\ntable = \"t\"\t# join on\n---";
        let body = "\nSELECT a.id FROM a join b ON a.k = b.k  \n";
        let content = format!("{frontmatter}{body}");
        let (fixed, n) = fix_text(&content, &defaults()).unwrap().unwrap();
        assert_eq!(
            fixed,
            format!("{frontmatter}\nSELECT a.id FROM a INNER JOIN b ON a.k = b.k\n")
        );
        // `inner` and the trim, then both words recased to the SQL's style.
        assert_eq!(n, 4);
    }

    #[test]
    fn findings_keep_their_position_in_the_file() {
        let content = "---toml\nname = \"m\"\n---\n\nSELECT *\nFROM t\n";
        let (findings, skipped) = lint_text(content, &defaults());
        assert!(!skipped, "the frontmatter must not reach the parser");
        let at: Vec<_> = findings.iter().map(|f| (f.code, f.line, f.col)).collect();
        assert_eq!(at, [("S003", 5, 8)]);
        // SQL on the closing fence line: the column counts the fence.
        let (findings, _) = lint_text("---toml\n---SELECT * FROM t", &defaults());
        assert_eq!((findings[0].line, findings[0].col), (2, 11));
    }

    #[test]
    fn fix_refuses_frontmatter_with_no_closing_fence() {
        let content = "---toml\ngroup = \"ingest\"\nSELECT 1 AS id  \n";
        assert!(fix_text(content, &defaults()).is_err());
    }

    #[test]
    fn served_roots_fall_back_to_models_dir_when_the_loader_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for sub in ["models", "other"] {
            std::fs::create_dir_all(root.join(sub)).unwrap();
            std::fs::write(root.join(sub).join("dup.sql"), "SELECT 1 AS id\n").unwrap();
            std::fs::write(
                root.join(sub).join("dup.toml"),
                "name = \"dup\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"w\"\nschema = \"s\"\ntable = \"dup\"\n",
            )
            .unwrap();
        }
        let config_path = root.join("rocky.toml");
        let toml = |extra: &str| {
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target.governance]\nauto_create_schemas = true\n\n{extra}"
            )
        };
        let second = "[pipeline.q]\ntype = \"transformation\"\nmodels = \"other/**\"\n\n\
                      [pipeline.q.target.governance]\nauto_create_schemas = true\n";
        let models_dir = root.join("models");

        std::fs::write(&config_path, toml(second)).unwrap();
        let config = rocky_core::config::load_optional_project_config(Some(&config_path))
            .unwrap()
            .unwrap();
        // The same model name in two pipelines: the loader refuses.
        assert_eq!(
            served_model_roots(Some(&config), Some(&config_path), &models_dir, false),
            [std::path::absolute(&models_dir).unwrap()]
        );
        // Without the clash both roots are served.
        std::fs::remove_file(root.join("other").join("dup.sql")).unwrap();
        std::fs::remove_file(root.join("other").join("dup.toml")).unwrap();
        std::fs::write(root.join("other").join("solo.sql"), "SELECT 2 AS id\n").unwrap();
        std::fs::write(
            root.join("other").join("solo.toml"),
            "name = \"solo\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"w\"\nschema = \"s\"\ntable = \"solo\"\n",
        )
        .unwrap();
        assert_eq!(
            served_model_roots(Some(&config), Some(&config_path), &models_dir, false).len(),
            2
        );
    }
}
