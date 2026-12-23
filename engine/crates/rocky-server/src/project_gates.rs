//! The per-model-target checks of `rocky compile`, for `rocky serve` and
//! `rocky lsp`.
//!
//! `rocky compile` judges each model against the warehouses of the pipelines
//! that load it (E042/E043, E044, E049, E051, E053, E054). Those checks need
//! the adapter registry, which lives in `rocky-cli`; this crate stays
//! adapter-free (the `rocky-lsp` binary links only this crate). So the checks
//! are one function in `rocky-cli` that the `rocky` binary installs here
//! before it starts `serve` or `lsp`. Every compile in this crate then runs
//! its result through [`apply_project_gates`], the single call site that
//! reaches that function.
//!
//! With nothing installed (the standalone `rocky-lsp` binary, unit tests) the
//! compile result is left as the compiler produced it.
//!
//! `rocky ci` calls the same `rocky-cli` function directly, through the gate
//! hook of `rocky_engine::test_runner::TestRunInputs`.

use std::path::Path;
use std::sync::OnceLock;

use rocky_compiler::compile::CompileResult;
use rocky_core::config::RockyConfig;

/// The form the caller wants the models' SQL left in. The compile result
/// handed to the checks always holds the authored text (compile with
/// `preserve_authored_sql: true`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelSqlForm {
    /// Keep the authored text.
    Authored,
    /// Inline ephemeral upstreams as CTEs after the checks that read authored
    /// SQL (the statement `rocky run` sends).
    Inlined,
}

/// The installed checks: the compile result to extend, the loaded
/// `rocky.toml`, its path, and the form to leave the SQL in.
pub type ProjectGates = fn(&mut CompileResult, &RockyConfig, &Path, ModelSqlForm);

static INSTALLED: OnceLock<ProjectGates> = OnceLock::new();

/// Install the checks for this process. The first call wins.
pub fn install_project_gates(gates: ProjectGates) {
    let _ = INSTALLED.set(gates);
}

/// Run the installed checks over `result`. A no-op when none are installed,
/// and returns `false`: the SQL was not touched.
pub(crate) fn apply_project_gates(
    result: &mut CompileResult,
    config: &RockyConfig,
    config_path: &Path,
    sql: ModelSqlForm,
) -> bool {
    let Some(gates) = INSTALLED.get() else {
        return false;
    };
    gates(result, config, config_path, sql);
    true
}
