//! A DuckDB project whose SQL only reads correctly with DuckDB's rules
//! (#3009): DuckDB nests comments, so `down` reads `FROM up`. Read with no
//! warehouse's rules, the SQL stops at `FROM` and `down` does not compile.
//!
//! Each reader's test fails when that reader drops the project's dialects.

use std::path::{Path, PathBuf};
use std::process::Command;

use rocky_core::breaking_change::{BreakingChange, BreakingFinding, BreakingSeverity};

pub(crate) const NESTED_SQL: &str = "SELECT id FROM /* /* */ -- */ up\n";

pub(crate) struct Fixture {
    pub dir: tempfile::TempDir,
    pub config: PathBuf,
    pub models: PathBuf,
    pub state: PathBuf,
}

impl Fixture {
    pub(crate) fn dialects(&self) -> rocky_compiler::operand_check::TargetDialects {
        super::compile::target_dialects_at(&self.config)
    }

    pub(crate) fn config(&self) -> rocky_core::config::RockyConfig {
        rocky_core::config::load_rocky_config(&self.config).expect("fixture config")
    }
}

fn write_model(models: &Path, name: &str, sql: &str) {
    std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
    std::fs::write(
        models.join(format!("{name}.toml")),
        format!(
            "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
        ),
    )
    .unwrap();
}

/// `extra` is appended to `rocky.toml`.
pub(crate) fn fixture_with(extra: &str) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("rocky.toml");
    std::fs::write(
        &config,
        format!(
            "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n\n\
             [pipeline.main]\ntype = \"transformation\"\n\n\
             [pipeline.main.target]\nadapter = \"default\"\n{extra}"
        ),
    )
    .unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir(&models).unwrap();
    write_model(&models, "up", "SELECT 1 AS id\n");
    write_model(&models, "down", NESTED_SQL);
    let state = dir.path().join("state.redb");
    Fixture {
        dir,
        config,
        models,
        state,
    }
}

pub(crate) fn fixture() -> Fixture {
    fixture_with("")
}

/// `down` and `leaf` for [`cycle_fixture_with`]. DuckDB reads the second line
/// of `down` as one comment. Read with no warehouse's rules, its `UNION ALL`
/// reads `leaf`, which reads `down`: a cycle, so the project does not compile.
const CYCLE_SQL: &str = "SELECT id FROM up\n/* /* */ UNION ALL SELECT id FROM leaf -- */\n";

/// [`fixture_with`] for a reader whose only visible failure is a compile that
/// errors. [`fixture_with`]'s own project still returns from a compile that
/// reads it wrong.
pub(crate) fn cycle_fixture_with(extra: &str) -> Fixture {
    let fixture = fixture_with(extra);
    write_model(&fixture.models, "down", CYCLE_SQL);
    write_model(&fixture.models, "leaf", "SELECT id FROM down\n");
    fixture
}

/// The fixture as one commit, then `down` gains a column in the working tree.
pub(crate) fn committed_fixture() -> Fixture {
    let fixture = fixture();
    commit(&fixture);
    std::fs::write(
        fixture.models.join("down.sql"),
        "SELECT id, 2 AS extra FROM /* /* */ -- */ up\n",
    )
    .unwrap();
    fixture
}

/// The fixture with two more models that cast `up.id`, as one commit. Then
/// `narrowed` goes from `BIGINT` to `INT` and `unchanged` stays as it is.
/// `down` is plain SQL here, so a base read with default dialects still
/// compiles and the types are what differ.
pub(crate) fn narrowed_cast_fixture() -> Fixture {
    let fixture = fixture();
    write_model(&fixture.models, "down", "SELECT id FROM up\n");
    write_model(
        &fixture.models,
        "narrowed",
        "SELECT CAST(id AS BIGINT) AS id FROM up\n",
    );
    write_model(
        &fixture.models,
        "unchanged",
        "SELECT CAST(id AS INT) AS id FROM up\n",
    );
    commit(&fixture);
    std::fs::write(
        fixture.models.join("narrowed.sql"),
        "SELECT CAST(id AS INT) AS id FROM up\n",
    )
    .unwrap();
    fixture
}

/// The edit itself is reported as a changed SQL body, for `narrowed` only.
/// Every other finding comes from the types: [`narrowed_cast_fixture`] must
/// give one breaking type change on `narrowed` and nothing on `unchanged`.
pub(crate) fn assert_only_the_narrowing(findings: &[BreakingFinding]) {
    let typed: Vec<_> = findings
        .iter()
        .filter(|f| !matches!(f.change, BreakingChange::SqlBodyChanged { .. }))
        .collect();
    assert!(
        matches!(
            typed.as_slice(),
            [finding]
                if finding.severity == BreakingSeverity::Breaking
                    && matches!(
                        &finding.change,
                        BreakingChange::ColumnTypeChanged { model, .. }
                            if model.ends_with("narrowed")
                    )
        ),
        "{findings:?}"
    );
}

fn commit(fixture: &Fixture) {
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(fixture.dir.path())
            .output()
            .expect("git command must run");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "t@example.com"]);
    git(&["config", "user.name", "t"]);
    git(&["config", "commit.gpgsign", "false"]);
    git(&["add", "-A"]);
    git(&["commit", "-q", "-m", "base"]);
}

/// Cwd is process-wide, and some gates run git from it, so a test that moves
/// it holds this lock. A poisoned mutex is fine to ignore: the panicked test
/// already restored cwd, or failed before changing it.
pub(crate) fn cwd_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Run `body` with the process in the fixture's directory.
pub(crate) fn in_dir<T>(dir: &Path, body: impl FnOnce() -> T) -> T {
    let _guard = cwd_lock();
    let saved = std::env::current_dir().unwrap();
    std::env::set_current_dir(dir).unwrap();
    let out = body();
    std::env::set_current_dir(saved).unwrap();
    out
}
