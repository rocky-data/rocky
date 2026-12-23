//! `POST /api/v1/jobs/diff` and `POST /api/v1/jobs/lineage_diff` on the real
//! binary, end to end.
//!
//! The in-process tests in `rocky-cli` cannot run a job: there the job's
//! subprocess is `current_exe`, which is the test harness. Here the server is
//! the real `rocky`, so the diff job runs the real `rocky ci-diff` as its
//! child. Three claims:
//!
//! - the job's `result` is the CLI's own `rocky ci-diff` output, byte for byte
//!   once parsed, on a git fixture with a dropped column;
//! - every `git` the job starts sees `GIT_OPTIONAL_LOCKS=0`, even though the
//!   server itself runs without it (a `git` shim on `PATH` records what each
//!   call saw);
//! - the job changes nothing under the project, `.git` included: every file is
//!   hashed before and after. That covers `.rocky/traces`, the git index, and
//!   an uncommitted `data/seed.sql` whose `COPY ... TO` would write a file if
//!   the job ran it (the job reads the seed from `HEAD`);
//! - in a partial clone a missing object fails the job and fetches nothing;
//! - the lineage-diff job holds to the same three rules, and its `result` is
//!   the CLI's own `rocky lineage-diff` output.

#![cfg(unix)]

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn rocky() -> Command {
    Command::new(env!("CARGO_BIN_EXE_rocky"))
}

/// A child process that is killed when the test ends, pass or fail.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// One HTTP/1.0 request: the status line and the body.
fn http(port: u16, method: &str, path: &str, body: &str) -> (String, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("read timeout");
    write!(
        stream,
        "{method} {path} HTTP/1.0\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .expect("request");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("response");
    let text = String::from_utf8(raw).expect("utf-8 response");
    let (head, body) = text.split_once("\r\n\r\n").expect("a header/body split");
    (
        head.lines().next().unwrap_or("").to_string(),
        body.to_string(),
    )
}

/// A hash of every file under `root`, `.git` included, by relative path.
fn tree_hash(root: &Path) -> std::collections::BTreeMap<PathBuf, u64> {
    use std::hash::{Hash, Hasher};
    fn walk(dir: &Path, root: &Path, out: &mut std::collections::BTreeMap<PathBuf, u64>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, root, out);
            } else if let Ok(bytes) = std::fs::read(&path) {
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                bytes.hash(&mut hasher);
                out.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    hasher.finish(),
                );
            }
        }
    }
    let mut out = std::collections::BTreeMap::new();
    walk(root, root, &mut out);
    out
}

/// The paths whose bytes differ between two tree hashes, or exist in one only.
fn changed_paths(
    before: &std::collections::BTreeMap<PathBuf, u64>,
    after: &std::collections::BTreeMap<PathBuf, u64>,
) -> Vec<PathBuf> {
    before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .cloned()
        .collect()
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A playground project in a git repository with two commits: the second
/// drops `first_order` from `revenue_summary`.
fn project_with_a_dropped_column(dir: &Path) -> PathBuf {
    let root = dir.join("project");
    let out = rocky()
        .args(["playground", root.to_str().unwrap()])
        .output()
        .expect("spawn rocky playground");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    git(&root, &["init", "-q", "-b", "main"]);
    git(&root, &["config", "user.email", "tester@example.com"]);
    git(&root, &["config", "user.name", "Tester"]);
    git(&root, &["config", "commit.gpgsign", "false"]);
    git(&root, &["add", "."]);
    git(&root, &["commit", "-q", "-m", "base"]);
    let model = root.join("models").join("revenue_summary.sql");
    let sql = std::fs::read_to_string(&model).expect("the model");
    let edited = sql.replace(",\n    first_order\n", "\n");
    assert_ne!(sql, edited, "the fixture edit must change the model");
    std::fs::write(&model, edited).expect("edit the model");
    git(&root, &["commit", "-q", "-am", "drop first_order"]);
    root
}

/// A `git` on `PATH` that records the `GIT_OPTIONAL_LOCKS` each call sees,
/// then runs the real git. Returns the directory to put on `PATH` and the log.
fn git_shim(dir: &Path) -> (PathBuf, PathBuf) {
    let real = Command::new("sh")
        .args(["-c", "command -v git"])
        .output()
        .expect("find git");
    let real = String::from_utf8(real.stdout).unwrap().trim().to_string();
    assert!(!real.is_empty(), "git must be on PATH");
    let bin = dir.join("shim");
    std::fs::create_dir_all(&bin).unwrap();
    let log = dir.join("git-env.log");
    let script = format!(
        "#!/bin/sh\necho \"${{GIT_OPTIONAL_LOCKS-unset}}\" >> '{}'\nexec '{real}' \"$@\"\n",
        log.display()
    );
    let shim = bin.join("git");
    std::fs::write(&shim, script).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
    (bin, log)
}

fn serve(dir: &Path, root: &Path, shim: &Path) -> (Server, u16) {
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port();
    let path = format!(
        "{}:{}",
        shim.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let server = Server(
        rocky()
            .current_dir(dir)
            .env("PATH", path)
            .env_remove("GIT_OPTIONAL_LOCKS")
            .env_remove("ROCKY_SERVE_TOKEN")
            .env_remove("ROCKY_SERVE_TOKEN_SCOPE")
            .env_remove("ROCKY_SERVE_TOKEN_FILE")
            .args([
                "--config",
                root.join("rocky.toml").to_str().unwrap(),
                "--state-path",
                dir.join("state.redb").to_str().unwrap(),
                "serve",
                "--models",
                root.join("models").to_str().unwrap(),
                "--port",
                &port.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn rocky serve"),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if common::serve_health_ok(port) {
            break;
        }
        assert!(Instant::now() < deadline, "rocky serve did not come up");
        std::thread::sleep(Duration::from_millis(200));
    }
    (server, port)
}

/// Submit a diff job and wait for its terminal record.
fn diff_job(port: u16, body: &str) -> serde_json::Value {
    job_of_kind(port, "diff", "/api/v1/jobs/diff", body)
}

/// Submit a job of `kind` at `route` and wait for its terminal record.
fn job_of_kind(port: u16, kind: &str, route: &str, body: &str) -> serde_json::Value {
    let (status, response) = http(port, "POST", route, body);
    assert!(status.contains("202"), "{status}: {response}");
    let job_id = serde_json::from_str::<serde_json::Value>(&response).unwrap()["job_id"]
        .as_str()
        .expect("a job id")
        .to_string();
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (status, body) = http(port, "GET", &format!("/api/v1/jobs/{job_id}"), "");
        assert!(status.contains("200"), "{status}: {body}");
        let job: serde_json::Value = serde_json::from_str(&body).unwrap();
        if job["state"] != "running" && job["state"] != "queued" {
            assert_eq!(job["kind"], kind, "{body}");
            return job;
        }
        assert!(Instant::now() < deadline, "the diff job never finished");
        std::thread::sleep(Duration::from_millis(250));
    }
}

#[test]
fn the_diff_job_returns_the_cli_output_and_runs_every_git_without_optional_locks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = project_with_a_dropped_column(dir.path());
    let (shim, log) = git_shim(dir.path());
    let (server, port) = serve(dir.path(), &root, &shim);

    // An uncommitted seed that writes a file when it runs. The job must read
    // the seed from HEAD, so it never runs this one.
    let leaked = root.join("leaked.csv");
    let seed = root.join("data").join("seed.sql");
    let mut text = std::fs::read_to_string(&seed).expect("the seed");
    text.push_str(&format!(
        "\nCOPY (SELECT 1 AS x) TO '{}' (FORMAT CSV);\n",
        leaked.display()
    ));
    std::fs::write(&seed, text).unwrap();

    // Start from an empty log: only the job's own git calls count.
    std::fs::write(&log, "").unwrap();
    let before = tree_hash(&root);
    let job = diff_job(port, r#"{"base":"HEAD~1","semantic":true}"#);
    assert_eq!(job["state"], "succeeded", "{job}");
    let after = tree_hash(&root);
    assert_eq!(
        changed_paths(&before, &after),
        Vec::<PathBuf>::new(),
        "the job wrote under the project"
    );
    assert!(!leaked.exists(), "the job ran the uncommitted seed");

    // Read before the CLI runs below: only the job's own git calls are in the
    // log now. A job that lost the env would log `unset` here.
    let seen = std::fs::read_to_string(&log).expect("the git log");
    let lines: Vec<&str> = seen.lines().collect();
    assert!(!lines.is_empty(), "the job ran no git command");
    assert!(
        lines.iter().all(|line| *line == "0"),
        "a git command ran without GIT_OPTIONAL_LOCKS=0: {lines:?}"
    );

    let cli = rocky()
        .current_dir(&root)
        .args([
            "--output",
            "json",
            "--config",
            root.join("rocky.toml").to_str().unwrap(),
            "--state-path",
            dir.path().join("state.redb").to_str().unwrap(),
            "ci-diff",
            "HEAD~1",
            "--models",
            root.join("models").to_str().unwrap(),
            "--semantic",
        ])
        .output()
        .expect("spawn rocky ci-diff");
    assert!(
        cli.status.success(),
        "{}",
        String::from_utf8_lossy(&cli.stderr)
    );
    let cli: serde_json::Value = serde_json::from_slice(&cli.stdout).expect("ci-diff JSON");
    assert_eq!(job["result"], cli, "the job result is the CLI's output");
    let models = cli["models"].as_array().expect("models");
    assert!(
        models.iter().any(|m| m["model_name"] == "revenue_summary"),
        "the fixture must show the dropped column: {cli}"
    );

    assert!(
        !root.join(".git").join("index.lock").exists(),
        "the diff left a git index lock"
    );
    drop(server);
}

#[test]
fn a_partial_clone_missing_object_fails_the_job_and_fetches_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let source = project_with_a_dropped_column(dir.path());
    git(&source, &["config", "uploadpack.allowFilter", "true"]);
    git(
        &source,
        &["config", "uploadpack.allowAnySHA1InWant", "true"],
    );
    let clone = dir.path().join("clone");
    git(
        dir.path(),
        &[
            "clone",
            "-q",
            "--filter=blob:none",
            &format!("file://{}", source.display()),
            clone.to_str().unwrap(),
        ],
    );
    let (shim, _log) = git_shim(dir.path());
    let (server, port) = serve(dir.path(), &clone, &shim);

    let before = tree_hash(&clone);
    let job = diff_job(port, r#"{"base":"HEAD~1"}"#);
    assert_eq!(job["state"], "failed", "{job}");
    let error = job["error"].as_str().unwrap_or_default();
    assert!(error.contains("partial clone"), "{job}");
    assert_eq!(
        changed_paths(&before, &tree_hash(&clone)),
        Vec::<PathBuf>::new(),
        "the job fetched or wrote under the clone"
    );
    drop(server);
}

#[test]
fn the_lineage_diff_job_returns_the_cli_output_and_writes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = project_with_a_dropped_column(dir.path());
    let (shim, log) = git_shim(dir.path());
    let (server, port) = serve(dir.path(), &root, &shim);

    // `semantic` is a `diff` field only: refused before any job starts.
    let (status, body) = http(
        port,
        "POST",
        "/api/v1/jobs/lineage_diff",
        r#"{"base":"HEAD~1","semantic":true}"#,
    );
    assert!(status.contains("400"), "{status}: {body}");
    assert!(body.contains("semantic"), "{body}");

    // The same uncommitted, file-writing seed as the diff test above.
    let leaked = root.join("leaked.csv");
    let seed = root.join("data").join("seed.sql");
    let mut text = std::fs::read_to_string(&seed).expect("the seed");
    text.push_str(&format!(
        "\nCOPY (SELECT 1 AS x) TO '{}' (FORMAT CSV);\n",
        leaked.display()
    ));
    std::fs::write(&seed, text).unwrap();

    std::fs::write(&log, "").unwrap();
    let before = tree_hash(&root);
    let job = job_of_kind(
        port,
        "lineage_diff",
        "/api/v1/jobs/lineage_diff",
        r#"{"base":"HEAD~1"}"#,
    );
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(
        changed_paths(&before, &tree_hash(&root)),
        Vec::<PathBuf>::new(),
        "the job wrote under the project"
    );
    assert!(!leaked.exists(), "the job ran the uncommitted seed");

    let seen = std::fs::read_to_string(&log).expect("the git log");
    let lines: Vec<&str> = seen.lines().collect();
    assert!(!lines.is_empty(), "the job ran no git command");
    assert!(
        lines.iter().all(|line| *line == "0"),
        "a git command ran without GIT_OPTIONAL_LOCKS=0: {lines:?}"
    );

    // The job reads the seed from HEAD; the CLI must too, or the two would
    // compare different source types.
    let cli = rocky()
        .current_dir(&root)
        .args([
            "--output",
            "json",
            "--config",
            root.join("rocky.toml").to_str().unwrap(),
            "--state-path",
            dir.path().join("state.redb").to_str().unwrap(),
            "lineage-diff",
            "HEAD~1",
            "--models",
            root.join("models").to_str().unwrap(),
            "--seed-from-head",
        ])
        .output()
        .expect("spawn rocky lineage-diff");
    assert!(
        cli.status.success(),
        "{}",
        String::from_utf8_lossy(&cli.stderr)
    );
    let cli: serde_json::Value = serde_json::from_slice(&cli.stdout).expect("lineage-diff JSON");
    assert_eq!(job["result"], cli, "the job result is the CLI's output");
    assert_eq!(cli["command"], "lineage-diff", "{cli}");
    assert_eq!(cli["base_ref"], "HEAD~1", "{cli}");
    assert_eq!(cli["head_ref"], "HEAD", "{cli}");
    let removed = cli["results"]
        .as_array()
        .expect("results")
        .iter()
        .filter(|r| r["model_name"] == "revenue_summary")
        .flat_map(|r| r["column_changes"].as_array().cloned().unwrap_or_default())
        .any(|c| c["column_name"] == "first_order" && c["change_type"] == "removed");
    assert!(removed, "the fixture must show the dropped column: {cli}");

    assert!(
        !root.join(".git").join("index.lock").exists(),
        "the lineage diff left a git index lock"
    );
    drop(server);
}
