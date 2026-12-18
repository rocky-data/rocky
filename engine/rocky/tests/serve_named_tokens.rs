//! `rocky serve --token-file` on the real binary: the class and the name of
//! the token behind a job.
//!
//! The in-process tests in `rocky-cli` check the job child's environment.
//! Here the child is the real `rocky apply` and `rocky run`, so this file
//! shows what reaches the decision ledger and the job record.

#![cfg(unix)]

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

/// Two well-formed secrets and their SHA-256 digests, made once with
/// `openssl`: the recipe the docs give.
const ALICE: &str = "rocky_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BOT: &str = "rocky_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn rocky() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocky"));
    for name in [
        "ROCKY_SERVE_TOKEN",
        "ROCKY_SERVE_TOKEN_SCOPE",
        "ROCKY_SERVE_TOKEN_FILE",
        "ROCKY_SESSION_SOURCE",
        "ROCKY_PRINCIPAL_ID",
        "ROCKY_PRINCIPAL",
    ] {
        command.env_remove(name);
    }
    command
}

fn ok(out: Output) -> Output {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

/// The digest of `secret`, by the command the docs give operators.
fn digest(secret: &str) -> String {
    let mut child = Command::new("openssl")
        .args(["dgst", "-sha256", "-r"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn openssl");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(secret.as_bytes())
        .unwrap();
    let out = ok(child.wait_with_output().unwrap());
    let text = String::from_utf8(out.stdout).unwrap();
    text.split_whitespace().next().unwrap().to_string()
}

struct Project {
    dir: tempfile::TempDir,
    root: PathBuf,
}

impl Project {
    /// A playground project, with a token file beside it.
    fn new(extra_config: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("project");
        ok(rocky()
            .args(["playground", root.to_str().unwrap()])
            .output()
            .unwrap());
        let config = root.join("rocky.toml");
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, format!("{text}\n{extra_config}")).unwrap();

        let tokens: String = [("alice", "human", ALICE), ("bot", "agent", BOT)]
            .iter()
            .map(|(name, class, secret)| {
                format!(
                    "[[token]]\ntoken_id = \"{name}-1\"\nname = \"{name}\"\nclass = \"{class}\"\n\
                     scope = \"full\"\ndigest = \"sha256:{}\"\nexpires = \"never\"\n\
                     revoked = false\n",
                    digest(secret)
                )
            })
            .collect();
        let file = dir.path().join("tokens.toml");
        std::fs::write(&file, tokens).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        Self { dir, root }
    }

    fn state(&self) -> PathBuf {
        self.dir.path().join("state.redb")
    }

    /// `rocky <args> -o json` in the project; its JSON document.
    fn json(&self, args: &[&str]) -> serde_json::Value {
        let out = ok(rocky()
            .current_dir(&self.root)
            .args(["-o", "json", "--state-path"])
            .arg(self.state())
            .args(args)
            .output()
            .unwrap());
        let text = String::from_utf8_lossy(&out.stdout).into_owned();
        let start = text.find('{').expect("a JSON document");
        serde_json::from_str(&text[start..]).expect("JSON")
    }

    fn serve(&self, env: &[(&str, &str)]) -> Server {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let child = rocky()
            .current_dir(self.dir.path())
            .envs(env.iter().copied())
            .arg("--config")
            .arg(self.root.join("rocky.toml"))
            .arg("--state-path")
            .arg(self.state())
            .args(["serve", "--port", &port.to_string(), "--token-file"])
            .arg(self.dir.path().join("tokens.toml"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn rocky serve");
        let server = Server { child, port };
        let deadline = Instant::now() + Duration::from_secs(60);
        while !common::serve_health_ok(port) {
            assert!(Instant::now() < deadline, "rocky serve did not come up");
            std::thread::sleep(Duration::from_millis(50));
        }
        server
    }
}

/// A server that is killed when the test ends, pass or fail.
struct Server {
    child: Child,
    port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn http(&self, secret: &str, method: &str, path: &str, body: &str) -> (String, String) {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.0\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {secret}\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).expect("response");
        let (head, body) = text.split_once("\r\n\r\n").expect("a header/body split");
        (
            head.lines().next().unwrap_or("").to_string(),
            body.to_string(),
        )
    }

    fn submit(&self, secret: &str, kind: &str, body: &str) -> String {
        let (status, body) = self.http(secret, "POST", &format!("/api/v1/jobs/{kind}"), body);
        assert!(status.contains("202"), "{status}: {body}");
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["job_id"]
            .as_str()
            .unwrap()
            .to_string()
    }

    fn job(&self, id: &str) -> serde_json::Value {
        let (status, body) = self.http(ALICE, "GET", &format!("/api/v1/jobs/{id}"), "");
        assert!(status.contains("200"), "{status}: {body}");
        serde_json::from_str(&body).unwrap()
    }

    fn settled(&self, id: &str) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let job = self.job(id);
            if job["state"] != "running" {
                return job;
            }
            assert!(Instant::now() < deadline, "the job never finished: {job}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// The classes on the `apply` evaluations of `plan_id`, in order.
fn apply_classes(project: &Project, plan_id: &str) -> Vec<String> {
    let audit = project.json(&["audit"]);
    let mut rows: Vec<&serde_json::Value> = audit["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|d| d["kind"] == "evaluation" && d["plan_id"] == plan_id)
        .collect();
    rows.sort_by_key(|d| d["timestamp"].as_str().unwrap_or_default().to_string());
    rows.iter()
        .map(|d| d["principal"].as_str().unwrap().to_string())
        .collect()
}

/// An `agent` token makes its apply an agent's on a server with no class of
/// its own. A `human` token never makes an agent server's apply human.
#[test]
fn the_ledger_row_of_an_apply_has_the_stricter_class() {
    let project = Project::new("[policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n");
    let apply = |env: &[(&str, &str)], secret: &str| {
        // A fresh plan each time, so its rows are this apply's alone.
        let plan = project.json(&["plan", "--model", "revenue_summary"]);
        let plan_id = plan["plan_id"].as_str().expect("a plan id").to_string();
        let server = project.serve(env);
        let id = server.submit(secret, "apply", &format!(r#"{{"plan_id":"{plan_id}"}}"#));
        let job = server.settled(&id);
        drop(server);
        (job, apply_classes(&project, &plan_id))
    };
    let (job, classes) = apply(&[], BOT);
    assert_eq!(job["actor"]["name"], "bot", "{job}");
    assert!(!classes.is_empty(), "the apply records a decision: {job}");
    assert!(classes.iter().all(|c| c == "agent"), "{classes:?}");

    let (_, before) = apply(&[("ROCKY_PRINCIPAL", "agent")], ALICE);
    assert!(
        before.last().is_some_and(|c| c == "agent"),
        "a human token must not lift an agent server: {before:?}"
    );
}

/// The person who stopped a run is on its stored record, after the server
/// that ran it is gone.
#[test]
fn a_cancelled_run_keeps_the_name_of_who_stopped_it() {
    let project =
        Project::new("[[hook.on_pipeline_start]]\ncommand = \"sleep 30\"\ntimeout_ms = 40000\n");
    let server = project.serve(&[]);
    let id = server.submit(ALICE, "run", "{}");
    std::thread::sleep(Duration::from_secs(2));
    let (status, body) = server.http(BOT, "POST", &format!("/api/v1/jobs/{id}/cancel"), "");
    assert!(status.contains("202"), "{status}: {body}");
    let check = |job: &serde_json::Value| {
        assert_eq!(job["actor"]["name"], "alice", "{job}");
        assert_eq!(job["actor"]["token_id"], "alice-1", "{job}");
        assert_eq!(job["cancelled_by"]["name"], "bot", "{job}");
    };
    check(&server.settled(&id));
    drop(server);
    check(&project.serve(&[]).job(&id));
}

/// A secret never reaches the server's own log.
#[test]
fn a_refused_start_names_the_problem_and_no_digest() {
    let project = Project::new("");
    let file = project.dir.path().join("tokens.toml");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o666)).unwrap();
    let out = refused_start(&project, &file);
    assert!(out.contains("other local users"), "{out}");
    assert!(!out.contains(&digest(ALICE)), "{out}");
}

fn refused_start(project: &Project, file: &Path) -> String {
    let out = rocky()
        .current_dir(&project.root)
        .args(["serve", "--port", "0", "--token-file"])
        .arg(file)
        .output()
        .unwrap();
    assert!(!out.status.success(), "the server must refuse to start");
    String::from_utf8_lossy(&out.stderr).into_owned()
}
