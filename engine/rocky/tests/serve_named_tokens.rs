//! `rocky serve --token-file` on the real binary: the class and the name of
//! the token behind a job.
//!
//! The in-process tests in `rocky-cli` check the job child's environment.
//! Here the child is the real `rocky run`, so this file shows what reaches the
//! policy gate, the decision ledger and the job record.

#![cfg(unix)]

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

/// Two well-formed secrets. [`digest`] makes their digests with the command the
/// docs give.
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

/// An `agent` token makes its run an agent's on a server with no class of its
/// own: the policy denies it. A `human` token does not lift a server started
/// as an agent.
///
/// A `run`, not a `backfill` and its apply: those are gated as an agent's
/// whoever submits them.
#[test]
fn the_policy_gates_a_job_by_the_stricter_class() {
    let project = Project::new("[policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n");
    let agent_rows = || {
        let audit = project.json(&["audit"]);
        let rows = audit["decisions"].as_array().unwrap();
        rows.iter()
            .filter(|row| row["principal"] == "agent")
            .count()
    };
    let mut rows = 0;
    for (env, secret, name, denied) in [
        (&[][..], BOT, "bot", true),
        (&[("ROCKY_PRINCIPAL", "agent")][..], ALICE, "alice", true),
        // The control: with neither, the same run is a person's.
        (&[][..], ALICE, "alice", false),
    ] {
        let server = project.serve(env);
        let job = server.settled(&server.submit(secret, "run", "{}"));
        drop(server);
        assert_eq!(job["actor"]["name"], name, "{job}");
        let error = job["error"].as_str().unwrap_or_default();
        assert_eq!(error.contains("policy DENIES agent"), denied, "{job}");
        let now = agent_rows();
        assert_eq!(now > rows, denied, "{name}: {rows} then {now} agent rows");
        if !denied {
            assert_eq!(job["state"], "succeeded", "{job}");
        }
        rows = now;
    }
}

/// The person who stopped a run is on its stored record, after the server
/// that ran it is gone.
#[test]
fn a_cancelled_run_keeps_the_name_of_who_stopped_it() {
    let marker = tempfile::tempdir().unwrap();
    let started = marker.path().join("started");
    let project = Project::new(&format!(
        "[[hook.on_pipeline_start]]\ncommand = \"touch '{}'; sleep 90\"\ntimeout_ms = 100000\n",
        started.display()
    ));
    let server = project.serve(&[]);
    let id = server.submit(ALICE, "run", "{}");
    // The run is in its hook, so it cannot finish before the cancel.
    let deadline = Instant::now() + Duration::from_secs(60);
    while !started.exists() {
        assert!(Instant::now() < deadline, "the run never reached its hook");
        std::thread::sleep(Duration::from_millis(50));
    }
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

/// The refusal says what to fix, and does not print the file.
#[test]
fn a_refused_start_names_the_problem_and_no_digest() {
    let project = Project::new("");
    let file = project.dir.path().join("tokens.toml");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o666)).unwrap();
    let out = refused_start(&project, &file);
    assert!(out.contains("other local users"), "{out}");
    assert!(!out.contains(&digest(ALICE)), "{out}");
}

/// The stderr of a `rocky serve` that must refuse to start. One that starts
/// is killed at the deadline, so it fails the test and does not hang it.
fn refused_start(project: &Project, file: &Path) -> String {
    let mut child = rocky()
        .current_dir(&project.root)
        .args(["serve", "--port", "0", "--token-file"])
        .arg(file)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rocky serve");
    let deadline = Instant::now() + Duration::from_secs(60);
    let exited = loop {
        if child.try_wait().unwrap().is_some() {
            break true;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            break false;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let out = child.wait_with_output().unwrap();
    assert!(
        exited && !out.status.success(),
        "the server must refuse to start: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stderr).into_owned()
}
