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

/// Well-formed secrets. [`digest`] makes their digests with the command the
/// docs give.
const ALICE: &str = "rocky_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BOT: &str = "rocky_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const CAROL: &str = "rocky_cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
/// Alice's second token.
const ALICE_2: &str = "rocky_dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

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

        let tokens: String = [
            ("alice-1", "alice", "human", ALICE),
            ("bot-1", "bot", "agent", BOT),
            ("carol-1", "carol", "human", CAROL),
            ("alice-2", "alice", "human", ALICE_2),
        ]
        .iter()
        .map(|(token_id, name, class, secret)| {
            format!(
                "[[token]]\ntoken_id = \"{token_id}\"\nname = \"{name}\"\nclass = \"{class}\"\n\
                     scope = \"full\"\ndigest = \"sha256:{}\"\nexpires = \"never\"\n\
                     revoked = false\n",
                digest(secret)
            )
        })
        .collect();
        let file = dir.path().join("tokens.toml");
        std::fs::write(&file, tokens).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        // An HTTP approval needs the server's own git identity.
        std::fs::write(
            dir.path().join("gitconfig"),
            "[user]\n\temail = operator@example.com\n\tname = Operator\n",
        )
        .unwrap();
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
        self.serve_with(env, &[])
    }

    fn serve_with(&self, env: &[(&str, &str)], args: &[&str]) -> Server {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let child = rocky()
            .current_dir(self.dir.path())
            .env("GIT_CONFIG_GLOBAL", self.dir.path().join("gitconfig"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .envs(env.iter().copied())
            .arg("--config")
            .arg(self.root.join("rocky.toml"))
            .arg("--state-path")
            .arg(self.state())
            .args(["serve", "--port", &port.to_string(), "--token-file"])
            .arg(self.dir.path().join("tokens.toml"))
            .args(args)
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
        self.http_to("127.0.0.1", secret, method, path, body)
    }

    /// [`Self::http`] with `host` as the `Host` header, as a proxy sends it.
    fn http_to(
        &self,
        host: &str,
        secret: &str,
        method: &str,
        path: &str,
        body: &str,
    ) -> (String, String) {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.0\r\nHost: {host}\r\nAuthorization: Bearer {secret}\r\n\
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
    let out = refused_start(&project, &file, &[]);
    assert!(out.contains("other local users"), "{out}");
    assert!(!out.contains(&digest(ALICE)), "{out}");
}

/// Two people write through one server behind a proxy, and each run names its
/// person. Without `--tls-terminated` the same server does not start, and the
/// refusal names the flag.
#[test]
fn two_people_write_through_a_tls_proxy() {
    const PROXY: &str = "rocky.example.test";
    let project = Project::new("");
    let file = project.dir.path().join("tokens.toml");
    let fronted = ["--allowed-host", PROXY];
    let out = refused_start(&project, &file, &fronted);
    assert!(out.contains("--tls-terminated"), "{out}");

    let server = project.serve_with(&[], &[fronted[0], fronted[1], "--tls-terminated"]);
    for (secret, name) in [(ALICE, "alice"), (CAROL, "carol")] {
        let (status, body) = server.http_to(PROXY, secret, "POST", "/api/v1/jobs/run", "{}");
        assert!(status.contains("202"), "{status}: {body}");
        let accepted: serde_json::Value = serde_json::from_str(&body).unwrap();
        let job = server.settled(accepted["job_id"].as_str().unwrap());
        assert_eq!(job["state"], "succeeded", "{job}");
        assert_eq!(job["actor"]["name"], name, "{job}");
    }
    let (status, _) = server.http_to("other.example.test", ALICE, "GET", "/api/v1/meta", "");
    assert!(status.contains("421"), "{status}");
}

/// The stderr of a `rocky serve` that must refuse to start. One that starts
/// is killed at the deadline, so it fails the test and does not hang it.
fn refused_start(project: &Project, file: &Path, args: &[&str]) -> String {
    let mut child = rocky()
        .current_dir(&project.root)
        .args(["serve", "--port", "0", "--token-file"])
        .arg(file)
        .args(args)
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

/// The environment of a server whose operator set a name and a class of its
/// own. Neither may reach an approval row, and the name may reach no row.
const OPERATOR: &[(&str, &str)] = &[
    ("ROCKY_PRINCIPAL_ID", "operator"),
    ("ROCKY_PRINCIPAL", "agent"),
];

/// Two people, and two tokens of one person, approve one plan. Each row names
/// the person and the token, and the marker names the row written with it.
#[test]
fn an_approval_row_names_the_person_and_the_marker_names_the_row() {
    let project = Project::new("");
    let plan = project.json(&["backfill", "--model", "revenue_summary"]);
    let plan_id = plan["plan_id"].as_str().expect("a plan id").to_string();
    let marker = project
        .root
        .join(format!(".rocky/plans/{plan_id}.reviewed.json"));
    let server = project.serve(OPERATOR);
    let mut refs = Vec::new();
    for secret in [ALICE, CAROL, ALICE_2] {
        let body = format!(r#"{{"plan_id":"{plan_id}"}}"#);
        let job = server.settled(&server.submit(secret, "approve", &body));
        assert_eq!(job["state"], "succeeded", "{job}");
        let decision_ref = job["result"]["decision_ref"].clone();
        assert!(decision_ref.is_string(), "{job}");
        let written: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&marker).unwrap()).unwrap();
        assert_eq!(written["decision_ref"], decision_ref, "{written}");
        assert_eq!(written["approver"]["email"], "operator@example.com");
        refs.push(decision_ref);
        // The status names the person of this approval, over HTTP and in the
        // terminal, and keeps the server's git identity apart.
        let (code, body) = server.http(
            ALICE,
            "GET",
            &format!("/api/v1/review/{plan_id}/status"),
            "",
        );
        assert!(code.contains("200"), "{code}: {body}");
        let status: serde_json::Value = serde_json::from_str(&body).unwrap();
        let person = if secret == CAROL { "carol" } else { "alice" };
        assert_eq!(
            status["approved_by"],
            serde_json::json!({ "id": person, "source": "serve_token", "verified": false }),
            "{status}"
        );
        assert_eq!(status["approver"]["email"], "operator@example.com");
        assert_eq!(project.json(&["review", &plan_id, "--status"]), status);
    }
    drop(server);
    refs.dedup();
    assert_eq!(refs.len(), 3, "each approval has its own row: {refs:?}");

    let audit = project.json(&["audit"]);
    let mut who: Vec<_> = audit["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "approval")
        .map(|row| {
            assert_eq!(row["principal"], "human", "{row}");
            assert_eq!(row["principal_id_source"], "serve_token", "{row}");
            assert_eq!(row["principal_id_verified"], false, "{row}");
            assert_eq!(row["approval_channel"], "http_api", "{row}");
            (
                row["principal_id"].as_str().unwrap().to_string(),
                row["principal_token_id"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    who.sort();
    let expected = [
        ("alice", "alice-1"),
        ("alice", "alice-2"),
        ("carol", "carol-1"),
    ];
    assert_eq!(who, expected.map(|(a, b)| (a.to_string(), b.to_string())));
}

/// A run names the person, and a hook it starts cannot act as them: the hook
/// sees no name, and the row its own `rocky` writes names nobody.
#[test]
fn a_run_names_the_person_and_its_hook_does_not_inherit_them() {
    let hook_dir = tempfile::tempdir().unwrap();
    let script = hook_dir.path().join("hook.sh");
    let seen = hook_dir.path().join("seen");
    let hook_state = hook_dir.path().join("hook.redb");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nenv > '{seen}'\ncat >> '{seen}'\n'{bin}' --state-path '{state}' policy \
             freeze --principal agent\necho \"freeze $?\" >> '{seen}'\n",
            seen = seen.display(),
            bin = env!("CARGO_BIN_EXE_rocky"),
            state = hook_state.display(),
        ),
    )
    .unwrap();
    let project = Project::new(&format!(
        "[[hook.on_pipeline_start]]\ncommand = \"sh {}\"\ntimeout_ms = 40000\n",
        script.display()
    ));
    // Not a plain word: the hook also sees CI's own variables, and a branch
    // name in `GITHUB_HEAD_REF` must not match.
    let server = project.serve(&[("ROCKY_PRINCIPAL_ID", "ambient-principal-sentinel")]);
    let job = server.settled(&server.submit(ALICE, "run", "{}"));
    assert_eq!(job["state"], "succeeded", "{job}");
    drop(server);

    let history = project.json(&["history", "--audit"]);
    let run = &history["runs"][0];
    assert_eq!(run["actor"]["name"], "alice", "{run}");
    assert_eq!(run["actor"]["token_id"], "alice-1", "{run}");
    let plain = project.json(&["history"]);
    assert!(plain["runs"][0].get("actor").is_none(), "{plain}");

    let seen = std::fs::read_to_string(&seen).expect("the hook ran");
    assert!(seen.contains("freeze 0"), "{seen}");
    assert!(!seen.contains("alice"), "{seen}");
    assert!(!seen.contains("ambient-principal-sentinel"), "{seen}");
    let rows = rocky_core::state::StateStore::open(&hook_state)
        .unwrap()
        .list_policy_decisions()
        .unwrap();
    assert!(!rows.is_empty());
    for row in rows {
        let actor = row.principal_ref.expect("an actor");
        assert_eq!(actor.id.as_str(), "unnamed");
        assert_eq!(actor.source, rocky_core::config::PrincipalIdSource::Default);
    }
}

/// A freeze row, a plan and a product approval name the person too.
#[test]
fn a_freeze_a_plan_and_a_product_approval_name_the_person() {
    // `rocky plan` needs a replication pipeline.
    let project = Project::new(
        "[pipeline.raw]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\
         [pipeline.raw.source.discovery]\nadapter = \"default\"\n\
         [pipeline.raw.source.schema_pattern]\nprefix = \"raw__\"\nseparator = \"__\"\n\
         components = [\"source\"]\n\
         [pipeline.raw.target]\ncatalog_template = \"playground\"\n\
         schema_template = \"staging__{source}\"\n",
    );
    let spec = "[product]\nname = \"revenue\"\nintent = \"Revenue per customer\"\n\n\
                [product.source]\ntables = [\"playground.raw__orders.orders\"]\n\n\
                [product.output]\nmodel = \"revenue\"\ngrain = [\"customer_id\"]\n\
                columns = [{ name = \"customer_id\", type = \"Int64\", nullable = true }]\n\n\
                [product.trust]\nagent = \"propose_only\"\n";
    std::fs::create_dir_all(project.root.join("products")).unwrap();
    std::fs::write(project.root.join("products/revenue.toml"), spec).unwrap();

    let server = project.serve(&[("ROCKY_PRINCIPAL_ID", "operator")]);
    let done = |secret, kind, body: &str| {
        let job = server.settled(&server.submit(secret, kind, body));
        assert_eq!(job["state"], "succeeded", "{job}");
        job
    };
    done(CAROL, "freeze", r#"{"principal":"agent"}"#);
    let plan = done(ALICE, "plan", r#"{"pipeline":"raw"}"#);
    let approve = format!(
        r#"{{"name":"revenue","expect_spec_digest":"sha256:{}"}}"#,
        digest(spec)
    );
    let carol = serde_json::json!({ "id": "carol", "source": "serve_token", "verified": false });
    let first = done(CAROL, "product_approve", &approve);
    assert_eq!(first["result"]["approved_by"], carol, "{first}");
    // Approving the same spec again writes nothing, so Carol stays on it.
    let again = done(ALICE, "product_approve", &approve);
    assert_eq!(again["result"]["already_approved"], true, "{again}");
    assert_eq!(again["result"]["approved_by"], carol, "{again}");
    drop(server);
    let status = project.json(&["product", "status", "revenue"]);
    assert_eq!(status["approval"]["approved_by"], carol, "{status}");

    let audit = project.json(&["audit"]);
    let frozen = audit["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["kind"] == "freeze")
        .expect("a freeze row");
    assert_eq!(frozen["principal_id"], "carol", "{frozen}");

    let plan_id = plan["result"]["plan_id"].as_str().expect("a plan id");
    let stored: serde_json::Value = serde_json::from_slice(
        &std::fs::read(project.root.join(format!(".rocky/plans/{plan_id}.json"))).unwrap(),
    )
    .unwrap();
    assert_eq!(stored["author"]["id"], "alice", "{stored}");
    assert_eq!(stored["author"]["source"], "serve_token", "{stored}");

    let approval = rocky_core::state::StateStore::open(&project.state())
        .unwrap()
        .product_approval_get("revenue")
        .unwrap()
        .expect("an approval");
    let actor = approval.actor.expect("an actor");
    assert_eq!(actor.id.as_str(), "carol");
    assert_eq!(actor.token_id.as_deref(), Some("carol-1"));
    assert_eq!(approval.approver, "operator@example.com (http_api)");
}

/// A job told to read its caller refuses when it cannot, and records nothing.
/// It never goes on as `unnamed`. No flag and no variable may name a second
/// person beside the caller, and neither gives the source `serve_token`.
#[test]
fn a_job_with_no_readable_caller_refuses() {
    let project = Project::new("");
    let freeze = |line: &str, args: &[&str], env: Option<&str>| {
        let mut command = rocky();
        if let Some(name) = env {
            command.env("ROCKY_PRINCIPAL_ID", name);
        }
        let mut child = command
            .current_dir(&project.root)
            .args(args)
            .arg("--state-path")
            .arg(project.state())
            .args(["policy", "freeze", "--principal", "agent"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // A refused child may be gone before this is written.
        let _ = child.stdin.take().unwrap().write_all(line.as_bytes());
        child.wait_with_output().unwrap()
    };
    let flag = "--caller-from-stdin";
    let line = "{\"name\":\"alice\",\"token_id\":\"alice-1\"}\n";
    for (line, args, env) in [
        ("", &[flag][..], None),
        (line.trim_end(), &[flag][..], None),
        (line, &[flag, "--principal-id", "bob"][..], None),
        (line, &[flag][..], Some("bob")),
    ] {
        let out = freeze(line, args, env);
        assert!(!out.status.success(), "{line:?} {args:?} {env:?}");
    }
    assert!(!project.state().exists(), "a refused job writes no store");

    // The controls: the caller when it is whole, and the two other sources.
    ok(freeze(line, &[flag], None));
    ok(freeze("", &["--principal-id", "bob"], None));
    ok(freeze("", &[], Some("dan")));
    let audit = project.json(&["audit"]);
    let mut sources: Vec<_> = audit["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            format!(
                "{} {}",
                row["principal_id"].as_str().unwrap(),
                row["principal_id_source"].as_str().unwrap()
            )
        })
        .collect();
    sources.sort();
    assert_eq!(sources, ["alice serve_token", "bob flag", "dan env"]);
}

/// `--principal-id` after the subcommand is refused beside the caller flag,
/// as it is before the subcommand.
#[test]
fn a_principal_id_after_the_subcommand_is_refused_beside_the_caller_flag() {
    let project = Project::new("");
    let out = rocky()
        .current_dir(&project.root)
        .args([
            "--caller-from-stdin",
            "policy",
            "freeze",
            "--principal-id",
            "bob",
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--principal-id"), "{stderr}");
}

/// `rocky token new` with `overrides` in place of the good values.
fn token_new(overrides: &[(&str, &str)], extra: &[&str]) -> Output {
    let mut command = rocky();
    command.env("RUST_LOG", "trace").args(["token", "new"]);
    for (flag, good) in [
        ("--token-id", "dana-1"),
        ("--name", "dana"),
        ("--class", "human"),
        ("--scope", "full"),
        ("--expires", "never"),
    ] {
        let value = overrides.iter().find(|(f, _)| *f == flag);
        command.args([flag, value.map_or(good, |(_, v)| v)]);
    }
    command.args(extra).output().unwrap()
}

/// The entry goes to stdout and the secret to stderr, once. Appended to a
/// token file, even one with no final newline, the entry lets the secret in.
#[test]
fn a_new_token_works_once_its_entry_is_in_the_file() {
    let out = ok(token_new(&[], &[]));
    let entry = String::from_utf8(out.stdout).unwrap();
    let shown = String::from_utf8(out.stderr).unwrap();
    let secret = shown
        .lines()
        .find_map(|line| line.strip_prefix("secret: "))
        .expect("the secret on stderr");
    let hex = secret.strip_prefix("rocky_").unwrap();
    assert_eq!(hex.len(), 64);
    assert_eq!(shown.matches(hex).count(), 1, "printed more than once");
    assert!(!entry.contains(hex), "the secret is on stdout");
    assert!(entry.contains(&format!("digest = \"sha256:{}\"", digest(secret))));

    let project = Project::new("");
    let file = project.dir.path().join("tokens.toml");
    let before = std::fs::read_to_string(&file).unwrap();
    std::fs::write(&file, format!("{}{entry}", before.trim_end())).unwrap();
    let server = project.serve(&[]);
    let id = server.submit(secret, "run", "{}");
    let job = server.settled(&id);
    assert_eq!(job["actor"]["name"], "dana", "{job}");
    assert_eq!(job["actor"]["token_id"], "dana-1", "{job}");
}

/// A refused value prints no entry and no secret.
#[test]
fn a_refused_new_token_prints_nothing_to_use() {
    /// Replaced flags, extra arguments, and a word of the refusal.
    type Case<'a> = (&'a [(&'a str, &'a str)], &'a [&'a str], &'a str);
    let cases: [Case; 8] = [
        (&[("--name", "Dana")], &[], "name"),
        (&[("--name", "unnamed")], &[], "name"),
        (&[("--token-id", "dana 1")], &[], "token_id"),
        (&[("--expires", "tomorrow")], &[], "expires"),
        (&[("--expires", "2020-01-01T00:00:00Z")], &[], "future"),
        (&[("--scope", "admin")], &[], "scope"),
        (&[], &["--output", "json"], "text only"),
        (&[], &["--output", "md"], "text only"),
    ];
    for (overrides, extra, reason) in cases {
        let out = token_new(overrides, extra);
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success(), "{overrides:?} {extra:?}");
        assert!(out.stdout.is_empty(), "{overrides:?} {extra:?}");
        assert!(!err.contains("rocky_"), "{err}");
        assert!(err.contains(reason), "{err}");
    }
}
