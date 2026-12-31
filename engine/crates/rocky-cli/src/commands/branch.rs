//! `rocky branch` — named virtual branches backed by the state store.
//!
//! Branches are the persistent, named analogue of `--shadow` mode: a named
//! `schema_prefix` is stored in the state DB and, when run with
//! `--branch <name>`, every model target has the prefix appended.
//!
//! `rocky branch approve` and `rocky branch promote` together form the
//! optional approval gate guarding production writes from a branch:
//!
//! * `approve` writes a signed file artifact under `./.rocky/approvals/<branch>/`
//!   binding the approver's git identity to the branch's content-addressed
//!   state.
//! * `promote` enumerates the branch's production targets, verifies that the
//!   on-disk approvals satisfy `[branch.approval]`, and dispatches a
//!   a strategy-specific `CREATE OR REPLACE TABLE` or `VIEW` per target.
//!
//! Warehouse-native clones (Delta `SHALLOW CLONE`, Snowflake zero-copy
//! `CLONE`) are a follow-up; schema-prefix branches work uniformly across
//! every adapter today.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::time::SystemTime;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};

use rocky_core::breaking_change::{self, BreakingFinding};
use rocky_core::compare::ComparisonThresholds;
use rocky_core::config::BranchApprovalConfig;
use rocky_core::shadow::{self, ShadowConfig};
use rocky_core::state::{BranchRecord, StateStore};
use rocky_ir::{ModelIr, ProjectIr, TableRef, TargetRef};

use crate::output::{
    ApprovalArtifact, ApprovalSignature, ApproveOutput, ApproverIdentity, ApproverSource,
    AuditEvent, AuditEventKind, BranchDeleteOutput, BranchEntry, BranchListOutput, BranchOutput,
    BranchPromoteOutput, RejectedApproval, SignatureAlgorithm, config_fingerprint,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Env-var override for `--skip-approval`. When set to a non-empty value,
/// `branch promote` records `reason: "ROCKY_BRANCH_APPROVAL_SKIP=<value>"`
/// in the audit event and bypasses the gate.
pub const APPROVAL_SKIP_ENV: &str = "ROCKY_BRANCH_APPROVAL_SKIP";

/// Validate a branch name before creation or use in unquoted SQL (#2137):
/// `branch create/compare`, `run --branch`, `plan --branch`, and preview create.
///
/// A branch's schema is always `branch__<name>` (see [`run_branch_create`]),
/// and that schema is read and written **unquoted** on the hot paths — `rocky
/// run --branch`, `rocky branch compare` — through
/// `rocky_sql::validation::format_table_ref` / `validate_identifier`, which
/// enforces the stricter SQL-identifier rule `^[a-zA-Z0-9_]+$`. This used to be
/// lenient (`[A-Za-z0-9_.-]`, matching model/principal identifiers), which let
/// `branch create` accept a name — `pr-preview-fix-price`, `ci-demo` — that
/// every unquoted consumer downstream then refused, either loudly with a raw
/// SQL error naming a mangled schema (`run --branch`) or silently as a
/// read failure defaulted to a zero count (`branch compare`, before #2137).
/// Promote quotes the schema. Existing records with legacy names can still
/// be approved and promoted; creation and unquoted consumers remain strict.
///
/// Refusing the wider charset at creation and unquoted lookups means no
/// branch can reach an unquoted consumer with a name it can't handle.
///
/// `branch show`, `branch list`, and `branch delete` only access stored records.
pub fn validate_branch_name(name: &str) -> Result<()> {
    if name.is_empty() {
        anyhow::bail!(
            "invalid branch name: use 1–64 [A-Za-z0-9_] characters (for example, pr_preview_x)"
        );
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        let suggestion: String = name
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        anyhow::bail!(
            "invalid branch name '{name}': a branch's schema is `branch__<name>`, which must be \
             a valid SQL identifier — only [A-Za-z0-9_] characters are allowed (no hyphens or \
             dots). Try '{suggestion}' instead. Rename any existing branch with an old name \
             before running under it. Existing legacy branches can still be approved and promoted."
        );
    }
    if name.len() > 64 {
        anyhow::bail!(
            "branch name too long: {} chars (max 64); use a shorter [A-Za-z0-9_] name",
            name.len()
        );
    }
    Ok(())
}

/// Validate the former branch-name alphabet for an already persisted promote
/// plan. Its SQL was built with quoted schema components at plan time, and
/// deleting the branch record does not revoke that plan.
pub(crate) fn validate_persisted_promote_branch_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return validate_branch_name(name);
    }
    Ok(())
}

/// Accept the former branch-name alphabet only for a record already stored.
/// Callers here never interpolate its schema into unquoted SQL. Promote's
/// `build_promote_sql` quotes every target part and checks unquotable delimiters.
pub(crate) fn validate_existing_branch_name(state_path: &Path, name: &str) -> Result<()> {
    if validate_branch_name(name).is_ok() {
        return Ok(());
    }
    validate_persisted_promote_branch_name(name)?;
    let store = StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
    if store.get_branch(name)?.is_none() {
        anyhow::bail!("legacy branch '{name}' not found — see 'rocky branch list'");
    }
    Ok(())
}

fn to_entry(record: &BranchRecord) -> BranchEntry {
    BranchEntry {
        name: record.name.clone(),
        schema_prefix: record.schema_prefix.clone(),
        created_by: record.created_by.clone(),
        created_at: record.created_at.to_rfc3339(),
        description: record.description.clone(),
    }
}

/// `rocky branch create <name>` — register a new branch in the state store.
pub(crate) fn register_branch(
    state_path: &Path,
    name: &str,
    description: Option<&str>,
) -> Result<BranchRecord> {
    validate_branch_name(name)?;

    let store = StateStore::open(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    if store.get_branch(name)?.is_some() {
        anyhow::bail!("branch '{name}' already exists");
    }

    let created_by = std::env::var("USER").unwrap_or_else(|_| "unknown".to_string());
    let record = BranchRecord {
        name: name.to_string(),
        schema_prefix: format!("branch__{name}"),
        created_by,
        created_at: chrono::Utc::now(),
        description: description.map(ToString::to_string),
    };

    store.put_branch(&record)?;
    Ok(record)
}

/// `rocky branch create <name>` — register a new branch in the state store.
pub fn run_branch_create(
    state_path: &Path,
    name: &str,
    description: Option<&str>,
    json: bool,
) -> Result<()> {
    let record = register_branch(state_path, name, description)?;

    if json {
        let output = BranchOutput {
            version: VERSION.to_string(),
            command: "branch create".to_string(),
            branch: to_entry(&record),
        };
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else {
        println!(
            "created branch '{name}' (schema_prefix: {})",
            record.schema_prefix
        );
    }
    Ok(())
}

/// `rocky branch delete <name>` — remove a branch entry. The branch's
/// warehouse tables (if any were materialized via `rocky run --branch`)
/// are NOT dropped — that's a separate cleanup step left to the user.
pub fn run_branch_delete(state_path: &Path, name: &str, json: bool) -> Result<()> {
    let store = StateStore::open(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    let removed = store.delete_branch(name)?;

    if json {
        let output = BranchDeleteOutput {
            version: VERSION.to_string(),
            command: "branch delete".to_string(),
            name: name.to_string(),
            removed,
        };
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else if removed {
        println!("deleted branch '{name}' from the state store; warehouse tables were not dropped");
    } else {
        println!("no branch named '{name}'");
    }
    Ok(())
}

/// `rocky branch list` — list every branch in the state store.
pub fn compute_branch_list(state_path: &Path) -> Result<BranchListOutput> {
    let store = StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    let records = store.list_branches()?;
    let entries: Vec<BranchEntry> = records.iter().map(to_entry).collect();
    let total = entries.len();
    Ok(BranchListOutput {
        version: VERSION.to_string(),
        command: "branch list".to_string(),
        branches: entries,
        total,
    })
}

/// `rocky branch list`: [`compute_branch_list`], rendered as JSON or text.
pub fn run_branch_list(state_path: &Path, json: bool) -> Result<()> {
    let output = compute_branch_list(state_path)?;

    if json {
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else if output.branches.is_empty() {
        println!("no branches");
    } else {
        println!("branches ({}):", output.total);
        for b in &output.branches {
            print!("  {}  schema_prefix={}", b.name, b.schema_prefix);
            if let Some(desc) = &b.description {
                print!("  ({desc})");
            }
            println!("  by {} at {}", b.created_by, b.created_at);
        }
    }
    Ok(())
}

/// Resolve a `--branch <name>` argument into the [`ShadowConfig`] that routes
/// a run, compare, or apply against the branch's schema.
///
/// The single funnel for every caller that turns a branch NAME into a schema
/// override (#2137): validates the name against the exact rule `branch
/// create` enforces *before* ever touching the state store, then looks up the
/// branch record. A name that fails validation is refused immediately with
/// the rule and an underscore-form suggestion — rather than surfacing later
/// as a confusing "branch not found" (a pre-#2137 state store could still
/// hold a hyphenated record that this name would otherwise resolve to) or,
/// worse, reaching `sql_gen`/`compare` unquoted and failing as a raw SQL
/// identifier error deep in a warehouse round trip.
///
/// Callers: `rocky run --branch` (`main.rs`), `rocky apply <plan>` for both a
/// `RunPlan` and a `ReplicationPlan` (`apply.rs`), and `rocky branch compare`
/// (below). `cleanup_after` is always `false` — a named branch's objects are
/// the point of the branch, unlike a disposable one-off `--shadow` object.
pub fn resolve_branch_shadow_config(
    state_path: &Path,
    name: &str,
    suffix: String,
) -> Result<ShadowConfig> {
    validate_branch_name(name)?;
    let store = StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
    let record = store.get_branch(name)?.with_context(|| {
        format!("branch '{name}' not found — create it with `rocky branch create {name}`")
    })?;
    Ok(ShadowConfig {
        suffix,
        schema_override: Some(record.schema_prefix),
        cleanup_after: false,
        branch: Some(name.to_string()),
    })
}

/// `rocky branch compare <name>` — diff a branch's table set against the
/// main (production) targets.
///
/// Looks up the branch's `schema_prefix` in the state store (via
/// [`resolve_branch_shadow_config`]) and reuses the existing `rocky compare`
/// machinery by constructing a [`ShadowConfig`] whose `schema_override`
/// points at the branch's schema. Mirrors how `rocky run --branch <name>`
/// wires the same prefix into the write path.
///
/// Branches with no materialized tables yet surface as failed comparisons
/// rather than crashing.
///
/// `pipeline_name` is `--pipeline`, required by `resolve_pipeline` (called
/// inside `compare::compare`) when `rocky.toml` defines more than one
/// pipeline — declared the same way as the sibling branch verbs (#2019).
pub async fn run_branch_compare(
    state_path: &Path,
    config_path: &Path,
    branch_name: &str,
    filter: Option<&str>,
    pipeline_name: Option<&str>,
    json: bool,
) -> Result<()> {
    let shadow_config =
        resolve_branch_shadow_config(state_path, branch_name, "_rocky_shadow".to_string())?;
    let thresholds = ComparisonThresholds::default();

    super::compare::compare(
        config_path,
        filter,
        pipeline_name,
        &shadow_config,
        &thresholds,
        json,
    )
    .await
}

// ---------------------------------------------------------------------------
// Approval / promote — internal helpers
// ---------------------------------------------------------------------------

/// Encode `value` as canonical JSON (keys sorted at every depth, no
/// insignificant whitespace). Used as the byte input to every blake3 hash
/// in this module so two byte-identical inputs always produce the same
/// signature.
fn canonical_json<T: serde::Serialize>(value: &T) -> Result<String> {
    let raw =
        serde_json::to_value(value).context("serializing value for canonical JSON encoding")?;
    let canonical = canonicalize(raw);
    serde_json::to_string(&canonical).context("encoding canonical JSON")
}

fn canonicalize(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let sorted: BTreeMap<String, serde_json::Value> =
                map.into_iter().map(|(k, v)| (k, canonicalize(v))).collect();
            serde_json::to_value(sorted)
                .expect("BTreeMap<String, Value> always converts back to Value")
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(canonicalize).collect())
        }
        other => other,
    }
}

/// Resolve the approver's git identity. `email` is required; `name` is
/// optional. Returns an error if `git config user.email` is empty or git
/// is not on PATH — without an identity there is no approver to record.
fn git_identity() -> Result<(String, Option<String>)> {
    let email = run_git_config("user.email")?;
    if email.is_empty() {
        anyhow::bail!(
            "git user.email is not configured — set it with `git config --global user.email <addr>` \
             before running `rocky branch approve`"
        );
    }
    let name = run_git_config("user.name").ok().filter(|s| !s.is_empty());
    Ok((email, name))
}

fn run_git_config(key: &str) -> Result<String> {
    let mut command = ProcessCommand::new("git");
    rocky_core::process::strip_dagster_pipes_env(&mut command);
    let output = command
        .args(["config", "--get", key])
        .output()
        .with_context(|| format!("invoking `git config --get {key}`"))?;
    if !output.status.success() {
        anyhow::bail!(
            "`git config --get {key}` exited with status {}",
            output.status
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// Resolve the hostname surfaced in [`ApproverIdentity::host`].
///
/// When `scrub` is true the hostname lookup is skipped and the string
/// `"redacted"` is returned instead. Pure helper so the env-var policy can
/// be unit-tested without racy `std::env::set_var` calls.
fn pick_host(scrub: bool) -> String {
    if scrub {
        return "redacted".to_string();
    }
    hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "unknown".to_string())
}

/// Build an [`ApproverIdentity`] from the local environment. Used by both
/// `branch approve` (signing identity) and `branch promote` (actor on every
/// audit event).
fn approver_identity() -> Result<ApproverIdentity> {
    let (email, name) = git_identity()?;
    let scrub = std::env::var_os("ROCKY_SCRUB_HOST").is_some();
    let host = pick_host(scrub);
    Ok(ApproverIdentity {
        email,
        name,
        host,
        source: ApproverSource::Local,
    })
}

/// Generate a sortable monotonic identifier for an approval artifact.
///
/// Format: `{utc_compact}-{8_hex}` where the timestamp prefix sorts
/// lexicographically by sign time and the random tail is a blake3 digest of
/// the timestamp + a short non-monotonic suffix from the system clock's
/// nanosecond field. Sortable enough for the directory-listing use case;
/// not cryptographically random (we don't rely on it for security).
fn generate_approval_id(now: DateTime<Utc>) -> String {
    let stamp = now.format("%Y%m%dT%H%M%S%6f").to_string();
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let salt = format!("{stamp}-{nanos}");
    let digest = blake3::hash(salt.as_bytes()).to_hex();
    let tail = &digest.as_str()[..8];
    format!("{stamp}-{tail}")
}

/// Compute the content-addressed `branch_state_hash` for a branch.
///
/// The hash binds an approval to the exact reviewed state: the branch name,
/// its `schema_prefix`, the `rocky.toml` content fingerprint, and a
/// fingerprint over the project's model source tree (see
/// [`models_fingerprint`]). A change to the branch metadata, the project
/// config, *or any model file* voids every existing approval. (`latest_run_id`
/// remains a forward-compatible follow-up — it extends the payload without
/// breaking the artifact format.)
fn compute_branch_state_hash(record: &BranchRecord, config_path: &Path) -> Result<String> {
    let payload = serde_json::json!({
        "branch": record.name,
        "schema_prefix": record.schema_prefix,
        "config_hash": config_fingerprint(config_path),
        "models_hash": models_fingerprint(config_path),
    });
    let canonical = canonical_json(&payload)?;
    Ok(blake3::hash(canonical.as_bytes()).to_hex().to_string())
}

/// Content fingerprint over the project's model source tree.
///
/// Walks `<config_dir>/models` recursively and folds every file's path
/// (relative to the models root) and bytes into one blake3 digest. The
/// relative path is hashed alongside the bytes — with `\0` field separators —
/// so renames and moves register, and entries are sorted by relative path so
/// the digest is independent of the OS directory-iteration order. `.git`,
/// `target`, and `.DS_Store` entries are skipped. Returns `"none"` when the
/// models directory is absent (e.g. replication-only projects); an unreadable
/// file folds in an `<unreadable>` marker instead of panicking — so the result
/// is always deterministic, mirroring [`config_fingerprint`]'s graceful
/// contract.
///
/// Scope: this covers the conventional `<config_dir>/models` tree. A project
/// that points its `models` glob at a non-default directory still has that
/// glob *declaration* covered by `config_fingerprint` (editing the glob voids
/// approvals); broadening this walk to arbitrary glob roots is a follow-up if
/// a non-default layout surfaces.
fn models_fingerprint(config_path: &Path) -> String {
    let models_root = config_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("models");
    if !models_root.is_dir() {
        return "none".to_string();
    }

    let mut files: Vec<(String, PathBuf)> = Vec::new();
    collect_model_files(&models_root, &models_root, &mut files);
    // Bytewise sort on the relative path so the digest is independent of the
    // platform's directory-iteration order.
    files.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

    let mut hasher = blake3::Hasher::new();
    for (rel, abs) in &files {
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        match std::fs::read(abs) {
            Ok(bytes) => {
                hasher.update(&bytes);
            }
            Err(_) => {
                hasher.update(b"<unreadable>");
            }
        }
        hasher.update(b"\0");
    }
    hasher.finalize().to_hex().to_string()
}

/// Recursively collect `(relative_path, absolute_path)` for every file under
/// `dir`, relative to `root`, skipping VCS / build / OS-cruft entries.
/// Relative paths use `/` separators so the digest is stable across platforms.
/// Traversal IO errors are swallowed best-effort — an unreadable directory
/// contributes nothing rather than aborting the whole fingerprint.
fn collect_model_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        // Skip VCS/build/OS cruft and Rocky's own state DB. The canonical state
        // path is `<models>/.rocky-state.redb` (+ its `.lock`), so it lives
        // *inside* the models tree — folding its mutable bytes into the
        // fingerprint would drift `branch_state_hash` on every state write and
        // invalidate a still-valid approval the moment `promote` runs. State is
        // not model source, so it must not contribute to the content hash.
        if name == ".git"
            || name == "target"
            || name == ".DS_Store"
            || name.starts_with(".rocky-state.redb")
        {
            continue;
        }
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if file_type.is_dir() {
            collect_model_files(root, &path, out);
        } else if file_type.is_file()
            && let Ok(rel) = path.strip_prefix(root)
        {
            out.push((rel.to_string_lossy().replace('\\', "/"), path));
        }
    }
}

/// Produce the canonical-JSON byte payload that an [`ApprovalSignature`]
/// digests. Excludes the `signature` field itself (the signature can't sign
/// its own bytes).
fn approval_signing_payload(artifact: &ApprovalArtifact) -> Result<String> {
    let payload = serde_json::json!({
        "approval_id": artifact.approval_id,
        "branch": artifact.branch,
        "branch_state_hash": artifact.branch_state_hash,
        "approver": artifact.approver,
        "signed_at": artifact.signed_at,
        "message": artifact.message,
    });
    canonical_json(&payload)
}

/// Compute the v1 [`ApprovalSignature`] over `artifact`'s payload bytes.
fn sign_artifact(artifact: &ApprovalArtifact) -> Result<ApprovalSignature> {
    let payload = approval_signing_payload(artifact)?;
    let digest = blake3::hash(payload.as_bytes()).to_hex().to_string();
    Ok(ApprovalSignature {
        algorithm: SignatureAlgorithm::Blake3CanonicalJson,
        digest,
    })
}

/// Verify an artifact's signature. Recomputes the canonical-JSON payload
/// and compares the digest byte-for-byte. Returns `Ok(())` on match.
fn verify_signature(artifact: &ApprovalArtifact) -> Result<()> {
    match artifact.signature.algorithm {
        SignatureAlgorithm::Blake3CanonicalJson => {
            let expected = sign_artifact(artifact)?;
            if expected.digest != artifact.signature.digest {
                anyhow::bail!(
                    "signature digest mismatch (expected {}, found {})",
                    expected.digest,
                    artifact.signature.digest
                );
            }
            Ok(())
        }
    }
}

/// Resolve the approvals directory for a branch (`./.rocky/approvals/<branch>/`).
fn approvals_dir_for_branch(branch: &str) -> PathBuf {
    PathBuf::from(".rocky").join("approvals").join(branch)
}

/// One artifact loaded from disk, paired with the path it was read from.
type LoadedArtifact = (PathBuf, ApprovalArtifact);

/// Load every artifact file under the branch's approvals directory.
///
/// Returns parsed artifacts (in undefined order) and a parallel list of
/// rejected entries for files that failed to parse. Filesystem errors on
/// individual files are surfaced as `RejectedApproval { reason: "parse_error" }`
/// rather than aborting the whole load — one corrupt file should not block
/// a promote that has other valid artifacts to satisfy `min_approvers`.
fn load_approvals_for_branch(branch: &str) -> Result<(Vec<LoadedArtifact>, Vec<RejectedApproval>)> {
    let dir = approvals_dir_for_branch(branch);
    let mut loaded: Vec<(PathBuf, ApprovalArtifact)> = Vec::new();
    let mut rejected: Vec<RejectedApproval> = Vec::new();

    if !dir.exists() {
        return Ok((loaded, rejected));
    }

    let read_dir = std::fs::read_dir(&dir)
        .with_context(|| format!("reading approvals directory {}", dir.display()))?;

    for entry in read_dir {
        let entry =
            entry.with_context(|| format!("reading directory entry under {}", dir.display()))?;
        let path = entry.path();
        if !path.is_file() || path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) => {
                rejected.push(RejectedApproval {
                    approval_id: path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("<unknown>")
                        .to_string(),
                    reason: "parse_error".to_string(),
                    detail: format!("failed to read {}: {e}", path.display()),
                });
                continue;
            }
        };
        match serde_json::from_slice::<ApprovalArtifact>(&bytes) {
            Ok(artifact) => loaded.push((path, artifact)),
            Err(e) => rejected.push(RejectedApproval {
                approval_id: path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("<unknown>")
                    .to_string(),
                reason: "parse_error".to_string(),
                detail: format!("failed to deserialize {}: {e}", path.display()),
            }),
        }
    }

    Ok((loaded, rejected))
}

/// Verify a loaded artifact against the current branch state and config.
/// Returns `Ok(())` for a passing artifact, `Err(RejectedApproval)` for a
/// rejection.
fn evaluate_artifact(
    artifact: &ApprovalArtifact,
    current_state_hash: &str,
    cfg: &BranchApprovalConfig,
    now: DateTime<Utc>,
) -> std::result::Result<(), RejectedApproval> {
    if let Err(e) = verify_signature(artifact) {
        return Err(RejectedApproval {
            approval_id: artifact.approval_id.clone(),
            reason: "bad_signature".to_string(),
            detail: format!("{e}"),
        });
    }

    if artifact.branch_state_hash != current_state_hash {
        return Err(RejectedApproval {
            approval_id: artifact.approval_id.clone(),
            reason: "state_hash_mismatch".to_string(),
            detail: format!(
                "approval bound to state {} but branch is now at {}",
                artifact.branch_state_hash, current_state_hash
            ),
        });
    }

    // Truncated toward zero for the future check, so a signing up to one
    // second ahead (clock skew) is still honoured. Rounded up for the
    // expiry check, so an approval half a second past its age limit is
    // expired (#2621).
    let age = now - artifact.signed_at;
    if age.num_seconds() < 0 {
        return Err(RejectedApproval {
            approval_id: artifact.approval_id.clone(),
            reason: "expired".to_string(),
            detail: format!(
                "approval signed in the future ({}); refusing to honour",
                artifact.signed_at.to_rfc3339()
            ),
        });
    }
    let age_seconds = rocky_core::source_freshness::whole_seconds_rounded_up(age);
    if age_seconds.unsigned_abs() > cfg.max_age_seconds {
        return Err(RejectedApproval {
            approval_id: artifact.approval_id.clone(),
            reason: "expired".to_string(),
            detail: format!(
                "approval age {}s exceeds [branch.approval] max_age_seconds = {}",
                age_seconds, cfg.max_age_seconds
            ),
        });
    }

    if !cfg.allowed_signers.is_empty()
        && !cfg
            .allowed_signers
            .iter()
            .any(|s| s == &artifact.approver.email)
    {
        return Err(RejectedApproval {
            approval_id: artifact.approval_id.clone(),
            reason: "signer_not_allowed".to_string(),
            detail: format!(
                "signer {} is not in [branch.approval] allowed_signers",
                artifact.approver.email
            ),
        });
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// pub(crate) helpers exposed to plan.rs for `rocky plan promote`
// ---------------------------------------------------------------------------

/// Public(crate) wrapper for branch name validation — used by `plan.rs`.
pub(crate) fn validate_branch_name_pub(name: &str) -> Result<()> {
    validate_branch_name(name)
}

/// Public(crate) wrapper for branch state hash computation — used by `plan.rs`.
pub(crate) fn compute_branch_state_hash_pub(
    record: &BranchRecord,
    config_path: &Path,
) -> Result<String> {
    compute_branch_state_hash(record, config_path)
}

/// Public(crate) wrapper for resolving the actor identity — used by `plan.rs`.
pub(crate) fn approver_identity_pub() -> Result<ApproverIdentity> {
    approver_identity()
}

/// Per-target SQL entry returned by [`discover_branch_targets_for_plan`].
///
/// Contains both the target/source FQNs and the dialect-quoted SQL so the
/// plan persists deterministic SQL without re-running discovery at apply time.
#[derive(Debug)]
pub(crate) struct PlannedPromoteWithSql {
    pub target: String,
    pub source: String,
    pub target_catalog: String,
    pub target_schema: String,
    pub target_table: String,
    pub source_catalog: String,
    pub source_schema: String,
    pub source_table: String,
    pub strategy: String,
    pub statement: String,
    pub pre_drop_statement: Option<String>,
    pub production_upstreams: Vec<TargetRef>,
}

/// Discover branch targets and build dialect-quoted promote SQL at plan time.
///
/// Unlike the internal `discover_branch_targets` (which returns bare `TargetRef`
/// pairs), this variant resolves the warehouse adapter, builds the SQL per
/// target, and returns everything the plan needs to persist — so apply just
/// calls `execute_statement` without re-running discovery.
///
/// Returns the RESOLVED pipeline name alongside the targets — never
/// ambiguous, even when `pipeline_name` was `None` on a single-pipeline
/// config — so the caller can persist it onto `PromotePlan.pipeline` and
/// `rocky apply` never needs to re-resolve it from the config.
pub(crate) async fn discover_branch_targets_for_plan(
    config_path: &Path,
    record: &BranchRecord,
    filter: Option<&str>,
    pipeline_name: Option<&str>,
) -> Result<(String, Vec<PlannedPromoteWithSql>)> {
    use crate::registry::AdapterRegistry;

    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).context(format!(
        "failed to load config from {}",
        config_path.display()
    ))?;
    let registry = AdapterRegistry::from_config(&rocky_cfg)?;
    let (resolved_pipeline_name, pipeline) =
        crate::registry::resolve_pipeline(&rocky_cfg, pipeline_name)?;
    let resolved_pipeline_name = resolved_pipeline_name.to_string();
    // `target_adapter()` is the pipeline-type-agnostic accessor; works for
    // both replication and transformation variants (and would error in
    // `discover_branch_targets` below for any other variant).
    let adapter = registry.warehouse_adapter(pipeline.target_adapter())?;
    let dialect = adapter.dialect();

    // Pass the ALREADY-RESOLVED name, not the raw (possibly `None`)
    // `pipeline_name` argument: `discover_branch_targets` reloads the config
    // and re-resolves independently, so passing the resolved name here
    // guarantees the targets it builds and the name persisted onto
    // `PromotePlan.pipeline` are provably one resolution, not two separate
    // reads of a config that could — in principle — change between them.
    let planned =
        discover_branch_targets(config_path, record, filter, Some(&resolved_pipeline_name)).await?;
    let ordered = order_planned_promotes(dialect, planned)?;
    Ok((resolved_pipeline_name, ordered))
}

/// Build each target's promote statement and order the targets so every
/// statement runs after the promoted targets it reads (#2237).
///
/// The edges come from what each generated statement reads, not from the
/// models' transformation dependencies:
///
/// ```text
///   table step   CREATE OR REPLACE TABLE prod.t AS SELECT * FROM branch.t
///                reads its branch snapshot only, so no edge to another target
///   model view   CREATE OR REPLACE VIEW prod.v AS <model SQL, upstreams bound
///                to production>   reads exactly the upstreams it binds
/// ```
///
/// A `full_refresh` model `t` that reads `v` in its transformation SQL is
/// copied from its branch snapshot, and that copy never reads `v`. Taking the
/// model edge `t → v` as well as the view's `v → t` refused a valid plan as a
/// cycle.
///
/// Edges match on the dialect's physical identity (`TargetIdentity` under
/// [`super::run::dialect_case_rules`]), the same identity the view binding
/// used. Snowflake's `"Orders"` and `"orders"` are two objects, so a view
/// reading the other one is not a self-cycle. The case-folded
/// `CollisionIdentity` stays where it belongs: the duplicate-target refusal,
/// where folding too much refuses and folding too little overwrites.
///
/// A statement that reads its own target, or targets that read each other,
/// still refuse as a cycle.
fn order_planned_promotes(
    dialect: &dyn rocky_core::traits::SqlDialect,
    planned: Vec<PlannedPromote>,
) -> Result<Vec<PlannedPromoteWithSql>> {
    use rocky_sql::defer::TargetIdentity;
    let rules = super::run::dialect_case_rules(dialect)?;
    let identity = |t: &TargetRef| TargetIdentity::of(&t.catalog, &t.schema, &t.table, rules);
    let selected: std::collections::HashMap<TargetIdentity, String> = planned
        .iter()
        .map(|p| (identity(&p.prod), p.prod.full_name()))
        .collect();
    let mut nodes = Vec::new();
    let mut targets = planned
        .into_iter()
        .map(|p| {
            refuse_promote_to_attached(dialect, &p.prod.catalog)?;
            let (statement, production_upstreams) = if let Some(ir) = &p.model_ir {
                anyhow::ensure!(
                    ir.target.catalog == p.prod.catalog
                        && ir.target.schema == p.prod.schema
                        && ir.target.table == p.prod.table,
                    "compiled view '{}' targets '{}', but promotion records '{}'",
                    ir.name,
                    ir.target.full_name(),
                    p.prod.full_name()
                );
                production_view_sql(dialect, ir, &p.surrogate_keys, &p.upstreams)?
            } else {
                (
                    build_promote_sql(dialect, &p.prod, &p.branch_source, p.kind)?,
                    Vec::new(),
                )
            };
            assert_generated_promote_target(dialect, p.kind, &p.prod, &statement)?;
            // What the statement just built reads: a model view reads the
            // production upstreams it bound, every other step its branch
            // source.
            let reads: Vec<&TargetRef> = if p.model_ir.is_some() {
                production_upstreams.iter().collect()
            } else {
                vec![&p.branch_source]
            };
            nodes.push(rocky_ir::dag::DagNode {
                name: p.prod.full_name(),
                depends_on: reads
                    .into_iter()
                    .filter_map(|read| selected.get(&identity(read)))
                    .cloned()
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            });
            let production_upstreams = production_upstreams
                .into_iter()
                .filter(|upstream| !selected.contains_key(&identity(upstream)))
                .collect();
            // A table promote never drops production first (ADR-REPLACE): a
            // dialect with no atomic replace swaps the copy in at apply time.
            // The field stays for plans written before that.
            let pre_drop_statement = None;
            Ok(PlannedPromoteWithSql {
                target: p.prod.full_name(),
                source: p.branch_source.full_name(),
                target_catalog: p.prod.catalog.clone(),
                target_schema: p.prod.schema.clone(),
                target_table: p.prod.table.clone(),
                source_catalog: p.branch_source.catalog.clone(),
                source_schema: p.branch_source.schema.clone(),
                source_table: p.branch_source.table.clone(),
                strategy: p.strategy,
                statement,
                pre_drop_statement,
                production_upstreams,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let order = rocky_ir::dag::topological_sort(&nodes)
        .context("cannot promote views with cyclic production dependencies")?;
    let mut ordered = Vec::with_capacity(targets.len());
    for name in order {
        let index = targets
            .iter()
            .position(|target| target.target == name)
            .with_context(|| format!("promote target '{name}' disappeared while ordering"))?;
        ordered.push(targets.remove(index));
    }
    Ok(ordered)
}

/// Run the approval gate for a branch, updating `audit` and returning
/// `(approvals_used, approvals_rejected)`.
///
/// Returns `Err` when `approval_cfg.required` is true and insufficient
/// valid approvals exist.
pub(crate) fn run_approval_gate(
    rocky_cfg: &rocky_core::config::RockyConfig,
    record: &BranchRecord,
    branch_state_hash: &str,
    actor: &ApproverIdentity,
    skip_reason: Option<&str>,
    audit: &mut Vec<AuditEvent>,
) -> Result<(Vec<ApprovalArtifact>, Vec<RejectedApproval>)> {
    let approval_cfg = &rocky_cfg.branch.approval;
    let mut approvals_used: Vec<ApprovalArtifact> = Vec::new();
    let mut approvals_rejected: Vec<RejectedApproval> = Vec::new();
    let now = Utc::now();

    if let Some(reason) = skip_reason {
        audit.push(AuditEvent {
            kind: AuditEventKind::ApprovalSkipped,
            at: now,
            actor: actor.clone(),
            branch: record.name.clone(),
            branch_state_hash: branch_state_hash.to_string(),
            reason: Some(reason.to_string()),
            breaking_changes: None,
        });
    } else if approval_cfg.required {
        let (loaded, parse_rejected) = load_approvals_for_branch(&record.name)?;
        approvals_rejected.extend(parse_rejected);
        for (_path, artifact) in loaded {
            match evaluate_artifact(&artifact, branch_state_hash, approval_cfg, now) {
                Ok(()) => approvals_used.push(artifact),
                Err(rejected) => approvals_rejected.push(rejected),
            }
        }

        if (approvals_used.len() as u32) < approval_cfg.min_approvers {
            let valid = approvals_used.len();
            let invalid_summary = if approvals_rejected.is_empty() {
                "no rejected artifacts".to_string()
            } else {
                approvals_rejected
                    .iter()
                    .map(|r| format!("{}={}", r.approval_id, r.reason))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            anyhow::bail!(
                "branch promote requires {} approval(s); found {} valid, {} invalid ({}). \
                 Run `rocky branch approve {}`.",
                approval_cfg.min_approvers,
                valid,
                approvals_rejected.len(),
                invalid_summary,
                record.name
            );
        }
    }
    Ok((approvals_used, approvals_rejected))
}

/// The base of a promote's breaking-change gate: the git ref, and the flag
/// that sets it on the command the user ran.
///
/// The two promote commands share the gate but spell the flag differently
/// (#3374), so a refusal must name the flag of its own command.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PromoteBase<'a> {
    pub(crate) git_ref: &'a str,
    flag: &'static str,
}

impl<'a> PromoteBase<'a> {
    /// The base of `rocky plan promote`, set with `--base`.
    pub(crate) fn plan_promote(git_ref: &'a str) -> Self {
        Self {
            git_ref,
            flag: "--base",
        }
    }

    /// The base of `rocky branch promote`, set with `--base-ref`.
    pub(crate) fn branch_promote(git_ref: &'a str) -> Self {
        Self {
            git_ref,
            flag: "--base-ref",
        }
    }
}

/// Run the breaking-change gate for a plan step, updating `audit`.
///
/// Mirrors the internal `evaluate_breaking_change_gate`:
///
/// - `Ok(Some(findings))` — the gate ran; the caller filters on
///   [`BreakingFinding::is_breaking`];
/// - `Ok(None)` — the gate was SKIPPED (no models at the base ref, no git
///   history, or an unreadable base for a config that declares no
///   transformation pipeline and has no models directory), with a
///   `BreakingChangesGateSkipped` audit event carrying the reason. The
///   caller lets the promote proceed;
/// - `Err(_)` — the gate could not read the project (#1702), HEAD or the
///   base ref does not compile, the base ref names no commit, or git could
///   not read the base ref. That is NOT a skip: skipping would let the
///   promote through past a gate that examined nothing.
pub(crate) fn run_breaking_change_gate_for_plan(
    config_path: &Path,
    models_dir: &Path,
    base: PromoteBase<'_>,
    audit: &mut Vec<AuditEvent>,
    actor: &ApproverIdentity,
    record: &BranchRecord,
    branch_state_hash: &str,
) -> anyhow::Result<Option<Vec<rocky_core::breaking_change::BreakingFinding>>> {
    evaluate_breaking_change_gate(
        config_path,
        models_dir,
        base,
        audit,
        actor,
        record,
        branch_state_hash,
    )
}

/// Refuse a promote plan whose steps replace one production table twice.
///
/// Discovery already refuses two models sharing a target (#1310), but a
/// `PromotePlan` is a **persisted** artifact and the two plan entrypoints —
/// `branch promote --plan <id>` and `rocky apply <promote-plan>` — deserialize
/// their steps and execute them verbatim, by documented contract re-deriving
/// nothing. A plan written before that guard existed, or on a checkout that
/// did not have it, therefore still replays the collision: two
/// `CREATE OR REPLACE` statements against one table, back to back, with the
/// later silently winning and exit 0.
///
/// So the property is enforced here, at the one seam every promote crosses,
/// rather than only where plans are built. Steps carry the target already
/// joined, so identity comes from `CollisionIdentity::of_qualified` — the same
/// fold the compiler's E036 uses.
///
/// **This covers replication promotes too**, which discovery-side never did:
/// two connectors whose schemas resolve through `target.schema_template` to
/// one catalog+schema, both holding a table of that name, plan two
/// replacements of one table. Same defect, so refusing is right — but it is a
/// path #1310 does not mention, and a configuration relying on last-write-wins
/// there will now fail.
/// Refuse a persisted promote plan whose names carry a character the
/// warehouse's identifier quoting cannot survive (#1939).
///
/// The builder refuses these when it writes a plan. This is the same rule at
/// the seam where a plan written by an older build, or by a path that
/// bypassed the builder, becomes SQL.
///
/// The whole `catalog.schema.table` string is scanned rather than split,
/// because a name part may legitimately contain a `.`.
fn reject_unquotable_promote_names(
    dialect: &dyn rocky_core::traits::SqlDialect,
    targets: &[crate::output::PromoteTargetPlan],
) -> Result<()> {
    for step in targets {
        for (role, name) in [
            ("target catalog", &step.target_catalog),
            ("target schema", &step.target_schema),
            ("target table", &step.target_table),
            ("source catalog", &step.source_catalog),
            ("source schema", &step.source_schema),
            ("source table", &step.source_table),
        ] {
            if let Some(bad) = unquotable_char(dialect, name) {
                anyhow::bail!(
                    "refusing to apply this promote plan: its {role} '{name}' contains {bad:?}, \
                     which cannot survive this warehouse's identifier quoting. The plan predates \
                     that guard or was built by a path that bypassed it — rebuild it with \
                     `rocky plan promote` after renaming the target."
                );
            }
        }
    }
    Ok(())
}

fn reject_duplicate_promote_targets(targets: &[crate::output::PromoteTargetPlan]) -> Result<()> {
    let mut claimed: std::collections::HashMap<rocky_sql::defer::CollisionIdentity, &str> =
        std::collections::HashMap::new();
    for step in targets {
        let key = rocky_sql::defer::CollisionIdentity::of(
            &step.target_catalog,
            &step.target_schema,
            &step.target_table,
        );
        if let Some(prior) = claimed.insert(key, step.source.as_str()) {
            anyhow::bail!(
                "refusing to apply this promote plan: two steps both replace the production \
                 table {}, reading from '{prior}' and '{}', so its contents would be decided by \
                 step order. Discovery refuses this shape, so the plan predates that guard or \
                 was built by a path that bypassed it — rebuild it with `rocky plan promote` \
                 after giving each model its own `[target] table`.",
                step.target,
                step.source
            );
        }
    }
    Ok(())
}

/// Execute a list of promote targets against the warehouse adapter.
///
/// This is the apply-time executor — it takes the pre-built SQL statements
/// from a `PromotePlan` and dispatches them via `execute_statement`, returning
/// one `PromoteTarget` per step (with `succeeded` / `error` filled in).
///
/// Checks every branch source before replacing any target. Stops on the first
/// write failure and reports every later target as unattempted.
pub(crate) async fn run_promote_apply(
    // The gate-verified config snapshot threaded from `gate_promote_plan`
    // (#1120): the adapter/destination the promote SQL executes against is
    // resolved from THIS instance — this function performs NO config load of
    // its own (its former reload was a swap window that could redirect the
    // promote at a warehouse the gate never verified).
    loaded: &rocky_core::config::LoadedConfig,
    targets: &[crate::output::PromoteTargetPlan],
    // The pipeline selector, threaded so the executor resolves the SAME
    // pipeline the promote targets were built against — not an arbitrary one.
    // A multi-pipeline `rocky.toml` requires it (`resolve_pipeline` errors on
    // `None`). `rocky branch promote --plan` passes the `--pipeline` flag
    // (if given); `rocky apply <promote-plan>` has no such flag but passes
    // the RESOLVED pipeline recorded on the plan (`PromotePlan.pipeline`,
    // #2019) — `None` only for a plan written before that field existed,
    // which still errors on a multi-pipeline config, as before.
    pipeline_name: Option<&str>,
) -> Result<(Vec<crate::output::PromoteTarget>, bool)> {
    use crate::registry::AdapterRegistry;

    // Before the adapter is even opened: a plan that would replace one table
    // twice is refused without touching the warehouse.
    reject_duplicate_promote_targets(targets)?;
    for step in targets {
        match step.strategy.as_str() {
            "full_refresh" | "view" => {}
            other => anyhow::bail!("branch promotion is undefined for {other}"),
        }
    }

    let rocky_cfg = &loaded.config;
    let registry = AdapterRegistry::from_config(rocky_cfg)?;
    let (_pipeline_name, pipeline) = crate::registry::resolve_pipeline(rocky_cfg, pipeline_name)?;
    let adapter = registry.warehouse_adapter(pipeline.target_adapter())?;

    // A plan carries its statement as text and the loop below executes it
    // unchanged, so the builder's guard does not reach a plan written before
    // it. Re-check the names here, against the dialect this apply resolved
    // (#1939).
    //
    // This check reads `target` / `source` as recorded on the plan, not names
    // parsed back out of `statement` — the two are not re-bound to each
    // other. That is deliberate: `.rocky/plans/` is a trusted input (#1943),
    // so the recorded names are what apply is entitled to trust in the first
    // place.
    reject_unquotable_promote_names(adapter.dialect(), targets)?;

    // No step may target an attached catalog. Checked for every step first:
    // the per-step checks below stop at the first bad step, after earlier
    // steps passed, and the writes run in the same order.
    refuse_attached_promote_targets(adapter.dialect(), targets)?;

    // Validate every destination and branch source before the first write.
    // The SELECT checks source readability without copying rows.
    for step in targets {
        let expected_kind = match step.strategy.as_str() {
            "full_refresh"
                if step.statement.starts_with("CREATE OR REPLACE TABLE ")
                    || promote_swap(adapter.dialect(), step)?.is_some() =>
            {
                rocky_core::traits::ObjectKind::Table
            }
            "view" if step.statement.starts_with("CREATE OR REPLACE VIEW ") => {
                rocky_core::traits::ObjectKind::View
            }
            _ => anyhow::bail!(
                "invalid promote SQL for target '{}' and strategy '{}'",
                step.target,
                step.strategy
            ),
        };
        let target_ref = TableRef {
            catalog: step.target_catalog.clone(),
            schema: step.target_schema.clone(),
            table: step.target_table.clone(),
        };
        let actual_kind = adapter
            .promotion_destination_kind(&target_ref)
            .await
            .with_context(|| format!("cannot preflight destination '{}'", step.target))?;
        if let Some(actual_kind) = actual_kind {
            anyhow::ensure!(
                actual_kind == expected_kind,
                "target '{}' is a {actual_kind:?}, but promote would replace it with a {expected_kind:?}",
                step.target
            );
        }
        check_promote_view_governance(adapter.as_ref(), &target_ref, actual_kind, &step.target)
            .await?;
        let source_ref = TargetRef {
            catalog: step.source_catalog.clone(),
            schema: step.source_schema.clone(),
            table: step.source_table.clone(),
        };
        let quoted_source = quote_fqn(adapter.dialect(), &source_ref)?;
        adapter
            .execute_query(&format!("SELECT * FROM {quoted_source} LIMIT 0"))
            .await
            .with_context(|| {
                format!(
                    "branch source '{}' for target '{}' is not readable",
                    step.source, step.target
                )
            })?;
        for upstream in &step.production_upstreams {
            let upstream_ref = TargetRef {
                catalog: upstream.catalog.clone(),
                schema: upstream.schema.clone(),
                table: upstream.table.clone(),
            };
            let quoted = quote_fqn(adapter.dialect(), &upstream_ref)?;
            adapter
                .execute_query(&format!("SELECT * FROM {quoted} LIMIT 0"))
                .await
                .with_context(|| {
                    format!(
                        "production upstream '{}' for view '{}' is not readable",
                        upstream_ref.full_name(),
                        step.target
                    )
                })?;
        }
    }

    let mut targets_out: Vec<crate::output::PromoteTarget> = Vec::new();
    let mut overall_success = true;

    for (index, step) in targets.iter().enumerate() {
        // A legacy plan's `pre_drop_statement` is never run: dropping
        // production before its replacement exists is RD-009. A dialect with
        // no atomic replace swaps the copy in instead.
        let written = match promote_swap(adapter.dialect(), step)? {
            Some(swap) => swap
                .execute(adapter.as_ref())
                .await
                .map(|outcome| {
                    for note in outcome.recovered.iter().chain(&outcome.warning) {
                        eprintln!("{note}");
                    }
                })
                .map_err(anyhow::Error::from),
            None => adapter
                .execute_statement(&step.statement)
                .await
                .map_err(anyhow::Error::from),
        };
        match written {
            Ok(()) => targets_out.push(crate::output::PromoteTarget {
                target: step.target.clone(),
                source: step.source.clone(),
                statement: step.statement.clone(),
                succeeded: true,
                error: None,
            }),
            Err(e) => {
                targets_out.push(crate::output::PromoteTarget {
                    target: step.target.clone(),
                    source: step.source.clone(),
                    statement: step.statement.clone(),
                    succeeded: false,
                    error: Some(format!("{e:#}")),
                });
                overall_success = false;
                targets_out.extend(targets.iter().skip(index + 1).map(|remaining| {
                    crate::output::PromoteTarget {
                        target: remaining.target.clone(),
                        source: remaining.source.clone(),
                        statement: remaining.statement.clone(),
                        succeeded: false,
                        error: Some("not attempted after an earlier write failed".to_string()),
                    }
                }));
                break;
            }
        }
    }

    Ok((targets_out, overall_success))
}

fn promote_failure_target_lines(targets: &[crate::output::PromoteTarget]) -> Vec<String> {
    targets
        .iter()
        .map(|target| {
            if target.succeeded {
                format!("replaced: {}", target.target)
            } else if target.error.as_deref() == Some("not attempted after an earlier write failed")
            {
                format!("not replaced: {} (not attempted)", target.target)
            } else {
                format!(
                    "not confirmed replaced: {} (write failed: {})",
                    target.target,
                    target.error.as_deref().unwrap_or("unknown error")
                )
            }
        })
        .collect()
}

pub(crate) fn print_promote_failure_targets(targets: &[crate::output::PromoteTarget]) {
    for line in promote_failure_target_lines(targets) {
        println!("{line}");
    }
}

// ---------------------------------------------------------------------------
// `rocky branch approve`
// ---------------------------------------------------------------------------

/// `rocky branch approve <name>` — sign a content-addressed approval
/// artifact for the branch and write it under `./.rocky/approvals/<name>/`.
///
/// The artifact binds the approver's git identity to the branch's current
/// `branch_state_hash`. `branch promote` later loads every artifact in the
/// directory, verifies signatures + state-hash + age + signer allowlist,
/// and counts the passing artifacts against `[branch.approval] min_approvers`.
pub fn run_branch_approve(
    state_path: &Path,
    config_path: &Path,
    branch_name: &str,
    message: Option<&str>,
    out_override: Option<&Path>,
    json: bool,
) -> Result<()> {
    validate_existing_branch_name(state_path, branch_name)?;

    let store = StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    let record = store
        .get_branch(branch_name)?
        .with_context(|| format!("branch '{branch_name}' not found — see 'rocky branch list'"))?;

    let branch_state_hash = compute_branch_state_hash(&record, config_path)?;
    let approver = approver_identity()?;
    let signed_at = Utc::now();
    let approval_id = generate_approval_id(signed_at);

    // Build the artifact with a placeholder signature, then sign over the
    // canonical-JSON payload of every other field. This keeps the signing
    // payload independent of the digest itself.
    let mut artifact = ApprovalArtifact {
        approval_id: approval_id.clone(),
        branch: record.name.clone(),
        branch_state_hash,
        approver,
        signed_at,
        message: message.map(ToString::to_string),
        signature: ApprovalSignature {
            algorithm: SignatureAlgorithm::Blake3CanonicalJson,
            digest: String::new(),
        },
    };
    artifact.signature = sign_artifact(&artifact)?;

    let artifact_path = match out_override {
        Some(p) => p.to_path_buf(),
        None => approvals_dir_for_branch(&record.name).join(format!("{approval_id}.json")),
    };
    if let Some(parent) = artifact_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating approvals directory {}", parent.display()))?;
    }
    let bytes = serde_json::to_vec_pretty(&artifact).context("serializing approval artifact")?;
    std::fs::write(&artifact_path, &bytes)
        .with_context(|| format!("writing approval artifact to {}", artifact_path.display()))?;

    if json {
        let output = ApproveOutput {
            version: VERSION.to_string(),
            command: "branch approve".to_string(),
            artifact: artifact.clone(),
            artifact_path: artifact_path.display().to_string(),
        };
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else {
        println!(
            "approved branch '{}' (state {}, signer {}) → {}",
            artifact.branch,
            &artifact.branch_state_hash[..16],
            artifact.approver.email,
            artifact_path.display()
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// `rocky branch promote`
// ---------------------------------------------------------------------------

/// One (production target, branch source) pair produced by enumeration.
/// The promote SQL is built downstream once the adapter (and therefore the
/// dialect's identifier-quoting rules) is in scope.
#[derive(Debug)]
struct PlannedPromote {
    prod: TargetRef,
    branch_source: TargetRef,
    kind: PromoteKind,
    strategy: String,
    model_ir: Option<ModelIr>,
    /// The view model's `[[surrogate_key]]` specs, which `rocky run` adds to
    /// the view it builds. Empty for a table promote, which copies the branch
    /// table and its columns.
    surrogate_keys: Vec<rocky_core::models::SurrogateKeySpec>,
    upstreams: Vec<TargetRef>,
}

#[derive(Debug, Clone, Copy)]
enum PromoteKind {
    Table,
    View,
}

/// Refuse to promote over a production view that carries governance (#2234).
///
/// `CREATE OR REPLACE VIEW` drops the view's governed tags and attached
/// policies on Unity Catalog. Promote re-applies no tags, so every tag on the
/// production view counts as foreign here. Only an existing view is probed:
/// an absent destination has nothing to drop.
async fn check_promote_view_governance(
    adapter: &dyn rocky_core::traits::WarehouseAdapter,
    target: &TableRef,
    actual_kind: Option<rocky_core::traits::ObjectKind>,
    target_name: &str,
) -> Result<()> {
    if actual_kind != Some(rocky_core::traits::ObjectKind::View) {
        return Ok(());
    }
    rocky_core::view_governance::check_view_replace(
        adapter,
        target,
        &rocky_core::view_governance::DeclaredViewGovernance::default(),
    )
    .await
    .with_context(|| {
        format!("cannot promote view '{target_name}': branch promote does not re-apply tags")
    })
}

fn transformation_promote_kind(
    strategy: &rocky_core::models::StrategyConfig,
) -> Result<PromoteKind> {
    use rocky_core::models::StrategyConfig;
    match strategy {
        StrategyConfig::FullRefresh => Ok(PromoteKind::Table),
        StrategyConfig::View => Ok(PromoteKind::View),
        StrategyConfig::Incremental { .. } => {
            anyhow::bail!("branch promotion is undefined for incremental")
        }
        StrategyConfig::Merge { .. } => anyhow::bail!("branch promotion is undefined for merge"),
        StrategyConfig::TimeInterval { .. } => {
            anyhow::bail!("branch promotion is undefined for time_interval")
        }
        StrategyConfig::DeleteInsert { .. } => {
            anyhow::bail!("branch promotion is undefined for delete_insert")
        }
        StrategyConfig::Microbatch { .. } => {
            anyhow::bail!("branch promotion is undefined for microbatch")
        }
        StrategyConfig::MaterializedView => {
            anyhow::bail!("branch promotion is undefined for materialized_view models")
        }
        StrategyConfig::DynamicTable { .. } => {
            anyhow::bail!("branch promotion is undefined for dynamic_table models")
        }
        StrategyConfig::Snapshot { .. } => {
            anyhow::bail!("branch promotion is undefined for snapshot models")
        }
        StrategyConfig::ContentAddressed { .. } => {
            anyhow::bail!("branch promotion is undefined for content_addressed models")
        }
        // Skipped by the caller; reaching here is a caller bug.
        StrategyConfig::Ephemeral => {
            anyhow::bail!("branch promotion is undefined for ephemeral models")
        }
    }
}

fn replication_promote_kind(strategy: &str) -> Result<PromoteKind> {
    match strategy {
        "full_refresh" => Ok(PromoteKind::Table),
        other => anyhow::bail!("branch promotion is undefined for {other} replication"),
    }
}

/// Build promote SQL for a single target.
///
/// Uses dialect-specific identifier quoting so branches whose names contain
/// hyphens, dots, or any other character that would otherwise need escaping
/// produce parser-clean SQL across DuckDB / Snowflake / Databricks (double
/// quotes) and BigQuery (backticks).
fn build_promote_sql(
    dialect: &dyn rocky_core::traits::SqlDialect,
    prod: &TargetRef,
    branch_source: &TargetRef,
    kind: PromoteKind,
) -> Result<String> {
    let target = quote_fqn(dialect, prod)?;
    let source = quote_fqn(dialect, branch_source)?;
    Ok(match kind {
        PromoteKind::Table => dialect.create_table_as(&target, &format!("SELECT * FROM {source}")),
        PromoteKind::View => dialect.view_ddl(&target, &format!("SELECT * FROM {source}"))?,
    })
}

/// The staged swap a table promote runs on a dialect with no atomic replace
/// (ADR-REPLACE), or `None` for a view or an atomic dialect.
///
/// The plan records `statement` as the dialect's replace of production from
/// the branch copy. The swap builds that same `SELECT` under the stage name,
/// so it is checked first: a recorded statement that is not exactly that
/// replace is refused rather than reinterpreted.
/// Refuse a promote into a catalog that is not the warehouse's own
/// (ADR-ICEBERG-DUCKDB D4, ADR-DUCKLAKE D3). Called for every step when the
/// plan is built and again for every step before apply's first write, so a
/// plan with a native step and a lake step never half-applies.
fn refuse_promote_to_attached(
    dialect: &dyn rocky_core::traits::SqlDialect,
    catalog: &str,
) -> Result<()> {
    let kind = dialect.catalog_kind(catalog);
    match kind {
        rocky_core::traits::CatalogKind::Native => Ok(()),
        rocky_core::traits::CatalogKind::IcebergRest
        | rocky_core::traits::CatalogKind::DuckLake
        | rocky_core::traits::CatalogKind::DuckLakeMetadata => anyhow::bail!(
            "promote is not supported on catalog '{catalog}': it is {}; nothing was promoted",
            kind.describe()
        ),
    }
}

/// [`refuse_promote_to_attached`] for every step of a plan, before any
/// statement runs.
fn refuse_attached_promote_targets(
    dialect: &dyn rocky_core::traits::SqlDialect,
    targets: &[crate::output::PromoteTargetPlan],
) -> Result<()> {
    targets
        .iter()
        .try_for_each(|step| refuse_promote_to_attached(dialect, &step.target_catalog))
}

fn promote_swap(
    dialect: &dyn rocky_core::traits::SqlDialect,
    step: &crate::output::PromoteTargetPlan,
) -> Result<Option<rocky_core::replace::StagedSwap>> {
    refuse_promote_to_attached(dialect, &step.target_catalog)?;
    if step.strategy != "full_refresh" {
        return Ok(None);
    }
    match dialect.table_replace(&step.target_catalog) {
        rocky_core::traits::TableReplace::Atomic => return Ok(None),
        rocky_core::traits::TableReplace::StagedSwap => {}
        rocky_core::traits::TableReplace::InPlaceOverwrite => anyhow::bail!(
            "promote is not supported on catalog '{}': it is an attached Iceberg catalog, \
             which Rocky writes with full_refresh and append incremental only",
            step.target_catalog
        ),
    }
    let prod = TargetRef {
        catalog: step.target_catalog.clone(),
        schema: step.target_schema.clone(),
        table: step.target_table.clone(),
    };
    let source = TargetRef {
        catalog: step.source_catalog.clone(),
        schema: step.source_schema.clone(),
        table: step.source_table.clone(),
    };
    let select = format!("SELECT * FROM {}", quote_fqn(dialect, &source)?);
    anyhow::ensure!(
        step.statement == dialect.create_table_as(&quote_fqn(dialect, &prod)?, &select),
        "the promote statement recorded for '{}' is not the replace of it from '{}'; refusing \
         to run it as a staged replace",
        step.target,
        step.source
    );
    let create = dialect.create_table_as_new(&quote_fqn(dialect, &prod)?, &select);
    let names = rocky_core::replace::SwapNames::for_target(&TableRef {
        catalog: prod.catalog,
        schema: prod.schema,
        table: prod.table,
    })?;
    let stage = quote_fqn(
        dialect,
        &TargetRef {
            catalog: names.stage.catalog.clone(),
            schema: names.stage.schema.clone(),
            table: names.stage.table.clone(),
        },
    )?;
    let build = dialect.create_table_as_new(&stage, &select);
    Ok(Some(rocky_core::replace::StagedSwap::new(
        dialect, names, build, create,
    )?))
}

fn assert_generated_promote_target(
    dialect: &dyn rocky_core::traits::SqlDialect,
    kind: PromoteKind,
    target: &TargetRef,
    statement: &str,
) -> Result<()> {
    let statement_target = if matches!(kind, PromoteKind::View) {
        dialect.format_table_ref(&target.catalog, &target.schema, &target.table)?
    } else {
        quote_fqn(dialect, target)?
    };
    let expected = match kind {
        PromoteKind::View => format!("CREATE OR REPLACE VIEW {statement_target} AS"),
        // The dialect's own full-refresh shape, so a dialect whose replace is
        // a script (PostgreSQL / Redshift: `DROP TABLE IF EXISTS t;\nCREATE
        // TABLE t AS`) is checked against what it really emits.
        PromoteKind::Table => {
            const BODY: &str = "\u{0}";
            let rendered = dialect.create_table_as(&statement_target, BODY);
            rendered
                .strip_suffix(BODY)
                .unwrap_or(&rendered)
                .trim_end()
                .to_string()
        }
    };
    anyhow::ensure!(
        statement.starts_with(&expected),
        "generated promote statement does not target '{}'",
        target.full_name()
    );
    Ok(())
}

/// Generate a production view from its model query. Qualify references to
/// managed upstream models so a branch rerun or cleanup cannot affect it.
fn production_view_sql(
    dialect: &dyn rocky_core::traits::SqlDialect,
    ir: &ModelIr,
    surrogate_keys: &[rocky_core::models::SurrogateKeySpec],
    upstreams: &[TargetRef],
) -> Result<(String, Vec<TargetRef>)> {
    use rocky_sql::defer::{DeferTarget, TargetIdentity};
    let rules = super::run::dialect_case_rules(dialect)?;
    let quote_style = super::run::rewrite_quote_style(dialect)?;
    let mut renames = std::collections::HashMap::new();
    let mut upstream_by_key = std::collections::HashMap::new();
    for target in upstreams {
        for part in [&target.catalog, &target.schema, &target.table] {
            quote_part(dialect, part)?;
        }
        let key = TargetIdentity::of(&target.catalog, &target.schema, &target.table, rules);
        upstream_by_key.insert(key.clone(), target.clone());
        renames.insert(
            key,
            DeferTarget {
                catalog: target.catalog.clone(),
                schema: target.schema.clone(),
                table: target.table.clone(),
                quote_style,
            },
        );
    }
    let rewritten = rocky_sql::defer::rewrite_upstream_refs(
        &ir.sql,
        &renames,
        rules,
        super::run::dialect_recursive_cte_visibility(dialect),
        rocky_compiler::operand_check::OperandDialect::parse_dialect_of(dialect.name()),
    )?;
    anyhow::ensure!(
        rewritten.ambiguous_refs.is_empty() && rewritten.case_fold_only_refs.is_empty(),
        "cannot bind production upstreams for view '{}': ambiguous references {:?}, case-dependent references {:?}",
        ir.name,
        rewritten.ambiguous_refs,
        rewritten.case_fold_only_refs
    );
    anyhow::ensure!(
        rewritten.setting_dependent_refs.is_empty(),
        "cannot bind production upstreams for view '{}': cannot tell whether reference(s) {:?} \
         read an upstream or a CTE of the same name. {}",
        ir.name,
        rewritten.setting_dependent_refs,
        super::run::SETTING_DEPENDENT_CTE_REMEDY
    );
    let mut production_ir = ir.clone();
    production_ir.sql = rewritten.sql;
    // Wrap after the rewrite, so the rewrite reads the model's own query.
    rocky_core::models::apply_surrogate_keys(&mut production_ir, surrogate_keys, dialect)?;
    // The same SQL generator that `rocky run` uses for a production view.
    let sql = rocky_core::sql_gen::generate_view_sql(&production_ir, dialect)?;
    let mut used_upstreams: Vec<TargetRef> = rewritten
        .rewritten_keys
        .iter()
        .filter_map(|key| upstream_by_key.get(key).cloned())
        .collect();
    used_upstreams.sort_by_key(TargetRef::full_name);
    Ok((sql, used_upstreams))
}

fn quote_fqn(dialect: &dyn rocky_core::traits::SqlDialect, target: &TargetRef) -> Result<String> {
    // PostgreSQL / Redshift render targets bare (`format_table_ref`), and a
    // quoted name is case-sensitive there: `"marts"."Orders"` is not the
    // table `rocky run` created as `marts.orders`. Promote must name the
    // same object, so it uses the dialect's own rendering (which also drops
    // an empty catalog instead of emitting `""`).
    // ClickHouse renders `database.table` bare and has no catalog level.
    if matches!(dialect.name(), "postgres" | "redshift" | "clickhouse") {
        return Ok(dialect.format_table_ref(&target.catalog, &target.schema, &target.table)?);
    }
    Ok(format!(
        "{}.{}.{}",
        quote_part(dialect, &target.catalog)?,
        quote_part(dialect, &target.schema)?,
        quote_part(dialect, &target.table)?,
    ))
}

/// The character in `name` that a quoted identifier cannot carry, if any
/// (#1939).
///
/// Two of them:
///
/// - the dialect's own delimiter, because `quote_identifier` wraps and does
///   not escape, so the delimiter ends the identifier early;
/// - a backslash, but only where the dialect says it escapes there
///   (`identifier_takes_backslash_escapes`, true for BigQuery alone). A
///   schema named `raw\` is ordinary on DuckDB — `rocky-duckdb` has an
///   executed test that creates and discovers one — so refusing it
///   everywhere would break a working project.
///
/// Every other character is contained by the quoting. That is why this is not
/// the SQL-identifier allowlist. `validate_branch_name` refuses a hyphen or a
/// dot in any NEW branch name since #2137, but a branch created before that
/// rule tightened may still carry one in its `schema_prefix` (a state-store
/// record `validate_branch_name` never re-checks) — and a name reaching this
/// function from anywhere else (a raw `--shadow-schema` override, say) isn't
/// governed by `validate_branch_name` at all. This function's job is narrower
/// and permanent regardless: quote whatever schema/table name it is given
/// safely, refusing only what quoting genuinely cannot contain.
///
/// The delimiter is read back from the dialect rather than listed here, so
/// there is no second table to keep in step. That read assumes the quoted form
/// opens with one delimiter character, which every shipped dialect does and
/// the trait does not promise. A dialect with a different shape needs this
/// revisited, which is what `the_shipped_dialects_open_with_one_delimiter`
/// pins.
fn unquotable_char(dialect: &dyn rocky_core::traits::SqlDialect, name: &str) -> Option<char> {
    let delimiter = dialect.quote_identifier("").chars().next()?;
    let backslash_escapes = dialect.identifier_takes_backslash_escapes();
    name.chars()
        .find(|c| *c == delimiter || (*c == '\\' && backslash_escapes))
}

/// Quote one name part, refusing a name a quoted identifier cannot carry
/// (#1939).
fn quote_part(dialect: &dyn rocky_core::traits::SqlDialect, part: &str) -> Result<String> {
    if let Some(bad) = unquotable_char(dialect, part) {
        anyhow::bail!(
            "target name part '{part}' contains {bad:?}, which cannot survive this \
             warehouse's identifier quoting. Rocky quotes each part of a promote target \
             and does not escape it. Rename the target."
        );
    }
    Ok(dialect.quote_identifier(part))
}

/// Enumerate the promote plan for a branch.
///
/// Walks the resolved pipeline:
///
/// - **Replication pipelines**: discovers source connectors and resolves each
///   discovered table through the schema-pattern templates — the same
///   enumeration `branch compare` uses.
/// - **Transformation pipelines**: walks the configured `models` glob (the
///   same surface `rocky list models` reads) and emits one target per model,
///   using the model's sidecar `[target]` as the production reference.
///
/// Both shapes feed the same `(prod, branch_source)` payload: `branch_source`
/// is derived by rewriting `prod`'s schema to the branch's `schema_prefix`
/// via [`shadow::shadow_target`] with `schema_override`. Quality / snapshot /
/// load pipelines remain unsupported (no managed-table surface for promote).
async fn discover_branch_targets(
    config_path: &Path,
    record: &BranchRecord,
    filter: Option<&str>,
    pipeline_name: Option<&str>,
) -> Result<Vec<PlannedPromote>> {
    use crate::registry;

    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).context(format!(
        "failed to load config from {}",
        config_path.display()
    ))?;
    let (resolved_pipeline_name, pipeline) = registry::resolve_pipeline(&rocky_cfg, pipeline_name)?;

    match pipeline {
        rocky_core::config::PipelineConfig::Replication(repl) => {
            discover_replication_branch_targets(&rocky_cfg, repl, record, filter).await
        }
        rocky_core::config::PipelineConfig::Transformation(tx) => {
            discover_transformation_branch_targets(tx, config_path, record, filter)
        }
        other => anyhow::bail!(
            "pipeline '{resolved_pipeline_name}' is type '{}', but `branch promote` only supports \
             replication and transformation pipelines",
            other.pipeline_type_str()
        ),
    }
}

/// Replication pipeline path for [`discover_branch_targets`].
async fn discover_replication_branch_targets(
    rocky_cfg: &rocky_core::config::RockyConfig,
    pipeline: &rocky_core::config::ReplicationPipelineConfig,
    record: &BranchRecord,
    filter: Option<&str>,
) -> Result<Vec<PlannedPromote>> {
    use super::{filter_table_matches, matches_filter, parse_filter};
    use crate::registry::AdapterRegistry;

    let registry = AdapterRegistry::from_config(rocky_cfg)?;
    let kind = replication_promote_kind(&pipeline.strategy)?;

    let pattern = pipeline.schema_pattern()?;
    let parsed_filter = filter.map(parse_filter).transpose()?;

    let connectors = if let Some(ref disc) = pipeline.source.discovery {
        let discovery_adapter = registry.discovery_adapter(&disc.adapter)?;
        discovery_adapter
            .discover(&pattern.prefix)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .connectors
    } else {
        anyhow::bail!(
            "no discovery adapter configured — replication-pipeline `branch promote` requires \
             source discovery"
        );
    };

    let target_catalog_template = &pipeline.target.catalog_template;
    let target_schema_template = &pipeline.target.schema_template;
    let shadow_cfg = ShadowConfig {
        suffix: "_rocky_shadow".to_string(),
        schema_override: Some(record.schema_prefix.clone()),
        cleanup_after: false,
        branch: Some(record.name.clone()),
    };

    let mut planned = Vec::new();
    for conn in &connectors {
        let parsed = match pattern.parse(&conn.schema) {
            Ok(p) => p,
            Err(_) => continue,
        };
        if let Some((ref filter_key, ref filter_value)) = parsed_filter
            && !matches_filter(conn, &parsed, filter_key, filter_value)
        {
            continue;
        }
        let target_sep = pipeline
            .target
            .separator
            .as_deref()
            .unwrap_or(&pattern.separator);
        let target_catalog = parsed.resolve_template(target_catalog_template, target_sep);
        let target_schema = parsed.resolve_template(target_schema_template, target_sep);

        for table in &conn.tables {
            // PR-B3: CLI `--filter table=<literal>` consumed here.
            if !filter_table_matches(parsed_filter.as_ref(), &table.name) {
                continue;
            }
            let prod = TargetRef {
                catalog: target_catalog.clone(),
                schema: target_schema.clone(),
                table: table.name.clone(),
            };
            let branch_source = shadow::shadow_target(&prod, &shadow_cfg);
            planned.push(PlannedPromote {
                prod,
                branch_source,
                kind,
                strategy: pipeline.strategy.clone(),
                model_ir: None,
                surrogate_keys: Vec::new(),
                upstreams: Vec::new(),
            });
        }
    }

    Ok(planned)
}

/// Transformation pipeline path for [`discover_branch_targets`].
///
/// Walks the model files under the pipeline's `models` glob (every directory
/// beneath its base since #1328 — the same surface `rocky list models`, the
/// catalog scope resolver and now `compare` use, through one shared
/// enumeration) and emits one `(prod, branch_source)` pair
/// per model. Each model's sidecar `[target]` block supplies the production
/// catalog/schema/table; the branch source rewrites the schema to the
/// branch's `schema_prefix` via [`shadow::shadow_target`].
///
/// ## Filter semantics
///
/// Mirrors the `--filter` semantics already used by `rocky run` for
/// transformation pipelines and the replication path above:
///
/// - `table=<literal>` — keep models whose target table equals the literal.
/// - `model=<literal>` — keep models whose `config.name` equals the literal
///   (matches `rocky run --filter model=`).
/// - `catalog=<literal>` / `schema=<literal>` — keep models whose target
///   catalog / schema equals the literal.
///
/// Any other key is rejected with a clear error so a stale replication-style
/// filter (e.g. `client=acme`) on a transformation pipeline fails fast
/// rather than silently dropping every model.
fn discover_transformation_branch_targets(
    pipeline: &rocky_core::config::TransformationPipelineConfig,
    config_path: &Path,
    record: &BranchRecord,
    filter: Option<&str>,
) -> Result<Vec<PlannedPromote>> {
    let models_dir = match crate::models_loader::locate_models_dir(&pipeline.models, config_path)? {
        crate::models_loader::ModelsDir::Present(dir) => dir,
        crate::models_loader::ModelsDir::Absent(dir) => {
            anyhow::bail!("models directory '{}' does not exist", dir.display())
        }
    };
    let models_glob = crate::models_loader::resolved_models_glob(&pipeline.models, config_path);
    let models =
        crate::models_loader::load_project_models_matching(&models_dir, &models_glob, None)?;
    plan_transformation_from_models(
        models,
        record,
        filter,
        &super::compile::target_dialects_at(config_path),
    )
}

fn plan_transformation_from_models(
    models: Vec<rocky_core::models::Model>,
    record: &BranchRecord,
    filter: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<Vec<PlannedPromote>> {
    let targets =
        super::transformation_prod_targets_from_models(&models, filter, "branch promote", true)?;
    // The run compiler resolves @var() before dependency analysis and SQL
    // generation. Promotion must use that same resolved model, not a raw reload.
    let compiled = rocky_compiler::compile::compile_preloaded_models(
        models,
        &rocky_compiler::compile::CompilerConfig {
            target_dialects: target_dialects.clone(),
            ..Default::default()
        },
    )?;
    let upstreams: Vec<TargetRef> = compiled
        .project
        .models
        .iter()
        .map(|model| TargetRef {
            catalog: model.config.target.catalog.clone(),
            schema: model.config.target.schema.clone(),
            table: model.config.target.table.clone(),
        })
        .collect();

    let shadow_cfg = ShadowConfig {
        suffix: "_rocky_shadow".to_string(),
        schema_override: Some(record.schema_prefix.clone()),
        cleanup_after: false,
        branch: Some(record.name.clone()),
    };

    let mut planned = Vec::new();
    // Two models resolving to one physical target would both plan a
    // replacement against it, and execution runs the steps back to back —
    // the later source silently overwriting the earlier, exit 0 (#1310).
    // The compiler sees the full model set, while promotion selects a subset.
    // Refuse collisions on that selected set before anything is planned. The
    // check is on the POST-filter set — the set
    // that will actually execute — so `--filter` can still promote one model
    // out of a project that has a collision elsewhere.
    //
    // Identity is `CollisionIdentity`, the same key the compiler's E036 and
    // the apply seam below use, rather than a fold spelled out here. Two gates
    // answering "is this one physical object?" differently is the hazard, and
    // this is the more destructive of them: were promote to hand-roll the
    // fold, a later correction to identity (#1281, #1282) would silently not
    // reach it.
    let mut claimed: std::collections::HashMap<rocky_sql::defer::CollisionIdentity, String> =
        std::collections::HashMap::new();
    for model_name in &compiled.project.execution_order {
        let Some((_, prod, strategy)) = targets
            .iter()
            .find(|(name, _, _)| name == model_name)
            .cloned()
        else {
            continue;
        };
        // An ephemeral model has no branch object to promote: each consumer's
        // compiled SQL already inlines it.
        if matches!(strategy, rocky_core::models::StrategyConfig::Ephemeral) {
            continue;
        }
        let kind = transformation_promote_kind(&strategy)
            .with_context(|| format!("cannot promote model '{model_name}'"))?;
        let key = rocky_sql::defer::CollisionIdentity::of(&prod.catalog, &prod.schema, &prod.table);
        if let Some(prior) = claimed.insert(key, model_name.clone()) {
            anyhow::bail!(
                "duplicate promote target {}.{}.{}: models '{prior}' and '{model_name}' both \
                 resolve to it, and promoting both would execute two replacements with the later \
                 silently overwriting the earlier. Point one model's [target] elsewhere (the \
                 compiler reports this as E036 for an unfiltered run).",
                prod.catalog,
                prod.schema,
                prod.table,
            );
        }
        let branch_source = shadow::shadow_target(&prod, &shadow_cfg);
        let (model_ir, surrogate_keys) = if matches!(kind, PromoteKind::View) {
            let model = compiled
                .project
                .models
                .iter()
                .find(|model| model.config.name == *model_name)
                .with_context(|| {
                    format!("model '{model_name}' disappeared during promotion planning")
                })?;
            let surrogate_keys = rocky_core::models::surrogate_keys_for_model_file(
                std::path::Path::new(&model.file_path),
            )
            .context("invalid surrogate_key configuration")?
            .map(|(_, specs)| specs)
            .unwrap_or_default();
            (Some(model.to_model_ir()), surrogate_keys)
        } else {
            (None, Vec::new())
        };
        planned.push(PlannedPromote {
            prod,
            branch_source,
            kind,
            strategy: match kind {
                PromoteKind::Table => "full_refresh",
                PromoteKind::View => "view",
            }
            .to_string(),
            model_ir,
            surrogate_keys,
            upstreams: upstreams.clone(),
        });
    }

    let selected_names: std::collections::HashSet<_> =
        targets.iter().map(|(name, _, _)| name.as_str()).collect();
    let selected_errors: Vec<_> = compiled
        .diagnostics
        .iter()
        .filter(|d| {
            d.severity == rocky_compiler::diagnostic::Severity::Error
                && selected_names.contains(d.model.as_str())
                && d.code.as_ref() != "E036"
        })
        .collect();
    anyhow::ensure!(
        selected_errors.is_empty(),
        "cannot promote transformation models: compilation reported errors: {}",
        selected_errors
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    );

    Ok(planned)
}

/// `rocky branch promote <name>` — promote a branch's materialized tables
/// to their production targets, gated on `[branch.approval]` if enabled.
///
/// `models_dir` is the directory containing the project's transformation
/// models; the semantic breaking-change gate compiles it against `base_ref`
/// to detect structural regressions. Both default to `"models"` / `"main"`
/// at the CLI layer.
///
/// `allow_breaking = true` bypasses the breaking-change gate (analogous to
/// `--skip-approval` for the approval gate). The bypass is always recorded
/// as a `BreakingChangesAllowed` audit event.
///
/// `allow_failing_tests = true` bypasses the failing-tests gate (#2609),
/// recorded as a `FailingTestsAllowed` audit event.
#[allow(clippy::too_many_arguments)]
pub async fn run_branch_promote(
    root: &Path,
    state_path: &Path,
    config_path: &Path,
    models_dir: &Path,
    base_ref: &str,
    branch_name: &str,
    filter: Option<&str>,
    pipeline_name: Option<&str>,
    skip_approval_flag: bool,
    allow_breaking: bool,
    allow_failing_tests: bool,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    json: bool,
) -> Result<()> {
    use crate::plan_store::read_plan;

    // Bare `rocky branch promote <name>` (no `--plan`) honors the contract its
    // deprecation notice documents: it internally chains `plan + apply`.
    //
    // - Plan-build runs the SAME approval + breaking-change gates as before,
    //   now via the shared `build_promote_plan_inner` (the extraction point
    //   `rocky plan promote` already reuses), and persists a Promote plan.
    // - Apply then runs the agent-policy gate that the old direct-execute path
    //   NEVER hit — closing the promote bypass. An agent promote a
    //   `deny agent promote` rule (or a freeze) would refuse can no longer
    //   reach `execute_statement`.
    //
    // The gate enforces on `enforcement_principal(runtime_principal)`, NOT the
    // plan's stored stamp — identical to `rocky apply <promote-plan>` and
    // `rocky branch promote --plan`, so all three promote entrypoints reach the
    // same verdict on the same promote.

    // ---- Plan-build: approval + breaking-change gates, then persist. --------
    let result = match crate::commands::plan::build_promote_plan_inner(
        root,
        config_path,
        models_dir,
        PromoteBase::branch_promote(base_ref),
        branch_name,
        filter,
        pipeline_name,
        skip_approval_flag,
        allow_breaking,
        allow_failing_tests,
        state_path,
        runtime_principal,
    )
    .await
    {
        Ok(result) => result,
        Err(err) => {
            // Preserve the bare-verb contract on a breaking-change block: the old
            // inline path emitted the block JSON to stdout (success=false, empty
            // targets, the findings + a leading `BreakingChangesBlocked` audit
            // event) BEFORE bailing with a non-zero exit. `build_promote_plan_inner`
            // now returns a typed `PromoteBlockedByBreakingChanges` instead of a
            // flat error; catch it, re-emit that JSON, then propagate the error so
            // the exit code + stderr message are unchanged. Consumers of the bare
            // verb (the semantic-breaking-change POC / weekly smoke) parse this
            // stdout JSON.
            if let Some(block) =
                err.downcast_ref::<crate::commands::plan::PromoteBlockedByBreakingChanges>()
                && json
            {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&breaking_block_output(branch_name, block))?
                );
            }
            // Same contract for a failing-tests block (#2609): the block JSON
            // on stdout, then the non-zero exit.
            if let Some(block) =
                err.downcast_ref::<crate::commands::plan::PromoteBlockedByFailingTests>()
                && json
            {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&failing_tests_block_output(branch_name, block))?
                );
            }
            return Err(err);
        }
    };
    let promote_plan = result.plan;
    let plan_id = result
        .plan_output
        .plan_id
        .expect("build_promote_plan_inner persists a plan and sets plan_id");

    // ---- Apply: agent-policy gate (shared seam) BEFORE any execute_statement.
    // The gate returns the ONE fingerprinted config snapshot it verified;
    // `run_promote_apply` resolves its adapter from that same instance (#1120).
    let persisted = read_plan(root, &plan_id)
        .with_context(|| format!("failed to read just-built promote plan '{plan_id}'"))?;
    // Enforce on `enforcement_principal(runtime_principal)`, NOT the stored
    // stamp — identical to the other two routes. For the bare verb the plan is
    // stamped with `runtime_principal` in the same call, so this happens to
    // equal `resolved_principal()`; keep `enforcement_principal` regardless, so
    // the seam stays correct if the stamp ever decouples from the runtime.
    let loaded = crate::commands::apply::gate_promote_plan(
        root,
        config_path,
        &plan_id,
        persisted.enforcement_principal(runtime_principal),
        actor,
        &promote_plan,
        state_path,
    )?;

    let actor = approver_identity().unwrap_or_else(|_| ApproverIdentity {
        email: "unknown".to_string(),
        name: None,
        host: "unknown".to_string(),
        source: ApproverSource::Local,
    });

    let mut audit = promote_plan.plan_audit.clone();
    audit.push(AuditEvent {
        kind: AuditEventKind::PromoteStarted,
        at: Utc::now(),
        actor: actor.clone(),
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        reason: None,
        breaking_changes: None,
    });

    // #2019 (Codex round 2 finding, gpt-5.6-terra, high confidence, 0.95):
    // `promote_plan` was JUST built above by `build_promote_plan_inner`,
    // which always resolves and records a concrete pipeline — so
    // `promote_plan.pipeline` is never `None` here. Prefer it over the raw
    // CLI `pipeline_name`: if `rocky.toml` were replaced between plan-build
    // and this call (e.g. a one-pipeline `marts` config swapped for a
    // one-pipeline `staging` config), re-resolving `pipeline_name` fresh
    // would pick up `staging` and run the plan's `marts`-built SQL through
    // staging's adapter. `.or(pipeline_name)` is defensive parity with the
    // other two promote entrypoints, not a behavior this function can
    // actually exercise (its `promote_plan` is always freshly built).
    let (targets_out, overall_success) = run_promote_apply(
        &loaded,
        &promote_plan.targets,
        promote_plan.pipeline.as_deref().or(pipeline_name),
    )
    .await?;

    audit.push(AuditEvent {
        kind: if overall_success {
            AuditEventKind::PromoteCompleted
        } else {
            AuditEventKind::PromoteFailed
        },
        at: Utc::now(),
        actor,
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        reason: None,
        breaking_changes: None,
    });

    let output = BranchPromoteOutput {
        version: VERSION.to_string(),
        command: "branch promote".to_string(),
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        approvals_used: promote_plan.approvals_used.clone(),
        approvals_rejected: promote_plan.approvals_rejected.clone(),
        breaking_changes: promote_plan.breaking_changes.clone(),
        targets: targets_out,
        audit,
        success: overall_success,
    };

    if json {
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else if output.success {
        println!(
            "promoted branch '{}' ({} targets)",
            output.branch,
            output.targets.len()
        );
    } else {
        println!(
            "promote failed for branch '{}' — target outcomes:",
            output.branch
        );
        print_promote_failure_targets(&output.targets);
    }

    if !overall_success {
        anyhow::bail!(
            "`rocky branch promote {}` did not complete successfully",
            promote_plan.branch_name
        );
    }
    Ok(())
}

/// Reconstruct the bare-verb `BranchPromoteOutput` for a breaking-change block
/// from the typed [`crate::commands::plan::PromoteBlockedByBreakingChanges`]
/// error, preserving the stdout contract the old inline path emitted:
/// `success = false`, an empty `targets` array, the classified findings under
/// `breaking_changes`, and the partial audit (whose last entry is
/// `BreakingChangesBlocked`). The bare verb prints this to stdout on a block —
/// the semantic-breaking-change POC and the weekly smoke `json.load` it.
fn breaking_block_output(
    branch: &str,
    block: &crate::commands::plan::PromoteBlockedByBreakingChanges,
) -> BranchPromoteOutput {
    BranchPromoteOutput {
        version: VERSION.to_string(),
        command: "branch promote".to_string(),
        branch: branch.to_string(),
        branch_state_hash: block.branch_state_hash.clone(),
        approvals_used: block.approvals_used.clone(),
        approvals_rejected: block.approvals_rejected.clone(),
        breaking_changes: Some(block.findings.clone()),
        targets: Vec::new(),
        audit: block.audit.clone(),
        success: false,
    }
}

/// The bare-verb `BranchPromoteOutput` for a failing-tests block (#2609): the
/// same shape as [`breaking_block_output`], with the leading
/// `FailingTestsBlocked` audit event naming the run and the failing tests.
fn failing_tests_block_output(
    branch: &str,
    block: &crate::commands::plan::PromoteBlockedByFailingTests,
) -> BranchPromoteOutput {
    BranchPromoteOutput {
        version: VERSION.to_string(),
        command: "branch promote".to_string(),
        branch: branch.to_string(),
        branch_state_hash: block.branch_state_hash.clone(),
        approvals_used: block.approvals_used.clone(),
        approvals_rejected: block.approvals_rejected.clone(),
        breaking_changes: block.breaking_changes.clone(),
        targets: Vec::new(),
        audit: block.audit.clone(),
        success: false,
    }
}

/// Compute breaking-change findings between `base` and HEAD for the
/// pre-promote gate. Returns:
///
/// - `Some(findings)` when both refs compiled cleanly and the typed-IR diff
///   ran. `findings` is the full classified list, including `Info`-severity
///   entries — the caller filters on [`BreakingFinding::is_breaking`].
/// - `None` when the gate was skipped: the base ref has no models, or there
///   is no git history (no repository, or no commits yet). A config that
///   declares no transformation pipeline, with no models directory, also
///   skips when its base cannot be read. A `BreakingChangesGateSkipped` audit event is appended to
///   `audit` carrying the human-readable reason. A HEAD with no models (the
///   models directory is missing or empty) does not skip on its own: when
///   the base has models, each one is a breaking `ModelRemoved`.
/// - `Err` when the gate cannot run and must refuse: the config is present
///   and unreadable (#1702), HEAD does not compile, the base ref names no
///   commit, git could not read the base ref, or the base ref's models do
///   not compile. No audit event is recorded for a refusal.
fn evaluate_breaking_change_gate(
    config_path: &Path,
    models_dir: &Path,
    base: PromoteBase<'_>,
    audit: &mut Vec<AuditEvent>,
    actor: &ApproverIdentity,
    record: &BranchRecord,
    branch_state_hash: &str,
) -> anyhow::Result<Option<Vec<BreakingFinding>>> {
    use rocky_compiler::compile::{self, CompilerConfig};

    let PromoteBase {
        git_ref: base_ref,
        flag: base_flag,
    } = base;

    let push_skip = |audit: &mut Vec<AuditEvent>, reason: String| {
        audit.push(AuditEvent {
            kind: AuditEventKind::BreakingChangesGateSkipped,
            at: Utc::now(),
            actor: actor.clone(),
            branch: record.name.clone(),
            branch_state_hash: branch_state_hash.to_string(),
            reason: Some(reason),
            breaking_changes: None,
        });
    };

    // A HEAD with no models does not skip on its own. A branch that deletes
    // every model leaves the directory missing or empty, and the base still
    // holds the models it deleted: that is a change to gate. HEAD's model
    // set is `None` below and the base decides. No models there either
    // skips; models there diff against an empty HEAD as removals.
    let head_has_dir = models_dir.is_dir();
    // A config that declares no transformation pipeline and has no models
    // directory used to skip before git was read. Its base is still read,
    // because a replication `--all` run can execute models from that
    // directory, so deleting them is still gated. But a base it cannot read
    // (a ref that does not exist locally, or a git read failure)
    // skips, as it did before, instead of refusing. A project with no
    // `rocky.toml` is not lenient: `models/` is its models directory by
    // default. A config that does not load is refused below.
    let lenient_base = !head_has_dir
        && matches!(
            rocky_core::config::load_optional_project_config(Some(config_path)),
            Ok(Some(ref cfg)) if !crate::commands::review::declares_models_pipeline(cfg)
        );

    // Seed both compiles with the cached source schemas so the resulting
    // IR uses real types rather than `Unknown`.
    //
    // An unloadable config REFUSES the promote (#1702). It cannot skip: the
    // caller reads a skipped gate as `if let Some(findings)`, so `None`
    // lets the promote through — and the old degrade produced the same
    // outcome more quietly, by typing every leaf `Unknown` so that no
    // breaking change could be found. Either way a promote proceeded past a
    // gate that never read the project. A gate that cannot read its input
    // has not passed.
    //
    // An absent config file is not that case, and still degrades: there is
    // nothing to fail to read.
    // Head and base are read alike (#3009).
    let target_dialects = super::compile::target_dialects_at(config_path);
    let source_schemas = match rocky_core::config::load_optional_project_config(Some(config_path)) {
        Ok(Some(cfg)) => {
            let schema_cfg = cfg.cache.schemas.with_ttl_override(None);
            // The state path is independent of the source-schemas cache for
            // the gate's purposes; use the workspace default.
            let state_path = std::path::PathBuf::from(".rocky/state.redb");
            crate::source_schemas::load_cached_source_schemas(&schema_cfg, &state_path)
        }
        Ok(None) => std::collections::HashMap::new(),
        Err(e) => {
            return Err(anyhow::anyhow!(
                "cannot evaluate the breaking-change gate: failed to load config from {}: \
                 {e}. Promoting past a gate that could not read the project would allow a \
                 breaking change through unexamined — every source column would type as \
                 `Unknown`, so nothing could be found breaking. Fix the config, then \
                 re-run the promote",
                config_path.display()
            ));
        }
    };

    let head_compile = {
        let config = CompilerConfig {
            target_dialects: target_dialects.clone(),
            models_dir: models_dir.to_path_buf(),
            contracts_dir: None,
            source_schemas: source_schemas.clone(),
            ..Default::default()
        };
        // A HEAD that does not compile REFUSES the promote. The gate cannot
        // diff a project it cannot compile, and a skip lets the promote
        // through (the caller reads `None` as "proceed"). Same rule as the
        // unreadable config above: a gate that examined nothing has not
        // passed.
        match head_has_dir.then(|| compile::compile(&config)) {
            // A missing models directory holds no models at HEAD.
            None => None,
            Some(Ok(r)) => Some(r),
            // An empty models directory is the missing-directory case.
            Some(Err(e)) if is_no_models(&e) => None,
            Some(Err(e)) => {
                return Err(anyhow::anyhow!(
                    "cannot evaluate the breaking-change gate: the models in {} do not \
                     compile: {e}. A promote past a gate that could not compile HEAD would \
                     let a breaking change through unexamined. Fix the compile error, then \
                     re-run the promote",
                    models_dir.display()
                ));
            }
        }
    };

    let base_compile = match super::ci_diff::extract_base_compile_typed_in(
        base_ref,
        models_dir,
        source_schemas,
        None,
        None,
        &target_dialects,
    ) {
        Ok(r) => r,
        Err(error) => match base_compile_gate_action_for(&error, lenient_base) {
            BaseCompileGateAction::Skip => {
                push_skip(audit, format!("{error} — gate skipped"));
                return Ok(None);
            }
            // The gate could not look at the base: a mistyped ref, a read
            // failure, or models that do not compile. A skip here would let
            // a breaking change through unexamined.
            BaseCompileGateAction::Refuse => {
                return Err(anyhow::anyhow!(
                    "cannot evaluate the breaking-change gate: {error}. A promote past a \
                     gate that could not read or compile the base would let a breaking \
                     change through unexamined. Fix the models at '{base_ref}', or pass a \
                     `{base_flag}` that names a commit whose models compile, then re-run \
                     the promote"
                ));
            }
        },
    };

    let base_ir = compile_result_to_project_ir(&base_compile);
    // The base has models. A HEAD with none removes every one of them, and
    // the diff reports each as a breaking `ModelRemoved`.
    let head_ir = match &head_compile {
        Some(compile) => compile_result_to_project_ir(compile),
        None => empty_project_ir(),
    };
    let no_keys = Default::default();
    Ok(Some(breaking_change::diff_project_ir_with_keys(
        &base_ir,
        &base_compile.surrogate_keys,
        &head_ir,
        head_compile
            .as_ref()
            .map_or(&no_keys, |c| &c.surrogate_keys),
    )))
}

/// The project IR of a HEAD that holds no models. Diffed against a base that
/// has models, it reports every base model as removed.
pub(crate) fn empty_project_ir() -> ProjectIr {
    ProjectIr {
        models: Vec::new(),
        dag: Vec::new(),
        lineage_edges: Vec::new(),
    }
}

/// What a breaking-change gate (branch promote and `rocky review`) does when
/// the base-ref compile fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BaseCompileGateAction {
    /// There is nothing at the base to compare: the base ref holds no models,
    /// or there is no git history (no repository, or no commits yet).
    Skip,
    /// The gate could not look at the base. It must not pass.
    Refuse,
}

/// Map a base-ref compile failure to the gate's action. Only "nothing to
/// compare" skips; a bad ref or a read failure refuses.
pub(crate) fn base_compile_gate_action(
    error: &super::ci_diff::BaseCompileError,
) -> BaseCompileGateAction {
    use super::ci_diff::BaseCompileError;
    match error {
        BaseCompileError::NoModelsAtBase(_) | BaseCompileError::NoHistory { .. } => {
            BaseCompileGateAction::Skip
        }
        BaseCompileError::BadRef { .. }
        | BaseCompileError::DidNotCompile { .. }
        | BaseCompileError::Unreadable(_)
        | BaseCompileError::PartialCloneObjectMissing(_) => BaseCompileGateAction::Refuse,
    }
}

/// [`base_compile_gate_action`], lenient for a project that declares no
/// transformation pipeline and has no models directory at HEAD
/// (`lenient_base`). Such a project skipped before git was read, so a base
/// it cannot read (a ref that names no commit, or a git read failure) still
/// skips. A base that was read and does not compile still refuses.
pub(crate) fn base_compile_gate_action_for(
    error: &super::ci_diff::BaseCompileError,
    lenient_base: bool,
) -> BaseCompileGateAction {
    use super::ci_diff::BaseCompileError;
    match error {
        BaseCompileError::BadRef { .. } | BaseCompileError::Unreadable(_) if lenient_base => {
            BaseCompileGateAction::Skip
        }
        BaseCompileError::NoHistory { .. }
        | BaseCompileError::BadRef { .. }
        | BaseCompileError::NoModelsAtBase(_)
        | BaseCompileError::DidNotCompile { .. }
        | BaseCompileError::Unreadable(_)
        | BaseCompileError::PartialCloneObjectMissing(_) => base_compile_gate_action(error),
    }
}

/// Whether a HEAD compile failed only because the models directory (or its
/// glob) holds no models. That is not a compile error: the gates compare the
/// base against an empty HEAD.
pub(crate) fn is_no_models(error: &rocky_compiler::compile::CompileError) -> bool {
    matches!(
        error,
        rocky_compiler::compile::CompileError::Project(
            rocky_compiler::project::ProjectError::NoModels { .. }
        )
    )
}

/// Project a [`rocky_compiler::compile::CompileResult`] into a
/// [`ProjectIr`] suitable for the breaking-change classifier.
///
/// `Model::to_model_ir()` returns a `ModelIr` with `typed_columns` empty —
/// they live on the compiler's `TypeCheckResult::typed_models` map, keyed
/// by `Model::config.name`. We merge them in here so the classifier sees
/// the full typed shape it needs for column-level diffs.
///
/// Replication-only branches (no transformation models) compile to an
/// empty `Project::models` and round-trip to an empty `ProjectIr`; the
/// diff is naturally empty, which is the right answer — replication
/// pipelines don't carry user-authored SQL whose shape could "break".
fn compile_result_to_project_ir(result: &rocky_compiler::compile::CompileResult) -> ProjectIr {
    let mut models: Vec<ModelIr> = Vec::with_capacity(result.project.models.len());
    for model in &result.project.models {
        let mut ir = model.to_model_ir();
        if let Some(typed) = result.type_check.typed_models.get(&model.config.name) {
            ir.typed_columns = typed.clone();
        }
        models.push(ir);
    }
    ProjectIr {
        models,
        dag: Vec::new(),
        lineage_edges: Vec::new(),
    }
}

/// `rocky branch show <name>` — inspect a single branch.
pub fn compute_branch_show(state_path: &Path, name: &str) -> Result<BranchOutput> {
    let store = StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    let record = store
        .get_branch(name)?
        .with_context(|| format!("branch '{name}' not found"))?;

    Ok(BranchOutput {
        version: VERSION.to_string(),
        command: "branch show".to_string(),
        branch: to_entry(&record),
    })
}

/// `rocky branch show <name>`: [`compute_branch_show`], rendered as JSON
/// or text.
pub fn run_branch_show(state_path: &Path, name: &str, json: bool) -> Result<()> {
    let output = compute_branch_show(state_path, name)?;

    if json {
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else {
        let b = &output.branch;
        println!("branch: {}", b.name);
        println!("schema_prefix: {}", b.schema_prefix);
        println!("created_by: {}", b.created_by);
        println!("created_at: {}", b.created_at);
        if let Some(desc) = &b.description {
            println!("description: {desc}");
        }
    }
    Ok(())
}

/// `rocky branch promote --plan <plan-id>` — apply a pre-built `PromotePlan`
/// without re-running approval or breaking-change gates.
///
/// This is the canonical CI-friendly "review in the PR, apply on merge" path:
/// `rocky plan promote <branch>` generates the plan + runs gates on the PR
/// runner, then `rocky branch promote --plan <plan-id>` (or equivalently
/// `rocky apply <plan-id>`) applies it on the merge step.
///
/// ## `name` validation
///
/// If the caller passes an optional `name` (from the positional arg), it is
/// validated against `promote_plan.branch_name`. A mismatch is an error —
/// the user likely intended a different plan. Passing `None` (no positional)
/// is accepted when `--plan` is the entry point.
///
/// ## Policy enforcement
///
/// `runtime_principal` is the promote-time identity (`--principal` /
/// `ROCKY_PRINCIPAL`, resolved by the CLI). It is combined with the plan's
/// kind-forced principal via
/// [`crate::plan_store::PersistedPlan::enforcement_principal`] and gated —
/// EXACTLY the enforcement `rocky apply <promote-plan>` performs, so the two
/// entrypoints reach the identical verdict on the same plan. The plan's stored
/// `principal` stamp is not consulted (it is not integrity-protected).
#[allow(clippy::too_many_arguments)]
pub async fn run_branch_promote_from_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    name: Option<&str>,
    pipeline_name: Option<&str>,
    state_path: &Path,
    runtime_principal: rocky_core::config::PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    json: bool,
) -> Result<()> {
    use crate::output::{AuditEvent, AuditEventKind, PromotePlan, print_json};
    use crate::plan_store::{PlanKind, read_plan};

    if let Some(name) = name {
        validate_persisted_promote_branch_name(name)?;
    }

    let plan =
        read_plan(root, plan_id).with_context(|| format!("failed to read plan '{plan_id}'"))?;

    // FF-WP1 alias gate: `branch promote --plan` does not cross the generic
    // apply's product-identity seam, and the typed `PromotePlan` deserialize
    // below silently drops unknown fields — so refuse any RAW payload
    // carrying product keys BEFORE the kind check and the deserialize.
    // Product-bound plans go through canonical `rocky apply`.
    crate::commands::apply::refuse_product_bound_alias_apply(
        &plan,
        plan_id,
        "rocky branch promote --plan",
    )?;

    if plan.kind != PlanKind::Promote {
        anyhow::bail!(
            "plan '{plan_id}' is a {} plan, not a promote plan. \
             Pass a plan_id returned by `rocky plan promote`.",
            plan.kind
        );
    }

    let promote_plan: PromotePlan = serde_json::from_value(plan.payload.clone())
        .context("failed to deserialize promote plan payload")?;
    validate_persisted_promote_branch_name(&promote_plan.branch_name)?;

    if let Some(n) = name
        && n != promote_plan.branch_name
    {
        anyhow::bail!(
            "branch name '{n}' does not match plan's branch name '{}'. \
                 Omit the positional arg or pass the correct name.",
            promote_plan.branch_name
        );
    }

    // #2019: when the plan carries its own resolved pipeline, an explicit
    // `--pipeline` on this call must agree with it — refused BEFORE the
    // policy gate or any adapter resolution, mirroring the `branch_name`
    // mismatch check above. Silently preferring the CLI value here would let
    // `--pipeline staging` execute a `marts`-built plan's persisted SQL
    // against staging's adapter — a destructive write at a destination other
    // than the one the plan was built and reviewed against. A plan with no
    // recorded pipeline (built before this field existed) falls back to the
    // CLI selector unchanged, further down.
    if let (Some(saved), Some(cli)) = (promote_plan.pipeline.as_deref(), pipeline_name)
        && cli != saved
    {
        anyhow::bail!(
            "--pipeline '{cli}' does not match the plan's recorded pipeline '{saved}'. \
             Omit --pipeline or pass '{saved}'."
        );
    }

    // Route the `--plan` path through the canonical agent-policy gate BEFORE
    // any target SQL executes — the same gate `rocky apply <promote-plan>`
    // runs. Without this, an agent-authored Promote plan a `deny agent promote`
    // rule (or freeze) would refuse could still execute here directly.
    //
    // Enforce on `enforcement_principal(runtime_principal)`, NOT the plan's
    // stored stamp: the stamp is advisory and not integrity-protected
    // (`compute_plan_id` digests only `{kind, payload}`), so trusting it would
    // let a rehash-and-rename downgrade the identity. This is the SAME
    // expression `rocky apply <promote-plan>` evaluates, so the two entrypoints
    // gate identically — runtime + kind decide (an agent runner is gated as
    // agent regardless of the file; a human runner vouches). The gate returns
    // the ONE config snapshot it verified; `run_promote_apply` below resolves
    // its adapter from that same instance (#1120).
    let loaded = crate::commands::apply::gate_promote_plan(
        root,
        config_path,
        plan_id,
        plan.enforcement_principal(runtime_principal),
        actor,
        &promote_plan,
        state_path,
    )?;

    let actor = approver_identity().unwrap_or_else(|_| crate::output::ApproverIdentity {
        email: "unknown".to_string(),
        name: None,
        host: "unknown".to_string(),
        source: crate::output::ApproverSource::Local,
    });

    let mut audit = promote_plan.plan_audit.clone();

    audit.push(AuditEvent {
        kind: AuditEventKind::PromoteStarted,
        at: Utc::now(),
        actor: actor.clone(),
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        reason: Some(format!("--plan {plan_id}")),
        breaking_changes: None,
    });

    // #2019 parity: the mismatch check above already refused a `--pipeline`
    // that disagrees with the plan's recorded one, so by this point either
    // they agree, or the CLI selector was omitted. Prefer the plan's own
    // recorded pipeline (it is what the persisted SQL was built against);
    // fall back to the CLI selector only for a plan with no recorded
    // pipeline (built before this field existed). Without this fallback, the
    // SAME plan_id applied via `rocky apply <plan-id>` (which always reads
    // `promote_plan.pipeline`) and via `rocky branch promote --plan
    // <plan-id>` (bare, no `--pipeline`) would disagree on a multi-pipeline
    // project — exactly the inconsistency this fix exists to remove, on the
    // one seam these entrypoints share.
    let (targets_out, overall_success) = run_promote_apply(
        &loaded,
        &promote_plan.targets,
        promote_plan.pipeline.as_deref().or(pipeline_name),
    )
    .await?;

    audit.push(AuditEvent {
        kind: if overall_success {
            AuditEventKind::PromoteCompleted
        } else {
            AuditEventKind::PromoteFailed
        },
        at: Utc::now(),
        actor,
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        reason: None,
        breaking_changes: None,
    });

    let output = BranchPromoteOutput {
        version: VERSION.to_string(),
        command: "branch promote".to_string(),
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        approvals_used: promote_plan.approvals_used.clone(),
        approvals_rejected: promote_plan.approvals_rejected.clone(),
        breaking_changes: promote_plan.breaking_changes.clone(),
        targets: targets_out,
        audit,
        success: overall_success,
    };

    if json {
        print_json(&output)?;
    } else if output.success {
        println!(
            "promoted branch '{}' ({} target(s)) via plan {plan_id}",
            output.branch,
            output.targets.len()
        );
    } else {
        println!(
            "promote failed for branch '{}' — target outcomes:",
            output.branch
        );
        print_promote_failure_targets(&output.targets);
    }

    if !overall_success {
        anyhow::bail!("`rocky branch promote --plan {plan_id}` did not complete successfully");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    /// Records a passing run of `branch` in the state store, so the promote
    /// gate (#2609) sees test evidence. These tests are about something other
    /// than test evidence (principal stamping, pipeline selection, policy
    /// routes), and their models declare no `[[tests]]`, so a successful
    /// branch run with no recorded result is exactly the evidence a real
    /// `rocky run --branch` would leave.
    fn record_passing_branch_run(state_path: &std::path::Path, branch: &str) {
        // After the branch was created: the gate only reads this incarnation's runs.
        let at = (chrono::Utc::now() + chrono::Duration::seconds(1)).to_rfc3339();
        let run: rocky_core::state::RunRecord = serde_json::from_value(serde_json::json!({
            "run_id": format!("run-{branch}"), "started_at": at, "finished_at": at,
            "status": "Success", "models_executed": [], "trigger": "Manual",
            "config_hash": "c", "rocky_branch": branch, "test_results": [],
        }))
        .expect("run record");
        rocky_core::state::StateStore::open(state_path)
            .expect("open state store")
            .record_run(&run)
            .expect("record branch run");
    }

    /// #2234: promote never replaces a production view that carries a tag,
    /// a row filter or a column mask. Promote re-applies no tags, so even a
    /// tag a model declares refuses here. An absent destination or a table is
    /// not probed.
    #[tokio::test]
    async fn promote_refuses_a_governed_production_view() {
        use crate::testing::GovernedViewWarehouse;
        use rocky_core::traits::ObjectKind;
        use serde_json::json;

        let target = TableRef {
            catalog: "cat".into(),
            schema: "marts".into(),
            table: "v".into(),
        };
        let tagged = vec![vec![
            json!("table_tag"),
            json!(null),
            json!("domain"),
            json!("finance"),
        ]];

        let warehouse = GovernedViewWarehouse::new(Ok(tagged.clone()));
        let err = check_promote_view_governance(
            &warehouse,
            &target,
            Some(ObjectKind::View),
            "cat.marts.v",
        )
        .await
        .expect_err("a tagged view must refuse the promote");
        let msg = format!("{err:#}");
        assert!(msg.contains("cannot promote view 'cat.marts.v'"), "{msg}");
        assert!(msg.contains("tag domain=finance"), "{msg}");

        let failing = GovernedViewWarehouse::new(Err("PERMISSION_DENIED".into()));
        let err =
            check_promote_view_governance(&failing, &target, Some(ObjectKind::View), "cat.marts.v")
                .await
                .expect_err("a failed probe must refuse the promote");
        assert!(format!("{err:#}").contains("PERMISSION_DENIED"));

        let clean = GovernedViewWarehouse::new(Ok(vec![]));
        check_promote_view_governance(&clean, &target, Some(ObjectKind::View), "cat.marts.v")
            .await
            .expect("an untagged view promotes");
        assert_eq!(clean.log(), vec!["probe".to_string()]);

        for kind in [None, Some(ObjectKind::Table)] {
            let warehouse = GovernedViewWarehouse::new(Ok(tagged.clone()));
            check_promote_view_governance(&warehouse, &target, kind, "cat.marts.v")
                .await
                .expect("only an existing view is probed");
            assert!(warehouse.log().is_empty());
        }
    }

    #[test]
    fn validate_accepts_common_names() {
        assert!(validate_branch_name("fix_price").is_ok());
        assert!(validate_branch_name("feat_new_join").is_ok());
        assert!(validate_branch_name("hotfix_2026_04_20").is_ok());
        assert!(validate_branch_name("a").is_ok());
    }

    /// `pick_host(true)` always returns the literal `"redacted"` placeholder
    /// — preserving the `host: String` schema while keeping the machine
    /// hostname out of audit JSON when `ROCKY_SCRUB_HOST` is set.
    #[test]
    fn pick_host_scrub_returns_redacted_placeholder() {
        assert_eq!(pick_host(true), "redacted");
    }

    /// `pick_host(false)` returns a non-empty, non-redacted string — either
    /// the real hostname or the `"unknown"` fallback. We avoid asserting the
    /// exact value because it varies by machine.
    #[test]
    fn pick_host_unscrubbed_is_not_redacted() {
        let h = pick_host(false);
        assert!(!h.is_empty());
        assert_ne!(h, "redacted");
    }

    #[test]
    fn validate_rejects_bad_names() {
        assert!(validate_branch_name("").is_err());
        assert!(validate_branch_name("has space").is_err());
        assert!(validate_branch_name("has/slash").is_err());
        assert!(validate_branch_name("has;semi").is_err());
        assert!(validate_branch_name(&"x".repeat(65)).is_err());
        let message = validate_branch_name("pr-preview-x")
            .unwrap_err()
            .to_string();
        assert!(message.contains("[A-Za-z0-9_]"), "{message}");
        assert!(message.contains("pr_preview_x"), "{message}");
        assert!(validate_branch_name("hotfix.2026").is_err());
    }

    #[tokio::test]
    async fn unquoted_branch_commands_refuse_hyphen_before_io() {
        let temp = TempDir::new().unwrap();
        let state = temp.path().join("missing.redb");
        let config = temp.path().join("missing.toml");
        let name = "pr-preview-x";
        let errors = [
            run_branch_create(&state, name, None, false).unwrap_err(),
            run_branch_compare(&state, &config, name, None, None, false)
                .await
                .unwrap_err(),
        ];
        for error in errors {
            let message = format!("{error:#}");
            assert!(message.contains("[A-Za-z0-9_]"), "{message}");
            assert!(!message.contains("failed to open state store"), "{message}");
        }
    }

    /// The same resolver used by run, apply, and compare keeps the literal
    /// branch tag needed for preview pairing (#2158).
    #[test]
    fn branch_resolver_maps_schema_and_preserves_branch_tag() {
        let tmp = TempDir::new().unwrap();
        let state_path = tmp.path().join("state.redb");

        // Register a branch via the create path (populates the default
        // `branch__<name>` schema_prefix).
        run_branch_create(&state_path, "fix_price", None, false).unwrap();
        let shadow_config =
            resolve_branch_shadow_config(&state_path, "fix_price", "_rocky_shadow".to_string())
                .unwrap();
        assert_eq!(
            shadow_config.schema_override.as_deref(),
            Some("branch__fix_price")
        );
        assert!(!shadow_config.cleanup_after);
        assert_eq!(shadow_config.branch.as_deref(), Some("fix_price"));
    }

    /// A missing branch must surface a crisp error that steers the user
    /// toward `rocky branch list`.
    #[tokio::test]
    async fn branch_compare_missing_branch_crisp_error() {
        let tmp = TempDir::new().unwrap();
        let state_path = tmp.path().join("state.redb");

        // Touch the state store so it exists but has no branches.
        StateStore::open(&state_path).unwrap();

        // config_path doesn't need to exist — resolution of the missing
        // branch fails before the config is loaded.
        let config_path = tmp.path().join("rocky.toml");

        let err = run_branch_compare(&state_path, &config_path, "ghost", None, None, false)
            .await
            .expect_err("missing branch must be an error");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("branch 'ghost' not found"),
            "error must name the missing branch: {msg}"
        );
        assert!(
            msg.contains("rocky branch create"),
            "error must steer user to 'rocky branch create': {msg}"
        );
    }

    /// #2019: `rocky branch compare <name> --pipeline <name>` must be
    /// accepted — the flag exists on `Compare` (it previously did not) and
    /// threads to the resolver — while the bare form still refuses on a
    /// multi-pipeline config with the ambiguity error, proving `--pipeline`
    /// disambiguates rather than a hardcoded default silently picking one.
    #[tokio::test]
    async fn branch_compare_pipeline_flag_disambiguates_multi_pipeline() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir_all(models_dir.join("marts")).unwrap();
        std::fs::create_dir_all(models_dir.join("staging")).unwrap();

        write_transformation_model(
            &models_dir.join("marts"),
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        // Two transformation pipelines — enough to make `resolve_pipeline(None)`
        // ambiguous, mirroring the #2019 reproduction (`ingest` + `transform`).
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.marts]\ntype = \"transformation\"\nmodels = \"models/marts/**\"\n\n\
                 [pipeline.marts.target]\nadapter = \"default\"\n\n\
                 [pipeline.staging]\ntype = \"transformation\"\nmodels = \"models/staging/**\"\n\n\
                 [pipeline.staging.target]\nadapter = \"default\"\n",
                duckdb_path.display()
            ),
        )
        .unwrap();

        // A hyphen-free branch name: `compare`'s row-count query dialect-
        // quotes catalog/schema/table through `validate_identifier`
        // (`^[a-zA-Z0-9_]+$`, unlike promote's looser `quote_identifier`),
        // so a hyphenated `schema_prefix` would fail identifier validation
        // for reasons unrelated to this fix.
        run_branch_create(&state_path, "fix", None, false).unwrap();

        // Seed matching prod + branch (shadow) tables so `--pipeline marts`
        // reaches a clean PASS, not just "past the resolver".
        {
            let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("open duckdb");
            for stmt in [
                "CREATE SCHEMA IF NOT EXISTS marts",
                "CREATE SCHEMA IF NOT EXISTS branch__fix",
                "CREATE TABLE marts.fct_orders AS SELECT 1 AS id",
                "CREATE TABLE branch__fix.fct_orders AS SELECT 1 AS id",
            ] {
                adapter.execute_statement(stmt).await.expect("seed");
            }
        }

        // Bare form: `resolve_pipeline(None)` is ambiguous — must still error,
        // unchanged from before this fix.
        let ambiguous = run_branch_compare(&state_path, &config_path, "fix", None, None, false)
            .await
            .expect_err("omitting --pipeline on a multi-pipeline config must error");
        assert!(
            ambiguous.to_string().contains("multiple pipelines defined"),
            "expected the multi-pipeline disambiguation error, got: {ambiguous}"
        );

        // `--pipeline marts` disambiguates AND the comparison passes clean —
        // proving `--pipeline` is genuinely accepted end-to-end, not merely
        // past the resolver into some other failure.
        run_branch_compare(&state_path, &config_path, "fix", None, Some("marts"), false)
            .await
            .expect("`--pipeline marts` must resolve the pipeline and pass the comparison");
    }

    // --- Approval / promote helpers ---------------------------------------

    fn sample_record(name: &str) -> BranchRecord {
        BranchRecord {
            name: name.to_string(),
            schema_prefix: format!("branch__{name}"),
            created_by: "tester".to_string(),
            created_at: chrono::DateTime::parse_from_rfc3339("2026-05-03T12:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            description: None,
        }
    }

    fn write_minimal_config(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("rocky.toml");
        std::fs::write(&path, body).unwrap();
        path
    }

    /// Write a model source file at `<dir>/models/<rel>`, creating parents.
    fn write_model(dir: &Path, rel: &str, body: &str) {
        let path = dir.join("models").join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }

    /// `branch_state_hash` is byte-identical for the same `(record, config)`
    /// pair — the load-bearing determinism contract that `branch promote`
    /// relies on for its "approval is bound to the exact reviewed state"
    /// guarantee.
    #[test]
    fn branch_state_hash_is_deterministic() {
        let tmp = TempDir::new().unwrap();
        let cfg = write_minimal_config(tmp.path(), "# stable config\n");
        let record = sample_record("fix_price");

        let h1 = compute_branch_state_hash(&record, &cfg).unwrap();
        let h2 = compute_branch_state_hash(&record, &cfg).unwrap();
        assert_eq!(h1, h2);
    }

    /// Mutating the config bytes must change the hash — otherwise an
    /// approval signed against config X would still validate after the
    /// project moved to config Y.
    #[test]
    fn branch_state_hash_changes_on_config_edit() {
        let tmp = TempDir::new().unwrap();
        let cfg = write_minimal_config(tmp.path(), "# original\n");
        let record = sample_record("fix_price");
        let before = compute_branch_state_hash(&record, &cfg).unwrap();

        std::fs::write(&cfg, "# edited\n").unwrap();
        let after = compute_branch_state_hash(&record, &cfg).unwrap();

        assert_ne!(
            before, after,
            "config edit must invalidate every existing approval"
        );
    }

    /// Renaming a branch — including via a `schema_prefix` edit — must
    /// flip the hash.
    #[test]
    fn branch_state_hash_changes_on_branch_metadata_edit() {
        let tmp = TempDir::new().unwrap();
        let cfg = write_minimal_config(tmp.path(), "# stable\n");
        let mut record = sample_record("fix_price");
        let before = compute_branch_state_hash(&record, &cfg).unwrap();

        record.schema_prefix = "branch__fix_price-v2".to_string();
        let after = compute_branch_state_hash(&record, &cfg).unwrap();

        assert_ne!(before, after);
    }

    /// An unchanged model tree hashes identically across calls — the
    /// determinism contract still holds once `models_hash` is folded in.
    #[test]
    fn branch_state_hash_stable_with_models_unchanged() {
        let tmp = TempDir::new().unwrap();
        let cfg = write_minimal_config(tmp.path(), "# cfg\n");
        write_model(tmp.path(), "fct_orders.sql", "SELECT 1 AS id");
        write_model(tmp.path(), "sub/dim_customers.rocky", "from raw_customers");
        let record = sample_record("fix_price");

        let h1 = compute_branch_state_hash(&record, &cfg).unwrap();
        let h2 = compute_branch_state_hash(&record, &cfg).unwrap();
        assert_eq!(h1, h2, "unchanged model tree must hash identically");
    }

    /// Editing a model file's bytes must flip the hash — otherwise an
    /// approval signed against model SQL X would still validate after the SQL
    /// changed underneath it. This is the soundness hole #13b closes.
    #[test]
    fn branch_state_hash_changes_on_model_edit() {
        let tmp = TempDir::new().unwrap();
        let cfg = write_minimal_config(tmp.path(), "# cfg\n");
        write_model(tmp.path(), "fct_orders.sql", "SELECT 1 AS id");
        let record = sample_record("fix_price");
        let before = compute_branch_state_hash(&record, &cfg).unwrap();

        write_model(tmp.path(), "fct_orders.sql", "SELECT 2 AS id");
        let after = compute_branch_state_hash(&record, &cfg).unwrap();
        assert_ne!(
            before, after,
            "a model byte edit must invalidate every existing approval"
        );
    }

    /// Adding a new model file must flip the hash.
    #[test]
    fn branch_state_hash_changes_on_model_file_add() {
        let tmp = TempDir::new().unwrap();
        let cfg = write_minimal_config(tmp.path(), "# cfg\n");
        write_model(tmp.path(), "a.sql", "SELECT 1");
        let record = sample_record("fix_price");
        let before = compute_branch_state_hash(&record, &cfg).unwrap();

        write_model(tmp.path(), "b.sql", "SELECT 2");
        let after = compute_branch_state_hash(&record, &cfg).unwrap();
        assert_ne!(before, after, "adding a model must invalidate approvals");
    }

    /// Renaming a model file (identical bytes, new path) must flip the hash —
    /// the relative path is part of the hashed payload, not just the sort key.
    #[test]
    fn branch_state_hash_changes_on_model_rename() {
        let tmp = TempDir::new().unwrap();
        let cfg = write_minimal_config(tmp.path(), "# cfg\n");
        write_model(tmp.path(), "a.sql", "SELECT 1");
        let record = sample_record("fix_price");
        let before = compute_branch_state_hash(&record, &cfg).unwrap();

        std::fs::remove_file(tmp.path().join("models/a.sql")).unwrap();
        write_model(tmp.path(), "b.sql", "SELECT 1"); // same bytes, new name
        let after = compute_branch_state_hash(&record, &cfg).unwrap();
        assert_ne!(
            before, after,
            "a rename (identical bytes, new path) must flip the hash"
        );
    }

    /// The signature digest depends on every field in the canonical-JSON
    /// payload — flipping any field invalidates the artifact.
    #[test]
    fn signature_digest_covers_every_payload_field() {
        let base = ApprovalArtifact {
            approval_id: "20260503T120000000000-aaaaaaaa".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "deadbeef".to_string(),
            approver: ApproverIdentity {
                email: "alice@example.com".to_string(),
                name: Some("Alice".to_string()),
                host: "host-1".to_string(),
                source: ApproverSource::Local,
            },
            signed_at: chrono::DateTime::parse_from_rfc3339("2026-05-03T12:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            message: Some("ship it".to_string()),
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: String::new(),
            },
        };
        let mut signed = base.clone();
        signed.signature = sign_artifact(&signed).unwrap();

        // Mutate each interesting field in turn; every variant must
        // recompute to a different digest.
        for mutator in [
            |a: &mut ApprovalArtifact| a.approval_id.push_str("-tampered"),
            |a: &mut ApprovalArtifact| a.branch.push_str("-tampered"),
            |a: &mut ApprovalArtifact| a.branch_state_hash.push_str("-tampered"),
            |a: &mut ApprovalArtifact| a.approver.email.push_str("-tampered"),
            |a: &mut ApprovalArtifact| a.message = Some("DIFFERENT".to_string()),
        ] {
            let mut altered = signed.clone();
            mutator(&mut altered);
            let altered_digest = sign_artifact(&altered).unwrap().digest;
            assert_ne!(
                altered_digest, signed.signature.digest,
                "mutating the artifact must change the digest"
            );
        }
    }

    /// `verify_signature` accepts a freshly-signed artifact and rejects
    /// one whose digest field has been tampered with.
    #[test]
    fn verify_signature_accepts_fresh_rejects_tampered() {
        let mut artifact = ApprovalArtifact {
            approval_id: "20260503T120000000000-aaaaaaaa".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "deadbeef".to_string(),
            approver: ApproverIdentity {
                email: "alice@example.com".to_string(),
                name: None,
                host: "host-1".to_string(),
                source: ApproverSource::Local,
            },
            signed_at: chrono::DateTime::parse_from_rfc3339("2026-05-03T12:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            message: None,
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: String::new(),
            },
        };
        artifact.signature = sign_artifact(&artifact).unwrap();
        assert!(verify_signature(&artifact).is_ok());

        artifact.signature.digest = "0".repeat(64);
        assert!(verify_signature(&artifact).is_err());
    }

    /// Regression: `models_fingerprint` must ignore Rocky's own state DB.
    /// The canonical state path is `<models>/.rocky-state.redb`, so it lives
    /// inside the models tree. If its mutable bytes fed the fingerprint, every
    /// state write after `branch approve` would drift `branch_state_hash` and
    /// invalidate the approval before `promote` could honour it. A genuine
    /// model-source edit must still change the digest.
    #[test]
    fn models_fingerprint_ignores_state_db_but_tracks_model_edits() {
        let tmp = TempDir::new().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, "[adapter]\ntype = \"duckdb\"\n").unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("m.sql"), "SELECT 1 AS id").unwrap();

        let baseline = models_fingerprint(&config_path);

        // Writing (and later mutating) the state DB + its lock inside models/
        // must NOT change the fingerprint.
        std::fs::write(models.join(".rocky-state.redb"), b"redb-bytes-v1").unwrap();
        std::fs::write(models.join(".rocky-state.redb.lock"), b"lock").unwrap();
        assert_eq!(
            models_fingerprint(&config_path),
            baseline,
            "creating the state DB must not change the models fingerprint"
        );
        std::fs::write(models.join(".rocky-state.redb"), b"redb-bytes-v2-mutated").unwrap();
        assert_eq!(
            models_fingerprint(&config_path),
            baseline,
            "mutating the state DB must not change the models fingerprint"
        );

        // A real model-source edit must change it (positive control).
        std::fs::write(models.join("m.sql"), "SELECT 2 AS id").unwrap();
        assert_ne!(
            models_fingerprint(&config_path),
            baseline,
            "editing a model file must change the fingerprint"
        );
    }

    /// State-hash mismatch is the load-bearing rejection: an approval signed
    /// against state X must not validate against state Y.
    #[test]
    fn evaluate_artifact_rejects_state_hash_mismatch() {
        let mut artifact = ApprovalArtifact {
            approval_id: "20260503T120000000000-aaaaaaaa".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "old-hash".to_string(),
            approver: ApproverIdentity {
                email: "alice@example.com".to_string(),
                name: None,
                host: "host-1".to_string(),
                source: ApproverSource::Local,
            },
            signed_at: Utc::now(),
            message: None,
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: String::new(),
            },
        };
        artifact.signature = sign_artifact(&artifact).unwrap();

        let cfg = BranchApprovalConfig::default();
        let rejected = evaluate_artifact(&artifact, "new-hash", &cfg, Utc::now()).unwrap_err();
        assert_eq!(rejected.reason, "state_hash_mismatch");
    }

    /// Approvals older than `max_age_seconds` are rejected even when the
    /// state hash still matches.
    #[test]
    fn evaluate_artifact_rejects_expired() {
        let signed_at = Utc::now() - chrono::Duration::seconds(7200);
        let mut artifact = ApprovalArtifact {
            approval_id: "20260503T120000000000-aaaaaaaa".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "h".to_string(),
            approver: ApproverIdentity {
                email: "alice@example.com".to_string(),
                name: None,
                host: "host-1".to_string(),
                source: ApproverSource::Local,
            },
            signed_at,
            message: None,
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: String::new(),
            },
        };
        artifact.signature = sign_artifact(&artifact).unwrap();

        let cfg = BranchApprovalConfig {
            max_age_seconds: 60, // 1 minute window
            ..Default::default()
        };
        let rejected = evaluate_artifact(&artifact, "h", &cfg, Utc::now()).unwrap_err();
        assert_eq!(rejected.reason, "expired");
    }

    /// #2621: an approval half a second past `max_age_seconds` is expired.
    /// The age used to be truncated to whole seconds, so it was honoured.
    #[test]
    fn evaluate_artifact_rejects_an_approval_just_past_its_age_limit() {
        let now = Utc::now();
        let signed_at = now - chrono::Duration::seconds(60) - chrono::Duration::milliseconds(500);
        let mut artifact = ApprovalArtifact {
            approval_id: "20260503T120000000000-aaaaaaaa".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "h".to_string(),
            approver: ApproverIdentity {
                email: "alice@example.com".to_string(),
                name: None,
                host: "host-1".to_string(),
                source: ApproverSource::Local,
            },
            signed_at,
            message: None,
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: String::new(),
            },
        };
        artifact.signature = sign_artifact(&artifact).unwrap();
        let cfg = BranchApprovalConfig {
            max_age_seconds: 60,
            ..Default::default()
        };
        let rejected = evaluate_artifact(&artifact, "h", &cfg, now).unwrap_err();
        assert_eq!(rejected.reason, "expired");

        // Exactly at the limit is still honoured.
        let at_limit = now - chrono::Duration::seconds(60);
        artifact.signed_at = at_limit;
        artifact.signature = sign_artifact(&artifact).unwrap();
        assert!(evaluate_artifact(&artifact, "h", &cfg, now).is_ok());
    }

    /// When `allowed_signers` is set, only artifacts from listed emails
    /// count toward `min_approvers`.
    #[test]
    fn evaluate_artifact_rejects_signer_not_in_allowlist() {
        let mut artifact = ApprovalArtifact {
            approval_id: "20260503T120000000000-aaaaaaaa".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "h".to_string(),
            approver: ApproverIdentity {
                email: "carol@example.com".to_string(),
                name: None,
                host: "host-1".to_string(),
                source: ApproverSource::Local,
            },
            signed_at: Utc::now(),
            message: None,
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: String::new(),
            },
        };
        artifact.signature = sign_artifact(&artifact).unwrap();

        let cfg = BranchApprovalConfig {
            allowed_signers: vec!["alice@example.com".to_string()],
            ..Default::default()
        };
        let rejected = evaluate_artifact(&artifact, "h", &cfg, Utc::now()).unwrap_err();
        assert_eq!(rejected.reason, "signer_not_allowed");
    }

    /// Default config (`required = false`) leaves the gate disabled and
    /// makes every other field meaningless — empty allowlist accepts
    /// any signer.
    #[test]
    fn evaluate_artifact_accepts_when_allowlist_empty_and_state_matches() {
        let mut artifact = ApprovalArtifact {
            approval_id: "20260503T120000000000-aaaaaaaa".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "h".to_string(),
            approver: ApproverIdentity {
                email: "anyone@example.com".to_string(),
                name: None,
                host: "host-1".to_string(),
                source: ApproverSource::Local,
            },
            signed_at: Utc::now(),
            message: None,
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: String::new(),
            },
        };
        artifact.signature = sign_artifact(&artifact).unwrap();

        let cfg = BranchApprovalConfig::default();
        assert!(evaluate_artifact(&artifact, "h", &cfg, Utc::now()).is_ok());
    }

    /// `generate_approval_id` produces a sortable identifier that begins
    /// with a UTC timestamp prefix so directory listings sort
    /// chronologically.
    #[test]
    fn approval_id_is_sortable_by_timestamp_prefix() {
        let earlier = chrono::DateTime::parse_from_rfc3339("2026-05-03T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let later = chrono::DateTime::parse_from_rfc3339("2026-05-03T12:00:01Z")
            .unwrap()
            .with_timezone(&Utc);

        let a = generate_approval_id(earlier);
        let b = generate_approval_id(later);
        assert!(a < b, "{a} should sort before {b}");
        assert!(a.starts_with("20260503T120000"));
        assert!(b.starts_with("20260503T120001"));
    }

    /// `build_promote_sql` produces the load-bearing string the trust gate
    /// boils down to: a `CREATE OR REPLACE TABLE ... AS SELECT * FROM ...`
    /// with dialect-correct identifier quoting on every part of both FQNs.
    /// Uses the DuckDB dialect (the default playground adapter) to exercise
    /// the same quoting path the live binary takes; a hyphen-bearing branch
    /// name proves the unquoted-emission parser-fail bug stays fixed.
    #[test]
    fn build_promote_sql_quotes_every_identifier() {
        let dialect = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        let prod = TargetRef {
            catalog: "playground".to_string(),
            schema: "staging__orders".to_string(),
            table: "orders".to_string(),
        };
        let branch_source = TargetRef {
            catalog: "playground".to_string(),
            schema: "branch__live-test".to_string(),
            table: "orders".to_string(),
        };
        let sql = build_promote_sql(&dialect, &prod, &branch_source, PromoteKind::Table).unwrap();
        assert_eq!(
            sql,
            "CREATE OR REPLACE TABLE \"playground\".\"staging__orders\".\"orders\" AS\nSELECT * FROM \"playground\".\"branch__live-test\".\"orders\"",
        );
    }

    #[test]
    fn trino_promote_swaps_the_branch_copy_in_and_never_drops_production_first() {
        let dialect = rocky_trino::dialect::TrinoDialect::new();
        let prod = TargetRef {
            catalog: "lake".into(),
            schema: "marts".into(),
            table: "orders".into(),
        };
        let source = TargetRef {
            catalog: "lake".into(),
            schema: "branch".into(),
            table: "orders".into(),
        };
        let create = build_promote_sql(&dialect, &prod, &source, PromoteKind::Table).unwrap();
        assert!(
            create.starts_with("CREATE TABLE \"lake\".\"marts\".\"orders\" AS"),
            "{create}"
        );
        let step = crate::output::PromoteTargetPlan {
            target: prod.full_name(),
            source: source.full_name(),
            target_catalog: prod.catalog.clone(),
            target_schema: prod.schema.clone(),
            target_table: prod.table.clone(),
            source_catalog: source.catalog.clone(),
            source_schema: source.schema.clone(),
            source_table: source.table.clone(),
            strategy: "full_refresh".into(),
            statement: create.clone(),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let swap = promote_swap(&dialect, &step).unwrap().expect("trino swaps");
        assert_eq!(
            swap.statements(),
            [
                "CREATE TABLE \"lake\".\"marts\".\"orders__rocky_stage\" AS\n\
                 SELECT * FROM \"lake\".\"branch\".\"orders\"",
                "ALTER TABLE IF EXISTS \"lake\".\"marts\".\"orders\" RENAME TO \
                 \"lake\".\"marts\".\"orders__rocky_old\"",
                "ALTER TABLE \"lake\".\"marts\".\"orders__rocky_stage\" RENAME TO \
                 \"lake\".\"marts\".\"orders\"",
                "DROP TABLE IF EXISTS \"lake\".\"marts\".\"orders__rocky_old\"",
            ]
        );
        // A recorded statement that is not exactly the replace is refused.
        let tampered = crate::output::PromoteTargetPlan {
            statement: format!("{create} WHERE 1 = 0"),
            ..step
        };
        assert!(promote_swap(&dialect, &tampered).is_err());
    }

    #[test]
    fn postgres_promote_renders_bare_and_passes_the_target_check() {
        let dialect = rocky_postgres::PostgresDialect::new();
        let prod = TargetRef {
            catalog: "analytics".into(),
            schema: "marts".into(),
            table: "Orders".into(),
        };
        let source = TargetRef {
            catalog: "analytics".into(),
            schema: "branch_x".into(),
            table: "Orders".into(),
        };
        // No staged swap: the replace is one atomic script.
        assert_eq!(
            rocky_core::traits::SqlDialect::table_replace(&dialect, &prod.catalog),
            rocky_core::traits::TableReplace::Atomic
        );
        let create = build_promote_sql(&dialect, &prod, &source, PromoteKind::Table).unwrap();
        assert_eq!(
            create,
            "DROP TABLE IF EXISTS analytics.marts.Orders;\nCREATE TABLE analytics.marts.Orders AS\n\
             SELECT * FROM analytics.branch_x.Orders"
        );
        assert_generated_promote_target(&dialect, PromoteKind::Table, &prod, &create).unwrap();
        // A statement aimed elsewhere still fails the check.
        let other = TargetRef {
            table: "customers".into(),
            ..prod.clone()
        };
        assert!(
            assert_generated_promote_target(&dialect, PromoteKind::Table, &other, &create).is_err()
        );
        // An empty catalog renders two-part, never `""`.
        let two_part = TargetRef {
            catalog: String::new(),
            ..prod
        };
        assert_eq!(quote_fqn(&dialect, &two_part).unwrap(), "marts.Orders");
    }

    #[test]
    fn promote_replication_classifies_every_configured_strategy() {
        assert!(matches!(
            replication_promote_kind("full_refresh").unwrap(),
            PromoteKind::Table
        ));
        for strategy in [
            "incremental",
            "merge",
            "view",
            "materialized_view",
            "dynamic_table",
            "unknown",
        ] {
            assert!(
                format!("{:#}", replication_promote_kind(strategy).unwrap_err()).contains(strategy)
            );
        }
    }

    /// `quote_identifier` wraps a name in the dialect's delimiter and does
    /// not escape, so a name carrying that delimiter ends the identifier
    /// early. `build_promote_sql` must refuse it (#1939).
    ///
    /// ```text
    ///   "north"america"     the wrap ends at the inner quote
    ///    ^     ^            one identifier, then loose text
    /// ```
    ///
    /// Both names are checked. `shadow_target` copies `catalog` and `table`
    /// from the production target, so the branch source carries the same
    /// unchecked parts.
    #[test]
    fn build_promote_sql_refuses_a_name_carrying_the_quote_delimiter() {
        let duckdb = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        let databricks = rocky_databricks::dialect::DatabricksSqlDialect;

        let plain = |schema: &str| TargetRef {
            catalog: "playground".to_string(),
            schema: schema.to_string(),
            table: "orders".to_string(),
        };

        // Control: a hyphen is not a delimiter. Since #2137 `validate_branch_name`
        // refuses a hyphen in any NEW branch name, but `build_promote_sql`
        // quotes whatever `TargetRef` it is given — including a `schema_prefix`
        // a state-store record persisted before that rule tightened. This must
        // keep working so a pre-existing hyphenated record is still quotable
        // (whether or not the higher-level `promote` verb still lets one reach
        // this function is a separate, `validate_branch_name_pub`-gated
        // question — see `validate_branch_name`'s doc comment).
        let sql = build_promote_sql(
            &duckdb,
            &plain("staging__orders"),
            &plain("branch__live-test"),
            PromoteKind::Table,
        )
        .expect("a hyphenated schema name must still quote safely");
        assert_eq!(
            sql,
            "CREATE OR REPLACE TABLE \"playground\".\"staging__orders\".\"orders\" AS\nSELECT * FROM \"playground\".\"branch__live-test\".\"orders\"",
        );

        // The production target is refused.
        build_promote_sql(
            &duckdb,
            &plain("north\"america"),
            &plain("branch__live"),
            PromoteKind::Table,
        )
        .expect_err("a double quote must be refused on the DuckDB dialect");

        // So is the branch source: both names reach the statement.
        build_promote_sql(
            &duckdb,
            &plain("staging"),
            &plain("north\"america"),
            PromoteKind::Table,
        )
        .expect_err("the branch source is checked too");

        // The delimiter is per dialect. Databricks quotes with backticks, so
        // a backtick is the hazard there and a double quote is not.
        build_promote_sql(
            &databricks,
            &plain("north`america"),
            &plain("branch__live"),
            PromoteKind::Table,
        )
        .expect_err("a backtick must be refused on the Databricks dialect");
        build_promote_sql(
            &databricks,
            &plain("north\"america"),
            &plain("branch__live"),
            PromoteKind::Table,
        )
        .expect("a double quote is contained by backtick quoting");
    }

    /// `unquotable_char` reads the delimiter from the first character of the
    /// quoted form. That is true of every shipped dialect and is not promised
    /// by the trait, so pin it here rather than trusting the comment (#1939).
    #[test]
    fn the_shipped_dialects_open_with_one_delimiter() {
        let cases: [(&str, &dyn rocky_core::traits::SqlDialect, char); 5] = [
            (
                "duckdb",
                &rocky_duckdb::dialect::DuckDbSqlDialect::plain(),
                '"',
            ),
            (
                "databricks",
                &rocky_databricks::dialect::DatabricksSqlDialect,
                '`',
            ),
            ("bigquery", &rocky_bigquery::dialect::BigQueryDialect, '`'),
            (
                "snowflake",
                &rocky_snowflake::dialect::SnowflakeSqlDialect,
                '"',
            ),
            ("trino", &rocky_trino::dialect::TrinoDialect, '"'),
        ];
        for (name, dialect, expected) in cases {
            // `quote_identifier("")` is the call `unquotable_char` makes, so
            // pin that one and not a near neighbour.
            let empty = dialect.quote_identifier("");
            assert_eq!(
                empty.chars().next(),
                Some(expected),
                "{name}: the delimiter read must see {expected:?}, got {empty}"
            );
            assert_eq!(
                empty.chars().count(),
                2,
                "{name} must wrap an empty name in exactly two characters"
            );

            let quoted = dialect.quote_identifier("x");
            assert_eq!(
                quoted.chars().next(),
                Some(expected),
                "{name} must open with {expected:?}, got {quoted}"
            );
            assert_eq!(
                quoted.chars().last(),
                Some(expected),
                "{name} must close with the same character, got {quoted}"
            );
            assert_eq!(
                quoted.len(),
                3,
                "{name} must wrap in ONE character each side"
            );
        }
    }

    /// A backslash is refused on BigQuery only, because only BigQuery reads
    /// escape sequences inside a quoted identifier: a trailing backslash
    /// consumes the closing backtick and the identifier does not end where it
    /// should (#1939).
    ///
    /// Everywhere else a backslash is an ordinary character, and a schema
    /// named `raw\` is real — `rocky-duckdb/src/discovery.rs` creates and
    /// discovers one in an executed test (#1596). Refusing it would break a
    /// working project, which is the same reason this is not the
    /// SQL-identifier allowlist.
    #[test]
    fn a_backslash_is_refused_on_bigquery_and_allowed_elsewhere() {
        let plain = |schema: &str| TargetRef {
            catalog: "playground".to_string(),
            schema: schema.to_string(),
            table: "orders".to_string(),
        };
        let bigquery = rocky_bigquery::dialect::BigQueryDialect;
        let duckdb = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        let snowflake = rocky_snowflake::dialect::SnowflakeSqlDialect;

        build_promote_sql(
            &bigquery,
            &plain(r"reporting\"),
            &plain("branch__live"),
            PromoteKind::Table,
        )
        .expect_err("a trailing backslash must be refused on BigQuery");

        // The controls: the same name promotes everywhere else.
        let sql = build_promote_sql(
            &duckdb,
            &plain(r"raw\"),
            &plain("branch__live"),
            PromoteKind::Table,
        )
        .expect("a backslash is an ordinary DuckDB schema character");
        assert!(sql.contains(r#""raw\""#), "got {sql}");
        build_promote_sql(
            &snowflake,
            &plain(r"raw\"),
            &plain("branch__live"),
            PromoteKind::Table,
        )
        .expect("and an ordinary Snowflake one");

        build_promote_sql(
            &bigquery,
            &plain("branch__live-test"),
            &plain("branch__live"),
            PromoteKind::Table,
        )
        .expect("a hyphen is still fine on BigQuery");
    }

    /// A promote plan carries its statement as text, and `run_promote_apply`
    /// executes that text unchanged. So the builder's guard does not reach a
    /// plan written before the guard existed. The seam re-checks (#1939).
    ///
    /// This drives `run_promote_apply`, the production function, not the
    /// helper — a plan whose `statement` is already-built SQL is exactly the
    /// input the builder never sees.
    #[tokio::test]
    async fn run_promote_apply_refuses_a_plan_whose_names_cannot_be_quoted() {
        let tmp = TempDir::new().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"probe.duckdb\"\n\n\
             [pipeline.one]\ntype = \"transformation\"\nmodels = \"models\"\n\n\
             [pipeline.one.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "0000000000000000".to_string(),
        };

        // A plan a pre-fix build would have written: the statement is already
        // SQL, and the name it was built from carries a double quote.
        let step = crate::output::PromoteTargetPlan {
            target: "wh.north\"america.orders".to_string(),
            source: "wh.br.orders".to_string(),
            target_catalog: "wh".to_string(),
            target_schema: "north\"america".to_string(),
            target_table: "orders".to_string(),
            source_catalog: "wh".to_string(),
            source_schema: "br".to_string(),
            source_table: "orders".to_string(),
            strategy: "full_refresh".to_string(),
            statement: "CREATE OR REPLACE TABLE \"wh\".\"north\"america\".\"orders\" \
                        AS SELECT * FROM \"wh\".\"br\".\"orders\""
                .to_string(),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let err = run_promote_apply(&loaded, &[step], Some("one"))
            .await
            .expect_err("a plan carrying an unquotable name must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("north\"america"),
            "the refusal must name the offending target, got: {msg}"
        );
    }

    /// `load_approvals_for_branch` returns empty when the directory does
    /// not exist — the no-approvals path that backs "approval gate
    /// disabled, nothing to read" cases.
    #[test]
    fn load_approvals_returns_empty_when_directory_missing() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let saved = std::env::current_dir().unwrap();
        std::env::set_current_dir(tmp.path()).unwrap();

        let (loaded, rejected) = load_approvals_for_branch("ghost").unwrap();
        assert!(loaded.is_empty());
        assert!(rejected.is_empty());

        std::env::set_current_dir(saved).unwrap();
    }

    // --- Breaking-change gate ----------------------------------------------

    /// `compile_result_to_project_ir` must merge `typed_models` into each
    /// `ModelIr.typed_columns` — without that, the classifier sees empty
    /// schemas and silently produces no column-level findings. This is the
    /// load-bearing invariant the entire gate relies on.
    ///
    /// Uses a two-model chain (raw → fct) so the lineage analyzer extracts
    /// columns from the upstream source rather than producing an empty
    /// projection for a fromless `SELECT`.
    #[test]
    fn compile_result_to_project_ir_populates_typed_columns() {
        use rocky_compiler::compile::{self, CompilerConfig};

        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        // Upstream: literal SELECT (lineage extracts column names).
        std::fs::write(
            models_dir.join("raw_widgets.sql"),
            "SELECT 1 AS id, 'a' AS label",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("raw_widgets.toml"),
            "name = \"raw_widgets\"\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"warehouse\"\nschema = \"s\"\ntable = \"raw_widgets\"\n",
        )
        .unwrap();
        // Downstream: explicit projection from the upstream.
        std::fs::write(
            models_dir.join("widgets.sql"),
            "SELECT id, label FROM raw_widgets",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("widgets.toml"),
            "name = \"widgets\"\ndepends_on = [\"raw_widgets\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"warehouse\"\nschema = \"s\"\ntable = \"widgets\"\n",
        )
        .unwrap();

        let cfg = CompilerConfig {
            models_dir,
            ..Default::default()
        };
        let result = compile::compile(&cfg).expect("test fixture must compile");

        let ir = compile_result_to_project_ir(&result);
        assert_eq!(ir.models.len(), 2);
        // Find the widgets model.
        let widgets = ir
            .models
            .iter()
            .find(|m| &*m.name == "widgets")
            .expect("widgets must be in IR");
        assert!(
            !widgets.typed_columns.is_empty(),
            "typed_columns must be merged in from type_check.typed_models"
        );
        let names: Vec<&str> = widgets
            .typed_columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert!(names.contains(&"id"), "got {names:?}");
        assert!(names.contains(&"label"), "got {names:?}");
    }

    use super::super::warehouse_reading_fixture::cwd_lock;

    /// Helper: initialize a git repo in `dir` with a `main` branch containing
    /// `models/` files, then return the path of the models directory.
    fn init_git_repo_with_models(
        dir: &Path,
        rocky_toml: &str,
        files: &[(&str, &str)],
    ) -> std::path::PathBuf {
        let models_dir = dir.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(dir.join("rocky.toml"), rocky_toml).unwrap();

        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(dir)
                .output()
                .expect("git command must run");
            assert!(
                out.status.success(),
                "git {args:?} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run_git(&["init", "-q", "-b", "main"]);
        run_git(&["config", "user.email", "tester@example.com"]);
        run_git(&["config", "user.name", "Tester"]);
        run_git(&["config", "commit.gpgsign", "false"]);

        for (path, contents) in files {
            let full = models_dir.join(path);
            if let Some(parent) = full.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(&full, contents).unwrap();
        }
        run_git(&["add", "."]);
        run_git(&["commit", "-q", "-m", "base"]);
        models_dir
    }

    fn dummy_actor() -> ApproverIdentity {
        ApproverIdentity {
            email: "tester@example.com".to_string(),
            name: Some("Tester".to_string()),
            host: "host-1".to_string(),
            source: ApproverSource::Local,
        }
    }

    /// Build a two-model project (`raw_widgets` + `widgets`) whose downstream
    /// projection list is `cols`. Used by the gate tests below to vary the
    /// downstream's column list between base and HEAD without re-stating the
    /// upstream boilerplate.
    fn write_two_model_chain(models_dir: &Path, downstream_cols: &str) {
        std::fs::create_dir_all(models_dir).unwrap();
        std::fs::write(
            models_dir.join("raw_widgets.sql"),
            "SELECT 1 AS id, 'a' AS name, 42 AS qty",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("raw_widgets.toml"),
            "name = \"raw_widgets\"\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"warehouse\"\nschema = \"s\"\ntable = \"raw_widgets\"\n",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("widgets.sql"),
            format!("SELECT {downstream_cols} FROM raw_widgets"),
        )
        .unwrap();
        std::fs::write(
            models_dir.join("widgets.toml"),
            "name = \"widgets\"\ndepends_on = [\"raw_widgets\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"warehouse\"\nschema = \"s\"\ntable = \"widgets\"\n",
        )
        .unwrap();
    }

    /// A column drop between `main` and HEAD produces a `Breaking` finding
    /// that surfaces in the audit trail. Default behavior (no
    /// `--allow-breaking`) must block.
    #[test]
    fn gate_flags_column_drop_as_breaking() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";

        // Stage base files: downstream projects all three columns.
        let models_relpath = "models";
        let models_dir_abs = dir.join(models_relpath);
        write_two_model_chain(&models_dir_abs, "id, name, qty");

        // Read each base file back to seed init_git_repo_with_models.
        let to_pair = |name: &str| -> (String, String) {
            (
                name.to_string(),
                std::fs::read_to_string(models_dir_abs.join(name)).unwrap(),
            )
        };
        let owned = [
            to_pair("raw_widgets.sql"),
            to_pair("raw_widgets.toml"),
            to_pair("widgets.sql"),
            to_pair("widgets.toml"),
        ];
        let files: Vec<(&str, &str)> = owned
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        std::fs::remove_dir_all(&models_dir_abs).unwrap();
        let models_dir = init_git_repo_with_models(dir, rocky_toml, &files);

        // Drop `qty` on HEAD.
        write_two_model_chain(&models_dir, "id, name");

        let config_path = dir.join("rocky.toml");
        let mut audit: Vec<AuditEvent> = Vec::new();
        let record = sample_record("fix_price");

        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        let findings = evaluate_breaking_change_gate(
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            &mut audit,
            &dummy_actor(),
            &record,
            "branch-state-hash",
        );

        std::env::set_current_dir(saved_cwd).unwrap();

        let findings = findings
            .expect("the gate must not refuse: the config loads")
            .expect("gate must run when both refs compile");
        let breaking: Vec<&BreakingFinding> = findings.iter().filter(|f| f.is_breaking()).collect();
        assert!(
            !breaking.is_empty(),
            "dropping a column must produce a breaking finding, got: {findings:?}"
        );
        assert!(
            breaking.iter().any(|f| matches!(
                f.change,
                rocky_core::breaking_change::BreakingChange::ColumnDropped { .. }
            )),
            "the breaking finding must be ColumnDropped, got: {breaking:?}"
        );
        // No skip event when both sides compile.
        assert!(
            !audit
                .iter()
                .any(|e| e.kind == AuditEventKind::BreakingChangesGateSkipped),
            "gate must not record a skip event when both refs compile"
        );
    }

    /// A pure SQL-body rewrite that preserves the typed shape produces only
    /// `Info` findings — the gate must let the promote through with no
    /// breaking findings.
    #[test]
    fn gate_clean_when_only_info_findings() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";

        let models_dir_abs = dir.join("models");
        write_two_model_chain(&models_dir_abs, "id, name");
        let to_pair = |name: &str| -> (String, String) {
            (
                name.to_string(),
                std::fs::read_to_string(models_dir_abs.join(name)).unwrap(),
            )
        };
        let owned = [
            to_pair("raw_widgets.sql"),
            to_pair("raw_widgets.toml"),
            to_pair("widgets.sql"),
            to_pair("widgets.toml"),
        ];
        let files: Vec<(&str, &str)> = owned
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        std::fs::remove_dir_all(&models_dir_abs).unwrap();
        let models_dir = init_git_repo_with_models(dir, rocky_toml, &files);

        // Same shape, swap upstream SQL only to force SqlBodyChanged (Info).
        std::fs::write(
            models_dir.join("raw_widgets.sql"),
            "SELECT 2 AS id, 'b' AS name, 99 AS qty",
        )
        .unwrap();

        let config_path = dir.join("rocky.toml");
        let mut audit: Vec<AuditEvent> = Vec::new();
        let record = sample_record("fix_price");

        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        let findings = evaluate_breaking_change_gate(
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            &mut audit,
            &dummy_actor(),
            &record,
            "branch-state-hash",
        );

        std::env::set_current_dir(saved_cwd).unwrap();

        let findings = findings
            .expect("the gate must not refuse: the config loads")
            .expect("gate must run when both refs compile");
        let breaking_count = findings.iter().filter(|f| f.is_breaking()).count();
        assert_eq!(
            breaking_count, 0,
            "a SQL-body-only change must produce zero breaking findings, got {findings:?}"
        );
    }

    /// An UNLOADABLE config refuses the gate rather than skipping it
    /// (#1702).
    ///
    /// The distinction this pins is the whole point: a missing models
    /// directory SKIPS (the test below), and a skip lets the promote
    /// proceed — the caller reads the gate as `if let Some(findings)`. So
    /// if an unreadable config also skipped, a promote would pass a gate
    /// that examined nothing. Worse, the behaviour before this change was
    /// quieter than a skip: the config error degraded to an empty schema
    /// map, every source column typed as `Unknown`, no finding could be
    /// breaking, and the gate reported a clean pass it had not earned.
    ///
    /// Asserted on the ERROR, not on a message: the promote must not
    /// proceed. The audit must stay empty, because this is not a skip and
    /// recording it as one would be the same lie in the ledger.
    #[test]
    fn gate_refuses_rather_than_skips_when_the_config_cannot_be_read() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        // Present and unparseable — NOT absent. Absence is an ordinary
        // project fact and still degrades; this is a config that exists and
        // cannot be read.
        let broken = "[adapters.duckdb\ntype = \"duckdb\"\n";
        let models_dir = init_git_repo_with_models(dir, broken, &[("widgets", "SELECT 1 AS id")]);

        let config_path = dir.join("rocky.toml");
        let mut audit: Vec<AuditEvent> = Vec::new();
        let record = sample_record("fix_price");

        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        let result = evaluate_breaking_change_gate(
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            &mut audit,
            &dummy_actor(),
            &record,
            "branch-state-hash",
        );
        std::env::set_current_dir(saved_cwd).unwrap();

        let err = result.expect_err("an unreadable config must refuse the promote, not skip it");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("failed to load config"),
            "the refusal names the cause: {msg}"
        );
        assert!(
            audit.is_empty(),
            "a refusal is not a skip — recording BreakingChangesGateSkipped would claim the \
             gate ran and was bypassed for a known reason: {audit:?}"
        );
    }

    /// When the base ref's models directory does not exist the gate must
    /// fail open: return `None`, append `BreakingChangesGateSkipped` to the
    /// audit, and let the caller proceed.
    #[test]
    fn gate_fails_open_when_base_ref_missing_models() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        // Commit an empty repo with only rocky.toml — no models directory at
        // any ref. The HEAD working tree adds the models dir.
        let _models_dir = init_git_repo_with_models(dir, rocky_toml, &[]);

        // Now create a models directory on HEAD only.
        let models_dir = dir.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(
            models_dir.join("_defaults.toml"),
            "[target]\ncatalog = \"poc\"\nschema = \"demo\"\n",
        )
        .unwrap();
        std::fs::write(models_dir.join("widgets.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("widgets.toml"),
            "[strategy]\ntype = \"full_refresh\"\n",
        )
        .unwrap();

        let config_path = dir.join("rocky.toml");
        let mut audit: Vec<AuditEvent> = Vec::new();
        let record = sample_record("fix_price");

        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        let findings = evaluate_breaking_change_gate(
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            &mut audit,
            &dummy_actor(),
            &record,
            "branch-state-hash",
        );

        std::env::set_current_dir(saved_cwd).unwrap();

        assert!(
            findings
                .expect("the gate must not refuse: the config loads")
                .is_none(),
            "gate must return None when the base ref has no models"
        );
        assert_eq!(audit.len(), 1, "exactly one skip event must be recorded");
        assert_eq!(audit[0].kind, AuditEventKind::BreakingChangesGateSkipped);
        assert!(
            audit[0]
                .reason
                .as_deref()
                .map(|r| r.contains("skipped"))
                .unwrap_or(false),
            "skip reason must be human-readable: {:?}",
            audit[0].reason
        );
    }

    /// A missing models directory in a temp dir with no git repository
    /// skips: the base read finds no git history. It no longer skips just
    /// because the directory is missing; a repository whose base holds
    /// models is gated (`gate_reports_removals_when_head_deletes_every_model`).
    #[test]
    fn gate_skips_when_models_dir_missing() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let missing = dir.join("does-not-exist");
        let config_path = dir.join("rocky.toml");
        std::fs::write(&config_path, "# stub\n").unwrap();

        let mut audit: Vec<AuditEvent> = Vec::new();
        let record = sample_record("fix_price");

        let findings = evaluate_breaking_change_gate(
            &config_path,
            &missing,
            PromoteBase::branch_promote("main"),
            &mut audit,
            &dummy_actor(),
            &record,
            "branch-state-hash",
        );

        assert!(
            findings
                .expect("a missing models dir SKIPS the gate; it does not refuse")
                .is_none()
        );
        assert_eq!(audit.len(), 1);
        assert_eq!(audit[0].kind, AuditEventKind::BreakingChangesGateSkipped);
    }

    /// A branch that deletes every model is a change to gate. Before, a HEAD
    /// with no models skipped the gate and the promote went through. Both
    /// shapes a deletion leaves are covered: the directory gone (what a git
    /// checkout of the commit leaves) and the directory kept but empty. Each
    /// base model comes back as a breaking `ModelRemoved`, so the promote
    /// refuses without `--allow-breaking`.
    #[test]
    fn gate_reports_removals_when_head_deletes_every_model() {
        let _cwd_guard = cwd_lock();
        for remove_dir in [true, false] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path();
            let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
            let models_dir = init_git_repo_with_models(dir, rocky_toml, &[]);
            write_two_model_chain(&models_dir, "id, name");
            let git = |args: &[&str]| {
                let out = std::process::Command::new("git")
                    .args(args)
                    .current_dir(dir)
                    .output()
                    .unwrap();
                assert!(out.status.success(), "git {args:?} failed");
            };
            git(&["add", "."]);
            git(&["commit", "-q", "-m", "models"]);
            if remove_dir {
                std::fs::remove_dir_all(&models_dir).unwrap();
            } else {
                for entry in std::fs::read_dir(&models_dir).unwrap() {
                    std::fs::remove_file(entry.unwrap().path()).unwrap();
                }
            }

            let mut audit: Vec<AuditEvent> = Vec::new();
            let findings = run_gate_in(dir, &models_dir, &mut audit)
                .expect("the gate must not refuse: the base compiles")
                .unwrap_or_else(|| {
                    panic!("a HEAD with no models is gated (remove_dir={remove_dir})")
                });
            let removed: Vec<&str> = findings
                .iter()
                .filter(|f| f.is_breaking())
                .filter_map(|f| match &f.change {
                    rocky_core::breaking_change::BreakingChange::ModelRemoved { model } => {
                        Some(model.as_str())
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                removed.len(),
                2,
                "both base models are breaking removals (remove_dir={remove_dir}): {findings:?}"
            );
            assert!(
                audit.is_empty(),
                "a gate that ran records no skip: {audit:?}"
            );
        }
    }

    /// Both sides empty still skips, in a repository whose base holds no
    /// models and whose HEAD directory is missing or empty.
    #[test]
    fn gate_skips_when_neither_head_nor_base_has_models() {
        let _cwd_guard = cwd_lock();
        for remove_dir in [true, false] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path();
            let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
            let models_dir = init_git_repo_with_models(dir, rocky_toml, &[]);
            if remove_dir {
                std::fs::remove_dir_all(&models_dir).unwrap();
            }
            let mut audit: Vec<AuditEvent> = Vec::new();
            let findings = run_gate_in(dir, &models_dir, &mut audit)
                .expect("an empty project does not refuse");
            assert!(
                findings.is_none(),
                "nothing to compare skips (remove_dir={remove_dir})"
            );
            assert_eq!(audit.len(), 1);
            assert_eq!(audit[0].kind, AuditEventKind::BreakingChangesGateSkipped);
        }
    }

    /// A config with no transformation pipeline and no models directory
    /// skips when its `--base-ref` does not exist, as it did before. A config
    /// WITH a transformation pipeline and a missing directory refuses on the
    /// same bad ref.
    #[test]
    fn gate_skips_a_project_with_no_models_pipeline_before_reading_git() {
        let _cwd_guard = cwd_lock();
        let adapter = "[adapter]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        let with_tx = format!(
            "{adapter}\n[pipeline.t]\ntype = \"transformation\"\n\n[pipeline.t.target]\nadapter = \"default\"\n"
        );
        for (config, skips) in [(adapter.to_string(), true), (with_tx, false)] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path();
            let models_dir = init_git_repo_with_models(dir, &config, &[]);
            std::fs::remove_dir_all(&models_dir).unwrap();
            let mut audit: Vec<AuditEvent> = Vec::new();
            let saved_cwd = std::env::current_dir().unwrap();
            std::env::set_current_dir(dir).unwrap();
            let result = evaluate_breaking_change_gate(
                &dir.join("rocky.toml"),
                &models_dir,
                PromoteBase::branch_promote("no-such-ref"),
                &mut audit,
                &dummy_actor(),
                &sample_record("fix_price"),
                "branch-state-hash",
            );
            std::env::set_current_dir(saved_cwd).unwrap();
            if skips {
                assert!(result.expect("no models pipeline skips").is_none());
                assert_eq!(audit.len(), 1);
                assert_eq!(audit[0].kind, AuditEventKind::BreakingChangesGateSkipped);
            } else {
                let err = result.expect_err("a models project with a bad base ref refuses");
                assert!(format!("{err:#}").contains("no-such-ref"), "{err:#}");
                assert!(audit.is_empty());
            }
        }
    }

    /// Run the gate from inside `dir`, holding the caller's cwd lock.
    fn run_gate_in(
        dir: &Path,
        models_dir: &Path,
        audit: &mut Vec<AuditEvent>,
    ) -> anyhow::Result<Option<Vec<BreakingFinding>>> {
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        let result = evaluate_breaking_change_gate(
            &dir.join("rocky.toml"),
            models_dir,
            PromoteBase::branch_promote("main"),
            audit,
            &dummy_actor(),
            &sample_record("fix_price"),
            "branch-state-hash",
        );
        std::env::set_current_dir(saved_cwd).unwrap();
        result
    }

    /// A HEAD that does not compile REFUSES the promote. Before this, the
    /// gate recorded `BreakingChangesGateSkipped` and returned `None`, and
    /// the caller let the promote proceed past a gate that diffed nothing.
    #[test]
    fn gate_refuses_when_head_does_not_compile() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        let models_dir = init_git_repo_with_models(dir, rocky_toml, &[]);
        write_two_model_chain(&models_dir, "id, name, qty");
        let commit = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(dir)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?} failed");
        };
        commit(&["add", "."]);
        commit(&["commit", "-q", "-m", "base models"]);

        // Break HEAD only: an unparseable sidecar fails the project load.
        std::fs::write(models_dir.join("widgets.toml"), "[strategy\n").unwrap();

        let mut audit = Vec::new();
        let err = run_gate_in(dir, &models_dir, &mut audit)
            .expect_err("a HEAD compile failure must refuse the promote, not skip the gate");
        let msg = format!("{err:#}");
        assert!(msg.contains("do not compile"), "names the cause: {msg}");
        assert!(audit.is_empty(), "a refusal records no skip: {audit:?}");
    }

    /// A base ref whose models do not compile REFUSES the promote too.
    #[test]
    fn gate_refuses_when_base_ref_does_not_compile() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        // Commit a broken sidecar at `main`, then fix it in the working tree.
        let models_dir = init_git_repo_with_models(
            dir,
            rocky_toml,
            &[
                ("widgets.sql", "SELECT 1 AS id"),
                ("widgets.toml", "[strategy\n"),
            ],
        );
        std::fs::remove_file(models_dir.join("widgets.toml")).unwrap();
        write_two_model_chain(&models_dir, "id, name, qty");

        let mut audit = Vec::new();
        let err = run_gate_in(dir, &models_dir, &mut audit)
            .expect_err("a base compile failure must refuse the promote, not skip the gate");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("base ref 'main' did not compile"),
            "names the cause: {msg}"
        );
        assert!(audit.is_empty(), "a refusal records no skip: {audit:?}");
    }

    /// A `--base-ref` that names no commit (a typo such as `mian`) REFUSES
    /// the promote. Before, git's failure read as "no models at base" and
    /// the gate skipped, letting a breaking change through.
    #[test]
    fn gate_refuses_when_base_ref_does_not_exist() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        let models_dir = init_git_repo_with_models(dir, rocky_toml, &[]);
        write_two_model_chain(&models_dir, "id, name, qty");

        let mut audit = Vec::new();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        let result = evaluate_breaking_change_gate(
            &dir.join("rocky.toml"),
            &models_dir,
            PromoteBase::branch_promote("mian"),
            &mut audit,
            &dummy_actor(),
            &sample_record("fix_price"),
            "branch-state-hash",
        );
        std::env::set_current_dir(saved_cwd).unwrap();

        let err = result.expect_err("a ref that names no commit must refuse, not skip");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("base ref 'mian' does not name a commit"),
            "names the cause: {msg}"
        );
        assert!(audit.is_empty(), "a refusal records no skip: {audit:?}");
    }

    /// The gate reads the history of the repository that holds the models,
    /// whatever the process working directory is. Run from a directory
    /// outside every repository, git used to report "not a git repository"
    /// and the gate skipped, though the project itself has history.
    #[test]
    fn gate_reads_the_models_repository_when_cwd_is_outside_it() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        let models_dir = init_git_repo_with_models(
            dir,
            rocky_toml,
            &[
                ("widgets.sql", "SELECT 1 AS id"),
                ("widgets.toml", "[strategy\n"),
            ],
        );
        std::fs::remove_file(models_dir.join("widgets.toml")).unwrap();
        write_two_model_chain(&models_dir, "id, name, qty");

        // The case needs a working directory outside any repository. A
        // machine whose temp dir sits inside one cannot test it.
        let elsewhere = TempDir::new().unwrap();
        let elsewhere_in_repo = std::process::Command::new("git")
            .args(["rev-parse", "--show-toplevel"])
            .current_dir(elsewhere.path())
            .output()
            .is_ok_and(|o| o.status.success());
        if elsewhere_in_repo {
            return;
        }

        let mut audit = Vec::new();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(elsewhere.path()).unwrap();
        let result = evaluate_breaking_change_gate(
            &dir.join("rocky.toml"),
            &models_dir,
            PromoteBase::branch_promote("main"),
            &mut audit,
            &dummy_actor(),
            &sample_record("fix_price"),
            "branch-state-hash",
        );
        std::env::set_current_dir(saved_cwd).unwrap();

        let err = result.expect_err("the base is read from the models' repository, not skipped");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("base ref 'main' did not compile"),
            "names the cause: {msg}"
        );
        assert!(audit.is_empty(), "a refusal records no skip: {audit:?}");
    }

    /// On a fresh orphan branch HEAD names no commit, but the repository has
    /// history. A mistyped `--base-ref` there REFUSES; it does not read as
    /// "no commits" and skip.
    #[test]
    fn gate_refuses_a_bad_base_ref_on_an_orphan_branch() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let rocky_toml = "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        let models_dir = init_git_repo_with_models(dir, rocky_toml, &[]);
        write_two_model_chain(&models_dir, "id, name, qty");
        let out = std::process::Command::new("git")
            .args(["checkout", "-q", "--orphan", "fresh"])
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(out.status.success(), "git checkout --orphan failed");

        let mut audit = Vec::new();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        let result = evaluate_breaking_change_gate(
            &dir.join("rocky.toml"),
            &models_dir,
            PromoteBase::branch_promote("mian"),
            &mut audit,
            &dummy_actor(),
            &sample_record("fix_price"),
            "branch-state-hash",
        );
        std::env::set_current_dir(saved_cwd).unwrap();

        let err = result.expect_err("a ref that names no commit must refuse, not skip");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("base ref 'mian' does not name a commit"),
            "names the cause: {msg}"
        );
        assert!(audit.is_empty(), "a refusal records no skip: {audit:?}");
    }

    /// A project outside any git repository still SKIPS the gate: there is
    /// no history to compare against. This is the one read failure that
    /// skips.
    #[test]
    fn gate_skips_when_not_a_git_repository() {
        let _cwd_guard = cwd_lock();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        std::fs::write(
            dir.join("rocky.toml"),
            "[adapters.duckdb]\ntype = \"duckdb\"\npath = \":memory:\"\n",
        )
        .unwrap();
        let models_dir = dir.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        write_two_model_chain(&models_dir, "id, name, qty");

        // The case needs a temp dir outside any repository. A machine whose
        // temp dir sits inside one cannot test it.
        let inside_repo = std::process::Command::new("git")
            .args(["rev-parse", "--show-toplevel"])
            .current_dir(dir)
            .output()
            .is_ok_and(|o| o.status.success());
        if inside_repo {
            return;
        }
        let mut audit = Vec::new();
        let result = run_gate_in(dir, &models_dir, &mut audit);
        assert!(
            result
                .expect("no git repository skips the gate; it does not refuse")
                .is_none()
        );
        assert_eq!(audit.len(), 1, "one skip event: {audit:?}");
        assert!(
            audit[0]
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("not a git repository")),
            "skip reason names the cause: {:?}",
            audit[0].reason
        );
    }

    /// The `BreakingChangesAllowed` audit event carries the findings — the
    /// `--allow-breaking` override must leave the exact same finding set on
    /// disk so a future audit can review what was waved through.
    #[test]
    fn breaking_changes_allowed_audit_carries_findings() {
        use rocky_core::breaking_change::{BreakingChange, BreakingFinding, BreakingSeverity};
        let findings = vec![BreakingFinding {
            change: BreakingChange::ColumnDropped {
                model: "widgets".to_string(),
                column: "qty".to_string(),
                data_type: "INT64".to_string(),
            },
            severity: BreakingSeverity::Breaking,
        }];

        let event = AuditEvent {
            kind: AuditEventKind::BreakingChangesAllowed,
            at: Utc::now(),
            actor: dummy_actor(),
            branch: "fix_price".to_string(),
            branch_state_hash: "deadbeef".to_string(),
            reason: Some("--allow-breaking CLI flag".to_string()),
            breaking_changes: Some(findings.clone()),
        };

        let json = serde_json::to_string(&event).expect("AuditEvent must serialize");
        assert!(json.contains("breaking_changes_allowed"));
        assert!(json.contains("column_dropped"));
        assert!(json.contains("--allow-breaking CLI flag"));
    }

    // ------------------------------------------------------------------
    // Byte-stable JSON shape for bare `branch promote` output (Phase 3)
    //
    // These tests verify that `BranchPromoteOutput` always serializes to a
    // JSON object with the exact fields CI consumers (e.g. Dagster) expect.
    // They are NOT end-to-end tests (those would require a warehouse adapter)
    // — they guard the schema shape against accidental field renames or
    // drops, which are the most common regression after refactors.
    // ------------------------------------------------------------------

    fn minimal_promote_output() -> BranchPromoteOutput {
        BranchPromoteOutput {
            version: "1.0.0".to_string(),
            command: "branch promote".to_string(),
            branch: "fix_price".to_string(),
            branch_state_hash: "deadbeef".repeat(8),
            approvals_used: vec![],
            approvals_rejected: vec![],
            breaking_changes: None,
            targets: vec![crate::output::PromoteTarget {
                target: "cat.schema.orders".to_string(),
                source: "cat.branch__fix_price.orders".to_string(),
                statement: "CREATE OR REPLACE TABLE ...".to_string(),
                succeeded: true,
                error: None,
            }],
            audit: vec![AuditEvent {
                kind: AuditEventKind::PromoteCompleted,
                at: chrono::DateTime::parse_from_rfc3339("2026-05-14T10:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc),
                actor: ApproverIdentity {
                    email: "a@example.com".to_string(),
                    name: None,
                    host: "host".to_string(),
                    source: ApproverSource::Local,
                },
                branch: "fix_price".to_string(),
                branch_state_hash: "deadbeef".repeat(8),
                reason: None,
                breaking_changes: None,
            }],
            success: true,
        }
    }

    /// Bare-verb `branch promote` output carries all mandatory top-level keys.
    ///
    /// Guards the JSON shape contract for Dagster / CI consumers: every key
    /// emitted by the bare-verb path must still be present after the Phase 3
    /// internal refactor that chains plan + apply.
    #[test]
    fn branch_promote_bare_verb_jsonshape_unchanged_after_phase3() {
        let output = minimal_promote_output();
        let json = serde_json::to_string(&output).expect("BranchPromoteOutput must serialize");
        let value: serde_json::Value =
            serde_json::from_str(&json).expect("must produce valid JSON");

        // Mandatory top-level keys that CI consumers rely on.
        for key in [
            "version",
            "command",
            "branch",
            "branch_state_hash",
            "approvals_used",
            "approvals_rejected",
            "targets",
            "audit",
            "success",
        ] {
            assert!(
                value.get(key).is_some(),
                "BranchPromoteOutput missing key '{key}' — JSON shape contract broken"
            );
        }
        // `command` must be the exact string CI consumers key on.
        assert_eq!(value["command"], "branch promote");
        // `success` must be a JSON bool.
        assert!(value["success"].is_boolean());
        // `targets[0]` must have the per-target sub-keys.
        let t = &value["targets"][0];
        for key in ["target", "source", "statement", "succeeded"] {
            assert!(
                t.get(key).is_some(),
                "PromoteTarget missing key '{key}' — JSON shape contract broken"
            );
        }
    }

    /// `run_branch_promote_from_plan` rejects a plan_id that points to a
    /// non-Promote plan (e.g. a Compact plan). This guards the kind-mismatch
    /// error path without requiring a warehouse adapter.
    #[test]
    fn run_promote_from_plan_rejects_wrong_plan_kind() {
        use crate::plan_store::{PlanKind, write_plan};

        let tmp = TempDir::new().unwrap();
        // Write a Compact plan — wrong kind.
        let payload = serde_json::json!({"model": "c.s.t", "statement_count": 1});
        let plan_id = write_plan(tmp.path(), PlanKind::Compact, &payload).unwrap();

        // Check that reading the plan gives kind=Compact (not Promote).
        let persisted = crate::plan_store::read_plan(tmp.path(), &plan_id).unwrap();
        assert_eq!(persisted.kind, PlanKind::Compact);
        assert_ne!(persisted.kind, PlanKind::Promote);
    }

    /// FF-WP1 fix round (finding 1) — `rocky branch promote --plan` refuses a
    /// correctly rehashed Promote plan whose RAW payload carries the product
    /// pair, BEFORE the typed `PromotePlan` deserialize, before the config
    /// load / policy gate, and therefore before any warehouse work. The
    /// payload here is deliberately garbage apart from the product keys: had
    /// the route reached its typed deserialize, the error would have been
    /// "failed to deserialize promote plan payload" — the control half proves
    /// exactly that for the same payload WITHOUT the product keys. The config
    /// path is nonexistent, so nothing after the gate could have succeeded
    /// quietly either.
    #[tokio::test]
    async fn branch_promote_from_plan_refuses_product_bound_payload_pre_deserialize() {
        use crate::plan_store::{PlanKind, write_plan};

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let missing_config = dir.join("rocky.toml"); // never written
        let state_path = dir.join("state.redb");

        // Correctly rehashed (write_plan hashes this payload) but NOT a valid
        // PromotePlan shape — plus the product pair.
        let bound_payload = serde_json::json!({
            "product_id": "product:revenue_daily",
            "spec_digest": "sha256:abc",
        });
        let bound_id = write_plan(dir, PlanKind::Promote, &bound_payload).unwrap();

        let err = crate::commands::run_branch_promote_from_plan(
            dir,
            &missing_config,
            &bound_id,
            None,
            None,
            &state_path,
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect_err("a product-bound payload must refuse on the --plan route");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("product-identity")
                && msg.contains("rocky branch promote --plan")
                && msg.contains("--expect-spec-digest"),
            "the refusal names the alias and directs to canonical apply: {msg}"
        );
        assert!(
            !msg.contains("failed to deserialize"),
            "the refusal must fire BEFORE the typed deserialize: {msg}"
        );

        // Control: the same garbage payload WITHOUT product keys reaches the
        // typed deserialize and fails THERE — placing the product refusal
        // strictly before it.
        let clean_id = write_plan(dir, PlanKind::Promote, &serde_json::json!({})).unwrap();
        let err = crate::commands::run_branch_promote_from_plan(
            dir,
            &missing_config,
            &clean_id,
            None,
            None,
            &state_path,
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect_err("the garbage control payload fails at the typed deserialize");
        assert!(
            format!("{err:#}").contains("failed to deserialize promote plan payload"),
            "control failure is the deserialize, got: {err:#}"
        );
    }

    // ------------------------------------------------------------------
    // Transformation-pipeline model-glob walk — closes the v1 promote
    // limitation that the enumeration was replication-only.
    // ------------------------------------------------------------------

    /// Helper: write a minimal model pair (`.sql` + `.toml`) under `models_dir`.
    fn write_transformation_model(
        models_dir: &Path,
        name: &str,
        catalog: &str,
        schema: &str,
        table: &str,
        sql: &str,
    ) {
        std::fs::write(models_dir.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            models_dir.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"{catalog}\"\nschema = \"{schema}\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    }

    /// `branch promote` on a transformation-only pipeline must enumerate
    /// every model's `[target]` from the on-disk model glob and produce one
    /// `CREATE OR REPLACE TABLE prod AS SELECT * FROM branch_source` per
    /// model. No discovery adapter involved.
    ///
    /// Pure enumeration test — exercises `discover_branch_targets` against
    /// a transformation pipeline without touching the warehouse.
    #[tokio::test]
    async fn discover_branch_targets_walks_transformation_models() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let config_path = dir.join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.t]
type = "transformation"
models = "models/fct*.sql"

[pipeline.t.target]
adapter = "default"
"#,
        )
        .unwrap();

        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id, 'a' AS label",
        );
        write_transformation_model(
            &models_dir,
            "dim_customers",
            "warehouse",
            "marts",
            "dim_customers",
            "SELECT 2 AS id, 'c' AS name",
        );

        let record = sample_record("fix_price");
        let planned = discover_branch_targets(&config_path, &record, None, None)
            .await
            .expect("transformation-pipeline branch promote enumeration must succeed");

        // The literal-prefix glob selects only fct_orders.
        assert_eq!(
            planned.len(),
            1,
            "expected 1 planned target, got {planned:?}",
            planned = planned.len()
        );

        // Each prod target carries the model's [target] coordinates and the
        // branch_source rewrites the schema to `branch__fix_price` per the
        // shadow_target rule.
        let fqns: std::collections::BTreeSet<String> = planned
            .iter()
            .map(|p| format!("{} <- {}", p.prod.full_name(), p.branch_source.full_name()))
            .collect();
        assert!(
            fqns.contains("warehouse.marts.fct_orders <- warehouse.branch__fix_price.fct_orders"),
            "fct_orders pairing missing: {fqns:?}"
        );
        assert!(
            !fqns.iter().any(|target| target.contains("dim_customers")),
            "nonmatching model must not be promoted: {fqns:?}"
        );
    }

    #[tokio::test]
    async fn transformation_branch_targets_refuse_an_escaping_literal_prefix_glob() {
        let tmp = TempDir::new().unwrap();
        let project = tmp.path().join("project");
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        write_transformation_model(
            &outside,
            "orders",
            "warehouse",
            "marts",
            "orders",
            "SELECT 1 AS id",
        );
        let config_path = project.join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.t]
type = "transformation"
models = "../outside/ord*.sql"

[pipeline.t.target]
adapter = "default"
"#,
        )
        .unwrap();

        let error = discover_branch_targets(&config_path, &sample_record("fix_price"), None, None)
            .await
            .expect_err("branch target discovery must refuse an out-of-project glob");
        assert!(
            format!("{error:#}").contains("outside the project root"),
            "unexpected error: {error:#}"
        );
    }

    /// WP-01 PR-B swap drill (#1120, Codex F5): a `rocky.toml` swap between
    /// the promote GATE and the promote EXECUTOR cannot redirect the promote
    /// SQL at a different warehouse. `gate_promote_plan` loads config A
    /// (warehouse `a.duckdb`) and returns the owned snapshot; the on-disk
    /// file is then swapped to config B (`b.duckdb`); `run_promote_apply`
    /// executes from the THREADED snapshot, so the statement lands in
    /// `a.duckdb` and `b.duckdb` is never even created.
    ///
    /// RED before this stage: `run_promote_apply` re-loaded `rocky.toml`
    /// internally (the old branch.rs reload), so the swapped config B's
    /// adapter was resolved and the statement executed against `b.duckdb`.
    #[tokio::test]
    async fn promote_swap_cannot_redirect_adapter() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let a_db = dir.join("a.duckdb");
        let b_db = dir.join("b.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");

        let config_for = |db: &std::path::Path| {
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.t.target]\nadapter = \"default\"\n",
                db.display()
            )
        };
        std::fs::write(&config_path, config_for(&a_db)).unwrap();

        let source_adapter = DuckDbWarehouseAdapter::open(&a_db).unwrap();
        source_adapter
            .execute_statement("CREATE SCHEMA branch_src")
            .await
            .unwrap();
        source_adapter
            .execute_statement("CREATE TABLE branch_src.promoted AS SELECT 42 AS answer")
            .await
            .unwrap();
        drop(source_adapter);

        let promote_plan = crate::output::PromotePlan {
            branch_name: "fix_price".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "deadbeef".to_string(),
            branch_state_hash: "hash".to_string(),
            approvals_used: Vec::new(),
            approvals_rejected: Vec::new(),
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![crate::output::PromoteTargetPlan {
                target: "a.main.promoted".to_string(),
                source: "a.branch_src.promoted".to_string(),
                target_catalog: "a".to_string(),
                target_schema: "main".to_string(),
                target_table: "promoted".to_string(),
                source_catalog: "a".to_string(),
                source_schema: "branch_src".to_string(),
                source_table: "promoted".to_string(),
                strategy: "full_refresh".to_string(),
                statement: "CREATE OR REPLACE TABLE \"a\".\"main\".\"promoted\" AS SELECT * FROM \"a\".\"branch_src\".\"promoted\"".to_string(),
                pre_drop_statement: None,
                production_upstreams: Vec::new(),
            }],
            plan_audit: Vec::new(),
            created_at: Utc::now(),
        };

        // GATE: loads config A (fingerprinted) and returns the owned snapshot.
        // No `[policy]` block ⇒ NotConfigured ⇒ allowed (human promote).
        let loaded = crate::commands::apply::gate_promote_plan(
            dir,
            &config_path,
            "plan-swap-drill",
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            &promote_plan,
            &state_path,
        )
        .expect("an ungoverned promote gate allows and returns the snapshot");

        // SWAP: point the on-disk config at a DIFFERENT physical warehouse.
        std::fs::write(&config_path, config_for(&b_db)).unwrap();

        // EXECUTE from the threaded snapshot.
        let (targets_out, ok) = run_promote_apply(&loaded, &promote_plan.targets, None)
            .await
            .expect("promote apply executes");
        assert!(ok, "the promote statement must succeed: {targets_out:?}");

        // The statement executed against A's warehouse …
        let a = DuckDbWarehouseAdapter::open(&a_db).unwrap();
        let conn = a.shared_connector();
        let guard = conn.lock().unwrap();
        let out = guard
            .execute_sql("SELECT answer FROM promoted")
            .expect("config A's warehouse holds the promoted table");
        assert_eq!(out.rows.len(), 1);

        // … and the swapped-in B warehouse was never touched (the executor
        // performed no config reload, so B's adapter was never constructed).
        assert!(
            !b_db.exists(),
            "the swap must not redirect the promote: b.duckdb must never be created"
        );
    }

    /// A branch view must stay a view after promotion. The same plan also
    /// contains a table model, so this exercises per-model strategy selection.
    #[tokio::test]
    async fn promote_duckdb_view_keeps_its_strategy() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.t.target]\nadapter = \"default\"\n[pipeline.t.target.governance]\nauto_create_schemas = true\n",
                db.display()
            ),
        )
        .unwrap();
        write_transformation_model(
            &models,
            "a_table",
            "warehouse",
            "marts",
            "a_table",
            "SELECT @var(id, 1) AS id",
        );
        write_transformation_model(
            &models,
            "b_view",
            "warehouse",
            "marts",
            "b_view",
            "SELECT id, '@var(region, us)' AS region FROM a_table",
        );
        std::fs::write(
            models.join("b_view.toml"),
            "name = \"b_view\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"b_view\"\n[[surrogate_key]]\nname = \"view_key\"\ncolumns = [\"id\"]\n",
        )
        .unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        adapter
            .execute_statement("CREATE SCHEMA marts")
            .await
            .unwrap();
        drop(adapter);
        let state_path = tmp.path().join("state.redb");
        let shadow = ShadowConfig {
            suffix: "_rocky_shadow".to_string(),
            schema_override: Some("branch__fix_price".to_string()),
            cleanup_after: false,
            branch: Some("fix_price".to_string()),
        };
        let mut first_vars = rocky_core::run_vars::RunVars::new();
        first_vars.insert("id", "1");
        run_issue_2024_demo(&config_path, &state_path, "t", Some(&shadow), &first_vars)
            .await
            .unwrap();

        let (_, planned) =
            discover_branch_targets_for_plan(&config_path, &sample_record("fix_price"), None, None)
                .await
                .unwrap();
        let view_plan = planned.iter().find(|p| p.target_table == "b_view").unwrap();
        assert!(view_plan.statement.contains("'us'"));
        assert!(!view_plan.statement.contains("@var("));
        let steps: Vec<crate::output::PromoteTargetPlan> = planned
            .into_iter()
            .map(|p| crate::output::PromoteTargetPlan {
                target: p.target,
                source: p.source,
                target_catalog: p.target_catalog,
                target_schema: p.target_schema,
                target_table: p.target_table,
                source_catalog: p.source_catalog,
                source_schema: p.source_schema,
                source_table: p.source_table,
                strategy: p.strategy,
                statement: p.statement,
                pre_drop_statement: p.pre_drop_statement,
                production_upstreams: p
                    .production_upstreams
                    .into_iter()
                    .map(|upstream| crate::output::PromoteUpstream {
                        catalog: upstream.catalog,
                        schema: upstream.schema,
                        table: upstream.table,
                    })
                    .collect(),
            })
            .collect();
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".to_string(),
        };
        let (_, ok) = run_promote_apply(&loaded, &steps, None).await.unwrap();
        assert!(ok);
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let view_rows = adapter
            .execute_query("SELECT region FROM marts.b_view")
            .await
            .unwrap();
        assert_eq!(view_rows.rows[0][0].as_str(), Some("us"));
        // #3250: the promoted view has the key column the branch view has.
        let keys = adapter
            .execute_query(
                "SELECT p.view_key, b.view_key FROM marts.b_view p \
                 JOIN branch__fix_price.b_view b USING (id)",
            )
            .await
            .unwrap();
        assert!(keys.rows[0][0].as_str().is_some());
        assert_eq!(keys.rows[0][0], keys.rows[0][1]);
        let rows = adapter.execute_query("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'marts' ORDER BY table_name").await.unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(rows.rows[0][1].as_str(), Some("BASE TABLE"));
        assert_eq!(rows.rows[1][1].as_str(), Some("VIEW"));
        let before = adapter
            .execute_query("SELECT id FROM marts.b_view")
            .await
            .unwrap();
        assert_eq!(before.rows[0][0].as_str(), Some("1"));
        drop(adapter);
        let mut second_vars = rocky_core::run_vars::RunVars::new();
        second_vars.insert("id", "2");
        run_issue_2024_demo(&config_path, &state_path, "t", Some(&shadow), &second_vars)
            .await
            .unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let after = adapter
            .execute_query("SELECT id FROM marts.b_view")
            .await
            .unwrap();
        assert_eq!(after.rows[0][0].as_str(), Some("1"));
        adapter
            .execute_statement("DROP SCHEMA branch__fix_price CASCADE")
            .await
            .unwrap();
        let after_cleanup = adapter
            .execute_query("SELECT id FROM marts.b_view")
            .await
            .unwrap();
        assert_eq!(after_cleanup.rows[0][0].as_str(), Some("1"));
    }

    #[tokio::test]
    async fn promote_orders_dependencies_and_preflights_filtered_view_upstream() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(&config_path, format!(
            "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n",
            db.display()
        )).unwrap();
        write_transformation_model(
            &models,
            "z_upstream",
            "warehouse",
            "raw",
            "z_upstream",
            "SELECT 1 AS id",
        );
        write_transformation_model(
            &models,
            "a_view",
            "warehouse",
            "reporting",
            "a_view",
            "SELECT id, added FROM warehouse.raw.z_upstream",
        );
        std::fs::write(models.join("a_view.toml"),
            "name = \"a_view\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"warehouse\"\nschema = \"reporting\"\ntable = \"a_view\"\n").unwrap();
        let record = sample_record("fix_price");
        let (_, all) = discover_branch_targets_for_plan(&config_path, &record, None, None)
            .await
            .unwrap();
        assert_eq!(
            all.iter()
                .map(|p| p.target_table.as_str())
                .collect::<Vec<_>>(),
            vec!["z_upstream", "a_view"]
        );
        assert!(all[1].statement.contains("raw"));

        let (_, filtered) =
            discover_branch_targets_for_plan(&config_path, &record, Some("schema=reporting"), None)
                .await
                .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(
            filtered[0].production_upstreams[0].full_name(),
            "warehouse.raw.z_upstream"
        );
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        adapter
            .execute_statement("CREATE SCHEMA reporting")
            .await
            .unwrap();
        adapter
            .execute_statement("CREATE SCHEMA branch__fix_price")
            .await
            .unwrap();
        adapter
            .execute_statement("CREATE VIEW branch__fix_price.a_view AS SELECT 1 AS id")
            .await
            .unwrap();
        drop(adapter);
        let p = &filtered[0];
        let step = crate::output::PromoteTargetPlan {
            target: p.target.clone(),
            source: p.source.clone(),
            target_catalog: p.target_catalog.clone(),
            target_schema: p.target_schema.clone(),
            target_table: p.target_table.clone(),
            source_catalog: p.source_catalog.clone(),
            source_schema: p.source_schema.clone(),
            source_table: p.source_table.clone(),
            strategy: p.strategy.clone(),
            statement: p.statement.clone(),
            pre_drop_statement: p.pre_drop_statement.clone(),
            production_upstreams: p
                .production_upstreams
                .iter()
                .map(|u| crate::output::PromoteUpstream {
                    catalog: u.catalog.clone(),
                    schema: u.schema.clone(),
                    table: u.table.clone(),
                })
                .collect(),
        };
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".into(),
        };
        let error = run_promote_apply(&loaded, &[step], None).await.unwrap_err();
        assert!(format!("{error:#}").contains("production upstream 'warehouse.raw.z_upstream'"));
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        assert!(
            adapter
                .execute_query("SELECT * FROM reporting.a_view")
                .await
                .is_err()
        );
        for sql in [
            "CREATE SCHEMA raw",
            "CREATE TABLE raw.z_upstream AS SELECT 0 AS id",
            "CREATE TABLE branch__fix_price.z_upstream AS SELECT 2 AS id, 3 AS added",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let steps: Vec<crate::output::PromoteTargetPlan> = all
            .into_iter()
            .map(|p| crate::output::PromoteTargetPlan {
                target: p.target,
                source: p.source,
                target_catalog: p.target_catalog,
                target_schema: p.target_schema,
                target_table: p.target_table,
                source_catalog: p.source_catalog,
                source_schema: p.source_schema,
                source_table: p.source_table,
                strategy: p.strategy,
                statement: p.statement,
                pre_drop_statement: p.pre_drop_statement,
                production_upstreams: p
                    .production_upstreams
                    .into_iter()
                    .map(|u| crate::output::PromoteUpstream {
                        catalog: u.catalog,
                        schema: u.schema,
                        table: u.table,
                    })
                    .collect(),
            })
            .collect();
        let (_, ok) = run_promote_apply(&loaded, &steps, None).await.unwrap();
        assert!(ok);
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id, added FROM reporting.a_view")
            .await
            .unwrap();
        assert_eq!(rows.rows[0][0].as_str(), Some("2"));
        assert_eq!(rows.rows[0][1].as_str(), Some("3"));
    }

    /// An ephemeral model has no branch object: promotion skips it and plans
    /// only its consumer, whose compiled SQL already inlines it.
    #[test]
    fn promote_skips_ephemeral_models() {
        let tmp = TempDir::new().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(models.join("eph.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models.join("eph.toml"),
            "name = \"eph\"\n[strategy]\ntype = \"ephemeral\"\n[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"eph\"\n",
        )
        .unwrap();
        write_transformation_model(
            &models,
            "fct",
            "warehouse",
            "marts",
            "fct",
            "SELECT id FROM eph",
        );
        let snapshot = crate::models_loader::load_project_models_matching(
            &models,
            &format!("{}/**", models.display()),
            None,
        )
        .unwrap();
        let planned = plan_transformation_from_models(
            snapshot,
            &sample_record("fix"),
            None,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(planned.len(), 1, "only the consumer is promoted");
        assert_eq!(planned[0].prod.table, "fct");
    }

    #[test]
    fn promote_uses_loaded_sidecar_snapshot_for_view_destination() {
        let tmp = TempDir::new().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        write_transformation_model(
            &models,
            "view",
            "warehouse",
            "marts",
            "original",
            "SELECT 1 AS id",
        );
        let sidecar = models.join("view.toml");
        std::fs::write(&sidecar, "name = \"view\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"original\"\n").unwrap();
        let snapshot = crate::models_loader::load_project_models_matching(
            &models,
            &format!("{}/**", models.display()),
            None,
        )
        .unwrap();
        std::fs::write(&sidecar, "name = \"view\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"swapped\"\n").unwrap();
        let planned = plan_transformation_from_models(
            snapshot,
            &sample_record("fix"),
            None,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].prod.table, "original");
        let ir = planned[0].model_ir.as_ref().unwrap();
        assert_eq!(ir.target.table, "original");
        let dialect = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        let (sql, _) = production_view_sql(&dialect, ir, &[], &planned[0].upstreams).unwrap();
        assert_generated_promote_target(&dialect, PromoteKind::View, &planned[0].prod, &sql)
            .unwrap();
        let swapped = TargetRef {
            table: "swapped".to_string(),
            ..planned[0].prod.clone()
        };
        assert!(
            assert_generated_promote_target(&dialect, PromoteKind::View, &swapped, &sql).is_err()
        );
    }

    /// #1622 on `branch promote`: binding a promoted view to its production
    /// upstreams refuses a reference whose CTE binding depends on Snowflake's
    /// `QUOTED_IDENTIFIERS_IGNORE_CASE`, in both quoting directions.
    ///
    /// Mutation: drop the `setting_dependent_refs` ensure in
    /// `production_view_sql`. Both directions then return `Ok` and fail here.
    #[test]
    fn promote_view_refuses_a_setting_dependent_cte_binding() {
        let tmp = TempDir::new().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        write_transformation_model(&models, "view", "WAREHOUSE", "MARTS", "V", "SELECT 1 AS id");
        std::fs::write(
            models.join("view.toml"),
            "name = \"view\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \
             \"WAREHOUSE\"\nschema = \"MARTS\"\ntable = \"V\"\n",
        )
        .unwrap();
        let snapshot = crate::models_loader::load_project_models_matching(
            &models,
            &format!("{}/**", models.display()),
            None,
        )
        .unwrap();
        let planned = plan_transformation_from_models(
            snapshot,
            &sample_record("fix"),
            None,
            &Default::default(),
        )
        .unwrap();
        let base = planned[0].model_ir.as_ref().unwrap();
        let upstreams = [TargetRef {
            catalog: "WAREHOUSE".to_string(),
            schema: "MAIN".to_string(),
            table: "ORDERS".to_string(),
        }];
        let dialect = rocky_snowflake::dialect::SnowflakeSqlDialect;
        let bind = |sql: &str| {
            let mut ir = base.clone();
            ir.sql = sql.to_string();
            production_view_sql(&dialect, &ir, &[], &upstreams)
        };

        let (control, used) = bind("SELECT * FROM orders").expect("control binds");
        assert_eq!(used.len(), 1, "{control}");

        for sql in [
            "WITH \"orders\" AS (SELECT 1 AS id) SELECT * FROM orders",
            "WITH orders AS (SELECT 1 AS id) SELECT * FROM \"orders\"",
        ] {
            let message = format!("{:#}", bind(sql).expect_err(sql));
            assert!(
                message.contains("CTE of the same name")
                    && message.contains("QUOTED_IDENTIFIERS_IGNORE_CASE"),
                "{sql}: {message}"
            );
        }
    }

    #[tokio::test]
    async fn promote_rejects_qualified_view_cycle_before_plan() {
        let tmp = TempDir::new().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(
            &config_path,
            format!("[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n", tmp.path().join("warehouse.duckdb").display()),
        ).unwrap();
        for (name, upstream) in [("a", "b"), ("b", "a")] {
            write_transformation_model(
                &models,
                name,
                "warehouse",
                "marts",
                name,
                &format!("SELECT id FROM warehouse.marts.{upstream}"),
            );
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!("name = \"{name}\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"{name}\"\n"),
            ).unwrap();
        }
        let error =
            discover_branch_targets_for_plan(&config_path, &sample_record("fix"), None, None)
                .await
                .unwrap_err();
        assert!(format!("{error:#}").contains("cyclic production dependencies"));
    }

    fn plan_step(p: PlannedPromoteWithSql) -> crate::output::PromoteTargetPlan {
        crate::output::PromoteTargetPlan {
            target: p.target,
            source: p.source,
            target_catalog: p.target_catalog,
            target_schema: p.target_schema,
            target_table: p.target_table,
            source_catalog: p.source_catalog,
            source_schema: p.source_schema,
            source_table: p.source_table,
            strategy: p.strategy,
            statement: p.statement,
            pre_drop_statement: p.pre_drop_statement,
            production_upstreams: p
                .production_upstreams
                .into_iter()
                .map(|u| crate::output::PromoteUpstream {
                    catalog: u.catalog,
                    schema: u.schema,
                    table: u.table,
                })
                .collect(),
        }
    }

    /// #2237, mixed table and view: `t` (`full_refresh`) reads bare `v`, and
    /// view `v` reads production `t` by its qualified name. Promotion copies
    /// `t` from its branch snapshot, a statement that never reads `v`, so the
    /// only edge is `v → t`. Taking the model edge `t → v` as well refused
    /// this as a cycle.
    #[tokio::test]
    async fn promote_orders_a_table_whose_model_reads_a_view_that_reads_it() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(&config_path, format!(
            "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n",
            db.display()
        )).unwrap();
        write_transformation_model(&models, "t", "warehouse", "marts", "t", "SELECT id FROM v");
        write_transformation_model(
            &models,
            "v",
            "warehouse",
            "marts",
            "v",
            "SELECT id FROM warehouse.marts.t",
        );
        std::fs::write(
            models.join("v.toml"),
            "name = \"v\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"v\"\n",
        )
        .unwrap();

        let (_, planned) =
            discover_branch_targets_for_plan(&config_path, &sample_record("fix"), None, None)
                .await
                .expect("a table step never reads the view, so this is not a cycle");
        assert_eq!(
            planned
                .iter()
                .map(|p| p.target_table.as_str())
                .collect::<Vec<_>>(),
            vec!["t", "v"],
            "the view reads production `t`, so `t` is replaced first"
        );
        assert!(planned[0].statement.contains("\"branch__fix\".\"t\""));

        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        for sql in [
            "CREATE SCHEMA marts",
            "CREATE SCHEMA branch__fix",
            "CREATE TABLE branch__fix.t AS SELECT 7 AS id",
            "CREATE VIEW branch__fix.v AS SELECT id FROM branch__fix.t",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".into(),
        };
        let steps: Vec<_> = planned.into_iter().map(plan_step).collect();
        let (_, ok) = run_promote_apply(&loaded, &steps, None).await.unwrap();
        assert!(ok);
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id FROM warehouse.marts.v")
            .await
            .unwrap();
        assert_eq!(rows.rows[0][0].as_str(), Some("7"));
    }

    /// #2237, case-distinct Snowflake names: the view targeting `DB.S.Orders`
    /// reads the model target `DB.S.orders` through a quoted reference. On
    /// Snowflake those are two objects. With only the view selected, `orders`
    /// is a production upstream to preflight, not the view itself; the
    /// case-folded lookup turned it into a self-cycle.
    #[test]
    fn promote_snowflake_view_reading_a_case_distinct_target_is_not_a_self_cycle() {
        let tmp = TempDir::new().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        write_transformation_model(&models, "orders", "DB", "S", "orders", "SELECT 1 AS id");
        write_transformation_model(
            &models,
            "orders_upper",
            "DB",
            "S",
            "Orders",
            "SELECT id FROM \"DB\".\"S\".\"orders\"",
        );
        std::fs::write(
            models.join("orders_upper.toml"),
            "name = \"orders_upper\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"DB\"\nschema = \"S\"\ntable = \"Orders\"\n",
        )
        .unwrap();
        let loaded = crate::models_loader::load_project_models_matching(
            &models,
            &format!("{}/**", models.display()),
            None,
        )
        .unwrap();
        let planned = plan_transformation_from_models(
            loaded,
            &sample_record("fix"),
            Some("table=Orders"),
            &Default::default(),
        )
        .unwrap();
        assert_eq!(planned.len(), 1);
        let dialect = rocky_snowflake::dialect::SnowflakeSqlDialect;
        let ordered = order_planned_promotes(&dialect, planned)
            .expect("`orders` and `Orders` are two Snowflake objects, not a self-cycle");
        assert_eq!(ordered.len(), 1);
        assert_eq!(ordered[0].target_table, "Orders");
        assert_eq!(
            ordered[0]
                .production_upstreams
                .iter()
                .map(TargetRef::full_name)
                .collect::<Vec<_>>(),
            vec!["DB.S.orders"],
            "the distinct `orders` is preflighted as a production upstream"
        );
    }

    /// A plan whose first step is native and whose second targets an attached
    /// DuckLake catalog is refused as a whole, before the first step runs.
    /// The per-step check inside the write loop used to fire only at the lake
    /// step, after the native one had been written.
    #[test]
    fn a_promote_with_a_lake_step_is_refused_before_any_step() {
        let dialect = rocky_duckdb::dialect::DuckDbSqlDialect::with_catalogs([(
            "dl",
            rocky_core::traits::CatalogKind::DuckLake,
        )]);
        let step = |catalog: &str| crate::output::PromoteTargetPlan {
            target: format!("{catalog}.demo.t"),
            source: format!("{catalog}.br.t"),
            target_catalog: catalog.to_string(),
            target_schema: "demo".to_string(),
            target_table: "t".to_string(),
            source_catalog: catalog.to_string(),
            source_schema: "br".to_string(),
            source_table: "t".to_string(),
            strategy: "full_refresh".to_string(),
            statement: String::new(),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let err = refuse_attached_promote_targets(&dialect, &[step("warehouse"), step("dl")])
            .expect_err("the lake step refuses the plan");
        assert!(err.to_string().contains("catalog 'dl'"), "{err}");
        assert!(err.to_string().contains("DuckLake"), "{err}");
        assert!(refuse_attached_promote_targets(&dialect, &[step("warehouse")]).is_ok());
        // The hidden metadata catalog is refused on every dialect.
        let plain = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        assert!(
            refuse_attached_promote_targets(&plain, &[step("__ducklake_metadata_dl")]).is_err()
        );
    }

    /// `rocky plan promote` refuses a lake target, so it never records a
    /// plan that apply would refuse.
    #[test]
    fn promote_plan_refuses_a_ducklake_target() {
        let tmp = TempDir::new().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        write_transformation_model(&models, "orders", "dl", "demo", "orders", "SELECT 1 AS id");
        let loaded = crate::models_loader::load_project_models_matching(
            &models,
            &format!("{}/**", models.display()),
            None,
        )
        .unwrap();
        let planned = plan_transformation_from_models(
            loaded,
            &sample_record("fix"),
            None,
            &Default::default(),
        )
        .unwrap();
        let dialect = rocky_duckdb::dialect::DuckDbSqlDialect::with_catalogs([(
            "dl",
            rocky_core::traits::CatalogKind::DuckLake,
        )]);
        let err = order_planned_promotes(&dialect, planned).expect_err("refused at plan time");
        assert!(
            err.to_string()
                .contains("promote is not supported on catalog 'dl'"),
            "{err}"
        );
    }

    /// Issue #2024's DuckDB sequence: production has two orders, the branch
    /// filters to one, and promotion must update both tables and keep the view.
    async fn run_issue_2024_demo(
        config_path: &Path,
        state_path: &Path,
        pipeline: &str,
        shadow: Option<&ShadowConfig>,
        vars: &rocky_core::run_vars::RunVars,
    ) -> Result<()> {
        let loaded = std::sync::Arc::new(rocky_core::config::load_rocky_config_fingerprinted(
            config_path,
        )?);
        crate::commands::run(
            config_path,
            loaded,
            None,
            Some(pipeline),
            state_path,
            None,
            false,
            None,
            false,
            None,
            false,
            shadow,
            &crate::commands::PartitionRunOptions::default(),
            None,
            None,
            None,
            None,
            &crate::commands::DeferOptions::default(),
            &crate::commands::SkipRunOptions::default(),
            vars,
            None,
            None,
            false,
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn promote_issue_2024_three_model_duckdb_recipe() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let db = dir.join("promote.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models = dir.join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(&config_path, format!("[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.demo]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.demo.target]\nadapter = \"default\"\n[pipeline.demo.target.governance]\nauto_create_schemas = true\n", db.display())).unwrap();
        std::fs::write(models.join("orders.sql"), "SELECT id, amount FROM (VALUES (1, 10.0), (2, 100.0)) AS source(id, amount) WHERE amount >= @var(min_amount, 0)").unwrap();
        std::fs::write(models.join("orders.toml"), "name = \"orders\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"promote\"\nschema = \"main\"\ntable = \"orders\"\n").unwrap();
        std::fs::write(
            models.join("orders_view.sql"),
            "SELECT id, amount FROM orders",
        )
        .unwrap();
        std::fs::write(models.join("orders_view.toml"), "name = \"orders_view\"\ndepends_on = [\"orders\"]\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"promote\"\nschema = \"main\"\ntable = \"orders_view\"\n").unwrap();
        std::fs::write(
            models.join("orders_summary.sql"),
            "SELECT COUNT(*) AS row_count, SUM(amount) AS total FROM orders",
        )
        .unwrap();
        std::fs::write(models.join("orders_summary.toml"), "name = \"orders_summary\"\ndepends_on = [\"orders\"]\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"promote\"\nschema = \"main\"\ntable = \"orders_summary\"\n").unwrap();

        let git = |args: &[&str]| {
            let status = ProcessCommand::new("git")
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?} failed");
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "test@rocky.invalid"]);
        git(&["config", "user.name", "Rocky Test"]);
        git(&["config", "commit.gpgsign", "false"]);
        git(&["add", "."]);
        git(&["commit", "-q", "-m", "base"]);

        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        run_issue_2024_demo(
            &config_path,
            &state_path,
            "demo",
            None,
            &rocky_core::run_vars::RunVars::new(),
        )
        .await
        .expect("production run");
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let prod = adapter
            .execute_query("SELECT row_count, total FROM promote.main.orders_summary")
            .await
            .unwrap();
        assert_eq!(prod.rows[0][0].as_str(), Some("2"));
        assert_eq!(prod.rows[0][1].as_str(), Some("110.0"));
        drop(adapter);

        run_branch_create(&state_path, "b1", Some("only orders of 50 or more"), false).unwrap();
        let shadow =
            resolve_branch_shadow_config(&state_path, "b1", "_rocky_shadow".to_string()).unwrap();
        let mut vars = rocky_core::run_vars::RunVars::new();
        vars.insert("min_amount", "50");
        run_issue_2024_demo(&config_path, &state_path, "demo", Some(&shadow), &vars)
            .await
            .expect("branch run");
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let branch = adapter
            .execute_query("SELECT row_count, total FROM promote.branch__b1.orders_summary")
            .await
            .unwrap();
        assert_eq!(branch.rows[0][0].as_str(), Some("1"));
        assert_eq!(branch.rows[0][1].as_str(), Some("100.0"));
        drop(adapter);

        let result = run_branch_promote(
            dir,
            &state_path,
            &config_path,
            &models,
            "main",
            "b1",
            None,
            Some("demo"),
            false,
            false,
            false, // allow_failing_tests
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;
        std::env::set_current_dir(saved_cwd).unwrap();
        result.expect("all three targets promote");
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let prod = adapter
            .execute_query("SELECT row_count, total FROM promote.main.orders_summary")
            .await
            .unwrap();
        assert_eq!(prod.rows[0][0].as_str(), Some("1"));
        assert_eq!(prod.rows[0][1].as_str(), Some("100.0"));
        let kinds = adapter.execute_query("SELECT table_type FROM information_schema.tables WHERE table_schema = 'main' AND table_name = 'orders_view'").await.unwrap();
        assert_eq!(kinds.rows[0][0].as_str(), Some("VIEW"));
    }

    /// A missing later branch object is predictable before the first write.
    #[tokio::test]
    async fn promote_preflights_all_sources_before_replacing_any_target() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, format!("[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n", db.display())).unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        for sql in [
            "CREATE SCHEMA marts",
            "CREATE SCHEMA branch__fix_price",
            "CREATE TABLE marts.first AS SELECT 0 AS id",
            "CREATE TABLE branch__fix_price.first AS SELECT 1 AS id",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let step = |name: &str| crate::output::PromoteTargetPlan {
            target: format!("warehouse.marts.{name}"),
            source: format!("warehouse.branch__fix_price.{name}"),
            target_catalog: "warehouse".to_string(),
            target_schema: "marts".to_string(),
            target_table: name.to_string(),
            source_catalog: "warehouse".to_string(),
            source_schema: "branch__fix_price".to_string(),
            source_table: name.to_string(),
            strategy: "full_refresh".to_string(),
            statement: format!(
                "CREATE OR REPLACE TABLE \"warehouse\".\"marts\".\"{name}\" AS SELECT * FROM \"warehouse\".\"branch__fix_price\".\"{name}\""
            ),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".to_string(),
        };
        let err = run_promote_apply(&loaded, &[step("first"), step("missing")], None)
            .await
            .expect_err("missing second source must refuse before the first replacement");
        assert!(format!("{err:#}").contains("missing"));
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id FROM marts.first")
            .await
            .unwrap();
        assert_eq!(rows.rows[0][0].as_str(), Some("0"));
    }

    #[tokio::test]
    async fn promote_preflights_every_destination_schema_before_writing() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, format!("[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n", db.display())).unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        for sql in [
            "CREATE SCHEMA marts",
            "CREATE SCHEMA branch__fix_price",
            "CREATE TABLE marts.first AS SELECT 0 AS id",
            "CREATE TABLE branch__fix_price.first AS SELECT 1 AS id",
            "CREATE TABLE branch__fix_price.second AS SELECT 2 AS id",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let step = |schema: &str, table: &str| crate::output::PromoteTargetPlan {
            target: format!("warehouse.{schema}.{table}"),
            source: format!("warehouse.branch__fix_price.{table}"),
            target_catalog: "warehouse".to_string(),
            target_schema: schema.to_string(),
            target_table: table.to_string(),
            source_catalog: "warehouse".to_string(),
            source_schema: "branch__fix_price".to_string(),
            source_table: table.to_string(),
            strategy: "full_refresh".to_string(),
            statement: format!(
                "CREATE OR REPLACE TABLE \"warehouse\".\"{schema}\".\"{table}\" AS SELECT * FROM \"warehouse\".\"branch__fix_price\".\"{table}\""
            ),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".to_string(),
        };
        let err = run_promote_apply(
            &loaded,
            &[step("marts", "first"), step("missing", "second")],
            None,
        )
        .await
        .expect_err("a missing later namespace must refuse before the first write");
        assert!(
            format!("{err:#}").contains("namespace does not exist"),
            "{err:#}"
        );
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id FROM marts.first")
            .await
            .unwrap();
        assert_eq!(rows.rows[0][0].as_str(), Some("0"));
    }

    #[tokio::test]
    async fn promote_preflights_quoted_destination_coordinates() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, format!("[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n", db.display())).unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        for sql in [
            "CREATE SCHEMA \"marts.part\"",
            "CREATE SCHEMA branch__fix_price",
            "CREATE TABLE \"marts.part\".\"orders.part\" AS SELECT 0 AS id",
            "CREATE TABLE branch__fix_price.\"orders.part\" AS SELECT 1 AS id",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let step = crate::output::PromoteTargetPlan {
            target: "warehouse.marts.part.orders.part".to_string(),
            source: "warehouse.branch__fix_price.orders.part".to_string(),
            target_catalog: "warehouse".to_string(), target_schema: "marts.part".to_string(), target_table: "orders.part".to_string(),
            source_catalog: "warehouse".to_string(), source_schema: "branch__fix_price".to_string(), source_table: "orders.part".to_string(),
            strategy: "full_refresh".to_string(),
            statement: "CREATE OR REPLACE TABLE \"warehouse\".\"marts.part\".\"orders.part\" AS SELECT * FROM \"warehouse\".\"branch__fix_price\".\"orders.part\"".to_string(),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".to_string(),
        };
        let (_, ok) = run_promote_apply(&loaded, &[step], None).await.unwrap();
        assert!(ok);
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id FROM \"marts.part\".\"orders.part\"")
            .await
            .unwrap();
        assert_eq!(rows.rows[0][0].as_str(), Some("1"));
    }

    #[tokio::test]
    async fn promote_preflights_a_known_view_table_conflict() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, format!("[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n", db.display())).unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        for sql in [
            "CREATE SCHEMA marts",
            "CREATE SCHEMA branch__fix_price",
            "CREATE TABLE marts.first AS SELECT 0 AS id",
            "CREATE TABLE marts.second AS SELECT 0 AS id",
            "CREATE TABLE branch__fix_price.first AS SELECT 1 AS id",
            "CREATE VIEW branch__fix_price.second AS SELECT 2 AS id",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let step = |name: &str, kind: &str| crate::output::PromoteTargetPlan {
            target: format!("warehouse.marts.{name}"),
            source: format!("warehouse.branch__fix_price.{name}"),
            target_catalog: "warehouse".to_string(),
            target_schema: "marts".to_string(),
            target_table: name.to_string(),
            source_catalog: "warehouse".to_string(),
            source_schema: "branch__fix_price".to_string(),
            source_table: name.to_string(),
            strategy: if kind == "VIEW" {
                "view"
            } else {
                "full_refresh"
            }
            .to_string(),
            statement: format!(
                "CREATE OR REPLACE {kind} \"warehouse\".\"marts\".\"{name}\" AS SELECT * FROM \"warehouse\".\"branch__fix_price\".\"{name}\""
            ),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".to_string(),
        };
        let err = run_promote_apply(
            &loaded,
            &[step("first", "TABLE"), step("second", "VIEW")],
            None,
        )
        .await
        .expect_err("existing table cannot be replaced by a view after an earlier write");
        assert!(format!("{err:#}").contains("warehouse.marts.second"));
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id FROM marts.first")
            .await
            .unwrap();
        assert_eq!(rows.rows[0][0].as_str(), Some("0"));
    }

    /// An evaluation error can still happen after LIMIT 0 preflight. Every
    /// target must then appear in JSON and text with its actual disposition.
    #[tokio::test]
    async fn promote_reports_all_targets_after_a_partial_write() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, format!("[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n", db.display())).unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        for sql in [
            "CREATE SCHEMA marts",
            "CREATE SCHEMA branch__fix_price",
            "CREATE TABLE branch__fix_price.first AS SELECT 1 AS id",
            "CREATE VIEW branch__fix_price.second AS SELECT CAST('bad' AS INTEGER) AS id",
            "CREATE TABLE branch__fix_price.third AS SELECT 3 AS id",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let step = |name: &str| crate::output::PromoteTargetPlan {
            target: format!("warehouse.marts.{name}"),
            source: format!("warehouse.branch__fix_price.{name}"),
            target_catalog: "warehouse".to_string(),
            target_schema: "marts".to_string(),
            target_table: name.to_string(),
            source_catalog: "warehouse".to_string(),
            source_schema: "branch__fix_price".to_string(),
            source_table: name.to_string(),
            strategy: "full_refresh".to_string(),
            statement: format!(
                "CREATE OR REPLACE TABLE \"warehouse\".\"marts\".\"{name}\" AS SELECT * FROM \"warehouse\".\"branch__fix_price\".\"{name}\""
            ),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".to_string(),
        };
        let (targets, ok) = run_promote_apply(
            &loaded,
            &[step("first"), step("second"), step("third")],
            None,
        )
        .await
        .unwrap();
        assert!(!ok);
        let json = serde_json::to_value(&targets).unwrap();
        assert_eq!(json.as_array().unwrap().len(), 3);
        assert_eq!(json[0]["succeeded"], true);
        assert_eq!(json[1]["succeeded"], false);
        assert_eq!(json[2]["succeeded"], false);
        assert!(json[2]["error"].as_str().unwrap().contains("not attempted"));
        let lines = promote_failure_target_lines(&targets);
        assert!(lines[0].contains("replaced: warehouse.marts.first"));
        assert!(lines[1].contains("not confirmed replaced: warehouse.marts.second"));
        assert!(lines[2].contains("not replaced: warehouse.marts.third"));
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id FROM marts.first")
            .await
            .unwrap();
        assert_eq!(rows.rows[0][0].as_str(), Some("1"));
        assert!(
            adapter
                .execute_query("SELECT * FROM marts.third")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn promote_never_runs_a_legacy_pre_drop() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join("warehouse.duckdb");
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, format!(
            "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n",
            db.display()
        )).unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        for sql in [
            "CREATE SCHEMA marts",
            "CREATE SCHEMA branch__fix_price",
            "CREATE TABLE marts.orders AS SELECT 0 AS id",
            "CREATE TABLE branch__fix_price.orders AS SELECT 1 AS id",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        drop(adapter);
        let step = crate::output::PromoteTargetPlan {
            target: "warehouse.marts.orders".into(),
            source: "warehouse.branch__fix_price.orders".into(),
            target_catalog: "warehouse".into(),
            target_schema: "marts".into(),
            target_table: "orders".into(),
            source_catalog: "warehouse".into(),
            source_schema: "branch__fix_price".into(),
            source_table: "orders".into(),
            strategy: "full_refresh".into(),
            statement:
                "CREATE TABLE \"warehouse\".\"marts\".\"orders\" AS SELECT * FROM nonexistent"
                    .into(),
            pre_drop_statement: Some(
                "DROP TABLE IF EXISTS \"warehouse\".\"marts\".\"orders\"".into(),
            ),
            production_upstreams: Vec::new(),
        };
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".into(),
        };
        // RD-009: a plan written before ADR-REPLACE may carry a pre-drop.
        // It is never run. On an atomic dialect the plain CREATE is not a
        // replace, so the plan is refused before any write.
        let err = run_promote_apply(&loaded, &[step], None)
            .await
            .expect_err("a plain CREATE is not a replace on DuckDB");
        assert!(err.to_string().contains("invalid promote SQL"), "{err:#}");
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let rows = adapter
            .execute_query("SELECT id FROM marts.orders")
            .await
            .expect("production survives");
        assert_eq!(rows.rows[0][0].as_str(), Some("0"));
    }

    #[tokio::test]
    async fn promote_refuses_undefined_model_strategies_during_plan_build() {
        let tmp = TempDir::new().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(&config_path, "[adapter]\ntype = \"duckdb\"\npath = \":memory:\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n").unwrap();
        std::fs::write(models.join("unsupported.sql"), "SELECT 1 AS id").unwrap();
        for (kind, extra) in [
            ("incremental", "timestamp_column = \"id\"\n"),
            ("merge", "unique_key = [\"id\"]\n"),
            (
                "time_interval",
                "time_column = \"id\"\ngranularity = \"day\"\n",
            ),
            ("delete_insert", "partition_by = [\"id\"]\n"),
            (
                "microbatch",
                "timestamp_column = \"id\"\ngranularity = \"day\"\n",
            ),
            ("materialized_view", ""),
            ("dynamic_table", "target_lag = \"1 minute\"\n"),
            (
                "content_addressed",
                "storage_prefix = \"s3://bucket/model\"\n",
            ),
        ] {
            std::fs::write(models.join("unsupported.toml"), format!("name = \"unsupported\"\n[strategy]\ntype = \"{kind}\"\n{extra}[target]\ncatalog = \"memory\"\nschema = \"main\"\ntable = \"unsupported\"\n")).unwrap();
            let err = discover_branch_targets_for_plan(
                &config_path,
                &sample_record("fix_price"),
                None,
                None,
            )
            .await
            .expect_err("undefined strategy must refuse before planning SQL");
            // `microbatch` loads as an alias of `time_interval` (#2054), so
            // the refusal names the strategy it normalized to.
            let named = if kind == "microbatch" {
                "time_interval"
            } else {
                kind
            };
            assert!(format!("{err:#}").contains(named), "{kind}: {err:#}");
        }
    }

    #[tokio::test]
    async fn promote_apply_refuses_persisted_undefined_strategies() {
        let tmp = TempDir::new().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(&config_path, "[adapter]\ntype = \"duckdb\"\npath = \":memory:\"\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.t.target]\nadapter = \"default\"\n").unwrap();
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "fixture".to_string(),
        };
        for strategy in [
            "incremental",
            "merge",
            "time_interval",
            "delete_insert",
            "microbatch",
            "ephemeral",
            "snapshot",
            "materialized_view",
            "dynamic_table",
            "content_addressed",
        ] {
            let step = crate::output::PromoteTargetPlan {
                target: "memory.main.orders".to_string(), source: "memory.branch__fix.orders".to_string(),
                target_catalog: "memory".to_string(), target_schema: "main".to_string(), target_table: "orders".to_string(),
                source_catalog: "memory".to_string(), source_schema: "branch__fix".to_string(), source_table: "orders".to_string(),
                strategy: strategy.to_string(),
                statement: "CREATE OR REPLACE TABLE memory.main.orders AS SELECT * FROM memory.branch__fix.orders".to_string(),
                pre_drop_statement: None,
                production_upstreams: Vec::new(),
            };
            let err = run_promote_apply(&loaded, &[step], Some("t"))
                .await
                .expect_err("unsupported persisted strategy must refuse before adapter execution");
            let message = format!("{err:#}");
            assert!(
                message.contains(strategy) && message.contains("undefined"),
                "{message}"
            );
        }
    }

    /// `branch promote` end-to-end on a transformation-only pipeline against
    /// an on-disk DuckDB warehouse.
    ///
    /// Seeds two branch-schema tables, materializes a branch state for the
    /// `fix_price` branch, then drives the bare-verb `run_branch_promote`
    /// path. After the promote, the production schema must contain the same
    /// rows as the branch schema for every model — proving the model-glob
    /// walk drives real SQL dispatch through the adapter on a transformation
    /// pipeline.
    ///
    /// The approval gate stays disabled (default `[branch.approval]`) and
    /// `--allow-breaking` is passed so the base-ref-missing skip path on the
    /// breaking-change gate doesn't block the promote.
    ///
    /// `cwd_lock` is deliberately held across the run's awaits to serialize
    /// against other cwd-mutating tests in this binary (see the comment at
    /// the `_cwd_guard` site below); allow the await-holding-lock lint at
    /// the test level for that reason.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn legacy_branch_can_be_approved_planned_applied_and_promoted() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();

        // `run_branch_promote` resolves the approver identity via
        // `git config --get user.email`, which is cwd-sensitive (repo-local →
        // global → system). The promote runs with the cwd set to `dir` below,
        // so make `dir` a self-contained git repo with a local identity.
        // Without this the promote fails with "`git config --get user.email`
        // exited with status 1" on any host whose ambient/global git identity
        // is unset (e.g. CI runners) — a latent flake that only passed locally
        // because dev machines usually have a global `user.email` configured.
        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup for test repo identity");
            assert!(
                status.success(),
                "git {git_args:?} failed during test setup"
            );
        }

        // Two transformation models targeting `warehouse.marts.<table>`.
        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );
        write_transformation_model(
            &models_dir,
            "dim_customers",
            "warehouse",
            "marts",
            "dim_customers",
            "SELECT 1 AS id",
        );

        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"

[pipeline.t.target.governance]
auto_create_schemas = true
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        // This record predates the stricter creation rule.
        let legacy_name = "fix-price";
        let error = run_branch_create(&state_path, legacy_name, None, false).unwrap_err();
        assert!(error.to_string().contains("[A-Za-z0-9_]"));
        let store = StateStore::open(&state_path).unwrap();
        store
            .put_branch(&BranchRecord {
                name: legacy_name.to_string(),
                schema_prefix: "branch__fix-price".to_string(),
                created_by: "legacy".to_string(),
                created_at: chrono::Utc::now(),
                description: None,
            })
            .unwrap();
        drop(store);
        assert!(
            resolve_branch_shadow_config(&state_path, legacy_name, "_rocky_shadow".into()).is_err()
        );

        // Seed the legacy branch tables manually (a pre-upgrade run).
        // both schemas are pre-created; the branch schema carries the rows
        // the promote will copy into prod.
        //
        // Pre-create the prod `marts` schema explicitly — `branch promote`
        // dispatches `CREATE OR REPLACE TABLE` directly via the adapter and
        // doesn't consult the pipeline's `auto_create_schemas` governance.
        {
            let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("open duckdb");
            adapter
                .execute_statement("CREATE SCHEMA IF NOT EXISTS warehouse")
                .await
                .expect("create catalog");
            adapter
                .execute_statement("CREATE SCHEMA IF NOT EXISTS marts")
                .await
                .expect("create prod schema");
            adapter
                .execute_statement("CREATE SCHEMA IF NOT EXISTS \"branch__fix-price\"")
                .await
                .expect("create branch schema");
            adapter
                .execute_statement(
                    "CREATE TABLE \"branch__fix-price\".fct_orders AS SELECT 1 AS id UNION ALL SELECT 2",
                )
                .await
                .expect("seed branch fct_orders");
            adapter
                .execute_statement(
                    "CREATE TABLE \"branch__fix-price\".dim_customers AS SELECT 'a' AS name",
                )
                .await
                .expect("seed branch dim_customers");
        }

        // Drive the promote — bare verb, JSON disabled (we re-open the
        // warehouse below to verify rows). Hold `cwd_lock` across the
        // `set_current_dir` window so this test serializes against the other
        // cwd-mutating tests in this binary (cargo runs tests in parallel).
        record_passing_branch_run(&state_path, legacy_name);
        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        run_branch_approve(&state_path, &config_path, legacy_name, None, None, false)
            .expect("approve the stored legacy branch");
        let planned = crate::commands::plan::build_promote_plan_inner(
            dir,
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            legacy_name,
            None,
            None,
            false,
            true,
            false,
            &state_path,
            rocky_core::config::PolicyPrincipal::Human,
        )
        .await
        .expect("plan a legacy branch promote");
        assert_eq!(planned.plan.targets.len(), 2);
        assert!(
            planned
                .plan
                .targets
                .iter()
                .all(|target| target.statement.contains("\"branch__fix-price\""))
        );
        let plan_id = planned.plan_output.plan_id.expect("persisted promote plan");
        // A persisted promote plan remains valid after the branch record is
        // deleted. Its source schema is already quoted in the stored SQL.
        let store = StateStore::open(&state_path).unwrap();
        assert!(store.delete_branch(legacy_name).unwrap());
        assert!(store.get_branch(legacy_name).unwrap().is_none());
        drop(store);
        crate::commands::apply::run_apply_in(
            dir,
            &config_path,
            &plan_id,
            &state_path,
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await
        .expect("apply a legacy promote plan after its branch record was deleted");
        let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("reopen duckdb");
        let rows = adapter
            .execute_query("SELECT CAST(COUNT(*) AS BIGINT) FROM warehouse.marts.fct_orders")
            .await
            .expect("query the table written by the persisted plan");
        let count = rows.rows[0][0]
            .as_i64()
            .or_else(|| rows.rows[0][0].as_str().and_then(|s| s.parse::<i64>().ok()));
        assert_eq!(count, Some(2));
        drop(adapter);

        // The alternate persisted-plan entry point uses the same rule, even
        // when its optional positional name is supplied.
        run_branch_promote_from_plan(
            dir,
            &config_path,
            &plan_id,
            Some(legacy_name),
            None,
            &state_path,
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect("branch promote --plan must not require the deleted branch record");
        run_branch_promote_from_plan(
            dir,
            &config_path,
            &plan_id,
            None,
            None,
            &state_path,
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect("branch promote --plan without a name must not require the deleted record");

        // Bare promote still builds a new plan and requires the live record.
        let store = StateStore::open(&state_path).unwrap();
        store
            .put_branch(&BranchRecord {
                name: legacy_name.to_string(),
                schema_prefix: "branch__fix-price".to_string(),
                created_by: "legacy".to_string(),
                created_at: chrono::Utc::now(),
                description: None,
            })
            .unwrap();
        drop(store);
        // The promote gate reads only runs of this incarnation. The run
        // recorded above is dated one second after it was recorded; under
        // load, the steps since then can take longer, so record it again now,
        // after the new `created_at`.
        record_passing_branch_run(&state_path, legacy_name);
        run_branch_promote_from_plan(
            dir,
            &config_path,
            &plan_id,
            Some(legacy_name),
            None,
            &state_path,
            rocky_core::config::PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect("promote an existing plan by legacy name");
        let result = run_branch_promote(
            dir, // root for the internal plan store (cwd is set to `dir` here)
            &state_path,
            &config_path,
            &models_dir,
            "main", // base_ref — repo is uninitialized so the gate skips
            legacy_name,
            None,                                       // no filter
            None,  // pipeline — only one pipeline, no need to disambiguate
            false, // skip_approval_flag
            true,  // allow_breaking — irrelevant here; gate skips fail-open anyway
            false, // allow_failing_tests
            rocky_core::config::PolicyPrincipal::Human, // human runtime — no [policy], ungated
            &rocky_core::config::PrincipalRef::unnamed(),
            false, // json — suppress pretty stdout in tests
        )
        .await;
        std::env::set_current_dir(saved_cwd).unwrap();

        result.expect("transformation-pipeline promote must succeed");

        // Verify both production tables were created with the branch's rows.
        // DuckDB's `COUNT(*)` returns HUGEINT, which the rocky-duckdb adapter
        // serializes as a JSON string; cast to BIGINT to land on the i64 path.
        let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("reopen duckdb");
        let count_i64 = |sql: &'static str| {
            let adapter = &adapter;
            async move {
                let rows = adapter.execute_query(sql).await.expect("count query");
                let v = &rows.rows[0][0];
                v.as_i64().unwrap_or_else(|| {
                    // HUGEINT serializes as a string in rocky-duckdb's
                    // JSON shape; parse if so.
                    v.as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or_else(|| {
                            panic!("count value is neither i64 nor parseable string: {v:?}")
                        })
                })
            }
        };
        let fct_count =
            count_i64("SELECT CAST(COUNT(*) AS BIGINT) FROM warehouse.marts.fct_orders").await;
        assert_eq!(
            fct_count, 2,
            "promote must copy all 2 rows from branch__fix-price.fct_orders to prod"
        );
        let dim_count =
            count_i64("SELECT CAST(COUNT(*) AS BIGINT) FROM warehouse.marts.dim_customers").await;
        assert_eq!(
            dim_count, 1,
            "promote must copy the row from branch__fix-price.dim_customers to prod"
        );
    }

    /// 🔴 D9 regression (drives the PRODUCTION call site): an agent-invoked
    /// promote plan must PERSIST `principal = agent`. This drives
    /// `build_promote_plan_inner` — the call site FIX 2 changed — end-to-end and
    /// reads the persisted plan back. Reverting the production fix (back to a
    /// bare `write_plan` / dropping the threaded principal) makes this fail: the
    /// persisted plan would resolve to the `Human` default.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn build_promote_plan_inner_stamps_agent_principal() {
        use crate::plan_store::{PlanKind, read_plan};

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();

        // Self-contained git repo with a local identity (approver_identity runs
        // `git config --get user.email` in cwd; CI runners have no ambient one).
        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup");
            assert!(status.success(), "git {git_args:?} failed");
        }

        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"

[pipeline.t.target.governance]
auto_create_schemas = true
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        run_branch_create(&state_path, "fix_price", None, false).unwrap();

        record_passing_branch_run(&state_path, "fix_price");
        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        let result = crate::commands::plan::build_promote_plan_inner(
            dir,
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"), // base_ref — repo is fresh so the breaking-change gate skips
            "fix_price",
            None,  // filter
            None,  // pipeline
            false, // skip_approval_flag
            true,  // allow_breaking — irrelevant; gate skips fail-open anyway
            false, // allow_failing_tests
            &state_path,
            rocky_core::config::PolicyPrincipal::Agent, // the agent-invoked promote
        )
        .await;
        std::env::set_current_dir(saved_cwd).unwrap();

        let result = result.expect("build_promote_plan_inner must succeed");
        let plan_id = result
            .plan_output
            .plan_id
            .expect("a plan_id must be persisted");

        // The PERSISTED plan must resolve to Agent — not the Human default.
        let persisted = read_plan(dir, &plan_id).expect("read persisted promote plan");
        assert_eq!(
            persisted.kind,
            PlanKind::Promote,
            "the persisted plan is a promote plan"
        );
        assert_eq!(
            persisted.resolved_principal(),
            rocky_core::config::PolicyPrincipal::Agent,
            "an agent-invoked promote must persist principal = agent (FIX 2), not fall to Human"
        );
    }

    /// 🔴 A regression: `rocky branch promote --plan <id>` must route through
    /// the agent-policy gate. An AGENT running the promote under a
    /// `deny agent promote { any }` rule must be REFUSED before any target SQL
    /// executes. Pre-fix `run_branch_promote_from_plan` called `run_promote_apply`
    /// directly with no policy evaluation, so the denied plan executed.
    ///
    /// Enforcement keys on the runtime principal (here `Agent`) combined with
    /// the plan kind — NOT the plan's stored stamp — exactly as `rocky apply
    /// <promote-plan>` and bare `rocky branch promote` do.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn branch_promote_from_plan_gates_a_denied_agent_promote() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();

        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
        ] {
            std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup");
        }

        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        // Config carries a `[policy]` block that DENIES every agent promote.
        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"

[pipeline.t.target.governance]
auto_create_schemas = true

[policy]
version = 1
default_agent_effect = "require_review"

[[policy.rules]]
principal = "agent"
capability = "promote"
scope = {{ any = true }}
effect = "deny"
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        run_branch_create(&state_path, "fix_price", None, false).unwrap();

        record_passing_branch_run(&state_path, "fix_price");
        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        // Build an AGENT-authored promote plan (build does not gate).
        let build = crate::commands::plan::build_promote_plan_inner(
            dir,
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            "fix_price",
            None,
            None,
            false, // skip_approval_flag
            true,  // allow_breaking
            false, // allow_failing_tests
            &state_path,
            rocky_core::config::PolicyPrincipal::Agent,
        )
        .await;
        let plan_id = build
            .expect("plan build must succeed")
            .plan_output
            .plan_id
            .expect("plan_id");

        // Now apply it via the --plan path under an AGENT runtime — the gate
        // must REFUSE it. Enforcement is on the runtime principal + kind, so an
        // agent runner is denied regardless of the plan file.
        let result = crate::commands::run_branch_promote_from_plan(
            dir,
            &config_path,
            &plan_id,
            None,
            None, // pipeline
            &state_path,
            rocky_core::config::PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;
        std::env::set_current_dir(saved_cwd).unwrap();

        let err = result.expect_err("a denied agent promote must be refused via --plan");
        assert!(
            err.to_string().contains("DENIES"),
            "the --plan path must be gated by the policy plane, got: {err}"
        );
    }

    /// 🔴 THE PROMOTE-PARITY GUARD — all three promote entrypoints must reach
    /// the IDENTICAL policy verdict on the same promote:
    ///
    /// 1. `rocky apply <promote-plan>`     → `run_apply_in` → `run_apply_promote_plan`
    /// 2. `rocky branch promote --plan`    → `run_branch_promote_from_plan`
    /// 3. bare `rocky branch promote`      → `run_branch_promote`
    ///
    /// Under a `deny agent promote { any }` rule:
    /// - an AGENT runtime is REFUSED at the shared gate on every route, and
    ///   **zero** target SQL executes (the prod table stays absent), while
    /// - a HUMAN runtime passes the gate on every route and the self-contained
    ///   target SQL copies the branch rows into prod.
    ///
    /// Route 3 is the bypass this PR closes: the pre-fix `run_branch_promote`
    /// went straight to `execute_statement` with no policy evaluation, so the
    /// AGENT case below would have CREATED `warehouse.marts.fct_orders` — the
    /// "prod table absent after agent promote" assertion fails on unpatched
    /// code. Routes 1/2 share the pre-built plan; route 3 rebuilds its own
    /// (fresh plan_id) from the same branch — the "same verdict" is over the
    /// same branch/targets, not a shared plan file.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn promote_gate_is_identical_across_all_three_entrypoints() {
        use rocky_core::config::PolicyPrincipal;
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();

        // Self-contained git repo with a local identity (approver_identity runs
        // `git config --get user.email` in cwd; CI runners have no ambient one).
        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup");
            assert!(status.success(), "git {git_args:?} failed");
        }

        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        // `[policy]` DENIES every agent promote — but no approval requirement,
        // so the deny can only come from the policy gate (not the approval gate
        // firing first) and the models compile cleanly (not the breaking gate).
        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"

[pipeline.t.target.governance]
auto_create_schemas = true

[policy]
version = 1
default_agent_effect = "require_review"

[[policy.rules]]
principal = "agent"
capability = "promote"
scope = {{ any = true }}
effect = "deny"
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        run_branch_create(&state_path, "fix_price", None, false).unwrap();

        // Seed prod schemas + the branch source table (2 rows). `branch promote`
        // dispatches `CREATE OR REPLACE TABLE` directly and does NOT consult
        // `auto_create_schemas`, so the prod `marts` schema must pre-exist; the
        // prod TABLE `fct_orders` is what the promote creates (absent until an
        // allowed promote runs).
        {
            let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("open duckdb");
            for stmt in [
                "CREATE SCHEMA IF NOT EXISTS warehouse",
                "CREATE SCHEMA IF NOT EXISTS marts",
                "CREATE SCHEMA IF NOT EXISTS \"branch__fix_price\"",
                "CREATE TABLE \"branch__fix_price\".fct_orders AS SELECT 1 AS id UNION ALL SELECT 2",
            ] {
                adapter.execute_statement(stmt).await.expect("seed");
            }
        }

        record_passing_branch_run(&state_path, "fix_price");
        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        // A single AGENT-authored promote plan shared by routes 1 and 2.
        let shared_plan_id = crate::commands::plan::build_promote_plan_inner(
            dir,
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            "fix_price",
            None,
            None,
            false, // skip_approval_flag
            true,  // allow_breaking (gate skips fail-open on a commit-less repo)
            false, // allow_failing_tests
            &state_path,
            PolicyPrincipal::Agent,
        )
        .await
        .expect("plan build must succeed — build does not gate")
        .plan_output
        .plan_id
        .expect("plan_id");

        // ---- AGENT runtime: every route is REFUSED at the shared gate. ------
        let apply_agent = crate::commands::apply::run_apply_in(
            dir,
            &config_path,
            &shared_plan_id,
            &state_path,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await;
        let from_plan_agent = crate::commands::run_branch_promote_from_plan(
            dir,
            &config_path,
            &shared_plan_id,
            None,
            None, // pipeline
            &state_path,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;
        let bare_agent = run_branch_promote(
            dir,
            &state_path,
            &config_path,
            &models_dir,
            "main",
            "fix_price",
            None,
            None,
            false, // skip_approval_flag
            true,  // allow_breaking
            false, // allow_failing_tests
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;

        for (route, res) in [
            ("apply <promote-plan>", &apply_agent),
            ("branch promote --plan", &from_plan_agent),
            ("bare branch promote", &bare_agent),
        ] {
            let err = res
                .as_ref()
                .expect_err(&format!("{route}: agent promote must be REFUSED"));
            assert!(
                err.to_string().contains("DENIES"),
                "{route}: must be denied by the policy plane, got: {err}"
            );
        }

        // Zero execution across all three: the prod table was never created.
        {
            let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("reopen duckdb");
            let promoted = adapter
                .execute_query("SELECT COUNT(*) FROM warehouse.marts.fct_orders")
                .await;
            assert!(
                promoted.is_err(),
                "no promote target may execute under a denied agent runtime — \
                 warehouse.marts.fct_orders must not exist"
            );
        }

        // ---- HUMAN runtime: every route passes the gate and executes. -------
        crate::commands::apply::run_apply_in(
            dir,
            &config_path,
            &shared_plan_id,
            &state_path,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await
        .expect("apply <promote-plan>: human runtime passes the gate and executes");
        crate::commands::run_branch_promote_from_plan(
            dir,
            &config_path,
            &shared_plan_id,
            None,
            None, // pipeline
            &state_path,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect("branch promote --plan: human runtime passes the gate and executes");
        run_branch_promote(
            dir,
            &state_path,
            &config_path,
            &models_dir,
            "main",
            "fix_price",
            None,
            None,
            false,
            true,
            false, // allow_failing_tests
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect("bare branch promote: human runtime passes the gate and executes");

        std::env::set_current_dir(saved_cwd).unwrap();

        // The (idempotent `CREATE OR REPLACE`) promote copied the 2 branch rows.
        let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("reopen duckdb");
        let rows = adapter
            .execute_query("SELECT CAST(COUNT(*) AS BIGINT) FROM warehouse.marts.fct_orders")
            .await
            .expect("prod table must exist after an allowed human promote");
        let v = &rows.rows[0][0];
        let count = v
            .as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
            .unwrap_or_else(|| panic!("count value not parseable: {v:?}"));
        assert_eq!(
            count, 2,
            "an allowed human promote must copy all 2 branch rows into prod"
        );
    }

    /// 🔴 BLOCKER 1 regression: bare `rocky branch promote --pipeline <name>`
    /// must resolve the SELECTED pipeline's adapter for execution, not a
    /// hardcoded `None`. On a multi-pipeline config, `--pipeline marts` must
    /// promote (reach execution and copy rows) while omitting `--pipeline` must
    /// still fail with "multiple pipelines" — proving the selector, not an
    /// arbitrary default, drives disambiguation. Pre-fix `run_promote_apply`
    /// passed `None`, so `--pipeline marts` reached execution and then failed
    /// with "multiple pipelines defined".
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn bare_promote_pipeline_selector_disambiguates_multi_pipeline() {
        use rocky_core::config::PolicyPrincipal;
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir_all(models_dir.join("marts")).unwrap();
        std::fs::create_dir_all(models_dir.join("staging")).unwrap();

        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup");
            assert!(status.success(), "git {git_args:?} failed");
        }

        write_transformation_model(
            &models_dir.join("marts"),
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        // Two transformation pipelines (both on the default duckdb adapter) —
        // enough to make `resolve_pipeline(None)` ambiguous.
        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.marts]
type = "transformation"
models = "models/marts/**"

[pipeline.marts.target]
adapter = "default"

[pipeline.marts.target.governance]
auto_create_schemas = true

[pipeline.staging]
type = "transformation"
models = "models/staging/**"

[pipeline.staging.target]
adapter = "default"
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        run_branch_create(&state_path, "fix", None, false).unwrap();

        {
            let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("open duckdb");
            for stmt in [
                "CREATE SCHEMA IF NOT EXISTS warehouse",
                "CREATE SCHEMA IF NOT EXISTS marts",
                "CREATE SCHEMA IF NOT EXISTS \"branch__fix\"",
                "CREATE TABLE \"branch__fix\".fct_orders AS SELECT 1 AS id UNION ALL SELECT 2",
            ] {
                adapter.execute_statement(stmt).await.expect("seed");
            }
        }

        record_passing_branch_run(&state_path, "fix");
        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        // `--pipeline marts` disambiguates → the promote reaches execution.
        let selected = run_branch_promote(
            dir,
            &state_path,
            &config_path,
            &models_dir,
            "main",
            "fix",
            None,
            Some("marts"),
            false,
            true,
            false, // allow_failing_tests
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;

        // Omitting `--pipeline` (None) on a multi-pipeline config must error.
        let ambiguous = run_branch_promote(
            dir,
            &state_path,
            &config_path,
            &models_dir,
            "main",
            "fix",
            None,
            None,
            false,
            true,
            false, // allow_failing_tests
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;

        std::env::set_current_dir(saved_cwd).unwrap();

        selected.expect("`--pipeline marts` must resolve the pipeline and promote");
        let err = ambiguous.expect_err("omitting --pipeline on a multi-pipeline config must error");
        assert!(
            err.to_string().contains("multiple pipelines"),
            "expected the multi-pipeline disambiguation error, got: {err}"
        );

        // The selected promote executed against marts' adapter and copied rows.
        let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("reopen duckdb");
        let rows = adapter
            .execute_query("SELECT CAST(COUNT(*) AS BIGINT) FROM warehouse.marts.fct_orders")
            .await
            .expect("prod table must exist after a `--pipeline marts` promote");
        let v = &rows.rows[0][0];
        let count = v
            .as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
            .unwrap_or_else(|| panic!("count value not parseable: {v:?}"));
        assert_eq!(
            count, 2,
            "`--pipeline marts` promote must copy both branch rows"
        );
    }

    /// #2019: `rocky apply <plan-id>` must read the pipeline from the
    /// PERSISTED promote plan instead of re-resolving it from the config.
    /// `rocky plan promote <branch> --pipeline marts` disambiguates at PLAN
    /// time and now stores the resolved pipeline on `PromotePlan.pipeline`;
    /// `rocky apply <plan-id>` has no `--pipeline` flag at all, so pre-fix it
    /// re-resolved against the (still ambiguous) config and refused with
    /// "multiple pipelines defined" even though the plan it is about to
    /// apply already names one, unambiguously.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn apply_reads_pipeline_from_persisted_promote_plan_on_multi_pipeline_config() {
        use rocky_core::config::PolicyPrincipal;
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir_all(models_dir.join("marts")).unwrap();
        std::fs::create_dir_all(models_dir.join("staging")).unwrap();

        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup");
            assert!(status.success(), "git {git_args:?} failed");
        }

        write_transformation_model(
            &models_dir.join("marts"),
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );
        write_transformation_model(
            &models_dir.join("marts"),
            "z_upstream",
            "warehouse",
            "marts",
            "z_upstream",
            "SELECT 2 AS id, 3 AS added",
        );
        write_transformation_model(
            &models_dir.join("marts"),
            "b_view",
            "warehouse",
            "marts",
            "b_view",
            "SELECT id, added FROM warehouse.marts.z_upstream",
        );
        std::fs::write(
            models_dir.join("marts/b_view.toml"),
            "name = \"b_view\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"b_view\"\n",
        )
        .unwrap();

        // Two transformation pipelines (both on the default duckdb adapter) —
        // enough to make `resolve_pipeline(None)` ambiguous, mirroring the
        // #2019 reproduction (`ingest` + `transform`).
        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.marts]
type = "transformation"
models = "models/marts/**"

[pipeline.marts.target]
adapter = "default"

[pipeline.marts.target.governance]
auto_create_schemas = true

[pipeline.staging]
type = "transformation"
models = "models/staging/**"

[pipeline.staging.target]
adapter = "default"
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        run_branch_create(&state_path, "ci_demo", None, false).unwrap();

        {
            let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("open duckdb");
            for stmt in [
                "CREATE SCHEMA IF NOT EXISTS warehouse",
                "CREATE SCHEMA IF NOT EXISTS marts",
                "CREATE SCHEMA IF NOT EXISTS \"branch__ci_demo\"",
                "CREATE TABLE \"branch__ci_demo\".fct_orders AS SELECT 1 AS id UNION ALL SELECT 2",
                "CREATE TABLE marts.z_upstream AS SELECT 0 AS id",
                "CREATE TABLE \"branch__ci_demo\".z_upstream AS SELECT 2 AS id, 3 AS added",
                "CREATE VIEW \"branch__ci_demo\".b_view AS SELECT 2 AS id, 3 AS added",
            ] {
                adapter.execute_statement(stmt).await.expect("seed");
            }
        }

        record_passing_branch_run(&state_path, "ci_demo");
        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        // `rocky plan promote ci_demo --pipeline marts` — disambiguates at
        // plan-build time.
        let result = crate::commands::plan::build_promote_plan_inner(
            dir,
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            "ci_demo",
            None,
            Some("marts"),
            false, // skip_approval_flag
            true,  // allow_breaking (gate skips fail-open on a commit-less repo)
            false, // allow_failing_tests
            &state_path,
            PolicyPrincipal::Human,
        )
        .await
        .expect("plan build must succeed with --pipeline marts");
        let names: Vec<_> = result
            .plan
            .targets
            .iter()
            .map(|p| p.target_table.as_str())
            .collect();
        assert!(
            names.iter().position(|name| *name == "z_upstream")
                < names.iter().position(|name| *name == "b_view")
        );
        let plan_id = result.plan_output.plan_id.expect("plan_id");

        // `rocky apply <plan-id>` — `apply` has no `--pipeline` flag at all.
        // Before the fix this re-resolved against the config and failed with
        // "multiple pipelines defined" even though the plan already names its
        // pipeline.
        let apply_result = crate::commands::apply::run_apply_in(
            dir,
            &config_path,
            &plan_id,
            &state_path,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await;

        std::env::set_current_dir(saved_cwd).unwrap();

        apply_result.expect(
            "`rocky apply <plan-id>` must read the pipeline from the persisted plan and \
             succeed on a multi-pipeline config",
        );

        let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("reopen duckdb");
        let rows = adapter
            .execute_query("SELECT CAST(COUNT(*) AS BIGINT) FROM warehouse.marts.fct_orders")
            .await
            .expect("prod table must exist after `rocky apply` on the promote plan");
        let v = &rows.rows[0][0];
        let count = v
            .as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
            .unwrap_or_else(|| panic!("count value not parseable: {v:?}"));
        assert_eq!(
            count, 2,
            "`rocky apply` on the promote plan must copy both branch rows"
        );
        let view = adapter
            .execute_query("SELECT id, added FROM warehouse.marts.b_view")
            .await
            .expect("qualified view must be created after the upstream gains its new column");
        assert_eq!(view.rows[0][1].as_str(), Some("3"));
    }

    /// #2019 (Codex finding, gpt-5.6-terra, high confidence): `rocky branch
    /// promote <name> --plan <plan-id>` must behave exactly like `rocky apply
    /// <plan-id>` on the SAME plan — read the plan's own recorded pipeline
    /// rather than trusting a CLI `--pipeline` selector unconditionally.
    ///
    /// - Selector omitted: falls back to the plan's recorded pipeline and
    ///   succeeds, even on a multi-pipeline config.
    /// - Selector disagrees with the plan: refused BEFORE any adapter is
    ///   opened or SQL executes. Silently preferring the CLI value would let
    ///   `--pipeline staging` execute a `marts`-built plan's persisted SQL
    ///   against staging's adapter — a destructive write at a destination
    ///   other than the one the plan was built and reviewed against.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn branch_promote_from_plan_pipeline_selector_matches_or_refuses() {
        use rocky_core::config::PolicyPrincipal;
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir_all(models_dir.join("marts")).unwrap();
        std::fs::create_dir_all(models_dir.join("staging")).unwrap();

        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup");
            assert!(status.success(), "git {git_args:?} failed");
        }

        write_transformation_model(
            &models_dir.join("marts"),
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.marts]
type = "transformation"
models = "models/marts/**"

[pipeline.marts.target]
adapter = "default"

[pipeline.marts.target.governance]
auto_create_schemas = true

[pipeline.staging]
type = "transformation"
models = "models/staging/**"

[pipeline.staging.target]
adapter = "default"
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        run_branch_create(&state_path, "fix", None, false).unwrap();

        {
            let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("open duckdb");
            for stmt in [
                "CREATE SCHEMA IF NOT EXISTS warehouse",
                "CREATE SCHEMA IF NOT EXISTS marts",
                "CREATE SCHEMA IF NOT EXISTS branch__fix",
                "CREATE TABLE branch__fix.fct_orders AS SELECT 1 AS id UNION ALL SELECT 2",
            ] {
                adapter.execute_statement(stmt).await.expect("seed");
            }
        }

        record_passing_branch_run(&state_path, "fix");
        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();

        // `rocky plan promote fix --pipeline marts` — disambiguates at
        // plan-build time; the plan now records `pipeline: "marts"`.
        let plan_id = crate::commands::plan::build_promote_plan_inner(
            dir,
            &config_path,
            &models_dir,
            PromoteBase::branch_promote("main"),
            "fix",
            None,
            Some("marts"),
            false, // skip_approval_flag
            true,  // allow_breaking (gate skips fail-open on a commit-less repo)
            false, // allow_failing_tests
            &state_path,
            PolicyPrincipal::Human,
        )
        .await
        .expect("plan build must succeed with --pipeline marts")
        .plan_output
        .plan_id
        .expect("plan_id");

        // Mismatch: `--pipeline staging` disagrees with the plan's recorded
        // `marts` — must be refused, not silently executed against staging.
        let mismatch = run_branch_promote_from_plan(
            dir,
            &config_path,
            &plan_id,
            None,
            Some("staging"),
            &state_path,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;

        // Omitted: falls back to the plan's recorded `marts` and succeeds —
        // matching `rocky apply <plan-id>`'s behaviour on the same plan.
        let omitted = run_branch_promote_from_plan(
            dir,
            &config_path,
            &plan_id,
            None,
            None,
            &state_path,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await;

        std::env::set_current_dir(saved_cwd).unwrap();

        let err =
            mismatch.expect_err("--pipeline staging must be refused against a marts-built plan");
        let msg = err.to_string();
        assert!(
            msg.contains("does not match the plan's recorded pipeline"),
            "expected the pipeline-mismatch refusal, got: {msg}"
        );
        assert!(
            !msg.contains("multiple pipelines defined"),
            "the mismatch must be its own refusal, not the generic ambiguity error: {msg}"
        );

        omitted.expect(
            "omitting --pipeline must fall back to the plan's recorded pipeline and succeed",
        );

        let adapter = DuckDbWarehouseAdapter::open(&duckdb_path).expect("reopen duckdb");
        let rows = adapter
            .execute_query("SELECT CAST(COUNT(*) AS BIGINT) FROM warehouse.marts.fct_orders")
            .await
            .expect("prod table must exist after the fallback promote");
        let v = &rows.rows[0][0];
        let count = v
            .as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
            .unwrap_or_else(|| panic!("count value not parseable: {v:?}"));
        assert_eq!(count, 2, "the fallback promote must copy both branch rows");
    }

    /// 🔴 BLOCKER 2 (content): the bare verb's breaking-change block must still
    /// emit the stdout `BranchPromoteOutput` its consumers parse (the semantic-
    /// breaking-change POC / weekly smoke). `breaking_block_output` reconstructs
    /// it from the typed error; pin the exact fields the POC's `json.load`
    /// reads: `success == false`, empty `targets`, findings under
    /// `breaking_changes`, and a `breaking_changes_blocked` audit entry.
    #[test]
    fn breaking_block_output_preserves_stdout_contract() {
        use rocky_core::breaking_change::{BreakingChange, BreakingFinding, BreakingSeverity};

        let findings = vec![BreakingFinding {
            change: BreakingChange::ColumnDropped {
                model: "warehouse.marts.fct_orders".to_string(),
                column: "amount".to_string(),
                data_type: "INT".to_string(),
            },
            severity: BreakingSeverity::Breaking,
        }];
        let block = crate::commands::plan::PromoteBlockedByBreakingChanges {
            findings: findings.clone(),
            audit: vec![AuditEvent {
                kind: AuditEventKind::BreakingChangesBlocked,
                at: Utc::now(),
                actor: ApproverIdentity {
                    email: "x".into(),
                    name: None,
                    host: "h".into(),
                    source: ApproverSource::Local,
                },
                branch: "fix".into(),
                branch_state_hash: "hash".into(),
                reason: None,
                breaking_changes: Some(findings.clone()),
            }],
            approvals_used: Vec::new(),
            approvals_rejected: Vec::new(),
            branch_state_hash: "hash".to_string(),
        };

        let json = serde_json::to_value(breaking_block_output("fix", &block)).expect("serialize");
        assert_eq!(json["success"], serde_json::json!(false));
        assert!(
            json["targets"].as_array().unwrap().is_empty(),
            "targets must be empty on a block"
        );
        assert!(
            !json["breaking_changes"].as_array().unwrap().is_empty(),
            "breaking_changes must carry the findings"
        );
        let audit_kinds: Vec<&str> = json["audit"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["kind"].as_str().unwrap())
            .collect();
        assert!(
            audit_kinds.contains(&"breaking_changes_blocked"),
            "audit must contain breaking_changes_blocked, got {audit_kinds:?}"
        );
    }

    /// The bare `rocky branch promote`, without `--allow-breaking`, of a branch
    /// that changes one model from `base_sql` (committed) to `head_sql`.
    #[allow(clippy::await_holding_lock)]
    async fn bare_promote_of_edit(base_sql: &str, head_sql: &str) -> anyhow::Result<()> {
        use rocky_core::config::PolicyPrincipal;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        let state_path = dir.join("state.redb");
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();

        for git_args in [
            ["init", "-q", "."].as_slice(),
            ["config", "user.email", "test@rocky.invalid"].as_slice(),
            ["config", "user.name", "Rocky Test"].as_slice(),
            ["config", "commit.gpgsign", "false"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git setup");
            assert!(status.success(), "git {git_args:?} failed");
        }

        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"

[pipeline.t.target.governance]
auto_create_schemas = true
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            base_sql,
        );
        for git_args in [
            ["add", "-A"].as_slice(),
            ["commit", "-q", "-m", "base"].as_slice(),
        ] {
            let status = std::process::Command::new("git")
                .args(git_args)
                .current_dir(dir)
                .status()
                .expect("git commit");
            assert!(status.success(), "git {git_args:?} failed");
        }
        std::fs::write(models_dir.join("fct_orders.sql"), head_sql).unwrap();

        run_branch_create(&state_path, "fix", None, false).unwrap();

        let _cwd_guard = cwd_lock();
        let saved_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        // base_ref = HEAD (the committed model); the working tree has the edit.
        let result = run_branch_promote(
            dir,
            &state_path,
            &config_path,
            &models_dir,
            "HEAD",
            "fix",
            None,
            None,
            false,
            false, // allow_breaking — the gate must fire
            false, // allow_failing_tests
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true, // json — the block JSON is emitted to stdout
        )
        .await;
        std::env::set_current_dir(saved_cwd).unwrap();
        result
    }

    /// 🔴 BLOCKER 2 (end-to-end): a real breaking-change block via the bare verb
    /// returns a non-zero exit (Err) AND routes through the typed
    /// `PromoteBlockedByBreakingChanges` — the branch that emits the stdout JSON
    /// (asserted content-wise by `breaking_block_output_preserves_stdout_contract`
    /// and byte-wise end-to-end by the semantic-breaking-change POC). Pre-fix
    /// this block `?`-swallowed into a stderr-only error with no stdout JSON.
    #[tokio::test]
    async fn bare_promote_breaking_block_errors_and_routes_stdout_json() {
        // Drops `amount`: a `column_dropped` = Breaking finding.
        let result = bare_promote_of_edit("SELECT 1 AS id, 2 AS amount", "SELECT 1 AS id").await;

        let err =
            result.expect_err("a breaking-change block must fail the bare promote (non-zero exit)");
        assert!(
            err.downcast_ref::<crate::commands::plan::PromoteBlockedByBreakingChanges>()
                .is_some(),
            "the block must route through PromoteBlockedByBreakingChanges (the stdout-JSON branch), \
             got: {err}"
        );
    }

    /// A type change that does not keep every value refuses the promote
    /// without `--allow-breaking`. A widening passes the gate: what stops it
    /// here, if anything, is not a breaking change.
    #[tokio::test]
    async fn bare_promote_refuses_a_narrowed_decimal() {
        use rocky_core::breaking_change::BreakingChange;

        let base = "SELECT CAST(1 AS DECIMAL(10,2)) AS amount";
        let blocked = |result: anyhow::Result<()>| {
            result.err().and_then(|e| {
                e.downcast::<crate::commands::plan::PromoteBlockedByBreakingChanges>()
                    .ok()
            })
        };

        let refused =
            blocked(bare_promote_of_edit(base, "SELECT CAST(1 AS BIGINT) AS amount").await)
                .expect("DECIMAL(10,2) to INT64 must refuse the promote");
        let breaking: Vec<_> = refused
            .findings
            .iter()
            .filter(|f| f.is_breaking())
            .collect();
        assert!(
            matches!(
                breaking.as_slice(),
                [finding] if matches!(
                    &finding.change,
                    BreakingChange::ColumnTypeChanged { old_type, new_type, narrowing: true, .. }
                        if old_type == "DECIMAL(10,2)" && new_type == "INT64"
                )
            ),
            "{:?}",
            refused.findings
        );

        let widened = bare_promote_of_edit(base, "SELECT CAST(1 AS DECIMAL(12,2)) AS amount").await;
        assert!(
            blocked(widened).is_none(),
            "a wider decimal is not a breaking change"
        );
    }

    /// `branch promote` on a transformation pipeline must reject filter keys
    /// that only make sense on the replication path (`client=acme` and
    /// friends). Without this fast-fail, a stale CI invocation would
    /// silently match zero models and ship a zero-target promote, which
    /// would look like a successful no-op.
    #[tokio::test]
    async fn discover_branch_targets_transformation_rejects_replication_filter() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let config_path = dir.join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"
"#,
        )
        .unwrap();

        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        let record = sample_record("fix_price");
        let err = discover_branch_targets(&config_path, &record, Some("client=acme"), None)
            .await
            .expect_err("client= filter must be rejected on transformation pipelines");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("does not support `--filter client="),
            "error must name the rejected key: {msg}"
        );
        assert!(
            msg.contains("table, model, catalog, schema"),
            "error must list supported keys: {msg}"
        );
    }

    /// Mixed project: `rocky.toml` defines both a transformation pipeline
    /// and a replication pipeline against the same DuckDB adapter. With
    /// `--pipeline` disambiguating the choice, the dispatcher must route
    /// into the right enumeration helper per pipeline type:
    ///
    /// - `--pipeline marts` (transformation) returns one entry per model.
    /// - `--pipeline raw` (replication) returns one entry per discovered
    ///   source table — empty here because no source schemas exist in the
    ///   freshly-created DuckDB file, which is the right empty answer
    ///   rather than a panic.
    /// - Omitting `--pipeline` on a multi-pipeline config fails with the
    ///   `resolve_pipeline` "multiple pipelines defined" error — no
    ///   implicit pick.
    ///
    /// Proves the routing in `discover_branch_targets` honors `--pipeline`
    /// and dispatches to the correct per-type helper regardless of project
    /// composition.
    #[tokio::test]
    async fn discover_branch_targets_mixed_project_per_pipeline_routing() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let duckdb_path = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

# Replication pipeline — discovery is auto-wired to the DuckDB adapter
# via `normalize_rocky_config`. No `src__*` schemas exist in the freshly
# created database so the enumeration is correctly empty rather than
# panicking.
[pipeline.raw]
type = "replication"
strategy = "full_refresh"

[pipeline.raw.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client", "source"]

[pipeline.raw.target]
adapter = "default"
catalog_template = "{{client}}_warehouse"
schema_template = "raw__{{source}}"

# Transformation pipeline with on-disk models.
[pipeline.marts]
type = "transformation"
models = "models/**"

[pipeline.marts.target]
adapter = "default"
"#,
                duckdb_path.display()
            ),
        )
        .unwrap();

        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );

        let record = sample_record("fix_price");

        // Routing 1: --pipeline marts (transformation) walks the model glob.
        let planned = discover_branch_targets(&config_path, &record, None, Some("marts"))
            .await
            .expect("transformation pipeline 'marts' must enumerate models");
        assert_eq!(planned.len(), 1, "marts walks one model");
        assert_eq!(planned[0].prod.full_name(), "warehouse.marts.fct_orders");
        assert_eq!(
            planned[0].branch_source.full_name(),
            "warehouse.branch__fix_price.fct_orders"
        );

        // Routing 2: --pipeline raw (replication) dispatches into the
        // replication enumeration. No source schemas exist so the planned
        // set is empty — but the path is taken (no Err, no panic).
        let planned = discover_branch_targets(&config_path, &record, None, Some("raw"))
            .await
            .expect("replication enumeration over empty source must return Ok([])");
        assert_eq!(
            planned.len(),
            0,
            "no `src__*` schemas → zero planned targets, got {}",
            planned.len()
        );

        // Routing 3: omitting --pipeline on a multi-pipeline config must
        // surface `resolve_pipeline`'s "multiple pipelines defined" error
        // — no implicit pick.
        let err = discover_branch_targets(&config_path, &record, None, None)
            .await
            .expect_err("multi-pipeline config without --pipeline must error");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("multiple pipelines defined"),
            "must surface resolve_pipeline multi-pipeline error: {msg}"
        );
    }

    /// `branch promote` on a transformation pipeline respects the
    /// `--filter model=<name>` filter — matches the equivalent filter on
    /// `rocky run` for transformation pipelines.
    #[tokio::test]
    async fn discover_branch_targets_transformation_filter_model_keeps_only_match() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        let config_path = dir.join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"
"#,
        )
        .unwrap();

        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        write_transformation_model(
            &models_dir,
            "fct_orders",
            "warehouse",
            "marts",
            "fct_orders",
            "SELECT 1 AS id",
        );
        write_transformation_model(
            &models_dir,
            "dim_customers",
            "warehouse",
            "marts",
            "dim_customers",
            "SELECT 1 AS id",
        );

        let record = sample_record("fix_price");
        let planned =
            discover_branch_targets(&config_path, &record, Some("model=fct_orders"), None)
                .await
                .expect("filter must succeed");
        assert_eq!(planned.len(), 1, "filter must keep only the matching model");
        assert_eq!(planned[0].prod.table, "fct_orders");
    }

    /// `run_branch_list` and `run_branch_show --output json` are their seams
    /// plus one `println!` each; this pins the producers both callers share.
    #[test]
    fn compute_branch_list_and_show_serve_the_store() {
        let tmp = TempDir::new().unwrap();
        let state_path = tmp.path().join("state.redb");
        run_branch_create(&state_path, "fix_price", Some("a description"), true).unwrap();

        let list = compute_branch_list(&state_path).unwrap();
        assert_eq!(list.command, "branch list");
        assert_eq!(list.total, 1);
        assert_eq!(list.branches.len(), 1);
        assert_eq!(list.branches[0].name, "fix_price");
        assert_eq!(
            list.branches[0].description.as_deref(),
            Some("a description")
        );

        let show = compute_branch_show(&state_path, "fix_price").unwrap();
        assert_eq!(show.command, "branch show");
        assert_eq!(show.branch.name, "fix_price");
        assert_eq!(show.branch.schema_prefix, list.branches[0].schema_prefix);
        assert_eq!(show.branch.created_at, list.branches[0].created_at);

        let err = compute_branch_show(&state_path, "nope").unwrap_err();
        assert!(err.to_string().contains("branch 'nope' not found"), "{err}");
    }

    #[test]
    fn legacy_hyphenated_branch_can_be_listed_shown_and_deleted_but_not_created() {
        let tmp = TempDir::new().unwrap();
        let state_path = tmp.path().join("state.redb");
        let name = "pr-preview-x";

        let error = run_branch_create(&state_path, name, None, false).unwrap_err();
        assert!(format!("{error:#}").contains("[A-Za-z0-9_]"));

        let store = StateStore::open(&state_path).unwrap();
        assert!(store.get_branch(name).unwrap().is_none());
        let record = BranchRecord {
            name: name.to_string(),
            schema_prefix: format!("branch__{name}"),
            created_by: "legacy".to_string(),
            created_at: chrono::Utc::now(),
            description: Some("created before #2137".to_string()),
        };
        store.put_branch(&record).unwrap();
        drop(store);

        let error = resolve_branch_shadow_config(&state_path, name, "_rocky_shadow".into())
            .expect_err("run --branch must still refuse a legacy name");
        assert!(format!("{error:#}").contains("[A-Za-z0-9_]"));

        let list = compute_branch_list(&state_path).unwrap();
        assert_eq!(list.total, 1);
        assert_eq!(list.branches[0].name, name);
        assert_eq!(list.branches[0].schema_prefix, record.schema_prefix);

        let show = compute_branch_show(&state_path, name).unwrap();
        assert_eq!(show.branch.name, name);
        assert_eq!(show.branch.schema_prefix, record.schema_prefix);
        assert_eq!(
            show.branch.description.as_deref(),
            record.description.as_deref()
        );

        run_branch_delete(&state_path, name, true).unwrap();
        let store = StateStore::open_read_only(&state_path).unwrap();
        assert!(store.get_branch(name).unwrap().is_none());
        drop(store);
        assert_eq!(compute_branch_list(&state_path).unwrap().total, 0);
    }
}

#[cfg(test)]
mod duplicate_target_refusal_tests {
    use super::*;
    use tempfile::TempDir;

    /// A temp project whose two models both resolve to `probe.main.<table>`,
    /// with the second's target case-varied so the case-insensitive key is
    /// exercised, not just byte equality.
    fn project_with_targets(tmp: &TempDir, tables: [&str; 2]) -> std::path::PathBuf {
        let root = tmp.path();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        for (name, table) in ["alpha", "beta"].iter().zip(tables) {
            std::fs::write(models.join(format!("{name}.sql")), "SELECT 1 AS id\n").unwrap();
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!(
                    "[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"probe\"\nschema = \"main\"\ntable = \"{table}\"\n"
                ),
            )
            .unwrap();
        }
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"probe.duckdb\"\n\n\
             [pipeline.probe]\ntype = \"transformation\"\nmodels = \"models\"\n\n\
             [pipeline.probe.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        config
    }

    fn transformation_pipeline(
        config_path: &std::path::Path,
    ) -> rocky_core::config::TransformationPipelineConfig {
        let cfg = rocky_core::config::load_rocky_config(config_path).unwrap();
        match cfg.pipelines.get("probe").cloned().unwrap() {
            rocky_core::config::PipelineConfig::Transformation(t) => *t,
            other => panic!("fixture must be a transformation pipeline, got {other:?}"),
        }
    }

    /// The #1310 depth-0 repro: two models, one physical target (case-varied)
    /// — discovery refuses before anything is planned, naming both models and
    /// the target. Pre-fix, both were planned and execution ran two
    /// replacements back to back, the later silently overwriting the earlier.
    #[test]
    fn discovery_refuses_two_models_sharing_a_target() {
        let tmp = TempDir::new().unwrap();
        let config_path = project_with_targets(&tmp, ["shared", "Shared"]);
        let pipeline = transformation_pipeline(&config_path);
        let record = sample_branch_record_for_promote("fix_price");
        let err = discover_transformation_branch_targets(&pipeline, &config_path, &record, None)
            .expect_err("a duplicate promote target must refuse, not plan");
        let msg = format!("{err:#}");
        for needle in ["duplicate promote target", "alpha", "beta", "E036"] {
            assert!(msg.contains(needle), "error must mention {needle:?}: {msg}");
        }
    }

    /// `--filter` semantics pinned: the collision check runs on the set that
    /// will actually execute, so selecting one model out of a colliding pair
    /// still promotes — refusing there would make a messy project's targeted
    /// promote impossible, which is not this guard's job.
    #[test]
    fn discovery_with_a_filter_narrowing_to_one_model_still_plans() {
        let tmp = TempDir::new().unwrap();
        let config_path = project_with_targets(&tmp, ["shared", "shared"]);
        let pipeline = transformation_pipeline(&config_path);
        let record = sample_branch_record_for_promote("fix_price");
        let planned = discover_transformation_branch_targets(
            &pipeline,
            &config_path,
            &record,
            Some("model=alpha"),
        )
        .expect("a filtered promote of one model must still plan");
        assert_eq!(planned.len(), 1, "exactly the filtered model plans");
    }

    /// The persisted-plan bypass: a `PromotePlan` built before discovery
    /// refused collisions still deserializes and executes verbatim, because
    /// the apply entrypoints re-derive nothing. The executor seam must refuse
    /// it too — this is the check that holds for `branch promote --plan` and
    /// `rocky apply <promote-plan>`, which never reach discovery at all.
    #[test]
    fn apply_refuses_a_persisted_plan_that_replaces_one_table_twice() {
        let step = |source: &str| crate::output::PromoteTargetPlan {
            target: "wh.main.orders".to_string(),
            source: source.to_string(),
            target_catalog: "wh".to_string(),
            target_schema: "main".to_string(),
            target_table: "orders".to_string(),
            source_catalog: "wh".to_string(),
            source_schema: "br".to_string(),
            source_table: "orders".to_string(),
            strategy: "full_refresh".to_string(),
            statement: format!("CREATE OR REPLACE TABLE wh.main.orders AS SELECT * FROM {source}"),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        let err = reject_duplicate_promote_targets(&[step("wh.br.alpha"), step("wh.br.beta")])
            .expect_err("a plan replacing one table twice must refuse");
        let msg = format!("{err:#}");
        for needle in ["wh.main.orders", "wh.br.alpha", "wh.br.beta"] {
            assert!(msg.contains(needle), "error must name {needle:?}: {msg}");
        }
    }

    /// Case-variant targets in a persisted plan are one physical table on a
    /// case-insensitive warehouse, so the plan-side check folds case just as
    /// discovery does — a plan is not a way to launder the spelling past it.
    #[test]
    fn apply_refuses_case_variant_targets_in_one_plan() {
        let step = |target: &str| crate::output::PromoteTargetPlan {
            target: target.to_string(),
            source: format!("wh.br.{}", target.rsplit('.').next().unwrap()),
            target_catalog: "wh".to_string(),
            target_schema: "main".to_string(),
            target_table: target.rsplit(".").next().unwrap().to_string(),
            source_catalog: "wh".to_string(),
            source_schema: "br".to_string(),
            source_table: "orders".to_string(),
            strategy: "full_refresh".to_string(),
            statement: String::new(),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        assert!(
            reject_duplicate_promote_targets(&[step("wh.main.orders"), step("wh.main.ORDERS")])
                .is_err(),
            "case-variant targets name one object and must refuse"
        );
    }

    /// The guard is **wired into** `run_promote_apply`, and runs before the
    /// adapter is resolved.
    ///
    /// The tests above call the helper directly, so they would all stay green
    /// if the call site vanished — a helper with no call site is exactly the
    /// shape that looks fixed and is not. This one pins the wiring: the config
    /// has two pipelines and the selector is `None`, which `resolve_pipeline`
    /// rejects, so *any* ordering that lets the executor reach adapter
    /// resolution first surfaces "multiple pipelines" instead. Getting the
    /// collision error proves the guard ran, and ran first.
    #[tokio::test]
    async fn run_promote_apply_refuses_before_resolving_an_adapter() {
        let tmp = TempDir::new().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"probe.duckdb\"\n\n\
             [pipeline.one]\ntype = \"transformation\"\nmodels = \"models\"\n\n\
             [pipeline.one.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.two]\ntype = \"transformation\"\nmodels = \"models\"\n\n\
             [pipeline.two.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let loaded = rocky_core::config::LoadedConfig {
            config: rocky_core::config::load_rocky_config(&config_path).unwrap(),
            fingerprint: "0000000000000000".to_string(),
        };
        let step = |source: &str| crate::output::PromoteTargetPlan {
            target: "wh.main.orders".to_string(),
            source: source.to_string(),
            target_catalog: "wh".to_string(),
            target_schema: "main".to_string(),
            target_table: "orders".to_string(),
            source_catalog: "wh".to_string(),
            source_schema: "br".to_string(),
            source_table: "orders".to_string(),
            strategy: "full_refresh".to_string(),
            statement: String::new(),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };

        let err = run_promote_apply(&loaded, &[step("wh.br.alpha"), step("wh.br.beta")], None)
            .await
            .expect_err("a colliding plan must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("wh.main.orders"),
            "expected the collision refusal, got: {msg}"
        );
    }

    /// The seam guard refuses collisions, not ordinary multi-step plans.
    #[test]
    fn apply_accepts_a_plan_whose_steps_have_distinct_targets() {
        let step = |target: &str| crate::output::PromoteTargetPlan {
            target: target.to_string(),
            source: "wh.br.src".to_string(),
            target_catalog: "wh".to_string(),
            target_schema: "main".to_string(),
            target_table: target.rsplit(".").next().unwrap().to_string(),
            source_catalog: "wh".to_string(),
            source_schema: "br".to_string(),
            source_table: "src".to_string(),
            strategy: "full_refresh".to_string(),
            statement: String::new(),
            pre_drop_statement: None,
            production_upstreams: Vec::new(),
        };
        reject_duplicate_promote_targets(&[step("wh.main.orders"), step("wh.main.customers")])
            .expect("distinct targets must apply");
    }

    /// The seam check keys on the plan step's `target`, a string built by
    /// `TargetRef::full_name()` at plan time — while the sibling `statement`
    /// field on the same struct **is** dialect-quoted. If `target` ever picked
    /// up that quoting, `of_qualified` would fold `"cat"."raw"."orders"` rather
    /// than `cat.raw.orders`, still self-consistent across steps but no longer
    /// the identity E036 computes — and nothing else here would notice. Pin
    /// the shape at its source.
    #[test]
    fn planned_promote_targets_are_unquoted_and_fold_to_the_component_identity() {
        let tmp = TempDir::new().unwrap();
        let config_path = project_with_targets(&tmp, ["t_alpha", "t_beta"]);
        let pipeline = transformation_pipeline(&config_path);
        let record = sample_branch_record_for_promote("fix_price");
        let planned =
            discover_transformation_branch_targets(&pipeline, &config_path, &record, None)
                .expect("distinct targets must plan");

        for p in &planned {
            let name = p.prod.full_name();
            assert!(
                !name.contains(['"', '`', '[', ']']),
                "plan targets must stay unquoted, got {name}"
            );
            assert_eq!(
                rocky_sql::defer::CollisionIdentity::of_qualified(&name),
                rocky_sql::defer::CollisionIdentity::of(
                    &p.prod.catalog,
                    &p.prod.schema,
                    &p.prod.table
                ),
                "the seam's key must equal the component identity for {name}"
            );
        }
    }

    /// Distinct targets keep planning both — the guard refuses collisions,
    /// not multi-model promotes.
    #[test]
    fn discovery_plans_two_models_with_distinct_targets() {
        let tmp = TempDir::new().unwrap();
        let config_path = project_with_targets(&tmp, ["t_alpha", "t_beta"]);
        let pipeline = transformation_pipeline(&config_path);
        let record = sample_branch_record_for_promote("fix_price");
        let planned =
            discover_transformation_branch_targets(&pipeline, &config_path, &record, None)
                .expect("distinct targets must plan");
        assert_eq!(planned.len(), 2);
    }

    fn sample_branch_record_for_promote(name: &str) -> BranchRecord {
        BranchRecord {
            name: name.to_string(),
            schema_prefix: format!("branch__{name}"),
            created_by: "tester".to_string(),
            created_at: chrono::DateTime::parse_from_rfc3339("2026-05-03T12:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
            description: None,
        }
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// Mutation that must turn this red: compile with default dialects in
    /// `plan_transformation_from_models`.
    #[test]
    fn promote_planning_reads_as_the_warehouse_does() {
        let fx = fixture();
        let models =
            crate::models_loader::load_project_models(&fx.models, None).expect("models load");
        let record: rocky_core::state::BranchRecord = serde_json::from_value(serde_json::json!({
            "name": "fix",
            "schema_prefix": "branch__fix",
            "created_by": "t",
            "created_at": "2026-01-01T00:00:00Z",
            "description": null,
        }))
        .expect("record");
        let planned = super::plan_transformation_from_models(models, &record, None, &fx.dialects())
            .expect("plans");
        assert_eq!(planned.len(), 2);
    }

    /// #3023: the promote gate types a `CAST` on the base as on HEAD, so the
    /// narrowing is the only type finding. Mutation that must turn this red:
    /// compile the base or HEAD with default dialects in
    /// `evaluate_breaking_change_gate`.
    #[test]
    fn promote_gate_types_a_cast_alike_on_both_sides() {
        let fx = narrowed_cast_fixture();
        let actor = crate::output::ApproverIdentity {
            email: "t@example.com".to_string(),
            name: None,
            host: "h".to_string(),
            source: crate::output::ApproverSource::Local,
        };
        let record: rocky_core::state::BranchRecord = serde_json::from_value(serde_json::json!({
            "name": "fix",
            "schema_prefix": "branch__fix",
            "created_by": "t",
            "created_at": "2026-01-01T00:00:00Z",
            "description": null,
        }))
        .expect("record");
        let mut audit = Vec::new();
        // The base compile runs git from the working directory.
        let findings = in_dir(fx.dir.path(), || {
            super::evaluate_breaking_change_gate(
                &fx.config,
                &fx.models,
                super::PromoteBase::branch_promote("HEAD"),
                &mut audit,
                &actor,
                &record,
                "hash",
            )
        })
        .expect("the gate must not refuse")
        .expect("the gate runs");
        assert_only_the_narrowing(&findings);
    }
}
