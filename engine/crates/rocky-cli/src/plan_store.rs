//! Persistent plan store for `rocky compact apply` / `rocky archive apply` /
//! `rocky apply`.
//!
//! Plans are written to `<root>/.rocky/plans/<plan_id>.json` where `plan_id`
//! is the full 64-character blake3 hex digest of the canonical JSON
//! `{"kind": "<kind>", "payload": <payload>}`. The authoring principal is NOT
//! in the digest — it is not an authorization boundary (an unkeyed hash is
//! attacker-recomputable), and enforcement evaluates the apply-time runtime
//! principal, not the stored field. See [`PersistedPlan::principal`].
//!
//! ## Trust boundary (#1943)
//!
//! `.rocky/plans/` is a trusted input. Anyone who can write
//! that directory can already write the project's models and its config,
//! which decide more than a plan does, so the plans directory gets no
//! narrower a trust boundary than the rest of the project.
//!
//! The `plan_id` digest and the [`PlanKind::AiAuthored`] review marker follow
//! from that ruling rather than substituting for it. Both are recomputable by
//! anyone who can already write the file, and neither is signed — see
//! [`read_plan`] and the caveat on [`PlanKind`]. What they catch is a plan
//! that no longer matches what was written: accidental corruption, a
//! truncated write, or a stale plan from a build that predates a guard. They
//! are not tamper checks against a hostile edit — `.rocky/plans/` is trusted
//! because the party writing it can already write the models and config that
//! decide more, not because a hostile write there has no consequence. The
//! consequence path for a hostile write is the same as for any other trusted
//! input: for `Promote`, the policy gate still runs at apply, against the
//! principal applying it.
//!
//! That is also why a `Promote` plan's `statement` is not re-derived from the
//! `target` / `source` names recorded beside it. Rebuilding and comparing SQL
//! only earns its cost if the plan file itself might be adversarial, and by
//! this ruling it is not.
//!
//! ## Determinism guarantee
//!
//! The blake3 digest is computed over `serde_json::to_vec` applied to the
//! canonical envelope `{"kind": ..., "payload": ...}`. Because all payloads
//! (`CompactOutput`, `ArchiveOutput`, `RunPlan`) originate from serde-derived
//! structs with a fixed field order, `to_vec` produces a byte-stable JSON
//! encoding for the same plan content. The `plan_id` field in `CompactOutput`
//! and `ArchiveOutput` is excluded from the hash (serialized as `None`) so that
//! re-hashing the persisted `payload` reproduces the filename.
//!
//! ## Persisted plan format versioning (Phase C — "SQL as `.o` files")
//!
//! [`PersistedPlan::format_version`] tags the on-disk plan shape:
//!
//! - **`1` (used for `Run` / `Replication` / `Promote` plans):** the
//!   `payload` is a `RunPlan` / `ReplicationPlan` / `PromotePlan` struct.
//!   These payloads were never inline-SQL envelopes — run/replication
//!   plans are IR-only by construction, and promote plans persist
//!   per-target SQL strings as a documented governance-audit exception
//!   (Phase C audit memo §Q2). They have always parsed as
//!   `format_version = 1` and continue to do so.
//! - **`2` (used for `Compact` / `Archive` plans, the only loadable
//!   shape for those kinds as of C-7):** the `payload` is a
//!   [`rocky_ir::CompactPlanIr`] / [`rocky_ir::ArchivePlanIr`]; apply
//!   regenerates SQL via `rocky_core::sql_gen::{compact_from_ir,
//!   archive_from_ir}`.
//!
//! The reader is format-agnostic — it parses `PersistedPlan` from disk
//! and hands the payload + kind + `format_version` to the per-kind
//! apply dispatch. The compact-apply and archive-apply paths now
//! require `format_version = 2`; v1-shaped compact/archive payloads
//! (legacy `CompactOutput` / `ArchiveOutput` envelopes with inline SQL,
//! written by Rocky < engine-v1.35.0) are rejected with a clear
//! migration error — see the corresponding `format_version` dispatch
//! arms in [`crate::commands::compact`] and [`crate::commands::archive`].
//!
//! The `format_version` field is **not** included in the `plan_id`
//! digest. The digest is computed over `{kind, payload}` only.
//!
//! ## Writer privatization (the route-inventory invariant, structural)
//!
//! Every function that can persist or pre-name a plan is `pub(crate)`:
//! [`write_plan`], [`write_plan_governed`], [`write_plan_with_principal`],
//! [`write_plan_v2`], and [`governed_plan_id`] — the full inventory of
//! `pub` items in this module that write or mint a plan identity, taken
//! when the MCP propose tool moved onto the shared
//! `commands::propose_governed_run_plan` helper. From outside the crate
//! the ONLY route to an `AiAuthored` plan is that helper, which runs the
//! policy gate before anything persists; a compile-fail suite
//! (`rocky-cli-compiletest`) pins that these symbols are not nameable
//! externally. [`read_plan`] stays public: reading a plan grants no
//! authority — apply re-verifies its integrity and gates on the runtime
//! principal.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use rocky_core::config::{PolicyCapability, PolicyPrincipal, PrincipalRef};
use serde::{Deserialize, Serialize};

/// The kind of plan — used to guard cross-apply mismatches.
///
/// # Which plan-time invariants survive a replay (#1325)
///
/// `rocky plan <verb>` persists a plan and `rocky apply <plan-id>` replays it.
/// The plan is the *reviewed artifact*, so apply deliberately does not re-derive
/// it. The rule that follows is narrower than it first looks:
///
/// > Payload **values** survive a replay. Any **invariant over** those values
/// > must be re-evaluated explicitly at every apply sink, unless the sink
/// > structurally cannot observe an invalid shape.
///
/// Persisting a value is not the same as replaying the check that validated it.
/// `ReplicationPlan.config_snapshot` WAS the counterexample: it was written at
/// plan time and no production apply-side code read it, so a plan whose adapter
/// or destination changed between plan and apply went undetected. #1460 closed
/// that specific hole — apply now compares the snapshot whole — but the SHAPE
/// is the lesson here, not the instance, and it recurred often enough to be
/// worth stating. Guards over *derived* state — discovery output, compiled models, live
/// warehouse shape — are likewise only re-established where that derivation
/// repeats at apply.
///
/// So when adding a plan-build-time check, ask *which entrypoints reach the
/// line*, not whether the check is correct. That is how the duplicate
/// physical-target refusal came to be absent from `branch promote --plan <id>`
/// and `rocky apply <promote-plan>`: it sat inside discovery, which those
/// paths never call (#1310). Such checks belong at the seam every entrypoint
/// crosses.
///
/// Audited across all nine kinds. One entry below records a gap rather than a
/// guarantee: the point-in-time limit on `Restore`. Do not read this table as
/// a certification, and re-check a row against its code before relying on it —
/// two rows here described gaps that had already been closed (#1459, #1460).
///
/// The `AiAuthored` row states what the marker check ENFORCES, which is that a
/// well-formed marker names this plan. It does not establish that a person
/// approved: the marker is unsigned, its `approver` field is a best-effort git
/// identity the gate never reads, and anything that can write the plans
/// directory can produce one. That is a ruled boundary, not an open gap
/// (#1943): `.rocky/plans/` is a trusted input, so a marker that anyone who
/// can already write the directory could produce is exactly the guarantee on
/// offer. Treat it as a floor against an unreviewed
/// machine-authored apply, not as proof of human intent.
///
/// | Kind | Load-bearing plan-time invariant | Re-established at apply? |
/// |---|---|---|
/// | `Run` | compile-time diagnostics | Yes — recompiles at apply |
/// | `Promote` | duplicate physical target | **Was exposed**; now enforced at `run_promote_apply`, the shared seam (#1310) |
/// | `Gc` | candidate is provably derivable | Yes — re-derives against the live store and takes derivability from the fresh candidate, never the payload; fail-closed on hash mismatch |
/// | `Restore` | rebuilt bytes are hash-exact | Point-in-time only — the hash is verified *before* the ledger row is reinstated, and nothing fences the object between the two |
/// | `Compact` / `Archive` | policy gate | Yes — the gate runs at apply; a denied apply never reaches `execute_statement` |
/// | `Replication` | source state + config match what was reviewed | Yes, since #1460. Apply compares the persisted `config_snapshot` WHOLE against a freshly fingerprinted load, and `run` re-applies the source-state check against the discovery the work is actually built from. Two stated limits remain: credentials are redacted in the snapshot, so a changed secret is not detected, and the state identity is credential-free by construction |
/// | `AiAuthored` | a review marker naming the plan before a machine-authored change executes | Yes — unconditionally, since #1459. `apply_policy_gate` runs FIRST (so `Deny` / `RequireReview` keep their wording and precedence), then [`crate::commands::review::review_marker_state`] must return `Approved` for THIS plan id. `Allow` and `NotConfigured` return `Ok(())` without consulting the marker, so the check runs after them and policy can only TIGHTEN the gate, never waive it. It is parse-and-match, not file-exists, and it authenticates nobody — see the caveat below |
/// | `Backfill` | reviewed closure + run-plan diagnostics | Yes for the closure — see the structural note on `run_apply_backfill_plan` |
///
/// `Backfill` is the one entry whose safety is **structural rather than
/// enforced**: it deserializes the same `RunPlan` as `Run` and `AiAuthored` but
/// does not call `validate_run_plan_execution_shape`. That is safe only because
/// its apply path never reaches the DAG runner, and nothing enforces that it
/// stays that way — the reasoning is written out at
/// [`crate::commands::apply::run_apply_backfill_plan`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlanKind {
    Compact,
    Archive,
    /// A `rocky plan` / `rocky apply` run plan. The payload is a `RunPlan`
    /// struct (operational metadata: filter, pipeline, partition flags, model
    /// list, execution layers). Full `ProjectIr` is not persisted — `apply`
    /// re-derives it by re-compiling with the same flags.
    Run,
    /// A `rocky plan` / `rocky apply` plan for a replication-only project
    /// (no `models/` directory, or `models/` exists but contains zero
    /// compiled models). The payload is a `ReplicationPlan` struct
    /// capturing the canonical `RockyConfig` snapshot and the discovered
    /// source state (sorted connectors + tables) at plan time. At apply
    /// time discovery is re-run and the snapshot is asserted byte-equal
    /// against the persisted one — stale plans are rejected with a clear
    /// "re-plan and re-apply" error before any SQL is executed.
    Replication,
    /// A `rocky plan promote` / `rocky apply` promote plan. The payload is a
    /// `PromotePlan` struct (branch name, base ref, per-target SQL statements,
    /// plan-time audit events). At apply time the branch-state hash is
    /// recomputed and checked against the persisted value so stale plans are
    /// rejected before any SQL is executed.
    Promote,
    /// An AI-authored run plan. The payload is a `RunPlan` struct — the same
    /// shape as [`PlanKind::Run`] — but the kind discriminator marks it as
    /// machine-authored, so a bare `rocky apply` refuses to execute it until a
    /// review marker names it. `rocky review <plan-id> --approve` writes that
    /// marker alongside the plan; `apply` requires a marker that PARSES and
    /// names this exact plan id before dispatching the same execution path as
    /// a `Run` plan. The check authenticates no one — see the caveat on
    /// [`PlanKind`].
    #[serde(rename = "ai_authored")]
    AiAuthored,
    /// A supervised-backfill plan composed by `rocky backfill`. The payload is
    /// a `RunPlan` struct — the same shape as [`PlanKind::Run`] — scoping the
    /// rebuild to the affected models' downstream closure (and, where
    /// partitioned, a partition window). The engine composed it in response to
    /// a failure or gap, so it is **unconditionally** review-gated: `rocky
    /// apply` requires a `rocky review <plan-id> --approve` marker before
    /// executing it, regardless of any configured policy. Backfills are where
    /// blast radius hides, so this gate is a hard rule, not policy-tunable.
    Backfill,
    /// A `rocky gc --derivable` reclamation plan. The payload is a `GcPlan`
    /// listing the content-addressed artifacts the engine proved are derivable
    /// (rebuildable bit-exact) and therefore evictable cache. `rocky apply`
    /// executes the eviction — a tombstone + ledger retirement per artifact,
    /// then a best-effort physical object-store delete.
    ///
    /// Deletion is the one verb that is review-gated **symmetrically**: a `gc`
    /// plan is **unconditionally** review-gated regardless of principal or of
    /// whether a `[policy]` block is configured (a human `gc` still goes through
    /// `rocky review` → `rocky apply`, never a direct delete). Policy may only
    /// tighten the gate — an agent-scoped `deny gc {…}` rule hard-refuses even a
    /// reviewed plan.
    Gc,
    /// A `rocky restore <target>` plan. The payload is a `RestorePlan` naming
    /// the gc tombstone(s) to consume: `rocky apply` re-derives each artifact
    /// from its recorded recipe, asserts the recomputed blake3 equals the
    /// tombstoned hash **before any write becomes visible**, re-materializes
    /// the bytes at the tombstoned path (never overwriting mismatched bytes),
    /// and reinstates the ledger row.
    ///
    /// Mirrors [`PlanKind::Gc`]'s symmetric-caution posture: a restore plan is
    /// **unconditionally** review-gated (even a human restore goes through
    /// `rocky review` → `rocky apply`), and policy may only tighten the gate.
    Restore,
}

impl std::fmt::Display for PlanKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PlanKind::Compact => write!(f, "compact"),
            PlanKind::Archive => write!(f, "archive"),
            PlanKind::Run => write!(f, "run"),
            PlanKind::Replication => write!(f, "replication"),
            PlanKind::Promote => write!(f, "promote"),
            PlanKind::AiAuthored => write!(f, "ai_authored"),
            PlanKind::Backfill => write!(f, "backfill"),
            PlanKind::Gc => write!(f, "gc"),
            PlanKind::Restore => write!(f, "restore"),
        }
    }
}

/// A plan record as persisted to disk.
#[derive(Debug, Serialize, Deserialize)]
pub struct PersistedPlan {
    /// Full 64-char blake3 hex plan identifier.
    pub plan_id: String,
    pub kind: PlanKind,
    pub created_at: DateTime<Utc>,
    /// Persisted plan-format version (Phase C — "SQL as `.o` files").
    ///
    /// - `1` — used for `Run` / `Replication` / `Promote` plans (the
    ///   payload was never an inline-SQL envelope; these kinds have
    ///   always been parsed under this tag).
    /// - `2` — used for `Compact` / `Archive` plans (typed-IR payload —
    ///   `CompactPlanIr` / `ArchivePlanIr`; SQL is regenerated at apply
    ///   time).
    ///
    /// Compact/archive payloads written by Rocky < engine-v1.35.0 carry
    /// `format_version = 1` (the legacy inline-SQL envelope) and are no
    /// longer loadable — see the dispatch arms in
    /// [`crate::commands::compact`] / [`crate::commands::archive`].
    ///
    /// `#[serde(default = "default_format_version")]` so plans on disk
    /// written before C-5 (which had no `format_version` field) parse
    /// as `1` without any migration step — relevant for `Run` /
    /// `Replication` / `Promote` plans that are still legitimately
    /// `format_version = 1`.
    #[serde(default = "default_format_version")]
    pub format_version: u32,
    /// The principal that authored this plan (agent-policy plane).
    ///
    /// **Advisory only.** It rides outside the `plan_id` digest and is NOT the
    /// enforcement source — an unkeyed hash is attacker-recomputable, so binding
    /// it would not actually prevent a downgrade. Enforcement instead evaluates
    /// the **apply-time runtime principal** (`ROCKY_PRINCIPAL` at apply),
    /// combined most-restrictively with the kind-forced principal (see
    /// [`default_principal_for_kind`]): an agent running `rocky apply` is gated
    /// as agent regardless of this field, and an `AiAuthored`/`Backfill` plan is
    /// gated as agent by kind. This field is used only for display (`rocky
    /// audit` / the review queue) and the review-flow reviewability check.
    ///
    /// **Absent on legacy plans** (written before the field existed). Resolved
    /// by kind via [`PersistedPlan::resolved_principal`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<PolicyPrincipal>,
    /// The person whose `rocky serve` named token made this plan.
    ///
    /// A claim, like [`Self::principal`]: it rides outside the `plan_id` digest
    /// and no gate reads it. Writing the same plan again replaces the file, so
    /// it names the last writer. `None` for a plan made in any other way and
    /// for an older one; a value this binary cannot read is `None` too.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "rocky_core::state::deserialize_principal_ref_lenient"
    )]
    pub author: Option<PrincipalRef>,
    /// Raw plan body, opaque to plan_store. For `format_version = 2`
    /// (compact/archive) this is the typed-IR shape
    /// ([`rocky_ir::CompactPlanIr`] / [`rocky_ir::ArchivePlanIr`]). For
    /// `format_version = 1` (run/replication/promote) this is the
    /// per-kind plan struct serialized to JSON.
    ///
    /// For governed run/ai_authored plans the payload additionally carries a
    /// `policy_capabilities` object (the propose-time change-classification —
    /// see [`EmbeddedCapabilities`]) so the reviewed capability binds to the
    /// `plan_id`.
    pub payload: serde_json::Value,
}

/// The reserved payload key under which the propose-time change-classification
/// is embedded (capability-embed). Kept out of every typed plan struct — it is injected into
/// the serialized payload `Value` at write time and read back as an
/// [`EmbeddedCapabilities`] at apply time.
const POLICY_CAPABILITIES_KEY: &str = "policy_capabilities";

/// The propose-time change-classification embedded in a governed plan's
/// payload (capability-embed). Part of `blake3({kind, payload})`, so the reviewed capability
/// decision binds to the `plan_id`.
///
/// Apply reads this back and never recomputes from a live diff. **Fail-closed
/// default:** an absent embed (a legacy plan, or a plan whose base↔head diff
/// was skipped) deserializes to `diff_available = false` with an empty
/// `changed` map, which the enforcement path treats as "classify every planned
/// model as breaking".
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct EmbeddedCapabilities {
    /// Whether the base↔head classification diff was available at
    /// plan-creation. `false` ⇒ apply fails closed (every planned model is
    /// treated as `schema_change.breaking`).
    #[serde(default)]
    pub diff_available: bool,
    /// Per-changed-model capability, keyed by the logical model name (matching
    /// `RunPlan.models` and the apply-time `ModelAttributes.name`). Only models
    /// the diff found a change on appear here; unchanged models are absent and
    /// are not gated.
    #[serde(default)]
    pub changed: BTreeMap<String, PolicyCapability>,
    /// Compiled-IR execution fingerprint the gate authorized at plan time (see
    /// `apply::execution_ir_fingerprint`): the typed-config + SQL projection plus
    /// the routing config identity. Bound into the `plan_id` (it lives in the
    /// hashed payload). At apply the executing compiled set is re-fingerprinted
    /// at the execution choke-point and REFUSED (fail-closed) on mismatch.
    ///
    /// `None` means the fingerprint could not be produced at plan time (the head
    /// did not compile). For a **new** plan (`fingerprint_version >= 1`) that is
    /// a production failure → the governed apply REFUSES (finding #7). For a
    /// **legacy** plan (`fingerprint_version == 0`, written before this feature)
    /// the check is skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models_fingerprint: Option<String>,
    /// The same fingerprint over the models and the masks they use: no
    /// config, governance or execution-control identity. The mask is the one
    /// `models_fingerprint` binds (resolved for the plan's `--env`, only where
    /// the run applies masks). A person's apply and every approval compare this
    /// one, so a plan made in one shell and applied from another environment
    /// (or after an edit to an unrelated pipeline) is not refused as changed.
    /// An agent's apply still compares [`Self::models_fingerprint`]. `None`
    /// wherever `models_fingerprint` is `None`, and on a plan written before
    /// this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models_only_fingerprint: Option<String>,
    /// The routing config identity (`apply::config_policy_identity`) the gate
    /// authorized — the physical destination / adapter-target shape, credentials
    /// excluded. Verified BEFORE any replication/governance mutation (finding
    /// #4/#5), so a `path`/adapter/target swap is refused before the first
    /// warehouse statement. `None` on a legacy plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_identity: Option<String>,
    /// Fingerprint feature version. `0` (serde default) marks a genuinely-legacy
    /// plan written before the TOCTOU fingerprint existed — its checks are
    /// skipped. Every plan THIS binary writes stamps `>= 1`, so a `>= 1` plan
    /// with a `None` `models_fingerprint`/`config_identity` is a production
    /// FAILURE and the governed apply REFUSES (finding #7 — legacy vs failure).
    #[serde(default)]
    pub fingerprint_version: u32,
    /// The REVIEWED source-schema snapshot (finding #2b/#2) — the per-source
    /// typed columns the plan-time compile resolved. Apply seeds its compile's
    /// `source_schemas` from THIS snapshot instead of a live/cache read, so a
    /// post-plan source-schema drift (or a `[cache.schemas]` toggle / ttl change)
    /// cannot change the resolved `typed_columns` — apply types from exactly what
    /// was reviewed. Bound into the `plan_id` (tamper-evident); keyed by source
    /// table, name-sorted for a stable digest.
    ///
    /// `Some(map)` is **authoritative even when empty** (finding #2): a plan built
    /// against a cold/missing schema cache captures `Some(empty)`, and apply MUST
    /// type from that empty set — NOT fall through to a (later-warmed, agent-
    /// swappable) live cache that could silently clear a reviewed diagnostic.
    /// `None` marks a genuinely-legacy plan (`fingerprint_version < 2`) that has
    /// no snapshot; a version-2 governed plan whose snapshot is `None` is a
    /// production capture failure and the governed apply REFUSES (fail-closed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed_source_schemas: Option<BTreeMap<String, Vec<rocky_ir::types::TypedColumn>>>,
    /// The external sources `rocky plan` described on the warehouse to settle
    /// a contract verdict (#2635), as `rocky run` describes them (#2614): the
    /// sources behind a contract type the compile could not check (`I003`) or
    /// a `nullable = false` contract it refused (`E012`). Keyed by source
    /// table, name-sorted for a stable digest.
    ///
    /// These schemas only settle contract verdicts. The compile that executes
    /// and the execution fingerprint read [`Self::reviewed_source_schemas`]
    /// alone. An agent's apply replays this map and never describes live: an
    /// `E011` it raises replaces the `I003`, and an `E012` it does not
    /// reproduce on a NOT NULL column is dropped.
    ///
    /// Bound into the `plan_id`. Empty, and left out of the JSON, on a plan
    /// that described nothing, so its bytes and id do not move. A plan written
    /// before this field existed reads back as empty, so its apply keeps the
    /// `E012` (the fail-closed side).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub described_source_schemas: BTreeMap<String, Vec<rocky_ir::types::TypedColumn>>,
    /// The `time_interval` models whose next run with no partition flag fills
    /// from `first_partition`, because the state store held no partition for
    /// them when the plan was made. `rocky plan` reports each fill
    /// (`PlanOutput.first_run_fills`). An agent's apply refuses to start a
    /// first-run fill for a model not named here, so an approval never covers
    /// more partitions than its plan showed. The range is not bound: the fill
    /// still ends at the partition current at apply time. Bound into the
    /// `plan_id`; empty (and omitted) on a plan with no such model and on a
    /// plan written before this field existed.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub first_run_fills: BTreeSet<String>,
}

/// The fingerprint feature version this binary stamps onto every plan it writes.
///
/// v2 (finding #2): every plan now carries an authoritative `Some` reviewed
/// source-schema snapshot; a v2 governed plan whose snapshot is absent refuses.
pub const CURRENT_FINGERPRINT_VERSION: u32 = 2;

/// The principal an absent stamp resolves to, **by kind** (never a blanket
/// `human`): an `ai_authored` plan is agent-authored by construction
/// (`AiAuthored ⊂ agent`), so a legacy AI plan with no stamp is `agent`; any
/// other kind is `human`.
fn default_principal_for_kind(kind: &PlanKind) -> PolicyPrincipal {
    match kind {
        // All three evaluate as `agent`, so an unstamped plan never escapes the
        // agent-scoped policy rules a governor writes. AiAuthored and Backfill
        // are machine-composed. Gc is often run unattended (cron, daemon) with
        // no `ROCKY_PRINCIPAL`, so a `deny agent gc` rule must still fire (#2284).
        PlanKind::AiAuthored | PlanKind::Backfill | PlanKind::Gc => PolicyPrincipal::Agent,
        _ => PolicyPrincipal::Human,
    }
}

/// The more restrictive of two principals — `Agent` outranks `Human`.
pub(crate) fn most_restrictive(a: PolicyPrincipal, b: PolicyPrincipal) -> PolicyPrincipal {
    if a == PolicyPrincipal::Agent || b == PolicyPrincipal::Agent {
        PolicyPrincipal::Agent
    } else {
        PolicyPrincipal::Human
    }
}

impl PersistedPlan {
    /// The authoring principal, resolving an absent stamp by kind (see
    /// [`default_principal_for_kind`]).
    ///
    /// **Advisory / display only** — this reads the tamperable stored field.
    /// The policy plane does NOT enforce against it; use
    /// [`Self::enforcement_principal`] for any gate decision.
    pub fn resolved_principal(&self) -> PolicyPrincipal {
        self.principal
            .unwrap_or_else(|| default_principal_for_kind(&self.kind))
    }

    /// The principal the policy plane ENFORCES against — the most restrictive
    /// of the apply-time `runtime` principal and the plan's kind-forced
    /// principal. The stored `principal` field is **not** consulted: an unkeyed
    /// hash is attacker-recomputable, so a stored stamp is not a trustworthy
    /// authorization source. Instead:
    ///
    /// - an **agent** running `rocky apply` (`ROCKY_PRINCIPAL=agent`) is gated
    ///   as agent regardless of the plan file (the tamper-proof property), and
    /// - an `AiAuthored` / `Backfill` / `Gc` plan is gated as agent **by kind** even
    ///   when a human applies it (these are machine-composed by construction).
    ///
    /// A human applying a `Run` / `Promote` plan resolves to `human`
    /// (the "human vouches" model) — the human is the responsible applier.
    pub fn enforcement_principal(&self, runtime: PolicyPrincipal) -> PolicyPrincipal {
        most_restrictive(runtime, default_principal_for_kind(&self.kind))
    }

    /// The propose-time change-classification embedded in the payload (capability-embed).
    /// Fail-closed: a plan with no embed yields `diff_available = false`.
    pub fn embedded_capabilities(&self) -> EmbeddedCapabilities {
        self.payload
            .get(POLICY_CAPABILITIES_KEY)
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default()
    }
}

impl EmbeddedCapabilities {
    /// The `(model, capability)` set the policy plane evaluates for a plan.
    ///
    /// `executable_models` is the set of models the apply will **actually
    /// execute** — for a run-shaped plan this is the compiled project narrowed
    /// by the plan's `--model` selection (re-derived at apply time the same way
    /// the run does), NOT the plan's *informational* `models` list. Gating on
    /// the informational list is a fail-open in both directions: an absent list
    /// (serde-default/skip-if-empty) would gate nothing while real models
    /// execute, and a list that over-lists (e.g. `--model A` stored every
    /// compiled model) would wrongly fire a rule scoped to an unexecuted model.
    ///
    /// Every executing model is gated (symmetric with the promote gate, which
    /// gates the full executable target set — D4):
    ///
    /// - Diff unavailable (skipped, or a legacy plan with no embed) → every
    ///   executable model classified `schema_change.breaking` (fail closed).
    /// - Diff available → each executable model under its embedded change
    ///   classification when the diff found a change on it, otherwise under the
    ///   bare `apply` verb. Re-materializing an unchanged model is still a
    ///   governed mutation, so an `apply`-scoped deny/freeze (or a
    ///   `models`-scoped rule targeting an unchanged-but-executing model) must
    ///   fire; a `schema_change.*` refinement only matches the models that
    ///   actually changed.
    /// - A change to a model that will **not** execute is not gated.
    /// - No executable models at all → empty (a genuine no-op executes nothing
    ///   and is not gated).
    ///
    /// The apply-time enforcement and the propose-time MCP gate share this so
    /// the two evaluate the identical touched set for the same plan.
    pub fn touched(&self, executable_models: &[String]) -> BTreeMap<String, PolicyCapability> {
        if !self.diff_available {
            return executable_models
                .iter()
                .map(|m| (m.clone(), PolicyCapability::SchemaChangeBreaking))
                .collect();
        }
        executable_models
            .iter()
            .map(|m| {
                let cap = self
                    .changed
                    .get(m)
                    .copied()
                    .unwrap_or(PolicyCapability::Apply);
                (m.clone(), cap)
            })
            .collect()
    }
}

/// Default `format_version` for `PersistedPlan` when the field is absent
/// on disk — kept at `1` so plans written before C-5 (which had no
/// `format_version` field) read cleanly. `Run` / `Replication` /
/// `Promote` plans still parse as `format_version = 1` legitimately;
/// `Compact` / `Archive` plans with `format_version = 1` are rejected
/// by the per-kind apply dispatch (see the C-7 drop note in the module
/// docs).
fn default_format_version() -> u32 {
    1
}

/// Compute the blake3 plan_id for the given `(kind, payload)` pair.
///
/// The digest is over the JSON bytes of `{"kind": <kind>, "payload": <payload>}`.
/// `payload` must be the pre-`plan_id` version (i.e. `plan_id` field is `None`
/// or absent) so the id is stable.
///
/// The authoring principal is **not** part of the digest. It is not an
/// authorization boundary: an unkeyed hash is attacker-recomputable (rehash +
/// rename downgrades the stamp), and enforcement no longer trusts the stored
/// field — it evaluates the **apply-time runtime principal** instead (an agent
/// running `rocky apply` is gated as agent regardless of any file). See
/// [`PersistedPlan::principal`].
fn compute_plan_id(kind: &PlanKind, payload: &serde_json::Value) -> String {
    #[derive(Serialize)]
    struct Envelope<'a> {
        kind: &'a PlanKind,
        payload: &'a serde_json::Value,
    }
    let envelope = Envelope { kind, payload };
    let bytes = serde_json::to_vec(&envelope).expect("envelope serialization is infallible");
    let hash = blake3::hash(&bytes);
    hash.to_hex().to_string()
}

/// The key file for the keyed digests a replication plan stores in place of
/// resolved `${VAR}` values (#1919). Lives beside `plans/`, under the same
/// git-ignored `.rocky/`.
pub(crate) const PLAN_DIGEST_KEY_FILE: &str = "plan-digest.key";

/// Path of [`PLAN_DIGEST_KEY_FILE`] under `root`.
pub(crate) fn plan_digest_key_path(root: &Path) -> std::path::PathBuf {
    root.join(".rocky").join(PLAN_DIGEST_KEY_FILE)
}

/// The 32-byte key for plan config digests.
///
/// With `create`, a missing key is generated (two v4 UUIDs, 244 random bits)
/// and written owner-only. Without it, a missing or malformed key is an error:
/// apply cannot verify a digest it has no key for, and it refuses rather than
/// skip the check.
pub(crate) fn plan_digest_key(root: &Path, create: bool) -> Result<[u8; 32]> {
    let path = plan_digest_key_path(root);
    if create {
        let rocky_dir = root.join(".rocky");
        rocky_observe::traces::ensure_rocky_gitignore(&rocky_dir);
        // A custom `.rocky/.gitignore` may not cover the key: make sure it does.
        rocky_observe::traces::ensure_rocky_gitignore_covers(&rocky_dir, PLAN_DIGEST_KEY_FILE);
        if !path.exists() {
            std::fs::create_dir_all(&rocky_dir)
                .with_context(|| format!("failed to create {}", rocky_dir.display()))?;
            let mut key = [0u8; 32];
            key[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
            key[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
            let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
            install_digest_key(&rocky_dir, &path, &hex, |from, to| {
                std::fs::hard_link(from, to)
            })
            .with_context(|| format!("failed to create {}", path.display()))?;
        }
    }
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("failed to read the plan digest key at {}", path.display()))?;
    let text = text.trim();
    let mut key = [0u8; 32];
    if text.len() != 64 || !text.is_ascii() {
        bail!(
            "the plan digest key at {} is malformed (expected 64 hex characters)",
            path.display()
        );
    }
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).with_context(|| {
            format!(
                "the plan digest key at {} is malformed (expected 64 hex characters)",
                path.display()
            )
        })?;
    }
    Ok(key)
}

/// Open `path` for a new owner-only file (0600 on unix), failing if it exists.
fn create_private_file(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

/// Put a new digest key at `path`, whole, unless one is already there.
///
/// Writes a private temp file and hard-links it into place: the link either
/// creates the key complete or finds one already there, so a concurrent
/// `rocky plan` never reads a half-written key. A filesystem without hard links
/// (some network and FUSE mounts, FAT) refuses the link. There the key is
/// created directly with `create_new`, which is still atomic about WHO creates
/// it (a racing planner gets `AlreadyExists` and uses the winner's key). It is
/// not atomic about the bytes: a planner that reads in the instant between the
/// create and the write sees a short key and stops with "malformed", rather
/// than signing with a wrong one.
///
/// `link` is `std::fs::hard_link` in production; tests pass one that fails.
fn install_digest_key(
    rocky_dir: &Path,
    path: &Path,
    hex: &str,
    link: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = rocky_dir.join(format!(
        ".{PLAN_DIGEST_KEY_FILE}.{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let written = create_private_file(&tmp).and_then(|mut file| {
        file.write_all(hex.as_bytes())?;
        file.sync_all()
    });
    let linked = written.and_then(|()| link(&tmp, path));
    let _ = std::fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(()),
        // Another process created it first. Use theirs.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(link_err) => match create_private_file(path) {
            Ok(mut file) => {
                let written = file
                    .write_all(hex.as_bytes())
                    .and_then(|()| file.sync_all());
                if written.is_err() {
                    // Leave no partial key behind for every later plan to trip on.
                    let _ = std::fs::remove_file(path);
                }
                written
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(create_err) => Err(std::io::Error::new(
                create_err.kind(),
                format!(
                    "could not link the key into place ({link_err}) nor create it directly \
                     ({create_err})"
                ),
            )),
        },
    }
}

/// Return the directory where plans are stored, creating it if needed.
fn plans_dir(root: &Path) -> Result<std::path::PathBuf> {
    let rocky_dir = root.join(".rocky");
    // Keep `.rocky/` (plans + traces) out of the user's git repo.
    rocky_observe::traces::ensure_rocky_gitignore(&rocky_dir);
    let dir = rocky_dir.join("plans");
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("failed to create plans directory at {}", dir.display()))?;
    Ok(dir)
}

/// Persist a `Run` / `Replication` / `Promote` plan with
/// `format_version = 1`.
///
/// These payloads were never inline-SQL envelopes — run/replication
/// plans are IR-only by construction, and promote plans persist
/// per-target SQL strings as a documented governance-audit exception
/// (Phase C audit memo §Q2). The `format_version = 1` tag has always
/// applied to these kinds and continues to do so after C-7.
///
/// Production `Compact` / `Archive` callers must go through
/// [`write_plan_v2`]; v1-shaped compact/archive payloads are no
/// longer a loadable shape (the apply dispatch rejects them with a
/// migration error). `PlanKind::Compact` / `PlanKind::Archive` are
/// still accepted here so that round-trip / kind-mismatch tests can
/// fabricate a v1 plan on disk and assert the apply path errors
/// cleanly.
pub(crate) fn write_plan<T: Serialize>(root: &Path, kind: PlanKind, payload: &T) -> Result<String> {
    let principal = default_principal_for_kind(&kind);
    write_plan_inner(root, kind, payload, 1, principal, None)
}

/// Persist a governed `Run` / `AiAuthored` plan (`format_version = 1`) with an
/// explicit authoring `principal` and an embedded propose-time
/// change-classification (capability-embed).
///
/// The `capabilities` value is injected into the payload under
/// `policy_capabilities` **before** the `plan_id` is computed, so the reviewed
/// capability decision is part of `blake3({kind, payload})`. The `principal`
/// rides outside the hash. Used by `rocky plan` and the MCP `propose` tool.
pub(crate) fn write_plan_governed<T: Serialize>(
    root: &Path,
    kind: PlanKind,
    payload: &T,
    principal: PolicyPrincipal,
    capabilities: EmbeddedCapabilities,
) -> Result<String> {
    let caps_value =
        serde_json::to_value(capabilities).context("failed to serialize embedded capabilities")?;
    write_plan_inner(root, kind, payload, 1, principal, Some(caps_value))
}

/// Persist a plan with an explicit authoring `principal` but **no**
/// capability-embed.
///
/// Used by `rocky gc`: the `gc` verb carries no per-model change
/// classification (every eviction is uniformly a `gc` capability, computed at
/// apply time from the plan's eviction list), so there is nothing to embed.
/// The `principal` is stamped for display/advisory purposes (it rides outside
/// the `plan_id` digest); enforcement uses the apply-time runtime principal,
/// not this field.
pub(crate) fn write_plan_with_principal<T: Serialize>(
    root: &Path,
    kind: PlanKind,
    payload: &T,
    principal: PolicyPrincipal,
) -> Result<String> {
    write_plan_inner(root, kind, payload, 1, principal, None)
}

/// Compute the `plan_id` a governed `Run` / `AiAuthored` plan will carry,
/// **without persisting it**.
///
/// Identical inputs to [`write_plan_governed`] yield an identical id — both
/// route the payload through [`payload_with_capabilities`] and hash it with
/// [`compute_plan_id`]. This lets a caller obtain the stable id *before*
/// deciding whether to write: the MCP `propose` policy gate references the id
/// in its audit record (and a review message) even for a plan it ultimately
/// refuses to persist.
pub(crate) fn governed_plan_id<T: Serialize>(
    kind: &PlanKind,
    payload: &T,
    capabilities: &EmbeddedCapabilities,
) -> Result<String> {
    let caps_value =
        serde_json::to_value(capabilities).context("failed to serialize embedded capabilities")?;
    let payload_value = payload_with_capabilities(payload, Some(caps_value))?;
    Ok(compute_plan_id(kind, &payload_value))
}

/// Serialize a plan `payload` to a JSON value, injecting the embedded
/// change-classification (capability-embed) under `policy_capabilities` when
/// present so it becomes part of `blake3({kind, payload})`.
///
/// Shared by [`write_plan_inner`] and [`governed_plan_id`] so an id computed
/// ahead of a write matches the id the write produces.
fn payload_with_capabilities<T: Serialize>(
    payload: &T,
    capabilities: Option<serde_json::Value>,
) -> Result<serde_json::Value> {
    let mut payload_value =
        serde_json::to_value(payload).context("failed to serialize plan payload to JSON value")?;
    if let Some(caps) = capabilities
        && let serde_json::Value::Object(ref mut map) = payload_value
    {
        map.insert(POLICY_CAPABILITIES_KEY.to_string(), caps);
    }
    Ok(payload_value)
}

/// Persist a typed-IR `Compact` / `Archive` plan
/// (`format_version = 2`).
///
/// `payload` is expected to be a [`rocky_ir::CompactPlanIr`] /
/// [`rocky_ir::ArchivePlanIr`] envelope (or any serde value the apply
/// path knows how to reconstruct into one). Apply-side dispatch in
/// [`crate::commands::compact`] / [`crate::commands::archive`] reads
/// [`PersistedPlan::format_version`] to validate the loaded plan is
/// indeed v2 — v1-shaped compact/archive payloads on disk (written by
/// Rocky < engine-v1.35.0) are rejected with a migration error.
pub(crate) fn write_plan_v2<T: Serialize>(
    root: &Path,
    kind: PlanKind,
    payload: &T,
) -> Result<String> {
    debug_assert!(
        matches!(kind, PlanKind::Compact | PlanKind::Archive),
        "v2 plan-store format is defined only for compact and archive; got {kind}"
    );
    let principal = default_principal_for_kind(&kind);
    write_plan_inner(root, kind, payload, 2, principal, None)
}

/// Internal writer shared by [`write_plan`] and [`write_plan_v2`].
/// Stamps `format_version` on the persisted record; the `plan_id`
/// digest is computed over `{kind, payload}` only, so different
/// payload shapes for the same logical plan kind yield different
/// `plan_id`s (different payload bytes → different hashes).
fn write_plan_inner<T: Serialize>(
    root: &Path,
    kind: PlanKind,
    payload: &T,
    format_version: u32,
    principal: PolicyPrincipal,
    capabilities: Option<serde_json::Value>,
) -> Result<String> {
    // Embed the propose-time change-classification (capability-embed) INTO the
    // payload so it is part of `blake3({kind, payload})` — the reviewed
    // capability binds to the `plan_id`. Only meaningful for object payloads
    // (run/ai_authored); typed-IR compact/archive payloads never carry it.
    let payload_value = payload_with_capabilities(payload, capabilities)?;

    // The authoring principal is NOT part of the integrity digest (see
    // `compute_plan_id`): it rides outside the hash as an advisory stamp, and
    // enforcement evaluates the apply-time runtime principal instead.
    let plan_id = compute_plan_id(&kind, &payload_value);

    let record = PersistedPlan {
        plan_id: plan_id.clone(),
        kind,
        created_at: Utc::now(),
        format_version,
        principal: Some(principal),
        author: rocky_core::serve_caller::current().cloned(),
        payload: payload_value,
    };

    let dir = plans_dir(root)?;
    let path = dir.join(format!("{plan_id}.json"));

    let bytes =
        serde_json::to_vec_pretty(&record).context("failed to serialize persisted plan to JSON")?;
    std::fs::write(&path, bytes)
        .with_context(|| format!("failed to write plan to {}", path.display()))?;

    tracing::debug!(
        plan_id = %plan_id,
        path = %path.display(),
        format_version,
        "plan persisted"
    );
    Ok(plan_id)
}

/// Read a plan from `<root>/.rocky/plans/<plan_id>.json`.
///
/// Returns a clear error if the file is missing or the JSON is malformed.
pub fn read_plan(root: &Path, plan_id: &str) -> Result<PersistedPlan> {
    let dir = plans_dir(root)?;
    let path = dir.join(format!("{plan_id}.json"));

    if !path.exists() {
        bail!(
            "plan '{}' not found — no file at {}. \
             Generate a plan first with `rocky compact <model>`, `rocky archive <model>`, \
             or `rocky plan`.",
            plan_id,
            path.display()
        );
    }

    let bytes = std::fs::read(&path)
        .with_context(|| format!("failed to read plan file at {}", path.display()))?;

    let plan: PersistedPlan = serde_json::from_slice(&bytes)
        .with_context(|| format!("plan file at {} is not valid JSON", path.display()))?;

    // Integrity check: the plan_id is the blake3 digest of `{kind, payload}`.
    // Recompute it from the bytes we just parsed and reject the plan if it does
    // not match the requested id (and the stored id). This binds the applied
    // bytes to the reviewed plan id — a plan whose payload was tampered with or
    // truncated-but-still-parseable after it was written no longer matches its
    // filename / stored id, so apply refuses it. (The authoring `principal` is
    // NOT bound — it is advisory; enforcement uses the apply-time runtime
    // principal, so a stored-principal tamper cannot downgrade an agent apply.)
    let recomputed = compute_plan_id(&plan.kind, &plan.payload);
    if recomputed != plan_id || recomputed != plan.plan_id {
        bail!(
            "plan '{}' failed its integrity check: the payload hashes to '{}', \
             which does not match the requested id '{}' (stored id '{}'). \
             The plan file at {} may have been modified after it was written — \
             re-generate the plan and (if AI-authored) re-review it before applying.",
            plan_id,
            recomputed,
            plan_id,
            plan.plan_id,
            path.display()
        );
    }

    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// #1919 follow-up (P1-5): a filesystem without hard links must not stop
    /// `rocky plan`. The key is created directly instead, whole, owner-only.
    #[test]
    fn digest_key_installs_without_hard_links() {
        let tmp = tempfile::tempdir().unwrap();
        let rocky_dir = tmp.path().join(".rocky");
        std::fs::create_dir_all(&rocky_dir).unwrap();
        let path = rocky_dir.join(PLAN_DIGEST_KEY_FILE);
        let hex = "ab".repeat(32);
        let no_links = |_: &Path, _: &Path| -> std::io::Result<()> {
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "hard links are not supported on this filesystem",
            ))
        };
        install_digest_key(&rocky_dir, &path, &hex, no_links).expect("falls back");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), hex);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "the key stays owner-only");
        }
        // A second installer finds the key there and keeps it.
        install_digest_key(&rocky_dir, &path, &"cd".repeat(32), no_links).expect("keeps");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), hex);
        // No temp file is left behind.
        let leftovers: Vec<_> = std::fs::read_dir(&rocky_dir)
            .unwrap()
            .filter_map(std::result::Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    /// #1919 follow-up (P1-5): a project's own `.rocky/.gitignore` that does
    /// not cover the key gets a line for it when a plan creates the key.
    #[test]
    fn digest_key_is_git_ignored_under_a_custom_gitignore() {
        let tmp = tempfile::tempdir().unwrap();
        let rocky_dir = tmp.path().join(".rocky");
        std::fs::create_dir_all(&rocky_dir).unwrap();
        std::fs::write(rocky_dir.join(".gitignore"), "traces/\n").unwrap();
        plan_digest_key(tmp.path(), true).expect("key created");
        let gitignore = std::fs::read_to_string(rocky_dir.join(".gitignore")).unwrap();
        assert!(
            gitignore.lines().any(|l| l == "/plan-digest.key"),
            "{gitignore}"
        );
    }

    #[derive(Serialize)]
    struct DummyPayload {
        model: &'static str,
        statement_count: usize,
        // Mirrors the pattern in CompactOutput / ArchiveOutput: plan_id is
        // absent from what we hash (serialized as None / missing).
    }

    #[test]
    fn round_trip_write_and_read() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "mydb.myschema.orders",
            statement_count: 2,
        };

        let plan_id = write_plan(dir.path(), PlanKind::Compact, &payload)?;
        assert_eq!(plan_id.len(), 64, "blake3 hex is always 64 chars");

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.plan_id, plan_id);
        assert_eq!(plan.kind, PlanKind::Compact);
        assert_eq!(plan.payload["model"], json!("mydb.myschema.orders"));
        assert_eq!(plan.payload["statement_count"], json!(2));
        Ok(())
    }

    /// 🔴 #2b round-trip: a governed plan whose embedded `reviewed_source_schemas`
    /// is NON-EMPTY must survive `read_plan`'s integrity re-hash. The load path
    /// recomputes the `plan_id` from the parsed payload and REFUSES a mismatch
    /// (plan_store integrity check), so a non-canonical snapshot round-trip would
    /// be a refuse-everything for every governed apply that captured schemas. The
    /// snapshot is serde-canonical (name-sorted `BTreeMap`, `TypedColumn` has no
    /// floats), so a successful read proves stability. The creds-free playground
    /// POC captures an EMPTY snapshot (skip-serialized), so this synthesises a
    /// non-empty one directly.
    #[test]
    fn governed_plan_with_source_schema_snapshot_round_trips() -> anyhow::Result<()> {
        use rocky_ir::RockyType;
        use rocky_ir::types::TypedColumn;

        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.m",
            statement_count: 1,
        };
        let caps = EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed: BTreeMap::new(),
            models_fingerprint: Some("fp".to_string()),
            models_only_fingerprint: None,
            config_identity: Some("cfg".to_string()),
            fingerprint_version: CURRENT_FINGERPRINT_VERSION,
            reviewed_source_schemas: Some(BTreeMap::from([(
                "main.src".to_string(),
                vec![
                    TypedColumn {
                        name: "id".to_string(),
                        data_type: RockyType::Int64,
                        nullable: false,
                    },
                    TypedColumn {
                        name: "amt".to_string(),
                        data_type: RockyType::Decimal {
                            precision: 10,
                            scale: 2,
                        },
                        nullable: true,
                    },
                ],
            )])),
            described_source_schemas: BTreeMap::from([(
                "ext.customers".to_string(),
                vec![TypedColumn {
                    name: "customer_id".to_string(),
                    data_type: RockyType::Int64,
                    nullable: false,
                }],
            )]),
        };
        let plan_id = write_plan_governed(
            dir.path(),
            PlanKind::Run,
            &payload,
            PolicyPrincipal::Agent,
            caps.clone(),
        )?;
        // A successful read proves the non-empty snapshot re-hashes to the same
        // `plan_id` (no refuse) and survives the round-trip intact.
        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.plan_id, plan_id);
        assert_eq!(plan.embedded_capabilities(), caps);
        Ok(())
    }

    /// #2635: a plan that described no source leaves `described_source_schemas`
    /// out of its JSON, so its bytes and `plan_id` are those of a plan written
    /// before the field existed. A non-empty map is written and moves the id.
    #[test]
    fn empty_described_source_schemas_are_omitted_and_keep_the_plan_id() -> anyhow::Result<()> {
        use rocky_ir::RockyType;
        use rocky_ir::types::TypedColumn;

        let payload = serde_json::json!({"models": ["fct"]});
        let caps = EmbeddedCapabilities {
            diff_available: true,
            models_fingerprint: Some("fp".to_string()),
            config_identity: Some("cfg".to_string()),
            fingerprint_version: CURRENT_FINGERPRINT_VERSION,
            reviewed_source_schemas: Some(BTreeMap::new()),
            ..Default::default()
        };
        let caps_json = serde_json::to_value(&caps)?;
        assert!(
            caps_json.get("described_source_schemas").is_none(),
            "an empty map must be left out of the JSON: {caps_json}"
        );

        // The id of the same plan as an older binary wrote it: the capability
        // object built by hand, with no `described_source_schemas` key.
        let legacy_caps = serde_json::json!({
            "diff_available": true,
            "changed": {},
            "models_fingerprint": "fp",
            "config_identity": "cfg",
            "fingerprint_version": CURRENT_FINGERPRINT_VERSION,
            "reviewed_source_schemas": {},
        });
        let legacy_payload = payload_with_capabilities(&payload, Some(legacy_caps))?;
        assert_eq!(
            governed_plan_id(&PlanKind::Run, &payload, &caps)?,
            compute_plan_id(&PlanKind::Run, &legacy_payload),
            "an empty described map must not move the plan_id"
        );

        let described = EmbeddedCapabilities {
            described_source_schemas: BTreeMap::from([(
                "ext.customers".to_string(),
                vec![TypedColumn {
                    name: "customer_id".to_string(),
                    data_type: RockyType::Int64,
                    nullable: false,
                }],
            )]),
            ..caps.clone()
        };
        let described_json = serde_json::to_value(&described)?;
        assert_eq!(
            described_json["described_source_schemas"]["ext.customers"][0]["nullable"],
            serde_json::json!(false),
            "a non-empty map is written: {described_json}"
        );
        assert_ne!(
            governed_plan_id(&PlanKind::Run, &payload, &described)?,
            governed_plan_id(&PlanKind::Run, &payload, &caps)?,
            "the described schemas are bound into the plan_id"
        );
        Ok(())
    }

    /// #2635: a plan written before `described_source_schemas` existed reads
    /// back with an empty map, so its apply replays no describe and keeps the
    /// `E012` (the fail-closed side).
    #[test]
    fn a_plan_without_described_source_schemas_reads_back_empty() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = serde_json::json!({"models": ["fct"]});
        let legacy_caps = EmbeddedCapabilities {
            diff_available: true,
            fingerprint_version: CURRENT_FINGERPRINT_VERSION,
            reviewed_source_schemas: Some(BTreeMap::new()),
            ..Default::default()
        };
        let plan_id = write_plan_governed(
            dir.path(),
            PlanKind::Run,
            &payload,
            PolicyPrincipal::Agent,
            legacy_caps,
        )?;
        let plan = read_plan(dir.path(), &plan_id)?;
        assert!(
            plan.payload[POLICY_CAPABILITIES_KEY]
                .get("described_source_schemas")
                .is_none(),
            "the stored plan has no described_source_schemas key"
        );
        assert!(
            plan.embedded_capabilities()
                .described_source_schemas
                .is_empty()
        );
        Ok(())
    }

    /// L3: a persisted plan whose payload is mutated after write (so it no
    /// longer hashes to its filename / stored id) must be rejected by
    /// `read_plan`, not silently applied.
    #[test]
    fn tampered_payload_is_rejected() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.tbl",
            statement_count: 2,
        };
        let plan_id = write_plan(dir.path(), PlanKind::Compact, &payload)?;

        // It reads cleanly before tampering.
        assert!(read_plan(dir.path(), &plan_id).is_ok());

        // Mutate the payload on disk while leaving the JSON valid and the
        // filename + stored plan_id unchanged — exactly the post-review
        // tamper the integrity check must catch.
        let path = dir
            .path()
            .join(".rocky")
            .join("plans")
            .join(format!("{plan_id}.json"));
        let raw = std::fs::read_to_string(&path)?;
        let mut record: serde_json::Value = serde_json::from_str(&raw)?;
        record["payload"]["statement_count"] = json!(999);
        std::fs::write(&path, serde_json::to_vec_pretty(&record)?)?;

        let err = read_plan(dir.path(), &plan_id).expect_err("a tampered plan must be rejected");
        let msg = format!("{err}");
        assert!(
            msg.contains("integrity check"),
            "expected an integrity-check error, got: {msg}"
        );
        Ok(())
    }

    #[test]
    fn same_payload_same_plan_id() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.tbl",
            statement_count: 3,
        };

        let id1 = write_plan(dir.path(), PlanKind::Compact, &payload)?;
        let id2 = write_plan(dir.path(), PlanKind::Compact, &payload)?;
        assert_eq!(id1, id2, "identical payload → identical plan_id");
        Ok(())
    }

    #[test]
    fn different_kinds_different_plan_ids() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.tbl",
            statement_count: 2,
        };

        let id_compact = write_plan(dir.path(), PlanKind::Compact, &payload)?;
        let id_archive = write_plan(dir.path(), PlanKind::Archive, &payload)?;
        let id_run = write_plan(dir.path(), PlanKind::Run, &payload)?;
        let id_replication = write_plan(dir.path(), PlanKind::Replication, &payload)?;
        let id_promote = write_plan(dir.path(), PlanKind::Promote, &payload)?;
        let id_ai = write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;
        assert_ne!(
            id_compact, id_archive,
            "different kinds must produce different plan_ids"
        );
        assert_ne!(
            id_compact, id_run,
            "compact and run must produce different plan_ids"
        );
        assert_ne!(
            id_archive, id_run,
            "archive and run must produce different plan_ids"
        );
        assert_ne!(
            id_run, id_replication,
            "run and replication must produce different plan_ids"
        );
        assert_ne!(
            id_compact, id_replication,
            "compact and replication must produce different plan_ids"
        );
        assert_ne!(
            id_compact, id_promote,
            "compact and promote must produce different plan_ids"
        );
        assert_ne!(
            id_run, id_promote,
            "run and promote must produce different plan_ids"
        );
        // An AI-authored plan and a plain run plan share the same RunPlan
        // payload shape, so the *kind* discriminator is the only thing that
        // makes their digests differ — that's the whole point of the gate.
        assert_ne!(
            id_run, id_ai,
            "run and ai_authored must produce different plan_ids"
        );
        assert_ne!(
            id_compact, id_ai,
            "compact and ai_authored must produce different plan_ids"
        );
        let id_gc = write_plan(dir.path(), PlanKind::Gc, &payload)?;
        assert_ne!(id_run, id_gc, "run and gc must produce different plan_ids");
        assert_ne!(
            id_compact, id_gc,
            "compact and gc must produce different plan_ids"
        );
        Ok(())
    }

    #[test]
    fn ai_authored_kind_round_trip() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.ai_tbl",
            statement_count: 9,
        };

        let plan_id = write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;
        assert_eq!(plan_id.len(), 64);

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, PlanKind::AiAuthored);
        // AI-authored plans persist via the v1 writer (RunPlan payload), so
        // the on-disk format_version stays 1 like the other run-shaped kinds.
        assert_eq!(plan.format_version, 1);
        assert_eq!(plan.payload["model"], serde_json::json!("cat.sc.ai_tbl"));
        assert_eq!(plan.payload["statement_count"], serde_json::json!(9));
        Ok(())
    }

    /// `PlanKind::AiAuthored` serializes to the multi-word wire name
    /// `"ai_authored"` (the variant overrides the enum's `lowercase`
    /// rename with an explicit `serde(rename)`). The apply dispatcher
    /// relies on this for round-trip dispatch.
    #[test]
    fn ai_authored_kind_wire_name() {
        let kind = PlanKind::AiAuthored;
        let json = serde_json::to_string(&kind).unwrap();
        assert_eq!(json, r#""ai_authored""#);
        let parsed: PlanKind = serde_json::from_str(r#""ai_authored""#).unwrap();
        assert_eq!(parsed, PlanKind::AiAuthored);
    }

    #[test]
    fn promote_kind_round_trip() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.branch_tbl",
            statement_count: 7,
        };

        let plan_id = write_plan(dir.path(), PlanKind::Promote, &payload)?;
        assert_eq!(plan_id.len(), 64);

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, PlanKind::Promote);
        assert_eq!(
            plan.payload["model"],
            serde_json::json!("cat.sc.branch_tbl")
        );
        assert_eq!(plan.payload["statement_count"], serde_json::json!(7));
        Ok(())
    }

    #[test]
    fn replication_kind_round_trip() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.replication_table",
            statement_count: 4,
        };

        let plan_id = write_plan(dir.path(), PlanKind::Replication, &payload)?;
        assert_eq!(plan_id.len(), 64);

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, PlanKind::Replication);
        assert_eq!(
            plan.payload["model"],
            serde_json::json!("cat.sc.replication_table")
        );
        assert_eq!(plan.payload["statement_count"], serde_json::json!(4));
        Ok(())
    }

    /// `PlanKind::Replication` serializes to the snake_case wire name
    /// `"replication"`, mirroring the other variants. The dispatcher in
    /// `commands::apply` relies on this for round-trip dispatch.
    #[test]
    fn replication_kind_wire_name() {
        let kind = PlanKind::Replication;
        let json = serde_json::to_string(&kind).unwrap();
        assert_eq!(json, r#""replication""#);
        let parsed: PlanKind = serde_json::from_str(r#""replication""#).unwrap();
        assert_eq!(parsed, PlanKind::Replication);
    }

    #[test]
    fn run_kind_round_trip() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.tbl",
            statement_count: 5,
        };

        let plan_id = write_plan(dir.path(), PlanKind::Run, &payload)?;
        assert_eq!(plan_id.len(), 64);

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, PlanKind::Run);
        assert_eq!(plan.payload["model"], serde_json::json!("cat.sc.tbl"));
        assert_eq!(plan.payload["statement_count"], serde_json::json!(5));
        Ok(())
    }

    /// The `Promote` kind's *default* principal is `Human`
    /// (`default_principal_for_kind`) — which is exactly why FIX 2 threads an
    /// explicit principal through the production `build_promote_plan_inner`
    /// call site. The end-to-end proof that an agent-invoked promote *persists*
    /// `Agent` drives that real call site in
    /// `commands::branch::tests::build_promote_plan_inner_stamps_agent_principal`.
    #[test]
    fn promote_kind_default_principal_is_human() {
        assert_eq!(
            super::default_principal_for_kind(&PlanKind::Promote),
            PolicyPrincipal::Human
        );
    }

    #[test]
    fn plan_kind_display() {
        assert_eq!(PlanKind::Compact.to_string(), "compact");
        assert_eq!(PlanKind::Archive.to_string(), "archive");
        assert_eq!(PlanKind::Run.to_string(), "run");
        assert_eq!(PlanKind::Replication.to_string(), "replication");
        assert_eq!(PlanKind::Promote.to_string(), "promote");
        assert_eq!(PlanKind::AiAuthored.to_string(), "ai_authored");
        assert_eq!(PlanKind::Backfill.to_string(), "backfill");
        assert_eq!(PlanKind::Gc.to_string(), "gc");
        assert_eq!(PlanKind::Restore.to_string(), "restore");
    }

    /// A `gc` plan stamps the invoker principal (via `write_plan_with_principal`)
    /// and round-trips it back, with no capability-embed on the payload.
    #[test]
    fn gc_kind_round_trip_stamps_principal() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = serde_json::json!({"evictions": [], "total_bytes": 0});
        let plan_id =
            write_plan_with_principal(dir.path(), PlanKind::Gc, &payload, PolicyPrincipal::Agent)?;
        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, PlanKind::Gc);
        assert_eq!(plan.principal, Some(PolicyPrincipal::Agent));
        // No capability-embed for a gc plan (uniform `gc` capability at apply).
        assert!(!plan.embedded_capabilities().diff_available);
        assert!(plan.embedded_capabilities().changed.is_empty());
        Ok(())
    }

    #[test]
    fn missing_plan_returns_clear_error() {
        let dir = tempfile::tempdir().unwrap();
        let err = read_plan(dir.path(), "deadbeef".repeat(8).as_str()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("not found"),
            "error should mention 'not found', got: {msg}"
        );
    }

    // ---------- agent-policy principal + embedded-capability (capability-embed / seam 1) ----------

    /// 🔴 The load-bearing safety invariant: a legacy `ai_authored` plan file
    /// with NO `principal` field must resolve to `agent`, never `human` —
    /// otherwise a legacy AI plan would evaluate as a human and apply
    /// unreviewed once the hardcoded gate becomes rule-driven.
    #[test]
    fn legacy_ai_authored_plan_with_no_principal_resolves_to_agent() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plans_dir = dir.path().join(".rocky").join("plans");
        std::fs::create_dir_all(&plans_dir)?;
        let payload = serde_json::json!({"models": ["db.s.t"]});
        let plan_id = compute_plan_id(&PlanKind::AiAuthored, &payload);
        // A pre-policy-plane plan file: kind = ai_authored, NO principal key at all.
        let legacy = serde_json::json!({
            "plan_id": plan_id,
            "kind": "ai_authored",
            "created_at": "2026-05-15T12:34:56Z",
            "payload": payload,
        });
        std::fs::write(
            plans_dir.join(format!("{plan_id}.json")),
            serde_json::to_vec_pretty(&legacy)?,
        )?;

        let plan = read_plan(dir.path(), &plan_id)?;
        assert!(
            plan.principal.is_none(),
            "legacy file has no stamped principal"
        );
        assert_eq!(
            plan.resolved_principal(),
            PolicyPrincipal::Agent,
            "an unstamped ai_authored plan MUST resolve to agent, never human"
        );
        Ok(())
    }

    /// #2284: a `gc` plan with no stamp resolves to `agent` by kind, so an
    /// unattended gc cannot escape an agent-scoped policy rule.
    #[test]
    fn unstamped_gc_plan_resolves_to_agent() {
        let plan = PersistedPlan {
            author: None,
            plan_id: "x".to_string(),
            kind: PlanKind::Gc,
            created_at: Utc::now(),
            format_version: 1,
            principal: None,
            payload: serde_json::json!({}),
        };
        assert_eq!(plan.resolved_principal(), PolicyPrincipal::Agent);
        assert_eq!(
            plan.enforcement_principal(PolicyPrincipal::Human),
            PolicyPrincipal::Agent
        );
    }

    /// A legacy non-AI plan (e.g. a `run` plan) with no principal resolves to
    /// `human` — humans are never gated in v0, so this is the safe default for
    /// the plan kinds that predate agent authorship.
    #[test]
    fn legacy_run_plan_with_no_principal_resolves_to_human() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plans_dir = dir.path().join(".rocky").join("plans");
        std::fs::create_dir_all(&plans_dir)?;
        let payload = serde_json::json!({"models": ["db.s.t"]});
        let plan_id = compute_plan_id(&PlanKind::Run, &payload);
        let legacy = serde_json::json!({
            "plan_id": plan_id,
            "kind": "run",
            "created_at": "2026-05-15T12:34:56Z",
            "payload": payload,
        });
        std::fs::write(
            plans_dir.join(format!("{plan_id}.json")),
            serde_json::to_vec_pretty(&legacy)?,
        )?;

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.resolved_principal(), PolicyPrincipal::Human);
        Ok(())
    }

    /// 🔴 B regression: enforcement uses the apply-time RUNTIME principal +
    /// kind, NOT the stored (tamperable) field. Pre-fix (`resolved_principal`)
    /// read the stored stamp, so a stored-agent Run plan was agent-gated
    /// regardless of who applied — and a downgraded stored field could escape.
    #[test]
    fn enforcement_principal_uses_runtime_and_kind_not_the_stored_field() {
        fn plan(kind: PlanKind, stored: Option<PolicyPrincipal>) -> PersistedPlan {
            PersistedPlan {
                author: None,
                plan_id: "x".to_string(),
                kind,
                created_at: Utc::now(),
                format_version: 1,
                principal: stored,
                payload: serde_json::json!({}),
            }
        }
        // Tamper-proof: an AGENT applier gates as agent regardless of the stored
        // field (even a human-stamped or unstamped Run plan).
        assert_eq!(
            plan(PlanKind::Run, Some(PolicyPrincipal::Human))
                .enforcement_principal(PolicyPrincipal::Agent),
            PolicyPrincipal::Agent,
            "an agent running apply is gated as agent regardless of the plan file"
        );
        // Human vouches: a human applying a Run plan resolves to human — even
        // when the stored field says agent (stored is advisory, not consulted).
        assert_eq!(
            plan(PlanKind::Run, Some(PolicyPrincipal::Agent))
                .enforcement_principal(PolicyPrincipal::Human),
            PolicyPrincipal::Human,
            "a human applier of a Run plan resolves to human (stored agent ignored)"
        );
        // Kind-forcing: an AiAuthored / Backfill plan is agent by KIND even when
        // a human applies it.
        for kind in [PlanKind::AiAuthored, PlanKind::Backfill, PlanKind::Gc] {
            assert_eq!(
                plan(kind.clone(), Some(PolicyPrincipal::Human))
                    .enforcement_principal(PolicyPrincipal::Human),
                PolicyPrincipal::Agent,
                "{kind} is agent by kind even when a human applies it"
            );
        }
        // Normal: a human applying a plain human Run plan → human.
        assert_eq!(
            plan(PlanKind::Run, None).enforcement_principal(PolicyPrincipal::Human),
            PolicyPrincipal::Human
        );
    }

    /// `write_plan` stamps the kind-derived principal explicitly: an
    /// `ai_authored` plan is stamped `agent`, a `run` plan `human`.
    #[test]
    fn write_plan_stamps_kind_derived_principal() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "db.s.t",
            statement_count: 1,
        };
        let ai_id = write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;
        let run_id = write_plan(dir.path(), PlanKind::Run, &payload)?;
        assert_eq!(
            read_plan(dir.path(), &ai_id)?.principal,
            Some(PolicyPrincipal::Agent)
        );
        assert_eq!(
            read_plan(dir.path(), &run_id)?.principal,
            Some(PolicyPrincipal::Human)
        );
        Ok(())
    }

    /// 🔴 B regression: the authoring principal is bound into the plan_id
    /// integrity digest. Tampering a written agent plan's `principal` down to
    /// `human` (to drop agent-scoped denies/freezes) — while keeping the
    /// filename/plan_id — must fail the integrity check on read. Pre-fix the
    /// digest covered only `{kind, payload}`, so the tamper passed and the plan
    /// resolved to an ungated `human`.
    /// The authoring `principal` rides OUTSIDE the `plan_id` digest (it is not
    /// an authorization boundary): a plan and its principal-stripped copy share
    /// the same id, so stripping the field does not invalidate the plan. (The
    /// tamper is neutralised at enforcement time by evaluating the apply-time
    /// runtime principal, not this field — see the apply-seam tests.)
    #[test]
    fn principal_is_outside_the_plan_id_digest() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = serde_json::json!({"branch_name": "b", "targets": []});
        let agent_id = write_plan_with_principal(
            dir.path(),
            PlanKind::Promote,
            &payload,
            PolicyPrincipal::Agent,
        )?;
        let human_id = write_plan_with_principal(
            dir.path(),
            PlanKind::Promote,
            &payload,
            PolicyPrincipal::Human,
        )?;
        assert_eq!(
            agent_id, human_id,
            "principal is advisory, outside the digest — same payload ⇒ same id"
        );
        Ok(())
    }

    /// The author rides outside the digest too: a plan that names one still
    /// reads, a plan that names nobody has no such field, and a value this
    /// binary cannot read is no author, not an unreadable plan.
    #[test]
    fn author_is_outside_the_plan_id_digest() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let id = write_plan(
            dir.path(),
            PlanKind::Run,
            &serde_json::json!({"models": []}),
        )?;
        let path = dir.path().join(format!(".rocky/plans/{id}.json"));
        let mut stored: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        assert!(stored.get("author").is_none(), "{stored}");
        for (source, read) in [("serve_token", Some("alice")), ("from_the_future", None)] {
            stored["author"] =
                serde_json::json!({"id": "alice", "source": source, "token_id": "alice-1"});
            std::fs::write(&path, serde_json::to_vec(&stored)?)?;
            let plan = read_plan(dir.path(), &id)?;
            assert_eq!(
                plan.author.as_ref().map(|a| a.id.as_str()),
                read,
                "{source}"
            );
        }
        Ok(())
    }

    /// A governed write embeds the capability classification in the payload
    /// (so it rides inside `plan_id`), stamps the given principal outside the
    /// hash, and round-trips back through `embedded_capabilities`.
    #[test]
    fn write_plan_governed_embeds_capabilities_in_plan_id() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = serde_json::json!({"models": ["bronze_events"]});

        let mut caps = EmbeddedCapabilities {
            diff_available: true,
            ..Default::default()
        };
        caps.changed.insert(
            "bronze_events".to_string(),
            PolicyCapability::SchemaChangeAdditive,
        );

        let governed_id = write_plan_governed(
            dir.path(),
            PlanKind::AiAuthored,
            &payload,
            PolicyPrincipal::Agent,
            caps.clone(),
        )?;
        // The same payload written UNgoverned hashes differently — the embedded
        // capability is part of the reviewed artifact's id.
        let plain_id = write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;
        assert_ne!(
            governed_id, plain_id,
            "embedding capabilities must change the plan_id"
        );

        let plan = read_plan(dir.path(), &governed_id)?;
        assert_eq!(plan.principal, Some(PolicyPrincipal::Agent));
        assert_eq!(plan.embedded_capabilities(), caps);
        Ok(())
    }

    /// 🔴 FIX 3 regression: a no-change plan (`diff_available = true`, empty
    /// `changed`) that still names planned models must synthesize a touched set
    /// under the bare `apply` verb — the plan executes those models, so its
    /// execution stays governed. Pre-fix `touched()` returned an EMPTY map
    /// here, which the apply seam short-circuited to `Allow`, letting a
    /// no-change agent plan execute past a `deny agent apply` rule or a freeze.
    #[test]
    fn no_change_plan_touches_planned_models_under_apply() {
        let caps = EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed: BTreeMap::new(),
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            reviewed_source_schemas: None,
            described_source_schemas: BTreeMap::new(),
        };
        let touched = caps.touched(&["stg_orders".to_string(), "fct_sales".to_string()]);
        assert_eq!(
            touched.get("stg_orders"),
            Some(&PolicyCapability::Apply),
            "a no-change plan must still gate each planned model under `apply`"
        );
        assert_eq!(touched.get("fct_sales"), Some(&PolicyCapability::Apply));
        assert_eq!(touched.len(), 2);
    }

    /// A genuine no-op — no planned models at all — stays empty (nothing to
    /// execute, nothing to gate).
    #[test]
    fn no_planned_models_touches_nothing() {
        let caps = EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed: BTreeMap::new(),
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            reviewed_source_schemas: None,
            described_source_schemas: BTreeMap::new(),
        };
        assert!(caps.touched(&[]).is_empty());
    }

    /// 🔴 D4-analog on the run side: a changed executable model is gated under
    /// its classification, and an UNCHANGED-but-executing sibling is still gated
    /// under the bare `apply` verb — so a `deny agent apply { models = [...] }`
    /// (or freeze) targeting the unchanged sibling fires instead of the sibling
    /// re-materializing ungated. A `schema_change.*` refinement, however, only
    /// matches the model that actually changed.
    #[test]
    fn changed_and_unchanged_executing_models_are_both_gated() {
        let mut changed = BTreeMap::new();
        changed.insert(
            "stg_orders".to_string(),
            PolicyCapability::SchemaChangeAdditive,
        );
        let caps = EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed,
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            reviewed_source_schemas: None,
            described_source_schemas: BTreeMap::new(),
        };
        let touched = caps.touched(&["stg_orders".to_string(), "fct_sales".to_string()]);
        assert_eq!(
            touched.get("stg_orders"),
            Some(&PolicyCapability::SchemaChangeAdditive),
            "the changed model keeps its refined classification"
        );
        assert_eq!(
            touched.get("fct_sales"),
            Some(&PolicyCapability::Apply),
            "the unchanged-but-executing sibling is gated under `apply`, not dropped"
        );
    }

    /// A change to a model that will NOT execute is not gated (D1 direction b).
    #[test]
    fn change_to_a_non_executing_model_is_not_gated() {
        let mut changed = BTreeMap::new();
        changed.insert(
            "customers".to_string(),
            PolicyCapability::SchemaChangeBreaking,
        );
        let caps = EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed,
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            reviewed_source_schemas: None,
            described_source_schemas: BTreeMap::new(),
        };
        // Only `orders` executes; the change to the non-executing `customers`
        // is absent from the touched set.
        let touched = caps.touched(&["orders".to_string()]);
        assert_eq!(touched.get("orders"), Some(&PolicyCapability::Apply));
        assert!(!touched.contains_key("customers"));
    }

    /// A plan with no embed yields the fail-closed default:
    /// `diff_available = false`, empty `changed`.
    #[test]
    fn embedded_capabilities_absent_fails_closed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "db.s.t",
            statement_count: 1,
        };
        let plan_id = write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;
        let plan = read_plan(dir.path(), &plan_id)?;
        let caps = plan.embedded_capabilities();
        assert!(!caps.diff_available, "no embed ⇒ fail closed");
        assert!(caps.changed.is_empty());
        Ok(())
    }

    #[test]
    fn compute_plan_id_is_64_hex_chars() {
        let id = compute_plan_id(&PlanKind::Compact, &json!({"foo": "bar"}));
        assert_eq!(id.len(), 64);
        assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn created_at_is_populated() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "x.y.z",
            statement_count: 1,
        };
        let id = write_plan(dir.path(), PlanKind::Archive, &payload)?;
        let plan = read_plan(dir.path(), &id)?;
        // created_at must be a valid, recent timestamp
        let elapsed = Utc::now()
            .signed_duration_since(plan.created_at)
            .num_seconds();
        assert!(
            (0..5).contains(&elapsed),
            "created_at should be within 5s of now, got {elapsed}s ago"
        );
        Ok(())
    }

    // ---------- Phase C — format_version tagging (C-5 / C-7) ----------

    #[test]
    fn write_plan_tags_format_version_one() -> anyhow::Result<()> {
        // `write_plan` always tags the persisted record with
        // `format_version = 1`. Production callers after C-7 are
        // `Run` / `Replication` / `Promote` (whose payloads were
        // never inline-SQL envelopes). The `PlanKind::Compact` here
        // is a fabricated-on-disk plan used by the apply-side test
        // that the compact-apply dispatch rejects v1 compact plans
        // with the migration error.
        let dir = tempfile::tempdir()?;
        let payload = DummyPayload {
            model: "cat.sc.tbl",
            statement_count: 2,
        };
        let id = write_plan(dir.path(), PlanKind::Compact, &payload)?;
        let plan = read_plan(dir.path(), &id)?;
        assert_eq!(plan.format_version, 1);
        Ok(())
    }

    #[test]
    fn write_plan_v2_tags_format_version_two() -> anyhow::Result<()> {
        // `write_plan_v2` tags the persisted record with
        // `format_version = 2`. This is the only loadable shape for
        // `Compact` / `Archive` plans after C-7; the apply path uses
        // the tag to dispatch into the IR-regeneration arm.
        let dir = tempfile::tempdir()?;
        let payload = serde_json::json!({
            "target_table": "cat.sc.tbl",
            "target_size_mb": 256,
            "vacuum_retention_hours": 168
        });
        let id = write_plan_v2(dir.path(), PlanKind::Compact, &payload)?;
        let plan = read_plan(dir.path(), &id)?;
        assert_eq!(plan.format_version, 2);
        // Payload bytes are the v2-shape JSON (no `purpose` / `sql`
        // fields anywhere) — sanity check that the v2 writer round-trips
        // the IR payload verbatim.
        assert_eq!(
            plan.payload["target_table"],
            serde_json::json!("cat.sc.tbl")
        );
        assert!(plan.payload.get("statements").is_none());
        Ok(())
    }

    #[test]
    fn read_plan_defaults_format_version_to_one_for_legacy_files() -> anyhow::Result<()> {
        // Backward-compat: a plan file written by a pre-C-5 binary has no
        // `format_version` field. `#[serde(default)]` must surface that
        // file as `format_version = 1` so it parses cleanly. After C-7
        // the per-kind apply dispatch (compact/archive) rejects these
        // files with a migration error — but the reader itself is
        // format-agnostic, so this round-trip stays load-clean for
        // tests + diagnostics + future migration tooling.
        let dir = tempfile::tempdir()?;
        let plans_dir = dir.path().join(".rocky").join("plans");
        std::fs::create_dir_all(&plans_dir)?;
        // Use a hash-consistent plan_id for the payload so the integrity check
        // passes — this test exercises the `format_version` default, not a
        // tamper case. (Pre-integrity-check this used a fabricated all-`a` id.)
        let payload = serde_json::json!({"dummy": true});
        let plan_id = compute_plan_id(&PlanKind::Compact, &payload);
        let legacy_json = serde_json::json!({
            "plan_id": plan_id,
            "kind": "compact",
            "created_at": "2026-05-15T12:34:56Z",
            "payload": payload
        });
        std::fs::write(
            plans_dir.join(format!("{plan_id}.json")),
            serde_json::to_vec_pretty(&legacy_json)?,
        )?;

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.format_version, 1);
        assert_eq!(plan.kind, PlanKind::Compact);
        Ok(())
    }

    /// Every field at its default — the shape the golden ids below are
    /// taken over. Shared with `the_idempotency_key_alone_moves_the_plan_id`
    /// so the two cannot drift apart silently; a new `RunPlan` field
    /// breaks this literal at compile time.
    fn minimal_run_plan() -> crate::output::RunPlan {
        crate::output::RunPlan {
            filter: None,
            pipeline: None,
            model: None,
            branch: None,
            partition: None,
            partition_from: None,
            partition_to: None,
            latest: false,
            missing: false,
            lookback: None,
            parallel: 1,
            run_all: false,
            env: None,
            models_dir: None,
            resume: None,
            resume_latest: false,
            shadow: false,
            shadow_suffix: None,
            shadow_schema: None,
            dag: false,
            idempotency_key: None,
            governance_override: None,
            models: Vec::new(),
            execution_layers: Vec::new(),
            product_id: None,
            spec_digest: None,
            intent: None,
        }
    }

    /// Digest-stability golden (FF-WP1): a `RunPlan` that does not use the
    /// optional product-identity fields must serialize to byte-identical JSON —
    /// and therefore hash to the identical `plan_id` — as it did before those
    /// fields existed. Every pre-existing plan id, and every id for a plan
    /// authored without product identity, stays stable.
    ///
    /// The golden strings below were captured from the tree BEFORE the fields
    /// were added (same literals, minus the two new `None`s). If this test
    /// fails, a serialization-affecting change to `RunPlan` has broken plan-id
    /// stability for existing plans — that is a release blocker, not a
    /// fixture to refresh.
    #[test]
    fn run_plan_without_product_fields_keeps_legacy_bytes_and_plan_id() -> anyhow::Result<()> {
        fn baseline() -> crate::output::RunPlan {
            minimal_run_plan()
        }

        const GOLDEN_MINIMAL_JSON: &str = "{\"latest\":false,\"missing\":false,\"parallel\":1,\
             \"run_all\":false,\"resume_latest\":false,\"shadow\":false,\"dag\":false}";
        const GOLDEN_MINIMAL_PLAN_ID: &str =
            "e080be757638e10dfb65156f12342ee5b9b20f82b43468a37ffdd384949ec919";

        let minimal = baseline();
        assert_eq!(
            serde_json::to_string(&minimal)?,
            GOLDEN_MINIMAL_JSON,
            "an unset-product RunPlan must serialize byte-identically to the pre-change shape"
        );
        let dir = tempfile::tempdir()?;
        assert_eq!(
            write_plan(dir.path(), PlanKind::Run, &minimal)?,
            GOLDEN_MINIMAL_PLAN_ID,
            "the plan_id over the legacy bytes must not move"
        );

        // A representative populated plan (model selection + informational
        // model list — the shape `propose` writes) pins the field ordering
        // around the insertion point too.
        let populated = crate::output::RunPlan {
            model: Some("orders".to_string()),
            idempotency_key: Some("key-1".to_string()),
            models: vec!["orders".to_string()],
            execution_layers: vec![vec!["orders".to_string()]],
            ..baseline()
        };
        const GOLDEN_POPULATED_JSON: &str = "{\"model\":\"orders\",\"latest\":false,\
             \"missing\":false,\"parallel\":1,\"run_all\":false,\"resume_latest\":false,\
             \"shadow\":false,\"dag\":false,\"idempotency_key\":\"key-1\",\
             \"models\":[\"orders\"],\"execution_layers\":[[\"orders\"]]}";
        const GOLDEN_POPULATED_PLAN_ID: &str =
            "c193d5e0d41fd2b47197dec5f6b2c5e3b0e108a83d06b15a6c13583c96a31b77";
        assert_eq!(serde_json::to_string(&populated)?, GOLDEN_POPULATED_JSON);
        assert_eq!(
            write_plan(dir.path(), PlanKind::Run, &populated)?,
            GOLDEN_POPULATED_PLAN_ID,
        );

        // The discriminating half: SETTING the product fields must move the
        // id — the hash binds the product identity, it does not ignore it.
        let product_bound = crate::output::RunPlan {
            product_id: Some("product:revenue_daily".to_string()),
            spec_digest: Some("sha256:aaaa".to_string()),
            ..baseline()
        };
        let bound_id = write_plan(dir.path(), PlanKind::Run, &product_bound)?;
        assert_ne!(
            bound_id, GOLDEN_MINIMAL_PLAN_ID,
            "a product-bound plan must hash to a different id than its unbound twin"
        );

        // RV2-P1: the stated intent is in the hashed payload too. Unset, it
        // is absent from the bytes (the goldens above); set, it moves the id.
        let intent_bound = crate::output::RunPlan {
            intent: Some(crate::output::PlanIntent::Refactor),
            ..baseline()
        };
        assert!(serde_json::to_string(&intent_bound)?.contains("\"intent\":\"refactor\""));
        assert_ne!(
            write_plan(dir.path(), PlanKind::Run, &intent_bound)?,
            GOLDEN_MINIMAL_PLAN_ID,
            "an intent-bound plan must hash to a different id than its unbound twin"
        );
        Ok(())
    }

    /// Two plans that differ ONLY by `idempotency_key` must hash to
    /// different ids.
    ///
    /// This is load-bearing outside the plan store. The fulfillment loop
    /// derives its key as `<product_id>@<spec_digest>@<journal_seq+1>`,
    /// and a review marker is a file named for the plan id — so "a repair
    /// always produces a NEW proposal a human must review" holds only
    /// because the key rides INSIDE the hashed payload. Without that, a
    /// repair round that converged on byte-identical SQL would recompute
    /// the id of a plan the human already approved, and the stale marker
    /// would wave the re-apply through with no fresh review.
    ///
    /// `run_plan_without_product_fields_keeps_legacy_bytes_and_plan_id`
    /// pins the serialized bytes, but its populated case varies four
    /// fields at once, so it cannot tell which one moved the id. This one
    /// isolates the key.
    #[test]
    fn the_idempotency_key_alone_moves_the_plan_id() -> anyhow::Result<()> {
        let base = crate::output::RunPlan {
            model: Some("orders".to_string()),
            product_id: Some("product:revenue_daily".to_string()),
            spec_digest: Some("sha256:aaaa".to_string()),
            ..minimal_run_plan()
        };
        let first = crate::output::RunPlan {
            idempotency_key: Some("product:revenue_daily@sha256:aaaa@7".to_string()),
            ..base.clone()
        };
        let repaired = crate::output::RunPlan {
            idempotency_key: Some("product:revenue_daily@sha256:aaaa@19".to_string()),
            ..base.clone()
        };

        let dir = tempfile::tempdir()?;
        let first_id = write_plan(dir.path(), PlanKind::Run, &first)?;
        let repaired_id = write_plan(dir.path(), PlanKind::Run, &repaired)?;
        assert_ne!(
            first_id, repaired_id,
            "same product, same spec, same SQL, later journal position — the id must still move, \
             or a repair inherits the earlier plan's approval marker"
        );

        // And the key is what did it: with the key back to identical, the
        // otherwise-identical plan hashes the same.
        let same_again = crate::output::RunPlan {
            idempotency_key: Some("product:revenue_daily@sha256:aaaa@7".to_string()),
            ..base
        };
        assert_eq!(
            write_plan(dir.path(), PlanKind::Run, &same_again)?,
            first_id,
            "the id is a pure function of the payload; only the key differed above"
        );
        Ok(())
    }

    #[test]
    fn write_plan_and_write_plan_v2_yield_distinct_plan_ids() -> anyhow::Result<()> {
        // The two writers serialize different payload bytes for the
        // same logical plan, so the blake3 digest — and the on-disk
        // filename — disambiguate the formats. The `write_plan`
        // (v1-tagged) compact plan in this test is a fabricated-on-disk
        // shape used to drive the apply-side rejection test; production
        // compact callers go through `write_plan_v2` only.
        let dir = tempfile::tempdir()?;
        let v1_payload = DummyPayload {
            model: "cat.sc.tbl",
            statement_count: 2,
        };
        let v2_payload = serde_json::json!({
            "target_table": "cat.sc.tbl",
            "target_size_mb": 256,
            "vacuum_retention_hours": 168
        });
        let v1_id = write_plan(dir.path(), PlanKind::Compact, &v1_payload)?;
        let v2_id = write_plan_v2(dir.path(), PlanKind::Compact, &v2_payload)?;
        assert_ne!(
            v1_id, v2_id,
            "different payload shapes must hash to different plan_ids"
        );
        Ok(())
    }
}
