//! `rocky export-openapi <path>` — generate an OpenAPI 3.1 document for the
//! `rocky serve` HTTP API.
//!
//! The document is assembled from two sources, both already in the binary:
//!
//! - **`components/schemas`** is hoisted from the same in-process JSON Schema
//!   registry that backs `rocky export-schemas`
//!   ([`super::export_schemas::schemas`]). Each registered schema is a
//!   standalone Draft-07 document with its own `definitions` and
//!   `#/definitions/…` refs; this generator relocates every definition into one
//!   shared `components/schemas` map, deduplicates the types that appear in
//!   more than one document (`AdapterConfig` and friends), and rewrites every
//!   `#/definitions/X` pointer to `#/components/schemas/X`.
//! - **`paths`** is built from a route table that mirrors the axum router in
//!   [`crate::api`]. The paths are not derivable from the schemas, so the table
//!   is maintained here and pinned against drift by a test that compares it to
//!   [`crate::api::api_v1_routes`].
//!
//! The result is validated against the embedded OpenAPI 3.1 meta-schema (via
//! `boon`, offline, no network) and against a "every `$ref` resolves" check
//! before it is written, so a broken document can never be emitted.
//!
//! This command emits an OpenAPI document, not a `--output json` payload, so it
//! is deliberately **not** registered in [`super::export_schemas::schemas`] and
//! does not feed the Pydantic / TypeScript / fixture codegen cascade. Its own
//! drift is guarded by `codegen-drift.yml` diffing the committed artifact.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use rocky_core::schema_gen::draft07_schema_for;
use serde_json::{Map, Value, json};

use super::export_schemas::schemas;
use crate::api::JobRequest;

/// The embedded OpenAPI 3.1 meta-schema (OAS `2022-10-07` revision), used to
/// validate the generated document offline. It is a self-contained JSON Schema
/// 2020-12 document (its only external reference is the standard 2020-12
/// `$schema`, which `boon` bundles), so validation needs no network access.
const OAS_31_METASCHEMA: &str = include_str!("oas-3.1-schema.json");

/// Resource id under which the meta-schema is registered with `boon`.
const OAS_31_METASCHEMA_ID: &str = "https://spec.openapis.org/oas/3.1/schema/2022-10-07";

/// The `/api/v1` **contract** version, deliberately independent of the engine
/// release version. The document describes the shape of the `v1` surface;
/// embedders read the live engine version at runtime from `GET /api/v1/meta`.
/// Keeping this stable means a routine engine version bump does not churn the
/// committed artifact and trip the drift gate.
const API_VERSION: &str = "1.0.0";

/// Generate the OpenAPI 3.1 document, validate it, and write it to `output_path`.
///
/// # Errors
///
/// Returns an error when a component-name collision is detected (two
/// structurally different types sharing a schema name), when the assembled
/// document fails OpenAPI 3.1 meta-schema validation, when any `$ref` dangles,
/// or when the file cannot be written.
pub fn export_openapi(output_path: &Path) -> Result<()> {
    let doc = build_document()?;
    validate_document(&doc).context("validating the generated OpenAPI document")?;

    if let Some(parent) = output_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    let pretty = serde_json::to_string_pretty(&doc).context("serializing OpenAPI document")?;
    std::fs::write(output_path, pretty + "\n")
        .with_context(|| format!("writing {}", output_path.display()))?;
    println!("wrote {}", output_path.display());
    Ok(())
}

/// Assemble the full OpenAPI 3.1 document (deterministically).
fn build_document() -> Result<Value> {
    let components = build_components()?;
    let paths = build_paths();

    Ok(json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Rocky Engine API",
            "version": API_VERSION,
            "description":
                "HTTP surface exposed by `rocky serve` under `/api/v1`. The \
                 canonical read routes return the same typed payloads as the \
                 corresponding `rocky <verb> --output json` command, byte for \
                 byte. Mutating work (`run`, `plan`, `apply`) is submitted as a \
                 job and polled. This document describes the `v1` contract \
                 shape; read the live engine version, schema-set hash, and \
                 available routes at runtime from `GET /api/v1/meta`.",
            "license": { "name": "Apache-2.0", "identifier": "Apache-2.0" }
        },
        "externalDocs": {
            "description": "Embedding Rocky guide",
            "url": "https://rocky-data.dev/guides/embedding/"
        },
        "servers": [
            {
                "url": "http://127.0.0.1:8080",
                "description":
                    "Default `rocky serve` bind (loopback only). A non-loopback \
                     host requires a bearer token."
            }
        ],
        "security": [ { "bearerAuth": [] } ],
        "paths": paths,
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description":
                        "Optional shared-secret bearer token. Required on every \
                         route except `GET /api/v1/health` when the server is \
                         started with a token (mandatory for a non-loopback bind)."
                }
            },
            "schemas": Value::Object(components.into_iter().collect())
        }
    }))
}

// --- components/schemas assembly ---

/// Hoist every registered schema's root and `definitions` into one shared,
/// deduplicated `components/schemas` map, then rewrite all `#/definitions/…`
/// pointers to `#/components/schemas/…`.
///
/// Uses a [`BTreeMap`] throughout so the output is byte-stable across runs
/// (the drift gate depends on it).
fn build_components() -> Result<BTreeMap<String, Value>> {
    let mut components: BTreeMap<String, Value> = BTreeMap::new();

    // The registered `--output json` payload schemas.
    for (export_name, schema) in schemas() {
        hoist_schema(export_name, schema, &mut components)?;
    }

    // The job-submission request body. `JobRequest` derives `JsonSchema` but is
    // intentionally not in the export-schemas registry (it is a request input,
    // not a `--output json` payload), so it is added here directly.
    let job_request = draft07_schema_for::<JobRequest>();
    hoist_schema("job_request", job_request, &mut components)?;

    // Draft-07 → OpenAPI 3.1 (JSON Schema 2020-12) bridge: relocate refs, strip
    // the Draft-07 `$schema` marker, and convert Draft-07 tuple validation
    // (`items: [schema, …]`) to 2020-12 `prefixItems`. Type arrays such as
    // `["string", "null"]`, `allOf`/`anyOf`/`oneOf`, `format`, and numeric
    // bounds are all already valid 2020-12, so they pass through unchanged.
    for schema in components.values_mut() {
        bridge_dialect(schema);
    }

    Ok(components)
}

/// Split one standalone schema document into its named components and merge them
/// into `components`, deduplicating on the way.
///
/// The root type becomes a component keyed by its `title` (the Rust struct
/// name); every entry under `definitions` becomes a component keyed by its
/// definition name.
fn hoist_schema(
    export_name: &str,
    mut schema: Value,
    components: &mut BTreeMap<String, Value>,
) -> Result<()> {
    let obj = schema
        .as_object_mut()
        .with_context(|| format!("schema `{export_name}` is not a JSON object"))?;

    // Pull out the nested definitions before we treat the remainder as the root.
    if let Some(Value::Object(defs)) = obj.remove("definitions") {
        for (name, def) in defs {
            insert_component(components, &name, def)
                .with_context(|| format!("hoisting definition `{name}` from `{export_name}`"))?;
        }
    }

    let title = obj
        .get("title")
        .and_then(Value::as_str)
        .with_context(|| format!("schema `{export_name}` has no `title` to key its component"))?
        .to_string();
    insert_component(components, &title, schema)
        .with_context(|| format!("hoisting root of `{export_name}`"))?;
    Ok(())
}

/// Insert one named component, deduplicating against any prior insertion.
///
/// The same Rust type appears both as a titled root (in its own schema file)
/// and as an untitled `definitions` entry (embedded in another file); to make
/// those compare equal, the top-level `title` and Draft-07 `$schema` markers
/// are stripped before storing. A genuine collision — the same name mapping to
/// two structurally different schemas — is a hard error rather than a silent
/// overwrite.
fn insert_component(
    components: &mut BTreeMap<String, Value>,
    name: &str,
    mut schema: Value,
) -> Result<()> {
    if let Some(obj) = schema.as_object_mut() {
        obj.remove("title");
        obj.remove("$schema");
    }
    match components.get(name) {
        None => {
            components.insert(name.to_string(), schema);
            Ok(())
        }
        Some(existing) if *existing == schema => Ok(()),
        Some(_) => bail!(
            "component name collision for `{name}`: two structurally different \
             schemas map to the same component name. Rename one of the Rust \
             types so their schemars short names differ."
        ),
    }
}

/// Recursively bridge a Draft-07 schema fragment to the JSON Schema 2020-12
/// dialect that OpenAPI 3.1 requires:
///
/// - rewrite `#/definitions/X` refs to `#/components/schemas/X`;
/// - drop the Draft-07 `$schema` marker;
/// - convert tuple validation, where `items` is an array of positional
///   schemas, to `prefixItems` (in 2020-12 `items` must be a single schema).
fn bridge_dialect(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.remove("$schema");

            if let Some(Value::String(reference)) = map.get("$ref")
                && let Some(rest) = reference.strip_prefix("#/definitions/")
            {
                let rewritten = format!("#/components/schemas/{rest}");
                map.insert("$ref".to_string(), Value::String(rewritten));
            }

            // Draft-07 tuple form `items: [s0, s1, …]` → 2020-12 `prefixItems`.
            // The source schemas pin tuple length with min/maxItems, so no
            // trailing `items: false` is needed to preserve semantics.
            if matches!(map.get("items"), Some(Value::Array(_)))
                && let Some(tuple) = map.remove("items")
            {
                map.insert("prefixItems".to_string(), tuple);
            }

            for child in map.values_mut() {
                bridge_dialect(child);
            }
        }
        Value::Array(items) => {
            for item in items {
                bridge_dialect(item);
            }
        }
        _ => {}
    }
}

// --- paths assembly (mirrors crate::api::router) ---

/// Which response body a route returns.
enum Body {
    /// `$ref` to a component in `components/schemas`.
    Component(&'static str),
    /// The `202 Accepted` job-submission body: `{ "job_id": string }`.
    JobAccepted,
    /// The `202 Accepted` job-cancel body:
    /// `{ "job_id": string, "signal": "terminate" | "kill",
    /// "terminates_delivered": integer }`.
    JobCancelAccepted,
    /// An ad-hoc object explicitly outside the `/api/v1` value contract.
    OutOfContract,
}

/// One HTTP response for a route.
struct Resp {
    status: &'static str,
    description: &'static str,
    body: Body,
}

/// One optional query parameter of a route.
struct QueryParam {
    name: &'static str,
    description: &'static str,
    /// The closed set of accepted values, or empty when the value is a
    /// pattern the description states (a duration such as `30d`).
    allowed: &'static [&'static str],
}

/// One HTTP operation, mirrored from the axum router in [`crate::api`].
struct Route {
    method: &'static str,
    path: &'static str,
    operation_id: &'static str,
    tag: &'static str,
    summary: &'static str,
    description: &'static str,
    path_params: &'static [&'static str],
    /// Optional query parameters, each with its documented values.
    query_params: &'static [QueryParam],
    /// Optional request headers the route reads, e.g. `X-Rocky-Delivery`.
    header_params: &'static [&'static str],
    /// Request-body component name, if the route accepts a body.
    request_body: Option<&'static str>,
    responses: &'static [Resp],
    /// The one auth-exempt route (`GET /api/v1/health`) sets `security: []`.
    auth_exempt: bool,
}

/// The `/api/v1` route table. Order is irrelevant to the output (paths are
/// keyed into a [`BTreeMap`]); a test pins its method+path set to
/// [`crate::api::api_v1_routes`].
fn route_table() -> Vec<Route> {
    // Shared response fragments.
    const ENGINE_BUSY_OR_NOT_READY: Resp = Resp {
        status: "503",
        description: "The engine has no compile result yet, or the state store is locked \
             by a running job (retryable).",
        body: Body::Component("ErrorEnvelope"),
    };
    const MODEL_NOT_FOUND: Resp = Resp {
        status: "404",
        description: "The named model is not in the compiled graph.",
        body: Body::Component("ErrorEnvelope"),
    };
    const PRODUCT_NOT_FOUND: Resp = Resp {
        status: "404",
        description: "No spec file and no state record exists under this product name.",
        body: Body::Component("ErrorEnvelope"),
    };
    const PRODUCT_READ_FAILED: Resp = Resp {
        status: "500",
        description: "The state store could not be opened for reading (malformed, or written \
             by a newer engine), or `products/` could not be read.",
        body: Body::Component("ErrorEnvelope"),
    };
    const PLAN_NOT_FOUND: Resp = Resp {
        status: "404",
        description: "The id is not 64 lower-case hex characters, or no plan file exists \
             under it.",
        body: Body::Component("ErrorEnvelope"),
    };
    const REVIEW_MARKER_MALFORMED: Resp = Resp {
        status: "409",
        description: "A review marker exists for the plan but does not parse, or names \
             another plan. Re-approve with `rocky review <plan-id> --approve` to rewrite it.",
        body: Body::Component("ErrorEnvelope"),
    };
    const REVIEW_READ_FAILED: Resp = Resp {
        status: "500",
        description: "The decision ledger could not be read, or the plan file could not be \
             parsed.",
        body: Body::Component("ErrorEnvelope"),
    };
    const PRODUCT_SPEC_INVALID: Resp = Resp {
        status: "409",
        description: "`products/<name>.toml` exists but the spec loader rejects it, so the \
             product's output model cannot be resolved. The body carries the loader's code \
             and reason.",
        body: Body::Component("ErrorEnvelope"),
    };
    const BAD_QUERY: Resp = Resp {
        status: "400",
        description: "A query parameter is not one of its documented values, or the subject \
             is longer than 512 bytes.",
        body: Body::Component("ErrorEnvelope"),
    };
    const GOVERNOR_READ_FAILED: Resp = Resp {
        status: "500",
        description: "The state store could not be opened for reading, or a ledger in it \
             could not be read.",
        body: Body::Component("ErrorEnvelope"),
    };
    const JOB_ACCEPTED: Resp = Resp {
        status: "202",
        description: "Job accepted. Poll `GET /api/v1/jobs/{id}` for status.",
        body: Body::JobAccepted,
    };
    const BAD_REQUEST: Resp = Resp {
        status: "400",
        description: "The request body or a header could not be parsed.",
        body: Body::Component("ErrorEnvelope"),
    };
    const APPROVAL_REFUSED: Resp = Resp {
        status: "403",
        description: "The request does not carry a person's named token \
                  (`approval_needs_named_token`, `agent_token_cannot_approve`).",
        body: Body::Component("ErrorEnvelope"),
    };
    const MUTATION_IN_PROGRESS: Resp = Resp {
        status: "409",
        description: "Another run/apply job already holds the single-mutating-job permit. \
             The holder's id is carried in `running_job_id`.",
        body: Body::Component("ErrorEnvelope"),
    };
    const DIFF_IN_PROGRESS: Resp = Resp {
        status: "409",
        description: "Another diff or lineage diff job is already running \
             (`mutation_in_progress`). Its id is carried in `running_job_id`.",
        body: Body::Component("ErrorEnvelope"),
    };
    const APPLY_REFUSED: Resp = Resp {
        status: "409",
        description: "Another run/apply job already holds the single-mutating-job permit \
             (`mutation_in_progress`, with the holder's id in `running_job_id`), or the plan \
             may not be applied over the HTTP API: an archive plan \
             (`archive_apply_terminal_only`), a promote plan when the config does not set \
             `[branch.approval] required = true` (`branch_approval_not_required`), or a \
             promote plan that was not built behind the approval gate \
             (`promote_plan_not_approved`).",
        body: Body::Component("ErrorEnvelope"),
    };
    const BRANCH_APPROVAL_NOT_REQUIRED: Resp = Resp {
        status: "409",
        description: "The bound config does not set `[branch.approval] required = true` \
             (`branch_approval_not_required`).",
        body: Body::Component("ErrorEnvelope"),
    };
    const STATE_NEEDS_MIGRATION: Resp = Resp {
        status: "409",
        description: "The state store on disk lacks tables this server reads, and a read \
             never creates them. `rocky serve` migrates the store at startup (its job \
             sweep opens it read-write), so this means the file changed under a running \
             server, or that sweep could not open it. Restart `rocky serve`, or run any \
             read-write command such as `rocky run`, once. Not retryable.",
        body: Body::Component("ErrorEnvelope"),
    };

    vec![
        Route {
            method: "get",
            path: "/api/v1/health",
            operation_id: "getHealth",
            tag: "meta",
            summary: "Liveness probe",
            description: "Auth-exempt liveness probe. Server-lifecycle only: it carries no \
                 project state. No CLI counterpart.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[Resp {
                status: "200",
                description: "The server is alive.",
                body: Body::Component("HealthOutput"),
            }],
            auth_exempt: true,
        },
        Route {
            method: "get",
            path: "/api/v1/meta",
            operation_id: "getMeta",
            tag: "meta",
            summary: "Engine and config fingerprint",
            description: "Feature-detection endpoint. Every field is computed per request \
                 (engine version, state-schema version, schema-set hash, config \
                 hash, capabilities, routes).",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[Resp {
                status: "200",
                description: "The engine and config fingerprint.",
                body: Body::Component("MetaOutput"),
            }],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/models",
            operation_id: "listModels",
            tag: "models",
            summary: "List compiled models",
            description: "Every compiled model with its column count and graph edges. \
                 No CLI counterpart. Bounded by the project's model count.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The model list.",
                    body: Body::Component("ModelListOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/models/{name}",
            operation_id: "getModel",
            tag: "models",
            summary: "Model detail",
            description: "One model's SQL, source path, inferred and type-checked columns, \
                 and graph edges. No CLI counterpart. The SQL text is capped at 256 KiB; \
                 a cut is reported through `sql_truncated` and `sql_bytes`.",
            path_params: &["name"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The model detail.",
                    body: Body::Component("ModelDetailOutput"),
                },
                MODEL_NOT_FOUND,
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/models/{name}/lineage",
            operation_id: "getModelLineage",
            tag: "models",
            summary: "Column-level lineage",
            description: "Canonical lineage for a model. Byte-identical to \
                 `rocky lineage <name> --output json`.",
            path_params: &["name"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The model's column-level lineage.",
                    body: Body::Component("LineageOutput"),
                },
                MODEL_NOT_FOUND,
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/models/{name}/lineage/{column}",
            operation_id: "traceColumnLineage",
            tag: "models",
            summary: "Trace a single column",
            description: "Canonical upstream trace for one column. Byte-identical to \
                 `rocky lineage <name> --column <column> --output json`.",
            path_params: &["name", "column"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The column's upstream lineage trace.",
                    body: Body::Component("ColumnLineageOutput"),
                },
                MODEL_NOT_FOUND,
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/models/{name}/history",
            operation_id: "getModelHistory",
            tag: "history",
            summary: "Per-model run history",
            description: "Canonical per-model run history. Byte-identical to \
                 `rocky history --model <name> --output json`.",
            path_params: &["name"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The model's run history.",
                    body: Body::Component("ModelHistoryOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/models/{name}/metrics",
            operation_id: "getModelMetrics",
            tag: "history",
            summary: "Per-model quality snapshots",
            description: "Canonical per-model quality snapshots. Byte-identical to \
                 `rocky metrics <name> --output json`.",
            path_params: &["name"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The model's quality snapshots.",
                    body: Body::Component("MetricsOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/runs",
            operation_id: "listRuns",
            tag: "history",
            summary: "Project run history",
            description: "Canonical project run history. Byte-identical to \
                 `rocky history --output json`.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The project run history.",
                    body: Body::Component("HistoryOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/compile",
            operation_id: "getCompile",
            tag: "compile",
            summary: "Full compile result",
            description: "Canonical compile result. Byte-identical to \
                 `rocky compile --output json`, except the wall-clock \
                 `compile_timings`, which is inherently non-deterministic.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The full compile result.",
                    body: Body::Component("CompileOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/compile",
            operation_id: "triggerCompile",
            tag: "compile",
            summary: "Trigger recompilation",
            description: "Server-lifecycle recompile trigger. Outside the `/api/v1` value \
                 contract.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[Resp {
                status: "200",
                description: "Recompilation was triggered.",
                body: Body::OutOfContract,
            }],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/dag",
            operation_id: "getDag",
            tag: "dag",
            summary: "Full unified DAG",
            description: "Canonical unified DAG. Byte-identical to `rocky dag --output json`.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The full unified DAG.",
                    body: Body::Component("DagOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/dag/layers",
            operation_id: "getDagLayers",
            tag: "dag",
            summary: "Execution layers",
            description: "Topologically sorted execution layers of the compiled graph. No \
                 CLI counterpart. Bounded by the project's model count.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The execution layers.",
                    body: Body::Component("DagLayersOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/project",
            operation_id: "getProject",
            tag: "meta",
            summary: "The project this sidecar serves",
            description: "What the retired dashboard at `/` used to show, typed: the config \
                 directory's name and the config path, its pipelines and adapters by name \
                 and type, the compiled model count, the diagnostics counts, and the newest \
                 run in the state store the server resolved. Without a bound config the \
                 lists are empty and `config_path` is null; a config that does not load \
                 sets `config_error`. No CLI counterpart. Reads only.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The project.",
                    body: Body::Component("ProjectOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                GOVERNOR_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/dag/status",
            operation_id: "getDagStatus",
            tag: "dag",
            summary: "Latest DAG run status",
            description: "Latest DAG execution the in-process executor recorded. No CLI \
                 counterpart. Bounded by the node count of that execution.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The latest DAG run status.",
                    body: Body::Component("DagStatusOutput"),
                },
                Resp {
                    status: "503",
                    description: "No DAG run has been recorded yet.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/run",
            operation_id: "submitRunJob",
            tag: "jobs",
            summary: "Submit a run job",
            description: "Submit a mutating `run` job. Takes the single-mutating-job \
                 permit; a second run/apply while one is held returns 409.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, MUTATION_IN_PROGRESS],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/plan",
            operation_id: "submitPlanJob",
            tag: "jobs",
            summary: "Submit a plan job",
            description: "Submit a non-mutating `plan` job. Does not take the mutating \
                 permit, so it is never blocked by a running run/apply.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/apply",
            operation_id: "submitApplyJob",
            tag: "jobs",
            summary: "Submit an apply job",
            description: "Submit a mutating `apply` job. Takes the single-mutating-job \
                 permit; a second run/apply while one is held returns 409. `plan_id` \
                 must be 64 lowercase hex characters (400 `invalid_plan_id`). The server \
                 reads the plan before it takes the permit. An archive plan is refused \
                 (409 `archive_apply_terminal_only`): it deletes rows and vacuums with no \
                 retention window, so it is applied in a terminal. A promote plan is \
                 refused unless the config sets `[branch.approval] required = true` (409 \
                 `branch_approval_not_required`) and the plan was built behind that gate \
                 (409 `promote_plan_not_approved`).",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, APPLY_REFUSED],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/approve",
            operation_id: "submitApproveJob",
            tag: "jobs",
            summary: "Submit an approve job",
            description: "Approve a plan: runs `rocky review <plan_id> --approve` as a job. \
                 Takes the single-mutating-job permit (409 while a run, apply, approve, freeze, unfreeze, preview or product approval \
                 holds it). `plan_id` must be 64 lowercase hex characters (400 \
                 `invalid_plan_id`). Only a person's named token may approve: 403 \
                 `approval_needs_named_token` without one, 403 `agent_token_cannot_approve` \
                 for an `agent` token. The marker records approver source `http_api` and the \
                 server's git identity; with no git identity the job fails with \
                 `approver_identity_unresolved`.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[
                JOB_ACCEPTED,
                BAD_REQUEST,
                APPROVAL_REFUSED,
                MUTATION_IN_PROGRESS,
            ],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/test",
            operation_id: "submitTestJob",
            tag: "jobs",
            summary: "Submit a test job",
            description: "Submit a non-mutating `test` job: `rocky test` in local DuckDB. \
                 Does not take the mutating permit. The optional `model` field limits the \
                 run to one model.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/ci",
            operation_id: "submitCiJob",
            tag: "jobs",
            summary: "Submit a ci job",
            description: "Submit a non-mutating `ci` job: `rocky ci`, compile plus test with \
                 no warehouse credentials. Does not take the mutating permit. The body is \
                 ignored.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/freeze",
            operation_id: "submitFreezeJob",
            tag: "jobs",
            summary: "Submit a freeze job",
            description: "Submit a mutating `freeze` job: `rocky policy freeze`, the kill \
                 switch. Records a freeze decision in the policy ledger. Takes the mutating \
                 permit: a freeze opens the local state store, which a run holds, so it \
                 is refused (409 `mutation_in_progress`) while a run, apply or approve \
                 is in progress. Retry once it finishes, or cancel that job. The \
                 optional `principal` (`agent` or `human`; both when absent), \
                 `scope` (a selector; every model when absent) and `reason` fields are \
                 validated before the job starts.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, MUTATION_IN_PROGRESS],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/unfreeze",
            operation_id: "submitUnfreezeJob",
            tag: "jobs",
            summary: "Submit an unfreeze job",
            description: "Submit a mutating `unfreeze` job: `rocky policy unfreeze`. Lifts a \
                 freeze; `principal` and `scope` must match the freeze being lifted. A \
                 freeze marker with an unreadable body is lifted only with no `principal` \
                 and `scope` `any`. Takes the mutating permit.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, MUTATION_IN_PROGRESS],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/preview",
            operation_id: "submitPreviewJob",
            tag: "jobs",
            summary: "Submit a preview create job",
            description: "Submit a mutating `preview` job: `rocky preview create`. Registers a \
                 branch in the state store (the job fails if the name is taken) and \
                 copies the unchanged models from their production schema into the \
                 warehouse schema `branch__<name>`, using the warehouse credentials in \
                 `rocky.toml`. It reads production tables and writes only the branch \
                 schema; it does not re-run the changed models (`run_status` is \
                 `planned`). Takes the mutating permit (409 `mutation_in_progress` while a \
                 run, apply, approve, freeze, unfreeze, preview or product approval holds it). The optional `name` \
                 (1 to 64 letters, digits or underscores; derived from the git branch when \
                 absent) and `base` (a git ref, default `main`) are validated before the \
                 job starts.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, MUTATION_IN_PROGRESS],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/promote",
            operation_id: "submitPromoteJob",
            tag: "jobs",
            summary: "Submit a branch promote plan job",
            description: "Submit a `promote` job: `rocky plan promote <name>`. Runs the \
                 branch's approval and breaking-change gates and writes a promote plan; the \
                 result lists each production table the plan would replace. It replaces \
                 nothing and takes no permit. Applying the plan is a separate `apply` job \
                 with the returned `plan_id`. Refused with 409 \
                 `branch_approval_not_required` unless the config sets `[branch.approval] \
                 required = true`. `name` (the branch; 1 to 64 letters, digits, `_`, `.` or \
                 `-`) is required; `base` (a git ref, default `main`) and `pipeline` are \
                 optional. All are validated before the job starts.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, BRANCH_APPROVAL_NOT_REQUIRED],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/product_approve",
            operation_id: "submitProductApproveJob",
            tag: "jobs",
            summary: "Submit a product approve job",
            description: "Submit a mutating `product_approve` job: `rocky product approve \
                 <name> --expect-digest <digest>`. Approves the product's working spec, but \
                 only if its digest is exactly `expect_spec_digest` (required; 400 without \
                 it). If the spec on disk has changed, the job fails with \
                 `approval-digest-mismatch` and writes nothing. Only a person's named token may \
                 approve: 403 `approval_needs_named_token` without one, 403 \
                 `agent_token_cannot_approve` for an `agent` token. When it matches, it writes an immutable snapshot file and records the approval, the \
                 loop state and a journal row in one state-store transaction. The record \
                 names the server's git identity with the channel, `<email> (http_api)`; \
                 with no usable git identity the job fails with \
                 `approver_identity_unresolved` and writes nothing. It refuses a new \
                 spec revision while fulfillment work is in flight. Takes the mutating \
                 permit (409 `mutation_in_progress` while a run, apply, approve, freeze, \
                 unfreeze, preview or product approval holds it). `name` is required: a \
                 bare product name (an ASCII letter or `_`, then letters, digits or `_`), \
                 validated before the job starts.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[
                JOB_ACCEPTED,
                BAD_REQUEST,
                APPROVAL_REFUSED,
                MUTATION_IN_PROGRESS,
            ],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/compact",
            operation_id: "submitCompactJob",
            tag: "jobs",
            summary: "Submit a compact plan job",
            description: "Submit a `compact` job: `rocky compact <table>` or `rocky compact \
                 --catalog <name>`. Writes a compaction plan and runs no statement. It \
                 writes only the plan file and takes no lock; a `catalog` on a replication pipeline asks the source adapter to discover tables. The result is the `compact` \
                 output: `plan_id` (absent when the plan could not be saved), the \
                 statements, and for a catalog the `tables` and `totals`. Applying the plan \
                 is a separate `apply` job with that `plan_id`, which runs `OPTIMIZE` and \
                 `VACUUM` on Databricks. Give exactly one of `table` \
                 (`catalog.schema.table`, each part letters, digits or `_`) or `catalog` \
                 (one such name); both are validated before the job starts. The command's \
                 `--dry-run` is not offered: it still writes an applicable plan.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/diff",
            operation_id: "submitDiffJob",
            tag: "jobs",
            summary: "Submit a model diff job",
            description: "Submit a `diff` job: `rocky ci-diff`, the structural model diff \
                 between a git ref and `HEAD`, with the column lineage it moves. The result \
                 is the `ci-diff` output. It is read-only: the job writes nothing itself, except \
                 its job record, which the server keeps in its state store (by default \
                 `models/.rocky-state.redb`, inside the project). It reads `data/seed.sql` \
                 from `HEAD`, never from the working tree; a seed committed there runs as it \
                 does for `rocky ci-diff`, so a seed with `COPY ... TO` or `ATTACH` still \
                 writes where it says. Its git commands set `GIT_OPTIONAL_LOCKS=0` and \
                 `GIT_NO_LAZY_FETCH=1`, so in a partial clone a missing object fails the job \
                 with a message that names the partial clone, and nothing is fetched. It \
                 takes no mutation \
                 permit, so it never blocks a run. At most one diff runs at a time: \
                 a second submission answers `409 mutation_in_progress` with the running \
                 job's id. Body fields, both optional: `base` (a git ref, default `main`, \
                 validated before the job starts) and `semantic` (also run the \
                 breaking-change classifier). Any other field is `400 bad_request`. It diffs the \
                 `HEAD` commit: uncommitted edits are not compared.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, DIFF_IN_PROGRESS],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/lineage_diff",
            operation_id: "submitLineageDiffJob",
            tag: "jobs",
            summary: "Submit a lineage diff job",
            description: "Submit a `lineage_diff` job: `rocky lineage-diff`, the same model \
                 diff as `diff` with each changed column's downstream consumers on `HEAD` and, \
                 for a removed column, `consumer_impact` (what happened to each model that \
                 read it). The result is the `lineage-diff` output, which names both refs \
                 (`base_ref`, `head_ref`) and the merge-base commit (`base_commit`). It runs \
                 under the rules of `diff`: read-only, `data/seed.sql` read from `HEAD`, the \
                 same git environment, no mutation permit. It shares the diff's \
                 single-flight slot: while a `diff` or a `lineage_diff` runs, a second \
                 submission of either answers `409 mutation_in_progress` with the running \
                 job's id. Body field, optional: `base` (a git ref, default `main`, \
                 validated before the job starts). Any other field, `semantic` included, is \
                 `400 bad_request`. It diffs the `HEAD` commit: uncommitted edits are not \
                 compared.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: Some("JobRequest"),
            responses: &[JOB_ACCEPTED, BAD_REQUEST, DIFF_IN_PROGRESS],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/branches",
            operation_id: "listBranches",
            tag: "branches",
            summary: "List branches",
            description: "Every branch in the state store. The same bytes as `rocky branch \
                 list --output json` against the store `--state-path` names (or the default \
                 under the models directory). Read-only.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The branch list.",
                    body: Body::Component("BranchListOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/jobs",
            operation_id: "listJobs",
            tag: "jobs",
            summary: "List jobs",
            description: "The jobs this server knows, newest `submitted_at` first: every job \
                 in flight, plus the 50 newest finished ones. Each entry is the status \
                 `GET /api/v1/jobs/{id}` serves for that id, scrubbed the same way. A job in \
                 flight that this server process runs carries `terminates_delivered`, so its \
                 presence says the job can be cancelled here. When another process holds the \
                 state store (a `rocky run` holds it for its whole run), the list answers from \
                 this process's memory with `complete: false`: every job it can cancel is \
                 listed, and other jobs are unknown. A durable record that does not decode \
                 is left out, and the list also says `complete: false`. Read-only.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The jobs, newest first. `complete` is `false` when the \
                         state store was busy and only this process's memory was read.",
                    body: Body::Component("JobListOutput"),
                },
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/jobs/{id}",
            operation_id: "getJob",
            tag: "jobs",
            summary: "Job status",
            description: "Job status, with the embedded canonical result once terminal. \
                 Falls back to the durable job table after a sidecar restart.",
            path_params: &["id"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The job status (with embedded result when done).",
                    body: Body::Component("JobStatus"),
                },
                Resp {
                    status: "404",
                    description: "No job with this id (neither in-memory nor persisted).",
                    body: Body::Component("ErrorEnvelope"),
                },
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/jobs/{id}/cancel",
            operation_id: "cancelJob",
            tag: "jobs",
            summary: "Cancel a running job",
            description: "Stop a job this server process started. The first request sends \
                 the job's process group SIGTERM, which `rocky run` handles like Ctrl-C. \
                 The second sends SIGTERM again, which `rocky run` takes as a forced exit; \
                 if the job is still running 15 s later, the server sends SIGKILL. A later \
                 request sends SIGKILL at once. On Windows every request kills the child. The answer is 202 only after the signal is \
                 delivered. The job keeps the single-mutating-job permit until its child \
                 has exited. Its final state is `cancelled` when the child then failed, or \
                 `succeeded` when it finished first. Takes no request body.",
            path_params: &["id"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "202",
                    description: "The signal was delivered to the job's process group. \
                         Poll `GET /api/v1/jobs/{id}` for the final state.",
                    body: Body::JobCancelAccepted,
                },
                Resp {
                    status: "404",
                    description: "No job with this id (neither in-memory nor persisted).",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "409",
                    description: "`job_not_running`: the job has finished, or its child \
                         exited before the signal could be delivered. \
                         `job_not_cancellable`: the job is in flight but this server \
                         process did not start it (a scheduled run, or a record from \
                         another process).",
                    body: Body::Component("ErrorEnvelope"),
                },
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/products",
            operation_id: "listProducts",
            tag: "products",
            summary: "List products",
            description: "Every product the project knows, sorted by name: the `products/*.toml` \
                 specs plus every name the state store holds a fulfillment or approval record \
                 for, so a product whose spec file was deleted still lists with \
                 `spec_present = false`. The same bytes as `rocky product list --output json` \
                 run from the project root against the same state store. Reads `products/` \
                 under the directory of the bound `rocky.toml` and the store `--state-path` \
                 names (or the default under the models directory). The store is opened \
                 read-only: a store at the current schema version is never written, an older \
                 one is migrated forward as every read does, a newer one is refused.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The product list.",
                    body: Body::Component("ProductListOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                PRODUCT_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/products/{name}",
            operation_id: "getProduct",
            tag: "products",
            summary: "Product status",
            description: "One product's spec identity, committed lowering, artifact byte \
                 verification, pending staging journal, approval with snapshot integrity, and \
                 persisted fulfillment state. The same bytes as `rocky product status <name> \
                 --output json`. A spec that exists but does not parse is `200` with \
                 `spec_error` set.",
            path_params: &["name"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The product status.",
                    body: Body::Component("ProductStatusOutput"),
                },
                PRODUCT_NOT_FOUND,
                ENGINE_BUSY_OR_NOT_READY,
                PRODUCT_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/cost/month",
            operation_id: "getCostMonth",
            tag: "products",
            summary: "One month of production cost by product",
            description: "One month of production cost split across the data products, in \
                 physical units, with money in USD only where `[cost]` sets a price, and each \
                 `[product_budget.<name>]` checked with its breach events. The same bytes as \
                 `rocky cost --month <month> --by product --output json`, modulo the clock: \
                 `as_of` is the request instant, and storage in the current month accrues to \
                 it. Without `month`, the month that contains the request instant in the \
                 project's `[schedule].timezone`, the month `rocky product status` reports \
                 as `cost_month`. `money` is absent unless `money_status` is `priced`: a \
                 figure Rocky does not measure, or one with no price, is never `0`. Reads \
                 run history only.",
            path_params: &[],
            query_params: &[QueryParam {
                name: "month",
                description: "The month, `YYYY-MM`, in the project's `[schedule].timezone`. \
                     Default: the current month.",
                allowed: &[],
            }],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The month's cost by product.",
                    body: Body::Component("ProductMonthCostOutput"),
                },
                Resp {
                    status: "400",
                    description: "`month` is not `YYYY-MM`.",
                    body: Body::Component("ErrorEnvelope"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                Resp {
                    status: "500",
                    description: "The bound `rocky.toml` or the state store could not be \
                         read, or the month's split broke its own invariant.",
                    body: Body::Component("ErrorEnvelope"),
                },
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/products/{name}/journal",
            operation_id: "getProductJournal",
            tag: "products",
            summary: "One product's fulfillment journal",
            description: "Every persisted fulfillment journal row of the product, in append \
                 order: the loop's own record of each transition (`event`, the state \
                 before and after, and the spec digest, plan id and idempotency key \
                 involved). The same bytes as `rocky product journal <name> --output \
                 json`, read through the store function the loop reads through. A known \
                 product with no rows is an empty journal. Reads only.",
            path_params: &["name"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The journal.",
                    body: Body::Component("ProductJournalOutput"),
                },
                PRODUCT_NOT_FOUND,
                ENGINE_BUSY_OR_NOT_READY,
                PRODUCT_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/models/{name}/rows",
            operation_id: "getModelRows",
            tag: "estate",
            summary: "A bounded, masked sample of a model's rows",
            description: "Runs the model's compiled SELECT against the pipeline's adapter \
                 and returns at most `limit` rows, with classification-tagged columns \
                 masked inline. The same bytes as `rocky preview rows <model> --output \
                 json`. A remote adapter requires the `X-Rocky-Allow-Warehouse: true` \
                 header on every request; a local DuckDB adapter needs none. One sample \
                 runs at a time and is bounded by a 30 second timeout. The response \
                 carries `Cache-Control: no-store`. Ad-hoc SQL is not exposed.",
            path_params: &["name"],
            query_params: &[
                QueryParam {
                    name: "limit",
                    description: "Rows to return, 1 to 500. Defaults to 20.",
                    allowed: &[],
                },
                QueryParam {
                    name: "cte",
                    description: "Sample one named CTE of the model instead of its output. \
                         Refused when the model has any masked column.",
                    allowed: &[],
                },
                QueryParam {
                    name: "pipeline",
                    description: "Which pipeline's adapter to run against. Required only \
                         when the project declares more than one.",
                    allowed: &[],
                },
            ],
            header_params: &["X-Rocky-Allow-Warehouse"],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The sampled rows, masked, with the SQL that ran.",
                    body: Body::Component("PreviewRowsOutput"),
                },
                Resp {
                    status: "400",
                    description: "`limit` is outside 1 to 500, or a name is not a valid \
                         identifier.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "403",
                    description: "The adapter is remote and the request carried no \
                         `X-Rocky-Allow-Warehouse: true` header.",
                    body: Body::Component("ErrorEnvelope"),
                },
                MODEL_NOT_FOUND,
                Resp {
                    status: "409",
                    description: "An upstream is not materialized, or the target catalog \
                         does not exist.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "422",
                    description: "The model does not compile to a single SELECT, has \
                         compile errors, or has a masked column this adapter cannot \
                         express — refused rather than served unmasked.",
                    body: Body::Component("ErrorEnvelope"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                Resp {
                    status: "502",
                    description: "The adapter would not connect, or the query failed.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "504",
                    description: "The sample did not finish within 30 seconds. The \
                         warehouse may still be running the query.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/review/queue",
            operation_id: "getReviewQueue",
            tag: "review",
            summary: "Pending review queue",
            description: "Every outstanding `require_review` escalation that a persisted plan \
                 can clear, ranked by blast radius, change class and staleness. The same \
                 bytes as `rocky review --queue --output json` for the same project and \
                 store, except `staleness_seconds` and `score`, which derive from the \
                 request instant. Compiles the project once per call to rank by blast \
                 radius, as the CLI does. Reads only.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The ranked queue.",
                    body: Body::Component("ReviewQueueOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                REVIEW_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/review/{plan_id}",
            operation_id: "getReviewDiff",
            tag: "review",
            summary: "One plan's review diff",
            description: "The plan's kind and the breaking-change findings against `HEAD`, \
                 with `approved` always false — this route never writes the sign-off \
                 marker. The same bytes as `rocky review <plan-id> --output json`. The \
                 base is `HEAD` and is not a parameter: a ref from a query string would \
                 be a subprocess argument. Two compiles per call, one at a time.",
            path_params: &["plan_id"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The plan's kind and its breaking-change findings.",
                    body: Body::Component("ReviewOutput"),
                },
                PLAN_NOT_FOUND,
                Resp {
                    status: "409",
                    description: "The plan's kind is never review-gated, so there is no \
                         diff to take.",
                    body: Body::Component("ErrorEnvelope"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                REVIEW_READ_FAILED,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/review/{plan_id}/status",
            operation_id: "getReviewStatus",
            tag: "review",
            summary: "One plan's review state",
            description: "Whether a well-formed sign-off marker naming the plan exists, who \
                 approved it and when, and its product binding. The same bytes as \
                 `rocky review <plan-id> --status --output json`. Reads only.",
            path_params: &["plan_id"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The plan's review state.",
                    body: Body::Component("ReviewStatusOutput"),
                },
                PLAN_NOT_FOUND,
                REVIEW_MARKER_MALFORMED,
                ENGINE_BUSY_OR_NOT_READY,
                REVIEW_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/audit",
            operation_id: "getAuditLedger",
            tag: "governor",
            summary: "The policy-decision ledger",
            description: "Every policy decision recorded at a mutating enforcement seam, \
                 oldest first: the same bytes as `rocky audit --output json`. With \
                 `product=<name>`, only the rows about that product's output model \
                 (`product.output.model`, default the product name), resolved from \
                 `products/<name>.toml`: the same bytes as `rocky audit --product <name> \
                 --output json`. With `actor=<id>` and `since=<when>`, the same bytes as \
                 `rocky audit --actor <id> --since <when> --output json`; they compose \
                 with `product`. Principal ids are self-asserted and unverified. \
                 Unfiltered it reads the state store only and needs no bound config. The \
                 ledger is returned whole, as the CLI prints it. Reads only.",
            path_params: &[],
            query_params: &[
                QueryParam {
                    name: "product",
                    description: "A product name. Lists only the rows whose model is that \
                         product's output model.",
                    allowed: &[],
                },
                QueryParam {
                    name: "actor",
                    description: "A principal id. Lists only the rows that actor recorded. \
                         `unrecorded` lists the rows with no id.",
                    allowed: &[],
                },
                QueryParam {
                    name: "since",
                    description: "An inclusive lower bound: `YYYY-MM-DD` (00:00 UTC), an \
                         RFC 3339 timestamp with an offset, or a `<N>d` / `<N>h` duration.",
                    allowed: &[],
                },
            ],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The ledger, whole or filtered.",
                    body: Body::Component("AuditOutput"),
                },
                BAD_QUERY,
                PRODUCT_NOT_FOUND,
                PRODUCT_SPEC_INVALID,
                ENGINE_BUSY_OR_NOT_READY,
                GOVERNOR_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/compliance",
            operation_id: "getCompliance",
            tag: "governor",
            summary: "Classification versus masking",
            description: "The classification-versus-masking rollup for the project: every \
                 classified column, whether each environment masks it, and the exceptions. \
                 The same bytes as `rocky compliance --output json`. Reads `rocky.toml` and \
                 the models directory only: no state store, no warehouse.",
            path_params: &[],
            query_params: &[
                QueryParam {
                    name: "env",
                    description: "Evaluate this environment only. Default: every environment.",
                    allowed: &[],
                },
                QueryParam {
                    name: "exceptions_only",
                    description: "List only the exceptions. Default: false.",
                    allowed: &["true", "false"],
                },
            ],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The compliance rollup.",
                    body: Body::Component("ComplianceOutput"),
                },
                BAD_QUERY,
                ENGINE_BUSY_OR_NOT_READY,
                Resp {
                    status: "500",
                    description: "The bound `rocky.toml` or the models directory could not \
                         be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/runs/{id}/replay-check",
            operation_id: "getRunReplayCheck",
            tag: "history",
            summary: "Replayability audit of one run",
            description: "Whether each model of a recorded run could be re-executed from its \
                 recording alone: provenance present, embedded IR parses, inputs resolvable, \
                 plus a static non-determinism flag. The same bytes as `rocky replay <id> \
                 --check --output json`. `id` may be `latest`. Nothing is executed or \
                 written.",
            path_params: &["id"],
            query_params: &[QueryParam {
                name: "model",
                description: "Check this model of the run only.",
                allowed: &[],
            }],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The replayability verdicts.",
                    body: Body::Component("ReplayCheckOutput"),
                },
                Resp {
                    status: "404",
                    description: "No run has this id (or `latest` and no run is recorded), \
                         or the run did not execute `model`.",
                    body: Body::Component("ErrorEnvelope"),
                },
                BAD_QUERY,
                ENGINE_BUSY_OR_NOT_READY,
                PRODUCT_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/recipes/{hash}/history",
            operation_id: "getRecipeHistory",
            tag: "history",
            summary: "Every execution of one recipe",
            description: "Every recorded execution of one exact program (a recipe hash) \
                 across the 500 newest runs, newest run first. The same bytes as `rocky \
                 history --recipe <hash> --output json`. An unknown hash is `200` with no \
                 executions. Reads only.",
            path_params: &["hash"],
            query_params: &[QueryParam {
                name: "since",
                description: "Only runs that started at or after this: RFC 3339 or \
                     `YYYY-MM-DD`.",
                allowed: &[],
            }],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The executions of the recipe.",
                    body: Body::Component("RecipeHistoryOutput"),
                },
                BAD_QUERY,
                ENGINE_BUSY_OR_NOT_READY,
                PRODUCT_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/catalog",
            operation_id: "getCatalog",
            tag: "lineage",
            summary: "Project-wide column lineage",
            description: "The column-level lineage snapshot: every asset with its typed columns, every edge, and each asset's last successful run. The same bytes as `rocky catalog --output json`, except `generated_at` and `duration_ms`. Built from the project the server already compiled: it compiles nothing, queries no warehouse and writes none of the CLI's `.rocky/catalog` files. Run history is read from the state store; a busy store is `503`, never a catalog with unknown run fields.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The catalog.",
                    body: Body::Component("CatalogOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                STATE_NEEDS_MIGRATION,
                Resp {
                    status: "500",
                    description: "The bound `rocky.toml` or the state store could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/packages",
            operation_id: "getPackages",
            tag: "project",
            summary: "Vendored packages",
            description: "The packages recorded in `packages.lock` and how each one's files compare with the lockfile hashes. The same bytes as `rocky package list --output json`, except `lockfile`, which is the lockfile's name relative to the project root. Reads only.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The vendored packages.",
                    body: Body::Component("PackageListOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                Resp {
                    status: "500",
                    description: "The lockfile could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/hooks",
            operation_id: "getHooks",
            tag: "project",
            summary: "Configured hooks",
            description: "The shell hooks and the webhooks `rocky.toml` configures. The payload of `rocky hooks list --output json`, except that each command is cut to its program (`curl …`) and never shows its arguments. A webhook URL is cut to its scheme and host. With no `rocky.toml` the list is empty. Runs no hook and calls no endpoint.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The hooks.",
                    body: Body::Component("HooksListOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                Resp {
                    status: "500",
                    description: "The bound `rocky.toml` could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/retention",
            operation_id: "getRetention",
            tag: "project",
            summary: "Declared retention per model",
            description: "Each model's declared retention. The same bytes as `rocky retention-status --output json` without `--drift`. It probes no warehouse unless `drift=true`. With `drift=true` it is `rocky retention-status --drift --output json`: only the models that declare a policy, each read back from the warehouse. Only Databricks and Snowflake have a probe: a model on another adapter is listed with no `warehouse_days`, and its adapter is never opened. A remote adapter then requires the `X-Rocky-Allow-Warehouse: true` header, one warehouse read runs at a time, it is bounded by 30 seconds, and the response carries `Cache-Control: no-store`.",
            path_params: &[],
            query_params: &[
                QueryParam {
                    name: "model",
                    description: "Report this model only.",
                    allowed: &[],
                },
                QueryParam {
                    name: "drift",
                    description: "Read each declared retention back from the warehouse. Default: false.",
                    allowed: &["true", "false"],
                },
            ],
            header_params: &["X-Rocky-Allow-Warehouse"],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The declared retention.",
                    body: Body::Component("RetentionStatusOutput"),
                },
                Resp {
                    status: "404",
                    description: "`model` names no model of the project.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "403",
                    description: "`drift=true`, an adapter the call can query is remote and the request carried no `X-Rocky-Allow-Warehouse: true` header.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "500",
                    description: "`rocky.toml` could not be read, or the project could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "502",
                    description: "`drift=true` and an adapter could not be built.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "503",
                    description: "The engine has no compile result yet, no config is loaded (`drift=true`), the state store is locked by a running job, or another warehouse read is in flight (`drift=true`). Retryable.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "504",
                    description: "`drift=true` and the read did not finish within 30 seconds. No partial result is returned.",
                    body: Body::Component("ErrorEnvelope"),
                },
                BAD_QUERY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/gc/derivable",
            operation_id: "getGcDerivable",
            tag: "governor",
            summary: "Derivable-artifact inventory",
            description: "The derivability inventory: which content-addressed artifacts a recorded recipe could rebuild. The same bytes as `rocky gc --derivable --dry-run --output json`. Reads the artifact ledger and writes nothing: no plan file, no review row, no eviction.",
            path_params: &[],
            query_params: &[QueryParam {
                name: "min_age_days",
                description: "Minimum written-age in days. Default: 7.",
                allowed: &[],
            }],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The inventory.",
                    body: Body::Component("GcReportOutput"),
                },
                BAD_QUERY,
                ENGINE_BUSY_OR_NOT_READY,
                PRODUCT_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/lint",
            operation_id: "getLint",
            tag: "project",
            summary: "SQL style findings",
            description: "The style findings for every `.sql` file under the models directory, with the `[lint]` section of `rocky.toml` applied. The same findings as `rocky lint --output json` without `--fix`, with file paths relative to the project root. Rewrites nothing.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The findings.",
                    body: Body::Component("LintOutput"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                Resp {
                    status: "500",
                    description: "The bound `rocky.toml` or the models directory could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/doctor",
            operation_id: "getDoctor",
            tag: "project",
            summary: "Local health checks",
            description: "The local health checks: the same report as `rocky doctor \
                 --check-set local --output json`. It covers `config`, `state`, \
                 `state_schema`, `adapters`, `pipelines`, `state_sync`, `scheduler` and \
                 `spool`. It skips `state_rw`, `state_concurrency`, `auth` and \
                 `statement_timeout`, so it makes no network call, no warehouse call and no write to a remote state \
                 backend. A state store another process holds is a `warning` check, not an \
                 error response. A critical check, such as an invalid `rocky.toml`, still \
                 answers `200`: read `overall`. Read-only.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[Resp {
                status: "200",
                description: "The health report.",
                body: Body::Component("DoctorOutput"),
            }],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/estimate",
            operation_id: "getEstimate",
            tag: "estate",
            summary: "Dry-run cost estimate of the models",
            description: "Runs `EXPLAIN` for each transformation model: `rocky estimate \
                 --output json`, except that `raw_explain` is empty and an `explain_failed` \
                 reason is fixed text. A model whose SQL cannot be shown to be one statement \
                 is listed in `skipped`. A remote adapter requires the \
                 `X-Rocky-Allow-Warehouse: true` header. DuckDB is opened read-only and \
                 never created. One warehouse read runs at a time, bounded by 30 seconds. \
                 The response carries `Cache-Control: no-store`.",
            path_params: &[],
            query_params: &[
                QueryParam {
                    name: "model",
                    description: "Estimate this model only.",
                    allowed: &[],
                },
                QueryParam {
                    name: "pipeline",
                    description: "Which pipeline's adapter runs the `EXPLAIN`. Required only \
                         when the project declares more than one.",
                    allowed: &[],
                },
            ],
            header_params: &["X-Rocky-Allow-Warehouse"],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The estimates, with the models skipped or failed.",
                    body: Body::Component("EstimateOutput"),
                },
                Resp {
                    status: "403",
                    description: "An adapter the call can query is remote and the request \
                         carried no `X-Rocky-Allow-Warehouse: true` header.",
                    body: Body::Component("ErrorEnvelope"),
                },
                MODEL_NOT_FOUND,
                Resp {
                    status: "409",
                    description: "A DuckDB adapter cannot be opened without writing: its \
                         file does not exist, or it attaches catalogs.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "500",
                    description: "`rocky.toml` or a model file could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "502",
                    description: "An adapter could not be built.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "503",
                    description: "No config is loaded, the pipeline cannot be used, another \
                         warehouse read is in flight, or the state store is locked.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "504",
                    description: "The read did not finish within 30 seconds. No partial \
                         result is returned.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/freshness",
            operation_id: "getFreshness",
            tag: "estate",
            summary: "Source and model freshness",
            description: "Queries each declared freshness check: `rocky freshness --output \
                 json`, with fixed text in place of a warehouse error. A failing check is a \
                 `200` report. A remote adapter requires the `X-Rocky-Allow-Warehouse: true` \
                 header. DuckDB is opened read-only and never created, and the state store \
                 is released before the first warehouse query. One warehouse read runs at a \
                 time, bounded by 30 seconds. The response carries `Cache-Control: \
                 no-store`.",
            path_params: &[],
            query_params: &[QueryParam {
                name: "pipeline",
                description: "Check this transformation pipeline only.",
                allowed: &[],
            }],
            header_params: &["X-Rocky-Allow-Warehouse"],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The freshness report.",
                    body: Body::Component("FreshnessOutput"),
                },
                Resp {
                    status: "403",
                    description: "An adapter the call can query is remote and the request \
                         carried no `X-Rocky-Allow-Warehouse: true` header.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "409",
                    description: "A DuckDB adapter cannot be opened without writing: its \
                         file does not exist, or it attaches catalogs.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "500",
                    description: "`rocky.toml` or a model file could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "502",
                    description: "An adapter could not be built.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "503",
                    description: "No config is loaded, the pipeline cannot be used, another \
                         warehouse read is in flight, or the state store is locked.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "504",
                    description: "The read did not finish within 30 seconds. No partial \
                         result is returned.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/brief",
            operation_id: "getBrief",
            tag: "governor",
            summary: "The governor's estate digest",
            description: "What happened over the window and what needs a human: agent \
                 activity by principal, the ranked escalations, runs, drift, freshness, \
                 quality, cost, autonomy budgets and the scheduler's posture, every line \
                 citing a ledger id. The same bytes as `rocky brief --since <since> \
                 --output json`, except `generated_at` and, for the relative windows, \
                 `since_timestamp`, which derive from the request instant. Never advances \
                 the digest cursor: `since=last` reads it as it stands. The default is \
                 `7d`, not the CLI's `last`, because a read cannot advance the cursor. \
                 Scans at most 10,000 runs and decisions; compiles nothing. Reads only.",
            path_params: &[],
            query_params: &[QueryParam {
                name: "since",
                description: "The window: `last` (since the stored cursor, read-only), \
                     `24h` or `7d`. Defaults to `7d`.",
                allowed: &["last", "24h", "7d"],
            }],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The digest.",
                    body: Body::Component("BriefOutput"),
                },
                BAD_QUERY,
                ENGINE_BUSY_OR_NOT_READY,
                GOVERNOR_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/audit/scorecard",
            operation_id: "getAuditScorecard",
            tag: "governor",
            summary: "The trust scorecard",
            description: "Acceptance, denial and require-review rates per group over the \
                 policy-decision ledger. The same bytes as `rocky audit --scorecard --by \
                 <by> --window <window> --output json`, except `window_start` for a \
                 duration window, which derives from the request instant. Reads the state \
                 store only, so it needs no bound config. A ledger that cannot be read \
                 answers `200` with `availability: unavailable` and a note, as the CLI \
                 prints. Reads only.",
            path_params: &[],
            query_params: &[
                QueryParam {
                    name: "by",
                    description: "The grouping: `principal`, `rule` or `scope`. Defaults to \
                         `principal`.",
                    allowed: &["principal", "rule", "scope"],
                },
                QueryParam {
                    name: "window",
                    description: "`all`, or a `<N>d` / `<N>h` duration such as `30d`. \
                         Defaults to `all`.",
                    allowed: &[],
                },
            ],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The scorecard.",
                    body: Body::Component("AuditScorecardOutput"),
                },
                BAD_QUERY,
                ENGINE_BUSY_OR_NOT_READY,
                GOVERNOR_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/custody/{subject}",
            operation_id: "getCustodyChain",
            tag: "governor",
            summary: "One subject's custody chain",
            description: "Who proposed it, what the policy plane decided, what the plan \
                 changed, which runs materialized it, what verification found, and the \
                 downstream blast radius, for a model name, a run id, a plan id or a \
                 decision-only custody id such as `freeze:global`. The same bytes as \
                 `rocky audit --for <subject> --output json`. A subject nothing references \
                 is `200` with `resolved: false`, as the CLI. Compiles the project once per \
                 call for the blast radius, as the CLI does. Reads only.",
            path_params: &["subject"],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The custody chain.",
                    body: Body::Component("AuditForOutput"),
                },
                BAD_QUERY,
                ENGINE_BUSY_OR_NOT_READY,
                GOVERNOR_READ_FAILED,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/schedule",
            operation_id: "getScheduleStatus",
            tag: "schedule",
            summary: "Scheduler status",
            description: "A read-only scheduler snapshot: what is scheduled, each pipeline's \
                 cursors, throttle and in-flight claims, the projected next fire, the cron slots planned for the next 24 hours (slots missed between ticks follow `catchup`), and the \
                 tick-lock state. Reports stored state rather than evaluating demand, so it \
                 is side-effect free. A `next_fire_at` in the past means overdue, and a \
                 `tick_lock.state` of `free` is the normal state between ticks.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The scheduler status snapshot.",
                    body: Body::Component("ScheduleStatusOutput"),
                },
                Resp {
                    status: "500",
                    description: "The bound `rocky.toml` could not be read or parsed.",
                    body: Body::Component("ErrorEnvelope"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/schedule/spool",
            operation_id: "getScheduleSpool",
            tag: "schedule",
            summary: "Queued webhook demands",
            description: "The webhook demands accepted by the ingress and not yet consumed by \
                 a tick. `GET /api/v1/schedule` reports claims, which exist only once a tick \
                 has picked a demand up — so a demand queued here appears nowhere there. Read \
                 this when a webhook was delivered and its pipeline never ran. Consumed \
                 demands are excluded: `.done` tombstones are the 24h idempotency window for \
                 `kind = id`, not outstanding work. An entry that cannot be read is reported \
                 in `skipped` rather than dropped, and `counts.corrupt` reports files a \
                 previous tick quarantined. `token` is caller-supplied text for `kind = id` \
                 and must be rendered as inert text.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The queued demands. An absent spool answers 200 with an \
                         empty `pending` — no webhook has ever been accepted here.",
                    body: Body::Component("ScheduleSpoolOutput"),
                },
                Resp {
                    status: "500",
                    description: "The spool directory is present but could not be read. \
                         Never conflated with an empty queue.",
                    body: Body::Component("ErrorEnvelope"),
                },
                ENGINE_BUSY_OR_NOT_READY,
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/settings",
            operation_id: "getSettings",
            tag: "meta",
            summary: "Server posture",
            description: "How this server is bound and what it will accept: bind host, the \
                 CORS allowlist, the `Host` values the Host guard accepts, whether the \
                 scheduler and the UI are on, whether `ROCKY_WEBHOOK_SECRET` can sign a \
                 webhook, and the token's scope. An allowlist, not a config dump — no \
                 secret appears, and nothing is reached through serde of `RockyConfig`. \
                 `webhook_secret` is reported even with the scheduler off, which is the \
                 point: it says what will happen when you turn the scheduler on. \
                 `state_backend` and `concurrency_control` are read from `rocky.toml` when \
                 the server starts and are `null` when there was no readable config — \
                 `config_status` says which. Everything else is fixed for the life of the \
                 process.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The running server's posture.",
                    body: Body::Component("SettingsOutput"),
                },
                Resp {
                    status: "503",
                    description: "The one `rocky.toml` read this route needs is already in \
                         flight. Only `state_backend` and `concurrency_control` need the \
                         file; every other value was resolved at startup. Retry.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "504",
                    description: "That read did not finish inside its deadline — usually a \
                         `rocky.toml` that will not return, so a retry is unlikely to \
                         help. Distinct from `503`, which is ordinary contention.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "500",
                    description: "That config read panicked. Distinct from \
                         `config_status: unreadable`, which means the file WAS read and \
                         would not parse.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            auth_exempt: false,
        },
        Route {
            method: "get",
            path: "/api/v1/policy",
            operation_id: "getPolicy",
            tag: "policy",
            summary: "The policy plane",
            description: "The `[policy]` rules in file order with their positional ids (the \
                 `matched_rule` that `policy check` reports), the default agent effect, and \
                 the freezes in force that this read could see, from the decision ledger \
                 and the durable freeze markers. Read `freeze_sources` before treating the \
                 list as exhaustive: `not_consulted` means no `[policy]` block, so nothing \
                 is enforced; `local_mirror` means a remote `[state]` backend whose \
                 authoritative ledger this read-only route does not download, so another \
                 pod's freeze can be missing while an apply still denies, and a rule's \
                 `autonomy_budget.used` is left out. A missing `rocky.toml` is the default posture. A source that exists but cannot be \
                 read is a `500`, never an empty list. The same bytes as \
                 `rocky policy show --output json`.",
            path_params: &[],
            query_params: &[],
            header_params: &[],
            request_body: None,
            responses: &[
                Resp {
                    status: "200",
                    description: "The policy plane as configured and as it stands.",
                    body: Body::Component("PolicyRulesOutput"),
                },
                Resp {
                    status: "500",
                    description: "The bound `rocky.toml` could not be parsed, or the decision \
                         ledger or the freeze markers could not be read.",
                    body: Body::Component("ErrorEnvelope"),
                },
                ENGINE_BUSY_OR_NOT_READY,
                STATE_NEEDS_MIGRATION,
            ],
            auth_exempt: false,
        },
        Route {
            method: "post",
            path: "/api/v1/hooks/trigger/{pipeline}",
            operation_id: "triggerWebhook",
            tag: "webhooks",
            summary: "Trigger a pipeline by webhook",
            description: "Accept a webhook that queues a durable, at-most-once run demand for \
                 the named pipeline, consumed by the resident scheduler (`serve --scheduler`). \
                 Authenticated by an `X-Rocky-Signature` HMAC-SHA256 (hex) over the raw body \
                 keyed on `ROCKY_WEBHOOK_SECRET`, NOT the Bearer token. The demand is fsync'd \
                 before the 202. Fail-closed: 404 without `--scheduler`, or without a secret on \
                 a non-loopback bind.",
            path_params: &["pipeline"],
            query_params: &[],
            header_params: &["X-Rocky-Signature", "X-Rocky-Delivery"],
            request_body: None,
            responses: &[
                Resp {
                    status: "202",
                    description: "Demand accepted (or a duplicate delivery idempotently acked).",
                    body: Body::OutOfContract,
                },
                Resp {
                    status: "401",
                    description: "The X-Rocky-Signature HMAC did not verify.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "404",
                    description: "Ingress is disabled, or the pipeline is not in config.",
                    body: Body::Component("ErrorEnvelope"),
                },
                Resp {
                    status: "429",
                    description: "Over the fixed webhook rate limit; see `Retry-After`.",
                    body: Body::Component("ErrorEnvelope"),
                },
            ],
            // HMAC-authenticated, not Bearer — `security: []` like health, but for
            // a different reason (its own signature check).
            auth_exempt: true,
        },
    ]
}

/// Build the `paths` object from the route table, grouping operations that
/// share a path (e.g. `GET`/`POST /api/v1/compile`) into one path item.
fn build_paths() -> Value {
    let mut paths: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    for route in route_table() {
        let item = paths.entry(route.path.to_string()).or_default();
        item.insert(route.method.to_string(), operation_object(&route));
    }
    let obj: Map<String, Value> = paths
        .into_iter()
        .map(|(path, item)| (path, Value::Object(item)))
        .collect();
    Value::Object(obj)
}

/// Serialize one [`Route`] into its OpenAPI operation object.
fn operation_object(route: &Route) -> Value {
    let mut op = Map::new();
    op.insert("operationId".to_string(), json!(route.operation_id));
    op.insert("tags".to_string(), json!([route.tag]));
    op.insert("summary".to_string(), json!(route.summary));
    op.insert("description".to_string(), json!(route.description));

    let mut params: Vec<Value> = Vec::new();
    for name in route.path_params {
        params.push(json!({
            "name": name,
            "in": "path",
            "required": true,
            "schema": { "type": "string" },
            "description": format!("Path parameter `{name}`.")
        }));
    }
    for param in route.query_params {
        let mut schema = Map::new();
        schema.insert("type".to_string(), json!("string"));
        if !param.allowed.is_empty() {
            schema.insert("enum".to_string(), json!(param.allowed));
        }
        params.push(json!({
            "name": param.name,
            "in": "query",
            "required": false,
            "schema": Value::Object(schema),
            "description": param.description
        }));
    }
    for name in route.header_params {
        let description = match *name {
            "X-Rocky-Allow-Warehouse" => {
                "Per-request consent to query a remote warehouse: the literal `true`. \
                 Without it a remote adapter is refused with `403 warehouse_gated`."
            }
            "X-Rocky-Signature" => {
                "HMAC-SHA256 (hex) of the raw body, keyed on `ROCKY_WEBHOOK_SECRET`. \
                 Required when the server has that secret."
            }
            "X-Rocky-Delivery" => {
                "The sender's delivery id. A repeat of the same id within 24 hours \
                 queues nothing. Without it, the body hash is the id while the \
                 demand is pending."
            }
            // Deliberate: a header added to the route table without a
            // description stops the export.
            other => unreachable!("no description for request header `{other}`"),
        };
        params.push(json!({
            "name": name,
            "in": "header",
            "required": false,
            "schema": { "type": "string" },
            "description": description
        }));
    }
    if !params.is_empty() {
        op.insert("parameters".to_string(), Value::Array(params));
    }

    if let Some(component) = route.request_body {
        op.insert(
            "requestBody".to_string(),
            json!({
                "required": false,
                "description":
                    "Optional job parameters. An empty body runs the verb with \
                     its defaults.",
                "content": {
                    "application/json": {
                        "schema": { "$ref": format!("#/components/schemas/{component}") }
                    }
                }
            }),
        );
    }

    let mut responses = Map::new();
    for resp in route.responses {
        responses.insert(resp.status.to_string(), response_object(resp));
    }
    op.insert("responses".to_string(), Value::Object(responses));

    if route.auth_exempt {
        op.insert("security".to_string(), json!([]));
    }

    Value::Object(op)
}

/// Serialize one [`Resp`] into an OpenAPI response object.
fn response_object(resp: &Resp) -> Value {
    let schema = match &resp.body {
        Body::Component(name) => json!({ "$ref": format!("#/components/schemas/{name}") }),
        Body::JobAccepted => json!({
            "type": "object",
            "properties": { "job_id": { "type": "string" } },
            "required": ["job_id"]
        }),
        Body::JobCancelAccepted => json!({
            "type": "object",
            "properties": {
                "job_id": { "type": "string" },
                "signal": {
                    "type": "string",
                    "enum": ["terminate", "kill"],
                    "description": "The signal delivered: \
                         `terminate` (SIGTERM) until two are delivered, `kill` (SIGKILL) after."
                },
                "terminates_delivered": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "How many SIGTERMs the server has delivered to the job, \
                         this one included: `1` is the stop, `2` the forced exit."
                }
            },
            "required": ["job_id", "signal", "terminates_delivered"]
        }),
        Body::OutOfContract => json!({
            "type": "object",
            "additionalProperties": true,
            "description":
                "Ad-hoc body outside the `/api/v1` value contract; shape is not \
                 pinned and may change without a version bump."
        }),
    };
    json!({
        "description": resp.description,
        "content": { "application/json": { "schema": schema } }
    })
}

// --- validation ---

/// Validate the generated document against the embedded OpenAPI 3.1 meta-schema
/// (structure) and confirm every internal `$ref` resolves (wiring).
///
/// # Errors
///
/// Returns an error if the meta-schema rejects the document, or if any `$ref`
/// points at a component that is not present (including a Draft-07
/// `#/definitions/…` ref that escaped rewriting).
fn validate_document(doc: &Value) -> Result<()> {
    // 1. Structural validation against the OpenAPI 3.1 meta-schema.
    let metaschema: Value = serde_json::from_str(OAS_31_METASCHEMA)
        .context("parsing embedded OpenAPI 3.1 meta-schema")?;
    // boon's `CompileError` is not `Send + Sync + StdError`, so it cannot flow
    // through anyhow's `.context()`; stringify it at the boundary instead.
    let mut schemas = boon::Schemas::new();
    let mut compiler = boon::Compiler::new();
    compiler
        .add_resource(OAS_31_METASCHEMA_ID, metaschema)
        .map_err(|e| anyhow::anyhow!("registering the OpenAPI 3.1 meta-schema: {e}"))?;
    let sch = compiler
        .compile(OAS_31_METASCHEMA_ID, &mut schemas)
        .map_err(|e| anyhow::anyhow!("compiling the OpenAPI 3.1 meta-schema: {e}"))?;
    if let Err(err) = schemas.validate(doc, sch) {
        bail!("document failed OpenAPI 3.1 meta-schema validation:\n{err}");
    }

    let components = doc
        .pointer("/components/schemas")
        .and_then(Value::as_object)
        .context("document has no components/schemas object")?;

    // 2. Dialect: the OpenAPI 3.1 meta-schema treats each schema object as
    //    opaque (its `$dynamicRef` plug point admits any subschema), so it does
    //    NOT catch a Draft-07 construct that is invalid in JSON Schema 2020-12
    //    (e.g. tuple `items: [...]`). Validate every component against the
    //    bundled 2020-12 meta-schema so the dialect bridge is actually enforced
    //    in CI, with no node dependency.
    const METASCHEMA_2020_12: &str = "https://json-schema.org/draft/2020-12/schema";
    let mut dialect_schemas = boon::Schemas::new();
    let mut dialect_compiler = boon::Compiler::new();
    let dialect_sch = dialect_compiler
        .compile(METASCHEMA_2020_12, &mut dialect_schemas)
        .map_err(|e| anyhow::anyhow!("compiling the JSON Schema 2020-12 meta-schema: {e}"))?;
    let mut invalid = Vec::new();
    for (name, component) in components {
        if dialect_schemas.validate(component, dialect_sch).is_err() {
            invalid.push(name.clone());
        }
    }
    if !invalid.is_empty() {
        invalid.sort();
        bail!(
            "{} component schema(s) are not valid JSON Schema 2020-12 (the \
             OpenAPI 3.1 dialect): {}. The Draft-07 → 2020-12 bridge is \
             incomplete.",
            invalid.len(),
            invalid.join(", ")
        );
    }

    // 3. Ref-resolution: the meta-schemas check structure, not that refs
    //    resolve. This is the real proof the hoist + rewrite wired every type.
    let mut dangling = Vec::new();
    collect_dangling_refs(doc, components, &mut dangling);
    if !dangling.is_empty() {
        dangling.sort();
        dangling.dedup();
        bail!(
            "document has {} unresolved $ref(s): {}",
            dangling.len(),
            dangling.join(", ")
        );
    }
    Ok(())
}

/// Walk the document collecting any `$ref` that does not resolve to a known
/// component (and any Draft-07 `#/definitions/…` ref that survived rewriting).
fn collect_dangling_refs(value: &Value, components: &Map<String, Value>, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(reference)) = map.get("$ref") {
                if let Some(name) = reference.strip_prefix("#/components/schemas/") {
                    if !components.contains_key(name) {
                        out.push(reference.clone());
                    }
                } else if reference.starts_with("#/definitions/") {
                    out.push(reference.clone());
                }
            }
            for child in map.values() {
                collect_dangling_refs(child, components, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_dangling_refs(item, components, out);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::api_v1_routes;
    use std::collections::HashSet;

    /// The generated document validates against the OpenAPI 3.1 meta-schema and
    /// has no dangling refs — this is the production code path run end to end.
    #[test]
    fn document_is_valid_openapi_31() {
        let doc = build_document().expect("build");
        validate_document(&doc).expect("generated document must be valid OpenAPI 3.1");
        assert_eq!(doc["openapi"], "3.1.0");
    }

    /// Every registered payload type is reachable as a component, and the
    /// contract types the paths reference are present.
    #[test]
    fn components_cover_registered_and_referenced_types() {
        let components = build_components().expect("components");
        // Sanity: the shared embedded type deduped to exactly one entry.
        assert!(components.contains_key("AdapterConfig"));
        // The response/request component names the route table references.
        for name in [
            "MetaOutput",
            "LineageOutput",
            "ColumnLineageOutput",
            "ModelHistoryOutput",
            "MetricsOutput",
            "HistoryOutput",
            "CompileOutput",
            "DagOutput",
            "JobStatus",
            "JobListOutput",
            "HealthOutput",
            "ModelListOutput",
            "ModelDetailOutput",
            "DagLayersOutput",
            "DagStatusOutput",
            "ProjectOutput",
            "ProductListOutput",
            "ProductStatusOutput",
            "ProductJournalOutput",
            "ProductMonthCostOutput",
            "ReviewQueueOutput",
            "ReviewStatusOutput",
            "BriefOutput",
            "AuditScorecardOutput",
            "AuditForOutput",
            "AuditOutput",
            "ComplianceOutput",
            "ReplayCheckOutput",
            "RecipeHistoryOutput",
            "CatalogOutput",
            "PackageListOutput",
            "HooksListOutput",
            "RetentionStatusOutput",
            "GcReportOutput",
            "LintOutput",
            "DoctorOutput",
            "EstimateOutput",
            "FreshnessOutput",
            "ErrorEnvelope",
            "JobRequest",
        ] {
            assert!(components.contains_key(name), "missing component `{name}`");
        }
        // No Draft-07 markers survived into any component.
        for (name, schema) in &components {
            assert!(
                !schema.to_string().contains("#/definitions/"),
                "component `{name}` still carries a Draft-07 #/definitions/ ref"
            );
            assert!(
                !schema.to_string().contains("\"$schema\""),
                "component `{name}` still carries a $schema marker"
            );
            assert!(
                !has_array_items(schema),
                "component `{name}` still carries a Draft-07 tuple `items: [..]` \
                 (must be bridged to `prefixItems`)"
            );
        }
        // The one known tuple (`doctor` HealthCheck.details) must have bridged.
        assert!(
            components
                .values()
                .any(|s| s.to_string().contains("prefixItems")),
            "expected at least one tuple to be bridged to `prefixItems`"
        );
    }

    /// True if any object in the tree has an array-valued `items` (the invalid
    /// Draft-07 tuple form that must have become `prefixItems`).
    fn has_array_items(value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                if matches!(map.get("items"), Some(Value::Array(_))) {
                    return true;
                }
                map.values().any(has_array_items)
            }
            Value::Array(items) => items.iter().any(has_array_items),
            _ => false,
        }
    }

    /// The generated output is byte-stable across runs — the drift gate relies
    /// on this.
    /// The five estate routes answer `200` with their typed component, not
    /// an out-of-contract body. The path-set test cannot see a body change,
    /// so this pins each mapping by name.
    #[test]
    fn estate_routes_reference_their_typed_components() {
        let doc = build_document().expect("document");
        for (path, component) in [
            ("/api/v1/health", "HealthOutput"),
            ("/api/v1/models", "ModelListOutput"),
            ("/api/v1/models/{name}", "ModelDetailOutput"),
            ("/api/v1/dag/layers", "DagLayersOutput"),
            ("/api/v1/dag/status", "DagStatusOutput"),
            ("/api/v1/project", "ProjectOutput"),
            ("/api/v1/products", "ProductListOutput"),
            ("/api/v1/products/{name}", "ProductStatusOutput"),
            ("/api/v1/products/{name}/journal", "ProductJournalOutput"),
            ("/api/v1/cost/month", "ProductMonthCostOutput"),
            ("/api/v1/review/queue", "ReviewQueueOutput"),
            ("/api/v1/review/{plan_id}/status", "ReviewStatusOutput"),
            ("/api/v1/review/{plan_id}", "ReviewOutput"),
            ("/api/v1/models/{name}/rows", "PreviewRowsOutput"),
            ("/api/v1/brief", "BriefOutput"),
            ("/api/v1/audit/scorecard", "AuditScorecardOutput"),
            ("/api/v1/custody/{subject}", "AuditForOutput"),
            ("/api/v1/audit", "AuditOutput"),
            ("/api/v1/compliance", "ComplianceOutput"),
            ("/api/v1/runs/{id}/replay-check", "ReplayCheckOutput"),
            ("/api/v1/recipes/{hash}/history", "RecipeHistoryOutput"),
            ("/api/v1/catalog", "CatalogOutput"),
            ("/api/v1/packages", "PackageListOutput"),
            ("/api/v1/hooks", "HooksListOutput"),
            ("/api/v1/retention", "RetentionStatusOutput"),
            ("/api/v1/gc/derivable", "GcReportOutput"),
            ("/api/v1/lint", "LintOutput"),
            ("/api/v1/doctor", "DoctorOutput"),
            ("/api/v1/estimate", "EstimateOutput"),
            ("/api/v1/freshness", "FreshnessOutput"),
        ] {
            let schema = &doc["paths"][path]["get"]["responses"]["200"]["content"]["application/json"]
                ["schema"];
            assert_eq!(
                schema["$ref"],
                json!(format!("#/components/schemas/{component}")),
                "{path} must answer with {component}, got {schema}"
            );
        }
    }

    #[test]
    fn generation_is_deterministic() {
        let a = serde_json::to_string_pretty(&build_document().unwrap()).unwrap();
        let b = serde_json::to_string_pretty(&build_document().unwrap()).unwrap();
        assert_eq!(a, b, "OpenAPI generation must be deterministic");
    }

    /// The `paths` table covers exactly the routes the live axum router serves.
    /// This is the anti-drift guard: adding a route to `api.rs` (and to
    /// `api_v1_routes`) fails here until it is added to the route table.
    #[test]
    fn paths_match_live_router_routes() {
        let from_table: HashSet<String> = route_table()
            .into_iter()
            .map(|r| format!("{} {}", r.method.to_uppercase(), r.path))
            .collect();
        // `api_v1_routes` uses the same `{param}` brace syntax as our table.
        let from_router: HashSet<String> = api_v1_routes().into_iter().collect();
        assert_eq!(
            from_table,
            from_router,
            "OpenAPI paths table drifted from crate::api::router.\n  \
             only in table: {:?}\n  only in router: {:?}",
            from_table.difference(&from_router).collect::<Vec<_>>(),
            from_router.difference(&from_table).collect::<Vec<_>>(),
        );
    }

    /// The auth-exempt health route carries `security: []`; a contract route
    /// inherits the global bearer requirement (no per-op override).
    #[test]
    fn health_is_auth_exempt_meta_is_not() {
        let doc = build_document().unwrap();
        let health = &doc["paths"]["/api/v1/health"]["get"];
        assert_eq!(health["security"], json!([]));
        let meta = &doc["paths"]["/api/v1/meta"]["get"];
        assert!(meta.get("security").is_none());
    }
}
