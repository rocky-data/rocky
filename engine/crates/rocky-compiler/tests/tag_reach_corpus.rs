//! Where column lineage sees a `[classification]` tag today, and where it
//! does not (#3371).
//!
//! `W004` checks a tag on one model at a time: nothing follows it to the
//! models downstream. This corpus pins what the semantic graph records in 20
//! small DuckDB projects, before anything is built on it:
//!
//! ```text
//! raw.customers ──▶ stg_customers (email = "pii") ──▶ out, in one shape per case
//! ```
//!
//! A model is *proven* when `lineage_is_provably_complete` passes,
//! `ModelSchema::lineage_is_incomplete` is false and
//! `ModelSchema::schema_is_complete` is true. The dangerous result is
//! [`Reach::Missed`]: the tag flows, no edge shows it, and every model claims
//! to be proven. Such a case is listed in [`KNOWN_MISSED`].
//!
//! When a lineage change moves a row, update the row on purpose.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rocky_compiler::compile::{CompileResult, CompilerConfig, compile};
use rocky_compiler::operand_check::{OperandDialect, TargetDialects};
use rocky_sql::lineage::{LineageGap, RowSelectionKind, extract_lineage_with};
use rocky_sql::lineage_complete::lineage_is_provably_complete;

/// The flow cases where no edge shows the tag although every model on the
/// path is proven: silent leaks.
const KNOWN_MISSED: &[&str] = &[];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reach {
    /// Flow: the graph has the edge from the tagged column.
    Traced,
    /// Flow: no edge, and a model on the path is not proven.
    Flagged,
    /// Flow: no edge, and every model on the path is proven.
    Missed,
    /// Control: no edge from `email`, and every model on the path is proven.
    Clean,
    /// Control: no edge from `email`, and a model on the path is not proven.
    Refused,
    /// Control: an edge from `email` that the SQL does not have.
    FalseTag,
}
use Reach::{Clean, FalseTag, Flagged, Missed, Refused, Traced};

/// What the SQL of a case does with `email`, and so which edge to look for.
#[derive(Debug, Clone, Copy)]
enum Flow {
    /// This column of `out` holds a value made from it.
    Value(&'static str),
    /// It decides which rows or groups `out` has.
    Rows(RowSelectionKind),
    /// Nothing: a control.
    Nothing,
}

/// A model file: name, extension, body.
type File = (&'static str, &'static str, &'static str);

struct Case {
    name: &'static str,
    files: &'static [File],
    /// The key of `email` in the `[classification]` block of `stg_customers`.
    tag_key: &'static str,
    /// The table whose `email` the case starts from.
    from: &'static str,
    flow: Flow,
    reach: Reach,
    /// Why models on the path are not proven, as [`doubts`] words it. A
    /// `Traced` case can have doubts too.
    doubts: &'static [&'static str],
}

/// A case that starts from the tagged column of `stg_customers`.
const fn case(
    name: &'static str,
    files: &'static [File],
    flow: Flow,
    reach: Reach,
    doubts: &'static [&'static str],
) -> Case {
    Case {
        name,
        files,
        tag_key: "email",
        from: "stg_customers",
        flow,
        reach,
        doubts,
    }
}

const RENAME: &str = "SELECT id, email AS contact FROM stg_customers";
const GROUP_BY_ALL: &[File] = &[(
    "out",
    "sql",
    "SELECT SUBSTR(email, 1, 1) AS initial, COUNT(*) AS n FROM stg_customers GROUP BY ALL",
)];

/// The 20 cases. `GROUP BY ALL` has two rows, one for each result, and a
/// `.rocky` twin has its own row, named after its `.sql` row.
const CASES: &[Case] = &[
    // Ten cases where the value flows.
    case(
        "rename",
        &[("out", "sql", RENAME)],
        Flow::Value("contact"),
        Traced,
        &[],
    ),
    case(
        "rename.rocky",
        &[(
            "out",
            "rocky",
            "from stg_customers\nderive {\n    contact: email\n}\nselect {\n    id,\n    contact\n}\n",
        )],
        Flow::Value("contact"),
        Traced,
        &[],
    ),
    case(
        "expression",
        &[(
            "out",
            "sql",
            "SELECT id, CONCAT(email, '-x') AS k FROM stg_customers",
        )],
        Flow::Value("k"),
        Traced,
        &[],
    ),
    case(
        "case condition",
        &[(
            "out",
            "sql",
            "SELECT id, CASE WHEN email LIKE '%@acme.com' THEN 'staff' ELSE 'other' END AS kind \
             FROM stg_customers",
        )],
        Flow::Value("kind"),
        Traced,
        &[],
    ),
    case(
        "aggregate",
        &[(
            "out",
            "sql",
            "SELECT country, MAX(email) AS any_email FROM stg_customers GROUP BY country",
        )],
        Flow::Value("any_email"),
        Traced,
        &[],
    ),
    case(
        "window value",
        &[(
            "out",
            "sql",
            "SELECT id, FIRST_VALUE(email) OVER (PARTITION BY country ORDER BY signup_ts) \
             AS first_email FROM stg_customers",
        )],
        Flow::Value("first_email"),
        Traced,
        &[],
    ),
    case(
        "two models",
        &[
            ("mid", "sql", "SELECT id, email AS e FROM stg_customers"),
            ("out", "sql", "SELECT id, e AS contact FROM mid"),
        ],
        Flow::Value("contact"),
        Traced,
        &[],
    ),
    case(
        "star",
        &[("out", "sql", "SELECT * FROM stg_customers")],
        Flow::Value("email"),
        Traced,
        &[],
    ),
    case(
        "with body",
        &[(
            "out",
            "sql",
            "WITH c AS (SELECT id, email AS e FROM stg_customers) SELECT id, e FROM c",
        )],
        Flow::Value("e"),
        Traced,
        &["out: not provably complete"],
    ),
    case(
        "union in a with body",
        &[(
            "out",
            "sql",
            "WITH u AS (SELECT id, country AS v FROM stg_customers \
             UNION ALL SELECT id, email FROM stg_customers) SELECT id, v FROM u",
        )],
        Flow::Value("v"),
        Flagged,
        &["out: not provably complete", "out: gap SetOperation"],
    ),
    case(
        "scalar subquery",
        &[(
            "out",
            "sql",
            "SELECT o.id, (SELECT MAX(c.email) FROM stg_customers c WHERE c.id = o.customer_id) \
             AS e FROM stg_orders o",
        )],
        Flow::Value("e"),
        Flagged,
        &["out: not provably complete", "out: gap SubqueryExpression"],
    ),
    // Five more cases where it flows.
    case(
        "filter",
        &[(
            "out",
            "sql",
            "SELECT id, country FROM stg_customers WHERE email LIKE '%@acme.com'",
        )],
        Flow::Rows(RowSelectionKind::Filter),
        Traced,
        &[],
    ),
    case(
        "filter.rocky",
        &[(
            "out",
            "rocky",
            "from stg_customers\nwhere ends_with(email, \"@acme.com\")\nselect {\n    id,\n    \
             country\n}\n",
        )],
        Flow::Rows(RowSelectionKind::Filter),
        Traced,
        &[],
    ),
    case(
        "natural join",
        &[(
            "out",
            "sql",
            "SELECT c.id, s.segment FROM stg_customers c NATURAL JOIN stg_segments s",
        )],
        Flow::Rows(RowSelectionKind::JoinKey),
        Flagged,
        &["out: gap NaturalJoin"],
    ),
    case(
        "group by all: output column",
        GROUP_BY_ALL,
        Flow::Value("initial"),
        Traced,
        &["out: gap GroupByAll"],
    ),
    case(
        "group by all: group key",
        GROUP_BY_ALL,
        Flow::Rows(RowSelectionKind::GroupBy),
        Flagged,
        &["out: gap GroupByAll"],
    ),
    Case {
        tag_key: "EMAIL",
        ..case(
            "tag key in another case",
            &[("out", "sql", RENAME)],
            Flow::Value("contact"),
            Traced,
            &[],
        )
    },
    Case {
        from: "raw.customers",
        ..case(
            "raw table",
            &[("out", "sql", "SELECT id, email FROM raw.customers")],
            Flow::Value("email"),
            Traced,
            &[],
        )
    },
    // Five controls: `email` does not flow.
    case(
        "control: other columns",
        &[("out", "sql", "SELECT id, country FROM stg_customers")],
        Flow::Nothing,
        Clean,
        &[],
    ),
    case(
        "control: count star",
        &[(
            "out",
            "sql",
            "SELECT country, COUNT(*) AS n FROM stg_customers GROUP BY country",
        )],
        Flow::Nothing,
        Clean,
        &[],
    ),
    case(
        "control: alias named email",
        &[(
            "out",
            "sql",
            "SELECT id, country AS email FROM stg_customers",
        )],
        Flow::Nothing,
        Clean,
        &[],
    ),
    case(
        "control: with body",
        &[(
            "out",
            "sql",
            "WITH c AS (SELECT id, country FROM stg_customers) SELECT id, country FROM c",
        )],
        Flow::Nothing,
        Refused,
        &["out: not provably complete"],
    ),
    case(
        "control: star over a clean model",
        &[
            ("clean", "sql", "SELECT id, country FROM stg_customers"),
            ("out", "sql", "SELECT * FROM clean"),
        ],
        Flow::Nothing,
        Clean,
        &[],
    ),
];

const STAGING: &[File] = &[
    (
        "stg_customers",
        "sql",
        "SELECT id, email, country, signup_ts FROM raw.customers",
    ),
    (
        "stg_orders",
        "sql",
        "SELECT id, customer_id, amount FROM raw.orders",
    ),
    (
        "stg_segments",
        "sql",
        "SELECT email, segment FROM raw.segments",
    ),
];

fn compile_case(case: &Case) -> CompileResult {
    let dir = tempfile::tempdir().unwrap();
    for (name, ext, body) in STAGING.iter().chain(case.files) {
        let tags = if *name == "stg_customers" {
            format!("[classification]\n{} = \"pii\"\n", case.tag_key)
        } else {
            String::new()
        };
        write_file(
            dir.path(),
            &format!("{name}.toml"),
            &format!(
                "name = \"{name}\"\n\n[target]\ncatalog = \"warehouse\"\nschema = \"main\"\n\
                 table = \"{name}\"\n\n{tags}"
            ),
        );
        write_file(dir.path(), &format!("{name}.{ext}"), body);
    }
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
        ..Default::default()
    })
    .unwrap_or_else(|e| panic!("{}: {e:?}", case.name));
    assert!(
        !result.has_errors,
        "{}: {:?}",
        case.name, result.diagnostics
    );
    result
}

fn write_file(dir: &Path, name: &str, body: &str) {
    std::fs::write(dir.join(name), body).unwrap();
}

/// The column of `stg_customers` its sidecar tags `pii`, as the graph spells
/// it. The key matches in any ASCII case, as DuckDB matches a column name.
fn tagged_column(result: &CompileResult) -> String {
    let model = result.project.model("stg_customers").unwrap();
    let tagged = |column: &str| {
        let mut tags = model.config.classification.iter();
        tags.any(|(key, tag)| tag == "pii" && key.eq_ignore_ascii_case(column))
    };
    let schema = result.semantic_graph.model_schema("stg_customers").unwrap();
    let columns: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    let mut hits = columns.into_iter().filter(|c| tagged(c));
    let hit = hits.next().expect("a tagged column").to_string();
    assert_eq!(hits.next(), None);
    hit
}

/// The columns of `out` with a value edge that starts at `from`.`column`.
fn value_reach(result: &CompileResult, from: &str, column: &str) -> BTreeSet<String> {
    let graph = &result.semantic_graph;
    let schema = graph.model_schema("out").unwrap();
    let outputs = schema.columns.iter().map(|c| c.name.clone());
    outputs
        .filter(|output| {
            graph
                .trace_column("out", output)
                .iter()
                .any(|e| graph.edge_source_name(e) == from && &*e.source.column == column)
        })
        .collect()
}

/// `out` and every project model above it, nearest first.
fn path(result: &CompileResult) -> Vec<String> {
    let mut path = vec!["out".to_string()];
    let mut next = 0;
    while next < path.len() {
        let schema = result.semantic_graph.model_schema(&path[next]).unwrap();
        for up in &schema.upstream {
            if !path.contains(up) {
                path.push(up.clone());
            }
        }
        next += 1;
    }
    path
}

/// Why `model` is not proven. Empty when it is.
fn doubts(result: &CompileResult, model: &str) -> Vec<String> {
    let sql = &result.project.model(model).unwrap().sql;
    let schema = result.semantic_graph.model_schema(model).unwrap();
    let mut doubts = Vec::new();
    if !lineage_is_provably_complete(sql, result.project.target_dialects.parse_dialect(model)) {
        doubts.push(format!("{model}: not provably complete"));
    }
    if schema.lineage_is_incomplete() {
        let gaps = schema.lineage_gaps.as_ref().expect("gaps are computed");
        doubts.extend(gaps.iter().map(|gap| format!("{model}: gap {gap:?}")));
    }
    if !schema.schema_is_complete() {
        doubts.push(format!("{model}: columns not complete"));
    }
    doubts
}

/// The result of `case` today, and the doubts on its path.
fn measure(case: &Case) -> (Reach, Vec<String>) {
    let result = compile_case(case);
    let graph = &result.semantic_graph;
    let column = tagged_column(&result);
    let path = path(&result);
    // Without this, a path that lost its upstream would read as proven.
    assert_eq!(
        path.iter().any(|m| m == "stg_customers"),
        case.from == "stg_customers",
        "{}: {path:?}",
        case.name
    );
    let doubts: Vec<String> = path.iter().flat_map(|m| doubts(&result, m)).collect();

    let values = value_reach(&result, case.from, &column);
    let consumers = graph.row_selection_consumers(case.from, &column);
    let rows: Vec<RowSelectionKind> = consumers
        .iter()
        .filter(|e| path.iter().any(|m| **m == *e.target_model))
        .map(|e| e.kind)
        .collect();

    let edge = match case.flow {
        Flow::Value(output) => {
            let schema = graph.model_schema("out").unwrap();
            assert!(
                schema.columns.iter().any(|c| c.name == output),
                "{}: `out` has no column `{output}`",
                case.name
            );
            values.contains(output)
        }
        Flow::Rows(kind) => rows.contains(&kind),
        Flow::Nothing => !values.is_empty() || !rows.is_empty(),
    };
    let reach = match (case.flow, edge, doubts.is_empty()) {
        (Flow::Nothing, true, _) => FalseTag,
        (Flow::Nothing, false, true) => Clean,
        (Flow::Nothing, false, false) => Refused,
        (_, true, _) => Traced,
        (_, false, true) => Missed,
        (_, false, false) => Flagged,
    };
    (reach, doubts)
}

#[test]
fn every_case_gives_its_pinned_result() {
    let mut names = BTreeSet::new();
    let mut moved = Vec::new();
    let mut missed = Vec::new();
    for case in CASES {
        assert!(names.insert(case.name), "{} is listed twice", case.name);
        let (reach, doubts) = measure(case);
        if reach == Missed {
            missed.push(case.name);
        }
        if reach != case.reach || doubts != case.doubts {
            moved.push(format!(
                "{}: pinned {:?} {:?}, measured {reach:?} {doubts:?}",
                case.name, case.reach, case.doubts
            ));
        }
    }
    // 20 cases, one more `GROUP BY ALL` result and two `.rocky` twins.
    assert_eq!(CASES.len(), 23);
    assert!(moved.is_empty(), "{}", moved.join("\n"));
    assert_eq!(missed, KNOWN_MISSED);
}

#[test]
fn no_control_is_a_false_tag() {
    let controls: Vec<&Case> = CASES
        .iter()
        .filter(|c| matches!(c.flow, Flow::Nothing))
        .collect();
    assert_eq!(controls.len(), 5);
    for case in controls {
        assert_ne!(measure(case).0, FalseTag, "{}", case.name);
    }
}

#[test]
fn a_rocky_twin_gives_the_result_of_its_sql_file() {
    let mut twins = 0;
    for twin in CASES {
        let Some(name) = twin.name.strip_suffix(".rocky") else {
            continue;
        };
        let sql = CASES.iter().find(|c| c.name == name).unwrap();
        assert_eq!(measure(twin), measure(sql), "{name}");
        twins += 1;
    }
    assert_eq!(twins, 2);
}

/// The rows of `out` on DuckDB when the two customers have these addresses.
fn rows_of_out(case: &Case, emails: [&str; 2]) -> Vec<String> {
    let result = compile_case(case);
    let db = duckdb::Connection::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE SCHEMA raw;
         CREATE TABLE raw.customers AS SELECT * FROM (VALUES
           (1, '{}', 'PT', TIMESTAMP '2026-01-01'),
           (2, '{}', 'PT', TIMESTAMP '2026-01-02')) t(id, email, country, signup_ts);
         CREATE TABLE raw.orders AS SELECT 10 AS id, 1 AS customer_id, 5 AS amount;
         CREATE TABLE raw.segments AS SELECT 'a@acme.com' AS email, 'vip' AS segment;",
        emails[0], emails[1]
    ))
    .unwrap();
    for (name, _, _) in STAGING.iter().chain(case.files) {
        let sql = &result.project.model(name).unwrap().sql;
        db.execute_batch(&format!("CREATE VIEW {name} AS {sql}"))
            .unwrap_or_else(|e| panic!("{}: {e}", case.name));
    }
    let mut query = db
        .prepare("SELECT CAST(o AS VARCHAR) FROM out o ORDER BY 1")
        .unwrap();
    let rows = query.query_map([], |row| row.get(0)).unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

/// The corpus labels each case as a flow or a control by hand. DuckDB checks
/// the label: new addresses change `out` exactly when `email` flows into it.
#[test]
fn duckdb_agrees_which_cases_carry_the_tagged_column() {
    for case in CASES {
        let before = rows_of_out(case, ["a@acme.com", "b@acme.com"]);
        let after = rows_of_out(case, ["y@globex.com", "z@globex.com"]);
        assert!(!before.is_empty(), "{}", case.name);
        assert_eq!(
            before != after,
            !matches!(case.flow, Flow::Nothing),
            "{}: {before:?} {after:?}",
            case.name
        );
    }
}

/// How much of a real project lineage cannot prove: the recorded
/// `fivetran/stripe` dbt package. Its models are not compiled as a Rocky
/// project here, so `ModelSchema::schema_is_complete` is left out.
#[test]
fn the_stripe_package_counts_are_pinned() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../rocky/tests/fixtures/dbt-package-stripe/compiled/target/manifest.json");
    let manifest: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
    let models: BTreeMap<&str, &serde_json::Value> = manifest["nodes"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, node)| node["resource_type"] == "model")
        .map(|(id, node)| (id.as_str(), node))
        .collect();
    let dialect = OperandDialect::DuckDb.parse_dialect();

    let mut unproven = BTreeSet::new();
    let mut not_provably_complete = 0;
    let mut with_gaps = 0;
    let mut per_gap: BTreeMap<LineageGap, usize> = BTreeMap::new();
    for (id, node) in &models {
        let sql = node["compiled_code"].as_str().unwrap();
        let lineage = extract_lineage_with(sql, dialect).unwrap_or_else(|e| panic!("{id}: {e}"));
        let gaps = lineage.lineage_gaps.expect("gaps are computed");
        let complete = lineage_is_provably_complete(sql, dialect);
        not_provably_complete += usize::from(!complete);
        with_gaps += usize::from(!gaps.is_empty());
        if !complete || !gaps.is_empty() {
            unproven.insert(*id);
        }
        for gap in gaps {
            *per_gap.entry(gap).or_default() += 1;
        }
    }
    let direct = unproven.len();

    // A model that reads an unproven model is unproven too.
    loop {
        let reached: Vec<&str> = models
            .iter()
            .filter(|(id, node)| {
                let upstream = node["depends_on"]["nodes"].as_array().unwrap();
                !unproven.contains(*id)
                    && upstream
                        .iter()
                        .any(|up| unproven.contains(up.as_str().unwrap()))
            })
            .map(|(id, _)| *id)
            .collect();
        if reached.is_empty() {
            break;
        }
        unproven.extend(reached);
    }

    assert_eq!(models.len(), 65);
    assert_eq!((not_provably_complete, with_gaps), (42, 27));
    // Every model that reads another model is unproven by itself, so the
    // dependencies add none.
    assert_eq!(direct, 42);
    assert_eq!(unproven.len(), 42);
    let pinned = [
        (LineageGap::SetOperation, 4),
        (LineageGap::CteBodyRowSelection, 27),
        (LineageGap::UnattributedColumn, 2),
    ];
    assert_eq!(per_gap, BTreeMap::from(pinned));
}
