//! Every verdict here is checked against the bundled DuckDB: a query Rocky
//! reports must be one DuckDB refuses at bind time for its types, and a query
//! in an accept list must be one DuckDB binds.

use super::*;
use crate::compile::{CompilerConfig, compile_preloaded_models, default_type_mapper};
use crate::operand_check::TargetDialects;
use rocky_core::models::{Model, ModelConfig, StrategyConfig, TargetConfig};

const SEED: &str = "
CREATE SCHEMA raw;
CREATE SCHEMA other;
CREATE TABLE raw.orders (
    order_id BIGINT, qty INTEGER, amount DOUBLE, price DECIMAL(10, 2), status VARCHAR,
    is_paid BOOLEAN, order_date DATE, loaded_at TIMESTAMP,
    payload STRUCT(qty VARCHAR, status INTEGER), tags VARCHAR[], doc JSON, ref UUID
);
CREATE TABLE raw.customers (order_id BIGINT, name VARCHAR, qty VARCHAR);
CREATE TABLE raw.labels (order_id BIGINT, label VARCHAR);
CREATE TABLE main.orders (order_id BIGINT, qty INTEGER, amount DOUBLE, status VARCHAR);
CREATE TABLE main.up (qty INTEGER);
CREATE TABLE other.hidden (order_id BIGINT, qty VARCHAR, secret VARCHAR);
";

fn db() -> duckdb::Connection {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch("LOAD json").ok();
    // So that DuckDB binds the `x -> ...` lambdas below.
    conn.execute_batch("SET lambda_syntax = 'ENABLE_SINGLE_ARROW'")
        .unwrap();
    conn.execute_batch(SEED).unwrap();
    conn
}

/// The schemas `rocky compile` would read from [`SEED`]. `other.hidden` is
/// left out: a table DuckDB has and Rocky has no schema for.
fn schemas(conn: &duckdb::Connection) -> HashMap<String, Vec<TypedColumn>> {
    let mut stmt = conn
        .prepare(
            "SELECT table_schema, table_name, column_name, data_type \
             FROM information_schema.columns WHERE table_schema <> 'other' \
             ORDER BY table_schema, table_name, ordinal_position",
        )
        .unwrap();
    let rows: Vec<(String, String, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let mut out: HashMap<String, Vec<TypedColumn>> = HashMap::new();
    for (schema, table, name, ty) in rows {
        let column = TypedColumn {
            name,
            data_type: default_type_mapper(&ty),
            nullable: true,
        };
        if schema == "main" {
            out.entry(table.clone()).or_default().push(column.clone());
        }
        out.entry(format!("{schema}.{table}"))
            .or_default()
            .push(column);
    }
    out
}

fn model(name: &str, sql: &str, target: (&str, &str)) -> Model {
    Model {
        drop_existing_kind: None,
        config: ModelConfig {
            name: name.to_string(),
            depends_on: vec![],
            strategy: StrategyConfig::default(),
            target: TargetConfig {
                catalog: "warehouse".to_string(),
                schema: target.0.to_string(),
                table: target.1.to_string(),
            },
            sources: vec![],
            adapter: None,
            intent: None,
            freshness: None,
            tests: vec![],
            format: None,
            format_options: None,
            classification: Default::default(),
            tags: Default::default(),
            governance: Default::default(),
            retention: None,
            budget: None,
            skip: None,
            name_declared: String::new(),
            target_table_declared: String::new(),
        },
        sql: sql.to_string(),
        file_path: format!("models/{name}.sql").into(),
        contract_path: None,
    }
}

struct Setup {
    models: Vec<Model>,
    provenance: SourceProvenance,
    seeds: SeedFunctions,
    target: OperandTarget,
    written_for: Option<OperandDialect>,
    dialects: TargetDialects,
}

impl Setup {
    fn new(sql: &str) -> Self {
        let schemas = schemas(&db());
        Self {
            models: vec![model("m", sql, ("silver", "m"))],
            provenance: SourceProvenance::uniform(schemas.keys(), &SourceSchemaOrigin::Seed),
            seeds: SeedFunctions::default(),
            target: OperandTarget::from(Some(OperandDialect::DuckDb)),
            written_for: None,
            dialects: TargetDialects::default(),
        }
    }

    fn run(self) -> Vec<Diagnostic> {
        let config = CompilerConfig {
            source_schemas: schemas(&db()),
            ..Default::default()
        };
        let result = compile_preloaded_models(self.models, &config).expect("compile");
        check_column_types(
            &result.project.models,
            &result.type_check.typed_models,
            &self.provenance,
            result.semantic_graph.functions(),
            &self.seeds,
            &|_| self.target.clone(),
            self.written_for,
            &self.dialects,
        )
    }
}

impl Setup {
    /// The check alone, for SQL the rest of the compile refuses to read.
    fn run_uncompiled(self) -> Vec<Diagnostic> {
        check_column_types(
            &self.models,
            &schemas(&db()).into_iter().collect(),
            &self.provenance,
            &FunctionRegistry::default(),
            &self.seeds,
            &|_| self.target.clone(),
            self.written_for,
            &self.dialects,
        )
    }
}

fn codes(diagnostics: &[Diagnostic]) -> Vec<String> {
    diagnostics.iter().map(|d| d.code.to_string()).collect()
}

fn check(sql: &str) -> Vec<String> {
    codes(&Setup::new(sql).run())
}

/// DuckDB's refusal, when it refuses.
fn refusal(conn: &duckdb::Connection, sql: &str) -> Option<String> {
    conn.prepare(sql).err().map(|e| e.to_string())
}

/// Whether DuckDB refused for the types E069 and E070 report.
fn for_types(refusal: &str) -> bool {
    refusal.contains("No function matches the given name and argument types")
        || refusal.contains("Cannot mix values of type")
}

#[test]
fn a_column_argument_no_overload_takes_is_refused() {
    let conn = db();
    for sql in [
        "SELECT lower(qty) AS x FROM raw.orders",
        "SELECT LOWER(Qty) AS x FROM RAW.Orders",
        "SELECT abs(status) AS x FROM raw.orders",
        "SELECT upper(is_paid) AS x FROM raw.orders",
        "SELECT abs(order_date) AS x FROM raw.orders",
        "SELECT date_trunc('day', qty) AS x FROM raw.orders",
        "SELECT length(o.qty) AS x FROM raw.orders o",
        "SELECT lower(orders.qty) AS x FROM raw.orders",
        "SELECT lower(qty) AS x FROM orders",
        "SELECT lower((qty)) AS x FROM main.orders",
        "SELECT order_id FROM raw.orders WHERE lower(amount) = 'x'",
        "SELECT o.order_id FROM raw.orders o JOIN raw.labels l ON lower(o.qty) = l.label",
        "SELECT lower(amount) AS x FROM raw.orders o JOIN raw.labels l ON o.order_id = l.order_id",
        "SELECT lower(o.amount) AS x FROM raw.orders o JOIN raw.labels l USING (order_id)",
        "SELECT lower(t.q) AS x FROM (SELECT qty AS q FROM raw.orders) t",
        "SELECT lower(q) AS x FROM (SELECT qty AS q FROM raw.orders)",
        "SELECT lower(t.qty) AS x FROM (SELECT * FROM raw.orders) t",
        "SELECT lower(t.qty) AS x FROM (SELECT o.* FROM raw.orders o) t",
        "WITH c AS (SELECT qty FROM raw.orders) SELECT lower(qty) AS x FROM c",
        "WITH c AS (SELECT * FROM raw.orders), d AS (SELECT * FROM C) SELECT lower(D.qty) AS x FROM d",
        "SELECT 1 AS x FROM raw.labels WHERE EXISTS (SELECT lower(qty) FROM raw.orders)",
        "SELECT lower(qty) AS x FROM raw.orders UNION ALL SELECT label FROM raw.labels",
        "SELECT CASE WHEN qty > 1 THEN upper(amount) END AS x FROM raw.orders",
        "SELECT lower(o.qty) AS x FROM raw.orders o, other.hidden h",
    ] {
        assert_eq!(check(sql), ["E069"], "{sql}");
        let refusal = refusal(&conn, sql);
        assert!(
            refusal.as_deref().is_some_and(for_types),
            "{sql}: {refusal:?}"
        );
    }
}

#[test]
fn branches_with_no_common_type_are_refused() {
    let conn = db();
    for sql in [
        "SELECT coalesce(order_date, status) AS x FROM raw.orders",
        "SELECT coalesce(qty, NULL, status) AS x FROM raw.orders",
        "SELECT coalesce(is_paid, loaded_at) AS x FROM raw.orders",
        "SELECT CASE WHEN is_paid THEN qty ELSE status END AS x FROM raw.orders",
        "SELECT CASE status WHEN 'a' THEN order_date WHEN 'b' THEN amount END AS x FROM raw.orders",
        "SELECT order_id FROM raw.orders WHERE coalesce(qty, status) IS NULL AND is_paid",
        "SELECT coalesce(t.qty, t.status) AS x FROM (SELECT qty, status FROM raw.orders) t",
    ] {
        let got = check(sql);
        assert_eq!(got.len(), 1, "{sql}: {got:?}");
        assert!(got[0] == "E070" || got[0] == "W070", "{sql}: {got:?}");
        let refusal = refusal(&conn, sql);
        assert!(
            refusal.as_deref().is_some_and(for_types),
            "{sql}: {refusal:?}"
        );
    }
    assert_eq!(
        check("SELECT coalesce(qty, status) AS x FROM raw.orders"),
        ["E070"]
    );
}

/// The false refusals the reviews of the first version found (#2686), and
/// their neighbours. DuckDB binds each one.
#[test]
fn what_duckdb_binds_is_not_reported() {
    let conn = db();
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("x.csv");
    std::fs::write(&csv, "qty\nabc\n").unwrap();
    let csv = csv.display().to_string();
    let read_csv = format!("read_csv('{csv}')");
    let mut unparsed = Vec::new();
    for sql in [
        // 1. A relation with no schema merged by `*`, USING or NATURAL.
        format!("SELECT lower(qty) AS x FROM (SELECT r.qty FROM {read_csv} r, orders o) t"),
        format!("SELECT lower(t.qty) AS x FROM (SELECT * FROM {read_csv} r, orders o) t"),
        format!("SELECT lower(qty) AS x FROM {read_csv} r"),
        "SELECT lower(h.qty) AS x FROM other.hidden h JOIN orders o USING (order_id)".into(),
        "SELECT lower(secret) AS x FROM other.hidden NATURAL JOIN raw.labels".into(),
        "SELECT lower(qty) AS x FROM other.hidden h SEMI JOIN orders o ON h.order_id = o.order_id"
            .into(),
        "SELECT lower(qty) AS x FROM other.hidden h ANTI JOIN orders o USING (order_id)".into(),
        // 2. CTE names ignore case.
        "WITH Orders AS (SELECT CAST(amount AS VARCHAR) AS amount FROM raw.orders) \
         SELECT lower(amount) AS x FROM orders"
            .into(),
        "WITH orders AS (SELECT CAST(amount AS VARCHAR) AS amount FROM orders) \
         SELECT lower(amount) AS x FROM ORDERS"
            .into(),
        // 3. A struct field of three parts.
        "SELECT lower(o.payload.qty) AS x FROM raw.orders o".into(),
        "SELECT lower(o.payload.qty) AS x FROM raw.orders o, raw.orders payload".into(),
        "SELECT lower(payload.qty) AS x FROM raw.orders o".into(),
        // 4. A recursive CTE reads itself.
        "WITH RECURSIVE orders AS (SELECT 'a' AS qty UNION ALL \
         SELECT lower(qty) FROM orders WHERE length(qty) < 3) SELECT lower(qty) AS x FROM orders"
            .into(),
        // 6. An arrow lambda parameter.
        "SELECT list_transform(tags, qty -> lower(qty)) AS x FROM raw.orders".into(),
        "SELECT list_filter(tags, qty -> lower(qty) = 'x') AS x FROM raw.orders".into(),
        "SELECT list_filter(tags, qty -> 'x' = lower(qty)) AS x FROM raw.orders".into(),
        // A select-list alias that hides the column.
        "SELECT CAST(qty AS VARCHAR) AS qty, count(*) AS n FROM raw.orders GROUP BY ALL \
         HAVING lower(qty) = '2'"
            .into(),
        "SELECT * REPLACE (CAST(qty AS VARCHAR) AS qty) FROM raw.orders \
         QUALIFY row_number() OVER (ORDER BY lower(ref::VARCHAR)) = 1"
            .into(),
        "SELECT lower(t.qty) AS x FROM (SELECT * REPLACE (CAST(qty AS VARCHAR) AS qty) \
         FROM raw.orders) t"
            .into(),
        "SELECT lower(t.qty) AS x FROM (SELECT * RENAME (qty AS n, status AS qty) \
         FROM raw.orders) t"
            .into(),
        "SELECT lower(t.qty) AS x FROM (SELECT * EXCLUDE (qty), status AS qty \
         FROM raw.orders) t"
            .into(),
        // Outputs that are not the source column.
        "SELECT lower(t.qty) AS x FROM (SELECT status AS qty, qty AS status FROM raw.orders) t"
            .into(),
        "SELECT lower(t.qty) AS x FROM raw.orders AS t(a, b, c, d, qty)".into(),
        "SELECT lower(c.qty) AS x FROM (SELECT status, qty FROM raw.orders) c(qty, status)".into(),
        "WITH c(qty, status) AS (SELECT status, qty FROM raw.orders) SELECT lower(qty) AS x FROM c"
            .into(),
        "SELECT lower(q) AS x FROM (SELECT qty AS q FROM raw.orders UNION ALL \
         SELECT label FROM raw.labels) t"
            .into(),
        // The right branch's integer does not type the whole set operation.
        "SELECT lower(q) AS x FROM (SELECT label AS q FROM raw.labels UNION ALL \
         SELECT qty AS q FROM raw.orders) t"
            .into(),
        // A merged column is the left relation's.
        "SELECT lower(qty) AS x FROM other.hidden h JOIN orders o USING (order_id, qty)".into(),
        "SELECT lower(qty) AS x FROM raw.customers c JOIN raw.orders o USING (order_id, qty)"
            .into(),
        "SELECT lower(t.qty) AS x FROM (SELECT * FROM raw.customers c \
         JOIN raw.orders o USING (order_id, qty)) t"
            .into(),
        "SELECT array_length(m) AS x FROM (SELECT max(status, 2) AS m FROM raw.orders) t".into(),
        "SELECT lower(t.qty) AS x FROM (SELECT payload.qty FROM raw.orders) t".into(),
        "SELECT lower(t.qty) AS x FROM (SELECT unnest(payload) FROM raw.orders) t".into(),
        // A correlated subquery reads its own relation first.
        "SELECT (SELECT lower(qty) FROM raw.customers c WHERE c.order_id = o.order_id LIMIT 1) \
         AS x FROM raw.orders o"
            .into(),
        "SELECT (SELECT max(lower(qty)) FROM other.hidden) AS x FROM raw.orders".into(),
        // Literals, computed values and casts.
        "SELECT lower('x') AS x FROM raw.orders".into(),
        "SELECT lower(CAST(qty AS VARCHAR)) AS x FROM raw.orders".into(),
        "SELECT concat(qty, status) AS x FROM raw.orders".into(),
        "SELECT coalesce(qty, '1') AS x FROM raw.orders".into(),
        "SELECT coalesce(order_date, '2024-01-01') AS x FROM raw.orders".into(),
        "SELECT coalesce(qty, is_paid, price) AS x FROM raw.orders".into(),
        "SELECT coalesce(qty, doc, status) AS x FROM raw.orders".into(),
        "SELECT CASE WHEN qty > 1 THEN 'many' ELSE qty END AS x FROM raw.orders".into(),
        "SELECT (status).lower() AS x FROM raw.orders".into(),
        "SELECT (status).left(qty) AS x FROM raw.orders".into(),
    ] {
        let refused = refusal(&conn, &sql);
        assert!(
            refused.is_none(),
            "the accept list is wrong, DuckDB refuses {sql}: {refused:?}"
        );
        // Rocky's parser does not take a few of these (`SELECT * RENAME`).
        // The check skips such a model, so it proves nothing here.
        if rocky_sql::dialect::ParseDialect::UNTARGETED
            .parse(&sql)
            .is_err()
        {
            unparsed.push(sql.clone());
        }
        let found = Setup::new(&sql).run_uncompiled();
        assert!(found.is_empty(), "{sql}: {:?}", codes(&found));
    }
    assert!(unparsed.len() <= 3, "{unparsed:#?}");
}

/// The fifth false refusal: a project model is not a source, by its name, its target table, or
/// the schema-qualified form of either.
#[test]
fn a_project_model_is_not_judged() {
    for (sql, target) in [
        ("SELECT lower(qty) AS x FROM up", ("silver", "up")),
        ("SELECT lower(qty) AS x FROM up", ("silver", "up_v2")),
        ("SELECT lower(qty) AS x FROM main.up", ("main", "up")),
        ("SELECT lower(qty) AS x FROM main.up", ("silver", "up")),
        ("SELECT lower(qty) AS x FROM raw.orders", ("raw", "ORDERS")),
        ("SELECT lower(qty) AS x FROM orders", ("silver", "orders")),
    ] {
        // A compile types the model over a source of the same key, so the
        // check alone is run too.
        for run in [Setup::run, Setup::run_uncompiled] {
            let mut setup = Setup::new(sql);
            setup
                .models
                .push(model("up", "SELECT CAST('a' AS VARCHAR) AS qty", target));
            assert!(codes(&run(setup)).is_empty(), "{sql} {target:?}");
        }
    }
    // A model of the same table name in another schema is not the source.
    let mut setup = Setup::new("SELECT lower(qty) AS x FROM raw.orders");
    setup
        .models
        .push(model("orders", "SELECT 1 AS a", ("silver", "orders")));
    assert_eq!(codes(&setup.run()), ["E069"]);
}

#[test]
fn only_a_bound_call_over_a_current_schema_is_an_error() {
    let warn = |sql: &str| {
        let diags = Setup::new(sql).run();
        assert!(diags.iter().all(|d| !d.is_error()), "{sql}");
        codes(&diags)
    };
    // DuckDB does not bind a CTE nothing reads, and a macro drops an argument.
    let unused = "WITH c AS (SELECT lower(qty) AS x FROM raw.orders) SELECT 1 AS y";
    assert_eq!(warn(unused), ["W069"]);
    assert_eq!(
        warn("SELECT concat(lower(qty), 'x') AS x FROM raw.orders"),
        ["W069"]
    );
    assert_eq!(
        warn("WITH c AS (SELECT coalesce(qty, status) AS x FROM raw.orders) SELECT * FROM c"),
        ["W070"]
    );
    let mut setup = Setup::new("SELECT lower(qty) AS x FROM raw.orders");
    setup.models[0].config.strategy = StrategyConfig::Ephemeral;
    assert_eq!(codes(&setup.run()), ["W069"]);

    let cached = |trusted| SourceSchemaOrigin::Cache {
        cached_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        trusted,
    };
    for (origin, suffix) in [
        (SourceSchemaOrigin::Seed, "E"),
        (SourceSchemaOrigin::Live, "E"),
        // A cache entry is not tied to one catalog or warehouse, so even a
        // trusted one only warns (#2954).
        (cached(true), "W"),
        (cached(false), "W"),
    ] {
        for (sql, code) in [
            ("SELECT lower(qty) AS x FROM raw.orders", "069"),
            ("SELECT coalesce(qty, status) AS x FROM raw.orders", "070"),
        ] {
            let mut setup = Setup::new(sql);
            let keys: Vec<String> = setup.provenance.origins.keys().cloned().collect();
            setup.provenance = SourceProvenance::uniform(keys.iter(), &origin);
            assert_eq!(
                codes(&setup.run()),
                [format!("{suffix}{code}")],
                "{origin:?}"
            );
        }
    }
    // A schema of unknown origin proves nothing.
    let mut setup = Setup::new("SELECT lower(qty) AS x FROM raw.orders");
    setup.provenance = SourceProvenance::default();
    assert!(setup.run().is_empty());
}

/// A seed that may change the DuckDB session makes every finding a warning:
/// DuckDB accepts each of these queries in the seed's session (#2686).
#[test]
fn a_seed_that_changes_the_session_is_not_an_error() {
    for (sql, session, code) in [
        (
            "SELECT lower(qty) AS x FROM raw.orders",
            "SET old_implicit_casting = true",
            "069",
        ),
        (
            "SELECT coalesce(qty, status) AS x FROM raw.orders",
            "SET old_implicit_casting = true",
            "070",
        ),
        // The bare name reads `first.orders`, where `qty` is text.
        (
            "SELECT lower(qty) AS x FROM orders",
            "CREATE SCHEMA first; CREATE TABLE first.orders (qty VARCHAR); \
             SET search_path = 'first,main'",
            "069",
        ),
        // DuckDB reads the catalog `raw`; Rocky types the schema `x.raw`.
        (
            "SELECT lower(qty) AS x FROM raw.orders",
            "DROP SCHEMA raw CASCADE; ATTACH ':memory:' AS x; CREATE SCHEMA x.raw; \
             CREATE TABLE x.raw.orders (qty INTEGER); ATTACH ':memory:' AS raw; \
             CREATE TABLE raw.main.orders (qty VARCHAR)",
            "069",
        ),
    ] {
        let conn = db();
        assert!(refusal(&conn, sql).is_some(), "{sql}");
        conn.execute_batch(session).unwrap();
        assert_eq!(refusal(&conn, sql), None, "{sql}");

        assert_eq!(check(sql), [format!("E{code}")], "{sql}");
        let mut setup = Setup::new(sql);
        setup.seeds.session_change = crate::function_check::seed_session_change_in_text(session);
        let found = setup.run();
        assert_eq!(codes(&found), [format!("W{code}")], "{sql}");
        assert!(
            found[0].message.contains("`data/seed.sql` may run `"),
            "{}",
            found[0].message
        );
    }
    // The warning stays a warning beside a seed that could not be read.
    let mut setup = Setup::new("SELECT lower(qty) AS x FROM raw.orders");
    setup.seeds.session_change = Some("SET");
    setup
        .seeds
        .unreadable
        .push(crate::function_check::UnreadableSeed {
            path: "data/seed.sql".into(),
            error: "no".into(),
            kind: crate::function_check::UnreadableKind::SeedFile,
        });
    assert_eq!(codes(&setup.run()), ["W069"]);
}

/// The message says where the type came from, and why it is a warning.
#[test]
fn the_message_names_the_seed_file_and_the_reason() {
    let text = |sql: &str, origin: SourceSchemaOrigin| {
        let mut setup = Setup::new(sql);
        let keys: Vec<String> = setup.provenance.origins.keys().cloned().collect();
        setup.provenance = SourceProvenance::uniform(keys.iter(), &origin);
        let found = setup.run();
        assert_eq!(found.len(), 1, "{sql}");
        format!(
            "{} {}",
            found[0].message,
            found[0].suggestion.as_deref().unwrap_or_default()
        )
    };
    for sql in [
        "SELECT lower(qty) AS x FROM raw.orders",
        "SELECT coalesce(qty, status) AS x FROM raw.orders",
    ] {
        let seed = text(sql, SourceSchemaOrigin::Seed);
        assert!(seed.contains("in the seed file `data/seed.sql`"), "{seed}");
        assert!(seed.contains("correct the seed file"), "{seed}");
        let live = text(sql, SourceSchemaOrigin::Live);
        assert!(!live.contains("seed"), "{live}");
    }
    // `TRY` drops no argument, so the reason must not say one is dropped.
    let call = text(
        "SELECT try(lower(qty)) AS x FROM raw.orders",
        SourceSchemaOrigin::Seed,
    );
    assert!(call.contains("an argument of another call"), "{call}");
    assert!(!call.contains("macro drops"), "{call}");
}

#[test]
fn another_dialect_and_the_projects_own_functions_are_not_judged() {
    let sql = "SELECT lower(qty) AS x FROM raw.orders";
    for dialect in [Some(OperandDialect::Snowflake), None] {
        let mut setup = Setup::new(sql);
        setup.target = OperandTarget::from(dialect);
        assert!(setup.run().is_empty(), "{dialect:?}");
    }
    let mut setup = Setup::new(sql);
    setup.written_for = Some(OperandDialect::Snowflake);
    assert!(setup.run().is_empty());
    let mut setup = Setup::new(sql);
    setup.seeds = SeedFunctions::from_names(HashSet::from(["lower".to_string()]));
    assert!(setup.run().is_empty());
    let mut setup = Setup::new(sql);
    setup
        .seeds
        .unreadable
        .push(crate::function_check::UnreadableSeed {
            path: "data/seed.sql".into(),
            error: "no".into(),
            kind: crate::function_check::UnreadableKind::SeedFile,
        });
    assert_eq!(codes(&setup.run()), ["E073"]);
    // E042 judges its own aggregates, and E068 a wrong argument count.
    assert!(check("SELECT sum(status) AS x FROM raw.orders").is_empty());
    assert!(check("SELECT lower(qty, qty) AS x FROM raw.orders").is_empty());
    // A qualified call may be a macro.
    assert!(check("SELECT main.lower(qty) AS x FROM raw.orders").is_empty());
}

#[test]
fn a_function_the_project_declares_is_not_judged() {
    let setup = Setup::new("SELECT lower(qty) AS x FROM raw.orders");
    let (registry, _) = crate::udf::build_registry(rocky_core::functions::LoadedFunctions {
        functions: vec![],
        errors: vec![rocky_core::functions::FunctionLoadError {
            name: "Lower".into(),
            file_path: "functions/lower.toml".into(),
            message: "bad".into(),
        }],
    });
    let judged = |registry: &FunctionRegistry| {
        codes(&check_column_types(
            &setup.models,
            &schemas(&db()).into_iter().collect(),
            &setup.provenance,
            registry,
            &setup.seeds,
            &|_| setup.target.clone(),
            None,
            &TargetDialects::default(),
        ))
    };
    assert_eq!(judged(&FunctionRegistry::default()), ["E069"]);
    assert!(judged(&registry).is_empty());
}

/// Two schemas, or two columns of one, whose names differ only by case: which
/// one DuckDB reads is not proven.
#[test]
fn names_that_differ_only_by_case_are_not_judged() {
    let column = |name: &str, data_type| TypedColumn {
        name: name.into(),
        data_type,
        nullable: true,
    };
    let int = || vec![column("qty", RockyType::Int32)];
    let twice = || {
        vec![
            column("qty", RockyType::String),
            column("QTY", RockyType::Int32),
        ]
    };
    for (tables, judged) in [
        (vec![("raw.t", int())], true),
        (vec![("raw.t", int()), ("RAW.T", int())], false),
        (vec![("raw.t", twice())], false),
    ] {
        let typed: IndexMap<String, Vec<TypedColumn>> =
            tables.into_iter().map(|(k, c)| (k.into(), c)).collect();
        let models = [model(
            "m",
            "SELECT lower(qty) AS x FROM raw.t",
            ("silver", "m"),
        )];
        let found = check_column_types(
            &models,
            &typed,
            &SourceProvenance::uniform(typed.keys(), &SourceSchemaOrigin::Seed),
            &FunctionRegistry::default(),
            &SeedFunctions::default(),
            &|_| OperandTarget::from(Some(OperandDialect::DuckDb)),
            None,
            &TargetDialects::default(),
        );
        assert_eq!(!found.is_empty(), judged, "{typed:?}");
    }
}

/// A macro cannot take the place of `COALESCE`, so E070 needs no seed names.
#[test]
fn a_macro_cannot_replace_coalesce() {
    let conn = db();
    conn.execute_batch("CREATE MACRO \"coalesce\"(a, b) AS 1")
        .ok();
    let refused = refusal(&conn, "SELECT coalesce(qty, status) FROM raw.orders");
    assert!(refused.as_deref().is_some_and(for_types), "{refused:?}");
}

/// Every mix of branch types E070 refuses is one DuckDB refuses, in
/// `COALESCE` and `CASE`, in every order, with and without a `NULL` branch.
#[test]
fn duckdb_refuses_every_branch_mix() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let mut members: Vec<(ArgClass, String)> = Vec::new();
    let mut columns = vec!["b BOOLEAN".to_string()];
    for class in ArgClass::ALL {
        for (i, ty) in class.duckdb_types().iter().enumerate() {
            let name = format!("c_{}_{i}", class.name());
            columns.push(format!("{name} {ty}"));
            members.push((class, name));
        }
    }
    conn.execute_batch(&format!("CREATE TABLE t ({})", columns.join(", ")))
        .unwrap();
    let mut lists: Vec<Vec<&(ArgClass, String)>> = Vec::new();
    for a in &members {
        for b in &members {
            lists.push(vec![a, b]);
            lists.extend(members.iter().map(|c| vec![a, b, c]));
        }
    }
    let mut checked = 0;
    for list in lists {
        if list
            .iter()
            .all(|m| branch_group(m.0) == branch_group(list[0].0))
        {
            continue;
        }
        let mut names: Vec<&str> = list.iter().map(|m| m.1.as_str()).collect();
        for with_null in [false, true] {
            if with_null {
                names.insert(1, "NULL");
            }
            let (last, init) = names.split_last().unwrap();
            let whens: Vec<String> = init.iter().map(|n| format!("WHEN b THEN {n}")).collect();
            for sql in [
                format!("SELECT coalesce({}) FROM t", names.join(", ")),
                format!("SELECT CASE {} ELSE {last} END FROM t", whens.join(" ")),
            ] {
                let refused = refusal(&conn, &sql);
                assert!(
                    refused.as_deref().is_some_and(for_types),
                    "{sql}: {refused:?}"
                );
                checked += 1;
            }
        }
    }
    assert!(checked > 2000, "checked {checked}");
}

/// Thousands of generated queries: an error Rocky reports is always a query
/// DuckDB refuses for its types. Every relation shape, column spelling,
/// expression and place is crossed with every other, so a name Rocky binds
/// to the wrong column shows up as a query DuckDB binds.
#[test]
fn no_generated_query_duckdb_binds_is_refused() {
    let conn = db();
    conn.execute_batch("CREATE VIEW other.v AS SELECT status AS qty, order_id FROM raw.orders")
        .unwrap();
    let relations = [
        "raw.orders o",
        "RAW.ORDERS o",
        "orders o",
        "main.orders",
        "raw.customers o",
        "other.hidden o",
        "other.v o",
        "raw.orders o, raw.labels l",
        "raw.orders o, raw.customers c",
        "raw.customers o, raw.orders c",
        "raw.orders o, other.hidden h",
        "raw.orders o, other.hidden payload",
        "raw.customers o JOIN raw.orders c USING (order_id)",
        "raw.orders o JOIN raw.customers c USING (order_id)",
        "raw.orders o JOIN raw.customers c USING (order_id, qty)",
        "raw.labels o NATURAL JOIN other.hidden c",
        "raw.orders o LEFT JOIN raw.customers c ON o.order_id = c.order_id",
        "raw.orders o SEMI JOIN raw.customers c ON o.order_id = c.order_id",
        "raw.customers o ANTI JOIN raw.orders c USING (order_id)",
        "raw.customers o POSITIONAL JOIN raw.labels c",
        "raw.customers o ASOF JOIN raw.orders c ON o.order_id >= c.order_id",
        "(raw.customers o JOIN raw.orders c ON o.order_id = c.order_id)",
        "(raw.labels o JOIN other.hidden c ON true), raw.orders q",
        "(SELECT * FROM raw.orders) o",
        "(SELECT * FROM raw.customers) o",
        "(SELECT c.* FROM raw.orders o, raw.customers c) o",
        "(SELECT * FROM raw.orders a, raw.customers b) o",
        "(SELECT * FROM raw.orders a JOIN raw.customers b USING (order_id)) o",
        "(SELECT * FROM raw.labels a SEMI JOIN raw.orders b USING (order_id)) o",
        "(SELECT * EXCLUDE (qty) FROM raw.orders) o",
        "(SELECT * REPLACE (status AS qty) FROM raw.orders) o",
        "(SELECT * RENAME (status AS qty, qty AS status) FROM raw.orders) o",
        "(SELECT status AS qty, qty AS status, order_id FROM raw.orders) o",
        "(SELECT status, qty, order_id FROM raw.orders) o(qty, status, order_id)",
        "(SELECT qty::VARCHAR AS qty, order_id FROM raw.orders) o",
        "(SELECT payload.qty, payload.status, order_id FROM raw.orders) o",
        "(SELECT o.payload.qty, o.payload.status FROM raw.orders o) o",
        "(SELECT unnest(payload), order_id FROM raw.orders) o",
        "(SELECT payload.*, order_id FROM raw.orders) o",
        "(SELECT COLUMNS('qty|status') FROM raw.customers o, raw.labels) o",
        "(SELECT any_value(COLUMNS(*)) FROM raw.customers) o",
        "(SELECT qty FROM raw.orders UNION ALL SELECT label FROM raw.labels) o",
        "(SELECT qty, status FROM raw.orders UNION ALL BY NAME SELECT status AS qty FROM raw.orders) o",
        "(VALUES ('a', 1)) o(qty, status)",
        "(FROM raw.customers) o",
        "unnest(['a']) AS o(qty)",
        "raw.orders, unnest([payload]) AS o(payload)",
        "raw.orders AS o(order_id, status, qty)",
        "raw.orders o, LATERAL (SELECT o.status AS qty) c",
        "raw.orders o, (SELECT o.status AS qty) c",
        "raw.customers o PIVOT (max(name) FOR order_id IN (1, 2))",
        "(UNPIVOT raw.labels ON label INTO NAME k VALUE qty) o",
        "c0 o",
        "C1 o",
        "c2 o",
        "c3 o",
        "c4",
        "c5 o",
        "main.c0 o",
    ];
    // Each relation is tried alone and under these `WITH` clauses.
    let ctes = "WITH c0 AS (SELECT * FROM raw.orders), \
                c1 AS (SELECT status AS qty, qty AS status, order_id FROM c0), \
                c2(status, qty) AS (SELECT qty, status FROM raw.orders), \
                c3 AS (SELECT * FROM raw.customers), \
                c4 AS (SELECT * FROM c3 UNION ALL SELECT * FROM c3), \
                c5 AS (WITH c0 AS (SELECT * FROM raw.customers) SELECT * FROM c0) ";
    let shadow = "WITH Orders AS (SELECT status AS qty, qty AS status, order_id FROM raw.orders), \
                  c0 AS (SELECT * FROM orders), c1 AS (SELECT * FROM main.orders), \
                  c2 AS (SELECT 'a' AS qty), c3 AS (SELECT 1 AS qty), \
                  c4 AS (SELECT * FROM c1), c5 AS (SELECT * FROM c0, c1) ";
    let recursive = "WITH RECURSIVE orders AS (SELECT 'a' AS qty, 1 AS status UNION ALL \
                     SELECT lower(qty), status FROM orders WHERE length(qty) > 1), \
                     c0 AS (SELECT * FROM orders), c1 AS (SELECT 1 AS qty), c2 AS (SELECT 1 AS qty), \
                     c3 AS (SELECT 1 AS qty), c4 AS (SELECT 1 AS qty), c5 AS (SELECT 1 AS qty) ";
    let columns = [
        "qty",
        "QTY",
        "\"qty\"",
        "`qty`",
        "o.qty",
        "O.Qty",
        "c.qty",
        "status",
        "o.status",
        "payload.qty",
        "o.payload.qty",
        "o.payload.status",
        "orders.qty",
        "main.orders.qty",
        "raw.orders.qty",
        "amount",
        "label",
        "secret",
        "name",
        "o",
        "order_id",
    ];
    let exprs = [
        "lower({c})",
        "abs({c})",
        "date_trunc('day', {c})",
        "coalesce({c}, status)",
        "coalesce({c}, o.order_id)",
        "CASE WHEN true THEN {c} ELSE o.status END",
        "list_transform(['a'], qty -> lower(qty))",
        "list_transform(['a'], lambda qty: lower({c}))",
        "[lower(qty) FOR qty IN ['a']]",
        "({c}).lower()",
        "(SELECT lower({c}))",
        "(SELECT max(lower(qty)) FROM raw.customers o)",
        "(SELECT max(lower({c})) FROM raw.labels l2)",
        "(SELECT max(lower({c})) FROM other.hidden)",
    ];
    let places = [
        "SELECT {e} AS x FROM {r}",
        "SELECT 1 AS x FROM {r} WHERE {e} IS NULL AND true",
        "SELECT 1 AS x FROM {r} WHERE {e} = {e}",
        "SELECT status::VARCHAR AS qty, {e} AS x FROM {r}",
        "SELECT * REPLACE ('a' AS qty), {e} AS x FROM {r}",
        "SELECT 'a' AS qty, count(*) AS n FROM {r} GROUP BY ALL HAVING {e} IS NOT NULL",
        "SELECT 'a' AS qty FROM {r} QUALIFY {e} IS NOT NULL AND row_number() OVER () = 1",
        "SELECT 'a' AS qty FROM {r} ORDER BY {e}",
        "SELECT 1 AS x FROM raw.labels z JOIN {r} ON {e} IS NULL",
        "SELECT 1 AS x FROM raw.labels z WHERE EXISTS (SELECT {e} FROM {r})",
        "SELECT (SELECT 1 FROM {r} WHERE {e} IS NULL LIMIT 1) AS x FROM raw.customers o2",
    ];
    let schemas = schemas(&conn);
    let provenance = SourceProvenance::uniform(schemas.keys(), &SourceSchemaOrigin::Seed);
    let typed: IndexMap<String, Vec<TypedColumn>> = schemas.into_iter().collect();
    let registry = FunctionRegistry::default();
    let seeds = SeedFunctions::default();
    let target = OperandTarget::from(Some(OperandDialect::DuckDb));
    let (mut tried, mut bound, mut errors) = (0, 0, 0);
    let mut wrong = Vec::new();
    for (i, with) in ["", ctes, shadow, recursive].into_iter().enumerate() {
        for relation in relations {
            let reads_cte = relation.to_lowercase().contains("c0")
                || relation.to_lowercase().starts_with('c')
                || relation.contains("orders");
            if i > 0 && !reads_cte {
                continue;
            }
            for expr in exprs {
                for column in columns {
                    if !expr.contains("{c}") && column != "qty" {
                        continue;
                    }
                    let expr = expr.replace("{c}", column);
                    for place in places {
                        let body = place.replace("{e}", &expr).replace("{r}", relation);
                        let sql = format!("{with}{body}");
                        tried += 1;
                        let found = check_column_types(
                            &[model("m", &sql, ("silver", "m"))],
                            &typed,
                            &provenance,
                            &registry,
                            &seeds,
                            &|_| target.clone(),
                            None,
                            &TargetDialects::default(),
                        );
                        // Only a report costs a DuckDB call; the accepted
                        // ones cannot be false refusals.
                        if found.is_empty() {
                            continue;
                        }
                        let refused = refusal(&conn, &sql);
                        bound += usize::from(refused.is_none());
                        if found.iter().any(Diagnostic::is_error) {
                            errors += 1;
                            if refused.is_none() {
                                wrong.push(sql);
                            }
                        }
                    }
                }
            }
        }
    }
    eprintln!("tried {tried}, errors {errors}, warned and bound {bound}");
    assert!(
        wrong.is_empty(),
        "{} of {errors} errors are queries DuckDB binds, e.g. {:#?}",
        wrong.len(),
        &wrong[..wrong.len().min(10)]
    );
    assert!(errors > 1000, "errors {errors}");
}

/// A seed that could not be read turns an E070, like an E069, into E073: the
/// seed may change the DuckDB session (#2906). A warning stays a warning.
#[test]
fn an_unreadable_seed_turns_e069_and_e070_into_e073() {
    let unreadable = |setup: &mut Setup| {
        setup
            .seeds
            .unreadable
            .push(crate::function_check::UnreadableSeed {
                path: "data/seed.sql".into(),
                error: "not valid UTF-8".into(),
                kind: crate::function_check::UnreadableKind::SeedFile,
            });
    };
    let untrusted = SourceSchemaOrigin::Cache {
        cached_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        trusted: false,
    };
    for (sql, code, construct) in [
        ("SELECT lower(qty) AS x FROM raw.orders", "069", "`lower`"),
        (
            "SELECT coalesce(qty, status) AS x FROM raw.orders",
            "070",
            "`COALESCE` branches",
        ),
        (
            "SELECT CASE WHEN qty > 1 THEN qty ELSE status END AS x FROM raw.orders",
            "070",
            "`CASE` branches",
        ),
    ] {
        // A readable seed: the error stands.
        assert_eq!(check(sql), [format!("E{code}")], "{sql}");

        // Bound, current, no session change: E073, naming the seed.
        let mut setup = Setup::new(sql);
        unreadable(&mut setup);
        let found = setup.run();
        assert_eq!(codes(&found), ["E073"], "{sql}");
        assert!(found[0].message.contains(construct), "{}", found[0].message);
        assert!(
            found[0]
                .message
                .contains("`data/seed.sql` could not be read (not valid UTF-8)"),
            "{}",
            found[0].message
        );

        // Not current: the warning stays.
        let mut setup = Setup::new(sql);
        let keys: Vec<String> = setup.provenance.origins.keys().cloned().collect();
        setup.provenance = SourceProvenance::uniform(keys.iter(), &untrusted);
        unreadable(&mut setup);
        assert_eq!(codes(&setup.run()), [format!("W{code}")], "{sql}");

        // A session change the seed's text shows: the warning stays.
        let mut setup = Setup::new(sql);
        setup.seeds.session_change = Some("SET");
        unreadable(&mut setup);
        assert_eq!(codes(&setup.run()), [format!("W{code}")], "{sql}");

        // Not bound (a CTE body): the warning stays.
        let select = sql.strip_suffix(" FROM raw.orders").expect("shape");
        let cte = format!("WITH c AS ({select} FROM raw.orders) SELECT * FROM c");
        let mut setup = Setup::new(&cte);
        unreadable(&mut setup);
        assert_eq!(codes(&setup.run()), [format!("W{code}")], "{cte}");
    }
}

/// A DuckDB adapter's database file that could not be opened (#2751) may
/// hold a macro, so it turns an E069 into E073. It does not change the
/// DuckDB session, so an E070 stays an E070.
#[test]
fn an_unopenable_database_turns_e069_but_not_e070_into_e073() {
    let unopenable = |setup: &mut Setup| {
        setup
            .seeds
            .unreadable
            .push(crate::function_check::UnreadableSeed {
                path: "warehouse.duckdb".into(),
                error: "Could not set lock on file".into(),
                kind: crate::function_check::UnreadableKind::Database,
            });
    };
    let sql = "SELECT lower(qty) AS x FROM raw.orders";
    let mut setup = Setup::new(sql);
    unopenable(&mut setup);
    let found = setup.run();
    assert_eq!(codes(&found), ["E073"]);
    assert!(
        found[0]
            .message
            .contains("DuckDB database `warehouse.duckdb`")
            && found[0].message.contains("could not be opened"),
        "{}",
        found[0].message
    );
    for sql in [
        "SELECT coalesce(qty, status) AS x FROM raw.orders",
        "SELECT CASE WHEN qty > 1 THEN qty ELSE status END AS x FROM raw.orders",
    ] {
        let mut setup = Setup::new(sql);
        unopenable(&mut setup);
        assert_eq!(codes(&setup.run()), ["E070"], "{sql}");
    }
}

/// #3038: a `FROM` name reads a `WITH` name as the target warehouse matches
/// them. `main.orders.qty` is an `INTEGER`, so `lower(qty)` is refused when the
/// read is the table; the CTE's `qty` is not a source column.
#[test]
fn a_with_name_is_matched_by_the_target_warehouse() {
    let run = |with: &str, read: &str, dialects: &[OperandDialect]| {
        let mut setup = Setup::new(&format!(
            "WITH {with} AS (SELECT 'a' AS qty) SELECT lower(qty) AS x FROM {read}"
        ));
        let target = OperandTarget::Targets {
            dialects: dialects.to_vec(),
            unruled: Vec::new(),
        };
        setup.target = target.clone();
        setup.dialects = TargetDialects::uniform(target);
        !setup.run_uncompiled().is_empty()
    };
    use OperandDialect::{DuckDb, Snowflake};
    // (WITH name, FROM name, DuckDB reads the table)
    for (with, read, table) in [
        ("\"Orders\"", "orders", false),
        ("orders", "\"Orders\"", false),
        ("orders", "\"ORDERS\"", false),
        ("orders", "orders", false),
        ("tbl", "orders", true),
    ] {
        assert_eq!(run(with, read, &[DuckDb]), table, "DuckDB {with} / {read}");
    }
    // The check judges what DuckDB binds, so a model that also runs on
    // Snowflake is read by DuckDB's rule too.
    assert!(!run("\"Orders\"", "orders", &[DuckDb, Snowflake]));
    assert!(!run("orders", "\"Orders\"", &[DuckDb, Snowflake]));
    assert!(run("tbl", "orders", &[DuckDb, Snowflake]));
}

/// #3038: DuckDB reads `FROM orders` as the CTE `"Orders"`, so a wrong use of
/// the CTE's own column is still refused on a model that also runs on
/// Snowflake, where the same read is unsure. With the target's rules the CTE
/// would be opaque and the `E069` lost.
#[test]
fn a_true_error_in_a_cte_is_kept_when_the_target_reads_it_differently() {
    use OperandDialect::{DuckDb, Snowflake};
    let mut setup = Setup::new(
        "WITH \"Orders\" AS (SELECT qty FROM main.orders) SELECT lower(qty) AS x FROM orders",
    );
    let target = OperandTarget::Targets {
        dialects: vec![DuckDb, Snowflake],
        unruled: Vec::new(),
    };
    setup.target = target.clone();
    setup.dialects = TargetDialects::uniform(target);
    assert_eq!(codes(&setup.run_uncompiled()), ["E069"]);
}
