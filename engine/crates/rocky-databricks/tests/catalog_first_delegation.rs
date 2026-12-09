//! Wire-level mock tests for `DatabricksWarehouseAdapter`'s optional
//! Unity REST nullability read in `describe_table` (#2912).
//!
//! `describe_table` always describes through `DESCRIBE TABLE` SQL: column
//! names, types and order come from there, so two tables described in one
//! run never use different type spellings. With a wired
//! `UnityCatalogClient`, the adapter then reads the table from Unity REST
//! (`GET /api/2.1/unity-catalog/tables/{full_name}`) and marks a column NOT
//! NULL where Unity reports it NOT NULL on a managed Delta table. Any REST
//! failure keeps the SQL answer. `list_tables` never uses REST.
//!
//! Requires the `test-support` cargo feature so
//! `UnityCatalogClient::with_base_url` is callable.

use std::time::Duration;

use rocky_core::config::RetryConfig;
use rocky_core::traits::WarehouseAdapter;
use rocky_databricks::adapter::DatabricksWarehouseAdapter;
use rocky_databricks::auth::{Auth, AuthConfig};
use rocky_databricks::connector::{ConnectorConfig, DatabricksConnector};
use rocky_databricks::unity_catalog_client::UnityCatalogClient;
use rocky_ir::TableRef;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

// ---------------------------------------------------------------------------
// Builders
// ---------------------------------------------------------------------------

fn pat_auth() -> Auth {
    Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .expect("PAT auth is infallible")
}

fn sql_connector(server: &MockServer) -> DatabricksConnector {
    let config = ConnectorConfig {
        host: "test.databricks.com".into(),
        warehouse_id: "test-warehouse".into(),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries: 0,
            ..Default::default()
        },
    };
    DatabricksConnector::new(config, pat_auth()).with_base_url(server.uri())
}

fn unity_client(server: &MockServer) -> UnityCatalogClient {
    UnityCatalogClient::new("test.databricks.com".into(), pat_auth()).with_base_url(server.uri())
}

fn sample_ir_ref() -> TableRef {
    TableRef {
        catalog: "hcv2_cat".into(),
        schema: "hcv2_sch".into(),
        table: "hcv2_orders".into(),
    }
}

// ---------------------------------------------------------------------------
// Mocks
// ---------------------------------------------------------------------------

const REST_PATH: &str = "/api/2.1/unity-catalog/tables/hcv2_cat.hcv2_sch.hcv2_orders";
const SQL_PATH: &str = "/api/2.0/sql/statements";

/// A `DESCRIBE TABLE` answer with the given `(col_name, data_type)` rows.
fn sql_describe(rows: &[(&str, &str)]) -> ResponseTemplate {
    let data: Vec<serde_json::Value> = rows
        .iter()
        .map(|(n, t)| json!([n, t, serde_json::Value::Null]))
        .collect();
    ResponseTemplate::new(200).set_body_json(json!({
        "statement_id": "stmt-1",
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "schema": {
                "columns": [
                    {"name": "col_name", "type_name": "STRING", "position": 0},
                    {"name": "data_type", "type_name": "STRING", "position": 1},
                    {"name": "comment", "type_name": "STRING", "position": 2}
                ]
            },
            "total_row_count": rows.len()
        },
        "result": {"data_array": data}
    }))
}

/// A Unity REST answer for a managed Delta table whose `id` is NOT NULL.
fn rest_managed_delta(columns: &serde_json::Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "name": "hcv2_orders",
        "table_type": "MANAGED",
        "data_source_format": "DELTA",
        "columns": columns
    }))
}

async fn mount(server: &MockServer, verb: &str, at: &str, resp: ResponseTemplate, times: u64) {
    Mock::given(method(verb))
        .and(path(at))
        .respond_with(resp)
        .expect(times)
        .mount(server)
        .await;
}

fn adapter(server: &MockServer) -> DatabricksWarehouseAdapter {
    DatabricksWarehouseAdapter::new(sql_connector(server)).with_catalog_client(unity_client(server))
}

// ---------------------------------------------------------------------------
// Names and types come from SQL; REST adds only NOT NULL
// ---------------------------------------------------------------------------

/// Unity spells the struct type with spaces; `DESCRIBE TABLE` does not.
/// The adapter must return SQL's spelling, or a target described through
/// REST and a source described through SQL show false type drift, and the
/// target is dropped and rebuilt (#2912 red team).
#[tokio::test]
async fn describe_table_types_come_from_sql_and_not_null_from_rest() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint"), ("info", "struct<a:int,b:string>")]),
        1,
    )
    .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        rest_managed_delta(&json!([
            {"name": "id", "type_text": "BIGINT", "type_name": "LONG", "nullable": false},
            {"name": "info", "type_text": "struct<a: int, b: string>", "type_name": "STRUCT", "nullable": true},
            {"name": "rest_only", "type_text": "int", "type_name": "INT", "nullable": false}
        ])),
        1,
    )
    .await;

    let cols = adapter(&server)
        .describe_table(&sample_ir_ref())
        .await
        .expect("describe");
    assert_eq!(cols.len(), 2, "REST never adds a column");
    assert_eq!(cols[0].name, "id");
    assert_eq!(cols[0].data_type, "bigint");
    assert!(!cols[0].nullable, "managed Delta NOT NULL is kept");
    assert_eq!(cols[1].name, "info");
    assert_eq!(cols[1].data_type, "struct<a:int,b:string>");
    assert!(cols[1].nullable);
}

/// Describes a table of the given kind whose `id` column Unity reports NOT
/// NULL. Returns `id`'s nullability. A JSON `null` kind field is left out.
async fn rest_id_nullable(table_type: serde_json::Value, format: serde_json::Value) -> bool {
    let server = MockServer::start().await;
    let mut body = json!({
        "name": "hcv2_orders",
        "columns": [
            {"name": "id", "type_text": "bigint", "type_name": "LONG", "nullable": false}
        ]
    });
    if !table_type.is_null() {
        body["table_type"] = table_type;
    }
    if !format.is_null() {
        body["data_source_format"] = format;
    }
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        1,
    )
    .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        ResponseTemplate::new(200).set_body_json(body),
        1,
    )
    .await;
    let cols = adapter(&server)
        .describe_table(&sample_ir_ref())
        .await
        .expect("describe");
    assert_eq!(cols.len(), 1);
    cols[0].nullable
}

/// #2635: a managed Delta table enforces NOT NULL, so the adapter keeps it.
#[tokio::test]
async fn describe_table_managed_delta_keeps_not_null() {
    assert!(!rest_id_nullable(json!("MANAGED"), json!("DELTA")).await);
}

/// #2635: a foreign table reports the source's NOT NULL but does not
/// enforce it, so the adapter reports the column nullable.
#[tokio::test]
async fn describe_table_foreign_table_reports_nullable() {
    assert!(rest_id_nullable(json!("FOREIGN"), json!("MYSQL_FORMAT")).await);
    assert!(rest_id_nullable(json!("FOREIGN"), serde_json::Value::Null).await);
}

/// #2635: a non-Delta external table does not enforce NOT NULL.
#[tokio::test]
async fn describe_table_non_delta_external_table_reports_nullable() {
    assert!(rest_id_nullable(json!("EXTERNAL"), json!("PARQUET")).await);
    assert!(rest_id_nullable(json!("EXTERNAL"), json!("CSV")).await);
}

/// Only a confirmed managed Delta table is trusted. An external Delta
/// table, or a response with no table kind, fails closed to nullable.
#[tokio::test]
async fn describe_table_unconfirmed_kind_reports_nullable() {
    assert!(rest_id_nullable(json!("EXTERNAL"), json!("DELTA")).await);
    assert!(rest_id_nullable(serde_json::Value::Null, serde_json::Value::Null).await);
}

// ---------------------------------------------------------------------------
// A REST failure keeps the SQL answer
// ---------------------------------------------------------------------------

/// A REST failure keeps the SQL answer. A REST auth or permission error
/// must never reach the caller: an existence probe would read it as
/// "table absent" and bootstrap the target.
async fn describe_keeps_sql_on_rest(rest: ResponseTemplate) {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        1,
    )
    .await;
    mount(&server, "GET", REST_PATH, rest, 1).await;
    let cols = adapter(&server)
        .describe_table(&sample_ir_ref())
        .await
        .expect("the SQL answer stands after the REST failure");
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "id");
    assert_eq!(cols[0].data_type, "bigint");
    assert!(cols[0].nullable, "the SQL path reports nullable");
}

#[tokio::test]
async fn describe_table_rest_401_keeps_sql_answer() {
    describe_keeps_sql_on_rest(ResponseTemplate::new(401).set_body_string("unauthorized")).await;
}

#[tokio::test]
async fn describe_table_rest_403_keeps_sql_answer() {
    describe_keeps_sql_on_rest(ResponseTemplate::new(403).set_body_string("forbidden")).await;
}

#[tokio::test]
async fn describe_table_rest_400_keeps_sql_answer() {
    describe_keeps_sql_on_rest(ResponseTemplate::new(400).set_body_string("bad request")).await;
}

#[tokio::test]
async fn describe_table_rest_404_keeps_sql_answer() {
    describe_keeps_sql_on_rest(ResponseTemplate::new(404).set_body_string("not found")).await;
}

#[tokio::test]
async fn describe_table_rest_5xx_keeps_sql_answer() {
    describe_keeps_sql_on_rest(ResponseTemplate::new(503).set_body_string("unavailable")).await;
}

#[tokio::test]
async fn describe_table_rest_malformed_body_keeps_sql_answer() {
    describe_keeps_sql_on_rest(ResponseTemplate::new(200).set_body_string("not json")).await;
}

/// A SQL failure is returned as before, with no REST call. Before #2912's
/// red-team fix, REST answered first and hid a SQL refusal.
#[tokio::test]
async fn describe_table_sql_failure_is_returned_without_a_rest_call() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        ResponseTemplate::new(400).set_body_json(json!({
            "error_code": "BAD_REQUEST",
            "message": "[TABLE_OR_VIEW_NOT_FOUND] missing"
        })),
        1,
    )
    .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        rest_managed_delta(&json!([{"name": "id", "type_text": "bigint", "nullable": false}])),
        0,
    )
    .await;
    adapter(&server)
        .describe_table(&sample_ir_ref())
        .await
        .expect_err("the SQL failure is returned");
}

/// A two-part source has an empty catalog. The SQL path refuses the empty
/// identifier before sending anything, as it did before REST was wired in,
/// and REST is never called.
#[tokio::test]
async fn describe_table_empty_catalog_skips_rest() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        0,
    )
    .await;
    Mock::given(method("GET"))
        .respond_with(rest_managed_delta(&json!([])))
        .expect(0)
        .mount(&server)
        .await;
    let table = TableRef {
        catalog: String::new(),
        schema: "hcv2_sch".into(),
        table: "hcv2_orders".into(),
    };
    let err = adapter(&server)
        .describe_table(&table)
        .await
        .expect_err("the SQL path refuses an empty catalog");
    assert!(
        err.to_string().contains("cannot be empty"),
        "expected the SQL identifier refusal, got: {err}"
    );
}

/// A slow Unity endpoint costs one timeout per run, not one per table.
/// The first describe keeps the SQL answer after the timeout; the second
/// makes no REST call.
#[tokio::test]
async fn describe_table_rest_timeout_keeps_sql_and_skips_rest_after() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        2,
    )
    .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        rest_managed_delta(&json!([{"name": "id", "type_text": "bigint", "nullable": false}]))
            .set_delay(Duration::from_secs(5)),
        1,
    )
    .await;
    let adapter = adapter(&server).with_catalog_read_timeout(Duration::from_millis(200));
    for _ in 0..2 {
        let cols = adapter
            .describe_table(&sample_ir_ref())
            .await
            .expect("SQL answer");
        assert!(cols[0].nullable, "the timed-out read adds nothing");
    }
}

/// A transport error (a `5xx`) also stops REST for the rest of the run.
#[tokio::test]
async fn describe_table_rest_transport_error_skips_rest_after() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        2,
    )
    .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        ResponseTemplate::new(503).set_body_string("unavailable"),
        1,
    )
    .await;
    let adapter = adapter(&server);
    for _ in 0..2 {
        adapter
            .describe_table(&sample_ir_ref())
            .await
            .expect("SQL answer");
    }
}

/// A `401` (a token Unity refuses) is not table-specific: it also stops
/// REST for the rest of the run, so each later describe makes no failing
/// call.
#[tokio::test]
async fn describe_table_rest_401_skips_rest_after() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        2,
    )
    .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        ResponseTemplate::new(401).set_body_string("unauthorized"),
        1,
    )
    .await;
    let adapter = adapter(&server);
    for _ in 0..2 {
        adapter
            .describe_table(&sample_ir_ref())
            .await
            .expect("SQL answer");
    }
}

/// A `429` (rate limit) maps to a transport error and stops REST too.
#[tokio::test]
async fn describe_table_rest_429_skips_rest_after() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        2,
    )
    .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        ResponseTemplate::new(429).set_body_string("slow down"),
        1,
    )
    .await;
    let adapter = adapter(&server);
    for _ in 0..2 {
        adapter
            .describe_table(&sample_ir_ref())
            .await
            .expect("SQL answer");
    }
}

/// A permission error on one table does not stop REST for the next: a
/// source in a catalog Unity cannot serve must not cost the others.
#[tokio::test]
async fn describe_table_rest_permission_error_keeps_rest_for_later_tables() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        sql_describe(&[("id", "bigint")]),
        2,
    )
    .await;
    Mock::given(method("GET"))
        .and(path(REST_PATH))
        .respond_with(ResponseTemplate::new(403).set_body_string("forbidden"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    mount(
        &server,
        "GET",
        REST_PATH,
        rest_managed_delta(&json!([{"name": "id", "type_text": "bigint", "nullable": false}])),
        1,
    )
    .await;
    let adapter = adapter(&server);
    let first = adapter.describe_table(&sample_ir_ref()).await.unwrap();
    assert!(first[0].nullable);
    let second = adapter.describe_table(&sample_ir_ref()).await.unwrap();
    assert!(!second[0].nullable, "REST still serves after a 403");
}

// ---------------------------------------------------------------------------
// list_tables never uses REST
// ---------------------------------------------------------------------------

#[tokio::test]
async fn list_tables_uses_sql_only() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"tables": []})))
        .expect(0)
        .mount(&server)
        .await;
    mount(
        &server,
        "POST",
        SQL_PATH,
        ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "stmt-1",
            "status": {"state": "SUCCEEDED"},
            "manifest": {
                "schema": {
                    "columns": [{"name": "table_name", "type_name": "STRING", "position": 0}]
                },
                "total_row_count": 2
            },
            "result": {"data_array": [["ORDERS"], ["Customers"]]}
        })),
        1,
    )
    .await;
    let mut tables = adapter(&server)
        .list_tables("hcv2_cat", "hcv2_sch")
        .await
        .expect("SQL list_tables");
    tables.sort();
    assert_eq!(tables, vec!["customers".to_string(), "orders".to_string()]);
}
