//! Wire-level mock tests for `DatabricksWarehouseAdapter`'s optional
//! Unity REST delegation of `describe_table` and `list_tables`.
//!
//! The adapter exposes two read-side catalog operations on the
//! `WarehouseAdapter` trait. Without a wired `UnityCatalogClient` they go
//! through `DESCRIBE TABLE` / `information_schema` SQL via
//! `DatabricksConnector`. With a wired client they try Unity's REST
//! surface first (`GET /api/2.1/unity-catalog/tables[/{full_name}]`) and
//! fall back to SQL on every REST error, on an empty catalog name and on an
//! empty answer (#2912). REST only adds information; the SQL path owns the
//! error classification callers rely on.
//!
//! These tests pin the projection shape (REST `TableSchema` →
//! `Vec<ColumnInfo>`, REST `Vec<TableRef>` → `Vec<String>` lowercased) and
//! the fallback policy. Real SQL-vs-REST content parity is exercised by
//! the live `#[ignore]` tests in `integration.rs`.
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
use wiremock::matchers::{method, path, query_param};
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
// describe_table — delegation parity
// ---------------------------------------------------------------------------

/// REST and SQL paths return the same `Vec<ColumnInfo>` shape for the
/// same logical table. Mocks both endpoints and asserts the adapter's
/// column names and data types are equal regardless of which path was
/// taken. Nullability is not compared: the two paths differ on it (see
/// the `rest_id_nullable` tests below).
#[tokio::test]
async fn describe_table_rest_and_sql_paths_project_identically() {
    let server = MockServer::start().await;

    // REST path: GET /api/2.1/unity-catalog/tables/{full_name}
    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/tables/hcv2_cat.hcv2_sch.hcv2_orders",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "hcv2_orders",
            "columns": [
                {"name": "id", "type_text": "bigint", "type_name": "LONG", "nullable": false},
                {"name": "amount", "type_text": "decimal(10,2)", "type_name": "DECIMAL", "nullable": true}
            ]
        })))
        .mount(&server)
        .await;

    // SQL path: POST /api/2.0/sql/statements with DESCRIBE TABLE.
    // DESCRIBE TABLE always reports `nullable = true` per the existing
    // CatalogManager impl, so the SQL projection is permissive on
    // nullability. That difference is documented in `catalog.rs`.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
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
                "total_row_count": 2
            },
            "result": {
                "data_array": [
                    ["id", "bigint", null],
                    ["amount", "decimal(10,2)", null]
                ]
            }
        })))
        .mount(&server)
        .await;

    let table = sample_ir_ref();

    // REST-routed adapter.
    let rest_adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let rest_cols = rest_adapter
        .describe_table(&table)
        .await
        .expect("REST describe_table");

    // SQL-only adapter (no catalog client wired).
    let sql_adapter = DatabricksWarehouseAdapter::new(sql_connector(&server));
    let sql_cols = sql_adapter
        .describe_table(&table)
        .await
        .expect("SQL describe_table");

    // Field-by-field parity: column count, names, data types.
    assert_eq!(rest_cols.len(), sql_cols.len());
    for (r, s) in rest_cols.iter().zip(sql_cols.iter()) {
        assert_eq!(r.name, s.name, "column names diverge between REST and SQL");
        assert_eq!(r.data_type, s.data_type, "data types diverge");
    }
    // Names and types pinned to the fixture for one final sanity check.
    assert_eq!(rest_cols[0].name, "id");
    assert_eq!(rest_cols[0].data_type, "bigint");
    assert_eq!(rest_cols[1].name, "amount");
    assert_eq!(rest_cols[1].data_type, "decimal(10,2)");
}

/// Describes, through the REST-routed adapter, a table of the given kind
/// whose `id` column Unity reports NOT NULL. Returns `id`'s nullability.
/// A JSON `null` kind field is left out of the response body.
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
    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/tables/hcv2_cat.hcv2_sch.hcv2_orders",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    // The REST path must serve the describe; a SQL fallback would report
    // nullable for every kind and hide the rule under test.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let cols = adapter
        .describe_table(&sample_ir_ref())
        .await
        .expect("REST describe_table");
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "id");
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

/// REST returns a 5xx → `CatalogError::Transport` → adapter falls
/// through to the SQL path which succeeds. This is the "REST blip"
/// graceful-degradation contract.
#[tokio::test]
async fn describe_table_rest_5xx_falls_back_to_sql() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/tables/hcv2_cat.hcv2_sch.hcv2_orders",
        ))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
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
                "total_row_count": 1
            },
            "result": {
                "data_array": [["id", "bigint", null]]
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let cols = adapter
        .describe_table(&sample_ir_ref())
        .await
        .expect("SQL path picks up after REST 5xx");
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "id");
    assert_eq!(cols[0].data_type, "bigint");
}

// ---------------------------------------------------------------------------
// list_tables — delegation parity
// ---------------------------------------------------------------------------

/// REST and SQL paths return the same `Vec<String>` set (lowercased) for
/// the same catalog/schema. Order is not asserted — both surfaces return
/// rows in catalog-defined order and the trait contract is about the set,
/// not the order.
#[tokio::test]
async fn list_tables_rest_and_sql_paths_lowercase_consistently() {
    let server = MockServer::start().await;

    // REST: returns mixed-case identifiers. The adapter must lowercase
    // them on both paths to honour the trait's "lowercase for
    // case-insensitive matching" contract.
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tables"))
        .and(query_param("catalog_name", "hcv2_cat"))
        .and(query_param("schema_name", "hcv2_sch"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tables": [
                {"name": "ORDERS", "columns": []},
                {"name": "Customers", "columns": []}
            ]
        })))
        .mount(&server)
        .await;

    // SQL: information_schema.tables returns the same names — emit them
    // mixed-case so we exercise the lowercasing step.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "stmt-1",
            "status": {"state": "SUCCEEDED"},
            "manifest": {
                "schema": {
                    "columns": [{"name": "table_name", "type_name": "STRING", "position": 0}]
                },
                "total_row_count": 2
            },
            "result": {
                "data_array": [["ORDERS"], ["Customers"]]
            }
        })))
        .mount(&server)
        .await;

    let rest_adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let mut rest = rest_adapter
        .list_tables("hcv2_cat", "hcv2_sch")
        .await
        .expect("REST list_tables");

    let sql_adapter = DatabricksWarehouseAdapter::new(sql_connector(&server));
    let mut sql = sql_adapter
        .list_tables("hcv2_cat", "hcv2_sch")
        .await
        .expect("SQL list_tables");

    rest.sort();
    sql.sort();
    assert_eq!(rest, sql, "REST and SQL must surface the same set");
    assert_eq!(rest, vec!["customers".to_string(), "orders".to_string()]);
}

/// REST 5xx on `list_tables` → fallback to SQL succeeds.
#[tokio::test]
async fn list_tables_rest_5xx_falls_back_to_sql() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tables"))
        .and(query_param("catalog_name", "hcv2_cat"))
        .and(query_param("schema_name", "hcv2_sch"))
        .respond_with(ResponseTemplate::new(500).set_body_string("server error"))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "stmt-1",
            "status": {"state": "SUCCEEDED"},
            "manifest": {
                "schema": {
                    "columns": [{"name": "table_name", "type_name": "STRING", "position": 0}]
                },
                "total_row_count": 1
            },
            "result": {
                "data_array": [["orders"]]
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let tables = adapter
        .list_tables("hcv2_cat", "hcv2_sch")
        .await
        .expect("SQL fallback succeeds after REST 5xx");
    assert_eq!(tables, vec!["orders".to_string()]);
}

// ---------------------------------------------------------------------------
// Fallback policy: REST only adds information (#2912)
// ---------------------------------------------------------------------------

fn sql_describe_one_column() -> ResponseTemplate {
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
            "total_row_count": 1
        },
        "result": {"data_array": [["id", "bigint", null]]}
    }))
}

fn sql_list_one_table() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "statement_id": "stmt-1",
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "schema": {
                "columns": [{"name": "table_name", "type_name": "STRING", "position": 0}]
            },
            "total_row_count": 1
        },
        "result": {"data_array": [["orders"]]}
    }))
}

/// A REST error status on an existing table still describes it through
/// SQL. A REST auth or permission error must never reach the caller: it
/// would come back unclassified, and an existence probe reads that as
/// "table absent" and bootstraps the target.
async fn describe_falls_back_on_rest(rest: ResponseTemplate) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/tables/hcv2_cat.hcv2_sch.hcv2_orders",
        ))
        .respond_with(rest)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(sql_describe_one_column())
        .expect(1)
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let cols = adapter
        .describe_table(&sample_ir_ref())
        .await
        .expect("SQL path answers after the REST failure");
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "id");
    assert_eq!(cols[0].data_type, "bigint");
    assert!(cols[0].nullable, "the SQL path reports nullable");
}

#[tokio::test]
async fn describe_table_rest_401_falls_back_to_sql() {
    describe_falls_back_on_rest(ResponseTemplate::new(401).set_body_string("unauthorized")).await;
}

#[tokio::test]
async fn describe_table_rest_403_falls_back_to_sql() {
    describe_falls_back_on_rest(ResponseTemplate::new(403).set_body_string("forbidden")).await;
}

#[tokio::test]
async fn describe_table_rest_400_falls_back_to_sql() {
    describe_falls_back_on_rest(ResponseTemplate::new(400).set_body_string("bad request")).await;
}

#[tokio::test]
async fn describe_table_rest_404_falls_back_to_sql() {
    describe_falls_back_on_rest(ResponseTemplate::new(404).set_body_string("not found")).await;
}

#[tokio::test]
async fn describe_table_rest_malformed_body_falls_back_to_sql() {
    describe_falls_back_on_rest(ResponseTemplate::new(200).set_body_string("not json")).await;
}

/// REST answers with no columns: a caller reads `Ok(empty)` as "no such
/// table", so the adapter asks SQL instead.
#[tokio::test]
async fn describe_table_rest_empty_columns_falls_back_to_sql() {
    describe_falls_back_on_rest(ResponseTemplate::new(200).set_body_json(json!({
        "name": "hcv2_orders",
        "columns": []
    })))
    .await;
}

/// A two-part source has an empty catalog. The adapter must not send it to
/// REST: the SQL path keeps its answer, which refuses the empty identifier
/// before any statement is sent, as it did before REST was wired in.
#[tokio::test]
async fn describe_table_empty_catalog_skips_rest() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "hcv2_orders",
            "columns": [{"name": "rest_only", "type_text": "bigint", "nullable": false}]
        })))
        .expect(0)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(sql_describe_one_column())
        .expect(0)
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let table = TableRef {
        catalog: String::new(),
        schema: "hcv2_sch".into(),
        table: "hcv2_orders".into(),
    };
    let err = adapter
        .describe_table(&table)
        .await
        .expect_err("the SQL path refuses an empty catalog");
    assert!(
        err.to_string().contains("cannot be empty"),
        "expected the SQL identifier refusal, got: {err}"
    );
}

async fn list_falls_back_on_rest(rest: ResponseTemplate) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tables"))
        .and(query_param("catalog_name", "hcv2_cat"))
        .and(query_param("schema_name", "hcv2_sch"))
        .respond_with(rest)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(sql_list_one_table())
        .expect(1)
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let tables = adapter
        .list_tables("hcv2_cat", "hcv2_sch")
        .await
        .expect("SQL path answers after the REST failure");
    assert_eq!(tables, vec!["orders".to_string()]);
}

#[tokio::test]
async fn list_tables_rest_403_falls_back_to_sql() {
    list_falls_back_on_rest(ResponseTemplate::new(403).set_body_string("forbidden")).await;
}

#[tokio::test]
async fn list_tables_rest_404_falls_back_to_sql() {
    list_falls_back_on_rest(ResponseTemplate::new(404).set_body_string("no such schema")).await;
}

#[tokio::test]
async fn list_tables_rest_empty_listing_falls_back_to_sql() {
    list_falls_back_on_rest(ResponseTemplate::new(200).set_body_json(json!({"tables": []}))).await;
}

#[tokio::test]
async fn list_tables_empty_catalog_skips_rest() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"tables": []})))
        .expect(0)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(sql_list_one_table())
        .expect(0)
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(sql_connector(&server))
        .with_catalog_client(unity_client(&server));
    let err = adapter
        .list_tables("", "hcv2_sch")
        .await
        .expect_err("the SQL path refuses an empty catalog");
    assert!(
        err.to_string().contains("cannot be empty"),
        "expected the SQL identifier refusal, got: {err}"
    );
}
