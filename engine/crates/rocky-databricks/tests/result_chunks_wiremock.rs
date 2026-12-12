//! #2775: an inline result split into chunks is read in full, and a result
//! shorter than `manifest.total_row_count` is refused.
//!
//! Response shapes follow the Statement Execution API reference: the first
//! response nests `result`, and `.../result/chunks/{i}` returns a bare one.

use std::sync::Arc;
use std::time::Duration;

use rocky_adapter_sdk::{LoadOptions, LoadSource, LoaderAdapter, TableRef};
use rocky_core::config::RetryConfig;
use rocky_databricks::auth::{Auth, AuthConfig};
use rocky_databricks::connector::{
    ConnectorConfig, ConnectorError, DatabricksConnector, QueryResult,
};
use rocky_databricks::loader::DatabricksLoaderAdapter;
use serde_json::{Value, json};
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn connector(server: &MockServer, max_retries: u32) -> DatabricksConnector {
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .expect("PAT auth is infallible");
    let config = ConnectorConfig {
        host: "test.databricks.com".into(),
        warehouse_id: "test-warehouse".into(),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries,
            initial_backoff_ms: 1,
            max_backoff_ms: 1,
            ..Default::default()
        },
    };
    DatabricksConnector::new(config, auth).with_base_url(server.uri())
}

/// The one submit: `expect(1)` also proves no chunk failure resubmits.
async fn mount_statement(server: &MockServer, total: u64, result: Value) {
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "stmt-1",
            "status": {"state": "SUCCEEDED"},
            "manifest": {
                "schema": {"columns": [{"name": "n", "type_name": "INT", "position": 0}]},
                "total_row_count": total
            },
            "result": result
        })))
        .expect(1)
        .mount(server)
        .await;
}

async fn mount_chunk(server: &MockServer, index: u64, response: ResponseTemplate, calls: u64) {
    Mock::given(method("GET"))
        .and(path(format!(
            "/api/2.0/sql/statements/stmt-1/result/chunks/{index}"
        )))
        .respond_with(response)
        .expect(calls)
        .mount(server)
        .await;
}

fn chunk(value: &str, next: Option<u64>) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_json(json!({"data_array": [[value]], "next_chunk_index": next}))
}

fn values(result: &QueryResult) -> Vec<&str> {
    result.rows.iter().filter_map(|r| r[0].as_str()).collect()
}

fn assert_incomplete(err: &ConnectorError, rows: u64) {
    assert!(err.outcome_unknown(), "{err}");
    assert!(!err.may_still_run(), "{err}");
    let ConnectorError::IncompleteResult { received, .. } = err else {
        panic!("expected IncompleteResult, got: {err}");
    };
    assert_eq!(*received, rows);
}

#[tokio::test]
async fn every_chunk_of_an_inline_result_is_read() {
    let server = MockServer::start().await;
    mount_statement(
        &server,
        3,
        json!({"data_array": [["a"]], "next_chunk_index": 1}),
    )
    .await;
    mount_chunk(&server, 1, chunk("b", Some(2)), 1).await;
    mount_chunk(&server, 2, chunk("c", None), 1).await;
    let connector = connector(&server, 0);

    let result = connector.execute_sql("SELECT n FROM t").await.unwrap();

    assert_eq!(values(&result), ["a", "b", "c"]);
    assert_eq!(result.total_row_count, Some(3));
}

#[tokio::test]
async fn the_single_attempt_read_follows_chunks_too() {
    let server = MockServer::start().await;
    mount_statement(
        &server,
        2,
        json!({"data_array": [["a"]], "next_chunk_index": 1}),
    )
    .await;
    mount_chunk(&server, 1, chunk("b", None), 1).await;
    let connector = connector(&server, 3);

    let result = connector
        .execute_sql_single_attempt("SELECT n FROM t", Duration::from_secs(10))
        .await
        .unwrap();

    assert_eq!(values(&result), ["a", "b"]);
}

#[tokio::test]
async fn a_result_shorter_than_total_row_count_is_refused() {
    let server = MockServer::start().await;
    mount_statement(&server, 5, json!({"data_array": [["a"], ["b"]]})).await;

    let err = connector(&server, 3)
        .execute_sql("SELECT n FROM t")
        .await
        .unwrap_err();

    assert_incomplete(&err, 2);
}

#[tokio::test]
async fn rows_reported_without_any_result_are_refused() {
    let server = MockServer::start().await;
    mount_statement(&server, 1, Value::Null).await;

    let err = connector(&server, 0)
        .execute_sql("SELECT n FROM t")
        .await
        .unwrap_err();

    assert_incomplete(&err, 0);
}

#[tokio::test]
async fn a_failed_chunk_read_is_read_again() {
    let server = MockServer::start().await;
    mount_statement(
        &server,
        2,
        json!({"data_array": [["a"]], "next_chunk_index": 1}),
    )
    .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    mount_chunk(&server, 1, chunk("b", None), 1).await;

    let result = connector(&server, 1)
        .execute_sql("SELECT n FROM t")
        .await
        .unwrap();

    assert_eq!(values(&result), ["a", "b"]);
}

/// A 503 is transient for a submit. Here the statement has succeeded, so the
/// error that leaves the connector must not ask for a resubmit.
#[tokio::test]
async fn a_chunk_that_stays_unreadable_is_refused_without_a_resubmit() {
    let server = MockServer::start().await;
    mount_statement(
        &server,
        2,
        json!({"data_array": [["a"]], "next_chunk_index": 1}),
    )
    .await;
    mount_chunk(&server, 1, ResponseTemplate::new(503), 3).await;

    let err = connector(&server, 2)
        .execute_sql("SELECT n FROM t")
        .await
        .unwrap_err();

    assert!(err.to_string().contains("503"), "{err}");
    assert_incomplete(&err, 1);
}

#[tokio::test]
async fn a_next_chunk_index_that_does_not_advance_is_refused() {
    let server = MockServer::start().await;
    mount_statement(
        &server,
        3,
        json!({"data_array": [["a"]], "next_chunk_index": 1}),
    )
    .await;
    mount_chunk(&server, 1, chunk("b", Some(1)), 1).await;

    let err = connector(&server, 0)
        .execute_sql("SELECT n FROM t")
        .await
        .unwrap_err();

    assert_incomplete(&err, 2);
}

#[tokio::test]
async fn a_statement_with_no_result_rows_passes() {
    let server = MockServer::start().await;
    mount_statement(&server, 0, Value::Null).await;

    let result = connector(&server, 0)
        .execute_sql("CREATE TABLE t (n INT)")
        .await
        .unwrap();

    assert!(result.rows.is_empty());
}

/// A load creates the table first. An error there would make a rerun take
/// `COPY INTO` and load the rows twice, so the create reads no result rows.
#[tokio::test]
async fn a_create_load_does_not_check_the_row_count_of_the_create() {
    let server = MockServer::start().await;
    let statements = [
        ("DESCRIBE TABLE", json!({"state": "FAILED"}), 0, Value::Null),
        (
            "CREATE TABLE",
            json!({"state": "SUCCEEDED"}),
            5,
            Value::Null,
        ),
        (
            "SELECT COUNT",
            json!({"state": "SUCCEEDED"}),
            1,
            json!({"data_array": [["5"]]}),
        ),
    ];
    for (sql, status, total, result) in statements {
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_string_contains(sql))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "stmt-1",
                "status": status,
                "manifest": {"total_row_count": total},
                "result": result
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    let loader = DatabricksLoaderAdapter::new(Arc::new(connector(&server, 0)));

    let loaded = loader
        .load(
            &LoadSource::CloudUri("s3://bucket/data.parquet".into()),
            &TableRef {
                catalog: "c".into(),
                schema: "s".into(),
                table: "t".into(),
            },
            &LoadOptions {
                create_table: true,
                truncate_first: false,
                ..LoadOptions::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(loaded.rows_loaded, 5);
}
