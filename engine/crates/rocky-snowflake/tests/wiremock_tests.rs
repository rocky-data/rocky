//! Wire-level mock tests for the Snowflake SQL REST API v2 connector.
//!
//! Uses wiremock to simulate the Snowflake REST API at the HTTP level,
//! verifying correct behavior for happy paths, auth failures, retries,
//! and malformed responses.

use std::sync::Arc;
use std::time::Duration;

use rocky_adapter_sdk::{LoadOptions, LoadSource, LoaderAdapter, TableRef};
use rocky_core::config::RetryConfig;
use rocky_snowflake::auth::{Auth, AuthConfig};
use rocky_snowflake::connector::{ConnectorConfig, ConnectorError, SnowflakeConnector};
use rocky_snowflake::loader::SnowflakeLoaderAdapter;
use wiremock::matchers::{body_string_contains, header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Creates an OAuth-authenticated connector pointing at the given wiremock server.
fn test_connector(server: &MockServer) -> SnowflakeConnector {
    let auth = Auth::from_config(AuthConfig {
        account: "test_account".into(),
        username: None,
        password: None,
        oauth_token: Some("test-sf-token".into()),
        private_key_path: None,
        pat: None,
    })
    .unwrap();

    let config = ConnectorConfig {
        account: "test_account".into(),
        warehouse: "COMPUTE_WH".into(),
        database: Some("TEST_DB".into()),
        schema: Some("PUBLIC".into()),
        role: Some("SYSADMIN".into()),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries: 0,
            ..Default::default()
        },
    };

    SnowflakeConnector::new(config, auth).with_base_url(server.uri())
}

/// Creates a connector with retry enabled (for retry tests).
fn test_connector_with_retries(server: &MockServer, max_retries: u32) -> SnowflakeConnector {
    let auth = Auth::from_config(AuthConfig {
        account: "test_account".into(),
        username: None,
        password: None,
        oauth_token: Some("test-sf-token".into()),
        private_key_path: None,
        pat: None,
    })
    .unwrap();

    let config = ConnectorConfig {
        account: "test_account".into(),
        warehouse: "COMPUTE_WH".into(),
        database: Some("TEST_DB".into()),
        schema: Some("PUBLIC".into()),
        role: Some("SYSADMIN".into()),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries,
            initial_backoff_ms: 10,
            max_backoff_ms: 50,
            backoff_multiplier: 1.0,
            jitter: false,
            circuit_breaker_threshold: 0,
            ..Default::default()
        },
    };

    SnowflakeConnector::new(config, auth).with_base_url(server.uri())
}

/// Happy path: SQL statement executes inline and returns results.
#[tokio::test]
async fn test_happy_path_inline_result() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(header("Authorization", "Bearer test-sf-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-stmt-001",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 2,
                "rowType": [
                    {"name": "ID", "type": "FIXED", "nullable": false},
                    {"name": "NAME", "type": "TEXT", "nullable": true}
                ]
            },
            "data": [
                [1, "alice"],
                [2, "bob"]
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT * FROM users").await.unwrap();

    assert_eq!(result.statement_handle, "sf-stmt-001");
    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.columns[0].name, "ID");
    assert_eq!(result.columns[1].name, "NAME");
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.total_row_count, Some(2));
}

/// The statement answer for a large result carries partition 0 only.
/// `execute_sql` reads partitions 1 and later with `?partition=N` and keeps
/// every row, in partition order (#2775).
#[tokio::test]
async fn execute_sql_reads_every_result_partition() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-big",
            "code": "00000",
            "resultSetMetaData": {
                "numRows": 5,
                "rowType": [{"name": "ID", "type": "FIXED", "nullable": false}],
                "partitionInfo": [{"rowCount": 2}, {"rowCount": 2}, {"rowCount": 1}]
            },
            "data": [["1"], ["2"]]
        })))
        .expect(1)
        .mount(&server)
        .await;
    for (partition, rows) in [
        ("1", serde_json::json!([["3"], ["4"]])),
        ("2", serde_json::json!([["5"]])),
    ] {
        Mock::given(method("GET"))
            .and(path("/api/v2/statements/sf-big"))
            .and(query_param("partition", partition))
            .and(header("Authorization", "Bearer test-sf-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "statementHandle": "sf-big",
                "data": rows
            })))
            .expect(1)
            .mount(&server)
            .await;
    }

    let result = test_connector(&server)
        .execute_sql("SELECT id FROM big")
        .await
        .unwrap();

    let ids: Vec<&str> = result
        .rows
        .iter()
        .map(|row| row[0].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["1", "2", "3", "4", "5"]);
    assert_eq!(result.total_row_count, Some(5));
}

/// A result with fewer rows than `numRows` is an error, never a short
/// result a row-counting test would read as the whole one (#2775).
#[tokio::test]
async fn execute_sql_refuses_a_result_shorter_than_num_rows() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-short",
            "code": "00000",
            "resultSetMetaData": {
                "numRows": 3,
                "rowType": [{"name": "ID", "type": "FIXED", "nullable": false}],
                "partitionInfo": [{"rowCount": 3}]
            },
            "data": [["1"], ["2"]]
        })))
        .mount(&server)
        .await;

    let err = test_connector(&server)
        .execute_sql("SELECT id FROM t")
        .await
        .expect_err("a short result must not pass");

    let ConnectorError::IncompleteResult {
        handle,
        expected,
        received,
    } = &err
    else {
        panic!("expected IncompleteResult, got: {err:?}");
    };
    assert_eq!(handle, "sf-short");
    assert_eq!((*expected, *received), (3, 2));
}

/// The `MULTI_STATEMENT_COUNT` actually sent on the wire must reflect
/// protected lexical regions (#1365): strings with backslash escapes,
/// dollar-quoted bodies, and quoted identifiers are all opaque to the
/// statement counter, and the `ALTER SESSION` wrapper adds exactly one.
#[tokio::test]
async fn test_multi_statement_count_on_wire_with_protected_regions() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-stmt-multi",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 0,
                "rowType": []
            },
            "data": []
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    // Three statements, each carrying a counter trap: a backslash-escaped
    // quote before a phantom `$$`, a dollar-quoted body plus a quoted
    // identifier, and an unterminated final statement.
    let sql = "SELECT 'a\\'$$; still string';\nSELECT $$ x; -- y $$ AS \"a;b\";\nSELECT 2";
    connector.execute_sql(sql).await.unwrap();

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["parameters"]["MULTI_STATEMENT_COUNT"], "4");
    let statement = body["statement"].as_str().unwrap();
    assert!(
        statement.starts_with("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE;\n"),
        "wrapper prefix missing: {statement}"
    );
    assert!(
        statement.ends_with("SELECT 2"),
        "body tail changed: {statement}"
    );
}

/// Happy path: statement needs polling before completing.
#[tokio::test]
async fn test_happy_path_with_polling() {
    let server = MockServer::start().await;

    // Initial submit returns async-in-progress
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-poll",
            "code": "333334",
            "message": "Statement executing.",
            "statementStatusUrl": "/api/v2/statements/sf-poll",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Poll returns success
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-poll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-poll",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 1,
                "rowType": [
                    {"name": "VALUE", "type": "FIXED", "nullable": false}
                ]
            },
            "data": [[42]]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT 42 AS VALUE").await.unwrap();

    assert_eq!(result.statement_handle, "sf-poll");
    assert_eq!(result.rows.len(), 1);
}

/// Auth failure: 401 response is propagated as an ApiError.
#[tokio::test]
async fn test_auth_failure_401() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(
            ResponseTemplate::new(401)
                .set_body_json(serde_json::json!({"message": "JWT token is invalid"})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT 1").await;

    let err = result.unwrap_err();
    match &err {
        ConnectorError::ApiError { status, body } => {
            assert_eq!(*status, 401);
            assert!(body.contains("invalid"));
        }
        other => panic!("expected ApiError, got: {other}"),
    }
}

/// Retry on 429: mock returns 429 once, then 200 on retry.
#[tokio::test]
async fn test_retry_on_429() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-retry",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 0,
                "rowType": []
            },
            "data": []
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 2);
    let result = connector.execute_sql("SELECT 1").await.unwrap();

    assert_eq!(result.statement_handle, "sf-retry");
}

/// §P2.7: retry budget exhaustion on Snowflake mirrors the Databricks path —
/// a 429-spewing server with budget=2 + max_retries=5 should short-circuit
/// with `RetryBudgetExhausted` instead of burning all 5 per-statement retries.
#[tokio::test]
async fn test_retry_budget_exhausted_short_circuits() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 5)
        .with_retry_budget(rocky_core::retry_budget::RetryBudget::new(2));
    let err = connector
        .execute_sql("SELECT 1")
        .await
        .expect_err("429-spewing server should error");
    match err {
        ConnectorError::RetryBudgetExhausted { limit } => assert_eq!(limit, 2),
        other => panic!("expected RetryBudgetExhausted, got: {other:?}"),
    }
}

/// Retry on 503: mock returns 503 once, then 200 on retry.
#[tokio::test]
async fn test_retry_on_503() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(503).set_body_string("service unavailable"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-503",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": { "numRows": 0, "rowType": [] },
            "data": []
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 2);
    let result = connector.execute_sql("SELECT 1").await.unwrap();

    assert_eq!(result.statement_handle, "sf-503");
}

/// Malformed response: invalid JSON body produces a graceful error.
#[tokio::test]
async fn test_malformed_json_response() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_string("this is not json"))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT 1").await;

    let err = result.unwrap_err();
    assert!(
        matches!(err, ConnectorError::Http(_)),
        "expected Http error from JSON parse failure, got: {err}"
    );
}

/// Statement failure: API returns a non-success SQLSTATE code.
#[tokio::test]
async fn test_statement_failed() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-fail",
            "code": "002140",
            "message": "SQL compilation error: syntax error at position 5",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECTT INVALID").await;

    let err = result.unwrap_err();
    match &err {
        ConnectorError::StatementFailed { handle, message } => {
            assert_eq!(handle, "sf-fail");
            assert!(message.contains("syntax error"));
        }
        other => panic!("expected StatementFailed, got: {other}"),
    }
}

/// execute_statement returns just the statement handle.
#[tokio::test]
async fn test_execute_statement_returns_handle() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-exec",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let handle = connector
        .execute_statement("CREATE TABLE test (id INT)")
        .await
        .unwrap();

    assert_eq!(handle, "sf-exec");
}

/// Non-transient HTTP error (400) is not retried.
#[tokio::test]
async fn test_non_transient_error_not_retried() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(serde_json::json!({"message": "bad request"})),
        )
        .expect(1) // Should only be called once
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 3);
    let result = connector.execute_sql("SELECT 1").await;

    let err = result.unwrap_err();
    match &err {
        ConnectorError::ApiError { status, .. } => assert_eq!(*status, 400),
        other => panic!("expected ApiError, got: {other}"),
    }
}

/// Empty result set is handled correctly.
#[tokio::test]
async fn test_empty_result_set() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-empty",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 0,
                "rowType": [
                    {"name": "ID", "type": "FIXED", "nullable": false}
                ]
            },
            "data": []
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector
        .execute_sql("SELECT * FROM empty_table")
        .await
        .unwrap();

    assert_eq!(result.columns.len(), 1);
    assert!(result.rows.is_empty());
    assert_eq!(result.total_row_count, Some(0));
}

/// End-to-end: `SnowflakeLoaderAdapter::load` parses per-file `rows_loaded`
/// from the COPY INTO response and surfaces the sum as `LoadResult.rows_loaded`.
#[tokio::test]
async fn test_loader_surfaces_rows_loaded() {
    let server = MockServer::start().await;

    // CREATE TEMPORARY STAGE — result set not inspected.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("CREATE TEMPORARY STAGE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-create-stage",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .mount(&server)
        .await;

    // COPY INTO — Snowflake returns one row per source file, with
    // `rows_loaded` as one of the columns. Mocks two files summing to 300.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("COPY INTO"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-copy-001",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 2,
                "rowType": [
                    {"name": "file", "type": "TEXT", "nullable": false},
                    {"name": "status", "type": "TEXT", "nullable": false},
                    {"name": "rows_parsed", "type": "FIXED", "nullable": false},
                    {"name": "rows_loaded", "type": "FIXED", "nullable": false},
                    {"name": "errors_seen", "type": "FIXED", "nullable": false}
                ]
            },
            "data": [
                ["s3://bucket/users_1.csv", "LOADED", "100", "100", "0"],
                ["s3://bucket/users_2.csv", "LOADED", "200", "200", "0"]
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    // DROP STAGE IF EXISTS — fires after COPY INTO, result ignored.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("DROP STAGE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-drop-stage",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let loader = SnowflakeLoaderAdapter::new(connector);

    let source = LoadSource::CloudUri("s3://bucket/users/".into());
    let target = TableRef {
        catalog: "DB".into(),
        schema: "RAW".into(),
        table: "USERS".into(),
    };

    let options = LoadOptions {
        format: Some(rocky_adapter_sdk::FileFormat::Csv),
        ..Default::default()
    };
    let result = loader.load(&source, &target, &options).await.unwrap();

    assert_eq!(
        result.rows_loaded, 300,
        "loader should sum per-file rows_loaded from COPY INTO response"
    );
}

/// Loader degrades gracefully when the COPY INTO response doesn't carry a
/// `rows_loaded` column: the load still succeeds with `rows_loaded = 0`.
#[tokio::test]
async fn test_loader_missing_rows_loaded_column() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("CREATE TEMPORARY STAGE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-create",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("COPY INTO"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-copy",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("DROP STAGE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-drop",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let loader = SnowflakeLoaderAdapter::new(connector);
    let source = LoadSource::CloudUri("s3://bucket/data.csv".into());
    let target = TableRef {
        catalog: "DB".into(),
        schema: "RAW".into(),
        table: "USERS".into(),
    };
    let result = loader
        .load(&source, &target, &LoadOptions::default())
        .await
        .unwrap();

    assert_eq!(result.rows_loaded, 0);
}

/// End-to-end: loading a LOCAL CSV with `create_table` set first issues
/// `CREATE TABLE IF NOT EXISTS` with column types inferred from the file and
/// mapped to Snowflake type names, *then* runs the stage + PUT + COPY INTO
/// sequence. Proves the infer + CREATE + type-mapping path without credentials.
///
/// This is the local-file analogue of `test_loader_surfaces_rows_loaded`
/// (which uses a cloud URI and therefore skips the create path).
#[tokio::test]
async fn test_loader_local_csv_creates_typed_table() {
    use std::io::Write;

    let server = MockServer::start().await;

    // CREATE TABLE IF NOT EXISTS — asserts the mapped Snowflake types are
    // present in the DDL body. The CSV below infers id->BIGINT->NUMBER(38,0),
    // name->STRING->VARCHAR, score->DOUBLE->FLOAT, active->BOOLEAN->BOOLEAN.
    // `expect(1)` proves the create fires exactly once.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("CREATE TABLE IF NOT EXISTS"))
        .and(body_string_contains("\\\"id\\\" NUMBER(38,0)"))
        .and(body_string_contains("\\\"name\\\" VARCHAR"))
        .and(body_string_contains("\\\"score\\\" FLOAT"))
        .and(body_string_contains("\\\"active\\\" BOOLEAN"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-create-table",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    // CREATE TEMPORARY STAGE — result set not inspected.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("CREATE TEMPORARY STAGE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-create-stage",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    // PUT file://... @stage — local-file upload. Result ignored. Match on
    // the full `PUT 'file://` prefix, not bare "PUT": every request body
    // carries `"warehouse":"COMPUTE_WH"`, and "COMPUTE_WH" contains the
    // substring "PUT", so a bare "PUT" matcher would shadow the COPY mock.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("PUT 'file://"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-put",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    // COPY INTO — one row loaded.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("COPY INTO"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-copy",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 1,
                "rowType": [
                    {"name": "file", "type": "TEXT", "nullable": false},
                    {"name": "status", "type": "TEXT", "nullable": false},
                    {"name": "rows_parsed", "type": "FIXED", "nullable": false},
                    {"name": "rows_loaded", "type": "FIXED", "nullable": false},
                    {"name": "errors_seen", "type": "FIXED", "nullable": false}
                ]
            },
            "data": [
                ["data.csv", "LOADED", "2", "2", "0"]
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    // DROP STAGE IF EXISTS — cleanup, result ignored.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("DROP STAGE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-drop",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .mount(&server)
        .await;

    // Write a real CSV so `infer_schema_from_csv` has a file to read.
    let mut csv = tempfile::NamedTempFile::with_suffix(".csv").unwrap();
    csv.write_all(b"id,name,score,active\n1,alice,1.5,true\n2,bob,2.5,false\n")
        .unwrap();
    csv.flush().unwrap();

    let connector = Arc::new(test_connector(&server));
    let loader = SnowflakeLoaderAdapter::new(connector);

    let source = LoadSource::LocalFile(csv.path().to_path_buf());
    let target = TableRef {
        catalog: "DB".into(),
        schema: "RAW".into(),
        table: "PEOPLE".into(),
    };
    // create_table defaults to true; be explicit for the contract this test
    // pins.
    let options = LoadOptions {
        create_table: true,
        ..Default::default()
    };

    let result = loader.load(&source, &target, &options).await.unwrap();
    assert_eq!(
        result.rows_loaded, 2,
        "rows from COPY INTO should be surfaced after the create"
    );
    // Local file → byte count is read from disk.
    assert!(result.bytes_read > 0);
}

/// `ref_sql` as it appears inside the JSON request body: each `"` arrives
/// escaped as `\"`.
fn json_body_fragment(ref_sql: &str) -> String {
    let quoted = serde_json::to_string(ref_sql).unwrap();
    quoted[1..quoted.len() - 1].to_string()
}

fn ok_statement(handle: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "statementHandle": handle,
        "code": "00000",
        "message": "ok",
        "statementStatusUrl": "",
        "resultSetMetaData": null,
        "data": null
    }))
}

/// Run a local-CSV load with `create_table` and `truncate_first` against
/// `DB.<schema>.<table>`. Every statement that names the target must name
/// exactly what `SnowflakeSqlDialect::format_table_ref` names. A request
/// that matches no mock gets a 404, so an unquoted or folded target fails
/// the load.
async fn assert_load_statements_name_format_table_ref(schema: &str, table: &str) {
    use rocky_core::traits::SqlDialect;
    use rocky_snowflake::dialect::SnowflakeSqlDialect;
    use std::io::Write;

    let target_sql = SnowflakeSqlDialect
        .format_table_ref("DB", schema, table)
        .unwrap();
    assert_eq!(target_sql, format!("\"DB\".\"{schema}\".\"{table}\""));
    let target_body = json_body_fragment(&target_sql);

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains(format!(
            "CREATE TABLE IF NOT EXISTS {target_body} ("
        )))
        .respond_with(ok_statement("sf-create-table"))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains(format!(
            "\"statement\":\"DELETE FROM {target_body}\""
        )))
        .respond_with(ok_statement("sf-delete"))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("CREATE TEMPORARY STAGE"))
        .respond_with(ok_statement("sf-create-stage"))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("PUT 'file://"))
        .respond_with(ok_statement("sf-put"))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains(format!(
            "COPY INTO {target_body} FROM @"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-copy",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 1,
                "rowType": [
                    {"name": "rows_loaded", "type": "FIXED", "nullable": false}
                ]
            },
            "data": [["2"]]
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("DROP STAGE"))
        .respond_with(ok_statement("sf-drop-stage"))
        .expect(1)
        .mount(&server)
        .await;

    let mut csv = tempfile::NamedTempFile::with_suffix(".csv").unwrap();
    csv.write_all(b"id,name\n1,alice\n2,bob\n").unwrap();
    csv.flush().unwrap();

    let loader = SnowflakeLoaderAdapter::new(Arc::new(test_connector(&server)));
    let target = TableRef {
        catalog: "DB".into(),
        schema: schema.into(),
        table: table.into(),
    };
    let options = LoadOptions {
        create_table: true,
        truncate_first: true,
        ..Default::default()
    };
    let result = loader
        .load(
            &LoadSource::LocalFile(csv.path().to_path_buf()),
            &target,
            &options,
        )
        .await
        .unwrap_or_else(|e| panic!("load into DB.{schema}.{table} failed: {e}"));
    assert_eq!(result.rows_loaded, 2);
}

/// #2413: `rocky load` quotes the target as written, like `rocky run`. A
/// lowercase `marts` target lands in `"marts"`, not a folded `MARTS`, and an
/// upper-case target is unchanged.
#[tokio::test]
async fn test_loader_quotes_target_as_written_in_every_statement() {
    assert_load_statements_name_format_table_ref("marts", "t").await;
    assert_load_statements_name_format_table_ref("MARTS", "T").await;
}

/// #2413: the contract gate loads into `<table>__rocky_stg` through the
/// loader, then drops, describes and promotes it via `format_table_ref`. The
/// loader must name the same quoted staging object.
#[tokio::test]
async fn test_loader_quotes_contract_staging_table_as_written() {
    assert_load_statements_name_format_table_ref("marts", "t__rocky_stg").await;
}

/// Bearer token is sent correctly in the Authorization header for OAuth
/// auth, and the matching `X-Snowflake-Authorization-Token-Type: OAUTH`
/// header rides alongside it.
#[tokio::test]
async fn test_oauth_auth_headers() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(header("Authorization", "Bearer test-sf-token"))
        .and(header("X-Snowflake-Authorization-Token-Type", "OAUTH"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-auth-oauth",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    connector.execute_statement("SELECT 1").await.unwrap();
    // If the headers didn't match, the mock would not have responded with 200
}

/// Key-pair auth sets `X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT`
/// alongside the JWT in the Authorization header. Uses the `test-support`
/// `prime_cache_with` to skip the (expensive, fixture-heavy) RS256 JWT
/// minting path while still exercising the connector's header logic.
#[tokio::test]
async fn test_keypair_auth_headers() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(header("Authorization", "Bearer fake-jwt-token"))
        .and(header(
            "X-Snowflake-Authorization-Token-Type",
            "KEYPAIR_JWT",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-auth-keypair",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let auth = Auth::from_config(AuthConfig {
        account: "test_account".into(),
        username: Some("test_user".into()),
        password: None,
        oauth_token: None,
        private_key_path: Some("/unused-because-cache-primed.pem".into()),
        pat: None,
    })
    .unwrap();
    auth.prime_cache_with("fake-jwt-token", Duration::from_secs(3540))
        .await;

    let config = ConnectorConfig {
        account: "test_account".into(),
        warehouse: "COMPUTE_WH".into(),
        database: Some("TEST_DB".into()),
        schema: Some("PUBLIC".into()),
        role: Some("SYSADMIN".into()),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries: 0,
            ..Default::default()
        },
    };
    let connector = SnowflakeConnector::new(config, auth).with_base_url(server.uri());
    connector.execute_statement("SELECT 1").await.unwrap();
}

/// Password / session-token auth sends the bearer token but **no**
/// `X-Snowflake-Authorization-Token-Type` header — Snowflake's SQL API
/// v2 spec lets the server sniff the token kind from the token itself,
/// and emitting `KEYPAIR_JWT` here is what triggered the original
/// 401-loop bug for non-keypair users.
#[tokio::test]
async fn test_password_auth_omits_token_type_header() {
    let server = MockServer::start().await;

    // Reject any request that *does* carry the token-type header — the
    // mock only matches when the header is absent. Wiremock has no
    // built-in "header-absent" matcher, so we set up a 500 fallback for
    // any request carrying the header and assert it never fires.
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(header(
            "X-Snowflake-Authorization-Token-Type",
            "KEYPAIR_JWT",
        ))
        .respond_with(ResponseTemplate::new(500).set_body_string(
            "should not be reached: password auth must not emit token-type header",
        ))
        .expect(0)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(header("X-Snowflake-Authorization-Token-Type", "OAUTH"))
        .respond_with(ResponseTemplate::new(500).set_body_string(
            "should not be reached: password auth must not emit token-type header",
        ))
        .expect(0)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(header("Authorization", "Bearer cached-session-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-auth-password",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let auth = Auth::from_config(AuthConfig {
        account: "test_account".into(),
        username: Some("test_user".into()),
        password: Some("test_pass".into()),
        oauth_token: None,
        private_key_path: None,
        pat: None,
    })
    .unwrap();
    // Skip the live login-request hit by priming the session-token cache.
    auth.prime_cache_with("cached-session-token", Duration::from_secs(3600))
        .await;

    let config = ConnectorConfig {
        account: "test_account".into(),
        warehouse: "COMPUTE_WH".into(),
        database: Some("TEST_DB".into()),
        schema: Some("PUBLIC".into()),
        role: Some("SYSADMIN".into()),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries: 0,
            ..Default::default()
        },
    };
    let connector = SnowflakeConnector::new(config, auth).with_base_url(server.uri());
    connector.execute_statement("SELECT 1").await.unwrap();
}

/// Direct unit-style assertion on the [`TokenType`] -> header value
/// mapping, kept alongside the wiremock cases so a regression in the
/// mapping table surfaces with a sharper error than a 500 response.
#[test]
fn test_token_type_header_mapping() {
    use rocky_snowflake::auth::TokenType;
    assert_eq!(TokenType::OAuth.header_value(), Some("OAUTH"));
    assert_eq!(TokenType::KeypairJwt.header_value(), Some("KEYPAIR_JWT"));
    assert_eq!(TokenType::SessionToken.header_value(), None);
}

// ---------------------------------------------------------------------------
// Retention policy (Wave C-2)
// ---------------------------------------------------------------------------

/// `apply_retention_policy` on Snowflake compiles to
/// `ALTER TABLE ... SET DATA_RETENTION_TIME_IN_DAYS = <N>`.
#[tokio::test]
async fn test_apply_retention_policy_emits_alter_table() {
    use rocky_core::retention::RetentionPolicy;
    use rocky_core::traits::GovernanceAdapter;
    use rocky_ir::TableRef;
    use rocky_snowflake::governance::SnowflakeGovernanceAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains(
            // The SQL sits in a JSON string, so each quote is `\"` in the body.
            r#"ALTER TABLE \"TEST_DB\".\"RAW\".\"EVENTS\" SET DATA_RETENTION_TIME_IN_DAYS = 90"#,
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-retention",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let governance = SnowflakeGovernanceAdapter::from_ref(&connector);
    let table = TableRef {
        catalog: "TEST_DB".into(),
        schema: "RAW".into(),
        table: "EVENTS".into(),
    };
    governance
        .apply_retention_policy(&table, &RetentionPolicy { duration_days: 90 })
        .await
        .expect("apply_retention_policy should succeed");
}

/// A 365-day retention (1y) flows through as the same DDL — the
/// adapter layer never sees the `"1y"` string.
#[tokio::test]
async fn test_apply_retention_policy_year_equivalent() {
    use rocky_core::retention::RetentionPolicy;
    use rocky_core::traits::GovernanceAdapter;
    use rocky_ir::TableRef;
    use rocky_snowflake::governance::SnowflakeGovernanceAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("DATA_RETENTION_TIME_IN_DAYS = 365"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-retention-365",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let governance = SnowflakeGovernanceAdapter::from_ref(&connector);
    let table = TableRef {
        catalog: "DB".into(),
        schema: "S".into(),
        table: "T".into(),
    };
    governance
        .apply_retention_policy(&table, &RetentionPolicy { duration_days: 365 })
        .await
        .unwrap();
}

/// Snowflake rejects values outside the account's edition cap — simulate
/// a 400 response and verify the error surfaces as AdapterError so the
/// runtime can warn!.
#[tokio::test]
async fn test_apply_retention_policy_cap_exceeded_surfaces_error() {
    use rocky_core::retention::RetentionPolicy;
    use rocky_core::traits::GovernanceAdapter;
    use rocky_ir::TableRef;
    use rocky_snowflake::governance::SnowflakeGovernanceAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "code": "100097",
            "message": "Data retention time in days exceeds maximum allowed."
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let governance = SnowflakeGovernanceAdapter::from_ref(&connector);
    let table = TableRef {
        catalog: "DB".into(),
        schema: "S".into(),
        table: "T".into(),
    };
    let err = governance
        .apply_retention_policy(&table, &RetentionPolicy { duration_days: 999 })
        .await
        .unwrap_err();
    assert!(
        !err.to_string().is_empty(),
        "expected a non-empty AdapterError surface"
    );
}

/// `read_retention_days` round-trips a `SHOW PARAMETERS LIKE
/// 'DATA_RETENTION_TIME_IN_DAYS' IN TABLE ...` call — mock the 6-column
/// Snowflake response and assert the adapter parses out `Some(90)`.
#[tokio::test]
async fn test_read_retention_days_parses_show_parameters() {
    use rocky_core::traits::GovernanceAdapter;
    use rocky_ir::TableRef;
    use rocky_snowflake::governance::SnowflakeGovernanceAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains(
            r#"SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN TABLE \"TEST_DB\".\"RAW\".\"EVENTS\""#,
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-retention-probe",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 1,
                "rowType": [
                    {"name": "key", "type": "TEXT", "nullable": false},
                    {"name": "value", "type": "TEXT", "nullable": false},
                    {"name": "default", "type": "TEXT", "nullable": true},
                    {"name": "level", "type": "TEXT", "nullable": true},
                    {"name": "description", "type": "TEXT", "nullable": true},
                    {"name": "type", "type": "TEXT", "nullable": true}
                ]
            },
            "data": [[
                "DATA_RETENTION_TIME_IN_DAYS",
                "90",
                "1",
                "TABLE",
                "Number of days to retain Time Travel data.",
                "NUMBER"
            ]]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let governance = SnowflakeGovernanceAdapter::from_ref(&connector);
    let table = TableRef {
        catalog: "TEST_DB".into(),
        schema: "RAW".into(),
        table: "EVENTS".into(),
    };
    let observed = governance
        .read_retention_days(&table)
        .await
        .expect("read_retention_days should succeed");
    assert_eq!(observed, Some(90));
}

/// When `SHOW PARAMETERS` returns an empty rowset, the probe reports
/// `Ok(None)` — the CLI treats that as "no warehouse observation".
#[tokio::test]
async fn test_read_retention_days_empty_rows_returns_none() {
    use rocky_core::traits::GovernanceAdapter;
    use rocky_ir::TableRef;
    use rocky_snowflake::governance::SnowflakeGovernanceAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-retention-empty",
            "code": "00000",
            "message": "ok",
            "statementStatusUrl": "",
            "resultSetMetaData": { "numRows": 0, "rowType": [] },
            "data": []
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let governance = SnowflakeGovernanceAdapter::from_ref(&connector);
    let table = TableRef {
        catalog: "DB".into(),
        schema: "S".into(),
        table: "T".into(),
    };
    assert_eq!(governance.read_retention_days(&table).await.unwrap(), None);
}

type SpanFields = Vec<(String, String)>;
type CapturedSpan = (String, SpanFields);

/// Capture sink for the test-binary-wide span subscriber installed by
/// [`init_capture_subscriber`]. A global-default subscriber is the only
/// way a span born in an `async fn` polled by tokio's runtime sees our
/// test's layer reliably across cargo's parallel test runner — per-thread
/// `set_default` works under `#[test]` alone but loses spans created on
/// runtime worker threads when other `#[tokio::test]` cases are in flight.
static CAPTURED_SPANS: std::sync::OnceLock<std::sync::Mutex<Vec<CapturedSpan>>> =
    std::sync::OnceLock::new();

fn captured_spans() -> &'static std::sync::Mutex<Vec<CapturedSpan>> {
    CAPTURED_SPANS.get_or_init(|| std::sync::Mutex::new(Vec::new()))
}

fn init_capture_subscriber() {
    use std::sync::Once;
    use tracing::{Subscriber, span};
    use tracing_subscriber::layer::{Context, SubscriberExt};
    use tracing_subscriber::registry::LookupSpan;
    use tracing_subscriber::{Layer, Registry};

    static INIT: Once = Once::new();

    struct CaptureLayer;
    impl<S> Layer<S> for CaptureLayer
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        fn on_new_span(&self, attrs: &span::Attributes<'_>, _id: &span::Id, _ctx: Context<'_, S>) {
            // Filter to spans we care about so unrelated `info_span!`
            // calls in other crates (rocky-core, reqwest, etc.) don't
            // grow the capture buffer unbounded.
            if attrs.metadata().name() != "statement.execute" {
                return;
            }
            struct Visit<'a>(&'a mut Vec<(String, String)>);
            impl<'a> tracing::field::Visit for Visit<'a> {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.push((field.name().to_string(), value.to_string()));
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0
                        .push((field.name().to_string(), format!("{value:?}")));
                }
            }
            let mut fields = Vec::new();
            attrs.record(&mut Visit(&mut fields));
            captured_spans()
                .lock()
                .unwrap()
                .push((attrs.metadata().name().to_string(), fields));
        }
    }

    INIT.call_once(|| {
        let subscriber = Registry::default().with(CaptureLayer);
        // `try_init`-style: ignore the error if some other test happened
        // to register a global subscriber first. The capture layer is
        // additive — no fmt formatter, no IO — so installing it as the
        // process-wide default has no effect on tests that don't inspect
        // spans.
        let _ = tracing::subscriber::set_global_default(subscriber);
    });
}

/// Canary: a `statement.execute` span is opened around every Snowflake
/// statement submission with `adapter = "snowflake"` and a
/// `statement.kind` attribute. Asserted via a tracing-subscriber
/// `Layer` that captures spans into a process-wide static — the only
/// reliable approach across cargo's parallel test runner because the
/// span is created inside an `async fn` whose polling thread isn't
/// guaranteed to be the one that called `set_default`.
#[tokio::test]
async fn test_statement_execute_span_emitted() {
    init_capture_subscriber();
    captured_spans().lock().unwrap().clear();

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-span-canary",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    connector
        .execute_statement("CREATE TABLE canary (id INT)")
        .await
        .unwrap();

    // `CREATE TABLE` classifies as `ddl` (see `classify_statement_kind`), so the
    // canary's span carries `statement.kind = "ddl"`.
    //
    // `captured_spans()` is a process-wide static shared by every test in this
    // binary, so other `#[tokio::test]` cases running in parallel can interleave
    // their own `statement.execute` spans into the buffer. Assert that the
    // canary's span *exists* (adapter + `ddl` kind on a single span) rather than
    // indexing the first `statement.execute` entry, which might belong to a
    // sibling test. Compute the result and drop the lock guard *before* the
    // assertion, so a failure can never poison the shared mutex and cascade into
    // sibling tests.
    let found_canary_span = {
        let captured = captured_spans().lock().unwrap();
        captured.iter().any(|(name, fields)| {
            name == "statement.execute"
                && fields
                    .iter()
                    .any(|(k, v)| k == "adapter" && v == "snowflake")
                && fields
                    .iter()
                    .any(|(k, v)| k == "statement.kind" && v == "ddl")
        })
    };
    assert!(
        found_canary_span,
        "expected a `statement.execute` span with adapter=snowflake and statement.kind=ddl"
    );
}

// =============================================================================
// Warehouse-side breaker cooldown parity — mirrors the Fivetran shared-breaker
// storm test in rocky-fivetran/tests/resilience_tests.rs. A sustained transient
// storm must trip the per-connector circuit breaker and surface a
// `ConnectorError::CircuitBreakerOpen { cooldown_seconds: Some(_) }` once the
// breaker is configured with `circuit_breaker_recovery_timeout_secs`. The
// cooldown flows through `classify_anyhow_error_with_cooldown` →
// `TableErrorOutput.cooldown_seconds` so the dagster `_run_filters` handler
// can emit a retriable `dg.Failure` with the right `retry_after_seconds`
// hint without re-parsing config.
// =============================================================================

/// Builds a connector with the breaker armed at `threshold` and a configured
/// half-open recovery timeout — the latter is what gives `CircuitBreakerOpen`
/// a `cooldown_seconds: Some(_)` payload to mirror back to orchestrators.
fn breaker_connector(
    server: &MockServer,
    threshold: u32,
    cooldown_secs: u64,
) -> SnowflakeConnector {
    let auth = Auth::from_config(AuthConfig {
        account: "test_account".into(),
        username: None,
        password: None,
        oauth_token: Some("test-sf-token".into()),
        private_key_path: None,
        pat: None,
    })
    .unwrap();

    let config = ConnectorConfig {
        account: "test_account".into(),
        warehouse: "COMPUTE_WH".into(),
        database: Some("TEST_DB".into()),
        schema: Some("PUBLIC".into()),
        role: Some("SYSADMIN".into()),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries: 0,
            initial_backoff_ms: 1,
            max_backoff_ms: 1,
            backoff_multiplier: 1.0,
            jitter: false,
            circuit_breaker_threshold: threshold,
            circuit_breaker_recovery_timeout_secs: Some(cooldown_secs),
            ..Default::default()
        },
    };

    SnowflakeConnector::new(config, auth).with_base_url(server.uri())
}

#[tokio::test]
async fn rate_limit_storm_trips_breaker() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    let connector = breaker_connector(&server, 5, 240);

    for i in 0..5u32 {
        let err = connector
            .execute_sql("SELECT 1")
            .await
            .expect_err("429 storm should error");
        match err {
            ConnectorError::ApiError { status: 429, .. } => {}
            other => panic!("call {i}: expected ApiError(429), got: {other:?}"),
        }
    }

    let err = connector
        .execute_sql("SELECT 1")
        .await
        .expect_err("CircuitBreakerOpen must short-circuit after trip");
    match err {
        ConnectorError::CircuitBreakerOpen {
            consecutive_failures,
            cooldown_seconds,
        } => {
            assert!(
                consecutive_failures >= 5,
                "expected ≥5 consecutive failures, got {consecutive_failures}"
            );
            assert_eq!(
                cooldown_seconds,
                Some(240),
                "cooldown must mirror the configured recovery_timeout"
            );
        }
        other => panic!("expected CircuitBreakerOpen, got: {other:?}"),
    }
}

#[tokio::test]
async fn rate_limit_below_threshold_does_not_trip_breaker() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    let connector = breaker_connector(&server, 5, 240);

    for i in 0..4u32 {
        let err = connector
            .execute_sql("SELECT 1")
            .await
            .expect_err("429 should error");
        match err {
            ConnectorError::ApiError { status: 429, .. } => {}
            ConnectorError::CircuitBreakerOpen { .. } => {
                panic!("call {i}: breaker tripped below threshold=5")
            }
            other => panic!("call {i}: expected ApiError(429), got: {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Batched schema-describe (BatchCheckAdapter)
// ---------------------------------------------------------------------------

/// One batched `INFORMATION_SCHEMA.COLUMNS` query replaces N per-table
/// `DESCRIBE TABLE` round trips. Mounts a mock that only matches the batched
/// query (scoped to `<db>.information_schema.columns`), returns a rowset
/// covering two tables, and asserts: the query fires exactly once, the
/// result groups by lowercase table name, column names are lowercased,
/// `is_nullable` (YES/NO) parses into the right `nullable` flag, and each
/// type is spelled as `DESCRIBE TABLE` spells it (#2344).
#[tokio::test]
async fn test_batch_describe_single_query_groups_by_table() {
    use rocky_core::traits::BatchCheckAdapter;
    use rocky_snowflake::batch::SnowflakeBatchCheckAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        // The batched describe targets the database-scoped information_schema,
        // with the database quoted as written (#2413).
        .and(body_string_contains(
            "\\\"TEST_DB\\\".information_schema.columns",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-batch-describe",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 4,
                "rowType": [
                    {"name": "LOWER(TABLE_NAME)", "type": "TEXT", "nullable": false},
                    {"name": "LOWER(COLUMN_NAME)", "type": "TEXT", "nullable": false},
                    {"name": "DATA_TYPE", "type": "TEXT", "nullable": false},
                    {"name": "IS_NULLABLE", "type": "TEXT", "nullable": false},
                    {"name": "CHARACTER_MAXIMUM_LENGTH", "type": "FIXED", "nullable": true},
                    {"name": "NUMERIC_PRECISION", "type": "FIXED", "nullable": true},
                    {"name": "NUMERIC_SCALE", "type": "FIXED", "nullable": true},
                    {"name": "DATETIME_PRECISION", "type": "FIXED", "nullable": true},
                    {"name": "TABLE_TYPE", "type": "TEXT", "nullable": true},
                    {"name": "IS_ICEBERG", "type": "TEXT", "nullable": true},
                    {"name": "IS_DYNAMIC", "type": "TEXT", "nullable": true}
                ]
            },
            // Snowflake returns INFORMATION_SCHEMA values as JSON strings.
            "data": [
                ["orders", "id", "NUMBER", "NO", null, "38", "0", null, "BASE TABLE", "NO", "NO"],
                ["orders", "customer", "TEXT", "YES", "16777216", null, null, null, "BASE TABLE", "NO", "NO"],
                ["events", "event_id", "NUMBER", "YES", null, "10", "0", null, "BASE TABLE", "NO", "NO"],
                ["events", "created_at", "TIMESTAMP_NTZ", "NO", null, "0", "9", null, "BASE TABLE", "NO", "NO"]
            ]
        })))
        // Exactly one batched query — not one DESCRIBE per table.
        .expect(1)
        .mount(&server)
        .await;

    let connector = std::sync::Arc::new(test_connector(&server));
    let batch = SnowflakeBatchCheckAdapter::new(connector);

    let map = batch
        .batch_describe_schema("TEST_DB", "analytics")
        .await
        .expect("batch describe should succeed");

    // Grouped by lowercase table name.
    assert_eq!(map.len(), 2, "two tables in the schema");

    let orders = map.get("orders").expect("orders table present");
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].name, "id");
    assert_eq!(orders[0].data_type, "NUMBER(38,0)");
    assert!(!orders[0].nullable, "id is_nullable=NO -> not nullable");
    assert_eq!(orders[1].name, "customer");
    assert_eq!(orders[1].data_type, "VARCHAR(16777216)");
    assert!(orders[1].nullable, "customer is_nullable=YES -> nullable");

    let events = map.get("events").expect("events table present");
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .any(|c| c.name == "event_id" && c.nullable && c.data_type == "NUMBER(10,0)")
    );
    assert!(
        events
            .iter()
            .any(|c| c.name == "created_at" && !c.nullable && c.data_type == "TIMESTAMP_NTZ(9)")
    );
}

/// An empty `INFORMATION_SCHEMA.COLUMNS` result (schema with no tables, or a
/// missing schema) yields an empty map rather than an error — the run loop
/// treats a prefetch miss the same as a per-table describe miss.
#[tokio::test]
async fn test_batch_describe_empty_schema_yields_empty_map() {
    use rocky_core::traits::BatchCheckAdapter;
    use rocky_snowflake::batch::SnowflakeBatchCheckAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("information_schema.columns"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-batch-empty",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": { "numRows": 0, "rowType": [] },
            "data": []
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = std::sync::Arc::new(test_connector(&server));
    let batch = SnowflakeBatchCheckAdapter::new(connector);

    let map = batch
        .batch_describe_schema("TEST_DB", "empty_schema")
        .await
        .expect("empty result should not error");
    assert!(map.is_empty());
}

#[tokio::test]
async fn breaker_trip_without_recovery_timeout_emits_none_cooldown() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    let auth = Auth::from_config(AuthConfig {
        account: "test_account".into(),
        username: None,
        password: None,
        oauth_token: Some("test-sf-token".into()),
        private_key_path: None,
        pat: None,
    })
    .unwrap();
    let config = ConnectorConfig {
        account: "test_account".into(),
        warehouse: "COMPUTE_WH".into(),
        database: Some("TEST_DB".into()),
        schema: Some("PUBLIC".into()),
        role: Some("SYSADMIN".into()),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries: 0,
            initial_backoff_ms: 1,
            max_backoff_ms: 1,
            backoff_multiplier: 1.0,
            jitter: false,
            circuit_breaker_threshold: 5,
            circuit_breaker_recovery_timeout_secs: None,
            ..Default::default()
        },
    };
    let connector = SnowflakeConnector::new(config, auth).with_base_url(server.uri());

    for _ in 0..5u32 {
        let _ = connector.execute_sql("SELECT 1").await;
    }
    let err = connector
        .execute_sql("SELECT 1")
        .await
        .expect_err("CircuitBreakerOpen must short-circuit after trip");
    match err {
        ConnectorError::CircuitBreakerOpen {
            cooldown_seconds: None,
            ..
        } => {}
        other => {
            panic!("expected CircuitBreakerOpen {{ cooldown_seconds: None, .. }}, got: {other:?}")
        }
    }
}

/// #2413: `list_tables` reads `"<db>".information_schema.tables` with the
/// database quoted as written, so a lowercase database Rocky created as
/// `"acme"` is found rather than folded to `ACME`.
#[tokio::test]
async fn test_list_tables_quotes_the_database_as_written() {
    use rocky_core::traits::WarehouseAdapter;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains(
            "FROM \\\"acme\\\".information_schema.tables",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-list-tables",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {
                "numRows": 1,
                "rowType": [
                    {"name": "TABLE_NAME", "type": "TEXT", "nullable": false}
                ]
            },
            "data": [["orders"]]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let adapter = rocky_snowflake::adapter::SnowflakeWarehouseAdapter::new(test_connector(&server));
    let tables = adapter
        .list_tables("acme", "marts")
        .await
        .expect("list_tables should succeed");
    assert_eq!(tables, ["orders"]);
}

/// A forced exit cancels a statement still polling: the adapter lists its
/// handle while the poll runs, and `cancel_statement` sends the cancel request
/// for exactly that handle. The statement goes through one connector and the
/// cancel through the adapter's own, sharing one in-flight list, as the
/// registry wires them.
#[tokio::test]
async fn test_in_flight_statement_is_listed_and_cancelled() {
    use rocky_core::statement_cancel::{CancelOutcome, InFlightStatements, StatementHandle};
    use rocky_core::traits::WarehouseAdapter;
    use rocky_snowflake::adapter::SnowflakeWarehouseAdapter;

    let server = MockServer::start().await;
    let executing = serde_json::json!({
        "statementHandle": "sf-long",
        "code": "333334",
        "message": "Asynchronous execution in progress.",
        "statementStatusUrl": "/api/v2/statements/sf-long",
        "resultSetMetaData": null,
        "data": null
    });
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(202).set_body_json(executing.clone()))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-long"))
        .respond_with(ResponseTemplate::new(202).set_body_json(executing))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements/sf-long/cancel"))
        .and(header("Authorization", "Bearer test-sf-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "code": "000604",
            "message": "Statement canceled.",
            "statementHandle": "sf-long"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let in_flight = InFlightStatements::new();
    let running = test_connector(&server).with_in_flight(in_flight.clone());
    let adapter = SnowflakeWarehouseAdapter::new(test_connector(&server).with_in_flight(in_flight));
    assert!(adapter.in_flight_statements().is_empty());

    let statement = tokio::spawn(async move { running.execute_statement("SELECT 1").await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let listed = loop {
        let listed = adapter.in_flight_statements();
        if !listed.is_empty() {
            break listed;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the statement was never listed as in flight"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(listed, vec![StatementHandle::new("sf-long")]);

    let outcome = adapter.cancel_statement(&listed[0]).await.unwrap();
    assert_eq!(outcome, CancelOutcome::Requested);

    statement.abort();
    let _ = statement.await;
    assert!(
        adapter.in_flight_statements().is_empty(),
        "a statement nobody waits on must leave the list"
    );
    // `.expect(1)` on the cancel mock asserts the request on drop.
}

/// A connector with `timeout` as its deadline and `max_retries` retries,
/// with fast backoff and no circuit breaker.
fn deadline_connector(
    server: &MockServer,
    timeout: Duration,
    max_retries: u32,
) -> SnowflakeConnector {
    let auth = Auth::from_config(AuthConfig {
        account: "test_account".into(),
        username: None,
        password: None,
        oauth_token: Some("test-sf-token".into()),
        private_key_path: None,
        pat: None,
    })
    .unwrap();
    let config = ConnectorConfig {
        account: "test_account".into(),
        warehouse: "COMPUTE_WH".into(),
        database: Some("TEST_DB".into()),
        schema: Some("PUBLIC".into()),
        role: Some("SYSADMIN".into()),
        timeout,
        retry: RetryConfig {
            max_retries,
            initial_backoff_ms: 10,
            max_backoff_ms: 50,
            backoff_multiplier: 1.0,
            jitter: false,
            circuit_breaker_threshold: 0,
            ..Default::default()
        },
    };
    SnowflakeConnector::new(config, auth).with_base_url(server.uri())
}

fn executing(handle: &str) -> ResponseTemplate {
    ResponseTemplate::new(202).set_body_json(serde_json::json!({
        "statementHandle": handle,
        "code": "333334",
        "message": "Asynchronous execution in progress.",
        "statementStatusUrl": format!("/api/v2/statements/{handle}")
    }))
}

/// Mount the asynchronous submit (exactly `submits` times) and the cancel
/// (exactly `cancels` times) of statement `handle`.
async fn mount_async_submit_and_cancel(
    server: &MockServer,
    handle: &str,
    submits: u64,
    cancels: u64,
) {
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(query_param("async", "true"))
        .respond_with(executing(handle))
        .expect(submits)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("/api/v2/statements/{handle}/cancel")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "code": "000604",
            "message": "Statement canceled.",
            "statementHandle": handle
        })))
        .expect(cancels)
        .mount(server)
        .await;
}

/// #2768: the submit is asynchronous (`?async=true`), so the handle comes
/// back at once and is listed in flight while the first poll is still open.
#[tokio::test]
async fn test_async_submit_lists_the_handle_before_the_first_poll_ends() {
    use rocky_core::statement_cancel::StatementHandle;

    let server = MockServer::start().await;
    mount_async_submit_and_cancel(&server, "sf-young", 1, 0).await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-young"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({
                    "statementHandle": "sf-young",
                    "code": "090001",
                    "message": "Statement executed successfully."
                }))
                .set_delay(Duration::from_secs(1)),
        )
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let running = {
        let connector = connector.clone();
        tokio::spawn(async move { connector.execute_statement("SELECT 1").await })
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while connector.in_flight().snapshot().is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "never listed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        connector.in_flight().snapshot(),
        vec![StatementHandle::new("sf-young")]
    );
    assert!(
        !running.is_finished(),
        "listed while the first poll is open"
    );
    assert_eq!(running.await.unwrap().unwrap(), "sf-young");
    assert!(connector.in_flight().snapshot().is_empty());
}

/// #2768: the client deadline cancels the statement and does not resubmit
/// it, even with retries left.
#[tokio::test]
async fn test_client_deadline_cancels_and_does_not_resubmit() {
    let server = MockServer::start().await;
    mount_async_submit_and_cancel(&server, "sf-slow", 1, 1).await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-slow"))
        .respond_with(executing("sf-slow"))
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_millis(700), 3);
    let err = connector
        .execute_statement("MERGE INTO t")
        .await
        .unwrap_err();
    match &err {
        ConnectorError::Abandoned {
            handle,
            cancel,
            cause,
        } => {
            assert_eq!(handle, "sf-slow");
            assert_eq!(
                *cancel,
                rocky_core::statement_cancel::AbandonCancel::Requested
            );
            assert!(matches!(**cause, ConnectorError::Timeout { .. }), "{cause}");
        }
        other => panic!("expected Abandoned, got {other}"),
    }
}

/// #2768: a transient poll error polls the same statement again, and never
/// submits a second copy.
#[tokio::test]
async fn test_transient_poll_error_polls_again_and_does_not_resubmit() {
    let server = MockServer::start().await;
    mount_async_submit_and_cancel(&server, "sf-flaky", 1, 0).await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-flaky"))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .up_to_n_times(1)
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-flaky"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-flaky",
            "code": "090001",
            "message": "Statement executed successfully."
        })))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_secs(30), 3);
    assert_eq!(
        connector.execute_statement("INSERT INTO t").await.unwrap(),
        "sf-flaky"
    );
}

/// #2768: a poll error that re-polling does not fix cancels the statement.
/// The submit is never repeated, and the run loop does not retry it either.
#[tokio::test]
async fn test_poll_errors_that_persist_cancel_and_do_not_resubmit() {
    use rocky_core::failure_class::FailureClass;
    use rocky_core::traits::{AdapterError, WarehouseAdapter};

    let server = MockServer::start().await;
    mount_async_submit_and_cancel(&server, "sf-lost", 1, 1).await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-lost"))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .expect(3)
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_secs(30), 2);
    let err = connector
        .execute_statement("INSERT INTO t")
        .await
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Abandoned { .. }), "{err}");
    let adapter = rocky_snowflake::adapter::SnowflakeWarehouseAdapter::new(test_connector(&server));
    assert_eq!(
        adapter.classify_failure(&AdapterError::new(err)),
        FailureClass::Permanent,
        "a statement that may still run is never retried by the run loop"
    );
}

/// #2768: a 422 on the poll is the statement's own failure. It has ended, so
/// no cancel is sent and the error stays the warehouse's answer.
#[tokio::test]
async fn test_a_failed_statement_on_the_poll_is_its_outcome_not_a_lost_statement() {
    let server = MockServer::start().await;
    mount_async_submit_and_cancel(&server, "sf-bad", 1, 0).await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-bad"))
        .respond_with(ResponseTemplate::new(422).set_body_json(serde_json::json!({
            "statementHandle": "sf-bad",
            "code": "000904",
            "message": "SQL compilation error: invalid identifier 'X'",
            "sqlState": "42000"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_secs(30), 3);
    let err = connector.execute_statement("SELECT x").await.unwrap_err();
    assert!(
        matches!(err, ConnectorError::ApiError { status: 422, .. }),
        "{err}"
    );
}

/// #2768: a rate-limited poll (429) does not count as a failed poll, even
/// with no retries configured: the statement may still be running, and the
/// deadline bounds the wait. It is polled again, never cancelled.
#[tokio::test]
async fn test_rate_limited_polls_do_not_abandon_the_statement() {
    let server = MockServer::start().await;
    mount_async_submit_and_cancel(&server, "sf-busy", 1, 0).await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-busy"))
        .respond_with(ResponseTemplate::new(429).set_body_string("slow down"))
        .up_to_n_times(3)
        .with_priority(1)
        .expect(3)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-busy"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"statementHandle": "sf-busy", "code": "090001", "message": "Statement executed successfully."})))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_secs(30), 0);
    assert_eq!(
        connector.execute_statement("SELECT 1").await.unwrap(),
        "sf-busy"
    );
}

/// #2768: a multi-statement script goes through the asynchronous path too.
/// The submit carries `MULTI_STATEMENT_COUNT` and `?async=true` and answers
/// 202 (running); the poll then returns the script's result. One submit, one
/// poll, no cancel, and nothing left in flight.
#[tokio::test]
async fn test_multi_statement_script_submits_async_and_polls_to_its_result() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(query_param("async", "true"))
        .and(body_string_contains("MULTI_STATEMENT_COUNT"))
        .respond_with(executing("sf-multi"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statements/sf-multi"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-multi",
            "statementHandles": ["sf-multi-1", "sf-multi-2", "sf-multi-3"],
            "code": "090001",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "/api/v2/statements/sf-multi",
            "resultSetMetaData": {
                "numRows": 1,
                "rowType": [
                    {"name": "multiple statement execution", "type": "TEXT", "nullable": false}
                ]
            },
            "data": [["Multiple statements executed successfully."]]
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements/sf-multi/cancel"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let handle = connector
        .execute_statement("BEGIN;\nDELETE FROM t WHERE d = '2026-01-01';\nCOMMIT")
        .await
        .unwrap();

    assert_eq!(handle, "sf-multi");
    assert!(connector.in_flight().snapshot().is_empty());
    let requests = server.received_requests().await.unwrap();
    let submit = requests
        .iter()
        .find(|r| r.method.as_str() == "POST")
        .expect("the submit");
    let body: serde_json::Value = serde_json::from_slice(&submit.body).unwrap();
    assert_eq!(body["parameters"]["MULTI_STATEMENT_COUNT"], "4");
    assert!(
        body["statement"]
            .as_str()
            .unwrap()
            .starts_with("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE;\n")
    );
}

// ---------------------------------------------------------------------------
// #2774: a resend of a submit whose outcome is unknown runs one statement
// ---------------------------------------------------------------------------

/// A fake Snowflake submit endpoint that runs a statement the way the SQL
/// API documents `requestId` and `retry=true`.
///
/// - A submit with a `requestId` it has not seen runs the statement.
/// - A submit with a seen `requestId` and `retry=true` returns that statement
///   and does not run it again.
/// - A submit with a seen `requestId` and no `retry=true` runs it again.
///
/// The first `lost_answers` submits run the statement and then answer 503,
/// as if the answer was lost after Snowflake accepted the statement.
struct FakeSnowflakeSubmit {
    lost_answers: usize,
    state: std::sync::Mutex<FakeSubmitState>,
}

#[derive(Default)]
struct FakeSubmitState {
    submits: usize,
    runs: usize,
    seen: std::collections::HashSet<String>,
}

impl FakeSnowflakeSubmit {
    fn new(lost_answers: usize) -> Arc<Self> {
        Arc::new(Self {
            lost_answers,
            state: std::sync::Mutex::new(FakeSubmitState::default()),
        })
    }

    fn runs(&self) -> usize {
        self.state.lock().unwrap().runs
    }
}

/// The value of query parameter `name` on `request`.
fn query_value(request: &wiremock::Request, name: &str) -> Option<String> {
    request
        .url
        .query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

/// A newtype, because `Respond` is foreign and so is `Arc`.
struct FakeResponder(Arc<FakeSnowflakeSubmit>);

impl wiremock::Respond for FakeResponder {
    fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
        let request_id = query_value(request, "requestId");
        let retry = query_value(request, "retry").as_deref() == Some("true");
        let mut state = self.0.state.lock().unwrap();
        state.submits += 1;
        let duplicate = match &request_id {
            Some(id) => !state.seen.insert(id.clone()),
            None => false,
        };
        if !(duplicate && retry) {
            state.runs += 1;
        }
        if state.submits <= self.0.lost_answers {
            return ResponseTemplate::new(503).set_body_string("service unavailable");
        }
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": format!("sf-run-{}", state.runs),
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {"numRows": 0, "rowType": []},
            "data": []
        }))
    }
}

/// The `requestId` and `retry` query parameters of each submit, in order.
async fn submit_keys(server: &MockServer) -> Vec<(Option<String>, Option<String>)> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/v2/statements")
        .map(|r| (query_value(r, "requestId"), query_value(r, "retry")))
        .collect()
}

/// #2774 acceptance: Snowflake accepts the statement but the answer is lost
/// (503). The resend carries the same `requestId` with `retry=true`, so the
/// statement runs exactly once.
#[tokio::test]
async fn test_a_resend_after_a_lost_submit_answer_runs_the_statement_once() {
    let server = MockServer::start().await;
    let fake = FakeSnowflakeSubmit::new(1);
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(FakeResponder(fake.clone()))
        .expect(2)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 2);
    connector
        .execute_statement("INSERT INTO t VALUES (1)")
        .await
        .expect("the resend returns the statement Snowflake already ran");

    assert_eq!(fake.runs(), 1, "the statement ran twice");
    let keys = submit_keys(&server).await;
    assert_eq!(keys.len(), 2);
    let first_id = keys[0].0.clone().expect("the first submit has a requestId");
    assert_eq!(keys[0].1, None, "the first submit is not a resend");
    assert_eq!(keys[1].0.as_deref(), Some(first_id.as_str()));
    assert_eq!(keys[1].1.as_deref(), Some("true"));
    assert_eq!(first_id.len(), 36, "a UUID: {first_id}");
}

/// Two lost answers in a row: every resend keeps the first key.
#[tokio::test]
async fn test_every_resend_keeps_the_first_request_id() {
    let server = MockServer::start().await;
    let fake = FakeSnowflakeSubmit::new(2);
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(FakeResponder(fake.clone()))
        .expect(3)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 3);
    connector
        .execute_statement("INSERT INTO t VALUES (1)")
        .await
        .unwrap();

    assert_eq!(fake.runs(), 1, "the statement ran more than once");
    let keys = submit_keys(&server).await;
    assert_eq!(keys.len(), 3);
    assert!(keys.iter().all(|(id, _)| id == &keys[0].0));
    assert_eq!(keys[0].1, None);
    assert_eq!(keys[1].1.as_deref(), Some("true"));
    assert_eq!(keys[2].1.as_deref(), Some("true"));
}

/// Two statements are two requests: each gets its own key, and neither is
/// sent as a resend. A shared key would make Snowflake skip the second one.
#[tokio::test]
async fn test_each_statement_gets_its_own_request_id() {
    let server = MockServer::start().await;
    let fake = FakeSnowflakeSubmit::new(0);
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(FakeResponder(fake.clone()))
        .expect(2)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 2);
    connector
        .execute_statement("INSERT INTO t VALUES (1)")
        .await
        .unwrap();
    connector
        .execute_statement("INSERT INTO t VALUES (1)")
        .await
        .unwrap();

    assert_eq!(fake.runs(), 2, "both statements must run");
    let keys = submit_keys(&server).await;
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0].0, keys[1].0);
    assert_eq!(keys[0].1, None);
    assert_eq!(keys[1].1, None);
}

/// A statement that is known to have failed with a transient error (its
/// warehouse is resuming) wrote nothing. Its retry is a new request: a new
/// key and no `retry=true`, so Snowflake runs it again rather than hand
/// back the old failure.
#[tokio::test]
async fn test_a_retry_after_a_known_statement_failure_uses_a_new_request_id() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-resuming",
            "code": "000625",
            "message": "Warehouse COMPUTE_WH is resuming",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-ok",
            "code": "00000",
            "message": "Statement executed successfully.",
            "statementStatusUrl": "",
            "resultSetMetaData": {"numRows": 0, "rowType": []},
            "data": []
        })))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 2);
    let handle = connector
        .execute_statement("INSERT INTO t VALUES (1)")
        .await
        .unwrap();

    assert_eq!(handle, "sf-ok");
    let keys = submit_keys(&server).await;
    assert_eq!(keys.len(), 2);
    assert!(keys[0].0.is_some() && keys[1].0.is_some());
    assert_ne!(keys[0].0, keys[1].0);
    assert_eq!(keys[1].1, None);
}

/// Mocks a submit that answers `first`, then `then` on every later send, runs
/// one `INSERT` with one resend, and returns the terminal error.
async fn error_after_two_submits(
    first: ResponseTemplate,
    then: ResponseTemplate,
) -> ConnectorError {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(first)
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .respond_with(then)
        .expect(1)
        .mount(&server)
        .await;
    test_connector_with_retries(&server, 1)
        .execute_statement("INSERT INTO t SELECT 1")
        .await
        .unwrap_err()
}

/// #2816: the first submit may have been accepted (a 503), and the resend got
/// a definite answer. The final error must still say the outcome is unknown,
/// and every other judgement must stay that of the last answer.
#[tokio::test]
async fn a_definite_answer_after_an_unknown_submit_stays_unknown() {
    use rocky_core::traits::{AdapterError, WarehouseAdapter};

    let unknown = || ResponseTemplate::new(503).set_body_string("unavailable");
    let rate_limited = || ResponseTemplate::new(429).set_body_string("rate limited");
    let failed = || {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statementHandle": "sf-late",
            "code": "002140",
            "message": "SQL compilation error: nope",
            "statementStatusUrl": "",
            "resultSetMetaData": null,
            "data": null
        }))
    };
    let server = MockServer::start().await;
    let adapter = rocky_snowflake::adapter::SnowflakeWarehouseAdapter::new(test_connector(&server));

    for (then, bare_then) in [(rate_limited(), rate_limited()), (failed(), failed())] {
        let err = error_after_two_submits(unknown(), then).await;
        // The control: the same last answer after a submit that did not run.
        let bare = error_after_two_submits(rate_limited(), bare_then).await;

        assert!(
            matches!(err, ConnectorError::ResentAfterUnknown { .. }),
            "{err}"
        );
        assert!(err.outcome_unknown(), "{err}");
        assert!(!err.may_still_run(), "{err}");
        assert!(
            !matches!(bare, ConnectorError::ResentAfterUnknown { .. }),
            "{bare}"
        );
        assert!(!bare.outcome_unknown(), "{bare}");
        assert_eq!(
            std::mem::discriminant(err.last_attempt()),
            std::mem::discriminant(&bare)
        );
        assert!(err.to_string().starts_with(&bare.to_string()), "{err}");
        assert_eq!(
            adapter.classify_failure(&AdapterError::new(err)),
            adapter.classify_failure(&AdapterError::new(bare)),
        );
    }
}

// ---------------------------------------------------------------------------
// Per-table describe: which NOT NULL answers are trusted (#2635)
// ---------------------------------------------------------------------------

fn text_result(columns: &[&str], rows: &serde_json::Value) -> ResponseTemplate {
    let row_type: Vec<_> = columns
        .iter()
        .map(|name| serde_json::json!({"name": name, "type": "TEXT", "nullable": true}))
        .collect();
    ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "statementHandle": "sf-describe",
        "code": "00000",
        "message": "Statement executed successfully.",
        "statementStatusUrl": "",
        "resultSetMetaData": { "rowType": row_type },
        "data": rows
    }))
}

/// Run `describe_table` on a two-column table whose `id` reports `null?` as
/// `id_null`, with `kind` answering the table-kind lookup `lookups` times.
/// Returns the `nullable` flag of each column.
async fn describe_with_kind(
    catalog: &str,
    id_null: &str,
    kind: ResponseTemplate,
    lookups: u64,
) -> Vec<bool> {
    use rocky_core::traits::WarehouseAdapter;
    use rocky_snowflake::adapter::SnowflakeWarehouseAdapter;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains("DESCRIBE TABLE"))
        .respond_with(text_result(
            &["name", "type", "kind", "null?"],
            &serde_json::json!([
                ["id", "NUMBER(38,0)", "COLUMN", id_null],
                ["note", "VARCHAR(10)", "COLUMN", "Y"]
            ]),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let information_schema = if catalog.is_empty() {
        "FROM INFORMATION_SCHEMA.TABLES".to_string()
    } else {
        format!("FROM \\\"{catalog}\\\".INFORMATION_SCHEMA.TABLES")
    };
    Mock::given(method("POST"))
        .and(path("/api/v2/statements"))
        .and(body_string_contains(information_schema))
        .and(body_string_contains("UPPER(table_name) = UPPER('orders')"))
        .respond_with(kind)
        .expect(lookups)
        .mount(&server)
        .await;

    SnowflakeWarehouseAdapter::new(test_connector(&server))
        .describe_table(&rocky_ir::TableRef {
            catalog: catalog.to_string(),
            schema: "raw".to_string(),
            table: "orders".to_string(),
        })
        .await
        .expect("the describe succeeds whatever the kind lookup answers")
        .into_iter()
        .map(|c| c.nullable)
        .collect()
}

fn kind_rows(rows: &serde_json::Value) -> ResponseTemplate {
    text_result(&["table_type", "is_iceberg", "is_dynamic"], rows)
}

#[tokio::test]
async fn describe_keeps_not_null_for_a_standard_table() {
    for catalog in ["db", ""] {
        let kind = kind_rows(&serde_json::json!([["BASE TABLE", "NO", "NO"]]));
        assert_eq!(
            describe_with_kind(catalog, "N", kind, 1).await,
            [false, true],
            "catalog {catalog:?}"
        );
    }
}

#[tokio::test]
async fn describe_reports_nullable_unless_the_kind_enforces_not_null() {
    for rows in [
        serde_json::json!([["EXTERNAL TABLE", "NO", "NO"]]),
        serde_json::json!([["VIEW", "NO", "NO"]]),
        serde_json::json!([["BASE TABLE", "YES", "NO"]]),
        serde_json::json!([["BASE TABLE", "NO", "YES"]]),
        serde_json::json!([]),
        // Two tables that differ only by case: which one is not known.
        serde_json::json!([["BASE TABLE", "NO", "NO"], ["BASE TABLE", "NO", "NO"]]),
    ] {
        assert_eq!(
            describe_with_kind("db", "N", kind_rows(&rows), 1).await,
            [true, true],
            "{rows}"
        );
    }
}

#[tokio::test]
async fn describe_reports_nullable_when_the_kind_lookup_fails() {
    let failure = ResponseTemplate::new(422).set_body_json(serde_json::json!({
        "code": "002003",
        "message": "SQL compilation error"
    }));
    assert_eq!(
        describe_with_kind("db", "N", failure, 1).await,
        [true, true]
    );
}

#[tokio::test]
async fn describe_with_no_not_null_column_runs_no_kind_lookup() {
    let kind = kind_rows(&serde_json::json!([["BASE TABLE", "NO", "NO"]]));
    assert_eq!(describe_with_kind("db", "Y", kind, 0).await, [true, true]);
}
