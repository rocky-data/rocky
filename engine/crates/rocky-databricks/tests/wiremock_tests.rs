//! Wire-level mock tests for the Databricks SQL Statement Execution API.
//!
//! Uses wiremock to simulate the Databricks REST API at the HTTP level,
//! verifying correct behavior for happy paths, auth failures, retries,
//! and malformed responses.

use std::sync::Arc;
use std::time::Duration;

use rocky_adapter_sdk::{LoadOptions, LoadSource, LoaderAdapter, TableRef};
use rocky_core::config::RetryConfig;
use rocky_databricks::auth::{Auth, AuthConfig};
use rocky_databricks::connector::{ConnectorConfig, ConnectorError, DatabricksConnector};
use rocky_databricks::loader::DatabricksLoaderAdapter;
use wiremock::matchers::{body_string_contains, header, method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Creates a PAT-authenticated connector pointing at the given wiremock server.
fn test_connector(server: &MockServer) -> DatabricksConnector {
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .unwrap();

    let config = ConnectorConfig {
        host: "test.databricks.com".into(),
        warehouse_id: "test-warehouse".into(),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries: 0,
            ..Default::default()
        },
    };

    DatabricksConnector::new(config, auth).with_base_url(server.uri())
}

/// Creates a connector with retry enabled (for retry tests).
fn test_connector_with_retries(server: &MockServer, max_retries: u32) -> DatabricksConnector {
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .unwrap();

    let config = ConnectorConfig {
        host: "test.databricks.com".into(),
        warehouse_id: "test-warehouse".into(),
        timeout: Duration::from_secs(30),
        retry: RetryConfig {
            max_retries,
            initial_backoff_ms: 10, // Fast backoff for tests
            max_backoff_ms: 50,
            backoff_multiplier: 1.0,
            jitter: false,
            circuit_breaker_threshold: 0, // Disable circuit breaker for retry tests
            ..Default::default()
        },
    };

    DatabricksConnector::new(config, auth).with_base_url(server.uri())
}

/// Happy path: SQL statement executes inline and returns results.
#[tokio::test]
async fn test_happy_path_inline_result() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(header("Authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-001",
            "status": {
                "state": "SUCCEEDED"
            },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "id", "type_name": "INT", "position": 0},
                        {"name": "name", "type_name": "STRING", "position": 1}
                    ]
                },
                "total_row_count": 2
            },
            "result": {
                "data_array": [
                    [1, "alice"],
                    [2, "bob"]
                ]
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT * FROM users").await.unwrap();

    assert_eq!(result.statement_id, "stmt-001");
    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.columns[0].name, "id");
    assert_eq!(result.columns[1].name, "name");
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.total_row_count, Some(2));
}

/// Happy path: statement needs polling before completing.
#[tokio::test]
async fn test_happy_path_with_polling() {
    let server = MockServer::start().await;

    // Initial submit returns PENDING
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-poll",
            "status": { "state": "PENDING" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Poll returns SUCCEEDED
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-poll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-poll",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "value", "type_name": "INT", "position": 0}
                    ]
                },
                "total_row_count": 1
            },
            "result": {
                "data_array": [[42]]
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT 42 AS value").await.unwrap();

    assert_eq!(result.statement_id, "stmt-poll");
    assert_eq!(result.rows.len(), 1);
}

/// Auth failure: 401 response is propagated as an ApiError.
#[tokio::test]
async fn test_auth_failure_401() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
            "error_code": "UNAUTHORIZED",
            "message": "Invalid access token"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT 1").await;

    let err = result.unwrap_err();
    match &err {
        ConnectorError::ApiError { status, body } => {
            assert_eq!(*status, 401);
            assert!(body.contains("UNAUTHORIZED"));
        }
        other => panic!("expected ApiError, got: {other}"),
    }
}

/// Retry on 429: mock returns 429 once, then 200 on retry.
#[tokio::test]
async fn test_retry_on_429() {
    let server = MockServer::start().await;

    // First call: 429 rate limited
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;

    // Second call: success
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-retry",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": { "columns": [] },
                "total_row_count": 0
            },
            "result": { "data_array": [] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 2);
    let result = connector.execute_sql("SELECT 1").await.unwrap();

    assert_eq!(result.statement_id, "stmt-retry");
}

/// §P2.8 emit site: retry transitions publish a `statement_retry`
/// PipelineEvent with structured attempt / error_class. Subscribes to the
/// global event bus BEFORE the retry fires to avoid racing the broadcast.
#[tokio::test]
async fn test_retry_emits_pipeline_event() {
    use rocky_observe::events::{ErrorClass, global_event_bus};

    let server = MockServer::start().await;

    // One 429 then a success — exactly one retry, one emitted event.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-event",
            "status": { "state": "SUCCEEDED" },
            "manifest": { "schema": { "columns": [] }, "total_row_count": 0 },
            "result": { "data_array": [] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let mut events = global_event_bus().subscribe();
    let connector = test_connector_with_retries(&server, 2);
    connector.execute_sql("SELECT 1").await.unwrap();

    // Drain pending events and filter for the retry we just triggered.
    // The bus is process-global — other wiremock tests running in parallel
    // may publish their own statement_retry events with different
    // max_attempts values. Match on the exact attempt/max_attempts pair
    // we configured (1/2) so we don't accept a neighbour's event.
    let mut retry_event = None;
    for _ in 0..100 {
        match tokio::time::timeout(Duration::from_millis(200), events.recv()).await {
            Ok(Ok(ev))
                if ev.event_type == "statement_retry"
                    && ev.attempt == Some(1)
                    && ev.max_attempts == Some(2) =>
            {
                retry_event = Some(ev);
                break;
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    let ev = retry_event.expect("retry should publish a 1/2 statement_retry event");
    assert_eq!(ev.error_class, Some(ErrorClass::RateLimit));
    assert!(ev.error.as_deref().unwrap_or("").contains("429"));
}

/// §P2.7: retry budget caps total retries across the connector's lifetime.
/// With max_retries=5 but budget=2, a 429-spewing server exhausts the budget
/// on the second retry and short-circuits with `RetryBudgetExhausted`.
#[tokio::test]
async fn test_retry_budget_exhausted_short_circuits() {
    let server = MockServer::start().await;

    // Server always returns 429 — budget, not per-statement retries, should
    // be what stops us.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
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

/// §P2.7: an unbounded budget behaves like legacy — per-statement
/// `max_retries` is the only cap. Exhausted per-statement retries surface as
/// the underlying transient error, not `RetryBudgetExhausted`.
#[tokio::test]
async fn test_unbounded_budget_preserves_legacy_exhaustion() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    // max_retries = 1 → one attempt + one retry before legacy exhaustion.
    let connector = test_connector_with_retries(&server, 1);
    let err = connector
        .execute_sql("SELECT 1")
        .await
        .expect_err("legacy retry limit should still fail");
    match err {
        ConnectorError::ApiError { status: 429, .. } => {} // expected
        ConnectorError::RetryBudgetExhausted { .. } => {
            panic!("unbounded budget should never produce RetryBudgetExhausted");
        }
        other => panic!("expected ApiError(429), got: {other:?}"),
    }
}

/// Retry on 503: mock returns 503 once, then 200 on retry.
#[tokio::test]
async fn test_retry_on_503() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(503).set_body_string("service unavailable"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-503",
            "status": { "state": "SUCCEEDED" },
            "manifest": { "schema": { "columns": [] }, "total_row_count": 0 },
            "result": { "data_array": [] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector_with_retries(&server, 2);
    let result = connector.execute_sql("SELECT 1").await.unwrap();

    assert_eq!(result.statement_id, "stmt-503");
}

/// Malformed response: invalid JSON body produces a graceful error.
#[tokio::test]
async fn test_malformed_json_response() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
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

/// Statement failure: API returns FAILED state with an error message.
#[tokio::test]
async fn test_statement_failed() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-fail",
            "status": {
                "state": "FAILED",
                "error": {
                    "error_code": "PARSE_ERROR",
                    "message": "syntax error at position 5"
                }
            },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECTT INVALID").await;

    let err = result.unwrap_err();
    match &err {
        ConnectorError::StatementFailed { id, message } => {
            assert_eq!(id, "stmt-fail");
            assert!(message.contains("syntax error"));
        }
        other => panic!("expected StatementFailed, got: {other}"),
    }
}

/// Statement canceled: API returns CANCELED state.
#[tokio::test]
async fn test_statement_canceled() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-cancel",
            "status": { "state": "CANCELED" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let result = connector.execute_sql("SELECT 1").await;

    let err = result.unwrap_err();
    assert!(
        matches!(err, ConnectorError::Canceled { .. }),
        "expected Canceled, got: {err}"
    );
}

/// execute_statement returns just the statement ID.
#[tokio::test]
async fn test_execute_statement_returns_id() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-exec",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let id = connector
        .execute_statement("CREATE TABLE test (id INT)")
        .await
        .unwrap();

    assert_eq!(id, "stmt-exec");
}

/// Non-transient HTTP error (400) is not retried.
#[tokio::test]
async fn test_non_transient_error_not_retried() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": "bad request"})),
        )
        .expect(1) // Should only be called once, no retry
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
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-empty",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "id", "type_name": "INT", "position": 0}
                    ]
                },
                "total_row_count": 0
            },
            "result": { "data_array": [] }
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

/// Mount a `DESCRIBE TABLE` mock returning a two-column (`id BIGINT`,
/// `name STRING`) schema. The loader `DESCRIBE`s the target before COPY INTO
/// (existence check + CSV cast types); without it the `DESCRIBE` 404s, the
/// loader concludes the table is missing, and takes the unmocked
/// create-from-file path.
async fn mount_describe_table_mock(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("DESCRIBE TABLE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-describe",
            "status": { "state": "SUCCEEDED" },
            "manifest": { "schema": { "columns": [
                {"name": "col_name", "type_name": "STRING", "position": 0},
                {"name": "data_type", "type_name": "STRING", "position": 1},
                {"name": "comment", "type_name": "STRING", "position": 2}
            ]}},
            "result": { "data_array": [["id", "bigint", null], ["name", "string", null]] }
        })))
        .mount(server)
        .await;
}

/// End-to-end: `DatabricksLoaderAdapter::load` parses `num_affected_rows`
/// from the COPY INTO response and surfaces it as `LoadResult.rows_loaded`.
#[tokio::test]
async fn test_loader_surfaces_num_affected_rows() {
    let server = MockServer::start().await;
    mount_describe_table_mock(&server).await;

    // Mock COPY INTO response: a single-row result set whose first column is
    // `num_affected_rows`. This matches Databricks' observed REST shape for
    // DML statements (including COPY INTO).
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("COPY INTO"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-copy-001",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "num_affected_rows", "type_name": "LONG", "position": 0},
                        {"name": "num_inserted_rows", "type_name": "LONG", "position": 1}
                    ]
                },
                "total_row_count": 1
            },
            "result": {
                "data_array": [["1234", "1234"]]
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let loader = DatabricksLoaderAdapter::new(connector);

    let source = LoadSource::CloudUri("s3://bucket/users.csv".into());
    let target = TableRef {
        catalog: "main".into(),
        schema: "raw".into(),
        table: "users".into(),
    };

    let result = loader
        .load(&source, &target, &LoadOptions::default())
        .await
        .unwrap();

    assert_eq!(
        result.rows_loaded, 1234,
        "loader should surface num_affected_rows from COPY INTO"
    );
}

/// Loader degrades gracefully when `num_affected_rows` isn't in the response:
/// the load still succeeds with `rows_loaded = 0` rather than erroring.
#[tokio::test]
async fn test_loader_missing_num_affected_rows() {
    let server = MockServer::start().await;
    mount_describe_table_mock(&server).await;

    // No manifest / no results — older API shapes or unexpected responses.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("COPY INTO"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-copy-002",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let loader = DatabricksLoaderAdapter::new(connector);

    let source = LoadSource::CloudUri("s3://bucket/users.csv".into());
    let target = TableRef {
        catalog: "main".into(),
        schema: "raw".into(),
        table: "users".into(),
    };

    let result = loader
        .load(&source, &target, &LoadOptions::default())
        .await
        .unwrap();

    assert_eq!(result.rows_loaded, 0);
}

// ---------------------------------------------------------------------------
// Local-file staging (Unity Catalog Volume + Files API)
// ---------------------------------------------------------------------------
//
// For a LOCAL file the loader can't hand Databricks a cloud URI — the file
// isn't visible to the warehouse. Instead it:
//   1. CREATE VOLUME IF NOT EXISTS <catalog>.<schema>.<volume>   (SQL)
//   2. PUT  /api/2.0/fs/files/<volume-path>?overwrite=true       (Files API)
//   3. COPY INTO ... FROM '/Volumes/.../<file>'                  (SQL)
//   4. DELETE /api/2.0/fs/files/<volume-path>                    (Files API)
// These tests pin that wire sequence: the upload request, the COPY-INTO-from-
// Volume SQL, and the post-load file cleanup.

/// Write `contents` to a uniquely-named file under the OS temp dir and return
/// its path. Avoids a `tempfile` dev-dep; caller removes it when done.
fn write_temp_file(contents: &[u8], ext: &str) -> std::path::PathBuf {
    use std::io::Write;
    let unique = format!(
        "rocky_db_loader_test_{}_{}.{ext}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let path = std::env::temp_dir().join(unique);
    let mut f = std::fs::File::create(&path).expect("create temp file");
    f.write_all(contents).expect("write temp file");
    path
}

/// Happy path: a local CSV is staged to a UC Volume and loaded.
///
/// Asserts the full sequence: CREATE VOLUME → Files API PUT (with the file
/// bytes in the body) → COPY INTO from the `/Volumes/...` path → Files API
/// DELETE cleanup. Each mock carries `.expect(1)`, so a missed or extra call
/// fails the test.
#[tokio::test]
async fn test_loader_local_file_stages_to_volume() {
    let server = MockServer::start().await;
    mount_describe_table_mock(&server).await;
    let file = write_temp_file(b"id,name\n1,alice\n2,bob\n", "csv");

    // 1. CREATE VOLUME IF NOT EXISTS main.raw.rocky_staging
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains(
            "CREATE VOLUME IF NOT EXISTS main.raw.rocky_staging",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-vol",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    // 2. Files API upload — PUT under /Volumes/main/raw/rocky_staging/ with the
    //    file bytes as the body and overwrite=true.
    Mock::given(method("PUT"))
        .and(path_regex(
            r"^/api/2\.0/fs/files/Volumes/main/raw/rocky_staging/rocky_load_[0-9a-f]+\.csv$",
        ))
        .and(header("Authorization", "Bearer test-token"))
        .and(query_param("overwrite", "true"))
        .and(body_string_contains("alice"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;

    // 3. COPY INTO ... FROM '/Volumes/.../<file>'
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("COPY INTO main.raw.orders"))
        .and(body_string_contains(
            "FROM '/Volumes/main/raw/rocky_staging/rocky_load_",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-copy-local",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "num_affected_rows", "type_name": "LONG", "position": 0}
                    ]
                },
                "total_row_count": 1
            },
            "result": { "data_array": [["2"]] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    // 4. Files API cleanup — DELETE the staged file.
    Mock::given(method("DELETE"))
        .and(path_regex(
            r"^/api/2\.0/fs/files/Volumes/main/raw/rocky_staging/rocky_load_[0-9a-f]+\.csv$",
        ))
        .and(header("Authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let loader = DatabricksLoaderAdapter::new(connector);

    let source = LoadSource::LocalFile(file.clone());
    let target = TableRef {
        catalog: "main".into(),
        schema: "raw".into(),
        table: "orders".into(),
    };

    let result = loader
        .load(&source, &target, &LoadOptions::default())
        .await
        .expect("local-file load should succeed");

    let _ = std::fs::remove_file(&file);

    assert_eq!(result.rows_loaded, 2, "should surface num_affected_rows");
    assert!(
        result.bytes_read > 0,
        "local-file load should report the on-disk byte count"
    );
    // `.expect(1)` on every mock asserts the full CREATE→PUT→COPY→DELETE sequence.
    server.verify().await;
}

/// A configured staging-volume name flows into both the CREATE VOLUME DDL and
/// the `/Volumes/.../` upload + COPY paths.
#[tokio::test]
async fn test_loader_local_file_custom_volume_name() {
    let server = MockServer::start().await;
    mount_describe_table_mock(&server).await;
    let file = write_temp_file(b"col\nv\n", "csv");

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains(
            "CREATE VOLUME IF NOT EXISTS main.raw.hc_custom_stage",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-vol",
            "status": { "state": "SUCCEEDED" }, "manifest": null, "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path_regex(
            r"^/api/2\.0/fs/files/Volumes/main/raw/hc_custom_stage/rocky_load_[0-9a-f]+\.csv$",
        ))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains(
            "FROM '/Volumes/main/raw/hc_custom_stage/rocky_load_",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-copy", "status": { "state": "SUCCEEDED" },
            "manifest": { "schema": { "columns": [
                {"name": "num_affected_rows", "type_name": "LONG", "position": 0}
            ]}, "total_row_count": 1 },
            "result": { "data_array": [["1"]] }
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(
            r"^/api/2\.0/fs/files/Volumes/main/raw/hc_custom_stage/rocky_load_[0-9a-f]+\.csv$",
        ))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let loader = DatabricksLoaderAdapter::new(connector).with_staging_volume("hc_custom_stage");

    let target = TableRef {
        catalog: "main".into(),
        schema: "raw".into(),
        table: "orders".into(),
    };
    let result = loader
        .load(
            &LoadSource::LocalFile(file.clone()),
            &target,
            &LoadOptions::default(),
        )
        .await
        .expect("custom-volume local load should succeed");
    let _ = std::fs::remove_file(&file);
    assert_eq!(result.rows_loaded, 1);
    server.verify().await;
}

/// COPY INTO failure still cleans up the staged file — the DELETE fires even
/// when the COPY errors, and the load surfaces the error.
#[tokio::test]
async fn test_loader_local_file_cleans_up_on_copy_failure() {
    let server = MockServer::start().await;
    mount_describe_table_mock(&server).await;
    let file = write_temp_file(b"id\n1\n", "csv");

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("CREATE VOLUME IF NOT EXISTS"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-vol",
            "status": { "state": "SUCCEEDED" }, "manifest": null, "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path_regex(r"^/api/2\.0/fs/files/Volumes/.*"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    // COPY INTO fails.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("COPY INTO"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-copy-fail",
            "status": {
                "state": "FAILED",
                "error": { "error_code": "COPY_INTO_SOURCE_FILE_FORMAT_ERROR", "message": "bad data" }
            },
            "manifest": null, "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;
    // Cleanup DELETE must still fire after the failed COPY.
    Mock::given(method("DELETE"))
        .and(path_regex(r"^/api/2\.0/fs/files/Volumes/.*"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let loader = DatabricksLoaderAdapter::new(connector);
    let target = TableRef {
        catalog: "main".into(),
        schema: "raw".into(),
        table: "orders".into(),
    };

    let err = loader
        .load(
            &LoadSource::LocalFile(file.clone()),
            &target,
            &LoadOptions::default(),
        )
        .await
        .expect_err("COPY INTO failure should surface as Err");
    let _ = std::fs::remove_file(&file);
    assert!(
        err.to_string().to_lowercase().contains("bad data")
            || err.to_string().to_lowercase().contains("copy"),
        "error should carry COPY context, got: {err}"
    );
    // `.expect(1)` on the DELETE mock proves cleanup ran despite the failure.
    server.verify().await;
}

/// Upload (Files API PUT) failure aborts before COPY INTO, still attempts a
/// best-effort cleanup DELETE, and surfaces the upload error.
#[tokio::test]
async fn test_loader_local_file_upload_failure_aborts_before_copy() {
    let server = MockServer::start().await;
    let file = write_temp_file(b"id\n1\n", "csv");

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("CREATE VOLUME IF NOT EXISTS"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-vol",
            "status": { "state": "SUCCEEDED" }, "manifest": null, "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;
    // Upload returns 403 (e.g. no write privilege on the volume).
    Mock::given(method("PUT"))
        .and(path_regex(r"^/api/2\.0/fs/files/Volumes/.*"))
        .respond_with(ResponseTemplate::new(403).set_body_string("PERMISSION_DENIED"))
        .expect(1)
        .mount(&server)
        .await;
    // Best-effort cleanup DELETE after the failed upload — 404 (nothing was
    // written) is treated as success by the connector.
    Mock::given(method("DELETE"))
        .and(path_regex(r"^/api/2\.0/fs/files/Volumes/.*"))
        .respond_with(ResponseTemplate::new(404).set_body_string("NOT_FOUND"))
        .expect(1)
        .mount(&server)
        .await;
    // No COPY INTO mock mounted — a COPY call would surface as an unmatched
    // request and fail the test, proving the upload failure aborts first.

    let connector = Arc::new(test_connector(&server));
    let loader = DatabricksLoaderAdapter::new(connector);
    let target = TableRef {
        catalog: "main".into(),
        schema: "raw".into(),
        table: "orders".into(),
    };

    let err = loader
        .load(
            &LoadSource::LocalFile(file.clone()),
            &target,
            &LoadOptions::default(),
        )
        .await
        .expect_err("upload failure should surface as Err");
    let _ = std::fs::remove_file(&file);
    assert!(
        err.to_string().to_lowercase().contains("upload")
            || err.to_string().contains("403")
            || err.to_string().contains("PERMISSION_DENIED"),
        "error should carry upload context, got: {err}"
    );
    server.verify().await;
}

/// Bearer token is sent correctly in the Authorization header.
#[tokio::test]
async fn test_bearer_token_sent() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(header("Authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-auth",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    connector.execute_statement("SELECT 1").await.unwrap();
    // If the header didn't match, the mock would not have responded with 200
}

// ---------------------------------------------------------------------------
// Workspace-binding reconcile (Unity Catalog)
// ---------------------------------------------------------------------------
//
// Unity Catalog workspace bindings control *which Databricks workspaces a
// catalog is visible in*, distinct from *who within a workspace can read or
// write it*. Rocky treats the desired binding set as declarative state and
// reconciles current-vs-desired alongside grants — these tests cover the
// list / add / remove / access-level-change paths against a wiremock'd UC
// REST API.

fn test_workspace_mgr(server: &MockServer) -> rocky_databricks::workspace::WorkspaceManager {
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .unwrap();
    rocky_databricks::workspace::WorkspaceManager::new("test.databricks.com".into(), auth)
        .with_base_url(server.uri())
}

/// `list_workspace_bindings` returns the current bindings from the UC API.
#[tokio::test]
async fn test_list_workspace_bindings_parses_api_response() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/bindings/catalog/my_catalog"))
        .and(header("Authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "bindings": [
                { "workspace_id": 100, "binding_type": "BINDING_TYPE_READ_WRITE" },
                { "workspace_id": 200, "binding_type": "BINDING_TYPE_READ_ONLY" }
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let ws_mgr = test_workspace_mgr(&server);
    let bindings = ws_mgr.get_bindings("my_catalog").await.unwrap();

    assert_eq!(bindings.len(), 2);
    assert_eq!(bindings[0].workspace_id, 100);
    assert_eq!(
        bindings[0].binding_type.as_deref(),
        Some("BINDING_TYPE_READ_WRITE")
    );
    assert_eq!(bindings[1].workspace_id, 200);
    assert_eq!(
        bindings[1].binding_type.as_deref(),
        Some("BINDING_TYPE_READ_ONLY")
    );
}

/// `update_bindings` posts a single PATCH with add + remove payloads, so the
/// reconcile apply is one API call even with many deltas.
#[tokio::test]
async fn test_update_bindings_single_patch_for_add_and_remove() {
    use rocky_databricks::workspace::WorkspaceBinding;
    use wiremock::matchers::body_partial_json;

    let server = MockServer::start().await;

    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/bindings/catalog/my_catalog"))
        .and(header("Authorization", "Bearer test-token"))
        .and(body_partial_json(serde_json::json!({
            "add": [{"workspace_id": 300, "binding_type": "BINDING_TYPE_READ_ONLY"}],
            "remove": [{"workspace_id": 400}]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .expect(1)
        .mount(&server)
        .await;

    let ws_mgr = test_workspace_mgr(&server);
    ws_mgr
        .update_bindings(
            "my_catalog",
            vec![WorkspaceBinding {
                workspace_id: 300,
                binding_type: Some("BINDING_TYPE_READ_ONLY".into()),
            }],
            vec![WorkspaceBinding {
                workspace_id: 400,
                binding_type: None,
            }],
        )
        .await
        .unwrap();
    // Mock `.expect(1)` would panic at drop if the PATCH wasn't called exactly once.
}

/// Combined reconcile pass: `PermissionManager::reconcile_access` diffs grants
/// and bindings together and applies both in one flow. Verifies the unified
/// plan delta with current grants + current bindings mocked separately from
/// the desired state.
#[tokio::test]
async fn test_reconcile_access_combined_grants_and_bindings() {
    use rocky_databricks::permissions::{PermissionManager, WorkspaceBindingDesired};
    use rocky_ir::{Grant, GrantTarget, Permission};

    let server = MockServer::start().await;

    // SHOW GRANTS returns no current grants → desired grant is a pure add.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("SHOW GRANTS"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-show",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": { "columns": [
                    {"name": "Principal", "type_name": "STRING", "position": 0},
                    {"name": "ActionType", "type_name": "STRING", "position": 1},
                    {"name": "ObjectType", "type_name": "STRING", "position": 2},
                    {"name": "ObjectKey", "type_name": "STRING", "position": 3}
                ]},
                "total_row_count": 0
            },
            "result": { "data_array": [] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    // GRANT apply — succeeds with an empty statement body.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("GRANT BROWSE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-grant",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    // GET bindings — current state has workspace 3 (READ_WRITE).
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/bindings/catalog/my_catalog"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "bindings": [
                { "workspace_id": 3, "binding_type": "BINDING_TYPE_READ_WRITE" }
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    // PATCH bindings — desired adds workspace 2, removes workspace 3.
    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/bindings/catalog/my_catalog"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .expect(1)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let ws_mgr = test_workspace_mgr(&server);
    let perm_mgr = PermissionManager::new(&connector);

    let desired_grants = vec![Grant {
        principal: "engineers".into(),
        permission: Permission::Browse,
        target: GrantTarget::Catalog("my_catalog".into()),
    }];
    let desired_bindings = vec![WorkspaceBindingDesired {
        workspace_id: 2,
        binding_type: "BINDING_TYPE_READ_ONLY".into(),
    }];

    let diff = perm_mgr
        .reconcile_access(
            &desired_grants,
            &GrantTarget::Catalog("my_catalog".into()),
            Some(&ws_mgr),
            &desired_bindings,
        )
        .await
        .expect("combined reconcile should succeed");

    // Grants: empty current → one add, nothing revoked.
    assert_eq!(diff.permissions.grants_to_add.len(), 1);
    assert_eq!(diff.permissions.grants_to_add[0].principal, "engineers");
    assert!(diff.permissions.grants_to_revoke.is_empty());

    // Bindings: desired {2}, current {3} → add 2, remove 3.
    assert_eq!(diff.bindings.bindings_to_add.len(), 1);
    assert_eq!(diff.bindings.bindings_to_add[0].workspace_id, 2);
    assert_eq!(
        diff.bindings.bindings_to_add[0].binding_type,
        "BINDING_TYPE_READ_ONLY"
    );
    assert_eq!(diff.bindings.bindings_to_remove.len(), 1);
    assert_eq!(diff.bindings.bindings_to_remove[0].workspace_id, 3);
}

/// Build a `ScimClient` pointing at the given wiremock server. Mirrors
/// [`test_connector`] for the SQL side — same auth shape, same base-URL
/// override pattern.
fn test_scim_client(server: &MockServer) -> rocky_databricks::scim::ScimClient {
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .unwrap();
    rocky_databricks::scim::ScimClient::new("test.databricks.com".into(), auth)
        .with_base_url(server.uri())
}

/// `ScimClient::create_group` happy path — mock returns 201 with the
/// freshly-created group; assert the request body carries `displayName`
/// and the required SCIM 2.0 `schemas` envelope.
#[tokio::test]
async fn test_scim_create_group_happy_path() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/preview/scim/v2/Groups"))
        .and(header("Authorization", "Bearer test-token"))
        .and(body_string_contains(
            "\"displayName\":\"rocky_role_reader\"",
        ))
        .and(body_string_contains(
            "urn:ietf:params:scim:schemas:core:2.0:Group",
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
            "id": "grp-001",
            "displayName": "rocky_role_reader",
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let client = test_scim_client(&server);
    let group = client
        .create_group("rocky_role_reader")
        .await
        .expect("create_group should succeed on 201");
    assert_eq!(group.id, "grp-001");
    assert_eq!(group.display_name, "rocky_role_reader");
}

/// `ScimClient::create_group` is idempotent — on 409 Conflict it falls
/// back to the GET-by-displayName lookup and returns the existing
/// group ID rather than erroring.
#[tokio::test]
async fn test_scim_create_group_idempotent_on_409() {
    let server = MockServer::start().await;

    // First POST → 409 Conflict.
    Mock::given(method("POST"))
        .and(path("/api/2.0/preview/scim/v2/Groups"))
        .respond_with(ResponseTemplate::new(409).set_body_string("Group already exists"))
        .expect(1)
        .mount(&server)
        .await;

    // Second GET filter → returns the existing group.
    Mock::given(method("GET"))
        .and(path("/api/2.0/preview/scim/v2/Groups"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "totalResults": 1,
            "Resources": [
                {"id": "existing-001", "displayName": "rocky_role_admin"}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let client = test_scim_client(&server);
    let group = client
        .create_group("rocky_role_admin")
        .await
        .expect("409 → GET fallback should resolve to the existing group");
    assert_eq!(group.id, "existing-001");
    assert_eq!(group.display_name, "rocky_role_admin");
}

/// End-to-end reconcile: 2 roles × 2 catalogs with varied permissions.
///
/// Expected wire traffic:
/// - 2× `POST /api/2.0/preview/scim/v2/Groups` (one per role, catalog-
///   independent; idempotent on repeat but one per reconcile run).
/// - Per-catalog SQL GRANT statements via `/api/2.0/sql/statements`:
///   - reader has `[Select]`       → 1 perm × 2 catalogs = 2 GRANTs
///   - admin  has `[Select, Manage]` → 2 perms × 2 catalogs = 4 GRANTs
///   Total: 6 `POST /api/2.0/sql/statements`.
#[tokio::test]
async fn test_reconcile_role_graph_end_to_end_scim_plus_grants() {
    use rocky_core::traits::GovernanceAdapter as _;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::{Permission, ResolvedRole};
    use std::collections::BTreeMap;

    let server = MockServer::start().await;

    // Role 1 SCIM create.
    Mock::given(method("POST"))
        .and(path("/api/2.0/preview/scim/v2/Groups"))
        .and(body_string_contains(
            "\"displayName\":\"rocky_role_reader\"",
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
            "id": "grp-reader",
            "displayName": "rocky_role_reader"
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Role 2 SCIM create.
    Mock::given(method("POST"))
        .and(path("/api/2.0/preview/scim/v2/Groups"))
        .and(body_string_contains("\"displayName\":\"rocky_role_admin\""))
        .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
            "id": "grp-admin",
            "displayName": "rocky_role_admin"
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Catch-all for every GRANT statement — wiremock counts them.
    // We assert the exact total (6) below.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("GRANT"))
        .and(body_string_contains("ON CATALOG"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "grant-stmt",
            "status": {"state": "SUCCEEDED"}
        })))
        .expect(6)
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let adapter = DatabricksGovernanceAdapter::without_workspace(Arc::new(connector))
        .with_scim_client(test_scim_client(&server));

    let mut roles: BTreeMap<String, ResolvedRole> = BTreeMap::new();
    roles.insert(
        "reader".into(),
        ResolvedRole {
            name: "reader".into(),
            flattened_permissions: vec![Permission::Select],
            inherits_from: vec![],
        },
    );
    roles.insert(
        "admin".into(),
        ResolvedRole {
            name: "admin".into(),
            flattened_permissions: vec![Permission::Select, Permission::Manage],
            inherits_from: vec!["reader".into()],
        },
    );

    let catalogs: Vec<&str> = vec!["acme_warehouse", "beta_warehouse"];
    adapter
        .reconcile_role_graph(&roles, &catalogs)
        .await
        .expect("reconcile should succeed — 2 SCIM creates + 6 GRANTs");

    // wiremock's `.expect(N)` fires on drop if the call-count doesn't
    // match; explicit `verify()` for clarity.
    server.verify().await;
}

/// Empty `catalogs` slice: SCIM group creation still fires (groups are
/// a workspace-level concept, independent of any catalog), but zero
/// GRANTs are emitted. Pins the documented "empty catalogs is valid"
/// behaviour.
#[tokio::test]
async fn test_reconcile_role_graph_empty_catalogs_still_creates_groups() {
    use rocky_core::traits::GovernanceAdapter as _;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::{Permission, ResolvedRole};
    use std::collections::BTreeMap;

    let server = MockServer::start().await;

    // One SCIM POST expected.
    Mock::given(method("POST"))
        .and(path("/api/2.0/preview/scim/v2/Groups"))
        .and(body_string_contains(
            "\"displayName\":\"rocky_role_reader\"",
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
            "id": "grp-reader",
            "displayName": "rocky_role_reader"
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Any SQL statement call would be a bug — no mocks mounted; a
    // wiremock "unmatched request" would surface it.

    let connector = test_connector(&server);
    let adapter = DatabricksGovernanceAdapter::without_workspace(Arc::new(connector))
        .with_scim_client(test_scim_client(&server));

    let mut roles: BTreeMap<String, ResolvedRole> = BTreeMap::new();
    roles.insert(
        "reader".into(),
        ResolvedRole {
            name: "reader".into(),
            flattened_permissions: vec![Permission::Select],
            inherits_from: vec![],
        },
    );

    adapter
        .reconcile_role_graph(&roles, &[])
        .await
        .expect("empty catalogs is valid — group still created");

    server.verify().await;
}

/// Empty role graph is a no-op — neither SCIM nor SQL endpoints are
/// touched. Early-return path through the trait dispatch.
#[tokio::test]
async fn test_reconcile_role_graph_empty_is_ok() {
    use rocky_core::traits::GovernanceAdapter as _;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::ResolvedRole;
    use std::collections::BTreeMap;

    let server = MockServer::start().await;
    // Intentionally no mocks mounted — an empty role map should never
    // reach out to either SCIM or the SQL statements endpoint.
    let connector = test_connector(&server);
    let adapter = DatabricksGovernanceAdapter::without_workspace(Arc::new(connector));

    let empty: BTreeMap<String, ResolvedRole> = BTreeMap::new();
    adapter
        .reconcile_role_graph(&empty, &[])
        .await
        .expect("empty role graph should be a no-op");
}

/// Back-compat: the `without_workspace` constructor (no SCIM client
/// configured) falls back to log-only behaviour, same as the v1
/// reconciler. No HTTP traffic should fire.
#[tokio::test]
async fn test_reconcile_role_graph_log_only_without_scim() {
    use rocky_core::traits::GovernanceAdapter as _;
    use rocky_databricks::governance::{DatabricksGovernanceAdapter, role_group_name};
    use rocky_ir::{Permission, ResolvedRole};
    use std::collections::BTreeMap;

    let server = MockServer::start().await;
    // No mocks mounted; log-only fallback must not hit the network.
    let connector = test_connector(&server);
    let adapter = DatabricksGovernanceAdapter::without_workspace(Arc::new(connector));

    let mut roles: BTreeMap<String, ResolvedRole> = BTreeMap::new();
    roles.insert(
        "reader".into(),
        ResolvedRole {
            name: "reader".into(),
            flattened_permissions: vec![Permission::UseCatalog, Permission::Select],
            inherits_from: vec![],
        },
    );

    adapter
        .reconcile_role_graph(&roles, &["cat"])
        .await
        .expect("log-only fallback should succeed without network calls");

    // Naming-convention assertion — pins the public contract across
    // refactors of the reconciler helper.
    assert_eq!(role_group_name("reader"), "rocky_role_reader");
}

// ---------------------------------------------------------------------------
// Retention policy (Wave C-2)
// ---------------------------------------------------------------------------

/// `apply_retention_policy` translates a RetentionPolicy into the paired
/// Delta TBLPROPERTIES and executes a single ALTER TABLE.
#[tokio::test]
async fn test_apply_retention_policy_emits_paired_tblproperties() {
    use rocky_core::retention::RetentionPolicy;
    use rocky_core::traits::GovernanceAdapter;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("ALTER TABLE warehouse.silver.events"))
        .and(body_string_contains(
            "'delta.logRetentionDuration' = '90 days'",
        ))
        .and(body_string_contains(
            "'delta.deletedFileRetentionDuration' = '90 days'",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-retention-90",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "silver".into(),
        table: "events".into(),
    };
    governance
        .apply_retention_policy(&table, &RetentionPolicy { duration_days: 90 })
        .await
        .expect("apply_retention_policy should succeed");
}

/// A `"1y"` (365 days) retention value flows through to the same DDL
/// shape — adapters never see the raw string.
#[tokio::test]
async fn test_apply_retention_policy_year_equivalent_emits_days() {
    use rocky_core::retention::RetentionPolicy;
    use rocky_core::traits::GovernanceAdapter;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("'365 days'"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-retention-365",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "gold".into(),
        table: "archive".into(),
    };
    governance
        .apply_retention_policy(&table, &RetentionPolicy { duration_days: 365 })
        .await
        .unwrap();
}

// ---------------------------------------------------------------------------
// Column tags + masking policy (Wave A — #241 follow-up)
// ---------------------------------------------------------------------------
//
// `apply_column_tags` and `apply_masking_policy` have SQL-generation unit
// coverage in `rocky_core::catalog` and `rocky_core::masking`, but the REST
// path through `DatabricksGovernanceAdapter` into the SQL Statement
// Execution API was wiremock-gapped. These tests pin the REST-level
// contract: request count, per-request body shape, and the iteration
// strategy (one statement per column / per distinct strategy).

/// Happy path: one `ALTER TABLE ... ALTER COLUMN ... SET TAGS (...)` per
/// column — `apply_column_tags` iterates because Unity Catalog rejects
/// multi-column tag DDL in a single statement.
#[tokio::test]
async fn test_apply_column_tags_fires_one_request_per_column() {
    use rocky_core::traits::GovernanceAdapter;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::TableRef;
    use std::collections::BTreeMap;

    let server = MockServer::start().await;

    // One mock per column — each matches the column name in the body and
    // carries its own `.expect(1)` so drift in either direction fails the
    // test (missed column → unsatisfied expect; extra column → unmatched
    // request panic).
    for column in ["email", "phone", "ssn"] {
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_string_contains("ALTER COLUMN"))
            .and(body_string_contains(column))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "statement_id": format!("stmt-tag-{column}"),
                "status": { "state": "SUCCEEDED" },
                "manifest": null,
                "result": null,
            })))
            .expect(1)
            .mount(&server)
            .await;
    }

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "silver".into(),
        table: "users".into(),
    };

    // Each column gets a distinct classification tag so we can verify the
    // per-column tags_clause makes it into the right request body.
    let mut column_tags: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    column_tags.insert(
        "email".into(),
        BTreeMap::from([("classification".into(), "pii".into())]),
    );
    column_tags.insert(
        "phone".into(),
        BTreeMap::from([("classification".into(), "contact".into())]),
    );
    column_tags.insert(
        "ssn".into(),
        BTreeMap::from([("classification".into(), "sensitive".into())]),
    );

    governance
        .apply_column_tags(&table, &column_tags)
        .await
        .expect("apply_column_tags happy path should succeed");
}

/// Partial failure: columns 1 + 2 succeed, column 3 returns FAILED. The
/// adapter short-circuits via `?` on the third column and surfaces the
/// error; since BTreeMap iterates in sorted order, `col_aaa` + `col_bbb`
/// succeed before `col_zzz` fails. No column fires beyond the failure
/// because the `?` on `set_column_tags` returns immediately.
#[tokio::test]
async fn test_apply_column_tags_short_circuits_on_column_failure() {
    use rocky_core::traits::GovernanceAdapter;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::TableRef;
    use std::collections::BTreeMap;

    let server = MockServer::start().await;

    // col_aaa + col_bbb succeed.
    for column in ["col_aaa", "col_bbb"] {
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_string_contains(column))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "statement_id": format!("stmt-tag-{column}"),
                "status": { "state": "SUCCEEDED" },
                "manifest": null,
                "result": null,
            })))
            .expect(1)
            .mount(&server)
            .await;
    }

    // col_zzz returns FAILED — the connector maps SUCCEEDED/FAILED based
    // on the response `status.state`.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("col_zzz"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-tag-col_zzz",
            "status": {
                "state": "FAILED",
                "error": {
                    "error_code": "PERMISSION_DENIED",
                    "message": "cannot set tags on column col_zzz"
                }
            },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "silver".into(),
        table: "users".into(),
    };

    let mut column_tags: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    column_tags.insert(
        "col_aaa".into(),
        BTreeMap::from([("classification".into(), "ok".into())]),
    );
    column_tags.insert(
        "col_bbb".into(),
        BTreeMap::from([("classification".into(), "ok".into())]),
    );
    column_tags.insert(
        "col_zzz".into(),
        BTreeMap::from([("classification".into(), "fails".into())]),
    );

    let err = governance
        .apply_column_tags(&table, &column_tags)
        .await
        .expect_err("column 3 failure should surface as Err");
    assert!(
        err.to_string().to_lowercase().contains("col_zzz")
            || err.to_string().to_lowercase().contains("permission_denied")
            || err.to_string().to_lowercase().contains("cannot set tags"),
        "error should carry context about the failing column, got: {err}"
    );
    // The `.expect(1)` on every mock guarantees the adapter reached col_zzz
    // (no short-circuit before column 3) and did not re-fire col_aaa / col_bbb.
}

/// Happy path for `apply_masking_policy`: two columns with distinct
/// strategies (Hash + Redact) produce four requests total — Pass 1 fires
/// one `CREATE OR REPLACE FUNCTION` per **distinct strategy** (not per
/// column), Pass 2 fires one `ALTER TABLE ... SET MASK` per column.
///
/// Note: the impl emits `CREATE OR REPLACE FUNCTION ... RETURN <expr>` and
/// `ALTER TABLE ... ALTER COLUMN ... SET MASK <fn>` — not `CREATE MASK` /
/// `SET MASKING POLICY`. See `rocky_core::masking` for the exact shapes.
#[tokio::test]
async fn test_apply_masking_policy_happy_path_hash_plus_redact() {
    use rocky_core::traits::{GovernanceAdapter, MaskingPolicy};
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::MaskStrategy;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    // Pass 1: one CREATE FUNCTION per distinct strategy.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("CREATE OR REPLACE FUNCTION"))
        .and(body_string_contains("rocky_mask_hash_prod"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-hash",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("CREATE OR REPLACE FUNCTION"))
        .and(body_string_contains("rocky_mask_redact_prod"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-redact",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Pass 2: one SET MASK per column, binding the column to the correct
    // strategy function.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("ALTER COLUMN `email`"))
        .and(body_string_contains("SET MASK"))
        .and(body_string_contains("rocky_mask_hash_prod"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-bind-email",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("ALTER COLUMN `phone`"))
        .and(body_string_contains("SET MASK"))
        .and(body_string_contains("rocky_mask_redact_prod"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-bind-phone",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "silver".into(),
        table: "customers".into(),
    };

    let mut policy = MaskingPolicy::default();
    policy
        .column_strategies
        .insert("email".into(), MaskStrategy::Hash);
    policy
        .column_strategies
        .insert("phone".into(), MaskStrategy::Redact);

    governance
        .apply_masking_policy(&table, &policy, "prod")
        .await
        .expect("apply_masking_policy happy path should succeed");
}

/// `MaskStrategy::None` mixed with a non-None strategy emits `DROP MASK`
/// for the None column — it is NOT a skip. The adapter's contract (see
/// `apply_masking_policy` Pass 2 in `governance.rs`) is: None overrides a
/// prior mask by explicitly clearing it. For a policy of {None, Hash},
/// the request count is:
///
/// - Pass 1: 1 `CREATE OR REPLACE FUNCTION` for Hash (None is filtered out
///   of `distinct_strategies`).
/// - Pass 2: 1 `DROP MASK` for the None column + 1 `SET MASK` for Hash.
///
/// Total = 3 requests. This is a deliberate departure from "skip None
/// entirely" — documenting that here so a future reader doesn't file a
/// bug against the drop.
#[tokio::test]
async fn test_apply_masking_policy_none_emits_drop_mask_to_clear_prior_state() {
    use rocky_core::traits::{GovernanceAdapter, MaskingPolicy};
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::MaskStrategy;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    // Pass 1: CREATE FUNCTION fires only for Hash (distinct_strategies
    // filters MaskStrategy::None out).
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("CREATE OR REPLACE FUNCTION"))
        .and(body_string_contains("rocky_mask_hash_prod"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-hash",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Pass 2a: DROP MASK for the None column.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("ALTER COLUMN `cleared`"))
        .and(body_string_contains("DROP MASK"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-drop-cleared",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    // Pass 2b: SET MASK for the Hash column.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("ALTER COLUMN `secret`"))
        .and(body_string_contains("SET MASK"))
        .and(body_string_contains("rocky_mask_hash_prod"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-bind-secret",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "silver".into(),
        table: "customers".into(),
    };

    let mut policy = MaskingPolicy::default();
    policy
        .column_strategies
        .insert("cleared".into(), MaskStrategy::None);
    policy
        .column_strategies
        .insert("secret".into(), MaskStrategy::Hash);

    governance
        .apply_masking_policy(&table, &policy, "prod")
        .await
        .expect("mixed None+Hash policy should succeed");
}

/// SQL-injection guard: a column name with a character outside the
/// identifier allowlist (`^[a-zA-Z0-9_]+$`) is rejected by
/// `validate_identifier` inside `generate_set_mask_sql` — the Pass 2
/// helper in `rocky_core::masking`. Before reaching Pass 2, the adapter
/// fires Pass 1 (`CREATE OR REPLACE FUNCTION ...`), which only validates
/// catalog/schema/env (the column name is not interpolated into that
/// DDL). So for a bad column, the sequence is:
///
/// 1. Pass 1 `CREATE FUNCTION` — request fires successfully.
/// 2. Pass 2 `generate_set_mask_sql` — `validate_identifier("bad;col")`
///    returns `Err(ValidationError::InvalidIdentifier)` BEFORE any second
///    HTTP call.
///
/// The pinned contract: the bad column never appears in an outbound SQL
/// statement, and the adapter surfaces a validation error naming the
/// offending value. Pass 2 is strict-mode for the column identifier; it
/// does not get quoted/escaped and slip through.
#[tokio::test]
async fn test_apply_masking_policy_rejects_injection_in_column_identifier() {
    use rocky_core::traits::{GovernanceAdapter, MaskingPolicy};
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::MaskStrategy;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    // Pass 1 succeeds: CREATE FUNCTION doesn't use the column name.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("CREATE OR REPLACE FUNCTION"))
        .and(body_string_contains("rocky_mask_hash_prod"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-create-hash",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(1)
        .mount(&server)
        .await;

    // No mock for Pass 2 — validation must short-circuit before any
    // second request hits the mock server. Unmatched requests panic the
    // test, so reaching the REST layer with a bad identifier would fail
    // loudly.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("ALTER COLUMN"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "should-not-fire",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null,
        })))
        .expect(0)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "silver".into(),
        table: "customers".into(),
    };

    // Column name contains a semicolon — classic SQL-injection probe and
    // outside the `^[a-zA-Z0-9_]+$` identifier allowlist.
    let mut policy = MaskingPolicy::default();
    policy
        .column_strategies
        .insert("bad;col".into(), MaskStrategy::Hash);

    let err = governance
        .apply_masking_policy(&table, &policy, "prod")
        .await
        .expect_err("bad column identifier must be rejected by the validator");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("invalid") || msg.contains("identifier") || msg.contains("bad;col"),
        "validation error should name the identifier rule or bad value, got: {err}"
    );
}

/// Warehouse 400 on the ALTER (unknown property, unsupported table format,
/// etc.) propagates as an AdapterError so the runtime can warn!.
#[tokio::test]
async fn test_apply_retention_policy_propagates_api_error() {
    use rocky_core::retention::RetentionPolicy;
    use rocky_core::traits::GovernanceAdapter;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error_code": "INVALID_PARAMETER",
            "message": "retention duration out of range"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "w".into(),
        schema: "s".into(),
        table: "t".into(),
    };
    let err = governance
        .apply_retention_policy(&table, &RetentionPolicy { duration_days: 999 })
        .await
        .unwrap_err();
    // The AdapterError wraps the connector error; surface any signal we can.
    let msg = err.to_string();
    assert!(!msg.is_empty(), "AdapterError should not be empty: {msg}");
}

/// `read_retention_days` round-trips a `SHOW TBLPROPERTIES` call and
/// parses the Delta `"interval N days"` value form.
///
/// Expected round-trip: Rocky writes `'90 days'` via
/// `apply_retention_policy`; Delta reads it back as
/// `"interval 90 days"`. The parse collapses the difference.
#[tokio::test]
async fn test_read_retention_days_parses_interval_form() {
    use rocky_core::traits::GovernanceAdapter;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains(
            "SHOW TBLPROPERTIES warehouse.silver.events",
        ))
        .and(body_string_contains(
            "'delta.logRetentionDuration', 'delta.deletedFileRetentionDuration'",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-retention-probe",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        { "name": "key", "type_name": "STRING", "position": 0 },
                        { "name": "value", "type_name": "STRING", "position": 1 }
                    ]
                },
                "total_row_count": 2
            },
            "result": {
                "data_array": [
                    ["delta.logRetentionDuration", "interval 90 days"],
                    ["delta.deletedFileRetentionDuration", "interval 90 days"]
                ]
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "warehouse".into(),
        schema: "silver".into(),
        table: "events".into(),
    };
    let observed = governance
        .read_retention_days(&table)
        .await
        .expect("read_retention_days should succeed");
    assert_eq!(observed, Some(90));
}

/// When `SHOW TBLPROPERTIES` returns an empty rowset (e.g., a table with
/// no Delta retention overrides — the Rocky-writable default case), the
/// probe reports `Ok(None)` rather than faking an observation.
#[tokio::test]
async fn test_read_retention_days_empty_rows_returns_none() {
    use rocky_core::traits::GovernanceAdapter;
    use rocky_databricks::governance::DatabricksGovernanceAdapter;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-retention-empty",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        { "name": "key", "type_name": "STRING", "position": 0 },
                        { "name": "value", "type_name": "STRING", "position": 1 }
                    ]
                },
                "total_row_count": 0
            },
            "result": { "data_array": [] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let connector = Arc::new(test_connector(&server));
    let governance = DatabricksGovernanceAdapter::without_workspace(connector);
    let table = TableRef {
        catalog: "w".into(),
        schema: "s".into(),
        table: "t".into(),
    };
    assert_eq!(governance.read_retention_days(&table).await.unwrap(), None);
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
) -> DatabricksConnector {
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .unwrap();

    let config = ConnectorConfig {
        host: "test.databricks.com".into(),
        warehouse_id: "test-warehouse".into(),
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

    DatabricksConnector::new(config, auth).with_base_url(server.uri())
}

/// A sustained 429 storm must trip the per-connector circuit breaker. Five
/// 429-only calls (matching `circuit_breaker_threshold=5`, `max_retries=0`)
/// each surface as `ApiError(429)` and vote the breaker towards `Open`. The
/// sixth call short-circuits with `CircuitBreakerOpen` carrying the
/// configured cooldown — that cooldown is the warehouse-side mirror of
/// `FivetranError::CircuitOpen { cooldown_seconds }` and surfaces on
/// `TableErrorOutput.cooldown_seconds` for dagster-rocky to honour.
#[tokio::test]
async fn rate_limit_storm_trips_breaker() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    let connector = breaker_connector(&server, 5, 180);

    // Five 429-only calls vote `Remote` to the breaker; each surfaces as
    // ApiError(429) with no retry (max_retries=0).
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

    // Sixth call short-circuits — no HTTP, just the breaker projection.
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
                Some(180),
                "cooldown must mirror the configured recovery_timeout"
            );
        }
        other => panic!("expected CircuitBreakerOpen, got: {other:?}"),
    }
}

/// A burst below `circuit_breaker_threshold` must NOT trip the breaker.
/// Regression for the inverse property of the storm test — single bursts
/// stay absorbed by per-call retries / single-failure surfacing.
#[tokio::test]
async fn rate_limit_below_threshold_does_not_trip_breaker() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    let connector = breaker_connector(&server, 5, 180);

    // Four 429s — below threshold=5 — must each surface as ApiError(429),
    // never CircuitBreakerOpen.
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

/// Manual-reset-only breakers (no `circuit_breaker_recovery_timeout_secs`
/// configured) still trip on a storm, but `CircuitBreakerOpen.cooldown_seconds`
/// is `None` — dagster falls back to its `_FIVETRAN_QUOTA_COOLDOWN_DEFAULT_SECONDS`
/// constant in that case.
#[tokio::test]
async fn breaker_trip_without_recovery_timeout_emits_none_cooldown() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
        .mount(&server)
        .await;

    // Same shape as `breaker_connector` but with `recovery_timeout_secs = None`.
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .unwrap();
    let config = ConnectorConfig {
        host: "test.databricks.com".into(),
        warehouse_id: "test-warehouse".into(),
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
    let connector = DatabricksConnector::new(config, auth).with_base_url(server.uri());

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

/// #1926, through the production path. The unit test beside
/// `parse_row_count_rows` cannot see the call site, so it stays green if the
/// guard is reverted inside `execute_batch_row_counts`. This one does not.
///
/// Three tables, one readable count each — except `bad`, whose count cell is
/// a JSON null. `bad` must come back UNREADABLE with the reason (#1928), not
/// measured with 0, and the other two must be unaffected by it.
#[tokio::test]
async fn an_unreadable_batched_row_count_cell_is_unreadable_with_its_reason() {
    use rocky_core::traits::BatchReading;
    use rocky_databricks::batch::{BatchTableRef, execute_batch_row_counts};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-rowcount",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "c", "type_name": "STRING", "position": 0},
                        {"name": "s", "type_name": "STRING", "position": 1},
                        {"name": "t", "type_name": "STRING", "position": 2},
                        {"name": "cnt", "type_name": "LONG", "position": 3}
                    ]
                },
                "total_row_count": 3
            },
            "result": {
                "data_array": [
                    ["cat", "sch", "before", 11],
                    ["cat", "sch", "bad", null],
                    ["cat", "sch", "after", 22]
                ]
            }
        })))
        .mount(&server)
        .await;

    let tref = |table: &str| BatchTableRef {
        catalog: "cat".into(),
        schema: "sch".into(),
        table: table.into(),
    };
    let tables = vec![tref("before"), tref("bad"), tref("after")];

    let results = execute_batch_row_counts(&test_connector(&server), &tables)
        .await
        .expect("a readable response is not an error");

    let named: Vec<(&str, BatchReading<u64>)> = results
        .iter()
        .map(|r| (r.table.as_str(), r.count.clone()))
        .collect();

    // In row order, so the unreadable row neither truncates nor shifts the
    // ones that follow it.
    assert_eq!(
        named,
        vec![
            ("before", BatchReading::Readable(11)),
            (
                "bad",
                BatchReading::Unreadable(
                    "the row count cell was not a non-negative integer (got null)".to_string()
                )
            ),
            ("after", BatchReading::Readable(22)),
        ],
        "{named:?}"
    );
}

/// #1929. An unreadable freshness timestamp must become an UNREADABLE result
/// carrying the reason (#1928), so `run.rs` reports the table not evaluated
/// and the gate trips. It used to become `max_timestamp: None`, which the
/// consumer read as "empty table, emit no check" — so the check silently
/// vanished.
///
/// A genuine SQL NULL is the control: it must STILL be returned with `None`,
/// now beside the `COUNT(*)` that tells the consumer whether the table is
/// empty or holds rows with no value (#1930). A fix that omits both would
/// pass the unreadable half and break that one.
///
/// Drives `batch_freshness`, which crosses both collapse points: the cell
/// read in `batch.rs` and the timestamp parse in `adapter.rs`. The row shape
/// is the one `generate_batch_freshness_sql` produces, five columns with the
/// count at position 3 and the maximum at 4, every cell a string as the SQL
/// Statement API returns them; this is the only test that drives the READER
/// with that shape, so a reorder of the SELECT list fails here and not only
/// on the generator's string.
#[tokio::test]
async fn an_unreadable_freshness_timestamp_is_unreadable_and_a_null_is_kept() {
    use std::sync::Arc;

    use rocky_core::traits::{BatchCheckAdapter, BatchReading};
    use rocky_databricks::adapter::DatabricksBatchCheckAdapter;
    use rocky_ir::TableRef;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-freshness",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "c", "type_name": "STRING", "position": 0},
                        {"name": "s", "type_name": "STRING", "position": 1},
                        {"name": "t", "type_name": "STRING", "position": 2},
                        {"name": "n", "type_name": "LONG", "position": 3},
                        {"name": "max_ts", "type_name": "STRING", "position": 4}
                    ]
                },
                "total_row_count": 7
            },
            "result": {
                "data_array": [
                    ["cat", "sch", "good",          "2",    "2026-09-11 10:00:00"],
                    ["cat", "sch", "empty",         "0",    null],
                    ["cat", "sch", "rows_no_value", "3",    null],
                    ["cat", "sch", "unparsable",    "1",    "yesterday"],
                    ["cat", "sch", "nonstring",     "1",    12345],
                    ["cat", "sch", "badcount",      "many", null],
                    ["cat", "sch", "shortrow",      "1"]
                ]
            }
        })))
        .mount(&server)
        .await;

    let tref = |table: &str| TableRef {
        catalog: "cat".into(),
        schema: "sch".into(),
        table: table.into(),
    };
    let tables: Vec<TableRef> = [
        "good",
        "empty",
        "rows_no_value",
        "unparsable",
        "nonstring",
        "badcount",
        "shortrow",
    ]
    .iter()
    .map(|t| tref(t))
    .collect();

    let adapter = DatabricksBatchCheckAdapter::new(Arc::new(test_connector(&server)));
    let results = adapter
        .batch_freshness(&tables, "ts")
        .await
        .expect("a readable response is not an error");

    let named: Vec<(&str, bool, Option<u64>)> = results
        .iter()
        .filter_map(|r| match &r.reading {
            BatchReading::Readable(f) => Some((
                r.table.table.as_str(),
                f.max_timestamp.is_some(),
                f.row_count,
            )),
            BatchReading::Unreadable(_) => None,
        })
        .collect();
    let unreadable: Vec<(&str, &str)> = results
        .iter()
        .filter_map(|r| match &r.reading {
            BatchReading::Unreadable(reason) => Some((r.table.table.as_str(), reason.as_str())),
            BatchReading::Readable(_) => None,
        })
        .collect();

    // The control: a genuine SQL NULL must still be RETURNED carrying `None`,
    // with the count that says which NULL it is. Zero rows: no check.
    assert!(
        named.contains(&("empty", false, Some(0))),
        "a genuine NULL over an empty table must still be returned: {named:?}"
    );
    // Rows with no value: returned with the count, so the consumer reports
    // the table not evaluated instead of reading the NULL as empty (#1930).
    assert!(
        named.contains(&("rows_no_value", false, Some(3))),
        "a NULL over rows must be returned with its count: {named:?}"
    );

    // The measured one survives untouched, count included.
    assert!(
        named.contains(&("good", true, Some(2))),
        "a readable timestamp must still be measured: {named:?}"
    );
    assert_eq!(named.len(), 3, "only three rows are readable: {named:?}");

    // These four come back UNREADABLE with the cause, so run.rs reports them
    // not evaluated and says why (#1928). `badcount` is a count that does not
    // read as a number, which leaves its NULL unclassifiable.
    assert_eq!(
        unreadable,
        vec![
            (
                "unparsable",
                "the freshness timestamp \"yesterday\" would not parse"
            ),
            (
                "nonstring",
                "the freshness timestamp cell was not a string (got 12345)"
            ),
            (
                "badcount",
                "the freshness row count cell was not a non-negative integer (got \"many\")"
            ),
            ("shortrow", "the freshness row carried no timestamp cell"),
        ],
        "{unreadable:?}"
    );
}

/// RV1-P1b: `observed_table_version` sends `DESCRIBE HISTORY ... LIMIT 1`
/// with the validated table name and reads the `version` cell of the answer.
#[tokio::test]
async fn test_observed_table_version_reads_describe_history() {
    use rocky_core::traits::WarehouseAdapter;
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains(
            "DESCRIBE HISTORY main.marts.fct_orders LIMIT 1",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-history",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": "version", "type_name": "LONG", "position": 0},
                        {"name": "timestamp", "type_name": "TIMESTAMP", "position": 1},
                        {"name": "operation", "type_name": "STRING", "position": 2}
                    ]
                },
                "total_row_count": 1
            },
            "result": {
                "data_array": [["42", "2026-10-06T10:00:00.000Z", "CREATE OR REPLACE TABLE AS SELECT"]]
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let adapter =
        rocky_databricks::adapter::DatabricksWarehouseAdapter::new(test_connector(&server));
    let table = rocky_ir::TableRef {
        catalog: "main".into(),
        schema: "marts".into(),
        table: "fct_orders".into(),
    };
    let version = adapter.observed_table_version(&table).await.unwrap();
    assert_eq!(version, Some(42));
}

/// RV1-P1b: a failed `DESCRIBE HISTORY` (for example on a non-Delta table)
/// is an `Err`, never a made-up version. The runner turns it into
/// `observe_failed`.
#[tokio::test]
async fn test_observed_table_version_failure_is_an_error() {
    use rocky_core::traits::WarehouseAdapter;
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("DESCRIBE HISTORY"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-history-fail",
            "status": {
                "state": "FAILED",
                "error": {
                    "error_code": "DELTA_ONLY_OPERATION",
                    "message": "DESCRIBE HISTORY is only supported for Delta tables"
                }
            },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let adapter =
        rocky_databricks::adapter::DatabricksWarehouseAdapter::new(test_connector(&server));
    let table = rocky_ir::TableRef {
        catalog: "main".into(),
        schema: "marts".into(),
        table: "ice_orders".into(),
    };
    assert!(adapter.observed_table_version(&table).await.is_err());
}

/// RV1-P1b red-team fix: the optional version read makes ONE attempt. A
/// rate-limited answer is not retried and draws nothing from the run's
/// shared retry budget, so it cannot starve a later real write.
#[tokio::test]
async fn test_observed_table_version_never_retries_or_spends_the_budget() {
    use rocky_core::traits::WarehouseAdapter;
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("DESCRIBE HISTORY"))
        .respond_with(ResponseTemplate::new(429).set_body_string("slow down"))
        .expect(1)
        .mount(&server)
        .await;

    let budget = rocky_core::retry_budget::RetryBudget::new(2);
    let connector = test_connector_with_retries(&server, 3).with_retry_budget(budget.clone());
    let adapter = rocky_databricks::adapter::DatabricksWarehouseAdapter::new(connector);
    let table = rocky_ir::TableRef {
        catalog: "main".into(),
        schema: "marts".into(),
        table: "fct_orders".into(),
    };
    assert!(adapter.observed_table_version(&table).await.is_err());
    assert_eq!(
        budget.remaining(),
        Some(2),
        "the version read must not draw from the run's retry budget"
    );
    // `.expect(1)` on the mock asserts exactly one request on drop.
}

/// Wait until `adapter` lists at least one in-flight statement.
async fn wait_for_in_flight(
    adapter: &rocky_databricks::adapter::DatabricksWarehouseAdapter,
) -> Vec<rocky_core::statement_cancel::StatementHandle> {
    use rocky_core::traits::WarehouseAdapter;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let listed = adapter.in_flight_statements();
        if !listed.is_empty() {
            return listed;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the statement was never listed as in flight"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A forced exit cancels a statement still polling: the adapter lists it
/// while the poll runs, and `cancel_statement` sends the cancel request for
/// exactly that id. The statement goes through one connector and the cancel
/// through the adapter's own, sharing one in-flight list, as the registry
/// wires them.
#[tokio::test]
async fn test_in_flight_statement_is_listed_and_cancelled() {
    use rocky_core::statement_cancel::{CancelOutcome, InFlightStatements, StatementHandle};
    use rocky_core::traits::WarehouseAdapter;
    use rocky_databricks::adapter::DatabricksWarehouseAdapter;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-long",
            "status": { "state": "PENDING" },
            "manifest": null,
            "result": null
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-long"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-long",
            "status": { "state": "RUNNING" },
            "manifest": null,
            "result": null
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/stmt-long/cancel"))
        .and(header("Authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .expect(1)
        .mount(&server)
        .await;

    let in_flight = InFlightStatements::new();
    let running = test_connector(&server).with_in_flight(in_flight.clone());
    let adapter =
        DatabricksWarehouseAdapter::new(test_connector(&server).with_in_flight(in_flight));
    assert!(adapter.in_flight_statements().is_empty());

    let statement = tokio::spawn(async move { running.execute_statement("SELECT 1").await });
    let listed = wait_for_in_flight(&adapter).await;
    assert_eq!(listed, vec![StatementHandle::new("stmt-long")]);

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

/// A statement that reaches a terminal state leaves the in-flight list, and
/// one that completes inline is never listed.
#[tokio::test]
async fn test_finished_statement_leaves_in_flight_list() {
    use rocky_core::traits::WarehouseAdapter;
    use rocky_databricks::adapter::DatabricksWarehouseAdapter;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-poll",
            "status": { "state": "PENDING" },
            "manifest": null,
            "result": null
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-poll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-poll",
            "status": { "state": "SUCCEEDED" },
            "manifest": null,
            "result": null
        })))
        .mount(&server)
        .await;

    let adapter = DatabricksWarehouseAdapter::new(test_connector(&server));
    adapter.execute_statement("SELECT 1").await.unwrap();
    assert!(adapter.in_flight_statements().is_empty());
}

/// A connector with `timeout` as its deadline and `max_retries` retries,
/// with fast backoff and no circuit breaker.
fn deadline_connector(
    server: &MockServer,
    timeout: Duration,
    max_retries: u32,
) -> DatabricksConnector {
    let auth = Auth::from_config(AuthConfig {
        host: "test.databricks.com".into(),
        token: Some("test-token".into()),
        client_id: None,
        client_secret: None,
    })
    .unwrap();
    let config = ConnectorConfig {
        host: "test.databricks.com".into(),
        warehouse_id: "test-warehouse".into(),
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
    DatabricksConnector::new(config, auth).with_base_url(server.uri())
}

fn statement_state(id: &str, state: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "statement_id": id,
        "status": { "state": state },
        "manifest": null,
        "result": null
    }))
}

/// Mount the submit (exactly `submits` times) and the cancel (exactly
/// `cancels` times) of statement `id`.
async fn mount_submit_and_cancel(server: &MockServer, id: &str, submits: u64, cancels: u64) {
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(statement_state(id, "PENDING"))
        .expect(submits)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("/api/2.0/sql/statements/{id}/cancel")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .expect(cancels)
        .mount(server)
        .await;
}

/// #2768: the submit asks for no wait, so the id comes back at once and the
/// statement is listed in flight while its first poll is still open. A
/// forced exit can then cancel a statement in its first seconds.
#[tokio::test]
async fn test_submit_does_not_wait_and_lists_the_id_before_the_first_poll_ends() {
    use rocky_core::statement_cancel::StatementHandle;
    use rocky_core::traits::WarehouseAdapter;
    use rocky_databricks::adapter::DatabricksWarehouseAdapter;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(body_string_contains("\"wait_timeout\":\"0s\""))
        .respond_with(statement_state("stmt-young", "PENDING"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-young"))
        .respond_with(statement_state("stmt-young", "SUCCEEDED").set_delay(Duration::from_secs(1)))
        .mount(&server)
        .await;

    let adapter = Arc::new(DatabricksWarehouseAdapter::new(test_connector(&server)));
    let running = {
        let adapter = Arc::clone(&adapter);
        tokio::spawn(async move { adapter.execute_statement("SELECT 1").await })
    };
    let listed = wait_for_in_flight(&adapter).await;
    assert_eq!(listed, vec![StatementHandle::new("stmt-young")]);
    assert!(
        !running.is_finished(),
        "listed while the first poll is open"
    );
    running.await.unwrap().unwrap();
    assert!(adapter.in_flight_statements().is_empty());
}

/// #2768: the client deadline cancels the statement and does not resubmit
/// it, even with retries left. Before, the timeout counted as transient and
/// a duplicate statement was submitted while the first still ran.
#[tokio::test]
async fn test_client_deadline_cancels_and_does_not_resubmit() {
    let server = MockServer::start().await;
    mount_submit_and_cancel(&server, "stmt-slow", 1, 1).await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-slow"))
        .respond_with(statement_state("stmt-slow", "RUNNING"))
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_millis(700), 3);
    let err = connector
        .execute_statement("MERGE INTO t")
        .await
        .unwrap_err();
    match &err {
        ConnectorError::Abandoned { id, cancel, cause } => {
            assert_eq!(id, "stmt-slow");
            assert_eq!(
                *cancel,
                rocky_core::statement_cancel::AbandonCancel::Requested
            );
            assert!(matches!(**cause, ConnectorError::Timeout { .. }), "{cause}");
        }
        other => panic!("expected Abandoned, got {other}"),
    }
    assert!(connector.in_flight().snapshot().is_empty());
    // `.expect(1)` on the submit and the cancel mocks assert on drop.
}

/// #2768: a transient poll error polls the same statement again. It never
/// submits a second copy, and sends no cancel when the statement then ends.
#[tokio::test]
async fn test_transient_poll_error_polls_again_and_does_not_resubmit() {
    let server = MockServer::start().await;
    mount_submit_and_cancel(&server, "stmt-flaky", 1, 0).await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-flaky"))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .up_to_n_times(1)
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-flaky"))
        .respond_with(statement_state("stmt-flaky", "SUCCEEDED"))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_secs(30), 3);
    let id = connector.execute_statement("INSERT INTO t").await.unwrap();
    assert_eq!(id, "stmt-flaky");
}

/// #2768: a poll error that re-polling does not fix cancels the statement and
/// returns `Abandoned`. The submit is never repeated, and the run loop does
/// not retry it either.
#[tokio::test]
async fn test_poll_errors_that_persist_cancel_and_do_not_resubmit() {
    use rocky_core::failure_class::FailureClass;
    use rocky_core::traits::{AdapterError, WarehouseAdapter};

    let server = MockServer::start().await;
    mount_submit_and_cancel(&server, "stmt-lost", 1, 1).await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-lost"))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .expect(3)
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_secs(30), 2);
    let err = connector
        .execute_statement("INSERT INTO t")
        .await
        .unwrap_err();
    let ConnectorError::Abandoned { ref cause, .. } = err else {
        panic!("expected Abandoned, got {err}");
    };
    assert!(
        matches!(**cause, ConnectorError::ApiError { status: 503, .. }),
        "{cause}"
    );
    let adapter =
        rocky_databricks::adapter::DatabricksWarehouseAdapter::new(test_connector(&server));
    assert_eq!(
        adapter.classify_failure(&AdapterError::new(err)),
        FailureClass::Permanent,
        "a statement that may still run is never retried by the run loop"
    );
}

/// #2768: the single-attempt read cancels its statement when its own
/// timeout passes. Before, the future was dropped and the id was lost.
#[tokio::test]
async fn test_single_attempt_timeout_cancels_the_statement() {
    let server = MockServer::start().await;
    mount_submit_and_cancel(&server, "stmt-read", 1, 1).await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-read"))
        .respond_with(statement_state("stmt-read", "RUNNING"))
        .mount(&server)
        .await;

    let connector = test_connector(&server);
    let err = connector
        .execute_sql_single_attempt("DESCRIBE HISTORY t LIMIT 1", Duration::from_millis(700))
        .await
        .unwrap_err();
    assert!(
        matches!(err, ConnectorError::Abandoned { ref id, .. } if id == "stmt-read"),
        "{err}"
    );
}

/// #2768: a rate-limited poll (429) does not count as a failed poll, even
/// with no retries configured: the statement may still be running, and the
/// deadline bounds the wait. It is polled again, never cancelled.
#[tokio::test]
async fn test_rate_limited_polls_do_not_abandon_the_statement() {
    let server = MockServer::start().await;
    mount_submit_and_cancel(&server, "stmt-busy", 1, 0).await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-busy"))
        .respond_with(ResponseTemplate::new(429).set_body_string("slow down"))
        .up_to_n_times(3)
        .with_priority(1)
        .expect(3)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/stmt-busy"))
        .respond_with(statement_state("stmt-busy", "SUCCEEDED"))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;

    let connector = deadline_connector(&server, Duration::from_secs(30), 0);
    assert_eq!(
        connector.execute_statement("SELECT 1").await.unwrap(),
        "stmt-busy"
    );
}

/// Mocks a submit that answers `first`, then `then` on every later send, runs
/// one `INSERT` with one resend, and returns the terminal error.
async fn error_after_two_submits(
    first: ResponseTemplate,
    then: ResponseTemplate,
) -> ConnectorError {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(first)
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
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
        "statement_id": "stmt-late",
        "status": {"state": "FAILED", "error": {"error_code": "PARSE_ERROR", "message": "nope"}},
        "manifest": null,
        "result": null
    }))
    };
    let server = MockServer::start().await;
    let adapter =
        rocky_databricks::adapter::DatabricksWarehouseAdapter::new(test_connector(&server));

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
