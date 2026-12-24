//! Adapter registry: constructs and stores adapter instances from config.
//!
//! The registry parses `RockyConfig.adapters` and creates the appropriate
//! trait-object implementations, stored by name for pipeline resolution.

use rocky_core::env_string::ExposeOpt;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tracing::warn;

use crate::error_reporter;

/// The DuckDB extension settings of the project at `config_path`, for a
/// local connection that no registry adapter owns (`rocky test`, `rocky ci`,
/// `rocky replay --execute`, `rocky compile --with-seed`).
///
/// No file at `config_path` gives the defaults. A file that exists but does
/// not load is an error: the project may say `offline = true`, so the
/// connection must not guess.
///
/// # Errors
///
/// Returns an error when the config exists and cannot be loaded.
#[cfg(feature = "duckdb")]
pub fn duckdb_extensions_for(config_path: &Path) -> Result<rocky_duckdb::ExtensionOptions> {
    let config = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    Ok(duckdb_extensions_from(config.as_ref()))
}

/// [`duckdb_extensions_for`] for a config the caller already loaded.
#[cfg(feature = "duckdb")]
pub fn duckdb_extensions_from(config: Option<&RockyConfig>) -> rocky_duckdb::ExtensionOptions {
    config.map_or_else(rocky_duckdb::ExtensionOptions::default, |c| {
        rocky_duckdb::ExtensionOptions::from_adapters(c.adapters.values())
    })
}

use rocky_adapter_sdk::LoaderAdapter;
use rocky_core::adapter_capability::capability_for;
use rocky_core::config::{AdapterConfig, AdapterKind, RockyConfig};
use rocky_core::traits::{
    BatchCheckAdapter, DiscoveryAdapter, GovernanceAdapter, NoopGovernanceAdapter, WarehouseAdapter,
};

use rocky_catalog_core::GovernanceCatalogClient;
use rocky_databricks::UnityCatalogClient;
use rocky_databricks::adapter::{DatabricksBatchCheckAdapter, DatabricksWarehouseAdapter};
use rocky_databricks::auth::{Auth, AuthConfig};
use rocky_databricks::connector::{ConnectorConfig, DatabricksConnector};
use rocky_databricks::governance::DatabricksGovernanceAdapter;

#[cfg(feature = "duckdb")]
use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
#[cfg(feature = "duckdb")]
use rocky_duckdb::discovery::DuckDbDiscoveryAdapter;

use rocky_airbyte::adapter::AirbyteDiscoveryAdapter;
use rocky_airbyte::client::AirbyteClient;

use rocky_fivetran::adapter::FivetranDiscoveryAdapter;
use rocky_fivetran::client::FivetranClient;

use rocky_iceberg::IcebergCatalogClientAdapter;
use rocky_iceberg::adapter::IcebergDiscoveryAdapter;
use rocky_iceberg::client::IcebergCatalogClient;

use rocky_snowflake::adapter::SnowflakeWarehouseAdapter;
use rocky_snowflake::batch::SnowflakeBatchCheckAdapter;
use rocky_snowflake::connector::SnowflakeConnector;
use rocky_snowflake::governance::SnowflakeGovernanceAdapter;

use rocky_bigquery::batch::BigQueryBatchCheckAdapter;
use rocky_bigquery::connector::BigQueryAdapter;
use rocky_bigquery::governance::BigQueryGovernanceAdapter;

use rocky_trino::{TrinoAdapter, TrinoAuth, TrinoClientConfig};

use rocky_postgres::PostgresWarehouseAdapter;

use rocky_clickhouse::ClickHouseWarehouseAdapter;
use rocky_spark::SparkWarehouseAdapter;
use rocky_sqlserver::SqlServerWarehouseAdapter;

/// Adapter type strings recognised by [`AdapterRegistry::from_config`].
///
/// This is the **single source of truth** for "which adapter types does
/// Rocky know about?". The dispatch arms in `from_config`, the
/// "did you mean?" suggestions in [`crate::error_reporter`], and the
/// `rocky validate` V017 ("unknown adapter type") check all read from
/// this list — adding a new adapter only requires appending here and
/// implementing the corresponding dispatch arm.
pub const KNOWN_ADAPTER_TYPES: &[&str] = &[
    "databricks",
    "duckdb",
    "snowflake",
    "bigquery",
    "trino",
    "postgres",
    "redshift",
    "clickhouse",
    "sqlserver",
    "spark",
    "fivetran",
    "airbyte",
    "iceberg",
    "manual",
];

/// The SQL dialect for a warehouse adapter type, without constructing an adapter.
/// Draft validation uses this before any warehouse connection is opened.
pub fn warehouse_dialect_for_type(
    adapter_type: &str,
) -> Option<&'static dyn rocky_core::traits::SqlDialect> {
    match adapter_type {
        #[cfg(feature = "duckdb")]
        "duckdb" => Some(&DUCKDB_DIALECT),
        "databricks" => Some(&rocky_databricks::dialect::DatabricksSqlDialect),
        "snowflake" => Some(&rocky_snowflake::dialect::SnowflakeSqlDialect),
        "bigquery" => Some(&rocky_bigquery::dialect::BigQueryDialect),
        "trino" => Some(&rocky_trino::dialect::TrinoDialect),
        // Default renderings. A config that sets `merge_mode` /
        // `late_binding_views` gets its dialect from
        // `postgres_dialect_for_config`; draft validation only needs names
        // and shapes, which those options do not change.
        "postgres" => Some(&POSTGRES_DIALECT),
        "redshift" => Some(&REDSHIFT_DIALECT),
        "clickhouse" => Some(&rocky_clickhouse::dialect::ClickHouseDialect),
        // SQL Server / Azure SQL rendering; `flavor = "fabric"` gets its
        // dialect from `sqlserver_dialect_for_config`.
        "sqlserver" => Some(&SQLSERVER_DIALECT),
        // Delta rendering; `table_format = "iceberg"` gets its dialect from
        // `spark_dialect_for_config`.
        "spark" => Some(&SPARK_DIALECT),
        _ => None,
    }
}

static SPARK_DIALECT: rocky_spark::SparkDialect = rocky_spark::SparkDialect::const_default();

/// `[adapter.<name>.extra] table_format` for a `spark` block: a dialect
/// option, not a connection setting. Absent means Delta Lake.
pub(crate) fn spark_table_format(
    name: &str,
    adapter_cfg: &AdapterConfig,
) -> Result<rocky_spark::TableFormat> {
    match adapter_cfg.extra.expose().get("table_format") {
        None => Ok(rocky_spark::TableFormat::default()),
        Some(serde_json::Value::String(s)) => {
            rocky_spark::TableFormat::parse(s).map_err(|e| anyhow::anyhow!("adapters.{name}: {e}"))
        }
        Some(_) => bail!("adapters.{name}: extra.table_format must be a string"),
    }
}

/// The Spark Connect settings an `[adapter]` block describes. Shared by the
/// registry (which connects) and `rocky validate` (which only parses).
pub(crate) fn spark_config(
    name: &str,
    adapter_cfg: &AdapterConfig,
) -> Result<rocky_spark::SparkConfig> {
    // `table_format` is a dialect option; `SparkConfig::apply_extra` refuses
    // keys it does not know, so it is peeled off here.
    let mut extra = adapter_cfg.extra.expose().clone();
    extra.remove("table_format");
    rocky_spark::SparkConfig::new(
        adapter_cfg.host.expose_opt(),
        adapter_cfg
            .token
            .as_ref()
            .map(rocky_core::redacted::RedactedString::expose),
        adapter_cfg.username.expose_opt(),
        Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(300)),
    )
    .and_then(|cfg| cfg.apply_extra(&extra))
    .with_context(|| format!("adapters.{name}: invalid spark configuration"))
}

/// The dialect a `spark` adapter block renders with, honouring its
/// `extra.table_format`. `None` for any other adapter type, or when the
/// format does not parse (the caller falls back to the default dialect;
/// `rocky validate` and the registry report the error).
pub(crate) fn spark_dialect_for_config(
    adapter_cfg: &AdapterConfig,
) -> Option<Box<dyn rocky_core::traits::SqlDialect>> {
    if adapter_cfg.adapter_type != "spark" {
        return None;
    }
    let format = spark_table_format("", adapter_cfg).unwrap_or_default();
    Some(Box::new(rocky_spark::SparkDialect::with_table_format(
        format,
    )))
}

static SQLSERVER_DIALECT: rocky_sqlserver::SqlServerDialect =
    rocky_sqlserver::SqlServerDialect::const_default();

/// The SQL Server connection settings an `[adapter]` block describes.
/// Shared by the registry (which connects) and `rocky validate`.
pub(crate) fn sqlserver_config(
    name: &str,
    adapter_cfg: &AdapterConfig,
) -> Result<rocky_sqlserver::SqlServerConfig> {
    fn expose(v: &Option<rocky_core::redacted::RedactedString>) -> Option<&str> {
        v.as_ref().map(rocky_core::redacted::RedactedString::expose)
    }
    let creds = rocky_sqlserver::Credentials {
        username: adapter_cfg.username.expose_opt(),
        password: expose(&adapter_cfg.password),
        access_token: expose(&adapter_cfg.oauth_token),
        client_id: adapter_cfg.client_id.expose_opt(),
        client_secret: expose(&adapter_cfg.client_secret),
    };
    rocky_sqlserver::SqlServerConfig::new(
        adapter_cfg.host.expose_opt(),
        adapter_cfg.database.expose_opt(),
        &creds,
        Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(300)),
        adapter_cfg.extra.expose(),
    )
    .with_context(|| format!("adapters.{name}: invalid sqlserver configuration"))
}

/// The dialect a `sqlserver` adapter block renders with, honouring its
/// `extra.flavor`. `None` for any other adapter type, or when the flavor
/// does not parse (the caller falls back to the default dialect; `rocky
/// validate` and the registry report the error).
pub(crate) fn sqlserver_dialect_for_config(
    adapter_cfg: &AdapterConfig,
) -> Option<Box<dyn rocky_core::traits::SqlDialect>> {
    if adapter_cfg.adapter_type != "sqlserver" {
        return None;
    }
    let flavor = adapter_cfg
        .extra
        .expose()
        .get("flavor")
        .and_then(serde_json::Value::as_str)
        .and_then(|f| rocky_sqlserver::Flavor::parse(f).ok())
        .unwrap_or_default();
    Some(Box::new(rocky_sqlserver::SqlServerDialect::with_flavor(
        flavor,
    )))
}

#[cfg(feature = "duckdb")]
static DUCKDB_DIALECT: rocky_duckdb::dialect::DuckDbSqlDialect =
    rocky_duckdb::dialect::DuckDbSqlDialect::plain();

/// The dialect a `duckdb` adapter block renders with: it knows the block's
/// `[[attach]]` aliases and their kinds, so `rocky plan` renders what
/// `rocky run` executes without connecting (ADR-ICEBERG-DUCKDB D2,
/// ADR-DUCKLAKE D3). `None` for any other
/// adapter type, and for a block with no attachment (the caller's default
/// is the same dialect).
#[cfg(feature = "duckdb")]
pub(crate) fn duckdb_dialect_for_config(
    adapter_cfg: &AdapterConfig,
) -> Option<Box<dyn rocky_core::traits::SqlDialect>> {
    if adapter_cfg.adapter_type != "duckdb" || adapter_cfg.attach.is_empty() {
        return None;
    }
    Some(Box::new(
        rocky_duckdb::dialect::DuckDbSqlDialect::with_attachments(&adapter_cfg.attach),
    ))
}

/// Without the `duckdb` feature there is no DuckDB dialect to configure.
#[cfg(not(feature = "duckdb"))]
pub(crate) fn duckdb_dialect_for_config(
    _adapter_cfg: &AdapterConfig,
) -> Option<Box<dyn rocky_core::traits::SqlDialect>> {
    None
}

static POSTGRES_DIALECT: rocky_postgres::PostgresDialect =
    rocky_postgres::PostgresDialect::const_default();
static REDSHIFT_DIALECT: rocky_postgres::RedshiftDialect =
    rocky_postgres::RedshiftDialect::const_default();

/// The PostgreSQL / Redshift connection settings an `[adapter]` block
/// describes. Shared by the registry (which connects) and the offline SQL
/// preview (which only needs the dialect options), so both read
/// `[adapter.<name>.extra]` the same way.
pub(crate) fn postgres_config(
    name: &str,
    adapter_cfg: &AdapterConfig,
) -> Result<rocky_postgres::PgConfig> {
    let flavor = match adapter_cfg.adapter_type.as_str() {
        "redshift" => rocky_postgres::Flavor::Redshift,
        _ => rocky_postgres::Flavor::Postgres,
    };
    // `late_binding_views` is a dialect option, not a connection setting;
    // `PgConfig::apply_extra` refuses keys it does not know, so it is
    // peeled off here.
    let mut extra = adapter_cfg.extra.expose().clone();
    extra.remove("late_binding_views");
    let cfg = rocky_postgres::PgConfig::new(
        flavor,
        adapter_cfg.host.expose_opt(),
        adapter_cfg.database.expose_opt(),
        adapter_cfg.username.expose_opt(),
        adapter_cfg
            .password
            .as_ref()
            .map(rocky_core::redacted::RedactedString::expose),
        Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(300)),
    )
    .and_then(|cfg| cfg.apply_extra(&extra))
    .with_context(|| {
        format!(
            "adapters.{name}: invalid {} configuration",
            flavor.adapter_type()
        )
    })?;
    Ok(cfg)
}

/// The ClickHouse connection settings an `[adapter]` block describes.
/// Shared by the registry (which connects) and `rocky validate` (which only
/// parses), so both read `[adapter.<name>.extra]` the same way.
pub(crate) fn clickhouse_config(
    name: &str,
    adapter_cfg: &AdapterConfig,
) -> Result<rocky_clickhouse::ChConfig> {
    rocky_clickhouse::ChConfig::new(
        adapter_cfg.host.expose_opt(),
        adapter_cfg.database.expose_opt(),
        adapter_cfg.username.expose_opt(),
        adapter_cfg
            .password
            .as_ref()
            .map(rocky_core::redacted::RedactedString::expose),
        Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(300)),
    )
    .and_then(|cfg| cfg.apply_extra(adapter_cfg.extra.expose()))
    .with_context(|| format!("adapters.{name}: invalid clickhouse configuration"))
}

/// `[adapter.<name>.extra] late_binding_views` (Redshift only).
pub(crate) fn redshift_late_binding_views(name: &str, adapter_cfg: &AdapterConfig) -> Result<bool> {
    match adapter_cfg.extra.expose().get("late_binding_views") {
        None => Ok(false),
        Some(_) if adapter_cfg.adapter_type != "redshift" => bail!(
            "adapters.{name}: late_binding_views is a redshift option; {} has no late-binding views",
            adapter_cfg.adapter_type
        ),
        Some(serde_json::Value::Bool(b)) => Ok(*b),
        Some(serde_json::Value::String(s)) if s == "true" || s == "false" => Ok(s == "true"),
        Some(_) => bail!("adapters.{name}: extra.late_binding_views must be true or false"),
    }
}

/// The dialect a `postgres` / `redshift` adapter block renders with,
/// honouring its `merge_mode` / `late_binding_views` options. `None` for any
/// other adapter type, or when the block's options do not parse (the caller
/// falls back to the default dialect; `rocky validate` and the registry
/// report the error).
pub(crate) fn postgres_dialect_for_config(
    adapter_cfg: &AdapterConfig,
) -> Option<Box<dyn rocky_core::traits::SqlDialect>> {
    match adapter_cfg.adapter_type.as_str() {
        "postgres" => {
            let mode = adapter_cfg
                .extra
                .expose()
                .get("merge_mode")
                .and_then(serde_json::Value::as_str)
                .and_then(|m| rocky_postgres::MergeMode::parse(m).ok())
                .unwrap_or_default();
            Some(Box::new(rocky_postgres::PostgresDialect::with_merge_mode(
                mode,
            )))
        }
        "redshift" => {
            let late = redshift_late_binding_views("", adapter_cfg).unwrap_or(false);
            Some(Box::new(
                rocky_postgres::RedshiftDialect::with_late_binding_views(late),
            ))
        }
        _ => None,
    }
}

/// How [`AdapterRegistry`] opens a DuckDB database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DuckDbOpen {
    CreateIfMissing,
    ReadOnly(DuckDbSeal),
}

/// Whether a read-only DuckDB connection may reach past its database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DuckDbSeal {
    /// DuckDB's defaults: a statement may read local files and URLs, and
    /// extensions install and load on demand.
    Open,
    /// No file outside the database, no network, no extension install or
    /// autoload. See [`rocky_duckdb::DuckDbConnector::open_sealed_read_only_with`].
    Sealed,
}

/// A warehouse a read-only call cannot open without writing something.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct WarehouseUnavailable(pub(crate) String);

#[cfg(feature = "duckdb")]
fn open_duckdb_read_only(
    name: &str,
    adapter_cfg: &rocky_core::config::AdapterConfig,
    extensions: &rocky_duckdb::ExtensionOptions,
    seal: DuckDbSeal,
) -> Result<DuckDbWarehouseAdapter> {
    let unavailable =
        |why: String| anyhow::Error::new(WarehouseUnavailable(format!("adapters.{name}: {why}")));
    // Attaching a DuckLake catalog can create its files.
    if !adapter_cfg.attach.is_empty() {
        return Err(unavailable(
            "a DuckDB adapter that attaches catalogs cannot be opened without writing".to_string(),
        ));
    }
    let path = adapter_cfg
        .path
        .as_ref()
        .map(rocky_core::env_string::EnvString::expose)
        .filter(|p| !p.is_empty() && *p != ":memory:");
    let adapter = match path {
        None => match seal {
            DuckDbSeal::Open => DuckDbWarehouseAdapter::in_memory_with(extensions),
            DuckDbSeal::Sealed => DuckDbWarehouseAdapter::in_memory_sealed_with(extensions),
        },
        Some(path) => {
            let path = std::path::Path::new(path);
            // The path is a `${VAR}`-capable value, so no message names it.
            if let Err(e) = std::fs::metadata(path) {
                let absent = e.kind() == std::io::ErrorKind::NotFound
                    && matches!(
                        rocky_core::path_presence::classify_not_found(path),
                        rocky_core::path_presence::PathPresence::Absent
                    );
                return Err(unavailable(
                    if absent {
                        "its database file does not exist; run the pipeline first"
                    } else {
                        "its database file cannot be read"
                    }
                    .to_string(),
                ));
            }
            match seal {
                DuckDbSeal::Open => DuckDbWarehouseAdapter::open_read_only_with(path, extensions),
                DuckDbSeal::Sealed => {
                    DuckDbWarehouseAdapter::open_sealed_read_only_with(path, extensions)
                }
            }
        }
    };
    // DuckDB's own message names the database path, so none of it is passed on.
    adapter.map_err(|e| {
        tracing::debug!(
            adapter = name,
            "read-only DuckDB open failed: {}",
            rocky_core::secret_registry::render_placeholders(&e.to_string())
        );
        let why = if matches!(e, rocky_duckdb::DuckDbError::InUseInProcess { .. }) {
            "the DuckDB database is in use by another call in this process; retry once it finishes"
        } else {
            "the DuckDB database could not be opened read-only; another process may be writing it"
        };
        unavailable(why.to_string())
    })
}

/// Holds constructed adapter instances, keyed by name from the config.
pub struct AdapterRegistry {
    warehouse: HashMap<String, Arc<dyn WarehouseAdapter>>,
    discovery: HashMap<String, Arc<dyn DiscoveryAdapter>>,
    connectors: HashMap<String, Arc<DatabricksConnector>>,
    /// Snowflake connectors tracked separately from `connectors` (which is
    /// Databricks-typed). Used by `batch_check_adapter` to dispatch the
    /// Snowflake-specific `INFORMATION_SCHEMA.COLUMNS` describe query.
    snowflake_connectors: HashMap<String, Arc<SnowflakeConnector>>,
    /// Typed BigQuery adapters so `batch_check_adapter` can run the
    /// `INFORMATION_SCHEMA.COLUMNS` describe query through the same
    /// authenticated HTTP client that the generic warehouse adapter uses.
    bigquery_adapters: HashMap<String, Arc<BigQueryAdapter>>,
    /// Iceberg catalog-client adapters keyed by adapter name.  Stored here
    /// so the plan-time catalog-stats lookup can call
    /// `CatalogClient::table_stats` without going through the
    /// `IcebergDiscoveryAdapter` wrapper (which owns the underlying
    /// `IcebergCatalogClient` and does not expose it).
    iceberg_clients: HashMap<String, Arc<IcebergCatalogClientAdapter>>,
    /// Shared DuckDB connectors keyed by adapter name. The warehouse adapter,
    /// discovery adapter, and (for `rocky load`) the loader all share one
    /// `Arc<Mutex<DuckDbConnector>>` so a staging table written by the loader
    /// is visible to `describe_table` / promote SQL through the same in-memory
    /// or on-disk database — load's staging-promote gate depends on this.
    #[cfg(feature = "duckdb")]
    duckdb_connectors: HashMap<String, Arc<std::sync::Mutex<rocky_duckdb::DuckDbConnector>>>,
    adapter_configs: HashMap<String, AdapterConfig>,
}

impl AdapterRegistry {
    /// Returns the list of adapter type strings the registry knows how
    /// to construct.
    ///
    /// Drift-proofs callers (e.g. `rocky validate`'s V017 check, the
    /// "did you mean?" suggester) against future adapter additions:
    /// append to [`KNOWN_ADAPTER_TYPES`] and every consumer picks it up.
    pub fn known_types() -> &'static [&'static str] {
        KNOWN_ADAPTER_TYPES
    }

    /// Returns `true` if `adapter_type` is a recognised adapter type.
    ///
    /// Convenience wrapper over [`Self::known_types`].
    pub fn is_known(adapter_type: &str) -> bool {
        KNOWN_ADAPTER_TYPES.contains(&adapter_type)
    }

    /// Build the registry from a `RockyConfig`.
    pub fn from_config(config: &RockyConfig) -> Result<Self> {
        Self::build(config, DuckDbOpen::CreateIfMissing)
    }

    /// Build only the adapters in `names`, for a call that must not write.
    ///
    /// A DuckDB database is opened read-only and is never created. The error
    /// is [`WarehouseUnavailable`] when a DuckDB adapter cannot be opened
    /// that way: its file does not exist, or it attaches catalogs.
    pub(crate) fn from_config_read_only(
        config: &RockyConfig,
        names: &std::collections::BTreeSet<String>,
    ) -> Result<Self> {
        Self::from_config_read_only_as(config, names, DuckDbSeal::Open)
    }

    /// [`Self::from_config_read_only`], with a DuckDB connection sealed or
    /// not.
    pub(crate) fn from_config_read_only_as(
        config: &RockyConfig,
        names: &std::collections::BTreeSet<String>,
        seal: DuckDbSeal,
    ) -> Result<Self> {
        let mut config = config.clone();
        config.adapters.retain(|name, _| names.contains(name));
        Self::build(&config, DuckDbOpen::ReadOnly(seal))
    }

    fn build(config: &RockyConfig, duckdb_open: DuckDbOpen) -> Result<Self> {
        #[cfg(not(feature = "duckdb"))]
        let _ = duckdb_open;
        let mut warehouse = HashMap::new();
        let mut discovery = HashMap::new();
        let mut connectors = HashMap::new();
        let mut snowflake_connectors: HashMap<String, Arc<SnowflakeConnector>> = HashMap::new();
        let mut bigquery_adapters: HashMap<String, Arc<BigQueryAdapter>> = HashMap::new();
        let mut iceberg_clients: HashMap<String, Arc<IcebergCatalogClientAdapter>> = HashMap::new();
        #[cfg(feature = "duckdb")]
        let mut duckdb_connectors: HashMap<
            String,
            Arc<std::sync::Mutex<rocky_duckdb::DuckDbConnector>>,
        > = HashMap::new();
        let mut adapter_configs = HashMap::new();

        // Cross-adapter run-level retry budget (follow-up to §P2.7). When
        // the top-level `[retry]` section is set, every adapter in this
        // registry receives the *same* budget instance — retries across
        // adapters share the quota, so a runaway statement on Databricks
        // can't later starve Snowflake. When unset, each adapter stays on
        // its own per-adapter `retry.max_retries_per_run` (unchanged).
        let shared_retry_budget = config
            .retry
            .as_ref()
            .and_then(|r| r.max_retries_per_run)
            .map(rocky_core::retry_budget::RetryBudget::new);

        for (name, adapter_cfg) in &config.adapters {
            adapter_configs.insert(name.clone(), adapter_cfg.clone());

            match adapter_cfg.adapter_type.as_str() {
                "databricks" => {
                    let host = adapter_cfg
                        .host
                        .expose_opt()
                        .context(format!("adapters.{name}: host required for databricks"))?;
                    let http_path = adapter_cfg.http_path.expose_opt().context(format!(
                        "adapters.{name}: http_path required for databricks"
                    ))?;

                    let warehouse_id = ConnectorConfig::warehouse_id_from_http_path(http_path)
                        .context(format!(
                            "adapters.{name}: failed to extract warehouse_id from http_path"
                        ))?;

                    let auth = Auth::from_config(AuthConfig {
                        host: host.to_string(),
                        token: adapter_cfg.token.as_ref().map(|s| s.expose().to_string()),
                        client_id: adapter_cfg.client_id.expose_opt().map(str::to_owned),
                        client_secret: adapter_cfg
                            .client_secret
                            .as_ref()
                            .map(|s| s.expose().to_string()),
                    })
                    .context(format!("adapters.{name}: auth configuration error"))?;

                    let connector_config = ConnectorConfig {
                        host: host.to_string(),
                        warehouse_id,
                        timeout: Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(120)),
                        retry: adapter_cfg.retry.clone(),
                    };

                    // One in-flight list for both connectors, so a forced
                    // exit can cancel a statement sent through either.
                    let in_flight = rocky_core::statement_cancel::InFlightStatements::new();
                    // The Unity client shares this connector's `Auth` (and its
                    // token cache); the warehouse connector builds its own.
                    let catalog_auth = auth.clone();
                    let mut connector = DatabricksConnector::new(connector_config, auth)
                        .with_in_flight(in_flight.clone());
                    if let Some(ref budget) = shared_retry_budget {
                        connector = connector.with_retry_budget(budget.clone());
                    }
                    let connector = Arc::new(connector);
                    let mut warehouse_conn = DatabricksConnector::new(
                        ConnectorConfig {
                            host: host.to_string(),
                            warehouse_id: ConnectorConfig::warehouse_id_from_http_path(http_path)
                                .context(
                                "failed to extract warehouse_id from http_path",
                            )?,
                            timeout: Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(120)),
                            retry: adapter_cfg.retry.clone(),
                        },
                        Auth::from_config(AuthConfig {
                            host: host.to_string(),
                            token: adapter_cfg.token.as_ref().map(|s| s.expose().to_string()),
                            client_id: adapter_cfg.client_id.expose_opt().map(str::to_owned),
                            client_secret: adapter_cfg
                                .client_secret
                                .as_ref()
                                .map(|s| s.expose().to_string()),
                        })
                        .context("failed to resolve Databricks auth from adapter config")?,
                    );
                    if let Some(ref budget) = shared_retry_budget {
                        warehouse_conn = warehouse_conn.with_retry_budget(budget.clone());
                    }
                    let warehouse_conn = warehouse_conn.with_in_flight(in_flight);
                    let adapter = Arc::new(databricks_warehouse_adapter(
                        warehouse_conn,
                        host,
                        catalog_auth,
                    ));

                    connectors.insert(name.clone(), connector);
                    warehouse.insert(name.clone(), adapter as Arc<dyn WarehouseAdapter>);
                }
                #[cfg(feature = "duckdb")]
                "duckdb" => {
                    // Use a persistent file when `path` is set, otherwise in-memory.
                    // Discovery + warehouse share the same connector via `Arc<Mutex<>>`.
                    // The message prints the path as `${NAME}`; only the
                    // open call sees the plaintext (#1919).
                    let extensions = rocky_duckdb::ExtensionOptions::from_adapter(adapter_cfg);
                    let warehouse_adapter = if let DuckDbOpen::ReadOnly(seal) = duckdb_open {
                        open_duckdb_read_only(name, adapter_cfg, &extensions, seal)?
                    } else if let Some(p) = adapter_cfg.path.as_ref() {
                        // DuckDB's own IO error names the plaintext path, so
                        // it is rendered here instead of chained as the source.
                        DuckDbWarehouseAdapter::open_with(
                            std::path::Path::new(p.expose()),
                            &extensions,
                        )
                        .map_err(|e| {
                            anyhow::anyhow!(
                                "adapters.{name}: failed to open DuckDB at '{p}': {}",
                                rocky_core::secret_registry::render_placeholders(&e.to_string())
                            )
                        })?
                    } else {
                        DuckDbWarehouseAdapter::in_memory_with(&extensions).map_err(|e| {
                            anyhow::anyhow!(
                                "adapters.{name}: failed to create in-memory DuckDB: {}",
                                rocky_core::secret_registry::render_placeholders(&e.to_string())
                            )
                        })?
                    };

                    // `[[adapter.<name>.attach]]`: attach the Iceberg and DuckLake
                    // catalogs on the same connection (ADR-ICEBERG-DUCKDB D1,
                    // ADR-DUCKLAKE D1). The error
                    // renders resolved `${VAR}` values as their names.
                    let warehouse_adapter = warehouse_adapter
                        .with_attachments(&adapter_cfg.attach, &extensions)
                        .map_err(|e| {
                            anyhow::anyhow!(
                                "adapters.{name}: {}",
                                rocky_core::secret_registry::render_placeholders(&e.to_string())
                            )
                        })?;
                    let shared = warehouse_adapter.shared_connector();
                    let warehouse_arc = Arc::new(warehouse_adapter);
                    warehouse.insert(name.clone(), warehouse_arc as Arc<dyn WarehouseAdapter>);

                    // Keep the shared connector so `rocky load` can build a
                    // loader against the same database the warehouse adapter
                    // describes/promotes through (staging-promote gate).
                    duckdb_connectors.insert(name.clone(), Arc::clone(&shared));

                    // Always register a discovery adapter for DuckDB so the same
                    // local database can act as a source for `rocky discover`.
                    let discovery_adapter = Arc::new(DuckDbDiscoveryAdapter::new(shared));
                    discovery.insert(name.clone(), discovery_adapter as Arc<dyn DiscoveryAdapter>);
                }
                #[cfg(not(feature = "duckdb"))]
                "duckdb" => {
                    bail!(
                        "adapters.{name}: DuckDB support not compiled in (enable 'duckdb' feature)"
                    );
                }
                "fivetran" => {
                    let api_key = adapter_cfg
                        .api_key
                        .as_ref()
                        .map(rocky_core::redacted::RedactedString::expose)
                        .context(format!("adapters.{name}: api_key required for fivetran"))?;
                    let api_secret = adapter_cfg
                        .api_secret
                        .as_ref()
                        .map(rocky_core::redacted::RedactedString::expose)
                        .context(format!("adapters.{name}: api_secret required for fivetran"))?;
                    let destination_id = adapter_cfg.destination_id.expose_opt().context(
                        format!("adapters.{name}: destination_id required for fivetran"),
                    )?;

                    let mut client = FivetranClient::with_retry(
                        api_key.to_string(),
                        api_secret.to_string(),
                        adapter_cfg.retry.clone(),
                    );
                    if let Some(ref budget) = shared_retry_budget {
                        client = client.with_retry_budget(budget.clone());
                    }
                    // FR-A — plug in the configured persistent cache
                    // backend so cross-process `rocky` invocations
                    // share their Fivetran fetches. When absent the
                    // backend defaults to NoCache and the adapter
                    // behaves exactly as it did pre-FR-A.
                    if let Some(cache_cfg) = adapter_cfg.cache.as_ref() {
                        let state_cache =
                            rocky_fivetran::state_cache::build_state_cache(cache_cfg)
                                .with_context(|| {
                                    format!(
                                        "adapters.{name}: failed to build [adapter.{name}.cache] backend"
                                    )
                                })?;
                        client = client.with_state_cache(state_cache);
                    }

                    // FR-B Phase 2 — cross-pod rate-limit budget. When
                    // the block is absent the factory returns the
                    // per-host file backend (Phase 1 behavior).
                    let budget = rocky_fivetran::ratelimit::build_ratelimit_budget(
                        adapter_cfg.ratelimit.as_ref(),
                    )
                    .with_context(|| {
                        format!(
                            "adapters.{name}: failed to build [adapter.{name}.ratelimit] backend"
                        )
                    })?;
                    client = client.with_ratelimit_budget(budget);

                    // Layer 1 — cache-stampede lock. Absent → NoLock.
                    let (stampede, stampede_tunables) =
                        rocky_fivetran::stampede::build_stampede_lock(
                            adapter_cfg.stampede.as_ref(),
                        )
                        .with_context(|| {
                            format!(
                                "adapters.{name}: failed to build [adapter.{name}.stampede] backend"
                            )
                        })?;
                    client = client
                        .with_stampede_lock(stampede)
                        .with_stampede_lock_ttl(stampede_tunables.lock_ttl)
                        .with_stampede_poll_timeout(stampede_tunables.poll_timeout);

                    // Layer 3 — circuit breaker. Absent → AlwaysClosed.
                    let breaker = rocky_fivetran::circuit_breaker::build_circuit_breaker(
                        adapter_cfg.circuit_breaker.as_ref(),
                    )
                    .with_context(|| {
                        format!(
                            "adapters.{name}: failed to build [adapter.{name}.circuit_breaker] backend"
                        )
                    })?;
                    client = client.with_circuit_breaker(breaker);

                    let adapter = Arc::new(
                        FivetranDiscoveryAdapter::new(client, destination_id.to_string())
                            .with_sync_trigger_allowed(adapter_cfg.allow_sync_trigger),
                    );
                    discovery.insert(name.clone(), adapter as Arc<dyn DiscoveryAdapter>);
                }
                "airbyte" => {
                    let api_url = adapter_cfg.host.expose_opt().context(format!(
                        "adapters.{name}: host (API URL) required for airbyte"
                    ))?;
                    let auth_token = adapter_cfg.token.as_ref().map(|s| s.expose().to_string());

                    let client =
                        AirbyteClient::with_retry(api_url, auth_token, adapter_cfg.retry.clone());

                    let adapter = Arc::new(
                        AirbyteDiscoveryAdapter::new(client)
                            .with_sync_trigger_allowed(adapter_cfg.allow_sync_trigger),
                    );
                    discovery.insert(name.clone(), adapter as Arc<dyn DiscoveryAdapter>);
                }
                "iceberg" => {
                    let catalog_url = adapter_cfg.host.expose_opt().context(format!(
                        "adapters.{name}: host (REST catalog URL) required for iceberg"
                    ))?;
                    let auth_token = adapter_cfg.token.as_ref().map(|s| s.expose().to_string());

                    let client_for_discovery = IcebergCatalogClient::with_retry(
                        catalog_url,
                        auth_token.clone(),
                        adapter_cfg.retry.clone(),
                    );
                    // Construct a second, independent client with the same
                    // config for the plan-time `CatalogClient::table_stats`
                    // path. `IcebergDiscoveryAdapter::new` takes ownership,
                    // so we can't share the struct without Clone; two thin
                    // HTTP clients with the same config is the zero-friction
                    // alternative.
                    let stats_client =
                        IcebergCatalogClientAdapter::new(IcebergCatalogClient::with_retry(
                            catalog_url,
                            auth_token,
                            adapter_cfg.retry.clone(),
                        ));
                    iceberg_clients.insert(name.clone(), Arc::new(stats_client));

                    let adapter = Arc::new(IcebergDiscoveryAdapter::new(client_for_discovery));
                    discovery.insert(name.clone(), adapter as Arc<dyn DiscoveryAdapter>);
                }
                "manual" => {
                    // The schemas and tables are listed in config (#1994).
                    // `validate_manual_adapters` refuses an empty list at
                    // load; this re-check keeps a registry built from an
                    // unvalidated config from registering an adapter that
                    // can never discover a table.
                    if adapter_cfg.schemas.is_empty() {
                        bail!(
                            "adapters.{name}: a manual discovery adapter needs at least one \
                             [[adapter.{name}.schemas]] block"
                        );
                    }
                    let adapter = Arc::new(rocky_core::source::ManualDiscoveryAdapter::new(
                        adapter_cfg.schemas.clone(),
                    ));
                    discovery.insert(name.clone(), adapter as Arc<dyn DiscoveryAdapter>);
                }
                "snowflake" => {
                    let account = adapter_cfg
                        .account
                        .expose_opt()
                        .context(format!("adapters.{name}: account required for snowflake"))?;
                    let sf_warehouse = adapter_cfg
                        .warehouse
                        .expose_opt()
                        .context(format!("adapters.{name}: warehouse required for snowflake"))?;

                    let sf_auth = rocky_snowflake::auth::Auth::from_config(
                        rocky_snowflake::auth::AuthConfig {
                            account: account.to_string(),
                            username: adapter_cfg.username.expose_opt().map(str::to_owned),
                            password: adapter_cfg
                                .password
                                .as_ref()
                                .map(|s| s.expose().to_string()),
                            oauth_token: adapter_cfg
                                .oauth_token
                                .as_ref()
                                .map(|s| s.expose().to_string()),
                            private_key_path: adapter_cfg
                                .private_key_path
                                .expose_opt()
                                .map(str::to_owned),
                            pat: adapter_cfg.pat.as_ref().map(|s| s.expose().to_string()),
                        },
                    )
                    .context(format!("adapters.{name}: auth configuration error"))?;

                    let sf_connector_config = rocky_snowflake::connector::ConnectorConfig {
                        account: account.to_string(),
                        warehouse: sf_warehouse.to_string(),
                        database: adapter_cfg.database.expose_opt().map(str::to_owned),
                        schema: None,
                        role: adapter_cfg.role.expose_opt().map(str::to_owned),
                        timeout: Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(120)),
                        retry: adapter_cfg.retry.clone(),
                    };

                    // The warehouse adapter wraps its own connector; a second
                    // connector with the same config drives the batch-check
                    // path. Keeping it separate means the batch describe
                    // query won't contend with in-flight `execute_statement`
                    // calls on the warehouse adapter's connector.
                    // One in-flight list for both connectors, so a forced
                    // exit can cancel a statement sent through either.
                    let in_flight = rocky_core::statement_cancel::InFlightStatements::new();
                    let mut sf_connector_for_batch =
                        SnowflakeConnector::new(sf_connector_config.clone(), sf_auth.clone())
                            .with_in_flight(in_flight.clone());
                    if let Some(ref budget) = shared_retry_budget {
                        sf_connector_for_batch =
                            sf_connector_for_batch.with_retry_budget(budget.clone());
                    }
                    snowflake_connectors.insert(name.clone(), Arc::new(sf_connector_for_batch));

                    let mut warehouse_connector =
                        SnowflakeConnector::new(sf_connector_config, sf_auth)
                            .with_in_flight(in_flight);
                    if let Some(ref budget) = shared_retry_budget {
                        warehouse_connector = warehouse_connector.with_retry_budget(budget.clone());
                    }
                    let adapter = SnowflakeWarehouseAdapter::new(warehouse_connector);
                    warehouse.insert(name.clone(), Arc::new(adapter));
                }
                "bigquery" => {
                    let project_id = adapter_cfg
                        .project_id
                        .expose_opt()
                        .context(format!("adapters.{name}: project_id required for bigquery"))?;
                    let location = adapter_cfg.location.expose_opt().unwrap_or("US");

                    let bq_auth = rocky_bigquery::auth::BigQueryAuth::from_env()
                        .context(format!("adapters.{name}: auth configuration error"))?;

                    let mut bq_adapter = BigQueryAdapter::new(project_id, location, bq_auth)
                        .with_timeout(adapter_cfg.timeout_secs.unwrap_or(300))
                        .with_retry(adapter_cfg.retry.clone());
                    if let Some(ref budget) = shared_retry_budget {
                        bq_adapter = bq_adapter.with_retry_budget(budget.clone());
                    }
                    let adapter = Arc::new(bq_adapter);
                    bigquery_adapters.insert(name.clone(), adapter.clone());
                    let discovery_adapter = Arc::new(
                        rocky_bigquery::BigQueryDiscoveryAdapter::new(adapter.clone()),
                    );
                    discovery.insert(name.clone(), discovery_adapter as Arc<dyn DiscoveryAdapter>);
                    warehouse.insert(name.clone(), adapter as Arc<dyn WarehouseAdapter>);
                }
                "trino" => {
                    // Trino's coordinator URL lives in `host` (no Trino-
                    // specific config field — reuses the Databricks slot
                    // intentionally). Auth: `username` + `password` →
                    // Basic; `token` → JWT bearer (caller must also
                    // provide `username` to populate `X-Trino-User`).
                    // `database` is repurposed as the default catalog;
                    // schema is left to be supplied per-pipeline.
                    let coordinator = adapter_cfg.host.expose_opt().context(format!(
                        "adapters.{name}: host (coordinator URL) required for trino"
                    ))?;
                    let auth = if let Some(token) = adapter_cfg.token.as_ref() {
                        TrinoAuth::jwt(token.expose().to_string())
                            .context(format!("adapters.{name}: invalid Trino JWT token"))?
                    } else {
                        let user = adapter_cfg.username.expose_opt().context(format!(
                            "adapters.{name}: username required for trino basic auth"
                        ))?;
                        let pw = adapter_cfg.password.as_ref().context(format!(
                            "adapters.{name}: password required for trino basic auth"
                        ))?;
                        TrinoAuth::basic(user, pw.expose())
                            .context(format!("adapters.{name}: invalid Trino basic auth"))?
                    };
                    let mut cfg = TrinoClientConfig::new(coordinator);
                    if let Some(u) = adapter_cfg.username.expose_opt() {
                        cfg = cfg.with_user(u);
                    }
                    if let Some(c) = adapter_cfg.database.expose_opt() {
                        cfg = cfg.with_default_catalog(c);
                    }
                    cfg = cfg
                        .with_timeout(Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(300)));
                    let adapter = Arc::new(TrinoAdapter::new(cfg, auth));
                    warehouse.insert(name.clone(), adapter as Arc<dyn WarehouseAdapter>);
                }
                "postgres" | "redshift" => {
                    // Shared slots: `host` (optionally `host:port`),
                    // `database`, `username`, `password`, `timeout_secs`.
                    // Adapter-specific keys live under `[adapter.<name>.extra]`
                    // (`port`, `sslmode`, `sslrootcert`, `max_connections`,
                    // `merge_mode`, and Redshift's `late_binding_views`);
                    // unknown keys are refused.
                    let late_binding = redshift_late_binding_views(name, adapter_cfg)?;
                    let pg_cfg = postgres_config(name, adapter_cfg)?;
                    let adapter = PostgresWarehouseAdapter::from_config(pg_cfg, late_binding)
                        .with_context(|| format!("adapters.{name}: failed to build adapter"))?;
                    warehouse.insert(name.clone(), Arc::new(adapter) as Arc<dyn WarehouseAdapter>);
                }
                "clickhouse" => {
                    // Shared slots: `host` (optionally `host:port`),
                    // `database` (the session's default database, `default`
                    // when unset), `username` (`default` when unset),
                    // `password`, `timeout_secs`. `[adapter.<name>.extra]`
                    // carries `port`, `secure` and `ca_cert`; unknown keys
                    // are refused.
                    let ch_cfg = clickhouse_config(name, adapter_cfg)?;
                    let adapter = ClickHouseWarehouseAdapter::new(ch_cfg)
                        .with_context(|| format!("adapters.{name}: failed to build adapter"))?;
                    warehouse.insert(name.clone(), Arc::new(adapter) as Arc<dyn WarehouseAdapter>);
                }
                "spark" => {
                    // Shared slots: `host` (`host`, `host:port` or
                    // `sc://host[:port]`), `token` (bearer; turns TLS on),
                    // `username` (the Spark Connect user id),
                    // `timeout_secs`. `[adapter.<name>.extra]` carries `port`,
                    // `use_ssl` and `table_format`; unknown keys are refused.
                    let format = spark_table_format(name, adapter_cfg)?;
                    let cfg = spark_config(name, adapter_cfg)?;
                    let adapter = SparkWarehouseAdapter::new(cfg, format)
                        .with_context(|| format!("adapters.{name}: failed to build adapter"))?;
                    warehouse.insert(name.clone(), Arc::new(adapter) as Arc<dyn WarehouseAdapter>);
                }
                "sqlserver" => {
                    // Shared slots: `host` (optionally `host,port`),
                    // `database`, and one auth method — `username` +
                    // `password`, `oauth_token`, or `client_id` +
                    // `client_secret` (+ `extra.tenant_id`). Adapter-specific
                    // keys live under `[adapter.<name>.extra]`; unknown keys
                    // are refused.
                    let cfg = sqlserver_config(name, adapter_cfg)?;
                    let adapter = SqlServerWarehouseAdapter::new(cfg)
                        .with_context(|| format!("adapters.{name}: failed to build adapter"))?;
                    warehouse.insert(name.clone(), Arc::new(adapter) as Arc<dyn WarehouseAdapter>);
                }
                // Test-only. Compiled out of every released binary, and
                // deliberately absent from `KNOWN_ADAPTER_TYPES` — `rocky
                // validate`'s V017 and the "did you mean?" suggester read that
                // list, so a user's `type = "recording"` still fails with the
                // ordinary unsupported-adapter message below.
                //
                // Registers a `WarehouseAdapter` that records every call and
                // executes nothing, keyed by `path` so concurrent tests never
                // share one log. See `crate::testing` for why the tree needs
                // one (#1609).
                #[cfg(test)]
                "recording" => {
                    let key = adapter_cfg.path.expose_opt().unwrap_or_default();
                    let adapter = Arc::new(crate::testing::RecordingWarehouseAdapter::new(key));
                    warehouse.insert(name.clone(), adapter as Arc<dyn WarehouseAdapter>);
                }
                // Test-only, same exemption as "recording" above. Registers a
                // discovery adapter that reports one connector and answers
                // sync-state polls from a script, keyed by `path`. See
                // `crate::testing::ScriptedSyncSource`.
                #[cfg(test)]
                "test-sync-source" => {
                    let key = adapter_cfg.path.expose_opt().unwrap_or_default();
                    discovery.insert(
                        name.clone(),
                        crate::testing::sync_source(key) as Arc<dyn DiscoveryAdapter>,
                    );
                }
                // Test-only, same exemption as "recording" above. Registers a
                // `WarehouseAdapter` that wraps a real in-memory DuckDB
                // adapter but fails the selected warehouse call with a typed
                // Databricks `ConnectorError`, wrapped exactly the way
                // production wraps a warehouse adapter's connector error
                // (#2064) — so a test can drive a transformation model's
                // runtime failure through the real `run()` entry point and
                // assert the classified `failure_kind` (#2143). See
                // `crate::testing::FailingWriteWarehouseAdapter`.
                #[cfg(all(test, feature = "duckdb"))]
                "test-fail-write" => {
                    let inner = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory()
                        .context(format!("adapters.{name}: in-memory DuckDB for test double"))?;
                    let failure = match adapter_cfg.path.expose_opt() {
                        Some("auth") => crate::testing::FailingWriteKind::Auth,
                        Some("rate-limit") => crate::testing::FailingWriteKind::RateLimit,
                        Some("breaker") => crate::testing::FailingWriteKind::CircuitBreaker,
                        Some("content-query-rate-limit") => {
                            crate::testing::FailingWriteKind::ContentQueryRateLimit
                        }
                        Some("content-query-breaker") => {
                            crate::testing::FailingWriteKind::ContentQueryCircuitBreaker
                        }
                        Some("content-msck-rate-limit") => {
                            crate::testing::FailingWriteKind::ContentMsckRateLimit
                        }
                        Some("content-msck-breaker") => {
                            crate::testing::FailingWriteKind::ContentMsckCircuitBreaker
                        }
                        Some("content-ok") => crate::testing::FailingWriteKind::ContentOk,
                        Some("observe-version") => crate::testing::FailingWriteKind::ObserveVersion,
                        Some("observe-fail") => crate::testing::FailingWriteKind::ObserveFail,
                        Some("accept-all") => crate::testing::FailingWriteKind::AcceptAll,
                        Some("stored-bytes-fail") => {
                            crate::testing::FailingWriteKind::StoredBytesFail
                        }
                        other => bail!("adapters.{name}: unknown test failure {other:?}"),
                    };
                    let adapter = Arc::new(crate::testing::FailingWriteWarehouseAdapter::new(
                        inner, failure,
                    ));
                    warehouse.insert(name.clone(), adapter as Arc<dyn WarehouseAdapter>);
                }
                #[cfg(all(test, not(feature = "duckdb")))]
                "test-fail-write" => {
                    bail!(
                        "adapters.{name}: DuckDB support not compiled in (enable 'duckdb' feature)"
                    );
                }
                other => {
                    let mut msg = format!(
                        "adapters.{name}: unsupported adapter type '{other}'. \
                         Supported: {}",
                        KNOWN_ADAPTER_TYPES.join(", "),
                    );
                    if let Some(suggestion) =
                        error_reporter::did_you_mean(other, KNOWN_ADAPTER_TYPES)
                    {
                        msg.push_str(&format!(". Did you mean '{suggestion}'?"));
                    }
                    bail!(msg);
                }
            }
        }

        // A forced exit of `rocky run` cancels what these adapters still run.
        for (name, adapter) in &warehouse {
            crate::statement_cancel::track(name, adapter);
        }

        // Log a warning for any experimental adapters that were registered.
        for (name, adapter) in &warehouse {
            if adapter.is_experimental() {
                warn!(
                    adapter = %name,
                    "adapter '{name}' is experimental — some features may be incomplete or behave differently from production-ready adapters"
                );
            }
        }

        Ok(Self {
            warehouse,
            discovery,
            connectors,
            snowflake_connectors,
            bigquery_adapters,
            iceberg_clients,
            #[cfg(feature = "duckdb")]
            duckdb_connectors,
            adapter_configs,
        })
    }

    /// Get a warehouse adapter by name (generic trait object).
    pub fn warehouse_adapter(&self, name: &str) -> Result<Arc<dyn WarehouseAdapter>> {
        self.warehouse
            .get(name)
            .cloned()
            .context(format!("no warehouse adapter named '{name}'"))
    }

    /// Get a discovery adapter by name.
    pub fn discovery_adapter(&self, name: &str) -> Result<Arc<dyn DiscoveryAdapter>> {
        self.discovery
            .get(name)
            .cloned()
            .context(format!("no discovery adapter named '{name}'"))
    }

    /// Get the raw Databricks connector by adapter name (for governance/batch operations).
    pub fn databricks_connector(&self, name: &str) -> Result<Arc<DatabricksConnector>> {
        self.connectors
            .get(name)
            .cloned()
            .context(format!("no databricks connector named '{name}'"))
    }

    /// Return the Iceberg catalog-client adapter for the named adapter, if
    /// one was registered.  Returns `None` for adapters that are not of
    /// type `"iceberg"`.  The returned adapter implements
    /// `CatalogClient::table_stats` via the Iceberg snapshot-summary path.
    ///
    /// Used by the plan-time catalog-stats lookup (D-3 stage 2) to call
    /// `table_stats` without going through the `IcebergDiscoveryAdapter`
    /// wrapper that takes ownership of the inner client.
    pub fn iceberg_client(&self, name: &str) -> Option<Arc<IcebergCatalogClientAdapter>> {
        self.iceberg_clients.get(name).cloned()
    }

    /// Get the adapter config by name.
    pub fn adapter_config(&self, name: &str) -> Option<&AdapterConfig> {
        self.adapter_configs.get(name)
    }

    /// Returns the names of all registered warehouse adapters.
    pub fn warehouse_adapter_names(&self) -> Vec<String> {
        self.warehouse.keys().cloned().collect()
    }

    /// Returns the names of all registered discovery adapters.
    pub fn discovery_adapter_names(&self) -> Vec<String> {
        self.discovery.keys().cloned().collect()
    }

    /// Create a batch check adapter for the named warehouse, if one is
    /// available. Returns `None` when the warehouse has no batch-optimised
    /// check implementation — callers fall back to the per-table
    /// [`WarehouseAdapter`] trait methods.
    ///
    /// Databricks implements all three batch methods (UNION ALL row counts +
    /// freshness + `information_schema.columns` describe). Snowflake and
    /// BigQuery batch only describe for now, and report that through
    /// `BatchCheckAdapter::supports_row_counts` / `supports_freshness` so
    /// `run.rs` falls back to per-table queries for those two legs (#1719).
    ///
    /// This returns `Some` for them on purpose: their `batch_describe_schema`
    /// is real, and both `discover --with-schemas` and the run loop's column
    /// pre-fetch use it. Returning `None` to express "cannot batch checks"
    /// would cost those warehouses their batched schema describe.
    pub fn batch_check_adapter(&self, name: &str) -> Option<Arc<dyn BatchCheckAdapter>> {
        if let Some(connector) = self.connectors.get(name) {
            return Some(Arc::new(DatabricksBatchCheckAdapter::new(
                connector.clone(),
            )));
        }
        if let Some(connector) = self.snowflake_connectors.get(name) {
            return Some(Arc::new(SnowflakeBatchCheckAdapter::new(connector.clone())));
        }
        if let Some(adapter) = self.bigquery_adapters.get(name) {
            return Some(Arc::new(BigQueryBatchCheckAdapter::new(adapter.clone())));
        }
        None
    }

    /// Build a governance adapter for the named warehouse.
    ///
    /// Dispatches on the underlying connector kind:
    ///
    /// - **Databricks:** returns the Unity-Catalog-backed
    ///   [`DatabricksGovernanceAdapter`] (tagging, permissions, workspace
    ///   binding, retention probe + apply).
    /// - **Snowflake:** returns [`SnowflakeGovernanceAdapter`] (tags,
    ///   grants, retention probe + apply).
    /// - **BigQuery:** returns [`BigQueryGovernanceAdapter`]; `set_tags`
    ///   maps to `ALTER SCHEMA ... SET OPTIONS(labels=[...])` for
    ///   schema and table targets, project-level labels need the
    ///   Resource Manager API and stay no-op. Grant operations stay
    ///   no-op pending IAM integration.
    /// - **DuckDB / others:** returns [`NoopGovernanceAdapter`];
    ///   governance operations silently succeed rather than aborting the
    ///   run, and `read_retention_days` falls through to the trait default
    ///   (`Ok(None)`) so `retention-status --drift` degrades to "no
    ///   observation" on those adapters.
    pub fn governance_adapter(&self, name: &str) -> Box<dyn GovernanceAdapter> {
        if let Some(connector) = self.connectors.get(name).cloned() {
            let adapter_cfg = self.adapter_configs.get(name);
            let auth = adapter_cfg.and_then(|cfg| {
                Auth::from_config(AuthConfig {
                    host: cfg.host.expose_opt().unwrap_or_default().to_owned(),
                    token: cfg.token.as_ref().map(|s| s.expose().to_string()),
                    client_id: cfg.client_id.expose_opt().map(str::to_owned),
                    client_secret: cfg.client_secret.as_ref().map(|s| s.expose().to_string()),
                })
                .ok()
            });
            return match auth {
                Some(a) => {
                    let host = adapter_cfg.and_then(|c| c.host.expose_opt()).unwrap_or("");
                    Box::new(DatabricksGovernanceAdapter::new(connector, host, a))
                }
                None => Box::new(DatabricksGovernanceAdapter::without_workspace(connector)),
            };
        }
        if let Some(sf_connector) = self.snowflake_connectors.get(name).cloned() {
            return Box::new(SnowflakeGovernanceAdapter::new(sf_connector));
        }
        if let Some(adapter) = self.bigquery_adapters.get(name).cloned() {
            return Box::new(BigQueryGovernanceAdapter::new(adapter));
        }
        Box::new(NoopGovernanceAdapter)
    }

    /// Build a [`GovernanceCatalogClient`] for the named warehouse, when the
    /// adapter exposes a REST-routed governance surface.
    ///
    /// This is the **opt-in** governance trait: adapters that expose
    /// multi-securable RBAC over REST implement it; adapters that don't
    /// (Iceberg REST, DuckDB, BigQuery, …) return `None` and callers fall
    /// back to the existing [`GovernanceAdapter::apply_grants`] path. The
    /// multi-change PATCH batching win (one HTTP call per `Securable` for
    /// N grants) lives on the Databricks impl.
    ///
    /// - **Databricks:** returns a [`UnityCatalogClient`] composed of the
    ///   same host + [`Auth`] the SQL connector uses.
    /// - **Other adapters:** returns `None`.
    pub fn governance_catalog_client(
        &self,
        name: &str,
    ) -> Option<Arc<dyn GovernanceCatalogClient>> {
        if self.connectors.contains_key(name) {
            let adapter_cfg = self.adapter_configs.get(name)?;
            let host = adapter_cfg.host.expose_opt()?;
            let auth = Auth::from_config(AuthConfig {
                host: host.to_string(),
                token: adapter_cfg.token.as_ref().map(|s| s.expose().to_string()),
                client_id: adapter_cfg.client_id.expose_opt().map(str::to_owned),
                client_secret: adapter_cfg
                    .client_secret
                    .as_ref()
                    .map(|s| s.expose().to_string()),
            })
            .ok()?;
            return Some(Arc::new(UnityCatalogClient::new(host.to_string(), auth)));
        }
        None
    }

    /// Build a BigQuery `LoaderAdapter` wrapping the registered warehouse adapter.
    ///
    /// A `gs://` URI loads through a native load job; a local CSV falls back
    /// to batched `INSERT`s. The loader shares the registered adapter, so its
    /// jobs are listed with the adapter's other statements, and a forced exit
    /// cancels them (#2787).
    pub fn bigquery_loader(&self, name: &str) -> Result<Box<dyn LoaderAdapter>> {
        let adapter_cfg = self
            .adapter_config(name)
            .context(format!("no adapter config for '{name}'"))?;
        if adapter_cfg.adapter_type != "bigquery" {
            bail!(
                "adapter '{name}' is type '{}', not 'bigquery'",
                adapter_cfg.adapter_type
            );
        }
        let adapter = self.bigquery_adapters.get(name).cloned().context(format!(
            "adapters.{name}: no BigQuery adapter is registered"
        ))?;
        Ok(Box::new(rocky_bigquery::BigQueryLoaderAdapter::new(
            adapter,
        )))
    }

    /// Build a Databricks `LoaderAdapter` (COPY INTO based).
    pub fn databricks_loader(&self, name: &str) -> Result<Box<dyn LoaderAdapter>> {
        let connector = self.databricks_connector(name)?;
        Ok(Box::new(
            rocky_databricks::loader::DatabricksLoaderAdapter::new(connector),
        ))
    }

    /// Build a Snowflake `LoaderAdapter` (stage-based COPY INTO).
    pub fn snowflake_loader(&self, name: &str) -> Result<Box<dyn LoaderAdapter>> {
        let adapter_cfg = self
            .adapter_config(name)
            .context(format!("no adapter config for '{name}'"))?;
        if adapter_cfg.adapter_type != "snowflake" {
            bail!(
                "adapter '{name}' is type '{}', not 'snowflake'",
                adapter_cfg.adapter_type
            );
        }

        let account = adapter_cfg
            .account
            .expose_opt()
            .context(format!("adapters.{name}: account required for snowflake"))?;
        let sf_warehouse = adapter_cfg
            .warehouse
            .expose_opt()
            .context(format!("adapters.{name}: warehouse required for snowflake"))?;

        let sf_auth = rocky_snowflake::auth::Auth::from_config(rocky_snowflake::auth::AuthConfig {
            account: account.to_string(),
            username: adapter_cfg.username.expose_opt().map(str::to_owned),
            password: adapter_cfg
                .password
                .as_ref()
                .map(|s| s.expose().to_string()),
            oauth_token: adapter_cfg
                .oauth_token
                .as_ref()
                .map(|s| s.expose().to_string()),
            private_key_path: adapter_cfg.private_key_path.expose_opt().map(str::to_owned),
            pat: None,
        })
        .context(format!("adapters.{name}: auth configuration error"))?;

        let sf_connector = SnowflakeConnector::new(
            rocky_snowflake::connector::ConnectorConfig {
                account: account.to_string(),
                warehouse: sf_warehouse.to_string(),
                database: adapter_cfg.database.expose_opt().map(str::to_owned),
                schema: None,
                role: adapter_cfg.role.expose_opt().map(str::to_owned),
                timeout: Duration::from_secs(adapter_cfg.timeout_secs.unwrap_or(120)),
                retry: adapter_cfg.retry.clone(),
            },
            sf_auth,
        );

        Ok(Box::new(
            rocky_snowflake::loader::SnowflakeLoaderAdapter::new(Arc::new(sf_connector)),
        ))
    }

    /// Build a DuckDB `LoaderAdapter` that shares the same connector as the
    /// registered DuckDB warehouse adapter.
    ///
    /// Sharing the connector is what makes `rocky load`'s staging-promote gate
    /// work on DuckDB: the loader writes the staging table and the warehouse
    /// adapter's `describe_table` / promote SQL read it back through the *same*
    /// in-memory or on-disk database. Building a fresh `in_memory()` loader
    /// (as the standalone path does) would land the staging table in a
    /// different database the warehouse adapter can't see.
    #[cfg(feature = "duckdb")]
    pub fn duckdb_loader(&self, name: &str) -> Result<Box<dyn LoaderAdapter>> {
        let shared = self.duckdb_connectors.get(name).context(format!(
            "no DuckDB connector registered for adapter '{name}'"
        ))?;
        Ok(Box::new(rocky_duckdb::loader::DuckDbLoaderAdapter::new(
            Arc::clone(shared),
        )))
    }
}

/// Resolve which pipeline to use from a `RockyConfig`.
///
/// If `pipeline_name` is provided, looks it up. If not, uses the only pipeline
/// (errors if there are multiple).
pub fn resolve_pipeline<'a>(
    config: &'a RockyConfig,
    pipeline_name: Option<&'a str>,
) -> Result<(&'a str, &'a rocky_core::config::PipelineConfig)> {
    match pipeline_name {
        Some(name) => {
            let pipeline = config.pipelines.get(name);
            match pipeline {
                Some(p) => Ok((name, p)),
                None => {
                    let known: Vec<&str> = config.pipelines.keys().map(String::as_str).collect();
                    let mut msg = format!("pipeline '{name}' not found in config");
                    if let Some(suggestion) = error_reporter::did_you_mean(name, &known) {
                        msg.push_str(&format!(". Did you mean '{suggestion}'?"));
                    }
                    bail!(msg)
                }
            }
        }
        None => {
            if config.pipelines.len() == 1 {
                let (name, pipeline) = config
                    .pipelines
                    .iter()
                    .next()
                    .expect("len == 1 guarantees one entry");
                Ok((name.as_str(), pipeline))
            } else if config.pipelines.is_empty() {
                bail!("no pipelines defined in config")
            } else {
                let names: Vec<&str> = config
                    .pipelines
                    .keys()
                    .map(std::string::String::as_str)
                    .collect();
                bail!(
                    "multiple pipelines defined ({}). Use --pipeline <name> to select one.",
                    names.join(", ")
                )
            }
        }
    }
}

/// Resolve a pipeline and verify it is a replication pipeline.
///
/// Commands that only operate on replication pipelines (discover, plan, run)
/// should use this instead of [`resolve_pipeline`] to get a clear error when
/// the user points at a non-replication pipeline.
pub fn resolve_replication_pipeline<'a>(
    config: &'a RockyConfig,
    pipeline_name: Option<&'a str>,
) -> Result<(&'a str, &'a rocky_core::config::ReplicationPipelineConfig)> {
    let (name, pipeline) = resolve_pipeline(config, pipeline_name)?;
    let repl = pipeline.as_replication().with_context(|| {
        format!(
            "pipeline '{name}' is type '{}', but this command only supports replication pipelines",
            pipeline.pipeline_type_str()
        )
    })?;
    Ok((name, repl))
}

/// Format the actionable error shown when a replication command needs source
/// discovery but the selected pipeline does not wire a discovery adapter.
pub fn missing_discovery_config_message(
    config: &RockyConfig,
    config_path: &Path,
    pipeline_name: &str,
) -> String {
    let pipeline_key = toml_table_key(pipeline_name);
    let suggested_adapter = suggested_discovery_adapter(config);
    let adapter_name = suggested_adapter.unwrap_or("<discovery-adapter-name>");
    let placeholder_hint = if suggested_adapter.is_none() {
        "\n\nReplace `<discovery-adapter-name>` with an adapter configured for discovery."
    } else {
        ""
    };
    format!(
        "pipeline '{pipeline_name}' has no discovery adapter configured in {}\n\n\
         Add this block to rocky.toml:\n\n\
         [pipelines.{pipeline_key}.source]\n\
         discovery = {{ adapter = \"{adapter_name}\" }}{placeholder_hint}",
        config_path.display()
    )
}

fn suggested_discovery_adapter(config: &RockyConfig) -> Option<&str> {
    config.adapters.iter().find_map(|(name, adapter)| {
        let supports_discovery = capability_for(&adapter.adapter_type)
            .is_some_and(|capability| capability.supports_discovery);
        let discovery_role = adapter.kind == Some(AdapterKind::Discovery)
            || (adapter.kind.is_none() && supports_discovery);
        discovery_role.then_some(name.as_str())
    })
}

fn toml_table_key(key: &str) -> String {
    if key
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        key.to_string()
    } else {
        format!("\"{}\"", key.replace('\\', "\\\\").replace('"', "\\\""))
    }
}

/// Build the Databricks warehouse adapter with a Unity REST catalog client.
///
/// The client adds a managed Delta column's NOT NULL, which
/// `DESCRIBE TABLE` drops, so a contract's `nullable = false` can pass.
/// Names and types still come from SQL; a REST failure keeps the SQL
/// answer (#2912).
fn databricks_warehouse_adapter(
    warehouse_conn: DatabricksConnector,
    host: &str,
    auth: Auth,
) -> DatabricksWarehouseAdapter {
    DatabricksWarehouseAdapter::new(warehouse_conn)
        .with_catalog_client(UnityCatalogClient::new(host.to_string(), auth))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The registry's Databricks adapter carries the Unity REST client.
    /// Fails if the builder drops `with_catalog_client` (#2912).
    #[test]
    fn the_databricks_warehouse_adapter_carries_a_unity_catalog_client() {
        let auth = Auth::from_config(AuthConfig {
            host: "example.invalid".into(),
            token: Some("dapi-test".into()),
            client_id: None,
            client_secret: None,
        })
        .unwrap();
        let conn = DatabricksConnector::new(
            ConnectorConfig {
                host: "example.invalid".into(),
                warehouse_id: "abc123".into(),
                timeout: Duration::from_secs(1),
                retry: Default::default(),
            },
            auth.clone(),
        );
        let adapter = databricks_warehouse_adapter(conn, "example.invalid", auth);
        assert!(adapter.catalog_client().is_some());
    }

    fn spark_adapter(extra: &str) -> RockyConfig {
        toml::from_str(&format!(
            "[adapter.sp]\ntype = \"spark\"\nhost = \"sc://localhost:15002\"\n{extra}"
        ))
        .unwrap()
    }

    #[test]
    fn a_spark_block_registers_a_warehouse_without_connecting() {
        let cfg = spark_adapter("");
        let registry = AdapterRegistry::from_config(&cfg).expect("no connection at build");
        let wh = registry.warehouse_adapter("sp").expect("registered");
        assert_eq!(wh.dialect().name(), "spark");
        assert!(KNOWN_ADAPTER_TYPES.contains(&"spark"));
        assert_eq!(warehouse_dialect_for_type("spark").unwrap().name(), "spark");
    }

    #[test]
    fn spark_table_format_selects_the_dialect_and_bad_extra_is_refused() {
        let ice = spark_adapter("[adapter.sp.extra]\ntable_format = \"iceberg\"\n");
        let a = &ice.adapters["sp"];
        assert_eq!(
            spark_table_format("sp", a).unwrap(),
            rocky_spark::TableFormat::Iceberg
        );
        // `table_format` is peeled off before the connection parse.
        spark_config("sp", a).expect("table_format is not a connection key");
        let ddl = spark_dialect_for_config(a)
            .unwrap()
            .insert_overwrite_partition("c.s.t", "d = 1", "SELECT 1")
            .unwrap();
        assert_eq!(ddl.len(), 2, "iceberg time_interval is DELETE then INSERT");

        let bad = spark_adapter("[adapter.sp.extra]\ntable_format = \"parquet\"\n");
        assert!(spark_table_format("sp", &bad.adapters["sp"]).is_err());
        let typo = spark_adapter("[adapter.sp.extra]\nuse_tls = true\n");
        let err = spark_config("sp", &typo.adapters["sp"]).unwrap_err();
        assert!(format!("{err:#}").contains("unknown extra key"), "{err:#}");
        assert!(spark_dialect_for_config(&cfg_for("duckdb")).is_none());
    }

    fn cfg_for(adapter_type: &str) -> AdapterConfig {
        let cfg: RockyConfig =
            toml::from_str(&format!("[adapter.x]\ntype = \"{adapter_type}\"\n")).unwrap();
        cfg.adapters["x"].clone()
    }

    #[test]
    fn missing_discovery_config_message_names_pipeline_path_and_toml_block() {
        let cfg: RockyConfig = toml::from_str(
            r#"
[adapter.metadata]
type = "fivetran"
kind = "discovery"
"#,
        )
        .unwrap();
        let msg = missing_discovery_config_message(
            &cfg,
            Path::new("workspace/rocky.toml"),
            "raw_replication",
        );

        assert!(msg.contains("pipeline 'raw_replication' has no discovery adapter configured"));
        assert!(msg.contains("workspace/rocky.toml"));
        assert!(msg.contains("[pipelines.raw_replication.source]"));
        assert!(msg.contains("discovery = { adapter = \"metadata\" }"));
    }

    /// A DuckDB `path` from `${VAR}` reaches the adapter as plaintext: the
    /// database file is created at the resolved path. The open error names
    /// the path only as `${NAME}` (#1919).
    #[cfg(feature = "duckdb")]
    #[test]
    fn a_resolved_duckdb_path_reaches_the_adapter_and_prints_as_its_placeholder() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("rocky-1919-registry-open.duckdb");
        let missing = dir.path().join("no-such-dir-1919").join("x.duckdb");
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(
            &cfg_path,
            "[adapter.ok]\ntype = \"duckdb\"\npath = \"${ROCKY_T1919_REG_OK}\"\n",
        )
        .unwrap();
        let bad_path = dir.path().join("bad.toml");
        std::fs::write(
            &bad_path,
            "[adapter.bad]\ntype = \"duckdb\"\npath = \"${ROCKY_T1919_REG_BAD}\"\n",
        )
        .unwrap();
        // SAFETY: test-only; the variable names are unique to this test.
        unsafe {
            std::env::set_var("ROCKY_T1919_REG_OK", &db);
            std::env::set_var("ROCKY_T1919_REG_BAD", &missing);
        }
        let ok = rocky_core::config::load_rocky_config(&cfg_path);
        let bad = rocky_core::config::load_rocky_config(&bad_path);
        // SAFETY: as above.
        unsafe {
            std::env::remove_var("ROCKY_T1919_REG_OK");
            std::env::remove_var("ROCKY_T1919_REG_BAD");
        }

        let ok = ok.expect("the config loads");
        AdapterRegistry::from_config(&ok).expect("the adapter opens");
        assert!(db.exists(), "the adapter must open the resolved path");

        let bad = bad.expect("the config loads");
        let Err(err) = AdapterRegistry::from_config(&bad) else {
            panic!("a path in a missing directory must not open");
        };
        // `{err:#}` is what the CLI prints: the whole chain, so DuckDB's own
        // IO error (which names the plaintext path) must be rendered too.
        let shown = format!("{err:#}");
        assert!(
            !shown.contains(&missing.display().to_string()),
            "the resolved path leaked: {shown}"
        );
        assert!(shown.contains("${ROCKY_T1919_REG_BAD}"), "{shown}");
    }

    #[test]
    fn missing_discovery_config_message_quotes_complex_pipeline_names() {
        let cfg: RockyConfig = toml::from_str("").unwrap();
        let msg = missing_discovery_config_message(&cfg, Path::new("rocky.toml"), "raw.ingest");

        assert!(msg.contains("[pipelines.\"raw.ingest\".source]"));
        assert!(msg.contains("adapter = \"<discovery-adapter-name>\""));
        assert!(msg.contains(
            "Replace `<discovery-adapter-name>` with an adapter configured for discovery."
        ));
    }

    /// A statement registered through the side connector (the one that
    /// drives batch checks, and discovery for Databricks) must be listed by
    /// the warehouse adapter and be reachable from a forced exit. Each
    /// assertion fails if the matching `with_in_flight` or the `track` loop
    /// is removed.
    #[test]
    fn statements_on_either_connector_reach_the_adapter_and_the_forced_exit_list() {
        use rocky_core::statement_cancel::StatementHandle;

        // The statements below are listed process-wide; hold the lock so a
        // forced-exit test cannot send a cancel for them.
        let _serial = crate::testing::FORCED_EXIT_TESTS.blocking_lock();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let dbx = format!("dbx-{suffix}");
        let snow = format!("snow-{suffix}");
        let cfg: RockyConfig = toml::from_str(&format!(
            r#"
[adapter.{dbx}]
type = "databricks"
host = "example.invalid"
http_path = "/sql/1.0/warehouses/abc123"
token = "dapi-test"

[adapter.{snow}]
type = "snowflake"
account = "xy12345"
warehouse = "WH"
username = "u"
password = "p"
"#
        ))
        .unwrap();
        let registry = AdapterRegistry::from_config(&cfg).expect("registry builds offline");

        let _dbx_guard = registry
            .databricks_connector(&dbx)
            .unwrap()
            .in_flight()
            .register(StatementHandle::new("dbx-1"));
        let _snow_guard = registry
            .snowflake_connectors
            .get(&snow)
            .expect("snowflake side connector")
            .in_flight()
            .register(StatementHandle::new("snow-1"));

        assert_eq!(
            registry
                .warehouse_adapter(&dbx)
                .unwrap()
                .in_flight_statements(),
            [StatementHandle::new("dbx-1")]
        );
        assert_eq!(
            registry
                .warehouse_adapter(&snow)
                .unwrap()
                .in_flight_statements(),
            [StatementHandle::new("snow-1")]
        );

        let tracked = crate::statement_cancel::tracked_statements();
        assert!(tracked.contains(&(dbx, StatementHandle::new("dbx-1"))));
        assert!(tracked.contains(&(snow, StatementHandle::new("snow-1"))));
    }

    /// A forced exit during a long BigQuery load job sends `jobs.cancel` for
    /// that job (#2787). The loader must wrap the registered adapter: a
    /// loader that builds its own adapter lists its jobs on a list no forced
    /// exit reads. The adapter is registered by hand, against a mock server,
    /// the way `from_config` registers and tracks it.
    #[tokio::test]
    async fn a_forced_exit_cancels_a_running_bigquery_load_job() {
        use rocky_adapter_sdk::{LoadOptions, LoadSource, TableRef};
        use rocky_core::statement_cancel::StatementHandle;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let _serial = crate::testing::FORCED_EXIT_TESTS.lock().await;
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let name = format!("bq-{suffix}");
        let job_id = format!("load-{suffix}");
        let jobs = "/bigquery/v2/projects/test-project/jobs";
        let running = serde_json::json!({
            "jobReference": {"projectId": "test-project", "jobId": job_id},
            "status": {"state": "RUNNING"}
        });

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(jobs))
            .respond_with(ResponseTemplate::new(200).set_body_json(running.clone()))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("{jobs}/{job_id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(running))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("{jobs}/{job_id}/cancel")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;

        let adapter = Arc::new(
            BigQueryAdapter::new(
                "test-project",
                "US",
                rocky_bigquery::auth::BigQueryAuth::Bearer(
                    rocky_core::redacted::RedactedString::new("test".into()),
                ),
            )
            .with_base_url(server.uri())
            .with_timeout(120),
        );
        let cfg: RockyConfig = toml::from_str("").unwrap();
        let mut registry = AdapterRegistry::from_config(&cfg).expect("an empty registry");
        registry
            .adapter_configs
            .insert(name.clone(), cfg_for("bigquery"));
        registry
            .bigquery_adapters
            .insert(name.clone(), adapter.clone());
        let as_warehouse: Arc<dyn WarehouseAdapter> = adapter;
        registry
            .warehouse
            .insert(name.clone(), as_warehouse.clone());
        crate::statement_cancel::track(&name, &as_warehouse);

        let loader = registry
            .bigquery_loader(&name)
            .expect("the loader wraps the registered adapter");
        let load = tokio::spawn(async move {
            let target = TableRef {
                catalog: "test-project".into(),
                schema: "ds".into(),
                table: "t".into(),
            };
            loader
                .load(
                    &LoadSource::CloudUri("gs://bucket/data.csv".into()),
                    &target,
                    &LoadOptions::default(),
                )
                .await
        });

        let handle = StatementHandle::new(job_id.clone());
        let listed = (name.clone(), handle.clone());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !crate::statement_cancel::tracked_statements().contains(&listed) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the running load job was never listed for a forced exit"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let results = crate::statement_cancel::cancel_before_exit("test").await;
        load.abort();

        assert!(
            results.iter().any(|c| c.adapter == name
                && c.handle == handle
                && c.result == crate::statement_cancel::CancelResult::Requested),
            "the forced exit must cancel the load job: {results:?}"
        );
        let cancel_path = format!("{jobs}/{job_id}/cancel");
        let requests = server.received_requests().await.unwrap_or_default();
        assert!(
            requests
                .iter()
                .any(|r| r.method.as_str() == "POST" && r.url.path() == cancel_path),
            "jobs.cancel was not sent for {job_id}"
        );
    }
}
