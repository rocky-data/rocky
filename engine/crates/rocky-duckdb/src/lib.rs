//! DuckDB local execution adapter for Rocky.
//!
//! Provides the same query interface as `rocky-databricks` but backed by
//! an in-process DuckDB database. Useful for:
//! - Local development and testing without a Databricks warehouse
//! - CI/CD pipeline validation
//! - Unit testing SQL generation output

pub mod adapter;
pub mod attach;
pub mod dialect;
pub mod discovery;
pub mod iceberg;
pub mod instance;
pub mod loader;
pub mod seed;
pub mod test_harness;
pub mod types;
pub mod upstream_reads;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use duckdb::{Connection, params, types::Value};
use thiserror::Error;
use tracing::{debug, warn};

#[derive(Error)]
pub enum DuckDbError {
    #[error("DuckDB error: {0}")]
    Database(#[from] duckdb::Error),

    #[error("no rows returned")]
    NoRows,

    /// Arrow compute failure on the `fetch_arrow_batch` path (e.g. multi-batch
    /// `concat_batches` against a schema mismatch).
    #[error("Arrow error: {0}")]
    Arrow(String),

    #[error("DuckDB rolled back the DROP after the kind switch failed: {0}")]
    KindSwitchRolledBack(duckdb::Error),

    #[error("DuckDB kind switch failed: {cause}; rollback also failed: {rollback}")]
    KindSwitchRollbackFailed {
        cause: Box<duckdb::Error>,
        rollback: Box<duckdb::Error>,
    },

    /// Offline mode is on and an extension Rocky needs is not in the
    /// extension directory. `directory` is `None` when DuckDB's default
    /// directory is in use; DuckDB does not report that path, but `cause`
    /// names the file it looked for.
    #[error(
        "{}",
        offline_extension_missing_message(extension, directory.as_deref(), cause, build, build_dir)
    )]
    OfflineExtensionMissing {
        extension: &'static str,
        directory: Option<String>,
        cause: String,
        build: String,
        build_dir: String,
    },

    /// This process already has the database file open in a way the request
    /// cannot share; see [`instance`].
    #[error(
        "the DuckDB database is already open in this process ({held}) and cannot also be \
         opened {requested}; retry after the other use of it finishes. Two adapters on one \
         file must have the same `offline` and `extension_directory`"
    )]
    InUseInProcess {
        held: instance::Mode,
        requested: instance::Mode,
    },

    /// This process already has the database open with other catalogs
    /// attached.
    #[error(
        "the DuckDB database is already open in this process with different `attach` entries; \
         two adapters on one file must attach the same catalogs"
    )]
    AttachedDifferently,

    /// A `[[adapter.<name>.attach]]` alias that cannot be attached.
    #[error("attach '{alias}': {detail}")]
    AttachInvalid { alias: String, detail: String },

    /// Loading an extension, creating the secret, or the `ATTACH` failed.
    #[error("attach '{alias}': could not {step}: {cause}")]
    AttachFailed {
        alias: String,
        step: &'static str,
        cause: String,
    },

    /// An in-place overwrite refused a column change; the table is unchanged.
    #[error("full refresh of {target} refused, the table is unchanged: {detail}")]
    InPlaceOverwrite { target: String, detail: String },

    /// The `COMMIT` of an in-place overwrite failed in a way that does not
    /// say whether the catalog applied it.
    #[error(
        "full refresh of {target}: COMMIT failed ({cause}); the catalog may have committed it, \
         so check the table's latest snapshot. Running the model again is safe"
    )]
    InPlaceOverwriteCommitUncertain { target: String, cause: String },

    /// An in-place overwrite failed and so did its `ROLLBACK`.
    #[error(
        "full refresh of {target} failed ({cause}) and its ROLLBACK failed too ({rollback}); \
         check the table's latest snapshot before the next run"
    )]
    InPlaceOverwriteRollbackFailed {
        target: String,
        cause: String,
        rollback: String,
    },

    #[error("DuckDB kind switch COMMIT failed; target state is uncertain: {0}")]
    KindSwitchCommitUncertain(duckdb::Error),

    /// A row has a column of an Arrow type the `duckdb` crate cannot read,
    /// such as `TIME_NS` or an untyped `NULL` inside a list or struct. The
    /// crate would panic (`unreachable!`) on it.
    #[error(
        "column `{column}` has a type Rocky cannot read from DuckDB ({data_type}). Cast it to a \
         supported type, for example `x::TIME`, `x::VARCHAR` or `[NULL]::INTEGER[]`."
    )]
    UnreadableColumnType { column: String, data_type: String },
}

/// Whether the `duckdb` crate's `row.get` can read a value of `data_type`.
///
/// This mirrors the match in `duckdb` 1.20000.1 `Row::value_ref_internal`
/// (`src/row.rs`), which ends in `unreachable!` for every other type, and
/// in `unimplemented!` / `panic!` for an interval unit or dictionary key it
/// does not handle. Containers are read element by element through the same
/// match, so an element must be readable too. A top-level Arrow `Null` (an
/// untyped `SELECT NULL`) is handled by the caller, not here.
///
/// The check is by type, so it also refuses a value the crate could read:
/// an empty or all-NULL list of untyped NULLs (`SELECT []`, `MAP {}`,
/// `array_agg(NULL)`, typed `"NULL"[]`). Only a list with an untyped NULL
/// element panics, but the type alone cannot tell them apart.
fn crate_reads(data_type: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
    match data_type {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_)
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Timestamp(..)
        | DataType::Date32
        | DataType::Time64(TimeUnit::Microsecond)
        | DataType::Interval(IntervalUnit::MonthDayNano) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => crate_reads(field.data_type()),
        DataType::Struct(fields) => fields.iter().all(|f| crate_reads(f.data_type())),
        DataType::Union(fields, _) => fields.iter().all(|(_, f)| crate_reads(f.data_type())),
        // An ENUM: `Value::from` downcasts the values to `StringArray`.
        DataType::Dictionary(key, value) => {
            matches!(**key, DataType::UInt8 | DataType::UInt16 | DataType::UInt32)
                && matches!(**value, DataType::Utf8)
        }
        // The crate downcasts a `Float16` column to `Float32Array` and
        // unwraps, so it panics. DuckDB has no half float.
        DataType::Float16
        | DataType::Null
        | DataType::Time32(_)
        | DataType::Time64(TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond)
        | DataType::Date64
        | DataType::Duration(_)
        | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
        | DataType::BinaryView
        | DataType::Utf8View
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Decimal256(..)
        | DataType::RunEndEncoded(..) => false,
    }
}

/// `Debug` prints the rendered `Display` text. A derived `Debug` would print
/// the plaintext of every field and wrapped error (#1919).
impl std::fmt::Debug for DuckDbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        rocky_core::secret_registry::fmt_rendered_debug(f, "DuckDbError", self)
    }
}

/// Query result matching the structure of rocky-databricks QueryResult.
#[derive(Debug)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
}

/// Where DuckDB keeps extensions, and whether it may fetch them.
///
/// The default (no directory, `offline = false`) keeps DuckDB's own
/// behaviour: its default extension directory, and `INSTALL` from the
/// network when an extension is not there yet.
///
/// Every extension Rocky loads, now `icu` and later `httpfs`, `postgres` or
/// `iceberg`, goes through this one directory, so one populated directory
/// serves a whole offline deployment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtensionOptions {
    /// The one directory Rocky sets as DuckDB's `extension_directories`.
    /// `None` leaves DuckDB's default.
    pub directory: Option<PathBuf>,
    /// Never fetch an extension from the network. A required extension that
    /// is missing from the directory is an error at connect.
    pub offline: bool,
}

impl ExtensionOptions {
    /// The extension settings of one `type = "duckdb"` adapter block.
    ///
    /// A relative `extension_directory` stays relative: DuckDB resolves it
    /// against the process working directory. An empty one counts as unset.
    #[must_use]
    pub fn from_adapter(cfg: &rocky_core::config::AdapterConfig) -> Self {
        Self {
            directory: cfg
                .extension_directory
                .as_ref()
                .map(rocky_core::env_string::EnvString::expose)
                .filter(|d| !d.is_empty())
                .map(PathBuf::from),
            offline: cfg.offline,
        }
    }

    /// The directory to hand DuckDB. An empty path counts as unset: DuckDB
    /// would otherwise get `['']` as its only extension directory.
    fn configured_directory(&self) -> Option<&Path> {
        self.directory
            .as_deref()
            .filter(|d| !d.as_os_str().is_empty())
    }

    /// The extension settings for a connection that no single adapter owns,
    /// such as the in-memory database `rocky test` runs models in.
    ///
    /// Reads every `type = "duckdb"` block. The connection is offline when
    /// any block sets `offline = true`, so one offline adapter is never
    /// overridden by another. The directory is the first one a block sets.
    /// A config with no DuckDB adapter gives the defaults.
    #[must_use]
    pub fn from_adapters<'a>(
        adapters: impl IntoIterator<Item = &'a rocky_core::config::AdapterConfig>,
    ) -> Self {
        let mut merged = Self::default();
        for cfg in adapters.into_iter().filter(|a| a.adapter_type == "duckdb") {
            let one = Self::from_adapter(cfg);
            merged.offline |= one.offline;
            if merged.directory.is_none() {
                merged.directory = one.directory;
            }
        }
        merged
    }
}

/// The message of [`DuckDbError::OfflineExtensionMissing`].
///
/// With a directory, it says how to fill that directory. Without one, a
/// `SET extension_directories = ['']` hint would be wrong, so it says to set
/// `extension_directory` in `rocky.toml` first.
fn offline_extension_missing_message(
    extension: &str,
    directory: Option<&str>,
    cause: &str,
    build: &str,
    build_dir: &str,
) -> String {
    match directory {
        Some(directory) => format!(
            "DuckDB offline mode needs the `{extension}` extension in '{directory}', but it could \
             not be loaded ({cause}). Offline mode never downloads extensions. Fill the directory \
             once while online: run `SET extension_directories = ['{directory}']; INSTALL \
             {extension};` in DuckDB, or copy `{extension}.duckdb_extension` for this DuckDB \
             build ({build}) into '{directory}/{build_dir}/'. Then connect again."
        ),
        None => format!(
            "DuckDB offline mode needs the `{extension}` extension in DuckDB's default extension \
             directory, but it could not be loaded ({cause}). Offline mode never downloads \
             extensions. Set `extension_directory` on the `type = \"duckdb\"` adapter in \
             rocky.toml, then fill that directory once while online: run \
             `SET extension_directories = ['<dir>']; INSTALL {extension};` in DuckDB, or copy \
             `{extension}.duckdb_extension` for this DuckDB build ({build}) into \
             '<dir>/{build_dir}/'. Then connect again."
        ),
    }
}

/// Quotes `value` as a SQL string literal.
pub(crate) fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The statement that makes `dir` DuckDB's only extension directory.
///
/// DuckDB 2.0 deprecates the single-valued `extension_directory` in favour
/// of the list-valued `extension_directories`. The path is one quoted
/// element, so a quote or a comma in it stays inside that element.
fn set_extension_directories_sql(dir: &Path) -> String {
    format!(
        "SET extension_directories = [{}]",
        sql_literal(&dir.to_string_lossy())
    )
}

/// The first of DuckDB's `extension_directories`, or an empty string when
/// the list is empty (DuckDB's default directory is in use; DuckDB 2.0 has
/// no setting that reports that default path).
fn first_extension_directory(conn: &Connection) -> String {
    conn.query_row(
        "SELECT current_setting('extension_directories')[1]",
        [],
        |r| r.get::<_, Option<String>>(0),
    )
    .ok()
    .flatten()
    .unwrap_or_default()
}

/// Applies the extension settings, then loads `icu`, before the connection
/// runs any statement.
fn prepare_extensions(conn: &Connection, opts: &ExtensionOptions) -> Result<(), DuckDbError> {
    let configured = opts.configured_directory();
    if let Some(dir) = configured {
        conn.execute_batch(&set_extension_directories_sql(dir))?;
    }
    if !opts.offline {
        load_icu(conn);
        return Ok(());
    }
    // Offline: an extension that DuckDB knows about is never installed on
    // demand, so no statement can reach the network behind our back.
    conn.execute_batch("SET autoinstall_known_extensions = false")?;
    if let Err(err) = conn.execute_batch("LOAD icu") {
        return Err(offline_extension_missing(conn, configured, "icu", &err));
    }
    Ok(())
}

/// The [`DuckDbError::OfflineExtensionMissing`] for `extension`, naming the
/// directory it was looked for in and the DuckDB build it must match.
pub(crate) fn offline_extension_missing(
    conn: &Connection,
    configured: Option<&Path>,
    extension: &'static str,
    err: &duckdb::Error,
) -> DuckDbError {
    let directory = match configured {
        Some(dir) => Some(dir.to_string_lossy().into_owned()),
        None => Some(first_extension_directory(conn)).filter(|d| !d.is_empty()),
    };
    let (version, platform): (String, String) = conn
        .query_row(
            "SELECT version(), platform FROM pragma_platform()",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap_or_default();
    DuckDbError::OfflineExtensionMissing {
        extension,
        directory,
        cause: err.to_string(),
        build_dir: format!("{version}/{platform}"),
        build: format!("{version}, {platform}"),
    }
}

/// Loads DuckDB's `icu` extension before the connection runs any statement.
///
/// The bundled DuckDB does not link `icu` statically (the `duckdb` crate's
/// `icu` feature needs a DuckDB source checkout and CMake). Without it,
/// `current_date`, `today()` and the time-zone-aware date arithmetic come
/// from an autoload that fires in the middle of binding the statement that
/// first uses them. With DuckDB 1.5.6 on macOS arm64 that mid-bind load was
/// observed to break the operator the binder was resolving:
/// `current_date + 1` failed with `No function matches ... '(DATE, INTEGER_LITERAL)'` and
/// an empty or unrelated candidate list (#2325). Loading `icu` here, between
/// statements, removes the mid-bind load.
///
/// `LOAD` reads the local extension cache. When the cache has no `icu`,
/// `INSTALL` downloads it from the DuckDB extension repository, which is
/// what the autoload did before. A failure is logged, not returned: a
/// project that never uses these functions must still open offline, and
/// one that does use them gets DuckDB's own "exists in the icu extension"
/// error at the statement. After one failed `INSTALL`, later connections in
/// the same process skip it, so an offline machine pays the network attempt
/// once, not on every open.
fn load_icu(conn: &Connection) {
    static INSTALL_FAILED: AtomicBool = AtomicBool::new(false);
    if conn.execute_batch("LOAD icu").is_ok() {
        return;
    }
    if INSTALL_FAILED.load(Ordering::Relaxed) {
        return;
    }
    if let Err(err) = conn.execute_batch("INSTALL icu; LOAD icu") {
        INSTALL_FAILED.store(true, Ordering::Relaxed);
        warn!(
            error = %err,
            "could not load the DuckDB icu extension; `current_date` and time-zone \
             functions will fail to bind until it is installed"
        );
    }
}

/// The extensions a sealed connection loads from the local directory before
/// it is sealed, since it can neither install nor autoload one.
const SEALED_EXTENSIONS: [&str; 2] = ["icu", "json"];

/// The open settings of a sealed connection: DuckDB never installs or
/// autoloads an extension. Both default on.
fn sealed_config() -> Result<duckdb::Config, DuckDbError> {
    Ok(duckdb::Config::default()
        .enable_autoload_extension(false)?
        .with("autoinstall_known_extensions", "false")?)
}

/// Seals a connection opened with [`sealed_config`], before it runs any
/// other statement.
///
/// `icu` and `json` are loaded from the local extension directory only,
/// never installed; a failure is logged, as in [`load_icu`]. Autoload is
/// off, so without `json` the `->>` operator and `json_extract` would not
/// bind at all. A query that needs a missing one fails with DuckDB's "is not
/// in the catalog, but it exists in the <name> extension". Then external
/// access is switched off: no statement, a view's body included, can read a
/// file outside the database or a URL. Last, the configuration is locked,
/// so no statement can switch autoload or external access back on.
///
/// The order matters. With external access off, DuckDB refuses `LOAD`, so
/// both must load first. Probed on the bundled DuckDB: a view over a CSV
/// file is refused with "file system operations are disabled by
/// configuration", and without the lock `SET autoload_known_extensions =
/// true` succeeds.
fn seal_connection(conn: &Connection, opts: &ExtensionOptions) -> Result<(), DuckDbError> {
    if let Some(dir) = opts.configured_directory() {
        conn.execute_batch(&set_extension_directories_sql(dir))?;
    }
    for extension in SEALED_EXTENSIONS {
        if let Err(err) = conn.execute_batch(&format!("LOAD {extension}")) {
            warn!(
                error = %err,
                extension,
                "could not load a DuckDB extension from the local directory; a sealed \
                 connection never installs it"
            );
        }
    }
    conn.execute_batch("SET enable_external_access = false; SET lock_configuration = true")?;
    Ok(())
}

/// Opens the database file at `path` read-only and sealed.
fn sealed_file_connection(path: &Path, opts: &ExtensionOptions) -> Result<Connection, DuckDbError> {
    let config = sealed_config()?.access_mode(duckdb::AccessMode::ReadOnly)?;
    let conn = Connection::open_with_flags(path, config)?;
    seal_connection(&conn, opts)?;
    Ok(conn)
}

/// DuckDB local connector for testing and development.
pub struct DuckDbConnector {
    conn: Connection,
    /// The profile output file of a measured statement whose
    /// `PRAGMA disable_profiling` did not succeed (an aborted transaction
    /// rejects it). `Some` means profiling may still be on. Every entry point
    /// turns it off first; the file is deleted only once that worked.
    profile_file: std::cell::RefCell<Option<tempfile::NamedTempFile>>,
    /// The share of the file's instance; `None` for an in-memory database.
    /// Declared after `conn`, so the connection closes first.
    lease: Option<instance::Lease>,
}

impl DuckDbConnector {
    /// Creates an in-memory DuckDB database.
    pub fn in_memory() -> Result<Self, DuckDbError> {
        Self::in_memory_with(&ExtensionOptions::default())
    }

    /// Creates an in-memory DuckDB database with explicit extension settings.
    pub fn in_memory_with(opts: &ExtensionOptions) -> Result<Self, DuckDbError> {
        let conn = Connection::open_in_memory()?;
        prepare_extensions(&conn, opts)?;
        Ok(DuckDbConnector {
            conn,
            profile_file: std::cell::RefCell::new(None),
            lease: None,
        })
    }

    /// Wraps what [`instance::open`] returned for a database file.
    fn from_file((conn, lease): (Connection, Option<instance::Lease>)) -> Self {
        DuckDbConnector {
            conn,
            profile_file: std::cell::RefCell::new(None),
            lease,
        }
    }

    /// Opens or creates a persistent DuckDB database file.
    pub fn open(path: &Path) -> Result<Self, DuckDbError> {
        Self::open_with(path, &ExtensionOptions::default())
    }

    /// Opens or creates a persistent database with explicit extension settings.
    ///
    /// All connections of this process to one file share one instance; see
    /// [`instance`].
    ///
    /// # Errors
    ///
    /// The file cannot be opened, or this process already has it open
    /// read-only or with other extension settings.
    pub fn open_with(path: &Path, opts: &ExtensionOptions) -> Result<Self, DuckDbError> {
        instance::open(path, instance::Mode::ReadWrite, opts, || {
            let conn = Connection::open(path)?;
            prepare_extensions(&conn, opts)?;
            Ok(conn)
        })
        .map(Self::from_file)
    }

    /// Opens an existing database read-only. Nothing is created, and DuckDB
    /// refuses every statement that would change the database.
    ///
    /// # Errors
    ///
    /// The file does not exist, is locked by a writer, or is not a database,
    /// or this process already has it open in another mode.
    pub fn open_read_only_with(path: &Path, opts: &ExtensionOptions) -> Result<Self, DuckDbError> {
        instance::open(path, instance::Mode::ReadOnly, opts, || {
            let config = duckdb::Config::default().access_mode(duckdb::AccessMode::ReadOnly)?;
            let conn = Connection::open_with_flags(path, config)?;
            prepare_extensions(&conn, opts)?;
            Ok(conn)
        })
        .map(Self::from_file)
    }

    /// Opens an existing database read-only and sealed: no statement can
    /// reach a file outside the database, the network, or the extension
    /// repository. See [`seal_connection`].
    ///
    /// # Errors
    ///
    /// As [`Self::open_read_only_with`], or a seal setting was refused.
    pub fn open_sealed_read_only_with(
        path: &Path,
        opts: &ExtensionOptions,
    ) -> Result<Self, DuckDbError> {
        instance::open(path, instance::Mode::Sealed, opts, || {
            sealed_file_connection(path, opts)
        })
        .map(Self::from_file)
    }

    /// The functions and macros in the default schema of the default database
    /// at `path`, the only ones a call with no schema reaches (#2751).
    ///
    /// When this process already has the file open, in any mode, the query
    /// runs on that instance. Otherwise the file is opened sealed and closed
    /// again; a concurrent open of it waits for that. Every
    /// function in the query is called as `system.main.<name>`, so a macro in
    /// the file cannot shadow it.
    ///
    /// # Errors
    ///
    /// The file cannot be opened, or the query fails.
    pub fn default_schema_function_names(
        path: &Path,
        opts: &ExtensionOptions,
    ) -> Result<Vec<String>, DuckDbError> {
        let result = instance::transient(
            path,
            || sealed_file_connection(path, opts),
            |conn| {
                Self::from_file((conn, None)).execute_sql(
                    "SELECT function_name FROM system.main.duckdb_functions() \
                     WHERE NOT internal \
                     AND database_name = system.main.current_database() \
                     AND schema_name = system.main.current_schema()",
                )
            },
        )?;
        Ok(result
            .rows
            .into_iter()
            .filter_map(|row| match row.into_iter().next()? {
                serde_json::Value::String(name) => Some(name),
                _ => None,
            })
            .collect())
    }

    /// An in-memory database, sealed as [`Self::open_sealed_read_only_with`].
    ///
    /// # Errors
    ///
    /// A seal setting was refused.
    pub fn in_memory_sealed_with(opts: &ExtensionOptions) -> Result<Self, DuckDbError> {
        let conn = Connection::open_in_memory_with_flags(sealed_config()?)?;
        seal_connection(&conn, opts)?;
        Ok(DuckDbConnector {
            conn,
            profile_file: std::cell::RefCell::new(None),
            lease: None,
        })
    }

    /// Executes a SQL statement and returns results.
    pub fn execute_sql(&self, sql: &str) -> Result<QueryResult, DuckDbError> {
        self.ensure_profiling_off();
        debug!(sql = sql, "executing DuckDB SQL");

        let mut stmt = self.conn.prepare(sql)?;
        let mut result_rows = stmt.query(params![])?;

        // Get column info from the result set
        let stmt_ref = result_rows.as_ref().expect("query not executed");
        let column_count = stmt_ref.column_count();
        let columns: Vec<String> = (0..column_count)
            .map(|i| stmt_ref.column_name(i).map_or("?", |v| v).to_string())
            .collect();
        // DuckDB 2.0 exports an untyped NULL (`SELECT NULL AS x`) as an Arrow
        // `Null` column; 1.x exported it as `int32`. The `duckdb` crate's
        // `row.get` panics (`unreachable!`) on that type, so such a column is
        // read as NULL without asking the crate.
        // Any other type the crate cannot read (`TIME_NS`, an untyped NULL
        // inside a list or struct) panics the same way, and there is no
        // value to substitute, so it is an error that names the column.
        // With no row there is nothing to read, so a zero-row query that asks
        // only for the column names succeeds.
        let mut null_typed = Vec::with_capacity(column_count);
        let mut unreadable = None;
        for (i, column) in columns.iter().enumerate() {
            let data_type = stmt_ref.column_type(i);
            let is_null_typed = data_type == arrow::datatypes::DataType::Null;
            if !is_null_typed && !crate_reads(&data_type) && unreadable.is_none() {
                unreadable = Some((column.clone(), data_type.to_string()));
            }
            null_typed.push(is_null_typed);
        }

        let mut rows = Vec::new();
        while let Some(row) = result_rows.next()? {
            if let Some((column, data_type)) = unreadable {
                return Err(DuckDbError::UnreadableColumnType { column, data_type });
            }
            let mut values = Vec::with_capacity(column_count);
            for (i, &is_null_typed) in null_typed.iter().enumerate() {
                if is_null_typed {
                    values.push(serde_json::Value::Null);
                    continue;
                }
                let val: Value = row.get(i)?;
                let json_val = match val {
                    Value::Null => serde_json::Value::Null,
                    Value::Boolean(b) => serde_json::Value::String(b.to_string()),
                    Value::TinyInt(n) => serde_json::Value::String(n.to_string()),
                    Value::SmallInt(n) => serde_json::Value::String(n.to_string()),
                    Value::Int(n) => serde_json::Value::String(n.to_string()),
                    Value::BigInt(n) => serde_json::Value::String(n.to_string()),
                    // Unsigned integers — DuckDB's `hash()` returns UBIGINT
                    // and `SUM(hash(...))` widens to HUGEINT, so both arms
                    // matter for partition-checksum aggregation (Layer 0).
                    Value::UTinyInt(n) => serde_json::Value::String(n.to_string()),
                    Value::USmallInt(n) => serde_json::Value::String(n.to_string()),
                    Value::UInt(n) => serde_json::Value::String(n.to_string()),
                    Value::UBigInt(n) => serde_json::Value::String(n.to_string()),
                    Value::HugeInt(n) => serde_json::Value::String(n.to_string()),
                    Value::UHugeInt(n) => serde_json::Value::String(n.to_string()),
                    Value::Float(n) => serde_json::Value::String(n.to_string()),
                    Value::Double(n) => serde_json::Value::String(n.to_string()),
                    Value::Text(s) => serde_json::Value::String(s),
                    Value::Timestamp(unit, val) => {
                        // Convert timestamp to an RFC 3339 string, keeping
                        // whatever sub-second precision `unit` carries. This
                        // cell is the read side of `MAX(<timestamp_column>)`
                        // for incremental replication watermarks
                        // (`query_target_max_timestamp` in
                        // rocky-cli/src/commands/run.rs) — truncating to
                        // whole seconds here made every fractional-second
                        // watermark re-copy the newest source rows on the
                        // next run (#2004).
                        let (secs, nanos) = match unit {
                            duckdb::types::TimeUnit::Second => (val, 0),
                            duckdb::types::TimeUnit::Millisecond => {
                                (val.div_euclid(1_000), val.rem_euclid(1_000) * 1_000_000)
                            }
                            duckdb::types::TimeUnit::Microsecond => {
                                (val.div_euclid(1_000_000), val.rem_euclid(1_000_000) * 1_000)
                            }
                            duckdb::types::TimeUnit::Nanosecond => {
                                (val.div_euclid(1_000_000_000), val.rem_euclid(1_000_000_000))
                            }
                        };
                        serde_json::Value::String(
                            chrono::DateTime::from_timestamp(secs, nanos as u32)
                                .map(|dt| dt.to_rfc3339())
                                .unwrap_or_default(),
                        )
                    }
                    // A DATE is days since the Unix epoch. `run_content_addressed`
                    // parses this cell back with `%Y-%m-%d` to build a
                    // `Date32Array`, so the format is a contract, not a
                    // presentation choice.
                    Value::Date32(days) => serde_json::Value::String(
                        chrono::DateTime::from_timestamp(i64::from(days) * 86_400, 0)
                            .map(|dt| dt.date_naive().to_string())
                            .unwrap_or_default(),
                    ),
                    Value::Time64(unit, val) => {
                        let (secs, nanos) = match unit {
                            duckdb::types::TimeUnit::Second => (val, 0),
                            duckdb::types::TimeUnit::Millisecond => {
                                (val.div_euclid(1_000), val.rem_euclid(1_000) * 1_000_000)
                            }
                            duckdb::types::TimeUnit::Microsecond => {
                                (val.div_euclid(1_000_000), val.rem_euclid(1_000_000) * 1_000)
                            }
                            duckdb::types::TimeUnit::Nanosecond => {
                                (val.div_euclid(1_000_000_000), val.rem_euclid(1_000_000_000))
                            }
                        };
                        serde_json::Value::String(
                            u32::try_from(secs)
                                .ok()
                                .and_then(|s| {
                                    chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                                        s,
                                        nanos as u32,
                                    )
                                })
                                .map(|t| t.format("%H:%M:%S%.f").to_string())
                                .unwrap_or_default(),
                        )
                    }
                    // Exact by construction: DuckDB's own decimal carrier
                    // renders its digits, where `f64` would round them.
                    Value::Decimal(d) => serde_json::Value::String(d.to_string()),
                    Value::Enum(s) => serde_json::Value::String(s),
                    // Deliberately left: the composite and binary carriers
                    // (`Blob`, `Geometry`, `List`, `Array`, `Struct`, `Map`,
                    // `Union`). Each needs a JSON shape decided on its own —
                    // base64, a nested array, an object — and more than twenty
                    // call sites read these cells. They are a separate change;
                    // until then they arrive as their `Debug` form, which is
                    // wrong but at least visibly so.
                    _ => serde_json::Value::String(format!("{val:?}")),
                };
                values.push(json_val);
            }
            rows.push(values);
        }

        Ok(QueryResult { columns, rows })
    }

    /// Attach the `[[attach]]` catalogs to this connection; see
    /// [`attach::attach_catalogs`]. `own_catalog` is the database's own
    /// catalog name, which no alias may take.
    ///
    /// # Errors
    ///
    /// An invalid alias, a missing extension, or a failed secret or attach.
    pub fn attach_catalogs(
        &self,
        entries: &[rocky_core::config::DuckDbAttach],
        own_catalog: &str,
        opts: &ExtensionOptions,
    ) -> Result<(), DuckDbError> {
        let attach = || {
            attach::attach_catalogs(
                &self.conn,
                entries,
                own_catalog,
                opts.configured_directory(),
                opts.offline,
            )
        };
        match &self.lease {
            // Only compared in memory, never logged or stored.
            Some(lease) => lease.attach_once(
                serde_json::to_string(entries).map_err(|_| DuckDbError::AttachedDifferently)?,
                attach,
            ),
            None => attach(),
        }
    }

    /// Executes a SQL statement without returning results.
    pub fn execute_statement(&self, sql: &str) -> Result<(), DuckDbError> {
        debug!(sql = sql, "executing DuckDB statement");
        self.ensure_profiling_off();
        self.conn.execute_batch(sql)?;
        Ok(())
    }

    /// Executes `sql` like [`Self::execute_statement`] and returns the rows
    /// it changed, when DuckDB counts them.
    ///
    /// DuckDB counts the rows of one `INSERT`, `UPDATE`, `DELETE` or
    /// `MERGE` statement; a `MERGE` counts every row it inserted, updated or
    /// deleted. Anything else (DDL, a transaction statement, a batch of
    /// several statements) runs as before and returns `None`: unknown, never
    /// a guessed zero.
    pub fn execute_statement_counting_rows(&self, sql: &str) -> Result<Option<u64>, DuckDbError> {
        debug!(sql = sql, "executing DuckDB statement");
        self.ensure_profiling_off();
        self.run_counting_rows(sql)
    }

    /// The statement part of [`Self::execute_statement_counting_rows`], with
    /// no profiling reset, so a profiled caller can use it too.
    pub(crate) fn run_counting_rows(&self, sql: &str) -> Result<Option<u64>, DuckDbError> {
        if !counts_changed_rows(sql) {
            self.conn.execute_batch(sql)?;
            return Ok(None);
        }
        let changed = self.conn.prepare(sql)?.execute([])?;
        Ok(u64::try_from(changed).ok())
    }

    /// Keep both DDL statements on the same connection and roll back either
    /// failure before another adapter call can acquire the connection lock.
    pub fn atomic_drop_and_create(
        &self,
        drop_sql: &str,
        create_sql: &str,
    ) -> Result<(), DuckDbError> {
        self.ensure_profiling_off();
        self.conn.execute_batch("BEGIN TRANSACTION")?;
        let result = self
            .conn
            .execute_batch(drop_sql)
            .and_then(|()| self.conn.execute_batch(create_sql));
        if let Err(cause) = result {
            return match self.conn.execute_batch("ROLLBACK") {
                Ok(()) => Err(DuckDbError::KindSwitchRolledBack(cause)),
                Err(rollback) => Err(DuckDbError::KindSwitchRollbackFailed {
                    cause: Box::new(cause),
                    rollback: Box::new(rollback),
                }),
            };
        }
        self.conn
            .execute_batch("COMMIT")
            .map_err(DuckDbError::KindSwitchCommitUncertain)
    }

    /// Execute `sql` via DuckDB's native `query_arrow` and return a single
    /// workspace `arrow::record_batch::RecordBatch`.
    ///
    /// Backs [`crate::adapter::DuckDbWarehouseAdapter::fetch_arrow_batch`].
    /// Since `duckdb 1.20000` pins workspace `arrow 60`, the batches returned
    /// by `query_arrow` are type-compatible with the workspace and no IPC
    /// roundtrip is needed — multi-batch result sets are concatenated into
    /// one via `arrow::compute::concat_batches`.
    ///
    /// # Errors
    ///
    /// Surfaces any underlying [`duckdb::Error`] from `prepare` /
    /// `query_arrow`, and arrow concat failures wrapped as
    /// [`DuckDbError::Arrow`]. Returns `DuckDbError::NoRows` when the
    /// statement produces zero batches (e.g. DDL).
    pub fn query_arrow_batch(
        &self,
        sql: &str,
    ) -> Result<arrow::record_batch::RecordBatch, DuckDbError> {
        use arrow::record_batch::RecordBatch;

        debug!(sql = sql, "executing DuckDB query_arrow");
        self.ensure_profiling_off();
        let mut stmt = self.conn.prepare(sql)?;
        let batches: Vec<RecordBatch> = stmt.query_arrow(params![])?.collect();

        match batches.len() {
            0 => Err(DuckDbError::NoRows),
            1 => Ok(batches.into_iter().next().expect("len==1")),
            _ => {
                let schema = batches[0].schema();
                arrow::compute::concat_batches(&schema, batches.iter())
                    .map_err(|e| DuckDbError::Arrow(e.to_string()))
            }
        }
    }

    /// Creates a table from a schema definition (for test setup).
    pub fn create_table(&self, table: &str, columns: &[(&str, &str)]) -> Result<(), DuckDbError> {
        let cols: Vec<String> = columns
            .iter()
            .map(|(name, dtype)| format!("{name} {dtype}"))
            .collect();
        let sql = format!("CREATE TABLE IF NOT EXISTS {table} ({})", cols.join(", "));
        self.execute_statement(&sql)
    }

    /// Inserts a row into a table (for test setup).
    pub fn insert_row(&self, table: &str, values: &[&str]) -> Result<(), DuckDbError> {
        let sql = format!("INSERT INTO {table} VALUES ({})", values.join(", "));
        self.execute_statement(&sql)
    }
}

/// True for SQL DuckDB returns a changed-row count for: one statement whose
/// first word is `INSERT`, `UPDATE`, `DELETE` or `MERGE`. A `;` anywhere but
/// at the end (even inside a literal) reads as a batch, which is not
/// counted.
fn counts_changed_rows(sql: &str) -> bool {
    let trimmed = sql.trim().trim_end_matches(';');
    if trimmed.contains(';') {
        return false;
    }
    let first = trimmed
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()
        .unwrap_or_default();
    ["INSERT", "UPDATE", "DELETE", "MERGE"]
        .iter()
        .any(|keyword| first.eq_ignore_ascii_case(keyword))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sealed connection reads its own tables, refuses a view over a file
    /// outside the database and a URL, installs nothing, and cannot unseal
    /// itself. The plain read-only open reads the same view.
    #[test]
    fn a_sealed_connection_reads_only_its_database() {
        let dir = tempfile::tempdir().unwrap();
        let outside = dir.path().join("outside.csv");
        std::fs::write(&outside, "a\n7\n").unwrap();
        let db = dir.path().join("w.duckdb");
        DuckDbConnector::open(&db)
            .unwrap()
            .execute_statement(&format!(
                "CREATE TABLE t AS SELECT 1 AS a; \
                 CREATE VIEW v AS SELECT * FROM read_csv({})",
                sql_literal(&outside.display().to_string())
            ))
            .unwrap();
        let opts = ExtensionOptions::default();

        let open = DuckDbConnector::open_read_only_with(&db, &opts).unwrap();
        assert_eq!(open.execute_sql("SELECT a FROM v").unwrap().rows.len(), 1);
        drop(open);

        let sealed = DuckDbConnector::open_sealed_read_only_with(&db, &opts).unwrap();
        assert_eq!(sealed.execute_sql("SELECT a FROM t").unwrap().rows.len(), 1);
        let refused = sealed
            .execute_sql("SELECT a FROM v")
            .unwrap_err()
            .to_string();
        assert!(refused.contains("disabled by configuration"), "{refused}");
        let url = sealed
            .execute_sql("SELECT count(*) FROM 'https://example.invalid/x.parquet'")
            .unwrap_err()
            .to_string();
        assert!(
            !url.contains("HTTP") && !url.contains("hostname"),
            "a sealed connection tried the network: {url}"
        );
        for unseal in [
            "INSTALL icu",
            "SET enable_external_access = true",
            "SET autoload_known_extensions = true",
            "SET autoinstall_known_extensions = true",
        ] {
            assert!(
                sealed.execute_statement(unseal).is_err(),
                "a sealed connection ran `{unseal}`"
            );
        }

        let memory = DuckDbConnector::in_memory_sealed_with(&opts).unwrap();
        let refused = memory
            .execute_sql(&format!(
                "SELECT * FROM read_csv({})",
                sql_literal(&outside.display().to_string())
            ))
            .unwrap_err()
            .to_string();
        assert!(refused.contains("disabled by configuration"), "{refused}");
    }

    /// A sealed connection opens with DuckDB's extension install and autoload
    /// switched off, and keeps them off. Both default on.
    #[test]
    fn a_sealed_connection_never_installs_or_autoloads() {
        let setting = |conn: &DuckDbConnector, name: &str| -> String {
            conn.conn
                .query_row(
                    &format!("SELECT current_setting('{name}')::VARCHAR"),
                    [],
                    |r| r.get(0),
                )
                .unwrap()
        };
        let plain = DuckDbConnector::in_memory().unwrap();
        assert_eq!(setting(&plain, "autoinstall_known_extensions"), "true");
        assert_eq!(setting(&plain, "autoload_known_extensions"), "true");
        let sealed = DuckDbConnector::in_memory_sealed_with(&ExtensionOptions::default()).unwrap();
        for name in [
            "autoinstall_known_extensions",
            "autoload_known_extensions",
            "enable_external_access",
        ] {
            assert_eq!(setting(&sealed, name), "false", "{name}");
        }
    }

    /// A sealed connection still reads JSON: `json` is loaded from the local
    /// extension directory before the seal. Skipped, and says so, when the
    /// machine has no local `json` extension for this DuckDB build.
    #[test]
    fn a_sealed_connection_reads_a_json_view() {
        let probe = Connection::open_in_memory().unwrap();
        if probe
            .execute_batch("SET autoinstall_known_extensions = false; LOAD json")
            .is_err()
        {
            eprintln!("SKIPPED: no local DuckDB `json` extension on this machine");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("w.duckdb");
        DuckDbConnector::open(&db)
            .unwrap()
            .execute_statement(
                "CREATE TABLE raw AS SELECT '{\"k\": \"v\"}'::JSON AS j; \
                 CREATE VIEW extracted AS SELECT j->>'k' AS a, json_extract(j, '$.k') AS b FROM raw",
            )
            .unwrap();
        let sealed =
            DuckDbConnector::open_sealed_read_only_with(&db, &ExtensionOptions::default()).unwrap();
        let result = sealed.execute_sql("SELECT a, b FROM extracted").unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], serde_json::json!("v"));
    }

    /// DuckDB counts the rows a DML statement changed, including both arms
    /// of a MERGE. Other statements report no count rather than zero.
    #[test]
    fn a_dml_statement_reports_the_rows_it_changed() {
        let db = DuckDbConnector::in_memory().unwrap();
        assert_eq!(
            db.execute_statement_counting_rows("CREATE TABLE t (id INTEGER, v INTEGER)")
                .unwrap(),
            None,
            "DDL has no count"
        );
        assert_eq!(
            db.execute_statement_counting_rows("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
                .unwrap(),
            Some(3)
        );
        // Two keys match (updated) and one is new (inserted): three touched.
        let merge = "MERGE INTO t USING (SELECT * FROM (VALUES (2, 21), (3, 31), (4, 40)) \
                     AS s(id, v)) AS s ON t.id = s.id \
                     WHEN MATCHED THEN UPDATE SET v = s.v \
                     WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)";
        assert_eq!(db.execute_statement_counting_rows(merge).unwrap(), Some(3));
        assert_eq!(
            db.execute_statement_counting_rows("delete from t where id = 1;")
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            db.execute_statement_counting_rows(
                "INSERT INTO t VALUES (9, 9); INSERT INTO t VALUES (8, 8)"
            )
            .unwrap(),
            None,
            "a batch is not counted"
        );
        assert_eq!(db.execute_statement_counting_rows("BEGIN").unwrap(), None);
        assert_eq!(db.execute_statement_counting_rows("COMMIT").unwrap(), None);
        let rows = db.execute_sql("SELECT count(*) FROM t").unwrap().rows;
        assert_eq!(
            rocky_core::checks::cell_as_u64(rows[0].first()),
            Some(5),
            "every statement ran"
        );
    }

    fn setting(db: &DuckDbConnector, name: &str) -> String {
        let sql = format!("SELECT current_setting('{name}')::VARCHAR");
        db.execute_sql(&sql).unwrap().rows[0][0]
            .as_str()
            .unwrap()
            .to_string()
    }

    /// `from_adapters` merges the `type = "duckdb"` blocks: the first
    /// configured directory wins, and `offline` is OR'd across blocks.
    #[test]
    fn from_adapters_takes_the_first_directory_and_ors_offline() {
        let adapter = |value: serde_json::Value| -> rocky_core::config::AdapterConfig {
            serde_json::from_value(value).unwrap()
        };
        let adapters = [
            adapter(serde_json::json!({"type": "duckdb"})),
            adapter(serde_json::json!({
                "type": "duckdb", "extension_directory": "/first", "offline": true
            })),
            adapter(serde_json::json!({
                "type": "duckdb", "extension_directory": "/second", "offline": false
            })),
            adapter(serde_json::json!({
                "type": "snowflake", "extension_directory": "/other", "offline": true
            })),
        ];
        let merged = ExtensionOptions::from_adapters(&adapters);
        assert_eq!(merged.directory, Some(PathBuf::from("/first")));
        assert!(merged.offline);

        let reversed = ExtensionOptions::from_adapters(adapters[..1].iter().chain(&adapters[2..3]));
        assert_eq!(reversed.directory, Some(PathBuf::from("/second")));
        assert!(!reversed.offline);
    }

    /// The configured directory reaches DuckDB's `extension_directories` as
    /// its only element, and
    /// offline mode turns auto-install off. The directory is empty, so the
    /// connect fails at `LOAD icu`; the settings are read from the raw
    /// connection afterwards. No network is used.
    #[test]
    fn extension_options_reach_the_duckdb_settings() {
        let dir = tempfile::tempdir().unwrap();
        let opts = ExtensionOptions {
            directory: Some(dir.path().to_path_buf()),
            offline: true,
        };
        let conn = Connection::open_in_memory().unwrap();
        let err = prepare_extensions(&conn, &opts).unwrap_err();
        assert!(matches!(err, DuckDbError::OfflineExtensionMissing { .. }));
        let (dir_setting, len): (String, i64) = conn
            .query_row(
                "SELECT current_setting('extension_directories')[1], \
                 len(current_setting('extension_directories'))",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(dir_setting, dir.path().to_string_lossy());
        assert_eq!(len, 1, "the configured directory is the only one");
        let deprecated: String = conn
            .query_row("SELECT current_setting('extension_directory')", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(deprecated, "", "the deprecated setting is left alone");
        let auto: bool = conn
            .query_row(
                "SELECT current_setting('autoinstall_known_extensions')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!auto, "offline mode must switch auto-install off");
    }

    /// A directory whose name holds a quote and a comma is one list element,
    /// unchanged: the quote is escaped and the comma stays inside the
    /// string. No network is used.
    #[test]
    fn a_directory_with_a_quote_and_a_comma_is_one_list_element() {
        let base = tempfile::tempdir().unwrap();
        let dir = base.path().join("it's, here");
        let opts = ExtensionOptions {
            directory: Some(dir.clone()),
            offline: true,
        };
        let conn = Connection::open_in_memory().unwrap();
        let err = prepare_extensions(&conn, &opts).unwrap_err();
        assert!(matches!(err, DuckDbError::OfflineExtensionMissing { .. }));
        let (first, len): (String, i64) = conn
            .query_row(
                "SELECT current_setting('extension_directories')[1], \
                 len(current_setting('extension_directories'))",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(first, dir.to_string_lossy());
        assert_eq!(len, 1);
        assert_eq!(first_extension_directory(&conn), dir.to_string_lossy());
    }

    /// Offline with no directory configured: the error says DuckDB's default
    /// directory was used and asks for `extension_directory` in rocky.toml,
    /// never `SET extension_directories = ['']`. An empty configured path
    /// counts as unset and never reaches DuckDB. `home_directory` points
    /// DuckDB's default at an empty temp directory, so a local cache cannot
    /// satisfy the load. No network is used.
    #[test]
    fn offline_with_no_directory_names_the_default_and_the_config_key() {
        for directory in [None, Some(PathBuf::new())] {
            let home = tempfile::tempdir().unwrap();
            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(&format!(
                "SET home_directory = {}",
                sql_literal(&home.path().to_string_lossy())
            ))
            .unwrap();
            let opts = ExtensionOptions {
                directory: directory.clone(),
                offline: true,
            };
            let err = prepare_extensions(&conn, &opts).unwrap_err();
            let DuckDbError::OfflineExtensionMissing {
                directory: named, ..
            } = &err
            else {
                panic!("expected OfflineExtensionMissing, got: {err}");
            };
            assert_eq!(named, &None, "{directory:?}");
            let msg = err.to_string();
            assert!(
                msg.contains("DuckDB's default extension directory"),
                "{msg}"
            );
            assert!(msg.contains("Set `extension_directory`"), "{msg}");
            assert!(!msg.contains("['']"), "{msg}");
            assert!(!msg.contains("in ''"), "{msg}");
            assert!(msg.contains("never downloads"), "{msg}");
            // DuckDB's own cause names the file it looked for.
            assert!(msg.contains(&*home.path().to_string_lossy()), "{msg}");
            let len: i64 = conn
                .query_row(
                    "SELECT len(current_setting('extension_directories'))",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(len, 0, "an empty path must not become ['']");
        }
    }

    /// `extension_directory = ""` in rocky.toml counts as unset.
    #[test]
    fn an_empty_extension_directory_in_config_is_unset() {
        let cfg: rocky_core::config::AdapterConfig = serde_json::from_value(serde_json::json!({
            "type": "duckdb", "extension_directory": "", "offline": true
        }))
        .unwrap();
        let opts = ExtensionOptions::from_adapter(&cfg);
        assert_eq!(opts.directory, None);
        assert!(opts.offline);
    }

    /// With no directory configured, the error falls back to DuckDB's own
    /// list, which is empty by default.
    #[test]
    fn first_extension_directory_is_empty_by_default() {
        let conn = Connection::open_in_memory().unwrap();
        assert_eq!(first_extension_directory(&conn), "");
    }

    /// Without the new settings nothing changes: auto-install stays on.
    #[test]
    fn default_options_leave_the_duckdb_settings_alone() {
        assert_eq!(ExtensionOptions::default().directory, None);
        assert!(!ExtensionOptions::default().offline);
        let db = DuckDbConnector::in_memory().unwrap();
        assert_eq!(setting(&db, "autoinstall_known_extensions"), "true");
    }

    /// Offline mode with no `icu` in the directory is a connect error that
    /// names the directory and how to fill it. No network is used: offline
    /// mode never installs.
    #[test]
    fn offline_with_an_empty_directory_is_a_clear_error() {
        let dir = tempfile::tempdir().unwrap();
        let opts = ExtensionOptions {
            directory: Some(dir.path().to_path_buf()),
            offline: true,
        };
        let err = DuckDbConnector::in_memory_with(&opts).err().unwrap();
        let msg = err.to_string();
        assert!(
            msg.contains(&*dir.path().to_string_lossy()),
            "must name the directory: {msg}"
        );
        assert!(
            msg.contains("INSTALL icu"),
            "must say how to fill it: {msg}"
        );
        assert!(msg.contains("never downloads"), "{msg}");
        // The message names the build, so the user fills the right
        // `<version>/<platform>` directory. DuckDB 2.0 made
        // `pragma_platform` a table function; a scalar call failed and left
        // the build empty.
        let platform: String = Connection::open_in_memory()
            .unwrap()
            .query_row("SELECT platform FROM pragma_platform()", [], |r| r.get(0))
            .unwrap();
        assert!(!platform.is_empty());
        assert!(msg.contains(&platform), "must name the platform: {msg}");
        assert!(
            std::fs::read_dir(dir.path()).unwrap().next().is_none(),
            "offline mode must not write into the directory"
        );
    }

    /// Offline mode loads `icu` from a populated directory and a time-zone
    /// query works. Filling the directory the first time needs the network
    /// (one `INSTALL icu`), so the test is ignored by default; the connect
    /// under test is offline.
    #[test]
    #[ignore = "needs the network once to INSTALL icu into a temp directory"]
    fn offline_loads_icu_from_a_populated_directory() {
        let dir = tempfile::tempdir().unwrap();
        {
            let online = Connection::open_in_memory().unwrap();
            online
                .execute_batch(&format!(
                    "{}; INSTALL icu",
                    set_extension_directories_sql(dir.path())
                ))
                .expect("populating the directory needs the network");
        }
        let opts = ExtensionOptions {
            directory: Some(dir.path().to_path_buf()),
            offline: true,
        };
        let db = DuckDbConnector::in_memory_with(&opts).unwrap();
        assert_eq!(setting(&db, "autoinstall_known_extensions"), "false");
        let r = db
            .execute_sql(
                "SELECT strftime('2024-01-01 12:00:00+00'::TIMESTAMPTZ AT TIME ZONE \
                 'America/New_York', '%H')",
            )
            .unwrap();
        assert_eq!(r.rows[0][0], serde_json::json!("07"));
        let loaded = db
            .execute_sql("SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'icu'")
            .unwrap();
        assert_eq!(loaded.rows[0][0], serde_json::json!("true"));
    }

    /// `current_date + 1` must bind as the FIRST statement on a fresh
    /// connection. `current_date` lives in DuckDB's `icu` extension; when
    /// its autoload fired while DuckDB was binding the `+`, the `+` had no
    /// overloads left and the statement failed with
    /// `No function matches ... '(DATE, INTEGER_LITERAL)'` (#2325). The
    /// expected value is computed inside the same statement, so the test
    /// does not depend on the clock or the session time zone.
    #[test]
    fn current_date_plus_one_binds_on_a_fresh_connection() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db
            .execute_sql("SELECT (current_date + 1) - current_date AS days")
            .unwrap();
        assert_eq!(result.rows[0][0], "1");
    }

    /// The bind failure above reproduces only on some platforms (macOS
    /// arm64, not Linux CI). This pins the fix itself on every platform:
    /// `icu` is loaded before the first statement runs.
    #[test]
    fn icu_is_loaded_before_the_first_statement() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db
            .execute_sql("SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'icu'")
            .unwrap();
        assert_eq!(result.rows[0][0], "true");
    }

    /// The same failure with an interval: the recorded dbt Stripe package
    /// builds its date spine from `current_date + interval 1 month`.
    #[test]
    fn current_date_plus_an_interval_binds_on_a_fresh_connection() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db
            .execute_sql(
                "SELECT date_diff('month', current_date, current_date + interval 1 month) AS months",
            )
            .unwrap();
        assert_eq!(result.rows[0][0], "1");
    }

    /// A file-backed database goes through `open`, not `in_memory`; both
    /// must load `icu` the same way.
    #[test]
    fn current_date_plus_one_binds_on_a_fresh_file_database() {
        let dir = tempfile::tempdir().unwrap();
        let db = DuckDbConnector::open(&dir.path().join("fresh.duckdb")).unwrap();
        let result = db
            .execute_sql("SELECT (current_date + 1) - current_date AS days")
            .unwrap();
        assert_eq!(result.rows[0][0], "1");
    }

    /// A `DATE` is the shape `run_content_addressed` parses back, and the
    /// shape a person reads in `rocky preview rows`. Before the `Date32` arm
    /// existed it fell to the wildcard and arrived as `Date32(20701)`, which
    /// the content-addressed path then refused to parse.
    #[test]
    fn a_date_column_is_an_iso_date_not_the_drivers_debug_form() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db.execute_sql("SELECT DATE '2026-09-05' AS day").unwrap();
        assert_eq!(result.rows[0][0], "2026-09-05");
    }

    /// The epoch itself, and a date before it — the arm converts through a
    /// signed day offset, so a negative one must not wrap.
    #[test]
    fn a_date_before_the_epoch_is_still_an_iso_date() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db
            .execute_sql("SELECT DATE '1970-01-01' AS epoch, DATE '1969-07-20' AS before")
            .unwrap();
        assert_eq!(result.rows[0][0], "1970-01-01");
        assert_eq!(result.rows[0][1], "1969-07-20");
    }

    #[test]
    fn a_time_column_is_a_clock_time() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db
            .execute_sql("SELECT TIME '13:45:30' AS t, TIME '00:00:00.5' AS frac")
            .unwrap();
        assert_eq!(result.rows[0][0], "13:45:30");
        assert_eq!(result.rows[0][1], "00:00:00.500");
    }

    /// A `DECIMAL` renders its own digits. Routing it through `f64` would
    /// round them, which is the whole reason the type exists.
    #[test]
    fn a_decimal_column_keeps_its_digits() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db
            .execute_sql("SELECT CAST('1234.50' AS DECIMAL(10,2)) AS amount")
            .unwrap();
        assert_eq!(result.rows[0][0], "1234.50");
    }

    /// `HugeInt`'s unsigned twin was mapped; this one was not, and fell to the
    /// wildcard beside it.
    #[test]
    fn an_unsigned_huge_int_is_its_digits() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db
            .execute_sql("SELECT CAST(340282366920938463463374607431768211455 AS UHUGEINT) AS n")
            .unwrap();
        assert_eq!(result.rows[0][0], "340282366920938463463374607431768211455");
    }

    /// An untyped NULL column is read as NULL. DuckDB 2.0 types it as an
    /// Arrow `Null` column, on which the `duckdb` crate's `row.get` panics.
    #[test]
    fn an_untyped_null_column_is_null_not_a_panic() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db.execute_sql("SELECT 1 AS a, NULL AS b").unwrap();
        assert_eq!(result.columns, ["a", "b"]);
        assert_eq!(
            result.rows,
            [[serde_json::json!("1"), serde_json::Value::Null]]
        );
        let setting = db
            .execute_sql("SELECT current_setting('enable_profiling') AS s")
            .unwrap();
        assert_eq!(setting.rows[0][0], serde_json::Value::Null);
    }

    /// A type the `duckdb` crate cannot read is an error that names the
    /// column, not a panic: an untyped NULL inside a list or struct, and
    /// `TIME_NS` at the top level or inside a list. A cast reads as usual.
    #[test]
    fn an_unreadable_column_type_is_an_error_not_a_panic() {
        let db = DuckDbConnector::in_memory().unwrap();
        for sql in [
            "SELECT [NULL] AS xs",
            "SELECT {'a': NULL} AS xs",
            "SELECT MAP {1: NULL} AS xs",
            "SELECT '12:00:00'::TIME_NS AS xs",
            "SELECT [TIME_NS '12:00:00'] AS xs",
        ] {
            let err = db.execute_sql(sql).expect_err(sql);
            assert!(
                matches!(&err, DuckDbError::UnreadableColumnType { column, .. } if column == "xs"),
                "{sql}: {err}"
            );
            assert!(err.to_string().contains("Cast it"), "{err}");
        }
        for sql in [
            "SELECT [NULL]::INTEGER[] AS xs",
            "SELECT '12:00:00'::TIME_NS::TIME AS xs",
        ] {
            assert_eq!(db.execute_sql(sql).unwrap().rows.len(), 1, "{sql}");
        }
    }

    /// A zero-row result has no value to read, so an unreadable type does not
    /// refuse a query that asks only for the column names (#3356).
    #[test]
    fn an_unreadable_column_type_with_no_rows_returns_the_column_names() {
        let db = DuckDbConnector::in_memory().unwrap();
        let sql = "SELECT 1 AS id, [] AS tags, [NULL] AS xs, '12:00:00'::TIME_NS AS tn LIMIT 0";
        let result = db.execute_sql(sql).unwrap();
        assert_eq!(result.columns, ["id", "tags", "xs", "tn"]);
        assert!(result.rows.is_empty());
    }

    /// Every type a Rocky model commonly produces is readable, so the guard
    /// refuses only what would have panicked.
    #[test]
    fn common_types_are_readable() {
        let db = DuckDbConnector::in_memory().unwrap();
        let sql = "SELECT true AS b, 1::TINYINT AS i1, 1::SMALLINT AS i2, 1 AS i4, \
                   1::BIGINT AS i8, 1::HUGEINT AS i16, 1::UBIGINT AS u8, 1::UHUGEINT AS u16, \
                   1.5::FLOAT AS f4, 1.5::DOUBLE AS f8, 1.5::DECIMAL(38,2) AS d, 'x' AS s, \
                   'x'::BLOB AS bl, DATE '2024-01-01' AS dt, TIME '01:00' AS t, \
                   TIMESTAMP '2024-01-01' AS ts, TIMESTAMPTZ '2024-01-01 00:00:00+00' AS tz, \
                   '2024-01-01'::TIMESTAMP_NS AS tsn, INTERVAL 1 DAY AS iv, \
                   gen_random_uuid() AS u, 'a'::ENUM('a') AS e, [1, NULL] AS l, \
                   {'k': 1, 'n': NULL::INTEGER} AS st, MAP {1: 2} AS m, \
                   [1]::INTEGER[1] AS fl, union_value(k := 1) AS un";
        let result = db.execute_sql(sql).unwrap();
        assert_eq!(result.rows.len(), 1);
    }

    #[test]
    fn test_in_memory() {
        let db = DuckDbConnector::in_memory().unwrap();
        let result = db.execute_sql("SELECT 1 AS value").unwrap();
        assert_eq!(result.columns, vec!["value"]);
        assert_eq!(result.rows.len(), 1);
    }

    #[test]
    fn test_create_and_query() {
        let db = DuckDbConnector::in_memory().unwrap();
        db.create_table("users", &[("id", "INTEGER"), ("name", "VARCHAR")])
            .unwrap();
        db.insert_row("users", &["1", "'Alice'"]).unwrap();
        db.insert_row("users", &["2", "'Bob'"]).unwrap();

        let result = db.execute_sql("SELECT * FROM users ORDER BY id").unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][1], "Alice");
        assert_eq!(result.rows[1][1], "Bob");
    }

    #[test]
    fn test_count() {
        let db = DuckDbConnector::in_memory().unwrap();
        db.create_table("t", &[("id", "INTEGER")]).unwrap();
        db.insert_row("t", &["1"]).unwrap();
        db.insert_row("t", &["2"]).unwrap();
        db.insert_row("t", &["3"]).unwrap();

        let result = db.execute_sql("SELECT COUNT(*) AS cnt FROM t").unwrap();
        assert_eq!(result.rows[0][0], "3");
    }

    #[test]
    fn test_join() {
        let db = DuckDbConnector::in_memory().unwrap();
        db.create_table("orders", &[("id", "INTEGER"), ("customer_id", "INTEGER")])
            .unwrap();
        db.create_table("customers", &[("id", "INTEGER"), ("name", "VARCHAR")])
            .unwrap();

        db.insert_row("orders", &["1", "10"]).unwrap();
        db.insert_row("customers", &["10", "'Alice'"]).unwrap();

        let result = db
            .execute_sql(
                "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id",
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][1], "Alice");
    }

    #[test]
    fn test_ctas() {
        let db = DuckDbConnector::in_memory().unwrap();
        db.create_table("source", &[("id", "INTEGER"), ("val", "VARCHAR")])
            .unwrap();
        db.insert_row("source", &["1", "'hello'"]).unwrap();

        db.execute_statement("CREATE OR REPLACE TABLE target AS SELECT id, val FROM source")
            .unwrap();

        let result = db.execute_sql("SELECT * FROM target").unwrap();
        assert_eq!(result.rows.len(), 1);
    }

    #[test]
    fn test_incremental_pattern() {
        let db = DuckDbConnector::in_memory().unwrap();
        db.create_table("source", &[("id", "INTEGER"), ("ts", "TIMESTAMP")])
            .unwrap();
        db.create_table("target", &[("id", "INTEGER"), ("ts", "TIMESTAMP")])
            .unwrap();

        db.insert_row("source", &["1", "TIMESTAMP '2026-01-01'"])
            .unwrap();
        db.insert_row("source", &["2", "TIMESTAMP '2026-03-01'"])
            .unwrap();
        db.insert_row("target", &["1", "TIMESTAMP '2026-01-01'"])
            .unwrap();

        // Incremental: only rows newer than target max
        db.execute_statement(
            "INSERT INTO target SELECT * FROM source WHERE ts > (SELECT COALESCE(MAX(ts), TIMESTAMP '1970-01-01') FROM target)",
        )
        .unwrap();

        let result = db
            .execute_sql("SELECT COUNT(*) AS cnt FROM target")
            .unwrap();
        assert_eq!(result.rows[0][0], "2"); // 1 existing + 1 new
    }

    /// #2004: `MAX(<timestamp_column>)` on a fractional-second value must
    /// round-trip its fraction as a string, not get integer-divided down to
    /// whole seconds. `query_target_max_timestamp` / `resolve_new_watermark`
    /// (rocky-cli/src/commands/run.rs) persist this cell verbatim as the
    /// incremental-replication watermark — a truncated cell here silently
    /// re-copies the newest source rows on the next run.
    #[test]
    fn test_max_timestamp_cell_keeps_fractional_seconds() {
        let db = DuckDbConnector::in_memory().unwrap();
        db.create_table("t", &[("id", "INTEGER"), ("ts", "TIMESTAMP")])
            .unwrap();
        db.insert_row("t", &["1", "TIMESTAMP '2026-09-15 10:00:00.250'"])
            .unwrap();

        let result = db.execute_sql("SELECT MAX(ts) FROM t").unwrap();
        let cell = result.rows[0][0]
            .as_str()
            .expect("timestamp cell must be a JSON string");
        let parsed: chrono::DateTime<chrono::Utc> =
            cell.parse().expect("cell must be a valid RFC 3339 string");
        assert_eq!(
            parsed,
            chrono::DateTime::parse_from_rfc3339("2026-09-15T10:00:00.250Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
            "MAX(ts) truncated the fractional second, got {cell:?}"
        );
    }

    #[test]
    fn test_rocky_generated_sql_pattern() {
        let db = DuckDbConnector::in_memory().unwrap();
        db.create_table(
            "source_catalog__source_schema__my_table",
            &[
                ("id", "INTEGER"),
                ("name", "VARCHAR"),
                ("_fivetran_synced", "TIMESTAMP"),
            ],
        )
        .unwrap();

        db.insert_row(
            "source_catalog__source_schema__my_table",
            &["1", "'test'", "TIMESTAMP '2026-03-29'"],
        )
        .unwrap();

        // Test the full refresh pattern Rocky generates (adapted for DuckDB single-catalog)
        let sql = "CREATE OR REPLACE TABLE target_table AS\n\
                    SELECT *, CAST(NULL AS VARCHAR) AS _loaded_by\n\
                    FROM source_catalog__source_schema__my_table";

        db.execute_statement(sql).unwrap();

        let result = db.execute_sql("SELECT * FROM target_table").unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.columns.len(), 4); // id, name, _fivetran_synced, _loaded_by
    }
}

/// `Debug` prints a resolved `${VAR}` value as `${NAME}` (#1919).
#[cfg(test)]
mod rendered_debug_1919 {
    use super::*;

    #[test]
    fn duckdb_error_debug_renders_a_resolved_value() {
        const SECRET: &str = "duckdb-path-1919-e215";
        rocky_core::secret_registry::register_substitution("RV_DUCKDB_ERR_DBG", SECRET);
        let err = DuckDbError::Arrow(format!("cannot open /db/{SECRET}.duckdb"));
        let debug = format!("{err:?}");
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_DUCKDB_ERR_DBG}"), "{debug}");
    }
}
