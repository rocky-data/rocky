//! What a warehouse-reading command shares with the `rocky serve` route that
//! wraps it: the consent gate, the way the adapters are opened, and the errors
//! the route maps onto HTTP.

use std::collections::BTreeSet;
use std::time::Instant;

use rocky_core::config::RockyConfig;

use super::PreviewFailure;
use super::preview_rows::require_warehouse_consent;
use crate::registry::{AdapterRegistry, DuckDbSeal, WarehouseUnavailable};

/// Who is asking for a warehouse read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WarehouseAccess {
    /// A command line: every adapter is built as configured.
    Cli,
    /// A `GET` route a read-only viewer may call. Remote adapters need
    /// `allow_warehouse`, only the adapters the call can query are built,
    /// DuckDB is opened read-only (and sealed without `allow_warehouse`), and
    /// the answer carries no warehouse error text.
    ReadRoute {
        allow_warehouse: bool,
        /// No new warehouse statement starts after this instant. The one in
        /// flight runs to its end.
        deadline: Option<Instant>,
    },
}

/// Why a read route could not answer, beyond an ordinary error.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ReadRouteError {
    /// A remote adapter and no consent.
    #[error("{}", .0.message)]
    Consent(PreviewFailure),
    /// An adapter could not be built.
    #[error("{0}")]
    Adapter(String),
    /// The requested pipeline cannot be used.
    #[error("{0}")]
    Pipeline(String),
    /// The route's deadline passed before the next statement.
    #[error("the read passed its deadline")]
    Deadline,
}

impl WarehouseAccess {
    /// Why a sealed DuckDB read refused a query, as fixed text that names the
    /// remedy, read from DuckDB's own `error` text. `None` for any other read
    /// or error. Only a read without consent is sealed.
    pub(crate) fn sealed_refusal(self, error: &str) -> Option<String> {
        const RESEND: &str = "resend with `X-Rocky-Allow-Warehouse: true` to read as the CLI does";
        let Self::ReadRoute {
            allow_warehouse: false,
            ..
        } = self
        else {
            return None;
        };
        if error.contains("disabled by configuration") {
            return Some(format!(
                "it reads a file or URL outside the DuckDB database, which a read without \
                 consent refuses; {RESEND}"
            ));
        }
        let (_, rest) = error.split_once("but it exists in the ")?;
        let extension = rest.split_once(" extension")?.0;
        let named = !extension.is_empty()
            && extension
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_');
        let extension = if named {
            format!("the DuckDB `{extension}` extension")
        } else {
            "a DuckDB extension".to_string()
        };
        Some(format!(
            "it needs {extension}, which is not installed on the server, and a read without \
             consent never installs one; {RESEND}"
        ))
    }

    /// Refuse to start another warehouse statement once the deadline passed,
    /// so a read the route gave up on does not keep querying.
    pub(crate) fn check_deadline(self) -> Result<(), ReadRouteError> {
        match self {
            Self::ReadRoute {
                deadline: Some(deadline),
                ..
            } if Instant::now() >= deadline => Err(ReadRouteError::Deadline),
            Self::Cli | Self::ReadRoute { .. } => Ok(()),
        }
    }

    /// Build the adapters for a call that can query `touched` and no others.
    ///
    /// For [`WarehouseAccess::ReadRoute`] the consent gate covers every name
    /// in `touched` and runs BEFORE any adapter is built.
    pub(crate) fn registry(
        self,
        config: &RockyConfig,
        touched: &BTreeSet<String>,
        action: &str,
    ) -> anyhow::Result<AdapterRegistry> {
        let Self::ReadRoute {
            allow_warehouse, ..
        } = self
        else {
            return AdapterRegistry::from_config(config);
        };
        for name in touched {
            let adapter_type = config
                .adapters
                .get(name)
                .map_or("unknown", |a| a.adapter_type.as_str());
            require_warehouse_consent(action, name, adapter_type, allow_warehouse)
                .map_err(ReadRouteError::Consent)?;
        }
        // Without consent a local DuckDB read is sealed: a view over a file
        // outside the database, or over a URL, is refused, and no extension
        // is installed. With consent it reads as `rocky` on the command line.
        let seal = if allow_warehouse {
            DuckDbSeal::Open
        } else {
            DuckDbSeal::Sealed
        };
        AdapterRegistry::from_config_read_only_as(config, touched, seal).map_err(|e| {
            match e.downcast::<WarehouseUnavailable>() {
                Ok(unavailable) => anyhow::Error::new(unavailable),
                Err(other) => anyhow::Error::new(ReadRouteError::Adapter(format!("{other:#}"))),
            }
        })
    }
}

/// Test hook: hold a route's warehouse read of the named config for this long,
/// so a test can watch the route's deadline fire while the work goes on.
#[cfg(test)]
pub(crate) static READ_HOLD_FOR_TEST: std::sync::Mutex<
    Option<(std::path::PathBuf, std::time::Duration)>,
> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) async fn hold_read_for_test(config_path: &std::path::Path) {
    let hold = READ_HOLD_FOR_TEST
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    if let Some((held_path, delay)) = hold
        && held_path == config_path
    {
        tokio::time::sleep(delay).await;
    }
}

#[cfg(all(test, feature = "duckdb"))]
mod tests {
    use super::*;

    const UNCONSENTED: WarehouseAccess = WarehouseAccess::ReadRoute {
        allow_warehouse: false,
        deadline: None,
    };

    /// DuckDB's own error from a sealed connection, for `sql`, with the
    /// extension directory `directory` (an empty one has no extension).
    fn sealed_error(directory: Option<&std::path::Path>, sql: &str) -> String {
        let opts = rocky_duckdb::ExtensionOptions {
            directory: directory.map(std::path::Path::to_path_buf),
            offline: false,
        };
        rocky_duckdb::DuckDbConnector::in_memory_sealed_with(&opts)
            .unwrap()
            .execute_sql(sql)
            .unwrap_err()
            .to_string()
    }

    /// A host with no `icu` or `json` for this DuckDB: the sealed read says
    /// which extension is missing and to resend with the consent header.
    #[test]
    fn a_missing_extension_names_it_and_the_header() {
        let empty = tempfile::tempdir().unwrap();
        for (sql, extension) in [
            ("SELECT json_extract('{\"k\": 1}', '$.k')", "json"),
            ("SELECT current_date + 1", "icu"),
        ] {
            let error = sealed_error(Some(empty.path()), sql);
            let why = UNCONSENTED.sealed_refusal(&error).expect(&error);
            assert!(
                why.contains(&format!("the DuckDB `{extension}` extension")),
                "{why}"
            );
            assert!(why.contains("X-Rocky-Allow-Warehouse: true"), "{why}");
        }
    }

    /// A file read the seal refused says to resend with the header. A read
    /// with consent, or on the command line, is never rewritten.
    #[test]
    fn a_refused_file_read_names_the_header_only_when_sealed() {
        let error = sealed_error(None, "SELECT * FROM read_csv('/etc/hosts')");
        let why = UNCONSENTED.sealed_refusal(&error).expect(&error);
        assert!(why.contains("outside the DuckDB database"), "{why}");
        assert!(why.contains("X-Rocky-Allow-Warehouse: true"), "{why}");
        let consented = WarehouseAccess::ReadRoute {
            allow_warehouse: true,
            deadline: None,
        };
        assert!(consented.sealed_refusal(&error).is_none());
        assert!(WarehouseAccess::Cli.sealed_refusal(&error).is_none());
        assert!(
            UNCONSENTED
                .sealed_refusal("Binder Error: column x")
                .is_none()
        );
    }
}
