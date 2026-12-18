//! One DuckDB instance per database file in this process.
//!
//! DuckDB locks a database file with `fcntl`, and those locks belong to the
//! process. DuckDB does not stop one process from opening the same file as a
//! second instance, and closing that instance drops the lock the first one
//! still needs (#2979). So every file-backed [`crate::DuckDbConnector`] is a
//! connection of one shared instance per file:
//!
//! - a request with the same [`Mode`] and [`ExtensionOptions`] gets another
//!   connection of the live instance;
//! - any other request is refused with
//!   [`DuckDbError::InUseInProcess`]. It never waits, so a caller that
//!   already holds the file cannot deadlock itself.
//!
//! Opening, attaching and closing an instance all happen under one lock, so a
//! closing instance can never overlap a new one.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use duckdb::Connection;

use crate::{DuckDbError, ExtensionOptions};

/// How an instance was opened. Each setting behind a mode is instance-wide
/// in DuckDB, so connections of one instance cannot differ in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Read and write.
    ReadWrite,
    /// Read-only.
    ReadOnly,
    /// Read-only, with no access to anything outside the database.
    Sealed,
}

impl std::fmt::Display for Mode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Mode::ReadWrite => "read-write",
            Mode::ReadOnly => "read-only",
            Mode::Sealed => "sealed read-only",
        })
    }
}

/// The identity of a database file, so that two spellings of one path (a
/// symlink, a relative path, a hard link) are one instance.
#[cfg(unix)]
type FileKey = (u64, u64);
#[cfg(not(unix))]
type FileKey = std::path::PathBuf;

#[cfg(unix)]
fn file_key(path: &Path) -> Option<FileKey> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn file_key(path: &Path) -> Option<FileKey> {
    std::fs::canonicalize(path).ok()
}

/// A live instance.
struct Instance {
    /// Never queried. It keeps the database open, and it is dropped under
    /// the registry lock, so the last close happens there.
    root: Connection,
    mode: Mode,
    options: ExtensionOptions,
    holders: usize,
    /// The serialized `[[attach]]` entries attached to this instance.
    attached: Option<String>,
}

static INSTANCES: LazyLock<Mutex<HashMap<FileKey, Instance>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn instances() -> MutexGuard<'static, HashMap<FileKey, Instance>> {
    // A panic while the lock was held leaves the map usable: each entry is
    // inserted or removed whole.
    INSTANCES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One connector's share of a live instance. Dropping the last one closes
/// the instance. The connector's own connection must be dropped first.
pub(crate) struct Lease {
    key: FileKey,
}

impl Lease {
    /// Runs `attach` once per instance for `entries`.
    ///
    /// `ATTACH` is instance-wide, so a second connection that asks for the
    /// same entries has them already.
    ///
    /// # Errors
    ///
    /// The instance already has other entries attached, or `attach` failed.
    pub(crate) fn attach_once(
        &self,
        entries: String,
        attach: impl FnOnce() -> Result<(), DuckDbError>,
    ) -> Result<(), DuckDbError> {
        let mut instances = instances();
        let Some(instance) = instances.get_mut(&self.key) else {
            return attach();
        };
        match &instance.attached {
            Some(done) if *done == entries => Ok(()),
            Some(_) => Err(DuckDbError::AttachedDifferently),
            None => {
                attach()?;
                instance.attached = Some(entries);
                Ok(())
            }
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut instances = instances();
        if let Some(instance) = instances.get_mut(&self.key) {
            instance.holders -= 1;
            if instance.holders == 0 {
                // `instances` is still held, so the close finishes before
                // another open of this file can start.
                drop(instances.remove(&self.key));
            }
        }
    }
}

/// A connection to the database file at `path`: of its live instance when
/// there is one, else of a new instance that `create` opens and prepares.
///
/// An in-memory database (an empty path or `:memory:`) is private to its
/// connection, so it gets no lease.
pub(crate) fn open(
    path: &Path,
    mode: Mode,
    options: &ExtensionOptions,
    create: impl FnOnce() -> Result<Connection, DuckDbError>,
) -> Result<(Connection, Option<Lease>), DuckDbError> {
    if path.as_os_str().is_empty() || path == Path::new(":memory:") {
        return Ok((create()?, None));
    }
    let mut instances = instances();
    if let Some(key) = file_key(path)
        && let Some(instance) = instances.get_mut(&key)
    {
        if instance.mode != mode || instance.options != *options {
            return Err(DuckDbError::InUseInProcess {
                held: instance.mode,
                requested: mode,
            });
        }
        let conn = instance.root.try_clone()?;
        instance.holders += 1;
        return Ok((conn, Some(Lease { key })));
    }
    let conn = create()?;
    // DuckDB has created a missing file by now.
    let Some(key) = file_key(path) else {
        return Ok((conn, None));
    };
    let root = conn.try_clone()?;
    // `FileKey` is `Copy` on Unix only; elsewhere it is a `PathBuf`.
    #[cfg_attr(unix, allow(clippy::clone_on_copy))]
    instances.insert(
        key.clone(),
        Instance {
            root,
            mode,
            options: options.clone(),
            holders: 1,
            attached: None,
        },
    );
    Ok((conn, Some(Lease { key })))
}

/// Runs `query` on a connection that does not outlive this call: of the live
/// instance of `path` when there is one, in whatever mode it has, else of one
/// that `create` opens.
///
/// The registry stays locked, so a request in another mode waits for this
/// short query and is not refused. `query` must be a fixed read of this
/// crate, since the connection may have more rights than `create` gives, and
/// it must not open a database.
pub(crate) fn transient<T>(
    path: &Path,
    create: impl FnOnce() -> Result<Connection, DuckDbError>,
    query: impl FnOnce(Connection) -> Result<T, DuckDbError>,
) -> Result<T, DuckDbError> {
    let instances = instances();
    let conn = match file_key(path).and_then(|key| instances.get(&key)) {
        Some(instance) => instance.root.try_clone()?,
        None => create()?,
    };
    // `query` owns the connection, so it closes before the lock is released.
    query(conn)
}
