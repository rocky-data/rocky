//! One DuckDB instance per file in the process (#2979).

use rocky_duckdb::{DuckDbConnector, DuckDbError, ExtensionOptions};

/// Whether another process could take the write lock of `path`. DuckDB's
/// locks belong to a process, so only a child process can see them.
#[cfg(unix)]
fn another_process_can_lock(path: &std::path::Path) -> bool {
    let out = std::process::Command::new("python3")
        .args([
            "-I",
            "-c",
            "import fcntl,sys\n\
             f=open(sys.argv[1],'r+b')\n\
             try:\n fcntl.lockf(f,fcntl.LOCK_EX|fcntl.LOCK_NB);print('free')\n\
             except OSError:\n print('locked')",
        ])
        .arg(path)
        .output()
        .expect("run python3");
    match String::from_utf8_lossy(&out.stdout).trim() {
        "free" => true,
        "locked" => false,
        other => panic!("lock probe failed: {other:?} {:?}", out.stderr),
    }
}

fn database() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.duckdb");
    DuckDbConnector::open(&path)
        .unwrap()
        .execute_statement("CREATE TABLE t(a INTEGER)")
        .unwrap();
    (dir, path)
}

fn count(conn: &DuckDbConnector) -> usize {
    conn.execute_sql("SELECT a FROM t").unwrap().rows.len()
}

/// The refusal `result` must be.
fn refused(result: Result<DuckDbConnector, DuckDbError>) {
    match result {
        Err(DuckDbError::InUseInProcess { .. }) => {}
        Err(other) => panic!("expected InUseInProcess, got {other}"),
        Ok(_) => panic!("expected InUseInProcess, got a connection"),
    }
}

#[cfg(unix)]
#[test]
fn closing_one_writer_keeps_the_lock_of_the_other() {
    let (_dir, path) = database();
    let first = DuckDbConnector::open(&path).unwrap();
    let second = DuckDbConnector::open(&path).unwrap();
    second
        .execute_statement("INSERT INTO t VALUES (1)")
        .unwrap();
    assert_eq!(count(&first), 1, "both see one instance");
    drop(second);
    assert!(!another_process_can_lock(&path), "the lock was dropped");
    assert_eq!(count(&first), 1);
    drop(first);
    assert!(another_process_can_lock(&path), "the instance stayed open");
}

#[cfg(unix)]
#[test]
fn the_compile_check_keeps_the_lock_of_a_writer() {
    let (_dir, path) = database();
    let writer = DuckDbConnector::open(&path).unwrap();
    writer
        .execute_statement("CREATE MACRO my_fn() AS 1")
        .unwrap();
    let names = DuckDbConnector::default_schema_function_names(&path, &ExtensionOptions::default())
        .unwrap();
    assert!(names.iter().any(|n| n == "my_fn"), "{names:?}");
    assert!(!another_process_can_lock(&path), "the lock was dropped");
}

#[cfg(unix)]
#[test]
fn another_mode_is_refused_and_leaves_the_holder_locked() {
    let (_dir, path) = database();
    let opts = ExtensionOptions::default();

    let writer = DuckDbConnector::open(&path).unwrap();
    refused(DuckDbConnector::open_read_only_with(&path, &opts));
    refused(DuckDbConnector::open_sealed_read_only_with(&path, &opts));
    refused(DuckDbConnector::open_with(
        &path,
        &ExtensionOptions {
            offline: true,
            ..ExtensionOptions::default()
        },
    ));
    assert!(!another_process_can_lock(&path));
    drop(writer);

    let reader = DuckDbConnector::open_read_only_with(&path, &opts).unwrap();
    refused(DuckDbConnector::open(&path));
    refused(DuckDbConnector::open_sealed_read_only_with(&path, &opts));
    assert!(!another_process_can_lock(&path));
    drop(reader);

    let sealed = DuckDbConnector::open_sealed_read_only_with(&path, &opts).unwrap();
    refused(DuckDbConnector::open(&path));
    refused(DuckDbConnector::open_read_only_with(&path, &opts));
    drop(sealed);

    DuckDbConnector::open(&path).expect("free once every holder is gone");
}

#[test]
fn a_second_connection_keeps_the_mode_of_the_first() {
    let (_dir, path) = database();
    let opts = ExtensionOptions::default();

    let first = DuckDbConnector::open_read_only_with(&path, &opts).unwrap();
    let second = DuckDbConnector::open_read_only_with(&path, &opts).unwrap();
    assert!(
        second
            .execute_statement("CREATE TABLE u(a INTEGER)")
            .is_err()
    );
    drop((first, second));

    let first = DuckDbConnector::open_sealed_read_only_with(&path, &opts).unwrap();
    let second = DuckDbConnector::open_sealed_read_only_with(&path, &opts).unwrap();
    assert!(
        second
            .execute_statement("SET enable_external_access = true")
            .is_err()
    );
    drop(first);
}

#[cfg(unix)]
#[test]
fn a_symlink_is_the_same_database() {
    let (dir, path) = database();
    let link = dir.path().join("link.duckdb");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    let writer = DuckDbConnector::open(&path).unwrap();
    refused(DuckDbConnector::open_read_only_with(
        &link,
        &ExtensionOptions::default(),
    ));
    drop(writer);
}

/// Openers in two modes race the last drop; a holder must always be locked.
#[cfg(unix)]
#[test]
fn a_close_never_overlaps_the_next_open() {
    let (_dir, path) = database();
    std::thread::scope(|scope| {
        for read_only in [false, true] {
            let path = &path;
            scope.spawn(move || {
                for i in 0..40 {
                    let opened = if read_only {
                        DuckDbConnector::open_read_only_with(path, &ExtensionOptions::default())
                    } else {
                        DuckDbConnector::open(path)
                    };
                    match opened {
                        Ok(conn) => {
                            if i % 8 == 0 {
                                assert!(!another_process_can_lock(path));
                            }
                            assert_eq!(count(&conn), 0);
                        }
                        Err(DuckDbError::InUseInProcess { .. }) => std::thread::yield_now(),
                        Err(other) => panic!("{other}"),
                    }
                }
            });
        }
    });
    assert!(another_process_can_lock(&path));
}

/// `ATTACH` is instance-wide, so a second connection of the instance gets the
/// entries the first attached, and other entries are refused. The refused
/// entry is never attached, so this needs no extension or catalog.
#[test]
fn a_second_connection_cannot_attach_other_catalogs() {
    let (_dir, path) = database();
    let opts = ExtensionOptions::default();
    let lake: rocky_core::config::DuckDbAttach = serde_json::from_value(serde_json::json!({
        "type": "iceberg",
        "alias": "lake",
        "warehouse": "w",
        "endpoint": "http://127.0.0.1:9/catalog",
    }))
    .unwrap();
    let first = DuckDbConnector::open(&path).unwrap();
    first.attach_catalogs(&[], "w", &opts).unwrap();
    let second = DuckDbConnector::open(&path).unwrap();
    match second.attach_catalogs(std::slice::from_ref(&lake), "w", &opts) {
        Err(DuckDbError::AttachedDifferently) => {}
        other => panic!("expected AttachedDifferently, got {other:?}"),
    }
    second.attach_catalogs(&[], "w", &opts).unwrap();
}
