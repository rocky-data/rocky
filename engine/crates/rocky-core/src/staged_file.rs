//! Replace a file's content without ever leaving it cut off.
//!
//! `std::fs::write` truncates the target and then writes. A failure part way,
//! such as a full disk, leaves a short file and loses the old content. A
//! [`StagedFile`] writes the new content to a temporary file beside the target
//! and renames it into place, so the target holds the old content or the new.
//!
//! The rename replaces the file, so a hard link keeps the old content and the
//! owner and extended attributes of the old file are not carried over.

use std::path::{Path, PathBuf};

/// Content written to a temporary file beside its destination, not yet in
/// place. Dropping it removes the temporary file.
#[derive(Debug)]
pub struct StagedFile {
    temp: tempfile::NamedTempFile,
    dest: PathBuf,
}

impl StagedFile {
    /// Write `bytes` for `path`. A link is followed, and a file that exists
    /// keeps its permissions and must be writable: replacing a file needs only
    /// a writable directory, so a read-only file would otherwise be replaced.
    ///
    /// # Errors
    ///
    /// Any error from resolving or opening an existing target, or from
    /// creating, writing or syncing the temporary file. The target is not
    /// changed.
    pub fn new(path: &Path, bytes: &[u8]) -> std::io::Result<Self> {
        let (dest, permissions) = if crate::path_presence::entry_is_present(path) {
            let dest = std::fs::canonicalize(path)?;
            let file = std::fs::OpenOptions::new().write(true).open(&dest)?;
            (dest, Some(file.metadata()?.permissions()))
        } else {
            (path.to_path_buf(), None)
        };
        Self::at(dest, permissions, bytes)
    }

    /// Stage `bytes` for exactly `dest`, with no look at what is there. The
    /// rename replaces a link at `dest` and never writes through it.
    /// `permissions` of `None` gives the mode of a plain new file.
    pub(crate) fn at(
        dest: PathBuf,
        permissions: Option<std::fs::Permissions>,
        bytes: &[u8],
    ) -> std::io::Result<Self> {
        use std::io::Write as _;

        let mut builder = tempfile::Builder::new();
        // Create with the old file's mode, or that of a plain new file, so the
        // temporary file is never open to more users than the destination.
        // The umask still applies.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            builder.permissions(
                permissions
                    .clone()
                    .unwrap_or_else(|| std::fs::Permissions::from_mode(0o666)),
            );
        }
        let dir = match dest.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let name = dest.file_name().unwrap_or_default().to_string_lossy();
        let mut temp = builder
            .prefix(&format!(".{name}."))
            .suffix(".tmp")
            .tempfile_in(dir)?;
        // Exact mode before the content: the umask may have removed bits.
        if let Some(permissions) = permissions {
            temp.as_file().set_permissions(permissions)?;
        }
        temp.write_all(bytes)?;
        temp.as_file().sync_all()?;
        Ok(Self { temp, dest })
    }

    /// The path [`publish`](Self::publish) renames over, with links resolved.
    #[must_use]
    pub fn dest(&self) -> &Path {
        &self.dest
    }

    /// Rename the staged content over its destination.
    ///
    /// # Errors
    ///
    /// The rename's own error. The destination is not changed.
    pub fn publish(self) -> std::io::Result<()> {
        self.temp.persist(&self.dest).map_err(|e| e.error)?;
        Ok(())
    }
}

/// [`StagedFile::new`] then [`StagedFile::publish`]: the replacement for
/// `std::fs::write` over a file the user owns.
///
/// # Errors
///
/// As the two steps. The file is not changed.
pub fn replace_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    StagedFile::new(path, bytes)?.publish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_leaves_the_target_alone_and_a_drop_removes_the_temp() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("m.sql");
        std::fs::write(&target, "old").unwrap();

        let staged = StagedFile::new(&target, b"new").unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "old");
        drop(staged);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

        replace_file(&target, b"new").unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "new");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn a_link_is_followed_the_mode_is_kept_and_a_read_only_file_is_refused() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.toml");
        let link = dir.path().join("link.toml");
        std::fs::write(&real, "old").unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o640)).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();

        replace_file(&link, b"new").unwrap();
        assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
        assert_eq!(std::fs::read_to_string(&real).unwrap(), "new");
        assert_eq!(
            std::fs::metadata(&real).unwrap().permissions().mode() & 0o777,
            0o640
        );

        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o444)).unwrap();
        // Root opens a read-only file anyway.
        if std::fs::OpenOptions::new().write(true).open(&real).is_err() {
            assert!(replace_file(&link, b"newer").is_err());
            assert_eq!(std::fs::read_to_string(&real).unwrap(), "new");
        }
    }
}
