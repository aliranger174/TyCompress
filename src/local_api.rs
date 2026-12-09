use std::{fs::File, path::Path};

use anyhow::{Context, Result, bail};
use rustix::fs::{FileType, Mode, OFlags, ResolveFlags, fstat, openat2};

/// Validate and canonicalize the read-only directory shared with a local Bot API server.
pub fn validate_file_root(path: &Path) -> Result<()> {
    let canonical = path.canonicalize().with_context(|| {
        format!(
            "TELEGRAM_LOCAL_FILE_ROOT is unavailable: {}",
            path.display()
        )
    })?;
    if !canonical.is_dir() {
        bail!("TELEGRAM_LOCAL_FILE_ROOT must be an existing directory");
    }
    File::open(&canonical).with_context(|| {
        format!(
            "TELEGRAM_LOCAL_FILE_ROOT is not readable by the bot: {}",
            canonical.display()
        )
    })?;
    Ok(())
}

/// Open a Telegram-reported absolute file path beneath the shared root without following symlinks.
///
/// Linux `openat2` resolution is deliberate here: canonicalizing the target and then opening it
/// would leave a symlink-swap race. The directory descriptor anchors the lookup, `BENEATH`
/// prevents escaping the root, and `NO_SYMLINKS` rejects symlinks in every path component.
pub fn open_file_beneath_root(root: &Path, reported_path: &Path) -> Result<File> {
    if !reported_path.is_absolute() {
        bail!("local Bot API returned a non-absolute file path");
    }
    let canonical_root = root.canonicalize().with_context(|| {
        format!(
            "TELEGRAM_LOCAL_FILE_ROOT is unavailable: {}",
            root.display()
        )
    })?;
    if !canonical_root.is_dir() {
        bail!("TELEGRAM_LOCAL_FILE_ROOT must be an existing directory");
    }
    let relative = reported_path
        .strip_prefix(&canonical_root)
        .context("local Bot API file path is outside TELEGRAM_LOCAL_FILE_ROOT")?;
    if relative.as_os_str().is_empty() {
        bail!("local Bot API file path must name a file beneath the configured root");
    }
    if relative.components().any(|component| {
        matches!(
            component,
            std::path::Component::RootDir | std::path::Component::Prefix(_)
        )
    }) {
        bail!("local Bot API file path has an invalid relative form");
    }

    let root_dir = File::open(&canonical_root).with_context(|| {
        format!(
            "could not open TELEGRAM_LOCAL_FILE_ROOT: {}",
            canonical_root.display()
        )
    })?;
    let descriptor = openat2(
        &root_dir,
        relative,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_MAGICLINKS | ResolveFlags::NO_SYMLINKS,
    )
    .context("could not securely open local Bot API file; Linux openat2 support is required")?;
    let metadata = fstat(&descriptor).context("could not inspect local Bot API file")?;
    if FileType::from_raw_mode(metadata.st_mode) != FileType::RegularFile {
        bail!("local Bot API path does not name a regular file");
    }
    Ok(File::from(descriptor))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};
    use tempfile::tempdir;

    #[test]
    fn opens_regular_file_beneath_root() {
        let root = tempdir().unwrap();
        let path = root.path().join("bot").join("video.mp4");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"video").unwrap();

        let mut opened = open_file_beneath_root(root.path(), &path).unwrap();
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut opened, &mut bytes).unwrap();
        assert_eq!(bytes, b"video");
    }

    #[test]
    fn rejects_escape_symlink_and_non_regular_file() {
        let root = tempdir().unwrap();
        let outside = tempdir().unwrap();
        let outside_file = outside.path().join("secret.mp4");
        fs::write(&outside_file, b"secret").unwrap();
        let escape = root
            .path()
            .join("../")
            .join(outside_file.file_name().unwrap());
        assert!(open_file_beneath_root(root.path(), &escape).is_err());

        let symlink_path = root.path().join("linked.mp4");
        symlink(&outside_file, &symlink_path).unwrap();
        assert!(open_file_beneath_root(root.path(), &symlink_path).is_err());
        assert!(open_file_beneath_root(root.path(), root.path()).is_err());
    }

    #[test]
    fn rejects_non_absolute_file_path() {
        let root = tempdir().unwrap();
        assert!(open_file_beneath_root(root.path(), Path::new("relative/file.mp4")).is_err());
    }
}
