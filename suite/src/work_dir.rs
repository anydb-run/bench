//! Temporary artifact lifecycle for the live runners.
//!
//! A [`WorkDir`] removes its directory on drop unless it was explicitly kept,
//! so a failed load or a panicking benchmark never leaves measurement files or
//! logs behind in the system temporary directory.

use std::{
  fs, io,
  path::{Path, PathBuf},
  process::id as process_id,
  time::{SystemTime, UNIX_EPOCH},
};

use crate::error::{Error, Result};

/// One per-run temporary directory.
#[derive(Debug)]
pub struct WorkDir {
  path: PathBuf,
  keep: bool,
}

impl WorkDir {
  /// Creates a uniquely named directory under `base`.
  ///
  /// # Errors
  ///
  /// Returns an input error when the directory cannot be created.
  pub fn create(base: &Path, tag: &str) -> Result<Self> {
    fs::create_dir_all(base)
      .map_err(|err| Error::Input(format!("work dir base {}: {err}", base.display())))?;
    let stamp = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_nanos())
      .unwrap_or_default();
    let pid = process_id();
    // `create_dir` is the uniqueness check: two runs in the same nanosecond
    // retry with the next suffix instead of sharing one directory.
    for attempt in 0..16_u32 {
      let path = base.join(format!("{tag}-{pid}-{stamp}-{attempt}"));
      match fs::create_dir(&path) {
        Ok(()) => return Ok(Self { path, keep: false }),
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(err) => {
          return Err(Error::Input(format!("work dir {}: {err}", path.display())));
        }
      }
    }
    Err(Error::Input(format!(
      "work dir under {}: too many name collisions",
      base.display()
    )))
  }

  /// Creates a fresh directory at an explicit operator-supplied path.
  ///
  /// The path must not exist, so this handle can never delete pre-existing
  /// data. It is removed on drop unless [`WorkDir::keep`] was called.
  ///
  /// # Errors
  ///
  /// Returns an input error when the parent cannot be created or the path
  /// already exists.
  pub fn at(path: PathBuf) -> Result<Self> {
    if let Some(parent) = path.parent()
      && !parent.as_os_str().is_empty()
    {
      fs::create_dir_all(parent)
        .map_err(|err| Error::Input(format!("work dir parent {}: {err}", parent.display())))?;
    }
    fs::create_dir(&path)
      .map_err(|err| Error::Input(format!("work dir {}: {err}", path.display())))?;
    Ok(Self { path, keep: false })
  }

  /// Directory path.
  #[inline]
  pub fn path(&self) -> &Path {
    &self.path
  }

  /// File path inside the directory.
  #[must_use]
  pub fn file(&self, name: &str) -> PathBuf {
    self.path.join(name)
  }

  /// Keeps the directory after this handle is dropped.
  #[inline]
  pub fn keep(&mut self) {
    self.keep = true;
  }

  /// Removes the directory unless it is kept.
  ///
  /// # Errors
  ///
  /// Returns an input error when removal fails.
  pub fn finish(&mut self) -> Result<()> {
    if !self.keep {
      fs::remove_dir_all(&self.path)
        .map_err(|err| Error::Input(format!("remove {}: {err}", self.path.display())))?;
      // Mark as kept so `Drop` does not retry a completed removal.
      self.keep = true;
    }
    Ok(())
  }
}

impl Drop for WorkDir {
  fn drop(&mut self) {
    if !self.keep {
      let _ = fs::remove_dir_all(&self.path);
    }
  }
}
