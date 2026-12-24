//! The store's files: every write that matters is synced through here.

#[cfg(not(feature = "sim"))]
use std::fs;
// (the simulated host's disk, where what was not synced is lost at its crash)
#[cfg(feature = "sim")]
use turmoil::fs::shim::std::fs;

pub use fs::{File, OpenOptions, create_dir, metadata, read, read_dir, remove_file, rename};
use std::io::{Error, Result};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The syncs of the store, and the fault a test injects: the one that finds this at 0 fails, and
/// those after it do not, as the kernel's after an error it has told once (fsyncgate).
#[derive(Clone, Debug)]
pub struct Syncs(pub Arc<AtomicU64>);

impl Default for Syncs {
    fn default() -> Syncs {
        Syncs(Arc::new(AtomicU64::new(u64::MAX)))
    }
}

impl Syncs {
    fn count(&self) -> Result<()> {
        // (wraps: from 0 to a count no run gets through)
        match self.0.fetch_sub(1, Ordering::Relaxed) {
            0 => Err(Error::from_raw_os_error(5)), // EIO
            _ => Ok(()),
        }
    }

    pub fn file(&self, f: &File) -> Result<()> {
        self.count()?;
        f.sync_data()
    }

    pub fn dir(&self, dir: &Path) -> Result<()> {
        self.count()?;
        #[cfg(feature = "sim")]
        return fs::sync_dir(dir);
        #[cfg(not(feature = "sim"))]
        File::open(dir)?.sync_all()
    }

    /// `f`'s bytes on disk, and read from there: a commit whose process was killed before its
    /// sync is only in the page cache, and pages a failed sync left there are marked clean, so a
    /// sync alone says nothing of them (DbLog's `sync_on_open` and `drop_cache`).
    pub fn settle(&self, f: &File) -> Result<()> {
        self.file(f)?;
        #[cfg(not(feature = "sim"))]
        rustix::fs::fadvise(f, 0, None, rustix::fs::Advice::DontNeed)?;
        Ok(())
    }
}
