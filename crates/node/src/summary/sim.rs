//! The streams database on the simulated host's disk (the `sim` feature, never shipped): what
//! its commits did not sync is lost, or torn, at the host's crash, as the segment log's.
use super::{Db, Result, Shared, err};
use leader0_storage::sim::{fs, powered};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

#[derive(Debug)]
struct Disk(fs::File);

impl redb::StorageBackend for Disk {
    fn len(&self) -> io::Result<u64> {
        powered()?;
        Ok(self.0.metadata()?.len())
    }
    fn read(&self, at: u64, out: &mut [u8]) -> io::Result<()> {
        powered()?;
        self.0.read_exact_at(out, at)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        powered()?;
        self.0.set_len(len)
    }
    fn sync_data(&self) -> io::Result<()> {
        powered()?;
        self.0.sync_data()
    }
    fn write(&self, at: u64, data: &[u8]) -> io::Result<()> {
        powered()?;
        self.0.write_all_at(data, at)
    }
}

/// `Db::open`'s database, its file's directory entry durable after its first commit, as there.
pub(super) fn create(path: &Path, cache: usize) -> Result<Shared> {
    let dir = path.parent().unwrap_or(".".as_ref());
    fs::create_dir_all(dir).map_err(err)?;
    let mut o = fs::OpenOptions::new();
    let file = (o.read(true).write(true).create(true).open(path)).map_err(err)?;
    let mut b = redb::Database::builder();
    let db = b.set_cache_size(cache).create_with_backend(Disk(file));
    let s = Db::shared(db.map_err(err)?)?;
    fs::sync_dir(dir).map_err(err)?;
    Ok(s)
}
