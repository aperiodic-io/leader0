//! A directory as a store (`file:///dir`): a name's parts are its directories and file. A PUT
//! writes aside, syncs, renames (or links, create-only) into place and syncs the directory, so
//! that an answer means stored.

use crate::path::Path;
use crate::time::Time;
use crate::*;
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::io::{Read, Seek, Write};
use std::path::PathBuf;

const STORE: &str = "file";

#[derive(Debug, Clone)]
pub struct LocalFileSystem {
    root: PathBuf,
    fsync: bool,
}

impl Default for LocalFileSystem {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for LocalFileSystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LocalFileSystem({})", self.root.display())
    }
}

/// A name that is a PUT's staging file (`name#7`), never an object.
fn staged(name: &str) -> bool {
    (name.rsplit_once('#'))
        .is_some_and(|(_, n)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn failed(path: &std::path::Path, e: std::io::Error) -> Error {
    let source = std::io::Error::new(e.kind(), format!("{}: {e}", path.display()));
    match e.kind() {
        // (not `NotADirectory`: a store that is no directory is out of reach, not empty)
        std::io::ErrorKind::NotFound => Error::NotFound {
            path: path.display().to_string(),
            source: source.into(),
        },
        _ => Error::generic(STORE, source),
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    (tokio::task::spawn_blocking(f).await).unwrap_or_else(|e| Err(Error::generic(STORE, e)))
}

/// The directory `dir`, made with its parents: each one made is synced into its own.
fn make_dirs(dir: &std::path::Path, fsync: bool) -> std::io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let parent = dir.parent();
    if let Some(p) = parent {
        make_dirs(p, fsync)?;
    }
    match std::fs::create_dir(dir) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e),
        _ => {}
    }
    match parent {
        Some(p) if fsync => sync_dir(p),
        _ => Ok(()),
    }
}

fn sync_dir(dir: &std::path::Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

fn meta(location: Path, m: &std::fs::Metadata) -> ObjectMeta {
    use std::os::unix::fs::MetadataExt;
    let mtime = m.modified().unwrap_or(std::time::UNIX_EPOCH);
    let micros = (mtime.duration_since(std::time::UNIX_EPOCH)).map_or(0, |d| d.as_micros());
    ObjectMeta {
        location,
        last_modified: Time::of(mtime),
        size: m.len(),
        e_tag: Some(format!("{:x}-{micros:x}-{:x}", m.ino(), m.len())),
        version: None,
    }
}

fn open_object(at: &std::path::Path) -> Result<(std::fs::File, std::fs::Metadata)> {
    let file = std::fs::File::open(at).map_err(|e| failed(at, e))?;
    let m = file.metadata().map_err(|e| failed(at, e))?;
    if m.is_dir() {
        return Err(failed(at, std::io::ErrorKind::NotFound.into()));
    }
    Ok((file, m))
}

fn read_range(at: &std::path::Path, range: Range<u64>) -> Result<Bytes> {
    let (mut file, m) = open_object(at)?;
    if range.start >= m.len() || range.start >= range.end {
        let e = format!("no bytes {range:?} of {}", m.len());
        return Err(Error::generic(STORE, e));
    }
    let len = (range.end.min(m.len()) - range.start) as usize;
    let mut out = vec![0; len];
    file.seek(std::io::SeekFrom::Start(range.start))
        .and_then(|_| file.read_exact(&mut out))
        .map_err(|e| failed(at, e))?;
    Ok(out.into())
}

fn put_file(at: &std::path::Path, bytes: &[u8], mode: PutMode, fsync: bool) -> Result<PutResult> {
    let dir = at.parent().unwrap_or(std::path::Path::new("/"));
    make_dirs(dir, fsync).map_err(|e| failed(dir, e))?;
    let mut n = 0u64;
    let (mut file, aside) = loop {
        n += 1;
        let mut name = at.as_os_str().to_owned();
        name.push(format!("#{n}"));
        let aside = PathBuf::from(name);
        match std::fs::File::create_new(&aside) {
            Ok(f) => break (f, aside),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(failed(&aside, e)),
        }
    };
    let put = (|| {
        file.write_all(bytes)?;
        if fsync {
            file.sync_all()?;
        }
        let m = file.metadata()?;
        match mode {
            PutMode::Create => {
                std::fs::hard_link(&aside, at)?;
                std::fs::remove_file(&aside)?;
            }
            _ => std::fs::rename(&aside, at)?,
        }
        if fsync {
            sync_dir(dir)?;
        }
        Ok::<_, std::io::Error>(m)
    })();
    match put {
        Ok(m) => Ok(PutResult {
            e_tag: meta(Path::default(), &m).e_tag,
            version: None,
        }),
        Err(e) => {
            let _ = std::fs::remove_file(&aside);
            match e.kind() {
                std::io::ErrorKind::AlreadyExists => Err(Error::AlreadyExists {
                    path: at.display().to_string(),
                    source: e.into(),
                }),
                _ => Err(Error::generic(STORE, format!("{}: {e}", at.display()))),
            }
        }
    }
}

impl LocalFileSystem {
    pub fn new() -> LocalFileSystem {
        LocalFileSystem {
            root: "/".into(),
            fsync: false,
        }
    }

    pub fn with_fsync(mut self, fsync: bool) -> Self {
        self.fsync = fsync;
        self
    }

    fn at(&self, path: &Path) -> Result<PathBuf> {
        if path.filename().is_some_and(staged) {
            return Err(Error::InvalidPath {
                path: path.to_string(),
            });
        }
        Ok(self.root.join(path.as_ref()))
    }

    fn walk(
        &self,
        prefix: Option<&Path>,
        after: Option<Path>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let root = self.root.clone();
        let prefix = prefix.cloned().unwrap_or_default();
        let listed = blocking(move || {
            let mut out = vec![];
            let mut dirs = vec![prefix];
            while let Some(dir) = dirs.pop() {
                let at = root.join(dir.as_ref());
                let entries = match std::fs::read_dir(&at) {
                    Ok(e) => e,
                    Err(e) => match failed(&at, e) {
                        Error::NotFound { .. } => continue,
                        e => return Err(e),
                    },
                };
                for entry in entries {
                    let entry = entry.map_err(|e| failed(&at, e))?;
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else {
                        let e = format!("{}: a name that is no UTF-8", at.display());
                        return Err(Error::generic(STORE, e));
                    };
                    let child = match dir.as_ref() {
                        "" => Path::parse(name)?,
                        d => Path::parse(format!("{d}/{name}"))?,
                    };
                    let m = match std::fs::metadata(entry.path()) {
                        Ok(m) => m,
                        // removed since the directory was read
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(e) => return Err(failed(&entry.path(), e)),
                    };
                    if m.is_dir() {
                        dirs.push(child);
                    } else if !staged(name) && after.as_ref().is_none_or(|a| child > *a) {
                        out.push(meta(child, &m));
                    }
                }
            }
            out.sort_by(|a, b| a.location.cmp(&b.location));
            Ok(out)
        });
        futures::stream::once(listed)
            .map_ok(|all| futures::stream::iter(all.into_iter().map(Ok)))
            .try_flatten()
            .boxed()
    }
}

impl ObjectStore for LocalFileSystem {
    fn put_opts<'a>(
        &'a self,
        path: &'a Path,
        bytes: Bytes,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult>> {
        async move {
            if matches!(opts.mode, PutMode::Update(_)) {
                return Err(Error::NotImplemented {
                    operation: "a PUT over a given object on a file store".into(),
                });
            }
            let (at, fsync) = (self.at(path)?, self.fsync);
            blocking(move || put_file(&at, &bytes, opts.mode, fsync)).await
        }
        .boxed()
    }

    fn get<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<GetResult>> {
        async move {
            let (at, location) = (self.at(path)?, path.clone());
            let (mut file, m) = blocking(move || open_object(&at)).await?;
            let meta = meta(location, &m);
            let size = meta.size;
            let body = blocking(move || {
                let mut out = Vec::with_capacity(size as usize);
                (&mut file)
                    .take(size)
                    .read_to_end(&mut out)
                    .map_err(|e| Error::generic(STORE, e))?;
                Ok(Bytes::from(out))
            });
            Ok(GetResult {
                meta,
                body: body.boxed(),
            })
        }
        .boxed()
    }

    fn get_range<'a>(&'a self, path: &'a Path, range: Range<u64>) -> BoxFuture<'a, Result<Bytes>> {
        async move {
            let at = self.at(path)?;
            blocking(move || read_range(&at, range)).await
        }
        .boxed()
    }

    fn delete<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<()>> {
        async move {
            let at = self.at(path)?;
            blocking(move || std::fs::remove_file(&at).map_err(|e| failed(&at, e))).await
        }
        .boxed()
    }

    fn list_with_delimiter<'a>(
        &'a self,
        prefix: Option<&'a Path>,
    ) -> BoxFuture<'a, Result<ListResult>> {
        async move {
            let all: Vec<ObjectMeta> = self.list(prefix).try_collect().await?;
            Ok(one_level(prefix, all))
        }
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.walk(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.walk(prefix, Some(offset.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a store that cannot be reached is not an empty one. A node that lists nothing
    /// takes a stream for one the store holds nothing of, and lets its delete through.
    #[tokio::test]
    async fn a_directory_that_became_a_file_fails_every_call_and_is_never_empty() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().join("store");
        std::fs::write(&root, b"not a directory").unwrap();
        let store = LocalFileSystem::new().with_fsync(true);
        let dir = Path::from_url_path(root.to_str().unwrap()).unwrap();
        let name = dir.clone().join("x");
        for prefix in [dir.clone(), name.clone()] {
            let listed: Result<Vec<_>> = store.list(Some(&prefix)).try_collect().await;
            assert!(matches!(listed, Err(Error::Generic { .. })), "{listed:?}");
        }
        let got = store.get(&name).await.map(|g| g.meta);
        assert!(matches!(got, Err(Error::Generic { .. })), "{got:?}");
        let deleted = store.delete(&name).await;
        assert!(matches!(deleted, Err(Error::Generic { .. })), "{deleted:?}");
        let put = store
            .put_opts(&name, Bytes::new(), Default::default())
            .await;
        assert!(matches!(put, Err(Error::Generic { .. })), "{put:?}");
    }
}
