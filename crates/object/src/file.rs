//! A directory as a store (`file:///dir`): a name's parts are its directories and file. A PUT
//! writes aside, syncs, renames (or links, create-only) into place and syncs the directory, so
//! that an answer means stored. A name is in its directory before that sync, so a GET, a list
//! and "already there" sync the directory of what they found before they answer: what another
//! PUT, or a process that died, left there is not yet on disk. A ranged GET reads what one of
//! those has answered for, and syncs nothing. The rules, and what each is for: the model
//! `FileStore` (`crates/models/src/file_store.rs`): `settle`, `refuse`, `locked`, `take_back`,
//! `hold`, `keep`, `again`, `process` (what failed is held by the process, for every store that syncs).

use crate::path::Path;
use crate::time::Time;
use crate::*;
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::{Read, Seek, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

const STORE: &str = "file";

/// What is held of directories' syncs: by every store that syncs, the process's one
/// (`process`), as the kernel reports a failed sync once, to whichever asks first.
#[derive(Debug, Default)]
struct Synced {
    /// Each directory whose entry in its parent was synced (true), or whose own sync failed
    /// (false): nothing at or under one is answered for again until the node restarts.
    dirs: Mutex<HashMap<PathBuf, bool>>,
    /// A directory's lock, held while it is synced and what came of it noted: the kernel
    /// reports a failed sync once, so a second one beside it would succeed.
    syncing: Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>,
    /// Whether any sync has failed: until then nothing is refused, and no name is looked up.
    failed: AtomicBool,
}

impl Synced {
    fn fail(&self, dir: &std::path::Path) {
        let at = canonical(dir);
        let mut held = locked(&self.dirs);
        held.insert(at, false);
        self.failed.store(true, SeqCst);
    }
}

fn process() -> Arc<Synced> {
    static SYNCED: std::sync::LazyLock<Arc<Synced>> = std::sync::LazyLock::new(Default::default);
    SYNCED.clone()
}

fn locked<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Debug, Clone)]
pub struct LocalFileSystem {
    root: PathBuf,
    disk: Arc<dyn Disk>,
    synced: Arc<Synced>,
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

/// What makes a PUT durable: a test's records the calls, or fails them.
trait Disk: std::fmt::Debug + Send + Sync {
    fn file(&self, file: &File) -> std::io::Result<()>;
    fn dir(&self, dir: &std::path::Path) -> std::io::Result<()>;
    /// A PUT's name is there, and its directory not synced yet: a test's moment.
    fn linked(&self) {}
}

/// An error of a directory's sync that came before the sync: nothing was tried.
#[derive(Debug)]
struct NotSynced(std::io::Error);

impl std::fmt::Display for NotSynced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for NotSynced {}

fn not_synced(e: std::io::Error) -> std::io::Error {
    std::io::Error::new(e.kind(), NotSynced(e))
}

fn is_not_synced(e: &std::io::Error) -> bool {
    e.get_ref().is_some_and(|i| i.is::<NotSynced>())
}

/// The machine's, or none for a store that syncs nothing.
#[derive(Debug)]
struct Fsync(bool);

impl Disk for Fsync {
    fn file(&self, file: &File) -> std::io::Result<()> {
        match self.0 {
            true => file.sync_all(),
            false => Ok(()),
        }
    }

    fn dir(&self, dir: &std::path::Path) -> std::io::Result<()> {
        match self.0 {
            true => File::open(dir).map_err(not_synced)?.sync_all(),
            false => Ok(()),
        }
    }
}

/// An error if a sync of `dir`, or of a directory above it, failed.
fn refused(dir: &std::path::Path, synced: &Synced) -> std::io::Result<()> {
    if !synced.failed.load(SeqCst) {
        return Ok(());
    }
    // (as written and as the machine has it: a link's entry is in one, its target in the other)
    let real = canonical(dir);
    let held = locked(&synced.dirs);
    let mut above = dir.ancestors().chain(real.ancestors());
    match above.find(|a| held.get(*a) == Some(&false)) {
        Some(at) => {
            let why = format!("{}: its directory sync failed", at.display());
            Err(std::io::Error::other(why))
        }
        None => Ok(()),
    }
}

/// Syncs `dir`. A sync that failed is never tried again ("Never retry an fsync and then ack"):
/// the directory is refused from then on. `others`: a directory above an object's, found
/// there, may be one that cannot be opened or synced at all (a mount point, a directory the
/// node may only pass through), and is passed over; an object's own never is.
fn lock_of(dir: &std::path::Path, synced: &Synced) -> Arc<Mutex<()>> {
    let at = canonical(dir);
    locked(&synced.syncing).entry(at).or_default().clone()
}

/// `dir` by the one name the machine has for it, what of it does not exist yet as written.
fn canonical(dir: &std::path::Path) -> PathBuf {
    match (std::fs::canonicalize(dir), dir.parent(), dir.file_name()) {
        (Ok(at), _, _) => at,
        (Err(_), Some(up), Some(name)) => canonical(up).join(name),
        (Err(_), _, _) => dir.to_path_buf(),
    }
}

fn sync_dir(
    dir: &std::path::Path,
    synced: &Synced,
    sync: &dyn Fn(&std::path::Path) -> std::io::Result<()>,
    others: bool,
) -> std::io::Result<()> {
    let one = lock_of(dir, synced);
    let _one = locked(&one);
    sync_held(dir, synced, sync, others)
}

/// `sync_dir`, under the directory's lock (`lock_of`).
fn sync_held(
    dir: &std::path::Path,
    synced: &Synced,
    sync: &dyn Fn(&std::path::Path) -> std::io::Result<()>,
    others: bool,
) -> std::io::Result<()> {
    use std::io::ErrorKind::{InvalidInput, PermissionDenied, Unsupported};
    refused(dir, synced)?;
    match sync(dir) {
        Ok(()) => Ok(()),
        Err(e) if others && matches!(e.kind(), PermissionDenied | InvalidInput | Unsupported) => {
            Ok(())
        }
        Err(e) => {
            // (one that could not be opened was not synced: nothing is lost by trying again)
            if !is_not_synced(&e) {
                synced.fail(dir);
            }
            Err(e)
        }
    }
}

/// The directory `dir`, made with its parents, each one's entry in its parent synced before
/// this answers: one another PUT made and has not synced yet too (a PUT answered must be
/// stored). Once a process.
fn make_dirs(
    dir: &std::path::Path,
    synced: &Synced,
    sync: &dyn Fn(&std::path::Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    refused(dir, synced)?;
    // (looked at before what is held of it: who makes a directory again forgets the old one's
    // sync first)
    let there = dir.is_dir();
    if there && locked(&synced.dirs).get(dir) == Some(&true) {
        return Ok(());
    }
    let Some(parent) = dir.parent() else {
        return Ok(());
    };
    make_dirs(parent, synced, sync)?;
    if !there {
        // (an operator may have removed it: the next to find it syncs it too)
        let mut held = locked(&synced.dirs);
        if held.get(dir) == Some(&true) {
            held.remove(dir);
        }
    }
    let found = match std::fs::create_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && dir.is_dir() => true,
        made => {
            made?;
            false
        }
    };
    sync_dir(parent, synced, sync, found)?;
    locked(&synced.dirs)
        .entry(dir.to_path_buf())
        .or_insert(true);
    Ok(())
}

/// Before a read answers with what it found in `dir`: it, and its entry and its parents', on
/// disk.
fn settle(dir: &std::path::Path, synced: &Synced, disk: &dyn Disk) -> Result<()> {
    let sync = |d: &std::path::Path| disk.dir(d);
    make_dirs(dir, synced, &sync)
        .and_then(|()| sync_dir(dir, synced, &sync, false))
        .map_err(|e| Error::generic(STORE, format!("{}: {e}", dir.display())))
}

/// The directory a file is in.
fn above(at: &std::path::Path) -> &std::path::Path {
    at.parent().unwrap_or(std::path::Path::new("/"))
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

fn open_object(at: &std::path::Path) -> Result<(File, std::fs::Metadata)> {
    let file = File::open(at).map_err(|e| failed(at, e))?;
    let m = file.metadata().map_err(|e| failed(at, e))?;
    if m.is_dir() {
        return Err(failed(at, std::io::ErrorKind::NotFound.into()));
    }
    Ok((file, m))
}

fn read_range(at: &std::path::Path, range: Range<u64>) -> Result<Bytes> {
    if range.start >= range.end {
        return Err(Error::generic(STORE, format!("no bytes {range:?}")));
    }
    let (mut file, m) = open_object(at)?;
    if range.start >= m.len() {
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

/// A staging file beside `at` (`name#7`), its directory made first.
fn staging(at: &std::path::Path, synced: &Synced, disk: &dyn Disk) -> Result<(File, PathBuf)> {
    let dir = above(at);
    let (mut n, mut gone) = (1u64, 0);
    loop {
        // (a directory that cannot be made is no missing object)
        make_dirs(dir, synced, &|d| disk.dir(d))
            .map_err(|e| Error::generic(STORE, format!("{}: {e}", dir.display())))?;
        let mut name = at.as_os_str().to_owned();
        name.push(format!("#{n}"));
        let aside = PathBuf::from(name);
        match File::create_new(&aside) {
            Ok(f) => return Ok((f, aside)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => n += 1,
            // (the directory was removed just now: made again)
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && gone < 3 => gone += 1,
            Err(e) => return Err(Error::generic(STORE, format!("{}: {e}", aside.display()))),
        }
    }
}

/// Writes `bytes` aside, syncs and closes them, renames (or links, create-only) them to `at`
/// and syncs its directory.
fn put_file(
    at: &std::path::Path,
    bytes: &[u8],
    mode: PutMode,
    synced: &Synced,
    disk: &dyn Disk,
) -> Result<PutResult> {
    let dir = above(at);
    let (mut file, aside) = staging(at, synced, disk)?;
    // (renamed away, the staging name may be another PUT's by now)
    let mut moved = false;
    let put = (|| {
        file.write_all(bytes)?;
        disk.file(&file)?;
        let m = file.metadata()?;
        // (a mounted filesystem may commit only here, and a drop would not say it failed)
        nix::unistd::close(file)?;
        // (held from before the name is there until it is synced or taken back: no read
        // answers for a name that may yet go)
        let one = lock_of(dir, synced);
        let _one = locked(&one);
        refused(dir, synced)?;
        match mode {
            PutMode::Create => {
                if let Err(e) = std::fs::hard_link(&aside, at) {
                    // ("already there" is said of a name that is on disk)
                    if e.kind() == std::io::ErrorKind::AlreadyExists {
                        sync_held(dir, synced, &|d| disk.dir(d), false)?;
                    }
                    return Err(e);
                }
            }
            _ => {
                std::fs::rename(&aside, at)?;
                moved = true;
            }
        }
        disk.linked();
        if let Err(e) = sync_held(dir, synced, &|d| disk.dir(d), false) {
            // (the name was free and is this PUT's, and no read has synced it: taken back,
            // so none after a restart takes it for stored. Not where nothing was tried: a
            // read that had opened it may sync it yet)
            if mode == PutMode::Create && !is_not_synced(&e) {
                let _ = std::fs::remove_file(at);
            }
            return Err(e);
        }
        if mode == PutMode::Create {
            // (the object is stored whether or not its staging name goes)
            let _ = std::fs::remove_file(&aside);
        }
        Ok::<_, std::io::Error>(m)
    })();
    match put {
        Ok(m) => Ok(PutResult {
            e_tag: meta(Path::default(), &m).e_tag,
            version: None,
        }),
        Err(e) => {
            if !moved {
                let _ = std::fs::remove_file(&aside);
            }
            let path = at.display().to_string();
            match e.kind() {
                std::io::ErrorKind::AlreadyExists => Err(Error::AlreadyExists {
                    path,
                    source: e.into(),
                }),
                _ => Err(Error::generic(STORE, format!("{path}: {e}"))),
            }
        }
    }
}

/// How many objects a list reads before it hands them on (`obj::Bucket::pages` times each).
const PAGE: usize = 1024;

/// A walk of the directories under a prefix, a page at a time, in no order of names.
struct Walk {
    root: PathBuf,
    dirs: Vec<Path>,
    at: Option<(Path, std::fs::ReadDir)>,
    after: Option<Path>,
    synced: Arc<Synced>,
    disk: Arc<dyn Disk>,
}

/// The name of `entry` under `dir`.
fn child(dir: &Path, entry: &std::fs::DirEntry) -> Result<(String, Path)> {
    let name = entry.file_name();
    let Some(name) = name.to_str() else {
        let e = format!("{dir}: a name that is no UTF-8");
        return Err(Error::generic(STORE, e));
    };
    let child = match dir.as_ref() {
        "" => Path::parse(name)?,
        d => Path::parse(format!("{d}/{name}"))?,
    };
    Ok((name.to_string(), child))
}

/// What `entry` is, a link followed; None: removed since the directory was read.
fn stat(entry: &std::fs::DirEntry) -> Result<Option<std::fs::Metadata>> {
    match std::fs::metadata(entry.path()) {
        Ok(m) => Ok(Some(m)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(failed(&entry.path(), e)),
    }
}

/// The entries of `dir`; None: there is no such directory.
fn entries(
    root: &std::path::Path,
    dir: &Path,
    synced: &Synced,
) -> Result<Option<std::fs::ReadDir>> {
    let at = root.join(dir.as_ref());
    refused(&at, synced).map_err(|e| Error::generic(STORE, e))?;
    match std::fs::read_dir(&at) {
        Ok(e) => Ok(Some(e)),
        // (a file of the listed name itself holds nothing under it, as an object on S3; one
        // on the way to it is a store out of reach)
        Err(e) if e.kind() == std::io::ErrorKind::NotADirectory && at.is_file() => Ok(None),
        Err(e) => match failed(&at, e) {
            Error::NotFound { .. } => Ok(None),
            e => Err(e),
        },
    }
}

impl Walk {
    /// The next objects, up to `PAGE`; none: all were read.
    fn page(&mut self) -> Result<Vec<ObjectMeta>> {
        let mut out = vec![];
        // the directories the page's objects are in
        let mut from = BTreeSet::new();
        while out.len() < PAGE {
            let Some((dir, reading)) = &mut self.at else {
                let Some(dir) = self.dirs.pop() else {
                    break;
                };
                self.at = entries(&self.root, &dir, &self.synced)?.map(|r| (dir, r));
                continue;
            };
            let Some(entry) = reading.next() else {
                self.at = None;
                continue;
            };
            let entry = entry.map_err(|e| failed(&self.root.join(dir.as_ref()), e))?;
            let (name, child) = child(dir, &entry)?;
            let before = self.after.as_ref().is_some_and(|a| child <= *a);
            // (a file before the offset needs no look)
            if before && entry.file_type().is_ok_and(|t| t.is_file()) {
                continue;
            }
            match stat(&entry)? {
                Some(m) if m.is_dir() => self.dirs.push(child),
                Some(m) if !before && !staged(&name) => {
                    from.insert(self.root.join(dir.as_ref()));
                    out.push(meta(child, &m));
                }
                _ => {}
            }
        }
        // (after the entries were read, so that what was renamed in meanwhile is covered)
        for dir in from {
            settle(&dir, &self.synced, &*self.disk)?;
        }
        Ok(out)
    }
}

/// The objects and directories in `dir` alone, by name.
fn level(
    root: &std::path::Path,
    dir: &Path,
    synced: &Synced,
    disk: &dyn Disk,
) -> Result<ListResult> {
    let mut out = ListResult::default();
    for entry in entries(root, dir, synced)?.into_iter().flatten() {
        let entry = entry.map_err(|e| failed(&root.join(dir.as_ref()), e))?;
        let (name, child) = child(dir, &entry)?;
        match stat(&entry)? {
            Some(m) if m.is_dir() => out.common_prefixes.push(child),
            Some(m) if !staged(&name) => out.objects.push(meta(child, &m)),
            _ => {}
        }
    }
    if !out.objects.is_empty() {
        settle(&root.join(dir.as_ref()), synced, disk)?;
    }
    out.common_prefixes.sort();
    out.objects.sort_by(|a, b| a.location.cmp(&b.location));
    Ok(out)
}

impl LocalFileSystem {
    pub fn new() -> LocalFileSystem {
        LocalFileSystem {
            root: "/".into(),
            disk: Arc::new(Fsync(false)),
            synced: Default::default(),
        }
    }

    pub fn with_fsync(mut self, fsync: bool) -> Self {
        self.disk = Arc::new(Fsync(fsync));
        // (one that syncs nothing learns nothing another store may go by)
        self.synced = match fsync {
            true => process(),
            false => Default::default(),
        };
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
        let walk = Walk {
            root: self.root.clone(),
            dirs: vec![prefix.cloned().unwrap_or_default()],
            at: None,
            after,
            synced: self.synced.clone(),
            disk: self.disk.clone(),
        };
        futures::stream::try_unfold(walk, |mut walk| {
            blocking(move || {
                let page = walk.page()?;
                Ok((!page.is_empty()).then_some((page, walk)))
            })
        })
        .map_ok(|page| futures::stream::iter(page.into_iter().map(Ok)))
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
            let (at, disk, synced) = (self.at(path)?, self.disk.clone(), self.synced.clone());
            blocking(move || put_file(&at, &bytes, opts.mode, &synced, &*disk)).await
        }
        .boxed()
    }

    fn get<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<GetResult>> {
        async move {
            let (at, location) = (self.at(path)?, path.clone());
            let (synced, disk) = (self.synced.clone(), self.disk.clone());
            let (mut file, m) = blocking(move || {
                refused(above(&at), &synced).map_err(|e| Error::generic(STORE, e))?;
                let found = open_object(&at)?;
                settle(above(&at), &synced, &*disk)?;
                Ok(found)
            })
            .await?;
            let meta = meta(location, &m);
            let size = meta.size;
            let body = blocking(move || {
                let mut out = Vec::with_capacity(size as usize);
                (&mut file)
                    .take(size)
                    .read_to_end(&mut out)
                    .map_err(|e| Error::generic(STORE, e))?;
                if out.len() as u64 != size {
                    let e = format!("cut to {} of {size} bytes", out.len());
                    return Err(Error::generic(STORE, e));
                }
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
            let synced = self.synced.clone();
            blocking(move || {
                refused(above(&at), &synced).map_err(|e| Error::generic(STORE, e))?;
                read_range(&at, range)
            })
            .await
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
            let (root, dir) = (self.root.clone(), prefix.cloned().unwrap_or_default());
            let (synced, disk) = (self.synced.clone(), self.disk.clone());
            blocking(move || level(&root, &dir, &synced, &*disk)).await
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
mod model_durable {
    use super::*;
    use std::sync::atomic::AtomicU32;

    /// Why: a store that cannot be reached is not an empty one. A node that lists nothing
    /// takes a stream for one the store holds nothing of, and lets its delete through. A name
    /// that is itself a file lists nothing, as on S3 and as before: the node reads what it
    /// holds while a directory store's directory is away.
    #[tokio::test]
    async fn a_directory_that_became_a_file_fails_every_call_under_it() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().join("store");
        std::fs::write(&root, b"not a directory").unwrap();
        let store = LocalFileSystem::new().with_fsync(true);
        let dir = Path::from_url_path(root.to_str().unwrap()).unwrap();
        let name = dir.clone().join("x");
        let listed: Vec<_> = store.list(Some(&dir)).try_collect().await.expect("empty");
        assert!(listed.is_empty(), "{listed:?}");
        let level = store.list_with_delimiter(Some(&dir)).await.expect("empty");
        assert!(level.objects.is_empty() && level.common_prefixes.is_empty());
        let under: Result<Vec<_>> = store.list(Some(&name)).try_collect().await;
        assert!(matches!(under, Err(Error::Generic { .. })), "{under:?}");
        let level = store.list_with_delimiter(Some(&name)).await;
        assert!(matches!(level, Err(Error::Generic { .. })), "{level:?}");
        let got = store.get(&name).await.map(|g| g.meta);
        assert!(matches!(got, Err(Error::Generic { .. })), "{got:?}");
        let deleted = store.delete(&name).await;
        assert!(matches!(deleted, Err(Error::Generic { .. })), "{deleted:?}");
        let put = store
            .put_opts(&name, Bytes::new(), Default::default())
            .await;
        assert!(matches!(put, Err(Error::Generic { .. })), "{put:?}");
    }

    /// Why: a PUT answered is a batch the node drops. A directory another PUT made and has not
    /// synced yet is not on disk: the one that finds it there syncs it too before it answers.
    #[test]
    fn a_directory_found_there_is_synced_once_before_a_put_answers() {
        let d = tempfile::tempdir().unwrap();
        let (a, b) = (d.path().join("a"), d.path().join("a/b"));
        std::fs::create_dir_all(&b).unwrap();
        let synced = Synced::default();
        let calls = std::cell::RefCell::new(vec![]);
        let sync = |p: &std::path::Path| {
            calls.borrow_mut().push(p.to_path_buf());
            Ok(())
        };
        make_dirs(&b, &synced, &sync).unwrap();
        let calls_of = |p: &std::path::Path| calls.borrow().iter().filter(|c| *c == p).count();
        assert_eq!((calls_of(d.path()), calls_of(&a)), (1, 1));
        let before = calls.borrow().len();
        make_dirs(&b, &synced, &sync).unwrap();
        assert_eq!(calls.borrow().len(), before, "once a process");
    }

    /// Why ("Never retry an fsync and then ack"): after a failed directory fsync the kernel may
    /// have dropped the write, and a second one would succeed: nothing under it is answered
    /// again until the node restarts.
    #[test]
    fn a_directory_whose_sync_failed_is_refused_from_then_on() {
        let d = tempfile::tempdir().unwrap();
        let (a, synced) = (d.path().join("a"), Synced::default());
        let fail = |p: &std::path::Path| match p == d.path() {
            true => Err(std::io::Error::other("disk")),
            false => Ok(()),
        };
        assert!(make_dirs(&a, &synced, &fail).is_err());
        assert!(make_dirs(&a, &synced, &|_| Ok(())).is_err());
        assert!(make_dirs(&a.join("b"), &synced, &|_| Ok(())).is_err());
    }

    /// Why: an automounted or read-only filesystem above a store may sync no directory
    /// (EINVAL); what was there before this process is not its to sync.
    #[test]
    fn a_directory_above_the_store_that_cannot_be_synced_is_passed_over() {
        let d = tempfile::tempdir().unwrap();
        let a = d.path().join("a");
        std::fs::create_dir(&a).unwrap();
        use std::io::ErrorKind::{InvalidInput, PermissionDenied, Unsupported};
        for kind in [InvalidInput, PermissionDenied, Unsupported] {
            let cannot = |p: &std::path::Path| match p == a.as_path() {
                true => Ok(()),
                false => Err(std::io::Error::from(kind)),
            };
            make_dirs(&a, &Synced::default(), &cannot).unwrap();
        }
    }

    /// Why: the deadline of a list is a page's (`obj::Bucket::pages`): a store that holds much
    /// answers as it is walked, not once it all was.
    #[tokio::test]
    async fn a_list_answers_before_it_has_walked_everything() {
        let d = tempfile::tempdir().unwrap();
        for dir in ["a", "b", "c"] {
            std::fs::create_dir(d.path().join(dir)).unwrap();
            for i in 0..1000 {
                std::fs::write(d.path().join(dir).join(i.to_string()), b"x").unwrap();
            }
        }
        let root = Path::from_url_path(d.path().to_str().unwrap()).unwrap();
        let mut list = LocalFileSystem::new().list(Some(&root));
        list.try_next().await.unwrap().expect("an object");
        for dir in ["a", "b", "c"] {
            std::fs::remove_dir_all(d.path().join(dir)).unwrap();
        }
        let rest: Vec<_> = list.try_collect().await.unwrap();
        assert!(
            rest.len() < 2999,
            "walked before the first answer: {}",
            rest.len()
        );
    }

    /// Why: the archive asks for one level (`Dest::scopes`): what is below it is not walked.
    #[tokio::test]
    async fn a_level_is_read_without_what_is_below_it() {
        use std::os::unix::ffi::OsStrExt;
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("t")).unwrap();
        let odd = std::ffi::OsStr::from_bytes(b"\xff");
        std::fs::write(d.path().join("t").join(odd), b"x").unwrap();
        std::fs::write(d.path().join("top"), b"x").unwrap();
        let root = Path::from_url_path(d.path().to_str().unwrap()).unwrap();
        let store = LocalFileSystem::new();
        let got = store.list_with_delimiter(Some(&root)).await.unwrap();
        assert_eq!(got.common_prefixes, [root.clone().join("t")]);
        assert_eq!(got.objects.len(), 1);
    }

    /// Every sync in the order asked; `fail` names the one that fails.
    #[derive(Default, Debug)]
    struct Recorded {
        calls: Mutex<Vec<&'static str>>,
        fail: Option<&'static str>,
        /// The object's name, which must not be there when its file is synced.
        unnamed: Option<PathBuf>,
    }

    impl Recorded {
        fn call(&self, what: &'static str) -> std::io::Result<()> {
            self.calls.lock().unwrap().push(what);
            match self.fail == Some(what) {
                true => Err(std::io::Error::other("disk")),
                false => Ok(()),
            }
        }
    }

    impl Disk for Recorded {
        fn file(&self, _: &File) -> std::io::Result<()> {
            assert!(!self.unnamed.as_ref().is_some_and(|at| at.exists()));
            self.call("file")
        }

        fn dir(&self, dir: &std::path::Path) -> std::io::Result<()> {
            match dir.file_name().is_some_and(|n| n == "store") {
                true => self.call("the object's directory"),
                false => Ok(()),
            }
        }
    }

    /// Why: a node drops its batches on a PUT's answer: the bytes are synced before the name
    /// is, the name before the answer, and a sync that fails fails the PUT.
    #[test]
    fn a_put_syncs_its_file_then_its_directory_and_fails_if_either_does() {
        let d = tempfile::tempdir().unwrap();
        let at = d.path().join("store/x");
        for mode in [PutMode::Overwrite, PutMode::Create] {
            let _ = std::fs::remove_file(&at);
            let disk = Recorded {
                unnamed: Some(at.clone()),
                ..Default::default()
            };
            put_file(&at, b"x", mode, &Synced::default(), &disk).unwrap();
            assert_eq!(
                *disk.calls.lock().unwrap(),
                ["file", "the object's directory"]
            );
        }
        std::fs::remove_file(&at).unwrap();
        for fail in ["file", "the object's directory"] {
            let disk = Recorded {
                fail: Some(fail),
                ..Default::default()
            };
            let put = put_file(&at, b"x", PutMode::Overwrite, &Synced::default(), &disk);
            assert!(matches!(put, Err(Error::Generic { .. })), "{fail}");
        }
        assert_eq!(std::fs::read_dir(at.parent().unwrap()).unwrap().count(), 1);
    }

    fn root(d: &tempfile::TempDir) -> Path {
        Path::from_url_path(d.path().to_str().unwrap()).unwrap()
    }

    /// Removes each directory named `gone` under it as its entry is synced, `times` over.
    #[derive(Debug)]
    struct Removes(AtomicU32, PathBuf);

    impl Disk for Removes {
        fn file(&self, _: &File) -> std::io::Result<()> {
            Ok(())
        }

        fn dir(&self, _: &std::path::Path) -> std::io::Result<()> {
            if self.0.load(SeqCst) > 0 && std::fs::remove_dir(&self.1).is_ok() {
                self.0.fetch_sub(1, SeqCst);
            }
            Ok(())
        }
    }

    /// Why: a directory removed under a PUT (an operator's cleanup) is made again, a few times:
    /// a missing directory is no missing object, and the PUT does not spin.
    #[test]
    fn a_directory_removed_under_a_put_is_made_again_a_few_times() {
        let d = tempfile::tempdir().unwrap();
        let at = d.path().join("gone/x");
        for (times, stored) in [(1, true), (3, true), (4, false)] {
            let _ = std::fs::remove_dir_all(d.path().join("gone"));
            let disk = Removes(times.into(), d.path().join("gone"));
            let put = put_file(&at, b"x", PutMode::Overwrite, &Synced::default(), &disk);
            assert_eq!(put.is_ok(), stored, "{times}: {put:?}");
            assert!(!matches!(put, Err(Error::NotFound { .. })), "{put:?}");
        }
    }

    /// Why: what a store does not do, or cannot name, it says: never an object that is not
    /// there, and never a staging file taken for one.
    #[tokio::test]
    async fn what_is_no_object_is_refused_or_not_found() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("dir")).unwrap();
        // (a store that syncs nothing stores all the same)
        let store = LocalFileSystem::default();
        assert!(format!("{store}").starts_with("LocalFileSystem("));
        store
            .put(&root(&d).join("dir").join("x"), "x".into())
            .await
            .unwrap();
        let got = store.get(&root(&d).join("dir")).await.map(|g| g.meta);
        assert!(matches!(got, Err(Error::NotFound { .. })), "{got:?}");
        let aside = Path::parse(format!("{}/x#1", root(&d))).unwrap();
        let staged = store.get(&aside).await.map(|g| g.meta);
        assert!(
            matches!(staged, Err(Error::InvalidPath { .. })),
            "{staged:?}"
        );
        let over = PutOptions {
            mode: PutMode::Update(UpdateVersion {
                e_tag: None,
                version: None,
            }),
        };
        let put = store.put_opts(&root(&d).join("x"), "x".into(), over).await;
        assert!(matches!(put, Err(Error::NotImplemented { .. })), "{put:?}");
        let long = store
            .put(&root(&d).join("n".repeat(300).as_str()), "x".into())
            .await;
        assert!(matches!(long, Err(Error::Generic { .. })), "{long:?}");
    }

    /// Why: a list is what the tier deletes by: a link to nothing is nothing, and what cannot
    /// be read or named fails the list instead of being left out.
    #[tokio::test]
    async fn a_list_passes_over_what_is_gone_and_fails_on_what_it_cannot_read() {
        use std::os::unix::ffi::OsStrExt;
        let d = tempfile::tempdir().unwrap();
        let store = LocalFileSystem::new();
        let link = d.path().join("link");
        std::os::unix::fs::symlink(d.path().join("nothing"), &link).unwrap();
        let listed: Vec<_> = store.list(Some(&root(&d))).try_collect().await.unwrap();
        assert!(listed.is_empty(), "{listed:?}");
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(&link, &link).unwrap();
        let looped: Result<Vec<_>> = store.list(Some(&root(&d))).try_collect().await;
        assert!(matches!(looped, Err(Error::Generic { .. })), "{looped:?}");
        std::fs::remove_file(&link).unwrap();
        let odd = std::ffi::OsStr::from_bytes(b"\xff");
        std::fs::write(d.path().join(odd), b"x").unwrap();
        let odd: Result<Vec<_>> = store.list(Some(&root(&d))).try_collect().await;
        assert!(matches!(odd, Err(Error::Generic { .. })), "{odd:?}");
    }

    /// Why: a sync of a directory that is not there is no sync; a store that syncs nothing asks
    /// the machine nothing.
    #[test]
    fn a_directory_that_cannot_be_opened_is_not_synced() {
        let gone = std::path::Path::new("/nothing/here");
        // (and says that nothing was tried, and why)
        let e = Fsync(true).dir(gone).unwrap_err();
        assert!(is_not_synced(&e));
        let why = File::open(gone).unwrap_err().to_string();
        assert_eq!(e.to_string(), why);
        assert!(Fsync(false).dir(gone).is_ok());
    }

    /// Why ("Ack means durable"): a PUT's bytes are synced by the machine's fsync, so what it
    /// refuses fails the PUT. Linux refuses one of `/dev/null`; compared with the call itself,
    /// which a run that skips syncs answers too.
    #[test]
    fn a_file_is_synced_by_the_machine_s_fsync() {
        let null = File::open("/dev/null").unwrap();
        let ours = Fsync(true).file(&null).map_err(|e| e.kind());
        assert_eq!(ours, null.sync_all().map_err(|e| e.kind()));
        assert!(Fsync(false).file(&null).is_ok());
    }

    /// Why: a PUT answered is stored: a file where a directory should be is none, and a new
    /// directory whose entry cannot be synced holds nothing yet.
    #[test]
    fn what_is_no_directory_or_cannot_be_made_durable_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let file = d.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        assert!(make_dirs(&file, &Synced::default(), &|_| Ok(())).is_err());
        let new = d.path().join("new");
        let cannot = |p: &std::path::Path| match p == d.path() {
            true => Err(std::io::Error::from(std::io::ErrorKind::InvalidInput)),
            false => Ok(()),
        };
        assert!(make_dirs(&new, &Synced::default(), &cannot).is_err());
    }

    /// Why: a crash leaves staging files behind: the next PUT takes a name none of them has, and
    /// only `name#<digits>` is one, whatever else a name holds.
    #[tokio::test]
    async fn a_put_goes_past_the_staging_files_left_and_no_other_name_is_one() {
        let d = tempfile::tempdir().unwrap();
        for left in ["x#0", "x#1", "x#2"] {
            std::fs::write(d.path().join(left), b"cut").unwrap();
        }
        let store = LocalFileSystem::new();
        store.put(&root(&d).join("x"), "x".into()).await.unwrap();
        for name in ["a#", "a#b"] {
            let at = Path::parse(format!("{}/{name}", root(&d))).unwrap();
            store.put(&at, "y".into()).await.unwrap();
        }
        let all: Vec<_> = store.list(Some(&root(&d))).try_collect().await.unwrap();
        let mut names: Vec<_> = all.iter().filter_map(|m| m.location.filename()).collect();
        names.sort();
        assert_eq!(names, ["a#", "a#b", "x"]);
    }

    /// Why: a page is what a list's deadline is for: no more than `PAGE` objects are read
    /// before they are handed on.
    #[test]
    fn a_page_holds_no_more_than_a_page() {
        let d = tempfile::tempdir().unwrap();
        for i in 0..PAGE + 10 {
            std::fs::write(d.path().join(i.to_string()), b"x").unwrap();
        }
        let mut walk = Walk {
            root: d.path().into(),
            dirs: vec![Path::default()],
            at: None,
            after: None,
            synced: Default::default(),
            disk: Arc::new(Fsync(false)),
        };
        assert_eq!(walk.page().unwrap().len(), PAGE);
        assert_eq!(walk.page().unwrap().len(), 10);
    }

    /// Why ("Ack means durable"): the name is in the directory before its sync, so a sync that
    /// fails leaves an object a read would find, and a node drops what it finds stored.
    #[tokio::test]
    async fn an_object_whose_directory_sync_failed_is_never_read_as_stored() {
        for mode in [PutMode::Create, PutMode::Overwrite] {
            let d = tempfile::tempdir().unwrap();
            let store = LocalFileSystem::new().with_fsync(true);
            let at = d.path().join("store/x");
            let disk = Recorded {
                fail: Some("the object's directory"),
                ..Default::default()
            };
            assert!(put_file(&at, b"x", mode.clone(), &store.synced, &disk).is_err());
            // (a create-only name is this PUT's, and no read can have synced it: taken back)
            assert_eq!(at.exists(), mode == PutMode::Overwrite);
            let dir = root(&d).join("store");
            let got = store.get(&dir.clone().join("x")).await.map(|g| g.meta);
            assert!(matches!(got, Err(Error::Generic { .. })), "{got:?}");
            let ranged = store.get_range(&dir.clone().join("x"), 0..1).await;
            assert!(matches!(ranged, Err(Error::Generic { .. })), "{ranged:?}");
            let listed: Result<Vec<_>> = store.list(Some(&dir)).try_collect().await;
            assert!(matches!(listed, Err(Error::Generic { .. })), "{listed:?}");
            let above: Result<Vec<_>> = store.list(Some(&root(&d))).try_collect().await;
            assert!(matches!(above, Err(Error::Generic { .. })), "{above:?}");
            let level = store.list_with_delimiter(Some(&dir)).await;
            assert!(matches!(level, Err(Error::Generic { .. })), "{level:?}");
            // (and no second sync acknowledges it: "Never retry an fsync and then ack")
            let again = put_file(&at, b"y", mode, &store.synced, &Recorded::default());
            assert!(matches!(again, Err(Error::Generic { .. })), "{again:?}");
        }
    }

    /// Why: a GET's size is the object's: one cut under it is no object to answer with.
    #[tokio::test]
    async fn an_object_cut_under_a_get_is_an_error() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("x"), b"whole").unwrap();
        let got = LocalFileSystem::new()
            .get(&root(&d).join("x"))
            .await
            .unwrap();
        std::fs::write(d.path().join("x"), b"w").unwrap();
        let body = got.bytes().await;
        assert!(matches!(body, Err(Error::Generic { .. })), "{body:?}");
    }

    /// Why: a directory made again is not on disk until its entry is synced: another PUT that
    /// finds it there must not take the old one's sync for this one's.
    #[test]
    fn a_directory_made_again_is_not_taken_for_the_synced_one() {
        let d = tempfile::tempdir().unwrap();
        let (a, synced) = (d.path().join("a"), Synced::default());
        make_dirs(&a, &synced, &|_| Ok(())).unwrap();
        std::fs::remove_dir(&a).unwrap();
        let seen = std::cell::Cell::new(None);
        make_dirs(&a, &synced, &|p| {
            if p == d.path() {
                seen.set(Some(locked(&synced.dirs).get(&a).copied()));
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(seen.get(), Some(None));
    }

    /// Fails the next `left` syncs of a directory named `store`: the sync itself, or
    /// (`opening`) before it, with nothing tried.
    #[derive(Debug, Default)]
    struct Failing {
        left: AtomicU32,
        opening: bool,
        synced: AtomicU32,
    }

    impl Disk for Failing {
        fn file(&self, _: &File) -> std::io::Result<()> {
            Ok(())
        }

        fn dir(&self, dir: &std::path::Path) -> std::io::Result<()> {
            if dir.file_name().is_none_or(|n| n != "store") {
                return Ok(());
            }
            let fails = self.left.load(SeqCst) > 0;
            if !fails {
                self.synced.fetch_add(1, SeqCst);
                return Ok(());
            }
            self.left.fetch_sub(1, SeqCst);
            let e = std::io::Error::from(std::io::ErrorKind::Other);
            Err(if self.opening { not_synced(e) } else { e })
        }
    }

    fn over(disk: Arc<Failing>) -> LocalFileSystem {
        let mut store = LocalFileSystem::new().with_fsync(true);
        store.disk = disk;
        store
    }

    /// Why: a process that died between a rename and its directory's sync leaves a name that
    /// is not on disk yet: what a read finds there is synced before it answers, or a node
    /// drops what a power loss takes back.
    #[tokio::test]
    async fn what_a_read_finds_is_synced_before_it_answers() {
        for how in [0, 2, 3] {
            let d = tempfile::tempdir().unwrap();
            std::fs::create_dir(d.path().join("store")).unwrap();
            std::fs::write(d.path().join("store/x"), b"x").unwrap();
            let dir = root(&d).join("store");
            let name = dir.clone().join("x");
            let read = async |store: &LocalFileSystem| match how {
                0 => store.get(&name).await.map(|_| ()),
                2 => (store.list(Some(&dir)).try_collect::<Vec<_>>().await).map(|_| ()),
                _ => store.list_with_delimiter(Some(&dir)).await.map(|_| ()),
            };
            let disk = Arc::new(Failing::default());
            read(&over(disk.clone())).await.unwrap();
            assert!(disk.synced.load(SeqCst) >= 1, "{how}");
            let disk = Arc::new(Failing {
                left: 1.into(),
                ..Default::default()
            });
            let store = over(disk);
            let got = read(&store).await;
            assert!(matches!(got, Err(Error::Generic { .. })), "{how}: {got:?}");
            let again = read(&store).await;
            assert!(
                matches!(again, Err(Error::Generic { .. })),
                "{how}: {again:?}"
            );
        }
    }

    /// Why: a directory that could not be opened (out of file descriptors) was never synced,
    /// so nothing was lost: it is tried again, not refused until a restart.
    #[tokio::test]
    async fn a_directory_that_could_not_be_opened_is_not_refused_for_good() {
        let d = tempfile::tempdir().unwrap();
        let store = over(Arc::new(Failing {
            left: 1.into(),
            opening: true,
            ..Default::default()
        }));
        let name = root(&d).join("store").join("x");
        assert!(store.put(&name, "x".into()).await.is_err());
        store.put(&name, "y".into()).await.unwrap();
        let got = store.get(&name).await.unwrap().bytes().await.unwrap();
        assert_eq!(&got[..], b"y");
    }

    /// Why: "already there" is how a retried create-only PUT learns its object is stored: it
    /// is said of a name that is on disk.
    #[tokio::test]
    async fn an_already_there_answer_is_synced_first() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("store")).unwrap();
        std::fs::write(d.path().join("store/x"), b"x").unwrap();
        let store = over(Arc::new(Failing {
            left: 1.into(),
            ..Default::default()
        }));
        let create = PutOptions {
            mode: PutMode::Create,
        };
        let name = root(&d).join("store").join("x");
        let put = store.put_opts(&name, "x".into(), create).await;
        assert!(matches!(put, Err(Error::Generic { .. })), "{put:?}");
        assert!(d.path().join("store/x").exists(), "another PUT's object");
    }

    /// Fails the sync of the object's directory as `kind` says, after doing `meanwhile`.
    struct FailsAfter<F: Fn() + Send + Sync>(std::io::ErrorKind, bool, F);

    impl<F: Fn() + Send + Sync> std::fmt::Debug for FailsAfter<F> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailsAfter({:?})", self.0)
        }
    }

    impl<F: Fn() + Send + Sync> Disk for FailsAfter<F> {
        fn file(&self, _: &File) -> std::io::Result<()> {
            Ok(())
        }

        fn dir(&self, dir: &std::path::Path) -> std::io::Result<()> {
            if dir.file_name().is_none_or(|n| n != "store") {
                return Ok(());
            }
            (self.2)();
            let e = std::io::Error::from(self.0);
            Err(if self.1 { not_synced(e) } else { e })
        }
    }

    /// Why: a name whose directory was never synced for want of opening it lost nothing: a
    /// read may have synced it since and a node dropped its batches, so it is not taken back.
    #[test]
    fn a_put_that_could_not_open_its_directory_takes_nothing_back() {
        let d = tempfile::tempdir().unwrap();
        let at = d.path().join("store/x");
        let disk = FailsAfter(std::io::ErrorKind::Other, true, || {});
        let put = put_file(&at, b"x", PutMode::Create, &Synced::default(), &disk);
        assert!(put.is_err());
        assert!(at.exists());
    }

    /// Why: once renamed, the staging name is no longer this PUT's: another PUT of the object
    /// may have taken it, and removing it would fail that PUT or publish half a file.
    #[test]
    fn a_failed_put_removes_no_staging_file_that_is_not_its_own() {
        let d = tempfile::tempdir().unwrap();
        let at = d.path().join("store/x");
        let theirs = d.path().join("store/x#1");
        let disk = FailsAfter(std::io::ErrorKind::Other, false, || {
            std::fs::write(&theirs, b"theirs").unwrap()
        });
        let put = put_file(&at, b"x", PutMode::Overwrite, &Synced::default(), &disk);
        assert!(put.is_err());
        assert!(theirs.exists());
    }

    /// Why: a filesystem that aborted its journal answers a directory's sync as read-only, and
    /// one that cannot sync it has not stored its names: the object's own directory is never
    /// passed over, so no read vouches for what is in it.
    #[tokio::test]
    async fn a_read_passes_over_no_failed_sync_of_the_object_s_directory() {
        use std::io::ErrorKind::{InvalidInput, PermissionDenied, ReadOnlyFilesystem, Unsupported};
        for kind in [
            ReadOnlyFilesystem,
            InvalidInput,
            PermissionDenied,
            Unsupported,
        ] {
            let d = tempfile::tempdir().unwrap();
            std::fs::create_dir(d.path().join("store")).unwrap();
            std::fs::write(d.path().join("store/x"), b"x").unwrap();
            let mut store = LocalFileSystem::new().with_fsync(true);
            store.disk = Arc::new(FailsAfter(kind, false, || {}));
            let name = root(&d).join("store").join("x");
            let got = store.get(&name).await.map(|g| g.meta);
            assert!(
                matches!(got, Err(Error::Generic { .. })),
                "{kind:?}: {got:?}"
            );
            let create = PutOptions {
                mode: PutMode::Create,
            };
            let put = store.put_opts(&name, "x".into(), create).await;
            assert!(
                matches!(put, Err(Error::Generic { .. })),
                "{kind:?}: {put:?}"
            );
        }
    }

    /// Why: the kernel reports a failed sync once. A second one running beside it would answer
    /// for the directory before the first one's failure is known.
    #[test]
    fn a_directory_is_not_synced_twice_at_once() {
        use std::sync::mpsc::channel;
        let d = tempfile::tempdir().unwrap();
        let synced = Synced::default();
        let (entered, is_in) = channel();
        let (release, held_back) = channel::<()>();
        let held_back = Mutex::new(held_back);
        std::thread::scope(|s| {
            let first = s.spawn(|| {
                let sync = |_: &std::path::Path| {
                    entered.send(()).unwrap();
                    held_back.lock().unwrap().recv().unwrap();
                    Err(std::io::Error::other("disk"))
                };
                sync_dir(d.path(), &synced, &sync, false)
            });
            is_in.recv().unwrap();
            assert!(lock_of(d.path(), &synced).try_lock().is_err());
            let second = s.spawn(|| sync_dir(d.path(), &synced, &|_| Ok(()), false));
            // (time for one that does not wait to answer)
            std::thread::sleep(std::time::Duration::from_millis(200));
            release.send(()).unwrap();
            assert!(first.join().unwrap().is_err());
            assert!(second.join().unwrap().is_err());
        });
    }

    /// Why: a cold read asks for a range of an object a list or a PUT already answered for: it
    /// syncs nothing, so reading does not wait for the disk's commits.
    #[tokio::test]
    async fn a_ranged_get_syncs_nothing() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("store")).unwrap();
        std::fs::write(d.path().join("store/x"), b"x").unwrap();
        let disk = Arc::new(Failing::default());
        let name = root(&d).join("store").join("x");
        over(disk.clone()).get_range(&name, 0..1).await.unwrap();
        assert_eq!(disk.synced.load(SeqCst), 0);
    }

    /// Why: a process that died after making a directory left its entry unsynced: a read of
    /// what is in it syncs the entries above it too.
    #[test]
    fn a_read_syncs_the_entries_above_what_it_found() {
        #[derive(Debug, Default)]
        struct Every(Mutex<Vec<PathBuf>>);
        impl Disk for Every {
            fn file(&self, _: &File) -> std::io::Result<()> {
                Ok(())
            }
            fn dir(&self, dir: &std::path::Path) -> std::io::Result<()> {
                self.0.lock().unwrap().push(dir.to_path_buf());
                Ok(())
            }
        }
        let d = tempfile::tempdir().unwrap();
        let b = d.path().join("a/b");
        std::fs::create_dir_all(&b).unwrap();
        let disk = Every::default();
        settle(&b, &Synced::default(), &disk).unwrap();
        let synced = disk.0.lock().unwrap();
        for dir in [d.path(), &d.path().join("a"), &b] {
            assert!(synced.iter().any(|s| s == dir), "{dir:?} in {synced:?}");
        }
    }

    /// Why: the tier, the export and the archive each open a store of their own on what may be
    /// one directory: a failed sync one of them saw is reported to no other, so all refuse it.
    #[tokio::test]
    async fn a_sync_one_store_saw_fail_is_refused_by_every_store() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("store")).unwrap();
        std::os::unix::fs::symlink(d.path(), d.path().join("link")).unwrap();
        let mut first = LocalFileSystem::new().with_fsync(true);
        first.disk = Arc::new(FailsAfter(std::io::ErrorKind::Other, false, || {}));
        let name = root(&d).join("store").join("x");
        assert!(first.put(&name, "x".into()).await.is_err());
        let second = LocalFileSystem::new().with_fsync(true);
        let got = second.get(&name).await.map(|g| g.meta);
        assert!(matches!(got, Err(Error::Generic { .. })), "{got:?}");
        // (by whatever way the directory is reached)
        let around = root(&d).join("link").join("store").join("x");
        let got = second.get(&around).await.map(|g| g.meta);
        assert!(matches!(got, Err(Error::Generic { .. })), "{got:?}");
        let put = second.put(&around, "y".into()).await;
        assert!(matches!(put, Err(Error::Generic { .. })), "{put:?}");
    }

    /// Reads the object as its name appears, then fails the PUT's sync.
    #[derive(Debug)]
    struct ReadsBetween {
        at: PathBuf,
        synced: Arc<Synced>,
        answered: Arc<Mutex<Option<std::sync::mpsc::Receiver<bool>>>>,
    }

    impl Disk for ReadsBetween {
        fn file(&self, _: &File) -> std::io::Result<()> {
            Ok(())
        }

        fn linked(&self) {
            let (at, synced) = (self.at.clone(), self.synced.clone());
            let (answer, answered) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let read = settle(above(&at), &synced, &Fsync(false));
                let _ = answer.send(read.is_ok() && at.exists());
            });
            // (time for a read that does not wait to answer)
            std::thread::sleep(std::time::Duration::from_millis(200));
            *locked(&self.answered) = Some(answered);
        }

        fn dir(&self, dir: &std::path::Path) -> std::io::Result<()> {
            match dir.file_name().is_some_and(|n| n == "store") {
                true => Err(std::io::Error::other("another change's")),
                false => Ok(()),
            }
        }
    }

    /// Why: a PUT that fails takes its name back, so no read may answer for that name before:
    /// the answer would be for an object that is gone.
    #[test]
    fn a_read_answers_for_no_name_a_put_may_still_take_back() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("store")).unwrap();
        let at = d.path().join("store/x");
        let synced = Arc::new(Synced::default());
        // (the entries above are on disk already)
        settle(&d.path().join("store"), &synced, &Fsync(false)).unwrap();
        let disk = ReadsBetween {
            at: at.clone(),
            synced: synced.clone(),
            answered: Default::default(),
        };
        assert!(put_file(&at, b"x", PutMode::Create, &synced, &disk).is_err());
        let answered = locked(&disk.answered).take().unwrap().recv().unwrap();
        assert!(!answered || at.exists(), "answered for a name taken back");
    }

    /// Why: what a store that syncs nothing takes for synced is not, so no store that syncs
    /// goes by it; those that do all go by one.
    #[test]
    fn only_stores_that_sync_share_what_is_synced() {
        let store = || LocalFileSystem::new().with_fsync(true);
        assert!(Arc::ptr_eq(&store().synced, &store().synced));
        let without = store().with_fsync(false);
        assert!(!Arc::ptr_eq(&store().synced, &without.synced));
    }

    /// Why: a directory is held by the one name the machine has for it, before it is made too.
    #[test]
    fn a_directory_is_known_by_what_exists_of_it() {
        let d = tempfile::tempdir().unwrap();
        let real = std::fs::canonicalize(d.path()).unwrap();
        std::os::unix::fs::symlink(&real, d.path().join("link")).unwrap();
        assert_eq!(canonical(&d.path().join("link/a/b")), real.join("a/b"));
        // (no name to go by: as written)
        let up = std::path::Path::new("/nothing/here/..");
        assert_eq!(canonical(up), up);
    }

    /// Runs a failed sync of `dir` as the bytes are synced: after the staging file is made,
    /// before the PUT holds the directory.
    #[derive(Debug)]
    struct FailsAside(PathBuf, Arc<Synced>, AtomicU32);

    impl Disk for FailsAside {
        fn file(&self, _: &File) -> std::io::Result<()> {
            let failed = |_: &std::path::Path| Err(std::io::Error::other("disk"));
            assert!(sync_dir(&self.0, &self.1, &failed, false).is_err());
            Ok(())
        }

        fn linked(&self) {
            self.2.fetch_add(1, SeqCst);
        }

        fn dir(&self, _: &std::path::Path) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Why: what is in a refused directory is left as it is: a PUT that renamed over an object
    /// there would lose the one on disk for one that may never be.
    #[test]
    fn a_put_replaces_nothing_in_a_directory_refused_meanwhile() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("store")).unwrap();
        std::fs::write(d.path().join("store/x"), b"durable").unwrap();
        // (a create-only PUT over no object, which only the refusal keeps out)
        for (mode, name) in [(PutMode::Overwrite, "x"), (PutMode::Create, "y")] {
            let at = d.path().join("store").join(name);
            let synced = Arc::new(Synced::default());
            let store = d.path().join("store");
            let disk = FailsAside(store, synced.clone(), Default::default());
            assert!(put_file(&at, b"new", mode, &synced, &disk).is_err());
            assert_eq!(disk.2.load(SeqCst), 0, "{name} placed");
        }
        assert_eq!(std::fs::read(d.path().join("store/x")).unwrap(), b"durable");
    }
}

/// Create-only PUTs that race, against the model `ArchivePack` and `CellTier`'s use of them: a
/// compaction writes a run state's next generation under a new name, and the loser gives up.
#[cfg(test)]
mod model_create {
    use super::*;

    /// Why: of create-only PUTs of one name at once, one is stored and answered so, and every
    /// other is told the name is taken: none overwrites it, and none is told it stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn of_create_only_puts_of_one_name_at_once_one_wins() {
        let d = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalFileSystem::new().with_fsync(true));
        let root = Path::from_url_path(d.path().to_str().unwrap()).unwrap();
        for round in 0..20 {
            let name = root.clone().join(format!("run-{round}.state"));
            let racers: Vec<_> = (0..8u8)
                .map(|i| {
                    let (store, name) = (store.clone(), name.clone());
                    tokio::spawn(async move {
                        let opts = PutOptions {
                            mode: PutMode::Create,
                        };
                        (i, store.put_opts(&name, vec![i; 64].into(), opts).await)
                    })
                })
                .collect();
            let mut won = vec![];
            for r in racers {
                match r.await.unwrap() {
                    (i, Ok(_)) => won.push(i),
                    (_, Err(Error::AlreadyExists { .. })) => {}
                    (_, Err(e)) => panic!("{e}"),
                }
            }
            assert_eq!(won.len(), 1, "round {round}: {won:?}");
            let got = store.get(&name).await.unwrap().bytes().await.unwrap();
            assert_eq!(&got[..], &[won[0]; 64][..], "round {round}");
        }
        // (no staging file is left of the losers)
        let names: Vec<_> = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(
            names.iter().all(|n| !n.to_string_lossy().contains('#')),
            "{names:?}"
        );
    }
}
