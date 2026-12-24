//! A directory as a store (`file:///dir`): a name's parts are its directories and file. A PUT
//! writes aside, syncs, renames (or links, create-only) into place and syncs the directory, so
//! that an answer means stored.

use crate::path::Path;
use crate::time::Time;
use crate::*;
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

const STORE: &str = "file";

/// Each directory whose entry in its parent was synced (true), or whose sync failed (false).
type Synced = Mutex<HashMap<PathBuf, bool>>;

#[derive(Debug, Clone)]
pub struct LocalFileSystem {
    root: PathBuf,
    fsync: bool,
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
trait Disk {
    fn file(&self, file: &File) -> std::io::Result<()>;
    fn dir(&self, dir: &std::path::Path) -> std::io::Result<()>;
}

/// The machine's, or none for a store that syncs nothing.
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
            true => File::open(dir)?.sync_all(),
            false => Ok(()),
        }
    }
}

/// The directory `dir`, made with its parents, each one's entry in its parent synced before
/// this answers: one another PUT made and has not synced yet too (a PUT answered must be
/// stored). Once a process. A sync that failed is never tried again ("Never retry an fsync and
/// then ack"): what is under that directory is refused until the node restarts.
fn make_dirs(
    dir: &std::path::Path,
    synced: &Synced,
    sync: &dyn Fn(&std::path::Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use std::io::ErrorKind::{AlreadyExists, InvalidInput, PermissionDenied, Unsupported};
    let held = || synced.lock().unwrap_or_else(|e| e.into_inner());
    let was = held().get(dir).copied();
    match was {
        Some(false) => {
            let why = format!("{}: its directory sync failed", dir.display());
            return Err(std::io::Error::other(why));
        }
        // (and still there: an operator may have removed it since)
        Some(true) if dir.is_dir() => return Ok(()),
        _ => {}
    }
    let Some(parent) = dir.parent() else {
        return Ok(());
    };
    make_dirs(parent, synced, sync)?;
    let found = match std::fs::create_dir(dir) {
        Err(e) if e.kind() == AlreadyExists && dir.is_dir() => true,
        made => {
            made?;
            false
        }
    };
    let done = match sync(parent) {
        // (one that was there, under a parent that cannot be opened or synced at all, is not
        // this process's to sync: a mount point, a directory the node may only pass through)
        Err(e) if found && matches!(e.kind(), PermissionDenied | InvalidInput | Unsupported) => {
            Ok(())
        }
        done => done,
    };
    held().insert(dir.to_path_buf(), done.is_ok());
    done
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
    let dir = at.parent().unwrap_or(std::path::Path::new("/"));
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
    let dir = at.parent().unwrap_or(std::path::Path::new("/"));
    let (mut file, aside) = staging(at, synced, disk)?;
    let put = (|| {
        file.write_all(bytes)?;
        disk.file(&file)?;
        let m = file.metadata()?;
        // (a mounted filesystem may commit only here, and a drop would not say it failed)
        nix::unistd::close(file)?;
        match mode {
            PutMode::Create => std::fs::hard_link(&aside, at)?,
            _ => std::fs::rename(&aside, at)?,
        }
        disk.dir(dir)?;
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
            let _ = std::fs::remove_file(&aside);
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
fn entries(root: &std::path::Path, dir: &Path) -> Result<Option<std::fs::ReadDir>> {
    let at = root.join(dir.as_ref());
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
        while out.len() < PAGE {
            let Some((dir, reading)) = &mut self.at else {
                let Some(dir) = self.dirs.pop() else {
                    break;
                };
                self.at = entries(&self.root, &dir)?.map(|r| (dir, r));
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
                Some(m) if !before && !staged(&name) => out.push(meta(child, &m)),
                _ => {}
            }
        }
        Ok(out)
    }
}

/// The objects and directories in `dir` alone, by name.
fn level(root: &std::path::Path, dir: &Path) -> Result<ListResult> {
    let mut out = ListResult::default();
    for entry in entries(root, dir)?.into_iter().flatten() {
        let entry = entry.map_err(|e| failed(&root.join(dir.as_ref()), e))?;
        let (name, child) = child(dir, &entry)?;
        match stat(&entry)? {
            Some(m) if m.is_dir() => out.common_prefixes.push(child),
            Some(m) if !staged(&name) => out.objects.push(meta(child, &m)),
            _ => {}
        }
    }
    out.common_prefixes.sort();
    out.objects.sort_by(|a, b| a.location.cmp(&b.location));
    Ok(out)
}

impl LocalFileSystem {
    pub fn new() -> LocalFileSystem {
        LocalFileSystem {
            root: "/".into(),
            fsync: false,
            synced: Default::default(),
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
        let walk = Walk {
            root: self.root.clone(),
            dirs: vec![prefix.cloned().unwrap_or_default()],
            at: None,
            after,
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
            let (at, disk, synced) = (self.at(path)?, Fsync(self.fsync), self.synced.clone());
            blocking(move || put_file(&at, &bytes, opts.mode, &synced, &disk)).await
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
            let (root, dir) = (self.root.clone(), prefix.cloned().unwrap_or_default());
            blocking(move || level(&root, &dir)).await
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
        let cannot = |p: &std::path::Path| match p == a.as_path() {
            true => Ok(()),
            false => Err(std::io::Error::from(std::io::ErrorKind::InvalidInput)),
        };
        make_dirs(&a, &Synced::default(), &cannot).unwrap();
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
    #[derive(Default)]
    struct Recorded {
        calls: std::cell::RefCell<Vec<&'static str>>,
        fail: Option<&'static str>,
    }

    impl Recorded {
        fn call(&self, what: &'static str) -> std::io::Result<()> {
            self.calls.borrow_mut().push(what);
            match self.fail == Some(what) {
                true => Err(std::io::Error::other("disk")),
                false => Ok(()),
            }
        }
    }

    impl Disk for Recorded {
        fn file(&self, _: &File) -> std::io::Result<()> {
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
            let disk = Recorded::default();
            put_file(&at, b"x", mode, &Synced::default(), &disk).unwrap();
            assert_eq!(*disk.calls.borrow(), ["file", "the object's directory"]);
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
    struct Removes(std::cell::Cell<u32>, PathBuf);

    impl Disk for Removes {
        fn file(&self, _: &File) -> std::io::Result<()> {
            Ok(())
        }

        fn dir(&self, _: &std::path::Path) -> std::io::Result<()> {
            if self.0.get() > 0 && std::fs::remove_dir(&self.1).is_ok() {
                self.0.set(self.0.get() - 1);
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
        assert!(Fsync(true).dir(gone).is_err());
        assert!(Fsync(false).dir(gone).is_ok());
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
        };
        assert_eq!(walk.page().unwrap().len(), PAGE);
        assert_eq!(walk.page().unwrap().len(), 10);
    }
}
