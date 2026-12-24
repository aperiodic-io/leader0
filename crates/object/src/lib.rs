//! The object store a Leader0 node keeps its packs, archive and exports in: S3 (Signature
//! Version 4 over rustls on ring), a directory, or memory. A PUT is answered only once the
//! object is stored (in a directory: synced with its parents), and an outcome not known is an
//! error.

#![forbid(unsafe_code)]

pub mod file;
pub mod http;
pub mod memory;
pub mod path;
pub mod s3;
pub mod sigv4;
pub mod time;
pub mod url;
pub mod xml;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use path::Path;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

pub type Source = Box<dyn std::error::Error + Send + Sync + 'static>;
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug)]
pub enum Error {
    /// Anything else, an outcome not known among them.
    Generic {
        store: &'static str,
        source: Source,
    },
    NotFound {
        path: String,
        source: Source,
    },
    /// A create-only PUT of a name that is taken.
    AlreadyExists {
        path: String,
        source: Source,
    },
    /// A conditional PUT whose object is not the one named.
    Precondition {
        path: String,
        source: Source,
    },
    NotImplemented {
        operation: String,
    },
    InvalidPath {
        path: String,
    },
}

impl Error {
    pub(crate) fn generic(store: &'static str, source: impl Into<Source>) -> Error {
        Error::Generic {
            store,
            source: source.into(),
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Generic { store, source } => write!(f, "{store}: {source}"),
            Error::NotFound { path, source } => write!(f, "{path}: not found: {source}"),
            Error::AlreadyExists { path, source } => write!(f, "{path}: already there: {source}"),
            Error::Precondition { path, source } => {
                write!(f, "{path}: not the object it was: {source}")
            }
            Error::NotImplemented { operation } => write!(f, "{operation}: not supported"),
            Error::InvalidPath { path } => write!(f, "not an object's name: {path:?}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Generic { source, .. }
            | Error::NotFound { source, .. }
            | Error::AlreadyExists { source, .. }
            | Error::Precondition { source, .. } => Some(source.as_ref()),
            Error::NotImplemented { .. } | Error::InvalidPath { .. } => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    pub location: Path,
    pub last_modified: time::Time,
    pub size: u64,
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateVersion {
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PutMode {
    #[default]
    Overwrite,
    /// Only if no object has the name.
    Create,
    /// Only over the object named.
    Update(UpdateVersion),
}

#[derive(Clone, Debug, Default)]
pub struct PutOptions {
    pub mode: PutMode,
}

#[derive(Clone, Debug)]
pub struct PutResult {
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

/// A GET answered: what the object is, and its body, read only when asked for.
pub struct GetResult {
    pub meta: ObjectMeta,
    body: BoxFuture<'static, Result<Bytes>>,
}

impl GetResult {
    pub async fn bytes(self) -> Result<Bytes> {
        self.body.await
    }
}

/// The level under a prefix: its objects, and the directories.
#[derive(Debug, Default)]
pub struct ListResult {
    pub common_prefixes: Vec<Path>,
    pub objects: Vec<ObjectMeta>,
}

pub trait ObjectStore: std::fmt::Debug + std::fmt::Display + Send + Sync + 'static {
    fn put_opts<'a>(
        &'a self,
        path: &'a Path,
        bytes: Bytes,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult>>;

    fn get<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<GetResult>>;

    /// The bytes of `range`, cut at the object's end; a range that starts past it is refused.
    fn get_range<'a>(&'a self, path: &'a Path, range: Range<u64>) -> BoxFuture<'a, Result<Bytes>>;

    fn delete<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<()>>;

    fn list_with_delimiter<'a>(
        &'a self,
        prefix: Option<&'a Path>,
    ) -> BoxFuture<'a, Result<ListResult>>;

    /// All under `prefix`, by name.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>>;

    /// All under `prefix` whose name sorts after `offset`'s.
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>>;
}

/// The level under `prefix` of all the objects under it.
pub(crate) fn one_level(prefix: Option<&Path>, all: Vec<ObjectMeta>) -> ListResult {
    let prefix = prefix.cloned().unwrap_or_default();
    let mut out = ListResult::default();
    for m in all {
        let Some(mut rest) = m.location.prefix_match(&prefix) else {
            continue;
        };
        let Some(first) = rest.next() else {
            continue;
        };
        if rest.next().is_none() {
            drop(rest);
            out.objects.push(m);
        } else {
            let dir = prefix.clone().join_raw(first.as_ref());
            if out.common_prefixes.last() != Some(&dir) {
                out.common_prefixes.push(dir);
            }
        }
    }
    out
}

pub trait ObjectStoreExt: ObjectStore {
    fn put<'a>(&'a self, path: &'a Path, bytes: Bytes) -> BoxFuture<'a, Result<PutResult>> {
        self.put_opts(path, bytes, PutOptions::default())
    }
}

impl<T: ObjectStore + ?Sized> ObjectStoreExt for T {}

/// The store at `url` with `options`, over the `AWS_*` variables `env`, and the prefix within
/// it.
pub fn open(
    url: &str,
    env: impl IntoIterator<Item = (String, String)>,
    options: &BTreeMap<String, String>,
) -> Result<(Arc<dyn ObjectStore>, Path)> {
    let u = url::parse(url)
        .ok_or_else(|| Error::generic("object store", format!("not a store's URL: {url}")))?;
    let (store, prefix): (Arc<dyn ObjectStore>, Path) = match u.scheme {
        "file" if u.authority.is_empty() || u.authority == "localhost" => (
            Arc::new(file::LocalFileSystem::new().with_fsync(true)),
            Path::from_url_path(u.path)?,
        ),
        "memory" => (
            Arc::new(memory::InMemory::new()),
            Path::from_url_path(u.path)?,
        ),
        "s3" | "s3a" if !u.authority.is_empty() => {
            let s3 = s3::S3::open(u.authority, env, options)?;
            (Arc::new(s3), Path::from_url_path(u.path)?)
        }
        _ => {
            return Err(Error::generic(
                "object store",
                format!("no store for the URL {url}"),
            ));
        }
    };
    Ok((store, prefix))
}
