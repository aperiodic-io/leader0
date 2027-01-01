//! The object store a Leader0 node keeps its packs, archive and exports in (crates take this
//! one as `object_store`): the names the node's code calls it, a directory and a memory store of
//! our own, and S3 of our own (`s3`, on the HTTP client `http`: docs/proposals/dependency-rewrites.md,
//! brief 3). A PUT is answered only once the object is
//! stored (in a directory: synced with its parents), and an outcome not known is an error.

#![forbid(unsafe_code)]

mod creds;
pub mod file;
pub mod http;
pub mod memory;
#[cfg(test)]
mod model;
pub mod path;
pub mod s3;
mod sigv4;
pub mod time;
mod xml;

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

    /// All under `prefix`: by name from S3 and memory, in no order from a directory.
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

/// The store at `url` and the prefix within it, with `options` over the `AWS_*` variables `env`.
/// A file store answers a PUT once the object and its directories are on disk, as a remote one
/// does.
pub fn open(
    url: &str,
    env: impl IntoIterator<Item = (String, String)>,
    options: &BTreeMap<String, String>,
) -> Result<(Arc<dyn ObjectStore>, Path)> {
    let refused = || {
        let e = format!("{url}: not a store taken (s3://bucket/prefix, file:///dir, memory:///)");
        Error::generic("object store", e)
    };
    let (scheme, rest) = url.split_once("://").ok_or_else(refused)?;
    if rest.contains(['?', '#']) {
        return Err(refused());
    }
    let (host, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let prefix = Path::from_url_path(path)?;
    let store: Arc<dyn ObjectStore> = match (scheme, host) {
        ("file", "") => Arc::new(file::LocalFileSystem::new().with_fsync(true)),
        ("memory", "") => Arc::new(memory::InMemory::new()),
        ("s3" | "s3a", bucket) if bucket_name(bucket) => {
            Arc::new(s3::S3::open(bucket, env, options)?)
        }
        _ => return Err(refused()),
    };
    Ok((store, prefix))
}

/// A bucket's name as S3 takes one: nothing that would be read as a port, a user or a path.
fn bucket_name(b: &str) -> bool {
    let ok =
        |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'-' | b'_');
    !b.is_empty() && b.bytes().all(ok)
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        /// Why: the nodes' objects go under the prefix an operator wrote after the store, and a
        /// file store must sync what it answers for ("Ack means durable").
        #[test]
        fn a_store_keeps_what_is_put_under_the_url_s_prefix(
            parts in prop::collection::vec("[a-z0-9]{1,8}", 1..4),
            body in prop::collection::vec(any::<u8>(), 0..64),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let under = parts.join("/");
            let urls = [
                format!("memory:///{under}"),
                format!("file://{}/{under}", dir.path().display()),
            ];
            let run = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            for url in urls {
                let (store, prefix) = open(&url, [], &BTreeMap::new()).unwrap();
                prop_assert!(prefix.as_ref().ends_with(&under), "{prefix}");
                if url.starts_with("file:") {
                    let debug = format!("{store:?}");
                    prop_assert!(debug.contains("disk: Fsync(true)"), "{}", debug);
                }
                let name = prefix.join("x");
                let got = run.block_on(async {
                    store.put(&name, body.clone().into()).await?;
                    store.get(&name).await?.bytes().await
                });
                prop_assert_eq!(&got.unwrap()[..], &body[..]);
            }
        }

        /// Why: an operator's option is the last word over an `AWS_*` variable of the node's
        /// environment, and a URL that names no store stops the node at its start.
        #[test]
        fn an_option_wins_over_the_environment_and_a_bad_url_is_refused(
            region in "[a-z]{2}-[a-z]{4,8}-[1-9]",
        ) {
            let env = [("AWS_ENDPOINT".to_string(), "not a url".to_string())];
            let options = BTreeMap::from([
                ("aws_endpoint".to_string(), "https://s3.example".to_string()),
                ("aws_region".to_string(), region),
            ]);
            let mut keys = options.clone();
            keys.insert("aws_access_key_id".into(), "AKIAEXAMPLE".into());
            keys.insert("aws_secret_access_key".into(), "secret".into());
            for url in ["s3://bucket/a", "s3a://bucket/a"] {
                let (store, prefix) = open(url, env.clone(), &keys).unwrap();
                prop_assert_eq!(prefix.as_ref(), "a");
                let debug = format!("{store:?}");
                // (ours, signed and sent by this crate)
                prop_assert_eq!(debug, "S3 https://s3.example/bucket");
            }
            prop_assert!(open("not a url", env.clone(), &options).is_err());
            // a store of no kind taken stops the node at its start, naming the kinds that are
            // (a bucket's name is lower-case letters, digits, dots, hyphens and underscores)
            open("s3://b2-x.y_z/a", env.clone(), &keys).unwrap();
            for url in ["gs://bucket/a", "az://c/a", "https://host/a", "s3:///a", "s3://b/a?x=1", "s3://B/a", "s3://u@b/a", "s3://b:9/a"] {
                let e = open(url, env.clone(), &keys).map(|_| ()).unwrap_err().to_string();
                prop_assert!(e.contains(url) && e.contains("s3://"), "{}", e);
            }
        }
    }

    /// Why: an error is what an operator reads in the node's log: it names the object and why.
    #[test]
    fn an_error_says_what_and_why() {
        let source = || -> Source { "disk full".into() };
        let path = || "t/a".to_string();
        let errors = [
            Error::generic("memory", source()),
            Error::NotFound {
                path: path(),
                source: source(),
            },
            Error::AlreadyExists {
                path: path(),
                source: source(),
            },
            Error::Precondition {
                path: path(),
                source: source(),
            },
            Error::NotImplemented { operation: path() },
            Error::InvalidPath { path: path() },
        ];
        for e in errors {
            let text = e.to_string();
            match std::error::Error::source(&e) {
                Some(why) => assert!(text.ends_with(&why.to_string()), "{text}"),
                None => assert!(text.contains("t/a"), "{text}"),
            }
        }
    }

    /// Why: a conditional PUT is how two writers keep one object's history: it holds only over
    /// the object it names.
    #[test]
    fn a_put_over_an_object_holds_only_over_the_one_named() {
        let run = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ours: Arc<dyn ObjectStore> = Arc::new(memory::InMemory::new());
        {
            let store = ours;
            assert!(format!("{store}").contains("InMemory"), "{store}");
            run.block_on(async {
                let name = Path::from("p/x");
                let first = store.put(&name, "one".into()).await.unwrap();
                let over = |e_tag: Option<String>| PutOptions {
                    mode: PutMode::Update(UpdateVersion {
                        e_tag,
                        version: None,
                    }),
                };
                store
                    .put_opts(&name, "two".into(), over(first.e_tag.clone()))
                    .await
                    .unwrap();
                let stale = store
                    .put_opts(&name, "three".into(), over(first.e_tag))
                    .await;
                assert!(
                    matches!(stale, Err(Error::Precondition { .. })),
                    "{stale:?}"
                );
                let got = store.get(&name).await.unwrap().bytes().await.unwrap();
                assert_eq!(&got[..], b"two");
            });
        }
    }

    /// Why: a level holds what is one part below its prefix: neither the prefix's own object
    /// nor one outside it.
    #[test]
    fn a_level_holds_what_is_one_part_below() {
        let at = |name: &str| ObjectMeta {
            location: Path::from(name),
            last_modified: time::Time::default(),
            size: 0,
            e_tag: None,
            version: None,
        };
        let all = ["p", "p/a", "p/d/b", "p/d/c", "q/a"].map(at).to_vec();
        let got = one_level(Some(&Path::from("p")), all);
        let objects: Vec<_> = got.objects.iter().map(|m| m.location.to_string()).collect();
        let dirs: Vec<_> = got.common_prefixes.iter().map(Path::to_string).collect();
        assert_eq!(
            (objects, dirs),
            (vec!["p/a".to_string()], vec!["p/d".to_string()])
        );
    }

    /// Why: a name is made of owned strings too, a URL's path is bytes that may be no text,
    /// and a file's time may be before the epoch.
    #[test]
    fn a_name_and_a_time_at_their_edges() {
        let part = "a/b".to_string();
        assert_eq!(Path::from("p").join(&part).to_string(), "p/a%2Fb");
        assert!(Path::from_url_path("/%FF").is_err());
        assert_eq!(Path::default().filename(), None);
        assert_eq!(Path::from("p").join(part.clone()).to_string(), "p/a%2Fb");
        assert_eq!(Path::from(part.clone()).to_string(), "a/b");
        let name = Path::from(part);
        let below = |prefix: &Path| name.prefix_match(prefix).map(Iterator::count);
        assert_eq!(below(&Path::default()), Some(2));
        assert_eq!(below(&name), Some(0));
        assert_eq!(below(&Path::from("a")), Some(1));
        assert_eq!(below(&Path::from("b")), None);
        let before = std::time::UNIX_EPOCH - std::time::Duration::from_millis(5);
        assert_eq!(time::Time::of(before).timestamp_millis(), -5);
    }
}
