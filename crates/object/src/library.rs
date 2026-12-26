//! S3 as the `object_store` library has it, behind this crate's names. It goes once S3 is ours
//! (docs/proposals/dependency-rewrites.md, brief 3).

use crate::path::Path;
use crate::time::Time;
use crate::*;
use futures::{FutureExt, StreamExt};
use object_store::ObjectStoreExt as _;
use std::sync::Arc;

type Theirs = Arc<dyn object_store::ObjectStore>;

/// The store the library makes of `url`, its options over the environment's.
pub fn open(
    url: &reqwest::Url,
    env: impl IntoIterator<Item = (String, String)>,
    options: &BTreeMap<String, String>,
) -> Result<(Arc<dyn ObjectStore>, Path)> {
    // (an https store's TLS is rustls on ring, as the node's own: results/packs.md)
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    // the environment's credentials and region, as the SDKs read them
    let env = env.into_iter().map(|(k, v)| (k.to_ascii_lowercase(), v));
    let (store, prefix) =
        object_store::parse_url_opts(url, env.chain(options.clone())).map_err(ours)?;
    let prefix = Path::parse(prefix.as_ref())?;
    Ok((Arc::new(Library(store.into())), prefix))
}

#[derive(Debug, Clone)]
struct Library(Theirs);

impl std::fmt::Display for Library {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Their name for ours: the same bytes, percent-encoded already.
fn their(path: &Path) -> Result<object_store::path::Path> {
    object_store::path::Path::parse(path.as_ref()).map_err(|_| Error::InvalidPath {
        path: path.to_string(),
    })
}

fn ours(e: object_store::Error) -> Error {
    use object_store::Error as E;
    match e {
        E::NotFound { path, source } => Error::NotFound { path, source },
        E::AlreadyExists { path, source } => Error::AlreadyExists { path, source },
        E::Precondition { path, source } => Error::Precondition { path, source },
        e => Error::generic("object store", e),
    }
}

fn meta(m: object_store::ObjectMeta) -> Result<ObjectMeta> {
    Ok(ObjectMeta {
        location: Path::parse(m.location.as_ref())?,
        last_modified: Time(m.last_modified.timestamp_millis()),
        size: m.size,
        e_tag: m.e_tag,
        version: m.version,
    })
}

fn listed(
    all: futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>,
) -> BoxStream<'static, Result<ObjectMeta>> {
    all.map(|m| m.map_err(ours).and_then(meta)).boxed()
}

fn under(prefix: Option<&Path>) -> Result<Option<object_store::path::Path>> {
    prefix.map(their).transpose()
}

impl ObjectStore for Library {
    fn put_opts<'a>(
        &'a self,
        path: &'a Path,
        bytes: Bytes,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult>> {
        async move {
            let mode = match opts.mode {
                PutMode::Overwrite => object_store::PutMode::Overwrite,
                PutMode::Create => object_store::PutMode::Create,
                PutMode::Update(v) => object_store::PutMode::Update(object_store::UpdateVersion {
                    e_tag: v.e_tag,
                    version: v.version,
                }),
            };
            let opts = object_store::PutOptions {
                mode,
                ..Default::default()
            };
            let done = self.0.put_opts(&their(path)?, bytes.into(), opts).await;
            done.map(|r| PutResult {
                e_tag: r.e_tag,
                version: r.version,
            })
            .map_err(ours)
        }
        .boxed()
    }

    fn get<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<GetResult>> {
        async move {
            let got = self.0.get(&their(path)?).await.map_err(ours)?;
            Ok(GetResult {
                meta: meta(got.meta.clone())?,
                body: async move { got.bytes().await.map_err(ours) }.boxed(),
            })
        }
        .boxed()
    }

    fn get_range<'a>(&'a self, path: &'a Path, range: Range<u64>) -> BoxFuture<'a, Result<Bytes>> {
        async move {
            // (refused before the store is asked, as our own stores do)
            if range.start >= range.end {
                return Err(Error::generic(
                    "object store",
                    format!("no bytes {range:?}"),
                ));
            }
            (self.0.get_range(&their(path)?, range).await).map_err(ours)
        }
        .boxed()
    }

    fn delete<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<()>> {
        async move { self.0.delete(&their(path)?).await.map_err(ours) }.boxed()
    }

    fn list_with_delimiter<'a>(
        &'a self,
        prefix: Option<&'a Path>,
    ) -> BoxFuture<'a, Result<ListResult>> {
        async move {
            let got = self.0.list_with_delimiter(under(prefix)?.as_ref()).await;
            let got = got.map_err(ours)?;
            let prefixes = got.common_prefixes.iter();
            Ok(ListResult {
                common_prefixes: prefixes
                    .map(|p| Path::parse(p.as_ref()))
                    .collect::<Result<_>>()?,
                objects: got.objects.into_iter().map(meta).collect::<Result<_>>()?,
            })
        }
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        match under(prefix) {
            Ok(p) => listed(self.0.list(p.as_ref())),
            Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
        }
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        match under(prefix).and_then(|p| Ok((p, their(offset)?))) {
            Ok((p, o)) => listed(self.0.list_with_offset(p.as_ref(), &o)),
            Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
        }
    }
}

/// `Library` over the library's memory store takes the same steps as our own stores.
#[cfg(test)]
pub(crate) fn over_memory() -> Arc<dyn ObjectStore> {
    Arc::new(Library(Arc::new(object_store::memory::InMemory::new())))
}
