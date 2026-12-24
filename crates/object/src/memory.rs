//! A store in memory, for tests.

use crate::path::Path;
use crate::time::Time;
use crate::*;
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Debug, Default)]
struct State {
    next: u64,
    objects: BTreeMap<Path, (Bytes, u64, Time)>,
}

#[derive(Clone, Debug, Default)]
pub struct InMemory {
    state: Arc<Mutex<State>>,
}

impl InMemory {
    pub fn new() -> InMemory {
        InMemory::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn missing(path: &Path) -> Error {
        Error::NotFound {
            path: path.to_string(),
            source: "no such object".into(),
        }
    }

    fn meta(path: &Path, o: &(Bytes, u64, Time)) -> ObjectMeta {
        ObjectMeta {
            location: path.clone(),
            last_modified: o.2,
            size: o.0.len() as u64,
            e_tag: Some(o.1.to_string()),
            version: None,
        }
    }

    fn put_now(&self, path: &Path, bytes: Bytes, mode: PutMode) -> Result<PutResult> {
        let mut s = self.state();
        let held = s.objects.get(path);
        match mode {
            PutMode::Create if held.is_some() => {
                return Err(Error::AlreadyExists {
                    path: path.to_string(),
                    source: "the name is taken".into(),
                });
            }
            PutMode::Update(v) if held.map(|o| o.1.to_string()) != v.e_tag || held.is_none() => {
                return Err(Error::Precondition {
                    path: path.to_string(),
                    source: "another object".into(),
                });
            }
            _ => {}
        }
        s.next += 1;
        let tag = s.next;
        // (the machine's clock, as a store elsewhere has its own: not the node's)
        #[allow(clippy::disallowed_methods)]
        let at = Time::of(std::time::SystemTime::now());
        s.objects.insert(path.clone(), (bytes, tag, at));
        Ok(PutResult {
            e_tag: Some(tag.to_string()),
            version: None,
        })
    }

    fn under(&self, prefix: Option<&Path>, after: Option<&Path>) -> Vec<Result<ObjectMeta>> {
        let dir = prefix.map_or(String::new(), |p| match p.as_ref() {
            "" => String::new(),
            p => format!("{p}/"),
        });
        (self.state().objects.iter())
            .filter(|(p, _)| p.as_ref().starts_with(&dir) && after.is_none_or(|a| *p > a))
            .map(|(p, o)| Ok(Self::meta(p, o)))
            .collect()
    }
}

impl std::fmt::Display for InMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InMemory")
    }
}

impl ObjectStore for InMemory {
    fn put_opts<'a>(
        &'a self,
        path: &'a Path,
        bytes: Bytes,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult>> {
        async move { self.put_now(path, bytes, opts.mode) }.boxed()
    }

    fn get<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<GetResult>> {
        async move {
            let s = self.state();
            let o = s.objects.get(path).ok_or_else(|| Self::missing(path))?;
            let bytes = o.0.clone();
            Ok(GetResult {
                meta: Self::meta(path, o),
                body: async move { Ok(bytes) }.boxed(),
            })
        }
        .boxed()
    }

    fn get_range<'a>(&'a self, path: &'a Path, range: Range<u64>) -> BoxFuture<'a, Result<Bytes>> {
        async move {
            if range.start >= range.end {
                return Err(Error::generic("memory", format!("no bytes {range:?}")));
            }
            let s = self.state();
            let o = s.objects.get(path).ok_or_else(|| Self::missing(path))?;
            let len = o.0.len() as u64;
            if range.start >= len {
                return Err(Error::generic(
                    "memory",
                    format!("no bytes {range:?} of {len}"),
                ));
            }
            Ok(o.0.slice(range.start as usize..range.end.min(len) as usize))
        }
        .boxed()
    }

    fn delete<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<()>> {
        // (a name that holds nothing is deleted, as S3 answers)
        async move {
            self.state().objects.remove(path);
            Ok(())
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
        futures::stream::iter(self.under(prefix, None)).boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        futures::stream::iter(self.under(prefix, Some(offset))).boxed()
    }
}
