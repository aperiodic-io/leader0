//! The file store and the memory store against a reference that takes the same
//! steps (a map of names to bytes): after every step each answers as the reference does, a
//! crashed PUT's staging file beside them.

use crate::path::Path;
use crate::*;
use futures::TryStreamExt;
use proptest::prelude::*;
use std::sync::Arc;

/// Names no one of which is another's directory.
const NAMES: [&str; 6] = ["a", "d/b", "d/e/c", "d/e/f", "g/h", "i"];
const DIRS: [&str; 4] = ["", "d", "d/e", "g"];

#[derive(Debug, Clone)]
enum Op {
    Put(usize, Vec<u8>, bool),
    Get(usize),
    Range(usize, u64, u64),
    Delete(usize),
    List(usize, Option<usize>),
    Level(usize),
    /// A PUT cut off before its rename: its staging file stays (a file store alone has one).
    Crash(usize, u8),
}

fn op() -> impl Strategy<Value = Op> {
    let name = 0..NAMES.len();
    let body = prop::collection::vec(any::<u8>(), 0..12);
    prop_oneof![
        (name.clone(), body, any::<bool>()).prop_map(|(n, b, c)| Op::Put(n, b, c)),
        name.clone().prop_map(Op::Get),
        (name.clone(), 0u64..14, 0u64..14).prop_map(|(n, a, b)| Op::Range(n, a, b)),
        name.clone().prop_map(Op::Delete),
        (0..DIRS.len(), prop::option::of(name.clone())).prop_map(|(d, a)| Op::List(d, a)),
        (0..DIRS.len()).prop_map(Op::Level),
        (name, 1u8..4).prop_map(|(n, k)| Op::Crash(n, k)),
    ]
}

struct Under {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    /// The directory it keeps its files in, if it keeps files.
    dir: Option<std::path::PathBuf>,
}

impl Under {
    fn name(&self, n: &str) -> Path {
        (n.split('/').filter(|p| !p.is_empty())).fold(self.prefix.clone(), |p, part| p.join(part))
    }

    fn short(&self, p: &Path) -> String {
        let parts = p.prefix_match(&self.prefix).expect("under the prefix");
        let parts: Vec<String> = parts.map(|p| p.as_ref().into()).collect();
        parts.join("/")
    }

    /// What `op` answered, as the reference says it.
    async fn step(&self, op: &Op) -> String {
        let s = &self.store;
        match op {
            Op::Put(n, body, create) => {
                let mode = match create {
                    true => PutMode::Create,
                    false => PutMode::Overwrite,
                };
                let opts = PutOptions { mode };
                let name = self.name(NAMES[*n]);
                match s.put_opts(&name, body.clone().into(), opts).await {
                    Ok(_) => "put".into(),
                    Err(Error::AlreadyExists { .. }) => "taken".into(),
                    Err(e) => format!("{e}"),
                }
            }
            Op::Get(n) => match s.get(&self.name(NAMES[*n])).await {
                Ok(got) => {
                    let size = got.meta.size;
                    format!("{size} {:?}", got.bytes().await.map(|b| b.to_vec()).ok())
                }
                Err(Error::NotFound { .. }) => "none".into(),
                Err(e) => format!("{e}"),
            },
            Op::Range(n, a, b) => match s.get_range(&self.name(NAMES[*n]), *a..*b).await {
                Ok(got) => format!("{:?}", got.to_vec()),
                Err(Error::NotFound { .. }) => "none".into(),
                Err(_) => "refused".into(),
            },
            Op::Delete(n) => match s.delete(&self.name(NAMES[*n])).await {
                Ok(()) => "deleted".into(),
                Err(Error::NotFound { .. }) => "none".into(),
                Err(e) => format!("{e}"),
            },
            Op::List(d, after) => {
                let dir = self.name(DIRS[*d]);
                let all = match after {
                    Some(a) => s.list_with_offset(Some(&dir), &self.name(NAMES[*a])),
                    None => s.list(Some(&dir)),
                };
                let all: Result<Vec<_>> = all.try_collect().await;
                let mut all: Vec<_> = (all.expect("a list").iter())
                    .map(|m| (self.short(&m.location), m.size))
                    .collect();
                all.sort();
                format!("{all:?}")
            }
            Op::Level(d) => {
                let dir = self.name(DIRS[*d]);
                let got = s.list_with_delimiter(Some(&dir)).await.expect("a list");
                let mut objects: Vec<_> = got
                    .objects
                    .iter()
                    .map(|m| self.short(&m.location))
                    .collect();
                let mut dirs = vec![];
                for p in &got.common_prefixes {
                    // (a directory keeps one it once made, with nothing left in it)
                    let held: Vec<_> = s.list(Some(p)).try_collect().await.expect("a list");
                    if !held.is_empty() {
                        dirs.push(self.short(p));
                    }
                }
                objects.sort();
                dirs.sort();
                format!("{objects:?} {dirs:?}")
            }
            Op::Crash(n, k) => {
                if let Some(dir) = &self.dir {
                    let at = dir.join(format!("{}#{k}", NAMES[*n]));
                    std::fs::create_dir_all(at.parent().expect("a parent")).expect("dirs");
                    std::fs::write(at, b"cut").expect("a staging file");
                }
                "crashed".into()
            }
        }
    }
}

/// What the reference answers. A directory with nothing left in it is listed by no store but a
/// file one (it stays), so `Level` answers for what holds an object.
fn answer(all: &mut BTreeMap<String, Vec<u8>>, op: &Op) -> String {
    let under = |dir: &str, n: &str| dir.is_empty() || n.starts_with(&format!("{dir}/"));
    match op {
        Op::Put(n, body, create) => {
            if *create && all.contains_key(NAMES[*n]) {
                return "taken".into();
            }
            all.insert(NAMES[*n].into(), body.clone());
            "put".into()
        }
        Op::Get(n) => match all.get(NAMES[*n]) {
            Some(b) => format!("{} {:?}", b.len(), Some(b.clone())),
            None => "none".into(),
        },
        Op::Range(n, a, b) => match all.get(NAMES[*n]) {
            Some(x) if a < b && (*a as usize) < x.len() => {
                format!("{:?}", &x[*a as usize..(*b as usize).min(x.len())])
            }
            Some(_) => "refused".into(),
            // (a range that holds nothing is refused before the store is asked)
            None if a >= b => "refused".into(),
            None => "none".into(),
        },
        Op::Delete(n) => match all.remove(NAMES[*n]) {
            Some(_) => "deleted".into(),
            None => "none".into(),
        },
        Op::List(d, after) => {
            let list: Vec<_> = (all.iter())
                .filter(|(n, _)| under(DIRS[*d], n))
                .filter(|(n, _)| after.is_none_or(|a| n.as_str() > NAMES[a]))
                .map(|(n, b)| (n.clone(), b.len() as u64))
                .collect();
            format!("{list:?}")
        }
        Op::Level(d) => {
            let (mut objects, mut dirs) = (vec![], std::collections::BTreeSet::new());
            for n in all.keys().filter(|n| under(DIRS[*d], n)) {
                let rest = n
                    .strip_prefix(DIRS[*d])
                    .unwrap_or(n)
                    .trim_start_matches('/');
                match rest.split_once('/') {
                    Some((first, _)) => {
                        let join = if DIRS[*d].is_empty() { "" } else { "/" };
                        dirs.insert(format!("{}{join}{first}", DIRS[*d]));
                    }
                    None => objects.push(n.clone()),
                }
            }
            format!("{objects:?} {:?}", Vec::from_iter(dirs))
        }
        Op::Crash(..) => "crashed".into(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Why: the tier, the archive and the export are written against one behaviour, and are
    /// tested on a directory and in memory for what they do on S3; a crash leaves a staging
    /// file, which is never an object.
    #[test]
    fn every_store_answers_as_the_reference(ops in prop::collection::vec(op(), 1..40)) {
        let tmp = tempfile::tempdir().unwrap();
        let at = Path::from_url_path(tmp.path().to_str().unwrap()).unwrap();
        let prefix = Path::from("p");
        let stores = [
            Under {
                store: Arc::new(file::LocalFileSystem::new().with_fsync(true)),
                prefix: at,
                dir: Some(tmp.path().into()),
            },
            Under { store: Arc::new(memory::InMemory::new()), prefix, dir: None },
        ];
        let run = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for under in &stores {
            let mut all = BTreeMap::new();
            for op in &ops {
                let mut want = answer(&mut all, op);
                let got = run.block_on(under.step(op));
                // (a directory says a name held nothing, S3 and memory do not: `delete_object`
                // takes either)
                if let (Op::Delete(_), None) = (op, &under.dir) {
                    want = "deleted".into();
                }
                prop_assert_eq!(got, want, "{} {:?}", under.store, op);
            }
        }
    }
}

/// Why: a store written before this crate is read by the names it was written under: each
/// row is what the `object_store` library (0.14) made of the same words (`names.tsv`, written by
/// it before it went).
#[test]
fn a_name_is_what_the_library_made_of_the_same_words() {
    let words = [
        "", ".", "..", "a/b", "%2F", "a b", "\u{e9}", "*", "%", "\\", "a\nb", "#?+",
    ];
    let mut cases: Vec<Vec<&str>> = vec![vec![]];
    for a in words {
        cases.push(vec![a]);
        for b in words {
            cases.push(vec![a, b]);
        }
    }
    let q = |s: &str| format!("{s:?}");
    let rows = include_str!("names.tsv").lines();
    assert_eq!(rows.clone().count(), cases.len());
    for (ws, theirs) in cases.into_iter().zip(rows) {
        let whole = ws.join("/");
        let joined = ws.iter().fold(Path::from("p"), |p, w| p.join(*w));
        let parts: Vec<String> = joined.parts().map(|p| p.as_ref().into()).collect();
        let mut row = vec![
            q(&format!("{ws:?}")),
            q(Path::from(whole.as_str()).as_ref()),
            q(joined.as_ref()),
            q(&format!("{:?}", joined.filename())),
            q(&format!("{parts:?}")),
        ];
        for text in [whole.clone(), format!("/{whole}/")] {
            row.push(q(&format!(
                "{:?}",
                Path::parse(&text).ok().map(|p| p.to_string())
            )));
            let url = Path::from_url_path(&text).ok().map(|p| p.to_string());
            row.push(q(&format!("{url:?}")));
        }
        assert_eq!(row.join("\t"), theirs, "{ws:?}");
    }
}
