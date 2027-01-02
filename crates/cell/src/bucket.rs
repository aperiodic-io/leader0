//! A cell's archive: what a segment's objects hold, and which objects a restore takes (the model
//! `CellBucket`, crates/models/src/cell_bucket.rs). Batches are kept in the mesh's archive
//! format (`leader0_export::archive`), which outlives the cell's own file formats: a restore is how
//! data crosses a change of those, not one of Core's batch format (format 4 reads no chunk of an
//! earlier one). What says the rest (floors, owners, positions, moved tenants) is
//! the `State` of a run. A run is what one call stores: the entries from the first that is not
//! stored to the node's newest snapshot. Its state names its packs and is put last. Two nodes may
//! store at once, so a restore takes every run whose state is there. `archive` is what the engine
//! calls on the leader (`crate::archive`), `read` what a restore is to be made from.
use crate::archive::{Archive, Put, Sealed};
use crate::mv::{self, Mark, Page, Pull, Row};
use crate::restore::{live, own};
use crate::table::Chunk;
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use leader0_export::archive::{
    Entry, Item, decode_chunk, encode_chunk, encode_pack, pack_index, scope,
};
use leader0_export::config::ObjectStoreConfig;
use leader0_export::obj::{self, Bucket};
use leader0_export::proto::{Batch, LogId};
use leader0_wire::control::{Command, Suspension};
use object_store::path::Path;
use object_store::{ObjectStore, PutMode};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::sync::Arc;
use std::time::Duration;

/// About what a chunk holds of batches.
const CHUNK_BYTES: usize = 8 << 20;
/// About what a pack holds before it is put: a run is never in memory whole.
const PACK_BYTES: usize = if cfg!(test) { 4 << 10 } else { 64 << 20 };
/// No object is read that is larger: a pack is one batch past `PACK_BYTES` at the most, a state has
/// every stream's row.
const MAX_OBJECT: u64 = 1 << 30;
const STATE: &[u8; 4] = b"L0CS";
const STATE_VERSION: u8 = 7;

/// What the cell knows at the end of a run that its batches do not say.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub marks: BTreeMap<String, Mark>,
    pub page: Page,
    /// The deleted tenants' ids (`edition::State::deleted`): their streams are still stored, and a
    /// cell made from this must not give such an id out again.
    pub deleted: Vec<String>,
    /// What makes the others anew (`edition::State::tenants`): of a key its digest, never the key.
    pub tenants: Vec<Command>,
    /// What is suspended, each prefix with its run's token (`edition::State::suspended`).
    pub suspended: Vec<(String, Suspension)>,
    /// The names of the run's packs.
    pub packs: Vec<String>,
    /// The first entry that any run of the archive has: past 1, what was before it is not there.
    /// Set by `read`, and not stored.
    #[serde(skip)]
    pub from: u64,
}

impl State {
    pub fn encode(&self) -> Vec<u8> {
        let json = serde_json::to_vec(self).expect("a state is JSON");
        obj::seal(STATE, STATE_VERSION, &json)
    }

    pub fn decode(b: &[u8]) -> Result<State> {
        serde_json::from_slice(obj::unseal(STATE, STATE_VERSION, b)?).context("an archive's state")
    }
}

/// The objects of a run's batches, each with when it was accepted: a pack for each scope (a
/// tenant, or `_`), of chunks each of one writer log with no gap in it.
pub fn packs(batches: &[(Bytes, u64)]) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut logs: BTreeMap<(String, LogId), Vec<(Batch, u64)>> = BTreeMap::new();
    for (b, ms) in batches {
        let b = Batch::parse(b.clone())?;
        let of = (scope(&b.id.log.stream).to_string(), b.id.log.clone());
        logs.entry(of).or_default().push((b, *ms));
    }
    let mut out: BTreeMap<String, Vec<(LogId, Item)>> = BTreeMap::new();
    for ((scope, log), mut all) in logs {
        all.sort_by_key(|(b, _)| b.id.first_seq);
        let mut at = 0;
        while at < all.len() {
            let (from, mut to, mut bytes) = (all[at].0.id.first_seq, all[at].0.end_seq(), 0);
            let mut end = at;
            while end < all.len() && bytes < CHUNK_BYTES {
                let b = &all[end].0;
                if end > at && b.id.first_seq != to {
                    break;
                }
                (to, bytes, end) = (b.end_seq(), bytes + b.bytes.len(), end + 1);
            }
            let (batches, ms): (Vec<_>, Vec<_>) =
                (all[at..end].iter().map(|(b, ms)| (b.bytes.clone(), *ms))).unzip();
            let bytes = encode_chunk(&log, from, to, from, &batches, &ms).into();
            let chunk = Item::Chunk {
                from,
                to,
                begin: from,
                era: 0,
                bytes,
            };
            out.entry(scope.clone())
                .or_default()
                .push((log.clone(), chunk));
            at = end;
        }
    }
    Ok((out.into_iter())
        .map(|(scope, items)| (scope, encode_pack(&items, false)))
        .collect())
}

/// A pack's batches, each with when it was accepted; an error for any byte that is not right.
pub fn unpack(pack: &Bytes) -> Result<Vec<(Bytes, u64)>> {
    let mut out = vec![];
    each(pack, |batches| {
        out.extend(batches);
        Ok(())
    })?;
    Ok(out)
}

/// `unpack`, a chunk's batches at a time: a restore holds no pack's batches beside the pack.
fn each(pack: &Bytes, mut keep: impl FnMut(Vec<(Bytes, u64)>) -> Result<()>) -> Result<()> {
    for (log, e) in pack_index(pack, pack.len() as u64)? {
        let Entry::Chunk {
            from, to, off, len, ..
        } = e
        else {
            anyhow::bail!("a mark in a cell's pack");
        };
        // (`pack_index` saw that the chunk lies within the pack)
        let chunk = decode_chunk(&pack[off as usize..(off + len) as usize], &log, from, to)?;
        keep(chunk.batches.into_iter().zip(chunk.accept_ms).collect())?;
    }
    Ok(())
}

/// Batches written to a file as they are read, and then mapped: what a restore keeps in memory says
/// where each is, and the kernel takes the rest back as it needs. The file is under `TMPDIR`, and
/// has no name once it is made.
// ponytail: each batch's identity is still in memory, some hundred bytes; a table on disk when a
// cell has too many batches for that
struct Spill {
    file: BufWriter<File>,
    len: usize,
}

impl Spill {
    fn new() -> Result<Spill> {
        let name = format!("leader0-restore-{:016x}", rand::random::<u64>());
        let path = std::env::temp_dir().join(name);
        let file = (File::options().read(true).write(true).create_new(true))
            .mode(0o600) // (every event of the cell)
            .open(&path)
            .with_context(|| format!("make {}", path.display()))?;
        std::fs::remove_file(&path)?;
        let file = BufWriter::new(file);
        Ok(Spill { file, len: 0 })
    }

    /// Writes `b`, and says where in the map it will be.
    fn put(&mut self, b: &[u8]) -> Result<Range<usize>> {
        (self.file.write_all(b)).context("keep a batch in a file under TMPDIR")?;
        let at = self.len;
        self.len += b.len();
        Ok(at..self.len)
    }

    #[allow(unsafe_code)]
    fn map(mut self) -> Result<Bytes> {
        self.file
            .flush()
            .context("keep a batch in a file under TMPDIR")?;
        if self.len == 0 {
            return Ok(Bytes::new());
        }
        let fd = self.file.get_ref().as_raw_fd();
        // SAFETY: a new mapping of the whole of a file that is `len` long, has no name and is not
        // written again, so no one changes or shortens what is mapped.
        let at = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                self.len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                fd,
                0,
            )
        };
        ensure!(
            at != libc::MAP_FAILED,
            "map: {}",
            std::io::Error::last_os_error()
        );
        Ok(Bytes::from_owner(Map(at.cast(), self.len)))
    }
}

/// A mapping, unmapped when the last of its `Bytes` is dropped.
struct Map(*const u8, usize);

// SAFETY: read only, and its own.
#[allow(unsafe_code)]
unsafe impl Send for Map {}

impl AsRef<[u8]> for Map {
    #[allow(unsafe_code)]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: `len` mapped bytes, until `drop`.
        unsafe { std::slice::from_raw_parts(self.0, self.1) }
    }
}

impl Drop for Map {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        // SAFETY: what `mmap` gave, once.
        unsafe { libc::munmap(self.0.cast_mut().cast(), self.1) };
    }
}

/// A bucket, its calls each given up at the config's deadline.
struct Store {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    deadline: Duration,
    /// When the last sweep was.
    swept: std::sync::Mutex<Option<std::time::Instant>>,
}

/// How often a pass sweeps, at the most: a sweep lists the line's objects.
// ponytail: a listing of every run of the line, states too, once in this; list from the oldest pack the
// index names once a line has so many runs that it shows
const SWEEP: Duration = Duration::from_secs(if cfg!(test) { 0 } else { 5 });

impl Bucket for Store {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    async fn call<T: Send>(
        &self,
        _what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        obj::bounded(&obj::BACKGROUND, self.deadline, f).await
    }
}

impl Store {
    fn open(cfg: &ObjectStoreConfig) -> Result<(Store, tokio::runtime::Runtime)> {
        // (its errors name the url)
        // (a secret may have a `/`, so an `@` anywhere is taken for its end; a path of this machine may have one)
        let (scheme, rest) = cfg.url.split_once("://").unwrap_or(("", &cfg.url));
        let user = rest.contains('@') && (scheme != "file" || !rest.starts_with('/'));
        anyhow::ensure!(
            !user && !cfg.url.contains('?'),
            "object_store.url has a user, a password or a query in it: a credential goes in object_store.options"
        );
        let (store, prefix) = obj::open_store(&cfg.url, &cfg.options)?;
        let deadline = Duration::from_millis(cfg.timeout_ms);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let store = Store {
            store,
            prefix,
            deadline,
            swept: Default::default(),
        };
        Ok((store, rt))
    }

    fn at(&self, name: &str) -> Path {
        Path::from(format!("{}/{name}", self.prefix))
    }

    async fn get(&self, name: &str) -> Result<Bytes> {
        let got = self.get_object(&self.at(name), MAX_OBJECT).await?;
        Ok(got.with_context(|| format!("the archive has no {name}"))?.1)
    }

    /// Puts it, and it is there once it reads back as it was (rule `confirm`).
    async fn put(&self, name: &str, b: Vec<u8>) -> Result<()> {
        let b = Bytes::from(b);
        self.put_object(&self.at(name), b.clone(), PutMode::Create)
            .await?;
        ensure!(self.get(name).await? == b, "{name} reads back otherwise");
        Ok(())
    }

    /// Stores a run: its packs, then its state (rule `confirm`; the engine logs it as stored). A tiered
    /// stream's batches go to packs of its own, which its state does not name: the table's index does
    /// (`Put::index`; `CellTier`'s `split`, `in_table`). Then the packs of those that nothing names any
    /// more go (`sweep`).
    async fn upload(&self, sealed: &Sealed) -> Result<Put> {
        let (head, table) = sealed.table()?;
        let of = Of {
            line: sealed.line.clone(),
            first: sealed.first,
            last: head.upto,
            node: sealed.node,
            run: rand::random(),
        };
        let (mut due, mut bytes, mut names, mut put) = (vec![], 0, vec![], 0);
        let (mut index, mut tiered) = (vec![], vec![]);
        for stream in &table.streams {
            let mut next = Pull::since(&table, &stream.name, sealed.first - 1);
            let mut of_stream = 0;
            while let Some(pull) = next {
                let got = mv::pull(&[pull], &sealed.segs, &sealed.store, PACK_BYTES)?;
                let chunks = mv::chunks(&got, 0).context("a stream's batches do not read")?;
                let Some(last) = chunks.last() else {
                    bail!("{}: entries went before they were stored", stream.name);
                };
                next = Pull::of(&table, &stream.name, last.to);
                for r in chunks.iter().flat_map(|c| &c.recs) {
                    let b = (Bytes::copy_from_slice(r.batch), r.accept_ms);
                    match stream.tier {
                        true => (tiered.push(b), of_stream += r.batch.len()),
                        false => (due.push(b), bytes += r.batch.len()),
                    };
                }
                if bytes >= PACK_BYTES {
                    put += self.put_packs(&of, &mut due, &mut names).await?;
                    bytes = 0;
                }
                if of_stream >= PACK_BYTES {
                    put += self.put_tiered(&of, &mut tiered, &mut index).await?;
                    of_stream = 0;
                }
            }
            put += self.put_tiered(&of, &mut tiered, &mut index).await?;
        }
        put += self.put_packs(&of, &mut due, &mut names).await?;
        let positions = table.positions(None);
        let state = State {
            marks: table.marks.all().clone(),
            page: Page {
                rows: table
                    .streams
                    .iter()
                    .filter_map(|s| Row::of(&table, s))
                    .collect(),
                positions: positions
                    .map(|(k, x)| (k.clone(), (x.0.clone(), x.2)))
                    .collect(),
                ..Page::of(&table)
            },
            deleted: table.edition.deleted(),
            tenants: table.edition.tenants(),
            suspended: (table.edition.suspended().into_iter())
                .filter_map(|p| table.edition.suspension(&p).map(|s| (p, s)))
                .collect(),
            packs: names,
            from: 0,
        };
        self.put(&of.name("state"), state.encode()).await?;
        // (a sweep that fails is tried at a later pass: what this one stored is stored)
        if let Err(e) = self.sweep(sealed, &table).await {
            eprintln!("the archive's sweep of the packs nothing names: {e:#}");
        }
        Ok(Put {
            last: head.upto,
            chunks: put,
            index,
        })
    }

    /// Puts a tiered stream's batches in a pack of its own (`CellTier`'s `split`), and says where each
    /// chunk of it is, for the table's index.
    async fn put_tiered(
        &self,
        of: &Of,
        due: &mut Vec<(Bytes, u64)>,
        index: &mut Vec<(Box<str>, Chunk)>,
    ) -> Result<u64> {
        let mut put = 0;
        // (a batch's log and first number, and when it was accepted: for each chunk its newest)
        let ids = (due.iter())
            .map(|(b, ms)| Ok((Batch::parse(b.clone())?.id, *ms)))
            .collect::<Result<Vec<_>>>()?;
        for (scope, pack) in packs(due)? {
            let name = of.name(&format!("{scope}.t{}", index.len()));
            for (log, e) in pack_index(&pack, pack.len() as u64)? {
                let Entry::Chunk {
                    from, to, off, len, ..
                } = e
                else {
                    bail!("a mark in a pack of a run's");
                };
                let of_it = |(id, _): &&(leader0_export::proto::BatchId, u64)| {
                    id.log == log && (from..to).contains(&id.first_seq)
                };
                let ms = ids.iter().filter(of_it).map(|x| x.1).max().unwrap_or(0);
                let c = Chunk {
                    writer: log.writer.as_str().into(),
                    epoch: log.epoch,
                    from,
                    to,
                    ms,
                    pack: name.as_str().into(),
                    off,
                    len,
                };
                index.push((log.stream.as_str().into(), c));
                put += 1;
            }
            self.put(&name, pack).await?;
        }
        due.clear();
        Ok(put)
    }

    /// Deletes the packs of tiered streams that the table's index names nowhere, of runs whose entries it
    /// says are stored (`CellTier`'s sweep: by then no op names them again, `sweep_stored`; and by the
    /// table, not the node's config, `cut_by_table`). Of this line of the cell alone: another's is of
    /// other entries under the same numbers.
    async fn sweep(&self, sealed: &Sealed, table: &crate::table::Table) -> Result<()> {
        {
            let mut at = self.swept.lock().unwrap_or_else(|e| e.into_inner());
            if at.is_some_and(|at| crate::node::now() - at < SWEEP) {
                return Ok(());
            }
            *at = Some(crate::node::now());
        }
        let named: BTreeSet<&str> = (table.index.values().flatten()).map(|c| &*c.pack).collect();
        let line = Of {
            line: sealed.line.clone(),
            first: 1,
            last: 1,
            node: 0,
            run: 0,
        };
        let dir = line.name("state");
        let dir = self.at(dir.split_once('/').map_or("", |d| d.0));
        for o in self.list_objects(&dir).await? {
            let path = o.location.as_ref();
            let name = path.strip_prefix(self.prefix.as_ref()).unwrap_or(path);
            let name = name.trim_start_matches('/');
            let Some((of, what)) = Of::read(name) else {
                continue;
            };
            if is_tiered(what)
                && of.line == sealed.line
                && of.last <= table.left.stored
                && !named.contains(name)
            {
                self.delete_object(&o.location).await?;
            }
        }
        Ok(())
    }

    async fn put_packs(
        &self,
        of: &Of,
        due: &mut Vec<(Bytes, u64)>,
        names: &mut Vec<String>,
    ) -> Result<u64> {
        let mut chunks = 0;
        for (scope, pack) in packs(due)? {
            let name = of.name(&format!("{scope}.{}", names.len()));
            chunks += pack_index(&pack, pack.len() as u64)?.len() as u64;
            self.put(&name, pack).await?;
            names.push(name);
        }
        due.clear();
        Ok(chunks)
    }

    async fn read(&self) -> Result<(State, Vec<(Bytes, u64)>)> {
        // (of each run only what another's state does not say is kept: every state names every
        // stream, and a cell that has run for long has thousands of them)
        let (mut runs, mut torn) = (vec![], vec![]);
        let (mut deleted, mut revoked) = (BTreeSet::new(), BTreeSet::new());
        let mut newest: Option<((usize, u64), State)> = None;
        // (a tiered stream's packs, which no state names: the table's index did. All of them, as every
        // run's packs: of two that hold a batch, either)
        let mut tiered = vec![];
        for o in self.list_objects(&self.prefix).await? {
            let path = o.location.as_ref();
            let name = path.strip_prefix(self.prefix.as_ref()).unwrap_or(path);
            let name = name.trim_start_matches('/');
            let Some((of, what)) = Of::read(name) else {
                continue;
            };
            if is_tiered(what) {
                tiered.push((of.line.len(), name.to_string()));
            }
            if what != "state" {
                continue;
            }
            let b = self.get(name).await?;
            // (one that another build stored is not torn: `unseal` names its version)
            let other = b.starts_with(STATE) && b.get(4).is_some_and(|&v| v != STATE_VERSION);
            match State::decode(&b) {
                Err(e) if other => return Err(e.context(format!("{name} in the archive"))),
                Ok(mut state) => {
                    // (a line made from a disk that was behind never saw what another deleted: any
                    // run's word that an id is gone, or a key revoked, stands)
                    deleted.extend(std::mem::take(&mut state.deleted));
                    revoked.extend(state.tenants.iter().flat_map(revocations));
                    let at = (of.line.len(), of.last);
                    runs.push((of, std::mem::take(&mut state.packs)));
                    if newest.as_ref().is_none_or(|n| n.0 <= at) {
                        newest = Some((at, state));
                    }
                }
                Err(e) => torn.push((of, e)),
            }
        }
        // (a torn upload leaves one: its run was not logged as stored, and was stored again, by more
        // than one if another node's segments end elsewhere: rule `by_union`)
        for (of, e) in torn {
            let same = runs.iter().map(|r| &r.0).filter(|r| r.line == of.line);
            let same: Vec<Of> = same.cloned().collect();
            let from = same.iter().any(|r| r.first <= of.first);
            let to = same.iter().any(|r| r.last >= of.last);
            if !(from && to && gap(&same).is_none()) {
                return Err(e.context(format!("the state of entries {}-{}", of.first, of.last)));
            }
        }
        let ofs: Vec<_> = runs.iter().map(|r| r.0.clone()).collect();
        if let Some(entry) = gap(&ofs) {
            bail!(
                "the archive has nothing of entry {entry}, and has later ones: an object is gone"
            );
        }
        runs.sort_by_key(|r| (r.0.line.len(), r.0.last));
        let (mut spill, mut at) = (Spill::new()?, vec![]);
        for (of, packs) in &runs {
            let mut of_run = vec![];
            for name in packs {
                each(&self.get(name).await?, |batches| {
                    for (b, ms) in batches {
                        of_run.push((spill.put(&b)?, ms));
                    }
                    Ok(())
                })
                .with_context(|| format!("{name} in the archive"))?;
            }
            at.push((of.line.len(), of_run));
        }
        for (line, name) in &tiered {
            let mut of_pack = vec![];
            each(&self.get(name).await?, |batches| {
                for (b, ms) in batches {
                    of_pack.push((spill.put(&b)?, ms));
                }
                Ok(())
            })
            .with_context(|| format!("{name} in the archive"))?;
            at.push((*line, of_pack));
        }
        let all = spill.map()?;
        let batches = (at.into_iter())
            .map(|(line, run)| {
                let run = run.into_iter().map(|(at, ms)| (all.slice(at), ms));
                (line, run.collect())
            })
            .collect();
        let mut state = newest.context("the archive is empty")?.1;
        state.from = ofs.iter().map(|r| r.first).min().unwrap_or_default();
        state
            .tenants
            .retain(|c| c.tenant().is_some_and(|t| !deleted.contains(t)));
        revoke(&mut state.tenants, &revoked);
        state.deleted = deleted.into_iter().collect();
        Ok((state, merged(batches)?))
    }
}

/// The keys that a tenant's one command says are revoked, each with the tenant.
fn revocations(tenant: &Command) -> Vec<(String, String)> {
    let revoked = |c: &Command| match c {
        Command::RevokeKey { tenant, key } => Some((tenant.clone(), key.clone())),
        _ => None,
    };
    own(tenant).iter().filter_map(revoked).collect()
}

/// Has each tenant's command revoke those of `revoked` that it leaves live.
fn revoke(tenants: &mut [Command], revoked: &BTreeSet<(String, String)>) {
    for t in tenants {
        let mut due = vec![];
        for c in live(t) {
            if let Command::IssueKey { tenant, key, .. } = c {
                let (tenant, key) = (tenant.clone(), key.clone());
                if revoked.contains(&(tenant.clone(), key.clone())) {
                    due.push(Command::RevokeKey { tenant, key });
                }
            }
        }
        if let Command::Restore { commands } = t {
            commands.extend(due);
        }
    }
}

/// What the engine calls on the leader with what is not stored yet.
pub fn archive(cfg: &ObjectStoreConfig) -> Result<Archive> {
    let none = "this build does not have what the config asks for: object_store";
    ensure!(cfg.destinations.is_empty(), "{none}.destinations");
    ensure!(cfg.takeover_ms.is_none(), "{none}.takeover_ms");
    let (store, rt) = Store::open(cfg)?;
    Ok(Arc::new(move |sealed| rt.block_on(store.upload(sealed))))
}

/// The bytes `off..off + len` of a tiered stream's pack (a chunk, `table::Chunk`): what a cold read is
/// served from (`read::Cold`). None: the pack is gone (a sweep took it, once nothing named it).
pub type Packs = Arc<dyn Fn(&str, u64, u64) -> Result<Option<Bytes>> + Send + Sync>;

/// `Packs` of the bucket `cfg` names, for every node: whichever of them is read.
pub fn packs_of(cfg: &ObjectStoreConfig) -> Result<Packs> {
    let (store, _) = Store::open(cfg)?;
    // (read on any of the node's jobs' threads at once)
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    Ok(Arc::new(move |name: &str, off: u64, len: u64| {
        let path = store.at(name);
        let got = rt.block_on(store.call("GET", store.store().get_range(&path, off..off + len)));
        match got {
            Ok(b) => Ok(Some(b)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(anyhow::Error::from(e).context(format!("{name} in the archive"))),
        }
    }))
}

/// All that a bucket holds of a cell: what the newest run's state says, and every batch, each once.
// (the batches are in a `Spill`)
pub fn read(cfg: &ObjectStoreConfig) -> Result<(State, Vec<(Bytes, u64)>)> {
    let (store, rt) = Store::open(cfg)?;
    rt.block_on(store.read())
}

/// What a restore is to write: the state, the batches, and the tenants left out.
pub type Restorable = (State, Vec<(Bytes, u64)>, Vec<String>);

/// What of `read`'s answer a restore is to write, and the tenants it leaves out: those of `leave`,
/// those that had left the lost cell or were half copied to it, and their streams; and no batch of a
/// stream that has no row, which was deleted. One that was on its way out may be served by another
/// cell by now: it is to be in `leave` or `keep`. The marks stay as they are.
pub fn restorable(
    mut state: State,
    mut batches: Vec<(Bytes, u64)>,
    leave: &[String],
    keep: &[String],
) -> Result<Restorable> {
    let (mut left, mut unsaid) = (BTreeSet::new(), vec![]);
    left.extend(leave.iter().cloned());
    // (the tenant with no name is a restore of this cell's own, and no tenant)
    for (t, m) in state.marks.iter().filter(|m| !m.0.is_empty()) {
        match m.phase {
            mv::Phase::Gone | mv::Phase::Import { .. } => _ = left.insert(t.clone()),
            mv::Phase::Fenced { .. } | mv::Phase::Closed { .. }
                if !leave.contains(t) && !keep.contains(t) =>
            {
                unsaid.push(t.clone())
            }
            _ => {}
        }
    }
    ensure!(
        unsaid.is_empty(),
        "these tenants were on their way out of the lost cell: say `--leave` or `--keep` of each: {}",
        unsaid.join(", ")
    );
    // (a tenant that was never moved has no mark: its streams are under its name)
    let gone: Vec<String> = (left.iter())
        .flat_map(|t| match state.marks.get(t) {
            Some(m) => m.prefixes.clone(),
            None => vec![format!("{t}/"), format!("_route/{t}/")],
        })
        .collect();
    let here = |stream: &str| !gone.iter().any(|p| stream.starts_with(p.as_str()));
    state.page.rows.retain(|r| here(&r.name));
    state.page.positions.retain(|x| here(&x.0.1));
    state
        .tenants
        .retain(|c| c.tenant().is_some_and(|t| !left.contains(t)));
    let rows: BTreeSet<&str> = state.page.rows.iter().map(|r| r.name.as_str()).collect();
    let mut bad = None;
    batches.retain(|(b, _)| match Batch::parse(b.clone()) {
        Ok(b) => rows.contains(&*b.id.log.stream),
        Err(e) => {
            bad = Some(e);
            false
        }
    });
    match bad {
        Some(e) => Err(e),
        None => Ok((state, batches, left.into_iter().collect())),
    }
}

/// Whose an object is: of the entries `first..=last` of a cell of this `line` (a cell formed again
/// may have other entries under the same numbers), stored by `node` in its `run`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Of {
    /// `cell.json`'s: one number more each time the cell was made again from one disk.
    pub line: Vec<u64>,
    pub first: u64,
    pub last: u64,
    pub node: u32,
    pub run: u64,
}

impl Of {
    /// The name of its object of `what` (a pack's scope, or `state`). No two runs share one.
    pub fn name(&self, what: &str) -> String {
        let Of {
            line,
            first,
            last,
            node,
            run,
        } = self;
        let line: String = line.iter().map(|x| format!("_{x:016x}")).collect();
        format!("run{line}/{first:020}-{last:020}-{node}-{run:016x}.{what}")
    }

    /// What an object named `name` is of, and what it holds; none for a name that is no object's.
    pub fn read(name: &str) -> Option<(Of, &str)> {
        let (line, name) = name.split_once('/')?;
        let (of, what) = name.split_once('.')?;
        let mut of = of.split('-');
        let of = Some(Of {
            line: (line.strip_prefix("run")?.split('_').skip(1))
                .map(|x| u64::from_str_radix(x, 16).ok())
                .collect::<Option<_>>()?,
            first: of.next()?.parse().ok()?,
            last: of.next()?.parse().ok()?,
            node: of.next()?.parse().ok()?,
            run: u64::from_str_radix(of.next()?, 16).ok()?,
        })
        .filter(|x| x.first <= x.last && of.next().is_none())?;
        Some((of, what))
    }
}

/// Whether an object of a run's that holds `what` is a tiered stream's pack (`{scope}.t{n}`; a pack
/// that its run's state names is `{scope}.{n}`).
fn is_tiered(what: &str) -> bool {
    what.rsplit_once('.')
        .is_some_and(|(_, n)| n.starts_with('t'))
}

/// The first entry that no run of `runs` has, between the first and the last that they have: what a
/// restore must not step over.
pub fn gap(runs: &[Of]) -> Option<u64> {
    let mut spans: Vec<_> = runs.iter().map(|r| (r.first, r.last)).collect();
    spans.sort_unstable();
    let mut to = spans.first()?.0;
    for (first, last) in spans {
        if first > to {
            return Some(to);
        }
        to = to.max(last.saturating_add(1));
    }
    None
}

/// The batches of all runs, each once: of two under one id, the later line's, and of one line the
/// later run's: it waited at a gap in the first, and is as old as when it showed (`runs` is of each
/// run's line, how often the cell was made again, and its batches; those of a line in their order).
pub fn merged(mut runs: Vec<(usize, Vec<(Bytes, u64)>)>) -> Result<Vec<(Bytes, u64)>> {
    runs.sort_by_key(|r| r.0);
    let mut all = BTreeMap::new();
    for (b, ms) in runs.into_iter().flat_map(|r| r.1) {
        let id = Batch::parse(b.clone())?.id;
        all.insert((id.log, id.first_seq), (b, ms));
    }
    Ok(all.into_values().collect())
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::mv::Phase;

    /// Why: taken and not served, a tenant's destination would have its data put in the one
    /// bucket, where its operator said it is not to be.
    #[test]
    fn an_object_store_s_settings_of_the_mesh_are_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let at = |d: &str| format!("file://{}", dir.path().join(d).display());
        let eu = serde_json::json!({ "url": at("eu") });
        for (name, value) in [
            ("destinations", serde_json::json!({ "eu": eu })),
            ("takeover_ms", 30_000.into()),
        ] {
            let mut cfg = serde_json::json!({ "url": at("store") });
            cfg[name] = value;
            let e = archive(&serde_json::from_value(cfg).unwrap()).err();
            let e = format!("{:#}", e.expect("refused"));
            assert!(e.contains(&format!("object_store.{name}")), "{e}");
        }
    }

    /// Why: what cannot be opened is named in an error, which goes to the node's log and to who reads that.
    #[test]
    fn a_credential_in_a_store_s_url_is_refused_and_not_said() {
        for url in [
            "s3://key:s3cret@bucket/a",
            "s3://s3cret@bucket",
            "s3://key:s3/cret@bucket/a",
            "https://host/bucket?sig=s3cret",
        ] {
            let cfg = serde_json::json!({ "url": url });
            let e = Store::open(&serde_json::from_value(cfg).unwrap())
                .err()
                .unwrap();
            let e = format!("{e:#}");
            assert!(
                e.contains("object_store.options") && !e.contains("cret@") && !e.contains("s3cret"),
                "{e}"
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}/a@b", dir.path().display());
        let cfg = serde_json::json!({ "url": url });
        assert!(Store::open(&serde_json::from_value(cfg).unwrap()).is_ok());
    }
    use proptest::prelude::*;

    /// Batches of a few writer logs, some of them with a gap before them.
    fn batches() -> impl Strategy<Value = Vec<(Bytes, u64)>> {
        let one = (0..3usize, 0..2usize, 1..3usize, any::<bool>(), any::<u64>());
        prop::collection::vec(one, 1..20).prop_map(|all| {
            let mut next = BTreeMap::new();
            (all.into_iter())
                .map(|(stream, writer, events, gap, ms)| {
                    let log = LogId {
                        stream: ["a/x", "a/y", "plain"][stream].into(),
                        writer: ["w", "v"][writer].into(),
                        epoch: 1,
                    };
                    let at = next.entry(log.clone()).or_insert(0u64);
                    *at += gap as u64;
                    let e: Vec<_> = (*at..*at + events as u64).map(|i| (i, &b"e"[..])).collect();
                    let b = Batch::encode(&log, *at, &e).unwrap();
                    *at += events as u64;
                    (b, ms)
                })
                .collect()
        })
    }

    proptest! {
        /// Why: a restore must not bring back what the lost cell had let go of. A tenant that left
        /// it is another cell's now, and a stream with no row was deleted.
        #[test]
        fn a_restore_takes_no_deleted_stream_and_no_tenant_that_left(
            all in batches(),
            rows in prop::collection::vec(any::<bool>(), 3),
            left in any::<bool>(),
        ) {
            let names = ["a/x", "a/y", "plain"];
            let row = |name: &str| Row {
                forgot: false,
                whole: false,
                tier: false,
                name: name.into(), floor: 0, newest: (0, 0), logs: vec![], own: None,
                aged: Default::default(),
            };
            let phase = if left { Phase::Gone } else { Phase::Serves { born: 1 } };
            let mark = Mark { prefixes: vec!["a/".into()], token: 2, phase };
            let at = |name: &str| ((String::from("g"), name.to_string()), Default::default());
            let state = State {
                marks: [("t".to_string(), mark)].into(),
                page: Page {
                    rows: (names.iter().zip(&rows)).filter(|x| *x.1).map(|x| row(x.0)).collect(),
                    positions: names.map(at).into(),
                    ..Page::default()
                },
                packs: vec![],
                from: 0,
                deleted: vec![],
                tenants: vec![],
                suspended: vec![],
            };
            let has = |name: &str| {
                !(left && name.starts_with("a/"))
                    && names.iter().zip(&rows).any(|x| *x.0 == name && *x.1)
            };
            let stream = |b: &Bytes| Batch::parse(b.clone()).unwrap().id.log.stream.to_string();
            let due: Vec<_> = all.iter().filter(|x| has(&stream(&x.0))).cloned().collect();
            let (got, batches, _) = restorable(state.clone(), all, &[], &[]).unwrap();
            prop_assert_eq!(batches, due);
            let rows: Vec<_> = got.page.rows.iter().map(|r| r.name.as_str()).collect();
            prop_assert_eq!(rows, names.iter().copied().filter(|n| has(n)).collect::<Vec<_>>());
            // (a group's position may be of a stream that nothing was written to yet)
            let read: Vec<_> = got.page.positions.iter().map(|x| x.0.1.as_str()).collect();
            let of = names.iter().copied().filter(|n| !(left && n.starts_with("a/")));
            prop_assert_eq!(read, of.collect::<Vec<_>>());
            // (the cell must still know that it left)
            prop_assert_eq!(got.marks, state.marks);
        }
    }

    /// Why: a cell whose own restore was given up keeps a mark of the tenant with no name, whose
    /// prefix is empty. Taken for a tenant that left, nothing of the cell would be restored.
    #[test]
    fn a_restore_that_was_given_up_leaves_nothing_out() {
        let mark = Mark {
            prefixes: vec![String::new()],
            token: 1,
            phase: Phase::Gone,
        };
        let row = Row {
            forgot: false,
            whole: false,
            tier: false,
            name: "a/x".into(),
            aged: Default::default(),
            floor: 0,
            newest: (0, 0),
            logs: vec![],
            own: None,
        };
        let state = State {
            marks: [(String::new(), mark)].into(),
            page: Page {
                rows: vec![row],
                ..Page::default()
            },
            ..State::default()
        };
        let (got, _, left) = restorable(state, vec![], &[], &[]).unwrap();
        assert_eq!((got.page.rows.len(), left.len()), (1, 0));
    }

    /// Why: a batch of the archive that does not read is not left out of a restore as one of a
    /// deleted stream would be: the cell would serve its stream without it. The restore stops.
    #[test]
    fn a_restore_with_a_batch_that_does_not_read_stops() {
        let log = LogId {
            stream: "a/x".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let good = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        let mut bad = good.to_vec();
        *bad.last_mut().unwrap() ^= 1;
        let batches = vec![(good, 1), (Bytes::from(bad), 2)];
        assert!(restorable(State::default(), batches, &[], &[]).is_err());
    }

    /// Why: the archive is older than the loss. A tenant that was on its way out may serve in its
    /// target by now, and in two cells if it were restored: an operator says which.
    #[test]
    fn a_tenant_that_was_on_its_way_out_is_restored_only_if_it_is_said() {
        let mark = |phase| Mark {
            prefixes: vec!["a/".into()],
            token: 2,
            phase,
        };
        let state = |phase| State {
            marks: [("a".to_string(), mark(phase))].into(),
            ..State::default()
        };
        let (a, none) = ([String::from("a")], []);
        for phase in [Phase::Fenced { born: 0 }, Phase::Closed { born: 0 }] {
            let refused = restorable(state(phase.clone()), vec![], &none, &none);
            assert!(format!("{:#}", refused.unwrap_err()).ends_with(": a"));
            let left = restorable(state(phase.clone()), vec![], &a, &none)
                .unwrap()
                .2;
            assert_eq!(left, a);
            let kept = restorable(state(phase), vec![], &none, &a).unwrap().2;
            assert!(kept.is_empty());
        }
        let half = Phase::Import {
            src: (1, 0),
            rows: String::new(),
            whole: false,
        };
        assert_eq!(restorable(state(half), vec![], &none, &a).unwrap().2, a);
    }

    /// Why: a mark says that a log is gone, and a cell's archive has none: a pack that has one is another's.
    #[test]
    fn a_pack_with_a_mark_is_refused() {
        let log = LogId {
            stream: "a/x".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let pack = encode_pack(&[(log, Item::Tomb)], false);
        let e = unpack(&pack.into()).unwrap_err().to_string();
        assert!(e.contains("a mark"), "{e}");
    }

    /// Why: a pack is read back and restored a chunk at a time, each of it in memory.
    #[test]
    fn a_chunk_ends_once_it_is_full() {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let big = vec![0; 5 << 20];
        let all: Vec<_> = (0..3)
            .map(|i| (Batch::encode(&log, i, &[(i, &big[..])]).unwrap(), 0))
            .collect();
        let pack = packs(&all).unwrap().remove("_").unwrap();
        let chunks = pack_index(&pack, pack.len() as u64).unwrap().len();
        assert_eq!(chunks, 2);
    }

    /// Why: a name that is not one of the cell's must not be taken for a run: a restore reads them.
    #[test]
    fn only_a_runs_own_names_are_read() {
        assert!(Of::read("run/1-2-0-0.state").is_some());
        for not in [
            "run/2-1-0-0.state",
            "run/1-2-0-0-0.state",
            "run/1-2-0.state",
        ] {
            assert!(Of::read(not).is_none(), "{not}");
        }
    }

    /// Why: a state that another build stored is whole. Taken for a torn upload, its run would be left
    /// out with nothing said, if one of this build's has the same entries.
    #[test]
    fn a_state_of_another_version_is_refused_by_name_and_not_as_torn() {
        let dir = tempfile::tempdir().unwrap();
        let cfg: ObjectStoreConfig = serde_json::from_value(
            serde_json::json!({"url": format!("file://{}", dir.path().display())}),
        )
        .unwrap();
        let (store, rt) = Store::open(&cfg).unwrap();
        let of = |run| Of {
            line: vec![],
            first: 1,
            last: 9,
            node: 0,
            run,
        };
        let state = State::default().encode();
        rt.block_on(store.put(&of(1).name("state"), state)).unwrap();
        assert!(read(&cfg).is_ok());
        let old = obj::seal(STATE, 1, b"{}");
        rt.block_on(store.put(&of(2).name("state"), old)).unwrap();
        let e = format!("{:#}", read(&cfg).unwrap_err());
        assert!(e.contains("version 1"), "{e}");
    }

    /// Why: a cell made again from a disk that was behind never saw what its old line did last. The
    /// newer line's state is the one that is taken, and an id that the old one names deleted must
    /// not be lost with it.
    #[test]
    fn an_id_deleted_on_any_line_stays_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let cfg: ObjectStoreConfig = serde_json::from_value(
            serde_json::json!({"url": format!("file://{}", dir.path().display())}),
        )
        .unwrap();
        let (store, rt) = Store::open(&cfg).unwrap();
        let made = |n: u64| Command::Restore {
            commands: vec![Command::CreateTenant {
                id: format!("t{n}"),
            }],
        };
        let put = |line: Vec<u64>, last, ids: &[&str]| {
            let of = Of {
                line,
                first: 1,
                last,
                node: 0,
                run: last,
            };
            let deleted = ids.iter().map(|i| i.to_string()).collect();
            let state = State {
                deleted,
                tenants: vec![made(last), made(0)],
                ..State::default()
            };
            rt.block_on(store.put(&of.name("state"), state.encode()))
                .unwrap();
        };
        put(vec![], 9, &["gone", "old", "t0"]);
        put(vec![1], 5, &["new", "old"]);
        let got = read(&cfg).unwrap().0;
        assert_eq!(got.deleted, ["gone", "new", "old", "t0"]);
        // (the tenants are those of the newest line, but for one that is deleted on another)
        assert_eq!(got.tenants, [made(5)]);
    }

    /// Why: and so is a key that was revoked on the old line, and is live on the disk that was behind: its
    /// holder was told that it opens nothing.
    #[test]
    fn a_key_revoked_on_any_line_stays_revoked() {
        let issue = |key: &str| Command::IssueKey {
            tenant: "a".into(),
            key: key.into(),
            digest: [1; 32],
            read: true,
            write: true,
            expires_ms: None,
        };
        let revoke = |key: &str| Command::RevokeKey {
            tenant: "a".into(),
            key: key.into(),
        };
        let old = Command::Restore {
            commands: vec![issue("k"), revoke("k"), issue("l")],
        };
        let mut new = [Command::Restore {
            commands: vec![issue("k"), issue("l"), issue("m"), revoke("m")],
        }];
        let revoked: BTreeSet<_> = [&old, &new[0]].into_iter().flat_map(revocations).collect();
        super::revoke(&mut new, &revoked);
        assert_eq!(live(&new[0]).collect::<Vec<_>>(), [&issue("l")]);
        assert_eq!(own(&new[0]).len(), 5);
    }

    /// Why: an operator whose restore is refused has to know which object of the bucket to get back.
    #[test]
    fn a_damaged_pack_is_named() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("run")).unwrap();
        let packs = vec!["run/1-5-0-1._.0".to_string()];
        let state = State {
            packs,
            ..State::default()
        };
        std::fs::write(dir.path().join("run/1-5-0-1.state"), state.encode()).unwrap();
        std::fs::write(dir.path().join("run/1-5-0-1._.0"), b"not a pack").unwrap();
        let url = format!("file://{}", dir.path().display());
        let cfg = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        let e = format!("{:#}", read(&cfg).unwrap_err());
        assert!(e.contains("run/1-5-0-1._.0"), "{e}");
    }

    /// Why: a torn upload leaves a state that does not read. Its run was never logged as stored,
    /// and a later one has its entries: that must not stop a restore. With no such run it does.
    #[test]
    fn a_torn_state_stops_no_restore_that_another_run_covers() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("run")).unwrap();
        let state = State::default().encode();
        let put = |name: &str, b: &[u8]| std::fs::write(dir.path().join(name), b).unwrap();
        let url = format!("file://{}", dir.path().display());
        let cfg: ObjectStoreConfig =
            serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        put("run/1-5-0-1.state", &state);
        put("run/1-3-0-2.state", &state[..state.len() / 2]);
        read(&cfg).unwrap();
        put("run/6-9-0-3.state", &state[..state.len() / 2]);
        assert!(read(&cfg).is_err());
        // (no two nodes end their segments alike: those that have its entries are more than one)
        put("run/6-7-1-4.state", &state);
        assert!(read(&cfg).is_err());
        put("run/8-12-1-5.state", &state);
        read(&cfg).unwrap();
        // (and what is of no run at all)
        for torn in ["1-3-0-2", "6-9-0-3"] {
            std::fs::remove_file(dir.path().join(format!("run/{torn}.state"))).unwrap();
        }
        put("run/14-15-1-6.state", &state);
        let e = read(&cfg).unwrap_err().to_string();
        assert!(e.contains("nothing of entry 13"), "{e}");
    }

    proptest! {
        /// Why: a restore is all that is left of a cell that lost its disks: every batch of a
        /// segment comes back, with when it was accepted, whatever gaps its logs have.
        #[test]
        fn a_runs_packs_give_back_its_batches(all in batches()) {
            let mut got = vec![];
            for (scope_of, pack) in packs(&all).unwrap() {
                let of = unpack(&pack.into()).unwrap();
                for (b, _) in &of {
                    let stream = Batch::parse(b.clone()).unwrap().id.log.stream;
                    prop_assert_eq!(scope(&stream), &scope_of);
                }
                got.extend(of);
            }
            let mut want = all;
            got.sort();
            want.sort();
            prop_assert_eq!(got, want);
        }

        /// Why: a damaged object is refused, and never gives a restore other data than it was put
        /// with.
        #[test]
        fn a_damaged_pack_gives_no_other_batch(
            all in batches(), at: prop::sample::Index, bit in 0..8u8,
        ) {
            for pack in packs(&all).unwrap().into_values() {
                let right = unpack(&pack.clone().into()).unwrap();
                let mut bad = pack;
                let at = at.index(bad.len());
                bad[at] ^= 1 << bit;
                if let Ok(got) = unpack(&bad.into()) {
                    // (when a batch was accepted is under no checksum of its own in a raw chunk)
                    let bytes = |v: &[(Bytes, u64)]| v.iter().map(|x| x.0.clone()).collect::<Vec<_>>();
                    prop_assert_eq!(bytes(&got), bytes(&right));
                }
            }
        }

        /// Why: a restore that stepped over an entry would give a cell that looks whole and has
        /// lost what was deleted or written there.
        #[test]
        fn a_gap_is_the_first_entry_that_no_run_has(
            spans in prop::collection::vec((1..30u64, 0..8u64), 0..10),
        ) {
            let runs: Vec<_> = (spans.iter())
                .map(|&(first, n)| Of { line: vec![], first, last: first + n, node: 0, run: 0 })
                .collect();
            let has = |i: u64| runs.iter().any(|r| r.first <= i && i <= r.last);
            let ends = runs.iter().map(|r| r.first).min().zip(runs.iter().map(|r| r.last).max());
            prop_assert_eq!(gap(&runs), ends.and_then(|(a, b)| (a..=b).find(|&i| !has(i))));
        }

        /// Why: what an archive's object is named is what a restore goes by, and two runs that
        /// shared a name would have one written over.
        #[test]
        fn an_objects_name_reads_back(
            line in prop::collection::vec(any::<u64>(), 0..3), first: u64, more in 0..1000u64, node: u32, run: u64, what in "[a-z_0-9]{1,12}",
        ) {
            let last = first.saturating_add(more);
            let of = Of { line, first, last, node, run };
            let n = of.name(&what);
            prop_assert_eq!(Of::read(&n), Some((of, &*what)));
        }

        /// Why: two nodes store the same entries, and a restore takes each batch once; of a cell
        /// that was formed again, what it wrote under an id is what counts.
        #[test]
        fn runs_that_lie_over_each_other_give_each_batch_once(all in batches(), cut: prop::sample::Index) {
            let cut = cut.index(all.len());
            let got = merged(vec![(0, all.clone()), (0, all[cut..].to_vec())]).unwrap();
            prop_assert_eq!(got.len(), all.len());
            let other: Vec<_> = all.iter().map(|(b, ms)| (b.clone(), ms ^ 1)).collect();
            let mut want = other.clone();
            want.sort();
            // (one that waited in the first of two runs is of when it showed)
            for line in [0, 1] {
                let mut got = merged(vec![(0, all.clone()), (line, other.clone())]).unwrap();
                got.sort();
                prop_assert_eq!(&got, &want);
            }
        }

        /// Why: an archive's state is read back by a later build: all of it, or none.
        #[test]
        fn a_state_reads_back_and_a_damaged_one_is_refused(
            after in "[a-z]{0,5}", at: prop::sample::Index, bit in 0..8u8,
        ) {
            let page = Page { after: after.clone(), ..Page::default() };
            let tenants = vec![Command::CreateTenant { id: after.clone() }];
            let s = State { page, tenants, deleted: vec![after.clone()], packs: vec![after], ..State::default() };
            let b = s.encode();
            prop_assert_eq!(State::decode(&b).unwrap(), s);
            let mut bad = b;
            let at = at.index(bad.len());
            bad[at] ^= 1 << bit;
            prop_assert!(State::decode(&bad).is_err());
        }
    }
}
