//! A Community node's object store (features/object_store.feature): the node puts its streams'
//! batches in packs as it takes them, as an operator configures it, and the steps read the
//! store's files as a restore would (`chunks_in`).

use crate::archive::{series, up};
use crate::*;
use leader0_node::archive::{Entry, decode_chunk, pack_index};
use std::collections::BTreeMap;

/// The store's directory: a cluster's archive (archive.rs), or a node's own.
pub fn store(w: &Mesh) -> PathBuf {
    let archive = archive_dir(w);
    match archive.exists() {
        true => archive,
        false => w.root().join("object-store"),
    }
}

#[given(
    regex = r"^node (\d+) puts its streams in an object store( on the S3 stand-in)? every second$"
)]
pub async fn object_store(w: &mut Mesh, i: usize, s3: String) {
    std::fs::create_dir_all(store(w)).unwrap();
    // as an operator writes it (a compacted pack goes a second after its rewrite)
    let mut o = serde_json::json!({
        "url": format!("file://{}", store(w).display()),
        "interval_ms": 1000, "timeout_ms": 2000, "compact_grace_ms": 1000,
    });
    if !s3.is_empty() {
        o = crate::tiered::s3_store(w, &store(w), o).await;
    }
    w.kill(i);
    let p = w.root().join(format!("node-{i}.json"));
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    v["object_store"] = o;
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    w.start(i);
    w.wait_ready(i).await;
}

#[then(
    regex = r"^within (\d+) seconds node (\d+)'s metrics say the object store holds all it is to hold$"
)]
pub async fn caught_up(w: &mut Mesh, secs: u64, i: usize) {
    // (nothing waits, and the node has looked at all it holds since it started: until then
    // what it took before a restart is behind by as long as it has been up)
    let began = Instant::now();
    loop {
        let lag = archive::series(w, i, "leader0_archive_lag_seconds").await["default"];
        let sweeps = archive::series(w, i, "leader0_archive_sweeps_total").await["default"];
        if lag == 0.0 && sweeps > 0.0 {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "{lag} s behind, {sweeps} looks\n{}",
            w.node_log(i)
                .lines()
                .filter(|l| l.contains("object store"))
                .take(8)
                .collect::<Vec<_>>()
                .join("\n")
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Every pack's index under the store, with its path.
pub fn indexes(w: &Mesh) -> Vec<(PathBuf, Vec<(LogId, Entry)>)> {
    let (mut out, mut dirs) = (vec![], vec![store(w)]);
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            if e.file_type().unwrap().is_dir() {
                dirs.push(e.path());
            } else if let Ok(index) = std::fs::read(e.path())
                .map_err(anyhow::Error::from)
                .and_then(|b| pack_index(&b, b.len() as u64))
            {
                out.push((e.path(), index));
            }
        }
    }
    out
}

#[then(
    regex = r"^the object store's packs hold every acknowledged batch byte for byte, each once$"
)]
pub async fn every_batch(w: &mut Mesh) {
    let live = chunks_in(&store(w));
    for ws in &w.writers {
        // (a deleted stream's are in no live chunk)
        if w.floors.get(&ws.stream).is_some_and(|&f| ws.epoch < f) {
            continue;
        }
        let log = LogId {
            stream: ws.stream.clone(),
            writer: ws.name.clone(),
            epoch: ws.epoch,
        };
        let acked = w.fetch(0, ws, &(0..ws.acked).collect::<Vec<_>>()).await;
        let mut held = vec![];
        for c in live.get(&log).map(Vec::as_slice).unwrap_or_default() {
            let b = std::fs::read(&c.pack).unwrap();
            let chunk = &b[c.off as usize..(c.off + c.len) as usize];
            let chunk = decode_chunk(chunk, &log, c.from, c.to).unwrap();
            held.extend(chunk.batches);
        }
        let seqs: Vec<u64> = (held
            .iter()
            .map(|b| Batch::parse(b.clone()).unwrap().id.first_seq))
        .collect();
        assert_eq!(
            seqs,
            (0..ws.acked).collect::<Vec<_>>(),
            "{log:?}: each once"
        );
        for (b, a) in held.iter().zip(&acked) {
            assert_eq!(b, &a.bytes, "{log:?}");
        }
    }
}

#[then(
    regex = r#"^within (\d+) seconds the object store's packs hold no chunk of stream "([\w/-]+)"(, and a mark of its delete)?$"#
)]
pub async fn rid_of(w: &mut Mesh, secs: u64, stream: String, mark: String) {
    let began = Instant::now();
    loop {
        let all: Vec<(LogId, Entry)> = indexes(w).into_iter().flat_map(|i| i.1).collect();
        let of = |e: &&(LogId, Entry)| e.0.stream == stream;
        let chunks = all
            .iter()
            .filter(of)
            .filter(|e| matches!(e.1, Entry::Chunk { .. }));
        let tomb = all.iter().filter(of).any(|e| e.1 == Entry::Tomb);
        let left = chunks.count();
        if left == 0 && (tomb || mark.is_empty()) {
            return;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "{left} chunks of {stream:?} left; a tomb: {tomb}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(
    regex = r#"^within (\d+) seconds the object store's packs hold a mark of where stream "([\w/-]+)" begins, and no chunk below it$"#
)]
pub async fn floored(w: &mut Mesh, secs: u64, stream: String) {
    let began = Instant::now();
    loop {
        let all: Vec<(LogId, Entry)> = indexes(w).into_iter().flat_map(|i| i.1).collect();
        let of = |e: &&(LogId, Entry)| e.0.stream == stream;
        let floor = (all.iter().filter(of))
            .filter_map(|e| match e.1 {
                Entry::Floor(f) => Some(f),
                _ => None,
            })
            .max()
            .unwrap_or(0);
        let below = (all.iter().filter(of))
            .filter(|e| matches!(e.1, Entry::Chunk { to, .. } if to <= floor))
            .count();
        if floor > 0 && below == 0 {
            return;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "{stream:?}: a floor at {floor}, {below} chunks below it"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(regex = r#"^the operator backing up node (\d+) to "([\w.-]+)" is told "([^"]+)"$"#)]
pub async fn backup_told(w: &mut Mesh, i: usize, file: String, msg: String) {
    let to = w.root().join(file);
    let (ok, said) = community_op(w, i, &["backup", "--to", to.to_str().unwrap()]);
    assert!(ok && said.contains(&msg), "{said}");
}

/// Node `i`'s config as the operator edits it, the node stopped meanwhile.
pub fn edit_config(w: &Mesh, i: usize, f: impl FnOnce(&mut serde_json::Value)) {
    w.kill(i);
    let p = w.root().join(format!("node-{i}.json"));
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    f(&mut v);
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

#[given(
    regex = r#"^node (\d+) keeps (stream|sessions under) "([\w/*-]+)" (\d+) seconds( and tiers (?:it|them))?(?:, the store keeping it (\d+) seconds)?$"#
)]
#[allow(clippy::too_many_arguments)]
pub async fn tiers(
    w: &mut Mesh,
    i: usize,
    what: String,
    stream: String,
    secs: u64,
    tier: String,
    remote: String,
) {
    // as an operator writes it (and retention every second, not ten)
    edit_config(w, i, |v| {
        v["retention_interval_ms"] = 1000.into();
        v["streams"][&stream] = serde_json::json!({ "retention_ms": secs * 1000 });
        if !tier.is_empty() {
            v["streams"][&stream]["tier"] = true.into();
        }
        w.class_hook(&stream, &what, &mut v["streams"][&stream]);
        if let Ok(r) = remote.parse::<u64>() {
            v["streams"][&stream]["remote_retention_ms"] = (r * 1000).into();
        }
    });
    w.start(i);
    w.wait_ready(i).await;
}

#[when(
    regex = r#"^node (\d+)'s config (names the packs store of a release before, in place of its object store|names the archive of a release before, (in place of|beside) its object store|tiers stream "([\w/-]+)" with no object store)$"#
)]
pub async fn bad_config(w: &mut Mesh, i: usize, _what: String, archive: String, stream: String) {
    // as a config written for the PCPK packs store was (`packs`, and a class that says `pack`),
    // or for the archive the release before had, merged into object_store (U5): the same store,
    // as it was written then (no compact_grace_ms, and the `pack` it took)
    let packs =
        serde_json::json!({ "url": format!("file://{}", w.root().join("packs").display()) });
    edit_config(w, i, |v| {
        let o = v.as_object_mut().unwrap();
        o.remove("object_store");
        o.remove("packs");
        o.remove("archive");
        v["streams"].as_object_mut().map(|c| c.remove("logs/*"));
        if !archive.is_empty() {
            let url = format!("file://{}", store(w).display());
            v["archive"] = serde_json::json!({ "url": url, "interval_ms": 1000, "pack": true });
            if archive == "beside" {
                v["object_store"] = serde_json::json!({ "url": url });
            }
            return;
        }
        match stream.is_empty() {
            true => {
                v["packs"] = packs;
                v["streams"]["logs/*"] = serde_json::json!({ "retention_ms": 2000, "pack": true });
            }
            false => {
                v["streams"][&stream] = serde_json::json!({ "retention_ms": 2000, "tier": true });
            }
        }
    });
}

#[when(
    regex = r#"^node (\d+)'s config keeps stream "([\w/-]+)" in the object store for a time, and does not tier it$"#
)]
pub async fn kept_untiered(w: &mut Mesh, i: usize, stream: String) {
    edit_config(w, i, |v| {
        v["streams"][&stream] =
            serde_json::json!({ "retention_ms": 2000, "remote_retention_ms": 6000 });
    });
}

/// Where the store's directory is while it is unreachable.
pub fn away(w: &Mesh) -> PathBuf {
    w.root().join("object-store.away")
}

#[when(regex = r"^the object store is unreachable$")]
pub async fn store_away(w: &mut Mesh) {
    // a file where the store's directory was (every call fails, as root too); what it holds
    // kept aside for when it is back
    std::fs::rename(store(w), away(w)).unwrap();
    std::fs::write(store(w), b"not a directory").unwrap();
}

#[when(regex = r"^the object store is back$")]
pub async fn store_back(w: &mut Mesh) {
    std::fs::remove_file(store(w)).unwrap();
    std::fs::rename(away(w), store(w)).unwrap();
}

/// How many of the first `n` batches of `stream` node `i` holds on its disk, by identity (as a
/// repairing peer asks for them).
pub async fn on_disk(w: &Mesh, i: usize, stream: &str, n: u64) -> usize {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    w.fetch(i, ws, &(0..n).collect::<Vec<_>>()).await.len()
}

#[then(
    regex = r#"^within (\d+) seconds node (\d+) holds none of the first (\d+) batches of stream "([\w/-]+)" on its disk$"#
)]
pub async fn trimmed(w: &mut Mesh, secs: u64, i: usize, n: u64, stream: String) {
    let began = Instant::now();
    loop {
        let held = on_disk(w, i, &stream, n).await;
        if held == 0 {
            return;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "{held} of them on disk"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(
    regex = r#"^node (\d+) still holds the first (\d+) batches of stream "([\w/-]+)" on its disk$"#
)]
pub async fn still_held(w: &mut Mesh, i: usize, n: u64, stream: String) {
    assert_eq!(on_disk(w, i, &stream, n).await, n as usize);
}

#[then(
    regex = r#"^within (\d+) seconds a cursor from the start reads stream "([\w/-]+)" from node (\d+) beginning past its first batch, every batch from there on$"#
)]
pub async fn begins_later(w: &mut Mesh, secs: u64, stream: String, i: usize) {
    let acked = w.writers.iter().find(|x| x.stream == stream).unwrap().acked;
    let began = Instant::now();
    loop {
        // (each checked byte for byte, in order: `cursor_seqs`)
        let seqs = crate::cursor_seqs(w, i, &stream).await;
        let first = seqs.first().copied().unwrap_or(0);
        if first > 0 {
            assert_eq!(seqs, (first..acked).collect::<Vec<_>>(), "node {i}");
            return;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "it begins at {first}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[when(regex = r"^the S3 stand-in (tears|loses the answer to) the next PUT of a pack$")]
pub async fn s3_fault(w: &mut Mesh, how: String) {
    // (the stand-in's knob, taken by the next PUT of a pack: `s3-server/src/main.rs`)
    let knob = match &*how {
        "tears" => "tear-next-pack-put",
        _ => "lose-next-pack-put",
    };
    let at = store(w).join(knob);
    std::fs::write(&at, b"").unwrap();
    let began = Instant::now();
    while at.exists() {
        assert!(
            began.elapsed() < Duration::from_secs(30),
            "no PUT of a pack"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[given(regex = r"^node (\d+) puts a stream with (\d+) KiB in a pass's pack in a pack of its own$")]
pub async fn splits(w: &mut Mesh, i: usize, kib: u64) {
    edit_config(w, i, |v| {
        v["object_store"]["split_stream_bytes"] = (kib << 10).into()
    });
    w.start(i);
    w.wait_ready(i).await;
}

#[given(regex = r"^node (\d+)'s uploads keep to (\d+) KiB a second$")]
pub async fn upload_limit(w: &mut Mesh, i: usize, kib: u64) {
    edit_config(w, i, |v| {
        v["object_store"]["upload_bytes_per_sec"] = (kib << 10).into();
        v["object_store"]["upload_burst_bytes"] = (kib << 10).into();
    });
    w.start(i);
    w.wait_ready(i).await;
}

#[then(
    regex = r#"^the object store holds stream "([\w/-]+)" in packs of its own, and the other streams' in packs they share$"#
)]
pub async fn split_packs(w: &mut Mesh, stream: String) {
    let (mut own, mut shared) = (0, vec![]);
    for (path, index) in indexes(w) {
        let split = leader0_node::archive::pack_split(&std::fs::read(&path).unwrap());
        // (a mark carries no bytes: one of the stream's may be in a shared pack)
        let chunk = |e: &&(LogId, Entry)| matches!(e.1, Entry::Chunk { .. });
        let of = index
            .iter()
            .filter(chunk)
            .filter(|e| e.0.stream == stream)
            .count();
        let chunks = index.iter().filter(chunk).count();
        match of {
            0 if chunks > 0 => {
                assert!(!split, "{path:?}: another stream's pack is split");
                shared.push(path);
            }
            0 => {}
            _ => {
                let all = index.iter().all(|e| e.0.stream == stream);
                assert!(split && all, "{path:?}: {stream:?} shares it: {index:?}");
                own += 1;
            }
        }
    }
    assert!(
        own > 0 && !shared.is_empty(),
        "{own} of its own, {shared:?} shared"
    );
    w.packs_seen = shared;
}

#[then(regex = r"^the packs the other streams share are as they were$")]
pub async fn shared_kept(w: &mut Mesh) {
    for p in &w.packs_seen {
        assert!(p.exists(), "{p:?} was put again or removed");
    }
}

#[then(regex = r"^node (\d+)'s metrics say its uploads waited for their rate$")]
pub async fn uploads_waited(w: &mut Mesh, i: usize) {
    let waited = crate::archive::gauge(w, i, "leader0_upload_waited_seconds_total").await;
    assert!(waited > 0.0, "{waited} s");
}

/// A cluster's archive directory, where a node's own store is beside it. The nodes share it,
/// which operators are told not to do (docs/ARCHITECTURE.md): the scenarios run on one host
/// and fail no disk, which is what that is unsafe for.
pub fn archive_dir(w: &Mesh) -> PathBuf {
    w.root().join("archive")
}

/// A live chunk in the archive: its pack, and its range and place in it.
pub struct Packed {
    pub pack: PathBuf,
    pub from: u64,
    pub to: u64,
    pub off: u64,
    pub len: u64,
}

/// The live chunks of each writer log under a destination's directory (or a scope of it), in
/// order, by the packs' indexes and marks as a restore judges them (`Stored::dead`).
pub fn chunks_in(dir: &Path) -> BTreeMap<LogId, Vec<Packed>> {
    use leader0_node::archive::{Held, Stored};
    let (mut packs, mut dirs) = (vec![], vec![dir.to_path_buf()]);
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            match e.file_type().unwrap().is_dir() {
                true => dirs.push(e.path()),
                false => packs.push(e.path()),
            }
        }
    }
    // (a pack's staging file, `<name>#<n>`, is no object: the store's listing leaves it out,
    // as a PUT cut short by a kill leaves it)
    packs.retain(|p| p.components().any(|c| c.as_os_str() == "pack"));
    packs.retain(|p| {
        !p.file_name()
            .is_some_and(|n| n.to_string_lossy().contains('#'))
    });
    packs.sort();
    let mut view: BTreeMap<LogId, (Stored, Vec<Packed>)> = BTreeMap::new();
    for (at, pack) in packs.iter().enumerate() {
        let b = std::fs::read(pack).unwrap_or_default();
        for (log, entry) in pack_index(&b, b.len() as u64).into_iter().flatten() {
            let (s, chunks) = view.entry(log).or_default();
            match entry {
                Entry::Chunk {
                    from,
                    to,
                    begin,
                    era,
                    off,
                    len,
                } => {
                    s.chunks.push(Held {
                        from,
                        to,
                        begin,
                        era,
                        at,
                    });
                    let pack = pack.clone();
                    chunks.push(Packed {
                        pack,
                        from,
                        to,
                        off,
                        len,
                    });
                }
                Entry::Floor(f) => s.floors.push((f, at)),
                Entry::Tomb => s.tombs.push(at),
            }
        }
    }
    let mut out = BTreeMap::new();
    for (log, (s, chunks)) in view {
        let mut live: Vec<Packed> = (s.chunks.iter().zip(chunks))
            .filter(|(h, _)| !s.dead(h))
            .map(|c| c.1)
            .collect();
        live.sort_by_key(|c| (c.from, c.to));
        if !live.is_empty() {
            out.insert(log, live);
        }
    }
    out
}

#[then(
    regex = r"^within (\d+) seconds every node's metrics say no delete is left to follow in the archive$"
)]
pub async fn deletes_followed(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let mut left = vec![];
        for i in up(w) {
            let late = series(w, i, "leader0_deleted_oldest_seconds").await;
            if late.get("archive").is_none_or(|v| *v > 0.0) {
                left.push((i, late));
            }
        }
        if left.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "still: {left:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
