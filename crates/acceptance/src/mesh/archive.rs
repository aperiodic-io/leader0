//! The off-site archive and a restore (features/archive.feature): one node of each stream
//! archives it to its tenant's destination as an operator configures them, and an empty
//! cluster is restored from the stores alone with the operator's commands.

pub use crate::archive::{gauge, reconfigure, series, start_all, up};
use crate::*;
use std::collections::{BTreeMap, BTreeSet};

pub fn store(w: &Mesh) -> PathBuf {
    w.root().join("archive")
}

#[given(
    regex = r#"^a (\d+)-node cluster with (\d+) MiB segments(?: and (\d+) MiB retention)?(?:, where stream "(\w+)" is (compacted))?(, where the nodes keep the control plane)?, archived every second to (a directory|the S3 stand-in)(?: and to the destinations "(\w+)" and "(\w+)")?$"#
)]
#[allow(clippy::too_many_arguments)]
pub async fn archived_cluster(
    w: &mut Mesh,
    n: usize,
    seg_mb: u64,
    retention_mb: String,
    stream: String,
    compacted: String,
    control: String,
    to: String,
    one: String,
    two: String,
) {
    let none = String::new;
    crate::cluster(
        w,
        n,
        seg_mb,
        retention_mb,
        stream,
        none(),
        none(),
        none(),
        compacted,
        control,
        none(),
        none(),
        none(),
        none(),
        none(),
    )
    .await;
    std::fs::create_dir_all(store(w)).unwrap();
    // as an operator writes it (a node is taken for gone after 6 s without a heartbeat, and a
    // pack compaction put again goes a second after its rewrite)
    let url = |dir: PathBuf| format!("file://{}", dir.display());
    let mut archive = serde_json::json!({
        "url": url(store(w)), "interval_ms": 1000, "timeout_ms": 2000,
        "compact_grace_ms": 1000,
    });
    if to == "the S3 stand-in" {
        archive = crate::tiered::s3_store(w, &store(w), archive).await;
    }
    for name in [one, two].iter().filter(|n| !n.is_empty()) {
        std::fs::create_dir_all(dest(w, name)).unwrap();
        archive["destinations"][name] = serde_json::json!({ "url": url(dest(w, name)) });
    }
    reconfigure(w, |v| v["object_store"] = archive.clone()).await;
    start_all(w).await;
}

/// The archive's objects of a writer log's own (an archive before packs wrote them), and its
/// packs, by a walk of its directory.
pub fn objects(w: &Mesh) -> (usize, usize) {
    fn walk(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            match e.path().is_dir() {
                true => walk(&e.path(), out),
                false => out.push(e.path()),
            }
        }
    }
    let mut all = vec![];
    walk(&store(w), &mut all);
    let under = |part: &str| {
        let of = |p: &&PathBuf| p.components().any(|c| c.as_os_str() == part);
        all.iter().filter(of).count()
    };
    (under("log"), under("pack"))
}

/// A named destination's directory.
pub fn dest(w: &Mesh, name: &str) -> PathBuf {
    match name {
        "default" => store(w),
        name => w.root().join(format!("archive-{name}")),
    }
}

#[when(regex = r#"^(?:the archive's store|destination "(\w+)") is unreachable$"#)]
pub async fn store_away(w: &mut Mesh, name: String) {
    // a file where the store's directory was: every call fails (as root too)
    let dir = dest(w, if name.is_empty() { "default" } else { &name });
    std::fs::rename(&dir, dir.with_extension("away")).unwrap();
    std::fs::write(&dir, b"not a directory").unwrap();
}

#[when(regex = r#"^(?:the archive's store|destination "(\w+)") is back$"#)]
pub async fn store_back(w: &mut Mesh, name: String) {
    let dir = dest(w, if name.is_empty() { "default" } else { &name });
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(dir.with_extension("away"), &dir).unwrap();
}

#[then(
    regex = r#"^within (\d+) seconds every node's metrics say (?:the archive|destination "(\w+)") holds all it is to archive$"#
)]
pub async fn caught_up(w: &mut Mesh, secs: u64, name: String) {
    // (a node archives the streams it is the first of the list for: none is behind with
    // its own, and between them they have put chunks. A batch acknowledged on the others
    // and not yet on the stream's archiver is in no node's lag: it is in the others'
    // under-replicated count until repair brings it, and then in the archiver's lag. So
    // the operator reads both, that one first.)
    let began = Instant::now();
    loop {
        let (mut behind, mut chunks) = (vec![], 0.0);
        for i in up(w) {
            let under = gauge(w, i, "leader0_under_replicated_batches").await;
            if under > 0.0 {
                behind.push((i, f64::NAN));
            }
        }
        for i in up(w) {
            let lag = series(w, i, "leader0_archive_lag_seconds").await;
            let put = series(w, i, "leader0_archive_chunks_total").await;
            let of = |s: &BTreeMap<String, f64>| match name.is_empty() {
                true => s.values().copied().fold(0.0, f64::max),
                false => s[&name],
            };
            chunks += of(&put);
            if of(&lag) > 0.0 {
                behind.push((i, of(&lag)));
            }
            // (a cell's node counts the entries too, from the oldest it owes)
            let m = scrape(w, i).await;
            let owed = series_of(&m)
                .into_iter()
                .filter(|l| l.starts_with("leader0_archive_owed_entries"));
            if owed.into_iter().any(|l| !l.ends_with(" 0")) {
                behind.push((i, f64::NAN));
            }
        }
        if behind.is_empty() && chunks > 0.0 {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "behind (node, seconds): {behind:?}; {chunks} chunks\n{}\n{}",
            scrape(w, 0)
                .await
                .lines()
                .filter(|l| l.contains("archive"))
                .collect::<Vec<_>>()
                .join("\n"),
            w.node_log(0)
                .lines()
                .filter(|l| l.contains("archive"))
                .take(8)
                .collect::<Vec<_>>()
                .join("\n")
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!(
        "      (the archive caught up {:.1} s after the step before)",
        began.elapsed().as_secs_f64()
    );
}

#[then(
    regex = r#"^within (\d+) seconds every node's metrics count failed passes of (?:the archive|destination "(\w+)"), and how far it is behind$"#
)]
pub async fn behind(w: &mut Mesh, secs: u64, name: String) {
    let name = if name.is_empty() {
        "default".to_string()
    } else {
        name
    };
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in up(w) {
        loop {
            let failed = series(w, i, "leader0_archive_failures_total").await[&name];
            let lag = series(w, i, "leader0_archive_lag_seconds").await[&name];
            if failed > 0.0 && lag > 1.0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i}: {failed} failures, {lag} s behind"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// A cell's leader alone archives, so it alone has passes that fail.
#[then(
    regex = r"^within (\d+) seconds a node's metrics count failed passes of the archive, and every node's how far it is behind$"
)]
pub async fn leader_behind(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let (mut failed, mut lags) = (0.0, vec![]);
        for i in up(w) {
            failed += gauge(w, i, "leader0_archive_failures_total").await;
            lags.push(gauge(w, i, "leader0_archive_lag_seconds").await);
        }
        if failed > 0.0 && lags.iter().all(|l| *l > 1.0) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{failed} failures, {lags:?} s behind"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every node of the cell killed and its disk lost, and an empty cell started in its place, with a
/// bucket of its own. Returns the lost cell's node config, which names its bucket.
async fn lose_the_cell(w: &Mesh) -> PathBuf {
    let lost = w.root().join("lost.json");
    std::fs::copy(w.root().join("node-0.json"), &lost).unwrap();
    let next = w.root().join("archive-next");
    std::fs::create_dir_all(&next).unwrap();
    let url = format!("file://{}", next.display());
    reconfigure(w, |v| v["object_store"]["url"] = url.clone().into()).await;
    for i in 0..w.n {
        std::fs::remove_dir_all(w.root().join(format!("n{i}"))).unwrap();
    }
    start_all(w).await;
    lost
}

/// The operator's restore of the lost cell's bucket into the cluster that runs now.
fn restore_cell(w: &Mesh, lost: &Path) -> std::process::Output {
    let cluster = w.root().join("cluster.json");
    let more = ["--cluster", cluster.to_str().unwrap(), "--no-moves"];
    restore(lost, &more).output().unwrap()
}

#[then(regex = r"^an empty cell restored from the archive holds every acknowledged batch once$")]
pub async fn restored_cell(w: &mut Mesh) {
    let lost = lose_the_cell(w).await;
    let out = restore_cell(w, &lost);
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && said.contains("restored "),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    println!("      ({})", said.trim().lines().last().unwrap_or_default());
    for i in 0..w.n {
        for ws in &w.writers {
            let seqs: Vec<u64> = (0..ws.acked).collect();
            let got = w.fetch(i, ws, &seqs).await;
            assert_eq!(got.len() as u64, ws.acked, "node {i}: {:?}", ws.name);
            // (byte for byte: each batch's event is what its writer sent)
            for b in got {
                let e = b.events().next().unwrap();
                let want = crate::payload(&ws.name, b.id.first_seq, ws.size);
                assert_eq!(&e.payload[..], &want[..], "{} {}", ws.name, b.id.first_seq);
            }
            let s = w.status(i).await.unwrap();
            let log = s
                .logs
                .iter()
                .find(|f| f.log.writer == ws.name && f.log.stream == ws.stream);
            let log = log.expect("the writer's log");
            assert_eq!((log.contiguous, log.high), (ws.acked, ws.acked), "node {i}");
        }
    }
}

#[then(
    regex = r"^a restore of the archive into an empty cell is refused, naming the object it cannot read, and stores nothing$"
)]
pub async fn cell_restore_refused(w: &mut Mesh) {
    let lost = lose_the_cell(w).await;
    let out = restore_cell(w, &lost);
    let err = String::from_utf8_lossy(&out.stderr);
    // (a damaged object, or one that is gone)
    let named = err.contains("in the archive") || err.contains("the archive has no run");
    assert!(
        !out.status.success() && named && err.contains("run"),
        "{}{err}",
        String::from_utf8_lossy(&out.stdout)
    );
    for i in 0..w.n {
        assert!(w.status(i).await.unwrap().logs.is_empty(), "node {i}");
    }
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
/// order, by the packs' indexes and marks as a restore judges them (`Stored::dead`); of a cell's,
/// only a stored run's.
pub fn chunks_in(dir: &Path) -> BTreeMap<LogId, Vec<Packed>> {
    use leader0_export::archive::{Entry, Held, Stored, pack_index};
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
    // (a cell's are under `run*/`, beside their run's state)
    let cells = |p: &Path| {
        let run = p.parent().and_then(|d| d.file_name());
        run.is_some_and(|n| n.to_string_lossy().starts_with("run"))
            && p.extension().is_none_or(|x| x != "state")
    };
    // (`<first>-<last>-<node>-<run>.<scope>.<n>` is of the run whose state is `<...>.state`)
    let stored = |p: &Path| {
        let name = p.file_name().unwrap_or_default().to_string_lossy();
        let run = name.split('.').next().unwrap_or_default();
        p.with_file_name(format!("{run}.state")).exists()
    };
    packs.retain(|p| p.components().any(|c| c.as_os_str() == "pack") || cells(p));
    packs.retain(|p| {
        !p.file_name()
            .is_some_and(|n| n.to_string_lossy().contains('#'))
    });
    // (a cell's run puts its packs, then its state, and is stored once that is there: a restore
    // takes only the packs of a run whose state is (`bucket::Store::read`), and a run cut short
    // before it is stored again by the next leader)
    packs.retain(|p| !cells(p) || stored(p));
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
                    // (a cell's chunk says nothing of where its log begins)
                    let begin = if cells(pack) { 0 } else { begin };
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

/// Each acknowledged batch is in the archive, and nothing more, as a restore takes it: every run's
/// batches, each once (`bucket::merged`). Two runs may hold some of the same: a leader whose last
/// run's `Stored` is not applied 500 ticks on begins the next where that one began (`to_store`),
/// and one that led and does not know it no longer does begins further back (the `CellBucket`
/// model's two puts). Counted by chunk, CI saw 309 sequences for 300 batches with nothing lost or doubled to
/// a restore. The bytes are held to one copy.
#[then(
    regex = r"^the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node$"
)]
pub async fn once(w: &mut Mesh) {
    let ws = w.writers.last().unwrap();
    // (from a node that runs: one may have been killed)
    let batches = w
        .fetch(up(w)[0], ws, &(0..ws.acked).collect::<Vec<_>>())
        .await;
    let logical: u64 = batches.iter().map(|b| b.bytes.len() as u64).sum();
    let files: Vec<Packed> = chunks_in(&store(w)).into_values().flatten().collect();
    let stored: u64 = files.iter().map(|c| c.len).sum();
    let named: BTreeSet<u64> = files.iter().flat_map(|c| c.from..c.to).collect();
    println!(
        "      ({} batches of {logical} bytes on each of {} nodes; the archive: {} chunks of {stored} bytes, {:.3} of one copy)",
        ws.acked,
        w.n,
        files.len(),
        stored as f64 / logical as f64
    );
    let each: Vec<_> = (files.iter())
        .map(|c| format!("{}: {}..{}", c.pack.display(), c.from, c.to))
        .collect();
    let acked: BTreeSet<u64> = (0..ws.acked).collect();
    assert_eq!(
        named, acked,
        "every acknowledged sequence, no other: {each:#?}"
    );
    assert!(
        stored < logical + logical / 20,
        "{stored} bytes for {logical}"
    );
}

/// The one node that put the archive's chunks so far, by the nodes' metrics.
pub async fn archiver(w: &Mesh) -> usize {
    let mut put = vec![];
    for i in 0..w.n {
        put.push(gauge(w, i, "leader0_archive_chunks_total").await);
    }
    let archiver = (0..w.n).find(|i| put[*i] > 0.0).expect("a node put chunks");
    assert_eq!(put.iter().filter(|p| **p > 0.0).count(), 1, "{put:?}");
    archiver
}

#[when(regex = r"^the node that archives the writer's stream is killed$")]
pub async fn kill_archiver(w: &mut Mesh) {
    let archiver = archiver(w).await;
    w.kill(archiver);
    println!("      (node {archiver})");
}

/// The archiver killed (SIGKILL) as it archives the batches appended: the moment a
/// `file://` store holds a pack it did not hold before the appends, or one being put (its
/// staging file, `<name>#<n>`, beside where it goes), the node that its name says put it,
/// watched for while the writer appends and after. That is whichever node leads by then: the
/// lead may have moved since the chunks before were put. A staging file lasts as long as a
/// PUT; a pack that landed stays, so the watch never misses one, and the node is killed before
/// it has recorded or compacted it.
#[when(
    regex = r"^the writer appends (\d+) more batches, and the node that archives its stream is killed as it archives them$"
)]
pub async fn kill_archiver_mid_pass(w: &mut Mesh, n: u64) {
    let (procs, dir) = (w.procs.clone(), store(w));
    let packs = move |d: &Path| {
        let (mut dirs, mut out) = (vec![d.to_path_buf()], vec![]);
        while let Some(d) = dirs.pop() {
            for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
                match e.file_type().map(|t| t.is_dir()) {
                    Ok(true) => dirs.push(e.path()),
                    _ => out.push(e.file_name().to_string_lossy().to_string()),
                }
            }
        }
        out
    };
    // (`<first>-<last>-<node>-<run>.<what>`: `bucket::Of::name`)
    let putter = |name: &str| name.split('-').nth(2)?.parse::<usize>().ok();
    let before = packs(&dir);
    let watch = std::thread::spawn(move || {
        let began = Instant::now();
        // (no pause between looks: a pack's PUT to a local directory takes milliseconds)
        while began.elapsed() < Duration::from_secs(60) {
            let seen = packs(&dir).into_iter().filter(|p| !before.contains(p));
            let seen = seen.filter_map(|p| Some((putter(&p)?, p))).next();
            if let Some((node, seen)) = seen {
                if let Some(mut c) = procs.lock().unwrap()[node].take() {
                    let _ = c.kill();
                    let _ = c.wait();
                }
                return Some((node, seen));
            }
        }
        None
    });
    let i = w.writers.len() - 1;
    w.append(i, n).await;
    let seen = tokio::task::spawn_blocking(move || watch.join().unwrap());
    let seen = seen.await.unwrap();
    let (node, seen) = seen.expect("no node was seen putting a pack");
    println!("      (node {node}, at {seen})");
}

/// The operator's `restore` of the node of `config` from the archive its config names.
pub fn restore(config: &Path, more: &[&str]) -> Command {
    let mut cmd = Command::new(node_bin());
    cmd.arg("restore").arg("--config").arg(config).args(more);
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    cmd
}

/// The tenants as node `i` lists them (asked again while the call times out: that says
/// nothing of them).
pub async fn tenants_of(w: &Mesh, i: usize) -> Vec<(String, usize)> {
    let q = leader0_wire::proto::Control::Tenants;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match w.client().control(i, &q).await {
            Err(e) if crate::timed_out(&e) && Instant::now() < deadline => {}
            Ok(leader0_wire::proto::ControlResp::Tenants { tenants }) => return tenants,
            other => panic!("node {i}: {other:?}"),
        }
    }
}

/// Waits for node `i` to list `want` (each tenant as `of` gives it) as its tenants: a node
/// lists them once its own copy has them.
pub async fn lists<T: PartialEq + std::fmt::Debug>(
    w: &Mesh,
    i: usize,
    want: &[T],
    of: impl Fn(&(String, usize)) -> T,
    said: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let has: Vec<T> = tenants_of(w, i).await.iter().map(&of).collect();
        if has == want {
            return;
        }
        assert!(Instant::now() < deadline, "node {i}: {has:?}: {said}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The objects of a store the nodes are writing, copied as an operator's copy of a live store
/// takes them: whole objects, not one being written (`object_store`'s local store stages it at
/// `<name>#<n>` and renames it into place) nor one removed after it was listed. `cp -r` failed
/// on a staged object renamed before it was copied (an earlier change's CI: `cannot stat .../nodes/1#1`).
pub fn copy_objects(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let (path, name) = (e.path(), e.file_name());
        if name.to_string_lossy().contains('#') {
            continue;
        }
        match e.file_type() {
            Ok(t) if t.is_dir() => copy_objects(&path, &to.join(&name)),
            Ok(_) => match std::fs::copy(&path, to.join(&name)) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                r => drop(r.unwrap()),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("{path:?}: {e}"),
        }
    }
}

#[when(regex = r"^a chunk in the archive is (damaged|missing)$")]
pub async fn damage(w: &mut Mesh, how: String) {
    // (the nodes stopped: none puts it again)
    for i in 0..w.n {
        w.kill(i);
    }
    // a chunk in the middle of its log: neither the newest (never missed: the log ends
    // below it) nor the lowest (a log that begins later)
    let logs = chunks_in(&store(w));
    let mid = logs.values().find(|c| c.len() >= 3);
    let chunk = &mid.expect("a log of three chunks")[1];
    match how.as_str() {
        // (a byte of the chunk's own, not of its pack's index)
        "damaged" => {
            let mut b = std::fs::read(&chunk.pack).unwrap();
            b[(chunk.off + chunk.len / 2) as usize] ^= 1;
            std::fs::write(&chunk.pack, b).unwrap();
        }
        // (its pack holds no other chunk: one writer, a pack a pass)
        _ => {
            let others = logs.values().flatten().filter(|c| c.pack == chunk.pack);
            assert_eq!(others.count(), 1, "{:?} holds other chunks", chunk.pack);
            std::fs::remove_file(&chunk.pack).unwrap()
        }
    }
}

#[then(
    regex = r#"^within (\d+) seconds no node that is up holds any of the first (\d+) batches of stream "([\w/-]+)" on its disk$"#
)]
pub async fn none_on_disk(w: &mut Mesh, secs: u64, n: u64, stream: String) {
    let w: &Mesh = w;
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let seqs: Vec<u64> = (0..n).collect();
    let began = Instant::now();
    loop {
        let mut left = vec![];
        for i in up(w) {
            let held = w.fetch(i, ws, &seqs).await.len();
            if held > 0 {
                left.push((i, held));
            }
        }
        if left.is_empty() {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "on disk still (node, batches): {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!("      (after {:.1} s)", began.elapsed().as_secs_f64());
}

#[then(regex = r"^within (\d+) seconds the archive holds every acknowledged batch$")]
pub async fn archive_holds_all(w: &mut Mesh, secs: u64) {
    let began = Instant::now();
    loop {
        let live = chunks_in(&store(w));
        let short: Vec<String> = (w.writers.iter())
            .filter_map(|ws| {
                let log = LogId {
                    stream: ws.stream.clone(),
                    writer: ws.name.clone(),
                    epoch: ws.epoch,
                };
                let mut reach = 0;
                for c in live.get(&log).map(Vec::as_slice).unwrap_or_default() {
                    if c.from <= reach {
                        reach = reach.max(c.to);
                    }
                }
                (reach < ws.acked).then(|| format!("{log:?}: {reach} of {}", ws.acked))
            })
            .collect();
        if short.is_empty() {
            return;
        }
        assert!(began.elapsed() < Duration::from_secs(secs), "{short:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[when(regex = r"^the node that archives the writer's stream is frozen$")]
pub async fn freeze_archiver(w: &mut Mesh) {
    let mut put = vec![];
    for i in 0..w.n {
        put.push(gauge(w, i, "leader0_archive_chunks_total").await);
    }
    let archiver = (0..w.n).find(|i| put[*i] > 0.0).expect("a node put chunks");
    signal(w, archiver, "STOP");
    println!("      (node {archiver})");
}

/// A tiered class (`CellTier`): every node keeps its streams `secs` seconds on its disk,
/// and those of `class` in the archive past that, for `remote` seconds or for good, as an operator
/// writes it.
#[given(
    regex = r#"^the nodes keep their streams (\d+) seconds, and tier those of "([\w/*]+)"(?:, the archive keeping them (\d+) seconds)?$"#
)]
pub async fn tiered_class(w: &mut Mesh, secs: u64, class: String, remote: String) {
    reconfigure(w, |v| {
        v["retention_ms"] = (secs * 1000).into();
        v["retention_interval_ms"] = 250.into();
        let mut c = serde_json::json!({ "tier": true });
        if let Ok(r) = remote.parse::<u64>() {
            c["remote_retention_ms"] = (r * 1000).into();
        }
        v["streams"][&class] = c;
    })
    .await;
    start_all(w).await;
}

#[when(regex = r"^the cell is lost, and restored empty from the archive$")]
pub async fn lost_and_restored(w: &mut Mesh) {
    let lost = lose_the_cell(w).await;
    let out = restore_cell(w, &lost);
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && said.contains("restored "),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The archive's packs of tiered streams (`{scope}.t{n}`: no run's state names them), each with the
/// streams it holds chunks of.
fn tiered_packs(w: &Mesh) -> Vec<(PathBuf, BTreeSet<String>)> {
    let mut out = vec![];
    for line in std::fs::read_dir(store(w)).into_iter().flatten().flatten() {
        for o in std::fs::read_dir(line.path())
            .into_iter()
            .flatten()
            .flatten()
        {
            let name = o.file_name().to_string_lossy().to_string();
            let tiered = name
                .rsplit_once('.')
                .is_some_and(|(_, n)| n.starts_with('t'));
            if !tiered {
                continue;
            }
            let Ok(b) = std::fs::read(o.path()) else {
                continue;
            };
            let index = leader0_export::archive::pack_index(&b, b.len() as u64).unwrap();
            let streams = index.into_iter().map(|(log, _)| log.stream).collect();
            out.push((o.path(), streams));
        }
    }
    out
}

#[then(regex = r#"^within (\d+) seconds the archive holds no pack of stream "([\w/-]+)"$"#)]
pub async fn no_pack_of(w: &mut Mesh, secs: u64, stream: String) {
    let began = Instant::now();
    loop {
        let packs = tiered_packs(w);
        let left = packs.iter().filter(|p| p.1.contains(&stream)).count();
        if left == 0 {
            // (the other tiered streams' are there still)
            assert!(!packs.is_empty(), "no tiered stream's pack at all");
            return;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "{left} packs of {stream:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[then(regex = r#"^the archive holds stream "([\w/-]+)" in packs of its own$"#)]
pub async fn own_packs(w: &mut Mesh, stream: String) {
    let packs = tiered_packs(w);
    let of: Vec<_> = packs.iter().filter(|p| p.1.contains(&stream)).collect();
    assert!(!of.is_empty(), "no pack of {stream:?}");
    for (p, streams) in of {
        assert_eq!(streams.len(), 1, "{}: {streams:?}", p.display());
    }
}

#[then(
    regex = r#"^within (\d+) seconds a cursor reads every batch of stream "([\w/-]+)" from every node$"#
)]
pub async fn cursor_reads_all_within(w: &mut Mesh, secs: u64, stream: String) {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let want: Vec<u64> = (0..ws.acked).collect();
    for i in up(w) {
        let began = Instant::now();
        loop {
            let seqs = crate::cursor_seqs(w, i, &stream).await;
            if seqs == want {
                break;
            }
            assert!(
                began.elapsed() < Duration::from_secs(secs),
                "node {i}: {seqs:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

/// A deleted stream: a cursor from its start reads nothing, or the stream is not there.
#[then(regex = r#"^a cursor reads no batch of stream "([\w/-]+)" from node (\d+)$"#)]
pub async fn cursor_reads_none(w: &mut Mesh, stream: String, i: usize) {
    let req = Control::ReadCursor {
        stream: stream.clone(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let body = Bytes::from(serde_json::to_vec(&req).unwrap());
    match w.client().call(i, Kind::Control, body).await {
        Err(e) => println!("      ({e:#})"),
        Ok(f) => assert!(
            f.kind != Kind::Batches || f.body.is_empty(),
            "{:?}: {} bytes",
            f.kind,
            f.body.len()
        ),
    }
}

/// A client's tail from the stream's start, as a Go or Rust `Tail` opens it: it is behind, and catches up
/// through all that is kept, the archive's too, before what comes live.
#[then(
    regex = r#"^a tail of stream "([\w/-]+)" from its start on node (\d+) receives every batch, in order$"#
)]
pub async fn tail_from_start(w: &mut Mesh, stream: String, node: usize) {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let mut sub = w.client().tail(node, &stream, vec![]).await.unwrap();
    let (mut seqs, began) = (vec![], Instant::now());
    while (seqs.len() as u64) < ws.acked {
        let left = Duration::from_secs(30).saturating_sub(began.elapsed());
        match tokio::time::timeout(left, sub.next()).await {
            Ok(Some(Ok(b))) => seqs.push(b.id.first_seq),
            got => panic!("after {seqs:?}: {got:?}"),
        }
    }
    assert_eq!(seqs, (0..ws.acked).collect::<Vec<_>>());
}

/// The stream's writer starts again, as a client restarted does, in an epoch past its last: a log of its own.
#[when(
    regex = r#"^the writer of stream "([\w/-]+)" goes on in a new epoch with (\d+) more batches$"#
)]
pub async fn new_epoch(w: &mut Mesh, stream: String, n: u64) {
    let was = w.writers.iter().rfind(|x| x.stream == stream).unwrap();
    let next = WriterState {
        stream: was.stream.clone(),
        name: was.name.clone(),
        epoch: was.epoch + 1,
        acked: 0,
        size: was.size,
        copies: was.copies,
        held: vec![],
    };
    w.writers.push(next);
    w.append(w.writers.len() - 1, n).await;
}

/// Every batch of each of its writer's epochs, read by a cursor from the start (the logs in any order).
#[then(
    regex = r#"^a cursor reads every batch of each epoch of stream "([\w/-]+)" from every node$"#
)]
pub async fn cursor_reads_each_epoch(w: &mut Mesh, stream: String) {
    let of = w.writers.iter().filter(|x| x.stream == stream);
    let mut want: Vec<u64> = of.flat_map(|x| 0..x.acked).collect();
    want.sort_unstable();
    for i in up(w) {
        // (a cursor of each log, as a reader keeps one: a page may be of any of them)
        let (mut got, mut at) = (vec![], BTreeMap::<(String, u64), u64>::new());
        loop {
            let req = Control::ReadCursor {
                stream: stream.clone(),
                cursor: at.iter().map(|((w, e), n)| (w.clone(), *e, *n)).collect(),
                max_bytes: 1 << 20,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&req).unwrap());
            let f = w.client().call(i, Kind::Control, body).await.unwrap();
            assert_eq!(f.kind, Kind::Batches, "node {i}");
            if f.body.is_empty() {
                break;
            }
            let mut b = &f.body[..];
            while b.len() >= 4 {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                let x = Batch::parse(f.body.slice_ref(&b[4..4 + n])).unwrap();
                b = &b[4 + n..];
                got.push(x.id.first_seq);
                at.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
            }
            assert!(got.len() <= want.len() * 2, "node {i}: {got:?}");
        }
        got.sort_unstable();
        assert_eq!(got, want, "node {i}");
    }
}
