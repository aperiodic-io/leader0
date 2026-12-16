use super::*;
use crate::clock;
#[path = "../../../../bench/segments/workload.rs"]
mod workload;
use crate::node::{NodeConfig, StreamConfig};

fn config(url: &str) -> Result<ExportConfig> {
    Ok(serde_json::from_value(
        serde_json::json!({"url":url,"max_delay_ms":0,"compact_files":0,"checkpoint_interval":0}),
    )?)
}

#[tokio::test]
async fn stale_create_and_lost_response() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = config(&format!("file://{}", dir.path().display()))?;
    let old = elect(&cfg, 1, 1, 10).await?.unwrap();
    assert!(elect(&cfg, 2, 10, 10).await?.is_none());
    let first = old
        .replay(old.prefix(), cfg.schema_string(), cfg.layout())
        .await?;
    let next = elect(&cfg, 2, 11, 10).await?.unwrap();
    let mut table = next
        .replay(next.prefix(), cfg.schema_string(), cfg.layout())
        .await?;
    next.barrier(&mut table).await?;
    let stale = encode(&[old.marker()]);
    assert!(old.create_version(first.next, &stale).await.is_err());
    assert!(old.barrier(&mut table).await.is_err());
    let bytes = encode(&[
        next.marker(),
        Action {
            txn: Some(Txn {
                app_id: "leader0:1:s:w:1".into(),
                version: 1,
                last_updated: None,
            }),
            ..Default::default()
        },
    ]);
    next.create_version(table.next, &bytes).await?;
    next.create_version(table.next, &bytes).await?;
    let recovered = next.read_log_table(next.prefix()).await?;
    assert_eq!(recovered.txns["leader0:1:s:w:1"], 1);
    assert!(
        next.create_version(table.next, &encode(&[next.marker()]))
            .await
            .is_err()
    );
    assert!(!next.eligible(2, 12));
    Ok(())
}

const WRITER: &str = "leader0:writer";
#[derive(Serialize, Deserialize)]
pub(super) struct Lease {
    generation: u64,
    node: u32,
    expires: u64,
}

// Test-only candidates explicitly opt into this table. One fixed term, no renewal.
async fn elect(cfg: &ExportConfig, node: u32, now: u64, term: u64) -> Result<Option<Exporter>> {
    ensure!(
        cfg.compact_files == 0 && cfg.checkpoint_interval == 0 && term > 0,
        "unsupported fenced settings"
    );
    let mut x = Exporter::open(cfg)?;
    let path = x.prefix.clone().join("_leader0").join("writer");
    // LocalFileSystem rejects Update. Serialize cooperating local CAS operations
    // on a separate inode so replacing the object doesn't release the lock.
    let lock = if cfg.url.starts_with("file:") {
        let p = object_store::local::LocalFileSystem::new().path_to_filesystem(&path)?;
        std::fs::create_dir_all(p.parent().context("missing parent")?)?;
        let f = std::fs::File::options()
            .create(true)
            .append(true)
            .open(p.with_extension("lock"))?;
        match f.try_lock() {
            Ok(()) => Some(f),
            Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
            Err(e) => return Err(e.into()),
        }
    } else {
        None
    };
    let (generation, mode) = match x.get_object(&path, 4096).await? {
        None => (1, PutMode::Create),
        Some((meta, bytes)) => {
            let old: Lease = serde_json::from_slice(&bytes)?;
            if old.expires > now {
                return Ok(None);
            }
            let mode = if lock.is_some() {
                PutMode::Overwrite
            } else {
                ensure!(
                    meta.e_tag.is_some() || meta.version.is_some(),
                    "lease missing validator"
                );
                PutMode::Update(object_store::UpdateVersion {
                    e_tag: meta.e_tag,
                    version: meta.version,
                })
            };
            (
                old.generation
                    .checked_add(1)
                    .context("generation overflow")?,
                mode,
            )
        }
    };
    let lease = Lease {
        generation,
        node,
        expires: now.checked_add(term).context("lease expiry overflow")?,
    };
    match x
        .put_object(&path, serde_json::to_vec(&lease)?.into(), mode)
        .await
    {
        Ok(()) => x.fence = Some(lease),
        Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    Ok(Some(x))
}

impl<X: Ext> Exporter<X> {
    pub(super) fn eligible(&self, id: u32, now: u64) -> bool {
        self.fence
            .as_ref()
            .is_none_or(|l| l.node == id && now < l.expires && !self.stopped.load(Relaxed))
    }
    pub(super) fn marker(&self) -> Action {
        Action {
            txn: Some(Txn {
                app_id: WRITER.into(),
                version: self.fence.as_ref().unwrap().generation,
                last_updated: None,
            }),
            ..Default::default()
        }
    }

    // ExportFenced: CAS elects a candidate. The marker at the exact next
    // version linearizes takeover against a paused old data create.
    pub(super) async fn barrier(&self, table: &mut Table) -> Result<()> {
        let lease = self.fence.as_ref().unwrap();
        let seen = table.txns.get(WRITER).copied().context("unfenced table")?;
        if seen > lease.generation {
            self.stopped.store(true, Relaxed);
            bail!("superseded writer")
        }
        if seen < lease.generation {
            let bytes = encode(&[self.marker()]);
            self.create_version(table.next, &bytes).await?;
            table.apply(&bytes)?;
        }
        Ok(())
    }

    pub(super) async fn create_version(&self, v: u64, bytes: &[u8]) -> Result<()> {
        ensure!(!self.stopped.load(Relaxed), "writer stopped");
        let p = commit_path(&self.prefix, v);
        if let Err(e) = self
            .put_object(&p, Bytes::copy_from_slice(bytes), PutMode::Create)
            .await
        {
            // Same generation alone cannot identify the proposal. Exact bytes
            // also bind all adds, removes and watermarks. Never rebase.
            if !matches!(self.get_object(&p,1<<30).await,Ok(Some((_,ref won))) if won.as_ref()==bytes)
            {
                self.stopped.store(true, Relaxed);
                return Err(e.into());
            }
        }
        Ok(())
    }
}

fn candidate(id: u32, data: &std::path::Path, cfg: &ExportConfig) -> NodeConfig {
    let mut c = NodeConfig::single(id, "a", data.into(), "tok".into());
    c.export = Some(cfg.clone());
    for name in ["trades0", "trades1"] {
        c.streams.insert(
            name.into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
    }
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "runs in a child killed between file upload and Delta create"]
async fn kill_child() -> Result<()> {
    let cfg = config(&std::env::var("FENCE_CHILD_URL")?)?;
    let dir = std::env::var("FENCE_CHILD_DIR")?;
    let node = LocalNode::open(candidate(0, dir.as_ref(), &cfg)).await?;
    let id = LogId {
        stream: "trades0".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert!(
        node.append(1, Batch::encode(&id, 0, &[(1, b"event")])?)
            .await
            .is_success()
    );
    let mut x = elect(&cfg, 0, 1, 10).await?.unwrap();
    x.before_create = Some(|| {
        std::fs::write(std::env::var("FENCE_READY").unwrap(), b"ready").unwrap();
        std::thread::sleep(Duration::from_secs(60));
    });
    x.pass(&node, 1).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kill_during_commit() -> Result<()> {
    let root = tempfile::tempdir()?;
    let local = format!("file://{}/table", root.path().display());
    std::fs::create_dir(root.path().join("table"))?;
    let remote = std::env::var("FENCE_S3")
        .ok()
        .map(|s| format!("{s}/{:032x}", rand::random::<u128>()));
    for url in std::iter::once(local).chain(remote) {
        let dir = tempfile::tempdir()?;
        let ready = dir.path().join("ready");
        let mut child = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                "export::fenced::kill_child",
                "--nocapture",
            ])
            .env("FENCE_CHILD_DIR", dir.path())
            .env("FENCE_CHILD_URL", &url)
            .env("FENCE_READY", &ready)
            .spawn()?;
        let start = clock::now();
        while !ready.exists() && clock::elapsed(start) < Duration::from_secs(30) {
            ensure!(child.try_wait()?.is_none(), "child stopped early");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        child.kill()?;
        child.wait()?;
        ensure!(ready.exists(), "child never staged the file");
        let cfg = config(&url)?;
        let other = tempfile::tempdir()?;
        let node = LocalNode::open(candidate(1, other.path(), &cfg)).await?;
        let id = LogId {
            stream: "trades0".into(),
            writer: "w".into(),
            epoch: 1,
        };
        assert!(
            node.append(1, Batch::encode(&id, 0, &[(1, b"event")])?)
                .await
                .is_success()
        );
        let start = clock::now();
        let x = elect(&cfg, 1, 11, 10).await?.unwrap();
        x.pass(&node, 11).await?;
        println!(
            "{} kill takeover {:?}",
            url.split(':').next().unwrap(),
            clock::elapsed(start)
        );
        let table = x.read_log_table(x.prefix()).await?;
        assert_eq!(table.txns[WRITER], 2);
        assert_eq!(table.txns[&app_id(&id)], 1);
        assert_eq!(table.files.len(), 1);
        let rows = scan(&url).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1.payload, b"event");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "two replicated nodes and several million events, FENCE_BENCH"]
async fn compare_shared() -> Result<()> {
    let root = std::path::PathBuf::from(std::env::var("FENCE_BENCH")?).canonicalize()?;
    for logs in [1, 100, 1000, 5000] {
        let dir = root.join(logs.to_string());
        std::fs::create_dir(&dir)?;
        let shared = config(&format!("file://{}/shared", dir.display()))?;
        let fenced = config(&format!("file://{}/fenced", dir.display()))?;
        let a = tempfile::tempdir()?;
        let b = tempfile::tempdir()?;
        let first = LocalNode::open(candidate(0, a.path(), &shared)).await?;
        let second = LocalNode::open(candidate(1, b.path(), &shared)).await?;
        let minutes = if logs == 5000 { 1 } else { 5 };
        for i in 0..logs {
            let id = LogId {
                stream: format!("trades{}", i % 2),
                writer: format!("w{:04}", i % 1000),
                epoch: 1 + i / 1000,
            };
            for m in 0..minutes {
                let bytes = workload::minute(&id, i, m)?;
                let (x, y) = tokio::join!(first.append(1, bytes.clone()), second.append(1, bytes));
                assert!(x.is_success() && y.is_success());
            }
        }
        let routed = |name: &'static str| -> Result<Exporter> {
            let x = Exporter::open(&shared)?;
            assert!(
                x.route
                    .set(Box::new(move |s| (s == name).then(|| ("_".into(), false))))
                    .is_ok()
            );
            Ok(x)
        };
        let x = routed("trades0")?;
        let y = routed("trades1")?;
        // Bootstrap version zero before racing data commits.
        let prefix = x.prefix_of("_");
        x.replay(&prefix, shared.schema_string(), shared.layout())
            .await?;
        let t = clock::now();
        let peer = second.clone();
        let other = tokio::spawn(async move { y.pass(&peer, 1).await });
        x.pass(&first, 1).await?;
        other.await??;
        let shared_ms = clock::elapsed(t).as_secs_f64() * 1000.;
        let t = clock::now();
        let writer = elect(&fenced, 0, 1, 10).await?.unwrap();
        assert!(elect(&fenced, 1, 1, 10).await?.is_none());
        writer.pass(&first, 1).await?;
        let fenced_ms = clock::elapsed(t).as_secs_f64() * 1000.;
        let t = clock::now();
        let successor = elect(&fenced, 1, 11, 10).await?.unwrap();
        successor.pass(&second, 11).await?;
        let takeover_ms = clock::elapsed(t).as_secs_f64() * 1000.;
        let baseline = x.read_log_table(&prefix).await?;
        let mut table = successor.read_log_table(successor.prefix()).await?;
        assert_eq!(table.txns.remove(WRITER), Some(2));
        assert_eq!(table.txns, baseline.txns);
        assert_eq!(table.txns.len(), logs as usize);
        assert!(table.txns.values().all(|&end| end == 600 * minutes));
        println!(
            "{logs} shared_ms={shared_ms:.2} fenced_ms={fenced_ms:.2} takeover_ms={takeover_ms:.2}"
        );
    }
    Ok(())
}
