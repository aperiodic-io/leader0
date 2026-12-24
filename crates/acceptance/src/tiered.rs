//! A tier class's sessions and streams in the object store (features/tiered.feature, and
//! single-node.feature's): they leave the nodes' disks past their age limit, as an operator
//! configures it, and every node reads them back from the store.

use super::*;

/// The S3 stand-in's process (s3-server), if a scenario's store is one.
#[derive(Debug, Default)]
pub struct S3(Option<Child>);

impl Drop for S3 {
    fn drop(&mut self) {
        if let Some(c) = self.0.as_mut() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

/// Where the S3 stand-in is, built beside the suite's other binaries (scripts/acceptance.py).
fn s3_built() -> PathBuf {
    built_dir().join("packs-s3-server")
}

/// The S3 stand-in (s3-server), built once: its own workspace and lockfile,
/// built into the suite's target directory.
pub fn s3_server() -> PathBuf {
    let built = s3_built();
    if built.exists() {
        return built;
    }
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("s3-server");
    let target = built_dir().with_file_name("s3-server");
    // (the cargo that built this binary, with its own rustc: a toolchain's cargo runs the
    // `rustc` on PATH, rustup's, which picks no toolchain for a build script outside the
    // repository on a machine with no default. Built elsewhere and restored from a cache, as
    // CI's acceptance jobs do, the cargo on this machine's PATH)
    let built = Path::new(env!("CARGO"));
    let rustc = built.with_file_name("rustc");
    let mut cargo = Command::new(if built.exists() {
        built
    } else {
        Path::new("cargo")
    });
    if built.exists() && rustc.exists() {
        cargo.env("RUSTC", rustc);
    }
    let out = cargo
        .args(["build", "--release", "--locked", "--target-dir"])
        .arg(&target)
        .current_dir(&dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    target.join("release/packs-s3-server")
}

/// Starts the S3 stand-in on `dir` (its bucket `bucket` under it) and gives the `object_store`
/// config that names it, as an operator writes it: `extra`'s fields beside the url and options.
pub async fn s3_store(w: &mut Mesh, dir: &Path, mut extra: serde_json::Value) -> serde_json::Value {
    std::fs::create_dir_all(dir.join("bucket")).unwrap();
    let port = NEXT_PORT.fetch_add(10, Ordering::Relaxed);
    let s3 = Command::new(s3_server())
        .arg(dir)
        .arg(port.to_string())
        .args(["ak", "sk"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    w.s3 = S3(Some(s3));
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_err()
    {
        assert!(Instant::now() < deadline, "the S3 stand-in did not start");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    extra["url"] = "s3://bucket/leader0".into();
    extra["options"] = serde_json::json!({
        "aws_endpoint": format!("http://127.0.0.1:{port}"),
        "aws_allow_http": "true",
        "aws_region": "us-east-1",
        "aws_access_key_id": "ak",
        "aws_secret_access_key": "sk",
    });
    extra
}

/// A session's writer state, as the SDK's producer wrote it: its log's epoch as a
/// reader sees it, every request of it acknowledged.
pub async fn session(w: &Mesh, stream: &str) -> WriterState {
    WriterState {
        stream: stream.into(),
        name: "session".into(),
        epoch: session_epoch(w, stream).await,
        acked: w.session.len() as u64,
        size: 0,
        copies: 0,
        format_2: false,
        held: vec![],
    }
}

#[then(
    regex = r#"^within (\d+) seconds no node that is up holds stream "([\w/-]+)"'s session on its disk$"#
)]
pub async fn session_off_disk(w: &mut Mesh, secs: u64, stream: String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let ws = session(w, &stream).await;
        let seqs: Vec<u64> = (0..ws.acked).collect();
        let mut left = vec![];
        for i in archive::up(w) {
            let held = w.fetch(i, &ws, &seqs).await.len();
            if held > 0 {
                left.push((i, held));
            }
        }
        if left.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "on disk still (node, batches): {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The epoch of the session's writer log, as a reader sees it on its first event.
pub async fn session_epoch(w: &Mesh, stream: &str) -> u64 {
    let mut c = sdk(w).consumer_at(stream, Default::default());
    let evs = c.poll(1).await.unwrap();
    evs[0].epoch
}

/// The stream's batches as node `i` serves them to a cursor, in order.
pub async fn served(w: &Mesh, i: usize, stream: &str) -> anyhow::Result<Vec<Bytes>> {
    let (mut cursor, mut out): (WireCursor, Vec<Bytes>) = (vec![], vec![]);
    loop {
        let req = Control::ReadCursor {
            stream: stream.into(),
            cursor: cursor.clone(),
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req)?);
        let f = w.client().call(i, Kind::Control, body).await?;
        anyhow::ensure!(f.kind == Kind::Batches, "unexpected {:?}", f.kind);
        if f.body.is_empty() {
            return Ok(out);
        }
        let mut b = &f.body[..];
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(f.body.slice_ref(&b[4..4 + n]))?;
            b = &b[4 + n..];
            cursor = vec![(x.id.log.writer.clone(), x.id.log.epoch, x.end_seq())];
            out.push(x.bytes);
        }
    }
}

#[then(
    regex = r#"^a delete of stream "([\w/-]+)" through node (\d+) is refused, to be tried again$"#
)]
pub async fn delete_refused(w: &mut Mesh, stream: String, node: usize) {
    let c = Control::Delete { stream };
    let e = w.client().control(node, &c).await.map(|r| r.deleted());
    let e = e.expect_err("a delete that could not ask the store for the stream's writers");
    assert!(e.to_string().contains("try again"), "{e:#}");
}

#[then(regex = r#"^node (\d+) serves nothing of stream "([\w/-]+)" once it has the delete$"#)]
pub async fn serves_nothing_after(w: &mut Mesh, node: usize, stream: String) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // (before repair brings it the delete, its read of the store may fail)
        let got = served(w, node, &stream).await;
        if got.as_ref().is_ok_and(|g| g.is_empty()) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} serves stream {stream}: {:?}",
            got.map(|g| g.len())
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(
    regex = r#"^within (\d+) seconds a cursor reads every batch of stream "([\w/-]+)" from every node$"#
)]
pub async fn cursor_reads_all_within(w: &mut Mesh, secs: u64, stream: String) {
    // (a node that holds less of a tier log than the store learns what the store holds at its
    // archive's next pass, `refresh_tier`)
    let deadline = Instant::now() + Duration::from_secs(secs);
    let acked = w.writers.iter().find(|x| x.stream == stream).unwrap().acked;
    for i in (0..w.n).filter(|&i| w.is_up(i)) {
        loop {
            let seqs = super::cursor_seqs(w, i, &stream).await;
            if seqs == (0..acked).collect::<Vec<_>>() {
                break;
            }
            assert!(Instant::now() < deadline, "node {i}: {seqs:?}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    /// Why: cargo's target directory may be another than the repository's `target` (a worktree's,
    /// `CARGO_TARGET_DIR`): the stand-in is looked for where the suite itself was built.
    #[test]
    fn the_s3_stand_in_is_beside_the_suites_binaries() {
        let suite = std::env::current_exe().unwrap();
        let built = suite.parent().unwrap().parent().unwrap();
        assert_eq!(super::s3_built().parent(), Some(built));
    }
}
