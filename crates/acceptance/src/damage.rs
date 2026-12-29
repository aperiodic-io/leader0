//! A node's files damaged on disk (features/damage.feature): the bytes a torn write, a
//! short file or a flipped bit leaves, made in a stopped node's data directory.

use super::*;

/// Where the active segment's last record starts, and where it ends.
fn last_record(seg: &Path) -> (u64, u64) {
    let (_, recs) = records(seg);
    let (off, len) = *recs.last().expect("a record");
    (off, off + len.next_multiple_of(8) as u64)
}

/// A crash that kept `kept` bytes of the last record: the rest, which the file held as zeros
/// before the write, is zeros again.
#[when(regex = r"^node (\d+)'s active segment is cut (\d+) bytes into its last record$")]
pub async fn cut_last_record(w: &mut Mesh, i: usize, kept: u64) {
    let seg = w.active_segment(i);
    let (off, end) = last_record(&seg);
    assert!(off + kept < end, "the record is {} bytes", end - off);
    patch(&seg, off + kept, &vec![0u8; (end - off - kept) as usize]);
}

/// Acknowledged records the disk did not keep: the segment's last `n` read as never written.
#[when(regex = r"^node (\d+)'s active segment loses its last (\d+) records$")]
pub async fn lose_records(w: &mut Mesh, i: usize, n: usize) {
    let seg = w.active_segment(i);
    let (_, recs) = records(&seg);
    assert!(recs.len() > n, "the segment holds {} records", recs.len());
    let from = recs[recs.len() - n].0;
    let (_, end) = last_record(&seg);
    patch(&seg, from, &vec![0u8; (end - from) as usize]);
}

/// A sealed segment's file handed back shorter: cut in the middle of its tenth record.
#[when(regex = r"^node (\d+)'s oldest sealed segment is cut short in the middle of a record$")]
pub async fn cut_sealed(w: &mut Mesh, i: usize) {
    let seg = segments(w, i).remove(0);
    let (_, recs) = records(&seg);
    let (off, len) = recs[10];
    let f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
    f.set_len(off + len as u64 / 2).unwrap();
    f.sync_all().unwrap();
}

/// Bytes of the middle of the oldest sealed segment's index flipped (its CRC no longer holds).
#[when(regex = r"^node (\d+)'s index of its oldest sealed segment is damaged$")]
pub async fn damage_index(w: &mut Mesh, i: usize) {
    let idx = segments(w, i).remove(0).with_extension("idx");
    let len = std::fs::metadata(&idx).unwrap().len();
    let at = len / 2;
    let b = std::fs::read(&idx).unwrap()[at as usize];
    patch(&idx, at, &[b ^ 0xA5]);
}

/// Of a running node, which holds the file open: written in place, once it is whole. Zeroed: a
/// disk that gives back zeros, and no error.
#[when(
    regex = r"^node (\d+)'s index of its oldest sealed segment is (emptied|zeroed) while it runs$"
)]
pub async fn empty_index(w: &mut Mesh, i: usize, how: String) {
    let idx = segments(w, i).remove(0).with_extension("idx");
    for _ in 0..200 {
        if idx.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let left = match how.as_str() {
        "zeroed" => vec![0u8; std::fs::metadata(&idx).unwrap().len() as usize],
        _ => vec![],
    };
    std::fs::write(&idx, left).unwrap();
}

/// A consumer that starts at a time asks for its cursor there (`Control::CursorAt`).
async fn seek_first(w: &Mesh, i: usize) -> anyhow::Result<Vec<(String, u64, u64)>> {
    let first = Control::CursorAt {
        stream: w.writers.last().unwrap().stream.clone(),
        time_ms: 0,
        settled: false,
    };
    let at = w.client().control(i, &first).await?;
    Ok(at.cursor().unwrap_or_default())
}

#[then(
    regex = r"^with no restart a consumer that seeks to the first batch by time on node (\d+) starts at the first batch$"
)]
pub async fn seek_starts(w: &mut Mesh, i: usize) {
    let at = soon(async || seek_first(w, i).await).await;
    assert!(at.len() == 1 && at[0].2 == 0, "{at:?}");
}

/// A consumer's read of the writer's stream from its start (`Control::ReadCursor`).
async fn read_start(w: &Mesh, i: usize) -> anyhow::Result<Frame> {
    let read = Control::ReadCursor {
        stream: w.writers.last().unwrap().stream.clone(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let body = Bytes::from(serde_json::to_vec(&read)?);
    w.client().call(i, Kind::Control, body).await
}

/// The first answer of `ask` that is no error, within 20 s.
async fn soon<T>(ask: impl AsyncFn() -> anyhow::Result<T>) -> T {
    let until = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match ask().await {
            Ok(t) => return t,
            Err(e) => assert!(std::time::Instant::now() < until, "{e:#}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(
    regex = r"^with no restart a consumer that reads from the start on node (\d+) is given the first batch$"
)]
pub async fn read_starts(w: &mut Mesh, i: usize) {
    let body = soon(async || read_start(w, i).await).await.body;
    let n = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
    assert_eq!(Batch::parse(body.slice(4..4 + n)).unwrap().id.first_seq, 0);
}

/// A MANIFEST has two slots, a block of the file each (`MF_SLOT` in crates/storage/src/log.rs):
/// bytes of a slot's body overwritten, so its checksum no longer holds.
#[when(regex = r"^node (\d+)'s MANIFEST is damaged in (its first slot|both slots)$")]
pub async fn damage_manifest(w: &mut Mesh, i: usize, slots: String) {
    let path = w.log_dir(i).join("MANIFEST");
    let at: &[u64] = if slots == "both slots" {
        &[0, 64 << 10]
    } else {
        &[0]
    };
    for &o in at {
        // (past its 24-byte header; the same bytes each time, so damage done twice stays done)
        patch(&path, o + 28, &[0xEE; 8]);
    }
}

/// A node that leads is killed, and started once another does: it follows from then on, and the
/// leader after it knows what it tells it that it has.
#[when(regex = r"^node (\d+) does not lead$")]
pub async fn not_leading(w: &mut Mesh, i: usize) {
    if drain::leader(w).await != i {
        return;
    }
    w.kill(i);
    let until = std::time::Instant::now() + Duration::from_secs(30);
    let others = (0..w.n).filter(|&n| n != i).collect::<Vec<_>>();
    'led: loop {
        for &n in &others {
            if archive::gauge(w, n, "leader0_control_leader").await == 1.0 {
                break 'led;
            }
        }
        assert!(std::time::Instant::now() < until, "no other node leads");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    w.start(i);
    w.wait_ready(i).await;
}

#[then(
    regex = r#"^a consumer that seeks to the first batch by time on node (\d+) is refused, saying "([^"]+)"$"#
)]
pub async fn seek_refused(w: &mut Mesh, i: usize, why: String) {
    let e = seek_first(w, i)
        .await
        .expect_err("placed past what it was never given");
    assert!(format!("{e:#}").contains(&why), "{e:#}");
}

#[then(
    regex = r"^a consumer that reads from the start on node (\d+) is given an error, not an end$"
)]
pub async fn read_refused(w: &mut Mesh, i: usize) {
    let f = read_start(w, i).await.map(|f| f.body.len());
    assert!(
        f.is_err(),
        "an answer of {f:?} bytes: the consumer takes it for all there is"
    );
}
