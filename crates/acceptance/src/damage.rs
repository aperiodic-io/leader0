//! A node's files damaged on disk (features/damage.feature): the bytes a torn write, a
//! short file or a flipped bit leaves, made in a stopped node's data directory.

use super::*;
use redb::{ReadableTable, TableDefinition};

/// The owned streams' copies in `streams.redb` (`leader0_node::owned::TABLE`).
const OWNED: TableDefinition<&str, &[u8]> = TableDefinition::new("owned");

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

/// Where the bytes of the oldest sealed segment's index are kept while its file is emptied.
fn index_and_copy(w: &Mesh, i: usize) -> (PathBuf, PathBuf) {
    let idx = segments(w, i).remove(0).with_extension("idx");
    (idx, w.root().join(format!("n{i}.idx")))
}

/// Of a running node, which holds the file open: written in place, once it is whole. Zeroed: a
/// disk that gives back zeros, and no error.
#[when(
    regex = r"^node (\d+)'s index of its oldest sealed segment is (emptied|zeroed) while it runs$"
)]
pub async fn empty_index(w: &mut Mesh, i: usize, how: String) {
    let (idx, copy) = index_and_copy(w, i);
    for _ in 0..200 {
        if idx.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    std::fs::copy(&idx, &copy).unwrap();
    let left = match how.as_str() {
        "zeroed" => vec![0u8; std::fs::metadata(&copy).unwrap().len() as usize],
        _ => vec![],
    };
    std::fs::write(&idx, left).unwrap();
}

#[when(regex = r"^node (\d+)'s index of its oldest sealed segment is put back$")]
pub async fn put_index_back(w: &mut Mesh, i: usize) {
    let (idx, copy) = index_and_copy(w, i);
    std::fs::write(&idx, std::fs::read(&copy).unwrap()).unwrap();
}

/// A consumer that starts at a time asks for its cursor there (`Control::CursorAt`).
async fn seek_first(w: &Mesh, i: usize) -> anyhow::Result<Vec<(String, u64, u64)>> {
    let first = Control::CursorAt {
        stream: w.writers.last().unwrap().stream.clone(),
        time_ms: 0,
    };
    let at = w.client().control(i, &first).await?;
    Ok(at.cursor().unwrap_or_default())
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
    regex = r"^a consumer that seeks to the first batch by time on node (\d+) starts at the first batch$"
)]
pub async fn seek_starts(w: &mut Mesh, i: usize) {
    let at = seek_first(w, i).await.unwrap();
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

#[then(regex = r"^a consumer that reads from the start on node (\d+) is given the first batch$")]
pub async fn read_starts(w: &mut Mesh, i: usize) {
    let body = read_start(w, i).await.unwrap().body;
    let n = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
    assert_eq!(Batch::parse(body.slice(4..4 + n)).unwrap().id.first_seq, 0);
}

/// A MANIFEST has two slots, a block of the file each (`MF_SLOT` in crates/storage/src/log.rs):
/// bytes of a slot's body overwritten, so its checksum no longer holds.
#[when(regex = r"^node (\d+)'s MANIFEST is damaged in (its first slot|both slots)$")]
pub async fn damage_manifest(w: &mut Mesh, i: usize, slots: String) {
    let path = w.root().join(format!("n{i}/log/MANIFEST"));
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

/// Reads of every acknowledged batch from node `i` alone: some fail, each one loudly, and
/// every one that does not is the batch as written.
#[then(
    regex = r"^a read from node (\d+) fails for the batches its disk lost, and serves every other whole$"
)]
pub async fn lost_reads_fail(w: &mut Mesh, i: usize) {
    let ws = w.writers.last().unwrap();
    let (mut failed, mut served) = (0, 0);
    for seq in 0..ws.acked {
        // (one at a time: a fetch of several fails whole for one it cannot read)
        let ids = vec![BatchId {
            log: LogId {
                stream: ws.stream.clone(),
                writer: ws.name.clone(),
                epoch: ws.epoch,
            },
            first_seq: seq,
        }];
        let body = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
        match w.client().call(i, Kind::Control, body).await {
            Ok(f) => {
                assert_eq!(f.kind, Kind::Batches, "{seq}");
                assert!(
                    f.body.len() > 4,
                    "node {i} served nothing of {seq}, and said nothing"
                );
                let n = u32::from_le_bytes(f.body[..4].try_into().unwrap()) as usize;
                let b = Batch::parse(f.body.slice(4..4 + n)).expect("a whole batch");
                let e = b.events().next().unwrap();
                assert_eq!(
                    &e.payload[..],
                    &payload(&ws.name, seq, ws.size)[..],
                    "{seq}"
                );
                served += 1;
            }
            Err(_) => failed += 1,
        }
    }
    assert!(
        failed > 0 && served > 0,
        "node {i}: {failed} failed, {served} served"
    );
}

/// A scrub of node `i` that finds damaged batches and restores each from a peer.
#[then(regex = r"^a scrub of node (\d+) restores every damaged batch it finds$")]
pub async fn scrub_restores_all(w: &mut Mesh, i: usize) {
    match w.client().control(i, &Control::Scrub).await {
        Ok(ControlResp::Scrub {
            damaged,
            restored,
            errors,
            ..
        }) => assert!(
            damaged > 0 && restored == damaged,
            "node {i}: {damaged} damaged, {restored} restored: {errors:?}"
        ),
        other => panic!("node {i}: {other:?}"),
    }
}

/// The record of owned stream `stream`'s copy in the streams database changed by one byte, as
/// a disk that hands back other bytes than it was given leaves it: the page's own checksum
/// holds (redb wrote it), the copy's record's does not.
#[when(
    regex = r#"^node (\d+)'s copy of owned stream "([\w/-]+)" is damaged in its streams database$"#
)]
pub async fn damage_owned_copy(w: &mut Mesh, i: usize, stream: String) {
    let p = w.root().join(format!("n{i}/streams.redb"));
    let db = redb::Database::open(&p).unwrap();
    let tx = db.begin_write().unwrap();
    {
        let mut t = tx.open_table(OWNED).unwrap();
        let mut v = t
            .get(stream.as_str())
            .unwrap()
            .unwrap_or_else(|| panic!("{}: no copy of {stream:?}", p.display()))
            .value()
            .to_vec();
        v[1] ^= 0xA5;
        t.insert(stream.as_str(), &v[..]).unwrap();
    }
    tx.commit().unwrap();
}
