use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_latest_answer_gives_each_value_s_order() {
    // Why: a put is acknowledged on two of three nodes, so a client reads the newest
    // values of more than one node (crates/models/src/latest.rs, `NewestAcked`), and keeps
    // each key's newest only by the order the node keeps it by: (time, writer, epoch, seq).
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 1 << 20;
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("kv".into(), compacted);
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "kv".into(),
        writer: "w".into(),
        epoch: 7,
    };
    let b = Batch::encode_keyed(&log, 0, &[(900, b"a", b"1"), (5, b"b", b"2")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let r = node
        .control(
            Control::Latest {
                stream: "kv".into(),
            },
            Ident::Client,
        )
        .await;
    let ControlResp::Latest {
        entries,
        order,
        floor,
    } = r.unwrap()
    else {
        panic!("not latest");
    };
    assert_eq!(
        entries,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec())
        ]
    );
    assert_eq!(order, vec![(900, "w".into(), 7, 0), (5, "w".into(), 7, 1)]);
    assert_eq!(floor, 0);
    // and its floor: a value below another node's floor is a deleted one, which a node that
    // has not heard of the delete still gives (crates/models/src/latest.rs, `floors`)
    let deleted = node.delete_stream("kv").await.unwrap();
    let r = node
        .control(
            Control::Latest {
                stream: "kv".into(),
            },
            Ident::Client,
        )
        .await;
    let ControlResp::Latest { entries, floor, .. } = r.unwrap() else {
        panic!("not latest");
    };
    assert_eq!((entries, floor), (vec![], deleted));
    assert!(deleted > 7);
}

#[test]
fn a_format_1_snapshot_is_refused_naming_its_format() {
    // Why: format 1 (PCS1, no read order) was written only before read-order compaction
    //, by no release kept since (features/upgrade.feature). It is refused loudly,
    // naming what it is and what this node reads, never read as format 2.
    let mut b = b"PCS1".to_vec();
    b.extend_from_slice(&1u64.to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(b"k");
    b.extend_from_slice(&42u64.to_le_bytes()); // lsn
    b.extend_from_slice(&3u32.to_le_bytes());
    b.extend_from_slice(b"old");
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    let e = decode_snapshot(&b).unwrap_err().to_string();
    assert!(
        e.contains("format 1 (PCS1)") && e.contains("reads format 2"),
        "{e}"
    );
    let mut bad = b.clone();
    bad[0] = b'X';
    assert!(
        decode_snapshot(&bad).is_err(),
        "an unknown format is refused"
    );
}

/// The compacted streams' snapshots are rows of streams.redb's `compact` table, committed as
/// the rest of the database is; a release before kept each in `<data_dir>/compact/<hex>.snap`
/// (PCS2), which this one refuses (`load_snapshots`).
mod carry {
    use super::*;
    use crate::summary::Db;

    /// Why: once retention dropped the segments that held a key, its snapshot is the only
    /// copy of its newest value. A data directory where a release before kept them in files
    /// (`compact/`) is refused by name, saying what the operator does, and the files are kept:
    /// started without them, the node would serve old values as newest.
    #[test]
    fn snapshots_in_files_of_a_release_before_are_refused_by_name_and_kept() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path();
        let m: Compacted = [(b"k".to_vec(), ((1, "w".into(), 1, 0), 9, Bytes::from("v")))].into();
        let p = dir
            .join("compact")
            .join(format!("{}.snap", hex_encode(b"kv")));
        write_durably(&dir.join("compact"), vec![(p.clone(), encode_snapshot(&m))]).unwrap();
        let db = Db::open(&dir.join("streams.redb"), 1 << 20).unwrap();
        let e = format!(
            "{:#}",
            load_snapshots(&db, dir, ["kv"].into_iter()).unwrap_err()
        );
        assert!(
            e.contains("compact") && e.contains("start on an empty data directory"),
            "{e}"
        );
        assert!(p.exists(), "a refused file is kept");
        assert!(db.snapshot("kv").unwrap().is_none(), "nothing carried");
    }

    fn kv(dir: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.segment_size = 8 << 10;
        let compacted = StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("kv".into(), compacted);
        c
    }

    async fn put(node: &Arc<Node>, seq: u64, v: &[u8]) {
        let log = LogId {
            stream: "kv".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode_keyed(&log, seq, &[(seq, b"k", v)]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }

    fn row(node: &Node) -> Vec<(Vec<u8>, Bytes)> {
        let b = node.store.db().snapshot("kv").unwrap().expect("its row");
        let m = decode_snapshot(&b).unwrap();
        m.into_iter().map(|(k, (_, _, v))| (k, v)).collect()
    }

    /// Why: a retention pass writes the snapshots into the streams database, in one commit:
    /// no file of them is left beside it, a restart reads them back, and a write killed before
    /// its commit leaves the last one whole (the log holds what is newer).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_snapshot_is_a_row_of_the_streams_database_and_a_write_killed_before_its_commit_leaves_the_last()
     {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(kv(d.path())).await.unwrap();
        put(&node, 0, b"1").await;
        node.apply_retention().await.unwrap();
        assert!(!d.path().join("compact").exists(), "no snapshot file");
        assert_eq!(row(&node), vec![(b"k".to_vec(), Bytes::from("1"))]);
        put(&node, 1, b"2").await;
        node.store
            .db()
            .set_failpoint(Some("snapshots:before_commit"));
        assert!(node.apply_retention().await.is_err());
        node.store.db().set_failpoint(None);
        assert_eq!(row(&node), vec![(b"k".to_vec(), Bytes::from("1"))]);
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        let node = Node::open(kv(d.path())).await.unwrap();
        assert_eq!(node.latest("kv"), vec![(b"k".to_vec(), Bytes::from("2"))]);
    }

    /// Why: the snapshots live in streams.redb (12 on), so a node that lost the file and
    /// rebuilds it from a log retention already cut would serve its compacted streams without
    /// the keys it dropped, old values as newest. It is refused, saying so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rebuild_from_a_cut_log_with_a_compacted_stream_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let mut c = kv(d.path());
        c.retention_bytes = Some(16 << 10);
        let node = Node::open(c.clone()).await.unwrap();
        put(&node, 0, b"1").await;
        let log = LogId {
            stream: "filler".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..40 {
            let b = Batch::encode(&log, seq, &[(seq, &[0u8; 1000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.apply_retention().await.unwrap();
        assert!(node.wal.reader.first_lsn() > 0, "retention cut the log");
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        let node = Node::open(c.clone()).await.unwrap();
        assert_eq!(node.latest("kv"), vec![(b"k".to_vec(), Bytes::from("1"))]);
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        std::fs::remove_file(d.path().join("streams.redb")).unwrap();
        let e = format!("{:#}", Node::open(c).await.err().expect("refused"));
        assert!(e.contains("streams.redb") && e.contains("compacted"), "{e}");
    }
}
