use super::*;

/// Why: a timed read of a tier stream once it left the disk comes from the object
/// store, whose batches carry no time a reader is given: each batch's is 0 (none known; a
/// reader goes by the node's), beside the batches as a plain read gives them; and so from a
/// node that held none of the stream and finds it in the store (`Uploader::adopted`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timed_read_of_a_tier_stream_from_the_store_says_no_time_for_its_batches() {
    let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let age = 60_000;
    let config = |data: &std::path::Path| {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        let o = serde_json::json!({ "url": format!("file://{}", store.path().display()) });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let class = StreamConfig {
            retention_ms: Some(age),
            tier: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        c
    };
    let node = Node::open(config(d.path())).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut want = vec![];
    for seq in 0..3u64 {
        let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        want.extend_from_slice(&(b.len() as u32).to_le_bytes());
        want.extend_from_slice(&b);
    }
    node.upload_pass().await.unwrap();
    (node.apply_retention_at(crate::store::now_ms() + 2 * age))
        .await
        .unwrap();
    assert!(node.store.trimmed(&log, 2), "off the disk");
    let read = |node: Arc<Node>, times| async move {
        let c = Control::ReadCursor {
            stream: "s".into(),
            cursor: Default::default(),
            max_bytes: 1 << 20,
            times,
        };
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
        f.await.unwrap()
    };
    let f = read(node.clone(), true).await;
    assert_eq!(f.kind, Kind::TimedBatches);
    assert_eq!(
        decode_timed_batches(f.body).unwrap(),
        (vec![0; 3], want.clone().into())
    );
    let plain = read(node.clone(), false).await;
    assert_eq!((plain.kind, &plain.body[..]), (Kind::Batches, &want[..]));
    drop(node);
    // (a node that held none of it: the store's, found by the read)
    let other = tempfile::tempdir().unwrap();
    let node = Node::open(config(other.path())).await.unwrap();
    let f = read(node, true).await;
    assert_eq!(
        decode_timed_batches(f.body).unwrap(),
        (vec![0; 3], want.into())
    );
}

/// Why: a tier class's events leave the node once the object store holds them, so nothing
/// else may drop them first: it takes an age limit and the node's object store, and
/// neither a byte limit nor compaction (each drops what the store does not hold yet), nor
/// the node's own age limit. A class that is not tiered is held to none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tier_class_takes_an_age_limit_and_a_store_and_nothing_that_drops_first() {
    let d = tempfile::tempdir().unwrap();
    let tier = StreamConfig {
        retention_ms: Some(60_000),
        tier: true,
        ..Default::default()
    };
    let o = format!("file://{}", d.path().join("store").display());
    let object_store: crate::tier::ObjectStoreConfig =
        serde_json::from_value(serde_json::json!({ "url": o })).unwrap();
    let config = |class: StreamConfig, store: bool| {
        let mut c = NodeConfig::single(0, "a", d.path().join("n"), "tok".into());
        // (a stream named, not a class: a compacted class is refused for that alone)
        c.streams.insert("s".into(), class);
        c.object_store = store.then(|| object_store.clone());
        c
    };
    let open =
        |c: NodeConfig| async move { Node::open(c).await.map(drop).map_err(|e| format!("{e:#}")) };
    let opens = |class: StreamConfig, store: bool| open(config(class, store));
    assert_eq!(opens(tier.clone(), true).await, Ok(()));
    // (nor with the node's own age limit, which drops what the store does not hold yet)
    let mut c = config(tier.clone(), true);
    c.retention_ms = Some(60_000);
    let e = open(c).await.unwrap_err();
    assert!(
        e.contains("object_store and the node's retention_ms"),
        "{e}"
    );
    // (a class that is not tiered, with none of it)
    assert_eq!(opens(StreamConfig::default(), false).await, Ok(()));
    let refused = [
        (
            StreamConfig {
                retention_ms: None,
                ..tier.clone()
            },
            true,
        ),
        (
            StreamConfig {
                retention_bytes: Some(1 << 20),
                ..tier.clone()
            },
            true,
        ),
        (
            StreamConfig {
                compacted: true,
                ..tier.clone()
            },
            true,
        ),
        (tier.clone(), false),
    ];
    for (class, store) in refused {
        let e = opens(class.clone(), store).await.unwrap_err();
        assert!(
            e.contains("tier: that takes retention_ms and the node's object_store"),
            "{class:?} {store}: {e}"
        );
    }
    // (how long the store keeps a stream it does not tier says nothing: refused, not
    // taken as said)
    let kept = StreamConfig {
        retention_ms: Some(60_000),
        remote_retention_ms: Some(60_000),
        ..Default::default()
    };
    let e = opens(kept, true).await.unwrap_err();
    assert!(e.contains("remote_retention_ms takes tier"), "{e}");
}

fn peer(id: u32) -> PeerConfig {
    PeerConfig {
        id,
        domain: format!("d{id}"),
        addr: format!("tcp://127.0.0.1:{}", 7000 + id).parse().unwrap(),
        group: None,
    }
}

/// Why: a node refused an id past 31 and more than 31 peers, its own and a peer's hello, which
/// its masks had no bit for. It takes any id a replicate can name (`HANDOFF` is its other bit)
/// and `MAX_NODES` nodes, and says which limit a config is past.
#[tokio::test]
async fn a_node_takes_ids_past_31_and_a_cluster_s_most_nodes() {
    let open = |id: u32, peers: u32| async move {
        let d = tempfile::tempdir().unwrap();
        let mut c = crate::test_util::single(id, "a", d.path().into(), "tok".into());
        c.peers = (1..=peers)
            .map(|i| PeerConfig {
                id: id - i,
                ..peer(0)
            })
            .collect();
        let opened = Node::open_with_as(c, Default::default(), true).await;
        opened.map(|n| (n, d)).map_err(|e| e.to_string())
    };
    open(HANDOFF - 1, 127).await.unwrap();
    let e = open(200, 128).await.err().unwrap();
    assert_eq!(e, "129 nodes: a cluster has at most 128");
    assert_eq!(
        open(HANDOFF, 0).await.err().unwrap(),
        format!("bad node id {HANDOFF}")
    );
}
