//! The node's addon hook (`leader0_node::addon`), the type parameter of `LocalNode<A>`, with a
//! toy addon: each hook is called where a class that sets the reserved field or a request asks for it,
//! and a plain stream's path calls none.

mod props_addon {
    use anyhow::Result;
    use bytes::Bytes;
    use leader0_node::addon::{Addon, Cut};
    use leader0_node::node::{Ident, LocalNode, NodeConfig, StreamConfig};
    use leader0_node::owner::ForkHost;
    use leader0_node::proto::*;
    use leader0_node::store::Store;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    /// What the toy addon was asked, by hook.
    #[derive(Default)]
    struct Calls {
        check: AtomicUsize,
        refuses: AtomicUsize,
        orphan: AtomicUsize,
        trim: AtomicUsize,
        cut: AtomicUsize,
    }

    static CALLS: Calls = Calls {
        check: AtomicUsize::new(0),
        refuses: AtomicUsize::new(0),
        orphan: AtomicUsize::new(0),
        trim: AtomicUsize::new(0),
        cut: AtomicUsize::new(0),
    };

    /// A fork the toy refuses, with the length it says.
    #[derive(Debug)]
    struct Past(u64);
    impl std::fmt::Display for Past {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "past the end: {}", self.0)
        }
    }
    impl std::error::Error for Past {}

    /// Refuses an event "no", calls every batch whose first event is "lost" an orphan, reads
    /// back an event as its sequence number, says event 9 is gone, and refuses a fork past 3.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    struct Toy;

    type Node = LocalNode<Toy>;

    impl Addon for Toy {
        const ON: bool = true;
        #[cfg(feature = "export")]
        type Export = leader0_node::export::NoExt;
        fn check(cfg: &NodeConfig) -> Result<()> {
            CALLS.check.fetch_add(1, Relaxed);
            anyhow::ensure!(!cfg.streams.contains_key("bad/*"), "toy: bad/*");
            Ok(())
        }
        fn refuses(_: &Node, batch: &Bytes, _: u64) -> Option<&'static str> {
            CALLS.refuses.fetch_add(1, Relaxed);
            let b = Batch::parse(batch.clone()).ok()?;
            b.events()
                .any(|e| &e.payload[..] == b"no")
                .then_some("toy: no")
        }
        fn orphan(_: &Node, b: &Batch) -> bool {
            CALLS.orphan.fetch_add(1, Relaxed);
            b.events().next().is_some_and(|e| &e.payload[..] == b"lost")
        }
        fn trim(_: &Store, _: &str, _: u64, _: u64) -> usize {
            CALLS.trim.fetch_add(1, Relaxed);
            0
        }
        fn cut(_: &Node, _: Cut<'_>) -> usize {
            CALLS.cut.fetch_add(1, Relaxed);
            0
        }
        async fn read_event(_: &Node, _: &LogId, seq: u64) -> Result<Result<Vec<u8>, bool>> {
            Ok(if seq == 9 {
                Err(true)
            } else {
                Ok(seq.to_string().into())
            })
        }
        async fn fork<H: ForkHost>(
            host: &H,
            from: &str,
            at: u64,
            to: &str,
            epoch: u64,
        ) -> Result<(Option<H::Owner>, u64)> {
            anyhow::ensure!(at <= 3, Past(3));
            if at < 3 {
                // (what an addon's fork has of Core's: a stream's copies and their batches,
                // the owner it takes over, its appends and length, and a read)
                let copies = host.copies(from).await?;
                let c = leader0_node::owner::best(&copies).expect("a copy").clone();
                anyhow::ensure!(leader0_node::owner::from_zero(&c.log) && c.held >= at);
                let (epoch_of, end) = leader0_node::owner::run_of(&c.log, 0);
                let run = (epoch_of, 0, end.min(at));
                let got = host.fetch_log(c.node, from, run, 1 << 20).await?;
                let mut o = host.takeover(to, epoch).await?;
                let mut copied = 0;
                for e in got.iter().flat_map(|b| b.events()) {
                    let next = host.append(&mut o, &[(1, &e.payload[..])]).await?;
                    anyhow::ensure!(host.next_seq(&o) == next + 1, "after {next}");
                    copied += e.payload.len() as u64;
                }
                let c = Control::ReadCursor {
                    stream: to.into(),
                    cursor: Default::default(),
                    max_bytes: 1 << 20,
                    times: false,
                };
                let f = host.read(&c).await?;
                anyhow::ensure!(f.kind == Kind::Batches, "{:?}", f.kind);
                return Ok((Some(o), copied));
            }
            Ok((None, 0))
        }
        fn fork_refused(e: &anyhow::Error) -> Option<(OwnerCode, u64)> {
            e.downcast_ref::<Past>()
                .map(|p| (OwnerCode::BeyondEnd, p.0))
        }
    }

    fn config(dir: &tempfile::TempDir, streams: &[(&str, StreamConfig)]) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
        c.segment_size = 16 << 10;
        for (k, s) in streams {
            c.streams.insert(k.to_string(), s.clone());
        }
        c
    }

    fn flagged() -> StreamConfig {
        StreamConfig {
            retention_ms: Some(60_000),
            extents: true,
            ..Default::default()
        }
    }

    fn log(stream: &str) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        }
    }

    async fn ask(node: &Arc<Node>, kind: Kind, body: Bytes) -> Frame {
        node.handle(Frame::new(kind, 1, body), Ident::Client)
            .await
            .unwrap()
    }

    async fn append(node: &Arc<Node>, stream: &str, seq: u64, payload: &[u8]) -> bool {
        let b = Batch::encode(&log(stream), seq, &[(seq, payload)]).unwrap();
        let f = ask(node, Kind::Append, encode_append(1, &b)).await;
        parse_frame_ack(&f).unwrap().is_success()
    }

    /// Why: a flagged class is the addon's (a build's own class): its
    /// config, appends, copies and retention are the addon's say, and a plain stream's are
    /// never asked of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_flagged_class_is_the_addon_s_and_a_plain_one_never_asks_it() {
        let d = tempfile::tempdir().unwrap();
        let bad = config(&d, &[("bad/*", flagged())]);
        let e = Node::open_as(bad).await.err().unwrap().to_string();
        assert!(e.contains("toy: bad/*"), "{e}");
        let d = tempfile::tempdir().unwrap();
        let other = StreamConfig {
            retention_ms: Some(60_000),
            ..Default::default()
        };
        let node = Node::open_as(config(&d, &[("f/*", flagged()), ("c/*", other)]))
            .await
            .unwrap();
        assert!(CALLS.check.load(Relaxed) >= 2, "checked at each start");
        let refused = CALLS.refuses.load(Relaxed);
        assert!(append(&node, "plain", 0, b"no").await, "a plain stream's");
        assert!(append(&node, "c/s", 0, b"no").await, "another class's");
        assert!(!node.orphan(
            &Batch::parse(Batch::encode(&log("plain"), 0, &[(0, &b"lost"[..])]).unwrap()).unwrap()
        ));
        assert_eq!(
            CALLS.refuses.load(Relaxed),
            refused,
            "a plain append asks nothing"
        );
        assert!(append(&node, "f/s", 0, b"yes").await);
        assert!(
            !append(&node, "f/s", 1, b"no").await,
            "the addon refuses it"
        );
        assert!(CALLS.refuses.load(Relaxed) >= refused + 2);
        let lost = Batch::encode(&log("f/s"), 1, &[(1, &b"lost"[..])]).unwrap();
        assert!(node.orphan(&Batch::parse(lost).unwrap()));
        assert!(CALLS.orphan.load(Relaxed) >= 1);
        let trims = CALLS.trim.load(Relaxed);
        node.apply_retention_at(leader0_node::store::now_ms() + 120_000)
            .await
            .unwrap();
        assert!(
            CALLS.trim.load(Relaxed) > trims,
            "the flagged stream's age is the addon's"
        );
    }

    /// Why: the size bound cuts a flagged stream by the addon's rule (one keeps whole
    /// units), never by the plain cut, which would cut it anywhere.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_bound_cuts_a_flagged_stream_by_the_addon() {
        let d = tempfile::tempdir().unwrap();
        let class = StreamConfig {
            retention_ms: Some(1 << 40),
            extents: true,
            ..Default::default()
        };
        let mut c = config(&d, &[("f/*", class)]);
        (c.retention_bytes, c.copy_ratio) = (Some(64 << 10), Some(1.0));
        let node = Node::open_as(c).await.unwrap();
        let cuts = CALLS.cut.load(Relaxed);
        for i in 0..300u64 {
            let e = vec![1u8; 1_000];
            let b = Batch::encode(&log("f/s"), i, &[(i, &e[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.apply_retention().await.unwrap();
        assert!(CALLS.cut.load(Relaxed) > cuts, "the bound asked the addon");
        assert_eq!(
            node.store.ids(&log("f/s"), 0, 1 << 20).unwrap().len(),
            300,
            "and cut none"
        );
    }

    /// Why: an event read and a fork are decoded by every build and served by the addon: its
    /// answers reach the client as they are, a fork's refusal by the code it gives.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_read_and_a_fork_are_the_addon_s() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open_as(config(&d, &[])).await.unwrap();
        let read = |seq| {
            let c = Control::ReadEvent { log: log("s"), seq };
            Bytes::from(serde_json::to_vec(&c).unwrap())
        };
        let f = ask(&node, Kind::Control, read(4)).await;
        assert_eq!((f.kind, &f.body[..]), (Kind::Batches, &b"4"[..]));
        let f = ask(&node, Kind::Control, read(9)).await;
        let r: ControlResp = serde_json::from_slice(&f.body).unwrap();
        assert!(matches!(r, ControlResp::Event { gone: true }), "{r:?}");
        // (the node alone's owners, through its door, and the coordinator's on the same node)
        for to in ["b", "c"] {
            let ask = async |req: OwnerReq, tail: Bytes| {
                let body = match to {
                    "b" => {
                        ask(&node, Kind::Owner, encode_owner(&req, &tail))
                            .await
                            .body
                    }
                    _ => leader0_node::owner::serve(&node, req, tail).await,
                };
                decode_owner::<OwnerResp>(&body).unwrap().0
            };
            let from = format!("from-{to}");
            let (stream, epoch) = (from.clone(), 1);
            let r = ask(OwnerReq::Claim { stream, epoch }, Bytes::new()).await;
            assert!(matches!(r, OwnerResp::Claimed { len: 0, .. }), "{r:?}");
            let append = |stream: &str, seq: u64, p: &'static [u8]| {
                let log = LogId {
                    stream: stream.into(),
                    writer: OWNER.into(),
                    epoch,
                };
                let req = OwnerReq::Append {
                    stream: stream.into(),
                    epoch,
                    expect: Some(seq),
                    ckpt: false,
                    told: true,
                };
                (req, Batch::encode(&log, seq, &[(1, p)]).unwrap())
            };
            let (req, b) = append(&from, 0, b"forked");
            let r = ask(req, b).await;
            assert!(matches!(r, OwnerResp::Stored { seq: 0 }), "{r:?}");
            let fork = |at| OwnerReq::Fork {
                from: from.clone(),
                at,
                to: to.into(),
                epoch,
            };
            let r = ask(fork(5), Bytes::new()).await;
            let refused = matches!(
                r,
                OwnerResp::Refused {
                    code: OwnerCode::BeyondEnd,
                    at: 3,
                    ..
                }
            );
            assert!(refused, "{r:?}");
            let (req, b) = append(&from, 1, b"on");
            let r = ask(req, b).await;
            assert!(matches!(r, OwnerResp::Stored { seq: 1 }), "{r:?}");
            let r = ask(fork(2), Bytes::new()).await;
            assert!(
                matches!(
                    r,
                    OwnerResp::Forked {
                        whole: false,
                        epoch: 1,
                        len: 2,
                        bytes: 8,
                    }
                ),
                "{r:?}"
            );
            // (the fork's owner is held where a claim's is: its next event goes on)
            let (req, b) = append(to, 2, b"own");
            let r = ask(req, b).await;
            assert!(matches!(r, OwnerResp::Stored { seq: 2 }), "{r:?}");
            let r = ask(fork(3), Bytes::new()).await;
            assert!(
                matches!(
                    r,
                    OwnerResp::Forked {
                        whole: true,
                        epoch: 0,
                        len: 4,
                        bytes: 0,
                    }
                ),
                "{r:?}"
            );
        }
    }
}
