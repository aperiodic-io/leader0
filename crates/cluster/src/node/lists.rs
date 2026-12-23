//! Asking a peer which list of nodes it goes by, without its list when it is this node's own
//! (the ListPull model, crates/models/src/list_pull.rs).

use super::*;

/// The key an ask names a list by (rules `version`, `addrs`): a list an operator gave by its
/// `rank`, which covers its nodes' addresses. A config's (version 0) by `list_key`: each node's
/// names itself with no address, and no node ever goes by another's.
pub(super) fn ask_key(version: u64, nodes: &[Member], rules: &Rules) -> (u64, u64) {
    match version {
        0 => list_key(version, nodes, rules),
        _ => rank(version, nodes, rules),
    }
}

/// What a peer said of the list it goes by (`Node::ask_list`).
pub(super) struct Said {
    /// Its list, if it sent it; None: the one the ask named.
    list: Option<(u64, Vec<Member>, Rules)>,
    /// The list this node went by at the ask, which `PlacementSame` stands for: not the one it
    /// goes by as the answer comes (rule `asked`).
    asked: Arc<Members>,
    pub(super) settled: bool,
    pub(super) waits: Vec<u32>,
}

impl Said {
    /// None: not an answer to it (a peer of a version without lists, an error).
    fn of(r: ControlResp, asked: Arc<Members>) -> Option<Said> {
        let (list, settled, waits) = match r {
            ControlResp::Placement {
                version,
                nodes,
                rules,
                settled,
                waits,
            } => (Some((version, nodes, rules)), settled, waits),
            ControlResp::PlacementSame { settled, waits } => (None, settled, waits),
            _ => return None,
        };
        Some(Said {
            list,
            asked,
            settled,
            waits,
        })
    }

    pub(super) fn version(&self) -> u64 {
        self.list.as_ref().map_or(self.asked.version, |l| l.0)
    }

    pub(super) fn rules(&self) -> &Rules {
        self.list.as_ref().map_or(&self.asked.rules, |l| &l.2)
    }

    /// Its list's `list_key`.
    pub(super) fn key(&self) -> (u64, u64) {
        let of = |(v, n, r): &(u64, Vec<Member>, Rules)| list_key(*v, n, r);
        self.list.as_ref().map_or(self.asked.key, of)
    }

    /// Its list's `rank`.
    pub(super) fn rank(&self) -> (u64, u64) {
        let m = &self.asked;
        match &self.list {
            Some((v, n, r)) => rank(*v, n, r),
            None => rank(m.version, &m.nodes, &m.rules),
        }
    }

    /// Whether it goes by the list `m` or one that ranks above it (Placement rule `by_rank`). A
    /// config's list (version 0) is each node's own: any is as new.
    pub(super) fn as_new_as(&self, m: &Members) -> bool {
        m.version == 0 || self.rank() >= m.ask_key
    }

    /// The list it sent: one this node may not go by yet.
    pub(super) fn sent(self) -> Option<(u64, Vec<Member>, Rules)> {
        self.list
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// The list peer `p` goes by, asked with the one this node goes by, which a peer that goes
    /// by the same does not send back. None: no answer, or not one to this.
    pub(super) async fn ask_list(&self, p: &Peer) -> Option<Said> {
        let asked = self.members();
        let ask = Control::Placement {
            have: Some(asked.ask_key),
        };
        let f = self.peer_control(p, &ask).await.ok()?;
        let said = Said::of(serde_json::from_slice(&f.body).ok()?, asked)?;
        self.lists_pulled
            .fetch_add(said.list.is_some() as u64, Ordering::Relaxed);
        Some(said)
    }
}

/// A node against scripted and real peers, as the ListPull model's steps.
#[cfg(test)]
mod model_list_pull {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use tokio::io::AsyncWriteExt;
    use tokio::sync::mpsc;

    fn rules() -> Rules {
        Rules {
            scheme: PLACEMENT_SCHEME,
            target_copies: 2,
            copies: Default::default(),
            owned: Default::default(),
        }
    }

    /// A node whose one peer is the test: each control request it is sent comes out of the
    /// channel, answered with what the test gives back.
    type Asked = (Control, oneshot::Sender<ControlResp>);
    async fn scripted(dir: &std::path::Path) -> (Arc<Node>, Vec<Member>, mpsc::Receiver<Asked>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", dir.join("n"), "tok".into());
        let peer = Member {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}"),
        };
        c.peers = vec![peer.clone()];
        c.rpc_timeout_ms = 10_000;
        let me = Member {
            id: 0,
            domain: "a".into(),
            addr: "tcp://127.0.0.1:1".into(),
        };
        let (tx, rx) = mpsc::channel::<Asked>(1);
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let mut buf = BytesMut::new();
                while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                    let (kind, body) = if f.kind == Kind::Hello {
                        (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec())
                    } else {
                        let (to, answer) = oneshot::channel();
                        let c = serde_json::from_slice(&f.body).unwrap();
                        tx.send((c, to)).await.unwrap();
                        let r = answer.await.unwrap();
                        (Kind::ControlResp, serde_json::to_vec(&r).unwrap())
                    };
                    let mut out = BytesMut::new();
                    Frame::new(kind, f.req_id, body.into()).encode_into(&mut out);
                    s.write_all(&out).await.unwrap();
                }
            }
        });
        (Node::open(c).await.unwrap(), vec![me, peer], rx)
    }

    /// Why (Placement rule `by_rank`): a node settles once each peer goes by its very list or one
    /// that ranks above it, which of two lists of one version is one of them alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_settles_by_peers_on_its_very_list_or_one_that_ranks_above() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, mut asked) = scripted(d.path()).await;
        let mut other = nodes.clone();
        other[0].addr = "tcp://127.0.0.1:2".into();
        let mut lists = [nodes, other];
        lists.sort_by_key(|n| rank(1, n, &rules()));
        let [low, high] = lists;
        for (mine, peer_s, goes) in [(&low, &high, true), (&high, &low, false)] {
            assert!(node.adopt_list(1, mine.clone(), rules()).await.unwrap());
            let going = {
                let node = node.clone();
                tokio::spawn(async move { node.peers_go_by(&node.members()).await.is_some() })
            };
            let (_, answer) = asked.recv().await.unwrap();
            let said = ControlResp::Placement {
                version: 1,
                nodes: peer_s.clone(),
                rules: rules(),
                settled: true,
                waits: vec![],
            };
            answer.send(said).unwrap_or_else(|_| panic!("no one waits"));
            assert_eq!(going.await.unwrap(), goes);
        }
    }

    /// Why (rule `asked`): a peer's "the same" is of the list the ask named. This node took a
    /// newer one while the answer was on its way: read as that one, the peer would count as
    /// going by a list it never heard of, and the node would settle, and acknowledge by the
    /// new list alone, while the peer still answers readers by the old.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_same_is_the_list_asked_with_not_the_one_adopted_since() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, mut asked) = scripted(d.path()).await;
        assert!(node.adopt_list(1, nodes.clone(), rules()).await.unwrap());
        let newer = Members::new(
            &node.local.cfg,
            2,
            nodes.clone(),
            rules(),
            &node.members().peers,
        );
        let newer = newer.unwrap();
        let going = {
            let node = node.clone();
            tokio::spawn(async move { node.peers_go_by(&newer).await.is_some() })
        };
        let (ask, answer) = asked.recv().await.unwrap();
        let have = ask_key(1, &nodes, &rules());
        assert!(
            matches!(ask, Control::Placement { have: Some(h) } if h == have),
            "{ask:?}"
        );
        assert!(node.adopt_list(2, nodes, rules()).await.unwrap());
        let same = ControlResp::PlacementSame {
            settled: true,
            waits: vec![],
        };
        answer.send(same).unwrap_or_else(|_| panic!("no one waits"));
        assert!(!going.await.unwrap(), "the peer goes by list 1");
        assert_eq!(*node.settle_waits.lock(), Some(1));
    }

    /// Why: a peer of the release before answers its list to any ask, and one that answers
    /// something else says nothing of its list (`heard_list` must not keep what it said last).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_whole_list_is_read_as_one_and_another_answer_as_none() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, mut asked) = scripted(d.path()).await;
        let p = node.members().peers[0].clone();
        let answers = [
            ControlResp::Placement {
                version: 3,
                nodes: nodes.clone(),
                rules: rules(),
                settled: true,
                waits: vec![1],
            },
            ControlResp::PlacementSame {
                settled: false,
                waits: vec![0],
            },
            ControlResp::Committed,
        ];
        tokio::spawn(async move {
            for r in answers {
                let _ = asked.recv().await.unwrap().1.send(r);
            }
        });
        let said = node.ask_list(&p).await.unwrap();
        assert_eq!(
            (said.version(), said.settled, &said.waits[..]),
            (3, true, &[1][..])
        );
        assert_eq!(said.key(), list_key(3, &nodes, &rules()));
        assert_eq!(said.rank(), rank(3, &nodes, &rules()));
        assert_eq!(said.rules(), &rules());
        assert_eq!(said.sent(), Some((3, nodes, rules())));
        let m = node.members();
        let said = node.ask_list(&p).await.unwrap();
        assert_eq!(
            (said.version(), said.settled, &said.waits[..]),
            (0, false, &[0][..])
        );
        assert_eq!((said.key(), said.rules()), (m.key, &m.rules));
        assert_eq!(said.rank(), rank(0, &m.nodes, &m.rules));
        assert_eq!(said.sent(), None);
        assert!(node.ask_list(&p).await.is_none());
        assert_eq!(node.lists_pulled.load(Ordering::Relaxed), 1);
    }

    /// Why: the leader replaces a node by what its probes heard (`replacement`): each peer's list
    /// by its rank, whether it settled and what it waits for. A peer that answers "the same" goes
    /// by the list the probe named, one that sent another list has it adopted, and one that gave
    /// no answer has missed a probe and is known by what it said last.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_probe_hears_what_a_peer_goes_by_whether_it_sends_it_or_says_the_same() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, mut asked) = scripted(d.path()).await;
        let answers = [
            ControlResp::Placement {
                version: 3,
                nodes: nodes.clone(),
                rules: rules(),
                settled: false,
                waits: vec![0, 1, 40],
            },
            ControlResp::PlacementSame {
                settled: true,
                waits: vec![],
            },
            ControlResp::Committed,
        ];
        tokio::spawn(async move {
            for r in answers {
                let _ = asked.recv().await.unwrap().1.send(r);
            }
        });
        let list = rank(3, &nodes, &rules());
        for want in [(false, &[0, 1, 40][..], 0), (true, &[], 0), (true, &[], 1)] {
            let before = crate::clock::now();
            node.probe().await;
            assert_eq!(node.members().version, 3);
            let h = node.heard.lock()[&1].clone();
            let waits: Vec<_> = h.waits.into_iter().collect();
            assert_eq!((h.settled, &waits[..], h.missed), want);
            assert_eq!(h.list, list);
            assert_eq!(h.at >= before, h.missed == 0, "when it last answered");
        }
    }

    /// Why (`Missed`, and what the ask is for): every node asks every peer every pass, so a
    /// list sent whole each time is n lists of n nodes a pass at each node. Two nodes on one
    /// list send none; a list one of them alone was given reaches the other at its next pass,
    /// whatever it changed: its version alone, or a node's address under the same version.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_brings_a_peer_s_list_only_when_it_is_another() {
        let d = tempfile::tempdir().unwrap();
        let ls: Vec<_> = (0..2)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let mut nodes: Vec<Member> = (ls.iter().enumerate())
            .map(|(i, l)| Member {
                id: i as u32,
                domain: format!("d{i}"),
                addr: format!("tcp://{}", l.local_addr().unwrap()),
            })
            .collect();
        let mut up: Vec<Arc<Node>> = vec![];
        for (i, l) in ls.into_iter().enumerate() {
            let dir = d.path().join(format!("n{i}"));
            let mut c =
                leader0_node::test_util::single(i as u32, &format!("d{i}"), dir, "t".into());
            // (on every local address: the list moves node 1 to another below)
            let port = l.local_addr().unwrap().port();
            c.listen_tcp = Some(([0, 0, 0, 0], port).into());
            c.peers = vec![nodes[1 - i].clone()];
            c.target_copies = 2;
            c.segment_size = 1 << 20;
            drop(l);
            let n = Node::open(c).await.unwrap();
            n.spawn_listeners().await.unwrap();
            up.push(n);
        }
        let pulled = || up[0].lists_pulled.load(Ordering::Relaxed);
        for n in &up {
            assert!(n.look(true).await);
        }
        // (their configs' lists: the same nodes, each naming itself with no address)
        for _ in 0..3 {
            let (_, errors) = up[0].repair_pass().await;
            assert!(errors.is_empty(), "{errors:?}");
        }
        assert_eq!(pulled(), 0, "the same list, sent whole");
        assert!(
            up[0].config_agrees(),
            "it heard its peer's list all the same"
        );
        let mut want = 0;
        for (version, moved) in [(1, false), (2, false), (2, true)] {
            // (of two lists of one version the higher `rank` wins: an address that ranks above)
            if moved {
                let (id, was) = (1, rank(2, &nodes, &rules()));
                let at = nodes[id].addr.clone();
                let port = at.rsplit(':').next().unwrap();
                nodes[id].addr = (0..1 << 16)
                    .map(|i| format!("tcp://127.1.{}.{}:{port}", i >> 8, i & 255))
                    .find(|a| {
                        let mut n = nodes.clone();
                        n[id].addr = a.clone();
                        *a != at && rank(2, &n, &rules()) > was
                    })
                    .unwrap();
            }
            assert!(
                up[1]
                    .adopt_list(version, nodes.clone(), rules())
                    .await
                    .unwrap()
            );
            want += 1;
            for _ in 0..2 {
                let (_, errors) = up[0].repair_pass().await;
                assert!(errors.is_empty(), "{errors:?}");
                assert_eq!(up[0].members().nodes, nodes, "version {version}");
                assert_eq!(up[0].members().version, version);
                assert_eq!(pulled(), want, "version {version}, moved {moved}");
            }
        }
        let m = up[0].local.metrics();
        assert!(
            m.contains(&format!("\nleader0_lists_pulled_total {want}\n")),
            "{m}"
        );
        for n in up {
            n.shutdown().await;
        }
    }
}
