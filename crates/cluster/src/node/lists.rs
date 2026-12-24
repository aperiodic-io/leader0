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

/// A list, and the one before it.
type Whole = (u64, Vec<Member>, Rules, Option<Box<Listed>>);

/// What a peer said of the list it goes by (`Node::ask_list`).
pub(super) struct Said {
    /// Its list, if it sent it or the one before it; None: the one the ask named, and no more.
    list: Option<Whole>,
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
                before,
                ..
            } => (Some((version, nodes, rules, before)), settled, waits),
            ControlResp::PlacementSame {
                settled,
                waits,
                before,
            } => {
                let m = &asked;
                let list = before.map(|b| (m.version, m.nodes.clone(), m.rules.clone(), Some(b)));
                (list, settled, waits)
            }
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
        let of = |(v, n, r, _): &Whole| list_key(*v, n, r);
        self.list.as_ref().map_or(self.asked.key, of)
    }

    /// Its list's `rank`.
    pub(super) fn rank(&self) -> (u64, u64) {
        let m = &self.asked;
        match &self.list {
            Some((v, n, r, _)) => rank(*v, n, r),
            None => rank(m.version, &m.nodes, &m.rules),
        }
    }

    /// Whether it goes by the list `m` or one that ranks above it (Placement rule `by_rank`). A
    /// config's list (version 0) is each node's own: any is as new.
    pub(super) fn as_new_as(&self, m: &Members) -> bool {
        m.version == 0 || self.rank() >= m.ask_key
    }

    /// The list it sent: one this node may not go by yet.
    pub(super) fn sent(self) -> Option<Whole> {
        self.list
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// The list peer `p` goes by, asked with the one this node goes by, which a peer that goes
    /// by the same does not send back; and, while this node has not settled, with the last it went
    /// by, for which that peer sends the list before if it is another (rule `before`: in the one
    /// answer, as a peer asked again may be gone). None: no answer, or not one to this.
    pub(super) async fn ask_list(&self, p: &Peer) -> Option<Said> {
        let asked = self.members();
        let ask = Control::Placement {
            have: Some(asked.ask_key),
            last: self.since.lock().last().map(key_of),
        };
        let f = self.peer_control(p, &ask).await.ok()?;
        let r = serde_json::from_slice(&f.body).ok()?;
        let whole = matches!(r, ControlResp::Placement { .. });
        self.lists_pulled.fetch_add(whole as u64, Ordering::Relaxed);
        let said = Said::of(r, asked)?;
        // (`before_ended`)
        match said.settled {
            true => self.settled_by.lock().insert(p.cfg.id, said.key()),
            false => self.settled_by.lock().remove(&p.cfg.id),
        };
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
            zones: false,
            groups: vec![],
            scheme: PLACEMENT_SCHEME,
            target_copies: 2,
            copies: Default::default(),
            owned: Default::default(),
            keys: Default::default(),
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
            group: None,
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}"),
        };
        c.peers = vec![peer.clone()];
        c.rpc_timeout_ms = 10_000;
        let me = Member {
            group: None,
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
        assert!(node.adopt_list(1, low.clone(), rules()).await.unwrap());
        // (told of the one above it goes by that one, and the next pass settles)
        for (peer_s, goes) in [(&high, false), (&low, false), (&high, true)] {
            let going = {
                let node = node.clone();
                tokio::spawn(async move { node.peers_go_by(&node.members()).await.is_some() })
            };
            let (_, answer) = asked.recv().await.unwrap();
            let said = ControlResp::Placement {
                before: None,
                logged: None,
                version: 1,
                nodes: peer_s.clone(),
                rules: rules(),
                settled: true,
                waits: vec![],
            };
            answer.send(said).unwrap_or_else(|_| panic!("no one waits"));
            assert_eq!(going.await.unwrap(), goes);
            assert_eq!(node.members().ask_key, rank(1, &high, &rules()));
            assert_eq!(*node.settle_waits.lock(), (!goes).then_some(1));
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
        let p = node.members().peers[0].clone();
        let asks = {
            let node = node.clone();
            tokio::spawn(async move { node.ask_list(&p).await })
        };
        let (ask, answer) = asked.recv().await.unwrap();
        let have = ask_key(1, &nodes, &rules());
        assert!(
            matches!(ask, Control::Placement { have: Some(h), .. } if h == have),
            "{ask:?}"
        );
        assert!(node.adopt_list(2, nodes, rules()).await.unwrap());
        let same = ControlResp::PlacementSame {
            before: None,
            settled: true,
            waits: vec![],
        };
        answer.send(same).unwrap_or_else(|_| panic!("no one waits"));
        let said = asks.await.unwrap().expect("an answer");
        assert_eq!(said.version(), 1, "the peer goes by list 1");
        assert!(!said.as_new_as(&node.members()));
    }

    /// Why (ListChange rule `checks_first`): a read that found nothing is read again if the node
    /// goes by another list than as it began, one of the same nodes too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_s_list_key_is_another_by_each_list() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, _asked) = scripted(d.path()).await;
        let mut keys = vec![leader0_node::node::ext::Ext::list_key(&*node)];
        for version in [1, 2] {
            assert!(
                node.adopt_list(version, nodes.clone(), rules())
                    .await
                    .unwrap()
            );
            keys.push(leader0_node::node::ext::Ext::list_key(&*node));
        }
        assert!(keys.is_sorted_by(|a, b| a < b), "{keys:?}");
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
                before: None,
                version: 3,
                nodes: nodes.clone(),
                rules: rules(),
                settled: true,
                waits: vec![1],
                logged: None,
            },
            ControlResp::PlacementSame {
                before: None,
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
        assert_eq!(said.sent(), Some((3, nodes, rules(), None)));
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

    /// Why (rule `before`): a node given its list without the one before it, which it skipped,
    /// settles without that one's nodes unless a peer on the same list says it. The settle's own
    /// ask may be the only one that peer answers: its list left it out, and it is stopped. So what
    /// it says is taken then, and the settle does not go on: that list's nodes are asked first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_settle_waits_for_the_list_before_that_a_peer_on_the_same_says() {
        for left_out in [false, true] {
            let d = tempfile::tempdir().unwrap();
            let (node, nodes, mut asked) = scripted(d.path()).await;
            let now = match left_out {
                true => nodes[..1].to_vec(),
                false => nodes.clone(),
            };
            for (version, nodes) in [(2, &nodes), (5, &now)] {
                let took = node.adopt_list(version, nodes.clone(), rules()).await;
                assert!(took.unwrap());
            }
            let skipped = Listed {
                version: 4,
                nodes: nodes[1..].to_vec(),
                rules: rules(),
            };
            let (went, key) = (list_key(2, &nodes, &rules()), key_of(&skipped));
            let have = ask_key(5, &now, &rules());
            let before = Box::new(skipped.clone());
            let peer = tokio::spawn(async move {
                for (last, before) in [(went, Some(before)), (key, None)] {
                    let (ask, answer) = asked.recv().await.unwrap();
                    let want = matches!(ask, Control::Placement { have: Some(h), last: Some(l) } if (h, l) == (have, last));
                    assert!(want, "{ask:?}");
                    let same = ControlResp::PlacementSame {
                        settled: false,
                        waits: vec![],
                        before,
                    };
                    assert!(answer.send(same).is_ok());
                }
            });
            assert!(node.peers_go_by(&node.members()).await.is_none(), "went on");
            assert_eq!(*node.settle_waits.lock(), Some(1));
            assert_eq!(node.since.lock().last(), Some(&skipped));
            let heard = node.peers_go_by(&node.members()).await.expect("all heard");
            assert_eq!(heard.len(), left_out as usize);
            assert!(heard.iter().all(|(_, answered)| *answered));
            peer.await.unwrap();
            assert_eq!(node.lists_pulled.load(Ordering::Relaxed), 0, "none whole");
        }
    }

    /// Why: a node sends the list before only to one that may lack it: not to a settled one, whose
    /// every pass would bring a list again, nor to one that has it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_list_before_is_sent_to_a_node_that_went_by_another() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, _asked) = scripted(d.path()).await;
        for version in [2, 5] {
            let took = node.adopt_list(version, nodes.clone(), rules()).await;
            assert!(took.unwrap());
        }
        let have = Some(ask_key(5, &nodes, &rules()));
        let before = Listed {
            version: 2,
            nodes: nodes.clone(),
            rules: rules(),
        };
        let its = key_of(&before);
        for (last, want) in [
            (None, None),
            (Some(its), None),
            (Some((1, 7)), Some(&before)),
        ] {
            let ask = Control::Placement { have, last };
            match node.control_cluster(ask, Ident::Peer(0, 0)).await.unwrap() {
                ControlResp::PlacementSame { before, .. } => {
                    assert_eq!(before.as_deref(), want, "{last:?}")
                }
                r => panic!("{r:?}"),
            }
        }
    }

    /// Why (rule `newest`): a node says which list was before its own to one that skipped it. A
    /// peer that skipped it too names an older one: a node that went by the newer says that one
    /// all the same, or the asker never hears of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_names_the_newest_list_before_its_own_it_knows_of() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, _asked) = scripted(d.path()).await;
        let named = || node.members().before.as_deref().map(|b| b.version);
        // (two lists of version 7, in the order the node takes them: by a hash of them, which
        // the peer's port is in)
        let mut other = nodes.clone();
        other[1].domain = "other".into();
        let mut both = [nodes.clone(), other];
        both.sort_by_key(|n| rank(7, n, &rules()));
        let [nodes, newer] = both;
        for (version, before, want) in [
            // (from its config's list, which is before none)
            (1, None, None),
            (3, None, Some(1)),
            (4, Some(2), Some(3)),
            (7, Some(6), Some(6)),
        ] {
            let of = |version| Listed {
                version,
                nodes: nodes.clone(),
                rules: rules(),
            };
            let before = before.map(|v| Box::new(of(v)));
            let took = node.adopt_after(version, nodes.clone(), rules(), before);
            assert!(took.await.unwrap());
            assert_eq!(named(), want, "on list {version}");
        }
        // (another list of version 7 was not before this one: what was before that was)
        assert!(node.adopt_list(7, newer, rules()).await.unwrap());
        assert_eq!(named(), Some(6));
    }

    /// Why (OwnedConfig rule `skip_learns`): two lists given one version at once, the controller's
    /// without the one before and an operator's with it, reach a node that was down for that one.
    /// The first is as new as the second, and says nothing of what the node skipped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_skipped_counts_though_another_of_the_newest_version_came_first() {
        let d = tempfile::tempdir().unwrap();
        let (node, nodes, _asked) = scripted(d.path()).await;
        assert!(node.adopt_list(2, nodes.clone(), rules()).await.unwrap());
        let renamed = (0..99).map(|i| {
            let mut other = nodes.clone();
            other[1].domain = format!("b{i}");
            other
        });
        let mut both: Vec<_> = renamed.take(2).collect();
        both.sort_by_key(|n| rank(5, n, &rules()));
        assert!(node.adopt_list(5, both[0].clone(), rules()).await.unwrap());
        let skipped = Listed {
            version: 4,
            nodes: nodes[1..].to_vec(),
            rules: rules(),
        };
        let before = Some(Box::new(skipped.clone()));
        let took = node.adopt_after(5, both[1].clone(), rules(), before.clone());
        assert!(took.await.unwrap());
        let since = || node.since.lock().clone();
        assert_eq!(since().last(), Some(&skipped));
        // (once)
        let had = since();
        let took = node.adopt_after(5, both[1].clone(), rules(), before);
        assert!(!took.await.unwrap());
        assert_eq!(since(), had);
    }

    /// Why: a list is the same whatever the order of its nodes (`rank`, `cli::goes_by`): a peer
    /// given it in another order says "the same", and what it sends then is this node's list, of
    /// which it learns the one before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_list_before_is_learnt_from_the_same_list_in_another_order() {
        let d = tempfile::tempdir().unwrap();
        let (node, mut nodes, _asked) = scripted(d.path()).await;
        for version in [2, 5] {
            let took = node.adopt_list(version, nodes.clone(), rules()).await;
            assert!(took.unwrap());
        }
        let skipped = Listed {
            version: 4,
            nodes: nodes[1..].to_vec(),
            rules: rules(),
        };
        nodes.reverse();
        let before = Some(Box::new(skipped.clone()));
        let took = node.adopt_after(5, nodes, rules(), before).await;
        assert!(!took.unwrap(), "the list it goes by");
        assert_eq!(node.since.lock().last(), Some(&skipped));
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
                before: None,
                version: 3,
                nodes: nodes.clone(),
                rules: rules(),
                settled: false,
                waits: vec![0, 1, 40],
                logged: None,
            },
            ControlResp::PlacementSame {
                before: None,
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
                group: None,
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
