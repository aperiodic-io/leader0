//! The streams of every node (`LocalNode::streams`), whole or an error while the list of nodes
//! changes too (the ListStreams model, crates/models/src/list_streams.rs).

use super::*;
use crate::proto::{Heard, PageOf};

/// The key a list is named by (`lists::ask_key`).
pub(super) fn key(l: &Listed) -> (u64, u64) {
    lists::ask_key(l.version, &l.nodes, &l.rules)
}

/// How many nodes a stream a client was told is stored is sure to be on by this list: a stream
/// is placed on one node of as many failure domains as it has copies, and a batch is
/// acknowledged on two of them (`delete_stream` counts the same).
fn sure_on(l: &Listed) -> usize {
    let domains: BTreeSet<&str> = l.nodes.iter().map(|n| n.domain.as_str()).collect();
    let copies = (l.rules.copies.values().copied())
        .chain([l.rules.target_copies])
        .min()
        .expect("target_copies") as usize;
    copies.min(domains.len()).clamp(1, 2)
}

type Page = (Vec<String>, bool);

/// Those of `more` that `lists` does not have.
fn add(lists: &mut Vec<Listed>, more: Vec<Listed>) {
    for l in more {
        if lists.iter().all(|k| key(k) != key(&l)) {
            lists.push(l);
        }
    }
}

/// A node's page, and whose it is, if that is what it answered.
fn page_in(r: ControlResp) -> Option<(Page, PageOf)> {
    match r {
        ControlResp::Streams {
            names, more, of, ..
        } => Some(((names, more), of?)),
        _ => None,
    }
}

/// What a page of the streams has heard so far, asked in rounds of every node.
#[derive(Default)]
struct Listing {
    /// The lists a node goes by (rules `earlier` and `named`).
    lists: Vec<Listed>,
    /// Those a node settled from: their nodes are asked, and their silence is no error, as they
    /// may be gone since (rule `before`).
    before: Vec<Listed>,
    /// This round's nodes asked, at which address, and whether each answered there.
    asked: BTreeMap<(u32, String), bool>,
    rounds: usize,
    pages: Vec<Page>,
    /// The nodes that did not answer in a round, by whichever list (rule `says_silent`): a stream
    /// acknowledged on one node may be on them alone.
    silent: BTreeSet<u32>,
}

impl Listing {
    /// Node `id`, asked at `addr`, answered (its page, and whose it is), or did not: a page of
    /// another node, which has the address now, is no word of what `id` holds.
    fn hears(&mut self, id: u32, addr: &str, answer: Option<(Page, PageOf)>) {
        let its = answer.as_ref().is_some_and(|(_, of)| of.node == id);
        self.asked.insert((id, addr.into()), its);
        let Some((page, of)) = answer else { return };
        self.pages.push(page);
        add(&mut self.lists, of.lists);
        add(&mut self.before, of.before.into_iter().collect());
    }

    /// Whether the list of nodes is changing, as far as heard: the nodes asked from now on name
    /// the list they settled from too (rule `before`).
    fn changing(&self) -> bool {
        self.lists.len() > 1
    }

    /// The nodes to ask next this round, all at once: those left of any list, at each address one
    /// gave them (a config names its own node with none: that node named the list, so it was
    /// asked). None: the round is over.
    fn to_ask(&self, me: u32) -> Vec<Member> {
        let nodes = (self.lists.iter().chain(&self.before)).flat_map(|l| &l.nodes);
        let asked = |n: &Member| self.asked.contains_key(&(n.id, n.addr.clone()));
        let left = nodes.filter(|n| n.id != me && !n.addr.is_empty() && !asked(n));
        let left: BTreeMap<_, _> = left.map(|n| ((n.id, &n.addr), n)).collect();
        left.into_values().cloned().collect()
    }

    /// Every node of the round was asked: whether the pages are the whole answer, or another
    /// round is to come. An error if a stream may be on silent nodes alone, by any of the lists
    /// (rule `each_list`) that a node goes by, of the newest two versions: all nodes but one have
    /// settled from an older one, which may name nodes long gone. As many rounds as lists (rule
    /// `rounds`; two of one version are two), the configs' for one: they place nothing a newer one
    /// moves (Placement rule `config_unsettled`).
    fn round_ends(&mut self) -> Result<bool> {
        let answered: BTreeSet<u32> = (self.asked.iter().filter(|a| *a.1))
            .map(|a| a.0.0)
            .collect();
        let lists: BTreeSet<(u64, u64)> = (self.lists.iter().chain(&self.before))
            .map(|l| if l.version == 0 { (0, 0) } else { key(l) })
            .collect();
        let newest = lists.last().map_or(0, |k| k.0);
        for l in self
            .lists
            .iter()
            .filter(|l| l.version >= newest.saturating_sub(1))
        {
            let on = sure_on(l);
            let silent = l.nodes.iter().filter(|n| !answered.contains(&n.id)).count();
            anyhow::ensure!(
                silent < on,
                "a list asks every node, and a stream is sure to be on {on}: {silent} did not \
                 answer (of the nodes' list {})",
                l.version
            );
        }
        let nodes = (self.lists.iter().chain(&self.before)).flat_map(|l| &l.nodes);
        let ids = nodes.map(|n| n.id).filter(|n| !answered.contains(n));
        self.silent.extend(ids);
        self.asked.clear();
        self.rounds += 1;
        Ok(self.rounds >= lists.len())
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// `LocalNode::streams` of every node, and those that did not answer.
    pub(super) async fn streams_of_all(
        self: &Arc<Self>,
        (prefix, after, limit): (String, String, u32),
    ) -> Result<crate::proto::StreamsPage> {
        let me = self.local.cfg.id;
        let m = self.members();
        let q = |changing| Control::Streams {
            prefix: prefix.clone(),
            after: after.clone(),
            limit,
            local: true,
            have: Some(Heard {
                key: m.ask_key,
                changing,
            }),
        };
        // (kept for the page: a node only an earlier list names is dialled once for it)
        let mut peers: Vec<Arc<Peer>> = m.peers.clone();
        peers.extend(self.old_peers.lock().iter().cloned());
        let mut all = Listing::default();
        loop {
            let changing = all.changing();
            let here = self.page_of((&prefix, &after, limit), changing).await?;
            all.hears(me, "", Some(here));
            loop {
                let nodes = all.to_ask(me);
                if nodes.is_empty() {
                    break;
                }
                let q = [q(all.changing())];
                let (mut of, mut to) = (vec![], vec![]);
                for n in nodes {
                    match self.peer_at(&n, &mut peers) {
                        Ok(p) => (of.push(n), to.push(p)).1,
                        // (an address this node cannot dial, by another's list: silent)
                        Err(e) => {
                            tracing::debug!("node {}: {e:#}", n.id);
                            all.hears(n.id, &n.addr, None);
                        }
                    }
                }
                for (n, mut said) in of.iter().zip(self.ask_peers(&to, &q).await) {
                    all.hears(n.id, &n.addr, said.pop().and_then(page_in));
                }
            }
            if all.round_ends()? {
                let (names, more) = merge_pages(all.pages, limit as usize);
                return Ok((names, more, all.silent.into_iter().collect()));
            }
        }
    }

    /// Node `n`, not this one, as a peer: of `peers`, or added to them.
    fn peer_at(&self, n: &Member, peers: &mut Vec<Arc<Peer>>) -> Result<Arc<Peer>> {
        if let Some(p) = peers.iter().find(|p| p.cfg == *n) {
            return Ok(p.clone());
        }
        let new = peers_of(&self.local.cfg, std::slice::from_ref(n), &[])?;
        peers.extend(new.iter().cloned());
        new.into_iter().next().context("this node")
    }

    /// This node's own page, and the lists it goes by: the one it goes by and those since it last
    /// settled. Read before the page and after it: a list adopted meanwhile, by which it may
    /// have given a stream up, is named, and so is one it settled under meanwhile. `changing`:
    /// and the one it last settled from.
    pub(super) async fn page_of(
        &self,
        (prefix, after, limit): (&str, &str, u32),
        changing: bool,
    ) -> Result<(Page, PageOf)> {
        let mut of = self.goes_by(changing);
        let (names, more, _) = self.local.streams(prefix, after, limit, true).await?;
        let now = self.goes_by(changing);
        add(&mut of.lists, now.lists);
        of.before = now.before;
        Ok(((names, more), of))
    }

    fn goes_by(&self, changing: bool) -> PageOf {
        let m = self.members();
        let mut lists = vec![Listed {
            version: m.version,
            nodes: m.nodes.clone(),
            rules: m.rules.clone(),
        }];
        // (`since` first: a settle writes them in the other order, `record_handed_off`)
        lists.extend(self.since.lock().iter().cloned());
        let from = self.settled_from.lock().clone();
        let before = from.or_else(|| m.before.as_deref().cloned());
        PageOf {
            node: self.local.cfg.id,
            lists,
            before: before.filter(|_| changing),
        }
    }
}

/// `Listing` against a cluster that takes the ListStreams model's steps.
#[cfg(test)]
mod model_list_streams {
    use super::*;
    use proptest::prelude::*;

    const DOMAINS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

    fn list(version: u64, ids: &[u32], copies: u8) -> Listed {
        let node = |&id: &u32| Member {
            group: None,
            id,
            domain: DOMAINS[id as usize].into(),
            addr: format!("tcp://10.0.0.{id}:1"),
        };
        Listed {
            version,
            nodes: ids.iter().map(node).collect(),
            rules: Rules {
                groups: Default::default(),
                scheme: PLACEMENT_SCHEME,
                target_copies: copies,
                copies: Default::default(),
                owned: Default::default(),
            },
        }
    }

    /// Node `node`'s whole page: `names`, by `lists`.
    fn says(node: u32, names: &[&str], lists: &[Listed]) -> (Page, PageOf) {
        let names = names.iter().map(|n| n.to_string()).collect();
        let lists = lists.to_vec();
        let before = None;
        (
            (names, false),
            PageOf {
                node,
                lists,
                before,
            },
        )
    }

    /// One of the nodes to ask next: these tests hear them one by one.
    fn next(all: &Listing, me: u32) -> Option<Member> {
        all.to_ask(me).into_iter().next()
    }

    fn ids(l: &Listed) -> Vec<u32> {
        l.nodes.iter().map(|n| n.id).collect()
    }

    #[derive(Clone)]
    struct Sim {
        by: usize,
        since: Vec<usize>,
        /// The list it last settled from.
        from: Option<usize>,
        holds: BTreeSet<String>,
    }

    const STREAMS: [&str; 4] = ["s1", "s2", "s3", "s4"];

    /// The cluster: `lists` in turn, and what each node goes by and holds.
    struct Cluster {
        lists: Vec<Listed>,
        given: usize,
        nodes: Vec<Sim>,
    }

    impl Cluster {
        fn on(&self, stream: &str, by: usize) -> Vec<u32> {
            placed_by(stream, &self.lists[by].nodes, &self.lists[by].rules)
        }
        fn own(&self, n: u32, stream: &str) -> bool {
            self.on(stream, self.nodes[n as usize].by).contains(&n)
        }
        fn settled(&self, n: u32) -> bool {
            let s = &self.nodes[n as usize];
            s.by == self.given && s.since.is_empty()
        }
        /// Step `what` of node `n` (`other`: which list or stream), if it is one it can take.
        fn step(&mut self, what: u8, n: u32, other: usize) {
            let me = self.nodes[n as usize].clone();
            let stream = STREAMS[other % STREAMS.len()];
            let holds = |c: &Self, p: u32| c.nodes[p as usize].holds.contains(stream);
            match what {
                // Give (`place`: at most one node has not settled)
                0 => {
                    let left = ids(&self.lists[self.given]);
                    let left = left.iter().filter(|n| !self.settled(**n)).count();
                    if left <= 1 && self.given + 1 < self.lists.len() {
                        self.given += 1;
                    }
                }
                // Adopt
                1 | 2 if me.by < self.given => {
                    let s = &mut self.nodes[n as usize];
                    s.since.push(s.by);
                    s.by += 1 + other % (self.given - me.by);
                }
                // Copy
                3 | 4 if self.own(n, stream) => {
                    if (0..DOMAINS.len() as u32).any(|p| holds(self, p)) {
                        self.nodes[n as usize].holds.insert(stream.into());
                    }
                }
                // Release
                5 | 6 if !self.own(n, stream) => {
                    let on = self.on(stream, me.by);
                    if on.iter().all(|&p| holds(self, p) && self.own(p, stream)) {
                        self.nodes[n as usize].holds.remove(stream);
                    }
                }
                // Settle (every node an earlier list names answers: none is forgotten)
                7 => {
                    let of: BTreeSet<u32> = (me.since.iter().chain([&me.by]))
                        .flat_map(|&l| ids(&self.lists[l]))
                        .collect();
                    if me.holds.iter().all(|s| self.own(n, s))
                        && of.iter().all(|&p| self.nodes[p as usize].by >= me.by)
                    {
                        let there = |s: &&str| {
                            of.iter()
                                .any(|&p| self.nodes[p as usize].holds.contains(*s))
                                && self.own(n, s)
                        };
                        let took: Vec<_> = STREAMS.iter().filter(|s| there(s)).collect();
                        let s = &mut self.nodes[n as usize];
                        s.holds.extend(took.into_iter().map(|t| t.to_string()));
                        s.from = s.since.iter().max().copied().or(s.from);
                        s.since.clear();
                    }
                }
                _ => {}
            }
        }
        /// What node `n` answers an asker that goes by `have`, and heard of a change or not.
        fn answers(&self, n: u32, have: (u64, u64), changing: bool) -> (Page, PageOf) {
            let me = &self.nodes[n as usize];
            let lists = me.since.iter().chain([&me.by]);
            let mut lists: Vec<Listed> = lists.map(|&l| self.lists[l].clone()).collect();
            if lists.iter().all(|l| key(l) == have) {
                lists.clear();
            }
            let names: Vec<&str> = me.holds.iter().map(|s| s.as_str()).collect();
            let (page, mut of) = says(n, &names, &lists);
            of.before = me.from.filter(|_| changing).map(|l| self.lists[l].clone());
            (page, of)
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2048))]

        /// Why: a short list reads as "that session does not exist". Whatever steps the nodes
        /// take between two answers, and whichever of them do not answer, the pages name every
        /// stream, each acknowledged on its nodes, or the list is an error; and it is an error
        /// only if as many nodes of one list that counts were silent as a stream is sure to be on.
        /// It may lack a stream only if as many were silent, one of them of no list that counts.
        #[test]
        fn every_stream_is_named_or_the_list_is_an_error(
            lists in prop::collection::vec(prop::collection::btree_set(0u32..6, 2..=6), 2..4),
            copies in 1u8..4,
            before in prop::collection::vec((0u8..8, 0u32..6, 0usize..12), 0..60),
            between in prop::collection::vec(
                (prop::collection::vec((0u8..8, 0u32..6, 0usize..12), 0..12), prop::bool::weighted(0.1)),
                120,
            ),
            asked in 0u32..6,
        ) {
            let lists = lists.iter().zip(1..);
            let lists = lists.map(|(l, v)| list(v, &l.iter().copied().collect::<Vec<_>>(), copies));
            let mut c = Cluster { lists: lists.collect(), given: 0, nodes: vec![] };
            for n in 0..6 {
                let holds = STREAMS.iter().filter(|s| c.on(s, 0).contains(&n));
                let holds = holds.map(|s| s.to_string()).collect();
                c.nodes.push(Sim { by: 0, since: vec![], from: None, holds });
            }
            for &(what, n, other) in &before {
                c.step(what, n, other);
            }
            let have = key(&c.lists[c.nodes[asked as usize].by]);
            let (mut all, mut between) = (Listing::default(), between.into_iter());
            let (mut rounds, mut silent, mut past) = (0, BTreeSet::new(), false);
            let mut counted: Vec<Listed> = vec![];
            let mut ever = BTreeSet::new();
            let whole = loop {
                all.hears(asked, "", Some(c.answers(asked, (0, 0), all.changing())));
                // (asked at once, told what was heard till then, and they answer in any order)
                let (mut out, mut changing) = (vec![], false);
                loop {
                    if out.is_empty() {
                        (out, changing) = (all.to_ask(asked), all.changing());
                    }
                    if out.is_empty() {
                        break;
                    }
                    let (steps, down) = between.next().unwrap_or_default();
                    let n = out.remove(steps.len() % out.len());
                    for (what, n, other) in steps {
                        c.step(what, n, other);
                    }
                    down.then(|| silent.insert(n.id));
                    all.hears(n.id, &n.addr, (!down).then(|| c.answers(n.id, have, changing)));
                }
                rounds += 1;
                let heard = all.lists.iter().chain(&all.before).map(|l| l.version);
                let newest = heard.max().unwrap();
                counted = all.lists.iter().filter(|l| l.version >= newest.saturating_sub(1)).cloned().collect();
                let known = |id: &u32| counted.iter().any(|l| ids(l).contains(id));
                past |= silent.len() >= copies.min(2) as usize && !silent.iter().all(known);
                ever.extend(&silent);
                match all.round_ends() {
                    Ok(false) => silent.clear(),
                    done => break done,
                }
            };
            prop_assert!(rounds <= c.lists.len());
            let most = |l: &Listed| ids(l).iter().filter(|n| silent.contains(n)).count();
            if whole.is_ok() {
                let (names, more) = merge_pages(all.pages, 10);
                prop_assert!(past || names == STREAMS, "{:?}", names);
                prop_assert!(!more);
                // (rule `says_silent`)
                prop_assert_eq!(&all.silent, &ever);
            } else {
                prop_assert!(counted.iter().any(|l| most(l) >= sure_on(l)));
            }
        }
    }

    /// Why: a list is asked for all the time, and the list of nodes changes rarely: with every
    /// node settled each is asked once, and nodes that go by their configs alone, which may
    /// differ, are too. Nor is a node told of a change before a second list is heard of: it would name
    /// the list it settled from, and nodes long gone be asked on every page.
    #[test]
    fn a_settled_cluster_is_asked_once() {
        let l = list(4, &[0, 1, 2], 3);
        let mut configs = [list(0, &[0, 1, 2], 3), list(0, &[0, 1, 2], 2)];
        configs[0].nodes[0].addr.clear();
        configs[1].nodes[1].addr.clear();
        for lists in [[vec![l], vec![]], configs.map(|l| vec![l])] {
            let mut all = Listing::default();
            let [mine, theirs] = lists;
            assert!(!all.changing());
            all.hears(0, "", Some(says(0, &[], &mine)));
            assert!(!all.changing());
            let mut asked = vec![];
            while let Some(n) = next(&all, 0) {
                asked.push(n.id);
                all.hears(n.id, &n.addr, Some(says(n.id, &[], &theirs)));
            }
            assert_eq!(all.changing(), !theirs.is_empty());
            asked.dedup();
            assert_eq!(asked[..2], [1, 2]);
            assert!(all.round_ends().unwrap());
        }
    }

    /// Why: two lists of one version are two: two operators gave one each. A stream may move
    /// between them while the nodes are asked, so there are two rounds; and in the second the nodes
    /// are told that the list changes, and name the one they settled from, whose nodes count
    /// for one more.
    #[test]
    fn two_lists_of_one_version_are_two_rounds() {
        let (mine, theirs) = (list(3, &[0, 1, 2], 2), list(3, &[0, 1], 2));
        let mut all = Listing::default();
        for (told, over) in [(false, false), (true, false), (true, true)] {
            assert_eq!(all.changing(), told);
            all.hears(0, "", Some(says(0, &[], std::slice::from_ref(&mine))));
            let wave = all.to_ask(0);
            assert_eq!(wave.len(), 2, "both at once");
            for n in wave {
                let goes_by = if n.id == 1 { &theirs } else { &mine };
                let (page, mut of) = says(n.id, &[], std::slice::from_ref(goes_by));
                of.before = told.then(|| list(2, &[0, 1, 2], 2));
                all.hears(n.id, &n.addr, Some((page, of)));
            }
            assert_eq!(all.round_ends().unwrap(), over);
        }
    }

    /// Why: an asker learns from a node's answer of the lists it does not go by itself, so the node
    /// names them all unless the asker's is the only one: another list, and those before it
    /// till the node has settled. A list of 128 nodes on every page would cost what it says.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_names_its_lists_unless_the_asker_s_is_the_only_one() {
        let d = tempfile::tempdir().unwrap();
        let c = leader0_node::test_util::single(0, "a", d.path().join("n"), "tok".into());
        let n = Node::open(c.clone()).await.unwrap();
        let named = async |key, changing| {
            let ask = Control::Streams {
                prefix: String::new(),
                after: String::new(),
                limit: 10,
                local: true,
                have: Some(Heard { key, changing }),
            };
            let r = n.local.control(ask, Ident::Peer(1, 0)).await.unwrap();
            let ControlResp::Streams { of: Some(of), .. } = r else {
                panic!("{r:?}")
            };
            assert_eq!(of.node, 0);
            of.lists.iter().map(|l| l.version).collect::<Vec<u64>>()
        };
        let config = n.members().ask_key;
        assert!(named(config, true).await.is_empty());
        assert_eq!(named((7, 7), false).await, [0]);
        assert!(n.adopt(1, list(1, &[0, 1], 1).nodes).await.unwrap());
        let now = n.members();
        assert_eq!(named(now.ask_key, false).await, [1, 0], "not settled");
        assert_eq!(named(config, false).await, [1, 0]);
        // settled: the list before only once the asker heard of a change, whatever settles after,
        // and apart: its nodes may be gone for good, and would else end every list for as long as
        // the next node takes to join
        assert!(n.adopt(2, list(2, &[0], 1).nodes).await.unwrap());
        let now = n.members();
        // (what it holds looked at since, or it does not settle: `record_handed_off`)
        n.look.store(false, Ordering::Release);
        for _ in 0..2 {
            n.record_handed_off(&now, &[1]).await.unwrap();
            assert!(named(now.ask_key, true).await.is_empty());
            assert!(n.goes_by(false).before.is_none());
            assert_eq!(ids(&n.goes_by(true).before.unwrap()), [0, 1]);
        }
        // a restart keeps it
        drop((now, n));
        let n = Node::open(c).await.unwrap();
        assert!(n.since.lock().is_empty());
        assert_eq!(ids(&n.goes_by(true).before.unwrap()), [0, 1]);
    }

    /// Why: a node that is new, or was emptied, goes from its config straight to the newest list and
    /// is told of the one before (`ListBefore`). That one's nodes may hold what a node yet to settle
    /// lacks, and its config's may be long gone: the newer is the one to name.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_new_node_that_has_settled_names_the_list_it_was_told_of() {
        let d = tempfile::tempdir().unwrap();
        let c = leader0_node::test_util::single(0, "a", d.path().join("n"), "tok".into());
        let n = Node::open(c).await.unwrap();
        let last = list(2, &[0, 2], 1);
        let before = Some(Box::new(list(1, &[0, 1], 1)));
        assert!(
            n.adopt_after(2, last.nodes, last.rules, before)
                .await
                .unwrap()
        );
        assert_eq!(n.goes_by(true).lists[1].version, 0, "its config's");
        n.look.store(false, Ordering::Release);
        n.record_handed_off(&n.members(), &[]).await.unwrap();
        assert_eq!(ids(&n.goes_by(true).before.unwrap()), [0, 1]);
    }

    /// Why: anything else a node answers says nothing of its streams: it is silent, not empty.
    #[test]
    fn a_node_that_answers_no_page_is_silent() {
        let of = PageOf {
            node: 1,
            lists: vec![list(1, &[0, 1], 2)],
            before: None,
        };
        let page = |of| ControlResp::Streams {
            names: vec!["s".into()],
            more: true,
            silent: vec![],
            of,
        };
        assert_eq!(
            page_in(page(Some(of.clone()))),
            Some(((vec!["s".into()], true), of))
        );
        assert_eq!(page_in(page(None)), None, "whose it is not said");
        assert_eq!(page_in(ControlResp::Deleted { epoch: 1 }), None);
    }

    /// Why: a machine may take over the address of one that is gone, as another node. What it
    /// answers says nothing of the streams of the node before it: that one is silent, and with
    /// the other node of a stream silent too the list is an error.
    #[test]
    fn a_node_does_not_answer_for_the_one_whose_address_it_has() {
        for (two_answers, whole) in [(true, true), (false, false)] {
            let mut all = Listing::default();
            all.hears(0, "", Some(says(0, &[], &[list(1, &[0, 1, 2], 2)])));
            while let Some(n) = next(&all, 0) {
                let its = match n.id {
                    1 => Some(says(5, &[], &[])),
                    _ => two_answers.then(|| says(2, &["s"], &[])),
                };
                all.hears(n.id, &n.addr, its);
            }
            assert_eq!(all.round_ends().is_ok(), whole);
        }
    }

    /// Why: a stream may be on nodes that only a list between names, once the node it goes to
    /// passed over that list and the others settled from it: it was away (the run
    /// `MC_list_streams_unnamed` finds this one, with a node silent), or it is new and goes by a
    /// config that lacks them (a stream of a class of one copy, no node silent). The others name
    /// that list then, and the stream is found.
    #[test]
    fn a_list_the_nodes_settled_from_is_named_while_another_node_has_not() {
        let gone = |by, holds: &[&str], since: &[usize], from| Sim {
            by,
            since: since.to_vec(),
            from,
            holds: holds.iter().map(|s| s.to_string()).collect(),
        };
        let away = (
            vec![list(1, &[0, 1, 4, 5], 2), list(2, &[0, 1, 2, 3, 5], 2)],
            list(3, &[0, 1, 4, 5], 2),
            vec![2, 3],
            Some(5),
        );
        let joins = (
            vec![list(0, &[0, 1, 4], 1), list(1, &[0, 1, 2], 1)],
            list(2, &[0, 1, 4], 1),
            vec![2],
            None,
        );
        for (before, last, on, silent) in [away, joins] {
            let mut lists = before;
            lists.push(last);
            let node = |n: u32| match n {
                0 | 1 => gone(2, &[], &[], Some(1)),
                4 | 5 => gone(2, &[], &[0], None),
                _ if on.contains(&n) => gone(2, &["s1"], &[1], None),
                _ => gone(2, &[], &[], None),
            };
            let nodes = (0..6).map(node).collect();
            let c = Cluster {
                lists,
                given: 2,
                nodes,
            };
            let have = key(&c.lists[2]);
            let mut all = Listing::default();
            loop {
                all.hears(0, "", Some(c.answers(0, (0, 0), all.changing())));
                while let Some(n) = next(&all, 0) {
                    let its = c.answers(n.id, have, all.changing());
                    all.hears(n.id, &n.addr, (Some(n.id) != silent).then_some(its));
                }
                if all.round_ends().unwrap() {
                    break;
                }
            }
            assert_eq!(merge_pages(all.pages, 10).0, ["s1"], "{silent:?}");
        }
    }

    /// Why: the nodes the operator took out are switched off once they gave up what they held. The
    /// next change must not end every list for as long as it takes, though the nodes that stay
    /// still name the list they settled from; the nodes of that list are asked all the same.
    #[test]
    fn nodes_taken_out_and_switched_off_end_no_list() {
        let was = list(1, &[0, 1, 2, 3], 2);
        let lists = [list(3, &[0, 1, 4], 2), list(2, &[0, 1], 2)];
        let stays = |n| {
            let (page, of) = says(n, &["s"], &lists);
            let before = Some(was.clone());
            Some((page, PageOf { before, ..of }))
        };
        let mut all = Listing::default();
        let mut done = false;
        for round in 1..=3 {
            assert!(!done, "round {round}");
            all.hears(0, "", stays(0));
            let mut asked = vec![];
            while let Some(n) = next(&all, 0) {
                asked.push(n.id);
                let its = match n.id {
                    1 => stays(1),
                    4 => Some(says(4, &[], &lists[..1])),
                    _ => None,
                };
                all.hears(n.id, &n.addr, its);
            }
            asked.sort();
            assert_eq!(asked, [1, 2, 3, 4]);
            done = all.round_ends().unwrap();
        }
        assert!(done);
        assert_eq!(
            all.silent,
            [2, 3].into(),
            "they may hold a stream of one copy"
        );
        assert_eq!(merge_pages(all.pages, 10).0, ["s"]);
    }

    /// Why: a node that starts on an empty disk goes by its config, and one that was away by the
    /// list of then. Either may name nodes taken out and switched off long since, for as long as
    /// that node takes to settle: they end no list. The list before the newest still counts.
    #[test]
    fn a_node_back_with_an_old_list_ends_no_list() {
        for (version, whole) in [(0, true), (1, true), (2, false)] {
            let now = list(3, &[0, 1], 2);
            let old = list(version, &[0, 1, 4, 5], 2);
            let mut all = Listing::default();
            all.hears(0, "", Some(says(0, &["s"], std::slice::from_ref(&now))));
            while let Some(n) = next(&all, 0) {
                let its = (n.id == 1).then(|| says(1, &[], &[now.clone(), old.clone()]));
                all.hears(n.id, &n.addr, its);
            }
            assert_eq!(all.asked.len(), 4, "they are asked all the same");
            assert_eq!(all.round_ends().is_ok(), whole, "version {version}");
        }
    }

    /// Why: a node that moved answers at one of its two addresses, and is not silent.
    #[test]
    fn a_node_is_silent_only_if_it_answers_at_none_of_its_addresses() {
        let (old, mut new) = (list(1, &[0, 1], 1), list(2, &[0, 1], 1));
        new.nodes[1].addr = "tcp://10.0.0.9:1".into();
        for (at_new, whole) in [(true, true), (false, false)] {
            let mut all = Listing::default();
            for _ in 0..2 {
                all.hears(0, "", Some(says(0, &[], &[new.clone(), old.clone()])));
                let mut asked = 0;
                while let Some(n) = next(&all, 0) {
                    let up = at_new && n.addr == new.nodes[1].addr;
                    all.hears(1, &n.addr, up.then(|| says(1, &[], &[])));
                    asked += 1;
                }
                assert_eq!(asked, 2);
                let done = all.round_ends();
                assert_eq!(done.is_ok(), whole, "{done:?}");
                assert!(all.silent.is_empty(), "{:?}", all.silent);
                if !whole {
                    break;
                }
            }
        }
    }
}
