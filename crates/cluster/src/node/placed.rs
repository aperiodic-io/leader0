//! The nodes of the streams a node was last asked for: `placed_by` is a function of the list and
//! the stream's name, and costs a hash for each node of the list at each append, read and record
//! of a peer's log. Kept with the list (`Members::placed`), so a new list starts with none.

use crate::proto::MAX_NAME;

/// How many streams' nodes are kept: a stream's name (`MAX_NAME` at most) and 4 bytes a node of
/// it each.
const PLACES: usize = 4096;

/// A stream and its nodes.
type Kept = parking_lot::Mutex<Option<(Box<str>, Box<[u32]>)>>;

/// A place a stream, by its name's hash: the last stream that came to it, whole, so that two
/// names of one hash are never taken for each other.
pub(super) struct Placed(Box<[Kept]>);

impl Default for Placed {
    fn default() -> Self {
        Placed::new(PLACES)
    }
}

/// None: the list copied may be given other nodes before it is gone by.
impl Clone for Placed {
    fn clone(&self) -> Self {
        Placed::new(self.0.len())
    }
}

impl Placed {
    fn new(places: usize) -> Placed {
        Placed((0..places).map(|_| Default::default()).collect())
    }

    /// The stream's nodes: the ones kept, else worked out and kept in place of what was there.
    pub(super) fn of(&self, stream: &str, work_out: impl FnOnce() -> Vec<u32>) -> Vec<u32> {
        // (a request may name a stream no stream can be called, as long as a frame)
        if stream.len() > MAX_NAME {
            return work_out();
        }
        let at = xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) as usize % self.0.len();
        if let Some((s, nodes)) = &*self.0[at].lock()
            && **s == *stream
        {
            return nodes.to_vec();
        }
        let nodes = work_out();
        *self.0[at].lock() = Some((stream.into(), nodes.as_slice().into()));
        nodes
    }
}

#[cfg(test)]
mod model {
    use super::super::{Member, Node, PeerConfig, placed_by};
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;

    /// Why: a request can name a stream as long as a frame (16 MiB), and 4,096 of those kept
    /// would be 64 GiB: a name no stream can have is worked out and not kept.
    #[test]
    fn a_name_longer_than_a_stream_s_is_not_kept() {
        let kept = Placed::new(1);
        for (len, keeps) in [(MAX_NAME, true), (MAX_NAME + 1, false)] {
            let name = "s".repeat(len);
            assert_eq!(kept.of(&name, || vec![1]), [1]);
            let now = kept.0[0].lock().as_ref().map(|(s, _)| s.len());
            assert_eq!(now == Some(len), keeps);
        }
    }

    /// Why: what is kept is of one list, and a copy of a list may be changed (`learn_before`): it
    /// starts with none, or a stream's batches could go to the nodes of the list it was.
    #[test]
    fn a_copy_of_a_list_keeps_no_stream_s_nodes() {
        let kept = Placed::new(1);
        assert_eq!(kept.of("s", || vec![1]), [1]);
        let copy = kept.clone();
        assert_eq!(copy.0.len(), 1);
        assert_eq!(copy.of("s", || vec![2]), [2]);
        assert_eq!(kept.of("s", || vec![3]), [1], "the first keeps its own");
    }

    /// Why: what is kept is of one list. A node that adopts another must send a stream's
    /// batches to its nodes by that one, whatever it was asked for before.
    #[tokio::test]
    async fn a_node_that_adopts_a_list_goes_by_its_nodes_at_once() {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "d0", d.path().into(), "t".into());
        (c.segment_size, c.target_copies) = (1 << 20, 2);
        c.peers = (1..3)
            .map(|id| PeerConfig {
                group: None,
                id,
                domain: format!("d{id}"),
                addr: format!("tcp://127.0.0.1:{id}").parse().unwrap(),
            })
            .collect();
        let node = Node::open(c).await.unwrap();
        let m = node.members();
        let mut nodes = m.nodes.clone();
        let streams: Vec<String> = (0..64).map(|i| format!("t/s{i}")).collect();
        let by = |nodes: &[Member]| -> Vec<_> {
            (streams.iter())
                .map(|s| placed_by(s, nodes, &m.rules))
                .collect()
        };
        let asked = || -> Vec<_> { streams.iter().map(|s| node.nodes_of(s)).collect() };
        let before = by(&nodes);
        assert_eq!((asked(), asked()), (before.clone(), before.clone()));
        let is_kept = |p: &Kept| p.lock().is_some();
        assert!(m.placed.0.iter().any(is_kept), "worked out each time");
        let mut more = nodes[1].clone();
        (more.id, more.domain) = (3, "d3".into());
        more.addr = "tcp://127.0.0.1:3".into();
        nodes.push(more);
        assert_ne!(by(&nodes), before);
        let rules = m.rules.clone();
        assert!(node.adopt_list(1, nodes.clone(), rules).await.unwrap());
        assert_eq!(asked(), by(&nodes));
    }

    proptest! {
        /// Why: a wrong answer here stores a batch where no reader looks for it. Whatever
        /// streams are asked for, in any order, more of them than places: each gets its own
        /// nodes, worked out only if another stream had its place since (or none did yet).
        #[test]
        fn a_stream_s_nodes_are_its_own_and_worked_out_once_while_kept(
            places in 1usize..5, asks in proptest::collection::vec(0u32..8, 1..60),
        ) {
            let kept = Placed::new(places);
            let name = |s: u32| format!("tenant/s{s}");
            let place = |s: u32| xxhash_rust::xxh3::xxh3_64(name(s).as_bytes()) as usize % places;
            let mut last: HashMap<usize, u32> = HashMap::new();
            for s in asks {
                let mut worked = false;
                let got = kept.of(&name(s), || {
                    worked = true;
                    vec![s, s + 1]
                });
                prop_assert_eq!(got, vec![s, s + 1]);
                prop_assert_eq!(worked, last.insert(place(s), s) != Some(s));
            }
        }
    }
}
