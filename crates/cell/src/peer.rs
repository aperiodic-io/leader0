//! What nodes of a cell say to each other: the body of a `Kind::Raft` frame. Our own bytes, not
//! Raft's protobuf: an entry's data goes out as the buffer it is, to each peer and to the log.
use crate::op::u32_at;
use crate::seg::{Get, Unread};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use raft::eraftpb::{
    ConfChangeSingle, ConfChangeType, ConfChangeV2, Entry, EntryType, Message, MessageType,
};
use serde::{Deserialize, Serialize};

/// Who a node is and where it is, said as it connects and when it changes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Said {
    /// Its Raft id: the node's, and its disk's (`raft_id`).
    pub id: u64,
    /// The members the cell was formed of; none on a disk that is in none yet.
    pub formed: Vec<u64>,
    /// And the times it was made again from one disk (`core::form_alone`).
    pub line: Vec<u64>,
    /// How it speaks (`SPEAKS`).
    #[serde(default)]
    pub speaks: u32,
    /// The bytes its disk has free past its reserve: under none, it takes no client's write.
    #[serde(default)]
    pub spare: i64,
    /// It leads, and no majority of the cell has room for more of the clients' writes.
    #[serde(default)]
    pub closed: bool,
    /// It takes no entry: its disk has no room, or it copies a peer's files.
    #[serde(default)]
    pub floor: bool,
    /// Its log's last entry.
    #[serde(default)]
    pub end: u64,
    /// The term it is in, and its log's last entry, term first: one that is not on its disk yet
    /// too (rule `says_all` of `CellRewind`).
    #[serde(default)]
    pub term: u64,
    #[serde(default)]
    pub last: (u64, u64),
    /// The bytes that a copy of its files takes, or nearly.
    #[serde(default)]
    pub whole: u64,
    /// Its wall clock, in ms; 0: it does not say.
    #[serde(default)]
    pub clock: u64,
    /// `clock::mono` there, or less: what its peers count by how long an op is waited for (`core::by`).
    #[serde(default)]
    pub mono: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rate {
    pub tag: u64,
    /// What the token is counted under (`rate_key`), and its rate by the asking node's config.
    pub key: String,
    pub rate: u64,
    pub bytes: u64,
}

/// Raised with each change of what nodes say to each other, or make of an entry: two that differ in
/// it have no link.
pub const SPEAKS: u32 = 43;

#[derive(Clone, Debug, PartialEq)]
pub enum Peer {
    Said(Said),
    /// Raft's, with how far the sender's disk has the log and how far every member's has, as
    /// it knows (a leader); and what it may show a reader (`Shows`).
    Raft(Box<Message>, u64, u64, Shows),
    /// Ops of a follower's clients, for the leader to put in the log: a delete and a command only
    /// before its `mono` is this, and all of them only while it leads in this term.
    Ops(u64, u64, Bytes),
    /// An entry whose record does not read there, asked for; and the streams whose batches in it
    /// will do, should the log have let go of it.
    Want(u64, Vec<String>),
    /// It: from the log of a node that applied it.
    Have(Entry),
    /// An append under a token's rate, for the leader to count (`Node::rated`).
    Rate(Rate),
    /// How long the append of that tag waits, in ns; none: longer than one may.
    Rated(u64, Option<u64>),
    /// What the sender keeps of it for those streams, its log having let go of it: bytes, and where
    /// in the entry they were. None if a later drop took them.
    Kept(u64, Vec<String>, Vec<(u32, Bytes)>),
}

/// What a node says with each of Raft's messages of what it may show a reader (`Core::done_by_all`,
/// crates/models/src/cell_delete_quiet.rs).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Shows {
    /// How far it applied the log; and as a leader, in the term of the message, how far every member
    /// that may show what it has did (0 from one that does not lead: rule `leader_word` of
    /// `CellDeleteTerms`).
    pub done: u64,
    pub all: u64,
    /// The least entry of what it may show, now or once it applied what an answer named
    /// (`Core::shows`): none (`u64::MAX`) while it holds no lease and waits for none.
    pub from: u64,
    /// Through which of its questions (`Core::barrier`) each is over: answered, or asked a lease
    /// ago; and of which run (`Core::asks`).
    pub seen: u64,
    pub run: u64,
}

/// A frame's body in pieces, so that an entry's bytes are not copied.
pub type Parts = Vec<Bytes>;

const MSG: usize = 1 + 4 + 1 + 18 * 8 + 1;

fn put_entry(head: &mut Vec<u8>, e: &Entry) {
    head.push(e.get_entry_type() as u8);
    [e.index, e.term]
        .iter()
        .for_each(|x| head.extend(x.to_le_bytes()));
    head.extend((e.data.len() as u32).to_le_bytes());
}

impl Peer {
    pub fn encode(&self) -> Parts {
        let mut h = vec![];
        let mut data = vec![];
        match self {
            Peer::Said(s) => {
                h.push(0);
                h.extend(serde_json::to_vec(s).expect("JSON"));
            }
            Peer::Raft(m, synced, full, done) => {
                h.reserve(MSG + 4 + m.context.len() + m.entries.len() * 21);
                h.extend([1, 0, 0, 0, 0, m.get_msg_type() as u8]);
                let s = m.get_snapshot().get_metadata();
                [
                    m.to,
                    m.from,
                    m.term,
                    m.log_term,
                    m.index,
                    m.commit,
                    m.commit_term,
                    s.index,
                    s.term,
                    m.request_snapshot,
                    m.reject_hint,
                    *synced,
                    *full,
                    done.done,
                    done.all,
                    done.from,
                    done.seen,
                    done.run,
                ]
                .iter()
                .for_each(|x| h.extend(x.to_le_bytes()));
                h.push(m.reject as u8);
                crate::seg::put_bytes(&mut h, &m.context);
                h.extend((m.entries.len() as u32).to_le_bytes());
                for e in m.entries.iter() {
                    put_entry(&mut h, e);
                    data.push(e.data.clone());
                }
                let crc = crc32c::crc32c(&h[5..]);
                let crc = data.iter().fold(crc, |c, d| crc32c::crc32c_append(c, d));
                h[1..5].copy_from_slice(&crc.to_le_bytes());
            }
            Peer::Ops(by, term, b) => {
                let of = [by.to_le_bytes(), term.to_le_bytes()].concat();
                h.push(2);
                h.extend(crc32c::crc32c_append(crc32c::crc32c(&of), b).to_le_bytes());
                h.extend(of);
                data.push(b.clone());
            }
            Peer::Want(idx, streams) => {
                h.push(3);
                h.extend(serde_json::to_vec(&(idx, streams)).expect("JSON"));
                h.extend(crc32c::crc32c(&h).to_le_bytes());
            }
            Peer::Kept(idx, streams, parts) => {
                h.push(5);
                h.extend(idx.to_le_bytes());
                crate::seg::put_bytes(&mut h, &serde_json::to_vec(streams).expect("JSON"));
                h.extend((parts.len() as u32).to_le_bytes());
                for (off, b) in parts {
                    h.extend(off.to_le_bytes());
                    h.extend((b.len() as u32).to_le_bytes());
                    data.push(b.clone());
                }
                let crc = crc32c::crc32c(&h);
                let crc = data.iter().fold(crc, |c, d| crc32c::crc32c_append(c, d));
                h.extend(crc.to_le_bytes());
            }
            Peer::Have(e) => {
                h.push(4);
                put_entry(&mut h, e);
                h.extend(crc32c::crc32c_append(crc32c::crc32c(&h), &e.data).to_le_bytes());
                data.push(e.data.clone());
            }
            Peer::Rate(r) => {
                h.push(6);
                h.extend(serde_json::to_vec(r).expect("JSON"));
            }
            Peer::Rated(tag, wait) => {
                h.push(7);
                h.extend(serde_json::to_vec(&(tag, wait)).expect("JSON"));
            }
        }
        data.insert(0, h.into());
        data.retain(|d| !d.is_empty());
        data
    }

    pub fn decode(b: &Bytes) -> Result<Peer> {
        let (&what, rest) = b.split_first().context("an empty message of a peer")?;
        let checked = |from: usize| {
            let want = u32_at(b, 1).context("a peer's message cut short")?;
            let got = crc32c::crc32c(b.get(from..).unwrap_or(&[]));
            ensure!(want == got, "a peer's message was damaged on its way");
            Ok(())
        };
        Ok(match what {
            0 => Peer::Said(serde_json::from_slice(rest)?),
            1 => {
                checked(5)?;
                let mut g = Get(&b[5..]);
                let mut m = Message::default();
                let t = g.u8()? as i32;
                m.set_msg_type(kind_of(t).context("a message of an unknown kind")?);
                let mut x = [0; 18];
                for x in &mut x {
                    *x = g.u64()?;
                }
                (m.to, m.from, m.term, m.log_term) = (x[0], x[1], x[2], x[3]);
                (m.index, m.commit, m.commit_term) = (x[4], x[5], x[6]);
                if t == MessageType::MsgSnapshot as i32 {
                    let s = m.mut_snapshot().mut_metadata();
                    (s.index, s.term) = (x[7], x[8]);
                }
                (m.request_snapshot, m.reject_hint) = (x[9], x[10]);
                m.reject = g.u8()? != 0;
                m.context = Bytes::copy_from_slice(g.bytes()?);
                let n = g.u32()? as usize;
                ensure!(n <= g.0.len() / 21, "a peer's message cut short");
                let mut es = Vec::with_capacity(n);
                let mut at = b.len() - g.0.len() + n * 21;
                for _ in 0..n {
                    let (mut e, len) = entry(&mut g)?;
                    let end = at + len;
                    ensure!(end <= b.len(), "a peer's message cut short");
                    e.data = b.slice(at..end);
                    es.push(e);
                    at = end;
                }
                ensure!(at == b.len(), "more than a peer's message");
                m.entries = es.into();
                let (done, all, from, seen, run) = (x[13], x[14], x[15], x[16], x[17]);
                Peer::Raft(
                    Box::new(m),
                    x[11],
                    x[12],
                    Shows {
                        done,
                        all,
                        from,
                        seen,
                        run,
                    },
                )
            }
            2 => {
                checked(5)?;
                let mut g = Get(&b[5..]);
                Peer::Ops(g.u64()?, g.u64()?, b.slice(21..))
            }
            3 => {
                let (said, crc) = b.split_last_chunk().context("a peer's message cut short")?;
                ensure!(
                    u32::from_le_bytes(*crc) == crc32c::crc32c(said),
                    "a peer's message was damaged on its way"
                );
                let (idx, streams) = serde_json::from_slice(&said[1..])?;
                Peer::Want(idx, streams)
            }
            5 => {
                let mut g = Get(rest);
                let (idx, streams, n) = (g.u64()?, g.bytes()?, g.u32()? as usize);
                ensure!(n <= g.0.len() / 8, "a peer's batches cut short");
                let mut lens = vec![];
                for _ in 0..n {
                    lens.push((g.u32()?, g.u32()? as usize));
                }
                let head = b.len() - g.0.len();
                let crc = g.u32()?;
                ensure!(
                    crc == crc32c::crc32c_append(crc32c::crc32c(&b[..head]), g.0)
                        && lens.iter().map(|l| l.1).sum::<usize>() == g.0.len(),
                    "a peer's batches were damaged on their way"
                );
                let streams = serde_json::from_slice(streams)?;
                let mut at = b.len() - g.0.len();
                let part = |(off, len)| {
                    at += len;
                    (off, b.slice(at - len..at))
                };
                Peer::Kept(idx, streams, lens.into_iter().map(part).collect())
            }
            4 => {
                let mut g = Get(rest);
                let (mut e, len) = entry(&mut g)?;
                let crc = g.u32()?;
                ensure!(
                    g.0.len() == len && crc == crc32c::crc32c_append(crc32c::crc32c(&b[..22]), g.0),
                    "a peer's entry was damaged on its way"
                );
                e.data = b.slice(b.len() - len..);
                Peer::Have(e)
            }
            6 => Peer::Rate(serde_json::from_slice(rest)?),
            7 => {
                let (tag, wait) = serde_json::from_slice(rest)?;
                Peer::Rated(tag, wait)
            }
            k => anyhow::bail!("a peer's message of an unknown kind {k}"),
        })
    }
}

fn entry(g: &mut Get) -> Result<(Entry, usize), Unread> {
    let mut e = Entry::default();
    e.set_entry_type(match g.u8()? {
        0 => EntryType::EntryNormal,
        1 => EntryType::EntryConfChange,
        2 => EntryType::EntryConfChangeV2,
        _ => return Err(Unread("an entry of an unknown kind")),
    });
    (e.index, e.term) = (g.u64()?, g.u64()?);
    Ok((e, g.u32()? as usize))
}

/// A change of members, of an entry's bytes: `ConfChangeV2` as Raft writes it, and nothing else.
/// (Read here: these are a peer's bytes, and nobody keeps protobuf 2 up, RUSTSEC-2024-0437)
pub fn change(b: &[u8]) -> Result<ConfChangeV2> {
    let mut g = b;
    let mut changes = vec![];
    while !g.is_empty() {
        ensure!(byte(&mut g)? == 0x12, "not a change of members");
        let len = varint(&mut g)? as usize;
        let (mut one, rest) = g.split_at_checked(len).context("a change cut short")?;
        g = rest;
        let mut c = ConfChangeSingle::default();
        while !one.is_empty() {
            match (byte(&mut one)?, varint(&mut one)?) {
                (0x08, 0) => c.set_change_type(ConfChangeType::AddNode),
                (0x08, 1) => c.set_change_type(ConfChangeType::RemoveNode),
                (0x08, 2) => c.set_change_type(ConfChangeType::AddLearnerNode),
                (0x10, id) => c.node_id = id,
                (k, v) => anyhow::bail!("a change of members with {v} at {k}"),
            }
        }
        changes.push(c);
    }
    let mut cc = ConfChangeV2::default();
    cc.set_changes(changes.into());
    Ok(cc)
}

fn byte(g: &mut &[u8]) -> Result<u8, Unread> {
    let (&b, rest) = g.split_first().ok_or(Unread("cut short"))?;
    *g = rest;
    Ok(b)
}

fn varint(g: &mut &[u8]) -> Result<u64, Unread> {
    let mut x = 0;
    for i in 0..9 {
        let b = byte(g)?;
        x |= ((b & 0x7f) as u64) << (7 * i);
        if b < 0x80 {
            return Ok(x);
        }
    }
    // (the tenth has room for one bit)
    match byte(g)? {
        b @ 0..=1 => Ok(x | (b as u64) << 63),
        _ => Err(Unread("a number past u64")),
    }
}

fn kind_of(t: i32) -> Option<MessageType> {
    use MessageType::*;
    // (those a node sends another; the rest are a node's to itself. No `MsgPropose`: ops come as
    // `Peer::Ops`, and Raft would read a change of members in one with protobuf. No
    // `MsgTransferLeader`: only a leader hands over, and Raft ends a follower's process at one)
    let sent = [
        MsgAppend,
        MsgAppendResponse,
        MsgRequestVote,
        MsgRequestVoteResponse,
        MsgSnapshot,
        MsgHeartbeat,
        MsgHeartbeatResponse,
        MsgTimeoutNow,
        MsgReadIndex,
        MsgReadIndexResp,
        MsgRequestPreVote,
        MsgRequestPreVoteResponse,
    ];
    sent.into_iter().find(|&k| k as i32 == t)
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn joined(p: &Peer) -> Bytes {
        p.encode().concat().into()
    }

    proptest! {
        /// Why: Raft is right only if what a node reads is what its peer said. A message
        /// changed on its way is refused, not half believed.
        #[test]
        fn a_message_reads_back_and_a_damaged_one_is_refused(
            x in prop::collection::vec(any::<u64>(), 12), t in 0usize..14, reject: bool,
            es in prop::collection::vec((0u8..3, prop::collection::vec(any::<u8>(), 0..50)), 0..4),
            at in any::<prop::sample::Index>(), bit in 0u8..8, which in 0usize..5,
            streams in prop::collection::vec(".{0,9}", 0..3),
        ) {
            let kinds: Vec<_> = (0..20).filter_map(kind_of).collect();
            let mut m = Message::default();
            m.set_msg_type(kinds[t % kinds.len()]);
            (m.to, m.from, m.term, m.log_term, m.index) = (x[0], x[1], x[2], x[3], x[4]);
            (m.commit, m.commit_term, m.request_snapshot, m.reject_hint, m.reject) = (x[5], x[6], x[7], x[8], reject);
            if m.get_msg_type() == MessageType::MsgSnapshot {
                m.mut_snapshot().mut_metadata().index = x[9];
            }
            m.context = x[10].to_le_bytes().to_vec().into();
            let es: Vec<Entry> = es.into_iter().zip(x[11] >> 1..).map(|((t, d), index)| {
                let mut e = Entry { index, term: x[2], data: d.into(), ..Entry::default() };
                e.set_entry_type([EntryType::EntryNormal, EntryType::EntryConfChange, EntryType::EntryConfChangeV2][t as usize]);
                e
            }).collect();
            m.entries = es.clone().into();
            let p = match which {
                0 => Peer::Raft(Box::new(m), x[0], x[1], Shows { done: x[2], all: x[6], from: x[3], seen: x[4], run: x[5] }),
                1 => Peer::Have(es.into_iter().next().unwrap_or_default()),
                // (a part of no bytes is a frame's piece of none)
                2 => Peer::Kept(x[0], streams, es.into_iter().map(|e| (e.index as u32, e.data)).collect()),
                3 => Peer::Want(x[0], streams),
                _ => Peer::Ops(x[4], x[5], x[3].to_le_bytes().to_vec().into()),
            };
            let b = joined(&p);
            prop_assert_eq!(Peer::decode(&b).unwrap(), p);
            let mut d = b.to_vec();
            let i = at.index(d.len() - 1) + 1;
            d[i] ^= 1 << bit;
            prop_assert!(Peer::decode(&d.into()).is_err());
            prop_assert!(Peer::decode(&b.slice(..i)).is_err());
        }

        #[test]
        fn a_question_of_a_rate_and_its_answer_read_back(key: String, x: [u64; 3], wait: Option<u64>) {
            let r = Rate { tag: x[0], key, rate: x[1], bytes: x[2] };
            for p in [Peer::Rate(r), Peer::Rated(x[0], wait)] {
                prop_assert_eq!(Peer::decode(&joined(&p)).unwrap(), p);
            }
        }

        #[test]
        fn any_bytes_are_a_message_or_refused(b in prop::collection::vec(any::<u8>(), 0..200), k in 0u8..8) {
            let mut b = b;
            if let Some(x) = b.first_mut() { *x = k; }
            let _ = Peer::decode(&b.into());
        }

        #[test]
        fn a_change_of_members_reads_back(
            of in prop::collection::vec((0..3usize, any::<u64>()), 0..5),
        ) {
            use protobuf::Message as _;
            let one = |&(t, id): &(usize, u64)| {
                use ConfChangeType::*;
                let mut c = ConfChangeSingle::default();
                c.set_change_type([AddNode, RemoveNode, AddLearnerNode][t]);
                c.node_id = id;
                c
            };
            let mut cc = ConfChangeV2::default();
            cc.set_changes(of.iter().map(one).collect::<Vec<_>>().into());
            let b = cc.write_to_bytes().unwrap();
            prop_assert_eq!(change(&b).unwrap(), cc);
            for cut in 1..b.len() {
                // (a cut between two changes is a change of fewer)
                if let Ok(c) = change(&b[..cut]) {
                    prop_assert!(b.starts_with(&c.write_to_bytes().unwrap()));
                }
            }
        }

        #[test]
        fn any_bytes_are_a_change_of_members_or_refused(b in prop::collection::vec(any::<u8>(), 0..64)) {
            let _ = change(&b);
        }
    }

    /// Why: nobody keeps protobuf 2 up, and it is named in RUSTSEC-2024-0437 (a group inside a group
    /// that ends the process; 2.28.0 refuses one, tried by hand): what a peer's entry can do to it
    /// is not to be ours to follow. Raft reads a proposal's change of members with it, so no peer
    /// may send one: ops come as `Peer::Ops`. (`no_message_of_a_peer_reaches_protobuf`: whole nodes)
    #[test]
    fn no_bytes_of_a_peer_reach_protobuf() {
        assert!(change(&[0x23, 0x24]).is_err()); // (a group, opened and closed)
        assert!(change(&[0x1a, 1, 0]).is_err());
        assert!(kind_of(MessageType::MsgPropose as i32).is_none());
    }

    /// Why: a peer may run a newer release, or a broken one: what this one does not know is
    /// refused, not taken for something else.
    #[test]
    fn what_no_release_says_is_refused() {
        assert!(Peer::decode(&[9u8; 40].to_vec().into()).is_err());
        assert!(change(&[0x12, 2, 0x10, 0x80]).is_err());
        assert!(change(&[0x12, 2, 0x08, 9]).is_err());
        let long = [&[0x12, 12, 0x10][..], &[0xff; 11]].concat();
        assert!(change(&long).is_err());
        // (a kind of 0 may be said, though Raft leaves it out)
        let add = change(&[0x12, 4, 0x08, 0, 0x10, 5]).unwrap();
        assert_eq!(add.get_changes()[0].node_id, 5);
        assert_eq!(
            add.get_changes()[0].get_change_type(),
            ConfChangeType::AddNode
        );
    }

    /// Why: a number past `u64` cut to fit is another node's name.
    #[test]
    fn a_number_past_u64_is_refused() {
        let of = |last: u8| {
            let mut one = vec![0x10];
            one.extend([0xff; 9]);
            one.push(last);
            change(&[&[0x12, one.len() as u8][..], &one].concat())
        };
        assert_eq!(of(1).unwrap().changes[0].node_id, u64::MAX);
        for last in [2, 0x7f] {
            assert!(of(last).is_err(), "{last}");
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;
    use crate::op::u64_at;

    /// A number of a change of members, off a peer: read to its end byte, ten at most.
    #[kani::proof]
    #[kani::unwind(12)]
    fn a_number_ends_within_ten_bytes() {
        let b: [u8; 11] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let mut g = &b[..n];
        if varint(&mut g).is_ok() {
            let used = n - g.len();
            assert!((1..=10).contains(&used) && b[used - 1] < 0x80);
        }
    }

    /// An entry's head in a peer's message: 21 bytes of a kind that is one, or refused.
    #[kani::proof]
    // (protobuf's unknown fields are none, but their drop is a loop)
    #[kani::unwind(4)]
    fn an_entry_head_is_21_bytes_or_refused() {
        let b: [u8; 23] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let mut g = Get(&b[..n]);
        match entry(&mut g) {
            Ok((e, len)) => {
                assert!(n >= 21 && g.0.len() == n - 21 && b[0] <= 2);
                assert!(
                    e.index == u64_at(&b, 1).unwrap() && len == u32_at(&b, 17).unwrap() as usize
                );
            }
            Err(_) => assert!(n < 21 || b[0] > 2),
        }
    }

    /// Only what a node sends another is a kind of message: never `MsgPropose`, whose change of
    /// members Raft reads with protobuf, nor `MsgTransferLeader`, which ends a follower.
    #[kani::proof]
    #[kani::unwind(15)]
    fn no_kind_of_a_peer_is_a_proposal() {
        let t: i32 = kani::any();
        if let Some(k) = kind_of(t) {
            use MessageType::*;
            assert!(k as i32 == t && ![MsgPropose, MsgHup, MsgTransferLeader].contains(&k));
        }
    }
}
